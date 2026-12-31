import abc
import functools
import logging
import os
import posixpath
import sys
import time
from abc import abstractmethod
from typing import List, Optional, Tuple

import numpy as np
import pyarrow
import pyarrow.compute
from pyarrow.fs import FileSelector, FileType

import ray
from ray._common.retry import call_with_retry
from ray.data._internal.arrow_ops import transform_pyarrow
from ray.data._internal.execution.interfaces.ref_bundle import RefBundle
from ray.data.block import Block, BlockAccessor, BlockMetadata, Schema
from ray.data.checkpoint import CheckpointConfig
from ray.data.checkpoint.checkpoint_writer import PENDING_CHECKPOINT_SUFFIX
from ray.data.checkpoint.generated_id import (
    _COMPACTED_CHECKPOINT_SCHEMA,
    FILE_NAME_FIELD,
    PATH_PREFIX_FIELD,
    GeneratedIdCheckpoint,
    _checkpoint_from_compacted,
    _compact_file_ids,
)
from ray.data.checkpoint.util import PrefixTrie
from ray.data.context import DataContext
from ray.data.datasource.path_util import _unwrap_protocol
from ray.types import ObjectRef
from ray.util.annotations import DeveloperAPI

logger = logging.getLogger(__name__)

# Retry configuration for checkpoint recovery operations.
# These can be overridden via environment variables for testing or tuning.
CHECKPOINT_RECOVERY_MAX_ATTEMPTS = int(
    os.environ.get("RAY_DATA_CHECKPOINT_RECOVERY_MAX_ATTEMPTS", "3")
)
CHECKPOINT_RECOVERY_MAX_BACKOFF_S = int(
    os.environ.get("RAY_DATA_CHECKPOINT_RECOVERY_MAX_BACKOFF_S", "8")
)


def _numpy_size(array: np.ndarray) -> int:
    """Calculate the size of a numpy ndarray."""
    total_size = array.nbytes
    if array.dtype == object:
        sample_count = 10**4

        if len(array) <= sample_count:
            for item in array.flat:
                total_size += sys.getsizeof(item)
        else:
            sample_total_size = 0
            for item in array[:sample_count].flat:
                sample_total_size += sys.getsizeof(item)
            total_size += int(sample_total_size / sample_count * len(array))
    return total_size


@ray.remote(num_cpus=0)
def _clean_pending_checkpoints_task(
    checkpoint_path_unwrapped: str,
    checkpoint_filesystem: pyarrow.fs.FileSystem,
    data_file_dir_unwrapped: str,
    data_file_filesystem: pyarrow.fs.FileSystem,
) -> int:
    """Delete uncommitted data files for pending checkpoints, then delete
    the pending checkpoints.

    Pending checkpoints that already have a matching committed checkpoint
    (from a crash during a non-atomic cloud move) are treated as committed:
    their data files are preserved and only the stale pending file is removed.

    This runs as a remote task to avoid blocking the driver during potentially
    slow filesystem operations (especially on cloud storage like S3).

    Args:
        checkpoint_path_unwrapped: The unwrapped checkpoint path.
        checkpoint_filesystem: The filesystem for checkpoint files.
        data_file_dir_unwrapped: The unwrapped directory where data files are
            written (protocol prefix already stripped).
        data_file_filesystem: The filesystem for data files. May differ from
            checkpoint_filesystem (e.g., checkpoints on local disk, data on S3).

    Returns:
        Number of pending checkpoints cleaned.
    """

    def _clean() -> Tuple[Optional[str], int]:
        ckpt_files = checkpoint_filesystem.get_file_info(
            FileSelector(
                checkpoint_path_unwrapped, recursive=False, allow_not_found=True
            )
        )
        committed_suffix = ".parquet"
        pending_suffix = f"{PENDING_CHECKPOINT_SUFFIX}{committed_suffix}"
        pending_entries: List[Tuple[str, str]] = []
        committed_stems = set()
        for f in ckpt_files:
            if f.type != FileType.File or not f.path.endswith(committed_suffix):
                continue
            basename = posixpath.basename(f.path)
            if basename.endswith(pending_suffix):
                pending_entries.append((basename[: -len(pending_suffix)], f.path))
            else:
                committed_stems.add(basename[: -len(committed_suffix)])

        if not pending_entries:
            return None, 0

        if any(stem.endswith(PENDING_CHECKPOINT_SUFFIX) for stem, _ in pending_entries):
            return (
                "Cannot safely clean pending checkpoints because checkpoint "
                f"directory {checkpoint_path_unwrapped!r} contains a "
                f"{PENDING_CHECKPOINT_SUFFIX}-suffixed checkpoint stem",
                0,
            )

        uncommitted_stems = {
            stem for stem, _ in pending_entries if stem not in committed_stems
        }

        files_to_delete: List[str] = []
        ambiguous_files: List[str] = []
        if uncommitted_stems:
            if "" in uncommitted_stems or "" in committed_stems:
                return (
                    "Cannot safely clean pending checkpoints because checkpoint "
                    f"directory {checkpoint_path_unwrapped!r} contains an "
                    "empty-stem checkpoint file",
                    0,
                )

            uncommitted_trie = PrefixTrie()
            for stem in uncommitted_stems:
                uncommitted_trie.insert(stem)
            committed_trie = None

            data_files = data_file_filesystem.get_file_info(
                FileSelector(
                    data_file_dir_unwrapped, recursive=True, allow_not_found=True
                )
            )

            for f in data_files:
                if f.type != FileType.File:
                    continue
                basename = posixpath.basename(f.path)
                if not uncommitted_trie.has_prefix_of(basename):
                    continue
                if committed_trie is None:
                    committed_trie = PrefixTrie()
                    for stem in committed_stems:
                        committed_trie.insert(stem)
                if not committed_trie.has_prefix_of(basename):
                    files_to_delete.append(f.path)
                else:
                    uncommitted_boundary = uncommitted_trie.has_prefix_of(
                        basename, delimiters=".-_"
                    )
                    committed_boundary = committed_trie.has_prefix_of(
                        basename, delimiters=".-_"
                    )
                    if uncommitted_boundary == committed_boundary:
                        ambiguous_files.append(f.path)
                    elif uncommitted_boundary:
                        files_to_delete.append(f.path)

        if ambiguous_files:
            return (
                "Cannot safely clean pending checkpoints because output file(s) "
                "match both committed and uncommitted checkpoint prefixes: "
                f"{ambiguous_files}",
                0,
            )

        for path in files_to_delete:
            data_file_filesystem.delete_file(path)

        for _, path in pending_entries:
            checkpoint_filesystem.delete_file(path)

        return None, len(pending_entries)

    error_msg, cleaned_count = call_with_retry(
        _clean,
        description="clean pending checkpoints",
        max_attempts=CHECKPOINT_RECOVERY_MAX_ATTEMPTS,
        max_backoff_s=CHECKPOINT_RECOVERY_MAX_BACKOFF_S,
    )
    if error_msg is not None:
        raise RuntimeError(error_msg)
    return cleaned_count


@ray.remote(num_returns=2)
def convert_and_sort_checkpointed_ids(
    checkpointed_ids_arrow: Block, id_column: str
) -> Tuple[np.ndarray, int]:
    """Convert checkpointed IDs from pyarrow.Table to sorted np.ndarray.

    Args:
        checkpointed_ids_arrow: A pyarrow.Table containing the checkpointed
            IDs, loaded from the checkpoint parquet files.
        id_column: The id column of `checkpoint_ids_array`.

    Returns:
        A tuple of:
        - The sorted checkpointed IDs of type numpy.ndarray, which can be
          passed directly to each checkpoint filter actor.
        - The size (bytes) of the ndarray, which can be used to determine
          the `ray_remote_args` of each checkpoint filter actor.
    """
    checkpointed_ids_ndarray = np.array([])

    try:
        if checkpointed_ids_arrow.num_rows != 0:
            checkpointed_ids_ndarray = np.sort(
                transform_pyarrow.to_numpy(
                    checkpointed_ids_arrow[id_column], zero_copy_only=False
                )
            )
    except Exception as e:
        raise RuntimeError(f"Failed to convert and sort checkpointed IDs: {e}")

    checkpoint_size = _numpy_size(checkpointed_ids_ndarray)
    return checkpointed_ids_ndarray, checkpoint_size


@DeveloperAPI
class CheckpointManager(abc.ABC):
    """Manage checkpoint data.

    Subclasses passed as ``CheckpointConfig.checkpoint_manager_cls`` must have
    a constructor accepting ``(checkpoint_config=..., data_context=...)``
    keyword arguments, and their ``load_checkpoint`` must return an
    ``(ObjectRef, int)`` tuple: the ref is passed opaquely to the configured
    ``CheckpointFilter`` class's constructor, and the int (size in bytes) is
    used for the per-actor memory reservation of the filter actors. Returning
    ``(None, 0)`` means there is no checkpoint data to restore from, and the
    checkpoint filter operator is not added to the plan.
    """

    def __init__(
        self,
        checkpoint_config: CheckpointConfig,
        data_context: DataContext,
    ):
        """Initialize the CheckpointManager.

        Args:
            checkpoint_config: the checkpoint config.
            data_context: the DataContext snapshot whose ``execution_options``
                should govern the Ray tasks fired during checkpoint loading
                and pending-checkpoint cleanup. Pass the dataset's
                ``_context`` (not ``DataContext.get_current()``) so the
                label_selector and other execution options stay consistent
                with the rest of materialize.
        """
        self.checkpoint_path = checkpoint_config.checkpoint_path
        self.filesystem = checkpoint_config.filesystem
        self.id_column = checkpoint_config.id_column
        self.checkpoint_path_partition_filter = (
            checkpoint_config.checkpoint_path_partition_filter
        )
        self.checkpoint_path_unwrapped = _unwrap_protocol(
            checkpoint_config.checkpoint_path
        )
        self._data_context = data_context

    def load_checkpoint(
        self,
        data_file_dir: Optional[str] = None,
        data_file_filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    ) -> Tuple[Optional[ObjectRef[np.ndarray]], int]:
        """Loading checkpoint data.

        This method first cleans up any pending checkpoints from incomplete
        2-phase commits, then loads the committed checkpoint data.

        Args:
            data_file_dir: Optional directory where data files are written.
                If provided, pending checkpoints will be used to find and
                delete matching data files before loading.
            data_file_filesystem: Optional filesystem for data files. If not
                provided, defaults to the checkpoint filesystem. Should be
                provided when data files are on a different filesystem than
                checkpoints.

        Returns:
            ObjectRef: The ref of checkpointed IDs array. None if no checkpoint was loaded.
            int: the size of the checkpointed IDs array.
        """
        start_t = time.perf_counter()

        loaded = self._load_checkpoint_block(data_file_dir, data_file_filesystem)
        if loaded is None:
            return None, 0
        block_ref, schema = loaded

        # Convert arrow-typed ids to sorted numpy-typed ids.
        # Note: the convert is very time-consuming.
        # Get the object ref the checkpointed IDs, because we do not want the IDs
        # to occupy the memory of the head node.
        ctx_label_selector = self._data_context.execution_options.label_selector
        task = convert_and_sort_checkpointed_ids
        if ctx_label_selector:
            task = task.options(label_selector=ctx_label_selector)
        (
            checkpointed_ids_ref,
            checkpoint_size_ref,
        ) = task.remote(block_ref, self.id_column)

        checkpoint_size = ray.get(checkpoint_size_ref)

        logger.info(
            "Checkpoint loaded for %s in %.2f seconds. SizeBytes = %d, Schema = %s",
            type(self).__name__,
            time.perf_counter() - start_t,
            checkpoint_size,
            schema.to_string(),
        )
        return checkpointed_ids_ref, checkpoint_size

    def _load_checkpoint_block(
        self,
        data_file_dir: Optional[str] = None,
        data_file_filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    ) -> Optional[Tuple[ObjectRef[Block], Schema]]:
        """Clean pending checkpoints, then load the committed IDs as one block.

        The IDs pass through :meth:`_preprocess_data_pipeline` first. Shared by
        :meth:`load_checkpoint` and the generated-ID checkpoint load.

        Args:
            data_file_dir: Directory where data files are written; see
                :meth:`load_checkpoint`.
            data_file_filesystem: Filesystem for data files; see
                :meth:`load_checkpoint`.

        Returns:
            The block ref and its schema, or None when there are no committed
            checkpoint rows.
        """
        logger.info(
            "Loading checkpoint from %s, this could take a while.", self.checkpoint_path
        )

        # Clean up pending checkpoints before loading (runs as a Ray task)
        if data_file_dir is not None:
            self._clean_pending_checkpoints(data_file_dir, data_file_filesystem)

        # If the checkpoint directory has no remaining data files (e.g., all
        # entries were pending checkpoints that were just cleaned up), skip
        # the inner ``read_parquet``. V2's ``read_parquet`` raises on empty
        # directories while V1 returned a zero-row dataset; this pre-check
        # keeps ``load_checkpoint`` behaving the same under both.
        # Recurse when a partition filter is configured because committed
        # files live under Hive-partitioned subdirectories rather than at
        # the top level.
        entries = self.filesystem.get_file_info(
            FileSelector(
                self.checkpoint_path_unwrapped,
                recursive=self.checkpoint_path_partition_filter is not None,
                allow_not_found=True,
            )
        )
        committed_checkpoint_paths = [
            entry.path
            for entry in entries
            if entry.type == FileType.File
            and entry.path.endswith(".parquet")
            and not entry.path.endswith(f"{PENDING_CHECKPOINT_SUFFIX}.parquet")
        ]
        if not committed_checkpoint_paths:
            return None

        # Read explicit committed files so pending checkpoints can't filter rows
        # when a sink doesn't provide a data-file directory for cleanup.
        checkpoint_ds: ray.data.Dataset = ray.data.read_parquet(
            committed_checkpoint_paths,
            filesystem=self.filesystem,
            partition_filter=self.checkpoint_path_partition_filter,
        )
        checkpoint_ds.set_name("checkpoint_dataset")

        # Manually disable checkpointing for loading the checkpoint metadata
        # to avoid recursively restoring checkpoints. This also keeps a
        # generated ID column off the checkpoint files, which already hold
        # the saved IDs.
        # TODO: Clean way to do this would be to introduce per Op config
        # [https://github.com/ray-project/ray/issues/54520]
        checkpoint_ds.context.checkpoint_config = None
        # The loader's plan uses AllToAll operators (the repartition below;
        # groupby/sort in subclass preprocess pipelines), which the actor-only
        # executor rejects. Run this dataset on the classic backend.
        checkpoint_ds.context._actor_only_backend_override = False

        # Pre-process data pipeline
        checkpoint_ds: ray.data.Dataset = self._preprocess_data_pipeline(checkpoint_ds)

        # Repartition to 1 block.
        checkpoint_ds = checkpoint_ds.repartition(num_blocks=1)

        # Get the block reference
        ref_bundles: List[RefBundle] = list(checkpoint_ds.iter_internal_ref_bundles())

        assert len(ref_bundles) == 1

        # If there are no valid files under the checkpoint_path, return None.
        if ref_bundles[0].num_rows() == 0:
            return None

        ref_bundle: RefBundle = ref_bundles[0]
        schema: Schema = ref_bundle.schema
        assert len(ref_bundle.blocks) == 1
        block_ref: ObjectRef[Block] = ref_bundle.blocks[0].ref
        metadata: BlockMetadata = ref_bundle.blocks[0].metadata
        # Validate the loaded checkpoint
        self._validate_loaded_checkpoint(schema, metadata)
        return block_ref, schema

    def _clean_pending_checkpoints(
        self,
        data_file_dir: Optional[str],
        data_file_filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    ) -> None:
        """Clean up pending checkpoints from incomplete 2-phase commits.

        Preserves data files belonging to committed checkpoints (including when
        a stale pending file remains after a non-atomic move), deletes data
        files for uncommitted pending checkpoints, then deletes the pending
        checkpoint files.

        Runs as a Ray task to avoid blocking the driver during potentially
        slow filesystem operations (especially on cloud storage like S3).

        Args:
            data_file_dir: The directory where data files are written.
            data_file_filesystem: The filesystem for data files. If not
                provided, defaults to the checkpoint filesystem.
        """
        if not data_file_dir:
            return
        if data_file_filesystem is None:
            data_file_filesystem = self.filesystem
        ctx_label_selector = self._data_context.execution_options.label_selector
        task = _clean_pending_checkpoints_task
        if ctx_label_selector:
            task = task.options(label_selector=ctx_label_selector)
        try:
            cleaned_count = ray.get(
                task.remote(
                    self.checkpoint_path_unwrapped,
                    self.filesystem,
                    _unwrap_protocol(data_file_dir),
                    data_file_filesystem,
                )
            )
            if cleaned_count > 0:
                logger.info(f"Cleaned up {cleaned_count} pending checkpoint(s)")
        except ray.exceptions.RayTaskError:
            logger.exception("Failed to clean up pending checkpoints")
            raise

    def _preprocess_data_pipeline(
        self, checkpoint_ds: ray.data.Dataset
    ) -> ray.data.Dataset:
        """Pre-process the checkpoint dataset.

        Subclasses can override this method for custom processing.
        """
        return checkpoint_ds

    def _validate_loaded_checkpoint(
        self, schema: Schema, metadata: BlockMetadata
    ) -> None:
        """Validate the loaded checkpoint. Subclasses can override for custom validation."""
        pass


@DeveloperAPI
class IdColumnCheckpointManager(CheckpointManager):
    """Manager for regular ID columns."""


# Arrow type of the grouping keys that ``_add_file_key_columns`` builds.
#
# The keys repeat a file's directory and name on every committed row, and the
# group-by sorts each shuffle partition with a take that joins the partition's
# chunks into one array. A ``string`` array holds at most 2 GiB because its
# offsets are 32-bit, so a partition with a few tens of millions of committed
# rows fails with ``ArrowInvalid: offset overflow while concatenating arrays``.
# ``large_string`` has 64-bit offsets and no such limit.
_FILE_KEY_TYPE = pyarrow.large_string()


def _add_file_key_columns(batch: pyarrow.Table, id_column: str) -> pyarrow.Table:
    """Pull the file-naming fields out of the generated IDs for grouping."""
    ids = batch[id_column]
    return pyarrow.table(
        {
            PATH_PREFIX_FIELD: pyarrow.compute.cast(
                pyarrow.compute.struct_field(ids, PATH_PREFIX_FIELD), _FILE_KEY_TYPE
            ),
            FILE_NAME_FIELD: pyarrow.compute.cast(
                pyarrow.compute.struct_field(ids, FILE_NAME_FIELD), _FILE_KEY_TYPE
            ),
            id_column: ids,
        }
    )


def _compact_file_group(batch: pyarrow.Table, id_column: str) -> pyarrow.Table:
    return _compact_file_ids(batch[id_column])


@DeveloperAPI
class GeneratedIdColumnCheckpointManager(CheckpointManager):
    """Manager for ``CheckpointConfig(generated_id_column=...)``.

    Committed checkpoint files hold one generated ID per output row. Loading
    groups them by file and row group into a :class:`GeneratedIdCheckpoint`:
    the read units that are done, which listing skips, and the row masks of
    partly done row groups, which the reader filters. The actor-pool
    :class:`CheckpointFilter` path isn't used for generated IDs.
    """

    def _preprocess_data_pipeline(
        self, checkpoint_ds: "ray.data.Dataset"
    ) -> "ray.data.Dataset":
        """Compact the committed IDs into one row per input file."""
        checkpoint_ds = checkpoint_ds.map_batches(
            functools.partial(_add_file_key_columns, id_column=self.id_column),
            batch_format="pyarrow",
            batch_size=None,
        )
        return checkpoint_ds.groupby([PATH_PREFIX_FIELD, FILE_NAME_FIELD]).map_groups(
            functools.partial(_compact_file_group, id_column=self.id_column),
            batch_format="pyarrow",
        )

    def _validate_loaded_checkpoint(
        self, schema: Schema, metadata: BlockMetadata
    ) -> None:
        if metadata.num_rows > 0:
            assert schema == _COMPACTED_CHECKPOINT_SCHEMA, (
                f"Compacted checkpoint schema {schema} != "
                f"{_COMPACTED_CHECKPOINT_SCHEMA}"
            )

    def load_checkpoint(
        self,
        data_file_dir: Optional[str] = None,
        data_file_filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    ) -> Tuple[Optional[ObjectRef[np.ndarray]], int]:
        raise NotImplementedError(
            "Generated row IDs can't be loaded into the ID-filter array; use "
            "`load_generated_id_checkpoint` instead."
        )

    def load_generated_id_checkpoint(
        self,
        data_file_dir: Optional[str] = None,
        data_file_filesystem: Optional["pyarrow.fs.FileSystem"] = None,
    ) -> GeneratedIdCheckpoint:
        """Clean pending checkpoints, then load what the checkpoint says is done.

        Args:
            data_file_dir: Directory where data files are written; see
                :meth:`CheckpointManager.load_checkpoint`.
            data_file_filesystem: Filesystem for data files; see
                :meth:`CheckpointManager.load_checkpoint`.

        Returns:
            The done read unit ids and the masks of partly done row groups;
            empty when nothing is committed.
        """
        start_t = time.perf_counter()
        loaded = self._load_checkpoint_block(data_file_dir, data_file_filesystem)
        if loaded is None:
            return GeneratedIdCheckpoint()
        block_ref, _ = loaded
        compacted = BlockAccessor.for_block(ray.get(block_ref)).to_arrow()
        checkpoint = _checkpoint_from_compacted(compacted)
        logger.info(
            "Generated-ID checkpoint loaded in %.2f seconds: %d done read "
            "units, %d partly done row groups.",
            time.perf_counter() - start_t,
            len(checkpoint.done_unit_ids),
            checkpoint.partial_masks.num_rows,
        )
        return checkpoint


@DeveloperAPI
class CheckpointFilter(abc.ABC):
    """Abstract class which defines the interface for filtering checkpointed rows
    based on varying backends.

    Subclasses passed as ``CheckpointConfig.checkpoint_filter_cls`` are
    constructed with ``(checkpoint_config, checkpoint_ref)``, where
    ``checkpoint_ref`` is the ``ObjectRef`` returned by the checkpoint
    manager's ``load_checkpoint`` (by default, a sorted NumPy array of
    checkpointed IDs). Subclasses that define their own constructor must
    accept the same two arguments. The class is instantiated once per
    checkpoint filter actor on a remote worker, so it must be serializable
    (or importable) there.
    """

    def __init__(
        self,
        config: CheckpointConfig,
        checkpoint_ref: Optional[ObjectRef] = None,
    ):
        self.ckpt_config = config
        self.id_column = self.ckpt_config.id_column
        self.checkpoint_ref = checkpoint_ref

    @abstractmethod
    def filter_rows_for_block(self, block: Block) -> Block:
        """For the given block, filter out rows that have already
        been checkpointed, and return the resulting block.

        Args:
            block: The input block to filter.
        Returns:
            A new block with rows that have not been checkpointed.
        """
        raise NotImplementedError


@DeveloperAPI
class NumpyArrayBasedCheckpointFilter(CheckpointFilter):
    """CheckpointFilter for batch-based backends.

    This filter will first fetch the checkpointed IDs (as NumPy arrays) from the object store.
    For each input block, it filters the block and returns the filtered block.
    """

    def __init__(
        self,
        checkpoint_config: CheckpointConfig,
        checkpoint_ref: ObjectRef[np.ndarray],
    ):
        super().__init__(checkpoint_config, checkpoint_ref)
        self.checkpointed_ids = ray.get(checkpoint_ref)
        assert isinstance(self.checkpointed_ids, np.ndarray)

    def filter_rows_for_block(
        self,
        block: Block,
    ) -> Block:
        """Filter IDs in memory using NumPy's binary search."""

        if self.checkpointed_ids.shape[0] == 0 or len(block) == 0:
            return block

        assert isinstance(block, pyarrow.Table)

        # The checkpointed_ids block is sorted (see load_checkpoint).
        # We'll use binary search to filter out processed rows.

        # Convert the block's ID column to a numpy array for fast processing.
        block_ids = transform_pyarrow.to_numpy(
            block[self.id_column], zero_copy_only=False
        )

        # Start with a mask of all True (keep all rows).
        mask = np.ones(len(block_ids), dtype=bool)
        # Use binary search to find where block_ids would be in ckpt_ids.
        sorted_indices = np.searchsorted(self.checkpointed_ids, block_ids)
        # Only consider indices that are within bounds.
        valid_indices = sorted_indices < len(self.checkpointed_ids)
        # For valid indices, check for exact matches.
        potential_matches = sorted_indices[valid_indices]
        matched = self.checkpointed_ids[potential_matches] == block_ids[valid_indices]
        # Mark matched IDs as False (filter out these rows).
        mask[valid_indices] = ~matched

        # Convert the final mask to a PyArrow array and filter the block.
        mask_array = pyarrow.array(mask)
        filtered_block = block.filter(mask_array)
        return filtered_block
