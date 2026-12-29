from __future__ import annotations

import copy
import itertools
import logging
from concurrent.futures import Future
from contextlib import contextmanager
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Any,
    Collection,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
)

import numpy as np
import pyarrow as pa
from typing_extensions import override

import ray
from ray._common.utils import env_integer
from ray.data._internal.datasource_v2.common.actor_pool import (
    LazyActorPool,
    dispatch_batches,
    reader_actor_pool,
)
from ray.data._internal.datasource_v2.common.file_pruners import (
    PartitionPredicatePruner,
)
from ray.data._internal.datasource_v2.common.listing_utils import batch_file_infos
from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
    NonSamplingFileIndexer,
    _shuffle_file_infos,
)
from ray.data._internal.datasource_v2.formats.parquet.footer_reader import (
    ChunkedFile,
    FooterReader,
    FooterReaderActor,
    RowGroupSizingConfig,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FILE_CHUNK_METADATA_COLUMN_NAME,
    FILE_SIZE_COLUMN_NAME,
    PATH_COLUMN_NAME,
    FileManifest,
)
from ray.data._internal.untrusted_unpickling import allow_unsafe_unpickling

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem

    from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo
    from ray.data._internal.datasource_v2.interfaces.file_pruner import FilePruner
    from ray.data.block import BlockColumn
    from ray.data.datasource.file_based_datasource import FileShuffleConfig
    from ray.data.datasource.partitioning import Partitioning
    from ray.data.expressions import Expr

logger = logging.getLogger(__name__)

# A pool of footer-reading actors spread across the cluster, made once per
# ``list_files`` call that lists more than ``_DEFAULT_MAX_INLINE_FILES``. Footer reads
# are network-bound, so several actors each driving many concurrent reads
# keeps IO from bottlenecking on a single node.
_DEFAULT_NUM_ACTORS = env_integer("RAY_DATA_PARQUET_FOOTER_NUM_ACTORS", 8)
_DEFAULT_IO_CONCURRENCY = env_integer("RAY_DATA_PARQUET_FOOTER_IO_CONCURRENCY", 128)
# Files per ``read_footers`` call. Small footers -> batch several per task to
# amortize the per-task and per-result object-store overhead.
_DEFAULT_BATCH_SIZE = env_integer("RAY_DATA_PARQUET_FOOTER_BATCH_SIZE", 10)
# ``ChunkedFile`` per streamed result. The driver pays one object-store fetch per
# yielded list, so a large directory costs one fetch per file at ``1``. Raising
# it trades a little latency-to-first-chunk for far fewer driver-side fetches.
_DEFAULT_RESULT_BATCH_SIZE = env_integer("RAY_DATA_PARQUET_FOOTER_RESULT_BATCH_SIZE", 1)
# Max in-flight footer batches. ``None`` -> auto (``num_actors * 2``). A smaller
# window reads fewer footers before an early ``limit`` stop cancels the pool, at
# the cost of less pipelining on full reads.
_DEFAULT_MAX_INFLIGHT_BATCHES: Optional[int] = env_integer(
    "RAY_DATA_PARQUET_FOOTER_MAX_INFLIGHT_BATCHES", None
)
# A listing of at most this many files reads its footers in the listing task and starts
# no actors. A longer one starts them, and reads in the listing task until they are up.
# ``0`` reads only on the actors.
_DEFAULT_MAX_INLINE_FILES = env_integer("RAY_DATA_PARQUET_FOOTER_MAX_INLINE_FILES", 50)
# Footers read at a time in the listing task. A wide file's footer takes long to size,
# which holds the GIL, so more threads only slow it down and hold more footers in memory.
# So the threads times the dataset's columns stay under a budget, down to a minimum.
_MAX_INLINE_IO_CONCURRENCY = 32
_MIN_INLINE_IO_CONCURRENCY = 8
_INLINE_COLUMN_BUDGET = 8000
# Bin sizing now belongs to ``OnlineBinPacker``, which the datasource supplies
# as a ``FilePartitioner``; see ``ParquetDatasourceV2.get_file_partitioner``.


def _chunked_file_to_manifest(chunked_file: ChunkedFile) -> FileManifest:
    """One listing row per row-group run of a file.

    The row is the run's ``FileChunk`` with its footer stats (``size_bytes`` is the
    footer reader's estimate of the decoded size), so a downstream partitioner
    can group runs into read tasks -- and split them at row-group boundaries --
    without re-reading the footer. Grouping is deliberately *not* done here:
    listing discovers, the partitioner groups.
    """
    n = len(chunked_file.row_groups)
    return FileManifest.construct_manifest(
        paths=[chunked_file.file.path] * n,
        sizes=[chunked_file.file.size] * n,
        chunk_metadatas=[run.to_metadata() for run in chunked_file.row_groups],
    )


def _shuffle_row_group_runs(
    manifests: Iterable[FileManifest],
    *,
    seed: Optional[int],
    max_rows_per_output: int,
) -> Iterator[FileManifest]:
    """Permute every row-group run across all files, then re-batch.

    Backs ``FileShuffleConfig(small_chunks_shuffle=True)``. It drains the whole
    listing because a global permutation needs every row. When ``seed`` is set,
    rows are first sorted by ``(path, first row group)`` so the permutation does
    not depend on the order footer reads finished in.

    Rows are rebuilt from Python values rather than concatenated as Arrow
    tables: per-file manifests infer their own chunk-metadata types (an empty
    ``unit_sizes`` is ``list<null>``, a coalesced one ``list<int64>``), so their
    schemas need not match.
    """
    rows = []
    for manifest in manifests:
        block = manifest.as_block()
        # Listing manifests are always built as Arrow tables.
        assert isinstance(block, pa.Table)
        rows.extend(block.to_pylist())
    n = len(rows)
    if n == 0:
        return
    if seed is not None:
        rows.sort(
            key=lambda row: (
                row[PATH_COLUMN_NAME],
                row[FILE_CHUNK_METADATA_COLUMN_NAME]["unit_ids"][0],
            )
        )
    rows = [rows[i] for i in np.random.default_rng(seed).permutation(n)]
    for start in range(0, n, max_rows_per_output):
        batch = rows[start : start + max_rows_per_output]
        yield FileManifest.construct_manifest(
            paths=[row[PATH_COLUMN_NAME] for row in batch],
            sizes=[row[FILE_SIZE_COLUMN_NAME] for row in batch],
            chunk_metadatas=[row[FILE_CHUNK_METADATA_COLUMN_NAME] for row in batch],
        )


@contextmanager
def _inline_footer_reader(
    enabled: bool, io_concurrency: int, **reader_kwargs: Any
) -> Iterator[Optional[FooterReader]]:
    """Yield a ``FooterReader`` that runs in this process, or ``None``."""
    if not enabled:
        yield None
        return
    # The reader resizes Arrow's process-wide IO pool, and this worker goes on to
    # run other tasks.
    io_thread_count = pa.io_thread_count()
    try:
        reader = FooterReader(
            io_concurrency=io_concurrency,
            **reader_kwargs,
        )
        try:
            yield reader
        finally:
            reader.pool.shutdown(wait=False, cancel_futures=True)
    finally:
        pa.set_io_thread_count(io_thread_count)


class FooterFileIndexer(NonSamplingFileIndexer):
    """Lists files, then footer-reads them to emit one row per row-group run.

    Inherits directory traversal and ``list_file_infos`` from
    :class:`NonSamplingFileIndexer`; overrides :meth:`list_files` to attach exact
    footer stats to each run instead of emitting opaque per-file chunks. File
    shuffle, when requested, runs after path discovery and before footer reads.
    Row-group shuffle (``FileShuffleConfig.small_chunks_shuffle``) coalesces row
    groups into ~``small_shuffle_chunk_size`` runs and then permutes those runs
    across all files.
    Grouping runs into read units is the partitioner's job -- see
    :class:`~ray.data._internal.datasource_v2.common.online_bin_packer.OnlineBinPacker`.
    """

    def __init__(
        self,
        *,
        ignore_missing_paths: bool,
        skip_paths: Optional[Iterable[str]] = None,
        num_workers: Optional[int] = None,
        max_paths_per_output: Optional[int] = None,
        coalesce_bytes: int = 0,
        small_shuffle_chunk_size: int = 0,
        format_kwargs: Optional[dict] = None,
        read_schema: Optional[pa.Schema] = None,
        synthesized_columns: Collection[str] = (),
        io_concurrency: Optional[int] = None,
        footer_batch_size: Optional[int] = None,
        result_batch_size: Optional[int] = None,
        max_inflight_batches: Optional[int] = None,
        partitioning: Optional[Partitioning] = None,
        logical_schema: Optional[pa.Schema] = None,
        retried_io_errors: Optional[List[str]] = None,
        io_retry_max_attempts: Optional[int] = None,
    ):
        super().__init__(
            ignore_missing_paths=ignore_missing_paths,
            skip_paths=skip_paths,
            num_workers=num_workers,
            max_paths_per_output=max_paths_per_output,
        )
        self._coalesce_bytes = coalesce_bytes
        self._partitioning = partitioning
        self._logical_schema = logical_schema
        self._retried_io_errors = (
            list(retried_io_errors) if retried_io_errors is not None else None
        )
        if io_retry_max_attempts is None:
            from ray.data.context import DEFAULT_IO_RETRY_MAX_ATTEMPTS

            io_retry_max_attempts = DEFAULT_IO_RETRY_MAX_ATTEMPTS
        self._io_retry_max_attempts = io_retry_max_attempts
        # Coalesce target used instead of ``coalesce_bytes`` (when larger) for a
        # row-group shuffle, so the shuffle unit is a ~chunk-sized run rather
        # than a single, possibly tiny, row group.
        self._small_shuffle_chunk_size = small_shuffle_chunk_size
        # For the footer readers' size estimate: the read tasks' ``ParquetFileFormat``
        # kwargs, the dataset schema they cast to, and the columns they synthesize.
        self._format_kwargs = dict(format_kwargs or {})
        self._read_schema = read_schema
        self._synthesized_columns = frozenset(synthesized_columns)
        # Every knob is re-read here rather than taken from the module-level
        # constant, so ``monkeypatch.setenv`` and release-test env overrides work
        # after this module has already been imported. An explicit ctor argument
        # still wins over the environment.
        self._num_actors = env_integer(
            "RAY_DATA_PARQUET_FOOTER_NUM_ACTORS", _DEFAULT_NUM_ACTORS
        )
        self._io_concurrency = (
            io_concurrency
            if io_concurrency is not None
            else env_integer(
                "RAY_DATA_PARQUET_FOOTER_IO_CONCURRENCY", _DEFAULT_IO_CONCURRENCY
            )
        )
        self._footer_batch_size = (
            footer_batch_size
            if footer_batch_size is not None
            else env_integer("RAY_DATA_PARQUET_FOOTER_BATCH_SIZE", _DEFAULT_BATCH_SIZE)
        )
        self._result_batch_size = (
            result_batch_size
            if result_batch_size is not None
            else env_integer(
                "RAY_DATA_PARQUET_FOOTER_RESULT_BATCH_SIZE",
                _DEFAULT_RESULT_BATCH_SIZE,
            )
        )
        # In-flight footer-batch window; ``None`` -> auto (``num_actors * 2``).
        _inflight = (
            max_inflight_batches
            if max_inflight_batches is not None
            else env_integer(
                "RAY_DATA_PARQUET_FOOTER_MAX_INFLIGHT_BATCHES",
                _DEFAULT_MAX_INFLIGHT_BATCHES,
            )
        )
        self._max_inflight_batches = (
            _inflight if _inflight is not None else self._num_actors * 2
        )
        self._max_inline_files = env_integer(
            "RAY_DATA_PARQUET_FOOTER_MAX_INLINE_FILES", _DEFAULT_MAX_INLINE_FILES
        )
        # Reads its environment variables here, on the driver, for the footer
        # readers to size with.
        self._sizing_config = RowGroupSizingConfig()

    @override
    def with_read_schema(self, schema: pa.Schema) -> "FooterFileIndexer":
        """A copy whose footer readers size files as cast to ``schema``."""
        indexer = copy.copy(self)
        indexer._read_schema = schema
        return indexer

    def list_files(
        self,
        paths: "BlockColumn",
        *,
        filesystem: Optional["FileSystem"],
        pruners: Optional[List["FilePruner"]] = None,
        preserve_order: bool = False,
        predicate: Optional["Expr"] = None,
        limit: Optional[int] = None,
        projected_columns: Optional[List[str]] = None,
        shuffle_config: Optional["FileShuffleConfig"] = None,
        execution_idx: int = 0,
        excluded_read_unit_ids: Optional[AbstractSet[str]] = None,
    ) -> Iterable[FileManifest]:
        file_infos = self._iter_file_infos_for_list(
            paths,
            filesystem=filesystem,
            pruners=pruners,
            preserve_order=preserve_order,
            shuffle_config=shuffle_config,
            execution_idx=execution_idx,
            excluded_read_unit_ids=excluded_read_unit_ids,
        )
        # Whole files were dropped above; row-group ids are applied by the
        # footer reader once it knows each file's row groups.
        yield from self._process_file_infos(
            file_infos,
            filesystem=filesystem,
            pruners=pruners,
            preserve_order=preserve_order,
            predicate=predicate,
            limit=limit,
            projected_columns=projected_columns,
            shuffle_config=shuffle_config,
            execution_idx=execution_idx,
            excluded_read_unit_ids=excluded_read_unit_ids,
        )

    def list_files_from_file_infos(
        self,
        file_infos: Iterable[FileInfo],
        *,
        filesystem: Optional["FileSystem"],
        pruners: Optional[List["FilePruner"]] = None,
        preserve_order: bool = False,
        predicate: Optional["Expr"] = None,
        limit: Optional[int] = None,
        projected_columns: Optional[List[str]] = None,
        shuffle_config: Optional["FileShuffleConfig"] = None,
        execution_idx: int = 0,
        excluded_read_unit_ids: Optional[AbstractSet[str]] = None,
    ) -> Iterable[FileManifest]:
        if pruners:
            file_infos = (
                info
                for info in file_infos
                if all(pruner.should_include(info.path) for pruner in pruners)
            )
        if excluded_read_unit_ids:
            file_infos = (
                info for info in file_infos if info.path not in excluded_read_unit_ids
            )
        if shuffle_config is not None:
            file_infos = _shuffle_file_infos(
                list(file_infos), seed=shuffle_config.get_seed(execution_idx)
            )
        yield from self._process_file_infos(
            file_infos,
            filesystem=filesystem,
            pruners=pruners,
            preserve_order=preserve_order,
            predicate=predicate,
            limit=limit,
            projected_columns=projected_columns,
            shuffle_config=shuffle_config,
            execution_idx=execution_idx,
            excluded_read_unit_ids=excluded_read_unit_ids,
        )

    def _process_file_infos(
        self,
        file_infos: Iterable[FileInfo],
        *,
        filesystem: Optional["FileSystem"],
        pruners: Optional[List["FilePruner"]],
        preserve_order: bool,
        predicate: Optional["Expr"],
        limit: Optional[int],
        projected_columns: Optional[List[str]],
        shuffle_config: Optional["FileShuffleConfig"],
        execution_idx: int,
        excluded_read_unit_ids: Optional[AbstractSet[str]],
    ) -> Iterator[FileManifest]:
        partition_pruner = next(
            (
                pruner
                for pruner in pruners or []
                if isinstance(pruner, PartitionPredicatePruner)
            ),
            None,
        )
        shuffle_row_groups = (
            shuffle_config is not None and shuffle_config.small_chunks_shuffle
        )
        coalesce_bytes = self._coalesce_bytes
        if shuffle_row_groups:
            coalesce_bytes = max(coalesce_bytes, self._small_shuffle_chunk_size)
        # Without a limit, a file whose folders supply every projected column is
        # answered from row counts: an empty projection is a ``count()``, and
        # ``groupby("year").count()`` projects the folder column ``year``. The
        # reader yields those rows first, so ``preserve_order`` keeps only counts.
        footer_answer_columns = (
            frozenset(projected_columns)
            if limit is None
            and projected_columns is not None
            and not (preserve_order and projected_columns)
            else None
        )
        file_infos = iter(file_infos)
        # One more than the cutoff tells whether the listing goes past it.
        first_files = list(itertools.islice(file_infos, self._max_inline_files + 1))
        reader_kwargs = dict(
            filesystem=filesystem,
            filter_expr=predicate,
            projected_cols=projected_columns,
            coalesce_bytes=coalesce_bytes,
            excluded_read_unit_ids=excluded_read_unit_ids,
            partitioning=self._partitioning,
            partition_pruner=partition_pruner,
            logical_schema=self._logical_schema,
            format_kwargs=self._format_kwargs,
            read_schema=self._read_schema,
            synthesized_columns=self._synthesized_columns,
            sizing_config=self._sizing_config,
            retried_io_errors=self._retried_io_errors,
            io_retry_max_attempts=self._io_retry_max_attempts,
            footer_answer_columns=footer_answer_columns,
        )
        inline = self._max_inline_files > 0
        with _inline_footer_reader(
            inline, self._inline_io_concurrency(), **reader_kwargs
        ) as reader, reader_actor_pool(
            FooterReaderActor,
            num_actors=self._num_actors,
            io_concurrency=self._io_concurrency,
            **reader_kwargs,
        ) as pool:
            if inline and len(first_files) > self._max_inline_files:
                pool.start()
            manifests = self._read_footers(
                pool, reader, itertools.chain(first_files, file_infos), limit
            )
            if shuffle_row_groups:
                assert shuffle_config is not None
                manifests = _shuffle_row_group_runs(
                    manifests,
                    seed=shuffle_config.get_seed(execution_idx),
                    max_rows_per_output=self._max_paths_per_output,
                )
            yield from manifests

    def _inline_io_concurrency(self) -> int:
        columns = len(self._read_schema) if self._read_schema is not None else 0
        threads = _INLINE_COLUMN_BUDGET // max(1, columns)
        threads = max(_MIN_INLINE_IO_CONCURRENCY, threads)
        return min(self._io_concurrency, _MAX_INLINE_IO_CONCURRENCY, threads)

    def _read_footers(
        self,
        pool: LazyActorPool,
        inline_reader: Optional[FooterReader],
        file_infos: "Iterable[FileInfo]",
        limit: Optional[int],
    ) -> Iterator[FileManifest]:
        def submit(pool: LazyActorPool, batch: List[FileInfo]) -> Any:
            if inline_reader is not None and not pool.ready():
                values = self._listed_partition_values(batch) or {}
                return [
                    inline_reader.pool.submit(
                        inline_reader._read_and_chunk, file, values.get(file.path)
                    )
                    for file in batch
                ]
            # Streaming ``@ray.method``; stub types ``.remote`` as ``ObjectRef``
            # and don't preserve the method's keyword args.
            return pool.next_actor().read_footers.remote(
                batch,
                result_batch_size=self._result_batch_size,  # pyrefly: ignore[unexpected-keyword]
                partition_values=self._listed_partition_values(
                    batch
                ),  # pyrefly: ignore[unexpected-keyword]
            )

        delivered_fully_matched_rows = 0
        # A bounded window keeps listing roughly demand-driven (matters under a
        # limit) and memory flat; the pool is killed even on an early return.
        actor_window = max(1, self._max_inflight_batches)
        # Enough files to keep the inline threads busy, and few enough that little is
        # left to them once the actors are up.
        inline_window = min(
            actor_window,
            -(-2 * self._inline_io_concurrency() // self._footer_batch_size),
        )

        def window() -> int:
            if inline_reader is not None and not pool.ready():
                return inline_window
            return actor_window

        for _batch, gen in dispatch_batches(
            pool, self._batches(file_infos), submit, window=window
        ):
            for ref in gen:  # blocks until this generator's next result lands
                if isinstance(ref, Future):
                    chunked_files = [ref.result()]
                else:
                    # Actor results, so they may be unpickled inside the guard. Fetch
                    # before yielding so the consumer doesn't run with the flag lifted.
                    with allow_unsafe_unpickling():
                        chunked_files = ray.get(ref)
                for chunked_file in chunked_files:
                    if not chunked_file.row_groups:
                        continue  # The file is empty or every row group was pruned.
                    yield _chunked_file_to_manifest(chunked_file)
                    if limit is not None:
                        # Count only fully-matched (exact-survivor) rows so
                        # stopping can never under-deliver under a filter.
                        delivered_fully_matched_rows += sum(
                            rg.num_rows
                            for rg in chunked_file.row_groups
                            if rg.fully_matched
                        )
                if limit is not None and delivered_fully_matched_rows >= limit:
                    # Stop listing; abandoned in-flight generators are
                    # cancelled when the pool is killed.
                    return

    def _listed_partition_values(
        self, files: List[FileInfo]
    ) -> Optional[Dict[str, Mapping[str, Any]]]:
        """The partition values of ``files`` by path, for a listing that brings them
        itself; ``None`` when the footer readers parse them from the paths."""
        return None

    def _batches(self, file_infos: "Iterable[FileInfo]") -> Iterator[List[FileInfo]]:
        # A file of unknown size stays in: its footer read either works (the
        # filesystem can still seek in it) or fails the read, as V1 does,
        # instead of silently dropping the file's rows.
        return batch_file_infos(file_infos, self._footer_batch_size)
