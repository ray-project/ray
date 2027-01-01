"""Concrete ``DataSourceV2`` for Parquet files.

Wires the V2 listing (`NonSamplingFileIndexer`, driven by the upstream
`ListFiles` op), scanning (`ParquetScanner`), and reading
(`ParquetFileReader`) components against a user-supplied path set.
Constructed from `read_api.read_parquet` when
`DataContext.use_datasource_v2` is set.
"""

from __future__ import annotations

from functools import partial
import logging
from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Union

import pyarrow as pa
from typing_extensions import override

from ray._common.utils import env_bool, env_integer
from ray.data._internal.arrow_block import _is_user_visible_column
from ray.data._internal.datasource_v2.common.partitioning_utils import (
    resolve_partitioning,
)
from ray.data._internal.datasource_v2.common.schema_inference import (
    FullSchemaInferenceResult,
    _metadata_cache_enabled,
    infer_full_schema_from_files,
    infer_full_schema_with_metadata_from_files,
    infer_schema_from_files,
)
from ray.data._internal.datasource_v2.common.synthesized_columns import (
    INCLUDE_PATHS_COLUMN_NAME,
    ROW_HASH_COLUMN_NAME,
    PathColumn,
    RowHashColumn,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
    ParquetScanner,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_utils import (
    check_for_legacy_tensor_type,
    make_parquet_format,
    resolve_parquet_options,
)
from ray.data._internal.datasource_v2.interfaces.datasource_v2 import (
    DatasourceCategory,
    FileDataSourceV2,
)
from ray.data._internal.datasource_v2.interfaces.file_indexer import FileIndexer
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
    SynthesizedColumn,
)
from ray.data._internal.util import (
    MiB,
    RetryingPyFileSystem,
    _is_local_scheme,
    _normalize_paths_to_strings,
    call_with_retry,
    filesystem_for_sized_opens,
)
from ray.data.context import DataContext
from ray.data.datasource.partitioning import (
    Partitioning,
    PartitionStyle,
    _partition_field_types_to_pa_schema,
)
from ray.data.datasource.path_util import _resolve_paths_and_filesystem
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    import pyarrow.dataset as pds
    import pyarrow.parquet
    from pyarrow.fs import FileSystem

    from ray.data._internal.datasource_v2.common.online_bin_packer import (
        OnlineBinPacker,
    )
    from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
        PartitionHints,
    )
    from ray.data.datasource.file_based_datasource import FileShuffleConfig

logger = logging.getLogger(__name__)


def _read_parquet_metadata(
    path: str,
    filesystem: "FileSystem",
    size: Optional[int],
    *,
    context: Optional[DataContext] = None,
    format_kwargs: Optional[Dict[str, Any]] = None,
    fragment_scan_options: Optional["pds.ParquetFragmentScanOptions"] = None,
) -> "pyarrow.parquet.FileMetaData":
    import pyarrow.parquet as pq
    from pyarrow.fs import LocalFileSystem

    if filesystem is None and not format_kwargs and fragment_scan_options is None:
        return pq.read_metadata(path)
    filesystem = filesystem_for_sized_opens(filesystem or LocalFileSystem())
    fragment = make_parquet_format(format_kwargs, fragment_scan_options).make_fragment(
        path, filesystem=filesystem, file_size=size
    )
    if context is None:
        context = DataContext.get_current()
    return call_with_retry(
        lambda: fragment.metadata,
        description=f"read Parquet footer for {path}",
        match=context.retried_io_errors,
        max_attempts=context.io_retry_max_attempts,
    )


def _read_parquet_schema(
    path: str,
    filesystem: "FileSystem",
    size: Optional[int],
    *,
    format_kwargs: Optional[Dict[str, Any]] = None,
    fragment_scan_options: Optional["pds.ParquetFragmentScanOptions"] = None,
) -> pa.Schema:
    if not format_kwargs and fragment_scan_options is None:
        if filesystem is None:
            import pyarrow.parquet as pq

            return pq.read_schema(path)
        return _read_parquet_metadata(path, filesystem, size).schema.to_arrow_schema()

    from pyarrow.fs import LocalFileSystem

    fs = filesystem_for_sized_opens(filesystem or LocalFileSystem())
    fragment = make_parquet_format(format_kwargs, fragment_scan_options).make_fragment(
        path, filesystem=fs, file_size=size
    )
    context = DataContext.get_current()
    return call_with_retry(
        lambda: fragment.physical_schema,
        description=f"read Parquet schema for {path}",
        match=context.retried_io_errors,
        max_attempts=context.io_retry_max_attempts,
    )


def _read_parquet_schema_metadata(
    path: str,
    filesystem: "FileSystem",
    size: Optional[int],
    *,
    format_kwargs: Optional[Dict[str, Any]] = None,
    fragment_scan_options: Optional["pds.ParquetFragmentScanOptions"] = None,
) -> bytes:
    output = pa.BufferOutputStream()
    _read_parquet_metadata(
        path,
        filesystem,
        size,
        format_kwargs=format_kwargs,
        fragment_scan_options=fragment_scan_options,
    ).write_metadata_file(output)
    return output.getvalue().to_pybytes()


@DeveloperAPI
class ParquetDatasourceV2(FileDataSourceV2):
    """V2 Parquet datasource.

    Listing is delegated to :class:`NonSamplingFileIndexer` driven by the
    ``ListFiles`` logical op; scanning and reading are delegated to
    :class:`ParquetScanner` and :class:`ParquetFileReader`. Schema
    inference merges the supplied file sample's footers and augments with
    partition/path columns as configured.

    Args:
        paths: Input file or directory paths.
        filesystem: Filesystem used to resolve and read paths.
        partitioning: Partition layout for path-derived columns.
        file_extensions: File extensions to include, or None for all files.
        ignore_missing_paths: Whether to ignore missing input paths.
        skip_paths: Exact paths to exclude from the read.
        include_paths: Whether to add paths, or a nonempty output column name.
            Empty names, reserved names, and enabled ``row_hash`` conflicts
            raise ValueError. Non-default names must not match partition fields.
        include_row_hash: Whether to add deterministic row hashes.
        shuffle: File or row-group shuffle configuration.
        arrow_parquet_args: Parquet arguments retained by the datasource.
        schema: Optional schema override for file columns.
        parquet_format_kwargs: Options passed to the PyArrow Parquet format.
    """

    def __init__(
        self,
        paths: List[str],
        *,
        filesystem: Optional["FileSystem"] = None,
        partitioning: Optional[Partitioning] = Partitioning(PartitionStyle.HIVE),
        file_extensions: Optional[Union[List[str], tuple[str, ...]]] = ("parquet",),
        ignore_missing_paths: bool = False,
        skip_paths: Optional[Union[str, List[str]]] = None,
        include_paths: Union[bool, str] = False,
        include_row_hash: bool = False,
        shuffle: Optional[Union[Literal["files"], "FileShuffleConfig"]] = None,
        arrow_parquet_args: Optional[dict] = None,
        schema: Optional[pa.Schema] = None,
        parquet_format_kwargs: Optional[dict] = None,
    ):
        super().__init__(name="ParquetV2", category=DatasourceCategory.FILE_BASED)
        # Capture the ``local://`` check against the *original* paths;
        # ``_resolve_paths_and_filesystem`` below strips the scheme, so
        # introspecting ``self._paths`` after construction can't tell a
        # plain local path from a ``local://`` one. ``_supports_distributed_reads``
        # is exposed by the base-class ``supports_distributed_reads``
        # property and consumed by ``_read_datasource_v2``.
        self._supports_distributed_reads = not _is_local_scheme(paths)
        resolved_paths, resolved_filesystem = _resolve_paths_and_filesystem(
            paths, filesystem
        )
        self._paths: List[str] = resolved_paths
        # The resolved paths above lose their URI scheme; lineage tracking
        # reads the caller's paths through ``source_paths``.
        self._source_paths: List[str] = _normalize_paths_to_strings(paths)
        # Retry ``DataContext.retried_io_errors`` on every filesystem call --
        # listing, schema inference and reads -- as V1's ``ParquetDatasource``
        # does. Without this, the driver-side listing and footer reads fail on
        # the first transient error.
        self._filesystem = RetryingPyFileSystem.wrap(
            resolved_filesystem,
            retryable_errors=DataContext.get_current().retried_io_errors,
        )
        self._partitioning = partitioning
        self._file_extensions = (
            list(file_extensions) if file_extensions is not None else None
        )
        self._ignore_missing_paths = ignore_missing_paths
        # Resolve "skip_paths" through the same path normalization as the
        # input paths so exact-match comparison against the resolved paths the
        # indexer yields is apples-to-apples (scheme stripping, ``local://``
        # handling, etc.). Stored as a set for O(1) membership checks in the
        # per-file listing hot path.
        if skip_paths:
            # Accept a single path or any iterable of paths, mirroring how
            # ``paths`` is handled. Wrap a bare str/Path so it isn't iterated
            # (a str would split into characters and a Path isn't iterable at
            # all); other iterables (set, tuple) are materialized into a list
            # since ``_resolve_paths_and_filesystem`` only accepts
            # str/pathlib.Path/list.
            skip_paths_list = (
                [skip_paths]
                if isinstance(skip_paths, (str, Path))
                else list(skip_paths)
            )
            resolved_skip_paths, _ = _resolve_paths_and_filesystem(
                skip_paths_list, self._filesystem
            )
            self._skip_paths = frozenset(resolved_skip_paths)
        else:
            self._skip_paths = frozenset()
        if isinstance(include_paths, str) and not include_paths:
            raise ValueError("`include_paths` column name must be nonempty.")

        path_column_name = (
            include_paths
            if isinstance(include_paths, str)
            else INCLUDE_PATHS_COLUMN_NAME
        )
        self._path_column_name = path_column_name if include_paths else None
        # ``include_paths`` / ``include_row_hash`` become the columns the
        # reader appends to every batch; the scanner and reader only ever see
        # this tuple.
        synthesized_columns: List[SynthesizedColumn] = []
        if include_paths:
            if not _is_user_visible_column(path_column_name):
                raise ValueError("`include_paths` cannot use a reserved column name.")
            if include_row_hash and path_column_name == ROW_HASH_COLUMN_NAME:
                raise ValueError(
                    "`include_paths` column name conflicts with `row_hash`."
                )
            synthesized_columns.append(PathColumn(name=path_column_name))
        if include_row_hash:
            synthesized_columns.append(RowHashColumn())
        self._synthesized_columns = tuple(synthesized_columns)
        self._shuffle = shuffle
        (
            self._parquet_format_kwargs,
            self._fragment_scan_options,
        ) = resolve_parquet_options(arrow_parquet_args, parquet_format_kwargs)
        # User-supplied schema override. When set, ``infer_schema`` returns
        # it verbatim (plus partition/path augmentation) rather than reading
        # footers, and the scanner pins it on the pyarrow dataset so files
        # are cast to these types at scan time.
        self._user_schema = schema

    @property
    def paths(self) -> List[str]:
        return self._paths

    @property
    def source_paths(self) -> List[str]:
        return self._source_paths

    @property
    def filesystem(self) -> "FileSystem":
        return self._filesystem

    @property
    def partitioning(self) -> Optional[Partitioning]:
        return self._partitioning

    @property
    def file_extensions(self) -> Optional[List[str]]:
        return self._file_extensions

    @property
    def ignore_missing_paths(self) -> bool:
        return self._ignore_missing_paths

    @property
    def skip_paths(self) -> "frozenset[str]":
        return self._skip_paths

    @property
    def shuffle(self) -> Optional[Union[Literal["files"], "FileShuffleConfig"]]:
        return self._shuffle

    def _get_file_indexer(self) -> FileIndexer:
        # Parquet V2 reads always use the footer-based indexer: it reads each
        # file's footer on a ``FooterReader`` actor pool so listing rows carry
        # per-row-group stats, and predicate / limit / projection push-down
        # reach listing. Grouping those rows into read units is
        # ``get_file_partitioner``'s job.
        from ray.data._internal.datasource_v2.formats.parquet.footer_file_indexer import (
            FooterFileIndexer,
        )

        ctx = DataContext.get_current()
        return FooterFileIndexer(
            ignore_missing_paths=self._ignore_missing_paths,
            skip_paths=self._skip_paths,
            coalesce_bytes=env_integer("RAY_DATA_PARQUET_FOOTER_COALESCE_BYTES", 0),
            small_shuffle_chunk_size=ctx.small_shuffle_chunk_size,
            partitioning=self._partitioning,
            logical_schema=self._user_schema,
            format_kwargs=self._parquet_format_kwargs,
            fragment_scan_options=self._fragment_scan_options,
            synthesized_columns=[c.name for c in self._synthesized_columns],
            retried_io_errors=ctx.retried_io_errors,
            io_retry_max_attempts=ctx.io_retry_max_attempts,
        )

    @override
    def get_file_partitioner(
        self, *, hints: Optional["PartitionHints"] = None
    ) -> "OnlineBinPacker":
        # Listing rows carry per-row-group stats, so bin-pack them into read
        # units instead of size-estimating whole files.
        return make_row_group_bin_packer(shuffle=self._shuffle)

    @override
    def resolve_partitioning(
        self, sample: Optional[FileManifest]
    ) -> Optional[Partitioning]:
        """Return ``self._partitioning`` with path-discovered field names.

        Hive partitioning ships with ``field_names=None`` by default and
        discovers keys from the file path at plan time. Directory
        partitioning already carries ``field_names`` at construction and
        needs no discovery. Returns a fresh ``Partitioning`` rather than
        mutating ``self`` so schema inference stays side-effect-free.
        """
        # Parquet always receives the existing schema sample; discovery does
        # not list additional files or enlarge the sample.
        assert sample is not None, "Parquet always receives a sample"
        return resolve_partitioning(self._partitioning, sample.paths.tolist())

    @property
    @override
    def schema_needs_file_sample(self) -> bool:
        return True

    def infer_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        """Read Parquet footers from the sample manifest; unify and augment.

        When the sample has multiple files, their schemas are unified via
        ``unify_schemas_with_validation`` so a first file with all-null
        columns doesn't lock in ``null`` types that can't be cast to the
        actual types in later files.

        Pure: does not mutate ``self``. Partitioning field-name discovery
        is delegated to :meth:`resolve_partitioning` so the discovered
        ``Partitioning`` can flow through ``_read_datasource_v2`` into
        :meth:`create_scanner` without side effects.
        """
        # See ``resolve_partitioning``: ``None`` is reachable only for a
        # source that answers ``schema_needs_file_sample`` False.
        assert sample is not None, "Parquet always receives a sample"

        # Empty sample — typically means the user pointed ``read_parquet``
        # at an empty directory. Return an empty schema so the rest of
        # the plan stays valid; downstream ops produce zero blocks and
        # the executor runs through without error (matches V1).
        if len(sample) == 0:
            return self._user_schema if self._user_schema is not None else pa.schema([])

        sample_paths: List[str] = sample.paths.tolist()
        # Parquet footer reads against high-latency object stores
        # (S3, GCS) are ~50-100 ms each. Reading the sample's footers in
        # parallel keeps driver-side schema inference bounded by the
        # slowest single read rather than the sum. ``executor.map``
        # preserves input order, which matters because the unified
        # schema's field order follows the first schema's.
        #
        # With a filesystem, the footer is read through a fragment rather
        # than ``pq.read_schema``: a fragment takes the listing's file size,
        # which spares the open a request for it (a HEAD on S3).
        filesystem = self._filesystem
        file_sizes = dict(zip(sample_paths, sample.known_file_sizes))

        user_schema = self._user_schema
        if user_schema is not None:
            # Caller pinned the schema — skip footer reads. Partition/path
            # augmentation below still applies so downstream ops see the
            # synthesized columns.
            schema = user_schema
        else:
            format_kwargs = self._parquet_format_kwargs
            fragment_scan_options = self._fragment_scan_options

            def _read_schema(path: str):
                return _read_parquet_schema(
                    path,
                    filesystem,
                    file_sizes[path],
                    format_kwargs=format_kwargs,
                    fragment_scan_options=fragment_scan_options,
                )

            schema = infer_schema_from_files(
                sample_paths,
                _read_schema,
                format_name="Parquet",
                transform_schema=self._without_synthesized_columns,
            )

        return self._augment_schema(schema, sample)

    @override
    def infer_full_schema(
        self, sample: FileManifest, *, ray_remote_args: Dict[str, Any]
    ) -> pa.Schema:
        if (
            type(self).infer_schema is not ParquetDatasourceV2.infer_schema
            or self._user_schema is not None
            or not len(sample)
        ):
            return self.infer_schema(sample)
        if not self._parquet_format_kwargs and self._fragment_scan_options is None:
            read_schema = _read_parquet_schema
            read_schema_metadata = _read_parquet_schema_metadata
        else:
            read_schema = partial(
                _read_parquet_schema,
                format_kwargs=self._parquet_format_kwargs,
                fragment_scan_options=self._fragment_scan_options,
            )
            read_schema_metadata = partial(
                _read_parquet_schema_metadata,
                format_kwargs=self._parquet_format_kwargs,
                fragment_scan_options=self._fragment_scan_options,
            )
        schema = infer_full_schema_from_files(
            sample,
            self._filesystem,
            format_name="Parquet",
            read_schema=read_schema,
            ray_remote_args=ray_remote_args,
            supports_distributed_reads=self.supports_distributed_reads,
            read_schema_metadata=read_schema_metadata,
            transform_schema=self._without_synthesized_columns,
        )
        if schema is None:
            return self.infer_schema(sample)
        return self._augment_schema(schema, sample)

    @property
    def _retain_planning_metadata(self) -> bool:
        return (
            type(self).infer_full_schema is ParquetDatasourceV2.infer_full_schema
            and type(self).infer_schema is ParquetDatasourceV2.infer_schema
            and self._user_schema is None
            and not self._parquet_format_kwargs
            and self._fragment_scan_options is None
            and _metadata_cache_enabled()
        )

    def _infer_schema_and_row_count(
        self, sample: FileManifest
    ) -> FullSchemaInferenceResult:
        """Read each driver-side footer once for schema and row count."""
        paths = sample.paths.tolist()
        sizes = dict(zip(paths, sample.known_file_sizes))
        context = DataContext.get_current()
        total_rows: Optional[int] = 0
        lock = Lock()

        def read_schema(path: str) -> pa.Schema:
            nonlocal total_rows
            metadata = _read_parquet_metadata(
                path, self._filesystem, sizes[path], context=context
            )
            with lock:
                if total_rows is not None:
                    total_rows = (
                        total_rows + metadata.num_rows
                        if metadata.num_rows is not None
                        else None
                    )
            return metadata.schema.to_arrow_schema()

        schema = infer_schema_from_files(
            paths,
            read_schema,
            format_name="Parquet",
            transform_schema=self._without_synthesized_columns,
        )
        return FullSchemaInferenceResult(
            self._augment_schema(schema, sample), total_rows
        )

    @override
    def infer_full_schema_with_metadata(
        self, sample: FileManifest, *, ray_remote_args: Dict[str, Any]
    ) -> FullSchemaInferenceResult:
        # Cache settings must not bypass a subclass's schema hook.
        if not self._retain_planning_metadata or not len(sample):
            return super().infer_full_schema_with_metadata(
                sample, ray_remote_args=ray_remote_args
            )
        result = infer_full_schema_with_metadata_from_files(
            sample,
            self._filesystem,
            format_name="Parquet",
            read_metadata=_read_parquet_metadata,
            ray_remote_args=ray_remote_args,
            supports_distributed_reads=self.supports_distributed_reads,
            transform_schema=self._without_synthesized_columns,
        )
        if result is None:
            return self._infer_schema_and_row_count(sample)
        return FullSchemaInferenceResult(
            self._augment_schema(result.schema, sample), result.num_rows
        )

    def _without_synthesized_columns(self, schema: pa.Schema) -> pa.Schema:
        # Synthesized columns replace their physical counterparts, whose
        # types can differ across files.
        for column in self._synthesized_columns:
            index = schema.get_field_index(column.name)
            if index != -1:
                schema = schema.remove(index)
        return schema

    def _augment_schema(self, schema: pa.Schema, sample: FileManifest) -> pa.Schema:
        resolved_partitioning = self.resolve_partitioning(sample)
        if resolved_partitioning is not None:
            field_names = resolved_partitioning.field_names or []
            partition_pa_schema = _partition_field_types_to_pa_schema(
                field_names=field_names,
                field_types=resolved_partitioning.field_types or {},
            )
            for field_name in field_names:
                if schema.get_field_index(field_name) == -1:
                    pa_type = partition_pa_schema.field(field_name).type
                    schema = schema.append(pa.field(field_name, pa_type))

        # Append synthesized fields in the same order as the reader.
        for column in self._synthesized_columns:
            idx = schema.get_field_index(column.name)
            if idx != -1:
                schema = schema.remove(idx)
            schema = schema.append(pa.field(column.name, column.type))

        check_for_legacy_tensor_type(schema)
        return schema

    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> ParquetScanner:
        # Callers (``_read_datasource_v2``) supply the sample-resolved
        # ``Partitioning`` via ``options["partitioning"]`` so the
        # datasource itself stays immutable — fall back to the
        # constructor-provided one for direct users of this API.
        partitioning = options.get("partitioning", self._partitioning)
        if (
            self._path_column_name is not None
            and self._path_column_name != INCLUDE_PATHS_COLUMN_NAME
            and partitioning is not None
            and partitioning.field_names is not None
            and self._path_column_name in partitioning.field_names
        ):
            raise ValueError(
                "`include_paths` column name conflicts with a partition column."
            )
        return ParquetScanner(
            schema=schema,
            filesystem=filesystem or self._filesystem,
            partitioning=partitioning,
            synthesized_columns=self._synthesized_columns,
            shuffle=self._shuffle,
            ignore_prefixes=options.get("ignore_prefixes"),
            target_block_size=DataContext.get_current().target_max_block_size,
            parquet_format_kwargs=dict(self._parquet_format_kwargs),
            fragment_scan_options=self._fragment_scan_options,
        )


# Estimated decoded bytes one read task is packed to. It is set apart from the
# block size: tasks of one block were so short that their startup cost slowed reads.
DEFAULT_BIN_PACKING_BYTES = 512 * MiB


def make_row_group_bin_packer(
    shuffle: Optional[Union[Literal["files"], "FileShuffleConfig"]],
) -> "OnlineBinPacker":
    """Bin packer for the per-row-group listing rows ``FooterFileIndexer`` emits.

    Shared by every source whose listing goes through ``FooterFileIndexer``.

    Args:
        shuffle: The read's shuffle setting.

    Returns:
        The ``OnlineBinPacker``, configured from the environment.
    """
    from ray.data._internal.datasource_v2.common.online_bin_packer import (
        OnlineBinPacker,
    )
    from ray.data.datasource.file_based_datasource import FileShuffleConfig

    # Bins are budgeted on the estimated decoded size, whatever the block size.
    max_bin_bytes = env_integer(
        "RAY_DATA_PARQUET_BIN_PACKING_BYTES", DEFAULT_BIN_PACKING_BYTES
    )
    max_shared_open_bins = env_integer(
        "RAY_DATA_PARQUET_BIN_PACKING_MAX_SHARED_OPEN_BINS", 16
    )
    split_coalesced = env_bool("RAY_DATA_PARQUET_FOOTER_SPLIT_COALESCED", False)
    # A row-group shuffle feeds runs from many files interleaved; per-file
    # heavy bins would split them back apart, so pack everything shared.
    row_group_shuffle = (
        isinstance(shuffle, FileShuffleConfig) and shuffle.small_chunks_shuffle
    )
    isolate_heavy_files = not row_group_shuffle
    logger.debug(
        "OnlineBinPacker(max_bin_bytes=%d, max_shared_open_bins=%d, "
        "split_coalesced=%s, isolate_heavy_files=%s)",
        max_bin_bytes,
        max_shared_open_bins,
        split_coalesced,
        isolate_heavy_files,
    )
    return OnlineBinPacker(
        max_bin_bytes=max_bin_bytes,
        max_shared_open_bins=max_shared_open_bins,
        split_coalesced=split_coalesced,
        isolate_heavy_files=isolate_heavy_files,
    )
