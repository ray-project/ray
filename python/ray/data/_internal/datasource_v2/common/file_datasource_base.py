"""File-path storage, partitioning and schema tail shared by file datasources."""

from __future__ import annotations

from typing import TYPE_CHECKING, List, Literal, Optional, Tuple, Union

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.partitioning_utils import (
    resolve_partitioning,
)
from ray.data._internal.datasource_v2.interfaces.datasource_v2 import (
    DatasourceCategory,
    FileDataSourceV2,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.util import (
    RetryingPyFileSystem,
    _is_local_scheme,
    _normalize_paths_to_strings,
)
from ray.data.context import DataContext
from ray.data.datasource.file_based_datasource import FileShuffleConfig
from ray.data.datasource.partitioning import (
    Partitioning,
    PathPartitionParser,
    _partition_field_types_to_pa_schema,
)
from ray.data.datasource.path_util import _resolve_paths_and_filesystem

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem

    from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
        SynthesizedColumn,
    )


class _FileDatasourceBase(FileDataSourceV2):
    """File-path storage, partitioning and schema tail shared by file datasources.

    Subclasses set the attributes below in ``__init__``.
    """

    _partitioning: Optional[Partitioning]
    _file_extensions: Optional[List[str]]
    _shuffle: Optional[Union[Literal["files"], FileShuffleConfig]]
    _synthesized_columns: Tuple[SynthesizedColumn, ...]

    def __init__(
        self,
        paths: List[str],
        filesystem: Optional["FileSystem"],
        *,
        name: str,
        wrap_retry: bool = True,
    ) -> None:
        super().__init__(name=name, category=DatasourceCategory.FILE_BASED)
        # Check ``local://`` against the original paths; resolving strips the scheme.
        self._supports_distributed_reads = not _is_local_scheme(paths)
        resolved_paths, resolved_filesystem = _resolve_paths_and_filesystem(
            paths, filesystem
        )
        self._paths = resolved_paths
        # The resolved paths above lose their URI scheme; lineage tracking
        # reads the caller's paths through ``source_paths``.
        self._source_paths = _normalize_paths_to_strings(paths)
        # Retry ``DataContext.retried_io_errors`` on every filesystem call (listing,
        # schema inference and reads), so one transient error doesn't fail the read.
        if wrap_retry:
            resolved_filesystem = RetryingPyFileSystem.wrap(
                resolved_filesystem,
                retryable_errors=DataContext.get_current().retried_io_errors,
            )
        self._filesystem = resolved_filesystem

    @property
    @override
    def paths(self) -> List[str]:
        return self._paths

    @property
    @override
    def source_paths(self) -> List[str]:
        """The caller's paths, with URI schemes kept."""
        return self._source_paths

    @property
    @override
    def filesystem(self) -> "FileSystem":
        return self._filesystem

    @property
    @override
    def file_extensions(self) -> Optional[List[str]]:
        return self._file_extensions

    @property
    @override
    def shuffle(self) -> Optional[Union[Literal["files"], FileShuffleConfig]]:
        return self._shuffle

    @property
    @override
    def schema_needs_file_sample(self) -> bool:
        # Sampled paths decide the partition columns and report "no files found".
        return True

    @override
    def resolve_partitioning(
        self, sample: Optional[FileManifest]
    ) -> Optional[Partitioning]:
        paths = sample.paths.tolist() if sample is not None else []
        return resolve_partitioning(self._partitioning, paths)

    def _check_partition_field_clash(
        self, partition_names: List[str], column_names: List[str]
    ) -> None:
        """Reject partition columns that clash with data columns; no check by default."""

    def _augment_schema_with_partitions(
        self, schema: pa.Schema, sample: Optional[FileManifest]
    ) -> pa.Schema:
        """Append path-derived partition columns and synthesized columns."""
        sample_paths = sample.paths.tolist() if sample is not None else []
        resolved_partitioning = self.resolve_partitioning(sample)
        if resolved_partitioning is not None:
            parser = PathPartitionParser(resolved_partitioning)
            partition_names = list(
                dict.fromkeys(
                    name for path in sample_paths for name in parser(path).keys()
                )
            )
            self._check_partition_field_clash(partition_names, schema.names)
            if partition_names:
                partition_schema = _partition_field_types_to_pa_schema(
                    field_names=partition_names,
                    field_types=resolved_partitioning.field_types or {},
                )
                for name in partition_names:
                    if schema.get_field_index(name) == -1:
                        schema = schema.append(partition_schema.field(name))
        for column in self._synthesized_columns:
            index = schema.get_field_index(column.name)
            field = pa.field(column.name, column.type)
            if index == -1:
                schema = schema.append(field)
            elif schema.field(index).type != column.type:
                schema = schema.set(index, field)
        return schema
