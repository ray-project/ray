"""Concrete ``DataSourceV2`` for ORC files."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Union

import pyarrow as pa
from typing_extensions import override

from ray._common.retry import call_with_retry
from ray.data._internal.datasource_v2.common.file_datasource_base import (
    _FileDatasourceBase,
)
from ray.data._internal.datasource_v2.common.file_reader import FileFormat
from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
    NonSamplingFileIndexer,
)
from ray.data._internal.datasource_v2.common.round_robin_partitioner import (
    RoundRobinPartitioner,
)
from ray.data._internal.datasource_v2.common.schema_inference import (
    infer_full_schema_from_files,
    infer_schema_from_files,
)
from ray.data._internal.datasource_v2.common.size_estimators import (
    SamplingInMemorySizeEstimator,
)
from ray.data._internal.datasource_v2.common.synthesized_columns import PathColumn
from ray.data._internal.datasource_v2.formats.orc.orc_file_reader import OrcFileReader
from ray.data._internal.datasource_v2.formats.orc.orc_scanner import OrcScanner
from ray.data._internal.datasource_v2.interfaces.file_indexer import FileIndexer
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
    FilePartitioner,
    PartitionHints,
)
from ray.data.context import DataContext
from ray.data.datasource.file_based_datasource import FileShuffleConfig
from ray.data.datasource.partitioning import Partitioning
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem


def _read_orc_schema(path: str, filesystem: "FileSystem", size: Optional[int]):
    import pyarrow.orc as orc

    def read():
        if filesystem is None:
            return orc.ORCFile(path).schema
        with filesystem.open_input_file(path) as source:
            return orc.ORCFile(source).schema

    return call_with_retry(
        read,
        description=f"read ORC schema for {path}",
        match=DataContext.get_current().retried_io_errors,
        max_attempts=DataContext.get_current().io_retry_max_attempts,
    )


@DeveloperAPI
class OrcDatasourceV2(_FileDatasourceBase):
    """V2 datasource that lists ORC files and reads them with ``OrcScanner``."""

    def __init__(
        self,
        paths: List[str],
        *,
        filesystem: Optional["FileSystem"] = None,
        partitioning: Optional[Partitioning] = None,
        file_extensions: Optional[List[str]] = None,
        ignore_missing_paths: bool = False,
        include_paths: bool = False,
        shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    ):
        super().__init__(paths, filesystem, name="OrcV2", wrap_retry=False)
        self._partitioning = partitioning
        self._file_extensions = file_extensions
        self._ignore_missing_paths = ignore_missing_paths
        self._shuffle = shuffle
        self._synthesized_columns = (PathColumn(),) if include_paths else ()

    @override
    def _get_file_indexer(self) -> FileIndexer:
        return NonSamplingFileIndexer(ignore_missing_paths=self._ignore_missing_paths)

    @override
    def get_file_partitioner(
        self, *, hints: Optional[PartitionHints] = None
    ) -> Optional[FilePartitioner]:
        if hints is None:
            return None
        reader = OrcFileReader(format=FileFormat.ORC, filesystem=self._filesystem)
        return RoundRobinPartitioner(SamplingInMemorySizeEstimator(reader), hints=hints)

    @override
    def infer_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        assert sample is not None
        if len(sample) == 0:
            return pa.schema([])
        sample_paths: List[str] = sample.paths.tolist()
        filesystem = self._filesystem

        def _read_schema(path: str) -> pa.Schema:
            return _read_orc_schema(path, filesystem, None)

        schema = infer_schema_from_files(sample_paths, _read_schema, format_name="ORC")

        return self._augment_schema_with_partitions(schema, sample)

    @override
    def infer_full_schema(
        self, sample: FileManifest, *, ray_remote_args: Dict[str, Any]
    ) -> pa.Schema:
        if type(self).infer_schema is not OrcDatasourceV2.infer_schema or not len(
            sample
        ):
            return self.infer_schema(sample)
        schema = infer_full_schema_from_files(
            sample,
            self._filesystem,
            format_name="ORC",
            read_schema=_read_orc_schema,
            ray_remote_args=ray_remote_args,
            supports_distributed_reads=self.supports_distributed_reads,
        )
        if schema is None:
            return self.infer_schema(sample)
        return self._augment_schema_with_partitions(schema, sample)

    @override
    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"] = None,
        **options,
    ) -> OrcScanner:
        return OrcScanner(
            schema=schema,
            filesystem=filesystem or self._filesystem,
            partitioning=options.get("partitioning", self._partitioning),
            synthesized_columns=self._synthesized_columns,
            target_block_size=DataContext.get_current().target_max_block_size,
        )
