"""``FileStreamDatasourceV2``: the shared datasource for :class:`FileStreamReader`
formats.

Each file is one read unit, read whole. The schema is the format's data
columns, the partition columns found in the sampled paths, and the
synthesized columns (``path`` for ``include_paths``). No file is opened while
planning: read tasks are sized by :meth:`FileStreamDatasourceV2._size_estimator`,
bytes on disk unless a format estimates its decoded size.
"""

from __future__ import annotations

from abc import abstractmethod
from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Union

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_datasource_base import (
    _FileDatasourceBase,
)
from ray.data._internal.datasource_v2.common.file_stream_reader import (
    _raise_on_partition_field_clash,
)
from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
    NonSamplingFileIndexer,
)
from ray.data._internal.datasource_v2.common.round_robin_partitioner import (
    RoundRobinPartitioner,
)
from ray.data._internal.datasource_v2.common.size_estimators import (
    OnDiskSizeEstimator,
)
from ray.data._internal.datasource_v2.common.synthesized_columns import PathColumn
from ray.data._internal.datasource_v2.interfaces.file_indexer import FileIndexer
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
    FilePartitioner,
    PartitionHints,
)
from ray.data._internal.datasource_v2.interfaces.in_memory_size_estimator import (
    InMemorySizeEstimator,
)
from ray.data.datasource.file_based_datasource import FileShuffleConfig
from ray.data.datasource.partitioning import Partitioning
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem

    from ray.data._internal.datasource_v2.common.file_stream_scanner import (
        FileStreamScanner,
    )


@DeveloperAPI
class FileStreamDatasourceV2(_FileDatasourceBase):
    """V2 datasource for formats read whole from a byte stream.

    Subclass it with the format's name, implement :meth:`_infer_file_schema`
    for its data columns and :meth:`create_scanner` for its scanner, built on
    :meth:`_scanner_kwargs`.
    """

    def __init__(
        self,
        paths: List[str],
        *,
        name: str,
        filesystem: Optional["FileSystem"] = None,
        open_stream_args: Optional[Dict[str, Any]] = None,
        partitioning: Optional[Partitioning] = None,
        file_extensions: Optional[List[str]] = None,
        ignore_missing_paths: bool = False,
        include_paths: bool = False,
        shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    ):
        super().__init__(paths, filesystem, name=name)
        self._open_stream_args = dict(open_stream_args or {})
        self._partitioning = partitioning
        self._file_extensions = file_extensions
        self._ignore_missing_paths = ignore_missing_paths
        self._shuffle = shuffle
        self._synthesized_columns = (PathColumn(),) if include_paths else ()

    @override
    def _get_file_indexer(self) -> FileIndexer:
        """One listing row per file. An empty file is a valid file, as in V1."""
        return NonSamplingFileIndexer(
            ignore_missing_paths=self._ignore_missing_paths, keep_empty_files=True
        )

    @override
    def get_file_partitioner(
        self, *, hints: Optional[PartitionHints] = None
    ) -> Optional[FilePartitioner]:
        if hints is None:
            return None
        return RoundRobinPartitioner(self._size_estimator(), hints=hints)

    def _size_estimator(self) -> InMemorySizeEstimator:
        """Estimate each file's decoded size, which sizes the read tasks.

        Defaults to bytes on disk, as V1 does for binary files, without
        opening any. A format that decodes to many times its encoded size,
        such as images or video, overrides this so a read task's peak decoded
        memory stays near its target.
        """
        return OnDiskSizeEstimator()

    @abstractmethod
    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        """Return the schema of the columns the reader decodes from a file.

        Partition and synthesized columns are appended by :meth:`infer_schema`.
        A fixed schema needs no file opened; a format whose types depend on the
        data may read from ``sample``, which lists up to 16 files.
        """
        ...

    @override
    def infer_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        schema = self._infer_file_schema(sample)
        return self._augment_schema_with_partitions(schema, sample)

    @override
    def _check_partition_field_clash(
        self, partition_names: List[str], column_names: List[str]
    ) -> None:
        _raise_on_partition_field_clash(partition_names, column_names)

    def _scanner_kwargs(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"],
        options: Dict[str, Any],
    ) -> Dict[str, Any]:
        """The ``FileStreamScanner`` arguments shared by every format; a
        subclass's :meth:`create_scanner` adds its own."""
        return dict(
            schema=schema,
            filesystem=filesystem or self._filesystem,
            open_stream_args=dict(self._open_stream_args),
            partitioning=options.get("partitioning", self._partitioning),
            synthesized_columns=self._synthesized_columns,
        )

    @abstractmethod
    @override
    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> "FileStreamScanner":
        ...
