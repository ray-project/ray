"""Shared ``FileDataSourceV2`` for newline-delimited formats (CSV and JSONL).

A subclass names the format and supplies three hooks: whether its options
allow splitting files at newlines (``_can_split_files``), how to read one
file's schema (``_read_file_schema``), and ``create_scanner``. The rest is
shared:

- Listing uses ``LineChunkFileIndexer``, which cuts large uncompressed files
  into ``chunk_size`` byte ranges, or ``NonSamplingFileIndexer`` when the
  file can't be split.
- ``RoundRobinPartitioner`` groups rows into read tasks by their bytes on
  disk, as V1 sizes CSV and JSON reads, weighing a chunk by its own bytes so
  a chunk the size of a block fills a task by itself. With
  ``preserve_order`` it fills one task at a time, in listing order.
- The plan-time schema is the unified schema of up to 16 sampled files, plus
  partition and synthesized columns.
"""

from __future__ import annotations

from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    FrozenSet,
    Iterable,
    List,
    Literal,
    Optional,
    Union,
)

import pyarrow as pa
from typing_extensions import override

from ray._common.utils import env_integer
from ray.data._internal.datasource_v2.common.file_datasource_base import (
    _FileDatasourceBase,
)
from ray.data._internal.datasource_v2.common.line_chunk_file_indexer import (
    LineChunkFileIndexer,
)
from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
    NonSamplingFileIndexer,
)
from ray.data._internal.datasource_v2.common.round_robin_partitioner import (
    RoundRobinPartitioner,
)
from ray.data._internal.datasource_v2.common.schema_inference import (
    infer_schema_from_files,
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
from ray.data._internal.util import MiB
from ray.data.datasource.file_based_datasource import FileShuffleConfig
from ray.data.datasource.partitioning import Partitioning
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem


# ``arrow_open_stream_args`` keys the CSV and JSON readers take.
OPEN_STREAM_V2_ARGS = frozenset({"compression", "buffer_size"})


def check_supported_args(
    arg_name: str, args: Iterable[str], supported: FrozenSet[str]
) -> None:
    """Raise ``ValueError`` naming the keys of ``args`` not in ``supported``.

    Args:
        arg_name: The ``read_*`` parameter the keys came from.
        args: The keys given.
        supported: The keys DataSourceV2 takes.
    """
    unsupported = sorted(set(args) - supported)
    if unsupported:
        raise ValueError(
            f"DataSourceV2 doesn't support {arg_name} {unsupported}. Supported "
            f"{arg_name}: {sorted(supported)}."
        )


@DeveloperAPI
class LineChunkableDatasourceV2(_FileDatasourceBase):
    """Base datasource for CSV and JSONL files read in byte-range chunks."""

    # Names the format in schema-merge errors.
    _FORMAT_NAME: str = ""

    def __init__(
        self,
        paths: List[str],
        *,
        name: str,
        filesystem: Optional["FileSystem"] = None,
        arrow_open_stream_args: Optional[Dict[str, Any]] = None,
        partitioning: Optional[Partitioning] = None,
        file_extensions: Optional[List[str]] = None,
        ignore_missing_paths: bool = False,
        include_paths: bool = False,
        shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    ):
        arrow_open_stream_args = arrow_open_stream_args or {}
        check_supported_args(
            "arrow_open_stream_args", arrow_open_stream_args, OPEN_STREAM_V2_ARGS
        )
        super().__init__(paths, filesystem, name=name)
        self._open_stream_args: Dict[str, Any] = arrow_open_stream_args
        self._partitioning = partitioning
        self._file_extensions = file_extensions
        self._ignore_missing_paths = ignore_missing_paths
        self._shuffle = shuffle
        self._synthesized_columns = (PathColumn(),) if include_paths else ()
        # Read once here and carried to the indexer and the readers, so both
        # map a chunk index to the same byte range.
        self._chunk_size = env_integer("RAY_DATA_LINE_CHUNK_BYTES", 128 * MiB)

    def _can_split_files(self) -> bool:
        """Whether every newline ends a row, so files can be cut at newlines."""
        return True

    def _read_file_schema(self, path: str) -> pa.Schema:
        """Return the schema pyarrow infers for one file."""
        raise NotImplementedError

    @override
    def _get_file_indexer(self) -> FileIndexer:
        if self._can_split_files():
            return LineChunkFileIndexer(
                chunk_size=self._chunk_size,
                ignore_missing_paths=self._ignore_missing_paths,
                open_stream_args=self._open_stream_args,
            )
        return NonSamplingFileIndexer(ignore_missing_paths=self._ignore_missing_paths)

    @override
    def get_file_partitioner(
        self, *, hints: Optional[PartitionHints] = None
    ) -> Optional[FilePartitioner]:
        if hints is None:
            return None
        return RoundRobinPartitioner(OnDiskSizeEstimator(), hints=hints)

    @override
    def infer_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        if sample is None or len(sample) == 0:
            return pa.schema([])
        sample_paths = sample.paths.tolist()
        schema = infer_schema_from_files(
            sample_paths, self._read_file_schema, format_name=self._FORMAT_NAME
        )
        return self._augment_schema_with_partitions(schema, sample)
