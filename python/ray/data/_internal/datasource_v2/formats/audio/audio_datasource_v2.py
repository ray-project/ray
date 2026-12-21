"""Concrete ``DataSourceV2`` for audio files, behind ``read_audio``."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Union

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.common.size_estimators import (
    SamplingInMemorySizeEstimator,
)
from ray.data._internal.datasource_v2.formats.audio.audio_reader import (
    AUDIO_SCHEMA,
    AudioReader,
)
from ray.data._internal.datasource_v2.formats.audio.audio_scanner import AudioScanner
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.in_memory_size_estimator import (
    InMemorySizeEstimator,
)
from ray.data._internal.util import _check_import
from ray.data.datasource.file_based_datasource import FileShuffleConfig
from ray.data.datasource.partitioning import Partitioning
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem


@DeveloperAPI
class AudioDatasourceV2(FileStreamDatasourceV2):
    """V2 datasource that lists audio files and decodes each into one row.

    The schema is fixed: ``amplitude`` and ``sample_rate``, the partition
    columns found in the sampled paths, and ``path`` for ``include_paths``.
    """

    def __init__(
        self,
        paths: List[str],
        *,
        filesystem: Optional["FileSystem"] = None,
        open_stream_args: Optional[Dict[str, Any]] = None,
        partitioning: Optional[Partitioning] = None,
        file_extensions: Optional[List[str]] = None,
        ignore_missing_paths: bool = False,
        include_paths: bool = False,
        shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    ):
        _check_import(self, module="soundfile", package="soundfile")
        super().__init__(
            paths,
            name="AudioV2",
            filesystem=filesystem,
            open_stream_args=open_stream_args,
            partitioning=partitioning,
            file_extensions=file_extensions,
            ignore_missing_paths=ignore_missing_paths,
            include_paths=include_paths,
            shuffle=shuffle,
        )

    @override
    def _size_estimator(self) -> InMemorySizeEstimator:
        """Size read tasks by decoded memory, not bytes on disk.

        Compressed formats such as MP3 and FLAC decode to many times their
        encoded size. This reads one file to measure that ratio.
        """
        return SamplingInMemorySizeEstimator(AudioReader(filesystem=self._filesystem))

    @override
    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        return AUDIO_SCHEMA

    @override
    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> AudioScanner:
        return AudioScanner(**self._scanner_kwargs(schema, filesystem, options))
