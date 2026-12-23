"""Concrete ``DataSourceV2`` for audio files, behind ``read_audio``."""

from __future__ import annotations

import io
from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Union

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.common.open_stream import (
    open_file_stream,
    resolve_compression,
)
from ray.data._internal.datasource_v2.common.size_estimators import (
    SamplingInMemorySizeEstimator,
)
from ray.data._internal.datasource_v2.formats.audio.audio_reader import (
    DEFAULT_DTYPE,
    AudioReader,
    audio_schema,
    dtype_of_schema,
    native_dtype,
    validate_dtype,
    widest_dtype,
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

    The schema is ``amplitude`` and ``sample_rate``, the partition columns
    found in the sampled paths, and ``path`` for ``include_paths``. The type of
    ``amplitude`` is ``dtype``, or else the widest type the sampled files store.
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
        dtype: Optional[Any] = None,
    ):
        """Initialize the datasource.

        Args:
            paths: Files or directories to read.
            filesystem: Filesystem the paths resolve against.
            open_stream_args: Arguments for ``open_input_stream``.
            partitioning: Path partitioning whose values become columns.
            file_extensions: Extensions of the files to read.
            ignore_missing_paths: Skip paths that don't exist.
            include_paths: Add a ``path`` column.
            shuffle: Shuffle the input files.
            dtype: Type to decode samples to, one of ``float64``, ``float32``,
                ``int32`` and ``int16``. If ``None``, it is the widest type the
                sampled files store, and a file that stores a wider one raises.
        """
        self._dtype = validate_dtype(dtype) if dtype is not None else None
        # The type ``amplitude`` is planned as. Planning infers the schema, which
        # sets this, before it asks for the partitioner that sizes read tasks.
        self._planned_dtype = self._dtype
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
        reader = AudioReader(
            filesystem=self._filesystem,
            open_stream_args=self._open_stream_args,
            dtype=self._planned_dtype or DEFAULT_DTYPE,
        )
        return SamplingInMemorySizeEstimator(reader)

    @override
    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        self._planned_dtype = self._dtype or self._infer_dtype(sample)
        return audio_schema(self._planned_dtype)

    def _infer_dtype(self, sample: Optional[FileManifest]) -> str:
        """Return the widest type the sampled files store, from their headers.

        A file that is compressed, such as ``.wav.gz``, is decompressed whole to
        read its header. An uncompressed file is read for its header only.
        """
        import soundfile

        dtypes = []
        for path in sample.paths.tolist() if sample is not None else []:
            try:
                dtypes.append(native_dtype(self._read_subtype(soundfile, path)))
            except Exception:
                # An unreadable file, such as a corrupt ``.wav.gz`` or
                # ``.wav.snappy``, fails its own read, not the planning. Opening
                # a compressed file can raise any of several library errors.
                continue
        return widest_dtype(dtypes) if dtypes else DEFAULT_DTYPE

    def _read_subtype(self, soundfile: Any, path: str) -> str:
        if resolve_compression(path, self._open_stream_args) is not None:
            with open_file_stream(
                path, self._filesystem, self._open_stream_args
            ) as stream:
                return soundfile.info(io.BytesIO(stream.read())).subtype
        # Header only: the file is opened for random access, not read whole.
        with self._filesystem.open_input_file(path) as file:
            return soundfile.info(file).subtype

    @override
    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> AudioScanner:
        return AudioScanner(
            **self._scanner_kwargs(schema, filesystem, options),
            dtype=dtype_of_schema(schema),
            check_dtype=self._dtype is None,
        )
