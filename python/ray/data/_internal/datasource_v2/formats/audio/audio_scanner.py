"""The audio ``Scanner``: the read's options plus the optimizer's pushdowns."""

from dataclasses import dataclass
from typing import Any, Dict

from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_scanner import (
    FileStreamScanner,
)
from ray.data._internal.datasource_v2.formats.audio.audio_reader import (
    DEFAULT_DTYPE,
    AudioReader,
)
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class AudioScanner(FileStreamScanner):
    """Scanner for audio files on DataSource V2.

    Supports column pruning, a per-task row limit and partition pruning.

    Attributes:
        dtype: Type to decode samples to.
        check_dtype: Whether ``dtype`` was inferred from a sample of the files, so
            a file with a wider type must raise instead of losing precision.
    """

    dtype: str = DEFAULT_DTYPE
    check_dtype: bool = False

    @override
    def create_reader(self) -> AudioReader:
        kwargs: Dict[str, Any] = self._reader_kwargs()
        return AudioReader(dtype=self.dtype, check_dtype=self.check_dtype, **kwargs)
