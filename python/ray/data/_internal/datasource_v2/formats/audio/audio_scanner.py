"""The audio ``Scanner``: the read's options plus the optimizer's pushdowns."""

from dataclasses import dataclass

from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_scanner import (
    FileStreamScanner,
)
from ray.data._internal.datasource_v2.formats.audio.audio_reader import AudioReader
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class AudioScanner(FileStreamScanner):
    """Scanner for audio files on DataSource V2.

    Supports column pruning, a per-task row limit and partition pruning.
    """

    @override
    def create_reader(self) -> AudioReader:
        return AudioReader(**self._reader_kwargs())
