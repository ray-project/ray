"""The video ``Scanner``: the read's options plus the optimizer's pushdowns."""

from dataclasses import dataclass
from typing import Literal, Optional, Tuple

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_scanner import (
    FileStreamScanner,
)
from ray.data._internal.datasource_v2.formats.video.video_reader import VideoReader
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class VideoScanner(FileStreamScanner):
    """Scanner for video files on DataSource V2.

    Supports column pruning, a per-task row limit and partition pruning, as
    :class:`FileStreamScanner` does; not filter pushdown. ``schema`` is
    ``None``: a frame's shape depends on the file, so the dataset's schema
    comes from the first block read.
    """

    # Overrides the base field: a frame's shape is known only after decoding.
    schema: Optional[pa.Schema] = None
    include_timestamps: bool = False
    fps: Optional[int] = None
    resize: Optional[Tuple[int, int]] = None
    decode_device: Literal["cpu", "cuda"] = "cpu"

    @override
    def read_schema(self) -> Optional[pa.Schema]:
        return self.schema

    @override
    def create_reader(self) -> VideoReader:
        return VideoReader(
            include_timestamps=self.include_timestamps,
            fps=self.fps,
            resize=self.resize,
            decode_device=self.decode_device,
            **self._reader_kwargs(),
        )
