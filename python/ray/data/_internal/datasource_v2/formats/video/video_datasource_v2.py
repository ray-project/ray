"""``VideoDatasourceV2``: ``read_videos`` on DataSource V2.

A port of V1 ``VideoDatasource`` onto the shared byte-stream classes: each
file is one read unit, read whole and decoded by :class:`VideoReader`, with
decord on the CPU or, with ``decode_device="cuda"``, on the GPU's hardware
decoder. Parameters, rows and errors match V1. Unlike other
byte-stream formats, no schema is inferred while planning: a frame's shape
depends on the file, and opening a video on the driver would download it
whole, so the schema comes from the first block read.

Read tasks are sized by an estimate of decoded size, ``VIDEO_ENCODING_RATIO``
times the file's size: a video of a few megabytes gets its own read task,
where sizing by bytes on disk would pack several into one.

The scanner supports column pruning, a per-task row limit and partition
pruning; not filter pushdown.
"""

from typing import TYPE_CHECKING, Any, List, Literal, Optional, Tuple

import numpy as np
import pyarrow as pa
from typing_extensions import override

from ray.data._internal import video_decode
from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.video.video_scanner import (
    VideoScanner,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.in_memory_size_estimator import (
    InMemorySizeEstimator,
)
from ray.data._internal.util import _check_import
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem


# Decoded RGB bytes per byte of file, at full resolution: 265 for 720p H.264
# (basketball.mp4), 56 and 88 for 256x256 AV1 (LeRobot libero-mini).
# Overestimating only gives a file its own read task.
VIDEO_ENCODING_RATIO = 100


class _VideoSizeEstimator(InMemorySizeEstimator):
    """Estimates a video's decoded size as a fixed multiple of its file size."""

    def estimate_in_memory_sizes(self, manifest: FileManifest) -> np.ndarray:
        return VIDEO_ENCODING_RATIO * manifest.file_sizes


@DeveloperAPI
class VideoDatasourceV2(FileStreamDatasourceV2):
    """V2 datasource for video files, decoded with decord or NVDEC."""

    def __init__(
        self,
        paths: List[str],
        *,
        include_timestamps: bool = False,
        fps: Optional[int] = None,
        resize: Optional[Tuple[int, int]] = None,
        decode_device: Literal["cpu", "cuda"] = "cpu",
        **kwargs: Any,
    ):
        """Initialize the datasource.

        Args:
            paths: Video files or directories to read.
            include_timestamps: Whether to add each frame's ``[start, end]``
                presentation time as ``frame_timestamp``.
            fps: Keep about this many frames per second; every frame if
                ``None``.
            resize: Resize frames to ``(height, width)`` while decoding.
            decode_device: ``"cpu"`` decodes with decord; ``"cuda"`` with the
                GPU's hardware decoder (NVDEC), through torchcodec. Read tasks
                must reserve a GPU for ``"cuda"``.
            **kwargs: :class:`FileStreamDatasourceV2` arguments.
        """
        video_decode.validate_decode_device(decode_device)
        # torchcodec loads torch and FFmpeg, so for "cuda" it's checked where
        # frames are decoded, in `video_decode.open_decoder`, not on a driver
        # that may have neither.
        if decode_device == "cpu":
            _check_import(self, module="decord", package="decord")
        video_decode.validate_fps(fps)
        video_decode.validate_resize(resize)
        super().__init__(paths, name="Video", **kwargs)
        self._include_timestamps = include_timestamps
        self._fps = fps
        self._resize = resize
        self._decode_device = decode_device

    @override
    def _size_estimator(self) -> InMemorySizeEstimator:
        return _VideoSizeEstimator()

    @override
    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        # Never called: `infer_schema` below doesn't build on it.
        raise NotImplementedError

    @override
    def infer_schema(self, sample: Optional[FileManifest]) -> Optional[pa.Schema]:
        """Return ``None``, so the schema comes from the first block read."""
        return None

    @override
    def create_scanner(
        self,
        schema: Optional[pa.Schema],
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> VideoScanner:
        return VideoScanner(
            **self._scanner_kwargs(schema, filesystem, options),
            include_timestamps=self._include_timestamps,
            fps=self._fps,
            resize=self._resize,
            decode_device=self._decode_device,
        )
