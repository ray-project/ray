"""The video ``Reader``: decodes each file, one row per frame.

Each file is read whole from one stream and decoded in order, as V1
``VideoDatasource`` does; with ``fps``, every ``frame_stride``-th frame is
kept. The rows are V1's: ``frame`` (``(H, W, 3)`` uint8), ``frame_index`` and,
with ``include_timestamps``, ``frame_timestamp`` (``[start, end]`` seconds).
V1 built one block per frame; this reader collects frames into tables of about
``DataContext.target_max_block_size`` bytes, or of the per-task row limit, so
``take(1)`` stops decoding early. A frame the projection drops is decoded, to
keep the frame count, but not converted or copied. With no planned schema to
check a projection against, ``FileStreamReader`` raises for a projected
column the read doesn't produce, as V1 does::

    file --open stream--> decord.VideoReader on the CPU --every stride-th
        frame--> rows --batched to the target block size--> Arrow tables

With ``decode_device="cuda"``, the GPU's hardware decoder (NVDEC) decodes,
through ``video_decode``; frames are sampled and resized on the GPU, and only
the projected columns are copied to host memory. A row limit caps the batch,
so ``take(1)`` decodes one frame. A read that keeps neither frames nor
timestamps, as ``count()`` does, decodes nothing: exact seek mode counts the
frames when the decoder opens::

    file --bytes--> video_decode.open_decoder (NVDEC) --iter_frames-->
        batches of target block size on the GPU --to host--> Arrow tables
"""

from typing import Any, Dict, Iterator, List, Literal, Optional, Tuple

import numpy as np
import pyarrow as pa
from typing_extensions import override

from ray.data._internal import video_decode
from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
)
from ray.data.block import BlockAccessor
from ray.util.annotations import DeveloperAPI

# decord's type for frame timestamps; GPU reads cast theirs to it, so both
# devices give one schema.
_TIMESTAMP_DTYPE = np.float32


@DeveloperAPI
class VideoReader(FileStreamReader):
    """Reads video files with decord or NVDEC, one row per kept frame."""

    def __init__(
        self,
        *,
        include_timestamps: bool = False,
        fps: Optional[int] = None,
        resize: Optional[Tuple[int, int]] = None,
        decode_device: Literal["cpu", "cuda"] = "cpu",
        **kwargs: Any,
    ):
        """Initialize the reader.

        Args:
            include_timestamps: Whether to add each frame's ``[start, end]``
                presentation time as ``frame_timestamp``.
            fps: Keep about this many frames per second; every frame if
                ``None``.
            resize: Resize frames to ``(height, width)`` while decoding.
            decode_device: ``"cpu"`` decodes with decord; ``"cuda"`` with the
                GPU's hardware decoder, through torchcodec.
            **kwargs: :class:`FileStreamReader` arguments.
        """
        super().__init__(**kwargs)
        self._include_timestamps = include_timestamps
        self._fps = fps
        self._resize = resize
        self._decode_device = decode_device

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        if self._decode_device == "cuda":
            yield from self._read_on_gpu(stream)
            return

        import decord

        from ray.data.context import DataContext

        load_args = {}
        if self._resize is not None:
            load_args = {"height": self._resize[0], "width": self._resize[1]}
        # `Any`, since decord has no type hints and the frame type pyrefly infers
        # depends on which deep learning frameworks are installed.
        reader: Any = decord.VideoReader(stream, **load_args)
        stride = video_decode.frame_stride(reader.get_avg_fps(), self._fps)
        with_frames = self._wants("frame")
        with_timestamps = self._include_timestamps and self._wants("frame_timestamp")
        target_bytes = DataContext.get_current().target_max_block_size
        limit = self._limit

        rows: Dict[str, List[Any]] = {}
        num_bytes = 0
        # Not `reader[index]`: that raises StopIteration for a file with fewer
        # frames than its header reports, where iterating just ends.
        for index, frame in enumerate(reader):
            if index % stride != 0:
                continue
            if with_frames:
                array = frame.asnumpy()
                rows.setdefault("frame", []).append(array)
                num_bytes += array.nbytes
            # Always kept, so a table has rows even when the projection keeps
            # no column, as for `count()`.
            rows.setdefault("frame_index", []).append(index)
            if with_timestamps:
                rows.setdefault("frame_timestamp", []).append(
                    reader.get_frame_timestamp(index)
                )
            # The base class stops reading once the limit is met, so a
            # table at the limit ends decoding there.
            if (target_bytes is not None and num_bytes >= target_bytes) or (
                limit is not None and len(rows["frame_index"]) >= limit
            ):
                yield _to_table(rows)
                rows, num_bytes = {}, 0
        if rows:
            yield _to_table(rows)

    def _read_on_gpu(self, stream: pa.NativeFile) -> Iterator[pa.Table]:
        # decord reads a file object whole too.
        decoder = video_decode.open_decoder(stream.read(), device="cuda")
        with_frames = self._wants("frame")
        with_timestamps = self._include_timestamps and self._wants("frame_timestamp")
        limit = self._limit
        if not with_frames and not with_timestamps:
            # Only frame indices, as for `count()`: none is decoded.
            indices = video_decode.sampled_frame_indices(decoder, fps=self._fps)
            frame_index = np.asarray(indices[:limit], dtype=np.int64)
            if len(frame_index):
                yield BlockAccessor.batch_to_block({"frame_index": frame_index})
            return

        frames_per_batch = video_decode.default_frames_per_batch(decoder.metadata)
        if limit is not None:
            # The base class stops reading once the limit is met.
            frames_per_batch = min(frames_per_batch, limit)
        # `frame_index` is always kept, as on the CPU.
        names = [
            name
            for name in ("frame", "frame_index", "frame_timestamp")
            if name == "frame_index" or self._wants(name)
        ]
        batches = video_decode.iter_frames(
            decoder,
            fps=self._fps,
            resize=self._resize,
            include_timestamps=with_timestamps,
            frames_per_batch=frames_per_batch,
        )
        for batch in batches:
            columns = {
                name: batch[name].cpu().numpy() for name in names if name in batch
            }
            if "frame_timestamp" in columns:
                columns["frame_timestamp"] = columns["frame_timestamp"].astype(
                    _TIMESTAMP_DTYPE
                )
            yield BlockAccessor.batch_to_block(columns)


def _to_table(rows: Dict[str, List[Any]]) -> pa.Table:
    """Stack collected rows into a table with V1's column types."""
    batch = {
        name: (
            np.asarray(values, dtype=np.int64)
            if name == "frame_index"
            else np.stack(values)
        )
        for name, values in rows.items()
    }
    return BlockAccessor.batch_to_block(batch)
