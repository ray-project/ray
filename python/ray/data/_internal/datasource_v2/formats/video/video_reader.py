"""The video ``Reader``: decodes each file with decord, one row per frame.

Each file is read whole from one stream and decoded in order, as V1
``VideoDatasource`` does; with ``fps``, every ``frame_stride``-th frame is
kept. The rows are V1's: ``frame`` (``(H, W, 3)`` uint8), ``frame_index`` and,
with ``include_timestamps``, ``frame_timestamp`` (``[start, end]`` seconds).
V1 built one block per frame; this reader collects frames into tables of about
``DataContext.target_max_block_size`` bytes, or of the per-task row limit, so
``take(1)`` stops decoding early. A frame the projection drops is decoded, to
keep the frame count, but not converted. A projected column this read doesn't
produce raises, as in V1, since no schema is planned to check it against::

    file --open stream--> decord.VideoReader --every stride-th frame-->
        rows --batched to the target block size--> Arrow tables
"""

from typing import Any, Dict, Iterator, List, Optional, Tuple

import numpy as np
import pyarrow as pa
from typing_extensions import override

from ray.data._internal import video_decode
from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
)
from ray.data.block import BlockAccessor
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
class VideoReader(FileStreamReader):
    """Reads video files with decord, one row per kept frame."""

    def __init__(
        self,
        *,
        include_timestamps: bool = False,
        fps: Optional[int] = None,
        resize: Optional[Tuple[int, int]] = None,
        **kwargs: Any,
    ):
        """Initialize the reader.

        Args:
            include_timestamps: Whether to add each frame's ``[start, end]``
                presentation time as ``frame_timestamp``.
            fps: Keep about this many frames per second; every frame if
                ``None``.
            resize: Resize frames to ``(height, width)`` while decoding.
            **kwargs: :class:`FileStreamReader` arguments.
        """
        super().__init__(**kwargs)
        self._include_timestamps = include_timestamps
        self._fps = fps
        self._resize = resize

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        import decord

        from ray.data.context import DataContext

        self._raise_on_unknown_columns(path)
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

    def _raise_on_unknown_columns(self, path: str) -> None:
        """Raise for a projected column this read doesn't produce, as V1 does."""
        if not self._columns:
            return
        known = {"frame", "frame_index"}
        if self._include_timestamps:
            known.add("frame_timestamp")
        known.update(column.name for column in self._synthesized_columns)
        if self._partition_parser is not None:
            known.update(self._partition_parser(path))
        unknown = [name for name in self._columns if name not in known]
        if unknown:
            raise ValueError(
                f"`read_videos` doesn't produce column {unknown[0]!r} for "
                f"{path!r}; its columns are {sorted(known)}."
            )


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
