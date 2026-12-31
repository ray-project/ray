"""Video decoding with torchcodec, on the CPU or on the GPU's hardware decoder.

This module is Ray Data's only adapter over torchcodec: it opens decoders, picks
the CUDA backend, turns torchcodec's silent CPU fallback into an error, and
yields frames in batches with the columns ``ray.data.read_videos`` produces:
``frame`` (``(N, H, W, 3)`` uint8 RGB), ``frame_index`` (int64) and, optionally,
``frame_timestamp`` (``(N, 2)`` float64 ``[start, end)`` seconds). Every tensor
in a batch is on the decoder's device::

    encoded video --open_decoder--> VideoDecoder (CPU, or NVDEC on CUDA)
        --iter_frames--> sampled (fps) or windowed frames, in batches sized
                         to DataContext.target_max_block_size
        --_columns-----> resized on the device, as the columns above

Decoders open in exact seek mode, so frame counts and indices are exact. A
caller that needs only part of a video can open it in approximate mode, which
reads only the header and the frames it decodes, once ``seeks_like_exact_mode``
shows it finds the same frames. Batches bound memory, so a long video never
holds all its full-size frames at once. NVDEC can lose an open-GOP keyframe
that a seek lands on; ``_iter_window`` and ``_redecode_lost_frames`` work
around it, so CUDA returns the frames CPU decoding does.
"""

import math
import os
from typing import (
    TYPE_CHECKING,
    Any,
    BinaryIO,
    Dict,
    Iterator,
    List,
    Literal,
    Optional,
    Tuple,
    Union,
    cast,
)

from packaging.version import Version

if TYPE_CHECKING:
    import torch
    from torchcodec import FrameBatch
    from torchcodec.decoders import VideoDecoder, VideoStreamMetadata

# On CUDA, torchcodec 0.10 converts BT.601 and untagged video to RGB with the
# wrong matrix and range (fixed in 0.11), and releases before 0.13 mishandle
# MPEG-4 Part 2 and 4:4:4 video. 0.14 is the oldest release tested on GPUs; it
# works with torch 2.11 and later.
MIN_CUDA_TORCHCODEC_VERSION = (0, 14)

# NVIDIA's codec support matrix, which says what each GPU's NVDEC can decode.
NVDEC_SUPPORT_MATRIX_URL = (
    "https://developer.nvidia.com/video-encode-and-decode-gpu-support-matrix-new"
)

# Timestamps are float seconds, so a frame that starts exactly at a window edge
# can map to an index a hair above a whole number; this keeps it in the window.
_FRAME_INDEX_TOLERANCE = 1e-6

# An open-GOP keyframe's leading frames come before it on screen but after it
# in the file, so a seek to one of them can land on the keyframe. H.264 and
# HEVC reorder at most 16 frames, so a decode that starts that much earlier
# seeks to an earlier keyframe.
_MAX_REORDER_FRAMES = 16

# `_resize` filters in float32, 4 bytes for each byte of a frame, so it resizes
# a quarter of a batch at a time to keep that copy the size of the batch.
_RESIZE_CHUNKS = 4

# How far, as a fraction, the header's frame rate can be from the measured one
# and still be taken as exact.
_HEADER_FPS_TOLERANCE = 1e-3


def validate_fps(fps: Optional[int]) -> None:
    if fps is not None and (not isinstance(fps, int) or fps <= 0):
        raise ValueError(
            f"Expected `fps` to be a positive integer, but got {fps} instead."
        )


def validate_resize(resize: Optional[Tuple[int, int]]) -> None:
    if resize is None:
        return
    if len(resize) != 2 or not all(isinstance(dim, int) for dim in resize):
        raise ValueError(
            "Expected `resize` to contain two integers for height and "
            f"width, but got {resize} instead."
        )
    if resize[0] <= 0 or resize[1] <= 0:
        raise ValueError(
            "Expected `resize` to contain positive integers, but got "
            f"{resize} instead."
        )


def validate_decode_device(decode_device: str) -> None:
    """Check a reader's ``decode_device``.

    A reader takes ``"cuda"`` rather than a device index: Ray assigns each
    task its GPUs through ``CUDA_VISIBLE_DEVICES``, so ``"cuda"`` is the GPU
    the task reserved.
    """
    if decode_device not in ("cpu", "cuda"):
        raise ValueError(
            f"Expected `decode_device` to be 'cpu' or 'cuda', but got "
            f"{decode_device!r} instead."
        )


def validate_decode_resources(
    decode_device: str,
    *,
    num_gpus: Optional[float],
    ray_remote_args: Optional[Dict[str, Any]],
) -> None:
    """Raise if ``decode_device`` is ``"cuda"`` but read tasks reserve no GPU."""
    # A named `num_gpus` overrides the one in `ray_remote_args`, even when 0.
    if num_gpus is None:
        num_gpus = (ray_remote_args or {}).get("num_gpus")
    if decode_device == "cuda" and not num_gpus:
        raise ValueError(
            "`decode_device='cuda'` needs a GPU for each read task. Pass "
            "`num_gpus`, for example `num_gpus=0.25` to run four decoding "
            "tasks on each GPU."
        )


def default_max_calls(
    decode_device: str,
    *,
    max_calls: Optional[int],
    ray_remote_args: Optional[Dict[str, Any]],
) -> Optional[int]:
    """Return the read tasks' ``max_calls``: 0, no limit, for ``"cuda"`` unless
    the caller set it.

    Ray starts a new worker for each task that reserves a GPU unless
    ``max_calls`` says otherwise, and each new worker imports torch and creates
    a CUDA context again: on an L4, that made reading 2-second clips 10x
    slower. A reused worker keeps its CUDA context, 400 to 500 MiB of GPU
    memory, while it waits for its next task.
    """
    if (
        decode_device != "cuda"
        or max_calls is not None
        or "max_calls" in (ray_remote_args or {})
    ):
        return max_calls
    return 0


def frame_stride(source_fps: Optional[float], fps: Optional[int]) -> int:
    """Keep every ``stride``-th frame to sample ``source_fps`` down to ``fps``."""
    if fps is None or not source_fps:
        return 1
    return max(1, round(source_fps / fps))


def open_decoder(
    source: Union[bytes, str, os.PathLike, BinaryIO],
    *,
    device: Union[str, "torch.device"],
    seek_mode: Literal["exact", "approximate"] = "exact",
    dimension_order: Literal["NHWC", "NCHW"] = "NHWC",
) -> "VideoDecoder":
    """Open a torchcodec decoder that returns uint8 frames on ``device``.

    On CUDA, NVDEC decodes and frames never pass through host memory.
    torchcodec falls back to CPU decoding silently when NVDEC can't decode a
    video; this raises instead, with the cause and the fix.

    Args:
        source: Encoded video: bytes, a local path, or a seekable binary file.
        device: ``"cpu"`` or a CUDA device.
        seek_mode: ``"exact"`` scans the whole stream when the decoder opens,
            so frame counts, indices and stream bounds are exact.
            ``"approximate"`` reads only the header and the frames decoded,
            and estimates them from the average frame rate.
        dimension_order: The layout of the frames the decoder returns.

    Returns:
        A torchcodec ``VideoDecoder``.
    """
    import torch

    try:
        torch_device = torch.device(device)
    except RuntimeError:  # Not a device name torch knows, such as "gpu".
        torch_device = None
    if torch_device is None or torch_device.type not in ("cpu", "cuda"):
        raise ValueError(
            "Video can be decoded on 'cpu' or 'cuda', but got device "
            f"{str(device)!r}."
        )
    device = torch_device
    # torchcodec reads any binary file object with `read` and `seek`, though
    # its annotations name only two classes, and takes paths as `str`.
    source = cast(Any, os.fspath(source) if isinstance(source, os.PathLike) else source)
    if isinstance(source, bytes) and not source:
        raise ValueError("Can't decode an empty video: the source has 0 bytes.")
    is_mpeg_ts = seek_mode == "exact" and _is_mpeg_ts(source)
    try:
        import torchcodec
        from torchcodec.decoders import VideoDecoder, set_cuda_backend
    except ImportError as e:
        raise ImportError(
            "Decoding video requires torchcodec. Install it with `pip install "
            "torchcodec`; to decode on GPUs, install the CUDA build that matches "
            "your torch version."
        ) from e
    if device.type == "cpu":
        decoder = VideoDecoder(
            source, device=device, seek_mode=seek_mode, dimension_order=dimension_order
        )
        if is_mpeg_ts:
            _raise_if_seeks_miss(decoder)
        return decoder

    if Version(torchcodec.__version__).release < MIN_CUDA_TORCHCODEC_VERSION:
        raise RuntimeError(
            "Decoding on 'cuda' needs torchcodec 0.14 or later, but this "
            f"process has {torchcodec.__version__}. Earlier releases have CUDA "
            "decoding bugs, such as wrong colors and mishandled MPEG-4 Part 2 "
            "video. Upgrade torchcodec (0.14 works with torch 2.11 or later), "
            "or decode on 'cpu'."
        )
    if not torch.cuda.is_available():
        raise RuntimeError(
            "Video decoding on 'cuda' was requested, but this process sees no "
            "CUDA device. Reserve a GPU for the Ray task or actor that decodes, "
            "for example with `num_gpus=1` in `map_batches`."
        )
    try:
        # This backend, torchcodec's default, calls NVDEC directly instead of
        # through FFmpeg, so it doesn't need an FFmpeg built with CUDA, and it
        # knows whether it can decode the video as soon as the decoder is
        # created. Naming it keeps a future default from changing that.
        with set_cuda_backend("nvdec"):
            decoder = VideoDecoder(
                source,
                device=device,
                seek_mode=seek_mode,
                dimension_order=dimension_order,
            )
    except RuntimeError as e:
        if "Unsupported device" in str(e):
            raise RuntimeError(
                "This torchcodec build can't decode on CUDA. Install the CUDA "
                "build that matches your torch version, for example "
                "`pip install torchcodec --index-url "
                "https://download.pytorch.org/whl/cu130`."
            ) from e
        raise
    if decoder.cpu_fallback:
        raise RuntimeError(
            f"NVDEC can't decode this video ({decoder.cpu_fallback}). If NVCUVID "
            "is unavailable, this process can't load NVIDIA's video decoding "
            "library (libnvcuvid); in a container, set NVIDIA_DRIVER_CAPABILITIES "
            "to include 'video'. If the video isn't supported, this GPU can't "
            "decode its codec, profile, bit depth or chroma format (see "
            f"{NVDEC_SUPPORT_MATRIX_URL}); decode it on CPU instead."
        )
    if is_mpeg_ts:
        _raise_if_seeks_miss(decoder)
    return decoder


def _is_mpeg_ts(source: Union[bytes, str, BinaryIO]) -> bool:
    """Whether ``source`` starts like an MPEG transport stream: packets of 188
    bytes, or 192 in M2TS, with the byte "G" at the same place in each."""
    if isinstance(source, bytes):
        head = source[:1024]
    elif isinstance(source, str):
        if not os.path.isfile(source):
            return False  # The decoder reports the missing file.
        with open(source, "rb") as f:
            head = f.read(1024)
    else:
        head = source.read(1024)
        source.seek(0)
    return any(
        head[start::size].startswith(b"GGGG")
        for size in (188, 192)
        for start in range(size)
    )


def _raise_if_seeks_miss(decoder: "VideoDecoder") -> None:
    """Raise if ``decoder`` doesn't return the first frame when asked for it.

    In MPEG-TS video with B-frames, torchcodec's exact seek mode misses the
    keyframe it seeks to and returns a frame from a later GOP, with no error
    (torchcodec 0.10 to 1.0). Every seek in such a video misses, so the first
    frame shows it. Without B-frames, seeks are right.
    """
    # TODO: Remove once torchcodec fixes
    # https://github.com/meta-pytorch/torchcodec/issues/1893.
    if not len(decoder):
        return
    begin, cause = decoder.metadata.begin_stream_seconds or 0.0, None
    try:
        missed = decoder.get_frame_at(0).pts_seconds - begin > 1e-3
    except RuntimeError as e:
        if "no more frames" not in str(e):
            raise
        missed, cause = True, e  # There was no later GOP to return a frame from.
    if missed:
        raise RuntimeError(
            "torchcodec returns the wrong frames for this MPEG-TS video, since "
            "it has B-frames (https://github.com/meta-pytorch/torchcodec/issues/"
            "1893). Convert it to MP4, which doesn't need re-encoding: "
            "`ffmpeg -i video.ts -c copy video.mp4`."
        ) from cause


class SeekMissedError(RuntimeError):
    """A decoder in approximate seek mode didn't return a time window's
    frames where their indices put them."""


def seeks_like_exact_mode(decoder: "VideoDecoder") -> bool:
    """Whether ``decoder``, opened in approximate seek mode, finds the frames
    exact mode would, by index and by time.

    Approximate mode maps frame ``i`` to the time ``i`` frames into the stream
    at the header's frame rate. That's exact for constant frame rate video
    whose header counts its frames and whose first frame starts the stream, as
    in MP4 from most encoders: the header's frame count over its duration is
    then its frame rate. Variable frame rate video maps to other frames, and a
    header without a frame count, as in MKV and WebM, can miscount them.
    Decodes the first frame.
    """
    metadata = decoder.metadata
    fps = metadata.average_fps_from_header
    num_frames = metadata.num_frames_from_header
    duration = metadata.duration_seconds_from_header
    if not (fps and num_frames and duration):
        return False
    if abs(num_frames / duration / fps - 1) >= _HEADER_FPS_TOLERANCE:
        return False
    first = float(decoder.get_frame_at(0).pts_seconds)
    return abs(first - (metadata.begin_stream_seconds or 0.0)) < 0.5 / fps


def _frame_period(decoder: "VideoDecoder") -> Optional[float]:
    """The average time between frames, in seconds.

    That's the stream's length over its number of frames. But when a file
    doesn't store its last frame's duration, FFmpeg 5.1 to 7.1 end the stream
    where that frame starts, so its length covers one frame less. The header's
    frame rate tells which, though it can be rounded, so it isn't used as is.
    """
    metadata = decoder.metadata
    header_fps = metadata.average_fps_from_header
    num_frames = metadata.num_frames_from_content
    length = (metadata.end_stream_seconds_from_content or 0.0) - (
        metadata.begin_stream_seconds or 0.0
    )
    if not num_frames or length <= 0:
        return 1 / header_fps if header_fps else None
    if not header_fps or num_frames == 1:
        return length / num_frames
    return min(
        length / num_frames,
        length / (num_frames - 1),
        key=lambda period: abs(period * header_fps - 1),
    )


def _average_fps(
    metadata: "VideoStreamMetadata", period: Optional[float]
) -> Optional[float]:
    """The video's average frame rate, to sample ``fps`` from.

    torchcodec's ``average_fps_from_header`` is FFmpeg's ``r_frame_rate``: the
    lowest rate whose grid every timestamp is on. That's the exact frame rate of
    constant frame rate video, where ``1 / period`` can be off by float noise,
    enough to round to another stride. With uneven frame times it can be far
    higher, up to the 90,000 ticks per second of an MP4's clock.
    """
    header_fps = metadata.average_fps_from_header
    if not period or (
        header_fps and abs(period * header_fps - 1) < _HEADER_FPS_TOLERANCE
    ):
        return header_fps
    return 1 / period


def sampled_frame_indices(decoder: "VideoDecoder", *, fps: Optional[int]) -> range:
    """The indices of the frames ``iter_frames`` keeps without a time window:
    every ``frame_stride``-th frame, counted from the first.

    Exact seek mode counts the frames when the decoder opens, so this decodes
    nothing.
    """
    stride = frame_stride(_average_fps(decoder.metadata, _frame_period(decoder)), fps)
    return range(0, len(decoder), stride)


def iter_frames(
    decoder: "VideoDecoder",
    *,
    fps: Optional[int] = None,
    start_seconds: Optional[float] = None,
    end_seconds: Optional[float] = None,
    resize: Optional[Tuple[int, int]] = None,
    include_timestamps: bool = False,
    frames_per_batch: Optional[int] = None,
    check_positions: bool = False,
) -> Iterator[Dict[str, "torch.Tensor"]]:
    """Decode frames in stream order, in batches of at most ``frames_per_batch``.

    ``fps`` keeps every ``frame_stride``-th frame, counted from the video's
    first frame. A time window keeps the frames that start in
    ``[start_seconds, end_seconds)``, so windows that share an edge never share
    a frame, and windows that tile a video yield the frames the whole video
    does. ``frame_index`` is the frame's position in the video.

    Without a window, only kept frames are converted to RGB. A window is
    decoded straight through, every frame converted, since that's what keeps
    NVDEC exact (see ``_iter_window``). Each batch is resized before the next
    is decoded, so full-size frames never exceed one batch in memory.
    ``frames_per_batch`` defaults to what fits ``DataContext``'s target block
    size at the stream's resolution.

    With ``check_positions``, a window raises ``SeekMissedError`` if a frame
    starts anywhere but where its index puts it, or the stream ends early: for
    constant frame rate video in approximate seek mode, NVDEC lost an open-GOP
    keyframe, which that mode doesn't know to decode into.
    """
    import torch
    from torchcodec import FrameBatch

    metadata = decoder.metadata
    if frames_per_batch is None:
        frames_per_batch = default_frames_per_batch(metadata)
    begin, period = metadata.begin_stream_seconds or 0.0, _frame_period(decoder)
    indices = sampled_frame_indices(decoder, fps=fps)
    stride = indices.step
    if start_seconds is None and end_seconds is None:
        for i in range(0, len(indices), frames_per_batch):
            chunk = list(indices[i : i + frames_per_batch])
            # Sampled frames are reached by seeking; consecutive ones aren't.
            if stride > 1:
                batch = get_frames_at(decoder, chunk)
            else:
                batch = decoder.get_frames_at(chunk)
            yield _columns(
                batch,
                torch.as_tensor(chunk, dtype=torch.int64),
                resize=resize,
                include_timestamps=include_timestamps,
                period=period,
            )
        return

    if period is None:
        # The exact seek mode knows it for any stream that has frames.
        return
    start = begin if start_seconds is None else max(start_seconds, begin)
    # The stream's begin can be rounded past its first frame's start, so it
    # only places the window; frames are kept from the start asked for.
    keep_from = -math.inf if start_seconds is None else start_seconds
    # Not the stream's end: when a file doesn't store the last frame's
    # duration, the stream ends where that frame starts, which would drop it.
    stop = math.inf if end_seconds is None else end_seconds
    if start >= stop:
        return
    windowed = _iter_window(
        decoder,
        start=start,
        stop=stop,
        frames_per_batch=frames_per_batch,
        begin=begin,
        period=period,
        check_positions=check_positions,
    )
    for first, batch in windowed:
        pts = batch.pts_seconds
        frame_index = torch.arange(first, first + len(pts))
        keep = (pts >= keep_from) & (pts < stop) & (frame_index % stride == 0)
        if not keep.any():
            continue
        if not keep.all():
            rows = keep.nonzero().flatten()
            if stride == 1:
                # Without `fps`, frames are dropped only at the window's edges:
                # slice, so the kept frames aren't copied. With `fps`, copy, so
                # a few kept frames don't keep their whole batch in memory.
                rows = slice(int(rows[0]), int(rows[-1]) + 1)
            batch = FrameBatch(
                data=batch.data[rows],
                pts_seconds=pts[rows],
                duration_seconds=batch.duration_seconds[rows],
            )
            frame_index = frame_index[rows]
        yield _columns(
            batch,
            frame_index,
            resize=resize,
            include_timestamps=include_timestamps,
            period=period,
        )


def get_frames_at(decoder: "VideoDecoder", indices: List[int]) -> "FrameBatch":
    """``decoder.get_frames_at(indices)``, with the frames NVDEC lost
    re-decoded (see ``_redecode_lost_frames``)."""
    batch = decoder.get_frames_at(indices)
    begin, period = decoder.metadata.begin_stream_seconds or 0.0, _frame_period(decoder)
    if period:
        _redecode_lost_frames(
            decoder, batch, indices=indices, begin=begin, period=period
        )
    return batch


def get_frames_in_runs(decoder: "VideoDecoder", indices: List[int]) -> "FrameBatch":
    """The frames at ``indices``, in order, decoded one run of consecutive
    indices at a time (see ``_decode_run``).

    For a CUDA decoder asked for consecutive frames. When a seek lands on an
    open-GOP keyframe, NVDEC can lose it, and ``decoder.get_frames_at`` then
    shifts every later frame of the run, or raises at the end of the stream,
    before the loss can be repaired.
    """
    import torch
    from torchcodec import FrameBatch

    begin, period = decoder.metadata.begin_stream_seconds or 0.0, _frame_period(decoder)
    if not indices or not period:
        return decoder.get_frames_at(indices)
    runs = list(_runs(sorted(set(indices))))
    if len(runs) == 1 and indices == list(range(runs[0][0], runs[0][1] + 1)):
        # One run, in order, as lerobot asks for a file's frames: no copy.
        return _decode_run(decoder, *runs[0], begin=begin, period=period)
    decoded = [
        _decode_run(decoder, first, last, begin=begin, period=period)
        for first, last in runs
    ]
    # Each index's row in the runs laid end to end.
    row_of: Dict[int, int] = {}
    for first, last in runs:
        for index in range(first, last + 1):
            row_of[index] = len(row_of)
    rows = torch.as_tensor([row_of[index] for index in indices])

    def take(name: str) -> "torch.Tensor":
        parts = [getattr(run, name) for run in decoded]
        joined = parts[0] if len(parts) == 1 else torch.cat(parts)
        return joined.index_select(0, rows.to(joined.device))

    return FrameBatch(
        data=take("data"),
        pts_seconds=take("pts_seconds"),
        duration_seconds=take("duration_seconds"),
    )


def empty_frames(
    decoder: "VideoDecoder",
    *,
    resize: Optional[Tuple[int, int]] = None,
    include_timestamps: bool = False,
) -> Dict[str, "torch.Tensor"]:
    """A zero-frame batch with the shapes and device ``iter_frames`` yields."""
    import torch

    # torchcodec rejects an empty index list; an empty time range returns a
    # correctly shaped, empty batch on the decoder's device.
    begin = decoder.metadata.begin_stream_seconds or 0.0
    batch = decoder.get_frames_played_in_range(begin, begin)
    return _columns(
        batch,
        torch.zeros(0, dtype=torch.int64),
        resize=resize,
        include_timestamps=include_timestamps,
    )


def _iter_window(
    decoder: "VideoDecoder",
    *,
    start: float,
    stop: float,
    frames_per_batch: int,
    begin: float,
    period: float,
    check_positions: bool = False,
) -> Iterator[Tuple[int, "FrameBatch"]]:
    """Yield the index of the first frame and a torchcodec ``FrameBatch`` of
    consecutive frames, from the frame before ``start`` (alone in the first
    batch) through the first that starts at or after ``stop``, or the last
    frame. The caller drops the frames outside the window.

    ``begin`` is the stream's start and ``period`` its average frame duration,
    in seconds. For constant frame rate video, each batch holds at most
    ``frames_per_batch`` frames. ``check_positions`` is ``iter_frames``'.
    """
    import torch

    num_frames = len(decoder)

    def decode(first: int, stop_at: int) -> "FrameBatch":
        try:
            batch = decoder.get_frames_in_range(first, stop_at)
        except RuntimeError as e:
            if check_positions and "no more frames" in str(e):
                raise SeekMissedError(
                    f"The stream ended before frame {stop_at - 1}."
                ) from e
            raise
        if check_positions:
            found = ((batch.pts_seconds - begin) / period).round().long()
            if not torch.equal(found, torch.arange(first, first + len(found))):
                raise SeekMissedError(f"Frames from {first} start at other times.")
        return batch

    def index_at(seconds: float) -> int:
        # The first frame starting at or after `seconds`, for constant frame
        # rate video.
        index = (seconds - begin) / period - _FRAME_INDEX_TOLERANCE
        return math.ceil(min(index, num_frames))

    stop_index = index_at(stop)
    index = min(max(index_at(start) - 1, 0), num_frames - 1)
    if index > 0:
        # A seek can lose the open-GOP keyframe it lands on (see
        # `_redecode_lost_frames`), so seek to the frame before the window,
        # alone, and while the frame returned already starts in the window,
        # because of that or a variable frame rate estimate, seek further
        # back. Then decode only consecutive frames.
        # TODO: Seek straight to the window once torchcodec fixes
        # https://github.com/meta-pytorch/torchcodec/issues/1896.
        back = 1
        lead = decode(index, index + 1)
        while index > 0 and float(lead.pts_seconds[0]) >= start:
            index, back = max(index - back, 0), 2 * back
            lead = decode(index, index + 1)
        yield index, lead
        index += 1
    while index < num_frames:
        last = min(index + frames_per_batch, max(stop_index, index) + 1, num_frames)
        batch = decode(index, last)
        yield index, batch
        index = last
        if float(batch.pts_seconds[-1]) >= stop:
            return


def _redecode_lost_frames(
    decoder: "VideoDecoder",
    batch: "FrameBatch",
    *,
    indices: List[int],
    begin: float,
    period: float,
) -> None:
    """Replace, in place, the frames of ``batch`` that NVDEC lost.

    When a seek lands on an open-GOP keyframe (common in HEVC), NVDEC can lose
    it and return the next frame in its place, with that frame's timestamp,
    and every consecutive frame the same call decodes after it shifts by one
    too (torchcodec 0.14 to 1.0). A frame counts as lost when its timestamp
    doesn't match its index, which for variable frame rate video can also
    re-decode frames that were right. Each run of lost frames is decoded
    again with ``_decode_run``.
    """
    # TODO: Remove once torchcodec fixes
    # https://github.com/meta-pytorch/torchcodec/issues/1896.
    if not batch.data.is_cuda:
        return
    found = _index_of(batch.pts_seconds, begin=begin, period=period)
    lost = sorted({i for i, at in zip(indices, found) if at != i})
    if not lost:
        return
    rows_of: Dict[int, List[int]] = {}
    for row, index in enumerate(indices):
        rows_of.setdefault(index, []).append(row)
    for first, last in _runs(lost):
        run = _decode_run(
            decoder, first, last, begin=begin, period=period, from_first=False
        )
        for index in range(first, last + 1):
            for row in rows_of[index]:
                batch.data[row] = run.data[index - first]
                batch.pts_seconds[row] = run.pts_seconds[index - first]
                batch.duration_seconds[row] = run.duration_seconds[index - first]


def _decode_run(
    decoder: "VideoDecoder",
    first: int,
    last: int,
    *,
    begin: float,
    period: float,
    from_first: bool = True,
) -> "FrameBatch":
    """Frames ``first`` through ``last``, decoded in one call.

    If a frame of the run doesn't come back, the call landed on an open-GOP
    keyframe that NVDEC lost: a seek that lands on one loses it, and the
    frames after it shift by one, or, when the run ends at the last frame,
    torchcodec raises. The call is then repeated from the frame before the
    run, so it decodes forward through the keyframe, which keeps it, and if
    that fails too, from ``_MAX_REORDER_FRAMES`` further back, because in
    approximate seek mode FFmpeg can seek past the frame asked for onto the
    keyframe after it. Only if that raises too is the video decoded forward
    from its first frame (see ``_decode_from_start``). ``from_first=False``
    skips the attempt from ``first`` itself, for a run that already came back
    wrong.

    Frames are taken by position, as torchcodec returns them; timestamps only
    decide whether to repeat the call. For variable frame rate video, whose
    timestamps stray from the frame grid, a run can be decoded up to three
    times.

    TODO: Remove once torchcodec fixes
    https://github.com/meta-pytorch/torchcodec/issues/1896.
    """
    from torchcodec import FrameBatch

    wanted = set(range(first, last + 1))
    widest = max(first - 1 - _MAX_REORDER_FRAMES, 0)
    leads = [first] if from_first else []
    leads += [max(first - 1, 0), widest]
    for lead in dict.fromkeys(leads):
        try:
            window = decoder.get_frames_in_range(lead, last + 1)
        except RuntimeError as e:
            # A lost keyframe shifted the run past the last frame. Any other
            # error, or one from the first frame, which needs no seek, is real.
            if "no more frames" not in str(e) or lead == 0:
                raise
            continue
        found = _index_of(window.pts_seconds, begin=begin, period=period)
        if wanted <= set(found) or lead <= widest:
            rows = slice(first - lead, last - lead + 1)
            return FrameBatch(
                data=window.data[rows],
                pts_seconds=window.pts_seconds[rows],
                duration_seconds=window.duration_seconds[rows],
            )
    return _decode_from_start(decoder, first, last)


def _decode_from_start(decoder: "VideoDecoder", first: int, last: int) -> "FrameBatch":
    """Frames ``first`` through ``last``, decoded forward from the video's first
    frame, which needs no seek, a target block of frames per call.

    Only the run is kept, so GPU memory holds the run and one block however
    late in a long video the run starts. torchcodec decides to seek frame by
    frame from where its last decode stopped, so decoding in several calls
    seeks no more than one call would.
    """
    import torch
    from torchcodec import FrameBatch

    step = default_frames_per_batch(decoder.metadata)
    kept_from = first // step * step
    parts = []
    for start in range(0, last + 1, step):
        batch = decoder.get_frames_in_range(start, min(start + step, last + 1))
        if start >= kept_from:
            parts.append(batch)
    rows = slice(first - kept_from, None)
    return FrameBatch(
        data=torch.cat([part.data for part in parts])[rows],
        pts_seconds=torch.cat([part.pts_seconds for part in parts])[rows],
        duration_seconds=torch.cat([part.duration_seconds for part in parts])[rows],
    )


def _index_of(pts: "torch.Tensor", *, begin: float, period: float) -> List[int]:
    """The frame index each timestamp falls on, for constant frame rate."""
    return [int(i) for i in ((pts - begin) / period).round().tolist()]


def _runs(values: List[int]) -> Iterator[Tuple[int, int]]:
    """Yield ``(first, last)`` for each run of consecutive ints in sorted
    ``values``."""
    if not values:
        return
    first = last = values[0]
    for value in values[1:]:
        if value != last + 1:
            yield first, last
            first = value
        last = value
    yield first, last


def _columns(
    batch: "FrameBatch",
    frame_index: "torch.Tensor",
    *,
    resize: Optional[Tuple[int, int]],
    include_timestamps: bool,
    period: Optional[float] = None,
) -> Dict[str, "torch.Tensor"]:
    import torch

    frames = batch.data if resize is None else _resize(batch.data, resize)
    columns = {"frame": frames, "frame_index": frame_index.to(frames.device)}
    if include_timestamps:
        start, duration = batch.pts_seconds, batch.duration_seconds
        if period:
            # On CUDA, torchcodec reports a duration of 0 for some frames of
            # some MPEG-4 Part 2 video. Use the average frame duration instead.
            # TODO: Remove once torchcodec reports these durations (seen
            # through torchcodec 1.0).
            duration = torch.where(duration > 0, duration, period)
        columns["frame_timestamp"] = torch.stack([start, start + duration], dim=1).to(
            frames.device
        )
    return columns


def _resize(frames: "torch.Tensor", size: Tuple[int, int]) -> "torch.Tensor":
    """Resize NHWC uint8 frames to ``size`` with antialiased bilinear filtering."""
    import torch.nn.functional as F

    out = frames.new_empty((frames.shape[0], *size, frames.shape[3]))
    step = max(1, math.ceil(frames.shape[0] / _RESIZE_CHUNKS))
    for i in range(0, frames.shape[0], step):
        resized = F.interpolate(
            frames[i : i + step].permute(0, 3, 1, 2).float(),
            size=size,
            mode="bilinear",
            antialias=True,
            align_corners=False,
        )
        out[i : i + step] = resized.round_().clamp_(0, 255).permute(0, 2, 3, 1)
    return out


def default_frames_per_batch(metadata: "VideoStreamMetadata") -> int:
    """How many full-resolution frames fit ``DataContext``'s target block size."""
    from ray.data.context import DEFAULT_TARGET_MAX_BLOCK_SIZE, DataContext

    target = DataContext.get_current().target_max_block_size
    frame_bytes = (metadata.height or 1) * (metadata.width or 1) * 3
    return max(1, (target or DEFAULT_TARGET_MAX_BLOCK_SIZE) // frame_bytes)
