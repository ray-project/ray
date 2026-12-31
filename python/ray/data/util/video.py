"""Decode video inside Ray Data UDFs, on the GPU or the CPU.

``decode_video`` checks its arguments and collects the batches that
``ray.data._internal.video_decode`` decodes into one result.
"""

import os
from typing import TYPE_CHECKING, BinaryIO, Dict, Optional, Tuple, Union

from ray.util.annotations import PublicAPI

if TYPE_CHECKING:
    import torch


@PublicAPI(stability="alpha")
def decode_video(
    source: Union[bytes, str, os.PathLike, BinaryIO],
    *,
    device: Union[str, "torch.device"] = "cuda",
    fps: Optional[int] = None,
    resize: Optional[Tuple[int, int]] = None,
    start_seconds: Optional[float] = None,
    end_seconds: Optional[float] = None,
    include_timestamps: bool = False,
) -> Dict[str, "torch.Tensor"]:
    """Decode a video into a batch of frames on ``device``.

    Use this inside a :meth:`~ray.data.Dataset.map_batches` UDF to decode on
    the GPU that runs your model: frames go from the GPU's hardware video
    decoder (NVDEC) to your model without a copy through host memory. To read
    videos into a dataset of frame rows instead, use
    :func:`~ray.data.read_videos`. Both return the same columns.

    Decoding uses `torchcodec <https://github.com/meta-pytorch/torchcodec>`_.
    For ``device="cuda"``, install torchcodec 0.14 or later built for your CUDA
    version, reserve a GPU for the UDF (for example ``num_gpus=1``), and make
    sure the GPU can decode your codec. If it can't, this raises an error that
    names the cause rather than falling back to the CPU. GPU and CPU decoding
    of the same video differ by one or two levels per pixel on average, and
    occasionally more, since they convert YUV to RGB differently.

    The result holds every frame it returns at once, so for long videos bound
    memory with ``fps``, ``resize`` or a time window.

    Examples:
        Embed videos on GPUs, decoding each one on the GPU that runs the model:

        >>> import numpy as np
        >>> import ray
        >>> import torch
        >>> from ray.data.util.video import decode_video
        >>> class EmbedVideos:
        ...     def __init__(self):
        ...         self.model = torch.nn.Identity()  # Your model here.
        ...     def __call__(self, batch):
        ...         embeddings = []
        ...         for video in batch["bytes"]:
        ...             frames = decode_video(video, fps=2, resize=(224, 224))
        ...             # Frames are (N, H, W, 3) uint8 on the GPU.
        ...             x = frames["frame"].permute(0, 3, 1, 2).float() / 255
        ...             with torch.inference_mode():
        ...                 embeddings.append(self.model(x).mean(dim=(0, 2, 3)).cpu())
        ...         return {"embedding": np.stack(embeddings)}
        >>> ds = ray.data.read_binary_files(  # doctest: +SKIP
        ...     "s3://anonymous@ray-example-data/basketball.mp4"
        ... ).map_batches(
        ...     EmbedVideos,
        ...     batch_size=8,
        ...     num_gpus=1,
        ...     compute=ray.data.ActorPoolStrategy(size=1),
        ... )

        Decode one second of a clip, two frames per second, on the CPU:

        >>> frames = decode_video(  # doctest: +SKIP
        ...     "clip.mp4", device="cpu", fps=2, start_seconds=4, end_seconds=5
        ... )

    Args:
        source: The encoded video: ``bytes`` (for example a row of
            :func:`~ray.data.read_binary_files`), a local file path, or a
            seekable binary file object. Without a time window, the decoder
            reads the whole video once when it opens, to index its frames
            exactly. With one, it reads only the header and the frames around
            the window if the header shows a constant frame rate, as in most
            MP4; otherwise, as for variable frame rate video, MKV or MPEG-TS,
            it reads the whole video too.
        device: Where to decode: ``"cuda"`` (the default) for the GPU's video
            decoder, or ``"cpu"``. All returned tensors are on this device.
        fps: If specified, keep about this many frames per second: every
            ``max(1, round(source_fps / fps))``-th frame of the video, counted
            from its first frame, also within a time window. ``frame_index``
            stays the frame's index in the video.
        resize: If specified, resize frames to ``(height, width)`` with
            antialiased bilinear filtering, on ``device``. Frames are resized
            in batches as they're decoded, so a long video doesn't hold all its
            full-size frames at once.
        start_seconds: If specified, keep only frames that start at or after
            this time, in seconds.
        end_seconds: If specified, keep only frames that start before this
            time, in seconds. Windows that share an edge never share a frame,
            so decoding a long video as consecutive windows, for example in
            parallel, yields each frame once.
        include_timestamps: If ``True``, also return each frame's
            ``[start, end)`` presentation time in seconds as
            ``"frame_timestamp"``.

    Returns:
        A batch with ``"frame"``, a ``(N, H, W, 3)`` uint8 RGB tensor;
        ``"frame_index"``, an int64 tensor of each frame's index in the video;
        and, if ``include_timestamps`` is set, ``"frame_timestamp"``, a
        ``(N, 2)`` float64 tensor. These match the columns of
        :func:`~ray.data.read_videos`.

    Raises:
        ValueError: If ``fps``, ``resize``, the time window or ``device`` is
            invalid, or ``source`` is empty.
        RuntimeError: If ``device="cuda"`` and no GPU is visible, torchcodec
            can't decode on CUDA, or the GPU can't decode this video. On any
            device, if ``source`` is an MPEG-TS video (such as ``.ts``) with
            B-frames, which torchcodec decodes to the wrong frames.
    """
    import torch

    from ray.data._internal import video_decode

    video_decode.validate_fps(fps)
    video_decode.validate_resize(resize)
    if (
        start_seconds is not None
        and end_seconds is not None
        and start_seconds > end_seconds
    ):
        raise ValueError(
            f"Expected `start_seconds` ({start_seconds}) to be at most "
            f"`end_seconds` ({end_seconds})."
        )

    windowed = start_seconds is not None or end_seconds is not None
    # Without `resize`, the result holds every frame it keeps at full size, so
    # decode in one batch and skip the copy that joining batches makes. A time
    # window with `fps` decodes every frame in the window and keeps only some,
    # so it still decodes in small batches.
    one_batch = resize is None and not (fps and windowed)

    def decode(decoder, check_positions=False):
        return list(
            video_decode.iter_frames(
                decoder,
                fps=fps,
                start_seconds=start_seconds,
                end_seconds=end_seconds,
                resize=resize,
                include_timestamps=include_timestamps,
                frames_per_batch=max(1, len(decoder)) if one_batch else None,
                check_positions=check_positions,
            )
        )

    def open_and_decode():
        if windowed:
            # Approximate seek mode doesn't read the whole video to index it.
            # It's kept only if the frames come back where their indices put
            # them.
            decoder = video_decode.open_decoder(
                source, device=device, seek_mode="approximate"
            )
            if video_decode.seeks_like_exact_mode(decoder):
                try:
                    return decoder, decode(decoder, check_positions=True)
                except video_decode.SeekMissedError:
                    pass
            if hasattr(source, "seek"):
                source.seek(0)
        decoder = video_decode.open_decoder(source, device=device)
        return decoder, decode(decoder)

    decoder, batches = open_and_decode()
    if not batches:
        return video_decode.empty_frames(
            decoder, resize=resize, include_timestamps=include_timestamps
        )
    if len(batches) == 1:
        return batches[0]
    return {name: torch.cat([b[name] for b in batches]) for name in batches[0]}
