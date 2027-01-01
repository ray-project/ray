import sys

import numpy as np
import pandas as pd
import pytest

import ray
from ray.data._internal import video_decode
from ray.data._internal.util import rows_same
from ray.data.tests.conftest import *  # noqa
from ray.data.tests.util import (
    CountingBytesIO,
    video_decode_skip_reason,
    write_video,
)
from ray.data.util.video import decode_video
from ray.tests.conftest import *  # noqa

SKIP_REASON = video_decode_skip_reason(cuda=True)
pytestmark = pytest.mark.skipif(SKIP_REASON is not None, reason=str(SKIP_REASON))
if SKIP_REASON is None:
    import torch

NUM_FRAMES, FPS, HEIGHT, WIDTH = 30, 30, 96, 128

# CUDA and CPU decoding convert YUV to RGB with different rounding.
MAX_PIXEL_DIFF, MEAN_PIXEL_DIFF = 4, 1.0


def _frames():
    """Frames with every hue: red rises across, green down, blue over time."""
    y, x = np.mgrid[0:HEIGHT, 0:WIDTH]
    return np.stack(
        [
            np.stack(
                [
                    x * 255 // (WIDTH - 1),
                    y * 255 // (HEIGHT - 1),
                    np.full_like(x, 8 * i),
                ],
                axis=-1,
            )
            for i in range(NUM_FRAMES)
        ]
    ).astype(np.uint8)


@pytest.fixture(scope="module")
def video_dir(tmp_path_factory):
    return tmp_path_factory.mktemp("video")


@pytest.fixture(scope="module")
def video_path(video_dir):
    path = str(video_dir / "untagged.mp4")
    write_video(path, _frames(), fps=FPS)
    return path


def _assert_matches_cpu(gpu, cpu):
    assert gpu.keys() == cpu.keys()
    assert all(tensor.device.type == "cuda" for tensor in gpu.values())
    assert torch.equal(gpu["frame_index"].cpu(), cpu["frame_index"])
    if "frame_timestamp" in cpu:
        assert torch.equal(gpu["frame_timestamp"].cpu(), cpu["frame_timestamp"])
    assert gpu["frame"].shape == cpu["frame"].shape
    diff = (gpu["frame"].cpu().int() - cpu["frame"].int()).abs()
    assert diff.le(MAX_PIXEL_DIFF).all()
    assert diff.sum() <= MEAN_PIXEL_DIFF * diff.numel()


@pytest.mark.parametrize(
    "x264_params",
    [
        pytest.param(None, id="untagged"),
        pytest.param("colormatrix=bt470bg", id="bt601"),
        pytest.param("colormatrix=bt709", id="bt709"),
        pytest.param("colormatrix=bt709:fullrange=on", id="bt709_full_range"),
    ],
)
def test_decode_video_on_gpu_matches_cpu(tmp_path, x264_params):
    path = str(tmp_path / "video.mp4")
    options = {"x264-params": x264_params} if x264_params else None
    write_video(path, _frames(), fps=FPS, options=options)

    gpu = decode_video(path, device="cuda", include_timestamps=True)

    _assert_matches_cpu(gpu, decode_video(path, device="cpu", include_timestamps=True))


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"fps": 10}, id="fps"),
        pytest.param({"start_seconds": 0.25, "end_seconds": 0.75}, id="window"),
        pytest.param(
            {"start_seconds": 0.25, "end_seconds": 0.75, "fps": 10}, id="window_fps"
        ),
        pytest.param({"resize": (48, 64)}, id="resize"),
        pytest.param({"start_seconds": 5.0}, id="empty"),
    ],
)
def test_decode_video_on_gpu_options(video_path, kwargs):
    gpu = decode_video(video_path, device="cuda", include_timestamps=True, **kwargs)

    cpu = decode_video(video_path, device="cpu", include_timestamps=True, **kwargs)
    _assert_matches_cpu(gpu, cpu)


@pytest.fixture(scope="module")
def open_gop_path(video_dir):
    """HEVC with a keyframe every 30 frames and open GOPs: the frames shown just
    before each keyframe are stored after it. When a seek lands on such a
    keyframe, NVDEC loses it and returns the next frame in its place."""
    path = str(video_dir / "open_gop.mp4")
    # Fixed B-frames and no scene cuts make the GOPs the same for any content.
    params = "keyint=30:min-keyint=30:open-gop=1:bframes=4:b-adapt=0:scenecut=0"
    frames = np.concatenate([_frames(), _frames()[::-1], _frames()])
    # NVDEC decodes HEVC from 144x144 up.
    frames = frames.repeat(2, axis=1).repeat(2, axis=2)
    write_video(
        path,
        frames,
        fps=FPS,
        codec="libx265",
        options={"x265-params": f"{params}:log-level=error"},
    )
    return path


def test_decode_video_on_gpu_samples_open_gop_keyframes(open_gop_path):
    # At 1 fps, every sampled frame is a keyframe reached by a seek.
    gpu = decode_video(open_gop_path, fps=1, include_timestamps=True)
    cpu = decode_video(open_gop_path, device="cpu", fps=1, include_timestamps=True)
    _assert_matches_cpu(gpu, cpu)


def test_decode_video_on_gpu_window_reads_part_of_the_video(video_dir):
    # On NVDEC too, a window of constant frame rate H.264 keeps approximate
    # seek mode and reads only the frames near it.
    path = video_dir / "noise.mp4"
    rng = np.random.default_rng(0)
    frames = rng.integers(0, 256, (10 * FPS, HEIGHT, WIDTH, 3), np.uint8)
    write_video(str(path), frames, fps=FPS, options={"g": str(FPS)})
    source = CountingBytesIO(path.read_bytes())

    out = decode_video(source, start_seconds=9.0)

    assert out["frame_index"].tolist() == list(range(9 * FPS, 10 * FPS))
    assert source.bytes_read < len(source.getvalue()) / 2


@pytest.mark.parametrize("fps", [None, 10])
def test_decode_video_on_gpu_windows_tile_open_gop_video(open_gop_path, fps):
    # Windows of this video open in approximate seek mode, whose seeks NVDEC
    # takes differently from exact mode's.
    assert video_decode.seeks_like_exact_mode(
        video_decode.open_decoder(open_gop_path, device="cuda", seek_mode="approximate")
    )
    # The windows start on keyframe 30, and just after keyframe 60 running to
    # the end. Edges fall between frames.
    edges = np.array([0, 29.5, 60.5, 3 * NUM_FRAMES]) / FPS
    windows = [
        decode_video(
            open_gop_path,
            start_seconds=start,
            end_seconds=end,
            fps=fps,
            include_timestamps=True,
        )
        for start, end in zip(edges[:-1], edges[1:])
    ]

    tiled = {name: torch.cat([w[name] for w in windows]) for name in windows[0]}
    cpu = decode_video(open_gop_path, device="cpu", fps=fps, include_timestamps=True)
    _assert_matches_cpu(tiled, cpu)


@pytest.mark.parametrize(
    "kwargs",
    [
        # Decodes all 90 frames to keep 6.
        pytest.param({"start_seconds": 0, "end_seconds": 3, "fps": 2}, id="window_fps"),
        # Decodes all 90 frames to keep small ones.
        pytest.param({"resize": (48, 64)}, id="resize"),
    ],
)
def test_decode_video_on_gpu_bounds_memory(open_gop_path, restore_data_context, kwargs):
    # Frames decode in batches of 10. On an L4, the peak is 26 frames for
    # window_fps and 42 for resize; keeping a whole batch alive for each kept
    # frame, or resizing a whole batch at once, takes 70 and 101.
    frame_bytes = (2 * HEIGHT) * (2 * WIDTH) * 3
    restore_data_context.target_max_block_size = 10 * frame_bytes
    torch.cuda.synchronize()
    torch.cuda.reset_peak_memory_stats()
    before = torch.cuda.memory_allocated()

    decode_video(open_gop_path, **kwargs)

    assert torch.cuda.max_memory_allocated() - before < 50 * frame_bytes


def test_decode_video_on_gpu_mpeg4_timestamps(ray_start_regular_shared_2_cpus):
    # On CUDA, torchcodec reports a duration of 0 for some frames of this
    # MPEG-4 Part 2 clip.
    uri = (
        "s3://anonymous@ray-example-data/videos/Hollywood2-actions-videos/"
        "Hollywood2/AVIClips/actioncliptrain00001.avi"
    )
    data = ray.data.read_binary_files(uri).take(1)[0]["bytes"]

    gpu = decode_video(data, include_timestamps=True)

    cpu = decode_video(data, device="cpu", include_timestamps=True)
    torch.testing.assert_close(
        gpu["frame_timestamp"].cpu(), cpu["frame_timestamp"], rtol=0, atol=1e-6
    )


def test_decode_video_on_gpu_rejects_unsupported_video(video_dir):
    # NVDEC decodes H.264 only with 4:2:0 chroma.
    path = str(video_dir / "yuv444.mp4")
    write_video(path, _frames(), fps=FPS, pix_fmt="yuv444p")

    with pytest.raises(RuntimeError, match="NVDEC can't decode this video"):
        decode_video(path, device="cuda")


def test_decode_video_in_gpu_actor(ray_start_regular_shared_2_cpus, video_path):
    class Decode:
        def __call__(self, batch):
            decoded = [decode_video(video, fps=10) for video in batch["bytes"]]
            return {
                "device": [d["frame"].device.type for d in decoded],
                "num_frames": [len(d["frame"]) for d in decoded],
            }

    ds = ray.data.read_binary_files([video_path] * 2).map_batches(
        Decode,
        batch_size=2,
        num_gpus=1,
        compute=ray.data.ActorPoolStrategy(size=1),
    )

    expected = pd.DataFrame({"device": ["cuda", "cuda"], "num_frames": [10, 10]})
    assert rows_same(ds.to_pandas(), expected)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
