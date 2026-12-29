"""``read_videos(decode_device="cuda")`` on a GPU, compared with decord on the CPU.

Needs a CUDA GPU, decord and torchcodec 0.14 or later, so it's skipped
elsewhere, including in Ray's GPU CI, whose image has no torchcodec.
"""

import sys

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

import ray
from ray.data._internal.datasource_v2.formats.video.video_reader import VideoReader
from ray.data._internal.util import rows_same
from ray.data.tests.conftest import *  # noqa
from ray.data.tests.util import (
    GPU_TEST_CODECS,
    video_decode_skip_reason,
    write_gradient_video,
)
from ray.tests.conftest import *  # noqa

SKIP_REASON = video_decode_skip_reason(cuda=True, modules=("decord",))
pytestmark = [
    pytest.mark.skipif(SKIP_REASON is not None, reason=str(SKIP_REASON)),
    # Only the DataSourceV2 reader decodes on GPUs.
    pytest.mark.usefixtures("datasource_v2"),
    pytest.mark.parametrize("datasource_v2", [True], indirect=True),
]

NUM_FRAMES, FPS = 90, 30
# NVDEC decodes HEVC only from 144x144 up.
HEIGHT, WIDTH = 192, 256

# Read in blocks of 30 frames, so the GPU decodes batches that start on the
# HEVC keyframes.
FRAMES_PER_BLOCK = 30

# Bounds on how far GPU frames stray from decord's, as (max, mean) levels.
# decord and NVDEC convert YUV to RGB with different rounding, and decord and
# torch resize with different filters: measured on an L4, at most 2 and 5
# levels, 0.65 and 0.99 on average. A frame shifted by one is 8 levels off in
# blue, 2.7 on average.
FULL_SIZE_DIFF = (4, 1.0)
RESIZED_DIFF = (6, 1.25)


def _write_video(path, **kwargs):
    write_gradient_video(
        path, NUM_FRAMES, height=HEIGHT, width=WIDTH, fps=FPS, **kwargs
    )
    return path


@pytest.fixture(scope="module")
def videos(tmp_path_factory):
    directory = tmp_path_factory.mktemp("video")
    return {
        name: _write_video(str(directory / f"{name}.mp4"), codec=codec, options=opts)
        for name, (codec, opts) in GPU_TEST_CODECS.items()
    }


def _read(path, **kwargs):
    ds = ray.data.read_videos(path, **kwargs)
    return ds.schema(), sorted(ds.take_all(), key=lambda row: row["frame_index"])


@pytest.mark.parametrize(
    "codec, kwargs, bounds",
    [
        pytest.param("h264", {}, FULL_SIZE_DIFF, id="h264"),
        pytest.param(
            "h264",
            {"resize": (96, 128), "include_timestamps": True},
            RESIZED_DIFF,
            id="h264_resize_timestamps",
        ),
        pytest.param("hevc_open_gop", {}, FULL_SIZE_DIFF, id="hevc_open_gop"),
        # At 1 fps every kept frame is a keyframe reached by a seek.
        pytest.param(
            "hevc_open_gop",
            {"fps": 1, "include_timestamps": True},
            FULL_SIZE_DIFF,
            id="hevc_open_gop_keyframes",
        ),
    ],
)
def test_read_videos_on_gpu_matches_cpu(
    ray_start_regular_shared, restore_data_context, videos, codec, kwargs, bounds
):
    restore_data_context.target_max_block_size = FRAMES_PER_BLOCK * HEIGHT * WIDTH * 3
    gpu_schema, gpu = _read(
        videos[codec], decode_device="cuda", num_gpus=0.25, **kwargs
    )

    cpu_schema, cpu = _read(videos[codec], **kwargs)
    assert gpu_schema == cpu_schema
    assert len(gpu) == len(cpu)
    for gpu_row, cpu_row in zip(gpu, cpu):
        assert gpu_row["frame_index"] == cpu_row["frame_index"]
        if "frame_timestamp" in cpu_row:
            np.testing.assert_allclose(
                gpu_row["frame_timestamp"], cpu_row["frame_timestamp"], atol=1e-6
            )
    gpu_frames = np.stack([row["frame"] for row in gpu]).astype(int)
    cpu_frames = np.stack([row["frame"] for row in cpu]).astype(int)
    diff = np.abs(gpu_frames - cpu_frames)
    max_diff, mean_diff = bounds
    assert diff.max() <= max_diff
    assert diff.mean() <= mean_diff


def test_read_videos_on_gpu_reads_every_file(ray_start_regular_shared, videos):
    # Eight read tasks, four to a GPU, on reused workers.
    ds = ray.data.read_videos([videos["h264"]] * 8, decode_device="cuda", num_gpus=0.25)

    expected = pd.DataFrame({"frame_index": list(range(NUM_FRAMES)) * 8})
    assert rows_same(ds.select_columns(["frame_index"]).to_pandas(), expected)


@pytest.mark.parametrize(
    "kwargs", [pytest.param({}, id="every_frame"), pytest.param({"fps": 1}, id="fps")]
)
def test_read_videos_on_gpu_counts_frames_like_cpu(
    ray_start_regular_shared, videos, kwargs
):
    # Keeping only frame indices, as `count()` does, takes them from the frame
    # count exact seek mode makes when the decoder opens.
    gpu = ray.data.read_videos(
        videos["hevc_open_gop"], decode_device="cuda", num_gpus=0.25, **kwargs
    )
    cpu = ray.data.read_videos(videos["hevc_open_gop"], **kwargs)

    assert gpu.count() == cpu.count()
    assert rows_same(
        gpu.select_columns(["frame_index"]).to_pandas(),
        cpu.select_columns(["frame_index"]).to_pandas(),
    )


def test_video_reader_on_gpu_stops_decoding_at_the_limit(videos):
    path = videos["h264"]
    reader = VideoReader(
        columns=["frame", "frame_index"], limit=2, decode_device="cuda"
    )

    with pa.input_stream(path) as stream:
        first = next(reader._read_stream(stream, path))

    assert first.column("frame_index").to_pylist() == [0, 1]


def test_read_videos_on_gpu_rejects_unsupported_video(
    ray_start_regular_shared, tmp_path
):
    # NVDEC decodes H.264 only with 4:2:0 chroma, so this read fails on the
    # GPU rather than falling back to the CPU.
    path = _write_video(str(tmp_path / "yuv444.mp4"), pix_fmt="yuv444p")

    with pytest.raises(RuntimeError, match="NVDEC can't decode this video"):
        _read(path, decode_device="cuda", num_gpus=0.25)


def test_read_videos_on_gpu_rejects_unknown_columns(ray_start_regular_shared, videos):
    ds = ray.data.read_videos(videos["h264"], decode_device="cuda", num_gpus=0.25)

    with pytest.raises(ValueError, match="Column 'frames' isn't in the data read"):
        ds.select_columns(["frames"]).take(1)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
