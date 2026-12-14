"""``read_lerobot(decode_device="cuda")`` on a GPU, compared with CPU decoding.

Needs a CUDA GPU, lerobot and torchcodec 0.14 or later, so it's skipped
elsewhere, including in Ray's GPU CI, whose image has no torchcodec.
"""

import sys
from functools import partial

import numpy as np
import pytest

import ray
from ray.data.tests.conftest import *  # noqa
from ray.data.tests.datasource.lerobot_test_utils import FPS, create_lerobot_dataset
from ray.data.tests.util import (
    GPU_TEST_CODECS,
    video_decode_skip_reason,
    write_gradient_video,
)
from ray.tests.conftest import *  # noqa

SKIP_REASON = video_decode_skip_reason(cuda=True, modules=("lerobot",))
pytestmark = pytest.mark.skipif(SKIP_REASON is not None, reason=str(SKIP_REASON))

FRAMES_PER_EPISODE = 30
# NVDEC decodes HEVC only from 144x144 up.
HEIGHT, WIDTH = 192, 256

# CUDA and CPU decoding convert YUV to RGB with different rounding.
MAX_PIXEL_DIFF, MEAN_PIXEL_DIFF = 4, 1.0

_write_video = partial(write_gradient_video, height=HEIGHT, width=WIDTH, fps=FPS)


def _dataset(root, writer):
    # Three episodes in one video file, so the tasks reading episodes 1 and 2
    # seek to the keyframes at frames 30 and 60.
    return create_lerobot_dataset(
        root,
        num_episodes=3,
        frames_per_episode=FRAMES_PER_EPISODE,
        frame_shape=(HEIGHT, WIDTH, 3),
        video_writer=writer,
        one_video_file=True,
    )


@pytest.fixture(scope="module", params=list(GPU_TEST_CODECS))
def gpu_lerobot_dataset(tmp_path_factory, request):
    codec, options = GPU_TEST_CODECS[request.param]
    writer = partial(_write_video, codec=codec, options=options)
    return _dataset(str(tmp_path_factory.mktemp("lerobot")), writer)


def _read(root, **kwargs):
    ds = ray.data.read_lerobot(root, read_granularity="episode", **kwargs)
    return sorted(ds.take_all(), key=lambda row: row["index"])


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({}, id="frames"),
        pytest.param(
            {"delta_timestamps": {"observation.image": [-2 / FPS, 0.0]}},
            id="delta_timestamps",
        ),
    ],
)
def test_read_lerobot_on_gpu_matches_cpu(
    ray_start_regular_shared, gpu_lerobot_dataset, kwargs
):
    gpu = _read(gpu_lerobot_dataset, decode_device="cuda", num_gpus=0.25, **kwargs)

    cpu = _read(gpu_lerobot_dataset, **kwargs)
    assert len(gpu) == len(cpu) == 3 * FRAMES_PER_EPISODE
    for gpu_row, cpu_row in zip(gpu, cpu):
        assert gpu_row.keys() == cpu_row.keys()
        for name in cpu_row.keys() - {"observation.image"}:
            np.testing.assert_equal(gpu_row[name], cpu_row[name])
    gpu_frames = np.stack([row["observation.image"] for row in gpu]).astype(int)
    cpu_frames = np.stack([row["observation.image"] for row in cpu]).astype(int)
    diff = np.abs(gpu_frames - cpu_frames)
    assert diff.max() <= MAX_PIXEL_DIFF
    assert diff.mean() <= MEAN_PIXEL_DIFF


def test_read_lerobot_on_gpu_rejects_unsupported_video(
    ray_start_regular_shared, tmp_path
):
    # NVDEC decodes H.264 only with 4:2:0 chroma, so this read fails on the
    # GPU rather than falling back to the CPU.
    writer = partial(_write_video, pix_fmt="yuv444p")
    root = _dataset(str(tmp_path / "lerobot"), writer)

    with pytest.raises(RuntimeError, match="NVDEC can't decode this video"):
        _read(root, decode_device="cuda", num_gpus=0.25)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
