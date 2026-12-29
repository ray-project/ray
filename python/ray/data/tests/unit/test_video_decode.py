import sys
from types import SimpleNamespace

import pytest

from ray.data._internal import video_decode
from ray.data.util.video import decode_video


def test_decode_video_rejects_empty_source():
    pytest.importorskip("torch")
    with pytest.raises(ValueError, match="empty video"):
        decode_video(b"", device="cpu")


def test_decode_video_on_cuda_rejects_old_torchcodec(monkeypatch):
    torchcodec = pytest.importorskip("torchcodec")
    monkeypatch.setattr(torchcodec, "__version__", "0.13.0+cu130")
    with pytest.raises(RuntimeError, match="needs torchcodec 0.14 or later"):
        decode_video(b"video", device="cuda")


def test_decode_video_on_cuda_without_gpu(monkeypatch):
    torch = pytest.importorskip("torch")
    torchcodec = pytest.importorskip("torchcodec")
    monkeypatch.setattr(torchcodec, "__version__", "0.14.0")
    monkeypatch.setattr(torch.cuda, "is_available", lambda: False)
    with pytest.raises(RuntimeError, match="sees no CUDA device.*num_gpus"):
        decode_video(b"video", device="cuda")


@pytest.mark.parametrize(
    "num_frames, end, header_fps, expected",
    [
        pytest.param(150, 5.0, 30.0, 1 / 30, id="exact_header"),
        # Hollywood2's AVIs: 24.995 frames per second, with 25 in the header.
        pytest.param(201, 201 * 0.040008, 25.0, 0.040008, id="rounded_header"),
        # FFmpeg 5.1 to 7.1 end such a stream where its last frame starts.
        pytest.param(333, 332 / 29.97, 29.97, 1 / 29.97, id="no_last_duration"),
        pytest.param(1, 0.0, 30.0, 1 / 30, id="one_frame_without_duration"),
        pytest.param(150, 5.0, None, 1 / 30, id="no_header_rate"),
        pytest.param(None, None, 30.0, 1 / 30, id="not_scanned"),
        pytest.param(None, None, None, None, id="unknown"),
    ],
)
def test_frame_period(num_frames, end, header_fps, expected):
    begin = 1.4
    metadata = SimpleNamespace(
        average_fps_from_header=header_fps,
        num_frames_from_content=num_frames,
        begin_stream_seconds=begin,
        end_stream_seconds_from_content=None if end is None else begin + end,
    )

    period = video_decode._frame_period(SimpleNamespace(metadata=metadata))

    assert period == (None if expected is None else pytest.approx(expected, rel=1e-9))


@pytest.mark.parametrize(
    "decode_device, max_calls, ray_remote_args, expected",
    [
        pytest.param("cuda", None, None, 0, id="cuda_reuses_workers"),
        pytest.param("cuda", 1, None, 1, id="cuda_named"),
        pytest.param("cuda", None, {"max_calls": 1}, None, id="cuda_remote_args"),
        pytest.param("cpu", None, None, None, id="cpu"),
    ],
)
def test_default_max_calls(decode_device, max_calls, ray_remote_args, expected):
    actual = video_decode.default_max_calls(
        decode_device, max_calls=max_calls, ray_remote_args=ray_remote_args
    )

    assert actual == expected


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
