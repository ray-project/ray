import sys

import pytest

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


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
