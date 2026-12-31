import io
import math
import pathlib
import sys
from fractions import Fraction
from unittest import mock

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

SKIP_REASON = video_decode_skip_reason()
pytestmark = pytest.mark.skipif(SKIP_REASON is not None, reason=str(SKIP_REASON))
if SKIP_REASON is None:
    import torch

NUM_FRAMES, FPS, HEIGHT, WIDTH = 60, 30, 96, 128


def _gray_frames():
    """Frame i is solid gray 16 + 3i, so each decoded frame says which it is."""
    return np.stack(
        [np.full((HEIGHT, WIDTH, 3), 16 + 3 * i, np.uint8) for i in range(NUM_FRAMES)]
    )


def _mpeg_ts_options(b_frames):
    return {"bf": str(b_frames), "b_strategy": "0", "g": "15", "crf": "5"}


SOURCES = [
    pytest.param(pathlib.Path, id="path_object"),
    pytest.param(lambda path: pathlib.Path(path).read_bytes(), id="bytes"),
    pytest.param(
        lambda path: io.BytesIO(pathlib.Path(path).read_bytes()), id="file_object"
    ),
]


@pytest.fixture(scope="module")
def video_path(tmp_path_factory):
    """60 gray frames at 30 fps."""
    path = str(tmp_path_factory.mktemp("video") / "gray.mp4")
    write_video(path, _gray_frames(), fps=FPS)
    return path


@pytest.fixture(scope="module")
def no_last_duration_video_path(tmp_path_factory):
    """Like ``video_path``, but on a 1/90000 clock, for which PyAV's MP4 muxer
    doesn't store the last frame's duration: the stream seems to end where that
    frame starts, and its average frame rate is a little above 30."""
    path = str(tmp_path_factory.mktemp("video") / "no_last_duration.mp4")
    write_video(path, _gray_frames(), fps=FPS, time_base=Fraction(1, 90000))
    return path


@pytest.fixture(scope="module")
def uneven_video_path(tmp_path_factory):
    """Like ``video_path``, but each frame starts up to 8 ms early or late, as
    in phone video. It still averages 30 fps, but FFmpeg's ``r_frame_rate``,
    the rate whose grid every timestamp is on, is far higher."""
    path = str(tmp_path_factory.mktemp("video") / "uneven.mp4")
    start_times = [i / FPS + 0.008 * math.sin(1.7 * i) for i in range(NUM_FRAMES)]
    write_video(
        path,
        _gray_frames(),
        fps=FPS,
        time_base=Fraction(1, 90000),
        start_times=start_times,
    )
    return path


@pytest.fixture(scope="module")
def late_start_video_path(tmp_path_factory):
    """Like ``video_path``, but the first frame starts two frames into the
    stream, as when an encoder delays it for B-frames without an edit list."""
    path = str(tmp_path_factory.mktemp("video") / "late_start.mp4")
    start_times = [(i + 2) / FPS for i in range(NUM_FRAMES)]
    write_video(
        path,
        _gray_frames(),
        fps=FPS,
        time_base=Fraction(1, 90000),
        start_times=start_times,
    )
    return path


@pytest.fixture(scope="module")
def mkv_video_path(tmp_path_factory):
    """``video_path``'s frames in Matroska, whose header has no frame count."""
    path = str(tmp_path_factory.mktemp("video") / "gray.mkv")
    write_video(path, _gray_frames(), fps=FPS)
    return path


def _identify(frames):
    """The index of each decoded frame, read back from its gray level."""
    return torch.round((frames.float().mean(dim=(1, 2, 3)) - 16) / 3).long()


def test_decode_video(video_path):
    out = decode_video(video_path, device="cpu", include_timestamps=True)

    index = torch.arange(NUM_FRAMES)
    assert out["frame"].dtype == torch.uint8
    assert out["frame"].shape == (NUM_FRAMES, HEIGHT, WIDTH, 3)
    assert torch.equal(_identify(out["frame"]), index)
    assert torch.equal(out["frame_index"], index)
    torch.testing.assert_close(
        out["frame_timestamp"],
        torch.stack([index / FPS, (index + 1) / FPS], dim=1).double(),
    )


@pytest.mark.parametrize(
    "kwargs, expected",
    [
        pytest.param({"fps": 10}, range(0, 60, 3), id="fps"),
        pytest.param({"fps": 60}, range(60), id="fps_above_source"),
        pytest.param(
            {"start_seconds": 0.5, "end_seconds": 1.0}, range(15, 30), id="window"
        ),
        pytest.param(
            {"start_seconds": 0.51, "end_seconds": 1.0},
            range(16, 30),
            id="window_starts_mid_frame",
        ),
        pytest.param(
            {"start_seconds": 0.5, "end_seconds": 1.0, "fps": 10},
            range(15, 30, 3),
            id="window_fps",
        ),
        pytest.param(
            {"start_seconds": 0.55, "end_seconds": 1.0, "fps": 10},
            range(18, 30, 3),
            id="window_fps_keeps_video_grid",
        ),
        pytest.param({"start_seconds": 1.5}, range(45, 60), id="open_end"),
        pytest.param({"end_seconds": 0.5}, range(0, 15), id="open_start"),
        pytest.param(
            {"start_seconds": -1.0, "end_seconds": 0.11}, range(0, 4), id="before_video"
        ),
        pytest.param(
            {"start_seconds": 1.5, "end_seconds": 9.0}, range(45, 60), id="past_video"
        ),
        pytest.param(
            {"start_seconds": 5.0, "end_seconds": 6.0}, range(0), id="after_video"
        ),
        pytest.param(
            {"start_seconds": 0.5, "end_seconds": 0.5}, range(0), id="empty_window"
        ),
    ],
)
def test_decode_video_selects_frames(video_path, kwargs, expected):
    out = decode_video(video_path, device="cpu", include_timestamps=True, **kwargs)

    expected = torch.tensor(list(expected), dtype=torch.int64)
    assert out["frame"].shape == (len(expected), HEIGHT, WIDTH, 3)
    assert torch.equal(_identify(out["frame"]), expected)
    assert torch.equal(out["frame_index"], expected)
    assert out["frame_timestamp"].shape == (len(expected), 2)


@pytest.mark.parametrize("video", ["video_path", "no_last_duration_video_path"])
def test_decode_video_fps_samples_at_the_header_frame_rate(request, video):
    # 30 / 12 = 2.5 rounds to a stride of 2, as read_videos' decord path does.
    # A frame rate a little above 30 would round to 3.
    out = decode_video(request.getfixturevalue(video), device="cpu", fps=12)

    assert out["frame_index"].tolist() == list(range(0, NUM_FRAMES, 2))


def test_decode_video_fps_with_uneven_frame_times(uneven_video_path):
    out = decode_video(uneven_video_path, device="cpu", fps=10)

    assert out["frame_index"].tolist() == list(range(0, NUM_FRAMES, 3))


@pytest.mark.parametrize("fps", [None, 10])
@pytest.mark.parametrize(
    "video",
    [
        "video_path",
        "no_last_duration_video_path",
        "uneven_video_path",
        "late_start_video_path",
        "mkv_video_path",
    ],
)
def test_decode_video_windows_tile_the_video(request, video, fps):
    video_path = request.getfixturevalue(video)
    expected = decode_video(video_path, device="cpu", fps=fps, include_timestamps=True)

    # The last window runs past the end: late_start_video_path ends after 2 s.
    edges = [0.0, 0.7, 1.35, 2.0, 9.0]
    windows = [
        decode_video(
            video_path,
            device="cpu",
            fps=fps,
            start_seconds=start,
            end_seconds=end,
            include_timestamps=True,
        )
        for start, end in zip(edges, edges[1:])
    ]

    assert all(
        torch.equal(torch.cat([w[name] for w in windows]), expected[name])
        for name in expected
    )


@pytest.mark.parametrize(
    "video, expected",
    [
        pytest.param("video_path", True, id="constant_frame_rate_mp4"),
        pytest.param("uneven_video_path", False, id="uneven_frame_times"),
        pytest.param("mkv_video_path", False, id="no_frame_count"),
    ],
)
def test_seeks_like_exact_mode(request, video, expected):
    decoder = video_decode.open_decoder(
        request.getfixturevalue(video), device="cpu", seek_mode="approximate"
    )

    assert video_decode.seeks_like_exact_mode(decoder) == expected


def test_decode_video_window_reads_part_of_the_video(tmp_path):
    # A window of constant frame rate MP4 reads the header and the frames near
    # the window, not the whole video.
    path = tmp_path / "noise.mp4"
    rng = np.random.default_rng(0)
    frames = rng.integers(0, 256, (10 * FPS, HEIGHT, WIDTH, 3), np.uint8)
    write_video(str(path), frames, fps=FPS, options={"g": str(FPS)})
    source = CountingBytesIO(path.read_bytes())

    out = decode_video(source, device="cpu", start_seconds=9.0)

    assert out["frame_index"].tolist() == list(range(9 * FPS, 10 * FPS))
    assert source.bytes_read < len(source.getvalue()) / 2


def test_decode_video_window_falls_back_to_exact_mode_when_frames_shift(
    video_path, monkeypatch
):
    # In approximate seek mode, NVDEC can lose an open-GOP keyframe and shift
    # every later frame; the window is then decoded again in exact mode.
    from torchcodec.decoders import VideoDecoder

    init, get_frames_in_range = VideoDecoder.__init__, VideoDecoder.get_frames_in_range

    def record_seek_mode(self, *args, seek_mode="exact", **kwargs):
        init(self, *args, seek_mode=seek_mode, **kwargs)
        self.loses_keyframes = seek_mode == "approximate"

    def lose_keyframe_30(self, start, stop, step=1):
        if self.loses_keyframes and start <= 30 < stop:
            start += 1
        return get_frames_in_range(self, start, stop, step)

    monkeypatch.setattr(VideoDecoder, "__init__", record_seek_mode)
    monkeypatch.setattr(VideoDecoder, "get_frames_in_range", lose_keyframe_30)

    out = decode_video(video_path, device="cpu", start_seconds=0.5, end_seconds=1.5)

    assert out["frame_index"].tolist() == list(range(15, 45))
    assert torch.equal(_identify(out["frame"]), torch.arange(15, 45))


@pytest.mark.parametrize("to_source", SOURCES)
def test_decode_video_rejects_mpeg_ts_it_would_misread(tmp_path, to_source):
    # With B-frames, torchcodec's seeks miss: asked for frame 0, it returns a
    # later one, with no error.
    path = str(tmp_path / "b_frames.ts")
    write_video(path, _gray_frames(), fps=FPS, options=_mpeg_ts_options(b_frames=3))

    with pytest.raises(RuntimeError, match="MP4"):
        decode_video(to_source(path), device="cpu", fps=1)


@pytest.mark.parametrize("kwargs", [{}, {"fps": 10}], ids=["all", "fps"])
def test_decode_video_mpeg_ts_without_b_frames(tmp_path, kwargs):
    path = str(tmp_path / "no_b_frames.ts")
    write_video(path, _gray_frames(), fps=FPS, options=_mpeg_ts_options(b_frames=0))

    out = decode_video(path, device="cpu", **kwargs)

    stride = 3 if kwargs else 1
    assert out["frame_index"].tolist() == list(range(0, NUM_FRAMES, stride))
    assert torch.equal(_identify(out["frame"]), out["frame_index"])


def test_decode_video_window_does_not_copy_frames(video_path):
    # Starting mid-frame, the decoder also returns the frame on screen at the
    # start, which is dropped. The kept frames stay in the decoded buffer
    # rather than being copied out, so peak memory stays at one window.
    frames = decode_video(
        video_path, device="cpu", start_seconds=0.55, end_seconds=1.0
    )["frame"]

    assert frames.untyped_storage().nbytes() > frames.nbytes


@pytest.mark.parametrize(
    "kwargs, num_frames",
    [
        pytest.param({}, NUM_FRAMES, id="all"),
        pytest.param({"start_seconds": 5.0}, 0, id="empty"),
    ],
)
def test_decode_video_resize(video_path, kwargs, num_frames):
    out = decode_video(video_path, device="cpu", resize=(48, 64), **kwargs)

    assert out["frame"].shape == (num_frames, 48, 64, 3)
    assert out["frame"].is_contiguous()
    assert torch.equal(_identify(out["frame"]), torch.arange(num_frames))


@pytest.mark.parametrize("to_source", SOURCES)
def test_decode_video_sources(video_path, to_source):
    expected = decode_video(video_path, device="cpu", include_timestamps=True)

    out = decode_video(to_source(video_path), device="cpu", include_timestamps=True)

    assert out.keys() == expected.keys()
    assert all(torch.equal(out[name], expected[name]) for name in expected)


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({}, id="all"),
        pytest.param({"fps": 10}, id="fps"),
        pytest.param({"start_seconds": 0.25, "end_seconds": 1.75}, id="window"),
        pytest.param(
            {"start_seconds": 0.25, "end_seconds": 1.75, "fps": 10}, id="window_fps"
        ),
    ],
)
def test_decode_video_in_small_batches(video_path, restore_data_context, kwargs):
    # With `resize`, frames decode in batches that fit the target block size.
    def decode():
        return decode_video(
            video_path,
            device="cpu",
            resize=(48, 64),
            include_timestamps=True,
            **kwargs,
        )

    expected = decode()
    restore_data_context.target_max_block_size = 7 * HEIGHT * WIDTH * 3

    out = decode()

    assert all(torch.equal(out[name], expected[name]) for name in expected)


@pytest.mark.parametrize("seek_mode", ["exact", "approximate"])
def test_get_frames_in_runs_matches_get_frames_at(video_path, seek_mode):
    # Decoding by runs, as GPU reads of LeRobot video do, returns what
    # torchcodec does: runs, gaps, duplicates, any order, the last frame.
    decoder = video_decode.open_decoder(
        video_path, device="cpu", seek_mode=seek_mode, dimension_order="NCHW"
    )
    indices = [20, 21, 22, 3, 59, 58, 21, 0, 40]

    actual = video_decode.get_frames_in_runs(decoder, indices)

    expected = decoder.get_frames_at(indices)
    assert all(
        torch.equal(getattr(actual, name), getattr(expected, name))
        for name in ("data", "pts_seconds", "duration_seconds")
    )


def test_get_frames_in_runs_decodes_once_without_the_last_duration(video_path):
    decoder = video_decode.open_decoder(video_path, device="cpu")
    # What torchcodec reports on FFmpeg 5.1 to 7.1 for a file that doesn't store
    # the last frame's duration: the stream ends where that frame starts.
    end = (NUM_FRAMES - 1) / FPS
    decoder.metadata.end_stream_seconds_from_content = end
    decoder.metadata.average_fps = NUM_FRAMES / end

    with mock.patch.object(
        decoder, "get_frames_in_range", wraps=decoder.get_frames_in_range
    ) as get_frames_in_range:
        frames = video_decode.get_frames_in_runs(decoder, list(range(20, NUM_FRAMES)))

    assert torch.equal(_identify(frames.data), torch.arange(20, NUM_FRAMES))
    get_frames_in_range.assert_called_once()


def test_get_frames_in_runs_decodes_from_the_start_one_block_at_a_time(
    video_path, restore_data_context
):
    # When no decode near a run returns it, as when NVDEC loses the open-GOP
    # keyframe a seek lands on, the run is decoded forward from the first
    # frame, a target block per call, not the whole prefix at once.
    restore_data_context.target_max_block_size = 10 * HEIGHT * WIDTH * 3
    decoder = video_decode.open_decoder(video_path, device="cpu")
    get_frames_in_range = decoder.get_frames_in_range
    decoded_spans = []

    def lose_keyframes(start, stop):
        if start == 45:
            # Frame 45 is lost, and every later frame shifts by one.
            return get_frames_in_range(46, stop)
        if start % 10:
            # Shifted past the last frame.
            raise RuntimeError(
                "Requested next frame while there are no more frames left to decode."
            )
        decoded_spans.append(stop - start)
        return get_frames_in_range(start, stop)

    with mock.patch.object(decoder, "get_frames_in_range", side_effect=lose_keyframes):
        frames = video_decode.get_frames_in_runs(decoder, list(range(45, NUM_FRAMES)))

    assert torch.equal(_identify(frames.data), torch.arange(45, NUM_FRAMES))
    assert max(decoded_spans) == 10


def test_iter_frames_batches_fit_target_block_size(video_path, restore_data_context):
    restore_data_context.target_max_block_size = 10 * HEIGHT * WIDTH * 3
    decoder = video_decode.open_decoder(video_path, device="cpu")

    sizes = [len(batch["frame"]) for batch in video_decode.iter_frames(decoder)]

    assert sizes == [10] * 6


@pytest.mark.parametrize(
    "kwargs, match",
    [
        pytest.param({"device": "cpu", "fps": 0}, "positive integer", id="fps"),
        pytest.param(
            {"device": "cpu", "resize": (0, 64)}, "positive integers", id="resize"
        ),
        pytest.param(
            {"device": "cpu", "start_seconds": 2.0, "end_seconds": 1.0},
            "at most",
            id="window",
        ),
        pytest.param({"device": "mps"}, "'cpu' or 'cuda'", id="device"),
        pytest.param({"device": "gpu"}, "'cpu' or 'cuda'", id="unknown_device"),
    ],
)
def test_decode_video_rejects_invalid_arguments(video_path, kwargs, match):
    with pytest.raises(ValueError, match=match):
        decode_video(video_path, **kwargs)


def test_decode_video_in_map_batches(ray_start_regular_shared, video_path):
    def decode(batch):
        decoded = [
            decode_video(video, device="cpu", fps=10) for video in batch["bytes"]
        ]
        return {
            "num_frames": [len(d["frame"]) for d in decoded],
            "last_frame_index": [int(d["frame_index"][-1]) for d in decoded],
        }

    ds = ray.data.read_binary_files([video_path] * 2).map_batches(decode)

    expected = pd.DataFrame({"num_frames": [20, 20], "last_frame_index": [57, 57]})
    assert rows_same(ds.to_pandas(), expected)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
