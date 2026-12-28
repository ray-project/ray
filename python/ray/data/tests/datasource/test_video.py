import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

import ray
from ray.data._internal.datasource_v2.formats.video.video_reader import VideoReader
from ray.data._internal.util import rows_same
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.expressions import col
from ray.data.tests.util import write_video
from ray.exceptions import RayTaskError

pytestmark = pytest.mark.usefixtures("datasource_v2")


def test_read_videos():
    uri = "s3://anonymous@ray-example-data/basketball.mp4"
    ds = ray.data.read_videos(uri, include_timestamps=True)

    assert ds.count() == 333
    assert ds.schema().names == ["frame", "frame_index", "frame_timestamp"]

    frame_indices = ds.select_columns(["frame_index"]).take_all()
    assert sorted(frame_indices, key=lambda item: item["frame_index"]) == [
        {"frame_index": i} for i in range(333)
    ]

    frame_timestamps = ds.select_columns(["frame_timestamp"]).take_all()
    for t in frame_timestamps:
        assert isinstance(t["frame_timestamp"], np.ndarray)
        assert t["frame_timestamp"].shape[0] == 2

    frame_type, frame_index_type, _ = ds.schema().types

    assert frame_type.shape == (720, 1280, 3)
    assert frame_type.value_type == pa.uint8()
    assert frame_index_type == pa.int64()


def test_read_videos_fps():
    # basketball.mp4 is well above 5 fps (confirmed via get_avg_fps()), so a
    # target of 5 fps subsamples with a stride > 1. Frames are kept at a fixed
    # stride and `frame_index` stays the original source index.
    uri = "s3://anonymous@ray-example-data/basketball.mp4"
    ds = ray.data.read_videos(uri, fps=5)

    frame_indices = sorted(
        item["frame_index"] for item in ds.select_columns(["frame_index"]).take_all()
    )
    assert len(frame_indices) > 1
    stride = frame_indices[1] - frame_indices[0]
    assert stride > 1, "expected subsampling when target fps is below source fps"
    assert frame_indices == list(range(0, 333, stride))


def test_read_videos_resize():
    # `resize` is (height, width), mirroring read_images' `size`.
    uri = "s3://anonymous@ray-example-data/basketball.mp4"
    ds = ray.data.read_videos(uri, resize=(120, 160))

    assert ds.count() == 333
    frame_type = ds.schema().types[0]
    assert frame_type.shape == (120, 160, 3)
    assert ds.take(1)[0]["frame"].shape == (120, 160, 3)


def test_read_videos_keeps_each_files_resolution(tmp_path):
    # Without `resize`, files of different sizes keep their own frame shapes.
    # Both are at least 64 pixels wide: decord 0.6 returns 4-channel frames
    # for a 48-pixel-wide H.264 video.
    pytest.importorskip("av")
    sizes = {"small.mp4": (5, 48, 64), "large.mp4": (7, 96, 128)}
    for name, (num_frames, height, width) in sizes.items():
        frames = np.zeros((num_frames, height, width, 3), np.uint8)
        write_video(str(tmp_path / name), frames, fps=30)

    rows = ray.data.read_videos(str(tmp_path), include_paths=True).take_all()

    shapes = {name: [] for name in sizes}
    for row in rows:
        shapes[row["path"].rsplit("/", 1)[-1]].append(row["frame"].shape)
    assert shapes == {
        name: [(height, width, 3)] * num_frames
        for name, (num_frames, height, width) in sizes.items()
    }


@pytest.fixture
def partitioned_videos(tmp_path):
    """Two 6-frame clips, under ``year=2024/`` and ``year=2025/``."""
    pytest.importorskip("av")
    paths = []
    for year in ("2024", "2025"):
        directory = tmp_path / f"year={year}"
        directory.mkdir()
        paths.append(str(directory / "clip.mp4"))
        write_video(paths[-1], np.zeros((6, 32, 48, 3), np.uint8), fps=30)
    partitioning = Partitioning(PartitionStyle.HIVE, field_types={"year": int})
    return str(tmp_path), paths, partitioning


def test_read_videos_partitioned_with_paths(partitioned_videos):
    root, paths, partitioning = partitioned_videos

    ds = ray.data.read_videos(root, include_paths=True, partitioning=partitioning)

    expected = pd.DataFrame(
        {
            "frame_index": list(range(6)) * 2,
            "year": [2024] * 6 + [2025] * 6,
            "path": [paths[0]] * 6 + [paths[1]] * 6,
        }
    )
    assert rows_same(ds.drop_columns(["frame"]).to_pandas(), expected)


def test_read_videos_filters_typed_partitions(partitioned_videos):
    root, _, partitioning = partitioned_videos

    ds = ray.data.read_videos(root, partitioning=partitioning)
    ds = ds.filter(expr=col("year") == 2024).drop_columns(["frame"])

    expected = pd.DataFrame({"frame_index": list(range(6)), "year": [2024] * 6})
    assert rows_same(ds.to_pandas(), expected)


@pytest.mark.parametrize(
    "column",
    [
        pytest.param("frames", id="typo"),
        pytest.param("frame_timestamp", id="timestamps_not_included"),
    ],
)
def test_read_videos_rejects_unknown_columns(tmp_path, column):
    pytest.importorskip("av")
    path = str(tmp_path / "clip.mp4")
    write_video(path, np.zeros((2, 32, 48, 3), np.uint8), fps=30)

    # V1 raises from its projection and V2 from the read; both name the column.
    with pytest.raises(RayTaskError, match=column):
        ray.data.read_videos(path).select_columns([column]).take(1)


def test_read_videos_gives_each_small_file_its_own_read_task(tmp_path):
    # Sized by bytes on disk, these four clips would share one read task.
    pytest.importorskip("av")
    rng = np.random.default_rng(0)
    for i in range(4):
        frames = rng.integers(0, 256, (8, 64, 64, 3), np.uint8)
        write_video(str(tmp_path / f"clip{i}.mp4"), frames, fps=30)

    ds = ray.data.read_videos(str(tmp_path), override_num_blocks=4).materialize()

    assert ds.num_blocks() == 4


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_video_reader_stops_decoding_at_the_limit(tmp_path):
    pytest.importorskip("av")
    path = str(tmp_path / "clip.mp4")
    write_video(path, np.zeros((60, 32, 48, 3), np.uint8), fps=30)
    reader = VideoReader(columns=["frame_index"], limit=2)

    with pa.input_stream(path) as stream:
        first = next(reader._read_stream(stream, path))

    assert first.column("frame_index").to_pylist() == [0, 1]


def test_read_videos_invalid_params():
    uri = "s3://anonymous@ray-example-data/basketball.mp4"

    # `resize` must contain exactly two positive integers (0 and non-ints rejected).
    with pytest.raises(ValueError):
        ray.data.read_videos(uri, resize=(0, 160))
    with pytest.raises(ValueError):
        ray.data.read_videos(uri, resize=(120, 0))
    with pytest.raises(ValueError):
        ray.data.read_videos(uri, resize=(120,))  # pyrefly: ignore[bad-argument-type]
    with pytest.raises(ValueError):
        ray.data.read_videos(uri, resize=(1.5, 2))  # pyrefly: ignore[bad-argument-type]

    # `fps` must be a positive integer.
    with pytest.raises(ValueError):
        ray.data.read_videos(uri, fps=0)
    with pytest.raises(ValueError):
        ray.data.read_videos(uri, fps=-1)
    with pytest.raises(ValueError):
        ray.data.read_videos(uri, fps=1.5)  # pyrefly: ignore[bad-argument-type]

    # `decode_device` is "cpu" or "cuda", and "cuda" needs a GPU per read task.
    with pytest.raises(ValueError, match="Expected `decode_device`"):
        ray.data.read_videos(uri, decode_device="gpu")  # pyrefly: ignore
    with pytest.raises(ValueError, match="needs a GPU for each read task"):
        ray.data.read_videos(uri, decode_device="cuda")


@pytest.mark.parametrize("datasource_v2", [False], indirect=True)
def test_read_videos_on_gpu_needs_datasource_v2():
    uri = "s3://anonymous@ray-example-data/basketball.mp4"
    with pytest.raises(ValueError, match="needs the DataSourceV2 reader"):
        ray.data.read_videos(uri, decode_device="cuda", num_gpus=1)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
