import os
import sys

import fsspec
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ray.data._internal.datasource.lerobot_datasource import (
    _build_schema,
    _decode_image_frames,
    _join_under_root,
    _LeRobotRoot,
    _prepare_delta_segment,
    _read_lerobot_segment,
    _resolve_paths,
)
from ray.data._internal.object_extensions.arrow import (
    AUTOLOAD_PICKLE_OBJECT_SCALAR_ENV_VAR,
    ArrowPythonObjectArray,
)
from ray.data._internal.untrusted_unpickling import guard_iterator

N_ROWS = 3


def _exploit_column(marker, n):
    class Exploit:
        def __reduce__(self):
            return (os.system, (f"touch {marker}",))

    return ArrowPythonObjectArray.from_objects([Exploit()] * n)


def _shard_columns(n=N_ROWS):
    return {
        "index": pa.array(range(n), pa.int64()),
        "episode_index": pa.array([0] * n, pa.int64()),
        "frame_index": pa.array(range(n), pa.int64()),
        "timestamp": pa.array([i / 10 for i in range(n)], pa.float64()),
        "task_index": pa.array([0] * n, pa.int64()),
    }


def _make_root(tmp_path) -> _LeRobotRoot:
    """A no-camera, no-delta root; the segment reader only touches a few fields."""
    return _LeRobotRoot(
        root=str(tmp_path),
        fs=fsspec.filesystem("file"),
        fs_root=str(tmp_path),
        data_path="data/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet",
        video_path=None,
        video_keys=[],
        image_keys=[],
        tasks_dict={0: "test_task"},
        schema=pa.schema([]),
        row_size_bytes=64,
        total_frames=N_ROWS,
        fps=10,
        storage_options={},
        stats_json="{}",
        frame_tolerance_s=0.05,
        delta_steps={},
    )


def _read_segment(root, shard):
    # ``ep_slice`` is only consulted for video or delta reads. Run the read the
    # way the read operator does: under the untrusted-unpickling guard.
    return list(
        guard_iterator(
            lambda: _read_lerobot_segment(
                root, 0, N_ROWS, 0, [str(shard)], pa.table({}), 1 << 20
            )
        )
    )


def test_read_lerobot_segment_allows_plain_columns(tmp_path):
    shard = tmp_path / "shard.parquet"
    pq.write_table(pa.table(_shard_columns()), shard)

    tables = _read_segment(_make_root(tmp_path), shard)

    assert len(tables) == 1
    assert tables[0].num_rows == N_ROWS
    assert tables[0].column("task").to_pylist() == ["test_task"] * N_ROWS


@pytest.mark.parametrize("n_rows", [0, N_ROWS - 1])
def test_read_lerobot_segment_rejects_missing_rows(tmp_path, n_rows):
    shard = tmp_path / "shard.parquet"
    pq.write_table(pa.table(_shard_columns(n_rows)), shard)

    with pytest.raises(ValueError, match=f"Expected {N_ROWS} rows.* have {n_rows}"):
        _read_segment(_make_root(tmp_path), shard)


@pytest.mark.parametrize("evil_col", ["evil", "task_index"])
def test_read_lerobot_segment_rejects_pickle_object_columns(tmp_path, evil_col):
    """A tampered data shard must be rejected before anything is unpickled, even
    when the evil column shadows ``task_index``, which the reader materializes."""
    marker = tmp_path / "exploit_marker"
    shard = tmp_path / "shard.parquet"
    columns = {**_shard_columns(), evil_col: _exploit_column(marker, N_ROWS)}
    pq.write_table(pa.table(columns), shard)

    with pytest.raises(ValueError, match="arrow_pickled_object"):
        _read_segment(_make_root(tmp_path), shard)

    assert not marker.exists(), "pickle.load executed attacker code"


def test_read_lerobot_segment_allows_pickle_object_columns_with_env_var(
    tmp_path, monkeypatch
):
    monkeypatch.setenv(AUTOLOAD_PICKLE_OBJECT_SCALAR_ENV_VAR, "1")
    shard = tmp_path / "shard.parquet"
    columns = {
        **_shard_columns(),
        "obj": ArrowPythonObjectArray.from_objects([{"key": "value"}] * N_ROWS),
    }
    pq.write_table(pa.table(columns), shard)

    tables = _read_segment(_make_root(tmp_path), shard)

    assert tables[0].column("obj").to_pylist() == [{"key": "value"}] * N_ROWS


@pytest.mark.parametrize(
    "indices,row_episodes,ep_ids,ep_from,ep_to,exc_type,match",
    [
        # Interior duplicate/gap with matching first/last index.
        (
            [0, 1, 1, 3],
            [0, 0, 0, 0],
            [0],
            [0],
            [4],
            RuntimeError,
            "contiguous whole-episode",
        ),
        # Duplicate episode_index rows in ep_slice.
        (
            [0, 1, 2, 3],
            [0, 0, 1, 1],
            [0, 1, 1],
            [0, 2, 99],
            [2, 4, 101],
            ValueError,
            "duplicate episode_index",
        ),
        # The last frame of the first episode is tagged with the second one.
        (
            [0, 1, 2, 3],
            [0, 1, 1, 1],
            [0, 1],
            [0, 2],
            [2, 4],
            ValueError,
            r"Frame 1 has episode_index 1, but that episode covers frames \[2, 4\)",
        ),
        # The first frame of the second episode is tagged with the first one.
        (
            [0, 1, 2, 3],
            [0, 0, 0, 1],
            [0, 1],
            [0, 2],
            [2, 4],
            ValueError,
            r"Frame 2 has episode_index 0, but that episode covers frames \[0, 2\)",
        ),
    ],
)
def test_prepare_delta_segment_rejects_invalid_inputs(
    tmp_path, indices, row_episodes, ep_ids, ep_from, ep_to, exc_type, match
):
    root = _make_root(tmp_path)._replace(delta_steps={"state": [-1, 0, 1]})
    full = pa.table(
        {
            "index": pa.array(indices, pa.int64()),
            "episode_index": pa.array(row_episodes, pa.int64()),
            "state": pa.array([1.0, 2.0, 3.0, 4.0], pa.float32()),
        }
    )
    ep_slice = pa.table(
        {
            "episode_index": pa.array(ep_ids, pa.int64()),
            "_global_from_index": pa.array(ep_from, pa.int64()),
            "_global_to_index": pa.array(ep_to, pa.int64()),
        }
    )
    with pytest.raises(exc_type, match=match):
        _prepare_delta_segment(root, full, ep_slice)


@pytest.mark.parametrize(
    "values,is_valid",
    [
        (pa.array([1, 2], pa.int64()), True),
        (pa.array([1, None], pa.int64()), False),
        (pa.array([[1, 2], [3, 4]], pa.list_(pa.float32())), True),
        (pa.array([[1, 2], [3, None]], pa.list_(pa.float32())), False),
        (pa.array([[1, 2], [3, None]], pa.list_(pa.float32(), 2)), False),
        (pa.array([[[1]], [[None]]], pa.list_(pa.list_(pa.float32()))), False),
        # NaN is a value, not a null.
        (pa.array([[1.0], [float("nan")]], pa.list_(pa.float32())), True),
        # A null outside of the slice doesn't matter.
        (pa.array([[None], [1], [2]], pa.list_(pa.float32())).slice(1), True),
    ],
)
def test_prepare_delta_segment_rejects_null_values(tmp_path, values, is_valid):
    root = _make_root(tmp_path)._replace(delta_steps={"action": [0]})
    full = pa.table({"index": [0, 1], "episode_index": [0, 0], "action": values})
    ep_slice = pa.table(
        {"episode_index": [0], "_global_from_index": [0], "_global_to_index": [2]}
    )
    if is_valid:
        segment = _prepare_delta_segment(root, full, ep_slice)
        np.testing.assert_array_equal(
            segment.tabular_base["action"], np.array(values.to_pylist())
        )
    else:
        with pytest.raises(ValueError, match="'action' cannot contain null values"):
            _prepare_delta_segment(root, full, ep_slice)


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("../x", id="parent_dir"),
        pytest.param("a/../../x", id="nested_parent_dir"),
        pytest.param("/abs/x", id="absolute"),
        pytest.param("..\\x", id="backslash_parent_dir"),
    ],
)
def test_join_under_root_rejects_paths_outside_root(path):
    with pytest.raises(ValueError, match="outside the dataset root"):
        _join_under_root("/ds", path)


@pytest.mark.parametrize(
    "read",
    [
        pytest.param(
            lambda root, episodes: _build_schema(
                episodes, "../x", [], [], root.fs, root.fs_root
            ),
            id="schema",
        ),
        pytest.param(
            lambda root, episodes: _resolve_paths(
                root._replace(data_path="../x"), episodes
            ),
            id="data_path",
        ),
        pytest.param(
            lambda root, episodes: _resolve_paths(
                root._replace(video_keys=["cam"], video_path="../x"), episodes
            ),
            id="video_path",
        ),
        pytest.param(
            lambda root, episodes: _decode_image_frames(
                root._replace(image_keys=["cam"]),
                pa.table({"cam": [{"bytes": None, "path": "../x"}]}),
            ),
            id="image_path",
        ),
    ],
)
def test_every_dataset_supplied_path_is_checked(tmp_path, read):
    episodes = pa.table(
        {
            "data/chunk_index": [0],
            "data/file_index": [0],
            "videos/cam/chunk_index": [0],
            "videos/cam/file_index": [0],
        }
    )
    with pytest.raises(ValueError, match="outside the dataset root"):
        read(_make_root(tmp_path), episodes)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
