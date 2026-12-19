"""Tests for ``include_paths`` validation on ``read_csv`` and ``read_json``.

Regression tests for https://github.com/ray-project/ray/issues/68908: string
values were silently treated as ``True`` instead of raising.
"""

import pytest

import ray
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa


@pytest.mark.parametrize("include_paths", ["src", "", 1, [], None])
def test_read_csv_rejects_non_bool_include_paths(tmp_path, include_paths, datasource_v2):
    # The check runs before a datasource is selected, so the same TypeError is
    # raised on both the V1 and V2 paths.
    path = tmp_path / "data.csv"
    path.write_text("id\n1\n")
    with pytest.raises(TypeError, match="`include_paths` must be a boolean"):
        ray.data.read_csv(str(path), include_paths=include_paths)


@pytest.mark.parametrize("include_paths", ["src", "", 1, [], None])
def test_read_json_rejects_non_bool_include_paths(tmp_path, include_paths, datasource_v2):
    path = tmp_path / "data.json"
    path.write_text('{"id": 1}\n')
    with pytest.raises(TypeError, match="`include_paths` must be a boolean"):
        ray.data.read_json(str(path), include_paths=include_paths)


@pytest.mark.parametrize("datasource_v2", [False, True], indirect=True)
def test_read_csv_json_bool_include_paths_unchanged(
    ray_start_regular_shared, tmp_path, datasource_v2
):
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("id\n1\n")
    json_path = tmp_path / "data.json"
    json_path.write_text('{"id": 1}\n')

    row = ray.data.read_csv(str(csv_path), include_paths=True).take(1)[0]
    assert sorted(row) == ["id", "path"]
    row = ray.data.read_json(str(json_path), include_paths=True).take(1)[0]
    assert sorted(row) == ["id", "path"]

    row = ray.data.read_csv(str(csv_path), include_paths=False).take(1)[0]
    assert sorted(row) == ["id"]
    row = ray.data.read_json(str(json_path), include_paths=False).take(1)[0]
    assert sorted(row) == ["id"]
