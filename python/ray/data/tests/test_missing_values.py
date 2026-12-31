import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.util import rows_same
from ray.tests.conftest import *  # noqa

NAN = float("nan")

# "x" has a null (id 1), a NaN (id 2) and both kinds of missing value in one
# row with "s" (id 4). "id" is never missing.
ROWS = [
    {"id": 0, "x": 1.0, "s": "a"},
    {"id": 1, "x": None, "s": "b"},
    {"id": 2, "x": NAN, "s": "c"},
    {"id": 3, "x": 4.0, "s": None},
    {"id": 4, "x": None, "s": None},
    {"id": 5, "x": 6.0, "s": "f"},
]


@pytest.fixture
def pandas_ds(ray_start_regular_shared):
    # Each frame has its own 0-based index. With another index, expressions
    # give wrong results on pandas blocks until #69469 fixes #69468.
    df = pd.DataFrame(ROWS)
    frames = [df.iloc[:3], df.iloc[3:]]
    return ray.data.from_pandas([frame.reset_index(drop=True) for frame in frames])


def _rows_with_ids(ids):
    return pd.DataFrame([row for row in ROWS if row["id"] in ids])


@pytest.mark.parametrize(
    "kwargs,expected_ids",
    [
        pytest.param({}, [0, 5], id="any_all_columns"),
        pytest.param({"subset": ["x"]}, [0, 3, 5], id="null_and_nan"),
        pytest.param({"subset": "s"}, [0, 1, 2, 5], id="subset_str"),
        pytest.param({"how": "all"}, [0, 1, 2, 3, 4, 5], id="all_never_all_missing"),
        pytest.param({"how": "all", "subset": ["x", "s"]}, [0, 1, 2, 3, 5], id="all"),
        pytest.param({"thresh": 3}, [0, 5], id="thresh_all_columns"),
        pytest.param({"thresh": 1, "subset": ["x", "s"]}, [0, 1, 2, 3, 5], id="thresh"),
        pytest.param({"thresh": 0}, [0, 1, 2, 3, 4, 5], id="thresh_zero"),
        pytest.param(
            {"how": "all", "thresh": 2, "subset": ["x", "s"]},
            [0, 5],
            id="thresh_overrides_how",
        ),
    ],
)
def test_dropna(ray_start_regular_shared, kwargs, expected_ids):
    ds = ray.data.from_items(ROWS, override_num_blocks=3)

    assert rows_same(ds.dropna(**kwargs).to_pandas(), _rows_with_ids(expected_ids))


@pytest.mark.parametrize(
    "kwargs,expected_ids",
    [
        pytest.param({}, [0, 5], id="any"),
        pytest.param({"thresh": 1, "subset": ["x", "s"]}, [0, 1, 2, 3, 5], id="thresh"),
    ],
)
def test_dropna_pandas_blocks(pandas_ds, kwargs, expected_ids):
    assert rows_same(
        pandas_ds.dropna(**kwargs).to_pandas(), _rows_with_ids(expected_ids)
    )


def test_dropna_parquet(ray_start_regular_shared, tmp_path, datasource_v2):
    # Reading Parquet lets the optimizer push the filter into the read.
    pq.write_table(pa.Table.from_pylist(ROWS), tmp_path / "rows.parquet")
    ds = ray.data.read_parquet(str(tmp_path))

    assert rows_same(ds.dropna(subset=["x"]).to_pandas(), _rows_with_ids([0, 3, 5]))


def test_dropna_without_blocks(ray_start_regular_shared):
    # With no blocks, the dataset has no schema and no columns to check.
    assert ray.data.from_items([]).dropna().take_all() == []


@pytest.mark.parametrize(
    "kwargs,match",
    [
        pytest.param({"how": "some"}, "how must be", id="bad_how"),
        pytest.param({"thresh": -1}, "thresh must be", id="negative_thresh"),
        pytest.param({"subset": []}, "subset must name at least", id="empty_subset"),
        pytest.param({"subset": ["x", "x"]}, "subset repeats a column", id="repeated"),
        pytest.param(
            {"subset": ["missing"]}, "'missing', but there's no such", id="unknown"
        ),
    ],
)
def test_dropna_invalid_arguments(ray_start_regular_shared, kwargs, match):
    ds = ray.data.from_items(ROWS)

    with pytest.raises(ValueError, match=match):
        ds.dropna(**kwargs)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
