import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

import ray
from ray.data._internal.arrow_ops.transform_pyarrow import ROW_HASH_COLUMN
from ray.data._internal.util import rows_same
from ray.exceptions import UserCodeException
from ray.tests.conftest import *  # noqa

ALL_COLUMNS = pytest.param(None, id="all_columns")


@pytest.mark.parametrize(
    "from_blocks, block",
    [
        pytest.param(
            ray.data.from_arrow,
            pa.table({"a": [1, 2, 1], "b": ["x", "y", "x"]}),
            id="arrow",
        ),
        pytest.param(
            ray.data.from_pandas,
            pd.DataFrame({"a": [1, 2, 1], "b": ["x", "y", "x"]}),
            id="pandas",
        ),
    ],
)
def test_distinct_all_columns(ray_start_regular_shared, from_blocks, block):
    # Duplicates both within each block and across the three blocks.
    ds = from_blocks([block, block, block])
    expected = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
    assert rows_same(ds.distinct().to_pandas(), expected)


def test_distinct_keys_keeps_one_input_row_per_key(ray_start_regular_shared):
    rows = [{"k": i % 3, "v": i} for i in range(12)]
    ds = ray.data.from_items(rows, override_num_blocks=4)
    out = ds.distinct(keys="k").take_all()
    assert sorted(row["k"] for row in out) == [0, 1, 2]
    assert all(row in rows for row in out)


def test_distinct_keys_keeps_tensor_columns(ray_start_regular_shared):
    rows = [{"k": i % 2, "t": np.full((2, 2), i)} for i in range(6)]
    ds = ray.data.from_items(rows, override_num_blocks=3)
    out = ds.distinct(keys=["k"]).take_all()
    # Each kept tensor comes from a row with the kept key (i % 2 == k).
    assert sorted((row["k"], row["t"][0, 0] % 2, row["t"].shape) for row in out) == [
        (0, 0, (2, 2)),
        (1, 1, (2, 2)),
    ]


@pytest.mark.parametrize("keys", [ALL_COLUMNS, pytest.param(["x"], id="key_subset")])
def test_distinct_nulls_and_nans(ray_start_regular_shared, keys):
    # A NaN with its sign and a payload bit set, unlike np.nan.
    other_nan = np.array([0xFFF8000000000001], dtype=np.uint64).view(np.float64)[0]
    x = pa.array(
        np.array([1.0, np.nan, other_nan, 0.0, -0.0, 0.0, 1.0]),
        mask=np.array([False, False, False, True, False, False, False]),
    )
    block = pa.table({"x": x, "y": [0] * 7})
    ds = ray.data.from_arrow([block, block])
    out = ds.distinct(keys=keys).take_all()
    assert sorted(str(row["x"]) for row in out) == ["0.0", "1.0", "None", "nan"]


@pytest.mark.parametrize("keys", [ALL_COLUMNS, pytest.param(["k"], id="key_subset")])
def test_distinct_unknown_schema(ray_start_regular_shared, keys):
    ds = ray.data.range(6, override_num_blocks=3).map_batches(
        lambda batch: {"k": batch["id"] % 2}
    )
    assert ds.schema(fetch_if_missing=False) is None
    assert sorted(row["k"] for row in ds.distinct(keys=keys).take_all()) == [0, 1]


@pytest.mark.parametrize("keys", [ALL_COLUMNS, pytest.param(["k"], id="key_subset")])
def test_distinct_doesnt_run_dataset(ray_start_regular_shared, keys):
    def fail(batch):
        raise AssertionError("distinct() ran the dataset")

    # The UDF hides the schema from the plan, so finding the columns would run it.
    ds = ray.data.range(3).map_batches(fail)
    ds.distinct(keys=keys)


def test_distinct_row_hash_column_name(ray_start_regular_shared):
    ds = ray.data.from_items([{ROW_HASH_COLUMN: 1}])
    with pytest.raises(UserCodeException, match=ROW_HASH_COLUMN):
        ds.distinct().take_all()
    assert ds.distinct(keys=ROW_HASH_COLUMN).take_all() == [{ROW_HASH_COLUMN: 1}]


@pytest.mark.parametrize("keys", [ALL_COLUMNS, pytest.param(["id"], id="key_subset")])
def test_distinct_empty(ray_start_regular_shared, keys):
    assert ray.data.range(0).distinct(keys=keys).take_all() == []


def test_distinct_no_columns(ray_start_regular_shared):
    # Three rows with no columns are all equal.
    ds = ray.data.range(3).select_columns([])
    assert ds.distinct().count() == 1


@pytest.mark.parametrize(
    "keys, match",
    [
        pytest.param([], "at least one column", id="empty"),
        pytest.param(["a", "a"], "more than once", id="repeated"),
        pytest.param(["a", "c"], "no such column", id="missing"),
    ],
)
def test_distinct_invalid_keys(ray_start_regular_shared, keys, match):
    ds = ray.data.from_items([{"a": 1, "b": 2}])
    with pytest.raises(ValueError, match=match):
        ds.distinct(keys=keys)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
