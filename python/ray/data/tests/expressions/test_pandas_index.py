"""Integration tests for expressions on pandas blocks with a non-default index."""

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

import ray
from ray.data.datatype import DataType
from ray.data.expressions import (
    col,
    monotonically_increasing_id,
    random,
    udf,
    uuid,
)
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa


@pytest.fixture
def filtered_ds(ray_start_regular_shared):
    """A dataset whose pandas block keeps index 1, 2, 3 after the filter."""
    df = pd.DataFrame(
        {
            "id": [0, 1, 2, 3],
            "x": [-10.0, -20.0, -30.0, -40.0],
            "s": ["a", "b", "c", "d"],
        }
    )
    return ray.data.from_pandas(df).filter(expr=col("id") >= 1)


@udf(return_dtype=DataType.float64())
def negate_to_arrow(x):
    return pa.array([-value for value in x])


@udf(return_dtype=DataType.float64())
def negate_to_new_series(x):
    return pd.Series(-np.asarray(x))


@udf(return_dtype=DataType.float64())
def negate_in_sorted_order(x):
    return -x.sort_values()


@pytest.mark.parametrize(
    "expr, expected",
    [
        (col("x").abs(), [20.0, 30.0, 40.0]),
        (col("s").str.upper(), ["B", "C", "D"]),
        (col("x").abs() + col("id"), [21.0, 32.0, 43.0]),
        (negate_to_arrow(col("x")), [20.0, 30.0, 40.0]),
        (negate_to_new_series(col("x")), [20.0, 30.0, 40.0]),
        # This one keeps the labels of the block, so pandas can still align on them.
        (negate_in_sorted_order(col("x")), [20.0, 30.0, 40.0]),
    ],
    ids=["compute", "string", "nested", "arrow_udf", "new_series_udf", "sorted_udf"],
)
def test_with_column_after_filter(filtered_ds, expr, expected):
    rows = filtered_ds.with_column("y", expr).take_all()
    assert {row["id"]: row["y"] for row in rows} == dict(zip([1, 2, 3], expected))


@pytest.mark.parametrize(
    "make_expr",
    [monotonically_increasing_id, random, uuid],
    ids=["monotonically_increasing_id", "random", "uuid"],
)
def test_generated_column_after_filter(filtered_ds, make_expr):
    values = filtered_ds.with_column("y", make_expr()).to_pandas()["y"]
    assert values.notna().all()
    assert values.nunique() == 3


def test_filter_on_block_with_custom_index(ray_start_regular_shared):
    df = pd.DataFrame({"x": [-20.0, -30.0, -40.0]}, index=[1, 2, 3])
    rows = ray.data.from_pandas(df).filter(expr=col("x").abs() > 25).take_all()
    assert [row["x"] for row in rows] == [-30.0, -40.0]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
