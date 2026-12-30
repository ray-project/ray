"""Tests for ``count_matching_rows`` on statistics Parquet footers don't have.

Each case is one unit of 1,000 rows and one column ``x``. Footers give both bounds
or neither, and no NaN counts, so ``test_footer_reader.py`` can't reach these.
"""

import sys

import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.common.column_statistics import (
    ColumnStatistics,
    count_matching_rows,
)
from ray.data.expressions import col

x = col("x")


def _count(predicate, low, high, nulls, nans=None, type=pa.int64()):
    """How many of the unit's 1,000 rows match, ``None`` if unknown."""
    statistics = ColumnStatistics(
        lows=pa.array([low], type),
        highs=pa.array([high], type),
        null_counts=pa.array([nulls], pa.int64()),
        nan_counts=pa.array([nans], pa.int64()),
    )
    (count,) = count_matching_rows(
        predicate=predicate, columns={"x": statistics}, num_rows=pa.array([1000])
    ).to_pylist()
    return count


@pytest.mark.parametrize(
    "predicate, low, high, count",
    [
        (x < 5, 7, None, 0),
        (x > 5, 7, None, 1000),
        (x == 5, 7, None, 0),
        (x != 5, 7, None, 1000),
        (x.is_in([3, 5]), 7, None, 0),
        (x > 5, None, 3, 0),
        (x < 5, None, 3, 1000),
        (x.not_in([4, 5]), None, 3, 1000),
        # The missing bound is the one that matters.
        (x > 5, 3, None, None),
        (x == 5, 3, None, None),
        (x.is_in([3, 5]), 4, None, None),
    ],
)
def test_one_bound_can_decide_a_comparison(predicate, low, high, count):
    assert _count(predicate, low=low, high=high, nulls=0) == count


@pytest.mark.parametrize(
    "predicate, count",
    [
        # x is from 1 to 10, so no value matches, and no null does.
        (x > 100, 0),
        (~(x < 100), 0),
        # One of the two matches, and any number of rows may be null.
        (x < 100, None),
        (x.is_null(), None),
    ],
)
def test_an_unknown_null_count_leaves_the_rest_decided(predicate, count):
    assert _count(predicate, low=1, high=10, nulls=None) == count


@pytest.mark.parametrize(
    "predicate, low, high, nans, count",
    [
        (x > 0.5, 1.0, 2.0, 0, 1000),
        (x > 0.5, 1.0, 2.0, 3, None),
        (x > 0.5, 1.0, 2.0, None, None),
        # No NaN passes, so the bounds alone rule every row out.
        (x < 0.5, 1.0, 2.0, 3, 0),
        # Every NaN passes.
        (x != 0.5, 1.0, 2.0, 3, 1000),
        (x.is_in([1.0]), 1.0, 1.0, 0, 1000),
        # The rows may hold -0.0, which ``is_in`` tells from 0.0 and ``==`` doesn't.
        (x.is_in([0.0]), 0.0, 0.0, 0, None),
        (x == 0.0, 0.0, 0.0, 0, 1000),
    ],
)
def test_nan_counts_decide_a_float_column(predicate, low, high, nans, count):
    """Min and max skip NaN, so they prove a float unit only with its NaN count."""
    result = _count(predicate, low, high, nulls=0, nans=nans, type=pa.float64())
    assert result == count


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
