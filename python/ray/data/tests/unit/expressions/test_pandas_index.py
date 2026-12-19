"""Expressions on pandas blocks whose index is not a default RangeIndex."""

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pytest

from ray.data._internal.execution.interfaces.task_context import TaskContext
from ray.data._internal.pandas_block import PandasBlockAccessor
from ray.data._internal.planner.plan_expression.expression_evaluator import (
    eval_projection,
)
from ray.data.datatype import DataType
from ray.data.expressions import (
    col,
    monotonically_increasing_id,
    random,
    star,
    udf,
    uuid,
)


@udf(return_dtype=DataType.from_arrow(pa.string()))
def arrow_upper(names):
    return pc.utf8_upper(pa.array(names))


@udf(return_dtype=DataType.from_arrow(pa.string()))
def reversed_upper(names):
    return names.str.upper()[::-1]


def _block(index):
    return pd.DataFrame(
        {"name": ["carol", "alice", "bo"], "x": [10, 20, 30]}, index=index
    )


# Reordered, offset and duplicated labels.
INDEXES = [[2, 0, 1], [7, 8, 9], [0, 1, 0]]


@pytest.mark.parametrize("index", INDEXES)
@pytest.mark.parametrize(
    "expr, expected",
    [
        (col("name").str.upper(), ["CAROL", "ALICE", "BO"]),
        (col("x") + col("name").str.len(), [15, 25, 32]),
        (arrow_upper(col("name")), ["CAROL", "ALICE", "BO"]),
    ],
)
def test_projection_keeps_row_order(index, expr, expected):
    result = eval_projection([star(), expr.alias("out")], _block(index))

    assert result["out"].tolist() == expected
    assert result["name"].tolist() == ["carol", "alice", "bo"]


@udf(return_dtype=DataType.from_arrow(pa.string()))
def build_series(names):
    return pd.Series([name.upper() for name in names])


@udf(return_dtype=DataType.from_arrow(pa.string()))
def look_up_by_label(names):
    table = pd.Series(names.str.upper().to_numpy(), index=names.index)
    return table.loc[names.index]


@pytest.fixture
def task_context():
    TaskContext.set_current(TaskContext(task_idx=0, op_name="test"))
    yield
    TaskContext.reset_current()


@pytest.mark.parametrize("index", INDEXES)
@pytest.mark.parametrize("make_expr", [uuid, random, monotonically_increasing_id])
def test_projection_generated_values_are_distinct(task_context, index, make_expr):
    result = eval_projection([star(), make_expr().alias("out")], _block(index))

    assert result["out"].notna().all()
    assert result["out"].nunique() == 3


def test_projection_udf_reordering_rows_still_aligns_by_label():
    result = eval_projection(
        [star(), reversed_upper(col("name")).alias("out")], _block([7, 8, 9])
    )

    assert result["out"].tolist() == ["CAROL", "ALICE", "BO"]


@pytest.mark.parametrize("index", INDEXES)
def test_projection_udf_building_new_series_keeps_row_order(index):
    result = eval_projection([build_series(col("name")).alias("upper")], _block(index))

    assert result["upper"].tolist() == ["CAROL", "ALICE", "BO"]


@pytest.mark.parametrize("index", [[2, 0, 1], [7, 8, 9]])
def test_projection_udf_still_sees_the_block_index(index):
    result = eval_projection(
        [look_up_by_label(col("name")).alias("upper")], _block(index)
    )

    assert result["upper"].tolist() == ["CAROL", "ALICE", "BO"]


@pytest.mark.parametrize("index", INDEXES)
def test_filter_keeps_matching_rows(index):
    accessor = PandasBlockAccessor(_block(index))

    result = accessor.filter(col("name").str.starts_with("a"))

    assert result["name"].tolist() == ["alice"]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
