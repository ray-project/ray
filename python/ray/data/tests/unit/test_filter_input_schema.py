import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.planner.plan_expression.expression_evaluator import eval_expr
from ray.data._internal.planner.plan_udf_map_op import _fill_missing_filter_columns
from ray.data.block import BlockAccessor
from ray.data.expressions import col


@pytest.mark.parametrize(
    "block",
    [
        pytest.param(pa.table({"k": [1, 2]}), id="arrow"),
        pytest.param(pd.DataFrame({"k": [1, 2]}, index=[4, 5]), id="pandas"),
    ],
)
def test_declared_missing_filter_columns_are_typed_nulls(block):
    result = _fill_missing_filter_columns(block, (pa.field("score", pa.int64()),))
    table = BlockAccessor.for_block(result).to_arrow()
    filtered = table.filter(pa.array(eval_expr(col("score").is_null(), result)))
    assert filtered.to_pylist() == [
        {"k": 1, "score": None},
        {"k": 2, "score": None},
    ]
    assert "score" not in BlockAccessor.for_block(block).to_arrow().column_names


def test_undeclared_filter_column_still_errors():
    block = _fill_missing_filter_columns(pa.table({"k": [1]}), ())
    with pytest.raises(KeyError, match="typo"):
        eval_expr(col("typo") > 0, block)
