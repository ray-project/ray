import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.planner.plan_expression.expression_evaluator import eval_expr
from ray.data._internal.planner.plan_udf_map_op import _fill_missing_filter_columns
from ray.data.block import BlockAccessor
from ray.data.context import DataContext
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


@pytest.mark.parametrize(
    "arrow_backed, expected_dtype",
    [
        pytest.param(True, pd.ArrowDtype(pa.int64()), id="arrow_backed"),
        pytest.param(False, np.dtype("float64"), id="numpy"),
    ],
)
def test_pandas_fill_matches_ray_conversion(
    arrow_backed, expected_dtype, restore_data_context
):
    # Filled columns get the dtype Ray's Arrow-to-pandas conversion gives the
    # same nulls, and line up by position with a non-default index.
    DataContext.get_current().enable_arrow_backed_pandas_conversion = arrow_backed
    block = pd.DataFrame({"k": [1, 2]}, index=[4, 4])
    result = _fill_missing_filter_columns(block, (pa.field("score", pa.int64()),))
    expected = pd.DataFrame(
        {"k": [1, 2], "score": pd.Series([None, None], dtype=expected_dtype).array},
        index=[4, 4],
    )
    pd.testing.assert_frame_equal(result, expected)


@pytest.mark.parametrize(
    "field_type, expected_dtype_name",
    [
        pytest.param(pa.null(), "object", id="null"),
        pytest.param(pa.dictionary(pa.int32(), pa.string()), "category", id="dict"),
    ],
)
def test_pandas_fill_avoids_unsupported_arrow_dtypes(field_type, expected_dtype_name):
    # Ray's conversion doesn't map these types to ``pd.ArrowDtype``.
    block = pd.DataFrame({"k": [1, 2]})
    result = _fill_missing_filter_columns(block, (pa.field("payload", field_type),))
    assert result["payload"].dtype.name == expected_dtype_name
    is_null = pa.array(eval_expr(col("payload").is_null(), result))
    assert is_null.to_pylist() == [True, True]


@pytest.mark.parametrize(
    "to_block",
    [
        pytest.param(lambda table: table, id="arrow"),
        pytest.param(lambda table: table.to_pandas(), id="pandas"),
    ],
)
@pytest.mark.parametrize(
    "columns, schema_names, expected",
    [
        pytest.param(
            {"k": [1], "v": [2]},
            ("k", "score", "v"),
            ["k", "score", "v"],
            id="declared_order",
        ),
        pytest.param(
            {"k": [1], "extra": [2]},
            ("k", "score"),
            ["k", "extra", "score"],
            id="undeclared_column_kept",
        ),
    ],
)
def test_filled_column_position(to_block, columns, schema_names, expected):
    block = to_block(pa.table(columns))
    result = _fill_missing_filter_columns(
        block, (pa.field("score", pa.int64()),), schema_names
    )
    assert BlockAccessor.for_block(result).to_arrow().column_names == expected


def test_undeclared_filter_column_still_errors():
    block = _fill_missing_filter_columns(pa.table({"k": [1]}), ())
    with pytest.raises(KeyError, match="typo"):
        eval_expr(col("typo") > 0, block)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-sv", __file__]))
