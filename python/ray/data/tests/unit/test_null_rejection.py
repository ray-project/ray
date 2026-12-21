import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.planner.plan_expression.expression_evaluator import eval_expr
from ray.data.datatype import DataType
from ray.data.expressions import UDFExpr, col, lit, random


def accepts_nulls(value):
    raise AssertionError("Null rejection analysis must not call UDFs")


@pytest.mark.parametrize(
    "predicate,expected",
    [
        pytest.param(col("r") > 0, True, id="greater"),
        pytest.param(0 < col("r"), True, id="flipped"),
        pytest.param(col("r") == 0, True, id="equal"),
        pytest.param(col("r") == lit(None), True, id="null_column_vs_none"),
        pytest.param(lit(None) == lit(None), False, id="none_vs_none"),
        pytest.param(col("r") <= 0, True, id="less_equal"),
        pytest.param(col("r") >= col("l"), True, id="cross_side"),
        pytest.param(col("r").is_not_null(), True, id="is_not_null"),
        pytest.param((col("r") > 0).alias("p"), True, id="alias"),
        pytest.param((col("r") > 0) & (col("l") > 0), True, id="and"),
        pytest.param((col("r") > 0) | (col("r") < -1), True, id="or_rejects"),
        pytest.param(
            ((col("r") > 0) & (col("l") > 0)) | ((col("r") < -1) & (col("l") < 0)),
            True,
            id="nested_or",
        ),
        pytest.param((col("r") > 0) | (col("l") > 0), False, id="or_accepts"),
        pytest.param(col("l") > 0, False, id="unaffected_column"),
        pytest.param(col("r").is_null(), False, id="is_null"),
        pytest.param(col("r") != 0, False, id="not_equal_backend_difference"),
        pytest.param(~(col("r") > 0), False, id="not_comparison"),
        pytest.param(~col("r").is_null(), False, id="not_is_null"),
        pytest.param(col("r").is_in([None]), False, id="in_accepts_null"),
        pytest.param(col("r").not_in([1]), False, id="not_in_accepts_null"),
        pytest.param((col("r") + 1) > 0, False, id="arithmetic_unknown"),
        pytest.param(
            UDFExpr(
                fn=accepts_nulls,
                args=[col("r")],
                kwargs={},
                data_type=DataType.from_arrow(pa.bool_()),
            ),
            False,
            id="udf_unknown",
        ),
        pytest.param(
            col("r").is_not_null() == lit(False), False, id="false_is_not_null"
        ),
        pytest.param(
            (col("r") > 0) == lit(False), False, id="nested_backend_difference"
        ),
        pytest.param((col("r") > 0).is_not_null(), False, id="comparison_not_null"),
        pytest.param(random() > 0, False, id="random_unknown"),
        pytest.param(lit(False), True, id="constant_false"),
        pytest.param(lit(True), False, id="constant_true"),
    ],
)
def test_null_rejection(predicate, expected):
    assert predicate._is_null_rejecting({"r"}) is expected


def test_null_rejection_depends_on_the_requested_columns():
    predicate = (col("r") > 0) | (col("l") > 0)
    assert not predicate._is_null_rejecting({"r"})
    assert predicate._is_null_rejecting({"r", "l"})
    assert not predicate._is_null_rejecting(set())


def test_none_literal_equality_can_keep_null_rows_in_pandas():
    block = pd.DataFrame({"r": [None, None]}, dtype="float64")
    predicate = (lit(None) == lit(None)) | (col("r") > 0)

    assert block[eval_expr(predicate, block)].equals(block)
    assert not predicate._is_null_rejecting({"r"})


@pytest.mark.parametrize(
    "predicate",
    [
        pytest.param(col("flag") & (col("l") > 0), id="null_and_unknown"),
        pytest.param(col("flag") & col("other"), id="both_null_and"),
        pytest.param(col("flag") | col("other"), id="both_null_or"),
        pytest.param(col("label") == "yes", id="string_equality"),
    ],
)
def test_null_boolean_and_string_columns(predicate):
    block = pa.table(
        {
            "flag": pa.nulls(2, type=pa.bool_()),
            "other": pa.nulls(2, type=pa.bool_()),
            "label": pa.nulls(2, type=pa.string()),
            "l": [-1, 1],
        }
    )
    # Keep Python None values in object columns even when pandas infers strings.
    objects = pd.DataFrame(block.to_pydict(), dtype=object)
    nullable = objects.astype(
        {"flag": "boolean", "other": "boolean", "label": "string"}
    )

    assert predicate._is_null_rejecting({"flag", "other", "label"})
    assert block.filter(eval_expr(predicate, block)).to_pylist() == []
    assert objects[eval_expr(predicate, objects)].empty
    assert nullable[eval_expr(predicate, nullable)].empty


@pytest.mark.parametrize(
    "predicate,expected_rejection",
    [
        pytest.param(col("r") > 0, True, id="greater"),
        pytest.param(col("r") == lit(None), True, id="eq_none"),
        pytest.param(col("r") == col("l"), True, id="eq_column"),
        pytest.param(col("r").is_not_null(), True, id="is_not_null"),
        pytest.param((col("r") > 0) & (col("l") > 0), True, id="and"),
        pytest.param(col("r") != 0, False, id="not_equal"),
        pytest.param((col("r") > 0) == lit(False), False, id="compare_to_false"),
        pytest.param((col("r") > 0).is_not_null(), False, id="comparison_not_null"),
    ],
)
def test_null_rejection_across_backends(predicate, expected_rejection):
    block = pa.table(
        {"r": pa.array([None, None, None], type=pa.int64()), "l": [-1, 0, 1]}
    )
    floats = block.to_pandas()
    nullable = floats.astype({"r": "Float64"})
    objects = floats.assign(r=pd.Series([None] * 3, dtype=object))

    # Arrow and nullable pandas comparisons propagate null. With NumPy-backed
    # floats, NaN > 0 is False, so comparing that result to False keeps the row.
    # Object columns compare a missing value as unequal, as NumPy floats do:
    # only Python scalars evaluate None == None as True.
    assert block.filter(eval_expr(predicate, block)).to_pylist() == []
    assert nullable[eval_expr(predicate, nullable)].empty
    assert floats[eval_expr(predicate, floats)].empty == expected_rejection
    assert objects[eval_expr(predicate, objects)].empty == expected_rejection
    assert predicate._is_null_rejecting({"r"}) is expected_rejection


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-sv", __file__]))
