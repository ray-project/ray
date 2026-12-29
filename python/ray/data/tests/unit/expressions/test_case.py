"""Unit tests for CASE expressions built with ``when(...).otherwise(...)``."""

import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
    _IcebergExpressionVisitor,
)
from ray.data._internal.planner.plan_expression.expression_evaluator import eval_expr
from ray.data._internal.planner.plan_expression.expression_visitors import (
    _ColumnSubstitutionVisitor,
    _InlineExprReprVisitor,
    _StructuralFingerprintVisitor,
    get_column_references,
)
from ray.data.expressions import CaseExpr, Expr, col, lit, random, unnest, when

TO_BLOCK = [
    pytest.param(lambda table: table, id="arrow"),
    pytest.param(lambda table: table.to_pandas(), id="pandas"),
]

TABLE = pa.table(
    {
        "a": pa.array([1, None, -1, 5]),
        "flag": pa.array([True, None, False, True]),
        "i32": pa.array([1, 2, 3, 4], pa.int32()),
        "f": pa.array([0.5, 1.5, 2.5, 3.5]),
        "s": pa.array(["w", "x", None, "z"]),
        "d": pa.array(["w", "x", None, "z"]).dictionary_encode(),
        "n": pa.nulls(4),
    }
)


def _values(result):
    if isinstance(result, pd.Series):
        result = pa.Array.from_pandas(result)
    return result.to_pylist()


def test_otherwise_finishes_the_builder():
    builder = when(col("a") > 3, "big")
    case = builder.when(col("a") > 0, col("a")).otherwise(None)

    assert not isinstance(builder, Expr)
    assert len(builder.when_clauses) == 1
    assert case.structurally_equals(
        CaseExpr(((col("a") > 3, lit("big")), (col("a") > 0, col("a"))), lit(None))
    )


@pytest.mark.parametrize(
    "build,match",
    [
        pytest.param(
            lambda: when(True, 1),  # pyrefly: ignore[bad-argument-type]
            "condition",
            id="literal_condition",
        ),
        pytest.param(
            lambda: when(col("a") > 0, when(col("a") > 1, 1)),
            "otherwise",
            id="unfinished_value",
        ),
        pytest.param(
            lambda: when(col("a") > 0, 1).otherwise(when(col("a") > 1, 2)),
            "otherwise",
            id="unfinished_default",
        ),
        pytest.param(
            lambda: col("a") + when(col("a") > 0, 1),
            "otherwise",
            id="unfinished_operand",
        ),
        pytest.param(
            lambda: unnest(when(col("a") > 0, 1)),  # pyrefly: ignore[bad-argument-type]
            "otherwise",
            id="unfinished_unnest",
        ),
    ],
)
def test_builder_rejects(build, match):
    with pytest.raises(TypeError, match=match):
        build()


@pytest.mark.parametrize("to_block", TO_BLOCK)
@pytest.mark.parametrize(
    "case,expected",
    [
        pytest.param(
            when(col("a") > 3, "big").when(col("a") > 0, "small").otherwise("other"),
            ["small", "other", "other", "big"],
            id="first_true_condition_wins",
        ),
        pytest.param(
            when(col("flag"), 1).otherwise(0),
            [1, 0, 0, 1],
            id="null_condition_is_false",
        ),
        pytest.param(
            when(col("a") > 3, col("a")).otherwise(None),
            [None, None, None, 5],
            id="no_match_gives_null",
        ),
        pytest.param(
            when(col("a") > 0, col("a")).otherwise(col("f")),
            [1, 1.5, 2.5, 5],
            id="int_and_float_values",
        ),
        pytest.param(
            when(col("n"), "x").when(col("n") > 0, col("n")).otherwise(col("s")),
            ["w", "x", None, "z"],
            id="all_null_column",
        ),
        pytest.param(
            when(col("a") > 0, col("d")).otherwise("other"),
            ["w", "other", "other", "z"],
            id="dictionary_value",
        ),
    ],
)
def test_eval(to_block, case, expected):
    assert _values(eval_expr(case, to_block(TABLE))) == expected


@pytest.mark.parametrize("to_block", TO_BLOCK)
def test_eval_empty_block(to_block):
    case = when(col("a") > 0, "pos").otherwise(None)

    assert _values(eval_expr(case, to_block(TABLE.slice(0, 0)))) == []


@pytest.mark.parametrize("to_block", TO_BLOCK)
def test_eval_constant(to_block):
    # Like a literal, a CASE of constants gives a Python value.
    case = when(lit(False), 1).when(lit(True), 2).otherwise(3)

    assert eval_expr(case, to_block(TABLE)) == 2


@pytest.mark.parametrize(
    "case,expected",
    [
        pytest.param(when(col("a") > 0, "x").otherwise("y"), pa.string(), id="same"),
        pytest.param(
            when(col("a") > 0, col("a")).otherwise(col("f")),
            pa.float64(),
            id="int64_float64",
        ),
        pytest.param(
            when(col("a") > 0, col("i32")).otherwise(col("a")),
            pa.int64(),
            id="int32_int64",
        ),
        pytest.param(
            when(col("a") > 0, col("i32")).otherwise(None), pa.int32(), id="null_value"
        ),
        pytest.param(
            when(col("n"), col("n")).otherwise(col("i32")),
            pa.int32(),
            id="null_column",
        ),
        pytest.param(
            when(col("a") > 0, col("n")).otherwise(None), pa.null(), id="all_null"
        ),
        pytest.param(
            when(col("a") > 0, col("d")).otherwise(col("s")),
            pa.string(),
            id="dictionary_string",
        ),
    ],
)
def test_get_type_matches_eval(case, expected):
    assert case.get_type(TABLE.schema) == expected
    assert eval_expr(case, TABLE).type == expected


def test_values_without_common_type():
    case = when(col("a") > 0, col("a")).otherwise(col("s"))

    assert case.get_type(TABLE.schema) is None
    with pytest.raises(pa.ArrowNotImplementedError):
        eval_expr(case, TABLE)


@pytest.mark.parametrize(
    "default,expected",
    [pytest.param(0, False, id="value"), pytest.param(None, True, id="none")],
)
def test_nullable(default, expected):
    schema = pa.schema([pa.field("x", pa.int64(), nullable=False)])
    # A null condition picks the next value, so it doesn't make the result null.
    case = when(col("x") > 0, col("x")).otherwise(default)

    assert case.nullable(schema) is expected


def test_column_references_and_substitution():
    case = when(col("a") > 0, col("b")).otherwise(col("c"))

    rebound = _ColumnSubstitutionVisitor({"a": col("x")}).visit(case)

    assert get_column_references(case) == ["a", "b", "c"]
    assert rebound.structurally_equals(when(col("x") > 0, col("b")).otherwise(col("c")))


@pytest.mark.parametrize(
    "other,equal",
    [
        pytest.param(when(col("a") > 0, 1).otherwise(None), True, id="same"),
        pytest.param(when(col("a") > 0, 1).otherwise(2), False, id="default"),
        pytest.param(when(col("a") > 1, 1).otherwise(None), False, id="condition"),
        pytest.param(
            when(col("a") > 0, 1).when(col("a") > 1, 1).otherwise(None),
            False,
            id="clause_count",
        ),
    ],
)
def test_structural_equality_and_fingerprint(other, equal):
    case = when(col("a") > 0, 1).otherwise(None)
    fingerprint = _StructuralFingerprintVisitor().visit

    assert case.structurally_equals(other) is equal
    assert (fingerprint(case) == fingerprint(other)) is equal


def test_repr():
    case = when(col("a") > 0, "pos").when(col("a") < 0, "neg").otherwise(None)

    assert _InlineExprReprVisitor().visit(case) == (
        "when(col('a') > 0, 'pos').when(col('a') < 0, 'neg').otherwise(None)"
    )
    assert repr(case) == (
        "CASE\n"
        "    ├── when: GT\n"
        "    │   ├── left: COL('a')\n"
        "    │   └── right: LIT(0)\n"
        "    ├── then: LIT('pos')\n"
        "    ├── when: LT\n"
        "    │   ├── left: COL('a')\n"
        "    │   └── right: LIT(0)\n"
        "    ├── then: LIT('neg')\n"
        "    └── otherwise: LIT(None)"
    )


@pytest.mark.parametrize(
    "case,expected",
    [
        pytest.param(when(col("a") > 0, 1).otherwise(0), True, id="deterministic"),
        pytest.param(when(col("a") > 0, random()).otherwise(0), False, id="random"),
    ],
)
def test_is_idempotent(case, expected):
    assert case.is_idempotent() is expected


def test_not_pushed_down():
    case = when(col("a") > 0, col("flag")).otherwise(False)

    assert not case._is_pyarrow_convertible(schema=TABLE.schema)
    assert not case._is_null_rejecting(["a", "flag"])


@pytest.mark.parametrize(
    "convert",
    [
        pytest.param(lambda expr: expr.to_pyarrow(), id="pyarrow"),
        pytest.param(
            lambda expr: _IcebergExpressionVisitor().visit(expr), id="iceberg"
        ),
    ],
)
def test_conversion_raises(convert):
    with pytest.raises(TypeError, match="CASE expressions cannot be converted"):
        convert(when(col("a") > 0, col("flag")).otherwise(False))


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
