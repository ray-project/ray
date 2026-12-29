"""Unit tests for translating SQL into Ray Data expressions and operations."""

import datetime
import math
import sys

import pyarrow as pa
import pytest
import sqlglot

import ray
from ray.data._internal.planner.plan_expression.expression_evaluator import eval_expr
from ray.data._internal.sql.expressions import to_expr
from ray.data._internal.sql.translate import translate
from ray.data.expressions import col

TABLE = pa.table(
    {
        "a": [7, -7, None],
        "b": [2, 2, 2],
        "x": [1.5, -2.5, None],
        "s": ["Alice", " bob ", None],
        "t": pa.array(
            [
                datetime.datetime(2024, 3, 9, 14, 5, 6),
                datetime.datetime(2023, 12, 31),
                None,
            ],
            pa.timestamp("us"),
        ),
    }
)


def _evaluate(sql: str) -> list:
    node = sqlglot.parse_one(f"SELECT {sql} FROM t", read="duckdb").expressions[0]
    expr = to_expr(
        node, lambda n: col(n.name) if isinstance(n, sqlglot.exp.Column) else None
    )
    return eval_expr(expr, TABLE).to_pylist()


@pytest.mark.parametrize(
    "sql, expected",
    [
        pytest.param("a + b", [9, -5, None], id="add"),
        pytest.param("a - b", [5, -9, None], id="subtract"),
        pytest.param("a * b", [14, -14, None], id="multiply"),
        pytest.param("a * 1e3", [7000.0, -7000.0, None], id="float_literal"),
        # Like DuckDB, `/` divides integers as floats.
        pytest.param("a / b", [3.5, -3.5, None], id="divide"),
        # Unlike DuckDB, `//` and `%` round toward negative infinity.
        pytest.param("a // b", [3, -4, None], id="floor_divide"),
        pytest.param("a % b", [1, 1, None], id="modulo"),
        pytest.param("a ^ 2", [49, 49, None], id="power"),
        pytest.param("-a", [-7, 7, None], id="negate"),
        pytest.param("abs(a)", [7, 7, None], id="abs"),
        pytest.param("ceil(x)", [2.0, -2.0, None], id="ceil"),
        pytest.param("floor(x)", [1.0, -3.0, None], id="floor"),
        pytest.param("exp(b - b)", [1.0, 1.0, 1.0], id="exp"),
        pytest.param("ln(b / b)", [0.0, 0.0, 0.0], id="ln"),
        pytest.param("a = 7", [True, False, None], id="equal"),
        pytest.param("a <> 7", [False, True, None], id="not_equal"),
        pytest.param("a < 0", [False, True, None], id="less"),
        pytest.param("a <= -7", [False, True, None], id="less_equal"),
        pytest.param("a > 0", [True, False, None], id="greater"),
        pytest.param("a >= 7", [True, False, None], id="greater_equal"),
        pytest.param("a > 0 AND x > 0", [True, False, None], id="and"),
        pytest.param("a > 0 OR x IS NULL", [True, False, True], id="or"),
        pytest.param("NOT a > 0", [False, True, None], id="not"),
        pytest.param("a IS NULL", [False, False, True], id="is_null"),
        pytest.param("a IS NOT NULL", [True, True, False], id="is_not_null"),
        pytest.param("a IN (7, 8)", [True, False, None], id="in"),
        # SQL's NOT IN is null, not true, for a null input.
        pytest.param("a NOT IN (7, 8)", [False, True, None], id="not_in"),
        pytest.param("a BETWEEN -7 AND 0", [False, True, None], id="between"),
        pytest.param("a NOT BETWEEN -7 AND 0", [True, False, None], id="not_between"),
        pytest.param("s LIKE 'A%'", [True, False, None], id="like"),
        pytest.param("s NOT LIKE 'A%'", [False, True, None], id="not_like"),
        pytest.param("s ILIKE '%BOB%'", [False, True, None], id="ilike"),
        pytest.param("'<' || s || '>'", ["<Alice>", "< bob >", None], id="concat"),
        pytest.param("a || 'x'", ["7x", "-7x", None], id="concat_number"),
        pytest.param("upper(s)", ["ALICE", " BOB ", None], id="upper"),
        pytest.param("lower(s)", ["alice", " bob ", None], id="lower"),
        pytest.param("length(s)", [5, 5, None], id="length"),
        pytest.param("trim(s)", ["Alice", "bob", None], id="trim"),
        pytest.param("ltrim(s)", ["Alice", "bob ", None], id="ltrim"),
        pytest.param("rtrim(s)", ["Alice", " bob", None], id="rtrim"),
        pytest.param("trim(BOTH 'A' FROM s)", ["lice", " bob ", None], id="trim_chars"),
        pytest.param("substring(s, 2, 3)", ["lic", "bob", None], id="substring"),
        pytest.param("substring(s, 3)", ["ice", "ob ", None], id="substring_rest"),
        pytest.param("replace(s, 'b', 'B')", ["Alice", " BoB ", None], id="replace"),
        pytest.param("CAST(a AS DOUBLE)", [7.0, -7.0, None], id="cast_double"),
        pytest.param("CAST('7' AS BIGINT) + a", [14, 0, None], id="cast_constant"),
        pytest.param("CAST(a AS VARCHAR)", ["7", "-7", None], id="cast_varchar"),
        pytest.param(
            "CAST(t AS DATE)",
            [datetime.date(2024, 3, 9), datetime.date(2023, 12, 31), None],
            id="cast_date",
        ),
        pytest.param("year(t)", [2024, 2023, None], id="year"),
        pytest.param("month(t)", [3, 12, None], id="month"),
        pytest.param("day(t)", [9, 31, None], id="day"),
        pytest.param("hour(t)", [14, 0, None], id="hour"),
        pytest.param("minute(t)", [5, 0, None], id="minute"),
        pytest.param("second(t)", [6, 0, None], id="second"),
        pytest.param("EXTRACT(year FROM t)", [2024, 2023, None], id="extract"),
        pytest.param(
            "t >= TIMESTAMP '2024-01-01'", [True, False, None], id="timestamp_literal"
        ),
    ],
)
def test_expression(sql, expected):
    assert _evaluate(sql) == expected


def test_ln_of_two():
    assert all(math.isclose(v, math.log(2)) for v in _evaluate("ln(b)"))


def test_cast_constant_that_cant_be_cast():
    with pytest.raises(ValueError, match="Can't cast 'x'"):
        _evaluate("CAST('x' AS BIGINT) + a")


def test_cast_float_with_fraction_to_int_raises():
    # DuckDB rounds 1.5 to 2; Ray Data's cast refuses to drop the fraction.
    with pytest.raises(pa.ArrowInvalid):
        _evaluate("CAST(x AS BIGINT)")


@pytest.mark.parametrize(
    "sql",
    [
        pytest.param("coalesce(a, 1)", id="coalesce"),
        pytest.param("CASE WHEN a > 0 THEN 1 END", id="case"),
        pytest.param("round(x)", id="round"),
        pytest.param("upper('x')", id="function_of_constant"),
        pytest.param("2 ^ a", id="power_of_constant"),
        pytest.param("concat(s, s)", id="concat_function"),
        pytest.param("a BETWEEN SYMMETRIC 1 AND 2", id="between_symmetric"),
        pytest.param("CAST(a AS DECIMAL(10, 2))", id="cast_decimal"),
        pytest.param("TRY_CAST(a AS INT)", id="try_cast"),
        pytest.param("s LIKE 'a!%' ESCAPE '!'", id="like_escape"),
        pytest.param("s LIKE s", id="like_column_pattern"),
        pytest.param("a IN (1, NULL)", id="in_null"),
        pytest.param("a IN (SELECT b FROM u)", id="in_subquery"),
        pytest.param("substring(s, 0, 2)", id="substring_zero"),
        pytest.param("EXTRACT(week FROM t)", id="extract_week"),
        pytest.param("a IS TRUE", id="is_true"),
        pytest.param("a IS NOT DISTINCT FROM b", id="null_safe_equal"),
        pytest.param("count(*)", id="aggregate"),
        pytest.param("row_number() OVER ()", id="window"),
    ],
)
def test_unsupported_expression(sql):
    with pytest.raises(NotImplementedError, match="Ray Data SQL doesn't support"):
        _evaluate(sql)


@pytest.mark.parametrize(
    "query, error, match",
    [
        pytest.param("SELECT a FROM", ValueError, "Couldn't parse", id="parse_error"),
        pytest.param("", ValueError, "one SQL statement, got 0", id="empty"),
        pytest.param(
            "SELECT a FROM t; SELECT a FROM t",
            ValueError,
            "one SQL statement, got 2",
            id="two_statements",
        ),
        pytest.param(
            "INSERT INTO t VALUES (1)",
            NotImplementedError,
            "only SELECT",
            id="insert",
        ),
        pytest.param("SELECT 1", NotImplementedError, "without FROM", id="no_from"),
        pytest.param(
            "SELECT a FROM t INTERSECT SELECT a FROM t",
            NotImplementedError,
            "only SELECT and UNION",
            id="intersect",
        ),
        pytest.param(
            "WITH RECURSIVE r AS (SELECT a FROM t) SELECT a FROM r",
            NotImplementedError,
            "doesn't support",
            id="recursive_with",
        ),
        pytest.param(
            "SELECT a FROM t UNION BY NAME SELECT a FROM t",
            NotImplementedError,
            "doesn't support",
            id="union_by_name",
        ),
        pytest.param(
            "WITH c(x) AS (SELECT a FROM t) SELECT x FROM c",
            NotImplementedError,
            "doesn't support",
            id="with_column_names",
        ),
        pytest.param(
            "SELECT a FROM t WINDOW w AS (ORDER BY a)",
            NotImplementedError,
            "WINDOW",
            id="window",
        ),
        pytest.param(
            "SELECT a FROM t QUALIFY a > 1",
            NotImplementedError,
            "QUALIFY",
            id="qualify",
        ),
        pytest.param(
            "SELECT a FROM t LIMIT 1 OFFSET 1",
            NotImplementedError,
            "OFFSET",
            id="offset",
        ),
        pytest.param(
            "SELECT a FROM db.t", NotImplementedError, "doesn't support", id="schema"
        ),
        pytest.param(
            "SELECT a FROM missing", ValueError, "isn't in `tables`", id="no_table"
        ),
    ],
)
def test_invalid_query(query, error, match):
    with pytest.raises(error, match=match):
        translate(query, {})


def test_table_must_be_a_dataset():
    with pytest.raises(TypeError, match="must be a Dataset"):
        translate("SELECT a FROM t", {"t": TABLE})


def test_sql_without_sqlglot(monkeypatch):
    monkeypatch.setitem(sys.modules, "sqlglot", None)
    with pytest.raises(ImportError, match="pip install sqlglot"):
        ray.data.sql("SELECT a FROM t", {})


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
