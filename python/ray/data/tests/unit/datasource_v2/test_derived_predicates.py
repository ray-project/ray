"""Calendar-year rewrites for Parquet listing."""

from dataclasses import replace
from datetime import date

import numpy as np
import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.formats.parquet.derived_predicates import (
    rewrite_derived_predicates,
)
from ray.data._internal.planner.plan_expression.expression_evaluator import eval_expr
from ray.data.expressions import col, lit

_D = col("d")
_YEAR = _D.dt.year()
_EQ = _YEAR == 2024
_SCHEMA = pa.schema([("d", pa.date32())])
_IN_2024 = (_D >= date(2024, 1, 1)) & (_D < date(2025, 1, 1))
_OUTSIDE = (_D < date.min) | (_D > date.max)
_GUARDED = _IN_2024 | (_OUTSIDE & _EQ)


@pytest.mark.parametrize(
    "expr, expected",
    [
        pytest.param(_EQ, _GUARDED, id="year_first"),
        pytest.param(2024 == _YEAR, _GUARDED, id="int_first"),
        pytest.param(
            lit(2024) == _YEAR,
            _IN_2024 | (_OUTSIDE & (lit(2024) == _YEAR)),
            id="literal_first",
        ),
        pytest.param(~_EQ, ~_GUARDED, id="not"),
        pytest.param(_EQ & _D.is_not_null(), _GUARDED & _D.is_not_null(), id="and"),
        pytest.param(_EQ | _D.is_null(), _GUARDED | _D.is_null(), id="or"),
    ],
)
def test_year_equality_rewrites_once(expr, expected):
    rewritten = rewrite_derived_predicates(expr, _SCHEMA)
    assert rewritten.structurally_equals(expected)
    assert rewrite_derived_predicates(rewritten, _SCHEMA).structurally_equals(rewritten)


@pytest.mark.parametrize(
    "expr",
    [
        pytest.param(_EQ, id="leap_year"),
        pytest.param(_YEAR == 2023, id="common_year"),
        pytest.param(_YEAR == 1, id="first_year"),
        pytest.param(_YEAR == 9998, id="last_year"),
        pytest.param(~_EQ, id="not"),
        pytest.param(_EQ | _D.is_null(), id="or_null"),
        pytest.param(_EQ & _D.is_not_null(), id="and_non_null"),
    ],
)
def test_year_equality_preserves_nulls_and_extreme_dates(expr):
    # Arrow's year kernel can return 2024 even for dates 65536 years away.
    dates = pa.array(
        [
            date.min,
            date(2023, 12, 31),
            date(2024, 1, 1),
            date(2024, 2, 29),
            date(2024, 12, 31),
            date(2025, 1, 1),
            date(9998, 12, 31),
            date.max,
            None,
            23956255,
            -23916809,
            2932897,
            -719163,
        ],
        pa.date32(),
    )
    table = pa.table({"d": dates})
    rewritten = rewrite_derived_predicates(expr, table.schema)
    assert not rewritten.structurally_equals(expr)
    assert eval_expr(expr=rewritten, block=table).equals(
        eval_expr(expr=expr, block=table)
    )


@pytest.mark.parametrize(
    "expr, schema",
    [
        pytest.param(_YEAR == 0, _SCHEMA, id="zero"),
        pytest.param(_YEAR == -1, _SCHEMA, id="negative"),
        pytest.param(_YEAR == 9999, _SCHEMA, id="no_next_year"),
        pytest.param(_YEAR == 10000, _SCHEMA, id="too_large"),
        pytest.param(_YEAR == lit(True), _SCHEMA, id="true"),
        pytest.param(_YEAR == lit(False), _SCHEMA, id="false"),
        pytest.param(_YEAR == 2024.0, _SCHEMA, id="float"),
        pytest.param(_YEAR == lit(None), _SCHEMA, id="none"),
        pytest.param(_YEAR == np.int64(2024), _SCHEMA, id="numpy"),
        pytest.param(_EQ, pa.schema([("d", pa.date64())]), id="date64"),
        pytest.param(_EQ, pa.schema([("d", pa.timestamp("us"))]), id="timestamp"),
        pytest.param(_EQ, pa.schema([("d", pa.timestamp("us", tz="UTC"))]), id="zoned"),
        pytest.param(_EQ, pa.schema([]), id="missing"),
        pytest.param(_EQ, pa.schema([("d", pa.date32())] * 2), id="duplicate"),
        pytest.param(
            _EQ,
            pa.schema([("d", pa.dictionary(pa.int32(), pa.date32()))]),
            id="dictionary",
        ),
        pytest.param(_YEAR != 2024, _SCHEMA, id="ne"),
        pytest.param(_YEAR < 2024, _SCHEMA, id="lt"),
        pytest.param(_YEAR <= 2024, _SCHEMA, id="le"),
        pytest.param(_YEAR > 2024, _SCHEMA, id="gt"),
        pytest.param(_YEAR >= 2024, _SCHEMA, id="ge"),
        pytest.param(_D.alias("other").dt.year() == 2024, _SCHEMA, id="wrapped"),
        pytest.param(_D.dt.month() == 1, _SCHEMA, id="month"),
        pytest.param(replace(_YEAR, args=[_D, _D]) == 2024, _SCHEMA, id="two_args"),
        pytest.param(replace(_YEAR, pc_positional=(1,)) == 2024, _SCHEMA, id="option"),
        pytest.param(
            replace(_YEAR, pc_kwargs={"x": 1}) == 2024, _SCHEMA, id="pc_kwargs"
        ),
        pytest.param(replace(_YEAR, kwargs={"x": _D}) == 2024, _SCHEMA, id="kwargs"),
        pytest.param(
            replace(_YEAR, pc_positional_operands=True) == 2024, _SCHEMA, id="operands"
        ),
    ],
)
def test_unsupported_year_predicate_stays_unchanged(expr, schema):
    assert rewrite_derived_predicates(expr, schema).structurally_equals(expr)
