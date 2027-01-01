"""Calendar-year rewrites for Parquet listing."""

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
_IN_2024 = (_D >= date(2024, 1, 1)) & (_D <= date(2024, 12, 31))
_OUTSIDE = (_D < date.min) | (_D > date.max)
_GUARDED = _IN_2024 | (_OUTSIDE & _EQ)


@pytest.mark.parametrize(
    "year_first, literal_first, lo_year, hi_year",
    [
        pytest.param(_EQ, lit(2024) == _YEAR, 2024, 2024, id="eq"),
        pytest.param(_YEAR >= 2024, lit(2024) <= _YEAR, 2024, 9999, id="ge"),
        pytest.param(_YEAR > 2024, lit(2024) < _YEAR, 2025, 9999, id="gt"),
        pytest.param(_YEAR <= 2024, lit(2024) >= _YEAR, 1, 2024, id="le"),
        pytest.param(_YEAR < 2024, lit(2024) > _YEAR, 1, 2023, id="lt"),
    ],
)
def test_year_comparison_range(year_first, literal_first, lo_year, hi_year):
    in_range = (_D >= date(lo_year, 1, 1)) & (_D <= date(hi_year, 12, 31))
    for expr in (year_first, literal_first):
        expected = in_range | (_OUTSIDE & expr)
        assert rewrite_derived_predicates(expr, _SCHEMA).structurally_equals(expected)


@pytest.mark.parametrize(
    "expr, expected",
    [
        pytest.param(2024 == _YEAR, _GUARDED, id="int_first"),
        pytest.param(~_EQ, ~_GUARDED, id="not"),
        pytest.param(_EQ & _D.is_not_null(), _GUARDED & _D.is_not_null(), id="and"),
        pytest.param(_EQ | _D.is_null(), _GUARDED | _D.is_null(), id="or"),
    ],
)
def test_year_comparison_rewrite(expr, expected):
    assert rewrite_derived_predicates(expr, _SCHEMA).structurally_equals(expected)


@pytest.mark.parametrize(
    "expr",
    [
        pytest.param(_EQ, id="leap_year"),
        pytest.param(_YEAR == 2023, id="common_year"),
        pytest.param(_YEAR == 1, id="first_year"),
        pytest.param(_YEAR == 9999, id="last_year"),
        pytest.param(_YEAR >= 2024, id="ge"),
        pytest.param(_YEAR > 2024, id="gt"),
        pytest.param(_YEAR <= 2024, id="le"),
        pytest.param(_YEAR < 2024, id="lt"),
        pytest.param(_YEAR > 0, id="clipped_lower"),
        pytest.param(_YEAR < 10000, id="clipped_upper"),
        pytest.param(~_EQ, id="not"),
        pytest.param(_EQ | _D.is_null(), id="or_null"),
        pytest.param(_EQ & _D.is_not_null(), id="and_non_null"),
    ],
)
def test_year_comparison_preserves_nulls_and_extreme_dates(expr):
    # Arrow's year kernel can return 2023 or 2024 even for dates 65536 years away.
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
            23955890,
            23956255,
            -23917174,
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
        pytest.param(_YEAR == 10000, _SCHEMA, id="too_large"),
        pytest.param(_YEAR < 1, _SCHEMA, id="before_first_year"),
        pytest.param(_YEAR <= 0, _SCHEMA, id="through_zero"),
        pytest.param(_YEAR > 9999, _SCHEMA, id="after_last_year"),
        pytest.param(_YEAR >= 10000, _SCHEMA, id="from_10000"),
        pytest.param(_YEAR < 2**63, _SCHEMA, id="above_int64"),
        pytest.param(_YEAR > -(2**63) - 1, _SCHEMA, id="below_int64"),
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
        pytest.param(_D.alias("other").dt.year() == 2024, _SCHEMA, id="wrapped"),
        pytest.param(_D.dt.month() == 1, _SCHEMA, id="month"),
    ],
)
def test_unsupported_year_predicate_stays_unchanged(expr, schema):
    assert rewrite_derived_predicates(expr, schema).structurally_equals(expr)
