"""Conservative ORC statistics and predicate unit tests."""

from typing import Any, cast

import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.formats.orc.orc_batch_size_estimator import (
    _file_tail_message_type,
)
from ray.data._internal.datasource_v2.formats.orc.orc_metadata import (
    ColumnStatistics,
    _statistics,
)
from ray.data._internal.datasource_v2.formats.orc.orc_predicate import OrcPredicate
from ray.data._internal.datasource_v2.formats.orc.orc_scanner import OrcScanner
from ray.data.context import DataContext
from ray.data.expressions import col, lit


def Footer():
    return cast(Any, _file_tail_message_type()()).footer


def test_contradictory_boolean_bucket_invalidates_count():
    footer = Footer()
    raw = footer.statistics.add(number_of_values=2, has_null=False)
    raw.bucket_statistics.count.extend([0, 3])
    valid = footer.statistics.add(number_of_values=2, has_null=False)
    valid.int_statistics.minimum, valid.int_statistics.maximum = 0, 1
    stats = _statistics(footer.statistics, 2, {"flag": (0, 0), "x": (1, 4)})
    assert stats == {"x": ColumnStatistics(4, 2, 0, 1)}


@pytest.mark.parametrize(
    "values",
    [
        pytest.param([1, True], id="boolean"),
        pytest.param([1 << 64], id="out-of-range"),
        pytest.param(list(range(1025)), id="over-budget"),
    ],
)
def test_unsafe_or_over_budget_integer_sets_are_unknown(values):
    schema = pa.schema([("x", pa.int64())])
    for expr in (col("x").is_in(values), ~col("x").is_in(values)):
        bound = OrcPredicate(expr, schema, schema)
        assert not bound.eligible
        assert bound.can_match({"x": ColumnStatistics(4, 1, 1, 1)}, 2)


def test_independent_no_null_flag_and_contradictions():
    footer = Footer()
    raw = footer.statistics.add(has_null=False)
    schema = pa.schema([("x", pa.int64())])
    stats = _statistics(footer.statistics, 5, {"x": (0, 4)})
    assert stats["x"].values == 5
    assert not OrcPredicate(col("x").is_null(), schema, schema).can_match(stats, 5)
    raw.has_null = True
    assert _statistics(footer.statistics, 5, {"x": (0, 4)}) == {}
    raw.number_of_values = 5
    assert _statistics(footer.statistics, 5, {"x": (0, 4)}) == {}


@pytest.mark.parametrize(
    "kind", [pytest.param(16, id="varchar"), pytest.param(17, id="char")]
)
def test_char_varchar_null_counts(kind):
    schema = pa.schema([("x", pa.string())])
    stats = {"x": ColumnStatistics(kind, 0)}
    assert not OrcPredicate(col("x").is_not_null(), schema, schema).can_match(stats, 5)


def test_integer_limits_against_arrow():
    low, high = -(1 << 63), (1 << 63) - 1
    table = pa.table({"x": [low, -1, high, None]})
    stats = {"x": ColumnStatistics(4, 3, low, high)}
    for value in (low, 0, high):
        expressions = [
            col("x") == value,
            col("x") != value,
            col("x") < value,
            col("x") <= value,
            col("x") > value,
            col("x") >= value,
            lit(value) < col("x"),
            lit(value) >= col("x"),
        ]
        for expr in expressions + [~expr for expr in expressions]:
            actual = table.filter(expr.to_pyarrow()).num_rows
            assert not actual or OrcPredicate(
                expr, table.schema, table.schema
            ).can_match(stats, table.num_rows)


def test_statistics_pruning_configuration(restore_data_context):
    context = restore_data_context
    assert DataContext().orc_statistics_pruning == "off"
    context.orc_statistics_pruning = "off"
    with pytest.raises(ValueError, match="orc_statistics_pruning"):
        context.orc_statistics_pruning = "stripe"
    with pytest.raises(ValueError, match="orc_statistics_pruning"):
        OrcScanner(schema=pa.schema([("x", pa.int64())]), statistics_pruning="stripe")
    with pytest.raises(ValueError, match="shuffle"):
        OrcScanner(schema=pa.schema([]), shuffle=cast(Any, "invalid"))


def test_presence_counts_and_integer_bounds():
    footer = Footer()
    raw = footer.statistics.add()
    columns = {"x": (0, 4)}
    assert _statistics(footer.statistics, 5, columns) == {}
    raw.number_of_values = 0
    assert _statistics(footer.statistics, 5, columns)["x"].values == 0
    raw.has_null = True
    assert _statistics(footer.statistics, 5, columns)["x"].values == 0
    raw.number_of_values = 6
    assert _statistics(footer.statistics, 5, columns) == {}
    raw.number_of_values, raw.has_null = 5, False
    raw.int_statistics.minimum = 0
    assert _statistics(footer.statistics, 5, columns)["x"].minimum is None
    raw.int_statistics.maximum = -1
    assert _statistics(footer.statistics, 5, columns)["x"].minimum is None


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
