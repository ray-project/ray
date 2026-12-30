"""Skipping Delta data files with the statistics in the transaction log.

Each ``add`` action can carry its file's row count and, per column, the
minimum, maximum and number of nulls (``num_records``, ``min.<col>``,
``max.<col>`` and ``null_count.<col>`` in ``DeltaTable.get_add_actions(
flatten=True)``). They become ``ColumnStatistics``, one unit per file, and a
file in which ``count_matching_rows`` finds no matching row is left out of the
listing, before its footer is read. The evaluator is shared with Parquet's row
groups, so both skip on the same predicates.

Skipping is conservative: a file is kept unless its statistics prove it holds
no matching row.

Not every statistic is a true bound. Writers truncate long strings, which can
leave ``max`` below the real maximum (a truncated ``min`` is still a lower
bound). Delta stores timestamps in milliseconds, so timestamp bounds are
widened by 1 ms. ``deltalake`` writes decimal statistics through float64, so a
decimal with more than 15 digits is rounded, and one beyond the int64 range is
clamped to it. Only the bounds that are exact for their type, or made so, are used.
"""

from typing import Optional

import pyarrow as pa
import pyarrow.compute as pc

from ray.data._internal.datasource_v2.common.column_statistics import (
    ColumnStatistics,
    count_matching_rows,
)
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data.expressions import Expr

MIN_STAT_PREFIX = "min."
MAX_STAT_PREFIX = "max."
NULL_COUNT_STAT_PREFIX = "null_count."
# Each file's row count; ``delta_file_indexer`` reads the same column.
NUM_RECORDS_STAT = "num_records"

# The most decimal digits whose statistics survive ``deltalake``'s float64
# round trip exactly.
_MAX_EXACT_DECIMAL_DIGITS = 15

# One millisecond in each sub-second timestamp unit: the most a logged
# timestamp bound can be off by.
_ONE_MILLISECOND = {"ms": 1, "us": 1_000, "ns": 1_000_000}

# A keep-mask over the add actions; ``None`` keeps every file.
Mask = Optional[pa.Array]


def statistics_keep_mask(add_actions: pa.Table, predicate: Expr) -> Mask:
    """Which files may hold a row matching ``predicate``.

    Args:
        add_actions: ``DeltaTable.get_add_actions(flatten=True)``, as a
            PyArrow table.
        predicate: The read's predicate over data columns.

    Returns:
        A boolean mask, ``True`` for each file to keep, or ``None`` if the
        statistics rule out no file.
    """
    columns = {}
    for column in get_column_references(predicate):
        statistics = _column_statistics(add_actions, column)
        if statistics is not None:
            columns[column] = statistics
    counts = count_matching_rows(
        predicate=predicate,
        columns=columns,
        num_rows=_statistic(add_actions, NUM_RECORDS_STAT, pa.int64()),
    )
    # pyrefly: ignore[missing-attribute]  # pc functions are runtime-generated.
    keep = pc.not_equal(counts, 0).fill_null(True)
    return keep if keep.false_count else None


def _column_statistics(
    add_actions: pa.Table, column: str
) -> Optional[ColumnStatistics]:
    """``column``'s statistics per file, or ``None`` if the log has no bounds
    for it."""
    schema = add_actions.schema
    types = [
        schema.field(f"{prefix}{column}").type
        for prefix in (MIN_STAT_PREFIX, MAX_STAT_PREFIX)
        if schema.get_field_index(f"{prefix}{column}") >= 0
    ]
    if not types:
        return None
    lows, highs = (
        _statistic(add_actions, f"{prefix}{column}", types[0])
        for prefix in (MIN_STAT_PREFIX, MAX_STAT_PREFIX)
    )
    return ColumnStatistics(
        lows=_true_bounds(lows, MIN_STAT_PREFIX),
        highs=_true_bounds(highs, MAX_STAT_PREFIX),
        null_counts=_statistic(
            add_actions, f"{NULL_COUNT_STAT_PREFIX}{column}", pa.int64()
        ),
    )


def _statistic(add_actions: pa.Table, name: str, value_type: pa.DataType) -> pa.Array:
    """The statistic ``name`` per file, all null if the log doesn't have it."""
    index = add_actions.schema.get_field_index(name)
    if index < 0:
        return pa.nulls(add_actions.num_rows, value_type)
    return add_actions.column(index).combine_chunks()


def _true_bounds(values: pa.Array, prefix: str) -> pa.Array:
    """The ``min``/``max`` statistics ``values``, made true bounds, or all null
    if they can't be trusted for the column's type."""
    value_type = values.type
    unknown = pa.nulls(len(values), value_type)
    if (
        pa.types.is_integer(value_type)
        or pa.types.is_date(value_type)
        or pa.types.is_boolean(value_type)
        or pa.types.is_floating(value_type)
    ):
        return values
    if pa.types.is_decimal(value_type):
        # float64 holds every decimal of up to 15 digits exactly.
        return values if value_type.precision <= _MAX_EXACT_DECIMAL_DIGITS else unknown
    if pa.types.is_timestamp(value_type):
        return _widened_timestamps(values, prefix)
    if prefix == MIN_STAT_PREFIX and (
        pa.types.is_string(value_type) or pa.types.is_large_string(value_type)
    ):
        # A truncated string is a prefix of the real minimum, so still a
        # lower bound. A truncated maximum isn't an upper bound.
        return values
    return unknown


def _widened_timestamps(values: pa.Array, prefix: str) -> pa.Array:
    """Timestamp bounds widened by 1 ms, which makes them true bounds.

    Delta writes timestamp statistics in milliseconds. Spark and Databricks
    cut off the rest, so a row at ``12:00:00.000500`` can be logged with a
    maximum of ``12:00:00.000``. A maximum 1 ms later is always at or above
    the real one; the minimum gets the same margin, in case a writer rounds
    instead. The V1 reader (``DeltaTable.to_pyarrow_dataset``) also adds 1 ms
    to the maximum.
    """
    unit = values.type.unit
    if unit not in _ONE_MILLISECOND:
        return pa.nulls(len(values), values.type)
    margin = pa.scalar(_ONE_MILLISECOND[unit], pa.duration(unit))
    widen = pc.subtract_checked if prefix == MIN_STAT_PREFIX else pc.add_checked
    try:
        return widen(values, margin)
    except pa.ArrowInvalid:
        # A bound within 1 ms of the end of the timestamp range.
        return pa.nulls(len(values), values.type)
