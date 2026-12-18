"""Skipping Delta data files with the statistics in the transaction log.

Each ``add`` action can carry its file's row count and, per column, the
minimum, maximum and number of nulls (``num_records``, ``min.<col>``,
``max.<col>`` and ``null_count.<col>`` in ``DeltaTable.get_add_actions(
flatten=True)``). They become ``ColumnStatistics``, one unit per file, and a
file in which ``count_matching_rows`` finds no matching row is left out of the
listing, before its footer is read. The evaluator is shared with Parquet's row
groups, so both skip on the same predicates.

Skipping is conservative: a file is kept unless its statistics prove it holds
no matching row. A file without a row count is kept.

Not every statistic is a true bound. Writers truncate long strings, which can
leave ``max`` below the real maximum (a truncated ``min`` is still a lower
bound). Delta stores timestamps in milliseconds, so timestamp bounds are
widened by 1 ms. Floating-point bounds may be NaN when the file holds NaN.
``deltalake`` writes decimal statistics through float64, so a decimal with
more than 15 digits is rounded, and one beyond the int64 range is clamped to
it. Only the bounds that are exact for their type, or made so, are used.
"""

from typing import Any, List, Optional, Sequence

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
Mask = Optional[pa.ChunkedArray]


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
    index = add_actions.schema.get_field_index(NUM_RECORDS_STAT)
    if add_actions.num_rows == 0 or index < 0:
        return None
    num_records = add_actions.column(index).to_pylist()
    counted = [i for i, rows in enumerate(num_records) if rows is not None]
    columns = {}
    for column in get_column_references(predicate):
        statistics = _column_statistics(
            add_actions=add_actions, column=column, files=counted
        )
        if statistics is not None:
            columns[column] = statistics
    counts = count_matching_rows(
        predicate=predicate,
        columns=columns,
        num_rows=[num_records[i] for i in counted],
    )
    keep = [True] * add_actions.num_rows
    for i, count in zip(counted, counts):
        keep[i] = count != 0
    return None if all(keep) else pa.chunked_array([keep], pa.bool_())


def _column_statistics(
    add_actions: pa.Table, column: str, files: Sequence[int]
) -> Optional[ColumnStatistics]:
    """``column``'s statistics in ``files``, or ``None`` if the log has no
    bounds for it."""
    schema = add_actions.schema
    bounds = [
        schema.field(f"{prefix}{column}")
        for prefix in (MIN_STAT_PREFIX, MAX_STAT_PREFIX)
        if schema.get_field_index(f"{prefix}{column}") >= 0
    ]
    if not bounds:
        return None

    def in_files(values: Mask) -> List[Any]:
        if values is None:
            return [None] * len(files)
        return values.take(files).to_pylist()

    null_counts = schema.get_field_index(f"{NULL_COUNT_STAT_PREFIX}{column}")
    return ColumnStatistics(
        arrow_type=bounds[0].type,
        lows=in_files(_bound(add_actions, MIN_STAT_PREFIX, column)),
        highs=in_files(_bound(add_actions, MAX_STAT_PREFIX, column)),
        null_counts=in_files(
            add_actions.column(null_counts) if null_counts >= 0 else None
        ),
    )


def _bound(add_actions: pa.Table, prefix: str, column: str) -> Mask:
    """The ``min``/``max`` statistic of ``column``, when it is a true bound.

    ``None`` when the log has no such statistic or its values can't be
    trusted for that column's type. NaN bounds become null: unknown.
    """
    index = add_actions.schema.get_field_index(f"{prefix}{column}")
    if index < 0:
        return None
    values = add_actions.column(index)
    value_type = values.type
    if (
        pa.types.is_integer(value_type)
        or pa.types.is_date(value_type)
        or pa.types.is_boolean(value_type)
    ):
        return values
    if pa.types.is_decimal(value_type):
        # float64 holds every decimal of up to 15 digits exactly.
        return values if value_type.precision <= _MAX_EXACT_DECIMAL_DIGITS else None
    if pa.types.is_floating(value_type):
        return pc.if_else(pc.is_nan(values), pa.scalar(None, value_type), values)
    if pa.types.is_timestamp(value_type):
        return _widened_timestamps(values, prefix)
    if prefix == MIN_STAT_PREFIX and (
        pa.types.is_string(value_type) or pa.types.is_large_string(value_type)
    ):
        # A truncated string is a prefix of the real minimum, so still a
        # lower bound. A truncated maximum isn't an upper bound.
        return values
    return None


def _widened_timestamps(values: pa.ChunkedArray, prefix: str) -> Mask:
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
        return None
    margin = pa.scalar(_ONE_MILLISECOND[unit], pa.duration(unit))
    widen = pc.subtract_checked if prefix == MIN_STAT_PREFIX else pc.add_checked
    try:
        return widen(values, margin)
    except pa.ArrowInvalid:
        # A bound within 1 ms of the end of the timestamp range.
        return None
