"""``read_delta``'s ``partition_filters`` as one Ray expression.

The V1 reader hands ``partition_filters`` to ``deltalake``, which selects the
data files. The V2 reader turns them into a Ray expression and evaluates it
once over the typed partition values of the ``add`` actions
(``partition.<col>`` in ``DeltaTable.get_add_actions(flatten=True)``), so it
follows the rules ``deltalake`` 1.5 applies:

- A value is read as the column's type, as ``deltalake`` reads it: ``'07'``
  is the integer 7, ``'2024-1-2'`` a date, ``'2024-01-02 03:04:05'`` a UTC
  timestamp, and a decimal takes exactly its scale's digits (``'1.50'`` for
  ``decimal(5, 2)``). Non-string values are turned into strings first, as
  ``deltalake`` does (``True`` is ``'true'``).
- ``''`` stands for null. ``= ''`` matches the null partitions and ``!= ''``
  the others. In an ``in`` list ``''`` matches nothing, and in a ``not in``
  list it makes the condition match nothing, as SQL's ``NOT IN (NULL, ...)``
  does. No other condition matches a null partition, ``not in`` included.

A value ``deltalake`` can't read raises a ``ValueError``, as it does. So do two
values it reads in a way that silently picks other files: a timestamp with a
non-zero UTC offset, whose offset it ignores, and NaN, which it treats as
equal to every number.
"""

from __future__ import annotations

import datetime
import decimal
import math
import operator
import re
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional

import pyarrow as pa

if TYPE_CHECKING:
    from ray.data.expressions import Expr

_COMPARISONS: Dict[str, Callable[[Any, Any], "Expr"]] = {
    "=": operator.eq,
    "!=": operator.ne,
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
}

_INTEGER = re.compile(r"[+-]?[0-9]+")
_DECIMAL = re.compile(r"[+-]?[0-9]+(?:\.([0-9]*))?")
_DATE = r"\s*\+?([0-9]+)-([0-9]{1,2})-([0-9]{1,2})"
_TIME = r"([0-9]{1,2}):([0-9]{1,2}):([0-9]{1,2})(?:\.([0-9]+))?"
_TIMESTAMP = re.compile(_DATE + r"([ T])" + _TIME + r"(Z|[+-][0-9]{2}:[0-9]{2})?")
_UTC_OFFSETS = {"Z", "+00:00", "-00:00"}


def partition_filters_to_expr(
    partition_filters: List[Any], partition_schema: pa.Schema
) -> "Expr":
    """The Ray expression that selects the files ``partition_filters`` select.

    Args:
        partition_filters: ``read_delta``'s ``partition_filters``, already
            checked by ``_delta_partition_filter_kwargs``: a list of
            ``(column, op, value)`` tuples, ANDed, or a list of such lists,
            ORed.
        partition_schema: The partition columns and their types.

    Returns:
        A boolean expression over the partition columns. It's null or false
        for the files to leave out.

    Raises:
        ValueError: For an operator ``deltalake`` doesn't support, or a value
            it can't read as its column's type.
    """
    is_dnf = all(isinstance(group, list) for group in partition_filters)
    groups = partition_filters if is_dnf else [partition_filters]
    expr: Optional["Expr"] = None
    for group in groups:
        conjunction: Optional["Expr"] = None
        for column, op, value in group:
            condition = _condition(partition_schema.field(column), op, value)
            conjunction = condition if conjunction is None else conjunction & condition
        expr = conjunction if expr is None else expr | conjunction
    assert expr is not None
    return expr


def select_files(add_actions: pa.Table, partition_filters: List[Any]) -> pa.Table:
    """The ``add`` actions of the files ``partition_filters`` select.

    Args:
        add_actions: ``DeltaTable.get_add_actions(flatten=True)``, whose
            ``partition.<col>`` columns hold each file's typed partition
            values.
        partition_filters: ``read_delta``'s ``partition_filters``, already
            checked.

    Returns:
        The selected rows of ``add_actions``.
    """
    from ray.data._internal.datasource_v2.formats.delta.delta_file_indexer import (
        ADD_ACTION_PARTITION_PREFIX,
    )
    from ray.data._internal.planner.plan_expression.expression_evaluator import (
        eval_expr,
    )

    if add_actions.num_rows == 0:
        return add_actions
    prefix = ADD_ACTION_PARTITION_PREFIX
    partition_values = pa.table(
        {
            name[len(prefix) :]: add_actions[name]
            for name in add_actions.column_names
            if name.startswith(prefix)
        }
    )
    expr = partition_filters_to_expr(partition_filters, partition_values.schema)
    # ``Table.filter`` drops the rows whose mask is null, such as a null
    # partition compared with ``=``.
    return add_actions.filter(eval_expr(expr, partition_values))


def _condition(field: pa.Field, op: str, value: Any) -> "Expr":
    from ray.data.expressions import col

    column = col(field.name)
    if op in ("in", "not in"):
        if not isinstance(value, (list, tuple)):
            raise ValueError(
                f"The value of an {op!r} partition filter must be a list, got "
                f"{value!r} for column {field.name!r}."
            )
        texts = [_as_text(item) for item in value]
        values = pa.array(
            [_parse(field, text) for text in texts if text != ""], type=field.type
        )
        if op == "in":
            # Null rows aren't in any list, so they don't match.
            return column.is_in(values)
        if "" in texts:
            # SQL's NOT IN (NULL, ...): never true.
            return column.is_in(pa.array([], type=field.type))
        if not texts:
            # Nothing to leave out, null partitions included.
            return column.is_null() | column.is_not_null()
        # Ray's ``not_in`` is true for a null row; deltalake's isn't.
        return column.not_in(values) & column.is_not_null()
    if op not in _COMPARISONS:
        raise ValueError(
            f"Unsupported partition filter operator {op!r} for column "
            f"{field.name!r}; use one of {sorted(_COMPARISONS) + ['in', 'not in']}."
        )
    text = _as_text(value)
    if text == "":
        if op == "=":
            return column.is_null()
        if op == "!=":
            return column.is_not_null()
        # A comparison with null.
        return column.is_in(pa.array([], type=field.type))
    return _COMPARISONS[op](column, _parse(field, text))


def _as_text(value: Any) -> str:
    """``value`` as a string, as ``deltalake`` turns a filter value into one."""
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, datetime.datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.decode("unicode_escape", "backslashreplace")
    raise ValueError(f"Could not encode partition value for type: {value!r}")


def _parse(field: pa.Field, text: str) -> pa.Scalar:
    """``text`` as a value of ``field``'s type, read as ``deltalake`` reads it."""
    data_type = field.type
    try:
        if pa.types.is_string(data_type) or pa.types.is_large_string(data_type):
            return pa.scalar(text, data_type)
        if pa.types.is_integer(data_type):
            if not _INTEGER.fullmatch(text):
                raise ValueError("not an integer")
            return pa.scalar(int(text), data_type)
        if pa.types.is_floating(data_type):
            if text != text.strip() or "_" in text:
                raise ValueError("not a number")
            number = float(text)
            if math.isnan(number):
                raise ValueError("deltalake treats NaN as equal to every number")
            return pa.scalar(number, data_type)
        if pa.types.is_boolean(data_type):
            if text.lower() not in ("true", "false"):
                raise ValueError("not 'true' or 'false'")
            return pa.scalar(text.lower() == "true", data_type)
        if pa.types.is_date(data_type):
            match = re.fullmatch(_DATE, text)
            if not match:
                raise ValueError("not a YYYY-MM-DD date")
            year, month, day = (int(part) for part in match.groups())
            return pa.scalar(datetime.date(year, month, day), data_type)
        if pa.types.is_timestamp(data_type):
            return pa.scalar(_parse_timestamp(text, data_type), data_type)
        if pa.types.is_decimal(data_type):
            match = _DECIMAL.fullmatch(text)
            if not match or len(match.group(1) or "") != data_type.scale:
                raise ValueError(f"not a decimal with {data_type.scale} decimal places")
            return pa.scalar(decimal.Decimal(text), data_type)
    except (
        ValueError,
        OverflowError,
        decimal.InvalidOperation,
        pa.ArrowException,
    ) as e:
        raise ValueError(
            f"Can't read the partition filter value {text!r} as a value of "
            f"column {field.name!r} ({data_type}): {e}."
        ) from e
    raise ValueError(
        f"`partition_filters` doesn't support column {field.name!r} of type "
        f"{data_type}."
    )


def _parse_timestamp(text: str, data_type: pa.TimestampType) -> datetime.datetime:
    """``text`` as ``deltalake`` reads a timestamp: ``YYYY-MM-DD HH:MM:SS[.f]``,
    in UTC for a timestamp with a time zone. Digits beyond microseconds are
    dropped."""
    match = _TIMESTAMP.fullmatch(text)
    if not match:
        raise ValueError("not a YYYY-MM-DD HH:MM:SS[.ffffff] timestamp")
    year, month, day, separator, hour, minute, second, fraction, zone = match.groups()
    if data_type.tz is None:
        if separator != " " or zone is not None:
            raise ValueError("a timestamp without a time zone takes no 'T' or offset")
    elif zone is None and separator == "T":
        raise ValueError("a 'T' timestamp needs a UTC offset")
    elif zone is not None and zone not in _UTC_OFFSETS:
        raise ValueError(
            "deltalake ignores the UTC offset, so give the time in UTC instead"
        )
    return datetime.datetime(
        int(year),
        int(month),
        int(day),
        int(hour),
        int(minute),
        int(second),
        int(((fraction or "") + "000000")[:6]),
        tzinfo=None if data_type.tz is None else datetime.timezone.utc,
    )
