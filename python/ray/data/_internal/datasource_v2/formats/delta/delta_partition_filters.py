"""``read_delta``'s ``partition_filters`` as one Ray expression.

The V1 reader hands ``partition_filters`` to ``deltalake``, which selects the
data files. The V2 reader turns them into a Ray expression and evaluates it
once over the typed partition values of the ``add`` actions
(``partition.<col>`` in ``DeltaTable.get_add_actions(flatten=True)``), and
selects the files ``deltalake`` selects:

- A value is cast from a string to the column's type by PyArrow: ``'07'`` is
  the integer 7, ``'2024-01-02'`` a date and ``'1.5'`` the ``decimal(5, 2)``
  1.50. A timestamp without a UTC offset is in UTC, as the log writes them
  (``'2024-01-02 03:04:05'``); one with an offset is converted to UTC, as
  ``deltalake`` 1.6.6 does. Non-string values are turned into strings first,
  as ``deltalake`` does (``True`` is ``'true'``).
- ``''`` stands for null. ``= ''`` matches the null partitions and ``!= ''``
  the others. In an ``in`` list ``''`` matches nothing, and in a ``not in``
  list it makes the condition match nothing, as SQL's ``NOT IN (NULL, ...)``
  does. An empty ``not in`` list matches every partition, null ones included;
  no other condition matches a null partition.

A value PyArrow can't cast raises a ``ValueError``, including a few spellings
``deltalake`` reads, such as the unpadded date ``'2024-1-2'``. NaN raises too:
``deltalake`` treats it as equal to NaN and greater than every number (1.5:
equal to every number), while Ray's expressions follow IEEE, so they'd select
different files. One difference remains: ``deltalake`` 1.6.6 keeps a NaN
partition for ``>`` and ``>=``, and this module doesn't
(https://github.com/ray-project/ray/issues/68779).
"""

from __future__ import annotations

import datetime
import math
import operator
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
        ValueError: For an operator ``deltalake`` doesn't support, a value
            that can't be cast to its column's type, or NaN.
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
    if add_actions.num_rows == 0:
        return add_actions
    schema = _partition_values(add_actions).schema
    return filter_by_partition_values(
        add_actions, partition_filters_to_expr(partition_filters, schema)
    )


def filter_by_partition_values(add_actions: pa.Table, predicate: "Expr") -> pa.Table:
    """The ``add`` actions of the files whose partition values pass ``predicate``.

    Args:
        add_actions: ``DeltaTable.get_add_actions(flatten=True)``.
        predicate: A boolean expression over partition columns only. It has
            one value per file, so a file where it's null holds no matching
            row and is left out, as one where it's false is.

    Returns:
        The rows of ``add_actions`` where ``predicate`` is true.
    """
    from ray.data._internal.planner.plan_expression.expression_evaluator import (
        eval_expr,
    )

    if add_actions.num_rows == 0:
        return add_actions
    # ``Table.filter`` drops the rows whose mask is null, such as a null
    # partition compared with ``=``.
    return add_actions.filter(eval_expr(predicate, _partition_values(add_actions)))


def _partition_values(add_actions: pa.Table) -> pa.Table:
    """Each file's typed partition values, under the partition columns' names."""
    from ray.data._internal.datasource_v2.formats.delta.delta_file_indexer import (
        ADD_ACTION_PARTITION_PREFIX,
    )

    prefix = ADD_ACTION_PARTITION_PREFIX
    return pa.table(
        {
            name[len(prefix) :]: add_actions[name]
            for name in add_actions.column_names
            if name.startswith(prefix)
        }
    )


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
    """``text`` cast to a value of ``field``'s type; see the module docstring."""
    from ray.data._internal.datasource_v2.formats.delta.delta_file_indexer import (
        is_supported_partition_type,
    )

    data_type = field.type
    if not is_supported_partition_type(data_type):
        raise ValueError(
            f"`partition_filters` doesn't support column {field.name!r} of type "
            f"{data_type}."
        )
    try:
        value = _cast(text, data_type)
    except pa.ArrowException as e:
        hint = ""
        if pa.types.is_date(data_type):
            hint = " Write a date as YYYY-MM-DD."
        elif pa.types.is_timestamp(data_type):
            hint = " Write a timestamp as YYYY-MM-DD HH:MM:SS[.ffffff]."
        raise ValueError(
            f"Can't read the partition filter value {text!r} as a value of "
            f"column {field.name!r} ({data_type}): {e}.{hint}"
        ) from e
    if pa.types.is_floating(data_type) and math.isnan(value.as_py()):
        raise ValueError(
            f"`partition_filters` can't compare column {field.name!r} with NaN: "
            "deltalake orders NaN differently from Ray, so the V1 and V2 readers "
            "would read different files."
        )
    return value


def _cast(text: str, data_type: pa.DataType) -> pa.Scalar:
    strings = pa.array([text], pa.string())
    if pa.types.is_timestamp(data_type) and data_type.tz is not None:
        try:
            return strings.cast(data_type)[0]
        except pa.ArrowInvalid:
            # No UTC offset, as in the log's form: the time is in UTC.
            return strings.cast(pa.timestamp(data_type.unit)).cast(data_type)[0]
    return strings.cast(data_type)[0]
