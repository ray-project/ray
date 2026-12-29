"""Decide how many rows a filter keeps from column statistics, without reading rows.

The statistics are a column's min, max and null count in one unit of data: a file
or a row group. A read can use both: Delta skips files by the statistics in its
log, then row groups by the footers of the files left.

``count_matching_rows`` returns the count for each unit. For ``x >= 450`` on
integers, in units of 1,000 rows:

    min  max  nulls  count
    100  200      0      0  false for all rows: skip the unit
    500  900      0   1000  true for all rows: read without filtering
    500  900      3    997  true for all rows except the nulls
    400  900      0   None  there exist rows of both kinds: read and filter

PyArrow evaluates each comparison at the min, at the max and at a null, so casts
and nulls behave as they do in the read. ``&``, ``|`` and ``~`` then combine
those results as if the comparisons were unrelated. That never gives a wrong
count, but can miss one: ``(x < 450) | (x >= 450)`` is true for all rows of the
last unit, and still gets ``None``.

``MinMaxNulls`` answers ``min()`` and ``max()``: its min, max and a null if the
unit has any take the place of the unit's rows.
"""

import logging
from typing import (
    Any,
    Dict,
    Iterator,
    List,
    Literal,
    Mapping,
    NamedTuple,
    Optional,
    Union,
)

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pds

from ray.data.expressions import (
    _ORDERING_OPERATIONS,
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    UnaryExpr,
)

logger = logging.getLogger(__name__)


class ColumnStatistics(NamedTuple):
    """One column's statistics, one entry per unit. A null entry is unknown."""

    # At the column's type.
    lows: pa.Array
    highs: pa.Array
    null_counts: pa.Array
    # ``None`` if the format has no such count: any float unit may then hold a NaN.
    nan_counts: Optional[pa.Array] = None


# A flag per unit, or one that holds for all units.
_Flags = Union[np.ndarray, np.bool_]


class _Possible(NamedTuple):
    """Per unit, whether a row can exist where a filter is true, false or null."""

    true: _Flags
    false: _Flags
    null: _Flags


# The results of a condition the statistics can't decide.
_ANYTHING = _Possible(true=np.True_, false=np.True_, null=np.True_)


def _only(result: Optional[bool]) -> _Possible:
    """``result`` in every row."""
    return _Possible(*(np.bool_(result is r) for r in (True, False, None)))


def _not(a: _Possible) -> _Possible:
    """The possible results of ``~a``."""
    return _Possible(true=a.false, false=a.true, null=a.null)


def _and(a: _Possible, b: _Possible) -> _Possible:
    """The possible results of ``a & b``, as if ``a`` and ``b`` were unrelated."""
    return _Possible(
        true=a.true & b.true,
        false=a.false | b.false,
        null=(a.null & (b.true | b.null)) | (a.true & b.null),
    )


def _or(a: _Possible, b: _Possible) -> _Possible:
    """The possible results of ``a | b``, which is ``~(~a & ~b)``."""
    return _not(_and(_not(a), _not(b)))


class _Evaluated(NamedTuple):
    """A comparison's results at each unit's min, at each unit's max and at a null."""

    at_min: pa.Array
    at_max: pa.Array
    at_null: Optional[bool]

    def between(self, increasing: bool) -> _Possible:
        """The possible results from min to max, null where a bound is unknown.

        ``x > 5`` is increasing: as ``x`` grows it only turns from false to true. So
        true at the min is true for all values, and false at the max is false for
        all. For a decreasing one, such as ``x < 5``, swap min and max.
        """
        first, last = self.at_min, self.at_max
        if not increasing:
            first, last = last, first
        return _Possible(
            true=last.fill_null(True).to_numpy(zero_copy_only=False),
            false=~first.fill_null(False).to_numpy(zero_copy_only=False),
            null=np.False_,
        )


def _evaluate(
    column: str, lows: pa.Array, highs: pa.Array, *comparisons: Expr
) -> List[_Evaluated]:
    """Evaluate ``comparisons`` of ``column`` with PyArrow, as the read does."""
    table = pa.table({column: pa.concat_arrays([lows, highs, pa.nulls(1, lows.type)])})
    results = pds.dataset(table).to_table(
        columns={
            str(i): comparison.to_pyarrow(schema=table.schema)
            for i, comparison in enumerate(comparisons)
        },
        # The table is small; a thread pool costs more than the scan.
        use_threads=False,
    )
    n = len(lows)
    return [
        _Evaluated(at_min=r[:n], at_max=r[n : 2 * n], at_null=r[-1].as_py())
        for r in (result.combine_chunks() for result in results.columns)
    ]


def _find_listed(values: List[Any], lows: pa.Array, highs: pa.Array) -> _Possible:
    """The possible results of ``x.is_in(values)`` from min to max."""
    listed = pa.array([v for v in values if v is not None])
    if len(listed) == 0:
        return _only(False)
    # ``is_in`` casts its list to the column's type. Give up if that changes a value,
    # or if one is NaN, which min and max skip. NaN isn't equal to itself here.
    cast = listed.cast(lows.type)
    if not cast.cast(listed.type).equals(listed):
        return _ANYTHING
    ordered = np.sort(cast.to_numpy(zero_copy_only=False))

    def search(bounds: pa.Array, side: Literal["left", "right"]) -> np.ndarray:
        """Where each bound falls among the listed values."""
        known = bounds.fill_null(cast[0]).to_numpy(zero_copy_only=False)
        return np.searchsorted(ordered, known, side=side)

    first = np.where(lows.is_null(), 0, search(lows, side="left"))
    end = np.where(highs.is_null(), len(ordered), search(highs, side="right"))
    # pyrefly: ignore[missing-attribute]  # pc functions are runtime-generated.
    one_value = pc.equal(lows, highs).fill_null(False).to_numpy(zero_copy_only=False)
    if pa.types.is_floating(lows.type):
        # ``is_in`` tells -0.0 from 0.0, but min and max may not.
        one_value = one_value & (lows.to_numpy(zero_copy_only=False) != 0)
    return _Possible(
        true=first < end, false=~(one_value & (first < end)), null=np.False_
    )


class _Condition(NamedTuple):
    """The possible results of one column's condition, by which rows it looks at."""

    column: str
    non_null_rows: _Possible
    null_rows: _Possible

    def in_all_rows(self, nulls: np.ndarray, num_rows: np.ndarray) -> _Possible:
        """The possible results in units with ``nulls`` nulls, NaN if unknown."""
        value, null = self.non_null_rows, self.null_rows
        any_value: np.ndarray = nulls != num_rows
        any_null: np.ndarray = nulls != 0
        return _Possible(
            true=(value.true & any_value) | (null.true & any_null),
            false=(value.false & any_value) | (null.false & any_null),
            null=(value.null & any_value) | (null.null & any_null),
        )


def _decide(
    expr: Expr, columns: Mapping[str, ColumnStatistics]
) -> Optional[_Condition]:
    """Decide a null check of a column, or its comparison with a literal.

    Returns ``None`` for anything else, such as ``x + 1 > 5`` or ``x > y``, and for a
    column without statistics.
    """
    if isinstance(expr, UnaryExpr):
        column = expr.operand
        if isinstance(column, ColumnExpr) and column.name in columns:
            is_null = expr.op == Operation.IS_NULL
            return _Condition(column.name, _only(not is_null), _only(is_null))
    elif isinstance(expr, BinaryExpr):
        column, literal = expr.left, expr.right
        if isinstance(column, LiteralExpr):
            column, literal = literal, column
        if (
            isinstance(column, ColumnExpr)
            and isinstance(literal, LiteralExpr)
            and column.name in columns
        ):
            return _decide_comparison(expr, column, literal, columns[column.name])
    return None


def _decide_comparison(
    expr: BinaryExpr, column: ColumnExpr, literal: LiteralExpr, stats: ColumnStatistics
) -> Optional[_Condition]:
    """Decide ``expr``, which compares ``column`` with ``literal`` in either order."""
    lows, highs = stats.lows, stats.highs
    if pa.types.is_dictionary(lows.type):
        lows, highs = lows.dictionary_decode(), highs.dictionary_decode()
    floating = pa.types.is_floating(lows.type)
    if floating:
        # Old writers could store NaN as a bound, which bounds nothing.
        # pyrefly: ignore[missing-attribute]  # pc functions are runtime-generated.
        is_nan = pc.or_(lows.is_nan().fill_null(False), highs.is_nan().fill_null(False))
        unknown = pa.scalar(None, lows.type)
        # pyrefly: ignore[missing-attribute]  # pc functions are runtime-generated.
        lows, highs = (pc.if_else(is_nan, unknown, b) for b in (lows, highs))

    if expr.op in _ORDERING_OPERATIONS:
        (evaluated,) = _evaluate(column.name, lows, highs, expr)
        grows = expr.op in (Operation.GT, Operation.GE)
        possible = evaluated.between(increasing=grows == (column is expr.left))
    elif expr.op in (Operation.EQ, Operation.NE):
        # ``x == v`` is ``x >= v`` and ``x <= v``.
        evaluated, at_least, at_most = _evaluate(
            column.name, lows, highs, expr, column >= literal, column <= literal
        )
        possible = _and(
            at_least.between(increasing=True), at_most.between(increasing=False)
        )
    elif expr.op in (Operation.IN, Operation.NOT_IN):
        (evaluated,) = _evaluate(column.name, lows, highs, expr)
        values = literal.value if isinstance(literal.value, list) else [literal.value]
        possible = _find_listed(values, lows=lows, highs=highs)
    else:
        return None
    if floating:
        # A NaN, which min and max skip, isn't above, below or equal to anything.
        nans = stats.nan_counts
        any_nan = np.True_ if nans is None else nans.to_numpy(zero_copy_only=False) != 0
        possible = possible._replace(false=possible.false | any_nan)
    if expr.op in (Operation.NE, Operation.NOT_IN):
        possible = _not(possible)
    return _Condition(column.name, possible, _only(evaluated.at_null))


def _conditions(expr: Expr) -> Iterator[Expr]:
    """The parts of ``expr`` that ``&``, ``|`` and ``~`` combine."""
    if isinstance(expr, BinaryExpr) and expr.op in (Operation.AND, Operation.OR):
        yield from _conditions(expr.left)
        yield from _conditions(expr.right)
    elif isinstance(expr, UnaryExpr) and expr.op == Operation.NOT:
        yield from _conditions(expr.operand)
    else:
        yield expr


def _combine(expr: Expr, results: Mapping[int, _Possible]) -> _Possible:
    """The possible results of ``expr``, from those of its conditions by ``id``."""
    if isinstance(expr, BinaryExpr) and expr.op in (Operation.AND, Operation.OR):
        combine = _and if expr.op == Operation.AND else _or
        return combine(_combine(expr.left, results), _combine(expr.right, results))
    if isinstance(expr, UnaryExpr) and expr.op == Operation.NOT:
        return _not(_combine(expr.operand, results))
    return results.get(id(expr), _ANYTHING)


def _count(possible: _Possible, num_rows: np.ndarray) -> np.ndarray:
    """How many of ``num_rows`` rows match, NaN where that isn't known."""
    if_any = np.where(possible.false | possible.null, np.nan, num_rows)
    return np.where(possible.true & (num_rows != 0), if_any, 0)


def _decide_conditions(
    predicate: Expr, columns: Mapping[str, ColumnStatistics]
) -> Dict[int, _Condition]:
    """The conditions of ``predicate`` the statistics can decide, by ``id``."""
    decided = {}
    for expr in _conditions(predicate):
        try:
            condition = _decide(expr, columns)
        except Exception:
            # For one, PyArrow can't compare a string column with a number.
            logger.debug("Can't decide %s from statistics", expr, exc_info=True)
            continue
        if condition is not None:
            decided[id(expr)] = condition
    return decided


def _count_from_conditions(
    predicate: Expr,
    conditions: Mapping[int, _Condition],
    null_counts: Mapping[str, np.ndarray],
    num_rows: np.ndarray,
) -> np.ndarray:
    """Each unit's matching rows, NaN where the conditions don't tell."""
    all_rows = {
        key: condition.in_all_rows(null_counts[condition.column], num_rows)
        for key, condition in conditions.items()
    }
    counts = _count(_combine(predicate, all_rows), num_rows)
    # Where that doesn't tell, count one column's non-null and null rows apart.
    for column, nulls in null_counts.items():
        if not np.isnan(counts).any():
            break
        of_column = {k: c for k, c in conditions.items() if c.column == column}
        non_null_rows = {k: c.non_null_rows for k, c in of_column.items()}
        null_rows = {k: c.null_rows for k, c in of_column.items()}
        apart = _count(
            _combine(predicate, {**all_rows, **non_null_rows}), num_rows - nulls
        ) + _count(_combine(predicate, {**all_rows, **null_rows}), nulls)
        counts = np.where(np.isnan(counts), apart, counts)
    return counts


def count_matching_rows(
    predicate: Expr, columns: Mapping[str, ColumnStatistics], num_rows: pa.Array
) -> pa.Array:
    """How many rows of each unit ``predicate`` keeps, from column statistics.

    Args:
        predicate: The filter.
        columns: Statistics of the filter columns that have them. A column
            without leaves its conditions undecided.
        num_rows: Each unit's number of rows, null if unknown.

    Returns:
        The count per unit, in order, null where the statistics can't tell.
    """
    conditions = _decide_conditions(predicate, columns)
    if not conditions:
        return pa.nulls(len(num_rows), pa.int64())

    def floats(counts: pa.Array) -> np.ndarray:
        """``counts`` with NaN for the unknown ones, which any sum keeps."""
        return counts.cast(pa.float64()).to_numpy(zero_copy_only=False)

    counts = _count_from_conditions(
        predicate=predicate,
        conditions=conditions,
        null_counts={
            condition.column: floats(columns[condition.column].null_counts)
            for condition in conditions.values()
        },
        num_rows=floats(num_rows),
    )
    return pa.array(counts, from_pandas=True).cast(pa.int64())


class MinMaxNulls(NamedTuple):
    """A column's min, max and whether it has nulls in one unit of data.

    ``min`` and ``max`` are ``None`` when every row is null.
    """

    min: Any
    max: Any
    has_nulls: bool

    def stand_in_values(self) -> List[Any]:
        """Three values whose min, max and nulls equal the unit's rows'."""
        return [self.min, self.max, None if self.has_nulls else self.min]
