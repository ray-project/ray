"""Decide a filter, and answer ``min()`` and ``max()``, from per-unit column
statistics.

A unit is a part of the data whose statistics a format records: a Parquet row
group (its footer), or a whole data file (a Delta ``add`` action, an Iceberg
manifest entry). Each format turns its statistics into ``ColumnStatistics`` and
asks this module, so every format decides a filter the same way. For
``min()``/``max()``, a format puts a unit's exact min, max and whether it holds
nulls in a ``MinMaxNulls``, whose ``stand_in_values`` a reader builds a block
from in place of the unit's rows.

``count_matching_rows`` gives each unit's number of matching rows where the
statistics tell it. Each leaf of the predicate (a comparison, ``is_in``/``not_in``
or a null check of one column against literals) gets the results it can take in
a unit: over the unit's non-null values, which lie in [min, max], and over its
nulls. ``&``, ``|`` and ``~`` combine those sets under three-valued logic,
treating leaves as independent, which can only add results, so a decision drawn
from them is safe:

- ``True`` impossible: no row matches.
- only ``True`` possible: every row matches.
- otherwise, a filter column's non-null and null rows are decided apart.
  ``x >= 450`` with min 500 and 3 nulls keeps ``num_rows - 3``;
  ``x.is_null()`` keeps ``null_count``.

Design decisions:

- PyArrow computes a leaf's results by evaluating its ``to_pyarrow()`` on a small
  table of every unit's min and max plus a null, so casts and null handling match
  the read's scan. Null handling differs by leaf (``is_in([1, None])`` and
  ``not_in([1])`` keep nulls), so none is hard-coded.
- ``<``, ``<=``, ``>`` and ``>=`` are monotone, so over [min, max] they take
  exactly their values at min and max. ``==`` is decided as ``>=`` and ``<=``,
  ``!=`` as its negation, ``is_in`` as ``==`` per value, all in one scan.
- A float column may hold NaN, which min/max skip and which fails every
  comparison, so its comparisons and ``is_in`` can also be ``False``, and a NaN
  literal leaves the leaf undecided.
- An ``is_in`` over more than 1,000 values is undecided, to bound the cost, and
  so is one whose values change when cast to the column's type.
- A bound is ``None`` when unknown. Each format leaves out the bounds that aren't
  true bounds for their type. One bound can still decide a comparison:
  ``x < 5`` is ``False`` in a unit whose min is 7, whatever its max.
- An unknown null count leaves both parts possible: the results the bounds give
  over non-null rows, and a null row's result.
- Anything else (arithmetic, two columns, nested fields, missing statistics)
  is undecided.
"""

from typing import Any, Dict, FrozenSet, List, Mapping, NamedTuple, Optional, Sequence

import pyarrow as pa
import pyarrow.dataset as pds

from ray.data.expressions import (
    _COMPARISON_OPERATIONS,
    _ORDERING_OPERATIONS,
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    UnaryExpr,
)

# The results an expression can take in a unit; ``None`` is a null result.
_Results = FrozenSet[Optional[bool]]
_ANY: _Results = frozenset({True, False, None})
_TRUE_OR_FALSE: _Results = frozenset({True, False})
_EMPTY: _Results = frozenset()

# ``is_in`` costs two comparisons per value; 1,000 values take ~45 ms over 50
# units, so longer lists are left undecided.
_MAX_LISTED_VALUES = 1_000


class ColumnStatistics(NamedTuple):
    """One column's statistics in each unit, in the units' order.

    A ``None`` bound or count is unknown.
    """

    arrow_type: pa.DataType
    lows: Sequence[Any]
    highs: Sequence[Any]
    null_counts: Sequence[Optional[int]]


def _and(left: _Results, right: _Results) -> _Results:
    return frozenset(
        False if a is False or b is False else None if a is None or b is None else True
        for a in left
        for b in right
    )


def _or(left: _Results, right: _Results) -> _Results:
    return frozenset(
        True if a is True or b is True else None if a is None or b is None else False
        for a in left
        for b in right
    )


def _not(results: _Results) -> _Results:
    return frozenset(None if r is None else not r for r in results)


def _is_nan(value: Any) -> bool:
    try:
        return bool(value != value)
    except Exception:
        return True


class _Leaf(NamedTuple):
    column: str
    # Picks how the leaf is decided, not its direction: ``5 < x`` keeps ``LT``,
    # since PyArrow evaluates ``expr`` itself.
    op: Operation
    # The literal, or the list of values for ``is_in``/``not_in``.
    value: Any
    expr: Expr
    # For ``<``, ``<=``, ``>`` and ``>=``: whether the result goes from ``False``
    # to ``True`` as the column grows, as in ``x > 5`` and ``5 < x``.
    increasing: bool = False


def _as_leaf(expr: Expr) -> Optional[_Leaf]:
    """``expr`` as one column against literals, or ``None`` if it isn't one."""
    if isinstance(expr, UnaryExpr):
        if expr.op in (Operation.IS_NULL, Operation.IS_NOT_NULL) and isinstance(
            expr.operand, ColumnExpr
        ):
            return _Leaf(expr.operand.name, expr.op, None, expr)
        return None
    if not isinstance(expr, BinaryExpr):
        return None
    column, literal = expr.left, expr.right
    flipped = expr.op in _COMPARISON_OPERATIONS and isinstance(column, LiteralExpr)
    if flipped:
        column, literal = literal, column
    if not (isinstance(column, ColumnExpr) and isinstance(literal, LiteralExpr)):
        return None
    if expr.op in (Operation.IN, Operation.NOT_IN):
        value = literal.value if isinstance(literal.value, list) else [literal.value]
    elif expr.op in _COMPARISON_OPERATIONS:
        value = literal.value
    else:
        return None
    increasing = (expr.op in (Operation.GT, Operation.GE)) != flipped
    return _Leaf(column.name, expr.op, value, expr, increasing)


def _leaves(expr: Expr) -> List[_Leaf]:
    if isinstance(expr, BinaryExpr) and expr.op in (Operation.AND, Operation.OR):
        return _leaves(expr.left) + _leaves(expr.right)
    if isinstance(expr, UnaryExpr) and expr.op == Operation.NOT:
        return _leaves(expr.operand)
    leaf = _as_leaf(expr)
    return [] if leaf is None else [leaf]


class _Column:
    """One filter column's statistics in the units asked about.

    ``table`` holds every unit's min and max, then a null, at the column's type,
    for PyArrow to evaluate leaves on.
    """

    def __init__(
        self, name: str, statistics: ColumnStatistics, num_rows: Sequence[int]
    ):
        arrow_type = statistics.arrow_type
        self.value_type = (
            arrow_type.value_type if pa.types.is_dictionary(arrow_type) else arrow_type
        )
        self.may_hold_nan = pa.types.is_floating(self.value_type)
        self.nulls: List[Optional[int]] = list(statistics.null_counts)
        self.non_nulls: List[Optional[int]] = [
            None if nulls is None else rows - nulls
            for nulls, rows in zip(self.nulls, num_rows)
        ]
        bounds: List[Any] = []
        for low, high in zip(statistics.lows, statistics.highs):
            # Old writers could store NaN as a float bound, which bounds nothing.
            if self.may_hold_nan and (_is_nan(low) or _is_nan(high)):
                low = high = None
            bounds += [low, high]
        self.table = pa.table({name: pa.array(bounds + [None], type=arrow_type)})

    def evaluate(self, *exprs: Expr) -> List[List[Optional[bool]]]:
        """Each of ``exprs`` at each unit's min and max, then at a null."""
        schema = self.table.schema
        result = pds.dataset(self.table).to_table(
            columns={str(i): e.to_pyarrow(schema=schema) for i, e in enumerate(exprs)},
            # The table is tiny; a thread pool costs more than the scan.
            use_threads=False,
        )
        return [column.to_pylist() for column in result.columns]


def _endpoints(
    at_bounds: List[Optional[bool]], position: int, increasing: bool
) -> _Results:
    """A monotone comparison's results over a unit's non-null values, from its
    results at the unit's min and max, either of which may be unknown."""
    at_min, at_max = at_bounds[2 * position], at_bounds[2 * position + 1]
    if increasing:
        all_true, all_false = at_min is True, at_max is False
    else:
        all_true, all_false = at_max is True, at_min is False
    if all_true:
        return frozenset({True})
    if all_false:
        return frozenset({False})
    return _TRUE_OR_FALSE


def _equals_any(
    at_least: List[List[Optional[bool]]],
    at_most: List[List[Optional[bool]]],
    position: int,
) -> _Results:
    """Whether a unit's non-null values equal one of the listed values,
    from ``x >= v`` and ``x <= v`` per value at its min and max."""
    i_min, i_max = 2 * position, 2 * position + 1
    pairs = list(zip(at_least, at_most))
    if any(ge[i_min] is True and le[i_max] is True for ge, le in pairs):
        return frozenset({True})  # min == max == v
    if any(ge[i_max] is not False and le[i_min] is not False for ge, le in pairs):
        return _TRUE_OR_FALSE  # some v lies in [min, max]
    return frozenset({False})


class _LeafResults(NamedTuple):
    column: str
    # Per unit: results over its non-null values, then over its nulls.
    # Empty when it has none of them.
    non_null: List[_Results]
    null: List[_Results]


def _leaf_results(leaf: _Leaf, column: _Column) -> Optional[_LeafResults]:
    num_units = len(column.nulls)
    non_null: List[_Results]
    on_null: _Results
    if leaf.op in (Operation.IS_NULL, Operation.IS_NOT_NULL):
        on_null = frozenset({leaf.op == Operation.IS_NULL})
        non_null = [frozenset({leaf.op == Operation.IS_NOT_NULL})] * num_units
    else:
        if leaf.op in (Operation.IN, Operation.NOT_IN):
            if len(leaf.value) > _MAX_LISTED_VALUES:
                return None
            # ``is_in`` matches ``pa.array(values)`` cast to the column's type, so
            # check those values, and only if the cast keeps them.
            array = pa.array([v for v in leaf.value if v is not None])
            if not array.cast(column.value_type).cast(array.type).equals(array):
                return None
            values = array.to_pylist()
        elif leaf.value is None:
            # A null literal makes a comparison null, never ``False``.
            return None
        else:
            values = [leaf.value]
        if column.may_hold_nan and any(_is_nan(v) for v in values):
            return None
        if leaf.op in _ORDERING_OPERATIONS:
            at_bounds = column.evaluate(leaf.expr)[0]
            non_null = [
                _endpoints(at_bounds=at_bounds, position=i, increasing=leaf.increasing)
                for i in range(num_units)
            ]
        else:
            column_expr = ColumnExpr(leaf.column)
            at_bounds, *range_checks = column.evaluate(
                leaf.expr,
                *(
                    check
                    for v in values
                    for check in (
                        column_expr >= LiteralExpr(v),
                        column_expr <= LiteralExpr(v),
                    )
                ),
            )
            non_null = [
                _equals_any(
                    at_least=range_checks[0::2],
                    at_most=range_checks[1::2],
                    position=i,
                )
                for i in range(num_units)
            ]
        on_null = frozenset({at_bounds[-1]})
        if column.may_hold_nan:
            non_null = [r | {False} for r in non_null]
        if leaf.op in (Operation.NE, Operation.NOT_IN):
            non_null = [_not(r) for r in non_null]
    return _LeafResults(
        column=leaf.column,
        non_null=[
            r if n is None or n > 0 else _EMPTY
            for r, n in zip(non_null, column.non_nulls)
        ],
        null=[on_null if n is None or n > 0 else _EMPTY for n in column.nulls],
    )


def _results(
    expr: Expr,
    leaves: Dict[int, _LeafResults],
    position: int,
    column: Optional[str] = None,
    nulls: bool = False,
) -> _Results:
    """``expr``'s results in a unit; with ``column``, over only that
    column's null rows (``nulls``) or non-null rows."""

    def walk(e: Expr) -> _Results:
        if isinstance(e, BinaryExpr) and e.op in (Operation.AND, Operation.OR):
            combine = _and if e.op == Operation.AND else _or
            return combine(walk(e.left), walk(e.right))
        if isinstance(e, UnaryExpr) and e.op == Operation.NOT:
            return _not(walk(e.operand))
        leaf = leaves.get(id(e))
        if leaf is None:
            return _ANY
        if leaf.column == column:
            return leaf.null[position] if nulls else leaf.non_null[position]
        return leaf.non_null[position] | leaf.null[position]

    return walk(expr)


def count_matching_rows(
    predicate: Expr,
    columns: Mapping[str, ColumnStatistics],
    num_rows: Sequence[int],
) -> List[Optional[int]]:
    """How many rows of each unit ``predicate`` keeps, from column statistics.

    Args:
        predicate: The filter.
        columns: Statistics of the filter columns that have them. A column
            without leaves its conditions undecided.
        num_rows: Each unit's number of rows.

    Returns:
        The count per unit, in order, or ``None`` where the statistics can't tell.
    """
    predicate_leaves = _leaves(predicate)
    built: Dict[str, _Column] = {}
    for name in dict.fromkeys(leaf.column for leaf in predicate_leaves):
        if name not in columns:
            continue
        try:
            built[name] = _Column(
                name=name, statistics=columns[name], num_rows=num_rows
            )
        except Exception:
            pass
    leaves: Dict[int, _LeafResults] = {}
    for leaf in predicate_leaves:
        column = built.get(leaf.column)
        if column is None:
            continue
        try:
            results = _leaf_results(leaf=leaf, column=column)
        except Exception:
            continue
        if results is not None:
            leaves[id(leaf.expr)] = results
    if not leaves:
        return [None] * len(num_rows)

    counts: List[Optional[int]] = []
    for position, rows in enumerate(num_rows):
        possible = _results(expr=predicate, leaves=leaves, position=position)
        if True not in possible:
            counts.append(0)
        elif possible == {True}:
            counts.append(rows)
        else:
            counts.append(
                _count_by_null_column(
                    predicate=predicate,
                    leaves=leaves,
                    columns=built,
                    position=position,
                    num_rows=rows,
                )
            )
    return counts


def _count_by_null_column(
    predicate: Expr,
    leaves: Dict[int, _LeafResults],
    columns: Dict[str, _Column],
    position: int,
    num_rows: int,
) -> Optional[int]:
    """The count from deciding a filter column's non-null and null rows apart.

    Leaves of the other columns keep all their results, nulls included, so each
    part's decision holds whatever those columns hold.
    """
    for name, column in columns.items():
        nulls = column.nulls[position]
        if not nulls:
            continue
        total = 0
        for null, rows in ((False, num_rows - nulls), (True, nulls)):
            possible = _results(
                expr=predicate,
                leaves=leaves,
                position=position,
                column=name,
                nulls=null,
            )
            if possible == {True}:
                total += rows
            elif True in possible:
                break
        else:
            return total
    return None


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
