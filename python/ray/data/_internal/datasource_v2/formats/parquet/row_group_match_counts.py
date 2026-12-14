"""Count a Parquet row group's matching rows from its footer statistics.

PyArrow prunes a row group with a null in a filter column only when the column
is all null or its min equals its max (PyArrow 24). ``FooterReader`` asks this
module about the row groups PyArrow kept that have such a null.

Each leaf of the predicate (a comparison, ``is_in``/``not_in`` or a null check
of one column against literals) gets the results it can take in a row group:
over the row group's non-null values, which lie in [min, max], and over its
nulls. ``&``, ``|`` and ``~`` combine those sets under three-valued logic,
treating leaves as independent, which can only add results, so a decision
drawn from them is safe:

- ``True`` impossible: no row matches.
- only ``True`` possible: every row matches.
- otherwise, a filter column's non-null and null rows are decided apart.
  ``x >= 450`` with min 500 and 3 nulls keeps ``num_rows - 3``;
  ``x.is_null()`` keeps ``null_count``.

Design decisions:

- PyArrow computes a leaf's results by evaluating its ``to_pyarrow()`` on a small
  table of every row group's min and max plus a null, once per file, so casts
  and null handling match the read's scan. Null handling differs by leaf
  (``is_in([1, None])`` and ``not_in([1])`` keep nulls), so none is hard-coded.
- ``<``, ``<=``, ``>`` and ``>=`` are monotone, so over [min, max] they take
  exactly their values at min and max. ``==`` is decided as ``>=`` and ``<=``,
  ``!=`` as its negation, ``is_in`` as ``==`` per value, all in one scan.
- A float column may hold NaN, which min/max skip and which fails every
  comparison, so its comparisons and ``is_in`` can also be ``False``, and a NaN
  literal leaves the leaf undecided.
- An ``is_in`` over more than 1,000 values is undecided, to bound the cost.
- Bounds are used only for types whose footer min/max convert to Python
  exactly (``_bounds_convert_exactly``); other types' comparisons are undecided.
- Anything else (arithmetic, two columns, nested fields, missing statistics)
  is undecided.
"""

from typing import Any, Dict, FrozenSet, List, Mapping, NamedTuple, Optional, Sequence

import pyarrow as pa
import pyarrow.dataset as pds
from pyarrow.parquet import FileMetaData

from ray.data.expressions import (
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    UnaryExpr,
)

# A row group's index in its file, and a number of rows.
RowGroupId = int
RowCount = int

# The results an expression can take in a row group; ``None`` is a null result.
_Results = FrozenSet[Optional[bool]]
_ANY: _Results = frozenset({True, False, None})
_TRUE_OR_FALSE: _Results = frozenset({True, False})
_EMPTY: _Results = frozenset()

_MONOTONE = (Operation.GT, Operation.GE, Operation.LT, Operation.LE)
_COMPARISONS = (*_MONOTONE, Operation.EQ, Operation.NE)
# ``is_in`` costs two comparisons per value; 1,000 values take ~45 ms per file
# of 50 row groups, so longer lists are left undecided.
_MAX_LISTED_VALUES = 1_000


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
    op: Operation
    # The literal, or the list of values for ``is_in``/``not_in``.
    value: Any
    expr: Expr


def _as_leaf(expr: Expr) -> Optional[_Leaf]:
    """``expr`` as one column against literals, or ``None`` if it isn't one."""
    if isinstance(expr, UnaryExpr) and isinstance(expr.operand, ColumnExpr):
        if expr.op in (Operation.IS_NULL, Operation.IS_NOT_NULL):
            return _Leaf(expr.operand.name, expr.op, None, expr)
        return None
    if not isinstance(expr, BinaryExpr):
        return None
    left, right = expr.left, expr.right
    if expr.op in (Operation.IN, Operation.NOT_IN):
        if isinstance(left, ColumnExpr) and isinstance(right, LiteralExpr):
            values = right.value if isinstance(right.value, list) else [right.value]
            return _Leaf(left.name, expr.op, values, expr)
        return None
    if expr.op not in _COMPARISONS:
        return None
    if isinstance(left, ColumnExpr) and isinstance(right, LiteralExpr):
        return _Leaf(left.name, expr.op, right.value, expr)
    if isinstance(left, LiteralExpr) and isinstance(right, ColumnExpr):
        return _Leaf(right.name, expr.op, left.value, expr)
    return None


def _leaves(expr: Expr) -> List[_Leaf]:
    if isinstance(expr, BinaryExpr) and expr.op in (Operation.AND, Operation.OR):
        return _leaves(expr.left) + _leaves(expr.right)
    if isinstance(expr, UnaryExpr) and expr.op == Operation.NOT:
        return _leaves(expr.operand)
    leaf = _as_leaf(expr)
    return [] if leaf is None else [leaf]


def _bounds_convert_exactly(arrow_type: pa.DataType) -> bool:
    """Whether ``Statistics.min``/``max`` hold this type's footer bounds exactly.

    ``time64[ns]`` bounds become ``datetime.time``, which drops nanoseconds, so a
    max could fall below the values it bounds and drop matching rows.
    """
    t = arrow_type.value_type if pa.types.is_dictionary(arrow_type) else arrow_type
    return (
        pa.types.is_boolean(t)
        or pa.types.is_integer(t)
        or pa.types.is_float32(t)
        or pa.types.is_float64(t)
        or pa.types.is_string(t)
        or pa.types.is_large_string(t)
        or pa.types.is_binary(t)
        or pa.types.is_large_binary(t)
        or pa.types.is_date32(t)
        or pa.types.is_timestamp(t)
        or pa.types.is_decimal(t)
    )


class _Column:
    """One filter column's statistics in the row groups asked about.

    ``table`` holds every row group's min and max, then a null, at the column's
    type, for PyArrow to evaluate leaves on.
    """

    def __init__(
        self,
        name: str,
        leaf_index: int,
        arrow_type: pa.DataType,
        metadata: FileMetaData,
        row_group_ids: Sequence[int],
    ):
        self.nulls: List[Optional[int]] = []
        self.non_nulls: List[Optional[int]] = []
        bounds: List[Any] = []
        exact = _bounds_convert_exactly(arrow_type)
        for rg_id in row_group_ids:
            row_group = metadata.row_group(rg_id)
            stats = row_group.column(leaf_index).statistics
            known = stats is not None and stats.has_null_count
            self.nulls.append(stats.null_count if known else None)
            self.non_nulls.append(
                row_group.num_rows - stats.null_count if known else None
            )
            # Old writers could store NaN as a float bound, which bounds nothing.
            has_min_max = (
                exact
                and stats is not None
                and stats.has_min_max
                and not (_is_nan(stats.min) or _is_nan(stats.max))
            )
            bounds += [stats.min, stats.max] if has_min_max else [None, None]
        value_type = (
            arrow_type.value_type if pa.types.is_dictionary(arrow_type) else arrow_type
        )
        self.may_hold_nan = pa.types.is_floating(value_type)
        self.table = pa.table({name: pa.array(bounds + [None], type=arrow_type)})

    def evaluate(self, *exprs: Expr) -> List[List[Optional[bool]]]:
        """Each of ``exprs`` at each row group's min and max, then at a null."""
        schema = self.table.schema
        result = pds.dataset(self.table).to_table(
            columns={str(i): e.to_pyarrow(schema=schema) for i, e in enumerate(exprs)},
            # The table is tiny; a thread pool costs more than the scan.
            use_threads=False,
        )
        return [column.to_pylist() for column in result.columns]


def _endpoints(at_bounds: List[Optional[bool]], position: int) -> _Results:
    """A monotone comparison's results over a row group's non-null values."""
    at_min, at_max = at_bounds[2 * position], at_bounds[2 * position + 1]
    if at_min is None or at_max is None:
        return _TRUE_OR_FALSE
    return frozenset({at_min, at_max})


def _equals_any(
    at_least: List[List[Optional[bool]]],
    at_most: List[List[Optional[bool]]],
    position: int,
) -> _Results:
    """Whether a row group's non-null values equal one of the listed values,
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
    # Per row group: results over its non-null values, then over its nulls.
    # Empty when it has none of them.
    non_null: List[_Results]
    null: List[_Results]


def _leaf_results(leaf: _Leaf, column: _Column) -> Optional[_LeafResults]:
    num_row_groups = len(column.nulls)
    non_null: List[_Results]
    on_null: _Results
    if leaf.op in (Operation.IS_NULL, Operation.IS_NOT_NULL):
        on_null = frozenset({leaf.op == Operation.IS_NULL})
        non_null = [frozenset({leaf.op == Operation.IS_NOT_NULL})] * num_row_groups
    else:
        listed = leaf.op in (Operation.IN, Operation.NOT_IN)
        # A null literal makes a comparison null, never ``False``.
        if not listed and leaf.value is None:
            return None
        values = [v for v in (leaf.value if listed else [leaf.value]) if v is not None]
        if len(values) > _MAX_LISTED_VALUES:
            return None
        if column.may_hold_nan and any(_is_nan(v) for v in values):
            return None
        if leaf.op in _MONOTONE:
            at_bounds = column.evaluate(leaf.expr)[0]
            non_null = [
                _endpoints(at_bounds=at_bounds, position=i)
                for i in range(num_row_groups)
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
                for i in range(num_row_groups)
            ]
        on_null = frozenset({at_bounds[-1]})
        if column.may_hold_nan:
            non_null = [r | {False} for r in non_null]
        if leaf.op in (Operation.NE, Operation.NOT_IN):
            non_null = [_not(r) for r in non_null]
    return _LeafResults(
        column=leaf.column,
        non_null=[
            _ANY if n is None else r if n > 0 else _EMPTY
            for r, n in zip(non_null, column.non_nulls)
        ],
        null=[
            _ANY if n is None else on_null if n > 0 else _EMPTY for n in column.nulls
        ],
    )


def _results(
    expr: Expr,
    leaves: Dict[int, _LeafResults],
    position: int,
    column: Optional[str] = None,
    nulls: bool = False,
) -> _Results:
    """``expr``'s results in a row group; with ``column``, over only that
    column's null rows (``nulls``) or non-null rows."""
    if isinstance(expr, BinaryExpr) and expr.op in (Operation.AND, Operation.OR):
        left = _results(
            expr=expr.left, leaves=leaves, position=position, column=column, nulls=nulls
        )
        right = _results(
            expr=expr.right,
            leaves=leaves,
            position=position,
            column=column,
            nulls=nulls,
        )
        return _and(left, right) if expr.op == Operation.AND else _or(left, right)
    if isinstance(expr, UnaryExpr) and expr.op == Operation.NOT:
        return _not(
            _results(
                expr=expr.operand,
                leaves=leaves,
                position=position,
                column=column,
                nulls=nulls,
            )
        )
    leaf = leaves.get(id(expr))
    if leaf is None:
        return _ANY
    if leaf.column == column:
        return leaf.null[position] if nulls else leaf.non_null[position]
    return leaf.non_null[position] | leaf.null[position]


def count_matching_rows(
    predicate: Expr,
    metadata: FileMetaData,
    leaf_indices: Mapping[str, Sequence[int]],
    row_group_ids: Sequence[RowGroupId],
) -> Dict[RowGroupId, Optional[RowCount]]:
    """How many rows of each row group ``predicate`` keeps, from footer statistics.

    Args:
        predicate: The filter the read applies to this file's columns.
        metadata: The file's footer.
        leaf_indices: Each predicate column the file has, as its leaf indices.
        row_group_ids: The row groups to count.

    Returns:
        The count per row group id, or ``None`` where the statistics can't tell.
    """
    predicate_leaves = _leaves(predicate)
    physical_schema = metadata.schema.to_arrow_schema()
    columns: Dict[str, Optional[_Column]] = {}
    for name in dict.fromkeys(leaf.column for leaf in predicate_leaves):
        # Only a flat column, one leaf with statistics, is decided.
        try:
            indices = leaf_indices[name]
            arrow_type = physical_schema.field(name).type
            flat = len(indices) == 1 and not pa.types.is_nested(arrow_type)
            columns[name] = (
                _Column(
                    name=name,
                    leaf_index=indices[0],
                    arrow_type=arrow_type,
                    metadata=metadata,
                    row_group_ids=row_group_ids,
                )
                if flat
                else None
            )
        except Exception:
            columns[name] = None
    leaves: Dict[int, _LeafResults] = {}
    for leaf in predicate_leaves:
        column = columns[leaf.column]
        if column is None:
            continue
        try:
            results = _leaf_results(leaf=leaf, column=column)
        except Exception:
            continue
        if results is not None:
            leaves[id(leaf.expr)] = results

    counts: Dict[RowGroupId, Optional[RowCount]] = {}
    for position, rg_id in enumerate(row_group_ids):
        num_rows = metadata.row_group(rg_id).num_rows
        possible = _results(expr=predicate, leaves=leaves, position=position)
        if True not in possible:
            counts[rg_id] = 0
        elif possible == {True}:
            counts[rg_id] = num_rows
        else:
            counts[rg_id] = _count_by_null_column(
                predicate=predicate,
                leaves=leaves,
                columns=columns,
                position=position,
                num_rows=num_rows,
            )
    return counts


def _count_by_null_column(
    predicate: Expr,
    leaves: Dict[int, _LeafResults],
    columns: Dict[str, Optional[_Column]],
    position: int,
    num_rows: int,
) -> Optional[int]:
    """The count from deciding a filter column's non-null and null rows apart.

    Leaves of the other columns keep all their results, nulls included, so each
    part's decision holds whatever those columns hold.
    """
    for name, column in columns.items():
        nulls = None if column is None else column.nulls[position]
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
