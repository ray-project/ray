"""Rewrite derived predicates into plain column comparisons.

A filter leaf like ``(x + 1) >= 31001`` or ``s.str.starts_with("s0031")``
puts arithmetic or a function call between the reader and the column, so no
reader can prune it with Parquet min/max statistics. This rule rewrites such
leaves while the predicate is still a logical expression, before any reader
sees them, into comparisons on the bare column that keep exactly the same
rows, nulls included. ``PredicatePushdown``, which runs right after, then
pushes the result into the datasource like any plain comparison.
"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, List, Optional, Tuple

import pyarrow as pa
import pyarrow.compute as pc

from ray.data._internal.logical.interfaces import (
    LogicalOperator,
    LogicalPlan,
    Rule,
)
from ray.data._internal.logical.operators import Filter
from ray.data.expressions import (
    BinaryExpr,
    ColumnExpr,
    LiteralExpr,
    Operation,
    PyArrowComputeUDFExpr,
    UnaryExpr,
)

if TYPE_CHECKING:
    from ray.data.expressions import Expr

__all__ = ["DerivePredicates"]

_INT64_MIN = -(1 << 63)
_INT64_MAX = (1 << 63) - 1
_WRAP = 1 << 64

_MAX_UNICODE = 0x10FFFF
# U+D800..U+DFFF are surrogates, which valid strings never contain, so
# lexicographic order jumps from U+D7FF straight to U+E000.
_SURROGATE_START = 0xD800
_AFTER_SURROGATES = 0xE000

# The comparison flips when the derived side moves from one side of the
# comparison to the other: (x + c) >= t and t <= (x + c) span the same rows.
_MIRRORED_OPS = {
    Operation.GE: Operation.LE,
    Operation.GT: Operation.LT,
    Operation.LE: Operation.GE,
    Operation.LT: Operation.GT,
    Operation.EQ: Operation.EQ,
    Operation.NE: Operation.NE,
}

_COMPARISON_OPS = tuple(_MIRRORED_OPS)


class DerivePredicates(Rule):
    """Rewrites a ``Filter``'s derived leaves into plain column comparisons."""

    def apply(self, plan: LogicalPlan) -> LogicalPlan:  # pyrefly: ignore[bad-override]
        def rewrite_filter(op: LogicalOperator) -> LogicalOperator:
            if isinstance(op, Filter) and op.is_expression_based():
                predicate = op.predicate_expr
                assert predicate is not None
                schema = op.input_dependencies[0].infer_schema()
                if isinstance(schema, pa.Schema):
                    rewritten = _rewrite(predicate, schema)
                    if rewritten is not predicate:
                        return replace(op, predicate_expr=rewritten)
            return op

        new_dag = plan.dag._apply_transform(rewrite_filter)
        return LogicalPlan(new_dag, plan.context) if new_dag is not plan.dag else plan


def _rewrite(expr: Expr, schema: pa.Schema) -> Expr:
    """Rewrite ``expr``'s derived leaves; the composition nodes recurse.

    Each leaf rewrite matches exactly the rows its leaf matches, so the
    result also replaces its leaf under ``~``.
    """
    if isinstance(expr, BinaryExpr) and expr.op in (Operation.AND, Operation.OR):
        left = _rewrite(expr.left, schema)
        right = _rewrite(expr.right, schema)
        if left is expr.left and right is expr.right:
            return expr
        return left & right if expr.op == Operation.AND else left | right

    if isinstance(expr, UnaryExpr) and expr.op == Operation.NOT:
        operand = _rewrite(expr.operand, schema)
        return expr if operand is expr.operand else ~operand

    rewritten = _rewrite_comparison(expr, schema)
    if rewritten is not None:
        return rewritten
    rewritten = _rewrite_starts_with(expr, schema)
    if rewritten is not None:
        return rewritten
    return expr


def _rewrite_comparison(expr: Expr, schema: pa.Schema) -> Optional[Expr]:
    """``(x ± c) OP t`` (either comparison side) as the column's int64 ranges.

    Ray evaluates ``x + c`` at int64 width and wraps past the ends, so the
    matching ``x`` are the preimage of the comparison's target range under
    that wrapping addition: at most three int64 ranges, for no wrap, wrapped
    past the max, and wrapped past the min. The bounds stay int64 whatever
    the column's own width: a V1 read without ``schema=`` reports the first
    file's type (say int8) while returning a later int64 file's values
    unchanged, so a bound narrowed to the column's type would drop rows the
    original filter keeps.

    Floats, uint64 columns, NumPy-typed literals, out-of-int64 constants
    and columns the schema does not name are left as they are.
    """
    if not (isinstance(expr, BinaryExpr) and expr.op in _COMPARISON_OPS):
        return None

    split = _split_derived_comparison(expr)
    if split is None:
        return None
    column, offset, op, target = split

    if type(offset) is not int or type(target) is not int:
        return None
    if not _INT64_MIN <= offset <= _INT64_MAX:
        # A constant past int64 has no scalar the original could evaluate,
        # so the leaf stays as it is rather than deciding its rows.
        return None
    if not _INT64_MIN <= target <= _INT64_MAX:
        # Outside int64: the original filter's own evaluation decides, and a
        # bound cannot be represented.
        return None
    if not _computes_in_int64(schema, column):
        return None

    if op == Operation.NE:
        # x + c != t keeps every x except the one congruent to t - c mod 2^64.
        excluded = _wrap64(target - offset)
        return (column < excluded) | (column > excluded)

    bounds = _comparison_range(op, target)
    if bounds is None:
        return None
    return _column_ranges(column, offset, bounds)


def _split_derived_comparison(
    expr: BinaryExpr,
) -> Optional[Tuple[ColumnExpr, int, Operation, int]]:
    """(column, offset, comparison, target) of an ``(x ± c) OP t`` leaf.

    Both comparison sides are accepted, as is the literal on either side of
    the addition. ``offset`` carries the sign: ``x - c`` offsets by ``-c``.
    """
    op = expr.op
    derived, target = expr.left, expr.right
    if isinstance(derived, BinaryExpr) and isinstance(target, LiteralExpr):
        pass
    elif isinstance(target, BinaryExpr) and isinstance(derived, LiteralExpr):
        derived, target = target, derived
        op = _MIRRORED_OPS[op]
    else:
        return None

    if derived.op not in (Operation.ADD, Operation.SUB):
        return None
    if isinstance(derived.left, ColumnExpr) and isinstance(derived.right, LiteralExpr):
        column, literal = derived.left, derived.right
    elif (
        derived.op == Operation.ADD
        and isinstance(derived.left, LiteralExpr)
        and isinstance(derived.right, ColumnExpr)
    ):
        column, literal = derived.right, derived.left
    else:
        return None

    offset = literal.value if derived.op == Operation.ADD else -literal.value
    return column, offset, op, target.value


def _computes_in_int64(schema: pa.Schema, column: ColumnExpr) -> bool:
    """Whether the column's values reach an int64 kernel exactly.

    uint64's mixed-width kernels can narrow instead of promote, so its wrap
    behavior is left unmodeled.
    """
    idx = schema.get_field_index(column.name)
    if idx < 0:
        return False
    t = schema.field(idx).type
    return pa.types.is_signed_integer(t) or (
        pa.types.is_unsigned_integer(t) and t.bit_width < 64
    )


def _comparison_range(op: Operation, target: int) -> Optional[Tuple[int, int]]:
    """The range of derived values the comparison accepts.

    ``None`` when it accepts nothing; the leaf then stays as it is rather
    than being claimed always-false.
    """
    if op == Operation.GE:
        return (target, _INT64_MAX)
    if op == Operation.GT:
        return None if target == _INT64_MAX else (target + 1, _INT64_MAX)
    if op == Operation.LE:
        return (_INT64_MIN, target)
    if op == Operation.LT:
        return None if target == _INT64_MIN else (_INT64_MIN, target - 1)
    assert op == Operation.EQ
    return (target, target)


def _column_ranges(
    column: ColumnExpr, offset: int, bounds: Tuple[int, int]
) -> Optional[Expr]:
    """The disjunction of the x ranges whose wrapping sum spans ``bounds``."""
    lo, hi = bounds
    pieces: List[Expr] = []
    # 0: the sum stays in range; 1: it wraps past the max; -1: past the min.
    for wrapped in (0, 1, -1):
        start = max(lo - offset + wrapped * _WRAP, _INT64_MIN)
        end = min(hi - offset + wrapped * _WRAP, _INT64_MAX)
        if start <= end:
            pieces.append((column >= start) & (column <= end))
    if not pieces:
        return None
    result = pieces[0]
    for piece in pieces[1:]:
        result = result | piece
    return result


def _wrap64(value: int) -> int:
    """The value's signed int64 residue."""
    return ((value + (1 << 63)) % _WRAP) - (1 << 63)


def _rewrite_starts_with(expr: Expr, schema: pa.Schema) -> Optional[Expr]:
    """``col.str.starts_with(p)`` as ``p <= s < next(p)``."""
    if not (
        isinstance(expr, PyArrowComputeUDFExpr)
        and expr.pc_func is pc.starts_with  # pyrefly: ignore[missing-attribute]
        and len(expr.args) == 1
        and isinstance(expr.args[0], ColumnExpr)
        and len(expr.pc_positional) == 1
        and not expr.pc_kwargs
    ):
        return None

    column = expr.args[0]
    prefix = expr.pc_positional[0]
    idx = schema.get_field_index(column.name)
    if not (
        idx >= 0
        and type(prefix) is str
        and (
            pa.types.is_string(schema.field(idx).type)
            or pa.types.is_large_string(schema.field(idx).type)
        )
    ):
        return None

    next_prefix = _next_prefix(prefix)
    if next_prefix is None:
        return None
    return (column >= prefix) & (column < next_prefix)


def _next_prefix(prefix: str) -> Optional[str]:
    """The smallest string greater than every string starting with ``prefix``.

    Drops trailing U+10FFFF characters (nothing exists past them to bump),
    bumps the last remaining character and skips the surrogate range. The
    jump cannot skip a matching string: no valid string contains a
    surrogate, so nothing sorts between U+D7FF and U+E000.
    """
    stripped = prefix.rstrip(chr(_MAX_UNICODE))
    if not stripped:
        return None
    bumped = ord(stripped[-1]) + 1
    if bumped == _SURROGATE_START:
        bumped = _AFTER_SURROGATES
    return stripped[:-1] + chr(bumped)
