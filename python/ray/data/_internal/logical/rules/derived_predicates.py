"""Rewrites filters that min/max statistics can't skip on into plain comparisons.

PyArrow skips row groups and files for ``x >= 5`` but not for ``(x + 1) >= 6``
or ``s.starts_with("a")``. This rule rewrites those into comparisons on the bare
column that keep exactly the same rows, nulls included, before pushdown.
"""

import dataclasses
import sys
from typing import List, Optional, Type

import pyarrow as pa
import pyarrow.compute as pc

from ray.data._internal.logical.interfaces import (
    LogicalOperator,
    LogicalPlan,
    Plan,
    Rule,
)
from ray.data._internal.logical.operators import Filter, ReadFiles
from ray.data._internal.logical.rules.predicate_pushdown import PredicatePushdown
from ray.data.expressions import (
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    PyArrowComputeUDFExpr,
    UnaryExpr,
)
from ray.data.util.expression_utils import _combine_predicate_chain

__all__ = ["RewriteDerivedPredicates"]

_INT64_MIN, _INT64_MAX = -(2**63), 2**63 - 1
# Code points UTF-8 can't encode, so no Arrow string holds them.
_SURROGATES = range(0xD800, 0xE000)

# ``t OP x`` is ``x _SWAPPED[OP] t``.
_SWAPPED = {
    Operation.GE: Operation.LE,
    Operation.GT: Operation.LT,
    Operation.LE: Operation.GE,
    Operation.LT: Operation.GT,
    Operation.EQ: Operation.EQ,
}


class RewriteDerivedPredicates(Rule):
    """Rewrites each expression ``Filter`` that reads straight from a V2 read."""

    @classmethod
    def dependents(cls) -> List[Type[Rule]]:
        # Pushdown moves the ``Filter`` into the read, out of this rule's reach.
        return [PredicatePushdown]

    def apply(self, plan: Plan) -> Plan:
        assert isinstance(plan, LogicalPlan)
        dag = plan.dag
        new_dag = dag._apply_transform(transform=self._rewrite_filter)
        if new_dag is dag:
            return plan
        return LogicalPlan(dag=new_dag, context=plan.context)

    @staticmethod
    def _rewrite_filter(op: LogicalOperator) -> LogicalOperator:
        if not (isinstance(op, Filter) and op.predicate_expr is not None):
            return op
        # Only a V2 read casts every block to its schema. A V1 read plans with
        # the first file's types, so a later file's float block breaks the ranges.
        read = op.input_dependencies[0]
        if not isinstance(read, ReadFiles):
            return op
        schema = read.infer_schema()
        if not isinstance(schema, pa.Schema):
            return op
        predicate = _rewrite(expr=op.predicate_expr, schema=schema)
        if predicate is op.predicate_expr:
            return op
        return dataclasses.replace(op, predicate_expr=predicate)


def _rewrite(expr: Expr, schema: pa.Schema) -> Expr:
    """``expr`` with every shape this module models rewritten, else ``expr``."""
    if isinstance(expr, BinaryExpr) and expr.op in (Operation.AND, Operation.OR):
        left = _rewrite(expr=expr.left, schema=schema)
        right = _rewrite(expr=expr.right, schema=schema)
        if left is expr.left and right is expr.right:
            return expr
        return left & right if expr.op == Operation.AND else left | right
    if isinstance(expr, UnaryExpr) and expr.op == Operation.NOT:
        operand = _rewrite(expr=expr.operand, schema=schema)
        return expr if operand is expr.operand else ~operand
    for rewrite_leaf in (_rewrite_shifted_comparison, _rewrite_starts_with):
        rewritten = rewrite_leaf(expr=expr, schema=schema)
        if rewritten is not None:
            return rewritten
    return expr


def _rewrite_shifted_comparison(expr: Expr, schema: pa.Schema) -> Optional[Expr]:
    """``(x + c) OP t`` or ``(x - c) OP t``, either way round, as ranges of ``x``."""
    if not (isinstance(expr, BinaryExpr) and expr.op in _SWAPPED):
        return None
    op, shifted, target = expr.op, expr.left, expr.right
    if isinstance(shifted, LiteralExpr):
        op, shifted, target = _SWAPPED[op], target, shifted
    if not (
        isinstance(target, LiteralExpr)
        and _is_int64(target.value)
        and isinstance(shifted, BinaryExpr)
        and shifted.op in (Operation.ADD, Operation.SUB)
    ):
        return None
    column, literal = shifted.left, shifted.right
    if shifted.op == Operation.ADD and isinstance(column, LiteralExpr):
        column, literal = literal, column
    if not (
        isinstance(column, ColumnExpr)
        and isinstance(literal, LiteralExpr)
        and _is_int64(literal.value)
    ):
        return None
    offset = literal.value if shifted.op == Operation.ADD else -literal.value
    column_type = column.get_type(input_schema=schema)
    # Only these add a Python int in int64 on Arrow and pandas blocks alike.
    if column_type is None or not (
        pa.types.is_signed_integer(column_type)
        or (pa.types.is_unsigned_integer(column_type) and column_type.bit_width < 64)
    ):
        return None
    return _ranges_expr(column=column, offset=offset, op=op, target=target.value)


def _ranges_expr(
    column: ColumnExpr, offset: int, op: Operation, target: int
) -> Optional[Expr]:
    """The int64 ``x`` where int64 ``x + offset OP target``, or ``None`` if none."""
    ranges = []
    # Ray adds in int64 for every integer width, so the sum wraps modulo 2**64
    # and each wrap gives one range of ``x``.
    for wrap in (-(2**64), 0, 2**64):
        low = max(_INT64_MIN, _INT64_MIN + wrap - offset)
        high = min(_INT64_MAX, _INT64_MAX + wrap - offset)
        bound = target - offset + wrap
        if op in (Operation.GE, Operation.GT, Operation.EQ):
            low = max(low, bound + 1 if op == Operation.GT else bound)
        if op in (Operation.LE, Operation.LT, Operation.EQ):
            high = min(high, bound - 1 if op == Operation.LT else bound)
        if low == high:
            ranges.append(column == low)
        elif low < high:
            ranges.append((column >= low) & (column <= high))
    return _combine_predicate_chain(predicates=ranges, op=Operation.OR)


def _rewrite_starts_with(expr: Expr, schema: pa.Schema) -> Optional[Expr]:
    """``starts_with(s, p)`` as ``p <= s < next(p)``."""
    if not (
        isinstance(expr, PyArrowComputeUDFExpr)
        # pyrefly: ignore[missing-attribute]  # pc functions are runtime-generated.
        and expr.pc_func is pc.starts_with
        and isinstance(expr.args[0], ColumnExpr)
        and len(expr.pc_positional) == 1
        and expr.pc_kwargs in ({}, {"ignore_case": False})
    ):
        return None
    column, prefix = expr.args[0], expr.pc_positional[0]
    if not isinstance(prefix, str):
        return None
    column_type = column.get_type(input_schema=schema)
    if not (
        column_type is not None
        and (pa.types.is_string(column_type) or pa.types.is_large_string(column_type))
    ):
        return None
    lower = column >= prefix
    # ``next(p)`` drops trailing max code points and bumps the last one left.
    stem = prefix.rstrip(chr(sys.maxunicode))
    if not stem:
        return lower
    last = ord(stem[-1]) + 1
    if last in _SURROGATES:
        last = _SURROGATES.stop
    return lower & (column < stem[:-1] + chr(last))


def _is_int64(value: object) -> bool:
    """Whether ``value`` is a plain ``int`` in int64; ``bool`` and NumPy ints aren't."""
    return type(value) is int and _INT64_MIN <= value <= _INT64_MAX
