"""Rewrites filters that min/max statistics can't skip on into plain comparisons.

PyArrow skips row groups and files for ``x >= 5`` but not for ``(x + 1) >= 6``
or ``s.starts_with("a")``. ``ParquetScanner`` gives listing its filter through
``rewrite_derived_predicates``, which turns those into comparisons on the bare
column that keep exactly the same rows, nulls included. Read tasks filter rows
with the original.
"""

import datetime
import sys
from typing import Optional

import pyarrow as pa
import pyarrow.compute as pc

from ray.data.expressions import (
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    PyArrowComputeUDFExpr,
    UnaryExpr,
    lit,
)
from ray.data.util.expression_utils import _combine_predicate_chain

__all__ = ["rewrite_derived_predicates"]

_MIN_PYTHON_DATE = datetime.date.min
_MAX_PYTHON_DATE = datetime.date.max

_INT64_MIN, _INT64_MAX = -(1 << 63), (1 << 63) - 1
# Ray adds integers in int64, so a sum wraps modulo ``1 << 64``. Each wrap shifts
# the matching ``x`` by a multiple of ``1 << 64`` and gives at most one range.
_INT64_WRAPS = (-(1 << 64), 0, 1 << 64)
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


def rewrite_derived_predicates(expr: Expr, schema: pa.Schema) -> Expr:
    """``expr`` with every shape this module models rewritten, else ``expr``."""
    # Only through ``&``, ``|`` and ``~``, where min/max skipping still composes.
    match expr:
        case BinaryExpr(op=Operation.AND | Operation.OR as op, left=left, right=right):
            if op == Operation.AND and _is_guarded_year_equality(left, right):
                return expr
            left = rewrite_derived_predicates(expr=left, schema=schema)
            right = rewrite_derived_predicates(expr=right, schema=schema)
            return left & right if op == Operation.AND else left | right
        case UnaryExpr(op=Operation.NOT, operand=operand):
            return ~rewrite_derived_predicates(expr=operand, schema=schema)
    for rewrite_leaf in (
        _rewrite_shifted_comparison,
        _rewrite_starts_with,
        _rewrite_year_equality,
    ):
        rewritten = rewrite_leaf(expr=expr, schema=schema)
        if rewritten is not None:
            return rewritten
    return expr


def _outside_python_date_domain(column: ColumnExpr) -> Expr:
    """Dates that Arrow can store but Python's datetime.date can't represent."""
    return (column < lit(_MIN_PYTHON_DATE)) | (column > lit(_MAX_PYTHON_DATE))


def _match_year_equality(expr: Expr) -> Optional[tuple[ColumnExpr, int]]:
    """The column and year in ``d.dt.year() == Y`` or ``Y == d.dt.year()``."""
    match expr:
        case BinaryExpr(op=Operation.EQ, left=udf, right=LiteralExpr(value=year)):
            pass
        case BinaryExpr(op=Operation.EQ, left=LiteralExpr(value=year), right=udf):
            pass
        case _:
            return None
    if type(year) is not int or not datetime.MINYEAR <= year < datetime.MAXYEAR:
        return None
    match udf:
        case PyArrowComputeUDFExpr(pc_func=func, args=[ColumnExpr() as column],) if (
            # pyrefly: ignore[missing-attribute]  # pc functions are runtime-generated.
            func is pc.year
            and not udf.pc_positional
            and not udf.pc_kwargs
            and not udf.kwargs
            and not udf.pc_positional_operands
        ):
            return column, year
    return None


def _is_guarded_year_equality(left: Expr, right: Expr) -> bool:
    """Recognize the fallback so a second pass doesn't expand it again."""
    matched = _match_year_equality(right)
    return matched is not None and left.structurally_equals(
        _outside_python_date_domain(matched[0])
    )


def _rewrite_year_equality(expr: Expr, schema: pa.Schema) -> Optional[Expr]:
    """Rewrites ``d.dt.year() == 2024`` to the date32 range [2024-01-01, 2025-01-01).

    Outside Python's date range Arrow's year can wrap back to 2024. Keep the
    original comparison there so even a negated filter gives exact counts.
    """
    matched = _match_year_equality(expr)
    if matched is None:
        return None
    column, year = matched
    column_type = column.get_type(input_schema=schema)
    if column_type is None or not pa.types.is_date32(column_type):
        return None
    in_year = (column >= lit(datetime.date(year, 1, 1))) & (
        column < lit(datetime.date(year + 1, 1, 1))
    )
    return in_year | (_outside_python_date_domain(column) & expr)


def _rewrite_shifted_comparison(expr: Expr, schema: pa.Schema) -> Optional[Expr]:
    """Rewrites ``(x + c) OP t`` or ``(x - c) OP t`` into ranges of the column ``x``.

    ``c`` and ``t`` are int literals, ``OP`` is ``>=``, ``>``, ``<=``, ``<`` or
    ``==``, and either side of ``+`` and of ``OP`` can hold the literal. Returns
    the ranges of ``x`` whose shifted value passes, as an OR of ``x == v`` and
    ``(x >= low) & (x <= high)`` terms, or ``None`` if ``expr`` isn't this shape.

    For an int64 column ``x``:

    - ``(x + 1) >= 31001`` and ``31001 <= (1 + x)`` both become
      ``(x >= 31000) & (x <= 2**63 - 2)``: ``x + 1`` wraps to ``-2**63`` for
      ``x = 2**63 - 1``, so that ``x`` doesn't pass.
    - ``(x - 1) == 4`` becomes ``x == 5``.
    - ``(x + 1) != 6`` and ``(x * 2) >= 6`` return ``None``.
    """
    match expr:
        case BinaryExpr(
            op=op, left=shifted, right=LiteralExpr(value=target)
        ) if op in _SWAPPED and _is_int64(target):
            pass
        case BinaryExpr(
            op=op, left=LiteralExpr(value=target), right=shifted
        ) if op in _SWAPPED and _is_int64(target):
            op = _SWAPPED[op]
        case _:
            return None
    match shifted:
        case BinaryExpr(
            op=Operation.ADD,
            left=ColumnExpr() as column,
            right=LiteralExpr(value=offset),
        ) if _is_int64(offset):
            pass
        case BinaryExpr(
            op=Operation.ADD,
            left=LiteralExpr(value=offset),
            right=ColumnExpr() as column,
        ) if _is_int64(offset):
            pass
        case BinaryExpr(
            op=Operation.SUB,
            left=ColumnExpr() as column,
            right=LiteralExpr(value=subtrahend),
        ) if _is_int64(subtrahend):
            offset = -subtrahend
        case _:
            return None
    column_type = column.get_type(input_schema=schema)
    # Only these add a Python int in int64 on Arrow and pandas blocks alike.
    if column_type is None or not (
        pa.types.is_signed_integer(column_type)
        or (pa.types.is_unsigned_integer(column_type) and column_type.bit_width < 64)
    ):
        return None
    return _ranges_expr(column=column, offset=offset, op=op, target=target)


def _ranges_expr(
    column: ColumnExpr, offset: int, op: Operation, target: int
) -> Optional[Expr]:
    """The int64 ``x`` where int64 ``x + offset OP target``, or ``None`` if none."""
    ranges = []
    for wrap in _INT64_WRAPS:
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
    """Rewrites ``starts_with(s, p)`` into ``(s >= p) & (s < next(p))``.

    ``s`` is a string column and ``p`` a str. ``next(p)`` is the first string
    after every string that starts with ``p``: ``p`` without its trailing
    U+10FFFF characters, with the last character left bumped by one code point.
    Returns that range, just ``s >= p`` when ``p`` is all U+10FFFF, or ``None``
    if ``expr`` isn't this shape.

    - ``starts_with(s, "ab")`` becomes ``(s >= "ab") & (s < "ac")``.
    - ``starts_with(s, "a" + chr(0x10FFFF))`` becomes
      ``(s >= "a" + chr(0x10FFFF)) & (s < "b")``.
    - ``starts_with(s, chr(0xD7FF))`` becomes
      ``(s >= chr(0xD7FF)) & (s < chr(0xE000))``, skipping the surrogates.
    - ``starts_with(s, "ab", ignore_case=True)`` returns ``None``.
    """
    match expr:
        case PyArrowComputeUDFExpr(
            pc_func=func,
            args=[ColumnExpr() as column],
            pc_positional=[str() as prefix],
            pc_kwargs=kwargs,
        ) if (
            # pyrefly: ignore[missing-attribute]  # pc functions are runtime-generated.
            func is pc.starts_with
            and kwargs in ({}, {"ignore_case": False})
        ):
            pass
        case _:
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
