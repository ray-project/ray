"""Translate exact, top-level Ray filter conjuncts into Lance SQL."""

import re
from typing import Any, Optional

import numpy as np
import pyarrow as pa

from ray.data.expressions import (
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    UnaryExpr,
)

# Bound SQL generation and planning work, including across repeated pushes.
MAX_GENERATED_SQL_BYTES = 4096
_MAX_IN_VALUES = 64

_COMPARISONS = {
    Operation.EQ: ("=", "="),
    Operation.NE: ("<>", "<>"),
    Operation.LT: ("<", ">"),
    Operation.LE: ("<=", ">="),
    Operation.GT: (">", "<"),
    Operation.GE: (">=", "<="),
}


def _literal(value: Any, dtype: pa.DataType) -> Optional[str]:
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        if type(value) is not str or len(value) > MAX_GENERATED_SQL_BYTES:
            return None
        if re.search(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff]", value):
            return None
        return "'" + value.replace("'", "''") + "'"
    if pa.types.is_boolean(dtype):
        if type(value) is bool:
            return "TRUE" if value else "FALSE"
        return None
    if not pa.types.is_signed_integer(dtype):
        return None
    # np.timedelta64 also inherits from np.integer.
    if isinstance(value, np.integer) and value.dtype.kind in ("i", "u"):
        value = int(value)
    if type(value) is not int:
        return None
    bound = 1 << (dtype.bit_width - 1)
    # Lance parses the magnitude of -2**63 as a float before negation.
    if value == -(1 << 63) or not -bound <= value < bound:
        return None
    return str(value)


def _in_literal_type(value: Any) -> type:
    # Arrow accepts Python and NumPy signed integers together. Mixed signed
    # and unsigned NumPy types can fail when Ray builds the value set.
    if isinstance(value, np.integer) and value.dtype.kind == "i":
        return int
    return type(value)


def _field(expr: Expr, schema: pa.Schema) -> Optional[pa.Field]:
    if not isinstance(expr, ColumnExpr) or not re.fullmatch(
        "[A-Za-z_][A-Za-z0-9_]*", expr.name
    ):
        return None
    index = schema.get_field_index(expr.name)
    return schema.field(index) if index >= 0 else None


def translate_lance_predicate(expr: Expr, schema: pa.Schema) -> Optional[str]:
    """Return SQL only when it selects exactly the same rows as this conjunct."""
    if isinstance(expr, UnaryExpr) and expr.op in (
        Operation.IS_NULL,
        Operation.IS_NOT_NULL,
    ):
        field = _field(expr.operand, schema)
        if field is None or not (
            pa.types.is_integer(field.type)
            or pa.types.is_floating(field.type)
            or pa.types.is_boolean(field.type)
            or pa.types.is_string(field.type)
            or pa.types.is_large_string(field.type)
        ):
            return None
        op = "IS NULL" if expr.op == Operation.IS_NULL else "IS NOT NULL"
        return f"`{field.name}` {op}"

    if not isinstance(expr, BinaryExpr):
        return None
    left, right = expr.left, expr.right
    reverse = isinstance(left, LiteralExpr) and expr.op in _COMPARISONS
    if reverse:
        left, right = right, left
    field = _field(left, schema)
    if field is None or not isinstance(right, LiteralExpr):
        return None
    value = right.value
    if expr.op == Operation.IN:
        # Only positive membership in a filter: NULL in the set has different
        # semantics in Arrow and SQL. Do not push a subset of the values.
        if not isinstance(value, list) or not 0 < len(value) <= _MAX_IN_VALUES:
            return None
        items = []
        first_type = _in_literal_type(value[0])
        for item in value:
            if _in_literal_type(item) is not first_type:
                return None
            sql = _literal(item, field.type)
            if sql is None:
                return None
            items.append(sql)
        return f"`{field.name}` IN ({', '.join(items)})"

    if expr.op not in _COMPARISONS:
        return None
    if not pa.types.is_signed_integer(field.type) and expr.op not in (
        Operation.EQ,
        Operation.NE,
    ):
        return None
    # Integral floats compare exactly against integers below 2**53. Keep
    # floating-point columns in Ray: Lance orders NaNs differently.
    if type(value) is float and value.is_integer() and abs(value) < 2**53:
        value = int(value)
    sql = _literal(value, field.type)
    if sql is None:
        return None
    op = _COMPARISONS[expr.op][int(reverse)]
    return f"`{field.name}` {op} {sql}"
