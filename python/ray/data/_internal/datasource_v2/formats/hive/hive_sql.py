"""Translate safe Hive table identifiers and filter predicates."""

import re
from typing import AbstractSet, Optional

import pyarrow as pa

from ray.data.expressions import (
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    UnaryExpr,
)

_COMPARISONS = {
    Operation.EQ: ("=", Operation.EQ),
    Operation.NE: ("<>", Operation.NE),
    Operation.LT: ("<", Operation.GT),
    Operation.LE: ("<=", Operation.GE),
    Operation.GT: (">", Operation.LT),
    Operation.GE: (">=", Operation.LE),
}


def quote_identifier(name: str) -> str:
    """Quote a literal name in Hive's default quoted-identifier mode."""
    if not name or "\0" in name:
        raise ValueError("HiveServer2 column identifier is invalid")
    return "`" + name.replace("`", "``") + "`"


def filter_sql(
    expr: Expr, schema: pa.Schema, string_columns: AbstractSet[str]
) -> Optional[str]:
    """Translate a complete predicate, or return None if any part is unsupported."""
    if isinstance(expr, BinaryExpr) and expr.op in (Operation.AND, Operation.OR):
        left = filter_sql(expr.left, schema, string_columns)
        right = filter_sql(expr.right, schema, string_columns)
        if left is not None and right is not None:
            operator = "AND" if expr.op == Operation.AND else "OR"
            return f"({left} {operator} {right})"
        return None
    if isinstance(expr, UnaryExpr):
        if expr.op == Operation.NOT:
            operand = filter_sql(expr.operand, schema, string_columns)
            return f"(NOT {operand})" if operand is not None else None
        if expr.op in (Operation.IS_NULL, Operation.IS_NOT_NULL):
            column = expr.operand
            if isinstance(column, ColumnExpr) and _safe_column(column.name, schema):
                operator = "IS NULL" if expr.op == Operation.IS_NULL else "IS NOT NULL"
                return f"({quote_identifier(column.name)} {operator})"
        return None
    if not isinstance(expr, BinaryExpr) or expr.op not in _COMPARISONS:
        return None
    column, literal, op = expr.left, expr.right, expr.op
    if isinstance(column, LiteralExpr) and isinstance(literal, ColumnExpr):
        column, literal, op = literal, column, _COMPARISONS[op][1]
    if not isinstance(column, ColumnExpr) or not isinstance(literal, LiteralExpr):
        return None
    if not _safe_column(column.name, schema):
        return None
    field_type = schema.field(column.name).type
    if pa.types.is_signed_integer(field_type) and type(literal.value) is int:
        bits = field_type.bit_width
        if not -(1 << (bits - 1)) <= literal.value < (1 << (bits - 1)):
            return None
        hive_type = {8: "TINYINT", 16: "SMALLINT", 32: "INT", 64: "BIGINT"}[bits]
        value = f"CAST('{literal.value}' AS {hive_type})"
    elif (
        op == Operation.EQ
        and column.name in string_columns
        and type(literal.value) is str
    ):
        value = _string_literal(literal.value)
        if value is None:
            return None
    else:
        return None
    return f"({quote_identifier(column.name)} {_COMPARISONS[op][0]} {value})"


def _safe_column(name: str, schema: pa.Schema) -> bool:
    # In Hive's quoted-identifiers=none mode a quoted name is a regex.
    return bool(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name)) and name in schema.names


def _string_literal(value: str) -> Optional[str]:
    # Hive substitutes variables before parsing SQL, even inside strings.
    if "${" in value or re.search(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff]", value):
        return None
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
