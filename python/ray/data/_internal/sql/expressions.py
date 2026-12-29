"""Translate sqlglot scalar expressions into Ray Data expressions."""

from typing import Any, Callable, Dict, Iterable, Optional, Tuple, Type

import pyarrow as pa
import pyarrow.compute as pc
from sqlglot import exp

from ray.data.datatype import DataType
from ray.data.expressions import Expr, LiteralExpr, UDFExpr, lit

DIALECT = "duckdb"

# Called on every node before it's translated. Returns the expression for a
# node the caller binds itself, such as a column reference, or None.
Resolver = Callable[[exp.Expr], Optional[Expr]]

_CAST_TYPES = {
    exp.DataType.Type.TINYINT: pa.int8(),
    exp.DataType.Type.SMALLINT: pa.int16(),
    exp.DataType.Type.INT: pa.int32(),
    exp.DataType.Type.BIGINT: pa.int64(),
    exp.DataType.Type.FLOAT: pa.float32(),
    exp.DataType.Type.DOUBLE: pa.float64(),
    exp.DataType.Type.BOOLEAN: pa.bool_(),
    # DuckDB's VARCHAR, which ignores a length.
    exp.DataType.Type.TEXT: pa.string(),
    exp.DataType.Type.DATE: pa.date32(),
    # DuckDB's TIMESTAMP, which has no time zone.
    exp.DataType.Type.TIMESTAMPNTZ: pa.timestamp("us"),
}

# Date and time parts, for both `YEAR(x)` and `EXTRACT(year FROM x)`.
_DATE_PARTS: Dict[str, Callable[[Expr], Expr]] = {
    "year": lambda e: e.dt.year(),
    "month": lambda e: e.dt.month(),
    "day": lambda e: e.dt.day(),
    "hour": lambda e: e.dt.hour(),
    "minute": lambda e: e.dt.minute(),
    "second": lambda e: e.dt.second(),
}


def unsupported(node: exp.Expr) -> NotImplementedError:
    return NotImplementedError(
        f"Ray Data SQL doesn't support `{node.sql(dialect=DIALECT)}`."
    )


def check_args(node: exp.Expr, allowed: Iterable[str]) -> None:
    """Raise if ``node`` sets an argument other than ``allowed``."""
    if any(value and key not in allowed for key, value in node.args.items()):
        raise unsupported(node)


def literal_value(node: exp.Expr) -> Any:
    """Return the Python value of a literal, or raise if ``node`` isn't one."""
    expr = to_expr(node, lambda _: None)
    if not isinstance(expr, LiteralExpr):
        raise unsupported(node)
    return expr.value


def _literal(node: exp.Literal) -> Expr:
    if node.is_string:
        return lit(node.this)
    if node.is_int:
        return lit(int(node.this))
    return lit(float(node.this))


def _neg(node: exp.Neg, t: Callable[[exp.Expr], Expr]) -> Expr:
    value = t(node.this)
    if isinstance(value, LiteralExpr) and isinstance(value.value, (int, float)):
        return lit(-value.value)
    return value.negate()


def _is(node: exp.Is, t: Callable[[exp.Expr], Expr]) -> Expr:
    if not isinstance(node.expression, exp.Null):
        raise unsupported(node)
    return t(node.this).is_null()


def _in(node: exp.In, t: Callable[[exp.Expr], Expr]) -> Expr:
    values = [literal_value(value) for value in node.expressions]
    if not values or any(value is None for value in values):
        raise unsupported(node)
    value = t(node.this)
    # `is_in` returns false for a null input, where SQL returns null; the two
    # differ under NOT. `is_null() & (value == value)` is null for a null
    # input and false otherwise, so OR-ing it in gives SQL's result.
    return value.is_in(values) | (value.is_null() & (value == value))


def _like(node: exp.Expr, t: Callable[[exp.Expr], Expr]) -> Expr:
    pattern = literal_value(node.expression)
    if not isinstance(pattern, str):
        raise unsupported(node)
    return t(node.this).str.match(pattern, ignore_case=isinstance(node, exp.ILike))


def _trim(node: exp.Trim, t: Callable[[exp.Expr], Expr]) -> Expr:
    # Like DuckDB, trim only spaces unless the query names the characters.
    characters = " "
    if node.expression is not None:
        characters = literal_value(node.expression)
        if not isinstance(characters, str):
            raise unsupported(node)
    value = t(node.this).str
    position = node.args.get("position")
    if position == "LEADING":
        return value.lstrip(characters)
    if position == "TRAILING":
        return value.rstrip(characters)
    return value.strip(characters)


def _substring(node: exp.Substring, t: Callable[[exp.Expr], Expr]) -> Expr:
    start = literal_value(node.args["start"])
    length = node.args.get("length")
    length = None if length is None else literal_value(length)
    if not isinstance(start, int) or start < 1:
        raise unsupported(node)
    if length is None:
        return t(node.this).str.slice(start - 1)
    if not isinstance(length, int) or length < 0:
        raise unsupported(node)
    return t(node.this).str.slice(start - 1, start - 1 + length)


def _replace(node: exp.Replace, t: Callable[[exp.Expr], Expr]) -> Expr:
    pattern = literal_value(node.expression)
    replacement = literal_value(node.args["replacement"])
    if not isinstance(pattern, str) or not isinstance(replacement, str):
        raise unsupported(node)
    return t(node.this).str.replace(pattern, replacement)


def _extract(node: exp.Extract, t: Callable[[exp.Expr], Expr]) -> Expr:
    part = _DATE_PARTS.get(node.name.lower())
    if part is None:
        raise unsupported(node)
    return part(t(node.expression))


def _cast_to(value: Expr, arrow_type: pa.DataType) -> Expr:
    if isinstance(value, LiteralExpr):
        # Cast a constant, such as the string in `DATE '2024-01-01'`, now.
        try:
            return lit(pc.cast(pa.scalar(value.value), arrow_type).as_py())
        except pa.ArrowException as e:
            raise ValueError(f"Can't cast {value.value!r} to {arrow_type}: {e}")
    return value.cast(DataType.from_arrow(arrow_type))


def _cast(node: exp.Cast, t: Callable[[exp.Expr], Expr]) -> Expr:
    to = node.args["to"]
    arrow_type = _CAST_TYPES.get(to.this)
    if arrow_type is None or to.expressions:
        raise unsupported(node)
    return _cast_to(t(node.this), arrow_type)


def _concat(node: exp.DPipe, t: Callable[[exp.Expr], Expr]) -> Expr:
    # DuckDB's `||` converts its operands to strings first.
    return _cast_to(t(node.this), pa.string()) + _cast_to(
        t(node.expression), pa.string()
    )


def _power(node: exp.Pow, t: Callable[[exp.Expr], Expr]) -> Expr:
    exponent = literal_value(node.expression)
    if not isinstance(exponent, (int, float)):
        raise unsupported(node)
    return t(node.this).power(exponent)


_Translation = Tuple[
    Tuple[str, ...],
    Callable[[Any, Callable[[exp.Expr], Expr]], Expr],
]


def _binary(op: Callable[[Expr, Expr], Expr]) -> _Translation:
    return (
        ("this", "expression"),
        lambda node, t: op(t(node.this), t(node.expression)),
    )


def _unary(op: Callable[[Expr], Expr]) -> _Translation:
    return (("this",), lambda node, t: op(t(node.this)))


# Each node type maps to the arguments it may set and its translation. A node
# that sets any other argument, such as `BETWEEN SYMMETRIC`, is unsupported.
_TRANSLATIONS: Dict[Type[exp.Expr], _Translation] = {
    exp.Literal: (("this", "is_string"), lambda node, t: _literal(node)),
    exp.Boolean: (("this",), lambda node, t: lit(bool(node.this))),
    exp.Null: ((), lambda node, t: lit(None)),
    exp.Paren: _unary(lambda e: e),
    exp.Neg: (("this",), _neg),
    exp.Add: _binary(lambda a, b: a + b),
    exp.Sub: _binary(lambda a, b: a - b),
    exp.Mul: _binary(lambda a, b: a * b),
    exp.Div: _binary(lambda a, b: a / b),
    exp.IntDiv: _binary(lambda a, b: a // b),
    exp.Mod: _binary(lambda a, b: a % b),
    exp.Pow: (("this", "expression"), _power),
    exp.EQ: _binary(lambda a, b: a == b),
    exp.NEQ: _binary(lambda a, b: a != b),
    exp.GT: _binary(lambda a, b: a > b),
    exp.GTE: _binary(lambda a, b: a >= b),
    exp.LT: _binary(lambda a, b: a < b),
    exp.LTE: _binary(lambda a, b: a <= b),
    exp.And: _binary(lambda a, b: a & b),
    exp.Or: _binary(lambda a, b: a | b),
    exp.Not: _unary(lambda e: ~e),
    exp.Is: (("this", "expression"), _is),
    exp.In: (("this", "expressions"), _in),
    exp.Between: (
        ("this", "low", "high"),
        lambda node, t: (t(node.this) >= t(node.args["low"]))
        & (t(node.this) <= t(node.args["high"])),
    ),
    exp.Like: (("this", "expression", "negate"), _like),
    exp.ILike: (("this", "expression", "negate"), _like),
    exp.DPipe: (("this", "expression", "safe"), _concat),
    exp.Cast: (("this", "to"), _cast),
    exp.Upper: _unary(lambda e: e.str.upper()),
    exp.Lower: _unary(lambda e: e.str.lower()),
    exp.Length: _unary(lambda e: e.str.len()),
    exp.Trim: (("this", "expression", "position"), _trim),
    exp.Substring: (("this", "start", "length"), _substring),
    exp.Replace: (("this", "expression", "replacement"), _replace),
    exp.Abs: _unary(lambda e: e.abs()),
    exp.Ceil: _unary(lambda e: e.ceil()),
    exp.Floor: _unary(lambda e: e.floor()),
    exp.Ln: _unary(lambda e: e.ln()),
    exp.Exp: _unary(lambda e: e.exp()),
    exp.Year: _unary(_DATE_PARTS["year"]),
    exp.Month: _unary(_DATE_PARTS["month"]),
    exp.Day: _unary(_DATE_PARTS["day"]),
    exp.DayOfMonth: _unary(_DATE_PARTS["day"]),
    exp.Hour: _unary(_DATE_PARTS["hour"]),
    exp.Minute: _unary(_DATE_PARTS["minute"]),
    exp.Second: _unary(_DATE_PARTS["second"]),
    exp.Extract: (("this", "expression"), _extract),
}


def to_expr(node: exp.Expr, resolve: Resolver) -> Expr:
    """Translate a sqlglot scalar expression into a Ray Data expression.

    Args:
        node: The sqlglot expression.
        resolve: Gets the first look at every node, and returns the expression
            for a node the caller binds itself, such as a column reference, or
            None.

    Returns:
        The equivalent Ray Data expression.

    Raises:
        NotImplementedError: If the expression uses SQL that Ray Data can't
            translate.
    """
    resolved = resolve(node)
    if resolved is not None:
        return resolved
    translation = _TRANSLATIONS.get(type(node))
    if translation is None:
        raise unsupported(node)
    allowed, translate = translation
    check_args(node, allowed)
    expr = translate(node, lambda child: to_expr(child, resolve))
    if isinstance(expr, UDFExpr) and all(
        isinstance(arg, LiteralExpr) for arg in expr.args
    ):
        # Ray Data applies functions to columns, not to constants alone.
        raise unsupported(node)
    return ~expr if node.args.get("negate") else expr
