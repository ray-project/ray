"""Which parts of a Ray filter an Iceberg read can take, and in what form.

A pushed predicate is split at its top-level ``&`` and each part goes to one of
three places (``split_predicate``):

- ``scan``: PyIceberg plans files with it and ``ArrowScan`` filters rows with it.
- ``after_read``: PyIceberg plans files with it, and the reader applies it with
  Ray's own evaluator after ``ArrowScan``. These are the float parts that
  ``is_statistics_safe`` rejects, like ``~(col("f") < 1.0)``: Iceberg's file
  bounds and PyArrow's row-group statistics both leave NaN out, so either can
  drop a NaN row Ray keeps. For planning, ``to_iceberg_filter`` adds
  ``| is_nan(f)``, so Iceberg's NaN counts still prune files exactly (a count
  of 0 skips the file; 1 or a missing count reads it). PyArrow has no such
  count, so ``ArrowScan`` never sees these parts.
- ``residual``: parts Iceberg can't express (``col("x") * 2 > 10``) or bind
  (``col("id") >= 1.5`` on a ``long``). A ``Filter`` above the read keeps them.

Three more cases follow from how PyIceberg binds a literal to a column's type:

- A literal outside the column's type (``col("i") < 2**40`` on an ``int``)
  binds to always-true or always-false, which keeps null rows or drops ``inf``.
  The part stays ``residual``.
- A literal the column can't hold exactly (``0.105`` on ``decimal(10, 2)``,
  ``0.1`` on a 32-bit ``float``, a datetime on a ``date``) is rounded to the
  column's type, while Ray's comparisons widen the column. Such a comparison
  is sent with the column values on either side of the literal, checked with
  Ray's evaluator (``_ExactLiteralVisitor``).
- A column whose type was widened holds files of the old type, and PyIceberg
  keeps their null rows for ``!=`` when the literal only fits the new type.
  Planning still never drops a matching file, so the part goes to
  ``after_read``. Before PyIceberg 0.12 planning such a part fails, so there it
  stays ``residual``.

Not handled: a file added with ``add_files`` can store a column at a narrower
type with no schema change, and ``ArrowScan`` then answers a literal outside
that type (``col("a") < 2**40`` on an int32 file) as PyIceberg does.

Null rows: Ray's ``is_in`` never returns null, so ``~col("x").is_in([1])``
keeps rows where ``x`` is null. PyIceberg plans a one-value ``NotIn`` as
``NotEqualTo``, which drops them, so a negated ``is_in`` on a column is sent as
``not_in(...) | is_null(...)``. Any other part that negates an ``is_in`` stays
residual. For a file that lacks a column (added after the file was written),
PyIceberg evaluates the filter once with the column as ``None`` in plain
Python, where ``None != v`` is true and keeps the whole file. So every ``~`` is
pushed down to the comparisons (``rewrite_not``) and each ``x != v`` is sent as
``x != v & is_not_null(x)``, false on null as Ray's ``!=`` is.

Splitting is deterministic, so the scanner (which builds the reader) and the
indexer (which plans files) each split the same accepted predicate and agree.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Iterator, List, Optional, Set, Tuple

from ray.data._internal.datasource_v2.common.pushdown_utils import is_statistics_safe
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
    _IcebergExpressionVisitor,
)
from ray.data._internal.planner.plan_expression.expression_visitors import (
    _ColumnSubstitutionVisitor,
    get_column_references,
)
from ray.data.expressions import (
    AliasExpr,
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    UnaryExpr,
    col,
)
from ray.data.util.expression_utils import _flatten_and_split_predicate_chain

if TYPE_CHECKING:
    from pyiceberg.expressions import BooleanExpression
    from pyiceberg.schema import Schema
    from pyiceberg.table.metadata import TableMetadata

# The first PyIceberg that plans a filter on a column widened after its files
# were written; earlier ones fail decoding the old files' bounds.
_MIN_PYICEBERG_PLANNING_WIDENED_COLUMNS = "0.12.0"


@dataclass(frozen=True)
class IcebergFilterParts:
    """A Ray predicate's ``&`` parts, grouped by where each one runs."""

    scan: List[Expr]
    after_read: List[Expr]
    residual: List[Expr]


def split_predicate(
    predicate: Expr, *, table_metadata: "TableMetadata", case_sensitive: bool
) -> IcebergFilterParts:
    """Split ``predicate`` at its top-level ``&``; see the module docstring.

    Args:
        predicate: The Ray predicate offered to the scan.
        table_metadata: The table's metadata; the filter binds to its schema.
        case_sensitive: Whether column names match case-sensitively.

    Returns:
        The parts, grouped by where each one runs.
    """
    # An alias never changes a value, and the checks below don't look inside one.
    predicate = _AliasRemover().visit(predicate)
    schema = table_metadata.schema()
    float_columns = _float_column_names(schema)
    widened_columns = _widened_column_names(table_metadata, case_sensitive)
    parts = IcebergFilterParts(scan=[], after_read=[], residual=[])
    for part in _flatten_and_split_predicate_chain(predicate, Operation.AND):
        names = set(get_column_references(part))
        if not case_sensitive:
            names = {name.lower() for name in names}
        if _translate(part, schema=schema, case_sensitive=case_sensitive) is None:
            parts.residual.append(part)
        elif names & widened_columns:
            if _plans_widened_columns():
                parts.after_read.append(part)
            else:
                parts.residual.append(part)
        elif is_statistics_safe(predicate=part, float_columns=float_columns):
            parts.scan.append(part)
        else:
            parts.after_read.append(part)
    return parts


def to_iceberg_filter(
    row_filter: "BooleanExpression",
    parts: List[Expr],
    *,
    schema: "Schema",
    case_sensitive: bool,
    nan_safe: bool = False,
) -> "BooleanExpression":
    """AND ``parts`` into ``row_filter``, in Iceberg form.

    Args:
        row_filter: ``read_iceberg``'s own filter.
        parts: Parts ``split_predicate`` put in ``scan`` or ``after_read``.
        schema: The table schema the filter binds to.
        case_sensitive: Whether column names match case-sensitively.
        nan_safe: Add ``| is_nan(f)`` for each float column a part names, so
            planning keeps the NaN rows Ray keeps.

    Returns:
        The combined Iceberg filter.
    """
    from pyiceberg.expressions import And, IsNaN, Or, Reference

    float_columns = _float_column_names(schema)
    combined = row_filter
    for part in parts:
        translated = _translate(part, schema=schema, case_sensitive=case_sensitive)
        assert translated is not None, f"{part} has no Iceberg form"
        if nan_safe:
            for name in sorted(float_columns & set(get_column_references(part))):
                translated = Or(translated, IsNaN(term=Reference(name)))
        combined = And(combined, translated)
    return combined


def _translate(
    part: Expr, *, schema: "Schema", case_sensitive: bool
) -> Optional["BooleanExpression"]:
    """``part`` in Iceberg form, or ``None`` if it has none or doesn't bind."""
    from pyiceberg.expressions import BooleanExpression, IsNull, NotIn, Or, Reference
    from pyiceberg.expressions.visitors import bind, rewrite_not

    try:
        negated_in = _negated_column_in(part)
        if negated_in is not None:
            name, values = negated_in
            field_type = schema.find_field(name, case_sensitive).field_type
            if isinstance(field_type, _rounded_types()):
                values = _column_in_values(values, field_type=field_type)
            translated = Or(
                NotIn(term=Reference(name), values=set(values)),
                IsNull(term=Reference(name)),
            )
        elif _negates_in(part):
            return None
        else:
            translated = _ExactLiteralVisitor(
                schema=schema, case_sensitive=case_sensitive
            ).visit(part)
            if not isinstance(translated, BooleanExpression):
                # A bare column like ``col("is_valid")`` is a term, not a filter.
                return None
            # Scan parts hold no ``~`` over a float column (``is_statistics_safe``),
            # so no inverted comparison changes how NaN compares.
            translated = _not_equal_drops_nulls(rewrite_not(translated))
        bind(schema, translated, case_sensitive=case_sensitive)
        if _has_out_of_range_literal(
            part, schema=schema, case_sensitive=case_sensitive
        ):
            return None
    except (ValueError, TypeError):
        # PyIceberg can't build or bind it (arithmetic, a NaN literal, a float
        # literal on an int column), or would compare a literal unlike Ray.
        # The part stays with Ray.
        return None
    return translated


class _AliasRemover(_ColumnSubstitutionVisitor):
    """Rebuilds an expression without its aliases."""

    def __init__(self):
        super().__init__({})

    def visit_alias(self, expr: AliasExpr) -> Expr:
        return self.visit(expr.expr)


def _rounded_types() -> Tuple[type, ...]:
    """Column types PyIceberg may round a literal to: decimal, 32-bit float, date."""
    from pyiceberg.types import DateType, DecimalType, FloatType

    return (DateType, DecimalType, FloatType)


# Comparisons whose literal PyIceberg rounds to the column's type.
_COMPARED = {
    Operation.LT,
    Operation.LE,
    Operation.GT,
    Operation.GE,
    Operation.EQ,
    Operation.NE,
    Operation.IN,
    Operation.NOT_IN,
}


class _ExactLiteralVisitor(_IcebergExpressionVisitor):
    """Translates a part so each literal compares with its column as in Ray.

    PyIceberg rounds a literal to the column's type before comparing (``0.105``
    on ``decimal(10, 2)`` becomes ``0.10``), while Ray's comparisons widen the
    column. So a comparison with a literal the column can't hold is sent with
    the column values on either side of it: ``x < 0.105`` as ``x <= 0.10``. Ray's
    ``is_in`` does round the values to the column's type, so an ``is_in`` is sent
    with the rounded values if PyIceberg rounds each the same way. Otherwise it
    raises ``ValueError`` and the part stays with Ray.

    Every literal sent is one the column holds exactly, because PyIceberg prunes
    files with a ``float`` literal unrounded but filters rows with it rounded.
    """

    def __init__(self, *, schema: "Schema", case_sensitive: bool):
        super().__init__()
        self._schema = schema
        self._case_sensitive = case_sensitive

    def visit_binary(self, expr: BinaryExpr) -> "BooleanExpression":
        from pyiceberg.expressions import (
            And,
            GreaterThanOrEqual,
            LessThanOrEqual,
            Or,
            Reference,
        )

        if not (
            expr.op in _COMPARED
            and isinstance(expr.left, ColumnExpr)
            and isinstance(expr.right, LiteralExpr)
        ):
            return super().visit_binary(expr)
        name = expr.left.name
        field_type = self._schema.find_field(name, self._case_sensitive).field_type
        if not isinstance(field_type, _rounded_types()):
            return super().visit_binary(expr)
        if expr.op in (Operation.IN, Operation.NOT_IN):
            values = _column_in_values(expr.right.value, field_type=field_type)
            return super().visit_binary(
                BinaryExpr(expr.op, expr.left, LiteralExpr(values))
            )
        low, high = _column_values_around(expr.right.value, field_type=field_type)
        if low == high:
            return super().visit_binary(
                BinaryExpr(expr.op, expr.left, LiteralExpr(low))
            )
        at_most = LessThanOrEqual(term=Reference(name), value=low)
        at_least = GreaterThanOrEqual(term=Reference(name), value=high)
        if expr.op in (Operation.LT, Operation.LE):
            return at_most
        if expr.op in (Operation.GT, Operation.GE):
            return at_least
        # No column value equals the literal: ``==`` is never true, ``!=`` is
        # true unless the value is null.
        if expr.op == Operation.EQ:
            return And(left=at_most, right=at_least)
        return Or(left=at_most, right=at_least)


def _column_values_around(value: Any, *, field_type: Any) -> Tuple[Any, Any]:
    """The column values just below and above ``value`` by Ray's comparisons.

    Both are PyIceberg's rounding of ``value`` when the column holds it exactly.
    Raises ``ValueError`` if Ray's comparisons don't place ``value`` that way.
    """
    nearest = _rounded(value, field_type=field_type)
    try:
        values = [
            _step(nearest, field_type=field_type, direction=-1),
            nearest,
            _step(nearest, field_type=field_type, direction=1),
        ]
    except OverflowError as e:
        raise ValueError(f"No column value next to {nearest!r}") from e
    below = _ray_mask(col("v") < value, values=values, field_type=field_type)
    equal = _ray_mask(col("v") == value, values=values, field_type=field_type)
    if below == [True, False, False] and equal == [False, True, False]:
        return nearest, nearest
    if below == [True, True, False] and equal == [False, False, False]:
        return nearest, values[2]
    if below == [True, False, False] and equal == [False, False, False]:
        return values[0], nearest
    raise ValueError(f"Ray doesn't order {value!r} among {field_type} values")


def _column_in_values(values: List[Any], *, field_type: Any) -> List[Any]:
    """``values`` rounded to ``field_type``.

    Raises ``ValueError`` unless Ray's ``is_in`` rounds each value the same way.
    """
    rounded_values = []
    for value in values:
        rounded = None if value is None else _rounded(value, field_type=field_type)
        if value is not None and _ray_mask(
            col("v").is_in([value]), values=[rounded], field_type=field_type
        ) != [True]:
            raise ValueError(f"PyIceberg rounds {value!r} unlike Ray's is_in")
        rounded_values.append(rounded)
    return rounded_values


def _rounded(value: Any, *, field_type: Any) -> Any:
    """``value`` converted to ``field_type`` as PyIceberg converts a literal."""
    import pyarrow as pa
    from pyiceberg.expressions.literals import literal
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    converted = literal(value).to(field_type).value
    return pa.scalar(converted, schema_to_pyarrow(field_type)).as_py()


def _step(value: Any, *, field_type: Any, direction: int) -> Any:
    """The next value of ``field_type`` after ``value``, up or down (``direction`` 1 or -1)."""
    import datetime
    import decimal

    import numpy as np
    from pyiceberg.types import DateType, DecimalType

    if isinstance(field_type, DecimalType):
        unit = decimal.Decimal(direction).scaleb(-field_type.scale)
        return decimal.Context(prec=80).add(value, unit)
    if isinstance(field_type, DateType):
        return value + datetime.timedelta(days=direction)
    return float(np.nextafter(np.float32(value), np.float32(direction * np.inf)))


def _ray_mask(expr: Expr, *, values: List[Any], field_type: Any) -> List[Any]:
    """Ray's ``expr`` over a column ``v`` of ``field_type`` holding ``values``."""
    import pyarrow as pa
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    from ray.data._internal.planner.plan_expression.expression_evaluator import (
        eval_expr,
    )

    try:
        table = pa.table({"v": pa.array(values, schema_to_pyarrow(field_type))})
        return eval_expr(expr, table).to_pylist()
    except pa.ArrowException as e:
        raise ValueError(str(e)) from e


def _not_equal_drops_nulls(expr: "BooleanExpression") -> "BooleanExpression":
    """``expr`` with each ``x != v`` false where ``x`` is null; ``expr`` has no ``~``."""
    from pyiceberg.expressions import And, NotEqualTo, NotNull, Or

    if isinstance(expr, (And, Or)):
        return type(expr)(
            left=_not_equal_drops_nulls(expr.left),
            right=_not_equal_drops_nulls(expr.right),
        )
    if isinstance(expr, NotEqualTo):
        return And(left=expr, right=NotNull(term=expr.term))
    return expr


def _has_out_of_range_literal(
    part: Expr, *, schema: "Schema", case_sensitive: bool
) -> bool:
    """Whether ``part`` compares a column with a literal its type can't hold."""
    from pyiceberg.expressions.literals import AboveMax, BelowMin, literal

    for node, _ in _walk(part, under_not=False):
        if not isinstance(node, BinaryExpr):
            continue
        for column, value in ((node.left, node.right), (node.right, node.left)):
            if not (isinstance(column, ColumnExpr) and isinstance(value, LiteralExpr)):
                continue
            field_type = schema.find_field(column.name, case_sensitive).field_type
            values = value.value if isinstance(value.value, list) else [value.value]
            for item in values:
                if item is None:
                    continue
                # Raises for ``is_in([0, 0.0])`` on an int column, which
                # binds as the set ``{0}``; ``_translate`` catches it.
                if isinstance(literal(item).to(field_type), (AboveMax, BelowMin)):
                    return True
    return False


def _widened_column_names(
    table_metadata: "TableMetadata", case_sensitive: bool
) -> Set[str]:
    """The current columns that had another type in an earlier schema."""
    current = {field.field_id: field for field in table_metadata.schema().columns}
    widened = set()
    for schema in table_metadata.schemas:
        for old in schema.columns:
            field = current.get(old.field_id)
            if field is not None and old.field_type != field.field_type:
                widened.add(field.name if case_sensitive else field.name.lower())
    return widened


def _plans_widened_columns() -> bool:
    import pyiceberg
    from packaging.version import parse

    return parse(pyiceberg.__version__) >= parse(
        _MIN_PYICEBERG_PLANNING_WIDENED_COLUMNS
    )


def _negated_column_in(part: Expr) -> Optional[Tuple[str, List[Any]]]:
    """``(name, values)`` if ``part`` is ``col.not_in([...])`` or ``~col.is_in([...])``."""
    if isinstance(part, UnaryExpr) and part.op == Operation.NOT:
        inner = part.operand
        if not (isinstance(inner, BinaryExpr) and inner.op == Operation.IN):
            return None
    elif isinstance(part, BinaryExpr) and part.op == Operation.NOT_IN:
        inner = part
    else:
        return None
    if not (
        isinstance(inner.left, ColumnExpr)
        and isinstance(inner.right, LiteralExpr)
        and isinstance(inner.right.value, list)
    ):
        return None
    return inner.left.name, inner.right.value


def _negates_in(expr: Expr) -> bool:
    """Whether an ``is_in`` sits under a ``~``, or a ``not_in`` appears at all."""
    for node, under_not in _walk(expr, under_not=False):
        if isinstance(node, BinaryExpr) and (
            node.op == Operation.NOT_IN or (node.op == Operation.IN and under_not)
        ):
            return True
    return False


def _walk(expr: Expr, under_not: bool) -> Iterator[Tuple[Expr, bool]]:
    yield expr, under_not
    if isinstance(expr, UnaryExpr):
        yield from _walk(expr.operand, under_not=under_not or expr.op == Operation.NOT)
    elif isinstance(expr, BinaryExpr):
        yield from _walk(expr.left, under_not=under_not)
        yield from _walk(expr.right, under_not=under_not)


def _float_column_names(schema: "Schema") -> Set[str]:
    from pyiceberg.types import DoubleType, FloatType

    return {
        field.name
        for field in schema.columns
        if isinstance(field.field_type, (FloatType, DoubleType))
    }
