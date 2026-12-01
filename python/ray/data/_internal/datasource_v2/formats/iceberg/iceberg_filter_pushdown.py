"""Which parts of a Ray filter an Iceberg read can take, and in what form.

A pushed predicate is split at its top-level ``&`` and each part goes to one of
three places (``split_predicate``):

- ``scan``: PyIceberg plans files with it and ``ArrowScan`` filters rows with it.
- ``after_read``: the reader applies it with Ray's own evaluator after the
  file is read, so the rows are Ray's whatever the part is. Three kinds:

  - Float parts ``is_statistics_safe`` rejects, like ``~(col("f") < 1.0)``:
    Iceberg's file bounds and PyArrow's row-group statistics both leave NaN
    out, so either can drop a NaN row Ray keeps.
  - Parts on a column whose type was widened. Its old files hold the old
    type, and PyIceberg keeps their null rows for ``!=`` when the literal
    only fits the new type.
  - Parts Iceberg can't express (``col("x") * 2 > 10``, ``col("a") > col("b")``)
    or bind (``col("id") >= 1.5`` on a ``long``), and parts whose literal is
    outside the column's type (``col("i") < 2**40`` on an ``int``), which
    PyIceberg binds to always-true or always-false.

  PyIceberg still plans files with the ``planned`` ones: the first kind, with
  ``| is_nan(f)`` added so its NaN counts prune files exactly, and the second
  from PyIceberg 0.12 on (earlier versions fail planning it). The third kind
  prunes nothing.
- ``residual``: a part naming a column the table doesn't have. A ``Filter``
  above the read keeps it, and raises there.

Not handled: a file added with ``add_files`` can store a column at a narrower
type with no schema change, and ``ArrowScan`` then answers a literal outside
that type (``col("a") < 2**40`` on an int32 file) as PyIceberg does.

Null rows: Ray's ``is_in`` never returns null, so ``~col("x").is_in([1])``
keeps rows where ``x`` is null. PyIceberg plans a one-value ``NotIn`` as
``NotEqualTo``, which drops them, so a negated ``is_in`` on a column is sent as
``not_in(...) | is_null(...)``. Any other part that negates an ``is_in`` stays
residual.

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
    get_column_references,
)
from ray.data.expressions import (
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    UnaryExpr,
)
from ray.data.util.expression_utils import _flatten_predicate_chain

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
    # The ``after_read`` parts PyIceberg also plans files with.
    planned: List[Expr]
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
    schema = table_metadata.schema()
    column_names = {field.name for field in schema.columns}
    float_columns = _float_column_names(schema)
    widened_columns = _widened_column_names(table_metadata, case_sensitive)
    parts = IcebergFilterParts(scan=[], after_read=[], planned=[], residual=[])
    for part in _flatten_predicate_chain(predicate, Operation.AND):
        names = set(get_column_references(part))
        folded = names if case_sensitive else {name.lower() for name in names}
        widened = bool(folded & widened_columns)
        translates = (
            _translate(part, schema=schema, case_sensitive=case_sensitive) is not None
        )
        if not translates and not names <= column_names:
            parts.residual.append(part)
        elif (
            translates
            and not widened
            and is_statistics_safe(predicate=part, float_columns=float_columns)
        ):
            parts.scan.append(part)
        else:
            parts.after_read.append(part)
            if translates and (not widened or _plans_widened_columns()):
                parts.planned.append(part)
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
        parts: Parts ``split_predicate`` put in ``scan`` or ``planned``.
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
    from pyiceberg.expressions.visitors import bind

    try:
        negated_in = _negated_column_in(part)
        if negated_in is not None:
            name, values = negated_in
            translated = Or(
                NotIn(term=Reference(name), values=set(values)),
                IsNull(term=Reference(name)),
            )
        elif _negates_in(part):
            return None
        else:
            translated = _IcebergExpressionVisitor().visit(part)
            if not isinstance(translated, BooleanExpression):
                # A bare column like ``col("is_valid")`` is a term, not a filter.
                return None
        bind(schema, translated, case_sensitive=case_sensitive)
        if _has_out_of_range_literal(
            part, schema=schema, case_sensitive=case_sensitive
        ):
            return None
    except (ValueError, TypeError):
        # PyIceberg can't build or bind it: arithmetic, a NaN literal, a
        # float literal on an int column. The part stays with Ray.
        return None
    return translated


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
    widened = set()
    for field in table_metadata.schema().columns:
        for schema in table_metadata.schemas:
            old = next(
                (f for f in schema.columns if f.field_id == field.field_id), None
            )
            if old is not None and old.field_type != field.field_type:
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
