from dataclasses import dataclass
from typing import TYPE_CHECKING, AbstractSet, Callable, Iterator, List, Optional, Set

import pyarrow as pa

from ray.data._internal.datasource_v2.interfaces.pushdown import (
    ListFilesPushdown,
    SupportsColumnPruning,
    SupportsFilterPushdown,
    SupportsLimitPushdown,
    SupportsPartitionPruning,
)
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data.expressions import (
    _ARITHMETIC_OPERATIONS,
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    PyArrowComputeUDFExpr,
    UDFExpr,
    UnaryExpr,
)
from ray.data.util.expression_utils import (
    _combine_predicate_chain,
    _flatten_and_split_predicate_chain,
)

if TYPE_CHECKING:
    from ray.data._internal.datasource_v2.interfaces.scanner import Scanner


def derive_list_files_pushdown(
    scanner: Optional["Scanner"],
) -> ListFilesPushdown:
    """Read the pushed-down state a scanner accepted, for upstream listing.

    The returned :class:`ListFilesPushdown` holds the constraints a
    ``ListFiles`` feeding this scanner's ``ReadFiles`` may apply while listing
    (see :class:`~ray.data._internal.logical.rules.
    derive_list_files_pushdown.DeriveListFilesPushdown`).

    ``scanner`` may be ``None`` (no downstream reader), which yields an
    all-``None`` result: nothing downstream applies these constraints, so
    listing must not either.
    """
    predicate = (
        scanner.pushed_predicate()
        if isinstance(scanner, SupportsFilterPushdown)
        else None
    )
    if isinstance(scanner, SupportsColumnPruning):
        pruned = scanner.pruned_column_names()
        projected_columns = list(pruned) if pruned is not None else None
    else:
        projected_columns = None
    limit = (
        scanner.pushed_limit() if isinstance(scanner, SupportsLimitPushdown) else None
    )
    partition_pruner = None
    if (
        isinstance(scanner, SupportsPartitionPruning)
        and scanner.pushed_partition_predicate() is not None
    ):
        # The reader drops whole files on a partition predicate, but listing
        # prunes on file statistics and partition columns live in the path.
        # Give listing the same path-based pruning, so every row it counts
        # towards the limit is one the reader keeps.
        partition_pruner = scanner.pushed_partition_pruner()
        if partition_pruner is None:
            # Defensive: unreachable today. A scanner only accepts a partition
            # predicate if it reported partition columns, and
            # ``FileScanner`` reports none without a partitioning spec --
            # the only case where it cannot build a pruner. Kept for other
            # implementations (e.g. partition values from a catalog, not the
            # path), where listing still must not stop early: failing safe
            # costs a footer sweep, failing open loses rows.
            limit = None
    return ListFilesPushdown(
        predicate=predicate,
        projected_columns=projected_columns,
        limit=limit,
        partition_pruner=partition_pruner,
    )


# Predicate splitting ahead of pushdown.
#
# A predicate pushed into a file read has up to three destinations: conjuncts
# over data columns go to the file scanner, conjuncts over partition columns are
# evaluated from file paths, and anything that straddles both kinds goes to a
# reader that adds partition values before filtering, or else stays in a
# ``Filter`` above the read. ``_split_predicate_by_columns`` performs that
# classification for the ``ReadFiles`` logical operator and for the legacy
# Parquet datasource.
def combine_predicates(left: Optional[Expr], right: Optional[Expr]) -> Optional[Expr]:
    """``AND`` two optional predicates; ``None`` means "nothing to apply".

    ``&`` builds a logical-``AND`` node (Python can't overload ``and``), and an
    ``AND`` chain is order-independent, so conjuncts of one chain can be
    recombined in any order.
    """
    if left is None and right is None:
        return None
    if left is None:
        return right
    if right is None:
        return left
    return left & right


def append_unique_predicate(predicates: List[Expr], predicate: Expr) -> None:
    """Append ``predicate`` unless a structurally equal one is already listed."""
    if not any(predicate.structurally_equals(existing) for existing in predicates):
        predicates.append(predicate)


def derive_implied_predicate(
    predicate: Expr, evaluable: Callable[[Expr], bool]
) -> Optional[Expr]:
    """The weaker predicate ``predicate`` implies, built from parts ``evaluable`` accepts.

    An ``AND`` keeps the conjuncts that derive something; an ``OR`` needs every
    branch to. With ``evaluable`` accepting predicates on ``p`` only,
    ``((p == "a") & (x > 1)) | (p == "b")`` derives ``(p == "a") | (p == "b")``.
    """
    if evaluable(predicate):
        return predicate
    if not isinstance(predicate, BinaryExpr):
        return None
    if predicate.op == Operation.AND:
        derived_conjuncts = [
            derive_implied_predicate(conjunct, evaluable)
            for conjunct in _flatten_and_split_predicate_chain(predicate, Operation.AND)
        ]
        return _combine_predicate_chain(
            [d for d in derived_conjuncts if d is not None], Operation.AND
        )
    if predicate.op == Operation.OR:
        derived_branches: List[Expr] = []
        for branch in _flatten_and_split_predicate_chain(predicate, Operation.OR):
            derived_branch = derive_implied_predicate(branch, evaluable)
            if derived_branch is None:
                return None
            append_unique_predicate(derived_branches, derived_branch)
        return _combine_predicate_chain(derived_branches, Operation.OR)
    return None


# Comparisons that Parquet min/max statistics answer correctly for floats.
_STATISTICS_SAFE_FLOAT_COMPARISONS = frozenset(
    {Operation.LT, Operation.LE, Operation.GT, Operation.GE, Operation.EQ}
)
# A float divisor tells -0.0 from 0.0, which statistics don't: 1 / f is -inf or inf.
_DIVISIONS = frozenset({Operation.DIV, Operation.FLOORDIV, Operation.MOD})


def float_column_names(schema: pa.Schema) -> Set[str]:
    """Names of the float columns in ``schema``, for :func:`is_statistics_safe`."""
    return {field.name for field in schema if pa.types.is_floating(field.type)}


def is_statistics_safe(predicate: Expr, float_columns: AbstractSet[str]) -> bool:
    """Whether Parquet row-group pruning on ``predicate`` keeps every matching row.

    Parquet min/max statistics skip NaN and do not tell -0.0 from 0.0, so PyArrow
    can drop matching rows when it prunes on a float column. Only ``<``, ``<=``,
    ``>``, ``>=``, ``==`` and null checks are safe, plus ``is_in`` with no NaN or
    zero in its list. A comparison's sides may be columns, literals, or
    ``+ - * / // %`` over them with no float column in a divisor.

    TODO: Remove once PyArrow fixes NaN (apache/arrow#50807) and signed zero
    (apache/arrow#54915) in statistics.
    """
    if isinstance(predicate, BinaryExpr) and predicate.op in (
        Operation.AND,
        Operation.OR,
    ):
        return is_statistics_safe(
            predicate=predicate.left, float_columns=float_columns
        ) and is_statistics_safe(predicate=predicate.right, float_columns=float_columns)
    if float_columns.isdisjoint(get_column_references(predicate)):
        return True
    if isinstance(predicate, UnaryExpr):
        return _is_safe_float_unary(expr=predicate)
    if isinstance(predicate, BinaryExpr):
        return _is_safe_float_binary(expr=predicate, float_columns=float_columns)
    return False


def _is_safe_float_unary(expr: UnaryExpr) -> bool:
    """Only null checks are safe on a float column; ``~`` can match NaN."""
    return expr.op in (Operation.IS_NULL, Operation.IS_NOT_NULL) and isinstance(
        expr.operand, ColumnExpr
    )


def _is_safe_float_term(expr: Expr, float_columns: AbstractSet[str]) -> bool:
    """A column, a literal, or arithmetic over them with no float column in a divisor."""
    if isinstance(expr, (ColumnExpr, LiteralExpr)):
        return True
    if not isinstance(expr, BinaryExpr) or expr.op not in _ARITHMETIC_OPERATIONS:
        return False
    if expr.op in _DIVISIONS and not float_columns.isdisjoint(
        get_column_references(expr.right)
    ):
        return False
    return _is_safe_float_term(
        expr=expr.left, float_columns=float_columns
    ) and _is_safe_float_term(expr=expr.right, float_columns=float_columns)


def _is_safe_float_binary(expr: BinaryExpr, float_columns: AbstractSet[str]) -> bool:
    """Comparisons between safe terms, or ``is_in`` without NaN or zero."""
    if (
        expr.op == Operation.IN
        and isinstance(expr.left, ColumnExpr)
        and isinstance(expr.right, LiteralExpr)
    ):
        values = expr.right.value
        values = values if isinstance(values, list) else [values]
        # ``value == value`` is false only for NaN; ``value != 0`` also rejects -0.0.
        return all(value == value and value != 0 for value in values)
    return (
        expr.op in _STATISTICS_SAFE_FLOAT_COMPARISONS
        and _is_safe_float_term(expr=expr.left, float_columns=float_columns)
        and _is_safe_float_term(expr=expr.right, float_columns=float_columns)
    )


def has_arithmetic(expr: Expr) -> bool:
    """Whether ``expr`` does arithmetic.

    Without a schema, PyArrow computes a pushed filter's arithmetic differently
    from Ray's row filter: int8 ``x + 100`` wraps to -56 and ``7 / 2``
    truncates to 3. V2 file reads pass their schema to ``Expr.to_pyarrow()``;
    V1 reads don't, so their arithmetic filters stay above the read.
    """
    return next(iter_arithmetic_expressions(expr), None) is not None


def iter_arithmetic_expressions(expr: Expr) -> Iterator[Expr]:
    """Yield outermost arithmetic expressions without evaluating their operands."""
    stack = [expr]
    while stack:
        node = stack.pop()._unalias()
        if isinstance(node, BinaryExpr):
            if node.op in _ARITHMETIC_OPERATIONS:
                yield node
            else:
                stack.extend((node.right, node.left))
        elif isinstance(node, UnaryExpr):
            stack.append(node.operand)
        elif isinstance(node, PyArrowComputeUDFExpr) and node.pc_positional_operands:
            yield node
        elif isinstance(node, UDFExpr):
            # A wrapper such as cast() evaluates its arguments first.
            stack.extend(node.args)
            stack.extend(node.kwargs.values())


@dataclass
class _SplitPredicateResult:
    """Result of splitting a predicate by column type.

    Attributes:
        data_predicate: Conjuncts referencing only data columns (for PyArrow
            pushdown), or None if none could be extracted.
        partition_predicate: Conjuncts referencing only partition columns
            (for partition pruning), or None if none could be extracted.
        residual_predicate: Conjuncts that mix partition and data columns
            and can't be split safely (e.g. an ``OR`` straddling both
            kinds), and data conjuncts ``schema`` can't type. The caller must
            still apply these; dropping them would over-include rows.
    """

    data_predicate: Optional[Expr]
    partition_predicate: Optional[Expr]
    residual_predicate: Optional[Expr]


def _split_predicate_by_columns(
    predicate: Expr,
    partition_columns: set,
    schema: Optional[pa.Schema] = None,
) -> _SplitPredicateResult:
    """Split a predicate into data, partition, and residual parts.

    This function walks the top-level ``AND`` chain and classifies each
    conjunct by the columns it references:

    - References only data columns (or none) → data bucket; pyarrow can
      evaluate it at scan time.
    - References only partition columns → partition bucket; the partition
      parser can evaluate it from file paths.
    - References both kinds (i.e. a non-``AND`` whose column set spans
      both) → residual bucket; semantics-preserving splitting is
      impossible (e.g. ``data > 5 OR partition == "US"``), so neither the
      path parser nor a data-only filter can evaluate them alone.
    - With ``schema``, a data conjunct PyArrow can't type against it, like a
      partition column's ``abs() * 2`` → residual bucket.

    Args:
        predicate: The predicate expression to analyze.
        partition_columns: Set of partition column names.
        schema: Schema the pushed data predicate is typed with, if any.

    Returns:
        :class:`_SplitPredicateResult` with the three buckets. Combining
        ``data_predicate``, ``partition_predicate``, and
        ``residual_predicate`` with ``AND`` reproduces the original
        predicate exactly.

    Examples:
        >>> from ray.data.expressions import col
        >>> # Pure data predicate:
        >>> result = _split_predicate_by_columns(col("data1") > 5, {"partition_col"})
        >>> result.data_predicate is not None
        True
        >>> result.partition_predicate is None and result.residual_predicate is None
        True

        >>> # Pure partition predicate:
        >>> result = _split_predicate_by_columns(col("partition_col") == "US", {"partition_col"})
        >>> result.partition_predicate is not None
        True
        >>> result.data_predicate is None and result.residual_predicate is None
        True

        >>> # Mixed AND - can split into data and partition parts:
        >>> result = _split_predicate_by_columns(
        ...     (col("data1") > 5) & (col("partition_col") == "US"),
        ...     {"partition_col"}
        ... )
        >>> result.data_predicate is not None and result.partition_predicate is not None
        True
        >>> result.residual_predicate is None
        True

        >>> # Mixed OR - kept as residual:
        >>> result = _split_predicate_by_columns(
        ...     (col("data1") > 5) | (col("partition_col") == "US"),
        ...     {"partition_col"}
        ... )
        >>> result.data_predicate is None and result.partition_predicate is None
        True
        >>> result.residual_predicate is not None
        True
    """
    data: List[Expr] = []
    partition: List[Expr] = []
    residual: List[Expr] = []
    for conjunct in _flatten_and_split_predicate_chain(predicate, Operation.AND):
        referenced_cols = set(get_column_references(conjunct))
        if not (referenced_cols & partition_columns):
            # Pure data conjunct (or no column refs).
            if schema is None or conjunct._is_pyarrow_convertible(schema=schema):
                data.append(conjunct)
            else:
                residual.append(conjunct)
        elif referenced_cols <= partition_columns:
            partition.append(conjunct)
        else:
            # Straddles both kinds (e.g. an ``OR``): can't be split.
            residual.append(conjunct)
    return _SplitPredicateResult(
        data_predicate=_combine_predicate_chain(data, Operation.AND),
        partition_predicate=_combine_predicate_chain(partition, Operation.AND),
        residual_predicate=_combine_predicate_chain(residual, Operation.AND),
    )
