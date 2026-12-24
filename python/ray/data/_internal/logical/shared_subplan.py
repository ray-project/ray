"""Find subplans that several consumers in one Dataset action can share.

A Dataset built from one intermediate Dataset more than once (``j.union(j)``,
``j.join(j)``) holds that intermediate's logical operators once, but planning
expands the logical DAG into a tree and runs them once per consumer. This
module finds the subplans to run once instead and cuts the plan around them::

    optimized plan                 split plan

    Union                          Union
    ├── Join ── A, B      ==>      ├── SharedSubplanInput ──┐
    └── Join ── A, B               └── SharedSubplanInput ──┴──> Join ── A, B

Each piece of the split plan is a tree, so the planner and the physical
optimizer handle it unchanged. The caller connects the pieces afterwards and
the streaming executor hands the subplan's output to every consumer.

How sharing is decided:

1. On the optimized plan. Consumers push their own filters and projections
   into their copy of a subplan. Copies that are still equal afterwards are
   merged; copies that differ stay separate, which keeps the pushdown.
2. Unless a consumer needs the subplan as it is. If the optimized plan still
   contains the subplan with nothing pushed into it, that copy has to run in
   full anyway, so the other consumers read it and filter its output instead
   of running a narrower copy of their own.
3. Only for deterministic subplans that contain a join. Running a subplan once
   instead of once per consumer must not change the result, and sharing a
   subplan without a join costs more in lost operator fusion than it saves.

Design choices:

- Equality is proven per operator type. Operators this module can't compare
  are never merged, so an unknown operator falls back to one run per consumer.
- Sharing needs no size estimate: nothing is retained, the executor streams
  the subplan's output to its consumers under the usual backpressure.
"""

import dataclasses
from enum import Enum
from typing import TYPE_CHECKING, Callable, Dict, List, Optional, Sequence, Set, cast

from ray.data._internal.compute import ComputeStrategy
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan
from ray.data._internal.logical.operators import (
    Filter,
    FromArrow,
    FromBlocks,
    FromItems,
    FromNumpy,
    InputData,
    Join,
    JoinType,
    ListFiles,
    Project,
    ReadFiles,
    SharedSubplanInput,
)
from ray.data._internal.logical.operators.read_operator import _no_file_shuffle
from ray.data.context import DataContext
from ray.data.expressions import (
    AliasExpr,
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    StarExpr,
    UnaryExpr,
)

if TYPE_CHECKING:
    import pyarrow as pa
    from pyarrow.fs import FileSystem

    from ray.data.block import Schema

__all__ = [
    "SplitPlan",
    "split_shared_subplans",
    "validate_shared_subplan",
]

# Operators whose fields ``_same_operator`` knows how to compare.
_MERGEABLE_TYPES = (Filter, Join, Project)
# Fields that hold an operator's inputs, which are compared by identity.
_INPUT_FIELDS = ("_input_dependencies", "input_dependencies")


def _safe_expression(expr: Optional[Expr]) -> bool:
    if type(expr) in (ColumnExpr, StarExpr):
        return True
    if type(expr) is LiteralExpr:
        return type(expr.value) in (type(None), bool, int, float, str, bytes)
    if type(expr) is AliasExpr:
        return _safe_expression(expr.expr)
    if type(expr) is UnaryExpr:
        return type(expr.op) is Operation and _safe_expression(expr.operand)
    if type(expr) is BinaryExpr:
        return (
            type(expr.op) is Operation
            and _safe_expression(expr.left)
            and _safe_expression(expr.right)
        )
    return False


def _safe_schema(schema: Optional["Schema"]) -> bool:
    import pyarrow as pa

    def safe_type(data_type: "pa.DataType") -> bool:
        if isinstance(data_type, pa.ExtensionType):
            return False
        if pa.types.is_struct(data_type) or pa.types.is_union(data_type):
            return all(safe_type(child.type) for child in data_type)
        if (
            pa.types.is_list(data_type)
            or pa.types.is_large_list(data_type)
            or pa.types.is_fixed_size_list(data_type)
        ):
            return safe_type(data_type.value_type)
        if pa.types.is_map(data_type):
            return safe_type(data_type.key_type) and safe_type(data_type.item_type)
        if pa.types.is_dictionary(data_type):
            return safe_type(data_type.value_type)
        return True

    return isinstance(schema, pa.Schema) and all(
        safe_type(field.type) for field in schema
    )


def _safe_filesystem(filesystem: "FileSystem") -> bool:
    import pyarrow.fs as fs

    from ray.data._internal.util import (
        RetryingPyFileSystem,
        RetryingPyFileSystemHandler,
    )

    if type(filesystem) is RetryingPyFileSystem:
        if type(filesystem.handler) is not RetryingPyFileSystemHandler:
            return False
        filesystem = filesystem.unwrap()
    return type(filesystem) in (fs.LocalFileSystem, fs.S3FileSystem)


def validate_shared_subplan(
    root: LogicalOperator,
    context: DataContext,
) -> Optional[str]:
    """Return why ``root`` can't run once for all its consumers, if it can't.

    A shared subplan runs once instead of once per consumer, so it must produce
    the same rows on every run and have no side effects.
    """
    from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
        NonSamplingFileIndexer,
    )
    from ray.data._internal.datasource_v2.common.online_bin_packer import (
        OnlineBinPacker,
    )
    from ray.data._internal.datasource_v2.common.round_robin_partitioner import (
        RoundRobinPartitioner,
    )
    from ray.data._internal.datasource_v2.formats.parquet.footer_file_indexer import (
        FooterFileIndexer,
    )
    from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
        ParquetScanner,
    )
    from ray.data._internal.datasource_v2.formats.parquet.parquet_size_estimator import (
        ParquetInMemorySizeEstimator,
    )
    from ray.data.datasource.partitioning import Partitioning

    source_types = (FromArrow, FromBlocks, FromItems, FromNumpy, InputData)

    seen = set()

    def visit(op: LogicalOperator) -> Optional[str]:
        if op in seen:
            return None
        seen.add(op)

        if type(op) is Project:
            if op.ray_remote_args_fn is not None or not all(
                _safe_expression(expr) for expr in op.get_all_exprs()
            ):
                return "projection contains unsupported user code"
        elif type(op) is Filter:
            if (
                op.fn is not None
                or op.ray_remote_args_fn is not None
                or not _safe_expression(op.predicate_expr)
            ):
                return "filter contains unsupported user code"
        elif type(op) is Join:
            if op.join_type != JoinType.INNER or (
                op.condition is not None and not _safe_expression(op.condition)
            ):
                return "join is not a supported deterministic inner join"
        elif type(op) is ReadFiles:
            if (
                type(op.scanner) is not ParquetScanner
                or op.block_udf is not None
                or not context._plan_dag_cse_assume_immutable_inputs
                or op.scanner.synthesized_columns
                or not _safe_filesystem(op.scanner.filesystem)
                or not _safe_schema(op.scanner.schema)
                or (
                    op.scanner.partitioning is not None
                    and (
                        type(op.scanner.partitioning) is not Partitioning
                        or any(
                            not any(
                                value is allowed for allowed in (int, float, str, bool)
                            )
                            for value in (
                                op.scanner.partitioning.field_types or {}
                            ).values()
                        )
                    )
                )
                or (
                    op.scanner.predicate is not None
                    and not _safe_expression(op.scanner.predicate)
                )
                or (
                    op.scanner.partition_predicate is not None
                    and not _safe_expression(op.scanner.partition_predicate)
                )
            ):
                return "file reader is not a declared immutable Parquet input"
        elif type(op) is ListFiles:
            if (
                not context._plan_dag_cse_assume_immutable_inputs
                or op.partition_filter is not None
                or op.has_file_shuffle is not False
                or op.shuffle_config_factory is not _no_file_shuffle
                or not _safe_filesystem(op.filesystem)
                or type(op.file_indexer)
                not in (NonSamplingFileIndexer, FooterFileIndexer)
                or type(op.file_partitioner)
                not in (type(None), OnlineBinPacker, RoundRobinPartitioner)
                or (
                    type(op.file_partitioner) is RoundRobinPartitioner
                    and (
                        type(op.file_partitioner._in_memory_size_estimator)
                        is not ParquetInMemorySizeEstimator
                        or type(
                            op.file_partitioner._in_memory_size_estimator._encoding_ratio
                        )
                        not in (int, float)
                    )
                )
                or op.partition_pruner is not None
                or (op.predicate is not None and not _safe_expression(op.predicate))
            ):
                return "file listing is mutable, shuffled, or uses a callback"
        elif type(op) not in source_types:
            return f"unsupported producer operator {type(op).__name__}"
        elif not _safe_schema(op.infer_schema()):
            return "input schema contains unsupported or unknown Python objects"

        for child in op.input_dependencies:
            reason = visit(child)
            if reason:
                return reason
        return None

    return visit(root)


@dataclasses.dataclass(frozen=True)
class SplitPlan:
    """A plan cut into trees around the subplans its consumers share."""

    # The plan's root. A ``SharedSubplanInput`` leaf stands for each read of a
    # shared subplan.
    root: LogicalOperator
    # Each shared subplan, as its ``SharedSubplanInput`` leaves name it, mapped
    # to the tree that computes it. A tree may itself read other subplans.
    subplans: Dict[LogicalOperator, LogicalOperator]


def split_shared_subplans(
    original_dag: LogicalOperator,
    optimized_plan: LogicalPlan,
    optimize: Callable[[LogicalOperator], LogicalOperator],
) -> Optional[SplitPlan]:
    """Cut ``optimized_plan`` around the subplans that its consumers can share.

    Args:
        original_dag: The plan before optimization, in which a subplan with
            several consumers is still one operator object.
        optimized_plan: The same plan after logical optimization.
        optimize: Runs logical optimization on a DAG.

    Returns:
        The split plan, or ``None`` if no subplan is shared.
    """
    context = optimized_plan.context
    dag = _keep_needed_subplans_whole(
        original_dag, optimized_plan.dag, context, optimize
    )
    dag = _merge_equal_subtrees(dag, [])
    shared = _find_shared_subplans(dag, context)
    if not shared:
        return None
    return _cut(dag, shared)


def _values_equal(a: object, b: object) -> bool:
    """Whether two operator field values are provably the same."""
    if a is b:
        return True
    if isinstance(a, Expr) and isinstance(b, Expr):
        return a.structurally_equals(b)
    if type(a) is not type(b):
        return False
    if isinstance(a, (list, tuple)):
        b = cast(Sequence[object], b)
        return len(a) == len(b) and all(_values_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, dict):
        b = cast(Dict[object, object], b)
        return a.keys() == b.keys() and all(_values_equal(a[k], b[k]) for k in a)
    if isinstance(a, (bool, int, float, str, bytes, Enum, ComputeStrategy)):
        return a == b
    # Anything else (e.g. a callable) is only equal to itself.
    return False


def _same_operator(a: LogicalOperator, b: LogicalOperator) -> bool:
    """Whether two operators compute the same output from the same inputs."""
    return (
        type(a) is type(b)
        and len(a.input_dependencies) == len(b.input_dependencies)
        and all(x is y for x, y in zip(a.input_dependencies, b.input_dependencies))
        and all(
            _values_equal(getattr(a, f.name), getattr(b, f.name))
            for f in dataclasses.fields(a)
            if f.name not in _INPUT_FIELDS
        )
    )


def _with_inputs(op: LogicalOperator, inputs: List[LogicalOperator]) -> LogicalOperator:
    if all(x is y for x, y in zip(op.input_dependencies, inputs)):
        return op
    return op._with_new_input_dependencies(inputs)


def _merge_equal_subtrees(
    root: LogicalOperator, merged: List[LogicalOperator]
) -> LogicalOperator:
    """Make every group of equal subtrees one operator object.

    Args:
        root: The DAG to rewrite.
        merged: The operators that equal subtrees are merged into. Subtrees
            found here are reused, and new ones are appended.

    Returns:
        ``root`` with each group of equal subtrees replaced by one operator.
    """
    result: Dict[LogicalOperator, LogicalOperator] = {}

    def visit(op: LogicalOperator) -> LogicalOperator:
        if op in result:
            return result[op]
        candidate = _with_inputs(op, [visit(c) for c in op.input_dependencies])
        if type(candidate) in _MERGEABLE_TYPES:
            for other in merged:
                if _same_operator(other, candidate):
                    candidate = other
                    break
            else:
                merged.append(candidate)
        result[op] = candidate
        return candidate

    return visit(root)


def _find_shared_subplans(
    root: LogicalOperator, context: DataContext
) -> Set[LogicalOperator]:
    """Return the shareable subplans that more than one consumer reads."""
    shareable: Dict[LogicalOperator, bool] = {}
    num_consumers: Dict[LogicalOperator, int] = {}

    def visit(op: LogicalOperator) -> None:
        for child in op.input_dependencies:
            if child not in shareable:
                shareable[child] = (
                    any(type(x) is Join for x in child.post_order_iter())
                    and validate_shared_subplan(child, context) is None
                )
            if not shareable[child]:
                # Runs once per consumer, and so reads its own inputs that often.
                visit(child)
                continue
            num_consumers[child] = num_consumers.get(child, 0) + 1
            if num_consumers[child] == 1:
                visit(child)

    visit(root)
    return {op for op, count in num_consumers.items() if count > 1}


def _cut(root: LogicalOperator, shared: Set[LogicalOperator]) -> SplitPlan:
    """Replace every read of a subplan in ``shared`` with a ``SharedSubplanInput``."""
    subplans: Dict[LogicalOperator, LogicalOperator] = {}

    def cut(op: LogicalOperator) -> LogicalOperator:
        inputs = []
        for child in op.input_dependencies:
            if child not in shared:
                inputs.append(cut(child))
                continue
            if child not in subplans:
                subplans[child] = cut(child)
            inputs.append(SharedSubplanInput(subplan=child))
        return _with_inputs(op, inputs)

    return SplitPlan(root=cut(root), subplans=subplans)


def _keep_needed_subplans_whole(
    original_dag: LogicalOperator,
    optimized_dag: LogicalOperator,
    context: DataContext,
    optimize: Callable[[LogicalOperator], LogicalOperator],
) -> LogicalOperator:
    """Undo pushdown into the copies of a subplan that one consumer needs whole.

    Returns ``optimized_dag``, or the plan re-optimized with those subplans as
    one operator object each, so nothing is pushed into them.
    """
    merged: List[LogicalOperator] = []
    _merge_equal_subtrees(optimized_dag, merged)
    in_optimized_dag = set(merged)
    needed_whole = {
        subplan
        for subplan in _find_shared_subplans(original_dag, context)
        if _merge_equal_subtrees(optimize(subplan), merged) in in_optimized_dag
    }
    if not needed_whole:
        return optimized_dag

    # Optimize each piece on its own, so pushdown stops at the subplans.
    split = _cut(original_dag, needed_whole)
    optimized_subplans: Dict[LogicalOperator, LogicalOperator] = {}

    def reconnect(op: LogicalOperator) -> LogicalOperator:
        inputs = []
        for child in op.input_dependencies:
            if not isinstance(child, SharedSubplanInput):
                inputs.append(reconnect(child))
                continue
            if child.subplan not in optimized_subplans:
                optimized_subplans[child.subplan] = reconnect(
                    optimize(split.subplans[child.subplan])
                )
            inputs.append(optimized_subplans[child.subplan])
        return _with_inputs(op, inputs)

    return reconnect(optimize(split.root))
