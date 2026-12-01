"""Select shared subplans and rewrite consumers of a materialized producer."""

import logging
from collections import Counter
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Dict, Iterator, List, Optional, Tuple

from ray.data._internal.logical.interfaces import (
    LogicalOperator,
    LogicalPlan,
    Plan,
    Rule,
)
from ray.data._internal.logical.operators import (
    Aggregate,
    Filter,
    FromArrow,
    FromBlocks,
    FromItems,
    FromNumpy,
    FromPandas,
    InputData,
    Join,
    JoinType,
    Limit,
    ListFiles,
    Project,
    ReadFiles,
    Sort,
    StreamingSplit,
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

    from ray.data._internal.execution.interfaces import RefBundle
    from ray.data.block import Schema

logger = logging.getLogger(__name__)

__all__ = [
    "ReuseMaterializedSubplan",
    "SharedSubplan",
    "select_shared_subplan",
    "validate_shared_subplan",
]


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
    """Reject unsupported or effectful operators without estimating their cost."""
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

    source_types = (FromArrow, FromBlocks, FromItems, FromNumpy, FromPandas, InputData)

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


def _output_size(op: LogicalOperator) -> Optional[int]:
    if type(op) is Project:
        if op._common_sub_exprs:
            return None
        columns = []
        for expr in op.exprs:
            if type(expr) is AliasExpr:
                expr = expr.expr
            if type(expr) is not ColumnExpr or expr.name in columns:
                return None
            columns.append(expr.name)
        return _output_size(op.input_dependencies[0])
    if type(op) is Filter:
        return _output_size(op.input_dependencies[0])
    size = op.infer_metadata().size_bytes
    if size is not None:
        return size
    return None


def _graph_edges(
    root: LogicalOperator,
) -> Tuple[
    List[LogicalOperator],
    Counter[LogicalOperator],
    Dict[LogicalOperator, List[LogicalOperator]],
]:
    edges: Counter[LogicalOperator] = Counter()
    parents: Dict[LogicalOperator, List[LogicalOperator]] = {}
    nodes = []
    seen = set()

    def visit(op: LogicalOperator) -> None:
        if op in seen:
            return
        seen.add(op)
        nodes.append(op)
        for child in op.input_dependencies:
            edges[child] += 1
            parents.setdefault(child, []).append(op)
            visit(child)

    visit(root)
    return nodes, edges, parents


def _all_consumers_limited(
    op: LogicalOperator, parents: Dict[LogicalOperator, List[LogicalOperator]]
) -> bool:
    from functools import lru_cache

    @lru_cache(maxsize=None)
    def is_early_limited(consumer: LogicalOperator) -> bool:
        if type(consumer) is Limit:
            return True
        if type(consumer) in (Join, Aggregate, Sort) or not parents.get(consumer):
            return False
        return all(is_early_limited(parent) for parent in parents[consumer])

    return all(is_early_limited(parent) for parent in parents[op])


@dataclass(frozen=True)
class SharedSubplan:
    """A logical producer shared by multiple consumer edges."""

    producer: LogicalOperator
    num_edges: int


def _expanded_consumer_count(
    root: LogicalOperator, producer: LogicalOperator, limit: int
) -> int:
    memo: Dict[LogicalOperator, int] = {}

    def count(op: LogicalOperator) -> int:
        if op is producer:
            return 1
        if op not in memo:
            total = 0
            for child in op.input_dependencies:
                total = min(limit + 1, total + count(child))
            memo[op] = total
        return memo[op]

    return count(root)


def select_shared_subplan(
    plan: LogicalPlan,
    *,
    max_bytes: int,
    max_reader_edges: int,
) -> Optional[SharedSubplan]:
    """Select one safe join-containing producer before branch-local rewrites."""
    context = plan.context
    if max_bytes <= 0 or max_reader_edges <= 0:
        return None
    nodes, edges, parents = _graph_edges(plan.dag)
    if any(type(op) is StreamingSplit for op in nodes):
        logger.info("Action CSE skipped: distributed split is not supported")
        return None
    seen = set()

    def post_order(op: LogicalOperator) -> Iterator[LogicalOperator]:
        if op in seen:
            return
        seen.add(op)
        for child in op.input_dependencies:
            yield from post_order(child)
        yield op

    for op in post_order(plan.dag):
        if edges[op] < 2 or _all_consumers_limited(op, parents):
            continue
        # Unselected shared parents are cloned, creating additional replay edges.
        num_edges = _expanded_consumer_count(plan.dag, op, max_reader_edges)
        if num_edges > max_reader_edges:
            continue
        if not any(type(child) is Join for child in op.post_order_iter()):
            continue
        reason = validate_shared_subplan(op, context)
        if reason:
            logger.info("Action CSE cloned %s: %s", type(op).__name__, reason)
            continue
        estimate = _output_size(op)
        if estimate is not None and estimate > max_bytes:
            logger.info(
                "Action CSE cloned %s: estimated retention exceeds cap",
                type(op).__name__,
            )
            continue
        return SharedSubplan(producer=op, num_edges=num_edges)
    return None


class ReuseMaterializedSubplan(Rule):
    """Replace a producer with an independent InputData for each consumer edge.

    The action applies this rule after materializing the selected producer, not
    in the optimizer loop: the replacement requires the producer's output blocks.
    """

    def __init__(self, producer: LogicalOperator, bundles: List["RefBundle"]) -> None:
        self._producer = producer
        self._bundles = bundles
        self.inputs: List[InputData] = []

    def apply(self, plan: Plan) -> LogicalPlan:
        assert isinstance(plan, LogicalPlan)
        self.inputs = []

        def rewrite(op: LogicalOperator) -> LogicalOperator:
            if op is not self._producer:
                return op
            source = InputData(input_data=[replace(bundle) for bundle in self._bundles])
            object.__setattr__(source, "_name", f"SharedInput(edge={len(self.inputs)})")
            self.inputs.append(source)
            return source

        dag = plan.dag._apply_transform(rewrite)
        if dag is plan.dag:
            return plan
        return LogicalPlan(dag=dag, context=plan.context)
