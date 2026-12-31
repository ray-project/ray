"""Find subplans that several consumers in one Dataset action can share.

A Dataset built from one intermediate Dataset more than once (``j.union(j)``,
``j.join(j)``) holds that intermediate's logical operators once, but planning
expands the logical DAG into a tree and runs them once per consumer. This
module cuts the plan around the subplans to run once instead::

    plan as built                  split plan

    Union                          Union
    ├── Join ── A, B      ==>      ├── SharedSubplanInput ───────┐
    └── Filter                     └── Filter                    │
        └── (same Join)                └── SharedSubplanInput ───┴──> Join ── A, B

Each piece of the split plan is a tree, so the optimizer, the planner and the
physical optimizer handle it unchanged. The caller connects the pieces
afterwards and the streaming executor hands the subplan's output to every
consumer.

How it works:

1. Cut before optimizing. A subplan is shared when it is one operator object
   with several consumers in the plan as built, so no two operators are ever
   compared for equality.
2. Optimize every tree before the subplans it reads. A ``SharedSubplanInput``
   takes pushed-down filters and projections like a file read does, so after
   optimization each one says which rows and columns its consumer uses.
3. Widen each subplan to cover all its reads: the union of their columns and
   the ``OR`` of their filters, placed on top of the subplan and optimized into
   it. A consumer that uses less than that filters and projects what it reads.

Design choices:

- A subplan with several consumers is always shared, without a cost estimate.
  The widened subplan never reads or shuffles more rows or columns than the
  consumers' own copies would in total. Its join can output more, when the
  consumers filter on columns from different inputs of the join: no filter
  runs below the join then, where each copy would run its own.
  Less work isn't always less time: a query whose consumers each filter the
  join down to a small part took up to 24% longer shared than as copies in
  the benchmark, with half the join tasks.
- Only deterministic subplans that contain a join are shared. Running a subplan
  once instead of once per consumer must not change the result, and sharing a
  subplan without a join costs more in lost operator fusion than it saves.
- Sharing retains nothing: the executor streams the subplan's output to its
  consumers under the usual backpressure.
"""

import dataclasses
import functools
import operator
from collections import defaultdict
from typing import TYPE_CHECKING, Callable, Dict, List, Optional, Set, Tuple, cast

from ray.data._internal.logical.determinism import is_deterministic_expr
from ray.data._internal.logical.interfaces import LogicalOperator
from ray.data._internal.logical.operators import (
    Filter,
    Join,
    ListFiles,
    Project,
    SharedSubplanInput,
)
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data.context import DataContext
from ray.data.expressions import col

if TYPE_CHECKING:
    import pyarrow as pa

__all__ = [
    "SplitPlan",
    "split_shared_subplans",
]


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
    dag: LogicalOperator,
    context: DataContext,
    optimize: Callable[[LogicalOperator], LogicalOperator],
) -> Optional[SplitPlan]:
    """Cut ``dag`` around the subplans its consumers share and optimize the pieces.

    Args:
        dag: The plan before optimization, in which a subplan with several
            consumers is still one operator object.
        context: The context of the execution being planned.
        optimize: Runs logical optimization on a tree.

    Returns:
        The optimized split plan, or ``None`` if no subplan is shared.
    """
    shared = _find_shared_subplans(dag, context)
    if not shared:
        return None

    cut = _cut(dag, shared)
    root = optimize(cut.root)

    reads_of: Dict[LogicalOperator, List[SharedSubplanInput]] = defaultdict(list)
    for read in _reads(root):
        reads_of[read.subplan].append(read)

    trees: Dict[LogicalOperator, LogicalOperator] = {}
    # What each subplan's tree yields: enough for every read of it.
    shared_reads: Dict[LogicalOperator, SharedSubplanInput] = {}
    # Each subplan after every subplan that reads it.
    for subplan in reversed(cut.subplans):
        if subplan not in reads_of:
            # Optimization removed every read of it.
            continue

        shared_read = _covering_read(reads_of[subplan])
        shared_reads[subplan] = shared_read

        tree = cut.subplans[subplan]
        if shared_read.predicate is not None:
            tree = Filter(
                predicate_expr=shared_read.predicate, input_dependencies=[tree]
            )
        if shared_read.columns is not None:
            tree = Project(
                exprs=[col(name) for name in shared_read.columns],
                input_dependencies=[tree],
            )

        trees[subplan] = optimize(tree)
        for read in _reads(trees[subplan]):
            reads_of[read.subplan].append(read)

    def narrow_reads(op: LogicalOperator) -> LogicalOperator:
        if isinstance(op, SharedSubplanInput):
            return _narrow(op, shared_reads[op.subplan])
        return op

    return SplitPlan(
        root=root._apply_transform(narrow_reads),
        subplans={
            subplan: tree._apply_transform(narrow_reads)
            for subplan, tree in trees.items()
        },
    )


def _reads(tree: LogicalOperator) -> List[SharedSubplanInput]:
    return [op for op in tree.post_order_iter() if isinstance(op, SharedSubplanInput)]


def _covering_read(reads: List[SharedSubplanInput]) -> SharedSubplanInput:
    """Return the narrowest read that yields every row and column ``reads`` yield."""
    subplan = reads[0].subplan

    predicate = None
    # The predicate runs on the subplan's output and again for its consumer, so
    # it must select the same rows both times.
    if all(
        read.predicate is not None and is_deterministic_expr(read.predicate)
        for read in reads
    ):
        # Distinct by identity: ``Expr.structurally_equals`` takes literals that
        # compare equal, such as ``0.0`` and ``-0.0``, for the same value.
        distinct = {id(read.predicate): read.predicate for read in reads}
        predicate = functools.reduce(operator.or_, distinct.values())

    columns = None
    if all(read.columns is not None for read in reads):
        needed: Set[str] = set()
        for read in reads:
            needed.update(cast(Tuple[str, ...], read.columns))
            if read.predicate is not None:
                needed.update(get_column_references(read.predicate))

        # A read only takes a projection if the subplan has an Arrow schema.
        names = cast("pa.Schema", subplan.infer_schema()).names
        if not needed.issuperset(names):
            columns = tuple(name for name in names if name in needed)

    return SharedSubplanInput(subplan=subplan, columns=columns, predicate=predicate)


def _narrow(
    read: SharedSubplanInput, shared_read: SharedSubplanInput
) -> LogicalOperator:
    """Return a read of what the subplan yields, cut down to what ``read`` yields."""
    # Each consumer reads through its own leaf.
    op: LogicalOperator = dataclasses.replace(shared_read)

    if read.predicate is not shared_read.predicate:
        op = Filter(predicate_expr=read.predicate, input_dependencies=[op])

    if read.columns != shared_read.columns:
        columns = cast(Tuple[str, ...], read.columns)
        op = Project(exprs=[col(name) for name in columns], input_dependencies=[op])
    return op


def _find_shared_subplans(
    root: LogicalOperator, context: DataContext
) -> Set[LogicalOperator]:
    """Return the shareable subplans that more than one consumer reads."""
    has_join: Dict[LogicalOperator, bool] = {}
    # Whether running the subplan once for all consumers keeps the result.
    is_deterministic: Dict[LogicalOperator, bool] = {}

    def check(op: LogicalOperator) -> None:
        if op in has_join:
            return

        inputs = op.input_dependencies
        for child in inputs:
            check(child)

        has_join[op] = type(op) is Join or any(has_join[child] for child in inputs)
        is_deterministic[op] = (
            all(is_deterministic[child] for child in inputs)
            # Files can change between runs, unless the user says they don't.
            and (
                context._plan_dag_cse_assume_immutable_inputs
                or not isinstance(op, ListFiles)
            )
            and op.is_deterministic()
        )

    check(root)

    num_consumers: Dict[LogicalOperator, int] = {}

    def count_consumers(op: LogicalOperator) -> None:
        for child in op.input_dependencies:
            # Only a join is worth giving up operator fusion with the consumers for.
            if not (has_join[child] and is_deterministic[child]):
                # Runs once per consumer, and so reads its own inputs that often.
                count_consumers(child)
                continue

            num_consumers[child] = num_consumers.get(child, 0) + 1
            if num_consumers[child] == 1:
                count_consumers(child)

    count_consumers(root)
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
                # Added after the subplans that it reads.
                subplans[child] = cut(child)
            inputs.append(SharedSubplanInput(subplan=child))

        if all(old is new for old, new in zip(op.input_dependencies, inputs)):
            return op
        return op._with_new_input_dependencies(inputs)

    return SplitPlan(root=cut(root), subplans=subplans)
