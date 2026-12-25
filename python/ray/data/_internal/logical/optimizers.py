from typing import TYPE_CHECKING, Dict, List, Tuple

from ray.data._internal.planner import create_planner

if TYPE_CHECKING:
    from ray.data._internal.execution.execution_callback import ExecutionCallback
    from ray.data._internal.execution.interfaces import PhysicalOperator
    from ray.data.context import DataContext

from .ruleset import Ruleset
from ray.data._internal.logical.interfaces import (
    LogicalOperator,
    LogicalPlan,
    Optimizer,
    PhysicalPlan,
    Rule,
)
from ray.data._internal.logical.operators import SharedSubplanInput
from ray.data._internal.logical.rules import (
    BindGeneratedIdColumn,
    CombineDownloads,
    CombineShuffles,
    CommonSubExprElimination,
    ConfigureMapTaskMemoryUsingOutputSize,
    DeriveListFilesPushdown,
    EliminateAggregateShuffle,
    EnsureLocalAggregateReadsWholePartitions,
    ExtractEquiJoinKeys,
    FuseOperators,
    InheritTargetMaxBlockSizeRule,
    LimitPushdownRule,
    PredicatePushdown,
    ProjectionPushdown,
    PushdownCountFiles,
    PushdownMinMaxFiles,
    SetReadParallelismRule,
    TopNRewriteRule,
)
from ray.data._internal.logical.shared_subplan import (
    SplitPlan,
    split_shared_subplans,
)
from ray.util.annotations import DeveloperAPI

_LOGICAL_RULESET = Ruleset(
    [
        # Idempotent and independent of the rules below: it only moves
        # equalities from ``Join.condition`` into the join's condition keys.
        ExtractEquiJoinKeys,
        LimitPushdownRule,
        ProjectionPushdown,
        PredicatePushdown,
        CombineShuffles,
        CombineDownloads,
        PushdownCountFiles,
        PushdownMinMaxFiles,
        TopNRewriteRule,
    ]
)

_PHYSICAL_RULESET = Ruleset(
    [
        InheritTargetMaxBlockSizeRule,
        SetReadParallelismRule,
        EliminateAggregateShuffle,
        FuseOperators,
        EnsureLocalAggregateReadsWholePartitions,
        ConfigureMapTaskMemoryUsingOutputSize,
    ]
)


class _FuseOperatorsForPlan(Rule):
    """Select fusion using the plan's context without mutating shared rules."""

    def apply(self, plan: PhysicalPlan) -> PhysicalPlan:
        from ray.data._internal.execution.execution_flags import (
            actor_only_backend_enabled,
        )
        from ray.data._internal.experimental.logical.rules.operator_fusion import (
            FuseOperators as ExperimentalFuseOperators,
        )

        rule_cls = (
            ExperimentalFuseOperators
            if actor_only_backend_enabled(plan.context)
            else FuseOperators
        )
        return rule_cls().apply(plan)


@DeveloperAPI
def get_logical_ruleset() -> Ruleset:
    return _LOGICAL_RULESET


@DeveloperAPI
def get_physical_ruleset() -> Ruleset:
    """Return the shared, configurable physical ruleset.

    The default fusion rule is dispatched by PhysicalOptimizer using each
    plan's DataContext; backend selection does not mutate this ruleset.
    """
    return _PHYSICAL_RULESET


class LogicalOptimizer(Optimizer):
    """The optimizer for logical operators."""

    @property
    def rules(self) -> List[Rule]:
        return [rule_cls() for rule_cls in get_logical_ruleset()]

    def _post_optimize(self, plan: LogicalPlan) -> LogicalPlan:
        # CommonSubExprElimination is only supposed to run once
        # isolated from the optimizer rule loop as it applies to
        # a single Projection operator not a chain of operators.
        plan = CommonSubExprElimination().apply(plan)
        # Runs after the rule loop so no ruleset rule, including ones callers
        # add, can project the generated ID column away again.
        plan = BindGeneratedIdColumn().apply(plan)
        # Must run last, over the final plan: it derives each ``ListFiles``'
        # listing-time constraints from the scanner of the ``ReadFiles`` that
        # consumes it. Running it earlier (or as a ruleset entry, which a
        # caller-added rule could follow) would let a later rewrite leave
        # ``ListFiles`` pruning by a predicate the reader no longer applies.
        return DeriveListFilesPushdown().apply(plan)


class PhysicalOptimizer(Optimizer):
    """The optimizer for physical operators."""

    @property
    def rules(self) -> List[Rule]:
        return [
            _FuseOperatorsForPlan() if rule_cls is FuseOperators else rule_cls()
            for rule_cls in get_physical_ruleset()
        ]


def get_execution_plan(
    logical_plan: LogicalPlan,
) -> Tuple[PhysicalPlan, List["ExecutionCallback"]]:
    """Get the physical execution plan for the provided logical plan.

    This process has 3 steps:
    (1) logical optimization: optimize logical operators.
    (2) planning: convert logical to physical operators.
    (3) physical optimization: optimize physical operators.
    """
    context = logical_plan.context
    if _can_share_subplans(context):
        # Splits the plan as built, in which a subplan with several consumers is
        # still one operator object. That plan stays on ``logical_plan``, so
        # that every execution of it finds the same subplans.
        split_plan = split_shared_subplans(
            logical_plan.dag,
            context,
            optimize=lambda dag: LogicalOptimizer()
            .optimize(LogicalPlan(dag, context))
            .dag,
        )
        if split_plan is not None:
            return _plan_split_plan(split_plan, context)

    # 1. Logical -> Logical (Optimized)
    optimized_logical_plan = LogicalOptimizer().optimize(logical_plan)

    # 2. Rewire Logical -> Logical (Optimized)
    logical_plan._dag = optimized_logical_plan.dag

    # 3. Logical (Optimized) -> Physical
    physical_plan, callbacks = create_planner().plan(optimized_logical_plan)

    # 4. Physical (Optimized) -> Physical
    return PhysicalOptimizer().optimize(physical_plan), callbacks


def _can_share_subplans(context: "DataContext") -> bool:
    """Whether this execution can run a subplan once for several consumers."""
    from ray.data._internal.execution.execution_flags import (
        actor_only_backend_enabled,
    )

    return (
        context._enable_plan_dag_cse
        # Checkpointing plans the reads and the write of one tree together.
        and context.checkpoint_config is None
        # These don't handle an operator with several consumers yet.
        and not context.enable_ray_data_reconstruction
        and context.max_errored_blocks == 0
        and not actor_only_backend_enabled(context)
    )


def _plan_split_plan(
    split_plan: SplitPlan, context: "DataContext"
) -> Tuple[PhysicalPlan, List["ExecutionCallback"]]:
    """Plan each tree of ``split_plan``, then connect the trees into one DAG.

    Each shared subplan becomes one physical operator with several consumers.
    """
    op_map: Dict["PhysicalOperator", LogicalOperator] = {}

    def plan(
        dag: LogicalOperator,
    ) -> Tuple["PhysicalOperator", List["ExecutionCallback"]]:
        physical_plan, callbacks = create_planner().plan(LogicalPlan(dag, context))
        physical_plan = PhysicalOptimizer().optimize(physical_plan)
        op_map.update(physical_plan.op_map)
        return physical_plan.dag, callbacks

    subplan_ops = {
        subplan: plan(tree)[0] for subplan, tree in split_plan.subplans.items()
    }
    dag, callbacks = plan(split_plan.root)

    # Collected first: connecting the trees changes what a traversal sees.
    consumers = [
        op for tree in (dag, *subplan_ops.values()) for op in tree.post_order_iter()
    ]
    for consumer in consumers:
        for input_index, input_op in enumerate(consumer.input_dependencies):
            logical_input = op_map.get(input_op)
            if isinstance(logical_input, SharedSubplanInput):
                consumer.read_input_from(
                    input_index, subplan_ops[logical_input.subplan]
                )

    return PhysicalPlan(dag, op_map, context), callbacks
