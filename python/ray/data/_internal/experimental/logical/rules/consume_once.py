"""Optimizer rule that decides which operators move their outputs.

The rule applies only to the actor-only backend. The rule runs last in the physical
ruleset (``ray.data._internal.logical.optimizers``), so the rule sees the final,
fused DAG.
"""
from typing import Dict, List, Optional, Type

from ray.data._internal.execution.execution_flags import (
    actor_backend_move_enabled,
    actor_only_backend_enabled,
)
from ray.data._internal.execution.interfaces import PhysicalOperator
from ray.data._internal.execution.operators.union_operator import UnionOperator
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
    prev_actor_pool_ops,
)
from ray.data._internal.logical.interfaces import Plan, Rule
from ray.data._internal.logical.interfaces.physical_plan import PhysicalPlan
from ray.data._internal.logical.rules.eliminate_aggregate_shuffle import (
    EnsureLocalAggregateReadsWholePartitions,
)
from ray.data._internal.logical.rules.operator_fusion import FuseOperators

__all__ = ["ConfigureConsumeOnceOutputs"]


class ConfigureConsumeOnceOutputs(Rule):
    """Choose the operators whose outputs Ray Core moves into their consumer.

    The tasks of a chosen operator run with ``_consume_once=True``.

    NOTE: The rule does nothing unless the plan's ``DataContext`` enables both the
    actor-only backend and moves (``actor_backend_move_enabled``).
    """

    def apply(self, plan: Plan) -> Plan:
        """Set the consumer of moved outputs on every actor-pool operator.

        Args:
            plan: The physical plan.

        Returns:
            The same plan, with the operators updated in place.
        """
        assert isinstance(plan, PhysicalPlan), plan
        if not (
            actor_only_backend_enabled(plan.context)
            and actor_backend_move_enabled(plan.context)
        ):
            return plan
        ops = [
            op
            for op in plan.dag.post_order_iter()
            if isinstance(op, ExperimentalActorPoolMapOperator)
        ]
        consumer_of: Dict[
            PhysicalOperator, Optional[ExperimentalActorPoolMapOperator]
        ] = {op: _move_consumer(op) for op in ops}
        # If one actor-pool producer of a consumer can't move outputs, every
        # actor-pool producer of that consumer copies.
        for consumer in {c for c in consumer_of.values() if c is not None}:
            producers = prev_actor_pool_ops(consumer)
            if not all(consumer_of[producer] is consumer for producer in producers):
                for producer in producers:
                    consumer_of[producer] = None
        # Update every operator, including operators that copy. The optimizer
        # reruns the ruleset until the DAG stops changing, so an operator may
        # hold a stale consumer from an earlier pass.
        for op in ops:
            op.set_moved_outputs_consumer(consumer_of[op])
        return plan

    @classmethod
    def dependencies(cls) -> List[Type[Rule]]:
        # These rules are the last built-in rules that rewrite the DAG. Without
        # dependencies, this rule would run first.
        return [FuseOperators, EnsureLocalAggregateReadsWholePartitions]


def _move_consumer(
    op: ExperimentalActorPoolMapOperator,
) -> Optional[ExperimentalActorPoolMapOperator]:
    """Find the operator that can take the moved outputs of ``op``.

    Ray Core lets exactly one actor task use a moved block. Ray Core rejects a
    second task, a normal task and a borrow. An operator can therefore move outputs
    only if both conditions hold:

    - The operator has exactly one consumer, and the consumer is an actor-pool map
      operator. ``Union`` only forwards blocks, so the search skips ``Union``.
    - Neither the operator nor the consumer runs a streaming repartition. A strict
      repartition can pass one input block to two tasks. The outputs of a
      repartition often leave Ray Data, for example to Ray Train.

    Args:
        op: The operator that produces the outputs.

    Returns:
        The consumer, or None if ``op`` must copy outputs.

    NOTE: The first condition excludes three cases. The outputs of the last
    operator leave Ray Data. ``Limit`` and ``OutputSplitter`` pass blocks to normal
    tasks.

    NOTE: A consumer may have an ``on_start`` hook, for example a ``Datasink``
    write. The producer copies outputs until the hook has run
    (``ExperimentalActorPoolMapOperator.accepts_moved_inputs``).

    NOTE: Lineage reconstruction still works with moved blocks. Lineage
    reconstruction rebuilds the inputs of a failed task from the seed tasks. The
    inputs of seed tasks come from ``ray.put``, and Ray Core never moves those.
    """
    if op.runs_streaming_repartition():
        return None
    consumer: PhysicalOperator = op
    while True:
        if len(consumer.output_dependencies) != 1:
            return None
        (consumer,) = consumer.output_dependencies
        if not isinstance(consumer, UnionOperator):
            break
    if (
        not isinstance(consumer, ExperimentalActorPoolMapOperator)
        or consumer.runs_streaming_repartition()
    ):
        return None
    return consumer
