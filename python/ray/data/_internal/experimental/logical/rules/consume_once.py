"""Actor-only-backend rule that decides which ops move their outputs.

The last rule of the physical ruleset
(``ray.data._internal.logical.optimizers``), so it sees the final, fused DAG.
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
)
from ray.data._internal.logical.interfaces import Plan, Rule
from ray.data._internal.logical.interfaces.physical_plan import PhysicalPlan
from ray.data._internal.logical.operators.map_operator import StreamingRepartition
from ray.data._internal.logical.rules.eliminate_aggregate_shuffle import (
    EnsureLocalAggregateReadsWholePartitions,
)
from ray.data._internal.logical.rules.operator_fusion import FuseOperators

__all__ = ["ConfigureConsumeOnceOutputs"]


class ConfigureConsumeOnceOutputs(Rule):
    """Mark the actor-only ops whose outputs Ray Core should move into their
    consumer (produce them with ``_consume_once=True``), and mark that consumer
    so its pool withdraws moved inputs from the producer at submit time.

    A no-op unless the plan's DataContext enables both the actor-only backend
    and move (``actor_backend_move_enabled``).
    """

    def apply(self, plan: Plan) -> Plan:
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
        # A consumer takes either only moved inputs or only copied ones, so
        # its pool accounts for every input the same way. If any op feeding it
        # can't move its outputs, none of them do.
        for consumer in {c for c in consumer_of.values() if c is not None}:
            producers = _producers(consumer)
            if not all(consumer_of.get(p) is consumer for p in producers):
                for producer in producers:
                    if producer in consumer_of:
                        consumer_of[producer] = None
        # Set every flag, not just the true ones: the optimizer reruns the
        # ruleset until the DAG stops changing, so a flag from an earlier pass
        # may be stale.
        for op in ops:
            op.set_moved_outputs_consumer(consumer_of[op])
            op.set_inputs_moved(any(consumer_of.get(p) is op for p in _producers(op)))
        return plan

    @classmethod
    def dependencies(cls) -> List[Type[Rule]]:
        # Every built-in physical rule that rewrites the DAG (the others run
        # before these). Without them a dependency-free rule sorts first.
        return [FuseOperators, EnsureLocalAggregateReadsWholePartitions]


def _move_consumer(
    op: ExperimentalActorPoolMapOperator,
) -> Optional[ExperimentalActorPoolMapOperator]:
    """The actor op ``op`` can move its outputs into, or None if it can't
    produce them with ``_consume_once=True``.

    A moved block is spent once it is passed to an actor task: Ray Core rejects
    a second submission, a normal task, or a borrow of it. So ``op`` moves its
    outputs only when each one is passed, whole, to exactly one actor task:

    - ``op`` has one consumer, looking through ``Union`` ops, which only
      forward bundles, and that consumer is an actor-pool map op. This rules
      out the last op (its outputs leave Ray Data through ``materialize`` or
      an iterator), ``Limit`` (it slices the block at the limit in a normal
      task) and ``OutputSplitter`` (it splits blocks in normal tasks and hands
      them to iterators).
    - Neither ``op`` nor its consumer is a streaming repartition. A strict
      repartition slices a block across two bundles, so its inputs can't move,
      and its outputs are usually handed outside Ray Data (e.g. to Train).

    A consumer with an ``on_start`` hook (a ``Datasink`` write) is allowed: the
    op copies its outputs until the hook has run on the first input
    (``ExperimentalActorPoolMapOperator._should_move_outputs``).

    Ray Data lineage reconstruction stays correct: it rebuilds a failed task's
    inputs from the seed tasks rather than resubmitting them, and seed inputs
    come from an ``InputDataBuffer`` (``ray.put``), which are never movable.
    """
    if _is_streaming_repartition(op):
        return None
    consumer: PhysicalOperator = op
    while True:
        if len(consumer.output_dependencies) != 1:
            return None
        (consumer,) = consumer.output_dependencies
        if not isinstance(consumer, UnionOperator):
            break
    if not isinstance(
        consumer, ExperimentalActorPoolMapOperator
    ) or _is_streaming_repartition(consumer):
        return None
    return consumer


def _producers(op: PhysicalOperator) -> List[PhysicalOperator]:
    """The ops whose outputs reach ``op`` as inputs, looking through ``Union``
    ops."""
    producers: List[PhysicalOperator] = []
    for upstream in op.input_dependencies:
        if isinstance(upstream, UnionOperator):
            producers.extend(_producers(upstream))
        else:
            producers.append(upstream)
    return producers


def _is_streaming_repartition(op: PhysicalOperator) -> bool:
    """Whether ``op`` runs a streaming repartition (alone or fused)."""
    return any(
        isinstance(logical_op, StreamingRepartition)
        for logical_op in op._logical_operators
    )
