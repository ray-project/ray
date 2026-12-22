"""Actor-only-backend rule that decides which ops move their outputs.

The last rule of the physical ruleset
(``ray.data._internal.logical.optimizers``), so it sees the final, fused DAG.
"""
from typing import Dict, List, Type

from ray.data._internal.execution.execution_flags import (
    MOVE_CONSISTENCY_STRICT,
    actor_backend_move_consistency,
    actor_backend_move_enabled,
    actor_only_backend_enabled,
)
from ray.data._internal.execution.interfaces import PhysicalOperator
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
    consumer (produce them with ``_consume_once=True``), and mark when each
    moved block is released from its producer's budget:

    - Eventual consistency: the consumer's pool releases it at submit time.
    - Strict consistency: the producer's actors report it once Ray Core frees
      the producer's copy, and the bank releases it then.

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
        moves: Dict[PhysicalOperator, bool] = {op: _can_move_outputs(op) for op in ops}
        strict = actor_backend_move_consistency(plan.context) == MOVE_CONSISTENCY_STRICT
        # Set every flag, not just the true ones: the optimizer reruns the
        # ruleset until the DAG stops changing, so a flag from an earlier pass
        # may be stale.
        for op in ops:
            op.set_consume_outputs_once(moves[op])
            op.set_report_freed_outputs(strict and moves[op])
            op.set_inputs_moved(
                not strict
                and any(
                    moves.get(upstream, False) for upstream in op.input_dependencies
                )
            )
        return plan

    @classmethod
    def dependencies(cls) -> List[Type[Rule]]:
        # Every built-in physical rule that rewrites the DAG (the others run
        # before these). Without them a dependency-free rule sorts first.
        return [FuseOperators, EnsureLocalAggregateReadsWholePartitions]


def _can_move_outputs(op: ExperimentalActorPoolMapOperator) -> bool:
    """Whether ``op`` can produce its outputs with ``_consume_once=True``.

    A moved block is spent once it is passed to an actor task: Ray Core rejects
    a second submission, a normal task, or a borrow of it. So ``op`` moves its
    outputs only when each one is passed, whole, to exactly one actor task:

    - ``op``'s only consumer is another actor-pool map op. This rules out the
      last op (its outputs leave Ray Data through ``materialize`` or an
      iterator) and ops feeding ``Limit``, ``Union`` or ``OutputSplitter``.
    - Neither ``op`` nor its consumer is a streaming repartition. A strict
      repartition slices a block across two bundles, so its inputs can't move,
      and its outputs are usually handed outside Ray Data (e.g. to Train).
    - The consumer has no ``on_start`` hook (a ``Datasink`` write). The hook may
      probe the first input's schema in a normal task, which can't take a
      moved block.

    Ray Data lineage reconstruction stays correct: it rebuilds a failed task's
    inputs from the seed tasks rather than resubmitting them, and seed inputs
    come from an ``InputDataBuffer`` (``ray.put``), which are never movable.
    Reconstruction tasks themselves don't move their outputs, since one output
    can be released to the same child once per reconstruction plan.
    """
    if len(op.output_dependencies) != 1:
        return False
    (consumer,) = op.output_dependencies
    return (
        isinstance(consumer, ExperimentalActorPoolMapOperator)
        and not _is_streaming_repartition(op)
        and not _is_streaming_repartition(consumer)
        and consumer._on_start is None
    )


def _is_streaming_repartition(op: PhysicalOperator) -> bool:
    """Whether ``op`` runs a streaming repartition (alone or fused)."""
    return any(
        isinstance(logical_op, StreamingRepartition)
        for logical_op in op._logical_operators
    )
