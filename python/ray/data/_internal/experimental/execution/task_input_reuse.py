"""Reusing a failed task's inputs that are still alive (actor-only backend).

Before lineage reconstruction recovers a failed task, the executor asks
``get_reusable_task_inputs`` which of the task's input blocks can be used
again as they are. Lineage reconstruction then rebuilds only the others and
re-runs the task once, on the kept and the rebuilt blocks together.

An input block is reusable when both hold:

1. It is alive: its primary copy is still in the object store, and the error
   doesn't name it.
2. Some actor is charged for it until the re-run takes it, so the bytes stay
   accounted for:
   - the bank still charges it to the live actor that produced it, or
   - nothing is charged for it, and an actor on the block's node adopts it:
     an actor of the producer operator, else an actor of the failed task's
     own operator with output budget to spare.

The check changes no state and makes every reuse decision. Lineage
reconstruction only accepts the result:

- every input reusable: the task is queued again on its own input, and nothing
  else re-runs;
- some reusable: they are withheld in the producer operator like re-made
  blocks, and the task is released once the missing ones are rebuilt;
- none reusable: every input is rebuilt.
"""

import logging
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Any,
    Dict,
    FrozenSet,
    List,
    Optional,
    Tuple,
    cast,
)

from ray.data._internal.execution.interfaces import PhysicalOperator, RefBundle
from ray.data._internal.execution.interfaces.physical_operator import DataOpTask
from ray.data._internal.execution.interfaces.ref_bundle import BlockSlice
from ray.exceptions import ObjectLostError, RayActorError, RayTaskError
from ray.experimental.locations import get_local_object_locations

if TYPE_CHECKING:
    from ray.data._internal.execution.interfaces.common import ActorId
    from ray.data._internal.execution.lineage_tracker import (
        LineageTaskId,
        LineageTracker,
        ParentBlockOutput,
        ReconstructionPlanId,
    )
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
        ExperimentalActorPoolMapOperator,
    )

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class KeptInput:
    """One input block a failed task keeps for its re-run."""

    # Which parent output the block is.
    dependency: "ParentBlockOutput"
    # The block, as a one-block bundle.
    bundle: RefBundle
    # The actor that adopts the block, and its operator. None if the block is
    # already charged to an actor.
    adopter: Optional["ActorId"] = None
    adopter_op: Optional["ExperimentalActorPoolMapOperator"] = None

    @property
    def block_id(self) -> str:
        (ref,) = self.bundle.block_refs
        return ref.hex()  # pyrefly: ignore[missing-attribute]


@dataclass
class ReusableInputs:
    """The inputs a failed task keeps for its re-run."""

    lineage_task_id: "LineageTaskId"
    # The failed attempt's index in its operator. A re-run gets a new index,
    # so this is not always the one in the lineage task ID.
    task_index: int
    # The failed attempt's whole input, in order.
    task_input: RefBundle
    kept: List[KeptInput]
    consumer_op: "ExperimentalActorPoolMapOperator"
    producer_op: "ExperimentalActorPoolMapOperator"

    @property
    def all_reusable(self) -> bool:
        return len(self.kept) == len(self.task_input.blocks)

    @property
    def dependencies(self) -> FrozenSet["ParentBlockOutput"]:
        return frozenset(kept_input.dependency for kept_input in self.kept)

    def join_queued_rerun(
        self, reconstruction_plan_ids: AbstractSet["ReconstructionPlanId"]
    ) -> bool:
        """If a re-run of the task on its whole input is already queued, add
        the plans to it instead of queueing another. Returns whether it did.

        The failed attempt then keeps charged only the blocks the queued input
        shares with it; its abort releases the rest.
        """
        if not self.all_reusable or not (
            self.consumer_op.join_queued_reconstruction_task(
                self.lineage_task_id, reconstruction_plan_ids
            )
        ):
            return False
        queued = self.consumer_op.queued_rerun_block_ids(self.lineage_task_id)
        self.consumer_op.commit_kept_inputs(
            self.task_index, [k for k in self.kept if k.block_id in queued]
        )
        return True

    def commit(self) -> None:
        """Keep the kept inputs charged through the failed attempt's abort.
        Call right before the abort."""
        self.consumer_op.commit_kept_inputs(self.task_index, self.kept)

    def stamp_task_input(
        self, reconstruction_plan_ids: AbstractSet["ReconstructionPlanId"]
    ) -> RefBundle:
        """The task's own input, stamped to re-run it for the plans."""
        return self.consumer_op.stamp_rerun_input(
            self.lineage_task_id, reconstruction_plan_ids, self.task_input
        )

    def withhold_until_rebuilt(
        self, reconstruction_plan_id: "ReconstructionPlanId"
    ) -> None:
        """Hand the kept inputs to the producer operator, which releases them
        to the task together with the rebuilt ones."""
        self.producer_op.withhold_kept_inputs(reconstruction_plan_id, self.kept)


def _own_actor_died(error: Exception) -> bool:
    """Whether the failed task's own actor died, not an input's producer.

    A producer's death is stored in the input object, and reading it raises
    the error wrapped in ``RayTaskError``. Only the task's own actor's death
    is raised bare.
    """
    return isinstance(error, RayActorError) and not isinstance(error, RayTaskError)


def _lost_object_id(error: Exception) -> Optional[str]:
    """The object the error reports as lost, if any."""
    for candidate in (error, getattr(error, "cause", None)):
        if isinstance(candidate, ObjectLostError):
            return candidate.object_ref_hex
    return None


def get_reusable_task_inputs(
    *,
    op: PhysicalOperator,
    task: DataOpTask,
    lineage_tracker: "LineageTracker",
    error: Exception,
) -> Optional[ReusableInputs]:
    """The inputs of the failed ``task`` of ``op`` that its re-run can use as
    they are (see the module docstring). Changes no state.

    Args:
        op: The failed task's operator.
        task: The failed task.
        lineage_tracker: The tracker recording the dataset's task lineage.
        error: The error the task failed with.

    Returns:
        The reusable inputs, or ``None`` if there are none.
    """
    # Imported here: the operator imports this module's types.
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
        ExperimentalActorPoolMapOperator,
    )

    if not isinstance(op, ExperimentalActorPoolMapOperator):
        return None
    lineage_task_id = task.lineage_task_id
    if lineage_task_id is None:
        return None

    def none_reusable(reason: str, *args: Any) -> None:
        logger.debug(
            "[lineage-reconstruction] Task %s reuses none of its inputs: " + reason,
            lineage_task_id,
            *args,
        )
        return None

    # Lineage reconstruction batches plans that re-run the same task into one
    # re-run. Reuse would queue a second one.
    served_plans = task.reconstruction_plan_ids
    if len(served_plans) > 1:
        return none_reusable("it serves %d plans.", len(served_plans))
    other_plans = lineage_tracker.plans_involving(lineage_task_id) - served_plans
    if other_plans:
        return none_reusable(
            "plan(s) %s already re-run it.", ", ".join(sorted(other_plans))
        )
    task_index = task.task_index()
    inputs = op.running_task_input(task_index)
    if inputs is None or not inputs.blocks:
        return none_reusable("its input is not kept.")
    try:
        dependencies = lineage_tracker.task_input_dependencies(lineage_task_id)
    except ValueError:
        return none_reusable("its dependencies are not tracked.")
    if len(dependencies) != len(inputs.blocks):
        return none_reusable(
            "%d input blocks but %d dependencies.",
            len(inputs.blocks),
            len(dependencies),
        )
    # The producer withholds the kept inputs, so it must have made them all.
    producer_op = op.input_dependencies[0] if len(op.input_dependencies) == 1 else None
    if not isinstance(producer_op, ExperimentalActorPoolMapOperator) or not all(
        producer_op.owns_data_task(dependency.parent_lineage_task_id)
        for dependency in dependencies
    ):
        return none_reusable("its upstream operator didn't produce every input.")
    # The plan is already rebuilding this task's inputs (a later failure
    # traced through it while it ran): let that rebuild supply them all.
    if any(producer_op.withholds_any(plan, dependencies) for plan in served_plans):
        return none_reusable("a rebuild of its inputs is already withheld.")

    # A block is alive only if its primary copy is: once that is gone the
    # owner marks the object failed, even if a secondary copy survives. The
    # driver owns every block, so the lookup is local.
    # ``Any``: block refs are typed ``ray.types.ObjectRef``, which the lookup
    # doesn't accept and which declares no ``hex``.
    refs: List[Any] = [entry.ref for entry in inputs.blocks]
    locations: Dict[Any, Dict[str, Any]] = get_local_object_locations(refs)
    lost_object_id = _lost_object_id(error)
    alive: List[KeptInput] = []
    slices = cast(Tuple[Optional[BlockSlice], ...], inputs.slices)
    for dependency, entry, block_slice, ref in zip(
        dependencies, inputs.blocks, slices, refs
    ):
        node_ids = (locations.get(ref) or {}).get("node_ids") or []
        primary = entry.metadata.node_id
        if (
            not node_ids
            or (primary is not None and primary not in node_ids)
            or ref.hex() == lost_object_id
        ):
            continue
        alive.append(
            KeptInput(
                dependency=dependency,
                bundle=RefBundle(
                    blocks=(entry,),
                    owns_blocks=inputs.owns_blocks,
                    schema=inputs.schema,
                    slices=(block_slice,),
                ),
            )
        )
    num_lost = len(refs) - len(alive)
    if num_lost == 0 and not _own_actor_died(error):
        # One of the inputs holds the error, and nothing says which.
        return none_reusable("an input holds the error.")

    kept = op.claim_inputs_to_keep(
        task_index=task_index, alive=alive, producer_op=producer_op
    )
    if not kept:
        return none_reusable(
            "%d of %d block(s) are lost and none of the %d alive can be kept "
            "charged.",
            num_lost,
            len(refs),
            len(alive),
        )
    logger.debug(
        "[lineage-reconstruction] Task %s can reuse %d of its %d input block(s).",
        lineage_task_id,
        len(kept),
        len(refs),
    )
    return ReusableInputs(
        lineage_task_id=lineage_task_id,
        task_index=task_index,
        task_input=inputs,
        kept=kept,
        consumer_op=op,
        producer_op=producer_op,
    )
