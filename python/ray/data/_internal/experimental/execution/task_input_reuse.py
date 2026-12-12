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
   - the bank still charges it to a live actor (a cross-node input stays
     charged to its producer until the task is done), or
   - it is an orphan (a same-node input stops being charged when the task is
     submitted), and an actor on its node with output budget to spare adopts
     it: one of the producer operator's, else one of the failed task's own
     operator's.

The check changes no state and makes every reuse decision. Lineage
reconstruction only accepts the result:

- every input reusable: the task is queued again on its own input, and nothing
  else re-runs;
- some reusable: they are withheld in the producer operator like re-made
  blocks, and the task is released once the missing ones are rebuilt;
- none reusable: every input is rebuilt.

The decisions live here. ``ExperimentalActorPoolMapOperator`` offers small
operations on its own state (which of its actors can adopt a block, keep
blocks charged through an abort, withhold them, stamp a re-run), and the
shared lineage reconstruction code only passes the result through.
"""

import logging
from dataclasses import dataclass, replace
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
from ray.data._internal.logging import TRACE
from ray.exceptions import ObjectLostError, RayActorError, RayTaskError
from ray.experimental.locations import get_local_object_locations

if TYPE_CHECKING:
    from ray.data._internal.execution.interfaces.common import ActorId
    from ray.data._internal.execution.lineage_tracker import (
        BlockId,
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
    def block_id(self) -> "BlockId":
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
        the plans to it instead of queueing another, and keep charged only the
        blocks the queued input shares with the failed attempt. Returns
        whether it joined. Call right before the abort."""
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
    """Which inputs of a failed task its re-run can use as they are (see the
    module docstring). Changes no state.

    Args:
        op: The operator that ran the task.
        task: The failed task.
        lineage_tracker: Says which plans already re-run the task, and which
            tasks made its inputs.
        error: The task's error.

    Returns:
        The kept inputs and what the executor needs to keep them, or None to
        rebuild every input as lineage reconstruction does without reuse.
    """
    # Imported here: the operator imports this module's types.
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
        ExperimentalActorPoolMapOperator,
    )

    lineage_task_id = task.lineage_task_id
    if not isinstance(op, ExperimentalActorPoolMapOperator) or lineage_task_id is None:
        return None

    def log_declined(reason: str, *args: Any) -> None:
        logger.log(
            TRACE,
            "[lineage-reconstruction] Task %s reuses none of its inputs: " + reason,
            lineage_task_id,
            *args,
        )
        return None

    # Lineage reconstruction batches plans that re-run the same task into one
    # re-run. Reuse would queue a second one.
    served_plans = task.reconstruction_plan_ids
    if len(served_plans) > 1:
        return log_declined("it serves %d plans.", len(served_plans))
    other_plans = lineage_tracker.plans_involving(lineage_task_id) - served_plans
    if other_plans:
        return log_declined("plans %s re-run it.", ", ".join(sorted(other_plans)))

    task_index = task.task_index()
    task_input = op.running_task_input(task_index)
    if task_input is None or not task_input.blocks:
        return log_declined("its input is not kept.")
    try:
        dependencies = lineage_tracker.task_input_dependencies(lineage_task_id)
    except ValueError:
        return log_declined("its dependencies are not tracked.")
    if len(dependencies) != len(task_input.blocks):
        return log_declined(
            "%d input blocks but %d dependencies.",
            len(task_input.blocks),
            len(dependencies),
        )

    # The producer withholds the kept inputs, so it must have made them all.
    producer_op = op.input_dependencies[0] if len(op.input_dependencies) == 1 else None
    if not isinstance(producer_op, ExperimentalActorPoolMapOperator) or not all(
        producer_op.owns_data_task(dependency.parent_lineage_task_id)
        for dependency in dependencies
    ):
        return log_declined("its upstream operator didn't produce every input.")
    # The plan is already rebuilding this task's inputs (a later failure
    # traced through it while it ran): let that rebuild supply them all.
    if any(producer_op.withholds_any(plan, dependencies) for plan in served_plans):
        return log_declined("a rebuild of its inputs is already withheld.")

    alive = _alive_inputs(task_input, dependencies, error)
    if len(alive) == len(dependencies) and not _own_actor_died(error):
        # One of the inputs holds the error, and nothing says which.
        return log_declined("an input holds the error.")
    kept = _chargeable_inputs(alive, op, producer_op, task_index)
    if not kept:
        return log_declined(
            "none of its %d live input(s) can be charged to an actor.", len(alive)
        )
    logger.debug(
        "[lineage-reconstruction] Task %s reuses %d of its %d input block(s).",
        lineage_task_id,
        len(kept),
        len(dependencies),
    )
    return ReusableInputs(
        lineage_task_id=lineage_task_id,
        task_index=task_index,
        task_input=task_input,
        kept=kept,
        consumer_op=op,
        producer_op=producer_op,
    )


def _alive_inputs(
    task_input: RefBundle,
    dependencies: List["ParentBlockOutput"],
    error: Exception,
) -> List[KeptInput]:
    """The task's input blocks that are still alive, each as a one-block
    bundle."""
    # A block is alive only if its primary copy is: once that is gone the
    # owner marks the object failed, even if a secondary copy survives. The
    # driver owns every block, so the lookup is local.
    # ``Any``: block refs are typed ``ray.types.ObjectRef``, which the lookup
    # doesn't accept and which declares no ``hex``.
    refs: List[Any] = [entry.ref for entry in task_input.blocks]
    locations: Dict[Any, Dict[str, Any]] = get_local_object_locations(refs)
    lost_object_id = _lost_object_id(error)
    slices = cast(Tuple[Optional[BlockSlice], ...], task_input.slices)
    alive: List[KeptInput] = []
    for dependency, entry, block_slice, ref in zip(
        dependencies, task_input.blocks, slices, refs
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
                    owns_blocks=task_input.owns_blocks,
                    schema=task_input.schema,
                    slices=(block_slice,),
                ),
            )
        )
    return alive


def _chargeable_inputs(
    alive: List[KeptInput],
    consumer_op: "ExperimentalActorPoolMapOperator",
    producer_op: "ExperimentalActorPoolMapOperator",
    task_index: int,
) -> List[KeptInput]:
    """The ``alive`` inputs some actor can be charged for until the re-run
    takes them, with the actor that adopts each orphan."""
    bank = consumer_op.resource_bank
    kept: List[KeptInput] = []
    orphans: List[KeptInput] = []
    for candidate in alive:
        (entry,) = candidate.bundle.blocks
        charged_to = bank.producer_actor_id(ref=entry.ref)
        if charged_to is None:
            orphans.append(candidate)
        # Still charged to a live actor: the producer, or a consumer actor that
        # adopted it for an earlier re-run of this task.
        elif producer_op.actor_pool.has_actor(
            charged_to
        ) or consumer_op.actor_pool.has_actor(charged_to):
            kept.append(candidate)

    # Orphans go to a producer actor on their node first, then to one of the
    # consumer's. Not to the actor that ran the failed task: it may be dead.
    for adopter_op, failed_task_index in (
        (producer_op, None),
        (consumer_op, task_index),
    ):
        adopters = adopter_op.assign_adopters(
            [orphan.bundle.blocks[0].metadata for orphan in orphans],
            failed_task_index=failed_task_index,
        )
        unassigned = []
        for orphan, adopter in zip(orphans, adopters):
            if adopter is None:
                unassigned.append(orphan)
            else:
                kept.append(replace(orphan, adopter=adopter, adopter_op=adopter_op))
        orphans = unassigned

    # Restore the input order.
    order = {candidate.dependency: index for index, candidate in enumerate(alive)}
    return sorted(kept, key=lambda kept_input: order[kept_input.dependency])
