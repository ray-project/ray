"""Reusing a failed task's inputs that are still alive (actor-only backend).

Before lineage reconstruction recovers a failed task, the executor asks
``select_reused_inputs`` which of the task's input blocks its re-run can use
as they are. Lineage reconstruction then rebuilds only the others.

An input block is reused when all of these hold:

1. Reuse is logically safe: the lineage tracker plans the task's re-run for
   one plan only (``LineageTracker.inputs_if_reusable``), and the producer
   operator does not already withhold a rebuild of the task's inputs.
2. It is alive: its primary copy is still in the object store, and the error
   doesn't name it.
3. An actor of the producer operator is charged for it until the re-run takes
   it, so the bytes stay accounted for:
   - the bank still charges it to a live producer actor (a cross-node input
     stays charged to its producer until the task is done), or
   - it is an orphan (a same-node input stops being charged when the task
     takes it), and a producer actor on its node, with output budget to spare,
     adopts it.

The selection changes no state. Lineage reconstruction registers the failed
task with the reused inputs, so it doesn't re-run their parents, and then hands
them to the producer operator (``withhold_reused_inputs``) right before it
aborts the failed attempt. The producer withholds them like re-produced
outputs, and releases the task's input set through the same check that
releases any child reconstruction task: at once if every input is reused,
otherwise when the last rebuilt input arrives.
"""

import logging
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Dict, FrozenSet, List, Optional, Tuple, cast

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
    )
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
        ExperimentalActorPoolMapOperator,
    )

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ReusedInput:
    """One input block of a failed task that its re-run reuses."""

    # Which parent output the block is.
    slot: "ParentBlockOutput"
    # The block, as a one-block bundle with the failed task's slice of it.
    bundle: RefBundle
    # The producer actor that adopts the block. None if the bank already
    # charges it to a live producer actor.
    adopter: Optional["ActorId"] = None

    @property
    def block_id(self) -> "BlockId":
        (ref,) = self.bundle.block_refs
        return ref.hex()  # pyrefly: ignore[missing-attribute]


@dataclass(frozen=True)
class InputReuse:
    """The inputs a failed task's re-run reuses, and where they go."""

    # The operator that produced every input of the task, which withholds the
    # reused ones until the task's input set is complete.
    producer_op: "ExperimentalActorPoolMapOperator"
    # The failed task.
    lineage_task_id: "LineageTaskId"
    # Every input of the task, in its first attempt's order.
    slots: Tuple["ParentBlockOutput", ...]
    # The inputs it reuses, in input order. Never empty.
    reused_inputs: Tuple[ReusedInput, ...]

    @property
    def reused_slots(self) -> FrozenSet["ParentBlockOutput"]:
        return frozenset(reused.slot for reused in self.reused_inputs)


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


def select_reused_inputs(
    *,
    op: PhysicalOperator,
    task: DataOpTask,
    lineage_tracker: "LineageTracker",
    error: Exception,
) -> Optional[InputReuse]:
    """Which inputs of a failed task its re-run reuses (see the module
    docstring). Changes no state other than applying consumption reports the
    bank already queued.

    Call before the task is aborted, while its input is still recorded.

    Args:
        op: The operator that ran the task.
        task: The failed task.
        lineage_tracker: Says whether the task's re-run may reuse inputs, and
            which parent output each input is.
        error: The task's error.

    Returns:
        The inputs to reuse, or None to rebuild every input as lineage
        reconstruction does without reuse.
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

    served_plan_ids = task.reconstruction_plan_ids
    slots = lineage_tracker.inputs_if_reusable(lineage_task_id, served_plan_ids)
    if slots is None:
        return log_declined("it serves several plans, or another plan re-runs it.")

    task_input = op.running_task_input(task.task_index())
    if task_input is None or not task_input.blocks:
        return log_declined("its input is not recorded.")
    if len(slots) != len(task_input.blocks):
        return log_declined(
            "%d input blocks but %d tracked inputs.",
            len(task_input.blocks),
            len(slots),
        )

    # The producer withholds the reused inputs, so it must have made them all.
    producer_op = op.input_dependencies[0] if len(op.input_dependencies) == 1 else None
    if not isinstance(producer_op, ExperimentalActorPoolMapOperator) or not all(
        producer_op.owns_data_task(slot.parent_lineage_task_id) for slot in slots
    ):
        return log_declined("its upstream operator didn't produce every input.")
    # The plan already rebuilds this task's inputs (a later failure traced
    # through it while it ran): let that rebuild supply them all. A fresh
    # attempt's plan is keyed by the task.
    if producer_op.withholds_any(served_plan_ids or {lineage_task_id}, slots):
        return log_declined("a rebuild of its inputs is already withheld.")

    alive = _alive_inputs(task_input, slots, error)
    if len(alive) == len(slots) and not _own_actor_died(error):
        # One of the inputs holds the error, and nothing says which.
        return log_declined("an input holds the error.")
    # A consumer that took a same-node input reported it consumed, which the
    # bank applies later. Apply it now, so an input it stops charging is seen
    # as the orphan it is, not as charged to its producer.
    producer_op.resource_bank.drain_consumed_blocks()
    reused_inputs = _chargeable_inputs(alive, producer_op)
    if not reused_inputs:
        return log_declined(
            "none of its %d live input(s) can be charged to an actor.", len(alive)
        )
    return InputReuse(
        producer_op=producer_op,
        lineage_task_id=lineage_task_id,
        slots=tuple(slots),
        reused_inputs=tuple(reused_inputs),
    )


def _alive_inputs(
    task_input: RefBundle,
    slots: List["ParentBlockOutput"],
    error: Exception,
) -> List[ReusedInput]:
    """The task's input blocks that are still alive, each as a one-block
    bundle.

    A location lookup is a snapshot: a block can still be lost after it. The
    re-run then fails reading it, and a second round of reconstruction
    rebuilds it.
    """
    # A block is alive only if its primary copy is: once that is gone the
    # owner marks the object failed, even if a secondary copy survives. The
    # driver owns every block, so the lookup is local.
    # ``Any``: block refs are typed ``ray.types.ObjectRef``, which the lookup
    # doesn't accept and which declares no ``hex``.
    refs: List[Any] = [entry.ref for entry in task_input.blocks]
    locations: Dict[Any, Dict[str, Any]] = get_local_object_locations(refs)
    lost_object_id = _lost_object_id(error)
    slices = cast(Tuple[Optional[BlockSlice], ...], task_input.slices)
    alive: List[ReusedInput] = []
    for slot, entry, block_slice, ref in zip(slots, task_input.blocks, slices, refs):
        node_ids = (locations.get(ref) or {}).get("node_ids") or []
        primary = entry.metadata.node_id
        if (
            not node_ids
            or (primary is not None and primary not in node_ids)
            or ref.hex() == lost_object_id
        ):
            continue
        alive.append(
            ReusedInput(
                slot=slot,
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
    alive: List[ReusedInput],
    producer_op: "ExperimentalActorPoolMapOperator",
) -> List[ReusedInput]:
    """The ``alive`` inputs an actor of the producer operator can be charged
    for until the re-run takes them, with the actor that adopts each orphan,
    in input order."""
    bank = producer_op.resource_bank
    chargeable: List[ReusedInput] = []
    orphans: List[ReusedInput] = []
    for candidate in alive:
        (entry,) = candidate.bundle.blocks
        charged_to = bank.producer_actor_id(ref=entry.ref)
        if charged_to is None:
            orphans.append(candidate)
        elif producer_op.actor_pool.has_actor(charged_to):
            chargeable.append(candidate)

    adopters = producer_op.assign_adopters(
        [orphan.bundle.blocks[0].metadata for orphan in orphans]
    )
    chargeable.extend(
        replace(orphan, adopter=adopter)
        for orphan, adopter in zip(orphans, adopters)
        if adopter is not None
    )

    order = {candidate.slot: index for index, candidate in enumerate(alive)}
    return sorted(chargeable, key=lambda reused: order[reused.slot])
