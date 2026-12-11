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
    List,
    Optional,
    Tuple,
    cast,
)

from ray.data._internal.execution.interfaces import PhysicalOperator, RefBundle
from ray.data._internal.execution.interfaces.physical_operator import DataOpTask
from ray.data._internal.execution.interfaces.ref_bundle import BlockSlice
from ray.data._internal.execution.operators.lineage_reconstruction_mixin import (
    ClaimedInput,
    LineageReconstructionMixin,
    SurvivingInput,
)
from ray.exceptions import ObjectLostError, RayActorError, RayTaskError
from ray.experimental.locations import get_local_object_locations

if TYPE_CHECKING:
    from ray.data._internal.execution.lineage_tracker import (
        LineageTaskId,
        LineageTracker,
        ParentBlockOutput,
        ReconstructionPlanId,
    )

logger = logging.getLogger(__name__)


@dataclass
class ReusableInputs:
    """The inputs a failed task keeps for its re-run."""

    # The failed task, and its index in its operator.
    lineage_task_id: "LineageTaskId"
    task_index: int
    # The kept inputs, and who is charged for each.
    claims: List[ClaimedInput]
    # The failed task's operator.
    consumer_op: LineageReconstructionMixin
    # The operator that produced every input of the task.
    producer_op: LineageReconstructionMixin
    # The task's whole input, in its original order, when every input is kept.
    whole_input: Optional[RefBundle] = None

    @property
    def all_reusable(self) -> bool:
        """Whether every input is kept, so nothing has to be rebuilt."""
        return self.whole_input is not None

    @property
    def kept(self) -> Dict["ParentBlockOutput", RefBundle]:
        """The kept inputs, each a one-block bundle, by the output it is."""
        return {c.survivor.dependency: c.survivor.bundle for c in self.claims}

    def keep_charged(
        self, reconstruction_plan_ids: AbstractSet["ReconstructionPlanId"]
    ) -> bool:
        """Keep the kept inputs charged through the abort of the failed
        attempt. Call once reconstruction can start, right before the abort.

        Args:
            reconstruction_plan_ids: The plans the task's re-run serves.

        Returns:
            Whether the task still needs a re-run. False if a re-run of it was
            already queued and now serves these plans too.
        """
        if self.all_reusable and self.consumer_op.join_queued_reconstruction_task(
            self.lineage_task_id, reconstruction_plan_ids
        ):
            # Plans that became ready at different times can release the same
            # blocks, so the queued input can share blocks with this attempt's.
            # Keep those charged for it; the abort releases the rest.
            queued = self.consumer_op.queued_input_block_ids(self.lineage_task_id)
            self.consumer_op.commit_claimed_inputs(
                self.task_index, [c for c in self.claims if c.block_id in queued]
            )
            return False
        self.consumer_op.commit_claimed_inputs(self.task_index, self.claims)
        return True

    def stamp_whole_input(
        self, reconstruction_plan_ids: AbstractSet["ReconstructionPlanId"]
    ) -> RefBundle:
        """The task's own input, stamped to re-run it for
        ``reconstruction_plan_ids``."""
        assert self.whole_input is not None, self.lineage_task_id
        return self.consumer_op.stamp_restart_task(
            self.lineage_task_id, reconstruction_plan_ids, self.whole_input
        )

    def withhold_until_rebuilt(
        self, reconstruction_plan_id: "ReconstructionPlanId"
    ) -> None:
        """Hand the kept inputs to the producer operator, which releases them
        to the task together with the rebuilt ones."""
        self.producer_op.seed_reused_inputs(
            reconstruction_plan_id=reconstruction_plan_id,
            failed_lineage_task_id=self.lineage_task_id,
            reused=self.kept,
        )


def is_own_actor_death(error: Exception) -> bool:
    """Whether ``error`` says the actor running the failed task died, rather
    than the producer of one of its inputs.

    Ray raises the two differently:

    - The task's own actor died: a bare ``RayActorError`` (or a subclass such
      as ``ActorDiedError``). Its inputs are untouched, so the task can re-run
      on them.
    - An input's producer actor died: the input object stores that error, and
      reading it raises it wrapped in a ``RayTaskError`` (an instance of both
      classes). That input is lost, so a re-run on the same input would fail
      again.
    """
    return isinstance(error, RayActorError) and not isinstance(error, RayTaskError)


def _failed_object_hex(error: Exception) -> Optional[str]:
    """The object a task failed to read its input from, if ``error`` names one."""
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
        The reusable inputs, or ``None`` if there are none. No input is
        reusable when:
          - the task is already part of a reconstruction plan its attempt
            doesn't serve, or serves several plans: lineage reconstruction
            batches those into one re-run, which reuse would duplicate;
          - the operator doesn't keep the task's input, or it doesn't match the
            task's recorded dependencies;
          - the task's single upstream operator didn't produce every input,
            or already withholds a rebuilt copy of one for the task's plan;
          - every input is alive but the task's own actor didn't die, so one
            of them holds the error;
          - no live input has an actor to charge it to.
    """
    if not isinstance(op, LineageReconstructionMixin):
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
    # The producer withholds the kept inputs and releases them with the
    # rebuilt ones, so one operator must have produced them all.
    producer_op = op.input_dependencies[0] if len(op.input_dependencies) == 1 else None
    if not isinstance(producer_op, LineageReconstructionMixin) or not all(
        producer_op.owns_data_task(dependency.parent_lineage_task_id)
        for dependency in dependencies
    ):
        return none_reusable("its upstream operator didn't produce every input.")
    # A later failure in the plan traced through this attempt while it ran, and
    # its inputs are being rebuilt again: let that rebuild supply them all.
    if any(producer_op.withholds_any(plan, dependencies) for plan in served_plans):
        return none_reusable("a rebuild of its inputs is already withheld.")

    # The driver owns every block, so this is a local lookup. Core drops a dead
    # node's copies when it learns of the death. A block whose primary copy (on
    # the node that made it) is gone is lost even if other copies survive:
    # without Core lineage reconstruction its owner marks it failed, and every
    # later read raises. A block small enough to live in the driver's memory
    # store reports no node either, so it is rebuilt, as without reuse.
    # ``Any``: block refs are typed ``ray.types.ObjectRef``, which neither
    # matches the ``ray.ObjectRef`` the lookup takes nor declares ``hex``.
    refs: List[Any] = [entry.ref for entry in inputs.blocks]
    locations: Dict[Any, Dict[str, Any]] = get_local_object_locations(refs)
    failed_hex = _failed_object_hex(error)
    alive: List[SurvivingInput] = []
    # ``RefBundle.__post_init__`` always fills in ``slices``.
    slices = cast(Tuple[Optional[BlockSlice], ...], inputs.slices)
    for dependency, entry, block_slice, ref in zip(
        dependencies, inputs.blocks, slices, refs
    ):
        node_ids = (locations.get(ref) or {}).get("node_ids") or []
        primary = entry.metadata.node_id
        if (
            not node_ids
            or (primary is not None and primary not in node_ids)
            or ref.hex() == failed_hex
        ):
            continue
        alive.append(
            SurvivingInput(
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
    if num_lost == 0 and not is_own_actor_death(error):
        return none_reusable(
            "all %d input block(s) still have their primary copy, but its own "
            "actor didn't die.",
            len(refs),
        )

    claims = op.claim_surviving_inputs(
        task_index=task_index, survivors=alive, producer_op=producer_op
    )
    if not claims:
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
        len(claims),
        len(refs),
    )
    return ReusableInputs(
        lineage_task_id=lineage_task_id,
        task_index=task_index,
        claims=claims,
        consumer_op=op,
        producer_op=producer_op,
        whole_input=inputs if len(claims) == len(refs) else None,
    )
