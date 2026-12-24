"""Task-completion processing for the actor-only scheduling loop.

Differences from the standard ``process_completed_tasks``:

- Each ready data task is read up to the budget its operator quotes for it
  (``task_pull_request``: bytes AND blocks), instead of a per-operator byte
  budget handed down by backpressure policies. The actor-only loop consults no
  backpressure policies -- admission is owned by the per-actor budgets.
- An operator's actor-readiness ``MetadataOpTask``s are processed before its
  ``DataOpTask``s, so a block-level abort cannot leave pending actors stranded.
- Inputs are moved from an operator's inqueue into the operator eagerly here
  (the operator only enqueues; dispatch happens in the executor's launch phase).
- A data task whose operator quotes it a zero pull budget is left out of
  ``ray.wait``, as the standard loop leaves out a task whose operator has no
  object store budget, so the loop doesn't busy-spin under backpressure.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from typing import TYPE_CHECKING, DefaultDict, Dict, List, Optional, Tuple

import ray
from ray.data._internal.execution.interfaces.common import ActorId
from ray.data._internal.execution.interfaces.physical_operator import (
    DataOpTask,
    MetadataOpTask,
    OpTask,
    TaskPullResponse,
    Waitable,
)
from ray.data._internal.execution.metadata_fetcher import MetadataFetcher
from ray.data._internal.execution.streaming_executor_state import (
    WAIT_FOR_TASK_COMPLETION_TIMEOUT_S,
    CompletedTasks,
    OpState,
    Topology,
    recover_or_count_lost_output,
    route_metadata_fetch_failures,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
)
from ray.exceptions import RayError

if TYPE_CHECKING:
    from ray.data._internal.execution.lineage_tracker import LineageTracker

logger = logging.getLogger(__name__)

__all__ = ["process_completed_tasks"]


def process_completed_tasks(
    *,
    topology: Topology,
    max_errored_blocks: int,
    metadata_fetcher: MetadataFetcher,
    lineage_tracker: Optional["LineageTracker"] = None,
) -> CompletedTasks:
    """Process newly completed tasks and move queued inputs into operators.
    Call ``update_operator_states()`` afterwards.

    Args:
        topology: The topology of operators.
        max_errored_blocks: Max number of errored blocks to allow, unlimited if
            negative.
        metadata_fetcher: Resolves pulled ``(block_ref, meta_ref)`` pairs into
            emitted RefBundles (inline, or deferred to a background thread).
        lineage_tracker: Ray Data lineage tracker. A lost output or a dead
            actor on a tracked task starts lineage reconstruction instead of
            counting an errored block.

    Returns:
        The number of errored blocks, and whether the call was idle: no task
        could be waited on and no task output was read.
    """
    # All active tasks, keyed by their waitables.
    active_tasks: Dict[Waitable, Tuple[OpState, OpTask]] = {}
    for op, state in topology.items():
        for task in op.get_active_tasks():
            active_tasks[task.get_waitable()] = (state, task)

    num_errored_blocks = 0
    waitables: List[Waitable] = []
    num_blocks_read = 0.0
    if active_tasks:
        # A data task whose operator quotes it a zero pull budget can't be
        # read, yet its streaming generator usually has its next output ready,
        # so waiting on it would return at once and busy-spin the scheduling
        # loop. Wait only on the other tasks; if there are none, the loop waits
        # at the end of its step instead. Still process the zero-budget tasks
        # below so ``on_data_ready`` keeps tracking their backpressure time.
        output_backpressured: List[Waitable] = []
        # An actor's tasks share its pull budget, and nothing reads or submits
        # during this pass, so check each actor once.
        zero_budget_by_actor: Dict[ActorId, bool] = {}
        for waitable, (state, task) in active_tasks.items():
            if isinstance(task, DataOpTask) and _has_zero_pull_budget(
                state, task, zero_budget_by_actor
            ):
                output_backpressured.append(waitable)
            else:
                waitables.append(waitable)

        ready: List[Waitable] = []
        if waitables:
            ready, _ = ray.wait(
                waitables,
                num_returns=len(waitables),
                fetch_local=False,
                timeout=WAIT_FOR_TASK_COMPLETION_TIMEOUT_S,
            )
        ready += output_backpressured

        ready_tasks_by_op: DefaultDict[OpState, List[OpTask]] = defaultdict(list)
        for ref in ready:
            state, task = active_tasks[ref]
            ready_tasks_by_op[state].append(task)

        # Consumers first: their pulls free producer budget for this same tick.
        for op, state in reversed(topology.items()):
            ready_tasks = ready_tasks_by_op[state]
            if not ready_tasks:
                continue
            assert isinstance(op, ExperimentalActorPoolMapOperator), op
            op_data_tasks: List[DataOpTask] = []
            try:
                for task in ready_tasks:
                    if not isinstance(task, MetadataOpTask):
                        continue
                    try:
                        task.on_task_finished()
                    except RayError:
                        # Init deaths are charged in ``_on_actor_init_death``;
                        # one that reaches here exhausted
                        # ``max_consecutive_actor_init_deaths``.
                        raise
                    except Exception:
                        # The readiness probe of an actor that failed to START
                        # for a non-Ray reason (e.g. its budget couldn't be
                        # derived). The pool has already dropped the pending
                        # entry; the sizer re-places on its next tick, so this
                        # must not abort the loop.
                        logger.debug(
                            f"An actor of {op.name} failed to start; "
                            "reconciling on the next sizing tick.",
                            exc_info=True,
                        )

                for task in ready_tasks:
                    if not isinstance(task, DataOpTask):
                        continue
                    try:
                        response = task.on_data_ready(
                            max_to_read=op.task_pull_request(
                                task_idx=task.task_index()
                            ),
                            metadata_fetcher=metadata_fetcher,
                        )
                        op_data_tasks.append(task)
                        num_blocks_read += response.blocks_read
                    except Exception as e:
                        num_errored_blocks, _ = recover_or_count_lost_output(
                            topology=topology,
                            lineage_tracker=lineage_tracker,
                            state=state,
                            task=task,
                            error=e,
                            max_errored_blocks=max_errored_blocks,
                            num_errored_blocks=num_errored_blocks,
                        )
            finally:
                # Hand this op's deferred pairs to the fetcher and register
                # end-of-stream tasks for a postponed done-callback (a no-op in
                # inline mode). In a ``finally`` so a thrown error cannot strand
                # pairs already deferred this iteration.
                metadata_fetcher.submit(state, op_data_tasks)

    # Emit whatever is ready and fire postponed done callbacks --
    # unconditionally, even with no active tasks: pairs deferred in earlier
    # iterations can still have metadata land now, and gating on
    # ``active_tasks`` would strand them. Deferred fetch failures share the
    # ``max_errored_blocks`` accounting with inline errors.
    num_errored_blocks = route_metadata_fetch_failures(
        topology=topology,
        lineage_tracker=lineage_tracker,
        metadata_fetcher=metadata_fetcher,
        max_errored_blocks=max_errored_blocks,
        num_errored_blocks=num_errored_blocks,
    )

    for op, op_state in topology.items():
        while op.has_next():
            op_state.add_output(op.get_next())

        # A completed operator (e.g. an early-finishing limit) must not be fed
        # further inputs.
        if not op.has_completed():
            while op_state.has_pending_input_bundles():
                op_state.move_input_into_op()

    return CompletedTasks(
        num_errored_blocks, idle=not waitables and num_blocks_read == 0
    )


def _has_zero_pull_budget(
    state: OpState, task: DataOpTask, zero_budget_by_actor: Dict[ActorId, bool]
) -> bool:
    """Whether ``task``'s operator would let it read nothing this step: its
    pull budget has no bytes or no blocks left.

    Args:
        state: The state of the task's operator.
        task: The data task.
        zero_budget_by_actor: Answers already worked out this pass, by actor.
            The answer for ``task``'s actor is added to it.

    Returns:
        Whether the task's actor has no pull budget left.
    """
    op = state.op
    assert isinstance(op, ExperimentalActorPoolMapOperator), op
    actor_id = op.task_actor_id(task.task_index())
    if actor_id not in zero_budget_by_actor:
        budget = op.task_pull_request(task_idx=task.task_index())
        # ``on_data_ready`` reads while the response is below the budget in
        # both fields, so an empty response not below it means nothing is read.
        zero_budget_by_actor[actor_id] = not TaskPullResponse().all_fields_lt(budget)
    return zero_budget_by_actor[actor_id]
