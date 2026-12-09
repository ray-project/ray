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
  output budget, so the loop doesn't busy-spin under backpressure.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from typing import TYPE_CHECKING, DefaultDict, Dict, List, Optional, Tuple

import ray
from ray.data._internal.execution.interfaces.physical_operator import (
    DataOpTask,
    MetadataOpTask,
    OpTask,
    TaskPullResponse,
    Waitable,
    is_data_lineage_recoverable_error,
    is_task_resubmittable_error,
)
from ray.data._internal.execution.metadata_fetcher import MetadataFetcher
from ray.data._internal.execution.streaming_executor_state import (
    WAIT_FOR_TASK_COMPLETION_TIMEOUT_S,
    CompletedTasks,
    OpState,
    Topology,
    _clear_downstream_completion_state,
    _handle_data_op_task_exception,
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


def _can_resubmit(task: DataOpTask, state: OpState, error: Exception) -> bool:
    """Whether ``task`` can be resubmitted on its own input after failing with
    ``error``, rather than counting against ``max_errored_blocks``.

    Only a running task of a single-input actor-only map operator whose own
    worker was OOM-killed. A reconstruction attempt serves plans, which a rerun
    can't. The rerun reuses the task's index, which only this operator's output
    queue allows: it ignores ``preserve_order``, so an aborted index finalizes no
    ordering slot.
    """
    return (
        is_task_resubmittable_error(error)
        and isinstance(state.op, ExperimentalActorPoolMapOperator)
        and len(state.op.input_dependencies) == 1
        and not task.has_finished
        and not task.reconstruction_plan_ids
    )


def resubmit_task(
    *,
    topology: Topology,
    state: OpState,
    task: DataOpTask,
    error: Exception,
) -> None:
    """Resubmit a task on its own input after its worker was OOM-killed.

    This isn't lineage reconstruction: it opens no plan, and it works with lineage
    tracking off, so it doesn't touch the lineage tracker: the rerun continues the
    aborted attempt there. The rerun reuses the first attempt's task index and
    drops the outputs earlier attempts already queued (see ``RerunStamp``).

    Args:
        topology: The executor's operator topology.
        state: The state of the operator that ran the task.
        task: The task whose worker was OOM-killed. ``_can_resubmit`` must hold.
        error: The error the task failed with.
    """
    op = state.op
    assert isinstance(op, ExperimentalActorPoolMapOperator), op
    # Read before aborting: aborting drops the task's input.
    rerun_input = op.stamp_task_for_rerun(task)
    rerun_stamp = rerun_input.rerun_stamp
    assert rerun_stamp is not None, rerun_input
    # Abort the task so the operator releases every resource it reserved. It's
    # not counted as failed since it is being resubmitted.
    task.mark_aborted(error, aborted_for_resubmission=True)
    # Clear the completion state of the operator and everything downstream so the
    # resubmitted input can flow through again.
    _clear_downstream_completion_state(topology, op)
    # `OpState.output_queue` of the upstream operator is this operator's input queue.
    topology[op.input_dependencies[0]].add_output(rerun_input)
    logger.warning(
        "Resubmitting task %s of operator %r on its own input after its worker "
        "was OOM-killed; skipping its first %d output(s).",
        rerun_stamp.task_index,
        op.name,
        rerun_stamp.num_outputs_to_skip,
    )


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
        for waitable, (state, task) in active_tasks.items():
            if isinstance(task, DataOpTask) and _has_zero_pull_budget(state, task):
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
                        if _can_resubmit(task, state, e):
                            resubmit_task(
                                topology=topology,
                                state=state,
                                task=task,
                                error=e,
                            )
                        elif is_data_lineage_recoverable_error(e):
                            num_errored_blocks, _ = recover_or_count_lost_output(
                                topology=topology,
                                lineage_tracker=lineage_tracker,
                                state=state,
                                task=task,
                                error=e,
                                max_errored_blocks=max_errored_blocks,
                                num_errored_blocks=num_errored_blocks,
                            )
                        else:
                            num_errored_blocks = _handle_data_op_task_exception(
                                e,
                                state.op.name,
                                max_errored_blocks,
                                num_errored_blocks,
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


def _has_zero_pull_budget(state: OpState, task: DataOpTask) -> bool:
    """Whether ``task``'s operator would let it read nothing this step: its
    pull budget has no bytes or no blocks left."""
    op = state.op
    assert isinstance(op, ExperimentalActorPoolMapOperator), op
    budget = op.task_pull_request(task_idx=task.task_index())
    # ``on_data_ready`` reads while the response is below the budget in both
    # fields, so an empty response not below it means nothing is read.
    return not TaskPullResponse().all_fields_lt(budget)
