"""The upscale ceiling: the most actors an op may upscale to.

The ceiling is the op's serving actors plus the actors its waiting tasks
need. A waiting task is queued input, or a task in flight that waits behind a
running task on its actor. Slow tasks get an actor per task slot, so they run
in parallel. Fast tasks fill each new actor to its max tasks in flight, so
they wait at fewer actors and keep their locality. An op with no waiting
tasks does not grow.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

from ray.data._internal.execution import execution_flags

if TYPE_CHECKING:
    from ray.data._internal.execution.streaming_executor_state import OpState
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
        ExperimentalActorPoolMapOperator,
    )


def upscale_ceiling(
    *, op: "ExperimentalActorPoolMapOperator", op_state: "OpState"
) -> int:
    """Most actors ``op`` may upscale to: its serving actors plus
    ``backlog_actor_target``, clamped to the pool's [min size, bounded max
    size]."""
    pool = op.actor_pool
    want = pool.num_serving_actors() + backlog_actor_target(op=op, op_state=op_state)
    return min(pool.bounded_max_size(), max(pool.min_size(), want))


def backlog_actor_target(
    *, op: "ExperimentalActorPoolMapOperator", op_state: "OpState"
) -> int:
    """Actors needed for this op's waiting tasks: its queued tasks plus its
    tasks in flight that wait behind a running task.

    Each new actor takes ``max_actor_concurrency`` waiting tasks when the
    op's tasks are slow, and ``max_tasks_in_flight_per_actor`` when they are
    fast (``tasks_are_slow``).
    """
    pool = op.actor_pool
    avg = op.metrics.average_num_inputs_per_task or 1
    queued = math.ceil(op_state.total_enqueued_input_blocks() / avg)
    waiting = queued + pool.num_tasks_waiting_at_actors()
    per_actor = (
        pool.max_actor_concurrency()
        if tasks_are_slow(op)
        else pool.max_tasks_in_flight_per_actor()
    )
    return math.ceil(waiting / max(1, per_actor))


def tasks_are_slow(op: "ExperimentalActorPoolMapOperator") -> bool:
    """Whether ``op``'s tasks take at least
    ``ACTOR_ONLY_SLOW_TASK_THRESHOLD_S`` on average. Tasks count as slow until
    one finishes, and never count as slow while the threshold is unset."""
    threshold_s = execution_flags.ACTOR_ONLY_SLOW_TASK_THRESHOLD_S
    if threshold_s is None:
        return False
    duration_s = op.metrics.average_total_task_completion_time_s
    return duration_s is None or duration_s >= threshold_s
