"""The upscale ceiling: the most actors an op may upscale to.

The ceiling is the op's serving actors plus the actors its queued tasks need,
at the pool's tasks-in-flight limit per new actor. An op with nothing queued
does not grow.

Tasks already in flight are left out. A task queued behind a running one on an
actor cannot move to a new actor. The sizer keeps an op with slow tasks at
``max_concurrency`` tasks per actor (``OperatorSizer``), so its tasks never
wait at an actor; an op with fast tasks queues one only to overlap its input
fetch with the running task.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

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
    """Actors needed for this op's queued tasks: each new actor takes as many
    as the pool's tasks-in-flight limit allows."""
    pool = op.actor_pool
    avg = op.metrics.average_num_inputs_per_task or 1
    queued = math.ceil(op_state.total_enqueued_input_blocks() / avg)
    return math.ceil(queued / max(1, pool.tasks_in_flight_limit()))
