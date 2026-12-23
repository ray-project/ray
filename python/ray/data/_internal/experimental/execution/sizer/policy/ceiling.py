"""The upscale ceiling: the most actors an op may upscale to.

The ceiling is the op's serving actors plus the actors its queued tasks need.
An op with nothing queued doesn't grow.

NOTE: Tasks in flight don't count, since a task queued behind a running one
can't move to a new actor. Slow ops stay at their seats
(``OperatorSizer._limit_tasks_in_flight``), so their tasks never wait at an
actor.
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
    """Return the most actors ``op`` may upscale to.

    Args:
        op: The operator to bound.
        op_state: ``op``'s execution state, which holds its queued input.

    Returns:
        ``op``'s serving actors plus the new actors its queued tasks need
        (``backlog_actor_target``), kept between the pool's min size and its
        bounded max size.
    """
    pool = op.actor_pool
    want = pool.num_serving_actors() + backlog_actor_target(op=op, op_state=op_state)
    return min(pool.bounded_max_size(), max(pool.min_size(), want))


def backlog_actor_target(
    *, op: "ExperimentalActorPoolMapOperator", op_state: "OpState"
) -> int:
    """Return the new actors ``op``'s queued tasks need.

    Args:
        op: The operator whose queued tasks to count.
        op_state: ``op``'s execution state, which holds its queued input.

    Returns:
        How many new actors it takes to give every queued task a place, when
        each new actor takes up to ``tasks_in_flight_limit`` tasks.
    """
    pool = op.actor_pool
    avg = op.metrics.average_num_inputs_per_task or 1
    queued = math.ceil(op_state.total_enqueued_input_blocks() / avg)
    return math.ceil(queued / max(1, pool.tasks_in_flight_limit()))
