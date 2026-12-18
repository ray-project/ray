"""How far an op may upscale: its pool's max size, or what its backlog can
use.

An op's backlog is its queued plus in-flight tasks. ``backlog_actor_target``
counts the actors that hold all of it with every actor full (at its max tasks
in flight). The op may upscale to that many actors grown by its upscale step
(``upscale_ceiling``), in every phase and whether or not more input can come. A
pool whose every actor is full may take its whole step; a pool with room left
in its actors may take less, and stops growing once it could hold its backlog
even with a step's headroom.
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
    *,
    op: "ExperimentalActorPoolMapOperator",
    op_state: "OpState",
    upscale_step: float,
) -> int:
    """Most actors ``op`` may upscale to: the actors its backlog fills
    (``backlog_actor_target``) grown by ``upscale_step``, at least its min
    size and at most its pool's bounded max size. Every upscale stays within
    it.

    ``upscale_step`` is the fraction the op's next upscale step grows it by.
    A pool of N actors, each at its max tasks in flight, has a backlog of N
    actors, so its ceiling is its whole step, ``(1 + upscale_step) x N``. A
    pool with room left in its actors has a smaller backlog and a smaller
    ceiling.
    """
    pool = op.actor_pool
    target = backlog_actor_target(op=op, op_state=op_state)
    backlog = max(pool.min_size(), math.ceil(target * (1.0 + upscale_step)))
    return min(pool.bounded_max_size(), backlog)


def backlog_actor_target(
    *, op: "ExperimentalActorPoolMapOperator", op_state: "OpState"
) -> int:
    """Actors that hold this op's backlog with every actor full.

    Counts in-flight tasks as well as the queue: a well-sized steady-state
    pool has a shallow queue but deep in-flight work, and demand that
    collapsed the moment the queue drained would sawtooth. Divided by the
    tasks one actor holds when full, its max tasks in flight.
    """
    pool = op.actor_pool
    avg = op.metrics.average_num_inputs_per_task or 1
    enqueued = op_state.total_enqueued_input_blocks()
    expected = math.ceil(enqueued / avg)
    total_tasks = pool.num_tasks_in_flight() + expected
    return math.ceil(total_tasks / pool.max_tasks_in_flight_per_actor())
