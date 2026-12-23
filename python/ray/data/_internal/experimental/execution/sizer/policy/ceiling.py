"""How far an op may upscale: its pool's max size, or the actors its
remaining work can use once all of its input has arrived."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
        ExperimentalActorPoolMapOperator,
    )


def upscale_ceiling(op: "ExperimentalActorPoolMapOperator") -> int:
    """Most actors ``op`` may upscale to: its pool's bounded max size, or
    fewer once all of its input has arrived and its remaining work needs
    fewer. Every upscale stays within it."""
    ceiling = op.actor_pool.bounded_max_size()
    remaining = remaining_work_cap(op)
    return ceiling if remaining is None else min(ceiling, remaining)


def remaining_work_cap(op: "ExperimentalActorPoolMapOperator") -> Optional[int]:
    """Most actors ``op`` can still use, or None while more input can come.

    Once all of its input has arrived, the op's tasks bound the actors it can
    use (``backlog_actor_target``).

    NOTE: Wait for the op's own ``inputs_complete``, not for its upstream ops
    to complete. Until then, blocks can still sit in a partial bundle, which
    ``num_queued_bundles`` leaves out.
    """
    if not op.input_dependencies or not op.inputs_complete():
        return None
    pool = op.actor_pool
    target = backlog_actor_target(
        num_busy_slots=pool.num_busy_slots(),
        num_queued_tasks=op.num_queued_bundles(),
        slots_per_actor=pool.slots_per_actor(),
    )
    return max(pool.min_size(), target)


def backlog_actor_target(
    *,
    num_busy_slots: int,
    num_queued_tasks: int,
    slots_per_actor: int,
) -> int:
    """Return the total actors an op needs so that each task a new actor
    could help has its own slot.

    Considered:

    - Busy slots (``num_busy_slots``): each one runs a task. The result is a
      pool size, not a number of actors to add, so it includes the slots
      already in use.
    - Tasks in the op's queue (``num_queued_tasks``): any actor can take one,
      including a new actor.

    NOT considered:

    - Tasks already submitted to an actor, but waiting behind a running task.
      They cannot move to another actor, so a new actor for them would sit
      idle. Each one takes over the busy slot when the running task finishes.
    - Idle slots. They can take queued tasks, so they need no new actor.

    Example, with 1 slot per actor: 10 actors hold 2 tasks each, and 3 tasks
    are queued. The target is 10 busy slots + 3 queued tasks = 13 actors. The
    10 tasks waiting at the actors are left out. Counting them would give 23,
    and 10 of the new actors would have nothing to run.

    NOTE: This is a conservative upper bound on the number of actors. It
    ignores how long tasks take, so the current actors may finish a short
    queue of fast tasks before a new actor starts. We err on the side of too
    many actors because that mistake is cheaper to undo. An idle actor has no
    tasks to finish, so it downscales quickly. With too few actors, tasks
    pile up on each one, and a later downscale has to wait for them.

    Args:
        num_busy_slots: Slots running a task, on actors that are not draining.
            Leaves out tasks waiting behind them.
        num_queued_tasks: Tasks ready to run, but not yet submitted to an
            actor.
        slots_per_actor: Tasks one actor can run at once.

    Returns:
        The total actors, including the ones the op already has.
    """
    return math.ceil((num_busy_slots + num_queued_tasks) / slots_per_actor)
