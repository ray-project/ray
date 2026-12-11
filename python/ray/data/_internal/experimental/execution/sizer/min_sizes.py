"""Watch ops that have input but have not reached their min size.

Ops are ``Held`` until their first input, so no actor starts at bootstrap and
nothing can be checked then. Once an op has input and is below its min size,
``MinSizeWatch`` warns while the wait lasts, and fails the run once the wait
passes ``DataContext.wait_for_min_actors_s`` (5 minutes by default; 0 or less
never fails).

An actor whose constructor raises is not checked here: the operator fails the
run once ``DataContext.max_consecutive_actor_init_deaths`` is used up.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable, Dict, Iterable

from ray.exceptions import GetTimeoutError

if TYPE_CHECKING:
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
        ExperimentalActorPoolMapOperator,
    )

logger = logging.getLogger(__name__)


@dataclass
class _Wait:
    """One op's wait to reach its min size."""

    started_t: float
    last_warned_t: float


class MinSizeWatch:
    """Warn while an op with input stays below its min size, and fail once
    it passes ``wait_for_min_actors_s``.

    An op's wait starts on the first tick it has input and is below its min
    size, and ends when it reaches its min size.
    """

    # How often to warn while an op stays below its min size.
    _WARN_INTERVAL_S = 60.0

    _ADVICE = (
        "This usually means the cluster cannot fit every operator's minimum "
        "actors at once, or is still adding nodes. Tune the DAG's per-operator "
        "minimum concurrency so all minimums fit"
    )

    def __init__(self, *, clock: Callable[[], float]):
        self._clock = clock
        self._waits: Dict["ExperimentalActorPoolMapOperator", _Wait] = {}

    def check(self, ops: Iterable["ExperimentalActorPoolMapOperator"]) -> None:
        now = self._clock()
        for op in ops:
            pool = op.actor_pool
            num_serving_actors = pool.num_serving_actors()
            if (
                op.awaiting_first_input()
                or op.will_launch_no_more_tasks()
                or num_serving_actors >= pool.min_size()
            ):
                self._waits.pop(op, None)
                continue
            wait = self._waits.setdefault(op, _Wait(started_t=now, last_warned_t=now))
            waited_s = now - wait.started_t
            progress = f"{num_serving_actors}/{pool.min_size()}"
            deadline_s = op.data_context.wait_for_min_actors_s
            if deadline_s > 0 and waited_s >= deadline_s:
                message = (
                    f"{op.name}: only {progress} minimum actors started within "
                    f"{deadline_s:.0f}s. {self._ADVICE}, or raise "
                    "RAY_DATA_DEFAULT_WAIT_FOR_MIN_ACTORS_S if nodes take "
                    "longer to start."
                )
                logger.error(message)
                raise GetTimeoutError(message)
            if now - wait.last_warned_t >= self._WARN_INTERVAL_S:
                wait.last_warned_t = now
                logger.warning(
                    f"{op.name}: {progress} minimum actors started after "
                    f"{waited_s:.0f}s. {self._ADVICE}."
                )
