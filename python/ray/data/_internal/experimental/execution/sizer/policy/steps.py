"""How far one upscale or downscale moves an op after warmup.

The sizer doesn't predict an op's right size. It takes a step, and a window
later the bottleneck snapshot says whether to keep going. An upscale
multiplies the op's size by ``1 + upscale step``; a downscale multiplies it by
``1 - downscale step``. Every step moves at least one actor.

Each op adapts its own steps from its last resize:

- Same direction as the last resize: the step doubles, up to x2 for an
  upscale and x0.5 for a downscale.
- Opposite direction: the step halves, so an op that overshoots settles. An
  op's first upscale after warmup takes the starting step instead, even after
  a downscale. That downscale corrected the size warmup gave the op, not an
  upscale step, so it doesn't show that the step is too large.

Upscale: the sizer records the step the op asked for, once the op's pending
actors start. A cut step, one that landed fewer actors than it asked for,
keeps its size and doesn't double.

Downscale: the sizer records the fraction the op actually moved, at the
decision.

NOTE: The ledger cuts an upscale to the room free that tick, which says
nothing about the op's right size. Learning the step from the actors that
landed would shrink it to about one actor while room stays short. Doubling a
cut step would grow the ask, and the ledger meets an ask that doesn't fit by
downscaling blocked producers. They then become the bottleneck, and the two
ops swing back and forth.

A change in the dataset's allocation resets every op to the starting steps.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import TYPE_CHECKING, Dict, Optional

from ray.data._internal.execution.execution_flags import (
    SIZER_DOWNSCALE_STEP,
    SIZER_UPSCALE_STEP,
)

if TYPE_CHECKING:
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
        ExperimentalActorPoolMapOperator,
    )

# The largest steps: an upscale at most doubles an op, a downscale at most
# halves it.
UPSCALE_STEP_MAX = 1.0
DOWNSCALE_STEP_MAX = 0.5


class Direction(enum.Enum):
    UP = "up"
    DOWN = "down"


@dataclass
class _OpSteps:
    upscale_fraction: float
    downscale_fraction: float
    last: Optional[Direction] = None
    # Whether an upscale step has landed since the steps started.
    has_upscaled: bool = False
    # Whether the last upscale landed fewer actors than its step asked for.
    last_upscale_incomplete: bool = False


class StepSizes:
    """Each op's current upscale and downscale steps."""

    def __init__(
        self,
        *,
        upscale_step: float = SIZER_UPSCALE_STEP,
        downscale_step: float = SIZER_DOWNSCALE_STEP,
    ):
        assert 0 < upscale_step <= UPSCALE_STEP_MAX, upscale_step
        assert 0 < downscale_step <= DOWNSCALE_STEP_MAX, downscale_step
        self._initial_upscale_step = upscale_step
        self._initial_downscale_step = downscale_step
        self._by_op: Dict["ExperimentalActorPoolMapOperator", _OpSteps] = {}

    def delta(
        self, *, op: "ExperimentalActorPoolMapOperator", direction: Direction, size: int
    ) -> int:
        """Actors one step in ``direction`` moves ``op`` from ``size``: at
        least one, positive for an upscale and negative for a downscale.
        Only reads; ``record`` adapts the step once the resize is made."""
        step = self._next_step_fraction(op=op, direction=direction)
        # Round to the nearest actor, so a step near one actor moves exactly
        # one; ``max`` keeps a smaller step from moving none.
        actors = max(1, round(size * step))
        match direction:
            case Direction.UP:
                return actors
            case Direction.DOWN:
                return -actors
        raise AssertionError(f"Invalid direction {direction} to scale")

    def record(
        self,
        *,
        op: "ExperimentalActorPoolMapOperator",
        direction: Direction,
        before: int,
        after: int,
    ) -> None:
        """Record a resize of ``op``, so its next step doubles or halves from
        this one.

        An upscale records the step it asked for. If the upscale was cut, the
        next upscale doesn't double it. A downscale records the fraction it
        actually moved.

        NOTE: A move of zero actors records nothing, so the next try uses the
        same step.

        Args:
            op: The operator that resized.
            direction: Whether ``op`` scaled up or down.
            before: ``op``'s actor count before the resize.
            after: ``op``'s actor count after the resize.
        """
        moved = abs(after - before)
        if moved == 0:
            return
        steps = self._step_fractions(op)
        match direction:
            case Direction.UP:
                asked = self.delta(op=op, direction=Direction.UP, size=before)
                steps.upscale_fraction = self._next_step_fraction(
                    op=op, direction=Direction.UP
                )
                steps.last_upscale_incomplete = moved < asked
                steps.has_upscaled = True
            case Direction.DOWN:
                assert before > 0
                steps.downscale_fraction = min(moved / before, DOWNSCALE_STEP_MAX)
            case _:
                raise AssertionError(f"Invalid direction {direction}")
        steps.last = direction

    def reset(self) -> None:
        """Start every op over from the starting steps."""
        self._by_op.clear()

    def _next_step_fraction(
        self, *, op: "ExperimentalActorPoolMapOperator", direction: Direction
    ) -> float:
        steps = self._step_fractions(op)
        match direction:
            case Direction.UP:
                step, most = steps.upscale_fraction, UPSCALE_STEP_MAX
            case Direction.DOWN:
                step, most = steps.downscale_fraction, DOWNSCALE_STEP_MAX
            case _:
                raise AssertionError(f"Invalid direction {direction}")
        if steps.last is None:
            return step
        if steps.last is direction:
            if direction is Direction.UP and steps.last_upscale_incomplete:
                return step
            return min(step * 2, most)
        if direction is Direction.UP and not steps.has_upscaled:
            return step
        return step / 2

    def _step_fractions(self, op: "ExperimentalActorPoolMapOperator") -> _OpSteps:
        if op not in self._by_op:
            self._by_op[op] = _OpSteps(
                upscale_fraction=self._initial_upscale_step,
                downscale_fraction=self._initial_downscale_step,
            )
        return self._by_op[op]
