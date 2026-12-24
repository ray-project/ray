"""The sizer's phase, and the records of each tick's decision.

State that carries across ticks:

- ``SizerPhase``: the whole sizer, only ever moving forward.
- Per operator, ``op_status.OpStatus``: which rules may resize the op.
- Per operator, its step sizes (``steps.StepSizes``).

Each tick's decision, recomputed every tick:

- ``OpRule``: the rule that sized one op this tick (``SizingPolicy.wanted_change``).
- ``OpDecision``: that rule and the op's request, if any.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import TYPE_CHECKING, Dict, Optional

from ray.data._internal.experimental.execution.sizer.policy.steps import Direction

if TYPE_CHECKING:
    from ray.data._internal.actor_autoscaler import ActorPoolScalingRequest


class SizerPhase(enum.Enum):
    # Every op upscales toward an equal share of the allocation until the
    # pipeline flows and the bottleneck observer has then measured one full
    # window. Before that there is no feedback to step from.
    WARMUP = "warmup"
    # The bottleneck snapshot decides every resize.
    STEADY = "steady"


class OpRule(enum.Enum):
    """The rule that sized one op this tick (``SizingPolicy.wanted_change``)."""

    # Any phase.
    RELEASE_POOL = "release the pool of a completed op"
    UPSCALE_TO_MIN = "upscale to min size"
    # Warmup only. Grows an op toward its equal share of the allocation,
    # using free room that every op competes for.
    UPSCALE_TO_WARMUP_SHARE = "upscale toward its warmup share"
    # Same request as UPSCALE_TO_WARMUP_SHARE, but into the room reserved for
    # the op while it was ``Held``. An op's timeline:
    #   1. Held: no input yet, so no actors. Room for its share is reserved.
    #   2. Its first input arrives: this rule fires, once.
    #   3. Then, in warmup, UPSCALE_TO_WARMUP_SHARE tops it up if it is still
    #      short. After warmup, the bottleneck rules size it.
    # An op that has input when the sizer starts skips 1 and 2. Usually this
    # fires in warmup. It fires after warmup only if warmup timed out first.
    UPSCALE_RELEASED_HOLD = "upscale an op that left Held into the room it held"
    # From the bottleneck snapshot.
    UPSCALE_BOTTLENECK = "upscale a bottleneck"
    UPSCALE_BUSY = "upscale a busy op while no bottleneck is named"
    DOWNSCALE_BLOCKED = "downscale an op blocked by its consumer"
    DOWNSCALE_IDLE = "downscale an idle op"
    NONE = "no change"


# Rules that take one step in a fixed direction. The op's step sizes adapt
# after each one, and the op cools down before its next one.
STEP_RULE_DIRECTION: Dict[OpRule, Direction] = {
    OpRule.UPSCALE_BOTTLENECK: Direction.UP,
    OpRule.UPSCALE_BUSY: Direction.UP,
    OpRule.DOWNSCALE_BLOCKED: Direction.DOWN,
    OpRule.DOWNSCALE_IDLE: Direction.DOWN,
}


@dataclass(frozen=True)
class OpDecision:
    """One op's rule this tick, and its request, or None for no change. The
    ledger placed the request: an upscale is a ``ScaleUpRequest`` and a
    downscale a ``ScaleDownRequest``."""

    rule: OpRule
    request: Optional["ActorPoolScalingRequest"] = None
    # [Logging Only] Actors an upscale wanted that free capacity could not hold this tick,
    # for the decision log. The ledger tracks what is still short itself.
    unmet: int = 0
    # On a downscale: the actors the op has above the fewest it needs. The
    # step can make the request smaller.
    num_spare: int = 0
