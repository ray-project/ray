"""The sizer's one policy: each tick, one rule per op.

``SizingPolicy.wanted_change`` is the one place that decides how an op is
resized. It matches on the op's status (``op_status``), then reads the op's
own signals (the sizer's phase, the bottleneck snapshot's window) and picks one
rule (``OpRule``):

    status      signals                                   rule
    Completed   actors left                               RELEASE_POOL
    Held        -                                         NONE (room reserved)
    Cooling     below min size                            UPSCALE_TO_MIN
    Active      below min size, not left Held this tick   UPSCALE_TO_MIN
    Active      fixed-size pool                           UPSCALE_TO_MIN or NONE
    Active      left Held this tick                       UPSCALE_RELEASED_HOLD
                (or UPSCALE_TO_MIN, if that asks for more)
    Active      warmup                                    UPSCALE_TO_WARMUP_SHARE
    Active      a named bottleneck that can use actors    UPSCALE_BOTTLENECK
    Active      no bottleneck named, nearly always busy   UPSCALE_BUSY
    Active      feeds a named bottleneck that waits for
                input and often has none ready, with no
                bottleneck upstream                       UPSCALE_SUPPLIER
    Active      blocked by a full consumer some of the time,
                the allocation has settled, and a short
                upscaler fits where it frees              DOWNSCALE_BLOCKED
    Active      idle some of the time                     DOWNSCALE_IDLE
    otherwise                                             NONE

UPSCALE_TO_WARMUP_SHARE asks for the op's warmup share minus its committed
size, recomputed every tick and cut to the upscale ceiling. Because the delta
is recomputed every tick, an op that falls short keeps asking: a hold that
reserved less than the share, a grant cut short, pending actors that
expired, a static-PG op (it holds no room), or an allocation that grew.

Every op starts Held with its warmup share reserved
(``OperatorSizer._reserve_for_held_ops``). On the tick an op leaves Held,
UPSCALE_RELEASED_HOLD pays out the hold with the same request. It fires in
either phase (after warmup, only for a release after the warmup timeout),
and it ranks right after min sizes, ahead of every other upscale: the room
the op held is handed back to the free map that tick, and another op must
not take it first.

After warmup, the policy does not predict an op's right size. It steps the
op toward it (``steps.StepSizes``) and lets the bottleneck snapshot say, a
window later, whether to keep going. An op the policy stepped cools down
until its window
describes its new size (``Cooling``). A downscale keeps enough actors that
the op stays below the busy share that upscales it, so it does not turn
straight back into an upscale. An idle downscale also keeps enough actors for
the op's busiest readings lately, so a short lull does not cut actors it needs
again.

``SizingPolicy.decide`` runs ``wanted_change`` for every op, then grants upscales
free capacity in priority order: min sizes first, then ops leaving Held this
tick, then bottlenecks, most severe first, then busy ops, then the ops that feed
a waiting bottleneck, then warmup shares. So the op that limits the
pipeline gets free capacity before any other op, including the room a
downscale frees. A bottleneck or busy upscale gets at most half of the actors
that still fit when its turn comes (``_STEP_UPSCALE_PLACEABLE_FRACTION``), so
the ops after it in the order still find room that tick. See
``ConstraintAwareCapacityLedger._actor_upscale_cap`` for how the actors that
fit are counted.
"""

from __future__ import annotations

import itertools
import logging
import math
from typing import TYPE_CHECKING, Dict, Optional, Tuple

from ray.data._internal.actor_autoscaler import ActorPoolScalingRequest
from ray.data._internal.execution.execution_flags import (
    SIZER_ALLOCATION_SETTLE_S,
    SIZER_BOTTLENECK_ARROW_MARGIN,
)
from ray.data._internal.experimental.execution.sizer.bottleneck_observer import (
    Snapshot,
    blocked_by_full_consumer_share,
    has_upstream_bottleneck,
    why_should_not_upscale_bottleneck,
)
from ray.data._internal.experimental.execution.sizer.common import (
    LandedUpscales,
)
from ray.data._internal.experimental.execution.sizer.op_profile import OpProfiles
from ray.data._internal.experimental.execution.sizer.op_status import (
    Active,
    Completed,
    Cooling,
    Held,
    OpStatusMachine,
)
from ray.data._internal.experimental.execution.sizer.operator_ordering import (
    scarcity_tier,
)
from ray.data._internal.experimental.execution.sizer.policy.ceiling import (
    upscale_ceiling,
)
from ray.data._internal.experimental.execution.sizer.policy.context import (
    DecisionContext,
)
from ray.data._internal.experimental.execution.sizer.policy.states import (
    STEP_RULE_DIRECTION,
    OpDecision,
    OpRule,
    SizerPhase,
)
from ray.data._internal.experimental.execution.sizer.policy.steps import (
    Direction,
    StepSizes,
)
from ray.data._internal.experimental.execution.sizer.policy.warmup import (
    WarmupShares,
)

if TYPE_CHECKING:
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
        ExperimentalActorPoolMapOperator,
    )

logger = logging.getLogger(__name__)

OpDecisions = Dict["ExperimentalActorPoolMapOperator", OpDecision]

# With no bottleneck named, an op busy at least this share of its slot time
# upscales: the stages are balanced, so each of them limits the pipeline.
_UPSCALE_BUSY_SHARE = 1.0 - SIZER_BOTTLENECK_ARROW_MARGIN

# An op that wastes at least this share of its slot time downscales. Two
# kinds of time count as waste: time its consumer blocks it (its actors hold
# full output budgets and add no throughput) and time it is starved (idle
# with nothing queued). The margin is the same noise margin as for busy.
# ``_downscale_floor`` keeps a downscale from overshooting into a busy op.
_WASTED_SHARE_MIN = SIZER_BOTTLENECK_ARROW_MARGIN

# A blocked op does not downscale while an op it feeds starves at least this
# share of its slot time: its actors' output budgets are that op's supply.
_CONSUMER_STARVED_MAX = 0.05

# The order the ledger places each rule's request in (lower first).
# ``priority`` in ``SizingPolicy.decide`` orders the ops within a rank.
_RULE_RANK = {
    # Upscales first, so every upscale's shortfall is known before any
    # downscale.
    OpRule.UPSCALE_TO_MIN: 0,
    # Ahead of other upscales, so none takes the room the op held.
    OpRule.UPSCALE_RELEASED_HOLD: 1,
    OpRule.UPSCALE_BOTTLENECK: 2,
    OpRule.UPSCALE_BUSY: 3,
    # Behind the bottleneck it feeds, which may still be able to upscale.
    OpRule.UPSCALE_SUPPLIER: 4,
    # Behind UPSCALE_RELEASED_HOLD. Both ask for a warmup share in warmup. On
    # a tie, the scarcity order decides, and an op ahead in it would take the
    # room the released op held. This rule never meets ranks 2 to 4, which
    # fire only after warmup.
    OpRule.UPSCALE_TO_WARMUP_SHARE: 5,
    # Then blocked ops, which make room for the upscales that did not fit.
    OpRule.DOWNSCALE_BLOCKED: 6,
    # Then the other downscales, which prefer the nodes the upscales still
    # short need freed: final only once every blocked op made its room.
    OpRule.DOWNSCALE_IDLE: 7,
    OpRule.RELEASE_POOL: 7,
    OpRule.NONE: 8,
}

# A step upscale gets at most this fraction of the op's actors that still fit
# in the tick (``ConstraintAwareCapacityLedger._actor_upscale_cap``). A step can
# double an op, so without this cap the first op in priority order could take all
# the free room and leave none for the next.
_STEP_UPSCALE_PLACEABLE_FRACTION = 0.5
# ``_STEP_UPSCALE_PLACEABLE_FRACTION`` caps every step upscale. It does not cap a
# min size, a released hold or a warmup share: those rules take no step, and the
# op is owed each of them in full.
_CAPPED_UPSCALE_RULES = frozenset(
    rule for rule, direction in STEP_RULE_DIRECTION.items() if direction is Direction.UP
)


class SizingPolicy:
    """Decides one rule per op each tick. Owns what carries across ticks:
    each op's step sizes, and the allocation change it last saw."""

    def __init__(
        self,
        *,
        statuses: OpStatusMachine,
        profiles: OpProfiles,
        steps: Optional[StepSizes] = None,
    ):
        self._statuses = statuses
        self._profiles = profiles
        self.warmup = WarmupShares(profiles=profiles)
        self.steps = steps if steps is not None else StepSizes()
        # ``seconds_since_allocation_change`` at the last tick: when it goes
        # down, the allocation changed in between.
        self._last_allocation_age_s: Optional[float] = None

    def decide(self, *, ctx: DecisionContext) -> OpDecisions:
        """One tick: one ``OpDecision`` per op, in priority order. Ops evicted
        this tick (``ctx.evicted_ops``) get none, so they take no capacity.

        1. ``wanted_change`` picks each op's rule and request.
        2. Each op's request is placed by the ledger in priority order
           (``_RULE_RANK``): upscales, then blocked downscales, then the
           other downscales. Upscales take free capacity, each cut to what
           the ledger still has.
        3. A blocked op downscales only to make room for upscalers that
           are short (``unmet``), and by no more than that room
           (``ConstraintAwareCapacityLedger.make_room``). Its actors have
           queued work, so removing them when no op needs the room only
           costs drains, and they are needed again once the consumer speeds
           up. The least scarce op goes first. Every upscale's ``unmet`` part
           is known by then. Blocked ops share the room still needed, so two of
           them do not both make the same room, but several can make room on a
           node together. Each request names the nodes to remove actors from,
           where the room helps. A blocked op waits until the allocation has not
           changed for ``SIZER_ALLOCATION_SETTLE_S``: while the cluster adds
           nodes, the short upscalers may fit on them. A blocked op that is kept
           may still downscale as idle, placed right away.
        4. The other downscales (idle ops, completed ops' pools) prefer
           nodes where an upscale still short would fit
           (``ConstraintAwareCapacityLedger.place_downscale``).
        5. Each op the policy stepped starts cooling. A downscale records
           the step it placed now; an upscale records it once its actors land
           (``record_landed_upscales``).

        Every request comes back placed: an upscale is a ``ScaleUpRequest``
        and a downscale a ``ScaleDownRequest``.
        """
        self._reset_steps_on_allocation_change(ctx=ctx)
        order = {op: i for i, op in enumerate(ctx.snapshot.ordered_ops)}
        wanted: OpDecisions = {
            op: self.wanted_change(op=op, ctx=ctx)
            for op in ctx.snapshot.ordered_ops
            if op not in ctx.evicted_ops
        }
        severity = (
            dict(ctx.bottleneck_snapshot.bottlenecks)
            if ctx.bottleneck_snapshot is not None
            else {}
        )

        def priority(op: "ExperimentalActorPoolMapOperator") -> Tuple[float, ...]:
            """Return the order in which ops get their requests placed (lower
            first). Ops compete for the same room, so the order decides who gets
            it, or who gives it up."""
            rule = wanted[op].rule
            if rule is OpRule.DOWNSCALE_BLOCKED:
                assert ctx.bottleneck_snapshot is not None, f"{op.name}: no snapshot"
                blocked = blocked_by_full_consumer_share(
                    op=op,
                    snapshot=ctx.bottleneck_snapshot,
                    next_ops=self._profiles.next_ops,
                )
                # Case 1: a blocked op gives up room. It is never a named
                # bottleneck, so it has no severity.
                return (
                    # 1. The type of action.
                    _RULE_RANK[rule],
                    # 2. The least scarce tier: a CPU actor is easier to place
                    #    again than a GPU actor. This goes before the blocked
                    #    share, which is noisy.
                    -scarcity_tier(op),
                    # 3. The op blocked the most.
                    -blocked,
                    # 4. The last op in the tick's op order: the furthest
                    #    upstream, if the ops can run on as many nodes.
                    -order[op],
                )
            # Case 2: any other rule.
            return (
                # 1. The type of action.
                _RULE_RANK[rule],
                # 2. The most severe bottleneck. 0 if the op isn't one.
                -severity.get(op, 0.0),
                # 3. The first op in the tick's op order: the scarcest.
                order[op],
            )

        decisions: OpDecisions = {}
        for is_blocked, ops in itertools.groupby(
            sorted(wanted, key=priority),
            key=lambda op: wanted[op].rule is OpRule.DOWNSCALE_BLOCKED,
        ):
            if is_blocked:
                # Blocked ops make room together, so they are placed together.
                decisions.update(
                    self._make_room(wanted={op: wanted[op] for op in ops}, ctx=ctx)
                )
            else:
                for op in ops:
                    decisions[op] = self._fit_to_ledger(
                        op=op, decision=wanted[op], ctx=ctx
                    )
        for op, decision in decisions.items():
            if decision.rule in STEP_RULE_DIRECTION and decision.request is not None:
                size = op.actor_pool.committed_size()
                delta = decision.request.delta
                if delta > 0:
                    self._statuses.start_cooling(op=op, now=ctx.now, upscale_from=size)
                else:
                    assert delta < 0
                    self.steps.record(
                        op=op,
                        direction=Direction.DOWN,
                        before=size,
                        after=size + delta,
                    )
                    self._statuses.start_cooling(op=op, now=ctx.now)
        return decisions

    def _fit_to_ledger(
        self,
        *,
        op: "ExperimentalActorPoolMapOperator",
        decision: OpDecision,
        ctx: DecisionContext,
    ) -> OpDecision:
        """``decision`` fitted to the tick's ledger, by its rule: an upscale is
        cut to the capacity left, and every request gets its nodes. ``decide``
        calls it for each op in priority order, except for blocked ops
        (``_make_room``)."""
        match decision.rule:
            case (
                OpRule.UPSCALE_TO_MIN
                | OpRule.UPSCALE_TO_WARMUP_SHARE
                | OpRule.UPSCALE_RELEASED_HOLD
                | OpRule.UPSCALE_BOTTLENECK
                | OpRule.UPSCALE_BUSY
                | OpRule.UPSCALE_SUPPLIER
            ):
                return _grant_upscale(op=op, decision=decision, ctx=ctx)
            case OpRule.DOWNSCALE_IDLE | OpRule.RELEASE_POOL:
                return _place_downscale(op=op, decision=decision, ctx=ctx)
            case OpRule.NONE:
                return decision
        raise AssertionError(f"{op.name}: unknown rule {decision.rule}")

    def _make_room(
        self,
        *,
        wanted: OpDecisions,
        ctx: DecisionContext,
    ) -> OpDecisions:
        """The blocked ops' downscales, on the nodes where removing their actors
        makes room for the upscales that did not fit. An op that isn't needed to
        make room may still downscale as idle.

        Args:
            wanted: Each blocked op's wanted downscale, in the order the ops
                lose actors.
            ctx: The tick's context.

        Returns:
            Each blocked op's placed decision.
        """
        requests = {}
        for op, decision in wanted.items():
            request = decision.request
            assert (
                request is not None and request.delta < 0
            ), f"{op.name}: blocked op does not downscale: {request}"
            requests[op] = request
        placed = ctx.capacity.make_room(requests)
        decisions: OpDecisions = {}
        for op, decision in wanted.items():
            if op in placed:
                decisions[op] = OpDecision(decision.rule, placed[op])
                continue
            logger.debug(
                "SizingPolicy: %s not downscaled as blocked: no short "
                "upscaler needs room from it that would fit where it frees actors",
                op.name,
            )
            decisions[op] = _place_downscale(
                op=op, decision=self._downscale_idle(op=op, ctx=ctx), ctx=ctx
            )
        return decisions

    def record_landed_upscales(
        self,
        *,
        landed: LandedUpscales,
    ) -> None:
        """Record each op's upscale step once its actors started, as op ->
        ``SizeChange`` from ``OpStatusMachine.on_tick``. An upscale whose
        actors all expired records nothing."""
        for op, change in landed.items():
            self.steps.record(
                op=op,
                direction=Direction.UP,
                before=change.before,
                after=change.after,
            )

    def wanted_change(
        self,
        *,
        op: "ExperimentalActorPoolMapOperator",
        ctx: DecisionContext,
    ) -> OpDecision:
        """The rule for ``op`` this tick and its request, before capacity
        (see the module docstring)."""
        pool = op.actor_pool
        match self._statuses.status(op):
            case Completed():
                if pool.committed_size() == 0:
                    return OpDecision(OpRule.NONE)
                return OpDecision(
                    rule=OpRule.RELEASE_POOL,
                    request=ActorPoolScalingRequest.downscale(
                        delta=-pool.committed_size(),
                        # Release pending and running actors alike. Running
                        # actors drain first, so in-flight work still finishes.
                        force=True,
                        reason="operator launches no more tasks",
                    ),
                )
            case Held():
                return OpDecision(OpRule.NONE)
            case Cooling():
                return self._upscale_to_min(op) or OpDecision(OpRule.NONE)
            case Active():
                return self._decide_active(op=op, ctx=ctx)
        raise AssertionError(f"unknown status for {op.name}")

    def _decide_active(
        self,
        *,
        op: "ExperimentalActorPoolMapOperator",
        ctx: DecisionContext,
    ) -> OpDecision:
        pool = op.actor_pool
        to_min = self._upscale_to_min(op)
        released = op in self._statuses.released_holds()
        if to_min is not None and not released:
            return to_min
        if pool.min_size() == pool.max_size():
            return to_min or OpDecision(OpRule.NONE)
        if ctx.phase is SizerPhase.WARMUP or released:
            # No bottleneck window yet to step from (or the op just left Held):
            # grow toward the op's warmup share.
            upscales = [
                d
                for d in (to_min, self._upscale_to_warmup_share(op=op, ctx=ctx))
                if d is not None
            ]
            if upscales:
                # Take the larger; min size on a tie, since it ranks first.
                return max(upscales, key=_upscale_delta)
            if ctx.phase is SizerPhase.WARMUP:
                return OpDecision(OpRule.NONE)

        bottleneck_snapshot = ctx.bottleneck_snapshot
        shares = (
            bottleneck_snapshot.shares.get(op)
            if bottleneck_snapshot is not None
            else None
        )
        if bottleneck_snapshot is None or shares is None:
            return OpDecision(OpRule.NONE)
        next_ops = self._profiles.next_ops
        named = dict(bottleneck_snapshot.bottlenecks)
        if op in named:
            reason = why_should_not_upscale_bottleneck(
                op=op,
                snapshot=bottleneck_snapshot,
                next_ops=next_ops,
                margin=SIZER_BOTTLENECK_ARROW_MARGIN,
            )
            if reason is not None:
                logger.debug("SizingPolicy: %s not upscaled: %s", op.name, reason)
                return OpDecision(OpRule.NONE)
            return self._step(
                op=op,
                rule=OpRule.UPSCALE_BOTTLENECK,
                reason=f"bottleneck (severity {named[op]:.2f})",
                ctx=ctx,
            )
        if not named and shares.busy >= _UPSCALE_BUSY_SHARE:
            return self._step(
                op=op,
                rule=OpRule.UPSCALE_BUSY,
                reason=f"busy {shares.busy:.2f} with no bottleneck named",
                ctx=ctx,
            )
        # A consumer with room in its queue still needs this op's actors.
        blocked = blocked_by_full_consumer_share(
            op=op,
            snapshot=bottleneck_snapshot,
            next_ops=next_ops,
        )
        is_blocked_by_full_consumer = blocked >= _WASTED_SHARE_MIN
        # A bottleneck waiting for its input looks busy, since its slots hold
        # tasks, so no edge points at this op. More actors here help only if the
        # bottleneck often has no input ready. If it has input ready, it waits
        # to fetch that input, and more of it doesn't help. Keep the size if the
        # bottleneck's queue is full, or if another bottleneck upstream limits
        # this op's own input.
        bottleneck_waits_for_input_share = max(
            (
                bottleneck_snapshot.waiting_for_input_shares.get(consumer, 0.0)
                for consumer in next_ops[op]
                if consumer in named
                and bottleneck_snapshot.no_input_ready_shares.get(consumer, 0.0)
                >= _WASTED_SHARE_MIN
            ),
            default=0.0,
        )
        if bottleneck_waits_for_input_share >= _WASTED_SHARE_MIN:
            if is_blocked_by_full_consumer or has_upstream_bottleneck(
                op=op, snapshot=bottleneck_snapshot, next_ops=next_ops
            ):
                return OpDecision(OpRule.NONE)
            return self._step(
                op=op,
                rule=OpRule.UPSCALE_SUPPLIER,
                reason=(
                    "feeds a bottleneck that waits for input "
                    f"{bottleneck_waits_for_input_share:.0%} of the time"
                ),
                ctx=ctx,
            )
        # While the allocation still changes, the cluster may be adding
        # nodes the short ops fit on. Wait for it to settle before removing
        # a blocked op's actors to make room.
        allocation_settled = (
            ctx.snapshot.seconds_since_allocation_change >= SIZER_ALLOCATION_SETTLE_S
        )
        # Its actors' output budgets are a starving consumer's supply.
        feeds_starving_op = self._feeds_starving_op(
            op=op, bottleneck_snapshot=bottleneck_snapshot
        )
        if is_blocked_by_full_consumer and allocation_settled and not feeds_starving_op:
            decision = self._step(
                op=op,
                rule=OpRule.DOWNSCALE_BLOCKED,
                reason=f"blocked by a full consumer {blocked:.0%} of the time",
                ctx=ctx,
                floor=_downscale_floor(op=op, wasted=blocked),
            )
            if decision.rule is not OpRule.NONE:
                return decision
        return self._downscale_idle(op=op, ctx=ctx)

    def _downscale_idle(
        self,
        *,
        op: "ExperimentalActorPoolMapOperator",
        ctx: DecisionContext,
    ) -> OpDecision:
        """A downscale of ``op`` if it is starved at least
        ``_WASTED_SHARE_MIN`` of its slot time, else no change."""
        snapshot = ctx.bottleneck_snapshot
        shares = snapshot.shares.get(op) if snapshot is not None else None
        if snapshot is None or shares is None or shares.starved < _WASTED_SHARE_MIN:
            return OpDecision(OpRule.NONE)
        return self._step(
            op=op,
            rule=OpRule.DOWNSCALE_IDLE,
            reason=f"idle (starved {shares.starved:.2f})",
            ctx=ctx,
            floor=_downscale_floor(
                op=op,
                wasted=shares.starved,
                # NOTE: Only an idle downscale counts the peak. A blocked op's
                # peak can be more output than its consumer can take.
                recent_peak=snapshot.peak_unstarved_actors.get(op, 0.0),
            ),
        )

    # --- requests ---------------------------------------------------------------

    def _step(
        self,
        *,
        op: "ExperimentalActorPoolMapOperator",
        rule: OpRule,
        reason: str,
        ctx: DecisionContext,
        floor: int = 0,
    ) -> OpDecision:
        """One step of ``op`` in ``rule``'s direction, kept within [min size,
        upscale ceiling]. A downscale also keeps at least ``floor`` actors."""
        assert rule in STEP_RULE_DIRECTION, (
            f"Invalid Rule passed into the step function: {rule}."
            f"Must be a one of {STEP_RULE_DIRECTION.keys()}"
        )
        direction = STEP_RULE_DIRECTION[rule]
        pool = op.actor_pool
        cur_size = pool.committed_size()
        delta = self.steps.delta(op=op, direction=direction, size=cur_size)
        match direction:
            case Direction.UP:
                target = cur_size + delta
                delta = target - op.actor_pool.committed_size()
                if delta <= 0:
                    return OpDecision(OpRule.NONE)
                want = _cap_at_ceiling(
                    op=op,
                    want=ActorPoolScalingRequest.upscale(delta=delta, reason=reason),
                    ctx=ctx,
                )
                return (
                    OpDecision(rule, want)
                    if want is not None
                    else OpDecision(OpRule.NONE)
                )
            case Direction.DOWN:
                delta = max(delta, pool.min_size() - cur_size, floor - cur_size)
                if delta >= 0:
                    return OpDecision(OpRule.NONE)
                return OpDecision(
                    rule,
                    ActorPoolScalingRequest.downscale(
                        delta=delta, force=True, reason=reason
                    ),
                )
        raise AssertionError(f"unknown direction for {direction} to scale")

    @staticmethod
    def _upscale_to_min(
        op: "ExperimentalActorPoolMapOperator",
    ) -> Optional[OpDecision]:
        """An upscale to min size when ``op`` is below it (min size is a floor
        the user set, so the upscale ceiling does not cut it)."""
        pool = op.actor_pool
        below_min = pool.min_size() - pool.committed_size()
        if below_min <= 0:
            return None
        return OpDecision(
            OpRule.UPSCALE_TO_MIN,
            ActorPoolScalingRequest.upscale(delta=below_min, reason="below min size"),
        )

    def _upscale_to_warmup_share(
        self, *, op: "ExperimentalActorPoolMapOperator", ctx: DecisionContext
    ) -> Optional[OpDecision]:
        """An upscale toward ``op``'s warmup share, cut to its upscale
        ceiling, or None if it is there. On the tick ``op`` leaves ``Held``,
        the upscale pays out its hold (``UPSCALE_RELEASED_HOLD``)."""
        want = self.warmup.upscale(
            op=op,
            cluster_capacity=ctx.snapshot.get_global_limits(),
            pg_slots=ctx.snapshot.pg_slots,
        )
        want = _cap_at_ceiling(op=op, want=want, ctx=ctx)
        if want is None:
            return None
        if op in self._statuses.released_holds():
            return OpDecision(
                OpRule.UPSCALE_RELEASED_HOLD,
                ActorPoolScalingRequest.upscale(
                    delta=want.delta, reason="room held until its first input"
                ),
            )
        return OpDecision(OpRule.UPSCALE_TO_WARMUP_SHARE, want)

    # --- signals ----------------------------------------------------------------

    def _feeds_starving_op(
        self,
        *,
        op: "ExperimentalActorPoolMapOperator",
        bottleneck_snapshot: Snapshot["ExperimentalActorPoolMapOperator"],
    ) -> bool:
        """Whether an op that ``op`` feeds starves at least
        ``_CONSUMER_STARVED_MAX`` of its slot time."""
        return any(
            bottleneck_snapshot.shares[consumer].starved >= _CONSUMER_STARVED_MAX
            for consumer in self._profiles.next_ops.get(op, ())
            if consumer in bottleneck_snapshot.shares
        )

    def _reset_steps_on_allocation_change(self, *, ctx: DecisionContext) -> None:
        """Start every op's steps over when the dataset's allocation changed
        since the last tick: the steps learned before it no longer fit."""
        age = ctx.snapshot.seconds_since_allocation_change
        if (
            self._last_allocation_age_s is not None
            and age < self._last_allocation_age_s
        ):
            logger.debug("SizingPolicy: allocation changed; step sizes reset")
            self.steps.reset()
        self._last_allocation_age_s = age


def _downscale_floor(
    *,
    op: "ExperimentalActorPoolMapOperator",
    wasted: float,
    recent_peak: float = 0.0,
) -> int:
    """The smallest size ``op`` can downscale to without becoming busy
    enough to upscale again.

    ``wasted`` is the share of slot time the op spent not doing useful work
    (starved, or output-backpressured). The op's useful work is then
    ``(1 - wasted) * size`` actors' worth. Spread over ``target`` actors, the
    busy share becomes ``(1 - wasted) * size / target``. That share must stay
    at or under ``_UPSCALE_BUSY_SHARE``, or the next full window upscales the
    op back. Solving for ``target``:

        target >= size * (1 - wasted) / _UPSCALE_BUSY_SHARE

    For example, 10 actors with ``wasted = 0.5`` floor at 6 actors, each
    about 83% busy. At 5, they would be fully busy and upscale again.

    ``recent_peak`` is the most useful work, in actors, the op did lately. The
    floor keeps enough actors for it too. With a peak of 9, the same 10 actors
    floor at 10, so the op keeps its size.
    """
    size = op.actor_pool.committed_size()
    useful = max(size * (1.0 - wasted), recent_peak)
    return math.ceil(useful / _UPSCALE_BUSY_SHARE)


def _upscale_delta(decision: OpDecision) -> int:
    return decision.request.delta if decision.request is not None else 0


def _cap_at_ceiling(
    *,
    op: "ExperimentalActorPoolMapOperator",
    want: Optional[ActorPoolScalingRequest],
    ctx: DecisionContext,
) -> Optional[ActorPoolScalingRequest]:
    """Cut an upscale to ``op``'s upscale ceiling, or None if it is there."""
    if want is None or want.delta <= 0:
        return want
    allowed = (
        upscale_ceiling(op=op, op_state=ctx.topology.get(op))
        - op.actor_pool.committed_size()
    )
    if allowed <= 0:
        return None
    if allowed >= want.delta:
        return want
    return ActorPoolScalingRequest.upscale(delta=allowed, reason=want.reason)


def _grant_upscale(
    *,
    op: "ExperimentalActorPoolMapOperator",
    decision: OpDecision,
    ctx: DecisionContext,
) -> OpDecision:
    """``decision`` with its upscale cut to what still fits and granted in the
    ledger, as a ``ScaleUpRequest`` on the nodes the ledger placed its new
    actors on, and the part that did not fit kept as ``unmet``. An upscale
    with no room left keeps its rule but drops its request. A step upscale
    takes at most ``_STEP_UPSCALE_PLACEABLE_FRACTION`` of the free room left."""
    want = decision.request
    if want is None:
        return decision
    assert want.delta > 0, f"{op.name}: upscale rule downscales {want}"
    fraction_of_placeable_actors = (
        _STEP_UPSCALE_PLACEABLE_FRACTION
        if decision.rule in _CAPPED_UPSCALE_RULES
        else None
    )
    granted = ctx.capacity.grant_op_up_to(
        op, want, fraction_of_placeable_actors=fraction_of_placeable_actors
    )
    if granted is None:
        return OpDecision(decision.rule, unmet=want.delta)
    return OpDecision(decision.rule, request=granted, unmet=want.delta - granted.delta)


def _place_downscale(
    *,
    op: "ExperimentalActorPoolMapOperator",
    decision: OpDecision,
    ctx: DecisionContext,
) -> OpDecision:
    """``decision`` with its downscale placed by the ledger, or no request if
    it finds no actor to remove."""
    request = decision.request
    if request is None:
        return decision
    assert request.delta < 0, f"{op.name}: downscale rule upscales {request}"
    return OpDecision(decision.rule, ctx.capacity.place_downscale(op, request))
