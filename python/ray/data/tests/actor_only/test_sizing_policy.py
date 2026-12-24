"""Unit tests for the sizer's policy: the op status machine, the step sizes,
``SizingPolicy.wanted_change`` (one rule per op from its status and signals) and
``SizingPolicy.decide`` (priority, capacity, cooldown). Duck-typed doubles; no
cluster."""

import sys
from collections import Counter
from types import SimpleNamespace
from typing import Any, Dict, Optional, Sequence, Tuple, cast

import pytest

from ray.data._internal.actor_autoscaler import (
    ActorPoolScalingRequest,
    AutoscalingActorPool,
)
from ray.data._internal.execution.execution_flags import SIZER_ALLOCATION_SETTLE_S
from ray.data._internal.execution.interfaces import ExecutionResources
from ray.data._internal.execution.interfaces.common import ActorStatus
from ray.data._internal.experimental.execution.operators.actor_pool_models import (
    ScaleDownRequest,
)
from ray.data._internal.experimental.execution.sizer.bottleneck_observer import (
    EdgeOBPShareBreakdown,
    OpShareBreakdown,
    Snapshot,
)
from ray.data._internal.experimental.execution.sizer.capacity_ledger import (
    _actors_to_fit,
)
from ray.data._internal.experimental.execution.sizer.common import SizeChange
from ray.data._internal.experimental.execution.sizer.models import (
    ClusterStateSnapshot,
)
from ray.data._internal.experimental.execution.sizer.op_status import (
    Cooling,
    Held,
    IllegalStatusTransition,
    OpStatusKind,
    OpStatusMachine,
)
from ray.data._internal.experimental.execution.sizer.policy.context import (
    DecisionContext,
)
from ray.data._internal.experimental.execution.sizer.policy.sizing_policy import (
    SizingPolicy,
)
from ray.data._internal.experimental.execution.sizer.policy.states import (
    OpRule,
    SizerPhase,
)
from ray.data._internal.experimental.execution.sizer.policy.steps import (
    Direction,
    StepSizes,
)
from ray.data._internal.util import GiB, MiB
from ray.data.tests.actor_only.actor_only_test_utils import first_fit_ledger

# --- doubles -------------------------------------------------------------------


class _Pool:
    def __init__(self, *, current=4, min_size=1, max_size=100, cpu=1, gpu=0):
        self.current = current
        self._min_size = min_size
        self._max_size = max_size
        self._per_actor = ExecutionResources(cpu=cpu, gpu=gpu)
        self.pending = 0
        self.draining = 0
        # Node of each draining actor an upscale may reclaim, in reclaim order.
        self.reclaimable_nodes: list = []

    def committed_size(self):
        return self.current

    def min_size(self):
        return self._min_size

    def max_size(self):
        return self._max_size

    bounded_max_size = AutoscalingActorPool.bounded_max_size

    def per_actor_resource_usage(self):
        return self._per_actor

    def num_pending_actors(self):
        return self.pending

    def num_draining_actors(self):
        return self.draining

    def num_reclaimable_draining_actors(self):
        return len(self.reclaimable_nodes)

    def reclaimable_node_ids(self, *, limit):
        return self.reclaimable_nodes[:limit]

    def max_actor_concurrency(self):
        return 1


class _Op:
    def __init__(
        self,
        name,
        pool=None,
        *,
        held=False,
        completed=False,
        no_more_tasks=False,
        cooling=False,
    ):
        self.name = name
        self._pool = pool or _Pool()
        self.pending_first_input = held
        self.completed = completed
        # Launches no more tasks, with tasks possibly still in flight.
        self.no_more_tasks = no_more_tasks
        # Read by ``_policy``, which starts the op cooling.
        self.cooling = cooling
        self.input_dependencies = []
        # Actors per node, as ``actor_counts_by_node`` reports them.
        self.actors_by_node: Dict[str, int] = {}

    @property
    def actor_pool(self):
        return self._pool

    def awaiting_first_input(self):
        return self.pending_first_input

    def will_launch_no_more_tasks(self):
        return self.no_more_tasks or self.completed

    def has_completed(self):
        return self.completed

    def has_execution_finished(self):
        return self.completed

    def min_max_resource_requirements(self):
        per_actor = self._pool.per_actor_resource_usage()
        return (
            per_actor.scale(self._pool.min_size()),
            per_actor.scale(self._pool.max_size()),
        )

    def actor_counts_by_node(self):
        return {
            node: Counter({ActorStatus.ACTIVE: n})
            for node, n in self.actors_by_node.items()
        }


def _op(
    name,
    *,
    held=False,
    completed=False,
    no_more_tasks=False,
    cooling=False,
    **pool,
) -> Any:
    """An op over a ``_Pool(**pool)``: ``held`` until its first input,
    ``completed``, launching ``no_more_tasks`` with tasks still in flight, or
    ``cooling`` once ``_policy`` builds its statuses."""
    return _Op(
        name,
        _Pool(**pool),
        held=held,
        completed=completed,
        no_more_tasks=no_more_tasks,
        cooling=cooling,
    )


def _bottleneck_snapshot(
    shares: Dict[Any, Tuple[float, float, float]],
    *,
    bottlenecks: Sequence[Tuple[Any, float]] = (),
    edge_shares: Optional[Dict[Tuple[Any, Any], EdgeOBPShareBreakdown]] = None,
    peak_busy_actors: Optional[Dict[Any, float]] = None,
) -> Snapshot:
    """A bottleneck snapshot over ``shares``: op -> (busy, obp, starved)."""
    return Snapshot(
        shares={
            op: OpShareBreakdown(
                busy=busy,
                obp=obp,
                starved=starved,
            )
            for op, (busy, obp, starved) in shares.items()
        },
        edges=(),
        bottlenecks=tuple(bottlenecks),
        edge_shares=dict(edge_shares or {}),
        peak_busy_actors=dict(peak_busy_actors or {}),
    )


def _profiles(ops, next_ops=None):
    next_ops = {op: tuple((next_ops or {}).get(op, ())) for op in ops}
    return SimpleNamespace(
        actor_pool_ops=tuple(ops),
        non_pg_ops=tuple(ops),
        next_ops=next_ops,
        prev_ops={op: () for op in ops},
        is_pg_managed=lambda op: False,
        resource_type=lambda op: (
            "gpu" if op.actor_pool.per_actor_resource_usage().gpu > 0 else "cpu"
        ),
    )


def _decision_ctx(
    ops, snapshot: ClusterStateSnapshot, *, bottleneck_snapshot, phase
) -> DecisionContext:
    return DecisionContext(
        phase=phase,
        capacity=first_fit_ledger(snapshot),
        apmo_profiles=cast(Any, _profiles(ops)),
        snapshot=snapshot,
        now=0.0,
        bottleneck_snapshot=bottleneck_snapshot,
    )


def _ctx(
    ops,
    *,
    bottleneck_snapshot=None,
    free_cpu=100.0,
    phase=SizerPhase.STEADY,
    allocation_age_s=float("inf"),
) -> DecisionContext:
    """A context over one 100-CPU node that every op may use."""
    snapshot = ClusterStateSnapshot(
        schedulable_nodes_by_op={op: frozenset({"node"}) for op in ops},
        reserved_by_node={"node": ExecutionResources(cpu=100)},
        free_by_node={"node": ExecutionResources(cpu=free_cpu)},
        ordered_ops=tuple(ops),
        seconds_since_allocation_change=allocation_age_s,
    )
    return _decision_ctx(
        ops, snapshot, bottleneck_snapshot=bottleneck_snapshot, phase=phase
    )


def _gpu_node_ctx(
    ops,
    *,
    free_by_node,
    shares,
    bottlenecks,
    free_after_drains_by_node=None,
    allocation_age_s=float("inf"),
) -> DecisionContext:
    """A STEADY context over nodes with 8 CPUs and 1 GPU each, every op
    allowed on every node."""
    nodes = frozenset(free_by_node)
    snapshot = ClusterStateSnapshot(
        schedulable_nodes_by_op={op: nodes for op in ops},
        reserved_by_node={n: ExecutionResources(cpu=8, gpu=1) for n in nodes},
        free_by_node=free_by_node,
        free_after_drains_by_node=free_after_drains_by_node or {},
        ordered_ops=tuple(ops),
        seconds_since_allocation_change=allocation_age_s,
    )
    return _decision_ctx(
        ops,
        snapshot,
        bottleneck_snapshot=_bottleneck_snapshot(shares, bottlenecks=bottlenecks),
        phase=SizerPhase.STEADY,
    )


def _policy(ops, next_ops=None, steps=None) -> Tuple[SizingPolicy, OpStatusMachine]:
    """A policy over ``ops``; each op built with ``cooling=True`` starts
    cooling."""
    statuses = OpStatusMachine(ops=ops, cooldown_s=10.0)
    for op in ops:
        if op.cooling:
            statuses.start_cooling(op=op, now=0.0)
    policy = SizingPolicy(
        statuses=statuses, profiles=cast(Any, _profiles(ops, next_ops)), steps=steps
    )
    return policy, statuses


def _delta(decision) -> int:
    return decision.request.delta if decision.request is not None else 0


# --- OpStatusMachine -----------------------------------------------------------


def test_status_holds_an_op_until_its_first_input_then_activates_it():
    write = _op("Write", held=True)
    statuses = OpStatusMachine(ops=[write])
    assert statuses.status(write) == Held(reserved=0)

    statuses.set_reserved(op=write, n=4)
    statuses.on_tick(now=0.0)
    assert statuses.status(write) == Held(reserved=4)  # still waiting

    write.pending_first_input = False
    statuses.on_tick(now=1.0)
    assert statuses.kind(write) is OpStatusKind.ACTIVE


def test_status_an_upscale_cools_once_its_actors_land():
    op = _op("op", current=4)
    statuses = OpStatusMachine(ops=[op], cooldown_s=10.0)
    statuses.start_cooling(op=op, now=0.0, upscale_from=4)
    op.actor_pool.pending = 2

    assert statuses.on_tick(now=0.0) == {}
    # Actors still pending: the cooldown has not started.
    assert statuses.status(op) == Cooling(until=None, upscale_from=4)

    # One pending actor expired without starting: 5 actors landed, not 6.
    op.actor_pool.pending = 0
    op.actor_pool.current = 5
    assert statuses.on_tick(now=5.0) == {op: SizeChange(before=4, after=5)}
    assert statuses.status(op) == Cooling(until=15.0)  # landed at 5s

    statuses.on_tick(now=14.0)
    assert statuses.kind(op) is OpStatusKind.COOLING
    statuses.on_tick(now=15.0)
    assert statuses.kind(op) is OpStatusKind.ACTIVE


def test_status_a_downscale_cools_from_the_decision_while_actors_drain():
    # Draining actors serve no tasks, so the window describes the new size
    # at once; a long drain does not hold the op in cooling.
    op = _op("op")
    statuses = OpStatusMachine(ops=[op], cooldown_s=10.0)
    statuses.start_cooling(op=op, now=0.0)
    op.actor_pool.draining = 3
    assert statuses.status(op) == Cooling(until=10.0)
    assert statuses.on_tick(now=10.0) == {}
    assert statuses.kind(op) is OpStatusKind.ACTIVE


def test_status_completed_is_derived_and_a_reopened_op_resumes_active():
    """Completed comes from the op itself, and overrides any stored status.
    Lineage reconstruction can reopen a completed op; it then resumes as
    active, not in whatever status it held when it completed."""
    op = _op("op")
    statuses = OpStatusMachine(ops=[op])
    statuses.start_cooling(op=op, now=0.0)
    op.completed = True
    assert statuses.kind(op) is OpStatusKind.COMPLETED
    statuses.on_tick(now=0.0)

    op.completed = False  # reopened
    assert statuses.kind(op) is OpStatusKind.ACTIVE


def test_status_a_held_op_cannot_cool():
    op = _op("op", held=True)
    statuses = OpStatusMachine(ops=[op])
    with pytest.raises(IllegalStatusTransition):
        statuses.start_cooling(op=op, now=0.0)


# --- StepSizes -----------------------------------------------------------------


@pytest.mark.parametrize(
    "moves, size, expected",
    [
        # x1.5 up, x0.8 down.
        pytest.param((), 10, {Direction.UP: 5, Direction.DOWN: -2}, id="first-step"),
        # The same direction again doubles the step, up to x1.5 / x0.5.
        pytest.param((Direction.UP,), 10, {Direction.UP: 5}, id="up-capped-at-x1.5"),
        # A turn halves the upscale step to x1.25, and the next one doubles it back.
        pytest.param(
            (Direction.DOWN, Direction.UP), 8, {Direction.UP: 4}, id="up-again-doubles"
        ),
        pytest.param(
            (Direction.DOWN,), 10, {Direction.DOWN: -4}, id="down-again-doubles"
        ),
        pytest.param(
            (Direction.DOWN, Direction.DOWN),
            10,
            {Direction.DOWN: -5},
            id="down-capped-at-x0.5",
        ),
        # Turning around halves the step: x0.9 after an upscale, x1.25 after
        # a downscale.
        pytest.param((Direction.UP,), 10, {Direction.DOWN: -1}, id="turn-down"),
        pytest.param((Direction.DOWN,), 8, {Direction.UP: 2}, id="turn-up"),
        # Every step moves at least one actor.
        pytest.param(
            (), 1, {Direction.UP: 1, Direction.DOWN: -1}, id="one-actor-minimum"
        ),
        pytest.param((), 0, {Direction.UP: 1}, id="empty-pool"),
    ],
)
def test_step_sizes(moves, size, expected):
    op = _op("op")
    steps = StepSizes(upscale_step=0.5, downscale_step=0.2)
    for direction in moves:
        _take_step(steps, op, direction, size)
    for direction, delta in expected.items():
        assert steps.delta(op=op, direction=direction, size=size) == delta


def _take_step(steps: StepSizes, op, direction: Direction, size: int) -> int:
    """One full step of ``op`` from ``size``, recorded as it landed."""
    after = size + steps.delta(op=op, direction=direction, size=size)
    steps.record(op=op, direction=direction, before=size, after=after)
    return after


def test_step_sizes_settle_when_an_op_keeps_turning_around():
    op = _op("op")
    steps = StepSizes(upscale_step=0.5, downscale_step=0.2)
    sizes = [20]
    for direction in [Direction.UP, Direction.DOWN] * 6:
        sizes.append(_take_step(steps, op, direction, sizes[-1]))
    assert sizes == [20, 30, 27, 34, 32, 36, 35, 37, 36, 37, 36, 37, 36]
    # Each turn halves the step, so the swings shrink to one actor.
    swings = [abs(b - a) for a, b in zip(sizes, sizes[1:])]
    assert swings[-5:] == [1, 1, 1, 1, 1]


@pytest.mark.parametrize(
    "after, next_delta",
    [
        # All +5 landed: the step doubles, to x1.5.
        pytest.param(25, 10, id="all-landed"),
        # Cut from +5 to +1: the next upscale keeps the 0.25 step it asked for.
        pytest.param(21, 5, id="one-landed"),
        # Nothing landed: the next try uses the same step.
        pytest.param(20, 5, id="nothing-landed"),
    ],
)
def test_upscale_keeps_the_step_it_asked_for(after, next_delta):
    op = _op("op")
    steps = StepSizes(upscale_step=0.25, downscale_step=0.2)
    steps.record(op=op, direction=Direction.UP, before=20, after=after)
    assert steps.delta(op=op, direction=Direction.UP, size=20) == next_delta


def test_step_sizes_reset():
    op = _op("op")
    steps = StepSizes(upscale_step=0.5, downscale_step=0.2)
    _take_step(steps, op, Direction.DOWN, 10)
    steps.reset()
    assert steps.delta(op=op, direction=Direction.DOWN, size=10) == -2


# --- wanted_change: one rule per op from its status and signals --------------------


def _one_op_snapshot(op, shares, severity) -> Snapshot:
    """A bottleneck snapshot that measured ``op`` as ``shares`` (busy, obp,
    starved), or not at all when ``shares`` is None, and named it a
    bottleneck at ``severity`` when that is set."""
    return _bottleneck_snapshot(
        {} if shares is None else {op: shares},
        bottlenecks=[] if severity is None else [(op, severity)],
    )


@pytest.mark.parametrize(
    "op_kwargs",
    [
        pytest.param(dict(completed=True), id="completed"),
        # Tasks still in flight, nothing left to launch, and min size above
        # zero: the pool still goes, and busy actors drain.
        pytest.param(dict(no_more_tasks=True, min_size=2), id="no-more-tasks"),
    ],
)
def test_wanted_change_releases_the_pool_once_no_more_tasks_launch(op_kwargs):
    op = _op("op", current=3, **op_kwargs)
    policy, _ = _policy([op])
    decision = policy.wanted_change(op=op, ctx=_ctx([op]))
    assert (decision.rule, decision.request) == (
        OpRule.RELEASE_POOL,
        ActorPoolScalingRequest(
            delta=-3, force=True, reason="operator launches no more tasks"
        ),
    )


@pytest.mark.parametrize(
    "op_kwargs, shares, severity",
    [
        pytest.param(dict(current=0, completed=True), None, None, id="completed-empty"),
        pytest.param(dict(current=0, held=True), None, None, id="held"),
        pytest.param(dict(current=4, cooling=True), (1.0, 0, 0), 0.5, id="cooling"),
        pytest.param(
            dict(current=4, min_size=4, max_size=4), (1.0, 0, 0), 0.5, id="fixed-size"
        ),
        pytest.param(
            dict(current=2, min_size=2), (0.0, 0.0, 1.0), None, id="idle-at-min"
        ),
        pytest.param(dict(current=4), None, None, id="not-measured"),
    ],
)
def test_wanted_change_keeps_the_size(op_kwargs, shares, severity):
    op = _op("op", **op_kwargs)
    policy, _ = _policy([op])
    ctx = _ctx([op], bottleneck_snapshot=_one_op_snapshot(op, shares, severity))
    decision = policy.wanted_change(op=op, ctx=ctx)
    assert (decision.rule, decision.request) == (OpRule.NONE, None)


@pytest.mark.parametrize(
    "cooling", [pytest.param(False, id="active"), pytest.param(True, id="cooling")]
)
def test_wanted_change_upscales_to_min_size_even_while_cooling(cooling):
    op = _op("op", current=1, min_size=3, cooling=cooling)
    policy, _ = _policy([op])
    decision = policy.wanted_change(
        op=op,
        ctx=_ctx([op], bottleneck_snapshot=_bottleneck_snapshot({op: (1.0, 0, 0)})),
    )
    assert (decision.rule, _delta(decision)) == (OpRule.UPSCALE_TO_MIN, 2)


def test_wanted_change_upscales_to_the_warmup_share_in_warmup():
    """On one 100-CPU node the warmup share is (100 - 1 floor) x 0.8 = 79.2
    -> 79 actors: 78 more than the 1 running."""
    op = _op("op", current=1)
    policy, _ = _policy([op])
    decision = policy.wanted_change(op=op, ctx=_ctx([op], phase=SizerPhase.WARMUP))
    assert (decision.rule, _delta(decision)) == (OpRule.UPSCALE_TO_WARMUP_SHARE, 78)


def _release(statuses: OpStatusMachine, op, *, held: int) -> None:
    """``op`` held ``held`` actors' worth on "node", then its first input
    arrives: the next tick releases its hold."""
    statuses.set_reserved(op=op, n=held, by_node={"node": held})
    op.pending_first_input = False
    statuses.on_tick(now=0.0)


@pytest.mark.parametrize(
    "phase",
    [
        pytest.param(SizerPhase.WARMUP, id="warmup"),
        # Released after the warmup timeout: still grows to its share once.
        pytest.param(SizerPhase.STEADY, id="steady"),
    ],
)
def test_wanted_change_grows_a_released_op_to_its_warmup_share(phase):
    """On one 100-CPU node the share is 79 actors (see above). The hold
    reserved only 10, but the op asks for its whole share."""
    op = _op("op", current=1, held=True)
    policy, statuses = _policy([op])
    _release(statuses, op, held=10)
    decision = policy.wanted_change(op=op, ctx=_ctx([op], phase=phase))
    assert decision.rule is OpRule.UPSCALE_RELEASED_HOLD
    assert decision.request == ActorPoolScalingRequest.upscale(
        delta=78, reason="room held until its first input"
    )


@pytest.mark.parametrize(
    "phase, expected_delta",
    [
        # Warmup recomputes the share every tick, so it asks again.
        pytest.param(SizerPhase.WARMUP, 78, id="warmup"),
        # After warmup the release paid out once; bottleneck steps take over.
        pytest.param(SizerPhase.STEADY, 0, id="steady"),
    ],
)
def test_wanted_change_after_a_released_ops_pending_actors_expire(
    phase, expected_delta
):
    op = _op("op", current=1, held=True)
    policy, statuses = _policy([op])
    _release(statuses, op, held=10)
    # The payout's pending actors expired without starting, and the next tick
    # no longer reports the release.
    statuses.on_tick(now=1.0)
    decision = policy.wanted_change(op=op, ctx=_ctx([op], phase=phase))
    assert _delta(decision) == expected_delta


def test_decide_grants_a_released_op_after_min_sizes_before_other_upscales():
    """The room a released op held is handed back to the free map on its
    release tick, so it must not lose that room to an op earlier in the tick's
    order that wants its warmup share."""
    grows = _op("grows", current=1)
    released = _op("released", current=0, held=True)
    below_min = _op("below_min", current=0, min_size=2)
    ops = [grows, released, below_min]
    policy, statuses = _policy(ops)
    _release(statuses, released, held=10)
    decisions = policy.decide(ctx=_ctx(ops, phase=SizerPhase.WARMUP))
    assert [(op, decisions[op].rule) for op in decisions] == [
        (below_min, OpRule.UPSCALE_TO_MIN),
        (released, OpRule.UPSCALE_RELEASED_HOLD),
        (grows, OpRule.UPSCALE_TO_WARMUP_SHARE),
    ]


@pytest.mark.parametrize(
    "pool, busy, obp, starved, bottleneck, expected",
    [
        pytest.param(
            dict(current=4),
            1.0,
            0.0,
            0.0,
            True,
            (OpRule.UPSCALE_BOTTLENECK, 2),
            id="named-bottleneck-steps-up",
        ),
        pytest.param(
            dict(current=9, max_size=10),
            1.0,
            0.0,
            0.0,
            True,
            (OpRule.UPSCALE_BOTTLENECK, 1),
            id="capped-at-pool-max",
        ),
        pytest.param(
            dict(current=4),
            0.95,
            0.0,
            0.0,
            False,
            (OpRule.UPSCALE_BUSY, 2),
            id="nearly-always-busy-steps-up",
        ),
        pytest.param(
            dict(current=4),
            0.1,
            0.85,
            0.05,
            False,
            (OpRule.DOWNSCALE_BLOCKED, -1),
            id="blocked-by-consumer-steps-down",
        ),
        pytest.param(
            dict(current=4),
            0.55,
            0.45,
            0.0,
            False,
            (OpRule.DOWNSCALE_BLOCKED, -1),
            id="blocked-some-of-the-time-steps-down",
        ),
        pytest.param(
            dict(current=4),
            0.85,
            0.05,
            0.0,
            False,
            (OpRule.NONE, 0),
            id="blocked-within-the-margin",
        ),
        pytest.param(
            dict(current=4),
            0.02,
            0.0,
            0.98,
            False,
            (OpRule.DOWNSCALE_IDLE, -1),
            id="idle-steps-down",
        ),
        # 3 actors would be busy 0.8 x 4/3 > 0.9.
        pytest.param(
            dict(current=4),
            0.6,
            0.2,
            0.2,
            False,
            (OpRule.NONE, 0),
            id="waste-too-small-to-remove-an-actor",
        ),
        pytest.param(
            dict(current=4),
            0.85,
            0.05,
            0.05,
            False,
            (OpRule.NONE, 0),
            id="waste-within-noise",
        ),
    ],
)
def test_wanted_change_steps_an_active_op_from_its_window(
    pool, busy, obp, starved, bottleneck, expected
):
    """The first step is x1.5 up or x0.8 down."""
    op = _op("op", **pool)
    policy, _ = _policy([op])
    bottleneck_snapshot = _bottleneck_snapshot(
        {op: (busy, obp, starved)}, bottlenecks=[(op, 0.5)] if bottleneck else ()
    )
    decision = policy.wanted_change(
        op=op, ctx=_ctx([op], bottleneck_snapshot=bottleneck_snapshot)
    )
    assert (decision.rule, _delta(decision)) == expected


def test_wanted_change_does_not_upscale_busy_ops_while_a_bottleneck_is_named():
    busy, named = _op("busy"), _op("named")
    policy, _ = _policy([busy, named])
    bottleneck_snapshot = _bottleneck_snapshot(
        {busy: (0.95, 0, 0), named: (1.0, 0, 0)}, bottlenecks=[(named, 0.5)]
    )
    assert (
        policy.wanted_change(
            op=busy, ctx=_ctx([busy, named], bottleneck_snapshot=bottleneck_snapshot)
        ).rule
        is OpRule.NONE
    )


def test_wanted_change_does_not_upscale_a_bottleneck_behind_a_more_severe_one():
    upstream, downstream = _op("upstream"), _op("downstream")
    policy, _ = _policy([upstream, downstream], next_ops={upstream: [downstream]})
    bottleneck_snapshot = _bottleneck_snapshot(
        {upstream: (1.0, 0, 0), downstream: (1.0, 0, 0)},
        bottlenecks=[(upstream, 0.6), (downstream, 0.3)],
    )
    ctx = _ctx([upstream, downstream], bottleneck_snapshot=bottleneck_snapshot)
    assert policy.wanted_change(op=downstream, ctx=ctx).rule is OpRule.NONE
    assert policy.wanted_change(op=upstream, ctx=ctx).rule is OpRule.UPSCALE_BOTTLENECK


@pytest.mark.parametrize(
    "consumer_starved, downscales",
    [
        pytest.param(0.04, True, id="consumer-barely-starved"),
        pytest.param(0.1, False, id="consumer-starving"),
    ],
)
def test_wanted_change_keeps_a_blocked_op_that_feeds_a_starving_op(
    consumer_starved, downscales
):
    producer, consumer = _op("producer"), _op("consumer")
    policy, _ = _policy([producer, consumer], next_ops={producer: [consumer]})
    bottleneck_snapshot = _bottleneck_snapshot(
        {producer: (0.1, 0.85, 0.05), consumer: (0.5, 0, consumer_starved)},
        edge_shares={
            (producer, consumer): EdgeOBPShareBreakdown(
                producer_obp_consumer_full=0.85,
                producer_obp_consumer_idle=0,
                producer_obp_consumer_queue_full=0.85,
            )
        },
    )
    decision = policy.wanted_change(
        op=producer,
        ctx=_ctx([producer, consumer], bottleneck_snapshot=bottleneck_snapshot),
    )
    assert (decision.rule is OpRule.DOWNSCALE_BLOCKED) == downscales


@pytest.mark.parametrize(
    "queue_full, downscales",
    [
        pytest.param(0.85, True, id="consumer-queue-full"),
        # Every consumer slot was busy, but it had free queue positions: it
        # would take more input, so the producer keeps its actors.
        pytest.param(0.0, False, id="consumer-has-free-queue-positions"),
    ],
)
def test_wanted_change_downscales_a_blocked_op_only_if_its_consumer_queue_is_full(
    queue_full, downscales
):
    producer, consumer = _op("producer"), _op("consumer")
    policy, _ = _policy([producer, consumer], next_ops={producer: [consumer]})
    bottleneck_snapshot = _bottleneck_snapshot(
        {producer: (0.1, 0.85, 0.05), consumer: (0.5, 0, 0)},
        edge_shares={
            (producer, consumer): EdgeOBPShareBreakdown(
                producer_obp_consumer_full=0.85,
                producer_obp_consumer_idle=0,
                producer_obp_consumer_queue_full=queue_full,
            )
        },
    )
    decision = policy.wanted_change(
        op=producer,
        ctx=_ctx([producer, consumer], bottleneck_snapshot=bottleneck_snapshot),
    )
    assert (decision.rule is OpRule.DOWNSCALE_BLOCKED) == downscales


@pytest.mark.parametrize(
    "size, starved, earlier_downscales, delta",
    [
        # Half the slot time idle: one x0.8 step, above the floor of
        # ceil(100 x 0.5 / 0.9) = 56.
        pytest.param(100, 0.5, 0, -20, id="step-above-floor"),
        # Idle 0.15: the floor ceil(100 x 0.85 / 0.9) = 95 cuts the x0.8 step.
        pytest.param(100, 0.15, 0, -5, id="floor-cuts-step"),
        # The doubled step (x0.6 -> 48) stops at the floor
        # ceil(80 x 0.625 / 0.9) = 56.
        pytest.param(80, 0.375, 1, -24, id="floor-cuts-doubled-step"),
    ],
)
def test_wanted_change_downscales_no_further_than_keeps_the_op_below_busy(
    size, starved, earlier_downscales, delta
):
    op = _op("op", current=size, max_size=200)
    policy, _ = _policy([op])
    for _ in range(earlier_downscales):
        _take_step(policy.steps, op, Direction.DOWN, 10)
    bottleneck_snapshot = _bottleneck_snapshot({op: (1.0 - starved, 0.0, starved)})
    decision = policy.wanted_change(
        op=op, ctx=_ctx([op], bottleneck_snapshot=bottleneck_snapshot)
    )
    assert (decision.rule, _delta(decision)) == (OpRule.DOWNSCALE_IDLE, delta)


@pytest.mark.parametrize(
    "peak_busy_actors, rule, delta",
    [
        pytest.param(0.0, None, -20, id="no-recent-peak"),
        # The floor ceil(81 / 0.9) = 90 cuts the x0.8 step.
        pytest.param(81.0, None, -10, id="peak-cuts-the-step"),
        pytest.param(100.0, OpRule.NONE, 0, id="fully-busy-lately"),
    ],
)
@pytest.mark.parametrize(
    "shares, downscale_rule",
    [
        pytest.param((0.1, 0.9, 0.0), OpRule.DOWNSCALE_BLOCKED, id="blocked"),
        pytest.param((0.1, 0.0, 0.9), OpRule.DOWNSCALE_IDLE, id="starved"),
    ],
)
def test_wanted_change_keeps_the_actors_the_recent_peak_needs(
    shares, downscale_rule, peak_busy_actors, rule, delta
):
    op = _op("op", current=100, max_size=200)
    policy, _ = _policy([op])
    bottleneck_snapshot = _bottleneck_snapshot(
        {op: shares}, peak_busy_actors={op: peak_busy_actors}
    )
    decision = policy.wanted_change(
        op=op, ctx=_ctx([op], bottleneck_snapshot=bottleneck_snapshot)
    )
    assert (decision.rule, _delta(decision)) == (rule or downscale_rule, delta)


# --- decide: priority, capacity and cooldown -----------------------------------


def test_decide_grants_free_capacity_in_priority_order():
    """Two CPUs free: the op below min size takes one first, then the more
    severe bottleneck takes the other; the less severe one gets nothing."""
    below_min = _op("below_min", current=0, min_size=1)
    mild = _op("mild", current=2)
    severe = _op("severe", current=2)
    ops = [mild, severe, below_min]
    policy, statuses = _policy(ops)
    bottleneck_snapshot = _bottleneck_snapshot(
        {mild: (1.0, 0, 0), severe: (1.0, 0, 0)},
        bottlenecks=[(severe, 0.6), (mild, 0.3)],
    )
    decisions = policy.decide(
        ctx=_ctx(ops, bottleneck_snapshot=bottleneck_snapshot, free_cpu=2)
    )
    assert list(decisions) == [below_min, severe, mild]
    assert _delta(decisions[below_min]) == 1
    assert _delta(decisions[severe]) == 1  # wanted 1 (x1.5 of 2), got 1
    assert decisions[mild].rule is OpRule.UPSCALE_BOTTLENECK
    assert decisions[mild].request is None  # no room left
    # The part that found no room stays on the decision, for WHERE.
    assert decisions[mild].unmet == 1
    assert decisions[severe].unmet == 0
    # Only the op the policy stepped cools down.
    assert statuses.kind(severe) is OpStatusKind.COOLING
    assert statuses.kind(mild) is OpStatusKind.ACTIVE
    assert statuses.kind(below_min) is OpStatusKind.ACTIVE


@pytest.mark.parametrize(
    "free_cpu, expected",
    [
        # 6 actors fit; the step asks for 5 and gets half of the 6.
        pytest.param(6, 3, id="half-of-what-fits"),
        # Half of 1 rounds down to 0, but the step still takes the one.
        pytest.param(1, 1, id="one-fits"),
        # 20 fit; the step's 5 is under half, so the share does not cut it.
        pytest.param(20, 5, id="step-under-the-share"),
    ],
)
def test_decide_caps_a_step_upscale_at_half_of_the_free_room(free_cpu, expected):
    """A bottleneck upscale takes at most half of the actors that fit in the
    free room, and at least one, so the ops after it still find room."""
    op = _op("op", current=10)
    steps = StepSizes(upscale_step=0.5, downscale_step=0.2)
    policy, _ = _policy([op], steps=steps)
    bottleneck_snapshot = _bottleneck_snapshot(
        {op: (1.0, 0, 0)}, bottlenecks=[(op, 0.5)]
    )

    decisions = policy.decide(
        ctx=_ctx([op], bottleneck_snapshot=bottleneck_snapshot, free_cpu=free_cpu)
    )

    assert (_delta(decisions[op]), decisions[op].unmet) == (expected, 5 - expected)


@pytest.mark.parametrize(
    "free_cpu, expected",
    [
        # Half of the 6 that fit is 3, under a tenth of the op's 40.
        pytest.param(6, 4, id="a-tenth-of-the-size"),
        # A tenth is 4, but only 2 fit.
        pytest.param(2, 2, id="fewer-fit"),
        # Half of the 12 that fit is over a tenth of the size.
        pytest.param(12, 6, id="half-of-what-fits"),
    ],
)
def test_decide_keeps_a_step_upscale_at_a_tenth_of_the_size(free_cpu, expected):
    """The cap on a step upscale never cuts it below a tenth of the op's size,
    but the actors that fit still limit it."""
    op = _op("op", current=40)
    steps = StepSizes(upscale_step=0.5, downscale_step=0.2)
    policy, _ = _policy([op], steps=steps)
    bottleneck_snapshot = _bottleneck_snapshot(
        {op: (1.0, 0, 0)}, bottlenecks=[(op, 0.5)]
    )

    decisions = policy.decide(
        ctx=_ctx([op], bottleneck_snapshot=bottleneck_snapshot, free_cpu=free_cpu)
    )

    assert (_delta(decisions[op]), decisions[op].unmet) == (expected, 20 - expected)


def test_decide_does_not_cap_an_upscale_to_min_size():
    """An op below its min size is owed the whole gap, not a step, so the
    step upscale cap does not cut it."""
    op = _op("op", current=0, min_size=4)
    policy, _ = _policy([op])

    decisions = policy.decide(ctx=_ctx([op], free_cpu=4))

    assert (decisions[op].rule, _delta(decisions[op])) == (OpRule.UPSCALE_TO_MIN, 4)


def test_decide_adapts_the_step_only_for_a_resize_it_made():
    op = _op("op", current=20)
    steps = StepSizes(upscale_step=0.25, downscale_step=0.2)
    policy, statuses = _policy([op], steps=steps)
    bottleneck_snapshot = _bottleneck_snapshot(
        {op: (1.0, 0, 0)}, bottlenecks=[(op, 0.5)]
    )

    # No room: no resize, so the step stays and the op does not cool.
    policy.decide(ctx=_ctx([op], bottleneck_snapshot=bottleneck_snapshot, free_cpu=0))
    assert statuses.kind(op) is OpStatusKind.ACTIVE
    assert steps.delta(op=op, direction=Direction.UP, size=20) == 5

    policy.decide(ctx=_ctx([op], bottleneck_snapshot=bottleneck_snapshot))
    assert statuses.status(op) == Cooling(until=None, upscale_from=20)
    # The step adapts once the actors land, not at the decision.
    assert steps.delta(op=op, direction=Direction.UP, size=20) == 5

    # 3 of the 5 actors started: the cut upscale keeps its 0.25 step.
    op.actor_pool.current = 23
    policy.record_landed_upscales(landed=statuses.on_tick(now=1.0))
    assert steps.delta(op=op, direction=Direction.UP, size=20) == 5


def test_decide_records_a_downscale_at_the_decision():
    op = _op("op", current=10)
    steps = StepSizes(upscale_step=0.5, downscale_step=0.2)
    policy, statuses = _policy([op], steps=steps)
    policy.decide(
        ctx=_ctx([op], bottleneck_snapshot=_bottleneck_snapshot({op: (0.0, 0.0, 1.0)}))
    )
    assert statuses.status(op) == Cooling(until=10.0)
    assert steps.delta(op=op, direction=Direction.DOWN, size=10) == -4


def test_decide_resets_every_step_when_the_allocation_changes():
    op = _op("op", current=10)
    steps = StepSizes(upscale_step=0.5, downscale_step=0.2)
    policy, _ = _policy([op], steps=steps)
    bottleneck_snapshot = _bottleneck_snapshot({op: (0.0, 0.0, 1.0)})
    policy.decide(
        ctx=_ctx([op], bottleneck_snapshot=bottleneck_snapshot, allocation_age_s=100.0)
    )
    assert steps.delta(op=op, direction=Direction.DOWN, size=10) == -4

    # The allocation changed since the last tick: its age went down.
    policy.decide(
        ctx=_ctx(
            [op], bottleneck_snapshot=_bottleneck_snapshot({}), allocation_age_s=1.0
        )
    )
    assert steps.delta(op=op, direction=Direction.DOWN, size=10) == -2


@pytest.mark.parametrize(
    "producer_nodes, gpu_free_cpus, short, downscales",
    [
        # The GPU op is short, and g1 has its GPU free but no CPU free: the
        # producer's actors on g1 make room for it, so it downscales.
        pytest.param({"g1": 2, "g2": 2}, 0, True, True, id="frees-room-for-bottleneck"),
        # The producer holds actors only on g2, whose GPU the GPU op already
        # uses: removing them frees CPUs it cannot use.
        pytest.param({"g2": 4}, 0, True, False, id="frees-the-wrong-node"),
        # g1 has a free CPU, so the GPU op gets its actor and nobody is
        # short: the blocked actors keep their queued work.
        pytest.param({"g1": 2, "g2": 2}, 1, False, False, id="nobody-short"),
    ],
)
def test_decide_downscales_a_blocked_op_only_to_make_room(
    producer_nodes, gpu_free_cpus, short, downscales
):
    producer = _op("producer", current=4, cpu=1)
    producer.actors_by_node = producer_nodes
    gpu_op = _op("gpu_op", current=1, cpu=1, gpu=1)
    ops = [producer, gpu_op]
    policy, _ = _policy(ops, next_ops={producer: [gpu_op]})
    ctx = _gpu_node_ctx(
        ops,
        free_by_node={
            "g1": ExecutionResources(cpu=gpu_free_cpus, gpu=1),
            "g2": ExecutionResources(cpu=3, gpu=0),
        },
        shares={producer: (0.1, 0.9, 0.0), gpu_op: (1.0, 0.0, 0.0)},
        bottlenecks=[(gpu_op, 0.9)],
    )
    decisions = policy.decide(ctx=ctx)
    assert decisions[gpu_op].rule is OpRule.UPSCALE_BOTTLENECK
    assert (decisions[gpu_op].unmet > 0) is short
    expected = OpRule.DOWNSCALE_BLOCKED if downscales else OpRule.NONE
    assert decisions[producer].rule is expected
    assert (decisions[producer].request is not None) is downscales


def test_decide_still_downscales_a_kept_blocked_op_that_is_idle():
    """A blocked op the gate keeps can still downscale as idle: starved
    actors have no queued work to lose."""
    producer = _op("producer", current=10)
    gpu_op = _op("gpu_op", current=1, cpu=1, gpu=1)
    ops = [producer, gpu_op]
    policy, _ = _policy(ops, next_ops={producer: [gpu_op]})
    ctx = _ctx(
        ops,
        bottleneck_snapshot=_bottleneck_snapshot(
            {producer: (0.1, 0.5, 0.4), gpu_op: (0.5, 0.0, 0.0)}
        ),
    )
    decision = policy.decide(ctx=ctx)[producer]
    assert decision.rule is OpRule.DOWNSCALE_IDLE
    assert decision.request is not None and decision.request.delta < 0


@pytest.mark.parametrize(
    "draining_nodes, expected_rule, expected_nodes",
    [
        # The GPU op is 3 actors short, and its GPU is free on g1-g3, whose
        # CPUs CPU-only actors hold. Removing one actor on each of those
        # nodes makes the room: 3, not the 5 of a full step (x0.8 of 25),
        # and none on g4, where freeing a CPU gives the GPU op nothing.
        pytest.param(
            (), OpRule.DOWNSCALE_BLOCKED, ("g1", "g2", "g3"), id="nothing-draining"
        ),
        # An earlier tick's drain frees a CPU on g1: only g2 and g3 still
        # need an actor removed.
        pytest.param(
            ("g1",), OpRule.DOWNSCALE_BLOCKED, ("g2", "g3"), id="drain-covers-one-node"
        ),
        # Drains already free the room on every node: removing more actors
        # would cut the producer twice for the same room.
        pytest.param(("g1", "g2", "g3"), OpRule.NONE, (), id="drains-cover-the-room"),
    ],
)
def test_decide_makes_only_the_room_a_short_bottleneck_needs(
    draining_nodes, expected_rule, expected_nodes
):
    """A blocked producer removes only the actors a short bottleneck needs
    gone to place, on the nodes where the room helps. Room that actors
    already draining will free counts toward it, so the producer is not cut
    twice for the same room while its drains finish."""
    producer = _op("download", current=25)
    producer.actors_by_node = {"g1": 8, "g2": 8, "g3": 8, "g4": 1}
    gpu_op = _op("Predictor", current=7, max_size=10, cpu=1, gpu=1)
    ops = [producer, gpu_op]
    policy, _ = _policy(ops, next_ops={producer: [gpu_op]})
    free = {n: ExecutionResources(cpu=0, gpu=1) for n in ("g1", "g2", "g3")}
    free["g4"] = ExecutionResources(cpu=5, gpu=0)
    free_after_drains = {n: ExecutionResources(cpu=1, gpu=1) for n in draining_nodes}
    ctx = _gpu_node_ctx(
        ops,
        free_by_node=free,
        free_after_drains_by_node=free_after_drains,
        shares={producer: (0.1, 0.9, 0.0), gpu_op: (1.0, 0.0, 0.0)},
        bottlenecks=[(gpu_op, 0.9)],
    )
    decisions = policy.decide(ctx=ctx)
    assert decisions[gpu_op].unmet == 3
    request = decisions[producer].request
    nodes = request.nodes if isinstance(request, ScaleDownRequest) else ()
    assert (decisions[producer].rule, nodes) == (
        expected_rule,
        expected_nodes,
    )


@pytest.mark.parametrize(
    "allocation_age_s, expected_rule",
    [
        # The allocation just changed: the cluster may still add a node the
        # GPU op fits on, so the producer keeps its actors.
        pytest.param(1.0, OpRule.NONE, id="allocation-changing"),
        pytest.param(
            SIZER_ALLOCATION_SETTLE_S, OpRule.DOWNSCALE_BLOCKED, id="allocation-settled"
        ),
    ],
)
def test_decide_makes_room_only_once_the_allocation_settles(
    allocation_age_s, expected_rule
):
    producer = _op("producer", current=8)
    producer.actors_by_node = {"g1": 8}
    gpu_op = _op("Predictor", current=1, max_size=2, cpu=1, gpu=1)
    ops = [producer, gpu_op]
    policy, _ = _policy(ops, next_ops={producer: [gpu_op]})
    ctx = _gpu_node_ctx(
        ops,
        free_by_node={"g1": ExecutionResources(cpu=0, gpu=1)},
        shares={producer: (0.1, 0.9, 0.0), gpu_op: (1.0, 0.0, 0.0)},
        bottlenecks=[(gpu_op, 0.9)],
        allocation_age_s=allocation_age_s,
    )
    assert policy.decide(ctx=ctx)[producer].rule is expected_rule


def test_decide_blocked_ops_share_the_room_to_make():
    """Two blocked ops in a row, and one GPU actor short: the first makes
    the room, so the second keeps its actors."""
    read = _op("read", current=8)
    read.actors_by_node = {"g1": 4, "g2": 4}
    preprocess = _op("preprocess", current=8)
    preprocess.actors_by_node = {"g1": 4, "g2": 4}
    gpu_op = _op("Predictor", current=1, max_size=2, cpu=1, gpu=1)
    ops = [read, preprocess, gpu_op]
    policy, _ = _policy(ops, next_ops={read: [preprocess], preprocess: [gpu_op]})
    ctx = _gpu_node_ctx(
        ops,
        free_by_node={
            "g1": ExecutionResources(cpu=0, gpu=1),
            "g2": ExecutionResources(cpu=0, gpu=0),
        },
        shares={
            read: (0.1, 0.9, 0.0),
            preprocess: (0.1, 0.9, 0.0),
            gpu_op: (1.0, 0.0, 0.0),
        },
        bottlenecks=[(gpu_op, 0.9)],
    )
    decisions = policy.decide(ctx=ctx)
    assert decisions[gpu_op].unmet == 1
    removed = {op: _delta(decisions[op]) for op in (read, preprocess)}
    assert sorted(removed.values()) == [-1, 0]


def test_decide_makes_room_only_from_what_upscales_left():
    """Room an upscale was granted this tick is taken. g1 has 1 CPU and 1
    GPU free. The below-min op ranks first and takes the CPU, so the GPU
    op's actor no longer fits there, and the blocked producer must remove
    one actor to make room for it."""
    producer = _op("producer", current=7)
    producer.actors_by_node = {"g1": 7}
    below_min = _op("below_min", current=0, min_size=1)
    gpu_op = _op("Predictor", current=1, max_size=2, cpu=1, gpu=1)
    ops = [producer, below_min, gpu_op]
    policy, _ = _policy(ops, next_ops={producer: [gpu_op]})
    ctx = _gpu_node_ctx(
        ops,
        free_by_node={"g1": ExecutionResources(cpu=1, gpu=1)},
        shares={producer: (0.1, 0.9, 0.0), gpu_op: (1.0, 0.0, 0.0)},
        bottlenecks=[(gpu_op, 0.9)],
    )
    decisions = policy.decide(ctx=ctx)
    assert _delta(decisions[below_min]) == 1
    assert decisions[gpu_op].unmet == 1
    assert (decisions[producer].rule, _delta(decisions[producer])) == (
        OpRule.DOWNSCALE_BLOCKED,
        -1,
    )


def test_decide_makes_room_without_the_drains_upscales_reclaim():
    """A drain an upscale reclaims frees nothing. g1 has a free GPU, and its
    one CPU is held by a draining actor of the below-min op. The below-min op
    ranks first and takes that actor back, so the CPU stays taken, and the
    blocked producer must remove one actor for the GPU op's short actor."""
    producer = _op("producer", current=7)
    producer.actors_by_node = {"g1": 7}
    below_min = _op("below_min", current=0, min_size=1)
    below_min.actor_pool.reclaimable_nodes = ["g1"]
    gpu_op = _op("Predictor", current=1, max_size=2, cpu=1, gpu=1)
    ops = [producer, below_min, gpu_op]
    policy, _ = _policy(ops, next_ops={producer: [gpu_op]})
    ctx = _gpu_node_ctx(
        ops,
        free_by_node={"g1": ExecutionResources(cpu=0, gpu=1)},
        free_after_drains_by_node={"g1": ExecutionResources(cpu=1, gpu=1)},
        shares={producer: (0.1, 0.9, 0.0), gpu_op: (1.0, 0.0, 0.0)},
        bottlenecks=[(gpu_op, 0.9)],
    )
    decisions = policy.decide(ctx=ctx)
    assert _delta(decisions[below_min]) == 1
    assert decisions[gpu_op].unmet == 1
    assert (decisions[producer].rule, _delta(decisions[producer])) == (
        OpRule.DOWNSCALE_BLOCKED,
        -1,
    )


@pytest.mark.parametrize(
    "room, expected",
    [
        # One CPU lacking: one 1-CPU actor. The GiBs of memory the short
        # actor wants are already free, so they cost nothing.
        (ExecutionResources(cpu=0, gpu=1, memory=10 * GiB), 1),
        # Already fits: nothing to remove.
        (ExecutionResources(cpu=2, gpu=1, memory=10 * GiB), 0),
        # The GPU is taken: CPU actors cannot make it fit.
        (ExecutionResources(cpu=0, gpu=0, memory=10 * GiB), None),
    ],
)
def test_actors_to_fit_counts_only_what_the_node_lacks(room, expected):
    assert (
        _actors_to_fit(
            room=room,
            per_actor=ExecutionResources(cpu=1, memory=25 * MiB),
            unmet_per_actor=ExecutionResources(cpu=1, gpu=1, memory=2 * GiB),
        )
        == expected
    )


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
