"""The bottleneck snapshot the actor-only sizer decides on.

Per operator, tracks what fraction of its serving task slots' time over a
window went to each of (a slot is one of an actor's ``max_concurrency`` task
seats):

- busy: holding a task on an actor that is not output-backpressured. Taken
  from the pool's event-driven busy-slot integral, so tasks shorter than a
  sizer tick still count.
- output-backpressured (obp): every slot of an actor whose pull budget is
  exhausted, so its outputs can't move (sampled each scheduling step)
- starved: idle slots while the op has no bundle ready to dispatch (its
  queue is empty or holds only a partial bundle), so it waits on its producer

An op with queued input but no serving actor at all (e.g. a Write sink that
could not place its first actor) counts that time as one fully busy actor:
it has work and no capacity, which is the tightest a stage can be. Without
this it would have no actor time, drop out of the snapshot, and its producer --
fully output-backpressured on it -- would be named instead.

From those, each edge ``producer -> consumer`` between actor-pool operators
gets an arrow pointing toward the side that limits it (the arrow-based method
for serial production lines): if obp(producer) exceeds starved(consumer) by
more than a margin, the limit is at or past the consumer; if it falls short by
more than the margin, the limit is at or before the producer; otherwise the
edge is a tie. Operators with no outgoing arrow are bottlenecks, except one
that is itself output-backpressured nearly all the time (whatever limits it is
downstream, outside the snapshot, e.g. a non-actor-pool consumer), or one whose
severity is below a floor (nothing waits on it much more than it waits itself,
e.g. a near-tie edge during ramp-up, or the last op working through its tail
after every upstream op has completed).

Nothing here scales a pool: the sizer samples on every scheduling-loop step,
logs one line per tick, and its sizing policy (``policy``) decides from the
snapshot.
"""

from __future__ import annotations

import enum
import heapq
import logging
import time
from collections import deque
from dataclasses import dataclass, field, replace
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Deque,
    Dict,
    Generic,
    Hashable,
    List,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
)

from ray.data._internal.execution.execution_flags import (
    SIZER_BOTTLENECK_ARROW_MARGIN,
    SIZER_BOTTLENECK_MIN_SEVERITY,
    SIZER_BOTTLENECK_WINDOW_S,
)

if TYPE_CHECKING:
    from ray.data._internal.execution.streaming_executor_state import Topology
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
        ExperimentalActorPoolMapOperator as EAPMO,
        SlotUsage,
    )
    from ray.data._internal.experimental.execution.sizer.op_profile import (
        OpProfiles,
    )

logger = logging.getLogger(__name__)

K = TypeVar("K", bound=Hashable)


@dataclass(frozen=True)
class OpShareBreakdown:
    """One operator's slot-time shares over the window."""

    busy: float
    obp: float
    starved: float
    # Share of the window spent with queued input and no serving actor (each
    # such second counts as one fully busy slot, so it is part of ``busy``).
    unstaffed: float = 0.0


class Arrow(enum.Enum):
    DOWNSTREAM = "->"
    UPSTREAM = "<-"
    TIE = "~"


@dataclass(frozen=True)
class EdgeOBPShareBreakdown:
    """One edge's joint shares over the window, as fractions of the
    producer's slot time: its output-backpressured time, split by what the
    consumer was doing at that moment::

        producer  | not blocked| output-backpressured                          |
        consumer               | has idle slot  | no idle slot                 |
        its queue                               | has room      | full         |

                               |<---- idle ---->|<----------- full ----------->|
                                                                |< queue_full >|
                  |<---------------- the producer's slot time ---------------->|

    ``idle``, ``full`` and ``queue_full`` stand for the fields
    ``producer_obp_consumer_idle``, ``producer_obp_consumer_full`` and
    ``producer_obp_consumer_queue_full``.

    The producer need not be output-backpressured for the whole window. The
    rest of its slot time, ``1 - producer_obp_consumer_full -
    producer_obp_consumer_idle``, it was not output-backpressured: running
    tasks or starved."""

    # The consumer had no idle slot: it is what holds the producer back.
    producer_obp_consumer_full: float
    # The consumer had an idle slot: the producer's own output budget (blocks
    # still in flight, counted against it until consumed) held it back.
    producer_obp_consumer_idle: float
    # The part of ``producer_obp_consumer_full`` when the consumer could not
    # queue another task either. Only a producer downscale uses it: a consumer
    # with room in its queue still wants the producer's output.
    producer_obp_consumer_queue_full: float


# Each op's nearest actor-pool neighbours on one side (``prev_ops`` or
# ``next_ops``).
Adjacency = Dict[K, Tuple[K, ...]]
OpShares = Dict[K, OpShareBreakdown]
# (producer, consumer)
EdgeKey = Tuple[K, K]
EdgeSharesByEdge = Dict[EdgeKey[K], EdgeOBPShareBreakdown]


@dataclass(frozen=True)
class Edge(Generic[K]):
    producer: K
    consumer: K
    # The edge's joint shares, as fractions of the producer's slot time.
    shares: EdgeOBPShareBreakdown
    arrow: Arrow


@dataclass(frozen=True)
class Snapshot(Generic[K]):
    shares: OpShares[K]
    edges: Tuple[Edge[K], ...]
    # Bottlenecks, most severe first, with their severity.
    bottlenecks: Tuple[Tuple[K, float], ...]
    # Joint shares per (producer, consumer); an edge missing here falls back
    # to the producer's whole output backpressure as ``producer_obp_consumer_full``.
    edge_shares: EdgeSharesByEdge[K] = field(default_factory=dict)
    # How many actors' worth of slot time each op spent not starved in its
    # busiest readings lately. An idle downscale keeps enough actors for it.
    peak_unstarved_actors: Dict[K, float] = field(default_factory=dict)
    # Share of each op's slot time lost to bad pipelining: a task was submitted
    # to the slot, but the actor sat idle, mostly while the task's input was
    # fetched. An op is missing until it can be measured.
    waiting_for_input_shares: Dict[K, float] = field(default_factory=dict)
    # Share of time each op had no input ready to dispatch, over the same window
    # as ``waiting_for_input_shares``. An op that waits for input while more is
    # ready is held back by fetching it, not by the op that feeds it.
    no_input_ready_shares: Dict[K, float] = field(default_factory=dict)


# --- pure analysis ---------------------------------------------------------


def classify_edge_direction(
    *,
    producer_obp_consumer_full: float,
    producer_obp_consumer_idle: float,
    consumer_starved: float,
    margin: float,
) -> Arrow:
    """Which side of ``producer -> consumer`` limits the flow across it.

    Downstream when the producer is blocked by a consumer with no idle slot
    more than the consumer is starved; upstream when the consumer is starved,
    or the producer is held back by its own budget while the consumer has
    room, more than the producer is blocked.
    """
    # NOTE: `producer_obp_consumer_idle`` already includes the value of `consumer_starved in
    # the evaluation of the arrow. The additional `producer_obp_consumer_idle` actually
    # serves to be a tiebreak mechanism during large self-limited shares. (when the producer is blocked
    # and the consumer is starved), because otherwise the |diff| <= margin, and no bottleneck
    # would be determined.
    diff = producer_obp_consumer_full - (consumer_starved + producer_obp_consumer_idle)
    if diff > margin:
        return Arrow.DOWNSTREAM
    if diff < -margin:
        return Arrow.UPSTREAM
    return Arrow.TIE


def blocked_by_consumer_share(
    *,
    op: K,
    shares: OpShares[K],
    next_ops: Adjacency[K],
    edge_shares: Optional[EdgeSharesByEdge[K]],
) -> float:
    """Share of ``op``'s slot time a consumer held it back."""
    return max(
        breakdown.producer_obp_consumer_full
        for breakdown in _breakdown_per_consumer(
            op=op, shares=shares, next_ops=next_ops, edge_shares=edge_shares
        )
    )


def blocked_by_full_consumer_share(
    *, op: K, snapshot: Snapshot[K], next_ops: Adjacency[K]
) -> float:
    """Return the share of ``op``'s slot time a consumer held it back while
    that consumer could not queue another task either."""
    return max(
        breakdown.producer_obp_consumer_queue_full
        for breakdown in _breakdown_per_consumer(
            op=op,
            shares=snapshot.shares,
            next_ops=next_ops,
            edge_shares=snapshot.edge_shares,
        )
    )


def analyze(
    *,
    shares: OpShares[K],
    prev_ops: Adjacency[K],
    next_ops: Adjacency[K],
    arrow_margin: float,
    min_severity: float = 0.0,
    edge_shares: Optional[EdgeSharesByEdge[K]] = None,
) -> Snapshot[K]:
    edges = _build_edges(
        shares=shares, next_ops=next_ops, margin=arrow_margin, edge_shares=edge_shares
    )
    # Severity <= 0: no neighbour waits on the op more than it idles itself,
    # so upscaling it would not speed anything up. Below ``min_severity``, too
    # little waits on it to tell from noise.
    bottlenecks = _find_bottlenecks(
        shares=shares,
        edges=edges,
        # Held back by a consumer all the time, up to noise: waiting downstream.
        max_blocked_share=1 - arrow_margin,
        next_ops=next_ops,
        edge_shares=edge_shares,
    )
    scored = (
        (
            op,
            _severity(
                op=op,
                shares=shares,
                prev_ops=prev_ops,
                next_ops=next_ops,
                edge_shares=edge_shares,
            ),
        )
        for op in bottlenecks
    )
    ranked = sorted(
        ((op, sev) for op, sev in scored if sev > 0 and sev >= min_severity),
        key=lambda entry: entry[1],
        reverse=True,
    )
    return Snapshot(
        shares=dict(shares.items()),
        edges=edges,
        bottlenecks=tuple(ranked),
        edge_shares=dict((edge_shares or {}).items()),
    )


def why_should_not_upscale_bottleneck(
    *,
    op: K,
    snapshot: Snapshot[K],
    next_ops: Adjacency[K],
    margin: float,
) -> Optional[str]:
    """Why upscaling the named bottleneck ``op`` would not help this tick,
    or None if it would: a more severe bottleneck upstream limits its input,
    or a producer feeding it is held back by its own output budget while
    ``op`` has idle slots. Either way new actors would wait for input."""
    named = dict(snapshot.bottlenecks)
    for other, sev in named.items():
        if (
            other is not op
            and sev > named[op]
            and _path_between(src=other, dst=op, next_ops=next_ops) is not None
        ):
            return "a more severe bottleneck is upstream"
    for edge in snapshot.edges:
        self_limited = edge.shares.producer_obp_consumer_idle
        # The check filters out noise. If the operator upstream of the
        # bottlenecked operator has a self-limited share of more than margin,
        # then we avoid upscaling the bottleneck. This is because self-limited
        # incorporates idle time, meaning that the bottleneck has IDLE slots,
        # so upscaling the bottleneck wouldn't do any good.
        if edge.consumer is op and self_limited >= margin:
            return f"input self-limited ({self_limited:.2f})"
    return None


def has_upstream_bottleneck(
    *, op: K, snapshot: Snapshot[K], next_ops: Adjacency[K]
) -> bool:
    """Return whether any op upstream of ``op`` is a named bottleneck."""
    return any(
        _path_between(src=other, dst=op, next_ops=next_ops) is not None
        for other, _ in snapshot.bottlenecks
        if other is not op
    )


# --- pure analysis: helpers ------------------------------------------------


def _breakdown_per_consumer(
    *,
    op: K,
    shares: OpShares[K],
    next_ops: Adjacency[K],
    edge_shares: Optional[EdgeSharesByEdge[K]],
) -> List[EdgeOBPShareBreakdown]:
    """Return the breakdown of each edge from ``op`` to a consumer. Without
    consumers, return one that counts all of ``op``'s output backpressure as
    blocked."""
    consumers = next_ops[op]
    if not consumers:
        return [_all_blocked_breakdown(obp=shares[op].obp)]
    return [
        _get_edge_share_breakdown_or_default(
            producer=op, consumer=c, shares=shares, edge_shares=edge_shares
        )
        for c in consumers
    ]


def _all_blocked_breakdown(*, obp: float) -> EdgeOBPShareBreakdown:
    """Return a breakdown that counts all of ``obp`` as blocked by a full
    consumer."""
    return EdgeOBPShareBreakdown(
        producer_obp_consumer_full=obp,
        producer_obp_consumer_idle=0.0,
        producer_obp_consumer_queue_full=obp,
    )


def _get_edge_share_breakdown_or_default(
    *,
    producer: K,
    consumer: K,
    shares: OpShares[K],
    edge_shares: Optional[EdgeSharesByEdge[K]],
) -> EdgeOBPShareBreakdown:
    """The edge's joint shares, or, without them, all of the producer's
    output backpressure counted as blocked by the consumer."""
    joint = (edge_shares or {}).get((producer, consumer))
    if joint is not None:
        return joint
    # The observer creates, fills and drops each edge window together with its
    # two ops' windows, so an edge lacks an entry only when:
    # 1. The producer had no actors all window (considered "unstaffed"):
    #    it still records op shares (queued input counts as unstaffed slot time)
    #    but has an empty edge share. Therefore, its ``obp`` is 0.
    # 2. The consumer has completed: its edge windows are dropped with it.
    return _all_blocked_breakdown(obp=shares[producer].obp)


def _build_edges(
    *,
    shares: OpShares[K],
    next_ops: Adjacency[K],
    margin: float,
    edge_shares: Optional[EdgeSharesByEdge[K]] = None,
) -> Tuple[Edge[K], ...]:
    """Every edge whose two ends both have shares, with its arrow."""
    edges: List[Edge[K]] = []
    for producer, consumers in next_ops.items():
        if producer not in shares:
            continue
        for consumer in consumers:
            if consumer not in shares:
                continue
            joint = _get_edge_share_breakdown_or_default(
                producer=producer,
                consumer=consumer,
                shares=shares,
                edge_shares=edge_shares,
            )
            edges.append(
                Edge(
                    producer=producer,
                    consumer=consumer,
                    shares=joint,
                    arrow=classify_edge_direction(
                        producer_obp_consumer_full=joint.producer_obp_consumer_full,
                        producer_obp_consumer_idle=joint.producer_obp_consumer_idle,
                        consumer_starved=shares[consumer].starved,
                        margin=margin,
                    ),
                )
            )
    return tuple(edges)


def _find_bottlenecks(
    *,
    shares: OpShares[K],
    edges: Sequence[Edge[K]],
    max_blocked_share: float,
    next_ops: Adjacency[K],
    edge_shares: Optional[EdgeSharesByEdge[K]] = None,
) -> List[K]:
    """The ops that limit the pipeline, found in two steps.

    1. Keep each op that no edge arrow points away from. Each edge's arrow
       points at the op that limits the edge. An arrow points away from an op
       when the op's neighbour limits the op, so that op is not a bottleneck.
       A tie points at neither op.
    2. Drop each op whose consumers block its output more than
       ``max_blocked_share`` of the time. Some blocked ops pass step 1
       because no edge reaches the blocking consumer:

       - The last actor-pool op on a path has no consumer in ``next_ops``.
         Ops without an actor pool, or the reader of the dataset's output,
         block that op. All of the op's output backpressure counts.
       - A completed consumer has no shares, so its edge has no arrow.

       Output backpressure from the op's own output budget does not count.
    """
    has_outgoing = set()
    for edge in edges:
        if edge.arrow is Arrow.DOWNSTREAM:
            has_outgoing.add(edge.producer)
        elif edge.arrow is Arrow.UPSTREAM:
            has_outgoing.add(edge.consumer)
    return [
        op
        for op in shares
        # 1) Find all sinks in the bottleneck dag
        if op not in has_outgoing
        # 2) Filter out those which are blocked more than `max_blocked_share`
        and blocked_by_consumer_share(
            op=op,
            shares=shares,
            next_ops=next_ops,
            edge_shares=edge_shares,
        )
        <= max_blocked_share
    ]


def _severity(
    *,
    op: K,
    shares: OpShares[K],
    prev_ops: Adjacency[K],
    next_ops: Adjacency[K],
    edge_shares: Optional[EdgeSharesByEdge[K]] = None,
) -> float:
    """How much neighbours wait on ``op``, net of the time something else
    held it back: blocked(producers -> op) + starved(consumers) -
    (blocked(op) + starved(op))."""
    waiting_on = sum(
        _get_edge_share_breakdown_or_default(
            producer=p, consumer=op, shares=shares, edge_shares=edge_shares
        ).producer_obp_consumer_full
        for p in prev_ops[op]
        if p in shares
    )
    waiting_on += sum(shares[c].starved for c in next_ops[op] if c in shares)
    own = (
        blocked_by_consumer_share(
            op=op, shares=shares, next_ops=next_ops, edge_shares=edge_shares
        )
        + shares[op].starved
    )
    return waiting_on - own


def _path_between(*, src: K, dst: K, next_ops: Adjacency[K]) -> Optional[List[K]]:
    """Ops strictly between ``src`` and a downstream ``dst``, or None if
    ``dst`` is not downstream of ``src``."""
    stack: List[Tuple[K, List[K]]] = [(src, [])]
    seen = set()
    while stack:
        op, between = stack.pop()
        for nxt in next_ops[op]:
            if nxt == dst:
                return between
            if nxt not in seen:
                seen.add(nxt)
                stack.append((nxt, between + [nxt]))
    return None


# --- sampling --------------------------------------------------------------


class _WorkTotals(NamedTuple):
    """One op's running totals at time ``t``, for ``Snapshot.waiting_for_input_shares``
    and ``Snapshot.no_input_ready_shares``."""

    t: float
    # Slot-seconds of capacity.
    slot_s: float
    # Slot-seconds holding a task on an actor not output-backpressured.
    occupied_slot_s: float
    # Seconds tasks spent computing the blocks below.
    compute_s: float
    # Output blocks tasks have finished.
    num_blocks_finished: int
    # Seconds the op had no input ready to dispatch.
    no_input_ready_s: float


def waiting_for_input_share(
    *,
    start: _WorkTotals,
    end: _WorkTotals,
    max_block_fraction_of_window: float = 0.25,
) -> Optional[float]:
    """Return the share of slot time an op's slots had a task but were not
    computing, mostly because the task's input was still being fetched.

    One slot over a window::

        task submitted                   task done
        |                                |
        | fetch input  | compute         | no task |
        |<-- waiting ->|<-- compute_s -->|         |
        |<------- occupied_slot_s ------>|         |
        |<---------------- slot_s ---------------->|

        waiting = occupied_slot_s - compute_s
        share   = waiting / slot_s

    A task still in the op's queue occupies no slot.

    Args:
        start: The op's totals at the start of the window.
        end: The op's totals at the end of the window.
        max_block_fraction_of_window: The longest an average block may take to
            compute, as a fraction of the window.

    Returns:
        The share, at least 0. None if the op had no slot time, finished no
        block, or its blocks take longer than ``max_block_fraction_of_window``.
    """
    window_s = end.t - start.t
    slot_s = end.slot_s - start.slot_s
    occupied_slot_s = end.occupied_slot_s - start.occupied_slot_s
    compute_s = end.compute_s - start.compute_s
    num_blocks_finished = end.num_blocks_finished - start.num_blocks_finished
    if slot_s <= 0 or num_blocks_finished <= 0:
        return None
    # Long blocks make the share unreliable: compute time only counts once a
    # block is done, so an unfinished block reads as waiting. They also lose
    # little to a gap between tasks, so skip them.
    avg_compute_s_per_block = compute_s / num_blocks_finished
    if avg_compute_s_per_block > max_block_fraction_of_window * window_s:
        return None
    waiting_s = max(0.0, occupied_slot_s - compute_s)
    return waiting_s / slot_s


class _OpSample(NamedTuple):
    """One op's slot time over one interval of ``dt`` seconds. See
    ``bottleneck_observer.md`` for how each field relates to ``SlotUsage``.
    """

    dt: float
    slot_s: float
    non_obp_busy_s: float
    obp_s: float
    starved_s: float
    unstaffed_s: float


class _EdgeSample(NamedTuple):
    """One edge's producer slot time over one interval of ``dt`` seconds. See
    ``EdgeShareWindow.record`` for the fields."""

    dt: float
    slot_s: float
    blocked_s: float
    self_limited_s: float
    queue_full_s: float


class OpShareWindow:
    """Slot-time totals over the last ``window_s`` seconds.

    Each sample covers the interval since the previous one, in slot-seconds,
    so shares are slot-time fractions rather than per-sample averages.
    """

    def __init__(self, window_s: float):
        assert window_s > 0
        self.window_s = window_s
        self._samples: Deque[_OpSample] = deque()
        self._span_s = 0.0

    def record(
        self,
        *,
        dt: float,
        slot_s: float,
        non_obp_busy_s: float,
        obp_s: float,
        starved_s: float,
        unstaffed: bool = False,
    ) -> None:
        """Record one interval.

        non_obp_busy_s + obp_s + starved_s <= slot_s. The rest was idle with
        a bundle ready to dispatch (a dispatch gap): the op's idle time in an
        interval is either all starved or all dispatch gap, by whether a
        bundle was ready at the sample.

        Args:
            dt: The interval's length, in seconds.
            slot_s: Slot-seconds of capacity over the interval.
            non_obp_busy_s: Slot-seconds holding a task on an actor not
                output-backpressured.
            obp_s: Slot-seconds on output-backpressured actors.
            starved_s: Slot-seconds idle with no bundle ready to dispatch.
            unstaffed: Whether the op had no serving actor but had queued
                input at the sample. Without actors its slot time is 0, which
                would drop it from the snapshot and leave its producer,
                output-backpressured on it, named instead. So an interval
                with no slot time at all counts as one fully busy slot
                (``dt`` is added to both ``slot_s`` and ``non_obp_busy_s``);
                one in which any actor served (``slot_s > 0``) gets no credit.
        """
        if dt <= 0:
            return
        unstaffed_s = dt if unstaffed and slot_s <= 0 else 0.0
        self._samples.append(
            _OpSample(
                dt=dt,
                slot_s=slot_s + unstaffed_s,
                non_obp_busy_s=non_obp_busy_s + unstaffed_s,
                obp_s=obp_s,
                starved_s=starved_s,
                unstaffed_s=unstaffed_s,
            )
        )

        # Here we move the sliding window.
        self._span_s += dt
        while self._samples and self._span_s - self._samples[0].dt >= self.window_s:
            self._span_s -= self._samples.popleft().dt

    def shares(self) -> Optional[OpShareBreakdown]:
        """None until a full window has been seen, or if the op had neither a
        serving actor nor queued input in it."""
        if self._span_s < self.window_s:
            return None
        slot_s = sum(sample.slot_s for sample in self._samples)
        if slot_s <= 0:
            return None
        return OpShareBreakdown(
            busy=sum(sample.non_obp_busy_s for sample in self._samples) / slot_s,
            obp=sum(sample.obp_s for sample in self._samples) / slot_s,
            starved=sum(sample.starved_s for sample in self._samples) / slot_s,
            unstaffed=sum(sample.unstaffed_s for sample in self._samples) / slot_s,
        )

    def unstarved_slots(self) -> Optional[float]:
        """Return the average number of slots not starved over the window, or
        None until a full window has been seen."""
        if self._span_s < self.window_s:
            return None
        return (
            sum(sample.slot_s - sample.starved_s for sample in self._samples)
            / self._span_s
        )


class EdgeShareWindow:
    """One edge's producer slot time over the last ``window_s`` seconds,
    with the parts output-backpressured while the consumer was saturated
    (``producer_obp_consumer_full``) or had an idle slot (``producer_obp_consumer_idle``),
    and the saturated part while its queue was full too
    (``producer_obp_consumer_queue_full``)."""

    def __init__(self, window_s: float):
        assert window_s > 0
        self.window_s = window_s
        self._samples: Deque[_EdgeSample] = deque()
        self._span_s = 0.0

    def record(
        self,
        *,
        dt: float,
        slot_s: float,
        blocked_s: float,
        self_limited_s: float,
        queue_full_s: float,
    ) -> None:
        """Record one interval.

        blocked_s + self_limited_s <= slot_s. Together they are the
        producer's output-backpressured slot-seconds; the rest of ``slot_s``
        it spent busy, starved or in a dispatch gap. The output-backpressured
        time in an interval is either all blocked or all self-limited, by
        whether the consumer was saturated at the sample.

        Args:
            dt: The interval's length, in seconds.
            slot_s: The producer's slot-seconds of capacity over the interval.
            blocked_s: Output-backpressured slot-seconds while the consumer
                was saturated (no idle slot, or input queued with no actor).
            self_limited_s: Output-backpressured slot-seconds while the
                consumer had an idle slot, so the producer's own output budget
                held it back.
            queue_full_s: The part of ``blocked_s`` while the consumer could
                not queue another task either.
        """
        if dt <= 0:
            return
        self._samples.append(
            _EdgeSample(
                dt=dt,
                slot_s=slot_s,
                blocked_s=blocked_s,
                self_limited_s=self_limited_s,
                queue_full_s=queue_full_s,
            )
        )
        self._span_s += dt
        while self._samples and self._span_s - self._samples[0].dt >= self.window_s:
            self._span_s -= self._samples.popleft().dt

    def shares(self) -> Optional[EdgeOBPShareBreakdown]:
        """None until a full window has been seen, or if the producer had no
        slot time in it."""
        if self._span_s < self.window_s:
            return None
        slot_s = sum(sample.slot_s for sample in self._samples)
        if slot_s <= 0:
            return None
        return EdgeOBPShareBreakdown(
            producer_obp_consumer_full=sum(sample.blocked_s for sample in self._samples)
            / slot_s,
            producer_obp_consumer_idle=sum(
                sample.self_limited_s for sample in self._samples
            )
            / slot_s,
            producer_obp_consumer_queue_full=sum(
                sample.queue_full_s for sample in self._samples
            )
            / slot_s,
        )


class BottleneckObserver:
    """Samples every actor-pool op each scheduling-loop step and reports the
    bottleneck snapshot once per sizer tick. Read-only: it never scales a pool."""

    def __init__(
        self,
        profiles: "OpProfiles",
        *,
        clock: Callable[[], float] = time.monotonic,
        window_s: float = SIZER_BOTTLENECK_WINDOW_S,
        min_severity: float = SIZER_BOTTLENECK_MIN_SEVERITY,
    ):
        self.window_s = window_s
        # Seconds to look back for signals that ``window_s`` is too short for:
        # - ``Snapshot.waiting_for_input_shares``: compute time is only known
        #   once a block is done, so a window close to the time one block takes
        #   reads mostly noise.
        # - ``Snapshot.peak_unstarved_actors``: a lull can outlast ``window_s``.
        self._long_window_s = 6 * window_s
        self._profiles = profiles
        self._clock = clock
        self._min_severity = min_severity
        self._windows: Dict["EAPMO", OpShareWindow] = {}
        self._edge_windows: Dict[EdgeKey["EAPMO"], EdgeShareWindow] = {}
        # Each op's (tick time, actors not starved) over the last
        # ``_long_window_s``.
        self._unstarved_actors: Dict["EAPMO", Deque[Tuple[float, float]]] = {}
        # Each op's cumulative ``_WorkTotals.occupied_slot_s``.
        self._occupied_slot_s: Dict["EAPMO", float] = {}
        # Each op's cumulative ``_WorkTotals.no_input_ready_s``.
        self._no_input_ready_s: Dict["EAPMO", float] = {}
        # Each op's totals at each tick, back to the newest one at least
        # ``_long_window_s`` old.
        self._work_totals: Dict["EAPMO", Deque[_WorkTotals]] = {}
        # Last read of each op's cumulative (busy-slot, slot) seconds.
        self._last_integrals: Dict["EAPMO", Tuple[float, float]] = {}
        self._last_t: Optional[float] = None
        self._names = _display_names(profiles.actor_pool_ops)

    def reset_windows(self) -> None:
        """Drop every window's samples, so each op needs a new full window
        before the snapshot reports it. The cumulative slot readings stay, so
        the next sample still measures from the last one (Basically used in
        warmup)."""
        self._windows.clear()
        self._edge_windows.clear()
        self._unstarved_actors.clear()
        self._work_totals.clear()

    def observe(self, topology: "Topology") -> None:
        now = self._clock()
        dt = 0.0 if self._last_t is None else now - self._last_t
        self._last_t = now
        # 1. Compute the metrics needed. This includes task slot
        # breakdown and dispatchable queued inputs.
        usages: Dict["EAPMO", "SlotUsage"] = {}
        queued: Dict["EAPMO", int] = {}
        dispatchable: Dict["EAPMO", bool] = {}
        for op in self._profiles.actor_pool_ops:
            if op.has_completed():
                for per_op in (
                    self._windows,
                    self._last_integrals,
                    self._unstarved_actors,
                    self._occupied_slot_s,
                    self._no_input_ready_s,
                    self._work_totals,
                ):
                    per_op.pop(op, None)
                for edge in [e for e in self._edge_windows if op in e]:
                    del self._edge_windows[edge]
                continue
            usages[op] = op.slot_usage()
            queued[op] = topology[op].total_enqueued_input_blocks()
            dispatchable[op] = op.has_queued_bundle()

        # 2. Compute the slot-seconds for each op since last observation.
        slot_s = {
            op: self._record_op(op, usage, queued[op], dispatchable[op], dt)
            for op, usage in usages.items()
        }
        # 3. Joint per-edge shares: at this moment, is the consumer saturated
        # (no idle slot, or input queued with no actor)? The producer's
        # output-backpressured slots count as blocked by it if so, otherwise
        # the producer is held back by its own budget. Separately, record
        # whether the consumer's queue was full too. ``bottleneck_observer.md``
        # says which decision uses which.
        saturated = {
            op: usage.idle_slots <= 0 if usage.slots > 0 else queued[op] > 0
            for op, usage in usages.items()
        }
        queue_full = {
            op: saturated[op] and usage.free_queue_positions <= 0
            for op, usage in usages.items()
        }
        for producer, usage in usages.items():
            obp_s = min(usage.obp_slots * dt, slot_s[producer])
            for consumer in self._profiles.next_ops[producer]:
                if consumer not in usages:
                    continue
                window = self._edge_windows.get((producer, consumer))
                if window is None:
                    window = self._edge_windows[(producer, consumer)] = EdgeShareWindow(
                        self.window_s
                    )
                blocked_s = obp_s if saturated[consumer] else 0.0
                window.record(
                    dt=dt,
                    slot_s=slot_s[producer],
                    blocked_s=blocked_s,
                    self_limited_s=obp_s - blocked_s,
                    queue_full_s=obp_s if queue_full[consumer] else 0.0,
                )

    def _record_op(
        self,
        op: "EAPMO",
        usage: "SlotUsage",
        queued: int,
        dispatchable: bool,
        dt: float,
    ) -> float:
        """Record one op's interval; returns its slot-seconds of capacity."""

        # 1. Compute the delta between the last slot-seconds.
        prev = self._last_integrals.get(op)
        self._last_integrals[op] = (usage.busy_slot_seconds, usage.slot_seconds)
        if prev is None:
            busy_integral = slot_s = 0.0
        else:
            busy_integral = max(0.0, usage.busy_slot_seconds - prev[0])
            slot_s = max(0.0, usage.slot_seconds - prev[1])

        # 2. This represents the obp slot-seconds
        obp_s = min(usage.obp_slots * dt, slot_s)

        # 3. This represents non-obp busy slot-seconds: the busy integral
        # less the output-backpressured actors' held slots.
        non_obp_busy_s = min(
            max(0.0, busy_integral - usage.obp_busy_slots * dt),
            max(0.0, slot_s - obp_s),
        )

        # 4. Compute the starved-seconds. Note that if the operator has a
        # dispatchable bundle, it's not starved, it just means that the
        # operator doesn't have free task slots.
        starved_s = 0.0 if dispatchable else max(0.0, slot_s - obp_s - non_obp_busy_s)
        window = self._windows.get(op)
        if window is None:
            self._windows[op] = OpShareWindow(self.window_s)
            window = self._windows[op]
        window.record(
            dt=dt,
            slot_s=slot_s,
            non_obp_busy_s=non_obp_busy_s,
            obp_s=obp_s,
            starved_s=starved_s,
            unstaffed=usage.serving_actors == 0 and queued > 0,
        )
        self._occupied_slot_s[op] = self._occupied_slot_s.get(op, 0.0) + non_obp_busy_s
        self._no_input_ready_s[op] = self._no_input_ready_s.get(op, 0.0) + (
            0.0 if dispatchable else dt
        )
        return slot_s

    def _record_work_totals(self) -> None:
        """Record each op's running totals, for ``_waiting_for_input_shares`` and
        ``_no_input_ready_shares``."""
        now = self._clock()
        for op, (_, slot_s) in self._last_integrals.items():
            history = self._work_totals.setdefault(op, deque())
            history.append(
                _WorkTotals(
                    t=now,
                    slot_s=slot_s,
                    occupied_slot_s=self._occupied_slot_s[op],
                    compute_s=op.metrics.block_generation_time,
                    num_blocks_finished=op.metrics.num_task_outputs_generated,
                    no_input_ready_s=self._no_input_ready_s[op],
                )
            )
            while len(history) > 1 and history[1].t <= now - self._long_window_s:
                history.popleft()

    def _record_unstarved_actors(self) -> None:
        """Record how many actors' worth of slot time each op spent not
        starved over its window, and drop the records older than
        ``_long_window_s``."""
        now = self._clock()
        for op, window in self._windows.items():
            unstarved_slots = window.unstarved_slots()
            if unstarved_slots is None:
                continue
            history = self._unstarved_actors.setdefault(op, deque())
            history.append((now, unstarved_slots / op.actor_pool.slots_per_actor()))
            while history[0][0] < now - self._long_window_s:
                history.popleft()

    def snapshot(self) -> Snapshot["EAPMO"]:
        shares: OpShares["EAPMO"] = {}
        for op, window in self._windows.items():
            op_shares = window.shares()
            if op_shares is not None:
                shares[op] = op_shares
        edge_shares: EdgeSharesByEdge["EAPMO"] = {}
        for edge, window in self._edge_windows.items():
            joint = window.shares()
            if joint is not None:
                edge_shares[edge] = joint
        snapshot = analyze(
            shares=shares,
            prev_ops=self._profiles.prev_ops,
            next_ops=self._profiles.next_ops,
            # The flag the policy reads too, so both agree on what is noise.
            arrow_margin=SIZER_BOTTLENECK_ARROW_MARGIN,
            min_severity=self._min_severity,
            edge_shares=edge_shares,
        )
        return replace(
            snapshot,
            peak_unstarved_actors={
                op: _average_of_highest([actors for _, actors in history])
                for op, history in self._unstarved_actors.items()
            },
            waiting_for_input_shares=self._waiting_for_input_shares(),
            no_input_ready_shares=self._no_input_ready_shares(),
        )

    def _waiting_for_input_shares(self) -> Dict["EAPMO", float]:
        """Return each op's ``waiting_for_input_share`` over the last window. An op
        without a full window, or that cannot be measured, is missing."""
        waits: Dict["EAPMO", float] = {}
        for op, history in self._work_totals.items():
            if history[-1].t - history[0].t < self._long_window_s:
                continue
            # None means the share is unreliable, so leave the op out.
            wait = waiting_for_input_share(start=history[0], end=history[-1])
            if wait is not None:
                waits[op] = wait
        return waits

    def _no_input_ready_shares(self) -> Dict["EAPMO", float]:
        """Return the share of the last window each op had no input ready to
        dispatch. An op without a full window is missing."""
        shares: Dict["EAPMO", float] = {}
        for op, history in self._work_totals.items():
            start, end = history[0], history[-1]
            if end.t - start.t < self._long_window_s:
                continue
            share = (end.no_input_ready_s - start.no_input_ready_s) / (end.t - start.t)
            # The two durations come from separate clock reads.
            shares[op] = min(1.0, share)
        return shares

    def tick(self) -> Snapshot["EAPMO"]:
        """This tick's snapshot, logged once. Call once per sizer tick."""
        self._record_unstarved_actors()
        self._record_work_totals()
        snapshot = self.snapshot()
        logger.debug(
            "BottleneckObserver: %s",
            format_snapshot(
                snapshot=snapshot,
                names=self._names,
                sizes={
                    op: op.actor_pool.num_serving_actors() for op in snapshot.shares
                },
            ),
        )
        return snapshot


def _average_of_highest(readings: Sequence[float], *, fraction: float = 0.1) -> float:
    """Return the average of the highest ``fraction`` of ``readings``, and of at
    least one reading.

    Args:
        readings: At least one value, in any order.
        fraction: The part of ``readings`` to average, so that a single high
            reading does not set the result alone.

    Returns:
        The average. With few readings, this is the highest one.
    """
    num_highest = max(1, round(len(readings) * fraction))
    return sum(heapq.nlargest(num_highest, readings)) / num_highest


def _display_names(
    ops: Sequence["EAPMO"],
) -> Dict[Hashable, str]:
    """Op name, or name plus id when two ops share a name (e.g. two Projects)."""
    counts: Dict[str, int] = {}
    for op in ops:
        counts[op.name] = counts.get(op.name, 0) + 1
    return {
        op: op.name if counts[op.name] == 1 else f"{op.name}[{op.id}]" for op in ops
    }


def format_snapshot(
    *, snapshot: Snapshot[Any], names: Dict[Any, str], sizes: Dict[Any, int]
) -> str:
    """One log line for ``snapshot``. ``sizes``: each op's serving actors now,
    printed as ``n=``; the shares are window averages, the size is current."""

    def name(op: Any) -> str:
        return names.get(op, str(op))

    if not snapshot.shares:
        return "warming up (no op has a full window yet)"
    bottlenecks = ", ".join(
        f"{name(op)}(sev={sev:.2f}, n={sizes.get(op, 0)})"
        for op, sev in snapshot.bottlenecks
    )
    edges = ", ".join(
        f"{name(e.producer)}->{name(e.consumer)} "
        f"blocked={e.shares.producer_obp_consumer_full:.2f}"
        f"/qfull={e.shares.producer_obp_consumer_queue_full:.2f}"
        f"/self={e.shares.producer_obp_consumer_idle:.2f}"
        f"/starved={snapshot.shares[e.consumer].starved:.2f} [{e.arrow.value}]"
        for e in snapshot.edges
    )
    ops = ", ".join(
        f"{name(op)} busy={s.busy:.2f} obp={s.obp:.2f} starved={s.starved:.2f} "
        f"n={sizes.get(op, 0)}"
        + (f" unstaffed={s.unstaffed:.2f}" if s.unstaffed > 0 else "")
        + (
            f" waiting_for_input={snapshot.waiting_for_input_shares[op]:.2f}"
            if op in snapshot.waiting_for_input_shares
            else ""
        )
        + (
            f" no_input_ready={snapshot.no_input_ready_shares[op]:.2f}"
            if op in snapshot.no_input_ready_shares
            else ""
        )
        for op, s in snapshot.shares.items()
    )
    return f"bottlenecks=[{bottlenecks}] | edges=[{edges}] | ops=[{ops}]"
