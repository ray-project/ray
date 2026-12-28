"""Build the per-node snapshot of one operator that placement decides from,
and place the ledger's requests against one tick's snapshot
(``SnapshotPlacement``)."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import replace
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    DefaultDict,
    Dict,
    Iterable,
    List,
    Mapping,
    Sequence,
    Tuple,
)

from ray.data._internal.execution.interfaces import NodeIdStr
from ray.data._internal.execution.interfaces.common import ActorId, ActorStatus
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
    ExperimentalActorPoolMapOperator,
    next_actor_pool_ops,
    prev_actor_pool_ops,
)
from ray.data._internal.experimental.execution.sizer.actor_placement_strategy import (
    ActorPlacementStrategy,
    OpPlacementView,
)
from ray.data._internal.experimental.execution.sizer.common import (
    CountByNode,
    DownscalePick,
    DrainCost,
    ExecutionResourcesByNode,
    ShortUpscale,
)
from ray.data._internal.experimental.execution.sizer.models import ClusterStateSnapshot
from ray.data.context import DEFAULT_TARGET_MAX_BLOCK_SIZE

if TYPE_CHECKING:
    from collections import Counter

    from ray.data._internal.experimental.execution.operators.actor_pool import (
        _ExperimentalActorState,
    )


def build_op_placement_view(
    op: ExperimentalActorPoolMapOperator, *, rank_victims: bool
) -> OpPlacementView:
    """Where ``op``'s actors, queued input and neighbours are, per node.

    Args:
        op: The operator to snapshot.
        rank_victims: Also list each node's non-draining actors, cheapest to
            drain first (``victim_ids_by_node`` / ``victim_drain_cost_by_node``).
            Only downscale victim selection reads them; upscale placement
            needs counts only, so it passes False and skips the sort.

    Returns:
        The operator's placement snapshot for this tick.
    """
    pool = op.actor_pool
    victim_ids_by_node: Dict[NodeIdStr, List[ActorId]] = {}
    victim_drain_cost_by_node: Dict[NodeIdStr, List[DrainCost]] = {}
    actors_by_node: CountByNode = {}
    idle_actors_by_node: CountByNode = {}
    for node_id, states in pool.alive_actor_states_by_node().items():
        non_draining = {
            actor_id: state
            for actor_id, state in states.items()
            if state.status != ActorStatus.DRAINING
        }
        if not non_draining:
            continue
        actors_by_node[node_id] = len(non_draining)
        num_idle = sum(1 for s in non_draining.values() if s.num_tasks_in_flight == 0)
        if num_idle:
            idle_actors_by_node[node_id] = num_idle
        if rank_victims:
            ids, costs = _rank_victims(op, non_draining)
            victim_ids_by_node[node_id] = ids
            victim_drain_cost_by_node[node_id] = costs

    pending_ids_by_node = pool.pending_ids_by_target_node()
    for node_id, pending_ids in pending_ids_by_node.items():
        actors_by_node[node_id] = actors_by_node.get(node_id, 0) + len(pending_ids)

    # Neighbours' actor counts per node. Only actor-pool neighbours count: an
    # op with no actor-pool producer has nothing to collocate with upstream,
    # which is what makes it a source for placement purposes.
    upstream_ops = prev_actor_pool_ops(op)
    downstream_ops = next_actor_pool_ops(op)

    # Weight upstream vs downstream neighbours by each edge's measured share
    # of the op's byte flow (collocating near producers saves input bytes on
    # the wire; near consumers, output bytes). Neutral 0.5/0.5 (no bytes
    # observed yet) reproduces the unweighted rank.
    up_w = down_w = 0.5
    bytes_in = op.metrics.bytes_inputs_received
    bytes_out = op.metrics.bytes_task_outputs_generated
    total = bytes_in + bytes_out
    if total > 0:
        up_w = bytes_in / total
        down_w = bytes_out / total

    return OpPlacementView(
        op_id=op.id,
        is_source=not upstream_ops,
        per_actor_usage=pool.per_actor_resource_usage(),
        # Admission is by tasks in flight; an actor holds up to that many
        # ~target-size blocks, which is the bytes figure placement uses to
        # turn a node's queued input into a collocation fill.
        input_bytes_per_actor=pool.max_tasks_in_flight_per_actor()
        * (op.data_context.target_max_block_size or DEFAULT_TARGET_MAX_BLOCK_SIZE),
        actors_by_node=actors_by_node,
        input_queue_bytes_by_node=op.input_queue_bytes_by_node(),
        upstream_actors_by_node=_non_draining_count_by_node(upstream_ops),
        downstream_actors_by_node=_non_draining_count_by_node(downstream_ops),
        victim_ids_by_node=victim_ids_by_node,
        victim_drain_cost_by_node=victim_drain_cost_by_node,
        idle_actors_by_node=idle_actors_by_node,
        pending_ids_by_node=pending_ids_by_node,
        untargeted_pending_ids=pool.untargeted_pending_ids(),
        upstream_edge_weight=up_w,
        downstream_edge_weight=down_w,
    )


def _rank_victims(
    op: ExperimentalActorPoolMapOperator,
    states: Mapping[ActorId, "_ExperimentalActorState"],
) -> Tuple[List[ActorId], List[DrainCost]]:
    """One node's actors, cheapest to drain first, with their drain cost.

    Order: fewest tasks in flight, then fewest output blocks the ResourceBank
    still counts against the actor (both must reach 0 before a draining actor
    can exit), then least recently used. Returns ``(actor_ids, costs)`` with
    ``costs[i]`` the drain cost of ``actor_ids[i]``.
    """
    ranked = sorted(
        (
            state.num_tasks_in_flight,
            op.resource_bank.live_object_store(actor_id=actor_id).get_output_blocks(),
            state.latest_task_submission_ts,
            actor_id,
        )
        for actor_id, state in states.items()
    )
    return (
        [actor_id for _, _, _, actor_id in ranked],
        [
            DrainCost(tasks_in_flight=in_flight, unconsumed_outputs=unconsumed)
            for in_flight, unconsumed, _, _ in ranked
        ],
    )


def _non_draining_count_by_node(
    ops: Tuple[ExperimentalActorPoolMapOperator, ...],
) -> DefaultDict[NodeIdStr, int]:
    """Actors of ``ops`` per node, draining ones excluded."""
    counts: DefaultDict[NodeIdStr, int] = defaultdict(int)
    for neighbour in ops:
        for node_id, status_counts in neighbour.actor_counts_by_node().items():
            counts[node_id] += _non_draining_count(status_counts)
    return counts


def _non_draining_count(status_counts: "Counter[ActorStatus]") -> int:
    return sum(
        status_counts[status]
        for status in ActorStatus
        if status != ActorStatus.DRAINING
    )


def _upscale_view(
    op: ExperimentalActorPoolMapOperator, capacity: ClusterStateSnapshot
) -> OpPlacementView:
    """A placement view for an op with no request this tick, for its fit
    test: its per-actor usage and schedulable nodes."""
    view = build_op_placement_view(op, rank_victims=False)
    return replace(
        view,
        match_nodes=capacity.schedulable_nodes_by_op.get(op),
        contention_by_node=capacity.contention_by_node,
    )


def upscale_placement_view(
    op: ExperimentalActorPoolMapOperator,
    capacity: ClusterStateSnapshot,
    *,
    num_to_reclaim: int,
) -> OpPlacementView:
    """The placement view for an upscale of ``op`` that reclaims
    ``num_to_reclaim`` draining actors.

    The view leaves out draining actors, so the reclaimed ones are counted
    back in on their nodes. They serve the locality demand there, and the new
    actors shouldn't serve it again.
    """
    view = _upscale_view(op, capacity)
    if num_to_reclaim == 0:
        return view
    actors_by_node = dict(view.actors_by_node)
    for node_id in op.actor_pool.reclaimable_node_ids(limit=num_to_reclaim):
        actors_by_node[node_id] = actors_by_node.get(node_id, 0) + 1
    return replace(view, actors_by_node=actors_by_node)


def pick_downscale(
    op: ExperimentalActorPoolMapOperator,
    view: OpPlacementView,
    *,
    count: int,
    favored_nodes: AbstractSet[NodeIdStr],
    placement: ActorPlacementStrategy,
) -> DownscalePick:
    """Pick ``count`` of ``op``'s actors to remove: untargeted pendings
    first, then nodes. A completed op removes all of them, whatever
    ``count`` is.

    Args:
        op: The op to downscale.
        view: ``op``'s placement view, with victims ranked.
        count: How many of its actors to remove.
        favored_nodes: Nodes to remove actors from first.
        placement: Picks the nodes.

    Returns:
        The actors to remove.
    """
    if op.will_launch_no_more_tasks():
        # Completed op (launches no more tasks): the whole pool goes, running
        # and pending alike -- no placement trade-off. Busy actors drain, so
        # their in-flight tasks still finish.
        nodes = [
            node_id for node_id, ids in view.victim_ids_by_node.items() for _ in ids
        ] + [node_id for node_id, ids in view.pending_ids_by_node.items() for _ in ids]
        return DownscalePick(nodes, list(view.untargeted_pending_ids))
    # Untargeted pendings go first: they hold no node's capacity, so
    # cancelling them costs nothing, and no downscale by node reaches them.
    pending_ids = list(view.untargeted_pending_ids[:count])
    remaining = count - len(pending_ids)
    nodes = (
        placement.pick_downscale_nodes(
            view, count=remaining, favored_nodes=favored_nodes
        )
        if remaining > 0
        else []
    )
    return DownscalePick(nodes, pending_ids)


class SnapshotPlacement:
    """The ledger's placement (``LedgerPlacement``): ``strategy`` over one
    tick's ``snapshot``, building each op's placement view from it."""

    def __init__(
        self, strategy: ActorPlacementStrategy, snapshot: ClusterStateSnapshot
    ):
        self._strategy = strategy
        self._snapshot = snapshot

    def place_upscale(
        self,
        op: ExperimentalActorPoolMapOperator,
        *,
        free: ExecutionResourcesByNode,
        num_new: int,
        num_to_reclaim: int,
    ) -> List[NodeIdStr]:
        view = upscale_placement_view(op, self._snapshot, num_to_reclaim=num_to_reclaim)
        return self._strategy.place_upscale(view, free=free, count=num_new)

    def rank_nodes(
        self, op: ExperimentalActorPoolMapOperator, nodes: Iterable[NodeIdStr]
    ) -> List[NodeIdStr]:
        view = _upscale_view(op, self._snapshot)
        return sorted(
            nodes, key=lambda node_id: self._strategy.rank_node(view, node_id)
        )

    def place_downscale(
        self,
        op: ExperimentalActorPoolMapOperator,
        *,
        count: int,
        short_ops: Sequence[ShortUpscale],
    ) -> DownscalePick:
        view = replace(
            build_op_placement_view(op, rank_victims=True),
            match_nodes=self._snapshot.schedulable_nodes_by_op.get(op),
            contention_by_node=self._snapshot.contention_by_node,
        )
        # Each short op names its best nodes among those where removing
        # ``op``'s actors fits one of its actors. Nodes where ``op`` has
        # pendings or idle actors free room at once, so their queue reading
        # still holds by then; the strategy ranks the rest without it.
        favored = (
            self._strategy.compute_favored_nodes(
                capacity_short_views=[
                    (
                        replace(
                            _upscale_view(short.op, self._snapshot),
                            match_nodes=short.nodes_to_free,
                        ),
                        short.num_short,
                    )
                    for short in short_ops
                ],
                all_nodes=set(self._snapshot.reserved_by_node),
                fast_free_nodes=set(view.pending_ids_by_node)
                | set(view.idle_actors_by_node),
            )
            if short_ops
            else frozenset()
        )
        return pick_downscale(
            op, view, count=count, favored_nodes=favored, placement=self._strategy
        )
