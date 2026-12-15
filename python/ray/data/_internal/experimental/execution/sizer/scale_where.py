"""Phase 3: evict actors off nodes being reclaimed, plus the placement the
ledger decides every other request with (``SnapshotPlacement``).

Nothing here keeps state between ticks: placement is re-derived from current
state every time, so a failed placement or a slow drain simply retries when
the how-many pass asks for the delta again.
"""

from __future__ import annotations

from dataclasses import replace
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Dict,
    Iterable,
    List,
    Sequence,
    Set,
    Tuple,
)

from ray.data._internal.execution.interfaces import ExecutionResources
from ray.data._internal.execution.interfaces.common import NodeIdStr
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
    ExperimentalActorPoolMapOperator,
)
from ray.data._internal.experimental.execution.operators.actor_pool_models import (
    DrainReason,
    PlacedScalingRequest,
    ScaleDownRequest,
)
from ray.data._internal.experimental.execution.sizer import placement_view
from ray.data._internal.experimental.execution.sizer.actor_placement_strategy import (
    PLACEMENT_RESOURCE_DIMS,
    ActorPlacementStrategy,
    OpPlacementView,
)
from ray.data._internal.experimental.execution.sizer.common import (
    DownscalePick,
    DrainCost,
    ExecutionResourcesByNode,
    ShortUpscale,
)
from ray.data._internal.experimental.execution.sizer.models import ClusterStateSnapshot
from ray.data._internal.experimental.execution.sizer.op_profile import OpProfiles

if TYPE_CHECKING:
    pass

# Sorts eviction candidates cheapest first: (cost class, tasks in flight,
# unconsumed outputs, op index, rank in the op's victim list). Class 0 =
# pending (cancel, no drain), 1 = running.
_EvictionCandidate = Tuple[int, int, int, int, int]


def resolve_evictions(
    *,
    nodes_to_reclaim: ExecutionResourcesByNode,
    profiles: OpProfiles,
) -> Dict[ExperimentalActorPoolMapOperator, List[NodeIdStr]]:
    """How many actors each op removes from each over-allocated node: enough
    to erase the node's overage, and no more. One node entry per actor to
    remove; the pool picks which actors go.

    Per node, candidates from every op are counted cheapest first (pending,
    then fewest tasks in flight / unconsumed outputs) -- the order the pool
    removes them in. A candidate counts only if it frees a dimension that is still
    over budget, so a {1 CPU, 1 GPU} overage costs one CPU actor and one GPU
    actor, not every CPU actor on the node. PG-managed ops are skipped (not in
    our allocation).
    """
    if all(over.is_zero() for over in nodes_to_reclaim.values()):
        return {}
    zero = ExecutionResources.zero()
    ops = profiles.non_pg_ops
    views = {
        op: placement_view.build_op_placement_view(op, rank_victims=True) for op in ops
    }
    removed: Dict[ExperimentalActorPoolMapOperator, List[NodeIdStr]] = {}
    for node_id, over_budget in nodes_to_reclaim.items():
        remaining = over_budget
        for _, _, _, op_index, _ in sorted(_eviction_candidates(ops, views, node_id)):
            if remaining.is_zero():
                break
            per_actor_usage = views[ops[op_index]].per_actor_usage
            if not _frees_over_budget_dim(per_actor_usage, remaining):
                continue
            removed.setdefault(ops[op_index], []).append(node_id)
            remaining = remaining.subtract(per_actor_usage).max(zero)
    return removed


def _eviction_candidates(
    ops: Sequence[ExperimentalActorPoolMapOperator],
    views: Dict[ExperimentalActorPoolMapOperator, OpPlacementView],
    node_id: NodeIdStr,
) -> List[_EvictionCandidate]:
    candidates: List[_EvictionCandidate] = []
    for op_index, op in enumerate(ops):
        view = views[op]
        for rank in range(len(view.pending_ids_by_node.get(node_id, []))):
            candidates.append((0, 0, 0, op_index, rank))
        costs = view.victim_drain_cost_by_node.get(node_id, [])
        for rank in range(len(view.victim_ids_by_node.get(node_id, []))):
            cost = costs[rank] if rank < len(costs) else DrainCost(0, 0)
            candidates.append(
                (1, cost.tasks_in_flight, cost.unconsumed_outputs, op_index, rank)
            )
    return candidates


def _frees_over_budget_dim(
    per_actor_usage: ExecutionResources, over_budget: ExecutionResources
) -> bool:
    """True if evicting one actor of this shape lowers a dimension still over
    budget, so we never evict a CPU-only actor to cover a GPU overage."""
    return any(
        getattr(per_actor_usage, dim) > 0 and getattr(over_budget, dim) > 0
        for dim in PLACEMENT_RESOURCE_DIMS
    )


def evict_from_reclaimed_nodes(
    *,
    placed: Dict[ExperimentalActorPoolMapOperator, PlacedScalingRequest],
    nodes_to_reclaim: ExecutionResourcesByNode,
    profiles: OpProfiles,
) -> Set[ExperimentalActorPoolMapOperator]:
    """Downscale actors off nodes we're losing (a smaller reservation, or a
    draining node). They drain gracefully and are never reclaimed. Eviction takes
    precedence over this tick's normal sizing for the same op (which
    re-requests next tick).

    ``nodes_to_reclaim`` includes DRAINING (e.g. preempted) nodes, which the
    pool's own preemption hook also drains; whichever runs first stamps the
    drain-reason metric label (alloc_shrink here vs preemption there)."""
    evicted_ops: Set[ExperimentalActorPoolMapOperator] = set()
    for op, nodes in resolve_evictions(
        nodes_to_reclaim=nodes_to_reclaim, profiles=profiles
    ).items():
        if not nodes:
            continue
        placed[op] = ScaleDownRequest.on_nodes(
            nodes,
            drain_reason=DrainReason.ALLOC_SHRINK,
            force=True,
            reason="allocation shrank",
        )
        evicted_ops.add(op)
    return evicted_ops


def _upscale_view(
    op: ExperimentalActorPoolMapOperator, capacity: ClusterStateSnapshot
) -> OpPlacementView:
    """A placement view for an op with no request this tick, for its fit
    test: its per-actor usage and schedulable nodes."""
    view = placement_view.build_op_placement_view(op, rank_victims=False)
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
            placement_view.build_op_placement_view(op, rank_victims=True),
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
