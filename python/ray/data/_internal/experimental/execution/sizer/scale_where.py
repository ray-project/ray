"""Phase 3: resolve each downscale to the nodes it removes actors from.
Upscales don't come through here: the ledger places them when it grants them.

Nothing here keeps state between ticks: placement is re-derived from current
state every time, so a failed placement or a slow drain simply retries when
the how-many pass asks for the delta again.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from typing import TYPE_CHECKING, Dict, List, Sequence, Set, Tuple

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
    max_placeable_actors,
    nodes_where_freeing_fits,
)
from ray.data._internal.experimental.execution.sizer.common import (
    DrainCost,
    ExecutionResourcesByNode,
    ScalingRequests,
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


def build_placement_views(
    *,
    request: ScalingRequests,
    capacity: ClusterStateSnapshot,
) -> Dict[ExperimentalActorPoolMapOperator, OpPlacementView]:
    """A placement view per requested op, carrying its schedulable nodes and
    the per-node contention the strategy sorts on. Only downscales pay for sorted
    victim lists; upscales just need counts."""
    views = {}
    for op, req in request.items():
        view = placement_view.build_op_placement_view(op, rank_victims=req.delta < 0)
        views[op] = replace(
            view,
            match_nodes=capacity.schedulable_nodes_by_op.get(op),
            contention_by_node=capacity.contention_by_node,
        )
    return views


def compute_favored_nodes(
    *,
    request: ScalingRequests,
    unmet: Dict[ExperimentalActorPoolMapOperator, int],
    views: Dict[ExperimentalActorPoolMapOperator, OpPlacementView],
    capacity: ClusterStateSnapshot,
    free: ExecutionResourcesByNode,
    placement: ActorPlacementStrategy,
    profiles: OpProfiles,
    ordered_ops: Sequence[ExperimentalActorPoolMapOperator],
) -> Set[NodeIdStr]:
    """Nodes that capacity-short upscalers want freed.

    Feeds victim selection, so a downscale removes actors where the freed
    capacity helps an upscaler, rather than wherever is convenient.

    An op is capacity-short by ``unmet`` actors (what the policy's ledger had
    no room for), plus any part of its granted request that does not fit in
    ``free``. Only nodes where one of its actors would fit, once this tick's
    downscales free what they hold there, can help it. An op needing a GPU
    and a CPU, for example, gains nothing from CPUs freed on a node whose GPU
    is taken.
    """
    # Nodes where a downscaling op has pending/idle victims -- eviction there
    # is ~instant, so the "capacity free now" ranking applies; nodes that can
    # only free capacity via a slow drain of busy actors are ranked by durable
    # source/sink locality instead.
    fast_free_nodes: Set[NodeIdStr] = set()
    for op, req in request.items():
        if req.delta < 0:
            view = views[op]
            fast_free_nodes.update(view.pending_ids_by_node)
            fast_free_nodes.update(view.idle_actors_by_node)
    freeable = _freeable_by_node(request=request, views=views)

    # (view, unmet delta) per capacity-short upscaling op. A pin is a normal
    # size-1 schedulable set, so pinned ops DO participate -- and every op's
    # fit test / favored nomination is restricted to its
    # schedulable subset of free, else an op with plenty of free capacity it
    # cannot use never looks short.
    capacity_short: List[Tuple[OpPlacementView, int]] = []
    for op in ordered_ops:
        req = request.get(op)
        short = unmet.get(op, 0)
        if req is None and short <= 0:
            continue
        if req is not None and req.delta < 0:
            continue
        # PG-managed ops consume their PG reservation, not the free map, so
        # evicting a non-PG actor never helps them.
        if profiles.is_pg_managed(op):
            continue
        view = views.get(op) or _upscale_view(op, capacity)
        if req is not None:
            fits = sum(
                max_placeable_actors(free[node_id], view.per_actor_usage)
                for node_id in view.filter_schedulable_nodes(free)
            )
            short += max(0, req.delta - int(min(fits, req.delta)))
        if short <= 0:
            continue
        useful = nodes_where_freeing_fits(
            per_actor=view.per_actor_usage,
            nodes=view.filter_schedulable_nodes(capacity.reserved_by_node),
            free=free,
            freeable=freeable,
        )
        if useful:
            capacity_short.append((replace(view, match_nodes=useful), short))
    if not capacity_short:
        return set()

    return set(
        placement.compute_favored_nodes(
            capacity_short_views=capacity_short,
            all_nodes=set(capacity.reserved_by_node),
            fast_free_nodes=fast_free_nodes,
        )
    )


def _freeable_by_node(
    *,
    request: ScalingRequests,
    views: Dict[ExperimentalActorPoolMapOperator, OpPlacementView],
) -> ExecutionResourcesByNode:
    """What this tick's downscales could free on each node: per downscaling
    op, its actors there (pending or running), at most its whole delta."""
    freeable: ExecutionResourcesByNode = {}
    for op, req in request.items():
        if req.delta >= 0:
            continue
        view = views[op]
        nodes = set(view.victim_ids_by_node) | set(view.pending_ids_by_node)
        for node_id in nodes:
            count = len(view.victim_ids_by_node.get(node_id, ())) + len(
                view.pending_ids_by_node.get(node_id, ())
            )
            count = min(count, -req.delta)
            freeable[node_id] = freeable.get(node_id, ExecutionResources.zero()).add(
                view.per_actor_usage.scale(count)
            )
    return freeable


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


def place_downscales(
    *,
    placed: Dict[ExperimentalActorPoolMapOperator, PlacedScalingRequest],
    request: ScalingRequests,
    views: Dict[ExperimentalActorPoolMapOperator, OpPlacementView],
    favored: Set[NodeIdStr],
    free: ExecutionResourcesByNode,
    placement: ActorPlacementStrategy,
    evicted_ops: Set[ExperimentalActorPoolMapOperator],
) -> None:
    """Resolve each downscale delta to the nodes it removes actors from."""
    for op, req in request.items():
        if req.delta >= 0 or op in evicted_ops:
            continue
        # The delta is the net change to the LIVE (non-draining) pool;
        # draining actors are already excluded from the view.
        view = views[op]
        if op.will_launch_no_more_tasks():
            # Completed op (launches no more tasks): the whole pool goes,
            # running and pending alike -- no placement trade-off. Busy actors
            # drain, so their in-flight tasks still finish.
            pending_ids = list(view.untargeted_pending_ids)
            nodes = [
                node_id for node_id, ids in view.victim_ids_by_node.items() for _ in ids
            ] + [
                node_id
                for node_id, ids in view.pending_ids_by_node.items()
                for _ in ids
            ]
        else:
            # Untargeted pendings go first: they hold no node's capacity, so
            # cancelling them costs nothing, and no downscale by node reaches
            # them.
            pending_ids = view.untargeted_pending_ids[: -req.delta]
            remaining = -req.delta - len(pending_ids)
            nodes = (
                placement.pick_downscale_nodes(
                    view, count=remaining, favored_nodes=favored
                )
                if remaining > 0
                else []
            )
        if not nodes and not pending_ids:
            continue
        placed[op] = ScaleDownRequest.on_nodes(
            nodes, pending_ids=pending_ids, force=True, reason=req.reason
        )
        # Refund the capacity of the pendings this removes (the pool cancels
        # them first) for the placement telemetry: they never landed. Running
        # victims hold their capacity until dead. This tick's upscales were
        # placed before it, so they don't use it; the next tick does.
        for node_id, count in Counter(nodes).items():
            if node_id not in free:
                continue
            cancelled = min(count, len(view.pending_ids_by_node.get(node_id, [])))
            if cancelled:
                free[node_id] = free[node_id].add(view.per_actor_usage.scale(cancelled))
