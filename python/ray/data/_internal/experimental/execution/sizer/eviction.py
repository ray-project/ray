"""Evict actors off nodes being taken from the dataset's allocation.

Nothing here keeps state between ticks: each tick works out what to evict
from the current allocation.
"""

from __future__ import annotations

from typing import Dict, List, Sequence, Set, Tuple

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
    OpPlacementView,
)
from ray.data._internal.experimental.execution.sizer.common import (
    DrainCost,
    ExecutionResourcesByNode,
)
from ray.data._internal.experimental.execution.sizer.op_profile import OpProfiles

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
