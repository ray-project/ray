"""One tick's free capacity: spent by the policy's upscales, then made by
its blocked downscales for the upscales that did not fit."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import (
    AbstractSet,
    Dict,
    Hashable,
    Iterable,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Set,
    Tuple,
)

from ray.data._internal.actor_autoscaler import ActorPoolScalingRequest
from ray.data._internal.execution.interfaces import ExecutionResources, NodeIdStr
from ray.data._internal.execution.interfaces.common import ActorStatus
from ray.data._internal.experimental.execution.actor_only_resource_reporter import (
    BundleKey,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
    ExperimentalActorPoolMapOperator,
)
from ray.data._internal.experimental.execution.operators.actor_pool_models import (
    ScaleDownRequest,
    ScaleUpRequest,
)
from ray.data._internal.experimental.execution.sizer.actor_placement_strategy import (
    FIT_EPS,
    PLACEMENT_RESOURCE_DIMS,
    max_placeable_actors,
    pack_actors,
)
from ray.data._internal.experimental.execution.sizer.common import (
    CountByNode,
    DownscalePick,
    ExecutionResourcesByNode,
    ShortUpscale,
)
from ray.data._internal.experimental.execution.sizer.models import ClusterStateSnapshot


class LedgerPlacement(Protocol):
    """Where the ledger's decisions put or remove actors: the placement
    strategy over this tick's snapshot."""

    def place_upscale(
        self,
        op: ExperimentalActorPoolMapOperator,
        *,
        free: ExecutionResourcesByNode,
        num_new: int,
        num_to_reclaim: int,
    ) -> List[NodeIdStr]:
        """Place ``num_new`` new actors of non-PG ``op``, one node per placed
        actor, and deduct them from ``free``. May place fewer. The op also
        reclaims ``num_to_reclaim`` draining actors."""
        ...

    def rank_nodes(
        self, op: ExperimentalActorPoolMapOperator, nodes: Iterable[NodeIdStr]
    ) -> List[NodeIdStr]:
        """``nodes`` sorted best first for one more of ``op``'s actors."""
        ...

    def place_downscale(
        self,
        op: ExperimentalActorPoolMapOperator,
        *,
        count: int,
        short_ops: Sequence[ShortUpscale],
    ) -> DownscalePick:
        """Pick ``count`` of ``op``'s actors to remove, preferring the nodes
        the short ops would place on.

        Args:
            op: The op to downscale.
            count: How many of its actors to remove.
            short_ops: Each upscale still short of room this tick.

        Returns:
            The actors to remove. May be fewer than ``count``.
        """
        ...


class ConstraintAwareCapacityLedger:
    """Free capacity for one tick's decisions, and where each one adds or
    removes actors, in three phases:

    1. Upscales (``grant_op_up_to``) spend free capacity in priority order, so
       no upscale this tick takes capacity another one was granted. The part
       of an upscale that does not fit is its shortfall.
    2. Blocked downscales (``make_room``) remove actors where the
       shortfalls would then fit, from several ops together if needed. The first downscale ends phase 1.
    3. Other downscales (``place_downscale``: idle ops, completed ops'
       pools) prefer nodes where an upscale still short would then fit.

    Every phase decides nodes with ``placement``, the placement strategy, so
    each decision leaves the policy as a placed request. A non-PG op's grant
    places its new actors and grants only what it placed, so a grant can't
    fail to place. ``make_room`` frees room on the nodes placement would put
    the short actors on. A PG op's grant packs first-fit into its bundles,
    and its placement group picks the node.

    Tracked per slot -- a node, or a placement-group bundle for PG ops --
    because an actor must fit inside one slot: two 3-CPU nodes hold two 2-CPU
    actors, not three. Each op only sees the slots it may run on.
    """

    def __init__(
        self,
        capacity: ClusterStateSnapshot,
        *,
        placement: "LedgerPlacement",
        pg_ops: AbstractSet[ExperimentalActorPoolMapOperator] = frozenset(),
    ):
        self._capacity = capacity
        self._placement = placement
        # PG ops' room is their placement group: removing other ops' actors
        # does not make room for them.
        self._pg_ops = pg_ops
        self.free: ExecutionResourcesByNode = {
            node_id: res.copy() for node_id, res in capacity.free_by_node.items()
        }
        self.pg_free: Dict[BundleKey, ExecutionResources] = {
            key: res.copy() for key, res in capacity.pg_free_by_bundle.items()
        }
        # Ops whose PG capacity is unknown have no bundles to spend down.
        self.unknown_pg_headroom: Dict[ExperimentalActorPoolMapOperator, int] = dict(
            capacity.unknown_pg_headroom_by_op
        )
        # Non-PG op -> actors of its upscale that found no room, in the order
        # the upscales were granted.
        self._num_unmet_actors_by_op: Dict[ExperimentalActorPoolMapOperator, int] = {}
        # Set by the first downscale: no upscale is granted after it.
        self._upscales_done = False
        # Per node: room held by draining actors this tick's upscales reclaim.
        # Those actors stay, so their drains free nothing.
        self._reclaimed_drain_room_by_node: ExecutionResourcesByNode = {}

    # --- reads ----------------------------------------------------------------

    def free_nodes(self, op: ExperimentalActorPoolMapOperator) -> List[NodeIdStr]:
        """Nodes with free capacity that ``op`` may run on."""
        schedulable = self._capacity.schedulable_nodes_by_op.get(op, frozenset())
        return [node for node in self.free if node in schedulable]

    def _actor_upscale_cap(
        self, op: ExperimentalActorPoolMapOperator, fraction_of_placeable_actors: float
    ) -> Optional[int]:
        """Count the whole actors of ``op`` that fit in each schedulable
        node's free resources, summed over the nodes.

        Args:
            op: The operator whose actors to count.
            fraction_of_placeable_actors: The fraction of the count to return.

        Returns:
            ``fraction_of_placeable_actors`` of the count, at least one. None
            when ``op``'s actors request no resources, since free room doesn't
            limit them.
        """
        per_actor = op.actor_pool.per_actor_resource_usage()
        fits = sum(
            max_placeable_actors(self.free[node_id], per_actor)
            for node_id in self.free_nodes(op)
        )
        if math.isinf(fits):
            return None
        return max(1, math.floor(fits * fraction_of_placeable_actors + FIT_EPS))

    def _schedulable_slots(
        self, op: ExperimentalActorPoolMapOperator
    ) -> Tuple[Dict, List[Hashable]]:
        """The free map ``op`` draws from, and its slots in fill order."""
        bundles = self._capacity.pg_slots.static_bundles_by_op.get(op)
        if bundles is not None:
            return self.pg_free, [b for b in bundles if b in self.pg_free]
        # Least contended nodes first, so consuming them leaves contended
        # nodes for ops that need them.
        pressure = self._capacity.contention_by_node
        return self.free, sorted(
            self.free_nodes(op),
            key=lambda node_id: (pressure.get(node_id, 0), node_id),
        )

    # --- spending -------------------------------------------------------------

    def grant_op_up_to(
        self,
        op: ExperimentalActorPoolMapOperator,
        request: ActorPoolScalingRequest,
        *,
        fraction_of_placeable_actors: Optional[float] = None,
    ) -> Optional[ScaleUpRequest]:
        """Grant as many of ``request``'s actors as fit, and debit them so
        later grants see less room.

        Reclaimed draining actors come first and use no free room. New actors
        then come from the op's PG headroom, PG bundles or slots, or, for a
        non-PG op, free room on its nodes. The actors that don't fit are
        ``op``'s shortfall, which ``make_room`` makes room for.

        NOTE: ``fraction_of_placeable_actors`` caps only a non-PG op's new
        actors.

        Args:
            op: The operator to grant actors to.
            request: The upscale to grant.
            fraction_of_placeable_actors: The most of ``op``'s fitting actors
                one grant may take (``_actor_upscale_cap``). None takes every
                actor that fits.

        Returns:
            The granted actors, on named nodes for a non-PG op. None when no
            actor fits.
        """
        assert not self._upscales_done, "upscale granted after room making began"
        want = request.delta
        assert want > 0, f"{op.name}: upscale needs delta > 0, got {request}"
        pool = op.actor_pool
        num_reclaimed = min(want, pool.num_reclaimable_draining_actors())
        num_new = want - num_reclaimed
        per_actor = pool.per_actor_resource_usage()
        bundles = self._capacity.pg_slots.static_bundles_by_op.get(op)
        nodes: Optional[List[NodeIdStr]] = None
        if op in self.unknown_pg_headroom:
            num_new = min(num_new, max(0, self.unknown_pg_headroom[op]))
            self.unknown_pg_headroom[op] -= num_new
        elif bundles is not None:
            slots = [key for key in bundles if key in self.pg_free]
            num_new = len(
                pack_actors(
                    free=self.pg_free,
                    slots=slots,
                    per_actor=per_actor,
                    count=num_new,
                )
            )
        elif op in self._pg_ops:
            free, slots = self._schedulable_slots(op)
            num_new = len(
                pack_actors(
                    free=free,
                    slots=slots,
                    per_actor=per_actor,
                    count=num_new,
                )
            )
        else:
            actor_upscale_cap = (
                self._actor_upscale_cap(op, fraction_of_placeable_actors)
                if fraction_of_placeable_actors is not None
                else None
            )
            if actor_upscale_cap is not None:
                num_new = min(num_new, actor_upscale_cap)
            nodes = (
                self._placement.place_upscale(
                    op,
                    free=self.free,
                    num_new=num_new,
                    num_to_reclaim=num_reclaimed,
                )
                if num_new > 0
                else []
            )
            assert len(nodes) <= num_new, f"placed {len(nodes)} of {num_new} actors"
            num_new = len(nodes)
        if num_reclaimed > 0 and bundles is None and op not in self.unknown_pg_headroom:
            room_by_node = self._reclaimed_drain_room_by_node
            for node_id in pool.reclaimable_node_ids(limit=num_reclaimed):
                room = room_by_node.get(node_id, ExecutionResources.zero())
                room_by_node[node_id] = room.add(per_actor)
        granted = num_reclaimed + num_new
        if granted < want and op not in self._pg_ops:
            self._num_unmet_actors_by_op[op] = want - granted
        if granted == 0:
            return None
        if nodes is None:
            return ScaleUpRequest.untargeted(
                granted, num_to_reclaim=num_reclaimed, reason=request.reason
            )
        return ScaleUpRequest.on_nodes(
            nodes, num_to_reclaim=num_reclaimed, reason=request.reason
        )

    # --- making room ----------------------------------------------------------

    def make_room(
        self,
        requests: Mapping[ExperimentalActorPoolMapOperator, ActorPoolScalingRequest],
    ) -> Dict[ExperimentalActorPoolMapOperator, ScaleDownRequest]:
        """Remove actors of blocked ops to make room for unmet actors.

        An unmet actor is an actor that an upscale asked for this tick and that
        did not fit on any node.

        1. Count the room that draining actors will free, so that no op loses
           actors for room a drain already makes.
        2. Try to fit the unmet actors by removing actors of the first blocked
           op only.
        3. Add the next blocked op, and try again with all the ops added so far.
           A later op loses actors only for room the earlier ops can't make.

        The order of ``requests`` decides which op loses actors first.
        ``SizingPolicy.decide`` sorts the blocked ops by:

        1. Least scarce first (``scarcity_tier``), so a CPU op loses actors
           before a GPU op.
        2. Most blocked by a full consumer first.
        3. Most schedulable nodes first, then furthest upstream.

        An op keeps its actors if removing them doesn't help an unmet actor fit.
        For example, removing CPU actors can't free a GPU.

        Args:
            requests: Each blocked op's downscale, in the order above. An op
                loses at most ``-request.delta`` actors.

        Returns:
            A placed downscale for each op that loses actors. The downscale names
            the node of each removed actor, and the actor pool picks the actor.
        """
        # 1. Count the room that draining actors will free.
        self._finish_upscales()

        # The next tick places an unmet actor on the best-ranked node with room,
        # so make room on the best-ranked nodes first.
        ranked_nodes_by_unmet_op = {
            unmet_op: self._placement.rank_nodes(
                unmet_op, self._capacity.schedulable_nodes_by_op.get(unmet_op, ())
            )
            for unmet_op in self._num_unmet_actors_by_op
        }

        # 2. and 3. Add one blocked op at a time.
        budgets: Dict[ExperimentalActorPoolMapOperator, _RemovalBudget] = {}
        for blocked_op, request in requests.items():
            budgets[blocked_op] = _RemovalBudget(
                per_actor=blocked_op.actor_pool.per_actor_resource_usage(),
                num_removable=-request.delta,
                num_removable_by_node=_num_serving_actors_by_node(blocked_op),
            )
            self._remove_actors_for_unmet(
                budgets=budgets,
                ranked_nodes_by_unmet_op=ranked_nodes_by_unmet_op,
            )

        return {
            blocked_op: ScaleDownRequest.on_nodes(
                budgets[blocked_op].removed_actor_nodes,
                force=request.force,
                reason=request.reason,
            )
            for blocked_op, request in requests.items()
            if budgets[blocked_op].removed_actor_nodes
        }

    def _remove_actors_for_unmet(
        self,
        *,
        budgets: Mapping[ExperimentalActorPoolMapOperator, "_RemovalBudget"],
        ranked_nodes_by_unmet_op: Mapping[
            ExperimentalActorPoolMapOperator, Sequence[NodeIdStr]
        ],
    ) -> None:
        """Fit as many unmet actors as possible by removing actors of blocked ops.

        Updates ``budgets``, the free room and the unmet counts in place.

        Args:
            budgets: Each blocked op's removal budget, in the order the ops lose
                actors.
            ranked_nodes_by_unmet_op: The nodes each unmet op can run on, best
                node first. Earlier unmet ops get room first.
        """
        for unmet_op, ranked_nodes in ranked_nodes_by_unmet_op.items():
            unmet_per_actor = unmet_op.actor_pool.per_actor_resource_usage()
            for node_id in ranked_nodes:
                # Each pass fits one unmet actor on the node.
                while self._num_unmet_actors_by_op[unmet_op] > 0:
                    free = self.free.get(node_id, ExecutionResources.zero())

                    # 1. Find the actors to remove. Try the next node if the
                    # blocked ops can't make enough room on this node.
                    num_to_remove_by_op = _num_removals_to_fit_one(
                        free=free,
                        budgets=budgets,
                        node_id=node_id,
                        unmet_per_actor=unmet_per_actor,
                    )
                    if num_to_remove_by_op is None:
                        break

                    # 2. Remove those actors.
                    for blocked_op, num_to_remove in num_to_remove_by_op.items():
                        budget = budgets[blocked_op]
                        budget.remove(node_id=node_id, count=num_to_remove)
                        free = free.add(budget.per_actor.scale(num_to_remove))

                    # 3. Give the room to the unmet actor.
                    self.free[node_id] = free.subtract(unmet_per_actor)
                    self._num_unmet_actors_by_op[unmet_op] -= 1

    def place_downscale(
        self, op: ExperimentalActorPoolMapOperator, request: ActorPoolScalingRequest
    ) -> Optional[ScaleDownRequest]:
        """Place a downscale that isn't making room (an idle op, or a
        completed op releasing its pool), or None if it finds no actor to
        remove. Call it after every ``make_room``: it prefers the nodes where
        the upscales still short this tick would fit once ``op``'s actors
        there are gone."""
        self._finish_upscales()
        pick = self._placement.place_downscale(
            op, count=-request.delta, short_ops=self._still_short(op)
        )
        if not pick.nodes and not pick.pending_ids:
            return None
        return ScaleDownRequest.on_nodes(
            pick.nodes,
            pending_ids=pick.pending_ids,
            force=request.force,
            reason=request.reason,
        )

    def _still_short(
        self, downscaled_op: ExperimentalActorPoolMapOperator
    ) -> List[ShortUpscale]:
        """Return the upscales that removing ``downscaled_op``'s actors can help.

        Args:
            downscaled_op: The idle or finished op that loses actors.

        Returns:
            Each upscale that still has unmet actors, with the nodes where one
            unmet actor fits only after ``downscaled_op``'s actors there are
            gone. Leaves out upscales with no such node.
        """
        downscaled_per_actor = downscaled_op.actor_pool.per_actor_resource_usage()
        num_downscaled_actors_by_node = _num_serving_actors_by_node(downscaled_op)
        zero = ExecutionResources.zero()
        short: List[ShortUpscale] = []
        for unmet_op, num_unmet in self._num_unmet_actors_by_op.items():
            if num_unmet <= 0:
                continue
            unmet_per_actor = unmet_op.actor_pool.per_actor_resource_usage()
            useful: Set[NodeIdStr] = set()
            for node_id in self._capacity.schedulable_nodes_by_op.get(unmet_op, ()):
                free_now = self.free.get(node_id, zero)
                free_after_downscale = free_now.add(
                    downscaled_per_actor.scale(
                        num_downscaled_actors_by_node.get(node_id, 0)
                    )
                )
                unmet_fits_now = unmet_per_actor.satisfies_limit(
                    free_now, ignore_object_store_memory=True
                )
                unmet_fits_after_downscale = unmet_per_actor.satisfies_limit(
                    free_after_downscale, ignore_object_store_memory=True
                )
                if unmet_fits_after_downscale and not unmet_fits_now:
                    useful.add(node_id)
            if useful:
                short.append(ShortUpscale(unmet_op, num_unmet, frozenset(useful)))
        return short

    def _finish_upscales(self) -> None:
        """End phase 1 on the first downscale: no upscale is granted after
        it, and the room draining actors free counts from now on."""
        if not self._upscales_done:
            self._upscales_done = True
            self._count_drains()

    def _count_drains(self) -> None:
        """Add to each node what its draining actors free once they finish,
        less what reclaimed draining actors keep."""
        zero = ExecutionResources.zero()
        after = self._capacity.free_after_drains_by_node
        now = self._capacity.free_by_node
        for node_id, res in self.free.items():
            if node_id not in after:
                continue
            drain_room = after[node_id].subtract(now[node_id])
            reclaimed_room = self._reclaimed_drain_room_by_node.get(node_id, zero)
            self.free[node_id] = res.add(drain_room.subtract(reclaimed_room).max(zero))


@dataclass
class _RemovalBudget:
    """How many actors one blocked op can still lose this tick, and the nodes of
    the actors already removed."""

    # The resources one removed actor frees.
    per_actor: ExecutionResources
    # The op can lose this many more actors across all nodes.
    num_removable: int
    # The op can lose this many more actors on each node.
    num_removable_by_node: CountByNode
    # One entry per removed actor, so a node can repeat.
    removed_actor_nodes: List[NodeIdStr] = field(default_factory=list)

    def num_removable_on(self, node_id: NodeIdStr) -> int:
        """Return how many more actors the op can lose on ``node_id``."""
        return min(self.num_removable, self.num_removable_by_node.get(node_id, 0))

    def remove(self, *, node_id: NodeIdStr, count: int) -> None:
        """Remove ``count`` of the op's actors on ``node_id``."""
        assert count <= self.num_removable_on(node_id), (node_id, count)
        if count == 0:
            return
        self.num_removable -= count
        self.num_removable_by_node[node_id] -= count
        self.removed_actor_nodes.extend([node_id] * count)


def _num_serving_actors_by_node(op: ExperimentalActorPoolMapOperator) -> CountByNode:
    """``op``'s actors per node that a downscale can still remove: all but
    the draining ones."""
    serving_by_node: CountByNode = {}
    for node_id, counts in op.actor_counts_by_node().items():
        serving = sum(
            n for status, n in counts.items() if status is not ActorStatus.DRAINING
        )
        if serving > 0:
            serving_by_node[node_id] = serving
    return serving_by_node


def _num_removals_to_free(
    *, missing: ExecutionResources, removed_per_actor: ExecutionResources
) -> int:
    """Return how many actors of one op to remove to free ``missing``.

    Args:
        missing: The amount of each resource to free. Zero or less means the node
            already has enough.
        removed_per_actor: The resources one removed actor frees.

    Returns:
        The number of actors to remove. Ignores resources the op's actors don't
        hold, because removing those actors can't free them.
    """
    num_to_remove = 0
    for resource in PLACEMENT_RESOURCE_DIMS:
        freed_per_actor = getattr(removed_per_actor, resource)
        if freed_per_actor > 0:
            num_to_remove = max(
                num_to_remove,
                math.ceil(getattr(missing, resource) / freed_per_actor - FIT_EPS),
            )
    return num_to_remove


def _num_removals_to_fit_one(
    *,
    free: ExecutionResources,
    budgets: Mapping[ExperimentalActorPoolMapOperator, _RemovalBudget],
    node_id: NodeIdStr,
    unmet_per_actor: ExecutionResources,
) -> Optional[Dict[ExperimentalActorPoolMapOperator, int]]:
    """Return how many actors of each blocked op to remove from a node so that
    one unmet actor fits there.

    Several ops can make the room together. Does not change ``budgets``.

    Args:
        free: The node's free resources.
        budgets: Each blocked op's removal budget, in the order the ops lose
            actors.
        node_id: The node to make room on.
        unmet_per_actor: The resources the unmet actor needs.

    Returns:
        The number of actors to remove from each op, or None if the ops can't
        make enough room on the node.
    """
    # 1. Go through the ops in order. Remove the actors that free what is still
    # missing, up to the op's budget.
    num_to_remove_by_op: Dict[ExperimentalActorPoolMapOperator, int] = {}
    for op, budget in budgets.items():
        num_wanted = _num_removals_to_free(
            missing=unmet_per_actor.subtract(free),
            removed_per_actor=budget.per_actor,
        )
        num_to_remove = min(num_wanted, budget.num_removable_on(node_id))
        num_to_remove_by_op[op] = num_to_remove
        free = free.add(budget.per_actor.scale(num_to_remove))

    # 2. Give up on the node if the unmet actor still doesn't fit.
    if not unmet_per_actor.satisfies_limit(free, ignore_object_store_memory=True):
        return None

    # 3. Keep each actor that the unmet actor can fit without. Example: removing
    # a CPU actor freed one CPU, then removing a GPU actor freed the GPU and
    # another CPU. The unmet actor needs one CPU, so the CPU actor can stay.
    # Start with the last op, because later ops should lose actors last.
    for op in reversed(list(num_to_remove_by_op)):
        while num_to_remove_by_op[op] > 0:
            free_if_kept = free.subtract(budgets[op].per_actor)
            if not unmet_per_actor.satisfies_limit(
                free_if_kept, ignore_object_store_memory=True
            ):
                break
            num_to_remove_by_op[op] -= 1
            free = free_if_kept
    return num_to_remove_by_op
