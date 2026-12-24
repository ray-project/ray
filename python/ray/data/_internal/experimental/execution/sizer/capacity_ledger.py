"""One tick's free capacity: spent by the policy's upscales, then made by
its blocked downscales for the upscales that did not fit."""

from __future__ import annotations

import math
from collections import Counter
from typing import (
    AbstractSet,
    Dict,
    Hashable,
    Iterable,
    List,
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
       shortfalls would then fit, now or after more blocked downscales. The
       first downscale ends phase 1.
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
        # Blocked op -> actors ``make_room`` removed from each node this tick.
        self._num_removed_by_op: Dict[
            ExperimentalActorPoolMapOperator, CountByNode
        ] = {}
        # Set by the first ``make_room`` call: no upscale is granted after it.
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
        self,
        op: ExperimentalActorPoolMapOperator,
        fraction_of_placeable_actors: float,
        min_actors: int,
    ) -> Optional[int]:
        """Count the whole actors of ``op`` that fit in each schedulable
        node's free resources, summed over the nodes.

        Args:
            op: The operator whose actors to count.
            fraction_of_placeable_actors: The fraction of the count to return.
            min_actors: The fewest actors to return. It can exceed the count,
                since placement still cuts the grant to the actors that fit.

        Returns:
            ``fraction_of_placeable_actors`` of the count, at least
            ``min_actors`` and at least one. None when ``op``'s actors request
            no resources, since free room doesn't limit them.
        """
        per_actor = op.actor_pool.per_actor_resource_usage()
        fits = sum(
            max_placeable_actors(self.free[node_id], per_actor)
            for node_id in self.free_nodes(op)
        )
        if math.isinf(fits):
            return None
        return max(
            1, min_actors, math.floor(fits * fraction_of_placeable_actors + FIT_EPS)
        )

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
        min_capped_actors: int = 0,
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
            min_capped_actors: The fewest new actors that
                ``fraction_of_placeable_actors`` may cut the grant to. The
                grant is still cut to the actors that fit.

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
                self._actor_upscale_cap(
                    op, fraction_of_placeable_actors, min_capped_actors
                )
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
        op: ExperimentalActorPoolMapOperator,
        request: ActorPoolScalingRequest,
        *,
        blocked_ops: Iterable[ExperimentalActorPoolMapOperator] = (),
    ) -> Optional[ScaleDownRequest]:
        """Remove some of ``op``'s actors to make room for the upscales that
        did not fit. The pool picks which of ``op``'s actors on each node goes.

        We fit the missing actors one at a time, in the order their ops won
        room. Each missing actor tries nodes in the order placement would put
        it there (``rank_nodes``), so the room is where the next tick places
        it. On each node, we remove only enough of ``op``'s actors for one
        missing actor to fit there. Freeing CPUs does not help an actor that
        also needs a GPU when the node's GPU is busy.

        A missing actor can need more room than this request frees. We then
        start on a node where later downscales can finish the job
        (``_start_making_room``).

        The first call adds the room that draining actors will free. That way
        we do not remove more actors for room a drain already makes. If an
        upscale took a draining actor back this tick, its room stays busy.

        Args:
            op: The blocked operator to downscale.
            request: The downscale. Its delta is the most actors to remove.
            blocked_ops: Every blocked operator. Their actors can make room
                together on one node.

        Returns:
            The downscale, naming the node of each actor to remove. None if
            removing ``op``'s actors helps no upscale.
        """
        nodes = self._nodes_to_free(
            op, most=-request.delta, blocked_ops=[b for b in blocked_ops if b is not op]
        )
        if not nodes:
            return None
        return ScaleDownRequest.on_nodes(
            nodes, force=request.force, reason=request.reason
        )

    def _nodes_to_free(
        self,
        op: ExperimentalActorPoolMapOperator,
        *,
        most: int,
        blocked_ops: Sequence[ExperimentalActorPoolMapOperator],
    ) -> List[NodeIdStr]:
        """The node of each of ``op``'s actors ``make_room`` removes."""
        self._finish_upscales()
        per_actor = op.actor_pool.per_actor_resource_usage()
        serving_left = _num_serving_actors_by_node(op)
        nodes_to_free: List[NodeIdStr] = []
        for unmet_op in self._num_unmet_actors_by_op:
            unmet_per_actor = unmet_op.actor_pool.per_actor_resource_usage()
            nodes = self._placement.rank_nodes(
                unmet_op, self._capacity.schedulable_nodes_by_op.get(unmet_op, ())
            )
            for node_id in nodes:
                while self._num_unmet_actors_by_op[unmet_op] > 0:
                    room = self.free.get(node_id, ExecutionResources.zero())
                    cost = _actors_to_fit(
                        room=room,
                        per_actor=per_actor,
                        unmet_per_actor=unmet_per_actor,
                    )
                    if cost is None or cost > serving_left.get(node_id, 0):
                        break
                    if len(nodes_to_free) + cost > most:
                        break
                    nodes_to_free.extend([node_id] * cost)
                    serving_left[node_id] = serving_left.get(node_id, 0) - cost
                    self.free[node_id] = room.add(per_actor.scale(cost)).subtract(
                        unmet_per_actor
                    )
                    self._num_unmet_actors_by_op[unmet_op] -= 1
            nodes_to_free += self._start_making_room(
                op,
                unmet_op=unmet_op,
                nodes=nodes,
                serving_left=serving_left,
                most=most - len(nodes_to_free),
                blocked_ops=blocked_ops,
            )
        self._num_removed_by_op[op] = dict(Counter(nodes_to_free))
        return nodes_to_free

    def _start_making_room(
        self,
        op: ExperimentalActorPoolMapOperator,
        *,
        unmet_op: ExperimentalActorPoolMapOperator,
        nodes: Sequence[NodeIdStr],
        serving_left: CountByNode,
        most: int,
        blocked_ops: Sequence[ExperimentalActorPoolMapOperator],
    ) -> List[NodeIdStr]:
        """Remove actors from nodes that need more than this downscale to fit
        one of ``unmet_op``'s actors.

        Only use a node where the actor fits once every blocked op's actors
        there are gone. Take the nodes that need the fewest removals first.
        Drains count as room, so the next tick finds a started node closest
        and finishes it before it starts another.

        NOTE: A blocked op can keep some of the actors we count on, because of
        its min size or its downscale floor. The missing actor then still
        doesn't fit, and ``op`` gave up actors it was not using.

        Args:
            op: The blocked operator to downscale.
            unmet_op: The operator whose upscale did not fit.
            nodes: The nodes ``unmet_op`` may run on.
            serving_left: ``op``'s actors left per node. Updated in place.
            most: The most actors to remove.
            blocked_ops: The other blocked operators.

        Returns:
            The node of each actor to remove.
        """
        per_actor = op.actor_pool.per_actor_resource_usage()
        unmet_per_actor = unmet_op.actor_pool.per_actor_resource_usage()
        zero = ExecutionResources.zero()
        lacking_by_node: CountByNode = {}
        for node_id in nodes:
            serving = serving_left.get(node_id, 0)
            room = self.free.get(node_id, zero)
            lacking = _actors_to_fit(
                room=room, per_actor=per_actor, unmet_per_actor=unmet_per_actor
            )
            if serving <= 0 or not lacking:
                continue
            for other in blocked_ops:
                left = _num_serving_actors_by_node(other).get(
                    node_id, 0
                ) - self._num_removed_by_op.get(other, {}).get(node_id, 0)
                room = room.add(other.actor_pool.per_actor_resource_usage().scale(left))
            still_lacking = _actors_to_fit(
                room=room, per_actor=per_actor, unmet_per_actor=unmet_per_actor
            )
            if still_lacking is not None and still_lacking <= serving:
                lacking_by_node[node_id] = lacking
        removed: List[NodeIdStr] = []
        closest_first = sorted(lacking_by_node, key=lacking_by_node.__getitem__)
        for node_id in closest_first[: self._num_unmet_actors_by_op[unmet_op]]:
            count = min(
                lacking_by_node[node_id], serving_left[node_id], most - len(removed)
            )
            if count <= 0:
                break
            removed.extend([node_id] * count)
            serving_left[node_id] -= count
            self.free[node_id] = self.free.get(node_id, zero).add(
                per_actor.scale(count)
            )
        return removed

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

    def _still_short(self, op: ExperimentalActorPoolMapOperator) -> List[ShortUpscale]:
        """The upscales still short of room, for ``op``'s downscale to favor.
        An upscale with no node where removing ``op``'s actors fits one of
        its actors is left out."""
        per_actor = op.actor_pool.per_actor_resource_usage()
        serving = _num_serving_actors_by_node(op)
        zero = ExecutionResources.zero()
        short: List[ShortUpscale] = []
        for unmet_op, num_unmet in self._num_unmet_actors_by_op.items():
            if num_unmet <= 0:
                continue
            unmet_per_actor = unmet_op.actor_pool.per_actor_resource_usage()
            useful: Set[NodeIdStr] = set()
            for node_id in self._capacity.schedulable_nodes_by_op.get(unmet_op, ()):
                cost = _actors_to_fit(
                    room=self.free.get(node_id, zero),
                    per_actor=per_actor,
                    unmet_per_actor=unmet_per_actor,
                )
                if cost and cost <= serving.get(node_id, 0):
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


def _actors_to_fit(
    *,
    room: ExecutionResources,
    per_actor: ExecutionResources,
    unmet_per_actor: ExecutionResources,
) -> Optional[int]:
    """How many actors of shape ``per_actor`` to remove from a node with
    ``room`` left so that one actor of shape ``unmet_per_actor`` fits there,
    or None if removing them cannot make it fit (it lacks a resource they do
    not hold)."""
    count = 0
    for dim in PLACEMENT_RESOURCE_DIMS:
        room_left: float = getattr(room, dim)
        need: float = getattr(unmet_per_actor, dim)
        lacking = need - room_left
        if lacking <= FIT_EPS:
            # The short actor already fits along ``dim``.
            continue
        to_remove = getattr(per_actor, dim)
        if to_remove <= 0:
            return None
        count = max(count, math.ceil(lacking / to_remove - FIT_EPS))
    return count
