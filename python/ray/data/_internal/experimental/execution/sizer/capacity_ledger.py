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


@dataclass
class _RoomDonor:
    """A blocked op while ``make_room`` picks which of its actors to remove."""

    op: ExperimentalActorPoolMapOperator
    # The most actors it may lose this tick.
    most: int
    # Its actors above the fewest it needs, before the downscale.
    num_spare: int
    # Its actors left on each node.
    serving_by_node: CountByNode
    # The node of each actor to remove.
    removed: List[NodeIdStr] = field(default_factory=list)

    def spare_share(self) -> float:
        """Return the share of its remaining actors the op can spare."""
        left = max(1, sum(self.serving_by_node.values()))
        return (self.num_spare - len(self.removed)) / left

    def remove(self, node_id: NodeIdStr, *, count: int) -> None:
        """Remove ``count`` of the op's actors from ``node_id``."""
        self.removed.extend([node_id] * count)
        self.serving_by_node[node_id] = self.serving_by_node.get(node_id, 0) - count


class ConstraintAwareCapacityLedger:
    """Free capacity for one tick's decisions, and where each one adds or
    removes actors, in three phases:

    1. Upscales (``grant_op_up_to``) spend free capacity in priority order, so
       no upscale this tick takes capacity another one was granted. The part
       of an upscale that does not fit is its shortfall.
    2. Blocked downscales (``make_room``) share the removal of actors where
       the shortfalls would then fit. The first downscale ends phase 1.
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
        *,
        num_spare_by_op: Mapping[ExperimentalActorPoolMapOperator, int],
    ) -> Dict[ExperimentalActorPoolMapOperator, ScaleDownRequest]:
        """Remove the blocked ops' actors to make room for the upscales that
        did not fit. The pool picks which of an op's actors on each node goes.

        We fit the missing actors one at a time, in the order their ops won
        room. The blocked op with the largest share of spare actors makes room
        for the next one. An op that is close to the fewest actors it needs
        then keeps them while another has more to spare. One op makes all the
        room for a missing actor.

        Each missing actor tries nodes in the order placement would put it
        there (``rank_nodes``), so the room is where the next tick places it.
        On each node, we remove only enough actors for one missing actor to fit
        there. Freeing CPUs does not help an actor that also needs a GPU when
        the node's GPU is busy.

        We count the room that draining actors will free. That way we do not
        remove more actors for room a drain already makes. If an upscale took a
        draining actor back this tick, its room stays busy.

        Args:
            requests: Each blocked op's downscale. Its delta is the most actors
                to remove. On a tie, the op listed first goes first.
            num_spare_by_op: The actors each blocked op has above the fewest
                it needs. The step can keep its request smaller.

        Returns:
            Each op's downscale, naming the node of each actor to remove. An op
            that makes no room is missing.
        """
        self._finish_upscales()
        donors = [
            _RoomDonor(
                op=op,
                most=-request.delta,
                num_spare=num_spare_by_op[op],
                serving_by_node=_num_serving_actors_by_node(op),
            )
            for op, request in requests.items()
        ]
        for unmet_op in self._num_unmet_actors_by_op:
            nodes = self._placement.rank_nodes(
                unmet_op, self._capacity.schedulable_nodes_by_op.get(unmet_op, ())
            )
            while self._num_unmet_actors_by_op[unmet_op] > 0:
                if not self._make_room_for_one(
                    unmet_op=unmet_op, nodes=nodes, donors=donors
                ):
                    break
                self._num_unmet_actors_by_op[unmet_op] -= 1
        return {
            donor.op: ScaleDownRequest.on_nodes(
                donor.removed,
                force=requests[donor.op].force,
                reason=requests[donor.op].reason,
            )
            for donor in donors
            if donor.removed
        }

    def _make_room_for_one(
        self,
        *,
        unmet_op: ExperimentalActorPoolMapOperator,
        nodes: Sequence[NodeIdStr],
        donors: Sequence["_RoomDonor"],
    ) -> bool:
        """Remove one donor's actors from a node so that one more of
        ``unmet_op``'s actors fits there.

        Args:
            unmet_op: The op whose upscale did not fit.
            nodes: The nodes it may run on, best first.
            donors: The blocked ops. The chosen one is updated in place.

        Returns:
            Whether a donor made the room.
        """
        unmet_per_actor = unmet_op.actor_pool.per_actor_resource_usage()
        for donor in sorted(donors, key=_RoomDonor.spare_share, reverse=True):
            per_actor = donor.op.actor_pool.per_actor_resource_usage()
            for node_id in nodes:
                room = self.free.get(node_id, ExecutionResources.zero())
                cost = _actors_to_fit(
                    room=room, per_actor=per_actor, unmet_per_actor=unmet_per_actor
                )
                if cost is None or cost > donor.serving_by_node.get(node_id, 0):
                    continue
                if cost > donor.most - len(donor.removed):
                    break
                donor.remove(node_id, count=cost)
                self.free[node_id] = room.add(per_actor.scale(cost)).subtract(
                    unmet_per_actor
                )
                return True
        return False

    def place_downscale(
        self, op: ExperimentalActorPoolMapOperator, request: ActorPoolScalingRequest
    ) -> Optional[ScaleDownRequest]:
        """Place a downscale that isn't making room (an idle op, or a
        completed op releasing its pool), or None if it finds no actor to
        remove. Call it after ``make_room``: it prefers the nodes where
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
