"""One tick's free capacity: spent by the policy's upscales, then made by
its blocked downscales for the upscales that did not fit."""

from __future__ import annotations

import math
from typing import AbstractSet, Callable, Dict, Hashable, List, Optional, Tuple

from ray.data._internal.execution.interfaces import ExecutionResources, NodeIdStr
from ray.data._internal.execution.interfaces.common import ActorStatus
from ray.data._internal.experimental.execution.actor_only_resource_reporter import (
    BundleKey,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
    ExperimentalActorPoolMapOperator,
)
from ray.data._internal.experimental.execution.operators.actor_pool_models import (
    ScaleUpRequest,
)
from ray.data._internal.experimental.execution.sizer.actor_placement_strategy import (
    FIT_EPS,
    PLACEMENT_RESOURCE_DIMS,
    pack_actors,
)
from ray.data._internal.experimental.execution.sizer.common import (
    CountByNode,
    ExecutionResourcesByNode,
)
from ray.data._internal.experimental.execution.sizer.models import ClusterStateSnapshot

# Places new actors of a non-PG op: (op, free, num_new, num_to_reclaim) -> one
# node per placed actor. Deducts the placed actors from ``free`` and may place
# fewer than ``num_new``. ``num_to_reclaim`` draining actors come back too,
# which locality placement counts on their nodes.
UpscalePlacer = Callable[
    [ExperimentalActorPoolMapOperator, ExecutionResourcesByNode, int, int],
    List[NodeIdStr],
]


class ConstraintAwareCapacityLedger:
    """Free capacity for one tick's decisions, in two phases:

    1. Upscales (``grant_op_up_to``) spend free capacity in priority order, so
       no upscale this tick takes capacity another one was granted. The part
       of an upscale that does not fit is its shortfall.
    2. Blocked downscales (``make_room``) remove actors where the
       shortfalls would then fit. The first call ends phase 1.

    A non-PG op's grant also decides where its new actors go: the ledger
    places them with ``place_upscale``, the placement strategy, and grants only
    what it placed. SCALE_WHERE requests actors on those nodes and doesn't
    place them again, so a grant can't fail to place. A PG op's grant packs
    first-fit into its bundles, and its placement group picks the node.

    Tracked per slot -- a node, or a placement-group bundle for PG ops --
    because an actor must fit inside one slot: two 3-CPU nodes hold two 2-CPU
    actors, not three. Each op only sees the slots it may run on.
    """

    def __init__(
        self,
        capacity: ClusterStateSnapshot,
        *,
        place_upscale: UpscalePlacer,
        pg_ops: AbstractSet[ExperimentalActorPoolMapOperator] = frozenset(),
    ):
        self._capacity = capacity
        self._place_upscale = place_upscale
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
        # Op -> its last grant: (actors granted, draining actors reclaimed,
        # the node of each new actor, or None when its placement group picks).
        self._grants_by_op: Dict[
            ExperimentalActorPoolMapOperator,
            Tuple[int, int, Optional[List[NodeIdStr]]],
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

    def get_granted_request_for_op(
        self, op: ExperimentalActorPoolMapOperator, *, reason: Optional[str]
    ) -> ScaleUpRequest:
        """The request for ``op``'s last grant: its new actors on the nodes the
        ledger placed them on, or untargeted for a PG op, whose placement group
        picks them, plus the draining actors it reclaims."""
        count, num_reclaimed, nodes = self._grants_by_op[op]
        if nodes is None:
            return ScaleUpRequest.untargeted(
                count, num_to_reclaim=num_reclaimed, reason=reason
            )
        return ScaleUpRequest.on_nodes(
            nodes, num_to_reclaim=num_reclaimed, reason=reason
        )

    # --- spending -------------------------------------------------------------

    def grant_op_up_to(self, op: ExperimentalActorPoolMapOperator, want: int) -> int:
        """Grant as many of ``want`` actors as fit, and return that count.
        Debits the grant so later decisions see less room, and records it for
        ``get_granted_request_for_op``. The rest is ``op``'s shortfall, which
        ``make_room`` makes room for.

        Reclaimable draining actors come first and use no free capacity. The
        new actors beyond them are taken from the op's unknown PG headroom,
        packed into its PG bundles or slots, or placed on nodes, and the grant
        is cut to the ones that fit.
        """
        assert not self._upscales_done, "upscale granted after room making began"
        if want <= 0:
            return 0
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
            nodes = (
                self._place_upscale(op, self.free, num_new, num_reclaimed)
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
        self._grants_by_op[op] = (granted, num_reclaimed, nodes)
        if granted < want and op not in self._pg_ops:
            self._num_unmet_actors_by_op[op] = want - granted
        return granted

    # --- making room ----------------------------------------------------------

    def make_room(self, *, op: ExperimentalActorPoolMapOperator, most: int) -> int:
        """Return how many of ``op``'s actors to remove, at most ``most``, to
        make room for the upscales that did not fit.

        We fit the missing actors one at a time, in the order their ops won
        room. On each node, we remove only enough of ``op``'s actors for one
        missing actor to fit there. Freeing CPUs does not help an actor that
        also needs a GPU when the node's GPU is busy.

        The first call adds the room that draining actors will free. That way
        we do not remove more actors for room a drain already makes. If an
        upscale took a draining actor back this tick, its room stays busy.
        """
        if not self._upscales_done:
            self._upscales_done = True
            self._count_drains()
        per_actor = op.actor_pool.per_actor_resource_usage()
        serving_left = _num_serving_actors_by_node(op)
        num_to_remove = 0
        for unmet_op in self._num_unmet_actors_by_op:
            unmet_per_actor = unmet_op.actor_pool.per_actor_resource_usage()
            nodes = sorted(self._capacity.schedulable_nodes_by_op.get(unmet_op, ()))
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
                    if num_to_remove + cost > most:
                        return num_to_remove
                    num_to_remove += cost
                    serving_left[node_id] = serving_left.get(node_id, 0) - cost
                    self.free[node_id] = room.add(per_actor.scale(cost)).subtract(
                        unmet_per_actor
                    )
                    self._num_unmet_actors_by_op[unmet_op] -= 1
        return num_to_remove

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
