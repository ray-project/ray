"""One tick's free capacity: spent by the policy's upscales, then made by
its blocked downscales for the upscales that did not fit."""

from __future__ import annotations

import math
from typing import AbstractSet, Dict, Hashable, List, Optional, Tuple

from ray.data._internal.execution.interfaces import ExecutionResources, NodeIdStr
from ray.data._internal.execution.interfaces.common import ActorStatus
from ray.data._internal.experimental.execution.actor_only_resource_reporter import (
    BundleKey,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
    ExperimentalActorPoolMapOperator,
)
from ray.data._internal.experimental.execution.sizer.actor_placement_strategy import (
    FIT_EPS,
    PLACEMENT_RESOURCE_DIMS,
    max_placeable_actors,
    pack_actors,
)
from ray.data._internal.experimental.execution.sizer.common import (
    CountByNode,
    ExecutionResourcesByNode,
)
from ray.data._internal.experimental.execution.sizer.models import ClusterStateSnapshot

# Placeable count for an actor that requests no cpu/gpu/memory (fits anywhere).
_UNBOUNDED_PLACEABLE = 1 << 30


class ConstraintAwareCapacityLedger:
    """Free capacity for one tick's decisions, in two phases:

    1. Upscales (``grant_up_to``) spend free capacity in priority order, so
       no upscale this tick takes capacity another one was granted. The part
       of an upscale that does not fit is its shortfall.
    2. Blocked downscales (``make_room``) remove actors where the
       shortfalls would then fit. The first call ends phase 1.

    The ledger only decides counts: its per-node debits check that actors
    fit, not where they go. SCALE_WHERE then picks the nodes, from the snapshot's
    free capacity.

    Tracked per slot -- a node, or a placement-group bundle for PG ops --
    because an actor must fit inside one slot: two 3-CPU nodes hold two 2-CPU
    actors, not three. Each op only sees the slots it may run on.
    """

    def __init__(
        self,
        capacity: ClusterStateSnapshot,
        *,
        pg_ops: AbstractSet[ExperimentalActorPoolMapOperator] = frozenset(),
    ):
        self._capacity = capacity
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

    def placeable_new(self, op: ExperimentalActorPoolMapOperator) -> int:
        """New ``op`` actors that fit in its free slots, or in its PG
        headroom when its PG capacity is unknown. Counted per slot, so
        fragmented CPU/GPU/memory is not mistaken for placeable actors."""
        if op in self.unknown_pg_headroom:
            return max(0, self.unknown_pg_headroom[op])
        per = op.actor_pool.per_actor_resource_usage()
        free, slots = self._schedulable_slots(op)
        total = 0.0
        for slot in slots:
            count = max_placeable_actors(free[slot], per)
            if math.isinf(count):
                return _UNBOUNDED_PLACEABLE
            total += count
        return int(total)

    def max_upscale_delta(self, op: ExperimentalActorPoolMapOperator) -> int:
        """Max additional actors of ``op`` that currently fit. Draining actors
        it can reclaim count too: they still hold their slot, so they need no
        free capacity."""
        return self.placeable_new(op) + op.actor_pool.num_reclaimable_draining_actors()

    # --- spending -------------------------------------------------------------

    def grant_up_to(self, op: ExperimentalActorPoolMapOperator, want: int) -> int:
        """Grant as many of ``want`` new actors as fit, and return that count.
        The rest is ``op``'s shortfall, which ``make_room`` makes room for."""
        assert not self._upscales_done, "upscale granted after room making began"
        granted = min(want, self.max_upscale_delta(op))
        if granted > 0:
            self._grant(op, granted)
        if granted < want and op not in self._pg_ops:
            self._num_unmet_actors_by_op[op] = want - granted
        return granted

    def _grant(self, op: ExperimentalActorPoolMapOperator, count: int) -> None:
        """Debit a grant of ``count`` actors so later decisions see less room.

        ``count`` is the full delta; only the new actors beyond the op's
        reclaimable draining ones use free capacity.
        """
        assert not self._upscales_done, "upscale granted after room making began"
        pool = op.actor_pool
        num_reclaimed = min(count, pool.num_reclaimable_draining_actors())
        num_new = max(0, count - num_reclaimed)
        if op in self.unknown_pg_headroom:
            self.unknown_pg_headroom[op] -= min(num_new, self.unknown_pg_headroom[op])
            return
        free, slots = self._schedulable_slots(op)
        per_actor = pool.per_actor_resource_usage()
        pack_actors(free, slots, per_actor, num_new)
        if free is self.free and num_reclaimed > 0:
            room_by_node = self._reclaimed_drain_room_by_node
            for node_id in pool.reclaimable_node_ids(limit=num_reclaimed):
                room = room_by_node.get(node_id, ExecutionResources.zero())
                room_by_node[node_id] = room.add(per_actor)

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
