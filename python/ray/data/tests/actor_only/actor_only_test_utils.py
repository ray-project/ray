"""Fakes that several actor-only backend test files share."""

from types import SimpleNamespace
from typing import Any, Dict, Iterable

from ray.data._internal.execution.interfaces.common import ActorStatus
from ray.data._internal.experimental.execution.sizer.actor_placement_strategy import (
    pack_actors,
)
from ray.data._internal.experimental.execution.sizer.capacity_ledger import (
    ConstraintAwareCapacityLedger,
)
from ray.data._internal.experimental.execution.sizer.common import DownscalePick


class FakeClock:
    """A clock that moves only when a test moves it. Pass it wherever the
    code takes a ``clock`` callable."""

    def __init__(self, now: float = 0.0):
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def fake_pg(id_hex: str, bundle_specs: Iterable[Dict[str, float]] = ()) -> Any:
    """A placement-group stand-in with the two fields the actor-only backend
    reads: ``id.hex()`` and ``bundle_specs``."""
    return SimpleNamespace(
        id=SimpleNamespace(hex=lambda: id_hex), bundle_specs=list(bundle_specs)
    )


class FirstFitPlacement:
    """A ledger placement (``LedgerPlacement``) for tests, with no placement
    views. Upscales pack first-fit on the op's schedulable nodes, least
    contended first. Nodes rank by id. A downscale takes the op's actors
    on nodes a short op could use first, then by node id; an op that lists
    no actors sheds from a stand-in node, "n0"."""

    def __init__(self, snapshot):
        self._snapshot = snapshot

    def place_upscale(self, op, *, free, num_new, num_to_reclaim):
        schedulable = self._snapshot.schedulable_nodes_by_op.get(op, frozenset())
        pressure = self._snapshot.contention_by_node
        nodes = sorted(
            (node_id for node_id in free if node_id in schedulable),
            key=lambda node_id: (pressure.get(node_id, 0), node_id),
        )
        per_actor = op.actor_pool.per_actor_resource_usage()
        return pack_actors(free=free, slots=nodes, per_actor=per_actor, count=num_new)

    def rank_nodes(self, op, nodes):
        return sorted(nodes)

    def place_downscale(self, op, *, count, short_ops):
        favored = set().union(*(short.nodes_to_free for short in short_ops))
        serving = {
            node_id: sum(
                n for status, n in counts.items() if status is not ActorStatus.DRAINING
            )
            for node_id, counts in op.actor_counts_by_node().items()
        }
        if not serving:
            return DownscalePick(["n0"] * count, [])
        nodes = []
        for node_id in sorted(serving, key=lambda n: (n not in favored, n)):
            nodes.extend([node_id] * min(serving[node_id], count - len(nodes)))
        return DownscalePick(nodes, [])


def first_fit_ledger(snapshot, **kwargs) -> ConstraintAwareCapacityLedger:
    """A ledger that places with ``FirstFitPlacement``."""
    return ConstraintAwareCapacityLedger(
        snapshot, placement=FirstFitPlacement(snapshot), **kwargs
    )
