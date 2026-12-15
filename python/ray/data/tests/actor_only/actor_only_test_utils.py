"""Fakes that several actor-only backend test files share."""

from types import SimpleNamespace
from typing import Any, Dict, Iterable

from ray.data._internal.experimental.execution.sizer.actor_placement_strategy import (
    pack_actors,
)
from ray.data._internal.experimental.execution.sizer.capacity_ledger import (
    ConstraintAwareCapacityLedger,
)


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


def first_fit_ledger(snapshot, **kwargs) -> ConstraintAwareCapacityLedger:
    """A ledger that places non-PG upscales first-fit on the op's schedulable
    nodes, least contended first, so a test needs no placement views."""

    def place_upscale(op, free, num_new, num_to_reclaim):
        schedulable = snapshot.schedulable_nodes_by_op.get(op, frozenset())
        pressure = snapshot.contention_by_node
        nodes = sorted(
            (node_id for node_id in free if node_id in schedulable),
            key=lambda node_id: (pressure.get(node_id, 0), node_id),
        )
        per_actor = op.actor_pool.per_actor_resource_usage()
        return pack_actors(free=free, slots=nodes, per_actor=per_actor, count=num_new)

    return ConstraintAwareCapacityLedger(
        snapshot, place_upscale=place_upscale, **kwargs
    )
