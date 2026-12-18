"""The per-tick facts the sizing policy decides on."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, AbstractSet, Optional

from ray.data._internal.experimental.execution.sizer.capacity_ledger import (
    ConstraintAwareCapacityLedger,
    LedgerPlacement,
)
from ray.data._internal.experimental.execution.sizer.op_profile import OpProfiles
from ray.data._internal.experimental.execution.sizer.policy.states import SizerPhase

if TYPE_CHECKING:
    from ray.data._internal.execution.streaming_executor_state import Topology
    from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
        ExperimentalActorPoolMapOperator as EAPMO,
    )
    from ray.data._internal.experimental.execution.sizer.bottleneck_observer import (
        Snapshot,
    )
    from ray.data._internal.experimental.execution.sizer.models import (
        ClusterStateSnapshot,
    )


@dataclass
class DecisionContext:
    """One tick's inputs for the sizing policy.

    Every upscale spends free capacity through ``capacity``, the tick's one
    ledger, and every blocked downscale makes room through it.
    """

    topology: "Topology"
    phase: SizerPhase
    capacity: ConstraintAwareCapacityLedger
    apmo_profiles: OpProfiles
    # The cluster this tick: warmup limits, the op order, allocation changes.
    snapshot: "ClusterStateSnapshot"
    # The sizer's clock this tick; a downscale's cooldown starts from it.
    now: float
    # This tick's bottleneck snapshot, or None before it has a full window.
    bottleneck_snapshot: Optional["Snapshot[EAPMO]"] = None
    # Ops whose actors this tick evicts off nodes being taken from the
    # allocation. The policy doesn't size them this tick.
    evicted_ops: AbstractSet["EAPMO"] = frozenset()

    @classmethod
    def from_snapshot(
        cls,
        *,
        snapshot: "ClusterStateSnapshot",
        topology: "Topology",
        phase: SizerPhase,
        apmo_profiles: OpProfiles,
        now: float,
        bottleneck_snapshot: Optional["Snapshot[EAPMO]"],
        placement: LedgerPlacement,
        evicted_ops: AbstractSet["EAPMO"] = frozenset(),
    ) -> "DecisionContext":
        """This tick's context over ``snapshot`` plus the sizer's own state,
        with a fresh ledger over the snapshot's free capacity that places its
        decisions with ``placement``. ``evicted_ops`` are left unsized."""
        return cls(
            topology=topology,
            phase=phase,
            capacity=ConstraintAwareCapacityLedger(
                snapshot,
                placement=placement,
                pg_ops=frozenset(apmo_profiles.pg_ops),
            ),
            apmo_profiles=apmo_profiles,
            snapshot=snapshot,
            now=now,
            bottleneck_snapshot=bottleneck_snapshot,
            evicted_ops=frozenset(evicted_ops),
        )
