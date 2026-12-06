from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from ray.autoscaler.v2.instance_manager.node_provider import (
    CloudInstance,
    CloudInstanceId,
)
from ray.autoscaler.v2.schema import NodeType
from ray.core.generated.instance_manager_pb2 import Instance, NodeKind

# Exhaustive partition of every non-UNKNOWN Instance.InstanceStatus used by
# multi-host replica reconciliation and scheduling. Every state belongs to
# exactly one bucket:
#   TERMINAL | UNALLOCATED | BOOTING | {RAY_RUNNING} | DRAINING | TEARDOWN.
TERMINAL_INSTANCE_STATUSES = frozenset(
    {
        Instance.TERMINATED,
        Instance.ALLOCATION_FAILED,
    }
)
UNALLOCATED_INSTANCE_STATUSES = frozenset(
    {
        Instance.QUEUED,
        Instance.REQUESTED,
    }
)
BOOTING_INSTANCE_STATUSES = frozenset(
    {
        Instance.ALLOCATED,
        Instance.RAY_INSTALLING,
    }
)
DRAINING_INSTANCE_STATUSES = frozenset(
    {
        Instance.RAY_STOP_REQUESTED,
        Instance.RAY_STOPPING,
    }
)
TEARDOWN_INSTANCE_STATUSES = frozenset(
    {
        Instance.ALLOCATION_TIMEOUT,
        Instance.RAY_INSTALL_FAILED,
        Instance.RAY_STOPPED,
        Instance.TERMINATING,
        Instance.TERMINATION_FAILED,
    }
)
ACTIVE_CID_STATUSES = (
    BOOTING_INSTANCE_STATUSES
    | {Instance.RAY_RUNNING}
    | DRAINING_INSTANCE_STATUSES
    | {Instance.TERMINATING}
)
LIVE_CID_STATUSES = BOOTING_INSTANCE_STATUSES | {Instance.RAY_RUNNING}
_OCCUPYING_CLOUD_STATUSES = LIVE_CID_STATUSES | DRAINING_INSTANCE_STATUSES
_TEARDOWN_HISTORY_STATUSES = frozenset(
    {
        Instance.TERMINATING,
        Instance.TERMINATION_FAILED,
        Instance.ALLOCATION_TIMEOUT,
        Instance.RAY_INSTALL_FAILED,
        Instance.RAY_STOPPING,
    }
)


@dataclass
class _ReplicaViewBuildState:
    """Transient per-build accumulators used while projecting IM rows."""

    active_nt_cids: Set[Tuple[NodeType, CloudInstanceId]] = field(default_factory=set)
    live_term_rows_by_rep_lid: Dict[
        Tuple[Tuple[NodeType, str], str], List[Instance]
    ] = field(default_factory=lambda: defaultdict(list))
    missing_rows_by_lid: Dict[Tuple[NodeType, str], List[Instance]] = field(
        default_factory=lambda: defaultdict(list)
    )
    teardown_reps: Set[Tuple[NodeType, str]] = field(default_factory=set)
    rep_occupying_cids: Dict[Tuple[NodeType, str], Set[str]] = field(
        default_factory=lambda: defaultdict(set)
    )


@dataclass
class MultiHostReplicaView:
    """Canonical multi-host replica state projection shared across allocation,
    scaling clamps, partial-replica drain filtering, instance termination, and
    V2 resource scheduling."""

    active_cids: Set[CloudInstanceId] = field(default_factory=set)
    live_cids: Set[Tuple[NodeType, CloudInstanceId]] = field(default_factory=set)
    rep_assigned_cids: Dict[Tuple[NodeType, str], Set[str]] = field(
        default_factory=dict
    )
    rep_lids: Dict[Tuple[NodeType, str], Set[str]] = field(default_factory=dict)
    rep_bound_cids_by_lid: Dict[Tuple[Tuple[NodeType, str], str], Set[str]] = field(
        default_factory=dict
    )
    non_fillable_reps: Set[Tuple[NodeType, str]] = field(default_factory=set)
    rep_occupying: Dict[Tuple[NodeType, str], int] = field(default_factory=dict)
    draining_reps: Set[Tuple[NodeType, str]] = field(default_factory=set)
    ray_running_reps: Set[Tuple[NodeType, str]] = field(default_factory=set)
    claimed_reps_by_lid: Dict[Tuple[NodeType, str], Set[str]] = field(
        default_factory=dict
    )
    requested_by_lid: Dict[Tuple[NodeType, str], int] = field(default_factory=dict)
    vanished_cids_by_lid: Dict[Tuple[NodeType, str], Set[str]] = field(
        default_factory=dict
    )
    torn_down_lids: Set[Tuple[NodeType, str]] = field(default_factory=set)
    unlabeled_occupying_cids: Dict[NodeType, Set[CloudInstanceId]] = field(
        default_factory=dict
    )

    def owed_batch_slots(self, nt: NodeType, rid: str, lid: str, size: int) -> int:
        """Unallocated pods that batch `lid` still owes live replica `(nt, rid)`."""
        rk = (nt, rid)
        if (
            not rid
            or not lid
            or rk in self.non_fillable_reps
            or (nt, lid) in self.torn_down_lids
        ):
            return 0
        bound = self.rep_bound_cids_by_lid.get((rk, lid))
        if not bound:
            return 0
        return min(
            max(0, size - len(self.rep_assigned_cids.get(rk, ()))),
            max(0, size - len(bound)),
        )

    def consume_requested_slot(self, nt: NodeType, lid: str) -> None:
        """Decrement one pending REQUESTED slot for batch `(nt, lid)`."""
        key = (nt, lid)
        self.requested_by_lid[key] = max(0, self.requested_by_lid.get(key, 0) - 1)

    def claim_replica_slot(
        self,
        nt: NodeType,
        rid: str,
        lid: str,
        cid: CloudInstanceId,
    ) -> None:
        """Bind allocated pod `cid` in replica `(nt, rid)` to batch `lid`."""
        rk = (nt, rid)
        self.rep_assigned_cids.setdefault(rk, set()).add(cid)
        if lid:
            self.rep_lids.setdefault(rk, set()).add(lid)
            vanished = self.vanished_cids_by_lid.pop((nt, lid), None)
            bound = self.rep_bound_cids_by_lid.setdefault((rk, lid), set())
            if vanished:
                bound.update(vanished)
            bound.add(cid)
            self.claimed_reps_by_lid.setdefault((nt, lid), set()).add(rid)

    def is_partial_vanished_batch(self, nt: NodeType, lid: str, size: int) -> bool:
        """Return True if batch `(nt, lid)` lost pods mid-boot and has fewer
        than `size` REQUESTED slots remaining without a live claimed replica."""
        key = (nt, lid)
        return (
            not self.claimed_reps_by_lid.get(key)
            and bool(self.vanished_cids_by_lid.get(key))
            and self.requested_by_lid.get(key, 0) < size
        )

    def is_surplus_batch(self, nt: NodeType, lid: str, size: int) -> bool:
        """Return True if batch `(nt, lid)` only has surplus REQUESTED slots
        leftover after filling its live claimed replica(s)."""
        key = (nt, lid)
        claimed_rids = self.claimed_reps_by_lid.get(key, ())
        return (
            bool(claimed_rids)
            and self.requested_by_lid.get(key, 0) < size
            and all(
                (nt, r) not in self.non_fillable_reps
                and self.owed_batch_slots(nt, r, lid, size) == 0
                for r in claimed_rids
            )
        )

    def has_pending_backfill_for_replica(
        self, nt: NodeType, rid: str, size: int
    ) -> bool:
        """Return True if any live batch still has REQUESTED pods owed to `(nt, rid)`."""
        rk = (nt, rid)
        if rk in self.non_fillable_reps:
            return False
        return any(
            self.requested_by_lid.get((nt, lid), 0) > 0
            and self.owed_batch_slots(nt, rid, lid, size) > 0
            for lid in self.rep_lids.get(rk, ())
        )

    def unclaimed_replicas_by_lid(
        self, replica_sizes: Dict[NodeType, int]
    ) -> Dict[NodeType, Dict[str, int]]:
        """Count whole unclaimed in-flight replicas per `(node_type, launch_request_id)`."""
        result: Dict[NodeType, Dict[str, int]] = {nt: {} for nt in replica_sizes}
        for (nt, lid), req_cnt in self.requested_by_lid.items():
            if req_cnt <= 0 or not lid:
                continue
            if (nt, lid) in self.torn_down_lids:
                continue
            if self.claimed_reps_by_lid.get((nt, lid)):
                continue
            size = replica_sizes[nt]
            vanished = len(self.vanished_cids_by_lid.get((nt, lid), ()))
            reps = (req_cnt + vanished) // size
            if reps > 0:
                result[nt][lid] = reps
        return result

    def pop_matching_candidate(
        self,
        nt: NodeType,
        lid: str,
        size: int,
        candidates: List[CloudInstance],
        remaining_failures: int = 0,
    ) -> Optional[CloudInstance]:
        """Pop and bind the best unassigned cloud pod for `(nt, lid)`."""
        match_idx = None
        avail_req = max(
            0,
            self.requested_by_lid.get((nt, lid), 0) - remaining_failures,
        )
        # 1. Finish an incomplete live replica already bound to this batch.
        for idx in range(len(candidates) - 1, -1, -1):
            rid = candidates[idx].replica_id
            if rid and self.owed_batch_slots(nt, rid, lid, size) > 0:
                match_idx = idx
                break
        # 2. Claim a fresh replica if this batch's unclaimed, non-failing
        # REQUESTED + mid-boot vanished slots cover a full replica beyond
        # open debt on already-claimed live replicas.
        if match_idx is None:
            claimed_rids = self.claimed_reps_by_lid.get((nt, lid), ())
            open_live_slots = sum(
                self.owed_batch_slots(nt, r, lid, size) for r in claimed_rids
            )
            vanished_slots = (
                len(self.vanished_cids_by_lid.get((nt, lid), ()))
                if not claimed_rids
                else 0
            )
            if avail_req + vanished_slots - open_live_slots >= size:
                cand_counts: Dict[str, int] = defaultdict(int)
                for c in candidates:
                    if (
                        c.replica_id
                        and (nt, c.replica_id) not in self.rep_assigned_cids
                    ):
                        cand_counts[c.replica_id] += 1
                fallback_idx = None
                for idx in range(len(candidates) - 1, -1, -1):
                    rid = candidates[idx].replica_id
                    if rid and (nt, rid) not in self.rep_assigned_cids:
                        if cand_counts[rid] >= avail_req:
                            match_idx = idx
                            break
                        if fallback_idx is None:
                            fallback_idx = idx
                if match_idx is None:
                    match_idx = fallback_idx
        # 3. Fallback for providers without replica_id metadata.
        if (
            match_idx is None
            and not self.claimed_reps_by_lid.get((nt, lid))
            and avail_req > 0
        ):
            for idx in range(len(candidates) - 1, -1, -1):
                if not candidates[idx].replica_id:
                    match_idx = idx
                    break
        if match_idx is None:
            return None
        matched = candidates.pop(match_idx)
        self.consume_requested_slot(nt, lid)
        if matched.replica_id:
            self.claim_replica_slot(
                nt, matched.replica_id, lid, matched.cloud_instance_id
            )
        return matched

    def uncovered_replica_slots_by_type(
        self, replica_sizes: Dict[NodeType, int]
    ) -> Dict[NodeType, int]:
        """Count phantom replica slots (degraded/draining replica gaps not covered
        by owed REQUESTED backfills, plus mid-boot vanished batch slots) per type."""
        uncovered: Dict[NodeType, int] = defaultdict(int)
        requested_by_lid: Dict[Tuple[NodeType, str], int] = defaultdict(
            int, self.requested_by_lid
        )
        for rk in sorted(
            self.rep_occupying,
            key=lambda r: (
                0
                if self.has_pending_backfill_for_replica(
                    r[0], r[1], replica_sizes[r[0]]
                )
                else 1,
                r,
            ),
        ):
            nt, rid = rk
            size = replica_sizes[nt]
            occ = self.rep_occupying[rk]
            if occ >= size:
                continue
            covered = 0
            if rk not in self.non_fillable_reps:
                missing_unassigned = max(
                    0, size - len(self.rep_assigned_cids.get(rk, ()))
                )
                for lid in sorted(self.rep_lids.get(rk, ())):
                    owed = self.owed_batch_slots(nt, rid, lid, size)
                    take = min(
                        missing_unassigned - covered,
                        owed,
                        requested_by_lid[(nt, lid)],
                    )
                    requested_by_lid[(nt, lid)] -= take
                    covered += take
            extra_gap = max(0, size - occ - covered)
            if extra_gap > 0:
                uncovered[nt] += extra_gap

        for (nt, lid), vanished_cids in self.vanished_cids_by_lid.items():
            if self.requested_by_lid.get((nt, lid), 0) > 0 and vanished_cids:
                uncovered[nt] += len(vanished_cids)

        return dict(uncovered)

    def unlabeled_backfill_gap(
        self, nt: NodeType, size: int, extra_queued: int = 0
    ) -> int:
        """Missing pods needed to round existing unlabeled pods of `nt` up to `size`."""
        unlabeled = self.unlabeled_occupying_cids.get(nt)
        if not unlabeled or size <= 1:
            return 0
        unclaimed_req = sum(
            cnt
            for (t, lid), cnt in self.requested_by_lid.items()
            if t == nt
            and cnt > 0
            and (t, lid) not in self.torn_down_lids
            and not self.claimed_reps_by_lid.get((t, lid))
        )
        return (-(len(unlabeled) + unclaimed_req + extra_queued)) % size

    @classmethod
    def build(
        cls,
        im_instances: List[Instance],
        cloud_instances: Dict[CloudInstanceId, CloudInstance],
        replica_sizes: Dict[NodeType, int],
        status_overrides: Optional[Dict[str, "Instance.InstanceStatus"]] = None,
    ) -> "MultiHostReplicaView":
        """Project per-instance IM rows and cloud replica IDs into one canonical view."""
        view = cls()
        overrides = status_overrides or {}
        state = _ReplicaViewBuildState(
            active_nt_cids=view._index_cloud_ids(im_instances, overrides)
        )
        if not replica_sizes:
            return view

        for inst in im_instances:
            if (
                inst.node_kind == NodeKind.HEAD
                or inst.instance_type not in replica_sizes
            ):
                continue
            st = overrides.get(inst.instance_id, inst.status)
            if not inst.cloud_instance_id:
                if st == Instance.REQUESTED:
                    req_key = (inst.instance_type, inst.launch_request_id or "")
                    view.requested_by_lid[req_key] = (
                        view.requested_by_lid.get(req_key, 0) + 1
                    )
                continue

            c_inst = _match_worker_cloud_instance(
                inst, cloud_instances.get(inst.cloud_instance_id)
            )
            rid = c_inst.replica_id if c_inst is not None and c_inst.replica_id else ""
            if st in TERMINAL_INSTANCE_STATUSES:
                view._record_terminal_row(inst, rid, c_inst is not None, state)
            else:
                view._record_live_row(inst, st, rid, c_inst, state)

        view._propagate_live_teardowns(state)
        view._reattach_live_terminal_rows(state)
        view._reattach_missing_rows(state, replica_sizes)
        return view

    def _index_cloud_ids(
        self,
        im_instances: List[Instance],
        overrides: Dict[str, "Instance.InstanceStatus"],
    ) -> Set[Tuple[NodeType, CloudInstanceId]]:
        active_nt_cids: Set[Tuple[NodeType, CloudInstanceId]] = set()
        for inst in im_instances:
            st = overrides.get(inst.instance_id, inst.status)
            if not inst.cloud_instance_id:
                continue
            if st in ACTIVE_CID_STATUSES:
                self.active_cids.add(inst.cloud_instance_id)
                active_nt_cids.add((inst.instance_type, inst.cloud_instance_id))
            if st in LIVE_CID_STATUSES:
                self.live_cids.add((inst.instance_type, inst.cloud_instance_id))
        return active_nt_cids

    def _record_terminal_row(
        self,
        inst: Instance,
        rid: str,
        has_c_inst: bool,
        state: _ReplicaViewBuildState,
    ) -> None:
        nt = inst.instance_type
        lid = inst.launch_request_id
        if not lid:
            return
        if _has_teardown_history(inst):
            self.torn_down_lids.add((nt, lid))
        if not has_c_inst:
            state.missing_rows_by_lid[(nt, lid)].append(inst)
        elif rid:
            state.live_term_rows_by_rep_lid[((nt, rid), lid)].append(inst)

    def _record_live_row(
        self,
        inst: Instance,
        st: "Instance.InstanceStatus",
        rid: str,
        c_inst: Optional[CloudInstance],
        state: _ReplicaViewBuildState,
    ) -> None:
        nt = inst.instance_type
        lid = inst.launch_request_id
        is_shadowed_stopped = _is_shadowed_stopped(
            nt, st, inst.cloud_instance_id, state.active_nt_cids
        )
        in_teardown = not is_shadowed_stopped and st in (
            TEARDOWN_INSTANCE_STATUSES | {Instance.RAY_STOPPING}
        )
        if lid and in_teardown:
            self.torn_down_lids.add((nt, lid))

        if c_inst is None:
            if lid and not is_shadowed_stopped:
                state.missing_rows_by_lid[(nt, lid)].append(inst)
            return

        if not rid:
            if not is_shadowed_stopped and st in _OCCUPYING_CLOUD_STATUSES:
                self.unlabeled_occupying_cids.setdefault(nt, set()).add(
                    inst.cloud_instance_id
                )
            return

        rk = (nt, rid)
        if lid:
            self.claimed_reps_by_lid.setdefault((nt, lid), set()).add(rid)
            self.rep_bound_cids_by_lid.setdefault((rk, lid), set()).add(
                inst.cloud_instance_id
            )
            self.rep_lids.setdefault(rk, set()).add(lid)

        # Ignore stale RAY_STOPPED rows shadowed by an active IM row on the
        # same cloud instance (e.g. after a raylet restart).
        if is_shadowed_stopped:
            return

        if in_teardown:
            state.teardown_reps.add(rk)
        if st in DRAINING_INSTANCE_STATUSES | TEARDOWN_INSTANCE_STATUSES:
            self.non_fillable_reps.add(rk)

        self.rep_assigned_cids.setdefault(rk, set()).add(inst.cloud_instance_id)
        if st in _OCCUPYING_CLOUD_STATUSES:
            state.rep_occupying_cids[rk].add(inst.cloud_instance_id)
            self.rep_occupying[rk] = len(state.rep_occupying_cids[rk])
        if st in DRAINING_INSTANCE_STATUSES:
            self.draining_reps.add(rk)
            self.ray_running_reps.add(rk)
        elif st == Instance.RAY_RUNNING:
            self.ray_running_reps.add(rk)

    def _reattach_live_terminal_rows(self, state: _ReplicaViewBuildState) -> None:
        # Reattach terminal rows whose cloud pod is still present on a live
        # replica bound to the same launch batch (e.g. a torn-down pod not yet
        # removed from cloud_instances).
        for (rk, lid), rows in state.live_term_rows_by_rep_lid.items():
            if rk in self.rep_assigned_cids and lid in self.rep_lids.get(rk, ()):
                term_cids = {r.cloud_instance_id for r in rows}
                self.rep_bound_cids_by_lid.setdefault((rk, lid), set()).update(
                    term_cids
                )

    def _propagate_live_teardowns(self, state: _ReplicaViewBuildState) -> None:
        # Propagate teardown of any live pod on a replica to all launch batches
        # bound to that replica so sibling REQUESTED slots fail instead of
        # leaking.
        for rk in state.teardown_reps:
            for bound_lid in self.rep_lids.get(rk, ()):
                self.torn_down_lids.add((rk[0], bound_lid))

    def _reattach_missing_rows(
        self,
        state: _ReplicaViewBuildState,
        replica_sizes: Dict[NodeType, int],
    ) -> None:
        # Reattach pods that disappeared from cloud_instances to their
        # per-replica launch batch: onto its live replica if any pod remains
        # alive, or into vanished_cids_by_lid if all bound pods of a
        # non-torn-down batch vanished mid-boot before all `size` slots
        # allocated.
        for (nt, lid), rows in state.missing_rows_by_lid.items():
            missing_cids = {r.cloud_instance_id for r in rows}
            is_td = (nt, lid) in self.torn_down_lids
            claimed_rids = self.claimed_reps_by_lid.get((nt, lid), set())
            if claimed_rids:
                for rid in claimed_rids:
                    rk = (nt, rid)
                    self.rep_bound_cids_by_lid.setdefault((rk, lid), set()).update(
                        missing_cids
                    )
            elif (
                not is_td
                and self.requested_by_lid.get((nt, lid), 0) > 0
                and len(missing_cids) < replica_sizes[nt]
            ):
                self.vanished_cids_by_lid.setdefault((nt, lid), set()).update(
                    missing_cids
                )


def _is_shadowed_stopped(
    nt: NodeType,
    status: "Instance.InstanceStatus",
    cloud_instance_id: Optional[str],
    active_nt_cids: Set[Tuple[NodeType, str]],
) -> bool:
    """Return True if a RAY_STOPPED row is shadowed by an active row on the same pod."""
    return (
        status == Instance.RAY_STOPPED
        and bool(cloud_instance_id)
        and (nt, cloud_instance_id) in active_nt_cids
    )


class ReplicaViewCache:
    """Tick-scoped cache for read-only `MultiHostReplicaView` projections.

    Keyed by InstanceManager storage version so consecutive read-only phases
    reuse one projection without scanning IM rows repeatedly.
    """

    def __init__(
        self,
        cloud_instances: Dict[CloudInstanceId, CloudInstance],
        replica_sizes: Dict[NodeType, int],
    ):
        self._cloud_instances = cloud_instances
        self._replica_sizes = replica_sizes
        self._version: Optional[int] = None
        self._view: Optional[MultiHostReplicaView] = None

    def get(
        self,
        im_instances: List[Instance],
        version: int,
    ) -> MultiHostReplicaView:
        if self._view is None or self._version != version:
            self._view = MultiHostReplicaView.build(
                im_instances, self._cloud_instances, self._replica_sizes
            )
            self._version = version
        return self._view


def _match_worker_cloud_instance(
    im_instance: Optional[Instance],
    cloud_instance: Optional[CloudInstance],
) -> Optional[CloudInstance]:
    """Return `cloud_instance` if it belongs to worker `im_instance`."""
    if (
        im_instance is None
        or cloud_instance is None
        or im_instance.node_kind == NodeKind.HEAD
        or cloud_instance.node_kind == NodeKind.HEAD
    ):
        return None
    if cloud_instance.node_type and (
        cloud_instance.node_type != im_instance.instance_type
    ):
        return None
    return cloud_instance


def get_worker_replica_id(
    im_instance: Optional[Instance],
    cloud_instance: Optional[CloudInstance],
) -> Optional[str]:
    """Return the cloud replica ID for a matching worker instance, if any."""
    matched = _match_worker_cloud_instance(im_instance, cloud_instance)
    return matched.replica_id if matched is not None and matched.replica_id else None


def get_replica_key(
    inst: Optional[Instance],
    cloud_instances: Dict[CloudInstanceId, CloudInstance],
    replica_sizes: Dict[NodeType, int],
) -> Optional[Tuple[NodeType, str]]:
    """Return `(instance_type, replica_id)` for a labeled multi-worker instance."""
    if (
        inst is None
        or not inst.cloud_instance_id
        or inst.instance_type not in replica_sizes
    ):
        return None
    rid = get_worker_replica_id(inst, cloud_instances.get(inst.cloud_instance_id))
    return (inst.instance_type, rid) if rid else None


def _has_teardown_history(inst: Instance) -> bool:
    """Return True if an IM record ever entered a teardown status."""
    return any(
        h.instance_status in _TEARDOWN_HISTORY_STATUSES for h in inst.status_history
    )
