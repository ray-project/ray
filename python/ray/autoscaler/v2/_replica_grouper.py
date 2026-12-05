from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Callable, Dict, Iterable, List, Optional, Set, Tuple

from ray.autoscaler.v2.instance_manager.config import NodeTypeConfig
from ray.autoscaler.v2.instance_manager.replica_view import (
    BOOTING_INSTANCE_STATUSES,
    UNALLOCATED_INSTANCE_STATUSES,
    MultiHostReplicaView,
)
from ray.autoscaler.v2.schema import (
    NodeType,
    ResourceRequestSource,
    SchedulingNodeStatus,
)
from ray.core.generated.instance_manager_pb2 import Instance

if TYPE_CHECKING:
    from ray.autoscaler.v2.scheduler import SchedulingNode

_IN_FLIGHT_PENDING_STATUSES = BOOTING_INSTANCE_STATUSES | frozenset(
    {Instance.REQUESTED}
)
_PENDING_OR_QUEUED_STATUSES = BOOTING_INSTANCE_STATUSES | UNALLOCATED_INSTANCE_STATUSES


def _has_cloud_instance(node: SchedulingNode) -> bool:
    """Whether a pending node already owns a cloud instance (ALLOCATED/RAY_INSTALLING)."""
    return node.im_instance_status in BOOTING_INSTANCE_STATUSES


def _is_booting_pending(node: SchedulingNode) -> bool:
    """Whether a pending node is in-flight or booting on the cloud provider."""
    return node.im_instance_status in _IN_FLIGHT_PENDING_STATUSES


def _is_pending_or_queued(node: SchedulingNode) -> bool:
    """Whether a node is queued or booting prior to running Ray."""
    return node.im_instance_status in _PENDING_OR_QUEUED_STATUSES


def _is_node_pinned(
    node: SchedulingNode,
    pinned_domains: Dict[str, Set[str]],
    dom_key: Optional[str] = None,
) -> bool:
    for label_key, pinned_vals in pinned_domains.items():
        if node.labels.get(label_key) in pinned_vals:
            return True
        if dom_key and label_key == dom_key and node.replica_id in pinned_vals:
            return True
    return False


def _is_replica_pinned(
    r_nodes: Iterable[SchedulingNode],
    pinned_domains: Dict[str, Set[str]],
    dom_key: Optional[str] = None,
) -> bool:
    return bool(pinned_domains) and any(
        _is_node_pinned(m, pinned_domains, dom_key) for m in r_nodes
    )


def _shared_pinned_pairs(
    target_nodes: Iterable[SchedulingNode],
    cfg: Optional[NodeTypeConfig],
    pinned_domains: Dict[str, Set[str]],
) -> Set[Tuple[str, str]]:
    """Return pinned `(label_key, label_val)` pairs shared by `target_nodes`,
    excluding `cfg`'s own exclusive domain key."""
    if not pinned_domains:
        return set()
    dom_key = cfg.domain_label_key if cfg is not None else None
    pairs: Set[Tuple[str, str]] = set()
    for key, pinned_vals in pinned_domains.items():
        if dom_key and key == dom_key:
            continue
        for m in target_nodes:
            val = m.labels.get(key)
            if val in pinned_vals:
                pairs.add((key, val))
    return pairs


def _has_head_resource(node: SchedulingNode, head_keys: Iterable[str]) -> bool:
    return any(node.total_resources.get(hk, 0) > 0 for hk in head_keys)


def _assign_node_replica_slot(
    node: SchedulingNode,
    cfg: NodeTypeConfig,
    replica_id: str,
    host_index: int,
    domain_val: Optional[str] = None,
    shared_runtime_labels: Optional[Dict[str, str]] = None,
    suppressed_runtime_keys: Optional[Set[str]] = None,
) -> None:
    """Assign `replica_id`, slot/domain/runtime labels, and head resources."""
    node.replica_id = replica_id
    rc = cfg.replica_config
    assert rc is not None
    suppressed = suppressed_runtime_keys or ()
    if (
        rc.domain_label_key
        and not cfg.labels.get(rc.domain_label_key)
        and rc.domain_label_key not in suppressed
    ):
        node.labels[rc.domain_label_key] = (
            domain_val if domain_val is not None else replica_id
        )
    if (
        rc.worker_index_label_key
        and not cfg.labels.get(rc.worker_index_label_key)
        and rc.worker_index_label_key not in suppressed
    ):
        node.labels[rc.worker_index_label_key] = str(host_index)
    if shared_runtime_labels and node.status != SchedulingNodeStatus.TO_LAUNCH:
        for key, val in shared_runtime_labels.items():
            if not node.labels.get(key):
                node.labels[key] = val
    if host_index != 0:
        node.strip_resources(rc.head_resources)


@dataclass
class _Replica:
    """In-memory multi-worker replica assembled during scheduling setup."""

    rid: str
    domain: Optional[str] = None
    members: List[SchedulingNode] = field(default_factory=list)
    lids: Set[str] = field(default_factory=set)
    shared_runtime_labels: Dict[str, str] = field(default_factory=dict)
    allow_multi_replica: bool = False
    is_provider: bool = False


def _compute_suppressed_runtime_keys(
    cfg: NodeTypeConfig, full_running_groups: Iterable[List[SchedulingNode]]
) -> Set[str]:
    """Suppress simulating runtime labels when live full replicas omit them.

    Prevents pending or TO_LAUNCH nodes from advertising phantom runtime labels that
    real workers never report (which would cause false label matches and missed launches).
    """
    groups = list(full_running_groups)
    if not groups:
        return set()
    rc = cfg.replica_config
    expected = {
        k
        for k in (
            *cfg.runtime_label_keys,
            *((rc.domain_label_key, rc.worker_index_label_key) if rc else ()),
        )
        if k and not cfg.labels.get(k)
    }
    return {
        k for k in expected if not any(m.labels.get(k) for grp in groups for m in grp)
    }


def _slot_plan_for(
    cfg: NodeTypeConfig, members: List[SchedulingNode], add_count: int
) -> List[int]:
    """Return planned host slots for placing `add_count` nodes into `members`.

    Slot 0 (head) is returned last so partial replicas do not expose head resources
    until all non-head slots are materialized.
    """
    rc = cfg.replica_config
    assert rc is not None
    size = rc.workers_per_replica
    wid_key = rc.worker_index_label_key
    head_keys = set(rc.head_resources)
    total_target = len(members) + add_count
    target_reps = (total_target + size - 1) // size
    target_heads = total_target // size
    wid_counts: Counter = Counter(
        m.labels.get(wid_key) for m in members if wid_key and m.labels.get(wid_key)
    )
    if head_keys:
        existing_zero = sum(1 for m in members if _has_head_resource(m, head_keys))
    else:
        existing_zero = wid_counts["0"]
    zero_slots = min(add_count, max(0, target_heads - existing_zero))
    non_head_count = add_count - zero_slots
    non_head_slots: List[int] = []
    # Pass 1 fills each non-head index up to `target_reps`; Pass 2 absorbs any
    # overflow when existing members already carry duplicate worker indices.
    fallback_cap = max(wid_counts.values(), default=0) + non_head_count
    for cap in (target_reps, fallback_cap):
        for h in range(1, size):
            deficit = min(
                non_head_count - len(non_head_slots),
                max(0, cap - wid_counts[str(h)]),
            )
            if deficit > 0:
                non_head_slots.extend([h] * deficit)
                wid_counts[str(h)] += deficit
    return non_head_slots + [0] * zero_slots


def _assign_planned_slots(
    nodes: List[SchedulingNode],
    cfg: NodeTypeConfig,
    members: List[SchedulingNode],
    rid: str,
    domain_val: Optional[str] = None,
    shared_runtime_labels: Optional[Dict[str, str]] = None,
    suppressed_runtime_keys: Optional[Set[str]] = None,
) -> None:
    """Assign planned replica slots and head resources across `nodes`."""
    slots = _slot_plan_for(cfg, members, len(nodes))
    for node, h in zip(nodes, slots):
        _assign_node_replica_slot(
            node,
            cfg,
            rid,
            h,
            domain_val=domain_val,
            shared_runtime_labels=shared_runtime_labels,
            suppressed_runtime_keys=suppressed_runtime_keys,
        )


class _ReplicaGrouper:
    """Groups running and pending worker nodes of one multi-worker node type."""

    def __init__(
        self,
        node_type: NodeType,
        cfg: NodeTypeConfig,
        type_nodes: List[SchedulingNode],
        *,
        replica_view: MultiHostReplicaView,
        draining_domains: Set[str],
        new_pending_domain_fn: Callable[[str], str],
        effective_idle_timeout_s: Optional[float],
        sort_key_fn: Callable[[SchedulingNode], Tuple],
        pinned_domains: Optional[Dict[str, Set[str]]] = None,
    ):
        self._new_pending_domain = new_pending_domain_fn
        self._effective_idle_timeout_s = effective_idle_timeout_s
        self._sort_key_fn = sort_key_fn
        self.pinned_domains: Dict[str, Set[str]] = pinned_domains or {}
        self.node_type = node_type
        self.cfg = cfg
        assert cfg.replica_config is not None
        self.rc = cfg.replica_config
        self.size = self.rc.workers_per_replica
        self.dom_key = self.rc.domain_label_key
        self.wid_key = self.rc.worker_index_label_key
        self.head_keys = set(self.rc.head_resources)
        self.type_nodes = type_nodes
        self.replicas: Dict[str, _Replica] = {}
        self.suppressed_runtime_keys: Set[str] = set()
        self.view = replica_view
        self.draining_prov_reps = {
            rid for nt, rid in self.view.non_fillable_reps if nt == node_type
        }
        self.torn_down_lids = {
            lid for nt, lid in self.view.torn_down_lids if nt == node_type
        } | {
            lid
            for (nt, rid), lids in self.view.rep_lids.items()
            if nt == node_type and (nt, rid) in self.view.non_fillable_reps
            for lid in lids
        }
        self.draining_doms = set(draining_domains)

    def _sort_by_termination(self, nodes: List[SchedulingNode]) -> None:
        nodes.sort(
            key=lambda n: (
                self._sort_key_fn(n),
                n.im_instance_id or "",
            )
        )

    def _new_replica(
        self,
        rid: Optional[str] = None,
        domain: Optional[str] = None,
        lids: Optional[Iterable[str]] = None,
        shared_runtime_labels: Optional[Dict[str, str]] = None,
        allow_multi_replica: bool = False,
        is_provider: bool = False,
    ) -> _Replica:
        rep_id = rid or self._new_pending_domain(self.node_type)
        rep = _Replica(
            rid=rep_id,
            domain=domain if domain is not None else rep_id,
            lids=set(lids or ()),
            shared_runtime_labels=dict(shared_runtime_labels or {}),
            allow_multi_replica=allow_multi_replica,
            is_provider=is_provider,
        )
        self.replicas[rep_id] = rep
        return rep

    def _open_slots_for_placement(self, rep: _Replica) -> int:
        count = len(rep.members)
        if rep.allow_multi_replica:
            min_reps = (count + self.size - 1) // self.size
            if self.head_keys:
                # Each existing head occupies a distinct physical replica, so reserve
                # enough open sibling slots to avoid synthesizing extra head resources.
                min_reps = max(
                    min_reps,
                    sum(
                        1 for m in rep.members if _has_head_resource(m, self.head_keys)
                    ),
                )
            return max(0, min_reps * self.size - count)
        return max(0, self.size - count)

    def _place(
        self,
        rep: _Replica,
        src: List[SchedulingNode],
        draining: bool = False,
    ) -> None:
        take = min(self._open_slots_for_placement(rep), len(src))
        if take <= 0:
            return
        chosen = src[:take]
        del src[:take]
        _assign_planned_slots(
            chosen,
            self.cfg,
            rep.members,
            rep.rid,
            domain_val=rep.domain,
            shared_runtime_labels=rep.shared_runtime_labels,
            suppressed_runtime_keys=self.suppressed_runtime_keys,
        )
        for node in chosen:
            node.has_runtime_domain = True
            if draining:
                node.is_draining_replica = True
            rep.members.append(node)

    def _compute_shared_runtime_labels(
        self, running_nodes: List[SchedulingNode]
    ) -> Dict[str, str]:
        """Extract orthogonal runtime labels shared uniformly across `running_nodes`."""
        if not (self.cfg.runtime_label_keys and running_nodes):
            return {}
        shared_rt: Dict[str, str] = {}
        for key in self.cfg.runtime_label_keys:
            if key in (self.dom_key, self.wid_key) or key in self.cfg.labels:
                continue
            vals = {m.labels.get(key) for m in running_nodes}
            if len(vals) == 1:
                only_val = next(iter(vals))
                if only_val:
                    shared_rt[key] = only_val
        return shared_rt

    def _group_provider_replicas(
        self, by_prov: Dict[str, List[SchedulingNode]]
    ) -> None:
        """Group multi-host nodes carrying authoritative provider replica IDs."""
        for prov_id, p_nodes in sorted(by_prov.items()):
            p_run = [m for m in p_nodes if m.is_running]
            p_pend = sorted(
                (m for m in p_nodes if not m.is_running),
                key=lambda m: (m.progress_rank, m.im_instance_id or ""),
            )
            dom_val = next(
                (
                    m.labels[self.dom_key]
                    for m in p_run
                    if self.dom_key and m.labels.get(self.dom_key)
                ),
                None,
            )
            bound_lids = set(self.view.rep_lids.get((self.node_type, prov_id), ()))
            bound_lids.update(
                m.launch_request_id for m in p_nodes if m.launch_request_id
            )
            is_draining = prov_id in self.draining_prov_reps or any(
                m.im_instance_status == Instance.RAY_STOP_REQUESTED for m in p_nodes
            )
            existing = self.replicas.get(dom_val) if dom_val is not None else None
            can_merge_existing = (
                existing is not None
                and not any(m.provider_replica_id for m in existing.members)
                and len(existing.members) + len(p_nodes) <= self.size
                and not (
                    self.wid_key
                    and {
                        m.labels[self.wid_key]
                        for m in existing.members
                        if m.labels.get(self.wid_key)
                    }
                    & {
                        m.labels[self.wid_key]
                        for m in p_nodes
                        if m.labels.get(self.wid_key)
                    }
                )
                and not (
                    self.head_keys
                    and any(
                        _has_head_resource(m, self.head_keys) for m in existing.members
                    )
                    and any(_has_head_resource(m, self.head_keys) for m in p_run)
                )
            )
            if can_merge_existing and existing is not None:
                rep = existing
                rep.is_provider = True
                rep.lids.update(
                    bound_lids,
                    (m.launch_request_id for m in rep.members if m.launch_request_id),
                )
                if dom_val in self.draining_doms:
                    is_draining = True
            else:
                if dom_val is None:
                    rid = None
                elif existing is None:
                    rid = dom_val
                else:
                    rid = self._new_pending_domain(f"{self.node_type}:prov:{prov_id}")
                rep = self._new_replica(
                    rid=rid,
                    domain=dom_val,
                    lids=bound_lids,
                    is_provider=True,
                )
            for m in p_run:
                m.has_runtime_domain = True
                m.replica_id = rep.rid
                rep.members.append(m)
            rep.shared_runtime_labels = self._compute_shared_runtime_labels(
                [m for m in rep.members if m.is_running]
            )
            is_draining = is_draining or any(
                m.im_instance_status == Instance.RAY_STOP_REQUESTED for m in rep.members
            )
            if is_draining:
                for m in rep.members:
                    m.is_draining_replica = True
            if p_pend:
                self._place(rep, p_pend, draining=is_draining)
                while p_pend:
                    extra_rep = self._new_replica(
                        shared_runtime_labels=rep.shared_runtime_labels,
                        is_provider=True,
                    )
                    self._place(extra_rep, p_pend, draining=is_draining)

    def _is_entry_idle(self, node: SchedulingNode) -> bool:
        timeout_s = self._effective_idle_timeout_s or 0
        if node.idle_duration_ms <= timeout_s * 1000:
            return False
        avail = node.get_available_resources(ResourceRequestSource.PENDING_DEMAND)
        return all(
            avail.get(r, 0) >= total
            for r, total in node.total_resources.items()
            if total > 0
        )

    def _group_unlabeled_running(
        self,
        running_unlabeled: List[SchedulingNode],
    ) -> None:
        """Group legacy unlabeled running workers as opaque whole-replica buckets
        without partial refill."""
        by_lid_unlab: Dict[str, List[SchedulingNode]] = defaultdict(list)
        no_lid_unlab: List[SchedulingNode] = []
        for m in running_unlabeled:
            if m.launch_request_id:
                by_lid_unlab[m.launch_request_id].append(m)
            else:
                no_lid_unlab.append(m)
        unlab_groups: List[Tuple[Optional[str], List[SchedulingNode]]] = sorted(
            by_lid_unlab.items()
        )
        if no_lid_unlab:
            unlab_groups.append((None, no_lid_unlab))
        # A bucket larger than one replica holds workers of several replicas whose
        # pairing is unknown, so its stopping workers form their own draining group
        # instead of marking the rest of the bucket as draining.
        for lid, nodes in list(unlab_groups):
            stopping = [
                m for m in nodes if m.im_instance_status == Instance.RAY_STOP_REQUESTED
            ]
            if 0 < len(stopping) < len(nodes) and len(nodes) > self.size:
                nodes[:] = [
                    m
                    for m in nodes
                    if m.im_instance_status != Instance.RAY_STOP_REQUESTED
                ]
                unlab_groups.append((lid, stopping))
        for lid, raw_nodes in unlab_groups:
            self._sort_by_termination(raw_nodes)
            is_grp_draining = any(
                m.im_instance_status == Instance.RAY_STOP_REQUESTED for m in raw_nodes
            )
            if (
                not is_grp_draining
                and len(raw_nodes) > self.size
                and len(raw_nodes) % self.size == 0
                and all(self._is_entry_idle(n) for n in raw_nodes)
            ):
                unlab_chunks = [
                    raw_nodes[i : i + self.size]
                    for i in range(0, len(raw_nodes), self.size)
                ]
            else:
                unlab_chunks = [raw_nodes]
            for chunk in unlab_chunks:
                rep = self._new_replica(
                    lids={lid} if lid else None,
                    allow_multi_replica=True,
                )
                for m in chunk:
                    m.replica_id = rep.rid
                    m.has_runtime_domain = True
                    if is_grp_draining:
                        m.is_draining_replica = True
                    rep.members.append(m)
                rep.shared_runtime_labels = self._compute_shared_runtime_labels(
                    [m for m in rep.members if m.is_running]
                )

    def _attach_booting_by_launch_id(
        self, booting_with_lid: Dict[str, List[SchedulingNode]]
    ) -> None:
        """Attach booting siblings to replicas sharing their `launch_request_id`."""
        for lid, lid_nodes in sorted(booting_with_lid.items()):
            if lid in self.torn_down_lids:
                doomed_req = [
                    m for m in lid_nodes if m.im_instance_status == Instance.REQUESTED
                ]
                lid_nodes = [m for m in lid_nodes if _has_cloud_instance(m)]
                self._chunk_pending_group(doomed_req)
                if not lid_nodes:
                    continue
            matching_reps = sorted(
                (rep for rep in self.replicas.values() if lid in rep.lids),
                key=lambda rep: (
                    self._open_slots_for_placement(rep) == 0,
                    any(m.is_draining_replica for m in rep.members),
                    not _is_replica_pinned(
                        rep.members, self.pinned_domains, self.dom_key
                    ),
                    self._open_slots_for_placement(rep),
                    rep.rid,
                ),
            )
            for rep in matching_reps:
                rep_draining = any(m.is_draining_replica for m in rep.members)
                self._place(rep, lid_nodes, draining=rep_draining)
            if lid_nodes:
                self._chunk_pending_group(lid_nodes)

    def _chunk_pending_group(self, group: List[SchedulingNode]) -> None:
        """Group unattached pending nodes into opaque whole-replica chunks."""
        for i in range(0, len(group), self.size):
            rid = self._new_pending_domain(self.node_type)
            chunk_nodes = group[i : i + self.size]
            _assign_planned_slots(
                chunk_nodes,
                self.cfg,
                [],
                rid,
                suppressed_runtime_keys=self.suppressed_runtime_keys,
            )
            for p in chunk_nodes:
                if (
                    p.launch_request_id
                    and not _has_cloud_instance(p)
                    and p.launch_request_id in self.torn_down_lids
                ):
                    p.is_draining_replica = True

    def group(self) -> "_ReplicaGrouper":
        """Group all worker nodes of `self.node_type` into canonical replicas."""
        if self.size == 1:
            self.suppressed_runtime_keys = _compute_suppressed_runtime_keys(
                self.cfg, ([n] for n in self.type_nodes if n.is_running)
            )
            for n in self.type_nodes:
                if not (
                    n.is_running or n.im_instance_status == Instance.RAY_STOP_REQUESTED
                ):
                    _assign_node_replica_slot(
                        n,
                        self.cfg,
                        self._new_pending_domain(self.node_type),
                        0,
                        suppressed_runtime_keys=self.suppressed_runtime_keys,
                    )
            return self

        by_prov: Dict[str, List[SchedulingNode]] = defaultdict(list)
        running_unlabeled: List[SchedulingNode] = []
        pending: List[SchedulingNode] = []

        for n in self.type_nodes:
            if n.provider_replica_id:
                by_prov[n.provider_replica_id].append(n)
            elif n.is_running or n.im_instance_status == Instance.RAY_STOP_REQUESTED:
                dom_val = n.labels.get(self.dom_key) if self.dom_key else None
                if dom_val:
                    rep = self.replicas.get(dom_val)
                    if rep is None:
                        rep = self._new_replica(rid=dom_val)
                    n.replica_id = dom_val
                    n.has_runtime_domain = True
                    rep.members.append(n)
                else:
                    running_unlabeled.append(n)
            else:
                pending.append(n)

        pending.sort(key=lambda n: (n.progress_rank, n.im_instance_id or ""))
        booting_nodes = [p for p in pending if _is_booting_pending(p)]
        queued_nodes = [p for p in pending if p.im_instance_status == Instance.QUEUED]

        booting_with_lid: Dict[str, List[SchedulingNode]] = defaultdict(list)
        booting_no_lid: List[SchedulingNode] = []
        for p in booting_nodes:
            if p.launch_request_id:
                booting_with_lid[p.launch_request_id].append(p)
            else:
                booting_no_lid.append(p)

        # Stage 1: Authoritative provider replicas and exclusive runtime domains.
        self._group_provider_replicas(by_prov)

        for rep in self.replicas.values():
            if rep.is_provider:
                continue
            for m in rep.members:
                if m.launch_request_id:
                    rep.lids.add(m.launch_request_id)
            if not rep.shared_runtime_labels:
                rep.shared_runtime_labels = self._compute_shared_runtime_labels(
                    [m for m in rep.members if m.is_running]
                )
            stopping = [
                m
                for m in rep.members
                if m.im_instance_status == Instance.RAY_STOP_REQUESTED
            ]
            if stopping or rep.domain in self.draining_doms:
                # Healthy workers that still make up a whole replica mean several
                # replicas report this domain value, so only the stopping workers leave.
                shared = len(rep.members) - len(stopping) >= self.size
                for m in stopping if shared else rep.members:
                    m.is_draining_replica = True

        if running_unlabeled:
            self._group_unlabeled_running(running_unlabeled)

        self.suppressed_runtime_keys = _compute_suppressed_runtime_keys(
            self.cfg,
            (
                rm
                for rep in self.replicas.values()
                if len(rm := [m for m in rep.members if m.is_running]) >= self.size
            ),
        )

        # Stage 2: Exact launch_request_id attachment for booting siblings.
        self._attach_booting_by_launch_id(booting_with_lid)

        # Stage 3: Chunk unattributed booting and queued nodes into whole replicas.
        self._chunk_pending_group(booting_no_lid)
        self._chunk_pending_group(queued_nodes)

        return self


def _termination_units(
    nodes: List[SchedulingNode],
    replica_sizes: Dict[NodeType, int],
    node_type_configs: Dict[NodeType, NodeTypeConfig],
    pinned_domains: Dict[str, Set[str]],
    *,
    sort_key: Callable[[SchedulingNode], Tuple],
    term_order: Dict[Optional[int], int],
) -> List[List[SchedulingNode]]:
    """Group worker nodes into ordered termination units, keeping multi-worker
    replicas whole so replica-atomic providers never lose active sibling hosts."""
    base = {id(n): sort_key(n) for n in nodes}

    def _term_rank(m: SchedulingNode) -> int:
        return term_order.get(m.im_instance_status, 4)

    def _prog_key(u: List[SchedulingNode]) -> Tuple[int, int, float]:
        ranks = [_term_rank(m) for m in u]
        size = replica_sizes.get(u[0].node_type, 1)
        return (
            max(ranks),
            int(len(u) >= size),
            sum(ranks) / len(ranks),
        )

    def _worst_key(
        real: List[SchedulingNode],
        is_pinned: bool,
        is_draining: bool = False,
        is_incomplete: bool = False,
    ) -> Tuple[int, bool, Tuple]:
        # Eviction tiers: 0 = unallocated (TO_LAUNCH/QUEUED, free to cancel),
        # 1 = already draining/leaving, 2 = booting with a cloud instance,
        # 3 = running Ray. Within a tier, draining/incomplete units evict first.
        worst = max(base[id(m)] for m in real)
        is_unalloc = all(
            m.status == SchedulingNodeStatus.TO_LAUNCH
            or m.im_instance_status == Instance.QUEUED
            for m in real
        )
        if is_unalloc:
            return (0, is_pinned, worst)
        eff_worst = max(worst, (True, 0, 0.0)) if is_pinned else worst
        if is_draining and not is_pinned:
            tier = 1
        elif not eff_worst[0]:
            tier = 2
        else:
            tier = 3
        return (tier, not (is_draining or is_incomplete), eff_worst)

    ranked_units: List[
        Tuple[Tuple, Tuple[int, int, float], str, List[SchedulingNode]]
    ] = []
    grouped: Dict[Tuple[NodeType, str], List[SchedulingNode]] = defaultdict(list)
    for n in nodes:
        cfg = node_type_configs.get(n.node_type)
        dk = cfg.domain_label_key if cfg is not None else None
        rid = n.replica_id if n.node_type in replica_sizes else None
        if rid is None:
            is_pinned = _is_node_pinned(n, pinned_domains, dk)
            ranked_units.append(
                (_worst_key([n], is_pinned, n.is_leaving), _prog_key([n]), "", [n])
            )
        else:
            grouped[(n.node_type, rid)].append(n)

    for (nt, rid), unit in grouped.items():
        cfg = node_type_configs.get(nt)
        dk = cfg.domain_label_key if cfg is not None else None
        size = replica_sizes.get(nt, 1)
        members = sorted(
            unit,
            key=lambda m: (base[id(m)], _term_rank(m)),
        )
        chunks = [members]
        if len(members) > size and not any(m.provider_replica_id for m in members):
            # Workers of several replicas whose pairing is unknown (unlabeled or
            # sharing one domain value): split into replica-size chunks so a cap
            # shrink removes only what it needs, with any short chunk taking the
            # most evictable members first.
            first = len(members) % size or size
            chunks = [members[:first]] + [
                members[i : i + size] for i in range(first, len(members), size)
            ]
        for u_sorted in chunks:
            is_pinned = _is_replica_pinned(u_sorted, pinned_domains, dk)
            is_draining = any(m.is_leaving for m in u_sorted)
            is_incomplete = len(u_sorted) < size and not all(
                m.im_instance_status == Instance.REQUESTED for m in u_sorted
            )
            ranked_units.append(
                (
                    _worst_key(u_sorted, is_pinned, is_draining, is_incomplete),
                    _prog_key(u_sorted),
                    rid,
                    u_sorted,
                )
            )

    ranked_units.sort(key=lambda item: item[:3])
    return [unit for _, _, _, unit in ranked_units]


@dataclass
class _KnownIdleReplica:
    rid: str
    real_nodes: List[SchedulingNode]
    is_incomplete: bool
    may_pair: bool
    all_expired: bool


@dataclass
class _IdleReplicaTypeState:
    cfg: NodeTypeConfig
    size: int
    idle_queued: List[List[SchedulingNode]]
    known: List[_KnownIdleReplica]
    flat: List[SchedulingNode]


def _collect_multihost_idle_state(
    cfg: NodeTypeConfig,
    size: int,
    by_rid: Dict[str, List[SchedulingNode]],
    reps_for_type: Dict[str, _Replica],
    idle_timeouts: Dict[int, float],
    pinned_domains: Dict[str, Set[str]],
    active_pinned_domains: Set[Tuple[str, str]],
) -> _IdleReplicaTypeState:
    """Collect per-replica idle state and shared pinned-domain activity for one type."""
    idle_queued: List[List[SchedulingNode]] = []
    known_raw: List[Tuple[str, List[SchedulingNode]]] = []
    flat_groups: List[List[SchedulingNode]] = []
    active_booting_lids = {
        m.launch_request_id
        for r_nodes in by_rid.values()
        for m in r_nodes
        if m.launch_request_id
        and not m.is_running
        and not m.is_leaving
        and _is_pending_or_queued(m)
        and id(m) not in idle_timeouts
    }
    for rid, r_nodes in sorted(by_rid.items()):
        if all(m.im_instance_status == Instance.QUEUED for m in r_nodes):
            if all(id(m) in idle_timeouts for m in r_nodes):
                idle_queued.append(r_nodes)
            elif pinned_domains and not any(m.is_leaving for m in r_nodes):
                active_pinned_domains.update(
                    _shared_pinned_pairs(r_nodes, cfg, pinned_domains)
                )
        elif not any(m.is_leaving for m in r_nodes):
            if pinned_domains and any(
                m.status == SchedulingNodeStatus.TO_LAUNCH
                or (
                    m.im_instance_status == Instance.QUEUED
                    and id(m) not in idle_timeouts
                )
                for m in r_nodes
            ):
                active_pinned_domains.update(
                    _shared_pinned_pairs(r_nodes, cfg, pinned_domains)
                )
            real_known_m = [m for m in r_nodes if m.has_runtime_domain]
            if real_known_m:
                known_raw.append((rid, real_known_m))
            unattached = [
                m
                for m in r_nodes
                if not m.has_runtime_domain and _is_pending_or_queued(m)
            ]
            flat_groups.append(unattached)

    # Whole pending replicas first, so chunking below keeps the grouper's pairing
    # (launch id where known) and pools only the leftovers.
    flat_groups.sort(key=lambda g: len(g) != size)
    flat = [m for g in flat_groups for m in g]
    has_unknown_cloud_instance = any(_has_cloud_instance(m) for m in flat)
    has_unknown_req = any(m.im_instance_status == Instance.REQUESTED for m in flat)
    known: List[_KnownIdleReplica] = []
    for rid, rn in known_raw:
        rep = reps_for_type[rid]
        is_prov = all(m.provider_replica_id for m in rn)
        is_inc = len(rn) % size != 0
        has_boot_lid = not is_prov and (
            bool(rep.lids & active_booting_lids)
            or any(m.launch_request_id in active_booting_lids for m in rn)
        )
        # Hold off terminating an incomplete known replica while unattached booting
        # or requested siblings could still join and complete it.
        may_pair = is_inc and (
            (not is_prov and has_unknown_cloud_instance)
            or (has_unknown_req and not any(m.is_running for m in rn))
        )
        all_expired = not has_boot_lid and all(id(m) in idle_timeouts for m in rn)
        known.append(
            _KnownIdleReplica(
                rid=rid,
                real_nodes=rn,
                is_incomplete=is_inc,
                may_pair=may_pair,
                all_expired=all_expired,
            )
        )

    if pinned_domains:
        flat_all_expired = bool(flat) and all(id(m) in idle_timeouts for m in flat)
        paired_inc: List[SchedulingNode] = []
        has_active_pair_peer = False
        for kr in known:
            if kr.may_pair:
                if kr.all_expired and flat_all_expired:
                    paired_inc.extend(kr.real_nodes)
                else:
                    has_active_pair_peer = True
                    active_pinned_domains.update(
                        _shared_pinned_pairs(kr.real_nodes, cfg, pinned_domains)
                    )
            elif kr.is_incomplete or not kr.all_expired:
                active_pinned_domains.update(
                    _shared_pinned_pairs(kr.real_nodes, cfg, pinned_domains)
                )
        if flat:
            if not flat_all_expired or has_active_pair_peer:
                if len(flat) % size != 0 or has_active_pair_peer:
                    active_pinned_domains.update(
                        _shared_pinned_pairs(flat, cfg, pinned_domains)
                    )
                else:
                    active_pinned_domains.update(
                        _shared_pinned_pairs(
                            (m for m in flat if id(m) not in idle_timeouts),
                            cfg,
                            pinned_domains,
                        )
                    )
            else:
                comb = paired_inc + flat
                if len(comb) % size != 0:
                    active_pinned_domains.update(
                        _shared_pinned_pairs(comb, cfg, pinned_domains)
                    )
    return _IdleReplicaTypeState(
        cfg=cfg,
        size=size,
        idle_queued=idle_queued,
        known=known,
        flat=flat,
    )


def _emit_multihost_idle_units(
    state: _IdleReplicaTypeState,
    reps_for_type: Dict[str, _Replica],
    idle_timeouts: Dict[int, float],
    is_pinned_protected,
    units: List[List[SchedulingNode]],
    *,
    sort_key: Callable[[SchedulingNode], Tuple],
) -> None:
    """Append whole-replica idle termination units for one multi-worker node type."""
    cfg = state.cfg
    size = state.size
    flat = state.flat
    for q_nodes in state.idle_queued:
        if not is_pinned_protected(
            q_nodes, cfg, is_incomplete=len(q_nodes) % size != 0
        ):
            units.append(q_nodes)
    idle_inc_known: List[List[SchedulingNode]] = []
    has_active_inc = False
    for kr in state.known:
        rn = kr.real_nodes
        rep = reps_for_type[kr.rid]
        if not kr.may_pair:
            if kr.all_expired and not is_pinned_protected(
                rn, cfg, is_incomplete=kr.is_incomplete
            ):
                if rep.allow_multi_replica and len(rn) > size and len(rn) % size == 0:
                    rn_sorted = sorted(rn, key=sort_key)
                    units.extend(
                        rn_sorted[i : i + size] for i in range(0, len(rn_sorted), size)
                    )
                else:
                    units.append(rn)
        elif kr.all_expired and not is_pinned_protected(rn, cfg, is_incomplete=False):
            idle_inc_known.append(rn)
        else:
            has_active_inc = True

    if flat and not has_active_inc and all(id(m) in idle_timeouts for m in flat):
        if idle_inc_known:
            combined = [m for u in idle_inc_known for m in u] + flat
            if not is_pinned_protected(
                combined, cfg, is_incomplete=len(combined) % size != 0
            ):
                if (
                    len(combined) > size
                    and (not cfg.domain_label_key or len(combined) % size == 0)
                    and not any(m.provider_replica_id for m in combined)
                ):
                    comb_sorted = sorted(combined, key=sort_key)
                    units.extend(
                        comb_sorted[i : i + size]
                        for i in range(0, len(comb_sorted), size)
                    )
                else:
                    units.append(combined)
        elif not is_pinned_protected(flat, cfg, is_incomplete=len(flat) % size != 0):
            if not cfg.domain_label_key or len(flat) % size == 0:
                units.extend(flat[i : i + size] for i in range(0, len(flat), size))
            else:
                units.append(flat)
