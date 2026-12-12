"""Multi-worker replica grouping, slot assignment, and eviction unit builders.

group_replicas groups provider-labeled replicas (returning a mapping from
synthetic replica ID to provider replica ID), attaches pending siblings by
launch_request_id, and chunks remaining pending nodes into planned replica
slots. Running multi-worker pods without a provider replica ID stay ungrouped.

assign_planned_slots fills non-head indices 1..size-1 before slot 0 and
strips head_resources from non-zero slots so partial replicas do not advertise
head resources until complete. build_termination_units and build_idle_units
group multi-worker nodes for cap enforcement and idle scale-down.
"""

from __future__ import annotations

import logging
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
    Set,
    Tuple,
)

from ray.autoscaler.v2.instance_manager.config import NodeTypeConfig
from ray.autoscaler.v2.instance_manager.replica_view import MultiHostReplicaView
from ray.autoscaler.v2.schema import NodeType
from ray.core.generated.instance_manager_pb2 import Instance, NodeKind
from ray.util.debug import log_once

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from ray.autoscaler.v2.scheduler import SchedulingNode

# Eviction order for pending nodes (lower evicts first). REQUESTED ranks last
# because it has no cloud instance ID to cancel directly.
_PENDING_TERMINATION_ORDER = {
    None: -1,
    Instance.QUEUED: 0,
    Instance.ALLOCATED: 1,
    Instance.RAY_INSTALLING: 2,
    Instance.REQUESTED: 3,
}


def pending_termination_rank(node: SchedulingNode) -> int:
    """Return pending eviction rank for `node` (lower evicts first)."""
    return _PENDING_TERMINATION_ORDER.get(node.im_instance_status, 4)


def _is_running_or_stopping(node: SchedulingNode) -> bool:
    return node.is_running or node.im_instance_status == Instance.RAY_STOP_REQUESTED


def _is_replica_pinned(
    r_nodes: Iterable[SchedulingNode],
    pinned_domains: Optional[Dict[str, Set[str]]],
) -> bool:
    """Return True if any node in `r_nodes` belongs to a pinned locality domain."""
    if not pinned_domains:
        return False
    return any(
        m.labels.get(label_key) in pinned_vals
        for m in r_nodes
        for label_key, pinned_vals in pinned_domains.items()
    )


def _compute_shared_runtime_labels(
    cfg: NodeTypeConfig,
    running_nodes: List[SchedulingNode],
) -> Dict[str, str]:
    """Extract orthogonal runtime labels shared uniformly across `running_nodes`."""
    if not (cfg.runtime_label_keys and running_nodes):
        return {}
    rc = cfg.replica_config
    dom_key = rc.domain_label_key if rc is not None else None
    wid_key = rc.worker_index_label_key if rc is not None else None
    shared_rt: Dict[str, str] = {}
    for key in cfg.runtime_label_keys:
        if key in (dom_key, wid_key) or key in cfg.labels:
            continue
        vals = {m.labels.get(key) for m in running_nodes}
        if len(vals) == 1:
            only_val = next(iter(vals))
            if only_val:
                shared_rt[key] = only_val
    return shared_rt


def _has_head_resource(node: SchedulingNode, head_keys: Iterable[str]) -> bool:
    return any(node.total_resources.get(hk, 0) > 0 for hk in head_keys)


def _chunks(nodes: List[SchedulingNode], size: int) -> List[List[SchedulingNode]]:
    return [nodes[i : i + size] for i in range(0, len(nodes), size)]


def iter_unique_replica_slots(
    nodes: Iterable[SchedulingNode],
    replica_sizes: Optional[Dict[NodeType, int]] = None,
) -> Iterable[SchedulingNode]:
    """Yield one node per physical slot, deduplicating multi-worker pods."""
    seen: Set[Tuple[NodeType, str]] = set()
    for node in nodes:
        if (
            node.cloud_instance_id
            and node.node_kind != NodeKind.HEAD
            and (replica_sizes is None or node.node_type in replica_sizes)
        ):
            key = (node.node_type, node.cloud_instance_id)
            if key in seen:
                continue
            seen.add(key)
        yield node


def count_replica_slots(
    nodes: Iterable[SchedulingNode],
    replica_sizes: Optional[Dict[NodeType, int]] = None,
) -> int:
    """Count physical slots, deduplicating multi-worker rows on one cloud pod."""
    return sum(1 for _ in iter_unique_replica_slots(nodes, replica_sizes))


@dataclass
class _ReplicaBucket:
    """Mutable grouping bucket used inside `group_replicas()`."""

    rid: str
    domain: str
    members: List[SchedulingNode] = field(default_factory=list)
    lids: Set[str] = field(default_factory=set)
    provider_rid: Optional[str] = None
    shared_runtime_labels: Dict[str, str] = field(default_factory=dict)
    is_draining: bool = False

    def mark_draining(self) -> None:
        self.is_draining = True
        for member in self.members:
            member.is_draining_replica = True


def assign_planned_slots(
    nodes: List[SchedulingNode],
    cfg: NodeTypeConfig,
    members: List[SchedulingNode],
    rid: str,
    domain_val: Optional[str] = None,
    suppressed_runtime_keys: Optional[Set[str]] = None,
) -> None:
    """Assign planned replica slots, labels, and head resources across `nodes`.

    Slot 0 (head) is filled last so partial replicas do not advertise head
    resources until all non-head slots are present.
    """
    rc = cfg.replica_config
    assert rc is not None
    size = rc.workers_per_replica
    wid_key = rc.worker_index_label_key
    head_keys = set(rc.head_resources)
    add_count = len(nodes)
    total_target = (
        count_replica_slots((*members, *nodes))
        if size > 1
        else len(members) + add_count
    )
    target_reps = (total_target + size - 1) // size
    wid_counts: Counter = Counter(
        m.labels.get(wid_key) for m in members if wid_key and m.labels.get(wid_key)
    )
    existing_zero = (
        sum(1 for m in members if _has_head_resource(m, head_keys))
        if head_keys
        else wid_counts["0"]
    )
    zero_slots = min(add_count, max(0, total_target // size - existing_zero))
    non_head_count = add_count - zero_slots
    non_head_slots: List[int] = []
    for h in range(1, size):
        deficit = min(
            non_head_count - len(non_head_slots),
            max(0, target_reps - wid_counts[str(h)]),
        )
        non_head_slots.extend([h] * deficit)
    non_head_slots = (non_head_slots + [1] * non_head_count)[:non_head_count]

    suppressed = suppressed_runtime_keys or ()
    dom_key = (
        rc.domain_label_key
        if rc.domain_label_key
        and not cfg.labels.get(rc.domain_label_key)
        and rc.domain_label_key not in suppressed
        else None
    )
    set_wid_key = (
        wid_key
        if wid_key and not cfg.labels.get(wid_key) and wid_key not in suppressed
        else None
    )
    dom = domain_val if domain_val is not None else rid
    for node, h in zip(nodes, non_head_slots + [0] * zero_slots):
        node.replica_id = rid
        if dom_key is not None:
            node.labels[dom_key] = dom
        if set_wid_key is not None:
            node.labels[set_wid_key] = str(h)
        if h != 0:
            node.strip_resources(rc.head_resources)


def compute_suppressed_runtime_keys(
    cfg: NodeTypeConfig,
    full_running: List[SchedulingNode],
) -> Set[str]:
    """Return expected runtime label keys that no node in `full_running` sets."""
    if not full_running:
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
    return {k for k in expected if not any(m.labels.get(k) for m in full_running)}


def group_replicas(
    node_type: NodeType,
    cfg: NodeTypeConfig,
    type_nodes: List[SchedulingNode],
    *,
    replica_view: MultiHostReplicaView,
    new_pending_domain_fn: Callable[[str], str],
) -> Tuple[Dict[str, str], Set[str]]:
    """Group worker nodes of `node_type` into fixed replicas."""
    rc = cfg.replica_config
    assert rc is not None
    size = rc.workers_per_replica
    dom_key = rc.domain_label_key

    if size == 1:
        suppressed = compute_suppressed_runtime_keys(
            cfg, [n for n in type_nodes if n.is_running]
        )
        for node in type_nodes:
            if not _is_running_or_stopping(node):
                assign_planned_slots(
                    [node],
                    cfg,
                    [],
                    new_pending_domain_fn(node_type),
                    suppressed_runtime_keys=suppressed,
                )
        return {}, suppressed

    buckets: Dict[str, _ReplicaBucket] = {}
    draining_prov_reps = {
        rid for nt, rid in replica_view.non_fillable_reps if nt == node_type
    }

    def _new_bucket(
        domain: Optional[str] = None,
        lids: Iterable[str] = (),
        provider_rid: Optional[str] = None,
    ) -> _ReplicaBucket:
        rep_id = new_pending_domain_fn(node_type)
        bucket = _ReplicaBucket(
            rid=rep_id,
            domain=domain if domain is not None else rep_id,
            lids=set(lids),
            provider_rid=provider_rid,
        )
        buckets[rep_id] = bucket
        return bucket

    by_prov: Dict[str, List[SchedulingNode]] = defaultdict(list)
    running_unlabeled: List[SchedulingNode] = []
    pending: List[SchedulingNode] = []
    for node in type_nodes:
        if node.provider_replica_id:
            by_prov[node.provider_replica_id].append(node)
        elif _is_running_or_stopping(node):
            running_unlabeled.append(node)
        else:
            pending.append(node)
    if running_unlabeled:
        unlabeled_cids = {
            n.cloud_instance_id for n in running_unlabeled if n.cloud_instance_id
        }
        if unlabeled_cids:
            pending = [n for n in pending if n.cloud_instance_id not in unlabeled_cids]

    # Stage 1: Provider replicas. Give each its own synthetic replica ID while
    # keeping the runtime domain label so pinned or recycled labels do not merge
    # replicas.
    prov_pending_batches: List[Tuple[_ReplicaBucket, List[SchedulingNode]]] = []
    for prov_id, p_nodes in sorted(by_prov.items()):
        prov_running: List[SchedulingNode] = []
        prov_pending: List[SchedulingNode] = []
        for node in p_nodes:
            if _is_running_or_stopping(node):
                prov_running.append(node)
            else:
                prov_pending.append(node)
        prov_pending.sort(key=lambda n: n.im_instance_id or "")
        dom_val = next(
            (
                m.labels[dom_key]
                for m in prov_running
                if dom_key and m.labels.get(dom_key)
            ),
            None,
        )
        bound_lids = set(replica_view.rep_lids.get((node_type, prov_id), ()))
        bucket = _new_bucket(domain=dom_val, lids=bound_lids, provider_rid=prov_id)
        for node in prov_running:
            node.replica_id = bucket.rid
            bucket.members.append(node)
        bucket.shared_runtime_labels = _compute_shared_runtime_labels(
            cfg, [m for m in bucket.members if m.is_running]
        )
        if prov_id in draining_prov_reps:
            bucket.mark_draining()
        if prov_pending:
            prov_pending_batches.append((bucket, prov_pending))

    # Stage 2: Leave running pods without provider_replica_id ungrouped so
    # CloudInstance.replica_id is the single activation gate for whole-replica
    # grouping of running pods.
    if running_unlabeled and log_once(
        f"multihost_missing_provider_replica_id:{node_type}"
    ):
        logger.warning(
            "Node type %s has %d running multi-worker pod(s) without a provider "
            "replica ID; skipping whole-replica grouping.",
            node_type,
            count_replica_slots(running_unlabeled),
        )

    full_running = [
        m
        for bucket in buckets.values()
        if count_replica_slots(running := [m for m in bucket.members if m.is_running])
        >= size
        for m in running
    ]
    unlabeled_running = [m for m in running_unlabeled if m.is_running]
    if count_replica_slots(unlabeled_running) >= size:
        full_running.extend(unlabeled_running)
    suppressed = compute_suppressed_runtime_keys(cfg, full_running)

    def _assign_to_bucket(bucket: _ReplicaBucket, nodes: List[SchedulingNode]) -> None:
        assign_planned_slots(
            nodes,
            cfg,
            bucket.members,
            bucket.rid,
            domain_val=bucket.domain,
            suppressed_runtime_keys=suppressed,
        )
        if bucket.shared_runtime_labels:
            for node in nodes:
                for key, val in bucket.shared_runtime_labels.items():
                    if not node.labels.get(key):
                        node.labels[key] = val
        if bucket.is_draining:
            for node in nodes:
                node.is_draining_replica = True
        bucket.members.extend(nodes)

    for bucket, prov_pending in prov_pending_batches:
        _assign_to_bucket(bucket, prov_pending)

    # Stage 3: Attach pending siblings that share a launch_request_id.
    pending.sort(key=lambda n: n.im_instance_id or "")
    booting_with_lid: Dict[str, List[SchedulingNode]] = defaultdict(list)
    booting_no_lid: List[SchedulingNode] = []
    queued_nodes: List[SchedulingNode] = []
    for node in pending:
        if node.im_instance_status == Instance.QUEUED:
            queued_nodes.append(node)
        elif node.launch_request_id:
            booting_with_lid[node.launch_request_id].append(node)
        else:
            booting_no_lid.append(node)

    # Reconciler._handle_instances_launch caps each fresh multi-worker UUID at
    # `size` rows (and multi-host REQUESTED rows never requeue), so once one
    # pod binds, `avail_req < size` blocks pop_matching_candidate from claiming
    # a second replica and one lid maps to at most one bucket.
    bucket_by_lid: Dict[str, _ReplicaBucket] = {
        lid: bucket for bucket in buckets.values() for lid in bucket.lids
    }

    def _chunk_pending(group: List[SchedulingNode]) -> None:
        for chunk in _chunks(group, size):
            assign_planned_slots(
                chunk,
                cfg,
                [],
                new_pending_domain_fn(node_type),
                suppressed_runtime_keys=suppressed,
            )

    for lid, remaining in sorted(booting_with_lid.items()):
        bucket = bucket_by_lid.get(lid)
        if bucket is not None:
            take = min(
                max(0, size - count_replica_slots(bucket.members)), len(remaining)
            )
            _assign_to_bucket(bucket, remaining[:take])
            remaining = remaining[take:]
        _chunk_pending(remaining)

    # Stage 4: Chunk remaining unattributed booting and queued nodes.
    _chunk_pending(booting_no_lid)
    _chunk_pending(queued_nodes)

    provider_rids = {
        rid: b.provider_rid for rid, b in buckets.items() if b.provider_rid
    }
    return provider_rids, suppressed


def build_termination_units(
    nodes: List[SchedulingNode],
    replica_sizes: Dict[NodeType, int],
    *,
    sort_key: Callable[[SchedulingNode], Tuple],
    pinned_domains: Optional[Dict[str, Set[str]]] = None,
) -> List[List[SchedulingNode]]:
    """Order worker nodes into termination units, keeping multi-worker replicas
    whole so replica-atomic providers do not drop active sibling hosts."""
    base = {id(n): sort_key(n) for n in nodes}
    units_with_rid: List[Tuple[str, List[SchedulingNode]]] = []
    grouped: Dict[Tuple[NodeType, str], List[SchedulingNode]] = defaultdict(list)
    unlabeled_by_cid: Dict[Tuple[NodeType, str], List[SchedulingNode]] = defaultdict(
        list
    )
    for node in nodes:
        if node.node_type in replica_sizes and node.replica_id is not None:
            grouped[(node.node_type, node.replica_id)].append(node)
        elif node.node_type in replica_sizes and node.cloud_instance_id:
            unlabeled_by_cid[(node.node_type, node.cloud_instance_id)].append(node)
        else:
            units_with_rid.append(("", [node]))

    for (_, rid), members in grouped.items():
        members.sort(key=lambda m: (base[id(m)], pending_termination_rank(m)))
        units_with_rid.append((rid, members))
    for members in unlabeled_by_cid.values():
        members.sort(key=lambda m: (base[id(m)], pending_termination_rank(m)))
        units_with_rid.append(("", members))

    def _unit_sort_key(item: Tuple[str, List[SchedulingNode]]) -> Tuple:
        rid, unit = item
        nt = unit[0].node_type
        size = replica_sizes.get(nt, 1)
        unit_slots = count_replica_slots(unit, replica_sizes)
        worst = max(base[id(m)] for m in unit)
        is_pinned = _is_replica_pinned(unit, pinned_domains)
        # Tiers: 0 = locally cancelable, 1 = leaving (units with live siblings
        # first, unpinned before pinned), 2 = unpinned booting or REQUESTED,
        # 3 = running Ray or pinned booting (incomplete before complete,
        # non-busy before busy, unpinned before pinned).
        if all(m.is_locally_cancelable for m in unit):
            tier_key = (0, is_pinned, worst)
        elif any(m.is_leaving for m in unit):
            has_live_drain = any(
                m.im_instance_status
                not in (Instance.RAY_STOP_REQUESTED, Instance.REQUESTED)
                and not m.is_locally_cancelable
                for m in unit
            )
            tier_key = (1, not has_live_drain, is_pinned, worst)
        elif not worst[0] and not is_pinned:
            tier_key = (2, worst)
        else:
            is_busy = worst[0] and worst[2] > 0
            is_incomplete = unit_slots < size and not all(
                m.im_instance_status == Instance.REQUESTED for m in unit
            )
            tier_key = (3, not is_incomplete, is_busy, is_pinned, worst)
        if nt in replica_sizes:
            rank_by_slot: Dict[object, int] = {}
            for m in unit:
                skey: object = m.cloud_instance_id or id(m)
                r = pending_termination_rank(m)
                if skey not in rank_by_slot or r > rank_by_slot[skey]:
                    rank_by_slot[skey] = r
            ranks = list(rank_by_slot.values())
        else:
            ranks = [pending_termination_rank(m) for m in unit]
        prog_key = (max(ranks), unit_slots >= size, sum(ranks) / len(ranks))
        return (tier_key, prog_key, rid)

    units_with_rid.sort(key=_unit_sort_key)
    return [unit for _, unit in units_with_rid]


def build_idle_units(
    by_rid: Dict[str, List[SchedulingNode]],
    expired_ids: Set[int],
    *,
    protected_node_ids: Optional[Set[int]] = None,
) -> List[List[SchedulingNode]]:
    """Return idle termination units for one multi-worker node type."""
    units: List[List[SchedulingNode]] = []
    for _, r_nodes in sorted(by_rid.items()):
        if all(m.is_leaving for m in r_nodes):
            # Re-emit idle running siblings and their non-REQUESTED booting peers on
            # a draining replica so transient stop failures finish draining instead of
            # waiting for `terminating_status_timeout_s`.
            draining_live = [
                m
                for m in r_nodes
                if m.im_instance_status
                not in (Instance.RAY_STOP_REQUESTED, Instance.REQUESTED)
            ]
            if any(m.is_running for m in draining_live) and all(
                id(m) in expired_ids for m in draining_live if m.is_running
            ):
                units.append(draining_live)
        elif all(id(m) in expired_ids for m in r_nodes):
            if not protected_node_ids or not any(
                id(m) in protected_node_ids for m in r_nodes
            ):
                units.append(r_nodes)
    return units
