from __future__ import annotations

import copy
import math
from collections import Counter, defaultdict
from dataclasses import dataclass
from itertools import chain
from typing import TYPE_CHECKING, Callable, Dict, Iterable, List, Optional, Set, Tuple

from ray._raylet import IMPLICIT_RESOURCE_PREFIX
from ray.autoscaler._private.resource_demand_scheduler import _fits
from ray.autoscaler.v2._replica_grouper import count_replica_slots
from ray.autoscaler.v2.instance_manager.config import NodeTypeConfig
from ray.autoscaler.v2.schema import (
    PENDING_DOMAIN_PREFIX,
    RESOURCE_EPSILON,
    NodeType,
    ResourceRequestSource,
    SchedulingNodeStatus,
)
from ray.autoscaler.v2.utils import ResourceRequestUtil
from ray.core.generated.autoscaler_pb2 import (
    BundleSelector,
    GangResourceRequest,
    LocalityRequirement,
    ResourceRequest,
)
from ray.core.generated.common_pb2 import (
    LabelSelectorConstraint,
    LabelSelectorOperator,
    PlacementStrategy,
)
from ray.core.generated.instance_manager_pb2 import Instance, NodeKind

if TYPE_CHECKING:
    from ray.autoscaler.v2.scheduler import ResourceDemandScheduler, SchedulingNode

# Protobuf enum attribute lookups are slow, so hoist the ones used per label check.
_LABEL_OPERATOR_UNSPECIFIED = LabelSelectorOperator.LABEL_OPERATOR_UNSPECIFIED
_LABEL_OPERATOR_IN = LabelSelectorOperator.LABEL_OPERATOR_IN
_LABEL_OPERATOR_NOT_IN = LabelSelectorOperator.LABEL_OPERATOR_NOT_IN

# Transient marker label stamped onto pending siblings during trial scheduling
# and stripped unconditionally before returning.
_TRIAL_SIBLING_KEY = "\x00trial_sibling"

# Boot progression order for ranking pending locality domains (lower = further along).
_PENDING_PROGRESSION = {
    Instance.RAY_INSTALLING: 0,
    Instance.ALLOCATED: 1,
    Instance.REQUESTED: 2,
    Instance.QUEUED: 3,
}


def _boot_progress_rank(node: SchedulingNode) -> int:
    """Lifecycle rank (-1=running, 0..3=pending IM progression, 4=other)."""
    if node.is_running:
        return -1
    return _PENDING_PROGRESSION.get(node.im_instance_status, 4)


def _selector_key_filter(sel, key: str) -> Tuple[Optional[Set[str]], Set[str]]:
    """Return a conservative `(allowed, forbidden)` filter for `key` under `sel`.

    Returns `(set(), set())` when `sel` is globally unsatisfiable on any key
    (`IN`/`NOT_IN` contradiction or `LABEL_OPERATOR_UNSPECIFIED`); `(F, set())`
    when `key` is restricted to finite set `F`; or `(None, N)` when `key` is
    co-finite (`U \\ N`). Other operators (such as `EXISTS`/`DOES_NOT_EXIST`)
    are treated conservatively as unconstrained so pre-filtering never drops
    valid domains and `SchedulingNode._first_matching_selector` decides exact
    matching.
    """
    in_by_key: Dict[str, List[Set[str]]] = defaultdict(list)
    not_in_by_key: Dict[str, Set[str]] = defaultdict(set)
    for c in sel.label_constraints:
        if c.operator == _LABEL_OPERATOR_IN:
            in_by_key[c.label_key].append(set(c.label_values))
        elif c.operator == _LABEL_OPERATOR_NOT_IN:
            not_in_by_key[c.label_key].update(c.label_values)
        elif c.operator == _LABEL_OPERATOR_UNSPECIFIED:
            return set(), set()

    for lk, in_sets in in_by_key.items():
        if not (set.intersection(*in_sets) - not_in_by_key.get(lk, set())):
            return set(), set()

    if key in in_by_key:
        return (
            set.intersection(*in_by_key[key]) - not_in_by_key.get(key, set()),
            set(),
        )
    return None, set(not_in_by_key.get(key, ()))


def _intersect_label_filter(
    a: Tuple[Optional[Set[str]], Set[str]],
    b: Tuple[Optional[Set[str]], Set[str]],
) -> Tuple[Optional[Set[str]], Set[str]]:
    """Intersect two `(allowed, forbidden)` label filters."""
    a_allowed, a_forb = a
    b_allowed, b_forb = b
    if a_allowed is None and b_allowed is None:
        return None, a_forb | b_forb
    if a_allowed is None:
        assert b_allowed is not None
        return b_allowed - a_forb, set()
    if b_allowed is None:
        return a_allowed - b_forb, set()
    return a_allowed & b_allowed, set()


def _request_label_filter(
    req: ResourceRequest, key: str
) -> Tuple[Optional[Set[str]], Set[str]]:
    """Return `(allowed, forbidden)` for `key` on a gang bundle `ResourceRequest`.

    Per `autoscaler.proto`, a gang bundle's `ResourceRequest` carries at most one
    `LabelSelector` (placement-group fallbacks live at the `BundleSelector` level).
    If multiple selectors are supplied, return `(None, set())` conservatively so
    pre-filtering never falsely prunes a valid domain.
    """
    if len(req.label_selectors) != 1:
        return None, set()
    return _selector_key_filter(req.label_selectors[0], key)


def _max_bundles_per_node(requests: List[ResourceRequest]) -> int:
    """Return an upper bound on how many of `requests` can share one node."""
    anti_counts = Counter(
        tag
        for r in requests
        for tag in {
            (c.anti_affinity.label_name, c.anti_affinity.label_value)
            for c in r.placement_constraints
            if c.HasField("anti_affinity")
        }
    )
    candidate_keys = {
        c.label_key
        for r in requests
        for sel in r.label_selectors
        for c in sel.label_constraints
        if c.operator == _LABEL_OPERATOR_IN
    }
    cap = len(requests) - max(anti_counts.values(), default=1) + 1
    for key in candidate_keys:
        unpinned = 0
        by_val: Counter = Counter()
        for r in requests:
            allowed, _ = _request_label_filter(r, key)
            if allowed is None:
                unpinned += 1
            else:
                by_val.update(allowed)
        cap = min(cap, unpinned + max(by_val.values(), default=0))
    return cap


def _has_domain_spare_capacity(
    domain_nodes: List[SchedulingNode],
    requests: List[ResourceRequest],
) -> bool:
    """Return whether at least one node in `domain_nodes` can fit at least
    one request in `requests` using its remaining capacity and placement rules."""
    for node in domain_nodes:
        avail = node.get_ippr_effective_available(ResourceRequestSource.PENDING_DEMAND)
        for req in requests:
            if node._schedulable_selector(req, avail) is not None:
                return True
    return False


def _add_label_constraints_to_requests(
    requests: List[ResourceRequest],
    constraints: List[LabelSelectorConstraint],
) -> List[ResourceRequest]:
    """Return copies of `requests` with `constraints` added to each request's
    label selectors."""
    updated = []
    for req in requests:
        rc = copy.deepcopy(req)
        if rc.label_selectors:
            for sel in rc.label_selectors:
                sel.label_constraints.extend(constraints)
        else:
            rc.label_selectors.add(label_constraints=constraints)
        updated.append(rc)
    return updated


def _is_worker_index_in_range(val: str, workers_per_replica: int) -> bool:
    """Return whether `val` is a canonical planned worker index `< workers_per_replica`."""
    return (
        val.isascii()
        and val.isdigit()
        and str(int(val)) == val
        and int(val) < workers_per_replica
    )


def _unpack_bundle_selector(
    bs: BundleSelector,
) -> Tuple[List[ResourceRequest], Optional[LocalityRequirement]]:
    """Extract bundle requests and any active STRICT_PACK locality requirement."""
    loc: Optional[LocalityRequirement] = None
    if bs.HasField("locality_requirement"):
        cand = bs.locality_requirement
        if (
            cand.locality_constraint.placement_strategy == PlacementStrategy.STRICT_PACK
            and cand.locality_constraint.label_name
        ):
            loc = cand
    return list(bs.resource_requests), loc


def _unpack_gang_request(
    req: GangResourceRequest,
) -> Tuple[List[ResourceRequest], Optional[LocalityRequirement]]:
    """Extract primary bundle requests and any active STRICT_PACK locality requirement."""
    if req.bundle_selectors:
        return _unpack_bundle_selector(req.bundle_selectors[0])
    # Use legacy field if `bundle_selectors` not provided.
    return list(req.requests), None


def _gang_domain_filter(
    loc: LocalityRequirement, requests: List[ResourceRequest]
) -> Tuple[Optional[Set[str]], Set[str]]:
    """Return the `(allowed, forbidden)` locality-domain filter of a gang."""
    loc_key = loc.locality_constraint.label_name
    agg = _selector_key_filter(loc.label_selector, loc_key)
    for r in requests:
        agg = _intersect_label_filter(agg, _request_label_filter(r, loc_key))
    return agg


def _gang_request_sort_key(req: GangResourceRequest) -> Tuple:
    """Return the sort key for scheduling `GangResourceRequest`s.

    Sorts by:
      1. Whether the gang is pinned to a non-empty set of locality domains.
      2. Number of label constraints on the locality requirement (at least 1
         when pinned via per-bundle selectors).
      3. Total placement and locality constraints across bundles.
      4. Number of resource requests in the gang.
    """
    requests, locality_req = _unpack_gang_request(req)
    total_placement_constraints = sum(len(r.placement_constraints) for r in requests)
    is_pinned = False
    locality_label_constraints = 0
    if locality_req is not None:
        total_placement_constraints += len(requests)
        allowed, _ = _gang_domain_filter(locality_req, requests)
        is_pinned = bool(allowed)
        locality_label_constraints = len(locality_req.label_selector.label_constraints)
        if locality_label_constraints == 0 and is_pinned:
            locality_label_constraints = 1
    return (
        is_pinned,
        locality_label_constraints,
        total_placement_constraints,
        len(requests),
    )


def _pinned_gang_specs(
    gang_requests: List[GangResourceRequest],
) -> List[Tuple[str, Set[str], List[ResourceRequest]]]:
    """Return `(loc_key, allowed_vals, combined_reqs)` for pinned gangs."""
    specs: List[Tuple[str, Set[str], List[ResourceRequest]]] = []
    for req in gang_requests:
        raw_reqs, loc = _unpack_gang_request(req)
        if not raw_reqs or loc is None:
            continue
        reqs = ResourceRequestUtil.combine_requests_with_affinity(raw_reqs)
        allowed, _ = _gang_domain_filter(loc, reqs)
        if not allowed:
            continue
        if loc.label_selector.label_constraints:
            reqs = _add_label_constraints_to_requests(
                reqs, loc.label_selector.label_constraints
            )
        specs.append((loc.locality_constraint.label_name, allowed, reqs))
    return specs


def _protected_pinned_node_ids(
    nodes: List[SchedulingNode],
    pinned_gang_specs: List[Tuple[str, Set[str], List[ResourceRequest]]],
    is_active_fn: Callable[[SchedulingNode], bool],
) -> Set[int]:
    """Return `id(node)` for nodes protected from idle/pending-idle termination
    by an infeasible pinned gang.

    A candidate node is protected by pinned gang `G` on `(loc_key, val)` iff:
      1. It carries `loc_key = val` in `G`'s allowed domain set and can fit at
         least one unplaced bundle of `G` (including IPPR capacity and exact
         bundle label selectors).
      2. A distinct active peer unit in `(loc_key, val)` has total capacity
         compatible with at least one unplaced bundle of `G`. Matching peers
         on resource fit only avoids false negatives when surviving placed
         bundles carry different per-bundle selectors than the unplaced ones.
    """
    if not pinned_gang_specs:
        return set()

    def _unit_key(node: SchedulingNode) -> object:
        if node.replica_id is not None:
            return (node.node_type, node.replica_id)
        if node.cloud_instance_id:
            return (node.node_type, node.cloud_instance_id)
        return id(node)

    live_workers = [
        n
        for n in nodes
        if n.node_kind != NodeKind.HEAD
        and n.status != SchedulingNodeStatus.TO_TERMINATE
        and not n.is_leaving
    ]
    protected: Set[int] = set()
    for loc_key, allowed_vals, reqs in pinned_gang_specs:
        active_units_by_val: Dict[str, Set[object]] = defaultdict(set)
        for n in live_workers:
            val = n.labels.get(loc_key)
            if val not in allowed_vals or not is_active_fn(n):
                continue
            max_res = n.get_ippr_max_resources()
            if any(_fits(max_res, req.resources_bundle) for req in reqs):
                active_units_by_val[val].add(_unit_key(n))
        if not active_units_by_val:
            continue
        for n in live_workers:
            if id(n) in protected:
                continue
            val = n.labels.get(loc_key)
            if not val:
                continue
            active_peers = active_units_by_val.get(val)
            if not active_peers or active_peers == {_unit_key(n)}:
                continue
            avail = n.get_ippr_effective_available(ResourceRequestSource.PENDING_DEMAND)
            if any(n._schedulable_selector(req, avail) is not None for req in reqs):
                protected.add(id(n))
    return protected


def _dedup_multihost_nodes(
    nodes: List[SchedulingNode],
    replica_sizes: Dict[NodeType, int],
) -> Tuple[List[SchedulingNode], List[SchedulingNode]]:
    """Deduplicate multi-worker rows sharing one `(node_type, cloud_instance_id)`.

    During an in-place worker raylet restart, two `RAY_RUNNING` rows temporarily
    share one cloud pod. Keeping one conservative representative per physical pod
    prevents locality gang search from fitting extra bundles onto duplicate rows.

    Returns `(deduped_nodes, skipped_duplicates)`.
    """
    if not replica_sizes:
        return list(nodes), []
    best_by_key: Dict[Tuple[NodeType, str], Tuple[Tuple, int]] = {}
    skipped_indices: Set[int] = set()
    for idx, node in enumerate(nodes):
        if (
            node.cloud_instance_id
            and node.node_kind != NodeKind.HEAD
            and node.node_type in replica_sizes
            and node.status != SchedulingNodeStatus.TO_TERMINATE
            and not node.is_leaving
        ):
            key = (node.node_type, node.cloud_instance_id)
            avail = node.get_available_resources(ResourceRequestSource.PENDING_DEMAND)
            pos_totals = [
                (k, tot) for k, tot in node.total_resources.items() if tot > 0
            ]
            norm_avail = (
                sum(avail.get(k, 0.0) / tot for k, tot in pos_totals) / len(pos_totals)
                if pos_totals
                else 0.0
            )
            rank = (
                not node.is_running,
                not node.is_running_with_used_resources(),
                norm_avail,
                node.im_instance_id or "",
                idx,
            )
            prev = best_by_key.get(key)
            if prev is None:
                best_by_key[key] = (rank, idx)
            elif rank < prev[0]:
                skipped_indices.add(prev[1])
                best_by_key[key] = (rank, idx)
            else:
                skipped_indices.add(idx)
    if not skipped_indices:
        return list(nodes), []
    deduped = [n for i, n in enumerate(nodes) if i not in skipped_indices]
    skipped = [n for i, n in enumerate(nodes) if i in skipped_indices]
    return deduped, skipped


def _domain_fits_resource_totals(
    pool: List[SchedulingNode],
    req_resource_totals: Dict[str, float],
    resource_shapes: List[Dict[str, float]],
    min_nodes_needed: int,
) -> bool:
    """Fast aggregate resource and schedulable host-count check before full scheduling."""
    if len(pool) < min_nodes_needed:
        return False
    eff_avail = [
        n.get_ippr_effective_available(ResourceRequestSource.PENDING_DEMAND)
        for n in pool
    ]
    for k, needed in req_resource_totals.items():
        supply = math.fsum(
            a.get(k, 1.0 if k.startswith(IMPLICIT_RESOURCE_PREFIX) else 0.0)
            for a in eff_avail
        )
        # Use a scale-aware tolerance so large byte/credit sums whose ULP
        # exceeds RESOURCE_EPSILON defer near-equal totals to exact packing.
        if supply < needed and not math.isclose(
            supply, needed, rel_tol=1e-12, abs_tol=RESOURCE_EPSILON
        ):
            return False
    fit_nodes = 0
    for a in eff_avail:
        if ResourceRequestUtil.can_fit_any_request(a, resource_shapes):
            fit_nodes += 1
            if fit_nodes >= min_nodes_needed:
                return True
    return False


def _count_pending_usage(nodes: Iterable[SchedulingNode]) -> Tuple[int, int]:
    """Return `(total_pending_requests, used_pending_nodes)` across non-running nodes."""
    reqs = 0
    used = 0
    for n in nodes:
        if not n.is_running:
            c = len(n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND))
            if c:
                reqs += c
                used += 1
    return reqs, used


@dataclass
class _GangPlacement:
    rank: Tuple
    added: List[SchedulingNode]
    replaced: List[SchedulingNode]


@dataclass
class _GangSearch:
    """Evaluates single-domain and unlabeled gang placements for a STRICT_PACK request."""

    gang_ctx: "ResourceDemandScheduler.ScheduleContext"
    all_nodes: List[SchedulingNode]
    skipped_dup_nodes: List[SchedulingNode]
    requests: List[ResourceRequest]
    locality_label: str
    min_nodes_needed: int
    domains: Dict[str, List[SchedulingNode]]
    static_domains: Set[str]
    indexed_types: Set[NodeType]
    exclusive_domain_type_set: Set[NodeType]
    unlabeled_candidate_types: List[NodeType]
    unlabeled_pending_by_type: Dict[NodeType, List[SchedulingNode]]
    try_schedule_fn: Callable
    worker_node_types: Dict[NodeType, NodeTypeConfig]
    pinned: bool = False
    best: Optional[_GangPlacement] = None

    def __post_init__(self) -> None:
        self.node_type_configs = self.gang_ctx.get_node_type_configs()
        self.node_type_available = self.gang_ctx.get_node_type_available()
        self.availabilities = self.gang_ctx.get_cloud_resource_availabilities()
        self.recoverable = self.gang_ctx.get_recoverable_resource_availabilities()
        self.headroom = self.gang_ctx.get_headroom()
        req_resource_parts: Dict[str, List[float]] = defaultdict(list)
        for req in self.requests:
            for res_name, qty in req.resources_bundle.items():
                if qty > 0:
                    req_resource_parts[res_name].append(qty)
        self.req_resource_totals: Dict[str, float] = {
            k: math.fsum(v) for k, v in req_resource_parts.items()
        }
        self.shapes = ResourceRequestUtil.collect_unique_resource_shapes(self.requests)

    def node_type_rank(self, nt: NodeType) -> Tuple[float, int, float]:
        cfg = self.node_type_configs.get(nt)
        return (
            self.recoverable.get(nt, 1.0),
            cfg.priority if cfg else 0,
            self.availabilities.get(nt, 1.0),
        )

    def domain_rank(self, domain_val: str) -> Tuple:
        domain_nodes = self.domains.get(domain_val, [])
        nts = {n.node_type for n in domain_nodes if n.node_kind != NodeKind.HEAD} | {
            nt
            for nt, cfg in self.worker_node_types.items()
            if cfg.labels.get(self.locality_label) == domain_val
            or (
                nt in self.indexed_types
                and _is_worker_index_in_range(domain_val, cfg.workers_per_replica)
            )
        }
        if not nts:
            nts = {n.node_type for n in domain_nodes}
        has_running = any(n.is_running for n in domain_nodes)
        best_prog = min(
            (_boot_progress_rank(n) for n in domain_nodes if not n.is_running),
            default=-1 if has_running else 5,
        )
        return (
            not has_running,
            not any(n.status == SchedulingNodeStatus.SCHEDULABLE for n in domain_nodes),
            best_prog,
            tuple(
                -x for x in max(map(self.node_type_rank, nts), default=(0.0, 0, 0.0))
            ),
            domain_val,
        )

    def _consider(
        self,
        target_domain: str,
        added: List[SchedulingNode],
        replaced: List[SchedulingNode],
        is_static: bool = False,
    ) -> bool:
        # A skipped duplicate still counts as a running label observation for
        # the static trial, even though only one row can supply capacity.
        observed = chain(added, self.skipped_dup_nodes) if is_static else added
        has_running = any(
            n.is_running
            and n.labels.get(self.locality_label) == target_domain
            and n.status != SchedulingNodeStatus.TO_TERMINATE
            and not n.is_leaving
            for n in observed
        )
        cand_pend, cand_used_pend = _count_pending_usage(added)
        base_pend, base_used_pend = _count_pending_usage(replaced)
        num_to_launch = len(added) - len(replaced)
        new_pending_reqs = cand_pend - base_pend
        new_used_pending = cand_used_pend - base_used_pend
        launch_neg_rank = (0.0, 0, 0.0)
        if num_to_launch > 0:
            launched = Counter(
                n.node_type for n in added if n.status == SchedulingNodeStatus.TO_LAUNCH
            ) - Counter(
                n.node_type
                for n in replaced
                if n.status == SchedulingNodeStatus.TO_LAUNCH
            )
            r0, r1, r2 = min(map(self.node_type_rank, launched))
            launch_neg_rank = (-r0, -r1, -r2)
        # Prefer 0-launch placements, then non-stocked-out types (-recoverable),
        # then fewer launches over priority/availability so gang packing minimizes
        # newly launched nodes (unlike per-node _sched_best_node).
        rank_key = (
            num_to_launch > 0,
            launch_neg_rank[0],
            num_to_launch,
            launch_neg_rank[1:],
            new_pending_reqs,
            not has_running,
            new_used_pending,
        )
        if self.best is None or rank_key < self.best.rank:
            self.best = _GangPlacement(rank_key, added, replaced)
        return num_to_launch == 0 and new_pending_reqs == 0

    def best_nodes(self) -> List[SchedulingNode]:
        assert self.best is not None
        rep_ids = {id(n) for n in self.best.replaced}
        return [n for n in self.all_nodes if id(n) not in rep_ids] + self.best.added

    @staticmethod
    def _prep_siblings(
        pending_siblings: List[SchedulingNode],
        locality_label: str,
        domain_val: str,
    ) -> List[SchedulingNode]:
        siblings = copy.deepcopy(pending_siblings)
        for sib in siblings:
            sib.labels[_TRIAL_SIBLING_KEY] = ""
            sib.labels[locality_label] = domain_val
        return siblings

    @staticmethod
    def _restore_unused_sibling_labels(
        scheduled: List[SchedulingNode], locality_label: str
    ) -> None:
        used_replicas = {
            (n.node_type, n.replica_id)
            for n in scheduled
            if n.replica_id is not None
            and n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
        }
        for n in scheduled:
            if n.labels.pop(_TRIAL_SIBLING_KEY, None) is None:
                continue
            if not n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND) and (
                n.replica_id is None or (n.node_type, n.replica_id) not in used_replicas
            ):
                n.labels.pop(locality_label, None)

    def schedule_in_domain(
        self,
        domain_nodes: List[SchedulingNode],
        replaced: List[SchedulingNode],
        pending_siblings: List[SchedulingNode],
        domain_val: str,
    ):
        """Schedule `self.requests` within a single domain and any booting
        `pending_siblings` without launching new nodes. Returns `(scheduled, replaced)`,
        or None if the gang does not fit."""
        orig_replaced = list(replaced)
        running = [n for n in domain_nodes if n.is_running]
        non_running = [n for n in domain_nodes if not n.is_running]
        if running and non_running:
            sched_run, inf_run = self.try_schedule_fn(
                self.gang_ctx.restricted_to(running),
                self.requests,
                ResourceRequestSource.PENDING_DEMAND,
            )
            if not inf_run:
                return sched_run + copy.deepcopy(non_running), orig_replaced

        ordered_domain = running + sorted(non_running, key=_boot_progress_rank)
        scheduled, infeasible = self.try_schedule_fn(
            self.gang_ctx.restricted_to(ordered_domain),
            self.requests,
            ResourceRequestSource.PENDING_DEMAND,
        )
        if infeasible and pending_siblings:
            scheduled, infeasible = self.try_schedule_fn(
                self.gang_ctx.restricted_to(
                    ordered_domain
                    + _GangSearch._prep_siblings(
                        pending_siblings, self.locality_label, domain_val
                    )
                ),
                self.requests,
                ResourceRequestSource.PENDING_DEMAND,
            )
            replaced = orig_replaced + list(pending_siblings)
            if not infeasible:
                _GangSearch._restore_unused_sibling_labels(
                    scheduled, self.locality_label
                )
        if infeasible:
            return None
        return scheduled, list(replaced)

    def _collect_pending_siblings(
        self, domain_nodes: List[SchedulingNode], domain_val: str
    ) -> List[SchedulingNode]:
        if (
            not self.unlabeled_pending_by_type
            or not domain_nodes
            or domain_val.startswith(PENDING_DOMAIN_PREFIX)
            or any(
                dn.node_type in self.exclusive_domain_type_set for dn in domain_nodes
            )
        ):
            return []
        domain_types = sorted(
            {dn.node_type for dn in domain_nodes},
            key=self.node_type_rank,
            reverse=True,
        )
        extra_types = (
            []
            if self.pinned
            else sorted(
                self.unlabeled_candidate_types,
                key=self.node_type_rank,
                reverse=True,
            )
        )
        candidate_types = dict.fromkeys(domain_types + extra_types)
        siblings: List[SchedulingNode] = []
        for nt in candidate_types:
            if self.locality_label in self.gang_ctx.get_suppressed_runtime_keys(nt):
                continue
            siblings.extend(
                sorted(
                    self.unlabeled_pending_by_type.get(nt, ()),
                    key=_boot_progress_rank,
                )
            )
        if not siblings or (
            not self.pinned
            and not _has_domain_spare_capacity(domain_nodes, self.requests)
        ):
            return []
        return siblings

    def _evaluate_dynamic_domain(
        self,
        domain_nodes: List[SchedulingNode],
        originals: List[SchedulingNode],
        pending_siblings: List[SchedulingNode],
        domain_val: str,
    ) -> bool:
        pool = (
            domain_nodes if not pending_siblings else (domain_nodes + pending_siblings)
        )
        if not _domain_fits_resource_totals(
            pool,
            self.req_resource_totals,
            self.shapes,
            self.min_nodes_needed,
        ):
            return False
        dom_res = self.schedule_in_domain(
            domain_nodes,
            originals,
            pending_siblings,
            domain_val,
        )
        if dom_res is None:
            return False
        added_nodes, replaced_nodes = dom_res
        return self._consider(domain_val, added=added_nodes, replaced=replaced_nodes)

    def _requests_already_pinned_to(self, domain_val: str) -> bool:
        return self.pinned and all(
            _request_label_filter(r, self.locality_label)[0] == {domain_val}
            for r in self.requests
        )

    def _static_trial(
        self, domain_nodes: List[SchedulingNode], domain_val: str
    ) -> "ResourceDemandScheduler.ScheduleContext":
        # _try_schedule prefers siblings of committed replicas. Other domains
        # can affect that preference only for multi-worker types in this trial.
        replica_types = self.gang_ctx.get_multihost_replica_sizes().keys() & {
            n.node_type for n in domain_nodes
        }
        if replica_types:
            nodes = [
                n
                for n in self.gang_ctx.peek_nodes()
                if n.node_type in replica_types
                or n.labels.get(self.locality_label) == domain_val
            ]
        else:
            nodes = sorted(domain_nodes, key=lambda n: not n.is_running)

        # assign_planned_slots can supply a worker index at launch even when
        # the worker group has no fixed label for this key.
        available = {}
        for nt, count in self.node_type_available.items():
            cfg = self.node_type_configs[nt]
            if cfg.labels.get(self.locality_label) == domain_val or (
                nt in self.indexed_types
                and _is_worker_index_in_range(domain_val, cfg.workers_per_replica)
            ):
                available[nt] = count
        return self.gang_ctx.restricted_to(nodes, node_type_available=available)

    def evaluate_existing_domains(self, existing_domains: List[str]) -> bool:
        """Evaluate existing domains; return True on optimal 0-launch running hit."""
        for domain_val in existing_domains:
            domain_nodes = self.domains.get(domain_val, [])
            if domain_nodes and self._evaluate_dynamic_domain(
                domain_nodes,
                domain_nodes,
                self._collect_pending_siblings(domain_nodes, domain_val),
                domain_val,
            ):
                return True
            # A launch cannot beat a placement on existing capacity.
            if domain_val not in self.static_domains or (
                self.best is not None and not self.best.rank[0]
            ):
                continue
            trial = self._static_trial(domain_nodes, domain_val)
            can_launch_any = any(
                cnt >= self.node_type_configs[nt].workers_per_replica
                and (
                    self.headroom is None
                    or self.headroom >= self.node_type_configs[nt].workers_per_replica
                )
                for nt, cnt in trial.get_node_type_available().items()
            )
            if not can_launch_any and not _domain_fits_resource_totals(
                domain_nodes,
                self.req_resource_totals,
                self.shapes,
                self.min_nodes_needed,
            ):
                continue
            domain_reqs = (
                self.requests
                if self._requests_already_pinned_to(domain_val)
                else _add_label_constraints_to_requests(
                    self.requests,
                    [
                        LabelSelectorConstraint(
                            label_key=self.locality_label,
                            operator=_LABEL_OPERATOR_IN,
                            label_values=[domain_val],
                        )
                    ],
                )
            )
            nodes, infeasible = self.try_schedule_fn(
                trial, domain_reqs, ResourceRequestSource.PENDING_DEMAND
            )
            if not infeasible and self._consider(
                domain_val,
                added=nodes,
                replaced=trial.peek_nodes(),
                is_static=True,
            ):
                return True
        return False

    def schedule_unlabeled_for_node_type(self, nt: NodeType) -> None:
        """Evaluate unlabeled/scale-from-zero gang placement for one candidate node type."""
        pool = self.unlabeled_pending_by_type.get(nt, [])
        size = self.node_type_configs[nt].workers_per_replica
        avail = self.node_type_available.get(nt, 0)
        can_launch = (
            (self.best is None or self.best.rank[0])
            and avail >= size
            and (self.headroom is None or self.headroom >= size)
        )
        if not pool and not can_launch:
            return
        nt_ctx = self.gang_ctx.restricted_to(
            pool,
            node_type_available={nt: avail} if can_launch else None,
        )
        scheduled, infeasible = self.try_schedule_fn(
            nt_ctx, self.requests, ResourceRequestSource.PENDING_DEMAND
        )
        if infeasible:
            return
        pending_domain = self.gang_ctx.new_pending_domain(nt)
        sched_rids = {
            n.replica_id
            for n in scheduled
            if n.replica_id is not None
            and n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
        }
        for n in scheduled:
            if (
                n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
                or n.replica_id in sched_rids
            ):
                n.labels[self.locality_label] = pending_domain
        self._consider(pending_domain, added=scheduled, replaced=pool)


def _try_schedule_bundle_selector(
    ctx: "ResourceDemandScheduler.ScheduleContext",
    bundle_selector: BundleSelector,
    *,
    try_schedule_fn: Callable,
) -> Tuple[List[SchedulingNode], List[ResourceRequest]]:
    """Schedule all bundles of `bundle_selector` atomically, placing `STRICT_PACK`
    locality gangs within a single value of the locality label."""
    raw_requests, locality_req = _unpack_bundle_selector(bundle_selector)
    requests = ResourceRequestUtil.combine_requests_with_affinity(raw_requests)
    if not requests or locality_req is None:
        return try_schedule_fn(ctx, requests, ResourceRequestSource.PENDING_DEMAND)

    locality_label = locality_req.locality_constraint.label_name
    pinned_opt, excluded_domains = _gang_domain_filter(locality_req, requests)
    pinned = pinned_opt is not None
    pinned_domains = pinned_opt or set()
    if locality_req.label_selector.label_constraints:
        requests = _add_label_constraints_to_requests(
            requests, locality_req.label_selector.label_constraints
        )

    # Read-only view; candidate trials deepcopy only the nodes they mutate.
    all_nodes = ctx.peek_nodes()
    if pinned and not pinned_domains:
        return all_nodes, requests
    node_type_configs = ctx.get_node_type_configs()
    max_bundles_per_node = _max_bundles_per_node(requests)
    if max_bundles_per_node <= 0:
        return all_nodes, requests

    replica_sizes = ctx.get_multihost_replica_sizes()
    dedup_nodes, skipped_dup_nodes = _dedup_multihost_nodes(all_nodes, replica_sizes)

    domains: Dict[str, List[SchedulingNode]] = defaultdict(list)
    for node in dedup_nodes:
        domain_val = node.labels.get(locality_label)
        if (
            domain_val
            and node.status != SchedulingNodeStatus.TO_TERMINATE
            and not node.is_leaving
        ):
            domains[domain_val].append(node)
    # Exclude non-launchable head-only node types (AutoscalingConfig adds +1 to
    # the head type's max_worker_nodes, so head-only types have max_worker_nodes == 1)
    # and scaled-to-zero static worker groups whose only pods are leaving or
    # TO_TERMINATE, so they do not pollute static_domains, declaring_types, or
    # domain_rank.
    head_types = {n.node_type for n in dedup_nodes if n.node_kind == NodeKind.HEAD}
    live_worker_types = {
        n.node_type
        for n in dedup_nodes
        if n.node_kind != NodeKind.HEAD
        and n.status != SchedulingNodeStatus.TO_TERMINATE
        and not n.is_leaving
    }
    worker_node_types = {
        nt: cfg
        for nt, cfg in node_type_configs.items()
        if cfg.max_worker_nodes
        > (1 if (cfg.is_head_node_type or nt in head_types) else 0)
        or nt in live_worker_types
    }
    static_domains = {
        cfg.labels[locality_label]
        for cfg in worker_node_types.values()
        if cfg.labels.get(locality_label)
    }
    indexed_types = {
        nt
        for nt, cfg in worker_node_types.items()
        if cfg.replica_config is not None
        and cfg.replica_config.worker_index_label_key == locality_label
        and not cfg.labels.get(locality_label)
        and locality_label not in ctx.get_suppressed_runtime_keys(nt)
    }
    if indexed_types:
        referenced_vals: Set[str] = set(domains.keys())
        if pinned:
            referenced_vals |= pinned_domains
        else:
            for sel in (
                locality_req.label_selector,
                *(s for r in requests for s in r.label_selectors),
            ):
                for c in sel.label_constraints:
                    if c.label_key == locality_label:
                        referenced_vals.update(c.label_values)
        sizes = sorted(
            {worker_node_types[nt].workers_per_replica for nt in indexed_types}
        )
        max_indexed_size = sizes[-1]
        for val in referenced_vals:
            if val not in excluded_domains and _is_worker_index_in_range(
                val, max_indexed_size
            ):
                static_domains.add(val)
        if not pinned:
            # Seed slot 0 (which keeps head_resources) plus one unoccupied
            # non-head index per distinct replica-size interval so larger types
            # are tried independently of smaller or fixed-label groups.
            occupied = static_domains | referenced_vals | excluded_domains
            static_domains.add("0")
            for lo, hi in zip([1, *sizes[:-1]], sizes):
                for i in range(lo, hi):
                    val = str(i)
                    if val not in occupied:
                        static_domains.add(val)
                        break
    exclusive_domain_types = [
        nt
        for nt, cfg in worker_node_types.items()
        if cfg.domain_label_key == locality_label and not cfg.labels.get(locality_label)
    ]
    exclusive_domain_type_set = set(exclusive_domain_types)
    declaring_types = {
        nt
        for nt, cfg in worker_node_types.items()
        if cfg.labels.get(locality_label) or cfg.domain_label_key == locality_label
    } | indexed_types
    running_by_type: Dict[NodeType, List[SchedulingNode]] = defaultdict(list)
    for n in dedup_nodes:
        if (
            n.node_kind != NodeKind.HEAD
            and n.is_running
            and n.status != SchedulingNodeStatus.TO_TERMINATE
            and not n.is_leaving
        ):
            running_by_type[n.node_type].append(n)
    observed_missing_label_types = {
        nt
        for nt, r_nodes in running_by_type.items()
        if nt in worker_node_types
        and count_replica_slots(r_nodes, replica_sizes)
        >= worker_node_types[nt].workers_per_replica
        and not any(m.labels.get(locality_label) for m in r_nodes)
    }
    unlabeled_candidate_types = [
        nt
        for nt, cfg in worker_node_types.items()
        if not cfg.labels.get(locality_label)
        and nt not in exclusive_domain_type_set
        and nt not in indexed_types
        and (not declaring_types or nt in declaring_types)
        and nt not in observed_missing_label_types
        and locality_label not in ctx.get_suppressed_runtime_keys(nt)
    ]

    candidate_domains = (domains.keys() | static_domains) - excluded_domains
    if pinned:
        candidate_domains &= pinned_domains
    static_sched_nodes = [n for n in dedup_nodes if not n.is_leaving]
    gang_ctx = (
        ctx.with_ordered_nodes(
            sorted(static_sched_nodes, key=lambda n: not n.is_running)
        )
        if candidate_domains & static_domains
        else ctx
    )
    unlabeled_pending_by_type: Dict[NodeType, List[SchedulingNode]] = defaultdict(list)
    for n in dedup_nodes:
        if (
            n.node_kind == NodeKind.HEAD
            or n.node_type in exclusive_domain_type_set
            or n.status == SchedulingNodeStatus.TO_TERMINATE
            or n.is_running
            or n.is_leaving
            or n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
        ):
            continue
        if not n.labels.get(locality_label):
            unlabeled_pending_by_type[n.node_type].append(n)

    search = _GangSearch(
        gang_ctx=gang_ctx,
        all_nodes=all_nodes,
        skipped_dup_nodes=skipped_dup_nodes,
        requests=requests,
        locality_label=locality_label,
        min_nodes_needed=math.ceil(len(requests) / max_bundles_per_node),
        domains=domains,
        static_domains=static_domains,
        indexed_types=indexed_types,
        exclusive_domain_type_set=exclusive_domain_type_set,
        unlabeled_candidate_types=unlabeled_candidate_types,
        unlabeled_pending_by_type=unlabeled_pending_by_type,
        try_schedule_fn=try_schedule_fn,
        pinned=pinned,
        worker_node_types=worker_node_types,
    )

    existing_domains = sorted(candidate_domains, key=search.domain_rank)
    if search.evaluate_existing_domains(existing_domains):
        return search.best_nodes(), []

    if not pinned:
        if search.best is None or search.best.rank[0]:
            for nt in sorted(
                exclusive_domain_types,
                key=search.node_type_rank,
                reverse=True,
            ):
                if locality_label in gang_ctx.get_suppressed_runtime_keys(nt):
                    continue
                size = node_type_configs[nt].workers_per_replica
                if search.node_type_available.get(nt, 0) >= size and (
                    search.headroom is None or search.headroom >= size
                ):
                    rep_nodes = gang_ctx.make_replica_nodes(nt)
                    assert rep_nodes[0].replica_id is not None
                    search._evaluate_dynamic_domain(
                        rep_nodes, [], [], rep_nodes[0].replica_id
                    )

        for nt in sorted(
            unlabeled_candidate_types, key=search.node_type_rank, reverse=True
        ):
            search.schedule_unlabeled_for_node_type(nt)

    return (
        (search.best_nodes(), []) if search.best is not None else (all_nodes, requests)
    )
