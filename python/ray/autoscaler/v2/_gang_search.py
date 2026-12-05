from __future__ import annotations

import copy
import math
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable, Dict, Iterable, List, Optional, Set, Tuple

from ray._raylet import IMPLICIT_RESOURCE_PREFIX
from ray.autoscaler.v2.instance_manager.config import NodeTypeConfig
from ray.autoscaler.v2.schema import (
    NodeType,
    ResourceRequestSource,
    SchedulingNodeStatus,
)
from ray.autoscaler.v2.utils import ResourceRequestUtil
from ray.core.generated.autoscaler_pb2 import (
    GangResourceRequest,
    LocalityRequirement,
    ResourceRequest,
)
from ray.core.generated.common_pb2 import (
    LabelSelectorConstraint,
    LabelSelectorOperator,
    PlacementStrategy,
)

if TYPE_CHECKING:
    from ray.autoscaler.v2.scheduler import ResourceDemandScheduler, SchedulingNode

# Protobuf enum attribute lookups are slow, so hoist the ones used per label check.
_LABEL_OPERATOR_IN = LabelSelectorOperator.LABEL_OPERATOR_IN
_LABEL_OPERATOR_NOT_IN = LabelSelectorOperator.LABEL_OPERATOR_NOT_IN

# Synthetic domain and replica IDs assigned in-memory to unregistered nodes
# during a schedule() pass (never serialized to LaunchRequest). Leading NUL
# prevents collisions with valid user label values.
_PENDING_DOMAIN_PREFIX = "\x00pending_domain_"

# Floating-point tolerance for comparing accumulated label selector scores.
_LABEL_SCORE_TOL = 1e-9

# Floating-point tolerance for comparing resource quantities.
_RESOURCE_EPSILON = 1e-9


def _collect_unique_resource_shapes(
    requests: List["ResourceRequest"],
) -> List[Dict[str, float]]:
    """Collect unique resource shapes from all requests for feasibility checks.

    Returns a deduplicated list of resource bundles (shapes). Each shape is a
    dict mapping resource names to their required amounts. Used by
    _can_fit_any_request to perform per-shape AND checks.
    """
    seen = set()
    shapes = []
    for r in requests:
        bundle = {k: v for k, v in r.resources_bundle.items() if v > 0}
        # An empty shape ({}) fits on any node, so keep it as a shape:
        # dropping it would let the pre-filter reject nodes that could
        # actually schedule zero-resource requests.
        key = frozenset(bundle.items())
        if key not in seen:
            seen.add(key)
            shapes.append(bundle)
    return shapes


def _can_fit_any_request(
    available: Dict[str, float],
    resource_shapes: List[Dict[str, float]],
) -> bool:
    """Quick pre-check: can this node possibly fit any pending request?

    Returns False only when the node definitely cannot schedule any request.
    For each unique request shape, checks that ALL resource dimensions are
    satisfied simultaneously (AND within a shape, OR across shapes).

    This is a conservative check (no false negatives): it ignores placement
    constraints and labels, so if it returns True the node may or may not
    actually fit a request (try_schedule decides precisely).

    Runs in O(S * D) where S is the number of unique shapes (typically small)
    and D is the number of resource dimensions per shape (typically 2-4).
    """
    if not resource_shapes:
        return True

    for shape in resource_shapes:
        if all(
            available.get(k, 1.0 if k.startswith(IMPLICIT_RESOURCE_PREFIX) else 0.0)
            >= v
            for k, v in shape.items()
        ):
            return True
    return False


def _selector_key_filter(sel, key: str) -> Tuple[Optional[Set[str]], Set[str]]:
    """Return `(allowed, forbidden)` for `key` under a single label selector.

    Returns `(set(), set())` when `sel` is globally unsatisfiable on any key
    or contains an unsupported operator; `(F, set())` when `key` is restricted
    to finite set `F`; or `(None, N)` when `key` is co-finite (`U \\ N`).
    """
    in_by_key: Dict[str, List[Set[str]]] = defaultdict(list)
    not_in_by_key: Dict[str, Set[str]] = defaultdict(set)
    for c in sel.label_constraints:
        if c.operator == _LABEL_OPERATOR_IN:
            in_by_key[c.label_key].append(set(c.label_values))
        elif c.operator == _LABEL_OPERATOR_NOT_IN:
            not_in_by_key[c.label_key].update(c.label_values)
        else:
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
    return (a_allowed & b_allowed) - a_forb - b_forb, set()


def _request_label_filter(
    req: ResourceRequest, key: str
) -> Tuple[Optional[Set[str]], Set[str]]:
    """Return `(allowed, forbidden)` for `key` across all satisfiable fallback
    tiers of `req`."""
    if not req.label_selectors:
        return None, set()
    finite_sets: List[Set[str]] = []
    cofinite_forb: List[Set[str]] = []
    for sel in req.label_selectors:
        allowed, forb = _selector_key_filter(sel, key)
        if allowed is not None:
            if not allowed:
                continue
            finite_sets.append(allowed)
        else:
            cofinite_forb.append(forb)
    if not finite_sets and not cofinite_forb:
        return set(), set()
    finite_union = set().union(*finite_sets) if finite_sets else set()
    if not cofinite_forb:
        return finite_union, set()
    return None, set.intersection(*cofinite_forb) - finite_union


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
    one request in `requests` using its remaining capacity."""
    for node in domain_nodes:
        avail = node.get_ippr_effective_available(ResourceRequestSource.PENDING_DEMAND)
        for req in requests:
            if node._first_matching_selector(req) is None:
                continue
            if all(
                avail.get(k, 1.0 if k.startswith(IMPLICIT_RESOURCE_PREFIX) else 0.0)
                >= v
                for k, v in req.resources_bundle.items()
            ):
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


def _node_label_score(node: SchedulingNode) -> float:
    return math.fsum(
        (len(r.label_selectors) - ms[0]) / len(r.label_selectors)
        for r in node.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
        if len(r.label_selectors) > 1
        and (ms := node._first_matching_selector(r)) is not None
    )


def _unpack_gang_request(
    req: GangResourceRequest,
) -> Tuple[List[ResourceRequest], Optional[LocalityRequirement]]:
    """Extract bundle requests and any active STRICT_PACK locality requirement."""
    loc: Optional[LocalityRequirement] = None
    if req.bundle_selectors:
        bs = req.bundle_selectors[0]
        if bs.HasField("locality_requirement"):
            cand = bs.locality_requirement
            if (
                cand.locality_constraint.placement_strategy
                == PlacementStrategy.STRICT_PACK
                and cand.locality_constraint.label_name
            ):
                loc = cand
    return ResourceRequestUtil.get_gang_requests(req), loc


def _gang_domain_filter(
    loc: LocalityRequirement, requests: List[ResourceRequest]
) -> Tuple[Optional[Set[str]], Set[str]]:
    """Return the `(allowed, forbidden)` locality-domain filter of a gang."""
    loc_key = loc.locality_constraint.label_name
    agg = _selector_key_filter(loc.label_selector, loc_key)
    for r in requests:
        agg = _intersect_label_filter(agg, _request_label_filter(r, loc_key))
    return agg


def _pinned_locality_domains(
    gang_requests: List[GangResourceRequest],
) -> Dict[str, Set[str]]:
    pinned_by_key: Dict[str, Set[str]] = defaultdict(set)
    for req in gang_requests:
        reqs, loc = _unpack_gang_request(req)
        if not reqs or loc is None:
            continue
        allowed, _ = _gang_domain_filter(loc, reqs)
        if allowed:
            pinned_by_key[loc.locality_constraint.label_name].update(allowed)
    return dict(pinned_by_key)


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
    if any(
        sum(
            a.get(k, 1.0 if k.startswith(IMPLICIT_RESOURCE_PREFIX) else 0.0)
            for a in eff_avail
        )
        + _RESOURCE_EPSILON
        < needed
        for k, needed in req_resource_totals.items()
    ):
        return False
    fit_nodes = 0
    for a in eff_avail:
        if _can_fit_any_request(a, resource_shapes):
            fit_nodes += 1
            if fit_nodes >= min_nodes_needed:
                return True
    return False


@dataclass
class _GangSearch:
    """Evaluates single-domain and unlabeled gang placements for a STRICT_PACK request."""

    gang_ctx: "ResourceDemandScheduler.ScheduleContext"
    all_nodes: List[SchedulingNode]
    requests: List[ResourceRequest]
    locality_label: str
    max_bundles_per_node: int
    max_label_score: float
    domains: Dict[str, List[SchedulingNode]]
    static_domains: Set[str]
    exclusive_domain_type_set: Set[NodeType]
    unlabeled_candidate_types: List[NodeType]
    unlabeled_pending_by_type: Dict[NodeType, List[SchedulingNode]]
    node_type_available: Dict[NodeType, int]
    node_type_configs: Dict[NodeType, NodeTypeConfig]
    availabilities: Dict[NodeType, float]
    recoverable: Dict[NodeType, float]
    headroom: Optional[int]
    try_schedule_fn: Callable
    best: Optional[Tuple[Tuple, List[SchedulingNode]]] = None

    def __post_init__(self) -> None:
        self.req_resource_totals: Dict[str, float] = defaultdict(float)
        for req in self.requests:
            for res_name, qty in req.resources_bundle.items():
                if qty > 0:
                    self.req_resource_totals[res_name] += qty
        self.shapes = _collect_unique_resource_shapes(self.requests)
        self.min_nodes_needed = math.ceil(
            len(self.requests) / self.max_bundles_per_node
        )
        self.orig_to_launch = Counter(
            n.node_type
            for n in self.all_nodes
            if n.status == SchedulingNodeStatus.TO_LAUNCH
        )
        self.orig_used_pending = sum(
            not n.is_running
            and bool(n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND))
            for n in self.all_nodes
        )

    def node_type_rank(self, nt: NodeType) -> Tuple[float, int, float]:
        cfg = self.node_type_configs.get(nt)
        return (
            self.recoverable.get(nt, 1.0),
            cfg.priority if cfg else 0,
            self.availabilities.get(nt, 1.0),
        )

    def _label_score(
        self, nodes: Iterable[SchedulingNode], prior: float = 0.0
    ) -> float:
        if not self.max_label_score:
            return 0.0
        return math.fsum(_node_label_score(n) for n in nodes) - prior

    def domain_rank(self, domain_val: str) -> Tuple:
        domain_nodes = self.domains.get(domain_val, [])
        nts = {n.node_type for n in domain_nodes} | {
            nt
            for nt, cfg in self.node_type_configs.items()
            if cfg.labels.get(self.locality_label) == domain_val
        }
        has_running = any(n.is_running for n in domain_nodes)
        best_prog = min(
            (n.progress_rank for n in domain_nodes if not n.is_running),
            default=-1 if has_running else 5,
        )
        return (
            not has_running,
            not any(n.status == SchedulingNodeStatus.SCHEDULABLE for n in domain_nodes),
            best_prog,
            tuple(-x for x in max(map(self.node_type_rank, nts))),
            domain_val,
        )

    def _consider(
        self,
        nodes: Optional[List[SchedulingNode]],
        target_domain: str,
        prior_score: float = 0.0,
        added: Optional[List[SchedulingNode]] = None,
        replaced: Optional[List[SchedulingNode]] = None,
    ) -> bool:
        cand = added if added is not None else nodes
        assert cand is not None
        domain_nodes = [
            n
            for n in cand
            if n.labels.get(self.locality_label) == target_domain
            and n.status != SchedulingNodeStatus.TO_TERMINATE
            and not n.is_leaving
        ]

        def _used_pending(seq: List[SchedulingNode]) -> int:
            return sum(
                not n.is_running
                and bool(n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND))
                for n in seq
            )

        cand_pend = _used_pending(cand)
        if replaced is not None:
            base_len = len(replaced)
            base_pend = _used_pending(replaced)
            base_tl = (
                Counter(
                    n.node_type
                    for n in replaced
                    if n.status == SchedulingNodeStatus.TO_LAUNCH
                )
                if len(cand) > base_len
                else None
            )
        else:
            base_len = len(self.all_nodes)
            base_pend = self.orig_used_pending
            base_tl = self.orig_to_launch
        num_to_launch = len(cand) - base_len
        used_pending = cand_pend - base_pend
        launch_neg_rank = (0.0, 0, 0.0)
        if num_to_launch > 0:
            assert base_tl is not None
            launched = (
                Counter(
                    n.node_type
                    for n in cand
                    if n.status == SchedulingNodeStatus.TO_LAUNCH
                )
                - base_tl
            )
            r0, r1, r2 = min(map(self.node_type_rank, launched))
            launch_neg_rank = (-r0, -r1, -r2)
        label_score = self._label_score(domain_nodes, prior_score)
        has_running = any(n.is_running for n in domain_nodes)
        tail = (
            launch_neg_rank,
            not has_running,
            used_pending,
        )
        is_better = False
        if self.best is None:
            is_better = True
        else:
            best_launch, best_ls, best_tail = self.best[0]
            if num_to_launch != best_launch:
                is_better = num_to_launch < best_launch
            elif abs(label_score - best_ls) > _LABEL_SCORE_TOL:
                is_better = label_score > best_ls
            else:
                is_better = tail < best_tail
        if is_better:
            if nodes is None:
                assert added is not None and replaced is not None
                rep_ids = {id(n) for n in replaced}
                nodes = [n for n in self.all_nodes if id(n) not in rep_ids] + list(
                    added
                )
            self.best = ((num_to_launch, label_score, tail), nodes)
        return (
            num_to_launch == 0
            and used_pending == 0
            and has_running
            and label_score >= self.max_label_score - _LABEL_SCORE_TOL
        )

    @staticmethod
    def _prep_siblings(
        pending_siblings: List[SchedulingNode],
        locality_label: str,
        domain_val: str,
    ) -> List[SchedulingNode]:
        siblings = copy.deepcopy(pending_siblings)
        for sib in siblings:
            sib._trial_locality_labeled = True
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
            if not n._trial_locality_labeled:
                continue
            n._trial_locality_labeled = False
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
        *,
        prior_score: float,
    ):
        """Schedule `self.requests` within a single dynamic domain and any booting
        `pending_siblings` without launching new nodes. Returns `(scheduled, replaced)`,
        or None if the gang does not fit."""
        running = [n for n in domain_nodes if n.is_running]
        non_running = [n for n in domain_nodes if not n.is_running]
        max_ls = self.max_label_score
        run_fit: Optional[Tuple[List[SchedulingNode], float]] = None
        if running and non_running:
            sched_run, inf_run = self.try_schedule_fn(
                self.gang_ctx.restricted_to(running),
                self.requests,
                ResourceRequestSource.PENDING_DEMAND,
            )
            if not inf_run:
                cand_run = sched_run + copy.deepcopy(non_running)
                ls_run = self._label_score(cand_run, prior_score)
                if ls_run >= max_ls - _LABEL_SCORE_TOL:
                    return cand_run, list(replaced)
                run_fit = (cand_run, ls_run)

        scheduled, infeasible = self.try_schedule_fn(
            self.gang_ctx.restricted_to(domain_nodes),
            self.requests,
            ResourceRequestSource.PENDING_DEMAND,
        )
        if not infeasible and run_fit is not None:
            ls_dom = self._label_score(scheduled, prior_score)
            if ls_dom <= run_fit[1] + _LABEL_SCORE_TOL:
                scheduled = run_fit[0]
        if infeasible and pending_siblings:
            if len(infeasible) < len(self.requests):
                scheduled, infeasible = self.try_schedule_fn(
                    self.gang_ctx.restricted_to(
                        scheduled
                        + _GangSearch._prep_siblings(
                            pending_siblings, self.locality_label, domain_val
                        )
                    ),
                    infeasible,
                    ResourceRequestSource.PENDING_DEMAND,
                )
            if infeasible:
                # Retry jointly across domain_nodes + siblings so fallback-tier
                # bundles on earlier nodes do not starve stricter sibling slots.
                scheduled, infeasible = self.try_schedule_fn(
                    self.gang_ctx.restricted_to(
                        domain_nodes
                        + _GangSearch._prep_siblings(
                            pending_siblings, self.locality_label, domain_val
                        )
                    ),
                    self.requests,
                    ResourceRequestSource.PENDING_DEMAND,
                )
            replaced = list(replaced) + list(pending_siblings)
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
            or domain_val.startswith(_PENDING_DOMAIN_PREFIX)
            or any(
                dn.node_type in self.exclusive_domain_type_set for dn in domain_nodes
            )
        ):
            return []
        candidate_types = dict.fromkeys(
            [dn.node_type for dn in domain_nodes]
            + sorted(
                self.unlabeled_candidate_types,
                key=self.node_type_rank,
                reverse=True,
            )
        )
        if not any(self.unlabeled_pending_by_type.get(nt) for nt in candidate_types):
            return []
        if not _has_domain_spare_capacity(domain_nodes, self.requests):
            return []
        siblings: List[SchedulingNode] = []
        for nt in candidate_types:
            if self.locality_label in self.gang_ctx.get_suppressed_runtime_keys(nt):
                continue
            siblings.extend(
                pn
                for pn in self.unlabeled_pending_by_type.get(nt, ())
                if pn.status == SchedulingNodeStatus.SCHEDULABLE
            )
        return siblings

    def evaluate_domains(
        self,
        existing_domains: List[str],
        launch_candidates: List[Tuple[str, List[SchedulingNode]]],
    ) -> bool:
        """Evaluate existing domains and launch candidates; return True on optimal hit."""
        for domain_val, cand_nodes in [
            (dom_val, []) for dom_val in existing_domains
        ] + launch_candidates:
            if cand_nodes and self.best is not None and self.best[0][0] == 0:
                continue
            if domain_val not in self.static_domains:
                domain_nodes, originals = (
                    (cand_nodes, [])
                    if cand_nodes
                    else (self.domains[domain_val], self.domains[domain_val])
                )
                pending_siblings = (
                    []
                    if cand_nodes
                    else self._collect_pending_siblings(domain_nodes, domain_val)
                )
                pool = (
                    domain_nodes
                    if not pending_siblings
                    else (domain_nodes + pending_siblings)
                )
                if not _domain_fits_resource_totals(
                    pool,
                    self.req_resource_totals,
                    self.shapes,
                    self.min_nodes_needed,
                ):
                    continue
                prior_score = 0.0 if cand_nodes else self._label_score(domain_nodes)
                dom_res = self.schedule_in_domain(
                    domain_nodes,
                    originals,
                    pending_siblings,
                    domain_val,
                    prior_score=prior_score,
                )
                if dom_res is None:
                    continue
                added_nodes, replaced_nodes = dom_res
                if self._consider(
                    None,
                    domain_val,
                    prior_score,
                    added=added_nodes,
                    replaced=replaced_nodes,
                ):
                    return True
            else:
                prior_score = self._label_score(
                    n
                    for n in self.all_nodes
                    if n.labels.get(self.locality_label) == domain_val
                    and n.status != SchedulingNodeStatus.TO_TERMINATE
                    and not n.is_leaving
                )
                domain_reqs = _add_label_constraints_to_requests(
                    self.requests,
                    [
                        LabelSelectorConstraint(
                            label_key=self.locality_label,
                            operator=_LABEL_OPERATOR_IN,
                            label_values=[domain_val],
                        )
                    ],
                )
                nodes, infeasible = self.try_schedule_fn(
                    self.gang_ctx, domain_reqs, ResourceRequestSource.PENDING_DEMAND
                )
                if not infeasible and self._consider(nodes, domain_val, prior_score):
                    return True
        return False

    def schedule_unlabeled_for_node_type(self, nt: NodeType) -> None:
        """Evaluate unlabeled/scale-from-zero gang placement for one candidate node type."""
        pool = self.unlabeled_pending_by_type.get(nt, [])
        size = self.node_type_configs[nt].workers_per_replica
        avail = self.node_type_available.get(nt, 0)
        can_launch = avail >= size and (self.headroom is None or self.headroom >= size)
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
        pool_ids = {id(n) for n in pool}
        nodes = [n for n in self.all_nodes if id(n) not in pool_ids] + scheduled
        self._consider(nodes, pending_domain, 0.0)


def _try_schedule_gang(
    ctx: "ResourceDemandScheduler.ScheduleContext",
    gang_req: GangResourceRequest,
    *,
    try_schedule_fn: Callable,
) -> Tuple[List[SchedulingNode], List[ResourceRequest]]:
    """Schedule all bundles of `gang_req` atomically, placing `STRICT_PACK`
    locality gangs within a single value of the locality label."""
    raw_requests, locality_req = _unpack_gang_request(gang_req)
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

    domains: Dict[str, List[SchedulingNode]] = defaultdict(list)
    for node in all_nodes:
        domain_val = node.labels.get(locality_label)
        if (
            domain_val
            and node.status != SchedulingNodeStatus.TO_TERMINATE
            and not node.is_leaving
        ):
            domains[domain_val].append(node)
    static_domains = {
        cfg.labels[locality_label]
        for cfg in node_type_configs.values()
        if cfg.labels.get(locality_label)
    }
    exclusive_domain_types = [
        nt
        for nt, cfg in node_type_configs.items()
        if cfg.domain_label_key == locality_label and not cfg.labels.get(locality_label)
    ]
    exclusive_domain_type_set = set(exclusive_domain_types)
    declaring_types = {
        nt
        for nt, cfg in node_type_configs.items()
        if cfg.labels.get(locality_label)
        or cfg.domain_label_key == locality_label
        or locality_label in cfg.runtime_label_keys
    }
    unlabeled_candidate_types = [
        nt
        for nt, cfg in node_type_configs.items()
        if not cfg.labels.get(locality_label)
        and nt not in exclusive_domain_type_set
        and (not declaring_types or nt in declaring_types)
        and locality_label not in ctx.get_suppressed_runtime_keys(nt)
    ]

    candidate_domains = (domains.keys() | static_domains) - excluded_domains
    if pinned:
        candidate_domains &= pinned_domains
    gang_ctx = (
        ctx.with_ordered_nodes(sorted(all_nodes, key=lambda n: not n.is_running))
        if candidate_domains & static_domains
        else ctx
    )
    node_type_available = gang_ctx.get_node_type_available()
    headroom = gang_ctx.get_headroom()

    unlabeled_pending_by_type: Dict[NodeType, List[SchedulingNode]] = defaultdict(list)
    for n in all_nodes:
        if (
            n.node_type in exclusive_domain_type_set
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
        requests=requests,
        locality_label=locality_label,
        max_bundles_per_node=max_bundles_per_node,
        max_label_score=sum(1.0 for r in requests if len(r.label_selectors) > 1),
        domains=domains,
        static_domains=static_domains,
        exclusive_domain_type_set=exclusive_domain_type_set,
        unlabeled_candidate_types=unlabeled_candidate_types,
        unlabeled_pending_by_type=unlabeled_pending_by_type,
        node_type_available=node_type_available,
        node_type_configs=node_type_configs,
        availabilities=gang_ctx.get_cloud_resource_availabilities(),
        recoverable=gang_ctx.get_recoverable_resource_availabilities(),
        headroom=headroom,
        try_schedule_fn=try_schedule_fn,
    )

    existing_domains = sorted(candidate_domains, key=search.domain_rank)
    launch_candidates: List[Tuple[str, List[SchedulingNode]]] = []
    if not pinned:
        for nt in sorted(
            exclusive_domain_types,
            key=search.node_type_rank,
            reverse=True,
        ):
            if locality_label in gang_ctx.get_suppressed_runtime_keys(nt):
                continue
            size = node_type_configs[nt].workers_per_replica
            launch_res = gang_ctx.get_launch_resources(nt)
            if not _can_fit_any_request(launch_res, search.shapes):
                continue
            if node_type_available.get(nt, 0) >= size and (
                headroom is None or headroom >= size
            ):
                rep_nodes = gang_ctx.make_replica_nodes(nt)
                assert rep_nodes[0].replica_id is not None
                launch_candidates.append((rep_nodes[0].replica_id, rep_nodes))

    if search.evaluate_domains(existing_domains, launch_candidates):
        assert search.best is not None
        return search.best[1], []

    if not pinned:
        for nt in sorted(
            unlabeled_candidate_types, key=search.node_type_rank, reverse=True
        ):
            search.schedule_unlabeled_for_node_type(nt)

    return (search.best[1], []) if search.best is not None else (all_nodes, requests)


def _sched_gang_resource_requests(
    ctx: "ResourceDemandScheduler.ScheduleContext",
    gang_requests: List[GangResourceRequest],
    *,
    try_schedule_fn: Callable,
) -> List[GangResourceRequest]:
    """Schedule the gang resource requests.

    These requests should be scheduled atomically, i.e. either all of the resources
    requests in a gang request are scheduled or none of them are scheduled.

    For now, the gang resource requests represent Ray's placement groups, while it
    could be more general in the future:
    - For STRICT_PACK placement group requests, we combine them into a single
        request and try to schedule them together.
    - For STRICT_SPREAD placement groups requests, they should be scheduled on
        different nodes by leveraging on the node labels that are associated with
        the placement group.
        If there are requests from rescheduling placement groups due to node
        failures, these requests should not be scheduled on nodes with requests
        from the same placement group.
    - For placement groups with a `topology_strategy`, all bundles are
        scheduled within one value of the topology label.


    Args:
        ctx: The schedule context.
        gang_requests: The gang resource requests.
        try_schedule_fn: Callback attempting to schedule a list of resource
            requests against a context.

    Returns:
        A list of infeasible gang resource requests.
    """

    def _sort_gang_resource_requests(req: GangResourceRequest) -> Tuple:
        """Return the sort key for a gang resource request.

        The key sorts the gang resource request by:
            1. the number of label constraints on the locality requirement
               (set when a rescheduling gang is pinned to its domain).
            2. the number of placement and locality constraints in the gang
               request, counting a locality requirement once per bundle.
            3. the number of resource requests in the gang request.
        """
        requests, locality_req = _unpack_gang_request(req)
        total_placement_constraints = sum(
            len(r.placement_constraints) for r in requests
        )
        locality_label_constraints = 0
        if locality_req is not None:
            total_placement_constraints += len(requests)
            locality_label_constraints = len(
                locality_req.label_selector.label_constraints
            )
            if (
                locality_label_constraints == 0
                and _gang_domain_filter(locality_req, requests)[0] is not None
            ):
                locality_label_constraints = 1

        return (
            locality_label_constraints,
            total_placement_constraints,
            len(requests),
        )

    infeasible_gang_requests = []
    # Try fulfilling the gang requests one by one.
    for gang_req in sorted(
        gang_requests, key=_sort_gang_resource_requests, reverse=True
    ):
        nodes, infeasible = _try_schedule_gang(
            ctx, gang_req, try_schedule_fn=try_schedule_fn
        )

        if infeasible:
            # Unable to satisfy the constraint. We will skip the gang request.
            # Don't update the context.
            infeasible_gang_requests.append(gang_req)
            continue

        # We are able to satisfy the constraint and thus update the context.
        ctx.update(nodes, recompute_missing_slots=False)

    return infeasible_gang_requests
