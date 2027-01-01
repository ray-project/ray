import copy
import itertools
import logging
import time
import uuid
from abc import ABC, abstractmethod
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from typing import (
    Callable,
    Collection,
    Dict,
    FrozenSet,
    Iterable,
    List,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    TypeVar,
)

from ray._private.protobuf_compat import message_to_dict
from ray.autoscaler._private.constants import AUTOSCALER_CONSERVE_GPU_NODES
from ray.autoscaler._private.resource_demand_scheduler import (
    _fits,
    _inplace_subtract,
)
from ray.autoscaler.v2._gang_search import (
    _gang_request_sort_key,
    _pinned_gang_specs,
    _protected_pinned_node_ids,
    _try_schedule_bundle_selector,
)
from ray.autoscaler.v2._replica_grouper import (
    assign_planned_slots,
    build_idle_units,
    build_termination_units,
    count_replica_slots,
    group_replicas,
    iter_unique_replica_slots,
    pending_termination_rank,
)
from ray.autoscaler.v2.event_logger import AutoscalerEventLogger
from ray.autoscaler.v2.instance_manager.common import InstanceUtil
from ray.autoscaler.v2.instance_manager.config import NodeTypeConfig
from ray.autoscaler.v2.instance_manager.replica_view import MultiHostReplicaView
from ray.autoscaler.v2.schema import (
    PENDING_DOMAIN_PREFIX as _PENDING_DOMAIN_PREFIX,
    RESOURCE_EPSILON as _RESOURCE_EPSILON,
    AutoscalerInstance,
    IPPRGroupSpec,
    IPPRSpecs,
    IPPRStatus,
    NodeType,
    ResourceRequestSource,
    SchedulingNodeStatus,
)
from ray.autoscaler.v2.utils import ProtobufUtil, ResourceRequestUtil
from ray.core.generated.autoscaler_pb2 import (
    BundleSelector,
    ClusterResourceConstraint,
    GangResourceRequest,
    ResourceRequest,
    ResourceRequestByCount,
)
from ray.core.generated.common_pb2 import LabelSelectorOperator
from ray.core.generated.instance_manager_pb2 import (
    Instance,
    LaunchRequest,
    NodeKind,
    TerminationRequest,
)

# ============= Resource Scheduling Service API =======================
#
#  ResourceSchedulerService is a service that schedules resource bundles
#  to nodes. It's used by the autoscaler to schedule resource bundles
#  to determine the desired cluster size to satisfy the current resource
#  demands.
#
logger = logging.getLogger(__name__)

# Protobuf enum attribute lookups are slow, so hoist the ones used per label check.
_LABEL_OPERATOR_IN = LabelSelectorOperator.LABEL_OPERATOR_IN
_LABEL_OPERATOR_NOT_IN = LabelSelectorOperator.LABEL_OPERATOR_NOT_IN

# Sentinel used by NodeStateCache to collapse unpinned synthetic pending domains.
_COLLAPSED_PENDING_DOMAIN = object()

_collect_unique_resource_shapes = ResourceRequestUtil.collect_unique_resource_shapes
_can_fit_any_request = ResourceRequestUtil.can_fit_any_request

# Role of a request on a node relative to its active selector.
_CONSTRAINED, _UNCONSTRAINED, _DEFERRED = 1, 0, -1

# Tuple returned by SchedulingNode._compute_score:
# (gpu_ok, num_matching_resource_types, min_utilization, avg_utilization).
NodeUtilizationScore = Tuple[bool, int, float, float]


def _has_dynamic_selector_overlap(requests: Collection[ResourceRequest]) -> bool:
    """Return True if any label selector reads an anti-affinity label."""
    anti_affinity_keys = {
        c.anti_affinity.label_name
        for r in requests
        for c in r.placement_constraints
        if c.HasField("anti_affinity")
    }
    if not anti_affinity_keys:
        return False
    return any(
        c.label_key in anti_affinity_keys
        for r in requests
        for selector in r.label_selectors
        for c in selector.label_constraints
    )


def _shape_key(
    request: ResourceRequest, shape_keys: Optional[Dict[int, bytes]] = None
) -> bytes:
    return (
        sk
        if shape_keys is not None and (sk := shape_keys.get(id(request))) is not None
        else request.SerializeToString(deterministic=True)
    )


@dataclass
class SchedulingRequest:
    # If outdated node check through launch config is disabled.
    disable_launch_config_check: bool
    # Available node type configs
    node_type_configs: Dict[NodeType, NodeTypeConfig] = field(default_factory=dict)
    # Max number of worker nodes.
    max_num_nodes: Optional[int] = None
    # Idle timeout in seconds.
    idle_timeout_s: Optional[float] = None
    # Idle timeout in seconds for the pending nodes not needed by any resource
    # demands. None to never terminate them for not being needed.
    pending_idle_timeout_s: Optional[float] = None
    # TODO: This prob could be refactored into the ClusterStatus data class later.
    # The current ray resource requests.
    resource_requests: List[ResourceRequestByCount] = field(default_factory=list)
    # The Gang resource requests.
    gang_resource_requests: List[GangResourceRequest] = field(default_factory=list)
    # cluster resource constraints.
    cluster_resource_constraints: List[ClusterResourceConstraint] = field(
        default_factory=list
    )
    # The current instances.
    current_instances: List[AutoscalerInstance] = field(default_factory=list)
    # The cloud resource availability score. A low score indicates that resource
    # allocation for this node type has recently failed.
    cloud_resource_availabilities: Dict[NodeType, float] = field(default_factory=dict)
    # The recoverable cloud resource availability score.
    # Similar to cloud_resource_availabilities, but it will recover from 0.0 to 1.0
    # linearly over RAY_AUTOSCALER_AVAILABILITY_RECOVERY_S seconds.
    recoverable_resource_availabilities: Dict[NodeType, float] = field(
        default_factory=dict
    )

    # IPPR (In-Place Pod Resize) typed specs (limits/timeouts).
    ippr_specs: Optional[IPPRSpecs] = None
    # Latest per-pod IPPR statuses keyed by cloud_instance_id (pod name).
    ippr_statuses: Dict[str, IPPRStatus] = field(default_factory=dict)
    # Built in Reconciler._scale_cluster. Required when `current_instances`
    # includes multi-worker node types; `from_schedule_request` raises otherwise.
    replica_view: Optional[MultiHostReplicaView] = None


@dataclass
class SchedulingReply:
    # Instances to launch.
    to_launch: List[LaunchRequest] = field(default_factory=list)
    # IPPR resize actions to perform on existing pods.
    to_ippr: List[IPPRStatus] = field(default_factory=list)
    # To terminate.
    to_terminate: List[TerminationRequest] = field(default_factory=list)
    # The aggregate cluster resources after scheduling.
    cluster_resources: Dict[str, float] = field(default_factory=dict)
    # The infeasible resource bundles.
    infeasible_resource_requests: List[ResourceRequest] = field(default_factory=list)
    # The infeasible gang resource bundles.
    infeasible_gang_resource_requests: List[GangResourceRequest] = field(
        default_factory=list
    )
    # The infeasible cluster resource constraints.
    infeasible_cluster_resource_constraints: List[ClusterResourceConstraint] = field(
        default_factory=list
    )
    # Unmet demand that is feasible, but max_workers allows no more of the nodes that
    # fit it.
    capped_resource_requests: List[ResourceRequest] = field(default_factory=list)
    capped_gang_resource_requests: List[GangResourceRequest] = field(
        default_factory=list
    )
    capped_cluster_resource_constraints: List[ClusterResourceConstraint] = field(
        default_factory=list
    )


class IResourceScheduler(ABC):
    """Interface for a resource scheduler.

    Implements the `instance_manager.proto ResourceSchedulerService` interface.
    """

    @abstractmethod
    def schedule(self, request: SchedulingRequest) -> SchedulingReply:
        """Given the resource requests and the current cluster state, calculate the
        target cluster shape by trying to schedule the resource requests on the
        nodes.
        """
        pass


_Demand = TypeVar(
    "_Demand", ResourceRequest, GangResourceRequest, ClusterResourceConstraint
)

# Keep equal-valued but distinct request objects separate for placement.
_RequestRun = Tuple[ResourceRequest, bytes, int]


def _request_runs(
    requests: List[ResourceRequest], shape_keys: Optional[Dict[int, bytes]]
) -> List[_RequestRun]:
    runs = []
    start = 0
    while start < len(requests):
        request = requests[start]
        end = start + 1
        while end < len(requests) and requests[end] is request:
            end += 1
        runs.append((request, _shape_key(request, shape_keys), end - start))
        start = end
    return runs


class NodeStateCache:
    """Caches the scheduling states of nodes to avoid redundant try_schedule calls
    for identical nodes.
    """

    def __init__(
        self,
        source: "ResourceRequestSource",
        pinned_pending_domains: FrozenSet[str] = frozenset(),
    ):
        self.seen_states = set()
        self.source = source
        self.pinned_pending_domains = pinned_pending_domains

    def was_seen_or_mark(
        self,
        node: "SchedulingNode",
        is_preferred: bool = False,
    ) -> bool:
        """Generates a deterministic signature of the node's scheduling capacity.

        We intentionally skip caching for running nodes because their resource states
        may be highly fragmented and they contain unique injected resources like node ID.

        Args:
            node: Candidate node to fingerprint and check against seen states.
            is_preferred: Whether the node belongs to an already-committed
                multi-host replica preferred for co-packing in this round.

        Returns:
            True if an equivalent node state was already evaluated in this round,
            otherwise records the state and returns False.
        """
        # Evaluate online nodes individually since they may contain dummy resources.
        if node.im_instance_status == Instance.RAY_RUNNING:
            return False

        avail_res = node.get_available_resources(self.source)
        # Collapse unpinned synthetic pending domains so equivalent pending nodes
        # share one cache entry (both replica-backed and single-host unlabeled).
        prefix = _PENDING_DOMAIN_PREFIX
        pinned = self.pinned_pending_domains
        if any(
            isinstance(v, str) and v.startswith(prefix) for v in node.labels.values()
        ):
            labels_key = frozenset(
                (
                    k,
                    _COLLAPSED_PENDING_DOMAIN
                    if isinstance(v, str) and v.startswith(prefix) and v not in pinned
                    else v,
                )
                for k, v in node.labels.items()
            )
        else:
            labels_key = frozenset(node.labels.items())
        state_key = (
            node.node_type,
            node.node_kind,
            frozenset(node.total_resources.items()),
            frozenset(avail_res.items()),
            labels_key,
            is_preferred,
        )

        if state_key in self.seen_states:
            return True

        self.seen_states.add(state_key)
        return False


@dataclass
class SchedulingNode:
    """A abstraction of a node that can be scheduled on by the resource scheduler.

    A scheduling node is expected to be used as:

        node  = SchedulingNode.new(instance, node_configs)
        remaining, score, scheduled_constrained = node.try_schedule(requests)

        .... do something with the score ....

    NOTE:
        One could also extend the scheduling behavior by overriding `_try_schedule_runs`
    """

    # Node type name.
    node_type: NodeType
    # Status
    status: SchedulingNodeStatus
    # Resource requests scheduled on this nodes for different sources.
    sched_requests: Dict[ResourceRequestSource, List[ResourceRequest]] = field(
        default_factory=lambda: defaultdict(list)
    )
    # Available resources for different sources of requests.
    available_resources_for_sched: Dict[
        ResourceRequestSource, Dict[str, float]
    ] = field(default_factory=dict)
    # The node's current resource capacity.
    total_resources: Dict[str, float] = field(default_factory=dict)

    # IPPR state for this node's pod. None if IPPR doesn't apply.
    ippr_status: Optional[IPPRStatus] = None
    # IPPR group spec (min/max resources and timeout) for this node type.
    ippr_spec: Optional[IPPRGroupSpec] = None

    # Node's labels, including static or dynamic labels.
    # Note that dynamic labels are a deprecated feature. And it is only used for the
    # autoscaler’s strict-spread placement group scheduling (antiaffinity)
    labels: Dict[str, str] = field(default_factory=dict)
    # Observability descriptive message for why the node was launched in the
    # first place.
    launch_reason: Optional[str] = None
    # Termination request, none when the node is not being terminated.
    termination_request: Optional[TerminationRequest] = None
    # The instance id of the IM(Instance Manager) instance. None if the node
    # is not yet in IM.
    im_instance_id: Optional[str] = None
    # The instance status of the IM(Instance Manager) instance. None if the in-flight node
    # has not yet been assigned to an IM instance.
    im_instance_status: Optional[Instance.InstanceStatus.ValueType] = None
    # The ray node id of the ray node. None if the node is not included in
    # ray cluster's GCS report yet (not running ray yet).
    ray_node_id: Optional[str] = None
    # Idle duration in ms. Default not idle.
    idle_duration_ms: int = 0
    # Launch config hash.
    launch_config_hash: Optional[str] = None
    # node kind.
    node_kind: NodeKind = NodeKind.WORKER
    # The priority of the node type.
    priority: int = 0
    # Group ID tying together workers of one multi-worker replica.
    replica_id: Optional[str] = None
    # Provider-assigned multi-worker replica ID.
    provider_replica_id: Optional[str] = None
    # Cloud provider instance ID (e.g. pod name), used to deduplicate
    # multi-worker IM rows sharing one pod during in-place raylet restarts.
    cloud_instance_id: Optional[str] = None
    # IM launch_request_id used to pair pending siblings from one launch.
    launch_request_id: Optional[str] = None
    # True when the node belongs to a draining or tearing-down replica.
    is_draining_replica: bool = False
    # True when this node is a synthetic pending placeholder for a vanished
    # mid-boot pod of an unclaimed multi-worker launch batch.
    is_vanished_slot: bool = False

    def __init__(
        self,
        node_type: NodeType,
        total_resources: Dict[str, float],
        available_resources: Dict[str, float],
        labels: Dict[str, str],
        status: SchedulingNodeStatus,
        im_instance_id: str = "",
        im_instance_status: Optional[Instance.InstanceStatus.ValueType] = None,
        ray_node_id: str = "",
        idle_duration_ms: int = 0,
        launch_config_hash: str = "",
        node_kind: NodeKind = NodeKind.WORKER,
        termination_request: Optional[TerminationRequest] = None,
        priority: int = 0,
        provider_replica_id: Optional[str] = None,
        launch_request_id: Optional[str] = None,
        cloud_instance_id: Optional[str] = None,
    ):
        self.node_type = node_type
        self.total_resources = total_resources
        self.available_resources_for_sched = {
            ResourceRequestSource.PENDING_DEMAND: dict(available_resources),
            ResourceRequestSource.CLUSTER_RESOURCE_CONSTRAINT: dict(total_resources),
        }
        self.sched_requests = {
            ResourceRequestSource.PENDING_DEMAND: [],
            ResourceRequestSource.CLUSTER_RESOURCE_CONSTRAINT: [],
        }
        self.labels = labels
        self.status = status
        self.im_instance_id = im_instance_id
        self.im_instance_status = im_instance_status
        self.ray_node_id = ray_node_id
        self.idle_duration_ms = idle_duration_ms
        self.launch_config_hash = launch_config_hash
        self.node_kind = node_kind
        self.termination_request = termination_request
        self.priority = priority
        self.replica_id = None
        self.provider_replica_id = provider_replica_id or None
        self.cloud_instance_id = cloud_instance_id or None
        self.launch_request_id = launch_request_id or None
        self.is_draining_replica = False
        self.is_vanished_slot = False

    def get_available_resources(self, resource_request_source: ResourceRequestSource):
        """Get the available resources for the given resource request source."""
        return self.available_resources_for_sched[resource_request_source]

    def get_ippr_max_resources(self) -> Dict[str, float]:
        """Return total resources adjusted for in-progress or resize-up IPPR."""
        ippr = self.ippr_status
        if ippr is None:
            return self.total_resources
        in_progress = ippr.is_in_progress()
        can_up = ippr.can_resize_up()
        if not (in_progress or can_up):
            return self.total_resources
        max_res = dict(self.total_resources)
        cpu_bound = float(max_res.get("CPU", 0.0))
        mem_bound = float(max_res.get("memory", 0.0))
        if in_progress:
            cpu_bound = float(ippr.desired_cpu)
            mem_bound = float(ippr.desired_memory)
        if can_up:
            cpu_bound = max(cpu_bound, float(ippr.max_cpu()))
            mem_bound = max(mem_bound, float(ippr.max_memory()))
        max_res["CPU"] = cpu_bound
        max_res["memory"] = mem_bound
        return max_res

    def get_ippr_effective_available(
        self, resource_request_source: ResourceRequestSource
    ) -> Dict[str, float]:
        """Return available resources adjusted for in-progress or resize-up IPPR."""
        avail = self.get_available_resources(resource_request_source)
        max_res = self.get_ippr_max_resources()
        if max_res is self.total_resources:
            return avail
        adjusted = dict(avail)
        for key in ("CPU", "memory"):
            adjusted[key] = max(
                0.0,
                adjusted.get(key, 0.0)
                + (max_res[key] - self.total_resources.get(key, 0.0)),
            )
        return adjusted

    def get_sched_requests(self, resource_request_source: ResourceRequestSource):
        """Get the resource requests for the given resource request source."""
        return self.sched_requests[resource_request_source]

    def update_total_resources(self, new_total_resources: Dict[str, float]) -> None:
        """Update the node's total capacity and adjust available resources.

        Applies per-resource deltas between the provided new totals and the
        current totals, and adds those deltas to the available resources for
        all scheduling sources.

        Args:
            new_total_resources: Mapping from resource name (e.g., "CPU",
                "memory") to the new total capacity to expose for scheduling.
        """
        for resource_name, new_total in new_total_resources.items():
            delta = new_total - self.total_resources.get(resource_name, 0.0)
            self.total_resources[resource_name] = max(0.0, new_total)
            for available in self.available_resources_for_sched.values():
                available[resource_name] = max(
                    0.0, available.get(resource_name, 0.0) + delta
                )

    def strip_resources(self, resource_names: Iterable[str]) -> None:
        """Remove resources from both total capacity and all scheduling pools."""
        for resource_name in resource_names:
            self.total_resources.pop(resource_name, None)
            for available in self.available_resources_for_sched.values():
                available.pop(resource_name, None)

    def add_sched_request(
        self,
        request: ResourceRequest,
        resource_request_source: ResourceRequestSource,
    ):
        """Add the resource requests to the node.

        Args:
            request: The resource request to be added.
            resource_request_source: The source of the resource request.
        """
        self.sched_requests[resource_request_source].append(request)

    @staticmethod
    def new(
        instance: AutoscalerInstance,
        node_type_configs: Dict[NodeType, NodeTypeConfig],
        disable_launch_config_check: bool,
    ) -> Optional["SchedulingNode"]:
        """Create a new scheduling node from an autoscaler instance.

        It creates:
            - None if the instance is not schedulable by IM.
            - A schedulable node if the instance is running ray or pending to run ray,
              so it should be considered in the scheduling process.

        Args:
            instance: The instance.
            node_type_configs: The node type configs.
            disable_launch_config_check: If outdated node check through launch config is
                disabled.

        Returns:
            A scheduling node for the instance, or None if the instance is not
            schedulable.
        """
        if not SchedulingNode.is_schedulable(instance):
            return None
        assert instance.im_instance is not None

        node_config = node_type_configs.get(instance.im_instance.instance_type, None)
        cloud_instance_id = (
            instance.cloud_instance_id or instance.im_instance.cloud_instance_id or None
        )

        if instance.im_instance.status == Instance.RAY_RUNNING:
            if instance.ray_node is None:
                # Defensive: a RAY_RUNNING instance whose ray_node we cannot
                # find in GCS indicates a transient inconsistency between the
                # instance manager and GCS (e.g. the worker pod restarted
                # during the drain window and the stuck-instance handler
                # reverted the instance back to RAY_RUNNING with a stale
                # node_id). Skip rather than asserting, so that a single bad
                # row does not crash the entire reconcile loop and block all
                # autoscaling decisions.
                logger.warning(
                    "Skipping RAY_RUNNING instance with ray_node=None (stale "
                    f"state): instance_id={instance.im_instance.instance_id}, "
                    f"node_id={instance.im_instance.node_id}. This usually "
                    "indicates a transient inconsistency between the instance "
                    "manager and GCS."
                )
                return None
            # An running ray node
            return SchedulingNode(
                node_type=instance.im_instance.instance_type,
                total_resources=dict(instance.ray_node.total_resources),
                # Available resources for scheduling requests of different
                # sources.
                available_resources=dict(instance.ray_node.available_resources),
                labels={
                    **(instance.ray_node.labels or {}),
                    # DEPRECATED: Dynamic labels are a deprecated feature. This field
                    # is used here only for the autoscaler’s strict-spread placement
                    # group scheduling (antiaffinity).
                    **(instance.ray_node.dynamic_labels or {}),
                },
                status=SchedulingNodeStatus.SCHEDULABLE,
                im_instance_id=instance.im_instance.instance_id,
                im_instance_status=instance.im_instance.status,
                ray_node_id=instance.im_instance.node_id,
                idle_duration_ms=instance.ray_node.idle_duration_ms,
                launch_config_hash=instance.im_instance.launch_config_hash,
                node_kind=instance.im_instance.node_kind,
                priority=node_config.priority if node_config else 0,
                provider_replica_id=instance.cloud_instance_replica_id,
                launch_request_id=instance.im_instance.launch_request_id,
                cloud_instance_id=cloud_instance_id,
            )

        # This is an instance pending to run ray. Initialize a schedulable node
        # from the node type config.
        if node_config is None:
            if disable_launch_config_check:
                # We are not terminating outdated nodes.
                logger.info(
                    f"Node config for {instance.im_instance.instance_type} is missing, "
                    "but we are not terminating the outdated node because "
                    "`disable_launch_config_check` is True in "
                    "the autoscaler's provider config."
                )
                return None

            # Configs might have been updated, and no more
            # node_type_configs for this node type. We should terminate it.
            return SchedulingNode(
                node_type=instance.im_instance.instance_type,
                total_resources={},
                available_resources={},
                labels={},
                status=SchedulingNodeStatus.TO_TERMINATE,
                im_instance_id=instance.im_instance.instance_id,
                im_instance_status=instance.im_instance.status,
                termination_request=TerminationRequest(
                    id=str(uuid.uuid4()),
                    instance_id=instance.im_instance.instance_id,
                    instance_status=instance.im_instance.status,
                    cause=TerminationRequest.Cause.OUTDATED,
                    instance_type=instance.im_instance.instance_type,
                ),
                node_kind=NodeKind.WORKER,
                cloud_instance_id=cloud_instance_id,
            )

        return SchedulingNode.from_node_config(
            node_config,
            SchedulingNodeStatus.SCHEDULABLE,
            node_kind=instance.im_instance.node_kind,
            im_instance_id=instance.im_instance.instance_id,
            im_instance_status=instance.im_instance.status,
            provider_replica_id=instance.cloud_instance_replica_id,
            launch_request_id=instance.im_instance.launch_request_id,
            cloud_instance_id=cloud_instance_id,
        )

    @staticmethod
    def is_schedulable(instance: AutoscalerInstance) -> bool:
        """Check if the instance is schedulable by IM.

        Args:
            instance: The instance.

        Returns:
            True if the instance is schedulable by IM.
        """
        if instance.im_instance is None:
            # We will skip any instances that are not yet in IM which
            # could be
            #   1. an out-of-band ray node
            #   2. an cloud instance running ray not yet discovered
            #      by the IM's Reconciler
            #   3. an cloud instance already terminated but ray state
            #      still lagging behind.
            #
            # In all of these cases, the instance is not schedulable or
            # shouldn't be managed by IM, so we don't consider them.
            return False

        # These are the statuses where there's a running ray node or
        # could eventually run ray.
        if InstanceUtil.is_ray_running_reachable(instance.im_instance.status):
            return True

        return False

    @staticmethod
    def from_node_config(
        node_config: NodeTypeConfig,
        status: SchedulingNodeStatus,
        node_kind: NodeKind,
        im_instance_id: Optional[str] = None,
        im_instance_status: Optional[str] = None,
        provider_replica_id: Optional[str] = None,
        launch_request_id: Optional[str] = None,
        cloud_instance_id: Optional[str] = None,
    ) -> "SchedulingNode":
        """Create a scheduling node from a node config.

        Args:
            node_config: The node config.
            status: The status of the node.
            node_kind: The node kind.
            im_instance_id: The instance id of the im instance.
            im_instance_status: The instance status of the im instance.
            provider_replica_id: Optional provider replica group identifier.
            launch_request_id: Optional IM launch request identifier.
            cloud_instance_id: Optional cloud provider instance identifier.

        Returns:
            A scheduling node for the given node config.
        """
        return SchedulingNode(
            node_type=node_config.name,
            total_resources=dict(node_config.resources),
            available_resources=dict(node_config.resources),
            labels=dict(node_config.labels),
            status=status,
            im_instance_id=im_instance_id,
            im_instance_status=im_instance_status,
            node_kind=node_kind,
            priority=node_config.priority,
            provider_replica_id=provider_replica_id,
            launch_request_id=launch_request_id,
            cloud_instance_id=cloud_instance_id,
        )

    def __post_init__(self):
        assert self.node_type, "node_type should be set"

    def try_schedule(
        self,
        requests: List[ResourceRequest],
        resource_request_source: ResourceRequestSource,
        shape_keys: Optional[Dict[int, bytes]] = None,
        active_selectors: Optional[Dict[bytes, int]] = None,
        precomputed_matches: Optional[Dict[bytes, Tuple[int, bool]]] = None,
    ) -> Tuple[List[ResourceRequest], NodeUtilizationScore, bool]:
        """Try to schedule the resource requests on this node.

        This modifies the node's available resources if the requests are schedulable.
        Pass 1 places requests whose active selector is constrained on this node;
        Pass 2 places requests whose active selector is unconstrained unless this
        call already placed a constrained request and an unplaced request has a
        fitting fallback selector on this node. Within each pass, requests are
        scheduled one by one in sorted order without backtracking, restarting from
        Pass 1 if anti-affinity grows `self.labels`.

        Args:
            requests: The resource requests to be scheduled.
            resource_request_source: The source of the resource request, i.e.
                pending demands from ray actors/tasks or cluster resource constraints.
            shape_keys: Precomputed serialization keys for each request. If None,
                keys are computed on the fly (fallback).
            active_selectors: Best (lowest) schedulable selector index across
                candidate nodes by shape key. If None, each request defaults to
                its first matching selector on this node.
            precomputed_matches: Optional schedulable-selector results by shape
                key valid for this node's initial `labels`.

        Returns:
            A tuple of:
                - list of remaining requests that cannot be scheduled on this node.
                - the utilization score for this node with respect to the current
                  resource requests being scheduled.
                - whether at least one request matching a constrained active label
                  selector was scheduled in this call.
        """

        remaining, score, constrained = self._try_schedule_runs(
            _request_runs(requests, shape_keys),
            resource_request_source,
            active_selectors,
            precomputed_matches,
        )
        return (
            [r for r, _, count in remaining for _ in range(count)],
            score,
            constrained,
        )

    def _try_schedule_runs(
        self,
        pending: List[_RequestRun],
        resource_request_source: ResourceRequestSource,
        active_selectors: Optional[Dict[bytes, int]],
        precomputed_matches: Optional[Dict[bytes, Tuple[int, bool]]],
    ) -> Tuple[List[_RequestRun], NodeUtilizationScore, bool]:
        sample_by_key = {sk: r for r, sk, _ in pending}
        available_resources = self.get_available_resources(resource_request_source)
        initial_num_labels = len(self.labels)
        scheduled_constrained = False

        def role(sk: bytes, ms: Optional[Tuple[int, bool]]) -> Optional[int]:
            if ms is None:
                return None
            if active_selectors is not None:
                act = active_selectors.get(sk)
                if act is None:
                    return None
                if ms[0] > act:
                    return _DEFERRED
            return _CONSTRAINED if ms[1] else _UNCONSTRAINED

        def classify() -> Dict[bytes, Optional[int]]:
            """Role of each pending shape under this node's current labels."""
            precomputed = (
                precomputed_matches if len(self.labels) == initial_num_labels else None
            )
            out: Dict[bytes, Optional[int]] = {}
            for r, sk, _ in pending:
                if sk not in out:
                    ms = (
                        precomputed.get(sk)
                        if precomputed is not None
                        else self._first_matching_selector(r)
                    )
                    out[sk] = role(sk, ms)
            return out

        def place(target_role: int) -> bool:
            """Greedily place pending requests with `target_role` in order.

            Return True if a placement added a node label, invalidating `roles`.
            """
            nonlocal pending, scheduled_constrained
            eligible = {sk for sk, r_role in roles.items() if r_role == target_role}
            num_labels = len(self.labels)
            kept = []
            for idx, (r, sk, count) in enumerate(pending):
                if sk in eligible:
                    if self._try_schedule_one(
                        r, resource_request_source, available_resources
                    ):
                        scheduled_constrained |= target_role == _CONSTRAINED
                        count -= 1
                        if len(self.labels) > num_labels:
                            if count:
                                kept.append((r, sk, count))
                            pending = kept + pending[idx + 1 :]
                            return True
                        if count:
                            count -= self._schedule_more_copies(
                                r, count, resource_request_source, available_resources
                            )
                        if not count:
                            continue
                    eligible.remove(sk)
                kept.append((r, sk, count))
            pending = kept
            return False

        while True:
            roles = classify()
            if place(_CONSTRAINED):
                continue
            if scheduled_constrained and any(
                r_role == _DEFERRED
                and self._can_fit_request(sample_by_key[sk], available_resources)
                for sk, r_role in roles.items()
            ):
                break
            if not place(_UNCONSTRAINED):
                break

        return (
            pending,
            self._compute_score(resource_request_source),
            scheduled_constrained,
        )

    def _schedule_more_copies(
        self,
        request: ResourceRequest,
        count: int,
        source: ResourceRequestSource,
        available: Dict[str, float],
    ) -> int:
        """Place identical copies after one succeeded without changing any labels."""
        resources = dict(request.resources_bundle)
        if any(resources.values()):
            placed = 0
            while placed < count and _fits(available, resources):
                _inplace_subtract(available, resources)
                placed += 1
        else:
            # Subtracting zero leaves capacity unchanged, so all copies fit.
            placed = count
        self.get_sched_requests(source).extend([request] * placed)
        return placed

    def _compute_score(
        self,
        resource_request_source: ResourceRequestSource,
    ) -> NodeUtilizationScore:
        """Compute the utilization score for this node with respect to the current resource
        request being scheduled.

        A "higher" score means that this node is more suitable for scheduling the
        current scheduled resource requests.

        The score is a tuple of 4 values:
            1. Whether this node is a GPU node and the current resource request has
                GPU requirements:
                    0: if this node is a GPU node and the current resource request
                    placed onto the node has no GPU requirements.
                    1: if this node is not a GPU node or the current resource request
                    placed onto the node has GPU requirements.
            2. The number of resource types being scheduled.
            3. The minimum utilization rate across all resource types.
            4. The average utilization rate across all resource types.

        NOTE:
            This function is adapted from  _resource_based_utilization_scorer from
            autoscaler v1.

        TODO(rickyx): add pluggable scoring functions here.

        Args:
            resource_request_source: The resource request source to score
                against.

        Returns:
            A utilization score for this node.
        """

        sched_requests = self.get_sched_requests(resource_request_source)
        available_resources = self.get_available_resources(resource_request_source)

        # Compute the number of resource types being scheduled.
        num_matching_resource_types = 0
        sched_resource_types = set()
        previous_request = None
        for req in sched_requests:
            # Counted requests expand to consecutive references to one protobuf.
            if req is previous_request:
                continue
            previous_request = req
            for resource_name, v in req.resources_bundle.items():
                if v > 0:
                    sched_resource_types.add(resource_name)

        for sched_resource_type in sched_resource_types:
            if sched_resource_type in self.total_resources:
                num_matching_resource_types += 1

        # Compute the utilization rate for each resource type
        util_by_resources = []
        for k, v in self.total_resources.items():
            if v == 0:
                # Skip any zero values.
                continue
            if k in available_resources:
                util = (v - available_resources.get(k, 0)) / v
                assert util >= 0 and util <= 1, f"Invalid utilization: {util}"
                util_by_resources.append(v * (util**3))

        # Prefer not to launch a GPU node if there aren't any GPU requirements in the
        # resource bundle.
        gpu_ok = True
        if AUTOSCALER_CONSERVE_GPU_NODES:
            # TODO: we should also generalize this optimization for accelerators.
            # https://github.com/ray-project/ray/issues/43079
            is_gpu_node = self.total_resources.get("GPU", 0) > 0
            any_gpu_requests = "GPU" in sched_resource_types
            if is_gpu_node and not any_gpu_requests:
                gpu_ok = False

        # Prioritize avoiding gpu nodes for non-gpu workloads first,
        # then prioritize matching multiple resource types,
        # then prioritize using all resources,
        # then prioritize overall balance of multiple resources.
        return (
            gpu_ok,
            num_matching_resource_types,
            min(util_by_resources) if util_by_resources else 0,
            float(sum(util_by_resources)) / len(util_by_resources)
            if util_by_resources
            else 0,
        )

    def _first_matching_selector(
        self, request: ResourceRequest
    ) -> Optional[Tuple[int, bool]]:
        """Return `(selector_idx, is_constrained)` for the first selector this node
        satisfies, `(0, False)` if none are specified, or `None` if none match."""
        if not request.label_selectors:
            return (0, False)
        for i, selector in enumerate(request.label_selectors):
            if not selector.label_constraints:
                return (i, False)
            all_constraints_pass = True
            for constraint in selector.label_constraints:
                values = constraint.label_values
                op = constraint.operator
                node_val = self.labels.get(constraint.label_key)
                if op == _LABEL_OPERATOR_IN:
                    if node_val not in values:
                        all_constraints_pass = False
                        break
                elif op == _LABEL_OPERATOR_NOT_IN:
                    if node_val in values:
                        all_constraints_pass = False
                        break
                else:
                    all_constraints_pass = False
                    break
            if all_constraints_pass:
                return (i, True)
        return None

    def _can_fit_request(
        self,
        request: ResourceRequest,
        available_resources: Dict[str, float],
    ) -> bool:
        """Return True if `request` satisfies anti-affinity and fits on this node."""
        for constraint in request.placement_constraints:
            if constraint.HasField("anti_affinity"):
                anti_affinity = constraint.anti_affinity
                if (
                    self.labels.get(anti_affinity.label_name)
                    == anti_affinity.label_value
                ):
                    return False
        return _fits(available_resources, request.resources_bundle)

    def _schedulable_selector(
        self,
        request: ResourceRequest,
        available_resources: Dict[str, float],
    ) -> Optional[Tuple[int, bool]]:
        """Return `_first_matching_selector` if `request` fits, else `None`."""
        if not self._can_fit_request(request, available_resources):
            return None
        return self._first_matching_selector(request)

    def _try_schedule_one(
        self,
        request: ResourceRequest,
        resource_request_source: ResourceRequestSource,
        available_resources: Dict[str, float],
    ) -> bool:
        """Try to schedule one resource request on this node.

        Args:
            request: The resource request to be scheduled.
            resource_request_source: The source of the resource request, i.e.
                pending demands from ray actors/tasks or cluster resource constraints.
            available_resources: Available resources dict for
                `resource_request_source`.

        Returns:
            True if the resource request is scheduled on this node.
        """
        if not self._can_fit_request(request, available_resources):
            return False

        # Schedule the request, update resources
        _inplace_subtract(available_resources, dict(request.resources_bundle))

        # Add the request to the node.
        self.add_sched_request(request, resource_request_source)

        # Update the placement group in labels if there's any
        for constraint in request.placement_constraints:
            # We don't need to check for affinity constraints here since
            # we have already combined resource requests with the affinity
            # constraints into the same request at `combine_requests_with_affinity`.
            # We don't need node labels for enforcing affinity.
            if constraint.HasField("anti_affinity"):
                anti_affinity = constraint.anti_affinity
                self._add_label(anti_affinity.label_name, anti_affinity.label_value)

        return True

    def _add_label(self, label_name: str, label_value: str):
        """Add a label to the node.
        This assumes a label key can only have one value.
        """
        assert (
            self.labels.get(label_name) is None
            or self.labels[label_name] == label_value
        ), (
            f"Label {label_name} already exists with value "
            f"{self.labels[label_name]}, cannot set to "
            f"{label_value}"
        )
        self.labels[label_name] = label_value

    @property
    def is_running(self) -> bool:
        """Whether this instance has status `RAY_RUNNING`."""
        return self.im_instance_status == Instance.RAY_RUNNING

    def is_running_with_used_resources(self) -> bool:
        """Whether this running node has any used or allocated resources."""
        if not self.is_running:
            return False
        avail = self.get_available_resources(ResourceRequestSource.PENDING_DEMAND)
        return any(
            total - avail.get(res, 0.0) > _RESOURCE_EPSILON
            for res, total in self.total_resources.items()
        )

    @property
    def is_leaving(self) -> bool:
        """Whether this node is in a draining replica or has `RAY_STOP_REQUESTED`."""
        return (
            self.is_draining_replica
            or self.im_instance_status == Instance.RAY_STOP_REQUESTED
        )

    @property
    def is_live_draining_member(self) -> bool:
        """Whether this node is a live sibling of a draining replica needing stop."""
        return self.is_draining_replica and self.im_instance_status not in (
            Instance.RAY_STOP_REQUESTED,
            Instance.REQUESTED,
        )

    @property
    def is_locally_cancelable(self) -> bool:
        """Whether this node can be canceled without a cloud call."""
        return self.im_instance_status in (None, Instance.QUEUED)

    def __repr__(self) -> str:
        return (
            "SchedulingNode(node_type={node_type}, "
            "node_kind={node_kind}, "
            "instance_id={instance_id},"
            "instance_status={instance_status},"
            "ray_node_id={ray_node_id},"
            "idle_duration_ms={idle_duration_ms},"
            "termination_request={termination_request},"
            "status={status}, "
            "total_resources={total_resources}, "
            "available_resources_for_demand={available_resources_for_demand}, "
            "available_resources_for_cluster_resource_constraints="
            "{available_resources_for_cluster_resource_constraints},"
            "labels={labels}, launch_reason={launch_reason}), "
            "sched_requests_for_demand={sched_requests_for_demand}), "
            "sched_requests_for_cluster_resource_constraints="
            "{sched_requests_for_cluster_resources_constraint})"
        ).format(
            node_type=self.node_type,
            node_kind=self.node_kind,
            instance_id=self.im_instance_id,
            instance_status=self.im_instance_status,
            ray_node_id=self.ray_node_id,
            idle_duration_ms=self.idle_duration_ms,
            termination_request=str(message_to_dict(self.termination_request))
            if self.termination_request
            else None,
            status=self.status,
            total_resources=self.total_resources,
            available_resources_for_demand=self.available_resources_for_sched[
                ResourceRequestSource.PENDING_DEMAND
            ],
            available_resources_for_cluster_resource_constraints=self.available_resources_for_sched[  # noqa
                ResourceRequestSource.CLUSTER_RESOURCE_CONSTRAINT
            ],
            labels=self.labels,
            launch_reason=self.launch_reason,
            sched_requests_for_demand="|".join(
                str(message_to_dict(r))
                for r in self.sched_requests[ResourceRequestSource.PENDING_DEMAND]
            ),
            sched_requests_for_cluster_resources_constraint="|".join(
                str(message_to_dict(r))
                for r in self.sched_requests[
                    ResourceRequestSource.CLUSTER_RESOURCE_CONSTRAINT
                ]
            ),
        )


def _coalesce_runs(
    runs: Iterable[Tuple[bytes, int]],
) -> Tuple[Tuple[bytes, int], ...]:
    out: List[Tuple[bytes, int]] = []
    for k, c in runs:
        if out and out[-1][0] == k:
            out[-1] = (k, out[-1][1] + c)
        else:
            out.append((k, c))
    return tuple(out)


def _consume_stream(
    coalesced: Tuple[Tuple[bytes, int], ...], remaining_counts: Dict[bytes, int]
) -> Tuple[Tuple[Tuple[bytes, int, bool], ...], FrozenSet[bytes]]:
    """Record `(shape, accepted, took_all)` through the last accepted run and
    the shapes rejected after it."""
    prefix: List[Tuple[bytes, int, bool]] = []
    last_idx = -1
    for idx, (k, c) in enumerate(coalesced):
        n = remaining_counts.get(k, 0)
        take = min(c, n)
        if take:
            remaining_counts[k] = n - take
            last_idx = idx
        prefix.append((k, take, take == c))
    return (
        tuple(prefix[: last_idx + 1]),
        frozenset(k for k, _ in coalesced[last_idx + 1 :]),
    )


def _stream_matches(
    coalesced: Tuple[Tuple[bytes, int], ...],
    prefix: Tuple[Tuple[bytes, int, bool], ...],
    rejected: FrozenSet[bytes],
) -> bool:
    """Return True if each prefix run still offers its accepted count (or exact
    count when exhausted) and every trailing run's shape was already rejected."""
    m = len(prefix)
    if len(coalesced) < m:
        return False
    for (k, c), (pk, take, exact) in zip(coalesced, prefix):
        if k != pk or (c != take if exact else c < take):
            return False
    return all(coalesced[j][0] in rejected for j in range(m, len(coalesced)))


@dataclass
class _NodeAttempt:
    """Cached scheduling attempt for one candidate node in `_sched_best_node`."""

    matched: Dict[bytes, Tuple[int, bool]]
    c_matched: Tuple[Tuple[bytes, int], ...] = ()
    u_matched: Tuple[Tuple[bytes, int], ...] = ()
    # Rejected-shape sets keep cache reuse sound independent of candidate pruning.
    c_prefix: Tuple[Tuple[bytes, int, bool], ...] = ()
    c_rejected: FrozenSet[bytes] = frozenset()
    u_prefix: Tuple[Tuple[bytes, int, bool], ...] = ()
    u_rejected: FrozenSet[bytes] = frozenset()
    fallback_blockers: FrozenSet[bytes] = frozenset()
    node: Optional[SchedulingNode] = None
    scheduled_requests: List[ResourceRequest] = field(default_factory=list)
    score: Optional[NodeUtilizationScore] = None

    @classmethod
    def from_matched(cls, matched: Dict[bytes, Tuple[int, bool]]) -> "_NodeAttempt":
        return cls(
            matched=matched,
            c_matched=tuple((k, idx) for k, (idx, is_c) in matched.items() if is_c),
            u_matched=tuple((k, idx) for k, (idx, is_c) in matched.items() if not is_c),
        )

    def has_constrained(self, active_selectors: Dict[bytes, int]) -> bool:
        for k, idx in self.c_matched:
            if active_selectors.get(k) == idx:
                return True
        return False

    def matches(
        self,
        stream_for: Callable[
            [Tuple[Tuple[bytes, int], ...]], Tuple[Tuple[bytes, int], ...]
        ],
        active_selectors: Dict[bytes, int],
    ) -> bool:
        if not _stream_matches(
            stream_for(self.c_matched), self.c_prefix, self.c_rejected
        ):
            return False
        if self.fallback_blockers:
            for k in self.fallback_blockers:
                act = active_selectors.get(k)
                if act is not None and act < self.matched[k][0]:
                    return True
            return False
        return _stream_matches(
            stream_for(self.u_matched), self.u_prefix, self.u_rejected
        )

    def with_schedule(
        self,
        active_selectors: Dict[bytes, int],
        node_copy: SchedulingNode,
        new_sched: List[ResourceRequest],
        score: NodeUtilizationScore,
        stream_for: Callable[
            [Tuple[Tuple[bytes, int], ...]], Tuple[Tuple[bytes, int], ...]
        ],
        shape_keys: Optional[Dict[int, bytes]],
        requests_by_key: Dict[bytes, ResourceRequest],
        resource_request_source: ResourceRequestSource,
    ) -> "_NodeAttempt":
        counts = Counter(_shape_key(r, shape_keys) for r in new_sched)
        c_prefix, c_rejected = _consume_stream(stream_for(self.c_matched), counts)
        blockers: FrozenSet[bytes] = frozenset()
        if not any(counts.values()):
            avail = node_copy.get_available_resources(resource_request_source)
            blockers = frozenset(
                k
                for k, (m_idx, _) in self.matched.items()
                if (act := active_selectors.get(k)) is not None
                and act < m_idx
                and node_copy._can_fit_request(requests_by_key[k], avail)
            )
        u_prefix, u_rejected = (
            ((), frozenset())
            if blockers
            else _consume_stream(stream_for(self.u_matched), counts)
        )
        return _NodeAttempt(
            matched=self.matched,
            c_matched=self.c_matched,
            u_matched=self.u_matched,
            c_prefix=c_prefix,
            c_rejected=c_rejected,
            u_prefix=u_prefix,
            u_rejected=u_rejected,
            fallback_blockers=blockers,
            node=node_copy,
            scheduled_requests=new_sched,
            score=score,
        )


class _ScheduleResult(NamedTuple):
    idx: int
    node: SchedulingNode
    scheduled_requests: List[ResourceRequest]
    score: NodeUtilizationScore
    scheduled_constrained: bool


class ResourceDemandScheduler(IResourceScheduler):
    """A resource demand scheduler that schedules resource requests based on the
    following rules:
        1. Enforce the minimal count of nodes for each worker node type.
        2. Enforce the cluster resource constraints.
        3. Schedule the gang resource requests.
        4. Schedule the tasks/actor resource requests
    """

    # Statuses of pending (not yet running ray) instances that could be terminated
    # without draining ray when they are not needed. REQUESTED is excluded since
    # an in-flight launch request can't be cancelled.
    PENDING_TERMINABLE_STATUSES = (
        Instance.QUEUED,
        Instance.ALLOCATED,
        Instance.RAY_INSTALLING,
    )

    def __init__(self, event_logger: Optional[AutoscalerEventLogger] = None):
        self._event_logger = event_logger
        # Pending instances have no idle duration reported by GCS. For each node
        # type, the k-th entry is the monotonic time since which at least k + 1
        # pending nodes of that type have been continuously not needed by any
        # resource demands. It's tracked by counts rather than by instances, since
        # pending nodes of the same type are interchangeable for scheduling.
        self._pending_unneeded_since_s: Dict[NodeType, List[float]] = {}

    @dataclass
    class ScheduleContext:
        """Encapsulates the context for processing one scheduling request.

        This exposes functions to read and write the scheduling nodes, to prevent
        accidental modification of the internal state.
        """

        # The node type configs for this scheduling request.
        _node_type_configs: Dict[NodeType, NodeTypeConfig]
        # If outdated node check through launch config is disabled.
        _disable_launch_config_check: bool
        # The max number of nodes for the entire cluster.
        _max_num_nodes: Optional[int] = None
        # The idle timeout in seconds.
        _idle_timeout_s: Optional[float] = None
        # The idle timeout in seconds for the pending nodes not needed by any
        # resource demands.
        _pending_idle_timeout_s: Optional[float] = None
        # The current schedulable nodes (including pending nodes and pending requests).
        _nodes: List[SchedulingNode] = field(default_factory=list)
        # The number of nodes by node types available for launching based on the max
        # number of workers in the config. This takes into account any pending/running
        # nodes.
        _node_type_available: Dict[NodeType, int] = field(default_factory=dict)
        # The IPPR specs for the scheduling request.
        _ippr_specs: Optional[IPPRSpecs] = None
        # The availability scores of cloud resource. A low score suggests that
        # this type of resource has historically experienced allocation failures,
        # and the weight of this type should be reduced during scheduling.
        _cloud_resource_availabilities: Dict[NodeType, float] = field(
            default_factory=dict
        )
        # The recoverable cloud resource availability score.
        # Similar to _cloud_resource_availabilities, but it will recover from 0.0 to 1.0
        # linearly over RAY_AUTOSCALER_AVAILABILITY_RECOVERY_S seconds.
        _recoverable_resource_availabilities: Dict[NodeType, float] = field(
            default_factory=dict
        )

        def __init__(
            self,
            nodes: List[SchedulingNode],
            node_type_configs: Dict[NodeType, NodeTypeConfig],
            cloud_resource_availabilities: Dict[NodeType, float],
            recoverable_resource_availabilities: Dict[NodeType, float],
            disable_launch_config_check: bool,
            max_num_nodes: Optional[int] = None,
            idle_timeout_s: Optional[float] = None,
            ippr_specs: Optional[IPPRSpecs] = None,
            pending_idle_timeout_s: Optional[float] = None,
            pinned_gang_specs: Optional[
                List[Tuple[str, Set[str], List[ResourceRequest]]]
            ] = None,
            replica_view: Optional[MultiHostReplicaView] = None,
        ):
            self._nodes = nodes
            self._node_type_configs = node_type_configs
            self._max_num_nodes = max_num_nodes
            self._idle_timeout_s = idle_timeout_s
            self._pending_idle_timeout_s = pending_idle_timeout_s
            self._disable_launch_config_check = disable_launch_config_check
            self._ippr_specs = ippr_specs
            self._cloud_resource_availabilities = cloud_resource_availabilities
            self._recoverable_resource_availabilities = (
                recoverable_resource_availabilities
            )
            self._pending_domain_ids = itertools.count()
            self._pinned_gang_specs: List[
                Tuple[str, Set[str], List[ResourceRequest]]
            ] = list(pinned_gang_specs or ())
            self._replica_sizes: Dict[NodeType, int] = self._multihost_replica_sizes(
                node_type_configs
            )
            self._provider_rids_by_type: Dict[NodeType, Dict[str, str]] = {}
            self._suppressed_runtime_keys: Dict[NodeType, Set[str]] = {}
            self._headroom: Optional[int] = None
            self._replica_view = replica_view or MultiHostReplicaView()
            self._init_replicas()
            self._missing_slots_for_max: Dict[
                NodeType, int
            ] = self._compute_missing_slots_for_max()
            self._refresh_capacity_stats()

        def group_multihost_nodes_by_replica(
            self, nodes: List[SchedulingNode]
        ) -> Dict[NodeType, Dict[str, List[SchedulingNode]]]:
            """Group non-`TO_TERMINATE` multi-worker nodes by `(node_type, replica_id)`."""
            replica_sizes = self.get_multihost_replica_sizes()
            grouped: Dict[NodeType, Dict[str, List[SchedulingNode]]] = defaultdict(
                lambda: defaultdict(list)
            )
            for node in nodes:
                if (
                    node.node_type in replica_sizes
                    and node.status != SchedulingNodeStatus.TO_TERMINATE
                    and node.replica_id is not None
                ):
                    grouped[node.node_type][node.replica_id].append(node)
            return grouped

        def get_suppressed_runtime_keys(self, node_type: NodeType) -> Set[str]:
            return set(self._suppressed_runtime_keys.get(node_type, ()))

        def effective_idle_timeout_s(
            self, cfg: Optional[NodeTypeConfig]
        ) -> Optional[float]:
            return (
                cfg.idle_timeout_s
                if cfg is not None and cfg.idle_timeout_s is not None
                else self._idle_timeout_s
            )

        def get_pinned_domains(self) -> Dict[str, Set[str]]:
            pinned: Dict[str, Set[str]] = defaultdict(set)
            for loc_key, allowed, _ in self._pinned_gang_specs:
                pinned[loc_key].update(allowed)
            return dict(pinned)

        def get_pinned_gang_specs(
            self,
        ) -> List[Tuple[str, Set[str], List[ResourceRequest]]]:
            return self._pinned_gang_specs

        def set_infeasible_gang_requests(
            self, gang_requests: List[GangResourceRequest]
        ) -> None:
            self._pinned_gang_specs = _pinned_gang_specs(gang_requests)

        def get_provider_rids_by_type(self) -> Dict[NodeType, Dict[str, str]]:
            return self._provider_rids_by_type

        def new_pending_domain(self, tag: str) -> str:
            return f"{_PENDING_DOMAIN_PREFIX}{tag}:{next(self._pending_domain_ids):06d}"

        def _init_replicas(self) -> None:
            """Group worker nodes of replica-configured types into fixed replicas."""
            for node_type, cfg in self._node_type_configs.items():
                if cfg.replica_config is None:
                    continue
                type_nodes = [
                    n
                    for n in self._nodes
                    if n.node_type == node_type and n.node_kind != NodeKind.HEAD
                ]
                provider_rids, suppressed = group_replicas(
                    node_type,
                    cfg,
                    type_nodes,
                    replica_view=self._replica_view,
                    new_pending_domain_fn=self.new_pending_domain,
                    disable_launch_config_check=self._disable_launch_config_check,
                )
                self._provider_rids_by_type[node_type] = provider_rids
                self._suppressed_runtime_keys[node_type] = suppressed

        def _provider_replica_counts(
            self,
        ) -> Tuple[Dict[NodeType, Counter], Dict[NodeType, Set[str]]]:
            prov_counts: Dict[NodeType, Counter] = defaultdict(Counter)
            leaving_prov_rids: Dict[NodeType, Set[str]] = defaultdict(set)
            seen_cids: Set[Tuple[NodeType, str, str]] = set()
            for n in self._nodes:
                nt = n.node_type
                if nt not in self._replica_sizes:
                    continue
                prov_rid = self._provider_rids_by_type.get(nt, {}).get(n.replica_id)
                if not prov_rid:
                    continue
                if n.status == SchedulingNodeStatus.TO_TERMINATE or n.is_leaving:
                    leaving_prov_rids[nt].add(prov_rid)
                if n.cloud_instance_id:
                    cid_key = (nt, prov_rid, n.cloud_instance_id)
                    if cid_key in seen_cids:
                        continue
                    seen_cids.add(cid_key)
                prov_counts[nt][prov_rid] += 1
            return prov_counts, leaving_prov_rids

        def _compute_missing_slots_for_max(self) -> Dict[NodeType, int]:
            """Count cloud slots held by degraded or stopping replicas absent from `_nodes`."""
            if not self._replica_sizes:
                return {}
            prov_counts, _ = self._provider_replica_counts()
            missing_max: Dict[NodeType, int] = {}
            for nt, size in self._replica_sizes.items():
                counts = prov_counts[nt]
                gap_max = sum(
                    size - cnt for cnt in counts.values() if cnt < size
                ) + sum(
                    size
                    for r_nt, rid in self._replica_view.rep_occupying
                    if r_nt == nt and rid not in counts
                )
                if gap_max > 0:
                    missing_max[nt] = gap_max
            return missing_max

        def get_missing_replica_slots_for_max(self) -> Dict[NodeType, int]:
            """Return missing replica cloud slots counted toward worker caps."""
            return self._missing_slots_for_max

        def get_missing_replica_slots_for_min_by_rep(
            self,
        ) -> Dict[NodeType, Dict[str, int]]:
            """Return missing slots per non-leaving provider replica for `min_worker_nodes`."""
            if not self._replica_sizes:
                return {}
            prov_counts, leaving_prov_rids = self._provider_replica_counts()
            missing_by_rep: Dict[NodeType, Dict[str, int]] = {}
            for nt, size in self._replica_sizes.items():
                leaving = leaving_prov_rids[nt]
                gaps = {
                    rid: size - cnt
                    for rid, cnt in prov_counts[nt].items()
                    if cnt < size and rid not in leaving
                }
                if gaps:
                    missing_by_rep[nt] = gaps
            return missing_by_rep

        def get_headroom(self) -> Optional[int]:
            """Return remaining global worker capacity under `max_num_nodes`, or None."""
            return self._headroom

        def make_replica_nodes(
            self, node_type: NodeType, include_ippr_caps: bool = True
        ) -> List[SchedulingNode]:
            """Create one `TO_LAUNCH` replica for `node_type`."""
            cfg = self._node_type_configs[node_type]
            ippr_grp = (
                self._ippr_specs.groups.get(node_type)
                if include_ippr_caps and self._ippr_specs
                else None
            )
            ippr_caps = (
                {
                    "CPU": float(max(ippr_grp.max_cpu, cfg.resources.get("CPU", 0))),
                    "memory": float(
                        max(ippr_grp.max_memory, cfg.resources.get("memory", 0))
                    ),
                }
                if ippr_grp is not None
                else None
            )
            replica = []
            for _ in range(cfg.workers_per_replica):
                node = SchedulingNode.from_node_config(
                    cfg,
                    status=SchedulingNodeStatus.TO_LAUNCH,
                    node_kind=NodeKind.WORKER,
                )
                if ippr_caps is not None:
                    node.update_total_resources(ippr_caps)
                replica.append(node)
            if cfg.replica_config is not None:
                assign_planned_slots(
                    replica,
                    cfg,
                    [],
                    self.new_pending_domain(node_type),
                    suppressed_runtime_keys=self._suppressed_runtime_keys.get(
                        node_type
                    ),
                )
            return replica

        @staticmethod
        def _multihost_replica_sizes(
            node_type_configs: Dict[NodeType, NodeTypeConfig],
        ) -> Dict[NodeType, int]:
            return {
                nt: cfg.workers_per_replica
                for nt, cfg in node_type_configs.items()
                if cfg.workers_per_replica > 1
            }

        def get_multihost_replica_sizes(self) -> Dict[NodeType, int]:
            return self._replica_sizes

        @classmethod
        def from_schedule_request(
            cls,
            req: SchedulingRequest,
        ) -> "ResourceDemandScheduler.ScheduleContext":
            """Create a schedule context from a schedule request.

            Args:
                req: The scheduling request containing cluster instances, configs,
                    resource demands, and optional multi-host `replica_view`.

            Returns:
                An initialized `ScheduleContext` with grouped multi-worker replicas
                and capacity statistics.

            Raises:
                ValueError: If multi-worker instances are present and `req.replica_view`
                    is None.
            """
            nodes = []
            node_type_configs = req.node_type_configs

            replica_sizes = cls._multihost_replica_sizes(node_type_configs)
            if (
                replica_sizes
                and req.replica_view is None
                and any(
                    inst.im_instance is not None
                    and inst.im_instance.instance_type in replica_sizes
                    for inst in req.current_instances
                )
            ):
                raise ValueError(
                    "SchedulingRequest.replica_view is required when "
                    "multi-worker instances are present."
                )

            # Drop REQUESTED rows from torn-down multi-worker launches here; Reconciler
            # marks them ALLOCATION_FAILED and cannot terminate REQUESTED instances.
            torn_down_lids = req.replica_view.torn_down_lids if req.replica_view else ()
            for instance in req.current_instances:
                im = instance.im_instance
                if (
                    im is not None
                    and im.status == Instance.REQUESTED
                    and (im.instance_type, im.launch_request_id) in torn_down_lids
                ):
                    continue
                node = SchedulingNode.new(
                    instance,
                    node_type_configs,
                    req.disable_launch_config_check,
                )
                if node:
                    nodes.append(node)
                    if (
                        req.ippr_statuses
                        and req.ippr_specs
                        and instance.cloud_instance_id in req.ippr_statuses
                        and node.node_type in req.ippr_specs.groups
                    ):
                        # Attach the current IPPR state of the node and its IPPR spec for
                        # later resizing.
                        node.ippr_spec = req.ippr_specs.groups[node.node_type]
                        node.ippr_status = req.ippr_statuses[instance.cloud_instance_id]
                        if node.ray_node_id:
                            node.ippr_status.raylet_id = node.ray_node_id

            # Project vanished mid-boot batch slots as pending REQUESTED nodes
            # so replica grouping, demand packing, min, and max caps treat an
            # unclaimed vanished batch identically to a full REQUESTED batch.
            if req.replica_view is not None:
                for (v_nt, v_lid), v_cids in sorted(
                    req.replica_view.vanished_cids_by_lid.items()
                ):
                    v_cfg = node_type_configs.get(v_nt)
                    if v_cfg is None:
                        continue
                    for _ in v_cids:
                        slot = SchedulingNode.from_node_config(
                            v_cfg,
                            SchedulingNodeStatus.SCHEDULABLE,
                            node_kind=NodeKind.WORKER,
                            im_instance_status=Instance.REQUESTED,
                            launch_request_id=v_lid,
                        )
                        slot.is_vanished_slot = True
                        nodes.append(slot)

            return cls(
                nodes=nodes,
                node_type_configs=node_type_configs,
                cloud_resource_availabilities=req.cloud_resource_availabilities,
                recoverable_resource_availabilities=req.recoverable_resource_availabilities,
                disable_launch_config_check=req.disable_launch_config_check,
                max_num_nodes=req.max_num_nodes,
                idle_timeout_s=req.idle_timeout_s,
                pending_idle_timeout_s=req.pending_idle_timeout_s,
                ippr_specs=req.ippr_specs,
                pinned_gang_specs=_pinned_gang_specs(req.gang_resource_requests),
                replica_view=req.replica_view,
            )

        def get_nodes(self) -> List[SchedulingNode]:
            """Get the current nodes with filter.

            Returns:
                A list of nodes.
            """
            nodes = copy.deepcopy(self._nodes)
            return nodes

        def peek_nodes(self) -> List[SchedulingNode]:
            """Return a shallow list snapshot of the context's nodes without deepcopy."""
            return list(self._nodes)

        def get_node_type_available(self) -> Dict[NodeType, int]:
            return copy.deepcopy(self._node_type_available)

        def get_cluster_shape(self) -> Dict[NodeType, int]:
            cluster_shape = defaultdict(int)
            for node in iter_unique_replica_slots(
                (
                    n
                    for n in self._nodes
                    if n.status != SchedulingNodeStatus.TO_TERMINATE
                ),
                self._replica_sizes,
            ):
                cluster_shape[node.node_type] += 1
            return cluster_shape

        def get_cluster_resources(self) -> Dict[str, float]:
            """Aggregate total cluster resources.

            Sums each node's `total_resources` across the current context,
            excluding nodes marked `TO_TERMINATE`.

            Returns:
                A dict mapping resource names to their summed resources.
            """
            cluster_resources = defaultdict(float)
            for node in self._nodes:
                if node.status == SchedulingNodeStatus.TO_TERMINATE:
                    # Skip the nodes that are to be terminated.
                    continue

                for key, value in node.total_resources.items():
                    cluster_resources[key] += value
            return cluster_resources

        def get_pending_idle_timeout_s(self) -> Optional[float]:
            return self._pending_idle_timeout_s

        def get_cloud_resource_availabilities(self) -> Dict[NodeType, float]:
            return copy.deepcopy(self._cloud_resource_availabilities)

        def get_recoverable_resource_availabilities(self) -> Dict[NodeType, float]:
            return copy.deepcopy(self._recoverable_resource_availabilities)

        def _refresh_capacity_stats(self) -> None:
            # Locally canceled launches hold no cloud capacity.
            node_type_existing = Counter(
                n.node_type
                for n in iter_unique_replica_slots(
                    (
                        n
                        for n in self._nodes
                        if not (
                            n.status == SchedulingNodeStatus.TO_TERMINATE
                            and n.is_locally_cancelable
                        )
                    ),
                    self._replica_sizes,
                )
            )
            node_type_existing.update(self._missing_slots_for_max)
            self._node_type_available = defaultdict(
                int,
                {
                    nt: cfg.max_worker_nodes - node_type_existing[nt]
                    for nt, cfg in self._node_type_configs.items()
                },
            )
            self._headroom = (
                self._max_num_nodes - sum(node_type_existing.values())
                if self._max_num_nodes is not None
                else None
            )

        def update(self, new_nodes: List[SchedulingNode]) -> None:
            """Update the context with the new nodes."""
            self._nodes = new_nodes
            # `_missing_slots_for_max` depends only on provider-backed replica
            # slots established at init (unchanged by TO_LAUNCH/TO_TERMINATE).
            self._refresh_capacity_stats()

        def with_ordered_nodes(
            self, nodes: List[SchedulingNode]
        ) -> "ResourceDemandScheduler.ScheduleContext":
            """Return a shallow copy of this context with reordered `nodes`."""
            ctx = copy.copy(self)
            ctx._nodes = nodes
            return ctx

        def restricted_to(
            self,
            nodes: List[SchedulingNode],
            node_type_available: Optional[Dict[NodeType, int]] = None,
        ) -> "ResourceDemandScheduler.ScheduleContext":
            """Return a shallow copy of this context restricted to `nodes`."""
            ctx = copy.copy(self)
            ctx._nodes = nodes
            ctx._node_type_available = (
                dict(node_type_available) if node_type_available is not None else {}
            )
            return ctx

        def get_max_num_nodes(self) -> Optional[int]:
            """Get the max number of nodes for the entire cluster."""
            return self._max_num_nodes

        def get_node_type_configs(self) -> Dict[NodeType, NodeTypeConfig]:
            return self._node_type_configs

        def __str__(self) -> str:
            return "ScheduleContext({} nodes, node_type_available={})".format(
                len(self._nodes), dict(self._node_type_available)
            )

        def get_ippr_requests(self) -> List[IPPRStatus]:
            """Return IPPR actions to perform this iteration.

            Collects all nodes with an ``IPPRStatus`` that are ready to resize,
            i.e. have a raylet id, have a newly queued status, and a desired
            different from current resources.

            Returns:
                A list of ``IPPRStatus`` to send to the cloud provider for
                in-place pod resize.
            """
            return [
                node.ippr_status
                for node in self._nodes
                if node.ippr_status is not None
                and node.ippr_status.has_resize_request_to_send()
            ]

        def get_launch_requests(self) -> List[LaunchRequest]:
            """Get the launch requests for the nodes that are to be launched."""
            launch_by_type = defaultdict(int)
            for node in self._nodes:
                if node.status == SchedulingNodeStatus.TO_LAUNCH:
                    launch_by_type[node.node_type] += 1

            launch_requests = []
            for instance_type, count in launch_by_type.items():
                launch_requests.append(
                    LaunchRequest(
                        instance_type=instance_type,
                        count=count,
                        id=str(uuid.uuid4()),
                        request_ts_ms=time.time_ns() // 1000,
                    )
                )
            return launch_requests

        def get_terminate_requests(
            self,
        ) -> List[TerminationRequest]:
            """Get the terminate requests for the nodes that are to be terminated."""
            return [
                node.termination_request
                for node in self._nodes
                if node.termination_request is not None
            ]

    def schedule(self, request: SchedulingRequest) -> SchedulingReply:
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                "Scheduling for request: resource_request={}, gang_resource_request={}, "
                "cluster_constraint={}".format(
                    ResourceRequestUtil.to_dict_list(request.resource_requests),
                    ProtobufUtil.to_dict_list(request.gang_resource_requests),
                    ProtobufUtil.to_dict_list(request.cluster_resource_constraints),
                )
            )

        ctx = ResourceDemandScheduler.ScheduleContext.from_schedule_request(request)

        # Enforce outdate nodes.
        ResourceDemandScheduler._terminate_outdated_nodes(ctx)

        # Enforce the minimal count of nodes for each worker node type.
        ResourceDemandScheduler._enforce_min_workers_per_type(ctx)

        # Enforce the max worker nodes count.
        ResourceDemandScheduler._enforce_max_workers_per_type(ctx)

        # Enforce the max worker nodes count globally.
        ResourceDemandScheduler._enforce_max_workers_global(ctx)

        # Enforce the cluster resource constraints.
        infeasible_constraints = ResourceDemandScheduler._enforce_resource_constraints(
            ctx, request.cluster_resource_constraints
        )

        # Schedule the gang resource requests.
        infeasible_gang_requests = (
            ResourceDemandScheduler._sched_gang_resource_requests(
                ctx, request.gang_resource_requests
            )
        )
        # Recompute pinned gang specs from only the unscheduled gang requests so
        # pending/idle termination protects domains still needed by them.
        ctx.set_infeasible_gang_requests(infeasible_gang_requests)

        # Schedule the tasks/actor resource requests
        infeasible_requests = ResourceDemandScheduler._sched_resource_requests(
            ctx,
            ResourceRequestUtil.ungroup_by_count(request.resource_requests),
        )

        # Pending nodes not needed by the resource demands are considered idle.
        pending_node_since = (
            self._update_pending_nodes_idle_duration(ctx)
            if ctx.get_pending_idle_timeout_s() is not None
            else None
        )

        # Shutdown any idle nodes that's not needed (e.g. no resource constraints.
        # not needed by min_worker count, etc.)
        ResourceDemandScheduler._enforce_idle_termination(ctx)
        if pending_node_since is not None:
            self._release_terminated_pending_nodes_idle_duration(
                ctx, pending_node_since
            )

        cluster_resources = ctx.get_cluster_resources()

        capped_node_types: Set[NodeType] = set()
        infeasible_constraints, capped_constraints = self._split_capped(
            ctx,
            infeasible_constraints,
            self._enforce_resource_constraints,
            capped_node_types,
        )
        infeasible_gang_requests, capped_gang_requests = self._split_capped(
            ctx,
            infeasible_gang_requests,
            self._sched_gang_resource_requests,
            capped_node_types,
        )
        infeasible_requests, capped_requests = self._split_capped(
            ctx, infeasible_requests, self._sched_resource_requests, capped_node_types
        )

        # Compute the number of nodes to launch.
        reply = SchedulingReply(
            infeasible_resource_requests=infeasible_requests,
            infeasible_gang_resource_requests=infeasible_gang_requests,
            infeasible_cluster_resource_constraints=infeasible_constraints,
            capped_resource_requests=capped_requests,
            capped_gang_resource_requests=capped_gang_requests,
            capped_cluster_resource_constraints=capped_constraints,
            to_launch=ctx.get_launch_requests(),
            to_ippr=ctx.get_ippr_requests(),
            to_terminate=ctx.get_terminate_requests(),
            cluster_resources=cluster_resources,
        )

        if self._event_logger is not None:
            try:
                self._event_logger.log_cluster_scheduling_update(
                    launch_requests=reply.to_launch,
                    terminate_requests=reply.to_terminate,
                    infeasible_requests=infeasible_requests,
                    infeasible_gang_requests=infeasible_gang_requests,
                    infeasible_cluster_resource_constraints=infeasible_constraints,
                    capped_node_types=capped_node_types,
                    cluster_resources=cluster_resources,
                )
            except Exception:
                logger.exception("Failed to emit event logs.")

        return reply

    @staticmethod
    def _split_capped(
        ctx: "ResourceDemandScheduler.ScheduleContext",
        unmet: List[_Demand],
        schedule_fn: Callable[
            ["ResourceDemandScheduler.ScheduleContext", List[_Demand]], List[_Demand]
        ],
        capped_node_types: Set[NodeType],
    ) -> Tuple[List[_Demand], List[_Demand]]:
        """Split unmet demand by whether only max_workers holds it back.

        Args:
            ctx: The schedule context.
            unmet: The demand that ``schedule_fn`` could not schedule on ``ctx``.
            schedule_fn: Schedules demand and returns the part that doesn't fit.
            capped_node_types: Collects the node types that the capped demand needs.

        Returns:
            The infeasible demand and the capped demand.
        """
        if not unmet:
            return [], []

        def count_launches(ctx: "ResourceDemandScheduler.ScheduleContext") -> Counter:
            return Counter(
                node.node_type
                for node in ctx.peek_nodes()
                if node.status == SchedulingNodeStatus.TO_LAUNCH
            )

        def get_key(demand: _Demand) -> bytes:
            if isinstance(demand, GangResourceRequest):
                # `details` names the placement group and doesn't affect scheduling.
                demand = GangResourceRequest(
                    requests=demand.requests, bundle_selectors=demand.bundle_selectors
                )
            return demand.SerializeToString(deterministic=True)

        # Try one of each distinct demand again, without the limits. Scaling max_workers
        # leaves node types with max_workers=0 turned off, and is still a multiple of
        # workers_per_replica.
        keys = [get_key(demand) for demand in unmet]
        configs = ctx.get_node_type_configs()
        unlimited = copy.copy(ctx)
        unlimited._max_num_nodes = None
        unlimited._node_type_configs = {
            node_type: replace(
                config, max_worker_nodes=config.max_worker_nodes * 10**9
            )
            for node_type, config in configs.items()
        }
        unlimited.update(ctx.peek_nodes())
        infeasible_keys = {
            get_key(demand)
            for demand in schedule_fn(unlimited, list(dict(zip(keys, unmet)).values()))
        }
        # A higher max_workers doesn't add head nodes.
        capped_node_types.update(
            node_type
            for node_type in count_launches(unlimited) - count_launches(ctx)
            if not configs[node_type].is_head_node_type
        )

        infeasible, capped = [], []
        for key, demand in zip(keys, unmet):
            (infeasible if key in infeasible_keys else capped).append(demand)
        return infeasible, capped

    @staticmethod
    def _enforce_max_workers_per_type(
        ctx: "ResourceDemandScheduler.ScheduleContext",
    ) -> None:
        """Enforce the max number of workers for each node type."""
        all_nodes = ctx.get_nodes()

        non_terminating_nodes_by_type = defaultdict(list)
        terminating_nodes = []
        for node in all_nodes:
            if node.status == SchedulingNodeStatus.TO_TERMINATE:
                terminating_nodes.append(node)
            else:
                non_terminating_nodes_by_type[node.node_type].append(node)

        missing_by_type = ctx.get_missing_replica_slots_for_max()
        for (
            node_type,
            non_terminate_nodes_of_type,
        ) in non_terminating_nodes_by_type.items():
            limit = ctx.get_node_type_configs()[node_type].max_worker_nodes
            (
                to_terminate,
                remained_nodes,
            ) = ResourceDemandScheduler._terminate_until_within_cap(
                ctx,
                non_terminate_nodes_of_type,
                limit,
                missing_by_type.get(node_type, 0),
                TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
            )
            non_terminating_nodes_by_type[node_type] = remained_nodes
            terminating_nodes.extend(to_terminate)

        non_terminating_nodes = []
        for nodes in non_terminating_nodes_by_type.values():
            non_terminating_nodes.extend(nodes)

        assert len(all_nodes) == (
            len(terminating_nodes) + len(non_terminating_nodes)
        ), "The number of nodes should be the same after enforcing max nodes per type."

        ctx.update(terminating_nodes + non_terminating_nodes)

        if terminating_nodes:
            logger.debug(
                f"Terminating {len(terminating_nodes)} "
                "nodes for per node type max num node's constraints."
            )

    @staticmethod
    def _enforce_max_workers_global(
        ctx: "ResourceDemandScheduler.ScheduleContext",
    ) -> None:
        """Enforce the max number of workers for the entire cluster."""
        num_max_nodes = ctx.get_max_num_nodes()
        if not num_max_nodes:
            return
        headroom = ctx.get_headroom()
        if headroom is not None and headroom >= 0:
            return

        all_nodes = ctx.get_nodes()

        terminating_nodes = []
        non_terminating_nodes = []

        for node in all_nodes:
            if node.status == SchedulingNodeStatus.TO_TERMINATE:
                terminating_nodes.append(node)
            else:
                non_terminating_nodes.append(node)

        missing_global = sum(ctx.get_missing_replica_slots_for_max().values())
        (
            to_terminate_nodes,
            non_terminating_nodes,
        ) = ResourceDemandScheduler._terminate_until_within_cap(
            ctx,
            non_terminating_nodes,
            num_max_nodes,
            missing_global,
            TerminationRequest.Cause.MAX_NUM_NODES,
        )

        terminating_nodes.extend(to_terminate_nodes)
        assert len(all_nodes) == (
            len(terminating_nodes) + len(non_terminating_nodes)
        ), "The number of nodes should be the same after enforcing max nodes."

        ctx.update(terminating_nodes + non_terminating_nodes)

    @staticmethod
    def _terminate_until_within_cap(
        ctx: "ResourceDemandScheduler.ScheduleContext",
        nodes: List[SchedulingNode],
        limit: int,
        missing_slots: int,
        cause: TerminationRequest.Cause,
    ) -> Tuple[List[SchedulingNode], List[SchedulingNode]]:
        """Terminate ordered units from `nodes` until `limit` is satisfied, never
        selecting a head node.

        Args:
            ctx: The current schedule context.
            nodes: Candidate nodes subject to the cap.
            limit: Maximum allowed live worker count for the enforced cap, recorded
                in the termination request as the cap named by `cause`.
            missing_slots: Missing cloud slots held by degraded or stopping
                multi-worker replicas.
            cause: Termination cause, either MAX_NUM_NODES or
                MAX_NUM_NODE_PER_TYPE.

        Returns:
            Tuple of `(terminated_nodes, remained_nodes)`.
        """
        assert cause in [
            TerminationRequest.Cause.MAX_NUM_NODES,
            TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
        ], "Other termination causes don't have to select nodes for termination."

        replica_sizes = ctx.get_multihost_replica_sizes()
        base_real = count_replica_slots(nodes, replica_sizes)
        if base_real + missing_slots <= limit:
            return [], nodes

        worker_nodes = list(nodes)
        head_node = None
        for i, node in enumerate(worker_nodes):
            if node.node_kind == NodeKind.HEAD:
                head_node = worker_nodes.pop(i)
                break

        if base_real <= limit and not any(
            n.is_locally_cancelable or n.is_live_draining_member for n in worker_nodes
        ):
            return [], nodes

        pinned_domains = ctx.get_pinned_domains()
        units = build_termination_units(
            worker_nodes,
            replica_sizes,
            sort_key=ResourceDemandScheduler._sort_nodes_for_termination,
            pinned_domains=pinned_domains,
        )
        # Use `missing_slots` only to cancel local launches (TO_LAUNCH or QUEUED)
        # and finish draining leaving replicas, never to evict healthy
        # allocated/running pods when `base_real <= limit`.
        terminated_nodes: List[SchedulingNode] = []
        remained_nodes: List[SchedulingNode] = []
        for unit in units:
            is_soft_evictable = all(n.is_locally_cancelable for n in unit) or any(
                n.is_live_draining_member for n in unit
            )
            if base_real > limit or (
                is_soft_evictable and base_real + missing_slots > limit
            ):
                terminated_nodes.extend(unit)
                base_real -= count_replica_slots(unit, replica_sizes)
            else:
                remained_nodes.extend(unit)
        # The head could be None if there's no head node being reported yet
        # from the ray cluster.
        if head_node:
            remained_nodes.append(head_node)

        is_global = cause == TerminationRequest.Cause.MAX_NUM_NODES
        max_num_nodes, max_num_nodes_per_type = (
            (limit, None) if is_global else (None, limit)
        )
        for node in terminated_nodes:
            was_to_launch = node.status == SchedulingNodeStatus.TO_LAUNCH
            node.status = SchedulingNodeStatus.TO_TERMINATE
            if was_to_launch or not node.im_instance_id:
                # Locally planned launches and vanished-slot placeholders have no
                # IM instance to terminate; an empty instance_id fails IM updates.
                continue
            node.termination_request = TerminationRequest(
                id=str(uuid.uuid4()),
                instance_id=node.im_instance_id,
                ray_node_id=node.ray_node_id,
                cause=cause,
                instance_type=node.node_type,
                instance_status=node.im_instance_status,
                details=(
                    f"Terminating node due to {TerminationRequest.Cause.Name(cause)}: "
                    f"max_num_nodes={max_num_nodes}, "
                    f"max_num_nodes_per_type={max_num_nodes_per_type}"
                ),
            )
            if is_global:
                node.termination_request.max_num_nodes = limit
            else:
                node.termination_request.max_num_nodes_per_type = limit

        return terminated_nodes, remained_nodes

    @staticmethod
    def _sort_nodes_for_termination(node: SchedulingNode) -> Tuple:
        """Sort the nodes for termination increasingly by:

            1. First if ray hasn't been started yet
            2. Then if the nodes are idle
            3. Then with lower resources util nodes first.

        Such that nodes sorted earlier will be terminated first.
        """

        running_ray = len(node.ray_node_id) > 0
        # Reverse the idle duration such that the nodes with the largest idle duration
        # will be terminated first.
        idle_dur = -1 * node.idle_duration_ms
        available_resources = node.get_available_resources(
            ResourceRequestSource.PENDING_DEMAND
        )

        utils_per_resources = {}
        for resource, total in node.total_resources.items():
            if total <= 0:
                continue
            utils_per_resources[resource] = (
                total - available_resources.get(resource, 0)
            ) / total

        avg_util = (
            sum(utils_per_resources.values()) / len(utils_per_resources)
            if utils_per_resources
            else 0
        )

        return (running_ray, idle_dur, avg_util)

    @staticmethod
    def _enforce_min_workers_per_type(
        ctx: "ResourceDemandScheduler.ScheduleContext",
    ) -> None:
        """Enforce the minimal count of nodes for each worker node type."""

        # Count the existing nodes by type
        count_by_node_type = ctx.get_cluster_shape()
        missing_slots = {
            nt: sum(reps.values())
            for nt, reps in ctx.get_missing_replica_slots_for_min_by_rep().items()
        }

        new_nodes = []
        # Launch new nodes to satisfy min count for each node type.
        for (
            node_type,
            node_type_config,
        ) in ctx.get_node_type_configs().items():
            cur_count = count_by_node_type.get(node_type, 0) + missing_slots.get(
                node_type, 0
            )
            min_count = node_type_config.min_worker_nodes
            if cur_count < min_count:
                deficit = min_count - cur_count
                logger.info(
                    f"Adding {deficit} nodes to satisfy min count for "
                    f"node type: {node_type}."
                )
                size = node_type_config.workers_per_replica
                for _ in range((deficit + size - 1) // size):
                    new_nodes.extend(
                        ctx.make_replica_nodes(node_type, include_ippr_caps=False)
                    )
        # NOTE: we assume the aggregated number of min workers across all node types
        # should not exceed any globally enforced max_num_nodes

        # Add the new nodes to the existing nodes and update the context.
        ctx.update(new_nodes + ctx.get_nodes())

    @staticmethod
    def _enforce_resource_constraints(
        ctx: "ResourceDemandScheduler.ScheduleContext",
        constraints: List[ClusterResourceConstraint],
    ) -> List[ClusterResourceConstraint]:
        """Enforce the cluster resource constraints.

        Args:
            ctx: The schedule context.
            constraints: The cluster resource constraints.

        Returns:
            A list of infeasible constraints.

        Notes:
            It's different from the other scheduling functions since it doesn't actually
        schedule any resource requests. Instead, it asks if the cluster could be
        upscale to a certain shape to fulfill the constraints.
        """

        # NOTE: we currently only have 1 constraint from a cluster, but
        # we may have multiple in the future.
        assert len(constraints) <= 1, "Max 1 cluster resource constraint is supported."
        if len(constraints) == 0:
            # No cluster resource constraints - nothing needs to be done.
            return []

        constraint = constraints[0]
        # Flatten the requests for iterating through.
        requests = ResourceRequestUtil.ungroup_by_count(constraint.resource_requests)

        # Pass the empty nodes to schedule.
        scheduled_nodes, infeasible = ResourceDemandScheduler._try_schedule(
            ctx,
            requests,
            resource_request_source=ResourceRequestSource.CLUSTER_RESOURCE_CONSTRAINT,
        )

        if infeasible:
            # Unable to satisfy the constraint.
            return [constraint]

        ctx.update(scheduled_nodes)
        return []

    @staticmethod
    def _sched_resource_requests(
        ctx: "ResourceDemandScheduler.ScheduleContext",
        requests: List[ResourceRequest],
    ) -> List[ResourceRequest]:
        """Schedule the resource requests.

        Args:
            ctx: The schedule context.
            requests: The resource requests.

        Returns:
            A list of infeasible resource requests.
        """
        nodes, infeasible = ResourceDemandScheduler._try_schedule(
            ctx, requests, resource_request_source=ResourceRequestSource.PENDING_DEMAND
        )

        # Regardless if there's feasible, we will update the context for schedule nodes.
        ctx.update(nodes)

        return infeasible

    @staticmethod
    def _sched_gang_resource_requests(
        ctx: "ResourceDemandScheduler.ScheduleContext",
        gang_requests: List[GangResourceRequest],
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

        Returns:
            A list of infeasible gang resource requests.
        """
        infeasible_gang_requests = []
        # Try fulfilling the gang requests one by one.
        for gang_req in sorted(gang_requests, key=_gang_request_sort_key, reverse=True):
            if gang_req.bundle_selectors:
                # TODO: @ryanaoleary multiple `bundle_selectors` will be supported
                # for `fallback_strategy`.
                options = [gang_req.bundle_selectors[0]]
            else:
                # Use legacy field if `bundle_selectors` not provided.
                options = [BundleSelector(resource_requests=gang_req.requests)]

            for bundle_selector in options:
                nodes, infeasible = _try_schedule_bundle_selector(
                    ctx,
                    bundle_selector,
                    try_schedule_fn=ResourceDemandScheduler._try_schedule,
                )
                if not infeasible:
                    # We are able to satisfy the constraint and thus update the
                    # context.
                    ctx.update(nodes)
                    break
            else:
                # Unable to satisfy the constraint. We will skip the gang request.
                # Don't update the context.
                infeasible_gang_requests.append(gang_req)

        return infeasible_gang_requests

    @staticmethod
    def _try_schedule(
        ctx: "ResourceDemandScheduler.ScheduleContext",
        requests_to_sched: List[ResourceRequest],
        resource_request_source: ResourceRequestSource,
    ) -> Tuple[List[SchedulingNode], List[ResourceRequest]]:
        """Try to schedule the resource requests on the current context.

        It tries to schedule the requests on the existing nodes first, and
        then try to schedule the requests on new nodes if possible.

        Args:
            ctx: The current scheduling context.
            requests_to_sched: The resource requests to be scheduled.
            resource_request_source: The source of the resource request, i.e.
                pending demands from ray actors/tasks or cluster resource
                constraints.

        Returns:
            - List of scheduled nodes to that have part or all of the requests
                scheduled.
            - List of infeasible requests remained that cannot be scheduled.
        """
        # First sort the requests.
        def _sort_resource_request(req: ResourceRequest) -> Tuple:
            """Sort the resource requests by:
                1. The length of its placement constraints.
                2. The length of its first label selector constraints (0 if empty).
                3. Fallback flexibility: requests without an empty fallback first,
                   then fewer reachable constrained selectors first (strict before
                   multi-selector fallback).
                4. The number of resources it requests.
                5. The values of resources it requests.
                6. lexicographically for each resource (for stable ordering)

            This is a legacy sorting function for the autoscaler's binpacking
            algo - we do this so that we could have a deterministic scheduling
            results with reasonable fragmentation.
            """
            num_constrained_selectors = 0
            has_empty_fallback = not req.label_selectors
            for selector in req.label_selectors:
                if not selector.label_constraints:
                    has_empty_fallback = True
                    break
                num_constrained_selectors += 1
            first_constraint_len = (
                len(req.label_selectors[0].label_constraints)
                if req.label_selectors
                else 0
            )
            return (
                len(req.placement_constraints),
                first_constraint_len,
                not has_empty_fallback,
                -num_constrained_selectors,
                len(req.resources_bundle.values()),
                sum(req.resources_bundle.values()),
                sorted(req.resources_bundle.items()),
            )

        requests_to_sched = sorted(
            requests_to_sched, key=_sort_resource_request, reverse=True
        )

        # Precompute serialization keys to avoid redundant SerializeToString
        # calls inside the per-node try_schedule loop.
        shape_keys = {}
        for r in requests_to_sched:
            # Skip re-serializing the same object, e.g. from [r.request] * r.count.
            if id(r) not in shape_keys:
                shape_keys[id(r)] = r.SerializeToString(deterministic=True)

        # Precompute unique resource shapes from all requests for quick
        # feasibility pre-checks (AND within each shape, OR across shapes).
        resource_shapes = _collect_unique_resource_shapes(requests_to_sched)

        existing_nodes = ctx.get_nodes()
        node_type_available = ctx.get_node_type_available()

        # A list of nodes that are either:
        #   1. existing nodes in the cluster. or
        #   2. new nodes that are launched to satisfy the resource requests.
        target_nodes = []

        for node in existing_nodes:
            if node.ippr_status is not None:
                if node.ippr_status.is_in_progress():
                    # While a resize is ongoing or just completed, use desired values
                    # as the node's capacity so binpacking can consider the change.
                    node.update_total_resources(
                        {
                            "CPU": node.ippr_status.desired_cpu,
                            "memory": node.ippr_status.desired_memory,
                        }
                    )

        # Collect committed replicas before filtering exhausted nodes so full running
        # hosts still prefer remaining siblings via `preferred_node_ids`.
        replica_sizes = ctx.get_multihost_replica_sizes()
        committed_replicas = {
            (n.node_type, n.replica_id)
            for n in existing_nodes
            if n.replica_id is not None
            and n.node_type in replica_sizes
            and (
                n.get_sched_requests(resource_request_source)
                or n.is_running_with_used_resources()
            )
        }

        # Skip terminating nodes, draining replicas, and running nodes that cannot fit
        # any request to avoid wasted deep copies in `_sched_best_node`.
        exhausted_nodes = []
        schedulable_nodes = []
        for node in existing_nodes:
            if (
                node.status == SchedulingNodeStatus.TO_TERMINATE
                or node.is_draining_replica
                or (
                    node.im_instance_status == Instance.RAY_RUNNING
                    and not _can_fit_any_request(
                        node.get_available_resources(resource_request_source),
                        resource_shapes,
                    )
                )
            ):
                exhausted_nodes.append(node)
            else:
                schedulable_nodes.append(node)
        existing_nodes = schedulable_nodes

        def _can_host_more(node: SchedulingNode) -> bool:
            avail = node.get_available_resources(resource_request_source)
            return _can_fit_any_request(avail, resource_shapes) and any(
                node._schedulable_selector(r, avail) is not None
                for r in {shape_keys[id(r)]: r for r in requests_to_sched}.values()
            )

        # Try scheduling resource requests with existing nodes first.
        attempts: Dict[int, _NodeAttempt] = {}
        while len(requests_to_sched) > 0 and len(existing_nodes) > 0:
            # Prefer running siblings of committed replicas; fall back to pending
            # siblings only when no running node of the same type remains schedulable.
            preferred_node_ids = None
            if committed_replicas:
                running_node_types = {
                    n.node_type for n in existing_nodes if n.is_running
                }
                preferred_node_ids = {
                    id(n)
                    for n in existing_nodes
                    if (n.node_type, n.replica_id) in committed_replicas
                    and (n.is_running or n.node_type not in running_node_types)
                }
            (
                best_node,
                requests_to_sched,
                existing_nodes,
            ) = ResourceDemandScheduler._sched_best_node(
                requests_to_sched,
                existing_nodes,
                resource_request_source,
                ctx.get_cloud_resource_availabilities(),
                ctx.get_recoverable_resource_availabilities(),
                shape_keys,
                attempts,
                preferred_node_ids=preferred_node_ids,
            )
            if best_node is None:
                # No existing nodes can schedule any more requests.
                break
            if (
                best_node.replica_id is not None
                and best_node.node_type in replica_sizes
            ):
                committed_replicas.add((best_node.node_type, best_node.replica_id))

            # Keep a node that may still host deferred fallback or unconstrained work
            # ahead of identical untouched pending nodes for NodeStateCache.
            if _can_host_more(best_node):
                existing_nodes.insert(0, best_node)
            else:
                target_nodes.append(best_node)

        # If there's any existing nodes left, we will add to the target nodes
        target_nodes.extend(existing_nodes)
        target_nodes.extend(exhausted_nodes)

        # Try scheduling remaining requests with IPPR after filling up existing
        # nodes with their current capacity.
        existing_nodes = target_nodes
        target_nodes = []
        unresized_ippr = []

        for node in existing_nodes:
            if (
                node.status != SchedulingNodeStatus.TO_TERMINATE
                and not node.is_draining_replica
                and node.ippr_status is not None
                and node.ippr_status.can_resize_up()
            ):
                unresized_ippr.append(node)
            else:
                target_nodes.append(node)

        original_ippr_candidates = {
            node.ippr_status.cloud_instance_id: copy.deepcopy(node)
            for node in unresized_ippr
        }
        for node in unresized_ippr:
            # Expose per-node maximums so binpacking can evaluate placing more work
            # by upsizing in-place rather than launching new nodes.
            node.update_total_resources(
                {
                    "CPU": node.ippr_status.max_cpu(),
                    "memory": node.ippr_status.max_memory(),
                }
            )

        resized_ippr: List[SchedulingNode] = []
        attempts = {}
        while len(requests_to_sched) > 0 and (resized_ippr or unresized_ippr):
            num_committed = len(resized_ippr)
            (
                best_node,
                requests_to_sched,
                remaining_ippr,
            ) = ResourceDemandScheduler._sched_best_node(
                requests_to_sched,
                resized_ippr + unresized_ippr,
                resource_request_source,
                ctx.get_cloud_resource_availabilities(),
                ctx.get_recoverable_resource_availabilities(),
                shape_keys,
                attempts,
                num_committed=num_committed,
            )
            if best_node is None:
                # No ippr nodes can schedule any more requests.
                break

            picked_resized = num_committed > 0 and (
                not unresized_ippr
                or remaining_ippr[num_committed - 1] is unresized_ippr[0]
            )
            split = num_committed - 1 if picked_resized else num_committed
            resized_ippr = remaining_ippr[:split]
            unresized_ippr = remaining_ippr[split:]
            if not picked_resized:
                # Commit an IPPR action on the selected node to its max effective caps.
                best_node.ippr_status.queue_resize_request(
                    desired_cpu=best_node.ippr_status.max_cpu(),
                    desired_memory=best_node.ippr_status.max_memory(),
                )
            if _can_host_more(best_node):
                resized_ippr.append(best_node)
            else:
                target_nodes.append(best_node)

        target_nodes.extend(resized_ippr)
        # Keep unselected IPPR candidates at their original resources because no
        # resize request was issued for them in this scheduling pass.
        target_nodes.extend(
            original_ippr_candidates[node.ippr_status.cloud_instance_id]
            for node in unresized_ippr
        )

        if not requests_to_sched:
            return target_nodes, requests_to_sched

        headroom = ctx.get_headroom()

        def _can_launch(nt: NodeType, cur_launched: int) -> bool:
            need = replica_sizes.get(nt, 1)
            return node_type_available.get(nt, 0) >= need and (
                headroom is None or cur_launched + need <= headroom
            )

        candidate_replicas: Dict[NodeType, List[SchedulingNode]] = {
            nt: ctx.make_replica_nodes(nt)
            for nt in node_type_available
            if _can_launch(nt, 0)
        }
        launched_nodes: List[SchedulingNode] = []
        launched_count = 0
        attempts = {}

        while len(requests_to_sched) > 0:
            fresh_nodes = [
                n
                for nt, rep in candidate_replicas.items()
                if _can_launch(nt, launched_count)
                for n in rep
            ]
            num_committed = len(launched_nodes)
            (
                best_node,
                requests_to_sched,
                remaining,
            ) = ResourceDemandScheduler._sched_best_node(
                requests_to_sched,
                launched_nodes + fresh_nodes,
                resource_request_source,
                ctx.get_cloud_resource_availabilities(),
                ctx.get_recoverable_resource_availabilities(),
                shape_keys,
                attempts,
                num_committed=num_committed,
            )
            if best_node is None:
                rem_headroom = None if headroom is None else headroom - launched_count
                if rem_headroom is not None and any(
                    0 < rem_headroom < replica_sizes.get(nt, 1) <= avail
                    for nt, avail in node_type_available.items()
                ):
                    logger.debug(
                        "Remaining global node headroom (%d) is below "
                        "workers_per_replica; cannot launch a whole replica.",
                        rem_headroom,
                    )
                break

            picked_committed = num_committed > 0 and (
                not fresh_nodes or remaining[num_committed - 1] is fresh_nodes[0]
            )
            split = num_committed - 1 if picked_committed else num_committed
            launched_nodes = remaining[:split]
            if not picked_committed:
                nt = best_node.node_type
                used_size = replica_sizes.get(nt, 1)
                rep = candidate_replicas.pop(nt)
                if used_size > 1:
                    # `_sched_best_node` returns a deepcopy for `best_node`, so use
                    # `remaining[split:]` to identify unselected siblings of `rep`.
                    rem_fresh_ids = {id(n) for n in remaining[split:]}
                    for sib in rep:
                        if id(sib) in rem_fresh_ids:
                            if _can_host_more(sib):
                                launched_nodes.append(sib)
                            else:
                                target_nodes.append(sib)
                launched_count += used_size
                node_type_available[nt] -= used_size
                if _can_launch(nt, launched_count):
                    candidate_replicas[nt] = ctx.make_replica_nodes(nt)

            if _can_host_more(best_node):
                launched_nodes.append(best_node)
            else:
                target_nodes.append(best_node)

        target_nodes.extend(launched_nodes)

        return target_nodes, requests_to_sched

    @staticmethod
    def _sched_best_node(
        requests: List[ResourceRequest],
        nodes: List[SchedulingNode],
        resource_request_source: ResourceRequestSource,
        cloud_resource_availabilities: Dict[NodeType, float],
        recoverable_resource_availabilities: Dict[NodeType, float],
        shape_keys: Optional[Dict[int, bytes]] = None,
        attempts: Optional[Dict[int, _NodeAttempt]] = None,
        num_committed: int = 0,
        preferred_node_ids: Optional[Set[int]] = None,
    ) -> Tuple[Optional[SchedulingNode], List[ResourceRequest], List[SchedulingNode]]:
        """Schedule the requests on the best node.
        A simple greedy algorithm is used to schedule the requests:
            1. Try to schedule the requests on each node.
            2. Keep only candidates that scheduled a constrained active label
               selector when any did, then pick the best node by:
                2.1. Committed capacity when idx < num_committed.
                2.2. GPU conservation from score[0].
                2.3. Preferred committed multi-host replica membership from
                preferred_node_ids.
                2.4. Remaining NodeUtilizationScore components in score[1:]:
                matching resource types, min utilization, and average utilization.
                2.5. Recoverable Availability: prioritize node types that have
                never failed or have recovered from failures.
                2.6. Priority: prioritize node types with higher user-defined
                priority.
                2.7. Cloud resource availabilities: prioritize node types with
                the most available cloud resources, in order to minimize allocation
                failures.
            3. Return the node with the highest score.

        The highest score node is updated with the scheduled requests, and the node is
        removed from the node list.

        Args:
            requests: The resource requests to be scheduled.
            nodes: The node candidates to be scheduled on. The nodes will be updated
                after the scheduling attempt, i.e. the node that is scheduled will be
                removed from the list.
            resource_request_source: The source of the resource request, i.e.
                pending demands from ray actors/tasks or cluster resource constraints.
            cloud_resource_availabilities: The cloud resource availability score. A low
                score indicates that allocation for this node type has recently failed.
            recoverable_resource_availabilities: The recoverable cloud resource
                availability score. Similar to cloud_resource_availabilities, but it
                recovers from 0.0 to 1.0 linearly over
                RAY_AUTOSCALER_AVAILABILITY_RECOVERY_S seconds.
            shape_keys: Precomputed serialization keys for each request. Avoids
                redundant SerializeToString calls inside try_schedule. If None,
                keys are computed on the fly (fallback for tests and external callers).
            attempts: Scheduling attempts by node id, shared across calls within a
                phase where `active_selectors[k]` never decreases (candidates only
                lose capacity and no candidate offering a lower selector index is
                appended). An attempt is reused while the node's constrained and
                unconstrained active-selector request streams and any fallback
                blockers stay valid. When any label selector reads an anti-affinity
                label or `attempts` is None, every candidate node is simulated.
            num_committed: Prefix length of `nodes` representing already-committed
                capacity (e.g., already-launched nodes or already-resized IPPR pods)
                preferred over uncommitted candidates after constrained-selector
                filtering.
            preferred_node_ids: Optional set of Python object ids for candidate
                nodes belonging to already-committed multi-host replicas that
                should be preferred over other uncommitted existing nodes of the
                same label-selector and GPU-conservation tier.

        Returns:
            best_node: The best node to schedule the requests.
            infeasible: The infeasible requests that cannot be scheduled on the best
                node.
            nodes: Remaining nodes after the best node is removed.
        """

        request_runs = _request_runs(requests, shape_keys)
        runs = _coalesce_runs((k, count) for _, k, count in request_runs)
        runs_by_key: Dict[bytes, List[Tuple[int, int]]] = defaultdict(list)
        for pos, (k, c) in enumerate(runs):
            runs_by_key[k].append((pos, c))
        requests_by_key = {k: r for r, k, _ in request_runs}
        results: List[_ScheduleResult] = []
        preferred: Collection[int] = preferred_node_ids or ()

        pinned_pending_domains = (
            frozenset(
                v
                for r in requests_by_key.values()
                for s in r.label_selectors
                for c in s.label_constraints
                for v in c.label_values
                if v.startswith(_PENDING_DOMAIN_PREFIX)
            )
            if any(
                isinstance(v, str) and v.startswith(_PENDING_DOMAIN_PREFIX)
                for n in nodes
                for v in n.labels.values()
            )
            else frozenset()
        )
        node_cache = NodeStateCache(resource_request_source, pinned_pending_domains)
        candidates = [
            (idx, node)
            for idx, node in enumerate(nodes)
            if not node_cache.was_seen_or_mark(node, is_preferred=id(node) in preferred)
        ]

        dynamic_overlap = _has_dynamic_selector_overlap(requests_by_key.values())
        use_attempt_cache = attempts is not None and not dynamic_overlap
        cache: Dict[int, _NodeAttempt] = attempts if attempts is not None else {}

        for _, node in candidates:
            if id(node) not in cache:
                avail = node.get_available_resources(resource_request_source)
                matched = {
                    k: ms
                    for k, r in requests_by_key.items()
                    if (ms := node._schedulable_selector(r, avail)) is not None
                }
                cache[id(node)] = _NodeAttempt.from_matched(matched)

        active_selectors: Dict[bytes, int] = {}
        for _, n in candidates:
            for k, (idx, _) in cache[id(n)].matched.items():
                if k in requests_by_key and idx < active_selectors.get(k, idx + 1):
                    active_selectors[k] = idx
        if dynamic_overlap:
            for k, r in requests_by_key.items():
                if k not in active_selectors:
                    active_selectors[k] = len(r.label_selectors)

        stream_cache: Dict[
            Tuple[Tuple[bytes, int], ...], Tuple[Tuple[bytes, int], ...]
        ] = {(): ()}

        def stream_for(
            sub_matched: Tuple[Tuple[bytes, int], ...],
        ) -> Tuple[Tuple[bytes, int], ...]:
            cached = stream_cache.get(sub_matched)
            if cached is not None:
                return cached
            hits = [
                (pos, (k, c))
                for k, m_idx in sub_matched
                if active_selectors.get(k) == m_idx
                for pos, c in runs_by_key.get(k, ())
            ]
            hits.sort()
            out = _coalesce_runs(kc for _, kc in hits)
            stream_cache[sub_matched] = out
            return out

        # Prune unconstrained-only candidates early when any candidate can take a
        # constrained request.
        pass_has_constrained = use_attempt_cache and any(
            cache[id(n)].has_constrained(active_selectors) for _, n in candidates
        )

        for idx, node in candidates:
            result = cache[id(node)]
            if use_attempt_cache:
                if pass_has_constrained and not result.has_constrained(
                    active_selectors
                ):
                    continue
                if result.matches(stream_for, active_selectors):
                    if result.node is not None and result.score is not None:
                        results.append(
                            _ScheduleResult(
                                idx,
                                result.node,
                                result.scheduled_requests,
                                result.score,
                                bool(result.c_prefix),
                            )
                        )
                    continue

            node_requests = (
                [run for run in request_runs if run[1] in result.matched]
                if use_attempt_cache
                else request_runs
            )
            if not node_requests:
                if use_attempt_cache:
                    cache[id(node)] = _NodeAttempt(
                        result.matched, result.c_matched, result.u_matched
                    )
                continue

            node_copy = copy.deepcopy(node)
            num_sched = len(node_copy.get_sched_requests(resource_request_source))
            _, score, scheduled_constrained = node_copy._try_schedule_runs(
                node_requests,
                resource_request_source,
                active_selectors,
                result.matched,
            )
            new_sched = node_copy.get_sched_requests(resource_request_source)[
                num_sched:
            ]
            if not new_sched:
                continue

            if use_attempt_cache:
                cache[id(node)] = result.with_schedule(
                    active_selectors,
                    node_copy,
                    new_sched,
                    score,
                    stream_for,
                    shape_keys,
                    requests_by_key,
                    resource_request_source,
                )
            results.append(
                _ScheduleResult(idx, node_copy, new_sched, score, scheduled_constrained)
            )

        # No nodes can schedule any of the requests.
        if len(results) == 0:
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    "No nodes can schedule the requests: {}, for nodes: {}".format(
                        ResourceRequestUtil.to_dict_list(requests), nodes
                    )
                )
            return None, requests, nodes

        # Prefer nodes that scheduled at least one constrained label-selector request.
        constrained_results = [r for r in results if r.scheduled_constrained]
        pool = constrained_results or results
        if preferred:
            # Prefer committed siblings within each node type, then compare
            # utilization across node types so preference does not pull CPU work
            # onto lower-utilization accelerator slices.
            best_by_type = {}
            for r in pool:
                k = (
                    r.idx < num_committed,
                    r.score[0],
                    id(nodes[r.idx]) in preferred,
                    r.score[1:],
                )
                cur = best_by_type.get(r.node.node_type)
                if cur is None or k > cur[0]:
                    best_by_type[r.node.node_type] = (k, r)
            pool = sorted((r for _, r in best_by_type.values()), key=lambda r: r.idx)
        # Pick the result with the best score. Like a stable sort, max keeps the
        # first of equally scored results.
        best_result = max(
            pool,
            key=lambda r: (
                r.idx < num_committed,
                r.score,
                id(nodes[r.idx]) in preferred,
                recoverable_resource_availabilities.get(r.node.node_type, 1.0),
                r.node.priority,
                cloud_resource_availabilities.get(r.node.node_type, 1.0),
            ),
        )
        # Remove the best node from the nodes.
        cache.pop(id(nodes.pop(best_result.idx)), None)

        # Keep the requests that the best node did not schedule, in order.
        to_drop = Counter(
            _shape_key(r, shape_keys) for r in best_result.scheduled_requests
        )
        infeasible = []
        for r, k, count in request_runs:
            dropped = min(count, to_drop[k])
            to_drop[k] -= dropped
            infeasible.extend([r] * (count - dropped))
        assert not +to_drop, "cached attempt scheduled requests that are gone"

        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                "Best node: {}, score: {}, remaining requests: {}".format(
                    best_result.node,
                    best_result.score,
                    ResourceRequestUtil.to_dict_list(infeasible),
                )
            )
        return best_result.node, infeasible, nodes

    @staticmethod
    def _terminate_outdated_nodes(
        ctx: "ResourceDemandScheduler.ScheduleContext",
    ) -> None:
        """Terminate the nodes that are outdated, i.e. the node type config has been
        updated or the node's launch config hash is outdated.

        Args:
            ctx: The schedule context.
        """
        nodes = ctx.get_nodes()

        if ctx._disable_launch_config_check:
            # Outdated nodes check through launch config check is disabled.
            return

        for node in nodes:
            if node.status != SchedulingNodeStatus.SCHEDULABLE:
                # We don't need to care about the non-running nodes.
                continue

            if node.node_kind == NodeKind.HEAD:
                # We should not be terminating the head node even if it's outdated.
                logger.warning(
                    f"Head node {node.im_instance_id}(ray={node.ray_node_id}) is "
                    "outdated with node config changes. "
                    "Please check the node's config or restart the cluster or restart "
                    "the head node. Autoscaler is not able to shutdown the outdated "
                    "head node"
                )
                continue
            node_type = node.node_type
            node_type_config = ctx.get_node_type_configs().get(node_type)
            if node_type_config is None or (
                node_type_config.launch_config_hash
                and node_type_config.launch_config_hash != node.launch_config_hash
            ):
                # The node type config has been updated, and the node's launch config
                # hash is outdated.
                node.status = SchedulingNodeStatus.TO_TERMINATE
                node.termination_request = TerminationRequest(
                    id=str(time.time_ns()),
                    instance_id=node.im_instance_id,
                    ray_node_id=node.ray_node_id,
                    instance_type=node.node_type,
                    instance_status=node.im_instance_status,
                    cause=TerminationRequest.Cause.OUTDATED,
                    details=f"node from {node.node_type} has outdated config",
                )

        ctx.update(nodes)

    def _update_pending_nodes_idle_duration(
        self,
        ctx: "ResourceDemandScheduler.ScheduleContext",
    ) -> Dict[Tuple[NodeType, str], float]:
        """Set the idle duration of the pending nodes not needed by any resource
        demands or cluster resource constraints, so that they are subject to idle
        termination like the running nodes.

        The durations are tracked by the number of unneeded pending nodes per node
        type rather than by instance, so they don't depend on which of the
        interchangeable pending nodes the requests happen to be scheduled on. With
        N unneeded pending nodes of a type, the k-th (k < N) longest duration is
        how long at least k + 1 of them have been continuously not needed.

        Args:
            ctx: The schedule context, after all resource demands are scheduled.

        Returns:
            Mapping from `(node_type, im_instance_id)` to the assigned timestamp.
        """
        now_s = time.monotonic()
        nodes = ctx.get_nodes()
        replica_sizes = ctx.get_multihost_replica_sizes()
        replica_nodes_by_type = ctx.group_multihost_nodes_by_replica(nodes)
        active_replicas = {
            (nt, rid)
            for nt, by_rep in replica_nodes_by_type.items()
            for rid, r_nodes in by_rep.items()
            if any(
                any(n.sched_requests.values()) or n.is_running_with_used_resources()
                for n in r_nodes
            )
        }

        protected_ids = _protected_pinned_node_ids(
            nodes,
            ctx.get_pinned_gang_specs(),
            lambda n: ResourceDemandScheduler._is_pinned_active_peer(n, ctx),
        )
        if protected_ids:
            for nt, by_rep in replica_nodes_by_type.items():
                for rid, r_nodes in by_rep.items():
                    if any(id(m) in protected_ids for m in r_nodes):
                        active_replicas.add((nt, rid))

        unneeded_nodes_by_type: Dict[NodeType, List[SchedulingNode]] = defaultdict(list)
        for node in nodes:
            if (
                node.status != SchedulingNodeStatus.SCHEDULABLE
                or node.node_kind == NodeKind.HEAD
                or node.is_leaving
                or node.im_instance_status
                not in ResourceDemandScheduler.PENDING_TERMINABLE_STATUSES
                or any(node.sched_requests.values())
                or (node.node_type, node.replica_id) in active_replicas
                or id(node) in protected_ids
            ):
                continue
            unneeded_nodes_by_type[node.node_type].append(node)

        status_rank = ResourceDemandScheduler.PENDING_TERMINABLE_STATUSES.index
        running_rank = len(ResourceDemandScheduler.PENDING_TERMINABLE_STATUSES)
        unneeded_since_s: Dict[NodeType, List[float]] = {}
        node_since_by_key: Dict[Tuple[NodeType, str], float] = {}
        for node_type, unneeded_nodes in unneeded_nodes_by_type.items():
            # Keep the oldest timestamps when the count drops, and start new ones
            # when it grows. A node type without any unneeded pending nodes is
            # dropped, which resets its durations.
            prev_since_s = self._pending_unneeded_since_s.get(node_type, [])
            since_s = prev_since_s[: len(unneeded_nodes)]
            since_s += [now_s] * (len(unneeded_nodes) - len(since_s))
            unneeded_since_s[node_type] = since_s
            size = replica_sizes.get(node_type, 1)
            by_rep = replica_nodes_by_type[node_type]
            # `PENDING_TERMINABLE_STATUSES` is ordered least-to-most progressed, so
            # `max(...)` ranks a replica by its most-progressed sibling (with any
            # running sibling above all pending statuses) to prevent an earlier
            # sibling from aging out ahead of the rest of the replica.
            rep_rank: Dict[Optional[str], int] = {
                rid: max(
                    (
                        running_rank
                        if m.is_running
                        else status_rank(m.im_instance_status)
                        for m in replica_nodes
                        if m.is_running
                        or m.im_instance_status
                        in ResourceDemandScheduler.PENDING_TERMINABLE_STATUSES
                    ),
                    default=0,
                )
                for rid, replica_nodes in by_rep.items()
            }

            # Assign the longest durations to the least progressed nodes, which are
            # the cheapest to terminate (e.g. QUEUED ones have no cloud instance).
            # For multi-worker types, group siblings by replica_id so an entire
            # replica expires together.
            unneeded_nodes.sort(
                key=lambda n: (
                    rep_rank.get(n.replica_id, status_rank(n.im_instance_status)),
                    (n.replica_id or "") if size > 1 else "",
                    status_rank(n.im_instance_status),
                )
            )
            for node, node_since_s in zip(unneeded_nodes, since_s):
                if node.im_instance_id:
                    node_since_by_key[(node_type, node.im_instance_id)] = node_since_s
                node.idle_duration_ms = int((now_s - node_since_s) * 1000)

        self._pending_unneeded_since_s = unneeded_since_s
        ctx.update(nodes)
        return node_since_by_key

    def _release_terminated_pending_nodes_idle_duration(
        self,
        ctx: "ResourceDemandScheduler.ScheduleContext",
        node_since_by_key: Dict[Tuple[NodeType, str], float],
    ) -> None:
        """Drop the idle durations taken by the pending nodes being idle terminated.

        Otherwise, once the terminated nodes are gone, their (expired) durations
        would be inherited by the remaining unneeded pending nodes of the same
        type, which may have been unneeded for much shorter.

        Only the idle terminations are released: nodes terminated for other causes
        (e.g. outdated, max_worker_nodes) are terminated before the unneeded pending
        nodes are counted, so they never take a duration in this round.

        Args:
            ctx: The schedule context, after idle termination is enforced.
            node_since_by_key: Per-instance timestamp mapping returned by
                `_update_pending_nodes_idle_duration` for this tick.
        """
        for req in ctx.get_terminate_requests():
            if (
                req.cause != TerminationRequest.Cause.IDLE
                or req.instance_status
                not in ResourceDemandScheduler.PENDING_TERMINABLE_STATUSES
            ):
                continue
            since_s = self._pending_unneeded_since_s.get(req.instance_type, [])
            node_since = node_since_by_key.pop(
                (req.instance_type, req.instance_id), None
            )
            if node_since is not None and node_since in since_s:
                since_s.remove(node_since)

    @staticmethod
    def _idle_timeout_for_node(
        node: SchedulingNode,
        ctx: "ResourceDemandScheduler.ScheduleContext",
    ) -> Optional[float]:
        """Return `node`'s idle timeout in seconds if expired, otherwise None."""
        if (
            node.status != SchedulingNodeStatus.SCHEDULABLE
            or node.node_kind == NodeKind.HEAD
            or any(node.sched_requests.values())
        ):
            return None
        if (
            node.im_instance_status
            in ResourceDemandScheduler.PENDING_TERMINABLE_STATUSES
        ):
            timeout_s = ctx.get_pending_idle_timeout_s()
        else:
            timeout_s = ctx.effective_idle_timeout_s(
                ctx.get_node_type_configs().get(node.node_type)
            )
        return (
            timeout_s
            if timeout_s is not None and node.idle_duration_ms > timeout_s * 1000
            else None
        )

    @staticmethod
    def _is_pinned_active_peer(
        node: SchedulingNode,
        ctx: "ResourceDemandScheduler.ScheduleContext",
    ) -> bool:
        """Whether `node` is an active peer protecting idle nodes in a pinned domain.

        A peer protects a pinned domain iff it carries scheduled requests or is
        an active non-expired `RAY_RUNNING` node. Unscheduled non-running nodes
        (including unscheduled `min_workers` `TO_LAUNCH` nodes) cannot hold
        placed bundles of a rescheduling gang.
        """
        if any(node.sched_requests.values()):
            return True
        if not node.is_running:
            return False
        if node.is_running_with_used_resources():
            return True
        return ResourceDemandScheduler._idle_timeout_for_node(node, ctx) is None

    @staticmethod
    def _enforce_idle_termination(
        ctx: "ResourceDemandScheduler.ScheduleContext",
    ) -> None:
        """Enforce the idle termination for the nodes that are not needed by the cluster
        resource constraints and idle for too long.

        Multi-worker replica node types terminate only as whole idle replicas.

        Args:
            ctx: The schedule context.
        """
        node_type_configs = ctx.get_node_type_configs()
        replica_sizes = ctx.get_multihost_replica_sizes()
        missing_for_min_by_rep = ctx.get_missing_replica_slots_for_min_by_rep()
        nodes = ctx.get_nodes()
        # Exclude leaving nodes so they do not satisfy min_worker_nodes.
        count_by_node_type: Counter = Counter(
            n.node_type
            for n in iter_unique_replica_slots(
                (
                    n
                    for n in nodes
                    if n.status != SchedulingNodeStatus.TO_TERMINATE
                    and not n.is_leaving
                ),
                replica_sizes,
            )
        )
        # Exclude QUEUED rows and vanished-slot placeholders so neither can
        # satisfy `min_worker_nodes` and trigger idle eviction of live replicas.
        non_queued_count_by_type: Counter = Counter(
            n.node_type
            for n in iter_unique_replica_slots(
                (
                    n
                    for n in nodes
                    if n.status == SchedulingNodeStatus.SCHEDULABLE
                    and not n.is_locally_cancelable
                    and not n.is_leaving
                    and not n.is_vanished_slot
                ),
                replica_sizes,
            )
        )
        for nt, rep_gaps in missing_for_min_by_rep.items():
            gap = sum(rep_gaps.values())
            count_by_node_type[nt] += gap
            non_queued_count_by_type[nt] += gap
        idle_timeouts: Dict[int, float] = {}
        for node in nodes:
            timeout = ResourceDemandScheduler._idle_timeout_for_node(node, ctx)
            if timeout is not None:
                idle_timeouts[id(node)] = timeout

        replica_nodes_by_type = ctx.group_multihost_nodes_by_replica(nodes)
        provider_rids_by_type = ctx.get_provider_rids_by_type()
        expired_ids = set(idle_timeouts)
        protected_ids = _protected_pinned_node_ids(
            nodes,
            ctx.get_pinned_gang_specs(),
            lambda n: ResourceDemandScheduler._is_pinned_active_peer(n, ctx),
        )

        units: List[List[SchedulingNode]] = []
        unlabeled_groups: Dict[
            Tuple[NodeType, object], List[SchedulingNode]
        ] = defaultdict(list)
        for n in nodes:
            if n.status == SchedulingNodeStatus.TO_TERMINATE:
                continue
            if n.node_type in replica_sizes and n.replica_id is not None:
                continue
            if n.node_type in replica_sizes:
                unlabeled_groups[(n.node_type, n.cloud_instance_id or id(n))].append(n)
            elif id(n) in expired_ids and id(n) not in protected_ids:
                units.append([n])
        for grp in unlabeled_groups.values():
            non_stopping = [
                m for m in grp if m.im_instance_status != Instance.RAY_STOP_REQUESTED
            ]
            if (
                non_stopping
                and all(id(m) in expired_ids for m in non_stopping)
                and not any(id(m) in protected_ids for m in non_stopping)
            ):
                units.append(non_stopping)
        for node_type in replica_sizes:
            units.extend(
                build_idle_units(
                    replica_nodes_by_type.get(node_type, {}),
                    expired_ids,
                    protected_node_ids=protected_ids,
                )
            )

        def _idle_unit_sort_key(
            u: List[SchedulingNode],
        ) -> Tuple[bool, bool, int, float, int]:
            size = replica_sizes.get(u[0].node_type, 1)
            return (
                any(n.ray_node_id for n in u),
                count_replica_slots(u, replica_sizes) % size == 0,
                -min(n.idle_duration_ms for n in u),
                max(
                    ResourceDemandScheduler._sort_nodes_for_termination(n)[2] for n in u
                ),
                min(pending_termination_rank(n) for n in u),
            )

        units.sort(key=_idle_unit_sort_key)
        for unit in units:
            nt = unit[0].node_type
            cfg = node_type_configs.get(nt)
            min_count = cfg.min_worker_nodes if cfg is not None else 0
            # Leaving nodes are excluded from both min counters, so draining units
            # get weight 0 and finish draining immediately.
            active_unit = [n for n in unit if not n.is_leaving]
            non_queued = count_replica_slots(
                (n for n in active_unit if not n.is_locally_cancelable),
                replica_sizes,
            )
            # Evicting a degraded provider replica also drops its missing-slot credit.
            unit_missing = 0
            if active_unit and nt in missing_for_min_by_rep:
                prov_rid = provider_rids_by_type.get(nt, {}).get(
                    active_unit[0].replica_id
                )
                if prov_rid:
                    unit_missing = missing_for_min_by_rep[nt].get(prov_rid, 0)
            unit_weight = count_replica_slots(active_unit, replica_sizes) + unit_missing
            non_queued_weight = non_queued + unit_missing
            if unit_weight > 0 and (
                count_by_node_type.get(nt, 0) - unit_weight < min_count
                or (
                    non_queued_weight > 0
                    and non_queued_count_by_type[nt] - non_queued_weight < min_count
                )
            ):
                for node in unit:
                    logger.info(
                        "Node {} (idle for {} secs) belongs to node_type {} and is "
                        "required by min_worker_nodes, skipping idle termination.".format(
                            node.ray_node_id, node.idle_duration_ms / 1000, nt
                        )
                    )
                continue

            count_by_node_type[nt] -= unit_weight
            non_queued_count_by_type[nt] -= non_queued_weight
            for node in unit:
                node.status = SchedulingNodeStatus.TO_TERMINATE
                timeout_s = idle_timeouts.get(id(node))
                details = (
                    f"{'idle' if node.ray_node_id else 'pending and not needed'} "
                    f"for {node.idle_duration_ms / 1000} secs > "
                    f"timeout={timeout_s} secs"
                    if timeout_s is not None
                    else "draining sibling of idle multi-worker replica"
                )
                node.termination_request = TerminationRequest(
                    id=str(uuid.uuid4()),
                    instance_id=node.im_instance_id,
                    ray_node_id=node.ray_node_id,
                    cause=TerminationRequest.Cause.IDLE,
                    instance_type=node.node_type,
                    instance_status=node.im_instance_status,
                    idle_duration_ms=node.idle_duration_ms,
                    details=details,
                )

        ctx.update(nodes)
