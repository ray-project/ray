import os
import sys
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union
from unittest.mock import patch

import pytest

from ray.autoscaler.v2.event_logger import AutoscalerEventLogger
from ray.autoscaler.v2.instance_manager.config import WorkerReplicaConfig
from ray.autoscaler.v2.instance_manager.node_provider import CloudInstance
from ray.autoscaler.v2.instance_manager.replica_view import (
    TERMINAL_INSTANCE_STATUSES,
    MultiHostReplicaView,
)
from ray.autoscaler.v2.scheduler import (
    _PENDING_DOMAIN_PREFIX,
    NodeStateCache,
    NodeTypeConfig,
    ResourceDemandScheduler,
    ResourceRequestSource,
    SchedulingNode,
    SchedulingNodeStatus,
    SchedulingReply,
    SchedulingRequest,
    logger,
)
from ray.autoscaler.v2.schema import (
    AutoscalerInstance,
    IPPRGroupSpec,
    IPPRSpecs,
    IPPRStatus,
    NodeType,
)
from ray.autoscaler.v2.tests.util import MockEventLogger, make_autoscaler_instance
from ray.autoscaler.v2.utils import ResourceRequestUtil
from ray.core.generated.autoscaler_pb2 import (
    AntiAffinityConstraint,
    ClusterResourceConstraint,
    GangResourceRequest,
    NodeState,
    NodeStatus,
    PlacementConstraint,
    ResourceRequestByCount,
)
from ray.core.generated.common_pb2 import LabelSelectorOperator
from ray.core.generated.instance_manager_pb2 import (
    Instance,
    NodeKind,
    TerminationRequest,
)

event_logger = AutoscalerEventLogger(MockEventLogger(logger))
Cause = TerminationRequest.Cause

OP_IN = LabelSelectorOperator.LABEL_OPERATOR_IN

SLICE_LABEL = "ray.io/tpu-slice-name"
WORKER_ID_LABEL = "ray.io/tpu-worker-id"
ACCEL_TYPE_LABEL = "ray.io/accelerator-type"
ZONE_LABEL = "topology.kubernetes.io/zone"

V6E_16_HEAD = "TPU-v6e-16-head"
TPU_4CPU: Dict[str, float] = {"CPU": 4, "TPU": 4}
TPU_8CPU: Dict[str, float] = {"CPU": 8, "TPU": 4}
GPU_4X: Dict[str, float] = {"CPU": 8, "GPU": 4}
TPU_V6E_16_LABELS = {
    ACCEL_TYPE_LABEL: "TPU-V6E",
    "ray.io/tpu-topology": "4x4",
    "ray.io/tpu-pod-type": "v6e-16",
}


# =============================================================================
# Test Fixture & Scheduler Builders
# =============================================================================


def _build_replica_view(
    node_types: Dict[NodeType, NodeTypeConfig],
    instances: Sequence[AutoscalerInstance],
) -> Optional[MultiHostReplicaView]:
    """Mirror `Reconciler._scale_cluster` for direct `ResourceDemandScheduler` tests."""
    replica_sizes = {
        nt: cfg.workers_per_replica
        for nt, cfg in node_types.items()
        if cfg.workers_per_replica > 1
    }
    if not replica_sizes or not instances:
        return None
    im_instances = [inst.im_instance for inst in instances if inst.im_instance]
    cloud_instances = {
        cid: CloudInstance(
            cloud_instance_id=cid,
            node_type=im.instance_type,
            node_kind=im.node_kind,
            is_running=True,
            replica_id=inst.cloud_instance_replica_id or None,
        )
        for inst in instances
        if (im := inst.im_instance) is not None
        and (cid := inst.cloud_instance_id or im.cloud_instance_id)
        and im.node_kind != NodeKind.HEAD
        and im.instance_type in replica_sizes
        and im.status not in TERMINAL_INSTANCE_STATUSES
    }
    return MultiHostReplicaView.build(im_instances, cloud_instances, replica_sizes)


def node_cfg(
    name: str,
    resources: Mapping[str, float],
    *,
    workers_per_replica: Optional[int] = None,
    min_workers: int = 0,
    max_workers: int = 8,
    domain_key: Optional[str] = None,
    worker_index_key: Optional[str] = None,
    head_resources: Sequence[str] = (),
    labels: Optional[Mapping[str, str]] = None,
) -> Dict[NodeType, NodeTypeConfig]:
    has_rc = any(
        x is not None for x in (workers_per_replica, domain_key, worker_index_key)
    ) or bool(head_resources)
    rc = (
        WorkerReplicaConfig(
            workers_per_replica or 1,
            domain_key,
            worker_index_key,
            tuple(head_resources),
        )
        if has_rc
        else None
    )
    return {
        name: NodeTypeConfig(
            name=name,
            resources=dict(resources),
            labels=dict(labels or {}),
            min_worker_nodes=min_workers,
            max_worker_nodes=max_workers,
            replica_config=rc,
        )
    }


def tpu_cfg(
    name: str = "tpu",
    *,
    workers_per_replica: int = 4,
    resources: Mapping[str, float] = TPU_8CPU,
    head_resource: Optional[str] = None,
    **kwargs,
) -> Dict[NodeType, NodeTypeConfig]:
    full_res = {**resources, **({head_resource: 1} if head_resource else {})}
    return node_cfg(
        name,
        full_res,
        workers_per_replica=workers_per_replica,
        domain_key=SLICE_LABEL,
        worker_index_key=WORKER_ID_LABEL,
        head_resources=(head_resource,) if head_resource else (),
        **kwargs,
    )


def domainless_cfg(
    workers_per_replica: int = 2,
    **kwargs,
) -> Dict[NodeType, NodeTypeConfig]:
    return node_cfg("lws", GPU_4X, workers_per_replica=workers_per_replica, **kwargs)


def worker(
    node_type: str,
    instance_id: str,
    resources: Mapping[str, float] = TPU_8CPU,
    *,
    slice_name: Optional[str] = None,
    worker_id: Optional[int] = None,
    labels: Optional[Mapping[str, str]] = None,
    used: Optional[Mapping[str, float]] = None,
    idle_ms: int = 0,
    status: int = Instance.RAY_RUNNING,
    ray_status: Optional[int] = None,
    replica_id: Optional[str] = None,
    launch_id: str = "",
    node_kind: int = NodeKind.WORKER,
    history: Sequence[Tuple[int, int]] = (),
    cloud_instance_id: Optional[str] = None,
) -> AutoscalerInstance:
    used_res, node_id = used or {}, instance_id.encode()
    im = Instance(
        instance_type=node_type,
        status=status,
        instance_id=instance_id,
        node_id=node_id,
        launch_request_id=launch_id,
        node_kind=node_kind,
    )
    for hist_status, ts_ns in history:
        im.status_history.add(instance_status=hist_status, timestamp_ns=ts_ns)
    resolved_labels = dict(labels or {})
    if slice_name is not None:
        resolved_labels[SLICE_LABEL] = slice_name
    if worker_id is not None:
        resolved_labels[WORKER_ID_LABEL] = str(worker_id)
    ray_node = NodeState(
        node_id=node_id,
        ray_node_type_name=node_type,
        total_resources=dict(resources),
        available_resources={k: v - used_res.get(k, 0) for k, v in resources.items()},
        labels=resolved_labels,
        status=(
            ray_status
            if ray_status is not None
            else (NodeStatus.IDLE if idle_ms and not used_res else NodeStatus.RUNNING)
        ),
        idle_duration_ms=idle_ms,
    )
    inst = make_autoscaler_instance(
        im_instance=im,
        ray_node=ray_node,
        cloud_instance_id=cloud_instance_id or f"cloud-{instance_id}",
    )
    inst.cloud_instance_replica_id = replica_id
    return inst


def slice_workers(
    node_type: str,
    prefix: str,
    slice_name: Optional[str] = None,
    *,
    count: Optional[int] = None,
    worker_ids: Sequence[int] = (0, 1, 2, 3),
    resources: Mapping[str, float] = TPU_8CPU,
    extra_labels: Optional[Mapping[str, str]] = None,
    **kwargs,
) -> List[AutoscalerInstance]:
    indices = range(count) if count is not None else worker_ids
    return [
        worker(
            node_type,
            f"{prefix}-{wid}",
            resources,
            slice_name=slice_name,
            worker_id=wid if slice_name is not None else None,
            labels=extra_labels,
            **kwargs,
        )
        for wid in indices
    ]


def im_worker(
    node_type: str,
    instance_id: str,
    status: int = Instance.ALLOCATED,
    *,
    replica_id: Optional[str] = None,
    launch_id: str = "",
    torn_down: bool = False,
) -> AutoscalerInstance:
    """Build an `AutoscalerInstance` without a `ray_node` (pending, stopping, or terminal)."""
    resolved_status = Instance.TERMINATED if torn_down else status
    if (
        replica_id
        or torn_down
        or resolved_status not in (Instance.QUEUED, Instance.REQUESTED)
    ):
        resolved_cid = f"cloud-{instance_id}"
    else:
        resolved_cid = None
    im = Instance(
        instance_id=instance_id,
        instance_type=node_type,
        status=resolved_status,
        cloud_instance_id=resolved_cid or "",
        launch_request_id=launch_id,
        node_kind=NodeKind.WORKER,
    )
    if torn_down:
        for hist_status, ts_ns in (
            (Instance.RAY_RUNNING, 1_000_000),
            (Instance.RAY_STOPPED, 1_001_000),
            (Instance.TERMINATING, 1_002_000),
            (Instance.TERMINATED, 1_003_000),
        ):
            im.status_history.add(instance_status=hist_status, timestamp_ns=ts_ns)
    inst = make_autoscaler_instance(im_instance=im, cloud_instance_id=resolved_cid)
    inst.cloud_instance_replica_id = replica_id
    return inst


def im_workers(
    node_type: str,
    prefix: str,
    count: int,
    status: int = Instance.ALLOCATED,
    **kwargs,
) -> List[AutoscalerInstance]:
    return [
        im_worker(node_type, f"{prefix}-{i}", status, **kwargs) for i in range(count)
    ]


def req(
    resources: Mapping[str, float], count: int = 1, *, label_selectors=None
) -> ResourceRequestByCount:
    return ResourceRequestByCount(
        request=ResourceRequestUtil.make(
            dict(resources), label_selectors=label_selectors
        ),
        count=count,
    )


def worker_gang(
    resources: Mapping[str, float],
    worker_ids: Sequence[int] = (0, 1, 2, 3),
    *,
    slice_name: Optional[str] = None,
) -> GangResourceRequest:
    base = [(SLICE_LABEL, OP_IN, [slice_name])] if slice_name else []
    return GangResourceRequest(
        requests=[
            ResourceRequestUtil.make(
                dict(resources),
                label_selectors=[[*base, (WORKER_ID_LABEL, OP_IN, [str(w)])]],
            )
            for w in worker_ids
        ]
    )


def schedule(
    node_types: Dict[NodeType, NodeTypeConfig],
    instances: Sequence[AutoscalerInstance] = (),
    *,
    scheduler: Optional[ResourceDemandScheduler] = None,
    requests: Optional[List[ResourceRequestByCount]] = None,
    gangs: Optional[List[GangResourceRequest]] = None,
    max_nodes: Optional[int] = None,
    idle_timeout_s: Optional[float] = None,
    pending_idle_timeout_s: Optional[float] = None,
    ippr_specs: Optional[IPPRSpecs] = None,
    ippr_statuses: Optional[Dict[str, IPPRStatus]] = None,
) -> SchedulingReply:
    current = list(instances)
    return (scheduler or ResourceDemandScheduler(event_logger)).schedule(
        SchedulingRequest(
            disable_launch_config_check=True,
            node_type_configs=node_types,
            current_instances=current,
            replica_view=_build_replica_view(node_types, current),
            resource_requests=requests or [],
            gang_resource_requests=gangs or [],
            max_num_nodes=max_nodes,
            idle_timeout_s=idle_timeout_s,
            pending_idle_timeout_s=pending_idle_timeout_s,
            ippr_specs=ippr_specs,
            ippr_statuses=ippr_statuses or {},
        )
    )


def assert_schedule(
    node_types: Dict[NodeType, NodeTypeConfig],
    instances: Sequence[AutoscalerInstance] = (),
    *,
    launch: Optional[Mapping[NodeType, int]] = (),
    terminate: Optional[Union[int, Sequence[str]]] = (),
    cause: Optional[int] = None,
    infeasible_requests: Optional[int] = None,
    infeasible_gangs: Optional[int] = None,
    **schedule_kwargs,
) -> SchedulingReply:
    reply = schedule(node_types, instances, **schedule_kwargs)
    if launch is not None:
        assert {r.instance_type: r.count for r in reply.to_launch} == dict(launch)
    if terminate is not None:
        if isinstance(terminate, int):
            assert len(reply.to_terminate) == terminate
        else:
            assert sorted(r.instance_id for r in reply.to_terminate) == sorted(
                terminate
            )
    if cause is not None:
        assert reply.to_terminate and all(r.cause == cause for r in reply.to_terminate)
    # Both counts include demand that only max_workers holds back.
    if infeasible_gangs is not None:
        unmet = (
            reply.infeasible_gang_resource_requests
            + reply.capped_gang_resource_requests
        )
        assert len(unmet) == infeasible_gangs
    if infeasible_requests is not None:
        unmet = reply.infeasible_resource_requests + reply.capped_resource_requests
        assert len(unmet) == infeasible_requests
    return reply


def assert_pending_idle(
    node_types: Dict[NodeType, NodeTypeConfig],
    instances: Sequence[AutoscalerInstance],
    *,
    terminate: Union[int, Sequence[str]] = (),
    cause: Optional[int] = None,
    idle_timeout_s: Optional[float] = None,
    pending_idle_timeout_s: float = 10.0,
    defer_running_idle: bool = False,
    **schedule_kwargs,
) -> SchedulingReply:
    sched = ResourceDemandScheduler(event_logger)
    with patch("time.monotonic", return_value=100.0):
        assert_schedule(
            node_types,
            instances,
            scheduler=sched,
            idle_timeout_s=None if defer_running_idle else idle_timeout_s,
            pending_idle_timeout_s=pending_idle_timeout_s,
            **schedule_kwargs,
        )
    with patch("time.monotonic", return_value=100.0 + pending_idle_timeout_s + 10.0):
        return assert_schedule(
            node_types,
            instances,
            scheduler=sched,
            idle_timeout_s=idle_timeout_s,
            pending_idle_timeout_s=pending_idle_timeout_s,
            terminate=terminate,
            cause=cause,
            **schedule_kwargs,
        )


# =============================================================================
# Section 1: Launch, Demand, Slots & Head-Resource Normalization
# =============================================================================


def test_multihost_mixed_tpu_and_cpu_demand_respects_global_cap():
    """Mixed multi-host TPU and single-host CPU demand launches whole TPU replicas
    while staying within global `max_num_nodes`."""
    configs = {
        **tpu_cfg("tpu_4x4", max_workers=16, resources=TPU_4CPU),
        **node_cfg("cpu", {"CPU": 8}, max_workers=8),
    }
    assert_schedule(
        configs,
        requests=[req({"TPU": 4}, 5), req({"CPU": 8}, 2)],
        max_nodes=6,
        launch={"tpu_4x4": 4, "cpu": 2},
        infeasible_requests=1,
    )


@pytest.mark.parametrize(
    "mode", ["single_booting_idle", "requested_sibling_fills_head"]
)
def test_incomplete_provider_slice_fills_missing_slot_and_head(mode):
    """Booting or REQUESTED siblings inherit the slice label and missing slot or head
    when sharing a provider replica or launch ID."""
    if mode == "requested_sibling_fills_head":
        configs = tpu_cfg("tpu", max_workers=12, head_resource=V6E_16_HEAD)
        instances = slice_workers(
            "tpu",
            "b",
            "slice-b",
            worker_ids=(1, 2, 3),
            used={"TPU": 4},
            replica_id="b-rep",
            launch_id="L",
        ) + [im_worker("tpu", "req-0", Instance.REQUESTED, launch_id="L")]
        assert_schedule(
            configs,
            instances,
            requests=[req({V6E_16_HEAD: 1})],
            infeasible_requests=0,
        )
        return
    configs = tpu_cfg("tpu_4x4", max_workers=16, resources=TPU_4CPU)
    gang = worker_gang({"TPU": 4}, (3,), slice_name="s-b")
    running = slice_workers(
        "tpu_4x4",
        "sp",
        "s-b",
        worker_ids=(0, 1, 2),
        resources=TPU_4CPU,
        idle_ms=90_000,
        replica_id="s-b",
    )
    booting = im_worker("tpu_4x4", "boot", replica_id="s-b")
    assert_schedule(
        configs,
        running + [booting],
        gangs=[gang],
        idle_timeout_s=60.0,
        infeasible_gangs=0,
    )


def test_partial_pending_replica_gates_slot_zero_and_head_resource():
    """Pending hosts assign distinct non-head slots first and withhold slot 0 and
    head resources until a full replica materializes."""
    configs = tpu_cfg(
        "tpu_4x4",
        max_workers=16,
        resources=TPU_4CPU,
        head_resource=V6E_16_HEAD,
        labels={**TPU_V6E_16_LABELS, SLICE_LABEL: "", WORKER_ID_LABEL: ""},
    )
    instances = im_workers("tpu_4x4", "r0", 3, replica_id="rep-0", launch_id="L0")
    reply = assert_schedule(configs, instances)
    assert reply.cluster_resources.get(V6E_16_HEAD, 0.0) == 0.0
    worker2_req = req({"TPU": 4}, label_selectors=[[(WORKER_ID_LABEL, OP_IN, ["2"])]])
    assert_schedule(
        configs, instances, requests=[worker2_req], launch={}, infeasible_requests=0
    )
    head_req = req(
        {V6E_16_HEAD: 1}, label_selectors=[[(WORKER_ID_LABEL, OP_IN, ["0"])]]
    )
    assert_schedule(
        configs,
        instances,
        requests=[head_req],
        launch={"tpu_4x4": 4},
        infeasible_requests=0,
    )


def test_domain_only_replica_without_worker_index_assigns_head_slot_to_pending():
    """Without worker_index_label_key, a pending sibling with domain_label_key
    and head_resources gets the head resource only when no running host has it."""
    worker_res, leader_res = {"CPU": 4, "NPU": 2}, {"CPU": 4, "NPU": 2, "ldr": 1}
    configs = node_cfg(
        "r4",
        leader_res,
        workers_per_replica=4,
        domain_key="v/rack",
        head_resources=("ldr",),
    )
    running = [
        worker("r4", f"r-{i}", worker_res, labels={"v/rack": "rk0"}, replica_id="rep-0")
        for i in (0, 1)
    ]
    pending = im_workers("r4", "p", 2, replica_id="rep-0")
    assert_schedule(configs, running + pending, requests=[req({"ldr": 1})])
    with_head = [
        worker("r4", "r-0", leader_res, labels={"v/rack": "rk0"}, replica_id="rep-0"),
        running[1],
        *pending,
    ]
    assert_schedule(configs, with_head, requests=[req({"ldr": 1}, 2)], launch={"r4": 4})


def test_static_replica_labels_in_node_config_not_overwritten_on_pending_nodes():
    """Static `domain_label_key` and `worker_index_label_key` values in `cfg.labels`
    are preserved on pending nodes instead of overwritten with synthetic values."""
    configs = domainless_cfg(
        2,
        max_workers=4,
        domain_key=ZONE_LABEL,
        worker_index_key=WORKER_ID_LABEL,
        labels={ZONE_LABEL: "zone-a", WORKER_ID_LABEL: "pinned"},
    )
    demand = req(
        GPU_4X,
        label_selectors=[
            [(ZONE_LABEL, OP_IN, ["zone-a"]), (WORKER_ID_LABEL, OP_IN, ["pinned"])]
        ],
    )
    assert_schedule(
        configs, im_workers("lws", "p", 2), requests=[demand], infeasible_requests=0
    )


def test_runtime_label_simulation_suppression_and_fail_open_boundaries():
    """Full running replicas missing runtime labels suppress simulated labels on
    launches and pending pods; incomplete or mixed replicas keep simulated labels."""
    configs = tpu_cfg("v6e-16", max_workers=16)
    wid_reqs = [
        req({"TPU": 4}, label_selectors=[[(WORKER_ID_LABEL, OP_IN, [str(w)])]])
        for w in range(4)
    ]
    # Suppressed: full unlabeled (unattributed across ticks, provider + pending, missing wid).
    unlabeled = slice_workers("v6e-16", "u")
    sched = ResourceDemandScheduler(event_logger)
    for tick_nodes in (unlabeled, unlabeled + slice_workers("v6e-16", "u2")):
        assert_schedule(
            configs,
            tick_nodes,
            requests=wid_reqs,
            scheduler=sched,
            infeasible_requests=4,
        )
    prov_unlabeled = slice_workers("v6e-16", "pm", replica_id="rep-pm")
    prov_pending = im_workers("v6e-16", "pa", 4, replica_id="rep-pa")
    missing_wid = slice_workers("v6e-16", "wm", extra_labels={SLICE_LABEL: "slice-wm"})
    for nodes in (prov_unlabeled + prov_pending, missing_wid):
        assert_schedule(configs, nodes, requests=wid_reqs, infeasible_requests=4)

    # Suppressed domain key leaves placeholder "" intact on pending nodes.
    placeholder_cfg = tpu_cfg(
        "v6e-16", max_workers=16, labels={SLICE_LABEL: "", WORKER_ID_LABEL: ""}
    )
    busy_unlabeled = slice_workers("v6e-16", "bu", used={"TPU": 4}, replica_id="rep-bu")
    assert_schedule(
        placeholder_cfg,
        busy_unlabeled + prov_pending,
        requests=[req({"TPU": 4}, label_selectors=[[(SLICE_LABEL, OP_IN, [""])]])],
        launch={},
        infeasible_requests=0,
    )

    # Keep simulated labels: incomplete booting replica or mixed labeled + unlabeled.
    incomplete = slice_workers(
        "v6e-16", "inc", count=2, launch_id="L_inc"
    ) + im_workers("v6e-16", "inc-p", 2, launch_id="L_inc")
    mixed = slice_workers(
        "v6e-16", "ml", "slice-ml", used={"TPU": 4}, replica_id="rep-ml"
    ) + slice_workers("v6e-16", "mu", used={"TPU": 4}, replica_id="rep-mu")
    for nodes in (incomplete, mixed):
        assert_schedule(
            configs,
            nodes,
            requests=wid_reqs,
            launch={"v6e-16": 4},
            infeasible_requests=0,
        )


def test_degraded_provider_replica_counts_missing_slots_toward_min_workers():
    """A healthy non-leaving degraded provider replica (3/4 hosts) already satisfies
    `min_worker_nodes=4` via its missing slot and must not launch a full extra replica."""
    configs = tpu_cfg("tpu4", min_workers=4, max_workers=8)
    degraded = slice_workers(
        "tpu4", "s0", "slice-0", worker_ids=(0, 1, 2), replica_id="prov-0"
    )
    assert_schedule(configs, degraded)


def test_unattributed_pending_separates_queued_from_booting():
    """Unattributed QUEUED nodes do not merge with booting nodes into one replica."""
    reply = assert_schedule(
        tpu_cfg("tpu", workers_per_replica=2, max_workers=4, head_resource=V6E_16_HEAD),
        [im_worker("tpu", "a0"), im_worker("tpu", "q0", Instance.QUEUED)],
    )
    assert reply.cluster_resources.get(V6E_16_HEAD, 0.0) == 0.0


def test_pending_domain_cache_collapses_unpinned_and_preserves_pinned():
    """NodeStateCache collapses unpinned synthetic pending domains across identical
    pending nodes while keeping pinned pending domains distinguishable."""
    pinned_dom = f"{_PENDING_DOMAIN_PREFIX}tpu:1"
    nodes = [
        SchedulingNode(
            node_type="tpu",
            total_resources=dict(TPU_8CPU),
            available_resources=dict(TPU_8CPU),
            labels={SLICE_LABEL: f"{_PENDING_DOMAIN_PREFIX}tpu:{i}"},
            status=SchedulingNodeStatus.SCHEDULABLE,
            im_instance_id=f"p-{i}",
            im_instance_status=Instance.ALLOCATED,
        )
        for i in range(3)
    ]
    for i, node in enumerate(nodes):
        node.replica_id = f"{_PENDING_DOMAIN_PREFIX}tpu:{i}"
    cache = NodeStateCache(
        ResourceRequestSource.PENDING_DEMAND, frozenset({pinned_dom})
    )
    assert [cache.was_seen_or_mark(n) for n in nodes] == [False, False, True]
    pinned_req = ResourceRequestUtil.make(
        dict(TPU_8CPU), label_selectors=[[(SLICE_LABEL, OP_IN, [pinned_dom])]]
    )
    best, remaining, _ = ResourceDemandScheduler._sched_best_node(
        [pinned_req], nodes, ResourceRequestSource.PENDING_DEMAND, {}, {}
    )
    assert best is not None and best.im_instance_id == "p-1" and not remaining


# =============================================================================
# Section 2: Draining, Torn-Down & Fallback Grouping
# =============================================================================


def test_domainless_stop_requested_drains_booting_sibling():
    """A RAY_STOP_REQUESTED node in a domainless launch batch marks its booting
    sibling draining so demand cannot schedule on the replica."""
    res = {"CPU": 4, "GPU": 4}
    configs = node_cfg("mw", res, workers_per_replica=2, max_workers=2)
    stopping = worker(
        "mw",
        "r0",
        res,
        status=Instance.RAY_STOP_REQUESTED,
        replica_id="rep-0",
        launch_id="L1",
    )
    booting = im_worker("mw", "b1", launch_id="L1")
    assert_schedule(
        configs,
        [stopping, booting],
        requests=[req({"GPU": 4})],
        infeasible_requests=1,
    )


def test_torn_down_batch_keeps_cloud_backed_siblings_schedulable():
    """Unfulfilled `REQUESTED` rows from a torn-down launch are skipped so cloud-backed
    siblings stay schedulable without filling the replica with dead rows."""
    configs = tpu_cfg("tpu4", max_workers=8)
    instances = (
        slice_workers("tpu4", "s0", "slice-0", worker_ids=(0,), launch_id="L-td")
        + [
            im_worker("tpu4", "dead-0", launch_id="L-td", torn_down=True),
            im_worker("tpu4", "alloc-1", launch_id="L-td"),
        ]
        + im_workers("tpu4", "req", 2, Instance.REQUESTED, launch_id="L-td")
    )
    # Cloud-backed siblings (s0-0 + alloc-1) absorb 2-host demand without launching.
    assert_schedule(
        configs,
        instances,
        requests=[req(TPU_8CPU, 2)],
        launch={},
        infeasible_requests=0,
    )
    # REQUESTED rows from the torn-down launch are skipped, so 4-host demand launches.
    aa = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY
    gang = GangResourceRequest(
        requests=[
            ResourceRequestUtil.make(dict(TPU_8CPU), [(aa, "pg-td", "")])
            for _ in range(4)
        ]
    )
    assert_schedule(
        configs,
        instances,
        gangs=[gang],
        launch={"tpu4": 4},
        infeasible_gangs=0,
    )


def test_leaving_provider_replicas_excluded_from_min_worker_guards():
    """Leaving provider replicas in RAY_STOP_REQUESTED or RAY_STOPPING are
    subtracted from min_worker_nodes during idle eviction, and their missing
    slots do not count toward min_worker_nodes launches."""
    configs = tpu_cfg(
        "tpu",
        min_workers=4,
        max_workers=16,
        labels={SLICE_LABEL: "", WORKER_ID_LABEL: ""},
    )
    draining = []
    for idx, st in enumerate((Instance.RAY_STOP_REQUESTED, Instance.RAY_STOPPING)):
        rep = f"rep-{idx}"
        draining.append(im_worker("tpu", f"{rep}-0", st, replica_id=rep))
        draining += slice_workers(
            "tpu", rep, rep, worker_ids=(1, 2, 3), idle_ms=60_000, replica_id=rep
        )
    healthy_newer = slice_workers(
        "tpu", "rep-2", "rep-2", idle_ms=60_000, replica_id="rep-2"
    )
    healthy_older = slice_workers(
        "tpu", "rep-3", "rep-3", idle_ms=90_000, replica_id="rep-3"
    )
    draining_live = [f"rep-{idx}-{w}" for idx in (0, 1) for w in (1, 2, 3)]
    assert_schedule(
        configs, draining + healthy_newer, idle_timeout_s=10.0, terminate=draining_live
    )
    assert_schedule(
        configs,
        draining + healthy_newer + healthy_older,
        idle_timeout_s=10.0,
        terminate=draining_live + [f"rep-3-{w}" for w in range(4)],
    )
    # Degraded leaving provider replica counts toward max_workers but not min_workers.
    leaving_min = [
        im_worker("tpu", "s-0", Instance.RAY_STOP_REQUESTED, replica_id="prov-0"),
        im_worker("tpu", "a-0", replica_id="prov-0"),
    ]
    assert_schedule(
        tpu_cfg("tpu", min_workers=4, max_workers=8),
        leaving_min,
        launch={"tpu": 4},
    )


def test_ippr_skips_draining_replica_nodes():
    """IPPR must not resize up live siblings of a draining multi-host replica."""
    spec = IPPRGroupSpec(4, 8, 0, 0, 60)
    live = slice_workers(
        "tpu4",
        "s0",
        "slice-0",
        worker_ids=(0, 1, 2),
        resources=TPU_4CPU,
        replica_id="prov-0",
    )
    stopping = worker(
        "tpu4",
        "s0-3",
        TPU_4CPU,
        slice_name="slice-0",
        worker_id=3,
        status=Instance.RAY_STOP_REQUESTED,
        replica_id="prov-0",
    )
    statuses = {
        inst.cloud_instance_id: IPPRStatus(inst.cloud_instance_id, spec, 4, 0, 4, 0)
        for inst in live
        if inst.cloud_instance_id is not None
    }
    reply = assert_schedule(
        tpu_cfg("tpu4", max_workers=8, resources=TPU_4CPU),
        live + [stopping],
        requests=[req({"CPU": 8})],
        ippr_specs=IPPRSpecs(groups={"tpu4": spec}),
        ippr_statuses=statuses,
        launch={"tpu4": 4},
    )
    assert reply.to_ippr == []


def test_draining_replica_reemits_idle_running_and_booting_siblings_without_wedging():
    """After a partial RayStopError revert, a draining replica re-emits its idle
    RAY_RUNNING and co-located ALLOCATED siblings (skipping REQUESTED) even when
    min_workers == max_workers, while keeping a busy RAY_RUNNING sibling."""
    configs = tpu_cfg(
        "tpu", workers_per_replica=4, min_workers=4, max_workers=4, resources=TPU_4CPU
    )
    stopped = im_worker(
        "tpu", "w-0", Instance.RAY_STOPPED, replica_id="rep-0", launch_id="L0"
    )
    idle_reverted = slice_workers(
        "tpu",
        "w",
        "s0",
        worker_ids=(1, 2),
        resources=TPU_4CPU,
        idle_ms=60_000,
        replica_id="rep-0",
        launch_id="L0",
    )
    booting_sib = im_worker(
        "tpu", "w-3", Instance.ALLOCATED, replica_id="rep-0", launch_id="L0"
    )
    req_sib = im_worker("tpu", "w-req", Instance.REQUESTED, launch_id="L0")
    reply = assert_schedule(
        configs,
        [stopped, *idle_reverted, booting_sib],
        idle_timeout_s=10.0,
        pending_idle_timeout_s=10.0,
        terminate=["w-1", "w-2", "w-3"],
        cause=Cause.IDLE,
    )
    assert (
        next(t for t in reply.to_terminate if t.instance_id == "w-3").details
        == "draining sibling of idle multi-worker replica"
    )
    # RAY_STOP_REQUESTED keeps L0 out of torn_down_lids so w-req attaches to rep-0;
    # build_idle_units must still skip w-req when re-emitting idle siblings.
    stop_req = worker(
        "tpu",
        "w-0",
        TPU_4CPU,
        slice_name="s0",
        worker_id=0,
        status=Instance.RAY_STOP_REQUESTED,
        replica_id="rep-0",
        launch_id="L0",
    )
    assert_schedule(
        configs,
        [stop_req, idle_reverted[0], booting_sib, req_sib],
        idle_timeout_s=10.0,
        pending_idle_timeout_s=10.0,
        terminate=["w-1", "w-3"],
        cause=Cause.IDLE,
    )
    busy_sib = worker(
        "tpu",
        "w-2",
        TPU_4CPU,
        slice_name="s0",
        worker_id=2,
        used=TPU_4CPU,
        replica_id="rep-0",
    )
    assert_schedule(
        configs,
        [stopped, idle_reverted[0], busy_sib, booting_sib],
        idle_timeout_s=10.0,
        pending_idle_timeout_s=10.0,
    )


def test_draining_provider_replica_isolated_across_node_types():
    """A draining provider replica on one node type does not mark a healthy replica
    with the same `replica_id` on a different node type as draining."""
    configs = {
        **tpu_cfg("tpu_a", workers_per_replica=2, max_workers=4, resources=TPU_4CPU),
        **node_cfg("gpu_b", GPU_4X, workers_per_replica=2, max_workers=4),
    }
    draining_a = [
        im_worker("tpu_a", "a-0", Instance.RAY_STOPPED, replica_id="shared-rep"),
        worker("tpu_a", "a-1", TPU_4CPU, replica_id="shared-rep"),
    ]
    healthy_b = slice_workers(
        "gpu_b", "b", count=2, resources=GPU_4X, replica_id="shared-rep"
    )
    assert_schedule(
        configs,
        draining_a + healthy_b,
        requests=[req(GPU_4X)],
        launch={},
        infeasible_requests=0,
    )


# =============================================================================
# Section 3: Max-Worker & Global Cap Eviction
# =============================================================================


@pytest.mark.parametrize(
    "victim_kind,survivor_kind,expected",
    [
        pytest.param(
            None, "healthy", ["v-0", "v-1", "v-2"], id="incomplete_before_healthy"
        ),
        pytest.param(
            Instance.RAY_STOP_REQUESTED,
            "allocated",
            ["v-0", "v-1", "v-2", "v-3"],
            id="stop_requested_before_allocated",
        ),
        pytest.param(
            "allocated",
            None,
            ["v-0", "v-1", "v-2", "v-3"],
            id="allocated_before_incomplete",
        ),
    ],
)
def test_cap_shrink_eviction_tier_precedence(victim_kind, survivor_kind, expected):
    """Per-type cap shrinks evict draining, booting ALLOCATED, incomplete running,
    then healthy idle units regardless of input order."""
    configs = tpu_cfg("tpu_4x4", max_workers=4)

    def _build(kind, prefix, rid):
        if kind == "healthy":
            return slice_workers(
                "tpu_4x4", prefix, f"slice-{prefix}", idle_ms=60_000, replica_id=rid
            )
        if kind == "allocated":
            return im_workers("tpu_4x4", prefix, 4, replica_id=rid)
        nodes = slice_workers(
            "tpu_4x4",
            prefix,
            f"slice-{prefix}",
            worker_ids=(0, 1, 2),
            used=TPU_8CPU,
            replica_id=rid,
        )
        if kind == Instance.RAY_STOP_REQUESTED:
            nodes.append(
                worker(
                    "tpu_4x4",
                    f"{prefix}-3",
                    slice_name=f"slice-{prefix}",
                    worker_id=3,
                    used=TPU_8CPU,
                    status=kind,
                    replica_id=rid,
                )
            )
        return nodes

    victim, survivor = _build(victim_kind, "v", "rep-v"), _build(
        survivor_kind, "s", "rep-s"
    )
    for ordered in (victim + survivor, survivor + victim):
        assert_schedule(
            configs,
            ordered,
            terminate=expected,
            cause=Cause.MAX_NUM_NODE_PER_TYPE,
        )


def test_max_workers_shrink_preserves_healthy_utilization_and_busy_replica_protection():
    """Between healthy complete slices, cap shrink evicts idle before busy, lower
    utilization before higher, and never evicts a partially busy replica over an idle one."""
    capped = tpu_cfg("tpu_4x4", max_workers=4, resources=TPU_4CPU)
    idle = slice_workers(
        "tpu_4x4", "h", "s-h", resources=TPU_4CPU, idle_ms=60_000, replica_id="r-h"
    )
    busy = slice_workers(
        "tpu_4x4", "b", "s-b", resources=TPU_4CPU, used=TPU_4CPU, replica_id="r-b"
    )
    half = slice_workers(
        "tpu_4x4",
        "m",
        "s-m",
        resources=TPU_4CPU,
        used={"CPU": 2, "TPU": 2},
        replica_id="r-m",
    )
    for pair, victim in ((busy + idle, "h"), (busy + half, "m")):
        assert_schedule(
            capped,
            pair,
            terminate=[f"{victim}-{i}" for i in range(4)],
            cause=Cause.MAX_NUM_NODE_PER_TYPE,
        )
    # One busy host + one long-idle sibling still outranks a shorter-idle all-idle replica.
    busy_rep = [
        worker("lws", "a-0", GPU_4X, used={"GPU": 4}, replica_id="rep-a"),
        worker("lws", "a-1", GPU_4X, idle_ms=100_000, replica_id="rep-a"),
    ]
    idle_rep = slice_workers(
        "lws", "b", count=2, resources=GPU_4X, idle_ms=5_000, replica_id="rep-b"
    )
    assert_schedule(
        domainless_cfg(2, max_workers=2),
        busy_rep + idle_rep,
        terminate=["b-0", "b-1"],
        cause=Cause.MAX_NUM_NODE_PER_TYPE,
    )


@pytest.mark.parametrize(
    "case",
    [
        "allocated_before_partial_requested",
        "incomplete_requested_before_complete",
        "lower_avg_progress_first",
        "max_rank_breaks_equal_avg_tie",
    ],
)
def test_max_workers_shrink_pending_cancelability_and_completeness_order(case):
    """Max-worker scale-down evicts ALLOCATED before REQUESTED, incomplete pending
    replicas before complete ones, lower max rank first, then lower average rank."""
    if case == "allocated_before_partial_requested":
        configs = tpu_cfg("tpu_4x4", max_workers=4, resources=TPU_4CPU)
        survivor = im_workers(
            "tpu_4x4", "rq", 3, Instance.REQUESTED, launch_id="lid-rq"
        )
        assert_schedule(
            configs,
            survivor + im_workers("tpu_4x4", "v", 4, Instance.ALLOCATED),
            terminate=[f"v-{i}" for i in range(4)],
            cause=Cause.MAX_NUM_NODE_PER_TYPE,
        )
        return
    if case == "incomplete_requested_before_complete":
        r0_sts, r1_sts, expected = (
            (Instance.REQUESTED, Instance.REQUESTED),
            (Instance.REQUESTED,),
            ["r1-0"],
        )
    elif case == "lower_avg_progress_first":
        r0_sts, r1_sts, expected = (
            (Instance.RAY_INSTALLING, Instance.RAY_INSTALLING),
            (Instance.ALLOCATED, Instance.RAY_INSTALLING),
            ["r1-0", "r1-1"],
        )
    else:
        r0_sts, r1_sts, expected = (
            (Instance.ALLOCATED, Instance.REQUESTED),
            (Instance.RAY_INSTALLING, Instance.RAY_INSTALLING),
            ["r1-0", "r1-1"],
        )
    nodes = [
        im_worker(
            "lws",
            f"{tag}-{i}",
            st,
            replica_id=None if st == Instance.REQUESTED else tag,
            launch_id=f"L-{tag}" if Instance.REQUESTED in sts else "",
        )
        for tag, sts in (("r0", r0_sts), ("r1", r1_sts))
        for i, st in enumerate(sts)
    ]
    assert_schedule(
        domainless_cfg(2, max_workers=2),
        nodes,
        terminate=expected,
        cause=Cause.MAX_NUM_NODE_PER_TYPE,
    )


def test_missing_replica_slots_do_not_trigger_spurious_cap_eviction():
    """Missing slots on a degraded slice do not trigger spurious per-type cap eviction."""
    configs = tpu_cfg("tpu", max_workers=4, head_resource=V6E_16_HEAD)
    leaving = worker(
        "tpu",
        "stop-0",
        slice_name="old",
        worker_id=0,
        status=Instance.RAY_STOP_REQUESTED,
        replica_id="R_old",
        launch_id="L_old",
    )
    running_three = slice_workers(
        "tpu",
        "r0",
        "s0",
        worker_ids=(1, 2, 3),
        used={"TPU": 4},
        replica_id="R0",
        launch_id="L0",
    )
    assert_schedule(configs, [leaving, *running_three])


def test_max_workers_terminating_occupancy():
    """Max-worker enforcement accounts for omitted and draining stopping slots."""
    stop_history = [
        (Instance.RAY_RUNNING, 0),
        (Instance.RAY_STOP_REQUESTED, 0),
        (Instance.RAY_STOPPING, 0),
    ]
    stopping_four = [
        worker(
            "tpu",
            f"st-{k}",
            slice_name="s0",
            status=Instance.RAY_STOPPING,
            ray_status=NodeStatus.DRAINING,
            replica_id="rep-0",
            history=stop_history,
        )
        for k in range(4)
    ]
    assert_schedule(
        tpu_cfg("tpu", max_workers=4),
        stopping_four + im_workers("tpu", "sq", 4, Instance.QUEUED),
        terminate=[f"sq-{k}" for k in range(4)],
    )
    global_cfg = {
        **tpu_cfg("tpu_a", min_workers=4, max_workers=8),
        **tpu_cfg("tpu_b", max_workers=8),
    }
    stopping_five = [
        worker(
            "tpu_b",
            f"sb-st-{k}",
            slice_name=f"sb-{k // 4}",
            status=Instance.RAY_STOPPING,
            ray_status=NodeStatus.DRAINING,
            replica_id=f"rep-b-{k // 4}",
            history=stop_history,
        )
        for k in range(5)
    ]
    assert_schedule(global_cfg, stopping_five, max_nodes=8)


def test_global_cap_shrink_reemits_reverted_draining_sibling_when_idle_disabled():
    """Under `max_num_nodes` with `idle_timeout_s=None`, a draining TPU replica whose
    reverted sibling keeps `base_real + missing_slots > max_num_nodes` re-emits that
    sibling without evicting healthy nodes."""
    configs = {
        **node_cfg("head", {"CPU": 2}, max_workers=0),
        **node_cfg("cpu", {"CPU": 4}, max_workers=4),
        **tpu_cfg("tpu", workers_per_replica=4, max_workers=4, resources=TPU_4CPU),
    }
    head = worker("head", "h-0", {"CPU": 2}, node_kind=NodeKind.HEAD)
    busy_cpu = worker("cpu", "c-0", {"CPU": 4}, used={"CPU": 4})
    stopped = [
        im_worker("tpu", f"t-{i}", Instance.RAY_STOPPED, replica_id="rep-0")
        for i in range(3)
    ]
    reverted = worker(
        "tpu", "t-3", TPU_4CPU, slice_name="s0", worker_id=3, replica_id="rep-0"
    )
    assert_schedule(
        configs,
        [head, busy_cpu, *stopped, reverted],
        max_nodes=5,
        idle_timeout_s=None,
        terminate=["t-3"],
        cause=Cause.MAX_NUM_NODES,
    )


def test_canceled_min_replica_launch_releases_global_headroom():
    """A min-worker replica launch canceled by the per-type cap must not hold
    global headroom and block unrelated node-type launches in the same tick."""
    configs = {
        **node_cfg("head", {"CPU": 2}, max_workers=1),
        **tpu_cfg(
            "tpu",
            workers_per_replica=4,
            min_workers=8,
            max_workers=8,
            resources=TPU_4CPU,
        ),
        **node_cfg("cpu", {"CPU": 4, "cpuonly": 1}, max_workers=4),
    }
    head = worker("head", "h-0", {"CPU": 2}, node_kind=NodeKind.HEAD)
    healthy = slice_workers(
        "tpu", "x", "slice-x", resources=TPU_4CPU, used=TPU_4CPU, replica_id="rep-x"
    )
    draining_live = slice_workers(
        "tpu",
        "y",
        "slice-y",
        worker_ids=(1, 2, 3),
        resources=TPU_4CPU,
        used=TPU_4CPU,
        replica_id="rep-y",
    )
    draining_stop = worker(
        "tpu",
        "y-0",
        TPU_4CPU,
        slice_name="slice-y",
        worker_id=0,
        status=Instance.RAY_STOPPING,
        ray_status=NodeStatus.DRAINING,
        replica_id="rep-y",
        history=[(Instance.RAY_RUNNING, 0), (Instance.RAY_STOPPING, 0)],
    )
    assert_schedule(
        configs,
        [head, *healthy, *draining_live, draining_stop],
        requests=[req({"cpuonly": 1})],
        max_nodes=13,
        launch={"cpu": 1},
        infeasible_requests=0,
    )


def test_queued_head_does_not_trigger_spurious_cap_eviction():
    """A QUEUED head node must not inflate cancelable worker count and trigger eviction
    of healthy multi-worker siblings when missing slots push total occupancy over cap."""
    configs = {
        **node_cfg("head", {"CPU": 2}, max_workers=0),
        **tpu_cfg("tpu", workers_per_replica=4, max_workers=4, resources=TPU_4CPU),
    }
    queued_head = im_worker("head", "h-0", Instance.QUEUED)
    queued_head.im_instance.node_kind = NodeKind.HEAD
    degraded = im_workers("tpu", "w", 3, replica_id="rep-0")
    assert_schedule(configs, [queued_head, *degraded], max_nodes=4)


# =============================================================================
# Section 4: Idle & Pending-Idle Scale-Down
# =============================================================================


def test_unattributed_booting_stray_expires_when_only_attributed_replica_is_incomplete():
    """An unattributed `ALLOCATED` stray expires past pending-idle timeout when the only
    incomplete running slice has a provider replica ID."""
    configs = tpu_cfg(
        "tpu",
        max_workers=8,
        resources=TPU_4CPU,
        labels={SLICE_LABEL: "", WORKER_ID_LABEL: ""},
    )
    degraded_busy = slice_workers(
        "tpu",
        "deg",
        "deg",
        worker_ids=(0, 1, 2),
        resources=TPU_4CPU,
        used=TPU_4CPU,
        replica_id="deg",
    )
    assert_pending_idle(
        configs,
        degraded_busy + [im_worker("tpu", "stray")],
        idle_timeout_s=10.0,
        terminate=["stray"],
    )


def test_degraded_provider_replicas_idle_eviction_accounts_for_missing_slots_under_min_workers():
    """Four 1-of-4 idle degraded provider replicas under `min_worker_nodes=4` evict
    three replicas and keep the newest degraded replica to satisfy the minimum."""
    configs = tpu_cfg("tpu_4x4", min_workers=4, max_workers=8, resources=TPU_4CPU)
    degraded = [
        worker(
            "tpu_4x4",
            f"deg-{idx}-1",
            TPU_4CPU,
            slice_name=f"sd-{idx}",
            worker_id=1,
            idle_ms=60_000 + idx * 1_000,
            replica_id=f"deg-{idx}",
        )
        for idx in range(4)
    ]
    assert_schedule(configs, degraded, idle_timeout_s=10.0, terminate=3)


def test_pending_idle_expires_interleaved_queued_replicas_in_order_and_releases_timers():
    """Pending-idle timestamps stay grouped per replica even when QUEUED rows interleave,
    and releasing terminated timestamps preserves the newer replica's fresh start time."""
    configs = tpu_cfg("tpu_4x4", max_workers=16, resources=TPU_4CPU)
    older = im_workers("tpu_4x4", "qa", 4, Instance.QUEUED)
    newer = im_workers("tpu_4x4", "qb", 4, Instance.QUEUED)
    interleaved = [inst for pair in zip(older, newer) for inst in pair]
    sched = ResourceDemandScheduler(event_logger)
    for now_s, instances, expected in (
        (100.0, older, []),
        (108.0, interleaved, []),
        (112.0, interleaved, [f"qa-{i}" for i in range(4)]),
        (115.0, newer, []),
        (120.0, newer, [f"qb-{i}" for i in range(4)]),
    ):
        with patch("time.monotonic", return_value=now_s):
            assert_schedule(
                configs,
                instances,
                pending_idle_timeout_s=10.0,
                scheduler=sched,
                terminate=expected,
            )


def test_idle_termination_prefers_degraded_subreplicas_under_min_workers():
    """Idle termination under `min_worker_nodes` terminates a degraded provider
    sub-replica ahead of an older complete replica."""
    configs = tpu_cfg("tpu", min_workers=4, max_workers=12)
    full_slice = slice_workers(
        "tpu", "a", "slice-0", idle_ms=600_000, replica_id="R0", launch_id="L0"
    )
    degraded = slice_workers(
        "tpu",
        "b",
        "slice-1",
        worker_ids=(1, 2, 3),
        idle_ms=120_000,
        replica_id="R1",
        launch_id="L1",
    )
    assert_schedule(
        configs,
        full_slice + degraded,
        idle_timeout_s=60.0,
        terminate=["b-1", "b-2", "b-3"],
    )


def test_idle_unit_sort_evicts_replica_with_older_freshest_worker_first():
    """Idle termination orders complete replicas by each replica's minimum worker idle
    duration so the replica idle as a whole for longer terminates first."""
    configs = domainless_cfg(2, min_workers=2, max_workers=4)
    older_min = [
        worker("lws", "r0-0", GPU_4X, idle_ms=100_000, replica_id="R0"),
        worker("lws", "r0-1", GPU_4X, idle_ms=100_000, replica_id="R0"),
    ]
    newer_min = [
        worker("lws", "r1-0", GPU_4X, idle_ms=80_000, replica_id="R1"),
        worker("lws", "r1-1", GPU_4X, idle_ms=200_000, replica_id="R1"),
    ]
    for ordered in (older_min + newer_min, newer_min + older_min):
        assert_schedule(
            configs,
            ordered,
            idle_timeout_s=10.0,
            terminate=["r0-0", "r0-1"],
            cause=Cause.IDLE,
        )


@pytest.mark.parametrize("kind", ["gcs_busy", "draining"])
def test_protected_pending_siblings_do_not_poison_fresh_replica_idle_timer(kind):
    """Pending siblings of GCS-busy or draining replicas do not accumulate expired
    unneeded timestamps that would evict a new replica early."""
    sched = ResourceDemandScheduler(event_logger)
    if kind == "gcs_busy":
        configs = tpu_cfg("tpu", max_workers=12, resources=TPU_4CPU)
        protected = [
            node
            for tag in ("a", "b")
            for node in (
                worker(
                    "tpu",
                    f"busy-{tag}-0",
                    TPU_4CPU,
                    slice_name=f"slice-{tag}",
                    worker_id=0,
                    used=TPU_4CPU,
                    replica_id=f"rep-{tag}",
                    launch_id=f"L-{tag}",
                ),
                *im_workers(
                    "tpu",
                    f"busy-{tag}-p",
                    3,
                    replica_id=f"rep-{tag}",
                    launch_id=f"L-{tag}",
                ),
            )
        ]
        fresh = im_workers(
            "tpu", "fresh", 4, replica_id="rep-fresh", launch_id="L-fresh"
        )
        ticks = (
            (100.0, protected, []),
            (200.0, protected + fresh, []),
            (260.0, protected + fresh, [f"fresh-{i}" for i in range(4)]),
        )
        timeout = 50.0
    else:
        configs = domainless_cfg(2, max_workers=4)
        protected = [
            im_worker("lws", "d1-term", Instance.TERMINATING, replica_id="p-d1"),
            im_worker("lws", "d1-a", Instance.ALLOCATED, replica_id="p-d1"),
            im_worker("lws", "d2-term", Instance.TERMINATING, replica_id="p-d2"),
            im_worker("lws", "d2-a", Instance.ALLOCATED, replica_id="p-d2"),
        ]
        fresh = im_workers("lws", "c", 2, replica_id="p-fresh")
        ticks = ((100.0, protected, []), (120.0, protected, []), (121.0, fresh, []))
        timeout = 10.0
    for now_s, instances, expected in ticks:
        with patch("time.monotonic", return_value=now_s):
            assert_schedule(
                configs,
                instances,
                idle_timeout_s=10.0,
                pending_idle_timeout_s=timeout,
                scheduler=sched,
                terminate=expected,
                cause=Cause.IDLE if expected else None,
            )


@pytest.mark.parametrize("survivor", ["installing", "running"])
def test_idle_unit_sort_evicts_less_progressed_replica_under_min_workers(survivor):
    """Under `min_worker_nodes`, idle termination evicts an `ALLOCATED` replica ahead
    of both a `RAY_INSTALLING` replica and an older `RAY_RUNNING` replica."""
    configs = domainless_cfg(2, min_workers=2, max_workers=4)
    allocated = im_workers("lws", "b", 2, replica_id="prov-b")
    kept = (
        im_workers("lws", "a", 2, Instance.RAY_INSTALLING, replica_id="prov-a")
        if survivor == "installing"
        else slice_workers(
            "lws", "a", count=2, resources=GPU_4X, idle_ms=60_000, replica_id="prov-a"
        )
    )
    assert_pending_idle(
        configs,
        kept + allocated,
        idle_timeout_s=10.0 if survivor == "running" else None,
        defer_running_idle=survivor == "running",
        terminate=["b-0", "b-1"],
        cause=Cause.IDLE,
    )


def test_pending_idle_release_keeps_the_timestamp_of_a_held_replica():
    """An `ALLOCATED` replica held back by a `REQUESTED` sibling keeps its older
    unneeded-since timestamp when a younger `RAY_INSTALLING` replica terminates first."""
    configs = domainless_cfg(2, max_workers=8)
    sched = ResourceDemandScheduler(event_logger)
    held_alloc = [im_worker("lws", "a1", replica_id="RA", launch_id="L1")]
    held_req = [im_worker("lws", "rq1", Instance.REQUESTED, launch_id="L1")]
    young = im_workers(
        "lws", "w", 2, Instance.RAY_INSTALLING, replica_id="RW", launch_id="L3"
    )
    for now_s, nodes, expected in (
        (100.0, held_alloc + held_req, []),
        (130.0, held_alloc + held_req + young, []),
        (141.0, held_alloc + held_req + young, ["w-0", "w-1"]),
        (142.0, held_alloc, ["a1"]),
    ):
        with patch("time.monotonic", return_value=now_s):
            reply = assert_schedule(
                configs,
                nodes,
                pending_idle_timeout_s=10.0,
                scheduler=sched,
                terminate=expected,
            )
            if now_s == 142.0:
                assert reply.to_terminate[0].idle_duration_ms == 42_000


def test_provider_incomplete_booting_replica_ignores_unrelated_requested_sibling():
    """A provider-attributed partial booting replica expires past pending-idle timeout
    without waiting for an unrelated `REQUESTED` launch."""
    configs = domainless_cfg(2, max_workers=4)
    incomplete = [im_worker("lws", "a0", replica_id="R0", launch_id="L1")]
    requested = [im_worker("lws", "rq0", Instance.REQUESTED, launch_id="L2")]
    assert_pending_idle(configs, incomplete + requested, terminate=["a0"])


def test_pending_idle_ranks_known_replica_by_most_progressed_sibling():
    """A known replica ranks by its most-progressed sibling, placing RAY_RUNNING
    ahead of RAY_INSTALLING, so less-progressed replicas keep older idle timers."""
    configs = domainless_cfg(2, max_workers=4)
    sched = ResourceDemandScheduler(event_logger)
    first = im_workers("lws", "r1", 2, Instance.RAY_INSTALLING, replica_id="r1")
    second = [
        worker("lws", "r0-run", GPU_4X, idle_ms=1_000, replica_id="r0"),
        im_worker("lws", "r0-alloc", Instance.ALLOCATED, replica_id="r0"),
    ]
    with patch("time.monotonic", return_value=100.0):
        assert_schedule(configs, first, scheduler=sched, pending_idle_timeout_s=10.0)
    with patch("time.monotonic", return_value=115.0):
        assert_schedule(
            configs,
            first + second,
            scheduler=sched,
            idle_timeout_s=60.0,
            pending_idle_timeout_s=10.0,
            terminate=["r1-0", "r1-1"],
            cause=Cause.IDLE,
        )


# =============================================================================
# Section 5: Committed-Replica Co-Packing
# =============================================================================


def test_gcs_busy_host_commits_replica_so_demand_packs_onto_idle_siblings():
    """A GCS-busy host with used resources marks its multi-host replica committed so
    new demand packs onto its idle siblings and lets the other idle slice terminate."""
    configs = tpu_cfg("tpu_4x4", max_workers=8, resources=TPU_4CPU)
    idle_slice = slice_workers(
        "tpu_4x4",
        "idle",
        "slice-idle",
        resources=TPU_4CPU,
        idle_ms=60_000,
        replica_id="rep-idle",
    )
    busy_slice = [
        worker(
            "tpu_4x4",
            "busy-0",
            TPU_4CPU,
            slice_name="slice-busy",
            worker_id=0,
            used=TPU_4CPU,
            replica_id="rep-busy",
        ),
        *slice_workers(
            "tpu_4x4",
            "busy",
            "slice-busy",
            worker_ids=(1, 2, 3),
            resources=TPU_4CPU,
            idle_ms=60_000,
            replica_id="rep-busy",
        ),
    ]
    assert_schedule(
        configs,
        idle_slice + busy_slice,
        requests=[req(TPU_4CPU)],
        idle_timeout_s=10.0,
        terminate=[f"idle-{i}" for i in range(4)],
        cause=Cause.IDLE,
        infeasible_requests=0,
    )


@pytest.mark.parametrize("with_idle_running_tpu", [False, True])
def test_committed_replica_pending_preference_respects_running_same_type_only(
    with_idle_running_tpu,
):
    """A running headgroup does not disable pending-sibling preference on a committed TPU
    replica, while an idle running TPU replica of the same type is still preferred."""
    if with_idle_running_tpu:
        configs = tpu_cfg("tpu4", max_workers=8)
        idle_running = slice_workers(
            "tpu4", "s2", "slice-2", idle_ms=60_000, replica_id="prov-2"
        )
        committed_busy = slice_workers(
            "tpu4",
            "s1",
            "slice-1",
            worker_ids=(0, 1),
            used=TPU_8CPU,
            replica_id="prov-1",
        )
        committed_pending = im_workers("tpu4", "s1p", 2, replica_id="prov-1")
        assert_schedule(
            configs,
            idle_running + committed_busy + committed_pending,
            requests=[req(TPU_8CPU)],
            idle_timeout_s=10.0,
        )
        return
    configs = {
        **node_cfg("headgroup", {"CPU": 4}, max_workers=0),
        **tpu_cfg("tpu", max_workers=8, resources=TPU_4CPU),
    }
    head = worker("headgroup", "head-0", {"CPU": 4}, node_kind=NodeKind.HEAD)
    idle_rep = im_workers("tpu", "idle", 4, replica_id="rep-idle", launch_id="L-idle")
    committed_head = worker(
        "tpu",
        "comm-0",
        {**TPU_4CPU, V6E_16_HEAD: 1},
        slice_name="slice-comm",
        worker_id=0,
        used=TPU_4CPU,
        replica_id="rep-comm",
        launch_id="L-comm",
    )
    committed_pending = im_workers(
        "tpu", "comm-p", 3, replica_id="rep-comm", launch_id="L-comm"
    )
    requests = [
        req({V6E_16_HEAD: 1}, label_selectors=[[(WORKER_ID_LABEL, OP_IN, ["0"])]]),
        req(TPU_4CPU),
        req({"CPU": 1}),
    ]
    assert_pending_idle(
        configs,
        [head] + idle_rep + [committed_head] + committed_pending,
        requests=requests,
        idle_timeout_s=10.0,
        pending_idle_timeout_s=1.0,
        terminate=[f"idle-{i}" for i in range(4)],
        cause=Cause.IDLE,
    )


@pytest.mark.parametrize("booting_gangs", [False, True])
def test_same_pass_committed_replica_co_packs_interleaved_replicas(booting_gangs):
    """Picking a worker commits its replica mid-pass so subsequent requests or placement
    groups co-pack onto its sibling, letting the other interleaved replica terminate."""
    if not booting_gangs:
        r0 = slice_workers(
            "lws", "r0", count=2, resources=GPU_4X, idle_ms=60_000, replica_id="R0"
        )
        r1 = slice_workers(
            "lws", "r1", count=2, resources=GPU_4X, idle_ms=60_000, replica_id="R1"
        )
        assert_schedule(
            domainless_cfg(2, max_workers=4),
            [r0[0], r1[0], r0[1], r1[1]],
            requests=[req(GPU_4X, 2)],
            idle_timeout_s=10.0,
            terminate=["r1-0", "r1-1"],
            infeasible_requests=0,
        )
        return
    p0 = im_workers("lws", "p0", 2, replica_id="P0")
    p1 = im_workers("lws", "p1", 2, replica_id="P1")
    gangs = [
        GangResourceRequest(requests=[ResourceRequestUtil.make({"GPU": 4})])
        for _ in range(2)
    ]
    assert_pending_idle(
        domainless_cfg(2, max_workers=8),
        [p0[0], p1[0], p0[1], p1[1]],
        gangs=gangs,
        terminate=["p1-0", "p1-1"],
        infeasible_gangs=0,
    )


# =============================================================================
# Section 6: Single-Host (workers_per_replica == 1) & Input Validation
# =============================================================================


def test_multihost_scheduling_request_fails_closed_without_replica_view():
    """Passing multi-worker instances without a `replica_view` raises `ValueError`."""
    configs = tpu_cfg("tpu4", max_workers=8)
    instances = slice_workers("tpu4", "s0", "slice-0", replica_id="rep-0")
    with pytest.raises(ValueError, match="replica_view is required"):
        ResourceDemandScheduler(event_logger).schedule(
            SchedulingRequest(
                node_type_configs=configs,
                current_instances=instances,
                disable_launch_config_check=True,
                replica_view=None,
            )
        )


@pytest.mark.parametrize(
    "with_pending,slice_name,label_key,label_val,idle_timeout_s,infeasible",
    [
        (True, None, WORKER_ID_LABEL, "0", None, 1),
        (False, "s-real", SLICE_LABEL, "s-real", 10.0, 0),
    ],
    ids=[
        "suppresses_absent_runtime_label",
        "running_keeps_runtime_slice_label",
    ],
)
def test_single_host_replica_runtime_label_visibility(
    with_pending,
    slice_name,
    label_key,
    label_val,
    idle_timeout_s,
    infeasible,
):
    """For `workers_per_replica == 1`, running nodes suppress absent simulated labels
    on pending nodes and preserve their real runtime labels."""
    configs = tpu_cfg("t1", workers_per_replica=1, max_workers=2)
    nodes = [
        worker(
            "t1",
            "r-0",
            slice_name=slice_name,
            worker_id=0 if slice_name else None,
            used=TPU_8CPU if with_pending else None,
            idle_ms=0 if with_pending else 60_000,
        )
    ]
    if with_pending:
        nodes.append(im_worker("t1", "p-0"))
    demand = req(TPU_8CPU, label_selectors=[[(label_key, OP_IN, [label_val])]])
    assert_schedule(
        configs,
        nodes,
        requests=[demand],
        idle_timeout_s=idle_timeout_s,
        infeasible_requests=infeasible,
    )


def test_unlabeled_running_pods_without_provider_replica_id_stay_ungrouped():
    """After a head restart on clusters without provider replica IDs, running
    multi-worker pods with no launch_request_id must stay ungrouped (emitting a
    one-time warning per node type) instead of collapsing into one bucket."""
    nt = "tpu_unlabeled_post_restart"
    busy = slice_workers(nt, "busy", "slice-a", used={"TPU": 4})
    idle = slice_workers(nt, "idle", "slice-b", idle_ms=120_000)
    idle_ids = [f"idle-{i}" for i in range(4)]

    with patch("ray.autoscaler.v2._replica_grouper.logger.warning") as mock_warn:
        # (a) Idle sibling slice scales down even while another slice is busy at min=4.
        assert_schedule(
            tpu_cfg(nt, min_workers=4, max_workers=8),
            busy + idle,
            idle_timeout_s=60.0,
            terminate=idle_ids,
            cause=TerminationRequest.Cause.IDLE,
        )
        # (b) Shrinking max_workers from 8 to 4 terminates only the 4 idle nodes.
        assert_schedule(
            tpu_cfg(nt, max_workers=4),
            busy + idle,
            terminate=idle_ids,
            cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
        )
    assert mock_warn.call_count == 1
    msg = mock_warn.call_args.args[0] % mock_warn.call_args.args[1:]
    assert nt in msg and "without a provider replica ID" in msg

    # (c) One RAY_STOP_REQUESTED host neither drains nor blocks the sibling slice.
    stopping = worker(
        nt,
        "a-0",
        TPU_8CPU,
        slice_name="slice-a",
        worker_id=0,
        status=Instance.RAY_STOP_REQUESTED,
    )
    rest_a = slice_workers(nt, "a", "slice-a", worker_ids=(1, 2, 3), idle_ms=120_000)
    healthy_b = slice_workers(nt, "b", "slice-b", idle_ms=120_000)
    assert_schedule(
        tpu_cfg(nt, max_workers=8),
        [stopping, *rest_a, *healthy_b],
        requests=[
            req(TPU_8CPU, 4, label_selectors=[[(SLICE_LABEL, OP_IN, ["slice-b"])]])
        ],
        idle_timeout_s=60.0,
        terminate=["a-1", "a-2", "a-3"],
        infeasible_requests=0,
    )


def test_pending_node_cache_handles_non_string_label_values():
    """Direct NodeTypeConfig callers with non-string label values do not fail in
    NodeStateCache for either replica or non-replica pending nodes."""
    tpu_labels: Dict[str, Any] = {"tier": 1}
    cpu_labels: Dict[str, Any] = {"tier": 2}
    configs = {
        **tpu_cfg("tpu", max_workers=8, labels=tpu_labels),
        "cpu": NodeTypeConfig(
            name="cpu",
            min_worker_nodes=0,
            max_worker_nodes=4,
            resources={"CPU": 4},
            labels=cpu_labels,
        ),
    }
    instances = im_workers("tpu", "tp", 8) + im_workers("cpu", "cp", 2)
    assert_schedule(
        configs,
        instances,
        requests=[req(TPU_8CPU), req({"CPU": 4})],
        infeasible_requests=0,
    )
    # Also cover debug logging when positive global headroom cannot fit a full replica.
    with patch.object(logger, "debug") as mock_debug:
        assert_schedule(
            tpu_cfg("tpu", max_workers=8),
            (),
            requests=[req(TPU_8CPU, 4)],
            max_nodes=2,
            launch={},
            infeasible_requests=4,
        )
    assert any(
        "below workers_per_replica"
        in (c.args[0] % c.args[1:] if len(c.args) > 1 else c.args[0])
        for c in mock_debug.call_args_list
    )


def test_cpu_only_demand_does_not_displace_tpu_or_drain_cpu_worker():
    """Committed multi-host TPU preference stays scoped within the TPU node type
    so CPU-only gangs and constraints stay on idle CPU workers."""
    configs = {
        **tpu_cfg("tpu4", max_workers=8),
        "cpu": NodeTypeConfig(
            name="cpu", min_worker_nodes=0, max_worker_nodes=4, resources={"CPU": 8}
        ),
    }
    busy = worker(
        "tpu4",
        "s1-0",
        TPU_8CPU,
        slice_name="s1",
        worker_id=0,
        replica_id="rep-1",
        used={"TPU": 4, "CPU": 1},
    )
    idle_sibs = slice_workers(
        "tpu4", "s1", "s1", worker_ids=(1, 2, 3), replica_id="rep-1", idle_ms=120_000
    )
    cpu_idle = worker("cpu", "cpu-0", {"CPU": 8}, idle_ms=120_000)
    insts = [busy, *idle_sibs, cpu_idle]
    rv = _build_replica_view(configs, insts)
    pg = ResourceRequestUtil.make({"CPU": 8})
    pg.placement_constraints.append(
        PlacementConstraint(
            anti_affinity=AntiAffinityConstraint(label_name="pg", label_value="1")
        )
    )
    reply = ResourceDemandScheduler().schedule(
        SchedulingRequest(
            node_type_configs=configs,
            current_instances=insts,
            gang_resource_requests=[GangResourceRequest(requests=[pg, pg, pg])],
            resource_requests=[req({"TPU": 4, "CPU": 1})],
            idle_timeout_s=60.0,
            disable_launch_config_check=True,
            replica_view=rv,
        )
    )
    assert reply.to_launch == []
    assert reply.to_terminate == []

    crc_reply = ResourceDemandScheduler().schedule(
        SchedulingRequest(
            node_type_configs=configs,
            current_instances=insts,
            cluster_resource_constraints=[
                ClusterResourceConstraint(resource_requests=[req({"CPU": 8})])
            ],
            idle_timeout_s=60.0,
            disable_launch_config_check=True,
            replica_view=rv,
        )
    )
    assert crc_reply.to_terminate == []


@pytest.mark.parametrize(
    "extra_status", [Instance.RAY_STOP_REQUESTED, Instance.REQUESTED]
)
def test_tier1_live_draining_sibling_precedes_non_actionable_replica(extra_status):
    """A draining replica with a reverted RAY_RUNNING sibling must sort ahead of
    draining replicas containing only RAY_STOP_REQUESTED or REQUESTED rows."""
    configs = {
        **tpu_cfg("tpu4", max_workers=12),
        "head": NodeTypeConfig(
            name="head", min_worker_nodes=1, max_worker_nodes=1, resources={"CPU": 0}
        ),
    }
    head = make_autoscaler_instance(
        Instance(
            instance_id="head",
            instance_type="head",
            status=Instance.RAY_RUNNING,
            cloud_instance_id="cloud-head",
            node_id="00" * 28,
            node_kind=NodeKind.HEAD,
        ),
        NodeState(
            node_id=b"\x00" * 28,
            instance_id="cloud-head",
            ray_node_type_name="head",
            status=NodeStatus.IDLE,
        ),
    )
    rep_a = [
        im_worker(
            "tpu4",
            "a-0",
            Instance.RAY_STOP_REQUESTED,
            replica_id="rep-a",
            launch_id="lid-a",
        ),
        im_worker(
            "tpu4",
            "a-1",
            extra_status,
            replica_id=None if extra_status == Instance.REQUESTED else "rep-a",
            launch_id="lid-a",
        ),
        im_worker(
            "tpu4",
            "a-2",
            Instance.RAY_STOP_REQUESTED,
            replica_id="rep-a",
            launch_id="lid-a",
        ),
        im_worker(
            "tpu4",
            "a-3",
            Instance.RAY_STOP_REQUESTED,
            replica_id="rep-a",
            launch_id="lid-a",
        ),
    ]
    rep_b = [
        worker(
            "tpu4", "b-0", TPU_8CPU, slice_name="sb", worker_id=0, replica_id="rep-b"
        ),
        *(
            im_worker("tpu4", f"b-{i}", Instance.RAY_STOPPING, replica_id="rep-b")
            for i in (1, 2, 3)
        ),
    ]
    rep_c = slice_workers("tpu4", "c", "sc", replica_id="rep-c")
    insts = [head, *rep_a, *rep_b, *rep_c]
    rv = _build_replica_view(configs, insts)
    assert rv is not None and ("tpu4", "rep-b") in rv.draining_reps
    reply = ResourceDemandScheduler().schedule(
        SchedulingRequest(
            node_type_configs=configs,
            current_instances=[
                x
                for x in insts
                if x.im_instance is not None
                and x.im_instance.status != Instance.RAY_STOPPING
            ],
            max_num_nodes=9,
            disable_launch_config_check=True,
            replica_view=rv,
        )
    )
    assert "b-0" in {t.instance_id for t in reply.to_terminate}


def test_new_pending_domain_is_zero_padded_for_lexicographic_order():
    """Ten or more synthetic pending replica IDs keep numeric order when sorted."""
    ctx = ResourceDemandScheduler.ScheduleContext.from_schedule_request(
        SchedulingRequest(
            node_type_configs=tpu_cfg("tpu4", max_workers=48),
            disable_launch_config_check=True,
        )
    )
    domains = [ctx.new_pending_domain("tpu4") for _ in range(12)]
    assert domains == sorted(domains)


def test_pending_domain_cache_literal_prefix_does_not_collide():
    """Collapsing an unpinned synthetic pending domain must not match a literal
    pinned label equal to _PENDING_DOMAIN_PREFIX."""
    n_gen1 = SchedulingNode(
        node_type="tpu4",
        total_resources={"CPU": 1},
        available_resources={"CPU": 1},
        labels={"k": f"{_PENDING_DOMAIN_PREFIX}tpu4:99"},
        status=SchedulingNodeStatus.SCHEDULABLE,
        node_kind=NodeKind.WORKER,
    )
    n_gen2 = SchedulingNode(
        node_type="tpu4",
        total_resources={"CPU": 1},
        available_resources={"CPU": 1},
        labels={"k": f"{_PENDING_DOMAIN_PREFIX}tpu4:100"},
        status=SchedulingNodeStatus.SCHEDULABLE,
        node_kind=NodeKind.WORKER,
    )
    n_lit = SchedulingNode(
        node_type="tpu4",
        total_resources={"CPU": 1},
        available_resources={"CPU": 1},
        labels={"k": _PENDING_DOMAIN_PREFIX},
        status=SchedulingNodeStatus.SCHEDULABLE,
        node_kind=NodeKind.WORKER,
    )
    for i, node in enumerate((n_gen1, n_gen2, n_lit)):
        node.replica_id = f"{_PENDING_DOMAIN_PREFIX}tpu4:{i}"
    cache = NodeStateCache(
        ResourceRequestSource.PENDING_DEMAND, frozenset({_PENDING_DOMAIN_PREFIX})
    )
    assert cache.was_seen_or_mark(n_gen1) is False
    assert cache.was_seen_or_mark(n_gen2) is True
    assert cache.was_seen_or_mark(n_lit) is False


def test_draining_requested_only_sibling_not_reemitted_under_missing_slots():
    """Under missing_slots cap pressure (base_real <= limit < base_real + missing),
    a draining replica holding only RAY_STOP_REQUESTED and REQUESTED rows must not
    trigger a no-op re-emission, while a reverted RAY_RUNNING sibling still does."""
    configs = tpu_cfg("tpu4", max_workers=4)
    common = [
        im_worker(
            "tpu4",
            "a-0",
            Instance.RAY_STOP_REQUESTED,
            replica_id="rep-a",
            launch_id="lid-a",
        ),
        im_worker(
            "tpu4",
            "a-2",
            Instance.RAY_STOP_REQUESTED,
            replica_id="rep-a",
            launch_id="lid-a",
        ),
        im_worker("tpu4", "b-0", Instance.ALLOCATED, replica_id="rep-b"),
    ]

    # Case 1: only RAY_STOP_REQUESTED + REQUESTED visible on rep-a -> no re-emit.
    req_insts = [
        *common,
        im_worker(
            "tpu4", "a-1", Instance.REQUESTED, replica_id=None, launch_id="lid-a"
        ),
    ]
    rv_req = _build_replica_view(configs, req_insts)
    reply_req = ResourceDemandScheduler().schedule(
        SchedulingRequest(
            node_type_configs=configs,
            current_instances=req_insts,
            disable_launch_config_check=True,
            replica_view=rv_req,
        )
    )
    assert reply_req.to_terminate == []

    # Case 2: reverted RAY_RUNNING sibling on rep-a -> still re-emitted, b-0 spared.
    live_insts = [
        *common,
        worker(
            "tpu4", "a-1", TPU_8CPU, slice_name="sa", worker_id=1, replica_id="rep-a"
        ),
    ]
    rv_live = _build_replica_view(configs, live_insts)
    reply_live = ResourceDemandScheduler().schedule(
        SchedulingRequest(
            node_type_configs=configs,
            current_instances=live_insts,
            disable_launch_config_check=True,
            replica_view=rv_live,
        )
    )
    term_ids = {t.instance_id for t in reply_live.to_terminate}
    assert "a-1" in term_ids
    assert "b-0" not in term_ids


def test_raylet_restart_duplicate_row_preserves_busy_slices_and_headroom():
    """Dual-ALIVE raylet-restart rows on one pod must not trigger cap eviction
    on 1-replica or 2-replica busy slices or block scale-up headroom."""
    # (a) Busy 4-pod slice at max_workers=4 + duplicate RAY_RUNNING row on pod-0.
    busy_s0 = slice_workers(
        "tpu", "s0", "slice-0", used=TPU_8CPU, replica_id="rep-0", launch_id="L0"
    )
    dup_pod0 = worker(
        "tpu",
        "s0-0-restart",
        TPU_8CPU,
        slice_name="slice-0",
        worker_id=0,
        replica_id="rep-0",
        launch_id="L0",
        cloud_instance_id="cloud-s0-0",
    )
    assert_schedule(
        tpu_cfg("tpu", max_workers=4),
        [*busy_s0, dup_pod0],
        launch={},
        terminate=[],
    )

    # (b) 2-replica cluster at max_workers=8 + duplicate RAY_RUNNING row on pod-0.
    busy_s1 = slice_workers(
        "tpu", "s1", "slice-1", used=TPU_8CPU, replica_id="rep-1", launch_id="L1"
    )
    assert_schedule(
        tpu_cfg("tpu", max_workers=8),
        [*busy_s0, dup_pod0, *busy_s1],
        launch={},
        terminate=[],
    )

    # 1 busy slice at max_workers=8 + duplicate row still leaves 4 slots to scale up.
    assert_schedule(
        tpu_cfg("tpu", max_workers=8),
        [*busy_s0, dup_pod0],
        gangs=[worker_gang(TPU_8CPU)],
        launch={"tpu": 4},
        terminate=[],
        infeasible_gangs=0,
    )


def test_raylet_restart_duplicate_row_partial_replica_requested_join_and_slots():
    """A 3-pod partial replica with a duplicate RAY_RUNNING row still accepts its
    4th REQUESTED sibling, computes exact missing slots, and withholds head
    resources while fewer than 4 physical pods exist."""
    configs = tpu_cfg("tpu", max_workers=4, head_resource=V6E_16_HEAD)
    partial_3 = slice_workers(
        "tpu",
        "s0",
        "slice-0",
        worker_ids=(1, 2, 3),
        replica_id="rep-0",
        launch_id="L0",
    )
    dup_pod1 = worker(
        "tpu",
        "s0-1-restart",
        TPU_8CPU,
        slice_name="slice-0",
        worker_id=1,
        replica_id="rep-0",
        launch_id="L0",
        cloud_instance_id="cloud-s0-1",
    )
    req_pod0 = im_worker("tpu", "req-0", Instance.REQUESTED, launch_id="L0")
    insts_with_req = [*partial_3, dup_pod1, req_pod0]

    # With REQUESTED: 3 physical pods + 1 REQUESTED = 4 slots -> 0 evictions,
    # REQUESTED joins rep-0, gets worker_id 0 + head resource, and missing_slots=0.
    assert_schedule(configs, insts_with_req, launch={}, terminate=[])
    ctx_with_req = ResourceDemandScheduler.ScheduleContext.from_schedule_request(
        SchedulingRequest(
            disable_launch_config_check=True,
            node_type_configs=configs,
            current_instances=insts_with_req,
            replica_view=_build_replica_view(configs, insts_with_req),
        )
    )
    nodes_by_id = {n.im_instance_id: n for n in ctx_with_req.get_nodes()}
    assert nodes_by_id["req-0"].replica_id == nodes_by_id["s0-1"].replica_id
    assert nodes_by_id["req-0"].labels.get(WORKER_ID_LABEL) == "0"
    assert nodes_by_id["req-0"].total_resources.get(V6E_16_HEAD) == 1
    assert ctx_with_req.get_missing_replica_slots_for_max() == {}
    assert ctx_with_req.get_missing_replica_slots_for_min_by_rep() == {}

    # Without REQUESTED: 3 physical pods (4 rows) still reports 1 missing slot.
    insts_no_req = [*partial_3, dup_pod1]
    ctx_no_req = ResourceDemandScheduler.ScheduleContext.from_schedule_request(
        SchedulingRequest(
            disable_launch_config_check=True,
            node_type_configs=configs,
            current_instances=insts_no_req,
            replica_view=_build_replica_view(configs, insts_no_req),
        )
    )
    assert ctx_no_req.get_missing_replica_slots_for_max() == {"tpu": 1}
    assert ctx_no_req.get_missing_replica_slots_for_min_by_rep() == {
        "tpu": {"rep-0": 1}
    }

    # 2 physical pods (pod-1 duplicated -> 3 rows) + 1 REQUESTED = 3 physical pods < 4:
    # must NOT prematurely advertise head resource on the 3rd slot.
    partial_2 = [partial_3[0], partial_3[1], dup_pod1, req_pod0]
    ctx_partial_2 = ResourceDemandScheduler.ScheduleContext.from_schedule_request(
        SchedulingRequest(
            disable_launch_config_check=True,
            node_type_configs=configs,
            current_instances=partial_2,
            replica_view=_build_replica_view(configs, partial_2),
        )
    )
    req_node_p2 = next(
        n for n in ctx_partial_2.get_nodes() if n.im_instance_id == "req-0"
    )
    assert req_node_p2.replica_id is not None
    assert V6E_16_HEAD not in req_node_p2.total_resources


def test_raylet_restart_duplicate_row_cap_shrink_terminates_both_rows():
    """Shrinking max_workers evicts both duplicate rows on the evicted pod,
    spares a surviving replica that carries a duplicate row, and decrements by
    physical pods rather than raw rows."""
    # Evicted replica has duplicate row on pod-0 -> all 5 rows of rep-0 terminate.
    idle_s0 = slice_workers(
        "tpu", "s0", "slice-0", idle_ms=60_000, replica_id="rep-0", launch_id="L0"
    )
    dup_s0_0 = worker(
        "tpu",
        "s0-0-restart",
        TPU_8CPU,
        slice_name="slice-0",
        worker_id=0,
        idle_ms=50_000,
        replica_id="rep-0",
        launch_id="L0",
        cloud_instance_id="cloud-s0-0",
    )
    busy_s1 = slice_workers(
        "tpu", "s1", "slice-1", used=TPU_8CPU, replica_id="rep-1", launch_id="L1"
    )
    assert_schedule(
        tpu_cfg("tpu", max_workers=4),
        [*idle_s0, dup_s0_0, *busy_s1],
        terminate=["s0-0", "s0-0-restart", "s0-1", "s0-2", "s0-3"],
        cause=Cause.MAX_NUM_NODE_PER_TYPE,
    )

    # Mirror case: surviving replica has duplicate row -> only rep-0 (4 rows) evicts.
    dup_s1_0 = worker(
        "tpu",
        "s1-0-restart",
        TPU_8CPU,
        slice_name="slice-1",
        worker_id=0,
        used=TPU_8CPU,
        replica_id="rep-1",
        launch_id="L1",
        cloud_instance_id="cloud-s1-0",
    )
    assert_schedule(
        tpu_cfg("tpu", max_workers=4),
        [*idle_s0, *busy_s1, dup_s1_0],
        terminate=["s0-0", "s0-1", "s0-2", "s0-3"],
        cause=Cause.MAX_NUM_NODE_PER_TYPE,
    )

    # Multi-replica shrink (3 replicas of size 2 -> limit=2) where evicted rep-0 has
    # both pods duplicated (4 rows for 2 pods): loop must decrement by 2 pods, not 4,
    # so rep-1 is also evicted to satisfy max_workers=2.
    cfg2 = tpu_cfg("tpu2", workers_per_replica=2, max_workers=2)
    r0 = slice_workers(
        "tpu2", "r0", "s0", worker_ids=(0, 1), idle_ms=90_000, replica_id="rep-0"
    )
    r0_dups = [
        worker(
            "tpu2",
            f"r0-{i}-dup",
            TPU_8CPU,
            slice_name="s0",
            worker_id=i,
            idle_ms=80_000,
            replica_id="rep-0",
            cloud_instance_id=f"cloud-r0-{i}",
        )
        for i in (0, 1)
    ]
    r1 = slice_workers(
        "tpu2", "r1", "s1", worker_ids=(0, 1), idle_ms=60_000, replica_id="rep-1"
    )
    r2 = slice_workers(
        "tpu2", "r2", "s2", worker_ids=(0, 1), used=TPU_8CPU, replica_id="rep-2"
    )
    assert_schedule(
        cfg2,
        [*r0, *r0_dups, *r1, *r2],
        terminate=["r0-0", "r0-1", "r0-0-dup", "r0-1-dup", "r1-0", "r1-1"],
        cause=Cause.MAX_NUM_NODE_PER_TYPE,
    )


def test_raylet_restart_duplicate_row_min_workers_global_cap_and_unlabeled():
    """Duplicate raylet rows must not distort min_workers launches, min_workers
    idle floors, global max_num_nodes caps, or unlabeled multi-worker atomicity."""
    # min_workers launch: 1 replica (2 pods, both duplicated -> 4 rows) with min=4
    # must still launch 2 workers.
    r0 = slice_workers("tpu2", "r0", "s0", worker_ids=(0, 1), replica_id="rep-0")
    r0_dups = [
        worker(
            "tpu2",
            f"r0-{i}-dup",
            TPU_8CPU,
            slice_name="s0",
            worker_id=i,
            replica_id="rep-0",
            cloud_instance_id=f"cloud-r0-{i}",
        )
        for i in (0, 1)
    ]
    assert_schedule(
        tpu_cfg("tpu2", workers_per_replica=2, min_workers=4, max_workers=8),
        [*r0, *r0_dups],
        launch={"tpu2": 2},
        terminate=[],
    )

    # min_workers idle floor: 2 idle replicas (4 physical pods, 6 rows) with min=4
    # must evict 0 replicas.
    r0_idle = slice_workers(
        "tpu2", "r0", "s0", worker_ids=(0, 1), idle_ms=30_000, replica_id="rep-0"
    )
    r0_idle_dups = [
        worker(
            "tpu2",
            f"r0-{i}-dup",
            TPU_8CPU,
            slice_name="s0",
            worker_id=i,
            idle_ms=30_000,
            replica_id="rep-0",
            cloud_instance_id=f"cloud-r0-{i}",
        )
        for i in (0, 1)
    ]
    r1_idle = slice_workers(
        "tpu2", "r1", "s1", worker_ids=(0, 1), idle_ms=60_000, replica_id="rep-1"
    )
    assert_schedule(
        tpu_cfg("tpu2", workers_per_replica=2, min_workers=4, max_workers=8),
        [*r0_idle, *r0_idle_dups, *r1_idle],
        idle_timeout_s=10.0,
        launch={},
        terminate=[],
    )

    # min_workers idle eviction when evicted replica carries a duplicate row (8 pods -> 4):
    # unit_weight must be 4 (not 5), so rep-0 (5 rows) evicts cleanly while rep-1 stays.
    s0_idle = slice_workers("tpu", "s0", "slice-0", idle_ms=60_000, replica_id="rep-0")
    s0_dup = worker(
        "tpu",
        "s0-0-dup",
        TPU_8CPU,
        slice_name="slice-0",
        worker_id=0,
        idle_ms=60_000,
        replica_id="rep-0",
        cloud_instance_id="cloud-s0-0",
    )
    s1_idle = slice_workers("tpu", "s1", "slice-1", idle_ms=30_000, replica_id="rep-1")
    assert_schedule(
        tpu_cfg("tpu", min_workers=4, max_workers=8),
        [*s0_idle, s0_dup, *s1_idle],
        idle_timeout_s=10.0,
        terminate=["s0-0", "s0-0-dup", "s0-1", "s0-2", "s0-3"],
        cause=Cause.IDLE,
    )

    # Global max_num_nodes cap: 1 head + 4 busy pods (5 worker rows) at max_num_nodes=5
    # must evict 0 nodes; shrinking max_num_nodes=5 with 2 replicas evicts rep-0 (5 rows).
    configs_global = {
        **node_cfg("head", {"CPU": 4}, max_workers=1),
        **tpu_cfg("tpu", max_workers=8),
    }
    head = worker("head", "head-0", {"CPU": 4}, node_kind=NodeKind.HEAD)
    busy_s0 = slice_workers("tpu", "s0", "slice-0", used=TPU_8CPU, replica_id="rep-0")
    busy_s0_dup = worker(
        "tpu",
        "s0-0-dup",
        TPU_8CPU,
        slice_name="slice-0",
        worker_id=0,
        used=TPU_8CPU,
        replica_id="rep-0",
        cloud_instance_id="cloud-s0-0",
    )
    assert_schedule(
        configs_global,
        [head, *busy_s0, busy_s0_dup],
        max_nodes=5,
        launch={},
        terminate=[],
    )
    busy_s1 = slice_workers("tpu", "s1", "slice-1", used=TPU_8CPU, replica_id="rep-1")
    assert_schedule(
        configs_global,
        [head, *s0_idle, s0_dup, *busy_s1],
        max_nodes=5,
        terminate=["s0-0", "s0-0-dup", "s0-1", "s0-2", "s0-3"],
        cause=Cause.MAX_NUM_NODES,
    )

    # Unlabeled multi-worker pod with duplicate rows: no spurious eviction at cap,
    # atomic eviction of both rows on shrink, and no idle eviction while one row is fresh.
    u_pod0_old = worker("tpu2", "u-0", TPU_8CPU, idle_ms=60_000)
    u_pod0_new = worker(
        "tpu2", "u-0-dup", TPU_8CPU, idle_ms=0, cloud_instance_id="cloud-u-0"
    )
    u_pod1 = worker("tpu2", "u-1", TPU_8CPU, used=TPU_8CPU)
    u_pod2 = worker("tpu2", "u-2", TPU_8CPU, used=TPU_8CPU)
    assert_schedule(
        tpu_cfg("tpu2", workers_per_replica=2, max_workers=2),
        [u_pod0_old, u_pod0_new, u_pod1],
        idle_timeout_s=10.0,
        launch={},
        terminate=[],
    )
    assert_schedule(
        tpu_cfg("tpu2", workers_per_replica=2, max_workers=2),
        [u_pod0_old, u_pod0_new, u_pod1, u_pod2],
        terminate=["u-0", "u-0-dup"],
        cause=Cause.MAX_NUM_NODE_PER_TYPE,
    )


def test_vanished_midboot_batch_projects_pending_slot_for_caps_headroom_and_demand():
    """Vanished mid-boot batch slots project as synthetic pending REQUESTED nodes
    so caps, headroom, demand packing, and gang head-resource placement match a
    full REQUESTED batch without emitting empty-id TerminationRequests."""
    configs = {
        **node_cfg("head", {"CPU": 0}, max_workers=1),
        **tpu_cfg("tpu", workers_per_replica=4, max_workers=4),
        **node_cfg("cpu", {"CPU": 4}, max_workers=2),
    }
    head = worker("head", "head-0", {"CPU": 0}, node_kind=NodeKind.HEAD)
    vanished = im_worker("tpu", "v-0", Instance.TERMINATED, launch_id="L1")
    reqs = im_workers("tpu", "r", 3, Instance.REQUESTED, launch_id="L1")
    cpu_q = im_worker("cpu", "cpu-q", Instance.QUEUED)

    base_insts = [head, vanished, *reqs]
    ctx = ResourceDemandScheduler.ScheduleContext.from_schedule_request(
        SchedulingRequest(
            disable_launch_config_check=True,
            node_type_configs=configs,
            max_num_nodes=5,
            current_instances=base_insts,
            replica_view=_build_replica_view(configs, base_insts),
        )
    )
    assert ctx.get_cluster_shape()["tpu"] == 4
    assert ctx.get_node_type_available()["tpu"] == 0
    assert ctx.get_headroom() == 0

    # Global max_num_nodes=5 (4 workers): 1 vanished + 3 REQUESTED tpu + 1 QUEUED cpu
    # must cancel cpu-q rather than exceeding max_workers=4.
    assert_schedule(
        configs,
        [*base_insts, cpu_q],
        max_nodes=5,
        requests=[req({"CPU": 4}, 1)],
        launch={},
        terminate=["cpu-q"],
        cause=Cause.MAX_NUM_NODES,
    )
    # At cap with 4-slot pending batch (32 CPUs), 7 x 4-CPU tasks fit without
    # false infeasibility, and 9 x 4-CPU tasks report 1 infeasible without
    # over-launching cpu beyond max_num_nodes=5.
    assert_schedule(
        configs,
        base_insts,
        max_nodes=5,
        requests=[req({"CPU": 4}, 7)],
        launch={},
        terminate=[],
        infeasible_requests=0,
    )
    assert_schedule(
        configs,
        base_insts,
        max_nodes=5,
        requests=[req({"CPU": 4}, 9)],
        launch={},
        terminate=[],
        infeasible_requests=1,
    )

    # Demand-driven overshoot check (min_workers=0, max_workers=8): demand for a
    # full 4-worker replica (plus slice head resource on slot 0) lands on the
    # in-flight batch without launching a second 4-worker replica.
    configs_demand = tpu_cfg(
        "tpu",
        workers_per_replica=4,
        min_workers=0,
        max_workers=8,
        head_resource="TPU-v6e-slice",
    )
    assert_schedule(
        configs_demand,
        [vanished, *reqs],
        requests=[req(TPU_8CPU, 4), req({"TPU-v6e-slice": 1}, 1)],
        launch={},
        terminate=[],
        infeasible_requests=0,
    )

    # Under global cap pressure with a live tier-3 cpu worker, the tier-2
    # vanished batch evicts its real REQUESTED rows (sparing cpu-run) without
    # emitting any empty-instance-id TerminationRequest for the vanished slot.
    cpu_run = worker("cpu", "cpu-run", {"CPU": 4}, used={"CPU": 4})
    assert_schedule(
        configs,
        [*base_insts, cpu_run],
        max_nodes=5,
        launch={},
        terminate=["r-0", "r-1", "r-2"],
        cause=Cause.MAX_NUM_NODES,
    )

    # Negative counter-case: torn-down vanished batch drops both vanished slots
    # and REQUESTED rows, leaving headroom=4 for new launches.
    td_insts = [head, im_worker("tpu", "v-td", launch_id="L1", torn_down=True), *reqs]
    ctx_td = ResourceDemandScheduler.ScheduleContext.from_schedule_request(
        SchedulingRequest(
            disable_launch_config_check=True,
            node_type_configs=configs,
            max_num_nodes=5,
            current_instances=td_insts,
            replica_view=_build_replica_view(configs, td_insts),
        )
    )
    assert ctx_td.get_cluster_shape()["tpu"] == 0
    assert ctx_td.get_headroom() == 4


@pytest.mark.parametrize("vanished_count", [1, 3])
def test_vanished_midboot_batch_satisfies_min_workers_without_overlaunch(
    vanished_count,
):
    """A non-torn-down vanished mid-boot batch (1..size-1 vanished pods plus
    remaining REQUESTED rows) already satisfies min_worker_nodes and must not
    round a phantom deficit up into a second replica launch."""
    configs = tpu_cfg("tpu", workers_per_replica=4, min_workers=4, max_workers=8)
    insts = [
        *(
            im_worker("tpu", f"v-{i}", Instance.TERMINATED, launch_id="L1")
            for i in range(vanished_count)
        ),
        *im_workers("tpu", "r", 4 - vanished_count, Instance.REQUESTED, launch_id="L1"),
    ]
    assert_schedule(configs, insts, launch={}, terminate=[])


def test_vanished_midboot_batch_does_not_trigger_idle_eviction_of_running_replica():
    """Negative counter-case: vanished REQUESTED batch slots must NOT credit
    _enforce_idle_termination's min_worker_nodes floor, so an unmaterialized
    vanished batch cannot trigger idle eviction of a live running replica."""
    configs = tpu_cfg("tpu", workers_per_replica=4, min_workers=4, max_workers=8)
    live_idle = slice_workers(
        "tpu", "live", "slice-0", idle_ms=120_000, replica_id="rep-0"
    )
    vanished = im_worker("tpu", "v-0", Instance.TERMINATED, launch_id="L1")
    reqs = im_workers("tpu", "r", 3, Instance.REQUESTED, launch_id="L1")
    assert_schedule(
        configs,
        [*live_idle, vanished, *reqs],
        idle_timeout_s=60.0,
        launch={},
        terminate=[],
    )


def test_vanished_midboot_batch_still_cancels_surplus_queued_replica():
    """A vanished batch that covers `min_workers` counts toward the total idle
    floor like a full REQUESTED batch, so a surplus QUEUED replica past the
    pending idle timeout is still canceled while live replicas stay protected."""
    configs = tpu_cfg("tpu", workers_per_replica=4, min_workers=4, max_workers=8)
    vanished = im_worker("tpu", "v-0", Instance.TERMINATED, launch_id="L1")
    reqs = im_workers("tpu", "r", 3, Instance.REQUESTED, launch_id="L1")
    queued = im_workers("tpu", "q", 4, Instance.QUEUED)
    assert_pending_idle(
        configs,
        [vanished, *reqs, *queued],
        terminate=["q-0", "q-1", "q-2", "q-3"],
        cause=Cause.IDLE,
    )


@pytest.mark.parametrize("cap_scope", ["per_type", "global"])
def test_unlabeled_raylet_restart_does_not_preempt_labeled_draining_replica(cap_scope):
    """An unlabeled pod undergoing an in-place raylet restart (stale
    RAY_STOP_REQUESTED + live RAY_RUNNING) must not enter tier (1, False) ahead
    of a higher-utilization labeled draining replica."""
    lab0 = worker(
        "tpu",
        "lab-0",
        TPU_8CPU,
        used=TPU_8CPU,
        replica_id="rep-L",
        cloud_instance_id="lab-pod-0",
    )
    lab1 = im_worker("tpu", "lab-1", Instance.RAY_STOPPED, replica_id="rep-L")
    unl_old = worker(
        "tpu",
        "unl-old",
        TPU_8CPU,
        status=Instance.RAY_STOP_REQUESTED,
        cloud_instance_id="unl-pod-0",
    )
    unl_new = worker(
        "tpu",
        "unl-new",
        TPU_8CPU,
        used={"CPU": 4, "TPU": 2},
        cloud_instance_id="unl-pod-0",
    )
    if cap_scope == "per_type":
        configs = tpu_cfg("tpu", workers_per_replica=4, max_workers=4)
        assert_schedule(
            configs,
            [lab0, lab1, unl_old, unl_new],
            launch={},
            terminate=["lab-0"],
            cause=Cause.MAX_NUM_NODE_PER_TYPE,
        )
    else:
        configs = {
            **node_cfg("head", {"CPU": 0}, max_workers=1),
            **tpu_cfg("tpu", workers_per_replica=4, max_workers=8),
        }
        head = worker("head", "head-0", {"CPU": 0}, node_kind=NodeKind.HEAD)
        assert_schedule(
            configs,
            [head, lab0, lab1, unl_old, unl_new],
            max_nodes=5,
            launch={},
            terminate=["lab-0"],
            cause=Cause.MAX_NUM_NODES,
        )


def test_unlabeled_raylet_restart_stays_tier3_behind_booting_replica_on_cap_shrink():
    """On a cap shrink (base_real > limit), a healthy busy unlabeled pod with a
    stale RAY_STOP_REQUESTED row stays in tier 3 behind a booting ALLOCATED
    replica (tier 2), whereas a genuinely draining single-row RAY_STOP_REQUESTED
    unlabeled pod stays in tier 1 ahead of tier 2."""
    configs = tpu_cfg("tpu", workers_per_replica=4, max_workers=4)
    unl_old = worker(
        "tpu",
        "unl-old",
        TPU_8CPU,
        status=Instance.RAY_STOP_REQUESTED,
        cloud_instance_id="unl-pod-0",
    )
    unl_new = worker(
        "tpu",
        "unl-new",
        TPU_8CPU,
        used=TPU_8CPU,
        cloud_instance_id="unl-pod-0",
    )
    boot_rep = im_workers("tpu", "boot", 4, Instance.ALLOCATED, replica_id="rep-boot")

    # Healthy busy unlabeled pod restarting its raylet is tier 3 -> evict booting rep-boot.
    assert_schedule(
        configs,
        [unl_old, unl_new, *boot_rep],
        launch={},
        terminate=[f"boot-{i}" for i in range(4)],
        cause=Cause.MAX_NUM_NODE_PER_TYPE,
    )

    # Negative counter-case: genuinely draining unlabeled pod (no live RAY_RUNNING
    # sibling on the pod) is tier 1 -> evict unl-old, sparing booting rep-boot.
    assert_schedule(
        configs,
        [unl_old, *boot_rep],
        launch={},
        terminate=["unl-old"],
        cause=Cause.MAX_NUM_NODE_PER_TYPE,
    )


if __name__ == "__main__":
    if os.environ.get("PARALLEL_CI"):
        sys.exit(pytest.main(["-n", "auto", "--boxed", "-vs", __file__]))
    else:
        sys.exit(pytest.main(["-sv", __file__]))
