import os
import sys
import time

import pytest

from ray.autoscaler.v2.instance_manager.config import NodeTypeConfig
from ray.autoscaler.v2.instance_manager.subscribers.cloud_resource_monitor import (
    CloudResourceMonitor,
)
from ray.autoscaler.v2.scheduler import (
    ResourceDemandScheduler,
    ResourceRequestSource,
    SchedulingNode,
    SchedulingNodeStatus,
    SchedulingRequest,
)
from ray.core.generated.autoscaler_pb2 import ResourceRequest as PBResourceRequest
from ray.core.generated.instance_manager_pb2 import (
    Instance,
    InstanceUpdateEvent,
    NodeKind,
)


def test_recovery_scoring():
    monitor = CloudResourceMonitor()
    node_type = "gpu-node"

    # Mock failure
    event = InstanceUpdateEvent(
        instance_type=node_type, new_instance_status=Instance.ALLOCATION_TIMEOUT
    )
    monitor.notify([event])

    # Immediately after failure, score should be 0.0
    scores = monitor.get_recoverable_resource_availabilities()
    assert scores[node_type] == 0.0

    # After safety floor (e.g., 11s, default safety floor is 10s)
    monitor._last_unavailable_timestamp[node_type] = time.time() - 11
    scores = monitor.get_recoverable_resource_availabilities()
    assert 0.0 < scores[node_type] < 0.1

    # Halfway through recovery window (600s / 2 = 300s)
    monitor._last_unavailable_timestamp[node_type] = time.time() - 300
    scores = monitor.get_recoverable_resource_availabilities()
    # 300 / 600 = 0.5
    assert pytest.approx(scores[node_type], 0.01) == 0.5

    # After recovery window
    monitor._last_unavailable_timestamp[node_type] = time.time() - 601
    scores = monitor.get_recoverable_resource_availabilities()
    assert scores[node_type] == 1.0


def test_scheduler_priority_tie_breaking():
    # Two node types with identical resources
    resources = {"CPU": 4}
    node_type_1 = "high-priority"
    node_type_2 = "low-priority"

    config_1 = NodeTypeConfig(
        name=node_type_1,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources,
        priority=10,
    )
    config_2 = NodeTypeConfig(
        name=node_type_2,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources,
        priority=0,
    )

    node_1 = SchedulingNode.from_node_config(
        config_1, status=SchedulingNodeStatus.TO_LAUNCH, node_kind=NodeKind.WORKER
    )
    node_2 = SchedulingNode.from_node_config(
        config_2, status=SchedulingNodeStatus.TO_LAUNCH, node_kind=NodeKind.WORKER
    )

    request = PBResourceRequest(resources_bundle={"CPU": 1})

    # Utilization and Availability are equal (all perfect)
    # Priority should break the tie
    best_node, infeasible, remaining_nodes = ResourceDemandScheduler._sched_best_node(
        [request], [node_2, node_1], ResourceRequestSource.PENDING_DEMAND, {}, {}
    )

    assert best_node.node_type == node_type_1


def test_schedule_context_propagation():
    resources = {"CPU": 4}
    node_type = "gpu-node"

    config = NodeTypeConfig(
        name=node_type,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources,
        priority=7,
    )

    # Mock cloud availabilities
    cloud_availabilities = {node_type: 0.1}  # failure recency
    recoverable_availabilities = {node_type: 0.5}

    req = SchedulingRequest(
        node_type_configs={node_type: config},
        cloud_resource_availabilities=cloud_availabilities,
        recoverable_resource_availabilities=recoverable_availabilities,
        disable_launch_config_check=True,
    )

    ctx = ResourceDemandScheduler.ScheduleContext.from_schedule_request(req)

    # Check if a new node created from this context has the correct priority
    node_pools = [
        SchedulingNode.from_node_config(
            ctx.get_node_type_configs()[nt],
            status=SchedulingNodeStatus.TO_LAUNCH,
            node_kind=NodeKind.WORKER,
        )
        for nt, num_available in ctx.get_node_type_available().items()
    ]

    assert len(node_pools) == 1
    node = node_pools[0]
    assert node.priority == 7
    # Dynamic scores are in the context, not the node
    assert ctx.get_recoverable_resource_availabilities()[node_type] == 0.5
    assert ctx.get_cloud_resource_availabilities()[node_type] == 0.1


def test_scheduler_availability_over_priority():
    # High priority node is recovering (score 0.5)
    # Low priority node is available (score 1.0)
    resources = {"CPU": 4}
    node_type_1 = "high-priority"
    node_type_2 = "low-priority"

    config_1 = NodeTypeConfig(
        name=node_type_1,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources,
        priority=10,
    )
    config_2 = NodeTypeConfig(
        name=node_type_2,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources,
        priority=0,
    )

    node_1 = SchedulingNode.from_node_config(
        config_1, status=SchedulingNodeStatus.TO_LAUNCH, node_kind=NodeKind.WORKER
    )
    node_2 = SchedulingNode.from_node_config(
        config_2, status=SchedulingNodeStatus.TO_LAUNCH, node_kind=NodeKind.WORKER
    )

    request = PBResourceRequest(resources_bundle={"CPU": 1})

    # Recoverable Availability is higher for node_2, so it should be chosen despite lower priority
    best_node, infeasible, remaining_nodes = ResourceDemandScheduler._sched_best_node(
        [request],
        [node_1, node_2],
        ResourceRequestSource.PENDING_DEMAND,
        cloud_resource_availabilities={},
        recoverable_resource_availabilities={node_type_1: 0.5, node_type_2: 1.0},
    )

    assert best_node.node_type == node_type_2


def test_scheduler_failure_recency_tie_breaking():
    # Same priority, same recoverable availability (1.0)
    # One has an older failure than the other.
    resources = {"CPU": 4}
    node_type_1 = "older-failure"
    node_type_2 = "newer-failure"

    config_1 = NodeTypeConfig(
        name=node_type_1,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources,
        priority=5,
    )
    config_2 = NodeTypeConfig(
        name=node_type_2,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources,
        priority=5,
    )

    node_1 = SchedulingNode.from_node_config(
        config_1, status=SchedulingNodeStatus.TO_LAUNCH, node_kind=NodeKind.WORKER
    )
    node_2 = SchedulingNode.from_node_config(
        config_2, status=SchedulingNodeStatus.TO_LAUNCH, node_kind=NodeKind.WORKER
    )

    request = PBResourceRequest(resources_bundle={"CPU": 1})

    best_node, infeasible, remaining_nodes = ResourceDemandScheduler._sched_best_node(
        [request],
        [node_1, node_2],
        ResourceRequestSource.PENDING_DEMAND,
        cloud_resource_availabilities={node_type_1: 0.9, node_type_2: 0.1},
        recoverable_resource_availabilities={node_type_1: 1.0, node_type_2: 1.0},
    )

    assert best_node.node_type == node_type_1


def test_recovery_integration():
    monitor = CloudResourceMonitor()
    node_type_1 = "high-priority"
    node_type_2 = "low-priority"

    # Mock failure for node_1 (high priority)
    event = InstanceUpdateEvent(
        instance_type=node_type_1, new_instance_status=Instance.ALLOCATION_TIMEOUT
    )
    monitor.notify([event])

    # Score should be 0.0 for node_1 immediately
    scores = monitor.get_recoverable_resource_availabilities()
    assert scores[node_type_1] == 0.0

    # Setup scheduler structures
    resources = {"CPU": 4}
    config_1 = NodeTypeConfig(
        name=node_type_1,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources,
        priority=10,
    )
    config_2 = NodeTypeConfig(
        name=node_type_2,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources,
        priority=0,
    )

    node_1 = SchedulingNode.from_node_config(
        config_1, status=SchedulingNodeStatus.TO_LAUNCH, node_kind=NodeKind.WORKER
    )
    node_2 = SchedulingNode.from_node_config(
        config_2, status=SchedulingNodeStatus.TO_LAUNCH, node_kind=NodeKind.WORKER
    )

    request = PBResourceRequest(resources_bundle={"CPU": 1})

    # Pass scores from monitor to scheduler
    best_node, infeasible, remaining_nodes = ResourceDemandScheduler._sched_best_node(
        [request],
        [node_1, node_2],
        ResourceRequestSource.PENDING_DEMAND,
        cloud_resource_availabilities={},
        recoverable_resource_availabilities=scores,
    )

    # Node 2 should be chosen because Node 1 is recovering, despite Node 1 having higher priority
    assert best_node.node_type == node_type_2


def test_scheduler_utilization_over_priority():
    # Node 1: 4 CPUs, priority 10
    # Node 2: 2 CPUs, priority 0
    # Request: 2 CPUs
    # Node 2 should be selected because it fits perfectly (utilization score is higher),
    # even though Node 1 has higher priority.
    resources_1 = {"CPU": 4}
    resources_2 = {"CPU": 2}
    node_type_1 = "large-node"
    node_type_2 = "small-node"

    config_1 = NodeTypeConfig(
        name=node_type_1,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources_1,
        priority=10,
    )
    config_2 = NodeTypeConfig(
        name=node_type_2,
        min_worker_nodes=0,
        max_worker_nodes=10,
        resources=resources_2,
        priority=0,
    )

    node_1 = SchedulingNode.from_node_config(
        config_1, status=SchedulingNodeStatus.TO_LAUNCH, node_kind=NodeKind.WORKER
    )
    node_2 = SchedulingNode.from_node_config(
        config_2, status=SchedulingNodeStatus.TO_LAUNCH, node_kind=NodeKind.WORKER
    )

    request = PBResourceRequest(resources_bundle={"CPU": 2})

    best_node, infeasible, remaining_nodes = ResourceDemandScheduler._sched_best_node(
        [request],
        [node_1, node_2],
        ResourceRequestSource.PENDING_DEMAND,
        cloud_resource_availabilities={},
        recoverable_resource_availabilities={},
    )

    assert best_node.node_type == node_type_2


def test_allocation_failed_lowers_availability():
    monitor = CloudResourceMonitor()
    node_type = "spot-a"

    # Event without instance_type should be ignored.
    monitor.notify(
        [InstanceUpdateEvent(new_instance_status=Instance.ALLOCATION_FAILED)]
    )
    assert monitor.get_recoverable_resource_availabilities() == {}

    monitor.notify(
        [
            InstanceUpdateEvent(
                instance_type=node_type,
                new_instance_status=Instance.ALLOCATION_FAILED,
            )
        ]
    )
    scores = monitor.get_recoverable_resource_availabilities()
    assert scores[node_type] == 0.0

    monitor.notify(
        [
            InstanceUpdateEvent(
                instance_type=node_type,
                new_instance_status=Instance.RAY_RUNNING,
            )
        ]
    )
    assert monitor.get_recoverable_resource_availabilities() == {}


def test_reconcile_launch_failure_falls_back_to_other_node_type():
    from unittest.mock import MagicMock

    from ray._common.utils import binary_to_hex
    from ray.autoscaler.v2.instance_manager.config import InstanceReconcileConfig
    from ray.autoscaler.v2.instance_manager.instance_manager import InstanceManager
    from ray.autoscaler.v2.instance_manager.instance_storage import InstanceStorage
    from ray.autoscaler.v2.instance_manager.node_provider import (
        CloudInstance,
        LaunchNodeError,
    )
    from ray.autoscaler.v2.instance_manager.reconciler import Reconciler
    from ray.autoscaler.v2.instance_manager.storage import InMemoryStorage
    from ray.autoscaler.v2.tests.test_reconciler import MockAutoscalingConfig
    from ray.autoscaler.v2.tests.util import create_instance
    from ray.core.generated.autoscaler_pb2 import (
        ClusterResourceState,
        NodeState,
        NodeStatus,
        ResourceRequestByCount,
    )

    storage = InstanceStorage(cluster_id="test_fallback", storage=InMemoryStorage())
    monitor = CloudResourceMonitor()
    instance_manager = InstanceManager(
        instance_storage=storage,
        instance_status_update_subscribers=[monitor],
    )

    for inst in [
        create_instance(
            "head",
            status=Instance.RAY_RUNNING,
            cloud_instance_id="c-head",
            node_kind=NodeKind.HEAD,
            instance_type="head",
            ray_node_id=binary_to_hex(b"head"),
        ),
        create_instance(
            "w-spot-a",
            status=Instance.REQUESTED,
            instance_type="spot-a",
            launch_request_id="req-1",
            node_kind=NodeKind.WORKER,
        ),
    ]:
        ok, _ = storage.upsert_instance(inst)
        assert ok

    config = MockAutoscalingConfig(
        {
            "node_type_configs": {
                "head": NodeTypeConfig("head", 0, 1, resources={"CPU": 0}),
                "spot-a": NodeTypeConfig(
                    "spot-a", 0, 5, resources={"CPU": 4}, priority=10
                ),
                "spot-b": NodeTypeConfig(
                    "spot-b", 0, 5, resources={"CPU": 4}, priority=0
                ),
            },
            "max_num_worker_nodes": 5,
            "upscaling_speed": 1.0,
            "max_concurrent_launches": 10,
            "disable_launch_config_check": True,
            "instance_reconcile_config": InstanceReconcileConfig(),
        }
    )

    ray_state = ClusterResourceState(
        node_states=[
            NodeState(
                node_id=b"head",
                status=NodeStatus.RUNNING,
                instance_id="c-head",
                ray_node_type_name="head",
                total_resources={"CPU": 0},
                available_resources={"CPU": 0},
            )
        ],
        pending_resource_requests=[
            ResourceRequestByCount(
                request=PBResourceRequest(resources_bundle={"CPU": 4}), count=1
            )
        ],
    )

    cloud_instances = {
        "c-head": CloudInstance("c-head", "head", NodeKind.HEAD, True),
    }
    launch_errors = [
        LaunchNodeError(
            node_type="spot-a",
            count=1,
            request_id="req-1",
            timestamp_ns=1,
            details="InsufficientInstanceCapacity",
        )
    ]

    Reconciler.reconcile(
        instance_manager=instance_manager,
        scheduler=ResourceDemandScheduler(),
        cloud_provider=MagicMock(),
        cloud_resource_monitor=monitor,
        ray_cluster_resource_state=ray_state,
        non_terminated_cloud_instances=cloud_instances,
        cloud_provider_errors=launch_errors,
        ray_install_errors=[],
        autoscaling_config=config,
    )

    assert monitor.get_recoverable_resource_availabilities().get("spot-a") == 0.0

    instances, _ = storage.get_instances()
    assert instances["w-spot-a"].status == Instance.ALLOCATION_FAILED
    queued_or_requested = [
        inst
        for inst in instances.values()
        if inst.status in (Instance.QUEUED, Instance.REQUESTED)
    ]
    assert len(queued_or_requested) == 1
    assert queued_or_requested[0].instance_type == "spot-b"


if __name__ == "__main__":
    if os.environ.get("PARALLEL_CI"):
        sys.exit(pytest.main(["-n", "auto", "--boxed", "-vs", __file__]))
    else:
        sys.exit(pytest.main(["-sv", __file__]))
