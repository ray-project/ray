import copy
import itertools
import os
import random
import sys
import time
from contextlib import contextmanager

# coding: utf-8
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from unittest.mock import patch

import pytest

import ray
from ray.autoscaler.v2._gang_search import (
    _GangSearch,
    _has_domain_spare_capacity,
    _pinned_locality_domains,
)
from ray.autoscaler.v2.event_logger import AutoscalerEventLogger
from ray.autoscaler.v2.instance_manager.config import (
    AutoscalingConfig,
    WorkerReplicaConfig,
)
from ray.autoscaler.v2.instance_manager.instance_manager import InstanceManager
from ray.autoscaler.v2.instance_manager.instance_storage import InstanceStorage
from ray.autoscaler.v2.instance_manager.node_provider import CloudInstance
from ray.autoscaler.v2.instance_manager.reconciler import Reconciler
from ray.autoscaler.v2.instance_manager.replica_view import (
    ACTIVE_CID_STATUSES,
    TERMINAL_INSTANCE_STATUSES,
    MultiHostReplicaView,
)
from ray.autoscaler.v2.instance_manager.storage import InMemoryStorage
from ray.autoscaler.v2.instance_manager.subscribers.cloud_resource_monitor import (
    CloudResourceMonitor,
)
from ray.autoscaler.v2.scheduler import (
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
    BundleSelector,
    ClusterResourceConstraint,
    ClusterResourceState,
    GangResourceRequest,
    LocalityConstraint,
    LocalityRequirement,
    NodeState,
    NodeStatus,
    ResourceRequest,
    ResourceRequestByCount,
)
from ray.core.generated.common_pb2 import (
    LabelSelector,
    LabelSelectorConstraint,
    LabelSelectorOperator,
    PlacementStrategy,
)
from ray.core.generated.instance_manager_pb2 import (
    Instance,
    NodeKind,
    TerminationRequest,
)

ResourceMap = Dict[str, float]

logger.setLevel("DEBUG")

event_logger = AutoscalerEventLogger(MockEventLogger(logger))


def _synthetic_replica_view(
    node_type_configs: Dict[NodeType, NodeTypeConfig],
    instances: Sequence[AutoscalerInstance],
) -> Optional[MultiHostReplicaView]:
    """Build a `MultiHostReplicaView` from standalone test `AutoscalerInstance`s,
    matching `Reconciler._scale_cluster` for direct `ResourceDemandScheduler` tests."""
    replica_sizes = {
        nt: cfg.workers_per_replica
        for nt, cfg in node_type_configs.items()
        if cfg.is_multi_worker_replica
    }
    if not replica_sizes or not instances:
        return None
    active_nt_cids = {
        (inst.im_instance.instance_type, inst.im_instance.cloud_instance_id)
        for inst in instances
        if inst.im_instance is not None
        and inst.im_instance.node_kind != NodeKind.HEAD
        and inst.im_instance.instance_type in replica_sizes
        and inst.im_instance.cloud_instance_id
        and inst.im_instance.status in ACTIVE_CID_STATUSES
    }
    active_nt_rids = {
        (inst.im_instance.instance_type, inst.cloud_instance_replica_id)
        for inst in instances
        if inst.im_instance is not None
        and inst.im_instance.node_kind != NodeKind.HEAD
        and inst.im_instance.instance_type in replica_sizes
        and inst.im_instance.status not in TERMINAL_INSTANCE_STATUSES
        and inst.cloud_instance_replica_id
    }
    im_instances = []
    cloud_instances = {}
    for inst in instances:
        im = inst.im_instance
        if im is None:
            continue
        im_instances.append(im)
        cid = inst.cloud_instance_id or im.cloud_instance_id
        if (
            not cid
            or im.node_kind == NodeKind.HEAD
            or im.instance_type not in replica_sizes
        ):
            continue
        prov_rid = inst.cloud_instance_replica_id or None
        if im.status not in TERMINAL_INSTANCE_STATUSES or (
            prov_rid is not None
            and (im.instance_type, prov_rid) in active_nt_rids
            and (im.instance_type, cid) not in active_nt_cids
        ):
            existing = cloud_instances.get(cid)
            if (
                existing is None
                or im.status not in TERMINAL_INSTANCE_STATUSES
                or (existing.replica_id is None and prov_rid is not None)
            ):
                cloud_instances[cid] = CloudInstance(
                    cloud_instance_id=cid,
                    node_type=im.instance_type,
                    node_kind=im.node_kind,
                    is_running=True,
                    replica_id=prov_rid,
                )
    return MultiHostReplicaView.build(im_instances, cloud_instances, replica_sizes)


def sched_request(
    node_type_configs: Dict[NodeType, NodeTypeConfig],
    max_num_nodes: Optional[int] = None,
    resource_requests: Optional[List[ResourceRequest]] = None,
    gang_resource_requests: Optional[List[List[ResourceRequest]]] = None,
    cluster_resource_constraints: Optional[List[ResourceRequest]] = None,
    instances: Optional[List[AutoscalerInstance]] = None,
    idle_timeout_s: Optional[float] = None,
    pending_idle_timeout_s: Optional[float] = None,
    disable_launch_config_check: Optional[bool] = False,
    ippr_specs: Optional[IPPRSpecs] = None,
    ippr_statuses: Optional[Dict[str, IPPRStatus]] = None,
    cloud_resource_availabilities: Optional[Dict[NodeType, float]] = None,
) -> SchedulingRequest:

    if resource_requests is None:
        resource_requests = []
    if gang_resource_requests is None:
        gang_resource_requests = []
    if cluster_resource_constraints is None:
        cluster_resource_constraints = []
    if instances is None:
        instances = []
    if ippr_statuses is None:
        ippr_statuses = {}
    if cloud_resource_availabilities is None:
        cloud_resource_availabilities = {}

    return SchedulingRequest(
        resource_requests=ResourceRequestUtil.group_by_count(resource_requests),
        gang_resource_requests=[
            GangResourceRequest(requests=reqs) for reqs in gang_resource_requests
        ],
        cluster_resource_constraints=(
            [
                ClusterResourceConstraint(
                    resource_requests=ResourceRequestUtil.group_by_count(
                        cluster_resource_constraints
                    )
                )
            ]
            if cluster_resource_constraints
            else []
        ),
        current_instances=instances,
        node_type_configs=node_type_configs,
        max_num_nodes=max_num_nodes,
        idle_timeout_s=idle_timeout_s,
        pending_idle_timeout_s=pending_idle_timeout_s,
        disable_launch_config_check=disable_launch_config_check,
        ippr_specs=ippr_specs,
        ippr_statuses=ippr_statuses,
        cloud_resource_availabilities=cloud_resource_availabilities,
        replica_view=_synthetic_replica_view(node_type_configs, instances),
    )


def _launch_and_terminate(
    reply: SchedulingReply,
) -> Tuple[Dict[NodeType, int], List[str]]:
    actual_to_launch = {req.instance_type: req.count for req in reply.to_launch}
    actual_to_terminate = [
        (req.instance_id, req.ray_node_id, req.cause) for req in reply.to_terminate
    ]

    return actual_to_launch, actual_to_terminate


def schedule(
    node_type_configs: Dict[NodeType, NodeTypeConfig],
    current_nodes_available_count: Dict,
    resource_requests: List[Dict],
    anti_affinity: bool = False,
    max_nodes: Optional[int] = None,
    cloud_resource_availabilities: Optional[Dict[NodeType, float]] = None,
) -> SchedulingReply:

    ANTI_AFFINITY = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY
    instances: List[AutoscalerInstance] = []
    for node_type, count in current_nodes_available_count.items():
        for i in range(count):
            instances.append(
                make_autoscaler_instance(
                    im_instance=Instance(
                        instance_type=node_type,
                        status=Instance.RAY_RUNNING,
                        instance_id=f"{node_type}-{i}",
                        node_id=f"r{i}{node_type}",
                    ),
                    ray_node=NodeState(
                        node_id=f"r{i}{node_type}".encode("utf-8"),
                        ray_node_type_name=node_type,
                        available_resources=node_type_configs[node_type].resources,
                        total_resources=node_type_configs[node_type].resources,
                        idle_duration_ms=0,
                        status=NodeStatus.RUNNING,
                    ),
                    cloud_instance_id=f"c-{node_type}-{i}",
                )
            )

    if anti_affinity:
        gang_requests = [
            [
                ResourceRequestUtil.make(r, [(ANTI_AFFINITY, "af", "af")])
                for r in resource_requests
            ]
        ]
        request = sched_request(
            node_type_configs=node_type_configs,
            gang_resource_requests=gang_requests,
            max_num_nodes=max_nodes,
            instances=instances,
            cloud_resource_availabilities=cloud_resource_availabilities,
        )
    else:
        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=[ResourceRequestUtil.make(r) for r in resource_requests],
            instances=instances,
            max_num_nodes=max_nodes,
            cloud_resource_availabilities=cloud_resource_availabilities,
        )
    return ResourceDemandScheduler(event_logger).schedule(request)


class TestSchedulingNode:
    @staticmethod
    def test_is_schedulable():
        instance = make_autoscaler_instance(im_instance=None)
        assert SchedulingNode.is_schedulable(instance) is False

        all_im_status = set(Instance.InstanceStatus.values())
        positive_statuses = {
            Instance.QUEUED,
            Instance.REQUESTED,
            Instance.ALLOCATED,
            Instance.RAY_INSTALLING,
            Instance.RAY_RUNNING,
            Instance.RAY_STOP_REQUESTED,
        }
        negative_statues = {
            Instance.UNKNOWN,
            Instance.RAY_STOPPING,
            Instance.RAY_STOPPED,
            Instance.TERMINATING,
            Instance.TERMINATED,
            Instance.ALLOCATION_FAILED,
            Instance.RAY_INSTALL_FAILED,
            Instance.TERMINATION_FAILED,
            Instance.ALLOCATION_TIMEOUT,
        }
        for status in all_im_status:
            instance = make_autoscaler_instance(
                im_instance=Instance(instance_type="type_1", status=status)
            )

            if status in positive_statuses:
                assert SchedulingNode.is_schedulable(instance) is True
            elif status in negative_statues:
                assert SchedulingNode.is_schedulable(instance) is False
            else:
                assert False, f"Unknown status {status}"

    @staticmethod
    @pytest.mark.parametrize(
        "disable_launch_config_check", [True, False], ids=["disabled", "enabled"]
    )
    def test_new_node(disable_launch_config_check):
        # Assert none IM instance.
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 1},
                min_worker_nodes=0,
                max_worker_nodes=10,
                labels={"foo": "foo"},
            ),
        }
        instance = make_autoscaler_instance(im_instance=None)
        assert (
            SchedulingNode.new(instance, node_type_configs, disable_launch_config_check)
            is None
        )

        # A running ray node
        instance = make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_1",
                available_resources={"CPU": 0},
                total_resources={"CPU": 1},
                node_id=b"r1",
                dynamic_labels={"foo": "bar"},
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                instance_id="1",
                node_id="r1",
            ),
        )
        node = SchedulingNode.new(
            instance, node_type_configs, disable_launch_config_check
        )
        assert node is not None
        assert node.node_type == "type_1"
        assert node.status == SchedulingNodeStatus.SCHEDULABLE
        assert node.ray_node_id == "r1"
        assert node.im_instance_id == "1"
        assert node.available_resources_for_sched == {
            ResourceRequestSource.PENDING_DEMAND: {"CPU": 0},
            ResourceRequestSource.CLUSTER_RESOURCE_CONSTRAINT: {"CPU": 1},
        }
        assert node.total_resources == {"CPU": 1}
        assert node.labels == {"foo": "bar"}

        # A outdated node.
        instance = make_autoscaler_instance(
            im_instance=Instance(
                instance_type="type_no_longer_exists",
                status=Instance.REQUESTED,
                instance_id="1",
            ),
        )
        node = SchedulingNode.new(
            instance, node_type_configs, disable_launch_config_check
        )
        if not disable_launch_config_check:
            assert node is not None
            assert node.node_type == "type_no_longer_exists"
            assert node.status == SchedulingNodeStatus.TO_TERMINATE
            assert node.termination_request is not None
            assert node.termination_request.cause == TerminationRequest.Cause.OUTDATED
        else:
            assert node is None

        # A pending ray node
        instance = make_autoscaler_instance(
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.REQUESTED,
                instance_id="1",
            )
        )
        node = SchedulingNode.new(
            instance, node_type_configs, disable_launch_config_check
        )
        assert node is not None
        assert node.node_type == "type_1"
        assert node.status == SchedulingNodeStatus.SCHEDULABLE
        assert node.available_resources_for_sched == {
            ResourceRequestSource.PENDING_DEMAND: {"CPU": 1},
            ResourceRequestSource.CLUSTER_RESOURCE_CONSTRAINT: {"CPU": 1},
        }
        assert node.total_resources == {"CPU": 1}
        assert node.labels == {"foo": "foo"}

    @staticmethod
    def test_new_running_instance_without_ray_node_returns_none():
        # Regression test: a RAY_RUNNING instance whose ray_node is missing in
        # GCS used to crash SchedulingNode.new with an AssertionError. The
        # defensive guard returns None instead.
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 1},
                min_worker_nodes=0,
                max_worker_nodes=10,
            ),
        }
        instance = make_autoscaler_instance(
            ray_node=None,
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                instance_id="i-stale",
                node_id="r-gone",
            ),
        )
        node = SchedulingNode.new(
            instance,
            node_type_configs,
            disable_launch_config_check=False,
        )
        assert node is None

    @staticmethod
    def test_new_head_node():
        # An allocated head node.
        node_type_configs = {
            "head": NodeTypeConfig(
                name="head",
                resources={"CPU": 1},
                min_worker_nodes=0,
                max_worker_nodes=1,
            ),
        }
        instance = make_autoscaler_instance(
            im_instance=Instance(
                instance_type="head",
                status=Instance.ALLOCATED,
                instance_id="1",
                node_kind=NodeKind.HEAD,
            )
        )
        node = SchedulingNode.new(
            instance, node_type_configs, disable_launch_config_check=False
        )
        assert node is not None
        # It's important to check if the node is a head node
        assert node.node_kind == NodeKind.HEAD
        assert node.status == SchedulingNodeStatus.SCHEDULABLE

        # An running head node.
        instance = make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="head",
                available_resources={"CPU": 0},
                total_resources={"CPU": 1},
                node_id=b"r1",
            ),
            im_instance=Instance(
                instance_type="head",
                status=Instance.RAY_RUNNING,
                instance_id="1",
                node_id="r1",
                node_kind=NodeKind.HEAD,
            ),
        )
        node = SchedulingNode.new(
            instance, node_type_configs, disable_launch_config_check=False
        )
        assert node is not None
        assert node.node_kind == NodeKind.HEAD
        assert node.status == SchedulingNodeStatus.SCHEDULABLE


def test_min_worker_nodes():
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=1,
            max_worker_nodes=10,
        ),
        "type_2": NodeTypeConfig(
            name="type_2",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "type_3": NodeTypeConfig(
            name="type_3",
            resources={"CPU": 1},
            min_worker_nodes=2,
            max_worker_nodes=10,
        ),
    }
    # With empty cluster
    request = sched_request(
        node_type_configs=node_type_configs,
    )

    reply = scheduler.schedule(request)

    expected_to_launch = {"type_1": 1, "type_3": 2}
    reply = scheduler.schedule(request)
    actual_to_launch, _ = _launch_and_terminate(reply)
    assert sorted(actual_to_launch) == sorted(expected_to_launch)

    # With existing ray nodes
    request = sched_request(
        node_type_configs=node_type_configs,
        instances=[
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type="type_1", status=Instance.RAY_RUNNING
                ),
                ray_node=NodeState(ray_node_type_name="type_1"),
            ),
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type="type_1", status=Instance.RAY_RUNNING
                ),
                ray_node=NodeState(ray_node_type_name="type_1"),
            ),
        ],
    )

    expected_to_launch = {"type_3": 2}
    reply = scheduler.schedule(request)
    actual_to_launch, _ = _launch_and_terminate(reply)
    assert actual_to_launch == expected_to_launch

    # With existing instances pending.
    request = sched_request(
        node_type_configs=node_type_configs,
        instances=[
            make_autoscaler_instance(
                im_instance=Instance(instance_type="type_1", status=Instance.REQUESTED)
            ),
            make_autoscaler_instance(
                im_instance=Instance(instance_type="type_1", status=Instance.ALLOCATED)
            ),
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type="type_no_longer_exists",
                    status=Instance.REQUESTED,
                    instance_id="0",
                )
            ),
        ],
    )
    expected_to_launch = {"type_3": 2}
    reply = scheduler.schedule(request)
    actual_to_launch, _ = _launch_and_terminate(reply)
    assert actual_to_launch == expected_to_launch


def test_max_workers_head_node_type():
    scheduler = ResourceDemandScheduler()
    node_type_configs = {
        "head_type": NodeTypeConfig(
            name="head_type",
            resources={},
            min_worker_nodes=0,
            max_worker_nodes=2,
        )
    }
    instances = [
        # A head node
        make_autoscaler_instance(
            im_instance=Instance(
                instance_type="head_type",
                status=Instance.ALLOCATED,
                instance_id="0",
                node_kind=NodeKind.HEAD,
            ),
        ),
        # A worker node
        make_autoscaler_instance(
            im_instance=Instance(
                instance_type="head_type",
                status=Instance.ALLOCATED,
                instance_id="1",
                node_kind=NodeKind.WORKER,
            ),
        ),
        # A worker node
        make_autoscaler_instance(
            im_instance=Instance(
                instance_type="head_type",
                status=Instance.ALLOCATED,
                instance_id="2",
                node_kind=NodeKind.WORKER,
            ),
        ),
    ]

    request = sched_request(node_type_configs=node_type_configs, instances=instances)
    reply = scheduler.schedule(request)
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert len(actual_to_terminate) == 1
    assert actual_to_terminate[0][0] in ["1", "2"]
    assert actual_to_terminate[0][2] == TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE


def test_max_workers_per_type():
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=2,
            max_worker_nodes=2,
        ),
    }

    request = sched_request(
        node_type_configs=node_type_configs,
    )

    reply = scheduler.schedule(request)

    expected_to_terminate = []
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert sorted(actual_to_terminate) == sorted(expected_to_terminate)

    instances = [
        make_autoscaler_instance(
            im_instance=Instance(
                instance_type="type_1", status=Instance.ALLOCATED, instance_id="0"
            ),
        ),
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_1",
                available_resources={"CPU": 1},
                total_resources={"CPU": 1},
                node_id=b"r1",
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                instance_id="1",
                node_id="r1",
            ),
        ),
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_1",
                available_resources={"CPU": 0.5},
                total_resources={"CPU": 1},
                node_id=b"r2",
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                instance_id="2",
                node_id="r2",
            ),
        ),
    ]

    # 3 running instances with max of 2 allowed for type 1.
    request = sched_request(
        node_type_configs=node_type_configs,
        instances=instances,
    )

    reply = scheduler.schedule(request)
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert actual_to_terminate == [
        ("0", "", TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE)
    ]

    # 3 running instances with max of 1 allowed for type 1.
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
    }

    request = sched_request(
        node_type_configs=node_type_configs,
        instances=instances,
    )

    reply = scheduler.schedule(request)
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert sorted(actual_to_terminate) == sorted(
        [
            ("0", "", TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE),
            # Lower resource util.
            (
                "1",
                "r1",
                TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
            ),
        ]
    )


def test_terminate_max_allocated_workers_per_type():
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=2,
        ),
    }

    request = sched_request(
        node_type_configs=node_type_configs,
    )

    reply = scheduler.schedule(request)

    # No instances created, no-op.
    expected_to_terminate = []
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert sorted(actual_to_terminate) == sorted(expected_to_terminate)

    instances = [
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_0",
                available_resources={"CPU": 1},
                total_resources={"CPU": 1},
                node_id=b"r0",
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.ALLOCATED,
                instance_id="0",
                node_id="r0",
            ),
        ),
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_1",
                available_resources={"CPU": 1},
                total_resources={"CPU": 1},
                node_id=b"r1",
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.ALLOCATED,
                instance_id="1",
                node_id="r1",
            ),
        ),
    ]

    # 2 nodes in allocated state with max of 2 allowed for type 1.
    # Scheduler should leave all of the allocated instances.
    request = sched_request(
        node_type_configs=node_type_configs,
        instances=instances,
    )

    reply = scheduler.schedule(request)
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert actual_to_terminate == []

    # Max nodes is now 0 for type 1, scheduler should terminate
    # both allocated instances to conform with max num nodes per type.
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=0,
        ),
    }

    request = sched_request(
        node_type_configs=node_type_configs,
        instances=instances,
    )

    reply = scheduler.schedule(request)
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert sorted(actual_to_terminate) == sorted(
        [
            (
                "0",
                "",
                TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
            ),  # allocated instance
            ("1", "", TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE),
        ]
    )


def test_max_num_nodes():
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=2,
        ),
        "type_2": NodeTypeConfig(
            name="type_2",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=2,
        ),
    }

    request = sched_request(
        node_type_configs=node_type_configs,
        max_num_nodes=1,
    )

    reply = scheduler.schedule(request)

    expected_to_terminate = []
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert sorted(actual_to_terminate) == sorted(expected_to_terminate)

    instances = [
        make_autoscaler_instance(
            im_instance=Instance(
                instance_type="type_1", status=Instance.ALLOCATED, instance_id="0"
            ),
        ),
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_1",
                available_resources={"CPU": 1},
                total_resources={"CPU": 1},
                node_id=b"r1",
                idle_duration_ms=10,
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                instance_id="1",
                node_id="r1",
            ),
        ),
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_2",
                available_resources={"CPU": 0.5},
                total_resources={"CPU": 1},
                node_id=b"r2",
            ),
            im_instance=Instance(
                instance_type="type_2",
                status=Instance.RAY_RUNNING,
                instance_id="2",
                node_id="r2",
            ),
        ),
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_2",
                available_resources={"CPU": 0.0},
                total_resources={"CPU": 1},
                node_id=b"r3",
            ),
            im_instance=Instance(
                instance_type="type_2",
                status=Instance.RAY_RUNNING,
                instance_id="3",
                node_id="r3",
            ),
        ),
    ]

    # 4 running with 4 max => no termination
    request = sched_request(
        node_type_configs=node_type_configs,
        instances=instances,
        max_num_nodes=4,
    )

    reply = scheduler.schedule(request)
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert actual_to_terminate == []

    # 4 running with 3 max => terminate 1
    request = sched_request(
        node_type_configs=node_type_configs,
        instances=instances,
        max_num_nodes=3,
    )

    reply = scheduler.schedule(request)
    _, actual_to_terminate = _launch_and_terminate(reply)
    # Terminate one non-ray running first.
    assert actual_to_terminate == [("0", "", TerminationRequest.Cause.MAX_NUM_NODES)]

    # 4 running with 2 max => terminate 2
    request = sched_request(
        node_type_configs=node_type_configs,
        instances=instances,
        max_num_nodes=2,
    )
    reply = scheduler.schedule(request)
    _, actual_to_terminate = _launch_and_terminate(reply)
    # Terminate one non-ray running first.
    assert sorted(actual_to_terminate) == sorted(
        [
            ("0", "", TerminationRequest.Cause.MAX_NUM_NODES),  # non-ray running
            ("1", "r1", TerminationRequest.Cause.MAX_NUM_NODES),  # idle
        ]
    )

    # 4 running with 1 max => terminate 3
    request = sched_request(
        node_type_configs=node_type_configs,
        instances=instances,
        max_num_nodes=1,
    )
    reply = scheduler.schedule(request)
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert sorted(actual_to_terminate) == sorted(
        [
            ("0", "", TerminationRequest.Cause.MAX_NUM_NODES),  # non-ray running
            ("1", "r1", TerminationRequest.Cause.MAX_NUM_NODES),  # idle
            ("2", "r2", TerminationRequest.Cause.MAX_NUM_NODES),  # less resource util
        ]
    )

    # Combine max_num_nodes with max_num_nodes_per_type
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=2,
        ),
        "type_2": NodeTypeConfig(
            name="type_2",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=0,
        ),
    }

    request = sched_request(
        node_type_configs=node_type_configs,
        instances=instances,
        max_num_nodes=1,
    )
    reply = scheduler.schedule(request)
    _, actual_to_terminate = _launch_and_terminate(reply)
    assert sorted(actual_to_terminate) == sorted(
        [
            ("0", "", TerminationRequest.Cause.MAX_NUM_NODES),  # non-ray running
            ("2", "r2", TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE),  # type-2
            ("3", "r3", TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE),  # type-2
        ]
    )


def test_single_resources():
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    # Request 1 CPU should start a node.
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})],
    )
    reply = scheduler.schedule(request)
    to_lauch, _ = _launch_and_terminate(reply)
    assert sorted(to_lauch) == sorted({"type_1": 1})

    # Request multiple CPUs should start multiple nodes
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})] * 3,
    )
    reply = scheduler.schedule(request)
    to_lauch, _ = _launch_and_terminate(reply)
    assert sorted(to_lauch) == sorted({"type_1": 3})

    # Request resources with already existing nodes should not launch new nodes.
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})],
        instances=[
            make_autoscaler_instance(
                ray_node=NodeState(
                    ray_node_type_name="type_1",
                    available_resources={"CPU": 1},
                    total_resources={"CPU": 1},
                    node_id=b"r1",
                ),
                im_instance=Instance(
                    instance_type="type_1",
                    status=Instance.RAY_RUNNING,
                    instance_id="1",
                    node_id="r1",
                ),
            ),
        ],
    )
    reply = scheduler.schedule(request)
    to_lauch, _ = _launch_and_terminate(reply)
    assert sorted(to_lauch) == sorted({})

    # Request resources with already existing nodes not sufficient should launch
    # new nodes.
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})],
        instances=[
            make_autoscaler_instance(
                ray_node=NodeState(
                    ray_node_type_name="type_1",
                    available_resources={"CPU": 0.9},
                    total_resources={"CPU": 1},
                    node_id=b"r1",
                ),
                im_instance=Instance(
                    instance_type="type_1",
                    status=Instance.RAY_RUNNING,
                    instance_id="1",
                    node_id="r1",
                ),
            ),
        ],
    )
    reply = scheduler.schedule(request)
    to_lauch, _ = _launch_and_terminate(reply)
    assert sorted(to_lauch) == sorted({"type_1": 1})

    # Request resources with already pending nodes should NOT launch new nodes
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})],
        instances=[
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type="type_1", status=Instance.REQUESTED, instance_id="0"
                ),
            ),
        ],
    )
    reply = scheduler.schedule(request)
    to_lauch, _ = _launch_and_terminate(reply)
    assert sorted(to_lauch) == sorted({})


def test_implicit_resources():
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }
    implicit_resource = ray._raylet.IMPLICIT_RESOURCE_PREFIX + "a"

    # implicit resources should scale up clusters.
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({implicit_resource: 1})],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_1": 1})

    # implicit resources should be satisfied by existing node.
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[
            ResourceRequestUtil.make({implicit_resource: 1}),
            ResourceRequestUtil.make({"CPU": 1}),
        ],
        instances=[
            make_autoscaler_instance(
                ray_node=NodeState(
                    ray_node_type_name="type_1",
                    available_resources={"CPU": 1},
                    total_resources={"CPU": 1},
                    node_id=b"r1",
                ),
                im_instance=Instance(
                    instance_type="type_1",
                    status=Instance.RAY_RUNNING,
                    instance_id="1",
                    node_id="r1",
                ),
            ),
        ],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert to_launch == {}


def test_max_worker_num_enforce_with_resource_requests():
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }
    max_num_nodes = 2

    # Request 10 CPUs should start at most 2 nodes.
    request = sched_request(
        node_type_configs=node_type_configs,
        max_num_nodes=max_num_nodes,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})] * 3,
        instances=[
            make_autoscaler_instance(
                ray_node=NodeState(
                    ray_node_type_name="type_1",
                    available_resources={"CPU": 1},
                    total_resources={"CPU": 1},
                    node_id=b"r1",
                ),
                im_instance=Instance(
                    instance_type="type_1",
                    status=Instance.RAY_RUNNING,
                    instance_id="1",
                    node_id="r1",
                ),
            ),
        ],
    )
    reply = scheduler.schedule(request)
    to_lauch, _ = _launch_and_terminate(reply)
    assert sorted(to_lauch) == sorted({"type_1": 1})


def test_multi_requests_fittable():
    """
    Test multiple requests can be fit into a single node.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1, "GPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
        "type_2": NodeTypeConfig(
            name="type_2",
            resources={"CPU": 3},
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
    }

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1, "GPU": 1}),
        ],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_1": 1, "type_2": 1})
    assert reply.infeasible_resource_requests == []

    # Change the ordering of requests should not affect the result.
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[
            ResourceRequestUtil.make({"CPU": 1, "GPU": 1}),
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1}),
        ],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_1": 1, "type_2": 1})
    assert reply.infeasible_resource_requests == []

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[
            ResourceRequestUtil.make({"CPU": 2}),
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 0.5, "GPU": 0.5}),
            ResourceRequestUtil.make({"CPU": 0.5, "GPU": 0.5}),
        ],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_1": 1, "type_2": 1})
    assert reply.infeasible_resource_requests == []

    # However, if we already have fragmentation. We should not be able
    # to fit more requests.
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1, "GPU": 1}),
        ],
        instances=[
            make_autoscaler_instance(
                ray_node=NodeState(
                    ray_node_type_name="type_1",
                    available_resources={"CPU": 0, "GPU": 1},
                    total_resources={"CPU": 1, "GPU": 1},
                    node_id=b"r1",
                ),
                im_instance=Instance(
                    instance_type="type_1",
                    status=Instance.RAY_RUNNING,
                    instance_id="1",
                    node_id="r1",
                ),
            ),
        ],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_2": 1})
    assert len(reply.infeasible_resource_requests) == 1


def test_multi_node_types_score():
    """
    Test that when multiple node types are possible, choose the best scoring ones:
    1. The number of resources utilized.
    2. The amount of utilization.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_large": NodeTypeConfig(
            name="type_large",
            resources={"CPU": 10},  # Large machines
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
        "type_small": NodeTypeConfig(
            name="type_small",
            resources={"CPU": 5},
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
        "type_gpu": NodeTypeConfig(
            name="type_gpu",
            resources={"CPU": 2, "GPU": 2},
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
    }

    # Request 1 CPU should just start the small machine and not the GPU machine
    # since it has more types of resources.
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_small": 1})

    # type_small should be preferred over type_large.
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 2})],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_small": 1})


def test_multi_node_types_score_with_gpu(monkeypatch):
    """
    Test that when multiple node types are possible, choose the best scoring ones:
    - The GPU scoring.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_gpu": NodeTypeConfig(
            name="type_gpu",
            resources={"CPU": 1, "GPU": 2},
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
        "type_multi": NodeTypeConfig(
            name="type_multi",
            resources={"CPU": 2, "XXX": 2},  # Some random resource.
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
    }
    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_multi": 1})

    with monkeypatch.context() as m:
        m.setattr(ray.autoscaler.v2.scheduler, "AUTOSCALER_CONSERVE_GPU_NODES", 0)
        # type_multi should now be preferred over type_gpu.
        reply = scheduler.schedule(request)
        to_launch, _ = _launch_and_terminate(reply)
        assert sorted(to_launch) == sorted({"type_gpu": 1})


def test_resource_constrains():
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_cpu": NodeTypeConfig(
            name="type_cpu",
            resources={"CPU": 1},
            min_worker_nodes=1,
            max_worker_nodes=5,
        ),
        "type_gpu": NodeTypeConfig(
            name="type_gpu",
            resources={"CPU": 1, "GPU": 2},
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
    }

    # Resource constraints should not launch extra with min_nodes
    request = sched_request(
        node_type_configs=node_type_configs,
        cluster_resource_constraints=[
            ResourceRequestUtil.make({"CPU": 1}),
        ],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_cpu": 1})

    # Constraints should launch extra nodes.
    request = sched_request(
        node_type_configs=node_type_configs,
        cluster_resource_constraints=[
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"GPU": 1}),
        ],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_cpu": 1, "type_gpu": 1})

    # Resource constraints should not launch extra with max_nodes
    # fails to atomically ensure constraints.
    request = sched_request(
        node_type_configs=node_type_configs,
        cluster_resource_constraints=[
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"GPU": 2}),
            ResourceRequestUtil.make({"GPU": 2}),
        ],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted({"type_cpu": 1})
    assert len(reply.infeasible_cluster_resource_constraints) == 1


@pytest.mark.parametrize(
    "disable_launch_config_check", [True, False], ids=["disabled", "enabled"]
)
def test_outdated_nodes(disable_launch_config_check):
    """
    Test that nodes with outdated node configs are terminated.
    """
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_cpu": NodeTypeConfig(
            name="type_cpu",
            resources={"CPU": 1},
            min_worker_nodes=2,
            max_worker_nodes=5,
            launch_config_hash="hash1",
        ),
        "head_node": NodeTypeConfig(
            name="head_node",
            resources={"CPU": 0},
            launch_config_hash="hash2",
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
    }

    request = sched_request(
        node_type_configs=node_type_configs,
        disable_launch_config_check=disable_launch_config_check,
        instances=[
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type="type_cpu",
                    status=Instance.RAY_RUNNING,
                    launch_config_hash="hash2",
                    instance_id="i-1",
                    node_id="r-1",
                ),
                ray_node=NodeState(
                    ray_node_type_name="type_cpu",
                    available_resources={"CPU": 1},
                    total_resources={"CPU": 1},
                    node_id=b"r-1",
                ),
                cloud_instance_id="c-1",
            ),
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type="type_cpu",
                    status=Instance.RAY_RUNNING,
                    launch_config_hash="hash1",  # matched
                    instance_id="i-2",
                    node_id="r-2",
                ),
                ray_node=NodeState(
                    ray_node_type_name="type_cpu",
                    available_resources={"CPU": 1},
                    total_resources={"CPU": 1},
                    node_id=b"r-2",
                ),
                cloud_instance_id="c-2",
            ),
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type="head_node",
                    status=Instance.RAY_RUNNING,
                    launch_config_hash="hash1",  # mismatched -> but don't terminate
                    instance_id="i-3",
                    node_kind=NodeKind.HEAD,
                    node_id="r-3",
                ),
                ray_node=NodeState(
                    ray_node_type_name="head_node",
                    available_resources={"CPU": 0},
                    total_resources={"CPU": 0},
                    node_id=b"r-3",
                ),
                cloud_instance_id="c-3",
            ),
        ],
    )

    reply = scheduler.schedule(request)
    to_launch, to_terminate = _launch_and_terminate(reply)
    if not disable_launch_config_check:
        assert to_terminate == [("i-1", "r-1", TerminationRequest.Cause.OUTDATED)]
        assert to_launch == {"type_cpu": 1}  # Launch 1 to replace the outdated node.
    else:
        assert to_terminate == []
        assert to_launch == {}


@pytest.mark.parametrize("idle_timeout_s", [1, 2, 10])
@pytest.mark.parametrize("has_resource_constraints", [True, False])
@pytest.mark.parametrize("has_resource_requests", [True, False])
@pytest.mark.parametrize("has_gang_resource_requests", [True, False])
def test_idle_termination(
    idle_timeout_s,
    has_resource_constraints,
    has_resource_requests,
    has_gang_resource_requests,
):
    """
    Test that idle nodes are terminated.
    """
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_cpu": NodeTypeConfig(
            name="type_cpu",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=5,
            launch_config_hash="hash1",
        ),
        "head_node": NodeTypeConfig(
            name="head_node",
            resources={"CPU": 0},
            launch_config_hash="hash2",
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
    }

    idle_time_s = 5
    constraints = []
    if has_resource_constraints:
        constraints = [ResourceRequestUtil.make({"CPU": 1})] * 2

    resource_requests = []
    if has_resource_requests:
        resource_requests = [ResourceRequestUtil.make({"CPU": 1})] * 2

    ANTI_AFFINITY = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY
    gang_resource_requests = []
    if has_gang_resource_requests:
        gang_resource_requests = [
            [  # This is a strict spread placement group that requires 2 nodes.
                ResourceRequestUtil.make({"CPU": 1}, [(ANTI_AFFINITY, "pg", "")]),
                ResourceRequestUtil.make({"CPU": 1}, [(ANTI_AFFINITY, "pg", "")]),
            ]
        ]

    request = sched_request(
        node_type_configs=node_type_configs,
        instances=[
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type="type_cpu",
                    status=Instance.RAY_RUNNING,
                    launch_config_hash="hash1",
                    instance_id="i-1",
                    node_id="r-1",
                ),
                ray_node=NodeState(
                    node_id=b"r-1",
                    ray_node_type_name="type_cpu",
                    available_resources={"CPU": 0},
                    total_resources={"CPU": 1},
                    idle_duration_ms=0,  # Non idle
                    status=NodeStatus.RUNNING,
                ),
                cloud_instance_id="c-1",
            ),
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_id="i-2",
                    instance_type="type_cpu",
                    status=Instance.RAY_RUNNING,
                    launch_config_hash="hash1",
                    node_id="r-2",
                ),
                ray_node=NodeState(
                    ray_node_type_name="type_cpu",
                    node_id=b"r-2",
                    available_resources={"CPU": 1},
                    total_resources={"CPU": 1},
                    idle_duration_ms=idle_time_s * 1000,
                    status=NodeStatus.IDLE,
                ),
                cloud_instance_id="c-2",
            ),
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_id="i-3",
                    instance_type="head_node",
                    status=Instance.RAY_RUNNING,
                    launch_config_hash="hash2",
                    node_kind=NodeKind.HEAD,
                    node_id="r-3",
                ),
                ray_node=NodeState(
                    ray_node_type_name="head_node",
                    node_id=b"r-3",
                    available_resources={"CPU": 0},
                    total_resources={"CPU": 0},
                    idle_duration_ms=999 * 1000,  # idle
                    status=NodeStatus.IDLE,
                ),
                cloud_instance_id="c-3",
            ),
        ],
        idle_timeout_s=idle_timeout_s,
        cluster_resource_constraints=constraints,
        resource_requests=resource_requests,
        gang_resource_requests=gang_resource_requests,
    )

    reply = scheduler.schedule(request)
    _, to_terminate = _launch_and_terminate(reply)
    if (
        idle_timeout_s <= idle_time_s
        and not has_resource_constraints
        and not has_resource_requests
        and not has_gang_resource_requests
    ):
        assert len(to_terminate) == 1
        assert to_terminate == [("i-2", "r-2", TerminationRequest.Cause.IDLE)]
    else:
        assert len(to_terminate) == 0


@pytest.mark.parametrize("min_workers", [0, 1])
def test_idle_termination_with_min_worker(min_workers):
    """
    Test that idle nodes are terminated.
    """
    idle_timeout_s = 1

    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_cpu": NodeTypeConfig(
            name="type_cpu",
            resources={"CPU": 1},
            min_worker_nodes=min_workers,
            max_worker_nodes=5,
            launch_config_hash="hash1",
        ),
        "head_node": NodeTypeConfig(
            name="head_node",
            resources={"CPU": 0},
            launch_config_hash="hash2",
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
    }

    idle_time_s = 5
    constraints = []

    request = sched_request(
        node_type_configs=node_type_configs,
        instances=[
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_id="i-1",
                    instance_type="type_cpu",
                    status=Instance.RAY_RUNNING,
                    launch_config_hash="hash1",
                    node_id="r-1",
                ),
                ray_node=NodeState(
                    ray_node_type_name="type_cpu",
                    node_id=b"r-1",
                    available_resources={"CPU": 1},
                    total_resources={"CPU": 1},
                    idle_duration_ms=idle_time_s * 1000,
                    status=NodeStatus.IDLE,
                ),
                cloud_instance_id="c-1",
            ),
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_id="i-2",
                    instance_type="head_node",
                    status=Instance.RAY_RUNNING,
                    launch_config_hash="hash2",
                    node_kind=NodeKind.HEAD,
                    node_id="r-2",
                ),
                ray_node=NodeState(
                    ray_node_type_name="head_node",
                    node_id=b"r-2",
                    available_resources={"CPU": 0},
                    total_resources={"CPU": 0},
                    idle_duration_ms=999 * 1000,  # idle
                    status=NodeStatus.IDLE,
                ),
                cloud_instance_id="c-2",
            ),
        ],
        idle_timeout_s=idle_timeout_s,
        cluster_resource_constraints=constraints,
    )

    reply = scheduler.schedule(request)
    _, to_terminate = _launch_and_terminate(reply)
    assert idle_timeout_s <= idle_time_s
    if min_workers == 0:
        assert len(to_terminate) == 1
        assert to_terminate == [("i-1", "r-1", TerminationRequest.Cause.IDLE)]
    else:
        assert min_workers > 0
        assert len(to_terminate) == 0


@pytest.mark.parametrize("node_type_idle_timeout_s", [1, 2, 10])
def test_idle_termination_with_node_type_idle_timeout(node_type_idle_timeout_s):
    """
    Test that idle nodes are terminated when idle_timeout_s is set for node type.
    """
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_cpu_with_idle_timeout": NodeTypeConfig(
            name="type_cpu",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=5,
            idle_timeout_s=node_type_idle_timeout_s,
            launch_config_hash="hash1",
        ),
    }

    idle_time_s = 5
    constraints = []

    request = sched_request(
        node_type_configs=node_type_configs,
        instances=[
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type="type_cpu_with_idle_timeout",
                    status=Instance.RAY_RUNNING,
                    launch_config_hash="hash1",
                    instance_id="i-1",
                    node_id="r-1",
                ),
                ray_node=NodeState(
                    node_id=b"r-1",
                    ray_node_type_name="type_cpu_with_idle_timeout",
                    available_resources={"CPU": 0},
                    total_resources={"CPU": 1},
                    idle_duration_ms=0,  # Non idle
                    status=NodeStatus.RUNNING,
                ),
                cloud_instance_id="c-1",
            ),
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_id="i-2",
                    instance_type="type_cpu_with_idle_timeout",
                    status=Instance.RAY_RUNNING,
                    launch_config_hash="hash1",
                    node_id="r-2",
                ),
                ray_node=NodeState(
                    ray_node_type_name="type_cpu_with_idle_timeout",
                    node_id=b"r-2",
                    available_resources={"CPU": 1},
                    total_resources={"CPU": 1},
                    idle_duration_ms=idle_time_s * 1000,
                    status=NodeStatus.IDLE,
                ),
                cloud_instance_id="c-2",
            ),
        ],
        # Set autoscaler idle_timeout_s to a value greater than
        # node_type_idle_timeout_s and idle_time_s.
        idle_timeout_s=idle_time_s * 1000,
        cluster_resource_constraints=constraints,
    )

    reply = scheduler.schedule(request)
    _, to_terminate = _launch_and_terminate(reply)
    if node_type_idle_timeout_s <= idle_time_s:
        assert len(to_terminate) == 1
        assert to_terminate == [("i-2", "r-2", TerminationRequest.Cause.IDLE)]
    else:
        assert len(to_terminate) == 0


def _pending_instance(
    instance_id: str, status: Instance.InstanceStatus, instance_type: str = "type_cpu"
) -> AutoscalerInstance:
    return make_autoscaler_instance(
        im_instance=Instance(
            instance_id=instance_id,
            instance_type=instance_type,
            status=status,
            launch_config_hash="hash1",
        ),
        cloud_instance_id=(f"c-{instance_id}" if status != Instance.QUEUED else None),
    )


def _running_instance(
    instance_id: str, idle_duration_ms: int, instance_type: str = "type_cpu"
) -> AutoscalerInstance:
    return make_autoscaler_instance(
        im_instance=Instance(
            instance_id=instance_id,
            instance_type=instance_type,
            status=Instance.RAY_RUNNING,
            launch_config_hash="hash1",
            node_id=f"r-{instance_id}",
        ),
        ray_node=NodeState(
            node_id=f"r-{instance_id}".encode(),
            ray_node_type_name=instance_type,
            available_resources={"CPU": 1},
            total_resources={"CPU": 1},
            idle_duration_ms=idle_duration_ms,
            status=NodeStatus.IDLE,
        ),
        cloud_instance_id=f"c-{instance_id}",
    )


@pytest.mark.parametrize(
    "status",
    [
        Instance.QUEUED,
        Instance.REQUESTED,
        Instance.ALLOCATED,
        Instance.RAY_INSTALLING,
    ],
    ids=Instance.InstanceStatus.Name,
)
def test_idle_termination_pending_nodes(status):
    """
    Test that pending nodes not needed by any resource demands are terminated
    after being continuously unneeded for the idle timeout, except for the
    REQUESTED ones whose launch requests can't be cancelled.
    """
    idle_timeout_s = 10
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_cpu": NodeTypeConfig(
            name="type_cpu",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=5,
            launch_config_hash="hash1",
        ),
    }

    def _schedule(now_s: float, resource_requests: List[ResourceRequest]):
        request = sched_request(
            node_type_configs=node_type_configs,
            instances=[_pending_instance("i-1", status)],
            idle_timeout_s=idle_timeout_s,
            pending_idle_timeout_s=idle_timeout_s,
            # KubeRay disables the launch config check.
            disable_launch_config_check=True,
            resource_requests=resource_requests,
        )
        with patch("time.monotonic", return_value=now_s):
            return _launch_and_terminate(scheduler.schedule(request))

    # Not needed, but not for long enough.
    assert _schedule(0, []) == ({}, [])
    assert _schedule(idle_timeout_s, []) == ({}, [])
    # Needed again by a pending demand, which resets the idle duration.
    assert _schedule(idle_timeout_s + 1, [ResourceRequestUtil.make({"CPU": 1})]) == (
        {},
        [],
    )
    assert _schedule(idle_timeout_s + 2, []) == ({}, [])
    assert _schedule(2 * idle_timeout_s + 2, []) == ({}, [])

    # Not needed since t=idle_timeout_s + 2, so it has now been continuously
    # unneeded for idle_timeout_s + 1 secs, which exceeds the idle timeout.
    _, to_terminate = _schedule(2 * idle_timeout_s + 3, [])
    if status == Instance.REQUESTED:
        assert to_terminate == []
    else:
        assert to_terminate == [("i-1", "", TerminationRequest.Cause.IDLE)]


def test_idle_termination_pending_nodes_needed_by_constraints():
    """
    Test that pending nodes needed by cluster resource constraints are not
    terminated.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_cpu": NodeTypeConfig(
            name="type_cpu",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=5,
            launch_config_hash="hash1",
        ),
    }
    request = sched_request(
        node_type_configs=node_type_configs,
        instances=[
            _pending_instance("i-1", Instance.ALLOCATED),
            _pending_instance("i-2", Instance.ALLOCATED),
        ],
        idle_timeout_s=1,
        pending_idle_timeout_s=1,
        disable_launch_config_check=True,
        cluster_resource_constraints=[ResourceRequestUtil.make({"CPU": 1})],
    )
    for now_s in [0, 10]:
        with patch("time.monotonic", return_value=now_s):
            _, to_terminate = _launch_and_terminate(scheduler.schedule(request))
    # Only one of the pending nodes is needed by the constraints.
    assert len(to_terminate) == 1
    assert to_terminate[0][2] == TerminationRequest.Cause.IDLE


def test_idle_termination_pending_nodes_with_min_worker():
    """
    Test that the min_worker_nodes are honored when terminating the unneeded
    pending nodes, and the pending nodes are terminated before the running ones.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_cpu": NodeTypeConfig(
            name="type_cpu",
            resources={"CPU": 1},
            min_worker_nodes=2,
            max_worker_nodes=5,
            launch_config_hash="hash1",
        ),
    }
    request = sched_request(
        node_type_configs=node_type_configs,
        instances=[
            _running_instance("i-1", idle_duration_ms=100 * 1000),
            _pending_instance("i-2", Instance.ALLOCATED),
            _pending_instance("i-3", Instance.QUEUED),
        ],
        idle_timeout_s=1,
        pending_idle_timeout_s=1,
        disable_launch_config_check=True,
    )
    for now_s in [0, 10]:
        with patch("time.monotonic", return_value=now_s):
            _, to_terminate = _launch_and_terminate(scheduler.schedule(request))
    assert len(to_terminate) == 1
    # All 3 nodes are idle for longer than the timeouts, but min_worker_nodes=2
    # only allows terminating 1 of them. Idle termination visits the pending
    # nodes (i-2, i-3) before the running one (i-1), even though i-1 has been
    # idle for longer, so the one terminated is pending and i-1 is kept. i-2 and
    # i-3 have been unneeded for the same duration, so either may be picked.
    assert to_terminate[0][0] in ("i-2", "i-3")


def _pending_idle_test_configs() -> Dict[NodeType, NodeTypeConfig]:
    return {
        "type_cpu": NodeTypeConfig(
            name="type_cpu",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=5,
            launch_config_hash="hash1",
        ),
    }


def _schedule_pending_at(
    scheduler: ResourceDemandScheduler,
    now_s: float,
    instance_ids: List[str],
    num_cpu_requests: int,
    idle_timeout_s: float,
) -> List[str]:
    request = sched_request(
        node_type_configs=_pending_idle_test_configs(),
        instances=[_pending_instance(i, Instance.ALLOCATED) for i in instance_ids],
        idle_timeout_s=idle_timeout_s,
        pending_idle_timeout_s=idle_timeout_s,
        disable_launch_config_check=True,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})] * num_cpu_requests,
    )
    with patch("time.monotonic", return_value=now_s):
        _, to_terminate = _launch_and_terminate(scheduler.schedule(request))
    return [instance_id for instance_id, _, _ in to_terminate]


def test_idle_termination_pending_nodes_tracked_by_node_type():
    """
    Test that the idle durations of the pending nodes are tracked per node type,
    so they don't reset when the requests land on a different pending node of
    the same type in each round.
    """
    idle_timeout_s = 10
    scheduler = ResourceDemandScheduler(event_logger)

    # One of the two pending nodes is needed by the request. The request lands on
    # a different pending node each round, as the instance order changes.
    assert _schedule_pending_at(scheduler, 0, ["i-1", "i-2"], 1, idle_timeout_s) == []
    assert _schedule_pending_at(scheduler, 6, ["i-2", "i-1"], 1, idle_timeout_s) == []
    assert _schedule_pending_at(scheduler, 11, ["i-1", "i-2"], 1, idle_timeout_s) in (
        ["i-1"],
        ["i-2"],
    )


def test_idle_termination_pending_nodes_count_changes():
    """
    Test that the oldest idle durations are kept when the number of unneeded
    pending nodes drops, and that the durations of the terminated nodes are not
    inherited by the remaining ones.
    """
    idle_timeout_s = 10
    scheduler = ResourceDemandScheduler(event_logger)

    # 2 unneeded pending nodes since t=0.
    assert _schedule_pending_at(scheduler, 0, ["i-1", "i-2"], 0, idle_timeout_s) == []
    # Only 1 unneeded pending node since t=5, which keeps the duration since t=0.
    assert _schedule_pending_at(scheduler, 5, ["i-1", "i-2"], 1, idle_timeout_s) == []
    # 2 unneeded pending nodes again, the 2nd one since t=8.
    assert _schedule_pending_at(scheduler, 8, ["i-1", "i-2"], 0, idle_timeout_s) == []
    # The 1st one has been unneeded since t=0 and is terminated.
    terminated = _schedule_pending_at(scheduler, 11, ["i-1", "i-2"], 0, idle_timeout_s)
    assert len(terminated) == 1
    remaining = "i-2" if terminated == ["i-1"] else "i-1"
    # The remaining one has only been unneeded since t=8.
    assert _schedule_pending_at(scheduler, 12, [remaining], 0, idle_timeout_s) == []
    assert _schedule_pending_at(scheduler, 19, [remaining], 0, idle_timeout_s) == [
        remaining
    ]


def test_idle_termination_pending_nodes_after_max_workers_termination():
    """
    Test that the pending nodes terminated for max_worker_nodes don't take away
    the idle durations of the remaining unneeded pending nodes, since they are
    terminated before the unneeded pending nodes are counted.
    """
    idle_timeout_s = 10
    scheduler = ResourceDemandScheduler(event_logger)

    def _schedule(now_s: float, instance_ids: List[str], max_workers: int):
        configs = _pending_idle_test_configs()
        configs["type_cpu"].max_worker_nodes = max_workers
        request = sched_request(
            node_type_configs=configs,
            instances=[_pending_instance(i, Instance.ALLOCATED) for i in instance_ids],
            idle_timeout_s=idle_timeout_s,
            pending_idle_timeout_s=idle_timeout_s,
            disable_launch_config_check=True,
        )
        with patch("time.monotonic", return_value=now_s):
            _, to_terminate = _launch_and_terminate(scheduler.schedule(request))
        return to_terminate

    # All 3 pending nodes are unneeded since t=0.
    instance_ids = ["i-1", "i-2", "i-3"]
    assert _schedule(0, instance_ids, max_workers=3) == []

    # Lowering max_worker_nodes terminates 1 of them.
    to_terminate = _schedule(5, instance_ids, max_workers=2)
    assert len(to_terminate) == 1
    assert to_terminate[0][2] == TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE
    instance_ids.remove(to_terminate[0][0])

    # Both remaining pending nodes keep their durations since t=0.
    to_terminate = _schedule(11, instance_ids, max_workers=2)
    assert sorted(to_terminate) == sorted(
        (i, "", TerminationRequest.Cause.IDLE) for i in instance_ids
    )


@pytest.mark.parametrize("pending_idle_timeout_s", [5, 100, None])
def test_idle_termination_pending_nodes_timeout(pending_idle_timeout_s):
    """
    Test that the pending nodes use their own idle timeout, independent of the
    regular idle timeout, and are never terminated when it's disabled.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    request = sched_request(
        node_type_configs=_pending_idle_test_configs(),
        instances=[
            _running_instance("i-1", idle_duration_ms=50 * 1000),
            _pending_instance("i-2", Instance.ALLOCATED),
        ],
        idle_timeout_s=1,
        pending_idle_timeout_s=pending_idle_timeout_s,
        disable_launch_config_check=True,
    )
    with patch("time.monotonic", return_value=0):
        scheduler.schedule(request)
    with patch("time.monotonic", return_value=10):
        _, to_terminate = _launch_and_terminate(scheduler.schedule(request))

    # The running node always follows the regular idle timeout.
    expected = [("i-1", "r-i-1", TerminationRequest.Cause.IDLE)]
    if pending_idle_timeout_s == 5:
        expected.append(("i-2", "", TerminationRequest.Cause.IDLE))
    assert sorted(to_terminate) == sorted(expected)


def test_gang_scheduling():
    """
    Test that gang scheduling works.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    AFFINITY = ResourceRequestUtil.PlacementConstraintType.AFFINITY
    ANTI_AFFINITY = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY

    node_type_configs = {
        "type_cpu": NodeTypeConfig(
            name="type_cpu",
            resources={"CPU": 2},
            min_worker_nodes=0,
            max_worker_nodes=5,
            launch_config_hash="hash1",
        )
    }

    request = sched_request(
        node_type_configs=node_type_configs,
        gang_resource_requests=[
            [
                ResourceRequestUtil.make({"CPU": 1}, [(AFFINITY, "pg", "")]),
                ResourceRequestUtil.make({"CPU": 1}, [(AFFINITY, "pg", "")]),
            ]
        ],
    )

    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    # Should be grouped on the same node.
    assert sorted(to_launch) == sorted({"type_cpu": 1})

    request = sched_request(
        node_type_configs=node_type_configs,
        gang_resource_requests=[
            [
                ResourceRequestUtil.make({"CPU": 1}, [(ANTI_AFFINITY, "pg", "")]),
                ResourceRequestUtil.make({"CPU": 1}, [(ANTI_AFFINITY, "pg", "")]),
            ]
        ],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    # Should be placed on different nodes.
    assert sorted(to_launch) == sorted({"type_cpu": 2})

    # Atomic gang scheduling
    request = sched_request(
        node_type_configs=node_type_configs,
        gang_resource_requests=[
            [
                # Couldn't fit on a node.
                ResourceRequestUtil.make({"CPU": 3}, [(AFFINITY, "pg", "")]),
                ResourceRequestUtil.make({"CPU": 3}, [(AFFINITY, "pg", "")]),
            ]
        ],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert to_launch == {}
    assert len(reply.infeasible_gang_resource_requests) == 1


def test_gang_scheduling_with_others():
    """
    Test that a mix of the various demands:
    - resource requests from tasks/actors
    - gang requests from placement groups
    - cluster resource constraints
    - min/max worker counts
    - existing nodes.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 4},
            min_worker_nodes=2,
            max_worker_nodes=4,
            launch_config_hash="hash1",
        ),
        "type_2": NodeTypeConfig(
            name="type_2",
            resources={"CPU": 1, "GPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
            launch_config_hash="hash2",
        ),
    }

    # Placement constraints
    AFFINITY = ResourceRequestUtil.PlacementConstraintType.AFFINITY
    ANTI_AFFINITY = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY
    gang_requests = [
        [
            ResourceRequestUtil.make({"CPU": 2}, [(ANTI_AFFINITY, "ak", "av")]),
            ResourceRequestUtil.make({"CPU": 2}, [(ANTI_AFFINITY, "ak", "av")]),
            ResourceRequestUtil.make({"CPU": 2}, [(ANTI_AFFINITY, "ak", "av")]),
            ResourceRequestUtil.make({"CPU": 2}, [(ANTI_AFFINITY, "ak", "av")]),
        ],
        [
            ResourceRequestUtil.make({"CPU": 3}, [(AFFINITY, "c", "c1")]),
            ResourceRequestUtil.make({"CPU": 3}, [(AFFINITY, "c", "c1")]),
        ],
        [
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1}),
            ResourceRequestUtil.make({"CPU": 1}),
        ],
    ]

    # Resource requests
    resource_requests = [
        ResourceRequestUtil.make({"CPU": 2}),
        ResourceRequestUtil.make({"GPU": 1, "CPU": 1}),
        ResourceRequestUtil.make({"GPU": 1}),
    ]

    # Cluster constraints
    cluster_constraints = [ResourceRequestUtil.make({"CPU": 1})] * 10

    instances = [
        make_autoscaler_instance(
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                launch_config_hash="hash1",
                instance_id="i-1",
            ),
            ray_node=NodeState(
                node_id=b"r-1",
                ray_node_type_name="type_1",
                available_resources={"CPU": 2},
                total_resources={"CPU": 4},
                idle_duration_ms=0,
                status=NodeStatus.RUNNING,
            ),
            cloud_instance_id="c-1",
        ),
        make_autoscaler_instance(
            im_instance=Instance(
                instance_type="type_2",
                status=Instance.RAY_RUNNING,
                launch_config_hash="hash2",
                instance_id="i-2",
            ),
            ray_node=NodeState(
                node_id=b"r-2",
                ray_node_type_name="type_2",
                available_resources={"CPU": 1, "GPU": 1},
                total_resources={"CPU": 1, "GPU": 1},
                idle_duration_ms=0,
                status=NodeStatus.RUNNING,
            ),
            cloud_instance_id="c-2",
        ),
    ]

    request = sched_request(
        node_type_configs=node_type_configs,
        gang_resource_requests=gang_requests,
        resource_requests=resource_requests,
        cluster_resource_constraints=cluster_constraints,
        instances=instances,
        idle_timeout_s=999,
    )
    # Calculate the expected number of nodes to launch:
    # - 1 type_1, 1 type_2 to start with => CPU: 2/5, GPU: 1/1
    # - added 1 type_1 for minimal request -> +1 type_1
    # ==> 2 type_1, 1 type_2 (CPU: 6/9, GPU: 1/1)
    # - enforce cluster constraint (10 CPU) -> +1 type_1, CPU: 10/13, GPU: 1/1
    # ==> 3 type_1, 1 type_2 (CPU: 10/13, GPU: 1/1)
    # - sched gang requests:
    #   - anti affinity (8CPU) => +1 type_1, CPU: 6/17, GPU: 1/1
    #   - no constraint (3CPU) => CPU: 3/17, GPU: 1/1
    #   - affinity (not feasible)
    # ==> 4 type_1, 1 type_2 (CPU: 3/17, GPU: 1/1)
    # - sched resource requests:
    #   - 2CPU => CPU: 1/17, GPU: 1/1
    #   - 1GPU, 1CPU => CPU: 0/17, GPU: 0/1
    #   - 1GPU => adding a new type_2
    # ==> 4 type_1, 2 type_2 (CPU: 0/17, GPU: 0/2)
    # Therefore:
    # - added nodes: 3 type_1, 1 type_2
    # - infeasible: 1 gang request, 1 resource request
    expected_to_launch = {"type_1": 3, "type_2": 1}
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert sorted(to_launch) == sorted(expected_to_launch)
    assert len(reply.infeasible_gang_resource_requests) == 1
    assert len(reply.infeasible_resource_requests) == 0


def test_bin_pack():
    def bin_pack_residual(
        node_resources: Dict[NodeType, Dict],
        resource_requests: List[Dict],
        anti_affinity: bool = False,
    ) -> List[Dict]:
        node_type_configs = {}
        for type_name, node_resource_dict in node_resources.items():
            node_type_configs[type_name] = NodeTypeConfig(
                name=type_name,
                resources=node_resource_dict,
                min_worker_nodes=0,
                max_worker_nodes=1,  # we only care about bin packing. Just allow 1
            )

        reply = schedule(node_type_configs, {}, resource_requests, anti_affinity)
        if anti_affinity:
            infeasible = []
            for r in reply.infeasible_gang_resource_requests:
                infeasible.append(ResourceRequestUtil.to_resource_maps(r.requests))
            return infeasible
        else:
            return ResourceRequestUtil.to_resource_maps(
                reply.infeasible_resource_requests
            )

    assert bin_pack_residual({"type_1": {"CPU": 0}}, [{"GPU": 2}, {"GPU": 2}]) == [
        {"GPU": 2},
        {"GPU": 2},
    ]
    assert bin_pack_residual({"type_1": {"GPU": 2}}, [{"GPU": 2}, {"GPU": 2}]) == [
        {"GPU": 2}
    ]
    assert bin_pack_residual({"type_1": {"GPU": 4}}, [{"GPU": 2}, {"GPU": 2}]) == []

    assert (
        bin_pack_residual(
            {"type_1": {"GPU": 2}, "type_2": {"GPU": 2, "CPU": 2}},
            [{"GPU": 2}, {"GPU": 2}],
        )
        == []
    )
    assert bin_pack_residual(
        {"type_1": {"GPU": 2}, "type_2": {"CPU": 2}},
        [{"GPU": 2}, {"GPU": 2}],
    ) == [{"GPU": 2}]

    assert bin_pack_residual(
        {"type_1": {"GPU": 2}, "type_2": {"CPU": 2}},
        [{"GPU": 2}, {"GPU": 2}],
    ) == [{"GPU": 2}]

    assert bin_pack_residual(
        {"type_1": {"GPU": 3}},
        [{"GPU": 1}, {"GPU": 1}],
        anti_affinity=True,
    ) == [[{"GPU": 1.0}, {"GPU": 1.0}]]

    assert (
        bin_pack_residual(
            {"type_1": {"GPU": 3}},
            [{"GPU": 1}, {"GPU": 1}],
            anti_affinity=False,
        )
        == []
    )

    implicit_resource = ray._raylet.IMPLICIT_RESOURCE_PREFIX + "a"
    assert (
        bin_pack_residual(
            {"type_1": {"CPU": 1}},
            [{implicit_resource: 0.5}, {implicit_resource: 0.5}],
        )
        == []
    )
    assert bin_pack_residual(
        {"type_1": {"CPU": 1}},
        [{implicit_resource: 1}, {implicit_resource: 0.5}],
    ) == [{implicit_resource: 0.5}]


@pytest.mark.parametrize(
    "source",
    [
        ResourceRequestSource.PENDING_DEMAND,
        ResourceRequestSource.CLUSTER_RESOURCE_CONSTRAINT,
    ],
    ids=["demand", "cluster_resource_constraint"],
)
def test_node_schedule_score(source):
    def try_schedule(node_resources: Dict, requests: List[Dict]) -> Tuple:
        node_type_config = NodeTypeConfig(
            name="type_1",
            resources=node_resources,
            min_worker_nodes=0,
            max_worker_nodes=1,
        )
        node = SchedulingNode.from_node_config(
            node_config=node_type_config,
            status=SchedulingNodeStatus.SCHEDULABLE,
            node_kind=NodeKind.WORKER,
        )
        requests = [ResourceRequestUtil.make(r) for r in requests]
        infeasible, score, scheduled_constrained = node.try_schedule(requests, source)
        assert scheduled_constrained is False
        return ResourceRequestUtil.to_resource_maps(infeasible), score

    assert try_schedule({"CPU": 1}, [{"CPU": 1}]) == ([], (True, 1, 1.0, 1.0))

    assert try_schedule({"GPU": 4}, [{"GPU": 2}]) == ([], (True, 1, 0.5, 0.5))
    assert try_schedule({"GPU": 4}, [{"GPU": 1}, {"GPU": 1}]) == (
        [],
        (True, 1, 0.5, 0.5),
    )
    assert try_schedule({"GPU": 2}, [{"GPU": 2}]) == ([], (True, 1, 2, 2))
    assert try_schedule({"GPU": 2}, [{"GPU": 1}, {"GPU": 1}]) == (
        [],
        (True, 1, 2, 2),
    )
    assert try_schedule({"GPU": 1}, [{"GPU": 1, "CPU": 1}, {"GPU": 1}]) == (
        [{"GPU": 1, "CPU": 1}],
        (True, 1, 1, 1),
    )
    assert try_schedule({"GPU": 1, "CPU": 1}, [{"GPU": 1, "CPU": 1}, {"GPU": 1}]) == (
        [{"GPU": 1}],
        (True, 2, 1, 1),
    )
    assert try_schedule({"GPU": 2, "TPU": 1}, [{"GPU": 2}]) == ([], (True, 1, 0, 1))
    assert try_schedule({"CPU": 64}, [{"CPU": 64}]) == ([], (True, 1, 64, 64))
    assert try_schedule({"CPU": 64}, [{"CPU": 32}]) == ([], (True, 1, 8, 8))
    assert try_schedule({"CPU": 64}, [{"CPU": 16}, {"CPU": 16}]) == (
        [],
        (True, 1, 8, 8),
    )

    # GPU Scores
    assert try_schedule({"GPU": 1, "CPU": 1}, [{"CPU": 1}]) == (
        [],
        (False, 1, 0.0, 0.5),
    )
    assert try_schedule({"GPU": 1, "CPU": 1}, [{"CPU": 1, "GPU": 1}]) == (
        [],
        (True, 2, 1.0, 1.0),
    )
    assert try_schedule({"GPU": 1, "CPU": 1}, [{"GPU": 1}]) == (
        [],
        (True, 1, 0.0, 0.5),
    )

    # Zero resources
    assert try_schedule({"CPU": 0, "custom": 1}, [{"custom": 1}]) == (
        [],
        (True, 1, 1, 1),
    )
    assert try_schedule({"CPU": 0, "custom": 1}, [{"CPU": 1}]) == (
        [{"CPU": 1}],
        (True, 0, 0.0, 0.0),
    )

    # Implicit resources
    implicit_resource = ray._raylet.IMPLICIT_RESOURCE_PREFIX + "a"
    assert try_schedule({"CPU": 1}, [{implicit_resource: 1}]) == (
        [],
        (True, 0, 0.0, 0.0),
    )
    assert try_schedule({"CPU": 1}, [{implicit_resource: 1}] * 2) == (
        [{implicit_resource: 1}],
        (True, 0, 0.0, 0.0),
    )


@pytest.mark.parametrize(
    "source",
    [
        ResourceRequestSource.PENDING_DEMAND,
        ResourceRequestSource.CLUSTER_RESOURCE_CONSTRAINT,
    ],
    ids=["demand", "cluster_resource_constraint"],
)
def test_node_schedule_label_selector_score(source):
    def try_schedule_ls(
        node_resources: Dict,
        node_labels: Dict[str, str],
        selectors,
    ) -> Tuple:
        cfg = NodeTypeConfig(
            name="type_1",
            resources=node_resources,
            min_worker_nodes=0,
            max_worker_nodes=1,
            labels=node_labels,
        )
        node = SchedulingNode.from_node_config(
            node_config=cfg,
            status=SchedulingNodeStatus.SCHEDULABLE,
            node_kind=NodeKind.WORKER,
        )
        req = ResourceRequestUtil.make({"CPU": 1}, label_selectors=selectors)
        infeasible, score, scheduled_constrained = node.try_schedule([req], source)
        return (
            ResourceRequestUtil.to_resource_maps(infeasible),
            score,
            scheduled_constrained,
        )

    labels = {"ray.io/accelerator-type": "A100"}

    # 1) A matching label selector should be schedulable on node type_1
    label_selector_1 = [
        [
            (
                "ray.io/accelerator-type",
                LabelSelectorOperator.LABEL_OPERATOR_IN,
                ["TPU-v6e"],
            )
        ],
        [
            (
                "ray.io/accelerator-type",
                LabelSelectorOperator.LABEL_OPERATOR_IN,
                ["B200"],
            )
        ],
        [
            (
                "ray.io/accelerator-type",
                LabelSelectorOperator.LABEL_OPERATOR_IN,
                ["A100"],
            )
        ],
    ]
    assert try_schedule_ls({"CPU": 1}, labels, label_selector_1) == (
        [],
        (True, 1, 1.0, 1.0),
        True,
    )

    # Matching a constrained fallback selector (index 1 of 3) sets scheduled_constrained.
    assert try_schedule_ls(
        {"CPU": 1}, {"ray.io/accelerator-type": "B200"}, label_selector_1
    ) == (
        [],
        (True, 1, 1.0, 1.0),
        True,
    )

    # Matching the first selector (index 0) sets scheduled_constrained,
    # regardless of how many fallback selectors follow.
    assert try_schedule_ls(
        {"CPU": 1}, {"ray.io/accelerator-type": "TPU-v6e"}, label_selector_1
    ) == (
        [],
        (True, 1, 1.0, 1.0),
        True,
    )
    single_selector = [
        [("ray.io/accelerator-type", LabelSelectorOperator.LABEL_OPERATOR_IN, ["A100"])]
    ]
    assert try_schedule_ls({"CPU": 1}, labels, single_selector) == (
        [],
        (True, 1, 1.0, 1.0),
        True,
    )

    # 2) A non‑matching label selector should be infeasible
    label_selector_2 = [
        [("ray.io/accelerator-type", LabelSelectorOperator.LABEL_OPERATOR_IN, ["B200"])]
    ]
    assert try_schedule_ls({"CPU": 1}, labels, label_selector_2) == (
        [{"CPU": 1.0}],
        (True, 0, 0.0, 0.0),
        False,
    )

    # 3) Requests scheduled in an earlier pass must not contaminate
    # scheduled_constrained for requests scheduled in a subsequent pass.
    cfg = NodeTypeConfig(
        name="type_1",
        resources={"CPU": 3},
        min_worker_nodes=0,
        max_worker_nodes=1,
        labels=labels,
    )
    node = SchedulingNode.from_node_config(
        node_config=cfg,
        status=SchedulingNodeStatus.SCHEDULABLE,
        node_kind=NodeKind.WORKER,
    )
    req_primary = ResourceRequestUtil.make({"CPU": 1}, label_selectors=single_selector)
    infeasible, score_1, constrained_1 = node.try_schedule([req_primary], source)
    assert infeasible == []
    assert len(score_1) == 4 and constrained_1 is True

    req_fallback = ResourceRequestUtil.make(
        {"CPU": 1}, label_selectors=label_selector_1
    )
    infeasible, score_2, constrained_2 = node.try_schedule([req_fallback], source)
    assert infeasible == []
    assert len(score_2) == 4 and constrained_2 is True

    req_unlabeled = ResourceRequestUtil.make({"CPU": 1})
    infeasible, score_3, constrained_3 = node.try_schedule([req_unlabeled], source)
    assert infeasible == []
    assert len(score_3) == 4 and constrained_3 is False


def test_get_nodes_packing_heuristic():
    node_type_configs = {
        "m4.large": NodeTypeConfig(
            name="m4.large",
            resources={"CPU": 2},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "m4.4xlarge": NodeTypeConfig(
            name="m4.4xlarge",
            resources={"CPU": 16},
            min_worker_nodes=0,
            max_worker_nodes=8,
        ),
        "m4.16xlarge": NodeTypeConfig(
            name="m4.16xlarge",
            resources={"CPU": 64},
            min_worker_nodes=0,
            max_worker_nodes=4,
        ),
        "p2.xlarge": NodeTypeConfig(
            name="p2.xlarge",
            resources={"CPU": 16, "GPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "p2.8xlarge": NodeTypeConfig(
            name="p2.8xlarge",
            resources={"CPU": 32, "GPU": 8},
            min_worker_nodes=0,
            max_worker_nodes=4,
        ),
    }

    def get_nodes_for(
        resource_requests,
        anti_affinity=False,
        max_nodes: Optional[int] = None,
        current_nodes: Optional[Dict] = None,
    ):
        reply = schedule(
            node_type_configs,
            current_nodes or {},
            resource_requests,
            anti_affinity=anti_affinity,
            max_nodes=max_nodes,
        )
        to_launch, _ = _launch_and_terminate(reply)
        return to_launch

    assert get_nodes_for([{"GPU": 8}]) == {"p2.8xlarge": 1}
    assert get_nodes_for([{"GPU": 1}] * 6) == {"p2.8xlarge": 1}
    assert get_nodes_for([{"GPU": 1}] * 4) == {"p2.xlarge": 4}
    assert get_nodes_for([{"CPU": 32, "GPU": 1}] * 3) == {"p2.8xlarge": 3}
    assert get_nodes_for([{"CPU": 64, "GPU": 1}] * 3) == {}
    assert get_nodes_for([{"CPU": 64}] * 3) == {"m4.16xlarge": 3}
    assert get_nodes_for([{"CPU": 64}, {"CPU": 1}]) == {
        "m4.16xlarge": 1,
        "m4.large": 1,
    }
    assert get_nodes_for([{"CPU": 64}, {"CPU": 9}, {"CPU": 9}]) == {
        "m4.16xlarge": 1,
        "m4.4xlarge": 2,
    }

    assert get_nodes_for([{"CPU": 16}] * 5) == {
        "m4.16xlarge": 1,
        "m4.4xlarge": 1,
    }
    assert get_nodes_for([{"CPU": 8}] * 10) == {
        "m4.16xlarge": 1,
        "m4.4xlarge": 1,
    }
    assert get_nodes_for([{"CPU": 1}] * 100) == {
        "m4.16xlarge": 1,
        "m4.4xlarge": 2,
        "m4.large": 2,
    }

    assert get_nodes_for([{"GPU": 1}] + ([{"CPU": 1}] * 64)) == {
        "m4.16xlarge": 1,
        "p2.xlarge": 1,
    }
    assert get_nodes_for(([{"GPU": 1}] * 8) + ([{"CPU": 1}] * 64)) == {
        "m4.4xlarge": 2,
        "p2.8xlarge": 1,
    }
    assert get_nodes_for([{"GPU": 1}] * 8, anti_affinity=False) == {"p2.8xlarge": 1}
    assert get_nodes_for([{"GPU": 1}] * 8, anti_affinity=True) == {"p2.xlarge": 8}

    # GPU/CPU scheduling
    node_type_configs = {
        "cpu": NodeTypeConfig(
            name="cpu",
            resources={"CPU": 16},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "gpu": NodeTypeConfig(
            name="gpu",
            resources={"CPU": 16, "GPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    assert get_nodes_for([{"CPU": 16}]) == {"cpu": 1}
    assert get_nodes_for([{"CPU": 1}] * 30 + [{"GPU": 1, "CPU": 1}]) == {
        "cpu": 1,
        "gpu": 1,
    }
    assert get_nodes_for([{"GPU": 1, "CPU": 1}] + [{"CPU": 1}] * 30) == {
        "cpu": 1,
        "gpu": 1,
    }
    assert get_nodes_for([{"GPU": 1, "CPU": 1}] + [{"CPU": 1}] * 15) == {
        "gpu": 1,
    }

    # GPU should be avoided
    node_type_configs = {
        "cpu": NodeTypeConfig(
            name="cpu",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "gpu": NodeTypeConfig(
            name="gpu",
            resources={"CPU": 100, "GPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }
    assert get_nodes_for([{"CPU": 1}] * 100, max_nodes=10) == {"cpu": 10}
    # max_to_add eleven nodes allowed. First ten chosen to be "cpu",
    # last chosen to be "gpu" due max_workers constraint on "cpu".
    assert get_nodes_for([{"CPU": 1}] * 100, max_nodes=11) == {"cpu": 10, "gpu": 1}
    assert get_nodes_for([{"CPU": 1}] * 100 + [{"GPU": 1}], max_nodes=100) == {"gpu": 1}
    assert get_nodes_for([{"GPU": 1}] * 4 + [{"CPU": 1}] * 404, max_nodes=100) == {
        "gpu": 4,
        "cpu": 4,
    }

    # Max limit should be respected
    node_type_configs = {
        "m4.large": NodeTypeConfig(
            name="m4.large",
            resources={"CPU": 2},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    assert get_nodes_for([{"CPU": 1}] * 10, max_nodes=2) == {"m4.large": 2}
    assert (
        get_nodes_for([{"CPU": 1}] * 10, max_nodes=10, current_nodes={"m4.large": 10})
        == {}
    )
    assert get_nodes_for([{"CPU": 1}] * 10, max_nodes=10) == {"m4.large": 5}
    assert get_nodes_for([{"CPU": 1}] * 40) == {"m4.large": 10}

    # Min workers should be respected
    node_type_configs = {
        "m2.large": NodeTypeConfig(
            name="m2.large",
            resources={"CPU": 1},
            min_worker_nodes=5,
            max_worker_nodes=10,
        ),
        "m4.large": NodeTypeConfig(
            name="m4.large",
            resources={"CPU": 2},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "gpu": NodeTypeConfig(
            name="gpu",
            resources={"GPU": 2},
            min_worker_nodes=2,
            max_worker_nodes=2,
        ),
        "gpubla": NodeTypeConfig(
            name="gpubla", resources={"GPU": 1}, min_worker_nodes=0, max_worker_nodes=0
        ),
    }

    assert get_nodes_for([{"CPU": 2}] * 5) == {"m2.large": 5, "m4.large": 5, "gpu": 2}
    assert get_nodes_for(
        [{"CPU": 2}] * 5, current_nodes={"m2.large": 1, "m4.large": 1}
    ) == {"m2.large": 4, "m4.large": 4, "gpu": 2}
    assert get_nodes_for([{"GPU": 1}] * 5) == {"m2.large": 5, "gpu": 2}


def test_min_workers_and_others():
    node_type_configs = {
        "p2.8xlarge": NodeTypeConfig(
            name="p2.8xlarge",
            resources={"CPU": 32, "GPU": 8},
            min_worker_nodes=2,
            max_worker_nodes=4,
        ),
        "p2.xlarge": NodeTypeConfig(
            name="p2.xlarge",
            resources={"CPU": 16, "GPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    def get_nodes_for(resource_requests, current_nodes=None, max_nodes=None):
        reply = schedule(
            node_type_configs,
            current_nodes or {},
            resource_requests,
            max_nodes=max_nodes,
        )
        to_launch, _ = _launch_and_terminate(reply)
        infeasible = ResourceRequestUtil.to_resource_maps(
            reply.infeasible_resource_requests
        )
        return to_launch, infeasible

    assert get_nodes_for([{"GPU": 8}]) == ({"p2.8xlarge": 2}, [])
    assert get_nodes_for([{"GPU": 8}] * 2) == ({"p2.8xlarge": 2}, [])
    assert get_nodes_for([{"GPU": 8}] * 4) == ({"p2.8xlarge": 4}, [])
    assert get_nodes_for([{"GPU": 8}] * 8) == ({"p2.8xlarge": 4}, [{"GPU": 8}] * 4)

    assert get_nodes_for(
        [{"GPU": 8}] * 3 + [{"GPU": 1}], current_nodes={"p2.8xlarge": 1}
    ) == ({"p2.xlarge": 1, "p2.8xlarge": 2}, [])
    assert get_nodes_for(
        [{"GPU": 8}] * 3 + [{"GPU": 1}], current_nodes={"p2.8xlarge": 2}
    ) == ({"p2.xlarge": 1, "p2.8xlarge": 1}, [])
    assert get_nodes_for(
        [{"GPU": 8}] * 3 + [{"GPU": 1}], current_nodes={"p2.8xlarge": 3}
    ) == ({"p2.xlarge": 1}, [])
    assert get_nodes_for(
        [{"GPU": 8}] * 5 + [{"GPU": 1}], current_nodes={"p2.8xlarge": 3}
    ) == ({"p2.xlarge": 1, "p2.8xlarge": 1}, [{"GPU": 8}])

    node_type_configs = {
        "p2.xlarge": NodeTypeConfig(
            name="p2.xlarge",
            resources={"CPU": 16, "GPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }
    assert get_nodes_for([{"GPU": 1}] * 4, max_nodes=1) == (
        {"p2.xlarge": 1},
        [{"GPU": 1}] * 3,
    )
    assert get_nodes_for([{"GPU": 1}] * 4, max_nodes=2) == (
        {"p2.xlarge": 2},
        [{"GPU": 1}] * 2,
    )
    assert get_nodes_for([{"GPU": 1}] * 4, max_nodes=4) == ({"p2.xlarge": 4}, [])


def test_gang_scheduling_complex():
    node_type_configs = {
        "m4.large": NodeTypeConfig(
            name="m4.large",
            resources={"CPU": 2},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "p2.8xlarge": NodeTypeConfig(
            name="p2.8xlarge",
            resources={"CPU": 32, "GPU": 8},
            min_worker_nodes=0,
            max_worker_nodes=4,
        ),
    }

    ANTI_AFFINITY = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY
    AFFINITY = ResourceRequestUtil.PlacementConstraintType.AFFINITY

    def get_nodes_for(gang_resource_requests) -> Tuple[Dict, List[List[Dict]]]:
        scheduler = ResourceDemandScheduler(event_logger)
        gang_requests = []
        for resource_requests, placement_constraint in gang_resource_requests:
            key = f"PG_{str(time.time())}"
            gang_requests.append(
                [
                    ResourceRequestUtil.make(
                        r,
                        [(placement_constraint, key, key)]
                        if placement_constraint
                        else [],
                    )
                    for r in resource_requests
                ]
            )

        request = sched_request(
            node_type_configs=node_type_configs,
            gang_resource_requests=gang_requests,
        )
        reply = scheduler.schedule(request)

        to_launch, _ = _launch_and_terminate(reply)
        infeasible = []
        for r in reply.infeasible_gang_resource_requests:
            infeasible.append(ResourceRequestUtil.to_resource_maps(r.requests))

        return to_launch, infeasible

    # Test various constraints.
    get_nodes_for([([{"CPU": 16}, {"CPU": 16}], ANTI_AFFINITY)]) == (
        {"p2.8xlarge": 2},
        [],
    )
    get_nodes_for([([{"CPU": 16}, {"CPU": 16}], None)]) == (
        {"p2.8xlarge": 1},
        [],
    )
    get_nodes_for([([{"CPU": 2}, {"CPU": 2}], AFFINITY)]) == (
        {"p2.8xlarge": 1},
        [],
    )
    get_nodes_for([([{"CPU": 2}, {"CPU": 2}], None)]) == (
        {"m4.large": 2},
        [],
    )
    get_nodes_for([([{"CPU": 32}, {"CPU": 32}], AFFINITY)]) == (
        {},
        [[{"CPU": 32}, {"CPU": 32}]],
    )

    # Test many anti-affinity
    get_nodes_for(
        [
            ([{"CPU": 4}, {"CPU": 4}], ANTI_AFFINITY),
            ([{"CPU": 4}, {"CPU": 4}], ANTI_AFFINITY),
            ([{"CPU": 4}, {"CPU": 4}], ANTI_AFFINITY),
            ([{"CPU": 4}, {"CPU": 4}], ANTI_AFFINITY),
        ]
    ) == ({"p2.8xlarge": 2}, [])

    # Test multiple affinity
    get_nodes_for(
        [
            ([{"CPU": 16}, {"CPU": 16}], AFFINITY),
            ([{"GPU": 4}, {"GPU": 4}], AFFINITY),
        ]
    ) == ({"p2.8xlarge": 1}, [])


def test_schedule_node_with_matching_labels():
    """
    Test that a node with matching labels is considered schedulable and used to satisfy a request
    with a label_selector.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    node_type_configs = {
        "labelled_node": NodeTypeConfig(
            name="labelled_node",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
            labels={"accelerator": "A100"},
        ),
    }

    # The existing instance has matching dynamic label.
    instance = make_autoscaler_instance(
        im_instance=Instance(
            instance_type="labelled_node",
            status=Instance.RAY_RUNNING,
            instance_id="1",
            node_id=b"r-1",
        ),
        ray_node=NodeState(
            node_id=b"r-1",
            ray_node_type_name="labelled_node",
            available_resources={"CPU": 1},
            total_resources={"CPU": 1},
            labels={"accelerator": "A100"},
            status=NodeStatus.RUNNING,
        ),
        cloud_instance_id="c-1",
    )

    # No new nodes should be launched if the existing node satisfies the request.
    resource_request = ResourceRequestUtil.make(
        {"CPU": 1},
        label_selectors=[
            [("accelerator", LabelSelectorOperator.LABEL_OPERATOR_IN, ["A100"])]
        ],
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[resource_request],
        instances=[instance],
    )
    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    assert to_launch == {}


def test_scale_up_node_to_satisfy_labels():
    """
    Test that a resource request with a label selector scales up a new node with
    labels to satisfy the constraint.
    """
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "tpu_node": NodeTypeConfig(
            name="tpu_node",
            resources={"CPU": 1},
            labels={"accelerator": "TPU"},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "gpu_node": NodeTypeConfig(
            name="gpu_node",
            resources={"CPU": 1},
            labels={"accelerator": "A100"},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    # Request: want a node with label "accelerator: A100"
    resource_request = ResourceRequestUtil.make(
        {"CPU": 1},
        label_selectors=[
            [("accelerator", LabelSelectorOperator.LABEL_OPERATOR_IN, ["A100"])]
        ],
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[resource_request],
    )

    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)

    assert to_launch == {"gpu_node": 1}


def test_label_selector_fallback_priority():
    """
    Test that a resource request with multiple label selectors scales up
    the expected node given its fallback priority (i.e. earlier selectors are
    satisfied first).
    """
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "tpu_node": NodeTypeConfig(
            name="tpu_node",
            resources={"CPU": 1},
            labels={"accelerator-type": "TPU"},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "gpu_node": NodeTypeConfig(
            name="gpu_node",
            resources={"CPU": 1},
            labels={"accelerator-type": "A100"},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    # 1). TPU node is scaled up to satisfy first label selector.
    req1 = ResourceRequestUtil.make(
        {"CPU": 1},
        label_selectors=[
            [("accelerator-type", LabelSelectorOperator.LABEL_OPERATOR_IN, ["TPU"])],
            [("accelerator-type", LabelSelectorOperator.LABEL_OPERATOR_IN, ["A100"])],
        ],
    )
    reply1 = scheduler.schedule(
        sched_request(node_type_configs=node_type_configs, resource_requests=[req1])
    )
    to_launch1, _ = _launch_and_terminate(reply1)
    assert to_launch1 == {"tpu_node": 1}

    # 1). Label selector falls back to second priority and scales up A100 node.
    req2 = ResourceRequestUtil.make(
        {"CPU": 1},
        label_selectors=[
            # infeasible
            [("accelerator-type", LabelSelectorOperator.LABEL_OPERATOR_IN, ["B200"])],
            [("accelerator-type", LabelSelectorOperator.LABEL_OPERATOR_IN, ["A100"])],
        ],
    )
    reply2 = scheduler.schedule(
        sched_request(node_type_configs=node_type_configs, resource_requests=[req2])
    )
    to_launch2, _ = _launch_and_terminate(reply2)
    assert to_launch2 == {"gpu_node": 1}


def test_pg_with_bundle_infeasible_label_selectors():
    """
    Test that placement group scheduling honors bundle_label_selectors.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    AFFINITY = ResourceRequestUtil.PlacementConstraintType.AFFINITY

    node_type_configs = {
        "gpu_node": NodeTypeConfig(
            name="gpu_node",
            resources={"CPU": 4, "GPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=5,
            labels={"accelerator": "A100"},
        ),
        "tpu_node": NodeTypeConfig(
            name="tpu_node",
            resources={"CPU": 4},
            min_worker_nodes=0,
            max_worker_nodes=5,
            labels={"accelerator": "TPU"},
        ),
    }

    # Create ResourceRequests for a placement group where each bundle has different label selectors
    gpu_request = ResourceRequestUtil.make(
        {"CPU": 2, "GPU": 1},
        constraints=[(AFFINITY, "pg-1", "")],
        label_selectors=[
            [("accelerator", LabelSelectorOperator.LABEL_OPERATOR_IN, ["A100"])]
        ],
    )
    tpu_request = ResourceRequestUtil.make(
        {"CPU": 2},
        constraints=[(AFFINITY, "pg-1", "")],
        label_selectors=[
            [("accelerator", LabelSelectorOperator.LABEL_OPERATOR_IN, ["TPU"])]
        ],
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        gang_resource_requests=[[gpu_request, tpu_request]],
    )

    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)

    assert sorted(to_launch) == sorted({"gpu_node": 1, "tpu_node": 1})

    # Both bundles require A100, but no node has enough resources -> infeasible
    infeasbile_gpu_request = ResourceRequestUtil.make(
        {"CPU": 3, "GPU": 1},
        constraints=[(AFFINITY, "pg-2", "")],
        label_selectors=[
            [("accelerator", LabelSelectorOperator.LABEL_OPERATOR_IN, ["A100"])]
        ],
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        gang_resource_requests=[[infeasbile_gpu_request, infeasbile_gpu_request]],
    )

    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)

    assert to_launch == {}
    assert len(reply.infeasible_gang_resource_requests) == 1


def test_get_nodes_with_resource_availabilities():
    node_type_configs = {
        "type_gpu1": NodeTypeConfig(
            name="type_gpu1",
            resources={"CPU": 8, "GPU": 1, "gpu1": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "type_gpu2": NodeTypeConfig(
            name="type_gpu2",
            resources={"CPU": 8, "GPU": 1, "gpu2": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "type_gpu3": NodeTypeConfig(
            name="type_gpu3",
            resources={"CPU": 8, "GPU": 1, "gpu3": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
        "type_gpu4": NodeTypeConfig(
            name="type_gpu4",
            resources={"CPU": 1, "GPU": 1, "gpu4": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    def get_nodes_for(
        resource_requests,
        anti_affinity=False,
        max_nodes: Optional[int] = None,
        current_nodes: Optional[Dict] = None,
        cloud_resource_availabilities=None,
    ):
        reply = schedule(
            node_type_configs,
            current_nodes or {},
            resource_requests,
            anti_affinity=anti_affinity,
            max_nodes=max_nodes,
            cloud_resource_availabilities=cloud_resource_availabilities,
        )
        to_launch, _ = _launch_and_terminate(reply)
        infeasible = ResourceRequestUtil.to_resource_maps(
            reply.infeasible_resource_requests
        )
        return to_launch, infeasible

    # Pick the node type with the highest availability score when utilization scores are equal.
    assert get_nodes_for(
        [{"CPU": 8, "GPU": 1}],
        cloud_resource_availabilities={
            "type_gpu1": 0.1,
            "type_gpu2": 1,
            "type_gpu3": 0.2,
        },
    ) == ({"type_gpu2": 1}, [])

    # The availability score is set to 1 by default.
    assert get_nodes_for(
        [{"CPU": 8, "GPU": 1}],
        cloud_resource_availabilities={"type_gpu2": 0.1, "type_gpu3": 0.2},
    ) == ({"type_gpu1": 1}, [])

    assert get_nodes_for(
        [{"CPU": 8, "GPU": 1}] * 2,
        cloud_resource_availabilities={
            "type_gpu1": 0.1,
            "type_gpu2": 0.1,
            "type_gpu3": 1,
        },
    ) == ({"type_gpu3": 2}, [])

    # The utilization score is the first factor to be considered.
    assert get_nodes_for([{"CPU": 1, "GPU": 1}], cloud_resource_availabilities={}) == (
        {"type_gpu4": 1},
        [],
    )

    # The utilization score is the first factor to be considered.
    assert get_nodes_for(
        [{"CPU": 1, "GPU": 1}],
        cloud_resource_availabilities={
            "type_gpu1": 0.1,
            "type_gpu2": 0.1,
            "type_gpu3": 1,
            "type_gpu4": 0.1,
        },
    ) == ({"type_gpu4": 1}, [])


def test_infeasible_shape_caching():
    """
    Test that identical requests failing to schedule on a node are cached,
    drastically reducing calls to _try_schedule_one to prevent O(N^2 * M) hangs.
    """
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 2},
            min_worker_nodes=0,
            max_worker_nodes=1,  # Cluster can fit max one node
        ),
    }

    # Start with 1 existing node that has 2 CPUs available.
    instances = [
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_1",
                available_resources={"CPU": 2},
                total_resources={"CPU": 2},
                node_id=b"r1",
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                instance_id="1",
                node_id="r1",
            ),
            cloud_instance_id="c-1",
        ),
    ]

    # Submit 1,000 identical tasks that all request 2 CPUs.
    # Every request after the initial one should be cached and fail early.
    resource_requests = [ResourceRequestUtil.make({"CPU": 2}) for _ in range(1000)]

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=resource_requests,
        instances=instances,
        max_num_nodes=1,
    )

    # Validate _try_schedule_one is only called twice by the scheduler.
    orig_try_schedule_one = SchedulingNode._try_schedule_one
    with patch.object(
        SchedulingNode,
        "_try_schedule_one",
        autospec=True,
        side_effect=orig_try_schedule_one,
    ) as mock_try_schedule:
        reply = scheduler.schedule(request)

        # 1 task should be scheduled on the existing node. The other 999 fail.
        assert len(reply.infeasible_resource_requests) == 999

        #   Call 1: Fits the first 2-CPU request (Node is now full).
        #   Call 2: Evaluates the second 2-CPU request, fails, and adds to infeasible_shapes.
        #   Calls 3-1000: Bypassed entirely by the cache.
        assert mock_try_schedule.call_count == 2


def test_infeasible_shape_caching_with_label_mutation():
    """
    Test that dynamically adding labels clears the unavailable_shapes cache
    so interleaved valid requests aren't skipped.
    """
    scheduler = ResourceDemandScheduler(event_logger)
    ANTI_AFFINITY = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 4},
            min_worker_nodes=0,
            max_worker_nodes=1,
        ),
    }

    instances = [
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_1",
                available_resources={"CPU": 4},
                total_resources={"CPU": 4},
                node_id=b"r1",
                labels={"required-label": "true"},
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                instance_id="1",
                node_id="r1",
            ),
            cloud_instance_id="c-1",
        ),
    ]

    # Req A: needs "pg: 1" which is missing on node, fails initially.
    req_a = ResourceRequestUtil.make(
        {"CPU": 1},
        constraints=[(ANTI_AFFINITY, "dummy-anti", "1")],
        label_selectors=[[("pg", LabelSelectorOperator.LABEL_OPERATOR_IN, ["1"])]],
    )

    # Req B: Needs "required-label: true", adds "pg=1" to the node upon scheduling.
    req_b = ResourceRequestUtil.make(
        {"CPU": 1},
        constraints=[(ANTI_AFFINITY, "pg", "1")],
        label_selectors=[
            [("required-label", LabelSelectorOperator.LABEL_OPERATOR_IN, ["true"])]
        ],
    )

    # Manually group the requests to force an interleaved [A, B, A] ordering.
    req_a_grouped = ResourceRequestUtil.group_by_count([req_a])[0]
    req_b_grouped = ResourceRequestUtil.group_by_count([req_b])[0]
    resource_requests = [req_a_grouped, req_b_grouped, req_a_grouped]

    request = SchedulingRequest(
        disable_launch_config_check=False,
        node_type_configs=node_type_configs,
        resource_requests=resource_requests,
        current_instances=instances,
        max_num_nodes=1,
    )

    reply = scheduler.schedule(request)

    # Expected Sequence of Events:
    # 1. Req A1 evaluates -> fails (no pg=1 on node). Caches shape A.
    # 2. Req B evaluates -> succeeds. Mutates node state to add pg=1. Clears cache.
    # 3. Req A2 evaluates -> Cache miss. Succeeds because node now has pg=1.

    # Only the first Request A should have been marked infeasible.
    assert len(reply.infeasible_resource_requests) == 1

    # The scheduled node should have launched 0 new nodes (everything fit on the existing node)
    to_launch, _ = _launch_and_terminate(reply)
    assert to_launch == {}


def test_identical_node_state_caching():
    """
    Test that the scheduler avoids redundant deepcopies and simulations
    for nodes with identical states.
    """
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 4},
            min_worker_nodes=0,
            max_worker_nodes=100,
        ),
    }

    # Create 100 identical pending nodes
    instances = []
    for i in range(100):
        instances.append(
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type="type_1",
                    status=Instance.REQUESTED,
                    instance_id=f"pending-{i}",
                )
            )
        )

    # Submit a single request that requires 1 CPU
    resource_requests = [ResourceRequestUtil.make({"CPU": 1})]

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=resource_requests,
        instances=instances,
        max_num_nodes=100,
    )

    # Track how many times try_schedule is actually called on a node
    orig_try_schedule = SchedulingNode.try_schedule
    with patch.object(
        SchedulingNode,
        "try_schedule",
        autospec=True,
        side_effect=orig_try_schedule,
    ) as mock_try_schedule:

        reply = scheduler.schedule(request)

        # The scheduler should evaluate exactly one of the 100 identical pending nodes
        assert mock_try_schedule.call_count == 1

        # It should successfully schedule the task without needing to launch any new nodes,
        # because it used the first pending node.
        to_launch, _ = _launch_and_terminate(reply)
        assert to_launch == {}
        assert len(reply.infeasible_resource_requests) == 0


def test_ippr_resize_to_maximum_capacity():
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    # Existing running node
    instance = make_autoscaler_instance(
        ray_node=NodeState(
            ray_node_type_name="type_1",
            available_resources={"CPU": 1},
            total_resources={"CPU": 1},
            node_id=b"r1",
        ),
        im_instance=Instance(
            instance_type="type_1",
            status=Instance.RAY_RUNNING,
            instance_id="i-1",
            node_id="r1",
        ),
        cloud_instance_id="pod-1",
    )

    # IPPR limits/specs and provider suggestion to upsize CPU to 2
    ippr_specs = IPPRSpecs(
        groups={
            "type_1": IPPRGroupSpec(
                min_cpu=1,
                max_cpu=4,
                min_memory=1 * 1024 * 1024 * 1024,
                max_memory=8 * 1024 * 1024 * 1024,
                resize_timeout=60,
            )
        }
    )
    ippr_status = IPPRStatus(
        cloud_instance_id="pod-1",
        spec=ippr_specs.groups["type_1"],
        current_cpu=1,
        current_memory=1 * 1024 * 1024 * 1024,
        desired_cpu=1,
        desired_memory=1 * 1024 * 1024 * 1024,
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 2})],
        instances=[instance],
        ippr_specs=ippr_specs,
        ippr_statuses={"pod-1": ippr_status},
    )

    reply = scheduler.schedule(request)
    # Scheduler should issue one IPPR action with desired set to suggested values
    assert len(reply.to_ippr) == 1
    assert reply.to_ippr[0].cloud_instance_id == "pod-1"
    assert reply.to_ippr[0].desired_cpu == 4.0
    assert reply.to_ippr[0].desired_memory == 8 * 1024 * 1024 * 1024
    assert reply.to_launch == []


def test_ippr_resize_scale_out_if_one_ippr_is_new():
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    # Existing running node
    instance = make_autoscaler_instance(
        ray_node=NodeState(
            ray_node_type_name="type_1",
            available_resources={"CPU": 1},
            total_resources={"CPU": 1},
            node_id=b"r1",
        ),
        im_instance=Instance(
            instance_type="type_1",
            status=Instance.RAY_RUNNING,
            instance_id="i-1",
            node_id="r1",
        ),
        cloud_instance_id="pod-1",
    )

    # IPPR limits/specs and provider suggestion to upsize CPU to 2
    ippr_specs = IPPRSpecs(
        groups={
            "type_1": IPPRGroupSpec(
                min_cpu=1,
                max_cpu=4,
                min_memory=1 * 1024 * 1024 * 1024,
                max_memory=8 * 1024 * 1024 * 1024,
                resize_timeout=60,
            )
        }
    )
    ippr_status = IPPRStatus(
        cloud_instance_id="pod-1",
        spec=ippr_specs.groups["type_1"],
        current_cpu=1,
        current_memory=1 * 1024 * 1024 * 1024,
        desired_cpu=1,
        desired_memory=1 * 1024 * 1024 * 1024,
        k8s_resize_status="new",  # error or timeout will be rollback with a new IPPR action
        raylet_id="r1",
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 2})],
        instances=[instance],
        ippr_specs=ippr_specs,
        ippr_statuses={"pod-1": ippr_status},
    )

    reply = scheduler.schedule(request)
    # Scheduler should issue a new IPPR for the rollback.
    assert len(reply.to_ippr) == 1
    assert reply.to_ippr[0].cloud_instance_id == "pod-1"
    assert reply.to_ippr[0].desired_cpu == 1
    assert reply.to_ippr[0].desired_memory == 1 * 1024 * 1024 * 1024
    # Scheduler should scale out a new node
    to_launch, _ = _launch_and_terminate(reply)
    assert to_launch == {"type_1": 1}


def test_ippr_resize_scale_out_if_one_ippr_is_inprogress():
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    # Existing running node
    instance = make_autoscaler_instance(
        ray_node=NodeState(
            ray_node_type_name="type_1",
            available_resources={"CPU": 1},
            total_resources={"CPU": 1},
            node_id=b"r1",
        ),
        im_instance=Instance(
            instance_type="type_1",
            status=Instance.RAY_RUNNING,
            instance_id="i-1",
            node_id="r1",
        ),
        cloud_instance_id="pod-1",
    )

    # IPPR limits/specs and provider suggestion to upsize CPU to 2
    ippr_specs = IPPRSpecs(
        groups={
            "type_1": IPPRGroupSpec(
                min_cpu=1,
                max_cpu=4,
                min_memory=1 * 1024 * 1024 * 1024,
                max_memory=8 * 1024 * 1024 * 1024,
                resize_timeout=60,
            )
        }
    )
    ippr_status = IPPRStatus(
        cloud_instance_id="pod-1",
        spec=ippr_specs.groups["type_1"],
        current_cpu=1,
        current_memory=1 * 1024 * 1024 * 1024,
        desired_cpu=2,
        desired_memory=2 * 1024 * 1024 * 1024,
        k8s_resize_status="inprogress",
        raylet_id="r1",
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 4})],
        instances=[instance],
        ippr_specs=ippr_specs,
        ippr_statuses={"pod-1": ippr_status},
    )

    reply = scheduler.schedule(request)
    # Scheduler should not issue new IPPR action because the IPPR is in progress
    assert len(reply.to_ippr) == 0
    # Scheduler should scale out a new node
    to_launch, _ = _launch_and_terminate(reply)
    assert to_launch == {"type_1": 1}


def test_ippr_in_progress_exposes_desired_capacity_avoids_launch():
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    # Existing running node with an in-progress resize to CPU=4
    instance = make_autoscaler_instance(
        ray_node=NodeState(
            ray_node_type_name="type_1",
            available_resources={"CPU": 1},
            total_resources={"CPU": 1},
            node_id=b"r1",
        ),
        im_instance=Instance(
            instance_type="type_1",
            status=Instance.RAY_RUNNING,
            instance_id="i-1",
            node_id="r1",
        ),
        cloud_instance_id="pod-1",
    )

    ippr_specs = IPPRSpecs(
        groups={
            "type_1": IPPRGroupSpec(
                min_cpu=1,
                max_cpu=4,
                min_memory=1 * 1024 * 1024 * 1024,
                max_memory=8 * 1024 * 1024 * 1024,
                resize_timeout=60,
            )
        }
    )
    ippr_status = IPPRStatus(
        cloud_instance_id="pod-1",
        spec=ippr_specs.groups["type_1"],
        current_cpu=1,
        current_memory=1 * 1024 * 1024 * 1024,
        desired_cpu=4,
        desired_memory=8 * 1024 * 1024 * 1024,
        resizing_at=int(time.time()),
        k8s_resize_status="inprogress",
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 2})],
        instances=[instance],
        ippr_specs=ippr_specs,
        ippr_statuses={"pod-1": ippr_status},
    )

    reply = scheduler.schedule(request)
    # The scheduler should fit the 2-CPU request on the existing node (using desired capacity)
    assert reply.to_launch == []
    assert reply.to_ippr == []  # already in progress, no new IPPR action


def test_ippr_does_not_resize_pending_node_without_ray_node_id():
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    # Existing pending node has no ray_node_id yet.
    instance = make_autoscaler_instance(
        im_instance=Instance(
            instance_type="type_1",
            status=Instance.ALLOCATED,
            instance_id="i-1",
        ),
        cloud_instance_id="pod-1",
    )

    ippr_specs = IPPRSpecs(
        groups={
            "type_1": IPPRGroupSpec(
                min_cpu=1,
                max_cpu=4,
                min_memory=1 * 1024 * 1024 * 1024,
                max_memory=8 * 1024 * 1024 * 1024,
                resize_timeout=60,
            )
        }
    )
    ippr_status = IPPRStatus(
        cloud_instance_id="pod-1",
        spec=ippr_specs.groups["type_1"],
        current_cpu=1,
        current_memory=1 * 1024 * 1024 * 1024,
        desired_cpu=1,
        desired_memory=1 * 1024 * 1024 * 1024,
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 2})],
        instances=[instance],
        ippr_specs=ippr_specs,
        ippr_statuses={"pod-1": ippr_status},
    )

    reply = scheduler.schedule(request)
    # Pending nodes without a ray_node_id should not be selected for IPPR.
    assert reply.to_ippr == []
    # Scheduler should also not launch a new node since the pending node could fulfill the request after IPPR.
    to_launch, _ = _launch_and_terminate(reply)
    assert to_launch == {}


def test_ippr_capacity_of_unselected_candidates_not_modified():
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    instances = [
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_1",
                available_resources={"CPU": 1},
                total_resources={"CPU": 1},
                node_id=b"r1",
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                instance_id="i-1",
                node_id="r1",
            ),
            cloud_instance_id="pod-1",
        ),
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_1",
                available_resources={"CPU": 1},
                total_resources={"CPU": 1},
                node_id=b"r2",
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                instance_id="i-2",
                node_id="r2",
            ),
            cloud_instance_id="pod-2",
        ),
        make_autoscaler_instance(
            ray_node=NodeState(
                ray_node_type_name="type_1",
                available_resources={"CPU": 1},
                total_resources={"CPU": 1},
                node_id=b"r3",
                idle_duration_ms=10_000,
            ),
            im_instance=Instance(
                instance_type="type_1",
                status=Instance.RAY_RUNNING,
                instance_id="i-3",
                node_id="r3",
            ),
            cloud_instance_id="pod-3",
        ),
    ]

    ippr_specs = IPPRSpecs(
        groups={
            "type_1": IPPRGroupSpec(
                min_cpu=1,
                max_cpu=4,
                min_memory=1 * 1024 * 1024 * 1024,
                max_memory=8 * 1024 * 1024 * 1024,
                resize_timeout=60,
            )
        }
    )
    ippr_statuses = {
        "pod-1": IPPRStatus(
            cloud_instance_id="pod-1",
            spec=ippr_specs.groups["type_1"],
            current_cpu=1,
            current_memory=1 * 1024 * 1024 * 1024,
            desired_cpu=1,
            desired_memory=1 * 1024 * 1024 * 1024,
        ),
        "pod-2": IPPRStatus(
            cloud_instance_id="pod-2",
            spec=ippr_specs.groups["type_1"],
            current_cpu=1,
            current_memory=1 * 1024 * 1024 * 1024,
            desired_cpu=1,
            desired_memory=1 * 1024 * 1024 * 1024,
        ),
    }

    request = sched_request(
        node_type_configs=node_type_configs,
        gang_resource_requests=[[ResourceRequestUtil.make({"CPU": 2})]],
        instances=instances,
        idle_timeout_s=0,
        ippr_specs=ippr_specs,
        ippr_statuses=ippr_statuses,
    )

    reply = scheduler.schedule(request)

    assert reply.to_launch == []
    # Only one IPPR candidate is selected for this gang request.
    assert len(reply.to_ippr) == 1
    assert {status.cloud_instance_id for status in reply.to_ippr} == {"pod-1"}
    assert {status.desired_cpu for status in reply.to_ippr} == {4.0}
    _, to_terminate = _launch_and_terminate(reply)
    assert [instance_id for instance_id, _, _ in to_terminate] == ["i-3"]
    # if pod-2 is accidentally selected for IPPR (it should not be),
    # the cluster resources should be bigger than 5.0
    assert reply.cluster_resources["CPU"] == 5.0


def test_ippr_max_limits_affect_new_node_capacity():
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    # No existing instances; IPPR max allows new nodes to expose larger capacity
    ippr_specs = IPPRSpecs(
        groups={
            "type_1": IPPRGroupSpec(
                min_cpu=1,
                max_cpu=4,
                min_memory=1 * 1024 * 1024 * 1024,
                max_memory=4 * 1024 * 1024 * 1024,
                resize_timeout=60,
            )
        }
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})] * 4,
        ippr_specs=ippr_specs,
    )

    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)
    # With IPPR max=4, all four 1-CPU bundles should fit on a single launched node
    assert to_launch == {"type_1": 1}
    assert reply.to_ippr == []


def test_ippr_max_limits_affect_new_node_capacity_2():
    scheduler = ResourceDemandScheduler(event_logger)

    node_type_configs = {
        "type_1": NodeTypeConfig(
            name="type_1",
            resources={"CPU": 1},
            min_worker_nodes=0,
            max_worker_nodes=10,
        ),
    }

    ippr_specs = IPPRSpecs(
        groups={
            "type_1": IPPRGroupSpec(
                min_cpu=1,
                max_cpu=4,
                min_memory=1 * 1024 * 1024 * 1024,
                max_memory=4 * 1024 * 1024 * 1024,
                resize_timeout=60,
            )
        }
    )

    request = sched_request(
        node_type_configs=node_type_configs,
        resource_requests=[ResourceRequestUtil.make({"CPU": 1})] * 6,
        ippr_specs=ippr_specs,
    )

    reply = scheduler.schedule(request)
    to_launch, _ = _launch_and_terminate(reply)

    # Each launched node should be evaluated with IPPR max=4 CPU capacity:
    # six 1-CPU bundles should require exactly two new nodes, not three.
    assert to_launch == {"type_1": 2}
    assert reply.to_ippr == []


class TestSchedulerPerformanceOptimizations:
    """Tests for large-cluster performance optimizations."""

    def test_precompute_serializes_once_per_unique_request(self, monkeypatch):
        """The same request object repeated count times should be serialized once."""
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 10, "memory": 100},
                min_worker_nodes=0,
                max_worker_nodes=100,
            ),
        }
        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=[ResourceRequestUtil.make({"CPU": 1})] * 10,
        )
        # Patch after sched_request: group_by_count inside it serializes each
        # request legitimately, which would skew the count below.
        calls = 0
        serialized_ids = set()
        orig = ResourceRequest.SerializeToString

        def counting_serialize(self, deterministic=None):
            nonlocal calls
            calls += 1
            serialized_ids.add(id(self))
            return orig(self, deterministic=deterministic)

        monkeypatch.setattr(ResourceRequest, "SerializeToString", counting_serialize)
        ResourceDemandScheduler(event_logger).schedule(request)
        assert calls == 1 and len(serialized_ids) == 1

    def test_quick_reject_skips_exhausted_nodes(self):
        """Nodes with no available resources should be skipped without deepcopy."""
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 10, "memory": 100},
                min_worker_nodes=0,
                max_worker_nodes=100,
            ),
        }
        # Create instances where all resources are allocated (available = 0).
        instances = []
        for i in range(50):
            instances.append(
                make_autoscaler_instance(
                    im_instance=Instance(
                        instance_type="type_1",
                        status=Instance.RAY_RUNNING,
                        instance_id=f"type_1-{i}",
                        node_id=f"r{i}type_1",
                    ),
                    ray_node=NodeState(
                        node_id=f"r{i}type_1".encode("utf-8"),
                        ray_node_type_name="type_1",
                        available_resources={},  # All resources used up
                        total_resources={"CPU": 10, "memory": 100},
                        idle_duration_ms=0,
                        status=NodeStatus.RUNNING,
                    ),
                    cloud_instance_id=f"c-type_1-{i}",
                )
            )

        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=[ResourceRequestUtil.make({"CPU": 2})] * 10,
            instances=instances,
        )
        reply = ResourceDemandScheduler(event_logger).schedule(request)
        to_launch, _ = _launch_and_terminate(reply)
        # Should launch new nodes since existing are exhausted.
        assert to_launch == {"type_1": 2}

    def test_quick_reject_partial_resources(self):
        """Nodes with some resources but below minimum demand are skipped."""
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 10, "memory": 100},
                min_worker_nodes=0,
                max_worker_nodes=100,
            ),
        }
        # Node has 1 CPU available but all requests need 4 CPU.
        instances = []
        for i in range(10):
            instances.append(
                make_autoscaler_instance(
                    im_instance=Instance(
                        instance_type="type_1",
                        status=Instance.RAY_RUNNING,
                        instance_id=f"type_1-{i}",
                        node_id=f"r{i}type_1",
                    ),
                    ray_node=NodeState(
                        node_id=f"r{i}type_1".encode("utf-8"),
                        ray_node_type_name="type_1",
                        available_resources={"CPU": 1, "memory": 10},
                        total_resources={"CPU": 10, "memory": 100},
                        idle_duration_ms=0,
                        status=NodeStatus.RUNNING,
                    ),
                    cloud_instance_id=f"c-type_1-{i}",
                )
            )

        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=[ResourceRequestUtil.make({"CPU": 4})] * 5,
            instances=instances,
        )
        reply = ResourceDemandScheduler(event_logger).schedule(request)
        to_launch, _ = _launch_and_terminate(reply)
        # All existing nodes have < 4 CPU available, must launch new.
        # 5 requests × 4 CPU each, new nodes have 10 CPU → fits 2 per node → need 3.
        assert to_launch == {"type_1": 3}

    def test_quick_reject_does_not_skip_feasible_nodes(self):
        """Nodes with sufficient resources should still be scheduled on."""
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 10, "memory": 100},
                min_worker_nodes=0,
                max_worker_nodes=100,
            ),
        }
        # Nodes have plenty of resources.
        instances = []
        for i in range(5):
            instances.append(
                make_autoscaler_instance(
                    im_instance=Instance(
                        instance_type="type_1",
                        status=Instance.RAY_RUNNING,
                        instance_id=f"type_1-{i}",
                        node_id=f"r{i}type_1",
                    ),
                    ray_node=NodeState(
                        node_id=f"r{i}type_1".encode("utf-8"),
                        ray_node_type_name="type_1",
                        available_resources={"CPU": 10, "memory": 100},
                        total_resources={"CPU": 10, "memory": 100},
                        idle_duration_ms=0,
                        status=NodeStatus.RUNNING,
                    ),
                    cloud_instance_id=f"c-type_1-{i}",
                )
            )

        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=[ResourceRequestUtil.make({"CPU": 2})] * 10,
            instances=instances,
        )
        reply = ResourceDemandScheduler(event_logger).schedule(request)
        to_launch, _ = _launch_and_terminate(reply)
        # Existing nodes can handle all requests (5 nodes × 10 CPU ÷ 2 CPU = 25 slots).
        assert to_launch == {}

    def test_quick_reject_cpu_exhausted_but_memory_available(self):
        """Nodes with CPU exhausted but memory available should be skipped."""
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 1, "memory": 1000},
                min_worker_nodes=0,
                max_worker_nodes=100,
            ),
        }
        # CPU is fully used but memory is abundant.
        instances = []
        for i in range(50):
            instances.append(
                make_autoscaler_instance(
                    im_instance=Instance(
                        instance_type="type_1",
                        status=Instance.RAY_RUNNING,
                        instance_id=f"type_1-{i}",
                        node_id=f"r{i}type_1",
                    ),
                    ray_node=NodeState(
                        node_id=f"r{i}type_1".encode("utf-8"),
                        ray_node_type_name="type_1",
                        available_resources={"CPU": 0, "memory": 800},
                        total_resources={"CPU": 1, "memory": 1000},
                        idle_duration_ms=0,
                        status=NodeStatus.RUNNING,
                    ),
                    cloud_instance_id=f"c-type_1-{i}",
                )
            )

        # All requests need both CPU and memory.
        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=[ResourceRequestUtil.make({"CPU": 0.2, "memory": 30})]
            * 10,
            instances=instances,
        )
        reply = ResourceDemandScheduler(event_logger).schedule(request)
        to_launch, _ = _launch_and_terminate(reply)
        # 50 nodes have CPU=0, no request (needing CPU=0.2) can fit.
        # 10 requests * 0.2 CPU, each new node has 1 CPU -> need 2 nodes.
        assert to_launch == {"type_1": 2}

    def test_quick_reject_mixed_shapes_or_across_shapes(self):
        """Nodes kept if they can fit at least one request shape (OR across shapes).

        Scenario: two types of requests with different resource shapes.
        - Shape A: {CPU: 2} (CPU-only)
        - Shape B: {GPU: 1} (GPU-only)
        Nodes have CPU available but no GPU. They should NOT be rejected because
        shape A can still fit (OR across shapes keeps the node).
        """
        node_type_configs = {
            "type_cpu": NodeTypeConfig(
                name="type_cpu",
                resources={"CPU": 8},
                min_worker_nodes=0,
                max_worker_nodes=100,
            ),
            "type_gpu": NodeTypeConfig(
                name="type_gpu",
                resources={"CPU": 4, "GPU": 1},
                min_worker_nodes=0,
                max_worker_nodes=100,
            ),
        }
        # CPU nodes with available CPU but no GPU.
        instances = []
        for i in range(3):
            instances.append(
                make_autoscaler_instance(
                    im_instance=Instance(
                        instance_type="type_cpu",
                        status=Instance.RAY_RUNNING,
                        instance_id=f"type_cpu-{i}",
                        node_id=f"r{i}type_cpu",
                    ),
                    ray_node=NodeState(
                        node_id=f"r{i}type_cpu".encode("utf-8"),
                        ray_node_type_name="type_cpu",
                        available_resources={"CPU": 4},
                        total_resources={"CPU": 8},
                        idle_duration_ms=0,
                        status=NodeStatus.RUNNING,
                    ),
                    cloud_instance_id=f"c-type_cpu-{i}",
                )
            )

        # Mix of CPU-only and GPU-only requests.
        resource_requests = [ResourceRequestUtil.make({"CPU": 2})] * 4 + [
            ResourceRequestUtil.make({"GPU": 1})
        ] * 2
        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=resource_requests,
            instances=instances,
        )
        reply = ResourceDemandScheduler(event_logger).schedule(request)
        to_launch, _ = _launch_and_terminate(reply)
        # CPU requests: 4 × 2 CPU = 8 CPU needed. 3 nodes × 4 CPU avail = 12 CPU.
        # Existing CPU nodes can handle all CPU requests (no new CPU nodes needed).
        # GPU requests: 2 × 1 GPU. No existing node has GPU → need new GPU nodes.
        # type_gpu has 1 GPU each → need 2 GPU nodes.
        assert to_launch == {"type_gpu": 2}

    def test_quick_reject_mixed_shapes_all_exhausted(self):
        """Nodes rejected when they cannot fit ANY request shape.

        Scenario: two types of requests with different resource shapes.
        - Shape A: {CPU: 2, memory: 100}
        - Shape B: {GPU: 1}
        Nodes have CPU=0 (exhausted) and no GPU. Neither shape can fit, so the
        node should be rejected by the pre-filter.
        """
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 4, "memory": 500},
                min_worker_nodes=0,
                max_worker_nodes=100,
            ),
            "type_gpu": NodeTypeConfig(
                name="type_gpu",
                resources={"CPU": 1, "GPU": 1, "memory": 500},
                min_worker_nodes=0,
                max_worker_nodes=100,
            ),
        }
        # Nodes with CPU exhausted, plenty of memory, no GPU.
        instances = []
        for i in range(5):
            instances.append(
                make_autoscaler_instance(
                    im_instance=Instance(
                        instance_type="type_1",
                        status=Instance.RAY_RUNNING,
                        instance_id=f"type_1-{i}",
                        node_id=f"r{i}type_1",
                    ),
                    ray_node=NodeState(
                        node_id=f"r{i}type_1".encode("utf-8"),
                        ray_node_type_name="type_1",
                        available_resources={"CPU": 0, "memory": 400},
                        total_resources={"CPU": 4, "memory": 500},
                        idle_duration_ms=0,
                        status=NodeStatus.RUNNING,
                    ),
                    cloud_instance_id=f"c-type_1-{i}",
                )
            )

        # Shape A needs CPU+memory; Shape B needs GPU.
        # Existing nodes have CPU=0 (fails shape A) and no GPU (fails shape B).
        resource_requests = [
            ResourceRequestUtil.make({"CPU": 2, "memory": 100})
        ] * 3 + [ResourceRequestUtil.make({"GPU": 1})] * 2
        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=resource_requests,
            instances=instances,
        )
        reply = ResourceDemandScheduler(event_logger).schedule(request)
        to_launch, _ = _launch_and_terminate(reply)
        # All existing nodes are rejected (can't fit shape A or B).
        # Shape A: 3 × {CPU:2, memory:100}. type_1 has 4 CPU, 500 mem → fits 2/node → need 2.
        # Shape B: 2 × {GPU:1}. type_gpu has 1 GPU each (CPU=1 can't fit shape A) → need 2.
        assert to_launch == {"type_1": 2, "type_gpu": 2}

    def test_quick_reject_keeps_nodes_for_zero_resource_requests(self):
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 1, "memory": 1000},
                min_worker_nodes=0,
                # Cluster is already at its configured maximum.
                max_worker_nodes=5,
            ),
        }
        instances = []
        for i in range(5):
            instances.append(
                make_autoscaler_instance(
                    im_instance=Instance(
                        instance_type="type_1",
                        status=Instance.RAY_RUNNING,
                        instance_id=f"type_1-{i}",
                        node_id=f"r{i}type_1",
                    ),
                    ray_node=NodeState(
                        node_id=f"r{i}type_1".encode("utf-8"),
                        ray_node_type_name="type_1",
                        available_resources={"CPU": 0, "memory": 800},
                        total_resources={"CPU": 1, "memory": 1000},
                        idle_duration_ms=0,
                        status=NodeStatus.RUNNING,
                    ),
                    cloud_instance_id=f"c-type_1-{i}",
                )
            )
        # 3 CPU requests that genuinely cannot be placed (every node has CPU=0
        # and the cluster is at max_worker_nodes), plus 2 zero-resource
        # requests that fit on any of the 5 existing nodes.
        resource_requests = [
            ResourceRequestUtil.make({"CPU": 0.2, "memory": 30})
        ] * 3 + [ResourceRequestUtil.make({})] * 2
        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=resource_requests,
            instances=instances,
        )
        reply = ResourceDemandScheduler(event_logger).schedule(request)
        to_launch, _ = _launch_and_terminate(reply)
        # At max_worker_nodes, so nothing can be launched either way.
        assert to_launch == {}
        # Only the 3 CPU requests are infeasible. The 2 zero-resource requests
        # must be placed on the existing nodes, not reported as unschedulable.
        assert len(reply.infeasible_resource_requests) == 3

    def test_quick_reject_keeps_nodes_for_implicit_resource_requests(self):
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 1, "memory": 1000},
                min_worker_nodes=0,
                # Cluster is already at its configured maximum.
                max_worker_nodes=5,
            ),
        }
        instances = []
        for i in range(5):
            instances.append(
                make_autoscaler_instance(
                    im_instance=Instance(
                        instance_type="type_1",
                        status=Instance.RAY_RUNNING,
                        instance_id=f"type_1-{i}",
                        node_id=f"r{i}type_1",
                    ),
                    ray_node=NodeState(
                        node_id=f"r{i}type_1".encode("utf-8"),
                        ray_node_type_name="type_1",
                        available_resources={"CPU": 0, "memory": 800},
                        total_resources={"CPU": 1, "memory": 1000},
                        idle_duration_ms=0,
                        status=NodeStatus.RUNNING,
                    ),
                    cloud_instance_id=f"c-type_1-{i}",
                )
            )
        # 3 CPU requests that cannot be placed (every node has CPU=0 and the
        # cluster is at max_worker_nodes), plus one implicit-resource request
        # that every node satisfies implicitly (nodes do not list implicit
        # keys in available_resources).
        implicit_resource = ray._raylet.IMPLICIT_RESOURCE_PREFIX + "a"
        resource_requests = [
            ResourceRequestUtil.make({"CPU": 0.2, "memory": 30})
        ] * 3 + [ResourceRequestUtil.make({implicit_resource: 1})]
        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=resource_requests,
            instances=instances,
        )
        reply = ResourceDemandScheduler(event_logger).schedule(request)
        to_launch, _ = _launch_and_terminate(reply)
        # At max_worker_nodes, so nothing can be launched either way.
        assert to_launch == {}
        # Only the 3 CPU requests are infeasible. The implicit-resource request
        # must be placed on an existing node, not reported as unschedulable.
        assert len(reply.infeasible_resource_requests) == 3


class TestPrecomputeSerializeKeys:
    """Tests for precomputed shape_keys optimization in try_schedule."""

    def test_precomputed_keys_produce_same_result_as_fallback(self):
        """try_schedule with precomputed shape_keys gives identical results to fallback."""
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 4},
                min_worker_nodes=0,
                max_worker_nodes=10,
            ),
        }

        node = SchedulingNode.from_node_config(
            node_config=node_type_configs["type_1"],
            status=SchedulingNodeStatus.SCHEDULABLE,
            node_kind=NodeKind.WORKER,
        )
        requests = [ResourceRequestUtil.make({"CPU": 1}) for _ in range(6)]

        # Run without shape_keys (fallback path).
        import copy

        node_copy1 = copy.deepcopy(node)
        remaining1, score1, constrained1 = node_copy1.try_schedule(
            requests, ResourceRequestSource.PENDING_DEMAND
        )

        # Run with precomputed shape_keys.
        shape_keys = {id(r): r.SerializeToString(deterministic=True) for r in requests}
        node_copy2 = copy.deepcopy(node)
        remaining2, score2, constrained2 = node_copy2.try_schedule(
            requests, ResourceRequestSource.PENDING_DEMAND, shape_keys
        )

        assert len(remaining1) == len(remaining2)
        assert score1 == score2
        assert constrained1 is False and constrained2 is False
        # 4 CPU node fits 4 requests, 2 remain.
        assert len(remaining1) == 2

    def test_precomputed_keys_fallback_on_missing_id(self):
        """If a request id is not in shape_keys, fallback to SerializeToString."""
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 2},
                min_worker_nodes=0,
                max_worker_nodes=10,
            ),
        }

        node = SchedulingNode.from_node_config(
            node_config=node_type_configs["type_1"],
            status=SchedulingNodeStatus.SCHEDULABLE,
            node_kind=NodeKind.WORKER,
        )
        requests = [ResourceRequestUtil.make({"CPU": 1}) for _ in range(3)]

        # Intentionally pass an empty shape_keys dict — all ids will miss.
        shape_keys = {}
        import copy

        node_copy = copy.deepcopy(node)
        remaining, score, constrained = node_copy.try_schedule(
            requests, ResourceRequestSource.PENDING_DEMAND, shape_keys
        )

        # Should still work via fallback: 2 CPU fits 2 requests, 1 remains.
        assert len(remaining) == 1
        assert len(score) == 4 and constrained is False

    def test_precomputed_keys_with_duplicate_objects(self):
        """Duplicate request objects (same id) work correctly with shape_keys."""
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 2},
                min_worker_nodes=0,
                max_worker_nodes=10,
            ),
        }

        node = SchedulingNode.from_node_config(
            node_config=node_type_configs["type_1"],
            status=SchedulingNodeStatus.SCHEDULABLE,
            node_kind=NodeKind.WORKER,
        )

        # Simulate ungroup_by_count: same object repeated multiple times.
        single_request = ResourceRequestUtil.make({"CPU": 1})
        requests = [single_request] * 5  # All have the same id()

        shape_keys = {
            id(single_request): single_request.SerializeToString(deterministic=True)
        }

        import copy

        node_copy = copy.deepcopy(node)
        remaining, score, constrained = node_copy.try_schedule(
            requests, ResourceRequestSource.PENDING_DEMAND, shape_keys
        )

        # 2 CPU node fits 2 requests, 3 remain.
        assert len(remaining) == 3
        assert len(score) == 4 and constrained is False

    def test_precomputed_keys_end_to_end_scheduling(self):
        """Full scheduling round with precomputed keys produces correct launch decisions."""
        node_type_configs = {
            "type_1": NodeTypeConfig(
                name="type_1",
                resources={"CPU": 4},
                min_worker_nodes=0,
                max_worker_nodes=100,
            ),
        }
        # One existing node with 2 CPU available.
        instances = [
            make_autoscaler_instance(
                ray_node=NodeState(
                    ray_node_type_name="type_1",
                    available_resources={"CPU": 2},
                    total_resources={"CPU": 4},
                    node_id=b"r1",
                ),
                im_instance=Instance(
                    instance_type="type_1",
                    status=Instance.RAY_RUNNING,
                    instance_id="1",
                    node_id="r1",
                ),
                cloud_instance_id="c-1",
            ),
        ]

        # 10 requests × 1 CPU each. Existing node fits 2, need 2 new nodes for 8.
        resource_requests = [ResourceRequestUtil.make({"CPU": 1})] * 10

        request = sched_request(
            node_type_configs=node_type_configs,
            resource_requests=resource_requests,
            instances=instances,
        )
        reply = ResourceDemandScheduler(event_logger).schedule(request)
        to_launch, _ = _launch_and_terminate(reply)
        # Existing node handles 2, remaining 8 need 8/4 = 2 new nodes.
        assert to_launch == {"type_1": 2}


def test_max_num_nodes_cancels_only_needed_min_worker_launches():
    node_type_configs = {
        "head": NodeTypeConfig(
            name="head", resources={"CPU": 1}, min_worker_nodes=0, max_worker_nodes=0
        ),
        "type_1": NodeTypeConfig(
            name="type_1", resources={"CPU": 1}, min_worker_nodes=0, max_worker_nodes=5
        ),
        "type_2": NodeTypeConfig(
            name="type_2", resources={"CPU": 1}, min_worker_nodes=2, max_worker_nodes=2
        ),
    }
    instances = []
    for i, (node_type, kind) in enumerate(
        [("head", NodeKind.HEAD)] + [("type_1", NodeKind.WORKER)] * 4
    ):
        instances.append(
            make_autoscaler_instance(
                im_instance=Instance(
                    instance_type=node_type,
                    status=Instance.RAY_RUNNING,
                    instance_id=str(i),
                    node_id=f"r{i}",
                    node_kind=kind,
                ),
                ray_node=NodeState(
                    ray_node_type_name=node_type,
                    available_resources={"CPU": 0},
                    total_resources={"CPU": 1},
                    node_id=f"r{i}".encode(),
                ),
            )
        )

    # 5 nodes are running and type_2 needs 2 more, but the cluster holds at most 6.
    request = sched_request(
        node_type_configs=node_type_configs, max_num_nodes=6, instances=instances
    )
    reply = ResourceDemandScheduler(event_logger).schedule(request)

    to_launch, to_terminate = _launch_and_terminate(reply)
    assert to_launch == {"type_2": 1}
    assert to_terminate == []


_IN = LabelSelectorOperator.LABEL_OPERATOR_IN
_NOT_IN = LabelSelectorOperator.LABEL_OPERATOR_NOT_IN
_ANTI = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY
_A_THEN_B = [[("accel", _IN, ["A"])], [("accel", _IN, ["B"])]]
_B_THEN_A = _A_THEN_B[::-1]


def _nt(
    name: str,
    resources: Mapping[str, float],
    labels: Optional[Dict[str, str]] = None,
    max_workers: int = 10,
    priority: int = 0,
) -> NodeTypeConfig:
    return NodeTypeConfig(
        name=name,
        resources=dict(resources),
        min_worker_nodes=0,
        max_worker_nodes=max_workers,
        labels=labels or {},
        priority=priority,
    )


def _nts(*specs) -> Dict[NodeType, NodeTypeConfig]:
    out: Dict[NodeType, NodeTypeConfig] = {}
    for spec in specs:
        name, cpu = spec[0], spec[1]
        accel = spec[2] if len(spec) > 2 else None
        max_w = spec[3] if len(spec) > 3 else 10
        prio = spec[4] if len(spec) > 4 else 0
        res = cpu if isinstance(cpu, dict) else {"CPU": cpu}
        lbls = accel if isinstance(accel, dict) else ({"accel": accel} if accel else {})
        out[name] = _nt(name, res, lbls, max_w, prio)
    return out


def _req(
    cpu: float = 1,
    *accels: str,
    extra: Optional[ResourceMap] = None,
    constraints=None,
    selectors=None,
) -> ResourceRequest:
    sels = (
        selectors
        if selectors is not None
        else [[("accel", _IN, [a])] if a else [] for a in accels]
    )
    return ResourceRequestUtil.make(
        {"CPU": cpu, **(extra or {})},
        constraints=constraints,
        label_selectors=sels,
    )


def _res_dict(val, default_cpu: float = 2) -> Dict[str, float]:
    if val is None:
        return {"CPU": float(default_cpu)}
    if isinstance(val, (int, float)):
        return {"CPU": float(val)}
    return {k: float(v) for k, v in val.items()}


def _make_running_instance(
    name: str,
    node_type: Optional[str] = None,
    total=None,
    avail=None,
    labels: Optional[Dict[str, str]] = None,
    dynamic_labels: Optional[Dict[str, str]] = None,
    idle_ms: int = 0,
    cloud_id: Optional[str] = None,
) -> AutoscalerInstance:
    ntype = node_type or name
    tot = _res_dict(total)
    av = dict(tot) if avail is None else _res_dict(avail)
    return make_autoscaler_instance(
        ray_node=NodeState(
            ray_node_type_name=ntype,
            available_resources=av,
            total_resources=tot,
            labels=labels or {},
            dynamic_labels=dynamic_labels or {},
            idle_duration_ms=idle_ms,
            node_id=f"r-{name}".encode(),
        ),
        im_instance=Instance(
            instance_type=ntype,
            status=Instance.RAY_RUNNING,
            instance_id=f"i-{name}",
            node_id=f"r-{name}",
        ),
        cloud_instance_id=cloud_id or f"c-{name}",
    )


def _make_running_node(
    nid: str,
    total,
    avail=None,
    labels: Optional[Dict[str, str]] = None,
) -> SchedulingNode:
    tot = _res_dict(total)
    av = dict(tot) if avail is None else _res_dict(avail)
    return SchedulingNode(
        node_type=nid,
        total_resources=tot,
        available_resources=av,
        labels=dict(labels or {}),
        status=SchedulingNodeStatus.SCHEDULABLE,
        im_instance_id=f"im-{nid}",
        im_instance_status=Instance.RAY_RUNNING,
        ray_node_id=nid,
    )


@contextmanager
def _spy_deepcopy(monkeypatch, target_node_id: Optional[str] = None):
    count = [0]
    real_deepcopy = copy.deepcopy

    def wrapped(obj, memo=None):
        if isinstance(obj, SchedulingNode) and (
            target_node_id is None or obj.ray_node_id == target_node_id
        ):
            count[0] += 1
        return real_deepcopy(obj, memo)

    with monkeypatch.context() as m:
        m.setattr(copy, "deepcopy", wrapped)
        yield count


def _run_best_node_rounds(
    nodes: List[SchedulingNode],
    requests: List[ResourceRequest],
    use_cache: bool,
    monkeypatch=None,
    spy_node_id: Optional[str] = None,
    num_committed: int = 0,
):
    src = ResourceRequestSource.PENDING_DEMAND
    ns = copy.deepcopy(nodes)
    committed = ns[:num_committed]
    uncommitted = ns[num_committed:]
    rs = list(requests)
    shape_keys = {id(r): r.SerializeToString(deterministic=True) for r in rs}
    attempts = {} if use_cache else None
    placements = []

    def drive():
        nonlocal committed, uncommitted, rs
        while rs and (committed or uncommitted):
            n_com = len(committed)
            best, rs, remaining = ResourceDemandScheduler._sched_best_node(
                rs,
                committed + uncommitted,
                src,
                {},
                {},
                shape_keys,
                attempts,
                num_committed=n_com,
            )
            if best is None:
                break
            placements.append(
                (
                    best.ray_node_id or best.im_instance_id,
                    [
                        r.SerializeToString(deterministic=True)
                        for r in best.get_sched_requests(src)
                    ],
                )
            )
            picked_committed = n_com > 0 and (
                not uncommitted or remaining[n_com - 1] is uncommitted[0]
            )
            split = n_com - 1 if picked_committed else n_com
            committed = remaining[:split]
            uncommitted = remaining[split:]
            avail = best.get_available_resources(src)
            if any(best._schedulable_selector(r, avail) is not None for r in rs):
                if num_committed > 0:
                    committed.append(best)
                else:
                    uncommitted.insert(0, best)

    if monkeypatch is not None and spy_node_id is not None:
        with _spy_deepcopy(monkeypatch, spy_node_id) as copies:
            drive()
        spy_count = copies[0]
    else:
        drive()
        spy_count = 0
    return (
        placements,
        [r.SerializeToString(deterministic=True) for r in rs],
        spy_count,
    )


@pytest.mark.parametrize(
    "node_cpu,max_type_b,max_num_nodes,request_cpus,expected_launch",
    [
        (2, 10, None, [1], {"type_a": 1, "type_b": 1}),
        (2, 0, None, [1], {"type_a": 1}),
        (2, 10, 1, [1], {"type_a": 1}),
        (4, 10, None, [2, 1], {"type_a": 1, "type_b": 1}),
    ],
)
def test_label_selector_fallback_new_nodes(
    node_cpu, max_type_b, max_num_nodes, request_cpus, expected_launch
):
    cfgs = _nts(("type_a", node_cpu, "A"), ("type_b", node_cpu, "B", max_type_b))
    requests = [
        _req(cpu, selectors=s) for cpu in request_cpus for s in (_A_THEN_B, _B_THEN_A)
    ]
    reply = ResourceDemandScheduler(event_logger).schedule(
        sched_request(cfgs, max_num_nodes=max_num_nodes, resource_requests=requests)
    )
    assert _launch_and_terminate(reply)[0] == expected_launch
    assert not reply.infeasible_resource_requests


def test_label_selector_existing_nodes_fallback_and_revisit():
    """Verify running nodes honor primary preference, preserve idle primaries over
    empty fallbacks, fall back when primaries fill, and revisit deferred capacity."""
    src = ResourceRequestSource.PENDING_DEMAND
    scheduler = ResourceDemandScheduler(event_logger)

    # 1. Opposing [A, B] and [B, A] each land on their running primary node.
    cfgs_ab = _nts(("type_a", 2, "A"), ("type_b", 2, "B"))
    reply = scheduler.schedule(
        sched_request(
            node_type_configs=cfgs_ab,
            resource_requests=[_req(1, selectors=s) for s in (_A_THEN_B, _B_THEN_A)],
            instances=[
                _make_running_instance(
                    a, f"type_{a.lower()}", 2, labels={"accel": a}, idle_ms=10
                )
                for a in ("A", "B")
            ],
            idle_timeout_s=0,
        )
    )
    assert _launch_and_terminate(reply) == ({}, [])
    assert not reply.infeasible_resource_requests

    # 2. [accel=A, {}] lands on idle primary A (2 CPU) rather than larger B (4 CPU),
    # spills onto B when A is full, and leaves a strict [accel=A] request infeasible.
    cfgs_idle = _nts(("A", 2, "A", 1), ("B", 4, "B", 1))
    insts_idle = [
        _make_running_instance("A", "A", 2, labels={"accel": "A"}, idle_ms=10),
        _make_running_instance("B", "B", 4, labels={"accel": "B"}, idle_ms=10),
    ]
    r_a_any, r_a_strict, r_b = _req(2, "A", ""), _req(2, "A"), _req(2, "B")
    sreq_idle = sched_request(
        cfgs_idle,
        resource_requests=[r_b, r_a_any],
        instances=insts_idle,
        idle_timeout_s=0,
    )
    assert _launch_and_terminate(scheduler.schedule(sreq_idle)) == ({}, [])

    for req_list, expected_inf, expected_per_node in [
        ([r_b, r_a_any, r_a_any], [], {"A": 1, "B": 2}),
        ([r_b, r_a_strict, r_a_strict], [r_a_strict], {"A": 1, "B": 1}),
    ]:
        ctx = ResourceDemandScheduler.ScheduleContext.from_schedule_request(sreq_idle)
        nodes_out, inf_out = ResourceDemandScheduler._try_schedule(ctx, req_list, src)
        assert inf_out == expected_inf
        assert {
            n.node_type: len(n.get_sched_requests(src)) for n in nodes_out
        } == expected_per_node

        # 3. Existing node A picked in Round 1 stays a candidate via _can_host_more and
        # hosts a deferred [B, A] fallback request once running node B is full.
    res_revisit = {"A": {"CPU": 2, "special": 1}, "B": {"CPU": 1}}
    reply_revisit = scheduler.schedule(
        sched_request(
            node_type_configs={
                k: _nt(k, res, {"accel": k}, max_workers=1)
                for k, res in res_revisit.items()
            },
            instances=[
                _make_running_instance(k, k, res, labels={"accel": k})
                for k, res in res_revisit.items()
            ],
            resource_requests=[
                _req(1, "A", extra={"special": 1}),
                _req(1, "B", "A"),
                _req(1, "B", "A"),
            ],
        )
    )
    assert _launch_and_terminate(reply_revisit)[0] == {}
    assert not reply_revisit.infeasible_resource_requests


@pytest.mark.parametrize(
    "pod_specs,reqs,expected_ippr,expected_cluster_cpu",
    [
        # 1. Resized pod-A stays a candidate and hosts `special` work in Round 3.
        (
            [("A", 4, {"special": 2}, {"accel": "A"}), ("B", 4, {}, {"accel": "B"})],
            [
                _req(2, "A", extra={"special": 1}),
                _req(1, "B", "A"),
                _req(1, extra={"special": 1}),
            ],
            [("pod-A", 4), ("pod-B", 4)],
            8,
        ),
        # 2. Early loop exit retains pod-A in resized_ippr and restores unchosen pod-C.
        (
            [
                ("A", 4, {"special": 2}, {"accel": "A"}),
                ("B", 4, {}, {"accel": "B"}),
                ("C", 4, {}, {"accel": "C"}),
            ],
            [_req(2, "A", extra={"special": 1}), _req(1, "B", "A")],
            [("pod-A", 4), ("pod-B", 4)],
            9,
        ),
        # 3. Already-resized pod-A (max 16 CPU) beats unresized pod-U (max 5 CPU, 100%
        # util) at equal score[0] == 0 for held-back unlabeled work in Round 3, while
        # unselected pod-U is restored to 1 CPU.
        (
            [
                ("A", 16, {}, {"accel": "A"}),
                ("C", 4, {}, {"accel": "C"}),
                ("U", 5, {}, {}),
            ],
            [_req(5, "A"), _req(1, "C", "A"), _req(4)],
            [("pod-A", 16), ("pod-C", 4)],
            21,
        ),
    ],
)
def test_ippr_label_selector_revisit_and_committed_preference(
    pod_specs, reqs, expected_ippr, expected_cluster_cpu
):
    cfgs, instances, groups, statuses = {}, [], {}, {}
    for name, max_cpu, extra, labels in pod_specs:
        spec = IPPRGroupSpec(
            min_cpu=1,
            max_cpu=max_cpu,
            min_memory=1024**3,
            max_memory=8 * 1024**3,
            resize_timeout=60,
        )
        cfgs[name] = _nt(name, {"CPU": 1, **extra}, labels)
        instances.append(
            _make_running_instance(
                name,
                name,
                {"CPU": 1, **extra},
                {"CPU": 0, **extra},
                labels,
                cloud_id=f"pod-{name}",
            )
        )
        groups[name] = spec
        statuses[f"pod-{name}"] = IPPRStatus(
            cloud_instance_id=f"pod-{name}",
            spec=spec,
            current_cpu=1,
            current_memory=1024**3,
            desired_cpu=1,
            desired_memory=1024**3,
        )
    reply = ResourceDemandScheduler(event_logger).schedule(
        sched_request(
            node_type_configs=cfgs,
            resource_requests=reqs,
            instances=instances,
            ippr_specs=IPPRSpecs(groups=groups),
            ippr_statuses=statuses,
        )
    )
    assert (
        sorted((s.cloud_instance_id, s.desired_cpu) for s in reply.to_ippr)
        == expected_ippr
    )
    assert reply.cluster_resources["CPU"] == expected_cluster_cpu
    assert reply.to_launch == []
    assert not reply.infeasible_resource_requests


@pytest.mark.parametrize("max_num_nodes", [1, 2, None])
@pytest.mark.parametrize(
    "l_labels,r2_selectors",
    [
        ({"x": "1", "y": "1"}, [[("y", _IN, ["1"])]]),
        ({"x": "1"}, [[("y", _IN, ["1"])], [("x", _IN, ["1"])]]),
        ({"x": "1"}, []),
    ],
)
def test_label_selector_cross_selector_bin_packing(
    max_num_nodes, l_labels, r2_selectors
):
    cfgs = _nts(("Tiny_Y", 0.5, {"y": "1"}), ("S", 2, {"x": "1"}), ("L", 3, l_labels))
    reqs = [_req(2, selectors=[[("x", _IN, ["1"])]]), _req(1, selectors=r2_selectors)]
    reply = ResourceDemandScheduler(event_logger).schedule(
        sched_request(cfgs, resource_requests=reqs, max_num_nodes=max_num_nodes)
    )
    assert _launch_and_terminate(reply)[0] == {"L": 1}
    assert not reply.infeasible_resource_requests


@pytest.mark.parametrize(
    "cfgs,reqs,max_num_nodes,expected_launch,expected_infeasible",
    [
        # Primary preference preserved: [A100] + [H100, A100] launches both primaries.
        (
            _nts(("a100", 8, "A100"), ("h100", 8, "H100")),
            [_req(2, "A100"), _req(2, "H100", "A100")],
            None,
            {"a100": 1, "h100": 1},
            0,
        ),
        # Held-back unlabeled request reuses already-launched type_a (2 VMs, not 3).
        (
            _nts(
                ("type_a", {"CPU": 16, "memory": 64}, "A"),
                ("type_c", {"CPU": 2, "memory": 8}, "C"),
                ("type_u", {"CPU": 4, "memory": 16}),
            ),
            [_req(6, "A"), _req(1, "C", "A"), _req(4)],
            None,
            {"type_a": 1, "type_c": 1},
            0,
        ),
        # Equal score[0] == 1 fallback reuses launched type_a instead of launching
        # smaller type_a_small and exhausting max_num_nodes=3 before type_d.
        (
            _nts(
                ("type_a", 64, "A"),
                ("type_a_small", 8, "A"),
                ("type_c", {"CPU": 8, "memory": 64}, "C", 1),
                ("type_d", {"CPU": 2, "memory": 8}, "D", 1),
            ),
            [_req(16, "A", "Z"), _req(8, "C"), _req(8, "C", "A"), _req(2, "D")],
            3,
            {"type_a": 1, "type_c": 1, "type_d": 1},
            0,
        ),
        # Exact utilization tie fills already-launched A before launching fresh A.
        (
            _nts(("A", 4, "A", 2), ("B", 1, "B", 1), ("U", 3, None, 1)),
            [_req(3, "A"), _req(1, "B"), _req(1, "B", "A"), _req(3)],
            None,
            {"A": 1, "B": 1, "U": 1},
            0,
        ),
        # Primary Y (max=1) depletion promotes [y=1, x=1] to co-pack on L.
        (
            _nts(("Y", 4, {"y": "1"}, 1), ("S", 2, {"x": "1"}), ("L", 3, {"x": "1"})),
            [
                _req(4, selectors=[[("y", _IN, ["1"])]]),
                _req(2, selectors=[[("x", _IN, ["1"])]]),
                _req(1, selectors=[[("y", _IN, ["1"])], [("x", _IN, ["1"])]]),
            ],
            2,
            {"Y": 1, "L": 1},
            0,
        ),
        # Post-Pass-1 fit check: deferred 2-CPU [C, B] does not fit remaining 1 CPU on
        # B_big (3 CPU), so Pass 2 co-packs 1-CPU unlabeled work onto B_big.
        (
            _nts(
                ("B_small", 2, "B", 1),
                ("B_big", 3, "B", 1),
                ("C", 4, "C", 1),
                ("U", 1, None, 1),
            ),
            [_req(2, "C"), _req(2, "B"), _req(2, "C", "B"), _req(1)],
            None,
            {"B_big": 1, "C": 1},
            0,
        ),
        # 3-selector [A, B, C] active-index progression (missing A -> B=1 -> C=2).
        (
            _nts(
                ("type_b", 2, "B", 1), ("type_c", 2, "C", 1, 10), ("type_u", 1, None, 1)
            ),
            [_req(2, "B"), _req(1, "C"), _req(1, "A", "B", "C"), _req(1, "")],
            None,
            {"type_b": 1, "type_c": 1, "type_u": 1},
            0,
        ),
        # max_num_nodes=2 reached mid-loop packs deferred [B, A] and [[]] onto type_a.
        (
            _nts(("type_a", 4, "A", 2, 10), ("type_b", 4, "B", 2)),
            [_req(2, "A"), _req(4, "B"), _req(1, "B", "A"), _req(1, "")],
            2,
            {"type_a": 1, "type_b": 1},
            0,
        ),
        # Dead 2-constraint primary + {} fallback does not steal B from [B].
        (
            _nts(("B", 2, "B", 1), ("U", 2, None, 1)),
            [
                _req(2, selectors=[[("zone", _IN, ["q"]), ("rack", _IN, ["r"])], []]),
                _req(2, "B"),
            ],
            None,
            {"B": 1, "U": 1},
            0,
        ),
        # Empty-selector truncation in _sort_resource_request keeps 3-CPU [[], [A]]
        # ahead of 2-CPU [[]] requests so 5-CPU + 2-CPU nodes fit all three.
        (
            _nts(("n5", 5, None, 1), ("n2", 2, None, 1)),
            [_req(3, "", "A"), _req(2, ""), _req(2, "")],
            None,
            {"n5": 1, "n2": 1},
            0,
        ),
        # Paired negative vs fallback: [missing] fails while [missing, []] lands on U.
        (
            _nts(("type_u", 2, None, 1)),
            [_req(1, "missing"), _req(1, "missing", "")],
            None,
            {"type_u": 1},
            1,
        ),
    ],
)
def test_label_selector_planner_table(
    cfgs, reqs, max_num_nodes, expected_launch, expected_infeasible
):
    reply = ResourceDemandScheduler(event_logger).schedule(
        sched_request(cfgs, max_num_nodes=max_num_nodes, resource_requests=reqs)
    )
    assert _launch_and_terminate(reply)[0] == expected_launch
    assert len(reply.infeasible_resource_requests) == expected_infeasible


def test_label_selector_fallback_reservation_permutations_and_contracts():
    """Verify fallback reservation across all 24 request permutations, MRV fallback
    ordering, exhausted-primary equivalence, and cluster resource constraints."""
    scheduler = ResourceDemandScheduler(event_logger)

    cfgs_perm = _nts(("B", 4, "B", 1), ("C", 2, "C", 1), ("U", 2, None, 1))
    for unlabeled_sels, extra_constraints in [
        (None, None),
        ([[]], None),
        ([[], []], None),
        ([[], [("accel", _IN, ["C"])]], None),
        ([[("accel", _IN, ["A_missing"])], []], None),
        ([[("accel", _IN, ["A_missing"]), ("zone", _IN, ["z_missing"])], []], None),
        ([[], [("accel", _IN, ["C"])]], [(_ANTI, "_PG_1", "")]),
    ]:
        base_four = [
            _req(2, "C"),
            _req(2, "B"),
            _req(2, "C", "B"),
            _req(2, constraints=extra_constraints, selectors=unlabeled_sels),
        ]
        for perm in itertools.permutations(base_four):
            reply = scheduler.schedule(
                sched_request(cfgs_perm, resource_requests=list(perm))
            )
            assert _launch_and_terminate(reply)[0] == {"B": 1, "C": 1, "U": 1}
            assert not reply.infeasible_resource_requests

            # MRV fallback tie-break: [C, B] takes C while [C, {}] falls back onto U.
    r_cb, r_c_any = _req(2, "C", "B"), _req(2, "C", "")
    cfgs_mrv = _nts(("B", 2, "B", 0), ("C", 2, "C", 1), ("U", 2, None, 1))
    for req_order in ([r_c_any, r_cb], [r_cb, r_c_any]):
        reply_mrv = scheduler.schedule(
            sched_request(cfgs_mrv, resource_requests=req_order)
        )
        assert _launch_and_terminate(reply_mrv)[0] == {"C": 1, "U": 1}
        assert not reply_mrv.infeasible_resource_requests

        # Exhausted primary [{zone: q}, {}] plans identically to [] and [[]].
    cfgs_eq = _nts(("big", 8, "B", 1), ("small", 2, "A", 3))
    req_ba_1cpu = _req(1, "B", "A")
    outcomes = [
        (
            _launch_and_terminate(rep)[0],
            len(rep.infeasible_resource_requests),
        )
        for sels in ([], [[]], [[("zone", _IN, ["q"])], []])
        for r4 in (_req(4, selectors=sels),)
        for rep in (
            scheduler.schedule(
                sched_request(cfgs_eq, resource_requests=[r4, r4, req_ba_1cpu])
            ),
        )
    ]
    assert outcomes[0] == outcomes[1] == outcomes[2]

    # CLUSTER_RESOURCE_CONSTRAINT with multi-selector fallbacks (feasible + excess).
    crc_cfgs = _nts(("type_a", 2, "A", 1), ("type_b", 2, "B", 1))
    crc_ok = [_req(2, "A"), _req(2, "A", "B")]
    rep_crc = scheduler.schedule(
        sched_request(crc_cfgs, cluster_resource_constraints=crc_ok)
    )
    assert _launch_and_terminate(rep_crc)[0] == {"type_a": 1, "type_b": 1}
    assert not rep_crc.infeasible_cluster_resource_constraints

    req_crc_bad = sched_request(
        crc_cfgs, cluster_resource_constraints=crc_ok + [_req(2, "A", "B")]
    )
    rep_crc_bad = scheduler.schedule(req_crc_bad)
    assert (
        rep_crc_bad.infeasible_cluster_resource_constraints
        == req_crc_bad.cluster_resource_constraints
    )


def test_label_selector_empty_and_operator_semantics():
    """Verify binary integer label scores on empty/mixed selectors, empty b'' request
    shape keys, unknown operators, empty value lists, and absent vs '' under NOT_IN."""
    src = ResourceRequestSource.PENDING_DEMAND
    unspec_op = LabelSelectorOperator.LABEL_OPERATOR_UNSPECIFIED
    node_a = SchedulingNode.from_node_config(
        _nt("a", {"CPU": 2}, {"accel": "A"}, 1),
        SchedulingNodeStatus.SCHEDULABLE,
        NodeKind.WORKER,
    )
    node_u = SchedulingNode.from_node_config(
        _nt("u", {"CPU": 2}, max_workers=1),
        SchedulingNodeStatus.SCHEDULABLE,
        NodeKind.WORKER,
    )

    empty_req = ResourceRequest()
    rem_zero, score_zero, constrained_zero = copy.deepcopy(node_u).try_schedule(
        [empty_req], src, {id(empty_req): b""}
    )
    assert not rem_zero and len(score_zero) == 4 and constrained_zero is False

    for req, node, expected_constrained in [
        (_req(1, ""), node_u, False),
        (_req(1, "", ""), node_u, False),
        (_req(1, "A", ""), node_a, True),
        (_req(1, "A", ""), node_u, False),
        (_req(1, "", "A"), node_a, False),
        (_req(1, "", "A"), node_u, False),
    ]:
        rem, score, constrained = copy.deepcopy(node).try_schedule([req], src)
        assert not rem and len(score) == 4 and constrained is expected_constrained

    nodes = {
        k: SchedulingNode.from_node_config(
            _nt("n", {"CPU": 2}, lbls),
            SchedulingNodeStatus.SCHEDULABLE,
            NodeKind.WORKER,
        )
        for k, lbls in [("val", {"k": "v"}), ("empty", {"k": ""}), ("absent", {})]
    }
    for bad_op in (unspec_op, 99):
        req_bad = _req(1, selectors=[[("k", bad_op, ["v"])]])
        assert nodes["val"]._first_matching_selector(req_bad) is None
        assert (
            nodes["val"]._schedulable_selector(
                req_bad, nodes["val"].get_available_resources(src)
            )
            is None
        )
    assert (
        nodes["val"]._schedulable_selector(
            _req(1, selectors=[[("k", _IN, ["v"])]]), {"CPU": 0}
        )
        is None
    )

    for n_key, op, vals, expected in [
        ("val", _IN, ["v"], (0, True)),
        ("val", _IN, ["other", "v"], (0, True)),
        ("val", _IN, [], None),
        ("empty", _IN, [], None),
        ("absent", _IN, [], None),
        ("val", _NOT_IN, [], (0, True)),
        ("empty", _NOT_IN, [], (0, True)),
        ("absent", _NOT_IN, [], (0, True)),
        ("absent", _NOT_IN, [""], (0, True)),
        ("empty", _NOT_IN, [""], None),
        ("absent", _NOT_IN, ["v"], (0, True)),
        ("empty", _NOT_IN, ["v"], (0, True)),
        ("val", _NOT_IN, ["v"], None),
    ]:
        req = _req(1, selectors=[[("k", op, vals)]])
        assert nodes[n_key]._first_matching_selector(req) == expected
        assert (
            nodes[n_key]._schedulable_selector(
                req, nodes[n_key].get_available_resources(src)
            )
            == expected
        )


def test_label_selector_spread_anti_affinity_depletion():
    """Verify STRICT_SPREAD anti-affinity depletion on multi-GPU primary nodes advances
    active_selectors to fallback nodes, paired with pre-blocked counter-cases."""
    src = ResourceRequestSource.PENDING_DEMAND
    scheduler = ResourceDemandScheduler(event_logger)
    cfgs = {k: _nt(k, {"CPU": 4, "GPU": 4}, {"accel": k}, 1) for k in ("A", "B")}
    spread_bundle = _req(
        1,
        "A",
        "B",
        extra={"GPU": 1},
        constraints=[(_ANTI, "_PG_SPREAD", "v1")],
    )
    insts_ok = [
        _make_running_instance("A", "A", {"CPU": 4, "GPU": 4}, labels={"accel": "A"}),
        _make_running_instance("B", "B", {"CPU": 4, "GPU": 4}, labels={"accel": "B"}),
    ]
    ctx = ResourceDemandScheduler.ScheduleContext.from_schedule_request(
        sched_request(cfgs, instances=insts_ok)
    )
    nodes, infeasible = ResourceDemandScheduler._try_schedule(
        ctx, [spread_bundle, spread_bundle], src
    )
    assert not infeasible
    assert {n.node_type: len(n.get_sched_requests(src)) for n in nodes} == {
        "A": 1,
        "B": 1,
    }
    assert not scheduler.schedule(
        sched_request(
            cfgs,
            instances=insts_ok,
            gang_resource_requests=[[spread_bundle, spread_bundle]],
        )
    ).infeasible_gang_resource_requests

    insts_pre_a = [
        _make_running_instance(
            "A",
            "A",
            {"CPU": 4, "GPU": 4},
            labels={"accel": "A"},
            dynamic_labels={"_PG_SPREAD": "v1"},
        ),
        _make_running_instance("B", "B", {"CPU": 4, "GPU": 4}, labels={"accel": "B"}),
    ]
    ctx_pre = ResourceDemandScheduler.ScheduleContext.from_schedule_request(
        sched_request(cfgs, instances=insts_pre_a)
    )
    nodes_pre, inf_pre = ResourceDemandScheduler._try_schedule(
        ctx_pre, [spread_bundle], src
    )
    assert not inf_pre
    assert {n.node_type: len(n.get_sched_requests(src)) for n in nodes_pre} == {
        "A": 0,
        "B": 1,
    }

    insts_pre_b = [
        _make_running_instance("A", "A", {"CPU": 4, "GPU": 4}, labels={"accel": "A"}),
        _make_running_instance(
            "B",
            "B",
            {"CPU": 4, "GPU": 4},
            labels={"accel": "B"},
            dynamic_labels={"_PG_SPREAD": "v1"},
        ),
    ]
    reply_blocked = scheduler.schedule(
        sched_request(
            cfgs,
            instances=insts_pre_b,
            gang_resource_requests=[[spread_bundle, spread_bundle]],
        )
    )
    assert len(reply_blocked.infeasible_gang_resource_requests) == 1


def test_label_selector_dynamic_anti_affinity_overlap():
    """Verify label selectors reading anti-affinity keys restart Pass 1 on label growth,
    promote ms[0] < act, allow Pass 2 mutators when Pass 1 scheduled nothing, skip
    infeasible 0-request nodes, and match uncached multi-pass scheduling."""
    src = ResourceRequestSource.PENDING_DEMAND
    scheduler = ResourceDemandScheduler(event_logger)
    anti_pg = [(_ANTI, "_PG_1", "")]

    req_pg1 = _req(1, selectors=[[("_PG_1", _IN, [""])]])
    req_pg2 = _req(1, selectors=[[("_PG_2", _IN, [""])]])
    req_mut_l = _req(1, constraints=anti_pg, selectors=[[("req", _IN, ["true"])]])
    req_mut_u = _req(1, constraints=anti_pg, selectors=[])
    req_u = _req(1, "")

    cfg_2cpu = _nt("n1", {"CPU": 2}, {"req": "true"}, 1)
    for cfg, mut, first, expected_rem in [
        (cfg_2cpu, req_mut_l, req_pg1, [req_u]),
        (_nt("nu", {"CPU": 2}, max_workers=1), req_mut_u, req_pg1, [req_u]),
        (cfg_2cpu, req_mut_l, req_pg2, [req_pg2]),
    ]:
        node = SchedulingNode.from_node_config(
            cfg, SchedulingNodeStatus.SCHEDULABLE, NodeKind.WORKER
        )
        rem, score, constrained = node.try_schedule([first, mut, req_u], src)
        assert rem == expected_rem and len(score) == 4 and constrained is True

        # NOT_IN evaluated before anti-affinity label mutation still flags constrained.
    node_notin = SchedulingNode.from_node_config(
        _nt("t", {"CPU": 4}, max_workers=2),
        SchedulingNodeStatus.TO_LAUNCH,
        NodeKind.WORKER,
    )
    rem_ni, score_ni, constrained_ni = node_notin.try_schedule(
        [
            _req(
                1,
                constraints=[(_ANTI, "pg", "1")],
                selectors=[[("pg", _NOT_IN, ["1"])]],
            )
        ],
        src,
    )
    assert not rem_ni and len(score_ni) == 4 and constrained_ni is True

    # Per-node placement across running r-0 (1 CPU, pg=1) and r-1 (4 CPU): each hosts 1.
    cfg_t = _nt("t", {"CPU": 4}, max_workers=2)
    ctx_run = ResourceDemandScheduler.ScheduleContext(
        nodes=[
            _make_running_node("r-0", 4, 1, {"req": "true", "pg": "1"}),
            _make_running_node("r-1", 4, 4, {"req": "true"}),
        ],
        node_type_configs={"t": cfg_t},
        cloud_resource_availabilities={},
        recoverable_resource_availabilities={},
        disable_launch_config_check=True,
        max_num_nodes=2,
    )
    req_anti_req = _req(
        1, constraints=[(_ANTI, "pg", "1")], selectors=[[("req", _IN, ["true"])]]
    )
    req_pg_1 = _req(1, selectors=[[("pg", _IN, ["1"])]])
    nodes_run, inf_run = ResourceDemandScheduler._try_schedule(
        ctx_run, [req_anti_req, req_pg_1], src
    )
    assert not inf_run
    assert {n.ray_node_id: len(n.get_sched_requests(src)) for n in nodes_run} == {
        "r-0": 1,
        "r-1": 1,
    }

    # Selector promotion (ms[0] == 0 < act == 1) co-packs onto big (2 CPU).
    cfgs_promo = _nts(("big", 2, {"role": "w"}, 1), ("small", 1, {"role": "w"}, 1))
    req_anti_role = _req(
        1, constraints=[(_ANTI, "pg", "1")], selectors=[[("role", _IN, ["w"])]]
    )
    rep_promo = scheduler.schedule(
        sched_request(cfgs_promo, resource_requests=[req_anti_role, req_pg_1])
    )
    assert _launch_and_terminate(rep_promo)[0] == {"big": 1}
    assert not rep_promo.infeasible_resource_requests

    # Pass 2 runs when scheduled_constrained is False despite fitting deferred fallback.
    best_unlock, rem_unlock, _ = ResourceDemandScheduler._sched_best_node(
        [
            _req(1, constraints=[(_ANTI, "pg", "1")]),
            _req(1, selectors=[[("pg", _IN, ["1"])], [("alt", _IN, ["1"])]]),
        ],
        [
            _make_running_node("r-unlock", 2, 2, {"alt": "1"}),
            _make_running_node("r-pre", 3, 2, {"pg": "1"}),
        ],
        src,
        {},
        {},
    )
    assert (
        best_unlock is not None
        and best_unlock.ray_node_id == "r-unlock"
        and rem_unlock == []
    )

    # Uncached score[0] == 1 beats committed score[0] == 0 even at 100% utilization.
    best_uncomm, _, _ = ResourceDemandScheduler._sched_best_node(
        [_req(1, "B"), _req(1)],
        [
            _make_running_node("r-comm", 1, 1),
            _make_running_node("r-uncomm", 4, 4, {"accel": "B"}),
        ],
        src,
        {},
        {},
        attempts=None,
        num_committed=1,
    )
    assert best_uncomm is not None and best_uncomm.ray_node_id == "r-uncomm"

    # Infeasible dynamic-overlap request does not launch a spurious 0-request node.
    req_inf = _req(
        4, constraints=[(_ANTI, "pg", "1")], selectors=[[("pg", _IN, ["1"])]]
    )
    rep_inf = scheduler.schedule(
        sched_request(_nts(("n1", 1, None, 1)), resource_requests=[req_inf])
    )
    assert rep_inf.to_launch == [] and len(rep_inf.infeasible_resource_requests) == 1

    # Capped single node (max_num_nodes=1): unlocked constrained request beats req_u.
    req_strict_first = _req(
        1,
        constraints=[(_ANTI, "_PG_OTHER", "")],
        selectors=[[("_PG_1", _IN, [""]), ("req", _IN, ["true"])]],
    )
    rep_cap = scheduler.schedule(
        sched_request(
            {"n1": cfg_2cpu},
            max_num_nodes=1,
            resource_requests=[req_strict_first, req_mut_l, req_u],
        )
    )
    assert _launch_and_terminate(rep_cap)[0] == {"n1": 1}
    assert rep_cap.infeasible_resource_requests == [req_u]

    # Multi-pass attempts={} vs attempts=None equivalence with explicit placement check.
    req_anti_w = _req(
        1, constraints=[(_ANTI, "foo", "bar")], selectors=[[("role", _IN, ["w"])]]
    )
    req_only_foo = _req(1, selectors=[[("foo", _IN, ["bar"])]])
    req_fb_foo = _req(1, selectors=[[("foo", _IN, ["bar"])], []])
    req_anti_u = _req(1, constraints=[(_ANTI, "foo", "bar")])
    for nodes_mp, reqs_mp, expected_first_node in [
        (
            [_make_running_node("n_w", 2, labels={"role": "w"})],
            [req_anti_w, req_only_foo],
            "n_w",
        ),
        (
            [
                _make_running_node("n_w", 3, labels={"role": "w"}),
                _make_running_node("n_foo", 1, labels={"foo": "bar"}),
            ],
            [req_anti_w, req_fb_foo],
            "n_foo",
        ),
        (
            [
                _make_running_node("n_w", 2),
                _make_running_node("n_foo", 2, labels={"foo": "bar"}),
            ],
            [req_anti_u, req_only_foo],
            "n_w",
        ),
    ]:
        cached = _run_best_node_rounds(nodes_mp, reqs_mp, True)[:2]
        uncached = _run_best_node_rounds(nodes_mp, reqs_mp, False)[:2]
        assert cached == uncached and not cached[1]
        assert cached[0][0][0] == expected_first_node


@pytest.mark.parametrize(
    "mode",
    [
        "pinned",
        "slice",
        "spread",
        "co_pack",
        "multi_shape",
        "fallback",
        "shared_fallback",
    ],
)
def test_label_selector_attempt_cache_linear_deepcopy(mode, monkeypatch):
    """Scheduling N label-constrained bundles across N candidate nodes performs O(N)
    SchedulingNode deepcopies across pinned, spread, co-pack, and fallback pools."""
    num_hosts = 64
    cfg = _nt("tpu", {"CPU": 8, "TPU": 4}, max_workers=num_hosts * 2)
    nodes = []
    for s_idx in (0, 1) if mode == "fallback" else (0,):
        for i in range(num_hosts):
            node = SchedulingNode.from_node_config(
                cfg, SchedulingNodeStatus.SCHEDULABLE, NodeKind.WORKER
            )
            node.labels = {
                "ray.io/tpu-worker-id": str(i),
                "ray.io/tpu-slice-name": f"slice-{s_idx}",
            }
            nodes.append(node)

    if mode in ("pinned", "fallback"):
        fb = (
            [[("ray.io/tpu-slice-name", _IN, ["slice-1"])]]
            if mode == "fallback"
            else []
        )
        requests = [
            ResourceRequestUtil.make(
                {"TPU": 4},
                label_selectors=[
                    [
                        ("ray.io/tpu-slice-name", _IN, ["slice-0"]),
                        ("ray.io/tpu-worker-id", _IN, [str(i)]),
                    ],
                    *fb,
                ],
            )
            for i in range(num_hosts)
        ]
    elif mode == "shared_fallback":
        requests = [
            ResourceRequestUtil.make(
                {"TPU": 4, f"job_{i}": 0},
                label_selectors=[
                    [("ray.io/tpu-worker-id", _IN, [str(i)])],
                    [("ray.io/tpu-slice-name", _IN, ["slice-0"])],
                ],
            )
            for i in range(num_hosts)
        ]
    else:
        slice_sel = [[("ray.io/tpu-slice-name", _IN, ["slice-0"])]]
        constraints = [(_ANTI, "_PG_1", "")] if mode == "spread" else []
        extra_reqs = (
            [_req(8)] * num_hosts
            if mode == "co_pack"
            else [ResourceRequestUtil.make({"CPU": 8}, label_selectors=slice_sel)]
            * num_hosts
            if mode == "multi_shape"
            else []
        )
        requests = [
            ResourceRequestUtil.make(
                {"TPU": 4},
                constraints=constraints,
                label_selectors=slice_sel,
            )
        ] * num_hosts + extra_reqs

    ctx = ResourceDemandScheduler.ScheduleContext(
        nodes=nodes,
        node_type_configs={"tpu": cfg},
        cloud_resource_availabilities={},
        recoverable_resource_availabilities={},
        disable_launch_config_check=True,
    )
    with _spy_deepcopy(monkeypatch) as copies:
        out_nodes, infeasible = ResourceDemandScheduler._try_schedule(
            ctx, requests, ResourceRequestSource.PENDING_DEMAND
        )
    assert not infeasible
    expected_per_primary = 2 if mode in ("co_pack", "multi_shape") else 1
    scheduled_counts = sorted(
        len(n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND))
        for n in out_nodes
    )
    expected_counts = ([0] * num_hosts if mode == "fallback" else []) + [
        expected_per_primary
    ] * num_hosts
    assert scheduled_counts == expected_counts and copies[0] <= num_hosts


def test_label_selector_pending_node_dedup_and_shared_fallback_latency(monkeypatch):
    """Identical QUEUED/ALLOCATED pending nodes are deduplicated by NodeStateCache
    before label scoring, keeping deepcopy and label-check counts bounded."""
    num_nodes = 64
    cfg = _nt("tpu", {"CPU": 4, "TPU": 4}, {"accel": "A"}, max_workers=num_nodes)
    instances = [
        make_autoscaler_instance(
            im_instance=Instance(
                instance_id=f"pending-{i}",
                instance_type="tpu",
                status=Instance.QUEUED if i % 2 == 0 else Instance.ALLOCATED,
            ),
            cloud_instance_id=f"c-{i}",
        )
        for i in range(num_nodes)
    ]
    requests = [
        ResourceRequestUtil.make(
            {"TPU": 4, f"job_{i}": 0},
            label_selectors=[
                [("accel", _IN, ["A", f"alt_{i}"])],
                [("accel", _IN, ["B"])],
            ],
        )
        for i in range(num_nodes)
    ]
    orig_first = SchedulingNode._first_matching_selector
    with _spy_deepcopy(monkeypatch) as copies, patch.object(
        SchedulingNode,
        "_first_matching_selector",
        autospec=True,
        side_effect=orig_first,
    ) as mock_first:
        reply = ResourceDemandScheduler(event_logger).schedule(
            sched_request({"tpu": cfg}, resource_requests=requests, instances=instances)
        )
    assert _launch_and_terminate(reply) == ({}, [])
    assert not reply.infeasible_resource_requests
    assert copies[0] <= num_nodes
    assert 0 < mock_first.call_count <= num_nodes * (num_nodes + 1) // 2 + num_nodes


def test_phase1_zero_resource_queued_node_stays_packed():
    """A QUEUED node kept in Phase 1 after taking a zero-resource constrained request
    must stay ahead of identical untouched QUEUED nodes so NodeStateCache does not
    split follow-up work onto a second pending node and block idle termination."""
    src = ResourceRequestSource.PENDING_DEMAND
    cfgs = _nts(
        ("gpu_b", {"CPU": 1, "GPU": 1}, {"accel": "B"}, 1),
        ("cpu_a", {"CPU": 2}, {"accel": "A"}, 2),
    )
    instances = [
        _make_running_instance(
            "r0", "gpu_b", {"CPU": 1, "GPU": 1}, labels={"accel": "B"}
        ),
        make_autoscaler_instance(
            im_instance=Instance(
                instance_id="p0",
                instance_type="cpu_a",
                status=Instance.QUEUED,
            ),
            cloud_instance_id="c-p0",
        ),
        make_autoscaler_instance(
            im_instance=Instance(
                instance_id="p1",
                instance_type="cpu_a",
                status=Instance.QUEUED,
            ),
            cloud_instance_id="c-p1",
        ),
    ]
    r_zero = ResourceRequestUtil.make({}, label_selectors=[[("accel", _IN, ["A"])]])
    r_ba = _req(1, "B", "A")
    r_u = _req(1)
    requests = [r_zero, r_ba, r_u]

    ctx = ResourceDemandScheduler.ScheduleContext.from_schedule_request(
        sched_request(cfgs, instances=instances, disable_launch_config_check=True)
    )
    out_nodes, infeasible = ResourceDemandScheduler._try_schedule(ctx, requests, src)
    assert not infeasible
    assert {n.im_instance_id: len(n.get_sched_requests(src)) for n in out_nodes} == {
        "i-r0": 1,
        "p0": 2,
        "p1": 0,
    }

    # End-to-end: p1 stays unused and is idle-terminated after pending_idle_timeout_s.
    scheduler = ResourceDemandScheduler(event_logger)
    req = sched_request(
        cfgs,
        resource_requests=requests,
        instances=instances,
        idle_timeout_s=60,
        pending_idle_timeout_s=1,
        disable_launch_config_check=True,
    )
    with patch("time.monotonic", return_value=100.0):
        reply_0 = scheduler.schedule(req)
    assert _launch_and_terminate(reply_0) == ({}, [])
    with patch("time.monotonic", return_value=102.0):
        reply_1 = scheduler.schedule(req)
    assert _launch_and_terminate(reply_1) == (
        {},
        [("p1", "", TerminationRequest.Cause.IDLE)],
    )
    assert not reply_1.infeasible_resource_requests

    # Counter-case: when unconstrained demand exceeds p0's 2 CPUs, p1 is needed and kept.
    scheduler_busy = ResourceDemandScheduler(event_logger)
    req_busy = sched_request(
        cfgs,
        resource_requests=[r_zero, r_ba, _req(2), r_u],
        instances=instances,
        idle_timeout_s=60,
        pending_idle_timeout_s=1,
        disable_launch_config_check=True,
    )
    with patch("time.monotonic", return_value=100.0):
        scheduler_busy.schedule(req_busy)
    with patch("time.monotonic", return_value=102.0):
        reply_busy = scheduler_busy.schedule(req_busy)
    assert _launch_and_terminate(reply_busy) == ({}, [])
    assert not reply_busy.infeasible_resource_requests


def test_selected_node_leaves_attempt_cache():
    """Evicting the selected node from `attempts` prevents CPython id() reuse from
    inheriting a stale _NodeAttempt."""
    src = ResourceRequestSource.PENDING_DEMAND
    nodes = [
        _make_running_node(f"r{i}", {"CPU": 2}, labels={"accel": "A"}) for i in range(3)
    ]
    requests = [_req(1, "A")] * 4
    attempts = {}
    while requests:
        best, requests, nodes = ResourceDemandScheduler._sched_best_node(
            requests, nodes, src, {}, {}, None, attempts
        )
        assert best is not None and set(attempts) <= {id(n) for n in nodes}


def test_label_selector_attempt_cache_invalidation_and_blockers(monkeypatch):
    """Verify _NodeAttempt invalidation, pruning, and blocker caching across gang
    interleaving, duplicate-run prefix shifts, intermediate vs tail rejections,
    dual blockers, unconstrained pruning, and active-blocker hit/miss boundaries."""
    scheduler = ResourceDemandScheduler(event_logger)
    req_x = _req(1, selectors=[[("x", _IN, ["1"])]])
    req_y = _req(1, selectors=[[("y", _IN, ["1"])]])
    gang_cfgs = _nts(
        ("nx", 3, {"x": "1"}, 1),
        ("nxy", 1, {"x": "1", "y": "1"}, 1),
        ("nx1", 1, {"x": "1"}, 1),
        ("ny_extra", 1, {"y": "1"}, 5),
    )
    for max_num_nodes in (None, 3):
        rep_gang = scheduler.schedule(
            sched_request(
                gang_cfgs,
                max_num_nodes=max_num_nodes,
                instances=[
                    _make_running_instance("n1", "nx", 3, 1, {"x": "1"}),
                    _make_running_instance("n2", "nxy", 1, 1, {"x": "1", "y": "1"}),
                    _make_running_instance("n3", "nx1", 1, 1, {"x": "1"}),
                ],
                gang_resource_requests=[[req_x, req_y, req_x]],
            )
        )
        assert _launch_and_terminate(rep_gang)[0] == {}
        assert not rep_gang.infeasible_gang_resource_requests

    s0 = _req(1, selectors=[[("y", _NOT_IN, ["0"])]])
    s1 = _req(
        1,
        selectors=[
            [("y", _NOT_IN, ["0"]), ("z", _NOT_IN, ["1"])],
            [("y", _NOT_IN, ["1"]), ("z", _NOT_IN, ["1"])],
        ],
    )
    r_u = _req(1)
    for nodes_case, reqs_case, spy_nid, expected_copies in [
        # Duplicate-run prefix shift [s0, s0, s1, s1, s0, s0] -> [s0, s1, s1, s0, s0].
        (
            [
                _make_running_node("p0", 4, 1, {"y": "1", "z": "1"}),
                _make_running_node("p1", 2, 2, {"y": "1"}),
                _make_running_node("p2", 1, 1, {"y": "0"}),
                _make_running_node("p3", 2, 2, {"y": "1", "z": "1"}),
            ],
            [s0, s0, s1, s1, s0, s0],
            "p1",
            2,
        ),
        # Blocker removal frees primary node b1 to co-pack earlier unlabeled r_u.
        (
            [
                _make_running_node("b0", 4, 1, {"x": "0"}),
                _make_running_node("b1", 2, 2, {"x": "1"}),
            ],
            [r_u, req_x, _req(1, selectors=[[("x", _IN, ["0"])], [("x", _IN, ["1"])]])],
            "b1",
            2,
        ),
        # Intermediate multi-resource rejection invalidates n_mix (2 copies).
        (
            [
                _make_running_node(
                    "n_gpu", {"CPU": 8, "GPU": 8}, {"CPU": 1, "GPU": 1}, {"accel": "A"}
                ),
                _make_running_node(
                    "n_mix", {"CPU": 4, "GPU": 1}, {"CPU": 4, "GPU": 1}, {"accel": "A"}
                ),
                _make_running_node("n_cpu", 3, 3, {"accel": "A"}),
            ],
            [_req(1, "A", extra={"GPU": 1}), _req(4, "A"), _req(3, "A")],
            "n_mix",
            2,
        ),
        # Post-last tail rejection keeps n_mix cached while unrelated r_o drains first.
        (
            [
                _make_running_node(
                    "n_other",
                    {"CPU": 16, "GPU": 16, "tail": 16},
                    {"CPU": 1, "GPU": 1, "tail": 1},
                    {"accel": "O"},
                ),
                _make_running_node(
                    "n_tail",
                    {"CPU": 8, "GPU": 8, "tail": 8},
                    {"CPU": 1, "GPU": 1, "tail": 1},
                    {"accel": "A"},
                ),
                _make_running_node(
                    "n_mix",
                    {"CPU": 4, "GPU": 1, "tail": 1},
                    {"CPU": 4, "GPU": 1, "tail": 1},
                    {"accel": "A"},
                ),
            ],
            [
                _req(1, "O", extra={"GPU": 1, "tail": 1}),
                _req(2, "A", extra={"GPU": 1}),
                _req(2, "A"),
                _req(1, "A", extra={"GPU": 1, "tail": 1}),
            ],
            "n_mix",
            1,
        ),
        # Empty u_prefix=() with rejected r_u still present on Round 2 hits cache.
        (
            [
                _make_running_node("n_o", 8, 1, {"accel": "O"}),
                _make_running_node("n_a", 2, 2, {"accel": "A"}),
                _make_running_node("n_u", 2, 1),
            ],
            [_req(1, "O"), _req(2, "A"), r_u],
            "n_a",
            1,
        ),
        # Split runs [r_a, r_o, r_a] coalesce to (r_a, 2) in stream_for (1 copy).
        (
            [
                _make_running_node("n_o", 8, 1, {"accel": "O"}),
                _make_running_node("n_a", 2, 2, {"accel": "A"}),
            ],
            [_req(1, "A"), _req(1, "O"), _req(1, "A")],
            "n_a",
            1,
        ),
        # Exhausted run growing [r_a, r_mid, r_a, r_mid] -> [(r_a, 2), (r_mid, 1)]
        # invalidates exact prefix on n_spy (2 copies).
        (
            [
                _make_running_node("n_first", 16, 1, {"tag": "1"}),
                _make_running_node("n_spy", 8, 2, {"accel": "A", "tag": "1"}),
                _make_running_node("n_rest", 4, 1, {"accel": "A", "tag": "1"}),
            ],
            [
                _req(1, "A"),
                _req(1, selectors=[[("tag", _IN, ["1"])]]),
                _req(1, "A"),
                _req(1, selectors=[[("tag", _IN, ["1"])]]),
            ],
            "n_spy",
            2,
        ),
        # Held-back blocker hits cache in Round 2 with active r_u present (2 copies).
        (
            [
                _make_running_node("a1", 8, 1, {"accel": "A"}),
                _make_running_node("a2", 4, 1, {"accel": "A"}),
                _make_running_node("n_c", 2, 2, {"accel": "C"}),
            ],
            [_req(1, "C"), r_u, _req(1, "A", ""), _req(1, "A", "")],
            "n_c",
            2,
        ),
        # Active shape (act == m_idx) fitting spare capacity is not a blocker (1 copy).
        (
            [
                _make_running_node("a1", 8, 8, {"accel": "A"}),
                _make_running_node("n_b", 3, 3, {"accel": "B"}),
            ],
            [_req(8, "A"), _req(1, "B")],
            "n_b",
            1,
        ),
    ]:
        c_out, rem_out, copies_out = _run_best_node_rounds(
            nodes_case, reqs_case, True, monkeypatch, spy_nid
        )
        u_out, rem_u, _ = _run_best_node_rounds(nodes_case, reqs_case, False)
        assert c_out == u_out and not rem_out and not rem_u
        assert copies_out == expected_copies

        # Dual blockers r_ab and r_cb on n_b: c_rejected invalidates n_b in Round 2.
    reqs_dual = [_req(2, "B"), _req(1, "A", "B"), _req(1, "A", "B"), _req(1, "C", "B")]
    nodes_dual = [
        _make_running_node("n_a", 8, 1, {"accel": "A"}),
        _make_running_node("n_c", 2, 1, {"accel": "C"}),
        _make_running_node("n_b", 3, 3, {"accel": "B"}),
        _make_running_node("n_b2", 2, 2, {"accel": "B"}),
    ]
    c_dual, rem_dual, _ = _run_best_node_rounds(nodes_dual, reqs_dual, True)
    assert c_dual == _run_best_node_rounds(nodes_dual, reqs_dual, False)[0]
    assert not rem_dual and [nid for nid, _ in c_dual] == ["n_a", "n_b", "n_c"]

    # Unconstrained-only nodes are pruned (0 copies on 32 unlabeled nodes).
    ctx_prune = ResourceDemandScheduler.ScheduleContext(
        nodes=[_make_running_node("n_con", {"CPU": 2}, labels={"accel": "A"})]
        + [_make_running_node(f"n_un_{i}", {"CPU": 2}) for i in range(32)],
        node_type_configs={"n_con": _nt("n_con", {"CPU": 2}, {"accel": "A"})},
        cloud_resource_availabilities={},
        recoverable_resource_availabilities={},
        disable_launch_config_check=True,
    )
    with _spy_deepcopy(monkeypatch) as prune_copies:
        _, inf_prune = ResourceDemandScheduler._try_schedule(
            ctx_prune, [_req(1, "A"), r_u], ResourceRequestSource.PENDING_DEMAND
        )
    assert not inf_prune and prune_copies[0] == 1


def test_sched_best_node_filters_scheduled_constrained():
    """_sched_best_node filters on scheduled_constrained before max even when
    attempts is None or dynamic anti-affinity overlap disables candidate pruning,
    and falls back to all results when no candidate schedules a constrained request."""
    src = ResourceRequestSource.PENDING_DEMAND
    req_a = _req(1, "A")
    req_u = _req(1)

    # 1) attempts=None: low-utilization constrained GPU node beats full CPU node.
    n_con = _make_running_node("n_con", {"CPU": 2, "GPU": 1}, labels={"accel": "A"})
    n_un = _make_running_node("n_un", {"CPU": 1})
    best, rem, _ = ResourceDemandScheduler._sched_best_node(
        [req_a, req_u], [n_un, n_con], src, {}, {}, attempts=None
    )
    assert best is not None and best.ray_node_id == "n_con" and rem == []

    # 2) dynamic_overlap=True (pass_has_constrained=False): constrained still wins.
    req_dyn = _req(
        1,
        constraints=[(_ANTI, "pg", "1")],
        selectors=[[("pg", _NOT_IN, ["1"])]],
    )
    n_dyn_con = _make_running_node("n_dyn_con", {"CPU": 2, "GPU": 1})
    n_dyn_un = _make_running_node("n_dyn_un", {"CPU": 1}, labels={"pg": "1"})
    best_dyn, rem_dyn, _ = ResourceDemandScheduler._sched_best_node(
        [req_dyn, req_u], [n_dyn_un, n_dyn_con], src, {}, {}, attempts={}
    )
    assert best_dyn is not None and best_dyn.ray_node_id == "n_dyn_con"
    assert rem_dyn == []

    # 3) Counter-case: no constrained match falls back to highest utilization.
    for attempts_arg in (None, {}):
        n_low = _make_running_node("n_low", {"CPU": 4})
        n_high = _make_running_node("n_high", {"CPU": 1})
        best_fb, rem_fb, _ = ResourceDemandScheduler._sched_best_node(
            [req_u], [n_low, n_high], src, {}, {}, attempts=attempts_arg
        )
        assert best_fb is not None and best_fb.ray_node_id == "n_high"
        assert rem_fb == []

        # 4) Precedence with num_committed: constrained beats committed unconstrained,
        # while committed beats uncommitted when neither schedules a constrained request.
    n_com_un = _make_running_node("n_com_un", {"CPU": 4})
    n_uncom_con = _make_running_node(
        "n_uncom_con", {"CPU": 2, "GPU": 1}, labels={"accel": "A"}
    )
    best_prec, _, _ = ResourceDemandScheduler._sched_best_node(
        [req_a, req_u],
        [n_com_un, n_uncom_con],
        src,
        {},
        {},
        attempts=None,
        num_committed=1,
    )
    assert best_prec is not None and best_prec.ray_node_id == "n_uncom_con"

    n_com_low = _make_running_node("n_com_low", {"CPU": 4})
    n_uncom_high = _make_running_node("n_uncom_high", {"CPU": 1})
    best_com, _, _ = ResourceDemandScheduler._sched_best_node(
        [req_u],
        [n_com_low, n_uncom_high],
        src,
        {},
        {},
        attempts=None,
        num_committed=1,
    )
    assert best_com is not None and best_com.ray_node_id == "n_com_low"


def test_sched_best_node_preferred_node_ids_precedence():
    """preferred_node_ids ranks strictly between gpu_ok (score[0]) and utilization
    (score[1:]), below scheduled_constrained and num_committed."""
    src = ResourceRequestSource.PENDING_DEMAND
    req_u = _req(1)
    req_a = _req(1, "A")

    for attempts_arg in (None, {}):
        # 1) preferred_node_ids beats higher utilization at equal gpu_ok.
        n_tight = _make_running_node("n_tight", {"CPU": 1})
        n_pref = _make_running_node("n_pref", {"CPU": 4})
        best_pref, _, _ = ResourceDemandScheduler._sched_best_node(
            [req_u],
            [n_tight, n_pref],
            src,
            {},
            {},
            attempts=attempts_arg if attempts_arg is None else {},
            preferred_node_ids={id(n_pref)},
        )
        assert best_pref is not None and best_pref.ray_node_id == "n_pref"

        # Counter-case: without preferred_node_ids, higher utilization wins.
        best_no_pref, _, _ = ResourceDemandScheduler._sched_best_node(
            [req_u],
            [n_tight, n_pref],
            src,
            {},
            {},
            attempts=attempts_arg if attempts_arg is None else {},
        )
        assert best_no_pref is not None and best_no_pref.ray_node_id == "n_tight"

        # 2) gpu_ok beats preferred_node_ids (CPU-only work still conserves GPU nodes).
        n_pref_gpu = _make_running_node("n_pref_gpu", {"CPU": 1, "GPU": 1})
        n_cpu = _make_running_node("n_cpu", {"CPU": 4})
        best_gpu, _, _ = ResourceDemandScheduler._sched_best_node(
            [req_u],
            [n_pref_gpu, n_cpu],
            src,
            {},
            {},
            attempts=attempts_arg if attempts_arg is None else {},
            preferred_node_ids={id(n_pref_gpu)},
        )
        assert best_gpu is not None and best_gpu.ray_node_id == "n_cpu"

        # Counter-case: when demand requires GPU, preferred GPU node beats CPU node
        # and beats an equally fitting higher-utilization non-preferred GPU node.
        req_gpu = _req(1, extra={"GPU": 1})
        n_pref_gpu_wide = _make_running_node("n_pref_gpu_wide", {"CPU": 4, "GPU": 2})
        n_tight_gpu = _make_running_node("n_tight_gpu", {"CPU": 1, "GPU": 1})
        best_gpu_req, _, _ = ResourceDemandScheduler._sched_best_node(
            [req_gpu],
            [n_cpu, n_tight_gpu, n_pref_gpu_wide],
            src,
            {},
            {},
            attempts=attempts_arg if attempts_arg is None else {},
            preferred_node_ids={id(n_pref_gpu_wide)},
        )
        assert (
            best_gpu_req is not None and best_gpu_req.ray_node_id == "n_pref_gpu_wide"
        )

        # 3) scheduled_constrained beats preferred_node_ids.
        n_pref_un = _make_running_node("n_pref_un", {"CPU": 1})
        n_con = _make_running_node("n_con", {"CPU": 4}, labels={"accel": "A"})
        best_con, _, _ = ResourceDemandScheduler._sched_best_node(
            [req_a, req_u],
            [n_pref_un, n_con],
            src,
            {},
            {},
            attempts=attempts_arg if attempts_arg is None else {},
            preferred_node_ids={id(n_pref_un)},
        )
        assert best_con is not None and best_con.ray_node_id == "n_con"

        # 4) num_committed beats preferred_node_ids.
        n_com = _make_running_node("n_com", {"CPU": 4})
        n_pref_uncom = _make_running_node("n_pref_uncom", {"CPU": 1})
        best_com, _, _ = ResourceDemandScheduler._sched_best_node(
            [req_u],
            [n_com, n_pref_uncom],
            src,
            {},
            {},
            attempts=attempts_arg if attempts_arg is None else {},
            num_committed=1,
            preferred_node_ids={id(n_pref_uncom)},
        )
        assert best_com is not None and best_com.ray_node_id == "n_com"

        # 5) Pending QUEUED/ALLOCATED NodeStateCache deduplication preserves
        # preferred_node_ids even when an identical non-preferred pending node precedes it.
        for pend_st in (Instance.QUEUED, Instance.ALLOCATED):
            p_other = SchedulingNode(
                node_type="cpu_p",
                total_resources={"CPU": 4.0},
                available_resources={"CPU": 4.0},
                labels={},
                status=SchedulingNodeStatus.SCHEDULABLE,
                im_instance_id=f"p_other_{pend_st}",
                im_instance_status=pend_st,
            )
            p_pref = SchedulingNode(
                node_type="cpu_p",
                total_resources={"CPU": 4.0},
                available_resources={"CPU": 4.0},
                labels={},
                status=SchedulingNodeStatus.SCHEDULABLE,
                im_instance_id=f"p_pref_{pend_st}",
                im_instance_status=pend_st,
            )
            best_pend, _, _ = ResourceDemandScheduler._sched_best_node(
                [req_u],
                [p_other, p_pref],
                src,
                {},
                {},
                attempts=attempts_arg if attempts_arg is None else {},
                preferred_node_ids={id(p_pref)},
            )
            assert (
                best_pend is not None
                and best_pend.im_instance_id == p_pref.im_instance_id
            )


def _random_scenario(rng: random.Random):
    accels = ["A", "B", "C", ""]
    use_dyn_overlap = rng.random() < 0.2
    nodes = []
    num_nodes = rng.randint(2, 6)
    for i in range(num_nodes):
        has_gpu = rng.random() < 0.35
        tot = {"CPU": 4.0, **({"GPU": 2.0} if has_gpu else {})}
        labels = {"accel": rng.choice(accels)} if rng.random() < 0.8 else {}
        if rng.random() < 0.35:
            # Pending QUEUED node to exercise NodeStateCache deduplication.
            ntype = f"q_{'g' if has_gpu else 'c'}_{labels.get('accel', 'none')}"
            nodes.append(
                SchedulingNode(
                    node_type=ntype,
                    total_resources=dict(tot),
                    available_resources=dict(tot),
                    labels=labels,
                    status=SchedulingNodeStatus.SCHEDULABLE,
                    im_instance_id=f"p{i}",
                    im_instance_status=Instance.QUEUED,
                )
            )
        else:
            avail = {
                "CPU": float(rng.randint(1, 4)),
                **({"GPU": float(rng.randint(0, 2))} if has_gpu else {}),
            }
            nodes.append(_make_running_node(f"n{i}", tot, avail, labels))
    requests = []
    for _ in range(rng.randint(2, 6)):
        selectors = []
        for _ in range(rng.randint(0, 3)):
            r = rng.random()
            if r < 0.2:
                selectors.append([])
            elif use_dyn_overlap and r < 0.5:
                op = _NOT_IN if rng.random() < 0.4 else _IN
                selectors.append([("_PG_1", op, ["v1"])])
            else:
                op = _NOT_IN if rng.random() < 0.35 else _IN
                selectors.append([("accel", op, [rng.choice(accels)])])
        constraints = [(_ANTI, "_PG_1", "v1")] if rng.random() < 0.25 else None
        cpu = rng.choice([0, 1, 1, 2])
        extra = {"GPU": 1} if rng.random() < 0.25 else None
        if cpu == 0 and extra is None:
            req = ResourceRequestUtil.make(
                {}, constraints=constraints, label_selectors=selectors
            )
        else:
            req = _req(cpu, extra=extra, constraints=constraints, selectors=selectors)
        requests += [req] * rng.randint(1, 4)
    rng.shuffle(requests)
    num_committed = rng.randint(0, len(nodes) // 2) if rng.random() < 0.5 else 0
    return nodes, requests, num_committed


@pytest.mark.parametrize("seed", range(300))
def test_attempt_cache_matches_uncached_scheduling(seed):
    nodes, requests, num_committed = _random_scenario(random.Random(seed))
    assert (
        _run_best_node_rounds(nodes, requests, True, num_committed=num_committed)[:2]
        == _run_best_node_rounds(nodes, requests, False, num_committed=num_committed)[
            :2
        ]
    )


def test_attempt_cache_resets_when_candidate_schedules_nothing(monkeypatch):
    """Verify `_sched_best_node` resets a cached `_NodeAttempt` when filtered
    `node_requests` is empty so idle nodes do not re-burn `copy.deepcopy` on
    subsequent rounds."""
    # Cached CPU-only node clears its stale attempt once CPU work finishes and
    # does not re-deepcopy across subsequent GPU rounds.
    n_cpu_big = _make_running_node("cpu_big", {"CPU": 4})
    n_cpu_small = _make_running_node("cpu_small", {"CPU": 1})
    gpu_nodes = [_make_running_node(f"gpu_{i}", {"GPU": 1}) for i in range(4)]
    reqs = [_req(1), *[_req(0, extra={"GPU": 1}) for _ in range(4)]]
    c_out, c_rem, copies = _run_best_node_rounds(
        [n_cpu_big, n_cpu_small, *gpu_nodes],
        reqs,
        True,
        monkeypatch,
        "cpu_big",
    )
    u_out, u_rem, _ = _run_best_node_rounds(
        [n_cpu_big, n_cpu_small, *gpu_nodes], reqs, False
    )
    assert c_out == u_out and not c_rem and not u_rem
    assert copies == 1


def test_try_schedule_skips_label_restart_without_dynamic_overlap(monkeypatch):
    """STRICT_SPREAD anti-affinity placements without dynamic label-selector
    overlap must not discard `precomputed_matches` or restart Pass 1, while
    dynamic-overlap requests still restart and promote."""
    src = ResourceRequestSource.PENDING_DEMAND

    # 1. Ten distinct STRICT_SPREAD PG bundles plus duplicate bundles from the
    # same PGs: `_first_matching_selector` runs only once per unique shape
    # during initial `_schedulable_selector` (10 calls total, 0 inside
    # `try_schedule`), and duplicate anti-affinity bundles are still rejected.
    pg_reqs = [_req(1, constraints=[(_ANTI, f"_PG_{i}", "")]) for i in range(10)] + [
        _req(1, constraints=[(_ANTI, f"_PG_{i}", "")]) for i in range(3)
    ]
    node = _make_running_node("n_pg", {"CPU": 10})

    orig_fms = SchedulingNode._first_matching_selector
    fms_calls = [0]

    def _counting_fms(self, r):
        fms_calls[0] += 1
        return orig_fms(self, r)

    monkeypatch.setattr(SchedulingNode, "_first_matching_selector", _counting_fms)
    best, rem, _ = ResourceDemandScheduler._sched_best_node(
        pg_reqs, [node], src, {}, {}, attempts={}
    )
    assert best is not None and best.ray_node_id == "n_pg"
    assert len(best.get_sched_requests(src)) == 10
    assert len(rem) == 3
    assert fms_calls[0] == 10

    # 2. Negative counter-case: when a label selector reads an anti-affinity
    # label (`dynamic_overlap=True`), `_sched_best_node` and direct
    # `try_schedule()` still restart Pass 1 and schedule both requests; passing
    # `allow_label_restart=False` explicitly skips the restart.
    req_anti = _req(1, constraints=[(_ANTI, "pg_dyn", "1")])
    req_sel = _req(1, selectors=[[("pg_dyn", _IN, ["1"])]])
    best_dyn, rem_dyn, _ = ResourceDemandScheduler._sched_best_node(
        [req_anti, req_sel],
        [_make_running_node("n_dyn", {"CPU": 2})],
        src,
        {},
        {},
        attempts={},
    )
    assert best_dyn is not None and rem_dyn == []

    direct_default = _make_running_node("n_direct_default", {"CPU": 2})
    rem_default, _, _ = direct_default.try_schedule([req_anti, req_sel], src)
    assert rem_default == []

    direct_no_restart = _make_running_node("n_direct_no_restart", {"CPU": 2})
    rem_no_restart, _, _ = direct_no_restart.try_schedule(
        [req_anti, req_sel], src, allow_label_restart=False
    )
    assert len(rem_no_restart) == 1


_IN = LabelSelectorOperator.LABEL_OPERATOR_IN
_NOT_IN = LabelSelectorOperator.LABEL_OPERATOR_NOT_IN
_ANTI = ResourceRequestUtil.PlacementConstraintType.ANTI_AFFINITY
_AFF = ResourceRequestUtil.PlacementConstraintType.AFFINITY
_SLICE, _WID = "ray.io/tpu-slice-name", "ray.io/tpu-worker-id"
_POD, _ACC = "ray.io/tpu-pod-type", "ray.io/accelerator-type"
_TOPO, _GDOM = "ray.io/tpu-topology", "ray.io/gpu-domain"
_H16, _RK, _CK = "TPU-v6e-16-head", "ray.io/rack", "ray.io/gpu-clique"
_C4, _C8 = {"CPU": 4}, {"CPU": 8}
_T4, _T8 = {"CPU": 4, "TPU": 4}, {"CPU": 8, "TPU": 4}
_G4R, _G8R, _CG4 = {"CPU": 8, "GPU": 4}, {"CPU": 8, "GPU": 8}, {"CPU": 4, "GPU": 4}
_mk_req = ResourceRequestUtil.make


def _spread_reqs(res, count, pg_key, *, label_selectors=None):
    return [
        _mk_req(res, [(_ANTI, pg_key, "")], label_selectors=label_selectors)
        for _ in range(count)
    ]


def _run_node(nt, iid, total, labels, used=None, idle_ms=0, rep=None, lid=None):
    used, nid = used or {}, iid.encode()
    im = Instance(
        instance_type=nt,
        status=Instance.RAY_RUNNING,
        instance_id=iid,
        node_id=nid,
        launch_request_id=lid or "",
    )
    avail = {k: v - used.get(k, 0) for k, v in total.items()}
    st = NodeStatus.IDLE if idle_ms and not used else NodeStatus.RUNNING
    rn = NodeState(
        node_id=nid,
        ray_node_type_name=nt,
        total_resources=total,
        available_resources=avail,
        labels=labels,
        status=st,
        idle_duration_ms=idle_ms,
    )
    inst = make_autoscaler_instance(
        im_instance=im, ray_node=rn, cloud_instance_id=f"cloud-{iid}"
    )
    inst.cloud_instance_replica_id = rep
    return inst


def _pending_node(nt, iid, status=Instance.REQUESTED, rep=None, lid=None):
    im = Instance(
        instance_type=nt, status=status, instance_id=iid, launch_request_id=lid or ""
    )
    inst = make_autoscaler_instance(
        im_instance=im, cloud_instance_id=f"cloud-{iid}" if rep else None
    )
    inst.cloud_instance_replica_id = rep
    return inst


def _resource_request(res, count=1, sel=None):
    return ResourceRequestByCount(
        request=_mk_req(res, label_selectors=sel), count=count
    )


_SCHED_KEY_MAP = {
    "gangs": "gang_resource_requests",
    "reqs": "resource_requests",
    "crc": "cluster_resource_constraints",
    "max_nodes": "max_num_nodes",
    "idle_s": "idle_timeout_s",
    "pending_idle_s": "pending_idle_timeout_s",
    "avail": "cloud_resource_availabilities",
    "ippr_specs": "ippr_specs",
    "ippr_statuses": "ippr_statuses",
}


def _sched(cfgs, insts=None, *, sched=None, unneeded=None, **kw) -> SchedulingReply:
    s, cur = sched or ResourceDemandScheduler(event_logger), insts or []
    if unneeded is not None:
        if isinstance(unneeded, int):
            unneeded = {next(iter(cfgs)): [0.0] * unneeded}
        s._pending_unneeded_since_s = {k: list(v) for k, v in unneeded.items()}
    rkw = {_SCHED_KEY_MAP[k]: v for k, v in kw.items() if v is not None}
    rv = _synthetic_replica_view(cfgs, cur)
    return s.schedule(
        SchedulingRequest(
            disable_launch_config_check=True,
            node_type_configs=cfgs,
            current_instances=cur,
            replica_view=rv,
            **rkw,
        )
    )


def _schedule_gangs(cfgs, gangs, insts=None, avail=None):
    rep = _sched(cfgs, insts, gangs=gangs, avail=avail)
    return _launch_and_terminate(rep)[0], len(rep.infeasible_gang_resource_requests)


def _mk_ctx(cfgs, insts, gangs=None, max_num_nodes=None):
    req = SchedulingRequest(
        disable_launch_config_check=True,
        node_type_configs=cfgs,
        current_instances=insts,
        gang_resource_requests=gangs or [],
        max_num_nodes=max_num_nodes,
        replica_view=_synthetic_replica_view(cfgs, insts),
    )
    return ResourceDemandScheduler.ScheduleContext.from_schedule_request(req)


def _replica_node_type(
    name,
    res,
    *,
    size=None,
    min_w=0,
    max_w=8,
    dom=None,
    wid=None,
    heads=(),
    labels=None,
    rt_keys=None,
    idle_s=None,
    prio=0,
    hash_="",
):
    has_rc = size is not None or dom is not None or wid is not None or heads
    rc = WorkerReplicaConfig(size or 1, dom, wid, tuple(heads)) if has_rc else None
    rt = tuple(k for k in (dom, wid) if k) if rt_keys is None else tuple(rt_keys)
    return NodeTypeConfig(
        name=name,
        resources=dict(res),
        labels=dict(labels or {}),
        min_worker_nodes=min_w,
        max_worker_nodes=max_w,
        idle_timeout_s=idle_s,
        priority=prio,
        launch_config_hash=hash_,
        replica_config=rc,
        runtime_label_keys=rt,
    )


def _ippr_spec(min_cpu=4, max_cpu=8, min_mem=0, max_mem=0, timeout=60):
    return IPPRGroupSpec(min_cpu, max_cpu, min_mem, max_mem, timeout)


def _head_inst(
    nt="head", iid="head-0", cpu=2.0, *, hash_="", cid=None, status=NodeStatus.IDLE
):
    nid, cid = iid.encode().ljust(28, b"\0"), cid or f"cloud-{iid}"
    im = Instance(
        instance_id=iid,
        instance_type=nt,
        status=Instance.RAY_RUNNING,
        node_kind=NodeKind.HEAD,
        node_id=nid.hex(),
        cloud_instance_id=cid,
        launch_config_hash=hash_,
    )
    rn = NodeState(
        node_id=nid,
        instance_id=cid,
        ray_node_type_name=nt,
        total_resources={"CPU": cpu},
        available_resources={"CPU": cpu},
        status=status,
    )
    return make_autoscaler_instance(im_instance=im, ray_node=rn, cloud_instance_id=cid)


def _status_row(nt, iid, status, *, rep=None, lid="", cid=None, history=()):
    cid = cid or f"cloud-{iid}"
    im = Instance(
        instance_id=iid,
        instance_type=nt,
        status=status,
        cloud_instance_id=cid,
        launch_request_id=lid,
        node_kind=NodeKind.WORKER,
    )
    for st, ts in history:
        im.status_history.add(instance_status=st, timestamp_ns=ts)
    return AutoscalerInstance(
        im_instance=im, cloud_instance_id=cid, cloud_instance_replica_id=rep
    )


def _tpu_slice(
    p, sl, *, wids=(0, 1, 2, 3), used=None, idle_ms=0, rep=None, lid=None, head0=False
):
    out = []
    for w in wids:
        ai = _tpu_host(
            f"{p}-{w}", sl, w, used, idle_ms, head=(head0 and w == 0), rep=rep
        )
        if lid:
            ai.im_instance.launch_request_id = lid
        out.append(ai)
    return out


def _pending_batch(nt, prefix, n, status=Instance.ALLOCATED, *, rep=None, lid=None):
    return [
        _pending_node(nt, f"{prefix}-{i}", status, rep=rep, lid=lid) for i in range(n)
    ]


def _tids(rep: SchedulingReply) -> List[str]:
    return sorted(t.instance_id for t in rep.to_terminate)


def _check(
    cfgs,
    insts=None,
    *,
    launch=None,
    term=None,
    cause=None,
    inf_g=None,
    inf_r=None,
    inf_c=None,
    pending_idle_s=None,
    unneeded=None,
    ippr=None,
    **kw,
):
    if pending_idle_s is not None:
        kw["pending_idle_s"] = pending_idle_s
    if unneeded is not None:
        kw["unneeded"] = unneeded
    if ippr is not None:
        kw["ippr_specs"], kw["ippr_statuses"] = ippr
    rep = _sched(cfgs, insts, **kw)
    got_l, got_t = _launch_and_terminate(rep)
    if launch is not None:
        assert got_l == launch
    if term is not None:
        assert (
            len(got_t) == term if isinstance(term, int) else _tids(rep) == sorted(term)
        )
    if cause is not None:
        assert rep.to_terminate and all(t.cause == cause for t in rep.to_terminate)
    if inf_g is not None:
        assert len(rep.infeasible_gang_resource_requests) == inf_g
    if inf_r is not None:
        assert len(rep.infeasible_resource_requests) == inf_r
    if inf_c is not None:
        assert len(rep.infeasible_cluster_resource_constraints) == inf_c
    return rep


def _tpu_nt(name="tpu", sz=4, mx=8, mn=0, res=_T8, head=None, **kw):
    r, hs = {**res, **({head: 1} if head else {})}, (head,) if head else ()
    nt = _replica_node_type(
        name, r, size=sz, min_w=mn, max_w=mx, dom=_SLICE, wid=_WID, heads=hs, **kw
    )
    return {name: nt}


def _slice_hosts(
    nt, p, sl, ws=(0, 1, 2, 3), res=_T8, used=None, idle=0, rep=None, lid="", extra=None
):
    out = []
    for w in ws:
        lbl = {_SLICE: sl, _WID: str(w), **(extra or {})}
        out.append(_run_node(nt, f"{p}-{w}", res, lbl, used, idle, rep=rep, lid=lid))
    return out


def _ok(cfgs, insts=None, **kw):
    return _check(cfgs, insts, launch={}, term=[], inf_g=0, **kw)


def _td_row(nt, iid, lid, cid="cloud-dead", rep=None):
    sts = (
        Instance.RAY_RUNNING,
        Instance.RAY_STOPPED,
        Instance.TERMINATING,
        Instance.TERMINATED,
    )
    hist = [(st, 1_000_000 + i * 1_000) for i, st in enumerate(sts)]
    return _status_row(
        nt, iid, Instance.TERMINATED, rep=rep, lid=lid, cid=cid, history=hist
    )


def _life_rep(
    rep,
    status=Instance.RAY_RUNNING,
    size=4,
    busy=False,
    count=4,
    idle_ms=0,
    with_rep=True,
    lid="",
):
    used, r_id, out = (
        _T4 if busy else None,
        rep if (size > 1 and with_rep) else None,
        [],
    )
    for h in range(count):
        lbl = {_SLICE: rep, _WID: str(h)} if size > 1 else {}
        ai = _run_node("tpu", f"{rep}-{h}", _T4, lbl, used, idle_ms, rep=r_id, lid=lid)
        ai.im_instance.status = status
        ai.ray_node.status = NodeStatus.RUNNING if busy else NodeStatus.IDLE
        ai.im_instance.status_history.add(
            instance_status=status, timestamp_ns=time.time_ns()
        )
        out.append(ai)
    return out


def _life_cfg(size=4, min_w=0, max_w=16):
    if size > 1:
        return _tpu_nt("tpu", size, max_w, min_w, _T4, labels={_SLICE: "", _WID: ""})
    return {"tpu": _replica_node_type("tpu", _T4, min_w=min_w, max_w=max_w)}


def _seam_ns(nt, cid, res, lbls, busy_keys=(), idle_ms=0, nid=None):
    st = NodeStatus.RUNNING if busy_keys else NodeStatus.IDLE
    avail = {**res, **{k: 0.0 for k in busy_keys}}
    return NodeState(
        node_id=nid or cid.encode().ljust(28, b"\0"),
        instance_id=cid,
        ray_node_type_name=nt,
        status=st,
        idle_duration_ms=0 if busy_keys else idle_ms,
        total_resources=res,
        available_resources=avail,
        labels=lbls,
    )


class _SpyScheduler(ResourceDemandScheduler):
    def __init__(self):
        super().__init__()
        self.seen_requests: List[SchedulingRequest] = []

    def schedule(self, request: SchedulingRequest) -> SchedulingReply:
        self.seen_requests.append(request)
        return super().schedule(request)


def _seam_wg(base, name, hosts, max_r, lim, sel=None, ann=None, label_refs=None):
    wg = copy.deepcopy(base)
    wg.update(
        groupName=name,
        replicas=0,
        minReplicas=0,
        maxReplicas=max_r,
        numOfHosts=hosts,
        rayStartParams={},
    )
    if label_refs is not None:
        wg["labelRefs"] = label_refs
    wg["template"].setdefault("metadata", {})["annotations"] = ann or {}
    wg["template"]["spec"]["nodeSelector"] = sel or {}
    wg["template"]["spec"]["containers"][0]["resources"] = {
        "limits": lim,
        "requests": lim,
    }
    return wg


def _seam_cr_acfg(build_wgs, name=None):
    from ray.autoscaler._private.kuberay.autoscaling_config import (
        _derive_autoscaling_config_from_ray_cr,
    )
    from ray.tests.kuberay.test_autoscaling_config import get_basic_ray_cr

    cr = get_basic_ray_cr()
    cr["metadata"]["namespace"] = "default"
    if name:
        cr["metadata"]["name"] = name
    cr["spec"]["headGroupSpec"]["rayStartParams"] = {"num-cpus": "0"}
    cr["spec"]["workerGroupSpecs"] = build_wgs(cr["spec"]["workerGroupSpecs"][0])
    acfg = AutoscalingConfig(
        _derive_autoscaling_config_from_ray_cr(cr), skip_content_hash=True
    )
    return cr, acfg, acfg.get_node_type_configs()


def _make_seam_im(cluster_id: str):
    storage = InstanceStorage(cluster_id=cluster_id, storage=InMemoryStorage())
    im = InstanceManager(
        instance_storage=storage, instance_status_update_subscribers=[]
    )
    hnid = b"h".ljust(28, b"\0")
    hkw = dict(
        instance_id="h0",
        instance_type="headgroup",
        status=Instance.RAY_RUNNING,
        node_kind=NodeKind.HEAD,
        node_id=hnid.hex(),
        cloud_instance_id="hpod",
        version=0,
    )
    assert storage.batch_upsert_instances(
        [Instance(**hkw)], expected_storage_version=0
    )[0]
    hns = NodeState(
        node_id=hnid,
        instance_id="hpod",
        ray_node_type_name="headgroup",
        status=NodeStatus.RUNNING,
    )
    return storage, im, hns


def _seam_reconcile(im, scheduler, provider, acfg, cloud, ns_list, gangs=(), tasks=()):
    crs = ClusterResourceState(
        node_states=ns_list,
        pending_gang_resource_requests=list(gangs),
        pending_resource_requests=list(tasks),
    )
    Reconciler.reconcile(
        im, scheduler, provider, CloudResourceMonitor(), crs, cloud, acfg
    )


def _cnt_by_type(insts, st):
    from collections import Counter

    ts = [
        i.instance_type
        for i in insts.values()
        if i.node_kind != NodeKind.HEAD and i.status == st
    ]
    return dict(Counter(ts))


TPU_LABELS = {_ACC: "TPU-V6E", _TOPO: "4x4", _POD: "v6e-16"}
_TOPO_CHIPS = {"4x4": 16, "2x4": 8, "2x2": 4, "2x2x2": 8}
_HEAD_RES = {"CPU": 4, "TPU": 4, _H16: 1}


def _tpu_config(
    name="tpu_4x4",
    min_workers=0,
    max_workers=16,
    resources=None,
    labels=None,
    workers_per_replica=-1,
    priority=0,
):
    res, lbls = resources or _T4, TPU_LABELS if labels is None else labels
    if workers_per_replica == -1:
        topo, tpu_n = lbls.get(_TOPO), int(res.get("TPU", 0))
        ok = topo in _TOPO_CHIPS and tpu_n > 0
        workers_per_replica = max(1, _TOPO_CHIPS[topo] // tpu_n) if ok else None
    heads = tuple(
        sorted(k for k in res if k.startswith("TPU-") and k.endswith("-head"))
    )
    return _replica_node_type(
        name,
        res,
        size=workers_per_replica,
        min_w=min_workers,
        max_w=max_workers,
        dom=_SLICE if workers_per_replica is not None else None,
        wid=_WID if workers_per_replica is not None else None,
        heads=heads if workers_per_replica is not None else (),
        labels=lbls,
        rt_keys=(),
        prio=priority,
    )


TPU_CONFIGS, TPU_LAUNCH_4 = {"tpu_4x4": _tpu_config()}, {"tpu_4x4": 4}
TPU_SINGLE = _tpu_config(
    "tpu_single",
    0,
    4,
    {"CPU": 4, "TPU": 8},
    {_ACC: "TPU-V6E", _TOPO: "2x4", _POD: "v6e-8"},
)
_CPU_AND_TPU = {**TPU_CONFIGS, "cpu": _tpu_config("cpu", 0, 8, _C8, {})}


def _tpu_host(iid, s, w=0, used=None, idle_ms=0, head=False, rep=None, **extra):
    res, lbl = {**_T4, **({_H16: 1} if head else {}), **extra}, {
        **TPU_LABELS,
        _SLICE: s,
        _WID: str(w),
    }
    return _run_node("tpu_4x4", iid, res, lbl, used, idle_ms, rep=rep)


def _pending_tpu(iid, status=Instance.ALLOCATED, nt="tpu_4x4", rep=None):
    return _pending_node(nt, iid, status, rep=rep)


PENDING_TPU_SLICE = [_pending_tpu(f"p{w}") for w in range(4)]
TPU_MIN_4_CONFIG = {"tpu_4x4": _tpu_config(min_workers=4)}
TPU_MAX_4_CONFIG = {"tpu_4x4": _tpu_config(max_workers=4)}
TPU_SINGLE_CONFIG = {"tpu_single": TPU_SINGLE}


def test_multihost_tpu_demands_spread_availability_crc_and_ippr():
    """Whole-replica multi-host TPU launches work with mixed demand, STRICT_SPREAD,
    availability tie-breaks, cluster resource constraints, and IPPR caps."""
    reqs = [_resource_request({"TPU": 4}, 5), _resource_request(_C8, 2)]
    expected = {"tpu_4x4": 4, "cpu": 2}
    _check(_CPU_AND_TPU, reqs=reqs, max_nodes=6, launch=expected, term=[], inf_r=1)
    sp = GangResourceRequest(requests=[_mk_req({"TPU": 4}, [(_ANTI, "sp", "1")])] * 4)
    assert _schedule_gangs(TPU_CONFIGS, [sp]) == (TPU_LAUNCH_4, 0)
    avail_cfgs = {"spot": _tpu_config("spot"), "od": _tpu_config("od")}
    assert _schedule_gangs(avail_cfgs, [sp], avail={"spot": 0.0, "od": 1.0}) == (
        {"od": 4},
        0,
    )
    crc = [ClusterResourceConstraint(resource_requests=[_resource_request({"TPU": 4})])]
    _check(TPU_CONFIGS, gangs=[sp], crc=crc, launch=TPU_LAUNCH_4, term=[])
    specs = IPPRSpecs(groups={"tpu_4x4": _ippr_spec(4, 8, 1000, 2000)})
    sp8 = GangResourceRequest(requests=[_mk_req(_T8, [(_ANTI, "sp8", "1")])] * 4)
    _check(TPU_CONFIGS, gangs=[sp8], ippr_specs=specs, launch=TPU_LAUNCH_4, term=[])


def test_multihost_tpu_idle_and_max_cap_subslice_protection():
    """Idle and max-worker caps terminate whole idle slices without breaking a busy
    slice, and prefer cancelable pending replicas before in-flight requests."""
    hcfg = {"tpu_4x4": _tpu_config(resources=_HEAD_RES)}
    s0 = _tpu_slice("s0", "slice-0", idle_ms=90_000)
    s1 = [
        _tpu_host(f"s1-{w}", "slice-1", w, {"TPU": 4}, 0)
        if w < 2
        else _tpu_host(f"s1-{w}", "slice-1", w, None, 90_000)
        for w in range(4)
    ]
    s0_ids = [f"s0-{w}" for w in range(4)]
    c4_busy = [_run_node("cpu", f"c{i}", _C8, {}, _C8) for i in range(4)]
    tc = TerminationRequest.Cause
    rows = (
        (TPU_CONFIGS, s0 + s1, dict(idle_s=60.0), tc.IDLE),
        (TPU_MAX_4_CONFIG, s0 + s1, {}, tc.MAX_NUM_NODE_PER_TYPE),
        (_CPU_AND_TPU, s0 + c4_busy, dict(max_nodes=6), tc.MAX_NUM_NODES),
    )
    for cfgs, insts, kw, cause in rows:
        r = _check(cfgs, insts, term=s0_ids, **kw)
        assert all(t.cause == cause for t in r.to_terminate)
    _check(
        TPU_MAX_4_CONFIG, s0[:3] + PENDING_TPU_SLICE, term=[f"p{i}" for i in range(4)]
    )
    ri4 = [_pending_tpu(f"ri{i}", Instance.RAY_INSTALLING) for i in range(4)]
    q4 = [_pending_tpu(f"q{i}", Instance.QUEUED) for i in range(4)]
    rm = _check(hcfg, ri4 + q4, max_nodes=4, term=[f"q{i}" for i in range(4)])
    assert rm.cluster_resources[_H16] == 1.0
    rq4 = [_pending_tpu(f"rq{i}", Instance.REQUESTED) for i in range(4)]
    al4 = [_pending_tpu(f"al{i}", Instance.ALLOCATED) for i in range(4)]
    _check(hcfg, rq4 + al4, max_nodes=4, term=[f"al{i}" for i in range(4)])
    cpu1 = {"cpu": _replica_node_type("cpu", {"CPU": 2}, max_w=1)}
    _check(
        cpu1,
        [
            _pending_node("cpu", "rq", Instance.REQUESTED),
            _pending_node("cpu", "al", Instance.ALLOCATED),
        ],
        term=["al"],
    )


def test_multihost_tpu_idle_scale_down_whole_and_min_workers():
    """Idle scale-down removes whole slices (including unlabeled buckets) while
    preserving `min_worker_nodes`."""
    hcfg = {"tpu_4x4": _tpu_config(resources=_HEAD_RES)}
    al8 = [_pending_tpu(f"p{i}") for i in range(8)]
    for s0_n, s1_n in ((4, 3), (3, 3), (3, 0)):
        xs = _tpu_slice("s0", "slice-0", wids=range(s0_n), idle_ms=90_000, head0=True)
        xs += _tpu_slice("s1", "slice-1", wids=range(s1_n), used={"TPU": 4}, head0=True)
        _check(hcfg, xs, idle_s=30.0, term=[f"s0-{w}" for w in range(s0_n)])
    s_a = _tpu_slice("s0", "slice-0", idle_ms=60_000)
    s_b = _tpu_slice("s1", "slice-1", idle_ms=60_001)
    un8 = [
        _run_node("tpu_4x4", f"u{i}", _T4, dict(TPU_LABELS), idle_ms=90_000)
        for i in range(8)
    ]
    _check(TPU_MIN_4_CONFIG, s_a + s_b, idle_s=30.0, term=4)
    _check(TPU_MIN_4_CONFIG, un8, idle_s=30.0, term=4)
    for min_w, exp_n in ((4, 4), (0, 8)):
        c = {"tpu_4x4": _tpu_config(min_workers=min_w)}
        _check(c, al8, pending_idle_s=10.0, unneeded=8, term=exp_n)


def test_multihost_tpu_pending_idle_priority_and_timestamp_release():
    """Idle termination prioritizes QUEUED pending replicas before running slices
    and releases only the terminated pending nodes' unneeded timestamps."""
    q4 = [_pending_tpu(f"q{i}", Instance.QUEUED) for i in range(4)]
    s0_i = _tpu_slice("s0", "slice-0", idle_ms=90_000)
    _check(
        TPU_MIN_4_CONFIG,
        s0_i + q4,
        idle_s=10.0,
        pending_idle_s=10.0,
        unneeded=4,
        term=[f"q{i}" for i in range(4)],
    )
    cpu1 = {"cpu": _replica_node_type("cpu", _C4, min_w=1, max_w=4)}
    c_in = [
        _run_node("cpu", "c0", _C4, {}, idle_ms=90_000),
        _pending_node("cpu", "cq0", Instance.QUEUED),
    ]
    _check(cpu1, c_in, idle_s=10.0, pending_idle_s=10.0, unneeded=1, term=["cq0"])
    sj = ResourceDemandScheduler(event_logger)
    exp_j = [f"s0-{w}" for w in range(3)] + [f"p{i}" for i in range(4)]
    _check(
        TPU_CONFIGS,
        s0_i[:3] + PENDING_TPU_SLICE,
        idle_s=10.0,
        pending_idle_s=10.0,
        unneeded=4,
        sched=sj,
        term=exp_j,
    )
    assert sj._pending_unneeded_since_s["tpu_4x4"] == []
    now = time.monotonic()
    old_ts, fresh_ts = now - 500.0, now - 2.0
    sp2 = ResourceDemandScheduler(event_logger)
    q8 = [_pending_tpu(f"q{i}", Instance.QUEUED) for i in range(8)]
    ts = {"tpu_4x4": [fresh_ts] * 4 + [old_ts] * 4}
    _check(TPU_CONFIGS, q8, pending_idle_s=10.0, unneeded=ts, sched=sp2, term=4)
    assert sp2._pending_unneeded_since_s["tpu_4x4"] == [fresh_ts] * 4


def test_multihost_tpu_staggered_boot_protects_busy_slice():
    """Unattributed booting pods are held when an incomplete running slice is still
    busy or recently active so staggered multi-host boots are not torn down."""
    al8 = [_pending_tpu(f"p{i}") for i in range(8)]
    s0_2 = [
        _tpu_host("s0-0", "slice-0", 0, {"TPU": 4}, head=True),
        _tpu_host("s0-1", "slice-0", 1, {"TPU": 4}),
    ]
    for mx in (16, 4):
        c = {"tpu_4x4": _tpu_config(max_workers=mx, resources=_HEAD_RES)}
        _check(
            c,
            s0_2 + PENDING_TPU_SLICE[:2],
            idle_s=30.0,
            pending_idle_s=10.0,
            unneeded=2,
            term=[],
        )
    p1 = [_tpu_host("s1-0", "slice-1", 0, {"TPU": 4})]
    p1 += _tpu_slice("s2", "slice-2", wids=(0, 1, 2), idle_ms=5_000) + PENDING_TPU_SLICE
    _check(
        TPU_CONFIGS,
        p1,
        idle_s=30.0,
        pending_idle_s=10.0,
        unneeded=4,
        launch={},
        term=[],
    )
    amb = al8[:6] + [
        _tpu_host("s2-0", "slice-2", 0, idle_ms=75_000),
        _tpu_host("s2-1", "slice-2", 1, idle_ms=10_000),
    ]
    _check(
        TPU_CONFIGS,
        amb,
        reqs=[_resource_request({"CPU": 1, "TPU": 4}, 1, [[(_WID, _IN, ["0"])]])],
        idle_s=60.0,
        pending_idle_s=30.0,
        unneeded=6,
        launch={},
        term=[],
    )


def test_multihost_tpu_head_resources_and_queued_crc_retention():
    """Head-resource demands and worker-0 selectors retain whole queued replicas
    and scale exact replica counts."""
    hcfg = {"tpu_4x4": _tpu_config(resources=_HEAD_RES)}
    for mn in (0, 4):
        c = {"tpu_4x4": _tpu_config(min_workers=mn, resources=_HEAD_RES)}
        _check(
            c,
            reqs=[_resource_request({_H16: 1}, 4)],
            launch={"tpu_4x4": 16},
            term=[],
        )
    ch = _mk_req({"CPU": 1, "TPU": 1, _H16: 1})
    gs = [
        GangResourceRequest(
            requests=[_mk_req({"CPU": 1, "TPU": 1}, [(_ANTI, "s1", "1")])] * 2
        ),
        GangResourceRequest(requests=[ch]),
    ]
    c4h = {"tpu_4x4": _tpu_config(max_workers=4, resources=_HEAD_RES)}
    _check(c4h, gangs=gs, launch=TPU_LAUNCH_4, term=[], inf_g=0)
    q16 = [_pending_tpu(f"q-{i}", Instance.QUEUED) for i in range(16)]
    w0, h3 = [[(_WID, _IN, ["0"])]], [_resource_request({_H16: 1}, 3)]
    rows = (
        (h3, [], 4),
        ([], [ClusterResourceConstraint(resource_requests=h3)], 4),
        ([_resource_request({"TPU": 4}, 3, w0)], [], 4),
        ([_resource_request({"TPU": 1}, 4, w0)], [], 12),
    )
    for reqs, crc, exp_t in rows:
        _check(
            hcfg,
            q16,
            reqs=reqs,
            crc=crc,
            pending_idle_s=10.0,
            unneeded=16,
            term=exp_t,
        )


def test_multihost_tpu_slot_normalization_and_worker_id_selectors():
    """Head-resource counts and worker-id IN / NOT_IN selectors preserve exact
    per-replica slot bijections."""
    m8 = {"tpu_4x4": _tpu_config(min_workers=8, max_workers=24, resources=_HEAD_RES)}
    c24 = {"tpu_4x4": _tpu_config(max_workers=24, resources=_HEAD_RES)}
    c8 = {"tpu_4x4": _tpu_config(max_workers=8, resources=_HEAD_RES)}
    for cnt, exp_l, exp_h, cfgs in (
        (0, 4, 2.0, m8),
        (5, 16, 5.0, m8),
        (4, 12, 4.0, c24),
    ):
        reqs = [_resource_request({_H16: 1}, cnt)] if cnt else []
        r = _check(
            cfgs, PENDING_TPU_SLICE, reqs=reqs, launch={"tpu_4x4": exp_l}, term=[]
        )
        assert r.cluster_resources[_H16] == exp_h
    s0 = [[(_WID, _IN, ["0"]), (_POD, _IN, ["v6e-16"])]]
    g_h0 = [GangResourceRequest(requests=[_mk_req({_H16: 1}, label_selectors=s0)])]
    assert (
        _check(c8, gangs=g_h0, launch=TPU_LAUNCH_4, term=[]).cluster_resources[_H16]
        == 1.0
    )
    r_ni0 = [_resource_request({"TPU": 4}, 2, [[(_WID, _NOT_IN, ["0"])]])]
    _check(TPU_SINGLE_CONFIG, reqs=r_ni0, launch={}, term=[], inf_r=2)
    for op, val, cnt, exp_l, exp_h in (
        (_IN, "2", 2, 8, 2.0),
        (_NOT_IN, "0", 3, 4, 1.0),
    ):
        reqs = [_resource_request({"TPU": 4}, cnt, [[(_WID, op, [val])]])]
        r = _check(c8, reqs=reqs, launch={"tpu_4x4": exp_l}, term=[])
        assert r.cluster_resources[_H16] == exp_h


def test_multihost_tpu_slot_progression_and_head_normalization():
    """Queued slot packing, memory-constrained head placement, and booting worker-3
    filling preserve exact slot progression."""
    q8 = [_pending_tpu(f"q{i}", Instance.QUEUED) for i in range(8)]
    _check(
        TPU_CONFIGS,
        q8,
        reqs=[_resource_request({"TPU": 4}, 1, [[(_WID, _IN, ["0"])]])],
        pending_idle_s=1.0,
        unneeded=8,
        term=4,
        inf_r=0,
    )
    r_m = {**_HEAD_RES, "memory": 100}
    c_mem = {"tpu_4x4": _tpu_config(max_workers=4, resources=r_m)}
    rm_req = [
        _resource_request({"CPU": 4, "memory": 100}),
        _resource_request({"CPU": 1, _H16: 1}),
    ]
    _check(c_mem, reqs=rm_req, launch=TPU_LAUNCH_4, term=[], inf_r=0)
    sel_sb = [[(_SLICE, _IN, ["s-b"]), (_WID, _IN, ["3"])]]
    sub_g = GangResourceRequest(requests=[_mk_req({"TPU": 4}, label_selectors=sel_sb)])
    for u, ims in (({"TPU": 4}, 0), (None, 90_000)):
        si = _tpu_slice("sp", "s-b", wids=(0, 1, 2), used=u, idle_ms=ims, rep="s-b")
        _ok(
            TPU_CONFIGS,
            si + [_pending_tpu("boot", rep="s-b")],
            gangs=[sub_g],
            idle_s=60.0,
        )


def test_multihost_tpu_fallback_capacity_and_provider_boundary():
    """Fallback selectors, multi-slice queued eviction, provider replica boundaries,
    and single-host GCP TPU configs preserve exact head and slot counts."""
    hcfg = {"tpu_4x4": _tpu_config(resources=_HEAD_RES)}
    q8 = [_pending_tpu(f"q{i}", Instance.QUEUED) for i in range(8)]
    w_fb = [[(_WID, _IN, ["0"])], [(_WID, _IN, ["0", "1", "2", "3"])]]
    fb = _check(
        hcfg,
        q8,
        reqs=[_resource_request({"TPU": 4}, 2, w_fb)],
        pending_idle_s=1.0,
        unneeded=8,
        term=[],
    )
    assert fb.cluster_resources[_H16] == 2.0
    r4b_i = [_tpu_host("s1-0", "s-1", 0, {"TPU": 4}, head=True)]
    r4b_i += (
        _tpu_slice("s1", "s-1", wids=(1, 2))
        + [_tpu_host("s2-0", "s-2", 0, {"TPU": 4}, head=True)]
        + q8
    )
    r4b = _check(hcfg, r4b_i, pending_idle_s=1.0, unneeded=8, term=8)
    assert r4b.cluster_resources == {"CPU": 16.0, "TPU": 16.0, _H16: 2.0}
    c2x4 = {"tpu_2x4": _tpu_config("tpu_2x4", 6, 6, labels=TPU_SINGLE.labels)}
    r5a_i = []
    for s, ws in (("s0", (1,)), ("s1", (1,)), ("s2", (0, 1))):
        r5a_i += _slice_hosts("tpu_2x4", s, s, ws, _T4, rep=s, extra=TPU_SINGLE.labels)
    _check(
        c2x4,
        r5a_i,
        reqs=[_resource_request({"TPU": 4}, 4, [[(_WID, _NOT_IN, ["0"])]])],
        launch={},
        term=[],
        inf_r=1,
    )
    nl_w0 = GangResourceRequest(
        requests=[_mk_req(_T4, label_selectors=[[(_WID, _IN, ["0"])]])]
    )
    r5b_i = [
        _tpu_host("s1-0", "s-1", 0, {"TPU": 4}, head=True, rep="s-1"),
        _tpu_host("s1-1", "s-1", 1, rep="s-1"),
        _tpu_host("s2-3", "s-2", 3, rep="s-2"),
        *_pending_batch("tpu_4x4", "ri", 2, Instance.RAY_INSTALLING, rep="s-1"),
        _pending_tpu("a0", rep="s-2"),
        *_pending_batch("tpu_4x4", "rq", 2, Instance.REQUESTED, rep="s-2"),
    ]
    c8h = {"tpu_4x4": _tpu_config(max_workers=8, resources=_HEAD_RES)}
    r5b = _check(c8h, r5b_i, gangs=[nl_w0], launch={}, term=[], inf_g=0)
    assert r5b.cluster_resources[_H16] == 2.0
    r_gcp, l_gcp = {**_T8, "TPU-v4-16-head": 1}, {_TOPO: "2x2x2", _POD: "v4-16"}
    gcp = {
        "gcp": _tpu_config(
            "gcp",
            max_workers=1,
            resources=r_gcp,
            labels=l_gcp,
            workers_per_replica=None,
        )
    }
    _check(
        gcp,
        reqs=[_resource_request({"TPU-v4-16-head": 1})],
        launch={"gcp": 1},
        term=[],
        inf_r=0,
    )


GPU_LABELS = {_ACC: "GB200"}


def test_generic_worker_replica_config_divisibility():
    """`min_worker_nodes` and `max_worker_nodes` must be multiples of
    `workers_per_replica`."""
    for mn, mx in ((2, 8), (0, 6)):
        with pytest.raises(ValueError, match="workers_per_replica"):
            _replica_node_type("x", _C4, size=4, min_w=mn, max_w=mx)


def test_generic_domainless_replica_group_scaling():
    """Domainless multi-worker groups (e.g., GPU LWS) scale and idle-terminate as
    whole replicas and preserve provider replica boundaries."""

    def _lws(sz=4, mn=0, mx=12):
        return {
            "lws": _replica_node_type(
                "lws", _G8R, size=sz, min_w=mn, max_w=mx, labels=GPU_LABELS
            )
        }

    def _lp(iid, busy=False, rep=None):
        used, ims = ({"GPU": 8}, 0) if busy else (None, 90_000)
        return _run_node("lws", iid, _G8R, dict(GPU_LABELS), used, ims, rep=rep)

    _check(
        _lws(),
        reqs=[_resource_request({"CPU": 1, "GPU": 4}, 2)],
        launch={"lws": 4},
        term=[],
    )
    da = [_lp("g0", True), _lp("g1", True)] + [
        _pending_node("lws", f"a{i}") for i in range(4)
    ]
    _check(_lws(mn=4), da[:2], launch={"lws": 4}, term=[])
    _check(_lws(mn=8), da, launch={"lws": 4}, term=[])
    _check(_lws(mn=12), da, launch={"lws": 4}, term=[])
    b1_i3 = [_lp("A"), _lp("B"), _lp("C", True), _lp("D")]
    _check(_lws(2, 0, 8), b1_i3, idle_s=10.0, term=[])
    _check(_lws(2, 2, 8), b1_i3, idle_s=10.0, term=[])
    i4 = [_lp(c) for c in "ABCD"]
    _check(_lws(2, 2, 8), i4, idle_s=10.0, term=2)
    _check(_lws(2, 0, 8), i4, idle_s=10.0, term=4)
    c_plain = {"lws": _replica_node_type("lws", _G8R, max_w=8, labels=GPU_LABELS)}
    _check(c_plain, b1_i3, idle_s=10.0, term=["A", "B", "D"])
    rq_i = [_lp(f"g{i}") for i in range(4)] + [
        _pending_tpu(f"q{i}", Instance.QUEUED, "lws") for i in range(4)
    ]
    _check(
        _lws(4, 4),
        rq_i,
        idle_s=60.0,
        pending_idle_s=10.0,
        unneeded=4,
        term=[f"q{i}" for i in range(4)],
    )
    lws_lab = [
        _lp("A", rep="rep-0"),
        _lp("B", rep="rep-0"),
        _lp("C", True, "rep-1"),
        _lp("D", rep="rep-1"),
    ]
    _check(_lws(2, 2, 8), lws_lab, idle_s=10.0, term=["A", "B"])
    reshuf = [
        _pending_tpu(
            f"p{i}",
            Instance.RAY_INSTALLING if i in (1, 6) else Instance.ALLOCATED,
            rep="G1" if i < 4 else "G2",
        )
        for i in range(8)
    ]
    g1, g2 = {f"p{i}" for i in range(4)}, {f"p{i}" for i in range(4, 8)}
    assert set(_tids(_sched(TPU_MAX_4_CONFIG, reshuf))) in (g1, g2)
    now = time.monotonic()
    un = {"tpu_4x4": [now - 100.0] * 4 + [now] * 4}
    assert set(
        _tids(_sched(TPU_CONFIGS, reshuf, pending_idle_s=30.0, unneeded=un))
    ) in (
        g1,
        g2,
    )
    half_r = reshuf[:2] + [
        _pending_tpu("r2", Instance.REQUESTED),
        _pending_tpu("r3", Instance.REQUESTED),
    ]
    _check(
        {"tpu_4x4": _tpu_config(max_workers=8)},
        half_r,
        reqs=[_resource_request({"CPU": 1, "TPU": 4}, 4)],
        launch={},
        term=[],
    )


@pytest.mark.skipif(sys.platform == "win32", reason="KubeRay config skipped on Windows")
def test_kuberay_cr_to_scheduler_and_reconciler_full_stack_seam(monkeypatch):
    """Unmocked seam: RayCluster CR -> AutoscalingConfig -> Scheduler -> Reconciler."""
    from collections import Counter, defaultdict

    from ray.autoscaler.v2.instance_manager.node_provider import ICloudInstanceProvider

    class _SeamProvider(ICloudInstanceProvider):
        def __init__(self, instances):
            self._instances, self.begin_steps, self.end_steps = instances, 0, 0

        def reconcile_step(self, step_ctx):
            @contextmanager
            def _cm():
                self.begin_steps += 1
                try:
                    yield
                finally:
                    self.end_steps += 1

            return _cm()

        def update_reconcile_step(self, step_ctx) -> None:
            self.begin_steps += 1

        def get_non_terminated(self):
            return dict(self._instances)

        def terminate(self, ids, request_id):
            return None

        def launch(self, shape, request_id):
            return None

        def poll_errors(self):
            return []

    acc, topo = (
        "cloud.google.com/gke-tpu-accelerator",
        "cloud.google.com/gke-tpu-topology",
    )
    t_lim = {"cpu": "8", "memory": "16Gi", "google.com/tpu": "4"}
    v4_lim = {"cpu": "4", "memory": "8Gi", "google.com/tpu": "4"}
    g_lim = {"cpu": "8", "memory": "16Gi", "nvidia.com/gpu": "8"}
    ann7 = {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"}
    _, acfg, nts = _seam_cr_acfg(
        lambda b: [
            _seam_wg(b, "v6e-16", 4, 3, t_lim, {acc: "tpu-v6e-slice", topo: "4x4"}),
            _seam_wg(b, "tpu7x-ds", 2, 2, t_lim, {acc: "tpu7x"}, ann7),
            _seam_wg(b, "v6e-4", 1, 2, v4_lim, {acc: "tpu-v6e-slice", topo: "2x2"}),
            _seam_wg(b, "gpu-lws", 4, 2, g_lim),
        ]
    )
    monkeypatch.delenv("AUTOSCALER_MAX_CONCURRENT_LAUNCHES", raising=False)
    assert acfg.get_max_concurrent_launches() == sys.maxsize
    monkeypatch.setenv("AUTOSCALER_MAX_CONCURRENT_LAUNCHES", "10")
    assert acfg.get_max_concurrent_launches() == 10
    assert nts["v6e-16"].replica_config == WorkerReplicaConfig(4, _SLICE, _WID, (_H16,))
    assert nts["v6e-16"].runtime_label_keys == (_SLICE, _WID)
    assert nts["tpu7x-ds"].replica_config == WorkerReplicaConfig(
        2, _SLICE, _WID, ("TPU-v7x-16-head",)
    )
    assert nts["v6e-4"].replica_config == WorkerReplicaConfig(
        1, _SLICE, _WID, ("TPU-v6e-4-head",)
    )
    assert nts["gpu-lws"].replica_config == WorkerReplicaConfig(4)
    assert not nts["gpu-lws"].runtime_label_keys
    sh_sel = [[(_TOPO, _IN, ["2x2"]), (_ACC, _IN, ["TPU-V6E"]), (_WID, _IN, ["0"])]]
    v6_reqs = [
        _mk_req(
            {"CPU": 1, "TPU": 4},
            [(_ANTI, "_pg_v6", "")],
            label_selectors=[[(_POD, _IN, ["v6e-16"]), (_WID, _IN, [str(w)])]],
        )
        for w in range(4)
    ]
    v7_reqs = [
        _mk_req(
            {"CPU": 1, "TPU": 4},
            [(_ANTI, "_pg_v7", "")],
            label_selectors=[[(_POD, _IN, ["v7x-16"]), (_WID, _IN, [str(w)])]],
        )
        for w in range(2)
    ]
    gangs = [
        GangResourceRequest(requests=v6_reqs),
        GangResourceRequest(requests=v7_reqs),
        GangResourceRequest(
            requests=[_mk_req({"CPU": 1, "TPU": 4}, [(_AFF, "sh", "")], sh_sel)]
        ),
    ]
    tasks = [_resource_request({_H16: 1}, 2), _resource_request({"GPU": 8})]
    storage, im, hns = _make_seam_im("seam")
    cloud = {"hpod": CloudInstance("hpod", "headgroup", NodeKind.HEAD, True)}
    provider, spy = _SeamProvider(cloud), _SpyScheduler()
    p_idx, rep_seq = 0, defaultdict(int)

    def _tick(ns_list, demand=True):
        gs, ts = (gangs, tasks) if demand else ((), ())
        _seam_reconcile(im, spy, provider, acfg, cloud, ns_list, gs, ts)
        return storage.get_instances()[0]

    def _alloc(insts):
        nonlocal p_idx
        by_b: Dict[Tuple[str, str], List[Instance]] = defaultdict(list)
        for i in sorted(insts.values(), key=lambda x: x.instance_id):
            if i.status == Instance.REQUESTED:
                by_b[(i.instance_type, i.launch_request_id)].append(i)
        for (nt, lid), grp in sorted(by_b.items()):
            sz = nts[nt].workers_per_replica
            for start in range(0, len(grp), sz):
                rid = f"{nt}-rep-{rep_seq[nt]}"
                rep_seq[nt] += 1
                for _ in grp[start : start + sz]:
                    p_idx += 1
                    cid = f"{nt}-p{p_idx}"
                    cloud[cid] = CloudInstance(
                        cid, nt, NodeKind.WORKER, True, lid or None, rid
                    )

    i1 = _tick([hns])
    assert _cnt_by_type(i1, Instance.REQUESTED) == {"v6e-16": 8, "tpu7x-ds": 2}
    assert _cnt_by_type(i1, Instance.QUEUED) == {"gpu-lws": 4, "v6e-4": 1}
    v6_lids = Counter(
        i.launch_request_id
        for i in i1.values()
        if i.instance_type == "v6e-16" and i.status == Instance.REQUESTED
    )
    assert all(lid and cnt % 4 == 0 for lid, cnt in v6_lids.items())
    for exp_al, exp_rq in ((10, {"gpu-lws": 4, "v6e-4": 1}), (15, {})):
        _alloc(i1)
        i1 = _tick([hns])
        if exp_rq:
            assert _cnt_by_type(i1, Instance.ALLOCATED) == {"v6e-16": 8, "tpu7x-ds": 2}
            assert _cnt_by_type(i1, Instance.REQUESTED) == exp_rq
        else:
            assert _cnt_by_type(i1, Instance.ALLOCATED) == {
                "v6e-16": 8,
                "tpu7x-ds": 2,
                "gpu-lws": 4,
                "v6e-4": 1,
            }
            assert _cnt_by_type(i1, Instance.REQUESTED) == {}
        seen = [
            a
            for a in spy.seen_requests[-1].current_instances
            if a.im_instance
            and a.im_instance.status == Instance.ALLOCATED
            and a.im_instance.node_kind == NodeKind.WORKER
        ]
        assert len(seen) == exp_al and all(
            a.cloud_instance_replica_id
            and a.cloud_instance_replica_id == cloud[a.cloud_instance_id].replica_id
            for a in seen
        )
    cids: Dict[str, List[str]] = defaultdict(list)

    def _cid_key(x):
        c = cloud.get(x.cloud_instance_id)
        return (c.replica_id or "" if c else "", x.cloud_instance_id)

    for i in sorted(i1.values(), key=_cid_key):
        if i.node_kind != NodeKind.HEAD and i.status == Instance.ALLOCATED:
            cids[i.instance_type].append(i.cloud_instance_id)
    m16, m8 = float(16 * 1024**3), float(8 * 1024**3)
    base_r = {"CPU": 8.0, "TPU": 4.0, "memory": m16}
    ns_all = [hns]
    for s in range(2):
        for w in range(4):
            r = {**base_r, **({_H16: 1.0} if w == 0 else {})}
            lbl = {**nts["v6e-16"].labels, _SLICE: f"vs-{s}", _WID: str(w)}
            bk = ("TPU",) if (s == 0 and w == 3) else ()
            ns_all.append(
                _seam_ns("v6e-16", cids["v6e-16"][s * 4 + w], r, lbl, bk, 600_000)
            )
    for w, cid in enumerate(cids["tpu7x-ds"]):
        r = {**base_r, **({"TPU-v7x-16-head": 1.0} if w == 0 else {})}
        lbl = {**nts["tpu7x-ds"].labels, _SLICE: "ds-0", _WID: str(w)}
        ns_all.append(_seam_ns("tpu7x-ds", cid, r, lbl, ("TPU",)))
    for cid in cids["v6e-4"]:
        r = {"CPU": 4.0, "TPU": 4.0, "TPU-v6e-4-head": 1.0, "memory": m8}
        lbl = {**nts["v6e-4"].labels, _SLICE: "v4-0", _WID: "0"}
        ns_all.append(_seam_ns("v6e-4", cid, r, lbl, ("TPU",)))
    gr = {"CPU": 8.0, "GPU": 8.0, "memory": m16}
    ns_all += [_seam_ns("gpu-lws", c, gr, {}, (), 600_000) for c in cids["gpu-lws"]]
    i4 = _tick(ns_all, demand=False)
    stop_exp = set(cids["v6e-16"][4:]) | set(cids["gpu-lws"])
    assert {
        i.cloud_instance_id
        for i in i4.values()
        if i.status == Instance.RAY_STOP_REQUESTED
    } == stop_exp
    assert _cnt_by_type(i4, Instance.RAY_RUNNING) == {
        "v6e-16": 4,
        "tpu7x-ds": 2,
        "v6e-4": 1,
    }
    assert provider.begin_steps >= 4 and provider.end_steps == 4


@pytest.mark.parametrize("workers_per_replica", [1, 4])
def test_stop_requested_replica_occupancy_and_min_workers(workers_per_replica):
    wpr = workers_per_replica
    busy_dr = _life_rep("rep-0", Instance.RAY_RUNNING, wpr, True) + _life_rep(
        "rep-1", Instance.RAY_STOP_REQUESTED, wpr, False
    )
    _check(
        _life_cfg(wpr, max_w=8),
        busy_dr,
        reqs=[_resource_request({"TPU": 4}, 4)],
        launch={},
    )
    idle_dr = _life_rep(
        "rep-0", Instance.RAY_STOP_REQUESTED, wpr, False, idle_ms=60_000
    )
    idle_dr += _life_rep("rep-1", Instance.RAY_RUNNING, wpr, False, idle_ms=60_000)
    _check(_life_cfg(wpr, min_w=4, max_w=8), idle_dr, idle_s=10, launch={}, term=[])


def test_multihost_staggered_materialization_and_degraded_termination():
    """Verify staggered multi-host materialization, unattributed/provider degraded
    idle termination, and booting sibling shielding."""
    c12, c8, c16 = _life_cfg(4, max_w=12), _life_cfg(4, max_w=8), _life_cfg()
    for l0, l1 in (("lid-0", "lid-1"), ("lid-batch", "lid-batch")):
        xs = _life_rep("rep-0", busy=True, count=1, lid=l0)
        xs += [_pending_node("tpu", "r1-0", Instance.ALLOCATED, rep="rep-1", lid=l1)]
        xs += _pending_batch(
            "tpu", "req-0", 3, Instance.REQUESTED, lid=l0
        ) + _pending_batch("tpu", "req-1", 3, Instance.REQUESTED, lid=l1)
        _check(
            c12,
            xs,
            reqs=[_resource_request({"TPU": 4}, 11)],
            launch={"tpu": 4},
            term=[],
        )
    mixed = _life_rep("rep-healthy", busy=True, with_rep=False)
    mixed += _life_rep("rep-0", count=2, idle_ms=60_000, with_rep=False)
    mixed += [
        _pending_node("tpu", i, Instance.ALLOCATED) for i in ("a0", "a1", "stray")
    ]
    t_mix = ["a0", "a1", "rep-0-0", "rep-0-1", "stray"]
    _check(c12, mixed, idle_s=10, pending_idle_s=10, unneeded=3, term=t_mix)
    full_deg = _life_rep("full", idle_ms=60_000) + _life_rep(
        "deg", count=3, idle_ms=60_000
    )
    d_ids = ["deg-0", "deg-1", "deg-2"]
    _check(_life_cfg(4, max_w=4), full_deg, term=d_ids)
    req4 = _pending_batch("tpu", "req", 4, Instance.REQUESTED, lid="lid-new")
    req2_h = _pending_batch("tpu", "req-h", 2, Instance.REQUESTED, lid="lid-half")
    exp = time.monotonic() - 100.0
    u1, u2, u4 = {"tpu": [exp]}, {"tpu": [exp, exp]}, {"tpu": [exp] * 4}
    t_ah = ["a-0", "a-1", "half-0", "half-1"]
    for wr in (True, False):
        deg = _life_rep("deg", count=3, idle_ms=60_000, with_rep=wr, lid="lid-deg")
        _check(c16, deg + req4, idle_s=10, term=d_ids)
        half = _life_rep("half", count=2, idle_ms=60_000, with_rep=wr, lid="lid-half")
        _check(c16, half + req2_h, idle_s=10, pending_idle_s=10, term=[])
        al2 = _pending_batch("tpu", "a", 2, rep="half" if wr else None, lid="lid-half")
        _check(c16, half + al2, idle_s=10, pending_idle_s=10, unneeded=u2, term=t_ah)
    deg_p = _life_rep("deg", count=3, idle_ms=60_000, lid="lid-d")
    half_al = _pending_batch("tpu", "g1", 2, rep="G1", lid="lid-g1")
    half_al += _pending_batch("tpu", "req-g1", 2, Instance.REQUESTED, lid="lid-g1")
    _check(c8, deg_p + half_al, idle_s=10, pending_idle_s=10, unneeded=u2, term=d_ids)
    stray, deg_b = _pending_node("tpu", "stray", Instance.ALLOCATED), _life_rep(
        "deg", busy=True, count=3
    )
    _check(
        c8, deg_b + [stray], idle_s=10, pending_idle_s=10, unneeded=u1, term=["stray"]
    )
    req_d = _pending_node("tpu", "req-d-0", Instance.REQUESTED, lid="lid-d")
    _check(
        c8,
        deg_p + [stray, req_d],
        idle_s=10,
        pending_idle_s=10,
        unneeded=u1,
        term=["stray"],
    )
    deg_ab = _life_rep("deg-a", count=3, idle_ms=90_000)
    deg_ab += _life_rep("deg-b", count=3, idle_ms=60_000)
    da_ids, cm4 = ["deg-a-0", "deg-a-1", "deg-a-2"], _life_cfg(4, min_w=4)
    _check(
        cm4,
        deg_ab + [stray],
        idle_s=10,
        pending_idle_s=10,
        unneeded=1,
        term=da_ids + ["stray"],
    )
    _check(cm4, deg_ab + [stray], idle_s=10, pending_idle_s=10, term=da_ids)
    _check(c16, half_al, pending_idle_s=10, unneeded=u2, term=[])
    full_al = _pending_batch("tpu", "g1", 4, rep="G1") + req4
    _check(
        c16,
        full_al,
        pending_idle_s=10,
        unneeded=u4,
        term=["g1-0", "g1-1", "g1-2", "g1-3"],
    )
    _check(c16, half_al[:2], pending_idle_s=10, unneeded=u2, term=["g1-0", "g1-1"])


def test_multihost_draining_spare_priority_and_head_recovery():
    """Verify draining replicas never absorb launches or wedge pending termination,
    and domain-only replicas without worker_index_label_key recover missing head
    resources."""
    exp, c8 = time.monotonic() - 100.0, _life_cfg(4, max_w=8)
    stop_r = _pending_batch(
        "tpu", "stop", 2, Instance.RAY_STOP_REQUESTED, rep="stop-rep", lid="lid-s"
    )
    boot_h = _life_rep("boot-1", count=2, idle_ms=60_000, lid="lid-b")
    req2 = _pending_batch("tpu", "req", 2, Instance.REQUESTED, lid="lid-b")
    _check(c8, stop_r + boot_h + req2, idle_s=10, pending_idle_s=10, term=[])
    exp_ids, u4, u2 = (
        [f"exp-{i}" for i in range(4)],
        {"tpu": [exp] * 4},
        {"tpu": [exp] * 2},
    )
    _check(
        c8,
        stop_r + _pending_batch("tpu", "exp", 4),
        idle_s=10,
        pending_idle_s=10,
        unneeded=u4,
        term=exp_ids,
    )
    stop_u, uq = _pending_batch(
        "tpu", "s", 2, Instance.RAY_STOP_REQUESTED
    ), _pending_batch("tpu", "uq", 2, Instance.QUEUED)
    _check(
        c8,
        stop_u + uq,
        idle_s=10,
        pending_idle_s=10,
        unneeded=u2,
        term=["uq-0", "uq-1"],
    )
    r_npu, r_ldr = {"CPU": 4, "NPU": 2}, {"CPU": 4, "NPU": 2, "ldr": 1}
    rcfg = {
        "r4": _replica_node_type(
            "r4", r_ldr, size=4, max_w=8, dom="v/rack", heads=("ldr",)
        )
    }
    insts = [
        _run_node("r4", f"r-{i}", r_npu, {"v/rack": "rk0"}, rep="rep-0") for i in (0, 1)
    ]
    insts += _pending_batch("r4", "p", 2, rep="rep-0")
    _check(rcfg, insts, reqs=[_resource_request({"ldr": 1})], launch={}, term=[])


def test_non_locality_requests_on_multihost_replicas():
    """Committed multi-host replica hosts (including slot 0 with head_resources)
    are consumed before launching a fresh replica without regressing label tiers."""
    res8 = {"CPU": 8, "TPU": 4, _H16: 1}
    cfgs = {"tpu_4x4": _tpu_config("tpu_4x4", max_workers=8, resources=res8)}
    for cnt, exp_l, exp_inf, exp_h in ((4, 4, 0, 1.0), (5, 8, 0, 2.0), (9, 8, 1, None)):
        l = {"tpu_4x4": exp_l}
        r = _check(
            cfgs,
            [],
            reqs=[_resource_request(_T8, cnt)],
            launch=l,
            term=[],
            inf_r=exp_inf,
        )
        if exp_h is not None:
            assert r.cluster_resources[_H16] == exp_h
    for cnt in (4, 8):
        crc = [
            ClusterResourceConstraint(resource_requests=[_resource_request(_T8, cnt)])
        ]
        _check(cfgs, [], crc=crc, launch={"tpu_4x4": cnt}, term=[], inf_c=0)
    pg1 = GangResourceRequest(requests=_spread_reqs({"CPU": 1, "TPU": 4}, 4, "_pg1"))
    pg2 = GangResourceRequest(requests=_spread_reqs({"CPU": 1, "TPU": 4}, 4, "_pg2"))
    for gs, exp_l in (([pg1], 4), ([pg1, pg2], 8)):
        _check(cfgs, [], gangs=gs, launch={"tpu_4x4": exp_l}, term=[], inf_g=0)
    _check(
        cfgs,
        [],
        reqs=[_resource_request(_T4, 4), _resource_request({_H16: 1}, 1)],
        launch=TPU_LAUNCH_4,
        term=[],
        inf_r=0,
    )
    r2h = _check(
        cfgs, [], reqs=[_resource_request({_H16: 1}, 2)], launch={"tpu_4x4": 8}, term=[]
    )
    assert r2h.cluster_resources[_H16] == 2.0
    tier_cfgs = {
        f"tpu_{t}": _tpu_config(f"tpu_{t}", 0, 8, res8, {**TPU_LABELS, "tier": t})
        for t in ("fb", "pref")
    }
    reqs_t = [
        _resource_request(_T8, 1, [[("tier", _IN, ["fb"])]]),
        _resource_request(_T8, 1, [[("tier", _IN, ["pref"])], [("tier", _IN, ["fb"])]]),
    ]
    _check(tier_cfgs, [], reqs=reqs_t, launch={"tpu_fb": 4, "tpu_pref": 4}, term=[])


def test_partial_replica_slot0_head_resource_gating_and_empty_labels():
    """Partial replicas reserve slot 0 (and head_resources) until the final slot,
    never merge distinct partial replicas, and overwrite empty placeholder labels."""
    lbl = {**TPU_LABELS, _SLICE: "", _WID: ""}
    cfgs = {"tpu_4x4": _tpu_config("tpu_4x4", 0, 16, _HEAD_RES, lbl)}
    for cnt, exp_h in ((1, 0.0), (2, 0.0), (3, 0.0), (4, 1.0)):
        ctx = _mk_ctx(cfgs, _pending_batch("tpu_4x4", "p", cnt))
        assert ctx.get_cluster_resources().get(_H16, 0.0) == exp_h
        for n in ctx.get_nodes():
            assert n.labels.get(_SLICE) and n.labels.get(_WID) in {"0", "1", "2", "3"}
        if cnt < 4:
            assert all(n.labels.get(_WID) != "0" for n in ctx.get_nodes())
        else:
            assert sum(n.labels.get(_WID) == "0" for n in ctx.get_nodes()) == 1
    run_nh = _tpu_slice("r", "s0", wids=(1, 2), rep="rep-s0")
    for k, exp_h in ((1, 0.0), (2, 1.0)):
        xs = run_nh + _pending_batch("tpu_4x4", "p", k, rep="rep-s0")
        assert _mk_ctx(cfgs, xs).get_cluster_resources().get(_H16, 0.0) == exp_h
    two_p = _pending_batch("tpu_4x4", "r0-p", 3, rep="rep-0", lid="L0")
    two_p += [_pending_node("tpu_4x4", "r0-req", Instance.REQUESTED, lid="L0")]
    two_p += _pending_batch("tpu_4x4", "r1-p", 3, rep="rep-1", lid="L1")
    ctx_t = _mk_ctx(cfgs, two_p)
    assert ctx_t.get_cluster_resources().get(_H16, 0.0) == 1.0
    all_n = ctx_t.get_nodes()
    r1_n = [n for n in all_n if n.provider_replica_id == "rep-1"]
    assert len(all_n) == 7 and len(r1_n) == 3
    assert all(n.labels.get(_WID) != "0" for n in r1_n)
    w4_gang = GangResourceRequest(
        requests=[
            _mk_req({"CPU": 1, "TPU": 4}, label_selectors=[[(_WID, _IN, [str(w)])]])
            for w in range(4)
        ]
    )
    _ok(cfgs, two_p, gangs=[w4_gang])


def test_draining_exclusion_lrid_matching_and_placeholders():
    """Draining isolation, non-poisoning counter-cases, exact launch_request_id
    attachment, vanished-batch cleanup, outdated cleanup, and degraded min_workers."""
    cfgs = {"tpu_4x4": _tpu_config(max_workers=12)}
    g4 = GangResourceRequest(
        requests=[
            _mk_req({"CPU": 1, "TPU": 4}, label_selectors=[[(_WID, _IN, [str(w)])]])
            for w in range(4)
        ]
    )
    for st in (Instance.RAY_STOPPING, Instance.TERMINATING, Instance.RAY_STOPPED):
        dr = _tpu_slice("d", "s0", wids=(0, 1), rep="rep-0")
        dr += [_status_row("tpu_4x4", f"d-term-{w}", st, rep="rep-0") for w in (0, 1)]
        _check(cfgs, dr, gangs=[g4], launch=TPU_LAUNCH_4, term=[], inf_g=0)
    old_sh = _status_row(
        "tpu_4x4", "sh-old", Instance.RAY_STOPPED, rep="rep-0", cid="cloud-sh-0"
    )
    _check(
        cfgs,
        _tpu_slice("sh", "s0", rep="rep-0") + [old_sh],
        gangs=[g4],
        launch={},
        term=[],
    )
    restarted = _tpu_slice("rs", "s0", wids=(0, 1), rep="rep-0", lid="lr-rs")
    for inst in restarted:
        inst.im_instance.status_history.add(
            instance_status=Instance.ALLOCATED, timestamp_ns=200
        )
    rs_old = _status_row(
        "tpu_4x4",
        "rs-old",
        Instance.TERMINATED,
        rep="rep-0",
        lid="lr-rs",
        cid="cloud-rs-0",
        history=[(Instance.RAY_RUNNING, 100), (Instance.TERMINATED, 150)],
    )
    restarted += [
        rs_old,
        *_pending_batch("tpu_4x4", "rs-req", 2, Instance.REQUESTED, lid="lr-rs"),
    ]
    _check(cfgs, restarted, gangs=[g4], launch={}, term=[])
    af = _tpu_slice("af", "s0", rep="rep-0", lid="lr-af")
    af += [_status_row("tpu_4x4", "af-fail", Instance.ALLOCATION_FAILED, lid="lr-af")]
    _check(cfgs, af, gangs=[g4], launch={}, term=[])
    conc = _tpu_slice("c0", "s0", wids=(0, 1), used={"TPU": 4}, rep="rep-0", lid="lr-0")
    conc += _tpu_slice("c1", "s1", wids=(0, 1), rep="rep-1", lid="lr-1")
    conc += _pending_batch(
        "tpu_4x4", "p0", 2, Instance.REQUESTED, lid="lr-0"
    ) + _pending_batch("tpu_4x4", "p1", 2, Instance.REQUESTED, lid="lr-1")
    _ok(cfgs, conc, gangs=[g4])
    dr_lr = _tpu_slice("dl", "s0", wids=(0,), rep="rep-drain", lid="lr-drain")
    dr_lr += [
        _status_row(
            "tpu_4x4", "dl-1", Instance.TERMINATING, rep="rep-drain", lid="lr-drain"
        )
    ]
    dr_lr += _pending_batch("tpu_4x4", "dl-req", 2, Instance.REQUESTED, lid="lr-drain")
    _check(cfgs, dr_lr, gangs=[g4], launch=TPU_LAUNCH_4, term=[])
    min4 = {"tpu_4x4": _tpu_config(min_workers=4, max_workers=8)}
    van4 = [
        _status_row(
            "tpu_4x4",
            f"va-{i}",
            Instance.TERMINATED,
            lid="lr-dead",
            history=[(Instance.ALLOCATED, 100)],
        )
        for i in range(4)
    ]
    _check(min4, van4, gangs=[g4], launch=TPU_LAUNCH_4, term=[])
    out_cfg = _tpu_config(min_workers=4, max_workers=8)
    out_cfg.launch_config_hash = "hash-new"
    old_h = _tpu_slice("old", "s-old", wids=(0, 1, 2), rep="rep-old")
    for oh in old_h:
        oh.im_instance.launch_config_hash = "hash-old"
    out_req = SchedulingRequest(
        disable_launch_config_check=False,
        node_type_configs={"tpu_4x4": out_cfg},
        current_instances=old_h,
        replica_view=_synthetic_replica_view({"tpu_4x4": out_cfg}, old_h),
    )
    ro = ResourceDemandScheduler(event_logger).schedule(out_req)
    assert _launch_and_terminate(ro)[0] == TPU_LAUNCH_4 and _tids(ro) == [
        "old-0",
        "old-1",
        "old-2",
    ]
    assert all(t.instance_id for t in ro.to_terminate)
    deg4 = [
        _tpu_host(f"deg-{r}-1", f"sd-{r}", 1, idle_ms=60_000 + r * 1000, rep=f"deg-{r}")
        for r in range(4)
    ]
    rn6 = _check(min4, deg4, idle_s=10, launch={}, term=3)
    assert all(t.instance_id for t in rn6.to_terminate)


def test_stop_requested_and_stopping_live_sibling_subtraction_min_workers():
    """Live siblings of draining replicas (RAY_STOP_REQUESTED and RAY_STOPPING)
    are subtracted from min_worker_nodes headroom so healthy replicas survive."""
    cfgs = _life_cfg(4, min_w=4, max_w=16)

    def _dr(prefix: str, st):
        s0 = _status_row("tpu", f"{prefix}-0", st, rep=prefix)
        return [
            s0,
            *_slice_hosts(
                "tpu", prefix, prefix, (1, 2, 3), _T4, idle=60_000, rep=prefix
            ),
        ]

    r0, r1 = _dr("rep-0", Instance.RAY_STOP_REQUESTED), _dr(
        "rep-1", Instance.RAY_STOPPING
    )
    r2, r3 = _life_rep("rep-2", idle_ms=60_000), _life_rep("rep-3", idle_ms=90_000)
    _check(cfgs, r0 + r1 + r2, idle_s=10, launch={}, term=[])
    r3_ids = ["rep-3-0", "rep-3-1", "rep-3-2", "rep-3-3"]
    _check(cfgs, r0 + r1 + r2 + r3, idle_s=10, launch={}, term=r3_ids)


def test_max_workers_pending_replica_cancelability_and_completeness_order():
    """Verify max-worker scale-down prioritizes cancelable pending states ahead of
    REQUESTED and incomplete replicas ahead of complete ones."""
    c4 = TPU_MAX_4_CONFIG
    al3 = _pending_batch("tpu_4x4", "alloc", 3, rep="rep-alloc")
    rq4 = _pending_batch("tpu_4x4", "req", 4, Instance.REQUESTED, lid="lid-req")
    al_ids = ["alloc-0", "alloc-1", "alloc-2"]
    max_nt_cause = TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE
    _check(c4, al3 + rq4, launch={}, term=al_ids, cause=max_nt_cause)
    _check(
        c4,
        _pending_batch("tpu_4x4", "full", 4, rep="rep-full") + al3,
        term=al_ids,
        cause=max_nt_cause,
    )


def test_enforce_min_workers_ippr_keeps_baseline_resources():
    """min_worker_nodes launches on IPPR-enabled types keep baseline cfg.resources,
    while demand-driven launches still apply IPPR max caps."""
    mb, mm = 4 * 1024**3, 16 * 1024**3
    ips = IPPRSpecs(groups={"cpu_ippr": _ippr_spec(2.0, 8.0, mb, mm)})
    res, r6 = {"CPU": 2.0, "memory": float(mb)}, [_resource_request({"CPU": 6.0})]
    min_c = {"cpu_ippr": _replica_node_type("cpu_ippr", res, min_w=1, max_w=2)}
    dem_c = {"cpu_ippr": _replica_node_type("cpu_ippr", res, min_w=0, max_w=2)}
    r1 = _check(min_c, ippr_specs=ips, launch={"cpu_ippr": 1}, term=[])
    r2 = _check(
        min_c, reqs=r6, ippr_specs=ips, launch={"cpu_ippr": 2}, term=[], inf_r=0
    )
    r3 = _check(dem_c, reqs=r6, ippr_specs=ips, launch={"cpu_ippr": 1}, term=[])
    assert [r.cluster_resources["CPU"] for r in (r1, r2, r3)] == [2.0, 10.0, 8.0]


def test_partial_ray_stop_requested_slice_keeps_single_draining_replica_slot():
    """Partially RAY_STOP_REQUESTED slice stays grouped as 1 draining replica and
    remains isolated from scheduling demand."""
    mixed = _tpu_slice("s0", "slice-draining")
    for w in range(2):
        mixed[w].im_instance.status = Instance.RAY_STOP_REQUESTED
    c8 = {"tpu_4x4": _tpu_config(max_workers=8)}
    _check(
        c8,
        mixed,
        reqs=[_resource_request({"TPU": 4}, 4)],
        launch=TPU_LAUNCH_4,
        term=[],
        inf_r=0,
    )
    _check(
        TPU_MAX_4_CONFIG,
        mixed,
        reqs=[_resource_request({"TPU": 4}, 4)],
        launch={},
        term=[],
        inf_r=4,
    )


@pytest.mark.parametrize("dom_key", [None, _SLICE])
def test_domainless_and_missing_label_multihost_lrid_idle_scaledown(dom_key):
    """Missing runtime domain labels (or dom_key=None) scale down complete idle
    launch_request_id batches while keeping oversized mixed/unattributed batches safe."""
    cfgs = {"lws": _replica_node_type("lws", _G4R, size=2, max_w=12, dom=dom_key)}
    min2 = {
        "lws": _replica_node_type("lws", _G4R, size=2, min_w=2, max_w=12, dom=dom_key)
    }

    def _ln(iid, busy=False, lid=""):
        u, ims = ({"GPU": 4}, 0) if busy else (None, 60_000)
        return _run_node("lws", iid, _G4R, {}, u, ims, lid=lid)

    xs1 = [
        _ln("a0", True, "lid-0"),
        _ln("a1", False, "lid-0"),
        _ln("b0", False, "lid-1"),
        _ln("b1", False, "lid-1"),
    ]
    _check(cfgs, xs1, idle_s=10.0, term=["b0", "b1"])
    m4 = [_ln(f"m{i}", i == 3, "lid-mix") for i in range(4)]
    _check(cfgs, m4, idle_s=10.0, term=[])
    xs2 = [
        _ln("a0", True, "lid-mix"),
        _ln("a1", False, "lid-mix"),
        _ln("b0", True, "lid-mix"),
        _ln("b1", False, "lid-mix"),
    ]
    _check(cfgs, xs2, idle_s=10.0, term=[])
    idle4 = [_ln(f"m{i}", False, "lid-mix") for i in range(4)]
    _check(min2, idle4, idle_s=10.0, term=2)
    _check(cfgs, idle4, idle_s=10.0, term=["m0", "m1", "m2", "m3"])
    _check(cfgs, [_ln(f"u{i}", i == 2) for i in range(4)], idle_s=10.0, term=[])


def test_replica_grouper_exclusive_domain_mixed_and_colliding_provider_ids():
    """Mixed non-provider + provider hosts on an exclusive domain merge cleanly
    when compatible, propagate draining both ways, and keep incompatible or
    colliding provider replicas separate."""
    c = _tpu_nt("tpu2", 2, 8, res=_T4, head="TPU-v5p-8-head")

    def _h(iid, wid, *, rep=None, used=None, idle=0, head=False):
        res = {**_T4, **({"TPU-v5p-8-head": 1} if head else {})}
        return _run_node(
            "tpu2", iid, res, {_SLICE: "slice-0", _WID: str(wid)}, used, idle, rep=rep
        )

    def _s0_req(n):
        return [_resource_request(_T4, n, [[(_SLICE, _IN, ["slice-0"])]])]

    mixed2 = [_h("i1", 0, head=True), _h("i2", 1, rep="prov-1")]
    _check(c, mixed2, reqs=_s0_req(2), launch={}, term=[], inf_r=0)
    _check(c, mixed2, reqs=_s0_req(3), launch={}, term=[], inf_r=1)
    t_row = _status_row(
        "tpu2", "i3-term", Instance.TERMINATING, rep="prov-1", cid="c-i3-term"
    )
    _check(c, mixed2 + [t_row], reqs=_s0_req(1), launch={}, term=[], inf_r=1)
    i1_stop = _h("i1-stop", 0)
    i1_stop.im_instance.status = Instance.RAY_STOP_REQUESTED
    # Compatible merge propagates draining from non-provider host into provider replica.
    _check(
        c,
        [i1_stop, _h("i2-run", 1, rep="prov-1")],
        reqs=_s0_req(1),
        launch={},
        term=[],
        inf_r=1,
    )
    # A complete healthy provider replica sharing the domain label is not poisoned
    # by a separate non-provider draining host that cannot merge into it.
    xs_dr = [
        i1_stop,
        _h("i2-run", 1, rep="prov-1"),
        _pending_node("tpu2", "i3-boot", Instance.ALLOCATED, rep="prov-1"),
    ]
    _check(c, xs_dr, reqs=_s0_req(2), launch={}, term=[], inf_r=0)
    coll = [
        _h("p1-0", 0, rep="prov-1"),
        _pending_node("tpu2", "p1-1", Instance.ALLOCATED, rep="prov-1"),
    ]
    coll += [
        _h("p2-0", 0, rep="prov-2"),
        _pending_node("tpu2", "p2-1", Instance.ALLOCATED, rep="prov-2"),
    ]
    _check(c, coll, reqs=_s0_req(4), launch={}, term=[], inf_r=0)
    _check(c, coll, reqs=_s0_req(5), launch={}, term=[], inf_r=1)
    _check(c, coll + [i1_stop], reqs=_s0_req(4), launch={}, term=[], inf_r=0)
    n_idle = [_h(f"n{w}", w, idle=60_000) for w in (0, 1)]
    p_idle = [_h(f"p{w}", w, rep="prov-1", idle=60_000) for w in (0, 1)]
    p_busy = [_h(f"p{w}", w, rep="prov-1", used={"TPU": 4}) for w in (0, 1)]
    n_busy = [_h(f"n{w}", w, used={"TPU": 4}) for w in (0, 1)]
    p_boot = [
        _h("p0", 0, rep="prov-1", used={"TPU": 4}),
        _pending_node("tpu2", "p1", Instance.ALLOCATED, rep="prov-1"),
    ]
    c_26 = {"tpu2": _tpu_config("tpu2", 2, 6, workers_per_replica=2)}
    c_02 = {"tpu2": _tpu_config("tpu2", 0, 2, workers_per_replica=2)}
    c_06 = {"tpu2": _tpu_config("tpu2", 0, 6, workers_per_replica=2)}
    _check(c_26, n_idle + p_idle, idle_s=10.0, term=2)
    _check(c_02, n_idle + p_busy, idle_s=10.0, term=["n0", "n1"])
    _check(
        c_06,
        n_busy + p_boot,
        reqs=[_resource_request(_T4)] * 3,
        launch={"tpu2": 2},
        term=[],
        inf_r=0,
    )
    dup_w = [
        _h("n0", 0),
        _h("p0", 0, rep="prov-1"),
        _pending_node("tpu2", "p1", Instance.ALLOCATED, rep="prov-1"),
    ]
    _check(c, dup_w, reqs=_s0_req(3), launch={}, term=[], inf_r=0)
    _check(c, dup_w, reqs=_s0_req(4), launch={}, term=[], inf_r=1)


def test_multireplica_midboot_odd_counts_and_staggered_boot():
    """Domainless multi-replica shared-lid batches preserve modulo-size deficit math
    on odd mid-boot counts (3 running + 1 booting) and staggered 2+2 registration."""
    hr, r_h = "clique-head", {**_CG4, "clique-head": 1}

    def _cfg(mn=0, mx=6):
        return {
            "mw": _replica_node_type("mw", r_h, size=2, min_w=mn, max_w=mx, heads=(hr,))
        }

    def _mn(iid, r="rack-0", *, used=None, idle=0, lid="L1", head=False):
        return _run_node(
            "mw", iid, r_h if head else _CG4, {_RK: r}, used, idle, lid=lid
        )

    r0 = _mn("r0", used={"GPU": 4}, head=True)
    r1, r2 = _mn("r1", used={"GPU": 4}), _mn("r2", used={"GPU": 4})
    b3 = _pending_node("mw", "b3", Instance.ALLOCATED, lid="L1")
    xs = [r0, r1, r2, b3]
    _check(_cfg(), xs, reqs=[_resource_request(r_h)], launch={}, term=[], inf_r=0)
    _check(
        _cfg(),
        xs,
        reqs=[_resource_request(_CG4)] * 2,
        launch={"mw": 2},
        term=[],
        inf_r=0,
    )
    r0_s = _mn("r0", used={"GPU": 4}, head=True)
    r0_s.im_instance.status = Instance.RAY_STOP_REQUESTED
    _check(
        _cfg(0, 4), [r0_s, r1, r2, b3], reqs=[_resource_request(_CG4)], term=[], inf_r=1
    )
    stag = [
        _mn("a0", idle=20_000, lid="lid-shared", head=True),
        _mn("b0", idle=20_000, lid="lid-shared", head=True),
        _pending_node("mw", "a1", Instance.RAY_INSTALLING, lid="lid-shared"),
        _pending_node("mw", "b1", Instance.RAY_INSTALLING, lid="lid-shared"),
    ]
    _check(_cfg(2, 4), stag, idle_s=10.0, term=[])


def test_complete_replicas_outrank_degraded_replicas():
    """Complete running replicas outrank degraded sub-replicas even when
    live hosts carry extra runtime resources like object_store_memory and node:<ip>."""
    live = {"CPU": 8, "TPU": 4, "memory": 64e9, "object_store_memory": 19e9}
    cfgs = _tpu_nt("tpu", 4, 12, res={"CPU": 8, "TPU": 4, "memory": 64e9}, head=_H16)
    r0, r1 = [], []
    for w in range(4):
        res = {**live, f"node:10.0.0.{w}": 1, **({_H16: 1} if w == 0 else {})}
        lbl = {_SLICE: "slice-0", _WID: str(w)}
        r0.append(
            _run_node("tpu", f"a{w}", res, lbl, idle_ms=600_000, rep="R0", lid="L0")
        )
    for w in (1, 2, 3):
        res = {**live, f"node:10.0.1.{w}": 1}
        lbl = {_SLICE: "slice-1", _WID: str(w)}
        r1.append(
            _run_node("tpu", f"b{w}", res, lbl, idle_ms=1_000, rep="R1", lid="L1")
        )
    _check(
        cfgs,
        r0 + r1,
        reqs=[_resource_request({"TPU": 4})],
        idle_s=60.0,
        term=[],
        inf_r=0,
    )
    g_h = [GangResourceRequest(requests=[_mk_req({_H16: 1})])]
    _check(cfgs, r0 + r1, gangs=g_h, idle_s=60.0, term=[], inf_g=0)


def test_idle_termination_prefers_degraded_subreplicas_under_min_workers():
    """Idle termination under min_worker_nodes terminates degraded sub-replica units
    before complete replicas whether placeholders are present or torn down."""
    cfgs = _tpu_nt("tpu", 4, 12, mn=4)
    full_s0 = _slice_hosts(
        "tpu", "a", "slice-0", range(4), idle=600_000, rep="R0", lid="L0"
    )
    deg_b = _slice_hosts(
        "tpu", "b", "slice-1", (1, 2, 3), idle=120_000, rep="R1", lid="L1"
    )
    _check(cfgs, full_s0 + deg_b, idle_s=60.0, term=["b-1", "b-2", "b-3"])
    td_xs = full_s0 + _slice_hosts(
        "tpu", "c", "slice-1", range(2), idle=120_000, lid="L1"
    )
    td_xs += _slice_hosts("tpu", "d", "slice-2", range(2), idle=120_000, lid="L2")
    td_xs += [
        _td_row("tpu", "dead1", "L1", "c-dead1"),
        _td_row("tpu", "dead2", "L2", "c-dead2"),
    ]
    _check(cfgs, td_xs, idle_s=60.0, term=["c-0", "c-1", "d-0", "d-1"])


def test_domainless_stop_requested_propagates_replica_draining():
    """Domainless RAY_STOP_REQUESTED nodes enter Stage 1 and mark incomplete peers draining."""
    mw = {"mw": _replica_node_type("mw", _CG4, size=2, max_w=2)}
    r0 = _run_node("mw", "r0", _CG4, {}, lid="L1")
    r0.im_instance.status = Instance.RAY_STOP_REQUESTED
    for peer in (
        _run_node("mw", "r1", _CG4, {}, lid="L1"),
        _pending_node("mw", "b1", Instance.ALLOCATED, lid="L1"),
    ):
        _check(mw, [r0, peer], reqs=[_resource_request({"GPU": 4})], term=[], inf_r=1)


def test_legacy_unattributed_combined_units_chunk_cleanly():
    """Legacy unattributed running + pending pools chunk multi-replica pools above min_workers."""
    tpu2_m = _tpu_nt("tpu2", 2, 4, mn=2, res=_T4)
    r_id = _run_node("tpu2", "r0", _T4, {_SLICE: "s0", _WID: "0"}, idle_ms=120_000)
    _check(
        tpu2_m,
        [r_id, *_pending_batch("tpu2", "up", 3)],
        idle_s=60.0,
        pending_idle_s=10.0,
        unneeded=3,
        term=2,
    )


def test_kuberay_domainless_multihost_cr_seam():
    """Unmocked KubeRay CR -> AutoscalingConfig -> ResourceDemandScheduler seam for
    a non-TPU numOfHosts=2 GPU worker group."""
    lim = {"cpu": "4", "nvidia.com/gpu": "1"}

    def _wgs(b):
        w2 = _seam_wg(b, "gpu-2h", 2, 2, lim)
        w2.update(replicas=2, minReplicas=1)
        return [w2]

    _, _, nts = _seam_cr_acfg(_wgs, name="seam-test")
    gr = {"CPU": 4, "GPU": 1}
    b3 = _pending_node("gpu-2h", "b3", Instance.ALLOCATED, lid="L1")
    r3_i = [
        _run_node("gpu-2h", f"gi{i}", gr, {_RK: "rack-0"}, idle_ms=120_000, lid="L1")
        for i in range(3)
    ]
    _check(
        {"gpu-2h": nts["gpu-2h"]},
        r3_i + [b3],
        idle_s=60.0,
        pending_idle_s=10.0,
        unneeded=1,
        term=2,
    )


def test_duplicate_worker_indices_preserve_head_slot_and_max_workers():
    """Duplicate worker_index_label_key values preserve slot 0 and head_resources on
    total_target <= size, cap placeholders at max_worker_nodes, and ignore backfill placeholders."""
    excl = _tpu_nt("tpu", 4, 4, head=_H16)
    dup = [
        _run_node("tpu", f"d{i}", _T8, {_SLICE: "slice-0", _WID: "1"}, lid="L1")
        for i in range(2)
    ]
    reqs_h0 = [
        _resource_request({"TPU": 4, _H16: 1}, 1, [[(_WID, _IN, ["0"])]]),
        _resource_request({"TPU": 4}, 3),
    ]
    _check(
        excl,
        dup + _pending_batch("tpu", "p", 2, lid="L1"),
        reqs=reqs_h0,
        launch={},
        inf_r=0,
    )
    leaving = _run_node(
        "tpu", "stop-0", _T8, {_SLICE: "old-slice", _WID: "0"}, rep="R_old", lid="L_old"
    )
    leaving.im_instance.status = Instance.RAY_STOP_REQUESTED
    r0_3 = _slice_hosts(
        "tpu", "r0", "slice-0", (1, 2, 3), used={"TPU": 4}, rep="R0", lid="L0"
    )
    _check(excl, [leaving, *r0_3], term=[])
    excl8 = {
        "head": _replica_node_type("head", {"CPU": 2}, max_w=0),
        **_tpu_nt("tpu", 4, 8),
    }
    two2 = _slice_hosts(
        "tpu", "r0", "slice-0", (0, 1), used={"TPU": 4}, rep="R0", lid="L0"
    )
    two2 += _slice_hosts(
        "tpu", "r1", "slice-1", (0, 1), used={"TPU": 4}, rep="R1", lid="L1"
    )
    _check(excl8, [_head_inst("head", "h0", cpu=2.0), *two2], max_nodes=5, term=[])


def test_max_worker_termination_emits_non_empty_instance_ids():
    """Degraded multi-host max-worker terminations always carry non-empty IDs."""
    c8 = _tpu_nt("tpu", 4, 8)
    xs_o = _slice_hosts("tpu", "dp", "s-deg", range(3), rep="R_deg") + _slice_hosts(
        "tpu", "full", "s-full", range(4), used={"TPU": 4}, rep="R_full"
    )
    ro = _check(c8, xs_o, max_nodes=4, term=["dp-0", "dp-1", "dp-2"])
    assert all(t.instance_id for t in ro.to_terminate)


def test_max_workers_terminating_occupancy():
    """Max-worker enforcement accounts for omitted and draining stopping slots."""

    def _stop(nt, iid, sl):
        ai = _run_node(nt, iid, _T8, {_SLICE: sl})
        ai.im_instance.status, ai.ray_node.status = (
            Instance.RAY_STOPPING,
            NodeStatus.DRAINING,
        )
        for st in (
            Instance.RAY_RUNNING,
            Instance.RAY_STOP_REQUESTED,
            Instance.RAY_STOPPING,
        ):
            ai.im_instance.status_history.add(instance_status=st)
        return ai

    xs4 = [_stop("tpu", f"st-{k}", "s0") for k in range(4)] + _pending_batch(
        "tpu", "sq", 4, Instance.QUEUED
    )
    _check(_tpu_nt("tpu", 4, 4), xs4, term=[f"sq-{k}" for k in range(4)])
    cfgs_g = {**_tpu_nt("tpu_a", 4, 8, mn=4), **_tpu_nt("tpu_b", 4, 8)}
    st5 = [_stop("tpu_b", f"sb-st-{k}", f"sb-{k // 4}") for k in range(5)]
    _check(cfgs_g, st5, max_nodes=8, launch={})


def test_replica_label_delivery_failure_stops_simulation_and_partial_stays_fail_open():
    """Full RAY_RUNNING replicas missing declared replica labels stop simulated
    scale-up for those keys across ticks, while partial or incomplete replicas stay fail-open."""
    cfgs = _tpu_nt("v6e-16", 4, 16)
    wid_reqs = [
        _resource_request({"TPU": 4}, 1, [[(_WID, _IN, [str(w)])]]) for w in range(4)
    ]

    def _mk_r(p, lbl=None, used=None, rep=None, lid=""):
        return [
            _run_node("v6e-16", f"{p}-{w}", _T8, lbl or {}, used, rep=rep, lid=lid)
            for w in range(4)
        ]

    unlab, sched_mt = _mk_r("u"), ResourceDemandScheduler()
    for tick in (unlab, unlab + _mk_r("u2")):
        _check(cfgs, tick, reqs=wid_reqs, sched=sched_mt, launch={}, inf_r=4)
    for insts in (_mk_r("pm", rep="rep-pm"), _mk_r("wm", {_SLICE: "slice-wm"})):
        _check(cfgs, insts, reqs=wid_reqs, launch={}, inf_r=4)
    part = _slice_hosts(
        "v6e-16", "p", "slice-p", (0, 1), used={"TPU": 4}, rep="rep-part"
    )
    part += [_run_node("v6e-16", f"p-{w}", _T8, {}, rep="rep-part") for w in (2, 3)]
    inc = [_run_node("v6e-16", f"inc-{w}", _T8, {}, lid="L_inc") for w in (0, 1)]
    inc += _pending_batch("v6e-16", "inc", 2, lid="L_inc")
    mix = _slice_hosts(
        "v6e-16", "ml", "slice-ml", range(4), used={"TPU": 4}, rep="rep-ml"
    )
    mix += _mk_r("mu", used={"TPU": 4}, rep="rep-mu")
    for insts in (part, inc, mix):
        _check(cfgs, insts, reqs=wid_reqs, launch={"v6e-16": 4}, term=[], inf_r=0)


def test_unlabeled_multireplica_partial_idle_scale_down():
    """Domainless all-idle multi-replica batch splits healthy multiples so 1 idle
    replica scales down cleanly while siblings host active tasks."""
    cfgs = {
        "gpu-plain": _replica_node_type("gpu-plain", _G4R, size=3, max_w=6, idle_s=60.0)
    }
    ns = [
        _run_node("gpu-plain", f"p-{w}", _G4R, {}, idle_ms=120_000, lid="L_batch")
        for w in range(6)
    ]
    t3 = ["p-3", "p-4", "p-5"]
    _check(
        cfgs,
        ns,
        reqs=[_resource_request({"GPU": 4}, 3)],
        idle_s=60.0,
        launch={},
        term=t3,
    )


def test_min_workers_capped_by_per_type_max_workers_post_min():
    """Enforcing max_worker_nodes after min_worker_nodes clamps min-worker additions."""
    cfgs = _tpu_nt("tpu", 4, 4, mn=4)
    pod = _run_node("tpu", "p-0", _T8, {_SLICE: "slice-0", _WID: "0"}, rep="rep-0")
    s = ResourceDemandScheduler()
    _check(cfgs, [pod], sched=s, max_nodes=8, launch={})
    _check(cfgs, [pod], sched=s, max_nodes=8, launch={}, term=[])
    cfgs_h, sh = {
        **cfgs,
        "cpu": _replica_node_type("cpu", {"CPU": 4, "HELPER": 1}, max_w=4),
    }, ResourceDemandScheduler()
    _sched(cfgs_h, [pod], sched=sh, max_nodes=8)
    r_h = [_resource_request({"HELPER": 1}, 4)]
    _check(
        cfgs_h,
        [pod],
        reqs=r_h,
        sched=sh,
        max_nodes=8,
        launch={"cpu": 4},
        term=[],
        inf_r=0,
    )


def test_healed_labeled_replica_with_retained_terminal_sibling_idle_and_demand():
    """A healed labeled multi-host replica retaining a 24h TERMINATED sibling row
    must neither poison active draining checks nor suppress newer batches."""
    excl = _tpu_nt("tpu", 4, 4)
    r4 = [_resource_request({"TPU": 4.0}, 4)]

    def _pod(iid, cid, wid, *, lid="", idle_ms=0, free=False):
        used = None if (idle_ms or free) else _T8
        lbl = {_SLICE: "slice-0", _WID: str(wid)}
        ai = _run_node("tpu", iid, _T8, lbl, used, idle_ms, rep="rep-0", lid=lid)
        ai.cloud_instance_id = ai.im_instance.cloud_instance_id = cid
        ai.ray_node.instance_id = cid
        return ai

    for mode, h_cid in (("new-pod", "c-new"), ("same-cid", "c-dead")):
        for ims in (5_000, 0):
            fr = ims == 0
            xs = [
                _pod(f"w-{mode}-{w}", f"c-{w}", w, lid="L1", idle_ms=ims, free=fr)
                for w in range(3)
            ]
            xs.append(_pod(f"w-{mode}-3", h_cid, 3, idle_ms=ims, free=fr))
            xs.append(_td_row("tpu", "t-dead", "L1", "c-dead", rep="rep-0"))
            view = _synthetic_replica_view(excl, xs)
            assert view is not None and view.non_fillable_reps == set()
            if mode == "new-pod":
                live_c = {
                    i.cloud_instance_id: CloudInstance(
                        i.cloud_instance_id,
                        "tpu",
                        NodeKind.WORKER,
                        True,
                        replica_id="rep-0",
                    )
                    for i in xs[:-1]
                }
                mv = MultiHostReplicaView.build(
                    [i.im_instance for i in xs], live_c, {"tpu": 4}
                )
                assert mv.non_fillable_reps == set()
                if ims:
                    rkw = dict(
                        disable_launch_config_check=True,
                        node_type_configs=excl,
                        current_instances=xs[:-1],
                        idle_timeout_s=1.0,
                        replica_view=mv,
                    )
                    assert (
                        len(
                            ResourceDemandScheduler(event_logger)
                            .schedule(SchedulingRequest(**rkw))
                            .to_terminate
                        )
                        == 4
                    )
            assert all(not n.is_draining_replica for n in _mk_ctx(excl, xs).get_nodes())
            if ims:
                ri = _check(excl, xs, idle_s=1.0, term=4)
                assert all(
                    t.cause == TerminationRequest.Cause.IDLE for t in ri.to_terminate
                )
            else:
                _check(excl, xs, reqs=r4, launch={}, inf_r=0)
    bf = [
        _pod("b0", "cb0", 0, lid="L1", free=True),
        _pod("b1", "cb1", 1, lid="L1", free=True),
        _td_row("tpu", "b-dead", "L1", "cb-dead", rep="rep-0"),
        _status_row("tpu", "b2", Instance.ALLOCATED, rep="rep-0", lid="L2", cid="cb2"),
        _pending_node("tpu", "b3", Instance.REQUESTED, lid="L2"),
    ]
    bfv = _synthetic_replica_view(excl, bf)
    assert bfv is not None and bfv.owed_batch_slots("tpu", "rep-0", "L1", 4) == 0
    assert bfv.owed_batch_slots("tpu", "rep-0", "L2", 4) == 1
    _check(excl, bf, reqs=r4, launch={}, inf_r=0)


def test_global_max_workers_canceling_unlabeled_min_launches_preserves_valid_queued():
    """Canceling speculative unlabeled min-worker launches for global max_num_nodes
    must immediately drop their alignment tax so valid sibling QUEUED batches survive."""

    def _mk(min_a):
        return {
            "tpu_a": _replica_node_type(
                "tpu_a", {"CPU": 1, "TPU_A": 1}, size=4, min_w=min_a, max_w=12
            ),
            "tpu_b": _replica_node_type(
                "tpu_b", {"CPU": 1, "TPU_B": 1}, size=2, max_w=8
            ),
            "cpu": _replica_node_type("cpu", {"CPU": 1}, max_w=8),
        }

    r_a = {"CPU": 1.0, "TPU_A": 1.0}
    base = [_run_node("tpu_a", "ta0", r_a, {}, r_a, lid="La0")]
    base += [
        _run_node("cpu", f"c{i}", {"CPU": 1.0}, {}, {"CPU": 1.0}) for i in range(3)
    ]
    gb = GangResourceRequest(
        requests=[ResourceRequest(resources_bundle={"TPU_B": 1.0}) for _ in range(2)]
    )
    _check(_mk(0), base, gangs=[gb], max_nodes=8, launch={"tpu_b": 2}, term=[], inf_g=0)
    _ok(
        _mk(8),
        base + _pending_batch("tpu_b", "qb", 2, Instance.QUEUED),
        gangs=[gb],
        max_nodes=8,
    )


def test_unlabeled_legacy_multihost_opaque_whole_replica_contract():
    """Legacy unlabeled multi-host node types stay safe as opaque whole-replica counts:
    no crash, zero placeholders, strict workers_per_replica multiples, atomic idle scale-down."""

    def _mk(mx):
        return {
            "tpu_u": _replica_node_type("tpu_u", _T8, size=4, max_w=mx, idle_s=60.0)
        }

    cfgs = _mk(8)
    mixed = [
        _run_node("tpu_u", f"r-{i}", _T8, {}, {"TPU": 4}, lid="L0") for i in range(3)
    ]
    mixed += [
        _pending_node("tpu_u", "d-0", Instance.RAY_STOP_REQUESTED, lid="L1"),
        _pending_node("tpu_u", "b-0", Instance.ALLOCATED, lid="L2"),
    ]
    ctx = _mk_ctx(cfgs, mixed, max_num_nodes=8)
    assert (
        len(ctx.peek_nodes()) == len(mixed)
        and not ctx.get_missing_replica_slots_for_max()
    )
    assert all(n.im_instance_id for n in ctx.peek_nodes())
    dem = [_resource_request({"TPU": 4}, 2)]
    _check(cfgs, mixed, reqs=dem, max_nodes=8, launch={}, term=[])
    _check(_mk(12), mixed, reqs=dem, max_nodes=12, launch={"tpu_u": 4}, term=[])
    mix_i = [_run_node("tpu_u", "m-0", _T8, {}, {"TPU": 4}, lid="L_mix")]
    mix_i += [
        _run_node("tpu_u", f"m-{i}", _T8, {}, idle_ms=120_000, lid="L_mix")
        for i in (1, 2, 3)
    ]
    _check(cfgs, mix_i, idle_s=60.0, term=[])
    idle8 = [
        _run_node("tpu_u", f"i-{i}", _T8, {}, idle_ms=120_000, lid="L_idle")
        for i in range(8)
    ]
    _check(cfgs, idle8, reqs=[_resource_request({"TPU": 4}, 4)], idle_s=60.0, term=4)
    _check(cfgs, idle8, idle_s=60.0, term=8)


def test_max_workers_shrink_prioritizes_draining_or_incomplete_replica_first():
    """When maxReplicas shrinks while one multi-host slice is partially draining
    or incomplete and another slice is healthy, evict the draining/incomplete slice
    first so shrinking never destroys both slices; keep healthy tie-breaking intact."""
    c4 = TPU_MAX_4_CONFIG
    healthy = _tpu_slice("h", "slice-healthy", idle_ms=60_000, rep="rep-healthy")
    h_ids = [f"h-{i}" for i in range(4)]
    max_nt_cause = TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE
    max_glob_cause = TerminationRequest.Cause.MAX_NUM_NODES

    # 1. Partially draining slice (3 busy RAY_RUNNING + 1 RAY_STOPPING omitted pod)
    # vs healthy idle slice -> evicts draining slice regardless of input order.
    drain_stop = _tpu_slice(
        "d", "slice-drain", wids=(0, 1, 2), used=_T4, rep="rep-drain"
    ) + [_pending_node("tpu_4x4", "d-3", Instance.RAY_STOPPING, rep="rep-drain")]
    d_ids = ["d-0", "d-1", "d-2"]
    for insts in (drain_stop + healthy, healthy + drain_stop):
        rc = _check(c4, insts, launch={}, term=d_ids, cause=max_nt_cause)
        assert not (set(_tids(rc)) & set(h_ids))

        # 2. Partially draining slice via RAY_STOP_REQUESTED (full len==4, is_leaving=True)
        # vs healthy idle slice -> evicts draining slice first.
    drain_sr = _tpu_slice("sr", "slice-sr", used=_T4, rep="rep-sr")
    drain_sr[3].im_instance.status = Instance.RAY_STOP_REQUESTED
    sr_ids = [f"sr-{i}" for i in range(4)]
    for insts in (drain_sr + healthy, healthy + drain_sr):
        _check(c4, insts, launch={}, term=sr_ids, cause=max_nt_cause)

        # 3. Incomplete degraded slice (3 busy RAY_RUNNING pods, len < size) vs healthy
        # idle slice -> evicts incomplete slice first.
    inc3 = _tpu_slice("inc", "slice-inc", wids=(0, 1, 2), used=_T4, rep="rep-inc")
    for insts in (inc3 + healthy, healthy + inc3):
        _check(
            c4, insts, launch={}, term=["inc-0", "inc-1", "inc-2"], cause=max_nt_cause
        )

        # 4. Global max_num_nodes shrink also prioritizes draining slice first.
    c8 = {"tpu_4x4": _tpu_config(max_workers=8)}
    _check(
        c8,
        healthy + drain_stop,
        max_nodes=4,
        launch={},
        term=d_ids,
        cause=max_glob_cause,
    )

    # 5. Negative counter-case: two healthy complete slices preserve existing
    # idle/utilization tie-breaking (evict idle ahead of busy, low util ahead of high).
    busy = _tpu_slice("b", "slice-busy", used=_T4, rep="rep-busy")
    half = _tpu_slice("m", "slice-half", used={"CPU": 2, "TPU": 2}, rep="rep-half")
    _check(c4, busy + healthy, launch={}, term=h_ids, cause=max_nt_cause)
    _check(
        c4,
        busy + half,
        launch={},
        term=[f"m-{i}" for i in range(4)],
        cause=max_nt_cause,
    )

    # 6. Negative counter-case: cancelable QUEUED slice still evicts ahead of draining.
    q4 = _pending_batch("tpu_4x4", "q", 4, Instance.QUEUED)
    _check(
        c4,
        drain_stop + q4,
        launch={},
        term=[f"q-{i}" for i in range(4)],
        cause=max_nt_cause,
    )

    # 7. Negative counter-case: cancelable ALLOCATED slice still evicts ahead of
    # non-cancelable partial REQUESTED batch.
    al4 = _pending_batch("tpu_4x4", "al", 4, Instance.ALLOCATED, rep="rep-al")
    rq3 = _pending_batch("tpu_4x4", "rq", 3, Instance.REQUESTED, lid="lid-rq")
    _check(
        c4, al4 + rq3, launch={}, term=[f"al-{i}" for i in range(4)], cause=max_nt_cause
    )

    # 8. Cross-tier: unpinned actively draining RAY_RUNNING slices evict ahead
    # of a complete healthy booting ALLOCATED slice on maxReplicas shrink, while a
    # non-draining incomplete running slice stays protected behind booting ALLOCATED.
    for insts in (drain_sr + al4, al4 + drain_sr):
        _check(c4, insts, launch={}, term=sr_ids, cause=max_nt_cause)
    for insts in (drain_stop + al4, al4 + drain_stop):
        _check(c4, insts, launch={}, term=d_ids, cause=max_nt_cause)
    _check(
        c4,
        inc3 + al4,
        launch={},
        term=[f"al-{i}" for i in range(4)],
        cause=max_nt_cause,
    )

    # 9. Cross-tier negative counter-case: when the draining slice is pinned by a
    # domain-pinned gang request, the unpinned booting slice still evicts first.
    pinned_gang = [_sp(_SLICE, _T4, 4, pin="slice-sr")]
    _check(
        c4,
        drain_sr + al4,
        gangs=pinned_gang,
        launch={},
        term=[f"al-{i}" for i in range(4)],
        cause=max_nt_cause,
    )


def test_missing_replica_slots_leaving_provider_replica_excluded_from_min():
    """Leaving provider replicas count toward missing_for_max but not missing_for_min."""
    c4 = {
        "tpu_a": _replica_node_type("tpu_a", _T8, size=4, min_w=4, max_w=8, dom=_SLICE)
    }
    # End-to-end schedule(): prov-0 has 1 RAY_STOP_REQUESTED + 1 ALLOCATED pod.
    # Excluding leaving prov-0 from missing_for_min ensures min_worker_nodes launches
    # a full 4-node replacement while max_worker_nodes accounts for the 2 missing slots.
    cur = [
        _pending_node("tpu_a", "s-0", Instance.RAY_STOP_REQUESTED, rep="prov-0"),
        _pending_node("tpu_a", "a-0", Instance.ALLOCATED, rep="prov-0"),
    ]
    ctx = _mk_ctx(c4, cur, max_num_nodes=8)
    assert ctx.get_missing_replica_slots_for_max() == {"tpu_a": 2}
    assert ctx.get_missing_replica_slots_for_min() == {}
    _check(c4, cur, launch={"tpu_a": 4}, term=[])


def test_exhausted_sibling_still_commits_multihost_replica_for_preferred_node_ids():
    """A multi-host replica whose running sibling is filled to 0 available resources
    before regular request scheduling must still commit the replica so its remaining
    idle sibling receives `preferred_node_ids` and an unrelated idle replica can
    idle-terminate cleanly."""
    cfgs = _tpu_nt("tpu2", sz=2, mx=8, res=_T8)
    # Place rep-1 BEFORE rep-0 in current_instances so tie-breaking without
    # preferred_node_ids would spill onto rep-1 and prevent rep-1 from terminating.
    rep1 = _slice_hosts("tpu2", "r1", "slice-1", (0, 1), _T8, idle=60_000, rep="rep-1")
    rep0 = _slice_hosts("tpu2", "r0", "slice-0", (0, 1), _T8, idle=60_000, rep="rep-0")

    # 1) Gang fills rep-0 host 0 completely to 0 available resources, so host 0 is
    # filtered into `exhausted_nodes` inside `_sched_resource_requests`. The regular
    # CPU/TPU demand must still prefer rep-0 host 1 so rep-1 idle-terminates.
    pin_r0_w0 = GangResourceRequest(
        requests=[
            _mk_req(
                _T8, label_selectors=[[(_SLICE, _IN, ["slice-0"]), (_WID, _IN, ["0"])]]
            )
        ]
    )
    _check(
        cfgs,
        rep1 + rep0,
        gangs=[pin_r0_w0],
        reqs=[_resource_request({"CPU": 4, "TPU": 4})],
        idle_s=10.0,
        launch={},
        term=["r1-0", "r1-1"],
        cause=TerminationRequest.Cause.IDLE,
        inf_g=0,
        inf_r=0,
    )

    # 2) Counter-case: when rep-0 is draining, it is excluded from committed_replicas
    # so regular demand lands on healthy rep-1 instead (rep-1 stays alive).
    rep0_draining = _slice_hosts(
        "tpu2", "r0", "slice-0", (0, 1), _T8, idle=60_000, rep="rep-0"
    )
    rep0_draining[0].im_instance.status = Instance.RAY_STOP_REQUESTED
    _check(
        cfgs,
        rep1 + rep0_draining,
        reqs=[_resource_request({"CPU": 4, "TPU": 4})],
        idle_s=10.0,
        launch={},
        term=[],
        inf_r=0,
    )


def test_zero_resource_requests_preserve_node_state_cache_and_launch_binpacking():
    """Zero-resource requests (`{}` and `{"GPU": 0}`) must not collapse distinct
    pending node states in `NodeStateCache`, and new-node launch binpacking must
    keep `best_node` at index 0 so subsequent rounds co-pack onto it instead of
    spilling onto an untouched sibling."""
    src = ResourceRequestSource.PENDING_DEMAND

    # 1) NodeStateCache: two identical pending GPU nodes where p1 already holds
    # `{"GPU": 0}` and p0 is untouched (or holds `{}`). Scheduling a CPU-only
    # request must not deduplicate p1 away; p1 wins via gpu_ok=True.
    for p0_init in (None, ResourceRequest(resources_bundle={})):
        p0 = SchedulingNode(
            node_type="gpu_p",
            total_resources={"CPU": 4.0, "GPU": 1.0},
            available_resources={"CPU": 4.0, "GPU": 1.0},
            labels={},
            status=SchedulingNodeStatus.SCHEDULABLE,
            im_instance_id="p0",
            im_instance_status=Instance.ALLOCATED,
        )
        p1 = SchedulingNode(
            node_type="gpu_p",
            total_resources={"CPU": 4.0, "GPU": 1.0},
            available_resources={"CPU": 4.0, "GPU": 1.0},
            labels={},
            status=SchedulingNodeStatus.SCHEDULABLE,
            im_instance_id="p1",
            im_instance_status=Instance.ALLOCATED,
        )
        if p0_init is not None:
            assert p0.try_schedule([p0_init], src)[0] == []
        assert (
            p1.try_schedule([ResourceRequest(resources_bundle={"GPU": 0.0})], src)[0]
            == []
        )

        for attempts_arg in (None, {}):
            best, rem, _ = ResourceDemandScheduler._sched_best_node(
                [_req(1)],
                [p0, p1],
                src,
                {},
                {},
                attempts=attempts_arg,
            )
            assert best is not None and best.im_instance_id == "p1" and rem == []

            # 2) New-node launch binpacking (`launched_nodes.insert(0, best_node)`):
            # scaling from zero on a 2-host CPU replica + 1-host GPU helper node where
            # Round 1 schedules `{}` on replica host 0 while Round 2 exhausts the GPU
            # helper and Round 3 places the fallback CPU demand. Host 0 stays at index 0
            # ahead of untouched sibling host 1, so host 1 remains empty (0 scheduled
            # requests) instead of splitting across hosts.
    cfgs = {
        "rep2": _replica_node_type("rep2", _C4, size=2, max_w=2, dom=_SLICE, wid=_WID),
        "gpu1": _replica_node_type(
            "gpu1", {"CPU": 2, "GPU": 1}, max_w=1, labels={"b": "1"}
        ),
    }
    req_zero = _mk_req({}, label_selectors=[[(_WID, _IN, ["0"])]])
    req_gpu_fill = _mk_req({"CPU": 2}, label_selectors=[[("b", _IN, ["1"])]])
    req_fallback = _mk_req({"CPU": 1}, label_selectors=[[("b", _IN, ["1"])], []])
    ctx = _mk_ctx(cfgs, [])
    nodes, inf = ResourceDemandScheduler._try_schedule(
        ctx, [req_zero, req_gpu_fill, req_fallback], src
    )
    assert not inf
    rep_nodes = [n for n in nodes if n.node_type == "rep2"]
    assert len(rep_nodes) == 2
    by_wid = {n.labels[_WID]: len(n.get_sched_requests(src)) for n in rep_nodes}
    assert by_wid == {"0": 2, "1": 0}


def test_shared_domain_label_does_not_poison_healthy_provider_replica():
    """A draining provider replica must not mark a separate healthy provider
    replica as draining even when both share the same domain label value; a
    non-provider replica without provider_replica_id sharing a draining domain
    label still remains isolated."""
    cfgs = _tpu_nt("tpu2", sz=2, mx=8, res=_T8)
    # Provider replica A is draining (1 RAY_STOP_REQUESTED + 1 RAY_RUNNING),
    # while healthy provider replica B has a distinct provider_replica_id yet
    # shares the same slice label value.
    rep_a = _slice_hosts("tpu2", "a", "shared-slice", (0, 1), _T8, rep="prov-a")
    rep_a[0].im_instance.status = Instance.RAY_STOP_REQUESTED
    rep_b = _slice_hosts(
        "tpu2", "b", "shared-slice", (0, 1), _T8, idle=60_000, rep="prov-b"
    )
    ctx = _mk_ctx(cfgs, rep_a + rep_b)
    by_rep = {
        n.provider_replica_id: n.is_draining_replica
        for n in ctx.peek_nodes()
        if n.provider_replica_id
    }
    assert by_rep == {"prov-a": True, "prov-b": False}

    g2 = GangResourceRequest(
        requests=[
            _mk_req(_T8, label_selectors=[[(_WID, _IN, ["0"])]]),
            _mk_req(_T8, label_selectors=[[(_WID, _IN, ["1"])]]),
        ]
    )
    _check(cfgs, rep_a + rep_b, gangs=[g2], launch={}, term=[], inf_g=0)

    # Counter-case: non-provider replicas (no provider_replica_id) sharing a
    # draining slice label are still treated as draining and trigger a launch.
    no_prov = _slice_hosts("tpu2", "np", "shared-slice", (0, 1), _T8, rep=None)
    no_prov[0].im_instance.status = Instance.RAY_STOP_REQUESTED
    _check(cfgs, no_prov, gangs=[g2], launch={"tpu2": 2}, term=[], inf_g=0)


def test_committed_pending_siblings_preferred_when_headgroup_running():
    """A running headgroup (or unrelated CPU pool) in `existing_nodes` must not
    disable `preferred_node_ids` for pending siblings of a committed multi-host
    TPU replica, so an unrelated idle TPU replica still terminates."""
    cfgs = {
        "headgroup": _replica_node_type("headgroup", _C4, max_w=0),
        "tpu": _tpu_config("tpu", max_workers=8),
    }
    head = _run_node("headgroup", "head-0", _C4, {})
    head.im_instance.node_kind = NodeKind.HEAD
    # Place the idle pending replica first so tie-breaking picks it unless
    # preferred_node_ids steers TPU work onto the committed replica's siblings.
    idle_rep = _pending_batch(
        "tpu", "idle", 4, Instance.ALLOCATED, rep="rep-idle", lid="L-idle"
    )
    comm_h0 = _run_node(
        "tpu",
        "comm-0",
        {"CPU": 4, "TPU": 4, "TPU-v6e-16-head": 1},
        {_SLICE: "slice-comm", _WID: "0"},
        used={"CPU": 4, "TPU": 4},
        rep="rep-comm",
        lid="L-comm",
    )
    comm_pend = _pending_batch(
        "tpu", "comm-p", 3, Instance.ALLOCATED, rep="rep-comm", lid="L-comm"
    )
    current_instances = [head] + idle_rep + [comm_h0] + comm_pend
    req = SchedulingRequest(
        node_type_configs=cfgs,
        current_instances=current_instances,
        resource_requests=[
            ResourceRequestByCount(
                request=_mk_req(
                    {"TPU-v6e-16-head": 1},
                    label_selectors=[[(_WID, _IN, ["0"])]],
                ),
                count=1,
            ),
            ResourceRequestByCount(request=_mk_req({"CPU": 4, "TPU": 4}), count=1),
            ResourceRequestByCount(request=_mk_req({"CPU": 1}), count=1),
        ],
        idle_timeout_s=10.0,
        pending_idle_timeout_s=1.0,
        disable_launch_config_check=True,
        replica_view=_synthetic_replica_view(cfgs, current_instances),
    )
    sched = ResourceDemandScheduler(event_logger)
    with patch("ray.autoscaler.v2.scheduler.time.monotonic", return_value=100.0):
        sched.schedule(req)
    with patch("ray.autoscaler.v2.scheduler.time.monotonic", return_value=200.0):
        reply = sched.schedule(req)
    assert sorted(t.instance_id for t in reply.to_terminate) == [
        f"idle-{i}" for i in range(4)
    ]
    assert all(t.cause == TerminationRequest.Cause.IDLE for t in reply.to_terminate)


def test_gcs_busy_host_marks_multihost_replica_committed_for_idle_siblings():
    """A RAY_RUNNING host that is already busy in GCS (`total > avail`, empty
    `sched_requests`) marks its multi-host replica committed so Tick 2+ tasks
    pack onto its idle siblings instead of spilling onto an idle slice."""
    cfgs = {"tpu_4x4": _tpu_config(max_workers=8)}
    # Put the fully idle slice first so tie-breaking spills onto it unless the
    # busy slice is recognized as committed.
    idle_slice = _tpu_slice("idle", "slice-idle", idle_ms=60_000, rep="rep-idle")
    busy_slice = _tpu_slice("busy", "slice-busy", idle_ms=60_000, rep="rep-busy")
    busy_slice[0].ray_node.available_resources["CPU"] = 0.0
    busy_slice[0].ray_node.available_resources["TPU"] = 0.0
    busy_slice[0].ray_node.idle_duration_ms = 0
    reply = _check(
        cfgs,
        idle_slice + busy_slice,
        reqs=[_resource_request({"CPU": 4, "TPU": 4})],
        idle_s=10.0,
        launch={},
        term=[f"idle-{i}" for i in range(4)],
        inf_r=0,
    )
    assert all(t.cause == TerminationRequest.Cause.IDLE for t in reply.to_terminate)


def test_non_provider_node_merging_into_provider_replica_preserves_draining_domain():
    """When a non-provider running node merges into a provider replica sharing
    its domain label, a RAY_STOPPING non-provider sibling must still mark the
    merged replica draining without poisoning separate pure-provider replicas."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=12, res=_T8)
    n_nonprov = _run_node(
        "tpu4", "np-0", _T8, {_SLICE: "slice-mix", _WID: "0"}, rep=None
    )
    n_stopping = _run_node(
        "tpu4", "np-1", _T8, {_SLICE: "slice-mix", _WID: "1"}, rep=None
    )
    n_stopping.im_instance.status = Instance.RAY_STOPPING
    n_prov = _run_node(
        "tpu4", "p-2", _T8, {_SLICE: "slice-mix", _WID: "2"}, rep="prov-mix"
    )
    insts = [n_nonprov, n_stopping, n_prov]

    ctx = _mk_ctx(cfgs, insts)
    draining_by_id = {n.im_instance_id: n.is_draining_replica for n in ctx.peek_nodes()}
    assert draining_by_id == {"np-0": True, "p-2": True}

    _check(
        cfgs, insts, reqs=[_resource_request(_T8)], launch={"tpu4": 4}, term=[], inf_r=0
    )

    # Counter-case: an unrelated healthy pure-provider replica on the same slice
    # label is not poisoned by the non-provider RAY_STOPPING sibling.
    healthy_prov = _slice_hosts(
        "tpu4", "hp", "slice-mix", (0, 1, 2, 3), _T8, rep="prov-ok"
    )
    ctx_ok = _mk_ctx(cfgs, [n_stopping] + healthy_prov)
    assert all(not n.is_draining_replica for n in ctx_ok.peek_nodes())


def test_to_terminate_outdated_node_does_not_absorb_pending_demand():
    """An outdated node marked TO_TERMINATE must not absorb new pending demand;
    the scheduler launches a fresh node instead."""
    cfgs = {"cpu": _replica_node_type("cpu", _C4, max_w=4)}
    cfgs["cpu"].launch_config_hash = "current-hash"
    outdated = _run_node("cpu", "old-0", _C4, {}, idle_ms=0)
    outdated.im_instance.launch_config_hash = "stale-hash"
    reply = ResourceDemandScheduler(event_logger).schedule(
        SchedulingRequest(
            node_type_configs=cfgs,
            current_instances=[outdated],
            resource_requests=[_resource_request({"CPU": 1})],
            disable_launch_config_check=False,
        )
    )
    assert [t.instance_id for t in reply.to_terminate] == ["old-0"]
    assert [(r.instance_type, r.count) for r in reply.to_launch] == [("cpu", 1)]


def test_idle_running_node_preserved_when_only_queued_nodes_satisfy_min_workers():
    """When min_worker_nodes=1 and only a QUEUED node exists alongside an idle
    RAY_RUNNING node, the running node must not be idle-terminated."""
    cfgs = {"cpu": _replica_node_type("cpu", _C4, min_w=1, max_w=4)}
    running_idle = _run_node("cpu", "run-0", _C4, {}, idle_ms=60_000)
    queued = _pending_node("cpu", "q-0", Instance.QUEUED)
    reply = ResourceDemandScheduler(event_logger).schedule(
        SchedulingRequest(
            node_type_configs=cfgs,
            current_instances=[running_idle, queued],
            idle_timeout_s=10.0,
            pending_idle_timeout_s=100.0,
            disable_launch_config_check=True,
        )
    )
    assert [t.instance_id for t in reply.to_terminate] == []


def test_gcs_busy_host_protects_pending_siblings_past_pending_idle_timeout():
    """Pending siblings of GCS-busy RAY_RUNNING hosts (with zero new
    sched_requests) must not accumulate unneeded-pending timestamps that later
    prematurely expire a newly arrived pending replica."""
    cfgs = {"tpu": _tpu_config("tpu", max_workers=12)}
    busy_a_h0 = _run_node(
        "tpu",
        "busy-a-0",
        _T4,
        {_SLICE: "slice-a", _WID: "0"},
        used={"CPU": 4, "TPU": 4},
        rep="rep-a",
        lid="L-a",
    )
    busy_a_pend = _pending_batch(
        "tpu", "busy-a-p", 3, Instance.ALLOCATED, rep="rep-a", lid="L-a"
    )
    busy_b_h0 = _run_node(
        "tpu",
        "busy-b-0",
        _T4,
        {_SLICE: "slice-b", _WID: "0"},
        used={"CPU": 4, "TPU": 4},
        rep="rep-b",
        lid="L-b",
    )
    busy_b_pend = _pending_batch(
        "tpu", "busy-b-p", 3, Instance.ALLOCATED, rep="rep-b", lid="L-b"
    )
    busy_only = [busy_a_h0] + busy_a_pend + [busy_b_h0] + busy_b_pend

    sched = ResourceDemandScheduler(event_logger)
    with patch("ray.autoscaler.v2.scheduler.time.monotonic", return_value=100.0):
        rep1 = sched.schedule(
            SchedulingRequest(
                node_type_configs=cfgs,
                current_instances=busy_only,
                resource_requests=[],
                idle_timeout_s=10.0,
                pending_idle_timeout_s=50.0,
                disable_launch_config_check=True,
                replica_view=_synthetic_replica_view(cfgs, busy_only),
            )
        )
    assert rep1.to_terminate == []

    # At t=200.0, a brand-new idle pending replica arrives. It must not inherit
    # stale t=100.0 timestamps from busy_a_pend / busy_b_pend and expire early.
    fresh_rep = _pending_batch(
        "tpu", "fresh", 4, Instance.ALLOCATED, rep="rep-fresh", lid="L-fresh"
    )
    all_insts = busy_only + fresh_rep
    all_view = _synthetic_replica_view(cfgs, all_insts)
    with patch("ray.autoscaler.v2.scheduler.time.monotonic", return_value=200.0):
        rep2 = sched.schedule(
            SchedulingRequest(
                node_type_configs=cfgs,
                current_instances=all_insts,
                resource_requests=[],
                idle_timeout_s=10.0,
                pending_idle_timeout_s=50.0,
                disable_launch_config_check=True,
                replica_view=all_view,
            )
        )
    assert rep2.to_terminate == []

    # After pending_idle_timeout_s elapses from t=200.0, only fresh_rep expires.
    with patch("ray.autoscaler.v2.scheduler.time.monotonic", return_value=260.0):
        rep3 = sched.schedule(
            SchedulingRequest(
                node_type_configs=cfgs,
                current_instances=all_insts,
                resource_requests=[],
                idle_timeout_s=10.0,
                pending_idle_timeout_s=50.0,
                disable_launch_config_check=True,
                replica_view=all_view,
            )
        )
    assert sorted(t.instance_id for t in rep3.to_terminate) == [
        f"fresh-{i}" for i in range(4)
    ]
    assert all(t.cause == TerminationRequest.Cause.IDLE for t in rep3.to_terminate)


def test_multihost_scheduling_request_fails_closed_without_replica_view():
    """Passing multi-worker instances without a `replica_view` must fail closed."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8)
    insts = _slice_hosts("tpu4", "s0", "slice-0", (0, 1, 2, 3), _T8, rep="rep-0")
    with pytest.raises(ValueError, match="replica_view is required"):
        ResourceDemandScheduler(event_logger).schedule(
            SchedulingRequest(
                node_type_configs=cfgs,
                current_instances=insts,
                disable_launch_config_check=True,
                replica_view=None,
            )
        )


def test_ray_stop_requested_strips_missing_head_resources_on_non_head_workers():
    """Non-head `RAY_STOP_REQUESTED` workers must not synthesize `head_resources`
    that were absent on their `ray_node`, avoiding false head collisions and
    inflated cluster head counts."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8, head=_H16)
    head_res = {**_T8, _H16: 1}
    # 1) Mixed provider + non-provider slice: w0 (provider, head) + w1 (non-provider,
    # RAY_STOP_REQUESTED without head) + w2, w3 (provider, ALLOCATED). Without
    # stripping synthetic head resources from w1, can_merge_existing falsely detects a
    # head collision, splits the slice, leaves w0 non-draining, and fails to launch.
    w0 = _run_node("tpu4", "w0", head_res, {_SLICE: "slice-0", _WID: "0"}, rep="prov-0")
    w1 = _run_node("tpu4", "w1", _T8, {_SLICE: "slice-0", _WID: "1"}, rep=None)
    w1.im_instance.status = Instance.RAY_STOP_REQUESTED
    w2_w3 = _pending_batch("tpu4", "a", 2, Instance.ALLOCATED, rep="prov-0")
    _check(
        cfgs,
        [w0, w1] + w2_w3,
        reqs=[_resource_request(_T8)],
        launch={"tpu4": 4},
        term=[],
    )

    # 2) Non-provider slice with 1 running head + 3 non-head RAY_STOP_REQUESTED
    # workers must report only 1.0 head resource, not 4.0.
    non_prov = [_run_node("tpu4", "np0", head_res, {_SLICE: "slice-1", _WID: "0"})]
    for wid in (1, 2, 3):
        worker = _run_node("tpu4", f"np{wid}", _T8, {_SLICE: "slice-1", _WID: str(wid)})
        worker.im_instance.status = Instance.RAY_STOP_REQUESTED
        non_prov.append(worker)
    ctx = _mk_ctx(cfgs, non_prov)
    assert ctx.get_cluster_resources()[_H16] == 1.0


def test_single_host_max_workers_evicts_ray_stop_requested_before_booting():
    """On single-host max_worker_nodes shrink, an already-stopping RAY_STOP_REQUESTED
    node must be evicted ahead of a healthy booting ALLOCATED node regardless of order."""
    cfgs = {"cpu": _replica_node_type("cpu", _C4, max_w=3)}
    stopping = _run_node("cpu", "stop-0", _C4, {})
    stopping.im_instance.status = Instance.RAY_STOP_REQUESTED
    booting = _pending_node("cpu", "alloc-0", Instance.ALLOCATED)
    busy = [_run_node("cpu", f"busy-{i}", _C4, {}, used=_C4) for i in range(2)]
    for ordered in ([stopping, booting] + busy, [booting, stopping] + busy):
        _check(
            cfgs,
            ordered,
            launch={},
            term=["stop-0"],
            cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
        )


def test_degraded_provider_replica_counts_missing_slots_toward_min_workers():
    """A healthy non-leaving degraded provider replica (3/4 hosts) already satisfies
    `min_worker_nodes=4` via its missing slot and must not launch a full extra replica."""
    cfgs = _tpu_nt("tpu4", sz=4, mn=4, mx=8, res=_T8)
    degraded = _slice_hosts("tpu4", "s0", "slice-0", (0, 1, 2), _T8, rep="prov-0")
    _check(cfgs, degraded, launch={}, term=[])


def test_missing_replica_slots_excludes_to_terminate_replica_from_min():
    """When `max_num_nodes` marks incomplete provider replicas `TO_TERMINATE`,
    subsequent `min_worker_nodes` idle accounting excludes their missing slots from
    `missing_for_min` so one healthy replica stays to satisfy `min_worker_nodes=4`."""
    cfgs = _tpu_nt("tpu4", sz=4, mn=4, mx=16, res=_T8)
    healthy, degraded = [], []
    for name in ("h1", "h2"):
        healthy += _slice_hosts(
            "tpu4",
            name,
            f"slice-{name}",
            (0, 1, 2, 3),
            _T8,
            idle=60_000,
            rep=f"prov-{name}",
        )
    for name in ("d1", "d2"):
        degraded += _slice_hosts(
            "tpu4", name, f"slice-{name}", (0, 1), _T8, idle=60_000, rep=f"prov-{name}"
        )
    rep = _sched(cfgs, healthy + degraded, max_nodes=8, idle_s=10.0)
    idle_ids = sorted(
        t.instance_id
        for t in rep.to_terminate
        if t.cause == TerminationRequest.Cause.IDLE
    )
    cap_ids = sorted(
        t.instance_id
        for t in rep.to_terminate
        if t.cause == TerminationRequest.Cause.MAX_NUM_NODES
    )
    assert cap_ids == ["d1-0", "d1-1", "d2-0", "d2-1"]
    assert idle_ids == ["h1-0", "h1-1", "h1-2", "h1-3"]


def test_non_provider_slice_draining_domain_triggers_replacement_launch():
    """A non-provider multi-host slice with an omitted `RAY_STOPPING` sibling is
    marked draining via `draining_domains`, so new demand launches a fresh slice."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8)
    live_siblings = _slice_hosts("tpu4", "s0", "slice-dying", (0, 1, 2), _T8, rep=None)
    stopping = _run_node(
        "tpu4", "s0-3", _T8, {_SLICE: "slice-dying", _WID: "3"}, rep=None
    )
    stopping.im_instance.status = Instance.RAY_STOPPING
    _check(
        cfgs,
        live_siblings + [stopping],
        reqs=[_resource_request(_T8)],
        launch={"tpu4": 4},
        term=[],
        inf_r=0,
    )


def test_doomed_requested_batch_frees_capacity_for_same_tick_replacement():
    """At `max_worker_nodes=8`, in-flight `REQUESTED` rows whose launch batch already
    has a torn-down sibling are excluded from capacity so a replacement slice launches
    in the same tick instead of failing as infeasible."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8)
    healthy = _slice_hosts(
        "tpu4", "h", "slice-h", (0, 1, 2, 3), _T8, used=_T8, rep="prov-h"
    )
    torn_down = _td_row("tpu4", "dead-0", lid="lid-doomed")
    doomed_req = _pending_batch("tpu4", "req", 3, Instance.REQUESTED, lid="lid-doomed")
    _check(
        cfgs,
        healthy + [torn_down] + doomed_req,
        reqs=[_resource_request(_T8)],
        launch={"tpu4": 4},
        term=[],
        inf_r=0,
    )


@pytest.mark.parametrize("dom_key", [None, _SLICE])
def test_unlabeled_multi_replica_head_floor_prevents_synthetic_third_head(dom_key):
    """When two unlabeled running heads share an `allow_multi_replica` bucket with
    pending siblings from the same launch batch, open slots reserve full sibling space
    for both heads instead of synthesizing a third head resource."""
    head_res = {**_T8, _H16: 1}
    cfgs = {
        "tpu_u": _replica_node_type(
            "tpu_u", head_res, size=4, max_w=12, dom=dom_key, wid=_WID, heads=(_H16,)
        )
    }
    heads = [
        _run_node("tpu_u", f"h-{i}", head_res, {}, lid="L-shared") for i in range(2)
    ]
    pending = _pending_batch("tpu_u", "p", 6, Instance.ALLOCATED, lid="L-shared")
    ctx = _mk_ctx(cfgs, heads + pending, max_num_nodes=12)
    assert ctx.get_cluster_resources()[_H16] == 2.0
    _check(
        cfgs,
        heads + pending,
        reqs=[_resource_request({_H16: 1}, count=3)],
        max_nodes=12,
        launch={"tpu_u": 4},
        term=[],
        inf_r=0,
    )


def test_distinct_provider_replicas_sharing_recycled_slice_stay_separate():
    """Two distinct provider replicas with sub-replica pod counts sharing a recycled
    slice label must stay separate replicas."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8)
    p_a = _run_node("tpu4", "pa-0", _T8, {_SLICE: "shared", _WID: "0"}, rep="prov-a")
    p_b = _run_node("tpu4", "pb-1", _T8, {_SLICE: "shared", _WID: "1"}, rep="prov-b")
    ctx = _mk_ctx(cfgs, [p_a, p_b])
    by_id = {n.im_instance_id: n.replica_id for n in ctx.peek_nodes()}
    assert by_id["pa-0"] != by_id["pb-1"]


def test_non_provider_and_provider_worker_index_collision_prevents_merge():
    """A non-provider worker-0 and provider worker-0 sharing a slice label must not merge."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8)
    np_0 = _run_node("tpu4", "np-0", _T8, {_SLICE: "shared", _WID: "0"}, rep=None)
    p_0 = _run_node("tpu4", "p-0", _T8, {_SLICE: "shared", _WID: "0"}, rep="prov-0")
    ctx = _mk_ctx(cfgs, [np_0, p_0])
    by_id = {n.im_instance_id: n.replica_id for n in ctx.peek_nodes()}
    assert by_id["np-0"] != by_id["p-0"]


def test_non_provider_and_provider_head_collision_prevents_merge():
    """A non-provider head and provider head sharing a slice label without worker-index
    labels must stay separate replicas."""
    head_res = {**_T8, _H16: 1}
    cfgs = {
        "tpu4": _replica_node_type(
            "tpu4", head_res, size=4, max_w=8, dom=_SLICE, heads=(_H16,)
        )
    }
    np_head = _run_node("tpu4", "np-h", head_res, {_SLICE: "shared"}, rep=None)
    p_head = _run_node("tpu4", "p-h", head_res, {_SLICE: "shared"}, rep="prov-0")
    ctx = _mk_ctx(cfgs, [np_head, p_head])
    by_id = {n.im_instance_id: n.replica_id for n in ctx.peek_nodes()}
    assert by_id["np-h"] != by_id["p-h"]


def test_provider_replica_transient_overflow_assigns_all_replica_ids():
    """Transient provider pod overflow (> workers_per_replica) assigns a replica ID
    to every pod without dropping overflow pods."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8)
    overflow = _pending_batch("tpu4", "ov", 5, Instance.ALLOCATED, rep="prov-ov")
    ctx = _mk_ctx(cfgs, overflow)
    assert all(n.replica_id is not None for n in ctx.peek_nodes())


def test_all_stopping_provider_replica_occupies_full_size_against_max():
    """An all-stopping provider replica still occupies its full replica size against
    `max_worker_nodes`."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=4, res=_T8)
    all_stop = _slice_hosts("tpu4", "st", "slice-st", (0, 1, 2, 3), _T8, rep="prov-st")
    for inst in all_stop:
        inst.im_instance.status = Instance.RAY_STOPPING
    _check(cfgs, all_stop, reqs=[_resource_request(_T8)], launch={}, term=[], inf_r=1)


def test_single_host_leaving_node_excluded_from_non_queued_min_guard():
    """A single-host `RAY_STOP_REQUESTED` worker does not count toward non-queued
    `min_worker_nodes`, protecting an idle running worker when only a queued one remains."""
    cpu_cfg = {"cpu": _replica_node_type("cpu", _C4, min_w=1, max_w=4)}
    leaving = _run_node("cpu", "sr-0", _C4, {}, idle_ms=0)
    leaving.im_instance.status = Instance.RAY_STOP_REQUESTED
    idle_run = _run_node("cpu", "run-0", _C4, {}, idle_ms=60_000)
    queued = _pending_node("cpu", "q-0", Instance.QUEUED)
    _check(
        cpu_cfg, [leaving, idle_run, queued], idle_s=10.0, pending_idle_s=100.0, term=[]
    )


def test_cap_shrink_unlabeled_multi_replica_evicts_only_excess_idle_chunk():
    """Lowering `max_worker_nodes` on an unlabeled multi-replica group evicts only the
    excess idle replica chunk instead of every worker in the shared bucket."""
    cfgs = {"lws": _replica_node_type("lws", _G4R, size=2, max_w=6)}
    busy = [_run_node("lws", f"busy-{i}", _G4R, {}, used={"GPU": 4}) for i in range(4)]
    idle = [_run_node("lws", f"idle-{i}", _G4R, {}, idle_ms=60_000) for i in range(4)]
    _check(
        cfgs,
        busy + idle,
        launch={},
        term=["idle-0", "idle-1"],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
    )
    # Odd unlabeled bucket (5 workers, cap=4): evicts only the 1 most-idle worker.
    odd_cfgs = {"lws": _replica_node_type("lws", _G4R, size=2, max_w=4)}
    odd_busy = [_run_node("lws", f"b-{i}", _G4R, {}, used={"GPU": 4}) for i in range(2)]
    odd_idle = [
        _run_node("lws", f"i-{i}", _G4R, {}, idle_ms=10_000 * (i + 1)) for i in range(3)
    ]
    _check(
        odd_cfgs,
        odd_busy + odd_idle,
        launch={},
        term=["i-2"],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
    )


def test_cap_shrink_shared_domain_label_evicts_only_excess_idle_chunk():
    """Lowering `max_worker_nodes` when multiple replicas share one non-unique domain
    label evicts only one idle replica chunk and keeps busy replicas intact."""
    dom = "topology.kubernetes.io/zone"
    cfgs = {
        "lws": _replica_node_type(
            "lws", _G4R, size=2, max_w=6, dom=dom, labels={dom: "zone-a"}
        )
    }
    busy = [
        _run_node(
            "lws", f"busy-{i}", _G4R, {dom: "zone-a"}, used={"GPU": 4}, lid=f"L{i // 2}"
        )
        for i in range(4)
    ]
    idle = [
        _run_node(
            "lws",
            f"idle-{i}",
            _G4R,
            {dom: "zone-a"},
            idle_ms=60_000,
            lid=f"L{2 + i // 2}",
        )
        for i in range(4)
    ]
    _check(
        cfgs,
        busy + idle,
        launch={},
        term=["idle-0", "idle-1"],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
    )


def test_running_node_preferred_over_pending_sibling_of_committed_replica():
    """When a healthy running node of the same type can take new demand, scheduling
    prefers it over pending siblings of another committed replica."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8)
    s2_idle = _slice_hosts(
        "tpu4", "s2", "slice-2", (0, 1, 2, 3), _T8, idle=60_000, rep="prov-2"
    )
    s1_busy = _slice_hosts("tpu4", "s1", "slice-1", (0, 1), _T8, used=_T8, rep="prov-1")
    s1_pend = _pending_batch("tpu4", "s1p", 2, Instance.ALLOCATED, rep="prov-1")
    # Demand lands on running s2 (protecting s2 from idle termination) rather than
    # s1's pending ALLOCATED siblings because tpu4 has running candidates.
    _check(
        cfgs,
        s2_idle + s1_busy + s1_pend,
        reqs=[_resource_request(_T8)],
        idle_s=10.0,
        launch={},
        term=[],
    )


def test_torn_down_batch_splits_doomed_requested_from_cloud_backed_siblings():
    """When a launch batch is torn down, remaining `REQUESTED` rows are split off as
    draining instead of attaching to a live replica alongside cloud-backed siblings."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8)
    running = _slice_hosts("tpu4", "s0", "slice-0", (0,), _T8, rep=None, lid="L-td")
    dead = _td_row("tpu4", "dead-0", lid="L-td")
    alloc = _pending_node("tpu4", "alloc-1", Instance.ALLOCATED, lid="L-td")
    doomed = _pending_batch("tpu4", "req", 2, Instance.REQUESTED, lid="L-td")
    # Only 2 non-doomed hosts remain (s0-0 + alloc-1), so a 4-host STRICT_SPREAD gang
    # cannot pack onto the 2 doomed REQUESTED rows and launches a fresh slice.
    gang = GangResourceRequest(requests=_spread_reqs(_T8, 4, "pg-td"))
    _check(
        cfgs,
        running + [dead, alloc] + doomed,
        gangs=[gang],
        launch={"tpu4": 4},
        term=[],
        inf_g=0,
    )


def test_booting_sibling_prefers_healthy_replica_over_draining_replica_sharing_lid():
    """When two replicas share a `launch_request_id`, a booting sibling attaches to
    the healthy open replica rather than a lexicographically earlier draining replica."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=12, res=_T8)
    # slice-a is lexicographically first but draining (has a RAY_STOP_REQUESTED host).
    draining = _slice_hosts("tpu4", "a", "slice-a", (0, 1), _T8, rep=None, lid="L-m")
    stop_a = _run_node(
        "tpu4", "a-2", _T8, {_SLICE: "slice-a", _WID: "2"}, rep=None, lid="L-m"
    )
    stop_a.im_instance.status = Instance.RAY_STOP_REQUESTED
    # slice-b is healthy with 3 busy hosts and 1 open slot.
    healthy = _slice_hosts(
        "tpu4", "b", "slice-b", (0, 1, 2), _T8, used=_T8, rep=None, lid="L-m"
    )
    booting = _pending_node("tpu4", "p-0", Instance.ALLOCATED, lid="L-m")
    # Attaching booting to healthy slice-b lets it absorb 1 TPU request without launch.
    _check(
        cfgs,
        draining + [stop_a] + healthy + [booting],
        reqs=[_resource_request(_T8)],
        launch={},
        term=[],
        inf_r=0,
    )


def test_non_fillable_provider_replica_lid_marks_remaining_requested_doomed():
    """If a provider replica is non-fillable (`RAY_STOP_REQUESTED`), remaining
    unattached `REQUESTED` rows from the same launch batch are marked draining."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=12, res=_T8)
    # Full provider replica prov-0 has 1 RAY_STOP_REQUESTED pod (non-fillable, not in
    # view.torn_down_lids) and shares lid="L-nf" with 4 unattached REQUESTED rows.
    prov_live = _slice_hosts(
        "tpu4", "p0", "slice-0", (0, 1, 2), _T8, rep="prov-0", lid="L-nf"
    )
    prov_stop = _run_node(
        "tpu4", "p0-3", _T8, {_SLICE: "slice-0", _WID: "3"}, rep="prov-0", lid="L-nf"
    )
    prov_stop.im_instance.status = Instance.RAY_STOP_REQUESTED
    rem_req = _pending_batch("tpu4", "req", 4, Instance.REQUESTED, lid="L-nf")
    # Remaining REQUESTED rows must be marked draining via non_fillable_reps rep_lids,
    # so demand launches a fresh slice instead of scheduling onto them.
    _check(
        cfgs,
        prov_live + [prov_stop] + rem_req,
        reqs=[_resource_request(_T8)],
        launch={"tpu4": 4},
        term=[],
        inf_r=0,
    )


def test_static_domain_label_in_node_config_not_overwritten_on_pending_nodes():
    """A static `domain_label_key` value declared in `cfg.labels` must be preserved
    on pending nodes instead of overwritten with synthetic replica IDs."""
    dom = "topology.kubernetes.io/zone"
    cfgs = {
        "lws": _replica_node_type(
            "lws", _G4R, size=2, max_w=4, dom=dom, labels={dom: "zone-a"}
        )
    }
    pending = _pending_batch("lws", "p", 2, Instance.ALLOCATED)
    req = _resource_request(_G4R, sel=[[(dom, _IN, ["zone-a"])]])
    _check(cfgs, pending, reqs=[req], launch={}, term=[], inf_r=0)


def test_doomed_requested_excluded_from_cluster_shape_triggers_min_worker_launch():
    """Doomed `REQUESTED` rows from a torn-down batch are excluded from cluster shape
    so `min_worker_nodes` launches a replacement slice in the same tick."""
    cfgs = _tpu_nt("tpu4", sz=4, mn=4, mx=8, res=_T8)
    dead = _td_row("tpu4", "dead-0", lid="L-min-td")
    doomed = _pending_batch("tpu4", "req", 4, Instance.REQUESTED, lid="L-min-td")
    _check(cfgs, [dead] + doomed, launch={"tpu4": 4}, term=[])


def test_size_one_replica_suppresses_absent_runtime_labels_on_pending_nodes():
    """For `workers_per_replica == 1` configs whose live running workers omit a runtime
    replica label, pending and `TO_LAUNCH` nodes suppress that label instead of
    advertising a phantom match."""
    cfgs = {"t1": _replica_node_type("t1", _T8, size=1, max_w=2, dom=_SLICE, wid=_WID)}
    running_no_lbl = _run_node("t1", "r-0", _T8, {}, used=_T8)
    pending = _pending_node("t1", "p-0", Instance.ALLOCATED)
    req = _resource_request(_T8, sel=[[(_WID, _IN, ["0"])]])
    _check(cfgs, [running_no_lbl, pending], reqs=[req], launch={}, term=[], inf_r=1)


def test_ippr_skips_to_terminate_and_draining_replica_nodes():
    """IPPR must not resize up a draining multi-host replica or a `TO_TERMINATE` node."""
    spec = _ippr_spec(min_cpu=4, max_cpu=8, min_mem=0, max_mem=0)
    specs = IPPRSpecs(groups={"tpu4": spec, "cpu": spec})

    # 1) Draining multi-host slice must not be upsized via IPPR; launch fresh slice.
    tpu_cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T4)
    live = _slice_hosts("tpu4", "s0", "slice-0", (0, 1, 2), _T4, rep="prov-0")
    stop = _run_node("tpu4", "s0-3", _T4, {_SLICE: "slice-0", _WID: "3"}, rep="prov-0")
    stop.im_instance.status = Instance.RAY_STOP_REQUESTED
    tpu_statuses = {
        inst.cloud_instance_id: IPPRStatus(
            cloud_instance_id=inst.cloud_instance_id,
            spec=spec,
            current_cpu=4,
            current_memory=0,
            desired_cpu=4,
            desired_memory=0,
        )
        for inst in live
    }
    rep = _check(
        tpu_cfgs,
        live + [stop],
        reqs=[_resource_request({"CPU": 8})],
        ippr=(specs, tpu_statuses),
        launch={"tpu4": 4},
        term=[],
    )
    assert rep.to_ippr == []

    # 2) Node marked TO_TERMINATE by max_worker_nodes=0 must not be upsized via IPPR.
    cpu_cfgs = {"cpu": _replica_node_type("cpu", _C4, max_w=0)}
    capped = _run_node("cpu", "c-0", _C4, {})
    cpu_status = {
        capped.cloud_instance_id: IPPRStatus(
            cloud_instance_id=capped.cloud_instance_id,
            spec=spec,
            current_cpu=4,
            current_memory=0,
            desired_cpu=4,
            desired_memory=0,
        )
    }
    rep_cpu = _check(
        cpu_cfgs,
        [capped],
        reqs=[_resource_request({"CPU": 8})],
        ippr=(specs, cpu_status),
        launch={},
        term=["c-0"],
        inf_r=1,
    )
    assert rep_cpu.to_ippr == []


def _pending_idle_two_ticks(cfgs, insts, *, term, cause=None, **kw):
    sched = ResourceDemandScheduler(event_logger)
    with patch("time.monotonic", return_value=100.0):
        _check(cfgs, insts, sched=sched, pending_idle_s=10.0, launch={}, term=[], **kw)
    with patch("time.monotonic", return_value=120.0):
        _check(
            cfgs,
            insts,
            sched=sched,
            pending_idle_s=10.0,
            launch={},
            term=term,
            cause=cause,
            **kw,
        )


def test_idle_unit_sort_terminates_less_progressed_pending_replica_first():
    """At equal pending-idle duration and `min_worker_nodes=4`, the `ALLOCATED` replica
    is evicted before the more-progressed `RAY_INSTALLING` replica."""
    cfgs = _tpu_nt("tpu4", sz=4, mn=4, mx=8, res=_T8)
    installing = _pending_batch("tpu4", "a", 4, Instance.RAY_INSTALLING, rep="prov-a")
    allocated = _pending_batch("tpu4", "b", 4, Instance.ALLOCATED, rep="prov-b")
    _pending_idle_two_ticks(
        cfgs,
        installing + allocated,
        term=["b-0", "b-1", "b-2", "b-3"],
        cause=TerminationRequest.Cause.IDLE,
    )


def test_unlabeled_idle_bucket_sorts_by_idle_duration_and_protects_used_resources():
    """An all-idle unlabeled bucket listed in interleaved order still terminates the
    oldest-idle replica chunk first, and never splits when any member holds used resources."""
    cfgs = {"lws": _replica_node_type("lws", _G4R, size=2, min_w=2, max_w=4)}
    newer = [_run_node("lws", f"new-{i}", _G4R, {}, idle_ms=30_000) for i in range(2)]
    older = [_run_node("lws", f"old-{i}", _G4R, {}, idle_ms=90_000) for i in range(2)]
    _check(
        cfgs,
        [newer[0], older[0], newer[1], older[1]],
        idle_s=10.0,
        launch={},
        term=["old-0", "old-1"],
        cause=TerminationRequest.Cause.IDLE,
    )
    # Stale idle_duration_ms with non-zero used resources blocks splitting on entry so
    # scheduling 1 request onto any member protects the entire unlabeled bucket.
    no_min = {"lws": _replica_node_type("lws", _G4R, size=2, min_w=0, max_w=4)}
    stale_busy = [
        _run_node("lws", "busy-0", _G4R, {}, used={"GPU": 4}, idle_ms=90_000),
        _run_node("lws", "idle-1", _G4R, {}, idle_ms=90_000),
    ]
    _check(
        no_min,
        stale_busy + older,
        reqs=[_resource_request({"GPU": 4})],
        idle_s=10.0,
        launch={},
        term=[],
    )


def test_provider_replica_inherits_launch_ids_from_replica_view():
    """When a provider replica's live running hosts have no `launch_request_id` but
    an omitted sibling recorded `lid` in `replica_view.rep_lids`, remaining `REQUESTED`
    siblings attach to that provider replica."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8)
    live = _slice_hosts("tpu4", "p0", "slice-0", (0, 1), _T8, rep="prov-0", lid="")
    # Omitted RAY_STOPPED row on the same provider replica carries lid="L-view"
    # shadowed by active p0-0 so prov-0 stays healthy while rep_lids records "L-view".
    shadowed = _status_row(
        "tpu4",
        "old-0",
        Instance.RAY_STOPPED,
        rep="prov-0",
        lid="L-view",
        cid=live[0].cloud_instance_id,
    )
    req_rows = _pending_batch("tpu4", "r", 2, Instance.REQUESTED, lid="L-view")
    ctx = _mk_ctx(cfgs, live + [shadowed] + req_rows)
    by_id = {n.im_instance_id: n.replica_id for n in ctx.peek_nodes()}
    assert by_id["r-0"] == by_id["p0-0"]
    assert by_id["r-1"] == by_id["p0-0"]


def _unattributed_workers(
    shared_domain, prefix, n, status=Instance.RAY_RUNNING, used=None, idle=0
):
    zone = "topology.kubernetes.io/zone"
    lbl = {zone: "zone-a"} if shared_domain else {}
    out = [
        _run_node("lws", f"{prefix}-{i}", _G4R, dict(lbl), used=used, idle_ms=idle)
        for i in range(n)
    ]
    for inst in out:
        inst.im_instance.status = status
    return out


def _unattributed_bucket(shared_domain, status):
    """4 busy and 2 idle healthy workers, plus one replica-size chunk in `status`."""
    busy = _unattributed_workers(shared_domain, "busy", 4, used={"GPU": 4})
    idle = _unattributed_workers(shared_domain, "idle", 2, idle=5_000)
    leaving = _unattributed_workers(shared_domain, "stop", 2, status, idle=60_000)
    return busy, idle, leaving


def _unattributed_cfgs(shared_domain, max_w=16):
    zone = "topology.kubernetes.io/zone"
    kw = {"dom": zone, "labels": {zone: "zone-a"}} if shared_domain else {}
    return {"lws": _replica_node_type("lws", _G4R, size=2, max_w=max_w, **kw)}


@pytest.mark.parametrize(
    "shared_domain,status",
    [
        (False, Instance.RAY_STOP_REQUESTED),
        (True, Instance.RAY_STOP_REQUESTED),
        (True, Instance.RAY_STOPPING),
        (True, Instance.TERMINATING),
    ],
)
def test_stopping_chunk_does_not_drain_rest_of_unattributed_bucket(
    shared_domain, status
):
    """While one replica-size chunk of an unlabeled or shared-domain bucket leaves,
    the remaining idle workers of that bucket still take new demand."""
    busy, idle, leaving = _unattributed_bucket(shared_domain, status)
    _check(
        _unattributed_cfgs(shared_domain, 16),
        busy + idle + leaving,
        reqs=[_resource_request({"GPU": 4})],
        launch={},
        term=[],
        inf_r=0,
    )


@pytest.mark.parametrize("shared_domain", [False, True])
def test_cap_shrink_while_chunk_stops_keeps_busy_workers(shared_domain):
    """A `max_worker_nodes` shrink that arrives while one chunk is stopping evicts the
    booting replica before any busy worker of the same bucket."""
    busy, _, leaving = _unattributed_bucket(shared_domain, Instance.RAY_STOP_REQUESTED)
    booting = _pending_batch("lws", "boot", 2, Instance.ALLOCATED)
    _check(
        _unattributed_cfgs(shared_domain, 4),
        busy + leaving + booting,
        launch={},
        term=["boot-0", "boot-1", "stop-0", "stop-1"],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
    )


def test_cap_shrink_keeps_overflowing_provider_replica_whole():
    """A provider replica reporting more pods than `workers_per_replica` is never
    split by a `max_worker_nodes` shrink: the idle provider replica leaves whole."""
    cfgs = _tpu_nt("tpu4", sz=4, mx=8, res=_T8)
    busy = [
        _run_node(
            "tpu4",
            f"a-{w}",
            _T8,
            {_SLICE: "slice-a", _WID: str(w % 4)},
            used={"TPU": 4},
            rep="prov-a",
        )
        for w in range(5)
    ]
    idle = _slice_hosts(
        "tpu4", "b", "slice-b", (0, 1, 2, 3), _T8, idle=60_000, rep="prov-b"
    )
    _check(
        cfgs,
        busy + idle,
        launch={},
        term=["b-0", "b-1", "b-2", "b-3"],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
    )


def test_pending_idle_holds_allocated_worker_while_a_launch_is_in_flight():
    """An unattached `ALLOCATED` worker is not pending-idle terminated while another
    launch of the same type is still `REQUESTED`."""
    cfgs = {"lws": _replica_node_type("lws", _G4R, size=2, max_w=4)}
    insts = [
        _pending_node("lws", "a-0", Instance.ALLOCATED, lid="L0"),
        _pending_node("lws", "r-0", Instance.REQUESTED, lid="L1"),
    ]
    _pending_idle_two_ticks(cfgs, insts, term=[])


def test_idle_holds_running_worker_while_launch_sibling_is_queued_for_retry():
    """A running idle worker is kept while the sibling of its launch is `QUEUED`
    again for a retry and still carries the shared `launch_request_id`."""
    cfgs = {"lws": _replica_node_type("lws", _G4R, size=2, max_w=4)}
    running = _run_node("lws", "run-0", _G4R, {}, idle_ms=61_000, lid="L0")
    retried = _pending_node("lws", "q-0", Instance.QUEUED, lid="L0")
    _check(
        cfgs, [running, retried], idle_s=10.0, pending_idle_s=10.0, launch={}, term=[]
    )


def test_pending_idle_keeps_ragged_unattributed_pool_when_domain_key_is_set():
    """With a domain label key, three unattributed `ALLOCATED` workers of a size-2 type
    stay one unit, so `min_worker_nodes=2` keeps all of them."""
    cfgs = {
        "lws": _replica_node_type("lws", _G4R, size=2, min_w=2, max_w=4, dom=_SLICE)
    }
    _pending_idle_two_ticks(
        cfgs, _pending_batch("lws", "a", 3, Instance.ALLOCATED), term=[]
    )


def test_idle_keeps_unlabeled_running_orphan_with_booting_pair_when_domain_key_is_set():
    """With a domain label key, an unlabeled running worker and an unattached booting
    pair stay one unit, so `min_worker_nodes=2` keeps all three."""
    cfgs = {
        "lws": _replica_node_type("lws", _G4R, size=2, min_w=2, max_w=8, dom=_SLICE)
    }
    insts = [
        _run_node("lws", "run-0", _G4R, {}, idle_ms=61_000, lid="L2"),
        _pending_node("lws", "b-0", Instance.RAY_INSTALLING, lid="L1"),
        _pending_node("lws", "b-1", Instance.ALLOCATED, lid="L1"),
    ]
    _pending_idle_two_ticks(cfgs, insts, term=[], idle_s=10.0)


def test_pending_idle_terminates_launch_paired_booting_replica_whole():
    """Two booting replicas paired by `launch_request_id`, each with one
    `RAY_INSTALLING` and one `ALLOCATED` worker: `min_worker_nodes=2` keeps one launch
    pair whole and terminates the other whole."""
    cfgs = {"lws": _replica_node_type("lws", _G4R, size=2, min_w=2, max_w=4)}
    insts = [
        _pending_node("lws", "a-0", Instance.RAY_INSTALLING, lid="L0"),
        _pending_node("lws", "a-1", Instance.ALLOCATED, lid="L0"),
        _pending_node("lws", "b-0", Instance.RAY_INSTALLING, lid="L1"),
        _pending_node("lws", "b-1", Instance.ALLOCATED, lid="L1"),
    ]
    _pending_idle_two_ticks(
        cfgs, insts, term=["a-0", "a-1"], cause=TerminationRequest.Cause.IDLE
    )


def test_pending_idle_keeps_whole_launch_pair_over_leftover_worker():
    """A leftover `ALLOCATED` worker of one launch and a whole `ALLOCATED` pair of
    another: `min_worker_nodes=2` keeps the whole pair and terminates the leftover."""
    cfgs = {"lws": _replica_node_type("lws", _G4R, size=2, min_w=2, max_w=4)}
    insts = [
        _pending_node("lws", "a-0", Instance.ALLOCATED, lid="L0"),
        _pending_node("lws", "b-0", Instance.ALLOCATED, lid="L1"),
        _pending_node("lws", "b-1", Instance.ALLOCATED, lid="L1"),
    ]
    _pending_idle_two_ticks(
        cfgs, insts, term=["a-0"], cause=TerminationRequest.Cause.IDLE
    )


@pytest.mark.parametrize("shared_domain", [False, True])
def test_unevenly_draining_chunk_does_not_drain_rest_of_bucket(shared_domain):
    """One worker of a stopped chunk is still `RAY_STOP_REQUESTED` while its sibling
    is already `RAY_STOPPING`: the idle workers of the bucket still take new demand."""
    busy = _unattributed_workers(shared_domain, "busy", 4, used={"GPU": 4})
    idle = _unattributed_workers(shared_domain, "idle", 2, idle=5_000)
    stop_requested = _unattributed_workers(
        shared_domain, "sr", 1, Instance.RAY_STOP_REQUESTED
    )
    stopping = _unattributed_workers(shared_domain, "st", 1, Instance.RAY_STOPPING)
    _check(
        _unattributed_cfgs(shared_domain),
        busy + idle + stop_requested + stopping,
        reqs=[_resource_request({"GPU": 4})],
        launch={},
        term=[],
        inf_r=0,
    )


@pytest.mark.parametrize(
    "shared_domain,status",
    [
        (False, Instance.RAY_STOP_REQUESTED),
        (True, Instance.RAY_STOP_REQUESTED),
        (True, Instance.RAY_STOPPING),
        (True, Instance.TERMINATING),
    ],
)
def test_survivors_of_one_replica_size_still_take_demand(shared_domain, status):
    """A bucket reduced to exactly one replica's worth of healthy workers still takes
    new demand while the stopped chunk leaves."""
    idle = _unattributed_workers(shared_domain, "idle", 2, idle=5_000)
    leaving = _unattributed_workers(shared_domain, "gone", 2, status)
    _check(
        _unattributed_cfgs(shared_domain),
        idle + leaving,
        reqs=[_resource_request({"GPU": 4})],
        launch={},
        term=[],
        inf_r=0,
    )


@pytest.mark.parametrize("shared_domain", [False, True])
def test_stop_requested_workers_are_not_capacity_for_new_demand(shared_domain):
    """Workers being stopped do not absorb a new request: with every healthy worker
    busy, the request launches a replica."""
    busy = _unattributed_workers(shared_domain, "busy", 4, used={"GPU": 4})
    stop_requested = _unattributed_workers(
        shared_domain, "sr", 2, Instance.RAY_STOP_REQUESTED
    )
    _check(
        _unattributed_cfgs(shared_domain),
        busy + stop_requested,
        reqs=[_resource_request({"GPU": 4})],
        launch={"lws": 2},
        term=[],
        inf_r=0,
    )


def test_cap_shrink_keeps_busy_leftover_worker_while_chunk_stops():
    """One busy worker is left of its replica while a whole chunk of the same
    unlabeled bucket is stopping: a `max_worker_nodes` shrink evicts the booting
    pair, not the busy worker."""
    busy = _unattributed_workers(False, "busy", 1, used={"GPU": 4})
    stop_requested = _unattributed_workers(False, "sr", 2, Instance.RAY_STOP_REQUESTED)
    booting = _pending_batch("lws", "boot", 2, Instance.ALLOCATED)
    _check(
        _unattributed_cfgs(False, max_w=2),
        busy + stop_requested + booting,
        launch={},
        term=["boot-0", "boot-1", "sr-0", "sr-1"],
        cause=TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE,
    )


# --- STRICT_PACK locality gang scheduling and KubeRay labelRefs tests ---


def _strict_pack_gang(
    label_name, reqs, *, loc_constraints=None, strategy=PlacementStrategy.STRICT_PACK
):
    cs = [
        LabelSelectorConstraint(label_key=k, operator=op, label_values=vs)
        for k, op, vs in (loc_constraints or [])
    ]
    lc = LocalityConstraint(label_name=label_name, placement_strategy=strategy)
    loc = LocalityRequirement(
        locality_constraint=lc, label_selector=LabelSelector(label_constraints=cs)
    )
    bs = BundleSelector(resource_requests=reqs, locality_requirement=loc)
    return GangResourceRequest(requests=reqs, bundle_selectors=[bs])


def _locality_gang(reqs, label=_SLICE, pinned=None, not_in=None):
    cs = ([(label, _IN, [pinned])] if pinned is not None else []) + (
        [(label, _NOT_IN, not_in)] if not_in else []
    )
    return _strict_pack_gang(label, reqs, loc_constraints=cs)


def _sp(label, res, n, pg="_pg", pin=None):
    cs = [(label, _IN, [pin])] if pin is not None else None
    return _strict_pack_gang(label, _spread_reqs(res, n, pg), loc_constraints=cs)


def _tpu_sel(w: int):
    return [(_TOPO, _IN, ["4x4"]), (_ACC, _IN, ["TPU-V6E"]), (_WID, _IN, [str(w)])]


def _make_locality_gang_request(bundles, bl, locality_label, pinned_domain=None):
    per_b = bl if isinstance(bl, list) else [bl] * len(bundles)
    reqs = [
        _mk_req(
            b, label_selectors=[[(k, _IN, [v]) for k, v in l.items()]] if l else None
        )
        for b, l in zip(bundles, per_b)
    ]
    return _locality_gang(reqs, locality_label, pinned=pinned_domain)


def _ippr_st(
    cid,
    spec,
    cur_cpu=4,
    cur_mem=0,
    des_cpu=None,
    des_mem=None,
    *,
    raylet_id="",
    inprog=False,
    failed=False,
):
    kw: Dict[str, Any] = dict(
        cloud_instance_id=cid,
        spec=spec,
        current_cpu=cur_cpu,
        current_memory=cur_mem,
        desired_cpu=cur_cpu if des_cpu is None else des_cpu,
        desired_memory=cur_mem if des_mem is None else des_mem,
    )
    if raylet_id:
        kw["raylet_id"] = raylet_id
    if inprog:
        kw.update(resizing_at=100.0, k8s_resize_status="inprogress")
    if failed:
        kw.update(last_failed_at=100.0, last_failed_reason="infeasible")
    return IPPRStatus(**kw)


def _inf(cfgs, insts=None, n=1, **kw):
    return _check(cfgs, insts, inf_g=n, **kw)


def _sched_vals(nodes, attr):
    return [
        getattr(n, attr)
        for n in nodes
        if n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    ]


def _two_tick(
    cfgs, i1, i2=None, *, t1=100.0, t2=220.0, idle_s=10.0, pending_idle_s=10.0, **kw
):
    sched, now_t = ResourceDemandScheduler(), [t1]
    kw.update(idle_s=idle_s, pending_idle_s=pending_idle_s, sched=sched)
    with patch(
        "ray.autoscaler.v2.scheduler.time.monotonic", side_effect=lambda: now_t[0]
    ):
        r1 = _sched(cfgs, i1, **kw)
        now_t[0] = t2
        r2 = _sched(cfgs, i1 if i2 is None else i2, **kw)
    return r1, r2, sched


def _k8s_pod(name: str, kind: str, nt: str, replica_name: Optional[str] = None):
    from ray.autoscaler._private.kuberay.node_provider import (
        KUBERAY_LABEL_KEY_KIND,
        KUBERAY_LABEL_KEY_TYPE,
    )
    from ray.autoscaler.v2.instance_manager.cloud_providers.kuberay.cloud_provider import (
        KUBERAY_LABEL_KEY_REPLICA_NAME,
    )

    lbl = {KUBERAY_LABEL_KEY_KIND: kind, KUBERAY_LABEL_KEY_TYPE: nt}
    if replica_name is not None:
        lbl[KUBERAY_LABEL_KEY_REPLICA_NAME] = replica_name
    cs = [{"name": "ray-worker", "ready": True, "state": {"running": {}}}]
    return {
        "metadata": {"name": name, "labels": lbl},
        "status": {"phase": "Running", "containerStatuses": cs},
    }


def _in_memory_k8s_client(cr: Dict[str, Any], pods: List[Dict[str, Any]]):
    from ray.autoscaler._private.kuberay.node_provider import IKubernetesHttpApiClient

    class _Client(IKubernetesHttpApiClient):
        def get(self, path: str) -> Dict[str, Any]:
            if "pods" in path:
                return {"metadata": {"resourceVersion": "1"}, "items": list(pods)}
            if "rayclusters" in path:
                return copy.deepcopy(cr)
            raise NotImplementedError(path)

        def patch(self, path: str, patches, content_type="application/json-patch+json"):
            for op in patches:
                p = op["path"].strip("/").split("/")
                if len(p) == 4 and p[1] == "workerGroupSpecs" and p[3] == "replicas":
                    cr["spec"]["workerGroupSpecs"][int(p[2])]["replicas"] = op["value"]
            return copy.deepcopy(cr)

        def delete(self, path: str) -> Dict[str, Any]:
            return {}

    return _Client()


_TPU_V6E4 = _tpu_config(
    "tpu_v6e4", 0, 4, labels={_ACC: "TPU-V6E", _TOPO: "2x2", _POD: "v6e-4"}
)

_TWO_HOST_CFGS = {
    "tpu_4x4": _tpu_config("tpu_4x4", 0, 8, priority=10),
    "tpu_2x4": _tpu_config("tpu_2x4", 0, 4, labels=TPU_SINGLE.labels),
}


def _tpu_gang(
    wids=(0, 1, 2, 3), bundle=None, pod_type="v6e-16", pinned=None, not_in=None
):
    reqs = []
    for w in wids:
        lbl = {
            **({_POD: pod_type} if pod_type else {}),
            **({_WID: str(w)} if w is not None else {}),
        }
        sel = [[(k, _IN, [v]) for k, v in lbl.items()]] if lbl else None
        reqs.append(_mk_req(bundle or {"CPU": 1, "TPU": 4}, label_selectors=sel))
    return _locality_gang(reqs, pinned=pinned, not_in=not_in)


def _booting_slice(idx: int, with_rep: bool = True):
    u, rep = {
        "CPU": 1,
        "object_store_memory": 100,
    }, f"slice-{idx}" if with_rep else None
    sl, kw = f"slice-{idx}", {"object_store_memory": 1000, "rep": rep}
    h0 = _tpu_host(f"s{idx}-0", sl, 0, u, **kw, **{sl: 1})
    return [
        h0,
        _tpu_host(f"s{idx}-1", sl, 1, u, **kw),
        _pending_tpu(f"s{idx}-p2", rep=rep),
        _pending_tpu(f"s{idx}-p3", rep=rep),
    ]


_DEG_B0 = [
    _tpu_host("s0-0", "slice-0", 0, {"TPU": 4}, rep="slice-0"),
    _tpu_host("s0-1", "slice-0", 1, rep="slice-0"),
]

_DEG_B1 = [
    _tpu_host("s1-0", "slice-1", 0, {"TPU": 4}, rep="slice-1"),
    _tpu_host("s1-1", "slice-1", 1, rep="slice-1"),
]

_DEG_B_IDLE = _DEG_B0 + [
    _tpu_host("s1-0", "slice-1", 0, {"CPU": 1}, rep="slice-1"),
    _tpu_host("s1-1", "slice-1", 1, {"CPU": 1}, rep="slice-1"),
    _pending_tpu("p0", rep="slice-1"),
    _pending_tpu("p1", rep="slice-1"),
]

_IDLE_S0 = [_tpu_host(f"s0-{w}", "slice-0", w) for w in range(4)]

_SH0 = _run_node(
    "tpu_single",
    "sh-0",
    {"CPU": 4, "TPU": 8},
    {**TPU_SINGLE.labels, _SLICE: "single-0", _WID: "0"},
)

_V40 = _run_node("tpu_v6e4", "v0", _T4, {**_TPU_V6E4.labels, _SLICE: "v4-0", _WID: "0"})

_PG_CPU = GangResourceRequest(requests=[_mk_req({"CPU": 2}, [(_AFF, "pg", "")])] * 2)

_B0, _B1, _G4 = _booting_slice(0), _booting_slice(1), _tpu_gang()

_S0_B0 = [
    _tpu_host(f"s0-{w}", "slice-0", w, {"TPU": 4} if w == 0 else None) for w in range(4)
]

_S0_1U = [
    _tpu_host(f"s0-{w}", "slice-0", w, {"TPU": 1} if w == 0 else None) for w in range(4)
]

_FRAG2 = [
    _tpu_host(f"s{s}-{w}", f"slice-{s}", w, {"TPU": 4} if w == 0 else None)
    for s in (0, 1)
    for w in range(4)
]

_P0_2 = [_pending_tpu(f"p{w}", rep="slice-0") for w in range(2)]

_PIN2_DEG = (
    _DEG_B0
    + _DEG_B1
    + _P0_2
    + [_pending_tpu(f"p{w}", rep="slice-1") for w in range(2, 4)]
)

_STAG_IDLE = (
    [_tpu_host("s1-0", "slice-1", 0, idle_ms=5000, rep="slice-1")]
    + [
        _tpu_host(f"s2-{w}", "slice-2", w, idle_ms=5000, rep="slice-2")
        for w in range(3)
    ]
    + [_pending_tpu(f"p{w}", rep="slice-1") for w in range(3)]
    + [_pending_tpu("p3", rep="slice-2")]
)

_G_CHIP = _tpu_gang([i // 4 for i in range(16)], {"TPU": 1})

_G_SUB8 = _tpu_gang([i // 2 for i in range(8)], {"TPU": 1})

_G_SUB2 = _tpu_gang([i // 2 for i in range(8)], {"CPU": 2, "TPU": 2})

_G_SH1 = _tpu_gang((None,), {"CPU": 1, "TPU": 8}, "v6e-8")

_G_SHP = _tpu_gang((None,), {"CPU": 1, "TPU": 8}, "v6e-8", "single-0")

_G_V4P = _tpu_gang((None,), _T4, "v6e-4", "v4-0")

_G_24P = [
    _tpu_gang((None,) * 4, {"TPU": 1}, None),
    _tpu_gang((None,) * 3, pod_type=None),
    _tpu_gang((None,) * 2, pod_type=None),
]

_C_MS = {"tpu_4x4": _tpu_config(min_workers=4), "tpu_single": TPU_SINGLE}

_C_TS = {**TPU_CONFIGS, "tpu_single": TPU_SINGLE}

_C_TV = {**TPU_CONFIGS, "tpu_v6e4": _TPU_V6E4}

_G_P0, _G_P23 = _tpu_gang((0,), pinned="slice-0"), _tpu_gang((2, 3), pinned="slice-0")

_G_P23_1 = _tpu_gang((2, 3), pinned="slice-1")

_G_NI0, _G_SH3 = _tpu_gang(not_in=["slice-0"]), _tpu_gang((None,) * 3, pod_type=None)

_G_C1, _G_W0 = _tpu_gang((None,) * 4, {"CPU": 1}, None), _tpu_gang(
    (0,) * 4, {"CPU": 1, "TPU": 1}
)

_D0_P1 = [_tpu_host("s0-0", "slice-0", 0), _pending_tpu("p1")]

_C0_CPU = [_run_node("cpu", "c0", _C8, {})]

_E_MS, _E_24 = {"tpu_4x4": 4, "tpu_single": 1}, {"tpu_2x4": 4, "tpu_4x4": 4}

_TPU_SLICE_CASES = [
    ("scale_zero_1", TPU_CONFIGS, [_G4], None, (TPU_LAUNCH_4, 0)),
    ("scale_zero_2", TPU_CONFIGS, [_G4] * 2, None, ({"tpu_4x4": 8}, 0)),
    ("staggered_1", TPU_CONFIGS, [_G4], _B0, ({}, 0)),
    ("staggered_2g_1s", TPU_CONFIGS, [_G4] * 2, _B0, (TPU_LAUNCH_4, 0)),
    ("staggered_2s", TPU_CONFIGS, [_G4] * 2, _B0 + _B1, ({}, 0)),
    (
        "pinned_extra_pend",
        TPU_CONFIGS,
        [_tpu_gang(pinned="slice-0")],
        _B0 + PENDING_TPU_SLICE[:2],
        ({}, 0),
    ),
    (
        "no_attach_complete",
        TPU_CONFIGS,
        [_G4] * 2,
        _S0_B0 + PENDING_TPU_SLICE,
        (TPU_LAUNCH_4, 0),
    ),
    (
        "per_chip_1_busy",
        TPU_CONFIGS,
        [_G_CHIP] * 2,
        _S0_1U + PENDING_TPU_SLICE,
        (TPU_LAUNCH_4, 0),
    ),
    ("subhost_8b_4w", TPU_CONFIGS, [_G_SUB8], None, (TPU_LAUNCH_4, 0)),
    ("subslice_2h", TPU_CONFIGS, [_tpu_gang((0, 1))], None, (TPU_LAUNCH_4, 0)),
    (
        "complementary_subslices",
        TPU_CONFIGS,
        [_tpu_gang((0, 1)), _tpu_gang((2, 3))],
        None,
        (TPU_LAUNCH_4, 0),
    ),
    ("reuse_min_workers", TPU_MIN_4_CONFIG, [_G4], None, (TPU_LAUNCH_4, 0)),
    ("max_workers_caps", TPU_MAX_4_CONFIG, [_G4] * 2, None, (TPU_LAUNCH_4, 1)),
    (
        "prefer_pending_over_deg_busy",
        TPU_CONFIGS,
        [_G4],
        _DEG_B0 + PENDING_TPU_SLICE,
        ({}, 0),
    ),
    ("prefer_boot_idle_over_deg_busy", TPU_CONFIGS, [_G4], _DEG_B_IDLE, ({}, 0)),
    ("oob_wid", TPU_CONFIGS, [_tpu_gang(range(5)), _G4], None, (TPU_LAUNCH_4, 1)),
    ("dup_wid_infeasible", TPU_CONFIGS, [_tpu_gang((0, 0))], _D0_P1, ({}, 1)),
    ("fragmented_slices", TPU_CONFIGS, [_G4], _FRAG2, (TPU_LAUNCH_4, 0)),
    ("pinned_deg_busy_infeasible", TPU_CONFIGS, [_G_P0], _DEG_B0[:1], ({}, 1)),
    ("pinned_deg_pairs_boot", TPU_CONFIGS, [_G_P23], _DEG_B0 + _P0_2, ({}, 0)),
    ("two_pinned_deg_slices", TPU_CONFIGS, [_G_P23, _G_P23_1], _PIN2_DEG, ({}, 0)),
    (
        "pinned_outranks_unpinned",
        TPU_CONFIGS,
        [_G4, _tpu_gang(pinned="slice-0")],
        _IDLE_S0,
        (TPU_LAUNCH_4, 0),
    ),
    ("min_workers_other_tpu", _C_MS, [_G_SH1], None, (_E_MS, 0)),
    (
        "pinned_other_type_no_regroup",
        _C_TS,
        [_G_SHP, _G4],
        [_SH0, *_DEG_B_IDLE],
        ({}, 0),
    ),
    ("single_host_3b_infeasible", TPU_SINGLE_CONFIG, [_G_SH3], None, ({}, 1)),
    ("no_cpu_for_tpu_slice", _CPU_AND_TPU, [_G_C1], _C0_CPU, (TPU_LAUNCH_4, 0)),
    (
        "slice_outranks_node_pack",
        _CPU_AND_TPU,
        [_PG_CPU, _G4],
        _IDLE_S0,
        ({"cpu": 1}, 0),
    ),
    ("no_leak_across_types", _C_TV, [_G_V4P, _G4], [_V40, *_DEG_B_IDLE], ({}, 0)),
    (
        "no_leak_across_gangs",
        TPU_CONFIGS,
        [_G_SUB2, _G4],
        _DEG_B_IDLE,
        (TPU_LAUNCH_4, 0),
    ),
    ("two_host_vs_four_host_pack", _TWO_HOST_CFGS, _G_24P, None, (_E_24, 0)),
    (
        "subhost_1_per_wid",
        TPU_CONFIGS,
        [_tpu_gang((0, 1, 2, 3), {"CPU": 1, "TPU": 1})],
        _B0,
        ({}, 0),
    ),
    ("subhost_4_on_w0_launches", TPU_CONFIGS, [_G_W0], _B0, (TPU_LAUNCH_4, 0)),
    ("not_in_launches_new", TPU_CONFIGS, [_G_NI0], _IDLE_S0, (TPU_LAUNCH_4, 0)),
    ("not_in_with_pinned", TPU_CONFIGS, [_G_NI0, _G_P23], _B0 + _B1, ({}, 0)),
    ("staggered_2_slices_idle_gt_0", TPU_CONFIGS, [_G4] * 2, _STAG_IDLE, ({}, 0)),
]


@pytest.mark.parametrize(
    "cfgs,gangs,insts,exp",
    [pytest.param(c, g, i, e, id=k) for k, c, g, i, e in _TPU_SLICE_CASES],
)
def test_gang_locality_requirement_tpu_slices(cfgs, gangs, insts, exp):
    """STRICT_PACK on ray.io/tpu-slice-name for multi-host TPU slices."""
    assert _schedule_gangs(cfgs, gangs, insts) == exp


def _gpu_config(name, rack=None, min_w=0, max_w=8, prio=0):
    lbl = {**GPU_LABELS, **({_GDOM: rack} if rack else {})}
    return _replica_node_type(
        name, _G4R, min_w=min_w, max_w=max_w, labels=lbl, prio=prio
    )


def _gpu_gang(n=2, pinned=None):
    return _make_locality_gang_request(
        [{"CPU": 1, "GPU": 4}] * n, GPU_LABELS, _GDOM, pinned
    )


def _gpu_node(nt, iid, rack=None, used=None):
    return _run_node(
        nt, iid, _G4R, {**GPU_LABELS, **({_GDOM: rack} if rack else {})}, used
    )


@pytest.mark.parametrize(
    "case",
    [
        "dyn_and_single_nt",
        "static_mixed_and_shared",
        "hetero_and_ippr",
        "fallback_tiers_and_pin",
    ],
)
def test_gang_locality_requirement_gpu_domains(case):
    """STRICT_PACK on ray.io/gpu-domain with dynamic and static per-rack domains."""
    dyn = {"gb200": _gpu_config("gb200")}
    racks = {"ra": _gpu_config("ra", "rack-a"), "rb": _gpu_config("rb", "rack-b")}
    half_g = _make_locality_gang_request([{"GPU": 2}] * 3, GPU_LABELS, _GDOM)
    if case == "dyn_and_single_nt":
        u0 = [_gpu_node("gb200", "u0")]
        assert _schedule_gangs(dyn, [_gpu_gang(), _gpu_gang(1)], u0) == (
            {"gb200": 3},
            0,
        )
        frag = [
            _gpu_node("gb200", f"r{r}-{n}", f"rk-{r}", {"GPU": 4 * n})
            for r in (0, 1)
            for n in (0, 1)
        ]
        assert _schedule_gangs(dyn, [_gpu_gang()], frag) == ({"gb200": 2}, 0)
        assert _schedule_gangs(dyn, [half_g] * 2) == ({"gb200": 4}, 0)
        sp_od = {
            "sp": _gpu_config("sp", max_w=1, prio=10),
            "od": _gpu_config("od", max_w=4, prio=1),
        }
        assert _schedule_gangs(sp_od, [_gpu_gang()]) == ({"od": 2}, 0)
        xs = [_gpu_node("od", "o0", "rk-0"), _pending_node("od", "o1")]
        assert _schedule_gangs(sp_od, [_gpu_gang()], xs) == ({}, 0)
    elif case == "static_mixed_and_shared":
        rb0 = _gpu_node("rb", "rb0", "rack-b")
        assert _schedule_gangs(racks, [_gpu_gang()], [rb0]) == ({"rb": 1}, 0)
        g_ra = _make_locality_gang_request([{"CPU": 1, "GPU": 4}], {}, _GDOM, "rack-a")
        assert _schedule_gangs(racks, [g_ra], [rb0]) == ({"ra": 1}, 0)
        boot = [
            _gpu_node("gb200", "n0", "rk-0", {"CPU": 1}),
            _pending_node("gb200", "n1"),
        ]
        c_mix = {
            "gb200": _gpu_config("gb200"),
            "rb": _gpu_config("rb", "rack-b", min_w=1),
        }
        assert _schedule_gangs(c_mix, [_gpu_gang(), _gpu_gang(1, "rack-b")], boot) == (
            {"rb": 1},
            0,
        )
        assert _schedule_gangs(
            dyn, [_gpu_gang()] * 2, boot + [_pending_node("gb200", "n2")]
        ) == (
            {"gb200": 1},
            0,
        )
        for mx in (2, 4):
            assert _schedule_gangs(
                {"g": _gpu_config("g", min_w=2, max_w=mx)}, [_gpu_gang()]
            ) == ({"g": 2}, 0)
        sh = {"a": _gpu_config("a", "sh"), "b": _gpu_config("b", "sh")}
        sn = [
            _gpu_node("a", "a0", "sh"),
            _gpu_node("b", "b0", "sh"),
            _pending_node("a", "ap"),
            _pending_node("b", "bp"),
        ]
        assert _schedule_gangs(sh, [_gpu_gang(4, "sh")], sn) == ({}, 0)
    elif case == "hetero_and_ippr":
        het = {
            "g2": _replica_node_type(
                "g2", {"CPU": 8, "GPU": 2}, max_w=5, labels=GPU_LABELS, prio=10
            ),
            "g4": _replica_node_type("g4", _G4R, max_w=2, labels=GPU_LABELS, prio=5),
        }
        hg = [
            _make_locality_gang_request([{"CPU": 2, "GPU": 2}] * n, GPU_LABELS, _GDOM)
            for n in (2, 3, 4)
        ]
        assert _schedule_gangs(het, hg) == ({"g2": 5, "g4": 2}, 0)
        p_het = [_pending_node("g2", f"a{i}") for i in range(5)] + [
            _pending_node("g4", f"b{i}") for i in range(2)
        ]
        assert _schedule_gangs(het, hg, p_het) == ({}, 0)
        spec = _ippr_spec(8, 16, 1000, 2000)
        ps = [
            _status_row("gb200", f"p{i}", Instance.ALLOCATED, cid=f"pod-{i}")
            for i in (0, 1)
        ]
        sts = {f"pod-{i}": _ippr_st(f"pod-{i}", spec, 8, 1000) for i in (0, 1)}
        ipk = dict(ippr_specs=IPPRSpecs(groups={"gb200": spec}), ippr_statuses=sts)
        _check(dyn, ps, gangs=[half_g] * 2, launch={"gb200": 2}, inf_g=0, **ipk)
    elif case == "fallback_tiers_and_pin":
        bad = _gpu_gang(pinned="rack-a")
        lc = bad.bundle_selectors[
            0
        ].locality_requirement.label_selector.label_constraints
        lc.append(
            LabelSelectorConstraint(
                label_key=_GDOM, operator=_IN, label_values=["rack-b"]
            )
        )
        assert _schedule_gangs(racks, [bad], [_gpu_node("rb", "rb0", "rack-b")]) == (
            {},
            1,
        )
        z_sel = [[("zone", _IN, ["ca"])], [("zone", _IN, ["tx"])]]
        cg = _locality_gang([_mk_req({"GPU": 4}, label_selectors=z_sel)] * 2, _GDOM)
        l_tx, l_ca = {"zone": "tx", _GDOM: "ra"}, {"zone": "ca", _GDOM: "rz"}
        zr = {
            "tx": _replica_node_type("tx", {"GPU": 4}, max_w=4, labels=l_tx, prio=10),
            "ca": _replica_node_type("ca", {"GPU": 4}, max_w=4, labels=l_ca),
        }
        tx_r = [
            _run_node("tx", f"t{i}", {"GPU": 4}, l_tx, idle_ms=90_000) for i in (0, 1)
        ]
        ca_r = [_run_node("ca", f"c{i}", {"GPU": 4}, l_ca) for i in (0, 1)]
        _check(zr, tx_r + ca_r[:1], gangs=[cg], idle_s=60.0, launch={}, term=[])
        _check(zr, tx_r + ca_r, gangs=[cg], idle_s=60.0, term=["t0", "t1"])
    else:
        raise AssertionError(f"Unhandled case: {case}")


@pytest.mark.skipif(sys.platform == "win32", reason="KubeRay config skipped on Windows")
@pytest.mark.parametrize("num_of_hosts", [2, 1])
def test_kuberay_cr_label_refs_and_kuberay_provider_seam(num_of_hosts):
    """End-to-end unmocked seam for multi-host and single-host RayCluster CR with
    labelRefs -> KubeRayProvider -> Reconciler -> ResourceDemandScheduler."""
    from collections import Counter
    from unittest.mock import MagicMock

    from ray.autoscaler._private.kuberay.node_provider import (
        KUBERAY_KIND_HEAD,
        KUBERAY_KIND_WORKER,
    )
    from ray.autoscaler.v2.instance_manager.cloud_providers.kuberay.cloud_provider import (
        KubeRayProvider,
    )

    h = num_of_hosts
    fp = "metadata.labels['nvidia.com/gpu.clique']"
    lrefs = [{"name": _CK, "valueFrom": {"nodeRef": {"fieldPath": fp}}}]
    lim = {"cpu": "8", "memory": "16Gi", "nvidia.com/gpu": "4"}
    cr, acfg, nts = _seam_cr_acfg(
        lambda b: [
            _seam_wg(b, "gpu-clique", h, 3 if h == 2 else 4, lim, label_refs=lrefs),
            _seam_wg(b, "cpu", 1, 4, {"cpu": "8", "memory": "16Gi"}),
        ],
        name=f"clique-h{h}",
    )
    exp_rc = WorkerReplicaConfig(2) if h == 2 else None
    assert nts["gpu-clique"].replica_config == exp_rc
    assert nts["gpu-clique"].runtime_label_keys == (_CK,)
    assert not nts["cpu"].runtime_label_keys
    pods = [_k8s_pod("hpod", KUBERAY_KIND_HEAD, "headgroup")]
    pcfg = {"namespace": "default", "head_node_type": "headgroup"}
    k8s = _in_memory_k8s_client(cr, pods)
    prov = KubeRayProvider(
        cluster_name=cr["metadata"]["name"],
        provider_config=pcfg,
        gcs_client=MagicMock(),
        k8s_api_client=k8s,
    )
    storage, im, hns = _make_seam_im(f"seam-h{h}")
    spy = _SpyScheduler()
    res = {"CPU": 8.0, "GPU": 4.0, "memory": float(16 * 1024**3)}
    lbl = {_CK: "clique-0"}

    def _ns(cid, busy, idle=0):
        bk = ("CPU", "GPU") if busy else ()
        return _seam_ns("gpu-clique", cid, res, lbl, bk, idle)

    def _rec(c_map, ns_list, gs=()):
        _seam_reconcile(im, spy, prov, acfg, c_map, ns_list, gs)
        return storage.get_instances()[0]

    pgs = ("pg0", "pg1") if h == 2 else ("pg0",)
    g0 = [_sp(_CK, {"CPU": 8.0}, 2, f"_pg_{k}") for k in pgs]
    i1 = _rec(prov.get_non_terminated(), [hns], g0)
    assert _cnt_by_type(i1, Instance.REQUESTED) == {"gpu-clique": 4 if h == 2 else 2}
    if h == 2:
        for r in range(2):
            for w in range(2):
                p = _k8s_pod(
                    f"gc-r{r}-w{w}",
                    KUBERAY_KIND_WORKER,
                    "gpu-clique",
                    f"clique-rep-{r}",
                )
                pods.append(p)
        c2 = prov.get_non_terminated()
        for r in range(2):
            for w in range(2):
                assert c2[f"gc-r{r}-w{w}"].replica_id == f"clique-rep-{r}"
        ns2 = [hns, _ns("gc-r0-w0", True), _ns("gc-r0-w1", False, 600_000)]
        ns2 += [_ns("gc-r1-w0", False, 600_000), _ns("gc-r1-w1", False, 600_000)]
        i_end = _rec(c2, ns2)
        exp_stop, exp_run = {"gc-r1-w0", "gc-r1-w1"}, {"gc-r0-w0", "gc-r0-w1"}
    else:
        pods += [_k8s_pod(c, KUBERAY_KIND_WORKER, "gpu-clique") for c in ("g0", "g1")]
        c2 = prov.get_non_terminated()
        g1 = [_sp(_CK, {"CPU": 8.0}, 1, "_pg_pg1")]
        i_mid = _rec(c2, [hns, _ns("g0", True), _ns("g1", False)], g1)
        assert Counter(
            i.status for i in i_mid.values() if i.node_kind != NodeKind.HEAD
        ) == {Instance.RAY_RUNNING: 2}
        i_end = _rec(c2, [hns, _ns("g0", True), _ns("g1", False, 600_000)])
        exp_stop, exp_run = {"g1"}, {"g0"}
    assert {
        i.cloud_instance_id
        for i in i_end.values()
        if i.status == Instance.RAY_STOP_REQUESTED
    } == exp_stop
    got_run = {
        i.cloud_instance_id
        for i in i_end.values()
        if i.node_kind != NodeKind.HEAD and i.status == Instance.RAY_RUNNING
    }
    assert got_run == exp_run


def test_labeled_locality_gang_tight_max_num_nodes_with_booting_replica():
    """Labeled multi-host locality gang respects tight max_num_nodes without
    double-counting missing replica slots."""
    cfgs = {
        "head": _replica_node_type("head", _C4, max_w=1),
        "gpu": _replica_node_type("gpu", _G4R, size=4, max_w=8),
    }
    head = _head_inst("head", "head", cpu=4.0, cid="pod-head")
    half_b = _pending_batch("gpu", "p", 2, rep="rep-0", lid="L0")
    boot_full = half_b + _pending_batch("gpu", "r-req", 2, Instance.REQUESTED, lid="L0")
    half_busy = [
        _run_node("gpu", f"r-{i}", _G4R, {}, _G4R, rep="rep-0") for i in (0, 1)
    ]
    d_stop = _status_row(
        "gpu", "d-stop", Instance.RAY_STOPPING, rep="rep-0", cid="pod-d-stop"
    )
    half_drain = [_run_node("gpu", f"d-{i}", _G4R, {}, rep="rep-0") for i in (0, 1)] + [
        d_stop
    ]
    gang = [_sp(_GDOM, _CG4, 4, "_pg")]
    for mx in (8, 9):
        assert (
            _ok(cfgs, [head] + boot_full, gangs=gang, max_nodes=mx).cluster_resources[
                "CPU"
            ]
            == 36.0
        )
    for workers in (half_busy + half_b, half_busy, half_drain):
        xs = [head] + workers
        _check(cfgs, xs, gangs=gang, max_nodes=8, launch={}, term=[], inf_g=1)
        _check(cfgs, xs, gangs=gang, max_nodes=9, launch={"gpu": 4}, term=[], inf_g=0)


def test_unlabeled_scale_from_zero_runtime_label_keys_and_single_host_tpu():
    """Unlabeled gang scale-from-zero filters to node types declaring the
    locality label, falls back when none declares, and handles single-host TPU
    cleanly."""
    cfgs_a = {
        "cpu": _replica_node_type("cpu", _C8, max_w=8, prio=100),
        "gpu-rack": _replica_node_type(
            "gpu-rack", _G4R, max_w=8, prio=1, rt_keys=(_RK,)
        ),
    }
    _check(
        cfgs_a,
        [],
        gangs=[_sp(_RK, _C4, 2, "_pg_rack")],
        launch={"gpu-rack": 2},
        term=[],
    )
    c_leg = {"cpu-a": _replica_node_type("cpu-a", _C8, max_w=4)}
    _check(
        c_leg,
        [],
        gangs=[_sp("custom/zone", _C4, 2, "_pg_leg")],
        launch={"cpu-a": 2},
        term=[],
    )
    l4 = {_ACC: "TPU-V6E", _TOPO: "2x2", _POD: "v6e-4"}
    cfgs_c = {
        "cpu": _replica_node_type("cpu", _C8, max_w=4, prio=50),
        **_tpu_nt("v6e-4", 1, 4, res=_T4, head="TPU-v6e-4-head", labels=l4),
    }
    g_sh = [_strict_pack_gang(_SLICE, [_mk_req({"CPU": 2})])]
    _check(cfgs_c, [], gangs=g_sh, launch={"v6e-4": 1}, term=[])


def test_unused_sibling_trial_locality_label_cleanup():
    """schedule_in_domain pops the trial locality label from unused unlabeled
    pending siblings while preserving other labels, retaining the domain label
    on the used sibling, and clearing `_trial_locality_labeled` on all nodes."""
    cfgs = {
        "gpu": _replica_node_type(
            "gpu", _G4R, max_w=4, labels={"keep": "v"}, rt_keys=(_CK,)
        ),
    }
    insts = [
        _run_node("gpu", "g-0", _G4R, {_CK: "clique-0", "keep": "v"}),
        _pending_node("gpu", "gp-1", Instance.ALLOCATED),
        _pending_node("gpu", "gp-2", Instance.ALLOCATED),
    ]
    g2 = _sp(_CK, _CG4, 2, "_pg_sib_cleanup")
    ctx = _mk_ctx(cfgs, insts, gangs=[g2])
    upd, inf = ResourceDemandScheduler._try_schedule_gang(ctx, g2)
    assert not inf and all(not n._trial_locality_labeled for n in upd)
    used_pending = [
        n
        for n in upd
        if n.im_instance_id in {"gp-1", "gp-2"}
        and n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    ]
    unused_pending = [
        n
        for n in upd
        if n.im_instance_id in {"gp-1", "gp-2"}
        and not n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    ]
    assert len(used_pending) == 1 and len(unused_pending) == 1
    assert used_pending[0].labels.get(_CK) == "clique-0"
    assert _CK not in unused_pending[0].labels
    assert unused_pending[0].labels.get("keep") == "v"


def test_pinned_locality_domains_intersection_and_not_in():
    """_pinned_locality_domains intersects finite/co-finite filters across bundles
    and fallback tiers, handling NOT_IN and contradictions."""
    cfgs = {"tpu_4x4": _tpu_config(max_workers=12)}
    slices = [
        i
        for s in ("s0", "s1", "s2")
        for i in _tpu_slice(s, s, wids=(0, 1, 2), idle_ms=60_000)
    ]
    b = {"CPU": 1, "TPU": 4}

    def _r(sels):
        return _mk_req(b, label_selectors=sels)

    g_inter = _strict_pack_gang(
        _SLICE,
        [
            _r([[(_SLICE, _IN, ["s0", "s1"]), (_WID, _IN, ["0"])]]),
            _r([[(_SLICE, _IN, ["s1", "s2"]), (_WID, _IN, ["1"])]]),
            _r([[(_WID, _IN, ["2"])]]),
            _r([[(_WID, _IN, ["3"])]]),
        ],
    )
    ni_sel = [
        [(_SLICE, _IN, ["s0", "s1"]), (_SLICE, _NOT_IN, ["s0"]), (_WID, _IN, ["0"])]
    ]
    g_ni = _strict_pack_gang(_SLICE, [_r(ni_sel), _r([[(_WID, _IN, ["3"])]])])
    exp_term = ["s0-0", "s0-1", "s0-2", "s2-0", "s2-1", "s2-2"]
    for g in (g_inter, g_ni):
        assert _pinned_locality_domains([g]) == {_SLICE: {"s1"}}
        _check(cfgs, slices, gangs=[g], idle_s=10, term=exp_term)
    g_c1 = _strict_pack_gang(
        _SLICE, [_r([[(_SLICE, _IN, ["s0"])]]), _r([[(_SLICE, _IN, ["s1"])]])]
    )
    g_c2 = _strict_pack_gang(
        _SLICE, [_r([[(_SLICE, _IN, ["s0"]), (_SLICE, _NOT_IN, ["s0"])]])]
    )
    g_cf = _strict_pack_gang(
        _SLICE, [_r([[(_SLICE, _IN, ["s0"])], [(_SLICE, _NOT_IN, ["s0"])]])]
    )
    for g in (g_c1, g_c2, g_cf):
        assert _pinned_locality_domains([g]) == {}
    _check(cfgs, slices, gangs=[g_c1], idle_s=10, term=9, inf_g=1)


def test_float_tolerance_and_domain_ranking_edge_cases():
    """Verify 1e-9 float tie-break tolerance, 100%-running preference,
    RAY_STOP_REQUESTED exclusion, pinned max-worker protection, and non-STRICT_PACK fallback."""
    cfgs = {"gpu": _replica_node_type("gpu", _G4R, max_w=8)}
    da = _run_node(
        "gpu", "ga-0", _G4R, {"rack": "a", "k1": "t3", "k2": "t3", "k3": "t3"}
    )
    db = _run_node(
        "gpu", "gb-0", _G4R, {"rack": "b", "k1": "t1", "k2": "t1", "k3": "t1"}
    )
    c1g1 = {"CPU": 1, "GPU": 1}

    def _ks(k, n):
        return _mk_req(
            c1g1, label_selectors=[[(k, _IN, [f"t{t}"])] for t in range(1, n + 1)]
        )

    g_b4 = _strict_pack_gang("rack", [_ks(f"k{i}", 3) for i in (1, 2, 3)])
    ta = _run_node("gpu", "ta", _G4R, {"rack": "a", "k1": "t3", "k2": "t2", "k3": "t6"})
    tb = _run_node("gpu", "tb", _G4R, {"rack": "b", "k1": "t2", "k2": "t3", "k3": "t6"})
    g_tol = _strict_pack_gang("rack", [_ks("k1", 3), _ks("k2", 3), _ks("k3", 6)])
    for pair, g, exp in (((da, db), g_b4, "gb-0"), ((ta, tb), g_tol, "ta")):
        for order in (list(pair), list(reversed(pair))):
            upd, inf = ResourceDemandScheduler._try_schedule_gang(
                _mk_ctx(cfgs, order, gangs=[g]), g
            )
            assert not inf and _sched_vals(upd, "im_instance_id") == [exp]
    half_b = _tpu_slice("a", "slice-a", wids=(0, 1), rep="slice-a") + _pending_batch(
        "tpu_4x4", "a-p", 2, rep="slice-a"
    )
    full_r = _tpu_slice("b", "slice-b", rep="slice-b")
    c12 = {"tpu_4x4": _tpu_config(max_workers=12)}
    upd2, inf2 = ResourceDemandScheduler._try_schedule_gang(
        _mk_ctx(c12, half_b + full_r, gangs=[_G4]), _G4
    )
    assert not inf2 and {
        n.labels.get(_SLICE)
        for n in upd2
        if n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
    } == {"slice-b"}
    sr = _run_node("gpu", "sr-0", _G4R, {"rack": "r-stopping"}, idle_ms=1)
    sr.im_instance.status = Instance.RAY_STOP_REQUESTED
    g_r1 = [_strict_pack_gang("rack", [_mk_req(_CG4)])]
    _check(cfgs, [sr], gangs=g_r1, launch={"gpu": 1}, term=[])
    n_pin = _run_node("gpu", "g-pin", _G4R, {"rack": "rack-pin"}, idle_ms=90_000)
    n_free = _run_node("gpu", "g-free", _G4R, {"rack": "rack-free"}, idle_ms=10_000)
    g_p = _strict_pack_gang(
        "rack", [_mk_req(_CG4)] * 2, loc_constraints=[("rack", _IN, ["rack-pin"])]
    )
    c1 = {"gpu": _replica_node_type("gpu", _G4R, max_w=1)}
    _check(c1, [n_pin, n_free], gangs=[g_p], launch={}, term=["g-free"])
    g_fb = [
        _strict_pack_gang("", [_mk_req(_CG4)]),
        _strict_pack_gang("rack", [_mk_req(_CG4)], strategy=PlacementStrategy.PACK),
    ]
    _check(cfgs, [], gangs=g_fb, launch={"gpu": 2}, term=[], inf_g=0)


def test_locality_gang_prefilter_implicit_and_ippr_dedup():
    """Verify gang domain prefilter implicit resources, IPPR in-place and in-progress
    resizes, and resize-down capacity."""
    from ray._raylet import IMPLICIT_RESOURCE_PREFIX

    imp_k, gb = f"{IMPLICIT_RESOURCE_PREFIX}custom_implicit", 1024**3
    res4 = {"CPU": 4, "TPU": 4, "memory": 4 * gb}
    cfgs = _tpu_nt("tpu_4x4", 4, 16, res=res4, labels=TPU_LABELS)

    def _mk_g(extra=None, cpus=(1, 1, 1, 1)):
        ex = extra or {}
        reqs = [
            _mk_req({"CPU": c, "TPU": 4, **ex}, label_selectors=[_tpu_sel(h)])
            for h, c in enumerate(cpus)
        ]
        return _locality_gang(reqs, _SLICE)

    idle = _tpu_slice("a", "slice-a", rep="rep-a")
    alloc = _pending_batch("tpu_4x4", "p", 4, rep="rep-0")
    _check(cfgs, [], gangs=[_mk_g({imp_k: 1.0})], launch=TPU_LAUNCH_4, term=[])
    for ex in (idle, alloc):
        for v in (1.0, 0.5):
            _ok(cfgs, ex, gangs=[_mk_g({imp_k: v})])
    _inf(cfgs, idle, gangs=[_mk_g({imp_k: 2.0})])
    tpu_sp = _ippr_spec(4, 8, 4 * gb, 8 * gb)
    specs = IPPRSpecs(groups={"tpu_4x4": tpu_sp})
    ip_in = _slice_hosts(
        "tpu_4x4", "a", "slice-a", range(4), res4, rep="rep-a", extra=TPU_LABELS
    )
    g6_tpu = [_mk_g(cpus=(6, 6, 6, 6))]

    def _mk_st(p="a", c=4, m=4 * gb, dc=None, dm=None, **kw):
        return {
            f"cloud-{p}-{i}": _ippr_st(f"cloud-{p}-{i}", tpu_sp, c, m, dc, dm, **kw)
            for i in range(4)
        }

    def _ip_res(r):
        return sorted((s.cloud_instance_id, s.desired_cpu) for s in r.to_ippr)

    r_up = _check(cfgs, ip_in, gangs=g6_tpu, ippr=(specs, _mk_st()), inf_g=0)
    assert _ip_res(r_up) == [(f"cloud-a-{i}", 8) for i in range(4)]
    g_mx = [_mk_g(cpus=(6, 6, 1, 1))]
    r_mx = _check(cfgs, ip_in, gangs=g_mx, ippr=(specs, _mk_st()), inf_g=0)
    assert _ip_res(r_mx) == [("cloud-a-0", 8), ("cloud-a-1", 8)]
    st_p = _mk_st(dc=6, dm=4 * gb, inprog=True)
    for i in range(4):
        st_p[f"cloud-a-{i}"].raylet_id = f"a-{i}"
    _ok(cfgs, ip_in, gangs=g6_tpu, ippr=(specs, st_p))
    pa, pb = _pending_batch("tpu_4x4", "pa", 4, rep="rep-a"), _pending_batch(
        "tpu_4x4", "pb", 4, rep="rep-b"
    )
    ded_st = {**_mk_st("pa", failed=True), **_mk_st("pb")}
    cfgs8 = _tpu_nt("tpu_4x4", 4, 8, res=res4, labels=TPU_LABELS)
    _ok(cfgs8, pa + pb, gangs=g6_tpu, ippr=(specs, ded_st))
    g_sp, g_res = _ippr_spec(4, 8, 4 * gb, 8 * gb), {
        "CPU": 4,
        "GPU": 4,
        "memory": 4 * gb,
    }
    g_cfgs = {"gpu": _replica_node_type("gpu", g_res, max_w=2, rt_keys=("clique",))}
    g_gs = [
        _locality_gang([_mk_req({"CPU": c, "GPU": 2})], "clique") for c in (1, 1, 5)
    ]
    g_st = {
        "cloud-g0": _ippr_st("cloud-g0", g_sp, 4, 4 * gb, raylet_id="rg0", failed=True),
        "cloud-g1": _ippr_st("cloud-g1", g_sp, 4, 4 * gb, raylet_id="rg1"),
    }
    g_in = [
        _pending_node("gpu", "g0", Instance.ALLOCATED, rep="rg0"),
        _pending_node("gpu", "g1", Instance.ALLOCATED, rep="rg1"),
    ]
    g_spcs = IPPRSpecs(groups={"gpu": g_sp})
    gr = _sched(g_cfgs, g_in, gangs=g_gs, ippr_specs=g_spcs, ippr_statuses=g_st)
    assert _ip_res(gr) == [("cloud-g1", 8)]
    w_sp = _ippr_spec(2, 8, 2048, 8192, 300)
    w_specs, w2r = IPPRSpecs(groups={"w": w_sp}), {"CPU": 2, "memory": 2048}
    w_cfgs = {
        "w": _replica_node_type("w", w2r, max_w=2, rt_keys=(_RK,)),
        "big": _replica_node_type(
            "big", {"CPU": 8, "memory": 8192}, max_w=1, rt_keys=(_RK,)
        ),
    }
    d1_ip = _ippr_st("cloud-d1", w_sp, 2, 2048, 8, 8192, raylet_id="r1", inprog=True)
    assert d1_ip.is_in_progress() and not d1_ip.can_resize_up()
    d1 = _run_node("w", "d1", w2r, {_RK: "rack-0"}, used={"CPU": 2})
    g_w2 = [_sp(_RK, _C4, 2, "_pg_ippr")]
    _ok(
        w_cfgs,
        [d1, _pending_node("big", "sib1", Instance.ALLOCATED)],
        gangs=g_w2,
        ippr=(w_specs, {"cloud-d1": d1_ip}),
    )
    n0, n1 = _pending_batch("w", "n0", 2, rep="rep-0"), _pending_batch(
        "w", "n1", 2, rep="rep-1"
    )
    w_c4 = {"w": _replica_node_type("w", w2r, size=2, max_w=4, dom=_RK)}
    ord_st = {}
    for i in (0, 1):
        ord_st[f"cloud-n0-{i}"] = _ippr_st(
            f"cloud-n0-{i}", w_sp, 2, 2048, raylet_id=f"r0{i}", failed=True
        )
        ord_st[f"cloud-n1-{i}"] = _ippr_st(
            f"cloud-n1-{i}", w_sp, 2, 2048, 8, 8192, raylet_id=f"r1{i}", inprog=True
        )
    g6 = [_sp(_RK, {"CPU": 6}, 2, "_pg_ippr6")]
    for order in (n0 + n1, n1 + n0):
        _ok(w_c4, order, gangs=g6, ippr=(w_specs, ord_st))
    r8m = {"CPU": 8, "memory": 8192}
    sn_dn = SchedulingNode.new(
        _run_node("w", "d-down", r8m, {_RK: "rack-0"}, {"CPU": 2}), w_cfgs, True
    )
    sn_dn.ippr_status = _ippr_st(
        "cloud-d-down", w_sp, 8, 8192, 2, 2048, raylet_id="rd", inprog=True
    )
    assert not _has_domain_spare_capacity(
        [sn_dn], _spread_reqs({"CPU": 1}, 1, "_pg_down")
    )


def test_locality_gang_bundle_label_domain_pruning_and_fallback(monkeypatch):
    """Verify bundle-level locality-label pins/exclusions prune unrelated domains
    without over-pruning multi-tier fallbacks that retain an unpinned tier."""
    cfgs = {"tpu_4x4": _tpu_config(max_workers=12)}
    slices = _tpu_slice("a", "slice-a", rep="rep-a") + _tpu_slice(
        "b", "slice-b", rep="rep-b"
    )

    def _pbg(sel_fn, pinned=None):
        reqs = [
            _mk_req({"CPU": 1, "TPU": 4}, label_selectors=sel_fn(h)) for h in range(4)
        ]
        return _locality_gang(reqs, _SLICE, pinned=pinned)

    ev: List[str] = []
    orig = _GangSearch.schedule_in_domain

    def _spy(self, *a, **kw):
        ev.append(a[3] if len(a) > 3 else kw["domain_val"])
        return orig(self, *a, **kw)

    monkeypatch.setattr(_GangSearch, "schedule_in_domain", _spy)
    g_b = _pbg(lambda h: [_tpu_sel(h) + [(_SLICE, _IN, ["slice-b"])]])
    _ok(cfgs, slices, gangs=[g_b])
    assert ev == ["slice-b"]
    ev.clear()
    g_z = _pbg(lambda h: [_tpu_sel(h) + [(_SLICE, _IN, ["slice-z"])]])
    _inf(cfgs, slices, gangs=[g_z])
    assert ev == []
    ev.clear()
    g_fb = _pbg(lambda h: [_tpu_sel(h) + [(_SLICE, _IN, ["slice-z"])], _tpu_sel(h)])
    _check(cfgs, slices[:4], gangs=[g_fb], inf_g=0)
    assert "slice-a" in ev
    ev.clear()
    g_ex = _pbg(
        lambda h: [_tpu_sel(h) + [(_SLICE, _NOT_IN, ["slice-a"])]], pinned="slice-a"
    )
    _inf(cfgs, slices, gangs=[g_ex])
    assert ev == []


def test_try_schedule_gang_read_only_nodes_and_backfill_cache():
    """Verify _try_schedule_gang never mutates ScheduleContext nodes and
    ScheduleContext caches missing replica slots across init/update/restricted_to."""
    cfgs = {"tpu_4x4": _tpu_config(max_workers=8)}
    part = _tpu_slice("a", "slice-a", wids=(0, 1, 2), rep="rep-a")
    ctx = _mk_ctx(cfgs, part, max_num_nodes=8)
    assert ctx.get_missing_replica_slots_for_max() == {"tpu_4x4": 1}
    assert ctx.get_headroom() == 4

    def _snap(ns):
        return [
            (
                n.im_instance_id,
                dict(n.labels),
                {k: dict(v) for k, v in n.available_resources_for_sched.items()},
                n.status,
            )
            for n in ns
        ]

    before = _snap(ctx.peek_nodes())
    upd, inf = ResourceDemandScheduler._try_schedule_gang(ctx, _tpu_gang())
    assert not inf and _snap(ctx.peek_nodes()) == before
    _, inf2 = ResourceDemandScheduler._try_schedule_gang(
        ctx, _tpu_gang(pinned="slice-none")
    )
    assert len(inf2) == 4 and _snap(ctx.peek_nodes()) == before
    sub = ctx.restricted_to(ctx.peek_nodes()[:2], node_type_available=TPU_LAUNCH_4)
    assert sub.get_missing_replica_slots_for_max() == {"tpu_4x4": 1}
    assert sub.get_node_type_available() == TPU_LAUNCH_4 and sub.get_headroom() == 4
    ctx.update(upd)
    assert ctx.get_missing_replica_slots_for_max() == {"tpu_4x4": 1}
    assert ctx.get_headroom() == 0
    full_c = _mk_ctx(
        cfgs, part + [_tpu_host("a-3", "slice-a", 3, rep="rep-a")], max_num_nodes=8
    )
    ctx.update(full_c.peek_nodes())
    assert ctx.get_missing_replica_slots_for_max() == {} and ctx.get_headroom() == 4


def test_gang_prefilters_oracle_and_host_count_safety():
    """Verify gang prefilters match unprefiltered oracle across randomized multi-slice,
    label-tier, and IPPR cases, skip fragmented slices by host count, and never dedup
    domains referenced by locality_label selectors."""
    import random
    from contextlib import ExitStack

    import ray.autoscaler.v2._gang_search as gs_mod

    rng, l_v7x = random.Random(42), {_TOPO: "2x2x2", _ACC: "TPU-V7X"}
    g_r = {"CPU": 4, "GPU": 2}
    cfgs = {
        "tpu_4x4": _tpu_config(max_workers=40),
        **_tpu_nt("tpu_2x2x2", 2, 16, head="TPU-v7x-8-head", labels=l_v7x),
        "gpu_ippr": _replica_node_type(
            "gpu_ippr", g_r, max_w=8, labels={"rack": "r-ippr"}
        ),
    }

    def _run_mode(insts, gangs, use_pf, ip_sp=None, ip_st=None):
        trials, orig_try = [0], ResourceDemandScheduler._try_schedule

        def _spy_try(*a, **kw):
            trials[0] += 1
            return orig_try(*a, **kw)

        cms = [
            patch.object(
                ResourceDemandScheduler, "_try_schedule", staticmethod(_spy_try)
            )
        ]
        if not use_pf:

            def _always_fit(*_a, **_kw):
                return True

            cms.append(
                patch.object(gs_mod, "_domain_fits_resource_totals", _always_fit)
            )
        with ExitStack() as st:
            for cm in cms:
                st.enter_context(cm)
            rep = _sched(
                cfgs, insts, gangs=gangs, ippr_specs=ip_sp, ippr_statuses=ip_st
            )
        l = {r.instance_type: r.count for r in rep.to_launch}
        return l, _tids(rep), len(rep.infeasible_gang_resource_requests), trials[0]

    many = []
    for s in range(6):
        u = {"TPU": 4} if s < 4 else None
        many += _tpu_slice(f"s{s}", f"slice-{s}", used=u, rep=f"slice-{s}")
    for p in range(4):
        many += _pending_batch("tpu_4x4", f"p{p}", 4, lid=f"lid-p{p}")
    s_v7x = [[(_TOPO, _IN, ["2x2x2"])]]
    v7x_g = _strict_pack_gang(
        _SLICE, [_mk_req({"CPU": 2, "TPU": 4}, label_selectors=s_v7x)] * 2
    )
    s_tier = [[(_TOPO, _IN, ["2x2x2"])], [(_TOPO, _IN, ["4x4"])]]
    tier_g = _strict_pack_gang(
        _SLICE, [_mk_req({"CPU": 1, "TPU": 4}, label_selectors=s_tier)] * 2
    )
    ip_g = _strict_pack_gang(
        "rack", [_mk_req({"CPU": 8, "GPU": 1}), _mk_req({"CPU": 4, "GPU": 1})]
    )
    heavy = [_G4, _tpu_gang((0, 1)), _tpu_gang((2, 3)), v7x_g]
    opt, orc = _run_mode(many, heavy, True), _run_mode(many, heavy, False)
    assert opt[:3] == orc[:3] and opt[3] < orc[3]
    ip_sp = _ippr_spec(4.0, 16.0)
    ip_specs = IPPRSpecs(groups={"gpu_ippr": ip_sp})
    pool = [_G4, _tpu_gang((0, 1)), _tpu_gang((2, 3)), tier_g, v7x_g, ip_g]
    for t in range(40):
        insts, ip_st = [], {}
        for s in range(rng.randint(0, 4)):
            for w in range(4):
                ut, uc = (4 if rng.random() < 0.4 else 0), rng.choice([0, 2, 4])
                u = {"TPU": ut, "CPU": uc} if (ut or uc) else None
                insts.append(
                    _tpu_host(f"t{t}-s{s}-{w}", f"slice-{s}", w, u, rep=f"slice-{s}")
                )
        for p in range(rng.randint(0, 3)):
            insts += _pending_batch("tpu_4x4", f"t{t}-p{p}", 4, lid=f"lid-{t}-{p}")
        if rng.random() < 0.5:
            gid = f"t{t}-g0"
            insts.append(
                _run_node("gpu_ippr", gid, g_r, {"rack": "r-ippr"}, {"CPU": 2})
            )
            ip_st[f"cloud-{gid}"] = _ippr_st(f"cloud-{gid}", ip_sp, 4.0)
        gs = [rng.choice(pool) for _ in range(rng.randint(1, 5))]
        r1 = _run_mode(insts, gs, True, ip_specs, ip_st)[:3]
        assert r1 == _run_mode(insts, gs, False, ip_specs, ip_st)[:3]
    r16, frag = {"CPU": 16, "TPU": 4}, []
    for s in range(8):
        frag += _slice_hosts("tpu", f"s{s}", f"slice-{s}", (0, 1, 2), r16)
        frag += _slice_hosts("tpu", f"s{s}", f"slice-{s}", (3,), r16, used={"CPU": 16})
    orig_try, calls = ResourceDemandScheduler._try_schedule, [0]

    def _spy_cnt(ctx, reqs, *a, **kw):
        calls[0] += bool(reqs)
        return orig_try(ctx, reqs, *a, **kw)

    c32 = {"tpu": _tpu_config("tpu", workers_per_replica=4, max_workers=32)}
    with patch.object(ResourceDemandScheduler, "_try_schedule", staticmethod(_spy_cnt)):
        _inf(c32, frag, gangs=[_sp(_SLICE, {"CPU": 10}, 4, "_pg_f4")])
    assert calls[0] == 0
    sel_c = {"w": _replica_node_type("w", _C4, max_w=2, rt_keys=(_SLICE, "tier"))}
    w2 = [
        _run_node(
            "w", f"w{i}", _C4, {_SLICE: f"slice-{i}", "tier": "ok"}, idle_ms=60_000
        )
        for i in (0, 1)
    ]
    s_ni = [[(_SLICE, _NOT_IN, ["slice-0"])]]
    s_fb2 = [[(_SLICE, _IN, ["slice-1"])], [("tier", _IN, ["ok"])]]
    for sel in (s_ni, s_fb2):
        g = _strict_pack_gang(_SLICE, [_mk_req({"CPU": 2}, label_selectors=sel)])
        _check(sel_c, w2, gangs=[g], idle_s=10.0, inf_g=0, term=["w0"])


def test_single_host_pinned_domain_idle_protection():
    """Single-host idle workers inside a pinned runtime domain stay protected while
    siblings are busy or warm, and scale down once all domain workers expire."""
    cfgs = {"gpu-sh": _replica_node_type("gpu-sh", _G4R, max_w=6, rt_keys=(_CK,))}
    pin2 = [_sp(_CK, _CG4, 2, "_pg_sh_pin", "c0")]
    pin3 = [_sp(_CK, _CG4, 3, "_pg_sh_pin3", "c0")]

    def _g(iid, dom, used=None, idle=60_000):
        return _run_node("gpu-sh", iid, _G4R, {_CK: dom}, used=used, idle_ms=idle)

    xs1 = [_g("g0", "c0", {"GPU": 4}, 0), _g("g1", "c0"), _g("g2", "c1")]
    _check(cfgs, xs1, gangs=pin2, idle_s=10.0, term=["g2"])
    _check(
        cfgs,
        [_g("g0", "c0", idle=2_000), _g("g1", "c0")],
        gangs=pin2,
        idle_s=10.0,
        term=[],
    )
    _check(
        cfgs,
        [_g("g0", "c0"), _g("g1", "c0")],
        gangs=pin3,
        idle_s=10.0,
        term=["g0", "g1"],
    )
    excl = {
        "tpu-sh": _replica_node_type(
            "tpu-sh", _T8, size=1, max_w=6, dom=_SLICE, rt_keys=(_SLICE, _RK)
        )
    }

    def _t(iid, sl, r, used=None, idle=60_000):
        return _run_node(
            "tpu-sh", iid, _T8, {_SLICE: sl, _RK: r}, used=used, idle_ms=idle
        )

    t0 = _t("t0", "s0", "rack-0", {"TPU": 4}, 0)
    g_rk = [_sp(_RK, _T4, 2, "_pg_rack_pin", "rack-0")]
    xs_r = [t0, _t("t1", "s1", "rack-0"), _t("t2", "s2", "rack-1")]
    _check(excl, xs_r, gangs=g_rk, idle_s=10.0, term=["t2"])
    g_sl = [_sp(_SLICE, _T4, 2, "_pg_slice_pin", "s0")]
    _check(excl, [t0, _t("t1", "s0", "rack-0")], gangs=g_sl, idle_s=10.0, term=["t1"])


def test_schedule_in_domain_joint_fallback_tier_retry():
    """Joint domain_nodes + siblings retry recovers gang placement when an earlier
    fallback-tier bundle consumed a restricted zone node needed by a stricter bundle."""
    cfgs = {
        "gpu-large": _replica_node_type(
            "gpu-large", _G4R, max_w=2, rt_keys=(_CK, "zone"), prio=0
        ),
        "gpu-small": _replica_node_type(
            "gpu-small", _CG4, max_w=2, rt_keys=(_CK, "zone"), prio=10
        ),
    }
    sib0 = _pending_node("gpu-small", "sib0", Instance.ALLOCATED)
    b1 = _mk_req(
        _CG4, label_selectors=[[("zone", _IN, ["zone-a"]), ("extra", _IN, ["x"])], []]
    )
    b2 = _mk_req(_G4R, label_selectors=[[("zone", _IN, ["zone-a"])]])
    gang = _locality_gang([b1, b2], _CK)
    n_a = _run_node("gpu-large", "n0", _G4R, {_CK: "c0", "zone": "zone-a"})
    n_b = _run_node("gpu-large", "n0", _G4R, {_CK: "c0", "zone": "zone-b"})
    _ok(cfgs, [n_a, sib0], gangs=[gang])
    _inf(cfgs, [n_b, sib0], gangs=[gang])


def test_multihost_domain_group_propagates_orthogonal_runtime_labels():
    """Multi-host groups with non-null domain_label_key propagate uniform orthogonal
    runtime_label_keys onto booting siblings, skipping conflicting or partial labels."""
    cfgs = _tpu_nt("accel", 2, 8, res=_T4, rt_keys=(_RK, _SLICE))
    l0 = {_SLICE: "d0", _RK: "rack-0", _WID: "0"}
    l1a = {_SLICE: "d1", _RK: "rack-1", _WID: "0"}
    l1b = {_SLICE: "d1", _RK: "rack-1", _WID: "1"}
    insts = [
        _run_node("accel", "w0", _T4, l0, {"TPU": 4}, rep="rep-1"),
        _pending_node("accel", "w1", Instance.ALLOCATED, rep="rep-1"),
        _run_node("accel", "w2", _T4, l1a, rep="rep-2"),
        _run_node("accel", "w3", _T4, l1b, {"TPU": 4}, rep="rep-2"),
    ]
    _inf(cfgs, insts, gangs=[_sp(_RK, _T4, 2, "_pg_r1", "rack-1")])
    _ok(cfgs, insts, gangs=[_sp(_RK, _T4, 1, "_pg_r0", "rack-0")])
    plain_r0 = _resource_request(_T4, sel=[[(_RK, _IN, ["rack-0"])]])
    _check(cfgs, insts, reqs=[plain_r0], launch={}, term=[], inf_r=0)
    cfgs4 = {
        "accel": _replica_node_type(
            "accel", _T4, size=4, max_w=4, dom=_SLICE, rt_keys=(_RK, _SLICE)
        )
    }
    for c1_lbls, rep in (
        ({_SLICE: "d0", _RK: "rack-1"}, "rep-c"),
        ({_SLICE: "d0"}, "rep-m"),
    ):
        c0 = _run_node(
            "accel", "c0", _T4, {_SLICE: "d0", _RK: "rack-0"}, {"TPU": 4}, rep=rep
        )
        c1 = _run_node("accel", "c1", _T4, c1_lbls, {"TPU": 4}, rep=rep)
        _check(
            cfgs4,
            [c0, c1, *_pending_batch("accel", "c", 2, rep=rep)],
            reqs=[plain_r0],
            inf_r=1,
        )


def test_flat_unattributed_nodes_active_pinned_domain_protection():
    """Unattributed multi-worker nodes in flat honor active_pinned_domains while a
    sibling keeps the domain alive, and scale down cleanly once fully idle."""
    cfgs = {
        "sh": _replica_node_type("sh", _C4, max_w=1, labels={_RK: "rack-0"}),
        "mw": _replica_node_type(
            "mw", _C4, size=2, max_w=2, dom=_SLICE, labels={_RK: "rack-0"}
        ),
    }
    g4 = _sp(_RK, _C4, 4, "_pg_flat_pin", "rack-0")
    sh_b = _run_node("sh", "sh0", _C4, {_RK: "rack-0"}, _C4)
    sh_i = _run_node("sh", "sh0", _C4, {_RK: "rack-0"}, idle_ms=60_000)
    mw = [
        _run_node("mw", f"mw{i}", _C4, {_RK: "rack-0"}, idle_ms=60_000) for i in (0, 1)
    ]
    _check(cfgs, [sh_b, *mw], gangs=[g4], idle_s=10.0, term=[], inf_g=1)
    _check(cfgs, [sh_i, *mw], gangs=[g4], idle_s=10.0, term=["mw0", "mw1", "sh0"])
    _check(cfgs, [sh_i, mw[0]], gangs=[g4], idle_s=10.0, term=[])


def test_pinned_domain_pending_idle_symmetry_and_multihost_scaleup():
    """All-idle pinned domains with expired pending + running nodes scale down cleanly,
    while active multi-worker TO_LAUNCH and QUEUED replicas protect co-located idle nodes."""
    cfgs = {
        "sh": _replica_node_type("sh", _C4, max_w=2, labels={_RK: "rack-0"}),
        "mw": _replica_node_type(
            "mw", _CG4, size=2, max_w=2, dom=_SLICE, labels={_RK: "rack-0"}
        ),
    }
    g_inf = _sp(_RK, _C4, 5, "_pg_inf5", "rack-0")
    g_gpu = _sp(_RK, _CG4, 2, "_pg_gpu2", "rack-0")
    sh_al = _pending_node("sh", "sh0", Instance.ALLOCATED)
    sh_id = _run_node("sh", "sh0", _C4, {_RK: "rack-0"}, idle_ms=60_000)
    rk0 = {_RK: "rack-0"}
    mw_id = _slice_hosts("mw", "mw", "s0", (0, 1), _CG4, idle=60_000, extra=rk0)
    mw_bu = _slice_hosts("mw", "mw", "s0", (0, 1), _CG4, used={"GPU": 4}, extra=rk0)
    r1, r2, _ = _two_tick(cfgs, [sh_al, *mw_id], gangs=[g_inf])
    assert not r1.to_terminate and _tids(r2) == ["mw-0", "mw-1", "sh0"]
    sh_fr = _pending_node("sh", "sh_fresh", Instance.ALLOCATED)
    rb1, rb2, s_busy = _two_tick(
        cfgs, [sh_al, *mw_bu], [sh_al, sh_fr, *mw_bu], gangs=[g_inf]
    )
    assert not rb1.to_terminate and not rb2.to_terminate
    assert "sh" not in s_busy._pending_unneeded_since_s
    _check(cfgs, [sh_id], gangs=[g_gpu, g_inf], idle_s=10.0, launch={"mw": 2}, term=[])
    mw_q = _pending_batch("mw", "q", 2, Instance.QUEUED)
    _check(cfgs, [sh_id, *mw_q], gangs=[g_gpu, g_inf], idle_s=10.0, launch={}, term=[])
    rq1, rq2, _ = _two_tick(cfgs, [sh_id, *mw_q], gangs=[g_inf])
    assert not rq1.to_terminate and _tids(rq2) == ["q-0", "q-1", "sh0"]


def test_exclusive_boot_batch_rejects_oversized_gang():
    """On an exclusive 2-host group, 1 unlabeled running + 3 installing nodes on a
    shared launch ID split into two 2-host synthetic slices and reject a 3-host gang."""
    insts = [_run_node("tpu2", "u0", _T4, {}, lid="lid-shared")] + _pending_batch(
        "tpu2", "p", 3, Instance.RAY_INSTALLING, lid="lid-shared"
    )
    _inf(_tpu_nt("tpu2", 2, 4, res=_T4), insts, gangs=[_sp(_SLICE, _T4, 3, "_pg_ex3")])


def test_gang_search_schedule_in_domain_prefers_running_on_label_score_tie():
    """In a mixed dynamic domain (1 running + 1 booting sibling), prefer the running
    sibling on equal fallback label score even when the booting sibling scores higher
    on resource utilization, while still picking the booting sibling when it achieves
    a strictly higher label score."""
    cfgs = _tpu_nt("tpu", sz=2, mx=4, res={"CPU": 8, "TPU": 4}, head="TPU-head")
    # Worker 0 is running (3 resource types including TPU-head -> lower avg_util for
    # CPU-only demand); worker 1 is booting ALLOCATED (2 resource types -> higher
    # avg_util in try_schedule_fn(domain_nodes)).
    run_w0 = _run_node(
        "tpu",
        "r-0",
        {"CPU": 8, "TPU": 4, "TPU-head": 1},
        {_SLICE: "slice-0", _WID: "0"},
        rep="prov-0",
    )
    boot_w1 = _pending_node("tpu", "b-1", Instance.ALLOCATED, rep="prov-0")
    need_full_w1 = [_resource_request({"CPU": 8}, 1, sel=[[(_WID, _IN, ["1"])]])]

    # Equal fallback score (ls_dom == ls_run == 0.0 < max_ls == 1.0): line
    # `ls_dom <= run_fit[1] + _LABEL_SCORE_TOL` keeps the gang on running r-0,
    # leaving booting b-1 with all 8 CPUs free for `need_full_w1` (no extra launch).
    tie_gang = _strict_pack_gang(
        _SLICE,
        [_mk_req({"CPU": 2}, label_selectors=[[(_WID, _IN, ["9"])], []])],
    )
    _check(
        cfgs,
        [run_w0, boot_w1],
        gangs=[tie_gang],
        reqs=need_full_w1,
        launch={},
        term=[],
        inf_g=0,
        inf_r=0,
    )

    # Negative counter-case: booting b-1 matches primary selector (wid=1, ls_dom=1.0
    # > ls_run=0.0), so the gang places on b-1 and `need_full_w1` launches a new slice.
    prefer_boot_gang = _strict_pack_gang(
        _SLICE,
        [_mk_req({"CPU": 2}, label_selectors=[[(_WID, _IN, ["1"])], []])],
    )
    _check(
        cfgs,
        [run_w0, boot_w1],
        gangs=[prefer_boot_gang],
        reqs=need_full_w1,
        launch={"tpu": 2},
        term=[],
        inf_g=0,
        inf_r=0,
    )


def test_gang_pending_sibling_selection_deterministic_across_equal_rank_types():
    """Equal-rank unlabeled pending node types must preserve config order when
    collected as gang siblings regardless of `PYTHONHASHSEED`."""
    cfgs = {
        name: _replica_node_type(name, _G4R, max_w=4, rt_keys=(_CK,))
        for name in ("gpu-x", "gpu-a", "gpu-b", "gpu-c", "gpu-d")
    }
    insts = [
        _run_node("gpu-x", "run-x", _G4R, {_CK: "c0"}, used={"CPU": 4, "GPU": 0}),
        _pending_node("gpu-a", "pend-a", Instance.ALLOCATED),
        _pending_node("gpu-b", "pend-b", Instance.ALLOCATED),
        _pending_node("gpu-c", "pend-c", Instance.ALLOCATED),
        _pending_node("gpu-d", "pend-d", Instance.ALLOCATED),
    ]
    gang = _sp(_CK, _CG4, 2, "_pg_det_sib")
    ctx = _mk_ctx(cfgs, insts, gangs=[gang])
    nodes, infeasible = ResourceDemandScheduler._try_schedule_gang(ctx, gang)
    assert not infeasible
    used_pending = [
        n.im_instance_id
        for n in nodes
        if n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
        and not n.is_running
    ]
    assert used_pending == ["pend-a"]


def test_locality_gang_pinned_contradictory_staggered_and_anti_affinity_dedup():
    """Pinned rescheduling, impossible/contradictory pins, staggered subslice/cross-gang
    tiers, NOT_IN domain exclusion, and active anti-affinity deduplication."""
    # 1. Pinned rescheduling keeps idle siblings alive while a replacement worker boots.
    sibs = _tpu_slice("r0", "rep-0", wids=(1, 2, 3), idle_ms=90_000, rep="rep-0")
    rw0 = _tpu_gang((0,), pinned="rep-0")
    _check(TPU_CONFIGS, sibs, gangs=[rw0], idle_s=60.0, term=[], inf_g=1)
    xs = (
        [_pending_tpu(f"q{i}", Instance.QUEUED) for i in range(4)]
        + sibs
        + [_pending_tpu("p0", rep="rep-0")]
    )
    _ok(
        TPU_CONFIGS,
        xs,
        gangs=[rw0, _tpu_gang((0, 1))],
        idle_s=60.0,
        pending_idle_s=30.0,
        unneeded=2,
    )

    # 2. Impossible pins cannot protect an idle slice; contradictory pins yield empty.
    sf = _tpu_slice("sf", "s-full", idle_ms=90_000)
    sf_ids = [f"sf-{w}" for w in range(4)]
    imp2 = GangResourceRequest(
        requests=[_mk_req({"TPU": 999}, label_selectors=[[(_SLICE, _IN, ["s-full"])]])]
    )
    for imp in (_locality_gang([_mk_req({"TPU": 999})], pinned="s-full"), imp2):
        _check(TPU_CONFIGS, sf, gangs=[imp], idle_s=60.0, inf_g=1, term=sf_ids)
    r_sx = _mk_req({"TPU": 4}, label_selectors=[[(_SLICE, _IN, ["s-x"])]])
    assert _pinned_locality_domains([_locality_gang([r_sx], not_in=["s-x"])]) == {}

    # 3. Staggered subslices and cross-gang priority tiers.
    u_map = ((0, (0, 1, 2)), (1, (1, 2)), (2, (1, 2, 3)))
    stag = []
    for s, ws in u_map:
        for w in ws:
            u = {"TPU": 4} if (s, w) not in ((0, 2), (2, 3)) else None
            stag.append(
                _tpu_host(
                    f"s{s}-{w}", f"slice-{s}", w, u, head=w == 0, rep=f"slice-{s}"
                )
            )
    stag += [_pending_tpu("p0", rep="slice-0"), _pending_tpu("p1", rep="slice-1")]
    stag += [_pending_tpu("p2", rep="slice-1"), _pending_tpu("p3", rep="slice-2")]
    g3, c12 = [_tpu_gang((None, None))] * 3, {"tpu_4x4": _tpu_config(max_workers=12)}
    assert _schedule_gangs(c12, g3, stag) == ({}, 0)
    assert _schedule_gangs(TPU_CONFIGS, g3, stag) == ({}, 0)
    w01 = [
        _tpu_host(f"s{s}-{w}", f"slice-{s}", w, {"TPU": 4}, head=w == 0)
        for s in (0, 1)
        for w in (0, 1)
    ]
    assert _schedule_gangs(
        TPU_CONFIGS, [_tpu_gang((0, 1))], w01 + PENDING_TPU_SLICE
    ) == (
        {},
        0,
    )
    sels = [
        [(_WID, _NOT_IN, ["0"])],
        [("zone", _IN, ["none"])],
        [(_ACC, _IN, ["TPU-V6E"])],
    ]
    sp_ni = GangResourceRequest(
        requests=[_mk_req({"TPU": 1}, [(_ANTI, "g1", "1")], sels)] * 5
    )
    lc_sel = [[(_WID, _IN, ["0"]), ("zone", _IN, [z])] for z in ("ca", "tx")]
    lc = _locality_gang([_mk_req({"TPU": 2}, label_selectors=lc_sel)])
    l_ca, l_tx = {**TPU_LABELS, "zone": "ca"}, {**TPU_LABELS, "zone": "tx"}
    tx_ca = {
        "ca": _tpu_config("ca", max_workers=8, labels=l_ca, priority=10),
        "tx": _tpu_config("tx", labels=l_tx),
    }
    p_txca = [_pending_node(nt, f"{nt}-{i}") for nt in ("tx", "ca") for i in range(4)]
    ctx = _mk_ctx(tx_ca, p_txca, [sp_ni, lc])
    assert not ResourceDemandScheduler._sched_gang_resource_requests(ctx, [sp_ni, lc])
    got = [
        n.node_type
        for n in ctx.get_nodes()
        if any(
            r.resources_bundle.get("TPU") == 2
            for r in n.get_sched_requests(ResourceRequestSource.PENDING_DEMAND)
        )
    ]
    assert got == ["ca"]

    # 4. NOT_IN domain exclusion avoids s-idle and pinned s-A preserves head bijection.
    hcfg = {"tpu_4x4": _tpu_config(resources=_HEAD_RES)}
    s3 = _tpu_slice("si", "s-idle", wids=(1, 2, 3))
    s3 += _tpu_slice("sb", "s-busy", wids=(0, 1, 3), used={"TPU": 4}, head0=True)
    s3 += [_pending_tpu(f"a{i}") for i in range(5)] + [
        _pending_tpu(f"q{i}", Instance.QUEUED) for i in range(4)
    ]
    nodes, inf = ResourceDemandScheduler._try_schedule_gang(
        _mk_ctx(hcfg, s3), _tpu_gang(not_in=["s-idle"])
    )
    assert (
        not inf and _sched_vals(nodes, "im_instance_status") == [Instance.ALLOCATED] * 4
    )
    bs = [_T4] + [{"CPU": 2, "TPU": 4}] * 3
    sa_g = _make_locality_gang_request(bs, {_POD: "v6e-16"}, _SLICE, "s-A")
    sa_i = [_tpu_host("sa-0", "s-A", 0, {"CPU": 2}, head=True, rep="s-A")]
    sa_i += _tpu_slice("sa", "s-A", wids=(1, 2), rep="s-A")
    sa_i += _tpu_slice("sb", "s-B", wids=(1, 2, 3), rep="s-B")
    sa_i += [
        _pending_tpu("pi", Instance.RAY_INSTALLING, rep="s-A"),
        _pending_tpu("pr", Instance.REQUESTED, rep="s-B"),
    ]
    gs_sa = [GangResourceRequest(requests=[_mk_req({"TPU": 4})]), sa_g]
    rep = _check(
        hcfg,
        sa_i,
        gangs=gs_sa,
        reqs=[_resource_request({_H16: 1}, 2)],
        inf_g=0,
        inf_r=0,
    )
    assert rep.cluster_resources[_H16] == 2.0

    # 5. Active anti-affinity dedup prevents two locality gangs from stacking on a tagged slice.
    l_tg = {_SLICE: "s-tg", _WID: "0", "_pg_resched1": ""}
    tagged = [_run_node("tpu", "tg-0", _T8, l_tg, rep="R_tg")]
    tagged += _slice_hosts("tpu", "tg", "s-tg", (1, 2, 3), rep="R_tg")
    gs_aa = [_sp(_SLICE, {"TPU": 4}, 4, k) for k in ("_pg_resched1", "_pg_resched2")]
    _check(_tpu_nt("tpu", 4, 4), tagged, gangs=gs_aa, launch={}, term=[], inf_g=1)


if __name__ == "__main__":
    if os.environ.get("PARALLEL_CI"):
        sys.exit(pytest.main(["-n", "auto", "--boxed", "-vs", __file__]))
    else:
        sys.exit(pytest.main(["-sv", __file__]))
