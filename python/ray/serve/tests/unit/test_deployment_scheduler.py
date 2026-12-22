import random
import sys
import time
from collections import defaultdict
from typing import List
from unittest import mock
from unittest.mock import Mock

import pytest

import ray
from ray._raylet import NodeID
from ray.serve._private import default_impl
from ray.serve._private.common import (
    GANG_PG_NAME_PREFIX,
    CreatePlacementGroupRequest,
    DeploymentID,
    GangPlacementGroupRequest,
    ReplicaID,
)
from ray.serve._private.config import ReplicaConfig
from ray.serve._private.constants import (
    RAY_SERVE_COMPACTION_TIMEOUT_S,
    RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY,
)
from ray.serve._private.deployment_scheduler import (
    COMPACTION_SCAN_INTERVAL_S,
    LANDED_PROBE_ROOM_TTL_S,
    AvailableNodeResources,
    CompactingNodeInfo,
    DeploymentDownscaleRequest,
    DeploymentSchedulingInfo,
    LandedProbe,
    PackNodeScorer,
    ReplicaSchedulingRequest,
    ReplicaSchedulingRequestStatus,
    RequestedResources,
    Resources,
    SpreadDeploymentSchedulingPolicy,
    _best_fit_node,
)
from ray.serve._private.deployment_state import DeploymentStateManager
from ray.serve._private.scheduling_rules import (
    RAY_NODE_ID_LABEL,
    MinTopologyDomainsConstraint,
    SchedulingConstraint,
)
from ray.serve._private.test_utils import (
    MockActorClass,
    MockClusterNodeInfoCache,
    MockPlacementGroup,
    MockTimer,
)
from ray.serve._private.usage import ServeUsageTag
from ray.tests.conftest import *  # noqa
from ray.util.scheduling_strategies import (
    In,
    NodeAffinitySchedulingStrategy,
    NodeLabelSchedulingStrategy,
    PlacementGroupSchedulingStrategy,
)


def dummy():
    pass


def rconfig(**config_opts):
    return ReplicaConfig.create(dummy, **config_opts)


def get_random_resources(n: int) -> List[dict]:
    """Gets n random resources."""

    resources = {
        "CPU": lambda: random.randint(0, 10),
        "GPU": lambda: random.randint(0, 10),
        "memory": lambda: random.randint(0, 10),
        "custom_A": lambda: random.randint(0, 10),
    }

    res = list()
    for _ in range(n):
        resource_dict = dict()
        for resource, callable in resources.items():
            if random.randint(0, 1) == 0:
                resource_dict[resource] = callable()

        res.append(resource_dict)

    return res


class TestResources:
    def test_base_resources_cannot_be_instantiated(self):
        with pytest.raises(TypeError, match="cannot be instantiated directly"):
            Resources()

    @pytest.mark.parametrize("resource_type", ["CPU", "GPU", "memory"])
    def test_basic(self, resource_type: str):
        # basic resources
        a = AvailableNodeResources({resource_type: 1})
        b = RequestedResources({resource_type: 0})
        assert a.can_fit(b)

        b = AvailableNodeResources({resource_type: 0})
        a = RequestedResources({resource_type: 1})
        assert not b.can_fit(a)

    def test_neither_bigger(self):
        a = AvailableNodeResources({"CPU": 1, "GPU": 0})
        b = RequestedResources({"CPU": 0, "GPU": 1})
        assert not a == b
        assert not a.can_fit(b)

    combos = [tuple(get_random_resources(20)[i : i + 2]) for i in range(0, 20, 2)]

    @pytest.mark.parametrize("resource_A,resource_B", combos)
    @pytest.mark.parametrize(
        "resource_class", [AvailableNodeResources, RequestedResources]
    )
    def test_soft_resources_consistent_comparison(
        self, resource_A, resource_B, resource_class
    ):
        """Resources should have consistent comparison. Either A==B, A<B, or A>B."""

        assert (
            resource_class(resource_A) == resource_class(resource_B)
            or resource_class(resource_A) > resource_class(resource_B)
            or resource_class(resource_A) < resource_class(resource_B)
        )

    @pytest.mark.parametrize(
        "resource_class", [AvailableNodeResources, RequestedResources]
    )
    def test_compare_resources(self, resource_class):
        # Prioritize GPU
        a = resource_class({"GPU": 1, "CPU": 10, "memory": 10, "custom": 10})
        b = resource_class({"GPU": 2, "CPU": 0, "memory": 0, "custom": 0})
        assert b > a

        # Then CPU
        a = resource_class({"GPU": 1, "CPU": 1, "memory": 10, "custom": 10})
        b = resource_class({"GPU": 1, "CPU": 2, "memory": 0, "custom": 0})
        assert b > a

        # Then memory
        a = resource_class({"GPU": 1, "CPU": 1, "memory": 1, "custom": 10})
        b = resource_class({"GPU": 1, "CPU": 1, "memory": 2, "custom": 0})
        assert b > a

        # Then custom resources
        a = resource_class({"GPU": 1, "CPU": 1, "memory": 1, "custom": 1})
        b = resource_class({"GPU": 1, "CPU": 1, "memory": 1, "custom": 2})
        assert b > a

    @pytest.mark.parametrize(
        "resource_class", [AvailableNodeResources, RequestedResources]
    )
    def test_sort_resources(self, resource_class):
        """Prioritize GPUs, CPUs, memory, then custom resources when sorting."""

        a = resource_class({"GPU": 0, "CPU": 4, "memory": 99, "A": 10})
        b = resource_class({"GPU": 0, "CPU": 2, "memory": 100})
        c = resource_class({"GPU": 1, "CPU": 1, "memory": 50})
        d = resource_class({"GPU": 2, "CPU": 0, "memory": 0})
        e = resource_class({"GPU": 3, "CPU": 8, "memory": 10000, "A": 6})
        f = resource_class({"GPU": 3, "CPU": 8, "memory": 10000, "A": 2})

        for _ in range(10):
            resources = [a, b, c, d, e, f]
            random.shuffle(resources)
            resources.sort(reverse=True)
            assert resources == [e, f, d, c, a, b]

    def test_custom_resources(self):
        a = AvailableNodeResources({"alice": 3})
        b = AvailableNodeResources({"alice": 2})
        assert b < a
        assert a.can_fit(b)
        assert a + b == AvailableNodeResources(**{"alice": 5})

        a = AvailableNodeResources({"bob": 2})
        b = AvailableNodeResources({"CPU": 4})
        assert a + b == AvailableNodeResources(**{"CPU": 4, "bob": 2})

    def test_implicit_resources(self):
        r = AvailableNodeResources()
        # Implicit resources
        assert r.get(f"{ray._raylet.IMPLICIT_RESOURCE_PREFIX}random") == 1
        # Everything else
        assert r.get("CPU") == 0
        assert r.get("GPU") == 0
        assert r.get("memory") == 0
        assert r.get("random_custom") == 0

        # Arithmetric with implicit resources
        implicit_resource_1 = f"{ray._raylet.IMPLICIT_RESOURCE_PREFIX}whatever"
        implicit_resource_2 = f"{ray._raylet.IMPLICIT_RESOURCE_PREFIX}whatever2"
        a = AvailableNodeResources()
        b = RequestedResources({implicit_resource_1: 0.5})
        c = RequestedResources({implicit_resource_2: 0.25})
        assert a.get(implicit_resource_1) == 1
        assert a.can_fit(b)

        a -= b
        assert a.get(implicit_resource_1) == 0.5
        assert a.can_fit(b)

        a -= b
        assert a.get(implicit_resource_1) == 0
        assert not a.can_fit(b)

        for i in range(4):
            assert a.can_fit(c)

            a -= c
            assert a.get(implicit_resource_1) == 0
            assert a.get(implicit_resource_2) == 1 - 0.25 * (i + 1)

        # Implicit resources exhausted
        assert not a.can_fit(c)


def test_deployment_scheduling_info():
    info = DeploymentSchedulingInfo(
        deployment_id=DeploymentID("a", "b"),
        scheduling_policy=SpreadDeploymentSchedulingPolicy,
        actor_resources=RequestedResources({"CPU": 2, "GPU": 1}),
    )
    assert info.required_resources == RequestedResources({"CPU": 2, "GPU": 1})
    assert not info.is_non_strict_pack_pg()

    info = DeploymentSchedulingInfo(
        deployment_id=DeploymentID("a", "b"),
        scheduling_policy=SpreadDeploymentSchedulingPolicy,
        actor_resources=RequestedResources({"CPU": 2, "GPU": 1}),
        placement_group_bundles=[
            RequestedResources({"CPU": 100}),
            RequestedResources({"GPU": 100}),
        ],
        placement_group_strategy="STRICT_PACK",
    )
    assert info.required_resources == RequestedResources({"CPU": 100, "GPU": 100})
    assert not info.is_non_strict_pack_pg()

    info = DeploymentSchedulingInfo(
        deployment_id=DeploymentID("a", "b"),
        scheduling_policy=SpreadDeploymentSchedulingPolicy,
        actor_resources=RequestedResources({"CPU": 1}),
        placement_group_bundles=[
            # Bundle 0 hosts the actor's CPU plus the CPU+GPU for a child
            # task/actor captured into the PG.
            RequestedResources({"CPU": 2, "GPU": 1}),
            RequestedResources({"CPU": 1, "GPU": 1}),
        ],
        placement_group_strategy="PACK",
    )
    # Actor is pinned as a subset of bundle 0, so required_resources is
    # bundle 0's full reservation, not just actor_resources.
    assert info.required_resources == RequestedResources({"CPU": 2, "GPU": 1})
    assert info.is_non_strict_pack_pg()


def test_deployment_scheduling_info_required_resources_no_mutation():
    dep_id = DeploymentID("app", "name")
    actor = RequestedResources({"CPU": 1})
    info = DeploymentSchedulingInfo(
        deployment_id=dep_id,
        scheduling_policy=SpreadDeploymentSchedulingPolicy,
        actor_resources=actor,
        max_replicas_per_node=2,
    )
    implicit = (
        f"{ray._raylet.IMPLICIT_RESOURCE_PREFIX}" f"{dep_id.app_name}:{dep_id.name}"
    )
    assert info.required_resources == RequestedResources({"CPU": 1, implicit: 0.5})
    assert actor == RequestedResources({"CPU": 1})
    assert implicit not in actor


def test_max_replicas_per_node_zero_skips_implicit_resource():
    """Falsy max_replicas_per_node (e.g. 0) must not trigger 1.0 / 0."""
    dep_id = DeploymentID("app", "name")
    implicit = (
        f"{ray._raylet.IMPLICIT_RESOURCE_PREFIX}" f"{dep_id.app_name}:{dep_id.name}"
    )

    info = DeploymentSchedulingInfo(
        deployment_id=dep_id,
        scheduling_policy=SpreadDeploymentSchedulingPolicy,
        actor_resources=RequestedResources({"CPU": 1}),
        max_replicas_per_node=0,
    )
    assert info.required_resources == RequestedResources({"CPU": 1})
    assert implicit not in info.required_resources

    req = ReplicaSchedulingRequest(
        replica_id=ReplicaID("r0", dep_id),
        actor_def=MockActorClass(),
        actor_resources={"CPU": 1},
        actor_options={"name": "r0"},
        actor_init_args=(),
        on_scheduled=lambda *args, **kwargs: None,
        max_replicas_per_node=0,
    )
    assert req.requested_resources == RequestedResources({"CPU": 1})
    assert implicit not in req.requested_resources


def test_get_available_resources_per_node():
    d_id = DeploymentID("a", "b")

    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node(
        "node1", {"GPU": 10, "CPU": 32, "memory": 1024, "customx": 1}
    )

    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=None,
    )
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        d_id,
        ReplicaConfig.create(
            dummy,
            ray_actor_options={
                "num_gpus": 1,
                "num_cpus": 3,
                "resources": {"customx": 0.1},
            },
            max_replicas_per_node=4,
        ),
    )

    # Without updating cluster node info cache, when a replica is marked
    # as launching, the resources it uses should decrease the scheduler's
    # view of current available resources per node in the cluster
    scheduler._on_replica_launching(
        ReplicaID(unique_id="replica0", deployment_id=d_id), target_node_id="node1"
    )
    assert scheduler._get_available_resources_per_node().get(
        "node1"
    ) == AvailableNodeResources(
        **{
            "GPU": 9,
            "CPU": 29,
            "memory": 1024,
            "customx": 0.9,
            f"{ray._raylet.IMPLICIT_RESOURCE_PREFIX}b:a": 0.75,
        }
    )

    # Similarly when a replica is marked as running, the resources it
    # uses should decrease current available resources per node
    scheduler.on_replica_running(
        ReplicaID(unique_id="replica1", deployment_id=d_id), node_id="node1"
    )
    assert scheduler._get_available_resources_per_node().get(
        "node1"
    ) == AvailableNodeResources(
        **{
            "GPU": 8,
            "CPU": 26,
            "memory": 1024,
            "customx": 0.8,
            f"{ray._raylet.IMPLICIT_RESOURCE_PREFIX}b:a": 0.5,
        }
    )

    # Get updated info from GCS that available MEMORY has dropped,
    # the decreased memory should reflect in current available resources
    # per node, while also keeping track of the CPU, GPU, custom resources
    # used by launching and running replicas
    cluster_node_info_cache.set_available_resources_per_node(
        "node1", {"GPU": 10, "CPU": 32, "memory": 256, "customx": 1}
    )
    assert scheduler._get_available_resources_per_node().get(
        "node1"
    ) == AvailableNodeResources(
        **{
            "GPU": 8,
            "CPU": 26,
            "memory": 256,
            "customx": 0.8,
            f"{ray._raylet.IMPLICIT_RESOURCE_PREFIX}b:a": 0.5,
        }
    )


def test_get_node_to_running_replicas():
    """Test DeploymentScheduler._get_node_to_running_replicas()."""

    d_id = DeploymentID("a", "b")
    scheduler = default_impl.create_deployment_scheduler(
        MockClusterNodeInfoCache(),
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=None,
    )
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig())

    # Test simple fixed case
    scheduler.on_replica_running(ReplicaID("r1", d_id), "node1")
    scheduler.on_replica_running(ReplicaID("r2", d_id), "node1")
    scheduler.on_replica_running(ReplicaID("r3", d_id), "node2")
    assert scheduler._get_node_to_running_replicas() == {
        "node1": {ReplicaID("r1", d_id), ReplicaID("r2", d_id)},
        "node2": {ReplicaID("r3", d_id)},
    }
    scheduler.on_replica_stopping(ReplicaID("r1", d_id))
    scheduler.on_replica_stopping(ReplicaID("r2", d_id))
    scheduler.on_replica_stopping(ReplicaID("r3", d_id))

    # Test random case
    node_to_running_replicas = defaultdict(set)
    for i in range(40):
        node_id = f"node{random.randint(0,5)}"
        r_id = ReplicaID(f"r{i}", d_id)
        node_to_running_replicas[node_id].add(r_id)
        scheduler.on_replica_running(r_id, node_id)
    assert scheduler._get_node_to_running_replicas() == node_to_running_replicas


def test_get_available_resources_per_node_pg():
    """Test DeploymentScheduler._get_available_resources_per_node()."""

    d_id = DeploymentID("a", "b")

    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node(
        "node1", {"GPU": 10, "CPU": 32, "memory": 1024, "customx": 1}
    )

    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=None,
    )
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        d_id,
        ReplicaConfig.create(
            dummy,
            ray_actor_options={"num_cpus": 0},
            placement_group_bundles=[{"GPU": 1}, {"CPU": 3}, {"customx": 0.1}],
            placement_group_strategy="STRICT_PACK",
        ),
    )

    # Without updating cluster node info cache, when a replica is marked
    # as launching, the resources it uses should decrease the scheduler's
    # view of current available resources per node in the cluster
    scheduler._on_replica_launching(
        ReplicaID(unique_id="replica0", deployment_id=d_id), target_node_id="node1"
    )
    assert scheduler._get_available_resources_per_node().get(
        "node1"
    ) == AvailableNodeResources(
        **{
            "GPU": 9,
            "CPU": 29,
            "memory": 1024,
            "customx": 0.9,
        }
    )

    # Similarly when a replica is marked as running, the resources it
    # uses should decrease current available resources per node
    scheduler.on_replica_running(
        ReplicaID(unique_id="replica1", deployment_id=d_id), node_id="node1"
    )
    assert scheduler._get_available_resources_per_node().get(
        "node1"
    ) == AvailableNodeResources(
        **{
            "GPU": 8,
            "CPU": 26,
            "memory": 1024,
            "customx": 0.8,
        }
    )

    # Get updated info from GCS that available MEMORY has dropped,
    # the decreased memory should reflect in current available resources
    # per node, while also keeping track of the CPU, GPU, custom resources
    # used by launching and running replicas
    cluster_node_info_cache.set_available_resources_per_node(
        "node1", {"GPU": 10, "CPU": 32, "memory": 256, "customx": 1}
    )
    assert scheduler._get_available_resources_per_node().get(
        "node1"
    ) == AvailableNodeResources(
        **{
            "GPU": 8,
            "CPU": 26,
            "memory": 256,
            "customx": 0.8,
        }
    )


def test_best_fit_node():
    """Test _best_fit_node()."""

    # None of the nodes can schedule the replica
    assert (
        _best_fit_node(
            required_resources=RequestedResources(GPU=1, CPU=1, customx=0.1),
            available_resources={
                "node1": AvailableNodeResources(GPU=3, CPU=3),
                "node2": AvailableNodeResources(CPU=3, customx=1),
            },
        )
        is None
    )

    # Only node2 can fit the replica
    assert "node2" == _best_fit_node(
        required_resources=RequestedResources(GPU=1, CPU=1, customx=0.1),
        available_resources={
            "node1": AvailableNodeResources(CPU=3),
            "node2": AvailableNodeResources(GPU=1, CPU=3, customx=1),
            "node3": AvailableNodeResources(CPU=3, customx=1),
        },
    )

    # We should prioritize minimizing fragementation of GPUs over CPUs
    assert "node1" == _best_fit_node(
        required_resources=RequestedResources(GPU=1, CPU=1, customx=0.1),
        available_resources={
            "node1": AvailableNodeResources(GPU=2, CPU=10, customx=1),
            "node2": AvailableNodeResources(GPU=10, CPU=2, customx=1),
        },
    )

    # When GPU is the same, should prioritize minimizing fragmentation
    # of CPUs over customer resources
    assert "node2" == _best_fit_node(
        required_resources=RequestedResources(GPU=1, CPU=1, customx=0.1),
        available_resources={
            "node1": AvailableNodeResources(GPU=10, CPU=5, customx=0.1),
            "node2": AvailableNodeResources(GPU=10, CPU=2, customx=10),
        },
    )

    # Custom resource prioritization: customx is more important than customy
    with mock.patch(
        "ray.serve._private.deployment_scheduler.RAY_SERVE_HIGH_PRIORITY_CUSTOM_RESOURCES",
        "customx,customy",
    ):
        original = Resources.CUSTOM_PRIORITY
        Resources.CUSTOM_PRIORITY = ["customx", "customy"]

        assert "node2" == _best_fit_node(
            required_resources=RequestedResources(customx=1, customy=1),
            available_resources={
                "node1": AvailableNodeResources(customx=2, customy=5),
                "node2": AvailableNodeResources(customx=2, customy=1),
            },
        )

        # If customx and customy are equal, GPU should determine best fit
        assert "node2" == _best_fit_node(
            required_resources=RequestedResources(customx=1, customy=1, GPU=1),
            available_resources={
                "node1": AvailableNodeResources(customx=2, customy=2, GPU=10),
                "node2": AvailableNodeResources(customx=2, customy=2, GPU=2),
            },
        )

        # restore
        Resources.CUSTOM_PRIORITY = original


def test_best_fit_node_tie_break_key():
    """Test that _best_fit_node uses tie_break_key only to break ties."""

    required_resources = RequestedResources(CPU=1)
    tie_break_key = {"node1": 5, "node2": 1, "node3": 3}.get

    # All nodes leave identical remaining space, so the smallest key wins.
    assert "node2" == _best_fit_node(
        required_resources=required_resources,
        available_resources={
            "node1": AvailableNodeResources(CPU=3),
            "node2": AvailableNodeResources(CPU=3),
            "node3": AvailableNodeResources(CPU=3),
        },
        tie_break_key=tie_break_key,
    )

    # Best fit dominates: node1 leaves less space and wins despite the largest key.
    assert "node1" == _best_fit_node(
        required_resources=required_resources,
        available_resources={
            "node1": AvailableNodeResources(CPU=2),
            "node2": AvailableNodeResources(CPU=3),
            "node3": AvailableNodeResources(CPU=3),
        },
        tie_break_key=tie_break_key,
    )

    # An equal key falls back to the lowest node id.
    assert "node1" == _best_fit_node(
        required_resources=required_resources,
        available_resources={
            "node2": AvailableNodeResources(CPU=3),
            "node1": AvailableNodeResources(CPU=3),
        },
        tie_break_key=lambda node_id: 0,
    )


def test_schedule_replica():
    """Test DeploymentScheduler._schedule_replica()"""

    d_id = DeploymentID("deployment1", "app1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=lambda request: MockPlacementGroup(request),
    )

    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))

    scheduling_strategy = None

    def set_scheduling_strategy(actor_handle, placement_group):
        nonlocal scheduling_strategy
        scheduling_strategy = actor_handle._options["scheduling_strategy"]

    # Placement group without target node id
    r0_id = ReplicaID(unique_id="r0", deployment_id=d_id)
    scheduling_request = ReplicaSchedulingRequest(
        replica_id=r0_id,
        actor_def=MockActorClass(),
        actor_resources={"CPU": 1},
        placement_group_bundles=[{"CPU": 1}, {"CPU": 1}],
        placement_group_strategy="STRICT_PACK",
        actor_options={"name": "r0"},
        actor_init_args=(),
        on_scheduled=set_scheduling_strategy,
    )
    scheduler._pending_replicas[d_id][r0_id] = scheduling_request
    scheduler._schedule_replica(
        scheduling_request=scheduling_request,
        default_scheduling_strategy="some_default",
        target_node_id=None,
        target_labels={"abc": In("xyz")},
    )
    assert isinstance(scheduling_strategy, PlacementGroupSchedulingStrategy)
    assert len(scheduler._launching_replicas[d_id]) == 1
    assert not scheduler._launching_replicas[d_id][r0_id].target_labels
    assert not scheduler._launching_replicas[d_id][r0_id].target_node_id

    # Placement group with target node id
    r1_id = ReplicaID(unique_id="r1", deployment_id=d_id)
    scheduling_request = ReplicaSchedulingRequest(
        replica_id=r1_id,
        actor_def=MockActorClass(),
        actor_resources={"CPU": 1},
        placement_group_bundles=[{"CPU": 1}, {"CPU": 1}],
        placement_group_strategy="STRICT_PACK",
        actor_options={"name": "r1"},
        actor_init_args=(),
        on_scheduled=set_scheduling_strategy,
    )
    scheduler._pending_replicas[d_id][r1_id] = scheduling_request
    node_id_1 = NodeID.from_random().hex()
    scheduler._schedule_replica(
        scheduling_request=scheduling_request,
        default_scheduling_strategy="some_default",
        target_node_id=node_id_1,
        target_labels={"abc": In("xyz")},  # this should get ignored
    )
    assert isinstance(scheduling_strategy, PlacementGroupSchedulingStrategy)
    assert len(scheduler._launching_replicas[d_id]) == 2
    assert not scheduler._launching_replicas[d_id][r1_id].target_labels
    assert scheduler._launching_replicas[d_id][r1_id].target_node_id == node_id_1

    # Target node id without placement group
    r2_id = ReplicaID(unique_id="r2", deployment_id=d_id)
    scheduling_request = ReplicaSchedulingRequest(
        replica_id=r2_id,
        actor_def=MockActorClass(),
        actor_resources={"CPU": 1},
        actor_options={"name": "r2"},
        actor_init_args=(),
        on_scheduled=set_scheduling_strategy,
    )
    scheduler._pending_replicas[d_id][r2_id] = scheduling_request
    scheduler._schedule_replica(
        scheduling_request=scheduling_request,
        default_scheduling_strategy="some_default",
        target_node_id=node_id_1,
        target_labels={"abc": In("xyz")},  # this should get ignored
    )
    assert isinstance(scheduling_strategy, NodeAffinitySchedulingStrategy)
    assert scheduling_strategy.node_id == node_id_1
    assert len(scheduler._launching_replicas[d_id]) == 3
    assert not scheduler._launching_replicas[d_id][r2_id].target_labels
    assert scheduler._launching_replicas[d_id][r2_id].target_node_id == node_id_1

    # Target labels
    r3_id = ReplicaID(unique_id="r3", deployment_id=d_id)
    scheduling_request = ReplicaSchedulingRequest(
        replica_id=r3_id,
        actor_def=MockActorClass(),
        actor_resources={"CPU": 1},
        actor_options={"name": "r3"},
        actor_init_args=(),
        on_scheduled=set_scheduling_strategy,
    )
    scheduler._pending_replicas[d_id][r3_id] = scheduling_request
    scheduler._schedule_replica(
        scheduling_request=scheduling_request,
        default_scheduling_strategy="some_default",
        target_node_id=None,
        target_labels={"abc": In("xyz")},
    )
    assert isinstance(scheduling_strategy, NodeLabelSchedulingStrategy)
    assert scheduling_strategy.soft
    assert len(scheduler._launching_replicas[d_id]) == 4
    assert not scheduler._launching_replicas[d_id][r3_id].target_node_id
    assert len(scheduler._launching_replicas[d_id][r3_id].target_labels.keys()) == 1
    operator = scheduler._launching_replicas[d_id][r3_id].target_labels["abc"]
    assert isinstance(operator, In) and operator.values == ["xyz"]

    # internal implicit resource with max_replicas_per_node
    r4_id = ReplicaID(unique_id="r4", deployment_id=d_id)
    scheduling_request = ReplicaSchedulingRequest(
        replica_id=r4_id,
        actor_def=MockActorClass(),
        actor_resources={"my_rs": 1, "CPU": 1},
        placement_group_bundles=None,
        placement_group_strategy=None,
        actor_options={"name": "r4", "num_cpus": 1, "resources": {"my_rs": 1}},
        actor_init_args=(),
        on_scheduled=set_scheduling_strategy,
        max_replicas_per_node=10,
    )
    scheduler._pending_replicas[d_id][r4_id] = scheduling_request
    scheduler._schedule_replica(
        scheduling_request=scheduling_request,
        default_scheduling_strategy="some_default",
        target_node_id=None,
        target_labels=None,
    )
    assert scheduling_strategy == "some_default"
    assert len(scheduler._launching_replicas[d_id]) == 5
    assert scheduling_request.actor_options == {
        "name": "r4",
        "num_cpus": 1,
        "resources": {"my_rs": 1},
    }

    # target_node_id set on the request pins with hard node affinity. The
    # ingress request router uses this so a replica lands on its proxy node or
    # not at all, unlike the soft param path above.
    r5_id = ReplicaID(unique_id="r5", deployment_id=d_id)
    node_id_2 = NodeID.from_random().hex()
    scheduling_request = ReplicaSchedulingRequest(
        replica_id=r5_id,
        actor_def=MockActorClass(),
        actor_resources={"CPU": 1},
        actor_options={"name": "r5"},
        actor_init_args=(),
        on_scheduled=set_scheduling_strategy,
        target_node_id=node_id_2,
    )
    scheduler._pending_replicas[d_id][r5_id] = scheduling_request
    scheduler._schedule_replica(
        scheduling_request=scheduling_request,
        default_scheduling_strategy="some_default",
        target_node_id=None,
    )
    assert isinstance(scheduling_strategy, NodeAffinitySchedulingStrategy)
    assert scheduling_strategy.node_id == node_id_2
    assert scheduling_strategy.soft is False
    assert scheduling_strategy._spill_on_unavailable is False


def test_actor_creation_failure_removes_replica_pg():
    """When actor creation fails after a placement group has already
    been created for the replica, that placement group should be
    removed so it does not leak resources.
    """

    d_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    created_pgs = []

    def tracking_create_pg(request):
        pg = MockPlacementGroup(request)
        created_pgs.append(pg)
        return pg

    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=tracking_create_pg,
    )
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        d_id,
        ReplicaConfig.create(
            dummy,
            ray_actor_options={"num_cpus": 0},
            placement_group_bundles=[{"CPU": 1}],
            placement_group_strategy="STRICT_PACK",
        ),
    )

    class AlwaysFailActorClass(MockActorClass):
        def remote(self, *args):
            raise RuntimeError("Simulated actor creation failure")

    on_scheduled_mock = Mock()
    r0_id = ReplicaID(unique_id="r0", deployment_id=d_id)

    req0 = ReplicaSchedulingRequest(
        replica_id=r0_id,
        actor_def=AlwaysFailActorClass(),
        actor_resources={"CPU": 0},
        placement_group_bundles=[{"CPU": 1}],
        placement_group_strategy="STRICT_PACK",
        actor_options={"name": "r0"},
        actor_init_args=(),
        on_scheduled=on_scheduled_mock,
    )

    scheduler._pending_replicas[d_id][r0_id] = req0

    with mock.patch("ray.util.remove_placement_group") as mock_remove_pg:
        scheduler._schedule_replica(
            scheduling_request=req0,
            default_scheduling_strategy="SPREAD",
        )

        assert req0.status == ReplicaSchedulingRequestStatus.ACTOR_CREATION_FAILED
        assert on_scheduled_mock.call_count == 0

        # The PG should have been created and then removed.
        assert len(created_pgs) == 1
        mock_remove_pg.assert_called_once_with(created_pgs[0])


def test_pg_cleanup_raises_actor_creation_failed_status():
    """When actor creation fails and the subsequent placement group
    cleanup also raises, the status should still be ACTOR_CREATION_FAILED.
    """

    d_id = DeploymentID(name="deployment1")

    cluster_node_info_cache = MockClusterNodeInfoCache()

    created_pgs = []

    def tracking_create_pg(request):
        pg = MockPlacementGroup(request)
        created_pgs.append(pg)
        return pg

    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=tracking_create_pg,
    )
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        d_id,
        ReplicaConfig.create(
            dummy,
            ray_actor_options={"num_cpus": 0},
            placement_group_bundles=[{"CPU": 1}],
            placement_group_strategy="STRICT_PACK",
        ),
    )

    class AlwaysFailActorClass(MockActorClass):
        def remote(self, *args):
            raise RuntimeError("Simulated actor creation failure")

    on_scheduled_mock = Mock()
    r0_id = ReplicaID(unique_id="r0", deployment_id=d_id)

    req0 = ReplicaSchedulingRequest(
        replica_id=r0_id,
        actor_def=AlwaysFailActorClass(),
        actor_resources={"CPU": 0},
        placement_group_bundles=[{"CPU": 1}],
        placement_group_strategy="STRICT_PACK",
        actor_options={"name": "r0"},
        actor_init_args=(),
        on_scheduled=on_scheduled_mock,
    )

    scheduler._pending_replicas[d_id][r0_id] = req0

    with mock.patch(
        "ray.util.remove_placement_group",
        side_effect=RuntimeError("Simulated PG removal failure"),
    ) as mock_remove_pg:
        scheduler._schedule_replica(
            scheduling_request=req0,
            default_scheduling_strategy="SPREAD",
        )

        assert req0.status == ReplicaSchedulingRequestStatus.ACTOR_CREATION_FAILED
        assert on_scheduled_mock.call_count == 0
        assert len(created_pgs) == 1
        mock_remove_pg.assert_called_once_with(created_pgs[0])


def test_actor_creation_failure_does_not_remove_gang_pg():
    """When actor creation fails for a gang scheduled replica, the
    gang placement group must not be removed.
    """

    d_id = DeploymentID(name="deployment1")

    cluster_node_info_cache = MockClusterNodeInfoCache()

    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=None,
    )
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        d_id,
        ReplicaConfig.create(dummy, ray_actor_options={"num_cpus": 1}),
    )

    class AlwaysFailActorClass(MockActorClass):
        def remote(self, *args):
            raise RuntimeError("Simulated actor creation failure")

    gang_pg = MockPlacementGroup(
        CreatePlacementGroupRequest(
            bundles=[{"CPU": 1}],
            strategy="STRICT_PACK",
            target_node_id=None,
            name="gang-pg",
        )
    )

    on_scheduled_mock = Mock()
    r0_id = ReplicaID(unique_id="r0", deployment_id=d_id)

    req0 = ReplicaSchedulingRequest(
        replica_id=r0_id,
        actor_def=AlwaysFailActorClass(),
        actor_resources={"CPU": 1},
        actor_options={},
        actor_init_args=(),
        on_scheduled=on_scheduled_mock,
        gang_placement_group=gang_pg,
        gang_pg_index=0,
    )

    scheduler._pending_replicas[d_id][r0_id] = req0

    with mock.patch("ray.util.remove_placement_group") as mock_remove_pg:
        scheduler._schedule_replica(
            scheduling_request=req0,
            default_scheduling_strategy="SPREAD",
        )

        assert req0.status == ReplicaSchedulingRequestStatus.ACTOR_CREATION_FAILED
        # Gang PG should NOT be removed.
        mock_remove_pg.assert_not_called()


def test_downscale_multiple_deployments():
    """Test to make sure downscale prefers replicas without node id
    and then replicas on a node with fewest replicas of all deployments.
    """

    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=None,
    )

    d1_id = DeploymentID(name="deployment1")
    d2_id = DeploymentID(name="deployment2")
    d1_r1_id = ReplicaID(
        unique_id="replica1",
        deployment_id=d1_id,
    )
    d1_r2_id = ReplicaID(
        unique_id="replica2",
        deployment_id=d1_id,
    )
    d1_r3_id = ReplicaID(
        unique_id="replica3",
        deployment_id=d1_id,
    )
    d2_r1_id = ReplicaID(
        unique_id="replica1",
        deployment_id=d2_id,
    )
    d2_r2_id = ReplicaID(
        unique_id="replica2",
        deployment_id=d2_id,
    )
    d2_r3_id = ReplicaID(
        unique_id="replica3",
        deployment_id=d2_id,
    )
    d2_r4_id = ReplicaID(
        unique_id="replica4",
        deployment_id=d2_id,
    )
    scheduler.on_deployment_created(d1_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_created(d2_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_replica_running(d1_r1_id, "node1")
    scheduler.on_replica_running(d1_r2_id, "node2")
    scheduler.on_replica_running(d1_r3_id, "node2")
    scheduler.on_replica_running(d2_r1_id, "node1")
    scheduler.on_replica_running(d2_r2_id, "node2")
    scheduler.on_replica_running(d2_r3_id, "node1")
    scheduler.on_replica_running(d2_r4_id, "node1")
    deployment_to_replicas_to_stop = scheduler.schedule(
        upscales={},
        downscales={
            d1_id: DeploymentDownscaleRequest(deployment_id=d1_id, num_to_stop=1)
        },
    )
    assert len(deployment_to_replicas_to_stop) == 1
    # Even though node1 has fewest replicas of deployment1
    # but it has more replicas of all deployments so
    # we should stop replicas from node2.
    assert len(deployment_to_replicas_to_stop[d1_id]) == 1
    assert deployment_to_replicas_to_stop[d1_id].issubset({d1_r2_id, d1_r3_id})

    scheduler.on_replica_stopping(d1_r3_id)
    scheduler.on_replica_stopping(d2_r3_id)
    scheduler.on_replica_stopping(d2_r4_id)

    deployment_to_replicas_to_stop = scheduler.schedule(
        upscales={},
        downscales={
            d1_id: DeploymentDownscaleRequest(deployment_id=d1_id, num_to_stop=1),
            d2_id: DeploymentDownscaleRequest(deployment_id=d2_id, num_to_stop=1),
        },
    )
    assert len(deployment_to_replicas_to_stop) == 2
    # We should stop replicas from the same node.
    assert len(deployment_to_replicas_to_stop[d1_id]) == 1
    assert {r.unique_id for r in deployment_to_replicas_to_stop[d1_id]} == {
        r.unique_id for r in deployment_to_replicas_to_stop[d2_id]
    }

    scheduler.on_replica_stopping(d1_r1_id)
    scheduler.on_replica_stopping(d1_r2_id)
    scheduler.on_replica_stopping(d2_r1_id)
    scheduler.on_replica_stopping(d2_r2_id)
    scheduler.on_deployment_deleted(d1_id)
    scheduler.on_deployment_deleted(d2_id)


def test_downscale_head_node():
    """Test to make sure downscale deprioritizes replicas on the head node."""

    head_node_id = "fake-head-node-id"
    dep_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override=head_node_id,
        create_placement_group_fn_override=None,
    )

    r1_id = ReplicaID(
        unique_id="replica1",
        deployment_id=dep_id,
    )
    r2_id = ReplicaID(
        unique_id="replica2",
        deployment_id=dep_id,
    )
    r3_id = ReplicaID(
        unique_id="replica3",
        deployment_id=dep_id,
    )
    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_replica_running(r1_id, head_node_id)
    scheduler.on_replica_running(r2_id, "node2")
    scheduler.on_replica_running(r3_id, "node2")
    deployment_to_replicas_to_stop = scheduler.schedule(
        upscales={},
        downscales={
            dep_id: DeploymentDownscaleRequest(deployment_id=dep_id, num_to_stop=1)
        },
    )
    assert len(deployment_to_replicas_to_stop) == 1
    assert deployment_to_replicas_to_stop[dep_id].issubset({r2_id, r3_id})
    scheduler.on_replica_stopping(deployment_to_replicas_to_stop[dep_id].pop())

    deployment_to_replicas_to_stop = scheduler.schedule(
        upscales={},
        downscales={
            dep_id: DeploymentDownscaleRequest(deployment_id=dep_id, num_to_stop=1)
        },
    )
    assert len(deployment_to_replicas_to_stop) == 1
    assert deployment_to_replicas_to_stop[dep_id] < {r2_id, r3_id}
    scheduler.on_replica_stopping(deployment_to_replicas_to_stop[dep_id].pop())

    deployment_to_replicas_to_stop = scheduler.schedule(
        upscales={},
        downscales={
            dep_id: DeploymentDownscaleRequest(deployment_id=dep_id, num_to_stop=1)
        },
    )
    assert len(deployment_to_replicas_to_stop) == 1
    assert deployment_to_replicas_to_stop[dep_id] == {r1_id}
    scheduler.on_replica_stopping(r1_id)
    scheduler.on_deployment_deleted(dep_id)


def test_downscale_single_deployment():
    """Test to make sure downscale prefers replicas without node id
    and then replicas on a node with fewest replicas of all deployments.
    """

    dep_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node("node1")
    cluster_node_info_cache.add_node("node2")
    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=None,
    )

    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        dep_id, ReplicaConfig.create(lambda x: x, ray_actor_options={"num_cpus": 0})
    )
    r1_id = ReplicaID(
        unique_id="replica1",
        deployment_id=dep_id,
    )
    r2_id = ReplicaID(
        unique_id="replica2",
        deployment_id=dep_id,
    )
    r3_id = ReplicaID(
        unique_id="replica3",
        deployment_id=dep_id,
    )
    r4_id = ReplicaID(
        unique_id="replica4",
        deployment_id=dep_id,
    )
    scheduler.on_replica_running(r1_id, "node1")
    scheduler.on_replica_running(r2_id, "node1")
    scheduler.on_replica_running(r3_id, "node2")
    scheduler.on_replica_recovering(r4_id)
    deployment_to_replicas_to_stop = scheduler.schedule(
        upscales={},
        downscales={
            dep_id: DeploymentDownscaleRequest(deployment_id=dep_id, num_to_stop=1)
        },
    )
    assert len(deployment_to_replicas_to_stop) == 1
    # Prefer replica without node id
    assert deployment_to_replicas_to_stop[dep_id] == {r4_id}
    scheduler.on_replica_stopping(r4_id)

    r5_id = ReplicaID(
        unique_id="replica5",
        deployment_id=dep_id,
    )
    deployment_to_replicas_to_stop = scheduler.schedule(
        upscales={
            dep_id: [
                ReplicaSchedulingRequest(
                    replica_id=r5_id,
                    actor_def=Mock(),
                    actor_resources={"CPU": 1},
                    actor_options={},
                    actor_init_args=(),
                    on_scheduled=lambda actor_handle, placement_group: actor_handle,
                ),
            ]
        },
        downscales={},
    )
    assert not deployment_to_replicas_to_stop
    deployment_to_replicas_to_stop = scheduler.schedule(
        upscales={},
        downscales={
            dep_id: DeploymentDownscaleRequest(deployment_id=dep_id, num_to_stop=1)
        },
    )
    assert len(deployment_to_replicas_to_stop) == 1
    # Prefer replica without node id
    assert deployment_to_replicas_to_stop[dep_id] == {r5_id}
    scheduler.on_replica_stopping(r5_id)

    deployment_to_replicas_to_stop = scheduler.schedule(
        upscales={},
        downscales={
            dep_id: DeploymentDownscaleRequest(deployment_id=dep_id, num_to_stop=1)
        },
    )
    assert len(deployment_to_replicas_to_stop) == 1
    # Prefer replica on a node with fewest replicas of all deployments.
    assert deployment_to_replicas_to_stop[dep_id] == {r3_id}
    scheduler.on_replica_stopping(r3_id)

    deployment_to_replicas_to_stop = scheduler.schedule(
        upscales={},
        downscales={
            dep_id: DeploymentDownscaleRequest(deployment_id=dep_id, num_to_stop=2)
        },
    )
    assert len(deployment_to_replicas_to_stop) == 1
    assert deployment_to_replicas_to_stop[dep_id] <= {r1_id, r2_id}
    scheduler.on_replica_stopping(r1_id)
    scheduler.on_replica_stopping(r2_id)
    scheduler.on_deployment_deleted(dep_id)


def test_schedule_passes_placement_group_options():
    """Test that bundle_label_selector is passed to CreatePlacementGroupRequest."""
    cluster_node_info_cache = MockClusterNodeInfoCache()
    captured_requests = []

    def mock_create_pg(request):
        captured_requests.append(request)

        class MockPG:
            def wait(self, *args):
                return True

        return MockPG()

    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=mock_create_pg,
    )

    dep_id = DeploymentID(name="pg_options_test")
    # Use Spread policy here, but the logic is shared across policies.
    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())

    test_labels = [{"region": "us-west"}]
    # Create a request with the new options
    req = ReplicaSchedulingRequest(
        replica_id=ReplicaID("r1", dep_id),
        actor_def=MockActorClass(),
        actor_resources={"CPU": 1},
        actor_options={"name": "r1"},
        actor_init_args=(),
        on_scheduled=lambda *args, **kwargs: None,
        placement_group_bundles=[{"CPU": 1}],
        placement_group_bundle_label_selector=test_labels,
        placement_group_strategy="STRICT_PACK",
    )

    scheduler.schedule(upscales={dep_id: [req]}, downscales={})

    # Verify the PlacementGroupSchedulingRequest is created.
    assert len(captured_requests) == 1
    pg_request = captured_requests[0]

    # bundle_label_selector should be passed to request.
    assert pg_request.bundle_label_selector == test_labels


def test_schedule_pins_actor_to_bundle_0():
    """Replicas with a placement group are scheduled with placement_group_bundle_index=0."""
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=lambda request: MockPlacementGroup(request),
    )

    dep_id = DeploymentID(name="pin_test")
    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())

    captured_handles = []
    req = ReplicaSchedulingRequest(
        replica_id=ReplicaID("r1", dep_id),
        actor_def=MockActorClass(),
        actor_resources={"CPU": 1},
        actor_options={"name": "r1"},
        actor_init_args=(),
        on_scheduled=lambda handle, **kwargs: captured_handles.append(handle),
        placement_group_bundles=[{"CPU": 1, "GPU": 1}, {"CPU": 1, "GPU": 1}],
        placement_group_strategy="PACK",
    )
    scheduler.schedule(upscales={dep_id: [req]}, downscales={})

    assert len(captured_handles) == 1
    strategy = captured_handles[0]._options["scheduling_strategy"]
    assert isinstance(strategy, PlacementGroupSchedulingStrategy)
    assert strategy.placement_group_bundle_index == 0


def test_filter_nodes_by_label_selector():
    """Test _filter_nodes_by_label_selector logic used by _filter_candidate_nodes
    when bin-packing, such that label constraints are enforced for the preferred node."""

    class MockScheduler(default_impl.DeploymentScheduler):
        def __init__(self):
            pass

    scheduler = MockScheduler()

    nodes = {
        "n1": AvailableNodeResources(),
        "n2": AvailableNodeResources(),
        "n3": AvailableNodeResources(),
    }
    node_labels = {
        "n1": {"region": "us-west", "gpu": "T4", "env": "prod"},
        "n2": {"region": "us-east", "gpu": "A100", "env": "dev"},
        "n3": {"region": "me-central", "env": "staging"},  # No GPU label
    }

    # equals operator
    filtered = scheduler._filter_nodes_by_label_selector(
        nodes, {"region": "us-west"}, node_labels
    )
    assert set(filtered.keys()) == {"n1"}

    # not equals operator
    filtered = scheduler._filter_nodes_by_label_selector(
        nodes, {"region": "!us-west"}, node_labels
    )
    assert set(filtered.keys()) == {"n2", "n3"}

    # in operator
    filtered = scheduler._filter_nodes_by_label_selector(
        nodes, {"region": "in(us-west,us-east)"}, node_labels
    )
    assert set(filtered.keys()) == {"n1", "n2"}

    # !in operator
    filtered = scheduler._filter_nodes_by_label_selector(
        nodes, {"env": "!in(dev,staging)"}, node_labels
    )
    assert set(filtered.keys()) == {"n1"}

    # Missing labels treated as not a match for equality.
    filtered = scheduler._filter_nodes_by_label_selector(
        nodes, {"gpu": "A100"}, node_labels
    )
    assert set(filtered.keys()) == {"n2"}

    # Not equal should match node with missing labels.
    filtered = scheduler._filter_nodes_by_label_selector(
        nodes, {"gpu": "!T4"}, node_labels
    )
    assert set(filtered.keys()) == {"n2", "n3"}


def test_build_pack_placement_candidates():
    """Test strategy generation logic in DeploymentScheduler._build_pack_placement_candidates,
    verifying that the scheduler correctly generates a list of (resources, labels) tuples to
    attempt for scheduling."""

    # Setup scheduler with mocks
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="head_node",
        create_placement_group_fn_override=None,
    )

    # Basic Ray Actor
    req_basic = ReplicaSchedulingRequest(
        replica_id=ReplicaID("r1", DeploymentID(name="d1")),
        actor_def=MockActorClass(),
        actor_resources={"CPU": 1},
        actor_options={},
        actor_init_args=(),
        on_scheduled=Mock(),
    )
    strategies = scheduler._build_pack_placement_candidates(req_basic)
    assert len(strategies) == 1
    assert strategies[0][0] == {"CPU": 1}
    assert strategies[0][1] == []

    # Actor with label_selector and fallback_strategy
    req_fallback = ReplicaSchedulingRequest(
        replica_id=ReplicaID("r2", DeploymentID(name="d1")),
        actor_def=MockActorClass(),
        actor_resources={"CPU": 1},
        actor_options={
            "label_selector": {"region": "us-west"},
            "fallback_strategy": [{"label_selector": {"region": "us-east"}}],
        },
        actor_init_args=(),
        on_scheduled=Mock(),
    )
    strategies = scheduler._build_pack_placement_candidates(req_fallback)
    assert len(strategies) == 2

    assert strategies[0][0] == {"CPU": 1}
    assert strategies[0][1] == [{"region": "us-west"}]
    assert strategies[1][0] == {"CPU": 1}
    assert strategies[1][1] == [{"region": "us-east"}]

    # Scheduling replica with placement group PACK strategy and bundle_label_selector
    req_pack = ReplicaSchedulingRequest(
        replica_id=ReplicaID("r4", DeploymentID(name="d1")),
        actor_def=MockActorClass(),
        actor_resources={"CPU": 0.1},
        actor_options={},
        actor_init_args=(),
        on_scheduled=Mock(),
        placement_group_bundles=[{"CPU": 5}, {"CPU": 1}],
        placement_group_strategy="PACK",
        placement_group_bundle_label_selector=[
            {"accelerator-type": "H100"},
            {"accelerator-type": "A100"},
        ],
    )

    assert scheduler._build_pack_placement_candidates(req_pack) == [
        (RequestedResources({"CPU": 5}), [{"accelerator-type": "H100"}])
    ]

    # Scheduling replica with placement group STRICT_PACK strategy and bundle_label_selector
    req_pg = ReplicaSchedulingRequest(
        replica_id=ReplicaID("r3", DeploymentID(name="d1")),
        actor_def=MockActorClass(),
        actor_resources={},
        actor_options={},
        actor_init_args=(),
        on_scheduled=Mock(),
        placement_group_bundles=[{"CPU": 2}],
        placement_group_strategy="STRICT_PACK",
        placement_group_bundle_label_selector=[{"accelerator-type": "A100"}],
    )
    strategies = scheduler._build_pack_placement_candidates(req_pg)
    assert len(strategies) == 1

    assert strategies[0][0] == {"CPU": 2}
    assert strategies[0][1] == [{"accelerator-type": "A100"}]


def test_build_pack_placement_candidates_pg_fallback_error():
    """
    Test that providing placement_group_fallback_strategy raises NotImplementedError.
    """
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override="head_node",
        create_placement_group_fn_override=None,
    )

    # Create a request with placement_group_fallback_strategy defined.
    req = ReplicaSchedulingRequest(
        replica_id=ReplicaID("r1", DeploymentID(name="d1")),
        actor_def=MockActorClass(),
        actor_resources={},
        actor_options={},
        actor_init_args=(),
        on_scheduled=Mock(),
        placement_group_bundles=[{"CPU": 1}],
        placement_group_strategy="STRICT_PACK",
        # Raises NotImplementedError since not added to placement group options yet.
        placement_group_fallback_strategy=[{"label_selector": {"zone": "us-east-1a"}}],
    )

    # Verify the scheduler raises the expected error
    with pytest.raises(NotImplementedError, match="not yet supported"):
        scheduler._build_pack_placement_candidates(req)


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
class TestPackScheduling:
    def test_basic(self):
        d_id1 = DeploymentID(name="deployment1")
        d_id2 = DeploymentID(name="deployment2")
        node_id_1 = NodeID.from_random().hex()
        node_id_2 = NodeID.from_random().hex()

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node(node_id_1, {"CPU": 3})
        cluster_node_info_cache.add_node(node_id_2, {"CPU": 2})
        scheduler = default_impl.create_deployment_scheduler(
            cluster_node_info_cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=None,
        )

        scheduler.on_deployment_created(d_id1, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_created(d_id2, SpreadDeploymentSchedulingPolicy())

        scheduler.on_deployment_deployed(
            d_id1,
            ReplicaConfig.create(dummy, ray_actor_options={"num_cpus": 1}),
        )
        scheduler.on_deployment_deployed(
            d_id2,
            ReplicaConfig.create(dummy, ray_actor_options={"num_cpus": 3}),
        )

        on_scheduled_mock = Mock()
        on_scheduled_mock2 = Mock()
        scheduler.schedule(
            upscales={
                d_id1: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id=f"r{i}", deployment_id=d_id1),
                        actor_def=MockActorClass(),
                        actor_resources={"CPU": 1},
                        actor_options={},
                        actor_init_args=(),
                        on_scheduled=on_scheduled_mock,
                    )
                    for i in range(2)
                ],
                d_id2: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id="r2", deployment_id=d_id2),
                        actor_def=MockActorClass(),
                        actor_resources={"CPU": 3},
                        actor_options={},
                        actor_init_args=(),
                        on_scheduled=on_scheduled_mock2,
                    )
                ],
            },
            downscales={},
        )

        assert len(on_scheduled_mock.call_args_list) == 2
        for call in on_scheduled_mock.call_args_list:
            assert call.kwargs == {"placement_group": None}
            assert len(call.args) == 1
            scheduling_strategy = call.args[0]._options["scheduling_strategy"]
            assert isinstance(scheduling_strategy, NodeAffinitySchedulingStrategy)
            assert scheduling_strategy.node_id == node_id_2

        assert len(on_scheduled_mock2.call_args_list) == 1
        call = on_scheduled_mock2.call_args_list[0]
        assert call.kwargs == {"placement_group": None}
        assert len(call.args) == 1
        scheduling_strategy = call.args[0]._options["scheduling_strategy"]
        assert isinstance(scheduling_strategy, NodeAffinitySchedulingStrategy)
        assert scheduling_strategy.node_id == node_id_1

    def test_placement_groups(self):
        d_id1 = DeploymentID(name="deployment1")
        d_id2 = DeploymentID(name="deployment2")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("node1", {"CPU": 3})
        cluster_node_info_cache.add_node("node2", {"CPU": 2})
        scheduler = default_impl.create_deployment_scheduler(
            cluster_node_info_cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=lambda *args, **kwargs: MockPlacementGroup(  # noqa
                *args, **kwargs
            ),
        )

        _ = ray.util.placement_group
        scheduler.on_deployment_created(d_id1, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_created(d_id2, SpreadDeploymentSchedulingPolicy())

        scheduler.on_deployment_deployed(
            d_id1,
            ReplicaConfig.create(
                dummy,
                ray_actor_options={"num_cpus": 0},
                placement_group_bundles=[{"CPU": 0.5}, {"CPU": 0.5}],
                placement_group_strategy="STRICT_PACK",
            ),
        )
        scheduler.on_deployment_deployed(
            d_id2,
            ReplicaConfig.create(
                dummy,
                ray_actor_options={"num_cpus": 0},
                placement_group_bundles=[{"CPU": 0.5}, {"CPU": 2.5}],
                placement_group_strategy="STRICT_PACK",
            ),
        )

        on_scheduled_mock = Mock()
        on_scheduled_mock2 = Mock()
        scheduler.schedule(
            upscales={
                d_id1: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id=f"r{i}", deployment_id=d_id1),
                        actor_def=MockActorClass(),
                        actor_resources={"CPU": 0},
                        placement_group_bundles=[{"CPU": 0.5}, {"CPU": 0.5}],
                        placement_group_strategy="STRICT_PACK",
                        actor_options={"name": "random_replica"},
                        actor_init_args=(),
                        on_scheduled=on_scheduled_mock,
                    )
                    for i in range(2)
                ],
                d_id2: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id="r2", deployment_id=d_id2),
                        actor_def=MockActorClass(),
                        actor_resources={"CPU": 0},
                        placement_group_bundles=[{"CPU": 0.5}, {"CPU": 2.5}],
                        placement_group_strategy="STRICT_PACK",
                        actor_options={"name": "some_replica"},
                        actor_init_args=(),
                        on_scheduled=on_scheduled_mock2,
                    )
                ],
            },
            downscales={},
        )

        assert len(on_scheduled_mock.call_args_list) == 2
        for call in on_scheduled_mock.call_args_list:
            assert len(call.args) == 1
            scheduling_strategy = call.args[0]._options["scheduling_strategy"]
            assert isinstance(scheduling_strategy, PlacementGroupSchedulingStrategy)
            assert call.kwargs.get("placement_group")._soft_target_node_id == "node2"

        assert len(on_scheduled_mock2.call_args_list) == 1
        call = on_scheduled_mock2.call_args_list[0]
        assert len(call.args) == 1
        scheduling_strategy = call.args[0]._options["scheduling_strategy"]
        assert isinstance(scheduling_strategy, PlacementGroupSchedulingStrategy)
        assert call.kwargs.get("placement_group")._soft_target_node_id == "node1"

    def test_heterogeneous_resources(self):
        d_id1 = DeploymentID(name="deployment1")
        d_id2 = DeploymentID(name="deployment2")
        node_id_1 = NodeID.from_random().hex()
        node_id_2 = NodeID.from_random().hex()

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node(node_id_1, {"GPU": 4, "CPU": 6})
        cluster_node_info_cache.add_node(node_id_2, {"GPU": 10, "CPU": 2})
        scheduler = default_impl.create_deployment_scheduler(
            cluster_node_info_cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=None,
        )

        scheduler.on_deployment_created(d_id1, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_created(d_id2, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id1,
            ReplicaConfig.create(
                dummy, ray_actor_options={"num_gpus": 2, "num_cpus": 2}
            ),
        )
        scheduler.on_deployment_deployed(
            d_id2,
            ReplicaConfig.create(
                dummy, ray_actor_options={"num_gpus": 1, "num_cpus": 1}
            ),
        )

        on_scheduled_mock = Mock()
        scheduler.schedule(
            upscales={
                d_id1: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id="r0", deployment_id=d_id1),
                        actor_def=MockActorClass(),
                        actor_resources={"GPU": 2, "CPU": 2},
                        actor_options={},
                        actor_init_args=(),
                        on_scheduled=on_scheduled_mock,
                    )
                ],
                d_id2: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id=f"r{i+1}", deployment_id=d_id2),
                        actor_def=MockActorClass(),
                        actor_resources={"GPU": 1, "CPU": 1},
                        actor_options={},
                        actor_init_args=(),
                        on_scheduled=on_scheduled_mock,
                    )
                    for i in range(2)
                ],
            },
            downscales={},
        )

        # Even though scheduling on node 2 would minimize fragmentation
        # of CPU resources, we should prioritize minimizing fragmentation
        # of GPU resources first, so all 3 replicas should be scheduled
        # to node 1
        assert len(on_scheduled_mock.call_args_list) == 3
        for call in on_scheduled_mock.call_args_list:
            assert len(call.args) == 1
            scheduling_strategy = call.args[0]._options["scheduling_strategy"]
            assert isinstance(scheduling_strategy, NodeAffinitySchedulingStrategy)
            assert scheduling_strategy.node_id == node_id_1
            assert call.kwargs == {"placement_group": None}

    def test_max_replicas_per_node(self):
        """Test that at most `max_replicas_per_node` number of replicas
        are scheduled onto a node even if that node has more resources.
        """

        d_id1 = DeploymentID(name="deployment1")
        node_id_1 = NodeID.from_random().hex()
        node_id_2 = NodeID.from_random().hex()
        cluster_node_info_cache = MockClusterNodeInfoCache()
        # Should try to schedule on node1 to minimize fragmentation
        cluster_node_info_cache.add_node(node_id_1, {"CPU": 20})
        cluster_node_info_cache.add_node(node_id_2, {"CPU": 21})

        scheduler = default_impl.create_deployment_scheduler(
            cluster_node_info_cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=lambda *args, **kwargs: MockPlacementGroup(  # noqa
                *args, **kwargs
            ),
        )
        scheduler.on_deployment_created(d_id1, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id1,
            ReplicaConfig.create(
                dummy, max_replicas_per_node=4, ray_actor_options={"num_cpus": 2}
            ),
        )

        state = defaultdict(int)

        def on_scheduled(actor_handle, placement_group):
            scheduling_strategy = actor_handle._options["scheduling_strategy"]
            if isinstance(scheduling_strategy, NodeAffinitySchedulingStrategy):
                state[scheduling_strategy.node_id] += 1
            elif isinstance(scheduling_strategy, PlacementGroupSchedulingStrategy):
                state[placement_group._soft_target_node_id] += 1

        scheduler.schedule(
            upscales={
                d_id1: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(
                            unique_id=f"replica{i}", deployment_id=d_id1
                        ),
                        actor_def=MockActorClass(),
                        actor_resources={"CPU": 2},
                        max_replicas_per_node=4,
                        actor_options={"name": "random"},
                        actor_init_args=(),
                        on_scheduled=on_scheduled,
                    )
                    for i in range(5)
                ]
            },
            downscales={},
        )
        assert state[node_id_1] == 4
        assert state[node_id_2] == 1

    def test_heterogeneous_resources_with_max_replicas_per_node(self):
        d_id1 = DeploymentID(name="deployment1")
        d_id2 = DeploymentID(name="deployment2")
        max_replicas_per_node = {d_id1: 2, d_id2: 3}

        cluster_node_info_cache = MockClusterNodeInfoCache()
        node1 = NodeID.from_random().hex()
        node2 = NodeID.from_random().hex()

        cluster_node_info_cache.add_node(node1, {"GPU": 8, "CPU": 32})
        cluster_node_info_cache.add_node(node2, {"GPU": 10, "CPU": 32})
        scheduler = default_impl.create_deployment_scheduler(
            cluster_node_info_cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=None,
        )
        scheduler.on_deployment_created(d_id1, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_created(d_id2, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id1,
            ReplicaConfig.create(
                dummy,
                max_replicas_per_node=max_replicas_per_node[d_id1],
                ray_actor_options={"num_gpus": 2, "num_cpus": 1},
            ),
        )
        scheduler.on_deployment_deployed(
            d_id2,
            ReplicaConfig.create(
                dummy,
                max_replicas_per_node=max_replicas_per_node[d_id2],
                ray_actor_options={"num_gpus": 2, "num_cpus": 1},
            ),
        )

        state = defaultdict(list)

        def on_scheduled(actor_handle, *args, **kwargs):
            scheduling_strategy = actor_handle._options["scheduling_strategy"]
            assert isinstance(scheduling_strategy, NodeAffinitySchedulingStrategy)
            state[scheduling_strategy.node_id].append(
                actor_handle._options["deployment"]
            )

        # Schedule one d1 and one d2
        scheduler.schedule(
            upscales={
                d_id1: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id="replica0", deployment_id=d_id1),
                        actor_def=MockActorClass(),
                        actor_resources={"GPU": 2},
                        max_replicas_per_node=max_replicas_per_node[d_id1],
                        actor_options={"name": "random", "deployment": d_id1},
                        actor_init_args=(),
                        on_scheduled=on_scheduled,
                    ),
                ],
                d_id2: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id="replica1", deployment_id=d_id2),
                        actor_def=MockActorClass(),
                        actor_resources={"GPU": 2},
                        max_replicas_per_node=max_replicas_per_node[d_id2],
                        actor_options={"name": "random", "deployment": d_id2},
                        actor_init_args=(),
                        on_scheduled=on_scheduled,
                    )
                ],
            },
            downscales={},
        )
        assert state[node1].count(d_id1) == 1
        assert state[node1].count(d_id2) == 1
        assert len(state[node2]) == 0

        # Schedule two more d1
        scheduler.schedule(
            upscales={
                d_id1: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(
                            unique_id=f"replica{i+2}", deployment_id=d_id1
                        ),
                        actor_def=MockActorClass(),
                        actor_resources={"GPU": 2},
                        max_replicas_per_node=max_replicas_per_node[d_id1],
                        actor_options={"name": "random", "deployment": d_id1},
                        actor_init_args=(),
                        on_scheduled=on_scheduled,
                    )
                    for i in range(2)
                ],
            },
            downscales={},
        )
        # 2 d1 + 1 d2 on node1
        assert state[node1].count(d_id1) == 2
        assert state[node1].count(d_id2) == 1

        # 1 d1 on node2 because of max_replicas_per_node=2 (otherwise node1 could have fit both new d1 replicas)
        assert state[node2].count(d_id1) == 1
        assert state[node2].count(d_id2) == 0

    def test_custom_resources(self):
        d_id = DeploymentID(name="deployment1")
        node_id_1 = NodeID.from_random().hex()
        node_id_2 = NodeID.from_random().hex()
        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node(node_id_1, {"CPU": 3})
        cluster_node_info_cache.add_node(node_id_2, {"CPU": 100, "customA": 1})

        scheduler = default_impl.create_deployment_scheduler(
            cluster_node_info_cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=lambda *args, **kwargs: MockPlacementGroup(  # noqa
                *args, **kwargs
            ),
        )
        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id,
            ReplicaConfig.create(
                dummy, ray_actor_options={"num_cpus": 2, "resources": {"customA": 0.1}}
            ),
        )

        # Despite trying to schedule on node that minimizes fragmentation,
        # should respect custom resources and schedule onto node2
        def on_scheduled(actor_handle, placement_group):
            scheduling_strategy = actor_handle._options["scheduling_strategy"]
            assert isinstance(scheduling_strategy, NodeAffinitySchedulingStrategy)
            assert scheduling_strategy.node_id == node_id_2

        scheduler.schedule(
            upscales={
                d_id: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id="r0", deployment_id=d_id),
                        actor_def=MockActorClass(),
                        actor_resources={"CPU": 2, "customA": 0.1},
                        actor_options={"name": "random"},
                        actor_init_args=(),
                        on_scheduled=on_scheduled,
                    )
                ]
            },
            downscales={},
        )

    def test_actor_creation_failure_does_not_decrement_resources(self):
        """When actor creation fails for a replica, available resources
        should not be decremented so subsequent replicas in the same
        scheduling batch can still use that node.
        """

        d_id = DeploymentID(name="deployment1")
        node_id = NodeID.from_random().hex()

        cluster_node_info_cache = MockClusterNodeInfoCache()
        # Node has exactly 1 CPU — enough for one 1-CPU replica.
        cluster_node_info_cache.add_node(node_id, {"CPU": 1})

        scheduler = default_impl.create_deployment_scheduler(
            cluster_node_info_cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=None,
        )
        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id,
            ReplicaConfig.create(dummy, ray_actor_options={"num_cpus": 1}),
        )

        # Create a mock actor class whose .options().remote() raises on the
        # first call (simulating actor creation failure) but succeeds after.
        call_count = 0

        class FailOnceMockActorClass(MockActorClass):
            def remote(self, *args):
                nonlocal call_count
                call_count += 1
                if call_count == 1:
                    raise RuntimeError("Simulated actor creation failure")
                return super().remote(*args)

        on_scheduled_mock = Mock()
        r0_id = ReplicaID(unique_id="r0", deployment_id=d_id)
        r1_id = ReplicaID(unique_id="r1", deployment_id=d_id)

        req0 = ReplicaSchedulingRequest(
            replica_id=r0_id,
            actor_def=FailOnceMockActorClass(),
            actor_resources={"CPU": 1},
            actor_options={},
            actor_init_args=(),
            on_scheduled=on_scheduled_mock,
        )
        req1 = ReplicaSchedulingRequest(
            replica_id=r1_id,
            actor_def=MockActorClass(),
            actor_resources={"CPU": 1},
            actor_options={},
            actor_init_args=(),
            on_scheduled=on_scheduled_mock,
        )

        scheduler.schedule(
            upscales={d_id: [req0, req1]},
            downscales={},
        )

        # The first replica should have failed.
        assert req0.status == ReplicaSchedulingRequestStatus.ACTOR_CREATION_FAILED

        # The second replica should have succeeded and been scheduled to the
        # node.
        assert req1.status == ReplicaSchedulingRequestStatus.SUCCEEDED
        assert on_scheduled_mock.call_count == 1
        call = on_scheduled_mock.call_args_list[0]
        scheduling_strategy = call.args[0]._options["scheduling_strategy"]
        assert isinstance(scheduling_strategy, NodeAffinitySchedulingStrategy)
        assert scheduling_strategy.node_id == node_id

    def test_pg_creation_failure_does_not_decrement_resources(self):
        """When placement group creation fails for a replica, available
        resources should not be decremented so subsequent replicas in the
        same scheduling batch can still use that node.
        """

        d_id = DeploymentID(name="deployment1")
        node_id = NodeID.from_random().hex()

        cluster_node_info_cache = MockClusterNodeInfoCache()
        # Node has exactly 1 CPU — enough for one replica with 1-CPU PG.
        cluster_node_info_cache.add_node(node_id, {"CPU": 1})

        call_count = 0

        def fail_once_create_pg(request):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise RuntimeError("Simulated PG creation failure")
            return MockPlacementGroup(request)

        scheduler = default_impl.create_deployment_scheduler(
            cluster_node_info_cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=fail_once_create_pg,
        )
        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id,
            ReplicaConfig.create(
                dummy,
                ray_actor_options={"num_cpus": 0},
                placement_group_bundles=[{"CPU": 1}],
                placement_group_strategy="STRICT_PACK",
            ),
        )

        on_scheduled_mock = Mock()
        r0_id = ReplicaID(unique_id="r0", deployment_id=d_id)
        r1_id = ReplicaID(unique_id="r1", deployment_id=d_id)

        req0 = ReplicaSchedulingRequest(
            replica_id=r0_id,
            actor_def=MockActorClass(),
            actor_resources={"CPU": 0},
            placement_group_bundles=[{"CPU": 1}],
            placement_group_strategy="STRICT_PACK",
            actor_options={"name": "r0"},
            actor_init_args=(),
            on_scheduled=on_scheduled_mock,
        )
        req1 = ReplicaSchedulingRequest(
            replica_id=r1_id,
            actor_def=MockActorClass(),
            actor_resources={"CPU": 0},
            placement_group_bundles=[{"CPU": 1}],
            placement_group_strategy="STRICT_PACK",
            actor_options={"name": "r1"},
            actor_init_args=(),
            on_scheduled=on_scheduled_mock,
        )

        scheduler.schedule(
            upscales={d_id: [req0, req1]},
            downscales={},
        )

        # The first replica should have failed at PG creation.
        assert (
            req0.status
            == ReplicaSchedulingRequestStatus.PLACEMENT_GROUP_CREATION_FAILED
        )

        # The second replica should still succeed.
        assert req1.status == ReplicaSchedulingRequestStatus.SUCCEEDED
        assert on_scheduled_mock.call_count == 1
        call = on_scheduled_mock.call_args_list[0]
        scheduling_strategy = call.args[0]._options["scheduling_strategy"]
        assert isinstance(scheduling_strategy, PlacementGroupSchedulingStrategy)

    def test_pack_prefers_newly_non_idle_node(self):
        """After scheduling a replica to a previously idle node, subsequent
        replicas in the same batch should prefer that node (now non-idle)
        over other idle nodes, even if the idle node is a tighter fit.

        Regression test: without updating node_to_running_replicas after
        each scheduling, the PACK scheduler would treat all initially-idle
        nodes as idle for the entire batch, falling through to pure
        best-fit and potentially spreading replicas across nodes.
        """

        d_id1 = DeploymentID(name="deployment1")
        d_id2 = DeploymentID(name="deployment2")
        node_id_1 = NodeID.from_random().hex()
        node_id_2 = NodeID.from_random().hex()

        cluster_node_info_cache = MockClusterNodeInfoCache()
        # Node 1 has GPU + CPU; node 2 has only CPU.
        # After the GPU replica is placed on node 1, node 2 would be
        # a tighter best-fit for a CPU-only replica (2 CPU remaining
        # vs 4 CPU on node 1). But PACK should prefer node 1 because
        # it is now non-idle.
        cluster_node_info_cache.add_node(node_id_1, {"GPU": 1, "CPU": 4})
        cluster_node_info_cache.add_node(node_id_2, {"CPU": 2})

        scheduler = default_impl.create_deployment_scheduler(
            cluster_node_info_cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=None,
        )

        scheduler.on_deployment_created(d_id1, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_created(d_id2, SpreadDeploymentSchedulingPolicy())

        scheduler.on_deployment_deployed(
            d_id1,
            ReplicaConfig.create(
                dummy, ray_actor_options={"num_gpus": 1, "num_cpus": 0}
            ),
        )
        scheduler.on_deployment_deployed(
            d_id2,
            ReplicaConfig.create(dummy, ray_actor_options={"num_cpus": 1}),
        )

        on_scheduled_mock1 = Mock()
        on_scheduled_mock2 = Mock()
        scheduler.schedule(
            upscales={
                d_id1: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id="r0", deployment_id=d_id1),
                        actor_def=MockActorClass(),
                        actor_resources={"GPU": 1},
                        actor_options={},
                        actor_init_args=(),
                        on_scheduled=on_scheduled_mock1,
                    )
                ],
                d_id2: [
                    ReplicaSchedulingRequest(
                        replica_id=ReplicaID(unique_id="r1", deployment_id=d_id2),
                        actor_def=MockActorClass(),
                        actor_resources={"CPU": 1},
                        actor_options={},
                        actor_init_args=(),
                        on_scheduled=on_scheduled_mock2,
                    )
                ],
            },
            downscales={},
        )

        # The GPU replica must go to node 1 (only node with GPU).
        assert len(on_scheduled_mock1.call_args_list) == 1
        call1 = on_scheduled_mock1.call_args_list[0]
        strategy1 = call1.args[0]._options["scheduling_strategy"]
        assert isinstance(strategy1, NodeAffinitySchedulingStrategy)
        assert strategy1.node_id == node_id_1
        assert call1.kwargs == {"placement_group": None}

        # The CPU replica should also go to node 1 (now non-idle) rather
        # than node 2 (idle but tighter fit). The PACK scheduler prefers
        # non-idle nodes to consolidate replicas onto fewer nodes.
        assert len(on_scheduled_mock2.call_args_list) == 1
        call2 = on_scheduled_mock2.call_args_list[0]
        strategy2 = call2.args[0]._options["scheduling_strategy"]
        assert isinstance(strategy2, NodeAffinitySchedulingStrategy)
        assert strategy2.node_id == node_id_1
        assert call2.kwargs == {"placement_group": None}


class TestScheduleGangPlacementGroups:
    def test_schedule_gang_placement_groups(self, mock_deployment_state_manager):
        """Creates gangs successfully and verifies placement requests include expected bundles and strategy."""
        captured_requests = []
        gang_size = 2
        num_gangs = 2
        num_replicas_to_add = gang_size * num_gangs
        replica_resource_dict = {"CPU": 2.0, "GPU": 1.0}
        gang_strategy = "SPREAD"

        def create_pg_fn(request: CreatePlacementGroupRequest, *args, **kwargs):
            captured_requests.append(request)
            return Mock()

        create_dsm, _, _, _ = mock_deployment_state_manager
        dsm: DeploymentStateManager = create_dsm(
            create_placement_group_fn_override=create_pg_fn,
        )
        scheduler = dsm._deployment_scheduler
        deployment_id = DeploymentID(name="d1", app_name="app1")
        gang_request = GangPlacementGroupRequest(
            deployment_id,
            gang_size,
            gang_strategy,
            num_replicas_to_add,
            replica_resource_dict=replica_resource_dict,
        )

        result = scheduler.schedule_gang_placement_groups({deployment_id: gang_request})

        assert deployment_id in result
        reservation = result[deployment_id]
        assert reservation.success
        assert len(reservation.gang_pgs) == num_gangs
        assert len(captured_requests) == num_gangs
        for req in captured_requests:
            assert isinstance(req, CreatePlacementGroupRequest)
            assert req.bundles == [replica_resource_dict] * gang_size
            assert req.strategy == gang_strategy

        assert len(reservation.gang_ids) == num_gangs
        assert len(reservation.gang_pg_names) == num_gangs
        assert len(set(reservation.gang_ids)) == num_gangs
        for pg_name in reservation.gang_pg_names:
            assert pg_name.startswith(GANG_PG_NAME_PREFIX)

    def test_schedule_gang_placement_groups_invalid_gang_size(
        self, mock_deployment_state_manager
    ):
        """Returns failure when desired replicas cannot be evenly divided by gang size."""
        gang_size = 3
        num_replicas_to_add = 4
        create_pg_fn = Mock()
        create_dsm, _, _, _ = mock_deployment_state_manager
        dsm: DeploymentStateManager = create_dsm(
            create_placement_group_fn_override=create_pg_fn,
        )
        scheduler = dsm._deployment_scheduler
        deployment_id = DeploymentID(name="d2", app_name="app2")
        gang_request = GangPlacementGroupRequest(
            deployment_id,
            gang_size,
            "STRICT_PACK",
            num_replicas_to_add,
            {"CPU": 1.0},
        )

        result = scheduler.schedule_gang_placement_groups({deployment_id: gang_request})

        assert not result[deployment_id].success
        assert "not divisible by gang_size" in result[deployment_id].error_message
        create_pg_fn.assert_not_called()

    def test_schedule_gang_placement_groups_all_pg_creation_failures(
        self, mock_deployment_state_manager
    ):
        """Reports failure when every gang placement group creation attempt raises exceptions."""
        gang_size = 2
        num_gangs = 2
        num_replicas_to_add = gang_size * num_gangs

        def create_pg_fn(request: CreatePlacementGroupRequest, *args, **kwargs):
            raise RuntimeError("simulated placement group creation failure")

        create_dsm, _, _, _ = mock_deployment_state_manager
        dsm: DeploymentStateManager = create_dsm(
            create_placement_group_fn_override=create_pg_fn,
        )
        scheduler = dsm._deployment_scheduler
        deployment_id = DeploymentID(name="d3", app_name="app3")
        gang_request = GangPlacementGroupRequest(
            deployment_id,
            gang_size,
            "STRICT_PACK",
            num_replicas_to_add,
            {"CPU": 1.0},
        )

        result = scheduler.schedule_gang_placement_groups({deployment_id: gang_request})

        assert not result[deployment_id].success
        assert (
            "Failed to create any gang placement groups"
            in result[deployment_id].error_message
        )

    def test_schedule_gang_placement_groups_partial_pg_creation_failures(
        self, mock_deployment_state_manager
    ):
        """Keeps successful gang reservations when only a subset of placement groups fail."""
        gang_size = 2
        num_gangs = 2
        num_replicas_to_add = gang_size * num_gangs
        failed_gangs = 1
        num_calls = 0

        def create_pg_fn(request: CreatePlacementGroupRequest, *args, **kwargs):
            nonlocal num_calls
            num_calls += 1
            if num_calls == 1:
                raise RuntimeError("fail first gang only")
            return Mock()

        create_dsm, _, _, _ = mock_deployment_state_manager
        dsm: DeploymentStateManager = create_dsm(
            create_placement_group_fn_override=create_pg_fn,
        )
        scheduler = dsm._deployment_scheduler
        deployment_id = DeploymentID(name="d4", app_name="app4")
        gang_request = GangPlacementGroupRequest(
            deployment_id,
            gang_size,
            "STRICT_PACK",
            num_replicas_to_add,
            {"CPU": 1.0},
        )

        result = scheduler.schedule_gang_placement_groups({deployment_id: gang_request})

        assert result[deployment_id].success
        assert len(result[deployment_id].gang_pgs) == num_gangs - failed_gangs

    def test_schedule_gang_placement_groups_with_per_replica_bundles(
        self, mock_deployment_state_manager
    ):
        """Flattens per-replica bundles and propagates label selectors and fallback strategies correctly."""
        captured_requests = []
        gang_size = 2
        num_gangs = 4
        num_replicas_to_add = num_gangs * gang_size

        def create_pg_fn(request: CreatePlacementGroupRequest, *args, **kwargs):
            captured_requests.append(request)
            return Mock()

        create_dsm, _, _, _ = mock_deployment_state_manager
        dsm: DeploymentStateManager = create_dsm(
            create_placement_group_fn_override=create_pg_fn,
        )
        scheduler = dsm._deployment_scheduler
        deployment_id = DeploymentID(name="d5", app_name="app5")
        per_replica_bundles = [{"GPU": 1.0, "CPU": 1.0}, {"CPU": 1.0}]
        per_replica_label_selector = [{"gpu": "a100"}, {"zone": "z1"}]
        per_replica_fallback = [{"allow_soft": True}, {"allow_soft": False}]
        gang_request = GangPlacementGroupRequest(
            deployment_id,
            gang_size,
            "STRICT_PACK",
            num_replicas_to_add,
            replica_resource_dict={"CPU": 1.0},
            replica_placement_group_bundles=per_replica_bundles,
            replica_pg_bundle_label_selector=per_replica_label_selector,
            replica_pg_fallback_strategy=per_replica_fallback,
        )

        result = scheduler.schedule_gang_placement_groups({deployment_id: gang_request})

        assert result[deployment_id].success
        assert len(captured_requests) == num_gangs
        expected_bundles = per_replica_bundles * gang_size
        expected_label_selector = per_replica_label_selector * gang_size
        expected_fallback = per_replica_fallback * gang_size
        for req in captured_requests:
            assert req.bundles == expected_bundles
            assert req.bundle_label_selector == expected_label_selector
            assert req.fallback_strategy == expected_fallback

    def test_schedule_gang_placement_groups_without_per_replica_bundles_uses_resource_dict(
        self, mock_deployment_state_manager
    ):
        """Uses replica resource dict for each gang bundle without optional selectors."""
        captured_requests = []
        gang_size = 3
        num_gangs = 2
        num_replicas_to_add = gang_size * num_gangs
        replica_resource_dict = {"CPU": 2.0, "GPU": 0.5}

        def create_pg_fn(request: CreatePlacementGroupRequest, *args, **kwargs):
            captured_requests.append(request)
            return Mock()

        create_dsm, _, _, _ = mock_deployment_state_manager
        dsm: DeploymentStateManager = create_dsm(
            create_placement_group_fn_override=create_pg_fn,
        )
        scheduler = dsm._deployment_scheduler
        deployment_id = DeploymentID(name="d6", app_name="app6")
        gang_request = GangPlacementGroupRequest(
            deployment_id,
            gang_size,
            "STRICT_PACK",
            num_replicas_to_add,
            replica_resource_dict=replica_resource_dict,
        )

        result = scheduler.schedule_gang_placement_groups({deployment_id: gang_request})

        assert result[deployment_id].success
        assert len(captured_requests) == num_gangs
        for req in captured_requests:
            assert req.bundles == [replica_resource_dict] * gang_size
            assert req.bundle_label_selector is None
            assert req.fallback_strategy is None

    def test_schedule_gang_placement_groups_multiple_deployments(
        self, mock_deployment_state_manager
    ):
        """Schedules gang placement groups for multiple deployments and returns independent results."""
        create_pg_fn = Mock(return_value=Mock())
        gang_size_1 = 2
        num_gangs_1 = 2
        num_replicas_to_add_1 = gang_size_1 * num_gangs_1
        gang_size_2 = 3
        num_gangs_2 = 2
        num_replicas_to_add_2 = gang_size_2 * num_gangs_2
        create_dsm, _, _, _ = mock_deployment_state_manager
        dsm: DeploymentStateManager = create_dsm(
            create_placement_group_fn_override=create_pg_fn,
        )
        scheduler = dsm._deployment_scheduler
        deployment_id_1 = DeploymentID(name="d7", app_name="app7")
        deployment_id_2 = DeploymentID(name="d8", app_name="app8")
        gang_requests = {
            deployment_id_1: GangPlacementGroupRequest(
                deployment_id_1,
                gang_size_1,
                "STRICT_PACK",
                num_replicas_to_add_1,
                {"CPU": 1.0},
            ),
            deployment_id_2: GangPlacementGroupRequest(
                deployment_id_2,
                gang_size_2,
                "STRICT_PACK",
                num_replicas_to_add_2,
                {"CPU": 1.0},
            ),
        }

        result = scheduler.schedule_gang_placement_groups(gang_requests)

        assert set(result.keys()) == {deployment_id_1, deployment_id_2}
        assert result[deployment_id_1].success
        assert result[deployment_id_2].success
        assert len(result[deployment_id_1].gang_pgs) == num_gangs_1
        assert len(result[deployment_id_2].gang_pgs) == num_gangs_2
        assert create_pg_fn.call_count == num_gangs_1 + num_gangs_2


class FakeProbe:
    def __init__(self, deployment_id, resources, label_selector):
        self.deployment_id = deployment_id
        self.resources = resources
        self.label_selector = label_selector
        self.node = None
        self.killed = False
        self.is_dead = False

    def landed_node(self):
        return self.node

    def dead(self):
        return self.is_dead

    def kill(self):
        self.killed = True


def _compaction_scheduler(cluster_node_info_cache, head_node_id="fake-head-node-id"):
    scheduler = default_impl.create_deployment_scheduler(
        cluster_node_info_cache,
        head_node_id_override=head_node_id,
        create_placement_group_fn_override=None,
    )
    scheduler._create_domain_probe_fn = FakeProbe
    return scheduler


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
class TestActiveCompaction:
    def test_basic(self):
        d_id1 = DeploymentID(name="deployment1")
        d_id2 = DeploymentID(name="deployment2")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("node1", {"GPU": 4, "CPU": 8})
        cluster_node_info_cache.add_node("node2", {"GPU": 10, "CPU": 2})
        scheduler = _compaction_scheduler(cluster_node_info_cache)

        scheduler.on_deployment_created(d_id1, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_created(d_id2, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id1, rconfig(ray_actor_options={"num_gpus": 1, "num_cpus": 2})
        )
        scheduler.on_deployment_deployed(
            d_id2, rconfig(ray_actor_options={"num_gpus": 1, "num_cpus": 1})
        )

        for i in range(3):
            scheduler.on_replica_running(ReplicaID(f"replica{i}", d_id1), "node1")
        scheduler.on_replica_running(ReplicaID("replica4", d_id2), "node2")

        node, deadline = scheduler.get_node_to_compact(allow_new_compaction=True)
        assert node == "node2"
        assert deadline == float("inf")
        node, deadline = scheduler.get_node_to_compact(allow_new_compaction=False)
        assert node == "node2"
        assert deadline == float("inf")

    def test_no_compaction_opportunity(self):
        d_id1 = DeploymentID(name="deployment1")
        d_id2 = DeploymentID(name="deployment2")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("node1", {"GPU": 4, "CPU": 8})
        cluster_node_info_cache.add_node("node2", {"GPU": 10, "CPU": 2})
        scheduler = _compaction_scheduler(cluster_node_info_cache)

        scheduler.on_deployment_created(d_id1, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_created(d_id2, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id1, rconfig(ray_actor_options={"num_gpus": 1, "num_cpus": 2})
        )
        scheduler.on_deployment_deployed(
            d_id2, rconfig(ray_actor_options={"num_gpus": 2, "num_cpus": 1})
        )

        scheduler.on_replica_running(ReplicaID("replica0", d_id1), "node1")
        scheduler.on_replica_running(ReplicaID("replica1", d_id1), "node1")
        scheduler.on_replica_running(ReplicaID("replica2", d_id1), "node1")
        scheduler.on_replica_running(ReplicaID("replica3", d_id2), "node2")

        assert scheduler.get_node_to_compact(allow_new_compaction=True) is None

        # Control: give node1 the room node2's replica needs and node2 is
        # compacted, so the None above is the fit check and not inaction.
        roomy = MockClusterNodeInfoCache()
        roomy.add_node("node1", {"GPU": 8, "CPU": 8})
        roomy.add_node("node2", {"GPU": 10, "CPU": 2})
        other = _compaction_scheduler(roomy)
        other.on_deployment_created(d_id1, SpreadDeploymentSchedulingPolicy())
        other.on_deployment_created(d_id2, SpreadDeploymentSchedulingPolicy())
        other.on_deployment_deployed(
            d_id1, rconfig(ray_actor_options={"num_gpus": 1, "num_cpus": 2})
        )
        other.on_deployment_deployed(
            d_id2, rconfig(ray_actor_options={"num_gpus": 2, "num_cpus": 1})
        )
        other.on_replica_running(ReplicaID("replica0", d_id1), "node1")
        other.on_replica_running(ReplicaID("replica3", d_id2), "node2")
        assert other.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

    def test_idle_nodes(self):
        d_id = DeploymentID(name="deployment1")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("node1", {"CPU": 3})
        cluster_node_info_cache.add_node("node2", {"CPU": 3})
        scheduler = _compaction_scheduler(cluster_node_info_cache)

        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 1})
        )

        scheduler.on_replica_running(ReplicaID("replica0", d_id), "node1")
        assert scheduler.get_node_to_compact(allow_new_compaction=True) is None

        # Control: with node2 non idle, node1 is compacted, so the None above is
        # the idle node rule and not inaction. node1 is the larger of the two so
        # the winner does not depend on which node is scanned first.
        roomy = MockClusterNodeInfoCache()
        roomy.add_node("node1", {"CPU": 4})
        roomy.add_node("node2", {"CPU": 3})
        other = _compaction_scheduler(roomy)
        other.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        other.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))
        other.on_replica_running(ReplicaID("replica0", d_id), "node1")
        other.on_replica_running(ReplicaID("replica1", d_id), "node2")
        assert other.get_node_to_compact(allow_new_compaction=True)[0] == "node1"

    def test_compaction_completes(self):
        d_id = DeploymentID(name="deployment1")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("node1", {"CPU": 3})
        cluster_node_info_cache.add_node("node2", {"CPU": 2})
        scheduler = _compaction_scheduler(cluster_node_info_cache)

        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 1})
        )

        scheduler.on_replica_running(ReplicaID("replica0", d_id), "node1")
        scheduler.on_replica_running(ReplicaID("replica1", d_id), "node1")
        scheduler.on_replica_running(ReplicaID("replica2", d_id), "node2")
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"
        assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"

        scheduler.on_replica_running(ReplicaID("replica3", d_id), "node1")
        scheduler.on_replica_stopping(ReplicaID("replica2", d_id))

        # Every replica has been told to stop, but the node is still active,
        # so the compaction holds until the autoscaler drains it.
        assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"
        assert scheduler._num_succeeded_compactions == 0

        cluster_node_info_cache.draining_nodes["node2"] = 10**9
        assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
        assert scheduler._compacting_node is None
        assert scheduler._num_succeeded_compactions == 1
        assert scheduler._num_consecutive_failed_compactions == 0

    def test_compaction_holds_node_until_it_drains(self):
        """An upscale during the drain wait packs elsewhere, not onto the target."""
        d_id = DeploymentID(name="deployment1")

        node1 = NodeID.from_random().hex()
        node2 = NodeID.from_random().hex()
        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node(node1, {"CPU": 4})
        cluster_node_info_cache.add_node(node2, {"CPU": 2})
        scheduler = _compaction_scheduler(cluster_node_info_cache)

        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 1})
        )

        scheduler.on_replica_running(ReplicaID("replica0", d_id), node1)
        scheduler.on_replica_running(ReplicaID("replica1", d_id), node1)
        scheduler.on_replica_running(ReplicaID("replica2", d_id), node2)
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == node2

        scheduler.on_replica_running(ReplicaID("replica3", d_id), node1)
        scheduler.on_replica_stopping(ReplicaID("replica2", d_id))
        assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == node2

        # node2 is empty and idle, but still the compaction target.
        on_scheduled_mock = Mock()
        replica_id = ReplicaID("replica4", d_id)
        request = _replica_request(replica_id, on_scheduled_mock)
        scheduler._pending_replicas[d_id][replica_id] = request
        assert _pack(scheduler, cluster_node_info_cache, request) == node1
        strategy = on_scheduled_mock.call_args.args[0]._options["scheduling_strategy"]
        assert isinstance(strategy, NodeAffinitySchedulingStrategy)
        assert strategy.node_id == node1
        assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == node2

        cluster_node_info_cache.alive_node_ids.discard(node2)
        assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
        assert scheduler._num_succeeded_compactions == 1

    def test_upscale_onto_emptied_node_cancels_compaction(self):
        """A replica that fits only on the emptied target is a failure, not a success."""
        d_id = DeploymentID(name="deployment1")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("node1", {"CPU": 3})
        cluster_node_info_cache.add_node("node2", {"CPU": 2})
        scheduler = _compaction_scheduler(cluster_node_info_cache)

        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 1})
        )

        scheduler.on_replica_running(ReplicaID("replica0", d_id), "node1")
        scheduler.on_replica_running(ReplicaID("replica1", d_id), "node1")
        scheduler.on_replica_running(ReplicaID("replica2", d_id), "node2")
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

        scheduler.on_replica_running(ReplicaID("replica3", d_id), "node1")
        scheduler.on_replica_stopping(ReplicaID("replica2", d_id))
        assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"

        # node1 is full, so the only room is on the node being held for drain.
        on_scheduled_mock = Mock()
        replica_id = ReplicaID("replica4", d_id)
        request = _replica_request(replica_id, on_scheduled_mock)
        scheduler._pending_replicas[d_id][replica_id] = request
        assert _pack(scheduler, cluster_node_info_cache, request) is None
        on_scheduled_mock.assert_not_called()
        assert scheduler._compacting_node is None
        assert scheduler._num_succeeded_compactions == 0
        assert scheduler._num_consecutive_failed_compactions == 1

    def test_compaction_times_out_waiting_for_drain(self):
        timer = MockTimer()
        with mock.patch("time.time", new=timer.time):
            d_id = DeploymentID(name="deployment1")

            cluster_node_info_cache = MockClusterNodeInfoCache()
            cluster_node_info_cache.add_node("node1", {"CPU": 3})
            cluster_node_info_cache.add_node("node2", {"CPU": 2})
            scheduler = _compaction_scheduler(cluster_node_info_cache)

            scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
            scheduler.on_deployment_deployed(
                d_id, rconfig(ray_actor_options={"num_cpus": 1})
            )

            scheduler.on_replica_running(ReplicaID("replica0", d_id), "node1")
            scheduler.on_replica_running(ReplicaID("replica1", d_id), "node1")
            scheduler.on_replica_running(ReplicaID("replica2", d_id), "node2")
            assert (
                scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"
            )

            scheduler.on_replica_running(ReplicaID("replica3", d_id), "node1")
            scheduler.on_replica_stopping(ReplicaID("replica2", d_id))
            timer.advance(1000)
            assert (
                scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"
            )

            # The autoscaler never drains the node, so the timeout still applies.
            timer.advance(RAY_SERVE_COMPACTION_TIMEOUT_S)
            assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
            assert scheduler._compacting_node is None
            assert scheduler._num_succeeded_compactions == 0
            assert scheduler._num_consecutive_failed_compactions == 1

    def test_compaction_dropped_when_target_node_dies(self):
        d_id = DeploymentID(name="deployment1")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("node1", {"CPU": 3})
        cluster_node_info_cache.add_node("node2", {"CPU": 2})
        scheduler = _compaction_scheduler(cluster_node_info_cache)

        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 1})
        )

        scheduler.on_replica_running(ReplicaID("replica0", d_id), "node1")
        scheduler.on_replica_running(ReplicaID("replica1", d_id), "node1")
        scheduler.on_replica_running(ReplicaID("replica2", d_id), "node2")
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

        # The node goes away with its replica. That's neither a success nor a
        # failure, so nothing is counted and no backoff starts.
        cluster_node_info_cache.alive_node_ids.discard("node2")
        scheduler.on_replica_stopping(ReplicaID("replica2", d_id))
        assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
        assert scheduler._compacting_node is None
        assert scheduler._num_succeeded_compactions == 0
        assert scheduler._num_consecutive_failed_compactions == 0
        assert scheduler._next_allowed_compaction_timestamp_s == 0

    def test_compaction_cancelled(self):
        d_id = DeploymentID(name="deployment1")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("node1", {"CPU": 3})
        cluster_node_info_cache.add_node("node2", {"CPU": 2})
        scheduler = _compaction_scheduler(cluster_node_info_cache)

        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 1})
        )

        scheduler.on_replica_running(ReplicaID("replica0", d_id), "node1")
        scheduler.on_replica_running(ReplicaID("replica1", d_id), "node1")
        scheduler.on_replica_running(ReplicaID("replica2", d_id), "node2")
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"
        assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"

        scheduler.on_replica_running(ReplicaID("replica3", d_id), "node2")
        assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
        assert scheduler._compacting_node is None

    def test_compaction_timeout(self):
        timer = MockTimer()
        with mock.patch("time.time", new=timer.time):
            d_id = DeploymentID(name="deployment1")

            cluster_node_info_cache = MockClusterNodeInfoCache()
            cluster_node_info_cache.add_node("node1", {"CPU": 3})
            cluster_node_info_cache.add_node("node2", {"CPU": 2})
            scheduler = _compaction_scheduler(cluster_node_info_cache)

            scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
            scheduler.on_deployment_deployed(
                d_id, rconfig(ray_actor_options={"num_cpus": 1})
            )

            scheduler.on_replica_running(ReplicaID("replica0", d_id), "node1")
            scheduler.on_replica_running(ReplicaID("replica1", d_id), "node1")
            scheduler.on_replica_running(ReplicaID("replica2", d_id), "node2")
            assert (
                scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"
            )
            assert (
                scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"
            )

            timer.advance(100)
            for _ in range(10):
                assert (
                    scheduler.get_node_to_compact(allow_new_compaction=False)[0]
                    == "node2"
                )
            timer.advance(1000)
            for _ in range(10):
                assert (
                    scheduler.get_node_to_compact(allow_new_compaction=False)[0]
                    == "node2"
                )

            timer.advance(10000)
            assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
            assert scheduler._compacting_node is None

    def test_exponential_backoff_cancellation(self):
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            d_id = DeploymentID(name="deployment1")

            cluster_node_info_cache = MockClusterNodeInfoCache()
            cluster_node_info_cache.add_node("node1", {"CPU": 3})
            cluster_node_info_cache.add_node("node2", {"CPU": 2})
            scheduler = _compaction_scheduler(cluster_node_info_cache)

            scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
            scheduler.on_deployment_deployed(
                d_id, rconfig(ray_actor_options={"num_cpus": 1})
            )

            scheduler.on_replica_running(ReplicaID("r0", d_id), "node1")
            scheduler.on_replica_running(ReplicaID("r1", d_id), "node1")
            scheduler.on_replica_running(ReplicaID("r2", d_id), "node2")
            assert (
                scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"
            )

            for i in range(5):
                scheduler.on_replica_running(ReplicaID("r3", d_id), "node2")
                assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
                scheduler.on_replica_stopping(ReplicaID("r3", d_id))

                expected_backoff = 2 ** (i + 1)
                timer.advance(expected_backoff / 2)
                assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
                timer.advance(expected_backoff / 2)
                assert (
                    scheduler.get_node_to_compact(allow_new_compaction=True)[0]
                    == "node2"
                )

    def test_exponential_backoff_timeout(self):
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            d_id = DeploymentID(name="deployment1")

            cluster_node_info_cache = MockClusterNodeInfoCache()
            cluster_node_info_cache.add_node("node1", {"CPU": 3})
            cluster_node_info_cache.add_node("node2", {"CPU": 2})
            scheduler = _compaction_scheduler(cluster_node_info_cache)

            scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
            scheduler.on_deployment_deployed(
                d_id, rconfig(ray_actor_options={"num_cpus": 1})
            )

            scheduler.on_replica_running(ReplicaID("r0", d_id), "node1")
            scheduler.on_replica_running(ReplicaID("r1", d_id), "node1")
            scheduler.on_replica_running(ReplicaID("r2", d_id), "node2")
            assert (
                scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"
            )

            for i in range(5):
                timer.advance(1000)
                assert (
                    scheduler.get_node_to_compact(allow_new_compaction=True)[0]
                    == "node2"
                )

                timer.advance(800)
                assert scheduler.get_node_to_compact(allow_new_compaction=True) is None

                expected_backoff = 2 ** (i + 1)
                timer.advance(expected_backoff / 2)
                assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
                timer.advance(expected_backoff / 2)
                assert (
                    scheduler.get_node_to_compact(allow_new_compaction=True)[0]
                    == "node2"
                )

    def test_head_node_not_considered(self):
        d_id = DeploymentID(name="deployment1")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("head-node-id", {"CPU": 1})
        cluster_node_info_cache.add_node("worker-node-id", {"CPU": 3})
        scheduler = _compaction_scheduler(cluster_node_info_cache, "head-node-id")

        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 1})
        )

        scheduler.on_replica_running(ReplicaID("replica0", d_id), "head-node-id")
        scheduler.on_replica_running(ReplicaID("replica1", d_id), "worker-node-id")
        assert scheduler.get_node_to_compact(allow_new_compaction=True) is None

        # Control: the same cluster with the head elsewhere does compact the
        # 1 CPU node, so the None above is the head node rule and not inaction.
        other = _compaction_scheduler(cluster_node_info_cache, "some-other-node")
        other.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        other.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))
        other.on_replica_running(ReplicaID("replica0", d_id), "head-node-id")
        other.on_replica_running(ReplicaID("replica1", d_id), "worker-node-id")
        assert other.get_node_to_compact(allow_new_compaction=True)[0] == (
            "head-node-id"
        )

    def test_custom_resources(self):
        d1_id = DeploymentID(name="deployment1")
        d2_id = DeploymentID(name="deployment2")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("node1", {"CPU": 3})
        cluster_node_info_cache.add_node("node2", {"CPU": 1, "customx": 1})
        scheduler = _compaction_scheduler(cluster_node_info_cache, "head-node-id")

        scheduler.on_deployment_created(d1_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_created(d2_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d1_id, rconfig(ray_actor_options={"num_cpus": 1})
        )
        scheduler.on_deployment_deployed(
            d2_id,
            rconfig(ray_actor_options={"num_cpus": 1, "resources": {"customx": 0.1}}),
        )

        scheduler.on_replica_running(ReplicaID("r1", d1_id), "node1")
        scheduler.on_replica_running(ReplicaID("r2", d1_id), "node1")
        scheduler.on_replica_running(ReplicaID("r3", d2_id), "node2")
        assert scheduler.get_node_to_compact(allow_new_compaction=True) is None

        scheduler._next_compaction_scan_timestamp_s = 0
        cluster_node_info_cache.add_node("node3", {"CPU": 3, "customx": 1})
        scheduler.on_replica_running(ReplicaID("r4", d1_id), "node3")
        scheduler.on_replica_running(ReplicaID("r5", d1_id), "node3")
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

    def test_migrate_to_multiple_nodes(self):
        d_id = DeploymentID(name="deployment1")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        cluster_node_info_cache.add_node("node1", {"CPU": 6})
        cluster_node_info_cache.add_node("node2", {"CPU": 6})
        cluster_node_info_cache.add_node("node3", {"CPU": 3})
        scheduler = _compaction_scheduler(cluster_node_info_cache)

        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 1})
        )

        for i in range(5):
            scheduler.on_replica_running(ReplicaID(f"replica{i}", d_id), "node1")
        for i in range(5, 9):
            scheduler.on_replica_running(ReplicaID(f"replica{i}", d_id), "node2")
        for i in range(9, 12):
            scheduler.on_replica_running(ReplicaID(f"replica{i}", d_id), "node3")

        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node3"
        assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node3"

    def test_prioritize_larger_nodes_to_compact(self):
        d_id = DeploymentID(name="deployment1")

        cluster_node_info_cache = MockClusterNodeInfoCache()
        if random.randint(0, 1) == 1:
            expected_node = "node2"
            cluster_node_info_cache.add_node("node1", {"GPU": 4, "CPU": 8})
            cluster_node_info_cache.add_node("node2", {"GPU": 10, "CPU": 2})
        else:
            expected_node = "node1"
            cluster_node_info_cache.add_node("node1", {"GPU": 10, "CPU": 2})
            cluster_node_info_cache.add_node("node2", {"GPU": 4, "CPU": 8})
        scheduler = _compaction_scheduler(cluster_node_info_cache)

        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_gpus": 1})
        )

        scheduler.on_replica_running(ReplicaID("r1", d_id), "node1")
        scheduler.on_replica_running(ReplicaID("r2", d_id), "node2")

        node, _ = scheduler.get_node_to_compact(allow_new_compaction=True)
        assert node == expected_node
        node, _ = scheduler.get_node_to_compact(allow_new_compaction=False)
        assert node == expected_node


def test_get_deployment_placement_candidates_keeps_empty_actor_label_selector():
    dep_id = DeploymentID(name="deployment1")
    scheduler = _compaction_scheduler(MockClusterNodeInfoCache(), "head-node")

    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        dep_id, rconfig(ray_actor_options={"num_cpus": 1, "label_selector": {}})
    )

    candidates = scheduler._get_deployment_placement_candidates(
        scheduler._deployments[dep_id]
    )
    assert len(candidates) == 1
    assert candidates[0][1] == [{}]


def test_get_deployment_placement_candidates_no_selector_has_empty_labels():
    dep_id = DeploymentID(name="deployment1")
    scheduler = _compaction_scheduler(MockClusterNodeInfoCache(), "head-node")

    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(dep_id, rconfig(ray_actor_options={"num_cpus": 1}))

    candidates = scheduler._get_deployment_placement_candidates(
        scheduler._deployments[dep_id]
    )
    assert len(candidates) == 1
    assert candidates[0][1] == []


def test_get_deployment_placement_candidates_orders_primary_before_fallback():
    dep_id = DeploymentID(name="deployment1")
    scheduler = _compaction_scheduler(MockClusterNodeInfoCache(), "head-node")

    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        dep_id,
        rconfig(
            ray_actor_options={
                "num_cpus": 1,
                "label_selector": {"region": "us-west"},
                "fallback_strategy": [
                    {"label_selector": {"region": "us-east"}},
                    {"label_selector": {"region": "us-central"}},
                ],
            },
        ),
    )

    candidates = scheduler._get_deployment_placement_candidates(
        scheduler._deployments[dep_id]
    )
    assert [labels for _, labels in candidates] == [
        [{"region": "us-west"}],
        [{"region": "us-east"}],
        [{"region": "us-central"}],
    ]


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_get_node_to_compact_respects_actor_label_selector():
    dep_id = DeploymentID(name="deployment1")
    east_filler_dep_id = DeploymentID(name="east-filler")
    west_filler_dep_id = DeploymentID(name="west-filler")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node(
        "node-west", {"CPU": 2}, labels={"region": "us-west"}
    )
    cluster_node_info_cache.add_node(
        "node-east", {"CPU": 1}, labels={"region": "us-east"}
    )
    scheduler = _compaction_scheduler(cluster_node_info_cache, "head-node")

    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_created(
        east_filler_dep_id, SpreadDeploymentSchedulingPolicy()
    )
    scheduler.on_deployment_created(
        west_filler_dep_id, SpreadDeploymentSchedulingPolicy()
    )
    scheduler.on_deployment_deployed(
        dep_id,
        rconfig(
            ray_actor_options={"num_cpus": 1, "label_selector": {"region": "us-west"}}
        ),
    )
    scheduler.on_deployment_deployed(
        east_filler_dep_id,
        rconfig(
            ray_actor_options={"num_cpus": 0, "label_selector": {"region": "us-east"}}
        ),
    )
    scheduler.on_deployment_deployed(
        west_filler_dep_id,
        rconfig(
            ray_actor_options={"num_cpus": 0, "label_selector": {"region": "us-west"}}
        ),
    )
    scheduler.on_replica_running(ReplicaID("r0", dep_id), "node-west")
    scheduler.on_replica_running(
        ReplicaID("east-filler", east_filler_dep_id), "node-east"
    )

    assert scheduler.get_node_to_compact(allow_new_compaction=True) is None

    scheduler._next_compaction_scan_timestamp_s = 0
    cluster_node_info_cache.add_node(
        "node-west-2", {"CPU": 1}, labels={"region": "us-west"}
    )
    scheduler.on_replica_running(
        ReplicaID("west-filler", west_filler_dep_id), "node-west-2"
    )
    node_info = scheduler.get_node_to_compact(allow_new_compaction=True)
    assert node_info is not None
    assert node_info[0] == "node-west"


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_get_node_to_compact_respects_actor_fallback_label_selector():
    dep_id = DeploymentID(name="deployment1")
    filler_dep_id = DeploymentID(name="east-filler")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node(
        "node-west", {"CPU": 2}, labels={"region": "us-west"}
    )
    cluster_node_info_cache.add_node(
        "node-east", {"CPU": 1}, labels={"region": "us-east"}
    )
    scheduler = _compaction_scheduler(cluster_node_info_cache, "head-node")

    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_created(filler_dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        dep_id,
        rconfig(
            ray_actor_options={
                "num_cpus": 1,
                "label_selector": {"region": "us-west"},
                "fallback_strategy": [{"label_selector": {"region": "us-east"}}],
            },
        ),
    )
    scheduler.on_deployment_deployed(
        filler_dep_id,
        rconfig(
            ray_actor_options={"num_cpus": 0, "label_selector": {"region": "us-east"}}
        ),
    )
    scheduler.on_replica_running(ReplicaID("r0", dep_id), "node-west")
    scheduler.on_replica_running(ReplicaID("east-filler", filler_dep_id), "node-east")

    node_info = scheduler.get_node_to_compact(allow_new_compaction=True)
    assert node_info is not None
    assert node_info[0] == "node-west"


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_get_node_to_compact_respects_bundle_label_selector():
    dep_id = DeploymentID(name="deployment1")
    t4_filler_dep_id = DeploymentID(name="t4-filler")
    a100_filler_dep_id = DeploymentID(name="a100-filler")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node(
        "node-a100", {"CPU": 2}, labels={"gpu-type": "A100"}
    )
    cluster_node_info_cache.add_node("node-t4", {"CPU": 1}, labels={"gpu-type": "T4"})
    scheduler = _compaction_scheduler(cluster_node_info_cache, "head-node")

    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_created(
        t4_filler_dep_id, SpreadDeploymentSchedulingPolicy()
    )
    scheduler.on_deployment_created(
        a100_filler_dep_id, SpreadDeploymentSchedulingPolicy()
    )
    scheduler.on_deployment_deployed(
        dep_id,
        rconfig(
            ray_actor_options={"num_cpus": 0},
            placement_group_bundles=[{"CPU": 1}],
            placement_group_strategy="STRICT_PACK",
            placement_group_bundle_label_selector=[{"gpu-type": "A100"}],
        ),
    )
    scheduler.on_deployment_deployed(
        t4_filler_dep_id,
        rconfig(
            ray_actor_options={"num_cpus": 0, "label_selector": {"gpu-type": "T4"}}
        ),
    )
    scheduler.on_deployment_deployed(
        a100_filler_dep_id,
        rconfig(
            ray_actor_options={"num_cpus": 0, "label_selector": {"gpu-type": "A100"}}
        ),
    )
    scheduler.on_replica_running(ReplicaID("r0", dep_id), "node-a100")
    scheduler.on_replica_running(ReplicaID("t4-filler", t4_filler_dep_id), "node-t4")

    assert scheduler.get_node_to_compact(allow_new_compaction=True) is None

    scheduler._next_compaction_scan_timestamp_s = 0
    cluster_node_info_cache.add_node(
        "node-a100-2", {"CPU": 1}, labels={"gpu-type": "A100"}
    )
    scheduler.on_replica_running(
        ReplicaID("a100-filler", a100_filler_dep_id), "node-a100-2"
    )
    node_info = scheduler.get_node_to_compact(allow_new_compaction=True)
    assert node_info is not None
    assert node_info[0] == "node-a100"


def _compaction_cluster(cluster_node_info_cache, dep_id, filler_dep_id, idle_node=None):
    """Two nodes, the larger one compactable, plus an optional idle node."""
    node_id_1 = NodeID.from_random().hex()
    node_id_2 = NodeID.from_random().hex()
    cluster_node_info_cache.add_node(node_id_1, {"CPU": 2})
    cluster_node_info_cache.add_node(node_id_2, {"CPU": 1})
    if idle_node:
        cluster_node_info_cache.add_node(idle_node, {"CPU": 2})
    scheduler = _compaction_scheduler(cluster_node_info_cache, "head-node")

    scheduler.on_deployment_created(dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_created(filler_dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(dep_id, rconfig(ray_actor_options={"num_cpus": 1}))
    scheduler.on_deployment_deployed(
        filler_dep_id, rconfig(ray_actor_options={"num_cpus": 0})
    )
    scheduler.on_replica_running(ReplicaID("r0", dep_id), node_id_1)
    scheduler.on_replica_running(ReplicaID("filler", filler_dep_id), node_id_2)

    node_info = scheduler.get_node_to_compact(allow_new_compaction=True)
    assert node_info is not None and node_info[0] == node_id_1

    # A concurrent upscale takes the room the migration was planning to use.
    scheduler._on_replica_launching(
        ReplicaID("migration", dep_id), target_node_id=node_id_2
    )
    return scheduler, node_id_1, node_id_2


def _pack(scheduler, cluster_node_info_cache, request):
    return scheduler._schedule_one(request, PackNodeScorer(), scheduler._cluster_view())


def _replica_request(replica_id, on_scheduled, num_cpus=1):
    return ReplicaSchedulingRequest(
        replica_id=replica_id,
        actor_def=MockActorClass(),
        actor_resources={"CPU": num_cpus},
        actor_options={},
        actor_init_args=(),
        on_scheduled=on_scheduled,
    )


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_active_compaction_can_schedule_upscale_to_source_node():
    """An upscale that fits nowhere else cancels the compaction, then lands there."""
    dep_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler, node_id_1, _ = _compaction_cluster(
        cluster_node_info_cache, dep_id, DeploymentID(name="filler")
    )

    on_scheduled_mock = Mock()
    upscale_replica_id = ReplicaID("r1", dep_id)
    request = _replica_request(upscale_replica_id, on_scheduled_mock)
    scheduler._pending_replicas[dep_id][upscale_replica_id] = request

    assert _pack(scheduler, cluster_node_info_cache, request) is None
    on_scheduled_mock.assert_not_called()
    assert scheduler._compacting_node is None
    assert scheduler._num_consecutive_failed_compactions == 1

    # The node is no longer draining, so the next update places the replica.
    assert _pack(scheduler, cluster_node_info_cache, request) == node_id_1
    scheduling_strategy = on_scheduled_mock.call_args.args[0]._options[
        "scheduling_strategy"
    ]
    assert isinstance(scheduling_strategy, NodeAffinitySchedulingStrategy)
    assert scheduling_strategy.node_id == node_id_1


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_active_compaction_cancelled_when_migration_has_nowhere_to_go():
    """A migration replacement never goes back to the node it is leaving."""
    dep_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler, node_id_1, _ = _compaction_cluster(
        cluster_node_info_cache, dep_id, DeploymentID(name="filler")
    )

    on_scheduled_mock = Mock()
    replacement_replica_id = ReplicaID("r1", dep_id)
    request = _replica_request(replacement_replica_id, on_scheduled_mock)
    scheduler._pending_replicas[dep_id][replacement_replica_id] = request

    # Cancelled on the spot, so nothing waits out the compaction timeout.
    assert _pack(scheduler, cluster_node_info_cache, request) is None
    on_scheduled_mock.assert_not_called()
    assert replacement_replica_id in scheduler._pending_replicas[dep_id]
    assert scheduler._compacting_node is None
    assert scheduler._num_consecutive_failed_compactions == 1
    assert scheduler.get_node_to_compact(allow_new_compaction=False) is None

    assert _pack(scheduler, cluster_node_info_cache, request) == node_id_1


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_active_compaction_prefers_idle_node_over_source_node():
    """An idle node beats the node being compacted, which stays untouched."""
    dep_id = DeploymentID(name="deployment1")
    idle_node_id = NodeID.from_random().hex()
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler, node_id_1, _ = _compaction_cluster(
        cluster_node_info_cache,
        dep_id,
        DeploymentID(name="filler"),
        idle_node=idle_node_id,
    )

    replica_id = ReplicaID("r1", dep_id)
    request = _replica_request(replica_id, Mock())
    scheduler._pending_replicas[dep_id][replica_id] = request

    assert _pack(scheduler, cluster_node_info_cache, request) == idle_node_id
    assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == node_id_1
    assert scheduler._num_consecutive_failed_compactions == 0


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_compaction_cancelled_when_replica_fits_nowhere():
    """A replica with no room on any node cancels the compaction.

    A migration replacement looks exactly like this while its predecessor still
    holds the only room in the cluster, and would otherwise sit pending until the
    compaction timed out.
    """
    dep_id = DeploymentID(name="deployment1")
    big_dep_id = DeploymentID(name="big")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler, node_id_1, _ = _compaction_cluster(
        cluster_node_info_cache, dep_id, DeploymentID(name="filler")
    )
    scheduler.on_deployment_created(big_dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        big_dep_id, rconfig(ray_actor_options={"num_cpus": 8})
    )

    on_scheduled_mock = Mock()
    replica_id = ReplicaID("big0", big_dep_id)
    request = _replica_request(replica_id, on_scheduled_mock, num_cpus=8)
    scheduler._pending_replicas[big_dep_id][replica_id] = request

    assert _pack(scheduler, cluster_node_info_cache, request) is None
    on_scheduled_mock.assert_not_called()
    assert scheduler._compacting_node is None
    assert scheduler._num_consecutive_failed_compactions == 1
    assert scheduler.get_node_to_compact(allow_new_compaction=False) is None

    # With no compaction in flight the replica falls back to default scheduling.
    assert _pack(scheduler, cluster_node_info_cache, request) is None
    assert on_scheduled_mock.call_args.args[0]._options["scheduling_strategy"] == (
        "DEFAULT"
    )


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
@pytest.mark.parametrize("kind", ["pinned", "gang"])
def test_compaction_survives_replicas_pack_does_not_place(kind):
    """Pinned and gang replicas go where pack cannot decide, so they say nothing."""
    dep_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler, node_id_1, node_id_2 = _compaction_cluster(
        cluster_node_info_cache, dep_id, DeploymentID(name="filler")
    )

    replica_id = ReplicaID("r1", dep_id)
    request = _replica_request(replica_id, Mock())
    if kind == "pinned":
        request.target_node_id = node_id_2
    else:
        request.gang_placement_group = Mock()
        request.gang_pg_index = 0
    scheduler._pending_replicas[dep_id][replica_id] = request

    assert _pack(scheduler, cluster_node_info_cache, request) is None
    assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == node_id_1
    assert scheduler._num_consecutive_failed_compactions == 0


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_compaction_cancel_mid_batch_still_packs_later_replicas():
    """The rest of the batch is packed normally after a cancel, not defaulted."""
    dep_id = DeploymentID(name="deployment1")
    tiny_dep_id = DeploymentID(name="tiny")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler, node_id_1, node_id_2 = _compaction_cluster(
        cluster_node_info_cache, dep_id, DeploymentID(name="filler")
    )
    scheduler.on_deployment_created(tiny_dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        tiny_dep_id, rconfig(ray_actor_options={"num_cpus": 0})
    )

    # The 1 CPU replica is scheduled first and only fits on the compacted node.
    first_id = ReplicaID("first", dep_id)
    second_id = ReplicaID("second", tiny_dep_id)
    first_on_scheduled, second_on_scheduled = Mock(), Mock()
    scheduler.schedule(
        upscales={
            dep_id: [_replica_request(first_id, first_on_scheduled)],
            tiny_dep_id: [_replica_request(second_id, second_on_scheduled, num_cpus=0)],
        },
        downscales={},
    )

    assert scheduler._compacting_node is None
    assert scheduler._num_consecutive_failed_compactions == 1
    first_on_scheduled.assert_not_called()
    assert first_id in scheduler._pending_replicas[dep_id]

    # The replica after the cancel is still packed onto a node, not defaulted.
    second_strategy = second_on_scheduled.call_args.args[0]._options[
        "scheduling_strategy"
    ]
    assert isinstance(second_strategy, NodeAffinitySchedulingStrategy)
    assert second_strategy.node_id in (node_id_1, node_id_2)


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_get_node_to_compact_skips_gang_deployments():
    gang_dep_id = DeploymentID(name="gang")
    filler_dep_id = DeploymentID(name="filler")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node("node1", {"CPU": 3})
    cluster_node_info_cache.add_node("node2", {"CPU": 4})
    scheduler = _compaction_scheduler(cluster_node_info_cache)

    scheduler.on_deployment_created(gang_dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_created(filler_dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        gang_dep_id, rconfig(ray_actor_options={"num_cpus": 1}), is_gang=True
    )
    scheduler.on_deployment_deployed(
        filler_dep_id, rconfig(ray_actor_options={"num_cpus": 3})
    )
    scheduler.on_replica_running(ReplicaID("g0", gang_dep_id), "node1")
    scheduler.on_replica_running(ReplicaID("f0", filler_dep_id), "node2")

    assert (
        scheduler._get_deployment_placement_candidates(
            scheduler._deployments[gang_dep_id]
        )
        is None
    )
    assert scheduler.get_node_to_compact(allow_new_compaction=True) is None

    scheduler.on_deployment_deployed(
        gang_dep_id, rconfig(ray_actor_options={"num_cpus": 1}), is_gang=False
    )
    scheduler._next_compaction_scan_timestamp_s = 0
    node_info = scheduler.get_node_to_compact(allow_new_compaction=True)
    assert node_info is not None
    assert node_info[0] == "node1"


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_get_node_to_compact_ignores_pinned_replicas():
    pinned_dep_id = DeploymentID(name="pinned")
    app_dep_id = DeploymentID(name="app")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node("node1", {"CPU": 3})
    cluster_node_info_cache.add_node("node2", {"CPU": 4})
    scheduler = _compaction_scheduler(cluster_node_info_cache)

    scheduler.on_deployment_created(pinned_dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_created(app_dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        pinned_dep_id, rconfig(ray_actor_options={"num_cpus": 1}), pins_replicas=True
    )
    scheduler.on_deployment_deployed(
        app_dep_id, rconfig(ray_actor_options={"num_cpus": 1})
    )
    # node1: pinned p0 + a0 (1 free). node2: a1 with 2 CPUs (2 free).
    scheduler.on_deployment_deployed(
        app_dep_id, rconfig(ray_actor_options={"num_cpus": 1})
    )
    scheduler.on_replica_running(ReplicaID("p0", pinned_dep_id), "node1")
    scheduler.on_replica_running(ReplicaID("a0", app_dep_id), "node1")
    big_dep_id = DeploymentID(name="big")
    scheduler.on_deployment_created(big_dep_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        big_dep_id, rconfig(ray_actor_options={"num_cpus": 2})
    )
    scheduler.on_replica_running(ReplicaID("b0", big_dep_id), "node2")

    # Only a0 needs a destination. The pinned replica leaves with its proxy.
    node_info = scheduler.get_node_to_compact(allow_new_compaction=True)
    assert node_info is not None
    assert node_info[0] == "node1"
    assert scheduler._compacting_node.cached_running_replicas_on_target_node == {
        ReplicaID("a0", app_dep_id)
    }

    # A pinned replica landing on the target is not a cancelling upscale.
    scheduler.on_replica_running(ReplicaID("p1", pinned_dep_id), "node1")
    assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node1"

    # a0 moved off, but the node isn't empty until the pinned replicas go too.
    scheduler.on_replica_running(ReplicaID("a0-new", app_dep_id), "node2")
    scheduler.on_replica_stopping(ReplicaID("a0", app_dep_id))
    assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node1"

    scheduler.on_replica_stopping(ReplicaID("p0", pinned_dep_id))
    scheduler.on_replica_stopping(ReplicaID("p1", pinned_dep_id))
    assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node1"

    cluster_node_info_cache.alive_node_ids.discard("node1")
    assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
    assert scheduler._num_succeeded_compactions == 1


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_fruitless_scan_waits_before_rescanning():
    d_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node("node1", {"CPU": 3})
    cluster_node_info_cache.add_node("node2", {"CPU": 3})
    scheduler = _compaction_scheduler(cluster_node_info_cache)

    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))
    for i in range(3):
        scheduler.on_replica_running(ReplicaID(f"r{i}", d_id), "node1")
    scheduler.on_replica_running(ReplicaID("r3", d_id), "node2")

    # node1 is full, so r3 has nowhere to go and the scan finds nothing.
    assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
    assert scheduler._next_compaction_scan_timestamp_s > time.time()

    # Room opens up, but a stable cluster isn't rescanned until the interval passes.
    scheduler.on_replica_stopping(ReplicaID("r2", d_id))
    assert scheduler.get_node_to_compact(allow_new_compaction=True) is None

    # Any change to the cluster clears the wait, so the next scan runs at once.
    assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
    assert scheduler._next_compaction_scan_timestamp_s == 0
    assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_tie_break_ignores_node_labels_and_memory_jitter():
    small_id = DeploymentID(name="small")
    big_id = DeploymentID(name="big")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    # Same type nodes. They differ only by their node:<ip> label and by the
    # few MB of memory and object store jitter Ray sizes at raylet start.
    # node2 has slightly more memory, so raw totals would call it larger.
    GiB = 2**30
    MiB = 2**20
    cluster_node_info_cache.add_node(
        "node1",
        {
            "CPU": 3,
            "memory": 8 * GiB - 5 * MiB,
            "object_store_memory": 2 * GiB - 3 * MiB,
            "node:10.0.0.1": 1,
        },
    )
    cluster_node_info_cache.add_node(
        "node2",
        {
            "CPU": 3,
            "memory": 8 * GiB + 3 * MiB,
            "object_store_memory": 2 * GiB + 7 * MiB,
            "node:10.0.0.2": 1,
        },
    )
    cluster_node_info_cache.add_node("node3", {"CPU": 8, "node:10.0.0.3": 1})
    scheduler = _compaction_scheduler(cluster_node_info_cache)

    scheduler.on_deployment_created(small_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_created(big_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        small_id, rconfig(ray_actor_options={"num_cpus": 1})
    )
    scheduler.on_deployment_deployed(big_id, rconfig(ray_actor_options={"num_cpus": 6}))
    # node1: 1 replica to move, node2: 2. node3 can absorb either but not both,
    # and its own 6 CPU replica fits nowhere else.
    scheduler.on_replica_running(ReplicaID("s0", small_id), "node1")
    scheduler.on_replica_running(ReplicaID("s1", small_id), "node2")
    scheduler.on_replica_running(ReplicaID("s2", small_id), "node2")
    scheduler.on_replica_running(ReplicaID("b0", big_id), "node3")

    assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node1"


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_loose_placement_groups_keep_pack_on_and_compaction_off():
    d_id = DeploymentID(name="deployment1")
    pg_id = DeploymentID(name="pg")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node("node1", {"CPU": 3})
    cluster_node_info_cache.add_node("node2", {"CPU": 3})
    scheduler = _compaction_scheduler(cluster_node_info_cache)

    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))
    scheduler.on_replica_running(ReplicaID("r0", d_id), "node1")
    scheduler.on_replica_running(ReplicaID("r1", d_id), "node2")

    scheduler.on_deployment_created(pg_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        pg_id,
        rconfig(
            ray_actor_options={"num_cpus": 0},
            placement_group_bundles=[{"CPU": 1}, {"CPU": 1}],
            placement_group_strategy="STRICT_SPREAD",
        ),
    )
    scheduler.on_replica_running(ReplicaID("pg0", pg_id), "node1")
    cluster_node_info_cache.set_available_resources_per_node("node1", {"CPU": 1})
    cluster_node_info_cache.set_available_resources_per_node("node2", {"CPU": 1})
    assert scheduler._use_pack_strategy()

    assert scheduler.get_node_to_compact(allow_new_compaction=True) is None


def _two_node_compaction_scheduler(cache, d_id, big="node1", small="node2"):
    """node1 holds two replicas, node2 holds one, so node2 is the target."""
    cache.add_node(big, {"CPU": 3})
    cache.add_node(small, {"CPU": 2})
    scheduler = _compaction_scheduler(cache)
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))
    scheduler.on_replica_running(ReplicaID("r0", d_id), big)
    scheduler.on_replica_running(ReplicaID("r1", d_id), big)
    scheduler.on_replica_running(ReplicaID("r2", d_id), small)
    return scheduler


def test_compaction_off_without_pack_scheduling():
    """With pack scheduling disabled the scheduler never compacts anything."""
    d_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    with mock.patch(
        "ray.serve._private.deployment_scheduler."
        "RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY",
        False,
    ):
        scheduler = _two_node_compaction_scheduler(cluster_node_info_cache, d_id)
        assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
        assert scheduler._compacting_node is None

    # Control: the identical cluster compacts as soon as the flag is on, so the
    # None above is the flag and not the cluster shape.
    with mock.patch(
        "ray.serve._private.deployment_scheduler."
        "RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY",
        True,
    ):
        other = _two_node_compaction_scheduler(MockClusterNodeInfoCache(), d_id)
        assert other.get_node_to_compact(allow_new_compaction=True)[0] == "node2"


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
@pytest.mark.parametrize("scan_order", [("node_a", "node_b"), ("node_b", "node_a")])
def test_tie_break_prefers_fewest_migrations(scan_order):
    """Two equal sized candidates: the one moving fewer replicas wins.

    The scan order is pinned both ways. Without the tie break, whichever node is
    scanned first would win, so only the tie break can make node_b win in both.
    """
    d_id = DeploymentID(name="deployment1")
    big_id = DeploymentID(name="big")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    cluster_node_info_cache.add_node("node_a", {"CPU": 3})
    cluster_node_info_cache.add_node("node_b", {"CPU": 3})
    cluster_node_info_cache.add_node("node_c", {"CPU": 8})
    scheduler = _compaction_scheduler(cluster_node_info_cache)

    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_created(big_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))
    scheduler.on_deployment_deployed(big_id, rconfig(ray_actor_options={"num_cpus": 6}))

    scheduler.on_replica_running(ReplicaID("a0", d_id), "node_a")
    scheduler.on_replica_running(ReplicaID("a1", d_id), "node_a")
    scheduler.on_replica_running(ReplicaID("b0", d_id), "node_b")
    # node_c is the largest node but its 6 CPU replica fits nowhere else, so it
    # is never a candidate and cannot win on size.
    scheduler.on_replica_running(ReplicaID("c0", big_id), "node_c")

    # Pin the order the candidates are scanned in, so the result cannot depend
    # on dict ordering.
    real = scheduler._get_available_resources_per_node

    def ordered():
        resources = real()
        keys = list(scan_order) + [k for k in resources if k not in scan_order]
        return {k: resources[k] for k in keys}

    scheduler._get_available_resources_per_node = ordered
    assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node_b"


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_backoff_is_capped():
    """The wait between attempts stops doubling at the configured ceiling."""
    timer = MockTimer(0)
    d_id = DeploymentID(name="deployment1")
    with mock.patch("time.time", new=timer.time), mock.patch(
        "ray.serve._private.deployment_scheduler."
        "RAY_SERVE_COMPACTION_MAX_BACKOFF_TIME_S",
        8,
    ):
        scheduler = _two_node_compaction_scheduler(MockClusterNodeInfoCache(), d_id)
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

        # 2, 4, 8, then the cap holds it at 8 instead of 16 and 32.
        for expected in (2, 4, 8, 8, 8):
            scheduler.on_replica_running(ReplicaID("r3", d_id), "node2")
            assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
            scheduler.on_replica_stopping(ReplicaID("r3", d_id))
            assert scheduler._next_allowed_compaction_timestamp_s == (
                timer.time() + expected
            )
            timer.advance(expected)
            assert (
                scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"
            )


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_backoff_resets_after_a_success():
    """One success clears the failure streak, so the next failure waits 2s again."""
    timer = MockTimer(0)
    d_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    with mock.patch("time.time", new=timer.time):
        scheduler = _two_node_compaction_scheduler(cluster_node_info_cache, d_id)
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

        # Two failures in a row take the wait to 4 seconds.
        for expected in (2, 4):
            scheduler.on_replica_running(ReplicaID("r3", d_id), "node2")
            assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
            scheduler.on_replica_stopping(ReplicaID("r3", d_id))
            timer.advance(expected)
            assert (
                scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"
            )
        assert scheduler._num_consecutive_failed_compactions == 2

        # Now let it finish: the replica moves off and the node leaves.
        scheduler.on_replica_running(ReplicaID("r2-new", d_id), "node1")
        scheduler.on_replica_stopping(ReplicaID("r2", d_id))
        # Empty but still active, so the compaction is held, not yet counted.
        assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"
        assert scheduler._num_succeeded_compactions == 0

        cluster_node_info_cache.draining_nodes["node2"] = 10**9
        assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
        assert scheduler._num_succeeded_compactions == 1
        assert scheduler._num_consecutive_failed_compactions == 0
        assert scheduler._next_allowed_compaction_timestamp_s == 0


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_compaction_metric_counts_only_successes():
    """The exported counter rises once per success and never on a failure."""
    d_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler = _two_node_compaction_scheduler(cluster_node_info_cache, d_id)
    counter = Mock()
    scheduler._num_compacted_nodes_counter = counter
    assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

    # A cancelled compaction records nothing.
    scheduler.on_replica_running(ReplicaID("r3", d_id), "node2")
    assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
    counter.inc.assert_not_called()

    # Neither does emptying the node while it is still active.
    scheduler._next_allowed_compaction_timestamp_s = 0
    scheduler.on_replica_stopping(ReplicaID("r3", d_id))
    assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"
    scheduler.on_replica_running(ReplicaID("r2-new", d_id), "node1")
    scheduler.on_replica_stopping(ReplicaID("r2", d_id))
    assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"
    counter.inc.assert_not_called()

    # Only the drain does.
    cluster_node_info_cache.draining_nodes["node2"] = 10**9
    assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
    counter.inc.assert_called_once()


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_launching_replica_on_target_cancels_compaction():
    """A replica still launching on the target counts as a new arrival."""
    d_id = DeploymentID(name="deployment1")
    scheduler = _two_node_compaction_scheduler(MockClusterNodeInfoCache(), d_id)
    assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

    # Not yet RUNNING, so only the launching set can see it.
    scheduler._on_replica_launching(ReplicaID("r3", d_id), target_node_id="node2")
    assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
    assert scheduler._compacting_node is None
    assert scheduler._num_consecutive_failed_compactions == 1


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_slow_compaction_warns_once_at_each_threshold():
    """The one minute and ten minute warnings each fire once, in that order."""
    timer = MockTimer(0)
    d_id = DeploymentID(name="deployment1")
    with mock.patch("time.time", new=timer.time), mock.patch(
        "ray.serve._private.deployment_scheduler.logger"
    ) as logger:
        scheduler = _two_node_compaction_scheduler(MockClusterNodeInfoCache(), d_id)
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

        def warnings():
            return [c.args[0] for c in logger.warning.call_args_list]

        timer.advance(30)
        assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"
        assert warnings() == []

        timer.advance(31)
        for _ in range(3):
            assert (
                scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"
            )
        assert len(warnings()) == 1
        assert "more than 1 minute" in warnings()[0]

        timer.advance(600)
        for _ in range(3):
            assert (
                scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"
            )
        assert len(warnings()) == 2
        assert "more than 10 minutes" in warnings()[1]


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_deployment_flags_reach_the_scheduler():
    """`is_gang` and `pins_replicas` are refreshed on every deploy."""
    d_id = DeploymentID(name="deployment1")
    scheduler = _compaction_scheduler(MockClusterNodeInfoCache())
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())

    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))
    assert scheduler._deployments[d_id].is_gang is False
    assert scheduler._deployments[d_id].pins_replicas is False

    scheduler.on_deployment_deployed(
        d_id,
        rconfig(ray_actor_options={"num_cpus": 1}),
        is_gang=True,
        pins_replicas=True,
    )
    assert scheduler._deployments[d_id].is_gang is True
    assert scheduler._deployments[d_id].pins_replicas is True

    # Dropping the flags on a redeploy clears them again.
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))
    assert scheduler._deployments[d_id].is_gang is False
    assert scheduler._deployments[d_id].pins_replicas is False


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_compaction_records_the_telemetry_tag():
    """The usage tag tracks the running count of successful compactions."""
    d_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    scheduler = _two_node_compaction_scheduler(cluster_node_info_cache, d_id)
    with mock.patch.object(ServeUsageTag.NUM_NODE_COMPACTIONS, "record") as record:
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

        scheduler.on_replica_running(ReplicaID("r2-new", d_id), "node1")
        scheduler.on_replica_stopping(ReplicaID("r2", d_id))
        assert scheduler.get_node_to_compact(allow_new_compaction=False)[0] == "node2"
        record.assert_not_called()

        cluster_node_info_cache.draining_nodes["node2"] = 10**9
        assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
        record.assert_called_once_with("1")


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_only_a_success_clears_the_failure_streak():
    """A dropped compaction and a fruitless scan both leave the streak alone."""
    timer = MockTimer(0)
    d_id = DeploymentID(name="deployment1")
    cluster_node_info_cache = MockClusterNodeInfoCache()
    with mock.patch("time.time", new=timer.time):
        scheduler = _two_node_compaction_scheduler(cluster_node_info_cache, d_id)
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"

        # One cancellation puts the streak at 1.
        scheduler.on_replica_running(ReplicaID("r3", d_id), "node2")
        assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
        scheduler.on_replica_stopping(ReplicaID("r3", d_id))
        assert scheduler._num_consecutive_failed_compactions == 1
        backoff_at = scheduler._next_allowed_compaction_timestamp_s

        # The target dies before it is emptied. That is neither a success nor a
        # failure, so the streak and the backoff both survive it.
        timer.advance(2)
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node2"
        cluster_node_info_cache.alive_node_ids.discard("node2")
        assert scheduler.get_node_to_compact(allow_new_compaction=False) is None
        assert scheduler._num_succeeded_compactions == 0
        assert scheduler._num_consecutive_failed_compactions == 1
        assert scheduler._next_allowed_compaction_timestamp_s == backoff_at

        # A scan that finds nothing does not clear it either.
        timer.advance(100)
        assert scheduler.get_node_to_compact(allow_new_compaction=True) is None
        assert scheduler._num_consecutive_failed_compactions == 1


def test_best_fit_ties_go_to_the_lowest_node_id():
    for order in (["node2", "node1"], ["node1", "node2"]):
        available = {n: AvailableNodeResources(CPU=2) for n in order}
        assert _best_fit_node(RequestedResources(CPU=1), available) == "node1"


def _request(replica_id: ReplicaID, num_cpus: float = 1) -> ReplicaSchedulingRequest:
    return ReplicaSchedulingRequest(
        replica_id=replica_id,
        actor_def=MockActorClass(),
        actor_resources={"CPU": num_cpus},
        actor_options={},
        actor_init_args=(),
        on_scheduled=Mock(),
    )


def _target_node(request: ReplicaSchedulingRequest) -> str:
    strategy = request.on_scheduled.call_args.args[0]._options["scheduling_strategy"]
    return strategy.node_id


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
@pytest.mark.parametrize("ids", [["r1", "r2"], ["r2", "r1"]])
def test_equal_replicas_are_placed_in_replica_id_order(ids):
    d_id = DeploymentID(name="deployment1")
    node1, node2 = f"{1:056x}", f"{2:056x}"
    cache = MockClusterNodeInfoCache()
    cache.add_node(node2, {"CPU": 1})
    cache.add_node(node1, {"CPU": 1})
    scheduler = _compaction_scheduler(cache)
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))

    requests = {i: _request(ReplicaID(i, d_id)) for i in ids}
    scheduler.schedule(upscales={d_id: list(requests.values())}, downscales={})

    assert _target_node(requests["r1"]) == node1
    assert _target_node(requests["r2"]) == node2


@pytest.mark.parametrize("nodes", [["node1", "node2"], ["node2", "node1"]])
def test_downscale_ties_go_to_the_lowest_node_id(nodes):
    d_id = DeploymentID(name="deployment1")
    cache = MockClusterNodeInfoCache()
    for node_id in nodes:
        cache.add_node(node_id, {"CPU": 2})
    scheduler = _compaction_scheduler(cache)
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))
    for node_id in nodes:
        scheduler.on_replica_running(ReplicaID(f"on_{node_id}", d_id), node_id)

    to_stop = scheduler.schedule(
        upscales={},
        downscales={
            d_id: DeploymentDownscaleRequest(deployment_id=d_id, num_to_stop=1)
        },
    )
    assert to_stop == {d_id: {ReplicaID("on_node1", d_id)}}


def test_replicas_without_a_running_node_stop_in_replica_id_order():
    d_id = DeploymentID(name="deployment1")
    cache = MockClusterNodeInfoCache()
    cache.add_node(f"{1:056x}", {"CPU": 8})
    scheduler = _compaction_scheduler(cache)
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))
    requests = [_request(ReplicaID(f"r{i}", d_id)) for i in range(7, -1, -1)]
    scheduler.schedule(upscales={d_id: requests}, downscales={})

    to_stop = scheduler.schedule(
        upscales={},
        downscales={
            d_id: DeploymentDownscaleRequest(deployment_id=d_id, num_to_stop=1)
        },
    )
    assert to_stop == {d_id: {ReplicaID("r0", d_id)}}


@pytest.mark.skipif(
    RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs spread strategy."
)
def test_spread_builds_no_cluster_view():
    d_id = DeploymentID(name="deployment1")
    cache = MockClusterNodeInfoCache()
    cache.add_node(f"{1:056x}", {"CPU": 2})
    scheduler = _compaction_scheduler(cache)
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))

    with mock.patch.object(scheduler, "_cluster_view") as cluster_view:
        scheduler.schedule(
            upscales={d_id: [_request(ReplicaID("r1", d_id))]}, downscales={}
        )
    cluster_view.assert_not_called()


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
@pytest.mark.parametrize("nodes", [["node1", "node2"], ["node2", "node1"]])
def test_compaction_ties_go_to_the_lowest_node_id(nodes):
    d_id = DeploymentID(name="deployment1")
    filler_id = DeploymentID(name="filler")
    cache = MockClusterNodeInfoCache()
    for node_id in nodes + ["node3"]:
        cache.add_node(node_id, {"CPU": 2})
    cache.get_active_node_ids = lambda: nodes + ["node3"]
    scheduler = _compaction_scheduler(cache)
    for dep, cpus in ((d_id, 1), (filler_id, 0)):
        scheduler.on_deployment_created(dep, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            dep, rconfig(ray_actor_options={"num_cpus": cpus})
        )
    scheduler.on_replica_running(ReplicaID("a", d_id), "node1")
    scheduler.on_replica_running(ReplicaID("b", d_id), "node2")
    scheduler.on_replica_running(ReplicaID("c", d_id), "node3")
    scheduler.on_replica_running(ReplicaID("f", filler_id), "node3")

    assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == "node1"


ZONE = "ray.io/availability-zone"
MARKET = "ray.io/market-type"
RACK = "rack"


def _hex(i: int) -> str:
    return f"{i:056x}"


def _rules_scheduler(nodes, rules, num_cpus=1):
    d_id = DeploymentID(name="deployment1")
    cache = MockClusterNodeInfoCache()
    for node_id, (cpus, labels) in nodes.items():
        cache.add_node(node_id, {"CPU": cpus}, labels)
    scheduler = _compaction_scheduler(cache)
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        d_id, rconfig(ray_actor_options={"num_cpus": num_cpus})
    )
    scheduler._deployments[d_id].rules = tuple(rules)
    return scheduler, d_id


def _place(scheduler, d_id, ids, num_cpus=1):
    requests = [_request(ReplicaID(i, d_id), num_cpus) for i in ids]
    scheduler.schedule(upscales={d_id: requests}, downscales={})
    return {r.replica_id.unique_id: _target_node(r) for r in requests}


class TestTopologyFloor:
    def test_node_floor_spreads_before_packing(self):
        n1, n2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {n1: (4, {}), n2: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
        )
        placed = _place(scheduler, d_id, ["r1", "r2", "r3"])
        assert {placed["r1"], placed["r2"]} == {n1, n2}

    def test_zone_floor_skips_covered_zones_and_unlabeled_nodes(self):
        a1, a2, b1, u1 = _hex(1), _hex(2), _hex(3), _hex(4)
        scheduler, d_id = _rules_scheduler(
            {
                a1: (1, {ZONE: "a"}),
                a2: (1, {ZONE: "a"}),
                b1: (1, {ZONE: "b"}),
                u1: (8, {}),
            },
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)

        assert _place(scheduler, d_id, ["r1"]) == {"r1": b1}

    def test_floor_counts_replicas_placed_earlier_in_the_update(self):
        a1, a2, b1 = _hex(1), _hex(2), _hex(3)
        scheduler, d_id = _rules_scheduler(
            {a1: (2, {ZONE: "a"}), a2: (2, {ZONE: "a"}), b1: (2, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        zones = {a1: "a", a2: "a", b1: "b"}
        placed = _place(scheduler, d_id, ["r1", "r2"])
        assert {zones[placed["r1"]], zones[placed["r2"]]} == {"a", "b"}

    def test_floor_above_the_zones_there_are_doesnt_block(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (2, {ZONE: "a"}), b1: (2, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 3)],
        )
        placed = _place(scheduler, d_id, ["r1", "r2", "r3"])
        assert {placed["r1"], placed["r2"]} == {a1, b1}
        assert placed["r3"] in {a1, b1}

    def test_a_full_new_zone_drops_the_floor(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (2, {ZONE: "a"}), b1: (0, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        assert _place(scheduler, d_id, ["r1"]) == {"r1": a1}

    def test_floor_counts_replicas_launched_in_an_earlier_update(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (2, {ZONE: "a"}), b1: (8, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        first = _place(scheduler, d_id, ["r1"])["r1"]
        second = _place(scheduler, d_id, ["r2"])["r2"]
        assert {first, second} == {a1, b1}

    @pytest.mark.skipif(
        not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
    )
    def test_a_zone_the_replica_cant_fit_doesnt_drop_later_floors(self):
        a1, a2, a3, b1 = _hex(1), _hex(2), _hex(3), _hex(4)
        scheduler, d_id = _rules_scheduler(
            {
                a1: (4, {ZONE: "a"}),
                a2: (4, {ZONE: "a"}),
                a3: (4, {ZONE: "a"}),
                b1: (0.5, {ZONE: "b"}),
            },
            [
                MinTopologyDomainsConstraint(ZONE, 2),
                MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 3),
            ],
        )
        placed = _place(scheduler, d_id, ["r1", "r2", "r3"])
        assert set(placed.values()) == {a1, a2, a3}

    def test_floor_takes_a_fallback_before_the_selector_in_a_covered_zone(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {
                a1: (4, {ZONE: "a", MARKET: "spot"}),
                b1: (4, {ZONE: "b", MARKET: "on-demand"}),
            },
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        request = ReplicaSchedulingRequest(
            replica_id=ReplicaID("r1", d_id),
            actor_def=MockActorClass(),
            actor_resources={"CPU": 1},
            actor_options={
                "label_selector": {MARKET: "spot"},
                "fallback_strategy": [{"label_selector": {MARKET: "on-demand"}}],
            },
            actor_init_args=(),
            on_scheduled=Mock(),
        )
        scheduler.schedule(upscales={d_id: [request]}, downscales={})
        assert _target_node(request) == b1

    @pytest.mark.parametrize("zone_first", [True, False])
    def test_earlier_rules_win(self, zone_first):
        a1, a2, b1 = _hex(1), _hex(2), _hex(3)
        zone = MinTopologyDomainsConstraint(ZONE, 2)
        market = MinTopologyDomainsConstraint(MARKET, 2)
        scheduler, d_id = _rules_scheduler(
            {
                a1: (2, {ZONE: "a", MARKET: "spot"}),
                a2: (2, {ZONE: "a", MARKET: "on-demand"}),
                b1: (2, {ZONE: "b", MARKET: "spot"}),
            },
            [zone, market] if zone_first else [market, zone],
        )
        scheduler.on_replica_running(ReplicaID("r1", d_id), a1)

        assert _place(scheduler, d_id, ["r2"]) == {"r2": b1 if zone_first else a2}


@pytest.mark.skipif(
    RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs spread strategy."
)
def test_spread_picks_the_node_with_the_fewest_replicas_once_floors_hold():
    n1, n2, n3 = _hex(1), _hex(2), _hex(3)
    scheduler, d_id = _rules_scheduler(
        {n1: (8, {}), n2: (8, {}), n3: (4, {})},
        [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
    )
    scheduler.on_replica_running(ReplicaID("r0", d_id), n1)
    scheduler.on_replica_running(ReplicaID("r1", d_id), n2)

    assert _place(scheduler, d_id, ["r2"]) == {"r2": n3}


def test_context_skips_candidate_nodes_without_rules():
    scheduler, d_id = _rules_scheduler({_hex(1): (4, {})}, [])
    ctx = scheduler._context_for(
        d_id, [(RequestedResources(CPU=1), [])], scheduler._cluster_view()
    )
    assert ctx.candidate_nodes is None


@pytest.mark.skipif(
    RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs spread strategy."
)
def test_spread_breaks_ties_by_the_most_room():
    n1, n2 = _hex(1), _hex(2)
    scheduler, d_id = _rules_scheduler(
        {n1: (4, {}), n2: (8, {})},
        [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
    )
    assert _place(scheduler, d_id, ["r1"]) == {"r1": n2}


@pytest.mark.skipif(
    RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs spread strategy."
)
def test_spread_leaves_deployments_without_rules_to_ray():
    d_id = DeploymentID(name="deployment1")
    cache = MockClusterNodeInfoCache()
    cache.add_node(_hex(1), {"CPU": 2})
    scheduler = _compaction_scheduler(cache)
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(d_id, rconfig(ray_actor_options={"num_cpus": 1}))

    request = _request(ReplicaID("r1", d_id))
    scheduler.schedule(upscales={d_id: [request]}, downscales={})
    assert request.on_scheduled.call_args.args[0]._options["scheduling_strategy"] == (
        "SPREAD"
    )


def _downscale(scheduler, d_id, num_to_stop):
    return scheduler.schedule(
        upscales={},
        downscales={
            d_id: DeploymentDownscaleRequest(
                deployment_id=d_id, num_to_stop=num_to_stop
            )
        },
    )[d_id]


class TestDownscaleKeepsRules:
    def test_keeps_the_last_replica_on_a_floor_node(self):
        n1, n2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {n1: (4, {}), n2: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
        )
        for i in range(3):
            scheduler.on_replica_running(ReplicaID(f"on_n1_{i}", d_id), n1)
        scheduler.on_replica_running(ReplicaID("on_n2", d_id), n2)

        stopped = _downscale(scheduler, d_id, 1)
        assert len(stopped) == 1
        assert ReplicaID("on_n2", d_id) not in stopped

    def test_floor_shrinks_with_the_replica_count(self):
        n1, n2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {n1: (4, {}), n2: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
        )
        scheduler.on_replica_running(ReplicaID("on_n1", d_id), n1)
        scheduler.on_replica_running(ReplicaID("on_n2", d_id), n2)

        assert _downscale(scheduler, d_id, 1) == {ReplicaID("on_n1", d_id)}

    def test_drops_later_rules_first_when_stuck(self):
        class RefuseStopsOn(SchedulingConstraint):
            def __init__(self, node_id):
                self._node_id = node_id

            def may_stop(self, node_id, ctx):
                return node_id != self._node_id

        n1, n2, n3 = _hex(1), _hex(2), _hex(3)
        scheduler, d_id = _rules_scheduler(
            {n1: (4, {}), n2: (4, {}), n3: (4, {})},
            [RefuseStopsOn(n1), RefuseStopsOn(n2)],
        )
        for node_id in (n1, n2, n3):
            scheduler.on_replica_running(ReplicaID(f"on_{node_id}", d_id), node_id)

        assert _downscale(scheduler, d_id, 2) == {
            ReplicaID(f"on_{n2}", d_id),
            ReplicaID(f"on_{n3}", d_id),
        }

    def test_three_floors_drop_the_last_listed_first_when_stuck(self):
        n0, n1, n2, n3 = _hex(1), _hex(2), _hex(3), _hex(4)
        scheduler, d_id = _rules_scheduler(
            {
                n0: (8, {ZONE: "a", MARKET: "on-demand", RACK: "x"}),
                n1: (8, {ZONE: "b", MARKET: "on-demand", RACK: "y"}),
                n2: (8, {ZONE: "a", MARKET: "spot", RACK: "y"}),
                n3: (8, {ZONE: "b", MARKET: "spot", RACK: "x"}),
            },
            [
                MinTopologyDomainsConstraint(ZONE, 2),
                MinTopologyDomainsConstraint(MARKET, 2),
                MinTopologyDomainsConstraint(RACK, 2),
            ],
        )
        for node_id in (n0, n1, n2, n3):
            scheduler.on_replica_running(ReplicaID(node_id, d_id), node_id)

        assert _downscale(scheduler, d_id, 2) == {
            ReplicaID(n0, d_id),
            ReplicaID(n3, d_id),
        }

    def test_keeps_replicas_that_hold_every_floor_when_the_walk_cant(self):
        n0, n1, n2, n3 = _hex(1), _hex(2), _hex(3), _hex(4)
        scheduler, d_id = _rules_scheduler(
            {
                n0: (8, {ZONE: "a", MARKET: "on-demand", RACK: "x"}),
                n1: (8, {ZONE: "c", MARKET: "spot", RACK: "x"}),
                n2: (8, {ZONE: "c", MARKET: "spot", RACK: "z"}),
                n3: (8, {ZONE: "c", MARKET: "on-demand", RACK: "z"}),
            },
            [
                MinTopologyDomainsConstraint(MARKET, 3),
                MinTopologyDomainsConstraint(RACK, 2),
                MinTopologyDomainsConstraint(ZONE, 2),
            ],
        )
        for node_id, count in ((n0, 1), (n1, 3), (n2, 1), (n3, 1)):
            for i in range(count):
                scheduler.on_replica_running(ReplicaID(f"{node_id}_{i}", d_id), node_id)

        stopped = _downscale(scheduler, d_id, 4)
        assert len(stopped) == 4
        assert ReplicaID(f"{n0}_0", d_id) not in stopped
        assert ReplicaID(f"{n2}_0", d_id) not in stopped

    def test_a_launching_replica_holds_its_floor(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (2, {ZONE: "a"}), b1: (2, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        scheduler.on_replica_running(ReplicaID("a_0", d_id), a1)
        scheduler.on_replica_running(ReplicaID("a_1", d_id), a1)
        assert _place(scheduler, d_id, ["launching"]) == {"launching": b1}

        assert ReplicaID("launching", d_id) not in _downscale(scheduler, d_id, 1)

    def test_replicas_without_a_node_stop_first(self):
        n1, n2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {n1: (4, {}), n2: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
        )
        scheduler.on_replica_running(ReplicaID("on_n1", d_id), n1)
        scheduler.on_replica_running(ReplicaID("on_n2", d_id), n2)
        scheduler.on_replica_recovering(ReplicaID("recovering", d_id))

        assert _downscale(scheduler, d_id, 1) == {ReplicaID("recovering", d_id)}

    def test_asking_for_more_stops_than_replicas_stops_them_all(self):
        n1, n2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {n1: (4, {}), n2: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
        )
        scheduler.on_replica_running(ReplicaID("on_n1", d_id), n1)
        scheduler.on_replica_running(ReplicaID("on_n2", d_id), n2)

        with mock.patch("ray.serve._private.deployment_scheduler.logger") as log:
            stopped = _downscale(scheduler, d_id, 3)
        assert stopped == {ReplicaID("on_n1", d_id), ReplicaID("on_n2", d_id)}
        assert not any("gave way" in str(c) for c in log.info.call_args_list)


def _zone_compaction_scheduler(layout, rules):
    d_id = DeploymentID(name="deployment1")
    filler_id = DeploymentID(name="filler")
    cache = MockClusterNodeInfoCache()
    for node_id, (zone, _, _) in layout.items():
        cache.add_node(node_id, {"CPU": 2}, {ZONE: zone})
    scheduler = _compaction_scheduler(cache)
    for dep, cpus in ((d_id, 1), (filler_id, 0)):
        scheduler.on_deployment_created(dep, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            dep, rconfig(ray_actor_options={"num_cpus": cpus})
        )
    scheduler._deployments[d_id].rules = tuple(rules)
    for node_id, (_, replicas, has_filler) in layout.items():
        for i in range(replicas):
            scheduler.on_replica_running(ReplicaID(f"{node_id}_{i}", d_id), node_id)
        if has_filler:
            scheduler.on_replica_running(ReplicaID(node_id, filler_id), node_id)
    return scheduler


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
class TestCompactionKeepsRules:
    def test_doesnt_empty_the_only_node_of_a_zone_the_floor_needs(self):
        a1, b1 = _hex(1), _hex(2)
        layout = {a1: ("a", 1, False), b1: ("b", 1, False)}

        scheduler = _zone_compaction_scheduler(layout, [])
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == a1

        scheduler = _zone_compaction_scheduler(
            layout, [MinTopologyDomainsConstraint(ZONE, 2)]
        )
        assert scheduler.get_node_to_compact(allow_new_compaction=True) is None

    def test_moves_a_replica_within_the_zone_it_holds(self):
        a1, a2, b1 = _hex(1), _hex(2), _hex(3)
        scheduler = _zone_compaction_scheduler(
            {a1: ("a", 1, False), a2: ("a", 0, True), b1: ("b", 1, False)},
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == a1

    def test_replacement_keeps_the_zone_its_replica_leaves(self):
        a1, b1, b2 = _hex(1), _hex(2), _hex(3)
        scheduler = _zone_compaction_scheduler(
            {a1: ("a", 1, False), b1: ("b", 1, False), b2: ("b", 0, True)},
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == b1

        d_id = DeploymentID(name="deployment1")
        replacement = _request(ReplicaID("replacement", d_id))
        scheduler.schedule(upscales={d_id: [replacement]}, downscales={})
        assert _target_node(replacement) == b2

    def test_a_floor_the_node_doesnt_hold_doesnt_block_compaction(self):
        a1, a2, b1, c1 = _hex(1), _hex(2), _hex(3), _hex(4)
        scheduler = _zone_compaction_scheduler(
            {
                a1: ("a", 1, False),
                a2: ("a", 1, False),
                b1: ("b", 1, False),
                c1: ("c", 0, False),
            },
            [MinTopologyDomainsConstraint(ZONE, 3)],
        )
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == a1

    def test_may_empty_a_zone_the_floor_doesnt_need(self):
        a1, b1, c1 = _hex(1), _hex(2), _hex(3)
        scheduler = _zone_compaction_scheduler(
            {a1: ("a", 1, False), b1: ("b", 1, False), c1: ("c", 1, False)},
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        assert scheduler.get_node_to_compact(allow_new_compaction=True)[0] == a1


def test_topology_spread_option_becomes_rules():
    d_id = DeploymentID(name="deployment1")
    scheduler = _compaction_scheduler(MockClusterNodeInfoCache())
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        d_id,
        rconfig(
            topology_spread=[
                {"label_key": ZONE, "min_domains": 2},
                {"label_key": MARKET, "min_domains": 1},
                {"label_key": RAY_NODE_ID_LABEL, "min_domains": 3},
            ]
        ),
    )
    assert [rule.describe() for rule in scheduler._deployments[d_id].rules] == [
        "topology_spread[ray.io/availability-zone>=2]",
        "topology_spread[ray.io/node-id>=3]",
    ]

    scheduler.on_deployment_deployed(d_id, rconfig())
    assert scheduler._deployments[d_id].rules == ()

    scheduler.on_deployment_deployed(
        d_id,
        rconfig(
            topology_spread=[
                {
                    "label_key": ZONE,
                    "min_domains": 2,
                    "required": True,
                    "wait_timeout_s": 60,
                }
            ]
        ),
    )
    (rule,) = scheduler._deployments[d_id].rules
    assert rule.required and rule.wait_timeout_s == 60


class TestMinReplicaNodes:
    @staticmethod
    def _rules(min_nodes, replica_config, **flags):
        d_id = DeploymentID(name="deployment1")
        scheduler = _compaction_scheduler(MockClusterNodeInfoCache())
        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        with mock.patch(
            "ray.serve._private.deployment_scheduler.RAY_SERVE_MIN_REPLICA_NODES",
            min_nodes,
        ):
            scheduler.on_deployment_deployed(d_id, replica_config, **flags)
        return [rule.describe() for rule in scheduler._deployments[d_id].rules]

    def test_default_of_one_adds_no_rule(self):
        assert self._rules(1, rconfig()) == []

    def test_applies_to_deployments_without_topology_spread(self):
        assert self._rules(2, rconfig()) == ["topology_spread[ray.io/node-id>=2]"]
        assert self._rules(
            2,
            rconfig(
                placement_group_bundles=[{"CPU": 1}],
                placement_group_strategy="STRICT_PACK",
            ),
        ) == ["topology_spread[ray.io/node-id>=2]"]

    def test_topology_spread_replaces_it(self):
        zones = [{"label_key": ZONE, "min_domains": 2}]
        assert self._rules(3, rconfig(topology_spread=zones)) == [
            "topology_spread[ray.io/availability-zone>=2]"
        ]
        assert self._rules(3, rconfig(topology_spread=[])) == []

    def test_exempt_deployments(self):
        assert self._rules(2, rconfig(), is_gang=True) == []
        zones = [{"label_key": ZONE, "min_domains": 2}]
        assert self._rules(2, rconfig(topology_spread=zones), is_gang=True) == []
        assert self._rules(2, rconfig(), pins_replicas=True) == []
        assert self._rules(2, rconfig(placement_group_bundles=[{"CPU": 1}])) == [
            "topology_spread[ray.io/node-id>=2]"
        ]


class TestRolloutFloors:
    @staticmethod
    def _add(scheduler, d_id, name, node_id, launching):
        replica_id = ReplicaID(name, d_id)
        if launching:
            scheduler._on_replica_launching(replica_id, target_node_id=node_id)
        else:
            scheduler.on_replica_running(replica_id, node_id)

    @pytest.mark.parametrize("launching", [False, True])
    def test_outdated_replicas_dont_cover_a_floor(self, launching):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"}), b1: (4, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        scheduler.on_replica_running(ReplicaID("new_a", d_id), a1)
        self._add(scheduler, d_id, "old_b", b1, launching)

        assert _place(scheduler, d_id, ["r1"]) == {"r1": a1}

        scheduler.on_replica_stopping(ReplicaID("r1", d_id))
        scheduler.on_replicas_outdated(d_id, {ReplicaID("old_b", d_id)})
        assert _place(scheduler, d_id, ["r2"]) == {"r2": b1}

    @pytest.mark.parametrize("launching", [False, True])
    def test_stopping_an_outdated_replica_is_never_refused(self, launching):
        n1, n2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {n1: (4, {}), n2: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
        )
        scheduler.on_replica_running(ReplicaID("a", d_id), n1)
        scheduler.on_replica_running(ReplicaID("b", d_id), n1)
        self._add(scheduler, d_id, "old", n2, launching)
        scheduler.on_replicas_outdated(d_id, {ReplicaID("old", d_id)})

        assert _downscale(scheduler, d_id, 1) == {ReplicaID("old", d_id)}

    @pytest.mark.parametrize("launching", [False, True])
    def test_downscale_keeps_the_new_version_spread(self, launching):
        n1, n2, n3 = _hex(1), _hex(2), _hex(3)
        scheduler, d_id = _rules_scheduler(
            {n1: (8, {}), n2: (8, {}), n3: (8, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 3)],
        )
        for name, node_id in (
            ("old_1", n1),
            ("old_2", n1),
            ("new_1", n1),
            ("new_2", n2),
            ("new_3", n3),
        ):
            self._add(scheduler, d_id, name, node_id, launching)
        outdated = {ReplicaID("old_1", d_id), ReplicaID("old_2", d_id)}
        scheduler.on_replicas_outdated(d_id, outdated)

        assert _downscale(scheduler, d_id, 2) == outdated

    def test_outdated_set_clears(self):
        d_id = DeploymentID(name="deployment1")
        scheduler = _compaction_scheduler(MockClusterNodeInfoCache())
        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(d_id, rconfig())
        scheduler.on_replicas_outdated(d_id, {ReplicaID("old", d_id)})

        scheduler.on_replica_stopping(ReplicaID("old", d_id))
        assert not scheduler._outdated_replicas[d_id]

        scheduler.on_replicas_outdated(d_id, {ReplicaID("other", d_id)})
        scheduler.on_replicas_outdated(d_id, set())
        assert not scheduler._outdated_replicas[d_id]


def _actor_options(request: ReplicaSchedulingRequest) -> dict:
    return request.on_scheduled.call_args.args[0]._options


class TestRuleSelectors:
    def test_rule_tiers_go_to_ray_core(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (2, {ZONE: "a"}), b1: (2, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)

        request = _request(ReplicaID("r1", d_id))
        scheduler.schedule(upscales={d_id: [request]}, downscales={})
        options = _actor_options(request)
        assert options["label_selector"] == {ZONE: ["exists()", "!in(a)"]}
        assert options["fallback_strategy"] == [{"label_selector": {}}]

    def test_rules_merge_into_the_replicas_own_selectors(self):
        a1, b1, c1 = _hex(1), _hex(2), _hex(3)
        scheduler, d_id = _rules_scheduler(
            {a1: (2, {ZONE: "a"}), b1: (2, {ZONE: "b"}), c1: (2, {ZONE: "c"})},
            [MinTopologyDomainsConstraint(ZONE, 2)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)

        request = _request(ReplicaID("r1", d_id))
        request.actor_options = {
            "label_selector": {ZONE: "in(a,b)"},
            "fallback_strategy": [{"label_selector": {ZONE: "c"}}],
        }
        scheduler.schedule(upscales={d_id: [request]}, downscales={})
        options = _actor_options(request)
        assert options["label_selector"] == {ZONE: ["in(a,b)", "exists()", "!in(a)"]}
        assert options["fallback_strategy"] == [
            {"label_selector": {ZONE: ["c", "exists()", "!in(a)"]}},
            {"label_selector": {ZONE: "in(a,b)"}},
            {"label_selector": {ZONE: "c"}},
        ]

    def test_deployments_without_rules_keep_their_options(self):
        scheduler, d_id = _rules_scheduler({_hex(1): (2, {})}, [])
        request = _request(ReplicaID("r1", d_id))
        request.actor_options = {"label_selector": {ZONE: "a"}}
        scheduler.schedule(upscales={d_id: [request]}, downscales={})
        options = _actor_options(request)
        assert options["label_selector"] == {ZONE: "a"}
        assert "fallback_strategy" not in options


class TestRequiredFloors:
    @staticmethod
    def _scheduled(request) -> bool:
        return request.on_scheduled.called

    def test_holds_only_the_replicas_the_floor_needs(self):
        a1, a2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"}), a2: (4, {ZONE: "a"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        requests = [_request(ReplicaID(f"r{i}", d_id)) for i in range(3)]
        scheduler.schedule(upscales={d_id: requests}, downscales={})

        assert [self._scheduled(r) for r in requests] == [True, False, True]
        assert scheduler._held_replicas[d_id] == {ReplicaID("r1", d_id)}
        assert ReplicaID("r1", d_id) in scheduler._pending_replicas[d_id]

    def test_held_set_clears_once_nothing_waits(self):
        a1 = _hex(1)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        scheduler.schedule(
            upscales={d_id: [_request(ReplicaID("r1", d_id))]}, downscales={}
        )
        assert scheduler._held_replicas[d_id] == {ReplicaID("r1", d_id)}

        scheduler.on_replica_stopping(ReplicaID("r1", d_id))
        assert not scheduler._held_replicas[d_id]
        scheduler.schedule(upscales={}, downscales={})
        assert not scheduler._held_replicas

    def test_held_replica_places_once_the_domain_joins(self):
        a1, b1 = _hex(1), _hex(2)
        cache = MockClusterNodeInfoCache()
        cache.add_node(a1, {"CPU": 4}, {ZONE: "a"})
        scheduler = _compaction_scheduler(cache)
        d_id = DeploymentID(name="deployment1")
        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 1})
        )
        scheduler._deployments[d_id].rules = (
            MinTopologyDomainsConstraint(ZONE, 2, required=True),
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)

        request = _request(ReplicaID("r1", d_id))
        scheduler.schedule(upscales={d_id: [request]}, downscales={})
        assert not request.on_scheduled.called

        cache.add_node(b1, {"CPU": 4}, {ZONE: "b"})
        scheduler.schedule(upscales={}, downscales={})
        assert _target_node(request) == b1
        assert not scheduler._held_replicas[d_id]

    def test_a_full_new_zone_holds_the_replica(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"}), b1: (0, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        request = _request(ReplicaID("r1", d_id))
        scheduler.schedule(upscales={d_id: [request]}, downscales={})
        assert not request.on_scheduled.called

    def test_downscale_keeps_a_replica_in_each_required_zone(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"}), b1: (4, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        scheduler.on_replica_running(ReplicaID("a_0", d_id), a1)
        scheduler.on_replica_running(ReplicaID("a_1", d_id), a1)
        scheduler.on_replica_running(ReplicaID("b_0", d_id), b1)
        scheduler.on_replica_running(ReplicaID("b_1", d_id), b1)

        stopped = _downscale(scheduler, d_id, 2)
        assert len(stopped) == 2
        assert {r.unique_id[0] for r in stopped} == {"a", "b"}


class TestRequiredWaitTimeout:
    def test_held_replica_places_after_the_rules_wait_timeout(self):
        a1 = _hex(1)
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id = _rules_scheduler(
                {a1: (4, {ZONE: "a"})},
                [
                    MinTopologyDomainsConstraint(
                        ZONE, 2, required=True, wait_timeout_s=60
                    )
                ],
            )
            scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
            request = _request(ReplicaID("r1", d_id))
            scheduler.schedule(upscales={d_id: [request]}, downscales={})
            assert not request.on_scheduled.called

            timer.advance(59)
            scheduler.schedule(upscales={}, downscales={})
            assert not request.on_scheduled.called

            timer.advance(1)
            scheduler.schedule(upscales={}, downscales={})
            assert _target_node(request) == a1
            assert ReplicaID("r1", d_id) not in scheduler._held_since

    def test_no_timeout_waits_forever(self):
        a1 = _hex(1)
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id = _rules_scheduler(
                {a1: (4, {ZONE: "a"})},
                [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
            )
            scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
            request = _request(ReplicaID("r1", d_id))
            scheduler.schedule(upscales={d_id: [request]}, downscales={})
            timer.advance(10**6)
            scheduler.schedule(upscales={}, downscales={})
            assert not request.on_scheduled.called

    def test_only_the_timed_out_rule_gives_way(self):
        a1, a2 = _hex(1), _hex(2)
        slice_key = "ray.io/tpu-slice-name"
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id = _rules_scheduler(
                {
                    a1: (4, {ZONE: "a", slice_key: "s1"}),
                    a2: (4, {ZONE: "a", slice_key: "s2"}),
                },
                [
                    MinTopologyDomainsConstraint(
                        ZONE, 2, required=True, wait_timeout_s=10
                    ),
                    MinTopologyDomainsConstraint(slice_key, 2, required=True),
                ],
            )
            scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
            request = _request(ReplicaID("r1", d_id))
            scheduler.schedule(upscales={d_id: [request]}, downscales={})
            assert not request.on_scheduled.called

            timer.advance(100)
            scheduler.schedule(upscales={}, downscales={})
            assert _target_node(request) == a2

    def test_timeout_logs_once_while_another_rule_holds_the_replica(self):
        a1 = _hex(1)
        slice_key = "ray.io/tpu-slice-name"
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id = _rules_scheduler(
                {a1: (4, {ZONE: "a", slice_key: "s1"})},
                [
                    MinTopologyDomainsConstraint(
                        ZONE, 2, required=True, wait_timeout_s=10
                    ),
                    MinTopologyDomainsConstraint(slice_key, 2, required=True),
                ],
            )
            scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
            request = _request(ReplicaID("r1", d_id))
            scheduler.schedule(upscales={d_id: [request]}, downscales={})

            timer.advance(100)
            with mock.patch("ray.serve._private.deployment_scheduler.logger") as log:
                for _ in range(3):
                    scheduler.schedule(upscales={}, downscales={})
            assert not request.on_scheduled.called
            messages = [c.args[0] for c in log.info.call_args_list]
            assert sum("gave way for it" in m for m in messages) == 1

    def test_probe_keeps_asking_after_the_rule_times_out(self):
        a1 = _hex(1)
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id = _rules_scheduler(
                {a1: (4, {ZONE: "a"})},
                [
                    MinTopologyDomainsConstraint(
                        ZONE, 2, required=True, wait_timeout_s=60
                    )
                ],
            )
            scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
            request = _request(ReplicaID("r1", d_id))
            scheduler.schedule(upscales={d_id: [request]}, downscales={})
            probe = scheduler._probes[d_id]

            timer.advance(60)
            scheduler.schedule(upscales={}, downscales={})
            assert _target_node(request) == a1
            assert scheduler._probes[d_id] is probe
            assert probe.label_selector == {ZONE: ["exists()", "!in(a)"]}

    def test_probe_drops_a_rule_the_held_replica_waited_out(self):
        a1 = _hex(1)
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id = _rules_scheduler(
                {a1: (4, {ZONE: "a"})},
                [
                    MinTopologyDomainsConstraint(
                        ZONE, 2, required=True, wait_timeout_s=10
                    ),
                    MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2, required=True),
                ],
            )
            scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
            request = _request(ReplicaID("r1", d_id))
            scheduler.schedule(upscales={d_id: [request]}, downscales={})
            assert scheduler._probes[d_id].label_selector == {
                ZONE: ["exists()", "!in(a)"],
                RAY_NODE_ID_LABEL: f"!in({a1})",
            }

            timer.advance(10)
            scheduler.schedule(upscales={}, downscales={})
            assert not request.on_scheduled.called
            assert scheduler._probes[d_id].label_selector == {
                RAY_NODE_ID_LABEL: f"!in({a1})"
            }

    def test_a_newer_replica_doesnt_take_the_hold(self):
        a1 = _hex(1)
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id = _rules_scheduler(
                {a1: (4, {ZONE: "a"})},
                [
                    MinTopologyDomainsConstraint(
                        ZONE, 2, required=True, wait_timeout_s=10
                    )
                ],
            )
            scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
            first = _request(ReplicaID("r9", d_id))
            scheduler.schedule(upscales={d_id: [first]}, downscales={})
            timer.advance(5)
            second = _request(ReplicaID("r1", d_id))
            scheduler.schedule(upscales={d_id: [second]}, downscales={})
            assert scheduler._held_replicas[d_id] == {ReplicaID("r9", d_id)}
            assert not first.on_scheduled.called
            assert _target_node(second) == a1

            timer.advance(5)
            scheduler.schedule(upscales={}, downscales={})
            assert _target_node(first) == a1

    def test_stopping_a_held_replica_forgets_its_wait(self):
        a1 = _hex(1)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        scheduler.schedule(
            upscales={d_id: [_request(ReplicaID("r1", d_id))]}, downscales={}
        )
        assert ReplicaID("r1", d_id) in scheduler._held_since
        scheduler.on_replica_stopping(ReplicaID("r1", d_id))
        assert ReplicaID("r1", d_id) not in scheduler._held_since


class TestDomainProbes:
    def test_probe_asks_for_the_missing_domain(self):
        a1 = _hex(1)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
            num_cpus=2,
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        scheduler.schedule(
            upscales={d_id: [_request(ReplicaID("r1", d_id), num_cpus=2)]},
            downscales={},
        )

        probe = scheduler._probes[d_id]
        assert probe.label_selector == {ZONE: ["exists()", "!in(a)"]}
        assert probe.resources["CPU"] == 2

        scheduler.schedule(upscales={}, downscales={})
        assert scheduler._probes[d_id] is probe

    def test_probe_restarts_when_its_request_changes(self):
        a1, b1 = _hex(1), _hex(2)
        rule = MinTopologyDomainsConstraint(ZONE, 3, required=True)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"}), b1: (0, {ZONE: "b"})}, [rule]
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        scheduler.schedule(
            upscales={d_id: [_request(ReplicaID("r1", d_id))]}, downscales={}
        )
        first = scheduler._probes[d_id]
        assert first.label_selector == {ZONE: ["exists()", "!in(a)"]}

        scheduler.on_replica_running(ReplicaID("r2", d_id), b1)
        scheduler.schedule(upscales={}, downscales={})
        second = scheduler._probes[d_id]
        assert first.killed
        assert second.label_selector == {ZONE: ["exists()", "!in(a,b)"]}

        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 2})
        )
        scheduler._deployments[d_id].rules = (rule,)
        scheduler.schedule(upscales={}, downscales={})
        assert second.killed
        assert scheduler._probes[d_id].resources["CPU"] == 2

    def test_landed_probe_leaves_room_for_the_held_replica(self):
        a1, b1 = _hex(1), _hex(2)
        cache = MockClusterNodeInfoCache()
        cache.add_node(a1, {"CPU": 4}, {ZONE: "a"})
        scheduler = _compaction_scheduler(cache)
        d_id = DeploymentID(name="deployment1")
        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id, rconfig(ray_actor_options={"num_cpus": 1})
        )
        scheduler._deployments[d_id].rules = (
            MinTopologyDomainsConstraint(ZONE, 2, required=True),
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        request = _request(ReplicaID("r1", d_id))
        scheduler.schedule(upscales={d_id: [request]}, downscales={})
        probe = scheduler._probes[d_id]

        cache.add_node(b1, {"CPU": 4}, {ZONE: "b"})
        probe.node = b1
        scheduler.schedule(upscales={}, downscales={})
        assert _target_node(request) == b1
        assert probe.killed
        assert d_id not in scheduler._probes

    def test_landed_probe_keeps_its_room_for_the_held_replica(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        cache = scheduler._cluster_node_info_cache
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        request = _request(ReplicaID("r1", d_id))
        scheduler.schedule(upscales={d_id: [request]}, downscales={})
        probe = scheduler._probes[d_id]

        cache.add_node(b1, {"CPU": 1}, {ZONE: "b"})
        cache.set_available_resources_per_node(b1, {"CPU": 0})
        probe.node = b1
        scheduler.schedule(upscales={}, downscales={})
        scheduler.schedule(upscales={}, downscales={})

        assert probe.killed
        assert d_id not in scheduler._probes
        assert _target_node(request) == b1
        assert d_id not in scheduler._landed_probes

    def test_landed_probe_room_counts_for_a_while(self):
        b1 = _hex(2)
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id = _rules_scheduler({b1: (1, {ZONE: "b"})}, [])
            scheduler._cluster_node_info_cache.set_available_resources_per_node(
                b1, {"CPU": 0}
            )
            scheduler._landed_probes[d_id] = LandedProbe(b1, {"CPU": 1}, 0)
            assert scheduler._get_available_resources_per_node()[b1]["CPU"] == 1

            timer.advance(LANDED_PROBE_ROOM_TTL_S)
            assert scheduler._get_available_resources_per_node()[b1]["CPU"] == 0

    def test_probe_asks_for_every_unmet_required_rule(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {
                a1: (4, {ZONE: "a", MARKET: "spot"}),
                b1: (4, {ZONE: "b", MARKET: "spot"}),
            },
            [
                MinTopologyDomainsConstraint(ZONE, 2, required=True),
                MinTopologyDomainsConstraint(MARKET, 2, required=True),
            ],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        request = _request(ReplicaID("r1", d_id))
        scheduler.schedule(upscales={d_id: [request]}, downscales={})

        assert not request.on_scheduled.called
        assert scheduler._probes[d_id].label_selector == {
            ZONE: ["exists()", "!in(a)"],
            MARKET: ["exists()", "!in(spot)"],
        }

    def test_dead_probe_is_replaced(self):
        a1 = _hex(1)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        scheduler.schedule(
            upscales={d_id: [_request(ReplicaID("r1", d_id))]}, downscales={}
        )
        first = scheduler._probes[d_id]
        first.is_dead = True
        scheduler.schedule(upscales={}, downscales={})

        assert first.killed
        assert scheduler._probes[d_id] is not first

    def test_no_probe_while_a_missing_domain_has_room(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"}), b1: (4, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        scheduler.on_replica_running(ReplicaID("r1", d_id), a1)
        scheduler.schedule(upscales={}, downscales={})
        assert d_id not in scheduler._probes

    def test_no_probe_while_replicas_recover(self):
        a1 = _hex(1)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        scheduler.on_replica_recovering(ReplicaID("r0", d_id))
        scheduler.on_replica_recovering(ReplicaID("r1", d_id))
        scheduler.schedule(upscales={}, downscales={})
        assert d_id not in scheduler._probes

    def test_probe_avoids_the_node_being_compacted(self):
        a1, a2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"}), a2: (0, {ZONE: "a"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        scheduler._compacting_node = CompactingNodeInfo(
            target_node_id=a2,
            start_timestamp_s=0,
            cached_running_replicas_on_target_node=set(),
        )
        scheduler.schedule(
            upscales={d_id: [_request(ReplicaID("r1", d_id))]}, downscales={}
        )
        assert scheduler._probes[d_id].label_selector == {
            ZONE: ["exists()", "!in(a)"],
            RAY_NODE_ID_LABEL: f"!in({a2})",
        }

    def test_no_probe_once_required_floors_hold(self):
        a1, b1 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"}), b1: (4, {ZONE: "b"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        _place(scheduler, d_id, ["r1", "r2"])
        assert d_id not in scheduler._probes

    def test_best_effort_floors_never_probe(self):
        scheduler, d_id = _rules_scheduler(
            {_hex(1): (4, {ZONE: "a"})}, [MinTopologyDomainsConstraint(ZONE, 2)]
        )
        _place(scheduler, d_id, ["r1", "r2"])
        assert d_id not in scheduler._probes

    def test_deleting_the_deployment_removes_its_probe(self):
        a1 = _hex(1)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"})},
            [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
        scheduler.schedule(
            upscales={d_id: [_request(ReplicaID("r1", d_id))]}, downscales={}
        )
        probe = scheduler._probes[d_id]
        scheduler.on_replica_stopping(ReplicaID("r0", d_id))
        scheduler.on_replica_stopping(ReplicaID("r1", d_id))
        scheduler.on_deployment_deleted(d_id)
        assert probe.killed


def test_unmet_rules_are_recorded():
    a1, b1 = _hex(1), _hex(2)
    zone = MinTopologyDomainsConstraint(ZONE, 2)
    nodes = MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)
    scheduler, d_id = _rules_scheduler(
        {a1: (4, {ZONE: "a"}), b1: (4, {ZONE: "b"})}, [zone, nodes]
    )
    scheduler._cluster_node_info_cache.set_available_resources_per_node(b1, {"CPU": 0})
    _place(scheduler, d_id, ["r1", "r2"])
    assert scheduler.get_unmet_rules(d_id) == [zone.describe(), nodes.describe()]

    scheduler.on_replica_stopping(ReplicaID("r2", d_id))
    scheduler._deployments[d_id].rules = ()
    scheduler.schedule(upscales={}, downscales={})
    assert scheduler.get_unmet_rules(d_id) == []


def test_rule_metrics_report_covered_domains_next_to_the_floor():
    a1, b1 = _hex(1), _hex(2)
    zone = MinTopologyDomainsConstraint(ZONE, 3)
    scheduler, d_id = _rules_scheduler(
        {a1: (4, {ZONE: "a"}), b1: (4, {ZONE: "b"})}, [zone]
    )
    scheduler._covered_domains_gauge = Mock()
    scheduler._floor_domains_gauge = Mock()
    scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
    scheduler.on_replica_running(ReplicaID("r1", d_id), a1)
    scheduler.on_replica_running(ReplicaID("r2", d_id), a1)
    scheduler.schedule(upscales={}, downscales={})

    tags = {
        "deployment": d_id.name,
        "application": d_id.app_name,
        "rule": zone.describe(),
    }
    scheduler._covered_domains_gauge.set.assert_called_with(1, tags=tags)
    scheduler._floor_domains_gauge.set.assert_called_with(2, tags=tags)


def test_rule_metrics_zero_rules_the_deployment_drops():
    a1, b1 = _hex(1), _hex(2)
    zone = MinTopologyDomainsConstraint(ZONE, 2)
    nodes = MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)
    scheduler, d_id = _rules_scheduler(
        {a1: (4, {ZONE: "a"}), b1: (4, {ZONE: "b"})}, [zone]
    )
    covered = scheduler._covered_domains_gauge = Mock()
    floor = scheduler._floor_domains_gauge = Mock()
    scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
    scheduler.schedule(upscales={}, downscales={})

    def tags(rule):
        return {
            "deployment": d_id.name,
            "application": d_id.app_name,
            "rule": rule.describe(),
        }

    scheduler._deployments[d_id].rules = (nodes,)
    scheduler.schedule(upscales={}, downscales={})
    covered.set.assert_any_call(0, tags=tags(zone))
    floor.set.assert_any_call(0, tags=tags(zone))

    covered.reset_mock()
    scheduler.schedule(upscales={}, downscales={})
    assert mock.call(0, tags=tags(zone)) not in covered.set.call_args_list

    scheduler.on_replica_stopping(ReplicaID("r0", d_id))
    scheduler.on_deployment_deleted(d_id)
    covered.set.assert_called_with(0, tags=tags(nodes))
    floor.set.assert_called_with(0, tags=tags(nodes))


class TestRebalancePlan:
    def test_moves_a_doubled_up_replica_to_a_node_that_joined(self):
        w1, w2, w3 = _hex(1), _hex(2), _hex(3)
        scheduler, d_id = _rules_scheduler(
            {w1: (4, {}), w2: (4, {}), w3: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 3)],
        )
        scheduler.on_replica_running(ReplicaID("r1", d_id), w1)
        scheduler.on_replica_running(ReplicaID("r2", d_id), w2)
        scheduler.on_replica_running(ReplicaID("r3", d_id), w1)

        move = scheduler.plan_rebalance_move(d_id)
        assert move.replica_id == ReplicaID("r1", d_id)
        assert (move.source_node_id, move.target_node_id) == (w1, w3)

    def test_no_move_once_floors_hold(self):
        w1, w2, w3 = _hex(1), _hex(2), _hex(3)
        scheduler, d_id = _rules_scheduler(
            {w1: (4, {}), w2: (4, {}), w3: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 3)],
        )
        for i, node_id in enumerate((w1, w2, w3, w1)):
            scheduler.on_replica_running(ReplicaID(f"r{i}", d_id), node_id)
        with mock.patch.object(scheduler, "_select_node_in_tiers") as select:
            assert scheduler.plan_rebalance_move(d_id) is None
        select.assert_not_called()

    def test_builds_one_context_per_scan(self):
        w1, w2, w3 = _hex(1), _hex(2), _hex(3)
        scheduler, d_id = _rules_scheduler(
            {w1: (4, {}), w2: (4, {}), w3: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 3)],
        )
        for i, node_id in enumerate((w1, w2, w1, w2)):
            scheduler.on_replica_running(ReplicaID(f"r{i}", d_id), node_id)
        with mock.patch.object(
            scheduler, "_context_for", wraps=scheduler._context_for
        ) as context_for:
            assert scheduler.plan_rebalance_move(d_id) is not None
        assert context_for.call_count == 1

    def test_loose_placement_group_deployments_never_move(self):
        w1, w2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler({w1: (4, {}), w2: (4, {})}, [])
        scheduler.on_deployment_deployed(
            d_id,
            rconfig(
                placement_group_bundles=[{"CPU": 1}],
                placement_group_strategy="SPREAD",
            ),
        )
        scheduler._deployments[d_id].rules = (
            MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2),
        )
        scheduler.on_replica_running(ReplicaID("r1", d_id), w1)
        scheduler.on_replica_running(ReplicaID("r2", d_id), w1)
        assert scheduler.plan_rebalance_move(d_id) is None

    def test_never_trades_an_earlier_rule_for_a_later_one(self):
        a1, a2, b1 = _hex(1), _hex(2), _hex(3)
        scheduler, d_id = _rules_scheduler(
            {a1: (4, {ZONE: "a"}), a2: (4, {ZONE: "a"}), b1: (1, {ZONE: "b"})},
            [
                MinTopologyDomainsConstraint(ZONE, 2),
                MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 3),
            ],
        )
        scheduler.on_replica_running(ReplicaID("a", d_id), a1)
        scheduler.on_replica_running(ReplicaID("b", d_id), b1)
        assert scheduler.plan_rebalance_move(d_id) is None

        scheduler.on_replica_running(ReplicaID("c", d_id), a1)
        move = scheduler.plan_rebalance_move(d_id)
        assert (move.source_node_id, move.target_node_id) == (a1, a2)

    def test_needs_room_on_the_target(self):
        w1, w2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {w1: (4, {}), w2: (0, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
        )
        scheduler.on_replica_running(ReplicaID("r1", d_id), w1)
        scheduler.on_replica_running(ReplicaID("r2", d_id), w1)
        assert scheduler.plan_rebalance_move(d_id) is None

    def test_deployments_without_rules_never_move(self):
        w1, w2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler({w1: (4, {}), w2: (4, {})}, [])
        scheduler.on_replica_running(ReplicaID("r1", d_id), w1)
        scheduler.on_replica_running(ReplicaID("r2", d_id), w1)
        assert scheduler.plan_rebalance_move(d_id) is None


class TestRebalanceMoves:
    @staticmethod
    def _two_node_move():
        w1, w2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {w1: (4, {}), w2: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
        )
        scheduler.on_replica_running(ReplicaID("r1", d_id), w1)
        scheduler.on_replica_running(ReplicaID("r2", d_id), w1)
        move = scheduler.plan_rebalance_move(d_id)
        assert (move.replica_id, move.target_node_id) == (ReplicaID("r1", d_id), w2)
        return scheduler, d_id, move

    def test_replacement_goes_to_the_planned_node(self):
        scheduler, d_id, move = self._two_node_move()
        scheduler.start_rebalance_move(move)
        assert scheduler.get_replicas_to_move() == {d_id: {move.replica_id}}

        replacement = _request(ReplicaID("r3", d_id))
        scheduler.schedule(upscales={d_id: [replacement]}, downscales={})
        assert _target_node(replacement) == move.target_node_id
        assert _actor_options(replacement)["label_selector"] == {
            RAY_NODE_ID_LABEL: move.target_node_id
        }

        scheduler.on_replica_running(ReplicaID("r3", d_id), move.target_node_id)
        scheduler.on_replica_stopping(move.replica_id)
        assert scheduler.get_replicas_to_move() == {}
        assert not scheduler._num_failed_moves[d_id]

    def test_replacement_keeps_the_replicas_fallbacks(self):
        scheduler, d_id, move = self._two_node_move()
        scheduler.start_rebalance_move(move)
        replacement = _request(ReplicaID("r3", d_id))
        replacement.actor_options = {
            "label_selector": {MARKET: "spot"},
            "fallback_strategy": [{"label_selector": {MARKET: "on-demand"}}],
        }
        scheduler.schedule(upscales={d_id: [replacement]}, downscales={})
        options = _actor_options(replacement)
        pin = {RAY_NODE_ID_LABEL: move.target_node_id}
        assert options["label_selector"] == {MARKET: "spot", **pin}
        assert options["fallback_strategy"] == [
            {"label_selector": {MARKET: "on-demand", **pin}}
        ]

    def test_full_target_cancels_the_move(self):
        scheduler, d_id, move = self._two_node_move()
        scheduler.start_rebalance_move(move)
        scheduler._cluster_node_info_cache.set_available_resources_per_node(
            move.target_node_id, {"CPU": 0}
        )
        replacement = _request(ReplicaID("r3", d_id))
        stops = scheduler.schedule(upscales={d_id: [replacement]}, downscales={})

        assert not replacement.on_scheduled.called
        assert stops == {d_id: {ReplicaID("r3", d_id)}}
        assert scheduler.get_replicas_to_move() == {}
        assert scheduler._num_failed_moves[d_id] == 1
        assert scheduler._next_move_timestamp_s[d_id] > 0
        assert scheduler.schedule(upscales={}, downscales={}) == {}

    def test_failed_replacement_launch_keeps_the_move(self):
        scheduler, d_id, move = self._two_node_move()
        scheduler.start_rebalance_move(move)
        attempts = []

        class FailingActorClass(MockActorClass):
            def remote(self, *args):
                attempts.append(args)
                raise RuntimeError("Simulated actor creation failure")

        replacement = _request(ReplicaID("r3", d_id))
        replacement.actor_def = FailingActorClass()
        scheduler.schedule(upscales={d_id: [replacement]}, downscales={})

        assert len(attempts) == 1
        assert scheduler.get_replicas_to_move() == {d_id: {move.replica_id}}

    def test_move_times_out(self):
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id, move = self._two_node_move()
            scheduler.start_rebalance_move(move)
            timer.advance(RAY_SERVE_COMPACTION_TIMEOUT_S)
            scheduler.schedule(upscales={}, downscales={})
            assert scheduler.get_replicas_to_move() == {}
            assert scheduler._next_move_timestamp_s[d_id] == timer.time() + 2

    @pytest.mark.parametrize("running", [False, True])
    def test_timed_out_move_stops_its_unready_replacement(self, running):
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id, move = self._two_node_move()
            scheduler.start_rebalance_move(move)
            replacement_id = ReplicaID("r3", d_id)
            scheduler.schedule(
                upscales={d_id: [_request(replacement_id)]}, downscales={}
            )
            if running:
                scheduler.on_replica_running(replacement_id, move.target_node_id)
            timer.advance(RAY_SERVE_COMPACTION_TIMEOUT_S)
            stops = scheduler.schedule(upscales={}, downscales={})

            assert stops == ({} if running else {d_id: {replacement_id}})
            assert scheduler.get_replicas_to_move() == {}

    def test_replacement_on_another_node_fails_the_move(self):
        scheduler, d_id, move = self._two_node_move()
        scheduler.start_rebalance_move(move)
        scheduler.schedule(
            upscales={d_id: [_request(ReplicaID("r3", d_id))]}, downscales={}
        )
        scheduler.on_replica_running(ReplicaID("r3", d_id), move.source_node_id)
        scheduler.on_replica_stopping(move.replica_id)

        assert scheduler.get_replicas_to_move() == {}
        assert scheduler._num_failed_moves[d_id] == 1
        assert scheduler._next_move_timestamp_s[d_id] > 0

    def test_replacement_stopping_first_cancels_the_move(self):
        scheduler, d_id, move = self._two_node_move()
        scheduler.start_rebalance_move(move)
        scheduler.schedule(
            upscales={d_id: [_request(ReplicaID("r3", d_id))]}, downscales={}
        )
        scheduler.on_replica_stopping(ReplicaID("r3", d_id))
        assert scheduler.get_replicas_to_move() == {}
        assert scheduler._num_failed_moves[d_id] == 1


class TestRebalance:
    @staticmethod
    def _doubled_up():
        w1, w2 = _hex(1), _hex(2)
        scheduler, d_id = _rules_scheduler(
            {w1: (4, {}), w2: (4, {})},
            [MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2)],
        )
        scheduler.on_replica_running(ReplicaID("r1", d_id), w1)
        scheduler.on_replica_running(ReplicaID("r2", d_id), w1)
        return scheduler, d_id

    def test_starts_one_move_per_deployment(self):
        scheduler, d_id = self._doubled_up()
        scheduler.rebalance([d_id])
        assert scheduler.get_replicas_to_move() == {d_id: {ReplicaID("r1", d_id)}}
        scheduler.rebalance([d_id])
        assert scheduler.get_replicas_to_move() == {d_id: {ReplicaID("r1", d_id)}}

    def test_a_fruitless_scan_waits_before_the_next(self):
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id = self._doubled_up()
            scheduler._cluster_node_info_cache.set_available_resources_per_node(
                _hex(2), {"CPU": 0}
            )
            scheduler.rebalance([d_id])
            assert scheduler.get_replicas_to_move() == {}

            scheduler._cluster_node_info_cache.set_available_resources_per_node(
                _hex(2), {"CPU": 4}
            )
            scheduler.rebalance([d_id])
            assert scheduler.get_replicas_to_move() == {}
            timer.advance(COMPACTION_SCAN_INTERVAL_S)
            scheduler.rebalance([d_id])
            assert scheduler.get_replicas_to_move() == {d_id: {ReplicaID("r1", d_id)}}

    def test_a_failed_move_only_pauses_its_own_deployment(self):
        scheduler, d_id = self._doubled_up()
        other_id = DeploymentID(name="other")
        scheduler.on_deployment_created(other_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            other_id, rconfig(ray_actor_options={"num_cpus": 1})
        )
        scheduler._deployments[other_id].rules = (
            MinTopologyDomainsConstraint(RAY_NODE_ID_LABEL, 2),
        )
        scheduler.on_replica_running(ReplicaID("o1", other_id), _hex(1))
        scheduler.on_replica_running(ReplicaID("o2", other_id), _hex(1))

        scheduler.rebalance([d_id])
        scheduler._fail_move(ReplicaID("r1", d_id), "test")
        scheduler.rebalance([d_id, other_id])
        assert scheduler.get_replicas_to_move() == {
            other_id: {ReplicaID("o1", other_id)}
        }

    def test_waits_out_the_backoff_after_a_failed_move(self):
        timer = MockTimer(0)
        with mock.patch("time.time", new=timer.time):
            scheduler, d_id = self._doubled_up()
            scheduler.rebalance([d_id])
            scheduler._fail_move(ReplicaID("r1", d_id), "test")

            scheduler.rebalance([d_id])
            assert scheduler.get_replicas_to_move() == {}
            timer.advance(2)
            scheduler.rebalance([d_id])
            assert scheduler.get_replicas_to_move() == {d_id: {ReplicaID("r1", d_id)}}


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_held_replicas_dont_hold_back_compaction():
    a1, a2 = _hex(1), _hex(2)
    scheduler, d_id = _rules_scheduler(
        {a1: (4, {ZONE: "a"}), a2: (4, {ZONE: "a"})},
        [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
    )
    other_id = DeploymentID(name="other")
    scheduler.on_deployment_created(other_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        other_id, rconfig(ray_actor_options={"num_cpus": 1})
    )
    scheduler.on_replica_running(ReplicaID("r0", d_id), a1)
    scheduler.on_replica_running(ReplicaID("o0", other_id), a2)

    scheduler.schedule(
        upscales={d_id: [_request(ReplicaID("r1", d_id))]}, downscales={}
    )
    assert scheduler.get_held_replicas() == {d_id: {ReplicaID("r1", d_id)}}

    assert scheduler.get_node_to_compact(allow_new_compaction=True) is not None


def test_rollout_prefers_outdated_replicas_in_uncovered_domains():
    a1, a2, b1, b2 = _hex(1), _hex(2), _hex(3), _hex(4)
    scheduler, d_id = _rules_scheduler(
        {
            a1: (4, {ZONE: "a"}),
            a2: (4, {ZONE: "a"}),
            b1: (1, {ZONE: "b"}),
            b2: (1, {ZONE: "b"}),
        },
        [MinTopologyDomainsConstraint(ZONE, 2, required=True)],
    )
    scheduler.on_replica_running(ReplicaID("new_a", d_id), a1)
    for name, node_id in (("old_a", a2), ("old_b", b1), ("old_b2", b2)):
        scheduler.on_replica_running(ReplicaID(name, d_id), node_id)
    scheduler.on_replicas_outdated(
        d_id, {ReplicaID(name, d_id) for name in ("old_a", "old_b", "old_b2")}
    )

    scheduler.schedule(upscales={}, downscales={})
    assert scheduler.get_outdated_replicas_to_prefer(d_id) == {ReplicaID("old_b", d_id)}

    scheduler.on_replica_stopping(ReplicaID("old_b", d_id))
    scheduler.schedule(upscales={}, downscales={})
    assert scheduler.get_outdated_replicas_to_prefer(d_id) == {
        ReplicaID("old_b2", d_id)
    }

    scheduler.on_replica_running(ReplicaID("new_b", d_id), b1)
    scheduler.schedule(upscales={}, downscales={})
    assert scheduler.get_outdated_replicas_to_prefer(d_id) == set()


@pytest.mark.skipif(
    not RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY, reason="Needs pack strategy."
)
def test_pack_leaves_loose_placement_groups_to_ray():
    cache = MockClusterNodeInfoCache()
    cache.add_node(_hex(1), {"CPU": 4})
    requests = []

    def create_pg(request):
        requests.append(request)
        return MockPlacementGroup(request)

    scheduler = default_impl.create_deployment_scheduler(
        cache,
        head_node_id_override="fake-head-node-id",
        create_placement_group_fn_override=create_pg,
    )
    d_id = DeploymentID(name="pg")
    scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
    scheduler.on_deployment_deployed(
        d_id,
        rconfig(
            placement_group_bundles=[{"CPU": 1}, {"CPU": 1}],
            placement_group_strategy="SPREAD",
        ),
    )
    request = _request(ReplicaID("r1", d_id))
    request.placement_group_bundles = [{"CPU": 1}, {"CPU": 1}]
    request.placement_group_strategy = "SPREAD"
    request.actor_options = {"name": "r1"}
    scheduler.schedule(upscales={d_id: [request]}, downscales={})

    assert scheduler._use_pack_strategy()
    assert [r.target_node_id for r in requests] == [None]


class TestPlacementGroupRules:
    @staticmethod
    def _scheduler(strategy):
        requests = []

        def create_pg(request):
            requests.append(request)
            return MockPlacementGroup(request)

        a1, b1 = _hex(1), _hex(2)
        cache = MockClusterNodeInfoCache()
        cache.add_node(a1, {"CPU": 4}, {ZONE: "a"})
        cache.add_node(b1, {"CPU": 4}, {ZONE: "b"})
        scheduler = default_impl.create_deployment_scheduler(
            cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=create_pg,
        )
        scheduler._create_domain_probe_fn = FakeProbe
        d_id = DeploymentID(name="pg")
        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id,
            rconfig(
                placement_group_bundles=[{"CPU": 1}, {"CPU": 1}],
                placement_group_strategy=strategy,
                topology_spread=[{"label_key": ZONE, "min_domains": 2}],
            ),
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), a1)

        request = _request(ReplicaID("r1", d_id))
        request.placement_group_bundles = [{"CPU": 1}, {"CPU": 1}]
        request.placement_group_strategy = strategy
        request.actor_options = {"name": "r1"}
        scheduler.schedule(upscales={d_id: [request]}, downscales={})
        return scheduler, requests, b1

    def test_loose_group_is_aimed_at_the_picked_node(self):
        scheduler, requests, b1 = self._scheduler("SPREAD")
        (pg_request,) = requests
        assert pg_request.target_node_id is None
        assert pg_request.bundle_label_selector == [
            {RAY_NODE_ID_LABEL: f"in({b1})"},
            {},
        ]
        assert pg_request.fallback_strategy == [
            {"bundle_label_selector": [{ZONE: ["exists()", "!in(a)"]}, {}]},
            {"bundle_label_selector": [{}, {}]},
        ]
        r1 = ReplicaID("r1", DeploymentID(name="pg"))
        assert scheduler._launching_replicas[r1.deployment_id][r1].target_node_id == b1

    def test_strict_pack_group_keeps_its_soft_target(self):
        scheduler, requests, b1 = self._scheduler("STRICT_PACK")
        (pg_request,) = requests
        assert pg_request.target_node_id == b1
        assert pg_request.bundle_label_selector == [
            {ZONE: ["exists()", "!in(a)"]},
            {},
        ]
        assert pg_request.fallback_strategy == [{"bundle_label_selector": [{}, {}]}]

    def test_strict_pack_move_replacement_is_pinned_to_the_planned_node(self):
        requests = []

        def create_pg(request):
            requests.append(request)
            return MockPlacementGroup(request)

        w1, w2 = _hex(1), _hex(2)
        cache = MockClusterNodeInfoCache()
        cache.add_node(w1, {"CPU": 4})
        cache.add_node(w2, {"CPU": 4})
        scheduler = default_impl.create_deployment_scheduler(
            cache,
            head_node_id_override="fake-head-node-id",
            create_placement_group_fn_override=create_pg,
        )
        scheduler._create_domain_probe_fn = FakeProbe
        d_id = DeploymentID(name="pg")
        bundles = [{"CPU": 1}, {"CPU": 1}]
        scheduler.on_deployment_created(d_id, SpreadDeploymentSchedulingPolicy())
        scheduler.on_deployment_deployed(
            d_id,
            rconfig(
                placement_group_bundles=bundles,
                placement_group_strategy="STRICT_PACK",
                topology_spread=[{"label_key": RAY_NODE_ID_LABEL, "min_domains": 2}],
            ),
        )
        scheduler.on_replica_running(ReplicaID("r0", d_id), w1)
        scheduler.on_replica_running(ReplicaID("r1", d_id), w1)
        move = scheduler.plan_rebalance_move(d_id)
        assert move.target_node_id == w2
        scheduler.start_rebalance_move(move)

        replacement = _request(ReplicaID("r2", d_id))
        replacement.placement_group_bundles = bundles
        replacement.placement_group_strategy = "STRICT_PACK"
        replacement.actor_options = {"name": "r2"}
        scheduler.schedule(upscales={d_id: [replacement]}, downscales={})

        (pg_request,) = requests
        assert pg_request.bundle_label_selector == [{RAY_NODE_ID_LABEL: w2}, {}]
        assert pg_request.fallback_strategy is None


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
