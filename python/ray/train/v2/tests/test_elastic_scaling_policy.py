import asyncio
import logging
import sys
from unittest.mock import MagicMock, patch

import pytest
from freezegun import freeze_time

import ray
from ray._private.accelerators.tpu import RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR
from ray.data._internal.cluster_autoscaler.base_autoscaling_coordinator import (
    ReservedResources,
    ReservedResourcesBreakdown,
    ResourceDict,
)
from ray.data._internal.cluster_autoscaler.default_autoscaling_coordinator import (
    ResourceRequestPriority,
    ResourceRequestStrategy,
)
from ray.train.v2._internal.execution.callback import ControllerCallback
from ray.train.v2._internal.execution.scaling_policy import (
    AUTOSCALING_REQUESTS_EXPIRE_TIME_S,
    AUTOSCALING_REQUESTS_INTERVAL_S,
    NoopDecision,
    ResizeDecision,
)
from ray.train.v2._internal.execution.scaling_policy.elastic import (
    ElasticScalingPolicy,
)
from ray.train.v2._internal.execution.worker_group import (
    WorkerGroupPollStatus,
    WorkerGroupState,
    WorkerStatus,
)
from ray.train.v2._internal.util import time_monotonic
from ray.train.v2.api.config import ScalingConfig


@pytest.fixture(autouse=True)
def mock_autoscaling_coordinator(monkeypatch):
    mock_coordinator = MagicMock()
    mock_coordinator._reserved_resources = None
    # Tests set ``_reserved_resources`` to the non-placement-group part.
    mock_coordinator.get_reserved_resources.remote = MagicMock(
        side_effect=lambda _: ReservedResourcesBreakdown(
            mock_coordinator._reserved_resources or {}, {}
        )
    )

    monkeypatch.setattr(
        "ray.train.v2._internal.execution.scaling_policy.autoscaling_coordinator_client.get_or_create_autoscaling_coordinator",
        lambda: mock_coordinator,
    )


@pytest.fixture(autouse=True)
def patch_ray_get():
    with patch(
        "ray.get",
        side_effect=lambda x, **_: x,
    ):
        yield


def _start_scaling_policy(policy, run_id: str = "test-run") -> None:
    policy.after_controller_start(MagicMock(run_id=run_id))


def _make_reserved(
    resources_per_worker: ResourceDict, num_nodes: int
) -> ReservedResources:
    """Build per-node reserved resources with ``num_nodes`` entries.

    Mirrors the ``ReservedResources`` returned by
    ``AutoscalingCoordinator.get_reserved_resources``.
    """
    return {f"n{i}": dict(resources_per_worker) for i in range(num_nodes)}


def _get_mock_worker_group_status(num_workers: int) -> WorkerGroupPollStatus:
    return WorkerGroupPollStatus(
        worker_statuses={
            i: WorkerStatus(running=True, error=None) for i in range(num_workers)
        },
    )


def _get_mock_worker_group_state(
    num_workers: int, start_time: float
) -> WorkerGroupState:
    return WorkerGroupState(
        start_time=start_time,
        placement_group_handle=MagicMock(),
        workers=[MagicMock() for _ in range(num_workers)],
        sync_actor=MagicMock(),
    )


@patch.object(ElasticScalingPolicy, "GET_RESERVED_RESOURCES_INTERVAL_S", 0.0)
def test_non_running_worker_group_decision():
    """Test decisions being made when the worker group is initializing/restarting.
    Ensures that the policy will resize the worker group as soon as resources are available.
    """
    min_workers, max_workers = 4, 64
    resources_per_worker = {"CPU": 8, "GPU": 1}

    scaling_config = ScalingConfig(
        num_workers=(min_workers, max_workers),
        resources_per_worker=resources_per_worker,
        use_gpu=True,
    )
    policy = ElasticScalingPolicy(scaling_config)
    _start_scaling_policy(policy)
    mock_coordinator = policy._autoscaling_coordinator

    # No resources are available at the start
    decision = policy.make_decision_for_non_running_worker_group()
    assert isinstance(decision, NoopDecision)

    # Resources for < min workers are available
    mock_coordinator._reserved_resources = _make_reserved(
        resources_per_worker, min_workers - 1
    )
    decision = policy.make_decision_for_non_running_worker_group()
    assert isinstance(decision, NoopDecision)

    # Resources for >= min workers are available
    mock_coordinator._reserved_resources = _make_reserved(
        resources_per_worker, min_workers
    )
    decision = policy.make_decision_for_non_running_worker_group()
    assert isinstance(decision, ResizeDecision)
    assert decision.num_workers == min_workers

    # Resources for >= max workers are available
    mock_coordinator._reserved_resources = _make_reserved(
        resources_per_worker, max_workers
    )
    decision = policy.make_decision_for_non_running_worker_group()
    assert isinstance(decision, ResizeDecision)
    assert decision.num_workers == max_workers


def _make_min_workers_zero_policy():
    scaling_config = ScalingConfig(
        num_workers=(0, 4),
        resources_per_worker={"CPU": 8},
        elastic_resize_monitor_interval_s=0.0,
    )
    policy = ElasticScalingPolicy(scaling_config)
    _start_scaling_policy(policy)
    return policy


@patch.object(ElasticScalingPolicy, "GET_RESERVED_RESOURCES_INTERVAL_S", 0.0)
def test_min_workers_zero_does_not_start_zero_workers():
    """With min_workers=0, the policy waits for room for one worker instead of
    starting an empty worker group."""
    policy = _make_min_workers_zero_policy()
    mock_coordinator = policy._autoscaling_coordinator

    mock_coordinator._reserved_resources = _make_reserved({"CPU": 8}, 0)
    decision = policy.make_decision_for_non_running_worker_group()
    assert isinstance(decision, NoopDecision)

    mock_coordinator._reserved_resources = _make_reserved({"CPU": 8}, 1)
    decision = policy.make_decision_for_non_running_worker_group()
    assert isinstance(decision, ResizeDecision)
    assert decision.num_workers == 1


@patch.object(ElasticScalingPolicy, "GET_RESERVED_RESOURCES_INTERVAL_S", 0.0)
def test_min_workers_zero_does_not_resize_to_zero_workers():
    """With min_workers=0, a running worker group is not resized to 0 workers
    when its reserved resources fit no worker."""
    policy = _make_min_workers_zero_policy()
    policy._autoscaling_coordinator._reserved_resources = _make_reserved({"CPU": 8}, 0)
    decision = policy.make_decision_for_running_worker_group(
        worker_group_state=_get_mock_worker_group_state(2, time_monotonic()),
        worker_group_status=_get_mock_worker_group_status(2),
    )
    assert isinstance(decision, NoopDecision)


def test_before_controller_abort():
    """Test that before_controller_abort sends a cancel request to the AutoscalingCoordinator."""
    resources_per_worker = {"CPU": 4, "GPU": 1}
    scaling_config = ScalingConfig(
        num_workers=(2, 4),
        resources_per_worker=resources_per_worker,
        use_gpu=True,
    )
    policy = ElasticScalingPolicy(scaling_config)
    _start_scaling_policy(policy)
    mock_coordinator = policy._autoscaling_coordinator

    # Call before_controller_abort and check that cancel_request is called with the requester_id
    policy.before_controller_abort()
    mock_coordinator.cancel_request.remote.assert_called_once_with(
        requester_id=policy._requester_id
    )


def test_worker_group_placement_group_registration():
    """The policy sets the worker group's placement group on start and
    clears it on shutdown, so a restarted run doesn't keep the old one."""
    policy = ElasticScalingPolicy(ScalingConfig(num_workers=(2, 4)))
    _start_scaling_policy(policy)
    mock_coordinator = policy._autoscaling_coordinator
    worker_group = MagicMock()
    placement_group = (
        worker_group.get_worker_group_state().placement_group_handle.placement_group
    )
    placement_group.id.hex.return_value = "pg-1"

    policy.after_worker_group_start(worker_group)
    mock_coordinator.set_placement_groups.remote.assert_called_once_with(
        requester_id=policy._requester_id, placement_group_ids=["pg-1"]
    )

    # Unregistering sends no ids, never ``[None]``.
    mock_coordinator.set_placement_groups.remote.reset_mock()
    policy.before_worker_group_shutdown(worker_group)
    mock_coordinator.set_placement_groups.remote.assert_called_once_with(
        requester_id=policy._requester_id, placement_group_ids=[]
    )


def test_get_reserved_resources_interval():
    """Tests that remote calls to the AutoscalingCoordinator are spaced out by a minimum time interval."""
    min_workers, max_workers = 4, 64
    resources_per_worker = {"CPU": 8, "GPU": 1}
    get_reserved_resources_interval_s = (
        ElasticScalingPolicy.GET_RESERVED_RESOURCES_INTERVAL_S
    )

    scaling_config = ScalingConfig(
        num_workers=(min_workers, max_workers),
        resources_per_worker=resources_per_worker,
        use_gpu=True,
    )
    policy = ElasticScalingPolicy(scaling_config)
    _start_scaling_policy(policy)
    mock_coordinator = policy._autoscaling_coordinator

    with freeze_time() as frozen_time:
        # No resources are available at the start
        reserved_resources = policy._get_reserved_resources()
        assert reserved_resources == {}

        # Resources for < min workers are available
        frozen_time.tick(get_reserved_resources_interval_s)
        mock_coordinator._reserved_resources = _make_reserved(
            resources_per_worker, min_workers - 1
        )
        reserved_resources = policy._get_reserved_resources()
        assert reserved_resources == _make_reserved(
            resources_per_worker, min_workers - 1
        )

        # Resources for >= min workers are available, but get_reserved_resources interval
        # has not yet passed.
        mock_coordinator._reserved_resources = _make_reserved(
            resources_per_worker, min_workers
        )
        reserved_resources = policy._get_reserved_resources()
        assert reserved_resources == _make_reserved(
            resources_per_worker, min_workers - 1
        )

        # Resources for >= min workers are available and the get_reserved_resources
        # interval has passed.
        frozen_time.tick(get_reserved_resources_interval_s)
        mock_coordinator._reserved_resources = _make_reserved(
            resources_per_worker, min_workers
        )
        reserved_resources = policy._get_reserved_resources()
        assert reserved_resources == _make_reserved(resources_per_worker, min_workers)

        # Resources for >= max workers are available but the get_reserved_resources
        # interval has not yet passed.
        mock_coordinator._reserved_resources = _make_reserved(
            resources_per_worker, max_workers
        )
        reserved_resources = policy._get_reserved_resources()
        assert reserved_resources == _make_reserved(resources_per_worker, min_workers)

        # Resources for >= max workers are available and the get_reserved_resources
        # interval has passed.
        frozen_time.tick(get_reserved_resources_interval_s)
        reserved_resources = policy._get_reserved_resources()
        assert reserved_resources == _make_reserved(resources_per_worker, max_workers)


@patch.object(ElasticScalingPolicy, "GET_RESERVED_RESOURCES_INTERVAL_S", 0.0)
def test_running_worker_group_decision():
    """Test decisions being made when the worker group is running.
    Ensures that the policy will resize the worker group when there is a change
    in available resources.
    """
    min_workers, max_workers = 4, 64
    resources_per_worker = {"CPU": 8, "GPU": 1}

    scaling_config = ScalingConfig(
        num_workers=(min_workers, max_workers),
        resources_per_worker=resources_per_worker,
        use_gpu=True,
        # NOTE: This test just asserts the policy decisions, not the monitor interval.
        elastic_resize_monitor_interval_s=0.0,
    )
    policy = ElasticScalingPolicy(scaling_config)
    _start_scaling_policy(policy)
    mock_coordinator = policy._autoscaling_coordinator

    # The worker group just started
    worker_group_state = _get_mock_worker_group_state(min_workers, time_monotonic())
    worker_group_status = _get_mock_worker_group_status(min_workers)

    # No change in resources
    mock_coordinator._reserved_resources = _make_reserved(
        resources_per_worker, min_workers
    )
    decision = policy.make_decision_for_running_worker_group(
        worker_group_state=worker_group_state,
        worker_group_status=worker_group_status,
    )
    assert isinstance(decision, NoopDecision)

    # Resources for < min workers are available
    mock_coordinator._reserved_resources = _make_reserved(
        resources_per_worker, min_workers - 1
    )
    decision = policy.make_decision_for_running_worker_group(
        worker_group_state=worker_group_state,
        worker_group_status=worker_group_status,
    )
    assert isinstance(decision, NoopDecision)

    # More resources are available.
    mock_coordinator._reserved_resources = _make_reserved(
        resources_per_worker, max_workers
    )
    decision = policy.make_decision_for_running_worker_group(
        worker_group_state=worker_group_state,
        worker_group_status=worker_group_status,
    )
    assert isinstance(decision, ResizeDecision)
    assert decision.num_workers == max_workers


def test_monitor_recently_started_worker_group():
    """Test monitor decisions being made when the worker group is running.
    Ensures that resizing decisions are not made too soon after the worker group starts.
    """
    min_workers, max_workers = 4, 64
    monitor_interval_s = 60
    resources_per_worker = {"CPU": 8, "GPU": 1}

    scaling_config = ScalingConfig(
        num_workers=(min_workers, max_workers),
        resources_per_worker=resources_per_worker,
        use_gpu=True,
        elastic_resize_monitor_interval_s=monitor_interval_s,
    )
    policy = ElasticScalingPolicy(scaling_config)
    _start_scaling_policy(policy)
    mock_coordinator = policy._autoscaling_coordinator

    with freeze_time() as frozen_time:
        # The worker group just started
        worker_group_state = _get_mock_worker_group_state(min_workers, time_monotonic())
        worker_group_status = _get_mock_worker_group_status(min_workers)

        # Advance time partway through the monitor interval
        frozen_time.tick(delta=monitor_interval_s / 2)

        # Even though there are new resources available, we should not resize yet
        # because the monitor interval has not passed since
        mock_coordinator._reserved_resources = _make_reserved(
            resources_per_worker, max_workers - 1
        )

        assert isinstance(
            policy.make_decision_for_running_worker_group(
                worker_group_state=worker_group_state,
                worker_group_status=worker_group_status,
            ),
            NoopDecision,
        )

        frozen_time.tick(delta=monitor_interval_s / 2)

        # The monitor interval has passed, should detect resources and resize
        decision = policy.make_decision_for_running_worker_group(
            worker_group_state=worker_group_state,
            worker_group_status=worker_group_status,
        )
        assert isinstance(decision, ResizeDecision)
        assert decision.num_workers == max_workers - 1


def test_monitor_long_running_worker_group():
    """Test monitor decisions being made when the worker group is running.
    Ensures that the resizing considerations are not made too frequently.
    """
    min_workers, max_workers = 4, 64
    monitor_interval_s = 60
    resources_per_worker = {"CPU": 8, "GPU": 1}

    scaling_config = ScalingConfig(
        num_workers=(min_workers, max_workers),
        resources_per_worker=resources_per_worker,
        use_gpu=True,
        elastic_resize_monitor_interval_s=monitor_interval_s,
    )
    policy = ElasticScalingPolicy(scaling_config)
    _start_scaling_policy(policy)
    mock_coordinator = policy._autoscaling_coordinator

    with freeze_time() as frozen_time:
        worker_group_state = _get_mock_worker_group_state(min_workers, time_monotonic())
        worker_group_status = _get_mock_worker_group_status(min_workers)
        mock_coordinator._reserved_resources = _make_reserved(
            resources_per_worker, min_workers
        )

        # The worker group has been running for a while at the same size
        frozen_time.tick(monitor_interval_s * 60)

        # Consider resizing.
        decision = policy.make_decision_for_running_worker_group(
            worker_group_state=worker_group_state,
            worker_group_status=worker_group_status,
        )
        assert isinstance(decision, NoopDecision)

        # We recently considered resizing, so we should wait until the next interval
        # to consider again --> no-op even if new resources are available
        mock_coordinator._reserved_resources = _make_reserved(
            resources_per_worker, max_workers
        )
        frozen_time.tick(monitor_interval_s / 2)
        decision = policy.make_decision_for_running_worker_group(
            worker_group_state=worker_group_state,
            worker_group_status=worker_group_status,
        )
        assert isinstance(decision, NoopDecision)

        frozen_time.tick(monitor_interval_s / 2)
        decision = policy.make_decision_for_running_worker_group(
            worker_group_state=worker_group_state,
            worker_group_status=worker_group_status,
        )
        assert isinstance(decision, ResizeDecision)
        assert decision.num_workers == max_workers


def test_count_possible_workers():
    """Test counting the number of workers that can be started with
    available node resources."""
    resources_per_worker = {"CPU": 8, "GPU": 1}
    scaling_config = ScalingConfig(
        num_workers=(1, 8),
        use_gpu=True,
        resources_per_worker=resources_per_worker,
    )
    policy = ElasticScalingPolicy(scaling_config)

    # No resources
    assert policy._count_possible_workers({}) == 0

    # Single node
    assert policy._count_possible_workers(_make_reserved({"CPU": 8, "GPU": 1}, 1)) == 1
    assert policy._count_possible_workers(_make_reserved({"CPU": 16, "GPU": 2}, 1)) == 2
    assert policy._count_possible_workers(_make_reserved({"CPU": 16, "GPU": 1}, 1)) == 1

    # Multinode
    assert policy._count_possible_workers(_make_reserved({"CPU": 7, "GPU": 1}, 2)) == 0
    assert policy._count_possible_workers(_make_reserved({"CPU": 9, "GPU": 2}, 8)) == 8
    assert policy._count_possible_workers(_make_reserved({"CPU": 16, "GPU": 2}, 2)) == 4
    assert policy._count_possible_workers(_make_reserved({"CPU": 8, "GPU": 1}, 4)) == 4

    # If there are excess resources, the number of workers is still capped at max_workers
    assert (
        policy._count_possible_workers(_make_reserved({"CPU": 16, "GPU": 2}, 10)) == 8
    )


def test_count_possible_workers_with_fractional_resources():
    """Fractional per-worker resources pack as many workers as the scheduler fits."""
    scaling_config = ScalingConfig(
        num_workers=(1, 20),
        resources_per_worker={"CPU": 0.1},
    )
    policy = ElasticScalingPolicy(scaling_config)

    # In floats, 1 // 0.1 == 9.0 and 0.3 // 0.1 == 2.0.
    assert policy._count_possible_workers(_make_reserved({"CPU": 1}, 1)) == 10
    assert policy._count_possible_workers(_make_reserved({"CPU": 0.3}, 2)) == 6
    # The autoscaling coordinator sums ten 0.1 CPU bundles to 0.9999999999999999.
    ten_bundles = sum([0.1] * 10)
    assert policy._count_possible_workers(_make_reserved({"CPU": ten_bundles}, 1)) == 10


def test_count_possible_workers_with_zero_resources():
    max_workers = 4
    scaling_config = ScalingConfig(
        num_workers=(1, max_workers),
        resources_per_worker={"CPU": 0, "GPU": 0, "memory": 0},
    )
    policy = ElasticScalingPolicy(scaling_config)

    assert (
        policy._count_possible_workers({"n0": {"CPU": 1, "GPU": 1, "memory": 1}})
        == max_workers
    )


def test_request_and_clear():
    """Tests that the policy makes resource requests and clears the requests."""
    resources_per_worker = {"CPU": 8, "GPU": 1}
    policy = ElasticScalingPolicy(
        scaling_config=ScalingConfig(
            use_gpu=True, resources_per_worker=resources_per_worker, num_workers=(2, 4)
        )
    )
    assert isinstance(policy, ControllerCallback)

    def assert_resource_request_called_with(mock_coordinator):
        mock_coordinator.request_resources.remote.assert_called_with(
            requester_id=policy._requester_id,
            resources=[resources_per_worker] * 4,
            label_selectors=None,
            expire_after_s=AUTOSCALING_REQUESTS_EXPIRE_TIME_S,
            priority=ResourceRequestPriority.HIGH,
            strategy=ResourceRequestStrategy.PACK,
        )

    with freeze_time() as frozen_time:
        worker_group_state = _get_mock_worker_group_state(2, time_monotonic())
        worker_group_status = _get_mock_worker_group_status(2)

        # Test request_resources is called when the controller starts.
        policy.after_controller_start(train_run_context=MagicMock(run_id="test-run"))
        mock_coordinator = policy._autoscaling_coordinator
        assert mock_coordinator.request_resources.remote.call_count == 1
        assert_resource_request_called_with(mock_coordinator)

        # Test request_resources is only called in
        # `make_decision_for_running_worker_group`,
        # if `AUTOSCALING_REQUESTS_INTERVAL_S` has passed.
        frozen_time.tick(AUTOSCALING_REQUESTS_INTERVAL_S / 2)
        policy.make_decision_for_running_worker_group(
            worker_group_state=worker_group_state,
            worker_group_status=worker_group_status,
        )
        assert mock_coordinator.request_resources.remote.call_count == 1

        frozen_time.tick(AUTOSCALING_REQUESTS_INTERVAL_S / 2)
        policy.make_decision_for_running_worker_group(
            worker_group_state=worker_group_state,
            worker_group_status=worker_group_status,
        )
        assert mock_coordinator.request_resources.remote.call_count == 2
        assert_resource_request_called_with(mock_coordinator)

    # Test cancel_request is called when the controller is shutting down.
    asyncio.run(policy.before_controller_shutdown())
    mock_coordinator.cancel_request.remote.assert_called_once()


@pytest.mark.parametrize(
    "num_autoscaler_nodes, mock_gcs_intact_slices, expected_workers",
    [
        # No resources -> 0 workers
        (0, 0, 0),
        # Autoscaler sees 3 nodes but slice requires 4 -> rounds to 0 workers
        (3, 0, 0),
        # Autoscaler sees 4 nodes and 1 intact slice -> 4 workers
        (4, 1, 4),
        # Autoscaler sees 8 nodes (2 slices worth) but only 1 slice is intact
        # (e.g. 1 host down in the other slice) -> capped at 4 workers
        (8, 1, 4),
        # Autoscaler sees 8 nodes and both slices are intact -> 8 workers
        (8, 2, 8),
        # Autoscaler sees 12 nodes (3 slices), all 3 intact -> 12 workers (max)
        (12, 3, 12),
    ],
)
@patch("ray.util.tpu.get_num_tpu_slices")
def test_count_possible_workers_tpu_slice_rounding(
    mock_get_intact_slices,
    num_autoscaler_nodes,
    mock_gcs_intact_slices,
    expected_workers,
):
    """
    Test that TPU scaling correctly floors to the nearest complete, physically
    intact TPU slice. Intact slices are counted regardless of whether they are
    currently idle or in use.
    """
    mock_get_intact_slices.return_value = mock_gcs_intact_slices

    # Scaling config for TPU v6e 4x4 between 1 and 3 slices.
    scaling_config = ScalingConfig(
        use_tpu=True,
        accelerator_type="TPU-V6E",
        topology="4x4",
        num_workers=(4, 12),
        resources_per_worker={"TPU": 4, "CPU": 1},
    )
    policy = ElasticScalingPolicy(scaling_config)

    tpu_node = {"TPU": 4.0, "CPU": 1.0, "accelerator_type:TPU-V6E": 1.0}
    reserved_resources = _make_reserved(tpu_node, num_autoscaler_nodes)

    assert policy._count_possible_workers(reserved_resources) == expected_workers


def _make_tpu_gcs_node(
    node_id: str,
    pod_type: str,
    slice_name: str,
    worker_id: int,
    tpu_count: float,
    accelerator_type: str,
) -> dict:
    return {
        "Alive": True,
        "NodeID": node_id,
        "Labels": {
            "ray.io/tpu-pod-type": pod_type,
            "ray.io/tpu-slice-name": slice_name,
            "ray.io/tpu-worker-id": str(worker_id),
        },
        "Resources": {
            "CPU": 20.0,
            "TPU": tpu_count,
            f"accelerator_type:{accelerator_type}": 1.0,
        },
    }


def test_count_possible_workers_tpu_v6e_2x4_chips_per_vm_node_table():
    """Unmocked node-table test: elastic policy filters v6e 2x4 slices by host shape."""
    scaling_config = ScalingConfig(
        use_tpu=True,
        accelerator_type="TPU-V6E",
        topology="2x4",
        chips_per_vm=4,
        num_workers=(2, 4),
    )
    policy = ElasticScalingPolicy(scaling_config)

    single_host_8chip = _make_tpu_gcs_node(
        node_id="single-host-8",
        pod_type="v6e-8",
        slice_name="single-host-slice",
        worker_id=0,
        tpu_count=8.0,
        accelerator_type="TPU-V6E",
    )
    two_host_slice_a = [
        _make_tpu_gcs_node(
            node_id="slice-a-0",
            pod_type="v6e-8",
            slice_name="slice-a",
            worker_id=0,
            tpu_count=4.0,
            accelerator_type="TPU-V6E",
        ),
        _make_tpu_gcs_node(
            node_id="slice-a-1",
            pod_type="v6e-8",
            slice_name="slice-a",
            worker_id=1,
            tpu_count=4.0,
            accelerator_type="TPU-V6E",
        ),
    ]
    two_host_slice_b = [
        _make_tpu_gcs_node(
            node_id="slice-b-0",
            pod_type="v6e-8",
            slice_name="slice-b",
            worker_id=0,
            tpu_count=4.0,
            accelerator_type="TPU-V6E",
        ),
        _make_tpu_gcs_node(
            node_id="slice-b-1",
            pod_type="v6e-8",
            slice_name="slice-b",
            worker_id=1,
            tpu_count=4.0,
            accelerator_type="TPU-V6E",
        ),
    ]

    with patch.object(ray, "is_initialized", return_value=True):
        # (a) Only a single 8-chip v6e-8 VM exists -> 0 matching 2-VM slices -> 0 workers.
        with patch.object(ray, "nodes", return_value=[single_host_8chip]):
            reserved = {single_host_8chip["NodeID"]: single_host_8chip["Resources"]}
            assert policy._count_possible_workers(reserved) == 0

        # (b) Adding one 2-VM x 4-chip v6e-8 slice -> 1 matching slice -> 2 workers.
        mixed_nodes = [single_host_8chip, *two_host_slice_a]
        with patch.object(ray, "nodes", return_value=mixed_nodes):
            reserved = {n["NodeID"]: n["Resources"] for n in mixed_nodes}
            assert policy._count_possible_workers(reserved) == 2

        # (c) Adding a second 2-VM x 4-chip slice -> 2 matching slices -> 4 workers.
        two_matching_nodes = [single_host_8chip, *two_host_slice_a, *two_host_slice_b]
        with patch.object(ray, "nodes", return_value=two_matching_nodes):
            reserved = {n["NodeID"]: n["Resources"] for n in two_matching_nodes}
            assert policy._count_possible_workers(reserved) == 4


def test_count_possible_workers_tpu_resource_per_chip_controller_env(monkeypatch):
    """Elastic policy resolves RAY_TPU_RESOURCE_PER_CHIP in the controller process."""
    # Driver leaves env var unset when creating ScalingConfig.
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    scaling_config = ScalingConfig(
        use_tpu=True,
        accelerator_type="TPU-V7X",
        topology="2x2x2",
        num_workers=(16, 32),
        resources_per_worker={"TPU": 1},
    )

    # Controller runs with RAY_TPU_RESOURCE_PER_CHIP=2 (8 logical TPUs/host, 16/slice).
    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    policy = ElasticScalingPolicy(scaling_config)
    v7x_slice_nodes = [
        _make_tpu_gcs_node(
            node_id="v7x-0",
            pod_type="v7x-16",
            slice_name="v7x-slice-a",
            worker_id=0,
            tpu_count=8.0,
            accelerator_type="TPU-V7X",
        ),
        _make_tpu_gcs_node(
            node_id="v7x-1",
            pod_type="v7x-16",
            slice_name="v7x-slice-a",
            worker_id=1,
            tpu_count=8.0,
            accelerator_type="TPU-V7X",
        ),
    ]
    with (
        patch.object(ray, "is_initialized", return_value=True),
        patch.object(ray, "nodes", return_value=v7x_slice_nodes),
    ):
        reserved = {n["NodeID"]: n["Resources"] for n in v7x_slice_nodes}
        assert policy._count_possible_workers(reserved) == 16


@pytest.mark.parametrize(
    "controller_env, tpus_per_worker, reserved_nodes, expect_hint",
    [
        # Unset everywhere with 8 TPUs/worker on 4-chip v7x hosts: 0 workers, emit INFO hint.
        (None, 8, 2, True),
        # Same mismatch when coordinator reserves 0 nodes because no 8-TPU node exists.
        (None, 8, 0, True),
        # Valid Direction A: controller sets RAY_TPU_RESOURCE_PER_CHIP=2 (8 logical TPUs/host).
        ("2", 8, 0, False),
        # Normal capacity wait: 4 TPUs/worker fits a 4-chip v7x host with env unset.
        (None, 4, 0, False),
    ],
)
def test_elastic_tpu_zero_worker_logs_resource_per_chip_hint(
    monkeypatch,
    caplog,
    propagate_logs,
    controller_env,
    tpus_per_worker,
    reserved_nodes,
    expect_hint,
):
    """Elastic policy logs an INFO hint only when per-worker TPUs exceed host capacity."""
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    scaling_config = ScalingConfig(
        use_tpu=True,
        accelerator_type="TPU-V7X",
        topology="2x2x2",
        num_workers=(2, 4),
        resources_per_worker={"TPU": tpus_per_worker},
    )
    if controller_env is not None:
        monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, controller_env)

    policy = ElasticScalingPolicy(scaling_config)
    _start_scaling_policy(policy)
    policy._autoscaling_coordinator._reserved_resources = _make_reserved(
        {"TPU": 4.0, "CPU": 1.0, "accelerator_type:TPU-V7X": 1.0}, reserved_nodes
    )

    logger_name = "ray.train.v2._internal.execution.scaling_policy.elastic"
    with caplog.at_level(logging.INFO, logger=logger_name):
        decision = policy.make_decision_for_non_running_worker_group()

    assert isinstance(decision, NoopDecision)
    records = [r for r in caplog.records if r.name == logger_name]
    assert not any(r.levelno >= logging.WARNING for r in records)
    assert any(r.levelno == logging.INFO for r in records)
    has_hint = any(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR in r.getMessage() for r in records)
    assert has_hint is expect_hint


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
