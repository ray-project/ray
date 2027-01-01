import json
import os
import sys
from unittest.mock import MagicMock, patch

import pytest

import ray
from ray._private.accelerators import TPUAcceleratorManager, tpu
from ray._private.accelerators.tpu import RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR
from ray._private.resource_and_label_spec import ResourceAndLabelSpec
from ray._private.test_utils import mock_accelerator_detection
from ray.util.tpu import (
    SlicePlacementGroup,
    SubslicePlacementGroup,
    _find_valid_parent_topologies,
    get_num_ready_tpu_slices,
    get_num_tpu_slices,
    get_tpu_num_slices_for_workers,
    get_tpu_worker_resources,
)


def test_get_current_pod_name_smoke():
    with patch(
        "ray._private.accelerators.tpu.TPUAcceleratorManager.get_current_node_tpu_name",
        return_value="my-tpu",
    ):
        name = ray.util.tpu.get_current_pod_name()
    assert name == "my-tpu"


def test_empty_get_current_pod_name_returns_none():
    with patch(
        "ray._private.accelerators.tpu.TPUAcceleratorManager.get_current_node_tpu_name",
        return_value="",
    ):
        name = ray.util.tpu.get_current_pod_name()
    assert name is None


@pytest.mark.parametrize(
    "test_case",
    [
        # (number_chips_per_host, parsed accl_type, expected_worker_count)
        (4, "v2-4", 1),
        (4, "v3-32", 4),
        (4, "v4-8", 1),
        (4, "v4-16", 2),
        (8, "v5litepod-4", 1),
        (8, "v5litepod-8", 1),
        (8, "v5litepod-16", 2),
        (8, "v5litepod-32", 4),
        (4, "v5p-4", 1),
        (4, "v5p-8", 1),
        (4, "v5p-16", 2),
        (4, "v6e-4", 1),
        (8, "v6e-8", 1),
        (4, "v6e-8", 2),
        (8, "v6e-16", 2),
        (4, "v7x-8", 1),
        (4, "v7x-16", 2),
        (8, "v7x-8", 1),
        (8, "v7x-16", 2),
    ],
)
@patch("glob.glob")
def test_worker_count(mock_glob, test_case):
    num_devices, accelerator_type, expected_worker_count = test_case
    mock_glob.return_value = ["/dev/accel" + str(x) for x in range(num_devices)]
    TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()

    with patch(
        "ray._private.accelerators.tpu.TPUAcceleratorManager."
        "get_current_node_tpu_pod_type",
        return_value=accelerator_type,
    ):
        worker_count = ray.util.tpu.get_current_pod_worker_count()

    assert worker_count == expected_worker_count


@patch("glob.glob")
def test_num_tpu_chips(mock_glob):
    mock_glob.return_value = [
        "/dev/accel0",
        "/dev/accel1",
        "/dev/accel2",
        "/dev/accel3",
    ]
    TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
    num_tpu_chips = ray.util.tpu.get_num_tpu_chips_on_node()
    assert num_tpu_chips == 4


@pytest.mark.parametrize(
    "test_case",
    [
        # (accelerator_type, accelerator_topology, expected_result)
        ("v2-16", "4x4", True),
        ("v2-256", "16x16", True),
        ("v2-4", "2x2", False),
        ("v3-16", "4x4", True),
        ("v3-1024", "32x32", True),
        ("v3-4", "4x16", False),
        ("v4-4", "2x2x1", True),
        ("v4-32", "2x4x4", True),
        ("v4-2048", "8x8x16", True),
        ("v4-4", "16x16x16", False),
        ("v5p-128", "4x4x4", True),
        ("v5p-4096", "16x16x16", True),
        ("v5p-12288", "16x16x24", True),
        ("v5p-4", "24x24x24", False),
        ("v5litepod-16", "4x4", True),
        ("v5litepod-16", "2x8", False),
        ("v5litepod-256", "16x16", True),
        ("v5litepod-4", "2x2", True),
        ("v6e-8", "2x4", True),
        ("v6e-16", "4x4", True),
        ("v6e-64", "8x8", True),
        ("v6e-4", "4x16", False),
        ("tpu7x-16", "2x2x2", True),
        ("tpu7x-64", "2x4x4", True),
        ("v7x-8", "4x4", False),
    ],
)
@patch("glob.glob")
def test_is_valid_tpu_accelerator_topology(_mock_glob, test_case):
    """Test valid TPU accelerator topologies."""
    accelerator_type, accelerator_topology, expected_result = test_case
    actual_result = TPUAcceleratorManager.is_valid_tpu_accelerator_topology(
        accelerator_type, accelerator_topology
    )

    assert actual_result == expected_result


def test_get_current_node_labels_env_only(monkeypatch):
    # Simulate GKE TPU environment variables
    monkeypatch.setenv("TPU_NAME", "tpu-worker-group-2")
    monkeypatch.setenv("TPU_WORKER_ID", "0")
    monkeypatch.setenv("TPU_ACCELERATOR_TYPE", "v6e-16")
    monkeypatch.setenv("TPU_TOPOLOGY", "4x4")

    tpu_labels = TPUAcceleratorManager.get_current_node_accelerator_labels()

    assert tpu_labels["ray.io/tpu-slice-name"] == "tpu-worker-group-2"
    assert tpu_labels["ray.io/tpu-worker-id"] == "0"
    assert tpu_labels["ray.io/tpu-topology"] == "4x4"
    assert tpu_labels["ray.io/tpu-pod-type"] == "v6e-16"


def test_get_current_node_tpu_topology_from_metadata():
    tpu_env_string = "TPU_ACCELERATOR:v6e.\nTOPOLOGY: '2x2x4'\nTPU_HOST_BOUNDS:0,1,1,2"

    with patch(
        "ray._private.accelerators.tpu._get_tpu_metadata", return_value=tpu_env_string
    ):
        topology = TPUAcceleratorManager.get_current_node_tpu_topology()
        assert topology == "2x2x4"


@pytest.mark.parametrize(
    "topology, accelerator_type, expected_pod_type, should_raise",
    [
        ("2x4", "TPU-V6E", "v6e-8", False),
        ("2x2x2", "TPU-V4", "v4-16", False),
        ("4x8", "TPU-V3", "v3-64", False),
        ("2x2x1", "TPU-V5P", "v5p-8", False),
        ("4x4", "TPU-V5P", "v5p-32", False),
        ("8x16", "TPU-V6E", "v6e-128", False),
        ("", "TPU-V3", None, False),
        ("4x", "TPU-V3", None, True),
        ("2x2x2", "TPU-V7X", "v7x-16", False),
        ("2x2x2", "tpu7x", "v7x-16", False),
        ("2x2x2", "tpu7x-16", "v7x-16", False),
    ],
)
def test_infer_tpu_pod_type_from_topology(
    topology, accelerator_type, expected_pod_type, should_raise
):
    if should_raise:
        with pytest.raises(ValueError):
            tpu.infer_tpu_pod_type_from_topology(topology, accelerator_type)
    else:
        actual_result = tpu.infer_tpu_pod_type_from_topology(topology, accelerator_type)
        assert actual_result == expected_pod_type


@pytest.fixture
def ray_start_cpu():
    address_info = ray.init(num_cpus=1)
    yield address_info
    ray.shutdown()


@pytest.fixture
def ray_single_host_tpu_cluster(ray_start_cluster):
    """
    Simulates a Ray cluster with two single-host v7x (Ironwood) TPU nodes.
    """
    pod_type = "tpu7x"
    topology = "2x2x1"

    cluster = ray_start_cluster

    cluster.add_node(
        num_cpus=2,
        resources={"TPU": 4},
        env_vars={"TPU_NAME": "test-v7x-single-1", "TPU_ACCELERATOR_TYPE": pod_type},
        labels={"ray.io/tpu-pod-type": pod_type, "ray.io/tpu-topology": topology},
    )
    cluster.add_node(
        num_cpus=2,
        resources={"TPU": 4},
        env_vars={"TPU_NAME": "test-v7x-single-2", "TPU_ACCELERATOR_TYPE": pod_type},
        labels={"ray.io/tpu-pod-type": pod_type, "ray.io/tpu-topology": topology},
    )

    ray.init(address=cluster.address)
    yield cluster
    ray.shutdown()


@pytest.fixture
def ray_tpu_cluster(ray_start_cluster):
    """
    Simulates a Ray cluster with two multi-host TPU v4-16 slices.
    """
    pod_type = "v4-16"
    topology = "2x2x2"

    cluster = ray_start_cluster
    slice_0_env_common = {
        "TPU_NAME": "test-slice-0",
        "TPU_ACCELERATOR_TYPE": pod_type,
        "TPU_TOPOLOGY": topology,
    }
    slice_0_head_labels = {
        "ray.io/tpu-slice-name": "test-slice-0",
        "ray.io/tpu-worker-id": "0",
        "ray.io/tpu-pod-type": pod_type,
        "ray.io/tpu-topology": topology,
    }
    slice_0_worker_labels = {
        "ray.io/tpu-slice-name": "test-slice-0",
        "ray.io/tpu-worker-id": "1",
        "ray.io/tpu-pod-type": pod_type,
        "ray.io/tpu-topology": topology,
    }
    cluster.add_node(
        num_cpus=2,
        resources={"TPU": 4, f"TPU-{pod_type}-head": 1},
        env_vars={**slice_0_env_common, "TPU_WORKER_ID": "0"},
        labels=slice_0_head_labels,
    )
    cluster.add_node(
        num_cpus=2,
        resources={"TPU": 4},
        env_vars={**slice_0_env_common, "TPU_WORKER_ID": "1"},
        labels=slice_0_worker_labels,
    )

    slice_1_env_common = {
        "TPU_NAME": "test-slice-1",
        "TPU_ACCELERATOR_TYPE": pod_type,
        "TPU_TOPOLOGY": topology,
    }
    slice_1_head_labels = {
        "ray.io/tpu-slice-name": "test-slice-1",
        "ray.io/tpu-worker-id": "0",
        "ray.io/tpu-pod-type": pod_type,
        "ray.io/tpu-topology": topology,
    }
    slice_1_worker_labels = {
        "ray.io/tpu-slice-name": "test-slice-1",
        "ray.io/tpu-worker-id": "1",
        "ray.io/tpu-pod-type": pod_type,
        "ray.io/tpu-topology": topology,
    }
    cluster.add_node(
        num_cpus=2,
        resources={"TPU": 4, f"TPU-{pod_type}-head": 1},
        env_vars={**slice_1_env_common, "TPU_WORKER_ID": "0"},
        labels=slice_1_head_labels,
    )
    cluster.add_node(
        num_cpus=2,
        resources={"TPU": 4},
        env_vars={**slice_1_env_common, "TPU_WORKER_ID": "1"},
        labels=slice_1_worker_labels,
    )

    ray.init(address=cluster.address)
    yield cluster
    ray.shutdown()


@pytest.fixture
def ray_v6e_tpu_cluster(ray_start_cluster):
    """
    Simulates a Ray cluster with two v6e-8 slices (2x4 topology).

    """
    pod_type = "v6e-8"
    topology = "2x4"
    cluster = ray_start_cluster

    for i in range(2):
        env_common = {
            "TPU_NAME": f"test-v6e-slice-{i}",
            "TPU_ACCELERATOR_TYPE": pod_type,
            "TPU_TOPOLOGY": topology,
        }
        head_labels = {
            "ray.io/tpu-slice-name": f"test-v6e-slice-{i}",
            "ray.io/tpu-worker-id": "0",
            "ray.io/tpu-pod-type": pod_type,
            "ray.io/tpu-topology": topology,
        }
        # A single-host v6e-8 has 8 chips on one node
        cluster.add_node(
            num_cpus=4,
            resources={"TPU": 8, f"TPU-{pod_type}-head": 1},
            env_vars={**env_common, "TPU_WORKER_ID": "0"},
            labels=head_labels,
        )

    ray.init(address=cluster.address)
    yield cluster
    ray.shutdown()


def test_fetch_tpu_slice_name_from_pg(ray_tpu_cluster):
    """Tests that the slice name can be fetched from a PG."""
    tpu_head_pg = ray.util.placement_group(bundles=[{"TPU-v4-16-head": 1}])
    ray.get(tpu_head_pg.ready())

    expected_unique_slice_names = {"test-slice-0", "test-slice-1"}
    slice_name = tpu.fetch_tpu_slice_name_from_pg(tpu_head_pg)
    assert slice_name in expected_unique_slice_names

    ray.util.remove_placement_group(tpu_head_pg)


def test_reserve_tpu_slice(ray_tpu_cluster):
    """Tests that a TPU slice can be successfully reserved."""
    reserved_name_0, hg_pg_0 = tpu.reserve_tpu_slice(
        topology="2x2x2", accelerator_type="TPU-V4"
    )
    reserved_name_1, hg_pg_1 = tpu.reserve_tpu_slice(
        topology="2x2x2", accelerator_type="TPU-V4"
    )

    # Ensure the placement groups reserving the TPU slice using the head worker are valid.
    assert hg_pg_0 is not None, "Expected placement group for slice 0, got None"
    assert hg_pg_1 is not None, "Expected placement group for slice 1, got None"

    assert (
        reserved_name_0 != reserved_name_1
    ), f"Expected to reserve two different slices, but got the same name: {reserved_name_0}"
    expected_unique_slice_names = {"test-slice-0", "test-slice-1"}
    actual_reserved_names = {reserved_name_0, reserved_name_1}
    assert actual_reserved_names == expected_unique_slice_names, (
        f"Got unexpected slice names. Expected {expected_unique_slice_names}, "
        f"but got {actual_reserved_names}"
    )


def test_slice_placement_group(ray_tpu_cluster):
    """Test that single TPU slice can be successfully reserved."""
    slice_placement_group = ray.util.tpu.slice_placement_group(
        topology="2x2x2",
        accelerator_version="v4",
    )
    assert slice_placement_group.chips_per_host == 4
    assert slice_placement_group.num_hosts == 2
    assert slice_placement_group.placement_group.bundle_count == 2
    assert slice_placement_group.placement_group.bundle_specs == [
        {"TPU": 4, "CPU": 1.0},
        {"TPU": 4, "CPU": 1.0},
    ]


def test_multi_slice_placement_group(ray_tpu_cluster):
    """Test that multiple whole TPU slices can be successfully reserved"""
    multi_slice_placement_group = ray.util.tpu.slice_placement_group(
        topology="2x2x2",
        accelerator_version="v4",
        num_slices=2,
    )
    assert multi_slice_placement_group.placement_group.bundle_count == 4
    assert multi_slice_placement_group.num_hosts == 4
    assert multi_slice_placement_group.placement_group.bundle_specs == [
        {"TPU": 4, "CPU": 1.0},  # slice 1, host 1
        {"TPU": 4, "CPU": 1.0},  # slice 1, host 2
        {"TPU": 4, "CPU": 1.0},  # slice 2, host 1
        {"TPU": 4, "CPU": 1.0},  # slice 2, host 2
    ]


def test_pg_per_slice(ray_tpu_cluster):
    """Test that pg_per_slice=True returns a list of per-slice PlacementGroups."""
    multi_slice_placement_group = ray.util.tpu.slice_placement_group(
        topology="2x2x2",
        accelerator_version="v4",
        num_slices=2,
        pg_per_slice=True,
    )
    assert len(multi_slice_placement_group.slice_placement_groups) == 2
    for pg in multi_slice_placement_group.slice_placement_groups:
        assert pg.bundle_count == 2
        assert pg.bundle_specs == [
            {"TPU": 4, "CPU": 1.0},
            {"TPU": 4, "CPU": 1.0},
        ]
    with pytest.raises(
        ValueError,
        match="pg_per_slice=True, use `slice_placement_groups` instead.",
    ):
        _ = multi_slice_placement_group.slice_placement_group


def test_pg_per_slice_false_raises(ray_tpu_cluster):
    """Test that pg_per_slice=False raises an error when accessing slice_placement_groups."""
    multi_slice_placement_group = ray.util.tpu.slice_placement_group(
        topology="2x2x2",
        accelerator_version="v4",
        num_slices=2,
        pg_per_slice=False,
    )
    with pytest.raises(
        ValueError, match="pg_per_slice=False, use `slice_placement_group` instead."
    ):
        _ = multi_slice_placement_group.slice_placement_groups


def test_single_host_slice_placement_group(ray_tpu_cluster):
    """Test that a single-host TPU bypasses gang scheduling logic."""
    with patch("ray.util.tpu.reserve_tpu_slice") as mock_reserve:
        slice_placement_group = ray.util.tpu.slice_placement_group(
            topology="2x2x1",
            accelerator_version="v7x",
            num_slices=2,
        )
        # Util should skip `reserve_tpu_slice because it is single host
        mock_reserve.assert_not_called()

        assert slice_placement_group.num_hosts == 2
        assert slice_placement_group.placement_group.bundle_count == 2
        assert slice_placement_group.placement_group.bundle_specs == [
            {"TPU": 4, "CPU": 1.0},
            {"TPU": 4, "CPU": 1.0},
        ]
        # Single-host bundles are not pinned to a tpu-worker-id label.
        assert slice_placement_group.bundle_label_selector == [{}, {}]


def test_single_host_slice_placement_group_integration(ray_single_host_tpu_cluster):
    """
    Test that a single-host SlicePlacementGroup actually schedules without hanging
    on v7x (ironwood) topology.
    """
    slice_placement_group = ray.util.tpu.slice_placement_group(
        topology="2x2x1",
        accelerator_version="v7x",
        num_slices=2,
    )

    # Wait for the placement group to be ready.
    ray.get(slice_placement_group.placement_group.ready(), timeout=10)

    assert slice_placement_group.placement_group.bundle_count == 2


@patch("ray.util.tpu.placement_group")
@patch("ray.util.tpu.remove_placement_group")
@patch("ray.util.tpu.reserve_tpu_slice")
def test_slice_placement_group_partial_failure_cleanup(
    mock_reserve, mock_remove_pg, mock_create_pg
):
    """
    Verifies that if a multi-slice request fails halfway through,
    the TPU head placement groups are cleaned up to prevent leaks.
    """
    fake_head_pg_1 = MagicMock(name="head_pg_1")
    mock_reserve.side_effect = [("slice_1", fake_head_pg_1), None]

    with pytest.raises(RuntimeError, match="Failed to reserve TPU slice"):
        SlicePlacementGroup(topology="2x2x2", accelerator_version="v4", num_slices=2)

    # Validate that 2 TPU util attempted to reserve two slices, failed, and
    # correctly cleaned up the hanging TPU head placement groups.
    assert mock_reserve.call_count == 2
    mock_remove_pg.assert_called_once_with(fake_head_pg_1)
    mock_create_pg.assert_not_called()


@pytest.mark.parametrize(
    "accelerator_type, expected_version",
    [
        # type with "TPU-" prefix
        ("TPU-V4", "v4"),
        ("TPU-v4", "v4"),
        ("TPU-V6E", "v6e"),
        ("TPU-v5p", "v5p"),
        ("TPU-V7X", "v7x"),
        # Only the TPU version - no parsing necessary.
        ("v4", "v4"),
        ("v3", "v3"),
        ("v6e", "v6e"),
        ("v5litepod", "v5litepod"),
        ("v7x", "v7x"),
        ("tpu7x", "v7x"),
    ],
)
def test_get_tpu_version_valid(accelerator_type, expected_version):
    assert ray.util.tpu.get_tpu_version_from_type(accelerator_type) == expected_version


@pytest.mark.parametrize(
    "invalid_type",
    [
        "A100",  # GPU type
        "random-invalid-type",  # Random string
        "TPU-invalid",  # TPU prefix
        "tpu-v6e-slice",  # GKE node selector value, not a Ray accelerator type
        "",  # Empty string
    ],
)
def test_get_tpu_version_invalid(invalid_type):
    with pytest.raises(ValueError, match="Invalid accelerator_type"):
        ray.util.tpu.get_tpu_version_from_type(invalid_type)


@pytest.mark.parametrize(
    "topology, accelerator_type, num_workers, resources_per_worker, tpu_resource_per_chip, expected_slices",
    [
        # "2x2x1" has 4 chips, for 4 workers with TPU: 1 each we expect num_slices=1.
        ("2x2x1", "TPU-V4", 4, {"TPU": 1}, 1, 1),
        # "2x2x1" has 4 chips, for 8 workers with TPU: 1 each we expect num_slices=2.
        ("2x2x1", "v4", 8, {"TPU": 1}, 1, 2),
        # "2x2x2" has 8 chips and 2 hosts, defaulting to 1 TPU worker per host
        # and requesting 4 workers, we expect num_slices=2.
        ("2x2x2", "TPU-V4", 4, None, 1, 2),
        # "2x2x4" has 16 chips and 4 hosts, defaulting to 1 TPU worker per host
        # and requesting 4 workers, we expect num_slices=1.
        ("2x2x4", "TPU-V4", 4, None, 1, 1),
        # 0 workers requested -> fallback to 1 slice.
        ("2x2x1", "v4", 0, None, 1, 1),
        # Invalid topology -> fallback to 1 slice.
        ("", "v4", 4, {"TPU": 1}, 1, 1),
        ("2x2x1", "", 4, {"TPU": 1}, 1, 1),
        # "2x2x1" has 4 chips. With tpu_resource_per_chip=2, we have 8 logical resources.
        # For 8 workers with TPU: 1 each we expect num_slices=1.
        ("2x2x1", "v4", 8, {"TPU": 1}, 2, 1),
        # "2x2x2" has 8 chips and 2 hosts. With tpu_resource_per_chip=2, default worker
        # needs 8 TPU resources (4 physical chips/host * 2 logical resources/chip = 8).
        # We have 16 logical resources total (2 hosts). For 4 workers with default resources,
        # we need 4 workers * 8 TPU/worker = 32 logical resources. Thus, num_slices=2.
        ("2x2x2", "TPU-V4", 4, None, 2, 2),
    ],
)
def test_get_tpu_num_slices_for_workers(
    topology,
    accelerator_type,
    num_workers,
    resources_per_worker,
    tpu_resource_per_chip,
    expected_slices,
):
    num_slices = ray.util.tpu.get_tpu_num_slices_for_workers(
        topology=topology,
        accelerator_type=accelerator_type,
        num_workers=num_workers,
        resources_per_worker=resources_per_worker,
        tpu_resource_per_chip=tpu_resource_per_chip,
    )
    assert num_slices == expected_slices


@pytest.mark.parametrize(
    "num_workers, chips_per_vm, expected_slices",
    [
        (2, 4, 1),
        (4, 4, 2),
        (1, 8, 1),
        (2, 8, 2),
    ],
)
def test_get_tpu_num_slices_for_workers_chips_per_vm(
    monkeypatch, num_workers, chips_per_vm, expected_slices
):
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    assert (
        get_tpu_num_slices_for_workers(
            topology="2x4",
            accelerator_type="TPU-V6E",
            num_workers=num_workers,
            chips_per_vm=chips_per_vm,
        )
        == expected_slices
    )


@pytest.mark.parametrize("bad_chips_per_vm", [3, 12])
def test_get_tpu_num_slices_for_workers_invalid_chips_per_vm_fallback(
    monkeypatch, bad_chips_per_vm
):
    """Non-divisible chips_per_vm triggers the documented fallback 1 even with explicit TPU."""
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    assert (
        get_tpu_num_slices_for_workers(
            topology="2x4",
            accelerator_type="TPU-V6E",
            num_workers=8,
            resources_per_worker={"TPU": 2},
            chips_per_vm=bad_chips_per_vm,
        )
        == 1
    )
    # Valid chips_per_vm=4 on the same 8-chip slice returns 2 slices (4 workers/slice).
    assert (
        get_tpu_num_slices_for_workers(
            topology="2x4",
            accelerator_type="TPU-V6E",
            num_workers=8,
            resources_per_worker={"TPU": 2},
            chips_per_vm=4,
        )
        == 2
    )


@pytest.mark.parametrize("bad_chips_per_vm", [0.5, True, False, 4.0, "4", 0, -4])
def test_get_tpu_num_slices_for_workers_non_int_chips_per_vm_fallback(
    monkeypatch, bad_chips_per_vm
):
    """Non-integer, boolean, and non-positive chips_per_vm return the fallback 1."""
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    assert (
        get_tpu_num_slices_for_workers(
            topology="2x4",
            accelerator_type="TPU-V6E",
            num_workers=32,
            resources_per_worker={"TPU": 2},
            chips_per_vm=bad_chips_per_vm,
        )
        == 1
    )
    assert (
        get_tpu_num_slices_for_workers(
            topology="2x4",
            accelerator_type="TPU-V6E",
            num_workers=32,
            resources_per_worker={"TPU": 2},
            chips_per_vm=4,
        )
        == 8
    )


def _make_mock_tpu_node(
    alive, pod_type, slice_name, worker_id, tpu_chips=4, node_id=None
):
    """Helper to mock a Ray Node dictionary returned by ray.nodes()."""
    if node_id is None:
        node_id = f"node_{slice_name}_{worker_id}"
    return {
        "NodeID": node_id,
        "Alive": alive,
        "Labels": {
            "ray.io/tpu-pod-type": pod_type,
            "ray.io/tpu-slice-name": slice_name,
            "ray.io/tpu-worker-id": str(worker_id),
        },
        "Resources": {"TPU": tpu_chips},
    }


@pytest.mark.parametrize(
    "topology, accelerator_type, mock_nodes, mock_avail_resources, expected_ready",
    [
        # 1 fully intact and available v4 slice (2 physical hosts).
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 0, node_id="A"),
                _make_mock_tpu_node(True, "v4-16", "slice-1", 1, node_id="B"),
            ],
            {
                "A": {"TPU": 4},
                "B": {"TPU": 4},
            },
            1,
        ),
        # 1 fully intact slice, but one node is using 2 TPUs (unavailable) -> 0 ready slices.
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 0, node_id="A"),
                _make_mock_tpu_node(True, "v4-16", "slice-1", 1, node_id="B"),
            ],
            {
                "A": {"TPU": 2},
                "B": {"TPU": 4},
            },
            0,
        ),
        # Fractured slice (missing a physical host) -> 0 ready slices.
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 0, node_id="A"),
                # Worker 1 is missing
            ],
            {
                "A": {"TPU": 4},
            },
            0,
        ),
        # Correct number of hosts, but missing the head node (rank 0) -> 0 ready slices.
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 1, node_id="A"),
                _make_mock_tpu_node(True, "v4-16", "slice-1", 2, node_id="B"),
            ],
            {
                "A": {"TPU": 4},
                "B": {"TPU": 4},
            },
            0,
        ),
        # Fractured slice (one physical host is dead) -> 0 ready slices.
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 0, node_id="A"),
                _make_mock_tpu_node(False, "v4-16", "slice-1", 1, node_id="B"),
            ],
            {
                "A": {"TPU": 4},
            },
            0,
        ),
        # 2 slices total: one intact & available, one fractured -> 1 ready slice.
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-A", 0, node_id="A0"),
                _make_mock_tpu_node(True, "v4-16", "slice-A", 1, node_id="A1"),
                _make_mock_tpu_node(True, "v4-16", "slice-B", 0, node_id="B0"),
                # slice-B worker 1 is missing
            ],
            {
                "A0": {"TPU": 4},
                "A1": {"TPU": 4},
                "B0": {"TPU": 4},
            },
            1,
        ),
        # 1 fully intact and available v6e 2x4 slice (single-host).
        (
            "2x4",
            "v6e",
            [
                _make_mock_tpu_node(
                    True, "v6e-8", "slice-1", 0, tpu_chips=8, node_id="A"
                ),
            ],
            {
                "A": {"TPU": 8},
            },
            1,
        ),
        # 1 fully intact and available v6e 2x4 slice (2 physical hosts).
        (
            "2x4",
            "v6e",
            [
                _make_mock_tpu_node(
                    True, "v6e-8", "slice-1", 0, tpu_chips=4, node_id="A"
                ),
                _make_mock_tpu_node(
                    True, "v6e-8", "slice-1", 1, tpu_chips=4, node_id="B"
                ),
            ],
            {
                "A": {"TPU": 4},
                "B": {"TPU": 4},
            },
            1,
        ),
        # 2 fully intact v6e slices.
        (
            "4x4",
            "v6e",
            [
                _make_mock_tpu_node(True, "v6e-16", "slice-1", 0, node_id="S1_0"),
                _make_mock_tpu_node(True, "v6e-16", "slice-1", 1, node_id="S1_1"),
                _make_mock_tpu_node(True, "v6e-16", "slice-1", 2, node_id="S1_2"),
                _make_mock_tpu_node(True, "v6e-16", "slice-1", 3, node_id="S1_3"),
                _make_mock_tpu_node(True, "v6e-16", "slice-2", 0, node_id="S2_0"),
                _make_mock_tpu_node(True, "v6e-16", "slice-2", 1, node_id="S2_1"),
                _make_mock_tpu_node(True, "v6e-16", "slice-2", 2, node_id="S2_2"),
                _make_mock_tpu_node(True, "v6e-16", "slice-2", 3, node_id="S2_3"),
            ],
            {
                "S1_0": {"TPU": 4},
                "S1_1": {"TPU": 4},
                "S1_2": {"TPU": 4},
                "S1_3": {"TPU": 4},
                "S2_0": {"TPU": 4},
                "S2_1": {"TPU": 4},
                "S2_2": {"TPU": 4},
                "S2_3": {"TPU": 4},
            },
            2,
        ),
        # Sparse resource map: node A is in available_resources_per_node() with
        # "TPU" omitted because all 4 TPUs are allocated -> 0 ready slices.
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 0, node_id="A"),
                _make_mock_tpu_node(True, "v4-16", "slice-1", 1, node_id="B"),
            ],
            {
                "A": {"CPU": 8},
                "B": {"TPU": 4},
            },
            0,
        ),
        # Newly registered node B has not yet heartbeated to
        # available_resources_per_node() -> defaults to available (1 ready slice).
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 0, node_id="A"),
                _make_mock_tpu_node(True, "v4-16", "slice-1", 1, node_id="B"),
            ],
            {
                "A": {"TPU": 4},
            },
            1,
        ),
    ],
)
@patch("ray.is_initialized", return_value=True)
@patch("ray._private.state.available_resources_per_node")
@patch("ray.nodes")
def test_get_num_ready_tpu_slices_calculation(
    mock_nodes_call,
    mock_avail_resources_call,
    mock_is_initialized,
    topology,
    accelerator_type,
    mock_nodes,
    mock_avail_resources,
    expected_ready,
):
    """Test that the TPU slice readiness utility correctly calculates the number of ready
    slices in different mocked scenarios, including idle resource verification."""
    mock_nodes_call.return_value = mock_nodes
    mock_avail_resources_call.return_value = mock_avail_resources

    actual_ready = ray.util.tpu.get_num_ready_tpu_slices(
        topology=topology,
        accelerator_type=accelerator_type,
    )
    assert actual_ready == expected_ready


@pytest.mark.parametrize(
    "topology, accelerator_type, mock_nodes, expected_intact",
    [
        # 1 fully intact v4 slice (2 physical hosts).
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 0, node_id="A"),
                _make_mock_tpu_node(True, "v4-16", "slice-1", 1, node_id="B"),
            ],
            1,
        ),
        # Fractured slice (missing a physical host) -> 0 intact slices.
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 0, node_id="A"),
            ],
            0,
        ),
        # Missing head node (rank 0) -> 0 intact slices.
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 1, node_id="A"),
                _make_mock_tpu_node(True, "v4-16", "slice-1", 2, node_id="B"),
            ],
            0,
        ),
        # One physical host is dead -> 0 intact slices.
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-1", 0, node_id="A"),
                _make_mock_tpu_node(False, "v4-16", "slice-1", 1, node_id="B"),
            ],
            0,
        ),
        # 2 slices: one intact, one fractured -> 1 intact slice.
        (
            "2x2x2",
            "v4",
            [
                _make_mock_tpu_node(True, "v4-16", "slice-A", 0, node_id="A0"),
                _make_mock_tpu_node(True, "v4-16", "slice-A", 1, node_id="A1"),
                _make_mock_tpu_node(True, "v4-16", "slice-B", 0, node_id="B0"),
            ],
            1,
        ),
        # 2 fully intact v6e slices.
        (
            "4x4",
            "v6e",
            [
                _make_mock_tpu_node(True, "v6e-16", "slice-1", 0, node_id="S1_0"),
                _make_mock_tpu_node(True, "v6e-16", "slice-1", 1, node_id="S1_1"),
                _make_mock_tpu_node(True, "v6e-16", "slice-1", 2, node_id="S1_2"),
                _make_mock_tpu_node(True, "v6e-16", "slice-1", 3, node_id="S1_3"),
                _make_mock_tpu_node(True, "v6e-16", "slice-2", 0, node_id="S2_0"),
                _make_mock_tpu_node(True, "v6e-16", "slice-2", 1, node_id="S2_1"),
                _make_mock_tpu_node(True, "v6e-16", "slice-2", 2, node_id="S2_2"),
                _make_mock_tpu_node(True, "v6e-16", "slice-2", 3, node_id="S2_3"),
            ],
            2,
        ),
    ],
)
@patch("ray.is_initialized", return_value=True)
@patch("ray.nodes")
def test_get_num_tpu_slices_calculation(
    mock_nodes_call,
    mock_is_initialized,
    topology,
    accelerator_type,
    mock_nodes,
    expected_intact,
):
    """Test that the intact TPU slice utility counts slices based purely on
    physical integrity (all hosts alive, correct chip count) without checking
    whether they are idle."""
    mock_nodes_call.return_value = mock_nodes

    actual_intact = ray.util.tpu.get_num_tpu_slices(
        topology=topology,
        accelerator_type=accelerator_type,
    )
    assert actual_intact == expected_intact


@patch("ray.is_initialized", return_value=False)
def test_get_num_tpu_slices_uninitialized(mock_is_initialized):
    """Test that the utility gracefully handles an uninitialized Ray context."""
    assert ray.util.tpu.get_num_tpu_slices("2x2x2", "v4") == 0


def test_get_num_ready_tpu_slices(ray_tpu_cluster):
    """
    Tests the get_num_ready_tpu_slices utility against a real Ray cluster.
    The ray_tpu_cluster fixture provisions two v4-16 slices (2x2x2 topology).
    """
    ready_slices = ray.util.tpu.get_num_ready_tpu_slices(
        topology="2x2x2", accelerator_type="v4"
    )
    assert ready_slices == 2


@patch("ray.is_initialized", return_value=False)
def test_get_num_ready_tpu_slices_uninitialized(mock_is_initialized):
    """Test that the utility gracefully handles an uninitialized Ray context."""
    assert ray.util.tpu.get_num_ready_tpu_slices("2x2x2", "v4") == 0


@pytest.mark.parametrize(
    "node_dict, expected_slice_name",
    [
        (_make_mock_tpu_node(True, "v4-16", "slice-1", 0), "slice-1"),
        (_make_mock_tpu_node(True, "v6e-8", "slice-A", 1), "slice-A"),
        (_make_mock_tpu_node(True, "v4-16", "", 0), ""),
        ({"Alive": True, "Labels": {}}, None),  # Missing TPU slice name
        ({"Alive": True}, None),  # Missing Node labels dict
    ],
)
def test_get_tpu_slice_name_from_node(node_dict, expected_slice_name):
    """Tests that the utility correctly extracts the TPU slice name from a node dictionary."""
    assert ray.util.tpu.get_tpu_slice_name_from_node(node_dict) == expected_slice_name


@patch("ray.is_initialized", return_value=True)
@patch("ray.nodes")
def test_get_tpu_nodes_for_slice(mock_nodes_call, mock_is_initialized):
    """Tests that the utility correctly filters alive nodes for a specific slice."""
    mock_nodes = [
        _make_mock_tpu_node(True, "v4-16", "slice-A", 0),
        _make_mock_tpu_node(True, "v4-16", "slice-A", 1),
        _make_mock_tpu_node(False, "v4-16", "slice-A", 2),  # Dead node
        _make_mock_tpu_node(True, "v4-16", "slice-B", 0),  # Wrong slice
    ]
    mock_nodes_call.return_value = mock_nodes

    # Call ray.nodes() to fetch from GCS
    nodes_a = ray.util.tpu.get_tpu_nodes_for_slice("slice-A")
    assert len(nodes_a) == 2
    assert nodes_a[0]["Labels"][ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY] == "0"
    assert nodes_a[1]["Labels"][ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY] == "1"
    assert mock_nodes_call.call_count == 1

    # Pass cached nodes directly
    nodes_b = ray.util.tpu.get_tpu_nodes_for_slice("slice-B", nodes=mock_nodes)
    assert len(nodes_b) == 1
    assert nodes_b[0]["Labels"][ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY] == "slice-B"
    assert mock_nodes_call.call_count == 1  # Call count remains 1

    # Use non-existent slice
    nodes_c = ray.util.tpu.get_tpu_nodes_for_slice("slice-C", nodes=mock_nodes)
    assert len(nodes_c) == 0


@patch("ray.is_initialized", return_value=False)
def test_get_tpu_nodes_for_slice_uninitialized(mock_is_initialized):
    """Test that the utility gracefully handles an uninitialized Ray context."""
    assert ray.util.tpu.get_tpu_nodes_for_slice("slice-A") == []


def test_get_tpu_worker_resources_chips_per_vm_override():
    """Test that chips_per_vm correctly overrides the default resource calculations."""

    # Default behavior: v6e 2x4 defaults to a single 8-chip host
    num_workers, resources = ray.util.tpu.get_tpu_worker_resources(
        topology="2x4", accelerator_type="v6e"
    )
    assert num_workers == 1
    assert resources["TPU"] == 8

    # Override behavior: v6e 2x4 forced to 4 chips per VM (2 hosts)
    num_workers_override, resources_override = ray.util.tpu.get_tpu_worker_resources(
        topology="2x4", accelerator_type="v6e", chips_per_vm=4
    )
    assert num_workers_override == 2
    assert resources_override["TPU"] == 4


@pytest.mark.parametrize("bad_chips_per_vm", [3, 12])
def test_get_tpu_worker_resources_rejects_non_divisible_chips_per_vm(
    monkeypatch, bad_chips_per_vm
):
    """Explicit chips_per_vm must divide total physical chips even with explicit TPU."""
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    with pytest.raises(ValueError, match="must evenly divide the total physical chips"):
        get_tpu_worker_resources(
            topology="2x4",
            accelerator_type="TPU-V6E",
            resources_per_worker={"TPU": 2},
            chips_per_vm=bad_chips_per_vm,
        )
    assert get_tpu_worker_resources(
        topology="2x4",
        accelerator_type="TPU-V6E",
        resources_per_worker={"TPU": 2},
        chips_per_vm=4,
    ) == (4, {"CPU": 1, "TPU": 2})


@pytest.mark.parametrize("bad_chips_per_vm", [0.5, True, False, 4.0, "4", 0, -4])
def test_get_tpu_worker_resources_and_spg_reject_non_int_chips_per_vm(
    monkeypatch, bad_chips_per_vm
):
    """Explicit chips_per_vm must be a positive non-bool int before modulo checks."""
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    with pytest.raises(ValueError, match="`chips_per_vm` must be a positive integer"):
        get_tpu_worker_resources(
            topology="2x4",
            accelerator_type="TPU-V6E",
            resources_per_worker={"TPU": 2},
            chips_per_vm=bad_chips_per_vm,
        )
    with (
        patch(
            "ray.util.tpu.reserve_tpu_slice",
            side_effect=AssertionError("must not reserve slice"),
        ),
        patch(
            "ray.util.tpu.placement_group",
            side_effect=AssertionError("must not create placement group"),
        ),
        pytest.raises(ValueError, match="`chips_per_vm` must be a positive integer"),
    ):
        SlicePlacementGroup(
            topology="2x4",
            accelerator_version="v6e",
            resources_per_bundle={"TPU": 2},
            chips_per_vm=bad_chips_per_vm,
        )


def test_get_tpu_worker_resources_ray_tpu_resource_per_chip():
    """Test that tpu_resource_per_chip correctly overrides the logical TPU device calculations."""
    # Default tpu7x 2x2x2 = 2 hosts with 4 chips each (8 chips total). With multiplier=2, we should get 8 TPU logic units per VM, and 16 total.
    num_workers, resources = ray.util.tpu.get_tpu_worker_resources(
        topology="2x2x2", accelerator_type="TPU-V7X", tpu_resource_per_chip=2
    )
    assert num_workers == 2
    assert resources["TPU"] == 8


def test_slice_placement_group_ray_tpu_resource_per_chip(ray_v6e_tpu_cluster):
    """Test that SlicePlacementGroup respects tpu_resource_per_chip for host calculation."""
    # Default behavior (1 VM with 8 physical chips). Multiplier 2 means 16 logical TPU devices.
    override_pg = SlicePlacementGroup(
        topology="2x4", accelerator_version="v6e", tpu_resource_per_chip=2
    )
    assert override_pg.devices_per_host == 16
    assert override_pg.chips_per_host == 8
    assert override_pg.num_hosts == 1
    assert override_pg.num_bundles == 1
    assert override_pg.bundle_resources["TPU"] == 16


@pytest.mark.parametrize(
    "func_to_test, use_avail_resources",
    [
        (ray.util.tpu.get_num_ready_tpu_slices, True),
        (ray.util.tpu.get_num_tpu_slices, False),
    ],
)
@patch("ray.is_initialized", return_value=True)
@patch("ray._private.state.available_resources_per_node")
@patch("ray.nodes")
def test_tpu_slices_ray_tpu_resource_per_chip(
    mock_nodes_call,
    mock_avail_resources_call,
    mock_is_initialized,
    func_to_test,
    use_avail_resources,
):
    """Test slice readiness and integrity calculations with tpu_resource_per_chip."""
    # 2x2x4 tpu7x has 16 physical chips. With multiplier 2, it expects 32 logical TPU devices.
    mock_nodes = [
        _make_mock_tpu_node(True, "v7x-32", "slice-1", 0, tpu_chips=32, node_id="A"),
    ]
    mock_nodes_call.return_value = mock_nodes
    if use_avail_resources:
        mock_avail_resources_call.return_value = {"A": {"TPU": 32}}

    result = func_to_test(
        topology="2x2x4", accelerator_type="TPU-V7X", tpu_resource_per_chip=2
    )
    assert result == 1


@pytest.mark.parametrize("invalid_chips", [0, -4, True, False, 4.0, "4"])
def test_tpu_slice_counters_reject_invalid_chips_per_vm(invalid_chips):
    with pytest.raises(ValueError, match="`chips_per_vm` must be a positive integer"):
        get_num_tpu_slices(
            topology="2x4", accelerator_type="TPU-V6E", chips_per_vm=invalid_chips
        )
    with pytest.raises(ValueError, match="`chips_per_vm` must be a positive integer"):
        get_num_ready_tpu_slices(
            topology="2x4", accelerator_type="TPU-V6E", chips_per_vm=invalid_chips
        )


@patch("ray.is_initialized", return_value=True)
@patch("ray._private.state.available_resources_per_node")
@patch("ray.nodes")
def test_tpu_slice_counters_filter_by_chips_per_vm(
    mock_nodes_call,
    mock_avail_resources_call,
    mock_is_initialized,
    monkeypatch,
):
    """Slice counters distinguish single-host 1x8 and multi-host 2x4 v6e-8 pools."""
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    single_host_8 = _make_mock_tpu_node(
        True, "v6e-8", "slice-single", 0, tpu_chips=8, node_id="single-8"
    )
    two_host_4_a0 = _make_mock_tpu_node(
        True, "v6e-8", "slice-2vm", 0, tpu_chips=4, node_id="two-0"
    )
    two_host_4_a1 = _make_mock_tpu_node(
        True, "v6e-8", "slice-2vm", 1, tpu_chips=4, node_id="two-1"
    )
    mixed_nodes = [single_host_8, two_host_4_a0, two_host_4_a1]
    mock_nodes_call.return_value = mixed_nodes

    # All slices idle.
    mock_avail_resources_call.return_value = {
        "single-8": {"TPU": 8},
        "two-0": {"TPU": 4},
        "two-1": {"TPU": 4},
    }
    # chips_per_vm=None preserves existing behavior (counts both shapes).
    assert get_num_tpu_slices("2x4", "TPU-V6E") == 2
    assert get_num_ready_tpu_slices("2x4", "TPU-V6E") == 2
    # chips_per_vm=4 counts only the 2-VM x 4-chip slice.
    assert get_num_tpu_slices("2x4", "TPU-V6E", chips_per_vm=4) == 1
    assert get_num_ready_tpu_slices("2x4", "TPU-V6E", chips_per_vm=4) == 1
    # chips_per_vm=8 counts only the 1-VM x 8-chip slice.
    assert get_num_tpu_slices("2x4", "TPU-V6E", chips_per_vm=8) == 1
    assert get_num_ready_tpu_slices("2x4", "TPU-V6E", chips_per_vm=8) == 1
    # Non-divisible chips_per_vm returns 0 intact slices.
    assert get_num_tpu_slices("2x4", "TPU-V6E", chips_per_vm=3) == 0
    assert get_num_tpu_slices("2x4", "TPU-V6E", chips_per_vm=12) == 0

    # Mark the 2-VM slice busy while the 1-VM 8-chip node remains idle.
    mock_avail_resources_call.return_value = {
        "single-8": {"TPU": 8},
        "two-0": {},
        "two-1": {"TPU": 4},
    }
    assert get_num_tpu_slices("2x4", "TPU-V6E", chips_per_vm=4) == 1
    assert get_num_ready_tpu_slices("2x4", "TPU-V6E", chips_per_vm=4) == 0
    assert get_num_ready_tpu_slices("2x4", "TPU-V6E", chips_per_vm=8) == 1

    # Single-host 8-chip VM alone yields 0 slices for chips_per_vm=4.
    mock_nodes_call.return_value = [single_host_8]
    assert get_num_tpu_slices("2x4", "TPU-V6E", chips_per_vm=4) == 0
    assert get_num_ready_tpu_slices("2x4", "TPU-V6E", chips_per_vm=4) == 0

    # Multi-host tpu7x 2x2x2 with tpu_resource_per_chip=2 (2 VMs x 8 logical TPUs).
    v7x_nodes = [
        _make_mock_tpu_node(True, "v7x-16", "s7", 0, tpu_chips=8, node_id="v7-0"),
        _make_mock_tpu_node(True, "v7x-16", "s7", 1, tpu_chips=8, node_id="v7-1"),
    ]
    mock_nodes_call.return_value = v7x_nodes
    mock_avail_resources_call.return_value = {"v7-0": {"TPU": 8}, "v7-1": {"TPU": 8}}
    assert (
        get_num_tpu_slices("2x2x2", "TPU-V7X", tpu_resource_per_chip=2, chips_per_vm=4)
        == 1
    )
    assert (
        get_num_ready_tpu_slices(
            "2x2x2", "TPU-V7X", tpu_resource_per_chip=2, chips_per_vm=4
        )
        == 1
    )
    assert (
        get_num_tpu_slices("2x2x2", "TPU-V7X", tpu_resource_per_chip=2, chips_per_vm=8)
        == 0
    )


def test_slice_placement_group_chips_per_vm_override(ray_v6e_tpu_cluster):
    """Test that SlicePlacementGroup respects chips_per_vm for host calculation."""

    # Default behavior (1 VM with 8 chips)
    default_pg = SlicePlacementGroup(topology="2x4", accelerator_version="v6e")
    assert default_pg.devices_per_host == 8
    assert default_pg.chips_per_host == 8
    assert default_pg.num_hosts == 1
    assert default_pg.num_bundles == 1
    assert default_pg.bundle_resources["TPU"] == 8

    # User-specified override behavior (2 VMs with 4 chips each)
    override_pg = SlicePlacementGroup(
        topology="2x4", accelerator_version="v6e", chips_per_vm=4
    )
    assert override_pg.devices_per_host == 4
    assert override_pg.chips_per_host == 4
    assert override_pg.num_hosts == 2
    assert override_pg.num_bundles == 2
    assert override_pg.bundle_resources["TPU"] == 4


def test_user_bundle_label_selector_merged(ray_tpu_cluster):
    """Verifies that user-passed bundle_label_selector is merged with dynamic TPU labels."""
    user_selectors = [{"env": "prod"}, {"env": "test"}]

    # 2x2x2 v4 = 2 hosts = 2 bundles
    slice_pg = SlicePlacementGroup(
        topology="2x2x2", accelerator_version="v4", bundle_label_selector=user_selectors
    )

    assert len(slice_pg._bundle_label_selector) == 2

    # Verify slice 0
    assert slice_pg._bundle_label_selector[0]["env"] == "prod"
    assert ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY in slice_pg._bundle_label_selector[0]

    # Verify slice 1
    assert slice_pg._bundle_label_selector[1]["env"] == "test"
    assert ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY in slice_pg._bundle_label_selector[1]


def test_user_specified_bundle_label_selector(ray_tpu_cluster):
    """Verifies that user-provided TPU slice labels take precedence and bypass dynamic reservation."""
    user_selectors = [
        {ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "user-requested-slice"},
        {ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "user-requested-slice"},
    ]

    # v4 2x2x2 is multi-host (2 bundles)
    slice_pg = SlicePlacementGroup(
        topology="2x2x2", accelerator_version="v4", bundle_label_selector=user_selectors
    )

    assert len(slice_pg._bundle_label_selector) == 2
    # The user value should win and bypass the dynamic test-v4-slice-N generation
    actual_val = slice_pg._bundle_label_selector[0][
        ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY
    ]
    assert actual_val == "user-requested-slice"


def test_user_bundle_label_selector_length_mismatch_raises():
    """Verifies that providing wrong length of selector list raises ValueError."""
    user_selectors = [{"env": "prod"}]  # Only 1 provided but 2x2x2 v4 has 2 hosts

    with pytest.raises(ValueError, match="bundle_label_selector length"):
        SlicePlacementGroup(
            topology="2x2x2",
            accelerator_version="v4",
            bundle_label_selector=user_selectors,
        )


def test_release_head_pgs_idempotent(ray_tpu_cluster):
    """Verifies that release_head_pgs() is idempotent."""
    slice_pg = SlicePlacementGroup(topology="2x2x2", accelerator_version="v4")

    assert len(slice_pg.head_placement_groups) == 1

    slice_pg.release_head_pgs()
    assert len(slice_pg.head_placement_groups) == 0

    # Call again, should not raise
    slice_pg.release_head_pgs()
    assert len(slice_pg.head_placement_groups) == 0


def test_pg_per_slice_release_head_pgs(ray_tpu_cluster):
    """Test that release_head_pgs(slice_index) releases the head PG for a specific slice."""
    multi_slice_pg = ray.util.tpu.slice_placement_group(
        topology="2x2x2",
        accelerator_version="v4",
        num_slices=2,
        pg_per_slice=True,
    )

    assert len(multi_slice_pg.head_placement_groups) == 2

    # Release head PG for slice 0
    multi_slice_pg.release_head_pgs(slice_index=0)
    assert len(multi_slice_pg.head_placement_groups) == 1

    # Release head PG for slice 1
    multi_slice_pg.release_head_pgs(slice_index=1)
    assert len(multi_slice_pg.head_placement_groups) == 0

    # Ensure idempotence
    multi_slice_pg.release_head_pgs(slice_index=1)
    assert len(multi_slice_pg.head_placement_groups) == 0


def test_shutdown_idempotent(ray_tpu_cluster):
    """Verifies that shutdown() is idempotent."""
    slice_pg = SlicePlacementGroup(topology="2x2x2", accelerator_version="v4")

    slice_pg.shutdown()
    assert slice_pg.placement_group is None
    assert len(slice_pg.head_placement_groups) == 0

    # Call again, should not raise
    slice_pg.shutdown()


def test_shutdown_safe_after_construction_failure():
    """Verifies that shutdown() is safe to call on a partially-constructed instance."""
    with patch(
        "ray.util.tpu.SlicePlacementGroup._reserve_slice",
        side_effect=RuntimeError("Test failure"),
    ):
        with pytest.raises(RuntimeError, match="Test failure"):
            SlicePlacementGroup(topology="2x2x2", accelerator_version="v4")

    # If the above didn't crash or leak resources, we are good.
    # We can also manually construct a partial instance and call shutdown.
    partial_pg = SlicePlacementGroup.__new__(SlicePlacementGroup)
    partial_pg._head_pgs = []
    partial_pg._placement_group = None

    # Should not raise even though it's missing attributes
    partial_pg.shutdown()


def test_release_head_pgs_after_ready_then_shutdown(ray_tpu_cluster):
    """Validates Slice PG lifecycle: wait until ready, release head PGs, then shutdown."""
    slice_pg = SlicePlacementGroup(topology="2x2x2", accelerator_version="v4")

    # Wait for ready
    ray.get(slice_pg.placement_group.ready())

    slice_pg.release_head_pgs()
    assert len(slice_pg.head_placement_groups) == 0

    slice_pg.shutdown()
    assert slice_pg.placement_group is None


@pytest.mark.parametrize(
    "input_endpoint, expected_host",
    [
        ("10.0.0.1", "10.0.0.1"),
        ("10.0.0.1:8471", "10.0.0.1"),
        ("node-0.cluster.local:8471", "node-0.cluster.local"),
        ("2001:db8::1", "2001:db8::1"),
        ("[2001:db8::1]:8471", "2001:db8::1"),
        ("[2001:db8::1]", "2001:db8::1"),
        ("", ""),
        ("   ", ""),
    ],
)
def test_strip_endpoint_port(input_endpoint, expected_host):
    """Ports and IPv6 brackets are stripped; bare IPv6 addresses are unchanged."""
    assert ray.util.tpu._strip_endpoint_port(input_endpoint) == expected_host


@pytest.mark.parametrize(
    "worker_hostnames, worker_id, kwargs, expected_env",
    [
        (
            "10.0.0.1:8471, 10.0.0.2:8471",
            0,
            {},
            {
                "TPU_WORKER_HOSTNAMES": "10.0.0.1,10.0.0.2",
                "TPU_PROCESS_ADDRESSES": "10.0.0.1:8471,10.0.0.2:8471",
                "TPU_PROCESS_PORT": "8471",
                "TPU_WORKER_ID": "0",
            },
        ),
        (
            ["10.0.0.1:8471", "10.0.0.2:8471"],
            0,
            {"process_bounds": "1,2,1", "chips_per_process_bounds": "2,2,1"},
            {
                "TPU_WORKER_HOSTNAMES": "10.0.0.1,10.0.0.2",
                "TPU_PROCESS_ADDRESSES": "10.0.0.1:8471,10.0.0.2:8471",
                "TPU_PROCESS_PORT": "8471",
                "TPU_WORKER_ID": "0",
                "TPU_PROCESS_BOUNDS": "1,2,1",
                "TPU_CHIPS_PER_PROCESS_BOUNDS": "2,2,1",
            },
        ),
        (
            "10.0.0.1:8471",
            None,
            {},
            {
                "TPU_WORKER_HOSTNAMES": "10.0.0.1",
                "TPU_PROCESS_ADDRESSES": "10.0.0.1:8471",
                "TPU_PROCESS_PORT": "8471",
                "TPU_WORKER_ID": "0",
            },
        ),
        (
            "10.0.0.1:8471, 10.0.0.2:8471",
            None,
            {},
            {
                "TPU_WORKER_HOSTNAMES": "10.0.0.1,10.0.0.2",
                "TPU_PROCESS_ADDRESSES": "10.0.0.1:8471,10.0.0.2:8471",
                "TPU_PROCESS_PORT": "8471",
            },
        ),
        (
            ["[2001:db8::1]:8471", "[2001:db8::2]:8471"],
            0,
            {},
            {
                "TPU_WORKER_HOSTNAMES": "2001:db8::1,2001:db8::2",
                "TPU_PROCESS_ADDRESSES": "[2001:db8::1]:8471,[2001:db8::2]:8471",
                "TPU_PROCESS_PORT": "8471",
                "TPU_WORKER_ID": "0",
            },
        ),
    ],
)
def test_get_jax_env_vars_free_function(
    monkeypatch, worker_hostnames, worker_id, kwargs, expected_env
):
    """Test get_jax_env_vars free function parsing, port stripping, and worker ID."""
    # The expected port is the 8471 default; do not inherit one from the host.
    monkeypatch.delenv("TPU_PROCESS_PORT", raising=False)
    assert (
        ray.util.tpu.get_jax_env_vars(worker_hostnames, worker_id=worker_id, **kwargs)
        == expected_env
    )


@pytest.mark.parametrize(
    "worker_hostnames, worker_id, match",
    [
        ("10.0.0.1,10.0.0.2", -1, "out of bounds"),
        ("10.0.0.1,10.0.0.2", 2, "out of bounds"),
        (" , ", 0, "at least one host"),
    ],
)
def test_get_jax_env_vars_rejects_invalid_input(worker_hostnames, worker_id, match):
    """get_jax_env_vars rejects an out-of-range worker_id and an empty host list."""
    with pytest.raises(ValueError, match=match):
        ray.util.tpu.get_jax_env_vars(worker_hostnames, worker_id=worker_id)


def test_slice_placement_group_worker_id_and_jax_env_vars(ray_tpu_cluster):
    """SlicePlacementGroup pins bundles to tpu-worker-id and builds JAX env vars."""
    spg = ray.util.tpu.slice_placement_group(
        topology="2x2x2",
        accelerator_version="v4",
        resources_per_bundle={"CPU": 0, "TPU": 1},
    )
    assert spg.num_hosts == 2
    assert spg.bundles_per_slice == 8
    # 8 bundles across 2 hosts -> bundles 0..3 pin worker 0, bundles 4..7 pin worker 1.
    assert [
        sel[ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY] for sel in spg.bundle_label_selector
    ] == ["0"] * 4 + ["1"] * 4

    ray.get(spg.placement_group.ready(), timeout=10)
    assert len(spg.get_worker_addrs()) == 2
    # Check real placement, not just the selectors: bundle i landed on the node
    # whose tpu-worker-id label equals i // bundles_per_host.
    node_worker_ids = {
        n["NodeID"]: n["Labels"][ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY]
        for n in ray.nodes()
    }
    pg_table = ray.util.placement_group_table(spg.placement_group)
    placed_worker_ids = [
        node_worker_ids[pg_table["bundles_to_node_id"][i]]
        for i in range(spg.bundles_per_slice)
    ]
    assert placed_worker_ids == ["0"] * 4 + ["1"] * 4

    shared_env = spg.get_jax_env_vars()
    assert "TPU_WORKER_ID" not in shared_env
    assert len(shared_env["TPU_WORKER_HOSTNAMES"].split(",")) == 2
    env0 = spg.get_jax_env_vars(worker_id=0)
    assert env0["TPU_WORKER_ID"] == "0"
    assert env0["TPU_WORKER_HOSTNAMES"] == shared_env["TPU_WORKER_HOSTNAMES"]
    assert spg.get_jax_env_vars(1)["TPU_WORKER_ID"] == "1"

    with pytest.raises(ValueError, match="out of bounds"):
        spg.get_jax_env_vars(worker_id=2)

    spg.shutdown()
    with pytest.raises(RuntimeError, match="shut down"):
        spg.get_worker_addrs()

    # User-supplied tpu-worker-id selectors take precedence over default pinning.
    custom_spg = ray.util.tpu.slice_placement_group(
        topology="2x2x2",
        accelerator_version="v4",
        bundle_label_selector=[
            {ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "1"},
            {ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "0"},
        ],
    )
    assert [
        sel[ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY]
        for sel in custom_spg.bundle_label_selector
    ] == ["1", "0"]
    custom_spg.shutdown()


def test_slice_placement_group_jax_env_vars_requires_placed_bundles(
    ray_start_cpu, monkeypatch
):
    """get_jax_env_vars raises for unplaced bundles and ignores the caller's
    TPU_WORKER_HOSTNAMES, which may belong to a different slice.
    """
    monkeypatch.setenv("TPU_WORKER_HOSTNAMES", "10.0.0.1")
    # No TPU nodes exist, so the single-host bundle stays pending.
    spg = SlicePlacementGroup(topology="2x2", accelerator_version="v6e")
    with pytest.raises(RuntimeError, match="Could not resolve TPU_WORKER_HOSTNAMES"):
        spg.get_jax_env_vars()
    spg.shutdown()


def test_chips_per_vm_zero_raises_value_error():
    """Verifies that passing chips_per_vm=0 explicitly raises a ValueError instead of silently using the topology default."""
    with pytest.raises(ValueError):
        SlicePlacementGroup(
            topology="2x2x2",
            accelerator_version="v4",
            chips_per_vm=0,
        )

    # Also verify when custom resources already include a "TPU" key
    with pytest.raises(ValueError):
        SlicePlacementGroup(
            topology="2x2x2",
            accelerator_version="v4",
            resources_per_bundle={"TPU": 4},
            chips_per_vm=0,
        )


@pytest.mark.parametrize(
    "topology, accelerator_version, tpus_per_bundle",
    [
        # A bundle larger than a 4-chip host.
        ("4x4", "v6e", 8),
        # 3 TPUs divide the 192-chip slice evenly but not a 4-chip host.
        ("4x4x12", "v4", 3),
    ],
)
def test_slice_placement_group_rejects_bundles_that_do_not_fit_hosts(
    topology, accelerator_version, tpus_per_bundle
):
    """SlicePlacementGroup raises before reserving a slice when its bundles
    cannot be spread evenly across the slice's hosts, since such a placement
    group can never be placed.
    """
    with pytest.raises(
        ValueError, match="must evenly divide the logical TPU devices per host"
    ):
        SlicePlacementGroup(
            topology=topology,
            accelerator_version=accelerator_version,
            resources_per_bundle={"TPU": tpus_per_bundle},
        )


@pytest.mark.parametrize("bad_chips_per_vm, tpus", [(3, 2), (12, 4)])
def test_slice_placement_group_rejects_non_divisible_chips_per_vm(
    bad_chips_per_vm, tpus
):
    """SlicePlacementGroup rejects chips_per_vm that does not evenly divide total chips."""
    with pytest.raises(ValueError, match="must evenly divide the total physical chips"):
        SlicePlacementGroup(
            topology="2x4",
            accelerator_version="v6e",
            chips_per_vm=bad_chips_per_vm,
            resources_per_bundle={"TPU": tpus},
        )


def _make_mock_slice_handle(
    num_bundles=2, chips_per_host=4, tpu_per_bundle=4, num_slices=1
):
    """Return a MagicMock that looks like a SlicePlacementGroup."""
    mock_handle = MagicMock(spec=SlicePlacementGroup)
    mock_handle._pg_per_slice = False
    mock_handle.num_slices = num_slices
    mock_handle.num_bundles = num_bundles
    mock_handle.chips_per_host = chips_per_host
    mock_handle.devices_per_host = chips_per_host
    mock_handle.bundle_resources = {"TPU": tpu_per_bundle, "CPU": 1.0}
    mock_pg = MagicMock()
    mock_handle.slice_placement_group = mock_pg
    mock_handle.placement_group = mock_pg
    return mock_handle


def _make_mock_fn():
    """Return a MagicMock that behaves like a @ray.remote function."""
    fn = MagicMock()
    fn.options.return_value = fn  # .options() returns itself for chaining
    fn.remote.return_value = MagicMock()  # each .remote() returns a fake ObjectRef
    return fn


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_creates_internal_slice(mock_spg_cls):
    """When tpu_slice=None a SlicePlacementGroup is constructed with the
    correct forwarded arguments."""
    mock_handle = _make_mock_slice_handle()
    mock_spg_cls.return_value = mock_handle

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", return_value=None):
            ray.util.tpu.run_on_slice(
                _make_mock_fn(),
                topology="2x2x2",
                accelerator_version="v4",
                num_slices=2,
                chips_per_vm=4,
                head_reservation_timeout_s=30.0,
            )

    mock_spg_cls.assert_called_once_with(
        topology="2x2x2",
        accelerator_version="v4",
        num_slices=2,
        chips_per_vm=4,
        head_reservation_timeout_s=30.0,
    )


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_uses_provided_slice(mock_spg_cls):
    """When tpu_slice= is provided, SlicePlacementGroup is never constructed
    and topology/accelerator_version are not required."""
    existing_handle = _make_mock_slice_handle()

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", return_value=None):
            ray.util.tpu.run_on_slice(
                _make_mock_fn(),
                tpu_slice=existing_handle,
            )

    mock_spg_cls.assert_not_called()


def test_run_on_slice_missing_topology_raises():
    """ValueError is raised when tpu_slice=None and topology or
    accelerator_version are omitted."""
    with pytest.raises(
        ValueError, match="topology and accelerator_version are required"
    ):
        ray.util.tpu.run_on_slice(_make_mock_fn(), accelerator_version="v4")

    with pytest.raises(
        ValueError, match="topology and accelerator_version are required"
    ):
        ray.util.tpu.run_on_slice(_make_mock_fn(), topology="2x2x2")


def test_run_on_slice_raises_value_error_if_slice_index_without_tpu_slice():
    with pytest.raises(
        ValueError,
        match="slice_index can only be used when an existing tpu_slice is provided.",
    ):
        ray.util.tpu.run_on_slice(
            _make_mock_fn(), topology="2x2x2", accelerator_version="v4", slice_index=0
        )


def test_run_on_slice_raises_value_error_if_slice_index_but_not_pg_per_slice():
    mock_slice = _make_mock_slice_handle()
    mock_slice._pg_per_slice = False
    with pytest.raises(
        ValueError,
        match="slice_index can only be used when tpu_slice was created with pg_per_slice=True.",
    ):
        ray.util.tpu.run_on_slice(_make_mock_fn(), tpu_slice=mock_slice, slice_index=0)


def test_run_on_slice_raises_value_error_if_invalid_slice_index():
    mock_slice = _make_mock_slice_handle()
    mock_slice._pg_per_slice = True
    mock_slice.num_slices = 2
    with pytest.raises(
        ValueError, match="Invalid slice_index 2. Must be between 0 and 1."
    ):
        ray.util.tpu.run_on_slice(_make_mock_fn(), tpu_slice=mock_slice, slice_index=2)
    with pytest.raises(
        ValueError, match="Invalid slice_index -1. Must be between 0 and 1."
    ):
        ray.util.tpu.run_on_slice(_make_mock_fn(), tpu_slice=mock_slice, slice_index=-1)


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_dispatches_one_task_per_bundle(mock_spg_cls):
    """run_on_slice returns exactly num_bundles ObjectRefs."""
    num_bundles = 3
    mock_handle = _make_mock_slice_handle(num_bundles=num_bundles)
    mock_spg_cls.return_value = mock_handle
    fn = _make_mock_fn()

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", return_value=None):
            refs = ray.util.tpu.run_on_slice(
                fn, topology="2x2x2", accelerator_version="v4"
            )

    assert len(refs) == num_bundles
    assert fn.options.call_count == num_bundles


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_applies_unique_bundle_index_per_task(mock_spg_cls):
    """Each task scheduled by run_on_slice uses a distinct, sequential placement_group_bundle_index."""
    num_bundles = 4
    mock_handle = _make_mock_slice_handle(num_bundles=num_bundles)
    mock_spg_cls.return_value = mock_handle
    fn = _make_mock_fn()

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", return_value=None):
            ray.util.tpu.run_on_slice(fn, topology="2x2x2", accelerator_version="v4")

    bundle_indices = [
        call.kwargs["scheduling_strategy"].placement_group_bundle_index
        for call in fn.options.call_args_list
    ]
    assert bundle_indices == list(range(num_bundles))


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_scheduling_strategy_references_correct_pg(mock_spg_cls):
    """The scheduling_strategy in every .options() call references the
    slice's placement group object."""
    mock_handle = _make_mock_slice_handle(num_bundles=2)
    mock_spg_cls.return_value = mock_handle
    fn = _make_mock_fn()

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", return_value=None):
            ray.util.tpu.run_on_slice(fn, topology="2x2x2", accelerator_version="v4")

    for call in fn.options.call_args_list:
        assert (
            call.kwargs["scheduling_strategy"].placement_group
            is mock_handle.placement_group
        )


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_sets_num_cpus_zero_and_tpu_resources(mock_spg_cls):
    """Every task is dispatched with num_cpus=0 and resources={"TPU": N}."""
    tpu_per_bundle = 8
    mock_handle = _make_mock_slice_handle(tpu_per_bundle=tpu_per_bundle)
    mock_spg_cls.return_value = mock_handle
    fn = _make_mock_fn()

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", return_value=None):
            ray.util.tpu.run_on_slice(fn, topology="2x2x2", accelerator_version="v4")

    for call in fn.options.call_args_list:
        assert call.kwargs["num_cpus"] == 0
        assert call.kwargs["resources"] == {"TPU": tpu_per_bundle}


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_tpu_count_falls_back_to_devices_per_host(mock_spg_cls):
    """When bundle_resources has no 'TPU' key, the TPU resource count
    falls back to devices_per_host."""
    devices_per_host = 8
    mock_handle = _make_mock_slice_handle()
    mock_handle.devices_per_host = devices_per_host
    # Remove the 'TPU' key so the fallback path is exercised.
    mock_handle.bundle_resources = {"CPU": 1.0}
    mock_spg_cls.return_value = mock_handle
    fn = _make_mock_fn()

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", return_value=None):
            ray.util.tpu.run_on_slice(fn, topology="2x2x2", accelerator_version="v4")

    for call in fn.options.call_args_list:
        assert call.kwargs["resources"] == {"TPU": devices_per_host}


def test_run_on_slice_non_remote_fn_raises_type_error():
    """A plain (non-remote) function raises TypeError with a clear message."""

    def plain_fn():
        pass

    with pytest.raises(TypeError, match="@ray.remote"):
        ray.util.tpu.run_on_slice(plain_fn, topology="2x2x2", accelerator_version="v4")


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_forwards_args_and_kwargs(mock_spg_cls):
    """Positional and keyword arguments are forwarded unchanged to every task."""
    mock_handle = _make_mock_slice_handle(num_bundles=2)
    mock_spg_cls.return_value = mock_handle
    fn = _make_mock_fn()

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", return_value=None):
            ray.util.tpu.run_on_slice(
                fn,
                "pos_arg",
                topology="2x2x2",
                accelerator_version="v4",
                my_kwarg="hello",
            )

    # fn.options() returns fn itself (chained mock), so .remote() calls land on fn
    assert fn.remote.call_count == 2
    for call in fn.remote.call_args_list:
        assert call.args == ("pos_arg",)
        assert call.kwargs == {"my_kwarg": "hello"}


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_releases_head_pgs_when_owns_slice(mock_spg_cls):
    """When run_on_slice creates the slice internally it releases head PGs
    after the placement group becomes ready."""
    mock_handle = _make_mock_slice_handle()
    mock_spg_cls.return_value = mock_handle

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", return_value=None):
            ray.util.tpu.run_on_slice(
                _make_mock_fn(), topology="2x2x2", accelerator_version="v4"
            )

    mock_handle.release_head_pgs.assert_called_once()


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_does_not_release_head_pgs_when_provided(mock_spg_cls):
    """When the caller owns the SlicePlacementGroup, run_on_slice must not
    release its head PGs."""
    existing_handle = _make_mock_slice_handle()

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", return_value=None):
            ray.util.tpu.run_on_slice(
                _make_mock_fn(),
                topology="2x2x2",
                accelerator_version="v4",
                tpu_slice=existing_handle,
            )

    existing_handle.release_head_pgs.assert_not_called()


@pytest.mark.parametrize("pg_per_slice, slice_index", [(False, None), (True, 0)])
def test_run_on_slice_raises_if_provided_slice_is_shut_down(pg_per_slice, slice_index):
    """A ValueError is raised when tpu_slice has already been shut down."""
    shut_down_handle = _make_mock_slice_handle(num_slices=2)
    shut_down_handle._pg_per_slice = pg_per_slice
    if pg_per_slice:
        shut_down_handle.slice_placement_groups = []
    else:
        shut_down_handle.slice_placement_group = None
        shut_down_handle.placement_group = None

    with pytest.raises(ValueError, match="already been shut down"):
        ray.util.tpu.run_on_slice(
            _make_mock_fn(),
            tpu_slice=shut_down_handle,
            slice_index=slice_index,
        )


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_pg_ready_exception_shuts_down_owned_slice(mock_spg_cls):
    """If pg.ready() resolves with an exception (e.g. PG was removed),
    ray.wait still returns it as ready. ray.get then surfaces the error;
    the internally-created slice must be shut down before re-raising."""
    mock_handle = _make_mock_slice_handle()
    mock_spg_cls.return_value = mock_handle

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", side_effect=RuntimeError("PG failed")):
            with pytest.raises(RuntimeError, match="PG failed"):
                ray.util.tpu.run_on_slice(
                    _make_mock_fn(),
                    topology="2x2x2",
                    accelerator_version="v4",
                )

    mock_handle.shutdown.assert_called_once()


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_pg_ready_exception_does_not_shutdown_provided_slice(mock_spg_cls):
    """If pg.ready() resolves with an exception and the slice was provided
    by the caller, shutdown() must not be called."""
    existing_handle = _make_mock_slice_handle()

    with patch.object(ray, "wait", return_value=([MagicMock()], [])):
        with patch.object(ray, "get", side_effect=RuntimeError("PG failed")):
            with pytest.raises(RuntimeError):
                ray.util.tpu.run_on_slice(
                    _make_mock_fn(),
                    tpu_slice=existing_handle,
                )

    existing_handle.shutdown.assert_not_called()


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_timeout_shuts_down_owned_slice(mock_spg_cls):
    """On a pg_ready timeout, the internally-created slice is shut down
    before the TimeoutError is raised."""
    mock_handle = _make_mock_slice_handle()
    mock_spg_cls.return_value = mock_handle

    with patch.object(ray, "wait", return_value=([], [MagicMock()])):
        with pytest.raises(TimeoutError, match="was not ready within"):
            ray.util.tpu.run_on_slice(
                _make_mock_fn(),
                topology="2x2x2",
                accelerator_version="v4",
                pg_ready_timeout_s=5.0,
            )

    mock_handle.shutdown.assert_called_once()


@patch("ray.util.tpu.SlicePlacementGroup")
def test_run_on_slice_timeout_does_not_shutdown_provided_slice(mock_spg_cls):
    """On a pg_ready timeout, a caller-provided slice is never shut down."""
    existing_handle = _make_mock_slice_handle()

    with patch.object(ray, "wait", return_value=([], [MagicMock()])):
        with pytest.raises(TimeoutError):
            ray.util.tpu.run_on_slice(
                _make_mock_fn(),
                topology="2x2x2",
                accelerator_version="v4",
                tpu_slice=existing_handle,
                pg_ready_timeout_s=5.0,
            )

    existing_handle.shutdown.assert_not_called()


def test_run_on_slice_integration_basic(ray_tpu_cluster):
    """End-to-end: run_on_slice schedules one task per host and all tasks
    complete successfully. Uses the two-host v4-16 (2x2x2) fixture."""

    @ray.remote
    def tpu_work():
        return ray.get_runtime_context().get_node_id()

    refs = ray.util.tpu.run_on_slice(
        tpu_work,
        topology="2x2x2",
        accelerator_version="v4",
    )

    # 2x2x2 v4 has 2 hosts => 2 refs
    assert len(refs) == 2
    node_ids = ray.get(refs)
    # Each task ran on a distinct node
    assert len(set(node_ids)) == 2


def test_run_on_slice_integration_with_provided_slice(ray_tpu_cluster):
    """When a SlicePlacementGroup is supplied, run_on_slice uses it without
    creating or tearing down any extra placement groups."""

    @ray.remote
    def tpu_work():
        return ray.get_runtime_context().get_node_id()

    slice_handle = ray.util.tpu.slice_placement_group(
        topology="2x2x2", accelerator_version="v4"
    )
    ray.get(slice_handle.placement_group.ready())

    refs = ray.util.tpu.run_on_slice(tpu_work, tpu_slice=slice_handle)
    assert len(refs) == 2
    ray.get(refs)

    # The slice handle is intact: caller can still use and shut it down.
    assert slice_handle.placement_group is not None
    slice_handle.shutdown()


def test_run_on_slice_integration_pg_per_slice_slice_index(ray_tpu_cluster):
    """Test dispatching to specific slices when pg_per_slice=True."""

    @ray.remote
    def tpu_work():
        return ray.get_runtime_context().get_node_id()

    slice_handle = ray.util.tpu.slice_placement_group(
        topology="2x2x2",
        accelerator_version="v4",
        num_slices=2,
        pg_per_slice=True,
    )
    ray.get([pg.ready() for pg in slice_handle.slice_placement_groups])

    # Dispatch to slice 0
    refs_0 = ray.util.tpu.run_on_slice(
        tpu_work,
        tpu_slice=slice_handle,
        slice_index=0,
    )
    assert len(refs_0) == 2

    # Dispatch to slice 1
    refs_1 = ray.util.tpu.run_on_slice(
        tpu_work,
        tpu_slice=slice_handle,
        slice_index=1,
    )
    assert len(refs_1) == 2

    node_ids_0 = set(ray.get(refs_0))
    node_ids_1 = set(ray.get(refs_1))

    assert len(node_ids_0) == 2
    assert len(node_ids_1) == 2
    assert node_ids_0.isdisjoint(node_ids_1)

    slice_handle.shutdown()


def test_run_on_slice_integration_multi_slice(ray_tpu_cluster):
    """With num_slices=2 the function reserves both slices and dispatches
    one task per host across both (2 hosts * 2 slices = 4 tasks)."""

    @ray.remote
    def tpu_work():
        return ray.get_runtime_context().get_node_id()

    refs = ray.util.tpu.run_on_slice(
        tpu_work,
        topology="2x2x2",
        accelerator_version="v4",
        num_slices=2,
    )

    assert len(refs) == 4
    node_ids = ray.get(refs)
    assert len(set(node_ids)) == 4


def test_run_on_slice_integration_v6e_single_host(ray_v6e_tpu_cluster):
    """A single-host v6e-8 slice produces exactly one ref."""

    @ray.remote
    def tpu_work():
        return ray.get_runtime_context().get_node_id()

    refs = ray.util.tpu.run_on_slice(
        tpu_work,
        topology="2x4",
        accelerator_version="v6e",
    )

    assert len(refs) == 1
    ray.get(refs)


# Mock data for SubslicePlacementGroup tests.
# Chip coordinates for 4 workers of a 4x4 v6e slice (4 chips/VM each).
# Format per worker: list of [x, y] chip coordinates.
_4X4_MOCK_COORDS = [
    [[0, 0], [0, 1], [1, 0], [1, 1]],
    [[2, 0], [2, 1], [3, 0], [3, 1]],
    [[0, 2], [0, 3], [1, 2], [1, 3]],
    [[2, 2], [2, 3], [3, 2], [3, 3]],
]

_4X4_DISCOVERY_RESULTS = [
    {"node_id": f"node_{i}", "coords": _4X4_MOCK_COORDS[i]} for i in range(4)
]


def _make_dummy_nodes(slice_name: str, topology: str, n_workers: int):
    """Build a list of dummy Ray node dicts for use in mocked tests."""
    return [
        {
            "NodeID": f"node_{i}",
            "Alive": True,
            "Resources": {"TPU": 4},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: slice_name,
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: str(i),
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: topology,
            },
        }
        for i in range(n_workers)
    ]


@pytest.fixture
def mock_4x4_pgs():
    """Mock PlacementGroup objects for subslice integration tests.

    Clears the subslice runtime cache before and after each test to prevent
    cross-test pollution, and mocks internal KV and remote task dispatch so
    unit tests do not implicitly auto-initialize a local Ray cluster.
    """
    ray.util.tpu._tpu_subslice_cache.clear()
    kv_store = {}

    from ray.util.placement_group import PlacementGroup

    mock_head_pg = MagicMock(spec=PlacementGroup)
    mock_worker_pg = MagicMock(spec=PlacementGroup)
    mock_id = MagicMock()
    mock_id.is_nil.return_value = False
    mock_worker_pg.id = mock_id
    mock_worker_pg.bundle_count = 4
    mock_worker_pg.ready.return_value = "ready_ref"

    # Resolve mocked bundles to fake host IPs so discovery can build per-host env vars.
    with (
        patch(
            "ray.util.tpu._get_pg_bundle_node_ips",
            side_effect=lambda pg, indices: [f"10.0.0.{i}" for i in indices],
        ),
        patch(
            "ray.experimental.internal_kv._internal_kv_get",
            side_effect=lambda k, namespace=None: kv_store.get((namespace, k)),
        ),
        patch(
            "ray.experimental.internal_kv._internal_kv_put",
            side_effect=lambda k, v, overwrite=False, namespace=None: kv_store.__setitem__(
                (namespace, k), v
            ),
        ),
        patch(
            "ray.remote_function.RemoteFunction._remote",
            return_value=MagicMock(),
        ),
    ):
        try:
            yield mock_head_pg, mock_worker_pg
        finally:
            ray.util.tpu._tpu_subslice_cache.clear()


# ---------------------------------------------------------------------------
# Cluster-aware parent topology resolution
# ---------------------------------------------------------------------------


def _alive_node(topology: str) -> dict:
    """Minimal alive node dict with the given topology label."""
    return {"Alive": True, "Labels": {ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: topology}}


def _slice_nodes(
    slice_name: str, topology: str, n_workers: int = 4, tpus_per_node: int = 4
):
    """Node dicts for one slice with slice-name-prefixed NodeIDs, so multiple
    slices can coexist in a single test without NodeID collisions.
    """
    return [
        {
            "NodeID": f"{slice_name}-w{i}",
            "Alive": True,
            "Resources": {"TPU": tpus_per_node},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: slice_name,
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: str(i),
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: topology,
            },
        }
        for i in range(n_workers)
    ]


def _mock_worker_pg():
    """A MagicMock PlacementGroup whose id reports non-nil (i.e. created OK)."""
    from ray.util.placement_group import PlacementGroup

    mock_pg = MagicMock(spec=PlacementGroup)
    mock_id = MagicMock()
    mock_id.is_nil.return_value = False
    mock_pg.id = mock_id
    return mock_pg


# Standard 4x4 worker-ID -> physical_worker_id mapping.
_SUBSLICE_4X4_PHYSICAL_IDS = {
    "0": 0,
    "1": 1,
    "2": 2,
    "3": 3,
}


@pytest.mark.parametrize(
    "subslice, cluster_topos, expected",
    [
        # All valid parents returned, sorted smallest-first.
        ("2x4", ["4x4", "16x16"], ["4x4", "16x16"]),
        # Uses the cluster's actual topology, not the theoretical minimum
        # (regression: 2x2 on a 16x16-only cluster must resolve to 16x16).
        ("2x2", ["16x16"], ["16x16"]),
        # Multiple valid topologies all returned, sorted.
        ("2x2", ["4x4", "8x8", "16x16"], ["4x4", "8x8", "16x16"]),
        # Subslice itself is excluded (no strictly larger parent present).
        ("4x4", ["4x4"], []),
        # No cluster topology can contain the subslice.
        ("16x16", ["4x4"], []),
        # 3D topologies resolve correctly.
        ("2x2x2", ["4x4x4", "8x8x8"], ["4x4x4", "8x8x8"]),
        # Parent axes must be exact multiples of the subslice axes (12 % 8 != 0).
        ("4x4x8", ["4x4x12", "4x4x16"], ["4x4x16"]),
    ],
)
def test_find_valid_parent_topologies(subslice, cluster_topos, expected):
    """Valid parents are all cluster topologies whose host grid axes are exact
    multiples of the subslice's axes, sorted smallest-first; the subslice
    itself is excluded.
    """
    nodes = [_alive_node(t) for t in cluster_topos]
    assert _find_valid_parent_topologies(subslice, nodes) == expected


def test_find_valid_parent_topologies_ignores_dead_nodes():
    """Dead nodes' topology labels are not considered."""
    nodes = [
        {"Alive": False, "Labels": {ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "4x4"}},
        _alive_node("16x16"),
    ]
    assert _find_valid_parent_topologies("2x2", nodes) == ["16x16"]


# ---------------------------------------------------------------------------
# Validation tests
# ---------------------------------------------------------------------------


def test_subslice_placement_group_validation():
    """Test validation and error handling for subslice_placement_group."""
    # Invalid subslice topology for accelerator (non-numeric)
    with pytest.raises(
        ValueError,
        match="is not valid for accelerator version",
    ):
        ray.util.tpu.subslice_placement_group(
            subslice_topology="invalid_topology",
            accelerator_version="v6e",
        )

    # Subslice topology is not supported for this accelerator
    with pytest.raises(
        ValueError,
        match="is not valid for accelerator version",
    ):
        ray.util.tpu.subslice_placement_group(
            subslice_topology="2x2x2",  # 3D not valid for v6e
            accelerator_version="v6e",
        )

    # chips_per_vm must be positive
    with pytest.raises(ValueError, match="chips_per_vm must be positive"):
        ray.util.tpu.subslice_placement_group(
            subslice_topology="2x4",
            accelerator_version="v6e",
            chips_per_vm=0,
        )


# SubslicePlacementGroup mocked integration tests


def test_subslice_placement_group_basic_mocked(mock_4x4_pgs):
    """Test full SubslicePlacementGroup lifecycle with mocked discovery."""
    mock_head_pg, mock_worker_pg = mock_4x4_pgs
    slice_name = "test-slice-basic"
    dummy_nodes = _make_dummy_nodes(slice_name, "4x4", 4)

    all_free = {f"node_{i}": {"TPU": 4} for i in range(4)}

    with (
        patch(
            "ray.util.tpu.reserve_tpu_slice",
            return_value=(slice_name, mock_head_pg),
        ),
        patch("ray.util.tpu.placement_group", return_value=mock_worker_pg),
        patch("ray.nodes", return_value=dummy_nodes),
        patch("ray.get") as mock_ray_get,
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=all_free,
        ),
    ):
        mock_ray_get.side_effect = [None, _4X4_DISCOVERY_RESULTS]

        sg = ray.util.tpu.subslice_placement_group(
            subslice_topology="2x4",
            accelerator_version="v6e",
            chips_per_vm=4,
        )

        assert sg.parent_topology == "4x4"
        assert sg.subslice_topology == "2x4"
        assert sg.subslice_index == 0
        assert sg.slice_name == slice_name
        assert sg.num_hosts == 2  # 2 workers in a 2x4 subslice of 4x4
        assert sg.chips_per_host == 4
        assert sg.bundle_resources == {"CPU": 1, "TPU": 4}
        assert len(sg.bundle_label_selector) == 2

        # Verify cache was populated with each worker's physical position.
        assert (
            ray.util.tpu._tpu_subslice_cache[slice_name] == _SUBSLICE_4X4_PHYSICAL_IDS
        )
        # A 2x4 subslice is 2 chips wide in x and 4 tall in y. Each host owns a
        # 2x2 chip block, so subslice 0 selects workers 0 and 2 (x in {0, 1}).
        assert [s["ray.io/tpu-worker-id"] for s in sg.bundle_label_selector] == [
            "0",
            "2",
        ]

        sg.shutdown()


def test_subslice_auto_select_skips_busy_first_subslice(mock_4x4_pgs):
    """Auto-select skips a fully-occupied subslice and picks the next idle one.

    Workers 0 and 2 form subslice 0; workers 1 and 3 form subslice 1.
    With subslice 0 fully busy, auto-select should pick subslice 1.
    """
    mock_head_pg, mock_worker_pg = mock_4x4_pgs
    slice_name = "test-slice-skip-busy"
    dummy_nodes = _make_dummy_nodes(slice_name, "4x4", 4)

    # Pre-populate cache so no discovery is needed.
    ray.util.tpu._tpu_subslice_cache[slice_name] = _SUBSLICE_4X4_PHYSICAL_IDS

    # Workers 0 and 2 (subslice 0) fully occupied; workers 1 and 3 idle. A fully
    # allocated node omits "TPU" from Ray's sparse available-resources map.
    avail = {
        "node_0": {"CPU": 8},
        "node_1": {"TPU": 4},
        "node_2": {"CPU": 8},
        "node_3": {"TPU": 4},
    }

    with (
        patch("ray.util.tpu.placement_group", return_value=mock_worker_pg),
        patch("ray.nodes", return_value=dummy_nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=avail,
        ),
    ):
        sg = ray.util.tpu.subslice_placement_group(
            subslice_topology="2x4",
            accelerator_version="v6e",
            chips_per_vm=4,
        )

    assert sg.subslice_index == 1
    assert sg.num_hosts == 2
    sg.shutdown()


def test_subslice_select_specific_index_success(mock_4x4_pgs):
    """Specifying subslice_index selects that specific subslice even if others are idle."""
    mock_head_pg, mock_worker_pg = mock_4x4_pgs
    slice_name = "test-slice-specific-index"
    dummy_nodes = _make_dummy_nodes(slice_name, "4x4", 4)

    # Pre-populate cache so no discovery is needed.
    ray.util.tpu._tpu_subslice_cache[slice_name] = _SUBSLICE_4X4_PHYSICAL_IDS

    # All workers idle.
    avail = {
        "node_0": {"TPU": 4},
        "node_1": {"TPU": 4},
        "node_2": {"TPU": 4},
        "node_3": {"TPU": 4},
    }

    with (
        patch("ray.util.tpu.placement_group", return_value=mock_worker_pg),
        patch("ray.nodes", return_value=dummy_nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=avail,
        ),
    ):
        sg = ray.util.tpu.subslice_placement_group(
            subslice_topology="2x4",
            accelerator_version="v6e",
            chips_per_vm=4,
            subslice_index=1,
        )

    assert sg.subslice_index == 1
    assert sg.num_hosts == 2
    sg.shutdown()


def test_subslice_select_specific_index_busy(mock_4x4_pgs):
    """Specifying subslice_index fails if that specific subslice is busy, even if others are idle."""
    mock_head_pg, mock_worker_pg = mock_4x4_pgs
    slice_name = "test-slice-specific-index-busy"
    dummy_nodes = _make_dummy_nodes(slice_name, "4x4", 4)

    # Pre-populate cache so no discovery is needed.
    ray.util.tpu._tpu_subslice_cache[slice_name] = _SUBSLICE_4X4_PHYSICAL_IDS

    # Workers 1 and 3 (subslice 1) busy; workers 0 and 2 (subslice 0) idle.
    avail = {
        "node_0": {"TPU": 4},
        "node_1": {"TPU": 0},
        "node_2": {"TPU": 4},
        "node_3": {"TPU": 0},
    }

    with (
        patch("ray.util.tpu.placement_group", return_value=mock_worker_pg),
        patch("ray.nodes", return_value=dummy_nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=avail,
        ),
    ):
        with pytest.raises(RuntimeError, match="No subslice of '2x4' is schedulable"):
            ray.util.tpu.subslice_placement_group(
                subslice_topology="2x4",
                accelerator_version="v6e",
                chips_per_vm=4,
                subslice_index=1,
            )


def test_subslice_release_head_pgs_and_shutdown():
    """Test that release_head_pgs and shutdown are idempotent."""
    from ray.util.placement_group import PlacementGroup

    mock_pg = MagicMock(spec=PlacementGroup)
    mock_head = MagicMock(spec=PlacementGroup)

    sg = SubslicePlacementGroup(
        placement_group=mock_pg,
        parent_topology="4x4",
        subslice_topology="2x4",
        subslice_index=0,
        slice_name="test-slice",
        num_hosts=2,
        chips_per_host=4,
        bundle_resources={"TPU": 4, "CPU": 1},
        head_placement_groups=[mock_head],
    )

    assert len(sg.head_placement_groups) == 1
    sg.release_head_pgs()
    assert len(sg.head_placement_groups) == 0
    # Idempotent
    sg.release_head_pgs()
    assert len(sg.head_placement_groups) == 0

    sg.shutdown()
    assert sg.placement_group is None
    # Idempotent
    sg.shutdown()
    assert sg.placement_group is None


def test_subslice_cache_hit_after_discovery(mock_4x4_pgs):
    """Test that a second subslice request uses the runtime cache, not discovery."""
    mock_head_pg, mock_worker_pg = mock_4x4_pgs
    slice_name = "test-slice-cache"
    dummy_nodes = _make_dummy_nodes(slice_name, "4x4", 4)

    all_free = {f"node_{i}": {"TPU": 4} for i in range(4)}

    with (
        patch(
            "ray.util.tpu.reserve_tpu_slice",
            return_value=(slice_name, mock_head_pg),
        ) as mock_reserve,
        patch("ray.util.tpu.placement_group", return_value=mock_worker_pg),
        patch("ray.nodes", return_value=dummy_nodes),
        patch("ray.get") as mock_ray_get,
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=all_free,
        ),
    ):
        mock_ray_get.side_effect = [None, _4X4_DISCOVERY_RESULTS]

        # First call: triggers discovery and populates the runtime cache.
        sg1 = ray.util.tpu.subslice_placement_group(
            subslice_topology="2x4",
            accelerator_version="v6e",
            chips_per_vm=4,
        )
        assert mock_reserve.call_count == 1
        sg1.shutdown()

        # Second call with the same topology: must hit the runtime cache and
        # not trigger another slice reservation or coordinate discovery.
        mock_reserve.reset_mock()
        sg2 = ray.util.tpu.subslice_placement_group(
            subslice_topology="2x4",
            accelerator_version="v6e",
            chips_per_vm=4,
        )
        assert mock_reserve.call_count == 0  # Cache hit — no discovery.
        sg2.shutdown()


def test_discover_skips_fan_out_when_kv_already_populated(mock_4x4_pgs):
    """When the KV store already has physical worker IDs for the reserved slice,
    _discover_and_persist_subslices returns the cached data without running
    coordinate discovery.

    This covers the concurrent-caller scenario: the first caller discovers the
    slice, persists to KV, then releases the head PG. The second caller was
    blocked waiting for that head PG; when it finally acquires the slice it
    checks the KV (written by the first caller before shutdown) and short-circuits
    rather than repeating the expensive coordinate fan-out.
    """
    mock_head_pg, mock_worker_pg = mock_4x4_pgs
    slice_name = "test-slice-concurrent"

    # Pre-populate the KV store as a concurrent caller would have done.
    ray.experimental.internal_kv._internal_kv_put(
        ray.util.tpu._get_subslice_kv_key(slice_name),
        json.dumps(_SUBSLICE_4X4_PHYSICAL_IDS).encode(),
        namespace=ray.util.tpu._TPU_SUBSLICE_KV_NAMESPACE,
    )

    with (
        patch(
            "ray.util.tpu.reserve_tpu_slice",
            return_value=(slice_name, mock_head_pg),
        ),
        patch("ray.util.tpu.placement_group", return_value=mock_worker_pg) as mock_pg,
        patch("ray.util.tpu.remove_placement_group"),
        patch("ray.get") as mock_ray_get,
    ):
        mock_ray_get.return_value = None

        result_name, result_ids = ray.util.tpu._discover_and_persist_subslices(
            "4x4", "v6e", 4, None
        )

    assert result_name == slice_name
    assert result_ids == _SUBSLICE_4X4_PHYSICAL_IDS
    # The KV is checked immediately after the head reservation, before the
    # worker PG is built or awaited, so a hit does zero ray.get (no .ready(),
    # no fan-out) and never even constructs the worker PG.
    assert mock_ray_get.call_count == 0, (
        f"Expected no ray.get on a KV hit, got {mock_ray_get.call_count}. "
        "The worker PG was built/awaited despite KV data being present."
    )
    assert mock_pg.call_count == 0


def test_discover_single_host_topology_completeness_check(mock_4x4_pgs):
    """Regression: single-host v6e 2x4 (8 chips/VM, 1 bundle) discovery must
    not reject a healthy slice.

    _get_worker_dims_for_topology returns (1, 2) for "2x4", implying 2 expected
    workers on 4-chip hosts. But with chips_per_vm=8 there is only 1 host
    (8 chips / 8 chips-per-VM), so the fan-out produces 1 result. The
    completeness check must use full_slice.num_hosts (the runtime value) rather
    than the 4-chip-per-host worker grid, otherwise a healthy single-host slice
    always raises.
    """
    mock_head_pg, mock_worker_pg = mock_4x4_pgs
    slice_name = "test-slice-singlehost"

    # 8 chips covering the full 2x4 grid (x=0..1, y=0..3).
    single_host_coords = [[i % 2, i // 2] for i in range(8)]
    single_host_discovery = [{"node_id": "node_0", "coords": single_host_coords}]

    dummy_nodes = [
        {
            "NodeID": "node_0",
            "Alive": True,
            "Resources": {"TPU": 8},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: slice_name,
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "0",
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x4",
            },
        }
    ]

    with (
        patch(
            "ray.util.tpu.reserve_tpu_slice",
            return_value=(slice_name, mock_head_pg),
        ),
        patch("ray.util.tpu.placement_group", return_value=mock_worker_pg),
        patch("ray.util.tpu.remove_placement_group"),
        patch("ray.nodes", return_value=dummy_nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value={"node_0": {"TPU": 8}},
        ),
        patch("ray.get") as mock_ray_get,
        patch.object(
            ray.remote_function.RemoteFunction,
            "options",
            autospec=True,
            side_effect=ray.remote_function.RemoteFunction.options,
        ) as spy_options,
    ):
        # ray.get called twice: once for .ready(), once for the 1-task fan-out.
        mock_ray_get.side_effect = [None, single_host_discovery]

        # Must not raise RuntimeError("incomplete or returned invalid IDs") for the lone host.
        # Discovery always pins to a specific slice (as the main loop does).
        result_name, result_ids = ray.util.tpu._discover_and_persist_subslices(
            "2x4", "v6e", 8, None, target_slice_name=slice_name
        )

    assert result_name == slice_name
    assert result_ids == {"0": 0}
    assert spy_options.call_args.kwargs["resources"] == {"TPU": 8}


@pytest.mark.parametrize(
    "fourth_host_coords",
    [
        pytest.param([], id="incomplete"),
        pytest.param(_4X4_MOCK_COORDS[0], id="duplicate"),
    ],
)
def test_discover_raises_when_workers_incomplete_or_duplicate(
    mock_4x4_pgs, fourth_host_coords
):
    """If a worker returns no chip coordinates or reports another host's chip
    coordinates, _discover_and_persist_subslices raises RuntimeError rather than
    persisting an incomplete or duplicate mapping.
    """
    mock_head_pg, mock_worker_pg = mock_4x4_pgs
    slice_name = "test-slice-invalid"
    dummy_nodes = _make_dummy_nodes(slice_name, "4x4", 4)

    invalid_results = [
        {"node_id": f"node_{i}", "coords": _4X4_MOCK_COORDS[i]} for i in range(3)
    ] + [{"node_id": "node_3", "coords": fourth_host_coords}]

    with (
        patch(
            "ray.util.tpu.reserve_tpu_slice",
            return_value=(slice_name, mock_head_pg),
        ),
        patch("ray.util.tpu.placement_group", return_value=mock_worker_pg),
        patch("ray.util.tpu.remove_placement_group"),
        patch("ray.nodes", return_value=dummy_nodes),
        patch("ray.get") as mock_ray_get,
    ):
        mock_ray_get.side_effect = [None, invalid_results]
        with pytest.raises(RuntimeError, match="incomplete or returned invalid IDs"):
            ray.util.tpu._discover_and_persist_subslices("4x4", "v6e", 4, None)

    # Nothing should have been persisted for the invalid slice.
    assert slice_name not in ray.util.tpu._tpu_subslice_cache


def test_subslice_continues_scheduling_when_kv_lookup_fails():
    """A GCS internal-KV lookup failure during cache refresh is swallowed so
    scheduling proceeds to discovery instead of aborting.
    """
    ray.util.tpu._tpu_subslice_cache.clear()

    nodes = _slice_nodes("slice-x", "4x4")
    avail = {f"slice-x-w{i}": {"TPU": 4} for i in range(4)}  # fully idle

    reached = {}

    def _fake_discover(
        parent_topology, version, chips_per_vm, timeout, target_slice_name=None
    ):
        reached["parent"] = parent_topology
        reached["target"] = target_slice_name
        raise RuntimeError("stop-loop")  # break out of the retry loop

    with (
        patch("ray.nodes", return_value=nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=avail,
        ),
        patch(
            "ray.experimental.internal_kv._internal_kv_get",
            side_effect=RuntimeError("gcs unavailable"),
        ),
        patch(
            "ray.util.tpu._discover_and_persist_subslices",
            side_effect=_fake_discover,
        ),
        pytest.raises(RuntimeError, match="stop-loop"),
    ):
        ray.util.tpu.subslice_placement_group(
            subslice_topology="2x2",
            accelerator_version="v6e",
            chips_per_vm=4,
        )

    # KV failure did not abort scheduling: we reached discovery, pinned to the
    # specific idle slice.
    assert reached.get("parent") == "4x4"
    assert reached.get("target") == "slice-x"


@pytest.mark.parametrize(
    "ray_get_side_effect, expected_match",
    [
        ([ray.exceptions.GetTimeoutError("not ready")], "become ready for subslice"),
        (
            [None, ray.exceptions.GetTimeoutError("discovery hung")],
            "RAY_TPU_SLICE_DISCOVERY_TIMEOUT_S",
        ),
    ],
)
def test_discover_bounds_ready_and_discovery_waits(
    mock_4x4_pgs, ray_get_side_effect, expected_match
):
    """Both the worker-PG readiness wait and the discovery task fan-out are
    bounded by timeouts; if either times out, _discover_and_persist_subslices
    raises a clear TimeoutError and cleans up without persisting partial state.
    """
    mock_head_pg, mock_worker_pg = mock_4x4_pgs
    slice_name = "test-slice-ready-timeout"

    with (
        patch(
            "ray.util.tpu.reserve_tpu_slice",
            return_value=(slice_name, mock_head_pg),
        ),
        patch("ray.util.tpu.placement_group", return_value=mock_worker_pg),
        patch("ray.util.tpu.remove_placement_group"),
        patch("ray.get", side_effect=ray_get_side_effect),
    ):
        with pytest.raises(TimeoutError, match=expected_match):
            ray.util.tpu._discover_and_persist_subslices("4x4", "v6e", 4, 1.0)

    # The reserved slice must not have been persisted.
    assert slice_name not in ray.util.tpu._tpu_subslice_cache


def test_find_available_subslice_skips_incomplete_subslices():
    """Subslices with fewer workers than the topology requires are skipped.

    Corrupted or partial cache data could leave a subslice entry with too few
    workers. Selecting such a subslice would produce a PG that never becomes
    fully ready. The incomplete subslice must be skipped in favour of a valid
    complete one.
    """
    slice_name = "test-slice-partial"
    parent_topology = "4x4"
    subslice_topology = "2x4"  # 2 workers per subslice

    # In a 4x4 slice, physical IDs {0, 2} form 2x4 subslice 0 and {1, 3} form
    # subslice 1. Subslice 0 has only 1 worker; subslice 1 is complete.
    worker_physical_ids = {
        "0": 0,
        "2": 1,
        "3": 3,
    }

    dummy_nodes = [
        {
            "NodeID": f"node_{wid}",
            "Alive": True,
            "Resources": {"TPU": 4},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: slice_name,
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: wid,
            },
        }
        for wid in ["0", "2", "3"]
    ]
    avail_resources = {f"node_{wid}": {"TPU": 4} for wid in ["0", "2", "3"]}
    slice_worker_to_node = {
        (
            node["Labels"][ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY],
            node["Labels"][ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY],
        ): node
        for node in dummy_nodes
    }

    result_ids, result_idx = ray.util.tpu._find_available_subslice(
        slice_name,
        parent_topology,
        subslice_topology,
        worker_physical_ids,
        avail_resources,
        slice_worker_to_node,
    )

    # Subslice 0 has only 1 worker and must be skipped.
    # Subslice 1 has 2 workers and all are idle, so it is selected.
    assert result_idx == 1
    assert result_ids == ["2", "3"]


def test_subslice_iterates_to_second_slice_when_first_is_occupied():
    """When a cluster has two slices of the same parent topology and the first
    is fully occupied, the second slice's subslice is selected instead of
    raising RuntimeError.
    """
    ray.util.tpu._tpu_subslice_cache.clear()

    # Pre-populate the runtime cache with two 4x4 slices.
    ray.util.tpu._tpu_subslice_cache["slice-A"] = _SUBSLICE_4X4_PHYSICAL_IDS
    ray.util.tpu._tpu_subslice_cache["slice-B"] = _SUBSLICE_4X4_PHYSICAL_IDS

    dummy_nodes = _slice_nodes("slice-A", "4x4") + _slice_nodes("slice-B", "4x4")

    # slice-A: all workers fully occupied; slice-B: all workers idle.
    avail_resources = {
        **{f"slice-A-w{i}": {"TPU": 0} for i in range(4)},
        **{f"slice-B-w{i}": {"TPU": 4} for i in range(4)},
    }

    with (
        patch("ray.nodes", return_value=dummy_nodes),
        patch("ray.util.tpu.placement_group", return_value=_mock_worker_pg()),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=avail_resources,
        ),
    ):
        sg = ray.util.tpu.subslice_placement_group(
            subslice_topology="2x4",
            accelerator_version="v6e",
            chips_per_vm=4,
        )

    assert sg.slice_name == "slice-B"
    assert sg.subslice_index in (0, 1)
    assert sg.num_hosts == 2
    sg.shutdown()


def test_subslice_uses_any_valid_parent():
    """When all subslices of the smallest valid parent are occupied, the
    scheduler tries the next larger valid parent topology instead of failing.

    Cluster: one "4x4" slice (smallest parent, both subslices of "2x4" fully
    occupied) and one "16x16" slice (larger parent, an idle "2x4" subslice).
    """
    ray.util.tpu._tpu_subslice_cache.clear()

    slice_small = "slice-4x4"
    slice_large = "slice-16x16"

    ray.util.tpu._tpu_subslice_cache[slice_small] = _SUBSLICE_4X4_PHYSICAL_IDS
    ray.util.tpu._tpu_subslice_cache[slice_large] = {str(i): i for i in range(64)}

    all_nodes = _slice_nodes(slice_small, "4x4") + _slice_nodes(
        slice_large, "16x16", n_workers=64
    )

    # "4x4" slice: all workers busy; "16x16" slice: all workers free.
    avail = {
        **{f"{slice_small}-w{i}": {"TPU": 0} for i in range(4)},
        **{f"{slice_large}-w{i}": {"TPU": 4} for i in range(64)},
    }

    with (
        patch("ray.nodes", return_value=all_nodes),
        patch("ray.util.tpu.placement_group", return_value=_mock_worker_pg()),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=avail,
        ),
    ):
        sg = ray.util.tpu.subslice_placement_group(
            subslice_topology="2x4",
            accelerator_version="v6e",
            chips_per_vm=4,
        )

    # Must have selected from the "16x16" parent, not the occupied "4x4".
    assert sg.parent_topology == "16x16"
    assert sg.slice_name == slice_large
    assert sg.num_hosts == 2
    sg.shutdown()


def test_subslice_same_as_parent_raises_value_error():
    """When the requested subslice topology equals the only topology in the
    cluster, _validate_and_resolve raises ValueError directing the user to
    slice_placement_group().
    """
    ray.util.tpu._tpu_subslice_cache.clear()
    with (
        pytest.raises(ValueError, match="slice_placement_group"),
        patch("ray.nodes", return_value=[_alive_node("4x4")]),
    ):
        ray.util.tpu.subslice_placement_group(
            subslice_topology="4x4",
            accelerator_version="v6e",
            chips_per_vm=4,
        )


def test_find_undiscovered_idle_slice():
    """_find_undiscovered_idle_slice returns (parent_topology, slice_name) for
    the first undiscovered, fully-idle slice, or None.
    """
    ray.util.tpu._tpu_subslice_cache.clear()
    parent_topo = "4x4"

    def _make_slice_nodes(slice_name, node_ids):
        return [
            {
                "NodeID": nid,
                "Alive": True,
                "Resources": {"TPU": 4},
                "Labels": {
                    ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: slice_name,
                    ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: str(i),
                    ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: parent_topo,
                },
            }
            for i, nid in enumerate(node_ids)
        ]

    def check(parents, nodes, avail):
        return ray.util.tpu._find_undiscovered_idle_slice(parents, nodes, avail, "v6e")

    # No nodes at all → None.
    assert check([parent_topo], [], {}) is None

    nodes = _make_slice_nodes("slice-a", ["n0", "n1"])
    all_free = {"n0": {"TPU": 4}, "n1": {"TPU": 4}}
    one_busy = {"n0": {"TPU": 0}, "n1": {"TPU": 4}}

    # Undiscovered and fully idle → returns (parent_topology, slice_name).
    assert check([parent_topo], nodes, all_free) == (parent_topo, "slice-a")

    # Undiscovered but one worker busy → None.
    assert check([parent_topo], nodes, one_busy) is None

    # Fully allocated worker has "TPU" omitted from Ray's sparse resource map → None.
    assert check([parent_topo], nodes, {"n0": {"CPU": 8}, "n1": {"TPU": 4}}) is None

    # Worker not yet reported in available resources defaults to idle.
    assert check([parent_topo], nodes, {"n1": {"TPU": 4}}) == (parent_topo, "slice-a")

    # Slice present in cache → treated as already discovered → None.
    ray.util.tpu._tpu_subslice_cache["slice-a"] = {}
    assert check([parent_topo], nodes, all_free) is None


def test_resolve_chips_per_vm():
    """chips_per_vm is a per-parent property: the user override always wins,
    otherwise it is derived from the specific parent topology (single-host v6e
    topologies report their full chip count, multi-host report 4).
    """
    resolve = ray.util.tpu._resolve_chips_per_vm
    # Explicit override wins regardless of topology.
    assert resolve(16, "4x4", "v6e") == 16
    # Derived per parent when omitted.
    assert resolve(None, "4x4", "v6e") == 4  # multi-host
    assert resolve(None, "2x4", "v6e") == 8  # single-host (8 chips on one VM)
    assert resolve(None, "2x2", "v6e") == 4  # single-host, 4 chips


def test_subslice_omitted_chips_per_vm_matches_discovered_parent():
    """Regression: on a mixed v6e cluster (single-host 2x4 = 8 chips/VM and
    multi-host 4x4 = 4 chips/VM), omitting chips_per_vm must derive it from the
    parent actually discovered, not the smallest valid parent.

    Here the 2x4 slice (smallest valid parent) is occupied, so discovery falls
    to the 4x4 slice; chips_per_vm passed to discovery must be 4 (for 4x4), not
    8 (2x4's value). With the old code it was baked from parent_topologies[0]
    and discovery would fan out too few workers.
    """
    ray.util.tpu._tpu_subslice_cache.clear()

    # Single-host 2x4 slice (1 node, 8 chips, occupied) + multi-host 4x4 slice
    # (4 nodes, 4 chips each, idle). Nothing cached, forcing discovery.
    nodes = [
        {
            "NodeID": "s24-w0",
            "Alive": True,
            "Resources": {"TPU": 8},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-2x4",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "0",
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x4",
            },
        }
    ] + _slice_nodes("slice-4x4", "4x4")

    avail = {
        "s24-w0": {"TPU": 0},  # 2x4 occupied
        **{f"slice-4x4-w{i}": {"TPU": 4} for i in range(4)},  # 4x4 idle
    }

    captured = {}

    def _fake_discover(
        parent_topology, version, chips_per_vm, timeout, target_slice_name=None
    ):
        captured["parent"] = parent_topology
        captured["chips_per_vm"] = chips_per_vm
        raise RuntimeError("stop-loop")  # break out of the retry loop

    with (
        patch("ray.nodes", return_value=nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=avail,
        ),
        patch(
            "ray.util.tpu._discover_and_persist_subslices",
            side_effect=_fake_discover,
        ),
        pytest.raises(RuntimeError, match="stop-loop"),
    ):
        ray.util.tpu.subslice_placement_group(
            subslice_topology="2x2",
            accelerator_version="v6e",
            # chips_per_vm intentionally omitted
        )

    assert captured["parent"] == "4x4"
    assert captured["chips_per_vm"] == 4  # derived from 4x4, not 2x4's 8


def test_refresh_cache_from_kv_tolerates_corrupt_json():
    """Corrupt persisted KV data is best-effort: the decode error is swallowed
    and the slice is left for fresh discovery rather than aborting the call.
    """
    ray.util.tpu._tpu_subslice_cache.clear()
    nodes = _slice_nodes("slice-c", "4x4")

    with patch(
        "ray.experimental.internal_kv._internal_kv_get",
        return_value=b"{not valid json",
    ):
        ray.util.tpu._refresh_cache_from_kv(["4x4"], nodes)  # must not raise

    assert "slice-c" not in ray.util.tpu._tpu_subslice_cache


def test_wait_for_slice_resources_freed_polls_until_free():
    """The wait returns only once every node of the slice reports full TPU
    capacity, polling across the async removal window.
    """
    nodes = _slice_nodes("slice-free", "4x4")
    busy = {f"slice-free-w{i}": {"TPU": 4} for i in range(4)}
    busy["slice-free-w0"] = {"TPU": 0}  # reservation not yet released
    free = {f"slice-free-w{i}": {"TPU": 4} for i in range(4)}
    avail_seq = [busy, busy, free]

    with (
        patch("ray.nodes", return_value=nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            side_effect=avail_seq,
        ),
        patch("ray.util.tpu.time.sleep", return_value=None) as mock_sleep,
    ):
        ray.util.tpu._wait_for_slice_resources_freed(
            "slice-free", timeout_s=10.0, poll_interval_s=0
        )

    # Polled through both busy reads before returning on the freed one.
    assert mock_sleep.call_count == 2


def test_wait_for_slice_resources_freed_times_out():
    """If the reservation never frees, the wait returns after the deadline
    rather than blocking forever.
    """
    nodes = _slice_nodes("slice-stuck", "4x4")
    busy = {f"slice-stuck-w{i}": {"TPU": 4} for i in range(4)}
    busy["slice-stuck-w0"] = {"TPU": 0}

    with (
        patch("ray.nodes", return_value=nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=busy,
        ),
        patch("ray.util.tpu.time.sleep", return_value=None),
    ):
        # Must return (not hang, not raise) once the deadline passes.
        ray.util.tpu._wait_for_slice_resources_freed("slice-stuck", timeout_s=0.0)


def test_wait_for_slice_resources_freed_ignores_dead_nodes():
    """A dead node keeps its slice label but has no entry in
    available_resources_per_node(), so it must not block the wait.
    """
    nodes = _slice_nodes("slice-dead", "4x4")
    nodes.append({**nodes[0], "NodeID": "slice-dead-w0-old", "Alive": False})
    free = {f"slice-dead-w{i}": {"TPU": 4} for i in range(4)}

    with (
        patch("ray.nodes", return_value=nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=free,
        ),
        patch("ray.util.tpu.time.sleep", return_value=None) as mock_sleep,
    ):
        ray.util.tpu._wait_for_slice_resources_freed(
            "slice-dead", timeout_s=10.0, poll_interval_s=0
        )

    mock_sleep.assert_not_called()


def test_subslice_waits_for_discovery_reservation_to_free(mock_4x4_pgs):
    """Regression: _discover_and_persist_subslices must shut down its full-slice
    worker PG and wait for TPU resources to report free BEFORE persisting to KV
    and releasing the head PG.
    """
    mock_head_pg, mock_worker_pg = mock_4x4_pgs
    nodes = _slice_nodes("slice-race", "4x4")

    busy = {f"slice-race-w{i}": {"TPU": 4} for i in range(4)}
    busy["slice-race-w0"] = {"TPU": 0}  # reservation not yet released
    idle = {f"slice-race-w{i}": {"TPU": 4} for i in range(4)}
    avail_polls = iter([busy, idle])

    events = []

    def _record_remove(pg):
        if pg is mock_worker_pg:
            events.append("worker_shutdown")
        elif pg is mock_head_pg:
            events.append("head_remove")

    def _record_avail():
        events.append("avail_poll")
        return next(avail_polls)

    def _record_kv_put(*args, **kwargs):
        events.append("kv_put")

    discovery_results = [
        {"node_id": f"slice-race-w{i}", "coords": _4X4_MOCK_COORDS[i]} for i in range(4)
    ]

    with (
        patch(
            "ray.util.tpu.reserve_tpu_slice",
            return_value=("slice-race", mock_head_pg),
        ),
        patch("ray.util.tpu.placement_group", return_value=mock_worker_pg),
        patch("ray.util.tpu.remove_placement_group", side_effect=_record_remove),
        patch("ray.nodes", return_value=nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            side_effect=_record_avail,
        ),
        patch("ray.experimental.internal_kv._internal_kv_get", return_value=None),
        patch(
            "ray.experimental.internal_kv._internal_kv_put",
            side_effect=_record_kv_put,
        ),
        patch("ray.get", side_effect=[None, discovery_results]),
        patch("ray.util.tpu.time.sleep", return_value=None),
    ):
        slice_name, worker_ids = ray.util.tpu._discover_and_persist_subslices(
            parent_topology="4x4",
            accelerator_version="v6e",
            chips_per_vm=4,
            head_reservation_timeout_s=10.0,
            target_slice_name="slice-race",
        )

    assert slice_name == "slice-race"
    assert worker_ids == _SUBSLICE_4X4_PHYSICAL_IDS
    assert events == [
        "worker_shutdown",
        "avail_poll",
        "avail_poll",
        "kv_put",
        "head_remove",
    ]


def test_subslice_concurrent_discovery_loser_skips_full_slice_wait():
    """Regression: when a concurrent caller loses the cold-start discovery race
    and hits the KV pre-check fast path while subslice 0 is already occupied by
    the winner, it must not wait for full-slice idleness and must immediately
    claim a remaining subslice (even with head_reservation_timeout_s=None).
    """
    ray.util.tpu._tpu_subslice_cache.clear()
    nodes = _slice_nodes("slice-race", "4x4")
    mock_head_pg = MagicMock(id="mock_head_pg")

    # Iter 1: slice looks idle and undiscovered -> enters discovery.
    # Discovery KV pre-check finds the winner's persisted mapping.
    # Iter 2: subslice 0 (worker 0) is already occupied by the winner; worker 1 is free.
    idle = {f"slice-race-w{i}": {"TPU": 4} for i in range(4)}
    after_winner_claimed = {
        "slice-race-w0": {"TPU": 3},
        "slice-race-w1": {"TPU": 4},
        "slice-race-w2": {"TPU": 4},
        "slice-race-w3": {"TPU": 4},
    }
    kv_values = iter([None, json.dumps(_SUBSLICE_4X4_PHYSICAL_IDS).encode()])

    with (
        patch("ray.nodes", return_value=nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            side_effect=[idle, after_winner_claimed],
        ),
        patch(
            "ray.experimental.internal_kv._internal_kv_get",
            side_effect=lambda *a, **kw: next(kv_values),
        ),
        patch(
            "ray.util.tpu.reserve_tpu_slice",
            return_value=("slice-race", mock_head_pg),
        ),
        patch("ray.util.tpu.remove_placement_group"),
        patch(
            "ray.util.tpu._wait_for_slice_resources_freed",
            side_effect=AssertionError("KV-hit loser must not wait for full slice"),
        ),
        patch("ray.util.tpu.placement_group", return_value=_mock_worker_pg()),
    ):
        result = ray.util.tpu.subslice_placement_group(
            subslice_topology="1x1",
            accelerator_version="v6e",
            chips_per_vm=4,
            head_reservation_timeout_s=None,
        )

    assert isinstance(result, ray.util.tpu.SubslicePlacementGroup)
    assert result.slice_name == "slice-race"
    assert result.subslice_index == 0


def test_find_undiscovered_idle_slice_skips_held_head():
    """A slice with free chips but a held head resource on worker 0 is not
    selected, since a full-slice reservation could not actually complete.
    """
    ray.util.tpu._tpu_subslice_cache.clear()
    pod_type = tpu.infer_tpu_pod_type_from_topology("4x4", "TPU-V6E")
    head_resource = f"TPU-{pod_type}-head"

    nodes = _slice_nodes("slice-h", "4x4")  # workers 0..3, all chips idle
    nodes[0]["Resources"][head_resource] = 1
    avail = {f"slice-h-w{i}": {"TPU": 4} for i in range(4)}

    def check(avail):
        return ray.util.tpu._find_undiscovered_idle_slice(["4x4"], nodes, avail, "v6e")

    # Head free on worker 0 → slice is selectable.
    avail["slice-h-w0"] = {"TPU": 4, head_resource: 1}
    assert check(avail) == ("4x4", "slice-h")

    # Head held on worker 0 (reported as 0) → slice skipped despite idle chips.
    avail["slice-h-w0"] = {"TPU": 4, head_resource: 0}
    assert check(avail) is None

    # Head held on worker 0 and omitted from Ray's sparse available resource map
    # while declared in worker 0's total node resources → slice skipped.
    avail["slice-h-w0"] = {"TPU": 4}
    assert check(avail) is None


def test_tpu_resource_and_label_spec_resolution_with_visible_chips(monkeypatch):
    """A GKE injected chip mask must not halve the capacity of a dual-device node.

    GKE presets TPU_VISIBLE_CHIPS to the node's 4 physical chips while the node
    enumerates 8 logical devices, so comparing the two directly clamps the node
    to 4 TPUs and an explicit --resources='{"TPU": 8}' fails outright.
    """
    monkeypatch.setenv(tpu.TPU_VISIBLE_CHIPS_ENV_VAR, "0,1,2,3")
    monkeypatch.delenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)

    with mock_accelerator_detection(TPUAcceleratorManager, 8):
        # Default host-level accounting: one TPU resource per physical chip.
        spec_default = ResourceAndLabelSpec()
        spec_default.resolve(is_head=False)
        assert spec_default.to_resource_dict()["TPU"] == 4

        # Opt-in per-device accounting: the mask expands to all 8 logical devices.
        monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
        spec_opt_in = ResourceAndLabelSpec()
        spec_opt_in.resolve(is_head=False)
        assert spec_opt_in.to_resource_dict()["TPU"] == 8

        spec_override = ResourceAndLabelSpec(resources={"TPU": 8})
        spec_override.resolve(is_head=False)
        assert spec_override.to_resource_dict()["TPU"] == 8

        # A task holding half the node narrows the mask to the chips it owns.
        # patch.dict restores the bounds the setter writes alongside the mask.
        with patch.dict("os.environ", {}):
            TPUAcceleratorManager.set_current_process_visible_accelerator_ids(
                ["0", "1", "2", "3"]
            )
            assert os.environ[tpu.TPU_VISIBLE_CHIPS_ENV_VAR] == "0,1"


def test_util_tpu_resolves_resource_per_chip_from_env(monkeypatch):
    """util.tpu reads RAY_TPU_RESOURCE_PER_CHIP through the shared accessor.

    Every call site used to parse the variable itself, so "0" silently produced
    zero TPU resources per slice instead of being rejected.
    """
    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    # "2x2x1" is a single 4 chip host, so a worker takes all 8 logical devices.
    assert get_tpu_worker_resources("2x2x1", "v7x")[1]["TPU"] == 8
    assert (
        get_tpu_num_slices_for_workers(
            "2x2x1", "v7x", num_workers=8, resources_per_worker={"TPU": 1}
        )
        == 1
    )

    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "0")
    with pytest.raises(ValueError, match="must be a positive integer"):
        get_tpu_worker_resources("2x2x1", "v7x")


def test_subslice_placement_group_v7x_per_device_bundles(monkeypatch):
    """v7x subslice placement groups with RAY_TPU_RESOURCE_PER_CHIP=2 use SPREAD
    and size and pin both whole-host and per-device bundles in physical host order.
    """
    monkeypatch.setenv(RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    monkeypatch.setitem(
        ray.util.tpu._tpu_subslice_cache,
        "v7x-slice",
        {"1": 0, "0": 1, "2": 2, "3": 3},
    )
    with (
        patch(
            "ray.nodes",
            return_value=_slice_nodes("v7x-slice", "2x2x4", tpus_per_node=8),
        ),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value={f"v7x-slice-w{i}": {"TPU": 8} for i in range(4)},
        ),
        patch(
            "ray.util.tpu.placement_group", return_value=MagicMock(id="mock_pg")
        ) as mock_pg,
    ):
        sg_whole = ray.util.tpu.subslice_placement_group("2x2x2", "v7x")
        assert mock_pg.call_args.kwargs["strategy"] == "SPREAD"
        assert sg_whole.bundle_resources == {"CPU": 1, "TPU": 8}
        assert sg_whole.num_hosts == 2
        assert [s["ray.io/tpu-worker-id"] for s in sg_whole.bundle_label_selector] == [
            "1",
            "0",
        ]

        sg_per_device = ray.util.tpu.subslice_placement_group(
            "2x2x2", "v7x", resources_per_bundle={"TPU": 1}
        )
        assert mock_pg.call_args.kwargs["strategy"] == "SPREAD"
        assert sg_per_device.bundle_resources == {"CPU": 1, "TPU": 1}
        assert sg_per_device.num_hosts == 2
        assert len(sg_per_device.bundle_label_selector) == 16
        assert [
            s["ray.io/tpu-worker-id"] for s in sg_per_device.bundle_label_selector
        ] == (["1"] * 8 + ["0"] * 8)

        with pytest.raises(
            ValueError, match="evenly divide the logical TPU devices per host"
        ):
            ray.util.tpu.subslice_placement_group(
                "2x2x2", "v7x", resources_per_bundle={"TPU": 3}
            )


def test_physical_worker_ordering_in_subslice():
    """Verify subslice worker selection orders hosts by discovered
    physical_worker_id rather than by tpu-worker-id label.
    """
    slice_name = "slice-shuffled"
    dummy_nodes = _make_dummy_nodes(slice_name, "4x4", 4)
    # Shuffled physical positions on a 4x4 slice (2x2 host grid):
    # tpu-worker-id "0" is at (2,0) -> physical 1 (2x4 subslice 1, host 0)
    # tpu-worker-id "1" is at (0,2) -> physical 2 (2x4 subslice 0, host 1)
    # tpu-worker-id "2" is at (2,2) -> physical 3 (2x4 subslice 1, host 1)
    # tpu-worker-id "3" is at (0,0) -> physical 0 (2x4 subslice 0, host 0)
    # Results arrive in tpu-worker-id order, as the discovery fan-out returns
    # them, so iterating in insertion order would rank worker "1" before "3".
    discovery_results = [
        {"node_id": "node_0", "coords": _4X4_MOCK_COORDS[1]},
        {"node_id": "node_1", "coords": _4X4_MOCK_COORDS[2]},
        {"node_id": "node_2", "coords": _4X4_MOCK_COORDS[3]},
        {"node_id": "node_3", "coords": _4X4_MOCK_COORDS[0]},
    ]
    worker_physical_ids = ray.util.tpu._compute_worker_physical_ids_from_discovery(
        discovery_results, dummy_nodes, "4x4"
    )
    avail = {f"node_{wid}": {"TPU": 4} for wid in range(4)}

    worker_ids, idx = ray.util.tpu._find_available_subslice(
        slice_name,
        "4x4",
        "2x4",
        worker_physical_ids,
        avail,
        ray.util.tpu._build_slice_worker_to_node(dummy_nodes),
    )
    assert idx == 0
    assert worker_ids == ["3", "1"]


def test_find_available_subslice_allows_subhost_sharing_1x1_and_2x2(monkeypatch):
    """Sub-host subslices ('1x1' on 4-chip host, '2x2' on 8-chip host) can share
    a host when sufficient free TPU chips remain, while multi-host subslices
    still require whole hosts.
    """
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)

    # 1. Two '1x1' subslices sharing a 4-chip host in a 4x4 slice.
    nodes_4x4 = _make_dummy_nodes("slice-4x4", "4x4", 4)
    w_phys_4x4 = {str(i): i for i in range(4)}
    lookup_4x4 = ray.util.tpu._build_slice_worker_to_node(nodes_4x4)
    # Worker 0 already has 1 chip used (3 free); workers 1..3 are busy (0 free).
    avail_partial = {
        "node_0": {"TPU": 3},
        "node_1": {"TPU": 0},
        "node_2": {"TPU": 0},
        "node_3": {"TPU": 0},
    }
    wids, idx = ray.util.tpu._find_available_subslice(
        "slice-4x4", "4x4", "1x1", w_phys_4x4, avail_partial, lookup_4x4
    )
    assert wids == ["0"]
    assert idx == 0

    # A multi-host '2x4' subslice must NOT schedule onto partially-used worker 0.
    avail_multihost_partial = {
        "node_0": {"TPU": 3},
        "node_1": {"TPU": 4},
        "node_2": {"TPU": 4},
        "node_3": {"TPU": 4},
    }
    wids_2x4, idx_2x4 = ray.util.tpu._find_available_subslice(
        "slice-4x4", "4x4", "2x4", w_phys_4x4, avail_multihost_partial, lookup_4x4
    )
    # Subslice 0 (workers 0, 2) is skipped because worker 0 has 3 < 4 TPUs;
    # subslice 1 (workers 1, 3) is chosen instead.
    assert idx_2x4 == 1
    assert wids_2x4 == ["1", "3"]

    # 2. Two '2x2' subslices sharing an 8-chip single-host '2x4' v6e node.
    node_8chip = [
        {
            "NodeID": "node_8",
            "Alive": True,
            "Resources": {"TPU": 8},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-8chip",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "0",
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x4",
            },
        }
    ]
    lookup_8 = ray.util.tpu._build_slice_worker_to_node(node_8chip)
    wids_8, idx_8 = ray.util.tpu._find_available_subslice(
        "slice-8chip", "2x4", "2x2", {"0": 0}, {"node_8": {"TPU": 4}}, lookup_8
    )
    assert wids_8 == ["0"]
    assert idx_8 == 0

    # Fewer than 4 free TPUs cannot fit another '2x2' subslice.
    wids_none, idx_none = ray.util.tpu._find_available_subslice(
        "slice-8chip", "2x4", "2x2", {"0": 0}, {"node_8": {"TPU": 3}}, lookup_8
    )
    assert (wids_none, idx_none) == (None, None)

    # 3. Node advertising total TPU == 0 is never considered available.
    node_zero_tpu = [
        {
            "NodeID": "node_zero",
            "Alive": True,
            "Resources": {"TPU": 0},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-zero",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "0",
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "4x4",
            },
        }
    ]
    lookup_zero = ray.util.tpu._build_slice_worker_to_node(node_zero_tpu)
    assert ray.util.tpu._find_available_subslice(
        "slice-zero", "4x4", "1x1", {"0": 0}, {"node_zero": {"TPU": 4}}, lookup_zero
    ) == (None, None)

    # 4. RAY_TPU_RESOURCE_PER_CHIP=2 scales required logical TPUs for single-host
    # subslices (e.g. '2x2x1' requires 8 TPUs, '1x1' requires 2 TPUs).
    monkeypatch.setenv("RAY_TPU_RESOURCE_PER_CHIP", "2")
    node_v7x = [
        {
            "NodeID": "node_v7x_0",
            "Alive": True,
            "Resources": {"TPU": 8},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-v7x",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "0",
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x2x2",
            },
        },
        {
            "NodeID": "node_v7x_1",
            "Alive": True,
            "Resources": {"TPU": 8},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-v7x",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "1",
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x2x2",
            },
        },
    ]
    lookup_v7x = ray.util.tpu._build_slice_worker_to_node(node_v7x)
    w_phys_v7x = {"0": 0, "1": 1}
    assert ray.util.tpu._find_available_subslice(
        "slice-v7x",
        "2x2x2",
        "2x2x1",
        w_phys_v7x,
        {"node_v7x_0": {"TPU": 7}, "node_v7x_1": {"TPU": 8}},
        lookup_v7x,
    ) == (["1"], 1)
    assert ray.util.tpu._find_available_subslice(
        "slice-v7x",
        "2x2x2",
        "2x2x1",
        w_phys_v7x,
        {"node_v7x_0": {"TPU": 7}, "node_v7x_1": {"TPU": 7}},
        lookup_v7x,
    ) == (None, None)
    assert ray.util.tpu._find_available_subslice(
        "slice-4x4",
        "4x4",
        "1x1",
        w_phys_4x4,
        {
            "node_0": {"TPU": 1},
            "node_1": {"TPU": 2},
            "node_2": {"TPU": 0},
            "node_3": {"TPU": 0},
        },
        lookup_4x4,
    ) == (["1"], 1)


def test_find_valid_parent_topologies_for_1x1_and_excludes_smaller():
    """'1x1' accepts larger 2D parents, '1x1' is never a parent of '2x2', and
    malformed topology labels are skipped safely.
    """
    nodes = [
        {
            "NodeID": "n0",
            "Alive": True,
            "Labels": {ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "invalid"},
        },
        {
            "NodeID": "n1",
            "Alive": True,
            "Labels": {ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "1x1"},
        },
        {
            "NodeID": "n2",
            "Alive": True,
            "Labels": {ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x2"},
        },
        {
            "NodeID": "n3",
            "Alive": True,
            "Labels": {ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "4x4"},
        },
    ]
    assert ray.util.tpu._find_valid_parent_topologies("1x1", nodes) == ["2x2", "4x4"]
    assert ray.util.tpu._find_valid_parent_topologies("2x2", nodes) == ["4x4"]


def test_subslice_pg_reserved_tpus_prevents_pending_oversubscription(monkeypatch):
    """Pending and placed TPU placement group bundles in GCS are counted per
    node without double-counting once available_resources_per_node catches up.
    """
    from ray._common.utils import hex_to_binary
    from ray.core.generated import gcs_pb2

    nodes = _slice_nodes("slice-4x4", "4x4")
    node0_hex = "aa" * 28
    nodes[0]["NodeID"] = node0_hex
    monkeypatch.setitem(
        ray.util.tpu._tpu_subslice_cache,
        "slice-4x4",
        {str(i): i for i in range(4)},
    )

    def _make_pg_proto(
        pg_byte: int,
        state: int,
        placed: bool,
        scheduling_attempt: int = 0,
        scheduling_state: int = gcs_pb2.PlacementGroupStats.QUEUED,
    ) -> bytes:
        msg = gcs_pb2.PlacementGroupTableData()
        msg.placement_group_id = bytes([pg_byte]) * 18
        msg.state = state
        msg.stats.scheduling_attempt = scheduling_attempt
        msg.stats.scheduling_state = scheduling_state
        b = msg.bundles.add()
        b.bundle_id.bundle_index = 0
        b.unit_resources["TPU"] = 1.0
        b.unit_resources["CPU"] = 1.0
        if placed:
            b.node_id = hex_to_binary(node0_hex)
        b.label_selector[ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY] = "slice-4x4"
        b.label_selector[ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY] = "0"
        return msg.SerializeToString()

    raw_pgs_full = [
        _make_pg_proto(1, gcs_pb2.PlacementGroupTableData.CREATED, True),
        _make_pg_proto(2, gcs_pb2.PlacementGroupTableData.PENDING, False),
        _make_pg_proto(3, gcs_pb2.PlacementGroupTableData.PENDING, False),
        _make_pg_proto(4, gcs_pb2.PlacementGroupTableData.PENDING, False),
        _make_pg_proto(5, gcs_pb2.PlacementGroupTableData.REMOVED, True),
    ]
    avail_stale = {
        node0_hex: {"TPU": 3},
        "slice-4x4-w1": {"TPU": 4},
        "slice-4x4-w2": {"TPU": 4},
        "slice-4x4-w3": {"TPU": 4},
    }
    mock_accessor = MagicMock()
    mock_accessor.get_placement_group_table.return_value = raw_pgs_full

    with (
        patch("ray.nodes", return_value=nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=avail_stale,
        ),
        patch("ray.is_initialized", return_value=True),
        patch.object(
            ray._private.state.state,
            "_connect_and_get_accessor",
            return_value=mock_accessor,
        ),
        patch("ray.util.tpu.placement_group", return_value=_mock_worker_pg()),
    ):
        sg_next = ray.util.tpu.subslice_placement_group("1x1", "v6e")
        assert sg_next.subslice_index == 1
        assert sg_next.bundle_label_selector == [
            {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-4x4",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "1",
            }
        ]

        # Once ResourceSyncer catches up on a node with 1 placed 1x1 PG
        # (avail=3, placed=1, pending=0), min(3, 4 - 1) - 0 == 3 does not
        # double-subtract.
        mock_accessor.get_placement_group_table.return_value = [raw_pgs_full[0]]
        sg_reuse = ray.util.tpu.subslice_placement_group("1x1", "v6e")
        assert sg_reuse.subslice_index == 0
        assert sg_reuse.bundle_label_selector == [
            {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-4x4",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "0",
            }
        ]

        # When 1 standalone task holds 1 TPU (avail=3, placed=0) and 3 PENDING
        # 1x1 PGs are queued on worker "0" (pending=3), min(3, 4 - 0) - 3 == 0
        # spills the next 1x1 PG onto worker "1".
        mock_accessor.get_placement_group_table.return_value = raw_pgs_full[1:4]
        sg_mixed = ray.util.tpu.subslice_placement_group("1x1", "v6e")
        assert sg_mixed.subslice_index == 1

    # Queued RESCHEDULING PGs (scheduling_attempt=1, scheduling_state=QUEUED,
    # empty node_id) must be counted as pending, not placed: with standalone
    # tasks holding 2 of 4 TPUs (avail=2) and 2 RESCHEDULING 1x1 PGs queued on
    # worker "0", min(2, 4 - 0) - 2 == 0 spills to worker "1".
    rescheduling_pgs = [
        _make_pg_proto(
            6,
            gcs_pb2.PlacementGroupTableData.RESCHEDULING,
            False,
            scheduling_attempt=1,
            scheduling_state=gcs_pb2.PlacementGroupStats.QUEUED,
        ),
        _make_pg_proto(
            7,
            gcs_pb2.PlacementGroupTableData.RESCHEDULING,
            False,
            scheduling_attempt=1,
            scheduling_state=gcs_pb2.PlacementGroupStats.QUEUED,
        ),
    ]
    avail_half_standalone = {
        node0_hex: {"TPU": 2},
        "slice-4x4-w1": {"TPU": 4},
        "slice-4x4-w2": {"TPU": 4},
        "slice-4x4-w3": {"TPU": 4},
    }
    mock_accessor.get_placement_group_table.return_value = rescheduling_pgs
    with (
        patch("ray.nodes", return_value=nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value=avail_half_standalone,
        ),
        patch("ray.is_initialized", return_value=True),
        patch.object(
            ray._private.state.state,
            "_connect_and_get_accessor",
            return_value=mock_accessor,
        ),
        patch("ray.util.tpu.placement_group", return_value=_mock_worker_pg()),
    ):
        sg_resched = ray.util.tpu.subslice_placement_group("1x1", "v6e")
        assert sg_resched.subslice_index == 1


def test_refresh_cache_populates_partially_occupied_single_host_parent(monkeypatch):
    """An intact single-host parent slice ('2x2' or 8-chip '2x4') populates
    {wid: 0} without full-slice discovery even when partially occupied, while a
    degraded multi-host slice with one alive 4-chip worker is skipped.
    """
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
    ray.util.tpu._tpu_subslice_cache.clear()

    sh_2x2_node = {
        "NodeID": "sh-2x2",
        "Alive": True,
        "Resources": {"TPU": 4},
        "Labels": {
            ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-sh-2x2",
            ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "0",
            ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x2",
        },
    }
    degraded_mh_2x4_node = {
        "NodeID": "mh-2x4-w0",
        "Alive": True,
        "Resources": {"TPU": 4},  # only 4 of 8 chips present -> degraded 2-host 2x4
        "Labels": {
            ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-degraded-2x4",
            ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "0",
            ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x4",
        },
    }

    with (
        patch("ray.is_initialized", return_value=True),
        patch("ray.nodes", return_value=[sh_2x2_node]),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value={"sh-2x2": {"TPU": 3}},
        ),
        patch(
            "ray.experimental.internal_kv._internal_kv_get", return_value=None
        ) as mock_kv_get,
        patch(
            "ray.util.tpu._discover_and_persist_subslices",
            side_effect=AssertionError("single-host parent must not run discovery"),
        ),
        patch("ray.util.tpu.placement_group", return_value=_mock_worker_pg()),
    ):
        sg = ray.util.tpu.subslice_placement_group("1x1", "v5litepod")

    assert sg.slice_name == "slice-sh-2x2"
    assert sg.parent_topology == "2x2"
    mock_kv_get.assert_not_called()

    with patch("ray.experimental.internal_kv._internal_kv_get", return_value=None):
        ray.util.tpu._refresh_cache_from_kv(["2x4"], [degraded_mh_2x4_node])
    assert "slice-degraded-2x4" not in ray.util.tpu._tpu_subslice_cache


def test_subhost_2x2_on_8chip_host_sets_jax_lockfile_and_keeps_default_port():
    """Sub-host '2x2' subslices sharing an 8-chip '2x4' host set
    ALLOW_MULTIPLE_LIBTPU_LOAD='1' for JAX and keep the default SliceBuilder
    port 8471 (callers pass explicit slicebuilder_port for isolation), while
    whole-host subslices do not set ALLOW_MULTIPLE_LIBTPU_LOAD.
    """
    with patch("ray.util.tpu.placement_group", return_value=MagicMock()):
        sg_a = ray.util.tpu._build_subslice_pg(
            worker_ids=["0"],
            subslice_index=0,
            slice_name="slice-8chip",
            subslice_topology="2x2",
            parent_topology="2x4",
            chips_per_vm=8,
            resources_per_bundle=None,
            strategy="SPREAD",
            name="",
            lifetime=None,
            accelerator_version="v6e",
        )
        sg_b = ray.util.tpu._build_subslice_pg(
            worker_ids=["0"],
            subslice_index=0,
            slice_name="slice-8chip",
            subslice_topology="2x2",
            parent_topology="2x4",
            chips_per_vm=8,
            resources_per_bundle=None,
            strategy="SPREAD",
            name="",
            lifetime=None,
            accelerator_version="v6e",
        )
        sg_whole = ray.util.tpu._build_subslice_pg(
            worker_ids=["0"],
            subslice_index=0,
            slice_name="slice-4x4",
            subslice_topology="2x2",
            parent_topology="4x4",
            chips_per_vm=4,
            resources_per_bundle=None,
            strategy="SPREAD",
            name="",
            lifetime=None,
            accelerator_version="v6e",
        )

    jax_a = sg_a.get_jax_env_vars(worker_hostnames=["10.0.0.10"])
    assert jax_a["ALLOW_MULTIPLE_LIBTPU_LOAD"] == "1"
    assert "ALLOW_MULTIPLE_LIBTPU_LOAD" not in sg_whole.get_jax_env_vars(
        worker_hostnames=["10.0.0.10"]
    )

    expected_default = "10.0.0.10:8471,10.0.0.10:8472,10.0.0.10:8473,10.0.0.10:8474"
    assert (
        sg_a.get_torchtpu_env_vars(worker_hostnames=["10.0.0.10"])[
            "TORCH_TPU_SLICEBUILDER_ADDRESSES"
        ]
        == expected_default
    )
    assert (
        sg_b.get_torchtpu_env_vars(
            worker_hostnames=["10.0.0.10"], slicebuilder_port=8475
        )["TORCH_TPU_SLICEBUILDER_ADDRESSES"]
        == "10.0.0.10:8475,10.0.0.10:8476,10.0.0.10:8477,10.0.0.10:8478"
    )
    assert (
        sg_whole.get_torchtpu_env_vars(worker_hostnames=["10.0.0.10"])[
            "TORCH_TPU_SLICEBUILDER_ADDRESSES"
        ]
        == expected_default
    )


def test_subslice_2x2_on_2host_2x4_omitted_chips_per_vm_is_not_subhost(monkeypatch):
    """Scheduling a 2x2 subslice onto a cached 2-host (4 chips/VM) v6e 2x4
    slice with chips_per_vm omitted must derive chips_per_vm=4 from the
    selected worker's advertised TPU count and not tag it as sub-host.
    """
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
    nodes = [
        {
            "NodeID": f"mh-2x4-w{i}",
            "Alive": True,
            "Resources": {"TPU": 4},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-mh-2x4",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: str(i),
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x4",
            },
        }
        for i in range(2)
    ]
    monkeypatch.setitem(
        ray.util.tpu._tpu_subslice_cache, "slice-mh-2x4", {"0": 0, "1": 1}
    )

    with (
        patch("ray.nodes", return_value=nodes),
        patch(
            "ray._private.state.available_resources_per_node",
            return_value={"mh-2x4-w0": {"TPU": 4}, "mh-2x4-w1": {"TPU": 4}},
        ),
        patch("ray.util.tpu.placement_group", return_value=_mock_worker_pg()),
    ):
        sg = ray.util.tpu.subslice_placement_group("2x2", "v6e")

    assert sg.chips_per_host == 4
    assert "ALLOW_MULTIPLE_LIBTPU_LOAD" not in sg.get_jax_env_vars(
        worker_hostnames=["10.0.0.10"]
    )


def test_subslice_placement_group_jax_env_vars(monkeypatch):
    """SubslicePlacementGroup.get_jax_env_vars defaults process bounds to the
    subslice's host grid, chip bounds to its chips on one host, and the port to
    TPU_PROCESS_PORT, falling back to 8471 when it is unset or empty. The
    exported TPU_PROCESS_PORT always matches TPU_PROCESS_ADDRESSES so every host
    binds the port its peers dial. After shutdown(), get_worker_addrs() raises
    RuntimeError.
    """
    sg = ray.util.tpu.SubslicePlacementGroup(
        placement_group=MagicMock(id="mock_subslice_pg"),
        parent_topology="4x4",
        subslice_topology="2x4",
        subslice_index=1,
        slice_name="slice-sub",
        num_hosts=2,
        chips_per_host=4,
        bundle_resources={"TPU": 4},
    )
    expected = {
        "TPU_WORKER_HOSTNAMES": "10.0.0.10,10.0.0.11",
        "TPU_PROCESS_ADDRESSES": "10.0.0.10:8471,10.0.0.11:8471",
        "TPU_PROCESS_PORT": "8471",
        "TPU_WORKER_ID": "1",
        "TPU_PROCESS_BOUNDS": "1,2,1",
        "TPU_CHIPS_PER_PROCESS_BOUNDS": "2,2,1",
        "TPU_TOPOLOGY": "2x4",
    }
    hostnames = ["10.0.0.10", "10.0.0.11"]
    monkeypatch.delenv("TPU_PROCESS_PORT", raising=False)
    assert sg.get_jax_env_vars(worker_id=1, worker_hostnames=hostnames) == expected
    assert sg.get_jax_env_vars(worker_hostnames=hostnames) == {
        k: v for k, v in expected.items() if k != "TPU_WORKER_ID"
    }
    monkeypatch.setenv("TPU_PROCESS_PORT", "")
    assert sg.get_jax_env_vars(worker_id=1, worker_hostnames=hostnames) == expected
    # A caller-set port is used for the addresses and exported to the workers.
    monkeypatch.setenv("TPU_PROCESS_PORT", "9999")
    env = sg.get_jax_env_vars(worker_id=1, worker_hostnames=hostnames)
    assert env["TPU_PROCESS_ADDRESSES"] == "10.0.0.10:9999,10.0.0.11:9999"
    assert env["TPU_PROCESS_PORT"] == "9999"

    with patch("ray.util.tpu.remove_placement_group"):
        sg.shutdown()
    with pytest.raises(RuntimeError, match="shut down"):
        sg.get_worker_addrs()


@pytest.mark.parametrize(
    "resources_per_bundle, expected_bundles",
    [
        (None, [{"CPU": 1, "TPU": 4}]),
        ({"TPU": 4}, [{"CPU": 1, "TPU": 4}]),
        ({"TPU": 2}, [{"CPU": 1, "TPU": 2}] * 2),
    ],
)
def test_build_subslice_pg_sizes_bundles_from_subslice_chips(
    resources_per_bundle, expected_bundles
):
    """A 2x2 subslice on an 8-chip v6e host reserves only its own 4 chips.

    Regression: the default bundle was sized from the parent VM's 8 chips
    (TPU: 8), so a 2x2 subslice reserved the whole host.
    """
    with patch("ray.util.tpu.placement_group", return_value=MagicMock()) as mock_pg:
        sg = ray.util.tpu._build_subslice_pg(
            worker_ids=["0"],
            subslice_index=0,
            slice_name="slice-8chip",
            subslice_topology="2x2",
            parent_topology="2x4",
            chips_per_vm=8,
            resources_per_bundle=resources_per_bundle,
            strategy="SPREAD",
            name="",
            lifetime=None,
        )
    assert mock_pg.call_args.kwargs["bundles"] == expected_bundles
    assert sg.chips_per_host == 4
    env = sg.get_jax_env_vars(worker_hostnames=["10.0.0.10"])
    assert env["TPU_CHIPS_PER_PROCESS_BOUNDS"] == "2,2,1"
    assert env["TPU_PROCESS_BOUNDS"] == "1,1,1"


def test_build_slice_worker_to_node_ignores_dead_nodes(monkeypatch):
    """Verify _build_slice_worker_to_node, _refresh_cache_from_kv, and
    _collect_known_slices ignore dead node entries (Alive=False).
    """
    alive_w0, dead_w1 = _slice_nodes("slice-1", "4x4", n_workers=2)
    dead_w1["Alive"] = False
    dead_w0 = {**alive_w0, "NodeID": "slice-1-w0-dead", "Alive": False}
    dead_slice_node = {
        **_slice_nodes("slice-dead", "4x4", n_workers=1)[0],
        "Alive": False,
    }
    nodes = [alive_w0, dead_w0, dead_w1, dead_slice_node]

    assert ray.util.tpu._build_slice_worker_to_node(nodes) == {
        ("slice-1", "0"): alive_w0
    }

    with patch(
        "ray.experimental.internal_kv._internal_kv_get", return_value=None
    ) as mock_kv_get:
        ray.util.tpu._refresh_cache_from_kv(["4x4"], [dead_slice_node])
    mock_kv_get.assert_not_called()

    monkeypatch.setattr(
        ray.util.tpu,
        "_tpu_subslice_cache",
        {"slice-1": {"0": 0}, "slice-dead": {"0": 0}},
    )
    assert ray.util.tpu._collect_known_slices("4x4", nodes) == [("slice-1", {"0": 0})]


def test_normalize_torchtpu_topology():
    """Test topology normalization for 3D and 4D topologies across TPU generations."""
    # 3D topologies (Megacore and Single-Core)
    assert tpu.normalize_torchtpu_topology("2x2x1", tpu_resource_per_chip=1) == "2,2,1"
    assert tpu.normalize_torchtpu_topology("2x2x4", tpu_resource_per_chip=1) == "2,2,4"
    assert tpu.normalize_torchtpu_topology("4x4x4", tpu_resource_per_chip=1) == "4,4,4"
    assert tpu.normalize_torchtpu_topology("4x4", tpu_resource_per_chip=1) == "4,4,1"
    assert tpu.normalize_torchtpu_topology("2x4", tpu_resource_per_chip=1) == "2,4,1"
    assert tpu.normalize_torchtpu_topology(" 4X4 ", tpu_resource_per_chip=1) == "4,4,1"
    assert (
        tpu.normalize_torchtpu_topology(" 2, 4, 1 ", tpu_resource_per_chip=1) == "2,4,1"
    )
    assert (
        tpu.normalize_torchtpu_topology(" 4 x 4 ", tpu_resource_per_chip=1) == "4,4,1"
    )

    # 4D topologies (Dual-Device e.g. v7x with 2 devices per chip, or 4D pass-through)
    assert tpu.normalize_torchtpu_topology("2x4", tpu_resource_per_chip=2) == "2,4,1,2"
    assert (
        tpu.normalize_torchtpu_topology("2x2x4", tpu_resource_per_chip=2) == "2,2,4,2"
    )
    assert tpu.normalize_torchtpu_topology("2x4", accelerator_type="v7x") == "2,4,1,2"
    assert tpu.normalize_torchtpu_topology("2x2x4", accelerator_type="v7x") == "2,2,4,2"
    assert tpu.normalize_torchtpu_topology("2x2x4", accelerator_type="v6e") == "2,2,4"
    assert (
        tpu.normalize_torchtpu_topology(
            "2x2x1", tpu_resource_per_chip=4, accelerator_type="v7x"
        )
        == "2,2,1,2"
    )
    assert tpu.normalize_torchtpu_topology("2,2,1,2") == "2,2,1,2"
    assert (
        tpu.normalize_torchtpu_topology("2x2x1x2", accelerator_type="v7x") == "2,2,1,2"
    )
    # GKE-style and Ray label spellings of v7x also get the dual-device dimension.
    for v7x_type in ["tpu7x", "tpu7x-16", "TPU-V7X"]:
        assert (
            tpu.normalize_torchtpu_topology("2x2x1", accelerator_type=v7x_type)
            == "2,2,1,2"
        )

    # Invalid topology strings raise ValueError
    for invalid_topo in ["", "foo", "4x0", "-2x4", "2x2x2x2x2", None]:
        with pytest.raises(ValueError, match="Invalid topology string"):
            tpu.normalize_torchtpu_topology(invalid_topo)

    # Invalid non-positive tpu_resource_per_chip raises ValueError
    for invalid_rpc in [0, -1]:
        with pytest.raises(ValueError, match="tpu_resource_per_chip must be positive"):
            tpu.normalize_torchtpu_topology("4x4", tpu_resource_per_chip=invalid_rpc)

    # Invalid types for tpu_resource_per_chip raise TypeError
    for invalid_type in [True, 2.0]:
        with pytest.raises(TypeError, match="must be an integer"):
            tpu.normalize_torchtpu_topology("4x4", tpu_resource_per_chip=invalid_type)


@pytest.mark.parametrize(
    "kwargs, expected_env",
    [
        # Derived slicebuilder addresses across 2 hosts (4 devices/host), worker_id=1.
        (
            {
                "topology": "2x4",
                "worker_hostnames": ["host-a:8471", "host-b:8471"],
                "worker_id": 1,
            },
            {
                "TORCH_TPU_TOPOLOGY": "2,4,1",
                "TPU_WORKER_HOSTNAMES": "host-a,host-b",
                "TORCH_TPU_SLICEBUILDER_ADDRESSES": (
                    "host-a:8471,host-a:8472,host-a:8473,host-a:8474,"
                    "host-b:8471,host-b:8472,host-b:8473,host-b:8474"
                ),
                "MASTER_ADDR": "host-a",
                "TPU_WORKER_ID": "1",
            },
        ),
        # Single-host defaults worker_id=0; explicit master_addr strips port and overrides host[0];
        # the last derived port may be exactly 65535.
        (
            {
                "topology": "2x2",
                "worker_hostnames": "10.0.0.1",
                "master_addr": "10.0.0.99:8471",
                "slicebuilder_port": 65532,
            },
            {
                "TORCH_TPU_TOPOLOGY": "2,2,1",
                "TPU_WORKER_HOSTNAMES": "10.0.0.1",
                "TORCH_TPU_SLICEBUILDER_ADDRESSES": (
                    "10.0.0.1:65532,10.0.0.1:65533,10.0.0.1:65534,10.0.0.1:65535"
                ),
                "MASTER_ADDR": "10.0.0.99",
                "TPU_WORKER_ID": "0",
            },
        ),
        # Explicit slicebuilder_addresses deduplicates hosts and preserves order; worker_id=None on multi-host omits TPU_WORKER_ID.
        (
            {
                "topology": "2x2",
                "slicebuilder_addresses": [
                    "10.0.0.1:8471",
                    "10.0.0.1:8472",
                    "10.0.0.2:8471",
                    "10.0.0.2:8472",
                ],
            },
            {
                "TORCH_TPU_TOPOLOGY": "2,2,1",
                "TPU_WORKER_HOSTNAMES": "10.0.0.1,10.0.0.2",
                "TORCH_TPU_SLICEBUILDER_ADDRESSES": (
                    "10.0.0.1:8471,10.0.0.1:8472,10.0.0.2:8471,10.0.0.2:8472"
                ),
                "MASTER_ADDR": "10.0.0.1",
            },
        ),
        # IPv6 worker_hostnames strip ports/brackets for TPU_WORKER_HOSTNAMES and MASTER_ADDR,
        # and bracket IPv6 endpoints in TORCH_TPU_SLICEBUILDER_ADDRESSES.
        (
            {
                "topology": "2x4",
                "worker_hostnames": ["2001:db8::1", "[2001:db8::2]:8471"],
                "worker_id": 1,
            },
            {
                "TORCH_TPU_TOPOLOGY": "2,4,1",
                "TPU_WORKER_HOSTNAMES": "2001:db8::1,2001:db8::2",
                "TORCH_TPU_SLICEBUILDER_ADDRESSES": (
                    "[2001:db8::1]:8471,[2001:db8::1]:8472,[2001:db8::1]:8473,[2001:db8::1]:8474,"
                    "[2001:db8::2]:8471,[2001:db8::2]:8472,[2001:db8::2]:8473,[2001:db8::2]:8474"
                ),
                "MASTER_ADDR": "2001:db8::1",
                "TPU_WORKER_ID": "1",
            },
        ),
        # Whitespace, IPv6, and leading-zero port slicebuilder_addresses normalization.
        (
            {
                "topology": "2x2",
                "slicebuilder_addresses": (
                    " 10.0.0.1:8471 , [2001:db8::1]:8472 , node-2:9000 , node-2:09001 "
                ),
                "worker_id": 0,
            },
            {
                "TORCH_TPU_TOPOLOGY": "2,2,1",
                "TPU_WORKER_HOSTNAMES": "10.0.0.1,2001:db8::1,node-2",
                "TORCH_TPU_SLICEBUILDER_ADDRESSES": (
                    "10.0.0.1:8471,[2001:db8::1]:8472,node-2:9000,node-2:9001"
                ),
                "MASTER_ADDR": "10.0.0.1",
                "TPU_WORKER_ID": "0",
            },
        ),
        # Topology-only mode (paired with ambient container env vars).
        (
            {
                "topology": "2x4",
                "worker_id": 1,
                "master_addr": "10.0.0.99:8471",
            },
            {
                "TORCH_TPU_TOPOLOGY": "2,4,1",
                "MASTER_ADDR": "10.0.0.99",
                "TPU_WORKER_ID": "1",
            },
        ),
    ],
)
def test_get_torchtpu_env_vars_free_function(kwargs, expected_env):
    """Test get_torchtpu_env_vars address derivation, deduplication, and overrides."""
    assert ray.util.tpu.get_torchtpu_env_vars(**kwargs) == expected_env


@pytest.mark.parametrize(
    "kwargs, exc_type, match",
    [
        ({"topology": "2x4", "worker_hostnames": []}, ValueError, "at least one host"),
        (
            {"topology": "2x4", "worker_hostnames": " , "},
            ValueError,
            "at least one host",
        ),
        (
            {"topology": "2x4", "worker_hostnames": [":8471"]},
            ValueError,
            "Invalid host in worker_hostnames",
        ),
        (
            {"topology": "2x4", "slicebuilder_addresses": []},
            ValueError,
            "at least one address",
        ),
        (
            {"topology": "2x4", "slicebuilder_addresses": " , "},
            ValueError,
            "at least one address",
        ),
        (
            {"topology": "2x4", "slicebuilder_addresses": ["10.0.0.1"]},
            ValueError,
            "Invalid slicebuilder address",
        ),
        (
            {"topology": "2x4", "slicebuilder_addresses": [":8471"]},
            ValueError,
            "Invalid slicebuilder address",
        ),
        (
            {"topology": "2x4", "slicebuilder_addresses": ["10.0.0.1:0"]},
            ValueError,
            "Invalid slicebuilder address",
        ),
        (
            {"topology": "2x4", "slicebuilder_addresses": ["10.0.0.1:65536"]},
            ValueError,
            "Invalid slicebuilder address",
        ),
        (
            {"topology": "2x4", "slicebuilder_port": True},
            TypeError,
            "slicebuilder_port must be an integer",
        ),
        (
            {"topology": "2x4", "slicebuilder_port": 0},
            ValueError,
            "slicebuilder_port must be in",
        ),
        (
            {"topology": "2x4", "slicebuilder_port": 65536},
            ValueError,
            "slicebuilder_port must be in",
        ),
        (
            {
                "topology": "2x2",
                "worker_hostnames": "10.0.0.1",
                "slicebuilder_port": 65533,
            },
            ValueError,
            "exceeds the maximum TCP port",
        ),
        (
            {"topology": "2x4", "master_addr": ":8471"},
            ValueError,
            "Invalid master_addr",
        ),
        (
            {"topology": "2x4", "worker_id": -1},
            ValueError,
            "worker_id -1 must be >= 0",
        ),
        (
            {
                "topology": "2x4",
                "worker_hostnames": ["10.0.0.1", "10.0.0.2"],
                "worker_id": 2,
            },
            ValueError,
            "out of bounds",
        ),
        (
            {"topology": "2x4", "worker_id": "invalid"},
            TypeError,
            "must be an integer",
        ),
        (
            {"topology": "2x4", "worker_id": True},
            TypeError,
            "must be an integer",
        ),
        (
            {
                "topology": "2x2",
                "worker_hostnames": ["10.0.0.1", "10.0.0.2", "10.0.0.3"],
            },
            ValueError,
            "must be divisible by the number of hosts",
        ),
    ],
)
def test_get_torchtpu_env_vars_rejects_invalid_input(kwargs, exc_type, match):
    """get_torchtpu_env_vars validates hosts, addresses, divisibility, and worker_id."""
    with pytest.raises(exc_type, match=match):
        ray.util.tpu.get_torchtpu_env_vars(**kwargs)


@pytest.fixture
def _clean_ray():
    if ray.is_initialized():
        ray.shutdown()
    yield
    if ray.is_initialized():
        ray.shutdown()


def test_placement_group_torchtpu_env_vars(_clean_ray, ray_tpu_cluster, monkeypatch):
    """Placed/unplaced SlicePlacementGroup and SubslicePlacementGroup get_torchtpu_env_vars on a live cluster."""
    monkeypatch.setenv("TPU_WORKER_HOSTNAMES", "192.168.1.1,192.168.1.2")
    monkeypatch.setenv(
        "TORCH_TPU_SLICEBUILDER_ADDRESSES", "192.168.1.1:8471,192.168.1.2:8471"
    )
    # Give each live raylet in the two v4-16 slices a distinct host IP so
    # multi-slice MASTER_ADDR vs. slice-local addresses cannot pass vacuously
    # on a single-machine 127.0.0.1 cluster.
    orig_ray_nodes = ray.nodes
    slice_to_subnet = {"test-slice-0": 0, "test-slice-1": 1}

    def _nodes_with_distinct_slice_ips():
        out = []
        for node in orig_ray_nodes():
            labels = node.get("Labels", {})
            sname = labels.get(ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY)
            wid = labels.get(ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY)
            if sname in slice_to_subnet and wid is not None:
                node = {
                    **node,
                    "NodeManagerAddress": f"10.0.{slice_to_subnet[sname]}.{int(wid) + 1}",
                }
            out.append(node)
        return out

    monkeypatch.setattr("ray.nodes", _nodes_with_distinct_slice_ips)

    for pg_per_slice in (False, True):
        spg = ray.util.tpu.slice_placement_group(
            topology="2x2x2",
            accelerator_version="v4",
            num_slices=2,
            resources_per_bundle={"CPU": 0, "TPU": 1},
            pg_per_slice=pg_per_slice,
        )
        pgs = spg.slice_placement_groups if pg_per_slice else [spg.placement_group]
        ray.get([pg.ready() for pg in pgs], timeout=10)

        s0_addrs = spg.get_worker_addrs(0)
        s1_addrs = spg.get_worker_addrs(1)
        assert len(s0_addrs) == 2 and None not in s0_addrs
        assert len(s1_addrs) == 2 and None not in s1_addrs
        assert s0_addrs[0] != s1_addrs[0]
        assert [addr.split(".")[-1] for addr in s0_addrs] == ["1", "2"]
        assert [addr.split(".")[-1] for addr in s1_addrs] == ["1", "2"]

        all_hosts = spg.get_hosts()
        assert len(all_hosts) == 4
        assert [h.slice_index for h in all_hosts] == [0, 0, 1, 1]
        assert [h.rank for h in all_hosts] == [0, 1, 0, 1]
        assert [h.ip for h in all_hosts] == s0_addrs + s1_addrs
        assert [h.bundle_index for h in all_hosts] == (
            [0, 4, 0, 4] if pg_per_slice else [0, 4, 8, 12]
        )
        assert all(h.node_id is not None for h in all_hosts)
        assert spg.get_hosts(0) == all_hosts[:2]
        assert spg.get_hosts(1) == all_hosts[2:]

        expected_sb_s0 = ",".join(
            f"{host}:{8471 + i}" for host in s0_addrs for i in range(4)
        )
        expected_sb_s1 = ",".join(
            f"{host}:{8471 + i}" for host in s1_addrs for i in range(4)
        )
        assert spg.get_torchtpu_env_vars() == {
            "TORCH_TPU_TOPOLOGY": "2,2,2",
            "TORCH_TPU_SLICEBUILDER_ADDRESSES": expected_sb_s0,
            "TPU_WORKER_HOSTNAMES": ",".join(s0_addrs),
            "MASTER_ADDR": s0_addrs[0],
        }
        # Slice 1 gets its own slice-local hostnames and slicebuilder endpoints, while
        # MASTER_ADDR defaults to global rank 0 (host 0 of slice 0) for torch.distributed
        # TCPStore rendezvous across all workers in both slices.
        for wid in (0, 1):
            assert spg.get_torchtpu_env_vars(wid, slice_index=0)[
                "TPU_WORKER_ID"
            ] == str(wid)
            assert spg.get_torchtpu_env_vars(wid, slice_index=1) == {
                "TORCH_TPU_TOPOLOGY": "2,2,2",
                "TORCH_TPU_SLICEBUILDER_ADDRESSES": expected_sb_s1,
                "TPU_WORKER_HOSTNAMES": ",".join(s1_addrs),
                "TPU_WORKER_ID": str(wid),
                "MASTER_ADDR": s0_addrs[0],
            }
            s0_rank_env = spg.get_torchtpu_env_vars(
                wid,
                slice_index=0,
                local_rank=2,
                master_port=29500,
                skip_mds_query=True,
            )
            assert s0_rank_env["RANK"] == str(wid * 4 + 2)
            assert s0_rank_env["LOCAL_RANK"] == "2"
            assert s0_rank_env["WORLD_SIZE"] == "16"
            assert s0_rank_env["MASTER_ADDR"] == s0_addrs[0]
            assert s0_rank_env["MASTER_PORT"] == "29500"
            assert s0_rank_env["TPU_SKIP_MDS_QUERY"] == "1"
            s1_rank_env = spg.get_torchtpu_env_vars(
                wid,
                slice_index=1,
                local_rank=3,
                master_port=29505,
                skip_mds_query=True,
            )
            assert s1_rank_env["RANK"] == str(8 + wid * 4 + 3)
            assert s1_rank_env["LOCAL_RANK"] == "3"
            assert s1_rank_env["WORLD_SIZE"] == "16"
            assert s1_rank_env["MASTER_ADDR"] == s0_addrs[0]
            assert s1_rank_env["MASTER_PORT"] == "29505"
            assert s1_rank_env["TPU_SKIP_MDS_QUERY"] == "1"
        # Callers running independent single-slice worlds can override master_addr per slice.
        assert (
            spg.get_torchtpu_env_vars(0, slice_index=1, master_addr=s1_addrs[0])[
                "MASTER_ADDR"
            ]
            == s1_addrs[0]
        )

        explicit_s0 = spg.get_torchtpu_env_vars(
            worker_id=0, worker_hostnames=["host-a", "host-b"]
        )
        assert explicit_s0["TPU_WORKER_HOSTNAMES"] == "host-a,host-b"
        assert explicit_s0["MASTER_ADDR"] == "host-a"
        explicit_s1 = spg.get_torchtpu_env_vars(
            worker_id=0, slice_index=1, worker_hostnames=["host-c", "host-d"]
        )
        assert explicit_s1["TPU_WORKER_HOSTNAMES"] == "host-c,host-d"
        assert explicit_s1["MASTER_ADDR"] == s0_addrs[0]

        with pytest.raises(ValueError, match="slice_index 2 is out of range"):
            spg.get_torchtpu_env_vars(slice_index=2)
        with pytest.raises(ValueError, match="out of bounds"):
            spg.get_torchtpu_env_vars(worker_id=2)

        spg.shutdown()

    # Single-slice SlicePlacementGroup with local_rank / master_port / skip_mds_query.
    spg_single = ray.util.tpu.slice_placement_group(
        topology="2x2x2",
        accelerator_version="v4",
        num_slices=1,
        resources_per_bundle={"CPU": 0, "TPU": 1},
    )
    ray.get(spg_single.placement_group.ready(), timeout=10)
    single_addrs = spg_single.get_worker_addrs(0)
    single_hosts = spg_single.get_hosts()
    assert [h.slice_index for h in single_hosts] == [0, 0]
    assert [h.rank for h in single_hosts] == [0, 1]
    assert [h.ip for h in single_hosts] == single_addrs
    assert [h.bundle_index for h in single_hosts] == [0, 4]
    assert spg_single.get_hosts(0) == single_hosts
    single_rank_env = spg_single.get_torchtpu_env_vars(
        worker_id=1,
        local_rank=1,
        master_port=29504,
        skip_mds_query=True,
    )
    assert single_rank_env["RANK"] == "5"
    assert single_rank_env["LOCAL_RANK"] == "1"
    assert single_rank_env["WORLD_SIZE"] == "8"
    assert single_rank_env["MASTER_ADDR"] == single_addrs[0]
    assert single_rank_env["MASTER_PORT"] == "29504"
    assert single_rank_env["TPU_SKIP_MDS_QUERY"] == "1"
    spg_single.shutdown()

    # Partially placed SlicePlacementGroup (slice 0 unplaced, slice 1 placed on
    # test-slice-1) must not leak ambient env vars on slice 0 or resolve MASTER_ADDR
    # from an unplaced slice 0 when slice 1 is ready.
    slice_name_key = ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY
    spg_partial = SlicePlacementGroup(
        topology="2x2x2",
        accelerator_version="v4",
        num_slices=2,
        resources_per_bundle={"CPU": 0, "TPU": 1},
        pg_per_slice=True,
        bundle_label_selector=(
            [{slice_name_key: "unplaced-slice-0"}] * 8
            + [{slice_name_key: "test-slice-1"}] * 8
        ),
    )
    ray.get(spg_partial.slice_placement_groups[1].ready(), timeout=10)
    with pytest.raises(RuntimeError, match="Could not resolve TPU_WORKER_HOSTNAMES"):
        spg_partial.get_torchtpu_env_vars(worker_id=0)
    assert (
        spg_partial.get_torchtpu_env_vars(slice_index=0, worker_hostnames=["dns-0"])[
            "MASTER_ADDR"
        ]
        == "dns-0"
    )
    with pytest.raises(
        RuntimeError, match="Could not resolve MASTER_ADDR from slice 0"
    ):
        spg_partial.get_torchtpu_env_vars(0, slice_index=1)
    with pytest.raises(
        RuntimeError, match="Could not resolve MASTER_ADDR from slice 0"
    ):
        spg_partial.get_torchtpu_env_vars(slice_index=1, worker_hostnames=["dns-1"])
    partial_s1 = spg_partial.get_torchtpu_env_vars(
        0, slice_index=1, master_addr="dns-0"
    )
    assert partial_s1["TPU_WORKER_HOSTNAMES"] == "10.0.1.1,10.0.1.2"
    assert partial_s1["MASTER_ADDR"] == "dns-0"
    partial_hosts = spg_partial.get_hosts()
    assert [h.slice_index for h in partial_hosts] == [0, 0, 1, 1]
    assert [h.rank for h in partial_hosts] == [0, 1, 0, 1]
    assert [h.ip for h in partial_hosts] == [None, None, "10.0.1.1", "10.0.1.2"]
    spg_partial.shutdown()

    # SubslicePlacementGroup via _build_subslice_pg (unplaced on ray_tpu_cluster).
    sg_v6e = ray.util.tpu._build_subslice_pg(
        worker_ids=["0", "1"],
        subslice_index=1,
        slice_name="slice-sub",
        subslice_topology="2x4",
        parent_topology="4x4",
        chips_per_vm=4,
        resources_per_bundle=None,
        strategy="SPREAD",
        name="",
        lifetime=None,
        accelerator_version="v6e",
    )
    with pytest.raises(RuntimeError, match="Could not resolve TPU_WORKER_HOSTNAMES"):
        sg_v6e.get_torchtpu_env_vars(worker_id=0)
    with pytest.raises(RuntimeError, match="Could not resolve TPU_WORKER_HOSTNAMES"):
        sg_v6e.get_jax_env_vars(worker_id=0)

    assert sg_v6e.get_torchtpu_env_vars(
        worker_id=1, worker_hostnames=["10.0.0.10", "10.0.0.11"]
    ) == {
        "TORCH_TPU_TOPOLOGY": "2,4,1",
        "TORCH_TPU_SLICEBUILDER_ADDRESSES": (
            "10.0.0.10:8471,10.0.0.10:8472,10.0.0.10:8473,10.0.0.10:8474,"
            "10.0.0.11:8471,10.0.0.11:8472,10.0.0.11:8473,10.0.0.11:8474"
        ),
        "TPU_WORKER_HOSTNAMES": "10.0.0.10,10.0.0.11",
        "TPU_WORKER_ID": "1",
        "MASTER_ADDR": "10.0.0.10",
        "TPU_TOPOLOGY": "2x4",
    }
    assert "TPU_WORKER_ID" not in sg_v6e.get_torchtpu_env_vars(
        worker_hostnames=["10.0.0.10", "10.0.0.11"]
    )
    with pytest.raises(ValueError, match="out of bounds"):
        sg_v6e.get_torchtpu_env_vars(
            worker_id=2, worker_hostnames=["10.0.0.10", "10.0.0.11"]
        )
    sg_v6e.shutdown()

    # A 2x2 subslice on an 8-chip v6e host stays 3D ("2,2,1").
    sg_8chip = ray.util.tpu._build_subslice_pg(
        worker_ids=["0"],
        subslice_index=0,
        slice_name="slice-8chip",
        subslice_topology="2x2",
        parent_topology="2x4",
        chips_per_vm=8,
        resources_per_bundle=None,
        strategy="SPREAD",
        name="",
        lifetime=None,
        accelerator_version="v6e",
    )
    assert (
        sg_8chip.get_torchtpu_env_vars(worker_hostnames=["10.0.0.1"])[
            "TORCH_TPU_TOPOLOGY"
        ]
        == "2,2,1"
    )
    sg_8chip.shutdown()

    # End-to-end subslice_placement_group() forwards normalized accelerator_version ("v7x")
    # so get_torchtpu_env_vars produces 4D topology ("2,2,1,2") and 8 device ports on 1 host.
    v7x_nodes = [
        {
            "NodeID": f"node_{i}",
            "Alive": True,
            "NodeManagerAddress": f"10.0.0.{10 + i}",
            "Resources": {"TPU": 4, "CPU": 4},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-v7x",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: str(i),
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x2x2",
            },
        }
        for i in range(2)
    ]
    monkeypatch.setattr("ray.nodes", lambda: v7x_nodes)
    monkeypatch.setattr(
        "ray._private.state.available_resources_per_node",
        lambda: {f"node_{i}": {"TPU": 4, "CPU": 4} for i in range(2)},
    )
    monkeypatch.setattr("ray.util.tpu._refresh_cache_from_kv", lambda *_: None)
    with ray.util.tpu._tpu_subslice_cache_lock:
        ray.util.tpu._tpu_subslice_cache["slice-v7x"] = {"0": 0, "1": 1}
    try:
        sg_v7x = ray.util.tpu.subslice_placement_group(
            subslice_topology="2x2x1",
            accelerator_version="tpu7x",
        )
        v7x_env = sg_v7x.get_torchtpu_env_vars(worker_hostnames=["10.0.0.10"])
        assert v7x_env["TORCH_TPU_TOPOLOGY"] == "2,2,1,2"
        assert v7x_env["TORCH_TPU_SLICEBUILDER_ADDRESSES"] == ",".join(
            f"10.0.0.10:{8471 + i}" for i in range(8)
        )
        assert v7x_env["TPU_WORKER_ID"] == "0"
        sg_v7x.shutdown()
    finally:
        with ray.util.tpu._tpu_subslice_cache_lock:
            ray.util.tpu._tpu_subslice_cache.pop("slice-v7x", None)


def test_get_torchtpu_env_vars_rank_port_and_mds():
    """Verify rank, port, and MDS options on get_torchtpu_env_vars."""
    hosts = ["10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"]

    # Backwards compatibility: omitting new params omits rank/port/MDS keys.
    base_env = ray.util.tpu.get_torchtpu_env_vars(
        topology="4x4", worker_hostnames=hosts, worker_id=1
    )
    for key in (
        "RANK",
        "LOCAL_RANK",
        "WORLD_SIZE",
        "MASTER_PORT",
        "TPU_SKIP_MDS_QUERY",
    ):
        assert key not in base_env

    # Single-slice 4x4 (4 hosts x 4 chips = 16 devices): worker 2, local_rank 3 -> 11.
    rank_env = ray.util.tpu.get_torchtpu_env_vars(
        topology="4x4",
        worker_hostnames=hosts,
        worker_id=2,
        local_rank=3,
        master_port=29500,
        skip_mds_query=True,
    )
    assert rank_env["RANK"] == "11"
    assert rank_env["LOCAL_RANK"] == "3"
    assert rank_env["WORLD_SIZE"] == "16"
    assert rank_env["MASTER_ADDR"] == "10.0.0.1"
    assert rank_env["MASTER_PORT"] == "29500"
    assert rank_env["TPU_SKIP_MDS_QUERY"] == "1"
    assert rank_env["TPU_WORKER_ID"] == "2"

    # Multi-slice 2x(4x4): slice 1, worker 1, local_rank 2 -> RANK=22, WORLD_SIZE=32.
    ms_env = ray.util.tpu.get_torchtpu_env_vars(
        topology="4x4",
        worker_hostnames=hosts,
        worker_id=1,
        local_rank=2,
        master_addr="10.0.0.100",
        master_port=29501,
        skip_mds_query=True,
        slice_index=1,
        num_slices=2,
    )
    assert ms_env["RANK"] == "22"
    assert ms_env["LOCAL_RANK"] == "2"
    assert ms_env["WORLD_SIZE"] == "32"
    assert ms_env["MASTER_ADDR"] == "10.0.0.100"
    assert ms_env["MASTER_PORT"] == "29501"
    assert ms_env["TPU_SKIP_MDS_QUERY"] == "1"

    # Single-host topology with local_rank defaults worker_id to 0.
    sh_env = ray.util.tpu.get_torchtpu_env_vars(
        topology="2x2",
        worker_hostnames=["10.0.0.1"],
        local_rank=2,
        master_port=29502,
    )
    assert sh_env["RANK"] == "2"
    assert sh_env["LOCAL_RANK"] == "2"
    assert sh_env["WORLD_SIZE"] == "4"
    assert sh_env["TPU_WORKER_ID"] == "0"
    assert "TPU_SKIP_MDS_QUERY" not in sh_env

    # Dual-device (v7x) topology: 2x2x2 (2 hosts x 4 chips x 2 devices = 16 devices).
    v7x_env = ray.util.tpu.get_torchtpu_env_vars(
        topology="2x2x2",
        worker_hostnames=["10.0.0.1", "10.0.0.2"],
        worker_id=1,
        tpu_resource_per_chip=2,
        accelerator_type="v7x",
        local_rank=7,
        master_port=29503,
    )
    assert v7x_env["RANK"] == "15"
    assert v7x_env["LOCAL_RANK"] == "7"
    assert v7x_env["WORLD_SIZE"] == "16"

    # SubslicePlacementGroup forwarding.
    sg = ray.util.tpu.SubslicePlacementGroup(
        placement_group=MagicMock(),
        parent_topology="4x4",
        subslice_topology="2x4",
        subslice_index=0,
        slice_name="slice-0",
        num_hosts=2,
        chips_per_host=4,
        bundle_resources={"CPU": 4, "TPU": 4},
        accelerator_version="v6e",
    )
    sg_env = sg.get_torchtpu_env_vars(
        worker_id=1,
        worker_hostnames=["10.0.0.1", "10.0.0.2"],
        local_rank=2,
        master_port=29510,
        skip_mds_query=True,
    )
    assert sg_env["RANK"] == "6"
    assert sg_env["LOCAL_RANK"] == "2"
    assert sg_env["WORLD_SIZE"] == "8"
    assert sg_env["MASTER_PORT"] == "29510"
    assert sg_env["TPU_SKIP_MDS_QUERY"] == "1"
    assert sg_env["TPU_TOPOLOGY"] == "2x4"


@pytest.mark.parametrize(
    "kwargs, exc_type, match",
    [
        (
            {"topology": "4x4", "local_rank": 0, "master_port": 29500},
            ValueError,
            "worker_hostnames or slicebuilder_addresses is required",
        ),
        (
            {
                "topology": "4x4",
                "worker_hostnames": ["10.0.0.1", "10.0.0.2"],
                "local_rank": 0,
                "master_port": 29500,
            },
            ValueError,
            "worker_id is required when local_rank is specified",
        ),
        (
            {
                "topology": "2x2",
                "worker_hostnames": ["10.0.0.1"],
                "local_rank": 0,
            },
            ValueError,
            "master_port is required when local_rank is specified",
        ),
        (
            {
                "topology": "4x4",
                "worker_hostnames": [
                    "10.0.0.1",
                    "10.0.0.2",
                    "10.0.0.3",
                    "10.0.0.4",
                ],
                "worker_id": 0,
                "local_rank": 0,
                "master_port": 29500,
                "slice_index": 1,
                "num_slices": 2,
            },
            ValueError,
            "master_addr is required when local_rank is specified with slice_index > 0",
        ),
        (
            {
                "topology": "4x4",
                "slicebuilder_addresses": [
                    "10.0.0.1:8471",
                    "10.0.0.2:8471",
                    "10.0.0.3:8471",
                    "10.0.0.4:8471",
                ],
                "worker_id": 0,
                "local_rank": 0,
                "master_port": 29500,
            },
            ValueError,
            "TORCH_TPU_SLICEBUILDER_ADDRESSES must contain 16 addresses",
        ),
        (
            {
                "topology": "4x4",
                "worker_hostnames": [
                    "10.0.0.1",
                    "10.0.0.2",
                    "10.0.0.3",
                    "10.0.0.4",
                ],
                "worker_id": 0,
                "local_rank": 4,
                "master_port": 29500,
            },
            ValueError,
            "local_rank 4 is out of bounds",
        ),
        (
            {
                "topology": "2x2",
                "worker_hostnames": ["10.0.0.1"],
                "local_rank": -1,
                "master_port": 29500,
            },
            ValueError,
            "local_rank -1 is out of bounds",
        ),
        (
            {
                "topology": "2x2x2",
                "worker_hostnames": ["10.0.0.1", "10.0.0.2"],
                "worker_id": 0,
                "tpu_resource_per_chip": 2,
                "accelerator_type": "v7x",
                "local_rank": 8,
                "master_port": 29500,
            },
            ValueError,
            "local_rank 8 is out of bounds",
        ),
        (
            {
                "topology": "4x4",
                "slicebuilder_addresses": [
                    "10.0.0.1:8471",
                    "10.0.0.2:8471",
                    "10.0.0.3:8471",
                ],
                "worker_id": 0,
                "local_rank": 0,
                "master_port": 29500,
            },
            ValueError,
            "must be divisible by the number of hosts",
        ),
        (
            {"topology": "2x2", "worker_hostnames": ["10.0.0.1"], "local_rank": "0"},
            TypeError,
            "local_rank must be an integer",
        ),
        (
            {"topology": "2x2", "worker_hostnames": ["10.0.0.1"], "local_rank": True},
            TypeError,
            "local_rank must be an integer",
        ),
        (
            {"topology": "2x2", "master_port": 0},
            ValueError,
            "master_port must be in",
        ),
        (
            {"topology": "2x2", "master_port": 70000},
            ValueError,
            "master_port must be in",
        ),
        (
            {"topology": "2x2", "master_port": "29500"},
            TypeError,
            "master_port must be an integer",
        ),
        (
            {"topology": "2x2", "master_port": True},
            TypeError,
            "master_port must be an integer",
        ),
        (
            {"topology": "2x2", "skip_mds_query": "false"},
            TypeError,
            "skip_mds_query must be a bool",
        ),
        (
            {"topology": "2x2", "skip_mds_query": 1},
            TypeError,
            "skip_mds_query must be a bool",
        ),
        (
            {"topology": "2x2", "num_slices": 0},
            ValueError,
            "num_slices must be >= 1",
        ),
        (
            {"topology": "2x2", "num_slices": True},
            TypeError,
            "num_slices must be an integer",
        ),
        (
            {"topology": "2x2", "slice_index": -1, "num_slices": 2},
            ValueError,
            "slice_index -1 is out of range",
        ),
        (
            {"topology": "2x2", "slice_index": 2, "num_slices": 2},
            ValueError,
            "slice_index 2 is out of range",
        ),
        (
            {"topology": "2x2", "slice_index": False, "num_slices": 2},
            TypeError,
            "slice_index must be an integer",
        ),
    ],
)
def test_get_torchtpu_env_vars_rank_and_port_validation(kwargs, exc_type, match):
    with pytest.raises(exc_type, match=match):
        ray.util.tpu.get_torchtpu_env_vars(**kwargs)


def test_slice_and_subslice_hosts_accessor(monkeypatch):
    """TPUHostInfo and get_hosts() preserve bundle host order without KV calls."""
    slice_name = "slice-hosts-4x4"
    nodes = [
        {
            "NodeID": f"node-{i}",
            "Alive": True,
            "NodeManagerAddress": f"10.0.1.{10 + i}",
            "Resources": {"TPU": 4, "CPU": 4},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: slice_name,
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: str(i),
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "4x4",
            },
        }
        for i in range(4)
    ]
    monkeypatch.setattr("ray.nodes", lambda: nodes)
    monkeypatch.setattr(
        "ray.experimental.internal_kv._internal_kv_get",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("get_hosts() must not call internal_kv")
        ),
    )

    # Mock a 4x4 SlicePlacementGroup with 4 bundles per host (16 bundles total).
    spg = object.__new__(ray.util.tpu.SlicePlacementGroup)
    mock_pg = MagicMock()
    spg._managed_pgs = [mock_pg]
    spg._head_pgs = []
    spg._pg_per_slice = False
    spg._num_slices = 1
    spg._num_hosts = 4
    spg._num_bundles = 16
    spg._topology = "4x4"

    monkeypatch.setattr(
        "ray.util.tpu.placement_group_table",
        lambda pg: {
            "bundles_to_node_id": {
                h * 4 + b: f"node-{h}" for h in range(4) for b in range(4)
            }
        },
    )

    hosts_default = spg.get_hosts()
    assert len(hosts_default) == 4
    assert [h.rank for h in hosts_default] == [0, 1, 2, 3]
    assert [h.slice_index for h in hosts_default] == [0, 0, 0, 0]
    assert [h.tpu_worker_id for h in hosts_default] == [0, 1, 2, 3]
    assert [h.node_id for h in hosts_default] == [
        "node-0",
        "node-1",
        "node-2",
        "node-3",
    ]
    assert [h.ip for h in hosts_default] == [
        "10.0.1.10",
        "10.0.1.11",
        "10.0.1.12",
        "10.0.1.13",
    ]
    assert [h.bundle_index for h in hosts_default] == [0, 4, 8, 12]
    assert all(h.slice_name == slice_name for h in hosts_default)
    assert spg.get_hosts(0) == hosts_default
    assert [h.ip for h in hosts_default] == spg.get_worker_addrs(0)

    # SubslicePlacementGroup.get_hosts() matches get_worker_addrs() in bundle
    # host order (node-2, node-3) with 4 bundles per host (8 bundles total).
    sub_pg = MagicMock(bundle_count=8)
    monkeypatch.setattr(
        "ray.util.tpu.placement_group_table",
        lambda pg: {
            "bundles_to_node_id": {
                **{b: "node-2" for b in range(4)},
                **{4 + b: "node-3" for b in range(4)},
            }
        },
    )
    sg = ray.util.tpu.SubslicePlacementGroup(
        placement_group=sub_pg,
        parent_topology="4x4",
        subslice_topology="2x4",
        subslice_index=0,
        slice_name=slice_name,
        num_hosts=2,
        chips_per_host=4,
        bundle_resources={"CPU": 1, "TPU": 1},
        accelerator_version="v6e",
    )
    sg_hosts = sg.get_hosts()
    assert [h.rank for h in sg_hosts] == [0, 1]
    assert [h.slice_index for h in sg_hosts] == [0, 0]
    assert [h.tpu_worker_id for h in sg_hosts] == [2, 3]
    assert [h.ip for h in sg_hosts] == sg.get_worker_addrs()
    assert [h.bundle_index for h in sg_hosts] == [0, 4]
    assert all(h.slice_name == slice_name for h in sg_hosts)

    with patch("ray.util.tpu.remove_placement_group"):
        sg.shutdown()
        spg.shutdown()
    with pytest.raises(RuntimeError, match="shut down"):
        sg.get_hosts()
    with pytest.raises(RuntimeError, match="shut down"):
        spg.get_hosts()
    with pytest.raises(RuntimeError, match="shut down"):
        spg.get_hosts(0)


@pytest.mark.parametrize("pg_per_slice", [False, True])
def test_slice_hosts_multislice_and_bounds(monkeypatch, pg_per_slice):
    """Multi-slice get_hosts() uses slice-local ranks, multi-bundle stride, and bounds checks."""
    nodes = [
        {
            "NodeID": f"s{s}-n{i}",
            "Alive": True,
            "NodeManagerAddress": f"10.0.{s}.{10 + i}",
            "Resources": {"TPU": 4, "CPU": 4},
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: f"slice-{s}",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: str(i),
                ray._raylet.RAY_NODE_TPU_TOPOLOGY_KEY: "2x4",
            },
        }
        for s in range(2)
        for i in range(2)
    ]
    nodes_calls = 0

    def _fake_nodes():
        nonlocal nodes_calls
        nodes_calls += 1
        return nodes

    monkeypatch.setattr("ray.nodes", _fake_nodes)
    monkeypatch.setattr(
        "ray.experimental.internal_kv._internal_kv_get",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("get_hosts() must not call internal_kv")
        ),
    )

    # 2 slices x 2 hosts/slice x 4 bundles/host = 16 bundles total.
    # Deliberately omit _pg_per_slice to verify compatibility when only _managed_pgs is set.
    spg = object.__new__(ray.util.tpu.SlicePlacementGroup)
    spg._head_pgs = []
    spg._num_slices = 2
    spg._num_hosts = 4
    spg._num_bundles = 16
    spg._topology = "2x4"

    if pg_per_slice:
        pg0, pg1 = MagicMock(name="pg0"), MagicMock(name="pg1")
        spg._managed_pgs = [pg0, pg1]
        tables = {
            pg0: {
                "bundles_to_node_id": {
                    h * 4 + b: f"s0-n{h}" for h in range(2) for b in range(4)
                }
            },
            pg1: {
                "bundles_to_node_id": {
                    h * 4 + b: f"s1-n{h}" for h in range(2) for b in range(4)
                }
            },
        }
    else:
        pg0 = MagicMock(name="pg0")
        spg._managed_pgs = [pg0]
        tables = {
            pg0: {
                "bundles_to_node_id": {
                    (s * 2 + h) * 4 + b: f"s{s}-n{h}"
                    for s in range(2)
                    for h in range(2)
                    for b in range(4)
                }
            }
        }

    pg_table_calls = 0

    def _fake_pg_table(pg):
        nonlocal pg_table_calls
        pg_table_calls += 1
        return tables[pg]

    monkeypatch.setattr("ray.util.tpu.placement_group_table", _fake_pg_table)

    all_hosts = spg.get_hosts()
    assert nodes_calls == 1
    assert pg_table_calls == (2 if pg_per_slice else 1)
    assert [h.rank for h in all_hosts] == [0, 1, 0, 1]
    assert [h.slice_index for h in all_hosts] == [0, 0, 1, 1]
    assert [h.node_id for h in all_hosts] == ["s0-n0", "s0-n1", "s1-n0", "s1-n1"]
    assert [h.bundle_index for h in all_hosts] == (
        [0, 4, 0, 4] if pg_per_slice else [0, 4, 8, 12]
    )
    assert [h.slice_name for h in all_hosts] == [
        "slice-0",
        "slice-0",
        "slice-1",
        "slice-1",
    ]

    s1_hosts = spg.get_hosts(1)
    assert [h.rank for h in s1_hosts] == [0, 1]
    assert [h.slice_index for h in s1_hosts] == [1, 1]
    assert [h.node_id for h in s1_hosts] == ["s1-n0", "s1-n1"]
    assert [h.bundle_index for h in s1_hosts] == ([0, 4] if pg_per_slice else [8, 12])

    for bad_index in (True, False, "0", 0.0):
        with pytest.raises(TypeError, match="slice_index must be an int"):
            spg.get_hosts(bad_index)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="out of range"):
        spg.get_hosts(-1)
    with pytest.raises(ValueError, match="out of range"):
        spg.get_hosts(2)


def test_hosts_unplaced_dead_missing_labels_and_frozen(monkeypatch):
    """Unplaced bundles, dead nodes, missing labels, fallback_slice_name, and immutability."""
    from dataclasses import FrozenInstanceError

    nodes = [
        {
            "NodeID": "node-alive",
            "Alive": True,
            "NodeManagerAddress": "10.0.2.1",
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-edge",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "2",
            },
        },
        {
            "NodeID": "node-dead",
            "Alive": False,
            "NodeManagerAddress": "10.0.2.2",
            "Labels": {
                ray._raylet.RAY_NODE_TPU_SLICE_NAME_KEY: "slice-edge",
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "0",
            },
        },
        {
            "NodeID": "node-bad-wid-no-slice",
            "Alive": True,
            "NodeManagerAddress": "10.0.2.3",
            "Labels": {
                ray._raylet.RAY_NODE_TPU_WORKER_ID_KEY: "not-an-int",
            },
        },
    ]
    monkeypatch.setattr("ray.nodes", lambda: nodes)
    monkeypatch.setattr(
        "ray.experimental.internal_kv._internal_kv_get",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("_resolve_hosts_from_pg must not call internal_kv")
        ),
    )
    monkeypatch.setattr(
        "ray.util.tpu.placement_group_table",
        lambda pg: {
            "bundles_to_node_id": {
                0: "",  # unplaced bundle reported as empty string
                # 1 missing entirely (unplaced)
                2: "node-dead",
                3: "node-bad-wid-no-slice",
                4: "node-alive",
            }
        },
    )

    hosts = ray.util.tpu._resolve_hosts_from_pg(
        pg=MagicMock(),
        bundle_indices=[0, 1, 2, 3, 4],
        slice_index=2,
        fallback_slice_name="fallback-slice",
    )
    assert [h.rank for h in hosts] == [0, 1, 2, 3, 4]
    assert [h.slice_index for h in hosts] == [2, 2, 2, 2, 2]
    assert [h.bundle_index for h in hosts] == [0, 1, 2, 3, 4]
    for h in hosts[:3]:
        assert h.node_id is None
        assert h.ip is None
        assert h.tpu_worker_id is None
        assert h.slice_name == "fallback-slice"
    assert hosts[3].node_id == "node-bad-wid-no-slice"
    assert hosts[3].ip == "10.0.2.3"
    assert hosts[3].tpu_worker_id is None
    assert hosts[3].slice_name == "fallback-slice"
    assert hosts[4].node_id == "node-alive"
    assert hosts[4].tpu_worker_id == 2
    assert hosts[4].slice_name == "slice-edge"

    # Without fallback_slice_name, missing slice label resolves to None.
    no_fallback = ray.util.tpu._resolve_hosts_from_pg(
        pg=MagicMock(),
        bundle_indices=[1, 3],
    )
    assert [h.slice_name for h in no_fallback] == [None, None]
    assert [h.slice_index for h in no_fallback] == [0, 0]

    info = ray.util.tpu.TPUHostInfo(
        rank=0,
        node_id="n0",
        ip="10.0.0.1",
        tpu_worker_id=0,
        slice_name="s0",
        bundle_index=0,
    )
    assert info.slice_index == 0
    with pytest.raises(FrozenInstanceError):
        info.rank = 1  # type: ignore[misc]


def _make_fake_slice_pg(
    *,
    num_slices: int = 1,
    num_hosts: int = 4,
    bundles_per_slice: int = 4,
    pg_per_slice: bool = False,
    tpu_per_bundle: int = 1,
):
    spg = object.__new__(ray.util.tpu.SlicePlacementGroup)
    if pg_per_slice:
        pgs = []
        for _ in range(num_slices):
            pg = MagicMock()
            pg.bundle_specs = [{"TPU": tpu_per_bundle}] * bundles_per_slice
            pg.bundle_count = bundles_per_slice
            pgs.append(pg)
        spg._managed_pgs = pgs
    else:
        pg = MagicMock()
        pg.bundle_specs = [{"TPU": tpu_per_bundle}] * (num_slices * bundles_per_slice)
        pg.bundle_count = num_slices * bundles_per_slice
        spg._managed_pgs = [pg]
    spg._head_pgs = []
    spg._pg_per_slice = pg_per_slice
    spg._num_slices = num_slices
    spg._num_hosts = num_hosts
    spg._num_bundles = num_slices * bundles_per_slice
    return spg


def _make_fake_subslice_pg(*, num_hosts: int = 2, bundle_count: int = 4, tpu: int = 1):
    sub_pg = object.__new__(ray.util.tpu.SubslicePlacementGroup)
    pg = MagicMock()
    pg.bundle_count = bundle_count
    pg.bundle_specs = [{"TPU": tpu}] * bundle_count
    sub_pg._placement_group = pg
    sub_pg._num_hosts = num_hosts
    sub_pg._shutdown = False
    return sub_pg


def test_slice_actor_group_fate_shared_teardown_vfio_wait_and_restart():
    """SliceActorGroup kills all siblings with no_restart=True, delegates VFIO
    wait per bundle with TPU resource scoping, and supports explicit retry loops.
    """
    spg = _make_fake_slice_pg(num_slices=1, num_hosts=2, bundles_per_slice=4)

    gen = {"n": 0}

    class FakeActor:
        def __init__(self, generation, idx):
            self.generation = generation
            self.idx = idx

    def factory(slice_pg):
        gen["n"] += 1
        return [FakeActor(gen["n"], i) for i in range(4)]

    group = ray.util.tpu.SliceActorGroup(spg, factory)
    assert len(group.actors) == 4
    assert group.restart_count == 0
    assert group.slice_pg is spg
    gen1_actors = group.actors

    killed = []
    vfio_wait_calls = []

    class FakeRemoteWaitFn:
        def options(self, **opts):
            class _Bound:
                def remote(self, timeout_s):
                    vfio_wait_calls.append(
                        (
                            opts["scheduling_strategy"].placement_group,
                            opts["scheduling_strategy"].placement_group_bundle_index,
                            opts.get("resources"),
                            timeout_s,
                        )
                    )
                    return f"vfio_ref_{len(vfio_wait_calls)}"

            return _Bound()

    with (
        patch(
            "ray.kill",
            side_effect=lambda actor, no_restart=False: killed.append(
                (actor, no_restart)
            ),
        ),
        patch.object(
            ray.util.tpu,
            "_get_wait_tpu_vfio_remote_fn",
            return_value=FakeRemoteWaitFn(),
        ),
        patch("ray.get", return_value=[None] * 4),
    ):
        new_actors = group.restart(vfio_ready_timeout_s=7.5)

    # All 4 gen-1 siblings were torn down with no_restart=True.
    assert [a for a, _ in killed] == gen1_actors
    assert all(no_restart is True for _, no_restart in killed)
    # VFIO wait ran per bundle [0, 1, 2, 3] requesting TPU=1.0 with timeout 7.5s.
    pg0 = spg.slice_placement_group
    assert vfio_wait_calls == [
        (pg0, 0, {"TPU": 1.0}, 7.5),
        (pg0, 1, {"TPU": 1.0}, 7.5),
        (pg0, 2, {"TPU": 1.0}, 7.5),
        (pg0, 3, {"TPU": 1.0}, 7.5),
    ]
    # Fresh generation-2 actors created.
    assert group.restart_count == 1
    assert all(a.generation == 2 for a in new_actors)

    # Explicit retry loop inside context manager recovers on RayError and
    # cleans up siblings on exit.
    calls = {"n": 0}
    with (
        patch("ray.kill") as mock_kill,
        patch.object(
            ray.util.tpu,
            "_get_wait_tpu_vfio_remote_fn",
            return_value=FakeRemoteWaitFn(),
        ),
        patch("ray.get", return_value=[None] * 4),
    ):
        with ray.util.tpu.SliceActorGroup(spg, factory) as gang:
            max_attempts = 2
            out = None
            for attempt in range(max_attempts):
                try:
                    calls["n"] += 1
                    if calls["n"] == 1:
                        raise ray.exceptions.RayActorError()
                    out = [a.generation for a in gang.actors]
                    break
                except ray.exceptions.RayError:
                    if attempt == max_attempts - 1:
                        raise
                    gang.restart()
            assert gang.restart_count == 1
            assert out == [4, 4, 4, 4]
        # 4 killed on restart + 4 killed on context manager exit.
        assert mock_kill.call_count == 8

    with patch("ray.kill"):
        group.shutdown()
        group.shutdown()  # idempotent
    with pytest.raises(RuntimeError, match="shut-down"):
        group.restart()


def test_slice_actor_group_validation_and_modes():
    """Verify SliceActorGroup validation and PG wait_for_vfio_ready modes."""
    spg = _make_fake_slice_pg(num_slices=1, num_hosts=1, bundles_per_slice=2)

    # Invalid slice_pg type fails eagerly before calling actor_factory.
    factory_called = False

    def spy_factory(_):
        nonlocal factory_called
        factory_called = True
        return []

    with pytest.raises(TypeError, match="SlicePlacementGroup"):
        ray.util.tpu.SliceActorGroup("not-a-pg", spy_factory)
    assert not factory_called

    # actor_factory is required (TypeError when omitted).
    with pytest.raises(TypeError):
        ray.util.tpu.SliceActorGroup(spg)

    # SubslicePlacementGroup bundle targets, direct wait_for_vfio_ready,
    # slice_index rejection, and shut-down error.
    sub_pg = _make_fake_subslice_pg(num_hosts=1, bundle_count=2, tpu=2)
    with pytest.raises(ValueError, match="slice_index is not supported"):
        ray.util.tpu.SliceActorGroup(sub_pg, spy_factory, slice_index=0)
    assert not factory_called
    assert sub_pg._bundle_targets() == [
        (sub_pg.placement_group, 0, 2.0),
        (sub_pg.placement_group, 1, 2.0),
    ]
    sub_group = ray.util.tpu.SliceActorGroup(sub_pg, lambda _: ["s0", "s1"])
    with patch.object(sub_pg, "wait_for_vfio_ready") as mock_sub_wait:
        sub_group.wait_for_vfio_ready(timeout_s=3.5)
        mock_sub_wait.assert_called_once_with(timeout_s=3.5)
    sub_pg._placement_group = None
    with pytest.raises(RuntimeError, match="SubslicePlacementGroup has been shut down"):
        sub_pg._bundle_targets()

    # Multi-slice with pg_per_slice=False (single combined PG) + slice_index scoping.
    ms_combined = _make_fake_slice_pg(
        num_slices=2, num_hosts=2, bundles_per_slice=2, pg_per_slice=False
    )
    cpg = ms_combined.slice_placement_group
    assert ms_combined._bundle_targets() == [
        (cpg, 0, 1.0),
        (cpg, 1, 1.0),
        (cpg, 2, 1.0),
        (cpg, 3, 1.0),
    ]
    assert ms_combined._bundle_targets(slice_index=1) == [
        (cpg, 2, 1.0),
        (cpg, 3, 1.0),
    ]
    ms_combined_s1 = ray.util.tpu.SliceActorGroup(
        ms_combined, lambda _: [], slice_index=1
    )
    with patch.object(ms_combined, "wait_for_vfio_ready") as mock_spg_wait:
        ms_combined_s1.wait_for_vfio_ready(timeout_s=4.0)
        mock_spg_wait.assert_called_once_with(timeout_s=4.0, slice_index=1)
    for bad_idx in (-1, 2):
        with pytest.raises(ValueError, match="out of range"):
            ms_combined._bundle_targets(slice_index=bad_idx)
        with pytest.raises(ValueError, match="out of range"):
            ray.util.tpu.SliceActorGroup(ms_combined, spy_factory, slice_index=bad_idx)
    assert not factory_called

    # Multi-slice with pg_per_slice=True (one PG per slice) + slice_index + shut-down error.
    ms_split = _make_fake_slice_pg(
        num_slices=2, num_hosts=2, bundles_per_slice=2, pg_per_slice=True
    )
    pg_a, pg_b = ms_split.slice_placement_groups
    assert ms_split._bundle_targets() == [
        (pg_a, 0, 1.0),
        (pg_a, 1, 1.0),
        (pg_b, 0, 1.0),
        (pg_b, 1, 1.0),
    ]
    assert ms_split._bundle_targets(slice_index=0) == [
        (pg_a, 0, 1.0),
        (pg_a, 1, 1.0),
    ]
    ms_split._managed_pgs = []
    with pytest.raises(RuntimeError, match="SlicePlacementGroup has been shut down"):
        ms_split._bundle_targets()

    # Context manager, _killed_actors retention across empty kill_all(), and
    # shutdown() tearing down only actors (never slice_pg).
    spg_ctx = _make_fake_slice_pg(num_slices=1, num_hosts=1, bundles_per_slice=1)
    spg_ctx.shutdown = MagicMock()
    with patch("ray.kill") as mock_kill:
        with ray.util.tpu.SliceActorGroup(spg_ctx, lambda _: ["x0"]) as ctx_group:
            assert ctx_group.actors == ["x0"]
        mock_kill.assert_called_once_with("x0", no_restart=True)
        assert ctx_group._closed is True
        assert ctx_group._killed_actors == ["x0"]
        # Second kill_all() when _actors is empty must not clear _killed_actors.
        ctx_group.kill_all()
        assert ctx_group._killed_actors == ["x0"]
        spg_ctx.shutdown.assert_not_called()


def test_slice_actor_group_error_paths():
    """Verify VFIO timeout/cancellation and context-manager cleanup on failure."""
    spg = _make_fake_slice_pg(num_slices=1, num_hosts=1, bundles_per_slice=2)

    # _wait_tpu_vfio_on_host returns cleanly when ready and raises TimeoutError when busy.
    with patch.object(ray.util.tpu, "wait_for_tpu_vfio_ready", return_value=[]):
        ray.util.tpu._wait_tpu_vfio_on_host(timeout_s=1.0)
    with patch.object(
        ray.util.tpu, "wait_for_tpu_vfio_ready", return_value=["/dev/vfio/2"]
    ):
        with pytest.raises(TimeoutError, match="/dev/vfio/2"):
            ray.util.tpu._wait_tpu_vfio_on_host(timeout_s=1.0)

    # wait_for_vfio_ready cancels all refs on error and clamps negative timeout at 0.
    class FakeRemoteWaitFn:
        def __init__(self):
            self.n = 0

        def options(self, **opts):
            outer = self

            class _Bound:
                def remote(self, timeout_s):
                    outer.n += 1
                    return f"probe_ref_{outer.n}"

            return _Bound()

    get_timeouts = []

    def failing_get(refs, timeout=None):
        get_timeouts.append(timeout)
        raise ray.exceptions.GetTimeoutError("probe hung")

    with (
        patch.object(
            ray.util.tpu,
            "_get_wait_tpu_vfio_remote_fn",
            return_value=FakeRemoteWaitFn(),
        ),
        patch("ray.get", side_effect=failing_get),
        patch("ray.cancel") as mock_cancel,
    ):
        with pytest.raises(ray.exceptions.GetTimeoutError):
            spg.wait_for_vfio_ready(timeout_s=-5.0)
    assert get_timeouts == [15.0]
    assert mock_cancel.call_args_list == [
        (("probe_ref_1",), {"force": True}),
        (("probe_ref_2",), {"force": True}),
    ]

    # Direct SubslicePlacementGroup.wait_for_vfio_ready also uses the shared helper.
    sub_pg = _make_fake_subslice_pg(num_hosts=1, bundle_count=2, tpu=1)
    with (
        patch.object(
            ray.util.tpu,
            "_get_wait_tpu_vfio_remote_fn",
            return_value=FakeRemoteWaitFn(),
        ),
        patch("ray.get", side_effect=failing_get),
        patch("ray.cancel") as mock_sub_cancel,
    ):
        with pytest.raises(ray.exceptions.GetTimeoutError):
            sub_pg.wait_for_vfio_ready(timeout_s=2.0)
    assert mock_sub_cancel.call_args_list == [
        (("probe_ref_1",), {"force": True}),
        (("probe_ref_2",), {"force": True}),
    ]

    # Exiting the context manager after exhausted retries kills surviving siblings.
    with patch("ray.kill") as mock_kill:
        with pytest.raises(ray.exceptions.RayActorError):
            with ray.util.tpu.SliceActorGroup(spg, lambda _: ["a0", "a1"]) as gang:
                with patch.object(gang, "restart") as mock_restart:
                    for attempt in range(2):
                        try:
                            raise ray.exceptions.RayActorError()
                        except ray.exceptions.RayError:
                            if attempt == 1:
                                raise
                            gang.restart()
        assert mock_restart.call_count == 1
        assert mock_kill.call_args_list == [
            (("a0",), {"no_restart": True}),
            (("a1",), {"no_restart": True}),
        ]


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
