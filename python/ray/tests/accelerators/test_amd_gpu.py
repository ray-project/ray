import os
import sys
from unittest.mock import patch

import pytest

import ray
from ray._private.accelerators import AMDGPUAcceleratorManager
from ray._private.test_utils import mock_accelerator_detection


def test_visible_amd_gpu_ids(monkeypatch, shutdown_only):
    monkeypatch.setenv("HIP_VISIBLE_DEVICES", "0,1,2")
    with mock_accelerator_detection(AMDGPUAcceleratorManager, num_accelerators=4):
        ray.init()
        assert ray.available_resources()["GPU"] == 3


def test_visible_amd_gpu_type():
    with patch.object(
        AMDGPUAcceleratorManager,
        "_get_amd_devices",
        return_value=[("0x74a1", 4)] * 4,
    ):
        assert (
            AMDGPUAcceleratorManager.get_current_node_accelerator_type()
            == "AMD-Instinct-MI300X-OAM"
        )


def test_visible_amd_gpu_type_bad_device_id():
    with patch.object(
        AMDGPUAcceleratorManager,
        "_get_amd_devices",
        return_value=[("0x640f", 22)] * 4,
    ):
        assert AMDGPUAcceleratorManager.get_current_node_accelerator_type() is None


# Raw amdsmi_vram_type_t values used below: GDDR6=22 and HBM3=4 are
# discrete-only, DDR5=13 is system memory (integrated GPU), -1 is unreadable.
@pytest.mark.parametrize(
    "devices,expected",
    [
        # Discrete card next to an integrated GPU: iGPU is not counted.
        ([("0x7590", 22), ("0x13c0", 13)], 1),
        # Integrated GPU enumerated first: still not counted.
        ([("0x13c0", 13), ("0x7590", 22)], 1),
        # Two discrete cards plus an iGPU.
        ([("0x74a1", 4), ("0x74a1", 4), ("0x13c0", 13)], 2),
        # APU-only node: the integrated GPU is the only GPU, keep counting.
        ([("0x74a0", 13)], 1),
        # Discrete only.
        ([("0x74a1", 4)] * 4, 4),
        # Unknown vram_type next to a discrete GPU counts as not discrete.
        ([("0x7590", 22), ("0x13c0", 99)], 1),
        # vram_type unreadable everywhere: keep the old behavior.
        ([("0x7590", -1), ("0x13c0", -1)], 2),
        # No devices / enumeration failure.
        ([], 0),
        (None, 0),
    ],
)
def test_num_accelerators_excludes_igpu_next_to_discrete(devices, expected):
    with patch.object(
        AMDGPUAcceleratorManager, "_get_amd_devices", return_value=devices
    ):
        assert AMDGPUAcceleratorManager.get_current_node_num_accelerators() == expected


def test_accelerator_type_prefers_discrete_over_igpu_first():
    devices = [("0x13c0", 13), ("0x74a1", 4)]
    with patch.object(
        AMDGPUAcceleratorManager, "_get_amd_devices", return_value=devices
    ):
        assert (
            AMDGPUAcceleratorManager.get_current_node_accelerator_type()
            == "AMD-Instinct-MI300X-OAM"
        )


def test_get_current_process_visible_accelerator_ids(monkeypatch):
    monkeypatch.setenv("HIP_VISIBLE_DEVICES", "0,1,2")
    assert AMDGPUAcceleratorManager.get_current_process_visible_accelerator_ids() == [
        "0",
        "1",
        "2",
    ]

    monkeypatch.setenv("HIP_VISIBLE_DEVICES", "0,2,7")
    assert AMDGPUAcceleratorManager.get_current_process_visible_accelerator_ids() == [
        "0",
        "2",
        "7",
    ]

    monkeypatch.setenv("HIP_VISIBLE_DEVICES", "")
    assert AMDGPUAcceleratorManager.get_current_process_visible_accelerator_ids() == []

    del os.environ["HIP_VISIBLE_DEVICES"]
    assert (
        AMDGPUAcceleratorManager.get_current_process_visible_accelerator_ids() is None
    )


def test_set_current_process_visible_accelerator_ids():
    AMDGPUAcceleratorManager.set_current_process_visible_accelerator_ids(["0"])
    env_var = AMDGPUAcceleratorManager.get_visible_accelerator_ids_env_var()
    assert os.environ[env_var] == "0"

    AMDGPUAcceleratorManager.set_current_process_visible_accelerator_ids(["0", "1"])
    assert os.environ[env_var] == "0,1"

    AMDGPUAcceleratorManager.set_current_process_visible_accelerator_ids(
        ["0", "1", "7"]
    )
    assert os.environ[env_var] == "0,1,7"

    del os.environ[env_var]


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
