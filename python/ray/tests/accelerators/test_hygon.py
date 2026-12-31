import os
import sys
from unittest.mock import patch

import pytest

import ray
from ray._private.accelerators import (
    HygonDCUAcceleratorManager,
    get_accelerator_manager_for_resource,
)
from ray._private.accelerators.hygon import (
    DCU_VISIBLE_DEVICES_ENV_VAR,
    HIP_VISIBLE_DEVICES_ENV_VAR,
    KFD_NODE_PROPERTIES_PATTERN,
    NOSET_DCU_VISIBLE_DEVICES_ENV_VAR,
)
from ray._private.test_utils import mock_accelerator_detection


def _write_kfd_properties(path, vendor_id, gfx_target_version):
    path.write_text(
        f"cpu_cores_count 0\n"
        f"vendor_id {vendor_id}\n"
        f"gfx_target_version {gfx_target_version}\n"
    )
    return str(path)


def test_autodetect_num_dcus_from_kfd_nodes(tmp_path):
    properties_paths = [
        _write_kfd_properties(tmp_path / "node0", "0x1d22", 93600),
        _write_kfd_properties(tmp_path / "node1", "0x1d22", 93600),
        # AMD GPUs and KFD CPU nodes on the same host are not DCUs.
        _write_kfd_properties(tmp_path / "node2", "0x1002", 90600),
        _write_kfd_properties(tmp_path / "node3", "0x1d94", 0),
    ]
    with patch("glob.glob", return_value=properties_paths) as mock_glob:
        assert HygonDCUAcceleratorManager.get_current_node_num_accelerators() == 2
        mock_glob.assert_called_once_with(KFD_NODE_PROPERTIES_PATTERN)


def test_autodetect_num_dcus_without_kfd_nodes():
    with patch("glob.glob", return_value=[]):
        assert HygonDCUAcceleratorManager.get_current_node_num_accelerators() == 0


def test_autodetect_num_dcus_with_unreadable_node(tmp_path):
    properties_paths = [
        str(tmp_path / "missing"),
        _write_kfd_properties(tmp_path / "node0", "0x1d22", 93600),
    ]
    with patch("glob.glob", return_value=properties_paths):
        assert HygonDCUAcceleratorManager.get_current_node_num_accelerators() == 1


def test_autodetect_num_dcus_without_kfd_sysfs():
    with patch("glob.glob", side_effect=OSError("cannot inspect /sys")):
        assert HygonDCUAcceleratorManager.get_current_node_num_accelerators() == 0


def test_hygon_dcu_accelerator_manager_api():
    assert HygonDCUAcceleratorManager.get_resource_name() == "DCU"
    assert (
        HygonDCUAcceleratorManager.get_visible_accelerator_ids_env_var()
        == DCU_VISIBLE_DEVICES_ENV_VAR
    )
    assert HygonDCUAcceleratorManager.validate_resource_request_quantity(0.5) == (
        True,
        None,
    )
    assert HygonDCUAcceleratorManager.validate_resource_request_quantity(1) == (
        True,
        None,
    )
    assert HygonDCUAcceleratorManager.get_current_node_accelerator_type() is None
    assert get_accelerator_manager_for_resource("DCU") is HygonDCUAcceleratorManager
    assert get_accelerator_manager_for_resource("GPU") is not HygonDCUAcceleratorManager


def test_get_current_process_visible_accelerator_ids(monkeypatch):
    monkeypatch.delenv(DCU_VISIBLE_DEVICES_ENV_VAR, raising=False)
    monkeypatch.delenv(HIP_VISIBLE_DEVICES_ENV_VAR, raising=False)
    assert (
        HygonDCUAcceleratorManager.get_current_process_visible_accelerator_ids() is None
    )

    monkeypatch.setenv(DCU_VISIBLE_DEVICES_ENV_VAR, "0,1,2")
    assert HygonDCUAcceleratorManager.get_current_process_visible_accelerator_ids() == [
        "0",
        "1",
        "2",
    ]

    monkeypatch.setenv(DCU_VISIBLE_DEVICES_ENV_VAR, "")
    assert (
        HygonDCUAcceleratorManager.get_current_process_visible_accelerator_ids() == []
    )

    monkeypatch.setenv(DCU_VISIBLE_DEVICES_ENV_VAR, "NoDevFiles")
    assert (
        HygonDCUAcceleratorManager.get_current_process_visible_accelerator_ids() == []
    )

    # HIP_VISIBLE_DEVICES is the variable that narrows the device view of DTK.
    monkeypatch.delenv(DCU_VISIBLE_DEVICES_ENV_VAR)
    monkeypatch.setenv(HIP_VISIBLE_DEVICES_ENV_VAR, "1,3")
    assert HygonDCUAcceleratorManager.get_current_process_visible_accelerator_ids() == [
        "1",
        "3",
    ]


def test_set_current_process_visible_accelerator_ids(monkeypatch):
    monkeypatch.delenv(NOSET_DCU_VISIBLE_DEVICES_ENV_VAR, raising=False)
    HygonDCUAcceleratorManager.set_current_process_visible_accelerator_ids(["0", "2"])
    assert os.environ[DCU_VISIBLE_DEVICES_ENV_VAR] == "0,2"
    assert os.environ[HIP_VISIBLE_DEVICES_ENV_VAR] == "0,2"

    monkeypatch.setenv(NOSET_DCU_VISIBLE_DEVICES_ENV_VAR, "true")
    HygonDCUAcceleratorManager.set_current_process_visible_accelerator_ids(["1"])
    assert os.environ[DCU_VISIBLE_DEVICES_ENV_VAR] == "0,2"
    assert os.environ[HIP_VISIBLE_DEVICES_ENV_VAR] == "0,2"


def test_ray_registers_dcu_resources(monkeypatch, shutdown_only):
    monkeypatch.setenv(DCU_VISIBLE_DEVICES_ENV_VAR, "0,1,2")
    monkeypatch.delenv(HIP_VISIBLE_DEVICES_ENV_VAR, raising=False)
    with mock_accelerator_detection(HygonDCUAcceleratorManager, num_accelerators=4):
        ray.init(num_cpus=1, include_dashboard=False)

    assert ray.cluster_resources()["DCU"] == 3


def test_ray_isolates_visible_dcus(monkeypatch, shutdown_only):
    monkeypatch.setenv(DCU_VISIBLE_DEVICES_ENV_VAR, "4,5,6")
    monkeypatch.delenv(HIP_VISIBLE_DEVICES_ENV_VAR, raising=False)
    monkeypatch.delenv(NOSET_DCU_VISIBLE_DEVICES_ENV_VAR, raising=False)
    with mock_accelerator_detection(HygonDCUAcceleratorManager, num_accelerators=4):
        ray.init(num_cpus=3, include_dashboard=False)

    @ray.remote(resources={"DCU": 1})
    class DCUActor:
        def assignment(self):
            return (
                ray.get_runtime_context().get_accelerator_ids()["DCU"],
                os.environ[DCU_VISIBLE_DEVICES_ENV_VAR],
                os.environ[HIP_VISIBLE_DEVICES_ENV_VAR],
            )

    actors = [DCUActor.remote() for _ in range(3)]
    assignments = ray.get([actor.assignment.remote() for actor in actors])
    assert sorted(ids[0] for ids, _, _ in assignments) == ["4", "5", "6"]
    assert all(dcu == hip == ids[0] for ids, dcu, hip in assignments)


def test_ray_respects_noset_dcu_visible_devices(monkeypatch, shutdown_only):
    monkeypatch.setenv(DCU_VISIBLE_DEVICES_ENV_VAR, "4,5")
    monkeypatch.setenv(NOSET_DCU_VISIBLE_DEVICES_ENV_VAR, "true")
    with mock_accelerator_detection(HygonDCUAcceleratorManager, num_accelerators=2):
        ray.init(num_cpus=1, include_dashboard=False)

    @ray.remote(resources={"DCU": 1})
    def get_assignment():
        return (
            ray.get_runtime_context().get_accelerator_ids()["DCU"],
            os.environ[DCU_VISIBLE_DEVICES_ENV_VAR],
        )

    accelerator_ids, visible_devices = ray.get(get_assignment.remote())
    assert accelerator_ids in (["4"], ["5"])
    assert visible_devices == "4,5"


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
