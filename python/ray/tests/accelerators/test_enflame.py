import os
import sys
from unittest.mock import patch

import pytest

import ray
from ray._private.accelerators import (
    EnflameGCUAcceleratorManager,
    get_accelerator_manager_for_resource,
)
from ray._private.accelerators.enflame import (
    ENFLAME_VISIBLE_DEVICES_ENV_VAR,
    GCU_DEVICE_FILE_PATTERN,
    NOSET_ENFLAME_VISIBLE_DEVICES_ENV_VAR,
    TOPS_VISIBLE_DEVICES_ENV_VAR,
)
from ray._private.test_utils import mock_accelerator_detection


@patch("glob.glob", return_value=[f"/dev/gcu{i}" for i in range(4)])
def test_autodetect_num_gcus_from_device_files(mock_glob):
    assert EnflameGCUAcceleratorManager.get_current_node_num_accelerators() == 4
    mock_glob.assert_called_once_with(GCU_DEVICE_FILE_PATTERN)


@patch(
    "glob.glob",
    return_value=["/dev/gcu0", "/dev/gcu1", "/dev/gcu1_vcu0", "/dev/gcuctl"],
)
def test_autodetect_ignores_non_accelerator_device_files(mock_glob):
    assert EnflameGCUAcceleratorManager.get_current_node_num_accelerators() == 2


@patch("glob.glob", side_effect=OSError("cannot inspect /dev"))
def test_autodetect_num_gcus_without_device_files(mock_glob):
    assert EnflameGCUAcceleratorManager.get_current_node_num_accelerators() == 0


def test_enflame_gcu_accelerator_manager_api():
    assert EnflameGCUAcceleratorManager.get_resource_name() == "GCU"
    assert (
        EnflameGCUAcceleratorManager.get_visible_accelerator_ids_env_var()
        == ENFLAME_VISIBLE_DEVICES_ENV_VAR
    )
    assert EnflameGCUAcceleratorManager.validate_resource_request_quantity(0.5) == (
        True,
        None,
    )
    assert EnflameGCUAcceleratorManager.validate_resource_request_quantity(1) == (
        True,
        None,
    )
    assert EnflameGCUAcceleratorManager.get_current_node_accelerator_type() is None
    assert get_accelerator_manager_for_resource("GCU") is EnflameGCUAcceleratorManager
    assert (
        get_accelerator_manager_for_resource("GPU") is not EnflameGCUAcceleratorManager
    )


def test_get_current_process_visible_accelerator_ids(monkeypatch):
    monkeypatch.delenv(ENFLAME_VISIBLE_DEVICES_ENV_VAR, raising=False)
    monkeypatch.delenv(TOPS_VISIBLE_DEVICES_ENV_VAR, raising=False)
    assert (
        EnflameGCUAcceleratorManager.get_current_process_visible_accelerator_ids()
        is None
    )

    monkeypatch.setenv(ENFLAME_VISIBLE_DEVICES_ENV_VAR, "0,1,2")
    assert (
        EnflameGCUAcceleratorManager.get_current_process_visible_accelerator_ids()
        == [
            "0",
            "1",
            "2",
        ]
    )

    monkeypatch.setenv(ENFLAME_VISIBLE_DEVICES_ENV_VAR, "")
    assert (
        EnflameGCUAcceleratorManager.get_current_process_visible_accelerator_ids() == []
    )

    monkeypatch.setenv(ENFLAME_VISIBLE_DEVICES_ENV_VAR, "NoDevFiles")
    assert (
        EnflameGCUAcceleratorManager.get_current_process_visible_accelerator_ids() == []
    )

    # Older TopsRider releases only set TOPS_VISIBLE_DEVICES.
    monkeypatch.delenv(ENFLAME_VISIBLE_DEVICES_ENV_VAR)
    monkeypatch.setenv(TOPS_VISIBLE_DEVICES_ENV_VAR, "1,3")
    assert (
        EnflameGCUAcceleratorManager.get_current_process_visible_accelerator_ids()
        == [
            "1",
            "3",
        ]
    )


def test_set_current_process_visible_accelerator_ids(monkeypatch):
    monkeypatch.delenv(NOSET_ENFLAME_VISIBLE_DEVICES_ENV_VAR, raising=False)
    EnflameGCUAcceleratorManager.set_current_process_visible_accelerator_ids(["0", "2"])
    assert os.environ[ENFLAME_VISIBLE_DEVICES_ENV_VAR] == "0,2"
    assert os.environ[TOPS_VISIBLE_DEVICES_ENV_VAR] == "0,2"

    monkeypatch.setenv(NOSET_ENFLAME_VISIBLE_DEVICES_ENV_VAR, "true")
    EnflameGCUAcceleratorManager.set_current_process_visible_accelerator_ids(["1"])
    assert os.environ[ENFLAME_VISIBLE_DEVICES_ENV_VAR] == "0,2"
    assert os.environ[TOPS_VISIBLE_DEVICES_ENV_VAR] == "0,2"


def test_ray_registers_gcu_resources(monkeypatch, shutdown_only):
    monkeypatch.setenv(ENFLAME_VISIBLE_DEVICES_ENV_VAR, "0,1,2")
    monkeypatch.delenv(TOPS_VISIBLE_DEVICES_ENV_VAR, raising=False)
    with mock_accelerator_detection(EnflameGCUAcceleratorManager, num_accelerators=4):
        ray.init(num_cpus=1, include_dashboard=False)

    assert ray.cluster_resources()["GCU"] == 3


def test_ray_isolates_visible_gcus(monkeypatch, shutdown_only):
    monkeypatch.setenv(ENFLAME_VISIBLE_DEVICES_ENV_VAR, "4,5,6")
    monkeypatch.delenv(TOPS_VISIBLE_DEVICES_ENV_VAR, raising=False)
    monkeypatch.delenv(NOSET_ENFLAME_VISIBLE_DEVICES_ENV_VAR, raising=False)
    with mock_accelerator_detection(EnflameGCUAcceleratorManager, num_accelerators=4):
        ray.init(num_cpus=3, include_dashboard=False)

    @ray.remote(resources={"GCU": 1})
    class GCUActor:
        def assignment(self):
            return (
                ray.get_runtime_context().get_accelerator_ids()["GCU"],
                os.environ[ENFLAME_VISIBLE_DEVICES_ENV_VAR],
                os.environ[TOPS_VISIBLE_DEVICES_ENV_VAR],
            )

    actors = [GCUActor.remote() for _ in range(3)]
    assignments = ray.get([actor.assignment.remote() for actor in actors])
    assert sorted(ids[0] for ids, _, _ in assignments) == ["4", "5", "6"]
    assert all(enflame == tops == ids[0] for ids, enflame, tops in assignments)


def test_ray_respects_noset_enflame_visible_devices(monkeypatch, shutdown_only):
    monkeypatch.setenv(ENFLAME_VISIBLE_DEVICES_ENV_VAR, "4,5")
    monkeypatch.setenv(NOSET_ENFLAME_VISIBLE_DEVICES_ENV_VAR, "true")
    with mock_accelerator_detection(EnflameGCUAcceleratorManager, num_accelerators=2):
        ray.init(num_cpus=1, include_dashboard=False)

    @ray.remote(resources={"GCU": 1})
    def get_assignment():
        return (
            ray.get_runtime_context().get_accelerator_ids()["GCU"],
            os.environ[ENFLAME_VISIBLE_DEVICES_ENV_VAR],
        )

    accelerator_ids, visible_devices = ray.get(get_assignment.remote())
    assert accelerator_ids in (["4"], ["5"])
    assert visible_devices == "4,5"


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
