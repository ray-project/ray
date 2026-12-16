import errno
import os
import sys
from unittest import mock
from unittest.mock import patch

import pytest
import requests

import ray
from ray._private.accelerators import TPUAcceleratorManager, tpu
from ray._private.test_utils import mock_accelerator_detection


@patch("glob.glob")
def test_autodetect_num_tpus_accel(mock_glob):
    mock_glob.return_value = [
        "/dev/accel0",
        "/dev/accel1",
        "/dev/accel2",
        "/dev/accel3",
    ]
    TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
    assert TPUAcceleratorManager.get_current_node_num_accelerators() == 4


@patch("os.path.isdir")
@patch("glob.glob")
@patch("os.listdir")
def test_autodetect_num_tpus_accel_ignores_blackwell_directory(
    mock_list, mock_glob, mock_isdir
):
    # NVIDIA drivers 570.x (Blackwell-class GPUs, e.g. RTX 5090) create
    # /dev/accel as a directory containing /dev/accel/accel0. The non-recursive
    # glob matches the directory entry; filtering directories out keeps real
    # TPU chips (character devices at /dev/accel0..N) while rejecting the
    # NVIDIA false positive.
    mock_glob.return_value = ["/dev/accel"]
    mock_isdir.side_effect = lambda p: p == "/dev/accel"
    mock_list.side_effect = FileNotFoundError
    TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
    assert TPUAcceleratorManager.get_current_node_num_accelerators() == 0


@patch("glob.glob")
@patch("os.listdir")
def test_autodetect_num_tpus_vfio(mock_list, mock_glob):
    mock_glob.return_value = []
    # Four VFIO groups. Each group is backed by a single Google TPU PCI device
    # (vendor 0x1ae0) at /sys/kernel/iommu_groups/<n>/devices/<bdf>/vendor.
    listdir_results = {"/dev/vfio": [f"{i}" for i in range(4)]}
    listdir_results.update(
        {f"/sys/kernel/iommu_groups/{i}/devices": [f"0000:00:0{i}.0"] for i in range(4)}
    )

    def fake_listdir(path):
        try:
            return listdir_results[path]
        except KeyError:
            raise AssertionError(f"unexpected listdir: {path}")

    mock_list.side_effect = fake_listdir
    with patch(
        "builtins.open",
        mock.mock_open(read_data="0x1ae0\n"),
    ):
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        assert TPUAcceleratorManager.get_current_node_num_accelerators() == 4


@patch("glob.glob")
@patch("os.listdir")
def test_autodetect_num_tpus_vfio_ignores_non_tpu_vendor(mock_list, mock_glob):
    # NVIDIA BlueField-3's SoC Management Interface is bound to vfio-pci by
    # RShim and surfaces as /dev/vfio/96. The underlying device is vendor
    # 0x15b3 (Mellanox), not Google (0x1ae0). Ray must NOT count it as a TPU,
    # otherwise NVIDIA GPUs on the same node would fail to register.
    mock_glob.return_value = []
    listdir_results = {
        "/dev/vfio": ["vfio", "96"],
        "/sys/kernel/iommu_groups/96/devices": ["0016:03:00.2"],
    }

    def fake_listdir(path):
        try:
            return listdir_results[path]
        except KeyError:
            raise AssertionError(f"unexpected listdir: {path}")

    mock_list.side_effect = fake_listdir
    with patch(
        "builtins.open",
        mock.mock_open(read_data="0x15b3\n"),
    ):
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        assert TPUAcceleratorManager.get_current_node_num_accelerators() == 0


@patch("glob.glob")
@patch("os.listdir")
def test_autodetect_num_tpus_vfio_mixed_groups(mock_list, mock_glob):
    # Two VFIO groups: one is a Google TPU (vendor 0x1ae0), the other is the
    # BlueField-3 SoC (vendor 0x15b3). Only the TPU-backed group is counted.
    mock_glob.return_value = []
    listdir_results = {
        "/dev/vfio": ["vfio", "10", "96"],
        "/sys/kernel/iommu_groups/10/devices": ["0000:01:00.0"],
        "/sys/kernel/iommu_groups/96/devices": ["0016:03:00.2"],
    }
    # Build keys with os.path.join so they match production path construction
    # on both POSIX and Windows (where join inserts backslashes).
    vendor_results = {
        os.path.join(
            "/sys/kernel/iommu_groups/10/devices", "0000:01:00.0", "vendor"
        ): "0x1ae0\n",
        os.path.join(
            "/sys/kernel/iommu_groups/96/devices", "0016:03:00.2", "vendor"
        ): "0x15b3\n",
    }

    def fake_listdir(path):
        try:
            return listdir_results[path]
        except KeyError:
            raise AssertionError(f"unexpected listdir: {path}")

    def fake_open(path, *args, **kwargs):
        try:
            return mock.mock_open(read_data=vendor_results[path])()
        except KeyError:
            raise AssertionError(f"unexpected open: {path}")

    mock_list.side_effect = fake_listdir
    with patch("builtins.open", side_effect=fake_open):
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        assert TPUAcceleratorManager.get_current_node_num_accelerators() == 1


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(FileNotFoundError(), id="missing"),
        pytest.param(PermissionError(13, "Permission denied"), id="permission"),
        pytest.param(OSError(5, "Input/output error"), id="eio"),
    ],
)
@patch("glob.glob")
@patch("os.listdir")
def test_autodetect_num_tpus_vfio_sysfs_error_fails_closed(mock_list, mock_glob, error):
    mock_glob.return_value = []

    def fake_listdir(path):
        if path == "/dev/vfio":
            return ["vfio", "96"]
        if path == "/sys/kernel/iommu_groups/96/devices":
            raise error
        raise AssertionError(f"unexpected listdir: {path}")

    mock_list.side_effect = fake_listdir
    TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
    assert TPUAcceleratorManager.get_current_node_num_accelerators() == 0


@patch("os.listdir", return_value=["0000:c2:00.0"])
def test_tpu_vfio_bdf_unicode_decode_error_fails_closed(mock_list):
    open_mock = mock.mock_open()
    open_mock.return_value.__enter__.return_value.read.side_effect = UnicodeDecodeError(
        "ascii", b"\xff", 0, 1, "invalid byte"
    )
    with patch("builtins.open", open_mock):
        assert tpu._tpu_vfio_bdf(96) is None


@pytest.fixture
def vfio_sysfs(monkeypatch):
    """Mock a tpu7x host with 4 dual-VF chips (8 non-monotonic VFIO groups) + 1 non-TPU group."""
    for var in (
        tpu.TPU_VISIBLE_CHIPS_ENV_VAR,
        tpu.TPU_VISIBLE_DEVICES_ENV_VAR,
        tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR,
    ):
        monkeypatch.delenv(var, raising=False)

    # Real tpu7x PCI BDF layout (non-monotonic IOMMU groups across root buses 00 and c0)
    # plus an NVIDIA BlueField-3 RShim VFIO group (/dev/vfio/96, vendor 0x15b3).
    groups = {
        4: ("0000:00:03.0", "0x1ae0"),  # Chip 0, VF 0 (device 0)
        5: ("0000:00:03.1", "0x1ae0"),  # Chip 0, VF 1 (device 1)
        3: ("0000:00:04.0", "0x1ae0"),  # Chip 1, VF 0 (device 2)
        0: ("0000:00:04.1", "0x1ae0"),  # Chip 1, VF 1 (device 3)
        6: ("0000:c0:00.0", "0x1ae0"),  # Chip 2, VF 0 (device 4)
        2: ("0000:c0:00.1", "0x1ae0"),  # Chip 2, VF 1 (device 5)
        1: ("0000:c0:02.0", "0x1ae0"),  # Chip 3, VF 0 (device 6)
        7: ("0000:c0:02.1", "0x1ae0"),  # Chip 3, VF 1 (device 7)
        96: ("0016:03:00.2", "0x15b3"),  # Non-TPU vfio-pci device
    }
    listdir_map = {"/dev/vfio": ["vfio"] + [str(g) for g in groups]}
    vendor_map = {}
    for group, (bdf, vendor) in groups.items():
        sysfs_dir = f"/sys/kernel/iommu_groups/{group}/devices"
        listdir_map[sysfs_dir] = [bdf]
        vendor_map[os.path.join(sysfs_dir, bdf, "vendor")] = f"{vendor}\n"

    def fake_listdir(path):
        if path in listdir_map:
            return listdir_map[path]
        raise FileNotFoundError(path)

    def fake_open(path, *args, **kwargs):
        if path in vendor_map:
            return mock.mock_open(read_data=vendor_map[path])()
        raise FileNotFoundError(path)

    with (
        patch("os.listdir", side_effect=fake_listdir),
        patch("builtins.open", side_effect=fake_open),
    ):
        yield


@pytest.mark.parametrize(
    "env, visible_devices, expected",
    [
        pytest.param(
            {},
            None,
            [
                "/dev/vfio/4",
                "/dev/vfio/5",
                "/dev/vfio/3",
                "/dev/vfio/0",
                "/dev/vfio/6",
                "/dev/vfio/2",
                "/dev/vfio/1",
                "/dev/vfio/7",
            ],
            id="full_host_bdf_sorted_excludes_non_tpu",
        ),
        pytest.param(
            {"TPU_VISIBLE_CHIPS": "1,3"},
            None,
            ["/dev/vfio/3", "/dev/vfio/0", "/dev/vfio/1", "/dev/vfio/7"],
            id="subhost_visible_chips_expands_dual_vf",
        ),
        pytest.param(
            {"TPU_VISIBLE_CHIPS": "2,3", "TPU_VISIBLE_DEVICES": "0,1"},
            None,
            ["/dev/vfio/6", "/dev/vfio/2", "/dev/vfio/1", "/dev/vfio/7"],
            id="chip_mask_ignores_visible_devices",
        ),
        pytest.param(
            {"TPU_VISIBLE_CHIPS": "2"},
            "5",
            ["/dev/vfio/2"],
            id="explicit_per_device_override_for_torchtpu",
        ),
        pytest.param(
            {
                tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR: "2",
                "TPU_VISIBLE_CHIPS": "2",
                "TPU_VISIBLE_DEVICES": "5",
            },
            None,
            ["/dev/vfio/2"],
            id="per_device_mode_defaults_from_visible_devices",
        ),
        pytest.param(
            {},
            "",
            [],
            id="empty_explicit_index_probes_nothing",
        ),
        pytest.param(
            {"TPU_VISIBLE_CHIPS": ""},
            None,
            [],
            id="empty_visible_chips",
        ),
    ],
)
def test_get_current_process_tpu_vfio_devices(
    vfio_sysfs, monkeypatch, env, visible_devices, expected
):
    """Resolves worker-scoped TPU VFIO devices across full-host, sub-host, and per-VF modes."""
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    assert (
        tpu.get_current_process_tpu_vfio_devices(visible_devices=visible_devices)
        == expected
    )


def test_autodetect_num_tpus_vfio_dual_function(vfio_sysfs, monkeypatch):
    """VFIO detection groups dual-VF chips and scales by RAY_TPU_RESOURCE_PER_CHIP."""
    with patch("glob.glob", return_value=[]):
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        assert TPUAcceleratorManager.get_current_node_num_accelerators() == 4

        monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "1")
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        assert TPUAcceleratorManager.get_current_node_num_accelerators() == 4

        monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        assert TPUAcceleratorManager.get_current_node_num_accelerators() == 8


@pytest.mark.parametrize("env_val", ["", "invalid"])
def test_autodetect_num_tpus_no_devices_ignores_invalid_resource_per_chip(
    monkeypatch, env_val
):
    """Non-TPU hosts return 0 without reading RAY_TPU_RESOURCE_PER_CHIP."""
    monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, env_val)
    with (
        patch("glob.glob", return_value=[]),
        patch("os.listdir", side_effect=FileNotFoundError("/dev/vfio")),
    ):
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        assert TPUAcceleratorManager.get_current_node_num_accelerators() == 0


def test_set_tpu_visible_ids_whole_host_vfio_cleanup(vfio_sysfs, monkeypatch):
    """A 4-TPU allocation in default whole-chip mode hits the full-host early return."""
    monkeypatch.setenv(tpu.TPU_VISIBLE_CHIPS_ENV_VAR, "0")
    monkeypatch.setenv(tpu.TPU_VISIBLE_DEVICES_ENV_VAR, "0")
    monkeypatch.setenv(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR, "1,1,1")
    monkeypatch.setenv(tpu.TPU_HOST_BOUNDS_ENV_VAR, "1,1,1")
    with patch("glob.glob", return_value=[]):
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        TPUAcceleratorManager.set_current_process_visible_accelerator_ids(
            ["0", "1", "2", "3"]
        )
    assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR) is None
    assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR) is None
    assert os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR) is None
    assert os.environ.get(tpu.TPU_HOST_BOUNDS_ENV_VAR) is None


def test_set_tpu_visible_ids_subhost_vfio_scaling(vfio_sysfs):
    """Whole-chip sub-host IDs scale to PCI function indices on dual-VF hosts;
    per-device mode preserves logical device indices unscaled."""
    with patch("glob.glob", return_value=[]):
        # Default whole-chip mode (RAY_TPU_RESOURCE_PER_CHIP unset -> scale=2).
        with patch.dict("os.environ", {}, clear=True):
            TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
            for chip_ids, expected_chips, expected_devices in [
                (["0"], "0", "0"),
                (["1"], "1", "2"),
                (["1", "3"], "1,3", "2,6"),
            ]:
                TPUAcceleratorManager.set_current_process_visible_accelerator_ids(
                    chip_ids
                )
                assert os.environ[tpu.TPU_VISIBLE_CHIPS_ENV_VAR] == expected_chips
                assert os.environ[tpu.TPU_VISIBLE_DEVICES_ENV_VAR] == expected_devices

        # Per-device mode (RAY_TPU_RESOURCE_PER_CHIP=2 -> scale=1).
        with patch.dict(
            "os.environ", {tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR: "2"}, clear=True
        ):
            TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
            TPUAcceleratorManager.set_current_process_visible_accelerator_ids(["3"])
            assert os.environ[tpu.TPU_VISIBLE_CHIPS_ENV_VAR] == "1"
            assert os.environ[tpu.TPU_VISIBLE_DEVICES_ENV_VAR] == "3"


def test_wait_for_tpu_vfio_ready_per_device_mode_ignores_busy_sibling(
    vfio_sysfs, monkeypatch
):
    """Under RAY_TPU_RESOURCE_PER_CHIP=2, wait_for_tpu_vfio_ready probes only
    TPU_VISIBLE_DEVICES so a live sibling VF on the same chip does not stall it."""
    monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    monkeypatch.setenv(tpu.TPU_VISIBLE_CHIPS_ENV_VAR, "2")
    monkeypatch.setenv(tpu.TPU_VISIBLE_DEVICES_ENV_VAR, "5")  # /dev/vfio/2 only
    opened_paths = []

    def fake_os_open(path, flags):
        opened_paths.append(path)
        if path != "/dev/vfio/2":
            raise AssertionError(f"must not probe sibling VFIO group {path}")
        return 42

    with (
        patch("os.open", side_effect=fake_os_open),
        patch("os.close"),
    ):
        tpu.wait_for_tpu_vfio_ready(timeout_s=1.0)

    assert opened_paths == ["/dev/vfio/2"]


def test_get_current_process_tpu_vfio_devices_missing_vfio():
    """TPU v4 (/dev/accel*) hosts without /dev/vfio return []."""
    with patch("os.listdir", side_effect=FileNotFoundError("/dev/vfio")):
        assert tpu.get_current_process_tpu_vfio_devices() == []


@pytest.mark.parametrize("env_val", ["", "invalid"])
def test_get_current_process_tpu_vfio_devices_no_devices_ignores_invalid_resource_per_chip(
    monkeypatch, env_val
):
    """Hosts without TPU VFIO devices return [] without reading RAY_TPU_RESOURCE_PER_CHIP."""
    monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, env_val)
    with patch("os.listdir", side_effect=FileNotFoundError("/dev/vfio")):
        assert tpu.get_current_process_tpu_vfio_devices() == []


def test_wait_for_tpu_vfio_ready_polls_busy_and_closes_fds(vfio_sysfs, monkeypatch):
    """Polls only worker-assigned VFIO groups on EBUSY, ignores non-EBUSY, and closes fds."""
    monkeypatch.setenv("TPU_VISIBLE_CHIPS", "2")  # Chip 2 -> /dev/vfio/6, /dev/vfio/2
    ebusy_remaining = {"/dev/vfio/2": 2}
    opened_paths = []
    closed_fds = []

    def fake_os_open(path, flags):
        opened_paths.append(path)
        if path not in ("/dev/vfio/6", "/dev/vfio/2"):
            raise AssertionError(f"must not probe peer VFIO group {path}")
        if path == "/dev/vfio/6":
            raise PermissionError(errno.EACCES, "Permission denied")
        if ebusy_remaining.get(path, 0) > 0:
            ebusy_remaining[path] -= 1
            raise OSError(errno.EBUSY, "Device or resource busy")
        return 99

    sleep_calls = []
    with (
        patch("os.open", side_effect=fake_os_open),
        patch("os.close", side_effect=closed_fds.append),
        patch.object(tpu.time, "sleep", side_effect=sleep_calls.append),
    ):
        assert tpu.wait_for_tpu_vfio_ready(timeout_s=5.0) == []

    assert opened_paths == [
        "/dev/vfio/6",
        "/dev/vfio/2",
        "/dev/vfio/2",
        "/dev/vfio/2",
    ]
    assert closed_fds == [99]
    assert len(sleep_calls) == 2


def test_wait_for_tpu_vfio_ready_timeout_warns(vfio_sysfs, propagate_logs, caplog):
    """Logs a warning and returns still-busy paths when EBUSY persists past timeout_s."""
    clock = [100.0]

    with (
        patch("os.open", side_effect=OSError(errno.EBUSY, "Device or resource busy")),
        patch.object(tpu.time, "monotonic", side_effect=lambda: clock[0]),
        patch.object(
            tpu.time,
            "sleep",
            side_effect=lambda dt: clock.__setitem__(0, clock[0] + dt),
        ),
    ):
        still_busy = tpu.wait_for_tpu_vfio_ready(timeout_s=0.12, visible_devices="5")

    assert still_busy == ["/dev/vfio/2"]
    assert (
        "Timed out after 0.12s waiting for TPU VFIO devices to be released: ['/dev/vfio/2']."
        in caplog.text
    )


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(FileNotFoundError(), id="missing"),
        pytest.param(PermissionError(13, "Permission denied"), id="permission"),
        pytest.param(OSError(5, "Input/output error"), id="eio"),
    ],
)
@patch("glob.glob")
@patch("os.listdir")
def test_autodetect_num_tpus_without_devices(mock_list, mock_glob, error):
    mock_glob.return_value = []

    def fake_listdir(path):
        if path == "/dev/vfio":
            raise error
        raise AssertionError(f"unexpected listdir: {path}")

    mock_list.side_effect = fake_listdir
    TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
    assert TPUAcceleratorManager.get_current_node_num_accelerators() == 0


@pytest.mark.parametrize(
    "accelerator_type_version_tuple",
    [
        ("gce", "v2-8", "TPU-V2"),
        ("gce", "v2-32", "TPU-V2"),
        ("gce", "v3-8", "TPU-V3"),
        ("gce", "v3-128", "TPU-V3"),
        ("gce", "v4-8", "TPU-V4"),
        ("gce", "v4-2048", "TPU-V4"),
        ("gce", "v5p-8", "TPU-V5P"),
        ("gce", "v5litepod-8", "TPU-V5LITEPOD"),
        ("gce", "v6e-8", "TPU-V6E"),
        ("gke", "v2-8", "TPU-V2"),
        ("gke", "v2-32", "TPU-V2"),
        ("gke", "v3-8", "TPU-V3"),
        ("gke", "v3-128", "TPU-V3"),
        ("gke", "v4-8", "TPU-V4"),
        ("gke", "v4-2048", "TPU-V4"),
        ("gke", "v5p-8", "TPU-V5P"),
        ("gke", "v5litepod-8", "TPU-V5LITEPOD"),
        ("gke", "v6e-8", "TPU-V6E"),
        ("gke", "tpu7x-16", "TPU-V7X"),
    ],
)
@patch("requests.get")
@patch("os.getenv")
def test_autodetect_tpu_accelerator_type(
    mock_os, mock_request, accelerator_type_version_tuple
):
    gce_or_gke, accelerator_type, expected_version = accelerator_type_version_tuple
    if gce_or_gke == "gce":
        mock_response = mock.MagicMock()
        mock_response.status_code = 200
        mock_response.text = accelerator_type
        mock_request.return_value = mock_response
        mock_os.return_value = None
    else:
        mock_os.return_value = accelerator_type
    assert TPUAcceleratorManager.get_current_node_accelerator_type() == expected_version


@pytest.mark.parametrize(
    "test_case",
    [
        ("gce", "0", 0),
        ("gke", "0", 0),
    ],
)
@patch("requests.get")
@patch("os.getenv")
def test_get_current_node_tpu_worker_id(mock_os, mock_request, test_case):
    gce_or_gke, worker_id, expected_value = test_case
    if gce_or_gke == "gce":
        mock_response = mock.MagicMock()
        mock_response.status_code = 200
        mock_response.text = worker_id
        mock_request.return_value = mock_response
        mock_os.return_value = None
    else:
        mock_os.return_value = worker_id
    assert TPUAcceleratorManager.get_current_node_tpu_worker_id() == expected_value


@pytest.mark.parametrize(
    "test_case",
    [
        ("gce", "my-tpu"),
        ("gke", "my-tpu"),
    ],
)
@patch("requests.get")
@patch("os.getenv")
def test_get_tpu_unique_id(mock_os, mock_request, test_case):
    gce_or_gke, worker_id = test_case
    if gce_or_gke == "gce":
        mock_response = mock.MagicMock()
        mock_response.status_code = 200
        mock_response.text = worker_id
        mock_request.return_value = mock_response
        mock_os.return_value = None
    else:
        mock_os.return_value = worker_id
    assert TPUAcceleratorManager.get_current_node_tpu_name() == worker_id


@pytest.mark.parametrize(
    "test_case",
    [
        ("gce", "not-a-valid-version"),
        ("gce", "vNOTVALID-8"),
        ("gce", "230498230948230948"),
        # From issue #39913
        ("gce", ""),
        ("gke", "not-a-valid-version"),
        ("gke", "vNOTVALID-8"),
        ("gke", "230498230948230948"),
    ],
)
@patch("requests.get")
@patch("os.getenv")
def test_autodetect_invalid_type(mock_os, mock_request, test_case):
    gce_or_gke, accelerator_type = test_case
    if gce_or_gke == "gce":
        mock_response = mock.MagicMock()
        mock_response.status_code = 200
        mock_response.text = accelerator_type
        mock_request.return_value = mock_response
        mock_os.return_value = None
    else:
        mock_os.return_value = accelerator_type
    assert TPUAcceleratorManager.get_current_node_accelerator_type() is None


def test_autodetect_tpu_accelerator_type_fails_gracefully():
    with patch("requests.get") as mock_get:
        mock_get.side_effect = requests.exceptions.RequestException
        assert TPUAcceleratorManager.get_current_node_accelerator_type() is None


@pytest.mark.parametrize(
    "test_config",
    [
        (1, False),
        (0.5, True),
        (3, True),
    ],
)
def test_validate_resource_request_quantity(test_config):
    num_tpus, expect_error = test_config

    if expect_error:
        assert (
            TPUAcceleratorManager.validate_resource_request_quantity(num_tpus)[0]
            is False
        )
        assert (
            TPUAcceleratorManager.validate_resource_request_quantity(num_tpus)[1]
            is not None
        )
    else:
        assert (
            TPUAcceleratorManager.validate_resource_request_quantity(num_tpus)[0]
            is True
        )
        assert (
            TPUAcceleratorManager.validate_resource_request_quantity(num_tpus)[1]
            is None
        )


@pytest.mark.parametrize(
    "test_case",
    [
        (4, ["0"]),
        (4, ["0", "1"]),
        (4, ["0", "1", "2", "3"]),
        (8, ["0", "1", "2", "3", "4", "5", "6", "7"]),
    ],
)
@patch("glob.glob")
def test_set_tpu_visible_ids_and_bounds(mock_glob, test_case):
    num_devices, tpu_chips = test_case
    mock_glob.return_value = ["/dev/accel" + str(x) for x in range(num_devices)]
    with patch.dict("os.environ", {}, clear=True):
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        TPUAcceleratorManager.set_current_process_visible_accelerator_ids(tpu_chips)
        if len(tpu_chips) == 1:
            assert (
                os.environ[tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR]
                == tpu.TPU_CHIPS_PER_HOST_BOUNDS_1_CHIP_CONFIG
            )
            assert os.environ[tpu.TPU_HOST_BOUNDS_ENV_VAR] == tpu.TPU_SINGLE_HOST_BOUNDS
            assert os.environ[tpu.TPU_VISIBLE_CHIPS_ENV_VAR] == ",".join(tpu_chips)
            assert os.environ[tpu.TPU_VISIBLE_DEVICES_ENV_VAR] == ",".join(tpu_chips)
        elif len(tpu_chips) == 2:
            assert (
                os.environ[tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR]
                == tpu.TPU_CHIPS_PER_HOST_BOUNDS_2_CHIP_CONFIG
            )
            assert os.environ[tpu.TPU_HOST_BOUNDS_ENV_VAR] == tpu.TPU_SINGLE_HOST_BOUNDS
            assert os.environ[tpu.TPU_VISIBLE_CHIPS_ENV_VAR] == ",".join(tpu_chips)
            assert os.environ[tpu.TPU_VISIBLE_DEVICES_ENV_VAR] == ",".join(tpu_chips)
        elif len(tpu_chips) == 4:
            # Check that nothing is set, let the ML framework use the defaults.
            assert os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR, None) is None
            assert os.environ.get(tpu.TPU_SINGLE_HOST_BOUNDS, None) is None
            assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR, None) is None
            assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR, None) is None
        else:  # len(tpu_chips) == 8
            assert os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR, None) is None
            assert os.environ.get(tpu.TPU_SINGLE_HOST_BOUNDS, None) is None
            assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR, None) is None
            assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR, None) is None


@pytest.mark.parametrize(
    "device_ids, expected_chips, expected_devices, expected_bounds",
    [
        # 2 logical devices (even passed out of order), both on physical chip 0.
        (["1", "0"], "0", "0,1", tpu.TPU_CHIPS_PER_HOST_BOUNDS_1_CHIP_CONFIG),
        # 4 logical devices spanning physical chips 0 and 1.
        (
            ["0", "1", "2", "3"],
            "0,1",
            "0,1,2,3",
            tpu.TPU_CHIPS_PER_HOST_BOUNDS_2_CHIP_CONFIG,
        ),
        # The other half of the node maps onto the other half of the chips.
        (
            ["4", "5", "6", "7"],
            "2,3",
            "4,5,6,7",
            tpu.TPU_CHIPS_PER_HOST_BOUNDS_2_CHIP_CONFIG,
        ),
        # Every device on the node: let the ML framework use the defaults.
        ([str(i) for i in range(8)], None, None, None),
    ],
)
@patch("glob.glob")
def test_set_tpu_visible_ids_and_bounds_dual_device(
    mock_glob, device_ids, expected_chips, expected_devices, expected_bounds
):
    """Dual-device chips (v7x) expose 2 logical devices per physical chip, so the
    device IDs Ray assigns are collapsed onto chips for TPU_VISIBLE_CHIPS while
    remaining uncollapsed in TPU_VISIBLE_DEVICES.
    """
    # 4 physical chips, enumerated by the driver as 8 logical devices.
    mock_glob.return_value = ["/dev/accel" + str(x) for x in range(8)]
    with patch.dict(
        "os.environ", {tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR: "2"}, clear=True
    ):
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        TPUAcceleratorManager.set_current_process_visible_accelerator_ids(device_ids)
        assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR) == expected_chips
        assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR) == expected_devices
        assert os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR) == expected_bounds


@patch("glob.glob")
def test_set_tpu_visible_ids_sub_chip_allocation(mock_glob):
    """A sub-chip allocation masks TPU_VISIBLE_CHIPS to the physical chip while
    preserving the exact logical device ID in TPU_VISIBLE_DEVICES.
    """
    mock_glob.return_value = ["/dev/accel" + str(x) for x in range(8)]
    for device_id in ("0", "1"):
        with patch.dict(
            "os.environ", {tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR: "2"}, clear=True
        ):
            TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
            TPUAcceleratorManager.set_current_process_visible_accelerator_ids(
                [device_id]
            )
            assert os.environ[tpu.TPU_VISIBLE_CHIPS_ENV_VAR] == "0"
            assert os.environ[tpu.TPU_VISIBLE_DEVICES_ENV_VAR] == device_id
            assert (
                os.environ[tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR]
                == tpu.TPU_CHIPS_PER_HOST_BOUNDS_1_CHIP_CONFIG
            )


@pytest.mark.parametrize(
    "num_devices, tpu_chips, initial_env, expected_visible_chips, expected_chip_bounds, expected_host_bounds",
    [
        # 4-chip full-node allocation preserves explicit collective/subslice bounds.
        (
            4,
            ["0", "1", "2", "3"],
            {
                tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR: "2,2,1",
                tpu.TPU_HOST_BOUNDS_ENV_VAR: "1,2,2",
            },
            None,
            "2,2,1",
            "1,2,2",
        ),
        # 1-chip node (e.g. v6e-1) full-node allocation preserves "1,1,1" defaults.
        (
            1,
            ["0"],
            {
                tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR: "1,1,1",
                tpu.TPU_HOST_BOUNDS_ENV_VAR: "1,1,1",
            },
            None,
            "1,1,1",
            "1,1,1",
        ),
        # 2-chip node (e.g. ct6e-standard-2t) full-node allocation preserves "1,2,1" defaults.
        (
            2,
            ["0", "1"],
            {
                tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR: "1,2,1",
                tpu.TPU_HOST_BOUNDS_ENV_VAR: "1,1,1",
            },
            None,
            "1,2,1",
            "1,1,1",
        ),
        # Standalone 1-chip task on a 4-chip multi-host container overrides
        # container-level 4-chip/multi-host defaults to single-host 1-chip bounds.
        (
            4,
            ["0"],
            {
                tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR: "2,2,1",
                tpu.TPU_HOST_BOUNDS_ENV_VAR: "1,1,4",
            },
            "0",
            "1,1,1",
            "1,1,1",
        ),
        # Standalone 2-chip task on a 4-chip multi-host container overrides
        # container bounds to single-host 2-chip bounds.
        (
            4,
            ["2", "3"],
            {
                tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR: "2,2,1",
                tpu.TPU_HOST_BOUNDS_ENV_VAR: "2,2,1",
            },
            "2,3",
            "1,2,1",
            "1,1,1",
        ),
        # 1-chip-per-worker collective (e.g. TorchTPU / verl without NOSET=1) where
        # TPU_CHIPS_PER_HOST_BOUNDS already matches "1,1,1" sets TPU_VISIBLE_CHIPS
        # while preserving the multi-worker TPU_HOST_BOUNDS="2,2,1".
        (
            4,
            ["2"],
            {
                tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR: "1,1,1",
                tpu.TPU_HOST_BOUNDS_ENV_VAR: "2,2,1",
            },
            "2",
            "1,1,1",
            "2,2,1",
        ),
        # Framework-managed worker with NOSET=1 (e.g. verl PlatformTPU) leaves all
        # caller-supplied TPU visibility and bounds env vars untouched.
        (
            4,
            ["3"],
            {
                tpu.NOSET_TPU_VISIBLE_CHIPS_ENV_VAR: "1",
                tpu.TPU_VISIBLE_CHIPS_ENV_VAR: "3",
                tpu.TPU_VISIBLE_DEVICES_ENV_VAR: "3",
                tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR: "1,1,1",
                tpu.TPU_HOST_BOUNDS_ENV_VAR: "4,4,1",
            },
            "3",
            "1,1,1",
            "4,4,1",
        ),
    ],
)
@patch("glob.glob")
def test_set_tpu_visible_ids_preserves_explicit_bounds(
    mock_glob,
    num_devices,
    tpu_chips,
    initial_env,
    expected_visible_chips,
    expected_chip_bounds,
    expected_host_bounds,
):
    """Verify TPU bounds handling across full-node, sub-host, and NOSET=1 tasks."""
    mock_glob.return_value = ["/dev/accel" + str(x) for x in range(num_devices)]
    with patch.dict("os.environ", initial_env, clear=True):
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        TPUAcceleratorManager.set_current_process_visible_accelerator_ids(tpu_chips)
        assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR) == expected_visible_chips
        assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR) == expected_visible_chips
        assert (
            os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR)
            == expected_chip_bounds
        )
        assert os.environ.get(tpu.TPU_HOST_BOUNDS_ENV_VAR) == expected_host_bounds


@pytest.mark.parametrize(
    "num_devices, expected_visible_chips",
    [
        (4, None),
        (8, "0,1,2,3"),
    ],
)
@patch("glob.glob")
def test_set_tpu_visible_ids_reused_worker_bounds_cleanup(
    mock_glob, num_devices, expected_visible_chips
):
    """Reusing a worker on a >2-chip node (1-chip -> 2-chip -> 4-chip) clears stale sub-host bounds."""
    mock_glob.return_value = ["/dev/accel" + str(x) for x in range(num_devices)]
    TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
    with patch.dict("os.environ", {}, clear=True):
        TPUAcceleratorManager.set_current_process_visible_accelerator_ids(["0"])
        assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR) == "0"
        assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR) == "0"
        assert os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR) == "1,1,1"
        assert os.environ.get(tpu.TPU_HOST_BOUNDS_ENV_VAR) == "1,1,1"

        TPUAcceleratorManager.set_current_process_visible_accelerator_ids(["0", "1"])
        assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR) == "0,1"
        assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR) == "0,1"
        assert os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR) == "1,2,1"
        assert os.environ.get(tpu.TPU_HOST_BOUNDS_ENV_VAR) == "1,1,1"

        TPUAcceleratorManager.set_current_process_visible_accelerator_ids(
            ["0", "1", "2", "3"]
        )
        assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR) == expected_visible_chips
        assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR) == expected_visible_chips
        assert os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR) is None
        assert os.environ.get(tpu.TPU_HOST_BOUNDS_ENV_VAR) is None

        TPUAcceleratorManager.set_current_process_visible_accelerator_ids(["0"])
        assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR) == "0"
        assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR) == "0"
        assert os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR) == "1,1,1"
        assert os.environ.get(tpu.TPU_HOST_BOUNDS_ENV_VAR) == "1,1,1"

        TPUAcceleratorManager.set_current_process_visible_accelerator_ids([])
        assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR) == ""
        assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR) == ""
        assert os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR) is None
        assert os.environ.get(tpu.TPU_HOST_BOUNDS_ENV_VAR) is None

        TPUAcceleratorManager.set_current_process_visible_accelerator_ids(
            ["0", "1", "2", "3"]
        )
        assert os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR) == expected_visible_chips
        assert os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR) == expected_visible_chips
        assert os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR) is None
        assert os.environ.get(tpu.TPU_HOST_BOUNDS_ENV_VAR) is None


def test_tpu_worker_visible_devices_and_chips(shutdown_only):
    """Verify real Ray workers set both TPU_VISIBLE_DEVICES and TPU_VISIBLE_CHIPS,
    and preserve caller-supplied env vars when NOSET=1."""
    ray.init(num_cpus=8, resources={"TPU": 8})

    @ray.remote(num_cpus=0.5, resources={"TPU": 1})
    class TPUWorker:
        def get_tpu_state(self):
            return {
                "accelerator_ids": ray.get_runtime_context().get_accelerator_ids()[
                    "TPU"
                ],
                "visible_chips": os.environ.get(tpu.TPU_VISIBLE_CHIPS_ENV_VAR),
                "visible_devices": os.environ.get(tpu.TPU_VISIBLE_DEVICES_ENV_VAR),
                "chip_bounds": os.environ.get(tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR),
                "host_bounds": os.environ.get(tpu.TPU_HOST_BOUNDS_ENV_VAR),
            }

    # 1. Default Ray-managed worker env vars with RAY_TPU_RESOURCE_PER_CHIP=2:
    #    8 workers each get 1 logical device (0..7) and 1 physical chip (0..3).
    managed_workers = [
        TPUWorker.options(
            runtime_env={"env_vars": {tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR: "2"}}
        ).remote()
        for _ in range(8)
    ]
    managed_states = ray.get([w.get_tpu_state.remote() for w in managed_workers])
    assert sorted(s["visible_devices"] for s in managed_states) == [
        str(i) for i in range(8)
    ]
    assert sorted(s["visible_chips"] for s in managed_states) == [
        "0",
        "0",
        "1",
        "1",
        "2",
        "2",
        "3",
        "3",
    ]
    for s in managed_states:
        dev_id = int(s["accelerator_ids"][0])
        assert s["visible_devices"] == str(dev_id)
        assert s["visible_chips"] == str(dev_id // 2)
        assert s["chip_bounds"] == "1,1,1"
        assert s["host_bounds"] == "1,1,1"
    for w in managed_workers:
        ray.kill(w)

    # 2. Framework-managed workers with NOSET=1 preserve per-actor TPU env vars.
    for resource_per_chip, host_bounds in [(1, "2,2,1"), (2, "2,2,4")]:
        workers = [
            TPUWorker.options(
                runtime_env={
                    "env_vars": {
                        tpu.NOSET_TPU_VISIBLE_CHIPS_ENV_VAR: "1",
                        tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR: str(resource_per_chip),
                        tpu.TPU_VISIBLE_CHIPS_ENV_VAR: str(i),
                        tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR: "1,1,1",
                        tpu.TPU_HOST_BOUNDS_ENV_VAR: host_bounds,
                    }
                }
            ).remote()
            for i in range(4)
        ]
        for i, state in enumerate(ray.get([w.get_tpu_state.remote() for w in workers])):
            assert int(state["accelerator_ids"][0]) // resource_per_chip == i
            assert state["visible_chips"] == str(i)
            assert state["visible_devices"] is None
            assert state["chip_bounds"] == "1,1,1"
            assert state["host_bounds"] == host_bounds
        for w in workers:
            ray.kill(w)


def test_tpu_task_env_restored_on_reused_worker(shutdown_only):
    """A reused worker restores every TPU env var a normal task changed, not just
    TPU_VISIBLE_CHIPS, so the next task sees the container's original values
    (for example the chip/host bounds the GKE device plugin injects).
    """
    ray.init(num_cpus=1, resources={"TPU": 4})
    tracked_env_vars = (
        tpu.TPU_VISIBLE_CHIPS_ENV_VAR,
        tpu.TPU_VISIBLE_DEVICES_ENV_VAR,
        tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR,
        tpu.TPU_HOST_BOUNDS_ENV_VAR,
    )
    container_env = {
        tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR: "2,2,1",
        tpu.TPU_HOST_BOUNDS_ENV_VAR: "2,2,1",
    }

    def snapshot_env():
        return {
            "pid": os.getpid(),
            **{var: os.environ.get(var) for var in tracked_env_vars},
        }

    tpu_task = ray.remote(
        resources={"TPU": 1}, runtime_env={"env_vars": container_env}
    )(snapshot_env)
    cpu_task = ray.remote(runtime_env={"env_vars": container_env})(snapshot_env)

    tpu_env = ray.get(tpu_task.remote())
    assert tpu_env[tpu.TPU_VISIBLE_CHIPS_ENV_VAR] in {"0", "1", "2", "3"}
    assert (
        tpu_env[tpu.TPU_VISIBLE_DEVICES_ENV_VAR]
        == tpu_env[tpu.TPU_VISIBLE_CHIPS_ENV_VAR]
    )
    assert tpu_env[tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR] == "1,1,1"
    assert tpu_env[tpu.TPU_HOST_BOUNDS_ENV_VAR] == "1,1,1"

    # Idle workers are reused most-recently-released first, so the CPU task
    # normally lands on the TPU task's process; retry in case it does not.
    for _ in range(10):
        cpu_env = ray.get(cpu_task.remote())
        if cpu_env["pid"] == tpu_env["pid"]:
            break
    else:
        pytest.fail("CPU task never reused the TPU task's worker process.")
    assert cpu_env[tpu.TPU_VISIBLE_CHIPS_ENV_VAR] is None
    assert cpu_env[tpu.TPU_VISIBLE_DEVICES_ENV_VAR] is None
    assert cpu_env[tpu.TPU_CHIPS_PER_HOST_BOUNDS_ENV_VAR] == "2,2,1"
    assert cpu_env[tpu.TPU_HOST_BOUNDS_ENV_VAR] == "2,2,1"


def test_get_current_process_visible_accelerator_ids(monkeypatch):
    """Test get_current_process_visible_accelerator_ids with default and opt-in settings."""
    monkeypatch.delenv(tpu.TPU_VISIBLE_CHIPS_ENV_VAR, raising=False)
    monkeypatch.delenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    assert TPUAcceleratorManager.get_current_process_visible_accelerator_ids() is None

    monkeypatch.setenv(tpu.TPU_VISIBLE_CHIPS_ENV_VAR, "")
    assert TPUAcceleratorManager.get_current_process_visible_accelerator_ids() == []

    # Default host-level mode: preserves physical chip IDs.
    monkeypatch.setenv(tpu.TPU_VISIBLE_CHIPS_ENV_VAR, "0,1,2,3")
    assert TPUAcceleratorManager.get_current_process_visible_accelerator_ids() == [
        "0",
        "1",
        "2",
        "3",
    ]

    # Opt-in per-device mode: expands physical chips to logical device IDs.
    monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    assert TPUAcceleratorManager.get_current_process_visible_accelerator_ids() == [
        str(i) for i in range(8)
    ]

    # A trailing comma must not be expanded into a bogus device ID.
    monkeypatch.setenv(tpu.TPU_VISIBLE_CHIPS_ENV_VAR, "0,1,")
    assert TPUAcceleratorManager.get_current_process_visible_accelerator_ids() == [
        str(i) for i in range(4)
    ]


def test_get_tpu_resource_per_chip(monkeypatch):
    """Test get_tpu_resource_per_chip defaults to 1 and respects RAY_TPU_RESOURCE_PER_CHIP."""
    monkeypatch.delenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    assert tpu.get_tpu_resource_per_chip() == 1

    monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "2")
    assert tpu.get_tpu_resource_per_chip() == 2

    for invalid_value in ["0", "-1", "abc"]:
        monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, invalid_value)
        with pytest.raises(
            ValueError, match="RAY_TPU_RESOURCE_PER_CHIP must be a positive integer"
        ):
            tpu.get_tpu_resource_per_chip()


@pytest.mark.parametrize(
    "pod_type, expected_workers",
    [
        ("tpu7x-8", 1),
        ("tpu7x-16", 2),
        ("tpu7x-32", 4),
    ],
)
def test_get_num_workers_in_current_tpu_pod_v7x_vfio(
    vfio_sysfs, monkeypatch, pod_type, expected_workers
):
    """v7x hosts expose 8 VFIO groups for 4 physical chips; worker and chip counts
    stay consistent across default and RAY_TPU_RESOURCE_PER_CHIP=2 modes.
    """
    monkeypatch.setenv(tpu.GKE_TPU_ACCELERATOR_TYPE_ENV_VAR, pod_type)
    with patch("glob.glob", return_value=[]):
        for env_val, expected_accels in [(None, 4), ("1", 4), ("2", 8)]:
            if env_val is None:
                monkeypatch.delenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
            else:
                monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, env_val)
            TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
            assert (
                TPUAcceleratorManager.get_current_node_num_accelerators()
                == expected_accels
            )
            assert (
                TPUAcceleratorManager.get_num_workers_in_current_tpu_pod()
                == expected_workers
            )
            assert ray.util.tpu.get_num_tpu_chips_on_node() == 4

    # /dev/accel* path also computes the expected worker count after clearing cache.
    with patch("glob.glob", return_value=[f"/dev/accel{i}" for i in range(8)]):
        with patch("os.path.isdir", return_value=False):
            monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, "1")
            TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
            assert (
                TPUAcceleratorManager.get_num_workers_in_current_tpu_pod()
                == expected_workers
            )


def test_get_num_workers_in_current_tpu_pod_non_tpu_returns_none(monkeypatch):
    monkeypatch.delenv(tpu.GKE_TPU_ACCELERATOR_TYPE_ENV_VAR, raising=False)
    with patch.object(tpu, "_get_tpu_metadata", return_value=None):
        assert TPUAcceleratorManager.get_num_workers_in_current_tpu_pod() is None


def test_get_num_workers_in_current_tpu_pod_respects_mock_accelerator_detection(
    vfio_sysfs, monkeypatch
):
    """Cached accelerator count honors mock_accelerator_detection even when VFIO devices exist."""
    with mock_accelerator_detection(TPUAcceleratorManager, num_accelerators=8):
        monkeypatch.setenv(tpu.GKE_TPU_ACCELERATOR_TYPE_ENV_VAR, "v6e-8")
        assert TPUAcceleratorManager.get_num_workers_in_current_tpu_pod() == 1

    with mock_accelerator_detection(TPUAcceleratorManager, num_accelerators=0):
        monkeypatch.setenv(tpu.GKE_TPU_ACCELERATOR_TYPE_ENV_VAR, "tpu7x-16")
        assert TPUAcceleratorManager.get_num_workers_in_current_tpu_pod() is None


@pytest.mark.parametrize(
    "pod_type, expected_workers",
    [
        ("v7x-8", 1),
        ("v7x-16", 2),
    ],
)
def test_get_num_workers_in_current_tpu_pod_subhost_vfio(
    monkeypatch, pod_type, expected_workers
):
    """A 1-chip sub-host VFIO container still computes worker counts using 4-chip hosts."""
    monkeypatch.delenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, raising=False)
    monkeypatch.setenv(tpu.GKE_TPU_ACCELERATOR_TYPE_ENV_VAR, pod_type)
    listdir_map = {
        "/dev/vfio": ["vfio", "4", "5"],
        "/sys/kernel/iommu_groups/4/devices": ["0000:00:03.0"],
        "/sys/kernel/iommu_groups/5/devices": ["0000:00:03.1"],
    }
    with (
        patch("glob.glob", return_value=[]),
        patch("os.listdir", side_effect=lambda p: listdir_map[p]),
        patch("builtins.open", mock.mock_open(read_data="0x1ae0\n")),
    ):
        TPUAcceleratorManager.get_current_node_num_accelerators.cache_clear()
        assert TPUAcceleratorManager.get_current_node_num_accelerators() == 1
        assert ray.util.tpu.get_num_tpu_chips_on_node() == 1
        assert (
            TPUAcceleratorManager.get_num_workers_in_current_tpu_pod()
            == expected_workers
        )


@pytest.mark.parametrize("env_val", ["", "invalid"])
def test_get_num_tpu_chips_on_node_zero_ignores_invalid_resource_per_chip(
    monkeypatch, env_val
):
    """Zero-TPU hosts return 0 from get_num_tpu_chips_on_node without reading RAY_TPU_RESOURCE_PER_CHIP."""
    monkeypatch.setenv(tpu.RAY_TPU_RESOURCE_PER_CHIP_ENV_VAR, env_val)
    with mock_accelerator_detection(TPUAcceleratorManager, num_accelerators=0):
        assert ray.util.tpu.get_num_tpu_chips_on_node() == 0


@pytest.mark.parametrize(
    "accelerator_type, expected",
    [
        ("TPU-V6E", "v6e"),
        ("TPU-V5LITEPOD", "v5litepod"),
        ("tpuv6e-8", "v6e-8"),
        ("tpu7x-16", "v7x-16"),
        ("v4-8", "v4-8"),
        (None, ""),
    ],
)
def test_normalize_tpu_accelerator_type(accelerator_type, expected):
    assert tpu.normalize_tpu_accelerator_type(accelerator_type) == expected


@pytest.mark.parametrize(
    "test_config",
    [
        (0, "v4-16", {"TPU-v4-16-head": 1, "my-tpu": 1}),
        (1, "v4-16", {"my-tpu": 1}),
        (0, "tpu7x-16", {"TPU-v7x-16-head": 1, "my-tpu": 1}),
    ],
)
def test_tpu_pod_detect_and_configure_worker(test_config):
    worker_id, pod_type, expected_value = test_config
    final_resources = {}
    with patch(
        "ray._private.accelerators.tpu.TPUAcceleratorManager.get_current_node_tpu_name",
        return_value="my-tpu",
    ):
        with patch(
            "ray._private.accelerators.tpu.TPUAcceleratorManager.get_current_node_tpu_worker_id",
            return_value=worker_id,
        ):
            with patch.dict(os.environ, {"TPU_ACCELERATOR_TYPE": pod_type}):
                final_resources = (
                    TPUAcceleratorManager.get_current_node_additional_resources()
                )

    assert final_resources == expected_value


@pytest.mark.parametrize(
    "accelerator_type, expected",
    [
        ("v2-8", True),
        ("v3-32", True),
        ("v4-8", True),
        ("v5p-8", True),
        ("v5litepod-8", True),
        ("v6e-8", True),
        ("tpu7x-16", True),
        ("v7x-16", True),
        ("v-8", False),
        ("8", False),
        ("tpu-8", False),
        ("v2", False),
        ("v2-", False),
        ("random-string", False),
    ],
)
def test_is_valid_tpu_accelerator_type(accelerator_type, expected):
    assert (
        TPUAcceleratorManager.is_valid_tpu_accelerator_type(accelerator_type)
        == expected
    )


def test_get_total_chips_from_accelerator_type():
    assert tpu.get_total_chips_from_accelerator_type("v6e-16") == 16
    assert tpu.get_total_chips_from_accelerator_type("v6e-8") == 8
    assert (
        tpu.get_total_chips_from_accelerator_type("v7x-16") == 8
    )  # v7x has 2 cores per chip
    assert tpu.get_total_chips_from_accelerator_type("tpu7x-16") == 8
    assert tpu.get_tpu_cores_per_chip("tpu7x-16") == 2
    assert (
        tpu.get_total_chips_from_accelerator_type("v4-8") == 4
    )  # v4 has 2 cores per chip

    # Test invalid cases
    with pytest.raises(ValueError, match="Accelerator type must include size"):
        tpu.get_total_chips_from_accelerator_type("v6e")

    with pytest.raises(ValueError, match="Invalid accelerator type"):
        tpu.get_total_chips_from_accelerator_type("invalid-8")


def test_get_num_tpu_visible_chips_per_host():
    # v6e multi-host (4 chips per VM)
    assert tpu.get_num_tpu_visible_chips_per_host("v6e-16") == 4
    assert tpu.get_num_tpu_visible_chips_per_host("v6e-32") == 4

    # v6e single-host/sub-host (exact chip count)
    assert tpu.get_num_tpu_visible_chips_per_host("v6e-8") == 8
    assert tpu.get_num_tpu_visible_chips_per_host("v6e-4") == 4
    assert tpu.get_num_tpu_visible_chips_per_host("v6e-1") == 1

    # v5litepod multi-host defaults to 4, single-host is 8 chips
    assert tpu.get_num_tpu_visible_chips_per_host("v5litepod-16") == 4
    assert tpu.get_num_tpu_visible_chips_per_host("v5litepod-8") == 8

    # v5litepod sub-host
    assert tpu.get_num_tpu_visible_chips_per_host("v5litepod-4") == 4
    assert tpu.get_num_tpu_visible_chips_per_host("v5litepod-1") == 1

    # Other TPU generations default to 4
    assert tpu.get_num_tpu_visible_chips_per_host("v4-8") == 4
    assert tpu.get_num_tpu_visible_chips_per_host("v5p-8") == 4
    assert tpu.get_num_tpu_visible_chips_per_host("v7x-16") == 4
    assert tpu.get_num_tpu_visible_chips_per_host("tpu7x-16") == 4


@pytest.mark.parametrize(
    "node_selector, expected_labels, expected_resources",
    [
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v4-podslice",
                "cloud.google.com/gke-tpu-topology": "2x2x2",
            },
            {
                "ray.io/accelerator-type": "TPU-V4",
                "ray.io/tpu-topology": "2x2x2",
                "ray.io/tpu-pod-type": "v4-16",
            },
            {"TPU-v4-16-head": 1},
            id="v4",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v4-podslice",
                "cloud.google.com/gke-tpu-topology": "12x16x16",
            },
            {
                "ray.io/accelerator-type": "TPU-V4",
                "ray.io/tpu-topology": "12x16x16",
                "ray.io/tpu-pod-type": "v4-6144",
            },
            {"TPU-v4-6144-head": 1},
            id="v4-12x16x16",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v5-lite-device",
                "cloud.google.com/gke-tpu-topology": "2x2",
            },
            {
                "ray.io/accelerator-type": "TPU-V5LITEPOD",
                "ray.io/tpu-topology": "2x2",
                "ray.io/tpu-pod-type": "v5litepod-4",
            },
            {"TPU-v5litepod-4-head": 1},
            id="v5e-device",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v5-lite-podslice",
                "cloud.google.com/gke-tpu-topology": "2x4",
            },
            {
                "ray.io/accelerator-type": "TPU-V5LITEPOD",
                "ray.io/tpu-topology": "2x4",
                "ray.io/tpu-pod-type": "v5litepod-8",
            },
            {"TPU-v5litepod-8-head": 1},
            id="v5e-podslice",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
                "cloud.google.com/gke-tpu-topology": "4x4",
            },
            {
                "ray.io/accelerator-type": "TPU-V6E",
                "ray.io/tpu-topology": "4x4",
                "ray.io/tpu-pod-type": "v6e-16",
            },
            {"TPU-v6e-16-head": 1},
            id="v6e",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
                "cloud.google.com/gke-tpu-topology": "16x16",
            },
            {
                "ray.io/accelerator-type": "TPU-V6E",
                "ray.io/tpu-topology": "16x16",
                "ray.io/tpu-pod-type": "v6e-256",
            },
            {"TPU-v6e-256-head": 1},
            id="v6e-16x16",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                "cloud.google.com/gke-tpu-topology": "2x2x2",
            },
            {
                "ray.io/accelerator-type": "TPU-V7X",
                "ray.io/tpu-topology": "2x2x2",
                "ray.io/tpu-pod-type": "v7x-16",
            },
            {"TPU-v7x-16-head": 1},
            id="tpu7x",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                "cloud.google.com/gke-tpu-topology": "1x1x1",
            },
            {
                "ray.io/accelerator-type": "TPU-V7X",
                "ray.io/tpu-topology": "1x1x1",
                "ray.io/tpu-pod-type": "v7x-2",
            },
            {"TPU-v7x-2-head": 1},
            id="tpu7x-1x1x1",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v5p-slice",
                "cloud.google.com/gke-tpu-topology": " 2X2X4 ",
            },
            {
                "ray.io/accelerator-type": "TPU-V5P",
                "ray.io/tpu-topology": "2x2x4",
                "ray.io/tpu-pod-type": "v5p-32",
            },
            {"TPU-v5p-32-head": 1},
            id="v5p-normalized",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
                "cloud.google.com/gke-tpu-topology": "2x2x2",
            },
            None,
            None,
            id="invalid-topology-dims-for-generation",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                "cloud.google.com/gke-tpu-topology": "2x4",
            },
            None,
            None,
            id="invalid-2d-topology-for-3d-generation",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
                "cloud.google.com/gke-tpu-topology": "4x",
            },
            None,
            None,
            id="malformed-topology",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
                "cloud.google.com/gke-tpu-topology": "0x4",
            },
            None,
            None,
            id="zero-dim-topology",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
                "cloud.google.com/gke-tpu-topology": "02x04",
            },
            None,
            None,
            id="leading-zero-topology",
        ),
        pytest.param(
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v6e",
                "cloud.google.com/gke-tpu-topology": "4x4",
            },
            None,
            None,
            id="unrecognized-accelerator",
        ),
        pytest.param(
            {"cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice"},
            None,
            None,
            id="missing-topology",
        ),
        pytest.param(
            {"cloud.google.com/gke-tpu-topology": "2x2x2"},
            None,
            None,
            id="missing-accelerator",
        ),
        pytest.param(
            {"cloud.google.com/gke-accelerator": "nvidia-h100-80gb"},
            None,
            None,
            id="non-tpu",
        ),
    ],
)
def test_get_node_group_accelerator_labels(
    node_selector, expected_labels, expected_resources
):
    resources = {"CPU": 4, "TPU": 4}
    assert (
        TPUAcceleratorManager.get_node_group_accelerator_labels(
            resources, node_selector
        )
        == expected_labels
    )
    assert (
        TPUAcceleratorManager.get_node_group_additional_resources(
            resources, node_selector
        )
        == expected_resources
    )


def test_invalid_topology_warning_logged_once(monkeypatch):
    from ray.util import debug as ray_debug
    from ray.util.debug import reset_log_once

    reset_log_once()
    warnings = []
    errors = []
    monkeypatch.setattr(
        tpu.logger, "warning", lambda msg, *a, **k: warnings.append(msg)
    )
    monkeypatch.setattr(tpu.logger, "error", lambda msg, *a, **k: errors.append(msg))
    resources = {"CPU": 4, "TPU": 4}

    bad_topo = {
        "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
        "cloud.google.com/gke-tpu-topology": "bad-topo",
    }
    assert (
        TPUAcceleratorManager.get_node_group_accelerator_labels(resources, bad_topo)
        is None
    )
    assert (
        TPUAcceleratorManager.get_node_group_additional_resources(resources, bad_topo)
        is None
    )
    assert len(warnings) == 1

    unknown_accel = {
        "cloud.google.com/gke-tpu-accelerator": "tpu-v6e",
        "cloud.google.com/gke-tpu-topology": "4x4",
    }
    assert (
        TPUAcceleratorManager.get_node_group_accelerator_labels(
            resources, unknown_accel
        )
        is None
    )
    assert (
        TPUAcceleratorManager.get_node_group_additional_resources(
            resources, unknown_accel
        )
        is None
    )
    assert len(warnings) == 2

    missing_topo = {"cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice"}
    assert (
        TPUAcceleratorManager.get_node_group_accelerator_labels(resources, missing_topo)
        is None
    )
    assert (
        TPUAcceleratorManager.get_node_group_additional_resources(
            resources, missing_topo
        )
        is None
    )
    assert len(errors) == 1
    assert len(warnings) == 2

    # Distinct group names with identical misconfiguration each log once.
    assert (
        TPUAcceleratorManager.get_node_group_accelerator_labels(
            resources, missing_topo, group_name="group-a"
        )
        is None
    )
    assert (
        TPUAcceleratorManager.get_node_group_additional_resources(
            resources, missing_topo, group_name="group-a"
        )
        is None
    )
    assert (
        TPUAcceleratorManager.get_node_group_accelerator_labels(
            resources, missing_topo, group_name="group-b"
        )
        is None
    )
    assert len(errors) == 3
    assert any("group-a" in msg for msg in errors)
    assert any("group-b" in msg for msg in errors)

    # Unbounded invalid annotation values must not be retained verbatim in _logged.
    huge_ann = {"cloud.google.com/gke-tpu-slice-topology": "bad-" + ("9" * 10000)}
    assert (
        TPUAcceleratorManager.get_node_group_accelerator_labels(
            resources, missing_topo, huge_ann
        )
        is None
    )
    assert len(warnings) == 3
    assert max(len(k) for k in ray_debug._logged) < 100


def test_resolve_gke_tpu_catches_infer_pod_type_value_error(monkeypatch):
    from ray.util.debug import reset_log_once

    reset_log_once()
    warnings = []
    monkeypatch.setattr(
        tpu.logger, "warning", lambda msg, *a, **k: warnings.append(msg)
    )
    monkeypatch.setattr(
        tpu,
        "infer_tpu_pod_type_from_topology",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(ValueError("bad topology")),
    )
    resources = {"CPU": 4, "TPU": 4}
    selector = {
        "cloud.google.com/gke-tpu-accelerator": "tpu7x",
        "cloud.google.com/gke-tpu-topology": "2x2x2",
    }
    assert (
        TPUAcceleratorManager.get_node_group_accelerator_labels(resources, selector)
        is None
    )
    assert (
        TPUAcceleratorManager.get_node_group_additional_resources(resources, selector)
        is None
    )
    assert len(warnings) == 1


def test_base_accelerator_manager_hooks_are_none():
    from ray._private.accelerators.accelerator import AcceleratorManager

    assert AcceleratorManager.get_node_group_accelerator_labels({"GPU": 8}, {}) is None
    assert (
        AcceleratorManager.get_node_group_accelerator_labels({"GPU": 8}, {}, {}) is None
    )
    assert (
        AcceleratorManager.get_node_group_additional_resources({"GPU": 8}, {}) is None
    )
    assert (
        AcceleratorManager.get_node_group_additional_resources({"GPU": 8}, {}, {})
        is None
    )
    assert (
        AcceleratorManager.get_node_group_accelerator_labels(
            {"GPU": 8}, {}, {}, group_name="gpu-group"
        )
        is None
    )
    assert (
        AcceleratorManager.get_node_group_additional_resources(
            {"GPU": 8}, {}, {}, group_name="gpu-group"
        )
        is None
    )
    assert (
        AcceleratorManager.get_node_group_replica_metadata(
            {"GPU": 8}, {}, {}, group_name="gpu-group"
        )
        is None
    )
    assert tpu.GKE_TPU_SLICE_TOPOLOGY_ANNOTATION == (
        "cloud.google.com/gke-tpu-slice-topology"
    )


@pytest.mark.parametrize(
    "gke_accel, selector_topology, slice_annotation, runtime_topology, runtime_accel_env",
    [
        ("tpu-v4-podslice", "2x2x1", None, "2x2x1", "v4-8"),
        ("tpu-v4-podslice", "2x2x2", None, "2x2x2", "v4-16"),
        ("tpu-v4-podslice", "12x16x16", None, "12x16x16", "v4-6144"),
        ("tpu-v5-lite-device", "1x1", None, "1x1", "v5litepod-1"),
        ("tpu-v5-lite-device", "2x4", None, "2x4", "v5litepod-8"),
        ("tpu-v5-lite-podslice", "4x4", None, "4x4", "v5litepod-16"),
        ("tpu-v5p-slice", "2x2x1", None, "2x2x1", "v5p-8"),
        ("tpu-v5p-slice", "2x2x4", None, "2x2x4", "v5p-32"),
        ("tpu-v6e-slice", "2x4", None, "2x4", "v6e-8"),
        ("tpu-v6e-slice", "4x4", None, "4x4", "v6e-16"),
        ("tpu7x", "1x1x1", None, "1x1x1", "tpu7x-2"),
        ("tpu7x", "2x2x2", None, "2x2x2", "tpu7x-16"),
        # Sub-slicing and Dynamic Slicing: GKE's built-in mutating webhook
        # (gke-common-webhooks) reads `gke-tpu-slice-topology` and injects
        # matching `TPU_TOPOLOGY` and `TPU_ACCELERATOR_TYPE` env vars at runtime.
        ("tpu7x", "4x4x4", "2x2x2", "2x2x2", "tpu7x-16"),
        ("tpu7x", None, "2x2x1", "2x2x1", "tpu7x-8"),
        ("tpu-v6e-slice", "4x4", "2x4", "2x4", "v6e-8"),
        ("tpu-v6e-slice", None, "2x2", "2x2", "v6e-4"),
    ],
)
def test_static_tpu_labels_match_runtime_defaults(
    monkeypatch,
    gke_accel,
    selector_topology,
    slice_annotation,
    runtime_topology,
    runtime_accel_env,
):
    from ray._private.resource_and_label_spec import ResourceAndLabelSpec

    monkeypatch.setenv("TPU_ACCELERATOR_TYPE", runtime_accel_env)
    monkeypatch.setenv("TPU_TOPOLOGY", runtime_topology)
    monkeypatch.setenv("TPU_NAME", "test-tpu-slice")
    monkeypatch.setenv("TPU_WORKER_ID", "0")
    monkeypatch.setattr(tpu, "_get_tpu_metadata", lambda key: None)

    selector = {"cloud.google.com/gke-tpu-accelerator": gke_accel}
    if selector_topology is not None:
        selector["cloud.google.com/gke-tpu-topology"] = selector_topology
    annotations = (
        {"cloud.google.com/gke-tpu-slice-topology": slice_annotation}
        if slice_annotation is not None
        else None
    )
    resources = {"CPU": 4, "TPU": 4}
    runtime_labels = ResourceAndLabelSpec._get_default_labels(TPUAcceleratorManager)
    static_labels = TPUAcceleratorManager.get_node_group_accelerator_labels(
        resources, selector, annotations
    )
    assert static_labels == {
        k: v
        for k, v in runtime_labels.items()
        if k
        in (
            "ray.io/accelerator-type",
            "ray.io/tpu-topology",
            "ray.io/tpu-pod-type",
        )
    }

    runtime_additional = TPUAcceleratorManager.get_current_node_additional_resources()
    runtime_head_resources = {
        k: v for k, v in runtime_additional.items() if k.startswith("TPU-")
    }
    static_additional = TPUAcceleratorManager.get_node_group_additional_resources(
        resources, selector, annotations
    )
    assert static_additional == runtime_head_resources

    replica_meta = TPUAcceleratorManager.get_node_group_replica_metadata(
        {**resources, **static_additional}, selector, annotations or {}
    )
    assert replica_meta == {
        "domain_label_key": "ray.io/tpu-slice-name",
        "worker_index_label_key": "ray.io/tpu-worker-id",
        "head_resources": list(runtime_head_resources),
    }


@pytest.mark.parametrize(
    "resources, node_selector, annotations, expected_labels, expected_resources",
    [
        pytest.param(
            {"CPU": 4, "TPU": 8},
            {"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
            {
                "ray.io/accelerator-type": "TPU-V7X",
                "ray.io/tpu-topology": "2x2x2",
                "ray.io/tpu-pod-type": "v7x-16",
            },
            {"TPU-v7x-16-head": 1},
            id="dynamic-slicing-annotation",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 8},
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                "cloud.google.com/gke-tpu-topology": "4x4x4",
            },
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
            {
                "ray.io/accelerator-type": "TPU-V7X",
                "ray.io/tpu-topology": "2x2x2",
                "ray.io/tpu-pod-type": "v7x-16",
            },
            {"TPU-v7x-16-head": 1},
            id="dynamic-slicing-overrides-pool-selector",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 8},
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                "cloud.google.com/gke-tpu-topology": "4x4x4",
            },
            {"cloud.google.com/gke-tpu-slice-topology": "invalid"},
            None,
            None,
            id="invalid-slice-annotation-does-not-fall-back",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 4},
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
                "cloud.google.com/gke-tpu-topology": "2x4",
            },
            {"cloud.google.com/gke-tpu-slice-topology": "  "},
            {
                "ray.io/accelerator-type": "TPU-V6E",
                "ray.io/tpu-topology": "2x4",
                "ray.io/tpu-pod-type": "v6e-8",
            },
            {"TPU-v6e-8-head": 1},
            id="blank-annotation-falls-back-to-selector",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 4},
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                "cloud.google.com/gke-tpu-slice-topology": "2x2x1",
            },
            None,
            None,
            None,
            id="slice-topology-on-node-selector-ignored",
        ),
        pytest.param(
            {"CPU": 4, "GPU": 8},
            {"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
            None,
            None,
            id="non-tpu-resources-skip-labels-and-head-resource",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 0},
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                "cloud.google.com/gke-tpu-topology": "2x2x2",
            },
            None,
            None,
            None,
            id="zero-tpu-resource-skips-labels-and-head-resource",
        ),
        pytest.param(
            {"CPU": 4, "TPU": True},
            {"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
            None,
            None,
            id="boolean-tpu-resource-skips-labels-and-head-resource",
        ),
        pytest.param(
            {"CPU": 4, "TPU": -4},
            {"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
            None,
            None,
            id="negative-tpu-resource-skips",
        ),
        pytest.param(
            {"CPU": 4, "TPU": float("nan")},
            {"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
            None,
            None,
            id="nan-tpu-resource-skips",
        ),
        pytest.param(
            {"CPU": 4, "TPU": float("inf")},
            {"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
            None,
            None,
            id="inf-tpu-resource-skips",
        ),
        pytest.param(
            {"CPU": 4, "TPU": "4"},
            {"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
            None,
            None,
            id="string-tpu-resource-skips",
        ),
        pytest.param(
            None,
            {"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
            None,
            None,
            id="non-dict-resources-skips",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 4},
            ["not-a-dict"],
            {"cloud.google.com/gke-tpu-slice-topology": "2x2x2"},
            None,
            None,
            id="non-dict-node-selector-skips",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 4},
            {
                "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
                "cloud.google.com/gke-tpu-topology": "2x4",
            },
            ["not-a-dict"],
            {
                "ray.io/accelerator-type": "TPU-V6E",
                "ray.io/tpu-topology": "2x4",
                "ray.io/tpu-pod-type": "v6e-8",
            },
            {"TPU-v6e-8-head": 1},
            id="non-dict-annotations-falls-back-to-selector",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 4},
            {"cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice"},
            {"cloud.google.com/gke-tpu-slice-topology": "123456x1"},
            {
                "ray.io/accelerator-type": "TPU-V6E",
                "ray.io/tpu-topology": "123456x1",
                "ray.io/tpu-pod-type": "v6e-123456",
            },
            {"TPU-v6e-123456-head": 1},
            id="max-6-digit-part-boundary-valid",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 4},
            {"cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice"},
            {"cloud.google.com/gke-tpu-slice-topology": "1234567x1"},
            None,
            None,
            id="7-digit-part-rejected",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 4},
            {"cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice"},
            {"cloud.google.com/gke-tpu-slice-topology": "1" * 40 + "x" + "1" * 40},
            None,
            None,
            id="over-63-char-numeric-topology-rejected",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 8},
            {"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
            {"cloud.google.com/gke-tpu-slice-topology": "9" * 4301 + "x2x2"},
            None,
            None,
            id="over-4300-digit-topology-rejected-without-value-error",
        ),
        pytest.param(
            {"CPU": 4, "TPU": 8},
            {"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
            {
                "cloud.google.com/gke-tpu-slice-topology": (
                    "9" * 2000 + "x" + "9" * 2000 + "x" + "9" * 2000
                )
            },
            None,
            None,
            id="product-over-4300-digits-rejected-without-value-error",
        ),
    ],
)
def test_get_node_group_dynamic_slicing_and_additional_resources(
    resources, node_selector, annotations, expected_labels, expected_resources
):
    assert (
        TPUAcceleratorManager.get_node_group_accelerator_labels(
            resources, node_selector, annotations
        )
        == expected_labels
    )
    assert (
        TPUAcceleratorManager.get_node_group_additional_resources(
            resources, node_selector, annotations
        )
        == expected_resources
    )


def test_gke_tpu_generation_topology_dims_uniform_and_complete():
    """Every mapped GKE TPU generation has one uniform topology dimensionality."""
    for gen, topologies in tpu.VALID_TPU_TOPOLOGY.items():
        dim_counts = {len(topology.split("x")) for topology in topologies}
        assert len(dim_counts) == 1, f"{gen} has mixed dimensionalities: {dim_counts}"
    for generation in tpu.GKE_TPU_ACCELERATOR_TO_GENERATION.values():
        assert generation in tpu._GKE_TPU_GENERATION_TOPOLOGY_DIMS


# Subslice topology test helpers


def test_parse_topology_dims():
    """Test topology string parsing."""
    assert tpu._parse_topology_dims("2x4") == (2, 4)
    assert tpu._parse_topology_dims("16x16") == (16, 16)
    assert tpu._parse_topology_dims("2x2x2") == (2, 2, 2)
    assert tpu._parse_topology_dims("4x8x16") == (4, 8, 16)


def test_get_worker_dims_2d():
    """Test worker dimension lookup for 2D topologies."""
    assert tpu._get_worker_dims_for_topology("1x1") == (1, 1)
    assert tpu._get_worker_dims_for_topology("2x2") == (1, 1)
    assert tpu._get_worker_dims_for_topology("2x4") == (1, 2)
    assert tpu._get_worker_dims_for_topology("4x4") == (2, 2)
    assert tpu._get_worker_dims_for_topology("8x16") == (4, 8)
    assert tpu._get_worker_dims_for_topology("16x32") == (8, 16)
    assert tpu._get_worker_dims_for_topology("32x32") == (16, 16)


def test_get_worker_dims_3d():
    """3D worker dims are the chip dims divided by the 2x2x1-chip host shape."""
    assert tpu._get_worker_dims_for_topology("2x2x1") == (1, 1, 1)
    assert tpu._get_worker_dims_for_topology("2x2x2") == (1, 1, 2)
    assert tpu._get_worker_dims_for_topology("4x4x4") == (2, 2, 4)
    assert tpu._get_worker_dims_for_topology("4x4x12") == (2, 2, 12)
    assert tpu._get_worker_dims_for_topology("16x16x24") == (8, 8, 24)
    assert tpu._get_worker_dims_for_topology("16x24x24") == (8, 12, 24)


@pytest.mark.parametrize(
    "topology, match",
    [
        ("1x2", "Unknown 2D topology"),
        ("2x8", "Unknown 2D topology"),
        ("99x99", "Unknown 2D topology"),
        ("3x3x3", "Unknown 3D topology"),
        ("2", "Unsupported topology dimensionality"),
    ],
)
def test_get_worker_dims_unknown(topology, match):
    """Unknown topologies or unsupported dimensionalities raise ValueError."""
    with pytest.raises(ValueError, match=match):
        tpu._get_worker_dims_for_topology(topology)


def test_get_default_chips_per_vm():
    """Test default chips per VM."""
    # v6e single-host: total chips
    assert tpu._get_default_chips_per_vm("2x4", "v6e") == 8
    assert tpu._get_default_chips_per_vm("2x2", "v6e") == 4
    assert tpu._get_default_chips_per_vm("1x1", "v6e") == 1
    # v6e multi-host: 4 chips
    assert tpu._get_default_chips_per_vm("4x8", "v6e") == 4
    # v4/v5p: always 4
    assert tpu._get_default_chips_per_vm("2x2x2", "v4") == 4


@pytest.mark.parametrize(
    "physical_worker_id, parent_topology, subslice_topology, expected_index",
    [
        # 4x4 parent: 2x2 worker grid, x fastest-varying, each worker owning
        # 2x2 chips. Worker (x, y): 0=(0,0), 1=(1,0), 2=(0,1), 3=(1,1).
        # A 2x4 chip subslice is 2 chips in x by 4 in y, i.e. one worker in x
        # and two in y, so it groups workers by their x position.
        (0, "4x4", "1x1", 0),
        (3, "4x4", "1x1", 3),
        (0, "4x4", "2x2", 0),
        (1, "4x4", "2x2", 1),
        (2, "4x4", "2x2", 2),
        (3, "4x4", "2x2", 3),
        (0, "4x4", "2x4", 0),
        (1, "4x4", "2x4", 1),
        (2, "4x4", "2x4", 0),
        (3, "4x4", "2x4", 1),
        # 4x4x4 parent, 16 workers: (x, y, z) host grid (2, 2, 4).
        # Worker 0 -> (0, 0, 0); Worker 8 -> (0, 0, 2).
        (0, "4x4x4", "2x2x1", 0),
        (0, "4x4x4", "2x2x2", 0),
        (8, "4x4x4", "2x2x1", 8),
        (8, "4x4x4", "2x2x2", 4),
    ],
)
def test_get_subslice_index(
    physical_worker_id, parent_topology, subslice_topology, expected_index
):
    """Test subslice index computation for 2D and 3D topologies."""
    assert (
        tpu._get_subslice_index(physical_worker_id, parent_topology, subslice_topology)
        == expected_index
    )


@pytest.mark.parametrize(
    "coords, parent_topology, expected_worker_id",
    [
        # 4x4 v6e — 4 workers in a 2×2 mesh
        ([[0, 0], [0, 1], [1, 0], [1, 1]], "4x4", 0),
        ([[2, 0], [2, 1], [3, 0], [3, 1]], "4x4", 1),
        ([[0, 2], [0, 3], [1, 2], [1, 3]], "4x4", 2),
        ([[2, 2], [2, 3], [3, 2], [3, 3]], "4x4", 3),
        # 2x4 single-host v6e (8 chips on one VM — worker at the origin)
        (
            [[0, 0], [0, 1], [0, 2], [0, 3], [1, 0], [1, 1], [1, 2], [1, 3]],
            "2x4",
            0,
        ),
        # 4x8 (v6e-32): a 2x4 worker grid; the non-square grid checks per-axis
        # block sizes.
        ([[0, 4], [1, 4], [0, 5], [1, 5]], "4x8", 4),
        ([[2, 6], [3, 6], [2, 7], [3, 7]], "4x8", 7),
        # JAX reports [x, y, 0] on 2D generations; z is ignored.
        ([[2, 2, 0], [3, 2, 0], [2, 3, 0], [3, 3, 0]], "4x4", 3),
    ],
)
def test_get_physical_worker_id_2d(coords, parent_topology, expected_worker_id):
    """Test physical worker ID computation from 2D chip coordinates."""
    assert (
        tpu._get_physical_worker_id_from_coords(coords, parent_topology)
        == expected_worker_id
    )


@pytest.mark.parametrize(
    "coords, parent_topology, expected_worker_id",
    [
        # 4x4x4: worker grid (x,y,z)=(2,2,4); each worker owns 2 chips in x,
        # 2 in y, 1 in z. Coords are [x, y, z].
        # Worker 0: x in {0,1}, y in {0,1}, z=0.
        ([[0, 0, 0], [1, 0, 0], [0, 1, 0], [1, 1, 0]], "4x4x4", 0),
        # Worker 1: wx=1 (x in {2,3}, y in {0,1}, z=0).
        ([[2, 0, 0], [3, 0, 0], [2, 1, 0], [3, 1, 0]], "4x4x4", 1),
        # Worker 2: wy=1 (x in {0,1}, y in {2,3}, z=0).
        ([[0, 2, 0], [1, 2, 0], [0, 3, 0], [1, 3, 0]], "4x4x4", 2),
        # Worker 4: wz=1 (x in {0,1}, y in {0,1}, z=1) -> linear = wz*(dy*dx) = 1*(2*2) = 4.
        ([[0, 0, 1], [1, 0, 1], [0, 1, 1], [1, 1, 1]], "4x4x4", 4),
        # Worker 8: wz=2 (z=2) -> linear = wz*(dy*dx) = 2*(2*2) = 8.
        ([[0, 0, 2], [1, 0, 2], [0, 1, 2], [1, 1, 2]], "4x4x4", 8),
        # 2x2x4 (tpu7x-16): a 1x1x4 worker grid, so worker ID equals z.
        ([[0, 0, 2], [1, 0, 2], [0, 1, 2], [1, 1, 2]], "2x2x4", 2),
    ],
)
def test_get_physical_worker_id_3d(coords, parent_topology, expected_worker_id):
    """Test physical worker ID computation from 3D chip coordinates."""
    assert (
        tpu._get_physical_worker_id_from_coords(coords, parent_topology)
        == expected_worker_id
    )


@pytest.mark.parametrize(
    "coords, parent_topology",
    [
        # 2D: x coordinate far outside the 4x4 chip grid → wx out of bounds.
        ([[99, 0], [99, 1]], "4x4"),
        # 2D: negative coordinate → wx out of bounds.
        ([[-2, 0], [-1, 0]], "4x4"),
        # 3D: z coordinate outside the 4x4x4 grid → wz out of bounds.
        ([[0, 0, 99], [1, 0, 99]], "4x4x4"),
    ],
)
def test_get_physical_worker_id_out_of_bounds(coords, parent_topology):
    """Chip coordinates that map outside the worker grid raise ValueError in
    both 2D and 3D, rather than silently producing an incorrect worker ID.
    """
    with pytest.raises(ValueError, match="out of bounds"):
        tpu._get_physical_worker_id_from_coords(coords, parent_topology)


def test_query_local_tpu_chip_coordinates(monkeypatch):
    """Returns one coordinate list per local JAX TPU device, configures
    and restores LIBTPU_INIT_ARGS, and waits for VFIO."""
    monkeypatch.setenv("TPU_WORKER_HOSTNAMES", "10.0.0.1,10.0.0.2,10.0.0.3,10.0.0.4")
    monkeypatch.delenv("LIBTPU_INIT_ARGS", raising=False)
    monkeypatch.delenv("TLS_CERT_FILE", raising=False)
    devices = [mock.MagicMock(coords=(2, 0, 0)), mock.MagicMock(coords=(3, 0, 0))]
    observed_init_args = []

    def _fake_local_devices(backend):
        observed_init_args.append(os.environ.get("LIBTPU_INIT_ARGS"))
        return devices

    monkeypatch.setitem(
        sys.modules, "jax", mock.MagicMock(local_devices=_fake_local_devices)
    )
    with patch.object(tpu, "wait_for_tpu_vfio_ready") as mock_vfio_wait:
        assert tpu._query_local_tpu_chip_coordinates(num_hosts=4) == [
            [2, 0, 0],
            [3, 0, 0],
        ]
        mock_vfio_wait.assert_called_once_with()
    assert observed_init_args == [
        "--slicebuilder_use_insecure_grpc=true "
        "--undefok=slicebuilder_use_insecure_grpc"
    ]
    assert "LIBTPU_INIT_ARGS" not in os.environ


def test_query_local_tpu_chip_coordinates_respects_tls_cert_file(monkeypatch):
    """Skips injecting --slicebuilder_use_insecure_grpc when TLS_CERT_FILE is set."""
    monkeypatch.setenv("TPU_WORKER_HOSTNAMES", "10.0.0.1,10.0.0.2")
    monkeypatch.setenv("TLS_CERT_FILE", "/etc/ssl/tpu.pem")
    monkeypatch.delenv("LIBTPU_INIT_ARGS", raising=False)
    observed_init_args = []

    def _fake_local_devices(backend):
        observed_init_args.append(os.environ.get("LIBTPU_INIT_ARGS"))
        return [mock.MagicMock(coords=(0, 0, 0))]

    monkeypatch.setitem(
        sys.modules, "jax", mock.MagicMock(local_devices=_fake_local_devices)
    )
    with patch.object(tpu, "wait_for_tpu_vfio_ready"):
        assert tpu._query_local_tpu_chip_coordinates(num_hosts=2) == [[0, 0, 0]]
    assert observed_init_args == [None]
    assert "LIBTPU_INIT_ARGS" not in os.environ


def test_query_local_tpu_chip_coordinates_single_host_no_jax_no_vfio(monkeypatch):
    """Single-host slices return [[0, 0, 0]] without importing JAX/libtpu or VFIO."""
    monkeypatch.setitem(sys.modules, "jax", None)
    monkeypatch.setitem(sys.modules, "libtpu", None)
    monkeypatch.setenv(tpu.GKE_TPU_TOPOLOGY_ENV_VAR, "2x2")
    with patch.object(tpu, "wait_for_tpu_vfio_ready") as mock_vfio_wait:
        coords = tpu._query_local_tpu_chip_coordinates(num_hosts=1)
        assert coords == [[0, 0, 0]]
        assert tpu._get_physical_worker_id_from_coords(coords, "2x2") == 0
        mock_vfio_wait.assert_not_called()


@pytest.mark.parametrize(
    "raw_args, expected",
    [
        (
            "",
            "--slicebuilder_use_insecure_grpc=true "
            "--undefok=slicebuilder_use_insecure_grpc",
        ),
        (
            "--xla_tpu_enable_async_collective_fusion=true",
            "--xla_tpu_enable_async_collective_fusion=true "
            "--slicebuilder_use_insecure_grpc=true "
            "--undefok=slicebuilder_use_insecure_grpc",
        ),
        (
            "--undefok=foo,bar",
            "--undefok=foo,bar,slicebuilder_use_insecure_grpc "
            "--slicebuilder_use_insecure_grpc=true",
        ),
        (
            "-undefok=foo",
            "--undefok=foo,slicebuilder_use_insecure_grpc "
            "--slicebuilder_use_insecure_grpc=true",
        ),
        (
            "--undefok=foo --undefok=bar",
            "--undefok=foo --undefok=bar,slicebuilder_use_insecure_grpc "
            "--slicebuilder_use_insecure_grpc=true",
        ),
        (
            "--undefok=slicebuilder_use_insecure_grpc",
            "--undefok=slicebuilder_use_insecure_grpc "
            "--slicebuilder_use_insecure_grpc=true",
        ),
        (
            "--slicebuilder_use_insecure_grpc=false --other=1",
            "--slicebuilder_use_insecure_grpc=false --other=1",
        ),
        (
            "--noslicebuilder_use_insecure_grpc --other=1",
            "--noslicebuilder_use_insecure_grpc --other=1",
        ),
        (
            "--tpu_tls_cert_file=/etc/ssl/cert.pem --other=1",
            "--tpu_tls_cert_file=/etc/ssl/cert.pem --other=1",
        ),
    ],
)
def test_configure_libtpu_slicebuilder_init_args(raw_args, expected):
    """Defaults SliceBuilder to insecure gRPC and merges --undefok unless overridden."""
    assert tpu._configure_libtpu_slicebuilder_init_args(raw_args) == expected


@pytest.mark.parametrize(
    "raw_coords, parent_topology, expected_coords, expected_worker_id",
    [
        ([(2, 0), (3, 0)], "4x4", [[2, 0], [3, 0]], 1),
        ([(0, 0, 1), (1, 0, 1)], "2x2x2", [[0, 0, 1], [1, 0, 1]], 1),
    ],
)
def test_query_local_tpu_chip_coordinates_libtpu_sdk(
    monkeypatch, raw_coords, parent_topology, expected_coords, expected_worker_id
):
    """Queries libtpu.sdk.slice.get_chip_coordinates for 2D/3D coords, configures
    and restores LIBTPU_INIT_ARGS, and waits for VFIO even when topology and
    worker-ID env vars are set."""
    monkeypatch.setenv("TPU_WORKER_HOSTNAMES", "10.0.0.1,10.0.0.2")
    monkeypatch.setenv(tpu.GKE_TPU_TOPOLOGY_ENV_VAR, parent_topology)
    monkeypatch.setenv(tpu.GKE_TPU_WORKER_ID_ENV_VAR, "0")
    monkeypatch.delenv("LIBTPU_INIT_ARGS", raising=False)
    monkeypatch.delenv("TLS_CERT_FILE", raising=False)
    monkeypatch.setitem(sys.modules, "jax", None)

    events = []
    observed_init_args = []

    class _FakeCoord:
        def __init__(self, values):
            self._values = values

        def coordinates(self):
            return self._values

    def _fake_get_chip_coordinates():
        events.append("get_chip_coordinates")
        observed_init_args.append(os.environ.get("LIBTPU_INIT_ARGS"))
        return [_FakeCoord(c) for c in raw_coords]

    fake_slice = mock.MagicMock(get_chip_coordinates=_fake_get_chip_coordinates)
    fake_sdk = mock.MagicMock(slice=fake_slice)
    fake_libtpu = mock.MagicMock(
        sdk=fake_sdk,
        configure_library_path=lambda: events.append("configure_library_path"),
    )
    monkeypatch.setitem(sys.modules, "libtpu", fake_libtpu)
    monkeypatch.setitem(sys.modules, "libtpu.sdk", fake_sdk)

    with patch.object(
        tpu,
        "wait_for_tpu_vfio_ready",
        side_effect=lambda: events.append("wait_vfio"),
    ):
        coords = tpu._query_local_tpu_chip_coordinates(num_hosts=2)

    assert coords == expected_coords
    assert all(type(v) is int for c in coords for v in c)
    assert (
        tpu._get_physical_worker_id_from_coords(coords, parent_topology)
        == expected_worker_id
    )
    assert events == ["configure_library_path", "wait_vfio", "get_chip_coordinates"]
    assert observed_init_args == [
        "--slicebuilder_use_insecure_grpc=true "
        "--undefok=slicebuilder_use_insecure_grpc"
    ]
    assert "LIBTPU_INIT_ARGS" not in os.environ


def test_query_local_tpu_chip_coordinates_libtpu_restores_init_args_on_error(
    monkeypatch,
):
    """Restores pre-existing LIBTPU_INIT_ARGS and wraps RuntimeError from libtpu.sdk."""
    monkeypatch.setenv("TPU_WORKER_HOSTNAMES", "10.0.0.1,10.0.0.2")
    monkeypatch.setenv("LIBTPU_INIT_ARGS", "--custom_flag=1")
    monkeypatch.delenv("TLS_CERT_FILE", raising=False)
    monkeypatch.setitem(sys.modules, "jax", None)

    observed_init_args = []

    def _failing_getter():
        observed_init_args.append(os.environ.get("LIBTPU_INIT_ARGS"))
        raise RuntimeError("slicebuilder boom")

    fake_sdk = mock.MagicMock(
        slice=mock.MagicMock(get_chip_coordinates=_failing_getter)
    )
    fake_libtpu = mock.MagicMock(sdk=fake_sdk)
    monkeypatch.setitem(sys.modules, "libtpu", fake_libtpu)
    monkeypatch.setitem(sys.modules, "libtpu.sdk", fake_sdk)

    with patch.object(tpu, "wait_for_tpu_vfio_ready"):
        with pytest.raises(
            RuntimeError,
            match="Unable to discover TPU chip coordinates via libtpu.sdk",
        ):
            tpu._query_local_tpu_chip_coordinates(num_hosts=2)

    assert observed_init_args == [
        "--custom_flag=1 --slicebuilder_use_insecure_grpc=true "
        "--undefok=slicebuilder_use_insecure_grpc"
    ]
    assert os.environ.get("LIBTPU_INIT_ARGS") == "--custom_flag=1"


@pytest.mark.parametrize(
    "hostnames, jax_module, libtpu_module, match",
    [
        # Without every peer hostname, PJRT/libtpu would report host-local coordinates.
        (
            "10.0.0.1",
            mock.MagicMock(local_devices=lambda backend: []),
            None,
            "requires all worker hostnames",
        ),
        # When neither JAX nor libtpu.sdk is installed, even with topology/worker ID set.
        (
            "10.0.0.1,10.0.0.2,10.0.0.3,10.0.0.4",
            None,
            None,
            "neither JAX nor libtpu.sdk is installed",
        ),
    ],
)
def test_query_local_tpu_chip_coordinates_raises(
    monkeypatch, hostnames, jax_module, libtpu_module, match
):
    """Coordinate discovery raises RuntimeError when peer hostnames are missing
    or neither JAX nor libtpu.sdk is installed."""
    monkeypatch.setenv("TPU_WORKER_HOSTNAMES", hostnames)
    monkeypatch.setenv(tpu.GKE_TPU_TOPOLOGY_ENV_VAR, "4x4")
    monkeypatch.setenv(tpu.GKE_TPU_WORKER_ID_ENV_VAR, "0")
    monkeypatch.setitem(sys.modules, "jax", jax_module)
    monkeypatch.setitem(sys.modules, "libtpu", libtpu_module)
    monkeypatch.setitem(sys.modules, "libtpu.sdk", None)
    with pytest.raises(RuntimeError, match=match):
        tpu._query_local_tpu_chip_coordinates(num_hosts=4)


def test_get_node_group_replica_metadata_non_tpu_and_default_head():
    selector = {
        "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
        "cloud.google.com/gke-tpu-topology": "4x4",
    }
    assert (
        TPUAcceleratorManager.get_node_group_replica_metadata({"CPU": 4}, selector, {})
        is None
    )
    assert TPUAcceleratorManager.get_node_group_replica_metadata(
        {"TPU": 4}, selector, {}
    ) == {
        "domain_label_key": "ray.io/tpu-slice-name",
        "worker_index_label_key": "ray.io/tpu-worker-id",
        "head_resources": ["TPU-v6e-16-head"],
    }


@pytest.mark.parametrize(
    "bad_head",
    [0, -1, True, False, "1", float("nan"), float("inf"), None],
)
def test_get_node_group_replica_metadata_edge_cases(bad_head):
    selector = {
        "cloud.google.com/gke-tpu-accelerator": "tpu-v6e-slice",
        "cloud.google.com/gke-tpu-topology": "4x4",
    }
    assert TPUAcceleratorManager.get_node_group_replica_metadata(
        {"TPU": 4, "TPU-v6e-16-head": bad_head}, selector, {}
    ) == {
        "domain_label_key": "ray.io/tpu-slice-name",
        "worker_index_label_key": "ray.io/tpu-worker-id",
        "head_resources": [],
    }


def _make_tpu_deferred_release_helpers():
    """Return nested helpers so cloudpickle serializes them by value without
    importing the test module on spawned Ray workers."""

    def pid_is_alive(pid: int) -> bool:
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True

    def acquire_exclusive_lock(lock_path: str):
        """Acquire a non-blocking exclusive flock simulating exclusive /dev/vfio/N ownership."""
        import fcntl

        lock_f = open(lock_path, "a+")
        try:
            fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            lock_f.close()
            raise
        return lock_f

    return pid_is_alive, acquire_exclusive_lock


@pytest.mark.skipif(
    sys.platform != "linux", reason="TPU deferred resource release is Linux-only."
)
def test_tpu_actor_exit_defers_release_until_process_exits(shutdown_only, tmp_path):
    """Raylet defers TPU release on actor exit until the worker OS process exits,
    so a replacement actor never races the dying worker's exclusive device lock."""
    import atexit
    import time

    pid_is_alive, acquire_exclusive_lock = _make_tpu_deferred_release_helpers()

    ray.init(
        num_cpus=4,
        resources={"TPU": 1},
        _system_config={"tpu_worker_exit_release_timeout_ms": 5000},
    )
    lock_path = str(tmp_path / "tpu_slot_0.lock")

    @ray.remote(num_cpus=0.5, resources={"TPU": 1})
    class LockingTPUActor:
        def __init__(self, path: str, prev_pid: int = 0):
            self._prev_pid_alive = pid_is_alive(prev_pid) if prev_pid else False
            self._lock_f = acquire_exclusive_lock(path)
            self._pid = os.getpid()
            self._slot = ray.get_runtime_context().get_accelerator_ids()["TPU"][0]

        def info(self):
            return {
                "pid": self._pid,
                "slot": self._slot,
                "prev_pid_alive": self._prev_pid_alive,
            }

        def exit_with_delay(self, delay_s: float):
            lock_f = self._lock_f

            def _hold_lock_on_exit(_f=lock_f):
                time.sleep(delay_s)

            atexit.register(_hold_lock_on_exit)
            ray.actor.exit_actor()

    a1 = LockingTPUActor.remote(lock_path)
    info1 = ray.get(a1.info.remote())

    t0 = time.monotonic()
    exit_ref = a1.exit_with_delay.remote(0.6)
    try:
        ray.get(exit_ref, timeout=10)
    except ray.exceptions.RayActorError:
        pass

    # Immediately schedule replacement with zero sleep.
    a2 = LockingTPUActor.remote(lock_path, prev_pid=info1["pid"])
    info2 = ray.get(a2.info.remote(), timeout=15)
    elapsed = time.monotonic() - t0

    assert info2["pid"] != info1["pid"]
    assert info2["slot"] == info1["slot"]
    assert info2["prev_pid_alive"] is False
    assert elapsed >= 0.5
    ray.kill(a2, no_restart=True)


@pytest.mark.skipif(
    sys.platform != "linux", reason="TPU deferred resource release is Linux-only."
)
def test_tpu_deferred_release_per_slot_isolation(shutdown_only, tmp_path):
    """Deferring a dying actor's TPU slot must not block peer TPU slots on the same host."""
    import atexit
    import time

    pid_is_alive, acquire_exclusive_lock = _make_tpu_deferred_release_helpers()

    ray.init(
        num_cpus=4,
        resources={"TPU": 2},
        _system_config={"tpu_worker_exit_release_timeout_ms": 8000},
    )
    lock_dir = str(tmp_path)

    @ray.remote(num_cpus=0.5, resources={"TPU": 1})
    class SlotActor:
        def __init__(self, directory: str, check_pid: int = 0):
            self._slot = ray.get_runtime_context().get_accelerator_ids()["TPU"][0]
            self._check_pid_alive = pid_is_alive(check_pid) if check_pid else False
            self._lock_f = acquire_exclusive_lock(
                os.path.join(directory, f"slot_{self._slot}.lock")
            )
            self._pid = os.getpid()

        def info(self):
            return {
                "pid": self._pid,
                "slot": self._slot,
                "check_pid_alive": self._check_pid_alive,
            }

        def exit_with_delay(self, delay_s: float):
            lock_f = self._lock_f

            def _hold_lock_on_exit(_f=lock_f):
                time.sleep(delay_s)

            atexit.register(_hold_lock_on_exit)
            ray.actor.exit_actor()

    a1 = SlotActor.remote(lock_dir)
    info1 = ray.get(a1.info.remote())

    exit_ref = a1.exit_with_delay.remote(3.0)
    try:
        ray.get(exit_ref, timeout=10)
    except ray.exceptions.RayActorError:
        pass

    # Peer actor must immediately acquire the other TPU slot without waiting on a1.
    peer = SlotActor.remote(lock_dir, check_pid=info1["pid"])
    peer_info = ray.get(peer.info.remote(), timeout=15)
    assert peer_info["slot"] != info1["slot"]
    assert peer_info["check_pid_alive"] is True

    # Replacement for a1's slot must wait until a1's process exits and releases its lock.
    repl = SlotActor.remote(lock_dir, check_pid=info1["pid"])
    repl_info = ray.get(repl.info.remote(), timeout=15)
    assert repl_info["slot"] == info1["slot"]
    assert repl_info["check_pid_alive"] is False

    ray.kill(peer, no_restart=True)
    ray.kill(repl, no_restart=True)


@pytest.mark.skipif(
    sys.platform != "linux", reason="TPU deferred resource release is Linux-only."
)
def test_tpu_deferred_release_bounded_timeout_and_disable(shutdown_only):
    """tpu_worker_exit_release_timeout_ms bounds wait duration and 0 disables deferral."""
    import atexit
    import signal
    import time

    pid_is_alive, _ = _make_tpu_deferred_release_helpers()

    # 1. Bounded timeout releases TPU before a stuck worker finishes exiting.
    ray.init(
        num_cpus=4,
        resources={"TPU": 1},
        _system_config={"tpu_worker_exit_release_timeout_ms": 500},
    )

    @ray.remote(num_cpus=0.5, resources={"TPU": 1})
    class SlowExitActor:
        def __init__(self, prev_pid: int = 0):
            self._pid = os.getpid()
            self._prev_pid_alive = pid_is_alive(prev_pid) if prev_pid else False

        def info(self):
            return {"pid": self._pid, "prev_pid_alive": self._prev_pid_alive}

        def exit_with_delay(self, delay_s: float):
            atexit.register(lambda: time.sleep(delay_s))
            ray.actor.exit_actor()

    a1 = SlowExitActor.remote()
    pid1 = ray.get(a1.info.remote())["pid"]
    try:
        t0 = time.monotonic()
        try:
            ray.get(a1.exit_with_delay.remote(5.0), timeout=10)
        except ray.exceptions.RayActorError:
            pass
        a2 = SlowExitActor.remote(prev_pid=pid1)
        info2 = ray.get(a2.info.remote(), timeout=10)
        elapsed = time.monotonic() - t0
        assert info2["prev_pid_alive"] is True
        assert 0.35 <= elapsed < 3.5
        ray.kill(a2, no_restart=True)
    finally:
        try:
            os.kill(pid1, signal.SIGKILL)
        except ProcessLookupError:
            pass
        ray.shutdown()

    # 2. Setting timeout to 0 disables deferred release immediately.
    ray.init(
        num_cpus=4,
        resources={"TPU": 1},
        _system_config={"tpu_worker_exit_release_timeout_ms": 0},
    )
    b1 = SlowExitActor.remote()
    pid_b1 = ray.get(b1.info.remote())["pid"]
    try:
        t0 = time.monotonic()
        try:
            ray.get(b1.exit_with_delay.remote(5.0), timeout=10)
        except ray.exceptions.RayActorError:
            pass
        b2 = SlowExitActor.remote(prev_pid=pid_b1)
        info_b2 = ray.get(b2.info.remote(), timeout=10)
        elapsed = time.monotonic() - t0
        assert info_b2["prev_pid_alive"] is True
        assert elapsed < 3.5
        ray.kill(b2, no_restart=True)
    finally:
        try:
            os.kill(pid_b1, signal.SIGKILL)
        except ProcessLookupError:
            pass


@pytest.mark.skipif(
    sys.platform != "linux", reason="TPU deferred resource release is Linux-only."
)
def test_tpu_pg_remove_during_deferred_release(shutdown_only, tmp_path):
    """Removing a placement group while a TPU actor's release is deferred must not
    crash the Raylet and must still hold the node-level TPU until process exit."""
    import atexit
    import time

    from ray.util.placement_group import placement_group, remove_placement_group
    from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy

    pid_is_alive, acquire_exclusive_lock = _make_tpu_deferred_release_helpers()

    ray.init(
        num_cpus=4,
        resources={"TPU": 1},
        _system_config={"tpu_worker_exit_release_timeout_ms": 5000},
    )
    lock_path = str(tmp_path / "pg_tpu_slot_0.lock")

    @ray.remote(num_cpus=0.5, resources={"TPU": 1})
    class PGTPUActor:
        def __init__(self, path: str, prev_pid: int = 0):
            self._prev_pid_alive = pid_is_alive(prev_pid) if prev_pid else False
            self._lock_f = acquire_exclusive_lock(path)
            self._pid = os.getpid()

        def info(self):
            return {"pid": self._pid, "prev_pid_alive": self._prev_pid_alive}

        def exit_with_delay(self, delay_s: float):
            lock_f = self._lock_f

            def _hold_lock_on_exit(_f=lock_f):
                time.sleep(delay_s)

            atexit.register(_hold_lock_on_exit)
            ray.actor.exit_actor()

    pg1 = placement_group([{"TPU": 1, "CPU": 0.5}], strategy="PACK")
    ray.get(pg1.ready(), timeout=15)

    a1 = PGTPUActor.options(
        scheduling_strategy=PlacementGroupSchedulingStrategy(
            placement_group=pg1, placement_group_bundle_index=0
        )
    ).remote(lock_path)
    info1 = ray.get(a1.info.remote())

    # 1. In-place PG reuse: keep pg1 alive and immediately respawn on bundle 0.
    t0 = time.monotonic()
    try:
        ray.get(a1.exit_with_delay.remote(0.6), timeout=10)
    except ray.exceptions.RayActorError:
        pass
    a1_repl = PGTPUActor.options(
        scheduling_strategy=PlacementGroupSchedulingStrategy(
            placement_group=pg1, placement_group_bundle_index=0
        )
    ).remote(lock_path, prev_pid=info1["pid"])
    info1_repl = ray.get(a1_repl.info.remote(), timeout=15)
    assert info1_repl["pid"] != info1["pid"]
    assert info1_repl["prev_pid_alive"] is False
    assert time.monotonic() - t0 >= 0.5

    # 2. PG removal during pending deferred release: must not crash Raylet and
    # must transfer wait onto node-level TPU before pg2 can acquire the slot.
    t1 = time.monotonic()
    try:
        ray.get(a1_repl.exit_with_delay.remote(0.6), timeout=10)
    except ray.exceptions.RayActorError:
        pass
    remove_placement_group(pg1)

    pg2 = placement_group([{"TPU": 1, "CPU": 0.5}], strategy="PACK")
    ray.get(pg2.ready(), timeout=15)
    a2 = PGTPUActor.options(
        scheduling_strategy=PlacementGroupSchedulingStrategy(
            placement_group=pg2, placement_group_bundle_index=0
        )
    ).remote(lock_path, prev_pid=info1_repl["pid"])
    info2 = ray.get(a2.info.remote(), timeout=15)
    elapsed = time.monotonic() - t1

    assert info2["pid"] != info1_repl["pid"]
    assert info2["prev_pid_alive"] is False
    assert elapsed >= 0.5

    ray.kill(a2, no_restart=True)
    remove_placement_group(pg2)


@pytest.mark.skipif(
    sys.platform != "linux", reason="TPU deferred resource release is Linux-only."
)
def test_tpu_wildcard_pg_remove_during_deferred_release(shutdown_only, tmp_path):
    """Removing a 2-bundle PG while wildcard (bundle_index=-1) TPU actors have
    pending deferred releases must flush wildcard TPU_group_<pg_id> entries and
    transfer each slot's wait onto the node-level TPU instances cleanly."""
    import atexit
    import time

    from ray.util.placement_group import placement_group, remove_placement_group
    from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy

    pid_is_alive, acquire_exclusive_lock = _make_tpu_deferred_release_helpers()

    ray.init(
        num_cpus=4,
        resources={"TPU": 2},
        _system_config={"tpu_worker_exit_release_timeout_ms": 5000},
    )
    lock_dir = str(tmp_path)

    @ray.remote(num_cpus=0.5, resources={"TPU": 1})
    class WildcardPGTPUActor:
        def __init__(self, directory: str, prev_pids_by_slot: dict = None):
            self._slot = ray.get_runtime_context().get_accelerator_ids()["TPU"][0]
            prev_pid = (prev_pids_by_slot or {}).get(self._slot, 0)
            self._prev_pid_alive = pid_is_alive(prev_pid) if prev_pid else False
            self._lock_f = acquire_exclusive_lock(
                os.path.join(directory, f"wildcard_slot_{self._slot}.lock")
            )
            self._pid = os.getpid()

        def info(self):
            return {
                "pid": self._pid,
                "slot": self._slot,
                "prev_pid_alive": self._prev_pid_alive,
            }

        def exit_with_delay(self, delay_s: float):
            lock_f = self._lock_f

            def _hold_lock_on_exit(_f=lock_f):
                time.sleep(delay_s)

            atexit.register(_hold_lock_on_exit)
            ray.actor.exit_actor()

    pg1 = placement_group([{"TPU": 1, "CPU": 0.5}] * 2, strategy="PACK")
    ray.get(pg1.ready(), timeout=15)

    # Default placement_group_bundle_index=-1 (wildcard PG resource allocation).
    actors1 = [
        WildcardPGTPUActor.options(
            scheduling_strategy=PlacementGroupSchedulingStrategy(placement_group=pg1)
        ).remote(lock_dir)
        for _ in range(2)
    ]
    infos1 = ray.get([a.info.remote() for a in actors1], timeout=15)
    prev_pids_by_slot = {info["slot"]: info["pid"] for info in infos1}
    assert len(prev_pids_by_slot) == 2

    t0 = time.monotonic()
    exit_refs = [a.exit_with_delay.remote(0.6) for a in actors1]
    for ref in exit_refs:
        try:
            ray.get(ref, timeout=10)
        except ray.exceptions.RayActorError:
            pass
    remove_placement_group(pg1)

    pg2 = placement_group([{"TPU": 1, "CPU": 0.5}] * 2, strategy="PACK")
    ray.get(pg2.ready(), timeout=15)
    actors2 = [
        WildcardPGTPUActor.options(
            scheduling_strategy=PlacementGroupSchedulingStrategy(placement_group=pg2)
        ).remote(lock_dir, prev_pids_by_slot=prev_pids_by_slot)
        for _ in range(2)
    ]
    infos2 = ray.get([a.info.remote() for a in actors2], timeout=15)
    elapsed = time.monotonic() - t0

    assert {info["slot"] for info in infos2} == set(prev_pids_by_slot.keys())
    for info in infos2:
        assert info["pid"] != prev_pids_by_slot[info["slot"]]
        assert info["prev_pid_alive"] is False
    assert elapsed >= 0.5

    for a in actors2:
        ray.kill(a, no_restart=True)
    remove_placement_group(pg2)


@pytest.mark.skipif(
    sys.platform != "linux", reason="TPU deferred resource release is Linux-only."
)
def test_tpu_stateless_task_max_calls_1_defers_release(shutdown_only, tmp_path):
    """Exiting stateless TPU tasks (max_calls=1) defer TPU release until worker exit."""
    import atexit
    import time

    pid_is_alive, acquire_exclusive_lock = _make_tpu_deferred_release_helpers()

    ray.init(
        num_cpus=4,
        resources={"TPU": 1},
        _system_config={"tpu_worker_exit_release_timeout_ms": 5000},
    )
    lock_path = str(tmp_path / "task_tpu_slot_0.lock")

    @ray.remote(num_cpus=0.5, resources={"TPU": 1}, max_calls=1)
    def tpu_task(path: str, delay_s: float, prev_pid: int = 0):
        prev_alive = pid_is_alive(prev_pid) if prev_pid else False
        lock_f = acquire_exclusive_lock(path)
        if delay_s > 0:

            def _hold_lock_on_exit(_f=lock_f):
                time.sleep(delay_s)

            atexit.register(_hold_lock_on_exit)
        return {"pid": os.getpid(), "prev_pid_alive": prev_alive}

    info1 = ray.get(tpu_task.remote(lock_path, 0.6), timeout=15)
    t0 = time.monotonic()
    info2 = ray.get(tpu_task.remote(lock_path, 0.0, info1["pid"]), timeout=15)
    elapsed = time.monotonic() - t0

    assert info2["pid"] != info1["pid"]
    assert info2["prev_pid_alive"] is False
    assert elapsed >= 0.5


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
