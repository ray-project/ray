"""Unit tests for the GPU health values that the NVIDIA GPU provider collects."""

import sys
from typing import Dict, List, Optional
from unittest.mock import MagicMock, Mock

import pytest

import ray._private.thirdparty.pynvml as real_pynvml
from ray.dashboard.modules.reporter.gpu_providers import (
    MB,
    RAY_DASHBOARD_ENABLE_GPU_HEALTH_METRICS,
    RAY_DASHBOARD_GPU_HEALTH_POLL_EVERY_N_REPORTS,
    GpuUtilizationInfo,
    NvidiaGpuProvider,
)

# What the fake NVML library below reports for every GPU.
ALL_HEALTH = {
    "ecc_corrected_volatile": 1,
    "ecc_corrected_aggregate": 2,
    "ecc_uncorrected_volatile": 3,
    "ecc_uncorrected_aggregate": 4,
    "retired_pages_sbe": 2,
    "retired_pages_dbe": 1,
    "retired_pages_pending": True,
    "remapped_rows_correctable": 7,
    "remapped_rows_uncorrectable": 8,
    "remapped_rows_pending": True,
    "remapped_rows_failure": False,
    "pcie_replay_count": 9,
    "clock_event_reasons": ["gpu_idle", "sw_power_cap"],
}

# The NVML function behind each health query, and the health keys it fills.
HEALTH_KEYS_BY_NVML_FUNCTION = {
    "nvmlDeviceGetTotalEccErrors": {
        "ecc_corrected_volatile",
        "ecc_corrected_aggregate",
        "ecc_uncorrected_volatile",
        "ecc_uncorrected_aggregate",
    },
    "nvmlDeviceGetRetiredPages": {"retired_pages_sbe", "retired_pages_dbe"},
    "nvmlDeviceGetRetiredPagesPendingStatus": {"retired_pages_pending"},
    "nvmlDeviceGetRemappedRows": {
        "remapped_rows_correctable",
        "remapped_rows_uncorrectable",
        "remapped_rows_pending",
        "remapped_rows_failure",
    },
    "nvmlDeviceGetPcieReplayCounter": {"pcie_replay_count"},
    "nvmlDeviceGetCurrentClocksEventReasons": {"clock_event_reasons"},
}

# Every NVML function that a health query can call.
HEALTH_NVML_FUNCTIONS = [
    *HEALTH_KEYS_BY_NVML_FUNCTION,
    "nvmlDeviceGetCurrentClocksThrottleReasons",
]

CLOCK_EVENT_REASON_BITS = {
    "gpu_idle": real_pynvml.nvmlClocksEventReasonGpuIdle,
    "applications_clocks_setting": (
        real_pynvml.nvmlClocksEventReasonApplicationsClocksSetting
    ),
    "sw_power_cap": real_pynvml.nvmlClocksEventReasonSwPowerCap,
    "hw_slowdown": real_pynvml.nvmlClocksEventReasonHwSlowdown,
    "sync_boost": real_pynvml.nvmlClocksEventReasonSyncBoost,
    "sw_thermal_slowdown": real_pynvml.nvmlClocksEventReasonSwThermalSlowdown,
    "hw_thermal_slowdown": real_pynvml.nvmlClocksEventReasonHwThermalSlowdown,
    "hw_power_brake_slowdown": real_pynvml.nvmlClocksEventReasonHwPowerBrakeSlowdown,
    "display_clock_setting": real_pynvml.nvmlClocksEventReasonDisplayClockSetting,
}


class FakeNVMLError(Exception):
    """Carries the NVML error code in ``value``, as ``pynvml.NVMLError`` does."""

    def __init__(self, value: int):
        super().__init__(f"NVML error {value}")
        self.value = value


def make_fake_pynvml(gpu_names: List[str]) -> MagicMock:
    """Return a fake pynvml module with one healthy-looking GPU per name.

    The fake has the constants of the vendored pynvml module, so the provider
    under test decodes the same values as it does against a real driver.
    """
    fake = MagicMock()
    for name in dir(real_pynvml):
        if name.startswith(("NVML_", "nvmlClocksEventReason")):
            setattr(fake, name, getattr(real_pynvml, name))
    fake.NVMLError = FakeNVMLError

    handles = [f"gpu-{index}" for index in range(len(gpu_names))]
    fake.nvmlDeviceGetCount.return_value = len(gpu_names)
    fake.nvmlDeviceGetHandleByIndex.side_effect = handles.__getitem__
    fake.nvmlDeviceGetName.side_effect = lambda handle: gpu_names[
        handles.index(handle)
    ].encode()
    fake.nvmlDeviceGetUUID.side_effect = (
        lambda handle: f"GPU-{handles.index(handle)}".encode()
    )
    fake.nvmlDeviceGetMigMode.return_value = (False, False)
    fake.nvmlDeviceGetMemoryInfo.return_value = Mock(used=256 * MB, total=1024 * MB)
    fake.nvmlDeviceGetUtilizationRates.return_value = Mock(gpu=75)
    fake.nvmlDeviceGetComputeRunningProcesses.return_value = []
    fake.nvmlDeviceGetGraphicsRunningProcesses.return_value = []
    fake.nvmlDeviceGetProcessesUtilizationInfo.return_value = []
    fake.nvmlDeviceGetPowerUsage.return_value = 100000
    fake.nvmlDeviceGetTemperature.return_value = 50

    ecc_errors = {
        (fake.NVML_MEMORY_ERROR_TYPE_CORRECTED, fake.NVML_VOLATILE_ECC): 1,
        (fake.NVML_MEMORY_ERROR_TYPE_CORRECTED, fake.NVML_AGGREGATE_ECC): 2,
        (fake.NVML_MEMORY_ERROR_TYPE_UNCORRECTED, fake.NVML_VOLATILE_ECC): 3,
        (fake.NVML_MEMORY_ERROR_TYPE_UNCORRECTED, fake.NVML_AGGREGATE_ECC): 4,
    }
    fake.nvmlDeviceGetTotalEccErrors.side_effect = (
        lambda handle, error_type, counter_type: ecc_errors[(error_type, counter_type)]
    )
    retired_pages = {
        fake.NVML_PAGE_RETIREMENT_CAUSE_MULTIPLE_SINGLE_BIT_ECC_ERRORS: [0x10, 0x20],
        fake.NVML_PAGE_RETIREMENT_CAUSE_DOUBLE_BIT_ECC_ERROR: [0x30],
    }
    fake.nvmlDeviceGetRetiredPages.side_effect = lambda handle, cause: retired_pages[
        cause
    ]
    fake.nvmlDeviceGetRetiredPagesPendingStatus.return_value = 1
    # (correctable, uncorrectable, pending, failure)
    fake.nvmlDeviceGetRemappedRows.return_value = (7, 8, 1, 0)
    fake.nvmlDeviceGetPcieReplayCounter.return_value = 9
    fake.nvmlDeviceGetCurrentClocksEventReasons.return_value = (
        fake.nvmlClocksEventReasonGpuIdle | fake.nvmlClocksEventReasonSwPowerCap
    )
    return fake


@pytest.fixture
def make_provider(monkeypatch):
    """Return a function that makes an NvidiaGpuProvider on top of a fake pynvml."""

    def _make_provider(
        gpu_names: Optional[List[str]] = None, env: Optional[Dict[str, str]] = None
    ):
        for name, value in (env or {}).items():
            monkeypatch.setenv(name, value)
        fake_pynvml = make_fake_pynvml(gpu_names or ["NVIDIA A100"])
        # The provider imports pynvml again at the start of every collection
        # cycle, because it shuts NVML down at the end of each one.
        monkeypatch.setattr("ray._private.thirdparty.pynvml", fake_pynvml)
        return NvidiaGpuProvider(), fake_pynvml

    return _make_provider


def health_call_counts(fake_pynvml: MagicMock) -> Dict[str, int]:
    return {
        name: getattr(fake_pynvml, name).call_count for name in HEALTH_NVML_FUNCTIONS
    }


def assert_utilization_reported(gpu: GpuUtilizationInfo) -> None:
    assert gpu["utilization_gpu"] == 75
    assert gpu["memory_used"] == 256
    assert gpu["memory_total"] == 1024
    assert gpu["power_mw"] == 100000
    assert gpu["temperature_c"] == 50


def test_all_health_queries_succeed(make_provider):
    provider, _ = make_provider()

    (gpu,) = provider.get_gpu_utilization()

    assert gpu["health"] == ALL_HEALTH
    assert_utilization_reported(gpu)


@pytest.mark.parametrize("failing_function", list(HEALTH_KEYS_BY_NVML_FUNCTION))
def test_one_failing_health_query_leaves_the_rest(make_provider, failing_function):
    provider, fake_pynvml = make_provider()
    getattr(fake_pynvml, failing_function).side_effect = FakeNVMLError(
        fake_pynvml.NVML_ERROR_UNKNOWN
    )

    (gpu,) = provider.get_gpu_utilization()

    missing_keys = HEALTH_KEYS_BY_NVML_FUNCTION[failing_function]
    assert gpu["health"] == {
        key: value for key, value in ALL_HEALTH.items() if key not in missing_keys
    }
    assert_utilization_reported(gpu)


@pytest.mark.parametrize(
    "error_code",
    [
        real_pynvml.NVML_ERROR_NOT_SUPPORTED,
        real_pynvml.NVML_ERROR_FUNCTION_NOT_FOUND,
    ],
)
def test_unsupported_health_queries_are_not_repeated(make_provider, error_code):
    provider, fake_pynvml = make_provider(
        env={RAY_DASHBOARD_GPU_HEALTH_POLL_EVERY_N_REPORTS: "1"}
    )
    for name in HEALTH_NVML_FUNCTIONS:
        getattr(fake_pynvml, name).side_effect = FakeNVMLError(error_code)

    (gpu,) = provider.get_gpu_utilization()
    call_counts = health_call_counts(fake_pynvml)

    assert gpu["health"] == {}
    assert_utilization_reported(gpu)
    # One call for each of the four ECC counters and the two retirement causes.
    assert call_counts["nvmlDeviceGetTotalEccErrors"] == 4
    assert call_counts["nvmlDeviceGetRetiredPages"] == 2

    (gpu,) = provider.get_gpu_utilization()

    assert gpu["health"] == {}
    assert health_call_counts(fake_pynvml) == call_counts
    # An unsupported query isn't a collection error.
    assert provider.drain_collection_errors() == {}


def test_failed_health_query_is_retried_unless_unsupported(make_provider):
    provider, fake_pynvml = make_provider(
        env={RAY_DASHBOARD_GPU_HEALTH_POLL_EVERY_N_REPORTS: "1"}
    )
    fake_pynvml.nvmlDeviceGetPcieReplayCounter.side_effect = [
        FakeNVMLError(fake_pynvml.NVML_ERROR_UNKNOWN),
        9,
    ]

    (gpu,) = provider.get_gpu_utilization()
    assert "pcie_replay_count" not in gpu["health"]
    assert provider.drain_collection_errors() == {("health", "FakeNVMLError"): 1}

    (gpu,) = provider.get_gpu_utilization()
    assert gpu["health"]["pcie_replay_count"] == 9
    assert provider.drain_collection_errors() == {}


def test_failed_health_query_keeps_the_last_known_values(make_provider):
    provider, fake_pynvml = make_provider(
        env={RAY_DASHBOARD_GPU_HEALTH_POLL_EVERY_N_REPORTS: "1"}
    )
    (gpu,) = provider.get_gpu_utilization()
    assert gpu["health"] == ALL_HEALTH

    # A failure that isn't an NVML error must not drop the GPU either.
    fake_pynvml.nvmlDeviceGetRemappedRows.side_effect = OSError("driver is busy")
    fake_pynvml.nvmlDeviceGetTotalEccErrors.side_effect = FakeNVMLError(
        fake_pynvml.NVML_ERROR_UNKNOWN
    )
    fake_pynvml.nvmlDeviceGetPcieReplayCounter.return_value = 10

    (gpu,) = provider.get_gpu_utilization()

    assert gpu["health"] == {**ALL_HEALTH, "pcie_replay_count": 10}
    assert_utilization_reported(gpu)

    # A query that turns out to be unsupported has no last known value.
    fake_pynvml.nvmlDeviceGetRemappedRows.side_effect = FakeNVMLError(
        fake_pynvml.NVML_ERROR_NOT_SUPPORTED
    )

    (gpu,) = provider.get_gpu_utilization()

    assert not any(key.startswith("remapped_rows") for key in gpu["health"])
    assert gpu["health"]["ecc_uncorrected_volatile"] == 3


def test_health_is_refreshed_every_n_reports(make_provider):
    provider, fake_pynvml = make_provider(
        env={RAY_DASHBOARD_GPU_HEALTH_POLL_EVERY_N_REPORTS: "3"}
    )

    (gpu,) = provider.get_gpu_utilization()
    call_counts = health_call_counts(fake_pynvml)
    assert gpu["health"]["pcie_replay_count"] == 9

    fake_pynvml.nvmlDeviceGetPcieReplayCounter.return_value = 10
    for _ in range(2):
        (gpu,) = provider.get_gpu_utilization()
        assert gpu["health"]["pcie_replay_count"] == 9
        assert_utilization_reported(gpu)
    assert health_call_counts(fake_pynvml) == call_counts

    (gpu,) = provider.get_gpu_utilization()
    assert gpu["health"]["pcie_replay_count"] == 10
    assert fake_pynvml.nvmlDeviceGetPcieReplayCounter.call_count == 2


@pytest.mark.parametrize(
    "reasons",
    [
        [],
        *[[reason] for reason in CLOCK_EVENT_REASON_BITS],
        ["sw_power_cap", "hw_thermal_slowdown"],
        list(CLOCK_EVENT_REASON_BITS),
    ],
)
def test_clock_event_reasons_are_decoded(make_provider, reasons):
    provider, fake_pynvml = make_provider()
    bitmask = 0
    for reason in reasons:
        bitmask |= CLOCK_EVENT_REASON_BITS[reason]
    fake_pynvml.nvmlDeviceGetCurrentClocksEventReasons.return_value = bitmask

    (gpu,) = provider.get_gpu_utilization()

    assert gpu["health"]["clock_event_reasons"] == reasons


def test_clock_event_reasons_fall_back_to_the_older_api(make_provider):
    provider, fake_pynvml = make_provider()
    fake_pynvml.nvmlDeviceGetCurrentClocksEventReasons.side_effect = FakeNVMLError(
        fake_pynvml.NVML_ERROR_FUNCTION_NOT_FOUND
    )
    fake_pynvml.nvmlDeviceGetCurrentClocksThrottleReasons.return_value = (
        fake_pynvml.nvmlClocksEventReasonHwSlowdown
    )

    (gpu,) = provider.get_gpu_utilization()

    assert gpu["health"]["clock_event_reasons"] == ["hw_slowdown"]


def test_mig_devices_have_no_health(make_provider):
    provider, fake_pynvml = make_provider()
    fake_pynvml.nvmlDeviceGetMigMode.return_value = (True, True)
    fake_pynvml.nvmlDeviceGetMaxMigDeviceCount.return_value = 1
    fake_pynvml.nvmlDeviceGetMigDeviceHandleByIndex.return_value = "gpu-0"

    (mig_device,) = provider.get_gpu_utilization()

    assert "health" not in mig_device
    assert not any(health_call_counts(fake_pynvml).values())


def test_health_can_be_disabled(make_provider):
    provider, fake_pynvml = make_provider(
        env={RAY_DASHBOARD_ENABLE_GPU_HEALTH_METRICS: "0"}
    )

    (gpu,) = provider.get_gpu_utilization()

    assert gpu["health"] is None
    assert_utilization_reported(gpu)
    assert not any(health_call_counts(fake_pynvml).values())


def test_no_health_for_device_with_unsafe_nvml_library(make_provider):
    provider, fake_pynvml = make_provider(["MetaX PPU Accelerator", "NVIDIA H100"])

    unsafe_gpu, nvidia_gpu = provider.get_gpu_utilization()

    assert unsafe_gpu["health"] is None
    assert nvidia_gpu["health"] == ALL_HEALTH
    for name in HEALTH_NVML_FUNCTIONS:
        for call in getattr(fake_pynvml, name).call_args_list:
            assert call.args[0] == "gpu-1"


def test_health_state_of_missing_gpu_is_dropped(make_provider):
    provider, fake_pynvml = make_provider(["NVIDIA A100", "NVIDIA A100"])
    fake_pynvml.nvmlDeviceGetRemappedRows.side_effect = FakeNVMLError(
        fake_pynvml.NVML_ERROR_NOT_SUPPORTED
    )

    assert len(provider.get_gpu_utilization()) == 2
    assert set(provider._health_cache) == {"GPU-0", "GPU-1"}
    assert set(provider._health_unsupported_queries) == {"GPU-0", "GPU-1"}

    fake_pynvml.nvmlDeviceGetCount.return_value = 1

    assert len(provider.get_gpu_utilization()) == 1
    assert set(provider._health_cache) == {"GPU-0"}
    assert set(provider._health_unsupported_queries) == {"GPU-0"}


def test_health_state_survives_a_failed_read_of_the_gpu(make_provider):
    """Test that a GPU that can't be read for one cycle keeps its health state."""
    provider, fake_pynvml = make_provider(
        ["NVIDIA A100", "NVIDIA A100"],
        env={RAY_DASHBOARD_GPU_HEALTH_POLL_EVERY_N_REPORTS: "1"},
    )
    fake_pynvml.nvmlDeviceGetRemappedRows.side_effect = FakeNVMLError(
        fake_pynvml.NVML_ERROR_NOT_SUPPORTED
    )
    assert len(provider.get_gpu_utilization()) == 2
    call_counts = health_call_counts(fake_pynvml)

    # GPU 1 fails a read that comes before its health queries.
    memory_info = fake_pynvml.nvmlDeviceGetMemoryInfo.return_value
    fake_pynvml.nvmlDeviceGetMemoryInfo.side_effect = [
        memory_info,
        FakeNVMLError(fake_pynvml.NVML_ERROR_UNKNOWN),
    ]
    assert [gpu["uuid"] for gpu in provider.get_gpu_utilization()] == ["GPU-0"]
    assert set(provider._health_cache) == {"GPU-0", "GPU-1"}
    assert set(provider._health_unsupported_queries) == {"GPU-0", "GPU-1"}

    # GPU 1 answers again, and one of its health queries now fails.
    fake_pynvml.nvmlDeviceGetMemoryInfo.side_effect = None
    fake_pynvml.nvmlDeviceGetPcieReplayCounter.side_effect = [
        9,
        FakeNVMLError(fake_pynvml.NVML_ERROR_UNKNOWN),
    ]
    gpus = provider.get_gpu_utilization()

    assert gpus[1]["health"]["pcie_replay_count"] == 9
    # The unsupported query wasn't asked again for either GPU.
    assert (
        health_call_counts(fake_pynvml)["nvmlDeviceGetRemappedRows"]
        == call_counts["nvmlDeviceGetRemappedRows"]
    )


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
