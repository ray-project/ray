"""GPU providers for monitoring GPU usage in Ray dashboard.

This module provides an object-oriented interface for different GPU providers
(NVIDIA, AMD) to collect GPU utilization information.
"""

import abc
import enum
import logging
import os
import re
import subprocess
import time
from collections import defaultdict
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Set,
    Tuple,
    TypedDict,
    TypeVar,
    Union,
)

try:
    from typing import NotRequired
except ImportError:
    from typing_extensions import NotRequired

from ray._common.utils import env_bool, env_integer
from ray.util.debug import log_once

logger = logging.getLogger(__name__)

# Constants
MB = 1024 * 1024
RAY_SKIP_PROCESS_UTIL_API = "RAY_SKIP_PROCESS_UTIL_API"
RAY_SKIP_PROCESS_UTIL_API_DEVICE_NAMES = "RAY_SKIP_PROCESS_UTIL_API_DEVICE_NAMES"
# PPU-compatible devices may append a model identifier directly to the prefix
# (for example, PPU-ZW810, PPU810, or PPUZW910). Keep the leading boundary so
# unrelated names such as XPPU are not classified as unsafe.
_UNSAFE_PROCESS_UTIL_NAME_PATTERNS = (re.compile(r"(?<!\w)PPU", re.IGNORECASE),)
_PROCESS_UTIL_DETECTION_LOG_INTERVAL_S = 60.0
# Set to 0 to stop the NVIDIA provider from making any GPU health query.
RAY_DASHBOARD_ENABLE_GPU_HEALTH_METRICS = "RAY_DASHBOARD_ENABLE_GPU_HEALTH_METRICS"
# GPU health counters change rarely, so the provider refreshes them once every
# this many collection cycles and returns the cached values in between.
RAY_DASHBOARD_GPU_HEALTH_POLL_EVERY_N_REPORTS = (
    "RAY_DASHBOARD_GPU_HEALTH_POLL_EVERY_N_REPORTS"
)
_DEFAULT_GPU_HEALTH_POLL_EVERY_N_REPORTS = 6
# NVML clock event reason bits, by the name of the pynvml constant, and the
# name each one is reported under.
_NVML_CLOCK_EVENT_REASONS = (
    ("nvmlClocksEventReasonGpuIdle", "gpu_idle"),
    ("nvmlClocksEventReasonApplicationsClocksSetting", "applications_clocks_setting"),
    ("nvmlClocksEventReasonSwPowerCap", "sw_power_cap"),
    ("nvmlClocksEventReasonHwSlowdown", "hw_slowdown"),
    ("nvmlClocksEventReasonSyncBoost", "sync_boost"),
    ("nvmlClocksEventReasonSwThermalSlowdown", "sw_thermal_slowdown"),
    ("nvmlClocksEventReasonHwThermalSlowdown", "hw_thermal_slowdown"),
    ("nvmlClocksEventReasonHwPowerBrakeSlowdown", "hw_power_brake_slowdown"),
    ("nvmlClocksEventReasonDisplayClockSetting", "display_clock_setting"),
)
# Empty per-process reads in a row, while the device reports utilization, before
# the cursor is reset to read NVML's whole sample buffer again.
_PROCESS_UTIL_NOT_FOUND_REBASELINE_STREAK = 3

# Types
Percentage = int
Megabytes = int
Bytes = int
T = TypeVar("T")


class GpuProviderType(enum.Enum):
    """Enum for GPU provider types."""

    NVIDIA = "nvidia"
    AMD = "amd"


class ProcessGPUInfo(TypedDict):
    """Information about GPU usage for a single process."""

    pid: int
    gpu_memory_usage: Megabytes
    gpu_utilization: Optional[Percentage]


class GpuHealthInfo(TypedDict, total=False):
    """Hardware health of a single GPU device.

    Every key is optional. A device leaves out what it doesn't support.
    """

    # ECC memory errors. Volatile counts reset when the driver reloads, and
    # aggregate counts persist for the lifetime of the device.
    ecc_corrected_volatile: int
    ecc_uncorrected_volatile: int
    ecc_corrected_aggregate: int
    ecc_uncorrected_aggregate: int
    # Memory pages retired after single-bit (sbe) and double-bit (dbe) ECC errors.
    retired_pages_sbe: int
    retired_pages_dbe: int
    # True if a page retirement takes effect only after the next reboot.
    retired_pages_pending: bool
    # Memory rows remapped after correctable and uncorrectable errors.
    remapped_rows_correctable: int
    remapped_rows_uncorrectable: int
    # True if a remapping takes effect only after the next GPU reset.
    remapped_rows_pending: bool
    # True if a remapping failed.
    remapped_rows_failure: bool
    pcie_replay_count: int
    # Reasons the GPU clocks are currently reduced, e.g. ["gpu_idle"].
    clock_event_reasons: List[str]


class GpuUtilizationInfo(TypedDict):
    """GPU utilization information for a single GPU device."""

    index: int
    name: str
    uuid: str
    utilization_gpu: Optional[Percentage]
    memory_used: Megabytes
    memory_total: Megabytes
    processes_pids: Optional[Dict[int, ProcessGPUInfo]]
    # Optional: power in milliwatts, temperature in Celsius (e.g. from NVIDIA/AMD)
    power_mw: NotRequired[Optional[int]]
    temperature_c: NotRequired[Optional[int]]
    # Optional: hardware health (e.g. from NVIDIA)
    health: NotRequired[Optional[GpuHealthInfo]]


# tpu utilization for google tpu
class TpuUtilizationInfo(TypedDict):
    index: int
    name: str
    tpu_type: str
    tpu_topology: str
    tensorcore_utilization: Percentage
    hbm_utilization: Percentage
    duty_cycle: Percentage
    memory_used: Bytes
    memory_total: Bytes


# NVML and amd-smi errors for an API the device or driver doesn't have; not
# counted as failures.
_UNSUPPORTED_ERRORS = frozenset(
    {
        "NVMLError_NotSupported",
        "NVMLError_FunctionNotFound",
        "AMDSMI_STATUS_NOT_SUPPORTED",
        "AMDSMI_STATUS_NOT_YET_IMPLEMENTED",
    }
)


class GpuProvider(abc.ABC):
    """Abstract base class for GPU providers."""

    def __init__(self):
        self._initialized = False
        # (api, reason) -> failed reads since the last drain
        self._collection_errors: Dict[Tuple[str, str], int] = defaultdict(int)

    def _count_collection_error(self, api: str, error: Union[Exception, str]) -> None:
        """Count a failed read by source (`api`) and error class or reason."""
        reason = error if isinstance(error, str) else type(error).__name__
        if reason in _UNSUPPORTED_ERRORS:
            # The device or driver doesn't have this API; it never will.
            return
        self._collection_errors[(api, reason)] += 1

    def drain_collection_errors(self) -> Dict[Tuple[str, str], int]:
        """Return and reset the failed reads counted since the last call."""
        errors = dict(self._collection_errors)
        self._collection_errors.clear()
        return errors

    @abc.abstractmethod
    def get_provider_name(self) -> GpuProviderType:
        """Return the type of the GPU provider."""
        pass

    @abc.abstractmethod
    def is_available(self) -> bool:
        """Check if the GPU provider is available on this system."""
        pass

    @abc.abstractmethod
    def _initialize(self) -> bool:
        """Initialize the GPU provider. Returns True if successful."""
        pass

    @abc.abstractmethod
    def _shutdown(self):
        """Shutdown the GPU provider and clean up resources."""
        pass

    @abc.abstractmethod
    def get_gpu_utilization(self) -> List[GpuUtilizationInfo]:
        """Get GPU utilization information for all available GPUs."""
        pass

    @staticmethod
    def _decode(b: Union[str, bytes]) -> str:
        """Decode bytes to string for Python 3 compatibility."""
        if isinstance(b, bytes):
            return b.decode("utf-8")
        return b


class NvidiaGpuProvider(GpuProvider):
    """NVIDIA GPU provider using pynvml."""

    def __init__(self):
        super().__init__()
        self._pynvml = None
        # Maintain per-GPU sampling timestamps when using process utilization API
        self._gpu_process_last_sample_ts: Dict[int, int] = {}
        self._gpu_process_not_found_streak: Dict[int, int] = {}
        self._force_skip_process_util_api = env_bool(RAY_SKIP_PROCESS_UTIL_API, False)
        self._skip_process_util_device_names = {
            name.strip().casefold()
            for name in os.environ.get(
                RAY_SKIP_PROCESS_UTIL_API_DEVICE_NAMES, ""
            ).split(",")
            if name.strip()
        }
        self._skip_process_util_gpu_indices: Set[int] = set()
        self._logged_skip_process_util_devices: Set[Tuple[int, str]] = set()
        self._process_util_override_logged = False
        self._ppu_detection_done = False
        self._detected_gpu_count: Optional[int] = None
        self._force_fallback_this_cycle = False
        self._process_util_detection_failure_count = 0
        self._last_process_util_detection_failure_log_ts = 0.0
        self._health_enabled = env_bool(RAY_DASHBOARD_ENABLE_GPU_HEALTH_METRICS, True)
        self._health_poll_every_n_reports = max(
            1,
            env_integer(
                RAY_DASHBOARD_GPU_HEALTH_POLL_EVERY_N_REPORTS,
                _DEFAULT_GPU_HEALTH_POLL_EVERY_N_REPORTS,
            ),
        )
        self._health_report_count = 0
        self._refresh_health_this_cycle = False
        # The three below are keyed by GPU UUID.
        self._health_cache: Dict[str, GpuHealthInfo] = {}
        self._health_unsupported_queries: Dict[str, Set[str]] = {}
        self._health_uuids_this_cycle: Set[str] = set()
        # The names of the queries that failed in the current refresh of one
        # GPU, other than the queries that the GPU doesn't support.
        self._health_failed_queries: Set[str] = set()

    def get_provider_name(self) -> GpuProviderType:
        return GpuProviderType.NVIDIA

    def _is_nvml_error(self, error: Exception, class_name: str) -> bool:
        """Return whether `error` is an instance of pynvml's `class_name` error."""
        error_class = getattr(self._pynvml, class_name, None)
        return isinstance(error_class, type) and isinstance(error, error_class)

    def is_available(self) -> bool:
        """Check if NVIDIA GPUs are available."""
        try:
            import ray._private.thirdparty.pynvml as pynvml

            pynvml.nvmlInit()
            pynvml.nvmlShutdown()
            return True
        except Exception as e:
            logger.debug(f"NVIDIA GPU not available: {e}")
            return False

    def _initialize(self) -> bool:
        """Initialize the NVIDIA GPU provider."""
        if self._initialized:
            return True

        try:
            import ray._private.thirdparty.pynvml as pynvml

            self._pynvml = pynvml
            self._pynvml.nvmlInit()
            self._initialized = True
            return True
        except Exception as e:
            self._count_collection_error("init", e)
            logger.debug(f"Failed to initialize NVIDIA GPU provider: {e}")
            return False

    def _shutdown(self):
        """Shutdown the NVIDIA GPU provider."""
        if self._initialized and self._pynvml:
            try:
                self._pynvml.nvmlShutdown()
            except Exception as e:
                logger.debug(f"Error shutting down NVIDIA GPU provider: {e}")
            finally:
                self._initialized = False

    def get_gpu_utilization(self) -> List[GpuUtilizationInfo]:
        """Get GPU utilization information for all NVIDIA GPUs and MIG devices."""

        return self._get_pynvml_gpu_usage()

    def _detect_ppu_devices(self, num_gpus: int) -> None:
        """Detect devices that cannot safely use the process utilization API."""
        if self._force_skip_process_util_api:
            if not self._process_util_override_logged:
                logger.info(
                    "Skipping nvmlDeviceGetProcessesUtilizationInfo for all NVIDIA "
                    "devices because %s=true",
                    RAY_SKIP_PROCESS_UTIL_API,
                )
                self._process_util_override_logged = True
            return

        if self._ppu_detection_done and self._detected_gpu_count == num_gpus:
            return

        detected_indices: Set[int] = set()
        detected_names: Dict[int, str] = {}
        try:
            for gpu_index in range(num_gpus):
                gpu_handle = self._pynvml.nvmlDeviceGetHandleByIndex(gpu_index)
                gpu_name = self._decode(self._pynvml.nvmlDeviceGetName(gpu_handle))
                if gpu_name.casefold() in self._skip_process_util_device_names or any(
                    pattern.search(gpu_name)
                    for pattern in _UNSAFE_PROCESS_UTIL_NAME_PATTERNS
                ):
                    detected_indices.add(gpu_index)
                    detected_names[gpu_index] = gpu_name
        except Exception as e:
            # Fail closed: a partial classification could leave an unprobed,
            # unsafe device exposed to the process utilization API.
            self._ppu_detection_done = False
            self._detected_gpu_count = None
            self._skip_process_util_gpu_indices.clear()
            self._force_fallback_this_cycle = True
            self._process_util_detection_failure_count += 1
            now = time.monotonic()
            if (
                self._process_util_detection_failure_count == 1
                or now - self._last_process_util_detection_failure_log_ts
                >= _PROCESS_UTIL_DETECTION_LOG_INTERVAL_S
            ):
                logger.warning(
                    "Failed to detect devices that support GPU process SM "
                    "utilization; skipping the process utilization API for this "
                    "collection cycle and retrying: %s",
                    e,
                )
                self._last_process_util_detection_failure_log_ts = now
            return

        self._skip_process_util_gpu_indices = detected_indices
        self._ppu_detection_done = True
        self._detected_gpu_count = num_gpus
        self._process_util_detection_failure_count = 0
        self._last_process_util_detection_failure_log_ts = 0.0

        for gpu_index, gpu_name in detected_names.items():
            device_key = (gpu_index, gpu_name)
            if device_key not in self._logged_skip_process_util_devices:
                logger.info(
                    "Skipping nvmlDeviceGetProcessesUtilizationInfo for device %r "
                    "(index %d): per-process utilization API is known to be "
                    "unsafe on this device",
                    gpu_name,
                    gpu_index,
                )
                self._logged_skip_process_util_devices.add(device_key)

    def _get_pynvml_gpu_usage(self) -> List[GpuUtilizationInfo]:
        if not self._initialized:
            if not self._initialize():
                return []

        gpu_utilizations = []
        self._force_fallback_this_cycle = False
        self._refresh_health_this_cycle = (
            self._health_report_count % self._health_poll_every_n_reports == 0
        )
        self._health_report_count += 1
        self._health_uuids_this_cycle = set()

        try:
            try:
                num_gpus = self._pynvml.nvmlDeviceGetCount()
            except Exception:
                self._ppu_detection_done = False
                self._detected_gpu_count = None
                raise

            self._detect_ppu_devices(num_gpus)

            all_gpus_read = True
            for i in range(num_gpus):
                gpu_handle = self._pynvml.nvmlDeviceGetHandleByIndex(i)

                # Check if MIG mode is enabled on this GPU
                try:
                    mig_mode = self._pynvml.nvmlDeviceGetMigMode(gpu_handle)
                    if mig_mode[0]:  # MIG mode is enabled
                        # Get MIG device instances
                        mig_devices = self._get_mig_devices(gpu_handle, i)
                        gpu_utilizations.extend(mig_devices)
                        continue
                except (self._pynvml.NVMLError, AttributeError):
                    # MIG not supported or not enabled, continue with regular GPU
                    pass

                # Process regular GPU (non-MIG)
                gpu_info = self._get_gpu_info(gpu_handle, i)
                if gpu_info:
                    gpu_utilizations.append(gpu_info)
                else:
                    all_gpus_read = False

            # A GPU that couldn't be read this cycle is still attached, and
            # its UUID is unknown here, so keep every GPU's health state.
            if all_gpus_read:
                self._forget_health_of_missing_gpus()

        except Exception as e:
            self._count_collection_error("gpu_usage", e)
            logger.warning(f"Error getting NVIDIA GPU utilization: {e}")
        finally:
            self._shutdown()

        return gpu_utilizations

    def _get_mig_devices(self, gpu_handle, gpu_index: int) -> List[GpuUtilizationInfo]:
        """Get MIG device information for a GPU with MIG enabled."""
        mig_devices = []

        try:
            # Get all MIG device instances
            mig_count = self._pynvml.nvmlDeviceGetMaxMigDeviceCount(gpu_handle)

            for mig_idx in range(mig_count):
                try:
                    # Get MIG device handle
                    mig_handle = self._pynvml.nvmlDeviceGetMigDeviceHandleByIndex(
                        gpu_handle, mig_idx
                    )

                    # Get MIG device info
                    mig_info = self._get_mig_device_info(mig_handle, gpu_index, mig_idx)
                    if mig_info:
                        mig_devices.append(mig_info)

                except self._pynvml.NVMLError:
                    # MIG device not available at this index
                    continue

        except (self._pynvml.NVMLError, AttributeError) as e:
            self._count_collection_error("mig_devices", e)
            logger.debug(f"Error getting MIG devices: {e}")

        return mig_devices

    def _get_mig_device_info(
        self, mig_handle, gpu_index: int, mig_index: int
    ) -> Optional[GpuUtilizationInfo]:
        """Get utilization info for a single MIG device."""
        try:
            memory_info = self._pynvml.nvmlDeviceGetMemoryInfo(mig_handle)

            # Get MIG device utilization (NVML doesn't support it on MIG devices)
            utilization = None
            try:
                utilization_info = self._pynvml.nvmlDeviceGetUtilizationRates(
                    mig_handle
                )
                utilization = int(utilization_info.gpu)
            except self._pynvml.NVMLError as e:
                self._count_collection_error("utilization", e)
                logger.debug(f"Failed to retrieve MIG device utilization: {e}")

            # Get running processes on MIG device
            processes_pids = {}
            try:
                nv_comp_processes = self._pynvml.nvmlDeviceGetComputeRunningProcesses(
                    mig_handle
                )
                nv_graphics_processes = (
                    self._pynvml.nvmlDeviceGetGraphicsRunningProcesses(mig_handle)
                )

                for nv_process in nv_comp_processes + nv_graphics_processes:
                    processes_pids[int(nv_process.pid)] = ProcessGPUInfo(
                        pid=int(nv_process.pid),
                        gpu_memory_usage=(
                            int(nv_process.usedGpuMemory) // MB
                            if nv_process.usedGpuMemory
                            else 0
                        ),
                        # NOTE: According to nvml, this is not currently available in MIG mode
                        gpu_utilization=None,
                    )
            except self._pynvml.NVMLError as e:
                logger.debug(f"Failed to retrieve MIG device processes: {e}")

            # Get MIG device UUID and name
            try:
                mig_uuid = self._decode(self._pynvml.nvmlDeviceGetUUID(mig_handle))
                mig_name = self._decode(self._pynvml.nvmlDeviceGetName(mig_handle))
            except self._pynvml.NVMLError:
                # Fallback for older drivers
                try:
                    parent_name = self._decode(
                        self._pynvml.nvmlDeviceGetName(
                            self._pynvml.nvmlDeviceGetHandleByIndex(gpu_index)
                        )
                    )
                    mig_name = f"{parent_name} MIG {mig_index}"
                    mig_uuid = f"MIG-GPU-{gpu_index}-{mig_index}"
                except Exception:
                    mig_name = f"NVIDIA MIG Device {gpu_index}.{mig_index}"
                    mig_uuid = f"MIG-{gpu_index}-{mig_index}"

            return GpuUtilizationInfo(
                index=gpu_index * 1000 + mig_index,  # Unique index for MIG devices
                name=mig_name,
                uuid=mig_uuid,
                utilization_gpu=utilization,
                memory_used=int(memory_info.used) // MB,
                memory_total=int(memory_info.total) // MB,
                processes_pids=processes_pids,
                power_mw=None,  # MIG devices don't expose per-slice power in NVML
                temperature_c=None,
            )

        except Exception as e:
            self._count_collection_error("device_info", e)
            logger.debug(f"Error getting MIG device info: {e}")
            return None

    def _get_gpu_info(self, gpu_handle, gpu_index: int) -> Optional[GpuUtilizationInfo]:
        """Get utilization info for a regular (non-MIG) GPU."""
        try:
            memory_info = self._pynvml.nvmlDeviceGetMemoryInfo(gpu_handle)

            # Get GPU utilization; None if the device doesn't report it
            utilization = None
            try:
                utilization_info = self._pynvml.nvmlDeviceGetUtilizationRates(
                    gpu_handle
                )
                utilization = int(utilization_info.gpu)
            except self._pynvml.NVMLError as e:
                self._count_collection_error("utilization", e)
                if log_once("gpu_utilization"):
                    logger.info(
                        f"Failed to retrieve GPU utilization via `nvmlDeviceGetUtilizationRates`: {e}"
                    )

            # Get running processes
            processes_pids = {}

            # Get per-process memory usage from the running-processes APIs.
            try:
                nv_comp_processes = self._pynvml.nvmlDeviceGetComputeRunningProcesses(
                    gpu_handle
                )
                nv_graphics_processes = (
                    self._pynvml.nvmlDeviceGetGraphicsRunningProcesses(gpu_handle)
                )
                for nv_process in nv_comp_processes + nv_graphics_processes:
                    pid = int(nv_process.pid)
                    processes_pids[pid] = ProcessGPUInfo(
                        pid=pid,
                        gpu_memory_usage=int(nv_process.usedGpuMemory) // MB
                        if nv_process.usedGpuMemory
                        else 0,
                        gpu_utilization=None,
                    )
            except self._pynvml.NVMLError as e:
                self._count_collection_error("process_memory", e)
                if log_once("gpu_per_process_memory"):
                    logger.info(
                        "Failed to retrieve per-process GPU memory via `nvmlDeviceGetComputeRunningProcesses` "
                        f"and `nvmlDeviceGetGraphicsRunningProcesses` APIs: {e}"
                    )

            skip_process_util = (
                self._force_skip_process_util_api
                or self._force_fallback_this_cycle
                or gpu_index in self._skip_process_util_gpu_indices
            )
            if not skip_process_util:
                # Use a newer API (driver 550+) to get per-process SM utilization,
                # but the user may not always have access to the newest API.
                try:
                    # The cursor is the newest sample timeStamp NVML returned (driver
                    # clock, microseconds); host time is never written into it.
                    last_seen_us = self._gpu_process_last_sample_ts.get(gpu_index, 0)
                    nv_processes = self._pynvml.nvmlDeviceGetProcessesUtilizationInfo(
                        gpu_handle, last_seen_us
                    )
                    self._gpu_process_not_found_streak[gpu_index] = 0
                    sample_ts = [
                        int(nv_process.timeStamp)
                        for nv_process in nv_processes
                        if isinstance(getattr(nv_process, "timeStamp", None), int)
                        and nv_process.timeStamp > 0
                    ]
                    if sample_ts:
                        self._gpu_process_last_sample_ts[gpu_index] = max(sample_ts)

                    for nv_process in nv_processes:
                        pid = int(nv_process.pid)
                        if pid not in processes_pids:
                            # This API may include a process that the compute and
                            # graphics running-process APIs did not find.
                            processes_pids[pid] = ProcessGPUInfo(
                                pid=pid,
                                gpu_memory_usage=0,
                                gpu_utilization=int(nv_process.smUtil),
                            )
                        else:
                            processes_pids[pid]["gpu_utilization"] = int(
                                nv_process.smUtil
                            )
                except self._pynvml.NVMLError as e:
                    if self._is_nvml_error(e, "NVMLError_NotFound"):
                        # No samples since the cursor: the GPU was idle, so keep
                        # the cursor. Empty reads while the device is busy mean
                        # the cursor is ahead of the driver; read the whole buffer.
                        streak = self._gpu_process_not_found_streak.get(gpu_index, 0)
                        streak = streak + 1 if utilization else 0
                        if streak >= _PROCESS_UTIL_NOT_FOUND_REBASELINE_STREAK:
                            streak = 0
                            self._gpu_process_last_sample_ts[gpu_index] = 0
                        self._gpu_process_not_found_streak[gpu_index] = streak
                    else:
                        self._count_collection_error("process_utilization", e)
                        if log_once("gpu_process_sm_utilization"):
                            logger.info(
                                "Failed to retrieve GPU process SM utilization using "
                                "`nvmlDeviceGetProcessesUtilizationInfo`, "
                                f"error: {e}"
                            )

            # Optional: power (milliwatts) and temperature (Celsius)
            power_mw = None
            temperature_c = None
            try:
                power_mw = self._pynvml.nvmlDeviceGetPowerUsage(gpu_handle)
            except (self._pynvml.NVMLError, AttributeError) as e:
                self._count_collection_error("power", e)
                if log_once("gpu_power"):
                    logger.info(f"Failed to retrieve GPU power: {e}")
            try:
                # NVML_TEMPERATURE_GPU = 0
                temperature_c = self._pynvml.nvmlDeviceGetTemperature(
                    gpu_handle, self._pynvml.NVML_TEMPERATURE_GPU
                )
            except (self._pynvml.NVMLError, AttributeError) as e:
                self._count_collection_error("temperature", e)
                if log_once("gpu_temperature"):
                    logger.info(f"Failed to retrieve GPU temperature: {e}")

            gpu_name = self._decode(self._pynvml.nvmlDeviceGetName(gpu_handle))
            gpu_uuid = self._decode(self._pynvml.nvmlDeviceGetUUID(gpu_handle))

            return GpuUtilizationInfo(
                index=gpu_index,
                name=gpu_name,
                uuid=gpu_uuid,
                utilization_gpu=utilization,
                memory_used=int(memory_info.used) // MB,
                memory_total=int(memory_info.total) // MB,
                processes_pids=processes_pids,
                power_mw=power_mw,
                temperature_c=temperature_c,
                health=self._get_gpu_health(gpu_handle, gpu_name, gpu_uuid),
            )

        except Exception as e:
            self._count_collection_error("device_info", e)
            logger.debug(f"Error getting GPU info: {e}")
            return None

    def _get_gpu_health(
        self, gpu_handle: Any, gpu_name: str, gpu_uuid: str
    ) -> Optional[GpuHealthInfo]:
        """Get the hardware health of a regular (non-MIG) GPU.

        The values are refreshed once every
        ``RAY_DASHBOARD_GPU_HEALTH_POLL_EVERY_N_REPORTS`` collection cycles, and
        the cached values are returned in between.

        Args:
            gpu_handle: The NVML handle of the GPU.
            gpu_name: The device name of the GPU.
            gpu_uuid: The UUID of the GPU.

        Returns:
            The health values that the GPU supports, or None if health isn't
            collected for this GPU.
        """
        if not self._health_enabled:
            return None
        # A third-party NVML-compatible library can terminate the process on
        # a call that it doesn't implement, which no except clause can catch.
        if any(
            pattern.search(gpu_name) for pattern in _UNSAFE_PROCESS_UTIL_NAME_PATTERNS
        ):
            return None

        self._health_uuids_this_cycle.add(gpu_uuid)
        cached_health = self._health_cache.get(gpu_uuid)
        if cached_health is not None and not self._refresh_health_this_cycle:
            return cached_health

        pynvml = self._pynvml
        health = GpuHealthInfo()
        self._health_failed_queries = set()

        for error_type_name, error_type in (
            ("corrected", pynvml.NVML_MEMORY_ERROR_TYPE_CORRECTED),
            ("uncorrected", pynvml.NVML_MEMORY_ERROR_TYPE_UNCORRECTED),
        ):
            for counter_name, counter_type in (
                ("volatile", pynvml.NVML_VOLATILE_ECC),
                ("aggregate", pynvml.NVML_AGGREGATE_ECC),
            ):
                key = f"ecc_{error_type_name}_{counter_name}"
                count = self._query_gpu_health(
                    gpu_uuid,
                    key,
                    pynvml.nvmlDeviceGetTotalEccErrors,
                    gpu_handle,
                    error_type,
                    counter_type,
                )
                if count is not None:
                    health[key] = int(count)

        for key, cause in (
            (
                "retired_pages_sbe",
                pynvml.NVML_PAGE_RETIREMENT_CAUSE_MULTIPLE_SINGLE_BIT_ECC_ERRORS,
            ),
            (
                "retired_pages_dbe",
                pynvml.NVML_PAGE_RETIREMENT_CAUSE_DOUBLE_BIT_ECC_ERROR,
            ),
        ):
            # NVML returns the addresses of the retired pages.
            pages = self._query_gpu_health(
                gpu_uuid, key, pynvml.nvmlDeviceGetRetiredPages, gpu_handle, cause
            )
            if pages is not None:
                health[key] = len(pages)

        retired_pages_pending = self._query_gpu_health(
            gpu_uuid,
            "retired_pages_pending",
            pynvml.nvmlDeviceGetRetiredPagesPendingStatus,
            gpu_handle,
        )
        if retired_pages_pending is not None:
            health["retired_pages_pending"] = bool(retired_pages_pending)

        remapped_rows = self._query_gpu_health(
            gpu_uuid, "remapped_rows", pynvml.nvmlDeviceGetRemappedRows, gpu_handle
        )
        if remapped_rows is not None:
            health["remapped_rows_correctable"] = int(remapped_rows[0])
            health["remapped_rows_uncorrectable"] = int(remapped_rows[1])
            health["remapped_rows_pending"] = bool(remapped_rows[2])
            health["remapped_rows_failure"] = bool(remapped_rows[3])

        pcie_replay_count = self._query_gpu_health(
            gpu_uuid,
            "pcie_replay_count",
            pynvml.nvmlDeviceGetPcieReplayCounter,
            gpu_handle,
        )
        if pcie_replay_count is not None:
            health["pcie_replay_count"] = int(pcie_replay_count)

        clock_event_reasons = self._query_gpu_health(
            gpu_uuid,
            "clock_event_reasons",
            self._get_clock_event_reasons,
            gpu_handle,
        )
        if clock_event_reasons is not None:
            health["clock_event_reasons"] = [
                reason_name
                for constant_name, reason_name in _NVML_CLOCK_EVENT_REASONS
                if clock_event_reasons & getattr(pynvml, constant_name)
            ]

        # A query that fails for another reason than being unsupported keeps
        # its last known values. Dropping them would make a count look as if
        # it had restarted from zero once the query succeeds again.
        for key, value in (cached_health or {}).items():
            if key not in health and key.startswith(tuple(self._health_failed_queries)):
                health[key] = value

        self._health_cache[gpu_uuid] = health
        return health

    def _query_gpu_health(
        self, gpu_uuid: str, name: str, nvml_call: Callable[..., T], *args: Any
    ) -> Optional[T]:
        """Make one GPU health query, or return None if the GPU can't answer it.

        Each query fails on its own, whatever it raises, so that one failing
        query drops neither the other health values nor the utilization data.

        Args:
            gpu_uuid: The UUID of the GPU.
            name: The name that identifies the query.
            nvml_call: The NVML function to call.
            *args: The arguments of ``nvml_call``.

        Returns:
            What ``nvml_call`` returned, or None if it failed or if the GPU is
            known not to support it.
        """
        unsupported_queries = self._health_unsupported_queries.setdefault(
            gpu_uuid, set()
        )
        if name in unsupported_queries:
            return None
        try:
            return nvml_call(*args)
        except Exception as e:
            if getattr(e, "value", None) in (
                self._pynvml.NVML_ERROR_NOT_SUPPORTED,
                self._pynvml.NVML_ERROR_FUNCTION_NOT_FOUND,
            ):
                # Neither the device nor the driver changes while the agent
                # runs, so don't ask again.
                unsupported_queries.add(name)
            else:
                self._health_failed_queries.add(name)
                self._count_collection_error("health", e)
                logger.debug(
                    f"Failed to retrieve GPU health value {name} of GPU "
                    f"{gpu_uuid}: {e}"
                )
            return None

    def _get_clock_event_reasons(self, gpu_handle: Any) -> int:
        """Get the bitmask of the reasons the GPU clocks are currently reduced."""
        try:
            return self._pynvml.nvmlDeviceGetCurrentClocksEventReasons(gpu_handle)
        except self._pynvml.NVMLError as e:
            if getattr(e, "value", None) != self._pynvml.NVML_ERROR_FUNCTION_NOT_FOUND:
                raise
        # Older drivers have this API only under its previous name. The
        # reason bits are the same.
        return self._pynvml.nvmlDeviceGetCurrentClocksThrottleReasons(gpu_handle)

    def _forget_health_of_missing_gpus(self) -> None:
        """Drop the cached health state of GPUs that this cycle didn't report."""
        for cache in (self._health_cache, self._health_unsupported_queries):
            for gpu_uuid in set(cache) - self._health_uuids_this_cycle:
                del cache[gpu_uuid]


class AmdGpuProvider(GpuProvider):
    """AMD GPU provider using pyamdsmi."""

    def __init__(self):
        super().__init__()
        self._pyamdsmi = None

    def get_provider_name(self) -> GpuProviderType:
        return GpuProviderType.AMD

    def is_available(self) -> bool:
        """Check if AMD GPUs are available."""
        try:
            import ray._private.thirdparty.pyamdsmi as pyamdsmi

            pyamdsmi.smi_initialize()
            pyamdsmi.smi_shutdown()
            return True
        except Exception as e:
            logger.debug(f"AMD GPU not available: {e}")
            return False

    def _initialize(self) -> bool:
        """Initialize the AMD GPU provider."""
        if self._initialized:
            return True

        try:
            import ray._private.thirdparty.pyamdsmi as pyamdsmi

            self._pyamdsmi = pyamdsmi
            self._pyamdsmi.smi_initialize()
            self._initialized = True
            return True
        except Exception as e:
            self._count_collection_error("init", e)
            logger.debug(f"Failed to initialize AMD GPU provider: {e}")
            return False

    def _shutdown(self):
        """Shutdown the AMD GPU provider."""
        if self._initialized and self._pyamdsmi:
            try:
                self._pyamdsmi.smi_shutdown()
            except Exception as e:
                logger.debug(f"Error shutting down AMD GPU provider: {e}")
            finally:
                self._initialized = False

    def get_gpu_utilization(self) -> List[GpuUtilizationInfo]:
        """Get GPU utilization information for all AMD GPUs."""
        if not self._initialized:
            if not self._initialize():
                return []

        gpu_utilizations = []

        try:
            num_gpus = self._pyamdsmi.smi_get_device_count()
            processes = self._pyamdsmi.smi_get_device_compute_process()

            for i in range(num_gpus):
                try:
                    utilization = self._pyamdsmi.smi_get_device_utilization(
                        i, raise_errors=True
                    )
                except Exception as e:
                    self._count_collection_error(
                        "utilization", self._pyamdsmi.smi_get_error_name(e)
                    )
                    utilization = None

                # Get running processes
                processes_pids = {}
                for process in self._pyamdsmi.smi_get_compute_process_info_by_device(
                    i, processes
                ):
                    if process.vram_usage:
                        processes_pids[int(process.process_id)] = ProcessGPUInfo(
                            pid=int(process.process_id),
                            gpu_memory_usage=int(process.vram_usage) // MB,
                            gpu_utilization=None,
                        )

                # Optional: power in milliwatts (AMD returns watts)
                power_mw = None
                try:
                    power_watts = self._pyamdsmi.smi_get_device_average_power(i)
                    if power_watts >= 0:
                        power_mw = int(power_watts * 1000)
                except Exception as e:
                    self._count_collection_error("power", e)
                    logger.debug(f"Failed to retrieve AMD GPU power: {e}")

                info = GpuUtilizationInfo(
                    index=i,
                    name=self._decode(self._pyamdsmi.smi_get_device_name(i)),
                    uuid=self._pyamdsmi.smi_get_device_unique_id(i),
                    utilization_gpu=utilization,
                    memory_used=int(self._pyamdsmi.smi_get_device_memory_used(i)) // MB,
                    memory_total=int(self._pyamdsmi.smi_get_device_memory_total(i))
                    // MB,
                    processes_pids=processes_pids,
                    power_mw=power_mw,
                    temperature_c=None,  # not exposed in vendored pyamdsmi
                )
                gpu_utilizations.append(info)

        except Exception as e:
            self._count_collection_error("gpu_usage", e)
            logger.warning(f"Error getting AMD GPU utilization: {e}")
        finally:
            self._shutdown()

        return gpu_utilizations


class GpuMetricProvider:
    """Provider class for GPU metrics collection."""

    def __init__(self, enable_metric_report: bool = True):
        self._provider: Optional[GpuProvider] = None
        self._enable_metric_report = enable_metric_report
        self._providers = (
            [NvidiaGpuProvider(), AmdGpuProvider()] if enable_metric_report else []
        )
        self._initialized = False

    def initialize(self) -> bool:
        """Initialize the GPU metric provider by detecting available GPU providers."""
        if not self._enable_metric_report:
            self._initialized = True
            return False

        if self._initialized:
            return True

        self._provider = self._detect_gpu_provider()

        if self._provider is None:
            # Check if we should disable GPU check entirely
            try:
                # Try NVIDIA first to check for the specific error condition
                nvidia_provider = NvidiaGpuProvider()
                nvidia_provider._initialize()
            except Exception as e:
                if self._should_disable_gpu_check(e):
                    self._enable_metric_report = False
        else:
            logger.info(f"Using GPU Provider: {type(self._provider).__name__}")

        self._initialized = True
        return self._provider is not None

    def _detect_gpu_provider(self) -> Optional[GpuProvider]:
        """Detect and return the first available GPU provider."""
        for provider in self._providers:
            if provider.is_available():
                return provider
        return None

    def _should_disable_gpu_check(self, nvidia_error: Exception) -> bool:
        """Check if we should disable GPU usage check based on the error.

        On machines without GPUs, pynvml.nvmlInit() can run subprocesses that
        spew to stderr. Then with log_to_driver=True, we get log spew from every
        single raylet. To avoid this, disable the GPU usage check on certain errors.

        See: https://github.com/ray-project/ray/issues/14305
        """
        if type(nvidia_error).__name__ != "NVMLError_DriverNotLoaded":
            return False

        try:
            result = subprocess.check_output(
                "cat /sys/module/amdgpu/initstate |grep live",
                shell=True,
                stderr=subprocess.DEVNULL,
            )
            # If AMD GPU module is not live and NVIDIA driver not loaded,
            # disable GPU check
            return len(str(result)) == 0
        except Exception:
            return False

    def get_gpu_usage(self) -> List[GpuUtilizationInfo]:
        """Get GPU usage information from the available provider."""
        if not self._enable_metric_report:
            return []

        if not self._initialized:
            self.initialize()

        if self._provider is None:
            return []

        try:
            gpu_info_list = self._provider.get_gpu_utilization()
            return gpu_info_list  # Return TypedDict instances directly
        except Exception as e:
            logger.debug(
                f"Error getting GPU usage from {self._provider.get_provider_name().value}: {e}"
            )
            return []

    def get_provider_name(self) -> Optional[str]:
        """Get the name of the current GPU provider."""
        return self._provider.get_provider_name().value if self._provider else None

    def drain_collection_errors(self) -> Dict[Tuple[str, str], int]:
        """Return and reset the active provider's failed reads (empty if none)."""
        if self._provider is None:
            return {}
        return self._provider.drain_collection_errors()

    def is_metric_report_enabled(self) -> bool:
        """Check if GPU metric reporting is enabled."""
        return self._enable_metric_report
