"""Measures the GPUs of normal tasks for RAY_enable_task_resource_usage.

The core worker measures a task's CPU, memory and disk. This module adds the GPUs of a
task that requested whole NVIDIA GPUs, which the core worker can't read itself. The task's
thread reads the devices when the task starts and ends, and a thread of this module reads
them about once a second in between.
"""

import logging
import statistics
import threading
import time
from typing import Callable, List, Optional, Tuple

logger = logging.getLogger(__name__)

# How often the thread reads the devices while a task runs. The driver keeps several
# seconds of utilization samples, so no sample is lost between two reads.
SAMPLE_INTERVAL_S = 1.0
# If two reads are further apart, for example because the task held the GIL, the task
# reports no GPU values: the driver might have dropped samples, and a peak of memory
# could fall between the reads.
MAX_READ_GAP_S = 5.0

# For each device, the bytes of memory in use and the utilization samples that the device
# took since the previous read, oldest first, as (timestamp in microseconds, percent).
DeviceReadings = List[Tuple[int, List[Tuple[int, int]]]]
DeviceReader = Callable[[List[str]], Optional[DeviceReadings]]


def _sample_period(samples: List[Tuple[int, int]]) -> Optional[float]:
    """The median time between two of the samples, or None for fewer than two. Unlike
    the shortest, it doesn't change if the driver takes one sample a little early."""
    gaps = [b[0] - a[0] for a, b in zip(samples, samples[1:]) if b[0] > a[0]]
    return statistics.median(gaps) if gaps else None


class TaskGpuSampler:
    """Reads the devices of the running task, one task at a time.

    The thread that runs tasks calls start and finish, and a thread of this class reads
    the devices in between.
    """

    def __init__(self, make_reader: Callable[[], DeviceReader]):
        """Create a sampler, whose thread starts with the first task.

        Args:
            make_reader: Creates the function that reads devices, when the first task
                starts.
        """
        self._make_reader = make_reader
        self._read_devices: Optional[DeviceReader] = None
        self._cond = threading.Condition()
        self._thread: Optional[threading.Thread] = None
        # The devices of the running task, or None if no task is being measured.
        self._device_ids: Optional[List[str]] = None
        # Counts the tasks, so that the thread doesn't take a reading meant for one
        # task in the next.
        self._task_count = 0
        self._num_reads = 0
        self._last_read_time = 0.0
        self._start_memory = 0
        self._peak_memory = 0
        # For each device, the sum and number of its utilization samples.
        self._utilization_sums: List[int] = []
        self._num_utilization_samples: List[int] = []
        # For each device, the newest sample so far and the time between samples, to
        # notice samples that the driver dropped.
        self._last_sample_time: List[Optional[int]] = []
        self._sample_period: List[Optional[float]] = []
        self._failed = False

    def start(self, device_ids: List[str]) -> bool:
        """Start measuring a task on these devices.

        Args:
            device_ids: The CUDA IDs of the task's GPUs.

        Returns:
            False if the devices can't be read, so the task isn't measured.
        """
        with self._cond:
            readings = self._read(device_ids)
            if readings is None:
                return False
            self._device_ids = device_ids
            self._task_count += 1
            self._num_reads = 0
            self._last_read_time = time.monotonic()
            self._start_memory = self._peak_memory = sum(m for m, _ in readings)
            # The samples are from before the task, so they're left out, but the next
            # ones should continue from them.
            self._last_sample_time = [s[-1][0] if s else None for _, s in readings]
            self._sample_period = [_sample_period(s) for _, s in readings]
            self._utilization_sums = [0] * len(readings)
            self._num_utilization_samples = [0] * len(readings)
            self._failed = False
            if self._thread is None:
                self._thread = threading.Thread(
                    target=self._run, name="TaskGpuSampler", daemon=True
                )
                self._thread.start()
            self._cond.notify()
        return True

    def finish(self) -> Optional[Tuple[float, int, int]]:
        """Stop measuring the task.

        Returns:
            The utilization in percent, averaged over each device's samples and then
            over the devices, and the memory in use at the start and the peak, in
            bytes. None if the thread didn't read the devices while the task ran, if a
            device took no utilization sample, if a read failed, if two reads were more
            than MAX_READ_GAP_S apart, or if the driver dropped samples.
        """
        with self._cond:
            read_while_running = self._num_reads > 0
            if self._device_ids is not None and read_while_running and not self._failed:
                self._add(self._read(self._device_ids))
            counts = self._num_utilization_samples
            measured = (
                read_while_running
                and not self._failed
                and bool(counts)
                and all(count > 0 for count in counts)
            )
            self._device_ids = None
            self._cond.notify()
            if not measured:
                return None
            averages = [
                total / count for total, count in zip(self._utilization_sums, counts)
            ]
            return (
                sum(averages) / len(averages),
                self._start_memory,
                self._peak_memory,
            )

    def _read(self, device_ids: List[str]) -> Optional[DeviceReadings]:
        if self._read_devices is None:
            try:
                self._read_devices = self._make_reader()
            except Exception as e:
                logger.debug(f"Failed to start reading GPUs: {e}")
                self._read_devices = lambda device_ids: None
        return self._read_devices(device_ids)

    def _add(self, readings: Optional[DeviceReadings]):
        now = time.monotonic()
        if readings is None or now - self._last_read_time > MAX_READ_GAP_S:
            # A device could have been busy while it couldn't be read.
            self._failed = True
            return
        for device, (_, samples) in enumerate(readings):
            if not samples:
                continue
            period = _sample_period(samples) or self._sample_period[device]
            last = self._last_sample_time[device]
            if (
                last is not None
                and period is not None
                and samples[0][0] - last > 2 * period
            ):
                # The driver dropped samples since the previous read.
                self._failed = True
                return
            self._last_sample_time[device] = samples[-1][0]
            self._sample_period[device] = period
        self._last_read_time = now
        self._num_reads += 1
        self._peak_memory = max(self._peak_memory, sum(m for m, _ in readings))
        for device, (_, samples) in enumerate(readings):
            self._utilization_sums[device] += sum(percent for _, percent in samples)
            self._num_utilization_samples[device] += len(samples)

    def _run(self):
        with self._cond:
            while True:
                if self._device_ids is None:
                    self._cond.wait()
                    continue
                task_count = self._task_count
                self._cond.wait(SAMPLE_INTERVAL_S)
                if (
                    self._device_ids is not None
                    and self._task_count == task_count
                    and not self._failed
                ):
                    self._add(self._read(self._device_ids))


def _make_nvidia_reader() -> DeviceReader:
    from ray.dashboard.modules.reporter.gpu_providers import NvidiaGpuProvider

    # The provider remembers the devices that it couldn't read, so that later tasks on
    # them give up at once.
    return NvidiaGpuProvider().read_devices


_sampler: Optional[TaskGpuSampler] = None
_sampler_lock = threading.Lock()


def start_task(num_gpus: int) -> Optional[TaskGpuSampler]:
    """Start measuring the GPUs of the normal task that is starting.

    The first task in a worker also starts NVML, which takes tens of milliseconds.

    Args:
        num_gpus: The number of whole GPUs that the task requested.

    Returns:
        The sampler to call finish on when the task ends, or None if the task's GPUs
        can't be measured.
    """
    global _sampler
    try:
        import ray
        from ray._private.accelerators.nvidia_gpu import (
            NOSET_CUDA_VISIBLE_DEVICES_ENV_VAR,
        )
        from ray._private.ray_constants import env_bool

        if env_bool(NOSET_CUDA_VISIBLE_DEVICES_ENV_VAR, False):
            # The task can use any GPU, so its usage might not be on the ones it got.
            return None
        device_ids = ray.get_runtime_context().get_accelerator_ids().get("GPU", [])
        if len(device_ids) != num_gpus:
            return None
        with _sampler_lock:
            if _sampler is None:
                _sampler = TaskGpuSampler(_make_nvidia_reader)
        if _sampler.start([str(d) for d in device_ids]):
            return _sampler
    except Exception as e:
        # Never fail a task because its GPUs couldn't be measured.
        logger.debug(f"Failed to measure the GPUs of a task: {e}")
    return None
