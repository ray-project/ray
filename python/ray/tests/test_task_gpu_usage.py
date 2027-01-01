"""Unit tests of the sampler that measures the GPUs of a task, with fake devices."""

import sys
import threading
import time
from types import SimpleNamespace

import pytest

import ray
from ray._common.test_utils import wait_for_condition
from ray._private import task_gpu_usage
from ray._private.accelerators import (
    AMDGPUAcceleratorManager,
    NvidiaGPUAcceleratorManager,
)
from ray._private.task_gpu_usage import TaskGpuSampler

# The time between two utilization samples of the fake devices, in microseconds.
PERIOD_US = 100_000


class FakeDevices:
    """Devices whose memory and utilization a test sets. Each read returns two new
    utilization samples per device, as a driver that samples twice between reads."""

    def __init__(self, **devices):
        # Device ID to (memory in use, utilization of each new sample).
        self.devices = devices
        self.fail = False
        self.num_reads = 0
        self.clock_us = 1_000_000
        self._lock = threading.Lock()

    def __call__(self, device_ids):
        with self._lock:
            self.num_reads += 1
            if self.fail:
                return None
            times = [self.clock_us + PERIOD_US, self.clock_us + 2 * PERIOD_US]
            self.clock_us += 2 * PERIOD_US
            return [
                (memory, [(t, utilization) for t in times])
                for memory, utilization in (self.devices[d] for d in device_ids)
            ]

    def set(self, **devices):
        with self._lock:
            self.devices.update(devices)

    def drop_samples(self):
        """Make the driver drop samples, as if its buffer overflowed between reads."""
        with self._lock:
            self.clock_us += 10 * PERIOD_US


@pytest.fixture
def fast_sampling(monkeypatch):
    monkeypatch.setattr(task_gpu_usage, "SAMPLE_INTERVAL_S", 0.01)


def _wait_for_reads(devices, num_reads):
    target = devices.num_reads + num_reads
    wait_for_condition(lambda: devices.num_reads >= target, timeout=10)


def test_reports_nothing_without_a_read_while_the_task_ran():
    devices = FakeDevices(d0=(100, 50))
    sampler = TaskGpuSampler(devices)
    assert sampler.start(["d0"])
    assert sampler.finish() is None


def test_keeps_the_start_and_peak_memory_and_averages_samples(fast_sampling):
    devices = FakeDevices(d0=(100, 0))
    sampler = TaskGpuSampler(devices)
    assert sampler.start(["d0"])
    devices.set(d0=(500, 80))
    _wait_for_reads(devices, 2)
    devices.set(d0=(300, 40))
    _wait_for_reads(devices, 2)
    utilization, start_memory, peak_memory = sampler.finish()
    assert start_memory == 100
    assert peak_memory == 500
    # The samples of the read at the start are from before the task, so they're left
    # out.
    assert 40 < utilization < 80


def _scripted(readings):
    """A reader that returns the given readings in turn, then no new samples, and an
    event that's set once it has returned them all."""
    readings = iter(readings)
    read_all = threading.Event()
    last = None

    def read(device_ids):
        nonlocal last
        reading = next(readings, None)
        if reading is None:
            read_all.set()
            return [(memory, []) for memory, _ in last]
        last = reading
        return reading

    return read, read_all


def test_averages_each_device_then_the_devices(fast_sampling):
    # The first read is at the start, so its samples are from before the task.
    read, read_all = _scripted(
        [
            [(100, [(100, 0), (200, 0)]), (300, [(100, 0)])],
            [(100, [(300, 20), (400, 40)]), (300, [(300, 60)])],
            [(100, [(500, 80)]), (300, [])],
        ]
    )
    sampler = TaskGpuSampler(read)
    assert sampler.start(["d0", "d1"])
    assert read_all.wait(10)
    # d0 took 3 samples and d1 one, and each device counts the same.
    assert sampler.finish() == (((20 + 40 + 80) / 3 + 60) / 2, 400, 400)


def test_reports_nothing_if_a_device_took_no_sample(fast_sampling):
    read, read_all = _scripted(
        [
            [(100, [(100, 0)]), (300, [(100, 0)])],
            [(100, [(200, 50), (300, 50)]), (300, [])],
        ]
    )
    sampler = TaskGpuSampler(read)
    assert sampler.start(["d0", "d1"])
    assert read_all.wait(10)
    assert sampler.finish() is None


def test_a_sample_taken_early_doesnt_look_like_dropped_samples(fast_sampling):
    # Samples every 100 us, except one 60 us early. The gap to the next read's first
    # sample is the usual one.
    read, read_all = _scripted(
        [
            [(100, [(0, 0), (100, 0), (200, 0)])],
            [(100, [(300, 10), (340, 10), (500, 10)])],
            [(100, [(600, 30), (700, 30)])],
        ]
    )
    sampler = TaskGpuSampler(read)
    assert sampler.start(["d0"])
    assert read_all.wait(10)
    assert sampler.finish() == (18, 100, 100)


def test_reports_nothing_without_a_utilization_sample(fast_sampling):
    reads = []

    def read(device_ids):
        reads.append(1)
        return [(100, [])]

    sampler = TaskGpuSampler(read)
    assert sampler.start(["d0"])
    wait_for_condition(lambda: len(reads) >= 3, timeout=10)
    assert sampler.finish() is None


def test_reports_nothing_if_a_read_fails(fast_sampling):
    devices = FakeDevices(d0=(100, 20))
    sampler = TaskGpuSampler(devices)
    assert sampler.start(["d0"])
    _wait_for_reads(devices, 1)
    devices.fail = True
    _wait_for_reads(devices, 1)
    devices.fail = False
    assert sampler.finish() is None

    # The next task is measured again.
    assert sampler.start(["d0"])
    _wait_for_reads(devices, 1)
    assert sampler.finish() == (20, 100, 100)


def test_reports_nothing_if_the_driver_dropped_samples(fast_sampling):
    devices = FakeDevices(d0=(100, 20))
    sampler = TaskGpuSampler(devices)
    assert sampler.start(["d0"])
    _wait_for_reads(devices, 1)
    devices.drop_samples()
    # The read after the drop notices it, and the sampler stops reading for this task.
    _wait_for_reads(devices, 1)
    assert sampler.finish() is None


def test_doesnt_start_if_the_devices_cant_be_read():
    devices = FakeDevices(d0=(100, 20))
    devices.fail = True
    sampler = TaskGpuSampler(devices)
    assert not sampler.start(["d0"])
    # No thread is started for devices that can't be read.
    assert sampler._thread is None


def test_a_short_task_right_after_another_one_isnt_read(monkeypatch):
    """A read that the thread waited for during one task doesn't count for the next
    one, which would let a task shorter than SAMPLE_INTERVAL_S report values."""
    monkeypatch.setattr(task_gpu_usage, "SAMPLE_INTERVAL_S", 0.5)
    devices = FakeDevices(d0=(100, 20))
    sampler = TaskGpuSampler(devices)
    for _ in range(3):
        assert sampler.start(["d0"])
        _wait_for_reads(devices, 1)
        assert sampler.finish() == (20, 100, 100)
        # Starts while the thread is still waiting to read for the task that ended.
        assert sampler.start(["d0"])
        time.sleep(0.1)
        assert sampler.finish() is None


def test_reports_nothing_if_reads_were_far_apart(monkeypatch):
    now = [100.0]
    monkeypatch.setattr(
        task_gpu_usage, "time", SimpleNamespace(monotonic=lambda: now[0])
    )
    monkeypatch.setattr(task_gpu_usage, "SAMPLE_INTERVAL_S", 1000)
    devices = FakeDevices(d0=(100, 20))
    sampler = TaskGpuSampler(devices)

    def run(gap_s):
        assert sampler.start(["d0"])
        now[0] += gap_s
        with sampler._cond:
            sampler._add(devices(["d0"]))  # What the thread does every second.
        now[0] += gap_s
        return sampler.finish()

    assert run(task_gpu_usage.MAX_READ_GAP_S) == (20, 100, 100)
    assert run(task_gpu_usage.MAX_READ_GAP_S + 1) is None


def test_reads_only_while_a_task_runs(fast_sampling):
    devices = FakeDevices(d0=(100, 20))
    sampler = TaskGpuSampler(devices)
    assert sampler.start(["d0"])
    _wait_for_reads(devices, 1)
    sampler.finish()
    num_reads = devices.num_reads
    time.sleep(0.2)
    assert devices.num_reads == num_reads


def _assign_gpus(monkeypatch, device_ids, manager=NvidiaGPUAcceleratorManager):
    monkeypatch.setattr(ray, "get_gpu_ids", lambda: device_ids)
    monkeypatch.setattr(
        task_gpu_usage, "get_accelerator_manager_for_resource", lambda name: manager
    )


def test_start_task_needs_the_gpus_that_the_task_requested(monkeypatch):
    devices = FakeDevices(**{"0": (100, 20), "1": (100, 20)})
    monkeypatch.setattr(task_gpu_usage, "_sampler", TaskGpuSampler(devices))
    _assign_gpus(monkeypatch, ["0"])
    assert task_gpu_usage.start_task(2) is None
    _assign_gpus(monkeypatch, ["0", "1"])
    sampler = task_gpu_usage.start_task(2)
    assert sampler is not None
    sampler.finish()


def test_start_task_measures_nothing_if_tasks_can_use_any_gpu(monkeypatch):
    devices = FakeDevices(**{"0": (100, 20)})
    monkeypatch.setattr(task_gpu_usage, "_sampler", TaskGpuSampler(devices))
    monkeypatch.setenv("RAY_EXPERIMENTAL_NOSET_CUDA_VISIBLE_DEVICES", "1")
    _assign_gpus(monkeypatch, ["0"])
    assert task_gpu_usage.start_task(1) is None
    assert devices.num_reads == 0


def test_start_task_measures_nothing_on_other_vendors_gpus(monkeypatch):
    devices = FakeDevices(**{"0": (100, 20)})
    monkeypatch.setattr(task_gpu_usage, "_sampler", TaskGpuSampler(devices))
    _assign_gpus(monkeypatch, ["0"], manager=AMDGPUAcceleratorManager)
    assert task_gpu_usage.start_task(1) is None
    assert devices.num_reads == 0


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
