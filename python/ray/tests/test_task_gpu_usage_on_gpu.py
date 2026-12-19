"""The GPU usage that Ray measures for tasks, on a machine with an NVIDIA GPU."""

import sys
import time

import pytest
import torch

import ray
from ray._common.network_utils import build_address
from ray._common.test_utils import fetch_prometheus_metrics, wait_for_condition
from ray.util.state import list_tasks

GiB = 1024**3


@pytest.fixture
def ray_with_usage():
    ray.init(
        num_cpus=4,
        num_gpus=1,
        _system_config={
            "enable_task_resource_usage": True,
            "metrics_report_interval_ms": 1000,
        },
    )
    yield
    ray.shutdown()


def _usage(name: str) -> dict:
    """The usage that the state API shows for the finished task called ``name``."""
    tasks = []

    def finished():
        tasks[:] = list_tasks(
            address=ray.get_runtime_context().gcs_address,
            filters=[("name", "=", name), ("state", "=", "FINISHED")],
            detail=True,
        )
        return len(tasks) == 1

    wait_for_condition(finished, timeout=30)
    return tasks[0]["resource_usage"] or {}


def _keep_busy(seconds: float):
    """Run kernels back to back on the GPU."""
    x = torch.randn(4096, 4096, device="cuda")
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        x = torch.nn.functional.normalize(x @ x)
        torch.cuda.synchronize()


GPU_FIELDS = [
    "gpu_utilization_percent",
    "start_gpu_memory_bytes",
    "peak_gpu_memory_bytes",
]


@pytest.mark.skipif(not torch.cuda.is_available(), reason="Needs an NVIDIA GPU.")
def test_measures_the_gpus_of_a_task(ray_with_usage):
    @ray.remote(num_gpus=1)
    def uses_gpu():
        data = torch.ones(2 * GiB, dtype=torch.uint8, device="cuda")
        _keep_busy(3)
        return int(data[0])

    @ray.remote(num_gpus=1)
    def idles_on_gpu():
        torch.ones(1, device="cuda")  # Creates the CUDA context.
        time.sleep(3)

    assert ray.get(uses_gpu.remote()) == 1
    ray.get(idles_on_gpu.remote())

    usage = _usage("uses_gpu")
    assert usage["gpu_utilization_percent"] > 50
    assert usage["peak_gpu_memory_bytes"] - usage["start_gpu_memory_bytes"] >= 2 * GiB

    assert _usage("idles_on_gpu")["gpu_utilization_percent"] < 10

    # The owner records the histograms by task name.
    node = ray.nodes()[0]
    address = build_address(node["NodeManagerAddress"], node["MetricsExportPort"])

    def recorded():
        samples = fetch_prometheus_metrics([address])
        return {
            sample.labels["Name"]: sample.value
            for sample in samples.get("ray_task_gpu_utilization_percent_count", [])
        }

    wait_for_condition(lambda: recorded() == {"uses_gpu": 1, "idles_on_gpu": 1})


@pytest.mark.skipif(not torch.cuda.is_available(), reason="Needs an NVIDIA GPU.")
def test_reports_no_gpus_for_other_tasks(ray_with_usage):
    @ray.remote(num_gpus=0.5)
    def shares_gpu():
        torch.ones(1, device="cuda")
        time.sleep(2)

    @ray.remote
    def uses_cpu():
        time.sleep(2)

    @ray.remote(num_gpus=1)
    def too_short_to_sample():
        time.sleep(0.5)

    ray.get([shares_gpu.remote(), uses_cpu.remote(), too_short_to_sample.remote()])
    for name in ["shares_gpu", "uses_cpu", "too_short_to_sample"]:
        usage = _usage(name)
        assert "avg_cpu_cores" in usage, name
        assert not set(GPU_FIELDS) & set(usage), name


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
