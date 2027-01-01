import os
import subprocess
import sys

import pytest

import ray
from ray._raylet import GcsClient
from ray.dashboard.modules.job.job_manager import JobManager

import psutil

TEST_NAMESPACE = "jobs_test_namespace"


def create_ray_cluster(_tracing_startup_hook=None):
    return ray.init(
        num_cpus=16,
        num_gpus=1,
        resources={"Custom": 1},
        namespace=TEST_NAMESPACE,
        log_to_driver=True,
        _tracing_startup_hook=_tracing_startup_hook,
    )


def create_job_manager(ray_cluster, tmp_path):
    address_info = ray_cluster
    gcs_client = GcsClient(address=address_info["gcs_address"])
    return JobManager(gcs_client, tmp_path)


def _driver_script_path(file_name: str) -> str:
    return os.path.join(
        os.path.dirname(__file__), "subprocess_driver_scripts", file_name
    )


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport():
    report = (yield).get_result()
    if report.when == "call" and report.failed and sys.platform == "darwin":
        report.sections.append(("Job process stacks", _job_process_stacks()))


def _job_process_stacks() -> str:
    out = []
    for supervisor in psutil.Process().children(recursive=True):
        try:
            if not supervisor.cmdline()[0].startswith("ray::JobSupervisor"):
                continue
            for proc in [supervisor] + supervisor.children(recursive=True):
                sample = subprocess.run(
                    ["sample", str(proc.pid), "1", "-mayDie", "-file", "/dev/stdout"],
                    capture_output=True,
                    text=True,
                    timeout=30,
                ).stdout
                graph = sample.partition("Call graph:")[2].partition("\n\n")[0]
                frames = [f for f in graph.splitlines() if f and "(in python" not in f]
                out += [f"--- pid {proc.pid} {proc.name()}"] + frames
        except (IndexError, OSError, psutil.Error, subprocess.SubprocessError):
            continue
    return "\n".join(out)
