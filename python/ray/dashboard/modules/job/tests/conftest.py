import faulthandler
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from typing import List

import pytest

import ray
from ray._raylet import GcsClient
from ray.dashboard.modules.job.job_manager import JobManager

import psutil

TEST_NAMESPACE = "jobs_test_namespace"

_STACK_DUMP_INTERVAL_S = 5
_MAX_STACK_DUMPS = 3
_MAX_LINES_PER_PROCESS = 300
_MAX_JOB_LOG_LINES = 50

_stack_dumps_key = pytest.StashKey[str]()
_stderr_fd = None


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


def pytest_configure(config):
    global _stderr_fd
    _stderr_fd = os.dup(sys.__stderr__.fileno())


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_call(item):
    # A test stuck in native code never runs pytest-timeout's signal handler, so
    # print every thread's stack when Bazel terminates it.
    on_sigterm = sys.platform != "win32"
    if on_sigterm:
        faulthandler.register(
            signal.SIGTERM, file=_stderr_fd, all_threads=True, chain=True
        )
    with tempfile.TemporaryFile("w+") as dumps:
        faulthandler.dump_traceback_later(
            _STACK_DUMP_INTERVAL_S, repeat=True, file=dumps
        )
        try:
            yield
        finally:
            faulthandler.cancel_dump_traceback_later()
            if on_sigterm:
                faulthandler.unregister(signal.SIGTERM)
            dumps.seek(0)
            item.stash[_stack_dumps_key] = dumps.read()


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    report = outcome.get_result()
    if report.when != "call" or not report.failed:
        return
    for title, section in [
        (f"Test process stacks, every {_STACK_DUMP_INTERVAL_S}s", _test_stacks),
        ("Job driver logs", _job_driver_logs),
        ("Job process stacks", _job_process_stacks),
    ]:
        try:
            text = section(item)
        except Exception as e:
            text = repr(e)
        report.sections.append((title, text))


def _test_stacks(item: pytest.Item) -> str:
    dumps = item.stash.get(_stack_dumps_key, "").split("Timeout (")[1:]
    return "".join("Timeout (" + d for d in dumps[-_MAX_STACK_DUMPS:])


def _job_driver_logs(item: pytest.Item) -> str:
    node = ray._private.worker._global_node
    if node is None:
        return "Not connected to a Ray cluster."
    logs_dir = node.get_logs_dir_path()
    out = []
    for name in sorted(os.listdir(logs_dir)):
        if name.startswith("job-driver-"):
            with open(os.path.join(logs_dir, name), errors="replace") as f:
                tail = f.read().splitlines()[-_MAX_JOB_LOG_LINES:]
            out.append(f"--- {name}\n" + "\n".join(tail))
    return "\n".join(out) or f"No job driver logs in {logs_dir}."


def _job_process_stacks(item: pytest.Item) -> str:
    procs = []
    for proc in psutil.Process().children(recursive=True):
        try:
            title = proc.cmdline()[:1]
        except psutil.Error:
            continue
        if title and title[0].startswith("ray::JobSupervisor"):
            procs.append(proc)
            procs.extend(proc.children(recursive=True))
    return "\n".join(map(_process_stack, procs)) or "No job supervisor processes."


def _process_stack(proc: psutil.Process) -> str:
    try:
        header = f"--- pid {proc.pid} {proc.name()}"
    except Exception as e:
        return f"--- pid {proc.pid}: {e!r}"
    try:
        if sys.platform == "darwin":
            lines = _sample(proc.pid)
        elif shutil.which("py-spy"):
            out = subprocess.run(
                ["py-spy", "dump", "--native", "--pid", str(proc.pid)],
                capture_output=True,
                text=True,
                timeout=30,
            )
            lines = [
                line
                for line in (out.stdout + out.stderr).splitlines()
                if not line.startswith("Process ")
            ]
        else:
            lines = ["No stack tool available."]
    except Exception as e:
        lines = [repr(e)]
    return "\n".join([header] + lines[:_MAX_LINES_PER_PROCESS])


def _sample(pid: int) -> List[str]:
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "sample.txt")
        subprocess.run(
            ["sample", str(pid), "1", "-mayDie", "-file", path],
            capture_output=True,
            timeout=30,
        )
        if not os.path.exists(path):
            return ["sample produced no output."]
        with open(path, errors="replace") as f:
            text = f.read()
    graph = text.partition("Call graph:")[2].partition("Total number in stack")[0]
    return [
        line
        for line in graph.splitlines()
        if line.strip() and "(in python" not in line and "(in libpython" not in line
    ]
