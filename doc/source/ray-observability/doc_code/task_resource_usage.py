# __usage_setup_start__
import os

# Turn on the measurement before Ray starts. On a cluster, set this environment
# variable on every node before you run `ray start` instead.
os.environ["RAY_enable_task_resource_usage"] = "1"

import time

import ray

ray.init()


@ray.remote
def preprocess(size_mib: int) -> int:
    # Hold some memory, and keep a core busy for half a second.
    data = bytearray(size_mib * 1024 * 1024)
    end = time.monotonic() + 0.5
    while time.monotonic() < end:
        pass
    return len(data)


# __usage_setup_end__

# __usage_one_task_start__
from ray.util.state import get_task


def get_resource_usage(ref: ray.ObjectRef, timeout_s: float = 30) -> dict:
    """Return what the task that created ``ref`` used.

    Ray sends the usage to the state API with the task's final state, about a
    second after the task ends, so this function waits for it.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        attempts = get_task(ref) or []
        # get_task returns a list only if Ray retried the task.
        if not isinstance(attempts, list):
            attempts = [attempts]
        if attempts:
            last = max(attempts, key=lambda attempt: attempt.attempt_number)
            if last.state in ("FINISHED", "FAILED"):
                # A missing key means that Ray couldn't measure that value.
                return last.resource_usage or {}
        if time.monotonic() > deadline:
            raise TimeoutError(f"Task {ref.task_id().hex()} hasn't ended yet.")
        time.sleep(0.5)


ref = preprocess.remote(200)
ray.get(ref)
print(get_resource_usage(ref))
# __usage_one_task_end__

usage = get_resource_usage(ref)
assert usage["avg_cpu_cores"] > 0.5, usage
assert usage["peak_memory_bytes"] >= 200 * 1024 * 1024, usage

# __usage_refs_start__
import pandas as pd

refs = [preprocess.remote(size_mib) for size_mib in (100, 200, 300, 400)]
ray.get(refs)
usage = pd.DataFrame([get_resource_usage(ref) for ref in refs])
usage["peak_memory_mib"] = usage["peak_memory_bytes"] / 2**20
print(usage[["avg_cpu_cores", "peak_memory_mib"]].describe())
# __usage_refs_end__

assert len(usage) == 4, usage
assert usage["peak_memory_bytes"].min() >= 100 * 1024 * 1024, usage

# __usage_list_start__
from ray.util.state import list_tasks

job_id = ray.get_runtime_context().get_job_id()
tasks = list_tasks(
    filters=[("job_id", "=", job_id), ("name", "=", "preprocess")],
    # Only the detailed output includes resource_usage.
    detail=True,
    limit=10_000,
)
usage = pd.DataFrame(
    [
        {"task_id": task.task_id, **task.resource_usage}
        for task in tasks
        if task.resource_usage
    ]
)
p95_mib = usage["peak_memory_bytes"].quantile(0.95) / 2**20
print(f"95th percentile of peak memory: {p95_mib:.0f} MiB")
# __usage_list_end__

assert len(usage) == 5, usage
