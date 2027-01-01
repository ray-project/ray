import asyncio
import hashlib
import os
import subprocess
import sys
import threading
import time
from typing import Any, Dict, List, Optional

import numpy as np
import pytest

import ray
from ray._common.network_utils import build_address
from ray._common.test_utils import (
    fetch_prometheus_metrics,
    run_string_as_driver,
    wait_for_condition,
)
from ray._private.telemetry import metric_cardinality
from ray._private.telemetry.metric_cardinality import (
    ACTOR_RESOURCE_USAGE_METRICS,
    RESOURCE_USAGE_METRICS,
    TASK_RESOURCE_USAGE_METRICS,
    MetricCardinality,
)
from ray.util.placement_group import placement_group
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy
from ray.util.state import list_tasks

MB = 1024 * 1024
# The metrics that every measured task has, unlike the GPU ones.
CPU_AND_MEMORY_METRICS = [m for m in TASK_RESOURCE_USAGE_METRICS if "_gpu_" not in m]

# Workers can't import this module, so send them the functions that tasks call.
ray.cloudpickle.register_pickle_by_value(sys.modules[__name__])

pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Task resource usage is only measured on Linux."
)


@pytest.fixture(scope="module", autouse=True)
def _shutdown_ray():
    yield
    ray.shutdown()


@pytest.fixture
def ray_with_usage():
    """A cluster that measures tasks, shared by the tests in this module.

    test_off_by_default shuts it down, so start it again if needed.
    """
    if not ray.is_initialized():
        ray.init(
            num_cpus=4,
            _system_config={
                "enable_task_resource_usage": True,
                "metrics_report_interval_ms": 1000,
            },
        )


def _scrape() -> Dict[str, List[Any]]:
    node = ray.nodes()[0]
    address = build_address(node["NodeManagerAddress"], node["MetricsExportPort"])
    return fetch_prometheus_metrics([address])


def _samples(*suffixes: str) -> Dict[str, Dict[str, Dict[str, float]]]:
    """Return the value of each task resource usage metric by suffix and task name,
    all from one scrape."""
    samples = _scrape()
    result = {}
    for suffix in suffixes:
        result[suffix] = {}
        for metric in TASK_RESOURCE_USAGE_METRICS:
            result[suffix][metric] = {}
            for sample in samples.get(f"ray_{metric}_{suffix}", []):
                # The agent merges the series of all workers.
                assert "WorkerId" not in sample.labels
                name = sample.labels["Name"]
                assert name not in result[suffix][metric]
                result[suffix][metric][name] = sample.value
    return result


@ray.remote
def _marker():
    time.sleep(0.3)


def _wait_until_exported():
    """Wait until the usage of every task that finished so far is exported."""
    name = f"marker_{time.time_ns()}"
    ray.get(_marker.options(name=name).remote())
    wait_for_condition(
        lambda: name in _samples("count")["count"]["task_cpu_cores_avg"], timeout=30
    )


def _usage(name: str) -> Dict[str, Optional[float]]:
    """Return the mean of each metric for the tasks called ``name``.

    The value is None if nothing was reported.
    """
    _wait_until_exported()
    samples = _samples("sum", "count")
    sums, counts = samples["sum"], samples["count"]
    return {
        metric: sums[metric][name] / counts[metric][name]
        if name in counts[metric]
        else None
        for metric in TASK_RESOURCE_USAGE_METRICS
    }


def _use_cpu(seconds: float):
    data = b"x" * MB
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        hashlib.sha256(data)  # Releases the GIL.


def test_cpu(ray_with_usage):
    @ray.remote
    def busy():
        _use_cpu(2)

    @ray.remote
    def idle():
        time.sleep(2)

    @ray.remote(num_cpus=4)
    def busy_threads():
        threads = [threading.Thread(target=_use_cpu, args=(2,)) for _ in range(3)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

    ray.get([busy.remote(), idle.remote()])
    ray.get(busy_threads.remote())
    assert 0.7 < _usage("busy")["task_cpu_cores_avg"] < 1.3
    assert _usage("idle")["task_cpu_cores_avg"] < 0.2
    assert 1.7 < _usage("busy_threads")["task_cpu_cores_avg"] < 3.5


def _load_slowly():
    """Runs a child process and uses CPU, as importing a large library can."""
    subprocess.run([sys.executable, "-c", "pass"], check=True)
    _use_cpu(0.5)
    return "loaded"


class _LoadsSlowly:
    """Calls _load_slowly when a worker unpickles it, which happens when the worker
    loads a function that refers to it."""

    def __reduce__(self):
        return (_load_slowly, ())


def test_leaves_out_loading_the_function(ray_with_usage):
    loads_slowly = _LoadsSlowly()

    @ray.remote
    def sleeps_after_loading():
        assert loads_slowly == "loaded"
        time.sleep(0.5)

    ray.get(sleeps_after_loading.remote())
    usage = _usage("sleeps_after_loading")
    assert usage["task_cpu_cores_avg"] < 0.2
    # The child process ran before the task, so the memory values are there.
    assert usage["task_memory_peak_bytes"] is not None
    assert usage["task_cpu_cores_peak"] is not None


def test_peak_cpu_shows_demand_hidden_by_blocking(ray_with_usage):
    @ray.remote(num_cpus=0)
    def slow():
        time.sleep(3)

    @ray.remote
    def mostly_blocked():
        ray.get(slow.remote())
        _use_cpu(1.5)

    ray.get(mostly_blocked.remote())
    usage = _usage("mostly_blocked")
    assert usage["task_cpu_cores_avg"] < 0.6
    assert usage["task_cpu_cores_peak"] > 0.7


def test_memory_excludes_object_store(ray_with_usage):
    @ray.remote
    def allocates():
        data = np.ones(500 * MB, dtype=np.uint8)
        time.sleep(0.5)
        return len(data)

    @ray.remote
    def reads_object(data):
        # Touch every page of the object, which is mapped into the worker.
        total = int(data[::4096].sum())
        time.sleep(0.5)
        return total

    ray.get(allocates.remote())
    ray.get(reads_object.remote(ray.put(np.ones(500 * MB, dtype=np.uint8))))

    usage = _usage("allocates")
    assert 450 * MB < usage["task_memory_growth_bytes"] < 600 * MB
    assert usage["task_memory_peak_bytes"] > 500 * MB
    assert _usage("reads_object")["task_memory_growth_bytes"] < 100 * MB


def test_growth_excludes_memory_left_by_earlier_task(ray_with_usage):
    # Workers are only shared by tasks with the same runtime environment.
    runtime_env = {"env_vars": {"TEST_LEFTOVER": "1"}}

    # Each task needs all CPUs, so the second one waits for the worker of the first.
    @ray.remote(num_cpus=4, runtime_env=runtime_env)
    def leaks():
        import builtins

        builtins._leaked = np.ones(500 * MB, dtype=np.uint8)
        time.sleep(0.3)
        return os.getpid()

    @ray.remote(num_cpus=4, runtime_env=runtime_env)
    def small():
        time.sleep(0.5)
        return os.getpid()

    assert ray.get(leaks.remote()) == ray.get(small.remote())
    usage = _usage("small")
    assert usage["task_memory_peak_bytes"] > 500 * MB
    assert usage["task_memory_growth_bytes"] < 50 * MB

    # Prometheus estimates a percentile as if the values in a bucket were spread evenly
    # across it, so small growth needs small buckets for its percentiles to be small.
    buckets = {
        float(sample.labels["le"]): sample.value
        for sample in _scrape()["ray_task_memory_growth_bytes_bucket"]
        if sample.labels["Name"] == "small"
    }
    assert buckets[32 * MB] == buckets[float("inf")] == 1


def test_child_processes(ray_with_usage):
    use_cpu = "import time\nend = time.time() + 1.5\nwhile time.time() < end: pass"

    @ray.remote
    def waits_for_child():
        subprocess.run([sys.executable, "-c", use_cpu], check=True)

    @ray.remote(max_calls=1)
    def leaves_child():
        subprocess.Popen(["sleep", "30"])
        time.sleep(0.5)

    ray.get([waits_for_child.remote(), leaves_child.remote()])
    usage = _usage("waits_for_child")
    assert 0.6 < usage.pop("task_cpu_cores_avg") < 1.4
    # The child's share isn't known.
    assert set(usage.values()) == {None}
    assert set(_usage("leaves_child").values()) == {None}


def test_reports_nothing_for_other_tasks(ray_with_usage, tmp_path):
    @ray.remote
    def short():
        return os.getpid()

    @ray.remote(max_retries=0)
    def fails():
        time.sleep(0.3)
        raise ValueError

    @ray.remote
    def canceled(started):
        started.touch()
        time.sleep(60)

    first_workers = set(ray.get([short.remote() for _ in range(20)]))
    with pytest.raises(ValueError):
        ray.get(fails.remote())
    started = tmp_path / "started"
    ref = canceled.remote(started)
    wait_for_condition(started.exists)
    time.sleep(0.5)
    ray.cancel(ref)
    with pytest.raises(ray.exceptions.TaskCancelledError):
        ray.get(ref)

    _wait_until_exported()
    names = set(_samples("count")["count"]["task_cpu_cores_avg"])
    assert not names & {"fails", "canceled"}
    # Ray's own work for the first task in a worker can make even an empty task last
    # 100 ms. In a second round, only a worker that the first round didn't use, which
    # Ray may have started since, can report one.
    first_round = _samples("count")["count"]["task_cpu_cores_avg"].get("short", 0)
    second_workers = set(ray.get([short.remote() for _ in range(20)]))
    _wait_until_exported()
    second_round = (
        _samples("count")["count"]["task_cpu_cores_avg"].get("short", 0) - first_round
    )
    assert second_round <= len(second_workers - first_workers)


def test_actor(ray_with_usage):
    @ray.remote
    class Model:
        def __init__(self):
            # Loading a model leaves memory that every method starts with.
            self.weights = np.ones(200 * MB, dtype=np.uint8)
            _use_cpu(1)

        def predict(self):
            _use_cpu(1)

        def predict_large_batch(self):
            batch = np.ones(100 * MB, dtype=np.uint8)
            time.sleep(0.5)
            return batch.size

    model = Model.remote()
    ray.get(model.predict.remote())
    ray.get(model.predict_large_batch.remote())

    init = _usage("Model.__init__")
    assert 0.7 < init["task_cpu_cores_avg"] < 1.3
    assert init["task_memory_growth_bytes"] > 190 * MB
    predict = _usage("Model.predict")
    assert 0.7 < predict["task_cpu_cores_avg"] < 1.3
    assert predict["task_memory_growth_bytes"] < 20 * MB
    assert predict["task_memory_peak_bytes"] > 200 * MB
    large_batch = _usage("Model.predict_large_batch")
    assert large_batch["task_memory_growth_bytes"] > 90 * MB
    # The state API has each call's usage too.
    for name in ("Model.__init__", "Model.predict"):
        (usage,) = _task_usage(name)
        assert 0.7 < usage["avg_cpu_cores"] < 1.3


def test_actor_methods_that_run_at_the_same_time(ray_with_usage):
    @ray.remote(max_concurrency=2)
    class Threaded:
        def busy(self):
            _use_cpu(1)

    @ray.remote
    class Async:
        async def wait(self):
            await asyncio.sleep(1)

    threaded = Threaded.remote()
    ray.get([threaded.busy.remote() for _ in range(2)])
    async_actor = Async.remote()
    ray.get([async_actor.wait.remote() for _ in range(2)])

    _wait_until_exported()
    names = set(_samples("count")["count"]["task_cpu_cores_avg"])
    # Each call overlapped the other, so neither knows what it used.
    assert not names & {"Threaded.busy", "Async.wait"}
    assert _task_usage("Threaded.busy", num_tasks=2) == [None, None]


def test_actor_with_a_background_thread(ray_with_usage):
    @ray.remote
    class Trainer:
        def start(self):
            data = b"x" * MB
            self.stop_event = threading.Event()

            def train():
                while not self.stop_event.is_set():
                    hashlib.sha256(data)

            self.thread = threading.Thread(target=train)
            self.thread.start()

        def stop(self):
            self.stop_event.set()
            self.thread.join()

        def poll(self):
            time.sleep(0.3)

    def poll(trainer):
        time.sleep(0.3)
        ray.get(trainer.poll.remote())

    trainer = Trainer.remote()
    ray.get(trainer.start.remote())
    # Training runs between the calls, so it would be counted in them.
    poll(trainer)
    poll(trainer)
    ray.get(trainer.stop.remote())
    poll(trainer)
    poll(trainer)

    _wait_until_exported()
    assert _samples("count")["count"]["task_cpu_cores_avg"]["Trainer.poll"] == 2


def _actor_usage(class_name: str) -> Dict[str, float]:
    """Wait until an actor that exited has every metric, and return their means."""
    usage = {}

    def exported():
        samples = _scrape()
        for metric in ACTOR_RESOURCE_USAGE_METRICS:
            values = {}
            for suffix in ("sum", "count"):
                for sample in samples.get(f"ray_{metric}_{suffix}", []):
                    # The agent merges the series of all workers.
                    assert "WorkerId" not in sample.labels
                    if sample.labels["Name"] == class_name:
                        values[suffix] = sample.value
            if not values.get("count"):
                return False
            usage[metric] = values["sum"] / values["count"]
        return True

    wait_for_condition(exported, timeout=30)
    return usage


@pytest.mark.parametrize("kill", [True, False], ids=["killed", "out_of_scope"])
def test_whole_actor_with_overlapping_calls(ray_with_usage, kill):
    """An actor whose calls overlap reports its usage as a whole, by class name, also
    when it's killed with ray.kill."""

    class Base:
        def __init__(self):
            self.weights = np.ones(200 * MB, dtype=np.uint8)

        def busy(self):
            _use_cpu(3)

    name = "KilledActor" if kill else "OutOfScopeActor"
    actor_class = ray.remote(max_concurrency=2)(type(name, (Base,), {}))
    actor = actor_class.remote()
    ray.get([actor.busy.remote() for _ in range(2)])
    if kill:
        ray.kill(actor)
    del actor

    usage = _actor_usage(name)
    # Two threads that are busy at the same time.
    assert 1.2 < usage["actor_cpu_cores_avg"] < 2.5
    assert 1.5 < usage["actor_cpu_cores_peak"] < 2.7
    assert usage["actor_memory_peak_bytes"] > 200 * MB


def test_actor_whose_thread_stops_before_calls_come_back_to_back(
    ray_with_usage, tmp_path
):
    stop_file = str(tmp_path / "stop")

    @ray.remote
    class Warmer:
        def __init__(self):
            def warm_up():
                while not os.path.exists(stop_file):
                    pass

            threading.Thread(target=warm_up).start()

        def predict(self):
            time.sleep(0.2)

    warmer = Warmer.remote()
    ray.get(warmer.__ray_ready__.remote())
    # Ray checks the pause that follows while the thread keeps the worker busy.
    time.sleep(1)
    # The thread stops. Ray has checked this pause, and checks none until a call ends.
    open(stop_file, "w").close()
    time.sleep(0.5)
    # Queued at once, so no pause between them shows that the thread stopped.
    ray.get([warmer.predict.remote() for _ in range(10)])

    _wait_until_exported()
    assert _samples("count")["count"]["task_cpu_cores_avg"]["Warmer.predict"] == 10


def test_generator_and_single_use_worker(ray_with_usage):
    @ray.remote(num_returns="streaming")
    def generator():
        for i in range(3):
            time.sleep(0.2)
            yield i

    @ray.remote(max_calls=1)
    def single_use():
        time.sleep(0.3)

    # The metrics don't depend on task events.
    @ray.remote(enable_task_events=False)
    def without_events():
        time.sleep(0.3)

    assert [ray.get(ref) for ref in generator.remote()] == [0, 1, 2]
    ray.get([single_use.remote() for _ in range(3)])
    ray.get([without_events.remote() for _ in range(2)])
    usage = _usage("generator")
    assert None not in [usage[metric] for metric in CPU_AND_MEMORY_METRICS]
    counts = _samples("count")["count"]["task_cpu_cores_avg"]
    assert counts["single_use"] == 3
    assert counts["without_events"] == 2


def test_keeps_usage_of_a_driver_that_exits_right_away(ray_with_usage):
    run_string_as_driver(
        f"""
import time
import ray
ray.init(address="{ray.get_runtime_context().gcs_address}")

@ray.remote
def in_short_job():
    time.sleep(0.3)

ray.get([in_short_job.remote() for _ in range(8)])
"""
    )
    wait_for_condition(
        lambda: _samples("count")["count"]["task_cpu_cores_avg"].get("in_short_job")
        == 8,
        timeout=30,
    )


def _finished_tasks(name: str, num_tasks: int = 1) -> list:
    """Wait for the state API to have the final state of the tasks called ``name``."""
    tasks = []

    def finished():
        nonlocal tasks
        tasks = list_tasks(filters=[("name", "=", name)], detail=True)
        return len(tasks) == num_tasks and all(
            task.state in ("FINISHED", "FAILED") for task in tasks
        )

    wait_for_condition(finished, timeout=30)
    return tasks


def _task_usage(name: str, num_tasks: int = 1) -> List[Optional[dict]]:
    """Return the usage of each task called ``name`` from the state API."""
    return [task.resource_usage for task in _finished_tasks(name, num_tasks)]


def test_state_api(ray_with_usage, tmp_path):
    @ray.remote(max_retries=0)
    def writes_then_maybe_fails(path, fail):
        with open(path, "wb") as f:
            f.write(os.urandom(50 * MB))
            f.flush()
            os.fsync(f.fileno())
        _use_cpu(1)
        assert not fail

    @ray.remote
    def too_short():
        pass

    @ray.remote
    def canceled_while_busy(started):
        open(started, "w").close()
        _use_cpu(10)

    ray.get([too_short.options(name="warm_up").remote() for _ in range(8)])
    ref = writes_then_maybe_fails.options(name="writes").remote(
        str(tmp_path / "ok"), False
    )
    failed = writes_then_maybe_fails.options(name="fails_late").remote(
        str(tmp_path / "failed"), True
    )
    ray.get([ref, *[too_short.remote() for _ in range(20)]])
    with pytest.raises(AssertionError):
        ray.get(failed)
    started = tmp_path / "started"
    canceled_ref = canceled_while_busy.remote(str(started))
    wait_for_condition(started.exists)
    time.sleep(0.5)
    ray.cancel(canceled_ref)
    with pytest.raises(ray.exceptions.TaskCancelledError):
        ray.get(canceled_ref)

    # Unlike the metrics, the state API shows the usage of a failed task.
    for usage in _task_usage("writes") + _task_usage("fails_late"):
        assert 0 < usage["avg_cpu_cores"] < 1.5
        assert usage["peak_memory_bytes"] >= usage["start_memory_bytes"] > 0
        assert usage["disk_read_bytes"] >= 0
        assert 45 * MB < usage["disk_write_bytes"] < 100 * MB
        assert all(isinstance(v, int) for k, v in usage.items() if "_bytes" in k)
    # And of a canceled one, which ran for about half a second.
    (usage,) = _task_usage("canceled_while_busy")
    assert 0.5 < usage["avg_cpu_cores"] < 1.5
    # Ray's own work for the first task in a worker can make even an empty task last
    # 100 ms. Only a worker that didn't run a warm-up task can report one, and once.
    warm_workers = {task.worker_id for task in _finished_tasks("warm_up", num_tasks=8)}
    reported = [
        task.worker_id
        for task in _finished_tasks("too_short", num_tasks=20)
        if task.resource_usage is not None
    ]
    assert not set(reported) & warm_workers
    assert len(reported) == len(set(reported))


def test_state_api_retried_attempt(ray_with_usage, tmp_path):
    """An attempt that Ray retries has no usage, and the one after it has."""

    @ray.remote(max_retries=1, retry_exceptions=True)
    def fails_once(marker):
        _use_cpu(0.3)
        if not os.path.exists(marker):
            open(marker, "w").close()
            raise ValueError("first attempt")

    ray.get(fails_once.remote(str(tmp_path / "failed_once")))
    tasks = []

    def both_ended():
        nonlocal tasks
        tasks = list_tasks(filters=[("name", "=", "fails_once")], detail=True)
        return len(tasks) == 2 and all(
            task.state in ("FINISHED", "FAILED") for task in tasks
        )

    wait_for_condition(both_ended, timeout=30)
    usage = {task.attempt_number: task.resource_usage for task in tasks}
    assert usage[0] is None
    assert usage[1]["avg_cpu_cores"] > 0.5


def test_cardinality_levels(monkeypatch):
    """At every level, the histograms drop WorkerId, because every process that
    submits tasks would otherwise add series that never expire. The low level drops the
    names too. test_open_telemetry_metric_recorder.py tests the limit on names."""
    for level, labels in [
        (MetricCardinality.LEGACY, ["WorkerId"]),
        (MetricCardinality.RECOMMENDED, ["WorkerId"]),
        (MetricCardinality.LOW, ["WorkerId", "Name"]),
    ]:
        monkeypatch.setattr(metric_cardinality, "_CARDINALITY_LEVEL", level)
        monkeypatch.setattr(metric_cardinality, "_HIGH_CARDINALITY_LABELS", {})
        for metric in RESOURCE_USAGE_METRICS:
            assert (
                MetricCardinality.get_high_cardinality_labels_to_drop(metric) == labels
            )
    # Ray's other metrics keep every label at the legacy level.
    monkeypatch.setattr(
        metric_cardinality, "_CARDINALITY_LEVEL", MetricCardinality.LEGACY
    )
    monkeypatch.setattr(metric_cardinality, "_HIGH_CARDINALITY_LABELS", {})
    assert MetricCardinality.get_high_cardinality_labels_to_drop("tasks") == []


def test_off_by_default():
    ray.shutdown()
    ray.init(num_cpus=1, _system_config={"metrics_report_interval_ms": 1000})
    try:
        node = ray.nodes()[0]
        address = build_address(node["NodeManagerAddress"], node["MetricsExportPort"])

        @ray.remote
        def task():
            time.sleep(0.5)

        def tasks_finished():
            return any(
                sample.labels.get("State") == "FINISHED" and sample.value > 0
                for sample in fetch_prometheus_metrics([address]).get("ray_tasks", [])
            )

        ray.get(task.remote())
        wait_for_condition(tasks_finished, timeout=30)
        names = fetch_prometheus_metrics([address])
        assert not [
            name
            for name in names
            if any(name.startswith(f"ray_{m}") for m in RESOURCE_USAGE_METRICS)
        ]
        assert _task_usage("task") == [None]
    finally:
        ray.shutdown()


def _nvml_available() -> bool:
    try:
        from ray._private.thirdparty import pynvml

        pynvml.nvmlInit()
        pynvml.nvmlShutdown()
        return True
    except Exception:
        return False


def test_tasks_with_gpus_that_cant_be_read():
    """Tasks that request whole GPUs run, and report their CPU usage, when Ray can't
    read the GPUs, both on their own and in a placement group."""
    ray.shutdown()
    ray.init(
        num_cpus=2, num_gpus=1, _system_config={"enable_task_resource_usage": True}
    )
    try:

        @ray.remote(num_gpus=1)
        def uses_gpu():
            _use_cpu(0.3)
            return ray.get_runtime_context().get_accelerator_ids()["GPU"]

        assert ray.get(uses_gpu.remote()) == ["0"]
        pg = placement_group([{"CPU": 1, "GPU": 1}])
        ray.get(pg.ready())
        in_group = uses_gpu.options(
            name="uses_gpu_in_group",
            scheduling_strategy=PlacementGroupSchedulingStrategy(placement_group=pg),
        )
        assert ray.get(in_group.remote()) == ["0"]
        for name in ("uses_gpu", "uses_gpu_in_group"):
            (usage,) = _task_usage(name)
            assert usage["avg_cpu_cores"] > 0.5
            if not _nvml_available():
                assert not [key for key in usage if "gpu" in key]
    finally:
        ray.shutdown()


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
