import asyncio
import gc
import json
import logging
import math
import os
import threading
import sys
import time
import uuid
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Union
import dataclasses
import ray
from ray._private.internal_api import get_memory_info_reply, get_state_from_address
from ray.data import DataContext
from ray.data._internal.execution.execution_flags import actor_only_backend_enabled
from ray.data._internal.execution.streaming_executor_state import (
    WAIT_FOR_TASK_COMPLETION_TIMEOUT_S,
)
from ray.job_config import JobConfig
from ray.util.state import list_runtime_envs

logger = logging.getLogger(__name__)

PROMETHEUS_QUERY_TIMEOUT_S = 30


def benchmark_job_config() -> Optional[JobConfig]:
    """The job config benchmarks pass to ``ray.init``.

    On the actor-only backend, it turns on Ray Data lineage reconstruction:
    actors are never restarted, so only that recovers a lost one (e.g. an
    OOM-killed worker), and without it the first such loss fails the dataset.
    Other backends get ``None`` and keep Ray Core lineage reconstruction.
    """
    if not actor_only_backend_enabled(DataContext.get_current()):
        return None
    return JobConfig(_disable_job_level_lineage_reconstruction=True)


def _query_prometheus(query: str, timestamp: float):
    # The release test runner copies prometheus_metrics.py into the workload directory.
    try:
        from prometheus_metrics import PrometheusClient
    except ModuleNotFoundError as exc:
        if exc.name != "prometheus_metrics":
            raise
        # Use the source module when importing the benchmark from the repo root.
        from release.ray_release.command_runner._prometheus_metrics import (
            PrometheusClient,
        )

    async def run_query():
        client = PrometheusClient()
        try:
            return await asyncio.wait_for(
                client.query_prometheus("query", query=query, time=timestamp),
                timeout=PROMETHEUS_QUERY_TIMEOUT_S,
            )
        except asyncio.TimeoutError as exc:
            raise RuntimeError(
                "Prometheus head-node memory query timed out after "
                f"{PROMETHEUS_QUERY_TIMEOUT_S} seconds."
            ) from exc
        finally:
            await client.close()

    return asyncio.run(run_query())


def _get_peak_head_node_memory_used_bytes(
    start_unix_time: float, end_unix_time: float
) -> float:
    """Return peak head-node physical memory reported by Prometheus."""
    assert start_unix_time <= end_unix_time, (start_unix_time, end_unix_time)

    # Read only the head node from the current Ray session.
    session_name = ray.get_runtime_context().get_session_name()
    metric_selector = (
        "ray_node_mem_used_host{"
        f'RayNodeType="head",SessionName={json.dumps(session_name)}'
        "}"
    )

    # Ray's default Prometheus scrape interval is 10 seconds, so shorter benchmark
    # cases may have no sample in their time window.
    # Prometheus requires a positive range, so use 1 ms for a zero-duration case.
    duration_ms = max(1, math.ceil((end_unix_time - start_unix_time) * 1000))
    results = _query_prometheus(
        f"max_over_time({metric_selector}[{duration_ms}ms])",
        end_unix_time,
    )
    if results is None:
        raise RuntimeError("Failed to query Prometheus for head-node physical memory.")

    # The session and head-node filters should match exactly one time series.
    if len(results) != 1:
        raise RuntimeError(
            f"Expected one head-node physical-memory result, got {len(results)}."
        )

    # Prometheus returns an instant value as [timestamp, value].
    try:
        _, raw_value = results[0]["value"]
        peak_memory_bytes = float(raw_value)
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError(
            "Prometheus returned an invalid head-node physical-memory value."
        ) from exc

    if not math.isfinite(peak_memory_bytes):
        raise RuntimeError(
            "Prometheus returned an invalid head-node physical-memory value."
        )

    return peak_memory_bytes


def _get_spilled_bytes_total(state) -> float:
    """Get the total number of spilled bytes across the cluster."""
    return get_memory_info_reply(state).store_stats.spilled_bytes_total


def _bytes_to_gb(b: float) -> float:
    return round(b / (1024**3), 4)


class ObjectStoreMemorySampler:
    """Samples aggregate object store usage and tracks the peak value.

    Object store usage is an instantaneous gauge, so checking only at the
    beginning and end of a benchmark can miss short-lived memory spikes.
    """

    def __init__(self, state, interval_s: float = 1.0):
        self._state = state
        self._interval_s = interval_s
        self._stop_event = threading.Event()
        self._thread = None

        self._peak_used_bytes = 0
        self._peak_utilization = 0.0

    @property
    def peak_used_bytes(self) -> int:
        return self._peak_used_bytes

    @property
    def peak_utilization(self) -> float:
        return self._peak_utilization

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.stop()

    def start(self):
        self._sample_once()
        self._thread = threading.Thread(
            target=self._run,
            name="object-store-memory-sampler",
            daemon=True,
        )
        self._thread.start()

    def stop(self):
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join()
        self._sample_once()

    def _run(self):
        while not self._stop_event.wait(self._interval_s):
            self._sample_once()

    def _sample_once(self):
        try:
            store_stats = get_memory_info_reply(self._state).store_stats
        except Exception:
            logger.warning("Failed to sample object store memory.", exc_info=True)
            return

        used_bytes = store_stats.object_store_bytes_used
        capacity_bytes = store_stats.object_store_bytes_avail

        self._peak_used_bytes = max(self._peak_used_bytes, used_bytes)

        if capacity_bytes > 0:
            self._peak_utilization = max(
                self._peak_utilization,
                used_bytes / capacity_bytes,
            )


def collect_dataset_stats(ds: "ray.data.Dataset") -> Dict[str, Any]:
    """Collect execution stats from a Dataset as a JSON-serializable dict.
    This is a subset from `get_stats_summary`, because we are only adding the ones
    we care about for the release tests."""
    summary = ds.get_stats_summary(detail=True)
    return {
        "total_scheduling_runtime": summary.streaming_exec_schedule_s,
        "avg_scheduling_loop_duration_s": summary.streaming_exec_schedule_avg_s,
        "max_scheduling_loop_duration_s": summary.streaming_exec_schedule_max_s,
        "p50_scheduling_loop_duration_s": summary.streaming_exec_schedule_p50_s,
        "p90_scheduling_loop_duration_s": summary.streaming_exec_schedule_p90_s,
        "operators": [
            {
                "operator_name": op.operator_name,
                "earliest_start_time": op.earliest_start_time,
                "latest_end_time": op.latest_end_time,
                "scheduling_overhead": (
                    [dataclasses.asdict(bucket) for bucket in op.scheduling_overhead]
                    if op.scheduling_overhead
                    else []
                ),
            }
            for op in summary.operators_stats
        ],
    }


class RuntimeEnvSetupTracker:
    """Collects runtime environment creation times across the cluster.

    Queries the Ray State API for all runtime environments and reports
    aggregate statistics (mean, stdev) for creation time.

    Usage::

        # After a pipeline or job completes:
        stats = RuntimeEnvSetupTracker.collect()
    """

    @staticmethod
    def collect() -> List[Dict[str, Any]]:
        try:
            groups: Dict[str, List[float]] = {}
            for env in list_runtime_envs(limit=1000):
                if env.creation_time_ms is None:
                    continue
                label = "+".join(sorted(env.runtime_env.keys()))
                groups.setdefault(label, []).append(env.creation_time_ms)
        except Exception:
            logger.warning("Failed to query runtime env creation times.", exc_info=True)
            return []

        results: List[Dict[str, Any]] = []
        for label, times in groups.items():
            mean = sum(times) / len(times)
            variance = sum((t - mean) ** 2 for t in times) / len(times)
            results.append(
                {
                    "runtime_env_type": label,
                    "count": len(times),
                    "mean_creation_time_ms": round(mean, 2),
                    "stdev_creation_time_ms": round(math.sqrt(variance), 2),
                }
            )
        return results


def benchmark_py_modules() -> List[str]:
    """Return paths to benchmark.py and the profiling
    package for use in runtime_env py_modules."""
    dataset_dir = os.path.dirname(os.path.realpath(__file__))
    return [
        os.path.realpath(__file__),
        os.path.join(dataset_dir, "profiling"),
    ]


class BenchmarkMetric(Enum):
    RUNTIME = "time"
    NUM_ROWS = "num_rows"
    THROUGHPUT = "tput"
    ACCURACY = "accuracy"
    OBJECT_STORE_SPILLED_TOTAL_GB = "object_store_spilled_total_gb"
    OBJECT_STORE_MEMORY_USED_PEAK_GB = "object_store_memory_used_peak_gb"
    OBJECT_STORE_MEMORY_UTILIZATION_PEAK = "object_store_memory_utilization_peak"
    HEAD_NODE_MEMORY_USED_PEAK_GB = "head_node_memory_used_peak_gb"
    SCHED_LOOP_DURATIONS_P90_S = "sched_loop_durations_p90_s"


class Benchmark:
    """Runs benchmarks in a way that's compatible with our release test infrastructure.

    Args:
        max_head_node_memory_bytes: If set, query Prometheus after each case and fail
            if peak physical memory used on the head node exceeds this limit.
        max_sched_loop_duration_s: If set, fail if any dataset that executed during
            the run had a p90 scheduling loop iteration longer than this limit.

    Here's an example of typical usage:

    .. testcode::

        import time
        from benchmark import Benchmark

        def sleep(sleep_s)
            time.sleep(sleep_s)
            # Return any extra metrics you want to record. This can include
            # configuration parameters, accuracy, etc.
            return {"sleep_s": sleep_s}

        benchmark = Benchmark()
        benchmark.run_fn("short", sleep, 1)
        benchmark.run_fn("long", sleep, 10)
        benchmark.write_result()

    This code outputs a JSON file with contents like this:

    .. code-block:: json

        {"short": {"time": 1.0, "sleep_s": 1}, "long": {"time": 10.0 "sleep_s": 10}}
    """

    def __init__(
        self,
        *,
        max_head_node_memory_bytes: int | None = None,
        # `WAIT_FOR_TASK_COMPLETION_TIMEOUT_S` is the lower bound on the max scheduling
        # loop duration. 4 is a constant multiplier chosen by practical judgement.
        #
        # TODO: Ratchet this down as we improve scheduling loop overhead.
        max_sched_loop_duration_s: float
        | None = 4 * WAIT_FOR_TASK_COMPLETION_TIMEOUT_S,
    ):
        if max_head_node_memory_bytes is not None and max_head_node_memory_bytes <= 0:
            raise ValueError("max_head_node_memory_bytes must be greater than 0.")
        if max_sched_loop_duration_s is not None and max_sched_loop_duration_s <= 0:
            raise ValueError("max_sched_loop_duration_s must be greater than 0.")

        self.result = {}
        self._max_head_node_memory_bytes = max_head_node_memory_bytes
        self._max_sched_loop_duration_s = max_sched_loop_duration_s

        # Stats summaries are required for the scheduling loop duration assertion
        # in `run_fn`.
        DataContext.get_current().enable_stats_summary_collection = True

        self._profiling = None
        self._profiling_s3_prefix = None

        # Auto-start profiling when profiling env vars are set and no
        # Profiling instance is already active (e.g. image_embedding_from_jsonl
        # manages its own).
        try:
            from profiling.coordinator import Profiling
        except ImportError:
            return

        if Profiling._instance_active:
            return

        try:
            job_id = os.environ.get("ANYSCALE_JOB_ID", f"local-{uuid.uuid4().hex[:8]}")
            script_name = os.path.splitext(os.path.basename(sys.argv[0]))[0]
            outdir = f"/mnt/shared_storage/profiling/{script_name}/{job_id}"

            profiling = Profiling(outdir=outdir)
            if profiling.is_enabled():
                # ray.nodes() is a state API call and raises if the driver has not
                # connected yet. Benchmarks that construct Benchmark() before touching
                # Ray would otherwise lose profiling entirely, with only a warning to
                # show for it.
                if not ray.is_initialized():
                    ray.init(
                        ignore_reinit_error=True,
                        job_config=benchmark_job_config(),
                    )
                profiling.num_gpu_nodes = sum(
                    1
                    for node in ray.nodes()
                    if node.get("Alive") and node.get("Resources", {}).get("GPU", 0) > 0
                )
                profiling.start()
                self._profiling = profiling
                self._profiling_s3_prefix = f"{script_name}/{job_id}"
        except Exception:
            logger.warning(
                "Failed to auto-start profiling; continuing without it.",
                exc_info=True,
            )
            self._profiling = None
            self._profiling_s3_prefix = None

    def run_fn(
        self,
        name: str,
        fn: Callable[..., Dict[Union[str, BenchmarkMetric], Any]],
        *fn_args,
        **fn_kwargs,
    ):
        """Benchmark a function.

        This is the most general benchmark utility available. Use it if the other
        methods are too specific.

        ``run_fn`` automatically records the runtime of ``fn``. To report additional
        metrics, return a ``Dict[str, Any]`` of metric labels to metric values from your
        function.

        Call ``write_result`` in a ``finally`` block to save metrics even if this
        method fails.
        """
        gc.collect()

        print(f"Running case: {name}")
        state = get_state_from_address(ray.get_runtime_context().gcs_address)

        with ObjectStoreMemorySampler(state) as memory_sampler:
            start_unix_time = time.time()
            start_time = time.perf_counter()
            start_spilled_bytes = _get_spilled_bytes_total(state)

            try:
                fn_output = fn(*fn_args, **fn_kwargs)
            finally:
                duration = time.perf_counter() - start_time
                end_unix_time = time.time()

        assert fn_output is None or isinstance(fn_output, dict), fn_output

        spilled_bytes_total = _get_spilled_bytes_total(state) - start_spilled_bytes
        # This includes executions that finished before `run_fn` was called.
        # The code assumes this isn't an issue to simplify the implementation.
        stats_summaries = ray.data.list_stats_summaries()
        curr_case_metrics = {
            BenchmarkMetric.RUNTIME.value: duration,
            BenchmarkMetric.OBJECT_STORE_SPILLED_TOTAL_GB.value: _bytes_to_gb(
                spilled_bytes_total
            ),
            BenchmarkMetric.OBJECT_STORE_MEMORY_USED_PEAK_GB.value: _bytes_to_gb(
                memory_sampler.peak_used_bytes
            ),
            BenchmarkMetric.OBJECT_STORE_MEMORY_UTILIZATION_PEAK.value: round(
                memory_sampler.peak_utilization,
                4,
            ),
            BenchmarkMetric.SCHED_LOOP_DURATIONS_P90_S.value: [
                summary.streaming_exec_schedule_p90_s for summary in stats_summaries
            ],
        }
        if isinstance(fn_output, dict):
            for key, value in fn_output.items():
                if isinstance(key, BenchmarkMetric):
                    curr_case_metrics[key.value] = value
                elif isinstance(key, str):
                    curr_case_metrics[key] = value
                else:
                    raise ValueError(f"Unexpected metric key type: {type(key)}")

        self.result[name] = curr_case_metrics

        max_head_node_memory_bytes = self._max_head_node_memory_bytes
        peak_head_node_memory_bytes = None
        if max_head_node_memory_bytes is not None:
            peak_head_node_memory_bytes = _get_peak_head_node_memory_used_bytes(
                start_unix_time, end_unix_time
            )
            curr_case_metrics[
                BenchmarkMetric.HEAD_NODE_MEMORY_USED_PEAK_GB.value
            ] = _bytes_to_gb(peak_head_node_memory_bytes)

        print(f"Result of case {name}: {curr_case_metrics}")

        if (
            peak_head_node_memory_bytes is not None
            and max_head_node_memory_bytes is not None
            and peak_head_node_memory_bytes > max_head_node_memory_bytes
        ):
            raise AssertionError(
                f"Benchmark case {name!r} peak head-node physical memory "
                f"({_bytes_to_gb(peak_head_node_memory_bytes)} GiB) exceeded the "
                f"configured limit "
                f"({_bytes_to_gb(max_head_node_memory_bytes)} GiB)."
            )

        if self._max_sched_loop_duration_s is not None:
            datasets_exceeding_limit = [
                f"{summary.dataset_uuid} "
                f"({summary.streaming_exec_schedule_p90_s} seconds)"
                for summary in stats_summaries
                if summary.streaming_exec_schedule_p90_s
                > self._max_sched_loop_duration_s
            ]
            if datasets_exceeding_limit:
                raise AssertionError(
                    f"Benchmark case {name!r} had datasets whose p90 scheduling loop "
                    f"duration exceeded the configured limit of "
                    f"{self._max_sched_loop_duration_s} seconds: "
                    f"{', '.join(datasets_exceeding_limit)}."
                )

    def write_result(self):
        """Write all results to the appropriate JSON file.

        Our release test infrastructure consumes the JSON file and uploads the results
        to our internal dashboard.
        """
        # 'TEST_OUTPUT_JSON' is set in the release test environment.
        test_output_json = os.environ.get("TEST_OUTPUT_JSON", "./result.json")
        with open(test_output_json, "w") as f:
            f.write(json.dumps(self.result))

        print(f"Benchmark metrics exported to '{test_output_json}':")
        print(json.dumps(self.result, indent=4))

        # Auto-stop profiling and upload artifacts to S3. Protected so a
        # teardown failure doesn't mask a successful benchmark run.
        if self._profiling is not None:
            try:
                self._profiling.stop(s3_prefix=self._profiling_s3_prefix)
            except Exception:
                logger.warning(
                    "Failed to stop/upload profiling artifacts.", exc_info=True
                )
            finally:
                self._profiling = None
