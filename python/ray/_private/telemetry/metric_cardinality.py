from enum import Enum
from typing import Callable, Dict, List

from ray._private.ray_constants import RAY_METRIC_CARDINALITY_LEVEL
from ray._private.telemetry.metric_types import MetricType

# Keep in sync with the WorkerIdKey in src/ray/stats/tag_defs.cc
WORKER_ID_TAG_KEY = "WorkerId"
# Keep in sync with the NameKey in src/ray/stats/tag_defs.cc
TASK_OR_ACTOR_NAME_TAG_KEY = "Name"
# Keep in sync with the ComponentKey in src/ray/stats/tag_defs.cc
COMPONENT_TAG_KEY = "Component"
# Metrics aggregated across all processes on a node. Their per-process labels are
# always dropped, regardless of the cardinality level.
NODE_LEVEL_AGGREGATED_METRICS: List[str] = [
    # Keep in sync with GetGrpcClientNetworkLatencyMsHistogramMetric in
    # src/ray/rpc/metrics.h.
    "grpc_client_network_latency_ms",
]
# Aggregation functions for high-cardinality gauge metrics when labels are dropped.
# Counter and Sum metrics always use sum() aggregation.
HIGH_CARDINALITY_GAUGE_AGGREGATION: Dict[str, Callable[[List[float]], float]] = {
    "tasks": sum,
    "actors": sum,
}
# High-cardinality counter metrics. Counters always aggregate with sum().
HIGH_CARDINALITY_COUNTER_METRICS: List[str] = [
    "task_retry_submissions",
    "object_recovery_attempts",
]
# High-cardinality histogram metrics. The metrics agent adds up their buckets. Keep the
# names in sync with src/ray/core_worker/metrics.h.
TASK_RESOURCE_USAGE_METRICS: List[str] = [
    "task_cpu_cores_avg",
    "task_cpu_cores_peak",
    "task_memory_growth_bytes",
    "task_memory_peak_bytes",
    "task_gpu_utilization_percent",
    "task_gpu_memory_peak_bytes",
]
ACTOR_RESOURCE_USAGE_METRICS: List[str] = [
    "actor_cpu_cores_avg",
    "actor_cpu_cores_peak",
    "actor_memory_peak_bytes",
]
# The raylet records this one, when it kills an actor because the node is low on memory.
ACTOR_MEMORY_AT_OOM_KILL_METRIC = "actor_memory_at_oom_kill_bytes"
RESOURCE_USAGE_METRICS: List[str] = [
    *TASK_RESOURCE_USAGE_METRICS,
    *ACTOR_RESOURCE_USAGE_METRICS,
    ACTOR_MEMORY_AT_OOM_KILL_METRIC,
]
# How many label sets the metrics agent keeps for each of these metrics, at every
# level, including the one for overflow. Every process that submits tasks can report
# names of its own, so a node could collect any number. Tasks and actors share the
# limit.
MAX_TASK_RESOURCE_USAGE_SERIES = 500
# The task name of the series that names beyond the limit are recorded under. Owners use
# the same name, see kOtherName in src/ray/core_worker/task_resource_usage_metrics.h.
TASK_RESOURCE_USAGE_OVERFLOW_NAME = "(other)"

_CARDINALITY_LEVEL = None
_HIGH_CARDINALITY_LABELS: Dict[str, List[str]] = {}


class MetricCardinality(str, Enum):
    """Cardinality level configuration for all Ray metrics (ray_tasks, ray_actors,
    etc.). This configuration is used to determine whether to globally drop high
    cardinality labels. This is important for high scale clusters that might consist
    of thousands of workers and millions of tasks.

    - LEGACY: Keep all labels. This was the default behavior before `recommended`.
    The task and actor resource usage histograms still drop WorkerId: they're newer
    than this level, and every process that submits tasks or runs an actor would add
    series that never expire.
    - RECOMMENDED: Drop high cardinality labels. The set of high cardinality labels
    is determined internally by Ray and not exposed to users. This is the default
    behavior. Currently, this includes the following labels: WorkerId
    - LOW: Same as RECOMMENDED, but also drop the Name label for tasks, actors, task
    retries and resource usage.
    """

    LEGACY = "legacy"
    RECOMMENDED = "recommended"
    LOW = "low"

    @staticmethod
    def get_cardinality_level() -> "MetricCardinality":
        global _CARDINALITY_LEVEL
        if _CARDINALITY_LEVEL is not None:
            return _CARDINALITY_LEVEL
        try:
            _CARDINALITY_LEVEL = MetricCardinality(RAY_METRIC_CARDINALITY_LEVEL.lower())
        except ValueError:
            _CARDINALITY_LEVEL = MetricCardinality.LEGACY
        return _CARDINALITY_LEVEL

    @staticmethod
    def get_aggregation_function(
        metric_name: str, metric_type: MetricType = MetricType.GAUGE
    ) -> Callable[[List[float]], float]:
        """Get the aggregation function for a metric when labels are dropped. This method does not currently support histogram metrics.

        Args:
            metric_name: The name of the metric.
            metric_type: The type of the metric. If provided, Counter and Sum
                metrics always use sum() aggregation.

        Returns:
            A function that takes a list of values and returns the aggregated value.
        """
        # Counter and Sum metrics always aggregate by summing
        if metric_type in (MetricType.COUNTER, MetricType.SUM):
            return sum
        # Histogram metrics are not supported by this method
        if metric_type == MetricType.HISTOGRAM:
            raise ValueError("No Aggregation function for histogram metrics.")
        # Gauge metrics use metric-specific aggregation or default to first value
        if metric_name in HIGH_CARDINALITY_GAUGE_AGGREGATION:
            return HIGH_CARDINALITY_GAUGE_AGGREGATION[metric_name]
        return lambda values: values[0]

    @staticmethod
    def get_high_cardinality_metrics() -> List[str]:
        return (
            list(HIGH_CARDINALITY_GAUGE_AGGREGATION.keys())
            + HIGH_CARDINALITY_COUNTER_METRICS
            + RESOURCE_USAGE_METRICS
        )

    @staticmethod
    def get_high_cardinality_labels_to_drop(metric_name: str) -> List[str]:
        """Get the high cardinality labels of the metric."""
        if metric_name in _HIGH_CARDINALITY_LABELS:
            return _HIGH_CARDINALITY_LABELS[metric_name]

        if metric_name in NODE_LEVEL_AGGREGATED_METRICS:
            _HIGH_CARDINALITY_LABELS[metric_name] = [
                WORKER_ID_TAG_KEY,
                COMPONENT_TAG_KEY,
            ]
            return _HIGH_CARDINALITY_LABELS[metric_name]

        cardinality_level = MetricCardinality.get_cardinality_level()
        if metric_name not in MetricCardinality.get_high_cardinality_metrics() or (
            cardinality_level == MetricCardinality.LEGACY
            and metric_name not in RESOURCE_USAGE_METRICS
        ):
            _HIGH_CARDINALITY_LABELS[metric_name] = []
            return []

        _HIGH_CARDINALITY_LABELS[metric_name] = [WORKER_ID_TAG_KEY]
        if cardinality_level == MetricCardinality.LOW and metric_name in [
            "tasks",
            "actors",
            "task_retry_submissions",
            *RESOURCE_USAGE_METRICS,
        ]:
            _HIGH_CARDINALITY_LABELS[metric_name].append(TASK_OR_ACTOR_NAME_TAG_KEY)
        return _HIGH_CARDINALITY_LABELS[metric_name]
