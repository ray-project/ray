from enum import Enum
from typing import Callable, Dict, List

from ray._private.ray_constants import (
    RAY_METRIC_CARDINALITY_LEVEL,
    RAY_REDUCE_NODE_LEVEL_METRIC_CARDINALITY,
)
from ray._private.telemetry.metric_types import MetricType

# Keep in sync with the WorkerIdKey in src/ray/stats/tag_defs.cc
WORKER_ID_TAG_KEY = "WorkerId"
# Keep in sync with the NameKey in src/ray/stats/tag_defs.cc
TASK_OR_ACTOR_NAME_TAG_KEY = "Name"
# Keep in sync with the ComponentKey in src/ray/stats/tag_defs.cc
COMPONENT_TAG_KEY = "Component"
# Keep in sync with GetGrpcClientNetworkLatencyMsHistogramMetric in
# src/ray/rpc/metrics.h
DESTINATION_NODE_IP_TAG_KEY = "DestinationNodeIp"
# High-cardinality metrics aggregated across all processes on a node. Their WorkerId and
# Component labels are always dropped, regardless of the cardinality level. Their
# DestinationNodeIp label is dropped if RAY_REDUCE_NODE_LEVEL_METRIC_CARDINALITY is set.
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

_CARDINALITY_LEVEL = None
_HIGH_CARDINALITY_LABELS: Dict[str, List[str]] = {}


class MetricCardinality(str, Enum):
    """Cardinality level configuration for all Ray metrics (ray_tasks, ray_actors,
    etc.). This configuration is used to determine whether to globally drop high
    cardinality labels. This is important for high scale clusters that might consist
    of thousands of workers and millions of tasks.

    - LEGACY: Keep all labels, except on NODE_LEVEL_AGGREGATED_METRICS. This was the
    default behavior before `recommended`.
    - RECOMMENDED: Drop high cardinality labels. The set of high cardinality labels
    is determined internally by Ray and not exposed to users. This is the default
    behavior. Currently, this includes the following labels: WorkerId
    - LOW: Same as RECOMMENDED, but also drop the Name label for tasks, actors and
    task retries.

    The labels dropped from NODE_LEVEL_AGGREGATED_METRICS don't depend on the level:
    WorkerId and Component are always dropped, and DestinationNodeIp is dropped if
    RAY_REDUCE_NODE_LEVEL_METRIC_CARDINALITY is set.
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
            + NODE_LEVEL_AGGREGATED_METRICS
        )

    @staticmethod
    def get_high_cardinality_labels_to_drop(metric_name: str) -> List[str]:
        """Get the high cardinality labels of the metric."""
        if metric_name in _HIGH_CARDINALITY_LABELS:
            return _HIGH_CARDINALITY_LABELS[metric_name]

        cardinality_level = MetricCardinality.get_cardinality_level()

        _HIGH_CARDINALITY_LABELS[metric_name] = []

        if metric_name not in MetricCardinality.get_high_cardinality_metrics():
            return []

        if metric_name in NODE_LEVEL_AGGREGATED_METRICS:
            _HIGH_CARDINALITY_LABELS[metric_name] += [
                WORKER_ID_TAG_KEY,
                COMPONENT_TAG_KEY,
            ]
            if RAY_REDUCE_NODE_LEVEL_METRIC_CARDINALITY:
                _HIGH_CARDINALITY_LABELS[metric_name].append(
                    DESTINATION_NODE_IP_TAG_KEY
                )
        elif cardinality_level != MetricCardinality.LEGACY:
            _HIGH_CARDINALITY_LABELS[metric_name].append(WORKER_ID_TAG_KEY)

        if cardinality_level == MetricCardinality.LOW and metric_name in [
            "tasks",
            "actors",
            "task_retry_submissions",
        ]:
            _HIGH_CARDINALITY_LABELS[metric_name].append(TASK_OR_ACTOR_NAME_TAG_KEY)

        return _HIGH_CARDINALITY_LABELS[metric_name]
