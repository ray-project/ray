import sys
from typing import Dict, Tuple
from unittest.mock import patch

import pytest

from ray._private.metrics_agent import OpenCensusProxyCollector
from ray._private.telemetry.metric_cardinality import MetricCardinality
from ray.core.generated.metrics_pb2 import (
    LabelKey,
    LabelValue,
    Metric,
    MetricDescriptor,
)
from ray.serve._private.event_loop_monitoring import EventLoopMonitor

_BASE_WORKER_TAGS = {
    "Component": "core_worker",
    "WorkerId": "worker",
    "Version": "2.58.0",
    "NodeAddress": "127.0.0.1",
    "SessionName": "session_test",
}


def _build_opencensus_metric(
    name: str,
    metric_type: int,
    worker_id: str,
    tag_keys: Tuple[str, ...],
    tags: Dict[str, str],
) -> Metric:
    """Build an OpenCensus Metric proto matching how Ray core workers export metrics."""
    metric = Metric()
    metric.metric_descriptor.name = name
    metric.metric_descriptor.description = f"desc for {name}"
    metric.metric_descriptor.type = metric_type

    worker_tags = {**_BASE_WORKER_TAGS, "WorkerId": worker_id}
    all_keys = list(worker_tags.keys()) + list(tag_keys)
    all_values = [worker_tags[k] for k in worker_tags] + [tags[k] for k in tag_keys]

    for key in all_keys:
        metric.metric_descriptor.label_keys.append(LabelKey(key=key))

    ts = metric.timeseries.add()
    for val in all_values:
        ts.label_values.append(LabelValue(value=val, has_value=True))

    point = ts.points.add()
    if metric_type == MetricDescriptor.CUMULATIVE_DISTRIBUTION:
        bounds = [1.0, 5.0]
        point.distribution_value.count = 1
        point.distribution_value.sum = 2.0
        point.distribution_value.sum_of_squared_deviation = 0.0
        point.distribution_value.bucket_options.explicit.bounds.extend(bounds)
        for count in [0, 1, 0]:
            bucket = point.distribution_value.buckets.add()
            bucket.count = count
    else:
        point.double_value = 1.0
    return metric


def test_event_loop_monitor_consistent_tag_schema():
    """All EventLoopMonitor emitters share the same label keys and order."""
    replica_main = EventLoopMonitor(
        component=EventLoopMonitor.COMPONENT_REPLICA,
        loop_type=EventLoopMonitor.LOOP_TYPE_MAIN,
        actor_id="actor_replica",
        extra_tags={"deployment": "dep_a", "application": "app_a"},
    )
    replica_user_code = EventLoopMonitor(
        component=EventLoopMonitor.COMPONENT_REPLICA,
        loop_type=EventLoopMonitor.LOOP_TYPE_USER_CODE,
        actor_id="actor_replica",
        extra_tags={"application": "app_a", "deployment": "dep_a"},
    )
    proxy_main = EventLoopMonitor(
        component=EventLoopMonitor.COMPONENT_PROXY,
        loop_type=EventLoopMonitor.LOOP_TYPE_MAIN,
        actor_id="actor_proxy",
    )
    router_loop = EventLoopMonitor(
        component=EventLoopMonitor.COMPONENT_PROXY,
        loop_type=EventLoopMonitor.LOOP_TYPE_ROUTER,
        actor_id="actor_proxy",
    )
    partial_extra = EventLoopMonitor(
        component=EventLoopMonitor.COMPONENT_REPLICA,
        loop_type=EventLoopMonitor.LOOP_TYPE_MAIN,
        actor_id="actor_replica",
        extra_tags={"deployment": "dep_a"},
    )

    expected_keys = (
        "component",
        "loop_type",
        "actor_id",
        "deployment",
        "application",
    )
    for monitor in (
        replica_main,
        replica_user_code,
        proxy_main,
        router_loop,
        partial_extra,
    ):
        assert monitor._tag_keys == expected_keys
        for metric in (
            monitor._scheduling_latency,
            monitor._iterations,
            monitor._tasks,
        ):
            assert metric.info["tag_keys"] == expected_keys

    assert proxy_main.tags["deployment"] == ""
    assert proxy_main.tags["application"] == ""
    assert router_loop.tags["deployment"] == ""
    assert router_loop.tags["application"] == ""
    assert partial_extra.tags["deployment"] == "dep_a"
    assert partial_extra.tags["application"] == ""
    assert replica_main.tags["deployment"] == "dep_a"
    assert replica_main.tags["application"] == "app_a"


@pytest.mark.parametrize(
    "bad_extra_tags",
    [
        {"unexpected": "val"},
        {"component": "other"},
        {"deployment": "dep_a", "unexpected": "val"},
    ],
)
def test_event_loop_monitor_invalid_extra_tags(bad_extra_tags: Dict[str, str]):
    """extra_tags rejects keys outside deployment/application to preserve schema."""
    with pytest.raises(ValueError, match="Unsupported extra_tags keys"):
        EventLoopMonitor(
            component=EventLoopMonitor.COMPONENT_REPLICA,
            loop_type=EventLoopMonitor.LOOP_TYPE_MAIN,
            actor_id="actor_replica",
            extra_tags=bad_extra_tags,
        )


@pytest.mark.parametrize(
    "cardinality",
    [MetricCardinality.RECOMMENDED, MetricCardinality.LEGACY],
)
@pytest.mark.parametrize("replica_first", [True, False])
def test_event_loop_monitor_opencensus_collector_no_schema_mismatch(
    cardinality: MetricCardinality,
    replica_first: bool,
):
    """OpenCensusProxyCollector.collect() must succeed when proxy, router, and replica
    all emit the serve_event_loop_* metrics."""
    replica_monitor = EventLoopMonitor(
        component=EventLoopMonitor.COMPONENT_REPLICA,
        loop_type=EventLoopMonitor.LOOP_TYPE_MAIN,
        actor_id="actor_replica",
        extra_tags={"deployment": "dep_a", "application": "app_a"},
    )
    proxy_monitor = EventLoopMonitor(
        component=EventLoopMonitor.COMPONENT_PROXY,
        loop_type=EventLoopMonitor.LOOP_TYPE_MAIN,
        actor_id="actor_proxy",
    )
    router_monitor = EventLoopMonitor(
        component=EventLoopMonitor.COMPONENT_PROXY,
        loop_type=EventLoopMonitor.LOOP_TYPE_ROUTER,
        actor_id="actor_proxy",
    )

    emitters = [
        ("worker_replica", replica_monitor),
        ("worker_proxy", proxy_monitor),
        ("worker_router", router_monitor),
    ]
    if not replica_first:
        emitters.reverse()

    metric_specs = [
        (
            "serve_event_loop_scheduling_latency_ms",
            MetricDescriptor.CUMULATIVE_DISTRIBUTION,
        ),
        ("serve_event_loop_monitoring_iterations", MetricDescriptor.CUMULATIVE_DOUBLE),
        ("serve_event_loop_tasks", MetricDescriptor.GAUGE_DOUBLE),
    ]

    collector = OpenCensusProxyCollector(namespace="ray")
    for worker_id, monitor in emitters:
        protos = [
            _build_opencensus_metric(
                name=name,
                metric_type=metric_type,
                worker_id=worker_id,
                tag_keys=monitor._tag_keys,
                tags=monitor.tags,
            )
            for name, metric_type in metric_specs
        ]
        collector.record(protos, worker_id_hex=worker_id)

    with patch.object(
        MetricCardinality, "get_cardinality_level", return_value=cardinality
    ):
        families = {family.name: family for family in collector.collect()}

    assert "ray_serve_event_loop_scheduling_latency_ms" in families
    assert "ray_serve_event_loop_monitoring_iterations" in families
    assert "ray_serve_event_loop_tasks" in families
    assert len(families["ray_serve_event_loop_scheduling_latency_ms"].samples) > 0
    assert len(families["ray_serve_event_loop_monitoring_iterations"].samples) == 3
    assert len(families["ray_serve_event_loop_tasks"].samples) == 3


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
