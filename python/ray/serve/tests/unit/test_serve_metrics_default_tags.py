import sys

import pytest

import ray
from ray.serve._private.common import DeploymentID, ReplicaID
from ray.serve._private.config import DeploymentConfig
from ray.serve.metrics import Counter, Gauge, Histogram


def _make_metric(metric_cls, name: str):
    if metric_cls is Histogram:
        return metric_cls(name, boundaries=[1.0, 10.0], tag_keys=("model",))
    return metric_cls(name, tag_keys=("model",))


@pytest.fixture
def replica_context():
    ray.serve.context._set_internal_replica_context(
        replica_id=ReplicaID(
            unique_id="test_replica",
            deployment_id=DeploymentID(name="test_deployment", app_name="test_app"),
        ),
        servable_object=None,
        _deployment_config=DeploymentConfig(),
        rank=0,
        world_size=1,
    )
    yield
    ray.serve.context._INTERNAL_REPLICA_CONTEXT = None


@pytest.mark.parametrize("in_replica", [False, True])
@pytest.mark.parametrize("metric_cls", [Counter, Gauge, Histogram])
def test_set_default_tags_returns_metric(metric_cls, in_replica, request):
    if in_replica:
        request.getfixturevalue("replica_context")

    metric = _make_metric(metric_cls, "test_returns_metric")

    assert metric.set_default_tags({"model": "a"}) is metric


@pytest.mark.parametrize("metric_cls", [Counter, Gauge, Histogram])
def test_set_default_tags_does_not_modify_caller_dict(metric_cls, replica_context):
    tags = {"model": "a"}
    first = _make_metric(metric_cls, "test_shared_tags_1")
    second = _make_metric(metric_cls, "test_shared_tags_2")

    first.set_default_tags(tags)
    assert tags == {"model": "a"}

    # The same dict can be passed again, to the same metric or another one.
    first.set_default_tags(tags)
    second.set_default_tags(tags)

    expected = {
        "model": "a",
        "deployment": "test_deployment",
        "replica": "test_replica",
        "application": "test_app",
    }
    assert first._default_tags == expected
    assert second._default_tags == expected


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
