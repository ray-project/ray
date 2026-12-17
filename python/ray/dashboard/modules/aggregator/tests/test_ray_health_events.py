import base64
import json
import sys

import pytest

import ray
from ray._common.network_utils import find_free_port
from ray._private.test_utils import (
    wait_for_condition,
    wait_for_dashboard_agent_available,
)
from ray.dashboard.tests.conftest import *  # noqa

_HEALTH_EVENT_PORT = find_free_port()

_EVENT_ENV_VARS = {
    "RAY_enable_ray_event": "1",
    "RAY_ENABLE_PYTHON_RAY_EVENT_TYPES": "HEALTH_EVENT",
}


@pytest.fixture(scope="session")
def httpserver_listen_address():
    return ("127.0.0.1", _HEALTH_EVENT_PORT)


def _health_events(httpserver):
    events = []
    for req, _ in httpserver.log:
        events.extend(e for e in json.loads(req.data) if "healthEvent" in e)
    return events


def test_ray_health_events(ray_start_cluster, httpserver):
    cluster = ray_start_cluster
    cluster.add_node(
        env_vars={
            "RAY_DASHBOARD_AGGREGATOR_AGENT_EVENTS_EXPORT_ADDR": f"http://127.0.0.1:{_HEALTH_EVENT_PORT}",
            "RAY_DASHBOARD_AGGREGATOR_AGENT_EXPOSABLE_EVENT_TYPES": "HEALTH_EVENT",
            **_EVENT_ENV_VARS,
        },
        _system_config={
            "enable_ray_event": True,
        },
    )
    cluster.wait_for_nodes()
    head_node_id = cluster.head_node.node_id

    ray.init(address=cluster.address)
    wait_for_dashboard_agent_available(cluster)

    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)

    # Emit from a worker, the way the HealthManager does from the Train controller.
    @ray.remote(runtime_env={"env_vars": _EVENT_ENV_VARS})
    def emit_health_events():
        from ray.core.generated.events_health_event_pb2 import HealthArtifact
        from ray.train.v2._internal.health.event_exporter import (
            HealthEventExporter,
            make_subject,
        )

        exporter = HealthEventExporter(
            run_id="run-1", job_id=ray.get_runtime_context().get_job_id()
        )
        exporter.start_attempt("attempt-1")
        exporter.emit_checker_started(
            "nccl_hang_detector",
            config_schema="ray.train.nccl_hang_config/v1",
            config={"confirm_threshold_s": 600},
            observed_at=999.0,
        )
        finding_id = exporter.emit_new_finding(
            "nccl_hang_detector",
            kind="nccl_hang",
            summary="1 NCCL communicator stalled",
            started_at=1000.0,
            observed_at=1001.0,
            subjects=[
                make_subject("nccl_communicator", "0xabc", "CONFIRMED", since=1000.0)
            ],
            artifacts=[HealthArtifact(name="ras_report", uri="s3://bucket/ras.txt")],
            details_schema="ray.train.nccl_hang/v1",
            details={"confirm_threshold_s": 600},
        )
        decision_id = exporter.emit_decision(
            "REATTEMPT", reason="NCCL hang confirmed", finding_ids=[finding_id]
        )
        exporter.emit_stopped_finding(finding_id)
        exporter.shutdown()
        return finding_id, decision_id, ray.get_runtime_context().get_job_id()

    finding_id, decision_id, job_id = ray.get(emit_health_events.remote())

    wait_for_condition(lambda: len(_health_events(httpserver)) >= 5, timeout=20)
    events = sorted(
        _health_events(httpserver),
        key=lambda e: (
            e["healthEvent"]["source"]["checkerName"],
            int(e["healthEvent"]["sequence"]),
        ),
    )
    assert len(events) == 5

    for event in events:
        assert event["eventType"] == "HEALTH_EVENT"
        assert event["sourceType"] == "RAY_LIBRARY"
        source = event["healthEvent"]["source"]
        assert source["library"] == "train"
        assert base64.b64decode(source["jobId"]).hex() == job_id
        assert source["instanceId"]
        # Map keys are exported as written, not camelCased.
        assert source["labels"] == {
            "ray.train.run_id": "run-1",
            "ray.train.attempt_id": "attempt-1",
        }
        assert event["sessionName"]
        assert base64.b64decode(event["nodeId"]).hex() == head_node_id

    decision, started, new, stopped, checker_stopped = events
    assert started["severity"] == "INFO"
    assert started["healthEvent"]["checkerStarted"] == {
        "config": {
            "schema": "ray.train.nccl_hang_config/v1",
            "data": {"confirm_threshold_s": 600},
        }
    }
    # shutdown() stops every started checker.
    assert checker_stopped["severity"] == "INFO"
    assert checker_stopped["healthEvent"]["checkerStopped"]["reason"] == "SHUTDOWN"
    instance_id = started["healthEvent"]["source"]["instanceId"]
    assert checker_stopped["healthEvent"]["source"]["instanceId"] == instance_id

    assert decision["severity"] == "WARNING"
    assert decision["message"] == "NCCL hang confirmed"
    assert decision["healthEvent"]["source"]["checkerName"] == "health_manager"
    # The aggregator prints every scalar and repeated field, including empty ones.
    assert decision["healthEvent"]["decision"] == {
        "decisionId": decision_id,
        "action": "REATTEMPT",
        "reason": "NCCL hang confirmed",
        "findingIds": [finding_id],
        "targets": [],
    }

    assert new["severity"] == "WARNING"
    # The observation time is the RayEvent timestamp.
    assert new["timestamp"] == "1970-01-01T00:16:41Z"
    assert new["message"] == "1 NCCL communicator stalled"
    finding = new["healthEvent"]["finding"]
    assert finding["findingId"] == finding_id
    assert finding["state"] == "OPEN"
    assert finding["kind"] == "nccl_hang"
    assert finding["subjects"] == [
        {
            "kind": "nccl_communicator",
            "id": "0xabc",
            "state": "CONFIRMED",
            "since": "1970-01-01T00:16:40Z",
        }
    ]
    assert finding["artifacts"] == [
        {"name": "ras_report", "uri": "s3://bucket/ras.txt", "contentType": ""}
    ]
    # Details are exported as a nested JSON object.
    assert finding["details"] == {
        "schema": "ray.train.nccl_hang/v1",
        "data": {"confirm_threshold_s": 600},
    }

    assert stopped["healthEvent"]["finding"]["state"] == "STOPPED"
    assert stopped["healthEvent"]["finding"]["artifacts"] == []
    # Subjects carry over to the next snapshot; artifacts don't.
    assert stopped["healthEvent"]["finding"]["subjects"] == finding["subjects"]


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
