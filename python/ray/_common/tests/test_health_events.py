import sys

import pytest

from ray._common.observability.health_events import HealthEventBuilder
from ray.core.generated.events_base_event_pb2 import RayEvent as RayEventProto
from ray.core.generated.events_health_event_pb2 import (
    HealthArtifact,
    HealthCheckerStarted,
    HealthCheckerStopped,
    HealthDecision,
    HealthDetails,
    HealthEvent,
    HealthFinding,
    HealthSource,
    HealthSubject,
)

Severity = RayEventProto.Severity


def _source(checker_name: str) -> HealthSource:
    return HealthSource(
        library="train",
        checker_name=checker_name,
        instance_id=f"{checker_name}-instance",
        job_id=b"\x01\x00\x00\x00",
        labels={"ray.train.run_id": "run-1", "ray.train.attempt_id": "attempt-1"},
    )


def _finding_event(state: int) -> HealthEvent:
    details = HealthDetails(schema="ray.train.nccl_hang/v1")
    details.data.update({"confirm_threshold_s": 600, "probes": ["ras"]})
    return HealthEvent(
        source=_source("nccl_hang_detector"),
        sequence=1,
        finding=HealthFinding(
            finding_id="finding-1",
            state=state,
            kind="nccl_hang",
            summary="2 communicators stalled",
            subjects=[
                HealthSubject(kind="nccl_communicator", id="0xa", state="CONFIRMED"),
                HealthSubject(kind="nccl_communicator", id="0xb", state="SUSPECTED"),
            ],
            artifacts=[HealthArtifact(name="ras_report", uri="s3://bucket/ras.txt")],
            details=details,
        ),
    )


def _started_event() -> HealthEvent:
    return HealthEvent(
        source=_source("nccl_hang_detector"),
        sequence=1,
        checker_started=HealthCheckerStarted(),
    )


def _stopped_event(reason: int) -> HealthEvent:
    return HealthEvent(
        source=_source("nccl_hang_detector"),
        sequence=2,
        checker_stopped=HealthCheckerStopped(reason=reason, detail="ncclras missing"),
    )


def _decision_event(action: str) -> HealthEvent:
    return HealthEvent(
        source=_source("health_manager"),
        sequence=1,
        decision=HealthDecision(decision_id="decision-1", action=action, reason="hang"),
    )


@pytest.mark.parametrize(
    "event, entity_id, severity, message",
    [
        (
            _finding_event(HealthFinding.State.OPEN),
            "finding-1",
            Severity.WARNING,
            "2 communicators stalled",
        ),
        (
            _finding_event(HealthFinding.State.RESOLVED),
            "finding-1",
            Severity.INFO,
            "2 communicators stalled",
        ),
        (
            _finding_event(HealthFinding.State.STOPPED),
            "finding-1",
            Severity.WARNING,
            "2 communicators stalled",
        ),
        (
            _started_event(),
            "nccl_hang_detector-instance",
            Severity.INFO,
            "",
        ),
        (
            _stopped_event(HealthCheckerStopped.Reason.SHUTDOWN),
            "nccl_hang_detector-instance",
            Severity.INFO,
            "ncclras missing",
        ),
        (
            _stopped_event(HealthCheckerStopped.Reason.DEPENDENCY_UNAVAILABLE),
            "nccl_hang_detector-instance",
            Severity.WARNING,
            "ncclras missing",
        ),
        (
            _stopped_event(HealthCheckerStopped.Reason.INTERNAL_ERROR),
            "nccl_hang_detector-instance",
            Severity.ERROR,
            "ncclras missing",
        ),
        (
            _decision_event("EVICT"),
            "decision-1",
            Severity.WARNING,
            "hang",
        ),
    ],
)
def test_derived_fields(event, entity_id, severity, message):
    builder = HealthEventBuilder(event, session_name="session_x")

    assert builder.get_entity_id() == entity_id
    assert builder._severity == severity
    assert builder._message == message
    assert builder._source_type == RayEventProto.SourceType.RAY_LIBRARY
    assert builder._event_type == RayEventProto.EventType.HEALTH_EVENT
    assert builder._nested_event_field_number == RayEventProto.HEALTH_EVENT_FIELD_NUMBER


def test_severity_override():
    builder = HealthEventBuilder(_decision_event("DIAGNOSE"), severity=Severity.INFO)

    assert builder._severity == Severity.INFO


def test_serialized_data_round_trips_through_ray_event():
    event = _finding_event(HealthFinding.State.OPEN)
    builder = HealthEventBuilder(event)

    # The C++ recorder parses the bytes into RayEvent.health_event.
    ray_event = RayEventProto()
    ray_event.health_event.ParseFromString(builder.serialize_event_data())
    assert ray_event.health_event == event


def test_rejects_event_without_body():
    with pytest.raises(ValueError, match="no body"):
        HealthEventBuilder(HealthEvent(source=_source("x")))


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
