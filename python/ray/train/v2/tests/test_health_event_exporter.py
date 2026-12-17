import sys
from types import SimpleNamespace
from typing import List

import pytest
from google.protobuf.json_format import MessageToDict

from ray.core.generated.events_base_event_pb2 import RayEvent
from ray.core.generated.events_health_event_pb2 import (
    HealthArtifact,
    HealthCheckerStopped,
    HealthEvent,
    HealthFinding,
)
from ray.train.v2._internal.health import event_exporter
from ray.train.v2._internal.health.event_exporter import (
    ATTEMPT_ID_LABEL,
    HEALTH_MANAGER_CHECKER_NAME,
    RUN_ID_LABEL,
    TRAIN_LIBRARY,
    HealthEventExporter,
    _severity_override,
    make_subject,
)

State = HealthFinding.State

_JOB_ID = "01000000"


@pytest.fixture
def recorder(monkeypatch) -> SimpleNamespace:
    """Enables export and captures what is sent to the recorder: the
    HealthEvents and their RayEvent timestamps, in nanoseconds."""
    sent = SimpleNamespace(events=[], timestamps_ns=[])

    def record(self, event, timestamp_ns):
        sent.events.append(event)
        sent.timestamps_ns.append(timestamp_ns)

    monkeypatch.setattr(event_exporter, "is_python_ray_event_enabled", lambda _: True)
    monkeypatch.setattr(HealthEventExporter, "_emit_to_recorder", record)
    return sent


@pytest.fixture
def emitted(recorder) -> List[HealthEvent]:
    """The HealthEvents sent to the recorder."""
    return recorder.events


def _new_exporter() -> HealthEventExporter:
    exporter = HealthEventExporter(run_id="run-1", job_id=_JOB_ID)
    exporter.start_attempt("attempt-1")
    return exporter


def _new_finding(exporter: HealthEventExporter, checker_name: str = "probe"):
    return exporter.emit_new_finding(
        checker_name, kind="test", summary="s", started_at=0.0
    )


def test_finding_lifecycle(recorder, emitted):
    exporter = _new_exporter()

    finding_id = exporter.emit_new_finding(
        "nccl_hang_detector",
        kind="nccl_hang",
        summary="1 communicator stalled",
        started_at=100.0,
        subjects=[make_subject("nccl_communicator", "a", "SUSPECTED", since=100.0)],
        artifacts=[HealthArtifact(name="ras_report", uri="s3://bucket/ras.txt")],
        details_schema="ray.train.nccl_hang/v1",
        details={"confirm_threshold_s": 600},
        observed_at=101.0,
    )
    exporter.emit_updated_finding(
        finding_id,
        summary="2 communicators stalled",
        subjects=[
            make_subject("nccl_communicator", "a", "CONFIRMED", since=110.0),
            make_subject("nccl_communicator", "b", "SUSPECTED", since=105.0),
        ],
    )
    exporter.emit_updated_finding(finding_id, summary="still 2 stalled")
    exporter.emit_resolved_finding(
        finding_id,
        subjects=[],
        details_schema="ray.train.nccl_hang/v1",
        details={"confirm_threshold_s": 300},
    )

    assert [e.finding.state for e in emitted] == [
        State.OPEN,
        State.OPEN,
        State.OPEN,
        State.RESOLVED,
    ]
    assert [e.sequence for e in emitted] == [1, 2, 3, 4]
    assert all(e.finding.finding_id == finding_id for e in emitted)
    # The observation time is the RayEvent timestamp.
    assert recorder.timestamps_ns[0] == 101 * 10**9

    new, updated, kept, resolved = (e.finding for e in emitted)
    assert new.kind == "nccl_hang"
    assert [(s.id, s.state) for s in new.subjects] == [("a", "SUSPECTED")]
    assert new.subjects[0].since.ToNanoseconds() == 100 * 10**9
    assert [a.uri for a in new.artifacts] == ["s3://bucket/ras.txt"]
    assert new.details.schema == "ray.train.nccl_hang/v1"
    assert MessageToDict(new.details.data) == {"confirm_threshold_s": 600}
    # Artifacts are only on the event that produced them.
    assert not updated.artifacts
    # Every event is a full snapshot: omitted fields keep their latest values.
    assert all(f.kind == "nccl_hang" for f in (updated, kept, resolved))
    assert all(f.started_at.ToNanoseconds() == 100 * 10**9 for f in (updated, kept))
    assert [(s.id, s.state) for s in kept.subjects] == [
        ("a", "CONFIRMED"),
        ("b", "SUSPECTED"),
    ]
    assert MessageToDict(kept.details.data) == {"confirm_threshold_s": 600}
    # Given fields replace the latest ones, rather than merging into them.
    assert resolved.summary == "still 2 stalled"
    assert not resolved.subjects
    assert MessageToDict(resolved.details.data) == {"confirm_threshold_s": 300}
    assert exporter.open_finding_ids() == []


def test_source(emitted):
    exporter = _new_exporter()

    _new_finding(exporter, "a")
    exporter.emit_decision("REATTEMPT")
    _new_finding(exporter, "a")

    sources = [e.source for e in emitted]
    assert all(s.library == TRAIN_LIBRARY for s in sources)
    assert all(s.job_id == bytes.fromhex(_JOB_ID) for s in sources)
    assert all(
        dict(s.labels) == {RUN_ID_LABEL: "run-1", ATTEMPT_ID_LABEL: "attempt-1"}
        for s in sources
    )
    assert [s.checker_name for s in sources] == ["a", HEALTH_MANAGER_CHECKER_NAME, "a"]
    # Each checker has one instance ID for the exporter's lifetime.
    assert sources[0].instance_id == sources[2].instance_id
    assert sources[0].instance_id != sources[1].instance_id
    # A recreated exporter starts new instances.
    _new_finding(_new_exporter(), "a")
    assert emitted[-1].source.instance_id != sources[0].instance_id


def test_closed_finding_id_is_final(emitted):
    exporter = _new_exporter()

    finding_id = _new_finding(exporter)
    exporter.emit_stopped_finding(finding_id)
    exporter.emit_updated_finding(finding_id, summary="s2")
    exporter.emit_resolved_finding(finding_id)

    assert [e.finding.state for e in emitted] == [State.OPEN, State.STOPPED]


def test_recurrence_is_a_new_finding(emitted):
    exporter = _new_exporter()

    finding_ids = []
    for _ in range(2):
        finding_id = _new_finding(exporter)
        exporter.emit_updated_finding(finding_id, summary="s2")
        exporter.emit_resolved_finding(finding_id)
        finding_ids.append(finding_id)

    assert finding_ids[0] != finding_ids[1]
    assert [(e.finding.finding_id, e.finding.state) for e in emitted] == [
        (finding_ids[0], State.OPEN),
        (finding_ids[0], State.OPEN),
        (finding_ids[0], State.RESOLVED),
        (finding_ids[1], State.OPEN),
        (finding_ids[1], State.OPEN),
        (finding_ids[1], State.RESOLVED),
    ]
    assert [e.sequence for e in emitted] == [1, 2, 3, 4, 5, 6]


def test_sequences_are_per_checker(emitted):
    exporter = _new_exporter()

    _new_finding(exporter, "a")
    _new_finding(exporter, "b")
    exporter.emit_checker_started("a")
    exporter.emit_decision("REATTEMPT")

    assert [(e.source.checker_name, e.sequence) for e in emitted] == [
        ("a", 1),
        ("b", 1),
        ("a", 2),
        (HEALTH_MANAGER_CHECKER_NAME, 1),
    ]


def test_checker_started(emitted):
    exporter = _new_exporter()

    exporter.emit_checker_started(
        "nccl_hang_detector",
        config_schema="ray.train.nccl_hang_config/v1",
        config={"suspect_threshold_s": 120, "probes": ["ras"]},
    )
    exporter.emit_checker_started("probe")

    configured, bare = (e.checker_started for e in emitted)
    assert configured.config.schema == "ray.train.nccl_hang_config/v1"
    assert MessageToDict(configured.config.data) == {
        "suspect_threshold_s": 120,
        "probes": ["ras"],
    }
    assert not bare.HasField("config")


def test_checker_stopped_stops_its_open_findings(emitted):
    exporter = _new_exporter()

    a1 = _new_finding(exporter, "a")
    b1 = _new_finding(exporter, "b")
    exporter.emit_checker_stopped(
        "a", HealthCheckerStopped.Reason.DEPENDENCY_UNAVAILABLE, "ncclras missing"
    )
    # Dropped: the checker has stopped, and it's only reported once.
    assert _new_finding(exporter, "a") is None
    exporter.emit_checker_started("a")
    exporter.emit_checker_stopped("a", HealthCheckerStopped.Reason.INTERNAL_ERROR)

    a_events = [e for e in emitted if e.source.checker_name == "a"]
    assert [e.WhichOneof("body") for e in a_events] == [
        "finding",
        "finding",
        "checker_stopped",
    ]
    assert a_events[1].finding.finding_id == a1
    assert a_events[1].finding.state == State.STOPPED
    assert a_events[2].checker_stopped.detail == "ncclras missing"
    assert [e.sequence for e in a_events] == [1, 2, 3]
    assert exporter.open_finding_ids() == [b1]


def test_shutdown_stops_started_checkers_and_open_findings(emitted):
    exporter = _new_exporter()

    exporter.emit_checker_started("a")
    a1 = _new_finding(exporter, "a")
    b1 = _new_finding(exporter, "b")
    exporter.emit_checker_started("c")
    exporter.emit_checker_stopped("c", HealthCheckerStopped.Reason.INTERNAL_ERROR)
    del emitted[:]

    exporter.shutdown(observed_at=5.0)

    # "a" is stopped with SHUTDOWN after its finding; "b" never started, so
    # only its finding is stopped; "c" had already stopped.
    assert [(e.source.checker_name, e.WhichOneof("body")) for e in emitted] == [
        ("a", "finding"),
        ("a", "checker_stopped"),
        ("b", "finding"),
    ]
    assert [e.finding.finding_id for e in emitted if e.HasField("finding")] == [
        a1,
        b1,
    ]
    assert emitted[1].checker_stopped.reason == HealthCheckerStopped.Reason.SHUTDOWN
    assert exporter.open_finding_ids() == []


def test_stop_open_findings(emitted):
    exporter = _new_exporter()

    _new_finding(exporter, "a")
    b1 = _new_finding(exporter, "b")
    exporter.stop_all_open_findings("a")
    assert exporter.open_finding_ids() == [b1]

    exporter.stop_all_open_findings()
    assert exporter.open_finding_ids() == []
    assert [e.finding.state for e in emitted[2:]] == [State.STOPPED, State.STOPPED]


def test_emit_decision(emitted):
    exporter = _new_exporter()

    decision_id = exporter.emit_decision(
        "DIAGNOSE",
        reason="rank 3 slow",
        finding_ids=["f1"],
        targets=[make_subject("node", "ab" * 28), make_subject("worker_rank", "3")],
        details_schema="ray.train.health_decision/v1",
        details={"evaluators": ["ThermalStraggler"], "on_demand_probes": ["Nccl"]},
    )
    assert exporter.emit_decision("NOOP") is None

    assert len(emitted) == 1
    decision = emitted[0].decision
    assert decision.decision_id == decision_id
    assert decision.action == "DIAGNOSE"
    assert list(decision.finding_ids) == ["f1"]
    assert [(t.kind, t.id) for t in decision.targets] == [
        ("node", "ab" * 28),
        ("worker_rank", "3"),
    ]
    assert decision.details.schema == "ray.train.health_decision/v1"
    assert MessageToDict(decision.details.data) == {
        "evaluators": ["ThermalStraggler"],
        "on_demand_probes": ["Nccl"],
    }


@pytest.mark.parametrize(
    "action, severity",
    [("DIAGNOSE", RayEvent.Severity.INFO), ("EVICT", None), ("REATTEMPT", None)],
)
def test_decision_severity(emitted, action, severity):
    _new_exporter().emit_decision(action)

    assert _severity_override(emitted[0]) == severity


def test_start_attempt_stops_open_findings(emitted):
    exporter = _new_exporter()

    finding_id = _new_finding(exporter)
    exporter.start_attempt("attempt-2")
    exporter.emit_decision("REATTEMPT")

    assert [
        (e.WhichOneof("body"), e.source.labels[ATTEMPT_ID_LABEL]) for e in emitted
    ] == [
        ("finding", "attempt-1"),
        ("finding", "attempt-1"),
        ("decision", "attempt-2"),
    ]
    assert emitted[1].finding.finding_id == finding_id
    assert emitted[1].finding.state == State.STOPPED
    assert exporter.open_finding_ids() == []


@pytest.mark.parametrize(
    "call",
    [
        # Details without a schema, and a schema without details.
        lambda ex: ex.emit_new_finding(
            "probe", kind="k", summary="s", started_at=0.0, details={"a": 1}
        ),
        lambda ex: ex.emit_new_finding(
            "probe", kind="k", summary="s", started_at=0.0, details_schema="x/v1"
        ),
        # Not JSON-serializable.
        lambda ex: ex.emit_new_finding(
            "probe",
            kind="k",
            summary="s",
            started_at=0.0,
            details_schema="x/v1",
            details={"a": object()},
        ),
        lambda ex: ex.emit_new_finding(
            "probe", kind="k", summary="s", started_at=0.0, subjects=["node"]
        ),
        lambda ex: ex.emit_checker_started("probe", config={"a": 1}),
        lambda ex: ex.emit_decision("NOT_AN_ACTION"),
    ],
)
def test_invalid_input_raises_without_side_effects(emitted, call):
    exporter = _new_exporter()

    with pytest.raises((ValueError, TypeError)):
        call(exporter)
    assert emitted == []
    assert exporter.open_finding_ids() == []


def test_export_errors_are_swallowed(monkeypatch):
    def failing_emit(self, event, timestamp_ns):
        raise RuntimeError("export pipeline down")

    monkeypatch.setattr(event_exporter, "is_python_ray_event_enabled", lambda _: True)
    monkeypatch.setattr(HealthEventExporter, "_emit_to_recorder", failing_emit)
    exporter = _new_exporter()

    finding_id = _new_finding(exporter)
    # Bookkeeping still advances so the finding stays open.
    assert exporter.open_finding_ids() == [finding_id]


def test_disabled_by_default(monkeypatch):
    sent = []
    monkeypatch.setattr(
        HealthEventExporter, "_emit_to_recorder", lambda self, e, ts: sent.append(e)
    )
    exporter = _new_exporter()

    finding_id = _new_finding(exporter)
    exporter.emit_resolved_finding(finding_id)
    assert sent == []
    assert exporter.open_finding_ids() == []


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
