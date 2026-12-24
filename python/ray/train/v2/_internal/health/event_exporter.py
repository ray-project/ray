import logging
import time
import uuid
from collections import defaultdict
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from ray._common.observability.config import is_python_ray_event_enabled
from ray.core.generated.events_base_event_pb2 import RayEvent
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

logger = logging.getLogger(__name__)

HEALTH_EVENT_TYPE = "HEALTH_EVENT"

# HealthSource.library for events from Ray Train.
TRAIN_LIBRARY = "train"

# HealthSource.labels keys that identify the Ray Train workload.
RUN_ID_LABEL = "ray.train.run_id"
ATTEMPT_ID_LABEL = "ray.train.attempt_id"

# The checker_name the HealthManager's own decisions are emitted under.
HEALTH_MANAGER_CHECKER_NAME = "health_manager"

# The HealthDecision.action values Ray Train emits.
DECISION_ACTIONS = ("DIAGNOSE", "REATTEMPT", "EVICT")


def make_subject(
    kind: str, id: str, state: str = "", since: Optional[float] = None
) -> HealthSubject:
    """Builds a HealthSubject.

    Args:
        kind: What the subject is, e.g. "node" or "nccl_communicator".
        id: The subject's ID, e.g. a hex node ID or a communicator hash.
        state: The subject's checker-defined state, e.g. "CONFIRMED".
        since: When the subject entered `state`, in seconds since the epoch.

    Returns:
        The HealthSubject.
    """
    subject = HealthSubject(kind=kind, id=id, state=state)
    if since is not None:
        subject.since.FromNanoseconds(int(since * 1e9))
    return subject


def _severity_override(event: HealthEvent) -> Optional[int]:
    """The RayEvent severity for events whose default severity doesn't fit
    Ray Train, or None to keep the default.

    DIAGNOSE only gathers evidence, so it's INFO; every other action changes
    the run and keeps the default WARNING.
    """
    if event.WhichOneof("body") == "decision" and event.decision.action == "DIAGNOSE":
        return RayEvent.Severity.INFO
    return None


def _make_details(
    schema: Optional[str], data: Optional[Mapping[str, Any]]
) -> Optional[HealthDetails]:
    """Builds HealthDetails, or None if neither argument is given."""
    if schema is None and data is None:
        return None
    if not schema or data is None:
        raise ValueError("A details schema and its data must be given together.")
    details = HealthDetails(schema=schema)
    details.data.update(data)
    return details


class HealthEventExporter:
    """Exports Ray Train's health findings and decisions as HEALTH_EVENT Ray events.

    The exporter owns the bookkeeping that the HealthEvent contract in
    `events_health_event.proto` requires, so individual checkers can't break it:

    - Each checker gets its own instance ID, and `sequence` is strictly
      increasing per instance.
    - A finding is OPEN until it ends RESOLVED or STOPPED. Its finding_id
      emits nothing after that; if the issue recurs, it's reported as a new
      finding with a new finding_id.
    - Each event's RayEvent timestamp is when its observation was made.
    - Every finding event is a full snapshot, with artifacts only on the event
      that produced them.
    - Every event is labeled with the run and current attempt. All of a
      finding's events share one attempt: starting a new attempt STOPs the
      open findings.
    - A checker emits nothing after it stops. Its open findings are STOPPED
      first, so consumers see every finding close. `shutdown` stops every
      started checker, so each checker_started is followed by a
      checker_stopped.

    Events are only exported when `RAY_enable_ray_event` is on and
    `HEALTH_EVENT` is listed in `RAY_ENABLE_PYTHON_RAY_EVENT_TYPES`; the
    bookkeeping runs either way. Invalid arguments raise, but export failures
    are only logged so they can't fail the training run. Not thread-safe: call
    it from the controller's event loop.
    """

    def __init__(self, run_id: str, job_id: str = ""):
        """Initialize the exporter.

        Args:
            run_id: The Ray Train run the events belong to.
            job_id: The hex ID of the Ray job the run belongs to.
        """
        self._enabled = is_python_ray_event_enabled(HEALTH_EVENT_TYPE)
        self._job_id = bytes.fromhex(job_id)
        self._labels: Dict[str, str] = {RUN_ID_LABEL: run_id}
        # checker_name -> the checker's instance ID.
        self._instance_ids: Dict[str, str] = {}
        self._sequences: Dict[str, int] = defaultdict(int)
        # finding_id -> (checker_name, the finding's latest snapshot).
        self._open_findings: Dict[str, Tuple[str, HealthFinding]] = {}
        # Checkers that emitted checker_started and haven't stopped.
        self._started_checkers: Set[str] = set()
        self._stopped_checkers: Set[str] = set()

    def start_attempt(
        self, attempt_id: str, observed_at: Optional[float] = None
    ) -> None:
        """Sets the attempt that later events belong to.

        The previous attempt's open findings are STOPPED first.

        Args:
            attempt_id: The new run attempt.
            observed_at: When the previous attempt ended. Defaults to now.
        """
        self.stop_all_open_findings(observed_at=observed_at)
        self._labels[ATTEMPT_ID_LABEL] = attempt_id

    def open_finding_ids(self, checker_name: Optional[str] = None) -> List[str]:
        """The IDs of findings that haven't been resolved or stopped."""
        return [
            finding_id
            for finding_id, (checker, _) in self._open_findings.items()
            if checker_name is None or checker == checker_name
        ]

    def emit_checker_started(
        self,
        checker_name: str,
        *,
        config_schema: Optional[str] = None,
        config: Optional[Mapping[str, Any]] = None,
        observed_at: Optional[float] = None,
    ) -> None:
        """Reports that a checker began watching.

        Args:
            checker_name: The checker.
            config_schema: The schema of `config`, e.g.
                "ray.train.nccl_hang_config/v1". Required with `config`.
            config: The checker's effective configuration, e.g. its
                thresholds. Must be JSON-serializable.
            observed_at: When the checker started, in seconds since the epoch.
                Defaults to now.
        """
        started = HealthCheckerStarted()
        config_details = _make_details(config_schema, config)
        if config_details is not None:
            started.config.CopyFrom(config_details)
        if checker_name in self._stopped_checkers:
            return
        self._started_checkers.add(checker_name)
        self._emit(checker_name, observed_at, checker_started=started)

    def emit_new_finding(
        self,
        checker_name: str,
        *,
        kind: str,
        summary: str,
        started_at: float,
        subjects: Sequence[HealthSubject] = (),
        artifacts: Sequence[HealthArtifact] = (),
        details_schema: Optional[str] = None,
        details: Optional[Mapping[str, Any]] = None,
        observed_at: Optional[float] = None,
    ) -> Optional[str]:
        """Reports a new finding, including a recurrence of a closed one.

        Args:
            checker_name: The checker that found the issue.
            kind: The kind of issue, e.g. "nccl_hang". Constant across the
                finding's events.
            summary: Short human-readable summary.
            started_at: When the underlying issue began, in seconds since the
                epoch.
            subjects: What is affected, e.g. from `make_subject`.
            artifacts: Evidence for the finding.
            details_schema: The schema of `details`, e.g.
                "ray.train.nccl_hang/v1". Required with `details`.
            details: Checker-specific details. Must be JSON-serializable.
            observed_at: When the observation was made, in seconds since the
                epoch. Defaults to now.

        Returns:
            The generated finding ID, or None if the checker has stopped.
        """
        if checker_name in self._stopped_checkers:
            logger.warning(
                f"Dropping finding from stopped health checker '{checker_name}'."
            )
            return None
        finding = HealthFinding(finding_id=uuid.uuid4().hex, kind=kind, summary=summary)
        finding.started_at.FromNanoseconds(int(started_at * 1e9))
        self._report(
            checker_name,
            finding,
            HealthFinding.State.OPEN,
            subjects=subjects,
            artifacts=artifacts,
            details_schema=details_schema,
            details=details,
            observed_at=observed_at,
        )
        return finding.finding_id

    def emit_updated_finding(
        self,
        finding_id: str,
        *,
        summary: Optional[str] = None,
        subjects: Optional[Sequence[HealthSubject]] = None,
        artifacts: Sequence[HealthArtifact] = (),
        details_schema: Optional[str] = None,
        details: Optional[Mapping[str, Any]] = None,
        observed_at: Optional[float] = None,
    ) -> None:
        """Reports a change to an open finding.

        Args:
            finding_id: The open finding.
            summary: Replaces the latest summary if given.
            subjects: Replaces the latest subjects if given.
            artifacts: Evidence produced since the last event.
            details_schema: The schema of `details`. Required with `details`.
            details: Replaces the latest details if given.
            observed_at: When the observation was made, in seconds since the
                epoch. Defaults to now.
        """
        self._report_open(
            finding_id,
            HealthFinding.State.OPEN,
            summary=summary,
            subjects=subjects,
            artifacts=artifacts,
            details_schema=details_schema,
            details=details,
            observed_at=observed_at,
        )

    def emit_resolved_finding(
        self,
        finding_id: str,
        *,
        summary: Optional[str] = None,
        subjects: Optional[Sequence[HealthSubject]] = None,
        artifacts: Sequence[HealthArtifact] = (),
        details_schema: Optional[str] = None,
        details: Optional[Mapping[str, Any]] = None,
        observed_at: Optional[float] = None,
    ) -> None:
        """Reports that an open finding's issue cleared on its own.

        Args:
            finding_id: The open finding.
            summary: Replaces the latest summary if given.
            subjects: Replaces the latest subjects if given, e.g. an empty
                list once all of them recover.
            artifacts: Evidence produced since the last event.
            details_schema: The schema of `details`. Required with `details`.
            details: Replaces the latest details if given.
            observed_at: When the observation was made, in seconds since the
                epoch. Defaults to now.
        """
        self._report_open(
            finding_id,
            HealthFinding.State.RESOLVED,
            summary=summary,
            subjects=subjects,
            artifacts=artifacts,
            details_schema=details_schema,
            details=details,
            observed_at=observed_at,
        )

    def emit_stopped_finding(
        self,
        finding_id: str,
        *,
        summary: Optional[str] = None,
        subjects: Optional[Sequence[HealthSubject]] = None,
        artifacts: Sequence[HealthArtifact] = (),
        details_schema: Optional[str] = None,
        details: Optional[Mapping[str, Any]] = None,
        observed_at: Optional[float] = None,
    ) -> None:
        """Reports that an open finding ended through an exception or stoppage,
        e.g. the attempt ended while it was ongoing.

        Args:
            finding_id: The open finding.
            summary: Replaces the latest summary if given.
            subjects: Replaces the latest subjects if given.
            artifacts: Evidence produced since the last event.
            details_schema: The schema of `details`. Required with `details`.
            details: Replaces the latest details if given.
            observed_at: When the observation was made, in seconds since the
                epoch. Defaults to now.
        """
        self._report_open(
            finding_id,
            HealthFinding.State.STOPPED,
            summary=summary,
            subjects=subjects,
            artifacts=artifacts,
            details_schema=details_schema,
            details=details,
            observed_at=observed_at,
        )

    def stop_all_open_findings(
        self,
        checker_name: Optional[str] = None,
        observed_at: Optional[float] = None,
    ) -> None:
        """STOPs every open finding, e.g. when the attempt ends.

        Args:
            checker_name: Only stop this checker's findings. Defaults to all.
            observed_at: When the stoppage was observed. Defaults to now.
        """
        for finding_id in self.open_finding_ids(checker_name):
            self.emit_stopped_finding(finding_id, observed_at=observed_at)

    def emit_checker_stopped(
        self,
        checker_name: str,
        reason: int,
        detail: str = "",
        observed_at: Optional[float] = None,
    ) -> None:
        """Reports that a checker stopped watching for good.

        Its open findings are STOPPED first, and later events from it are
        dropped.

        Args:
            checker_name: The checker that stopped.
            reason: A HealthCheckerStopped.Reason value, e.g. SHUTDOWN or
                DEPENDENCY_UNAVAILABLE.
            detail: Human-readable detail, e.g. the exception message.
            observed_at: When the checker stopped. Defaults to now.
        """
        if checker_name in self._stopped_checkers:
            return
        self.stop_all_open_findings(checker_name, observed_at)
        self._started_checkers.discard(checker_name)
        self._stopped_checkers.add(checker_name)
        self._emit(
            checker_name,
            observed_at,
            checker_stopped=HealthCheckerStopped(reason=reason, detail=detail),
        )

    def emit_decision(
        self,
        action: str,
        *,
        reason: str = "",
        finding_ids: Sequence[str] = (),
        targets: Sequence[HealthSubject] = (),
        details_schema: Optional[str] = None,
        details: Optional[Mapping[str, Any]] = None,
        observed_at: Optional[float] = None,
    ) -> Optional[str]:
        """Reports the action the HealthManager is taking.

        Args:
            action: The `Action` enum's name, one of `DECISION_ACTIONS`.
                "NOOP" is ignored.
            reason: Each contributing evaluator's reason, joined.
            finding_ids: The findings the decision acts on.
            targets: What the action targets, e.g. "node" subjects for EVICT
                and DIAGNOSE, and "worker_rank" subjects for DIAGNOSE.
            details_schema: The schema of `details`, e.g.
                "ray.train.health_decision/v1". Required with `details`.
            details: Decision details, e.g. the merged evaluators and the
                on-demand probes to run. Must be JSON-serializable.
            observed_at: When the decision was made. Defaults to now.

        Returns:
            The generated decision ID, or None for NOOP.
        """
        if action == "NOOP":
            return None
        if action not in DECISION_ACTIONS:
            raise ValueError(
                f"Unknown health decision action '{action}'; expected one of "
                f"{DECISION_ACTIONS}."
            )
        decision = HealthDecision(
            decision_id=uuid.uuid4().hex,
            action=action,
            reason=reason,
            finding_ids=finding_ids,
            targets=targets,
        )
        decision_details = _make_details(details_schema, details)
        if decision_details is not None:
            decision.details.CopyFrom(decision_details)
        self._emit(HEALTH_MANAGER_CHECKER_NAME, observed_at, decision=decision)
        return decision.decision_id

    def shutdown(self, observed_at: Optional[float] = None) -> None:
        """Stops every started checker and open finding, then flushes buffered
        events. Call when the controller shuts down.

        Args:
            observed_at: When the shutdown happened. Defaults to now.
        """
        for checker_name in sorted(self._started_checkers):
            self.emit_checker_stopped(
                checker_name,
                HealthCheckerStopped.Reason.SHUTDOWN,
                observed_at=observed_at,
            )
        self.stop_all_open_findings(observed_at=observed_at)
        if not self._enabled:
            return
        from ray._raylet import EventRecorder

        EventRecorder.shutdown()

    def _report_open(self, finding_id: str, state: int, **fields) -> None:
        if finding_id not in self._open_findings:
            logger.warning(
                f"Dropping {HealthFinding.State.Name(state)} event for unknown or "
                f"closed finding {finding_id}."
            )
            return
        self._report(*self._open_findings[finding_id], state, **fields)

    def _report(
        self,
        checker_name: str,
        latest: HealthFinding,
        state: int,
        summary: Optional[str] = None,
        subjects: Optional[Sequence[HealthSubject]] = None,
        artifacts: Sequence[HealthArtifact] = (),
        details_schema: Optional[str] = None,
        details: Optional[Mapping[str, Any]] = None,
        observed_at: Optional[float] = None,
    ) -> None:
        """Emits the finding's next snapshot: `latest` with the given fields
        replaced and only the given artifacts."""
        finding = HealthFinding()
        finding.CopyFrom(latest)
        finding.state = state
        if summary is not None:
            finding.summary = summary
        if subjects is not None:
            del finding.subjects[:]
            finding.subjects.extend(subjects)
        del finding.artifacts[:]
        finding.artifacts.extend(artifacts)
        new_details = _make_details(details_schema, details)
        if new_details is not None:
            finding.details.CopyFrom(new_details)

        if state in (HealthFinding.State.RESOLVED, HealthFinding.State.STOPPED):
            self._open_findings.pop(finding.finding_id, None)
        else:
            self._open_findings[finding.finding_id] = (checker_name, finding)
        self._emit(checker_name, observed_at, finding=finding)

    def _emit(self, checker_name: str, observed_at: Optional[float], **body) -> None:
        if checker_name not in self._instance_ids:
            self._instance_ids[checker_name] = uuid.uuid4().hex
        self._sequences[checker_name] += 1
        if not self._enabled:
            return
        event = HealthEvent(
            source=HealthSource(
                library=TRAIN_LIBRARY,
                checker_name=checker_name,
                instance_id=self._instance_ids[checker_name],
                job_id=self._job_id,
                labels=self._labels,
            ),
            sequence=self._sequences[checker_name],
            **body,
        )
        timestamp_ns = int(
            (observed_at if observed_at is not None else time.time()) * 1e9
        )
        try:
            self._emit_to_recorder(event, timestamp_ns)
        except Exception:
            logger.warning(
                f"Failed to export health event from '{checker_name}'.", exc_info=True
            )

    def _emit_to_recorder(self, event: HealthEvent, timestamp_ns: int) -> None:
        import ray
        from ray._common.observability.health_events import HealthEventBuilder
        from ray._raylet import EventRecorder

        if not ray.is_initialized():
            logger.warning("Ray is not initialized; health events will not be emitted.")
            return
        node = ray._private.worker.global_worker.node
        if node is None:
            logger.warning(
                "Ray node is not initialized; health events will not be emitted."
            )
            return

        if EventRecorder.instance() is None:
            # The aggregator agent is served on the dashboard agent's gRPC
            # server, which listens on metrics_agent_port.
            EventRecorder.initialize(
                aggregator_port=node.metrics_agent_port,
                node_ip=node.node_ip_address,
                node_id_hex=node.node_id,
                max_buffer_size=10000,
                metric_source="health",
            )
        EventRecorder.emit(
            HealthEventBuilder(
                event,
                session_name=node.session_name,
                severity=_severity_override(event),
            ).build(timestamp_ns=timestamp_ns)
        )
