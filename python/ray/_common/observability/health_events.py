"""Event builder for health events.

This module provides the InternalEventBuilder subclass for emitting the health
plane's findings, decisions, and checker starts and shutdowns via the Ray event
export framework.
"""

from typing import Optional

from ray._common.observability.internal_event import InternalEventBuilder
from ray.core.generated.events_base_event_pb2 import RayEvent as RayEventProto
from ray.core.generated.events_health_event_pb2 import (
    HealthCheckerStopped,
    HealthEvent,
    HealthFinding,
)
from ray.util.annotations import DeveloperAPI

Severity = RayEventProto.Severity


@DeveloperAPI
class HealthEventBuilder(InternalEventBuilder):
    """Builds a RayEvent wrapping a HealthEvent.

    The entity ID, default severity, and message are derived from the event's
    body:

    - finding: the finding_id, WARNING (INFO once RESOLVED), and the summary.
    - decision: the decision_id, WARNING, and the reason.
    - checker_started: the source's instance_id, INFO, and no message.
    - checker_stopped: the source's instance_id, INFO for SHUTDOWN (ERROR for
      INTERNAL_ERROR, WARNING otherwise), and the detail.
    """

    def __init__(
        self,
        health_event: HealthEvent,
        session_name: str = "",
        severity: Optional[int] = None,
    ):
        """Initialize the builder.

        Args:
            health_event: The HealthEvent to wrap. It must have a body set.
            session_name: The Ray session name.
            severity: A RayEvent.Severity that overrides the one derived from
                the body, e.g. for a library-defined decision action.
        """
        body = health_event.WhichOneof("body")
        if body == "finding":
            finding = health_event.finding
            self._entity_id = finding.finding_id
            resolved = finding.state == HealthFinding.State.RESOLVED
            derived_severity = Severity.INFO if resolved else Severity.WARNING
            message = finding.summary
        elif body == "decision":
            decision = health_event.decision
            self._entity_id = decision.decision_id
            derived_severity = Severity.WARNING
            message = decision.reason
        elif body == "checker_started":
            self._entity_id = health_event.source.instance_id
            derived_severity = Severity.INFO
            message = ""
        elif body == "checker_stopped":
            stopped = health_event.checker_stopped
            self._entity_id = health_event.source.instance_id
            derived_severity = {
                HealthCheckerStopped.Reason.SHUTDOWN: Severity.INFO,
                HealthCheckerStopped.Reason.INTERNAL_ERROR: Severity.ERROR,
            }.get(stopped.reason, Severity.WARNING)
            message = stopped.detail
        else:
            raise ValueError("HealthEvent has no body set.")

        super().__init__(
            source_type=RayEventProto.SourceType.RAY_LIBRARY,
            event_type=RayEventProto.EventType.HEALTH_EVENT,
            nested_event_field_number=RayEventProto.HEALTH_EVENT_FIELD_NUMBER,
            severity=severity if severity is not None else derived_severity,
            message=message,
            session_name=session_name,
        )
        self._health_event = health_event

    def get_entity_id(self) -> str:
        return self._entity_id

    def serialize_event_data(self) -> bytes:
        return self._health_event.SerializeToString()
