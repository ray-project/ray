from typing import Dict, List, Optional

from google.protobuf.timestamp_pb2 import Timestamp

import ray._private.ray_constants as ray_constants
from ray._common.observability.internal_event import InternalEventBuilder
from ray.core.generated.events_autoscaler_config_definition_event_pb2 import (
    AutoscalerConfigDefinitionEvent,
)
from ray.core.generated.events_autoscaler_node_provisioning_event_pb2 import (
    AutoscalerNodeProvisioningEvent,
)
from ray.core.generated.events_autoscaler_scaling_decision_event_pb2 import (
    AutoscalerScalingDecisionEvent,
)
from ray.core.generated.events_base_event_pb2 import RayEvent as RayEventProto

# Event type names (from RayEvent.EventType in
# src/ray/protobuf/public/events_base_event.proto) for autoscaler events
# emitted through the Python EventRecorder (One-Event framework).
AUTOSCALER_CONFIG_DEFINITION_EVENT_TYPE = "AUTOSCALER_CONFIG_DEFINITION_EVENT"
AUTOSCALER_SCALING_DECISION_EVENT_TYPE = "AUTOSCALER_SCALING_DECISION_EVENT"
AUTOSCALER_NODE_PROVISIONING_EVENT_TYPE = "AUTOSCALER_NODE_PROVISIONING_EVENT"
AUTOSCALER_EVENT_TYPES = frozenset(
    {
        AUTOSCALER_CONFIG_DEFINITION_EVENT_TYPE,
        AUTOSCALER_SCALING_DECISION_EVENT_TYPE,
        AUTOSCALER_NODE_PROVISIONING_EVENT_TYPE,
    }
)


def is_ray_event_enabled(event_type: Optional[str] = None) -> bool:
    """Check whether Python-side ONE-event publishing is active.

    Args:
        event_type: When given, check that specific RayEvent.EventType name
            against RAY_ENABLE_PYTHON_RAY_EVENT_TYPES; otherwise check whether
            any autoscaler event type is enabled.

    Returns:
        True if publishing is enabled for the given (or any autoscaler)
        event type.
    """
    if event_type is not None:
        return event_type in ray_constants.RAY_ENABLE_PYTHON_RAY_EVENT_TYPES
    return bool(
        AUTOSCALER_EVENT_TYPES & ray_constants.RAY_ENABLE_PYTHON_RAY_EVENT_TYPES
    )


def _epoch_to_protobuf_timestamp(epoch: float) -> Timestamp:
    return Timestamp(seconds=int(epoch), nanos=int((epoch % 1) * 1e9))


# ---------------------------------------------------------------------------
# AutoscalerConfigDefinitionEvent
# ---------------------------------------------------------------------------


class AutoscalerConfigDefinitionEventBuilder(InternalEventBuilder):
    """Builds an AutoscalerConfigDefinitionEvent.

    Emitted once when the autoscaler starts (or whenever config changes).
    """

    def __init__(
        self,
        autoscaler_version: int,
        cloud_provider_type: str,
        max_workers: int,
        available_node_types: List[Dict],
        upscaling_speed: float = 0.0,
        session_name: str = "",
    ):
        """Initialize the config definition event builder.

        Args:
            autoscaler_version: The autoscaler version enum value
                (AutoscalerConfigDefinitionEvent.AutoscalerVersion).
            cloud_provider_type: The type of cloud provider
                ("aws", "gcp", etc).
            max_workers: The maximum number of workers.
            available_node_types: List of dicts, each with keys
                ``ray_node_type_name``, ``min_worker_nodes``,
                ``max_worker_nodes``, ``idle_timeout_s`` (float, or None to
                inherit the cluster-wide idle timeout), ``resources`` (dict),
                and ``labels`` (dict).
            upscaling_speed: The upscaling speed.
            session_name: The Ray session name.
        """
        super().__init__(
            source_type=RayEventProto.SourceType.AUTOSCALER,
            event_type=RayEventProto.EventType.AUTOSCALER_CONFIG_DEFINITION_EVENT,
            nested_event_field_number=RayEventProto.AUTOSCALER_CONFIG_DEFINITION_EVENT_FIELD_NUMBER,
            session_name=session_name,
        )
        self._autoscaler_version = autoscaler_version
        self._cloud_provider_type = cloud_provider_type
        self._max_workers = max_workers
        self._available_node_types = available_node_types
        self._upscaling_speed = upscaling_speed

    def get_entity_id(self) -> str:
        return "autoscaler_config"

    def serialize_event_data(self) -> bytes:
        event = AutoscalerConfigDefinitionEvent()
        event.autoscaler_version = self._autoscaler_version
        event.cloud_provider_type = self._cloud_provider_type
        event.max_workers = self._max_workers
        event.upscaling_speed = self._upscaling_speed

        for nt in self._available_node_types:
            cfg = event.available_node_types.add()
            cfg.ray_node_type_name = nt.get("ray_node_type_name", "")
            cfg.min_worker_nodes = nt.get("min_worker_nodes", 0)
            cfg.max_worker_nodes = nt.get("max_worker_nodes", 0)
            if nt.get("idle_timeout_s") is not None:
                cfg.idle_timeout_s = nt["idle_timeout_s"]
            for k, v in nt.get("resources", {}).items():
                cfg.resources[k] = v
            for k, v in nt.get("labels", {}).items():
                cfg.labels[k] = v

        return event.SerializeToString()


# ---------------------------------------------------------------------------
# AutoscalerScalingDecisionEvent
# ---------------------------------------------------------------------------


def _fill_resource_bundle(
    bundle: AutoscalerScalingDecisionEvent.ResourceBundle, bundle_dict: Dict
) -> None:
    """Fill a ResourceBundle proto from a resource bundle dict (see
    ``AutoscalerScalingDecisionEventBuilder`` for the dict format)."""
    for k, v in bundle_dict.get("resources", {}).items():
        bundle.resources[k] = v
    bundle.count = bundle_dict.get("count", 1)
    for selector in bundle_dict.get("label_selectors", []):
        selector_msg = bundle.label_selectors.add()
        for label_constraint in selector:
            constraint = selector_msg.label_constraints.add()
            constraint.label_key = label_constraint.get("label_key", "")
            constraint.operator = label_constraint.get("operator", "")
            constraint.values.extend(label_constraint.get("values", []))


class AutoscalerScalingDecisionEventBuilder(InternalEventBuilder):
    """Builds an AutoscalerScalingDecisionEvent.

    Emitted when the autoscaler scaling decision changes (consecutive
    identical decisions are deduplicated by the event logger).
    """

    def __init__(
        self,
        launch_actions: Optional[List[Dict]] = None,
        terminate_actions: Optional[List[Dict]] = None,
        cluster_resources_after: Optional[Dict[str, float]] = None,
        infeasible_resource_requests: Optional[List[Dict]] = None,
        infeasible_gang_resource_requests: Optional[List[Dict]] = None,
        infeasible_cluster_resource_constraints: Optional[List[Dict]] = None,
        session_name: str = "",
    ):
        """Initialize the scaling decision event builder.

        Args:
            launch_actions: List of dicts with ``ray_node_type_name``
                and ``count`` keys.
            terminate_actions: List of dicts with ``cause``
                (TerminationCause enum int), ``ray_node_type_name``,
                and ``count`` keys.
            cluster_resources_after: Resource name to amount mapping.
            infeasible_resource_requests: List of resource bundle dicts
                with ``resources`` (dict), ``count`` (int) and optional
                ``label_selectors``: a list of selectors, each a list of
                dicts with ``label_key``, ``operator`` and ``values``.
                Multiple selectors are fallback options.
            infeasible_gang_resource_requests: List of dicts with
                ``bundle_selectors`` (a list of fallback options, each a
                list of resource bundle dicts) and ``details`` (str) keys.
            infeasible_cluster_resource_constraints: List of dicts
                with ``resource_requests`` containing request/count
                pairs.
            session_name: The Ray session name.
        """
        super().__init__(
            source_type=RayEventProto.SourceType.AUTOSCALER,
            event_type=RayEventProto.EventType.AUTOSCALER_SCALING_DECISION_EVENT,
            nested_event_field_number=RayEventProto.AUTOSCALER_SCALING_DECISION_EVENT_FIELD_NUMBER,
            session_name=session_name,
        )
        self._launch_actions = launch_actions or []
        self._terminate_actions = terminate_actions or []
        self._cluster_resources_after = cluster_resources_after or {}
        self._infeasible_resource_requests = infeasible_resource_requests or []
        self._infeasible_gang_resource_requests = (
            infeasible_gang_resource_requests or []
        )
        self._infeasible_cluster_resource_constraints = (
            infeasible_cluster_resource_constraints or []
        )

    def get_entity_id(self) -> str:
        return "autoscaler_scaling_decision"

    def serialize_event_data(self) -> bytes:
        event = AutoscalerScalingDecisionEvent()

        for launch_action in self._launch_actions:
            action = event.launch_actions.add()
            action.ray_node_type_name = launch_action.get("ray_node_type_name", "")
            action.count = launch_action.get("count", 0)

        for terminate_action in self._terminate_actions:
            action = event.terminate_actions.add()
            action.cause = terminate_action.get("cause", 0)
            action.ray_node_type_name = terminate_action.get("ray_node_type_name", "")
            action.count = terminate_action.get("count", 0)

        for k, v in self._cluster_resources_after.items():
            event.cluster_resources_after[k] = v

        for req in self._infeasible_resource_requests:
            _fill_resource_bundle(event.infeasible_resource_requests.add(), req)

        for gang in self._infeasible_gang_resource_requests:
            gang_msg = event.infeasible_gang_resource_requests.add()
            for bundles in gang.get("bundle_selectors", []):
                selector_msg = gang_msg.bundle_selectors.add()
                for b in bundles:
                    _fill_resource_bundle(selector_msg.bundles.add(), b)
            gang_msg.details = gang.get("details", "")

        for constraint in self._infeasible_cluster_resource_constraints:
            constraint_msg = event.infeasible_cluster_resource_constraints.add()
            for rr in constraint.get("resource_requests", []):
                rr_msg = constraint_msg.resource_requests.add()
                for k, v in rr.get("request", {}).items():
                    rr_msg.request.resources[k] = v
                rr_msg.count = rr.get("count", 0)

        return event.SerializeToString()


# ---------------------------------------------------------------------------
# AutoscalerNodeProvisioningEvent
# ---------------------------------------------------------------------------


class AutoscalerNodeProvisioningEventBuilder(InternalEventBuilder):
    """Builds an AutoscalerNodeProvisioningEvent.

    Emitted when pending/failed instance state changes.
    """

    def __init__(
        self,
        requested_instances: Optional[List[Dict]] = None,
        allocated_instances: Optional[List[Dict]] = None,
        failed_instances: Optional[List[Dict]] = None,
        session_name: str = "",
    ):
        """Initialize the node provisioning event builder.

        Args:
            requested_instances: List of dicts with
                ``instance_type_name``, ``ray_node_type_name``,
                ``count``, and optional ``request_ts`` (float epoch
                seconds) keys.
            allocated_instances: List of dicts with
                ``instance_type_name``, ``ray_node_type_name``,
                ``instance_id``, and ``ip_address`` keys.
            failed_instances: List of dicts with
                ``instance_type_name``, ``ray_node_type_name``,
                ``count``, ``reason``, ``start_ts`` (float), and
                ``failed_ts`` (float) keys.
            session_name: The Ray session name.
        """
        super().__init__(
            source_type=RayEventProto.SourceType.AUTOSCALER,
            event_type=RayEventProto.EventType.AUTOSCALER_NODE_PROVISIONING_EVENT,
            nested_event_field_number=RayEventProto.AUTOSCALER_NODE_PROVISIONING_EVENT_FIELD_NUMBER,
            session_name=session_name,
        )
        self._requested_instances = requested_instances or []
        self._allocated_instances = allocated_instances or []
        self._failed_instances = failed_instances or []

    def get_entity_id(self) -> str:
        return "autoscaler_provisioning"

    def serialize_event_data(self) -> bytes:
        event = AutoscalerNodeProvisioningEvent()

        for requested_instance in self._requested_instances:
            msg = event.requested_instances.add()
            msg.instance_type_name = requested_instance.get("instance_type_name", "")
            msg.ray_node_type_name = requested_instance.get("ray_node_type_name", "")
            msg.count = requested_instance.get("count", 0)
            if requested_instance.get("request_ts", 0) > 0:
                msg.request_ts.CopyFrom(
                    _epoch_to_protobuf_timestamp(requested_instance["request_ts"])
                )

        for allocated_instance in self._allocated_instances:
            msg = event.allocated_instances.add()
            msg.instance_type_name = allocated_instance.get("instance_type_name", "")
            msg.ray_node_type_name = allocated_instance.get("ray_node_type_name", "")
            msg.instance_id = allocated_instance.get("instance_id", "")
            msg.ip_address = allocated_instance.get("ip_address", "")

        for failed_instance in self._failed_instances:
            msg = event.failed_instances.add()
            msg.instance_type_name = failed_instance.get("instance_type_name", "")
            msg.ray_node_type_name = failed_instance.get("ray_node_type_name", "")
            msg.count = failed_instance.get("count", 0)
            msg.reason = failed_instance.get("reason", "")
            if failed_instance.get("start_ts", 0) > 0:
                msg.start_ts.CopyFrom(
                    _epoch_to_protobuf_timestamp(failed_instance["start_ts"])
                )
            if failed_instance.get("failed_ts", 0) > 0:
                msg.failed_ts.CopyFrom(
                    _epoch_to_protobuf_timestamp(failed_instance["failed_ts"])
                )

        return event.SerializeToString()
