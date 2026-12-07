import logging
import os
import sys

import pytest

from ray._common.observability.autoscaler_events import (
    AutoscalerConfigDefinitionEventBuilder,
    AutoscalerScalingDecisionEventBuilder,
)
from ray.autoscaler.v2.event_logger import (
    AutoscalerEventLogger,
    _gang_request_to_dict,
    _resource_requests_to_bundle_dicts,
)
from ray.autoscaler.v2.tests.util import MockEventLogger
from ray.autoscaler.v2.utils import ResourceRequestUtil
from ray.core.generated.autoscaler_pb2 import (
    BundleSelector,
    ClusterResourceConstraint,
    GangResourceRequest,
)
from ray.core.generated.common_pb2 import LabelSelectorOperator
from ray.core.generated.events_autoscaler_config_definition_event_pb2 import (
    AutoscalerConfigDefinitionEvent,
)
from ray.core.generated.events_autoscaler_scaling_decision_event_pb2 import (
    AutoscalerScalingDecisionEvent,
)
from ray.core.generated.instance_manager_pb2 import LaunchRequest, TerminationRequest

# coding: utf-8


OUTDATED = TerminationRequest.Cause.OUTDATED
IDLE = TerminationRequest.Cause.IDLE
MAX_NUM_NODE_PER_TYPE = TerminationRequest.Cause.MAX_NUM_NODE_PER_TYPE
MAX_NUM_NODES = TerminationRequest.Cause.MAX_NUM_NODES


def launch_request(instance_type: str, count: int) -> LaunchRequest:
    return LaunchRequest(
        instance_type=instance_type,
        count=count,
    )


def termination_request(
    instance_type: str, cause: TerminationRequest.Cause
) -> TerminationRequest:
    return TerminationRequest(
        instance_id="",
        instance_type=instance_type,
        cause=cause,
    )


logger = logging.getLogger(__name__)


def test_log_scheduling_updates():
    mock_logger = MockEventLogger(logger)
    event_logger = AutoscalerEventLogger(mock_logger)

    launch_requests = [
        launch_request("m4.large", 2),
        launch_request("m4.xlarge", 2),
    ]
    terminate_requests = [
        termination_request("m4.large", IDLE),
        termination_request("m4.xlarge", OUTDATED),
    ]
    infeasible_requests = [
        ResourceRequestUtil.make({"CPU": 4, "GPU": 1}),
    ] * 100 + [ResourceRequestUtil.make({"CPU": 4})]

    gang_resource_requests = [
        [
            ResourceRequestUtil.make({"CPU": 4, "GPU": 1}),
            ResourceRequestUtil.make({"CPU": 4, "GPU": 1}),
        ]
    ]
    cluster_resource_constraints = [
        ResourceRequestUtil.make({"CPU": 1, "GPU": 1}),
    ] * 100

    event_logger.log_cluster_scheduling_update(
        launch_requests=launch_requests,
        terminate_requests=terminate_requests,
        infeasible_requests=infeasible_requests,
        infeasible_gang_requests=[
            GangResourceRequest(requests=reqs) for reqs in gang_resource_requests
        ],
        infeasible_cluster_resource_constraints=[
            ClusterResourceConstraint(
                resource_requests=ResourceRequestUtil.group_by_count(
                    cluster_resource_constraints
                )
            )
        ],
        cluster_resources={"CPU": 5, "GPU": 5, "TPU": 2},
    )

    assert mock_logger.get_logs("info") == [
        "Adding 2 node(s) of type m4.large.",
        "Adding 2 node(s) of type m4.xlarge.",
        "Removing 1 nodes of type m4.large (idle).",
        "Removing 1 nodes of type m4.xlarge (outdated).",
        "Resized to 5 CPUs, 5 GPUs, 2 TPUs.",
    ]
    expect_lines = [
        "No available node types can fulfill resource requests",  # noqa
        "No available node types can fulfill placement group requests",  # noqa
        "No available node types can fulfill cluster constraint",  # noqa
    ]
    for expect_line, actual_line in zip(expect_lines, mock_logger.get_logs("error")):
        assert expect_line in actual_line

    assert mock_logger.get_logs("error") == []
    assert mock_logger.get_logs("debug") == [
        "Current cluster resources: {'CPU': 5, 'GPU': 5, 'TPU': 2}."
    ]


def test_log_scheduling_updates_without_cluster_shape():
    mock_logger = MockEventLogger(logger)
    event_logger = AutoscalerEventLogger(
        export_event_logger=mock_logger, log_cluster_shape=False
    )

    event_logger.log_cluster_scheduling_update(
        launch_requests=[launch_request("m4.large", 1)],
        terminate_requests=[termination_request("m4.xlarge", OUTDATED)],
        infeasible_requests=[ResourceRequestUtil.make({"CPU": 4})],
        cluster_resources={"CPU": 5},
    )

    assert mock_logger.get_logs("info") == []
    assert mock_logger.get_logs("warning") == [
        "No available node types can fulfill resource requests {'CPU': 4.0}*1. Add suitable node types to this cluster to resolve this issue."
    ]
    assert mock_logger.get_logs("debug") == []


LABEL_IN = LabelSelectorOperator.LABEL_OPERATOR_IN

# A request with two label selectors: the second is a fallback for the first.
FALLBACK_LABEL_REQUEST = ResourceRequestUtil.make(
    {"CPU": 1},
    label_selectors=[
        [("zone", LABEL_IN, ["us-west-1a"]), ("gpu", LABEL_IN, ["A100"])],
        [("zone", LABEL_IN, ["us-west-1b"])],
    ],
)

# A gang request with two bundle selectors: the second is a fallback.
FALLBACK_GANG_REQUEST = GangResourceRequest(
    details="STRICT_PACK",
    bundle_selectors=[
        BundleSelector(
            resource_requests=[
                ResourceRequestUtil.make(
                    {"GPU": 8}, label_selectors=[[("gpu", LABEL_IN, ["H100"])]]
                )
            ]
            * 2
        ),
        BundleSelector(resource_requests=[ResourceRequestUtil.make({"GPU": 4})] * 4),
    ],
)


def test_log_scheduling_updates_with_fallbacks():
    """Fallback label selectors and bundle selectors are rendered as options."""
    mock_logger = MockEventLogger(logger)
    event_logger = AutoscalerEventLogger(mock_logger)

    event_logger.log_cluster_scheduling_update(
        infeasible_requests=[FALLBACK_LABEL_REQUEST],
        infeasible_gang_requests=[FALLBACK_GANG_REQUEST],
        cluster_resources={"CPU": 1},
    )

    assert mock_logger.get_logs("warning") == [
        "No available node types can fulfill resource requests {'CPU': 1.0}*1 "
        "with label selectors: [zone LABEL_OPERATOR_IN [us-west-1a]; "
        "gpu LABEL_OPERATOR_IN [A100]] or [zone LABEL_OPERATOR_IN [us-west-1b]]. "
        "Add suitable node types to this cluster to resolve this issue.",
        "No available node types can fulfill placement group requests "
        "(detail=STRICT_PACK): {'GPU': 8.0}*2 with label selectors: "
        "[gpu LABEL_OPERATOR_IN [H100]] or {'GPU': 4.0}*4. "
        "Add suitable node types to this cluster to resolve this issue.",
    ]


def test_gang_request_falls_back_to_deprecated_requests():
    """Without bundle selectors, the deprecated requests field is one option."""
    gang = GangResourceRequest(
        details="PACK", requests=[ResourceRequestUtil.make({"CPU": 2})] * 3
    )
    assert _gang_request_to_dict(gang) == {
        "bundle_selectors": [[{"resources": {"CPU": 2.0}, "count": 3}]],
        "details": "PACK",
    }


def test_scaling_decision_event_preserves_fallbacks():
    """The scaling decision event keeps one label selector per fallback option
    and one bundle selector per gang fallback option."""
    builder = AutoscalerScalingDecisionEventBuilder(
        launch_actions=[{"ray_node_type_name": "worker", "count": 2}],
        terminate_actions=[{"cause": IDLE, "ray_node_type_name": "worker", "count": 1}],
        infeasible_resource_requests=_resource_requests_to_bundle_dicts(
            [FALLBACK_LABEL_REQUEST]
        ),
        infeasible_gang_resource_requests=[
            _gang_request_to_dict(FALLBACK_GANG_REQUEST)
        ],
    )
    event = AutoscalerScalingDecisionEvent()
    event.ParseFromString(builder.serialize_event_data())

    assert event.launch_actions[0].ray_node_type_name == "worker"
    assert event.terminate_actions[0].ray_node_type_name == "worker"

    (bundle,) = event.infeasible_resource_requests
    assert dict(bundle.resources) == {"CPU": 1.0}
    assert [
        [(c.label_key, c.operator, list(c.values)) for c in s.label_constraints]
        for s in bundle.label_selectors
    ] == [
        [
            ("zone", "LABEL_OPERATOR_IN", ["us-west-1a"]),
            ("gpu", "LABEL_OPERATOR_IN", ["A100"]),
        ],
        [("zone", "LABEL_OPERATOR_IN", ["us-west-1b"])],
    ]

    (gang,) = event.infeasible_gang_resource_requests
    assert gang.details == "STRICT_PACK"
    assert [
        [(dict(b.resources), b.count, len(b.label_selectors)) for b in s.bundles]
        for s in gang.bundle_selectors
    ] == [[({"GPU": 8.0}, 2, 1)], [({"GPU": 4.0}, 4, 0)]]


@pytest.mark.parametrize("idle_timeout_s", [None, 0.0, 90.5])
def test_config_definition_event_idle_timeout(idle_timeout_s):
    """An unset idle timeout stays unset; set values keep their float value."""
    builder = AutoscalerConfigDefinitionEventBuilder(
        autoscaler_version=AutoscalerConfigDefinitionEvent.V2,
        cloud_provider_type="aws",
        max_workers=10,
        available_node_types=[
            {"ray_node_type_name": "worker", "idle_timeout_s": idle_timeout_s}
        ],
    )
    event = AutoscalerConfigDefinitionEvent()
    event.ParseFromString(builder.serialize_event_data())

    (node_type,) = event.available_node_types
    assert node_type.ray_node_type_name == "worker"
    if idle_timeout_s is None:
        assert not node_type.HasField("idle_timeout_s")
    else:
        assert node_type.HasField("idle_timeout_s")
        assert node_type.idle_timeout_s == idle_timeout_s


if __name__ == "__main__":
    if os.environ.get("PARALLEL_CI"):
        sys.exit(pytest.main(["-n", "auto", "--boxed", "-vs", __file__]))
    else:
        sys.exit(pytest.main(["-sv", __file__]))
