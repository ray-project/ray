import asyncio
import base64
import contextlib
import json
import sys
import threading
import uuid
from typing import Optional
from unittest.mock import MagicMock

import pytest
from google.protobuf.timestamp_pb2 import Timestamp
from werkzeug.wrappers import Response

import ray.dashboard.consts as dashboard_consts
from ray._common.network_utils import find_free_port
from ray._common.test_utils import async_wait_for_condition, wait_for_condition
from ray._private import ray_constants
from ray._private.grpc_utils import init_grpc_channel
from ray._raylet import GcsClient, JobID, TaskID
from ray.core.generated import events_event_aggregator_service_pb2_grpc
from ray.core.generated.common_pb2 import (
    ErrorType,
    FunctionDescriptor,
    Language,
    PythonFunctionDescriptor,
    RayErrorInfo,
    TaskAttempt,
    TaskStatus,
    TaskType,
)
from ray.core.generated.events_base_event_pb2 import RayEvent
from ray.core.generated.events_driver_job_definition_event_pb2 import (
    DriverJobDefinitionEvent,
)
from ray.core.generated.events_driver_job_lifecycle_event_pb2 import (
    DriverJobLifecycleEvent,
)
from ray.core.generated.events_event_aggregator_service_pb2 import (
    AddEventsRequest,
    RayEventsData,
    TaskEventsMetadata,
)
from ray.core.generated.events_event_aggregator_service_pb2_grpc import (
    EventAggregatorServiceStub,
)
from ray.core.generated.events_task_definition_event_pb2 import (
    TaskDefinitionEvent,
)
from ray.core.generated.events_task_lifecycle_event_pb2 import (
    TaskLifecycleEvent,
)
from ray.core.generated.events_task_profile_events_pb2 import TaskProfileEvents
from ray.core.generated.profile_events_pb2 import ProfileEventEntry, ProfileEvents
from ray.dashboard.modules.aggregator.aggregator_agent import AggregatorAgent
from ray.dashboard.modules.aggregator.publisher.async_publisher_client import (
    PublishStats,
)
from ray.dashboard.modules.aggregator.publisher.configs import (
    PUBLISHER_MAX_BUFFER_SEND_INTERVAL_SECONDS,
)
from ray.dashboard.tests.conftest import *  # noqa
from ray.util.state import list_tasks

_EVENT_AGGREGATOR_AGENT_TARGET_PORT = find_free_port()
_EVENT_AGGREGATOR_AGENT_TARGET_IP = "127.0.0.1"
_EVENT_AGGREGATOR_AGENT_TARGET_ADDR = (
    f"http://{_EVENT_AGGREGATOR_AGENT_TARGET_IP}:{_EVENT_AGGREGATOR_AGENT_TARGET_PORT}"
)


@pytest.fixture(scope="module")
def httpserver_listen_address():
    return (_EVENT_AGGREGATOR_AGENT_TARGET_IP, _EVENT_AGGREGATOR_AGENT_TARGET_PORT)


@pytest.fixture
def fake_timestamp():
    """
    Returns a fake proto timestamp and the expected timestamp string in the event JSON.
    """
    test_time = 1751302230130457542
    seconds, nanos = divmod(test_time, 10**9)
    return Timestamp(seconds=seconds, nanos=nanos), "2025-06-30T16:50:30.130457542Z"


def generate_event_export_env_vars(
    preserve_proto_field_name: Optional[bool] = None, additional_env_vars: dict = None
) -> dict:
    if additional_env_vars is None:
        additional_env_vars = {}

    # TODO(karticam): These tests inject a specific event via stub.AddEvents to the
    #  aggregator agent and then publish the events to a fake HTTP server.
    #  We then make some assertions based on the request received on the HTTP server
    #  assuming that aggregator agent holds only the events that we posted on to it.
    #  That holds only when enable_ray_event is false; with it true the cluster's own
    #  components (e.g.the GCS node manager) also emit RayEvents into the aggregator
    #  and contaminate the batch.
    #  Pinning it off for now -- make these robust by filtering the batch for the
    #  injected event (by event_id/event_type) instead of assuming a single/first event.
    #  These tests only exercise the HTTP publisher, so keep the GCS publisher off (it
    #  defaults on in this config) to keep the aggregator agent lean during startup.
    event_export_env_vars = {
        "RAY_DASHBOARD_AGGREGATOR_AGENT_EVENTS_EXPORT_ADDR": _EVENT_AGGREGATOR_AGENT_TARGET_ADDR,
        "RAY_enable_ray_event": "0",
        "RAY_DASHBOARD_AGGREGATOR_AGENT_PUBLISH_EVENTS_TO_GCS": "False",
    } | additional_env_vars

    if preserve_proto_field_name is not None:
        event_export_env_vars[
            "RAY_DASHBOARD_AGGREGATOR_AGENT_PRESERVE_PROTO_FIELD_NAME"
        ] = ("1" if preserve_proto_field_name is True else "0")

    return event_export_env_vars


def build_export_env_vars_param_list(additional_env_vars: dict = None) -> list:
    return [
        pytest.param(
            preserve_proto_field_name,
            {
                "env_vars": generate_event_export_env_vars(
                    preserve_proto_field_name, additional_env_vars
                )
            },
        )
        for preserve_proto_field_name in [True, False]
    ]


_with_preserve_proto_field_name_flag = pytest.mark.parametrize(
    ("preserve_proto_field_name", "ray_start_cluster_head_with_env_vars"),
    build_export_env_vars_param_list(),
    indirect=["ray_start_cluster_head_with_env_vars"],
)


def get_event_aggregator_grpc_stub(gcs_address, head_node_id):
    """
    An helper function to get the gRPC stub for the event aggregator agent.
    Should only be used in tests.
    """

    gcs_address = gcs_address
    gcs_client = GcsClient(address=gcs_address)

    def get_addr():
        return gcs_client.internal_kv_get(
            f"{dashboard_consts.DASHBOARD_AGENT_ADDR_NODE_ID_PREFIX}{head_node_id}".encode(),
            namespace=ray_constants.KV_NAMESPACE_DASHBOARD,
            timeout=dashboard_consts.GCS_RPC_TIMEOUT_SECONDS,
        )

    wait_for_condition(lambda: get_addr() is not None)
    ip, _, grpc_port = json.loads(get_addr())
    options = ray_constants.GLOBAL_GRPC_OPTIONS
    channel = init_grpc_channel(f"{ip}:{grpc_port}", options=options)
    return EventAggregatorServiceStub(channel)


@pytest.mark.parametrize(
    (
        "export_addr",
        "expected_http_target_enabled",
        "expected_event_processing_enabled",
    ),
    [
        ("", False, False),
        ("http://127.0.0.1:" + str(_EVENT_AGGREGATOR_AGENT_TARGET_PORT), True, True),
    ],
)
def test_aggregator_agent_http_target_not_enabled(
    monkeypatch,
    export_addr,
    expected_http_target_enabled,
    expected_event_processing_enabled,
):
    # This test isolates HTTP-target enablement, so hold the other publishers off
    # regardless of their module-level defaults (read at import, not from the test env).
    monkeypatch.setattr(
        "ray.dashboard.modules.aggregator.aggregator_agent.PUBLISH_EVENTS_TO_GCS",
        False,
    )
    monkeypatch.setattr(
        "ray.dashboard.modules.aggregator.aggregator_agent."
        "PUBLISH_TASK_EVENTS_TO_DASHBOARD_HEAD",
        False,
    )
    dashboard_agent = MagicMock()
    dashboard_agent.events_export_addr = export_addr
    dashboard_agent.gcs_address = "127.0.0.1:8000"
    dashboard_agent.session_name = "test_session"
    dashboard_agent.ip = "127.0.0.1"
    agent = AggregatorAgent(dashboard_agent)
    assert agent._event_processing_enabled == expected_event_processing_enabled


@pytest.mark.parametrize(
    "ray_start_cluster_head_with_env_vars",
    [
        {
            "env_vars": {
                "RAY_DASHBOARD_AGGREGATOR_AGENT_EVENTS_EXPORT_ADDR": "",
            },
        },
    ],
    indirect=True,
)
def test_aggregator_agent_event_processing_disabled(
    ray_start_cluster_head_with_env_vars, httpserver, fake_timestamp
):
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)

    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[
                RayEvent(
                    event_id=b"1",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="hello",
                ),
            ],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )
    stub.AddEvents(request)


@_with_preserve_proto_field_name_flag
def test_aggregator_agent_receive_publish_events_normally(
    ray_start_cluster_head_with_env_vars,
    httpserver,
    fake_timestamp,
    preserve_proto_field_name,
):
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)

    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[
                RayEvent(
                    event_id=b"1",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="hello",
                ),
            ],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )

    stub.AddEvents(request)
    wait_for_condition(lambda: len(httpserver.log) == 1)

    req, _ = httpserver.log[0]
    req_json = json.loads(req.data)

    assert len(req_json) == 1
    if preserve_proto_field_name:
        assert req_json[0]["event_id"] == base64.b64encode(b"1").decode()
        assert req_json[0]["source_type"] == "CORE_WORKER"
        assert req_json[0]["event_type"] == "TASK_DEFINITION_EVENT"
    else:
        assert req_json[0]["eventId"] == base64.b64encode(b"1").decode()
        assert req_json[0]["sourceType"] == "CORE_WORKER"
        assert req_json[0]["eventType"] == "TASK_DEFINITION_EVENT"

    assert req_json[0]["severity"] == "INFO"
    assert req_json[0]["message"] == "hello"
    assert req_json[0]["timestamp"] == fake_timestamp[1]


@pytest.mark.parametrize(
    ("preserve_proto_field_name", "ray_start_cluster_head_with_env_vars"),
    build_export_env_vars_param_list(
        additional_env_vars={
            "RAY_DASHBOARD_AGGREGATOR_AGENT_MAX_EVENT_BUFFER_SIZE": 1,
        }
    ),
    indirect=["ray_start_cluster_head_with_env_vars"],
)
def test_aggregator_agent_receive_event_full(
    ray_start_cluster_head_with_env_vars,
    httpserver,
    fake_timestamp,
    preserve_proto_field_name,
):
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)

    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[
                RayEvent(
                    event_id=b"2",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="hello",
                ),
                RayEvent(
                    event_id=b"3",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="hello",
                ),
            ],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )

    stub.AddEvents(request)
    wait_for_condition(lambda: len(httpserver.log) == 1)

    req, _ = httpserver.log[0]
    req_json = json.loads(req.data)

    assert len(req_json) == 1
    if preserve_proto_field_name:
        assert req_json[0]["event_id"] == base64.b64encode(b"3").decode()
    else:
        assert req_json[0]["eventId"] == base64.b64encode(b"3").decode()


@_with_preserve_proto_field_name_flag
def test_aggregator_agent_receive_multiple_events(
    ray_start_cluster_head_with_env_vars,
    httpserver,
    fake_timestamp,
    preserve_proto_field_name,
):
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)
    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[
                RayEvent(
                    event_id=b"4",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="event1",
                ),
                RayEvent(
                    event_id=b"5",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="event2",
                ),
            ],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )
    stub.AddEvents(request)
    wait_for_condition(lambda: len(httpserver.log) == 1)
    req, _ = httpserver.log[0]
    req_json = json.loads(req.data)
    assert len(req_json) == 2
    if preserve_proto_field_name:
        assert req_json[0]["event_id"] == base64.b64encode(b"4").decode()
        assert req_json[1]["event_id"] == base64.b64encode(b"5").decode()
    else:
        assert req_json[0]["eventId"] == base64.b64encode(b"4").decode()
        assert req_json[1]["eventId"] == base64.b64encode(b"5").decode()

    assert req_json[0]["message"] == "event1"
    assert req_json[1]["message"] == "event2"


@pytest.mark.parametrize(
    ("preserve_proto_field_name", "ray_start_cluster_head_with_env_vars"),
    build_export_env_vars_param_list(
        additional_env_vars={
            "RAY_DASHBOARD_AGGREGATOR_AGENT_MAX_EVENT_BUFFER_SIZE": 1,
        }
    ),
    indirect=["ray_start_cluster_head_with_env_vars"],
)
def test_aggregator_agent_receive_multiple_events_failures(
    ray_start_cluster_head_with_env_vars,
    httpserver,
    fake_timestamp,
    preserve_proto_field_name,
):
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )
    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)
    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[
                RayEvent(
                    event_id=b"1",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="event1",
                ),
                RayEvent(
                    event_id=b"2",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="event2",
                ),
                RayEvent(
                    event_id=b"3",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="event3",
                ),
            ],
        )
    )
    stub.AddEvents(request)
    wait_for_condition(lambda: len(httpserver.log) == 1)
    req, _ = httpserver.log[0]
    req_json = json.loads(req.data)
    assert len(req_json) == 1
    if preserve_proto_field_name:
        assert req_json[0]["event_id"] == base64.b64encode(b"3").decode()
    else:
        assert req_json[0]["eventId"] == base64.b64encode(b"3").decode()


@pytest.mark.parametrize(
    "ray_start_cluster_head_with_env_vars",
    [{"env_vars": generate_event_export_env_vars()}],
    indirect=True,
)
def test_aggregator_agent_receive_empty_events(
    ray_start_cluster_head_with_env_vars,
    httpserver,
):
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )
    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)
    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )
    stub.AddEvents(request)


@_with_preserve_proto_field_name_flag
def test_aggregator_agent_profile_events_not_exposed(
    ray_start_cluster_head_with_env_vars,
    httpserver,
    fake_timestamp,
    preserve_proto_field_name,
):
    """Test that profile events are not sent when not in exposable event types."""
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)
    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[
                _create_profile_event_request(fake_timestamp[0]),
                RayEvent(
                    event_id=b"1",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="event1",
                ),
            ],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )

    stub.AddEvents(request)

    # Wait for exactly one event to be received (the TASK_DEFINITION_EVENT)
    wait_for_condition(lambda: len(httpserver.log) == 1)

    # Verify that only the TASK_DEFINITION_EVENT was sent, not the profile event
    req, _ = httpserver.log[0]
    req_json = json.loads(req.data)

    assert len(req_json) == 1
    assert req_json[0]["message"] == "event1"
    if preserve_proto_field_name:
        assert req_json[0]["event_type"] == "TASK_DEFINITION_EVENT"
    else:
        assert req_json[0]["eventType"] == "TASK_DEFINITION_EVENT"


@pytest.mark.parametrize(
    "ray_start_cluster_head_with_env_vars",
    [
        {
            "env_vars": generate_event_export_env_vars(
                additional_env_vars={
                    "RAY_DASHBOARD_AGGREGATOR_AGENT_MAX_EVENT_BUFFER_SIZE": "2",
                    "RAY_DASHBOARD_AGGREGATOR_AGENT_EXPOSABLE_EVENT_TYPES": "TASK_DEFINITION_EVENT",
                    "RAY_DASHBOARD_AGGREGATOR_AGENT_PUBLISHER_MAX_RETRIES": "-1",
                    "RAY_DASHBOARD_AGGREGATOR_AGENT_PUBLISHER_MAX_BACKOFF_SECONDS": "0.1",
                    "RAY_enable_task_events_to_dashboard_head": "0",
                }
            )
        },
    ],
    indirect=True,
)
def test_aggregator_agent_unexposed_events_do_not_evict_exposed_events(
    ray_start_cluster_head_with_env_vars,
    httpserver,
    fake_timestamp,
):
    """Events that the HTTP publisher doesn't expose aren't buffered, so they can't
    evict exposed events that are still waiting to be published."""
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    endpoint_is_up = threading.Event()
    request_rejected = threading.Event()
    published_messages = []

    def handler(request):
        if not endpoint_is_up.is_set():
            request_rejected.set()
            return Response("", status=503)
        published_messages.extend(e["message"] for e in json.loads(request.data))
        return Response("", status=200)

    httpserver.expect_request("/", method="POST").respond_with_handler(handler)

    def task_definition_event(event_id, message):
        return RayEvent(
            event_id=event_id,
            source_type=RayEvent.SourceType.CORE_WORKER,
            event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
            timestamp=fake_timestamp[0],
            severity=RayEvent.Severity.INFO,
            message=message,
        )

    # The publisher takes this event out of the buffer and keeps retrying it while
    # the endpoint is down, so the events below stay in the buffer.
    stub.AddEvents(
        AddEventsRequest(
            events_data=RayEventsData(events=[task_definition_event(b"1", "event1")])
        )
    )
    wait_for_condition(request_rejected.is_set)

    # More unexposed profile events than the buffer holds follow the exposed event.
    stub.AddEvents(
        AddEventsRequest(
            events_data=RayEventsData(
                events=[task_definition_event(b"2", "event2")]
                + [_create_profile_event_request(fake_timestamp[0]) for _ in range(5)]
            )
        )
    )

    endpoint_is_up.set()
    wait_for_condition(lambda: "event2" in published_messages)
    assert published_messages == ["event1", "event2"]


class _FakeDestination:
    """Records what a publisher delivers and rejects everything until `healthy`."""

    def __init__(self, healthy: bool = True):
        self.healthy = healthy
        self.num_calls = 0
        self.messages = []
        self.dropped_attempt_batches = []
        self.rejected_messages = []

    def deliver(self, messages, dropped_attempts=()) -> bool:
        self.num_calls += 1
        if not self.healthy:
            self.rejected_messages.extend(messages)
            return False
        self.messages.extend(messages)
        if dropped_attempts:
            self.dropped_attempt_batches.append(list(dropped_attempts))
        return True


def _create_agent_with_fake_destinations(monkeypatch, http_event_types, buffer_size):
    """Create an AggregatorAgent with all three publishers enabled. Each publisher
    keeps its client and the client's event filter, but publish() delivers to a
    _FakeDestination."""
    module = "ray.dashboard.modules.aggregator"
    monkeypatch.setattr(f"{module}.aggregator_agent.PUBLISH_EVENTS_TO_GCS", True)
    monkeypatch.setattr(
        f"{module}.aggregator_agent.PUBLISH_TASK_EVENTS_TO_DASHBOARD_HEAD", True
    )
    monkeypatch.setattr(f"{module}.aggregator_agent.MAX_EVENT_BUFFER_SIZE", buffer_size)
    monkeypatch.setattr(
        f"{module}.publisher.async_publisher_client.HTTP_EXPOSABLE_EVENT_TYPES",
        http_event_types,
    )
    dashboard_agent = MagicMock()
    dashboard_agent.events_export_addr = "http://127.0.0.1:1"
    dashboard_agent.session_name = "test_session"
    dashboard_agent.ip = "127.0.0.1"
    agent = AggregatorAgent(dashboard_agent)

    destinations = {}
    for publisher in (
        agent._http_endpoint_publisher,
        agent._gcs_publisher,
        agent._dashboard_head_publisher,
    ):
        destination = destinations[publisher._name] = _FakeDestination()
        client = publisher._publish_client

        async def publish(batch, client=client, destination=destination):
            events = batch.events
            assert all(client.can_expose_event(event) for event in events)
            metadata = batch.task_events_metadata
            delivered = destination.deliver(
                [event.message for event in events],
                [
                    (attempt.task_id, attempt.attempt_number)
                    for attempt in (metadata.dropped_task_attempts if metadata else [])
                ],
            )
            return PublishStats(delivered, len(events) if delivered else 0, 0)

        client.publish = publish
        publisher._max_backoff = 0.05
    return agent, destinations


@contextlib.asynccontextmanager
async def _run_agent(agent):
    run_task = asyncio.create_task(agent.run(None))
    try:
        for publisher in (
            agent._http_endpoint_publisher,
            agent._gcs_publisher,
            agent._dashboard_head_publisher,
        ):
            assert await publisher.wait_until_running(timeout=10)
        yield
    finally:
        run_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await run_task


def _event(event_type, message):
    return RayEvent(
        event_id=message.encode(),
        source_type=RayEvent.SourceType.CORE_WORKER,
        event_type=event_type,
        severity=RayEvent.Severity.INFO,
        message=message,
    )


def _add_events_request(events, dropped_task_attempts=()):
    return AddEventsRequest(
        events_data=RayEventsData(
            events=events,
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=dropped_task_attempts
            ),
        )
    )


@pytest.mark.asyncio
async def test_aggregator_agent_stalled_http_publisher_keeps_exposed_events(
    monkeypatch,
):
    """While the HTTP destination is down, events that the task publishers take and
    send before the next ones arrive don't evict the events waiting for HTTP."""
    agent, destinations = _create_agent_with_fake_destinations(
        monkeypatch, http_event_types="TASK_DEFINITION_EVENT", buffer_size=4
    )
    http = destinations["http_service"]
    task_destinations = [destinations["ray_gcs"], destinations["dashboard_head"]]
    http.healthy = False
    profile = RayEvent.EventType.TASK_PROFILE_EVENT
    definition = RayEvent.EventType.TASK_DEFINITION_EVENT

    async with _run_agent(agent):
        await agent.AddEvents(_add_events_request([_event(definition, "def1")]), None)
        await async_wait_for_condition(lambda: "def1" in http.rejected_messages)

        # def2 waits for HTTP only, once the task publishers have sent it.
        await agent.AddEvents(_add_events_request([_event(definition, "def2")]), None)
        await async_wait_for_condition(
            lambda: all("def2" in d.messages for d in task_destinations)
        )
        # More profile events than the buffer holds, sent while the task publishers
        # keep up.
        for i in range(6):
            await agent.AddEvents(
                _add_events_request([_event(profile, f"profile{i}")]), None
            )
            await async_wait_for_condition(
                lambda: all(f"profile{i}" in d.messages for d in task_destinations)
            )

        http.healthy = True
        await async_wait_for_condition(lambda: "def2" in http.messages)
        assert http.messages == ["def1", "def2"]


@pytest.mark.asyncio
async def test_aggregator_agent_stalled_task_publishers_keep_task_events(
    monkeypatch,
):
    """While the task destinations are down, events that the HTTP publisher takes
    and sends before the next ones arrive don't evict the task events waiting for
    them."""
    agent, destinations = _create_agent_with_fake_destinations(
        monkeypatch,
        http_event_types="TASK_DEFINITION_EVENT,ACTOR_LIFECYCLE_EVENT",
        buffer_size=4,
    )
    http = destinations["http_service"]
    task_destinations = [destinations["ray_gcs"], destinations["dashboard_head"]]
    for destination in task_destinations:
        destination.healthy = False
    definition = RayEvent.EventType.TASK_DEFINITION_EVENT
    actor = RayEvent.EventType.ACTOR_LIFECYCLE_EVENT

    async with _run_agent(agent):
        await agent.AddEvents(_add_events_request([_event(definition, "task1")]), None)
        await async_wait_for_condition(
            lambda: all("task1" in d.rejected_messages for d in task_destinations)
        )

        # task2 waits for the task publishers only, once HTTP has sent it.
        await agent.AddEvents(_add_events_request([_event(definition, "task2")]), None)
        await async_wait_for_condition(lambda: "task2" in http.messages)
        # More actor events than the buffer holds, sent while HTTP keeps up.
        for i in range(6):
            await agent.AddEvents(
                _add_events_request([_event(actor, f"actor{i}")]), None
            )
            await async_wait_for_condition(lambda: f"actor{i}" in http.messages)

        for destination in task_destinations:
            destination.healthy = True
        await async_wait_for_condition(
            lambda: all("task2" in d.messages for d in task_destinations)
        )
        for destination in task_destinations:
            assert destination.messages == ["task1", "task2"]


@pytest.mark.asyncio
async def test_aggregator_agent_sends_dropped_task_attempts_without_events(
    monkeypatch,
):
    """Dropped task attempts that come without events reach both task publishers,
    in batches of at most 100 attempts, without any further request."""
    agent, destinations = _create_agent_with_fake_destinations(
        monkeypatch, http_event_types="ALL", buffer_size=4
    )
    task_destinations = [destinations["ray_gcs"], destinations["dashboard_head"]]
    task_id = TaskID.for_fake_task(JobID.from_int(1)).binary()
    attempts = [TaskAttempt(task_id=task_id, attempt_number=i) for i in range(250)]

    async with _run_agent(agent):
        await agent.AddEvents(_add_events_request([], attempts), None)
        await async_wait_for_condition(
            lambda: all(len(d.dropped_attempt_batches) == 3 for d in task_destinations)
        )

    expected = [(task_id, i) for i in range(250)]
    for destination in task_destinations:
        assert destination.dropped_attempt_batches == [
            expected[:100],
            expected[100:200],
            expected[200:],
        ]
    assert destinations["http_service"].num_calls == 0


@pytest.mark.asyncio
async def test_aggregator_agent_keeps_dropped_task_attempts_after_failed_publish(
    monkeypatch,
):
    """When a batch runs out of retries, the publisher doesn't go on to drain the
    remaining dropped task attempts into a destination that is down. It sends them
    on the next request, even one with no event or metadata for it."""
    agent, destinations = _create_agent_with_fake_destinations(
        monkeypatch, http_event_types="ALL", buffer_size=4
    )
    gcs = destinations["ray_gcs"]
    gcs.healthy = False
    agent._gcs_publisher._max_retries = 0
    task_id = TaskID.for_fake_task(JobID.from_int(1)).binary()
    attempts = [TaskAttempt(task_id=task_id, attempt_number=i) for i in range(250)]

    async with _run_agent(agent):
        await agent.AddEvents(_add_events_request([], attempts), None)
        await async_wait_for_condition(lambda: gcs.num_calls == 1)
        await asyncio.sleep(0.2)
        assert gcs.num_calls == 1

        gcs.healthy = True
        actor_event = _event(RayEvent.EventType.ACTOR_LIFECYCLE_EVENT, "actor")
        await agent.AddEvents(_add_events_request([actor_event]), None)
        await async_wait_for_condition(lambda: len(gcs.dropped_attempt_batches) == 2)

    expected = [(task_id, i) for i in range(250)]
    assert gcs.dropped_attempt_batches == [expected[100:200], expected[200:]]
    assert gcs.messages == []


@pytest.mark.asyncio
async def test_aggregator_agent_registers_publishers_before_serving(monkeypatch):
    agent, _ = _create_agent_with_fake_destinations(
        monkeypatch, http_event_types="ALL", buffer_size=4
    )
    consumers_when_serving = []

    def add_servicer_to_server(servicer, server):
        consumers_when_serving.append(set(agent._event_buffer._consumers))

    monkeypatch.setattr(
        events_event_aggregator_service_pb2_grpc,
        "add_EventAggregatorServiceServicer_to_server",
        add_servicer_to_server,
    )
    run_task = asyncio.create_task(agent.run(MagicMock()))
    await async_wait_for_condition(lambda: consumers_when_serving)
    run_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await run_task
    assert consumers_when_serving == [{"http_service", "ray_gcs", "dashboard_head"}]


@pytest.mark.parametrize(
    "ray_start_cluster_head_with_env_vars",
    [
        {
            "env_vars": generate_event_export_env_vars(
                additional_env_vars={
                    "RAY_DASHBOARD_AGGREGATOR_AGENT_EXPOSABLE_EVENT_TYPES": "ALL",
                }
            )
        },
    ],
    indirect=True,
)
def test_aggregator_agent_all_event_types_exposed(
    ray_start_cluster_head_with_env_vars,
    httpserver,
    fake_timestamp,
):
    """Test that setting EXPOSABLE_EVENT_TYPES to 'ALL' allows all event types including profile events."""
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)

    # Send both a profile event (normally filtered) and a task definition event
    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[
                _create_profile_event_request(fake_timestamp[0]),
                RayEvent(
                    event_id=b"2",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="task_def_event",
                ),
            ],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )

    stub.AddEvents(request)

    # Wait for events to be received
    wait_for_condition(lambda: len(httpserver.log) == 1)

    req, _ = httpserver.log[0]
    req_json = json.loads(req.data)

    # With "ALL" config, both events should be published
    assert len(req_json) == 2

    # Verify both event types are present
    event_types = {event["eventType"] for event in req_json}
    assert "TASK_PROFILE_EVENT" in event_types
    assert "TASK_DEFINITION_EVENT" in event_types


def _create_task_definition_event_proto(timestamp):
    return RayEvent(
        event_id=b"1",
        source_type=RayEvent.SourceType.CORE_WORKER,
        event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
        timestamp=timestamp,
        severity=RayEvent.Severity.INFO,
        session_name="test_session",
        task_definition_event=TaskDefinitionEvent(
            task_id=b"1",
            task_attempt=1,
            task_type=TaskType.NORMAL_TASK,
            language=Language.PYTHON,
            task_func=FunctionDescriptor(
                python_function_descriptor=PythonFunctionDescriptor(
                    module_name="test_module",
                    class_name="test_class",
                    function_name="test_function",
                    function_hash="test_hash",
                ),
            ),
            task_name="test_task",
            required_resources={
                "CPU": 1.0,
                "GPU": 0.0,
            },
            serialized_runtime_env="{}",
            job_id=b"1",
            parent_task_id=b"1",
            placement_group_id=b"1",
            ref_ids={
                "key1": b"value1",
                "key2": b"value2",
            },
        ),
    )


def _verify_task_definition_event_json(
    req_json, expected_timestamp, preserve_proto_field_name
):
    assert len(req_json) == 1

    if preserve_proto_field_name:
        assert req_json[0]["event_id"] == base64.b64encode(b"1").decode()
        assert req_json[0]["source_type"] == "CORE_WORKER"
        assert req_json[0]["event_type"] == "TASK_DEFINITION_EVENT"
        assert req_json[0]["timestamp"] == expected_timestamp
        assert req_json[0]["severity"] == "INFO"
        assert (
            req_json[0]["message"] == ""
        )  # Make sure the default value is included when it is not set
        assert req_json[0]["session_name"] == "test_session"
        assert (
            req_json[0]["task_definition_event"]["task_id"]
            == base64.b64encode(b"1").decode()
        )
        assert req_json[0]["task_definition_event"]["task_attempt"] == 1
        assert req_json[0]["task_definition_event"]["task_type"] == "NORMAL_TASK"
        assert req_json[0]["task_definition_event"]["language"] == "PYTHON"
        assert (
            req_json[0]["task_definition_event"]["task_func"][
                "python_function_descriptor"
            ]["module_name"]
            == "test_module"
        )
        assert (
            req_json[0]["task_definition_event"]["task_func"][
                "python_function_descriptor"
            ]["class_name"]
            == "test_class"
        )
        assert (
            req_json[0]["task_definition_event"]["task_func"][
                "python_function_descriptor"
            ]["function_name"]
            == "test_function"
        )
        assert (
            req_json[0]["task_definition_event"]["task_func"][
                "python_function_descriptor"
            ]["function_hash"]
            == "test_hash"
        )
        assert req_json[0]["task_definition_event"]["task_name"] == "test_task"
        assert req_json[0]["task_definition_event"]["required_resources"] == {
            "CPU": 1.0,
            "GPU": 0.0,
        }
        assert req_json[0]["task_definition_event"]["serialized_runtime_env"] == "{}"
        assert (
            req_json[0]["task_definition_event"]["job_id"]
            == base64.b64encode(b"1").decode()
        )
        assert (
            req_json[0]["task_definition_event"]["parent_task_id"]
            == base64.b64encode(b"1").decode()
        )
        assert (
            req_json[0]["task_definition_event"]["placement_group_id"]
            == base64.b64encode(b"1").decode()
        )
        assert req_json[0]["task_definition_event"]["ref_ids"] == {
            "key1": base64.b64encode(b"value1").decode(),
            "key2": base64.b64encode(b"value2").decode(),
        }
    else:
        # Verify the base event fields
        assert req_json[0]["eventId"] == base64.b64encode(b"1").decode()
        assert req_json[0]["sourceType"] == "CORE_WORKER"
        assert req_json[0]["eventType"] == "TASK_DEFINITION_EVENT"
        assert req_json[0]["timestamp"] == expected_timestamp
        assert req_json[0]["severity"] == "INFO"
        assert (
            req_json[0]["message"] == ""
        )  # Make sure the default value is included when it is not set
        assert req_json[0]["sessionName"] == "test_session"

        # Verify the task definition event specific fields
        assert (
            req_json[0]["taskDefinitionEvent"]["taskId"]
            == base64.b64encode(b"1").decode()
        )
        assert req_json[0]["taskDefinitionEvent"]["taskAttempt"] == 1
        assert req_json[0]["taskDefinitionEvent"]["taskType"] == "NORMAL_TASK"
        assert req_json[0]["taskDefinitionEvent"]["language"] == "PYTHON"
        assert (
            req_json[0]["taskDefinitionEvent"]["taskFunc"]["pythonFunctionDescriptor"][
                "moduleName"
            ]
            == "test_module"
        )
        assert (
            req_json[0]["taskDefinitionEvent"]["taskFunc"]["pythonFunctionDescriptor"][
                "className"
            ]
            == "test_class"
        )
        assert (
            req_json[0]["taskDefinitionEvent"]["taskFunc"]["pythonFunctionDescriptor"][
                "functionName"
            ]
            == "test_function"
        )
        assert (
            req_json[0]["taskDefinitionEvent"]["taskFunc"]["pythonFunctionDescriptor"][
                "functionHash"
            ]
            == "test_hash"
        )
        assert req_json[0]["taskDefinitionEvent"]["taskName"] == "test_task"
        assert req_json[0]["taskDefinitionEvent"]["requiredResources"] == {
            "CPU": 1.0,
            "GPU": 0.0,
        }
        assert req_json[0]["taskDefinitionEvent"]["serializedRuntimeEnv"] == "{}"
        assert (
            req_json[0]["taskDefinitionEvent"]["jobId"]
            == base64.b64encode(b"1").decode()
        )
        assert (
            req_json[0]["taskDefinitionEvent"]["parentTaskId"]
            == base64.b64encode(b"1").decode()
        )
        assert (
            req_json[0]["taskDefinitionEvent"]["placementGroupId"]
            == base64.b64encode(b"1").decode()
        )
        assert req_json[0]["taskDefinitionEvent"]["refIds"] == {
            "key1": base64.b64encode(b"value1").decode(),
            "key2": base64.b64encode(b"value2").decode(),
        }


def _create_task_lifecycle_event_proto(timestamp):
    return RayEvent(
        event_id=b"1",
        source_type=RayEvent.SourceType.CORE_WORKER,
        event_type=RayEvent.EventType.TASK_LIFECYCLE_EVENT,
        timestamp=timestamp,
        severity=RayEvent.Severity.INFO,
        session_name="test_session",
        task_lifecycle_event=TaskLifecycleEvent(
            task_id=b"1",
            task_attempt=1,
            state_transitions=[
                TaskLifecycleEvent.StateTransition(
                    state=TaskStatus.RUNNING,
                    timestamp=timestamp,
                ),
            ],
            ray_error_info=RayErrorInfo(
                error_type=ErrorType.TASK_EXECUTION_EXCEPTION,
            ),
            node_id=b"1",
            worker_id=b"1",
            worker_pid=1,
        ),
    )


def _verify_task_lifecycle_event_json(
    req_json, expected_timestamp, preserve_proto_field_name
):
    assert len(req_json) == 1

    if preserve_proto_field_name:
        assert req_json[0]["event_id"] == base64.b64encode(b"1").decode()
        assert req_json[0]["source_type"] == "CORE_WORKER"
        assert req_json[0]["event_type"] == "TASK_LIFECYCLE_EVENT"
        assert req_json[0]["timestamp"] == expected_timestamp
        assert req_json[0]["severity"] == "INFO"
        assert (
            req_json[0]["message"] == ""
        )  # Make sure the default value is included when it is not set
        assert req_json[0]["session_name"] == "test_session"
        assert (
            req_json[0]["task_lifecycle_event"]["task_id"]
            == base64.b64encode(b"1").decode()
        )
        assert req_json[0]["task_lifecycle_event"]["task_attempt"] == 1
        assert req_json[0]["task_lifecycle_event"]["state_transitions"] == [
            {
                "state": "RUNNING",
                "timestamp": expected_timestamp,
            }
        ]
        assert (
            req_json[0]["task_lifecycle_event"]["ray_error_info"]["error_type"]
            == "TASK_EXECUTION_EXCEPTION"
        )
        assert (
            req_json[0]["task_lifecycle_event"]["node_id"]
            == base64.b64encode(b"1").decode()
        )
        assert (
            req_json[0]["task_lifecycle_event"]["worker_id"]
            == base64.b64encode(b"1").decode()
        )
        assert req_json[0]["task_lifecycle_event"]["worker_pid"] == 1
    else:
        # Verify the base event fields
        assert req_json[0]["eventId"] == base64.b64encode(b"1").decode()
        assert req_json[0]["sourceType"] == "CORE_WORKER"
        assert req_json[0]["eventType"] == "TASK_LIFECYCLE_EVENT"
        assert req_json[0]["timestamp"] == expected_timestamp
        assert req_json[0]["severity"] == "INFO"
        assert (
            req_json[0]["message"] == ""
        )  # Make sure the default value is included when it is not set
        assert req_json[0]["sessionName"] == "test_session"

        # Verify the task execution event specific fields
        assert (
            req_json[0]["taskLifecycleEvent"]["taskId"]
            == base64.b64encode(b"1").decode()
        )
        assert req_json[0]["taskLifecycleEvent"]["taskAttempt"] == 1
        assert req_json[0]["taskLifecycleEvent"]["stateTransitions"] == [
            {
                "state": "RUNNING",
                "timestamp": expected_timestamp,
            }
        ]
        assert (
            req_json[0]["taskLifecycleEvent"]["rayErrorInfo"]["errorType"]
            == "TASK_EXECUTION_EXCEPTION"
        )
        assert (
            req_json[0]["taskLifecycleEvent"]["nodeId"]
            == base64.b64encode(b"1").decode()
        )
        assert (
            req_json[0]["taskLifecycleEvent"]["workerId"]
            == base64.b64encode(b"1").decode()
        )
        assert req_json[0]["taskLifecycleEvent"]["workerPid"] == 1


def _create_profile_event_request(timestamp):
    """Helper function to create a profile event request."""

    return RayEvent(
        event_id=b"1",
        source_type=RayEvent.SourceType.CORE_WORKER,
        event_type=RayEvent.EventType.TASK_PROFILE_EVENT,
        timestamp=timestamp,
        severity=RayEvent.Severity.INFO,
        message="profile event test",
        task_profile_events=TaskProfileEvents(
            task_id=b"100",
            attempt_number=3,
            job_id=b"200",
            profile_events=ProfileEvents(
                component_type="worker",
                component_id=b"worker_123",
                node_ip_address="127.0.0.1",
                events=[
                    ProfileEventEntry(
                        start_time=1751302230130000000,
                        end_time=1751302230131000000,
                        event_name="task_execution",
                        extra_data='{"cpu_usage": 0.8}',
                    )
                ],
            ),
        ),
    )


def _verify_profile_event_json(req_json, expected_timestamp, preserve_proto_field_name):
    """Helper function to verify profile event JSON structure."""

    if preserve_proto_field_name:
        assert len(req_json) == 1
        assert req_json[0]["event_id"] == base64.b64encode(b"1").decode()
        assert req_json[0]["source_type"] == "CORE_WORKER"
        assert req_json[0]["event_type"] == "TASK_PROFILE_EVENT"
        assert req_json[0]["timestamp"] == expected_timestamp
        assert req_json[0]["severity"] == "INFO"
        assert req_json[0]["message"] == "profile event test"
        assert (
            req_json[0]["task_profile_events"]["task_id"]
            == base64.b64encode(b"100").decode()
        )
        assert req_json[0]["task_profile_events"]["attempt_number"] == 3
        assert (
            req_json[0]["task_profile_events"]["job_id"]
            == base64.b64encode(b"200").decode()
        )
        assert (
            req_json[0]["task_profile_events"]["profile_events"]["component_type"]
            == "worker"
        )
        assert (
            req_json[0]["task_profile_events"]["profile_events"]["component_id"]
            == base64.b64encode(b"worker_123").decode()
        )
        assert (
            req_json[0]["task_profile_events"]["profile_events"]["node_ip_address"]
            == "127.0.0.1"
        )
        assert len(req_json[0]["task_profile_events"]["profile_events"]["events"]) == 1
        assert (
            req_json[0]["task_profile_events"]["profile_events"]["events"][0][
                "start_time"
            ]
            == "1751302230130000000"
        )
        assert (
            req_json[0]["task_profile_events"]["profile_events"]["events"][0][
                "end_time"
            ]
            == "1751302230131000000"
        )
        assert (
            req_json[0]["task_profile_events"]["profile_events"]["events"][0][
                "extra_data"
            ]
            == '{"cpu_usage": 0.8}'
        )
        assert (
            req_json[0]["task_profile_events"]["profile_events"]["events"][0][
                "event_name"
            ]
            == "task_execution"
        )
    else:
        assert len(req_json) == 1
        assert req_json[0]["eventId"] == base64.b64encode(b"1").decode()
        assert req_json[0]["sourceType"] == "CORE_WORKER"
        assert req_json[0]["eventType"] == "TASK_PROFILE_EVENT"
        assert req_json[0]["severity"] == "INFO"
        assert req_json[0]["message"] == "profile event test"
        assert req_json[0]["timestamp"] == expected_timestamp

        # Verify task profile event specific fields
        assert "taskProfileEvents" in req_json[0]
        task_profile_events = req_json[0]["taskProfileEvents"]
        assert task_profile_events["taskId"] == base64.b64encode(b"100").decode()
        assert task_profile_events["attemptNumber"] == 3
        assert task_profile_events["jobId"] == base64.b64encode(b"200").decode()

        # Verify profile event specific fields
        profile_event = task_profile_events["profileEvents"]
        assert profile_event["componentType"] == "worker"
        assert profile_event["componentId"] == base64.b64encode(b"worker_123").decode()
        assert profile_event["nodeIpAddress"] == "127.0.0.1"
        assert len(profile_event["events"]) == 1

        event_entry = profile_event["events"][0]
        assert event_entry["eventName"] == "task_execution"
        assert event_entry["startTime"] == "1751302230130000000"
        assert event_entry["endTime"] == "1751302230131000000"
        assert event_entry["extraData"] == '{"cpu_usage": 0.8}'


# tuple: (create_event, verify)
EVENT_TYPES_TO_TEST = [
    pytest.param(
        _create_task_definition_event_proto,
        _verify_task_definition_event_json,
        id="task_definition_event",
    ),
    pytest.param(
        _create_task_lifecycle_event_proto,
        _verify_task_lifecycle_event_json,
        id="task_lifecycle_event",
    ),
    pytest.param(
        _create_profile_event_request, _verify_profile_event_json, id="profile_event"
    ),
]


@pytest.mark.parametrize("create_event, verify_event", EVENT_TYPES_TO_TEST)
@pytest.mark.parametrize(
    ("preserve_proto_field_name", "ray_start_cluster_head_with_env_vars"),
    build_export_env_vars_param_list(
        additional_env_vars={
            "RAY_DASHBOARD_AGGREGATOR_AGENT_EXPOSABLE_EVENT_TYPES": "TASK_DEFINITION_EVENT,TASK_LIFECYCLE_EVENT,ACTOR_TASK_DEFINITION_EVENT,TASK_PROFILE_EVENT",
        }
    ),
    indirect=["ray_start_cluster_head_with_env_vars"],
)
def test_aggregator_agent_receive_events(
    create_event,
    verify_event,
    ray_start_cluster_head_with_env_vars,
    httpserver,
    fake_timestamp,
    preserve_proto_field_name,
):
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )
    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)
    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[create_event(fake_timestamp[0])],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )

    stub.AddEvents(request)
    wait_for_condition(lambda: len(httpserver.log) == 1)
    req, _ = httpserver.log[0]
    req_json = json.loads(req.data)
    verify_event(req_json, fake_timestamp[1], preserve_proto_field_name)


@_with_preserve_proto_field_name_flag
def test_aggregator_agent_receive_driver_job_definition_event(
    ray_start_cluster_head_with_env_vars,
    httpserver,
    preserve_proto_field_name,
):
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )
    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)
    test_time = 1751302230130457542
    seconds, nanos = divmod(test_time, 10**9)
    timestamp = Timestamp(seconds=seconds, nanos=nanos)
    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[
                RayEvent(
                    event_id=b"1",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.DRIVER_JOB_DEFINITION_EVENT,
                    timestamp=timestamp,
                    severity=RayEvent.Severity.INFO,
                    message="driver job event",
                    driver_job_definition_event=DriverJobDefinitionEvent(
                        job_id=b"1",
                        config=DriverJobDefinitionEvent.Config(
                            serialized_runtime_env="{}",
                            metadata={},
                        ),
                    ),
                ),
            ],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )
    stub.AddEvents(request)
    wait_for_condition(lambda: len(httpserver.log) == 1)
    req, _ = httpserver.log[0]
    req_json = json.loads(req.data)
    assert req_json[0]["message"] == "driver job event"
    if preserve_proto_field_name:
        assert (
            req_json[0]["driver_job_definition_event"]["config"][
                "serialized_runtime_env"
            ]
            == "{}"
        )
    else:
        assert (
            req_json[0]["driverJobDefinitionEvent"]["config"]["serializedRuntimeEnv"]
            == "{}"
        )


@_with_preserve_proto_field_name_flag
def test_aggregator_agent_receive_driver_job_lifecycle_event(
    ray_start_cluster_head_with_env_vars,
    httpserver,
    preserve_proto_field_name,
):
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )
    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)
    test_time = 1751302230130457542
    seconds, nanos = divmod(test_time, 10**9)
    timestamp = Timestamp(seconds=seconds, nanos=nanos)
    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[
                RayEvent(
                    event_id=b"1",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.DRIVER_JOB_LIFECYCLE_EVENT,
                    timestamp=timestamp,
                    severity=RayEvent.Severity.INFO,
                    message="driver job lifecycle event",
                    driver_job_lifecycle_event=DriverJobLifecycleEvent(
                        job_id=b"1",
                        state_transitions=[
                            DriverJobLifecycleEvent.StateTransition(
                                state=DriverJobLifecycleEvent.State.CREATED,
                                timestamp=Timestamp(seconds=1234567890),
                            ),
                            DriverJobLifecycleEvent.StateTransition(
                                state=DriverJobLifecycleEvent.State.FINISHED,
                                timestamp=Timestamp(seconds=1234567890),
                            ),
                        ],
                    ),
                ),
            ],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )
    stub.AddEvents(request)
    wait_for_condition(lambda: len(httpserver.log) == 1)
    req, _ = httpserver.log[0]
    req_json = json.loads(req.data)
    assert req_json[0]["message"] == "driver job lifecycle event"
    if preserve_proto_field_name:
        assert (
            req_json[0]["driver_job_lifecycle_event"]["job_id"]
            == base64.b64encode(b"1").decode()
        )
        assert len(req_json[0]["driver_job_lifecycle_event"]["state_transitions"]) == 2
        assert (
            req_json[0]["driver_job_lifecycle_event"]["state_transitions"][0]["state"]
            == "CREATED"
        )
        assert (
            req_json[0]["driver_job_lifecycle_event"]["state_transitions"][1]["state"]
            == "FINISHED"
        )
    else:
        assert (
            req_json[0]["driverJobLifecycleEvent"]["jobId"]
            == base64.b64encode(b"1").decode()
        )
        assert len(req_json[0]["driverJobLifecycleEvent"]["stateTransitions"]) == 2
        assert (
            req_json[0]["driverJobLifecycleEvent"]["stateTransitions"][0]["state"]
            == "CREATED"
        )
        assert (
            req_json[0]["driverJobLifecycleEvent"]["stateTransitions"][1]["state"]
            == "FINISHED"
        )


@pytest.mark.parametrize(
    "ray_start_cluster_head_with_env_vars",
    [
        {
            "env_vars": generate_event_export_env_vars(
                additional_env_vars={
                    "RAY_DASHBOARD_AGGREGATOR_AGENT_PUBLISH_EVENTS_TO_EXTERNAL_HTTP_SERVICE": "False",
                }
            )
        },
    ],
    indirect=True,
)
def test_aggregator_agent_http_svc_publish_disabled(
    ray_start_cluster_head_with_env_vars, httpserver, fake_timestamp
):
    cluster = ray_start_cluster_head_with_env_vars
    stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[
                RayEvent(
                    event_id=b"10",
                    source_type=RayEvent.SourceType.CORE_WORKER,
                    event_type=RayEvent.EventType.TASK_DEFINITION_EVENT,
                    timestamp=fake_timestamp[0],
                    severity=RayEvent.Severity.INFO,
                    message="should not be sent",
                ),
            ],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )

    stub.AddEvents(request)

    with pytest.raises(
        RuntimeError, match="The condition wasn't met before the timeout expired."
    ):
        # Wait for up to 2 seconds (publish interval + 1second buffer) to ensure that the event is never published to the external HTTP service
        wait_for_condition(
            lambda: len(httpserver.log) > 0,
            1 + PUBLISHER_MAX_BUFFER_SEND_INTERVAL_SECONDS,
        )

    assert len(httpserver.log) == 0


def _create_task_definition_event_with_ids(timestamp, unique_task_name: str):
    """Create a task definition event with valid task/job ids and a unique task name."""
    job_id = JobID.from_int(1)
    task_id = TaskID.for_fake_task(job_id)

    event = _create_task_definition_event_proto(timestamp)
    event.task_definition_event.task_name = unique_task_name
    event.task_definition_event.task_id = task_id.binary()
    event.task_definition_event.job_id = job_id.binary()
    event.task_definition_event.parent_task_id = task_id.binary()
    return event


def _get_task_from_gcs(
    unique_task_name: str,
):
    """Fetch and return the first matching task by task name from GCS, or None."""
    try:
        task = list_tasks(filters=[("name", "=", unique_task_name)])
        if len(task) > 0:
            return task[0]
        return None
    except Exception:
        return None


def _wait_for_and_verify_task_definition_event_in_gcs(
    unique_task_name: str, sent_event
):
    """Wait for the task event to be stored in GCS and verify the fields match the sent event"""
    wait_for_condition(lambda: _get_task_from_gcs(unique_task_name) is not None)
    matched_task = _get_task_from_gcs(unique_task_name)

    # Verify fields match
    expected = sent_event.task_definition_event
    assert matched_task.name == expected.task_name
    assert matched_task.attempt_number == expected.task_attempt
    assert matched_task.task_id == expected.task_id.hex()
    assert matched_task.job_id == expected.job_id.hex()
    assert matched_task.parent_task_id == expected.parent_task_id.hex()


def override_dashboard_address_to_httpserver(gcs_address):
    """Point the dashboard-head publisher at the test httpserver by overwriting
    DASHBOARD_ADDRESS in InternalKV. The publisher resolves this address lazily on its
    first publish and caches it, so this must run before any exposable event is sent."""
    gcs_client = GcsClient(address=gcs_address)
    gcs_client.internal_kv_put(
        ray_constants.DASHBOARD_ADDRESS.encode(),
        _EVENT_AGGREGATOR_AGENT_TARGET_ADDR.encode(),
        True,
        namespace=ray_constants.KV_NAMESPACE_DASHBOARD,
    )


def _get_json_events_from_httpserver(httpserver):
    """Return every event POSTed as JSON by the external HTTP publisher to "/"."""
    events = []
    for req, _ in httpserver.log:
        if req.path == "/":
            events.extend(json.loads(req.get_data()))
    return events


def _get_dashboard_head_events_from_httpserver(httpserver):
    """Return every RayEvent POSTed as a serialized AddEventsRequest proto by the
    dashboard-head publisher to "/api/task_events"."""
    events = []
    for req, _ in httpserver.log:
        if req.path == "/api/task_events":
            add_events_request = AddEventsRequest.FromString(req.get_data())
            events.extend(add_events_request.events_data.events)
    return events


@pytest.mark.parametrize(
    "ray_start_cluster_head_with_env_vars",
    [
        {
            "env_vars": {
                # Enable both publishers
                "RAY_enable_task_events_to_dashboard_head": "1",
                "RAY_DASHBOARD_AGGREGATOR_AGENT_PUBLISH_EVENTS_TO_EXTERNAL_HTTP_SERVICE": "True",
                "RAY_DASHBOARD_AGGREGATOR_AGENT_EVENTS_EXPORT_ADDR": _EVENT_AGGREGATOR_AGENT_TARGET_ADDR,
                # This test asserts the aggregator receives only the injected event, so
                # keep the core from emitting its own ray events into the aggregator.
                "RAY_enable_ray_event": "0",
            },
        },
    ],
    indirect=True,
)
def test_aggregator_agent_publish_to_both_dashboard_head_and_http(
    ray_start_cluster_head_with_env_vars, httpserver, fake_timestamp
):
    cluster = ray_start_cluster_head_with_env_vars
    agg_stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    # The external HTTP publisher POSTs JSON to "/"; the dashboard-head publisher POSTs a
    # serialized AddEventsRequest proto to "/api/task_events". Redirect the dashboard-head
    # publisher to the same test httpserver by overriding its InternalKV address.
    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)
    httpserver.expect_request("/api/task_events", method="POST").respond_with_data(
        "", status=200
    )
    override_dashboard_address_to_httpserver(cluster.gcs_address)

    unique_task_name = f"task_{uuid.uuid4()}"
    event = _create_task_definition_event_with_ids(fake_timestamp[0], unique_task_name)

    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[event],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )

    agg_stub.AddEvents(request)

    # The external HTTP publisher received the event as JSON at "/".
    wait_for_condition(lambda: len(_get_json_events_from_httpserver(httpserver)) == 1)
    json_events = _get_json_events_from_httpserver(httpserver)
    assert json_events[0]["eventType"] == "TASK_DEFINITION_EVENT"
    assert json_events[0]["taskDefinitionEvent"]["taskName"] == unique_task_name

    # The dashboard-head publisher received the same event as a serialized proto at
    # "/api/task_events".
    wait_for_condition(
        lambda: len(_get_dashboard_head_events_from_httpserver(httpserver)) == 1
    )
    dashboard_events = _get_dashboard_head_events_from_httpserver(httpserver)
    assert dashboard_events[0].event_type == RayEvent.EventType.TASK_DEFINITION_EVENT
    assert dashboard_events[0].task_definition_event.task_name == unique_task_name


@pytest.mark.parametrize(
    "ray_start_cluster_head_with_env_vars",
    [
        {
            "env_vars": {
                # Disable the external HTTP publisher to test filtering in isolation
                "RAY_DASHBOARD_AGGREGATOR_AGENT_PUBLISH_EVENTS_TO_EXTERNAL_HTTP_SERVICE": "False",
                # Enable the dashboard-head publisher
                "RAY_enable_task_events_to_dashboard_head": "1",
            },
        },
    ],
    indirect=True,
)
def test_aggregator_agent_dashboard_head_filtering_driver_job_events(
    ray_start_cluster_head_with_env_vars, httpserver, fake_timestamp
):
    """Driver job events are filtered out and never sent to the dashboard head."""
    cluster = ray_start_cluster_head_with_env_vars
    agg_stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    httpserver.expect_request("/api/task_events", method="POST").respond_with_data(
        "", status=200
    )
    override_dashboard_address_to_httpserver(cluster.gcs_address)

    unique_task_name = f"task_{uuid.uuid4()}"
    task_event = _create_task_definition_event_with_ids(
        fake_timestamp[0], unique_task_name
    )

    # DRIVER_JOB_LIFECYCLE_EVENT is not in TASK_EVENT_TYPES, so the dashboard-head
    # publisher must filter it out.
    driver_job_event = RayEvent(
        event_id=b"driver_job_1",
        source_type=RayEvent.SourceType.CORE_WORKER,
        event_type=RayEvent.EventType.DRIVER_JOB_LIFECYCLE_EVENT,
        timestamp=fake_timestamp[0],
        severity=RayEvent.Severity.INFO,
        message="driver job execution event - should be filtered",
        driver_job_lifecycle_event=DriverJobLifecycleEvent(
            job_id=b"test_job_1",
            state_transitions=[
                DriverJobLifecycleEvent.StateTransition(
                    state=DriverJobLifecycleEvent.State.CREATED,
                    timestamp=Timestamp(seconds=1234567890),
                ),
                DriverJobLifecycleEvent.StateTransition(
                    state=DriverJobLifecycleEvent.State.FINISHED,
                    timestamp=Timestamp(seconds=1234567890),
                ),
            ],
        ),
    )

    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[task_event, driver_job_event],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )

    agg_stub.AddEvents(request)

    # The task definition event reaches the dashboard head.
    def _task_event_received():
        return any(
            event.event_type == RayEvent.EventType.TASK_DEFINITION_EVENT
            and event.task_definition_event.task_name == unique_task_name
            for event in _get_dashboard_head_events_from_httpserver(httpserver)
        )

    wait_for_condition(_task_event_received)

    # The driver job lifecycle event was filtered out and never sent.
    assert all(
        event.event_type != RayEvent.EventType.DRIVER_JOB_LIFECYCLE_EVENT
        for event in _get_dashboard_head_events_from_httpserver(httpserver)
    )


@pytest.mark.parametrize(
    "ray_start_cluster_head_with_env_vars",
    [
        {
            "env_vars": {
                # Enable both publishers
                "RAY_DASHBOARD_AGGREGATOR_AGENT_PUBLISH_EVENTS_TO_GCS": "True",
                "RAY_DASHBOARD_AGGREGATOR_AGENT_PUBLISH_EVENTS_TO_EXTERNAL_HTTP_SERVICE": "True",
                "RAY_DASHBOARD_AGGREGATOR_AGENT_EVENTS_EXPORT_ADDR": _EVENT_AGGREGATOR_AGENT_TARGET_ADDR,
            },
        },
    ],
    indirect=True,
)
def test_aggregator_agent_publish_to_both_gcs_and_http(
    ray_start_cluster_head_with_env_vars, httpserver, fake_timestamp
):
    cluster = ray_start_cluster_head_with_env_vars
    agg_stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)

    # Create an event with a unique task name to filter on
    unique_task_name = f"gcs_only_task_{uuid.uuid4()}"
    event = _create_task_definition_event_with_ids(fake_timestamp[0], unique_task_name)

    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[event],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )

    agg_stub.AddEvents(request)

    # Verify HTTP received the event. Other producers share this publisher, so look for
    # the task event across every POST instead of expecting it alone in the first one.
    def _task_event_received():
        return any(
            event["eventType"] == "TASK_DEFINITION_EVENT"
            and event["taskDefinitionEvent"]["taskName"] == unique_task_name
            for event in _get_json_events_from_httpserver(httpserver)
        )

    wait_for_condition(_task_event_received)

    # Verify GCS stored the event and fields match
    _wait_for_and_verify_task_definition_event_in_gcs(unique_task_name, event)


@pytest.mark.parametrize(
    "ray_start_cluster_head_with_env_vars",
    [
        {
            "env_vars": {
                # Disable HTTP publisher to test GCS filtering in isolation
                "RAY_DASHBOARD_AGGREGATOR_AGENT_PUBLISH_EVENTS_TO_EXTERNAL_HTTP_SERVICE": "False",
                # Enable GCS publisher
                "RAY_DASHBOARD_AGGREGATOR_AGENT_PUBLISH_EVENTS_TO_GCS": "True",
            },
        },
    ],
    indirect=True,
)
def test_aggregator_agent_gcs_filtering_driver_job_events(
    ray_start_cluster_head_with_env_vars, httpserver, fake_timestamp
):
    """Test that driver job execution events are filtered out and not sent to GCS."""
    cluster = ray_start_cluster_head_with_env_vars
    agg_stub = get_event_aggregator_grpc_stub(
        cluster.gcs_address, cluster.head_node.node_id
    )

    unique_task_name = f"gcs_filter_task_{uuid.uuid4()}"

    task_event = _create_task_definition_event_with_ids(
        fake_timestamp[0], unique_task_name
    )

    # This event should be filtered out (DRIVER_JOB_LIFECYCLE_EVENT is NOT in TASK_EVENT_TYPES)
    driver_job_event = RayEvent(
        event_id=b"driver_job_1",
        source_type=RayEvent.SourceType.CORE_WORKER,
        event_type=RayEvent.EventType.DRIVER_JOB_LIFECYCLE_EVENT,
        timestamp=fake_timestamp[0],
        severity=RayEvent.Severity.INFO,
        message="driver job execution event - should be filtered",
        driver_job_lifecycle_event=DriverJobLifecycleEvent(
            job_id=b"test_job_1",
            state_transitions=[
                DriverJobLifecycleEvent.StateTransition(
                    state=DriverJobLifecycleEvent.State.CREATED,
                    timestamp=Timestamp(seconds=1234567890),
                ),
                DriverJobLifecycleEvent.StateTransition(
                    state=DriverJobLifecycleEvent.State.FINISHED,
                    timestamp=Timestamp(seconds=1234567890),
                ),
            ],
        ),
    )

    request = AddEventsRequest(
        events_data=RayEventsData(
            events=[task_event, driver_job_event],
            task_events_metadata=TaskEventsMetadata(
                dropped_task_attempts=[],
            ),
        )
    )

    agg_stub.AddEvents(request)

    # Wait for the task definition event to be stored in GCS (this should succeed)
    _wait_for_and_verify_task_definition_event_in_gcs(unique_task_name, task_event)

    # Verify that only the task event was processed by GCS, not the driver job event
    # We can verify this by checking that no other task events are stored beyond our expected one
    # and ensuring that there were no errors during publishing.
    # The filtering logic in the GCS publisher should have filtered out the driver job event

    # Ensure HTTP publisher did not send anything (since it's disabled)
    with pytest.raises(
        RuntimeError, match="The condition wasn't met before the timeout expired."
    ):
        wait_for_condition(lambda: len(httpserver.log) > 0, 1)
    assert len(httpserver.log) == 0


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
