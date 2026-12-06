import base64
import json
import sys
from typing import List

import pytest
from pytest_httpserver import HTTPServer

import ray
from ray._private.test_utils import (
    wait_for_condition,
    wait_for_dashboard_agent_available,
)
from ray.dashboard.tests.conftest import *  # noqa

_ACTOR_EVENT_PORT = 12346


@pytest.fixture(scope="session")
def httpserver_listen_address():
    return ("127.0.0.1", _ACTOR_EVENT_PORT)


def _logged_events(httpserver: HTTPServer) -> List[dict]:
    return [
        event for request, _ in httpserver.log for event in json.loads(request.data)
    ]


def _has_actor_state(httpserver: HTTPServer, state: str) -> bool:
    return any(
        transition["state"] == state
        for event in _logged_events(httpserver)
        if "actorLifecycleEvent" in event
        for transition in event["actorLifecycleEvent"].get("stateTransitions", [])
    )


def test_ray_actor_events(ray_start_cluster, httpserver):
    cluster = ray_start_cluster
    cluster.add_node(
        env_vars={
            "RAY_DASHBOARD_AGGREGATOR_AGENT_EVENTS_EXPORT_ADDR": f"http://127.0.0.1:{_ACTOR_EVENT_PORT}",
            "RAY_DASHBOARD_AGGREGATOR_AGENT_EXPOSABLE_EVENT_TYPES": "ACTOR_DEFINITION_EVENT,ACTOR_LIFECYCLE_EVENT",
        },
        _system_config={
            "enable_ray_event": True,
        },
    )
    cluster.wait_for_nodes()
    head_node_id = cluster.head_node.node_id
    all_nodes_ids = [node.node_id for node in cluster.list_all_nodes()]

    class A:
        def ping(self):
            return "pong"

    ray.init(address=cluster.address)
    wait_for_dashboard_agent_available(cluster)
    httpserver.expect_request("/", method="POST").respond_with_data("", status=200)

    # Create an actor to trigger definition + lifecycle events
    a = ray.remote(A).options(name="actor-test").remote()
    ray.get(a.ping.remote())

    # GCS flushes events every second, so the transitions can span several batches.
    wait_for_condition(lambda: _has_actor_state(httpserver, "ALIVE"))
    events = _logged_events(httpserver)
    # We expect the definition first, then lifecycle events
    assert len(events) >= 2
    # Verify event types and IDs exist
    assert (
        base64.b64decode(events[0]["actorDefinitionEvent"]["actorId"]).hex()
        == a._actor_id.hex()
    )
    assert base64.b64decode(events[0]["nodeId"]).hex() == head_node_id
    # Verify ActorId and state for ActorLifecycleEvents
    has_alive_state = False
    for actorLifeCycleEvent in events[1:]:
        assert base64.b64decode(actorLifeCycleEvent["nodeId"]).hex() == head_node_id
        assert (
            base64.b64decode(
                actorLifeCycleEvent["actorLifecycleEvent"]["actorId"]
            ).hex()
            == a._actor_id.hex()
        )
        for stateTransition in actorLifeCycleEvent["actorLifecycleEvent"][
            "stateTransitions"
        ]:
            assert stateTransition["state"] in [
                "DEPENDENCIES_UNREADY",
                "PENDING_CREATION",
                "ALIVE",
                "RESTARTING",
                "DEAD",
            ]
            if stateTransition["state"] == "ALIVE":
                has_alive_state = True
                assert (
                    base64.b64decode(stateTransition["nodeId"]).hex() in all_nodes_ids
                )
                assert base64.b64decode(stateTransition["workerId"]).hex() != ""
    assert has_alive_state

    # Kill the actor and verify we get a DEAD state with death cause
    ray.kill(a)

    # Wait for the death event to be published.
    wait_for_condition(lambda: _has_actor_state(httpserver, "DEAD"))

    has_dead_state = False
    for death_req, _ in httpserver.log:
        death_req_json = json.loads(death_req.data)

        for actorLifeCycleEvent in death_req_json:
            if "actorLifecycleEvent" in actorLifeCycleEvent:
                assert (
                    base64.b64decode(
                        actorLifeCycleEvent["actorLifecycleEvent"]["actorId"]
                    ).hex()
                    == a._actor_id.hex()
                )

                for stateTransition in actorLifeCycleEvent["actorLifecycleEvent"][
                    "stateTransitions"
                ]:
                    if stateTransition["state"] == "DEAD":
                        has_dead_state = True
                        assert (
                            stateTransition["deathCause"]["actorDiedErrorContext"][
                                "reason"
                            ]
                            == "RAY_KILL"
                        )

    assert has_dead_state


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
