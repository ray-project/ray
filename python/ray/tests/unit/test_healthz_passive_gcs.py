# Unit tests for how the health check endpoints report a passive GCS.
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiohttp.test_utils import make_mocked_request

from ray._raylet import GRPC_STATUS_CODE_UNAVAILABLE
from ray.dashboard.modules.reporter.healthz_agent import HealthzAgent
from ray.dashboard.modules.reporter.reporter_head import ReportHead
from ray.dashboard.modules.reporter.utils import (
    HealthChecker,
    parse_require_leader,
)
from ray.exceptions import RpcError
from ray.tests.unit.passive_test_utils import make_mock_gcs_client

NODE_ID = "a" * 56


def _request(path, query=""):
    return make_mocked_request("GET", f"{path}{query}")


def _make_agent_module(*, leader, is_head=True):
    gcs_client = make_mock_gcs_client(leader=leader)
    # The local raylet is alive.
    gcs_client.async_check_alive = AsyncMock(
        side_effect=lambda node_ids, timeout: [True] * len(node_ids)
    )
    dashboard_agent = SimpleNamespace(
        gcs_client=gcs_client, node_id=NODE_ID, is_head=is_head, session_name="session"
    )
    return HealthzAgent(dashboard_agent)


async def _agent_healthz(module, query=""):
    # The route decorator dispatches to the instance bound to the route table.
    # Call the undecorated handler to avoid binding one process-wide.
    return await HealthzAgent.unified_health.__wrapped__(
        module, _request("/api/healthz", query)
    )


async def _head_gcs_healthz(gcs_client, query=""):
    # ReportHead is a subprocess module that is expensive to construct; the
    # handler only needs the health checker.
    report_head = SimpleNamespace(_health_checker=HealthChecker(gcs_client))
    return await ReportHead.health_check(
        report_head, _request("/api/gcs_healthz", query)
    )


@pytest.mark.parametrize(
    "query, expected",
    [
        ({}, False),
        ({"require_leader": "true"}, True),
        ({"require_leader": "True"}, True),
        ({"require_leader": "1"}, True),
        ({"require_leader": "false"}, False),
        ({"require_leader": "0"}, False),
        ({"other": "true"}, False),
    ],
)
def test_parse_require_leader(query, expected):
    assert parse_require_leader(query) is expected


@pytest.mark.parametrize("value", ["", "yes", "2", "leader"])
def test_parse_require_leader_rejects_non_boolean(value):
    with pytest.raises(ValueError, match="require_leader"):
        parse_require_leader({"require_leader": value})


@pytest.mark.parametrize("leader", [True, False])
async def test_check_gcs_leadership(leader):
    gcs_client = make_mock_gcs_client(leader=leader)
    assert await HealthChecker(gcs_client).check_gcs_leadership() is leader
    # The leadership status is refreshed by a CheckAlive first.
    gcs_client.async_check_alive.assert_awaited_once()


async def test_check_gcs_leadership_raises_when_gcs_is_unreachable():
    # A cached "leader" status must not make an unreachable GCS look ready.
    gcs_client = make_mock_gcs_client(leader=True)
    gcs_client.async_check_alive.side_effect = RpcError(
        "unavailable", rpc_code=GRPC_STATUS_CODE_UNAVAILABLE
    )
    with pytest.raises(RpcError):
        await HealthChecker(gcs_client).check_gcs_leadership()


@pytest.mark.parametrize(
    "leader, query, expected_status",
    [
        # Liveness: a passive GCS is alive.
        (True, "", 200),
        (False, "", 200),
        (False, "?require_leader=false", 200),
        # Readiness: only the leader is ready.
        (True, "?require_leader=true", 200),
        (False, "?require_leader=true", 503),
    ],
)
async def test_agent_healthz(leader, query, expected_status):
    resp = await _agent_healthz(_make_agent_module(leader=leader), query)
    assert resp.status == expected_status
    assert "raylet: success" in resp.text
    if expected_status == 200:
        assert "gcs: success" in resp.text
    else:
        assert "gcs: GCS is not the leader." in resp.text


async def test_agent_healthz_ignores_leadership_on_worker_node():
    # A worker node has no local GCS, so leadership does not apply to it.
    module = _make_agent_module(leader=False, is_head=False)
    resp = await _agent_healthz(module, "?require_leader=true")
    assert resp.status == 200
    assert "gcs: success (no local gcs)" in resp.text


async def test_agent_healthz_rejects_invalid_require_leader():
    resp = await _agent_healthz(_make_agent_module(leader=True), "?require_leader=x")
    assert resp.status == 400
    assert "require_leader" in resp.text


async def test_agent_healthz_require_leader_fails_when_gcs_is_unreachable():
    module = _make_agent_module(leader=True)
    module._dashboard_agent.gcs_client.async_check_alive.side_effect = RpcError(
        "unavailable", rpc_code=GRPC_STATUS_CODE_UNAVAILABLE
    )
    resp = await _agent_healthz(module, "?require_leader=true")
    assert resp.status == 503
    assert "gcs: success" not in resp.text


@pytest.mark.parametrize(
    "leader, query, expected_status",
    [
        (True, "", 200),
        (False, "", 200),
        (False, "?require_leader=false", 200),
        (True, "?require_leader=true", 200),
        (False, "?require_leader=true", 503),
        (True, "?require_leader=x", 400),
    ],
)
async def test_head_gcs_healthz(leader, query, expected_status):
    resp = await _head_gcs_healthz(make_mock_gcs_client(leader=leader), query)
    assert resp.status == expected_status
    if expected_status == 200:
        assert resp.text == "success"
    elif expected_status == 503:
        assert "GCS is not the leader" in resp.reason


@pytest.mark.parametrize("query", ["", "?require_leader=true"])
async def test_head_gcs_healthz_fails_when_gcs_is_unreachable(query):
    gcs_client = make_mock_gcs_client(leader=True)
    gcs_client.async_check_alive.side_effect = RpcError(
        "unavailable", rpc_code=GRPC_STATUS_CODE_UNAVAILABLE
    )
    resp = await _head_gcs_healthz(gcs_client, query)
    assert resp.status == 503


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
