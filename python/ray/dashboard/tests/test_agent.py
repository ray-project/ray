import asyncio
import sys
from unittest.mock import AsyncMock, Mock

import pytest

import ray.dashboard.agent as agent_module
from ray.dashboard.agent import DashboardAgent
from ray.dashboard.http_server_agent import HttpServerAgent


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure, error_type",
    [
        ("startup", asyncio.CancelledError),
        ("serving", RuntimeError),
        ("serving", asyncio.CancelledError),
        ("cleanup", RuntimeError),
    ],
)
async def test_agent_cleanup_on_failure(monkeypatch, failure, error_type):
    # Run the agent without a cluster, network listeners, or a raylet watcher.
    monkeypatch.setattr(agent_module, "persist_port", Mock())
    monkeypatch.setattr(agent_module, "loop", asyncio.get_running_loop(), raising=False)
    monkeypatch.setattr(agent_module, "create_check_raylet_task", AsyncMock())
    monkeypatch.setattr(agent_module, "EVENT_LOOP_MONITOR_ENABLED", True)
    monkeypatch.setattr(agent_module, "EventLoopMonitor", Mock())

    agent = DashboardAgent.__new__(DashboardAgent)
    agent.minimal = False
    agent.server = AsyncMock()
    agent.grpc_port = 0
    agent.session_dir = agent.log_dir = agent.node_id = "test"
    agent.gcs_client = Mock()
    agent._load_modules = Mock(return_value=[])
    agent._register_agent_address = AsyncMock(return_value=None)
    agent._executor = Mock()
    http = agent.http_server = HttpServerAgent("127.0.0.1", 0)
    http.start = AsyncMock()
    http.http_session = AsyncMock()
    error = error_type(failure)
    if failure == "startup":
        # The HTTP session is created before the runner.
        http.start.side_effect = error
    else:
        http.runner = AsyncMock()
        if failure == "serving":
            agent.server.wait_for_termination.side_effect = error
        else:
            http.runner.cleanup.side_effect = error

    with pytest.raises(error_type, match=failure):
        await agent.run()

    if failure != "startup":
        agent._event_loop_monitor.stop.assert_called_once_with()
        http.runner.cleanup.assert_awaited_once_with()
    http.http_session.close.assert_awaited_once_with()
    agent._executor.shutdown.assert_called_once_with(wait=False)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
