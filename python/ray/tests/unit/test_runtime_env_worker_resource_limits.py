import asyncio
import json
import logging
import os
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from ray._private.runtime_env import image_uri
from ray._private.runtime_env.agent import runtime_env_agent
from ray._private.runtime_env.context import RuntimeEnvContext
from ray.core.generated import runtime_env_agent_pb2 as rpc
from ray.runtime_env import RuntimeEnv


def _request(**limits):
    env = RuntimeEnv(image_uri="rayproject/ray:latest")
    return rpc.GetOrCreateRuntimeEnvRequest(
        serialized_runtime_env=env.serialize(),
        source_process="raylet",
        job_id=b"01000000",
        worker_resource_limits=rpc.WorkerResourceLimits(**limits),
    )


@pytest.mark.parametrize("cpu_quota_us", [1000, 50000, 100000, 150000])
def test_worker_resource_limits_do_not_contaminate_cached_context(
    monkeypatch, cpu_quota_us
):
    base_context = RuntimeEnvContext(
        container={
            "command": ["podman", "run", "--network=host"],
            "run_options": [],
            "entrypoint": "python",
            "image": "podman://rayproject/ray:latest",
            "env_vars": {},
        }
    ).serialize()
    request = _request(
        cpu_period_us=100000, cpu_quota_us=cpu_quota_us, memory_bytes=256 * 1024 * 1024
    )

    serialized_context = runtime_env_agent._apply_worker_resource_limits(
        request, base_context
    )
    # Retrying against the same cached context must produce the same worker limits.
    assert (
        runtime_env_agent._apply_worker_resource_limits(request, base_context)
        == serialized_context
    )
    limited_context = RuntimeEnvContext.deserialize(serialized_context)

    assert "--cpu-period=100000" in limited_context.container["run_options"]
    assert f"--cpu-quota={cpu_quota_us}" in limited_context.container["run_options"]
    assert "--memory=268435456b" in limited_context.container["run_options"]
    assert RuntimeEnvContext.deserialize(base_context).container["run_options"] == []

    command = []
    monkeypatch.setattr(os, "execvpe", lambda file, args, env: command.extend(args))
    limited_context._exec_container_worker({}, ["/container/default_worker.py"])
    assert command == [
        "podman",
        "run",
        "--network=host",
        "--cpu-period=100000",
        f"--cpu-quota={cpu_quota_us}",
        "--memory=268435456b",
        "--entrypoint",
        "python",
        "podman://rayproject/ray:latest",
        "/container/default_worker.py",
    ]


@pytest.fixture
def agent(monkeypatch, tmp_path):
    monkeypatch.setattr("ray.util.get_node_ip_address", lambda: "127.0.0.1")
    # Keep the agent from replacing global logging handlers in the test process.
    monkeypatch.setattr(
        runtime_env_agent,
        "setup_component_logger",
        lambda **_: logging.Logger(__name__),
    )
    monkeypatch.setattr(
        image_uri,
        "_create_impl",
        AsyncMock(return_value="/container/default_worker.py"),
    )
    agent = runtime_env_agent.RuntimeEnvAgent(
        runtime_env_dir=str(tmp_path / "runtime_resources"),
        logging_params={
            "logging_level": "INFO",
            "logging_format": "%(message)s",
            "log_dir": str(tmp_path),
            "filename": "agent.log",
            "max_bytes": 1024 * 1024,
            "backup_count": 1,
        },
        gcs_client=SimpleNamespace(),
        temp_dir=str(tmp_path),
        address="127.0.0.1",
        runtime_env_agent_port=12345,
        disable_worker_fork_server=True,
    )
    try:
        yield agent
    finally:
        agent._fork_server_manager.shutdown()


@pytest.mark.parametrize(
    "limits, error",
    [
        ({"cpu_period_us": 1_000_000, "cpu_quota_us": 1000}, "period must be 100000"),
        ({"cpu_period_us": 100000, "cpu_quota_us": 999}, "quota must be at least"),
        ({"memory_bytes": 256 * 1024 * 1024}, "memory controller unavailable"),
    ],
)
def test_invalid_limits_skip_runtime_env_setup(agent, monkeypatch, limits, error):
    probe = AsyncMock(side_effect=RuntimeError("memory controller unavailable"))
    monkeypatch.setattr(
        runtime_env_agent, "validate_worker_resource_limits_support", probe
    )
    request = _request(**limits)
    env = request.serialized_runtime_env
    reply = asyncio.run(agent.GetOrCreateRuntimeEnv(request))

    assert reply.status == rpc.AGENT_RPC_STATUS_FAILED
    assert error in reply.error_message
    if "memory_bytes" in limits:
        probe.assert_awaited_once_with(cpu=False, memory=True)
    else:
        probe.assert_not_awaited()
    image_uri._create_impl.assert_not_awaited()
    assert env not in agent._env_cache
    assert env not in agent._env_locks
    assert env not in agent._reference_table.runtime_env_refs
    assert env not in agent._fork_server_manager._raylet_env_refs

    # A subsequent unlimited request for the same image needs no Podman probe.
    probe.reset_mock()
    reply = asyncio.run(agent.GetOrCreateRuntimeEnv(_request()))
    assert reply.status == rpc.AGENT_RPC_STATUS_OK, reply.error_message
    probe.assert_not_awaited()
    image_uri._create_impl.assert_awaited_once()


def test_concurrent_worker_limits_share_only_the_base_context(agent, monkeypatch):
    probe = AsyncMock()
    monkeypatch.setattr(
        runtime_env_agent, "validate_worker_resource_limits_support", probe
    )
    quotas = [50000, 100000]
    requests = [_request(cpu_period_us=100000, cpu_quota_us=q) for q in quotas]
    env = requests[0].serialized_runtime_env

    async def run():
        return await asyncio.gather(*(agent.GetOrCreateRuntimeEnv(r) for r in requests))

    replies = asyncio.run(run())
    image_uri._create_impl.assert_awaited_once()
    probe.assert_awaited_once_with(cpu=True, memory=False)
    assert image_uri._create_impl.await_args.args[2] == {"cpu"}
    for reply, quota in zip(replies, quotas):
        assert reply.status == rpc.AGENT_RPC_STATUS_OK, reply.error_message
        ctx = RuntimeEnvContext.deserialize(reply.serialized_runtime_env_context)
        assert ctx.container["run_options"] == [
            "--cpu-period=100000",
            f"--cpu-quota={quota}",
        ]
    cached = RuntimeEnvContext.deserialize(agent._env_cache[env].result)
    assert cached.container["run_options"] == []


def test_limited_setup_failure_is_cached_per_env_and_controllers(agent, monkeypatch):
    monkeypatch.setattr(
        runtime_env_agent, "validate_worker_resource_limits_support", AsyncMock()
    )
    monkeypatch.setattr(
        runtime_env_agent.runtime_env_consts, "RUNTIME_ENV_RETRY_TIMES", 1
    )

    async def run():
        image_uri._create_impl.side_effect = RuntimeError("bad image")
        for size in (256, 512):
            reply = await agent.GetOrCreateRuntimeEnv(_request(memory_bytes=size << 20))
            assert reply.status == rpc.AGENT_RPC_STATUS_FAILED
            assert "bad image" in reply.error_message
        image_uri._create_impl.assert_awaited_once()

        image_uri._create_impl.side_effect = None
        other = _request(memory_bytes=256 << 20)
        other.serialized_runtime_env = RuntimeEnv(image_uri="other:latest").serialize()
        cpu = _request(cpu_period_us=100000, cpu_quota_us=50000)
        for request in (other, _request(), cpu):
            reply = await agent.GetOrCreateRuntimeEnv(request)
            assert reply.status == rpc.AGENT_RPC_STATUS_OK, reply.error_message
        # Evicting the successful base env must not revive the old failure.
        for request in (_request(), cpu):
            await agent.DeleteRuntimeEnvIfPossible(request)
        reply = await agent.GetOrCreateRuntimeEnv(_request(memory_bytes=256 << 20))
        assert reply.status == rpc.AGENT_RPC_STATUS_OK, reply.error_message

    asyncio.run(run())


def test_timeout_does_not_cancel_shared_podman_check(agent, monkeypatch):
    async def run():
        finish = asyncio.Event()

        async def wait_for_probe(**kwargs):
            await finish.wait()

        check = AsyncMock(side_effect=wait_for_probe)
        monkeypatch.setattr(
            runtime_env_agent, "validate_worker_resource_limits_support", check
        )
        first = _request(memory_bytes=256 << 20)
        first.runtime_env_config.setup_timeout_seconds = 1
        second = _request(memory_bytes=512 << 20)
        second.runtime_env_config.setup_timeout_seconds = -1
        long = asyncio.create_task(agent.GetOrCreateRuntimeEnv(second))
        reply = await asyncio.wait_for(agent.GetOrCreateRuntimeEnv(first), 3)
        assert reply.status == rpc.AGENT_RPC_STATUS_FAILED
        assert "setup_timeout_seconds=1" in reply.error_message
        assert not long.done()
        finish.set()
        reply = await asyncio.wait_for(long, 3)
        assert reply.status == rpc.AGENT_RPC_STATUS_OK, reply.error_message
        check.assert_awaited_once()
        image_uri._create_impl.assert_awaited_once()

    asyncio.run(run())


def test_podman_probe_and_setup_share_timeout(agent, monkeypatch):
    async def slow_step(*args, **kwargs):
        await asyncio.sleep(0.6)
        return "/container/default_worker.py"

    monkeypatch.setattr(
        runtime_env_agent, "validate_worker_resource_limits_support", slow_step
    )
    monkeypatch.setattr(
        runtime_env_agent.runtime_env_consts, "RUNTIME_ENV_RETRY_TIMES", 1
    )
    image_uri._create_impl.side_effect = slow_step
    request = _request(cpu_period_us=100000, cpu_quota_us=50000)
    request.runtime_env_config.setup_timeout_seconds = 1
    reply = asyncio.run(agent.GetOrCreateRuntimeEnv(request))
    assert reply.status == rpc.AGENT_RPC_STATUS_FAILED
    assert "timeout" in reply.error_message
    assert request.serialized_runtime_env not in agent._env_cache
    assert request.serialized_runtime_env not in agent._reference_table.runtime_env_refs
    image_uri._create_impl.assert_awaited_once()

    # A short request deadline doesn't make the environment invalid.
    request.runtime_env_config.setup_timeout_seconds = 3
    image_uri._create_impl.side_effect = None
    reply = asyncio.run(agent.GetOrCreateRuntimeEnv(request))
    assert reply.status == rpc.AGENT_RPC_STATUS_OK, reply.error_message


def test_setup_timeout_excludes_env_lock_wait(agent, monkeypatch):
    monkeypatch.setattr(
        runtime_env_agent, "validate_worker_resource_limits_support", AsyncMock()
    )
    monkeypatch.setattr(
        runtime_env_agent.runtime_env_consts, "RUNTIME_ENV_RETRY_TIMES", 1
    )
    request = _request(memory_bytes=256 << 20)
    request.runtime_env_config.setup_timeout_seconds = 2
    clock = Mock(wraps=runtime_env_agent.time)
    clock.monotonic.return_value = 0
    monkeypatch.setattr(runtime_env_agent, "time", clock)

    async def acquire():
        # Another request holds the env lock longer than our setup budget.
        clock.monotonic.return_value = 3

    lock = AsyncMock()
    lock.__aenter__.side_effect = acquire
    agent._env_locks[request.serialized_runtime_env] = lock
    reply = asyncio.run(agent.GetOrCreateRuntimeEnv(request))
    assert reply.status == rpc.AGENT_RPC_STATUS_OK, reply.error_message


def test_eager_env_checks_missing_controllers_once(agent, monkeypatch):
    monkeypatch.setattr(
        runtime_env_agent, "validate_worker_resource_limits_support", AsyncMock()
    )
    monkeypatch.setattr(
        runtime_env_agent.runtime_env_consts, "RUNTIME_ENV_RETRY_TIMES", 1
    )

    async def run():
        eager = _request()
        eager.source_process = "raylet_eager_install"
        env = eager.serialized_runtime_env
        reply = await agent.GetOrCreateRuntimeEnv(eager)
        assert reply.status == rpc.AGENT_RPC_STATUS_OK, reply.error_message
        image_uri._create_impl.reset_mock()
        image_uri._create_impl.side_effect = [
            RuntimeError("cgroupfs denied"),
            "/container/default_worker.py",
        ]
        request = _request(memory_bytes=256 << 20)
        reply = await agent.GetOrCreateRuntimeEnv(request)
        assert reply.status == rpc.AGENT_RPC_STATUS_FAILED
        assert "cgroupfs denied" in reply.error_message
        assert agent._env_cache[env].success
        assert agent._reference_table.runtime_env_refs[env] == 1
        for _ in range(2):
            reply = await agent.GetOrCreateRuntimeEnv(request)
            assert reply.status == rpc.AGENT_RPC_STATUS_OK, reply.error_message
        assert image_uri._create_impl.await_count == 2
        assert image_uri._create_impl.await_args.args[2] == {"memory"}

    asyncio.run(run())


def _podman_info(version, rootless, controllers):
    host = {
        "cgroupVersion": version,
        "security": {"rootless": rootless},
        "cgroupControllers": controllers,
    }
    return SimpleNamespace(stdout=json.dumps({"host": host}).encode())


@pytest.mark.parametrize(
    "version, rootless, controllers, cpu, memory, error",
    [
        ("v1", False, ["cpu", "memory"], True, True, None),
        ("v1", True, [], True, False, "require cgroup v2"),
        ("v2", True, ["cpu"], True, False, None),
        ("v2", True, ["memory"], False, True, None),
        ("v2", True, ["memory"], True, True, "no cpu controller"),
        ("v2", False, ["cpu"], True, True, "no memory controller"),
    ],
)
def test_podman_resource_controllers(
    monkeypatch, version, rootless, controllers, cpu, memory, error
):
    monkeypatch.setattr(image_uri.sys, "platform", "linux")
    # A non-root agent can run a rootful Podman through a wrapper.
    monkeypatch.setattr(image_uri.os, "geteuid", lambda: 1000, raising=False)
    run = Mock(return_value=_podman_info(version, rootless, controllers))
    monkeypatch.setattr(image_uri.subprocess, "run", run)
    check = image_uri.validate_worker_resource_limits_support(cpu=cpu, memory=memory)
    if error:
        with pytest.raises(RuntimeError, match=error):
            asyncio.run(check)
    else:
        asyncio.run(check)
    assert run.call_args.args[0] == [
        "podman",
        "--cgroup-manager=cgroupfs",
        "info",
        "--format",
        "json",
    ]


@pytest.mark.parametrize(
    "failure",
    [FileNotFoundError(), subprocess.TimeoutExpired("podman info", 10), None],
)
def test_podman_probe_failure_is_retryable(agent, monkeypatch, failure):
    monkeypatch.setattr(image_uri.sys, "platform", "linux")
    run = Mock(side_effect=failure, return_value=SimpleNamespace(stdout=b"{}"))
    monkeypatch.setattr(image_uri.subprocess, "run", run)
    request = _request(cpu_period_us=100000, cpu_quota_us=50000)

    async def concurrent_requests():
        return await asyncio.gather(
            agent.GetOrCreateRuntimeEnv(request), agent.GetOrCreateRuntimeEnv(request)
        )

    for reply in asyncio.run(concurrent_requests()):
        assert reply.status == rpc.AGENT_RPC_STATUS_FAILED
        assert "podman info" in reply.error_message
    run.assert_called_once()
    image_uri._create_impl.assert_not_awaited()

    run.side_effect = None
    run.return_value = _podman_info("v2", False, ["cpu"])
    reply = asyncio.run(agent.GetOrCreateRuntimeEnv(request))
    assert reply.status == rpc.AGENT_RPC_STATUS_OK, reply.error_message
    assert run.call_count == 2


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
