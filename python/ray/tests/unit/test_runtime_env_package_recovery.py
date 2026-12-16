"""Exercise cached package failures through the real agent and ZIP plugin."""

import asyncio
import io
import sys
import zipfile
from unittest.mock import AsyncMock, Mock

import pytest

from ray._private.runtime_env.agent import runtime_env_agent as agent_module
from ray.core.generated import runtime_env_agent_pb2
from ray.runtime_env import RuntimeEnv, RuntimeEnvConfig

URI = "gcs://_ray_pkg_missing_then_restored.zip"
ERROR = (
    f"OSError: Failed to download runtime_env file package {URI} "
    "from the GCS to the Ray worker node. The package may have prematurely "
    "been deleted from the GCS."
)


class MemoryGcs:
    def __init__(self):
        self.packages = {}
        self.reads = 0

    async def async_internal_kv_get(self, key, namespace, timeout=None):
        assert namespace is None
        self.reads += 1
        await asyncio.sleep(0)
        return self.packages.get(key)


def zip_package():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as package:
        package.writestr("restored_module/__init__.py", "VALUE = 42\n")
    return buffer.getvalue()


@pytest.fixture
def agent(tmp_path, monkeypatch):
    monkeypatch.setattr(agent_module.runtime_env_consts, "RUNTIME_ENV_RETRY_TIMES", 1)
    (tmp_path / "logs").mkdir()
    return agent_module.RuntimeEnvAgent(
        runtime_env_dir=str(tmp_path / "resources"),
        logging_params={
            "logging_level": "CRITICAL",
            "logging_format": "%(message)s",
            "log_dir": str(tmp_path / "logs"),
            "filename": "agent.log",
            "max_bytes": 1024 * 1024,
            "backup_count": 1,
        },
        gcs_client=MemoryGcs(),
        temp_dir=str(tmp_path),
        address="127.0.0.1",
        runtime_env_agent_port=0,
    )


def request():
    return runtime_env_agent_pb2.GetOrCreateRuntimeEnvRequest(
        serialized_runtime_env=RuntimeEnv(py_modules=[URI]).serialize(),
        runtime_env_config=RuntimeEnvConfig(
            setup_timeout_seconds=30
        ).build_proto_runtime_env_config(),
        job_id=b"package-recovery-test",
        source_process="raylet",
    )


@pytest.mark.asyncio
async def test_restored_package_retries_setup_and_unpacks_zip(agent, tmp_path):
    req = request()
    first = await agent.GetOrCreateRuntimeEnv(req)
    assert first.status == runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED
    assert "Failed to download runtime_env file package" in first.error_message

    agent._gcs_client.packages[URI.encode()] = zip_package()
    second = await agent.GetOrCreateRuntimeEnv(req)
    assert second.status == runtime_env_agent_pb2.AGENT_RPC_STATUS_OK
    modules = list((tmp_path / "resources").rglob("__init__.py"))
    assert len(modules) == 1
    assert modules[0].read_text() == "VALUE = 42\n"

    reads = agent._gcs_client.reads
    assert (await agent.GetOrCreateRuntimeEnv(req)).status == second.status
    assert agent._gcs_client.reads == reads


@pytest.mark.asyncio
async def test_concurrent_requests_share_restored_setup(agent):
    req = request()
    await agent.GetOrCreateRuntimeEnv(req)
    agent._gcs_client.packages[URI.encode()] = zip_package()
    replies = await asyncio.gather(
        *(agent.GetOrCreateRuntimeEnv(req) for _ in range(4))
    )
    assert all(r.status == runtime_env_agent_pb2.AGENT_RPC_STATUS_OK for r in replies)
    # Failed download, restoration check, then one successful download.
    assert agent._gcs_client.reads == 3


@pytest.mark.asyncio
async def test_failure_ttl_cannot_delete_replacement_entry(agent, monkeypatch):
    req = request()
    await agent.GetOrCreateRuntimeEnv(req)
    loop = Mock()
    with monkeypatch.context() as patch:
        patch.setattr(agent_module, "get_or_create_event_loop", lambda: loop)
        await agent.GetOrCreateRuntimeEnv(req)
    callback = loop.call_later.call_args.args[1]

    agent._env_cache[req.serialized_runtime_env] = agent_module.CreatedEnvResult(
        True, "replacement context", 0
    )
    callback()
    callback()
    assert agent._env_cache[req.serialized_runtime_env].success


@pytest.mark.asyncio
async def test_other_cached_setup_failures_are_preserved(agent):
    req = request()
    cached = agent_module.CreatedEnvResult(False, "RuntimeError: pip install failed", 0)
    agent._env_cache[req.serialized_runtime_env] = cached
    reply = await agent.GetOrCreateRuntimeEnv(req)
    assert reply.status == runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED
    assert "RuntimeError: pip install failed" in reply.error_message
    assert agent._env_cache[req.serialized_runtime_env] is cached
    assert agent._gcs_client.reads == 0


@pytest.mark.asyncio
async def test_failure_expiring_during_lookup_still_recovers(agent):
    req = request()
    await agent.GetOrCreateRuntimeEnv(req)
    agent._gcs_client.packages[URI.encode()] = zip_package()
    original_get = agent._gcs_client.async_internal_kv_get

    async def expire_during_probe(key, namespace, timeout=None):
        if timeout is not None:
            agent._env_cache.pop(req.serialized_runtime_env)
        return await original_get(key, namespace, timeout)

    agent._gcs_client.async_internal_kv_get = expire_during_probe
    assert (
        await agent.GetOrCreateRuntimeEnv(req)
    ).status == runtime_env_agent_pb2.AGENT_RPC_STATUS_OK


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["py_modules", "working_dir"])
async def test_only_owned_missing_gcs_packages_are_rechecked(field):
    from ray._private.runtime_env.package_recovery import missing_gcs_packages_restored

    gcs = MemoryGcs()
    gcs.packages[URI.encode()] = zip_package()
    env = {field: [URI] if field == "py_modules" else URI}
    assert await missing_gcs_packages_restored(ERROR, env, gcs, Mock())
    reads = gcs.reads
    for error, config in (
        ("RuntimeError: pip install failed", env),
        (ERROR.replace("gcs://", "https://"), env),
        (ERROR, {"py_modules": ["gcs://other.zip"]}),
    ):
        assert not await missing_gcs_packages_restored(error, config, gcs, Mock())
    assert gcs.reads == reads


@pytest.mark.asyncio
async def test_absent_package_and_lookup_errors_keep_cached_failure():
    from ray._private.runtime_env.package_recovery import missing_gcs_packages_restored

    env = {"py_modules": [URI]}
    assert not await missing_gcs_packages_restored(ERROR, env, MemoryGcs(), Mock())
    gcs = Mock(async_internal_kv_get=AsyncMock(side_effect=TimeoutError("details")))
    logger = Mock()
    assert not await missing_gcs_packages_restored(ERROR, env, gcs, logger)
    assert gcs.async_internal_kv_get.call_args.kwargs["timeout"] == 5
    assert logger.warning.call_args.args == (
        "Could not recheck cached missing GCS package %s",
        URI,
    )


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
