"""Unit tests for ForkServerManager lifecycle, keying, backoff, and clamping."""

import asyncio
import logging
import os
import runpy
import sys
import tempfile
import time
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple, cast

import pytest
from aiohttp import web

import ray._private.runtime_env.agent.fork_server_manager as fork_server_manager_mod
from ray._private.runtime_env.agent.fork_server_manager import (
    ForkServerManager,
    _expand_env_vars_snapshot,
    is_exec_bound_env_var,
)
from ray._private.runtime_env.agent.runtime_env_agent import RuntimeEnvAgent
from ray._private.runtime_env.context import RuntimeEnvContext
from ray.core.generated import runtime_env_agent_pb2
from ray.runtime_env import RuntimeEnv

pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="ForkServer is Linux-only."
)


@pytest.fixture
def short_tmp_dir():
    """Provides a short /tmp directory so AF_UNIX sun_path stays under 107 bytes in CI."""
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="rfs_") as tmp_dir:
        yield Path(tmp_dir)


class _FakePopen:
    def __init__(self, pid: int, returncode: Optional[int] = None):
        self.pid = pid
        self.returncode = returncode

    def poll(self) -> Optional[int]:
        return self.returncode


class _FakeForkServer:
    """In-memory stand-in for ForkServerProcess to test manager state transitions."""

    _next_pid = 90000

    def __init__(
        self,
        socket_path: str,
        preload_modules: Optional[List[str]] = None,
        context: Optional[RuntimeEnvContext] = None,
        cgroup_path: Optional[str] = None,
        wait_ready: bool = True,
        timeout_s: float = 120.0,
        logs_dir: Optional[str] = None,
        setup_log_path: Optional[str] = None,
        worker_stdout_fd: Optional[int] = None,
        worker_stderr_fd: Optional[int] = None,
        pre_fork_env_keys: Optional[Sequence[str]] = None,
        *,
        ready_delay_s: float = 0.0,
        fail_ready: Optional[Exception] = None,
        stop_immediately: bool = True,
        valid_cwd: bool = True,
    ):
        _FakeForkServer._next_pid += 1
        self.socket_path = socket_path
        self.preload_modules = preload_modules
        self.context = context
        self.cgroup_path = cgroup_path
        self.logs_dir = logs_dir
        self.setup_log_path = setup_log_path
        self.worker_stdout_fd = worker_stdout_fd
        self.worker_stderr_fd = worker_stderr_fd
        self.pre_fork_env_keys = tuple(pre_fork_env_keys or ())
        self.process = _FakePopen(_FakeForkServer._next_pid)
        self.ready_at: Optional[float] = None
        self._stopped = False
        self._ready_delay_s = ready_delay_s
        self._fail_ready = fail_ready
        self._stop_immediately = stop_immediately
        self._valid_cwd = valid_cwd
        self.stop_calls = 0
        self.force_kill_calls = 0
        self.finish_stop_force: List[bool] = []

    @property
    def stopped(self) -> bool:
        return self._stopped

    def is_alive(self) -> bool:
        return not self._stopped and self.process.poll() is None

    def has_valid_cwd(self) -> bool:
        return self.is_alive() and self._valid_cwd

    async def wait_ready_async(self, timeout_s: float = 120.0) -> None:
        if self._ready_delay_s > 0:
            if self._ready_delay_s > timeout_s:
                await asyncio.sleep(max(0.0, timeout_s))
                raise TimeoutError(f"Timed out waiting for {self.socket_path}")
            await asyncio.sleep(self._ready_delay_s)
        if self._fail_ready is not None:
            self.process.returncode = 1
            raise self._fail_ready
        os.makedirs(os.path.dirname(self.socket_path), exist_ok=True)
        with open(self.socket_path, "wb"):
            pass
        if self.ready_at is None:
            self.ready_at = time.monotonic()

    def begin_stop(self) -> bool:
        if not self._stopped:
            self._stopped = True
            self.stop_calls += 1
            if self._stop_immediately and self.process.returncode is None:
                self.process.returncode = 0
            if os.path.exists(self.socket_path):
                os.unlink(self.socket_path)
        return self.process.poll() is None

    def force_kill(self) -> None:
        self.force_kill_calls += 1
        if self.process.returncode is None:
            self.process.returncode = -9

    def finish_stop(self, force: bool = False) -> None:
        if not self._stopped:
            self.begin_stop()
        self.finish_stop_force.append(force)
        if self.process.returncode is None:
            self.process.returncode = -9 if force else 0

    def stop(self) -> None:
        self.finish_stop(force=False)


class _FakeUriCache:
    def __init__(self) -> None:
        self.deleted: List[str] = []
        self._delete_fn = self._delete

    def _delete(self, uri: str, logger: logging.Logger) -> float:
        self.deleted.append(uri)
        return 0.0


def _make_manager(
    monkeypatch,
    short_tmp_dir,
    *,
    spawn_factory=None,
    uris_parser=None,
    custom_plugin_names=frozenset(),
    env_cache: Optional[Set[str]] = None,
    max_active: int = 32,
    max_restarts: int = 5,
    backoff_base_s: float = 0.01,
    monitor_interval_s: float = 0.02,
    healthy_uptime_s: float = 10.0,
    ready_timeout_s: Optional[float] = None,
    failure_ttl_s: Optional[float] = None,
    disable_fork_server: bool = False,
    node_id: Optional[str] = "",
) -> Tuple[ForkServerManager, List[_FakeForkServer]]:
    created: List[_FakeForkServer] = []

    def _default_factory(**kwargs):
        srv = _FakeForkServer(**kwargs)
        created.append(srv)
        return srv

    factory = spawn_factory or _default_factory

    def _ctor(**kwargs):
        srv = factory(**kwargs)
        if srv not in created:
            created.append(srv)
        return srv

    monkeypatch.setenv("RAY_enable_worker_fork_server", "1")
    monkeypatch.setenv("RAY_max_active_fork_servers", str(max_active))
    monkeypatch.setattr(
        "ray._private.runtime_env.agent.fork_server_manager.ForkServerProcess", _ctor
    )

    cache_set = env_cache if env_cache is not None else set()
    mgr = ForkServerManager(
        sockets_dir=str(short_tmp_dir / "sockets"),
        logs_dir=str(short_tmp_dir / "logs"),
        logger=logging.getLogger("test_fork_server_manager"),
        uris_parser=uris_parser or (lambda _env: []),
        pypath_plugins=(),
        custom_plugin_names=custom_plugin_names,
        env_cache_contains=lambda env: env in cache_set,
        workers_cgroup_path="/sys/fs/cgroup/ray/user/workers",
        disable_fork_server=disable_fork_server,
        node_id=node_id,
        monitor_interval_s=monitor_interval_s,
        respawn_backoff_base_s=backoff_base_s,
        healthy_uptime_s=healthy_uptime_s,
        max_restarts=max_restarts,
        ready_timeout_s=ready_timeout_s,
        failure_ttl_s=failure_ttl_s,
    )
    return mgr, created


def test_exec_bound_env_var_classification_and_expansion(monkeypatch):
    """Exec-bound vars go into the server key; non-exec-bound vars stay post-fork."""
    assert is_exec_bound_env_var("LD_PRELOAD") is True
    assert is_exec_bound_env_var("PYTHONHASHSEED") is True
    assert is_exec_bound_env_var("GLIBC_TUNABLES") is True
    assert is_exec_bound_env_var("_RJEM_MALLOC_CONF") is True
    assert is_exec_bound_env_var("GRPC_TRACE") is True
    assert is_exec_bound_env_var("RAY_LOGGER_LEVEL") is True

    assert is_exec_bound_env_var("PYTHONPATH") is False
    assert is_exec_bound_env_var("OMP_NUM_THREADS") is False
    assert is_exec_bound_env_var("OPENBLAS_NUM_THREADS") is False
    assert is_exec_bound_env_var("MKL_NUM_THREADS") is False
    assert is_exec_bound_env_var("RANK") is False
    assert is_exec_bound_env_var("RAY_SERVE_INTERNAL_DEPLOYMENT_APP_NAME") is False
    assert is_exec_bound_env_var("RAY_SERVE_INTERNAL_DEPLOYMENT_NAME") is False
    assert is_exec_bound_env_var("RAY_SERVE_INTERNAL_DEPLOYMENT_ACTOR_NAME") is False
    assert is_exec_bound_env_var("RAY_SERVE_INTERNAL_DEPLOYMENT_CODE_VERSION") is False

    monkeypatch.setenv("BASE_VAL", "hello")
    monkeypatch.setenv("MALLOC_CONF", "scrubbed")
    monkeypatch.setenv("RAY_NODE_ID", "agent-node")
    monkeypatch.setenv("RAY_preload_python_modules", "agent_mod")
    expanded = _expand_env_vars_snapshot(
        {
            "A": "${BASE_VAL}/world",
            "B": "$A/sub",
            "C": "${UNSET_UPPER_VAR}x",
            "D": "${MALLOC_CONF}${RAY_NODE_ID}${RAY_preload_python_modules}y",
        }
    )
    # Uppercase unset/scrubbed vars expand to ""; mixed-case stays literal instead of "agent_mod".
    assert expanded == {
        "A": "hello/world",
        "B": "hello/world/sub",
        "C": "x",
        "D": "${RAY_preload_python_modules}y",
    }


def test_eligibility_and_multi_arg_py_executable_logging(
    monkeypatch, short_tmp_dir, caplog
):
    """Allowed keys, custom plugins, profilers, and multi-arg wrappers behave properly."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        mgr, _ = _make_manager(
            monkeypatch,
            short_tmp_dir,
            custom_plugin_names=frozenset({"my_custom_plugin"}),
        )
        try:
            ctx = RuntimeEnvContext()
            log = logging.getLogger("test_eligibility")

            # Eligible keys including excludes and worker_process_setup_hook.
            env_ok = RuntimeEnv(
                _validate=False,
                working_dir="gcs://pkg.zip",
                excludes=["*.tmp"],
                worker_process_setup_hook="my_mod.hook",
                env_vars={"RANK": "0"},
                config={"setup_timeout_seconds": 60},
            )
            assert mgr._should_use_fork_server(env_ok, ctx, log) is True

            # Custom plugin or profiler/container/override are bypassed.
            assert (
                mgr._should_use_fork_server(
                    RuntimeEnv(_validate=False, my_custom_plugin={"a": 1}), ctx, log
                )
                is False
            )
            assert (
                mgr._should_use_fork_server(
                    RuntimeEnv(_validate=False, nsight="default"), ctx, log
                )
                is False
            )
            assert (
                mgr._should_use_fork_server(
                    RuntimeEnv(_validate=False),
                    RuntimeEnvContext(override_worker_entrypoint="/worker.py"),
                    log,
                )
                is False
            )

            # Multi-arg py_executable logs once per serialized env and bypasses.
            wrapper_env = RuntimeEnv(_validate=False, py_executable="uv run python")
            serialized = wrapper_env.serialize()
            with caplog.at_level(logging.INFO, logger=log.name):
                sock1 = loop.run_until_complete(
                    mgr.resolve_socket(serialized, wrapper_env, ctx, log)
                )
                sock2 = loop.run_until_complete(
                    mgr.resolve_socket(serialized, wrapper_env, ctx, log)
                )
            assert sock1 is None and sock2 is None
            bypass_msgs = [
                r.message
                for r in caplog.records
                if "multi-argument wrapper command" in r.message
            ]
            assert len(bypass_msgs) == 1
        finally:
            mgr.shutdown()
    finally:
        asyncio.set_event_loop(None)
        loop.close()


def test_cache_key_excludes_normal_env_vars_and_includes_exec_bound(
    monkeypatch, short_tmp_dir
):
    """Non-exec-bound env_vars/config share fs_0 or one server; exec-bound vars split."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        mgr, created = _make_manager(monkeypatch, short_tmp_dir)
        try:
            log = logging.getLogger("test_keying")
            # Let default server finish readiness.
            loop.run_until_complete(asyncio.sleep(0.05))
            assert len(created) == 1
            default_sock = created[0].socket_path
            assert os.path.basename(default_sock) == "fs_0"

            # env_vars + config + worker_process_setup_hook only -> reuses fs_0!
            env_rank0 = RuntimeEnv(
                _validate=False,
                env_vars={"RANK": "0", "OMP_NUM_THREADS": "4"},
                config={"setup_timeout_seconds": 100},
                worker_process_setup_hook="mod.setup",
            )
            sock_rank0 = loop.run_until_complete(
                mgr.resolve_socket(
                    env_rank0.serialize(),
                    env_rank0,
                    RuntimeEnvContext(env_vars=dict(env_rank0.env_vars())),
                    log,
                )
            )
            assert sock_rank0 == default_sock
            assert len(created) == 1

            # preload_modules with differing non-exec env_vars share ONE per-env server.
            env_p0 = RuntimeEnv(
                _validate=False,
                preload_modules=["json"],
                env_vars={"RANK": "0"},
            )
            env_p1 = RuntimeEnv(
                _validate=False,
                preload_modules=["json"],
                env_vars={"RANK": "1"},
            )
            mgr.on_raylet_ref_added(env_p0.serialize())
            mgr.on_raylet_ref_added(env_p1.serialize())
            sock_p0 = loop.run_until_complete(
                mgr.resolve_socket(
                    env_p0.serialize(),
                    env_p0,
                    RuntimeEnvContext(env_vars={"RANK": "0"}),
                    log,
                )
            )
            sock_p1 = loop.run_until_complete(
                mgr.resolve_socket(
                    env_p1.serialize(),
                    env_p1,
                    RuntimeEnvContext(env_vars={"RANK": "1"}),
                    log,
                )
            )
            assert sock_p0 is not None
            assert sock_p0 == sock_p1
            assert sock_p0 != default_sock
            assert len(created) == 2

            # Exec-bound env var (LD_PRELOAD) gets its own distinct fork server.
            env_ld = RuntimeEnv(
                _validate=False,
                preload_modules=["json"],
                env_vars={"LD_PRELOAD": "/tmp/libfoo.so"},
            )
            mgr.on_raylet_ref_added(env_ld.serialize())
            sock_ld = loop.run_until_complete(
                mgr.resolve_socket(
                    env_ld.serialize(),
                    env_ld,
                    RuntimeEnvContext(env_vars={"LD_PRELOAD": "/tmp/libfoo.so"}),
                    log,
                )
            )
            assert sock_ld is not None
            assert sock_ld != sock_p0
            assert len(created) == 3
            assert created[2].context.env_vars == {"LD_PRELOAD": "/tmp/libfoo.so"}

            # Removing only p0 keeps shared server alive; removing p1 stops it.
            mgr.on_raylet_ref_removed(env_p0.serialize())
            assert created[1].is_alive() is True
            mgr.on_raylet_ref_removed(env_p1.serialize())
            assert created[1].is_alive() is False
        finally:
            mgr.shutdown()
    finally:
        asyncio.set_event_loop(None)
        loop.close()


def test_readiness_clamping_max_active_cap_and_lazy_respawn(monkeypatch, short_tmp_dir):
    """Covers setup_timeout clamping, max_active_fork_servers cap, cwd/crash respawn, and URICache hook."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        mgr, created = _make_manager(
            monkeypatch,
            short_tmp_dir,
            uris_parser=lambda env: (
                [(env["working_dir"], "working_dir")] if env.get("working_dir") else []
            ),
            max_active=2,  # 1 slot for fs_0 + 1 slot for a per-env server.
        )
        try:
            log = logging.getLogger("test_lifecycle")
            loop.run_until_complete(asyncio.sleep(0.05))
            assert len(created) == 1  # fs_0

            # 1. Tight setup_deadline skips cold start cleanly without crashing.
            env_slow = RuntimeEnv(_validate=False, preload_modules=["slow_mod"])
            mgr.on_raylet_ref_added(env_slow.serialize())
            expired_deadline = time.monotonic() - 0.1
            sock_none = loop.run_until_complete(
                mgr.resolve_socket(
                    env_slow.serialize(),
                    env_slow,
                    RuntimeEnvContext(),
                    log,
                    setup_deadline=expired_deadline,
                )
            )
            assert sock_none is None
            assert len(created) == 1
            mgr.on_raylet_ref_removed(env_slow.serialize())

            # 2. Per-env server fills the 2nd slot; a 3rd distinct env hits max_active cap.
            env_a = RuntimeEnv(_validate=False, working_dir="gcs://a.zip")
            env_b = RuntimeEnv(_validate=False, working_dir="gcs://b.zip")
            mgr.on_raylet_ref_added(env_a.serialize())
            mgr.on_raylet_ref_added(env_b.serialize())
            sock_a = loop.run_until_complete(
                mgr.resolve_socket(env_a.serialize(), env_a, RuntimeEnvContext(), log)
            )
            assert sock_a is not None
            assert len(created) == 2

            sock_b = loop.run_until_complete(
                mgr.resolve_socket(env_b.serialize(), env_b, RuntimeEnvContext(), log)
            )
            assert sock_b is None
            assert len(created) == 2

            # 3. Unexpected exit triggers lazy respawn with the same socket path.
            created[1].process.returncode = 1
            sock_a2 = loop.run_until_complete(
                mgr.resolve_socket(env_a.serialize(), env_a, RuntimeEnvContext(), log)
            )
            assert sock_a2 == sock_a
            assert created[1]._stopped is True
            assert len(created) == 3
            assert created[2].is_alive() is True

            # 4. URICache eviction stops servers holding that URI before deleting it.
            fake_cache = _FakeUriCache()
            mgr.wrap_uri_cache(fake_cache)
            fake_cache._delete_fn("gcs://a.zip", log)
            assert created[2]._stopped is True
            assert fake_cache.deleted == ["gcs://a.zip"]
        finally:
            mgr.shutdown()
    finally:
        asyncio.set_event_loop(None)
        loop.close()


def test_default_server_crash_backoff_and_max_restarts(monkeypatch, short_tmp_dir):
    """Default fork server respawns on unexpected exit and stops after max_restarts."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        attempts = 0

        def _factory(**kwargs):
            nonlocal attempts
            attempts += 1
            return _FakeForkServer(
                fail_ready=RuntimeError(f"boom {attempts}"), **kwargs
            )

        mgr, created = _make_manager(
            monkeypatch,
            short_tmp_dir,
            spawn_factory=_factory,
            max_restarts=3,
            backoff_base_s=0.01,
            monitor_interval_s=0.01,
        )
        try:
            assert mgr._default_monitor_task is not None
            loop.run_until_complete(
                asyncio.wait_for(mgr._default_monitor_task, timeout=2.0)
            )
            assert attempts == 3
            assert mgr._failures[None].count == 3
            assert mgr._default_server is None
            assert all(s._stopped for s in created)
        finally:
            mgr.shutdown()
    finally:
        asyncio.set_event_loop(None)
        loop.close()


def _make_agent(
    monkeypatch,
    short_tmp_dir,
    *,
    port: int = 12345,
    node_id: Optional[str] = None,
) -> Tuple[RuntimeEnvAgent, List[_FakeForkServer]]:
    created: List[_FakeForkServer] = []

    def _ctor(**kwargs):
        srv = _FakeForkServer(**kwargs)
        created.append(srv)
        return srv

    monkeypatch.setenv("RAY_enable_worker_fork_server", "1")
    monkeypatch.setattr(
        "ray._private.runtime_env.agent.fork_server_manager.ForkServerProcess", _ctor
    )
    monkeypatch.setattr("ray.util.get_node_ip_address", lambda: "127.0.0.1")
    (short_tmp_dir / "logs").mkdir(exist_ok=True)
    agent = RuntimeEnvAgent(
        runtime_env_dir=str(short_tmp_dir / "runtime_resources"),
        logging_params={
            "logging_level": "INFO",
            "logging_format": "%(message)s",
            "log_dir": str(short_tmp_dir / "logs"),
            "filename": "runtime_env_agent.log",
            "max_bytes": 1024 * 1024,
            "backup_count": 1,
        },
        gcs_client=SimpleNamespace(),
        temp_dir=str(short_tmp_dir / "tmp"),
        address="127.0.0.1",
        runtime_env_agent_port=port,
        session_dir=str(short_tmp_dir / "session"),
        node_id=node_id,
    )
    return agent, created


def test_runtime_env_agent_source_process_gating_and_cache_hit(
    monkeypatch, short_tmp_dir
):
    """Only source_process='raylet' spawns/gets fork servers; eager_install caches base context."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        agent, created = _make_agent(
            monkeypatch, short_tmp_dir, node_id="deadbeef1234567890"
        )
        try:
            loop.run_until_complete(asyncio.sleep(0.05))
            assert len(created) == 1  # node-scoped default server only
            assert os.path.basename(created[0].socket_path) == "fs_deadbeef_0"

            env_str = RuntimeEnv(_validate=False, preload_modules=["json"]).serialize()

            # 1. raylet_eager_install populates _env_cache without starting a per-env server.
            eager_req = runtime_env_agent_pb2.GetOrCreateRuntimeEnvRequest(
                serialized_runtime_env=env_str,
                job_id=b"01000000",
                source_process="raylet_eager_install",
            )
            eager_reply = loop.run_until_complete(
                agent.GetOrCreateRuntimeEnv(eager_req)
            )
            assert eager_reply.status == runtime_env_agent_pb2.AGENT_RPC_STATUS_OK
            eager_ctx = RuntimeEnvContext.deserialize(
                eager_reply.serialized_runtime_env_context
            )
            assert eager_ctx.fork_server_socket_path is None
            assert len(created) == 1

            # 2. client_server also gets base context without spawning a fork server.
            client_req = runtime_env_agent_pb2.GetOrCreateRuntimeEnvRequest(
                serialized_runtime_env=env_str,
                job_id=b"01000000",
                source_process="client_server",
            )
            client_reply = loop.run_until_complete(
                agent.GetOrCreateRuntimeEnv(client_req)
            )
            assert client_reply.status == runtime_env_agent_pb2.AGENT_RPC_STATUS_OK
            client_ctx = RuntimeEnvContext.deserialize(
                client_reply.serialized_runtime_env_context
            )
            assert client_ctx.fork_server_socket_path is None
            assert len(created) == 1

            # 3. raylet worker request hits _env_cache and resolves a per-env fork server.
            worker_req = runtime_env_agent_pb2.GetOrCreateRuntimeEnvRequest(
                serialized_runtime_env=env_str,
                job_id=b"01000000",
                source_process="raylet",
            )
            worker_reply = loop.run_until_complete(
                agent.GetOrCreateRuntimeEnv(worker_req)
            )
            assert worker_reply.status == runtime_env_agent_pb2.AGENT_RPC_STATUS_OK
            worker_ctx = RuntimeEnvContext.deserialize(
                worker_reply.serialized_runtime_env_context
            )
            assert worker_ctx.fork_server_socket_path is not None
            assert len(created) == 2
            per_env_srv = created[1]
            assert per_env_srv.is_alive() is True

            # 4. DeleteRuntimeEnvIfPossible from raylet stops the per-env fork server
            # even while raylet_eager_install still holds a reference in ReferenceTable.
            del_req = runtime_env_agent_pb2.DeleteRuntimeEnvIfPossibleRequest(
                serialized_runtime_env=env_str,
                source_process="raylet",
            )
            del_reply = loop.run_until_complete(
                agent.DeleteRuntimeEnvIfPossible(del_req)
            )
            assert del_reply.status == runtime_env_agent_pb2.AGENT_RPC_STATUS_OK
            assert per_env_srv.is_alive() is False
        finally:
            agent._fork_server_manager.shutdown()
    finally:
        asyncio.set_event_loop(None)
        loop.close()


def test_resolve_socket_fallbacks_cleanly_on_plugin_error_and_expired_deadline(
    monkeypatch, short_tmp_dir
):
    """Plugin errors and expired deadlines fall back to execvpe without leaking state."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        mgr, created = _make_manager(monkeypatch, short_tmp_dir)
        try:
            log = logging.getLogger("test_fallback")
            loop.run_until_complete(asyncio.sleep(0.05))

            # Expired deadline before server start must leave no leaked server or lock.
            env_slow = RuntimeEnv(_validate=False, preload_modules=["slow_mod"])
            sock = loop.run_until_complete(
                mgr.resolve_socket(
                    env_slow.serialize(),
                    env_slow,
                    RuntimeEnvContext(),
                    log,
                    setup_deadline=time.monotonic() - 1.0,
                )
            )
            assert sock is None
            assert mgr._servers == {}
            assert mgr._inflight == {}

            # Unexpected error in uris_parser must be caught and return None, not crash.
            monkeypatch.setattr(
                mgr, "_uris_parser", lambda _env: (_ for _ in ()).throw(ValueError("x"))
            )
            sock_err = loop.run_until_complete(
                mgr.resolve_socket(
                    env_slow.serialize(), env_slow, RuntimeEnvContext(), log
                )
            )
            assert sock_err is None
            assert len(created) == 1
        finally:
            mgr.shutdown()
    finally:
        asyncio.set_event_loop(None)
        loop.close()


def test_per_node_socket_and_log_isolation(monkeypatch, short_tmp_dir):
    """Two nodes sharing a session sockets dir get distinct default and per-env paths."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        monkeypatch.setenv("RAY_NODE_ID", "11223344aabbccdd")
        mgr_env, created_env = _make_manager(monkeypatch, short_tmp_dir, node_id=None)
        mgr_arg, created_arg = _make_manager(
            monkeypatch, short_tmp_dir, node_id="55667788eeff0011"
        )
        try:
            log = logging.getLogger("test_node_isolation")
            loop.run_until_complete(asyncio.sleep(0.05))
            assert os.path.basename(created_env[0].socket_path) == "fs_11223344_0"
            assert os.path.basename(created_arg[0].socket_path) == "fs_55667788_0"
            assert (
                os.path.basename(created_env[0].setup_log_path)
                == "fork_server_default_11223344.log"
            )
            assert (
                os.path.basename(created_arg[0].setup_log_path)
                == "fork_server_default_55667788.log"
            )

            env = RuntimeEnv(_validate=False, preload_modules=["json"])
            serialized = env.serialize()
            mgr_env.on_raylet_ref_added(serialized)
            mgr_arg.on_raylet_ref_added(serialized)
            sock_a = loop.run_until_complete(
                mgr_env.resolve_socket(serialized, env, RuntimeEnvContext(), log)
            )
            sock_b = loop.run_until_complete(
                mgr_arg.resolve_socket(serialized, env, RuntimeEnvContext(), log)
            )
            assert sock_a is not None and sock_b is not None
            assert sock_a != sock_b
        finally:
            mgr_env.shutdown()
            mgr_arg.shutdown()
    finally:
        asyncio.set_event_loop(None)
        loop.close()


def test_review_edge_cases_disable_pre_fork_keys_cwd_and_reaping(
    monkeypatch, short_tmp_dir
):
    """Covers disable flag, pre_fork_env_keys, deleted cwd respawn, and async reaping."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        disabled_mgr, disabled_created = _make_manager(
            monkeypatch, short_tmp_dir, disable_fork_server=True
        )
        assert disabled_mgr.enabled is False
        assert disabled_created == []

        def _factory(**kwargs):
            return _FakeForkServer(
                **kwargs,
                ready_delay_s=0.5 if kwargs["socket_path"].endswith("_0") else 0.0,
            )

        mgr, created = _make_manager(monkeypatch, short_tmp_dir, spawn_factory=_factory)
        try:
            log = logging.getLogger("test_review_edges")
            # Default socket check returns immediately without waiting while starting.
            assert (
                loop.run_until_complete(
                    mgr.resolve_socket(
                        "{}", RuntimeEnv(_validate=False), RuntimeEnvContext(), log
                    )
                )
                is None
            )

            env_vars = {
                "LD_LIBRARY_PATH": "/opt/lib:${LD_LIBRARY_PATH}",
                "PYTHONPATH": "/app",
                "PATH": "/custom/bin:${PATH}",
            }
            env = RuntimeEnv(
                _validate=False,
                preload_modules=["json"],
                env_vars=env_vars,
            )
            serialized = env.serialize()
            ctx = RuntimeEnvContext(command_prefix=["conda", "run"], env_vars=env_vars)
            mgr.on_raylet_ref_added(serialized)
            sock1 = loop.run_until_complete(
                mgr.resolve_socket(serialized, env, ctx, log)
            )
            assert sock1 is not None
            srv1 = created[-1]
            assert srv1.pre_fork_env_keys == ("LD_LIBRARY_PATH", "PATH", "PYTHONPATH")

            # Deleted cwd triggers respawn without recording a failure.
            srv1._valid_cwd = False
            sock2 = loop.run_until_complete(
                mgr.resolve_socket(serialized, env, ctx, log)
            )
            assert sock2 == sock1
            assert created[-1] is not srv1
            assert srv1.stopped is True
            assert mgr._failures == {}

            # Non-blocking stop tracks live reaping process until shutdown force-kills it.
            srv2 = created[-1]
            srv2._stop_immediately = False

            async def _remove_ref():
                mgr.on_raylet_ref_removed(serialized)

            loop.run_until_complete(_remove_ref())
            assert srv2.stopped is True
            assert srv2 in mgr._reaping
            assert mgr._live_server_count() >= 1
            mgr.shutdown()
            assert srv2.finish_stop_force == [True]
        finally:
            mgr.shutdown()
    finally:
        asyncio.set_event_loop(None)
        loop.close()


def test_per_env_failure_persists_across_zero_ref_expires_and_backs_off(
    monkeypatch, short_tmp_dir
):
    """Per-env failure state survives refcount 0, expires after TTL, and skips backoff on first crash or short timeout."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    mode = {"fail": True, "delay": 0.0}

    def _factory(**kwargs):
        if kwargs["socket_path"].endswith("_0"):
            return _FakeForkServer(**kwargs)
        return _FakeForkServer(
            **kwargs,
            ready_delay_s=mode["delay"],
            fail_ready=RuntimeError("boom") if mode["fail"] else None,
        )

    try:
        mgr, created = _make_manager(
            monkeypatch,
            short_tmp_dir,
            spawn_factory=_factory,
            max_restarts=3,
            backoff_base_s=0.15,
            ready_timeout_s=1.0,
            failure_ttl_s=0.25,
        )
        try:
            log = logging.getLogger("test_per_env_failures")
            env = RuntimeEnv(_validate=False, preload_modules=["bad_mod"])
            serialized = env.serialize()
            ctx = RuntimeEnvContext()

            # Startup failure persists across ref removal and triggers cooldown.
            mgr.on_raylet_ref_added(serialized)
            assert (
                loop.run_until_complete(mgr.resolve_socket(serialized, env, ctx, log))
                is None
            )
            mgr.on_raylet_ref_removed(serialized)
            fs_key = next(k for k in mgr._failures if k is not None)
            assert mgr._failures[fs_key].count == 1
            spawn_count = len(created)
            mgr.on_raylet_ref_added(serialized)
            assert (
                loop.run_until_complete(mgr.resolve_socket(serialized, env, ctx, log))
                is None
            )
            assert len(created) == spawn_count

            # After TTL expires, failure state clears.
            loop.run_until_complete(asyncio.sleep(0.28))
            mode["fail"] = False
            mode["delay"] = 0.2
            assert (
                loop.run_until_complete(
                    mgr.resolve_socket(
                        serialized,
                        env,
                        ctx,
                        log,
                        setup_deadline=time.monotonic() + 0.03,
                    )
                )
                is None
            )
            # Short-budget timeout increments count without putting callers in cooldown.
            assert mgr._failures[fs_key].count == 1
            assert mgr._failures[fs_key].backoff_until == 0.0

            mode["delay"] = 0.0
            sock = loop.run_until_complete(
                mgr.resolve_socket(serialized, env, ctx, log)
            )
            assert sock is not None
            srv = created[-1]

            # After running long enough to reset prior failure count, the first
            # unexpected post-ready crash respawns immediately, and the second backs off.
            srv.ready_at = time.monotonic() - 11.0
            srv.process.returncode = -11
            sock_respawn = loop.run_until_complete(
                mgr.resolve_socket(serialized, env, ctx, log)
            )
            assert sock_respawn == sock
            assert created[-1] is not srv
            created[-1].process.returncode = -11
            assert (
                loop.run_until_complete(mgr.resolve_socket(serialized, env, ctx, log))
                is None
            )

            # Post-ready crashes before the last ref drops still count as failures so
            # sequential short-lived workers enter backoff instead of resetting to 0.
            env2 = RuntimeEnv(_validate=False, preload_modules=["crash_on_drop"])
            ser2 = env2.serialize()
            for expected_count in (1, 2):
                mgr.on_raylet_ref_added(ser2)
                assert (
                    loop.run_until_complete(mgr.resolve_socket(ser2, env2, ctx, log))
                    is not None
                )
                fs_key2 = mgr._env_to_fs_key[ser2]
                created[-1].process.returncode = -11
                mgr.on_raylet_ref_removed(ser2)
                assert mgr._failures[fs_key2].count == expected_count
            spawn_count = len(created)
            mgr.on_raylet_ref_added(ser2)
            assert (
                loop.run_until_complete(mgr.resolve_socket(ser2, env2, ctx, log))
                is None
            )
            assert len(created) == spawn_count
        finally:
            mgr.shutdown()
    finally:
        asyncio.set_event_loop(None)
        loop.close()


def test_delete_runtime_env_stops_fork_server_when_ref_table_raises(
    monkeypatch, short_tmp_dir
):
    """DeleteRuntimeEnvIfPossible decrements fork server refs even if ReferenceTable raises."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        agent, created = _make_agent(monkeypatch, short_tmp_dir, port=12346)
        try:
            # Unexpected exception in GetOrCreateRuntimeEnv rolls back both refs.
            env_err = RuntimeEnv(_validate=False, preload_modules=["math"]).serialize()
            orig_resolve = agent._fork_server_manager.resolve_socket

            async def _boom(*_a, **_kw):
                raise RuntimeError("boom")

            agent._fork_server_manager.resolve_socket = _boom
            err_req = runtime_env_agent_pb2.GetOrCreateRuntimeEnvRequest(
                serialized_runtime_env=env_err,
                job_id=b"01000000",
                source_process="raylet",
            )
            with pytest.raises(RuntimeError, match="boom"):
                loop.run_until_complete(agent.GetOrCreateRuntimeEnv(err_req))
            assert agent._fork_server_manager._raylet_env_refs.get(env_err, 0) == 0
            assert agent._reference_table._runtime_env_reference.get(env_err, 0) == 0
            agent._fork_server_manager.resolve_socket = orig_resolve

            env_str = RuntimeEnv(_validate=False, preload_modules=["json"]).serialize()
            req = runtime_env_agent_pb2.GetOrCreateRuntimeEnvRequest(
                serialized_runtime_env=env_str,
                job_id=b"01000000",
                source_process="raylet",
            )
            loop.run_until_complete(agent.GetOrCreateRuntimeEnv(req))
            per_env_srv = created[-1]
            assert per_env_srv.is_alive() is True
            monkeypatch.setattr(
                agent._reference_table,
                "decrease_reference",
                lambda *_a, **_kw: (_ for _ in ()).throw(ValueError("missing ref")),
            )
            del_req = runtime_env_agent_pb2.DeleteRuntimeEnvIfPossibleRequest(
                serialized_runtime_env=env_str,
                source_process="raylet",
            )
            del_reply = loop.run_until_complete(
                agent.DeleteRuntimeEnvIfPossible(del_req)
            )
            assert del_reply.status == runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED
            assert per_env_srv.is_alive() is False
        finally:
            agent._fork_server_manager.shutdown()
    finally:
        asyncio.set_event_loop(None)
        loop.close()


def _run_in_new_loop(coro_fn):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro_fn(loop))
    finally:
        pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        asyncio.set_event_loop(None)
        loop.close()


def _round_trip_runtime_env(
    env_vars: Dict[str, str],
    *,
    preload_modules: Optional[List[str]] = None,
    command_prefix: Optional[List[str]] = None,
    py_executable: Optional[str] = None,
) -> Tuple[str, RuntimeEnv, RuntimeEnvContext]:
    """Serializes through RuntimeEnv (sorted keys) and RuntimeEnvContext."""
    fields: Dict[str, Any] = {"env_vars": env_vars}
    if preload_modules is not None:
        fields["preload_modules"] = preload_modules
    if py_executable is not None:
        fields["py_executable"] = py_executable
    serialized = RuntimeEnv(_validate=False, **fields).serialize()
    env = RuntimeEnv.deserialize(serialized)
    ctx = RuntimeEnvContext.deserialize(
        RuntimeEnvContext(
            command_prefix=command_prefix or [],
            env_vars=dict(env.env_vars()),
            py_executable=env.py_executable(),
        ).serialize()
    )
    return serialized, env, ctx


@pytest.mark.parametrize(
    "py_executable,command_prefix,expect_baked",
    [
        ("python3", None, True),
        ("'python3'", None, True),
        ("/usr/bin/python3", ["conda", "run"], True),
        ("/usr/bin/python3", None, False),
        ("'/usr/bin/python3'", None, False),
        ("./python3", None, False),
        ("bin/python3", None, False),
        ("", None, False),
        (None, None, False),
    ],
)
def test_build_spec_bakes_path_only_for_prefix_or_bare_py_executable(
    monkeypatch, short_tmp_dir, py_executable, command_prefix, expect_baked
):
    """PATH is baked pre-fork for command_prefix or bare py_executable (incl. quoted)."""
    monkeypatch.setenv("PATH", "/usr/bin")
    mgr, _ = _make_manager(monkeypatch, short_tmp_dir, max_active=0)
    try:
        log = logging.getLogger("test_bare_py_exec")
        _, env1, ctx1 = _round_trip_runtime_env(
            {"PATH": "/opt/py1/bin:${PATH}"},
            command_prefix=command_prefix,
            py_executable=py_executable,
        )
        _, env2, ctx2 = _round_trip_runtime_env(
            {"PATH": "/opt/py2/bin:${PATH}"},
            command_prefix=command_prefix,
            py_executable=py_executable,
        )
        key1, fs_ctx1, _, keys1 = mgr._build_spec(env1, ctx1, log)
        key2, _, _, keys2 = mgr._build_spec(env2, ctx2, log)
        if expect_baked:
            assert key1 != key2
            assert keys1 == ("PATH",) and keys2 == ("PATH",)
            assert fs_ctx1 is not None
            assert fs_ctx1.env_vars["PATH"] == "/opt/py1/bin:/usr/bin"
        else:
            assert key1 == key2
            assert "PATH" not in keys1
            if not py_executable:
                assert key1 is None
    finally:
        mgr.shutdown()


@pytest.mark.parametrize(
    "env_vars,preload_modules,command_prefix,py_executable,expected",
    [
        # Bypass cases (names preserved under RuntimeEnv sorted JSON serialization).
        ({"RAY_TAG": "${RAY_JOB_ID}"}, None, None, None, False),
        ({"RAY_TAG": "$RAY_JOB_ID"}, None, None, None, False),
        ({"A_FOO": "${RAY_JOB_ID}", "RAY_BAR": "${A_FOO}"}, None, None, None, False),
        (
            {"A_FOO": "${RAY_JOB_ID}", "RAY_JOB_ID": "fixed", "RAY_TAG": "${A_FOO}"},
            None,
            None,
            None,
            False,
        ),
        ({"RAY_BAR": "${RAY_JOB_ID}", "RAY_JOB_ID": "fixed"}, None, None, None, False),
        ({"RAY_JOB_ID": "${RAY_JOB_ID}-suffix"}, None, None, None, False),
        ({"PYTHONPATH": "/app/${RAY_JOB_ID}"}, ["json"], None, None, False),
        ({"PATH": "/opt/${RAY_JOB_ID}/bin"}, None, ["conda", "run"], None, False),
        ({"PATH": "/opt/${RAY_JOB_ID}/bin"}, None, None, "python3", False),
        # Allow cases (alphabetical keys preserve intended order after serialization).
        ({"MY_VAR": "${RAY_JOB_ID}"}, None, None, None, True),
        ({"RAY_JOB_ID": "literal", "RAY_TAG": "${RAY_JOB_ID}"}, None, None, None, True),
        (
            {"A_FOO": "clean", "RAY_JOB_ID": "${A_FOO}", "RAY_TAG": "${RAY_JOB_ID}"},
            None,
            None,
            None,
            True,
        ),
        ({"RAY_BAR": "${Z_FOO}", "Z_FOO": "${RAY_JOB_ID}"}, None, None, None, True),
        ({"RAY_BAR": "${RAY_JOB_ID_EXTRA}"}, None, None, None, True),
        ({"PYTHONPATH": "/app/${RAY_JOB_ID}"}, None, None, None, True),
        ({"PATH": "/opt/${RAY_JOB_ID}/bin"}, None, None, None, True),
        ({"RAY_BAR": "${RAY_RAYLET_PID}"}, None, None, None, True),
        ({"GRPC_POLL_STRATEGY": "epoll1"}, None, None, None, True),
    ],
)
def test_worker_only_env_var_eligibility(
    monkeypatch,
    short_tmp_dir,
    env_vars,
    preload_modules,
    command_prefix,
    py_executable,
    expected,
):
    """Pre-fork refs to worker-only vars bypass; post-fork and earlier overrides stay eligible."""
    monkeypatch.setenv("RAY_RAYLET_PID", "12345")
    mgr, _ = _make_manager(monkeypatch, short_tmp_dir, max_active=0)
    try:
        _, env, ctx = _round_trip_runtime_env(
            env_vars,
            preload_modules=preload_modules,
            command_prefix=command_prefix,
            py_executable=py_executable,
        )
        assert mgr._should_use_fork_server(env, ctx) is expected
    finally:
        mgr.shutdown()


def test_worker_only_env_var_bypass_logs_once_and_preserves_values(
    monkeypatch, short_tmp_dir, caplog
):
    """Worker-only bypass logs key names once without values; RAY_RAYLET_PID stays reusable."""
    monkeypatch.setenv("RAY_RAYLET_PID", "12345")

    async def _body(_loop):
        mgr, created = _make_manager(monkeypatch, short_tmp_dir)
        try:
            await asyncio.sleep(0.05)
            log = logging.getLogger("test_worker_only_e2e")
            ser, env, ctx = _round_trip_runtime_env(
                {"RAY_TAG": "secret_tok_${RAY_JOB_ID}"}
            )
            mgr.on_raylet_ref_added(ser)
            with caplog.at_level(logging.INFO, logger=log.name):
                assert await mgr.resolve_socket(ser, env, ctx, log) is None
                assert await mgr.resolve_socket(ser, env, ctx, log) is None
            assert len(created) == 1
            msgs = [
                r.message
                for r in caplog.records
                if "worker-only environment variables" in r.message
            ]
            assert len(msgs) == 1
            assert "RAY_TAG" in msgs[0]
            assert "secret_tok_" not in msgs[0]

            # Post-fork ref reuses fs_0; agent-shared RAY_RAYLET_PID expands cleanly.
            ser_ok, env_ok, ctx_ok = _round_trip_runtime_env(
                {"MY_VAR": "${RAY_JOB_ID}"}
            )
            assert await mgr.resolve_socket(ser_ok, env_ok, ctx_ok, log) == (
                created[0].socket_path
            )
            ser_pid, env_pid, ctx_pid = _round_trip_runtime_env(
                {"RAY_BAR": "${RAY_RAYLET_PID}"}
            )
            mgr.on_raylet_ref_added(ser_pid)
            assert await mgr.resolve_socket(ser_pid, env_pid, ctx_pid, log) is not None
            assert created[1].context is not None
            assert created[1].context.env_vars["RAY_BAR"] == "12345"
        finally:
            mgr.shutdown()

    _run_in_new_loop(_body)


def test_clean_stop_healthy_uptime_reset_and_boundaries(monkeypatch, short_tmp_dir):
    """Clean stop after healthy uptime clears failures; short and dead stops keep/increment."""

    async def _body(_loop):
        mgr, created = _make_manager(
            monkeypatch, short_tmp_dir, healthy_uptime_s=10.0, max_restarts=5
        )
        try:
            log = logging.getLogger("test_clean_stop_uptime")
            env = RuntimeEnv(_validate=False, preload_modules=["json"])
            ser = env.serialize()
            ctx = RuntimeEnvContext()

            async def _start() -> _FakeForkServer:
                mgr.on_raylet_ref_added(ser)
                assert await mgr.resolve_socket(ser, env, ctx, log) is not None
                return created[-1]

            (await _start()).process.returncode = -11
            fs_key = mgr._env_to_fs_key[ser]
            mgr.on_raylet_ref_removed(ser)
            assert fs_key is not None and mgr._failures[fs_key].count == 1

            healthy = await _start()
            healthy.ready_at = time.monotonic() - 11.0
            mgr.on_raylet_ref_removed(ser)
            assert healthy.stopped is True and fs_key not in mgr._failures

            (await _start()).process.returncode = -11
            mgr.on_raylet_ref_removed(ser)
            short = await _start()
            short.ready_at = time.monotonic() - 1.0
            mgr.on_raylet_ref_removed(ser)
            assert short.stopped is True and mgr._failures[fs_key].count == 1

            (await _start()).process.returncode = -9
            mgr.on_raylet_ref_removed(ser)
            assert mgr._failures[fs_key].count == 2
        finally:
            mgr.shutdown()

    _run_in_new_loop(_body)


def test_main_app_runner_shutdown_runs_before_reap_cancellation(
    monkeypatch, short_tmp_dir
):
    """main.py registers on_shutdown so AppRunner shuts down servers before task cancel."""
    events: List[str] = []

    def _run_case(loop: asyncio.AbstractEventLoop) -> None:
        mgr, created = _make_manager(
            monkeypatch,
            short_tmp_dir,
            spawn_factory=lambda **kw: _FakeForkServer(**kw, stop_immediately=False),
        )
        orig_shutdown = mgr.shutdown
        monkeypatch.setattr(
            mgr, "shutdown", lambda: (events.append("shutdown"), orig_shutdown())[1]
        )
        fake_agent_mod: Any = ModuleType("runtime_env_agent")
        fake_agent_mod.RuntimeEnvAgent = lambda **_kw: SimpleNamespace(
            _fork_server_manager=mgr, _logger=logging.getLogger("test_main_shutdown")
        )

        def _fake_run_app(app, *, sock=None, loop=None, **_kw):
            if sock is not None:
                sock.close()
            assert loop is not None

            async def _exercise():
                runner = web.AppRunner(app, handle_signals=False)
                await runner.setup()
                env = RuntimeEnv(_validate=False, preload_modules=["json"])
                ser = env.serialize()
                mgr.on_raylet_ref_added(ser)
                assert (
                    await mgr.resolve_socket(
                        ser, env, RuntimeEnvContext(), logging.getLogger("test_main")
                    )
                    is not None
                )
                srv = created[-1]
                mgr.on_raylet_ref_removed(ser)
                reap_task = mgr._reaping[cast(Any, srv)]
                reap_task.add_done_callback(
                    lambda _t: events.append(f"reap_done:{mgr._shutting_down}")
                )
                await asyncio.sleep(0)
                await runner.cleanup()
                assert mgr._shutting_down is True
                assert srv.finish_stop_force == [True]
                if not reap_task.done():
                    reap_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await reap_task
                assert events == ["shutdown", "reap_done:True"]
                orig_shutdown()
                assert srv.finish_stop_force == [True]

            loop.run_until_complete(_exercise())

        monkeypatch.setattr(sys, "path", list(sys.path))
        monkeypatch.setitem(sys.modules, "runtime_env_agent", fake_agent_mod)
        for target, value in (
            ("ray._common.utils.get_or_create_event_loop", lambda: loop),
            (
                "ray._private.logging_utils.redirect_stdout_stderr_if_needed",
                lambda *_a, **_kw: None,
            ),
            (
                "ray._private.process_watcher.create_check_raylet_task",
                lambda *_a, **_kw: None,
            ),
            ("ray._raylet.GcsClient", lambda **_kw: SimpleNamespace()),
            ("ray._raylet.setproctitle", lambda *_a, **_kw: None),
            ("ray._raylet.persist_port", lambda *_a, **_kw: None),
        ):
            monkeypatch.setattr(target, value)
        monkeypatch.setattr(web, "run_app", _fake_run_app)
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "main.py",
                "--node-id=deadbeef",
                "--node-ip-address=127.0.0.1",
                "--runtime-env-agent-port=0",
                f"--session-dir={short_tmp_dir / 'session'}",
                "--gcs-address=127.0.0.1:6379",
                "--cluster-id-hex=01",
                f"--runtime-env-dir={short_tmp_dir / 'runtime_resources'}",
                "--logging-rotate-bytes=1024",
                "--logging-rotate-backup-count=1",
                f"--log-dir={short_tmp_dir / 'logs'}",
                f"--temp-dir={short_tmp_dir / 'tmp'}",
                "--disable-worker-fork-server",
            ],
        )
        try:
            runpy.run_path(
                str(Path(fork_server_manager_mod.__file__).with_name("main.py")),
                run_name="__main__",
            )
        finally:
            orig_shutdown()

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        _run_case(loop)
    finally:
        pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        asyncio.set_event_loop(None)
        loop.close()

    disabled_mgr, _ = _make_manager(
        monkeypatch, short_tmp_dir, disable_fork_server=True
    )
    disabled_mgr.shutdown()
    assert disabled_mgr._shutting_down is True


def test_default_server_missing_socket_stops_old_and_respawns(
    monkeypatch, short_tmp_dir
):
    """Alive fs_0 with a missing socket is stopped and replaced by the supervisor."""

    async def _body(_loop):
        mgr, created = _make_manager(
            monkeypatch, short_tmp_dir, monitor_interval_s=0.01, backoff_base_s=0.01
        )
        try:
            deadline = time.monotonic() + 2.0
            while created[0].ready_at is None and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            srv1 = created[0]
            assert os.path.exists(srv1.socket_path)
            os.unlink(srv1.socket_path)
            deadline = time.monotonic() + 2.0
            while (
                len(created) < 2 or created[1].ready_at is None
            ) and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            assert srv1.stopped is True and srv1.stop_calls == 1
            assert len(created) == 2
            assert mgr._default_server is created[1]
            assert os.path.exists(created[1].socket_path)
        finally:
            mgr.shutdown()

    _run_in_new_loop(_body)


def test_disabled_manager_ref_tracking_is_noop(monkeypatch, short_tmp_dir):
    """Disabled manager ignores raylet ref add/remove without writing _raylet_env_refs."""
    mgr, created = _make_manager(monkeypatch, short_tmp_dir, disable_fork_server=True)
    assert mgr.enabled is False and created == []
    env_str = '{"env_vars": {"A": "1"}}'
    mgr.on_raylet_ref_added(env_str)
    assert mgr._raylet_env_refs == {}
    mgr.on_raylet_ref_removed(env_str)
    assert mgr._raylet_env_refs == {}


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
