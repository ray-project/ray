"""Manages per-environment Python worker fork server lifecycles for RuntimeEnvAgent."""

import asyncio
import atexit
import base64
import hashlib
import json
import logging
import os
import re
import shlex
import sys
import time
from collections import defaultdict
from contextlib import suppress
from dataclasses import dataclass
from typing import Callable, Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

from ray._common.utils import get_or_create_event_loop
from ray._private.ray_constants import env_bool
from ray._private.runtime_env.context import RuntimeEnvContext
from ray._private.runtime_env.plugin import RuntimeEnvPlugin
from ray._private.runtime_env.uri_cache import URICache
from ray._private.workers.fork_server import (
    _AGENT_SCRUBBED_ENV_VARS,
    ForkServerProcess,
)
from ray.runtime_env import RuntimeEnv

# Maximum UTF-8 byte length of a NUL-terminated Linux AF_UNIX sun_path (108 - 1),
# matching ray._private.utils.validate_socket_filepath and worker_pool.cc.
_MAX_UNIX_SOCKET_PATH_BYTES = 107

_FORK_SERVER_ALLOWED_RUNTIME_ENV_KEYS: FrozenSet[str] = frozenset(
    {
        "env_vars",
        "config",
        "preload_modules",
        "working_dir",
        "excludes",
        "py_modules",
        "pip",
        "uv",
        "conda",
        "py_executable",
        "worker_process_setup_hook",
    }
)

_EXEC_BOUND_ENV_VAR_PREFIXES: Tuple[str, ...] = (
    "LD_",
    "MALLOC_",
    "TCMALLOC_",
    "PYTHON",
    "RAY_",
    "OMP_",
    "GOMP_",
    "KMP_",
    "MKL_",
    "OPENBLAS_",
)

_NON_EXEC_BOUND_ENV_VARS: FrozenSet[str] = frozenset(
    {
        "PYTHONPATH",
        "OMP_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
        "MKL_NUM_THREADS",
        # Per-actor Ray Serve context vars (python/ray/serve/_private/constants.py);
        # keep them post-fork so deployment actors share a fork server.
        "RAY_SERVE_INTERNAL_DEPLOYMENT_APP_NAME",
        "RAY_SERVE_INTERNAL_DEPLOYMENT_NAME",
        "RAY_SERVE_INTERNAL_DEPLOYMENT_ACTOR_NAME",
        "RAY_SERVE_INTERNAL_DEPLOYMENT_CODE_VERSION",
    }
)

_EXEC_BOUND_ENV_VARS_EXACT: FrozenSet[str] = frozenset(
    {
        "GLIBC_TUNABLES",
        "JE_MALLOC_CONF",
        "JE_ARROW_MALLOC_CONF",
        "_RJEM_MALLOC_CONF",
        "ASAN_OPTIONS",
        "TSAN_OPTIONS",
        "UBSAN_OPTIONS",
        "LSAN_OPTIONS",
        "MSAN_OPTIONS",
        "GRPC_POLL_STRATEGY",
        "GRPC_VERBOSITY",
        "GRPC_TRACE",
    }
)

_ENV_VAR_REF_RE = re.compile(
    r"\$(?:\{([A-Za-z_][A-Za-z0-9_]*)\}|([A-Za-z_][A-Za-z0-9_]*))"
)

# Env vars injected for Python workers in src/ray/raylet/worker_pool.cc
# (BuildProcessCommandArgs) that are absent from or may differ in
# RuntimeEnvAgent. RAY_RAYLET_PID is omitted because AgentManager::StartAgent
# passes the same raylet PID to the agent and ForkServerProcess does not scrub it.
_WORKER_ONLY_ENV_VARS: FrozenSet[str] = frozenset(
    {
        "RAY_JOB_ID",
        "RAY_num_grpc_internal_threads",
        "SPT_NOENV",
        "GRPC_ENABLE_FORK_SUPPORT",
        "GRPC_POLL_STRATEGY",
        "RAY_start_python_gc_manager_thread",
    }
)


def _needs_pre_fork_path(context: RuntimeEnvContext) -> bool:
    """Returns True if `PATH` affects pre-fork command or interpreter resolution."""
    return bool(context.command_prefix) or os.sep not in (
        context.py_executable or sys.executable
    )


def _select_pre_fork_env_keys(
    expanded_env_vars: Dict[str, str],
    preload_modules: Sequence[str],
    context: RuntimeEnvContext,
) -> Tuple[str, ...]:
    """Returns sorted expanded env var keys that must be baked before fork()."""
    keys = {k for k in expanded_env_vars if is_exec_bound_env_var(k)}
    # Bake user PYTHONPATH pre-fork when preload_modules is set so pre-fork
    # imports can resolve it and post-fork setup does not re-append cluster dirs.
    if preload_modules and "PYTHONPATH" in expanded_env_vars:
        keys.add("PYTHONPATH")
    # Bake PATH pre-fork when command_prefix runs or py_executable is a bare
    # command so activated bin dirs or user PATH resolve the right executable.
    if _needs_pre_fork_path(context) and "PATH" in expanded_env_vars:
        keys.add("PATH")
    return tuple(sorted(keys))


def is_exec_bound_env_var(key: str) -> bool:
    """Returns True if `key` must be set before execve() to take effect.

    Args:
        key: Environment variable name to classify.

    Returns:
        True if `key` must be set before execve(), False otherwise.
    """
    if key in _NON_EXEC_BOUND_ENV_VARS:
        return False
    return (
        key.startswith(_EXEC_BOUND_ENV_VAR_PREFIXES)
        or key in _EXEC_BOUND_ENV_VARS_EXACT
    )


def _expand_env_vars_snapshot(
    env_vars: Dict[str, str],
    overrides: Optional[Dict[str, str]] = None,
) -> Dict[str, str]:
    """Expands `env_vars` against agent `os.environ` without mutating process state.

    Args:
        env_vars: Mapping of environment variable names to raw string values.
        overrides: Optional initial values overriding `os.environ` before expansion.

    Returns:
        Dict of string env vars with `$VAR` / `${VAR}` references expanded.
    """
    if not env_vars:
        return {}
    merged = {k: v for k, v in os.environ.items() if k not in _AGENT_SCRUBBED_ENV_VARS}
    if overrides:
        merged.update(overrides)
    resolved: Dict[str, str] = {}
    for key, value in env_vars.items():
        if not isinstance(value, str):
            continue

        def _replace_match(match: re.Match) -> str:
            braced, bare = match.group(1), match.group(2)
            name = braced or bare
            if name in merged:
                return merged[name]
            if braced is not None and re.fullmatch(r"[A-Z0-9_]+", braced):
                return ""
            return match.group(0)

        out = _ENV_VAR_REF_RE.sub(_replace_match, value)
        merged[key] = out
        resolved[key] = out
    return resolved


@dataclass
class _FailureState:
    count: int
    backoff_until: float = 0.0
    expires_at: float = float("inf")


class ForkServerManager:
    """Manages default and per-runtime_env ForkServerProcess instances on Linux."""

    _DEFAULT_MONITOR_INTERVAL_S = 0.5
    _DEFAULT_RESPAWN_BACKOFF_BASE_S = 0.5
    _DEFAULT_RESPAWN_BACKOFF_MAX_S = 30.0
    _DEFAULT_HEALTHY_UPTIME_S = 10.0
    _DEFAULT_MAX_RESTARTS = 5
    _DEFAULT_READY_TIMEOUT_S = 120.0
    _DEFAULT_FAILURE_TTL_S = 300.0
    _MAX_TRACKED_FAILURES = 1024

    def __init__(
        self,
        *,
        sockets_dir: str,
        logs_dir: Optional[str],
        logger: logging.Logger,
        uris_parser: Callable[[RuntimeEnv], List[Tuple[str, str]]],
        pypath_plugins: Sequence[RuntimeEnvPlugin],
        custom_plugin_names: FrozenSet[str],
        env_cache_contains: Callable[[str], bool],
        workers_cgroup_path: str = "",
        disable_fork_server: bool = False,
        worker_stdout_fd: Optional[int] = None,
        worker_stderr_fd: Optional[int] = None,
        node_id: Optional[str] = None,
        monitor_interval_s: Optional[float] = None,
        respawn_backoff_base_s: Optional[float] = None,
        respawn_backoff_max_s: Optional[float] = None,
        healthy_uptime_s: Optional[float] = None,
        max_restarts: Optional[int] = None,
        ready_timeout_s: Optional[float] = None,
        failure_ttl_s: Optional[float] = None,
    ):
        """Initializes the manager and launches the default fork server when enabled.

        Args:
            sockets_dir: Directory where AF_UNIX fork server sockets are placed.
            logs_dir: Directory for fork server startup logs, or None to discard them.
            logger: Logger used for lifecycle and fallback diagnostics.
            uris_parser: Callback returning `(uri, plugin_name)` pairs for a RuntimeEnv.
            pypath_plugins: Plugins whose context modifies `PYTHONPATH` (e.g., working_dir).
            custom_plugin_names: Names of user-registered plugins that bypass forking.
            env_cache_contains: Callback reporting whether a serialized env is cached.
            workers_cgroup_path: Node `user/workers` cgroup v2 path, or empty string.
            disable_fork_server: If True, disables fork servers regardless of env flags.
            worker_stdout_fd: Optional pre-PipeLogger stdout FD passed to forked workers.
            worker_stderr_fd: Optional pre-PipeLogger stderr FD passed to forked workers.
            node_id: Hex node ID used to scope socket and log names; defaults to
                `RAY_NODE_ID` when None.
            monitor_interval_s: Poll interval for supervising the default server.
            respawn_backoff_base_s: Initial exponential backoff delay after failures.
            respawn_backoff_max_s: Maximum exponential backoff delay between retries.
            healthy_uptime_s: Uptime after readiness required to clear failure counts.
            max_restarts: Consecutive failure limit before disabling respawns.
            ready_timeout_s: Maximum time to wait for a new server to become ready.
            failure_ttl_s: Expiry window for tracked per-env failure state.
        """
        self._sockets_dir = sockets_dir
        self._logs_dir = logs_dir or None
        self._logger = logger
        self._uris_parser = uris_parser
        self._pypath_plugins = tuple(pypath_plugins)
        self._custom_plugin_names = custom_plugin_names
        self._env_cache_contains = env_cache_contains
        self._workers_cgroup_path = workers_cgroup_path
        self._worker_stdout_fd = worker_stdout_fd
        self._worker_stderr_fd = worker_stderr_fd
        raw_node_id = os.environ.get("RAY_NODE_ID", "") if node_id is None else node_id
        self._node_id_prefix = raw_node_id[:8]

        self.enabled = (
            not disable_fork_server
            and sys.platform.startswith("linux")
            and env_bool("RAY_enable_worker_fork_server", False)
        )
        self._shutting_down = False
        self._socket_path_len_warned = False
        self._default_server: Optional[ForkServerProcess] = None
        self._default_monitor_task: Optional[asyncio.Task] = None
        self._servers: Dict[str, ForkServerProcess] = {}
        self._reaping: Dict[ForkServerProcess, asyncio.Task] = {}
        self._inflight: Dict[str, asyncio.Event] = {}
        self._failures: Dict[Optional[str], _FailureState] = {}
        self._cap_warn_at = 0.0
        self._raylet_env_refs: Dict[str, int] = defaultdict(int)
        # Maps serialized_env -> per-env fs_key, or None when mapped to default fs_0.
        self._env_to_fs_key: Dict[str, Optional[str]] = {}
        self._fs_key_to_uris: Dict[str, Set[str]] = {}
        self._bypass_logged: Set[str] = set()

        self._max_active_servers = max(
            0, int(os.environ.get("RAY_max_active_fork_servers", "32"))
        )
        self._monitor_interval_s = max(
            0.01,
            self._DEFAULT_MONITOR_INTERVAL_S
            if monitor_interval_s is None
            else monitor_interval_s,
        )
        self._respawn_backoff_base_s = max(
            0.0,
            self._DEFAULT_RESPAWN_BACKOFF_BASE_S
            if respawn_backoff_base_s is None
            else respawn_backoff_base_s,
        )
        self._respawn_backoff_max_s = max(
            self._respawn_backoff_base_s,
            self._DEFAULT_RESPAWN_BACKOFF_MAX_S
            if respawn_backoff_max_s is None
            else respawn_backoff_max_s,
        )
        self._healthy_uptime_s = max(
            0.0,
            self._DEFAULT_HEALTHY_UPTIME_S
            if healthy_uptime_s is None
            else healthy_uptime_s,
        )
        self._max_restarts = max(
            0,
            self._DEFAULT_MAX_RESTARTS if max_restarts is None else max_restarts,
        )
        self._ready_timeout_s = max(
            0.0,
            self._DEFAULT_READY_TIMEOUT_S
            if ready_timeout_s is None
            else ready_timeout_s,
        )
        self._failure_ttl_s = max(
            0.0,
            self._DEFAULT_FAILURE_TTL_S if failure_ttl_s is None else failure_ttl_s,
        )

        if self.enabled:
            atexit.register(self.shutdown)
            if self._max_active_servers <= 0:
                self._logger.warning(
                    "Worker fork server is enabled, but max_active_fork_servers is %d; "
                    "no fork servers will be started and workers will spawn directly.",
                    self._max_active_servers,
                )
            elif self._socket_path(None) is not None:
                loop = get_or_create_event_loop()
                # Launch fs_0 non-blockingly and supervise readiness asynchronously so
                # slow preloads never stall RuntimeEnvAgent HTTP startup.
                if self._start_server(None) is None:
                    self._record_failure(None)
                self._default_monitor_task = loop.create_task(
                    self._supervise_default_server()
                )

    def wrap_uri_cache(self, uri_cache: URICache) -> None:
        """Hooks `uri_cache` deletion to stop fork servers before their URIs are deleted.

        Args:
            uri_cache: URI cache whose delete callback should be wrapped.
        """
        if not self.enabled:
            return
        orig_delete_fn = uri_cache._delete_fn

        def _wrapped_delete(uri: str, logger: logging.Logger) -> float:
            self._evict_servers_using_uri(uri, logger)
            return orig_delete_fn(uri, logger)

        uri_cache._delete_fn = _wrapped_delete

    def on_raylet_ref_added(self, serialized_env: str) -> None:
        """Records an active raylet worker reference.

        Args:
            serialized_env: JSON-serialized runtime env held by the raylet worker.
        """
        if not self.enabled:
            return
        self._raylet_env_refs[serialized_env] += 1

    def on_raylet_ref_removed(self, serialized_env: str) -> None:
        """Decrements a raylet worker reference and stops unused fork servers.

        Args:
            serialized_env: JSON-serialized runtime env released by the raylet worker.
        """
        if not self.enabled:
            return
        cur = self._raylet_env_refs.get(serialized_env, 0)
        if cur <= 0:
            return
        if cur > 1:
            self._raylet_env_refs[serialized_env] = cur - 1
            return
        del self._raylet_env_refs[serialized_env]
        fs_key = (
            self._env_to_fs_key.get(serialized_env)
            if self._env_cache_contains(serialized_env)
            else self._env_to_fs_key.pop(serialized_env, None)
        )
        if fs_key is None:
            return
        self._stop_if_unused(fs_key)

    def on_env_cache_evicted(self, serialized_env: str) -> None:
        """Cleans up auxiliary metadata when an env is removed from RuntimeEnvAgent cache.

        Args:
            serialized_env: JSON-serialized runtime env evicted from the agent cache.
        """
        self._bypass_logged.discard(serialized_env)
        if self._raylet_env_refs.get(serialized_env, 0) <= 0:
            self._env_to_fs_key.pop(serialized_env, None)

    def _clamped_ready_timeout_s(self, setup_deadline: Optional[float]) -> float:
        """Returns remaining readiness budget clamped by `_ready_timeout_s`.

        Args:
            setup_deadline: Optional monotonic deadline for runtime env setup.

        Returns:
            Timeout in seconds (may be non-positive if the deadline has passed).
        """
        if setup_deadline is None:
            return self._ready_timeout_s
        return min(self._ready_timeout_s, setup_deadline - time.monotonic())

    def _pop_server(
        self, fs_key: str, expected: Optional[ForkServerProcess] = None
    ) -> Optional[ForkServerProcess]:
        """Removes and returns the tracked server and URI mapping for `fs_key`.

        Args:
            fs_key: Canonical per-env fork server key.
            expected: If provided, only removes the entry when it matches this instance.

        Returns:
            Removed `ForkServerProcess`, or None if absent or mismatched.
        """
        if expected is not None and self._servers.get(fs_key) is not expected:
            return None
        self._fs_key_to_uris.pop(fs_key, None)
        return self._servers.pop(fs_key, None)

    async def _reap_server(self, server: ForkServerProcess) -> None:
        """Polls a stopping fork server until exit, escalating to SIGKILL after 1 s.

        Args:
            server: Fork server already sent SIGTERM via `begin_stop()`.
        """
        try:
            for escalate in (True, False):
                deadline = time.monotonic() + 1.0
                while server.process.poll() is None and time.monotonic() < deadline:
                    await asyncio.sleep(0.02)
                if server.process.poll() is not None:
                    return
                if escalate:
                    server.force_kill()
            self._logger.warning(
                "ForkServer pid=%s did not exit after SIGKILL",
                server.process.pid,
            )
        finally:
            self._reaping.pop(server, None)

    def _schedule_stop(self, server: Optional[ForkServerProcess]) -> None:
        """Begins stopping `server` and tracks asynchronous reaping when a loop is running.

        Args:
            server: Fork server to stop, or None (no-op).
        """
        if server is None:
            return
        still_running = server.begin_stop()
        if not still_running or server in self._reaping:
            return
        if not self._shutting_down:
            with suppress(RuntimeError):
                loop = asyncio.get_running_loop()
                self._reaping[server] = loop.create_task(self._reap_server(server))
                return
        server.finish_stop(force=self._shutting_down)

    def _should_use_fork_server(
        self,
        runtime_env: RuntimeEnv,
        context: RuntimeEnvContext,
        logger: Optional[logging.Logger] = None,
    ) -> bool:
        """Returns True if `runtime_env` and `context` are eligible for forking.

        Args:
            runtime_env: Parsed runtime env specification.
            context: Prepared runtime env launch context.
            logger: Optional logger for one-time bypass messages.

        Returns:
            True if the launch can use a fork server, False to fall back to exec.
        """
        if not self.enabled or context.override_worker_entrypoint:
            return False
        env_keys = set(runtime_env.keys()) - RuntimeEnv.extensions_fields
        if not (env_keys <= _FORK_SERVER_ALLOWED_RUNTIME_ENV_KEYS):
            return False
        if self._custom_plugin_names and (env_keys & self._custom_plugin_names):
            return False
        user_py_exec = runtime_env.get("py_executable")
        if isinstance(user_py_exec, str) and user_py_exec.strip():
            try:
                is_multi_arg = len(shlex.split(user_py_exec)) != 1
            except ValueError:
                is_multi_arg = True
            if is_multi_arg:
                if logger is not None:
                    logger.info(
                        "Bypassing worker fork server because runtime_env "
                        "py_executable %r is a multi-argument wrapper command.",
                        user_py_exec,
                    )
                return False
        if context.env_vars:
            # Probe expansion with NUL sentinels (invalid in POSIX env values) without
            # exposing sentinels to _build_spec().
            probed_vars = _expand_env_vars_snapshot(
                context.env_vars,
                overrides=dict.fromkeys(_WORKER_ONLY_ENV_VARS, "\0"),
            )
            tainted_keys = [
                key
                for key in _select_pre_fork_env_keys(
                    probed_vars, list(runtime_env.preload_modules() or []), context
                )
                if "\0" in probed_vars[key]
            ]
            if tainted_keys:
                if logger is not None:
                    logger.info(
                        "Bypassing worker fork server because pre-fork env_vars (%s) "
                        "reference worker-only environment variables.",
                        ", ".join(tainted_keys),
                    )
                return False
        return True

    def _build_spec(
        self,
        runtime_env: RuntimeEnv,
        context: RuntimeEnvContext,
        logger: logging.Logger,
    ) -> Tuple[Optional[str], Optional[RuntimeEnvContext], Set[str], Tuple[str, ...]]:
        """Builds the fork server key, context, URIs, and pre-fork env keys.

        Args:
            runtime_env: Parsed runtime env specification.
            context: Prepared runtime env launch context.
            logger: Logger passed to `pypath_plugins` when collecting `PYTHONPATH`.

        Returns:
            Tuple of `(fs_key, fs_context, uris, pre_fork_env_keys)`, with `None` key
            and context when the default fork server can be reused.
        """
        uris_list = sorted({uri for uri, _ in self._uris_parser(runtime_env)})
        pypath_ctx = RuntimeEnvContext()
        for plugin in self._pypath_plugins:
            if plugin.name in runtime_env and runtime_env[plugin.name] is not None:
                plugin_uris = plugin.get_uris(runtime_env)
                if plugin_uris:
                    plugin.modify_context(plugin_uris, runtime_env, pypath_ctx, logger)

        expanded_ctx_vars = _expand_env_vars_snapshot(context.env_vars)
        preload_modules = list(runtime_env.preload_modules() or [])
        sorted_pre_fork_keys = _select_pre_fork_env_keys(
            expanded_ctx_vars, preload_modules, context
        )
        fs_env_vars = {
            **pypath_ctx.env_vars,
            **{k: expanded_ctx_vars[k] for k in sorted_pre_fork_keys},
        }

        py_exec = context.py_executable or sys.executable
        if (
            not uris_list
            and py_exec == sys.executable
            and not context.command_prefix
            and not fs_env_vars
            and not preload_modules
        ):
            return None, None, set(), ()

        fs_key = json.dumps(
            {
                "uris": uris_list,
                "py_executable": py_exec,
                "command_prefix": list(context.command_prefix),
                "env_vars": fs_env_vars,
                "pre_fork_env_keys": list(sorted_pre_fork_keys),
                "preload_modules": preload_modules,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        fs_context = RuntimeEnvContext(
            command_prefix=list(context.command_prefix),
            env_vars=fs_env_vars,
            py_executable=py_exec,
            override_worker_entrypoint=context.override_worker_entrypoint,
        )
        return fs_key, fs_context, set(uris_list), sorted_pre_fork_keys

    def _socket_name(self, fs_key: Optional[str]) -> str:
        """Returns the node-scoped socket filename for `fs_key` (or default when None).

        Args:
            fs_key: Canonical per-env key, or None for the default fork server.

        Returns:
            Socket basename scoped by node ID prefix.
        """
        if fs_key is None:
            return f"fs_{self._node_id_prefix}_0" if self._node_id_prefix else "fs_0"
        key_input = (
            f"{self._node_id_prefix}:{fs_key}" if self._node_id_prefix else fs_key
        )
        digest = hashlib.sha256(key_input.encode("utf-8")).digest()
        tag = base64.urlsafe_b64encode(digest).decode("ascii")[:9]
        return f"fs_{tag}"

    def _socket_path(
        self, fs_key: Optional[str], logger: Optional[logging.Logger] = None
    ) -> Optional[str]:
        """Returns the full AF_UNIX socket path, or None if it exceeds the OS limit.

        Args:
            fs_key: Canonical per-env key, or None for the default fork server.
            logger: Optional logger used to warn once when the path is too long.

        Returns:
            Full socket path string, or None when it exceeds `_MAX_UNIX_SOCKET_PATH_BYTES`.
        """
        sock_path = os.path.join(self._sockets_dir, self._socket_name(fs_key))
        sock_len = len(sock_path.encode("utf-8"))
        if sock_len > _MAX_UNIX_SOCKET_PATH_BYTES:
            if not self._socket_path_len_warned:
                self._socket_path_len_warned = True
                (logger or self._logger).warning(
                    "Fork server AF_UNIX socket path %r (%d bytes) exceeds the %d-byte "
                    "limit; bypassing fork server (use a shorter --temp-dir).",
                    sock_path,
                    sock_len,
                    _MAX_UNIX_SOCKET_PATH_BYTES,
                )
            return None
        return sock_path

    def _has_active_refs(self, fs_key: str) -> bool:
        """Returns True if any serialized env mapped to `fs_key` has a live raylet ref.

        Args:
            fs_key: Canonical per-env fork server key.

        Returns:
            True if at least one active raylet reference maps to `fs_key`.
        """
        return any(
            count > 0 and self._env_to_fs_key.get(env_str) == fs_key
            for env_str, count in self._raylet_env_refs.items()
        )

    def _prune_expired_failures(self, now: float) -> None:
        """Removes expired per-env failure entries, keeping the default `None` key.

        Args:
            now: Current monotonic timestamp in seconds.
        """
        expired = [
            key
            for key, state in self._failures.items()
            if key is not None and state.expires_at <= now
        ]
        for key in expired:
            del self._failures[key]

    def _get_failure_state(
        self, fs_key: Optional[str], now: Optional[float] = None
    ) -> Optional[_FailureState]:
        """Returns active failure state for `fs_key`, pruning it if expired.

        Args:
            fs_key: Canonical per-env key, or None for the default fork server.
            now: Optional monotonic timestamp; defaults to `time.monotonic()`.

        Returns:
            Unexpired `_FailureState`, or None if absent or expired.
        """
        state = self._failures.get(fs_key)
        if state is not None and fs_key is not None:
            cur = time.monotonic() if now is None else now
            if state.expires_at <= cur:
                del self._failures[fs_key]
                return None
        return state

    def _refresh_healthy_uptime(
        self, fs_key: Optional[str], server: ForkServerProcess
    ) -> None:
        """Clears failure state once `server` has stayed ready for `_healthy_uptime_s`.

        Args:
            fs_key: Canonical per-env key, or None for the default fork server.
            server: Fork server instance to inspect.
        """
        if (
            server.ready_at is not None
            and time.monotonic() - server.ready_at >= self._healthy_uptime_s
        ):
            self._failures.pop(fs_key, None)

    def _failure_count(self, fs_key: Optional[str]) -> int:
        """Returns the unexpired consecutive failure count for `fs_key`.

        Args:
            fs_key: Canonical per-env key, or None for the default fork server.

        Returns:
            Consecutive failure count, or 0 if none is active.
        """
        state = self._get_failure_state(fs_key)
        return state.count if state is not None else 0

    def _is_in_failure_cooldown(self, fs_key: str) -> bool:
        """Returns True if `fs_key` hit `max_restarts` or is within its backoff window.

        Args:
            fs_key: Canonical per-env fork server key.

        Returns:
            True if spawning should be skipped for now, False otherwise.
        """
        now = time.monotonic()
        state = self._get_failure_state(fs_key, now)
        if state is None:
            return False
        return state.count >= max(1, self._max_restarts) or now < state.backoff_until

    def _backoff_delay_s(self, failures: int) -> float:
        """Returns the capped exponential backoff delay in seconds for `failures`.

        Args:
            failures: Positive consecutive failure count.

        Returns:
            Backoff delay in seconds, capped at `_respawn_backoff_max_s`.
        """
        return min(
            self._respawn_backoff_max_s,
            self._respawn_backoff_base_s * (2 ** (failures - 1)),
        )

    def _record_failure(
        self,
        fs_key: Optional[str],
        logger: Optional[logging.Logger] = None,
        *,
        apply_backoff: bool = True,
    ) -> int:
        """Increments failure state for `fs_key` and returns the updated count.

        Args:
            fs_key: Canonical per-env key, or None for the default fork server.
            logger: Optional logger used when the restart cap is reached.
            apply_backoff: If True, sets a cooldown deadline using exponential backoff.

        Returns:
            Updated consecutive failure count for `fs_key`.
        """
        now = time.monotonic()
        self._prune_expired_failures(now)
        prev = self._failures.pop(fs_key, None)
        failures = (prev.count if prev is not None else 0) + 1
        if fs_key is not None:
            tracked_per_env = len(self._failures) - int(None in self._failures)
            while tracked_per_env >= self._MAX_TRACKED_FAILURES:
                oldest_key = next(k for k in self._failures if k is not None)
                del self._failures[oldest_key]
                tracked_per_env -= 1
        backoff_until = now + self._backoff_delay_s(failures) if apply_backoff else 0.0
        expires_at = float("inf") if fs_key is None else now + self._failure_ttl_s
        self._failures[fs_key] = _FailureState(
            count=failures, backoff_until=backoff_until, expires_at=expires_at
        )
        if failures == max(1, self._max_restarts):
            label = (
                "Default fork server"
                if fs_key is None
                else "Fork server for runtime_env"
            )
            (logger or self._logger).error(
                "%s failed %d consecutive time(s); disabling respawn and falling back "
                "to execvpe.",
                label,
                failures,
            )
        return failures

    def _record_unexpected_exit(
        self,
        fs_key: str,
        server: ForkServerProcess,
        logger: Optional[logging.Logger] = None,
    ) -> int:
        """Records an unexpected exit for `server` and returns the updated failure count.

        Args:
            fs_key: Canonical per-env fork server key.
            server: Fork server that exited unexpectedly.
            logger: Optional logger forwarded to `_record_failure()`.

        Returns:
            Updated consecutive failure count for `fs_key`.
        """
        self._refresh_healthy_uptime(fs_key, server)
        prev_failures = self._failure_count(fs_key)
        # Keep the first post-ready crash eligible for immediate lazy respawn.
        return self._record_failure(
            fs_key, logger, apply_backoff=(server.ready_at is None or prev_failures > 0)
        )

    def _live_server_count(self) -> int:
        live: Set[ForkServerProcess] = set()
        if self._default_server is not None and self._default_server.is_alive():
            live.add(self._default_server)
        for srv in self._servers.values():
            if srv.is_alive():
                live.add(srv)
        for srv in list(self._reaping):
            if srv.process.poll() is None:
                live.add(srv)
        return len(live)

    def _make_server_slot(self, logger: Optional[logging.Logger] = None) -> bool:
        """Cleans up dead servers and returns True if another server fits under the cap.

        Args:
            logger: Optional logger for rate-limited cap-reached warnings.

        Returns:
            True if a new fork server can be started, False if the cap is reached.
        """
        if self._max_active_servers <= 0:
            return False
        for key, srv in list(self._servers.items()):
            if srv.is_alive():
                continue
            self._pop_server(key)
            if not srv.stopped and self._has_active_refs(key):
                self._record_unexpected_exit(key, srv)
            self._schedule_stop(srv)

        live_count = self._live_server_count()
        if live_count >= self._max_active_servers:
            now = time.monotonic()
            if now - self._cap_warn_at >= 10.0:
                self._cap_warn_at = now
                (logger or self._logger).warning(
                    "Active fork server count (%d) reached max_active_fork_servers "
                    "(%d); bypassing fork server and using execvpe fallback.",
                    live_count,
                    self._max_active_servers,
                )
            return False
        return True

    def _start_server(
        self,
        fs_key: Optional[str],
        preload_modules: Optional[List[str]] = None,
        fs_context: Optional[RuntimeEnvContext] = None,
        uris: Optional[Set[str]] = None,
        pre_fork_env_keys: Optional[Sequence[str]] = None,
        logger: Optional[logging.Logger] = None,
    ) -> Optional[ForkServerProcess]:
        """Spawns and registers a fork server for `fs_key` without waiting for readiness.

        Args:
            fs_key: Canonical per-env key, or None for the default fork server.
            preload_modules: Optional module names to import before forking.
            fs_context: Optional `RuntimeEnvContext` baked into the fork server process.
            uris: Optional runtime env URIs whose eviction should stop this server.
            pre_fork_env_keys: Env var names already expanded pre-fork to skip post-fork.
            logger: Optional logger for path-limit and startup errors.

        Returns:
            Started `ForkServerProcess`, or None if shutting down or startup failed.
        """
        if self._shutting_down:
            return None
        log = logger or self._logger
        if fs_key is None:
            if self._default_server is not None:
                prev_default = self._default_server
                self._default_server = None
                self._schedule_stop(prev_default)
        else:
            self._schedule_stop(self._pop_server(fs_key))

        socket_path = self._socket_path(fs_key, log)
        if socket_path is None:
            return None

        setup_log_path = None
        if self._logs_dir:
            sock_name = os.path.basename(socket_path)
            if fs_key is None:
                log_name = (
                    f"fork_server_default_{self._node_id_prefix}.log"
                    if self._node_id_prefix
                    else "fork_server_default.log"
                )
            else:
                log_name = f"fork_server_{sock_name[3:]}.log"
            setup_log_path = os.path.join(self._logs_dir, log_name)

        try:
            server = ForkServerProcess(
                socket_path=socket_path,
                preload_modules=preload_modules,
                context=fs_context,
                cgroup_path=self._workers_cgroup_path or None,
                wait_ready=False,
                logs_dir=self._logs_dir,
                setup_log_path=setup_log_path,
                worker_stdout_fd=self._worker_stdout_fd,
                worker_stderr_fd=self._worker_stderr_fd,
                pre_fork_env_keys=pre_fork_env_keys,
            )
            if fs_key is None:
                self._default_server = server
            else:
                self._servers[fs_key] = server
                if uris:
                    self._fs_key_to_uris[fs_key] = set(uris)
                else:
                    self._fs_key_to_uris.pop(fs_key, None)
            log.info(
                "Started fork server at pid %s (socket=%s)",
                server.process.pid,
                socket_path,
            )
            return server
        except Exception as e:
            log.warning(
                "Failed to start fork server for runtime_env, falling back to exec: %s",
                e,
            )
            return None

    async def _supervise_default_server(self) -> None:
        while not self._shutting_down:
            server = self._default_server
            if server is not None:
                if server.ready_at is None:
                    try:
                        await server.wait_ready_async(timeout_s=self._ready_timeout_s)
                        continue
                    except Exception as e:
                        if self._shutting_down:
                            return
                        if not server.stopped:
                            self._logger.warning(
                                "Default fork server failed readiness: %s", e
                            )
                elif server.is_alive() and os.path.exists(server.socket_path):
                    self._refresh_healthy_uptime(None, server)
                    await asyncio.sleep(self._monitor_interval_s)
                    continue
                elif not server.stopped:
                    self._refresh_healthy_uptime(None, server)
                    reason = (
                        f"socket {server.socket_path} is missing"
                        if server.is_alive()
                        else f"exited unexpectedly with code {server.process.returncode}"
                    )
                    self._logger.warning(
                        "Default fork server (pid=%s) %s; restarting.",
                        server.process.pid,
                        reason,
                    )
                was_stopped = server.stopped
                self._schedule_stop(server)
                if self._default_server is server:
                    self._default_server = None
                if not was_stopped:
                    self._record_failure(None)

            failures = self._failure_count(None)
            if self._shutting_down or failures >= max(1, self._max_restarts):
                return
            if failures > 0:
                await asyncio.sleep(self._backoff_delay_s(failures))
                if self._shutting_down:
                    return
            if self._socket_path(None) is None:
                return
            if not self._make_server_slot(self._logger):
                await asyncio.sleep(self._monitor_interval_s)
                continue
            if self._start_server(None) is None:
                self._record_failure(None)

    def _evict_servers_using_uri(self, uri: str, logger: logging.Logger) -> None:
        """Stops all per-env fork servers that depend on `uri`.

        Args:
            uri: Runtime env URI about to be deleted by `URICache`.
            logger: Logger used to record stopped servers.
        """
        matching_keys = [
            fs_key for fs_key, uris in list(self._fs_key_to_uris.items()) if uri in uris
        ]
        for fs_key in matching_keys:
            server = self._pop_server(fs_key)
            if server is not None:
                logger.info(
                    "Stopping fork server (pid=%s) before URICache evicts %s.",
                    server.process.pid,
                    uri,
                )
                self._schedule_stop(server)

    def _stop_if_unused(self, fs_key: str) -> None:
        """Stops the server for `fs_key` if no active raylet references remain.

        Args:
            fs_key: Canonical per-env fork server key.
        """
        if not self._has_active_refs(fs_key):
            server = self._pop_server(fs_key)
            if server is not None and not server.stopped:
                if server.is_alive():
                    self._refresh_healthy_uptime(fs_key, server)
                else:
                    self._record_unexpected_exit(fs_key, server)
            self._schedule_stop(server)

    def _resolve_default_socket(self) -> Optional[str]:
        server = self._default_server
        if (
            server is not None
            and server.is_alive()
            and os.path.exists(server.socket_path)
        ):
            self._refresh_healthy_uptime(None, server)
            return server.socket_path
        return None

    def _drop_unhealthy_server(
        self, fs_key: str, server: ForkServerProcess, logger: logging.Logger
    ) -> Optional[ForkServerProcess]:
        """Returns `server` if alive with a valid socket and cwd, else stops it.

        Args:
            fs_key: Canonical per-env fork server key.
            server: Tracked fork server to validate.
            logger: Logger used for unexpected-exit or deleted-cwd messages.

        Returns:
            `server` when healthy, or None after removing and stopping it.
        """
        alive_and_sock = server.is_alive() and os.path.exists(server.socket_path)
        if alive_and_sock and server.has_valid_cwd():
            self._refresh_healthy_uptime(fs_key, server)
            return server
        self._pop_server(fs_key)
        if not alive_and_sock and not server.stopped:
            failures = self._record_unexpected_exit(fs_key, server, logger)
            logger.warning(
                "Fork server for runtime_env exited unexpectedly (code=%s, "
                "failures=%d); attempting lazy respawn.",
                server.process.returncode,
                failures,
            )
        elif alive_and_sock and not server.stopped:
            logger.info(
                "Fork server (pid=%s) working directory was deleted; restarting.",
                server.process.pid,
            )
        self._schedule_stop(server)
        return None

    async def resolve_socket(
        self,
        serialized_env: str,
        runtime_env: RuntimeEnv,
        context: RuntimeEnvContext,
        logger: logging.Logger,
        setup_deadline: Optional[float] = None,
    ) -> Optional[str]:
        """Returns a ready fork server Unix socket path for `runtime_env`, or None.

        Args:
            serialized_env: JSON-serialized runtime env string.
            runtime_env: Parsed runtime env specification.
            context: Prepared runtime env launch context.
            logger: Logger used for bypass, timeout, and error diagnostics.
            setup_deadline: Optional monotonic deadline bounding readiness waits.

        Returns:
            Path to a ready AF_UNIX fork server socket, or None when the request
            cannot use a fork server (for example: fork servers are disabled or
            shutting down, the runtime env is ineligible, the default server is not
            ready yet, the server is in failure cooldown or reached `max_restarts`,
            the active-server cap is reached, the setup deadline expired, the socket
            path exceeds the OS limit, no raylet ref remains, the working directory
            was deleted during startup, or startup raised an error). Callers should
            treat None as non-fatal and leave `fork_server_socket_path` unset so the
            raylet falls back to spawning the worker directly.
        """
        try:
            return await self._resolve_socket_inner(
                serialized_env, runtime_env, context, logger, setup_deadline
            )
        except Exception as e:
            logger.warning(
                "Unexpected error resolving fork server socket; falling back to "
                "exec: %s",
                e,
            )
            return None

    async def _resolve_socket_inner(
        self,
        serialized_env: str,
        runtime_env: RuntimeEnv,
        context: RuntimeEnvContext,
        logger: logging.Logger,
        setup_deadline: Optional[float],
    ) -> Optional[str]:
        """Single-flight implementation behind `resolve_socket()`.

        Args:
            serialized_env: JSON-serialized runtime env string.
            runtime_env: Parsed runtime env specification.
            context: Prepared runtime env launch context.
            logger: Logger used for bypass, timeout, and startup diagnostics.
            setup_deadline: Optional monotonic deadline bounding waits.

        Returns:
            Ready fork server socket path, or None if no server is available.
        """
        if self._shutting_down:
            return None
        bypass_logger = None if serialized_env in self._bypass_logged else logger
        if not self._should_use_fork_server(runtime_env, context, logger=bypass_logger):
            self._bypass_logged.add(serialized_env)
            self._env_to_fs_key.pop(serialized_env, None)
            return None

        fs_key, fs_context, uris, pre_fork_env_keys = self._build_spec(
            runtime_env, context, logger
        )
        if fs_key is None:
            self._env_to_fs_key[serialized_env] = None
            return self._resolve_default_socket()

        self._env_to_fs_key[serialized_env] = fs_key
        while not self._shutting_down:
            existing_event = self._inflight.get(fs_key)
            if existing_event is not None:
                if setup_deadline is not None:
                    remaining = setup_deadline - time.monotonic()
                    if remaining <= 0:
                        self._stop_if_unused(fs_key)
                        return None
                    try:
                        await asyncio.wait_for(existing_event.wait(), timeout=remaining)
                    except asyncio.TimeoutError:
                        self._stop_if_unused(fs_key)
                        return None
                else:
                    await existing_event.wait()
                continue

            server = self._servers.get(fs_key)
            if server is not None:
                server = self._drop_unhealthy_server(fs_key, server, logger)
            if server is not None:
                if not self._has_active_refs(fs_key):
                    self._stop_if_unused(fs_key)
                    return None
                return server.socket_path

            wait_s = self._clamped_ready_timeout_s(setup_deadline)
            short_budget = setup_deadline is not None and wait_s < self._ready_timeout_s
            if wait_s <= 0:
                logger.warning(
                    "Skipping cold fork server start: insufficient "
                    "setup_timeout_seconds budget remaining; falling back to exec."
                )
                self._stop_if_unused(fs_key)
                return None
            if (
                not self._has_active_refs(fs_key)
                or self._is_in_failure_cooldown(fs_key)
                or not self._make_server_slot(logger)
            ):
                return None

            event = asyncio.Event()
            self._inflight[fs_key] = event
            try:
                server = self._start_server(
                    fs_key,
                    preload_modules=runtime_env.preload_modules(),
                    fs_context=fs_context,
                    uris=uris,
                    pre_fork_env_keys=pre_fork_env_keys,
                    logger=logger,
                )
                if server is None:
                    if self._socket_path(fs_key, logger) is not None:
                        self._record_failure(fs_key, logger, apply_backoff=True)
                    return None
                try:
                    await server.wait_ready_async(timeout_s=wait_s)
                except BaseException as e:
                    was_stopped = server.stopped
                    self._pop_server(fs_key, server)
                    self._schedule_stop(server)
                    if not isinstance(e, Exception):
                        raise
                    if not was_stopped:
                        is_short_timeout = isinstance(e, TimeoutError) and short_budget
                        self._record_failure(
                            fs_key, logger, apply_backoff=not is_short_timeout
                        )
                        logger.warning(
                            "Failed to wait for fork server, falling back to exec: %s",
                            e,
                        )
                    return None
                if not server.has_valid_cwd():
                    logger.info(
                        "Fork server (pid=%s) working directory was deleted during "
                        "startup; stopping stale server and falling back to exec.",
                        server.process.pid,
                    )
                    self._pop_server(fs_key, server)
                    self._schedule_stop(server)
                    return None
                if not self._has_active_refs(fs_key):
                    self._stop_if_unused(fs_key)
                    return None
                return server.socket_path
            finally:
                if self._inflight.get(fs_key) is event:
                    del self._inflight[fs_key]
                event.set()
        return None

    def shutdown(self) -> None:
        """Stops all running fork servers and cancels background monitoring."""
        self._shutting_down = True
        atexit.unregister(self.shutdown)
        if self._default_monitor_task is not None:
            with suppress(RuntimeError):
                self._default_monitor_task.cancel()
            self._default_monitor_task = None
        for event in list(self._inflight.values()):
            event.set()
        self._inflight.clear()
        reaping_servers: List[ForkServerProcess] = []
        for server, task in list(self._reaping.items()):
            with suppress(RuntimeError):
                task.cancel()
            reaping_servers.append(server)
        self._reaping.clear()
        active_servers: List[ForkServerProcess] = []
        if self._default_server is not None:
            active_servers.append(self._default_server)
            self._default_server = None
        while self._servers:
            _, server = self._servers.popitem()
            active_servers.append(server)
        for server in active_servers:
            server.begin_stop()
        for server in reaping_servers:
            server.finish_stop(force=True)
        for server in active_servers:
            server.finish_stop(force=False)
        self._fs_key_to_uris.clear()
        self._bypass_logged.clear()
