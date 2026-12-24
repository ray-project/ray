import asyncio
import logging
import logging.handlers
import os
import time
import traceback
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Callable, Dict, FrozenSet, List, Optional, Set, Tuple, Union

import ray
import ray._private.runtime_env.agent.runtime_env_consts as runtime_env_consts
from ray._common.utils import get_or_create_event_loop
from ray._private.ray_constants import (
    DEFAULT_RUNTIME_ENV_TIMEOUT_SECONDS,
)
from ray._private.ray_logging import setup_component_logger
from ray._private.runtime_env.agent.fork_server_manager import ForkServerManager
from ray._private.runtime_env.conda import CondaPlugin
from ray._private.runtime_env.context import RuntimeEnvContext
from ray._private.runtime_env.default_impl import get_image_uri_plugin_cls
from ray._private.runtime_env.image_uri import (
    ContainerPlugin,
    apply_worker_resource_limits,
    validate_worker_resource_limits,
    validate_worker_resource_limits_support,
)
from ray._private.runtime_env.java_jars import JavaJarsPlugin
from ray._private.runtime_env.nsight import NsightPlugin
from ray._private.runtime_env.pip import PipPlugin
from ray._private.runtime_env.plugin import (
    RuntimeEnvPlugin,
    RuntimeEnvPluginManager,
    create_for_plugin_if_needed,
)
from ray._private.runtime_env.py_executable import PyExecutablePlugin
from ray._private.runtime_env.py_modules import PyModulesPlugin
from ray._private.runtime_env.redaction import redact_serialized_runtime_env
from ray._private.runtime_env.rocprof_sys import RocProfSysPlugin
from ray._private.runtime_env.uv import UvPlugin
from ray._private.runtime_env.working_dir import WorkingDirPlugin
from ray._raylet import GcsClient
from ray.core.generated import runtime_env_agent_pb2
from ray.core.generated.runtime_env_common_pb2 import (
    RuntimeEnvState as ProtoRuntimeEnvState,
)
from ray.runtime_env import RuntimeEnv, RuntimeEnvConfig

default_logger = logging.getLogger(__name__)

# TODO(edoakes): this is used for unit tests. We should replace it with a
# better pluggability mechanism once available.
SLEEP_FOR_TESTING_S = os.environ.get("RAY_RUNTIME_ENV_SLEEP_FOR_TESTING_S")


@dataclass
class CreatedEnvResult:
    # Whether or not the env was installed correctly.
    success: bool
    # If success is True, will be a serialized RuntimeEnvContext
    # If success is False, will be an error message.
    result: str
    # The time to create a runtime env in ms.
    creation_time_ms: int
    checked_controllers: FrozenSet[str] = frozenset()


def _apply_worker_resource_limits(request, serialized_context: str) -> str:
    limits = request.worker_resource_limits
    if (
        limits.cpu_period_us == 0
        and limits.cpu_quota_us == 0
        and limits.memory_bytes == 0
    ):
        return serialized_context

    context = RuntimeEnvContext.deserialize(serialized_context)
    apply_worker_resource_limits(
        context,
        limits.cpu_period_us,
        limits.cpu_quota_us,
        limits.memory_bytes,
    )
    return context.serialize()


# e.g., "working_dir"
UriType = str


class _SetupFileHandler(logging.handlers.RotatingFileHandler):
    """A rotating file handler that stays closed once closed.

    FileHandler.emit (and RotatingFileHandler.shouldRollover) lazily reopen
    the file whenever the stream is None. Without this guard, a thread that
    read the handler from the logger's handler list before it was detached —
    e.g. executor-backed plugin work logging after a setup timeout — would
    silently reopen the file on a late emit, leaking a descriptor with no
    owner left to close it. Handler.handle() and FileHandler.close() take
    the same per-handler lock, so checking the flag in emit() cannot race
    with close().
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._closed_by_pool = False

    def close(self) -> None:
        self.acquire()
        try:
            self._closed_by_pool = True
            # The handler lock is reentrant, so the nested acquire in
            # FileHandler.close is fine.
            super().close()
        finally:
            self.release()

    def emit(self, record: logging.LogRecord) -> None:
        if self._closed_by_pool:
            return
        super().emit(record)


@dataclass
class _PooledHandler:
    """A log handler shared by concurrent setups, closed at zero references."""

    handler: logging.Handler
    ref_count: int = 0


class SetupLoggerFactory:
    """Creates loggers scoped to a single runtime env setup.

    Loggers used to be cached per job and never closed, so the agent's open
    file descriptors grew with the cumulative number of jobs the node had ever
    handled until setup failed with EMFILE (#54935). Instead, each setup gets
    its own logger for the duration of the setup only:

    - File handlers are pooled by absolute log path and reference counted, so
      concurrent setups writing the same file share one handler (and one
      rotation owner). The file is closed when the last setup using it exits.
    - The logger is constructed directly instead of via `logging.getLogger`,
      so the global logging registry never holds a reference to it.

    Only file *descriptors* are scoped to the setup; the log files themselves
    are left on disk for the log monitor and dashboard to read.
    """

    def __init__(
        self,
        *,
        logging_level: Union[int, str],
        logging_format: str,
        log_dir: str,
        max_bytes: int,
        backup_count: int,
    ):
        if isinstance(logging_level, str):
            logging_level = logging.getLevelName(logging_level.upper())
        self._logging_level = logging_level
        self._formatter = logging.Formatter(logging_format)
        self._log_dir = log_dir
        self._max_bytes = max_bytes
        self._backup_count = backup_count
        # Absolute log path -> pooled handler. Only ever touched from the
        # event loop thread with no `await` in between, so no lock is needed;
        # executor-backed plugin work holds the logger, never this pool.
        self._pooled_handlers: Dict[str, _PooledHandler] = {}

    def _acquire(self, path: str) -> logging.Handler:
        entry = self._pooled_handlers.get(path)
        if entry is None:
            handler = _SetupFileHandler(
                path,
                maxBytes=self._max_bytes,
                backupCount=self._backup_count,
            )
            handler.setLevel(self._logging_level)
            handler.setFormatter(self._formatter)
            entry = _PooledHandler(handler=handler)
            self._pooled_handlers[path] = entry
        entry.ref_count += 1
        return entry.handler

    def _release(self, path: str) -> None:
        entry = self._pooled_handlers[path]
        entry.ref_count -= 1
        if entry.ref_count == 0:
            del self._pooled_handlers[path]
            entry.handler.close()

    @contextmanager
    def setup_logger(self, job_id: str, log_files: List[str]):
        """Yield a logger for one setup, releasing its file handles on exit.

        The `finally` below runs on every exit path: success, exception,
        timeout, and cancellation (`asyncio.wait_for` awaits the cancelled
        coroutine before raising, so the context manager unwinds first).
        """
        filenames = [f"runtime_env_setup-{job_id}.log", *log_files]
        # Not `logging.getLogger`: see the class docstring.
        logger = logging.Logger(f"runtime_env_{job_id}")
        logger.setLevel(self._logging_level)
        logger.propagate = False
        acquired: List[str] = []
        try:
            for filename in filenames:
                if not filename or not self._log_dir:
                    # Mirror setup_component_logger's fallback to stderr.
                    # Stream handlers own no file descriptor, so they are
                    # not pooled.
                    handler = logging.StreamHandler()
                    handler.setLevel(self._logging_level)
                    handler.setFormatter(self._formatter)
                    logger.addHandler(handler)
                    continue
                path = os.path.abspath(os.path.join(self._log_dir, filename))
                if path in acquired:
                    continue
                handler = self._acquire(path)
                acquired.append(path)
                logger.addHandler(handler)
            yield logger
        finally:
            # Atomically swap the handler list before closing anything, for
            # late writes from executor-backed plugin work (e.g. after a
            # setup timeout): a concurrent Logger.callHandlers sees either
            # the old list object (handlers still open at this point) or the
            # new one — never an empty list, which would fall through to
            # logging.lastResort on stderr, and never a half-detached state.
            # A writer iterating the old snapshot may still emit after the
            # close below; _SetupFileHandler refuses to emit once closed, so
            # that write cannot reopen the file and re-leak the descriptor.
            logger.handlers = [logging.NullHandler()]
            for path in acquired:
                self._release(path)


class ReferenceTable:
    """The URI reference table which is used for GC.
    When the reference count is decreased to zero,
    the URI should be removed from this table and
    added to cache if needed.
    """

    def __init__(
        self,
        uris_parser: Callable[[RuntimeEnv], Tuple[str, UriType]],
        unused_uris_callback: Callable[[List[Tuple[str, UriType]]], None],
        unused_runtime_env_callback: Callable[[str], None],
    ):
        # Runtime Environment reference table. The key is serialized runtime env and
        # the value is reference count.
        self._runtime_env_reference: Dict[str, int] = defaultdict(int)
        # URI reference table. The key is URI parsed from runtime env and the value
        # is reference count.
        self._uri_reference: Dict[str, int] = defaultdict(int)
        self._uris_parser = uris_parser
        self._unused_uris_callback = unused_uris_callback
        self._unused_runtime_env_callback = unused_runtime_env_callback
        # send the `DeleteRuntimeEnvIfPossible` RPC when the client exits. The URI won't
        # be leaked now because the reference count will be reset to zero when the job
        # finished.
        self._reference_exclude_sources: Set[str] = {
            "client_server",
        }

    def _increase_reference_for_uris(self, uris):
        default_logger.debug(f"Increase reference for uris {uris}.")
        for uri, _ in uris:
            self._uri_reference[uri] += 1

    def _decrease_reference_for_uris(self, uris):
        default_logger.debug(f"Decrease reference for uris {uris}.")
        unused_uris = list()
        for uri, uri_type in uris:
            if self._uri_reference[uri] > 0:
                self._uri_reference[uri] -= 1
                if self._uri_reference[uri] == 0:
                    unused_uris.append((uri, uri_type))
                    del self._uri_reference[uri]
            else:
                default_logger.warning(f"URI {uri} does not exist.")
        if unused_uris:
            default_logger.info(f"Unused uris {unused_uris}.")
            self._unused_uris_callback(unused_uris)
        return unused_uris

    def _increase_reference_for_runtime_env(self, serialized_env: str):
        default_logger.debug(
            f"Increase reference for runtime env "
            f"{redact_serialized_runtime_env(serialized_env)}."
        )
        self._runtime_env_reference[serialized_env] += 1

    def _decrease_reference_for_runtime_env(self, serialized_env: str):
        """Decrease reference count for the given [serialized_env]. Throw exception if we cannot decrement reference."""
        redacted_serialized_env = redact_serialized_runtime_env(serialized_env)
        default_logger.debug(
            f"Decrease reference for runtime env {redacted_serialized_env}."
        )
        unused = False
        if self._runtime_env_reference[serialized_env] > 0:
            self._runtime_env_reference[serialized_env] -= 1
            if self._runtime_env_reference[serialized_env] == 0:
                unused = True
                del self._runtime_env_reference[serialized_env]
        else:
            default_logger.warning(
                f"Runtime env {redacted_serialized_env} does not exist."
            )
            raise ValueError(
                f"{redacted_serialized_env} cannot decrement "
                "reference since the reference count is 0"
            )
        if unused:
            default_logger.info(f"Unused runtime env {redacted_serialized_env}.")
            self._unused_runtime_env_callback(serialized_env)

    def increase_reference(
        self, runtime_env: RuntimeEnv, serialized_env: str, source_process: str
    ) -> None:
        if source_process in self._reference_exclude_sources:
            return
        self._increase_reference_for_runtime_env(serialized_env)
        uris = self._uris_parser(runtime_env)
        self._increase_reference_for_uris(uris)

    def decrease_reference(
        self, runtime_env: RuntimeEnv, serialized_env: str, source_process: str
    ) -> None:
        """Decrease reference count for runtime env and uri. Throw exception if decrement reference count fails."""
        if source_process in self._reference_exclude_sources:
            return
        self._decrease_reference_for_runtime_env(serialized_env)
        uris = self._uris_parser(runtime_env)
        self._decrease_reference_for_uris(uris)

    @property
    def runtime_env_refs(self) -> Dict[str, int]:
        """Return the runtime_env -> ref count mapping.

        Returns:
            The mapping of serialized runtime env -> ref count.
        """
        return self._runtime_env_reference


class RuntimeEnvAgent:
    """An RPC server to create and delete runtime envs.

    Attributes:
        dashboard_agent: The DashboardAgent object contains global config.
    """

    def __init__(
        self,
        runtime_env_dir: str,
        logging_params: dict,
        gcs_client: GcsClient,
        temp_dir: str,
        address: str,
        runtime_env_agent_port: int,
        workers_cgroup_path: str = "",
        disable_worker_fork_server: bool = False,
        worker_stdout_fd: Optional[int] = None,
        worker_stderr_fd: Optional[int] = None,
        session_dir: Optional[str] = None,
        node_id: Optional[str] = None,
    ):
        """Initialize the runtime env agent.

        Args:
            runtime_env_dir: Directory used to store runtime env resources.
            logging_params: Keyword arguments forwarded to
                :func:`setup_component_logger` to configure the agent logger.
            gcs_client: GCS client used to fetch package data.
            temp_dir: Temporary directory used by plugins (e.g. container plugin).
            address: IP address that the agent is listening on, used for logging.
            runtime_env_agent_port: Port that the agent is listening on, used for
                logging.
            workers_cgroup_path: Path to the node's ``user/workers`` cgroup v2 leaf
                when resource isolation is enabled, or empty string otherwise.
            disable_worker_fork_server: If True, disables worker fork servers even when
                ``RAY_enable_worker_fork_server`` is set.
            worker_stdout_fd: Optional pre-PipeLogger stdout file descriptor preserved
                when ``RAY_LOG_TO_STDERR`` is enabled for forked workers.
            worker_stderr_fd: Optional pre-PipeLogger stderr file descriptor preserved
                when ``RAY_LOG_TO_STDERR`` is enabled for forked workers.
            session_dir: Optional Ray session directory used to place fork server
                sockets under ``<session_dir>/sockets``; defaults to the parent of
                ``runtime_env_dir`` when omitted.
            node_id: Optional hex node ID used to scope fork server socket paths per
                node; falls back to ``RAY_NODE_ID`` when omitted.
        """
        super().__init__()

        self._logger = default_logger
        self._logging_params = logging_params
        self._logger = setup_component_logger(
            logger_name=default_logger.name, **self._logging_params
        )
        # Don't propagate logs to the root logger, because these logs
        # might contain sensitive information. Instead, these logs should
        # be confined to the runtime env agent log file `self.LOG_FILENAME`.
        self._logger.propagate = False

        self._logger.info("Starting runtime env agent at pid %s", os.getpid())
        self._logger.info(f"Parent raylet pid is {os.environ.get('RAY_RAYLET_PID')}")

        self._runtime_env_dir = runtime_env_dir
        self._setup_logger_factory = SetupLoggerFactory(
            logging_level=self._logging_params["logging_level"],
            logging_format=self._logging_params["logging_format"],
            log_dir=self._logging_params["log_dir"],
            max_bytes=self._logging_params["max_bytes"],
            backup_count=self._logging_params["backup_count"],
        )
        # Cache the results of creating envs to avoid repeatedly calling into
        # conda and other slow calls.
        self._env_cache: Dict[str, CreatedEnvResult] = dict()
        # A failed container setup can be specific to the requested controllers.
        self._limited_setup_failures: Dict[
            str, Dict[FrozenSet[str], CreatedEnvResult]
        ] = {}
        # Maps a serialized runtime env to a lock that is used
        # to prevent multiple concurrent installs of the same env.
        self._env_locks: Dict[str, asyncio.Lock] = dict()
        # Share pending and successful checks for CPU, memory, or both.
        self._podman_checks: Dict[Tuple[bool, bool], asyncio.Task] = {}
        self._gcs_client = gcs_client

        self._pip_plugin = PipPlugin(self._runtime_env_dir)
        self._uv_plugin = UvPlugin(self._runtime_env_dir)
        self._conda_plugin = CondaPlugin(self._runtime_env_dir)
        self._py_modules_plugin = PyModulesPlugin(
            self._runtime_env_dir, self._gcs_client
        )
        self._py_executable_plugin = PyExecutablePlugin()
        self._java_jars_plugin = JavaJarsPlugin(self._runtime_env_dir, self._gcs_client)
        self._working_dir_plugin = WorkingDirPlugin(
            self._runtime_env_dir, self._gcs_client
        )
        self._container_plugin = ContainerPlugin(temp_dir)
        # TODO(jonathan-anyscale): change the plugin to ProfilerPlugin
        # and unify with nsight and other profilers.
        self._nsight_plugin = NsightPlugin(self._runtime_env_dir)
        self._rocprof_sys_plugin = RocProfSysPlugin(self._runtime_env_dir)
        self._image_uri_plugin = get_image_uri_plugin_cls()(temp_dir)

        # TODO(architkulkarni): "base plugins" and third-party plugins should all go
        # through the same code path.  We should never need to refer to
        # self._xxx_plugin, we should just iterate through self._plugins.
        self._base_plugins: List[RuntimeEnvPlugin] = [
            self._working_dir_plugin,
            self._uv_plugin,
            self._pip_plugin,
            self._conda_plugin,
            self._py_modules_plugin,
            self._py_executable_plugin,
            self._java_jars_plugin,
            self._container_plugin,
            self._nsight_plugin,
            self._rocprof_sys_plugin,
            self._image_uri_plugin,
        ]
        self._plugin_manager = RuntimeEnvPluginManager()
        custom_plugin_names = frozenset(self._plugin_manager.plugins.keys())
        for plugin in self._base_plugins:
            self._plugin_manager.add_plugin(plugin)

        self._reference_table = ReferenceTable(
            self.uris_parser,
            self.unused_uris_processor,
            self.unused_runtime_env_processor,
        )

        self._logger.info(
            "Listening to address %s, port %d", address, runtime_env_agent_port
        )

        try:
            self._node_ip = ray.util.get_node_ip_address()
            self._node_prefix = f"[Node {self._node_ip}] "
        except Exception as e:
            self._logger.warning(f"Failed to get node IP address, using fallback: {e}")
            self._node_prefix = "[Node unknown] "

        sockets_parent = (
            os.path.abspath(session_dir)
            if session_dir
            else os.path.dirname(os.path.abspath(self._runtime_env_dir))
        )
        self._fork_server_manager = ForkServerManager(
            sockets_dir=os.path.join(sockets_parent, "sockets"),
            logs_dir=self._logging_params.get("log_dir"),
            logger=self._logger,
            uris_parser=self.uris_parser,
            pypath_plugins=(self._working_dir_plugin, self._py_modules_plugin),
            custom_plugin_names=custom_plugin_names,
            env_cache_contains=lambda env: env in self._env_cache,
            workers_cgroup_path=workers_cgroup_path,
            disable_fork_server=disable_worker_fork_server,
            worker_stdout_fd=worker_stdout_fd,
            worker_stderr_fd=worker_stderr_fd,
            node_id=node_id,
        )
        for plugin_ctx in self._plugin_manager.plugins.values():
            self._fork_server_manager.wrap_uri_cache(plugin_ctx.uri_cache)

    def uris_parser(self, runtime_env: RuntimeEnv):
        result = list()
        for name, plugin_setup_context in self._plugin_manager.plugins.items():
            plugin = plugin_setup_context.class_instance
            uris = plugin.get_uris(runtime_env)
            for uri in uris:
                result.append((uri, UriType(name)))
        return result

    def unused_uris_processor(self, unused_uris: List[Tuple[str, UriType]]) -> None:
        for uri, uri_type in unused_uris:
            self._plugin_manager.plugins[str(uri_type)].uri_cache.mark_unused(uri)

    def unused_runtime_env_processor(self, unused_runtime_env: str) -> None:
        def delete_runtime_env():
            del self._env_cache[unused_runtime_env]
            self._fork_server_manager.on_env_cache_evicted(unused_runtime_env)
            self._logger.info(
                "Runtime env %s removed from env-level cache.",
                redact_serialized_runtime_env(unused_runtime_env),
            )

        if unused_runtime_env in self._env_cache:
            if not self._env_cache[unused_runtime_env].success:
                loop = get_or_create_event_loop()
                # Cache the bad runtime env result by ttl seconds.
                loop.call_later(
                    runtime_env_consts.BAD_RUNTIME_ENV_CACHE_TTL_SECONDS,
                    delete_runtime_env,
                )
            else:
                delete_runtime_env()

    def _cache_limited_failure(self, env: str, failure: CreatedEnvResult) -> None:
        failures = self._limited_setup_failures.setdefault(env, {})
        failures[failure.checked_controllers] = failure

        def expire():
            failures.pop(failure.checked_controllers, None)
            # A successful setup may have replaced this set of failures.
            if not failures and self._limited_setup_failures.get(env) is failures:
                del self._limited_setup_failures[env]

        asyncio.get_running_loop().call_later(
            runtime_env_consts.BAD_RUNTIME_ENV_CACHE_TTL_SECONDS, expire
        )

    async def _validate_worker_limits(self, limits, timeout) -> FrozenSet[str]:
        if not (limits.cpu_period_us or limits.cpu_quota_us or limits.memory_bytes):
            return frozenset()
        validate_worker_resource_limits(
            limits.cpu_period_us, limits.cpu_quota_us, limits.memory_bytes
        )
        cpu, memory = bool(limits.cpu_quota_us), bool(limits.memory_bytes)
        key = (cpu, memory)
        check = self._podman_checks.get(key)
        if check is None:

            def forget_failure(task):
                if task.cancelled() or task.exception() is not None:
                    del self._podman_checks[key]

            check = asyncio.create_task(
                validate_worker_resource_limits_support(cpu=cpu, memory=memory)
            )
            self._podman_checks[key] = check
            check.add_done_callback(forget_failure)
        # One cancelled request must not cancel the probe for other workers.
        try:
            await asyncio.wait_for(asyncio.shield(check), timeout)
        except asyncio.TimeoutError as exc:
            raise RuntimeError(
                f"Podman check exceeded setup_timeout_seconds={timeout}."
            ) from exc
        return frozenset(
            name for name, needed in (("cpu", cpu), ("memory", memory)) if needed
        )

    async def GetOrCreateRuntimeEnv(self, request):
        # Log only this copy: the serialized env carries `env_vars` values.
        redacted_serialized_env = redact_serialized_runtime_env(
            request.serialized_runtime_env
        )
        self._logger.debug(
            f"Got request from {request.source_process} to increase "
            f"reference for runtime env: {redacted_serialized_env}."
        )
        is_raylet_worker_request = request.source_process == "raylet"
        request_start = time.monotonic()

        async def _attach_fork_server_socket(
            base_context_str: str,
            budget_start: float,
            timeout_seconds: Optional[float],
        ) -> str:
            if not (is_raylet_worker_request and self._fork_server_manager.enabled):
                return base_context_str
            deadline = (
                None if timeout_seconds is None else budget_start + timeout_seconds
            )
            ctx = RuntimeEnvContext.deserialize(base_context_str)
            ctx.fork_server_socket_path = (
                await self._fork_server_manager.resolve_socket(
                    serialized_env,
                    runtime_env,
                    ctx,
                    self._logger,
                    setup_deadline=deadline,
                )
            )
            return (
                ctx.serialize()
                if ctx.fork_server_socket_path is not None
                else base_context_str
            )

        def _recover_failed_ref() -> None:
            nonlocal raylet_ref_held, ref_table_held
            if raylet_ref_held:
                self._fork_server_manager.on_raylet_ref_removed(serialized_env)
                raylet_ref_held = False
            if ref_table_held:
                ref_table_held = False
                self._reference_table.decrease_reference(
                    runtime_env, serialized_env, request.source_process
                )

        async def _setup_runtime_env(
            runtime_env: RuntimeEnv,
            runtime_env_config: RuntimeEnvConfig,
        ) -> RuntimeEnvContext:
            log_files = runtime_env_config.get("log_files", [])
            # Use a separate logger scoped to this setup. Its file handles are
            # released when the setup exits (on success, failure, timeout, and
            # cancellation alike), not kept for the lifetime of the job.
            with self._setup_logger_factory.setup_logger(
                request.job_id.decode(), log_files
            ) as per_job_logger:
                context = RuntimeEnvContext(env_vars=dict(runtime_env.env_vars()))

                # Warn about unrecognized fields in the runtime env.
                for name, _ in runtime_env.plugins():
                    if name not in self._plugin_manager.plugins:
                        per_job_logger.warning(
                            f"runtime_env field {name} is not recognized by "
                            "Ray and will be ignored.  In the future, unrecognized "
                            "fields in the runtime_env will raise an exception."
                        )

                # Creates each runtime env URI by their priority. `working_dir` is
                # special because it needs to be created before other plugins. All
                # other plugins are created in the priority order (smaller priority
                # value -> earlier to create), with a special environment variable
                # being set to the working dir.
                # ${RAY_RUNTIME_ENV_CREATE_WORKING_DIR}

                # First create working dir...
                working_dir_ctx = self._plugin_manager.plugins[WorkingDirPlugin.name]
                await create_for_plugin_if_needed(
                    runtime_env,
                    working_dir_ctx.class_instance,
                    working_dir_ctx.uri_cache,
                    context,
                    per_job_logger,
                )

                # Then within the working dir, create the other plugins.
                working_dir_uri_or_none = runtime_env.working_dir_uri()
                with self._working_dir_plugin.with_working_dir_env(
                    working_dir_uri_or_none
                ):
                    """Run setup for each plugin unless it has already been cached."""
                    for (
                        plugin_setup_context
                    ) in self._plugin_manager.sorted_plugin_setup_contexts():
                        plugin = plugin_setup_context.class_instance
                        if controllers and plugin is self._image_uri_plugin:
                            plugin = plugin.with_limit_checks(controllers)
                        if plugin.name != WorkingDirPlugin.name:
                            uri_cache = plugin_setup_context.uri_cache
                            await create_for_plugin_if_needed(
                                runtime_env, plugin, uri_cache, context, per_job_logger
                            )

                return context

        async def _create_runtime_env_with_retry(
            runtime_env: RuntimeEnv,
            setup_timeout_seconds: Optional[float],
            runtime_env_config: RuntimeEnvConfig,
        ) -> Tuple[bool, Optional[str], Optional[str], float, bool]:
            """Create runtime env with retry times. This function won't raise exceptions."""
            self._logger.info(
                f"Creating runtime env: {redacted_serialized_env} "
                f"with timeout "
                f"{setup_timeout_seconds} seconds."
            )
            num_retries = runtime_env_consts.RUNTIME_ENV_RETRY_TIMES
            error_message = None
            timed_out = False
            base_serialized_context = None
            attempt_start = time.monotonic()
            for i in range(num_retries):
                # Only sleep when retrying.
                if i != 0:
                    await asyncio.sleep(
                        runtime_env_consts.RUNTIME_ENV_RETRY_INTERVAL_MS / 1000
                    )

                try:
                    attempt_start = time.monotonic()
                    runtime_env_setup_task = _setup_runtime_env(
                        runtime_env, runtime_env_config
                    )
                    runtime_env_context = await asyncio.wait_for(
                        runtime_env_setup_task, timeout=setup_timeout_seconds
                    )
                    runtime_env_context.fork_server_socket_path = None
                    base_serialized_context = runtime_env_context.serialize()
                    error_message = None
                    break
                except Exception as e:
                    err_msg = (
                        "Failed to create runtime env " f"{redacted_serialized_env}."
                    )
                    self._logger.exception(err_msg)
                    error_message = "".join(
                        traceback.format_exception(type(e), e, e.__traceback__)
                    )
                    timed_out = isinstance(e, asyncio.TimeoutError)
                    if timed_out:
                        hint = (
                            f"Failed to install runtime_env within the "
                            f"timeout of {setup_timeout_seconds} seconds. Consider "
                            "increasing the timeout in the runtime_env config. "
                            "For example: \n"
                            '    runtime_env={"config": {"setup_timeout_seconds":'
                            " 1800}, ...}\n"
                            "If not provided, the default timeout is "
                            f"{DEFAULT_RUNTIME_ENV_TIMEOUT_SECONDS} seconds. "
                        )
                        error_message = hint + error_message

            if error_message:
                self._logger.error(
                    "runtime_env creation failed %d times, giving up.",
                    num_retries,
                )
                return False, None, error_message, attempt_start, timed_out
            else:
                return True, base_serialized_context, None, attempt_start, False

        try:
            serialized_env = request.serialized_runtime_env
            runtime_env = RuntimeEnv.deserialize(serialized_env)
        except Exception as e:
            self._logger.exception(
                f"[Increase] Failed to parse runtime env: {redacted_serialized_env}"
            )

            error_message = "".join(
                traceback.format_exception(type(e), e, e.__traceback__)
            )

            return runtime_env_agent_pb2.GetOrCreateRuntimeEnvReply(
                status=runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED,
                error_message=f"{self._node_prefix}{error_message}",
            )

        # A bad worker request must not trigger an image pull or cache a failure
        # for other workers sharing this runtime env.
        try:
            runtime_env_config = RuntimeEnvConfig.from_proto(request.runtime_env_config)
            timeout = runtime_env_config["setup_timeout_seconds"]
            setup_timeout_seconds = None if timeout == -1 else timeout
            check_start = time.monotonic()
            controllers = await self._validate_worker_limits(
                request.worker_resource_limits, setup_timeout_seconds
            )
            check_duration = time.monotonic() - check_start
        except (ValueError, RuntimeError) as e:
            return runtime_env_agent_pb2.GetOrCreateRuntimeEnvReply(
                status=runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED,
                error_message=f"{self._node_prefix}{e}",
            )

        # Increase reference
        self._reference_table.increase_reference(
            runtime_env, serialized_env, request.source_process
        )
        ref_table_held = True
        raylet_ref_held = is_raylet_worker_request
        if is_raylet_worker_request:
            self._fork_server_manager.on_raylet_ref_added(serialized_env)

        if serialized_env not in self._env_locks:
            # async lock to prevent the same env being concurrently installed
            self._env_locks[serialized_env] = asyncio.Lock()

        try:
            async with self._env_locks[serialized_env]:
                result = self._env_cache.get(serialized_env)
                if result is None and controllers:
                    result = self._limited_setup_failures.get(serialized_env, {}).get(
                        controllers
                    )
                # Eager installation may have discovered the image without
                # exercising the controllers needed by this worker.
                if result and (
                    not result.success or controllers <= result.checked_controllers
                ):
                    if result.success:
                        base_serialized_context = result.result
                        budget_start = request_start
                        from_cache = True
                    else:
                        error_message = result.result
                        self._logger.info(
                            "Runtime env already failed. "
                            f"Env: {redacted_serialized_env}, "
                            f"err: {error_message}"
                        )
                        _recover_failed_ref()
                        return runtime_env_agent_pb2.GetOrCreateRuntimeEnvReply(
                            status=runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED,
                            error_message=f"{self._node_prefix}{error_message}",
                        )
                else:
                    if SLEEP_FOR_TESTING_S:
                        self._logger.info(f"Sleeping for {SLEEP_FOR_TESTING_S}s.")
                        time.sleep(int(SLEEP_FOR_TESTING_S))

                    # Charge the Podman check, excluding time waiting for the env lock.
                    if controllers and setup_timeout_seconds is not None:
                        setup_timeout_seconds = max(
                            0, setup_timeout_seconds - check_duration
                        )
                    start = time.perf_counter()
                    (
                        successful,
                        base_serialized_context,
                        error_message,
                        budget_start,
                        timed_out,
                    ) = await _create_runtime_env_with_retry(
                        runtime_env,
                        setup_timeout_seconds,
                        runtime_env_config,
                    )
                    creation_time_ms = int(
                        round((time.perf_counter() - start) * 1000, 0)
                    )
                    if not successful:
                        _recover_failed_ref()
                    if successful and result:
                        result.checked_controllers |= controllers
                        base_serialized_context = result.result
                    elif result is None:
                        created = CreatedEnvResult(
                            successful,
                            base_serialized_context if successful else error_message,
                            creation_time_ms,
                            controllers,
                        )
                        if successful or not controllers:
                            self._limited_setup_failures.pop(serialized_env, None)
                            self._env_cache[serialized_env] = created
                        elif not timed_out:
                            self._cache_limited_failure(serialized_env, created)
                    if not successful:
                        return runtime_env_agent_pb2.GetOrCreateRuntimeEnvReply(
                            status=runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED,
                            error_message=f"{self._node_prefix}{error_message}",
                        )
                    from_cache = False

            # Apply limits only to this reply, leaving the cached base context intact.
            try:
                worker_context = _apply_worker_resource_limits(
                    request, base_serialized_context
                )
            except Exception as e:
                self._logger.exception(
                    "Failed to apply per-worker container resource limits."
                )
                _recover_failed_ref()
                return runtime_env_agent_pb2.GetOrCreateRuntimeEnvReply(
                    status=runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED,
                    error_message=f"{self._node_prefix}{e}",
                )

            # Resolve the fork server outside asyncio.wait_for and _env_locks while the
            # raylet manager reference is held.
            reply_serialized_context = await _attach_fork_server_socket(
                worker_context, budget_start, setup_timeout_seconds
            )
            if from_cache:
                self._logger.info(
                    "Runtime env already created "
                    f"successfully. Env: {redacted_serialized_env}, "
                    f"context: {redact_serialized_runtime_env(reply_serialized_context)}"
                )
            else:
                self._logger.info(
                    "Successfully created runtime env: %s, context: %s",
                    redacted_serialized_env,
                    redact_serialized_runtime_env(reply_serialized_context),
                )
            raylet_ref_held = False
            ref_table_held = False
            return runtime_env_agent_pb2.GetOrCreateRuntimeEnvReply(
                status=runtime_env_agent_pb2.AGENT_RPC_STATUS_OK,
                serialized_runtime_env_context=reply_serialized_context,
            )
        except BaseException:
            try:
                _recover_failed_ref()
            except Exception:
                self._logger.warning(
                    "Failed to recover runtime env reference after error for %s.",
                    redacted_serialized_env,
                    exc_info=True,
                )
            raise

    async def DeleteRuntimeEnvIfPossible(self, request):
        # Log only this copy: the serialized env carries `env_vars` values.
        redacted_serialized_env = redact_serialized_runtime_env(
            request.serialized_runtime_env
        )
        self._logger.info(
            f"Got request from {request.source_process} to decrease "
            f"reference for runtime env: {redacted_serialized_env}."
        )

        try:
            runtime_env = RuntimeEnv.deserialize(request.serialized_runtime_env)
        except Exception as e:
            self._logger.exception(
                f"[Decrease] Failed to parse runtime env: {redacted_serialized_env}"
            )

            error_message = "".join(
                traceback.format_exception(type(e), e, e.__traceback__)
            )

            return runtime_env_agent_pb2.GetOrCreateRuntimeEnvReply(
                status=runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED,
                error_message=f"{self._node_prefix}{error_message}",
            )

        # Drop the fork server ref before decrease_reference so a ReferenceTable
        # underflow cannot leak a live fork server.
        if request.source_process == "raylet":
            self._fork_server_manager.on_raylet_ref_removed(
                request.serialized_runtime_env
            )

        try:
            self._reference_table.decrease_reference(
                runtime_env, request.serialized_runtime_env, request.source_process
            )
        except Exception as e:
            return runtime_env_agent_pb2.DeleteRuntimeEnvIfPossibleReply(
                status=runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED,
                error_message=f"{self._node_prefix}Failed to decrement reference for runtime env for {str(e)}",
            )

        return runtime_env_agent_pb2.DeleteRuntimeEnvIfPossibleReply(
            status=runtime_env_agent_pb2.AGENT_RPC_STATUS_OK
        )

    async def GetRuntimeEnvsInfo(self, request):
        """Return the runtime env information of the node."""
        # TODO(sang): Currently, it only includes runtime_env information.
        # We should include the URI information which includes,
        # URIs
        # Caller
        # Ref counts
        # Cache information
        # Metrics (creation time & success)
        # Deleted URIs
        limit = request.limit if request.HasField("limit") else -1
        runtime_env_states = defaultdict(ProtoRuntimeEnvState)
        runtime_env_refs = self._reference_table.runtime_env_refs
        for runtime_env, ref_cnt in runtime_env_refs.items():
            runtime_env_states[runtime_env].runtime_env = runtime_env
            runtime_env_states[runtime_env].ref_cnt = ref_cnt
        for runtime_env, result in self._env_cache.items():
            runtime_env_states[runtime_env].runtime_env = runtime_env
            runtime_env_states[runtime_env].success = result.success
            if not result.success:
                runtime_env_states[runtime_env].error = result.result
            runtime_env_states[runtime_env].creation_time_ms = result.creation_time_ms

        reply = runtime_env_agent_pb2.GetRuntimeEnvsInfoReply()
        count = 0
        for runtime_env_state in runtime_env_states.values():
            if limit != -1 and count >= limit:
                break
            count += 1
            reply.runtime_env_states.append(runtime_env_state)
        reply.total = len(runtime_env_states)
        return reply
