import argparse
import asyncio
import json
import logging
import os
import signal
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack
from typing import Optional

import ray
import ray._private.ray_constants as ray_constants
import ray.dashboard.consts as dashboard_consts
import ray.dashboard.utils as dashboard_utils
from ray._common.network_utils import (
    build_address,
    get_all_interfaces_ip,
    get_localhost_ip,
    is_localhost,
)
from ray._common.utils import get_or_create_event_loop
from ray._private import logging_utils
from ray._private.gcs_passive_utils import (
    PassiveLatch,
    async_put_kv_passive_safe,
)
from ray._private.process_watcher import create_check_raylet_task
from ray._private.ray_constants import AGENT_GRPC_MAX_MESSAGE_LENGTH
from ray._private.ray_logging import setup_component_logger
from ray._raylet import (
    DASHBOARD_AGENT_LISTEN_PORT_NAME,
    METRICS_AGENT_PORT_NAME,
    METRICS_EXPORT_PORT_NAME,
    GcsClient,
    persist_port,
)
from ray.dashboard.event_loop_monitor import (
    EVENT_LOOP_MONITOR_ENABLED,
    EventLoopMonitor,
)

logger = logging.getLogger(__name__)


class DashboardAgent:
    def __init__(
        self,
        node_ip_address,
        grpc_port,
        gcs_address,
        cluster_id_hex,
        minimal,
        metrics_export_port=None,
        node_manager_port=None,
        events_export_addr=None,
        listen_port=ray_constants.DEFAULT_DASHBOARD_AGENT_LISTEN_PORT,
        disable_metrics_collection: bool = False,
        is_head: bool = False,
        enable_gpu_metrics: bool = True,
        *,  # the following are required kwargs
        object_store_name: str,
        raylet_name: str,
        log_dir: str,
        temp_dir: str,
        session_dir: str,
        session_name: str,
    ):
        """Initialize the DashboardAgent object."""
        # Public attributes are accessible for all agent modules.
        assert node_ip_address is not None
        self.ip = node_ip_address
        self.minimal = minimal

        assert gcs_address is not None
        self.gcs_address = gcs_address
        self.cluster_id_hex = cluster_id_hex

        self.temp_dir = temp_dir
        self.session_dir = session_dir
        self.log_dir = log_dir
        self.grpc_port = grpc_port
        self.metrics_export_port = metrics_export_port
        self.node_manager_port = node_manager_port
        self.events_export_addr = events_export_addr
        self.listen_port = listen_port
        self.object_store_name = object_store_name
        self.raylet_name = raylet_name
        self.node_id = os.environ["RAY_NODE_ID"]
        self.metrics_collection_disabled = disable_metrics_collection
        self.enable_gpu_metrics = enable_gpu_metrics
        self.session_name = session_name

        # grpc server is None in mininal.
        self.server = None
        # http_server is None in minimal.
        self.http_server = None
        # Event-loop stall monitor, started in run() for non-minimal agents.
        self._event_loop_monitor = None

        # Used by the agent and sub-modules.
        self.gcs_client = GcsClient(
            address=self.gcs_address,
            cluster_id=self.cluster_id_hex,
        )

        self.is_head = is_head
        self._address_passive_latch = PassiveLatch(
            "agent address",
            logger,
            action_desc_passive=(
                "GCS is in passive mode and refused the agent address registration. "
                "Retrying until this GCS is promoted."
            ),
            action_desc_promoted="GCS was promoted to leader. Registered the agent address.",
        )

        # Shared thread pool for modules to offload blocking IO off the
        # asyncio event loop. See `dashboard_consts.RAY_DASHBOARD_AGENT_TPE_MAX_WORKERS`.
        self._executor = ThreadPoolExecutor(
            max_workers=dashboard_consts.RAY_DASHBOARD_AGENT_TPE_MAX_WORKERS,
            thread_name_prefix="dashboard_agent_executor",
        )

        if not self.minimal:
            self._init_non_minimal()
        else:
            # Write -1 to indicate the service is not in use.
            persist_port(
                self.session_dir,
                self.node_id,
                METRICS_AGENT_PORT_NAME,
                -1,
            )
            # This metric export port is run by reporter module
            # which is not included in minimal mode.
            persist_port(
                self.session_dir,
                self.node_id,
                METRICS_EXPORT_PORT_NAME,
                -1,
            )

    def _init_non_minimal(self):
        from grpc import aio as aiogrpc

        from ray._common.tls_utils import add_port_to_grpc_server
        from ray._private.grpc_utils import create_grpc_server_with_interceptors
        from ray.dashboard.http_server_agent import HttpServerAgent

        # We would want to suppress deprecating warnings from aiogrpc library
        # with the usage of asyncio.get_event_loop() in python version >=3.10
        # This could be removed once https://github.com/grpc/grpc/issues/32526
        # is released, and we used higher versions of grpcio that that.
        if sys.version_info.major >= 3 and sys.version_info.minor >= 10:
            import warnings

            with warnings.catch_warnings():
                warnings.simplefilter("ignore", category=DeprecationWarning)
                aiogrpc.init_grpc_aio()
        else:
            aiogrpc.init_grpc_aio()

        self.server = create_grpc_server_with_interceptors(
            asynchronous=True,
            options=(
                ("grpc.so_reuseport", 0),
                (
                    "grpc.max_send_message_length",
                    AGENT_GRPC_MAX_MESSAGE_LENGTH,
                ),  # noqa
                (
                    "grpc.max_receive_message_length",
                    AGENT_GRPC_MAX_MESSAGE_LENGTH,
                ),
            ),  # noqa
        )

        grpc_ip = (
            get_localhost_ip() if is_localhost(self.ip) else get_all_interfaces_ip()
        )
        self.grpc_port = add_port_to_grpc_server(
            self.server, build_address(grpc_ip, self.grpc_port)
        )

        persist_port(
            self.session_dir,
            self.node_id,
            METRICS_AGENT_PORT_NAME,
            self.grpc_port,
        )
        logger.info(
            "Dashboard agent grpc address: %s",
            build_address(self.ip, self.grpc_port),
        )

        # If the agent is not minimal it should start the http server
        # to communicate with the dashboard in a head node.
        # Http server is not started in the minimal version because
        # it requires additional dependencies that are not
        # included in the minimal ray package.
        self.http_server = HttpServerAgent(self.ip, self.listen_port)

    def _load_modules(self):
        """Load dashboard agent modules."""
        modules = []
        agent_cls_list = dashboard_utils.get_all_modules(
            dashboard_utils.DashboardAgentModule
        )
        for cls in agent_cls_list:
            logger.info(
                "Loading %s: %s", dashboard_utils.DashboardAgentModule.__name__, cls
            )
            c = cls(self)
            modules.append(c)
        logger.info("Loaded %d modules.", len(modules))
        return modules

    @property
    def http_session(self):
        assert (
            self.http_server
        ), "Accessing unsupported API (HttpServerAgent) in a minimal ray."
        return self.http_server.http_session

    def get_node_id(self) -> str:
        return self.node_id

    async def _put_agent_address(self, http_port: int, grpc_port: int) -> bool:
        """Publish this agent's address under both of the keys that resolve it.

        DASHBOARD_AGENT_ADDR_NODE_ID_PREFIX: <node_id> -> (ip, http_port, grpc_port)
        DASHBOARD_AGENT_ADDR_IP_PREFIX: <ip> -> (node_id, http_port, grpc_port)

        Returns whether the write landed, i.e. was not refused as passive. The
        write is attempted rather than predicted with is_gcs_leader(): it has to
        happen anyway, so its answer is a leadership probe that costs nothing.
        """
        return await async_put_kv_passive_safe(
            self.gcs_client,
            f"{dashboard_consts.DASHBOARD_AGENT_ADDR_NODE_ID_PREFIX}{self.node_id}",
            json.dumps([self.ip, http_port, grpc_port]),
            overwrite=True,
            namespace=ray_constants.KV_NAMESPACE_DASHBOARD,
        ) and await async_put_kv_passive_safe(
            self.gcs_client,
            f"{dashboard_consts.DASHBOARD_AGENT_ADDR_IP_PREFIX}{self.ip}",
            json.dumps([self.node_id, http_port, grpc_port]),
            overwrite=True,
            namespace=ray_constants.KV_NAMESPACE_DASHBOARD,
        )

    async def _register_agent_address(
        self, http_port: int, grpc_port: int
    ) -> Optional[asyncio.Task]:
        """Publish this agent's address, handing a refused write to a retry task."""
        if await self._put_agent_address(http_port, grpc_port):
            return None
        # A passive head's agent talks to its own passive GCS, which refuses the
        # write.
        self._address_passive_latch.note_passive()
        return asyncio.create_task(self._retry_agent_address(http_port, grpc_port))

    async def _retry_agent_address(self, http_port: int, grpc_port: int):
        """Re-attempt the registration until the local GCS stops refusing it."""
        while not await self._put_agent_address(http_port, grpc_port):
            await asyncio.sleep(dashboard_consts.GCS_REGISTER_RETRY_INTERVAL_S)
        self._address_passive_latch.promoted()

    async def run(self):
        async with AsyncExitStack() as cleanup:
            # Keep the pool available until HTTP requests have drained, even
            # when startup fails or a module is cancelled.
            cleanup.callback(self._executor.shutdown, wait=False)
            await self._run(cleanup)

    async def _run(self, cleanup: AsyncExitStack):
        # Start a grpc asyncio server.
        if self.server:
            await self.server.start()

        modules = self._load_modules()

        launch_http_server = True
        if self.http_server:
            cleanup.push_async_callback(self.http_server.cleanup)
            try:
                await self.http_server.start(modules)
                # listen_port can be 0 for dynamic port assignment. get the actual bound port.
                self.listen_port = self.http_server.http_port
            except Exception as e:
                # TODO(kevin85421): We should fail the agent if the HTTP server
                # fails to start to avoid hiding the root cause. However,
                # agent processes are not cleaned up correctly after some tests
                # finish. If we fail the agent, the CI will always fail until
                # we fix the leak.
                logger.exception(
                    f"Failed to start HTTP server with exception: {e}. "
                    "The agent will stay alive but the HTTP service will be disabled.",
                )
                launch_http_server = False

        # If the HTTP server fails to start or is not launched, we should
        # persist -1 to indicate that the service is not available.
        persist_port(
            self.session_dir,
            self.node_id,
            DASHBOARD_AGENT_LISTEN_PORT_NAME,
            self.listen_port if self.http_server and launch_http_server else -1,
        )

        retry_task = None
        if launch_http_server:
            # Writes agent address to kv.
            # -1 should indicate that http server is not started.
            http_port = -1 if not self.http_server else self.http_server.http_port
            grpc_port = -1 if not self.server else self.grpc_port
            retry_task = await self._register_agent_address(http_port, grpc_port)

        tasks = [m.run(self.server) for m in modules]
        if retry_task is not None:
            tasks.append(retry_task)

        if sys.platform not in ["win32", "cygwin"]:

            def callback(msg):
                logger.info(
                    f"Terminated Raylet: ip={self.ip}, node_id={self.node_id}. {msg}"
                )

            check_parent_task = create_check_raylet_task(
                self.log_dir, self.gcs_client, callback, loop
            )
            tasks.append(check_parent_task)

        if self.server:
            tasks.append(self.server.wait_for_termination())
        else:

            async def wait_forever():
                while True:
                    await asyncio.sleep(3600)

            tasks.append(wait_forever())

        # Watch the serving event loop for stalls while the module tasks run;
        # this loop also handles job submission and metric/event export.
        # Started here (not during startup) so slow module loading isn't misread
        # as a stall. Not started for minimal agents; opt in elsewhere with
        # RAY_DASHBOARD_AGENT_LOOP_MONITOR_ENABLED=1.
        if not self.minimal and EVENT_LOOP_MONITOR_ENABLED:
            self._event_loop_monitor = EventLoopMonitor()
            cleanup.callback(self._event_loop_monitor.stop)
            self._event_loop_monitor.start()

        await asyncio.gather(*tasks)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Dashboard agent.")
    parser.add_argument(
        "--node-id",
        required=True,
        type=str,
        help="the unique ID of this node.",
    )
    parser.add_argument(
        "--node-ip-address",
        required=True,
        type=str,
        help="the IP address of this node.",
    )
    parser.add_argument(
        "--gcs-address", required=True, type=str, help="The address (ip:port) of GCS."
    )
    parser.add_argument(
        "--cluster-id-hex",
        required=True,
        type=str,
        help="The cluster id in hex.",
    )
    parser.add_argument(
        "--metrics-export-port",
        required=True,
        type=int,
        help="The port to expose metrics through Prometheus.",
    )
    parser.add_argument(
        "--grpc-port",
        required=True,
        type=int,
        help="The port on which the dashboard agent will receive GRPCs.",
    )
    parser.add_argument(
        "--node-manager-port",
        required=True,
        type=int,
        help="The port to use for starting the node manager",
    )
    parser.add_argument(
        "--object-store-name",
        required=True,
        type=str,
        default=None,
        help="The socket name of the plasma store",
    )
    parser.add_argument(
        "--listen-port",
        required=False,
        type=int,
        default=ray_constants.DEFAULT_DASHBOARD_AGENT_LISTEN_PORT,
        help="Port for HTTP server to listen on",
    )
    parser.add_argument(
        "--raylet-name",
        required=True,
        type=str,
        default=None,
        help="The socket path of the raylet process",
    )
    parser.add_argument(
        "--logging-level",
        required=False,
        type=lambda s: logging.getLevelName(s.upper()),
        default=ray_constants.LOGGER_LEVEL,
        choices=ray_constants.LOGGER_LEVEL_CHOICES,
        help=ray_constants.LOGGER_LEVEL_HELP,
    )
    parser.add_argument(
        "--logging-format",
        required=False,
        type=str,
        default=ray_constants.LOGGER_FORMAT,
        help=ray_constants.LOGGER_FORMAT_HELP,
    )
    parser.add_argument(
        "--logging-filename",
        required=False,
        type=str,
        default=dashboard_consts.DASHBOARD_AGENT_LOG_FILENAME,
        help="Specify the name of log file, "
        'log to stdout if set empty, default is "{}".'.format(
            dashboard_consts.DASHBOARD_AGENT_LOG_FILENAME
        ),
    )
    parser.add_argument(
        "--logging-rotate-bytes",
        required=True,
        type=int,
        help="Specify the max bytes for rotating log file.",
    )
    parser.add_argument(
        "--logging-rotate-backup-count",
        required=True,
        type=int,
        help="Specify the backup count of rotated log file.",
    )
    parser.add_argument(
        "--log-dir",
        required=True,
        type=str,
        default=None,
        help="Specify the path of log directory.",
    )
    parser.add_argument(
        "--temp-dir",
        required=True,
        type=str,
        default=None,
        help="Specify the path of the temporary directory use by Ray process.",
    )
    parser.add_argument(
        "--session-dir",
        required=True,
        type=str,
        default=None,
        help="Specify the path of this session.",
    )

    parser.add_argument(
        "--minimal",
        action="store_true",
        help=(
            "Minimal agent only contains a subset of features that don't "
            "require additional dependencies installed when ray is installed "
            "by `pip install 'ray[default]'`."
        ),
    )
    parser.add_argument(
        "--disable-metrics-collection",
        action="store_true",
        help=("If this arg is set, metrics report won't be enabled from the agent."),
    )
    parser.add_argument(
        "--enable-gpu-metrics",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Enable GPU metric collection in the dashboard agent.",
    )
    parser.add_argument(
        "--head",
        action="store_true",
        help="Whether this node is the head node.",
    )
    parser.add_argument(
        "--session-name",
        required=False,
        type=str,
        default=None,
        help="The current Ray session name.",
    )
    parser.add_argument(
        "--stdout-filepath",
        required=False,
        type=str,
        default="",
        help="The filepath to dump dashboard agent stdout.",
    )
    parser.add_argument(
        "--stderr-filepath",
        required=False,
        type=str,
        default="",
        help="The filepath to dump dashboard agent stderr.",
    )

    args = parser.parse_args()

    try:
        # Disable log rotation for windows platform.
        logging_rotation_bytes = (
            args.logging_rotate_bytes if sys.platform != "win32" else 0
        )
        logging_rotation_backup_count = (
            args.logging_rotate_backup_count if sys.platform != "win32" else 1
        )

        logger = setup_component_logger(
            logging_level=args.logging_level,
            logging_format=args.logging_format,
            log_dir=args.log_dir,
            filename=args.logging_filename,
            max_bytes=logging_rotation_bytes,
            backup_count=logging_rotation_backup_count,
        )

        # Setup stdout/stderr redirect files if redirection enabled.
        logging_utils.redirect_stdout_stderr_if_needed(
            args.stdout_filepath,
            args.stderr_filepath,
            logging_rotation_bytes,
            logging_rotation_backup_count,
        )

        # Initialize event loop, see Dashboard init code for caveat
        # w.r.t grpc server init in the DashboardAgent initializer.
        loop = get_or_create_event_loop()

        agent = DashboardAgent(
            args.node_ip_address,
            args.grpc_port,
            args.gcs_address,
            args.cluster_id_hex,
            args.minimal,
            temp_dir=args.temp_dir,
            session_dir=args.session_dir,
            log_dir=args.log_dir,
            metrics_export_port=args.metrics_export_port,
            node_manager_port=args.node_manager_port,
            listen_port=args.listen_port,
            object_store_name=args.object_store_name,
            raylet_name=args.raylet_name,
            disable_metrics_collection=args.disable_metrics_collection,
            is_head=args.head,
            enable_gpu_metrics=args.enable_gpu_metrics,
            session_name=args.session_name,
        )

        ray._raylet.setproctitle(ray_constants.AGENT_PROCESS_TYPE_DASHBOARD_AGENT)

        def sigterm_handler():
            logger.warning("Exiting with SIGTERM immediately...")
            # Exit code 0 will be considered as an expected shutdown
            os._exit(signal.SIGTERM)

        if sys.platform != "win32":
            # TODO(rickyyx): we currently do not have any logic for actual
            # graceful termination in the agent. Most of the underlying
            # async tasks run by the agent head doesn't handle CancelledError.
            # So a truly graceful shutdown is not trivial w/o much refactoring.
            # Re-open the issue: https://github.com/ray-project/ray/issues/25518
            # if a truly graceful shutdown is required.
            loop.add_signal_handler(signal.SIGTERM, sigterm_handler)

        loop.run_until_complete(agent.run())
    except Exception:
        logger.exception("Agent is working abnormally. It will exit immediately.")
        exit(1)
