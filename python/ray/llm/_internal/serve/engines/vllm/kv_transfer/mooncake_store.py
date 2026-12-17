"""Backend for vLLM's MooncakeStoreConnector: a Mooncake KV store shared by every engine.

``setup()`` runs in each replica before its engine starts. With ``mooncake_store`` in the
connector's ``kv_connector_extra_config``, it gets or creates the cluster's ``mooncake_master``
in a detached actor on the head node, writes the engine's store config with the master's
address to ``MOONCAKE_CONFIG_PATH`` (the path already set, or a new one), and, in standalone-store mode (``client`` set), starts
the node's ``mooncake_client`` under a supervisor and points the engine at it with
``MOONCAKE_PREFERRED_SEGMENT``. Without ``mooncake_store`` the store is managed outside Ray
and ``setup()`` does nothing.

Example ``kv_connector_extra_config``::

    mooncake_store:
      protocol: rdma                     # vLLM store config, passed through
      local_buffer_size: 4GB
      client:                            # standalone-store mode; omit for embedded mode
        port: 50053
        global_segment_size: 800GB
        offload_path: /mnt/kv-ssd/mooncake
        offload_size_bytes: 1000000000000
"""

import fcntl
import os
import signal
import threading
import time
from typing import Any, Dict

import ray
from ray.llm._internal.serve.engines.vllm.kv_transfer import mooncake_supervisor
from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
    BaseConnectorBackend,
    DefaultPDProtocolMixin,
)
from ray.llm._internal.serve.observability.logging import get_logger
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy

logger = get_logger(__name__)

CONFIG_KEY = "mooncake_store"
MASTER_ACTOR = "mooncake_master"
MASTER_NAMESPACE = "_ray_serve_llm_mooncake"
DEFAULT_MASTER_PORT = 50051
MASTER_START_TIMEOUT_S = 120
STATE_DIR = "/tmp/ray_serve_llm_mooncake"
# Allocating and registering a pool of hundreds of GB takes minutes.
CLIENT_START_TIMEOUT_S = 900
# vLLM's MooncakeStoreConfig fields, passed through to the engine's config.
STORE_FIELDS = (
    "metadata_server",
    "protocol",
    "device_name",
    "device_name_per_gpu",
    "local_buffer_size",
    "global_segment_size",
    "enable_offload",
    "tenant_id",
)
STORE_DEFAULTS = {
    "metadata_server": "P2PHANDSHAKE",
    "protocol": "rdma",
    "device_name": "",
}


def _mooncake_binary(name: str) -> str:
    import mooncake

    return os.path.join(os.path.dirname(mooncake.__file__), name)


def _logs_dir() -> str:
    return ray._private.worker._global_node.get_logs_dir_path()


class _MasterServer:
    """mooncake_master on the head node, supervised from a thread of a detached actor."""

    def __init__(self, port: int, enable_offload: bool):
        self.host = ray.util.get_node_ip_address()
        self.port = port
        self.log = os.path.join(_logs_dir(), "mooncake_master.log")
        self.status = os.path.join(_logs_dir(), "mooncake_master.status.json")
        supervisor = mooncake_supervisor.Supervisor(
            [
                _mooncake_binary("mooncake_master"),
                f"--port={port}",
                f"--enable_offload={str(enable_offload).lower()}",
            ],
            self.host,
            port,
            self.log,
            self.status,
        )
        threading.Thread(
            target=supervisor.run, daemon=True, name="mooncake-master"
        ).start()

    def address(self) -> str:
        mooncake_supervisor.wait_listening(
            self.host,
            self.port,
            MASTER_START_TIMEOUT_S,
            self.status,
            self.log,
            "mooncake_master",
        )
        return f"{self.host}:{self.port}"


def get_or_create_master(port: int, enable_offload: bool) -> str:
    """Returns the address of the cluster's mooncake_master, starting it on the head node."""
    master = (
        ray.remote(_MasterServer)
        .options(
            name=MASTER_ACTOR,
            namespace=MASTER_NAMESPACE,
            lifetime="detached",
            get_if_exists=True,
            num_cpus=0,
            max_restarts=-1,
            max_task_retries=-1,
            max_concurrency=64,
            resources={"node:__internal_head__": 0.001},
            # Replicas run in placement groups that capture child actors; the master runs
            # outside them, on the head node.
            scheduling_strategy=PlacementGroupSchedulingStrategy(placement_group=None),
        )
        .remote(port, enable_offload)
    )
    return ray.get(master.address.remote())


def ensure_client(
    host: str, master: str, store: Dict[str, Any], client: Dict[str, Any]
) -> str:
    """Makes sure this node's mooncake_client runs against ``master`` and returns its segment
    once it listens.

    The client's supervisor is detached from this worker and lives until the node stops.
    Only starting it holds the node's lock, so the other engines on the node wait for the
    same client instead of starting more. A new supervisor replaces the old one when none
    runs, when the master moved, or when the client keeps failing to start.
    """
    os.makedirs(STATE_DIR, exist_ok=True)
    port = int(client["port"])
    status = os.path.join(STATE_DIR, "client.status.json")
    log = os.path.join(_logs_dir(), "mooncake_client.log")
    with open(os.path.join(STATE_DIR, "client.lock"), "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = mooncake_supervisor.read_json(status) or {}
        running = mooncake_supervisor.alive(state.get("pid"))
        if (
            not running
            or state.get("identity") != master
            or state.get("fast_exits", 0) >= mooncake_supervisor.FAST_EXIT_LIMIT
        ):
            if running:
                os.killpg(state["pid"], signal.SIGTERM)
            spec = {
                "argv": [
                    _mooncake_binary("mooncake_client"),
                    f"--host={host}",
                    f"--port={port}",
                    f"--master_server_address={master}",
                    f"--metadata_server={store['metadata_server']}",
                    f"--protocol={store['protocol']}",
                    f"--device_names={store.get('device_name', '')}",
                    f"--global_segment_size={client['global_segment_size']}",
                    f"--threads={client.get('threads', 8)}",
                ],
                "host": host,
                "port": port,
                "log": log,
                "status": status,
                "identity": master,
                "previous_pid": state.get("child_pid"),
            }
            if client.get("offload_path"):
                spec["offload"] = {
                    "path": client["offload_path"],
                    "size_bytes": client["offload_size_bytes"],
                }
            spec_path = os.path.join(STATE_DIR, "client.spec.json")
            mooncake_supervisor.write_json(spec_path, spec)
            # A fresh status, so waiters do not read the previous supervisor's.
            mooncake_supervisor.write_json(status, {})
            mooncake_supervisor.spawn(spec_path)
            deadline = time.monotonic() + 30
            while not mooncake_supervisor.alive(
                (mooncake_supervisor.read_json(status) or {}).get("pid")
            ):
                if time.monotonic() > deadline:
                    raise RuntimeError(
                        "mooncake_client supervisor did not start:\n"
                        + mooncake_supervisor.log_tail(log)
                    )
                time.sleep(0.2)
    mooncake_supervisor.wait_listening(
        host, port, CLIENT_START_TIMEOUT_S, status, log, "mooncake_client"
    )
    return f"{host}:{port}"


class MooncakeStoreConnectorBackend(DefaultPDProtocolMixin, BaseConnectorBackend):
    def setup(self) -> None:
        """Connects this replica's engine to the cluster's Mooncake store.

        Raises:
            RuntimeError: If mooncake_master or the node's mooncake_client fails to start.
        """
        options = self.kv_transfer_config.get("kv_connector_extra_config", {}).get(
            CONFIG_KEY
        )
        if options is None:
            return
        client = options.get("client")
        store = {
            **STORE_DEFAULTS,
            **{k: options[k] for k in STORE_FIELDS if k in options},
        }
        if client is not None:
            store.update(mode="standalone-store", global_segment_size=0)
        master = options.get("master_server_address") or get_or_create_master(
            int(options.get("master_port", DEFAULT_MASTER_PORT)),
            bool(store.get("enable_offload")),
        )
        store["master_server_address"] = master
        if client is not None:
            os.environ["MOONCAKE_PREFERRED_SEGMENT"] = ensure_client(
                ray.util.get_node_ip_address(), master, store, client
            )
        # A path set in the deployment's runtime_env reaches every engine process; otherwise
        # the engine inherits it from this process.
        path = os.environ.get("MOONCAKE_CONFIG_PATH") or os.path.join(
            STATE_DIR, f"store-{os.getpid()}.json"
        )
        os.makedirs(os.path.dirname(path), exist_ok=True)
        mooncake_supervisor.write_json(path, store)
        os.environ["MOONCAKE_CONFIG_PATH"] = path
        logger.info(f"Mooncake store master {master}, config {path}")
