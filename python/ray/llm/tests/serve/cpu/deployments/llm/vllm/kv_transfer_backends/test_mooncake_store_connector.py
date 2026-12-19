import collections
import json
import os
import signal
import socket
import stat
import sys
import time
from unittest.mock import patch

import pytest

from ray.llm._internal.serve.engines.vllm.kv_transfer import (
    mooncake_store,
    mooncake_supervisor,
)
from ray.llm._internal.serve.engines.vllm.kv_transfer.factory import (
    KVConnectorBackendFactory,
)
from ray.llm._internal.serve.engines.vllm.kv_transfer.mooncake_store import (
    MooncakeStoreConnectorBackend,
)
from ray.serve.llm import LLMConfig

_Usage = collections.namedtuple("_Usage", "total used free")
MASTER = "10.0.0.1:50051"
NODE_IP = "10.0.0.2"


def _llm_config(kv_transfer_config: dict) -> LLMConfig:
    return LLMConfig(
        model_loading_config=dict(model_id="Qwen/Qwen3-0.6B"),
        engine_kwargs=dict(kv_transfer_config=kv_transfer_config),
    )


def _store_config(options) -> dict:
    extra = {"save_decode_cache": True}
    if options is not None:
        extra["mooncake_store"] = options
    return dict(
        kv_connector="MooncakeStoreConnector",
        kv_role="kv_both",
        kv_connector_extra_config=extra,
    )


@pytest.fixture
def state_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(mooncake_store, "STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(mooncake_store, "_logs_dir", lambda: str(tmp_path))
    monkeypatch.delenv("MOONCAKE_CONFIG_PATH", raising=False)
    monkeypatch.delenv("MOONCAKE_PREFERRED_SEGMENT", raising=False)
    return tmp_path


@pytest.fixture
def cluster():
    """Stands in for the master actor and the node's client."""
    with patch.object(
        mooncake_store, "get_or_create_master", return_value=MASTER
    ) as master, patch.object(
        mooncake_store, "ensure_client", return_value=f"{NODE_IP}:50053"
    ) as client, patch.object(
        mooncake_store.ray.util, "get_node_ip_address", return_value=NODE_IP
    ):
        yield master, client


def _engine_config() -> dict:
    with open(os.environ["MOONCAKE_CONFIG_PATH"]) as f:
        return json.load(f)


def test_factory_resolves_backend():
    assert (
        KVConnectorBackendFactory.get_backend_class("MooncakeStoreConnector")
        is MooncakeStoreConnectorBackend
    )


def test_setup_without_options_leaves_store_to_the_user(state_dir, cluster):
    MooncakeStoreConnectorBackend(_llm_config(_store_config(None))).setup()
    assert "MOONCAKE_CONFIG_PATH" not in os.environ
    cluster[0].assert_not_called()


@pytest.mark.parametrize(
    "options, expected, segment",
    [
        (
            {"global_segment_size": "32GB", "enable_offload": True},
            {
                "global_segment_size": "32GB",
                "enable_offload": True,
                "master_server_address": MASTER,
                "metadata_server": "P2PHANDSHAKE",
                "protocol": "rdma",
                "device_name": "",
            },
            None,
        ),
        (
            {
                "protocol": "tcp",
                "local_buffer_size": "4GB",
                "client": {"port": 50053, "global_segment_size": "800GB"},
            },
            {
                "mode": "standalone-store",
                "global_segment_size": 0,
                "local_buffer_size": "4GB",
                "master_server_address": MASTER,
                "metadata_server": "P2PHANDSHAKE",
                "protocol": "tcp",
                "device_name": "",
            },
            f"{NODE_IP}:50053",
        ),
    ],
    ids=["embedded", "standalone-store"],
)
def test_setup_writes_engine_config(state_dir, cluster, options, expected, segment):
    MooncakeStoreConnectorBackend(_llm_config(_store_config(options))).setup()
    assert _engine_config() == expected
    assert os.environ.get("MOONCAKE_PREFERRED_SEGMENT") == segment
    cluster[0].assert_called_once_with(
        mooncake_store.DEFAULT_MASTER_PORT, bool(options.get("enable_offload"))
    )


def test_setup_writes_to_configured_path(state_dir, cluster, monkeypatch):
    path = str(state_dir / "nested" / "store.json")
    monkeypatch.setenv("MOONCAKE_CONFIG_PATH", path)
    options = {"global_segment_size": "1GB"}
    MooncakeStoreConnectorBackend(_llm_config(_store_config(options))).setup()
    assert os.environ["MOONCAKE_CONFIG_PATH"] == path
    assert _engine_config()["master_server_address"] == MASTER


def test_setup_uses_external_master(state_dir, cluster):
    options = {"master_server_address": "external:1234", "global_segment_size": "1GB"}
    MooncakeStoreConnectorBackend(_llm_config(_store_config(options))).setup()
    assert _engine_config()["master_server_address"] == "external:1234"
    cluster[0].assert_not_called()


def test_multi_connector_runs_store_setup(state_dir, cluster):
    config = dict(
        kv_connector="MultiConnector",
        kv_role="kv_both",
        kv_connector_extra_config={
            "connectors": [_store_config({"global_segment_size": "1GB"})]
        },
    )
    KVConnectorBackendFactory.create_backend(
        "MultiConnector", _llm_config(config)
    ).setup()
    assert _engine_config()["master_server_address"] == MASTER


@pytest.mark.parametrize(
    "size_bytes, expected",
    [(10**15, 300 * 10**9), (100 * 10**9, 100 * 10**9), (10**9, None)],
    ids=["capped-by-disk", "configured", "off"],
)
def test_supervisor_sizes_ssd_tier(tmp_path, monkeypatch, size_bytes, expected):
    # 1 TB disk with 500 GB free: at most 500 GB - 20% of 1 TB.
    monkeypatch.setattr(
        mooncake_supervisor.shutil,
        "disk_usage",
        lambda path: _Usage(10**12, 0, 500 * 10**9),
    )
    supervisor = mooncake_supervisor.Supervisor(
        ["server"],
        "127.0.0.1",
        1,
        str(tmp_path / "log"),
        str(tmp_path / "status.json"),
        offload={"path": str(tmp_path / "ssd"), "size_bytes": size_bytes},
    )
    (tmp_path / "ssd").mkdir()
    (tmp_path / "ssd" / "stale").write_text("x")
    argv, env = supervisor._command()
    assert not (tmp_path / "ssd" / "stale").exists()
    assert argv[-1] == f"--enable_offload={str(expected is not None).lower()}"
    if expected is not None:
        assert env["MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE"] == str(expected)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def fake_client(tmp_path, monkeypatch):
    """A mooncake_client stand-in that listens on its --port and exits with --exit."""
    script = tmp_path / "mooncake_client"
    script.write_text(
        f"#!{sys.executable}\n"
        "import socket, sys, time\n"
        "args = dict(a[2:].split('=', 1) for a in sys.argv[1:])\n"
        "if args.get('device_names') == 'fail':\n"
        "    sys.exit(3)\n"
        "s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n"
        "s.bind(('127.0.0.1', int(args['port']))); s.listen()\n"
        "time.sleep(600)\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setattr(mooncake_store, "_mooncake_binary", lambda name: str(script))
    monkeypatch.setattr(mooncake_store, "CLIENT_START_TIMEOUT_S", 60)
    yield
    state = mooncake_supervisor.read_json(
        os.path.join(mooncake_store.STATE_DIR, "client.status.json")
    )
    if state and mooncake_supervisor.alive(state.get("pid")):
        os.killpg(state["pid"], signal.SIGKILL)


def test_client_is_shared_and_restarted(state_dir, fake_client):
    port = _free_port()
    store = {"metadata_server": "P2PHANDSHAKE", "protocol": "tcp"}
    client = {"port": port, "global_segment_size": "1GB"}
    segment = mooncake_store.ensure_client("127.0.0.1", MASTER, store, client)
    assert segment == f"127.0.0.1:{port}"
    status = os.path.join(mooncake_store.STATE_DIR, "client.status.json")
    first = mooncake_supervisor.read_json(status)

    # A second engine on the node reuses the running client.
    mooncake_store.ensure_client("127.0.0.1", MASTER, store, client)
    assert mooncake_supervisor.read_json(status)["pid"] == first["pid"]

    # The supervisor restarts a client that exits.
    os.kill(first["child_pid"], signal.SIGKILL)
    deadline = time.monotonic() + 30
    while mooncake_supervisor.read_json(status).get("restarts", 0) < 1:
        assert time.monotonic() < deadline
        time.sleep(0.2)
    mooncake_supervisor.wait_listening(
        "127.0.0.1", port, 30, status, "", "mooncake_client"
    )

    # A new master address replaces the supervisor.
    mooncake_store.ensure_client("127.0.0.1", "10.0.0.9:50051", store, client)
    assert mooncake_supervisor.read_json(status)["pid"] != first["pid"]


def test_client_that_cannot_start_fails_fast(state_dir, fake_client):
    store = {
        "metadata_server": "P2PHANDSHAKE",
        "protocol": "tcp",
        "device_name": "fail",
    }
    client = {"port": _free_port(), "global_segment_size": "1GB"}
    started = time.monotonic()
    with pytest.raises(RuntimeError, match="exited 3 times"):
        mooncake_store.ensure_client("127.0.0.1", MASTER, store, client)
    assert time.monotonic() - started < mooncake_store.CLIENT_START_TIMEOUT_S


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
