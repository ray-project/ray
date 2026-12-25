import json
import os
import random
import secrets
import socket
import subprocess
import sys
import unittest
from contextlib import contextmanager
from typing import Dict, Iterator, List, Optional
from unittest import mock

import pytest
import requests

from ray._common.network_utils import build_address, find_free_port
from ray._common.test_utils import wait_for_condition
from ray._common.utils import get_default_ray_temp_dir
from ray._private.authentication.http_token_authentication import (
    get_auth_headers_if_auth_enabled,
)
from ray._private.authentication_test_utils import (
    reset_auth_token_state,
    set_auth_mode,
    set_auth_token_path,
)
from ray.autoscaler._private.local import config as local_config
from ray.autoscaler._private.local.coordinator_node_provider import (
    CoordinatorSenderNodeProvider,
)
from ray.autoscaler._private.local.node_provider import (
    LocalNodeProvider,
    record_local_head_state_if_needed,
)
from ray.autoscaler._private.providers import _NODE_PROVIDERS, _get_node_provider
from ray.autoscaler.local.coordinator_server import OnPremCoordinatorServer
from ray.autoscaler.tags import (
    NODE_KIND_HEAD,
    NODE_KIND_WORKER,
    STATUS_UP_TO_DATE,
    TAG_RAY_CLUSTER_NAME,
    TAG_RAY_NODE_KIND,
    TAG_RAY_NODE_NAME,
    TAG_RAY_NODE_STATUS,
    TAG_RAY_USER_NODE_TYPE,
)
from ray.exceptions import AuthenticationError
from ray.tests.conftest import hold_test_auth_mode

COORDINATOR_STATE_PATH = "/tmp/coordinator.state"


class OnPremCoordinatorServerTest(unittest.TestCase):
    @pytest.fixture(autouse=True)
    def _create_auth_token(self, create_auth_token):
        pass

    def setUp(self):
        self.list_of_node_ips = ["0.0.0.0:1", "0.0.0.0:2"]
        self.host, self.port = socket.gethostbyname(socket.gethostname()), 1234
        self.server = OnPremCoordinatorServer(
            list_of_node_ips=self.list_of_node_ips,
            host=self.host,
            port=self.port,
        )
        self.coordinator_address = build_address(self.host, self.port)

    def tearDown(self):
        self.server.shutdown()
        state_save_path = "/tmp/coordinator.state"
        if os.path.exists(state_save_path):
            os.remove(state_save_path)

    def testImportingCorrectClass(self):
        """Check correct import when coordinator_address is in config yaml."""

        provider_config = {"coordinator_address": "fake_address:1234"}
        coordinator_node_provider = _NODE_PROVIDERS.get("local")(provider_config)
        assert coordinator_node_provider is CoordinatorSenderNodeProvider
        local_node_provider = _NODE_PROVIDERS.get("local")({})
        assert local_node_provider is LocalNodeProvider

    @pytest.fixture(autouse=True)
    def _set_monkeypatch(self, monkeypatch):
        self._monkeypatch = monkeypatch

    @pytest.fixture(autouse=True)
    def _set_tmpdir(self, tmpdir):
        self._tmpdir = tmpdir

    def _make_local_provider(self, head_ip=None, worker_ips=None):
        """Helper to create a LocalNodeProvider with a temp RAY_TMPDIR."""
        self._monkeypatch.setenv("RAY_TMPDIR", self._tmpdir)
        if head_ip is None:
            head_ip = ".".join(str(random.randint(0, 255)) for _ in range(4))
        if worker_ips is None:
            worker_ips = ["0.0.0.0:1"]
        provider_config = {
            "type": "local",
            "head_ip": head_ip,
            "worker_ips": worker_ips,
            "external_head_ip": "1.2.3.4",
        }
        cluster_name = "random_name"
        node_provider = _get_node_provider(
            provider_config, cluster_name, use_cache=False
        )
        return node_provider, head_ip, provider_config, cluster_name

    def testNodesForTeardownIncludesTerminated(self):
        """nodes_for_teardown must return every known IP regardless of state.

        This is the crux of the docker-stop-on-teardown fix: the invoking
        machine's state file shows workers as terminated (the head's
        autoscaler never updates it), so non_terminated_nodes returns an
        empty worker list and ``ray down`` skips their docker containers.
        nodes_for_teardown closes that gap.
        """
        worker_ips = ["10.0.0.1", "10.0.0.2"]
        provider, head_ip, _, _ = self._make_local_provider(
            worker_ips=worker_ips,
        )

        # Initially everything is terminated (mirrors the local-machine state
        # file that was never updated by the head's autoscaler).
        assert provider.non_terminated_nodes({}) == []
        all_ids = provider.nodes_for_teardown({})
        assert set(all_ids) == {head_ip} | set(worker_ips)

        # Tag-filtered queries should also work.
        assert set(
            provider.nodes_for_teardown({TAG_RAY_NODE_KIND: NODE_KIND_WORKER})
        ) == set(worker_ips)
        assert set(
            provider.nodes_for_teardown({TAG_RAY_NODE_KIND: NODE_KIND_HEAD})
        ) == {head_ip}

        # Mark head as running; workers stay terminated.
        record_local_head_state_if_needed(provider)
        assert provider.non_terminated_nodes({}) == [head_ip]
        # nodes_for_teardown still returns all three.
        assert set(provider.nodes_for_teardown({})) == {head_ip} | set(worker_ips)
        assert set(
            provider.nodes_for_teardown({TAG_RAY_NODE_KIND: NODE_KIND_WORKER})
        ) == set(worker_ips)

        # After creating one worker (simulating what the head autoscaler does),
        # both methods should include it, but nodes_for_teardown also includes
        # the still-terminated worker.
        provider.create_node({}, {TAG_RAY_NODE_KIND: NODE_KIND_WORKER}, 1)
        running_workers = provider.non_terminated_nodes(
            {TAG_RAY_NODE_KIND: NODE_KIND_WORKER}
        )
        assert len(running_workers) == 1
        all_workers = provider.nodes_for_teardown({TAG_RAY_NODE_KIND: NODE_KIND_WORKER})
        assert set(all_workers) == set(worker_ips)

    def testNodesForTeardownExcludesAfterTerminateNode(self):
        """nodes_for_teardown excludes nodes after terminate_node is called.

        Once terminate_node sets teardown_complete, the node should no longer
        appear in nodes_for_teardown so it is not targeted on subsequent
        teardown passes.  Re-creating the node (via create_node) must clear
        the flag so it can be torn down again in a future cycle.
        """
        worker_ips = ["10.0.0.1", "10.0.0.2"]
        provider, head_ip, _, _ = self._make_local_provider(
            worker_ips=worker_ips,
        )

        # Bring all nodes to running state.
        record_local_head_state_if_needed(provider)
        provider.create_node({}, {TAG_RAY_NODE_KIND: NODE_KIND_WORKER}, 2)
        assert len(provider.non_terminated_nodes({})) == 3
        assert set(provider.nodes_for_teardown({})) == {head_ip} | set(worker_ips)

        # Terminate one worker — it should disappear from nodes_for_teardown.
        provider.terminate_node("10.0.0.1")
        assert set(provider.nodes_for_teardown({})) == {head_ip, "10.0.0.2"}
        assert set(
            provider.nodes_for_teardown({TAG_RAY_NODE_KIND: NODE_KIND_WORKER})
        ) == {"10.0.0.2"}

        # Re-create the terminated worker — teardown_complete should be cleared.
        provider.create_node({}, {TAG_RAY_NODE_KIND: NODE_KIND_WORKER}, 1)
        assert set(provider.nodes_for_teardown({})) == {head_ip} | set(worker_ips)

    def testClusterStateInit(self):
        """Check ClusterState __init__ func generates correct state file.

        Test the general use case and if num_workers increase/decrease.
        """
        # Use a random head_ip so that the state file is regenerated each time
        # this test is run. (Otherwise the test will fail spuriously when run a
        # second time.)
        self._monkeypatch.setenv("RAY_TMPDIR", self._tmpdir)
        # ensure that a new cluster can start up if RAY_TMPDIR doesn't exist yet
        assert not os.path.exists(get_default_ray_temp_dir())
        head_ip = ".".join(str(random.randint(0, 255)) for _ in range(4))
        cluster_config = {
            "cluster_name": "random_name",
            "min_workers": 0,
            "max_workers": 0,
            "provider": {
                "type": "local",
                "head_ip": head_ip,
                "worker_ips": ["0.0.0.0:1"],
                "external_head_ip": "0.0.0.0.3",
            },
        }
        provider_config = cluster_config["provider"]
        node_provider = _get_node_provider(
            provider_config, cluster_config["cluster_name"], use_cache=False
        )
        assert os.path.exists(get_default_ray_temp_dir())
        assert node_provider.external_ip(head_ip) == "0.0.0.0.3"
        assert isinstance(node_provider, LocalNodeProvider)
        expected_workers = {}
        expected_workers[provider_config["head_ip"]] = {
            "tags": {TAG_RAY_NODE_KIND: NODE_KIND_HEAD},
            "state": "terminated",
            "external_ip": "0.0.0.0.3",
        }
        expected_workers[provider_config["worker_ips"][0]] = {
            "tags": {TAG_RAY_NODE_KIND: NODE_KIND_WORKER},
            "state": "terminated",
        }

        state_save_path = local_config.get_state_path(cluster_config["cluster_name"])

        assert os.path.exists(state_save_path)
        workers = json.loads(open(state_save_path).read())
        assert workers == expected_workers

        # Test removing workers updates the cluster state.
        del expected_workers[provider_config["worker_ips"][0]]
        removed_ip = provider_config["worker_ips"].pop()
        node_provider = _get_node_provider(
            provider_config, cluster_config["cluster_name"], use_cache=False
        )
        workers = json.loads(open(state_save_path).read())
        assert workers == expected_workers

        # Test adding back workers updates the cluster state.
        expected_workers[removed_ip] = {
            "tags": {TAG_RAY_NODE_KIND: NODE_KIND_WORKER},
            "state": "terminated",
        }
        provider_config["worker_ips"].append(removed_ip)
        node_provider = _get_node_provider(
            provider_config, cluster_config["cluster_name"], use_cache=False
        )
        workers = json.loads(open(state_save_path).read())
        assert workers == expected_workers

        # Test record_local_head_state_if_needed
        head_ip = cluster_config["provider"]["head_ip"]
        cluster_name = cluster_config["cluster_name"]
        node_provider = _get_node_provider(
            provider_config, cluster_config["cluster_name"], use_cache=False
        )
        assert head_ip not in node_provider.non_terminated_nodes({})
        record_local_head_state_if_needed(node_provider)
        assert head_ip in node_provider.non_terminated_nodes({})
        expected_head_tags = {
            TAG_RAY_NODE_KIND: NODE_KIND_HEAD,
            TAG_RAY_USER_NODE_TYPE: local_config.LOCAL_CLUSTER_NODE_TYPE,
            TAG_RAY_NODE_NAME: "ray-{}-head".format(cluster_name),
            TAG_RAY_NODE_STATUS: STATUS_UP_TO_DATE,
        }
        assert node_provider.node_tags(head_ip) == expected_head_tags
        # Repeat and verify nothing has changed.
        record_local_head_state_if_needed(node_provider)
        assert head_ip in node_provider.non_terminated_nodes({})
        assert node_provider.node_tags(head_ip) == expected_head_tags

    def testOnPremCoordinatorStateInit(self):
        """If OnPremCoordinatorState __init__ generates correct state file.

        Test the general use case and if the coordinator server crashes or
        updates the list of node ips with more/less nodes.
        """

        expected_nodes = {}
        for ip in self.list_of_node_ips:
            expected_nodes[ip] = {
                "tags": {},
                "state": "terminated",
            }

        state_save_path = "/tmp/coordinator.state"
        assert os.path.exists(state_save_path)
        nodes = json.loads(open(state_save_path).read())
        assert nodes == expected_nodes

        # Test removing workers updates the cluster state.
        del expected_nodes[self.list_of_node_ips[1]]
        self.server.shutdown()
        self.server = OnPremCoordinatorServer(
            list_of_node_ips=self.list_of_node_ips[0:1],
            host=self.host,
            port=self.port,
        )
        nodes = json.loads(open(state_save_path).read())
        assert nodes == expected_nodes

        # Test adding back workers updates the cluster state.
        expected_nodes[self.list_of_node_ips[1]] = {
            "tags": {},
            "state": "terminated",
        }
        self.server.shutdown()
        self.server = OnPremCoordinatorServer(
            list_of_node_ips=self.list_of_node_ips,
            host=self.host,
            port=self.port,
        )
        nodes = json.loads(open(state_save_path).read())
        assert nodes == expected_nodes

    def testCoordinatorSenderNodeProvider(self):
        """Integration test of CoordinatorSenderNodeProvider."""
        cluster_config = {
            "cluster_name": "random_name",
            "min_workers": 0,
            "max_workers": 0,
            "provider": {
                "type": "local",
                "coordinator_address": self.coordinator_address,
            },
            "head_node": {},
            "worker_nodes": {},
        }
        provider_config = cluster_config["provider"]
        node_provider_1 = _get_node_provider(
            provider_config, cluster_config["cluster_name"], use_cache=False
        )
        assert isinstance(node_provider_1, CoordinatorSenderNodeProvider)

        assert not node_provider_1.non_terminated_nodes({})
        assert not node_provider_1.is_running(self.list_of_node_ips[0])
        assert node_provider_1.is_terminated(self.list_of_node_ips[0])
        assert not node_provider_1.node_tags(self.list_of_node_ips[0])
        head_node_tags = {
            TAG_RAY_NODE_KIND: NODE_KIND_HEAD,
        }
        assert not node_provider_1.non_terminated_nodes(head_node_tags)
        head_node_tags[TAG_RAY_NODE_NAME] = "ray-{}-head".format(
            cluster_config["cluster_name"]
        )
        node_provider_1.create_node(cluster_config["head_node"], head_node_tags, 1)
        assert node_provider_1.non_terminated_nodes({}) == [self.list_of_node_ips[0]]
        head_node_tags[TAG_RAY_CLUSTER_NAME] = cluster_config["cluster_name"]
        assert node_provider_1.node_tags(self.list_of_node_ips[0]) == head_node_tags
        assert node_provider_1.is_running(self.list_of_node_ips[0])
        assert not node_provider_1.is_terminated(self.list_of_node_ips[0])

        # Add another cluster.
        cluster_config["cluster_name"] = "random_name_2"
        provider_config = cluster_config["provider"]
        node_provider_2 = _get_node_provider(
            provider_config, cluster_config["cluster_name"], use_cache=False
        )
        assert not node_provider_2.non_terminated_nodes({})
        assert not node_provider_2.is_running(self.list_of_node_ips[1])
        assert node_provider_2.is_terminated(self.list_of_node_ips[1])
        assert not node_provider_2.node_tags(self.list_of_node_ips[1])
        assert not node_provider_2.non_terminated_nodes(head_node_tags)
        head_node_tags[TAG_RAY_NODE_NAME] = "ray-{}-head".format(
            cluster_config["cluster_name"]
        )
        node_provider_2.create_node(cluster_config["head_node"], head_node_tags, 1)
        assert node_provider_2.non_terminated_nodes({}) == [self.list_of_node_ips[1]]
        head_node_tags[TAG_RAY_CLUSTER_NAME] = cluster_config["cluster_name"]
        assert node_provider_2.node_tags(self.list_of_node_ips[1]) == head_node_tags
        assert node_provider_2.is_running(self.list_of_node_ips[1])
        assert not node_provider_2.is_terminated(self.list_of_node_ips[1])

        # Add another cluster (should fail because we only have two nodes).
        cluster_config["cluster_name"] = "random_name_3"
        provider_config = cluster_config["provider"]
        node_provider_3 = _get_node_provider(
            provider_config, cluster_config["cluster_name"], use_cache=False
        )
        assert not node_provider_3.non_terminated_nodes(head_node_tags)
        head_node_tags[TAG_RAY_NODE_NAME] = "ray-{}-head".format(
            cluster_config["cluster_name"]
        )
        node_provider_3.create_node(cluster_config["head_node"], head_node_tags, 1)
        assert not node_provider_3.non_terminated_nodes({})

        # Terminate all nodes.
        node_provider_1.terminate_node(self.list_of_node_ips[0])
        assert not node_provider_1.non_terminated_nodes({})
        node_provider_2.terminate_node(self.list_of_node_ips[1])
        assert not node_provider_2.non_terminated_nodes({})

        # Check if now we can create more clusters/nodes.
        node_provider_3.create_node(cluster_config["head_node"], head_node_tags, 1)
        worker_node_tags = {
            TAG_RAY_NODE_NAME: "ray-{}-worker".format(cluster_config["cluster_name"]),
            TAG_RAY_NODE_KIND: NODE_KIND_WORKER,
        }
        node_provider_3.create_node(cluster_config["worker_nodes"], worker_node_tags, 1)
        assert node_provider_3.non_terminated_nodes({}) == self.list_of_node_ips
        worker_filter = {TAG_RAY_NODE_KIND: NODE_KIND_WORKER}
        assert node_provider_3.non_terminated_nodes(worker_filter) == [
            self.list_of_node_ips[1]
        ]
        head_filter = {TAG_RAY_NODE_KIND: NODE_KIND_HEAD}
        assert node_provider_3.non_terminated_nodes(head_filter) == [
            self.list_of_node_ips[0]
        ]


@contextmanager
def _coordinator_server(list_of_node_ips: List[str]) -> Iterator[str]:
    server = OnPremCoordinatorServer(
        list_of_node_ips=list_of_node_ips, host="127.0.0.1", port=0
    )
    try:
        yield build_address("127.0.0.1", server._server.server_address[1])
    finally:
        server.shutdown()
        if os.path.exists(COORDINATOR_STATE_PATH):
            os.remove(COORDINATOR_STATE_PATH)


@contextmanager
def _coordinator_server_process(env: Dict[str, str]) -> Iterator[str]:
    port = find_free_port()
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "ray.autoscaler.local.coordinator_server",
            "--ips=10.0.0.1",
            "--host=127.0.0.1",
            f"--port={port}",
        ],
        env={**os.environ, **env},
    )
    try:
        wait_for_condition(lambda: _accepts_connections(port), timeout=30)
        yield build_address("127.0.0.1", port)
    finally:
        proc.terminate()
        proc.wait()
        if os.path.exists(COORDINATOR_STATE_PATH):
            os.remove(COORDINATOR_STATE_PATH)


def _accepts_connections(port: int) -> bool:
    try:
        socket.create_connection(("127.0.0.1", port), timeout=1).close()
        return True
    except OSError:
        return False


def _call(
    address: str,
    body: bytes,
    headers: Optional[Dict[str, str]] = None,
    method: str = "GET",
) -> requests.Response:
    if headers is None:
        headers = get_auth_headers_if_auth_enabled({})
    return requests.request(
        method, f"http://{address}", data=body, headers=headers, timeout=10
    )


@pytest.mark.parametrize(
    "enable_token_auth,headers,expected_status",
    [
        (True, {}, 401),
        (True, {"Authorization": "Bearer wrong-token"}, 403),
        (True, None, 200),
        (False, {}, 200),
    ],
)
@pytest.mark.parametrize("method", ["GET", "HEAD"])
def test_coordinator_server_requires_token_when_auth_enabled(
    enable_token_auth: bool,
    headers: Optional[Dict[str, str]],
    expected_status: int,
    method: str,
) -> None:
    with hold_test_auth_mode(enable_token_auth), _coordinator_server(
        ["10.0.0.1"]
    ) as address:
        body = json.dumps({"type": "non_terminated_nodes", "args": [{}]}).encode()
        assert _call(address, body, headers, method).status_code == expected_status


@pytest.mark.parametrize(
    "body",
    [
        b"not json",
        b'["non_terminated_nodes", [{}]]',
        b'{"args": [{}]}',
        b'{"type": ["non_terminated_nodes"], "args": [{}]}',
        b'{"type": "non_terminated_nodes", "args": {}}',
        b'{"type": "state", "args": []}',
        b'{"type": "__init__", "args": [{"list_of_node_ips": ["10.0.0.9"]}, null]}',
    ],
)
def test_coordinator_server_rejects_other_calls(create_auth_token, body: bytes) -> None:
    with _coordinator_server(["10.0.0.1"]) as address:
        assert _call(address, body).status_code == 400
        node_tags = json.dumps({"type": "node_tags", "args": ["10.0.0.1"]}).encode()
        response = _call(address, node_tags)
        assert response.status_code == 200
        assert response.json() == {}


def test_coordinator_server_serves_while_a_connection_stalls(
    create_auth_token,
) -> None:
    with _coordinator_server(["10.0.0.1"]) as address:
        host, port = address.rsplit(":", 1)
        with socket.create_connection((host, int(port))):
            body = json.dumps({"type": "non_terminated_nodes", "args": [{}]}).encode()
            assert _call(address, body).status_code == 200


def test_coordinator_server_drops_idle_connections(create_auth_token) -> None:
    with mock.patch(
        "ray.autoscaler.local.coordinator_server._CONNECTION_TIMEOUT_S", 0.5
    ), _coordinator_server(["10.0.0.1"]) as address:
        host, port = address.rsplit(":", 1)
        with socket.create_connection((host, int(port)), timeout=10) as sock:
            assert sock.recv(1) == b""


@pytest.mark.parametrize(
    "headers,expected_warnings",
    [({}, 0), ({"Authorization": "Bearer some-token"}, 1)],
)
def test_auth_disabled_coordinator_server_warns_once_of_a_token(
    headers: Dict[str, str], expected_warnings: int
) -> None:
    with hold_test_auth_mode(False), _coordinator_server(
        ["10.0.0.1"]
    ) as address, mock.patch(
        "ray.autoscaler.local.coordinator_server.logger.warning"
    ) as warning:
        body = json.dumps({"type": "non_terminated_nodes", "args": [{}]}).encode()
        for _ in range(2):
            assert _call(address, body, headers).status_code == 200
        assert warning.call_count == expected_warnings


def test_coordinator_server_needs_a_token_in_token_mode(
    cleanup_auth_token_env,
) -> None:
    set_auth_mode("token")
    reset_auth_token_state()
    with pytest.raises(AuthenticationError):
        OnPremCoordinatorServer(list_of_node_ips=["10.0.0.1"], host="127.0.0.1", port=0)


def test_coordinator_sender_raises_auth_error_on_rejected_token(
    create_auth_token,
) -> None:
    with _coordinator_server(["10.0.0.1"]) as address, mock.patch(
        "ray.autoscaler._private.local.coordinator_node_provider._get_auth_headers",
        return_value={"authorization": "Bearer wrong-token"},
    ):
        provider = CoordinatorSenderNodeProvider(
            {"coordinator_address": address}, "cluster"
        )
        with pytest.raises(AuthenticationError) as exc_info:
            provider.non_terminated_nodes({})
        assert (
            f"The coordinator server at {address} rejected this machine's auth token"
            in str(exc_info.value)
        )


@pytest.mark.parametrize("coordinator_auth_mode", ["disabled", "token"])
def test_coordinator_sender_without_a_token(
    cleanup_auth_token_env, tmp_path, coordinator_auth_mode: str
) -> None:
    set_auth_mode("token")
    reset_auth_token_state()
    env = {"RAY_AUTH_MODE": coordinator_auth_mode}
    if coordinator_auth_mode == "token":
        token_path = tmp_path / "auth_token"
        token_path.write_text(secrets.token_hex(32))
        token_path.chmod(0o600)
        env["RAY_AUTH_TOKEN_PATH"] = str(token_path)
    with _coordinator_server_process(env) as address:
        provider = CoordinatorSenderNodeProvider(
            {"coordinator_address": address}, "cluster"
        )
        if coordinator_auth_mode == "disabled":
            assert provider.non_terminated_nodes({}) == []
        else:
            with pytest.raises(AuthenticationError) as exc_info:
                provider.non_terminated_nodes({})
            assert f"The coordinator server at {address} requires an auth token" in str(
                exc_info.value
            )


@pytest.mark.parametrize("client_auth_mode", ["token", "disabled"])
def test_coordinator_sender_sends_its_token_in_any_auth_mode(
    cleanup_auth_token_env, tmp_path, client_auth_mode: str
) -> None:
    token_path = tmp_path / "auth_token"
    set_auth_token_path(secrets.token_hex(32), token_path)
    token_path.chmod(0o600)
    set_auth_mode(client_auth_mode)
    reset_auth_token_state()
    with _coordinator_server_process({"RAY_AUTH_MODE": "token"}) as address:
        provider = CoordinatorSenderNodeProvider(
            {"coordinator_address": address}, "cluster"
        )
        assert provider.non_terminated_nodes({}) == []


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
