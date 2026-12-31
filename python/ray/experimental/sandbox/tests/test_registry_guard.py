"""Tests for where an image pull's requests may go (``RegistryGuard``)."""

import json
import socket
import sys
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from ray.experimental.sandbox._internal import egress_guard, image_utils
from ray.experimental.sandbox._internal.registry_guard import (
    RegistryDestinationError,
    RegistryGuard,
)
from ray.experimental.sandbox.exceptions import SandboxCreationError

_SECRET = "node-secret-token"


class _Server(ThreadingHTTPServer):
    """Answers every request with ``reply(handler)``'s status, headers, body."""

    def __init__(self, reply, host="127.0.0.1"):
        self.address_family = socket.AF_INET6 if ":" in host else socket.AF_INET
        super().__init__((host, 0), _Handler)
        self.reply = reply
        self.requests = []
        threading.Thread(
            target=self.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        ).start()

    @property
    def url(self):
        host = self.server_address[0]
        host = f"[{host}]" if ":" in host else host
        return f"http://{host}:{self.server_address[1]}"


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.requests.append((self.path, self.headers.get("Authorization")))
        status, headers, body = self.server.reply(self)
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@pytest.fixture
def servers():
    started = []

    def start(reply, host="127.0.0.1"):
        server = _Server(reply, host)
        started.append(server)
        return server

    yield start
    for server in started:
        server.shutdown()
        server.server_close()


def _challenging_registry(realm):
    """A registry that challenges every request without a token for ``realm``."""

    def reply(handler):
        if handler.headers.get("Authorization"):
            return 404, [], b"{}"
        challenge = f'Bearer realm="{realm}",service="evil"'
        return 401, [("WWW-Authenticate", challenge)], b"{}"

    return reply


def _token_service(handler):
    return 200, [], json.dumps({"token": _SECRET}).encode()


@pytest.mark.parametrize(
    "registry,realm",
    [
        ("registry.example", "http://auth.example/token"),
        ("registry.example", "file:///root/.config/cli/token.json#"),
        ("registry.example", "ftp://auth.example/token"),
        ("registry.example", 'data:,{"token":"x"}'),
        ("registry.example", "//auth.example/token"),
        ("http://registry.example", "file:///root/token.json#"),
        ("http://registry.example", "gopher://auth.example/token"),
    ],
)
def test_realm_must_be_https_or_http_for_a_plain_http_registry(registry, realm):
    guard = RegistryGuard(image_utils.registry_base_url(registry))
    with pytest.raises(SandboxCreationError, match="token service"):
        guard.check_realm(realm)


@pytest.mark.parametrize(
    "registry,realm",
    [
        ("registry.example", "https://auth.example/token"),
        ("registry.example", "HTTPS://auth.example/token?account=ray"),
        ("http://registry.example", "http://auth.example/token"),
        ("http://registry.example", "https://auth.example/token"),
    ],
)
def test_realm_takes_https_and_http_for_a_plain_http_registry(registry, realm):
    RegistryGuard(image_utils.registry_base_url(registry)).check_realm(realm)


@pytest.mark.parametrize(
    "url", ["file:///etc/hostname", 'data:,{"token":"x"}', "ftp://127.0.0.1/x"]
)
def test_opener_reads_only_http_and_https(url):
    guard = RegistryGuard("https://registry.example")
    with pytest.raises(urllib.error.URLError, match="unknown url type"):
        guard.open(urllib.request.Request(url), timeout=5)


def test_file_realm_is_never_read(servers, tmp_path):
    secret = tmp_path / "token.json"
    secret.write_text(json.dumps({"token": _SECRET}))
    registry = servers(_challenging_registry(f"file://{secret}#"))
    with pytest.raises(SandboxCreationError, match="token service"):
        image_utils.get_registry_auth_headers(registry.url, "x/y")
    assert all(_SECRET not in str(a) for _, a in registry.requests)


def test_internal_service_is_refused_before_any_registry_connection(servers):
    internal = servers(_token_service)
    guard = RegistryGuard("https://registry.example")
    with pytest.raises(RegistryDestinationError, match="127.0.0.1"):
        guard.open(urllib.request.Request(f"{internal.url}/token"), timeout=5)
    assert internal.requests == []


def _ipv6_loopback():
    try:
        with socket.socket(socket.AF_INET6) as sock:
            sock.bind(("::1", 0))
    except OSError:
        return False
    return True


@pytest.mark.skipif(not _ipv6_loopback(), reason="needs IPv6 loopback")
def test_remote_registry_cannot_hand_the_node_an_internal_token(servers, monkeypatch):
    # Only 127.0.0.0/8 is denied here, so a registry on ::1 is a remote one
    # and a token service on 127.0.0.1 an internal one.
    monkeypatch.setattr(egress_guard, "always_denied", lambda: ["127.0.0.0/8"])
    internal = servers(_token_service)
    registry = servers(_challenging_registry(f"{internal.url}/token#"), host="::1")
    with pytest.raises(RegistryDestinationError, match="127.0.0.1"):
        image_utils.get_registry_auth_headers(registry.url, "x/y")
    assert internal.requests == []
    assert all(_SECRET not in str(a) for _, a in registry.requests)


def test_local_registry_reaches_its_own_address_under_another_name(servers):
    def reply(handler):
        if handler.path.startswith("/token"):
            return _token_service(handler)
        if handler.headers.get("Authorization") == f"Bearer {_SECRET}":
            return 200, [], b"{}"
        realm = f"http://localhost:{handler.server.server_address[1]}/token"
        return 401, [("WWW-Authenticate", f'Bearer realm="{realm}"')], b"{}"

    registry = servers(reply)
    headers = image_utils.get_registry_auth_headers(registry.url, "x/y")
    assert headers == {"Authorization": f"Bearer {_SECRET}"}


def _guard(monkeypatch, deny=""):
    monkeypatch.setenv("RAY_SANDBOX_EGRESS_DENY", deny)
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    return RegistryGuard("https://registry.example")


def test_remote_registry_stays_off_denied_addresses(monkeypatch):
    guard = _guard(monkeypatch, deny="10.1.0.0/16")
    guard._check("https://registry.example/v2/", "203.0.113.5")
    guard._check("https://auth.example/token", "198.51.100.7")
    guard._check("https://registry.example/v2/x", "203.0.113.6")
    for url, peer in [
        ("https://auth.example/token", "127.0.0.1"),
        ("https://storage.example/blob", "169.254.169.254"),
        ("https://storage.example/blob", "::ffff:169.254.169.254"),
        ("https://internal.example/", "10.1.2.3"),
        # The registry's own name, resolving elsewhere mid-pull.
        ("https://registry.example:8081/token", "127.0.0.1"),
    ]:
        with pytest.raises(RegistryDestinationError):
            guard._check(url, peer)


def test_local_registry_stays_local(monkeypatch):
    guard = _guard(monkeypatch)
    guard._check("https://registry.example/v2/", "127.0.0.1")
    guard._check("https://registry.example:5001/token", "127.0.0.1")
    guard._check("https://localhost:5001/token", "127.0.0.1")
    guard._check("https://storage.example/blob", "203.0.113.5")
    for url, peer in [
        ("https://registry.example/v2/x", "203.0.113.5"),
        ("https://storage.example/blob", "169.254.169.254"),
    ]:
        with pytest.raises(RegistryDestinationError):
            guard._check(url, peer)


def test_concurrent_first_registry_connections_agree(monkeypatch):
    """Layer downloads share a pull's guard. When two threads make its first
    registry connections at once, one to a denied address and one to a public
    one, the first decides what kind of registry it is and the other is
    refused, as if they had run one after the other."""
    guard = _guard(monkeypatch)
    first_checking = threading.Event()
    second_done = threading.Event()
    denied_address = guard._denied_address

    def slow_denied_address(address):
        if not first_checking.is_set():
            # Give the second thread time to decide first, which only a
            # guard without a lock lets it do.
            first_checking.set()
            second_done.wait(timeout=0.5)
        return denied_address(address)

    monkeypatch.setattr(guard, "_denied_address", slow_denied_address)
    refused = []

    def connect(peer):
        try:
            guard._check("https://registry.example/v2/", peer)
        except RegistryDestinationError:
            refused.append(peer)

    first = threading.Thread(target=connect, args=("127.0.0.1",))
    first.start()
    assert first_checking.wait(timeout=5)
    second = threading.Thread(target=connect, args=("203.0.113.5",))
    second.start()
    second.join(timeout=0.2)
    if not second.is_alive():
        second_done.set()
    first.join(timeout=5)
    second.join(timeout=5)
    assert refused == ["203.0.113.5"]


def test_proxied_requests_check_the_name_where_it_resolves(monkeypatch):
    guard = _guard(monkeypatch)
    guard._check("https://registry.example/v2/", None)
    guard._check("https://name.invalid/token", None)
    with pytest.raises(RegistryDestinationError):
        guard._check("https://localhost/token", None)


def test_invalid_denylist_fails_the_pull(monkeypatch):
    monkeypatch.setenv("RAY_SANDBOX_EGRESS_DENY", "not-a-network")
    with pytest.raises(SandboxCreationError, match="RAY_SANDBOX_EGRESS_DENY"):
        RegistryGuard("https://registry.example")


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
