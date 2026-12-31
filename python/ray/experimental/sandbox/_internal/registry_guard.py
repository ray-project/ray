"""Where an image pull's HTTP requests may go.

The node pulls a sandbox's image itself, outside any sandbox, and the image
reference, and with it the registry, can come from a less-trusted caller: an
agent, or a client of the sandbox REST API. A registry also names URLs of
its own for the pull to fetch: the token service in its ``Www-Authenticate``
challenge (the realm), and redirects, such as a blob's presigned storage
URL. So every request of a pull goes through a ``RegistryGuard``, which
keeps them to what a pull needs:

- Only HTTP and HTTPS. The guard's opener has no handler for ``file:``,
  ``ftp:`` or ``data:`` URLs, which urllib's default opener reads.
- A realm must be HTTPS, unless the registry itself was given as a plain
  ``http://`` one.
- No connection reaches the destinations a sandbox's egress never reaches
  (``egress_guard.always_denied``: cloud metadata services, loopback, the
  Kubernetes API, ``RAY_SANDBOX_EGRESS_DENY``), with one exception: a
  registry that runs on such an address, like a node-local registry on
  loopback. Its pull may reach the addresses the registry did. The check
  is on the address each connection actually reached, so a name that
  resolves differently from one request to the next gains nothing.
"""

import ipaddress
import socket
import threading
import urllib.parse
import urllib.request
from typing import List, Optional, Set, Union

from ray.experimental.sandbox._internal import egress_guard
from ray.experimental.sandbox.exceptions import SandboxCreationError

_Address = Union[ipaddress.IPv4Address, ipaddress.IPv6Address]


class RegistryDestinationError(SandboxCreationError):
    """A pull's request reached a destination the guard refuses.

    Not an ``OSError``, so urllib passes it on as it is instead of wrapping
    it in a ``URLError`` like a failed connection.
    """


def _address(text: str) -> _Address:
    return ipaddress.ip_address(text.split("%", 1)[0])


class RegistryGuard:
    """The destinations one image pull may reach, and an opener that keeps to them.

    Args:
        registry_url: The registry's base URL, with its scheme.

    Raises:
        SandboxCreationError: If the egress denylist settings are invalid.
    """

    def __init__(self, registry_url: str):
        parts = urllib.parse.urlsplit(registry_url)
        self._registry_scheme = parts.scheme
        self._registry_host = (parts.hostname or "").lower()
        try:
            self._denied = [
                ipaddress.ip_network(n, strict=False)
                for n in egress_guard.always_denied()
            ]
        except (OSError, ValueError) as err:
            raise SandboxCreationError(
                f"Can't tell which destinations image pulls must avoid: {err}"
            ) from err
        # The addresses the registry's own connections reached, and whether
        # the first was a denied one, which makes this a local registry's
        # pull. None until the first connection.
        self._registry_peers: Set[_Address] = set()
        self._local_registry: Optional[bool] = None
        # A pull downloads layers on several threads, which share the guard.
        self._lock = threading.Lock()
        self._opener = urllib.request.OpenerDirector()
        for handler in (
            urllib.request.ProxyHandler(),
            urllib.request.UnknownHandler(),
            _GuardedHTTPHandler(self),
            _GuardedHTTPSHandler(self),
            urllib.request.HTTPDefaultErrorHandler(),
            urllib.request.HTTPRedirectHandler(),
            urllib.request.HTTPErrorProcessor(),
        ):
            self._opener.add_handler(handler)

    def open(self, request: urllib.request.Request, timeout: float):
        """Open ``request`` as ``urllib.request.urlopen`` would, within the guard.

        Args:
            request: The request.
            timeout: Socket timeout in seconds.

        Returns:
            The response.
        """
        return self._opener.open(request, timeout=timeout)

    def check_realm(self, realm: str) -> None:
        """Refuse a token service URL that a pull mustn't fetch.

        Args:
            realm: The realm of the registry's ``Www-Authenticate`` challenge.

        Raises:
            SandboxCreationError: If the realm isn't an HTTPS URL, or an HTTP
                one for a registry that is itself plain HTTP.
        """
        parts = urllib.parse.urlsplit(realm)
        allowed = ("https", "http") if self._registry_scheme == "http" else ("https",)
        if parts.scheme.lower() not in allowed or not parts.hostname:
            raise SandboxCreationError(
                f"Registry '{self._registry_host}' named the token service "
                f"{_display(realm)!r}, which isn't an "
                f"{' or '.join(s.upper() for s in allowed)} URL. Ray fetches "
                "a registry's tokens only over "
                f"{'HTTP or HTTPS' if len(allowed) == 2 else 'HTTPS'}."
            )

    def _denied_address(self, address: _Address) -> bool:
        return any(address in network for network in self._denied)

    def _check(self, url: str, peer: Optional[str]) -> None:
        """Refuse a connection for ``url`` that reached ``peer``.

        Args:
            url: The URL the connection is for.
            peer: The address the connection reached, or None for one
                through a proxy, which reaches the proxy instead.

        Raises:
            RegistryDestinationError: If the pull mustn't reach it.
        """
        host = (urllib.parse.urlsplit(url).hostname or "").lower()
        if peer is None:
            # The proxy, which the node's operator set, connects. Look the
            # host up here too and refuse a denied answer, but leave a name
            # only the proxy can resolve to it.
            if host == self._registry_host:
                return
            try:
                infos = socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
            except OSError:
                return
            addresses: List[_Address] = [_address(info[4][0]) for info in infos]
        else:
            addresses = [_address(peer)]
        with self._lock:
            for address in addresses:
                denied = self._denied_address(address)
                if peer is not None and host == self._registry_host:
                    if self._local_registry is None:
                        self._local_registry = denied
                    # A local registry's later connections stay local, and a
                    # remote one's stay off the denied destinations: either
                    # way, a name that resolves elsewhere mid-pull is refused.
                    if denied == self._local_registry:
                        self._registry_peers.add(address)
                        continue
                elif not denied or address in self._registry_peers:
                    continue
                raise RegistryDestinationError(
                    f"Refused to fetch {_display(url)!r} for a pull from registry "
                    f"'{self._registry_host}': the connection reached {address}, "
                    "where neither sandboxes nor image pulls may go (cloud "
                    "metadata, loopback, the Kubernetes API, or "
                    "RAY_SANDBOX_EGRESS_DENY)."
                )

    def _connection_class(self, base, request: urllib.request.Request):
        guard = self
        url = request.full_url
        # Through a proxy, urllib connects to the proxy's host instead.
        proxied = request.host != urllib.parse.urlsplit(url).netloc

        class _GuardedConnection(base):
            def connect(self):
                super().connect()
                try:
                    guard._check(url, None if proxied else self.sock.getpeername()[0])
                except BaseException:
                    self.close()
                    raise

        return _GuardedConnection


def _display(url: str) -> str:
    """``url`` without its query, which can carry credentials."""
    return url.split("?", 1)[0]


class _GuardedHTTPHandler(urllib.request.HTTPHandler):
    def __init__(self, guard: RegistryGuard):
        super().__init__()
        self._guard = guard

    def do_open(self, http_class, req, **http_conn_args):
        return super().do_open(
            self._guard._connection_class(http_class, req), req, **http_conn_args
        )


class _GuardedHTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, guard: RegistryGuard):
        super().__init__()
        self._guard = guard

    def do_open(self, http_class, req, **http_conn_args):
        return super().do_open(
            self._guard._connection_class(http_class, req), req, **http_conn_args
        )
