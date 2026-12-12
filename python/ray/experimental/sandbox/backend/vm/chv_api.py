"""A client for Cloud Hypervisor's REST API on its ``--api-socket``.

The API is HTTP/1.1 with JSON bodies over a Unix socket
(https://github.com/cloud-hypervisor/cloud-hypervisor/blob/main/docs/api.md).
Only the calls the backend makes are wrapped, and the client is Cloud
Hypervisor's ``VmmControl``. The socket lives in the sandbox's bundle, which
only its owner can open.
"""

import http.client
import json
import socket
from typing import Any, Dict, Optional

from ray.experimental.sandbox.backend.vm.vmm import VmmControl, VmmError

_PREFIX = "/api/v1/"


class CloudHypervisorAPIError(VmmError):
    """An API call that Cloud Hypervisor answered with an error status."""

    def __init__(self, endpoint: str, status: int, body: str):
        super().__init__(f"Cloud Hypervisor {endpoint} returned {status}: {body}")
        self.endpoint = endpoint
        self.status = status
        self.body = body


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float):
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        try:
            sock.connect(self._socket_path)
        except BaseException:
            sock.close()
            raise
        self.sock = sock


class CloudHypervisorAPI(VmmControl):
    """Calls on one VM's API socket.

    Args:
        socket_path: The ``--api-socket`` path.
    """

    def __init__(self, socket_path: str):
        self.socket_path = socket_path

    def _request(
        self,
        method: str,
        endpoint: str,
        body: Optional[Dict[str, Any]] = None,
        timeout: float = 10.0,
    ) -> Optional[Dict[str, Any]]:
        conn = _UnixHTTPConnection(self.socket_path, timeout)
        try:
            payload = json.dumps(body).encode() if body is not None else None
            headers = {"Accept": "application/json"}
            if payload is not None:
                headers["Content-Type"] = "application/json"
            conn.request(method, _PREFIX + endpoint, body=payload, headers=headers)
            response = conn.getresponse()
            data = response.read()
            if response.status >= 300:
                raise CloudHypervisorAPIError(
                    endpoint, response.status, data.decode("utf-8", "replace")
                )
            return json.loads(data) if data else None
        finally:
            conn.close()

    def ping(self, timeout: float = 2.0) -> Dict[str, Any]:
        """The VMM's version information, once it serves API calls."""
        return self._request("GET", "vmm.ping", timeout=timeout) or {}

    def info(self, timeout: float = 10.0) -> Dict[str, Any]:
        """The VM's configuration, state and device tree."""
        return self._request("GET", "vm.info", timeout=timeout) or {}

    def wait_idle(self, timeout: float = 10.0) -> None:
        """Return once Cloud Hypervisor answers again: it serves one request
        at a time, and goes on with a snapshot whose request timed out."""
        self.info(timeout=timeout)

    def pause(self, timeout: float = 10.0) -> None:
        """Stop the VM's vCPUs and devices."""
        self._request("PUT", "vm.pause", timeout=timeout)

    def resume(self, timeout: float = 10.0) -> None:
        """Restart a paused VM's vCPUs and devices."""
        self._request("PUT", "vm.resume", timeout=timeout)

    def snapshot(self, directory: str, timeout: float = 30.0) -> None:
        """Write a paused VM's configuration, state and memory to ``directory``."""
        self._request(
            "PUT",
            "vm.snapshot",
            {"destination_url": f"file://{directory}"},
            timeout=timeout,
        )

    def shutdown(self, timeout: float = 5.0) -> None:
        """Shut the VM down and exit the Cloud Hypervisor process."""
        self._request("PUT", "vmm.shutdown", timeout=timeout)
