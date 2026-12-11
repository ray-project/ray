"""How the host reaches a port of a VM guest's agent.

Each hypervisor exposes the guest's vsock to the host in a way of its own,
so its driver (``Vmm.agent_transport``) hands the agent client one of these.
Cloud Hypervisor and Firecracker use hybrid vsock (``HybridVsockTransport``).
QEMU's vhost-vsock is reached through an ``AF_VSOCK`` socket to the guest's
context ID instead, which a transport of its own would wrap.
"""

import socket
from abc import ABC, abstractmethod
from typing import Callable, Optional

from ray.experimental.sandbox.backend.vm import vsock


class AgentTransport(ABC):
    """Opens connections to ports in one VM's guest."""

    @abstractmethod
    def connect(
        self,
        port: int,
        deadline: float,
        alive: Optional[Callable[[], bool]] = None,
    ) -> socket.socket:
        """Connect to ``port`` in the guest, retrying until something accepts.

        Args:
            port: The guest's vsock port.
            deadline: ``time.monotonic()`` value to give up at.
            alive: Returns False once the VM is gone, which ends the wait.

        Returns:
            A connected, blocking stream socket.

        Raises:
            TimeoutError: Nothing accepted before ``deadline``.
            ConnectionError: ``alive`` returned False.
        """


class HybridVsockTransport(AgentTransport):
    """The guest's vsock through a Unix socket on the host, with the
    ``CONNECT <port>`` handshake that Firecracker introduced and Cloud
    Hypervisor adopted (``backend.vm.vsock``).

    Args:
        socket_path: The VM's vsock Unix socket.
    """

    def __init__(self, socket_path: str):
        self.socket_path = socket_path

    def connect(
        self,
        port: int,
        deadline: float,
        alive: Optional[Callable[[], bool]] = None,
    ) -> socket.socket:
        return vsock.connect_retrying(self.socket_path, port, deadline, alive=alive)
