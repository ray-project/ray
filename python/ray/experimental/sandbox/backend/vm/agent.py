"""The interface a Cloud Hypervisor sandbox's backend drives its guest through.

Everything that happens inside the VM -- the container, its commands and their
streams -- goes through a ``GuestAgent``. The first implementation is
``KataAgentClient``, for the kata-agent that Kata Containers' initrd runs as
init. Another agent, such as one Ray builds for itself, replaces it by
implementing this interface; the backend's host side doesn't change.

Containers and processes are described in OCI runtime-spec form (the dicts
``ImageManager`` writes to config.json), which is what every container agent
speaks.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

STDOUT = "stdout"
STDERR = "stderr"


@dataclass(frozen=True)
class GuestNetwork:
    """The guest's one network interface, and its default route.

    Attributes:
        mac: The NIC's MAC address, which identifies it in the guest.
        name: The name the interface gets in the guest.
        address: The guest's IPv4 address.
        prefix: The address's prefix length.
        gateway: The default route's next hop, on the same link.
        mtu: The interface's MTU.
    """

    mac: str
    name: str
    address: str
    prefix: int
    gateway: str
    mtu: int


class GuestAgent(ABC):
    """A connection to the agent that runs a sandbox's workload in its VM."""

    @abstractmethod
    def close(self) -> None:
        """Close the connection. Calls still waiting on it fail."""

    @property
    @abstractmethod
    def connected(self) -> bool:
        """Whether the connection is up. It drops when the guest goes away."""

    @abstractmethod
    def version(self) -> str:
        """The agent's version."""

    @abstractmethod
    def create_sandbox(self, hostname: str, sandbox_id: str, shared_fs_tag: str) -> str:
        """Set up the guest for containers: hostname, shared namespaces, and
        the VM's shared filesystem, by its virtio-fs tag.

        Args:
            hostname: The guest's hostname.
            sandbox_id: The sandbox's ID.
            shared_fs_tag: The virtio-fs tag of the VM's share.

        Returns:
            Where the shared filesystem is in the guest.
        """

    @abstractmethod
    def set_time(self, seconds: float) -> None:
        """Set the guest's wall clock, as seconds since the epoch."""

    @abstractmethod
    def configure_network(self, network: GuestNetwork) -> None:
        """Give the guest's NIC its address, and the guest its default route."""

    @abstractmethod
    def create_container(
        self,
        container_id: str,
        spec: Dict[str, Any],
        rootfs: str,
        join_pid_namespace: bool = False,
    ) -> None:
        """Create a container from an OCI spec, on the root filesystem at
        ``rootfs`` in the guest, such as the share's, or the guest's own.

        The first container created gets a PID namespace of its own, which a
        later one created with ``join_pid_namespace`` shares. The spec's
        process becomes the container's init, which ``start_container``
        starts.
        """

    @abstractmethod
    def start_container(self, container_id: str) -> None:
        """Start a created container's init process."""

    @abstractmethod
    def exec_process(
        self, container_id: str, exec_id: str, process: Dict[str, Any]
    ) -> None:
        """Start a process, an OCI ``process`` object, in a container."""

    @abstractmethod
    def read(self, container_id: str, exec_id: str, stream: str) -> bytes:
        """Block for the next output from a process's ``STDOUT`` or ``STDERR``.

        Args:
            container_id: The process's container.
            exec_id: The process.
            stream: ``STDOUT`` or ``STDERR``.

        Returns:
            The bytes, or b"" once the stream reached its end.
        """

    @abstractmethod
    def write_stdin(self, container_id: str, exec_id: str, data: bytes) -> None:
        """Write all of ``data`` to a process's stdin."""

    @abstractmethod
    def close_stdin(self, container_id: str, exec_id: str) -> None:
        """Close a process's stdin."""

    @abstractmethod
    def wait_process(self, container_id: str, exec_id: str) -> int:
        """Block until a process exits, and return its exit status."""

    @abstractmethod
    def signal_process(self, container_id: str, exec_id: str, signal: int) -> None:
        """Send ``signal`` to a process."""

    @abstractmethod
    def pause_container(self, container_id: str) -> None:
        """Freeze every process in a container."""

    @abstractmethod
    def resume_container(self, container_id: str) -> None:
        """Thaw a frozen container."""


def merged_env(base: List[str], overrides: Optional[Dict[str, str]]) -> List[str]:
    """``base`` ("K=V" strings) with ``overrides`` replacing or extending it."""
    if not overrides:
        return list(base)
    kept = [entry for entry in base if entry.split("=", 1)[0] not in overrides]
    return kept + [f"{key}={value}" for key, value in overrides.items()]
