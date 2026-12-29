"""The interface a VM sandbox's backend drives its guest through.

Everything that happens inside the VM -- the container, its commands and their
streams -- goes through a ``GuestAgent``. The first implementation is
``KataAgentClient``, for kata-agent, which Kata Containers' guest image (or
initrd) runs as init. Another agent, such as one Ray builds for itself,
replaces it by implementing this interface; the backend's host side doesn't
change.

Containers and processes are described in OCI runtime-spec form (the dicts
``ImageManager`` writes to config.json), which is what every container agent
speaks.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from ray.experimental.sandbox.backend.vm.transport import AgentTransport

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


@dataclass(frozen=True)
class GuestStorage:
    """A filesystem the guest mounts before any container runs, such as the
    VM's virtio-fs share or a block device (``rootfs.RootfsLayout``).

    Attributes:
        driver: How the agent finds it, such as "virtio-fs" or "blk".
        source: What it is to that driver: a virtio-fs tag, or a block
            device's address.
        fstype: Its filesystem's type.
        options: Its mount options.
        mount_point: Where the guest mounts it.
    """

    driver: str
    source: str
    fstype: str
    options: Tuple[str, ...]
    mount_point: str


class GuestAgent(ABC):
    """A connection to the agent that runs a sandbox's workload in its VM."""

    @classmethod
    @abstractmethod
    def connect(
        cls,
        transport: AgentTransport,
        deadline: float,
        alive: Optional[Callable[[], bool]] = None,
    ) -> "GuestAgent":
        """Connect to the agent of a booting VM, once it serves calls.

        Args:
            transport: How the host reaches the VM's guest, from its
                hypervisor's driver (``Vmm.agent_transport``).
            deadline: ``time.monotonic()`` value to give up at.
            alive: Returns False once the VM is gone, which ends the wait.

        Returns:
            The connection.

        Raises:
            TimeoutError: The agent didn't answer before ``deadline``.
            ConnectionError: The VM stopped first.
        """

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
    def create_sandbox(
        self, hostname: str, sandbox_id: str, storages: Sequence[GuestStorage]
    ) -> None:
        """Set up the guest for containers: hostname, shared namespaces, and
        the filesystems the containers run on.

        Args:
            hostname: The guest's hostname.
            sandbox_id: The sandbox's ID.
            storages: What the guest mounts first, from the sandbox's root
                filesystem layout.
        """

    @abstractmethod
    def set_time(self, seconds: float) -> None:
        """Set the guest's wall clock, as seconds since the epoch."""

    @abstractmethod
    def reseed_random(self, data: bytes) -> None:
        """Mix ``data``, random bytes from the host, into the guest kernel's
        random number generator, and reseed it from them at once.

        A VM restored from a snapshot starts with the generator state saved in
        it, the same in every copy, and the guest reseeds on its own only
        later: without this, copies of one snapshot would draw the same
        numbers until then.
        """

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
        self,
        container_id: str,
        exec_id: str,
        process: Dict[str, Any],
        timeout: Optional[float] = None,
    ) -> None:
        """Start a process, an OCI ``process`` object, in a container.

        Args:
            container_id: The container.
            exec_id: The new process's ID.
            process: The OCI process.
            timeout: Seconds to wait for the agent, or None for its default.

        Raises:
            TimeoutError: The agent didn't answer in time. It may still start
                the process.
        """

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
    def pause_container(
        self, container_id: str, timeout: Optional[float] = None
    ) -> None:
        """Freeze every process in a container. One frozen already stays so.

        Args:
            container_id: The container.
            timeout: Seconds to wait for the agent, or None for its default.

        Raises:
            TimeoutError: The agent didn't answer in time; the freeze may
                still take effect.
        """

    @abstractmethod
    def resume_container(
        self, container_id: str, timeout: Optional[float] = None
    ) -> None:
        """Thaw a frozen container. One running already stays so.

        Args:
            container_id: The container.
            timeout: Seconds to wait for the agent, or None for its default.

        Raises:
            TimeoutError: The agent didn't answer in time; the thaw may
                still take effect.
        """


def merged_env(base: List[str], overrides: Optional[Dict[str, str]]) -> List[str]:
    """``base`` ("K=V" strings) with ``overrides`` replacing or extending it."""
    if not overrides:
        return list(base)
    kept = [entry for entry in base if entry.split("=", 1)[0] not in overrides]
    return kept + [f"{key}={value}" for key, value in overrides.items()]
