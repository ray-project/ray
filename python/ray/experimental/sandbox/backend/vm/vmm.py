"""The interface a VM sandbox backend drives its hypervisor through.

Everything that differs between hypervisors that run Kata Containers' guest
sits behind a ``Vmm``: how a VM is started and restored, the channel that
pauses, resumes, snapshots and stops it, the snapshot's format, how the host
reaches the guest's vsock, and how a guest reset is reported. The sandbox's
lifecycle, its guest agent (``backend.vm.agent``) and its root filesystem
(``backend.vm.rootfs``) are the backend's, so another hypervisor, such as
Firecracker or QEMU, is added by writing a ``Vmm`` for it. The first is
``backend.vm.cloud_hypervisor_vmm.CloudHypervisorVmm``.
"""

import os
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, ClassVar, Dict, List, Optional, Tuple

from ray.experimental.sandbox.backend.vm.assets import VmAssets
from ray.experimental.sandbox.backend.vm.transport import AgentTransport

# How many inodes a guest may cache, about, before it drops those it doesn't use
# (``system_container.INIT_SCRIPT``). Each pins about 4 KB on the node: a fixed
# ``Vmm.memory_overhead_bytes`` needs a bound on them.
MAX_GUEST_INODES = 20_000


class VmmError(Exception):
    """The hypervisor refused a request, or reported that the VM failed."""


class SnapshotFormatError(ValueError):
    """A snapshot that the hypervisor's driver can't restore."""


@dataclass(frozen=True)
class VmPaths:
    """The files in a sandbox's bundle that its VM's hypervisor uses: each
    driver names its VM's sockets and logs after these, and uses the ones
    it needs.

    Attributes:
        root_dir: The sandbox's bundle directory.
    """

    root_dir: str

    @property
    def api_socket(self) -> str:
        """The hypervisor's control socket."""
        return os.path.join(self.root_dir, "api.sock")

    @property
    def agent_socket(self) -> str:
        """The host's end of the guest's vsock, for a hypervisor that exposes
        it as a Unix socket."""
        return os.path.join(self.root_dir, "vsock.sock")

    @property
    def serial(self) -> str:
        """The FIFO the guest's serial console is written to."""
        return os.path.join(self.root_dir, "serial.fifo")

    @property
    def event_log(self) -> str:
        """Where the hypervisor logs the VM's events, if it does."""
        return os.path.join(self.root_dir, "events.json")


@dataclass(frozen=True)
class VmSpec:
    """The VM a sandbox boots, as every hypervisor takes it.

    Attributes:
        vcpus: The number of vCPUs.
        memory_mib: The guest's RAM, in MiB.
        fs_socket: The vhost-user-fs socket of the sandbox's share, or None
            for a VM without one. With one, the guest's memory is shared with
            the socket's server.
        tap: The TAP device for the guest's NIC, or None for no NIC.
        mac: The NIC's MAC address, with ``tap``.
    """

    vcpus: int
    memory_mib: int
    fs_socket: Optional[str] = None
    tap: Optional[str] = None
    mac: Optional[str] = None


class VmmControl(ABC):
    """One running VM's control channel."""

    @abstractmethod
    def ping(self, timeout: float = 2.0) -> None:
        """Return once the hypervisor serves requests.

        Args:
            timeout: Seconds to wait for its answer.

        Raises:
            VmmError: The hypervisor answered that it failed.
            OSError: Its control channel isn't up yet, or didn't answer.
        """

    @abstractmethod
    def pause(self, timeout: float = 10.0) -> None:
        """Stop the VM's vCPUs and devices.

        Args:
            timeout: Seconds to wait for the hypervisor's answer.

        Raises:
            VmmError: The hypervisor refused.
            OSError: It didn't answer, such as in ``timeout``; the pause may
                still happen.
        """

    @abstractmethod
    def resume(self, timeout: float = 10.0) -> None:
        """Run a paused VM again.

        Args:
            timeout: Seconds to wait for the hypervisor's answer.

        Raises:
            VmmError: The hypervisor refused.
            OSError: It didn't answer, such as in ``timeout``.
        """

    @abstractmethod
    def snapshot(self, directory: str, timeout: float = 30.0) -> None:
        """Write a paused VM's snapshot into ``directory``.

        Args:
            directory: An empty directory for the snapshot's files.
            timeout: Seconds to wait for the hypervisor's answer.

        Raises:
            TimeoutError: The request outlasted ``timeout``. The save may go
                on, and ``wait_idle`` returns once it ends.
            VmmError: The hypervisor refused, or the save failed.
            OSError: It didn't answer.
        """

    @abstractmethod
    def wait_idle(self, timeout: float = 10.0) -> None:
        """Return once the hypervisor has finished what it was doing, such
        as a snapshot whose request timed out.

        Args:
            timeout: Seconds to wait.

        Raises:
            TimeoutError: It's still busy after ``timeout``.
            VmmError: It refused.
            OSError: It's gone.
        """

    @abstractmethod
    def shutdown(self, timeout: float = 5.0) -> None:
        """Stop the VM and end the hypervisor's process.

        Args:
            timeout: Seconds to wait for the hypervisor's answer.

        Raises:
            VmmError: The hypervisor refused.
            OSError: It didn't answer.
        """


class Vmm(ABC):
    """A hypervisor's driver: what a VM sandbox backend needs of it.

    A driver keeps no state of its own: each call takes the paths of the
    sandbox it's for, so one driver serves every sandbox of its backend.
    """

    #: The hypervisor's name in messages, such as "cloud-hypervisor".
    name: ClassVar[str]
    #: Its binary's name, in a Kata Containers install's bin/ or on PATH.
    binary: ClassVar[str]
    #: The environment variable that names its binary's path instead.
    binary_env: ClassVar[str]
    #: Whether its process must run in a session of its own, out of reach of
    #: the SIGINT a terminal sends its owner's process group: a hypervisor
    #: that stops its VM on SIGINT, whatever the signal's disposition.
    own_session: ClassVar[bool] = False
    #: The compressions its snapshots' memory files can have, by the names
    #: ``runsc checkpoint --compression`` uses.
    compressions: ClassVar[Tuple[str, ...]] = ("none",)
    #: Room in the sandbox's cgroup for what the VM takes beyond the guest's
    #: RAM, so the guest's own OOM handling acts first: the hypervisor, and
    #: virtiofsd with the files it holds open for the inodes the guest caches
    #: (``MAX_GUEST_INODES``).
    memory_overhead_bytes: ClassVar[int] = 192 << 20

    @abstractmethod
    def boot_command(self, assets: VmAssets, paths: VmPaths, spec: VmSpec) -> List[str]:
        """The argv that starts the hypervisor, which boots the VM at once.

        Args:
            assets: The node's binaries and guest images.
            paths: The sandbox's VM files.
            spec: The VM.

        Returns:
            The argv.
        """

    @abstractmethod
    def restore_command(
        self, assets: VmAssets, paths: VmPaths, staged: str
    ) -> List[str]:
        """The argv that starts the hypervisor on a snapshot ``stage_restore``
        staged, with the VM running once it's restored.

        Args:
            assets: The node's binaries and guest images.
            paths: The sandbox's VM files.
            staged: The staged snapshot's directory.

        Returns:
            The argv.
        """

    @abstractmethod
    def control(self, paths: VmPaths) -> VmmControl:
        """The control channel of the sandbox's VM."""

    @abstractmethod
    def agent_transport(self, paths: VmPaths) -> AgentTransport:
        """How the host reaches the sandbox's guest's agent."""

    @abstractmethod
    def fingerprint(self, assets: VmAssets) -> Dict[str, Any]:
        """Identify what a snapshot depends on besides itself: the node's
        hypervisor, guest kernel and image, and the share's server.

        Args:
            assets: The node's binaries and guest images.

        Returns:
            A JSON-able value, which two equal installs share.
        """

    @abstractmethod
    def finish_snapshot(self, state_dir: str, compression: str) -> str:
        """Finish a snapshot ``VmmControl.snapshot`` wrote, such as by
        compressing its memory file, once the VM runs again.

        Args:
            state_dir: The snapshot's directory.
            compression: One of ``compressions``.

        Returns:
            The memory file's name, for ``stage_restore``.
        """

    @abstractmethod
    def stage_restore(
        self,
        state_dir: str,
        memory_file: Optional[str],
        target: str,
        assets: VmAssets,
        paths: VmPaths,
        fs_socket: Optional[str],
    ) -> None:
        """Stage a checkpoint's snapshot in ``target`` for a VM restored with
        ``paths``, the files of the sandbox it's restored into.

        The backend removes ``target`` once the restored guest runs, so the
        hypervisor may keep files of it open, but mustn't need its paths
        after that.

        Args:
            state_dir: The checkpoint's snapshot.
            memory_file: ``finish_snapshot``'s answer, or None for a
                checkpoint that didn't record it.
            target: A new directory to stage it in.
            assets: The node's binaries and guest images.
            paths: The restored sandbox's VM files.
            fs_socket: The restored sandbox's share socket, if it has one.

        Raises:
            SnapshotFormatError: If the snapshot isn't one this driver can
                restore.
        """

    @abstractmethod
    def guest_reset(self, paths: VmPaths) -> bool:
        """Whether the sandbox's guest has reset, which it does only after a
        kernel panic."""

    @abstractmethod
    def snapshots_written(self, paths: VmPaths) -> int:
        """How many snapshots the sandbox's VM has finished writing, so a
        save that outlasted its request can be told to have worked."""
