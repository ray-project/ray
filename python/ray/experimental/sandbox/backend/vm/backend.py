"""VM sandbox backends: each sandbox is a microVM under KVM.

A sandbox here has a Linux kernel of its own, isolated from the node by
hardware virtualization rather than by gVisor's system-call interception. The
host side keeps the gVisor backend's shape: a bundle directory under
/tmp/ray/sandbox/vm owned through a locked owner file, an optional cgroup, a
pin on the cached image, and a launch process in the creating worker's
process group, so the VM dies with the worker. The launch process is a shell
that starts the hypervisor, after any helpers the sandbox needs
(``launch.launch_script``).

``VmSandboxBackend`` holds all of that, which is the same whatever the
hypervisor. A subclass names its hypervisor's driver (``Vmm``, see
``backend.vm.vmm``), as ``CloudHypervisorSandboxBackend`` does, and every
VM backend's bundles share one directory, recording their backend in their
owner file, so any VM backend's reclaim pass finishes a dead owner's sandbox.
``backend/vm/README.md`` says how to add a hypervisor.

Inside the VM, kata-agent (started by Kata Containers' guest image) runs the
sandbox as one container, built from the OCI spec ``ImageManager`` writes for
every sandbox. The sandbox's root filesystem layout (``backend.vm.rootfs``)
decides how its files reach the guest. As in Kata's runtime and Agent
Substrate, the default's root filesystem is a kernel overlay merged on the
host, the image's cached EROFS image under a directory in the bundle, served
to the guest over the sandbox's one virtio-fs share with its host mounts
(``backend.vm.virtiofs``), so its writes land on the node's disk. Every
operation inside the VM goes through ``GuestAgent`` (``backend.vm.agent``),
so another agent can replace kata-agent without changing this module.

Limits: ``cpu`` and ``memory`` need the node's delegated cgroup
(RAY_SANDBOX_CGROUP_PATH), as for a gVisor sandbox, which holds the VM's
process to the CPU quota and pins its CPUs. They also size the VM: its vCPU
count and RAM. The guest panics on running out of memory, which stops the
sandbox with "Sandbox exceeded its enforced memory limit", as a gVisor
sandbox stops at its cgroup limit. A sandbox without limits gets
RAY_SANDBOX_VM_DEFAULT_MEMORY of RAM and RAY_SANDBOX_VM_DEFAULT_VCPUS vCPUs,
at most one per CPU the worker may use: every vCPU slows the guest's boot
and takes memory of its own.

network="public" runs the VM in the gVisor backend's private network
namespace, behind its egress filter (see ``backend.vm.network``). A small
container of Ray's own in each VM, built from the guest image, kills a
timed-out command's processes (``backend.vm.system_container``). A commit
tars the root filesystem's changes on the host. A checkpoint is the
hypervisor's snapshot of the paused VM, with a tar of those changes.
rootless=False is accepted, and changes nothing: the VM never needs host
root.

Refused when the config is built: network="host", which a VM can't share;
``disk``, unless the backend's root filesystem layout caps its writes; and
whatever else the backend's ``supported_features`` leaves out.
"""

import concurrent.futures
import contextlib
import copy
import fcntl
import functools
import glob
import json
import logging
import math
import os
import select
import shutil
import signal
import subprocess
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import (
    IO,
    Any,
    Callable,
    ClassVar,
    Dict,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
    Type,
    Union,
)

from ray.experimental.sandbox._internal import overlayfs
from ray.experimental.sandbox._internal.cgroup import (
    SandboxCgroup,
    SandboxCgroupManager,
    wrap_command,
)
from ray.experimental.sandbox._internal.image_utils import (
    ROOTFS_IMAGE,
    erofs_superblock_fingerprint,
)
from ray.experimental.sandbox.backend.base import (
    _BUNDLE_NAME,
    _OWNER_FILE,
    _VM_BUNDLES_DIRNAME,
    BaseSandboxBackend,
    ExecResult,
    NodeSandboxMixin,
    SandboxStatus,
    _pinned_cpus,
    _release_cgroup,
    _with_host_mounts,
)
from ray.experimental.sandbox.backend.checkpoint_utils import (
    CheckpointPath,
    StagedCheckpoint,
    build_restored_config,
    check_remote_checkpoint_path,
    create_manifest,
    get_current_node_id,
    load_checkpoint_manifest,
)
from ray.experimental.sandbox.backend.features import (
    SandboxFeature,
    unsupported_message,
)
from ray.experimental.sandbox.backend.netns import (
    PublicNetworkMixin,
    _check_public_network_host,
    _holder_namespace_ids,
    _namespace_ids,
    _write_egress_ruleset,
)
from ray.experimental.sandbox.backend.vm import (
    launch,
    network,
    system_container,
    virtiofs,
)
from ray.experimental.sandbox.backend.vm.agent import (
    STDERR,
    STDOUT,
    GuestAgent,
    GuestNetwork,
    merged_env,
)
from ray.experimental.sandbox.backend.vm.assets import (
    VmAssets,
    check_kvm,
    find_assets,
)
from ray.experimental.sandbox.backend.vm.kata_agent import (
    KataAgentClient,
)
from ray.experimental.sandbox.backend.vm.portability import (
    content_fingerprint,
    copy_sparse,
    cpu_incompatibility,
    host_cpu,
)
from ray.experimental.sandbox.backend.vm.rootfs import (
    RootfsLayout,
    VirtioFsRootfs,
    wait_for_helper,
)
from ray.experimental.sandbox.backend.vm.ttrpc import (
    TtrpcConnectionError,
    TtrpcError,
)
from ray.experimental.sandbox.backend.vm.vmm import (
    SnapshotFormatError,
    Vmm,
    VmmControl,
    VmmError,
    VmPaths,
    VmSpec,
)
from ray.experimental.sandbox.config import (
    DEFAULT_PUBLIC_ALLOWLIST,
    SandboxConfig,
    parse_memory_bytes,
    pop_removed_readonly,
)
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxExecError,
    SandboxFileTooLargeError,
    SandboxNotFoundError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.image_manager import BaseImageManager

logger = logging.getLogger(__name__)

_RAY_SANDBOX_DIR = "/tmp/ray/sandbox"
# VM bundles live apart from gVisor's, so neither backend's reclaim pass
# takes the other's bundles.
_VM_DIR = os.path.join(_RAY_SANDBOX_DIR, _VM_BUNDLES_DIRNAME)
# Checkpoints taken without a checkpoint_path, next to the bundles: on the
# filesystem a node may mount there for the bundles' overlay layers (see
# overlayfs._check_upper_filesystem), so writing one copies nothing, and it
# lasts as long as the bundles. The reclaim passes take only bundles' names.
_VM_CHECKPOINTS_DIR = os.path.join(_VM_DIR, "checkpoints")
# Shared with the gVisor backend, which holds it while picking CPUs too.
_CPUS_LOCK_FILE = os.path.join(_RAY_SANDBOX_DIR, "cpus.lock")

# The one container in each VM.
_CONTAINER_ID = "sandbox"

_MIB = 1 << 20
_DEFAULT_MEMORY_ENV = "RAY_SANDBOX_VM_DEFAULT_MEMORY"
_DEFAULT_MEMORY = "2Gi"
_DEFAULT_VCPUS_ENV = "RAY_SANDBOX_VM_DEFAULT_VCPUS"
_DEFAULT_VCPUS = 2
# The smallest VM the guest kernel and kata-agent leave room for a workload
# in. A VM booted from an initrd, which it unpacks into RAM, needs more.
_MIN_MEMORY_MIB = 256

# The launch process stays in its owner's process group (see the gVisor
# backend), so it ignores the SIGINT and SIGQUIT a terminal sends that group.
_IGNORE_INTERRUPTS = "trap '' INT QUIT; "

# Mounts container engines add that the gVisor spec leaves to gVisor, which
# provides them itself.
_ENGINE_MOUNTS = (
    {
        "destination": "/dev/pts",
        "type": "devpts",
        "source": "devpts",
        "options": [
            "nosuid",
            "noexec",
            "newinstance",
            "ptmxmode=0666",
            "mode=0620",
            "gid=5",
        ],
    },
    {
        "destination": "/dev/shm",
        "type": "tmpfs",
        "source": "shm",
        "options": ["nosuid", "noexec", "nodev", "mode=1777"],
    },
    {
        "destination": "/dev/mqueue",
        "type": "mqueue",
        "source": "mqueue",
        "options": ["nosuid", "noexec", "nodev"],
    },
)

# What container engines hide and make read-only in /proc and /sys, which
# the gVisor spec leaves out, as gVisor emulates /proc. In a VM the
# container's root is the guest kernel's, which could otherwise rewrite its
# sysctls: kernel.core_pattern runs a program as root outside the container,
# and vm.panic_on_oom and kernel.panic are how the sandbox stops when it runs
# out of memory.
_ENGINE_MASKED_PATHS = (
    "/proc/acpi",
    "/proc/asound",
    "/proc/kcore",
    "/proc/keys",
    "/proc/latency_stats",
    "/proc/timer_list",
    "/proc/timer_stats",
    "/proc/sched_debug",
    "/proc/scsi",
    "/sys/firmware",
    "/sys/devices/virtual/powercap",
)
_ENGINE_READONLY_PATHS = (
    "/proc/bus",
    "/proc/fs",
    "/proc/irq",
    "/proc/sys",
    "/proc/sysrq-trigger",
)

# How long kata-agent keeps reading a command's stream after it exits.
_DRAIN_SECONDS = 0.5
# How long the agent gets to start a command.
_EXEC_START_SECONDS = 30.0
# How long a timed-out command's streams get to end after it's killed.
_EXEC_KILL_GRACE_SECONDS = 5.0
# How long an exec's timeout waits for its command's processes to be killed.
_EXEC_KILL_SECONDS = 10.0
# How long a kill first waits to retry a thaw that timed out, and at most.
_THAW_RETRY_SECONDS = 0.1
_THAW_RETRY_MAX_SECONDS = 5.0
# How long an export waits for the guest to write its cached writes out.
_SYNC_SECONDS = 60.0
# A checkpoint first drops the guest's cached inodes if it holds this many.
# Each cost a checkpoint and its restore about 75 us together; without any, the
# sandbox's next Python start took 0.3 s longer.
_DROP_INODES_ABOVE = 5000
# How long a checkpoint waits for that.
_DROP_SECONDS = 5.0
# How many bytes from the host's generator reseed a restored guest's.
_RESEED_BYTES = 512
# How long a reclaim pass waits for a dead owner's VM helper to exit.
_RECLAIM_HELPER_SECONDS = 5.0
# How long a checkpoint waits, after a save that outlasted its request ends,
# for the hypervisor to show the snapshot written (Vmm.snapshots_written).
_SNAPSHOT_EVENT_SECONDS = 2.0
# The exit status reported for a command whose VM went away under it: the
# command was killed (128 + SIGKILL).
_KILLED_STATUS = 128 + signal.SIGKILL
# The exit status of a command that couldn't start, as `runsc exec` reports.
_START_FAILED_STATUS = 128
_OOM_MARKERS = ("Out of memory", "panic_on_oom")
# A checkpoint's fs/: the root filesystem's changes, and the bundle files.
_CHECKPOINT_UPPER = "upper.tar"
_CHECKPOINT_FILES = "files"
_SERIAL_TAIL_BYTES = 64 * 1024
# How much of a VM's serial console the bundle keeps (see _SerialLog).
_SERIAL_LOG_MAX_BYTES = 4 << 20
# How big the log of a VM's hypervisor and helpers gets, and how often that's
# checked.
_VMM_LOG_MAX_BYTES = 4 << 20
_VMM_LOG_CHECK_SECONDS = 10


def _process_start_time(pid: int) -> Optional[str]:
    """The start time of ``pid`` in clock ticks, which tells pids apart."""
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as f:
            stat = f.read()
    except OSError:
        return None
    # The command name, field 2, may contain spaces; it ends at the last ')'.
    fields = stat.rsplit(")", 1)[-1].split()
    return fields[19] if len(fields) > 19 else None


def _tail(path: str, size: int = _SERIAL_TAIL_BYTES) -> str:
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            f.seek(max(0, f.tell() - size))
            return f.read().decode("utf-8", errors="replace")
    except OSError:
        return ""


def _cap_log(path: str, max_bytes: int) -> None:
    """Drop all but the end of a log over ``max_bytes`` that other processes
    append to.

    They opened it with O_APPEND, so what they write next lands after the end
    kept here. What they write while this runs may be lost.

    Args:
        path: The log.
        max_bytes: The size it may reach.
    """
    try:
        if os.path.getsize(path) <= max_bytes:
            return
        end = _tail(path).encode("utf-8")
        os.truncate(path, 0)
        with open(path, "ab") as log:
            log.write(end)
    except OSError as err:
        logger.debug("Couldn't cap %s: %s", path, err)


def _serial_tail(root_dir: str, size: int = _SERIAL_TAIL_BYTES) -> str:
    """The end of a VM's serial console, across ``_SerialLog``'s rotation."""
    path = os.path.join(root_dir, "serial.log")
    text = _tail(path, size)
    if len(text) < size:
        text = _tail(f"{path}.1", size - len(text)) + text
    return text


class _SerialLog:
    """Appends a VM's serial console to ``serial.log`` through a FIFO.

    Cloud Hypervisor truncates its serial file whenever the guest resets,
    which a guest does after a kernel panic, so the panic's message would be
    gone by the time anyone asks why the sandbox stopped. A FIFO has nothing
    to truncate. This end opens it for writing too, so the read side never
    sees an end of file while the VM reopens it across a reset.

    The guest decides how much it writes, so the log is kept to
    ``_SERIAL_LOG_MAX_BYTES``: past it, ``serial.log`` becomes
    ``serial.log.1``, replacing the one before.

    The same thread keeps ``vmm.log`` within ``_VMM_LOG_MAX_BYTES``. The
    launch process's children append to that file themselves, so that their
    last words are in it the moment they exit, and a guest can have virtiofsd
    warn about its requests as often as it likes.
    """

    def __init__(self, root_dir: str):
        self.fifo = VmPaths(root_dir).serial
        self.path = os.path.join(root_dir, "serial.log")
        self._vmm_log = os.path.join(root_dir, "vmm.log")
        os.mkfifo(self.fifo, 0o600)
        self._fd = os.open(self.fifo, os.O_RDWR | os.O_NONBLOCK)
        # Wakes the copier to stop, so close() doesn't wait out a poll.
        self._wake_read, self._wake_write = os.pipe()
        self._closed = False
        self._close_lock = threading.Lock()
        self._thread = threading.Thread(
            target=self._copy, name="vm-serial", daemon=True
        )
        self._thread.start()

    def _copy(self) -> None:
        # poll, not select, which can't watch an fd past 1023, as a process
        # running many sandboxes has.
        poller = select.poll()
        poller.register(self._fd, select.POLLIN)
        poller.register(self._wake_read, select.POLLIN)
        log = self._write(None, b"")
        try:
            while True:
                ready = poller.poll(_VMM_LOG_CHECK_SECONDS * 1000)
                _cap_log(self._vmm_log, _VMM_LOG_MAX_BYTES)
                stopping = any(fd == self._wake_read for fd, _ in ready)
                # Copy what's there before stopping: the last thing a VM
                # writes may say why it stopped.
                while True:
                    try:
                        data = os.read(self._fd, 1 << 16)
                    except BlockingIOError:
                        break
                    except OSError:
                        return
                    if not data:
                        break
                    log = self._write(log, data)
                if stopping:
                    return
        finally:
            if log is not None:
                log.close()
            # The copier owns these, so no other thread closes an fd that
            # it may still be reading.
            os.close(self._fd)
            os.close(self._wake_read)

    def _write(self, log: Optional[IO[bytes]], data: bytes) -> Optional[IO[bytes]]:
        """Append ``data`` to the log, rotating it past its cap, and return
        the log file left open.

        A write that fails, such as on a full disk, loses ``data`` rather than
        stopping the copier: the FIFO needs its reader while the VM lives, or
        Cloud Hypervisor's next open of it, on a restore, waits for one.
        """
        try:
            if log is not None and log.tell() + len(data) > _SERIAL_LOG_MAX_BYTES:
                log.close()
                log = None
                os.replace(self.path, f"{self.path}.1")
            if log is None:
                log = open(self.path, "ab", buffering=0)
            log.write(data)
        except OSError as err:
            logger.debug("Dropped VM serial output in %s: %s", self.path, err)
        return log

    def close(self) -> None:
        """Stop copying, once the VM is gone. Only the first call acts."""
        with self._close_lock:
            if self._closed:
                return
            self._closed = True
        try:
            os.write(self._wake_write, b"\0")
        except OSError:
            pass  # The copier stopped already, on a read error.
        self._thread.join(1)
        os.close(self._wake_write)


def _freeze_guard(meta: Dict[str, Any]) -> "threading.RLock":
    """The lock around a sandbox's freezes (``_freeze``) and pause state."""
    return meta.setdefault("freeze_guard", threading.RLock())


class _Hold:
    """Holds ``lock`` from entering the context until ``release()`` or its
    end, whichever comes first.

    Args:
        lock: The lock to hold.
    """

    def __init__(self, lock: Any):
        self._lock = lock
        self._held = False

    def __enter__(self) -> "_Hold":
        self._lock.acquire()
        self._held = True
        return self

    def release(self) -> None:
        """Release the lock early; the context's end then leaves it."""
        if self._held:
            self._held = False
            self._lock.release()

    def __exit__(self, *exc_info: Any) -> None:
        self.release()


class _ExecStarts:
    """Keeps commands from starting while a checkpoint has the VM paused.

    A paused VM's agent answers nothing, and a restore in place replaces it,
    so a command that started then would fail by no fault of its own. It
    waits instead, and starts once the sandbox runs again.
    """

    def __init__(self) -> None:
        self._changed = threading.Condition()
        self._held = False
        self._starting = 0

    def begin(self, deadline: Optional[float]) -> bool:
        """Wait until commands may start, then count one as starting, until
        ``end()``.

        Args:
            deadline: The ``time.monotonic()`` time to wait until, or None for
                no limit.

        Returns:
            Whether it may start; False if the deadline passed first.
        """
        with self._changed:
            if not self._changed.wait_for(
                lambda: not self._held,
                None if deadline is None else max(0.0, deadline - time.monotonic()),
            ):
                return False
            self._starting += 1
            return True

    def end(self) -> None:
        """The agent answered, or didn't in time, for one ``begin()``."""
        with self._changed:
            self._starting -= 1
            self._changed.notify_all()

    @contextlib.contextmanager
    def held(self) -> Iterator[None]:
        """Let no command start until ``release()`` or the context's end,
        whichever comes first. Entering it waits until the agent has answered
        for those that are starting, or their callers gave up."""
        with self._changed:
            self._held = True
            self._changed.wait_for(lambda: not self._starting, _EXEC_START_SECONDS)
        try:
            yield
        finally:
            self.release()

    def release(self) -> None:
        """Let commands start again; a no-op if they may already."""
        with self._changed:
            self._held = False
            self._changed.notify_all()


def _exec_starts(meta: Dict[str, Any]) -> _ExecStarts:
    """A sandbox's ``_ExecStarts``."""
    return meta.setdefault("exec_starts", _ExecStarts())


def _start_timeout(deadline: Optional[float]) -> float:
    """How long a command's start may take, by its ``time.monotonic()``
    ``deadline``, if any."""
    if deadline is None:
        return _EXEC_START_SECONDS
    return min(_EXEC_START_SECONDS, max(0.0, deadline - time.monotonic()))


def _vm_lock(meta: Dict[str, Any]) -> "threading.Lock":
    """The lock around stopping a sandbox's VM and replacing it, so a delete
    never misses the VM a checkpoint's restore in place starts."""
    return meta.setdefault("vm_lock", threading.Lock())


@dataclass(frozen=True)
class _RestoreFrom:
    """A checkpoint that a sandbox's VM is restored from.

    Attributes:
        path: The checkpoint's directory.
        manifest: Its manifest.
    """

    path: str
    manifest: Dict[str, Any]

    @property
    def vm(self) -> Dict[str, Any]:
        """What the manifest records about the VM."""
        return self.manifest.get("vm") or {}

    @property
    def state_dir(self) -> str:
        return os.path.join(self.path, "state")

    @property
    def saved_upper(self) -> str:
        return os.path.join(self.path, "fs", _CHECKPOINT_UPPER)

    @property
    def saved_files(self) -> str:
        return os.path.join(self.path, "fs", _CHECKPOINT_FILES)


@dataclass
class _NewSandbox:
    """A sandbox being created or restored, with what it has so far.

    ``_provision`` makes it with the sandbox's bundle, owner file and cgroup,
    its start step (``_boot_new_vm`` or ``_restore_new_vm``) fills in the
    rest, and ``_provision`` then registers it, or stops and deletes whatever
    of it there is if the start fails.
    """

    config: SandboxConfig
    assets: VmAssets
    sandbox_id: str
    root_dir: str
    owner_file: Optional[IO[str]] = None
    cgroup: Optional[SandboxCgroup] = None
    cpus: List[int] = field(default_factory=list)
    image_dir: Optional[str] = None
    cwd: str = "/"
    spec: Dict[str, Any] = field(default_factory=dict)
    rootfs: Optional[RootfsLayout] = None
    egress_allowlist: Optional[List[str]] = None
    serial: Optional[_SerialLog] = None
    proc: Optional[subprocess.Popen] = None
    agent: Optional[GuestAgent] = None


class VmSandboxBackend(NodeSandboxMixin, PublicNetworkMixin, BaseSandboxBackend):
    """Runs each sandbox as a microVM with a kernel of its own, under the
    hypervisor that ``vmm`` drives.

    A subclass names its hypervisor's driver (``vmm``), and declares its
    registry ``name``, ``checkpoint_format`` and ``supported_features``. It
    may also choose another root filesystem layout (``rootfs_class``) or
    guest agent (``agent_class``). See ``backend/vm/README.md``.
    """

    # The hypervisor's driver. It keeps no state, so one serves every sandbox.
    vmm: ClassVar[Vmm]
    # How the sandbox's root filesystem reaches its VM.
    rootfs_class: ClassVar[Type[RootfsLayout]] = VirtioFsRootfs
    # The guest's agent, through which everything inside the VM happens.
    agent_class: ClassVar[Type[GuestAgent]] = KataAgentClient

    @classmethod
    def validate_config(cls, config: SandboxConfig) -> None:
        if config.network == "host":
            raise ValueError(
                f"network='host' isn't available with backend={cls.name!r}: "
                "a VM has its own kernel and can't share the node's network "
                "namespace."
            )
        if (
            parse_memory_bytes(config.disk)
            and SandboxFeature.DISK_LIMIT not in cls.supported_features
        ):
            raise ValueError(
                unsupported_message(
                    cls.name,
                    SandboxFeature.DISK_LIMIT,
                    "its root filesystem's writes land in a directory on the "
                    "node, which has no size cap yet. Create the sandbox "
                    "without disk.",
                )
            )
        if 0 < (parse_memory_bytes(config.memory) or 0) < _MIN_MEMORY_MIB * _MIB:
            raise ValueError(
                f"A {cls.name} sandbox needs at least {_MIN_MEMORY_MIB} MiB "
                f"of memory for its kernel and agent; got memory={config.memory!r}."
            )
        super().validate_config(config)

    @classmethod
    def node_assets(cls) -> VmAssets:
        """This node's hypervisor, guest kernel and image, and virtiofsd.

        Returns:
            Their paths.

        Raises:
            SandboxCreationError: If any of them is missing.
        """
        return find_assets(cls.name, cls.vmm.binary, cls.vmm.binary_env)

    def __init__(self, image_manager: Optional[BaseImageManager] = None):
        super().__init__(image_manager=image_manager)
        self._sandbox_metadata: Dict[str, Dict[str, Any]] = {}
        # The node's default resolvers (RAY_SANDBOX_DEFAULT_DNS) that a
        # sandbox of this backend has reached.
        self._reachable_node_dns: Set[Tuple[str, ...]] = set()

    # --- Create -----------------------------------------------------------

    def create_sandbox(self, config: SandboxConfig) -> str:
        """Boot a microVM for ``config`` and start its workload container."""
        if config.backend != self.name:
            # A config built without naming a backend is gVisor's. This
            # backend runs it, so it must pass this backend's refusals, and
            # its checkpoints must record this backend, which restores them.
            config = copy.copy(config)
            config.backend = self.name
            type(self).validate_config(config)
        assets = self._check_host_requirements(config)
        sandbox_id = self._provision(config, assets, self._boot_new_vm)
        self._check_dns_reachable(config, sandbox_id)
        return sandbox_id

    def _check_host_requirements(self, config: SandboxConfig) -> VmAssets:
        """Fail early when the node lacks what the sandbox needs: the
        binaries network="public" runs, the hypervisor and its guest assets,
        and KVM.

        Args:
            config: The sandbox's configuration.

        Returns:
            The node's assets.
        """
        _check_public_network_host(config, network.HOST_BINARIES, ("iproute2",))
        assets = self.node_assets()
        check_kvm(self.name)
        return assets

    def _provision(
        self,
        config: SandboxConfig,
        assets: VmAssets,
        start: Callable[[_NewSandbox], None],
        action: str = "create",
    ) -> str:
        """Make a new sandbox's bundle, owner file and cgroup, start its VM
        in them with ``start``, and register it.

        Shared by create and restore, as in the gVisor backend, so that a
        restored sandbox is owned, limited and reclaimed the same way as a
        created one. If the start fails, this stops and deletes whatever it
        made of the sandbox.

        Args:
            config: The sandbox's configuration.
            assets: The node's assets, from ``_check_host_requirements``.
            start: Boots the VM (``_boot_new_vm``) or restores it
                (``_restore_new_vm``), filling in the ``_NewSandbox``.
            action: What the caller does, for error messages.

        Returns:
            The new sandbox's ID.
        """
        cgroups = self._cgroup_manager_for(config)
        self._maybe_reclaim_unowned_bundles()

        sandbox_id = f"ray-sandbox-{uuid.uuid4().hex[:12]}"
        root_dir = os.path.join(_VM_DIR, sandbox_id)
        new = _NewSandbox(config, assets, sandbox_id, root_dir)
        memory_bytes = parse_memory_bytes(config.memory) or 0
        try:
            os.makedirs(_VM_DIR, mode=0o755, exist_ok=True)
            os.makedirs(root_dir, mode=0o700)
            if cgroups is not None:
                with open(_CPUS_LOCK_FILE, "a", encoding="utf-8") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    new.cpus = cgroups.choose_cpus(config.cpu, _cpus_in_use())
                    new.owner_file = _own_bundle(config, root_dir, new.cpus)
                new.cgroup = cgroups.allocate(
                    sandbox_id,
                    config.cpu,
                    memory_bytes + self.vmm.memory_overhead_bytes
                    if memory_bytes
                    else 0,
                    new.cpus,
                )
            else:
                new.owner_file = _own_bundle(config, root_dir, new.cpus)
            start(new)
            if new.cgroup is not None:
                new.cgroup.verify(new.proc.pid)
            # The namespaces set_egress_allowlist must find behind netns.pid,
            # read while the holder is known to run the sandbox's network.
            netns_ids = (
                _holder_namespace_ids(root_dir) if config.network == "public" else None
            )
        except BaseException as err:
            if new.agent is not None:
                new.agent.close()
            if new.proc is not None:
                _stop_vmm(new.proc, self.vmm.control(VmPaths(root_dir)))
                # As a delete does, so nothing writes in the bundle while
                # it's removed.
                _ignore_errors(new.rootfs.wait_helper_exit)
            if new.serial is not None:
                new.serial.close()
            if _release_cgroup(sandbox_id, new.cgroup):
                # As the gVisor backend does: a pull that failed may have
                # pinned the image already.
                self._image_manager.release_image(config.image, sandbox_id)
                _remove_bundle(root_dir)
            if new.owner_file is not None:
                new.owner_file.close()
            if isinstance(err, SandboxError) or not isinstance(err, Exception):
                raise
            raise SandboxCreationError(
                f"Failed to {action} {self.name} sandbox: {err}"
            ) from err

        self._sandbox_metadata[sandbox_id] = {
            "root_dir": root_dir,
            "cwd": new.cwd,
            "config": config,
            "spec": new.spec,
            "proc": new.proc,
            "agent": new.agent,
            "cgroup": new.cgroup,
            "owner_file": new.owner_file,
            "serial": new.serial,
            "rootfs": new.rootfs,
            "status": SandboxStatus.RUNNING,
            "image_dir": new.image_dir,
            # What a restore in place launches the VM with again.
            "assets": assets,
            "cpus": new.cpus,
            # As for a gVisor sandbox (see PublicNetworkMixin). The holder
            # always makes the namespace's user namespace too.
            "egress_allowlist": new.egress_allowlist,
            "egress_lock": threading.Lock(),
            "egress_device": network.TAP,
            "netns_ids": netns_ids,
            "enter_userns": netns_ids is None
            or netns_ids[0] != _namespace_ids(os.getpid())[0],
        }
        return sandbox_id

    def _boot_new_vm(self, new: _NewSandbox) -> None:
        """Boot a created sandbox's VM and start its workload's containers."""
        self._pull_image(new)
        self._prepare_bundle(new)
        api, deadline = self._launch_vm(new)
        new.agent = self._boot_workload(
            new.config,
            new.sandbox_id,
            new.root_dir,
            new.proc,
            api,
            new.spec,
            new.rootfs,
            deadline,
        )

    def _pull_image(self, new: _NewSandbox) -> str:
        """Pull a new sandbox's image, pinned in the cache by the sandbox's
        ID while it lives: its EROFS image is the root filesystem's lower
        layer."""
        new.image_dir = self._image_manager.pull_image(
            new.config.image,
            timeout_seconds=new.config.timeout_seconds,
            instance_id=new.sandbox_id,
        )
        return new.image_dir

    def _prepare_bundle(self, new: _NewSandbox) -> None:
        """Lay out a new sandbox's bundle for its VM, on its pulled image:
        the container's spec, its root filesystem, and for network="public",
        the egress ruleset."""
        config = new.config
        new.cwd = config.workdir or self._image_manager.get_workdir(config.image) or "/"
        new.spec = self._container_spec(config, new.root_dir, new.cwd)
        new.rootfs = self.rootfs_class(
            new.root_dir, os.path.join(new.image_dir, ROOTFS_IMAGE), new.spec
        )
        if config.network == "public":
            new.egress_allowlist = list(
                config.cidr_allowlist
                if config.cidr_allowlist is not None
                else DEFAULT_PUBLIC_ALLOWLIST
            )
            # Loaded by the launch script inside the sandbox's network
            # namespace, before the VM starts.
            _write_egress_ruleset(
                new.root_dir, new.egress_allowlist, config.dns, network.TAP
            )

    def _launch_vm(
        self, new: _NewSandbox, staged: Optional[str] = None
    ) -> Tuple[VmmControl, float]:
        """Start a new sandbox's VM, booted, or restored from the snapshot
        staged at ``staged``, with its serial log.

        Args:
            new: The sandbox, with its bundle laid out.
            staged: A snapshot staged by ``_stage_snapshot``, or None to boot.

        Returns:
            The VM's control channel, and the ``time.monotonic()`` deadline
            for it to come up: from the launch, so unpacking a big
            checkpoint's files and memory beforehand doesn't eat into it.
        """
        new.serial = _SerialLog(new.root_dir)
        deadline = time.monotonic() + new.config.timeout_seconds
        new.proc, api = self._launch(
            new.assets,
            new.config,
            new.root_dir,
            new.cgroup,
            new.cpus,
            new.rootfs,
            restore=staged,
        )
        _record_vmm(new.owner_file, new.proc.pid)
        return api, deadline

    def _container_spec(
        self, config: SandboxConfig, root_dir: str, cwd: str
    ) -> Dict[str, Any]:
        """The OCI spec of the VM's container: what a gVisor sandbox gets,
        adjusted for a Linux kernel instead of gVisor's."""
        config_path = self._image_manager.prepare_oci_bundle(
            root_dir=root_dir,
            container_cwd=cwd,
            image=config.image,
            env_dict=config.env,
            cpu=config.cpu,
            memory=config.memory,
            capabilities=config.capabilities,
            network=config.network,
            dns=config.dns,
            _oci_spec_transform_fn=_with_host_mounts(config),
            disk=config.disk,
        )
        with open(config_path, encoding="utf-8") as f:
            spec = json.load(f)
        annotations = {
            key: value
            for key, value in (spec.get("annotations") or {}).items()
            if not key.startswith("dev.gvisor.")
        }
        spec["annotations"] = annotations
        linux = spec.setdefault("linux", {})
        # The guest is the sandbox: the container shares its network, which
        # is loopback only for "none" and "sandbox", and adds the VM's NIC
        # for "public". The VM's size and the host cgroup enforce the limits.
        linux["namespaces"] = [
            ns for ns in linux.get("namespaces") or [] if ns.get("type") != "network"
        ]
        linux.pop("resources", None)
        # A spec that lists either, even as empty, keeps its own.
        linux.setdefault("maskedPaths", list(_ENGINE_MASKED_PATHS))
        linux.setdefault("readonlyPaths", list(_ENGINE_READONLY_PATHS))
        _fit_capabilities_to_bounding_set(spec)
        mounts = spec.setdefault("mounts", [])
        present = {mount.get("destination") for mount in mounts}
        mounts.extend(
            dict(mount)
            for mount in _ENGINE_MOUNTS
            if mount["destination"] not in present
        )
        spec.setdefault("root", {})["readonly"] = False
        return spec

    def _launch(
        self,
        assets: VmAssets,
        config: SandboxConfig,
        root_dir: str,
        cgroup: Optional[SandboxCgroup],
        cpus: List[int],
        rootfs: RootfsLayout,
        restore: Optional[str] = None,
    ) -> Tuple[subprocess.Popen, VmmControl]:
        """Start the hypervisor, which boots the VM at once, after the
        helpers it needs: ``rootfs``'s, such as virtiofsd for the share, and
        the network namespace for network="public".

        With ``restore``, a staged snapshot's directory, the VM is restored
        from it instead, with the vCPUs and RAM it was saved with.
        """
        paths = VmPaths(root_dir)
        fs_socket = rootfs.fs_socket
        if restore is not None:
            argv = self.vmm.restore_command(assets, paths, restore)
        else:
            argv = self._boot_command(assets, config, root_dir, cpus, fs_socket)
        if self.vmm.own_session:
            # A hypervisor that shuts the VM down on SIGINT, whatever its
            # disposition when it starts, such as Cloud Hypervisor, runs in a
            # session of its own, out of reach of a terminal's Ctrl-C to its
            # owner's process group. The setsid process that forks it stays
            # in that group, ignoring SIGINT and SIGQUIT, as the gVisor
            # launch process does, and the hypervisor dies with it: a kill of
            # the owner's group, which the raylet sends when a worker exits,
            # still stops the VM.
            argv = [
                "setsid",
                "--fork",
                "--wait",
                "setpriv",
                "--pdeathsig",
                "KILL",
                "--",
            ] + argv
        argv = launch.launch_script(
            argv,
            root_dir,
            ignore_interrupts=_IGNORE_INTERRUPTS,
            public_network=config.network == "public",
            virtiofsd=rootfs.helper_command(assets),
            virtiofsd_socket=fs_socket,
        )
        argv = wrap_command(argv, cgroup, config.oom_score_adj)
        with open(os.path.join(root_dir, "vmm.log"), "ab") as log:
            proc = subprocess.Popen(
                argv, stdin=subprocess.DEVNULL, stdout=log, stderr=log
            )
        return proc, self.vmm.control(paths)

    @classmethod
    def _boot_command(
        cls,
        assets: VmAssets,
        config: SandboxConfig,
        root_dir: str,
        cpus: List[int],
        fs_socket: Optional[str],
    ) -> List[str]:
        """The hypervisor's argv that boots a new sandbox's VM, sized for
        ``config``."""
        if cpus:
            vcpus = len(cpus)
        elif config.cpu > 0:
            vcpus = min(math.ceil(config.cpu), len(os.sched_getaffinity(0)))
        else:
            vcpus = min(len(os.sched_getaffinity(0)), _default_vcpus())
        default_memory = os.environ.get(_DEFAULT_MEMORY_ENV) or _DEFAULT_MEMORY
        memory_bytes = parse_memory_bytes(config.memory) or parse_memory_bytes(
            default_memory
        )
        memory_mib = memory_bytes // _MIB
        if memory_mib < _MIN_MEMORY_MIB:
            # Only the node's default can be: validate_config refuses a
            # smaller memory.
            raise SandboxCreationError(
                f"A {cls.name} sandbox needs at least {_MIN_MEMORY_MIB} MiB "
                f"of memory for its kernel and agent; the node's "
                f"{_DEFAULT_MEMORY_ENV} is {default_memory!r}."
            )
        public = config.network == "public"
        return cls.vmm.boot_command(
            assets,
            VmPaths(root_dir),
            VmSpec(
                vcpus=vcpus,
                memory_mib=memory_mib,
                fs_socket=fs_socket,
                tap=network.TAP if public else None,
                mac=network.GUEST_MAC if public else None,
            ),
        )

    def _boot_workload(
        self,
        config: SandboxConfig,
        sandbox_id: str,
        root_dir: str,
        proc: subprocess.Popen,
        api: VmmControl,
        spec: Dict[str, Any],
        rootfs: RootfsLayout,
        deadline: float,
    ) -> GuestAgent:
        """Wait for the guest's agent, mount ``rootfs``'s filesystems, and
        create and start the container on its root, by ``deadline``."""
        agent = self._connect_agent(config, root_dir, proc, api, deadline)
        # Each of the agent's calls has a time limit of its own, and the
        # create's holds over them all: past it, the connection is closed
        # under them.
        expired = threading.Event()

        def expire() -> None:
            expired.set()
            agent.close()

        timer = threading.Timer(max(0.0, deadline - time.monotonic()), expire)
        timer.daemon = True
        timer.start()

        def timed_out() -> SandboxTimeoutError:
            return SandboxTimeoutError(
                _vm_failure(
                    root_dir,
                    "The sandbox VM didn't start its container within "
                    f"{config.timeout_seconds} seconds",
                )
            )

        try:
            agent.create_sandbox(
                spec.get("hostname") or "", sandbox_id, rootfs.guest_storages()
            )
            if config.network == "public":
                agent.configure_network(
                    GuestNetwork(
                        mac=network.GUEST_MAC,
                        name=network.GUEST_INTERFACE,
                        address=network.GUEST_ADDRESS,
                        prefix=network.PREFIX,
                        gateway=network.GATEWAY,
                        mtu=network.MTU,
                    )
                )
            spec = rootfs.guest_spec(spec)
            agent.create_container(_CONTAINER_ID, spec, rootfs.guest_root)
            agent.start_container(_CONTAINER_ID)
            # After the sandbox's container, whose PID namespace it joins. Its
            # root filesystem is the guest's own.
            agent.create_container(
                system_container.CONTAINER_ID,
                system_container.spec(),
                "/",
                join_pid_namespace=True,
            )
            agent.start_container(system_container.CONTAINER_ID)
        except (TtrpcError, TtrpcConnectionError, VmmError) as err:
            agent.close()
            if expired.is_set():
                raise timed_out() from err
            raise SandboxCreationError(
                _vm_failure(
                    root_dir,
                    f"The sandbox VM's agent couldn't start the container: {err}",
                )
            ) from err
        except BaseException:
            agent.close()
            raise
        finally:
            timer.cancel()
            timer.join()
        if expired.is_set():
            raise timed_out()  # Just as the container started.
        return agent

    def _connect_restored(
        self,
        config: SandboxConfig,
        root_dir: str,
        proc: subprocess.Popen,
        api: VmmControl,
        deadline: float,
    ) -> GuestAgent:
        """Reconnect to a restored guest's agent, set its wall clock, which
        stopped when the VM was saved, and reseed its kernel's random number
        generator.

        Every copy restored from one snapshot starts with the generator state
        saved in it, and the guest kernel, which has no VM generation ID
        driver, reseeds on its own only on a timer, up to a minute later.
        Until then the copies would draw the same random numbers. The guest
        runs from its restore until the reseed, so what it draws in that
        moment can still repeat; what processes seeded from the kernel before
        the save, such as a language runtime's generator, is theirs to
        reseed, as for a gVisor sandbox.
        """
        agent = self._connect_agent(config, root_dir, proc, api, deadline)
        try:
            agent.set_time(time.time())
            agent.reseed_random(os.urandom(_RESEED_BYTES))
        except (TtrpcError, TtrpcConnectionError) as err:
            agent.close()
            raise SandboxCreationError(
                _vm_failure(root_dir, f"The restored VM's agent failed: {err}")
            ) from err
        return agent

    @classmethod
    def _connect_agent(
        cls,
        config: SandboxConfig,
        root_dir: str,
        proc: subprocess.Popen,
        api: VmmControl,
        deadline: float,
    ) -> GuestAgent:
        """Wait for the hypervisor to serve requests, then connect to its
        guest's agent."""

        def alive() -> bool:
            return proc.poll() is None

        def failure(what: str) -> str:
            return _vm_failure(root_dir, what)

        while True:
            if not alive():
                raise SandboxCreationError(failure(f"{cls.vmm.name} exited"))
            try:
                api.ping()
                break
            except VmmError:
                # The hypervisor answers while it fails, which ends its
                # process.
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    pass
                raise SandboxCreationError(failure(f"{cls.vmm.name} failed to start"))
            except OSError:
                if time.monotonic() >= deadline:
                    raise SandboxTimeoutError(
                        failure(f"{cls.vmm.name}'s API didn't come up in time")
                    )
                time.sleep(0.005)
        try:
            agent = cls.agent_class.connect(
                cls.vmm.agent_transport(VmPaths(root_dir)),
                deadline,
                alive=alive,
            )
        except TimeoutError as err:
            raise SandboxTimeoutError(
                failure(
                    f"The sandbox VM's agent didn't answer within "
                    f"{config.timeout_seconds} seconds ({err})"
                )
            ) from None
        except ConnectionError:
            raise SandboxCreationError(failure("The sandbox VM stopped while booting"))
        return agent

    # --- Exec and files ---------------------------------------------------

    def _exec_process(
        self,
        meta: Dict[str, Any],
        argv: List[str],
        cwd: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        user: Optional[str] = None,
    ) -> Dict[str, Any]:
        """The OCI process for a command in the sandbox's container."""
        base = meta["spec"].get("process") or {}
        process = dict(base)
        process["args"] = list(argv)
        process["env"] = merged_env(base.get("env") or [], env)
        process["cwd"] = cwd or meta["cwd"]
        process["terminal"] = False
        if user is not None:
            uid, _, gid = user.partition(":")
            process["user"] = {"uid": int(uid), "gid": int(gid or 0)}
        return process

    def _run(
        self,
        sandbox_id: str,
        meta: Dict[str, Any],
        process: Dict[str, Any],
        stdin: Optional[bytes] = None,
        timeout: Optional[float] = None,
        keep_stdout: bool = True,
        merge: bool = False,
        max_bytes: Optional[int] = None,
        stop_over_max: bool = False,
    ) -> Tuple[int, bytes, bytes]:
        """Run a process in the container to completion.

        Args:
            sandbox_id: The sandbox.
            meta: The sandbox's metadata.
            process: The OCI process to run.
            stdin: Bytes to write to its stdin, which is then closed.
            timeout: Seconds before it's killed, or None for no limit.
            keep_stdout: Keep its stdout; False reads and discards it.
            merge: Return its stderr in its stdout, in the order both arrive.
            max_bytes: Keep at most this many bytes, plus one to show that
                there were more, of its stdout and of its stderr (of both
                together with ``merge``). The rest is read and dropped, so
                the process never blocks on a full pipe. None keeps all.
            stop_over_max: Kill it once its stdout goes over ``max_bytes``.

        Returns:
            Its exit status, stdout and stderr.
        """
        if meta.get("status") == SandboxStatus.PAUSED:
            # A command can't start in a paused sandbox, as `runsc exec`
            # reports it for a gVisor one.
            return (
                _START_FAILED_STATUS,
                b"",
                f'cannot execute in sandbox "{sandbox_id}" in state paused\n'.encode(),
            )
        # From before the start, which a busy guest can take long over too.
        deadline = None if timeout is None else time.monotonic() + timeout

        def timed_out() -> SandboxTimeoutError:
            return SandboxTimeoutError(
                f"{self.name} exec command timed out after {timeout} seconds."
            )

        exec_id = uuid.uuid4().hex
        # What the system container finds the command's processes by.
        process = dict(process)
        process["env"] = [
            *process.get("env", []),
            f"{system_container.EXEC_ID_ENV}={exec_id}",
        ]
        starts = _exec_starts(meta)
        # A checkpoint pauses the VM, whose agent would answer only after it.
        if not starts.begin(deadline):
            raise timed_out()
        # The VM's agent, which a restore in place replaces with its new VM's.
        agent: GuestAgent = meta["agent"]
        try:
            try:
                agent.exec_process(
                    _CONTAINER_ID, exec_id, process, timeout=_start_timeout(deadline)
                )
            finally:
                starts.end()
        except TtrpcError as err:
            # As `runsc exec` reports a command it can't start, such as a
            # missing binary: exit status 128 and the reason on stderr.
            reason = err.message.split("\n\nStack backtrace", 1)[0].strip()
            return _START_FAILED_STATUS, b"", f"{reason}\n".encode()
        except TtrpcConnectionError as err:
            self._mark_gone(sandbox_id, agent)
            raise SandboxError(
                self.get_termination_reason(sandbox_id) or f"{err}"
            ) from err
        except TimeoutError as err:
            # The agent may still start it after this gives up: kill whatever
            # of it runs, so nothing is left that no one reads or waits for.
            self._stop_command(meta, agent, exec_id)
            if deadline is not None and time.monotonic() >= deadline:
                raise timed_out() from err
            raise SandboxExecError(
                f"{self.name} exec failed: the sandbox VM's agent didn't "
                f"start the command ({err})"
            ) from err
        except ValueError as err:
            # Too big for one message to the agent, such as a huge argv or env.
            raise SandboxExecError(f"{self.name} exec failed: {err}") from err

        limit = None if max_bytes is None else max_bytes + 1
        output = {STDOUT: bytearray(), STDERR: bytearray()}
        sinks = {STDOUT: output[STDOUT], STDERR: output[STDOUT if merge else STDERR]}
        sinks_lock = threading.Lock()  # With merge, both streams share one.
        over_max = threading.Event()
        errors: List[BaseException] = []

        def keep(stream: str, data: bytes) -> None:
            with sinks_lock:
                sink = sinks[stream]
                sink += data if limit is None else data[: limit - len(sink)]
                if stop_over_max and len(output[STDOUT]) == limit:
                    over_max.set()

        def pump(stream: str) -> None:
            # kata-agent ends a stream 500 ms after the command exits, even if
            # a child it left behind still holds the pipe, where gVisor's
            # stream ends only once nothing holds it. So after an end, read
            # again: a closed pipe answers at once, a held one makes the agent
            # wait out its drain window again, and the stream goes on.
            ended = False
            try:
                while True:
                    started = time.monotonic()
                    data = agent.read(_CONTAINER_ID, exec_id, stream)
                    if data:
                        if keep_stdout or stream == STDERR:
                            keep(stream, data)
                        if over_max.is_set():
                            return
                        continue
                    if ended and time.monotonic() - started < _DRAIN_SECONDS / 2:
                        return
                    ended = True
            except BaseException as err:  # The connection dropped.
                errors.append(err)

        def feed() -> None:
            # Not the command's outcome, which its streams and exit status
            # tell, and which a VM gone away under it fails too.
            try:
                if stdin:
                    agent.write_stdin(_CONTAINER_ID, exec_id, stdin)
                while True:
                    try:
                        agent.close_stdin(_CONTAINER_ID, exec_id)
                        return
                    except TimeoutError:
                        # The command may wait for its input to end, so the
                        # close is retried while the guest is there.
                        if not agent.connected:
                            return
            except (TtrpcError, BrokenPipeError, TtrpcConnectionError):
                pass  # The command exited or closed its stdin first.
            except BaseException as err:
                logger.warning(
                    "Couldn't write the stdin of command %s: %s", exec_id, err
                )

        threads = [
            threading.Thread(target=pump, args=(stream,), daemon=True)
            for stream in (STDOUT, STDERR)
        ]
        threads.append(threading.Thread(target=feed, daemon=True))
        for thread in threads:
            thread.start()

        def join_all(until: Optional[float]) -> bool:
            for thread in threads[:2]:
                thread.join(
                    None if until is None else max(0.0, until - time.monotonic())
                )
            return not any(thread.is_alive() for thread in threads[:2])

        if stop_over_max:
            # The other stream ends only with the command, which writes on.
            threads[0].join(
                None if deadline is None else max(0.0, deadline - time.monotonic())
            )
            if over_max.is_set():
                self._stop_command(meta, agent, exec_id, join_all)
                return _KILLED_STATUS, bytes(output[STDOUT]), bytes(output[STDERR])
        if not join_all(deadline):
            self._stop_command(meta, agent, exec_id, join_all)
            raise timed_out()
        status = _KILLED_STATUS
        if not errors:
            # After both streams ended: the wait releases them.
            waiter: List[int] = []

            def wait() -> None:
                try:
                    waiter.append(agent.wait_process(_CONTAINER_ID, exec_id))
                except BaseException as err:
                    errors.append(err)

            wait_thread = threading.Thread(target=wait, daemon=True)
            wait_thread.start()
            wait_thread.join(
                None if deadline is None else max(0.0, deadline - time.monotonic())
            )
            if wait_thread.is_alive():
                # Its streams ended, but it still runs.
                self._kill_command(meta, exec_id)
                wait_thread.join(_EXEC_KILL_GRACE_SECONDS)
                raise timed_out()
            if waiter:
                status = waiter[0]
        if errors and not agent.connected:
            if meta.get("restoring"):
                # A checkpoint's restore in place is replacing the VM: wait
                # for it, which tells whether the command runs on in the new one.
                with _vm_lock(meta):
                    pass
            if meta["agent"] is not agent and not meta.get("gone"):
                # It does, with nothing to read it, so it's killed there.
                self._kill_command(meta, exec_id)
                self._reap(meta["agent"], exec_id)
            else:
                # The VM went away under the command, which was killed with it.
                self._mark_gone(sandbox_id, agent)
        elif errors:
            raise SandboxExecError(f"{self.name} exec failed: {errors[0]}")
        return status, bytes(output[STDOUT]), bytes(output[STDERR])

    def _stop_command(
        self,
        meta: Dict[str, Any],
        agent: GuestAgent,
        exec_id: str,
        join_streams: Optional[Callable[[float], bool]] = None,
    ) -> None:
        """Kill a command that timed out, and release it in the agent, within
        ``_EXEC_KILL_SECONDS`` altogether, as each step waits for a guest that
        may answer none of them.

        Args:
            meta: The sandbox's metadata.
            agent: The agent that the command was started through.
            exec_id: The command.
            join_streams: Waits, until a ``time.monotonic()`` time, for the
                command's streams to end.
        """
        until = time.monotonic() + _EXEC_KILL_SECONDS

        def left() -> float:
            return min(_EXEC_KILL_GRACE_SECONDS, max(0.0, until - time.monotonic()))

        self._kill_command(meta, exec_id)
        if join_streams is not None:
            join_streams(time.monotonic() + left())
        self._reap(agent, exec_id, left())

    def _kill_command(self, meta: Dict[str, Any], exec_id: str) -> None:
        """SIGKILL a command and every process it started, within
        ``_EXEC_KILL_SECONDS``.

        The system container finds them by the command's marker, with the
        sandbox container frozen so that none starts or exits under the
        listing; the command itself is killed through the agent too, after
        the listing, in case it never got to run. A guest too busy to finish
        that in time, as a timed-out command can leave it, finishes it in the
        background, so the caller's timeout still holds.
        """
        thread = threading.Thread(
            target=self._kill_command_now,
            args=(meta, exec_id),
            name="vm-exec-kill",
            daemon=True,
        )
        thread.start()
        thread.join(_EXEC_KILL_SECONDS)
        if thread.is_alive():
            logger.warning(
                "Killing the processes of command %s is taking over %g seconds; "
                "it goes on in the background.",
                exec_id,
                _EXEC_KILL_SECONDS,
            )

    def _kill_command_now(self, meta: Dict[str, Any], exec_id: str) -> None:
        try:
            self._freeze(meta)
            frozen = True
        except TimeoutError:
            frozen = True  # Its hold stays, as the freeze may yet take effect.
        except (TtrpcError, TtrpcConnectionError):
            frozen = False  # Kill without the freeze rather than not at all.
        # After the freeze, which waits for a checkpoint: its restore in place
        # may have replaced the VM, and the command runs on in the new one.
        agent: GuestAgent = meta["agent"]
        try:
            # The command goes with the rest, not first: a child that cleared
            # its environment is found only through its parent, and killing
            # the parent first would reparent it out of reach.
            try:
                self._run_system_process(agent, system_container.kill_process(exec_id))
            except (TtrpcError, TtrpcConnectionError, TimeoutError) as err:
                logger.warning(
                    "Couldn't kill the processes of command %s: %s", exec_id, err
                )
            # A command that hasn't started yet carries no marker.
            try:
                agent.signal_process(_CONTAINER_ID, exec_id, signal.SIGKILL)
            except (TtrpcError, TtrpcConnectionError, TimeoutError):
                pass
        finally:
            if frozen:
                self._release_hold(meta, f"killing command {exec_id}")

    def _release_hold(self, meta: Dict[str, Any], after: str) -> None:
        """Release a freeze hold, retrying a thaw the guest didn't answer in
        time until it does.

        A thaw that times out keeps its hold, so the count matches the guest.
        A hold left there would keep the sandbox frozen, so the thaw is
        retried, on the caller's own thread, which nothing waits on. The
        agent leaves a container that's running already as it is, so a retry
        after a thaw that took effect late, or a thaw after a freeze that
        never did, just succeeds.

        Args:
            meta: The sandbox's metadata.
            after: What held it frozen, for the log.
        """
        delay = _THAW_RETRY_SECONDS
        timed_out = False
        while True:
            try:
                self._thaw(meta)
                return
            except TimeoutError as err:
                if not timed_out:
                    logger.warning(
                        "Thawing the sandbox after %s timed out; retrying "
                        "until the guest answers: %s",
                        after,
                        err,
                    )
                timed_out = True
            except TtrpcError as err:
                # Drop the hold rather than keep one nothing releases, which
                # would leave a pause and resume unable to thaw the sandbox.
                with _freeze_guard(meta):
                    meta["freezes"] = max(0, meta.get("freezes", 0) - 1)
                logger.warning("Couldn't thaw the sandbox after %s: %s", after, err)
                return
            except TtrpcConnectionError:
                return  # The VM is gone, and its freezes with it.
            time.sleep(delay)
            if meta.get("gone") or not meta["agent"].connected:
                return
            delay = min(delay * 2, _THAW_RETRY_MAX_SECONDS)

    @staticmethod
    def _run_system_process(agent: GuestAgent, process: Dict[str, Any]) -> int:
        """Run ``process`` in the system container to completion.

        Args:
            agent: The VM's agent.
            process: The OCI process to run.

        Returns:
            Its exit status.
        """
        run_id = uuid.uuid4().hex
        agent.exec_process(system_container.CONTAINER_ID, run_id, process)
        agent.close_stdin(system_container.CONTAINER_ID, run_id)
        for stream in (STDOUT, STDERR):
            while agent.read(system_container.CONTAINER_ID, run_id, stream):
                pass
        return agent.wait_process(system_container.CONTAINER_ID, run_id)

    @staticmethod
    def _freeze(
        meta: Dict[str, Any], always: bool = False, timeout: Optional[float] = None
    ) -> None:
        """Freeze the sandbox container, or add a hold on it if it's frozen.

        Each hold is released with ``_thaw``, and the container thaws with
        the last, so a command's kill never thaws a sandbox that's paused,
        or that an export or another kill froze.

        Args:
            meta: The sandbox's metadata.
            always: Ask the agent even if a hold has it frozen, as a pause
                does, so the container ends up frozen whatever a call that
                timed out before left it as.
            timeout: Seconds to wait for the agent, or None for its default.

        Raises:
            TimeoutError: The agent didn't answer in time. The freeze may
                still take effect, so its hold is kept; release it with
                ``_thaw``.
        """
        with _freeze_guard(meta):
            if always or meta.get("freezes", 0) == 0:
                try:
                    meta["agent"].pause_container(_CONTAINER_ID, timeout=timeout)
                except TimeoutError:
                    meta["freezes"] = meta.get("freezes", 0) + 1
                    raise
            meta["freezes"] = meta.get("freezes", 0) + 1

    @staticmethod
    def _thaw(meta: Dict[str, Any], timeout: Optional[float] = None) -> None:
        """Release a hold from ``_freeze``; the last thaws the container.

        Args:
            meta: The sandbox's metadata.
            timeout: Seconds to wait for the agent, or None for its default.

        Raises:
            TimeoutError: The agent didn't answer in time. The hold is kept,
                and the thaw may still take effect; retry it.
        """
        with _freeze_guard(meta):
            if meta.get("freezes", 0) == 1:
                # meta["agent"], not one from before: a restore in place
                # replaced the VM, whose copy of the container is frozen too.
                meta["agent"].resume_container(_CONTAINER_ID, timeout=timeout)
            meta["freezes"] = max(0, meta.get("freezes", 0) - 1)

    @staticmethod
    def _reap(
        agent: GuestAgent, exec_id: str, timeout: float = _EXEC_KILL_GRACE_SECONDS
    ) -> None:
        """Release a killed command's process in the agent, waiting for it at
        most ``timeout`` seconds."""
        thread = threading.Thread(
            target=lambda: _ignore_errors(agent.wait_process, _CONTAINER_ID, exec_id),
            daemon=True,
        )
        thread.start()
        thread.join(timeout)

    def exec_command(
        self,
        sandbox_id: str,
        command: Union[str, List[str]],
        timeout: Optional[float] = None,
        cwd: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        shell: Optional[str] = None,
        user: Optional[str] = None,
        combine_output: bool = False,
        max_output_bytes: Optional[int] = None,
    ) -> ExecResult:
        """Run a command in the sandbox's container, through its VM's agent."""
        if max_output_bytes is not None and max_output_bytes < 0:
            raise ValueError("max_output_bytes must be nonnegative")
        meta = self._get_metadata_or_raise(sandbox_id)
        config: SandboxConfig = meta["config"]
        if isinstance(command, list):
            argv = list(command)
        else:
            argv = [shell or config.shell, "-c", command]
        if user is not None:
            user = self._resolve_exec_user(sandbox_id, user)
        process = self._exec_process(meta, argv, cwd=cwd, env=env, user=user)
        start = time.time()
        deadline = None if timeout is None else time.monotonic() + timeout
        if combine_output:
            # Both streams into one pipe in the guest, in write order.
            shell_process = dict(
                process, args=["/bin/sh", "-c", 'exec "$@" 2>&1', "sh", *argv]
            )
            status, stdout, stderr = self._run(
                sandbox_id,
                meta,
                shell_process,
                timeout=timeout,
                max_bytes=max_output_bytes,
            )
            if (
                status == _START_FAILED_STATUS
                and stderr
                and meta["status"] != SandboxStatus.PAUSED
            ):
                # The shell never started, so neither did the command: the
                # image may have no /bin/sh. Without one, the streams arrive
                # apart, and merge in the order they arrive.
                if deadline is not None:
                    timeout = max(0.0, deadline - time.monotonic())
                status, stdout, stderr = self._run(
                    sandbox_id,
                    meta,
                    process,
                    timeout=timeout,
                    merge=True,
                    max_bytes=max_output_bytes,
                )
            # Why a command couldn't start, which goes in the output, as
            # runsc's does on gVisor, rather than nowhere.
            stdout += stderr
            if max_output_bytes is not None:
                stdout = stdout[: max_output_bytes + 1]
        else:
            status, stdout, stderr = self._run(
                sandbox_id,
                meta,
                process,
                timeout=timeout,
                max_bytes=max_output_bytes,
            )
        return ExecResult(
            exit_code=status,
            stdout="" if combine_output else stdout.decode("utf-8", errors="replace"),
            stderr="" if combine_output else stderr.decode("utf-8", errors="replace"),
            duration_seconds=time.time() - start,
            output=stdout if combine_output else None,
        )

    def write_file(
        self,
        sandbox_id: str,
        path: str,
        content: Union[str, bytes],
        append: bool = False,
    ) -> None:
        """Write a file in the sandbox, preserving its permissions and
        symlinks, as the gVisor backend does, falling back to a shell that
        creates missing parent directories.

        The file is written by a shell's ``cat``, which writes it in larger
        pieces than tee and sends nothing back; tee, whose copy of the data
        on its stdout comes back over vsock only to be dropped, writes it
        in an image without a shell.
        """
        meta = self._get_metadata_or_raise(sandbox_id)
        data = content.encode("utf-8") if isinstance(content, str) else content
        if not append:
            status, _, _ = self._run(
                sandbox_id,
                meta,
                self._exec_process(meta, ["/bin/sh", "-c", 'cat > "$1"', "sh", path]),
                stdin=data,
            )
            if status == 0:
                return
            if status == _START_FAILED_STATUS:  # No shell.
                destination = "./-" if path == "-" else path
                status, _, _ = self._run(
                    sandbox_id,
                    meta,
                    self._exec_process(meta, ["tee", "--", destination]),
                    stdin=data,
                    keep_stdout=False,
                )
                if status == 0:
                    return
        script = (
            'mkdir -p -- "$(dirname -- "$1")" && cat >> "$1"'
            if append
            else 'mkdir -p -- "$(dirname -- "$1")" && cat > "$1"'
        )
        status, _, stderr = self._run(
            sandbox_id,
            meta,
            self._exec_process(meta, ["/bin/sh", "-c", script, "--", path]),
            stdin=data,
        )
        if status != 0:
            raise SandboxError(
                f"Failed to write file '{path}': "
                f"{stderr.decode('utf-8', errors='replace')}"
            )

    def read_file(
        self, sandbox_id: str, path: str, max_bytes: Optional[int] = None
    ) -> bytes:
        """Read a file in the sandbox through ``cat``."""
        if max_bytes is not None and max_bytes < 0:
            raise ValueError("max_bytes must be nonnegative")
        meta = self._get_metadata_or_raise(sandbox_id)
        status, stdout, stderr = self._run(
            sandbox_id,
            meta,
            self._exec_process(meta, ["cat", "--", path]),
            max_bytes=max_bytes,
            stop_over_max=max_bytes is not None,
        )
        if max_bytes is not None and len(stdout) > max_bytes:
            raise SandboxFileTooLargeError(
                f"File '{path}' inside sandbox '{sandbox_id}' is larger than "
                f"{max_bytes} bytes"
            )
        if status != 0:
            raise SandboxError(
                f"File not found or read error '{path}' inside sandbox "
                f"'{sandbox_id}': {stderr.decode('utf-8', errors='replace')}"
            )
        return stdout

    # --- Status and lifecycle --------------------------------------------

    def _mark_gone(self, sandbox_id: str, agent: Optional[GuestAgent] = None) -> None:
        """Stop the VM of a sandbox whose guest went away, such as on a panic.

        Args:
            sandbox_id: The sandbox.
            agent: The agent of the VM whose guest went away, or None for
                the sandbox's current VM. A VM that a restore in place is
                replacing, or has replaced, isn't the sandbox's anymore, so
                its going away stops nothing.
        """
        meta = self._sandbox_metadata.get(sandbox_id)
        if meta is None or meta.get("gone") or meta.get("restoring"):
            return
        # Under the lock a restore in place replaces the VM under, so this
        # never stops the new VM, or closes the serial log it was given.
        with _vm_lock(meta):
            if (
                self._sandbox_metadata.get(sandbox_id) is not meta
                or meta.get("gone")
                or (agent is not None and meta.get("agent") is not agent)
            ):
                return
            meta["gone"] = True
            _stop_vmm(meta["proc"], self.vmm.control(VmPaths(meta["root_dir"])))
            meta["serial"].close()

    def get_status(self, sandbox_id: str) -> SandboxStatus:
        meta = self._sandbox_metadata.get(sandbox_id)
        if meta is None:
            return SandboxStatus.TERMINATED
        if meta.get("restoring"):
            # Its VM is being replaced, and the old one is meant to stop.
            return meta["status"]
        agent = meta["agent"]
        if (
            meta.get("gone")
            or meta["proc"].poll() is not None
            or not agent.connected
            or self.vmm.guest_reset(VmPaths(meta["root_dir"]))
        ):
            # The agent seen here: a restore in place may have replaced its
            # VM since, and the new one stops for nothing seen of the old.
            self._mark_gone(sandbox_id, agent)
            if meta.get("gone") or sandbox_id not in self._sandbox_metadata:
                return SandboxStatus.TERMINATED
        return meta["status"]

    def get_termination_reason(self, sandbox_id: str) -> Optional[str]:
        meta = self._sandbox_metadata.get(sandbox_id)
        if meta is None or self.get_status(sandbox_id) != SandboxStatus.TERMINATED:
            return None
        cgroup = meta.get("cgroup")
        reason = cgroup.termination_reason() if cgroup is not None else None
        if reason is None:
            serial = _serial_tail(meta["root_dir"])
            if any(marker in serial for marker in _OOM_MARKERS):
                reason = "Sandbox exceeded its enforced memory limit"
        return reason or "Sandbox runtime stopped unexpectedly"

    def get_config(self, sandbox_id: str) -> SandboxConfig:
        return self._get_metadata_or_raise(sandbox_id)["config"]

    def mount_points(self, sandbox_id: str) -> List[str]:
        """Return the paths that the sandbox's spec mounts something on."""
        spec = self._get_metadata_or_raise(sandbox_id)["spec"]
        return [mount["destination"] for mount in spec.get("mounts", [])]

    def export_rootfs_changes(
        self, sandbox_id: str, path: str, timeout: float = 1800.0
    ) -> None:
        """Export the overlay's upper layer, preserving the sandbox's pause state.

        It's tarred on the host, with the sandbox container frozen so it can't
        change underneath; the share writes through, so everything the
        sandbox wrote is there. Deletions are 0/0 character devices, and
        opaque directories carry an overlay xattr, trusted or, for an overlay
        mounted in a user namespace, user. Mounts aren't included. Writes
        still cached in the guest, such as through a shared mapping, are
        written out first.
        """
        meta = self._get_metadata_or_raise(sandbox_id)
        # One export or checkpoint at a time per sandbox: overlapping ones
        # would both try to pause it, or one would resume it under the other.
        with meta.setdefault("freeze_lock", threading.Lock()):
            paused = meta["status"] == SandboxStatus.PAUSED
            if not paused:
                self.pause_sandbox(sandbox_id)
            try:
                self._sync_guest(sandbox_id, meta)
                with open(path, "wb") as out:
                    meta["rootfs"].export_upper(out, timeout)
            finally:
                if not paused:
                    self.resume_sandbox(sandbox_id)

    def _drop_cached_inodes(self, meta: Dict[str, Any]) -> None:
        """Have the guest drop the inodes it caches and doesn't use, if it has
        enough of them that saving and restoring them takes longer than
        looking up again the few that the sandbox still wants.

        Best effort: a guest too busy to do it within ``_DROP_SECONDS`` is
        checkpointed with them.
        """
        if meta["rootfs"].held_inodes() < _DROP_INODES_ABOVE:
            return
        thread = threading.Thread(
            target=lambda: _ignore_errors(
                self._run_system_process,
                meta["agent"],
                system_container.drop_inodes_process(),
            ),
            name="vm-drop-inodes",
            daemon=True,
        )
        thread.start()
        thread.join(_DROP_SECONDS)

    def _sync_guest(self, sandbox_id: str, meta: Dict[str, Any]) -> None:
        """Have the guest write the writes it caches for the sandbox's root
        filesystem out to the share (``system_container.sync_process``).

        A frozen container writes nothing new, but pages it dirtied, such as
        through a shared mapping, sit in the guest's page cache until the
        guest writes them back, so the host's upper layer lacks them.

        Args:
            sandbox_id: The sandbox.
            meta: The sandbox's metadata.

        Raises:
            SandboxError: If the guest didn't finish within ``_SYNC_SECONDS``.
        """
        result: List[Any] = []

        def sync() -> None:
            try:
                result.append(
                    self._run_system_process(
                        meta["agent"], system_container.sync_process()
                    )
                )
            except BaseException as err:
                result.append(err)

        thread = threading.Thread(target=sync, name="vm-sync", daemon=True)
        thread.start()
        thread.join(_SYNC_SECONDS)
        if not result:
            failure = f"it took over {_SYNC_SECONDS:g} seconds"
        elif isinstance(result[0], BaseException):
            failure = str(result[0])
        elif result[0] != 0:
            failure = f"sync exited with status {result[0]}"
        else:
            return
        raise SandboxError(
            f"Failed to write out the cached writes of sandbox '{sandbox_id}' "
            f"before reading its root filesystem: {failure}"
        )

    def sandbox_dir(self, sandbox_id: str) -> str:
        return self._get_metadata_or_raise(sandbox_id)["root_dir"]

    def _get_metadata_or_raise(self, sandbox_id: str) -> Dict[str, Any]:
        if sandbox_id not in self._sandbox_metadata:
            raise SandboxNotFoundError(f"Sandbox ID '{sandbox_id}' not found.")
        reason = self.get_termination_reason(sandbox_id)
        if reason is not None:
            raise SandboxError(reason)
        return self._sandbox_metadata[sandbox_id]

    def pause_sandbox(
        self, sandbox_id: str, timeout_seconds: Optional[float] = None
    ) -> None:
        """Freeze every process in the sandbox's container."""
        meta = self._get_metadata_or_raise(sandbox_id)
        with _freeze_guard(meta):
            if meta["status"] == SandboxStatus.PAUSED:
                return
            try:
                # Asked even if a command's kill has it frozen, which may be
                # a freeze that timed out and never took effect.
                self._freeze(meta, always=True, timeout=timeout_seconds)
            except TimeoutError as err:
                # The freeze may still take effect, but the pause failed, so
                # its hold is released once the guest answers, and the
                # sandbox runs on, as reported.
                threading.Thread(
                    target=self._release_hold,
                    args=(meta, f"a pause of sandbox {sandbox_id} that timed out"),
                    name="vm-pause-undo",
                    daemon=True,
                ).start()
                raise SandboxError(
                    f"Failed to pause sandbox '{sandbox_id}': {err}"
                ) from err
            except (TtrpcError, TtrpcConnectionError) as err:
                raise SandboxError(
                    f"Failed to pause sandbox '{sandbox_id}': {err}"
                ) from err
            meta["status"] = SandboxStatus.PAUSED

    def resume_sandbox(
        self, sandbox_id: str, timeout_seconds: Optional[float] = None
    ) -> None:
        """Thaw a paused sandbox's container."""
        meta = self._get_metadata_or_raise(sandbox_id)
        with _freeze_guard(meta):
            if meta["status"] == SandboxStatus.RUNNING:
                return
            try:
                # One that times out may be retried: the agent thaws a
                # running container without complaint.
                self._thaw(meta, timeout=timeout_seconds)
            except (TtrpcError, TtrpcConnectionError, TimeoutError) as err:
                raise SandboxError(
                    f"Failed to resume sandbox '{sandbox_id}': {err}"
                ) from err
            meta["status"] = SandboxStatus.RUNNING

    def delete_sandbox(self, sandbox_id: str) -> None:
        """Stop the sandbox's VM and remove everything it left on the node."""
        meta = self._sandbox_metadata.pop(sandbox_id, None)
        if not meta:
            return
        # After a checkpoint's restore in place, if one is replacing the VM,
        # so the VM stopped here is the last one.
        with _vm_lock(meta):
            meta["agent"].close()
            # Its virtiofsd, and the overlay mounted in its namespaces, end
            # with the VM's launch process, a moment after it: wait for that,
            # so nothing of the sandbox runs once it's deleted, and nothing
            # writes in the bundle while it's removed.
            _stop_vmm(meta["proc"], self.vmm.control(VmPaths(meta["root_dir"])))
            try:
                meta["rootfs"].wait_helper_exit()
            except SandboxError as err:
                logger.warning("Deleting sandbox %s: %s", sandbox_id, err)
            meta["serial"].close()
            if _release_cgroup(sandbox_id, meta.get("cgroup")):
                _remove_bundle(meta["root_dir"])
                self._image_manager.release_image(meta["config"].image, sandbox_id)
            # Last, so no other backend reclaims the bundle while it's deleted.
            meta["owner_file"].close()

    def checkpoint_sandbox(
        self,
        sandbox_id: str,
        checkpoint_path: Optional[str] = None,
        leave_running: bool = True,
        compression: str = "none",
        exclude_committed_zero_pages: bool = True,
        direct: bool = False,
        timeout_seconds: float = 30.0,
        remote: bool = False,
        **kwargs,
    ) -> Dict[str, Any]:
        """Save the sandbox's VM to a checkpoint bundle directory.

        The VM is paused while its hypervisor writes its memory and device
        state, and the root filesystem's upper layer is tarred, so the two
        match. The checkpoint's ``state/`` holds the snapshot, and ``fs/`` the
        upper layer's tar and the share's bundle files. The VM resumes as
        soon as those are written, before the memory file is compressed and
        the manifest written, or, with ``leave_running=False``, is deleted
        once the checkpoint is done. A sandbox paused when it's checkpointed
        stays paused.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            checkpoint_path: The checkpoint's directory; a new one under
                /tmp/ray/sandbox/vm/checkpoints if None.
            leave_running: Keep the sandbox running afterwards.
            compression: ``"none"``, or ``"flate-best-speed"`` to compress
                the memory file, which a background restore then refuses,
                as on gVisor.
            exclude_committed_zero_pages: Accepted as gVisor takes it. The
                hypervisor decides what the memory file holds: Cloud
                Hypervisor leaves the guest memory never populated out of
                it, as holes, either way, and pages the guest filled with
                zeros stay, since finding them cost most of a checkpoint's
                time for a few percent of its size.
            direct: Unsupported: a hypervisor such as Cloud Hypervisor
                writes the memory file through the page cache.
            timeout_seconds: How long writing the snapshot may take. A
                save still going after as long again is left in place, and
                the sandbox stops once it ends, as a gVisor sandbox does.
            remote: Whether every node mounts ``checkpoint_path`` at the same
                path, so that any of them can restore the checkpoint. It then
                records this node's assets by their content and its CPU,
                which a restore on another node checks (see
                ``backend.vm.portability``).
            **kwargs: Other options the runtime passes, which this backend
                ignores.

        Returns:
            The checkpoint's path and details, as the gVisor backend's.
        """
        meta = self._get_metadata_or_raise(sandbox_id)
        config: SandboxConfig = meta["config"]
        if direct:
            raise SandboxError(
                f"backend={self.name!r} can't write a checkpoint with "
                "O_DIRECT; checkpoint with direct=False."
            )
        if compression not in self.vmm.compressions:
            raise ValueError(
                f"Unsupported checkpoint compression {compression!r}; use one of "
                f"{', '.join(repr(c) for c in self.vmm.compressions)}."
            )
        check_remote_checkpoint_path(checkpoint_path, remote, _VM_CHECKPOINTS_DIR)
        if not checkpoint_path:
            checkpoint_path = os.path.join(
                _VM_CHECKPOINTS_DIR, f"{sandbox_id}-{uuid.uuid4().hex[:8]}"
            )
        checkpoint_path = os.path.abspath(checkpoint_path)
        if os.path.isfile(checkpoint_path):
            raise SandboxError(
                f"Checkpoint path '{checkpoint_path}' exists and is a file, "
                "not a directory."
            )
        node_id = get_current_node_id()
        start_time = time.time()
        api = self.vmm.control(VmPaths(meta["root_dir"]))
        stage = StagedCheckpoint(checkpoint_path)
        # Before the pause: on Linux before 5.16, a VM paused for a checkpoint
        # can't resume, so a refusal after it would stop the sandbox.
        stage.check_target()
        # What another node checks before it restores the checkpoint, also
        # before the pause: the first hash of a node's assets takes a moment.
        portable = (
            {
                "asset_digests": content_fingerprint(meta["assets"], _VM_DIR),
                "host": host_cpu(),
            }
            if remote
            else {}
        )
        local_staging = _needs_local_staging(checkpoint_path, meta["root_dir"])
        # The freeze guard too, until the VM runs again: a command's kill that
        # froze the container waits to thaw it until then, rather than timing
        # out on a paused VM's agent, or reaching a replaced one's. Once it
        # runs, pauses, kills and commands that wait to start needn't wait for
        # the rest of the checkpoint, such as compressing the memory file or
        # copying it to its target.
        self._drop_cached_inodes(meta)
        starts = _exec_starts(meta)
        with meta.setdefault("freeze_lock", threading.Lock()), starts.held(), _Hold(
            _freeze_guard(meta)
        ) as guard:
            was_paused = meta["status"] == SandboxStatus.PAUSED
            # A pause or a command's kill may hold the container frozen. The
            # saved VM keeps it frozen, and no kill thaws a restored copy, so
            # the restore does.
            frozen = meta.get("freezes", 0) > 0
            try:
                api.pause()
            except (VmmError, OSError) as err:
                # A pause that timed out may still happen; undo it, as far as
                # this kernel lets a paused VM resume.
                _ignore_errors(api.resume)
                raise SandboxError(
                    f"Failed to pause sandbox '{sandbox_id}' for a checkpoint: {err}"
                ) from err
            resumed = False
            try:
                with stage:
                    # On another filesystem, such as network storage, the
                    # checkpoint is written next to the bundle while the VM is
                    # paused, and copied into the stage once it runs again.
                    state_dir, fs_dir, local_dir = stage.state_dir, stage.fs_dir, None
                    if local_staging:
                        local_dir = os.path.join(
                            meta["root_dir"], f"checkpoint-{uuid.uuid4().hex[:8]}"
                        )
                        state_dir = os.path.join(local_dir, "state")
                        fs_dir = os.path.join(local_dir, "fs")
                        os.makedirs(state_dir, mode=0o700)
                        os.makedirs(fs_dir, mode=0o700)
                    try:
                        rootfs: RootfsLayout = meta["rootfs"]
                        # The upper layer is tarred while the hypervisor writes
                        # the snapshot, as both only read what the paused VM
                        # left. A failed snapshot still waits for the tar,
                        # which writes in the stage, before the stage is
                        # removed or the VM runs.
                        with concurrent.futures.ThreadPoolExecutor(
                            max_workers=1, thread_name_prefix="vm-checkpoint-upper"
                        ) as pool:
                            upper = pool.submit(
                                _export_checkpoint_upper, rootfs, fs_dir
                            )
                            self._snapshot_vm(
                                sandbox_id,
                                meta["root_dir"],
                                api,
                                stage,
                                timeout_seconds,
                                state_dir,
                            )
                            upper.result()
                        rootfs.save_files(os.path.join(fs_dir, _CHECKPOINT_FILES))
                        # Everything the saved VM depends on is saved, so it
                        # runs on while the checkpoint is finished. A kernel
                        # that can't resume it restores it once the checkpoint
                        # is done (_resume_after_checkpoint).
                        if leave_running:
                            resumed = _resumed(api)
                            if resumed:
                                guard.release()
                                starts.release()
                        memory_file = self.vmm.finish_snapshot(state_dir, compression)
                        if local_dir is not None:
                            _copy_checkpoint(local_dir, stage)
                    finally:
                        # A save still going keeps writing there, and the
                        # bundle's removal takes it.
                        if local_dir is not None and not stage.keep_staging:
                            shutil.rmtree(local_dir, ignore_errors=True)
                    manifest = create_manifest(
                        sandbox_id=sandbox_id,
                        config=config,
                        cwd=meta["cwd"],
                        leave_running=leave_running,
                        remote=remote,
                        node_id=node_id,
                        compression=compression,
                        # set_egress_allowlist may have changed it since.
                        cidr_allowlist=meta.get("egress_allowlist"),
                        image_fingerprint=erofs_superblock_fingerprint(
                            os.path.join(meta["image_dir"], ROOTFS_IMAGE)
                        ),
                        backend=self.checkpoint_format,
                    )
                    manifest["vm"] = {
                        "memory_file": memory_file,
                        "paused": was_paused,
                        # Its container was frozen.
                        "frozen": frozen,
                        "assets": self.vmm.fingerprint(meta["assets"]),
                        # The overlay markers in fs/upper.tar.
                        "upper_xattrs": self.rootfs_class.upper_xattrs(),
                        **portable,
                    }
                    stage.write_manifest(manifest)
                    # Every file in it is the worker's own.
                    stage.harden_permissions(rootless=True)
            except BaseException as err:
                if stage.keep_staging:
                    # The save goes on, and the sandbox stops once it's done.
                    raise
                if isinstance(err, (VmmError, OSError)):
                    failure = SandboxError(
                        f"Failed to checkpoint sandbox '{sandbox_id}': {err}"
                    )
                else:
                    failure = None
                if not resumed:
                    try:
                        self._resume_after_checkpoint(sandbox_id, meta, api, None)
                    except SandboxError as resume_err:
                        raise SandboxError(f"{failure or err}. {resume_err}") from err
                if failure is not None:
                    raise failure from err
                raise
            duration = time.time() - start_time
            if leave_running and not resumed:
                self._resume_after_checkpoint(
                    sandbox_id,
                    meta,
                    api,
                    _RestoreFrom(checkpoint_path, manifest),
                )
        if not leave_running:
            self.delete_sandbox(sandbox_id)
        return {
            "checkpoint_path": CheckpointPath(
                checkpoint_path,
                node_id=node_id,
                remote=remote,
                cpu=config.cpu,
                memory=config.memory,
                backend=self.checkpoint_format,
            ),
            "sandbox_id": sandbox_id,
            "duration_seconds": duration,
            "leave_running": leave_running,
            "image": config.image,
            "remote": remote,
            "node_id": node_id,
        }

    def _snapshot_vm(
        self,
        sandbox_id: str,
        root_dir: str,
        api: VmmControl,
        stage: StagedCheckpoint,
        timeout_seconds: float,
        state_dir: Optional[str] = None,
    ) -> None:
        """Write a paused VM's snapshot into ``stage``, or ``state_dir``.

        A timeout ends only the request: the hypervisor goes on writing, and
        ``wait_idle`` returns once the save ends. So, as the gVisor backend
        gives runsc's save, the save gets as long again to finish. That
        happens whether the save worked or not, so the hypervisor must then
        show one more snapshot written (``Vmm.snapshots_written``). A save
        still going then can't be cancelled without losing the sandbox: its
        staging directory is left in place, and the sandbox stops once the
        save ends, as a gVisor sandbox does.

        Args:
            sandbox_id: The sandbox.
            root_dir: Its bundle, which holds the VM's files.
            api: Its VM's control channel.
            stage: The checkpoint being staged.
            timeout_seconds: How long the snapshot call may take.
            state_dir: Where to write the snapshot, if not in ``stage``.

        Raises:
            SandboxTimeoutError: If the save is still going.
            SandboxError: If a save that outlasted its call failed.
        """
        paths = VmPaths(root_dir)
        written = self.vmm.snapshots_written(paths)
        try:
            api.snapshot(state_dir or stage.state_dir, timeout=timeout_seconds)
            return
        except TimeoutError:
            pass
        try:
            api.wait_idle(timeout=timeout_seconds)
        except TimeoutError:
            pass
        else:
            # It may show the snapshot a moment after it answers, as Cloud
            # Hypervisor logs it.
            deadline = time.monotonic() + _SNAPSHOT_EVENT_SECONDS
            while self.vmm.snapshots_written(paths) <= written:
                if time.monotonic() >= deadline:
                    raise SandboxError(
                        _vm_failure(
                            root_dir,
                            f"Failed to checkpoint sandbox '{sandbox_id}': its "
                            "VM's save outlasted timeout_seconds="
                            f"{timeout_seconds:g}, then ended without writing "
                            "the snapshot",
                        )
                    )
                time.sleep(0.02)
            return
        stage.keep_staging = True
        threading.Thread(
            target=self._stop_after_save,
            args=(sandbox_id, api),
            name="vm-save-wait",
            daemon=True,
        ).start()
        raise SandboxTimeoutError(
            f"Checkpoint of sandbox '{sandbox_id}' didn't finish within "
            f"{2 * timeout_seconds:g} seconds. A save in progress can't be "
            f"cancelled: it goes on writing to "
            f"'{os.path.dirname(state_dir or stage.state_dir)}', which is "
            "left in place, and stops the sandbox when it's done. Retry with a "
            "larger timeout_seconds."
        )

    def _stop_after_save(self, sandbox_id: str, api: VmmControl) -> None:
        """Stop a sandbox's VM once the snapshot it's writing is written."""
        while True:
            try:
                api.wait_idle(timeout=60)
                break
            except TimeoutError:
                continue
            except (OSError, VmmError):
                break
        self._mark_gone(sandbox_id)

    def _resume_after_checkpoint(
        self,
        sandbox_id: str,
        meta: Dict[str, Any],
        api: VmmControl,
        checkpoint: Optional[_RestoreFrom],
    ) -> None:
        """Resume a VM paused for a checkpoint.

        The hypervisor may refuse: Linux before 5.16 refuses the guest clock
        that Cloud Hypervisor saved when it paused the VM, and the VM can't
        resume; nor can it once its hypervisor is gone. Given the new
        ``checkpoint``, it's restored from that instead, in its own bundle,
        as a gVisor sandbox always is; without one, it's lost.
        """
        try:
            api.resume()
            return
        except (VmmError, OSError) as err:
            if checkpoint is None:
                self._mark_gone(sandbox_id)
                raise SandboxError(
                    f"Sandbox '{sandbox_id}' was paused for a checkpoint that "
                    f"failed, and couldn't resume, so it has stopped: {err}"
                ) from err
            resume_error = err
        try:
            self._restore_in_place(sandbox_id, meta, checkpoint)
        except Exception as err:
            self._mark_gone(sandbox_id)
            raise SandboxError(
                f"Checkpointed sandbox '{sandbox_id}' to '{checkpoint.path}', "
                f"but couldn't resume it afterwards ({resume_error}), nor "
                f"restore it from there, so it has stopped: {err}"
            ) from err

    def _restore_in_place(
        self, sandbox_id: str, meta: Dict[str, Any], checkpoint: _RestoreFrom
    ) -> None:
        """Replace a sandbox's paused VM with one restored from ``checkpoint``,
        with the same ID, bundle, owner file and cgroup.

        Meanwhile the old VM stopping, and calls on it failing, such as a
        command's in another thread, don't stop the sandbox (``_mark_gone``),
        and a delete waits to stop the new one. A sandbox they stopped before,
        such as when its hypervisor died after writing the snapshot, comes
        back with the new VM.

        Args:
            sandbox_id: The sandbox.
            meta: Its metadata.
            checkpoint: The checkpoint just taken, to restore it from.

        Raises:
            SandboxError: If the sandbox was deleted first.
        """
        with _vm_lock(meta):
            if self._sandbox_metadata.get(sandbox_id) is not meta:
                raise SandboxError(
                    f"Sandbox '{sandbox_id}' was deleted during its checkpoint."
                )
            meta["restoring"] = True
            try:
                if meta.get("gone"):
                    # Its serial log was closed, and the new VM waits to open
                    # the FIFO until it has a reader. Not gone from here on,
                    # so a failed restore stops the new VM.
                    try:
                        os.unlink(VmPaths(meta["root_dir"]).serial)
                    except FileNotFoundError:
                        pass
                    meta["serial"] = _SerialLog(meta["root_dir"])
                    meta["gone"] = False
                self._replace_vm(meta, checkpoint)
            finally:
                meta["restoring"] = False

    def _replace_vm(self, meta: Dict[str, Any], checkpoint: _RestoreFrom) -> None:
        root_dir = meta["root_dir"]
        config: SandboxConfig = meta["config"]
        paths = VmPaths(root_dir)
        meta["agent"].close()
        rootfs: RootfsLayout = meta["rootfs"]
        _stop_vmm(meta["proc"], self.vmm.control(paths))
        rootfs.wait_helper_exit()
        # The old VM's sockets, which the new launch waits for its own of.
        for path in (paths.api_socket, paths.agent_socket, rootfs.fs_socket):
            if path is None:
                continue
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
        # The upper layer and the share are as the snapshot left them.
        staged = self._stage_snapshot(
            checkpoint, root_dir, meta["assets"], meta["rootfs"]
        )
        with self._renewed_namespace(meta):
            proc, api = self._launch(
                meta["assets"],
                config,
                root_dir,
                meta["cgroup"],
                meta["cpus"],
                meta["rootfs"],
                restore=staged,
            )
            meta["proc"] = proc
            _record_vmm(meta["owner_file"], proc.pid)
            deadline = time.monotonic() + config.timeout_seconds
            meta["agent"] = self._connect_restored(
                config, root_dir, proc, api, deadline
            )
        _drop_staged_snapshot(staged)

    def _stage_snapshot(
        self,
        checkpoint: _RestoreFrom,
        root_dir: str,
        assets: VmAssets,
        rootfs: RootfsLayout,
    ) -> str:
        """Stage ``checkpoint``'s snapshot in ``root_dir`` for its restore."""
        staged = os.path.join(root_dir, "snapshot")
        shutil.rmtree(staged, ignore_errors=True)
        try:
            self.vmm.stage_restore(
                checkpoint.state_dir,
                checkpoint.vm.get("memory_file"),
                staged,
                assets,
                VmPaths(root_dir),
                rootfs.fs_socket,
            )
        except SnapshotFormatError as err:
            raise SandboxError(
                f"Checkpoint at '{checkpoint.path}' isn't one this node's "
                f"{self.vmm.name} can restore: {err}"
            ) from None
        return staged

    def restore_sandbox(
        self,
        checkpoint_path: str,
        cpu: Optional[float] = None,
        memory: Optional[Union[str, int, float]] = None,
        background: Optional[bool] = None,
        direct: bool = False,
        timeout_seconds: float = 30.0,
        remote: Optional[bool] = None,
        **kwargs,
    ) -> str:
        """Restore a new sandbox from a checkpoint bundle.

        The VM comes back with the vCPUs, RAM, processes and files it was
        saved with, in a new bundle that's owned, limited and cleaned up
        like a created sandbox's. Its guest's wall clock is set to now.

        Args:
            checkpoint_path: The checkpoint's directory.
            cpu: A CPU limit override, for the cgroup's quota; the vCPU
                count stays the saved one.
            memory: Must be the saved memory, if given: the VM's RAM is
                part of its saved state.
            background: Accepted as gVisor takes it, refused only for a
                compressed checkpoint, as there. The hypervisor may read a
                VM's memory in before its guest runs either way, as Cloud
                Hypervisor does: memory shared with virtiofsd can't be
                mapped from the checkpoint.
            direct: Unsupported, as for a checkpoint.
            timeout_seconds: How long the restore may take.
            remote: Whether the checkpoint may restore on another node than
                the one that took it; the manifest's ``remote`` if None. A
                checkpoint taken with ``remote=True`` then needs this node's
                assets to have the same content, and its CPU the instruction
                set extensions the checkpoint's host had.
            **kwargs: Other ``SandboxConfig`` overrides.

        Returns:
            The restored sandbox's ID.
        """
        pop_removed_readonly(kwargs)
        checkpoint_path = os.path.abspath(checkpoint_path)
        if not os.path.exists(checkpoint_path):
            raise SandboxError(f"Checkpoint path does not exist: '{checkpoint_path}'")
        manifest, _ = load_checkpoint_manifest(checkpoint_path)
        if not isinstance(manifest.get("vm"), dict):
            raise SandboxError(
                f"Checkpoint at '{checkpoint_path}' isn't a {self.name} one."
            )
        config = build_restored_config(
            manifest,
            cpu=cpu,
            memory=memory,
            restored_by=self.name,
            timeout_seconds=timeout_seconds,
            **kwargs,
        )
        saved_memory = (manifest.get("config") or {}).get("memory")
        if memory is not None and (parse_memory_bytes(memory) or 0) != (
            parse_memory_bytes(saved_memory) or 0
        ):
            raise SandboxError(
                f"Cannot restore with memory={memory!r}: the checkpoint was "
                f"taken with memory={saved_memory!r}, and a VM restores with "
                "the RAM it was saved with. Restore without overriding 'memory'."
            )
        checkpoint_node_id = manifest.get("node_id")
        current_node_id = get_current_node_id()
        # As GVisorSandboxBackend.restore_sandbox() reads it: a manifest
        # written before "remote" existed is node-local.
        is_remote = (
            remote if remote is not None else bool(manifest.get("remote", False))
        )
        if (
            not is_remote
            and checkpoint_node_id
            and current_node_id
            and checkpoint_node_id != current_node_id
        ):
            raise SandboxError(
                f"Checkpoint at '{checkpoint_path}' was taken on node "
                f"'{checkpoint_node_id}', but restore is running on node "
                f"'{current_node_id}'. Checkpoints are node-local: restore on the "
                "node that took it (sandbox.restore() schedules there), or "
                "checkpoint with remote=True on storage every node mounts."
            )
        if direct:
            raise SandboxError(
                f"backend={self.name!r} can't read a checkpoint with "
                "O_DIRECT; restore with direct=False."
            )
        compression = manifest.get("compression", "none")
        if background and compression != "none":
            raise SandboxError(
                f"Checkpoint at '{checkpoint_path}' is compressed "
                f"({compression!r}), and a background restore needs an "
                "uncompressed checkpoint, as on gVisor. Restore it with "
                "background=False, or checkpoint with compression='none'."
            )
        checkpoint = _RestoreFrom(checkpoint_path, manifest)
        assets = self._check_host_requirements(config)
        self._check_portable(checkpoint, assets, checkpoint_node_id != current_node_id)
        sandbox_id = self._provision(
            config,
            assets,
            functools.partial(self._restore_new_vm, checkpoint),
            action="restore",
        )
        self._check_dns_reachable(config, sandbox_id)
        return sandbox_id

    def _check_portable(
        self, checkpoint: _RestoreFrom, assets: VmAssets, other_node: bool
    ) -> None:
        """Refuse to restore ``checkpoint`` on this node if what its saved VM
        depends on differs here: the hypervisor, guest kernel, guest image
        and virtiofsd, and for one taken on another node, the CPU.

        A checkpoint taken with ``remote=True`` records the assets by their
        content and its host's CPU (see ``backend.vm.portability``); a
        node-local one, by path, size and modification time, which only its
        own node matches.

        Args:
            checkpoint: The checkpoint.
            assets: This node's assets.
            other_node: Whether another node took the checkpoint.

        Raises:
            SandboxError: If the checkpoint can't restore here.
        """
        path = checkpoint.path
        digests = checkpoint.vm.get("asset_digests")
        if digests is not None:
            if digests != content_fingerprint(assets, _VM_DIR):
                raise SandboxError(
                    f"Checkpoint at '{path}' was taken with a {self.vmm.name}, "
                    "guest kernel, guest image or virtiofsd whose content "
                    "differs from this node's, and its saved state depends on "
                    "them. Install the same Kata Containers release on every "
                    "node that restores it."
                )
        elif checkpoint.vm.get("assets") != self.vmm.fingerprint(assets):
            raise SandboxError(
                f"Checkpoint at '{path}' was taken with another "
                f"{self.vmm.name}, guest kernel or guest image than this node "
                "has now, and its saved state depends on them."
                + (
                    " A checkpoint restores on another node only if it was "
                    "taken with remote=True."
                    if other_node
                    else ""
                )
            )
        # A checkpoint from before it was recorded restores as it did.
        saved_xattrs = checkpoint.vm.get("upper_xattrs")
        local_xattrs = self.rootfs_class.upper_xattrs()
        if saved_xattrs is not None and saved_xattrs != local_xattrs:
            taken_by, this_one = (
                ("with", "lacks") if saved_xattrs == "trusted" else ("without", "has")
            )
            raise SandboxError(
                f"Checkpoint at '{path}' can't restore on this worker: it was "
                f"taken by a worker {taken_by} the host's mount privileges, and "
                f"this one {this_one} them. The checkpoint marks the sandbox's "
                f"replaced directories with {saved_xattrs}.overlay xattrs, which "
                f"this worker's overlay, marked with {local_xattrs}.overlay ones, "
                "would ignore. Restore it on a worker with the same mount "
                "privileges."
            )
        saved_host = checkpoint.vm.get("host")
        if saved_host and other_node:
            reason = cpu_incompatibility(saved_host, host_cpu())
            if reason is not None:
                raise SandboxError(
                    f"Checkpoint at '{path}' can't restore on this node: "
                    f"{reason}, and the saved guest may use what its CPU "
                    f"had ({saved_host.get('model') or 'unknown model'}). "
                    "Restore it on nodes with the same CPU model."
                )

    def _restore_new_vm(self, checkpoint: _RestoreFrom, new: _NewSandbox) -> None:
        """Restore a restored sandbox's VM from ``checkpoint``, in its new
        bundle, with the files and memory it was saved with."""
        image_dir = self._pull_image(new)
        _check_image_fingerprint(new.config, image_dir, checkpoint.manifest)
        self._prepare_bundle(new)
        new.rootfs.restore_upper(checkpoint.saved_upper)
        # As a gVisor restore does, keep /etc/hosts, which the sandbox can
        # write. resolv.conf, which it can't, comes from the restored config,
        # whose dns may differ.
        new.rootfs.restore_files(checkpoint.saved_files)
        staged = self._stage_snapshot(checkpoint, new.root_dir, new.assets, new.rootfs)
        api, deadline = self._launch_vm(new, staged)
        new.agent = self._connect_restored(
            new.config, new.root_dir, new.proc, api, deadline
        )
        _drop_staged_snapshot(staged)
        if checkpoint.vm.get("frozen") or checkpoint.vm.get("paused"):
            # Its container was frozen when it was saved, by a pause or a
            # command's kill; the copy runs, as a gVisor sandbox restored from
            # a paused one does.
            new.agent.resume_container(_CONTAINER_ID)

    # --- Reclaim ----------------------------------------------------------

    def _reclaim_other_bundles(self) -> None:
        """Reclaim the bundles of gVisor sandboxes whose owner died.

        Only where runsc is on PATH: an owner that wasn't a Ray worker may
        have left its sandbox running, and only runsc can stop it.
        """
        from ray.experimental.sandbox.backend import gvisor

        bundles = os.path.join(gvisor._RAY_SANDBOX_DIR, "ray-sandbox-*")
        if not glob.glob(bundles) or not shutil.which("runsc"):
            return
        gvisor.GVisorSandboxBackend(
            image_manager=self._image_manager
        )._reclaim_unowned_bundles()

    def _reclaim_unowned_bundles(self) -> List[str]:
        reclaimed = []
        for root_dir in glob.glob(os.path.join(_VM_DIR, "ray-sandbox-*")):
            sandbox_id = os.path.basename(root_dir)
            if not _BUNDLE_NAME.fullmatch(sandbox_id):
                continue
            try:
                if self._reclaim_if_unowned(root_dir, sandbox_id):
                    reclaimed.append(sandbox_id)
            except Exception:
                logger.exception("Failed to reclaim sandbox %s", sandbox_id)
        if reclaimed:
            logger.info("Reclaimed VM sandboxes whose owner is gone: %s", reclaimed)
        return reclaimed

    def _reclaim_if_unowned(self, root_dir: str, sandbox_id: str) -> bool:
        try:
            owner_file = open(os.path.join(root_dir, _OWNER_FILE), encoding="utf-8")
        except OSError:
            return False  # Being created.
        with owner_file:
            try:
                fcntl.flock(owner_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                return False  # Its owner is alive.
            if os.fstat(owner_file.fileno()).st_nlink == 0:
                return False
            try:
                owner = json.load(owner_file)
            except ValueError:
                owner = {}
            if not isinstance(owner, dict):
                owner = {}
            # The launch process, whose death ends the VM and its helpers.
            # Only a process the owner started, never a reused pid.
            pid, start = owner.get("vmm_pid"), owner.get("vmm_start")
            if isinstance(pid, int) and start and _process_start_time(pid) == start:
                try:
                    os.kill(pid, signal.SIGKILL)
                except OSError:
                    pass
            # Its virtiofsd, and the overlay mounted in its namespaces, end a
            # moment after the launch process: wait for that, as a delete
            # does, so nothing writes in the bundle while it's removed. One
            # still there leaves the bundle to a later pass.
            try:
                wait_for_helper(root_dir, _RECLAIM_HELPER_SECONDS)
            except SandboxError as err:
                logger.warning("Not reclaiming sandbox %s yet: %s", sandbox_id, err)
                return False
            SandboxCgroupManager().remove(sandbox_id)
            if isinstance(owner.get("image"), str):
                self._image_manager.release_image(owner["image"], sandbox_id)
            return _remove_bundle(root_dir)


def _default_vcpus() -> int:
    """The vCPUs of a sandbox without a CPU limit (RAY_SANDBOX_VM_DEFAULT_VCPUS).

    Returns:
        The number of vCPUs.

    Raises:
        SandboxCreationError: If the variable isn't a positive integer.
    """
    value = os.environ.get(_DEFAULT_VCPUS_ENV)
    if not value:
        return _DEFAULT_VCPUS
    try:
        vcpus = int(value)
    except ValueError:
        vcpus = 0
    if vcpus < 1:
        raise SandboxCreationError(
            f"{_DEFAULT_VCPUS_ENV}={value!r} isn't a positive number of vCPUs."
        )
    return vcpus


def _fit_capabilities_to_bounding_set(spec: Dict[str, Any]) -> None:
    """Drop inheritable and ambient capabilities a Linux kernel refuses.

    ``capabilities`` sets the bounding, effective and permitted sets, and
    leaves the default spec's inheritable ones, which may be outside them.
    gVisor accepts that; Linux refuses an inheritable capability outside the
    bounding set, and an ambient one outside the permitted and inheritable
    sets, so the container wouldn't start.

    Args:
        spec: The container's OCI spec; changed in place.
    """
    caps = (spec.get("process") or {}).get("capabilities")
    if not isinstance(caps, dict) or caps.get("bounding") is None:
        return
    if caps.get("inheritable"):
        bounding = set(caps["bounding"])
        caps["inheritable"] = [c for c in caps["inheritable"] if c in bounding]
    if caps.get("ambient"):
        allowed = set(caps.get("permitted") or []) & set(caps.get("inheritable") or [])
        caps["ambient"] = [c for c in caps["ambient"] if c in allowed]


def _vm_failure(root_dir: str, what: str) -> str:
    """``what`` went wrong with a VM, with the end of its logs."""
    logs = (
        _tail(os.path.join(root_dir, "vmm.log"), 4096) + _serial_tail(root_dir, 8192)
    ).strip()
    return f"{what}. VM log:\n{logs}" if logs else what


def _export_checkpoint_upper(rootfs: RootfsLayout, fs_dir: str) -> None:
    """Tar a paused sandbox's upper layer into its checkpoint's ``fs_dir``,
    with no timeout, as a gVisor checkpoint copies its bundle's filesystems."""
    with open(os.path.join(fs_dir, _CHECKPOINT_UPPER), "wb") as out:
        rootfs.export_upper(out, None, sparse=True)


def _needs_local_staging(checkpoint_path: str, root_dir: str) -> bool:
    """Whether a checkpoint goes on another filesystem than the sandbox's
    bundle, such as network storage, and is better written next to the
    bundle while the VM is paused, then copied."""
    parent = os.path.dirname(checkpoint_path)
    while not os.path.exists(parent) and os.path.dirname(parent) != parent:
        parent = os.path.dirname(parent)
    try:
        return os.stat(parent).st_dev != os.stat(root_dir).st_dev
    except OSError:
        return False


def _copy_checkpoint(local_dir: str, stage: StagedCheckpoint) -> None:
    """Copy a checkpoint written next to the bundle into its stage, keeping
    the memory file's holes where the stage's filesystem can."""
    for part, target in (("state", stage.state_dir), ("fs", stage.fs_dir)):
        for entry in os.scandir(os.path.join(local_dir, part)):
            destination = os.path.join(target, entry.name)
            if entry.is_dir(follow_symlinks=False):
                shutil.copytree(entry.path, destination, symlinks=True)
            else:
                copy_sparse(entry.path, destination)


def _remove_bundle(root_dir: str) -> bool:
    """Delete a stopped sandbox's bundle: the overlay's layers first, whose
    files are owned by the overlay's ids, and the owner file last, once
    nothing else is left. A removal that's cut short, say with the process
    that runs it, or that leaves files behind, keeps the owner file, so a
    later reclaim pass finds the bundle and finishes, as for a gVisor bundle.
    Without the owner file, a pass would take what's left for a bundle still
    being created, and leave it for good.

    Args:
        root_dir: The sandbox's bundle directory.

    Returns:
        Whether the bundle is gone.
    """
    overlayfs.remove_layers(os.path.join(root_dir, virtiofs.LAYERS_DIR))
    try:
        entries = list(os.scandir(root_dir))
    except FileNotFoundError:
        return True
    for entry in entries:
        if entry.name == _OWNER_FILE:
            continue
        if entry.is_dir(follow_symlinks=False):
            shutil.rmtree(entry.path, ignore_errors=True)
        else:
            try:
                os.unlink(entry.path)
            except OSError:
                pass
    try:
        left = sorted(name for name in os.listdir(root_dir) if name != _OWNER_FILE)
    except FileNotFoundError:
        return True
    if left:
        logger.warning(
            "Couldn't remove all of sandbox bundle %s, which a later reclaim "
            "pass retries; left: %s",
            root_dir,
            ", ".join(left),
        )
        return False
    shutil.rmtree(root_dir, ignore_errors=True)
    return not os.path.lexists(root_dir)


def _check_image_fingerprint(
    config: SandboxConfig, image_dir: str, manifest: Dict[str, Any]
) -> None:
    """Refuse to restore onto another build of the image than the saved one,
    whose blocks the guest has cached."""
    saved = manifest.get("image_fingerprint")
    local = erofs_superblock_fingerprint(os.path.join(image_dir, ROOTFS_IMAGE))
    if saved and local not in (None, saved):
        raise SandboxCreationError(
            f"This node's build of image {config.image!r} differs from the one "
            "the checkpoint was taken on, so its VM can't be restored. The tag "
            "may have moved, or the image was evicted from the cache and "
            "rebuilt, since the checkpoint."
        )


def _drop_staged_snapshot(staged: str) -> None:
    """Remove a restored VM's staged snapshot, once its guest runs.

    No hypervisor needs its paths by then (``Vmm.stage_restore``), and Cloud
    Hypervisor, which reads the memory in whole before the guest runs, keeps
    nothing of it open, so it's only taking space in the bundle: for a
    compressed checkpoint, a decompressed copy of the guest's memory. The
    checkpoint itself is left alone, for other restores.
    """
    shutil.rmtree(staged, ignore_errors=True)


def _resumed(api: VmmControl) -> bool:
    """Resume a paused VM, if its hypervisor can: Linux before 5.16 refuses
    the guest clock Cloud Hypervisor saved when it paused the VM."""
    try:
        api.resume()
    except (VmmError, OSError):
        # OSError: its VMM is gone, or didn't answer in time.
        return False
    return True


def _ignore_errors(fn, *args) -> None:
    try:
        fn(*args)
    except BaseException:
        pass


def _stop_vmm(proc: subprocess.Popen, api: VmmControl) -> None:
    """Stop a VM's launch process, and its hypervisor with it, and reap it."""
    if proc.poll() is None:
        try:
            api.shutdown(timeout=2)
        except Exception:
            pass
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        logger.warning("VM launch process %d didn't exit after SIGKILL", proc.pid)


def _own_bundle(config: SandboxConfig, root_dir: str, cpus: List[int]) -> IO[str]:
    """Lock a new bundle's owner file and return it open, as the gVisor
    backend does: the lock lasts as long as this process holds the file."""
    path = os.path.join(root_dir, _OWNER_FILE)
    owner_file = open(f"{path}.tmp", "x+", encoding="utf-8")
    try:
        fcntl.flock(owner_file, fcntl.LOCK_EX)
        json.dump(
            {
                "pid": os.getpid(),
                "backend": config.backend,
                "image": config.image,
                "cpus": cpus,
            },
            owner_file,
        )
        owner_file.flush()
        os.rename(f"{path}.tmp", path)
    except BaseException:
        owner_file.close()
        raise
    return owner_file


def _record_vmm(owner_file: IO[str], pid: int) -> None:
    """Add the VM's launch process to its owner file, for a reclaim pass to
    stop. The VM and its helpers die with it.

    The file is rewritten in place, under the lock every backend picks CPUs
    under, so none reads it half written and misses the sandbox's CPUs.
    """
    owner_file.seek(0)
    owner = json.load(owner_file)
    owner.update({"vmm_pid": pid, "vmm_start": _process_start_time(pid)})
    os.makedirs(os.path.dirname(_CPUS_LOCK_FILE), exist_ok=True)
    with open(_CPUS_LOCK_FILE, "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        owner_file.seek(0)
        owner_file.truncate()
        json.dump(owner, owner_file)
        owner_file.flush()


def _cpus_in_use() -> List[List[int]]:
    """The CPUs each live sandbox on the node runs on, gVisor's and VMs'."""
    return _pinned_cpus([_RAY_SANDBOX_DIR, _VM_DIR])
