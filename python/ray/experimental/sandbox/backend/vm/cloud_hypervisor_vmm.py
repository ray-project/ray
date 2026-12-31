"""Cloud Hypervisor's driver (``Vmm``): its command line, API and snapshots.

Cloud Hypervisor is started on a command line that boots the VM at once
(``build_command``), or restores one from a snapshot
(``snapshot.restore_command``), and serves a REST API on a Unix socket
(``chv_api.CloudHypervisorAPI``), which is its ``VmmControl``. It exposes the
guest's vsock as a Unix socket with the hybrid vsock handshake, and logs the
VM's events, a guest reset and every snapshot written among them, as JSON
objects to the bundle's event log. It stops the VM on SIGINT and SIGTERM,
whatever their disposition, so its process runs in a session of its own.
"""

from typing import Any, Dict, List, Optional

from ray.experimental.sandbox.backend.registry import BACKEND_MEMORY_OVERHEAD_BYTES
from ray.experimental.sandbox.backend.vm import snapshot
from ray.experimental.sandbox.backend.vm.assets import VmAssets
from ray.experimental.sandbox.backend.vm.chv_api import CloudHypervisorAPI
from ray.experimental.sandbox.backend.vm.launch import (
    GUEST_CID,
    GUEST_IMAGE_PARAMS,
    kernel_cmdline,
)
from ray.experimental.sandbox.backend.vm.transport import (
    AgentTransport,
    HybridVsockTransport,
)
from ray.experimental.sandbox.backend.vm.virtiofs import SHARED_FS_TAG
from ray.experimental.sandbox.backend.vm.vmm import Vmm, VmPaths, VmSpec

# The environment variable that names the cloud-hypervisor binary's path.
CLOUD_HYPERVISOR_ENV = "RAY_SANDBOX_CLOUD_HYPERVISOR"

# The ids of the VM's devices, which its snapshot's configuration names.
GUEST_IMAGE_DISK_ID = "guestos"
NET_ID = "net0"

# The events Cloud Hypervisor logs when the guest resets, and once a
# snapshot is written.
_REBOOTING_EVENT = '"rebooting"'
_SNAPSHOTTED_EVENT = '"snapshotted"'


def build_command(
    assets: VmAssets,
    *,
    api_socket: str,
    vsock_socket: str,
    serial_log: str,
    event_log: str,
    vcpus: int,
    memory_mib: int,
    fs_socket: Optional[str] = None,
    tap: Optional[str] = None,
    mac: Optional[str] = None,
) -> List[str]:
    """Build the ``cloud-hypervisor`` argv for a sandbox VM.

    Args:
        assets: The node's Cloud Hypervisor, kernel and initrd.
        api_socket: Path for the VM's REST API socket.
        vsock_socket: Path for the host side of the VM's vsock.
        serial_log: File the guest's serial console is written to.
        event_log: File Cloud Hypervisor writes its VM events to, as JSON
            objects: boot, pause, and the guest resetting or shutting down.
        vcpus: The number of vCPUs.
        memory_mib: The guest's RAM, in MiB.
        fs_socket: virtiofsd's vhost-user socket for the shared filesystem,
            or None for a VM without one.
        tap: The TAP device for the guest's NIC, or None for no NIC.
        mac: The NIC's MAC address, with ``tap``.

    Returns:
        The argv.
    """
    if vcpus < 1:
        raise ValueError(f"vcpus must be at least 1, got {vcpus}")
    if memory_mib < 128:
        raise ValueError(f"memory_mib must be at least 128, got {memory_mib}")
    if assets.image is not None:
        boot = [
            "--disk",
            # Read with plain reads: setting up io_uring or AIO took 50 to
            # 150 ms of every boot and restore, for a disk of 90 MB that the
            # node has in its page cache.
            f"path={assets.image},readonly=on,image_type=raw,"
            "_disable_io_uring=on,_disable_aio=on,"
            f"id={GUEST_IMAGE_DISK_ID}",
            "--cmdline",
            kernel_cmdline(GUEST_IMAGE_PARAMS),
        ]
    elif assets.initrd is not None:
        boot = ["--initramfs", assets.initrd, "--cmdline", kernel_cmdline()]
    else:
        raise ValueError("assets has neither a guest image nor an initrd")
    args = [
        assets.vmm,
        "--api-socket",
        f"path={api_socket}",
        "--kernel",
        assets.kernel,
        *boot,
        "--cpus",
        f"boot={vcpus}",
        "--memory",
        f"size={memory_mib}M" + (",shared=on" if fs_socket else ""),
        "--vsock",
        f"cid={GUEST_CID},socket={vsock_socket}",
        "--serial",
        f"file={serial_log}",
        "--console",
        "off",
        "--event-monitor",
        f"path={event_log}",
        # The guest reports the memory it frees, which Cloud Hypervisor
        # gives back to the node, so a VM holds what its guest uses rather
        # than the most it ever used (measured: 1 GiB freed in the guest is
        # back on the node within seconds). The balloon itself stays empty.
        "--balloon",
        "size=0,free_page_reporting=on",
    ]
    if fs_socket is not None:
        args.extend(
            [
                "--fs",
                f"tag={SHARED_FS_TAG},socket={fs_socket},num_queues=1,queue_size=1024",
            ]
        )
    if tap is not None:
        net = f"tap={tap},id={NET_ID}"
        if mac is not None:
            net += f",mac={mac}"
        args.extend(["--net", net])
    return args


def _count_events(event_log: str, event: str) -> int:
    """How many times ``event`` appears in Cloud Hypervisor's event log."""
    try:
        with open(event_log, encoding="utf-8", errors="replace") as f:
            return f.read().count(event)
    except OSError:
        return 0


class CloudHypervisorVmm(Vmm):
    """Drives Cloud Hypervisor, as Kata Containers installs it."""

    name = "cloud-hypervisor"
    binary = "cloud-hypervisor"
    binary_env = CLOUD_HYPERVISOR_ENV
    own_session = True
    compressions = snapshot.COMPRESSIONS
    memory_overhead_bytes = BACKEND_MEMORY_OVERHEAD_BYTES[name]

    def boot_command(self, assets: VmAssets, paths: VmPaths, spec: VmSpec) -> List[str]:
        return build_command(
            assets,
            api_socket=paths.api_socket,
            vsock_socket=paths.agent_socket,
            serial_log=paths.serial,
            event_log=paths.event_log,
            vcpus=spec.vcpus,
            memory_mib=spec.memory_mib,
            fs_socket=spec.fs_socket,
            tap=spec.tap,
            mac=spec.mac,
        )

    def restore_command(
        self, assets: VmAssets, paths: VmPaths, staged: str
    ) -> List[str]:
        return snapshot.restore_command(
            assets,
            api_socket=paths.api_socket,
            event_log=paths.event_log,
            snapshot=staged,
        )

    def control(self, paths: VmPaths) -> CloudHypervisorAPI:
        return CloudHypervisorAPI(paths.api_socket)

    def agent_transport(self, paths: VmPaths) -> AgentTransport:
        return HybridVsockTransport(paths.agent_socket)

    def fingerprint(self, assets: VmAssets) -> Dict[str, Any]:
        return snapshot.asset_fingerprint(assets)

    def finish_snapshot(self, state_dir: str, compression: str) -> str:
        return snapshot.finish_memory(state_dir, compression)

    def stage_restore(
        self,
        state_dir: str,
        memory_file: Optional[str],
        target: str,
        assets: VmAssets,
        paths: VmPaths,
        fs_socket: Optional[str],
    ) -> None:
        disks = {}
        if assets.image is not None:
            disks[GUEST_IMAGE_DISK_ID] = assets.image
        snapshot.stage_restore(
            state_dir,
            memory_file or snapshot.MEMORY,
            target,
            disks=disks,
            serial=paths.serial,
            vsock=paths.agent_socket,
            fs_socket=fs_socket,
            kernel=assets.kernel,
            initramfs=assets.initrd,
        )

    def guest_reset(self, paths: VmPaths) -> bool:
        # The guest resets only after a kernel panic: the sandbox has no
        # CAP_SYS_BOOT, and runs in a PID namespace of its own.
        return _count_events(paths.event_log, _REBOOTING_EVENT) > 0

    def snapshots_written(self, paths: VmPaths) -> int:
        return _count_events(paths.event_log, _SNAPSHOTTED_EVENT)
