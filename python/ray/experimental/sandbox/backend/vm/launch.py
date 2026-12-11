"""The Cloud Hypervisor command line for one sandbox VM.

Pure argv construction, with no filesystem side effects, so tests can pin the
exact command without KVM or Cloud Hypervisor installed.

The VM boots the node's guest kernel with Kata's guest image (or initrd),
with kata-agent as its init. The agent listens on vsock, which Cloud
Hypervisor exposes on the host as a Unix socket in the bundle. The sandbox's
root filesystem, its host mounts and its bundle files come in over one
virtio-fs share, which needs the guest's memory shared with virtiofsd.
Nothing secret is on this command line or the kernel's: the sandbox's
environment reaches the agent only over vsock.
"""

import os
import shlex
from typing import List, Optional, Sequence

from ray.experimental.sandbox.backend.vm import network
from ray.experimental.sandbox.backend.vm.assets import VmAssets

# The guest's vsock context ID. Host-side Unix sockets are per VM, so every
# VM can use the same one.
GUEST_CID = 3
# Where kata-agent listens (its default server_addr, vsock://-1:1024).
AGENT_VSOCK_PORT = 1024

# The ids of the VM's devices, which its snapshot's configuration names.
GUEST_IMAGE_DISK_ID = "guestos"
NET_ID = "net0"
# The virtio-fs tag of the share that carries the sandbox's root filesystem,
# its host mounts and its bundle files, as Kata's runtime names its share.
SHARED_FS_TAG = "kataShared"

# The guest kernel's command line. The console is the serial port, logged to
# the bundle. Memory is overcommitted, as for a container on a large host,
# and panic_on_oom turns the guest running out of it into a panic, so the
# sandbox stops as a gVisor sandbox does at its memory limit; panic=1 and
# reboot=k then reset the VM a second later, which the backend sees as the
# VM going away. cgroup_no_v1 is what kata-agent expects. kata-agent returns
# at most a pipe's worth of a command's output per read, so its pipes hold
# 1 MiB (the default pipe-max-size), rather than 64 KiB: a stream then takes
# a sixteenth of the calls.
KERNEL_PARAMS = (
    "console=ttyS0",
    "quiet",
    "panic=1",
    "reboot=k",
    "net.ifnames=0",
    "pci=lastbus=0",
    "i8042.noaux",
    "i8042.nomux",
    "i8042.nopnp",
    "i8042.dumbkbd",
    "cgroup_no_v1=all",
    "systemd.unified_cgroup_hierarchy=1",
    "sysctl.vm.overcommit_memory=1",
    "sysctl.vm.panic_on_oom=1",
    "agent.log=warn",
    "agent.container_pipe_size=1048576",
)


# Booting from Kata's guest image, the one disk attached at boot: its EROFS
# root is partition 1. kata-agent is the guest's init, as in Kata's initrd,
# rather than a service of the image's systemd: without systemd the guest
# boots about three times as fast and holds about 45 MiB less (measured on
# Kata 4.4: create 3.1 s -> 1.0 s, idle VM 187 -> 143 MiB).
GUEST_IMAGE_PARAMS = (
    "root=/dev/vda1",
    "rootfstype=erofs",
    "rootflags=ro",
    "rootwait",
    "init=/usr/bin/kata-agent",
)

# Extra guest kernel parameters from the node, such as agent.log=debug.
KERNEL_PARAMS_ENV = "RAY_SANDBOX_VM_KERNEL_PARAMS"


def kernel_cmdline(extra: Sequence[str] = ()) -> str:
    """The guest kernel's command line, with ``extra`` parameters appended,
    then any from ``RAY_SANDBOX_VM_KERNEL_PARAMS``."""
    node = os.environ.get(KERNEL_PARAMS_ENV, "").split()
    return " ".join([*KERNEL_PARAMS, *extra, *node])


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
            f"path={assets.image},readonly=on,image_type=raw,"
            f"id={GUEST_IMAGE_DISK_ID}",
            "--cmdline",
            kernel_cmdline(GUEST_IMAGE_PARAMS),
        ]
    elif assets.initrd is not None:
        boot = ["--initramfs", assets.initrd, "--cmdline", kernel_cmdline()]
    else:
        raise ValueError("assets has neither a guest image nor an initrd")
    args = [
        assets.cloud_hypervisor,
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


def launch_script(
    vmm_argv: List[str],
    root_dir: str,
    *,
    ignore_interrupts: str,
    slirp4netns_flags: Optional[List[str]] = None,
    virtiofsd: Optional[List[str]] = None,
    virtiofsd_socket: Optional[str] = None,
) -> List[str]:
    """The launch process's argv: the VM, and the helpers it needs first.

    With no helpers, the shell execs the VM's command. Otherwise it stays
    the parent of the helpers and the VM, and its exit trap kills and reaps
    the helpers, as the gVisor launch script's does. Each child has a
    parent-death signal, so all of them die with the shell, which is what
    Ray kills when the owning worker exits.

    Args:
        vmm_argv: The VM's command.
        root_dir: The sandbox's bundle directory.
        ignore_interrupts: The shell prefix that ignores SIGINT and SIGQUIT.
        slirp4netns_flags: For network="public", slirp4netns's flags; the
            VM then runs in the sandbox's network namespace.
        virtiofsd: The command that serves the sandbox's host paths, if it
            mounts any.
        virtiofsd_socket: virtiofsd's socket, with ``virtiofsd``; the VM
            starts once it's there.

    Returns:
        The argv.
    """
    if slirp4netns_flags is None and virtiofsd is None:
        return ["sh", "-c", ignore_interrupts + 'exec "$@"', "sh", *vmm_argv]
    q = shlex.quote
    # virtiofsd exits by itself once the VM is gone, which its parent then
    # reaps. Killed first, its parent would leave it to the nearest
    # subreaper, such as a pod's init, as a zombie that nobody reaps; so it
    # gets a second, then is killed.
    script = (
        ignore_interrupts
        + "trap 'kill -KILL ${NSPID:-$HOLDER} $SLIRP 2>/dev/null; i=0; "
        'while [ -n "$VIRTIOFSD" ] && kill -0 $VIRTIOFSD 2>/dev/null '
        "&& [ $i -lt 100 ]; do sleep 0.01; i=$((i+1)); done; "
        "kill -KILL $VIRTIOFSD 2>/dev/null; wait' EXIT; "
    )
    if virtiofsd is not None:
        socket = q(virtiofsd_socket)
        script += (
            f"setpriv --pdeathsig KILL -- {' '.join(q(a) for a in virtiofsd)} & "
            "VIRTIOFSD=$!; "
            f"for i in $(seq 1 1000); do [ -S {socket} ] && break; "
            "kill -0 $VIRTIOFSD 2>/dev/null || break; sleep 0.01; done; "
            f'[ -S {socket} ] || {{ echo "virtiofsd failed to start" >&2; exit 1; }}; '
        )
    enter = ""
    if slirp4netns_flags is not None:
        part, enter = network.namespace_script(root_dir, slirp4netns_flags)
        script += part
    script += (
        f"{enter}setpriv --pdeathsig KILL -- {' '.join(q(a) for a in vmm_argv)} & "
        "wait $!"
    )
    return ["bash", "-c", script]
