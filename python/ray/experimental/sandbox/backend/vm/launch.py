"""A sandbox VM's launch process, and its guest kernel's command line.

Pure argv construction, with no filesystem side effects, so tests can pin the
exact command without KVM or a hypervisor installed. Each hypervisor's own
command line is its driver's (``Vmm.boot_command``).

The VM boots the node's guest kernel with Kata's guest image (or initrd),
with kata-agent as its init. The agent listens on vsock. The sandbox's root
filesystem, its host mounts and its bundle files come in over one virtio-fs
share, which needs the guest's memory shared with virtiofsd. Nothing secret
is on any of these command lines or the kernel's: the sandbox's environment
reaches the agent only over vsock.
"""

import os
import shlex
from typing import List, Optional, Sequence

from ray.experimental.sandbox.backend.netns import (
    _KILL_NAMESPACE_HELPERS,
    _namespace_script,
)
from ray.experimental.sandbox.backend.vm import network

# The guest's vsock context ID, for a hypervisor whose host side of the
# vsock is a Unix socket per VM, so that every VM can use the same one.
GUEST_CID = 3
# Where kata-agent listens (its default server_addr, vsock://-1:1024).
AGENT_VSOCK_PORT = 1024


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


def launch_script(
    vmm_argv: List[str],
    root_dir: str,
    *,
    ignore_interrupts: str,
    public_network: bool = False,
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
        public_network: For network="public": make the sandbox's network
            namespace, with the VM's TAP in it, and run the VM there.
        virtiofsd: The command that serves the sandbox's host paths, if it
            mounts any.
        virtiofsd_socket: virtiofsd's socket, with ``virtiofsd``; the VM
            starts once it's there.

    Returns:
        The argv.
    """
    if not public_network and virtiofsd is None:
        return ["sh", "-c", ignore_interrupts + 'exec "$@"', "sh", *vmm_argv]
    q = shlex.quote
    # virtiofsd exits by itself once the VM is gone, which its parent then
    # reaps. Killed first, its parent would leave it to the nearest
    # subreaper, such as a pod's init, as a zombie that nobody reaps; so it
    # gets a second, then is killed.
    script = (
        ignore_interrupts + f"trap '{_KILL_NAMESPACE_HELPERS}; i=0; "
        'while [ -n "$VIRTIOFSD" ] && kill -0 $VIRTIOFSD 2>/dev/null '
        "&& [ $i -lt 100 ]; do sleep 0.01; i=$((i+1)); done; "
        "kill -KILL $VIRTIOFSD 2>/dev/null; wait' EXIT; "
    )
    if virtiofsd is not None:
        # Waited for after the network, which is set up meanwhile.
        script += (
            f"setpriv --pdeathsig KILL -- {' '.join(q(a) for a in virtiofsd)} & "
            "VIRTIOFSD=$!; "
        )
    enter = ""
    if public_network:
        part, enter = _namespace_script(
            root_dir, new_userns=True, setup=network.tap_setup()
        )
        script += part
    if virtiofsd is not None:
        socket = q(virtiofsd_socket)
        script += (
            f"for i in $(seq 1 1000); do [ -S {socket} ] && break; "
            "kill -0 $VIRTIOFSD 2>/dev/null || break; sleep 0.01; done; "
            f'[ -S {socket} ] || {{ echo "virtiofsd failed to start" >&2; exit 1; }}; '
        )
    script += (
        f"{enter}setpriv --pdeathsig KILL -- {' '.join(q(a) for a in vmm_argv)} & "
        "wait $!"
    )
    return ["bash", "-c", script]
