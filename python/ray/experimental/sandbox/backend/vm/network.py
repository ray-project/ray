"""network="public" for a VM: the gVisor backend's namespace, routed to a TAP.

A public sandbox VM sits behind the same host-side machinery as a public
gVisor sandbox (see the gVisor backend): a holder process pins a private user
and network namespace, slirp4netns gives that namespace internet egress
through its ``tap0``, and an nftables ruleset there filters it. gVisor's
netstack uses the namespace's interfaces directly. A VM has a kernel of its
own, so the namespace also gets a TAP for it, ``vmtap0``, on a /30 of its own,
and forwards the VM's traffic out of ``tap0``, masqueraded as the namespace's
address. The egress rules then filter what the namespace forwards from the
VM (``_render_egress_ruleset``'s ``device``), instead of what it sends.

The VM's guest kernel configures its side of the link through kata-agent.
Both ends have fixed MACs, which a checkpoint freezes into the guest's ARP
state.

Routed rather than bridged to slirp4netns's TAP: bridged traffic can only be
filtered by nftables' bridge or netdev families, which kernels such as WSL's
lack, while routing needs only the inet family gVisor's rules already use,
plus NAT.
"""

import shlex
from typing import List, Tuple

# The VM's TAP in the sandbox's network namespace, and the link it carries:
# the RFC 2544 range slirp4netns's own 198.18.0.0/24 is in, never routed on
# the internet, one /30 above it.
TAP = "vmtap0"
GATEWAY = "198.18.1.1"
GUEST_ADDRESS = "198.18.1.2"
PREFIX = 30
# Locally administered, and fixed, so a restored guest's ARP state, and its
# gateway's, holds: the namespace and its TAP are new after a restore.
GUEST_MAC = "02:00:c6:12:01:02"
GATEWAY_MAC = "02:00:c6:12:01:01"
# The guest's interface name, under net.ifnames=0.
GUEST_INTERFACE = "eth0"
# What the guest's interface carries; the TAP's default.
MTU = 1500

# Binaries the host needs, beyond the gVisor backend's for network="public".
HOST_BINARIES = ("ip",)


def namespace_script(root_dir: str, slirp4netns_flags: List[str]) -> Tuple[str, str]:
    """The launch script's part that makes the sandbox's network namespace.

    It starts the namespace holder and slirp4netns, as the gVisor launch
    script does, then gives the namespace the VM's TAP, forwarding, and the
    egress rules, before anything runs behind them; a failure aborts the
    start rather than leaving egress open. It sets ``HOLDER``, ``NSPID``
    and ``SLIRP`` for the script's exit trap.

    Args:
        root_dir: The sandbox's bundle directory.
        slirp4netns_flags: slirp4netns's flags (the gVisor backend's).

    Returns:
        The script text, and the prefix that runs a command in the
        namespace, as root of its user namespace.
    """
    q = shlex.quote
    netns_pidfile = q(f"{root_dir}/netns.pid")
    ready_file = q(f"{root_dir}/slirp4netns.ready")
    rules_file = q(f"{root_dir}/egress.nft")
    slirp = " ".join(
        [
            "slirp4netns",
            *slirp4netns_flags,
            "--ready-fd=3 --netns-type=path /proc/$NSPID/ns/net tap0",
            "--userns-path /proc/$NSPID/ns/user",
        ]
    )
    enter = "nsenter --preserve-credentials -U -n -t $NSPID -- "
    setup = " && ".join(
        [
            f"ip tuntap add {TAP} mode tap",
            f"ip link set {TAP} address {GATEWAY_MAC}",
            f"ip addr add {GATEWAY}/{PREFIX} dev {TAP}",
            f"ip link set {TAP} up",
            "echo 1 > /proc/sys/net/ipv4/ip_forward",
            f"nft -f {rules_file}",
        ]
    )
    script = (
        "setpriv --pdeathsig KILL -- "
        "unshare --user --map-root-user --net --fork --kill-child "
        f"bash -c 'echo $$ > {netns_pidfile}; exec sleep infinity' & "
        "HOLDER=$!; "
        f"for i in $(seq 1 1000); do [ -s {netns_pidfile} ] && break; "
        "kill -0 $HOLDER 2>/dev/null || break; sleep 0.01; done; "
        f"NSPID=$(cat {netns_pidfile} 2>/dev/null); "
        '[ -n "$NSPID" ] || { echo "netns holder failed to start" >&2; exit 1; }; '
        f"setpriv --pdeathsig KILL -- {slirp} 3>{ready_file} & "
        "SLIRP=$!; "
        f"for i in $(seq 1 1000); do [ -s {ready_file} ] && break; "
        "kill -0 $SLIRP 2>/dev/null || break; sleep 0.01; done; "
        f'[ -s {ready_file} ] || {{ echo "slirp4netns failed to start" >&2; exit 1; }}; '
        f"{enter}sh -c {q(setup)} || "
        '{ echo "VM network setup failed" >&2; exit 1; }; '
    )
    return script, enter
