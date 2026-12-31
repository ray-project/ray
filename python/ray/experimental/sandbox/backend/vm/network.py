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

from ray.experimental.sandbox.backend.netns import _UPLINK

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
# What the guest's interface carries: slirp4netns's own MTU, and its largest.
# With a smaller one, the namespace's kernel cuts what the guest sends into
# packets of that size before slirp4netns, which handles them one by one, gets
# them (measured: uploads at 38 MB/s with 1500, 167 MB/s with 65520).
MTU = 65520

# Binaries the host needs, beyond the gVisor backend's for network="public".
HOST_BINARIES = ("ip",)


def tap_setup() -> str:
    """The shell commands that give the sandbox's network namespace the VM's
    TAP, and forward between it and slirp4netns's.

    For ``netns._namespace_script``'s ``setup``, which loads the egress rules
    after it, all before the VM starts.
    """
    # Only these two interfaces forward. A new namespace's interfaces start
    # with the node's own setting, which Kubernetes nodes and Docker hosts
    # normally have on. A pod that isn't privileged can't write it, since its
    # /proc/sys is mounted read-only, so write it only if it's off.
    forwarding = (
        f"for i in {_UPLINK} {TAP}; do "
        "f=/proc/sys/net/ipv4/conf/$i/forwarding; "
        'read -r on < $f; [ "$on" = 1 ] || { echo 1 > $f; } 2>/dev/null || '
        '{ echo "IPv4 forwarding is off on this node, and /proc/sys is '
        "read-only here, so a VM sandbox cannot turn it on for itself; set "
        'net.ipv4.ip_forward=1 on the node" >&2; exit 1; }; done'
    )
    return " && ".join(
        [
            f"ip tuntap add {TAP} mode tap",
            f"ip link set {TAP} address {GATEWAY_MAC}",
            f"ip addr add {GATEWAY}/{PREFIX} dev {TAP}",
            f"ip link set {TAP} mtu {MTU} up",
            forwarding,
        ]
    )
