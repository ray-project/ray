"""network="public": a sandbox's private network namespace and egress filter.

Shared by every backend whose sandboxes get network="public" from the host
side: a holder process pins a private user and network namespace,
slirp4netns gives it internet egress through its ``tap0``, and an nftables
ruleset loaded there filters what leaves (see the gVisor backend for the
whole design). ``_namespace_script`` is the part of a launch script that sets
all of that up. ``PublicNetworkMixin`` gives a backend the operations on a
running sandbox's namespace: replacing its egress allowlist, checking that
its resolvers are reachable, and renewing it for a restore in place.
"""

import contextlib
import ipaddress
import logging
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
from typing import Dict, Iterator, List, Optional, Sequence, Set, Tuple

from ray.experimental.sandbox._internal import egress_guard
from ray.experimental.sandbox.config import (
    DEFAULT_PUBLIC_DNS,
    INTERNET,
    INTERNET_EXCLUDED_IPV4,
    INTERNET_IPV6,
    SandboxConfig,
    default_public_dns,
    normalize_cidr_allowlist,
    parse_cidr_allowlist_entry,
)
from ray.experimental.sandbox.exceptions import SandboxCreationError, SandboxError

logger = logging.getLogger(__name__)

# slirp4netns's flags for every network="public" sandbox.
#
# These flags are the isolation property; tests pin the exact list:
#   --configure              bring the tap up: network + 100, gateway + 2.
#   --cidr=198.18.0.0/24     the RFC 2544 benchmarking range: it is never
#                            routed on the internet and, unlike the
#                            slirp4netns default 10.0.2.0/24, does not
#                            overlap pod or service CIDRs, which would be
#                            on-link in the sandbox instead of NAT'd.
#   --mtu=65520              the largest MTU slirp4netns supports.
#   --disable-host-loopback  no path from the sandbox to the pod's loopback.
#   --disable-dns            no built-in resolver: the sandbox sees only the
#                            generated resolv.conf, nothing of the host's.
#   --enable-seccomp         a syscall filter on the slirp4netns process.
#                            (--enable-sandbox is not used: its setegid(0)
#                            fails inside a --map-root-user namespace.)
_SLIRP4NETNS_FLAGS = [
    "--configure",
    "--cidr=198.18.0.0/24",
    "--mtu=65520",
    "--disable-host-loopback",
    "--disable-dns",
    "--enable-seccomp",
]

# The host binaries every network="public" sandbox needs.
_PUBLIC_NETWORK_BINARIES = ("slirp4netns", "nsenter", "setpriv", "nft")


def _check_public_network_host(
    config: SandboxConfig,
    extra_binaries: Sequence[str] = (),
    extra_packages: Sequence[str] = (),
) -> None:
    """Fail before the image pull and the cgroup when the node can't give
    ``config`` its network="public".

    Args:
        config: The sandbox's configuration.
        extra_binaries: Binaries the backend needs beyond the shared ones.
        extra_packages: The packages that install them.

    Raises:
        SandboxCreationError: If the node's default resolvers are invalid,
            or a binary is missing.
    """
    if config.network != "public":
        return
    if not config.dns:
        try:
            default_public_dns()
        except ValueError as err:
            raise SandboxCreationError(str(err)) from None
    missing = [
        b for b in (*_PUBLIC_NETWORK_BINARIES, *extra_binaries) if not shutil.which(b)
    ]
    if missing:
        packages = ", ".join(["util-linux", *extra_packages])
        raise SandboxCreationError(
            "network='public' isolates each sandbox in its own network "
            "namespace via slirp4netns and filters its egress with an "
            "nftables ruleset there, but "
            f"{', '.join(repr(b) for b in missing)} was not found in "
            "PATH. Install slirp4netns (distro package, or a static "
            "build from github.com/rootless-containers/slirp4netns), "
            f"{packages}, and nftables on the node image."
        )


# The egress allowlist ruleset lives in the sandbox's root_dir and is loaded
# with `nft -f` inside the sandbox's network namespace.
_EGRESS_RULES_FILE = "egress.nft"
_EGRESS_TABLE = "ray_sandbox_egress"

# slirp4netns's TAP in a sandbox's network namespace: its way out.
_UPLINK = "tap0"

# Files in the sandbox's root_dir that its launch script writes, and waits
# for: the namespace holder's pid, and slirp4netns's ready signal.
_HOLDER_PID_FILE = "netns.pid"
_SLIRP4NETNS_READY_FILE = "slirp4netns.ready"

# For the exit trap of a launch script with a ``_namespace_script`` in it: it
# kills the processes that started. Killing the holder's sleep (NSPID) lets
# unshare reap it.
_KILL_NAMESPACE_HELPERS = "kill -KILL ${NSPID:-$HOLDER} $SLIRP 2>/dev/null"


def _namespace_script(
    root_dir: str, *, new_userns: bool, setup: Optional[str] = None
) -> Tuple[str, str]:
    """The part of a launch script that makes a sandbox's network namespace.

    It starts the namespace holder and slirp4netns, runs ``setup``, and loads
    the egress ruleset from ``root_dir``. The sandbox itself starts after it,
    in the namespace. The ruleset goes in after the TAP exists and before
    anything runs behind it; if any step fails, the script exits rather than
    leaving egress open.

    The script's shell stays the parent of the helpers, and has to kill them
    with ``_KILL_NAMESPACE_HELPERS`` and reap them when it exits.

    Args:
        root_dir: The sandbox's per-instance directory.
        new_userns: Make a user namespace to own the network namespace too,
            which gives slirp4netns and nft CAP_NET_ADMIN over it. False when
            the script already runs in a user namespace made for the sandbox.
        setup: Shell commands to run in the namespace, before the ruleset.

    Returns:
        The script text, and the prefix that runs a command in the
        namespace, as root of its user namespace.
    """
    pid_file = shlex.quote(os.path.join(root_dir, _HOLDER_PID_FILE))
    ready_file = shlex.quote(os.path.join(root_dir, _SLIRP4NETNS_READY_FILE))
    rules_file = shlex.quote(os.path.join(root_dir, _EGRESS_RULES_FILE))
    unshare = "unshare --net --fork --kill-child"
    enter = "nsenter --preserve-credentials -n -t $NSPID -- "
    slirp = [
        "slirp4netns",
        *_SLIRP4NETNS_FLAGS,
        f"--ready-fd=3 --netns-type=path /proc/$NSPID/ns/net {_UPLINK}",
    ]
    if new_userns:
        unshare = "unshare --user --map-root-user --net --fork --kill-child"
        enter = "nsenter --preserve-credentials -U -n -t $NSPID -- "
        slirp.append("--userns-path /proc/$NSPID/ns/user")
    script = (
        # setpriv --pdeathsig kills each child with this shell, which is what
        # Ray kills when the owning worker exits. The holder pins the
        # namespaces for the sandbox's lifetime; --kill-child ties its sleep
        # to it.
        "setpriv --pdeathsig KILL -- "
        f"{unshare} bash -c 'echo $$ > {pid_file}; exec sleep infinity' & "
        "HOLDER=$!; "
        # Stop waiting as soon as the holder dies, and refuse an empty NSPID
        # (which would resolve to /proc//ns/net). Both waits check every
        # 10 ms for up to 10 s: the holder and slirp4netns are up within tens
        # of milliseconds.
        f"for i in $(seq 1 1000); do [ -s {pid_file} ] && break; "
        "kill -0 $HOLDER 2>/dev/null || break; sleep 0.01; done; "
        f"NSPID=$(cat {pid_file} 2>/dev/null); "
        '[ -n "$NSPID" ] || { echo "netns holder failed to start" >&2; exit 1; }; '
        # slirp4netns attaches from the pod side and stays in the foreground,
        # so it lives and dies with this shell. It writes "1" to --ready-fd
        # once the tap is configured: that is the go signal.
        f"setpriv --pdeathsig KILL -- {' '.join(slirp)} 3>{ready_file} & "
        "SLIRP=$!; "
        f"for i in $(seq 1 1000); do [ -s {ready_file} ] && break; "
        "kill -0 $SLIRP 2>/dev/null || break; sleep 0.01; done; "
        f'[ -s {ready_file} ] || {{ echo "slirp4netns failed to start" >&2; exit 1; }}; '
    )
    if setup is not None:
        script += (
            f"{enter}sh -c {shlex.quote(setup)} || "
            '{ echo "network namespace setup failed" >&2; exit 1; }; '
        )
    script += (
        f"{enter}nft -f {rules_file} || "
        '{ echo "egress ruleset install failed" >&2; exit 1; }; '
    )
    return script, enter


# The namespaces set_egress_allowlist enters to reload the ruleset.
_EGRESS_NAMESPACES = ("user", "net")

# Run inside a sandbox's namespaces with resolver addresses as arguments. It
# sends each one a single byte on UDP port 53, which fails at once if the
# egress filter drops the packet or the sandbox has no route to it, and
# prints the first resolver that failed and why.
_RESOLVER_PROBE = """\
import socket, sys
for server in sys.argv[1:]:
    family = socket.AF_INET6 if ":" in server else socket.AF_INET
    with socket.socket(family, socket.SOCK_DGRAM) as sock:
        try:
            sock.connect((server, 53))
            sock.send(b"\\0")
        except OSError as err:
            print(server, err.strerror, sep="\\t")
            sys.exit(3)
"""
_RESOLVER_UNREACHABLE = 3


def _namespace_ids(pid: int) -> Optional[List[Tuple[int, int]]]:
    """Identify the user and network namespaces of a process.

    A namespace's identity is the ``(st_dev, st_ino)`` of its nsfs inode,
    which stays the same for the namespace's whole life.

    Args:
        pid: The process.

    Returns:
        One identity per ``_EGRESS_NAMESPACES`` entry, or None if ``pid`` is
        gone or its namespaces can't be read.
    """
    try:
        stats = [os.stat(f"/proc/{pid}/ns/{ns}") for ns in _EGRESS_NAMESPACES]
    except OSError:
        return None
    return [(st.st_dev, st.st_ino) for st in stats]


def _holder_namespace_ids(root_dir: str) -> Optional[List[Tuple[int, int]]]:
    """Identify the namespaces of the holder named in ``root_dir``'s netns.pid.

    Called right after the sandbox starts, while that holder runs its
    network. A holder never shares this process's network namespace, so a
    pid that does isn't the holder. It does share this process's user
    namespace when it runs an overlayfs sandbox on a worker with mount
    privileges.

    Args:
        root_dir: The sandbox's per-instance directory.

    Returns:
        The holder's namespaces, as ``_namespace_ids`` gives them, or None.
    """
    try:
        with open(os.path.join(root_dir, _HOLDER_PID_FILE), encoding="utf-8") as f:
            pid = f.read().strip()
    except OSError:
        return None
    ids = _namespace_ids(int(pid)) if pid.isdigit() else None
    own = _namespace_ids(os.getpid())
    if ids is None or own is None or ids[1] == own[1]:
        return None
    return ids


def _open_holder_namespaces(
    root_dir: str, expected: Optional[List[Tuple[int, int]]]
) -> Optional[List[int]]:
    """Open the namespaces of the holder named in ``root_dir``'s netns.pid.

    Once the holder exits, its pid can be reused by any process, such as
    another sandbox's holder. So the namespaces found there must be the
    ones in ``expected``, and the caller enters them through the returned
    fds rather than the pid, which could be reused again after this check.

    Args:
        root_dir: The sandbox's per-instance directory.
        expected: The sandbox's namespaces, from ``_namespace_ids``.

    Returns:
        Open fds, one per ``_EGRESS_NAMESPACES`` entry, that the caller
        closes; or None if the holder is gone or not in those namespaces.
    """
    fds: List[int] = []
    try:
        with open(os.path.join(root_dir, _HOLDER_PID_FILE), encoding="utf-8") as f:
            pid = f.read().strip()
        if pid.isdigit() and expected is not None:
            for ns in _EGRESS_NAMESPACES:
                fds.append(os.open(f"/proc/{pid}/ns/{ns}", os.O_RDONLY))
            if [(st.st_dev, st.st_ino) for st in map(os.fstat, fds)] == expected:
                return fds
    except OSError:
        pass
    for fd in fds:
        os.close(fd)
    return None


def _render_egress_ruleset(
    cidrs: List[str],
    dns_servers: List[str],
    *,
    denied: List[str],
    device: Optional[str] = None,
    uplink: str = _UPLINK,
) -> str:
    """Render the nftables ruleset that restricts a sandbox's egress to ``cidrs``.

    The ruleset is one transaction: ``flush ruleset`` (the namespace is
    private to the sandbox, so this only ever clears this sandbox's own
    rules) followed by a single ``inet`` table whose output chain drops by
    default. Its rules run in this order:

    1. Loopback (the sandbox's own) and DNS, UDP and TCP port 53, to the
       sandbox's resolvers: accepted.
    2. ``denied``: dropped, so no allowlist entry opens it.
    3. The entries: accepted. An entry with ports accepts only those TCP and
       UDP ports, and ``internet`` accepts every address outside the
       non-public IPv4 networks plus IPv6 global unicast.

    Plain prefix matches, anonymous sets, and a numeric hook priority keep it
    valid on every nft from 0.9 on, and nothing depends on conntrack, so only
    nf_tables itself is needed in the kernel.

    With ``device``, the same rules also filter what the namespace forwards
    from that interface: a VM's traffic enters the namespace from its TAP,
    and leaves through ``uplink``, slirp4netns's TAP, masqueraded as the
    namespace's own address. A forward chain drops everything else, and
    lets replies back in from ``uplink`` through conntrack, which the
    masquerade needs anyway. Every packet the VM sends meets the rules,
    including one of a connection opened under an earlier list, so a
    narrowed list stalls the connections it no longer permits, as it does
    a gVisor sandbox's. The output chain stays, so what the namespace sends
    itself, such as a resolver probe, meets the same verdicts as the VM's
    traffic. Only ``inet`` and ``ip`` tables, so every kernel that runs a
    gVisor sandbox's rules runs these too, given NAT.

    Args:
        cidrs: Allowed destination networks (IPv4 or IPv6, any form
            ``normalize_cidr_allowlist`` accepts).
        dns_servers: Resolver addresses the generated resolv.conf lists.
        denied: Networks no entry opens (``egress_guard.always_denied``).
        device: The interface a VM's traffic enters the namespace from, or
            None for a sandbox whose traffic the namespace sends itself.
        uplink: The interface forwarded traffic leaves through.

    Returns:
        The ruleset text, ready for ``nft -f``.

    Raises:
        ValueError: If an entry is not an IP address or network.
    """
    body: List[str] = []
    for server in dns_servers:
        try:
            address = ipaddress.ip_address(str(server).strip())
        except ValueError:
            raise ValueError(
                f"dns entry {server!r} is not an IP address; network='public' "
                "needs resolver addresses to keep DNS reachable"
            ) from None
        family = "ip6" if address.version == 6 else "ip"
        for proto in ("udp", "tcp"):
            body.append(f"        {family} daddr {address} {proto} dport 53 accept")
    for family, members in zip(("ip", "ip6"), egress_guard.collapse(denied)):
        if members:
            body.append(f"        {family} daddr {{ {', '.join(members)} }} drop")
    for entry in normalize_cidr_allowlist(cidrs):
        destination, ports = parse_cidr_allowlist_entry(entry)
        if destination == INTERNET:
            matches = [
                " ".join(f"ip daddr != {net}" for net in INTERNET_EXCLUDED_IPV4),
                f"ip6 daddr {INTERNET_IPV6}",
            ]
        else:
            family = "ip6" if ipaddress.ip_network(destination).version == 6 else "ip"
            matches = [f"{family} daddr {destination}"]
        for match in matches:
            if ports is None:
                body.append(f"        {match} accept")
            else:
                for proto in ("tcp", "udp"):
                    body.append(f"        {match} {proto} dport {ports} accept")
    output = [
        "    chain output {",
        "        type filter hook output priority 0; policy drop;",
        '        oif "lo" accept',
        *body,
        "    }",
    ]
    lines = ["flush ruleset"]
    if device is None:
        lines += [f"table inet {_EGRESS_TABLE} {{", *output, "}"]
    else:
        lines += [
            f"table ip {_EGRESS_TABLE}_nat {{",
            "    chain postrouting {",
            "        type nat hook postrouting priority 100; policy accept;",
            f'        oifname "{uplink}" masquerade',
            "    }",
            "}",
            f"table inet {_EGRESS_TABLE} {{",
            "    chain forward {",
            "        type filter hook forward priority 0; policy drop;",
            f'        iifname "{uplink}" ct state established,related accept',
            f'        iifname != "{device}" drop',
            *body,
            "    }",
            *output,
            "}",
        ]
    lines.append("")
    return "\n".join(lines)


def _write_egress_ruleset(
    root_dir: str,
    cidrs: List[str],
    dns: Optional[List[str]],
    device: Optional[str] = None,
) -> str:
    """Write the egress ruleset for ``cidrs`` into ``root_dir`` atomically.

    The denylist is read afresh, so each write also picks up changes to
    ``RAY_SANDBOX_EGRESS_DENY``.

    Args:
        root_dir: The sandbox's per-instance directory.
        cidrs: Allowed destination networks.
        dns: The sandbox's ``dns`` setting; None means the public defaults,
            the same rule the generated resolv.conf follows.
        device: Filter what the namespace forwards from this interface, a
            VM's TAP, instead of what it sends (see
            ``_render_egress_ruleset``).

    Returns:
        The path of the written ruleset.

    Raises:
        Exception: If the denylist can't be read (for example, an entry in
            ``RAY_SANDBOX_EGRESS_DENY`` isn't an IP address or network) or
            the file can't be written. Nothing is written then.
    """
    resolvers = list(dns) if dns else list(default_public_dns())
    text = _render_egress_ruleset(
        cidrs, resolvers, denied=egress_guard.always_denied(), device=device
    )
    path = os.path.join(root_dir, _EGRESS_RULES_FILE)
    fd, tmp_path = tempfile.mkstemp(dir=root_dir, prefix=_EGRESS_RULES_FILE + ".")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp_path, path)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise
    return path


class PublicNetworkMixin:
    """The network="public" operations on a running sandbox's namespace.

    The backend keeps, per sandbox, in ``_sandbox_metadata``: ``root_dir``
    (whose netns.pid names the holder), ``config``, ``egress_allowlist``
    (None unless network="public"), ``netns_ids`` (``_namespace_ids`` of
    the holder, read at creation), ``enter_userns``, and optionally
    ``egress_device`` (``_render_egress_ruleset``'s ``device``). It also
    has ``_reachable_node_dns``, a set, and ``_get_metadata_or_raise`` and
    ``delete_sandbox``.
    """

    _sandbox_metadata: Dict[str, Dict]
    _reachable_node_dns: Set[Tuple[str, ...]]

    def _check_dns_reachable(self, config: SandboxConfig, sandbox_id: str) -> None:
        """Delete a network="public" sandbox whose resolvers it can't reach.

        A sandbox's own ``dns`` is checked each time. The node's default is
        the same for every sandbox, so it's checked until one reaches it.
        The built-in public resolvers aren't checked.
        """
        if config.network != "public":
            return
        resolvers, source = config.dns, "dns"
        if not resolvers:
            node_default = default_public_dns()
            if (
                node_default == DEFAULT_PUBLIC_DNS
                or node_default in self._reachable_node_dns
            ):
                return
            resolvers, source = list(node_default), "RAY_SANDBOX_DEFAULT_DNS"
        # The filter drops a resolver it can't match, such as a Service IP
        # that the cluster's network translates when a connection opens, and
        # the sandbox has no IPv6 route. Either way every lookup would fail,
        # so fail the create instead.
        if config.dns:
            unreachable = self._unreachable_resolver(sandbox_id, resolvers)
        else:
            # Only a probe that ran shows that sandboxes reach the node's
            # resolvers. One that couldn't run proves nothing, so the next
            # sandbox checks again.
            ran, unreachable = self._probe_resolvers(sandbox_id, resolvers)
            if ran and unreachable is None:
                self._reachable_node_dns.add(tuple(resolvers))
        if unreachable is None:
            return
        self.delete_sandbox(sandbox_id)
        server, reason = unreachable
        raise SandboxCreationError(
            f"{source} resolver {server} isn't reachable from a "
            f"network='public' sandbox: {reason}. The sandbox "
            "has no IPv6 route, and on Kubernetes clusters that "
            "translate Service IPs when a connection opens, such "
            "as Cilium clusters, its egress filter drops a "
            "Service IP such as the cluster DNS Service's. Use an "
            "IPv4 resolver that isn't a Service IP."
        )

    def set_egress_allowlist(self, sandbox_id: str, cidrs: List[str]) -> None:
        """Replace the egress allowlist of a running network="public" sandbox.

        The sandbox's ruleset is already in place, so the update is one
        atomic ``nft -f`` (flush and reinstall in a single transaction) run
        inside the sandbox's own namespaces. They're entered through the
        holder in netns.pid, but only once its namespaces match the ones
        recorded at creation, and through fds rather than the reusable pid.
        The denylist is read again and reinstalled with the list, so no
        list opens it. Flows the new list no longer permits are not
        reset; they stall from their next packet on.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            cidrs: The new allowlist; ``ALLOW_ALL_CIDRS`` opens every
                destination outside the denylist.

        Raises:
            SandboxNotFoundError: If the sandbox is unknown.
            SandboxError: If the sandbox isn't network="public", or the
                ruleset could not be installed.
            ValueError: If an entry is not an IP address or network.
        """
        meta = self._get_metadata_or_raise(sandbox_id)
        if meta.get("egress_allowlist") is None:
            raise SandboxError(
                f"Sandbox '{sandbox_id}' has no egress allowlist: only "
                "network='public' sandboxes have one."
            )
        normalized = normalize_cidr_allowlist(cidrs)
        config: SandboxConfig = meta["config"]
        root_dir = meta["root_dir"]

        # One update at a time per sandbox, so two overlapping updates can
        # never leave one list loaded while the other is recorded.
        with meta.setdefault("egress_lock", threading.Lock()):
            rules_path = os.path.join(root_dir, _EGRESS_RULES_FILE)
            try:
                with open(rules_path, encoding="utf-8") as f:
                    previous_rules = f.read()
            except OSError:
                previous_rules = None
            # `flush ruleset` must only ever run inside the sandbox's own
            # namespaces, never wherever a reused holder pid now points.
            ns_fds = _open_holder_namespaces(root_dir, meta.get("netns_ids"))
            if ns_fds is None:
                raise SandboxError(
                    f"Sandbox '{sandbox_id}' has lost its network namespace "
                    "holder; cannot update its egress allowlist."
                )
            user_fd, net_fd = ns_fds
            enter = [f"--net=/proc/self/fd/{net_fd}"]
            if meta.get("enter_userns", True):
                enter.insert(0, f"--user=/proc/self/fd/{user_fd}")
            try:
                try:
                    _write_egress_ruleset(
                        root_dir, normalized, config.dns, meta.get("egress_device")
                    )
                except Exception as err:
                    raise SandboxError(
                        f"Failed to write the egress ruleset of sandbox "
                        f"'{sandbox_id}': {err}"
                    ) from err
                proc = subprocess.run(
                    [
                        "nsenter",
                        "--preserve-credentials",
                        *enter,
                        "--",
                        "nft",
                        "-f",
                        rules_path,
                    ],
                    pass_fds=ns_fds,
                    capture_output=True,
                    timeout=10,
                )
                failure = (
                    proc.stderr.decode("utf-8", errors="replace").strip()
                    if proc.returncode != 0
                    else None
                )
            except subprocess.TimeoutExpired:
                failure = "nft did not finish within 10 seconds"
            finally:
                for fd in ns_fds:
                    os.close(fd)
            if failure is not None:
                # Keep the file describing the ruleset that is actually in force.
                if previous_rules is not None:
                    with open(rules_path, "w", encoding="utf-8") as f:
                        f.write(previous_rules)
                raise SandboxError(
                    f"Failed to update the egress allowlist of sandbox "
                    f"'{sandbox_id}': {failure}"
                )
            meta["egress_allowlist"] = normalized

    @contextlib.contextmanager
    def _renewed_namespace(self, meta: Dict) -> Iterator[None]:
        """Relaunch a stopped sandbox, in the ``with`` body, in a new namespace.

        For a restore in place, which launches the sandbox again from its own
        bundle: the new namespace gets the allowlist in force, with the
        denylist read afresh, and is the one later updates must find. An
        allowlist update waits until the relaunch is done, so it can't load
        its list in the old namespace while the new one starts with another.
        If the body raises, the old namespace's identity stays recorded, so
        updates are refused.

        Does nothing for a sandbox that isn't network="public".

        Args:
            meta: The sandbox's metadata.
        """
        config: SandboxConfig = meta["config"]
        if config.network != "public":
            yield
            return
        root_dir = meta["root_dir"]
        with meta.setdefault("egress_lock", threading.Lock()):
            # The launch script waits for these to be written; copies from
            # the previous launch would let it go on before the new holder
            # and slirp4netns are up.
            for name in (_HOLDER_PID_FILE, _SLIRP4NETNS_READY_FILE):
                try:
                    os.remove(os.path.join(root_dir, name))
                except FileNotFoundError:
                    pass
            if meta.get("egress_allowlist") is not None:
                _write_egress_ruleset(
                    root_dir,
                    meta["egress_allowlist"],
                    config.dns,
                    meta.get("egress_device"),
                )
            yield
            meta["netns_ids"] = _holder_namespace_ids(root_dir)

    def _unreachable_resolver(
        self, sandbox_id: str, resolvers: List[str]
    ) -> Optional[Tuple[str, str]]:
        """The first of ``resolvers`` that a public sandbox can't reach.

        A probe that can't run proves nothing, so it counts as reachable.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            resolvers: Resolver addresses from the sandbox's ``dns``.

        Returns:
            The resolver and the reason the sandbox can't reach it, or None.
        """
        return self._probe_resolvers(sandbox_id, resolvers)[1]

    def _probe_resolvers(
        self, sandbox_id: str, resolvers: List[str]
    ) -> Tuple[bool, Optional[Tuple[str, str]]]:
        """Check that a public sandbox can reach each of ``resolvers``.

        Runs ``_RESOLVER_PROBE`` in the sandbox's network namespace, opened
        the way ``set_egress_allowlist`` opens it.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            resolvers: Resolver addresses.

        Returns:
            Whether the probe ran, and the first resolver that the sandbox
            can't reach with the reason, or None.
        """
        meta = self._sandbox_metadata[sandbox_id]
        ns_fds = _open_holder_namespaces(meta["root_dir"], meta.get("netns_ids"))
        if ns_fds is None:
            return False, None
        user_fd, net_fd = ns_fds
        # The sandbox's user namespace maps only this process's uid. Root
        # doesn't need it to enter the network namespace, and inside it would
        # lose access to files that other users own, such as an interpreter
        # under /home/ray. Any other user has to enter it first, and its own
        # files stay reachable there.
        enter = [f"--net=/proc/self/fd/{net_fd}"]
        if os.geteuid() != 0 and meta.get("enter_userns", True):
            enter.insert(0, f"--user=/proc/self/fd/{user_fd}")
        try:
            proc = subprocess.run(
                [
                    "nsenter",
                    "--preserve-credentials",
                    *enter,
                    "--",
                    sys.executable,
                    "-I",
                    "-c",
                    _RESOLVER_PROBE,
                    *resolvers,
                ],
                pass_fds=ns_fds,
                capture_output=True,
                text=True,
                timeout=10,
            )
        except (OSError, subprocess.TimeoutExpired) as err:
            logger.warning(
                "Couldn't check the dns resolvers of sandbox %s: %s", sandbox_id, err
            )
            return False, None
        finally:
            for fd in ns_fds:
                os.close(fd)
        if proc.returncode == _RESOLVER_UNREACHABLE:
            server, _, reason = proc.stdout.strip().partition("\t")
            return True, (server, reason)
        if proc.returncode != 0:
            logger.warning(
                "Couldn't check the dns resolvers of sandbox %s: %s",
                sandbox_id,
                proc.stderr.strip(),
            )
            return False, None
        return True, None
