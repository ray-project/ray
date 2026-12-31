"""Sandbox networking tests, run on every backend.

Each test takes the ``sandbox_backend`` fixture, so it runs once per backend in
``conftest.SANDBOX_BACKENDS``. A public sandbox's namespace holder,
slirp4netns and egress ruleset are host-side machinery both backends share,
so the tests also check them through the bundle files both write.
"""

import ipaddress
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from ray.experimental.sandbox.config import (
    ALLOW_ALL_CIDRS,
    SandboxConfig,
)
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
)
from ray.experimental.sandbox.runtime import SandboxRuntime
from ray.experimental.sandbox.tests._backends import (
    bundles,
    check_owner_death,
    check_owner_interrupt,
    make_backend,
    netns_helpers,
    proc_stat,
    subreaper,
    zombie_children,
)


class _RecordingImageManager:
    """An image manager whose every pull fails, recording what it releases."""

    def __init__(self):
        self.released = []

    def pull_image(self, *args, **kwargs):
        raise RuntimeError("pull failed")

    def release_image(self, image, instance_id):
        self.released.append((image, instance_id))


def cmdline(entry: Path) -> bytes:
    try:
        return (entry / "cmdline").read_bytes()
    except OSError:
        return b""


def _public_config(sandbox_backend: str) -> SandboxConfig:
    return SandboxConfig(
        backend=sandbox_backend,
        image="busybox:latest",
        shell="/bin/sh",
        network="public",
    )


def _host_ip() -> str:
    """The worker's primary IPv4."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]


def _slirp4netns_pids() -> set:
    """PIDs of running slirp4netns processes."""
    pids = set()
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            argv0 = (entry / "cmdline").read_bytes().split(b"\0", 1)[0]
        except OSError:
            continue
        if os.path.basename(argv0) == b"slirp4netns":
            pids.add(entry.name)
    return pids


@pytest.mark.parametrize("binary", ["slirp4netns", "nsenter", "setpriv"])
def test_create_sandbox_requires_netns_binaries(sandbox_backend, monkeypatch, binary):
    """A missing helper fails fast, before the image pull, with remediation."""

    class _NoPullImageManager:
        def pull_image(self, *args, **kwargs):
            raise AssertionError(f"image pull must not run when {binary} is missing")

    monkeypatch.setattr(
        "shutil.which",
        lambda name: None if name == binary else f"/usr/bin/{name}",
    )
    backend = make_backend(sandbox_backend, image_manager=_NoPullImageManager())
    with pytest.raises(SandboxCreationError) as err:
        backend.create_sandbox(_public_config(sandbox_backend))
    assert binary in str(err.value)


def test_create_sandbox_requires_nft_for_public(sandbox_backend, monkeypatch):
    """A missing nft fails a public sandbox fast, before the image pull, with
    remediation, whether or not it has an allowlist."""

    class _NoPullImageManager:
        def pull_image(self, *args, **kwargs):
            raise AssertionError("image pull must not run when nft is missing")

    monkeypatch.setattr(
        "shutil.which",
        lambda name: None if name == "nft" else f"/usr/bin/{name}",
    )
    backend = make_backend(sandbox_backend, image_manager=_NoPullImageManager())
    with pytest.raises(SandboxCreationError, match="nft"):
        backend.create_sandbox(_public_config(sandbox_backend))


def test_netns_concurrent_same_port_bind_and_isolation(
    sandbox_backend, ensure_slirp4netns
):
    """Two "public" sandboxes both bind 0.0.0.0:2222 (the terminal-bench QEMU
    hostfwd contract): each reaches its own listener, the bind never surfaces in
    the worker's namespace, and neither sandbox can reach the other's."""
    backend = make_backend(sandbox_backend)
    sb1, sb2 = (
        backend.create_sandbox(_public_config(sandbox_backend)) for _ in range(2)
    )
    tokens = {sb1: "SB1-TOKEN", sb2: "SB2-TOKEN"}
    try:
        for sb, token in tokens.items():
            # /tmp is writable, like the rest of the root filesystem.
            backend.write_file(sb, "/tmp/www/token", token)
            # busybox httpd daemonizes; sharing one netns, the second bind
            # would fail with EADDRINUSE.
            res = backend.exec_command(sb, "httpd -p 2222 -h /tmp/www", timeout=30)
            assert res.exit_code == 0, res.stderr

        for sb, token in tokens.items():
            res = backend.exec_command(
                sb, "wget -q -T 5 -O - http://127.0.0.1:2222/token", timeout=30
            )
            assert res.exit_code == 0, res.stderr
            assert token in res.stdout

        # The worker's own namespace must see nothing on 2222.
        host_ip = _host_ip()
        for target in ("127.0.0.1", host_ip):
            with pytest.raises(OSError):
                socket.create_connection((target, 2222), timeout=3).close()

        # No address names one sandbox from another: every sandbox is
        # 198.18.0.100 in its own namespace, and the worker's IP reaches the
        # worker, which has nothing on 2222.
        res = backend.exec_command(
            sb2, f"wget -q -T 3 -O - http://{host_ip}:2222/token", timeout=30
        )
        assert tokens[sb1] not in res.stdout
        assert res.exit_code != 0 or tokens[sb2] in res.stdout
    finally:
        for sb in (sb1, sb2):
            backend.delete_sandbox(sb)


def test_netns_egress_and_dns(sandbox_backend, ensure_slirp4netns):
    """Egress and the generated resolv.conf work from inside the netns."""
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(_public_config(sandbox_backend))
    try:
        res = backend.exec_command(
            sb, "wget -q -T 15 -O - http://example.com", timeout=60
        )
        assert res.exit_code == 0, res.stderr
        assert "Example" in res.stdout
    finally:
        backend.delete_sandbox(sb)


# Exit 0 when a TCP connection to 1.1.1.1:80 succeeds; the connect times out
# (exit 1) when the egress filter drops the SYN.
_CONNECT_PROBE = (
    'python3 -c "import socket; '
    "socket.create_connection(('1.1.1.1', 80), timeout=5).close()\""
)


def test_netns_egress_allowlist_enforced(sandbox_backend, ensure_slirp4netns):
    """Only allowlisted destinations are reachable, DNS to the resolvers stays
    open although they are not listed, and everything else is dropped."""
    backend = make_backend(sandbox_backend)
    cfg = SandboxConfig(
        backend=sandbox_backend,
        image="python:3.10-slim",
        network="public",
        cidr_allowlist=["1.1.1.1/32"],
    )
    sb = backend.create_sandbox(cfg)
    try:
        res = backend.exec_command(sb, _CONNECT_PROBE, timeout=60)
        assert res.exit_code == 0, res.stderr

        # An unlisted address: the SYN is dropped, so the connect times out.
        # Widening to it afterwards proves the policy, not the network,
        # blocked it.
        other = _CONNECT_PROBE.replace("1.1.1.1", "1.0.0.1")
        res = backend.exec_command(sb, other, timeout=60)
        assert res.exit_code != 0
        assert "timed out" in res.stderr, res.stderr
        backend.set_egress_allowlist(sb, ["1.1.1.1", "1.0.0.1"])
        res = backend.exec_command(sb, other, timeout=60)
        assert res.exit_code == 0, res.stderr

        res = backend.exec_command(
            sb,
            "python3 -c \"import socket; print(socket.gethostbyname('example.com'))\"",
            timeout=60,
        )
        assert res.exit_code == 0, res.stderr
        assert res.stdout.strip().count(".") == 3
    finally:
        backend.delete_sandbox(sb)


def _probe(host: str, port: int) -> str:
    """A command that prints how a TCP connect from the sandbox ends."""
    return (
        'python3 -c "import socket\n'
        "try:\n"
        f"    socket.create_connection(('{host}', {port}), timeout=5).close(); print('open')\n"
        "except socket.timeout:\n"
        "    print('timeout')\n"
        "except OSError as e:\n"
        "    print(type(e).__name__)\n"
        '"'
    )


def test_netns_egress_ports_and_internet(sandbox_backend, ensure_slirp4netns):
    """A port entry opens one port on an address that is otherwise closed, and
    "internet" reaches public addresses but not the node's own network."""
    host = _host_ip()
    listeners = [socket.create_server((host, 0)) for _ in range(2)]
    allowed, other = (s.getsockname()[1] for s in listeners)
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(
            backend=sandbox_backend,
            image="python:3.10-slim",
            network="public",
            cidr_allowlist=["internet", f"{host}:{allowed}"],
        )
    )
    try:
        reach = {
            name: backend.exec_command(sb, _probe(h, p), timeout=60).stdout.strip()
            for name, (h, p) in {
                "allowed port": (host, allowed),
                "other port": (host, other),
                "public address": ("1.1.1.1", 443),
            }.items()
        }
        assert reach == {
            "allowed port": "open",
            "other port": "timeout",
            "public address": "open",
        }
    finally:
        backend.delete_sandbox(sb)
        for listener in listeners:
            listener.close()


def test_netns_default_policy_leaves_out_internal_addresses(
    sandbox_backend, ensure_slirp4netns, monkeypatch
):
    """A public sandbox created without an allowlist reaches the internet but
    not the worker's own address, where Ray's ports listen, because it's an
    internal address; nor instance metadata or the Kubernetes API, which the
    denylist closes. Ray doesn't track its nodes, so an allowlist that covers
    internal networks reaches the worker, until RAY_SANDBOX_EGRESS_DENY
    lists it."""
    host = _host_ip()
    if ipaddress.ip_address(host).is_global:
        pytest.skip("the worker's address is public, so internet covers it")
    listener = socket.create_server((host, 0))
    port = listener.getsockname()[1]
    targets = {
        "worker": (host, port),
        "metadata": ("169.254.169.254", 80),
        "internet": ("1.1.1.1", 443),
    }
    if os.environ.get("KUBERNETES_SERVICE_HOST"):
        targets["kubernetes"] = (
            os.environ["KUBERNETES_SERVICE_HOST"],
            int(os.environ.get("KUBERNETES_SERVICE_PORT", "443")),
        )
    closed = {name: "timeout" for name in targets if name != "internet"}
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(
            backend=sandbox_backend, image="python:3.10-slim", network="public"
        )
    )

    def reach() -> dict:
        return {
            name: backend.exec_command(sb, _probe(h, p), timeout=60).stdout.strip()
            for name, (h, p) in targets.items()
        }

    try:
        assert reach() == {**closed, "internet": "open"}
        # A cluster that rewrites Service IPs at connect time, as Cilium does,
        # sends the Kubernetes API Service to the API server's own address,
        # which allow-all opens unless RAY_SANDBOX_EGRESS_DENY lists it.
        targets.pop("kubernetes", None)
        closed.pop("kubernetes", None)
        backend.set_egress_allowlist(sb, list(ALLOW_ALL_CIDRS))
        assert reach() == {**closed, "worker": "open", "internet": "open"}
        monkeypatch.setenv("RAY_SANDBOX_EGRESS_DENY", f"{host}/32")
        backend.set_egress_allowlist(sb, list(ALLOW_ALL_CIDRS))
        assert reach() == {**closed, "internet": "open"}
    finally:
        backend.delete_sandbox(sb)
        listener.close()


def test_netns_egress_allowlist_runtime_update(sandbox_backend, ensure_slirp4netns):
    """A sandbox created with an allowlist can be widened and narrowed while
    it runs; each change applies to the next connection."""
    backend = make_backend(sandbox_backend)
    cfg = SandboxConfig(
        backend=sandbox_backend,
        image="python:3.10-slim",
        network="public",
        cidr_allowlist=[],
    )
    sb = backend.create_sandbox(cfg)
    try:
        assert backend.exec_command(sb, _CONNECT_PROBE, timeout=60).exit_code != 0
        backend.set_egress_allowlist(sb, ["1.1.1.1"])
        res = backend.exec_command(sb, _CONNECT_PROBE, timeout=60)
        assert res.exit_code == 0, res.stderr
        backend.set_egress_allowlist(sb, [])
        assert backend.exec_command(sb, _CONNECT_PROBE, timeout=60).exit_code != 0
    finally:
        backend.delete_sandbox(sb)


# Holds one connection to 1.1.1.1:80: a request on it, whose outcome goes to
# /tmp/connected, then, once /tmp/go exists, another, whose goes to
# /tmp/result.
_HELD_CONNECTION = r"""
import os, socket, time

def request(sock):
    sock.sendall(b"HEAD / HTTP/1.1\r\nHost: 1.1.1.1\r\n\r\n")
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = sock.recv(4096)
        if not chunk:
            return "closed"
        data += chunk
    return "answered"

sock = socket.create_connection(("1.1.1.1", 80), timeout=5)
with open("/tmp/connected", "w") as f:
    f.write(request(sock))
while not os.path.exists("/tmp/go"):
    time.sleep(0.05)
try:
    outcome = request(sock)
except socket.timeout:
    outcome = "stalled"
except OSError as err:
    outcome = f"failed: {err}"
with open("/tmp/result", "w") as f:
    f.write(outcome)
"""


def _wait_for_file(backend, sb, path: str, timeout: float = 30) -> str:
    deadline = time.monotonic() + timeout
    while True:
        res = backend.exec_command(sb, f"cat {path}", timeout=30)
        if res.exit_code == 0 and res.stdout:
            return res.stdout
        assert time.monotonic() < deadline, f"{path} never appeared"
        time.sleep(0.2)


def test_netns_narrowed_allowlist_stalls_open_connections(
    sandbox_backend, ensure_slirp4netns
):
    """A narrowed allowlist stops a connection opened under the list before
    from its next packet on, as set_egress_allowlist documents, rather than
    only refusing new connections."""
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(
            backend=sandbox_backend,
            image="python:3.10-slim",
            network="public",
            cidr_allowlist=["1.1.1.1"],
        )
    )
    try:
        backend.write_file(sb, "/tmp/held.py", _HELD_CONNECTION)
        backend.exec_command(
            sb, "nohup python3 /tmp/held.py >/dev/null 2>&1 &", timeout=30
        )
        assert _wait_for_file(backend, sb, "/tmp/connected") == "answered"
        backend.set_egress_allowlist(sb, [])
        backend.write_file(sb, "/tmp/go", "")
        assert _wait_for_file(backend, sb, "/tmp/result") == "stalled"
    finally:
        backend.delete_sandbox(sb)


def test_netns_unreachable_dns_resolver_fails_the_create(
    sandbox_backend, ensure_slirp4netns
):
    """A dns resolver the sandbox can't reach fails the create with the
    reason, rather than every lookup in the sandbox. Sandboxes have no IPv6
    route, so an IPv6 resolver stands in for a Service IP that the cluster's
    network translates and the egress filter then drops."""
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(
            backend=sandbox_backend,
            image="busybox:latest",
            shell="/bin/sh",
            network="public",
            dns=["1.1.1.1", "8.8.8.8"],
        )
    )
    backend.delete_sandbox(sb)

    before = _slirp4netns_pids()
    with pytest.raises(
        SandboxCreationError, match="2001:4860:4860::8888 .* Network is unreachable"
    ):
        backend.create_sandbox(
            SandboxConfig(
                backend=sandbox_backend,
                image="busybox:latest",
                shell="/bin/sh",
                network="public",
                dns=["1.1.1.1", "2001:4860:4860::8888"],
            )
        )
    assert backend._sandbox_metadata == {}
    assert _slirp4netns_pids() == before


def test_a_bad_node_default_resolver_fails_the_create_before_the_image_pull(
    sandbox_backend,
    monkeypatch,
):
    monkeypatch.setenv("RAY_SANDBOX_DEFAULT_DNS", "127.0.0.53")
    monkeypatch.setattr(shutil, "which", lambda name: f"/usr/bin/{name}")
    backend = make_backend(sandbox_backend, image_manager=_RecordingImageManager())
    # The recording image manager fails a pull with another error.
    with pytest.raises(SandboxCreationError, match="RAY_SANDBOX_DEFAULT_DNS"):
        backend.create_sandbox(
            SandboxConfig(
                backend=sandbox_backend, image="busybox:latest", network="public"
            )
        )
    # A sandbox with its own dns doesn't read the node's default.
    with pytest.raises(Exception, match="pull failed"):
        backend.create_sandbox(
            SandboxConfig(
                backend=sandbox_backend,
                image="busybox:latest",
                network="public",
                dns=["10.0.0.2"],
            )
        )


def _nft_ruleset(*nsenter_target: str) -> tuple:
    """``nft list ruleset`` here, or in the namespaces nsenter's args name."""
    enter = ["nsenter", "--preserve-credentials", *nsenter_target, "--"]
    proc = subprocess.run(
        (enter if nsenter_target else []) + ["nft", "list", "ruleset"],
        capture_output=True,
        text=True,
    )
    return proc.returncode, proc.stdout


def test_netns_egress_allowlist_update_refuses_a_reused_holder_pid(
    sandbox_backend,
    ensure_slirp4netns,
):
    """Once the namespace holder exits, its pid can name another process. An
    update must then be refused, leaving that process's ruleset alone, whether
    it shares the worker's namespaces (the pod's ruleset, for a root worker)
    or has its own, as another sandbox's holder does. The real holder still
    takes updates afterwards."""
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(
            backend=sandbox_backend,
            image="python:3.10-slim",
            network="public",
            cidr_allowlist=["1.1.1.1"],
        )
    )
    pidfile = Path(backend._sandbox_metadata[sb]["root_dir"]) / "netns.pid"
    holder = pidfile.read_text().strip()
    worker_peer = subprocess.Popen(["sleep", "300"])
    other_holder = subprocess.Popen(
        ["unshare", "--user", "--map-root-user", "--net"]
        + ["sh", "-c", "echo up; exec sleep 300"],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert other_holder.stdout.readline() == "up\n"
        rulesets = {
            "worker's namespaces": (worker_peer.pid, lambda: _nft_ruleset()),
            "own namespaces": (
                other_holder.pid,
                lambda: _nft_ruleset("-U", "-n", "-t", str(other_holder.pid)),
            ),
        }
        outcomes = {}
        for name, (pid, ruleset) in rulesets.items():
            before = ruleset()
            pidfile.write_text(f"{pid}\n")
            try:
                # Open egress, so a regression can't cut off the namespace it
                # lands in.
                backend.set_egress_allowlist(sb, list(ALLOW_ALL_CIDRS))
                refused = False
            except SandboxError as err:
                refused = "namespace holder" in str(err)
            outcomes[name] = {"refused": refused, "untouched": ruleset() == before}
        assert outcomes == {
            name: {"refused": True, "untouched": True} for name in rulesets
        }
        assert backend._sandbox_metadata[sb]["egress_allowlist"] == ["1.1.1.1/32"]
        assert "ip daddr 1.1.1.1 accept" in _nft_ruleset("-U", "-n", "-t", holder)[1]

        pidfile.write_text(f"{holder}\n")
        backend.set_egress_allowlist(sb, ["1.0.0.1"])
        assert "ip daddr 1.0.0.1 accept" in _nft_ruleset("-U", "-n", "-t", holder)[1]
        reach = backend.exec_command(sb, _probe("1.0.0.1", 443), timeout=60)
        assert reach.stdout.strip() == "open", reach.stderr
    finally:
        for process in (worker_peer, other_holder):
            process.kill()
            process.communicate()
        backend.delete_sandbox(sb)


def test_netns_teardown_reaps_slirp4netns(sandbox_backend, ensure_slirp4netns):
    """delete_sandbox ends the slirp4netns process tree and removes all state."""
    before = _slirp4netns_pids()
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(_public_config(sandbox_backend))
    meta = backend._sandbox_metadata[sb]
    assert meta["proc"].poll() is None
    assert _slirp4netns_pids() > before

    backend.delete_sandbox(sb)
    assert meta["proc"].poll() is not None
    assert _slirp4netns_pids() == before
    assert not os.path.exists(meta["root_dir"])
    assert sb not in backend._sandbox_metadata


def test_netns_teardown_leaves_no_zombies(sandbox_backend, ensure_slirp4netns):
    """The launch shell reaps the holder and slirp4netns. When it exec'd
    runsc, they outlived their parent and became zombies of the pod's init."""
    backend = make_backend(sandbox_backend)
    with subreaper():
        before = zombie_children()
        for _ in range(3):
            sb = backend.create_sandbox(_public_config(sandbox_backend))
            helpers = netns_helpers(backend._sandbox_metadata[sb]["root_dir"])
            assert sorted(helpers.values()) == ["sleep", "slirp4netns", "unshare"]
            backend.delete_sandbox(sb)
            assert all(proc_stat(pid) is None for pid in helpers), helpers
        left = {
            pid: comm
            for pid, comm in zombie_children().items()
            # A child of runsc's own that can outlive it when a sandbox is
            # killed, whatever the network mode. Linux cuts names to 15 bytes.
            if comm != "runsc-fd-parking"[:15]
        }
        assert left == before


def test_netns_launch_shell_death_stops_the_sandbox(
    sandbox_backend, ensure_slirp4netns
):
    """Ray kills a dead worker's child processes, which for a public sandbox
    is only the launch shell. Everything the shell started must die with it."""
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(_public_config(sandbox_backend))
    meta = backend._sandbox_metadata[sb]
    try:
        with subreaper():
            helpers = netns_helpers(meta["root_dir"])
            sandbox_pids = [
                int(entry.name)
                for entry in Path("/proc").iterdir()
                if entry.name.isdigit()
                and sb.encode() in cmdline(entry)
                and int(entry.name) != meta["proc"].pid
            ]
            assert sandbox_pids
            os.kill(meta["proc"].pid, signal.SIGKILL)
            meta["proc"].wait()
            deadline = time.monotonic() + 10
            alive = None
            while time.monotonic() < deadline:
                alive = {
                    pid
                    for pid in [*helpers, *sandbox_pids]
                    if (proc_stat(pid) or ("Z",))[0] != "Z"
                }
                if not alive:
                    break
                time.sleep(0.2)
            assert not alive, alive
    finally:
        backend.delete_sandbox(sb)


_UDP_CLIENT = r"""
import socket, struct, sys, time

name, sport, resolver = sys.argv[1], int(sys.argv[2]), sys.argv[3]
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("0.0.0.0", sport))
s.settimeout(0.5)


def query(qname):
    labels = b"".join(bytes([len(p)]) + p.encode() for p in qname.split("."))
    header = struct.pack("!HHHHHH", 0x1234, 0x0100, 1, 0, 0, 0)
    return header + labels + b"\x00" + struct.pack("!HH", 1, 1)


def qname_of(resp):
    off, parts = 12, []
    while resp[off]:
        n = resp[off]
        parts.append(resp[off + 1 : off + 1 + n].decode())
        off += 1 + n
    return ".".join(parts)


own = foreign = 0
deadline = time.time() + 8
i = 0
while time.time() < deadline:
    s.sendto(query(f"{name}{i}.example.com"), (resolver, 53))
    i += 1
    try:
        while True:
            data, _ = s.recvfrom(4096)
            if qname_of(data).startswith(name):
                own += 1
            else:
                foreign += 1
    except socket.timeout:
        pass
print(f"own={own} foreign={foreign}")
"""


def test_netns_udp_flows_do_not_cross(sandbox_backend, ensure_slirp4netns):
    """Two sandboxes sending UDP from the same source port to the same server
    must never receive each other's replies (pasta did: it preserved the
    source port on the host with SO_REUSEADDR, so the kernel handed one
    sandbox's replies to the other)."""
    backend = make_backend(sandbox_backend)
    cfg = SandboxConfig(
        backend=sandbox_backend, image="python:3.10-slim", network="public"
    )
    sandboxes = [backend.create_sandbox(cfg) for _ in range(2)]
    try:
        for sb in sandboxes:
            backend.write_file(sb, "/tmp/client.py", _UDP_CLIENT)
        names = ("aa", "bb")
        results = {}

        def run(sb, name):
            try:
                results[name] = backend.exec_command(
                    sb, f"python3 /tmp/client.py {name} 5000 8.8.8.8", timeout=60
                )
            except Exception as exc:  # surfaced in the main thread below
                results[name] = exc

        threads = [
            threading.Thread(target=run, args=(sb, name))
            for sb, name in zip(sandboxes, names)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert set(results) == set(names), results
        for name in names:
            res = results[name]
            if isinstance(res, Exception):
                raise res
            assert res.exit_code == 0, res.stderr
            counts = dict(kv.split("=") for kv in res.stdout.split())
            assert counts["foreign"] == "0", (name, res.stdout)
            assert int(counts["own"]) > 0, (name, res.stdout)
    finally:
        for sb in sandboxes:
            backend.delete_sandbox(sb)


def test_netns_create_failure_leaves_no_slirp4netns(
    sandbox_backend, ensure_slirp4netns
):
    """A failed create (bad image) leaves no slirp4netns process behind."""
    before = _slirp4netns_pids()
    backend = make_backend(sandbox_backend)
    with pytest.raises(SandboxCreationError):
        backend.create_sandbox(
            SandboxConfig(
                backend=sandbox_backend,
                image="nonexistent_invalid_image_12345:latest",
                network="public",
            )
        )
    assert _slirp4netns_pids() == before


def test_netns_unreadable_denylist_fails_the_create(
    sandbox_backend, ensure_slirp4netns, monkeypatch
):
    """A denylist that can't be read, such as one naming a host, never starts
    a public sandbox without it: the create fails, naming the entry, and
    leaves no bundle, process or image pin behind."""
    monkeypatch.setenv("RAY_SANDBOX_EGRESS_DENY", "apiserver.internal")
    backend = make_backend(sandbox_backend)
    pins = os.path.join(
        backend._image_manager.get_image_dir("busybox:latest"), ".users"
    )

    def left() -> tuple:
        users = set(os.listdir(pins)) if os.path.isdir(pins) else set()
        return _slirp4netns_pids(), bundles(sandbox_backend), users

    before = left()
    with pytest.raises(SandboxCreationError, match="apiserver.internal"):
        backend.create_sandbox(
            SandboxConfig(
                backend=sandbox_backend,
                image="busybox:latest",
                shell="/bin/sh",
                network="public",
            )
        )
    assert left() == before


def test_netns_owner_group_kill_stops_its_sandbox(sandbox_backend, ensure_slirp4netns):
    check_owner_death(sandbox_backend, "public", whole_group=True)


def test_netns_reclaim_stops_a_sandbox_whose_owner_died_alone(
    sandbox_backend, ensure_slirp4netns
):
    check_owner_death(sandbox_backend, "public", whole_group=False)


def test_netns_owner_interrupt_leaves_its_sandbox_running(
    sandbox_backend, ensure_slirp4netns
):
    check_owner_interrupt(sandbox_backend, "public")


def test_set_egress_allowlist_needs_a_public_sandbox(sandbox_backend):
    """Only a network="public" sandbox has an allowlist, and an entry that
    isn't an address is refused."""
    runtime = SandboxRuntime(backend=sandbox_backend)
    with pytest.raises(SandboxError):
        runtime.set_egress_allowlist("ray-sandbox-000000000000", ["10.0.0.0/8"])
    sid = runtime.create(
        backend=sandbox_backend, image="busybox:latest", shell="/bin/sh"
    )
    try:
        with pytest.raises(SandboxError, match="only network='public'"):
            runtime.set_egress_allowlist(sid, ["10.0.0.0/8"])
    finally:
        runtime.delete(sid)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
