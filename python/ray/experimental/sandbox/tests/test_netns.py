"""Unit tests of the network="public" code that every backend shares
(``backend/netns.py``), and of what a VM adds to it. No sandbox starts.
"""

import os
import shutil
import subprocess
import sys
import threading
import types

import pytest

from ray.experimental.sandbox.backend import netns
from ray.experimental.sandbox.backend.cloud_hypervisor import (
    CloudHypervisorSandboxBackend,
)
from ray.experimental.sandbox.backend.gvisor import GVisorSandboxBackend
from ray.experimental.sandbox.backend.vm import backend as vm_backend, network
from ray.experimental.sandbox.config import SandboxConfig


@pytest.mark.parametrize("new_userns", [True, False])
def test_namespace_script_is_the_isolation_property(new_userns):
    """The whole text, since every part of it isolates the sandbox: the
    holder's namespaces, slirp4netns's flags, and a ruleset that's loaded
    after the TAP is up, or aborts the start."""
    script, enter = netns._namespace_script("/b", new_userns=new_userns)
    unshare, user, path = (
        ("--user --map-root-user ", "-U ", " --userns-path /proc/$NSPID/ns/user")
        if new_userns
        else ("", "", "")
    )
    assert enter == f"nsenter --preserve-credentials {user}-n -t $NSPID -- "
    assert script == (
        f"setpriv --pdeathsig KILL -- unshare {unshare}--net --fork --kill-child "
        "bash -c 'echo $$ > /b/netns.pid; exec sleep infinity' & HOLDER=$!; "
        "for i in $(seq 1 1000); do [ -s /b/netns.pid ] && break; "
        "kill -0 $HOLDER 2>/dev/null || break; sleep 0.01; done; "
        "NSPID=$(cat /b/netns.pid 2>/dev/null); "
        '[ -n "$NSPID" ] || { echo "netns holder failed to start" >&2; exit 1; }; '
        "setpriv --pdeathsig KILL -- slirp4netns --configure --cidr=198.18.0.0/24 "
        "--mtu=65520 --disable-host-loopback --disable-dns --enable-seccomp "
        f"--ready-fd=3 --netns-type=path /proc/$NSPID/ns/net tap0{path} "
        "3>/b/slirp4netns.ready & SLIRP=$!; "
        "for i in $(seq 1 1000); do [ -s /b/slirp4netns.ready ] && break; "
        "kill -0 $SLIRP 2>/dev/null || break; sleep 0.01; done; "
        "[ -s /b/slirp4netns.ready ] || "
        '{ echo "slirp4netns failed to start" >&2; exit 1; }; '
        f"{enter}nft -f /b/egress.nft || "
        '{ echo "egress ruleset install failed" >&2; exit 1; }; '
    )


def test_namespace_setup_runs_before_the_ruleset_and_aborts_the_start():
    script, enter = netns._namespace_script("/b", new_userns=True, setup="ip x && y")
    setup = (
        f"{enter}sh -c 'ip x && y' || "
        '{ echo "network namespace setup failed" >&2; exit 1; }; '
    )
    without, _ = netns._namespace_script("/b", new_userns=True)
    assert script.replace(setup, "") == without
    assert script.index("[ -s /b/slirp4netns.ready ] ||") < script.index(setup)
    assert script.index(setup) < script.index("nft -f /b/egress.nft")


# Makes /proc/sys read-only, as a pod that isn't privileged has it. Recursive,
# since a user namespace can't bind it without the mounts under it.
_READ_ONLY_PROC_SYS = (
    "mount --rbind /proc/sys /proc/sys && mount -o remount,ro,bind /proc/sys"
)


def _in_new_netns(script: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["unshare", "--user", "--map-root-user", "--net", "--mount", "sh", "-c"]
        + [script],
        capture_output=True,
        text=True,
        timeout=30,
    )


@pytest.mark.parametrize("inherited", ["0", "1"])
@pytest.mark.parametrize("read_only", [False, True])
def test_vm_forwarding_needs_no_writable_proc_sys_where_the_node_forwards(
    inherited, read_only
):
    """A pod that isn't privileged can't write /proc/sys, not even its own
    namespace's, but a namespace's interfaces start with the node's setting,
    which Kubernetes nodes have on. Where it's off and can't be turned on, the
    message says what to do."""
    # /proc/sys/net/ipv4/ip_forward sets the default that later interfaces
    # start with, as the node's own setting does in a new namespace.
    prepare = f"echo {inherited} > /proc/sys/net/ipv4/ip_forward"
    if read_only:
        prepare += f" && {_READ_ONLY_PROC_SYS}"
    prepare += " && ip tuntap add tap0 mode tap"
    probe = _in_new_netns(prepare) if shutil.which("ip") else None
    if probe is None or probe.returncode != 0:
        pytest.skip(f"can't prepare a network namespace here: {probe and probe.stderr}")
    result = _in_new_netns(
        f"{prepare} && {network.tap_setup()} && "
        "cat /proc/sys/net/ipv4/conf/tap0/forwarding "
        f"/proc/sys/net/ipv4/conf/{network.TAP}/forwarding"
    )
    if read_only and inherited == "0":
        assert result.returncode != 0
        assert "net.ipv4.ip_forward=1 on the node" in result.stderr
    else:
        assert result.returncode == 0, result.stderr
        assert result.stdout.split() == ["1", "1"]


def _stopped_gvisor(monkeypatch, meta, launch):
    """A gVisor backend, and the call that restores ``meta`` in place."""
    backend = GVisorSandboxBackend()

    def run_until_running(*args, **kwargs):
        launch()
        return types.SimpleNamespace(), None

    monkeypatch.setattr(backend, "_run_until_running", run_until_running)
    return backend, lambda: backend._restore_in_place(meta, "sb", None)


def _stopped_vm(monkeypatch, meta, launch):
    """A VM backend, and the call that restores ``meta`` in place."""
    backend = CloudHypervisorSandboxBackend()
    meta.update(
        agent=types.SimpleNamespace(close=lambda: None),
        rootfs=types.SimpleNamespace(fs_socket=None, wait_helper_exit=lambda: None),
        assets=None,
        cpus=[],
        egress_device=network.TAP,
    )

    def start(*args, **kwargs):
        launch()
        return types.SimpleNamespace(pid=0), None

    monkeypatch.setattr(vm_backend, "_stop_vmm", lambda proc, api: None)
    monkeypatch.setattr(vm_backend, "_record_vmm", lambda owner, pid: None)
    monkeypatch.setattr(vm_backend, "_drop_staged_snapshot", lambda staged: None)
    # Else it would ask the fake VM whether it still runs.
    monkeypatch.setattr(backend, "_get_metadata_or_raise", lambda sandbox_id: meta)
    monkeypatch.setattr(backend, "_stage_snapshot", lambda *args: "staged")
    monkeypatch.setattr(backend, "_launch", start)
    monkeypatch.setattr(backend, "_connect_restored", lambda *args: meta["agent"])
    return backend, lambda: backend._replace_vm(meta, None)


@pytest.mark.parametrize("stopped", [_stopped_gvisor, _stopped_vm])
def test_restore_in_place_renews_the_namespace_under_the_allowlist_in_force(
    tmp_path, monkeypatch, stopped
):
    """The new namespace gets a ruleset written afresh, from the allowlist in
    force and today's denylist. An allowlist update meanwhile waits, then
    changes the new namespace, rather than reporting success for a list that
    only the old one got."""
    old_ids, new_ids = [(1, 1), (1, 2)], [(1, 3), (1, 4)]
    meta = {
        "root_dir": str(tmp_path),
        "config": SandboxConfig(image="x", network="public", cidr_allowlist=[]),
        "egress_allowlist": ["10.1.0.0/16"],
        "egress_lock": threading.Lock(),
        "netns_ids": old_ids,
        "proc": None,
        "cgroup": None,
        "owner_file": None,
    }
    rules = tmp_path / "egress.nft"
    rules.write_text("stale")
    for name in ("netns.pid", "slirp4netns.ready"):
        (tmp_path / name).write_text("1")
    loaded, updates = [], []

    def nft(argv, **kwargs):
        loaded.append((entered[-1], rules.read_text()))
        return subprocess.CompletedProcess(argv, 0, b"", b"")

    entered = []

    def open_namespaces(root_dir, expected):
        entered.append(expected)
        return [os.open("/dev/null", os.O_RDONLY) for _ in range(2)]

    def launch():
        # The launch script would wait for these to be written again.
        assert not (tmp_path / "netns.pid").exists()
        assert not (tmp_path / "slirp4netns.ready").exists()
        text = rules.read_text()
        assert "10.1.0.0/16" in text and "192.0.2.0/24" in text
        update = threading.Thread(
            target=backend.set_egress_allowlist, args=("sb", ["10.2.0.0/16"])
        )
        update.start()
        updates.append(update)
        update.join(0.3)
        assert update.is_alive() and not entered
        assert rules.read_text() == text

    monkeypatch.setenv("RAY_SANDBOX_EGRESS_DENY", "192.0.2.0/24")
    monkeypatch.setattr(netns, "_open_holder_namespaces", open_namespaces)
    monkeypatch.setattr(netns, "_holder_namespace_ids", lambda root_dir: new_ids)
    backend, restore = stopped(monkeypatch, meta, launch)
    monkeypatch.setattr(netns.subprocess, "run", nft)
    backend._sandbox_metadata["sb"] = meta
    try:
        restore()
        updates[0].join(10)
    finally:
        backend._sandbox_metadata.pop("sb")
    [(ids, text)] = loaded
    assert ids == new_ids == meta["netns_ids"]
    assert "10.2.0.0/16" in text and "10.1.0.0/16" not in text
    assert meta["egress_allowlist"] == ["10.2.0.0/16"]


def test_a_failed_relaunch_keeps_refusing_allowlist_updates(tmp_path, monkeypatch):
    """The namespace of a sandbox that didn't come back isn't taken for its
    own, and the lock is free again."""
    backend = GVisorSandboxBackend()
    old_ids = [(1, 1), (1, 2)]
    meta = {
        "root_dir": str(tmp_path),
        "config": SandboxConfig(image="x", network="public"),
        "egress_allowlist": [],
        "egress_lock": threading.Lock(),
        "netns_ids": old_ids,
    }
    with pytest.raises(RuntimeError, match="launch"):
        with backend._renewed_namespace(meta):
            raise RuntimeError("launch")
    assert meta["netns_ids"] is old_ids
    assert not meta["egress_lock"].locked()


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
