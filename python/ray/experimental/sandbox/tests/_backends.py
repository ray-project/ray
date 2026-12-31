"""What the parity tests need to know about each backend's internals.

The parity tests run the same behavior tests on every backend. A few of them
look behind the API: which host processes run a sandbox, or running a command
in a sandbox from a process other than its owner. Each backend answers those
here, so the tests themselves stay backend-neutral.
"""

import contextlib
import ctypes
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import List, Optional, Set, Tuple

import pytest

from ray.experimental.sandbox.backend.base import BaseSandboxBackend
from ray.experimental.sandbox.backend.registry import resolve_backend_factory


def init_ray_for(name: str) -> None:
    """Start Ray on a node labeled, as an operator labels the nodes that can
    run the named backend's sandboxes, for sandbox.create() to schedule its
    actors onto (``registry.node_label_selector``)."""
    import ray
    from ray.experimental.sandbox.backend.registry import node_label_selector

    labels = node_label_selector(name)
    if ray.is_initialized():
        node_labels = ray.get_runtime_context().get_node_labels()
        if all(node_labels.get(key) == value for key, value in labels.items()):
            return
        ray.shutdown()
    ray.init(**({"labels": labels} if labels else {}))


def make_backend(name: str, **kwargs) -> BaseSandboxBackend:
    """A new backend instance of the named backend."""
    return resolve_backend_factory(name)(**kwargs)


def _cmdline(entry: Path) -> bytes:
    try:
        return (entry / "cmdline").read_bytes()
    except OSError:
        return b""


def sandbox_host_pids(sandbox_id: str) -> Set[int]:
    """PIDs of the host processes that run a sandbox.

    gVisor's runsc processes and a VM's cloud-hypervisor and virtiofsd all
    carry the sandbox's ID on their command lines (its bundle path).
    """
    return {
        int(entry.name)
        for entry in Path("/proc").iterdir()
        if entry.name.isdigit() and sandbox_id.encode() in _cmdline(entry)
    }


def _vm_backend(name: str) -> Optional[type]:
    """The named backend's class if it runs sandboxes as VMs, else None."""
    from ray.experimental.sandbox.backend.vm.backend import VmSandboxBackend

    cls = resolve_backend_factory(name)
    return cls if isinstance(cls, type) and issubclass(cls, VmSandboxBackend) else None


def exec_from_outside(
    name: str, sandbox_id: str, root_dir: str, command: List[str], timeout: float = 60
) -> Tuple[int, str]:
    """Run a command in a sandbox from a process other than its owner.

    Args:
        name: The sandbox's backend.
        sandbox_id: The sandbox.
        root_dir: The sandbox's bundle directory.
        command: The command's argv.
        timeout: Seconds to wait for it.

    Returns:
        Its exit status and stdout.
    """
    if name == "gvisor":
        from ray.experimental.sandbox.backend.gvisor import _runsc_args

        args = _runsc_args(
            rootless=True,
            ignore_cgroups=os.environ.get("RAY_SANDBOX_IGNORE_CGROUPS") == "1",
        )
        res = subprocess.run(
            [*args, "exec", sandbox_id, *command],
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return res.returncode, res.stdout
    vm_backend = _vm_backend(name)
    if vm_backend is not None:
        from ray.experimental.sandbox.backend.vm.agent import STDOUT
        from ray.experimental.sandbox.backend.vm.vmm import VmPaths

        agent = vm_backend.agent_class.connect(
            vm_backend.vmm.agent_transport(VmPaths(root_dir)),
            time.monotonic() + timeout,
        )
        try:
            exec_id = uuid.uuid4().hex
            agent.exec_process(
                "sandbox",
                exec_id,
                {
                    "args": command,
                    "env": [
                        "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
                    ],
                    "cwd": "/",
                    "user": {"uid": 0, "gid": 0},
                },
            )
            agent.close_stdin("sandbox", exec_id)
            out = []
            while True:
                data = agent.read("sandbox", exec_id, STDOUT)
                if not data:
                    break
                out.append(data)
            status = agent.wait_process("sandbox", exec_id)
            return status, b"".join(out).decode("utf-8", "replace")
        finally:
            agent.close()
    raise ValueError(f"Unknown backend {name!r}")


def bundles(name: str) -> Set[str]:
    """The sandbox bundles of the named backend on this node."""
    if name == "gvisor":
        from ray.experimental.sandbox.backend.gvisor import _RAY_SANDBOX_DIR as root
    elif _vm_backend(name) is not None:
        # Every VM backend's bundles share one directory.
        from ray.experimental.sandbox.backend.vm.backend import _VM_DIR as root
    else:
        raise ValueError(f"Unknown backend {name!r}")
    try:
        return {entry for entry in os.listdir(root) if entry.startswith("ray-sandbox-")}
    except FileNotFoundError:
        return set()


def owner_record(name: str, root_dir: str) -> dict:
    """The JSON a backend writes into a sandbox's owner file."""
    return json.loads(Path(root_dir, ".owner").read_text())


# --- Host processes -----------------------------------------------------------

_PR_SET_CHILD_SUBREAPER = 36


def proc_stat(pid) -> Optional[tuple]:
    """(state, ppid, comm) of a process, or None once it's fully gone."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return None
    comm = stat[stat.index("(") + 1 : stat.rindex(")")]
    state, ppid = stat[stat.rindex(")") + 2 :].split()[:2]
    return state, int(ppid), comm


def zombie_children() -> dict:
    """{pid: comm} of this process's zombie children."""
    zombies = {}
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit():
            info = proc_stat(entry.name)
            if info and info[0] == "Z" and info[1] == os.getpid():
                zombies[int(entry.name)] = info[2]
    return zombies


@contextlib.contextmanager
def subreaper():
    """Adopt orphaned descendants of this test process.

    A helper the backend fails to reap then shows up as this process's
    zombie. The context reaps them on exit.
    """
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(_PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        pytest.skip("prctl(PR_SET_CHILD_SUBREAPER) isn't available")
    try:
        yield
    finally:
        libc.prctl(_PR_SET_CHILD_SUBREAPER, 0, 0, 0, 0)
        for pid in zombie_children():
            os.waitpid(pid, os.WNOHANG)


def netns_helpers(root_dir: str) -> dict:
    """{pid: comm} of a public sandbox's namespace holder and slirp4netns."""
    nspid = int(Path(root_dir, "netns.pid").read_text())
    helpers = {nspid: "sleep", proc_stat(nspid)[1]: "unshare"}
    for entry in Path("/proc").iterdir():
        argv = _cmdline(entry).split(b"\0")
        if os.path.basename(argv[0]) == b"slirp4netns" and (
            f"/proc/{nspid}/ns/net".encode() in argv
        ):
            helpers[int(entry.name)] = "slirp4netns"
    return helpers


def running(pids) -> Set[int]:
    return {pid for pid in pids if (proc_stat(pid) or ("Z",))[0] != "Z"}


def wait_until_stopped(pids, timeout: float = 10) -> Set[int]:
    deadline = time.monotonic() + timeout
    while running(pids) and time.monotonic() < deadline:
        time.sleep(0.2)
    return running(pids)


# --- A sandbox owned by another process ---------------------------------------

# Creates a sandbox, prints what the test needs to find it, and waits.
_OWNER = r"""
import json, signal, sys, time
from ray.experimental.sandbox.backend.registry import resolve_backend_factory
from ray.experimental.sandbox.config import SandboxConfig

backend = resolve_backend_factory(sys.argv[1])()
sandbox_id = backend.create_sandbox(
    SandboxConfig(
        image="busybox:latest", shell="/bin/sh", network=sys.argv[2], backend=sys.argv[1]
    )
)
# Like a Jupyter kernel, the owner survives an interrupt.
signal.signal(signal.SIGINT, lambda *args: None)
print(json.dumps({"id": sandbox_id, "root_dir": backend.sandbox_dir(sandbox_id)}), flush=True)
time.sleep(600)
"""


def _sandbox_processes(sandbox: dict, network: str) -> Set[int]:
    pids = sandbox_host_pids(sandbox["id"])
    if network == "public":
        pids |= set(netns_helpers(sandbox["root_dir"]))
    return pids


def _start_owner(name: str, network: str) -> Tuple[subprocess.Popen, dict]:
    # A Ray worker leads its own process group.
    owner = subprocess.Popen(
        [sys.executable, "-c", _OWNER, name, network],
        stdout=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    sandbox = json.loads(owner.stdout.readline() or "null")
    assert sandbox, "the owner failed to create its sandbox"
    return owner, sandbox


def check_owner_death(name: str, network: str, whole_group: bool) -> None:
    """Kill the process that owns a sandbox, with its process group as the
    raylet does for a worker, or alone, as a driver can die. Either way the
    sandbox must stop, by then or once a reclaim runs, and the reclaim must
    delete its bundle and image pin."""
    backend = make_backend(name)
    with subreaper():
        owner, sandbox = _start_owner(name, network)
        try:
            pin = Path(
                backend._image_manager.get_image_dir("busybox:latest"),
                ".users",
                sandbox["id"],
            )
            assert pin.exists()
            pids = _sandbox_processes(sandbox, network)
            assert pids, "found no host processes for the sandbox"

            if whole_group:
                os.killpg(owner.pid, signal.SIGKILL)
                owner.wait()
                assert not wait_until_stopped(pids)
            else:
                owner.kill()
                owner.wait()
                time.sleep(2)
                assert running(pids) == pids
            assert sandbox["id"] in backend._reclaim_unowned_bundles()
            assert not wait_until_stopped(pids)
            assert not os.path.exists(sandbox["root_dir"])
            assert not pin.exists()
            assert not running(sandbox_host_pids(sandbox["id"]))
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(owner.pid, signal.SIGKILL)
            owner.wait()
            backend._reclaim_unowned_bundles()


def check_owner_interrupt(name: str, network: str) -> None:
    """A Ctrl-C in a driver's terminal, or a Jupyter kernel interrupt, sends
    SIGINT to the owner's whole process group, and the owner survives it. Its
    sandbox must keep running, network and all, and still stop when the group
    gets SIGTERM, which is what the raylet sends a dead worker's group first."""
    backend = make_backend(name)
    with subreaper():
        owner, sandbox = _start_owner(name, network)
        try:
            pids = _sandbox_processes(sandbox, network)
            os.killpg(owner.pid, signal.SIGINT)
            time.sleep(2)
            assert owner.poll() is None
            assert running(pids) == pids
            command = "echo Example"
            if network == "public":
                command = "wget -q -T 15 -O - http://example.com"
            status, stdout = exec_from_outside(
                name, sandbox["id"], sandbox["root_dir"], ["sh", "-c", command]
            )
            assert "Example" in stdout, (status, stdout)

            os.killpg(owner.pid, signal.SIGTERM)
            owner.wait()
            assert not wait_until_stopped(pids)
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(owner.pid, signal.SIGKILL)
            owner.wait()
            backend._reclaim_unowned_bundles()
