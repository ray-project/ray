"""gVisor and VM sandboxes side by side on one node.

They share the node's image cache, cgroups, CPUs and clean-up, so these tests
run both kinds at once, in one process, as the actors of a node that serves
both do.
"""

import os
import signal
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.runtime import SandboxRuntime
from ray.experimental.sandbox.tests._backends import (
    _sandbox_processes,
    _start_owner,
    wait_until_stopped,
)
from ray.experimental.sandbox.tests.conftest import (
    SANDBOX_BACKENDS,
    sandbox_backend_unavailable,
)

IMAGE = "busybox:latest"


@pytest.fixture
def runtimes():
    """A runtime of each backend, all of which this machine must be able to
    run, and the sandboxes to delete when the test ends."""
    for name in SANDBOX_BACKENDS:
        reason = sandbox_backend_unavailable(name)
        if reason is not None:
            pytest.skip(f"{name}: {reason}")
    runtimes = {name: SandboxRuntime(backend=name) for name in SANDBOX_BACKENDS}
    created = []
    yield runtimes, created
    for name, sid in created:
        runtimes[name].delete(sid)


def _create(runtimes, created, name):
    sid = runtimes[name].create(IMAGE, shell="/bin/sh", timeout_seconds=120)
    created.append((name, sid))
    return sid


def _pin(runtime, sid) -> Path:
    return Path(runtime.image_manager.get_image_dir(IMAGE), ".users", sid)


def test_sandboxes_of_both_kinds_share_an_image(runtimes):
    """Two of each kind boot at once from one cached image. None sees
    another's files, and deleting one leaves the rest, and their pins on the
    image, as they were."""
    runtimes, created = runtimes
    names = list(runtimes) * 2
    with ThreadPoolExecutor(len(names)) as pool:
        sids = list(pool.map(lambda n: _create(runtimes, created, n), names))
    sandboxes = list(zip(names, sids))
    assert len(set(sids)) == len(sids)

    def use(sandbox):
        name, sid = sandbox
        runtimes[name].write_file(sid, "/root/who", sid.encode())
        result = runtimes[name].exec(sid, "cat /root/who; ls /root", timeout=60)
        return result.exit_code, result.stdout

    with ThreadPoolExecutor(len(names)) as pool:
        assert list(pool.map(use, sandboxes)) == [(0, f"{sid}who\n") for sid in sids]
    assert all(_pin(runtimes[name], sid).exists() for name, sid in sandboxes)

    for gone in range(len(sandboxes)):
        name, sid = sandboxes[gone]
        runtimes[name].delete(sid)
        assert not _pin(runtimes[name], sid).exists()
        for name, sid in sandboxes[gone + 1 :]:
            assert runtimes[name].read_file(sid, "/root/who") == sid.encode()
            assert _pin(runtimes[name], sid).exists()


@pytest.mark.parametrize("reclaimer", SANDBOX_BACKENDS)
def test_either_kind_cleans_up_after_owners_of_both(runtimes, reclaimer):
    """Owners of a sandbox of each kind die, and then only one kind is
    created on the node. Its pass removes both dead owners' sandboxes and
    leaves the live ones of both kinds."""
    runtimes, created = runtimes
    live = [(name, _create(runtimes, created, name)) for name in runtimes]
    owners = {}
    try:
        for name in runtimes:
            owners[name] = _start_owner(name, "none")
        dead = {}
        for name, (owner, sandbox) in owners.items():
            assert _pin(runtimes[name], sandbox["id"]).exists()
            dead[name] = _sandbox_processes(sandbox, "none")
            os.killpg(owner.pid, signal.SIGKILL)
            owner.wait()

        runtimes[reclaimer].backend._reclaim_in_background()
        for name, (_, sandbox) in owners.items():
            assert not wait_until_stopped(dead[name])
            assert not os.path.exists(sandbox["root_dir"])
            assert not _pin(runtimes[name], sandbox["id"]).exists()
        for name, sid in live:
            assert runtimes[name].get_status(sid) == SandboxStatus.RUNNING
            assert runtimes[name].exec(sid, "echo up", timeout=60).stdout == "up\n"
            assert _pin(runtimes[name], sid).exists()
    finally:
        for owner, _ in owners.values():
            if owner.poll() is None:
                os.killpg(owner.pid, signal.SIGKILL)
                owner.wait()


def test_a_kill_in_one_leaves_the_other(runtimes):
    """A command that times out in one kind is killed with its children,
    while a command in the other keeps running."""
    from ray.experimental.sandbox.exceptions import SandboxTimeoutError

    runtimes, created = runtimes
    sids = {name: _create(runtimes, created, name) for name in runtimes}
    for victim in runtimes:
        results = {}

        def run(name):
            results[name] = runtimes[name].exec(
                sids[name], "sleep 4; echo done", timeout=60
            )

        others = [
            threading.Thread(target=run, args=(name,))
            for name in runtimes
            if name != victim
        ]
        for thread in others:
            thread.start()
        with pytest.raises(SandboxTimeoutError):
            runtimes[victim].exec(sids[victim], "sleep 600", timeout=1)
        for thread in others:
            thread.join()
        assert [r.stdout for r in results.values()] == ["done\n"] * len(others)
        ps = runtimes[victim].exec(sids[victim], "ps", timeout=60)
        assert "sleep 600" not in ps.stdout


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
