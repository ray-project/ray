"""The boxd sandbox backend against real boxd machines.

Skipped unless ``RAY_BOXD_E2E=1``, the ``boxd`` package is installed, and
``BOXD_API_KEY`` (or ``RAY_BOXD_API_KEY_FILE``) holds an API key. The other
``RAY_BOXD_*`` settings apply as documented, such as ``RAY_BOXD_REGION``
and ``RAY_BOXD_LABELS``. Each test deletes the sandboxes and checkpoints it
creates. Run it with::

    RAY_BOXD_E2E=1 BOXD_API_KEY=... TEST_SANDBOX=1 \\
        python -m pytest -v python/ray/experimental/sandbox/tests/test_boxd_backend_live.py
"""

import hashlib
import os
import sys
import time

import pytest

import ray
from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.runtime import SandboxRuntime

pytestmark = [
    pytest.mark.skipif(
        os.environ.get("RAY_BOXD_E2E") != "1",
        reason="boxd live tests run only with RAY_BOXD_E2E=1",
    ),
]

IMAGE = os.environ.get("RAY_BOXD_E2E_IMAGE", "python:3.12-slim")


def _timed(label, fn, *args, **kwargs):
    t0 = time.monotonic()
    out = fn(*args, **kwargs)
    print(f"[timing] {label}: {time.monotonic() - t0:.2f}s", flush=True)
    return out


@pytest.fixture
def rt():
    pytest.importorskip("boxd")
    runtime = SandboxRuntime(backend="boxd")
    created = []
    real_create, real_restore = runtime.create, runtime.restore

    def create(*args, **kwargs):
        sid = real_create(*args, **kwargs)
        print(f"[machine] created {sid}", flush=True)
        created.append(sid)
        return sid

    def restore(*args, **kwargs):
        sid = real_restore(*args, **kwargs)
        print(f"[machine] restored {sid}", flush=True)
        created.append(sid)
        return sid

    runtime.create, runtime.restore = create, restore
    yield runtime
    for sid in created:
        runtime.delete(sid)


def test_live_commands_and_files(rt):
    sid = _timed(
        "create (machine ready, image pulled, container up)",
        rt.create,
        image=IMAGE,
        cpu=1,
        memory="1Gi",
        env={"GREETING": "hello"},
        workdir="/work",
        timeout_seconds=120,
    )
    assert rt.get_status(sid) == SandboxStatus.RUNNING

    r = _timed("first exec", rt.exec, sid, "echo $GREETING; pwd; echo err >&2; exit 3")
    assert (r.exit_code, r.stdout, r.stderr) == (3, "hello\n/work\n", "err\n")
    r = rt.exec(sid, ["sh", "-c", "echo $X"], env={"X": "per-call"}, cwd="/tmp")
    assert r.stdout == "per-call\n"
    r = rt.exec(sid, "echo a; echo b >&2; echo c", combine_output=True)
    assert r.output == b"a\nb\nc\n"
    r = rt.exec(sid, "printf '\\x80\\xff'", combine_output=True)
    assert r.output == b"\x80\xff"
    assert rt.exec(sid, "id -u", user="1000").stdout == "1000\n"
    # The image's own environment applies, as on gVisor.
    assert rt.exec(sid, "echo $PYTHON_VERSION").stdout.strip()

    data = os.urandom(5 * 1024 * 1024)
    _timed("write 5 MiB", rt.write_file, sid, "/tmp/blob.bin", data)
    back = _timed("read 5 MiB", rt.read_file, sid, "/tmp/blob.bin")
    assert hashlib.sha256(back).digest() == hashlib.sha256(data).digest()
    rt.write_file(sid, "notes.txt", "a")
    rt.write_file(sid, "notes.txt", "b", append=True)
    assert rt.read_file(sid, "/work/notes.txt") == b"ab"
    with pytest.raises(SandboxError):
        rt.read_file(sid, "/no/such/file")

    # A process started by one command keeps running for the next.
    rt.exec(
        sid,
        "nohup sh -c 'while true; do date +%s%N > /tmp/tick; sleep 0.2; done' >/dev/null 2>&1 &",
    )
    time.sleep(1)
    first = rt.read_file(sid, "/tmp/tick")
    time.sleep(1)
    assert rt.read_file(sid, "/tmp/tick") != first

    t0 = time.monotonic()
    with pytest.raises(SandboxTimeoutError):
        rt.exec(sid, "sleep 300 & sleep 301; echo never", timeout=2)
    assert time.monotonic() - t0 < 20
    # The timed-out command and its children are gone.
    ps = rt.exec(
        sid, "grep -l 'sleep 30[0-1]' /proc/[0-9]*/cmdline 2>/dev/null | wc -l"
    )
    assert ps.stdout.strip() == "0"
    assert rt.get_termination_reason(sid) is None


def test_live_memory_limit(rt):
    sid = rt.create(image=IMAGE, cpu=1, memory="256Mi", timeout_seconds=120)
    r = rt.exec(
        sid, ["python3", "-c", "b = bytearray(600 * 1024 * 1024); print(len(b))"]
    )
    assert r.exit_code == 137  # killed by the memory limit


def test_live_pause_resume(rt):
    sid = rt.create(image=IMAGE, timeout_seconds=120)
    rt.exec(
        sid,
        "nohup sh -c 'i=0; while true; do i=$((i+1)); echo $i > /tmp/n; sleep 0.1; done' >/dev/null 2>&1 &",
    )
    time.sleep(1)
    _timed("pause", rt.pause, sid)
    assert rt.get_status(sid) == SandboxStatus.PAUSED
    time.sleep(2)
    _timed("resume", rt.resume, sid)
    assert rt.get_status(sid) == SandboxStatus.RUNNING
    first = int(rt.read_file(sid, "/tmp/n"))
    time.sleep(1)
    assert int(rt.read_file(sid, "/tmp/n")) > first


def test_live_checkpoint_restore(rt, tmp_path):
    sid = rt.create(image=IMAGE, env={"A": "1"}, timeout_seconds=120)
    rt.exec(
        sid,
        "echo before > /state; nohup sh -c 'i=0; while true; do i=$((i+1)); echo $i > /tmp/n; sleep 0.1; done' >/dev/null 2>&1 &",
    )
    time.sleep(1)
    handle = _timed("checkpoint (handle)", rt.checkpoint, sid)
    assert str(handle).startswith("boxd://")
    rt.exec(sid, "echo after > /state")

    copy = _timed("restore", rt.restore, handle)
    assert rt.read_file(copy, "/state") == b"before\n"
    assert rt.exec(copy, "echo $A").stdout == "1\n"
    # The counter process came back with the memory, and keeps counting.
    first = int(rt.read_file(copy, "/tmp/n"))
    time.sleep(1)
    assert int(rt.read_file(copy, "/tmp/n")) > first
    assert rt.read_file(sid, "/state") == b"after\n"

    path = str(tmp_path / "ck")
    rt.checkpoint(sid, path, leave_running=False)
    assert rt.get_status(sid) == SandboxStatus.TERMINATED
    copy2 = rt.restore(path, env={"B": "2"})
    assert rt.exec(copy2, "cat /state; echo $A$B").stdout == "after\n12\n"

    rt.delete_checkpoint(handle)
    rt.delete_checkpoint(path)
    with pytest.raises(SandboxError):
        rt.restore(handle)


def test_live_network(rt):
    probe = [
        "python3",
        "-c",
        "import socket,sys\n"
        "s=socket.socket(); s.settimeout(5)\n"
        "try:\n s.connect((sys.argv[1], int(sys.argv[2]))); print('open')\n"
        "except OSError as e: print('closed', e)",
    ]
    none = rt.create(image=IMAGE, timeout_seconds=120)
    assert rt.exec(none, probe + ["1.1.1.1", "443"]).stdout.startswith("closed")

    pub = rt.create(image=IMAGE, network="public", timeout_seconds=120)
    assert rt.exec(pub, probe + ["1.1.1.1", "443"]).stdout == "open\n"
    assert rt.exec(pub, probe + ["example.com", "443"]).stdout == "open\n"
    # The denylist holds whatever the list says.
    assert rt.exec(pub, probe + ["169.254.169.254", "80"]).stdout.startswith("closed")
    rt.set_egress_allowlist(pub, ["1.1.1.1/32:443"])
    assert rt.exec(pub, probe + ["1.1.1.1", "443"]).stdout == "open\n"
    assert rt.exec(pub, probe + ["8.8.4.4", "443"]).stdout.startswith("closed")


def test_live_wrong_api_key(monkeypatch):
    pytest.importorskip("boxd")
    monkeypatch.setenv("BOXD_API_KEY", "not-a-valid-key")
    monkeypatch.delenv("RAY_BOXD_API_KEY_FILE", raising=False)
    rt = SandboxRuntime(backend="boxd")
    with pytest.raises(SandboxCreationError, match="BOXD_API_KEY"):
        rt.create(image=IMAGE)


def test_live_sandbox_actor_flow(monkeypatch):
    """The Sandbox actor API end to end, as test_sandbox.py runs it on gVisor."""
    pytest.importorskip("boxd")
    from ray.experimental import sandbox

    monkeypatch.setenv("RAY_SANDBOX_BACKEND", "boxd")
    ray.init(ignore_reinit_error=True, num_cpus=4)
    try:
        actor = sandbox.create(image=IMAGE, cpu=1, memory="512Mi", timeout_seconds=120)
        sid = ray.get(actor.get_instance_id.remote())
        print(f"[machine] created {sid}", flush=True)
        res = ray.get(actor.exec.remote("python3 -c 'print(6*7)'"))
        assert (res.exit_code, res.stdout) == (0, "42\n")
        ray.get(actor.write_file.remote("/tmp/actor.txt", "actor content"))
        assert ray.get(actor.read_file.remote("/tmp/actor.txt")) == b"actor content"
        assert ray.get(actor.get_status.remote()) == SandboxStatus.RUNNING
        ray.get(actor.pause.remote())
        assert ray.get(actor.get_status.remote()) == SandboxStatus.PAUSED
        ray.get(actor.resume.remote())
        ck = ray.get(actor.checkpoint.remote())
        restored = sandbox.restore(ck, timeout_seconds=120)
        rid = ray.get(restored.get_instance_id.remote())
        print(f"[machine] restored {rid}", flush=True)
        assert ray.get(restored.read_file.remote("/tmp/actor.txt")) == b"actor content"
        ray.get(restored.delete.remote())
        ray.get(actor.delete.remote())
        SandboxRuntime(backend="boxd").delete_checkpoint(ck)
    finally:
        ray.shutdown()


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
