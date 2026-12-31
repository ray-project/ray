"""Checkpoint and restore tests, run on every backend.

Each test takes the ``sandbox_backend`` fixture, so it runs once per backend in
``conftest.SANDBOX_BACKENDS``. gVisor checkpoints only with rootless=False,
which needs root, so its half skips elsewhere.
"""

import json
import os
import shutil
import stat
import sys
import tempfile
import time

import pytest

from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.exceptions import SandboxCreationError, SandboxError
from ray.experimental.sandbox.runtime import SandboxRuntime

# A process whose state lives only in its memory: a counter it prints to a
# file every 50 ms. After a restore it goes on from where it was, rather than
# starting over at 1.
# The count is replaced by a rename, so a read never finds the file emptied
# between the truncate and the write of a plain `echo > /tmp/count`.
_COUNTER = (
    "nohup sh -c 'i=0; while true; do i=$((i+1)); echo $i > /tmp/count.new "
    "&& mv /tmp/count.new /tmp/count; sleep 0.05; done' >/dev/null 2>&1 &"
)


@pytest.fixture
def checkpoint_backend(sandbox_backend):
    if sandbox_backend == "gvisor" and os.geteuid() != 0:
        pytest.skip("gvisor: checkpoints need rootless=False, which needs root")
    return sandbox_backend


def _count(runtime, sid) -> int:
    return int(runtime.exec(sid, "cat /tmp/count").stdout.strip() or 0)


def _create(runtime, backend, **kwargs):
    return runtime.create(
        backend=backend,
        image="busybox:latest",
        shell="/bin/sh",
        rootless=False,
        timeout_seconds=120,
        **kwargs,
    )


def test_restore_keeps_process_memory_and_files(checkpoint_backend, tmp_path):
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend, workdir="/work")
    runtime.write_file(sid, "/work/data.txt", "kept")
    runtime.exec(sid, _COUNTER)
    time.sleep(1)
    before = _count(runtime, sid)
    assert before > 5
    path = runtime.checkpoint(
        sid, checkpoint_path=str(tmp_path / "ckpt"), leave_running=False
    )
    # The source is gone: the checkpoint is all that's left of it.
    assert runtime.get_status(sid) == SandboxStatus.TERMINATED
    restored = runtime.restore(path, timeout_seconds=120)
    try:
        assert runtime.read_file(restored, "/work/data.txt") == b"kept"
        assert runtime.exec(restored, "pwd").stdout.strip() == "/work"
        first = _count(runtime, restored)
        # The counter goes on from its saved value, so its process came back
        # with its memory.
        assert first >= before
        time.sleep(0.5)
        assert _count(runtime, restored) > first
    finally:
        runtime.delete(restored)


def test_leave_running_keeps_the_source(checkpoint_backend, tmp_path):
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend)
    try:
        runtime.write_file(sid, "/tmp/before", "1")
        path = runtime.checkpoint(sid, checkpoint_path=str(tmp_path / "ckpt"))
        # The source runs on, and changes made after the checkpoint don't
        # reach a restored copy.
        assert runtime.exec(sid, "echo alive").stdout == "alive\n"
        runtime.write_file(sid, "/tmp/after", "2")
        restored = runtime.restore(path, timeout_seconds=120)
        try:
            assert runtime.read_file(restored, "/tmp/before") == b"1"
            assert runtime.exec(restored, "test -e /tmp/after").exit_code != 0
        finally:
            runtime.delete(restored)
    finally:
        runtime.delete(sid)


def test_restored_copies_draw_different_random_numbers(checkpoint_backend, tmp_path):
    """Two sandboxes restored from one checkpoint draw different random numbers
    from the kernel, not the ones a guest kernel saved with its memory hands
    out in both until it next reseeds."""
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend)
    # A guest kernel reseeds on a timer, every half its uptime early on: saved
    # 10 s after boot, the copies draw seconds before the next reseed.
    runtime.exec(
        sid, "while [ $(cut -d. -f1 /proc/uptime) -lt 10 ]; do sleep 0.1; done"
    )
    path = runtime.checkpoint(
        sid, checkpoint_path=str(tmp_path / "ckpt"), leave_running=False
    )
    # 64 reads on one CPU, each a step of that CPU's generator: copies of one
    # saved generator share most of their draws, whatever step each starts at.
    draw = "taskset 1 dd if=/dev/urandom bs=8 count=64 2>/dev/null | od -An -v -tx8"
    restored, draws = [], []
    try:
        for _ in range(2):
            restored.append(runtime.restore(path, timeout_seconds=120))
            draws.append(set(runtime.exec(restored[-1], draw).stdout.split()))
    finally:
        for copy in restored:
            runtime.delete(copy)
    assert len(draws[0]) == len(draws[1]) == 64
    assert not draws[0] & draws[1]


def test_checkpointing_a_paused_sandbox_keeps_it_paused(checkpoint_backend, tmp_path):
    """A sandbox paused when it's checkpointed stays paused, and the copy
    restored from it runs."""
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend)
    try:
        runtime.pause(sid)
        path = runtime.checkpoint(sid, checkpoint_path=str(tmp_path / "ckpt"))
        assert runtime.get_status(sid).value == "PAUSED"
        restored = runtime.restore(path, timeout_seconds=120)
        try:
            assert runtime.exec(restored, "echo ok").stdout == "ok\n"
        finally:
            runtime.delete(restored)
    finally:
        runtime.delete(sid)


def test_restore_refuses_changes_the_saved_state_depends_on(
    checkpoint_backend, tmp_path
):
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend, workdir="/work")
    path = runtime.checkpoint(
        sid, checkpoint_path=str(tmp_path / "ckpt"), leave_running=False
    )
    for override in ({"workdir": "/elsewhere"}, {"network": "public"}):
        with pytest.raises(SandboxError, match="Cannot restore with"):
            runtime.restore(path, timeout_seconds=120, **override)
    other = "gvisor" if checkpoint_backend == "cloud-hypervisor" else checkpoint_backend
    if other != checkpoint_backend:
        # A checkpoint restores only on the backend that took it.
        with pytest.raises(SandboxError, match="taken by the"):
            SandboxRuntime(backend=other).restore(path, timeout_seconds=120)
    restored = runtime.restore(path, timeout_seconds=120, workdir="/work/")
    runtime.delete(restored)


def _manifest(path) -> dict:
    with open(os.path.join(path, "manifest.json")) as f:
        return json.load(f)


def _edit_manifest(path, **changes) -> None:
    manifest = _manifest(path)
    manifest.update(changes)
    with open(os.path.join(path, "manifest.json"), "w") as f:
        json.dump(manifest, f)


def test_checkpoint_paths(checkpoint_backend, tmp_path):
    """Without a path, a checkpoint goes to a new directory named after the
    sandbox. One at the path of an earlier checkpoint replaces it, while a
    file, or a directory holding anything else, is refused, and the sandbox
    runs on."""
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend)
    try:
        default = str(runtime.checkpoint(sid))
        try:
            assert "/checkpoints/" in default and sid in os.path.basename(default)
            assert os.path.isfile(os.path.join(default, "manifest.json"))
        finally:
            shutil.rmtree(default, ignore_errors=True)

        path = tmp_path / "ckpt"
        runtime.checkpoint(sid, checkpoint_path=str(path))
        stale = path / "state" / "stale"
        stale.write_text("from the first checkpoint")
        runtime.write_file(sid, "/tmp/second", "2")
        runtime.checkpoint(sid, checkpoint_path=str(path))
        assert not stale.exists()
        restored = runtime.restore(str(path), timeout_seconds=120)
        try:
            assert runtime.read_file(restored, "/tmp/second") == b"2"
        finally:
            runtime.delete(restored)

        afile = tmp_path / "afile"
        afile.write_text("x")
        with pytest.raises(SandboxError, match="exists and is a file"):
            runtime.checkpoint(sid, checkpoint_path=str(afile))
        other = tmp_path / "other"
        other.mkdir()
        (other / "precious").write_text("x")
        with pytest.raises(SandboxError, match="doesn't hold a checkpoint"):
            runtime.checkpoint(sid, checkpoint_path=str(other))
        assert (other / "precious").read_text() == "x"
        assert runtime.exec(sid, "echo alive").stdout == "alive\n"
    finally:
        runtime.delete(sid)


def test_checkpoint_is_the_workers_alone(checkpoint_backend, tmp_path):
    """A checkpoint holds the sandbox's memory and environment, so only the
    worker's user can read its directory, manifest and saved state."""
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend, env={"SECRET": "s3cr3t"})
    try:
        path = str(runtime.checkpoint(sid, checkpoint_path=str(tmp_path / "ckpt")))
    finally:
        runtime.delete(sid)
    for name in (".", "manifest.json", "state"):
        mode = stat.S_IMODE(os.stat(os.path.join(path, name)).st_mode)
        assert mode & 0o077 == 0, (name, oct(mode))
    for root, dirs, files in os.walk(os.path.join(path, "state")):
        for name in dirs + files:
            mode = stat.S_IMODE(os.lstat(os.path.join(root, name)).st_mode)
            assert mode & 0o077 == 0, (name, oct(mode))


def _add_env(spec):
    spec["process"]["env"].append("FROM_TRANSFORM=1")
    return spec


def test_restore_overrides_and_spec_transform(checkpoint_backend, tmp_path):
    """A restore keeps the workdir as the cwd, takes env overrides for new
    commands, and needs the source's _oci_spec_transform_fn again, which it
    applies."""
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(
        runtime,
        checkpoint_backend,
        workdir="/work",
        env={"KEPT": "1", "CHANGED": "old"},
        _oci_spec_transform_fn=_add_env,
    )
    path = runtime.checkpoint(
        sid, checkpoint_path=str(tmp_path / "ckpt"), leave_running=False
    )
    with pytest.raises(SandboxError, match="_oci_spec_transform_fn"):
        runtime.restore(path, timeout_seconds=120)
    restored = runtime.restore(
        path,
        timeout_seconds=120,
        env={"KEPT": "1", "CHANGED": "new"},
        _oci_spec_transform_fn=_add_env,
    )
    try:
        result = runtime.exec(restored, "pwd; echo $KEPT $CHANGED $FROM_TRANSFORM")
        assert result.stdout.split("\n")[:2] == ["/work", "1 new 1"], result.stderr
    finally:
        runtime.delete(restored)


def test_compressed_checkpoint(checkpoint_backend, tmp_path):
    """A compressed checkpoint restores with its processes' memory, though
    not in the background; an unknown compression is refused."""
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend)
    try:
        with pytest.raises(ValueError, match="Unsupported checkpoint compression"):
            runtime.checkpoint(
                sid, checkpoint_path=str(tmp_path / "bad"), compression="zstd"
            )
        runtime.exec(sid, _COUNTER)
        time.sleep(1)
        before = _count(runtime, sid)
        path = runtime.checkpoint(
            sid,
            checkpoint_path=str(tmp_path / "ckpt"),
            leave_running=False,
            compression="flate-best-speed",
        )
    finally:
        runtime.delete(sid)
    assert _manifest(str(path))["compression"] == "flate-best-speed"
    with pytest.raises(SandboxError, match="compressed"):
        runtime.restore(path, timeout_seconds=120, background=True)
    restored = runtime.restore(path, timeout_seconds=120)
    try:
        assert _count(runtime, restored) >= before
    finally:
        runtime.delete(restored)


def _connects(runtime, sid, host: str) -> bool:
    """Whether the sandbox can open a TCP connection to ``host``'s port 80."""
    probe = f"nc -w 5 {host} 80 </dev/null"
    return runtime.exec(sid, probe, timeout=30).exit_code == 0


def test_restore_keeps_the_egress_allowlist_in_force(
    checkpoint_backend, ensure_slirp4netns, tmp_path
):
    """An allowlist changed after creation is the one that a restored copy
    runs under, and the sandbox itself after its checkpoint, which may have
    restored it in place. Both have a working network, whose allowlist can
    still change."""
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend, network="public")
    try:
        runtime.set_egress_allowlist(sid, ["1.1.1.1/32"])
        path = runtime.checkpoint(sid, checkpoint_path=str(tmp_path / "ckpt"))
        assert _connects(runtime, sid, "1.1.1.1")
        assert not _connects(runtime, sid, "1.0.0.1")
        runtime.set_egress_allowlist(sid, ["1.0.0.1/32"])
        assert _connects(runtime, sid, "1.0.0.1")
        assert not _connects(runtime, sid, "1.1.1.1")
    finally:
        runtime.delete(sid)
    assert _manifest(str(path))["config"]["cidr_allowlist"] == ["1.1.1.1/32"]
    restored = runtime.restore(path, timeout_seconds=120)
    try:
        meta = runtime.backend._sandbox_metadata[restored]
        assert meta["egress_allowlist"] == ["1.1.1.1/32"]
        assert _connects(runtime, restored, "1.1.1.1")
        assert not _connects(runtime, restored, "1.0.0.1")
        runtime.set_egress_allowlist(restored, [])
        assert not _connects(runtime, restored, "1.1.1.1")
    finally:
        runtime.delete(restored)


def test_restore_takes_new_dns_and_keeps_hosts(
    checkpoint_backend, ensure_slirp4netns, tmp_path
):
    """A restore with other resolvers gets a resolv.conf of them, as its
    egress filter expects, and keeps the /etc/hosts the sandbox wrote."""
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend, network="public", dns=["1.1.1.1"])
    try:
        runtime.exec(sid, "echo '10.9.8.7 saved.example' >> /etc/hosts")
        path = runtime.checkpoint(sid, checkpoint_path=str(tmp_path / "ckpt"))
    finally:
        runtime.delete(sid)
    restored = runtime.restore(path, timeout_seconds=120, dns=["8.8.8.8"])
    try:
        result = runtime.exec(restored, "cat /etc/resolv.conf /etc/hosts")
        assert "nameserver 8.8.8.8" in result.stdout, result.stdout
        assert "1.1.1.1" not in result.stdout, result.stdout
        assert "saved.example" in result.stdout, result.stdout
    finally:
        runtime.delete(restored)


def test_restore_refuses_another_build_or_node(
    checkpoint_backend, tmp_path, monkeypatch
):
    """A checkpoint restores only on the node that took it, onto the build of
    the image it was taken with."""
    runtime = SandboxRuntime(backend=checkpoint_backend)
    sid = _create(runtime, checkpoint_backend)
    path = str(
        runtime.checkpoint(
            sid, checkpoint_path=str(tmp_path / "ckpt"), leave_running=False
        )
    )
    saved = _manifest(path)
    _edit_manifest(path, image_fingerprint="0" * 64)
    with pytest.raises(SandboxCreationError, match="differs from the one"):
        runtime.restore(path, timeout_seconds=120)
    _edit_manifest(path, image_fingerprint=saved["image_fingerprint"], node_id="node-A")
    # The module the backend's restore is defined in, which may be a base
    # class's, as every VM backend's is.
    backend_module = sys.modules[type(runtime.backend).restore_sandbox.__module__]
    monkeypatch.setattr(backend_module, "get_current_node_id", lambda: "node-B")
    with pytest.raises(SandboxError, match="Checkpoints are node-local"):
        runtime.restore(path, timeout_seconds=120)


@pytest.mark.parametrize("storage", ["same filesystem", "another filesystem"])
def test_remote_checkpoint_restores_on_another_node(
    checkpoint_backend, tmp_path, monkeypatch, storage
):
    """A checkpoint taken with remote=True restores on another node than the
    one that took it, with its process memory and files. A VM's goes on
    another filesystem than its bundle's, as network storage would be,
    through a copy next to its bundle."""
    root = str(tmp_path)
    if storage == "another filesystem":
        if (
            not os.path.isdir("/dev/shm")
            or os.stat("/dev/shm").st_dev == os.stat(root).st_dev
        ):
            pytest.skip("needs /dev/shm on another filesystem than the tests'")
        root = tempfile.mkdtemp(dir="/dev/shm")
    try:
        runtime = SandboxRuntime(backend=checkpoint_backend)
        sid = _create(runtime, checkpoint_backend)
        runtime.write_file(sid, "/tmp/data.txt", "kept")
        runtime.exec(sid, _COUNTER)
        time.sleep(1)
        before = _count(runtime, sid)
        path = runtime.checkpoint(
            sid,
            checkpoint_path=os.path.join(root, "ckpt"),
            leave_running=False,
            remote=True,
        )
        assert path.remote and _manifest(path)["remote"] is True
        backend_module = sys.modules[type(runtime.backend).restore_sandbox.__module__]
        monkeypatch.setattr(backend_module, "get_current_node_id", lambda: "node-B")
        restored = runtime.restore(path, timeout_seconds=120)
        try:
            assert runtime.read_file(restored, "/tmp/data.txt") == b"kept"
            assert _count(runtime, restored) >= before
        finally:
            runtime.delete(restored)
    finally:
        if root != str(tmp_path):
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
