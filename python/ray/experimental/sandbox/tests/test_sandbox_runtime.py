"""SandboxRuntime-layer tests with fake manager/backend (no runsc needed).

These pin that ``create()`` arguments actually reach the backend's
``SandboxConfig`` — the layer where a declared-but-unforwarded field once
shipped behind a green suite.
"""

import asyncio
import concurrent.futures
import dataclasses
import json
import os
import subprocess
import sys
import threading
import time
import tracemalloc
import warnings
from typing import List
from unittest.mock import Mock

import pytest

from ray.experimental.sandbox._internal.image_utils import image_cache_name
from ray.experimental.sandbox.backend import gvisor
from ray.experimental.sandbox.backend.base import ExecResult, SandboxStatus
from ray.experimental.sandbox.config import SandboxConfig
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxFileTooLargeError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.runtime import SandboxRuntime
from ray.util.annotations import RayDeprecationWarning


class _FakeImageManager:
    def pull_image(self, image, timeout_seconds=120.0):
        return f"/tmp/fake-images/{image}"


class _FakeBackend:
    def __init__(self):
        self.configs = []
        self.deleted = []

    def create_sandbox(self, config):
        self.configs.append(config)
        return "ray-sandbox-fake0001"

    def delete_sandbox(self, sandbox_id):
        self.deleted.append(sandbox_id)

    def exec_command(
        self,
        sandbox_id,
        command,
        timeout=None,
        cwd=None,
        env=None,
        shell=None,
        user=None,
        combine_output=False,
        max_output_bytes=None,
    ):
        self.exec_options = {
            "timeout": timeout,
            "cwd": cwd,
            "env": env,
            "shell": shell,
            "user": user,
            "combine_output": combine_output,
            "max_output_bytes": max_output_bytes,
        }
        return ExecResult(
            exit_code=0,
            stdout="",
            stderr="",
            duration_seconds=0.0,
            output=b"\xff" if combine_output else None,
        )

    def write_file(self, sandbox_id, path, content):
        pass

    def read_file(self, sandbox_id, path, max_bytes=None):
        self.read_max_bytes = max_bytes
        return b""

    def get_status(self, sandbox_id):
        return SandboxStatus.RUNNING

    def checkpoint_sandbox(
        self,
        sandbox_id: str,
        checkpoint_path=None,
        leave_running: bool = True,
        **kwargs,
    ):
        path = checkpoint_path or f"/tmp/checkpoints/{sandbox_id}"
        self.checkpoints.append(
            {
                "sandbox_id": sandbox_id,
                "checkpoint_path": path,
                "leave_running": leave_running,
                "kwargs": kwargs,
            }
        )
        return {
            "checkpoint_path": path,
            "sandbox_id": sandbox_id,
            "leave_running": leave_running,
        }

    def restore_sandbox(self, checkpoint_path: str, **kwargs):
        new_id = f"ray-sandbox-restored-{len(self.restores) + 1}"
        self.restores.append(
            {"checkpoint_path": checkpoint_path, "new_id": new_id, "kwargs": kwargs}
        )
        return new_id

    def pause_sandbox(self, sandbox_id: str, timeout_seconds=None):
        self.paused.append(sandbox_id)

    def resume_sandbox(self, sandbox_id: str, timeout_seconds=None):
        self.resumed.append(sandbox_id)


def _fake_runtime():
    runtime = SandboxRuntime()
    runtime._image_manager = _FakeImageManager()
    backend = _FakeBackend()
    backend.checkpoints = []
    backend.restores = []
    backend.paused = []
    backend.resumed = []
    runtime._backend = backend
    return runtime


def test_create_forwards_config_fields_to_backend():
    runtime = _fake_runtime()
    runtime.create(
        image="fake:latest",
        cpu=2.0,
        memory="1Gi",
        env={"A": "1"},
        workdir="/app",
        network="host",
        dns=["10.0.0.2"],
        capabilities=["CAP_CHOWN"],
        rootless=True,
        shell="/bin/bash",
        oom_score_adj=0,
    )
    (config,) = runtime._backend.configs
    assert config.image == "fake:latest"
    assert config.cpu == 2.0
    assert config.env == {"A": "1"}
    assert config.workdir == "/app"
    assert config.network == "host"
    assert config.dns == ["10.0.0.2"]
    assert config.capabilities == ["CAP_CHOWN"]
    assert config.rootless is True
    assert config.shell == "/bin/bash"
    assert config.oom_score_adj == 0


def test_create_ignores_readonly_false():
    """Callers written for the removed readonly option still pass
    readonly=False. It warns and changes nothing: every sandbox is writable."""
    runtime = _fake_runtime()
    with pytest.warns(RayDeprecationWarning, match="'readonly' option was removed"):
        runtime.create(image="fake:latest", readonly=False)
    (config,) = runtime._backend.configs
    assert not hasattr(config, "readonly")

    # Other unknown options still fail.
    with pytest.raises(TypeError, match="writable"):
        runtime.create(image="fake:latest", writable=True)


def test_create_ignores_readonly_none():
    """A wrapper that forwards its own unset readonly passes None. That
    isn't a use of the option, so it doesn't warn."""
    runtime = _fake_runtime()
    with warnings.catch_warnings():
        warnings.simplefilter("error", RayDeprecationWarning)
        runtime.create(image="fake:latest", readonly=None)
    (config,) = runtime._backend.configs
    assert not hasattr(config, "readonly")


def test_create_refuses_readonly_true():
    """readonly=True asked for a root filesystem the sandbox can't write.
    No sandbox has one now, so the call fails instead of starting a writable
    sandbox."""
    runtime = _fake_runtime()
    with pytest.raises(ValueError, match="readonly=True is no longer supported"):
        runtime.create(image="fake:latest", readonly=True)
    assert runtime._backend.configs == []


def test_restore_handles_the_removed_readonly_option():
    runtime = _fake_runtime()
    runtime._backend.restore_sandbox = Mock(return_value="restored-1")
    with pytest.raises(ValueError, match="readonly=True is no longer supported"):
        runtime.restore("/ckpt", readonly=True)
    runtime._backend.restore_sandbox.assert_not_called()

    with pytest.warns(RayDeprecationWarning, match="'readonly' option was removed"):
        assert runtime.restore("/ckpt", readonly=False) == "restored-1"
    assert "readonly" not in runtime._backend.restore_sandbox.call_args.kwargs


def _fake_running_backend(tmp_path):
    from ray.experimental.sandbox.backend.gvisor import GVisorSandboxBackend
    from ray.experimental.sandbox.config import SandboxConfig

    backend = GVisorSandboxBackend(image_manager=_FakeImageManager())
    backend._sandbox_metadata["sandbox"] = {
        "config": SandboxConfig(image="fake:latest"),
        "root_dir": str(tmp_path),
        "cwd": "/",
        "status": SandboxStatus.RUNNING,
    }
    return backend


@pytest.mark.parametrize("combine_output", [False, True])
def test_gvisor_exec_binary_output(tmp_path, monkeypatch, combine_output: bool) -> None:
    backend = _fake_running_backend(tmp_path)
    popen = subprocess.Popen
    commands = []
    command = [
        sys.executable,
        "-c",
        "import os; os.write(1, b'out\\x00\\xff'); "
        "os.write(2, b'err\\xfe'); os.write(1, b'end'); os._exit(7)",
    ]

    def local_popen(args, **kwargs):
        sandbox_command = args[args.index("sandbox") + 1 :]
        commands.append(sandbox_command)
        return popen(sandbox_command, **kwargs)

    monkeypatch.setattr(subprocess, "Popen", local_popen)
    result = backend.exec_command("sandbox", command, combine_output=combine_output)
    assert commands == [command]
    assert result.exit_code == 7
    if combine_output:
        assert result.output == b"out\x00\xfferr\xfeend"
        assert result.stdout == result.stderr == ""
    else:
        assert result.output is None
        assert result.stdout == "out\x00\ufffdend"
        assert result.stderr == "err\ufffd"


@pytest.mark.parametrize("combine_output", [False, True])
@pytest.mark.parametrize("asynchronous", [False, True])
def test_runtime_exec_forwards_combine_output(
    combine_output: bool, asynchronous: bool
) -> None:
    runtime = _fake_runtime()
    instance_id = runtime.create(image="fake:latest")
    if asynchronous:
        result = asyncio.run(
            runtime.exec_async(instance_id, ["true"], combine_output=combine_output)
        )
    else:
        result = runtime.exec(instance_id, ["true"], combine_output=combine_output)
    assert runtime._backend.exec_options["combine_output"] is combine_output
    assert result.output == (b"\xff" if combine_output else None)


@pytest.mark.parametrize("asynchronous", [False, True])
def test_runtime_forwards_output_and_read_limits(asynchronous: bool) -> None:
    runtime = _fake_runtime()
    instance_id = runtime.create(image="fake:latest")
    if asynchronous:
        asyncio.run(runtime.exec_async(instance_id, ["true"], max_output_bytes=5))
    else:
        runtime.exec(instance_id, ["true"], max_output_bytes=5)
    assert runtime._backend.exec_options["max_output_bytes"] == 5
    runtime.read_file(instance_id, "/f", max_bytes=7)
    assert runtime._backend.read_max_bytes == 7


@pytest.mark.parametrize("limit", [-1, -2])
def test_gvisor_rejects_negative_byte_limits_before_launch(
    tmp_path, monkeypatch, limit
):
    backend = _fake_running_backend(tmp_path)
    launch = Mock(side_effect=AssertionError("unexpected launch"))
    monkeypatch.setattr(subprocess, "Popen", launch)
    with pytest.raises(ValueError, match="max_output_bytes"):
        backend.exec_command("sandbox", ["true"], max_output_bytes=limit)
    with pytest.raises(ValueError, match="max_bytes"):
        backend.read_file("sandbox", "/tmp/output", max_bytes=limit)
    launch.assert_not_called()


def _exec_locally(monkeypatch) -> List[subprocess.Popen]:
    """Run each `runsc exec` command on this host; returns their processes."""
    popen = subprocess.Popen
    started = []

    def local_popen(args, **kwargs):
        started.append(popen(args[args.index("sandbox") + 1 :], **kwargs))
        return started[-1]

    monkeypatch.setattr(subprocess, "Popen", local_popen)
    return started


@pytest.mark.parametrize(
    "fds, combine_output",
    [((1,), False), ((2,), False), ((1, 2), False), ((1, 2), True)],
)
def test_gvisor_exec_keeps_at_most_max_output_bytes(
    tmp_path, monkeypatch, fds, combine_output: bool
) -> None:
    """Output far over the cap, on either stream or both, is read and dropped
    as it comes: the command writes all of it and exits, and the exec keeps
    the cap plus one byte, which tells the caller the output was cut."""
    backend = _fake_running_backend(tmp_path)
    _exec_locally(monkeypatch)
    # 32 MiB to each stream in turn: if a stream stopped being read at the
    # cap, the command would block on its full pipe.
    code = (
        "import os\n"
        f"for fd in {fds}:\n"
        "    for _ in range(512):\n"
        "        os.write(fd, b'AB'[fd - 1 : fd] * 65536)\n"
        "os._exit(3)\n"
    )
    tracemalloc.start()
    try:
        result = backend.exec_command(
            "sandbox",
            [sys.executable, "-c", code],
            timeout=60,
            combine_output=combine_output,
            max_output_bytes=1024,
        )
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert result.exit_code == 3
    assert peak < 4 * 1024 * 1024
    if combine_output:
        assert result.output == b"A" * 1025
        assert result.stdout == result.stderr == ""
    else:
        assert result.stdout == ("A" * 1025 if 1 in fds else "")
        assert result.stderr == ("B" * 1025 if 2 in fds else "")


@pytest.mark.parametrize("escapes", [False, True])
def test_gvisor_exec_timeout_drops_endless_output(
    tmp_path, monkeypatch, escapes: bool
) -> None:
    """A command that never stops writing times out as before, and its
    output is dropped past the cap throughout: before the timeout, while
    the exec drains the pipes after the kill, and when a process that
    escaped the kill keeps them open."""
    monkeypatch.setattr(gvisor, "_EXEC_KILL_GRACE_SECONDS", 1.0)
    backend = _fake_running_backend(tmp_path)
    _exec_locally(monkeypatch)
    write = "import os\nwhile True:\n    os.write(1, b'x' * 65536)\n"
    code = write
    if escapes:
        # It dies of EPIPE once the exec gives up and closes the pipe.
        code = (
            "import subprocess, sys\n"
            f"subprocess.Popen([sys.executable, '-c', {write!r}])\n" + write
        )
    start = time.monotonic()
    tracemalloc.start()
    try:
        with pytest.raises(SandboxTimeoutError):
            backend.exec_command(
                "sandbox",
                [sys.executable, "-c", code],
                timeout=1,
                max_output_bytes=1024,
            )
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert time.monotonic() - start < 10
    assert peak < 4 * 1024 * 1024


def test_communicate_requires_a_stdout_pipe():
    with subprocess.Popen(
        [sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL
    ) as proc:
        with pytest.raises(ValueError, match="stdout"):
            gvisor._communicate(proc, max_bytes=4)


def test_gvisor_read_file_stops_at_max_bytes(tmp_path, monkeypatch) -> None:
    """A read keeps at most max_bytes + 1 of a file, then stops `cat` and
    refuses the file, so even an endless one can't hold up the read."""
    backend = _fake_running_backend(tmp_path)
    started = _exec_locally(monkeypatch)
    fits = tmp_path / "fits"
    fits.write_bytes(b"x" * 1024)
    assert backend.read_file("sandbox", str(fits)) == b"x" * 1024
    assert backend.read_file("sandbox", str(fits), max_bytes=1024) == b"x" * 1024
    with pytest.raises(SandboxFileTooLargeError, match="larger than 1023 bytes"):
        backend.read_file("sandbox", str(fits), max_bytes=1023)
    with pytest.raises(SandboxFileTooLargeError):
        backend.read_file("sandbox", "/dev/zero", max_bytes=1024 * 1024)
    assert all(proc.poll() is not None for proc in started)
    # A missing file is still reported as missing, however small the cap.
    with pytest.raises(SandboxError) as err:
        backend.read_file("sandbox", str(tmp_path / "missing"), max_bytes=4)
    assert not isinstance(err.value, SandboxFileTooLargeError)


@pytest.mark.parametrize(
    "append,tee_exit_code", [(False, 127), (False, 1), (False, None), (True, None)]
)
def test_gvisor_write_file_fallback_and_append(
    tmp_path, monkeypatch, append: bool, tee_exit_code
) -> None:
    backend = _fake_running_backend(tmp_path)
    popen = subprocess.Popen
    commands = []
    content = bytes(range(256)) * 4
    path = tmp_path / "nested dir" / "quote' and $(not-a-command).bin"
    if append:
        path.parent.mkdir()
    else:
        assert not path.parent.exists()
    if append:
        path.write_bytes(b"existing\x00\xff")

    def local_popen(args, **kwargs):
        command = args[args.index("sandbox") + 1 :]
        commands.append(command)
        if command[0] == "tee" and tee_exit_code is not None:
            process = Mock(returncode=tee_exit_code)
            process.communicate.return_value = (None, b"tee unavailable")
            return process
        return popen(command, **kwargs)

    monkeypatch.setattr(subprocess, "Popen", local_popen)
    backend.write_file("sandbox", str(path), content, append=append)

    assert path.read_bytes() == (b"existing\x00\xff" if append else b"") + content
    assert len(commands) == (1 if append else 2)
    if not append:
        assert commands[0][0] == "tee"
    assert commands[-1][:2] == ["/bin/sh", "-c"]


def _fake_running_backend(tmp_path):
    from ray.experimental.sandbox.backend.gvisor import GVisorSandboxBackend
    from ray.experimental.sandbox.config import SandboxConfig

    backend = GVisorSandboxBackend(image_manager=_FakeImageManager())
    backend._sandbox_metadata["sandbox"] = {
        "config": SandboxConfig(image="fake:latest"),
        "root_dir": str(tmp_path),
        "cwd": "/",
        "status": SandboxStatus.RUNNING,
    }
    return backend


@pytest.mark.parametrize("paused", [False, True])
@pytest.mark.parametrize("failure", [None, "error", "timeout"])
def test_export_rootfs_preserves_pause_state(tmp_path, monkeypatch, paused, failure):
    backend = _fake_running_backend(tmp_path)
    initial = SandboxStatus.PAUSED if paused else SandboxStatus.RUNNING
    backend._sandbox_metadata["sandbox"]["status"] = initial
    calls = []

    def run(args, **kwargs):
        calls.append((args, kwargs["timeout"]))
        if "tar" in args:
            assert backend.get_status("sandbox") == SandboxStatus.PAUSED
            if failure == "timeout":
                raise subprocess.TimeoutExpired(args, 7)
            return subprocess.CompletedProcess(
                args, 1 if failure else 0, stdout="", stderr="export failed"
            )
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", run)
    if failure:
        expected = subprocess.TimeoutExpired if failure == "timeout" else SandboxError
        with pytest.raises(expected):
            backend.export_rootfs_changes("sandbox", str(tmp_path / "rootfs.tar"), 7)
    else:
        backend.export_rootfs_changes("sandbox", str(tmp_path / "rootfs.tar"), 7)
    assert backend.get_status("sandbox") == initial
    assert [args[args.index("tar") :] for args, _ in calls if "tar" in args] == [
        ["tar", "rootfs-upper", "--file", str(tmp_path / "rootfs.tar"), "sandbox"]
    ]
    assert [timeout for _, timeout in calls] == ([7] if paused else [60, 7, 60])


def test_concurrent_exports_of_one_sandbox_run_one_at_a_time(tmp_path, monkeypatch):
    """Each export pauses, exports and resumes on its own: a second one neither
    pauses an already paused sandbox nor has it resumed under its export."""
    backend = _fake_running_backend(tmp_path)
    commands = []
    first_export_running = threading.Event()
    second_command_seen = threading.Event()

    def run(args, **kwargs):
        command = next(c for c in ("pause", "tar", "resume") if c in args)
        commands.append(command)
        if command == "tar" and not first_export_running.is_set():
            first_export_running.set()
            # Leave the other export time to barge in.
            second_command_seen.wait(0.3)
        elif first_export_running.is_set():
            second_command_seen.set()
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", run)
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        first = pool.submit(
            backend.export_rootfs_changes, "sandbox", str(tmp_path / "a.tar")
        )
        assert first_export_running.wait(5)
        second = pool.submit(
            backend.export_rootfs_changes, "sandbox", str(tmp_path / "b.tar")
        )
        first.result()
        second.result()
    assert commands == ["pause", "tar", "resume"] * 2
    assert backend.get_status("sandbox") == SandboxStatus.RUNNING


@pytest.mark.parametrize(
    "target, cached_base, match",
    [
        (
            f"registry.example/target@sha256:{'0' * 64}",
            True,
            "needs a tag, not a digest",
        ),
        ("registry.example/target:new", False, "Cannot commit base image"),
    ],
)
def test_commit_fails_before_exporting_the_rootfs(
    tmp_path, target: str, cached_base: bool, match: str
) -> None:
    base = "registry.example/source:old"
    if cached_base:
        image_dir = tmp_path / image_cache_name(base)
        image_dir.mkdir()
        (image_dir / ".manifest.json").write_text(json.dumps({"config": {}}))
        (image_dir / ".image_config.json").write_text("{}")
    runtime = _fake_runtime()
    runtime._image_manager = Mock(images_dir=str(tmp_path))
    runtime._backend = Mock()
    runtime._backend.get_config.return_value = SandboxConfig(image=base)

    with pytest.raises(SandboxError, match=match):
        runtime.commit("sandbox", target)
    runtime._backend.export_rootfs_changes.assert_not_called()


def test_ttl_is_enforced_by_the_runtime():
    runtime = _fake_runtime()
    instance_id = runtime.create(image="fake:latest", ttl_seconds=1)
    assert runtime._backend.deleted == []
    deadline = time.monotonic() + 5
    while not runtime._backend.deleted and time.monotonic() < deadline:
        time.sleep(0.05)
    assert runtime._backend.deleted == [instance_id]
    # The timer is gone after firing (delete popped it).
    assert instance_id not in runtime._ttl_timers


def test_delete_cancels_the_ttl_timer():
    runtime = _fake_runtime()
    instance_id = runtime.create(image="fake:latest", ttl_seconds=3600)
    timer = runtime._ttl_timers[instance_id]
    runtime.delete(instance_id)
    assert instance_id not in runtime._ttl_timers
    # cancel() sets the finished event; the thread itself may take a beat to
    # exit, so assert the deterministic signal rather than thread liveness.
    assert timer.finished.is_set()
    assert runtime._backend.deleted == [instance_id]


def test_no_ttl_by_default():
    runtime = _fake_runtime()
    instance_id = runtime.create(image="fake:latest")
    assert instance_id not in runtime._ttl_timers
    (config,) = runtime._backend.configs
    assert config.ttl_seconds is None
    assert config.shell == "/bin/bash"


def test_a_failed_pull_fails_the_create_as_raised(tmp_path, monkeypatch):
    """With the pull left to the backend, a pull's error still reaches the
    caller as raised, and the failed create leaves no sandbox directory."""
    from ray.experimental.sandbox.backend import gvisor

    class _NoSuchImage:
        def pull_image(self, image, timeout_seconds=120.0, instance_id=None):
            raise SandboxCreationError(f"no such image: {image}")

        def release_image(self, image, instance_id):
            pass

    monkeypatch.setattr(gvisor.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(gvisor, "_RAY_SANDBOX_DIR", str(tmp_path))
    # Start no background reclaim pass, which could outlive this test.
    monkeypatch.setattr(
        gvisor.GVisorSandboxBackend, "_maybe_reclaim_unowned_bundles", lambda self: None
    )
    runtime = SandboxRuntime(backend=gvisor.GVisorSandboxBackend(_NoSuchImage()))
    with pytest.raises(SandboxCreationError) as err:
        runtime.create(image="nope:latest")
    assert str(err.value) == "no such image: nope:latest"
    assert not list(tmp_path.glob("ray-sandbox-*"))


class _CountingBackend(_FakeBackend):
    """Unique ids, the env of each exec, and each assigned config."""

    def __init__(self):
        super().__init__()
        self.exec_envs = []
        self.assigned = []
        self.checkpoints = []
        self.ids_lock = threading.Lock()

    def create_sandbox(self, config):
        # Pool boots run on several threads at once.
        with self.ids_lock:
            self.configs.append(config)
            return f"ray-sandbox-{len(self.configs):04d}"

    def assign_config(self, sandbox_id, config):
        self.assigned.append((sandbox_id, config))

    def exec_command(
        self, sandbox_id, command, timeout=None, cwd=None, env=None, **kwargs
    ):
        self.exec_envs.append((sandbox_id, env))
        return ExecResult(exit_code=0, stdout="", stderr="", duration_seconds=0.0)


def _pooled_runtime(profiles, backend=None):
    from ray.experimental.sandbox.runtime import _WarmPool

    runtime = SandboxRuntime()
    runtime._image_manager = _FakeImageManager()
    runtime._backend = backend or _CountingBackend()
    runtime._warm = _WarmPool(runtime, profiles)
    assert runtime.wait_for_warm_pool(timeout_seconds=10)
    return runtime


def _wait_until(predicate, timeout_seconds=5.0):
    deadline = time.monotonic() + timeout_seconds
    while not predicate():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.01)
    return True


@pytest.fixture(autouse=True)
def close_warm_pools(monkeypatch):
    """Close every warm pool a test builds, whether the test passes or fails,
    so that none of its boots or retry timers runs into a later test."""
    from ray.experimental.sandbox.runtime import _WarmPool

    pools = []
    init = _WarmPool.__init__

    def tracked_init(self, *args, **kwargs):
        init(self, *args, **kwargs)
        pools.append(self)

    monkeypatch.setattr(_WarmPool, "__init__", tracked_init)
    yield
    for pool in pools:
        pool.close()


def test_warm_pool_hands_out_booted_sandboxes():
    runtime = _pooled_runtime(
        [
            {
                "image": "img",
                "cpu": 0.25,
                "workdir": "/w",
                "env": {"B": "base"},
                "size": 2,
            }
        ]
    )
    booted = {f"ray-sandbox-{i:04d}" for i in (1, 2)}
    instance_id = runtime.create(
        image="img",
        cpu=0.25,
        workdir="/w",
        env={"A": "1"},
        ttl_seconds=60,
        timeout_seconds=5,
    )
    assert instance_id in booted
    # The backend takes the create's config, TTL included and its env on top
    # of the profile's, so every reader sees it; the runtime keeps no env of
    # its own.
    ((assigned_id, config),) = runtime._backend.assigned
    assert assigned_id == instance_id
    assert (config.env, config.ttl_seconds) == ({"B": "base", "A": "1"}, 60)
    runtime.exec(instance_id, ["true"], env={"C": "3"})
    assert runtime._backend.exec_envs == [(instance_id, {"C": "3"})]
    # Taking a sandbox boots nothing: its slot stays the create's until the
    # sandbox is deleted, and only then does a new one boot in it.
    assert runtime.wait_for_warm_pool(timeout_seconds=10)
    time.sleep(0.1)
    assert len(runtime._backend.configs) == 2
    runtime.delete(instance_id)
    assert _wait_until(lambda: len(runtime._backend.configs) == 3)
    assert runtime.wait_for_warm_pool(timeout_seconds=10)
    runtime.close()


def test_assigned_config_reaches_get_config_and_exec(tmp_path, monkeypatch):
    """A pooled sandbox handed to a create stores the create's config and
    runs every command with its env: the backend's own exec_command and
    get_config both see it."""
    from ray.experimental.sandbox.backend.gvisor import GVisorSandboxBackend
    from ray.experimental.sandbox.config import SandboxConfig

    backend = GVisorSandboxBackend(image_manager=_FakeImageManager())
    booted = SandboxConfig(image="img", env={"A": "boot", "B": "boot"})
    backend._sandbox_metadata["sb-1"] = {
        "config": booted,
        "root_dir": str(tmp_path),
        "cwd": "/",
        "status": SandboxStatus.RUNNING,
    }
    # As the runtime hands it over: the boot's env under the create's own.
    create = dataclasses.replace(
        booted, env={"A": "create", "B": "boot"}, ttl_seconds=60
    )
    backend.assign_config("sb-1", create)
    assert backend.get_config("sb-1") == create

    launched = []
    popen = subprocess.Popen

    def launch(args, **kwargs):
        # Record runsc's arguments but give the backend real output pipes.
        launched.append(args)
        return popen(["true"], **kwargs)

    monkeypatch.setattr(subprocess, "Popen", launch)
    backend.exec_command("sb-1", ["env"], env={"C": "exec"})
    backend.exec_command("sb-1", ["env"], env={"A": "exec"})
    envs = [
        [args[i + 1] for i, arg in enumerate(args) if arg == "-env"]
        for args in launched
    ]
    # The create's env is passed on every command, under the command's own.
    assert envs == [["A=create", "B=boot", "C=exec"], ["A=exec", "B=boot"]]


@pytest.mark.parametrize("timer", [True, False])
def test_a_failed_boot_is_retried_once_the_pause_is_over(monkeypatch, timer):
    """A failed boot pauses its profile's refills, and a timer refills it
    once the pause is over, with no create or retry loop to restart it. A
    pool of one slot has no other boot to refill it: without the timer, the
    slot stays empty."""
    from ray.experimental.sandbox import runtime as runtime_module
    from ray.experimental.sandbox.runtime import _WarmPool

    pause = 0.1
    monkeypatch.setattr(runtime_module, "_WARM_FIRST_RETRY_SECONDS", pause)
    if not timer:
        monkeypatch.setattr(_WarmPool, "_refill_later", lambda *args: None)

    class _FailsFirstBoot(_CountingBackend):
        def __init__(self):
            super().__init__()
            self.boots = []

        def create_sandbox(self, config):
            self.boots.append(time.monotonic())
            if len(self.boots) == 1:
                raise RuntimeError("boot failed")
            return super().create_sandbox(config)

    runtime = SandboxRuntime()
    runtime._image_manager = _FakeImageManager()
    backend = runtime._backend = _FailsFirstBoot()
    runtime._warm = _WarmPool(runtime, [{"image": "img", "size": 1}])
    if timer:
        assert runtime.wait_for_warm_pool(timeout_seconds=5)
        first, second = backend.boots
        assert second - first >= pause
    else:
        assert not runtime.wait_for_warm_pool(timeout_seconds=5 * pause)
        assert len(backend.boots) == 1


def test_a_create_no_profile_matches_boots_cold():
    runtime = _pooled_runtime([{"image": "img", "size": 1}])
    for kwargs in ({"image": "other"}, {"image": "img", "cpu": 1.0}):
        instance_id = runtime.create(timeout_seconds=5, **kwargs)
        assert runtime._backend.configs[-1].image == kwargs["image"]
        assert instance_id == f"ray-sandbox-{len(runtime._backend.configs):04d}"


def test_invalid_warm_pool_profiles_are_refused():
    from ray.experimental.sandbox.runtime import _WarmPool

    for size in ({}, {"size": 0}, {"size": 2.9}, {"size": "2"}, {"size": True}):
        with pytest.raises(ValueError, match="positive integer 'size'"):
            _WarmPool(_fake_runtime(), [{"image": "img", **size}])
    # A TTL starts when a create takes a sandbox, so a profile can't set one.
    with pytest.raises(ValueError, match="pass ttl_seconds to each create"):
        _WarmPool(_fake_runtime(), [{"image": "img", "ttl_seconds": 600, "size": 1}])
    # A create couldn't choose between two profiles that differ only in env.
    with pytest.raises(ValueError, match="earlier profile"):
        _WarmPool(
            _fake_runtime(),
            [
                {"image": "img", "size": 1},
                {"image": "img", "env": {"A": "1"}, "size": 2},
            ],
        )


def test_warm_pool_keeps_the_selected_backend():
    backend = _CountingBackend()
    backend.image_manager = _FakeImageManager()
    runtime = SandboxRuntime(backend, warm_pool=[{"image": "img", "size": 1}])
    try:
        assert runtime.backend is backend
        assert runtime.wait_for_warm_pool(timeout_seconds=10)
        instance_id = runtime.create(image="img")
        assert backend.assigned[0][0] == instance_id
        runtime.delete(instance_id)
    finally:
        runtime.close()


@pytest.mark.parametrize("inherits_default", [True, False])
def test_unsupported_backend_rejects_warm_pool_before_boot(inherits_default):
    from ray.experimental.sandbox.backend.base import BaseSandboxBackend

    class NoPool(_CountingBackend):
        assign_config = BaseSandboxBackend.assign_config

    backend = NoPool() if inherits_default else _FakeBackend()
    backend.image_manager = _FakeImageManager()
    with pytest.raises(ValueError, match="does not support warm pools"):
        SandboxRuntime(backend, warm_pool=[{"image": "img", "size": 1}])
    assert not backend.configs


def test_boot_key_covers_every_boot_time_field():
    """Every SandboxConfig field but the per-create ones is in the boot key,
    so no create takes a sandbox booted differently. A new field fails here
    until it is added to the key or declared per-create."""
    from ray.experimental.sandbox.config import SandboxConfig
    from ray.experimental.sandbox.runtime import _boot_key

    # cidr_allowlist needs network="public".
    base = {"image": "img", "network": "public"}
    boot_time = {
        "image": "other",
        "cpu": 1.0,
        "memory": "1Gi",
        "workdir": "/w",
        "rootless": False,
        "network": "host",
        "dns": ["1.1.1.1"],
        "cidr_allowlist": ["10.0.0.0/8"],
        "capabilities": [],
        "shell": "/bin/sh",
        "disk": "1Gi",
        "_ignore_cgroups": True,
        "gpu_ids": ["0"],
        "mounts": {"/data": "/srv/data"},
        "oom_score_adj": 0,
    }
    per_create = {"env": {"A": "1"}, "ttl_seconds": 5, "timeout_seconds": 1.0}
    fields = {f.name for f in dataclasses.fields(SandboxConfig)}
    assert fields == {*boot_time, *per_create, "_oci_spec_transform_fn"}
    key = _boot_key(SandboxConfig(**base))
    for name, value in boot_time.items():
        assert _boot_key(SandboxConfig(**{**base, name: value})) != key, name
    for name, value in per_create.items():
        assert _boot_key(SandboxConfig(**{**base, name: value})) == key, name
    # An empty allowlist (DNS only) is not the default one (the internet).
    assert _boot_key(SandboxConfig(**base, cidr_allowlist=[])) != key
    assert _boot_key(SandboxConfig(**base, _oci_spec_transform_fn=dict)) is None


def test_boot_key_matches_a_gpu_sandboxs_driver_capabilities():
    """A GPU sandbox's NVIDIA_DRIVER_CAPABILITIES sets runsc's allowed driver
    capabilities at boot, so it is part of the boot key; elsewhere env stays
    per-create."""
    from ray.experimental.sandbox.config import SandboxConfig
    from ray.experimental.sandbox.runtime import _boot_key

    caps = {"NVIDIA_DRIVER_CAPABILITIES": "compute,utility,profiling"}
    gpu = {"image": "img", "gpu_ids": ["0"]}
    assert _boot_key(SandboxConfig(**gpu, env=caps)) != _boot_key(SandboxConfig(**gpu))
    assert _boot_key(SandboxConfig(**gpu, env={**caps, "A": "1"})) == _boot_key(
        SandboxConfig(**gpu, env=caps)
    )
    assert _boot_key(SandboxConfig(image="img", env=caps)) == _boot_key(
        SandboxConfig(image="img")
    )


def test_a_runtime_with_no_warm_pool_has_nothing_to_wait_for():
    assert _fake_runtime().wait_for_warm_pool(timeout_seconds=0)


def test_close_deletes_the_booted_sandboxes():
    runtime = _pooled_runtime([{"image": "img", "size": 2}])
    runtime.close()
    assert sorted(runtime._backend.deleted) == ["ray-sandbox-0001", "ray-sandbox-0002"]
    # A closed pool hands nothing out: the create boots cold.
    assert runtime.create(image="img", timeout_seconds=5) == "ray-sandbox-0003"


def test_a_failing_profile_is_not_retried_on_every_create(monkeypatch):
    from ray.experimental.sandbox import runtime as runtime_module
    from ray.experimental.sandbox.runtime import _WarmPool

    # The pause outlasts the test, so its timer boots nothing either.
    monkeypatch.setattr(runtime_module, "_WARM_FIRST_RETRY_SECONDS", 30.0)

    class _PoolBootsFail(_CountingBackend):
        """Fails the pool's boots, and boots the creates' sandboxes."""

        def __init__(self):
            super().__init__()
            self.pool_boots = 0

        def create_sandbox(self, config):
            if threading.current_thread().name.startswith("sandbox-warm-pool"):
                with self.ids_lock:
                    self.pool_boots += 1
                raise RuntimeError("image not found")
            return super().create_sandbox(config)

    runtime = _fake_runtime()
    backend = runtime._backend = _PoolBootsFail()
    runtime._warm = _WarmPool(runtime, [{"image": "img", "size": 2}])
    (slots,) = runtime._warm._slots.values()
    assert _wait_until(lambda: not any(slot.state == "booting" for slot in slots))
    # A boot still queued when the first one failed is skipped.
    attempts = backend.pool_boots
    assert 1 <= attempts <= 2
    for _ in range(3):
        runtime.create(image="img", timeout_seconds=5)
    time.sleep(0.2)
    # The creates booted cold; the failed profile booted nothing more.
    assert backend.pool_boots == attempts
    assert len(backend.configs) == 3
    runtime.close()


def test_warm_pool_boots_on_a_few_threads():
    """Filling a large pool runs _WARM_BOOT_CONCURRENCY boots at a time on
    as many threads, rather than parking a thread per missing sandbox."""
    from ray.experimental.sandbox.runtime import _WARM_BOOT_CONCURRENCY, _WarmPool

    release = threading.Event()

    class _SlowBackend(_CountingBackend):
        def __init__(self):
            super().__init__()
            self.running = 0
            self.most_running = 0
            self.count_lock = threading.Lock()

        def create_sandbox(self, config):
            with self.count_lock:
                self.running += 1
                self.most_running = max(self.most_running, self.running)
            release.wait(10)
            with self.count_lock:
                self.running -= 1
                self.configs.append(config)
                return f"ray-sandbox-{len(self.configs):04d}"

    runtime = SandboxRuntime()
    runtime._image_manager = _FakeImageManager()
    runtime._backend = _SlowBackend()
    runtime._warm = _WarmPool(runtime, [{"image": "img", "size": 24}])
    deadline = time.monotonic() + 5
    while (
        runtime._backend.running < _WARM_BOOT_CONCURRENCY
        and time.monotonic() < deadline
    ):
        time.sleep(0.01)
    assert len(runtime._warm._workers) == _WARM_BOOT_CONCURRENCY
    assert not runtime.wait_for_warm_pool(timeout_seconds=0.1)
    release.set()
    assert runtime.wait_for_warm_pool(timeout_seconds=10)
    assert runtime._backend.most_running == _WARM_BOOT_CONCURRENCY
    assert len(runtime._backend.configs) == 24
    runtime.close()


_EXITS_WITHOUT_CLOSE = """
import sys
import threading

from ray.experimental.sandbox.runtime import SandboxRuntime

booting = threading.Semaphore(0)


class Backend:
    image_manager = None

    def create_sandbox(self, config):
        with open(sys.argv[1], "a") as boots:
            boots.write("boot\\n")
        booting.release()
        # Still booting when the process exits.
        threading.Event().wait()

    def assign_config(self, sandbox_id, config):
        pass


runtime = SandboxRuntime(Backend(), warm_pool=[{"image": "img", "size": 12}])
for _ in range(int(sys.argv[2])):
    booting.acquire()
"""


def test_a_process_that_exits_without_close_starts_no_queued_boot(tmp_path):
    """A pool boots on daemon threads, so a process that exits without
    closing its pool exits at once: it doesn't first boot every sandbox that
    is still queued."""
    from ray.experimental.sandbox.runtime import _WARM_BOOT_CONCURRENCY

    boots = tmp_path / "boots"
    subprocess.run(
        [
            sys.executable,
            "-c",
            _EXITS_WITHOUT_CLOSE,
            str(boots),
            str(_WARM_BOOT_CONCURRENCY),
        ],
        check=True,
        timeout=60,
    )
    assert len(boots.read_text().splitlines()) == _WARM_BOOT_CONCURRENCY


def test_a_matching_create_gets_the_profiles_env_warm_or_cold():
    """A pooled sandbox booted with its profile's env. A create that matches
    the profile gets that env under its own whether it takes a booted
    sandbox or, with none ready, boots cold: its env doesn't depend on load."""
    runtime = _pooled_runtime(
        [{"image": "img", "env": {"B": "base", "A": "profile"}, "size": 1}]
    )
    warm = runtime.create(image="img", env={"A": "1"}, timeout_seconds=5)
    assert warm == "ray-sandbox-0001"
    cold = runtime.create(image="img", env={"A": "2"}, timeout_seconds=5)
    assert cold == "ray-sandbox-0002"
    assert runtime._backend.assigned[0][1].env == {"B": "base", "A": "1"}
    assert runtime._backend.configs[1].env == {"B": "base", "A": "2"}
    # A create that matches no profile gets its own env only.
    runtime.create(image="other", env={"A": "3"}, timeout_seconds=5)
    assert runtime._backend.configs[2].env == {"A": "3"}
    runtime.close()


def test_every_spelling_of_an_image_matches_its_profile():
    runtime = _pooled_runtime([{"image": "python:3.12-slim", "size": 2}])
    for spelling in ("docker.io/library/python:3.12-slim", "library/python:3.12-slim"):
        assert runtime.create(image=spelling, timeout_seconds=5) in (
            "ray-sandbox-0001",
            "ray-sandbox-0002",
        )
    assert len(runtime._backend.assigned) == 2
    runtime.close()


def test_a_failing_profile_pauses_longer_after_each_failure(monkeypatch):
    """The first failed boot pauses a profile for a second, so that a passing
    error costs little, and each one that follows for twice as long, up to
    the longest pause. A boot that works starts over."""
    from ray.experimental.sandbox.runtime import _WarmPool

    runtime = _fake_runtime()
    runtime._backend = _CountingBackend()
    pool = _WarmPool(runtime, [{"image": "img", "size": 1}])
    (key,) = pool._profiles
    assert pool.wait_full(10)
    delays = []
    for failures in range(1, 9):
        pool._failures[key] = failures
        delays.append(pool._retry_delay(key))
    assert delays == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0]
    # Boots that fail together cause one pause, not one each.
    pool._failures.clear()
    boots = []

    def broken(config):
        boots.append(config)
        raise RuntimeError("image not found")

    runtime._backend.create_sandbox = broken
    (slot,) = pool._slots[key]
    for _ in range(3):
        slot.state = "booting"
        pool._boot(slot)
    assert len(boots) == 1 and pool._failures[key] == 1
    pool.close()


def test_a_boot_that_works_ends_its_profiles_pause(monkeypatch):
    """When one boot of a wave fails and another works, the slot that the
    failure left empty refills at once, not when the pause's timer fires."""
    from ray.experimental.sandbox.runtime import _WarmPool

    monkeypatch.setattr(
        "ray.experimental.sandbox.runtime._WARM_FIRST_RETRY_SECONDS", 30.0
    )
    second_started = threading.Event()
    release = threading.Event()

    class _FirstFailsSecondWaits(_CountingBackend):
        def __init__(self):
            super().__init__()
            self.calls = 0

        def create_sandbox(self, config):
            with self.ids_lock:
                self.calls += 1
                call = self.calls
            if call == 1:
                # Fails once the second boot is under way; one that queued
                # behind the failure would be skipped for the pause.
                assert second_started.wait(10)
                raise RuntimeError("boot failed")
            if call == 2:
                second_started.set()
                # Still booting when the first one fails.
                assert release.wait(10)
            return super().create_sandbox(config)

    runtime = _fake_runtime()
    runtime._backend = _FirstFailsSecondWaits()
    pool = runtime._warm = _WarmPool(runtime, [{"image": "img", "size": 2}])
    (key,) = pool._profiles
    assert _wait_until(lambda: key in pool._failed_at)
    release.set()
    # Full well before the 30 s pause is over.
    assert runtime.wait_for_warm_pool(timeout_seconds=5)
    assert key not in pool._failed_at and key not in pool._retries
    runtime.close()


def test_a_boot_skipped_for_a_pause_that_has_ended_boots_again(monkeypatch):
    """A boot that starts during a pause is skipped. If a boot that worked
    ended the pause meanwhile, and cancelled its timer, the skipped boot's
    slot must not wait for a timer that's gone."""
    runtime = _pooled_runtime([{"image": "img", "size": 1}])
    pool = runtime._warm
    (key,) = pool._profiles
    (slot,) = pool._slots[key]
    # Empty the slot, as a delete would, with the profile paused when the
    # slot's boot starts and not anymore when it ends.
    with pool._lock:
        pool._held.pop(slot.sandbox_id)
        pool._ready[key].clear()
        slot.state, slot.sandbox_id = "booting", None
    answers = iter([1.0])
    monkeypatch.setattr(pool, "_paused_for", lambda key: next(answers, 0.0))
    pool._boot(slot)
    assert runtime.wait_for_warm_pool(timeout_seconds=5)
    assert len(runtime._backend.configs) == 2
    runtime.close()


def test_dead_pooled_sandboxes_are_deleted_a_few_at_a_time():
    """A pool whose sandboxes died together deletes them on a few threads,
    not one thread each."""
    from ray.experimental.sandbox.runtime import _WARM_BOOT_CONCURRENCY

    class _SlowDeletes(_CountingBackend):
        def __init__(self):
            super().__init__()
            self.deleting = 0
            self.most_deleting = 0

        def delete_sandbox(self, sandbox_id):
            with self.ids_lock:
                self.deleting += 1
                self.most_deleting = max(self.most_deleting, self.deleting)
            time.sleep(0.05)
            with self.ids_lock:
                self.deleting -= 1
            super().delete_sandbox(sandbox_id)

    backend = _SlowDeletes()
    runtime = _pooled_runtime([{"image": "img", "size": 16}], backend=backend)
    backend.get_status = lambda sandbox_id: SandboxStatus.TERMINATED
    # Every booted sandbox is found dead, and the create boots cold.
    runtime.create(image="img", timeout_seconds=5)
    assert _wait_until(lambda: len(backend.deleted) == 16)
    assert 1 <= backend.most_deleting <= _WARM_BOOT_CONCURRENCY
    backend.get_status = lambda sandbox_id: SandboxStatus.RUNNING
    runtime.close()


def test_a_backend_without_assign_config_says_what_it_lacks():
    from ray.experimental.sandbox.backend.base import BaseSandboxBackend

    with pytest.raises(NotImplementedError, match="warm pools"):
        BaseSandboxBackend.assign_config(_FakeBackend(), "sb-1", None)


def test_a_pooled_sandbox_that_died_is_deleted_not_handed_out():
    runtime = _pooled_runtime([{"image": "img", "size": 2}])
    # The boots run in parallel, so the pool's order is the order they ended.
    (pool,) = runtime._warm._ready.values()
    dead, alive = (slot.sandbox_id for slot in pool)
    runtime._backend.get_status = lambda sandbox_id: (
        SandboxStatus.TERMINATED if sandbox_id == dead else SandboxStatus.RUNNING
    )
    assert runtime.create(image="img", timeout_seconds=5) == alive
    assert _wait_until(lambda: dead in runtime._backend.deleted)
    # Only the dead sandbox's slot boots again; the taken one's stays claimed.
    assert _wait_until(lambda: len(runtime._backend.configs) == 3)
    assert runtime.wait_for_warm_pool(timeout_seconds=10)
    time.sleep(0.1)
    assert len(runtime._backend.configs) == 3
    runtime.close()


class _PoolCountingBackend(_CountingBackend):
    """Counts the pool's sandboxes alive at once: those its boot threads made."""

    def __init__(self):
        super().__init__()
        self.pooled = set()
        self.live = set()
        self.most_pooled_live = 0

    def create_sandbox(self, config):
        instance_id = super().create_sandbox(config)
        with self.ids_lock:
            self.live.add(instance_id)
            if threading.current_thread().name.startswith("sandbox-warm-pool"):
                self.pooled.add(instance_id)
            self.most_pooled_live = max(
                self.most_pooled_live, len(self.pooled & self.live)
            )
        return instance_id

    def delete_sandbox(self, sandbox_id):
        super().delete_sandbox(sandbox_id)
        with self.ids_lock:
            self.live.discard(sandbox_id)


def test_a_create_takes_the_warm_sandbox_it_names():
    """A create that names a ready pooled sandbox, as a store record lists
    it, takes that one, not the one the pool would hand out first. Once it's
    taken, or for a name the pool doesn't hold, a create takes another, and
    it boots cold once none is ready."""
    runtime = _pooled_runtime([{"image": "img", "size": 3}])
    (queue,) = runtime._warm._ready.values()
    order = [slot.sandbox_id for slot in queue]
    assert (
        runtime.create(image="img", timeout_seconds=5, warm_sandbox=order[-1])
        == order[-1]
    )
    assert (
        runtime.create(image="img", timeout_seconds=5, warm_sandbox=order[-1])
        == order[0]
    )
    assert (
        runtime.create(image="img", timeout_seconds=5, warm_sandbox="ray-sandbox-gone")
        == order[1]
    )
    cold = runtime.create(image="img", timeout_seconds=5, warm_sandbox=order[1])
    assert cold not in order
    runtime.close()


def test_a_warm_pool_never_holds_more_than_its_size():
    """Taking a sandbox boots nothing and deleting one boots its slot's next,
    so a profile's sandboxes, ready or in use, never outnumber its size.
    A create that finds none ready boots cold, outside the pool."""
    backend = _PoolCountingBackend()
    runtime = _pooled_runtime([{"image": "img", "size": 2}], backend=backend)
    first = runtime.create(image="img", timeout_seconds=5)
    second = runtime.create(image="img", timeout_seconds=5)
    assert {first, second} == backend.pooled
    cold = runtime.create(image="img", timeout_seconds=5)
    assert cold not in backend.pooled
    time.sleep(0.1)
    assert len(backend.configs) == 3
    # A cold sandbox has no slot to free.
    runtime.delete(cold)
    time.sleep(0.1)
    assert len(backend.configs) == 3
    runtime.delete(first)
    assert _wait_until(lambda: len(backend.configs) == 4)
    assert runtime.wait_for_warm_pool(timeout_seconds=10)
    assert backend.most_pooled_live == 2
    runtime.close()


def test_concurrent_creates_and_deletes_keep_the_pool_at_its_size():
    backend = _PoolCountingBackend()
    runtime = _pooled_runtime([{"image": "img", "size": 4}], backend=backend)

    def churn():
        for _ in range(25):
            runtime.delete(runtime.create(image="img", timeout_seconds=5))

    threads = [threading.Thread(target=churn) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert runtime.wait_for_warm_pool(timeout_seconds=10)
    # Everything the creates took is deleted; the pool holds its 4 again.
    assert len(backend.live) == 4 and backend.live <= backend.pooled
    assert backend.most_pooled_live <= 4
    runtime.close()
    assert not backend.live


def test_a_pooled_sandbox_whose_ttl_expires_frees_its_slot():
    runtime = _pooled_runtime([{"image": "img", "size": 1}])
    instance_id = runtime.create(image="img", ttl_seconds=1, timeout_seconds=5)
    assert _wait_until(lambda: instance_id in runtime._backend.deleted)
    assert _wait_until(lambda: len(runtime._backend.configs) == 2)
    assert runtime.wait_for_warm_pool(timeout_seconds=10)
    runtime.close()


def test_a_checkpoint_that_stops_a_pooled_sandbox_frees_its_slot():
    runtime = _pooled_runtime([{"image": "img", "size": 1}])
    instance_id = runtime.create(image="img", timeout_seconds=5)
    runtime.checkpoint(instance_id, checkpoint_path="/tmp/ckpt", leave_running=False)
    assert _wait_until(lambda: len(runtime._backend.configs) == 2)
    runtime.close()


class _CheckpointFails(_CountingBackend):
    """Fails every checkpoint, leaving the sandbox deleted, stopped (but still
    tracked), or running."""

    def __init__(self, outcome):
        super().__init__()
        self.outcome = outcome
        self.stopped = set()

    def get_status(self, sandbox_id):
        if sandbox_id in self.deleted or sandbox_id in self.stopped:
            return SandboxStatus.TERMINATED
        return SandboxStatus.RUNNING

    def get_termination_reason(self, sandbox_id):
        if sandbox_id in self.stopped and sandbox_id not in self.deleted:
            return "Sandbox runtime stopped unexpectedly"
        return None

    def checkpoint_sandbox(self, sandbox_id, **kwargs):
        if self.outcome == "deleted":
            self.delete_sandbox(sandbox_id)
        elif self.outcome == "stopped":
            self.stopped.add(sandbox_id)
        raise RuntimeError("checkpoint failed")


@pytest.mark.parametrize("outcome", ["deleted", "stopped", "running"])
@pytest.mark.parametrize("leave_running", [False, True])
def test_a_failed_checkpoint_frees_the_slot_only_of_a_deleted_sandbox(
    outcome, leave_running
):
    """A checkpoint that fails after the backend deleted the sandbox frees its
    slot. One that leaves the sandbox stopped, but still holding its bundle,
    cgroup and image, or running, leaves the slot to it until it's deleted."""
    runtime = _pooled_runtime(
        [{"image": "img", "size": 1}], backend=_CheckpointFails(outcome)
    )
    instance_id = runtime.create(image="img", timeout_seconds=5, ttl_seconds=300)
    with pytest.raises(RuntimeError, match="checkpoint failed"):
        runtime.checkpoint(
            instance_id, checkpoint_path="/tmp/ckpt", leave_running=leave_running
        )
    if outcome == "deleted":
        assert instance_id not in runtime._ttl_timers
    else:
        time.sleep(0.1)
        assert len(runtime._backend.configs) == 1
        assert instance_id in runtime._ttl_timers
        runtime.delete(instance_id)
    assert _wait_until(lambda: len(runtime._backend.configs) == 2)
    assert runtime.wait_for_warm_pool(timeout_seconds=10)
    runtime.close()


def test_close_leaves_taken_sandboxes_and_boots_nothing_after():
    runtime = _pooled_runtime([{"image": "img", "size": 2}])
    taken = runtime.create(image="img", timeout_seconds=5)
    runtime.close()
    (ready,) = runtime._backend.deleted
    assert ready != taken
    runtime.delete(taken)
    time.sleep(0.1)
    assert len(runtime._backend.configs) == 2


def test_a_pooled_sandbox_that_cant_be_handed_over_frees_its_slot():
    """If assign_config fails after take claimed a sandbox (it died in
    between, say), the create deletes it, which boots a new one in its slot,
    and boots cold itself instead of failing."""
    runtime = _pooled_runtime([{"image": "img", "size": 1}])
    (pooled,) = (
        slot.sandbox_id for pool in runtime._warm._ready.values() for slot in pool
    )

    def broken(sandbox_id, config):
        raise RuntimeError(f"Sandbox ID '{sandbox_id}' not found.")

    runtime._backend.assign_config = broken
    instance_id = runtime.create(image="img", timeout_seconds=5)
    assert instance_id != pooled
    assert pooled in runtime._backend.deleted
    # The cold boot, then the slot's new sandbox.
    assert _wait_until(lambda: len(runtime._backend.configs) == 3)
    assert runtime.wait_for_warm_pool(timeout_seconds=10)
    runtime.close()


def test_a_boot_that_ends_after_close_is_deleted(monkeypatch):
    """A boot still running at close deletes its sandbox when it ends, and a
    failed delete is logged rather than lost in the boot thread."""
    from ray.experimental.sandbox import runtime as runtime_module
    from ray.experimental.sandbox.runtime import _WarmPool

    warnings = []
    # Ray's loggers don't propagate to the root logger that caplog watches.
    monkeypatch.setattr(
        runtime_module.logger, "warning", lambda msg, *args: warnings.append(msg % args)
    )

    booting = threading.Event()
    release = threading.Event()

    class _SlowBackend(_CountingBackend):
        def create_sandbox(self, config):
            booting.set()
            release.wait(10)
            return super().create_sandbox(config)

        def delete_sandbox(self, sandbox_id):
            super().delete_sandbox(sandbox_id)
            raise RuntimeError("runsc delete failed")

    runtime = SandboxRuntime()
    runtime._image_manager = _FakeImageManager()
    runtime._backend = _SlowBackend()
    runtime._warm = _WarmPool(runtime, [{"image": "img", "size": 1}])
    assert booting.wait(5)
    # close waits for the boot, so that the pool holds nothing once it
    # returns.
    closing = threading.Thread(target=runtime.close)
    closing.start()
    closing.join(0.2)
    assert closing.is_alive()
    release.set()
    closing.join(10)
    assert not closing.is_alive()
    assert runtime._backend.deleted == ["ray-sandbox-0001"]
    assert any("runsc delete failed" in w for w in warnings)


def test_checkpoint_and_restore_forward_to_backend():
    runtime = _fake_runtime()
    instance_id = runtime.create(image="fake:latest")

    # Checkpoint with leave_running=True
    ckpt_path = runtime.checkpoint(
        instance_id,
        checkpoint_path="/tmp/test_checkpoint",
        leave_running=True,
    )
    assert ckpt_path == "/tmp/test_checkpoint"
    assert len(runtime._backend.checkpoints) == 1
    assert runtime._backend.checkpoints[0]["sandbox_id"] == instance_id
    assert runtime._backend.checkpoints[0]["checkpoint_path"] == "/tmp/test_checkpoint"
    assert runtime._backend.checkpoints[0]["leave_running"] is True

    # Restore from checkpoint
    restored_id = runtime.restore(
        checkpoint_path=ckpt_path,
        cpu=4.0,
        memory="2Gi",
    )
    assert restored_id.startswith("ray-sandbox-restored-")
    assert len(runtime._backend.restores) == 1
    assert runtime._backend.restores[0]["checkpoint_path"] == ckpt_path
    assert runtime._backend.restores[0]["kwargs"]["cpu"] == 4.0
    assert runtime._backend.restores[0]["kwargs"]["memory"] == "2Gi"


def test_gvisor_backend_pause_resume_lifecycle(tmp_path, monkeypatch):
    """Test GVisorSandboxBackend pause/resume handling, state transitions, and error paths."""
    from ray.experimental.sandbox.backend.gvisor import GVisorSandboxBackend
    from ray.experimental.sandbox.config import SandboxConfig
    from ray.experimental.sandbox.exceptions import SandboxError

    backend = GVisorSandboxBackend(image_manager=_FakeImageManager())
    config = SandboxConfig(image="fake:latest")
    sandbox_id = "test-sandbox-id"
    root_dir = str(tmp_path / sandbox_id)
    os.makedirs(root_dir, exist_ok=True)
    backend._sandbox_metadata[sandbox_id] = {
        "config": config,
        "root_dir": root_dir,
        "status": SandboxStatus.RUNNING,
    }

    commands_executed = []

    def fake_run(args, **kwargs):
        commands_executed.append(args)

        class Completed:
            returncode = 0
            stdout = ""
            stderr = ""

        return Completed()

    import subprocess

    monkeypatch.setattr(subprocess, "run", fake_run)

    # 1. Normal pause
    backend.pause_sandbox(sandbox_id)
    assert backend.get_status(sandbox_id) == SandboxStatus.PAUSED
    assert any("pause" in cmd for cmd in commands_executed)

    # 2. Idempotent pause (should not re-run runsc)
    len_before = len(commands_executed)
    backend.pause_sandbox(sandbox_id)
    assert len(commands_executed) == len_before

    # 3. Normal resume
    backend.resume_sandbox(sandbox_id)
    assert backend.get_status(sandbox_id) == SandboxStatus.RUNNING
    assert any("resume" in cmd for cmd in commands_executed)

    # 4. Idempotent resume (should not re-run runsc)
    len_before = len(commands_executed)
    backend.resume_sandbox(sandbox_id)
    assert len(commands_executed) == len_before

    # 5. Terminated sandbox error
    backend._sandbox_metadata[sandbox_id]["status"] = SandboxStatus.TERMINATED
    with pytest.raises(SandboxError, match="stopped unexpectedly"):
        backend.pause_sandbox(sandbox_id)
    with pytest.raises(SandboxError, match="stopped unexpectedly"):
        backend.resume_sandbox(sandbox_id)

    # 6. runsc error raises SandboxError
    backend._sandbox_metadata[sandbox_id]["status"] = SandboxStatus.RUNNING

    def fake_failing_run(args, **kwargs):
        class Failed:
            returncode = 1
            stdout = ""
            stderr = "runsc execution error"

        return Failed()

    monkeypatch.setattr(subprocess, "run", fake_failing_run)
    with pytest.raises(SandboxError, match="Failed to pause"):
        backend.pause_sandbox(sandbox_id)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
