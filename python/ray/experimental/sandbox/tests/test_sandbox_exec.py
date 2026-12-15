"""Exec, file, pause and lifecycle tests, run on every backend.

The tests that only run commands share one sandbox per backend
(``module_sandbox_backend``); the ones that end or kill a sandbox make their
own. Each runs once per backend in ``conftest.SANDBOX_BACKENDS``: the backends
must behave the same.
"""

import os
import signal
import sys
import time

import pytest

from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.exceptions import SandboxError
from ray.experimental.sandbox.runtime import SandboxRuntime
from ray.experimental.sandbox.tests._backends import running, sandbox_host_pids

IMAGE = "busybox:latest"


@pytest.fixture(scope="module")
def shared(module_sandbox_backend):
    """A runtime and one sandbox in it, which the module's tests share."""
    runtime = SandboxRuntime(backend=module_sandbox_backend)
    sid = runtime.create(
        IMAGE,
        backend=module_sandbox_backend,
        shell="/bin/sh",
        env={"FOO": "bar"},
        workdir="/work",
        timeout_seconds=120,
    )
    yield runtime, sid
    runtime.delete(sid)


@pytest.mark.parametrize(
    "command,expected",
    [
        ("exit 3", (3, "", "")),
        ("echo out; echo err >&2", (0, "out\n", "err\n")),
        ("echo $FOO; pwd", (0, "bar\n/work\n", "")),
    ],
)
def test_exec(shared, command, expected):
    runtime, sid = shared
    result = runtime.exec(sid, command)
    assert (result.exit_code, result.stdout, result.stderr) == expected


def test_exec_options(shared):
    runtime, sid = shared
    assert runtime.exec(sid, ["pwd"], cwd="/tmp").stdout == "/tmp\n"
    assert runtime.exec(sid, "echo $BAR", env={"BAR": "baz"}).stdout == "baz\n"
    assert runtime.exec(sid, "echo $FOO", env={"FOO": "new"}).stdout == "new\n"
    assert runtime.exec(sid, "echo $0", shell="/bin/sh").stdout == "/bin/sh\n"
    combined = runtime.exec(sid, "echo a; echo b >&2; echo c", combine_output=True)
    assert combined.output == b"a\nb\nc\n"
    assert combined.stdout == combined.stderr == ""


def test_command_that_cant_start(shared):
    """A missing binary is exit status 128, with the reason on stderr, as
    `runsc exec` reports it."""
    runtime, sid = shared
    result = runtime.exec(sid, ["/no/such/binary"])
    assert result.exit_code == 128
    assert "/no/such/binary" in result.stderr


def test_files(shared):
    runtime, sid = shared
    blob = bytes(range(256)) * 8192
    # Missing parent directories are created.
    runtime.write_file(sid, "/tmp/deep/dir/blob.bin", blob)
    assert runtime.read_file(sid, "/tmp/deep/dir/blob.bin") == blob
    runtime.write_file(sid, "/tmp/log", "a")
    runtime.write_file(sid, "/tmp/log", "b", append=True)
    runtime.write_file(sid, "/tmp/new/appended", "c", append=True)
    assert runtime.read_file(sid, "/tmp/log") == b"ab"
    assert runtime.read_file(sid, "/tmp/new/appended") == b"c"
    # A write keeps an existing file's mode, and writes through a symlink.
    runtime.exec(sid, "echo x > /tmp/secret && chmod 600 /tmp/secret")
    runtime.exec(sid, "ln -s /tmp/secret /tmp/link")
    runtime.write_file(sid, "/tmp/link", "y")
    assert runtime.exec(sid, "stat -c %a /tmp/secret").stdout == "600\n"
    assert runtime.exec(sid, "readlink /tmp/link").stdout == "/tmp/secret\n"
    assert runtime.read_file(sid, "/tmp/secret") == b"y"
    with pytest.raises(SandboxError, match="No such file"):
        runtime.read_file(sid, "/does/not/exist")


def test_network_none_is_loopback_only(shared):
    runtime, sid = shared
    lines = runtime.exec(sid, "cat /proc/net/dev").stdout.splitlines()[2:]
    assert [line.split(":")[0].strip() for line in lines] == ["lo"]


def test_pause_freezes_processes(shared):
    runtime, sid = shared
    runtime.exec(
        sid,
        "rm -f /tmp/ticks; nohup sh -c 'while true; do echo t >> /tmp/ticks; "
        "sleep 0.1; done' >/dev/null 2>&1 &",
    )
    time.sleep(0.5)

    def ticks() -> int:
        return runtime.read_file(sid, "/tmp/ticks").count(b"t")

    before = ticks()
    runtime.pause(sid)
    try:
        assert runtime.get_status(sid) == SandboxStatus.PAUSED
        # Nothing starts in a paused sandbox: a command can't, as `runsc
        # exec` reports it, and file operations fail.
        result = runtime.exec(sid, "true")
        assert result.exit_code == 128 and "state paused" in result.stderr
        with pytest.raises(SandboxError, match="state paused"):
            runtime.write_file(sid, "/tmp/x", "y")
        with pytest.raises(SandboxError, match="state paused"):
            runtime.read_file(sid, "/tmp/ticks")
        time.sleep(1.5)
    finally:
        runtime.resume(sid)
    # About 15 ticks if the loop had run, and one or two at most while the
    # pause took hold and was lifted.
    after = ticks()
    assert after - before <= 3, (before, after)
    assert runtime.get_status(sid) == SandboxStatus.RUNNING
    time.sleep(1)
    assert ticks() > after
    runtime.exec(sid, "pkill -f ticks")


def test_delete_removes_its_processes_and_bundle(sandbox_backend):
    runtime = SandboxRuntime(backend=sandbox_backend)
    sid = runtime.create(IMAGE, backend=sandbox_backend, timeout_seconds=120)
    root_dir = runtime.backend.sandbox_dir(sid)
    pids = sandbox_host_pids(sid)
    assert pids and os.path.isdir(root_dir)
    runtime.delete(sid)
    assert not running(pids)
    assert not os.path.exists(root_dir)
    assert runtime.get_status(sid) == SandboxStatus.TERMINATED


def test_runtime_killed_from_outside_terminates_the_sandbox(sandbox_backend):
    """A sandbox whose host processes are killed reports why it stopped,
    refuses commands, and its delete still cleans up."""
    runtime = SandboxRuntime(backend=sandbox_backend)
    sid = runtime.create(IMAGE, backend=sandbox_backend, timeout_seconds=120)
    root_dir = runtime.backend.sandbox_dir(sid)
    for pid in sandbox_host_pids(sid):
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + 15
    while runtime.get_status(sid) != SandboxStatus.TERMINATED:
        assert time.monotonic() < deadline
        time.sleep(0.1)
    reason = runtime.get_termination_reason(sid)
    assert reason == "Sandbox runtime stopped unexpectedly"
    with pytest.raises(SandboxError, match=reason):
        runtime.exec(sid, "true")
    runtime.delete(sid)
    assert not os.path.exists(root_dir)


def test_oom_score_adj_reaches_the_sandboxs_processes(sandbox_backend):
    """The OOM killer picks a sandbox's processes on the node by its
    oom_score_adj."""
    runtime = SandboxRuntime(backend=sandbox_backend)
    sid = runtime.create(
        IMAGE, backend=sandbox_backend, oom_score_adj=600, timeout_seconds=120
    )
    try:
        scores = {}
        for pid in sandbox_host_pids(sid):
            try:
                with open(f"/proc/{pid}/oom_score_adj") as f:
                    scores[pid] = int(f.read())
            except OSError:
                pass
        assert scores and set(scores.values()) == {600}, scores
    finally:
        runtime.delete(sid)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
