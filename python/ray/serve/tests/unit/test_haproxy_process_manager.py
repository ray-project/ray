"""Unit tests for HAProxyApi reload takeover verification and -sf signaling.

Regression coverage for the orphaned-worker incident: during a reload the
admin socket answers through its previous owner, so a socket-only readiness
check declares a dead spawn ready and strands the worker it was meant to
stop, which keeps serving its stale config indefinitely.
"""
import asyncio
import os
import subprocess
import sys
import textwrap
from typing import Optional
from unittest.mock import AsyncMock, Mock

import pytest

from ray.serve._private.haproxy import HAProxyApi, HAProxyConfig


class FakeProc:
    """Minimal stand-in for asyncio.subprocess.Process."""

    def __init__(
        self,
        pid: int,
        returncode: Optional[int] = None,
        stdout_path: str = "",
        stderr_path: str = "",
    ):
        self.pid = pid
        self.returncode = returncode
        self._stdout_path = stdout_path
        self._stderr_path = stderr_path


@pytest.fixture
def api(tmp_path) -> HAProxyApi:
    cfg = HAProxyConfig(
        socket_path=str(tmp_path / "admin.sock"),
        server_state_base=str(tmp_path),
        server_state_file=str(tmp_path / "server-state"),
        enable_hap_optimization=False,
    )
    return HAProxyApi(cfg=cfg, config_file_path=str(tmp_path / "haproxy.cfg"))


def _make_stream_files(tmp_path, stderr_text: str = ""):
    stdout = tmp_path / "spawn.stdout.log"
    stderr = tmp_path / "spawn.stderr.log"
    stdout.write_text("")
    stderr.write_text(stderr_text)
    return str(stdout), str(stderr)


def _answer_show_info(api: HAProxyApi, response: str) -> None:
    async def fake_send(cmd: str) -> str:
        assert cmd == "show info"
        return response

    api._send_socket_command = fake_send


class TestWaitForHapAvailability:
    def test_rejects_answer_from_previous_socket_owner(self, api, tmp_path):
        """Readiness requires the answering pid to be the spawn itself, not
        whichever previous worker still owns the socket path."""
        stdout, stderr = _make_stream_files(tmp_path, "fd transfer failed")
        # The socket answers, but from the OLD worker (pid 111).
        _answer_show_info(api, "Name: HAProxy\nPid: 111\nUptime: 1d\n")
        proc = FakeProc(pid=222, stdout_path=stdout, stderr_path=stderr)

        with pytest.raises(RuntimeError, match="did not take over") as exc_info:
            asyncio.run(api._wait_for_hap_availability(proc, timeout_s=1))

        # The spawn's stderr is surfaced at failure time.
        assert "fd transfer failed" in str(exc_info.value)

    def test_passes_when_answering_pid_matches(self, api, tmp_path):
        stdout, stderr = _make_stream_files(tmp_path)
        _answer_show_info(api, "Name: HAProxy\nPid: 222\nUptime: 0d\n")
        proc = FakeProc(pid=222, stdout_path=stdout, stderr_path=stderr)

        asyncio.run(api._wait_for_hap_availability(proc, timeout_s=1))

    def test_crashed_spawn_raises_with_stderr(self, api, tmp_path):
        stdout, stderr = _make_stream_files(tmp_path, "cannot bind socket")
        _answer_show_info(api, "Name: HAProxy\nPid: 111\n")
        proc = FakeProc(pid=222, returncode=1, stdout_path=stdout, stderr_path=stderr)

        with pytest.raises(RuntimeError, match="crashed during startup"):
            asyncio.run(api._wait_for_hap_availability(proc, timeout_s=1))


class TestStartAndWaitForHaproxy:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("cancel", [True, False], ids=["cancel", "error"])
    async def test_failed_readiness_reaps_child(self, api, monkeypatch, cancel):
        # Exercise real subprocess and log-file handling without requiring HAProxy.
        exec_process = asyncio.create_subprocess_exec

        async def spawn(*args, **kwargs):
            return await exec_process(
                sys.executable, "-c", "import time; time.sleep(60)", **kwargs
            )

        started = asyncio.get_running_loop().create_future()

        async def wait_for_readiness(proc, timeout_s):
            started.set_result(proc)
            if cancel:
                await asyncio.Future()
            raise RuntimeError("readiness failed")

        monkeypatch.setattr(
            "ray.serve._private.haproxy.get_haproxy_binary", lambda: "haproxy"
        )
        monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
        monkeypatch.setattr(api, "_wait_for_hap_availability", wait_for_readiness)
        task = asyncio.create_task(api._start_and_wait_for_haproxy())
        proc = await asyncio.wait_for(started, timeout=5)
        try:
            if cancel:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                with pytest.raises(RuntimeError, match="readiness failed"):
                    await task

            assert proc.returncode not in (None, 0)
            assert list(api._retired_logs) == [(proc._stdout_path, proc._stderr_path)]
        finally:
            # Don't leak the test child if the regression comes back.
            if proc.returncode is None:
                proc.kill()
            await proc.wait()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure", [asyncio.CancelledError, RuntimeError])
    async def test_exit_race_and_cancellation_during_reap(
        self, api, monkeypatch, failure
    ):
        proc = Mock(returncode=None)
        proc.kill.side_effect = ProcessLookupError
        waiting = asyncio.Event()
        exited = asyncio.Event()

        async def wait():
            waiting.set()
            await exited.wait()
            proc.returncode = 1
            return proc.returncode

        proc.wait = wait
        monkeypatch.setattr(
            "ray.serve._private.haproxy.get_haproxy_binary", lambda: "haproxy"
        )
        monkeypatch.setattr(
            asyncio, "create_subprocess_exec", AsyncMock(return_value=proc)
        )
        monkeypatch.setattr(
            api, "_wait_for_hap_availability", AsyncMock(side_effect=failure)
        )
        task = asyncio.create_task(api._start_and_wait_for_haproxy())
        await asyncio.wait_for(waiting.wait(), timeout=5)
        task.cancel()
        await asyncio.sleep(0)
        assert not api._retired_logs
        exited.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        proc.kill.assert_called_once_with()
        assert proc.returncode == 1
        assert list(api._retired_logs) == [(proc._stdout_path, proc._stderr_path)]


class TestGetRunningPid:
    @pytest.mark.parametrize(
        "response,expected",
        [
            ("Name: HAProxy\nVersion: 2.8\nPid: 4242\nUptime: 0d\n", 4242),
            ("Name: HAProxy\nPid: not-a-pid\n", None),
            ("Name: HAProxy\nVersion: 2.8\n", None),
        ],
    )
    def test_parses_show_info(self, api, response, expected):
        _answer_show_info(api, response)
        assert asyncio.run(api._get_running_pid()) == expected

    def test_returns_none_when_socket_unavailable(self, api):
        async def fake_send(cmd: str) -> str:
            raise RuntimeError("socket does not exist")

        api._send_socket_command = fake_send
        assert asyncio.run(api._get_running_pid()) is None


class TestIsOurHaproxy:
    """`_is_our_haproxy` keeps a recycled `-sf` signal from hitting an unrelated
    process: only pids whose /proc cmdline still carries our config path pass."""

    @pytest.mark.skipif(
        not sys.platform.startswith("linux"), reason="/proc is Linux-only"
    )
    def test_true_when_cmdline_matches(self, api):
        # Point config_file_path at a real token in this process's cmdline.
        with open(f"/proc/{os.getpid()}/cmdline", "rb") as f:
            argv = [t for t in f.read().split(b"\0") if t]
        api.config_file_path = argv[0].decode()
        assert api._is_our_haproxy(os.getpid()) is True

    @pytest.mark.skipif(
        not sys.platform.startswith("linux"), reason="/proc is Linux-only"
    )
    def test_false_when_cmdline_does_not_match(self, api):
        api.config_file_path = "/tmp/not-in-any-cmdline/haproxy.cfg"
        assert api._is_our_haproxy(os.getpid()) is False

    def test_false_for_nonexistent_pid(self, api):
        # Missing /proc entry (or any non-Linux platform) -> OSError -> False.
        api.config_file_path = "/tmp/whatever/haproxy.cfg"
        assert api._is_our_haproxy(2_000_000_000) is False


class TestCountHaproxyProcesses:
    """`count_haproxy_processes` scans /proc for processes whose cmdline carries
    our config path, so the count spans live, draining, and leaked workers."""

    @pytest.mark.skipif(
        not sys.platform.startswith("linux"), reason="/proc is Linux-only"
    )
    def test_counts_matching_processes(self, api):
        # Point config_file_path at a real token in this process's cmdline so at
        # least this process is counted.
        with open(f"/proc/{os.getpid()}/cmdline", "rb") as f:
            argv = [t for t in f.read().split(b"\0") if t]
        api.config_file_path = argv[0].decode()
        assert api.count_haproxy_processes() >= 1

    @pytest.mark.skipif(
        not sys.platform.startswith("linux"), reason="/proc is Linux-only"
    )
    def test_returns_zero_when_no_match(self, api):
        api.config_file_path = "/tmp/not-in-any-cmdline/haproxy.cfg"
        assert api.count_haproxy_processes() == 0


def test_import_serve_does_not_require_jinja2():
    """A plain `import ray.serve` must not require jinja2 (issue #65507).

    jinja2 is only needed when HAProxy mode actually renders its config, so
    haproxy.py must import it lazily; a module-scope import breaks
    `import ray.serve` on installs that don't have jinja2.
    """
    code = textwrap.dedent(
        """
        import importlib.abc, sys

        class BlockJinja(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path=None, target=None):
                if fullname == "jinja2" or fullname.startswith("jinja2."):
                    raise ModuleNotFoundError("No module named 'jinja2'")

        sys.meta_path.insert(0, BlockJinja())
        import ray.serve
        import ray.serve._private.controller
        """
    )
    subprocess.check_call([sys.executable, "-c", code])


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
