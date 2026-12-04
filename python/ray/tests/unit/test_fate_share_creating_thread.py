import os
import queue
import signal
import subprocess
import sys
import threading
from pathlib import Path
from unittest.mock import Mock

import pytest

from ray._common.test_utils import wait_for_condition
from ray._private import ray_constants, services

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux PDEATHSIG")


def launcher_command(command):
    launcher = str(Path(services.__file__).with_name("fate_share_exec.py"))
    return [
        sys.executable,
        "-I",
        "-S",
        launcher,
        str(os.getpid()),
        str(threading.get_native_id()),
        *command,
    ]


def test_start_ray_process_passes_creating_thread(monkeypatch):
    popen = Mock()
    monkeypatch.setattr(services, "ConsolePopen", popen)
    command = [sys.executable, "-c", "pass"]
    services.start_ray_process(
        command, ray_constants.PROCESS_TYPE_RAY_CLIENT_SERVER, fate_share=True
    )
    assert popen.call_args.args[0] == launcher_command(command)
    assert "preexec_fn" not in popen.call_args.kwargs


def test_live_creator_execs_command_with_same_pid():
    with subprocess.Popen(
        launcher_command(
            [sys.executable, "-I", "-S", "-c", "import os; print(os.getpid())"]
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as process:
        stdout, stderr = process.communicate(timeout=10)
        assert process.returncode == 0, stderr
        assert int(stdout.strip()) == process.pid


def test_thread_death_before_launcher_does_not_run_target(tmp_path):
    children = queue.Queue()
    release = threading.Event()
    marker = tmp_path / "executed"
    bootstrap = (
        "import os,signal,sys; os.kill(os.getpid(),signal.SIGSTOP); "
        "os.execv(sys.executable,[sys.executable,'-I','-S',*sys.argv[1:]])"
    )
    target = [
        sys.executable,
        "-I",
        "-S",
        "-c",
        f"from pathlib import Path; Path({str(marker)!r}).write_text('ran')",
    ]

    def owner():
        command = launcher_command(target)
        child = subprocess.Popen(
            [sys.executable, "-I", "-S", "-c", bootstrap, *command[3:]],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        children.put((child, threading.get_native_id()))
        release.wait(timeout=10)

    thread = threading.Thread(target=owner)
    thread.start()
    child, tid = children.get(timeout=10)
    try:
        _, status = os.waitpid(child.pid, os.WUNTRACED)
        assert os.WIFSTOPPED(status)
        release.set()
        thread.join(timeout=5)
        assert not thread.is_alive()
        wait_for_condition(
            lambda: not Path(f"/proc/{os.getpid()}/task/{tid}").exists(),
            timeout=5,
            retry_interval_ms=1,
        )
        os.kill(child.pid, signal.SIGCONT)
        _, stderr = child.communicate(timeout=10)
        assert child.returncode == 1, stderr
        assert not marker.exists()
    finally:
        release.set()
        thread.join(timeout=5)
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)
        child.stdout.close()
        child.stderr.close()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
