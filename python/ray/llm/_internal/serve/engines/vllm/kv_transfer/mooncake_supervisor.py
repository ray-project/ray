"""Supervisor for the Mooncake store's server processes.

Keeps mooncake_master or a node's mooncake_client running, restarting it when it exits.
Standard library only: a node's client supervisor runs as ``python mooncake_supervisor.py``
in its own session, detached from the Ray worker that started it, because Ray kills a
worker's child processes when the worker exits.
"""

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from typing import List, Optional

# A process that exits this many times in a row, each within FAST_EXIT_S, is failing to start.
FAST_EXIT_S = 30
FAST_EXIT_LIMIT = 3
# The SSD tier shares the node's local disk with container images and other pods. It takes
# at most the free space beyond this share of the disk, so kubelet's disk-pressure eviction
# thresholds (10-15% free) are not reached, and is off below MIN_OFFLOAD_BYTES.
DISK_RESERVE_FRACTION = 0.2
MIN_OFFLOAD_BYTES = 50 * 10**9


def listening(host: str, port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex((host, port)) == 0


def alive(pid) -> bool:
    if not isinstance(pid, int):
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    # A zombie still answers signal 0.
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().split(") ", 1)[1][0] != "Z"
    except OSError:
        return False


def log_tail(path: str, size: int = 2000) -> str:
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            f.seek(max(0, f.tell() - size))
            return f.read().decode(errors="replace")
    except OSError:
        return ""


def write_json(path: str, value: dict) -> None:
    with tempfile.NamedTemporaryFile("w", dir=os.path.dirname(path), delete=False) as f:
        json.dump(value, f)
    os.replace(f.name, path)


def read_json(path: str) -> Optional[dict]:
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def wait_listening(
    host: str, port: int, timeout_s: float, status: str, log: str, what: str
) -> None:
    """Wait for host:port to accept connections. Fails early when the supervisor reports
    repeated fast exits or is gone."""
    deadline = time.monotonic() + timeout_s
    while not listening(host, port):
        state = read_json(status) or {}
        failing = state.get("fast_exits", 0) >= FAST_EXIT_LIMIT
        if failing:
            reason = f"exited {state.get('fast_exits')} times (last code {state.get('last_exit')})"
        elif not alive(state.get("pid")):
            reason = "supervisor is not running"
        elif time.monotonic() > deadline:
            reason = f"did not listen within {timeout_s:.0f} s"
        else:
            time.sleep(1)
            continue
        raise RuntimeError(f"{what} on {host}:{port} {reason}:\n{log_tail(log)}")


class Supervisor:
    """Keeps a server process running on host:port, restarting it when it exits.

    ``previous_pid`` is a server an earlier supervisor started, which may outlive it. It is
    killed first, so the port is free and the server runs with this supervisor's command.
    ``offload`` sizes the server's SSD tier at each start: ``path`` and ``size_bytes``.
    """

    def __init__(
        self,
        argv: List[str],
        host: str,
        port: int,
        log: str,
        status: str,
        offload: Optional[dict] = None,
        identity: str = "",
        previous_pid: Optional[int] = None,
    ):
        # The server inherits this process's environment, which is never written to the spec.
        self.argv, self.host, self.port = argv, host, port
        self.log, self.status, self.offload = log, status, offload
        self.process: Optional[subprocess.Popen] = None
        self.previous_pid = previous_pid
        self.state = {
            "pid": os.getpid(),
            "identity": identity,
            "restarts": 0,
            "fast_exits": 0,
        }

    def _command(self):
        """The command and environment for the next start. The SSD tier is emptied (a new
        process cannot use the previous one's files) and sized to the disk's free space."""
        if not self.offload:
            return self.argv, None
        path = self.offload["path"]
        shutil.rmtree(path, ignore_errors=True)
        os.makedirs(path)
        disk = shutil.disk_usage(path)
        size = min(
            int(self.offload["size_bytes"]),
            disk.free - int(disk.total * DISK_RESERVE_FRACTION),
        )
        self._record(offload_bytes=max(size, 0), disk_free_bytes=disk.free)
        if size < MIN_OFFLOAD_BYTES:
            return self.argv + ["--enable_offload=false"], None
        env = {
            **os.environ,
            "MOONCAKE_OFFLOAD_FILE_STORAGE_PATH": path,
            # The bucket backend, Mooncake's default, reads this one. Unset, it fills 90%
            # of the disk.
            "MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE": str(size),
        }
        return self.argv + ["--enable_offload=true"], env

    def _record(self, **changes) -> None:
        self.state.update(changes)
        write_json(self.status, self.state)

    def run(self) -> None:
        self._record()
        if alive(self.previous_pid):
            os.kill(self.previous_pid, signal.SIGKILL)
        deadline = time.monotonic() + 30
        while listening(self.host, self.port) and time.monotonic() < deadline:
            time.sleep(1)
        backoff = 1.0
        while True:
            argv, env = self._command()
            started = time.monotonic()
            with open(self.log, "ab") as log:
                self.process = subprocess.Popen(
                    argv, env=env, stdout=log, stderr=subprocess.STDOUT
                )
            self._record(child_pid=self.process.pid)
            code = self.process.wait()
            self.process = None
            fast = time.monotonic() - started < FAST_EXIT_S
            self._record(
                restarts=self.state["restarts"] + 1,
                last_exit=code,
                fast_exits=self.state["fast_exits"] + 1 if fast else 0,
            )
            backoff = min(backoff * 2, 30.0) if fast else 1.0
            time.sleep(backoff)

    def stop(self, *_) -> None:
        if self.process is not None:
            self.process.terminate()
            try:
                self.process.wait(10)
            except subprocess.TimeoutExpired:
                self.process.kill()
        sys.exit(0)


def spawn(spec_path: str) -> None:
    """Starts a supervisor for the spec that is not a descendant of this process.

    Ray kills a worker's child processes when the worker exits, so the supervisor is started
    by a short-lived intermediate process, which exits and leaves it reparented, in its own
    session.
    """
    subprocess.run(
        [sys.executable, os.path.abspath(__file__), "spawn", spec_path],
        check=True,
        timeout=30,
    )


def _start_detached(spec_path: str) -> None:
    subprocess.Popen(
        [sys.executable, os.path.abspath(__file__), "supervise", spec_path],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        close_fds=True,
    )


def _supervise(spec_path: str) -> None:
    supervisor = Supervisor(**read_json(spec_path))
    signal.signal(signal.SIGTERM, supervisor.stop)
    supervisor.run()


if __name__ == "__main__":
    {"spawn": _start_detached, "supervise": _supervise}[sys.argv[1]](sys.argv[2])
