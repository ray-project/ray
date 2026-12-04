"""Exec a command that shares the spawning thread's lifetime on Linux.

Usage: python -I -S fate_share_exec.py <parent pid> <parent tid> <command> [args...]
"""
import ctypes
import os
import signal
import sys

PR_SET_PDEATHSIG = 1

if __name__ == "__main__":
    prctl = ctypes.CDLL(None, use_errno=True).prctl
    prctl.restype = ctypes.c_int
    prctl.argtypes = [ctypes.c_int] + [ctypes.c_ulong] * 4
    if prctl(PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "prctl(PR_SET_PDEATHSIG) failed")
    # PDEATHSIG follows the creating thread. If it died before prctl, the child
    # may have been reparented to another thread with the same process PID.
    parent_pid, parent_tid = int(sys.argv[1]), int(sys.argv[2])
    if os.getppid() != parent_pid or not os.path.exists(
        f"/proc/{parent_pid}/task/{parent_tid}"
    ):
        sys.exit(1)
    os.execvp(sys.argv[3], sys.argv[3:])
