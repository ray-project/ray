"""A container of Ray's own in each sandbox VM, for work no agent call does.

kata-agent signals only the process it started for a command, so a command
that timed out could leave its children running, and it reports no PID to
find them by. The system container runs the guest image's own userland (bash,
coreutils, procps), never anything from the sandbox's image, and shares the
sandbox container's PID namespace, so it can see and kill the sandbox's
processes. Its init bounds the inodes the guest caches (``INIT_SCRIPT``); the
backend execs into it when it needs it.

Every command the backend runs in the sandbox carries ``EXEC_ID_ENV`` in its
environment, which its children inherit, so the system container can find a
command's processes by it, the way gVisor finds them by their session.
"""

from typing import Any, Dict, List

from ray.experimental.sandbox.backend.vm.vmm import MAX_GUEST_INODES

# The container's ID in the guest.
CONTAINER_ID = "ray-system"

# The environment variable every sandbox command carries, set to its exec ID.
EXEC_ID_ENV = "RAY_SANDBOX_EXEC_ID"

_PATH = "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

# What the container needs, and no more: to signal processes of any user, and
# to read their /proc entries.
_CAPABILITIES = ["CAP_KILL", "CAP_SYS_PTRACE", "CAP_DAC_READ_SEARCH"]

# The container's init: twice a second, drops the inodes the guest caches and
# doesn't use once it holds more than $1. For each one, virtiofsd holds a file
# open on the node, which pins about 4 KB there, outside the guest's memory
# and unknown to its kernel, which would cache them until its own memory runs
# short. If the sandbox uses more than $1 itself, the next drop waits until
# it holds half as many again, so this doesn't keep dropping for nothing.
#
# The read is a sleep: nothing writes to the FIFO, and a sleep process would
# take a fork each time.
INIT_SCRIPT = r"""
mkfifo /tmp/tick && exec 3<> /tmp/tick || exec sleep infinity
limit=$1
while true; do
    read -r -t 0.5 -u 3
    read -r inodes unused < /proc/sys/fs/inode-nr
    if [ "$inodes" -gt "$limit" ]; then
        echo 2 > /proc/sys/vm/drop_caches
        read -r inodes unused < /proc/sys/fs/inode-nr
        limit=$((inodes * 3 / 2))
    fi
    [ "$inodes" -lt "$1" ] && limit=$1
done
"""

# How many times the kill lists and kills a command's processes, as the gVisor
# backend does: a process can start another between a listing and its kill.
KILL_ROUNDS = 5

# Kills every process of one command: each process whose environment carries
# its marker, and every descendant of one, which covers children that left
# the command's session or cleared their environment while their parent
# lived. The backend freezes the sandbox container around it, so nothing
# starts or exits while it lists and kills. It forks nothing per process:
# with a fork bomb's thousands of processes, a fork each would take seconds.
# $1 is the marker, $2 the number of rounds.
KILL_SCRIPT = r"""
marker="$1"
for round in $(seq "$2"); do
    declare -A parent=() marked=()
    for dir in /proc/[0-9]*; do
        pid=${dir#/proc/}
        read -r stat < "$dir/stat" 2>/dev/null || continue
        # The fields after the command name, which can hold spaces and parens.
        fields=(${stat##*) })
        parent[$pid]=${fields[1]}
        {
            while IFS= read -r -d '' entry; do
                if [ "$entry" = "$marker" ]; then
                    marked[$pid]=1
                    break
                fi
            done < "$dir/environ"
        } 2>/dev/null
    done
    # Add descendants until nothing changes.
    changed=1
    while [ "$changed" = 1 ]; do
        changed=0
        for pid in "${!parent[@]}"; do
            if [ -z "${marked[$pid]}" ] && [ -n "${marked[${parent[$pid]}]}" ]; then
                marked[$pid]=1
                changed=1
            fi
        done
    done
    [ "${#marked[@]}" = 0 ] && exit 0
    kill -KILL "${!marked[@]}" 2>/dev/null
    unset parent marked
done
"""


def spec() -> Dict[str, Any]:
    """The OCI spec of the system container, whose root is the guest's own.

    The agent binds the guest's root filesystem as the container's, read
    only. The container shares the guest's network, and the sandbox
    container's PID namespace through the sandbox's shared one.
    """
    caps = {
        cap_set: list(_CAPABILITIES)
        for cap_set in ("bounding", "effective", "permitted")
    }
    return {
        "ociVersion": "1.0.0",
        "process": {
            "user": {"uid": 0, "gid": 0},
            "args": [
                "/usr/bin/bash",
                "-c",
                INIT_SCRIPT,
                CONTAINER_ID,
                str(MAX_GUEST_INODES),
            ],
            "env": [_PATH],
            "cwd": "/",
            "capabilities": caps,
            "noNewPrivileges": True,
        },
        "root": {"path": "/", "readonly": True},
        "hostname": "",
        "mounts": [
            {"destination": "/proc", "type": "proc", "source": "proc"},
            {"destination": "/dev", "type": "tmpfs", "source": "tmpfs"},
            {"destination": "/tmp", "type": "tmpfs", "source": "tmpfs"},
            {
                "destination": "/sys",
                "type": "sysfs",
                "source": "sysfs",
                "options": ["nosuid", "noexec", "nodev", "ro"],
            },
        ],
        "linux": {
            "namespaces": [
                {"type": "pid"},
                {"type": "ipc"},
                {"type": "uts"},
                {"type": "mount"},
            ],
        },
    }


def kill_process(exec_id: str) -> Dict[str, Any]:
    """The OCI process that kills every process of the command ``exec_id``."""
    return _process(
        [
            "/usr/bin/bash",
            "-c",
            KILL_SCRIPT,
            "ray-kill",
            f"{EXEC_ID_ENV}={exec_id}",
            str(KILL_ROUNDS),
        ]
    )


def sync_process() -> Dict[str, Any]:
    """The OCI process that flushes the writes the guest caches for the
    sandbox's root filesystem to the share.

    Only that filesystem, through the root of the sandbox container's init:
    a plain sync reaches every filesystem of the share, and virtiofsd syncs
    each one's on the node, its whole disk among them, which waits out every
    write anyone on the node left unwritten. The root filesystem's overlay
    is volatile, so its own sync costs the node nothing.
    """
    return _process(["/usr/bin/sync", "--file-system", "/proc/1/root"])


def drop_inodes_process() -> Dict[str, Any]:
    """The OCI process that drops the inodes the guest caches and doesn't use,
    which a checkpoint would save, and a restore look up again, one by one."""
    return _process(
        ["/usr/bin/bash", "-c", "echo 2 > /proc/sys/vm/drop_caches", "ray-drop"]
    )


def _process(args: List[str]) -> Dict[str, Any]:
    caps = {
        cap_set: list(_CAPABILITIES)
        for cap_set in ("bounding", "effective", "permitted")
    }
    return {
        "user": {"uid": 0, "gid": 0},
        "args": args,
        "env": [_PATH],
        "cwd": "/",
        "capabilities": caps,
        "noNewPrivileges": True,
    }
