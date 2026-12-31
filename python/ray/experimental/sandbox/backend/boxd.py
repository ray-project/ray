"""Sandbox backend on boxd machines.

``BoxdSandboxBackend`` runs each ``SandboxRuntime`` sandbox in its own boxd
machine (https://boxd.sh/?ref=ray), a microVM with its own kernel, instead of
in gVisor on the Ray node. Select it with ``RAY_SANDBOX_BACKEND=boxd`` or
``SandboxRuntime(backend="boxd")``. It needs the ``boxd`` Python package,
which Ray does not install::

    pip install boxd

The SDK is imported only when the backend is built, so importing
``ray.experimental.sandbox`` and the default gVisor backend never import it.

Each sandbox is one isolated machine that runs the sandbox's image as a
Docker container. The container's main process is ``sleep infinity``, as on
gVisor, and commands run in it with ``docker exec``, so processes that one
command starts keep running for the next. ``checkpoint()`` saves a snapshot
of the machine's memory and disk, running processes included, and
``restore()`` creates a new machine from it. ``pause()`` and ``resume()``
suspend and resume the machine. Configuration, supported options and the
differences from gVisor are documented in ``doc/source/core/sandboxes.md``,
section "boxd backend".
"""

import base64
import importlib
import importlib.util
import json
import logging
import math
import os
import posixpath
import re
import shutil
import threading
import time
import types
import urllib.parse
import uuid
from typing import Any, Dict, List, Mapping, Optional, Tuple, Union

from ray.experimental.sandbox.backend.base import (
    BaseSandboxBackend,
    ExecResult,
    SandboxStatus,
    refuse_unsafe_checkpoint_dir,
)
from ray.experimental.sandbox.backend.checkpoint_utils import (
    CheckpointPath,
    create_manifest,
)
from ray.experimental.sandbox.config import (
    DOCKER_DEFAULT_CAPABILITIES,
    SandboxConfig,
    default_public_dns,
    normalize_cidr_allowlist,
    parse_memory_bytes,
)
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxExecError,
    SandboxNotFoundError,
    SandboxTimeoutError,
)

logger = logging.getLogger(__name__)

HANDLE_SCHEME = "boxd://"
MANIFEST = "manifest.json"
DEFAULT_SHELL = "/bin/bash"
DEFAULT_NAME_PREFIX = "ray-sandbox-"
DEFAULT_RPC_TIMEOUT_S = 120.0
SDK_MISSING_MESSAGE = "pip install boxd to use the boxd sandbox backend"
# Test hook, not a supported setting: ``package.module:attr``, a callable that
# takes the settings and returns a client to use instead of ``boxd.Boxd``.
_CLIENT_FACTORY_ENV = "_RAY_BOXD_CLIENT_FACTORY"
# The container that holds the sandbox, inside its machine.
CONTAINER = "ray-sandbox"
# The label every sandbox machine carries.
SANDBOX_LABEL = "ray-sandbox"
# Machine sizes, as (vCPUs, GiB of memory).
SIZES = ((1, 4), (2, 8), (4, 16), (8, 32))
# Memory of a machine that its own system and Docker keep.
_MACHINE_RESERVED_BYTES = 512 * 1024 * 1024
# Extra seconds a call waits past a command's own timeout, so that the
# machine reports the timeout itself.
_EXEC_GRACE_S = 30.0
# Exit status of a timed-out command, followed on stderr by the marker.
_TIMEOUT_STATUS = 124
_TIMEOUT_MARKER = "ray-sandbox-timeout:"
# Exit status of a call whose container isn't running, and its marker.
_GONE_STATUS = 125
_GONE_MARKER = "ray-sandbox-gone:"
# The variable that marks a command's processes, so a timeout can kill them.
EXEC_ID_ENV = "RAY_SANDBOX_EXEC_ID"

# Capabilities that let a container's process act on its machine, and so
# leave a network="public" sandbox's egress ruleset behind.
_ESCAPE_CAPABILITIES = (
    "NET_ADMIN",
    "SYS_ADMIN",
    "SYS_MODULE",
    "SYS_PTRACE",
    "SYS_RAWIO",
    "DAC_READ_SEARCH",
    "BPF",
)
# The names of the snapshots that checkpoints save; delete_checkpoint deletes
# no other snapshot.
_CHECKPOINT_NAME = re.compile(r"(^|-)ckpt-[0-9a-f]{12}$")

# Options the backend can't honor; None (or {} or 0) means "not set".
_UNSUPPORTED = ("mounts", "gpu_ids")
# Options that are logged once and otherwise ignored, with their defaults.
_IGNORED = {"rootless": True}
# The config that a checkpoint carries to its restores.
_CARRIED = (
    "image",
    "shell",
    "env",
    "workdir",
    "cpu",
    "memory",
    "network",
    "dns",
    "cidr_allowlist",
    "capabilities",
    "oom_score_adj",
)
# Options a restore can't change, since the checkpointed container has them.
_FIXED_ON_RESTORE = ("network", "dns", "capabilities", "oom_score_adj")

# Machine status -> sandbox status. Others are PENDING.
_STATUS = {
    "running": SandboxStatus.RUNNING,
    "migrating": SandboxStatus.RUNNING,
    "suspended": SandboxStatus.PAUSED,
    "hibernated": SandboxStatus.PAUSED,
    "stopped": SandboxStatus.TERMINATED,
    "destroyed": SandboxStatus.TERMINATED,
    "failed": SandboxStatus.ERROR,
}

# The helper that runs on the machine for every container operation. Its first
# argument names the operation; the image never needs more than what gVisor's
# backend needs (sleep, and sh, tee, cat, mkdir and dirname for files). A
# command or write whose container isn't running ends with exit status 125 and
# a marker on stderr that holds the call's own id, so no output of the command
# itself can be mistaken for it.
_HELPER = r"""
set -u
c=ray-sandbox
op=$1
shift
kill_marked() {
    # Kill every process that carries the command's id, until none is left.
    for _ in 1 2 3 4 5; do
        n=$(sudo -n sh -c 'n=0; for e in /proc/[0-9]*/environ; do
            if grep -qzx "RAY_SANDBOX_EXEC_ID=$1" "$e" 2>/dev/null; then
                p=${e#/proc/}; kill -KILL "${p%/environ}" 2>/dev/null; n=$((n+1))
            fi
        done; echo $n' sh "$1")
        [ "$n" = 0 ] && return 0
        sleep 0.1
    done
}
gone_if_stopped() {
    # gone_if_stopped <id> <status>: exit 125 with the marker when the
    # container isn't running, else exit with the status.
    if [ "$2" != 0 ] && \
        [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" != true ]; then
        printf '\nray-sandbox-gone:%s\n' "$1" >&3
        exit 125
    fi
    exit "$2"
}
exec 3>&2
case $op in
run)
    # run <image> <docker run options...>
    img=$1
    shift
    if ! docker image inspect "$img" >/dev/null 2>&1; then
        docker pull -q "$img" >/dev/null || exit 70
    fi
    docker run -d --name "$c" --init "$@" --entrypoint sleep "$img" infinity \
        >/dev/null || exit 71
    docker inspect -f '{{.Config.WorkingDir}}' "$c"
    ;;
exec)
    # exec <id> <timeout seconds, 0 for none> <combine 0|1> <docker exec args...>
    id=$1 t=$2 combine=$3
    shift 3
    if [ "$combine" = 1 ]; then exec 2>&1; fi
    if [ "$t" = 0 ]; then
        docker exec "$@"
        gone_if_stopped "$id" $?
    fi
    flag=/tmp/ray-sandbox-exec-$id.timeout
    docker exec "$@" &
    pid=$!
    (sleep "$t" && : >"$flag" && kill -KILL "$pid") >/dev/null 2>&1 </dev/null &
    timer=$!
    wait "$pid"
    rc=$?
    pkill -P "$timer" >/dev/null 2>&1
    kill "$timer" >/dev/null 2>&1
    if [ -e "$flag" ]; then
        rm -f "$flag"
        kill_marked "$id"
        printf '\nray-sandbox-timeout:%s\n' "$id" >&3
        exit 124
    fi
    gone_if_stopped "$id" $rc
    ;;
kill)
    # kill <id>: the processes of a command whose caller gave up.
    kill_marked "$1"
    ;;
write)
    # write <id> <machine file> <append 0|1> <path> <docker exec options...>
    id=$1 src=$2 append=$3 path=$4
    shift 4
    if [ "$append" = 0 ]; then
        dest=$path
        if [ "$dest" = - ]; then dest=./-; fi
        if docker exec -i "$@" "$c" tee -- "$dest" <"$src" >/dev/null 2>&1; then
            rm -f "$src"
            exit 0
        fi
        script='mkdir -p -- "$(dirname -- "$1")" && cat > "$1"'
    else
        script='mkdir -p -- "$(dirname -- "$1")" && cat >> "$1"'
    fi
    docker exec -i "$@" "$c" /bin/sh -c "$script" -- "$path" <"$src" >/dev/null
    rc=$?
    rm -f "$src"
    gone_if_stopped "$id" $rc
    ;;
state)
    docker inspect -f '{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}' "$c"
    ;;
egress)
    # egress <nft ruleset>: replace the container's egress ruleset.
    pid=$(docker inspect -f '{{.State.Pid}}' "$c") || exit 1
    printf '%s' "$1" | sudo -n nsenter -t "$pid" -n nft -f -
    ;;
update)
    # update <docker update options...>
    docker update "$@" "$c" >/dev/null
    ;;
*)
    echo "unknown operation $op" >&2
    exit 2
    ;;
esac
"""


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


def _parse_pairs(text: str) -> Dict[str, str]:
    out = {}
    for raw in text.replace("\n", ",").split(","):
        item = raw.strip()
        if not item:
            continue
        key, sep, value = item.partition("=")
        if not sep or not key.strip():
            raise ValueError(f"expected key=value, got {item!r}")
        out[key.strip()] = value.strip()
    return out


def parse_size(size: str) -> Tuple[int, int]:
    """Parse a machine size such as ``2x8`` into (vCPUs, GiB).

    Args:
        size: One of ``1x4``, ``2x8``, ``4x16``, ``8x32``.

    Returns:
        The size as (vCPUs, GiB).

    Raises:
        ValueError: If ``size`` isn't one of them.
    """
    try:
        vcpu, _, gib = size.strip().lower().partition("x")
        parsed = (int(vcpu), int(gib))
    except ValueError:
        parsed = None
    if parsed not in SIZES:
        raise ValueError(
            f"RAY_BOXD_SIZE must be one of "
            f"{', '.join(f'{v}x{g}' for v, g in SIZES)}, not {size!r}"
        )
    return parsed


def pick_size(
    cpu: float, memory: Union[str, int, float], minimum: Optional[Tuple[int, int]]
) -> Optional[Tuple[int, int]]:
    """The smallest machine size that holds a sandbox's ``cpu`` and ``memory``.

    Args:
        cpu: The sandbox's CPU limit; zero means none.
        memory: The sandbox's memory limit; zero means none.
        minimum: The smallest size to use (``RAY_BOXD_SIZE``), if any.

    Returns:
        The size as (vCPUs, GiB), or None (the org's default size) when
        nothing is asked for and there is no minimum.

    Raises:
        ValueError: If no machine size holds the limits.
    """
    memory_bytes = parse_memory_bytes(memory) or 0
    if not cpu and not memory_bytes:
        return minimum
    for vcpu, gib in SIZES:
        if minimum is not None and (vcpu, gib) < minimum:
            continue
        if vcpu >= cpu and gib * 2**30 - _MACHINE_RESERVED_BYTES >= memory_bytes:
            return (vcpu, gib)
    largest_v, largest_g = SIZES[-1]
    raise ValueError(
        f"no boxd machine size holds cpu={cpu} and memory={memory!r}: the "
        f"largest is {largest_v} vCPUs and {largest_g} GiB, of which a sandbox "
        f"gets at most {largest_g * 2**30 - _MACHINE_RESERVED_BYTES} bytes"
    )


def _read_api_key(e: Mapping[str, str]) -> Optional[str]:
    path = e.get("RAY_BOXD_API_KEY_FILE")
    if path:
        with open(path, encoding="utf-8") as f:
            return f.read().strip() or None
    # The SDK reads BOXD_API_KEY itself when none is passed.
    return None


class BoxdSettings:
    """Configuration of the boxd backend; ``from_env`` reads it."""

    def __init__(
        self,
        *,
        api_key: Optional[str] = None,
        org: Optional[str] = None,
        region: Optional[str] = None,
        snapshot: Optional[str] = None,
        size: Optional[str] = None,
        labels: Optional[Dict[str, str]] = None,
        name_prefix: str = DEFAULT_NAME_PREFIX,
        rpc_timeout: float = DEFAULT_RPC_TIMEOUT_S,
        client_factory: Optional[str] = None,
    ):
        self.api_key = api_key or None
        self.org = org or None
        self.region = region or None
        self.snapshot = snapshot or None
        self.size = parse_size(size) if size else None
        self.labels = dict(labels or {})
        self.name_prefix = name_prefix
        self.rpc_timeout = float(rpc_timeout)
        if not (math.isfinite(self.rpc_timeout) and self.rpc_timeout > 0):
            raise ValueError(
                "RAY_BOXD_RPC_TIMEOUT_S must be a positive number of seconds, "
                f"not {rpc_timeout!r}"
            )
        self.client_factory = client_factory

    @classmethod
    def from_env(cls, environ: Optional[Mapping[str, str]] = None) -> "BoxdSettings":
        """Read the settings from ``environ`` (default ``os.environ``)."""
        e = os.environ if environ is None else environ
        return cls(
            api_key=_read_api_key(e),
            org=e.get("RAY_BOXD_ORG") or None,
            region=e.get("RAY_BOXD_REGION") or None,
            snapshot=e.get("RAY_BOXD_SNAPSHOT") or None,
            size=e.get("RAY_BOXD_SIZE") or None,
            labels=_parse_pairs(e.get("RAY_BOXD_LABELS") or ""),
            name_prefix=e.get("RAY_BOXD_NAME_PREFIX") or DEFAULT_NAME_PREFIX,
            rpc_timeout=float(e.get("RAY_BOXD_RPC_TIMEOUT_S") or DEFAULT_RPC_TIMEOUT_S),
            client_factory=e.get(_CLIENT_FACTORY_ENV) or None,
        )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _error_name(err: BaseException) -> str:
    return type(err).__name__


def _is_not_found(err: BaseException) -> bool:
    return any(c.__name__ == "NotFoundError" for c in type(err).__mro__)


def _is_conflict(err: BaseException) -> bool:
    return any(c.__name__ == "ConflictError" for c in type(err).__mro__)


def _is_auth(err: BaseException) -> bool:
    return any(
        c.__name__ in ("AuthenticationError", "PermissionDeniedError")
        for c in type(err).__mro__
    )


def _map_error(err: BaseException, default: type, what: str) -> SandboxError:
    if _is_not_found(err):
        return SandboxNotFoundError(f"{what}: {err}")
    if _is_auth(err):
        return default(
            f"{what}: boxd refused the credentials ({_error_name(err)}: {err}). "
            "Set BOXD_API_KEY (or RAY_BOXD_API_KEY_FILE) to an API key of the "
            "org the sandboxes run in"
        )
    return default(f"{what}: {_error_name(err)}: {err}")


def _check_timeout(timeout: Optional[float]) -> Optional[float]:
    if timeout is None:
        return None
    timeout = float(timeout)
    if math.isnan(timeout):
        raise ValueError("timeout must be a number of seconds, not NaN")
    if math.isinf(timeout) and timeout > 0:
        return None  # no deadline
    return timeout


def _carried(config: Mapping[str, Any]) -> Dict[str, Any]:
    return {k: config[k] for k in _CARRIED if config.get(k) not in (None, {}, "")}


def _make_handle(snapshot: str, config: Mapping[str, Any]) -> str:
    query = {}
    carried = _carried(config)
    if carried:
        blob = base64.urlsafe_b64encode(json.dumps(carried).encode()).decode()
        query["c"] = blob.rstrip("=")
    suffix = f"?{urllib.parse.urlencode(query)}" if query else ""
    return f"{HANDLE_SCHEME}{snapshot}{suffix}"


def _is_handle(checkpoint: str) -> bool:
    """Whether ``checkpoint`` is a ``boxd://`` handle (any case)."""
    return str(checkpoint)[: len(HANDLE_SCHEME)].lower() == HANDLE_SCHEME


def _parse_handle(handle: str) -> Dict[str, Any]:
    malformed = SandboxError(f"Malformed boxd checkpoint handle {handle!r}")
    if not _is_handle(handle):
        raise malformed
    snapshot, _, query = handle[len(HANDLE_SCHEME) :].partition("?")
    if not snapshot or "/" in snapshot:
        raise malformed
    config: Any = {}
    blob = urllib.parse.parse_qs(query).get("c", [""])[0]
    if blob:
        blob += "=" * (-len(blob) % 4)
        try:  # binascii.Error and JSONDecodeError are ValueErrors
            config = json.loads(base64.urlsafe_b64decode(blob.encode()))
        except (ValueError, UnicodeDecodeError):
            raise malformed from None
    if not isinstance(config, dict) or not isinstance(config.get("env") or {}, dict):
        raise malformed
    return {"snapshot": snapshot, "config": config}


def handle_info(handle: str) -> Dict[str, Any]:
    """Return what a ``boxd://`` handle tells a restore that schedules it.

    A handle restores on any node, and carries the checkpointed sandbox's
    ``cpu`` and ``memory`` (None when it had none).

    Args:
        handle: A ``boxd://`` handle, as a string.

    Returns:
        ``{"remote": True, "cpu": ..., "memory": ...}``.
    """
    config = _parse_handle(str(handle))["config"]
    return {"remote": True, "cpu": config.get("cpu"), "memory": config.get("memory")}


def _write_json(path: str, data: Any) -> None:
    tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    # 0600, as gVisor's checkpoint files: the config holds the env vars.
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with open(fd, "w", encoding="utf-8") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def _argv(command: Union[str, List[str]], shell: str) -> List[str]:
    if isinstance(command, str):
        return [shell, "-c", command]
    return [str(part) for part in command]


def _combined_argv(argv: List[str]) -> List[str]:
    """Run ``argv`` with its stderr on its stdout, inside the container.

    ``docker exec`` keeps the two streams apart, so merging them outside the
    container loses their order. As on gVisor, the command writes both to one
    pipe instead.
    """
    return ["/bin/sh", "-c", 'exec "$@" 2>&1', "sh", *argv]


def _nonzero_size(value: Any) -> bool:
    try:
        return bool(parse_memory_bytes(value))
    except (TypeError, ValueError):
        return bool(value)


def _capability_args(capabilities: Optional[List[str]]) -> List[str]:
    """``docker run`` options that set exactly ``capabilities``."""
    if capabilities is None:
        return []
    if set(capabilities) == set(DOCKER_DEFAULT_CAPABILITIES):
        return []  # Docker's own default
    args = ["--cap-drop", "ALL"]
    for cap in capabilities:
        name = str(cap).upper()
        args += ["--cap-add", name if name.startswith("CAP_") else f"CAP_{name}"]
    return args


def _has_capability(capabilities: Optional[List[str]], name: str) -> bool:
    if capabilities is None:
        return False

    def bare(cap: str) -> str:
        cap = str(cap).upper()
        return cap[4:] if cap.startswith("CAP_") else cap

    return any(bare(c) == bare(name) for c in capabilities)


def _capability_set(capabilities: Optional[List[str]]) -> set:
    names = set()
    for cap in capabilities or []:
        name = str(cap).upper()
        names.add(name if name.startswith("CAP_") else f"CAP_{name}")
    return names


def _egress_ruleset(cidrs: List[str], dns: List[str]) -> str:
    """The nftables ruleset of a network="public" sandbox: the same as gVisor's."""
    from ray.experimental.sandbox._internal import egress_guard
    from ray.experimental.sandbox.backend.gvisor import _render_egress_ruleset

    return _render_egress_ruleset(cidrs, dns, denied=egress_guard.always_denied())


class _NoopImageManager:
    """The machine pulls images itself; nothing is cached on the Ray node."""

    images_dir = ""

    def pull_image(self, image: str, timeout_seconds: float = 120.0, **kwargs) -> str:
        return image

    def release_image(self, *args, **kwargs) -> None:
        return None


# ---------------------------------------------------------------------------
# Backend
# ---------------------------------------------------------------------------


class BoxdSandboxBackend(BaseSandboxBackend):
    """Sandbox backend on boxd machines; see the module docstring.

    Thread-safe. Each instance keeps one boxd client per process.

    Args:
        image_manager: Unused; each machine pulls its image itself.
        settings: Configuration; None reads the environment.
    """

    checkpoint_format = "boxd"

    def __init__(
        self,
        image_manager: Optional[Any] = None,
        *,
        settings: Optional[BoxdSettings] = None,
    ):
        super().__init__(image_manager=image_manager or _NoopImageManager())
        self.settings = settings or BoxdSettings.from_env()
        if not self.settings.client_factory:
            if importlib.util.find_spec("boxd") is None:
                raise ImportError(SDK_MISSING_MESSAGE)
        self._lock = threading.Lock()
        self._client: Any = None
        self._client_pid: Optional[int] = None
        # Config of the sandboxes this process created or restored.
        self._meta: Dict[str, Dict[str, Any]] = {}
        self._warned: set = set()

    # --- plumbing ---

    @property
    def client(self) -> Any:
        """The boxd client; a new one after ``os.fork()``."""
        with self._lock:
            if self._client is None or self._client_pid != os.getpid():
                self._client = self._make_client()
                self._client_pid = os.getpid()
            return self._client

    def _make_client(self) -> Any:
        if self.settings.client_factory:
            module, _, attr = self.settings.client_factory.partition(":")
            return getattr(importlib.import_module(module), attr)(self.settings)
        boxd = importlib.import_module("boxd")
        kwargs: Dict[str, Any] = {}
        if self.settings.api_key:
            kwargs["api_key"] = self.settings.api_key
        if self.settings.region:
            kwargs["region"] = self.settings.region
        return boxd.Boxd(timeout=self.settings.rpc_timeout, **kwargs)

    def _warn_once(self, key: str, msg: str, *args: Any) -> None:
        with self._lock:
            if key in self._warned:
                return
            self._warned.add(key)
        logger.warning(msg, *args)

    def _meta_of(self, sandbox_id: str) -> Dict[str, Any]:
        with self._lock:
            return dict(self._meta.get(sandbox_id) or {})

    def _helper(
        self,
        sandbox_id: str,
        op: str,
        *args: str,
        timeout: Optional[float] = None,
    ) -> Any:
        """Run one helper operation on the machine; returns the raw result."""
        return self.client.machines.exec(
            sandbox_id,
            ["bash", "-c", _HELPER, "ray-sandbox", op, *args],
            timeout=timeout,
            encoding="buffer",
        )

    def _new_name(self) -> str:
        return f"{self.settings.name_prefix}{uuid.uuid4().hex[:12]}"

    def _labels(self) -> Dict[str, str]:
        return {**self.settings.labels, SANDBOX_LABEL: "true"}

    def _delete_machine(self, machine_id: str) -> None:
        """Delete a machine this backend just created and can't hand back."""
        try:
            self.client.machines.delete(machine_id)
        except Exception as err:
            if not _is_not_found(err):
                logger.warning(
                    "boxd backend: could not delete machine %s after a failed "
                    "create or restore: %s",
                    machine_id,
                    err,
                )

    def _delete_machine_named(self, name: str) -> None:
        """Delete the machine of a create that failed, if the server made it.

        A create whose answer was lost (a timeout, or a retry that found the
        name taken) can still have made the machine. The name is this
        backend's own, new for each call.
        """
        try:
            machine = self.client.machines.get(name)
        except Exception:
            return  # not made, or not readable: nothing to delete
        self._delete_machine(machine.id)

    def _snapshot_size(self, name: str) -> Optional[Tuple[float, int]]:
        """A snapshot's machine size as (vCPUs, memory bytes), if boxd says."""
        try:
            snap = self.client.snapshots.get(name, org=self.settings.org)
        except Exception as err:
            raise _map_error(err, SandboxError, f"boxd snapshot {name}") from err
        vcpu, memory = getattr(snap, "vcpu", None), getattr(snap, "memory_bytes", None)
        if not vcpu or not memory:
            return None
        return float(vcpu), int(memory)

    @staticmethod
    def _check_fits(
        size: Optional[Tuple[float, int]],
        cpu: Optional[float],
        memory: Optional[Union[str, int, float]],
        error: type,
        what: str,
    ) -> None:
        """Refuse limits that the machine of a snapshot can't hold."""
        if size is None:
            return
        vcpu, memory_bytes = size
        wanted = parse_memory_bytes(memory) or 0
        if (cpu or 0) > vcpu or wanted > memory_bytes - _MACHINE_RESERVED_BYTES:
            raise error(
                f"{what} is a machine of {vcpu:g} vCPUs and {memory_bytes} bytes, "
                f"which can't hold cpu={cpu} and memory={memory!r}"
            )

    def _prepare_machine(self, machine_id: str) -> None:
        """Keep a sandbox's machine awake while idle, as gVisor sandboxes are."""
        self.client.machines.set_auto_hibernate_timeout(machine_id, 0)

    def _close_machine_egress(self, machine_id: str, network: str) -> None:
        """Cut a network="none" sandbox's machine off from every destination.

        Then no process that gets out of the container has a network either.
        A machine restored from a snapshot needs it again.
        """
        if network != "none":
            return
        try:
            self.client.machines.set_egress_allow(machine_id, ["none"])
        except Exception as err:
            raise _map_error(
                err, SandboxError, f"boxd egress allowlist of {machine_id}"
            ) from err

    # --- lifecycle ---

    def _validate_config(
        self, config: Any, error: type = SandboxCreationError, when: str = ""
    ) -> None:
        bad = []
        for name in _UNSUPPORTED:
            value = getattr(config, name, None)
            if value is not None and value != {} and value != []:
                bad.append(name)
        if _nonzero_size(getattr(config, "disk", 0)):
            bad.append("disk")
        network = getattr(config, "network", None)
        if network not in (None, "none", "public", "host"):
            bad.append(f"network={network!r}")
        if network == "host" and getattr(config, "dns", None):
            bad.append('dns with network="host"')
        if network == "public":
            caps = getattr(config, "capabilities", None)
            escape = [c for c in _ESCAPE_CAPABILITIES if _has_capability(caps, c)]
            if escape:
                # They could get past the sandbox's own egress ruleset.
                bad.append(f'CAP_{", CAP_".join(escape)} with network="public"')
        image = getattr(config, "image", None)
        if isinstance(image, str) and image.startswith("-"):
            bad.append(f"image={image!r}")
        if bad:
            raise error(f"The boxd sandbox backend can't honor {', '.join(bad)}{when}")
        ignored = [
            name
            for name, default in _IGNORED.items()
            if getattr(config, name, default) not in (default, None)
        ]
        if getattr(config, "_oci_spec_transform_fn", None) is not None:
            ignored.append("_oci_spec_transform_fn")
        if ignored:
            self._warn_once(
                "ignored:" + ",".join(ignored),
                "BoxdSandboxBackend ignores %s",
                ignored,
            )

    def check_resources(self, cpu: float = 0.0, memory: Union[str, int, float] = 0):
        """Check that a boxd machine size holds ``cpu`` and ``memory``."""
        pick_size(cpu, memory, self.settings.size)

    def _run_args(self, config: SandboxConfig) -> List[str]:
        """The ``docker run`` options of a sandbox's container."""
        args: List[str] = []
        network = config.network or "none"
        args += ["--network", {"public": "bridge"}.get(network, network)]
        if network == "public":
            for server in config.dns or default_public_dns():
                args += ["--dns", str(server)]
        for key, value in (config.env or {}).items():
            args += ["-e", f"{key}={value}"]
        if config.workdir:
            args += ["-w", config.workdir]
        if config.cpu:
            args += ["--cpus", f"{float(config.cpu):g}"]
        memory_bytes = parse_memory_bytes(config.memory) or 0
        if memory_bytes:
            # No swap beyond the limit, as a cgroup memory limit on gVisor.
            args += ["--memory", str(memory_bytes), "--memory-swap", str(memory_bytes)]
        args += _capability_args(config.capabilities)
        if config.oom_score_adj is not None:
            args += ["--oom-score-adj", str(int(config.oom_score_adj))]
        return args

    def create_sandbox(self, config: SandboxConfig) -> str:
        self._validate_config(config)
        try:
            size = pick_size(config.cpu, config.memory, self.settings.size)
        except ValueError as err:
            raise SandboxCreationError(str(err)) from err
        timeout = config.timeout_seconds
        deadline = time.monotonic() + timeout if timeout and timeout > 0 else None
        client = self.client
        name = self._new_name()
        kwargs: Dict[str, Any] = {
            "org": self.settings.org,
            "isolated": True,
            "auto_suspend_timeout": 0,
            "labels": self._labels(),
        }
        if self.settings.snapshot:
            kwargs["from_snapshot"] = self.settings.snapshot
            # Such a machine keeps the snapshot's size.
            self._check_fits(
                self._snapshot_size(self.settings.snapshot),
                config.cpu,
                config.memory,
                SandboxCreationError,
                f"RAY_BOXD_SNAPSHOT {self.settings.snapshot!r}",
            )
        elif size is not None:
            kwargs["vcpu"], kwargs["memory"] = size[0], f"{size[1]}G"
        if config.ttl_seconds is not None and config.ttl_seconds > 0:
            # The machine goes at its TTL even if this process is gone by then.
            kwargs["delete_after"] = int(math.ceil(config.ttl_seconds))
        try:
            machine = client.machines.create(name, **kwargs)
        except Exception as err:
            if not _is_auth(err):
                self._delete_machine_named(name)
            raise _map_error(
                err, SandboxCreationError, f"boxd create of {name} ({config.image})"
            ) from err
        try:
            try:
                self._prepare_machine(machine.id)
            except Exception as err:
                raise _map_error(
                    err, SandboxCreationError, f"boxd setup of {machine.id}"
                ) from err
            self._start_container(machine.id, config, deadline)
        except BaseException:
            self._delete_machine(machine.id)
            raise
        return machine.id

    def _remaining(self, deadline: Optional[float], what: str) -> Optional[float]:
        if deadline is None:
            return None
        left = deadline - time.monotonic()
        if left <= 0:
            raise SandboxCreationError(f"{what} timed out")
        return left

    def _start_container(
        self, machine_id: str, config: SandboxConfig, deadline: Optional[float]
    ) -> None:
        what = f"boxd sandbox {machine_id} ({config.image})"
        client = self.client
        try:
            wait = self._remaining(deadline, what)
            client.machines.wait_until_ready(
                machine_id, timeout=wait if wait is not None else 300.0
            )
        except SandboxError:
            raise
        except TimeoutError as err:
            raise SandboxCreationError(f"{what}: the machine did not start") from err
        except Exception as err:
            raise _map_error(err, SandboxCreationError, what) from err
        try:
            result = self._helper(
                machine_id,
                "run",
                config.image,
                *self._run_args(config),
                timeout=self._remaining(deadline, what),
            )
        except SandboxError:
            raise
        except Exception as err:
            raise _map_error(err, SandboxCreationError, what) from err
        stderr = result.stderr.decode("utf-8", errors="replace").strip()
        if result.exit_code == 70:
            raise SandboxCreationError(f"{what}: can't pull the image: {stderr}")
        if result.exit_code != 0:
            raise SandboxCreationError(f"{what}: can't start the container: {stderr}")
        image_workdir = result.stdout.decode("utf-8", errors="replace").strip()
        meta = {
            "image": config.image,
            "shell": config.shell or DEFAULT_SHELL,
            "env": dict(config.env or {}),
            "workdir": config.workdir,
            "cwd": config.workdir or image_workdir or "/",
            "cpu": config.cpu,
            "memory": config.memory,
            "network": config.network or "none",
            "dns": list(config.dns) if config.dns else None,
            "cidr_allowlist": None,
            "capabilities": config.capabilities,
            "oom_score_adj": config.oom_score_adj,
        }
        if meta["network"] == "public":
            cidrs = normalize_cidr_allowlist(
                config.cidr_allowlist
                if config.cidr_allowlist is not None
                else ["internet"]
            )
            try:
                self._apply_egress(
                    machine_id, cidrs, config.dns or default_public_dns()
                )
            except SandboxError as err:
                raise SandboxCreationError(str(err)) from err
            meta["cidr_allowlist"] = cidrs
        try:
            self._close_machine_egress(machine_id, meta["network"])
        except SandboxError as err:
            raise SandboxCreationError(str(err)) from err
        with self._lock:
            self._meta[machine_id] = meta

    def delete_sandbox(self, sandbox_id: str) -> None:
        with self._lock:
            meta = self._meta.get(sandbox_id)
            if meta is not None:
                meta["deleting"] = True  # see get_termination_reason
        try:
            self.client.machines.delete(sandbox_id)
        except Exception as err:
            if not _is_not_found(err):
                if meta is not None:
                    with self._lock:
                        meta.pop("deleting", None)
                raise _map_error(
                    err, SandboxError, f"boxd delete {sandbox_id}"
                ) from err
        with self._lock:
            self._meta.pop(sandbox_id, None)

    def get_status(self, sandbox_id: str) -> SandboxStatus:
        try:
            machine = self.client.machines.get(sandbox_id)
        except Exception as err:
            if _is_not_found(err):
                return SandboxStatus.TERMINATED
            raise _map_error(err, SandboxError, f"boxd get {sandbox_id}") from err
        status = _STATUS.get(str(machine.status), SandboxStatus.PENDING)
        if status != SandboxStatus.RUNNING:
            return status
        # The machine runs: the sandbox is its container.
        state = self._container_state(sandbox_id)
        if state is not None and state[0] != "running":
            return SandboxStatus.TERMINATED
        return SandboxStatus.RUNNING

    def _container_state(self, sandbox_id: str) -> Optional[Tuple[str, str, str]]:
        """The container's (status, exit code, OOM killed), or None if unknown."""
        try:
            result = self._helper(
                sandbox_id, "state", timeout=self.settings.rpc_timeout
            )
        except Exception as err:
            logger.debug("boxd container state of %s unknown: %s", sandbox_id, err)
            return None
        if result.exit_code != 0:
            return ("missing", "", "")
        parts = result.stdout.decode("utf-8", errors="replace").split()
        return tuple((parts + ["", "", ""])[:3])

    def get_termination_reason(self, sandbox_id: str) -> Optional[str]:
        try:
            machine = self.client.machines.get(sandbox_id)
            machine_status = str(machine.status)
        except Exception as err:
            if not _is_not_found(err):
                # Unknown for now (boxd unreachable, say): not terminated.
                logger.debug("boxd status of %s unknown: %s", sandbox_id, err)
                return None
            machine_status = "deleted"
        with self._lock:
            meta = self._meta.get(sandbox_id)
            tracked = meta is not None and not meta.get("deleting")
        if machine_status == "failed":
            return "boxd machine failed"
        if machine_status in ("deleted", "destroyed", "stopped"):
            return (
                f"boxd machine was {machine_status} outside this runtime"
                if tracked
                else None
            )
        if machine_status != "running":
            return None
        state = self._container_state(sandbox_id)
        if state is None or state[0] == "running":
            return None
        status, code, oom = state
        if oom == "true":
            return "Sandbox was killed for exceeding its memory limit"
        if status == "missing":
            return "Sandbox container is gone (the machine restarted)"
        return f"Sandbox container exited with code {code}"

    def get_config(self, sandbox_id: str) -> SandboxConfig:
        """The config of a sandbox this process tracks."""
        meta = self._meta_of(sandbox_id)
        if not meta:
            raise SandboxNotFoundError(
                f"Sandbox '{sandbox_id}' not found or already deleted."
            )
        return SandboxConfig(
            image=meta.get("image") or "unknown",
            cpu=meta.get("cpu") or 0.0,
            memory=meta.get("memory") or 0,
            env=dict(meta.get("env") or {}),
            workdir=meta.get("workdir"),
            shell=meta.get("shell") or DEFAULT_SHELL,
            network=meta.get("network") or "none",
            dns=meta.get("dns"),
            cidr_allowlist=meta.get("cidr_allowlist"),
            capabilities=meta.get("capabilities"),
            oom_score_adj=meta.get("oom_score_adj"),
        )

    # --- network ---

    def _apply_egress(self, sandbox_id: str, cidrs: List[str], dns: List[str]) -> None:
        try:
            rules = _egress_ruleset(cidrs, list(dns))
        except ValueError as err:
            raise SandboxError(f"Invalid egress allowlist: {err}") from err
        try:
            result = self._helper(
                sandbox_id, "egress", rules, timeout=self.settings.rpc_timeout
            )
        except Exception as err:
            raise _map_error(
                err, SandboxError, f"boxd egress ruleset of {sandbox_id}"
            ) from err
        if result.exit_code != 0:
            raise SandboxError(
                f"Failed to install the egress ruleset of sandbox '{sandbox_id}': "
                + result.stderr.decode("utf-8", errors="replace").strip()
            )

    def set_egress_allowlist(self, sandbox_id: str, cidrs: List[str]) -> None:
        """Replace the egress allowlist of a running network="public" sandbox.

        As on gVisor, the sandbox's nftables ruleset is replaced in one
        transaction inside its network namespace, with the denylist read
        again, so no list opens it.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            cidrs: The new allowlist; ``ALLOW_ALL_CIDRS`` opens every
                destination outside the denylist.

        Raises:
            SandboxNotFoundError: If this process doesn't track the sandbox.
            SandboxError: If the sandbox isn't network="public", or the
                ruleset could not be installed.
        """
        meta = self._meta_of(sandbox_id)
        if not meta:
            raise SandboxNotFoundError(
                f"Sandbox '{sandbox_id}' not found or already deleted."
            )
        if meta.get("network") != "public":
            raise SandboxError(
                f"Sandbox '{sandbox_id}' has no egress allowlist: only "
                "network='public' sandboxes have one."
            )
        normalized = normalize_cidr_allowlist(cidrs)
        self._apply_egress(
            sandbox_id, normalized, meta.get("dns") or default_public_dns()
        )
        with self._lock:
            if sandbox_id in self._meta:
                self._meta[sandbox_id]["cidr_allowlist"] = normalized

    # --- commands and files ---

    def _exec_options(
        self,
        meta: Mapping[str, Any],
        cwd: Optional[str],
        env: Optional[Dict[str, str]],
        user: Optional[str],
    ) -> List[str]:
        """``docker exec`` options for a command or file call."""
        args: List[str] = []
        if user is not None:
            args += ["-u", str(user)]
        cwd = cwd or meta.get("workdir")
        if cwd:
            args += ["-w", cwd]
        # Env from a restore (the container keeps the checkpointed env), then
        # the call's own.
        merged = {**(meta.get("exec_env") or {}), **(env or {})}
        for key, value in merged.items():
            args += ["-e", f"{key}={value}"]
        return args

    def exec_command(
        self,
        sandbox_id: str,
        command: Union[str, List[str]],
        timeout: Optional[float] = None,
        cwd: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        shell: Optional[str] = None,
        user: Optional[str] = None,
        combine_output: bool = False,
    ) -> ExecResult:
        timeout = _check_timeout(timeout)
        if timeout is not None and timeout <= 0:
            # As on gVisor, a timeout that has run out fails at once.
            raise SandboxTimeoutError(
                f"Command timed out after {timeout}s in {sandbox_id}"
            )
        meta = self._meta_of(sandbox_id)
        argv = _argv(command, shell or meta.get("shell") or DEFAULT_SHELL)
        if combine_output:
            argv = _combined_argv(argv)
        exec_id = uuid.uuid4().hex
        options = self._exec_options(meta, cwd, env, user)
        if timeout is not None:
            options += ["-e", f"{EXEC_ID_ENV}={exec_id}"]
        docker_args = [*options, CONTAINER, *argv]
        what = f"boxd exec in {sandbox_id}"
        t0 = time.monotonic()
        try:
            result = self._helper(
                sandbox_id,
                "exec",
                exec_id,
                f"{timeout:.6f}" if timeout is not None else "0",
                "1" if combine_output else "0",
                *docker_args,
                timeout=None if timeout is None else timeout + _EXEC_GRACE_S,
            )
        except Exception as err:
            if timeout is not None and "timed out" in str(err):
                self._kill_exec(sandbox_id, exec_id)
                raise SandboxTimeoutError(
                    f"Command timed out after {timeout}s in {sandbox_id}"
                ) from err
            if _is_conflict(err):
                raise SandboxExecError(
                    f"{what}: the sandbox's machine is not running ({err})"
                ) from err
            raise _map_error(err, SandboxExecError, what) from err
        duration = time.monotonic() - t0
        stdout, stderr = result.stdout, result.stderr
        marker = f"{_TIMEOUT_MARKER}{exec_id}".encode()
        if result.exit_code == _TIMEOUT_STATUS and stderr.rstrip().endswith(marker):
            raise SandboxTimeoutError(
                f"Command timed out after {timeout}s in {sandbox_id}"
            )
        if _gone(result, exec_id):
            raise _no_container(sandbox_id)
        if combine_output:
            return ExecResult(result.exit_code, "", "", duration, output=stdout)
        return ExecResult(
            result.exit_code,
            stdout.decode("utf-8", errors="replace"),
            stderr.decode("utf-8", errors="replace"),
            duration,
        )

    def _kill_exec(self, sandbox_id: str, exec_id: str) -> None:
        try:
            self._helper(sandbox_id, "kill", exec_id, timeout=_EXEC_GRACE_S)
        except Exception as err:
            logger.warning(
                "boxd backend: could not kill a timed-out command in %s: %s",
                sandbox_id,
                err,
            )

    def write_file(
        self,
        sandbox_id: str,
        path: str,
        content: Union[str, bytes],
        append: bool = False,
    ) -> None:
        meta = self._meta_of(sandbox_id)
        data = content.encode("utf-8") if isinstance(content, str) else bytes(content)
        what = f"boxd write {path} in {sandbox_id}"
        call_id = uuid.uuid4().hex
        staged = f"/tmp/ray-sandbox-upload-{call_id}"
        client = self.client
        try:
            client.machines.files.upload(sandbox_id, staged, data)
        except Exception as err:
            raise _map_error(err, SandboxError, what) from err
        try:
            result = self._helper(
                sandbox_id,
                "write",
                call_id,
                staged,
                "1" if append else "0",
                path,
                *self._exec_options(meta, None, None, None),
                timeout=self.settings.rpc_timeout,
            )
        except Exception as err:
            raise _map_error(err, SandboxError, what) from err
        if _gone(result, call_id):
            raise _no_container(sandbox_id)
        if result.exit_code != 0:
            stderr = result.stderr.decode("utf-8", errors="replace")
            raise SandboxError(f"Failed to write file '{path}': {stderr}")

    def read_file(self, sandbox_id: str, path: str) -> bytes:
        meta = self._meta_of(sandbox_id)
        what = f"boxd read {path} in {sandbox_id}"
        call_id = uuid.uuid4().hex
        try:
            result = self._helper(
                sandbox_id,
                "exec",
                call_id,
                "0",
                "0",
                *self._exec_options(meta, None, None, None),
                CONTAINER,
                "cat",
                "--",
                path,
                timeout=self.settings.rpc_timeout,
            )
        except Exception as err:
            raise _map_error(err, SandboxError, what) from err
        if _gone(result, call_id):
            raise _no_container(sandbox_id)
        if result.exit_code != 0:
            err = result.stderr.decode("utf-8", errors="replace")
            raise SandboxError(
                f"File not found or read error '{path}' inside sandbox "
                f"'{sandbox_id}': {err}"
            )
        return result.stdout

    # --- checkpoint ---

    def _wait_snapshot(self, name: str, timeout: float) -> None:
        """Wait until a snapshot is saved."""
        deadline = time.monotonic() + max(timeout, 1.0)
        pause = 0.2
        while True:
            try:
                snap = self.client.snapshots.get(name, org=self.settings.org)
                status = str(getattr(snap, "status", "") or "").lower()
            except Exception as err:
                raise _map_error(err, SandboxError, f"boxd snapshot {name}") from err
            if status == "ready":
                return
            if status == "failed":
                raise SandboxError(f"boxd snapshot {name} failed")
            if time.monotonic() + pause > deadline:
                raise SandboxTimeoutError(
                    f"boxd snapshot {name} was not saved within {timeout}s"
                )
            time.sleep(pause)
            pause = min(pause * 2, 2.0)

    def _delete_snapshot(self, name: str) -> None:
        try:
            self.client.snapshots.delete(name, org=self.settings.org)
        except Exception as err:
            if not _is_not_found(err):
                raise _map_error(
                    err, SandboxError, f"boxd delete snapshot {name}"
                ) from err

    def _delete_checkpoint_snapshot(self, name: str) -> None:
        """Delete the snapshot of a checkpoint, and refuse any other snapshot."""
        if not _CHECKPOINT_NAME.search(name):
            raise SandboxError(
                f"Refusing to delete boxd snapshot {name!r}: it isn't one that "
                "checkpoint() saved"
            )
        self._delete_snapshot(name)

    @staticmethod
    def _check_checkpoint_dir(checkpoint_path: str) -> None:
        """Refuse a non-empty directory that holds no checkpoint, as gVisor does."""
        try:
            names = set(os.listdir(checkpoint_path))
        except FileNotFoundError:
            return
        except NotADirectoryError:
            raise SandboxError(f"{checkpoint_path!r} is not a directory") from None
        if names and MANIFEST not in names:
            raise SandboxError(
                f"Refusing to checkpoint into {checkpoint_path!r}: it is not empty "
                "and holds no checkpoint"
            )

    def checkpoint_sandbox(
        self,
        sandbox_id: str,
        checkpoint_path: Optional[str] = None,
        leave_running: bool = True,
        timeout_seconds: float = 30.0,
        remote: bool = False,
        **kwargs,
    ) -> Dict[str, Any]:
        """Save a snapshot of the sandbox's machine, memory and disk.

        Args:
            sandbox_id: The sandbox to checkpoint.
            checkpoint_path: Directory to write the checkpoint's manifest to;
                None returns a ``boxd://`` handle instead.
            leave_running: Keep the sandbox (True), or delete its machine once
                the snapshot is saved (False).
            timeout_seconds: How long saving the snapshot may take.
            remote: Recorded in the manifest, as on gVisor. Any node can
                restore a boxd checkpoint.
            **kwargs: Other gVisor options, such as ``compression``; ignored.

        Returns:
            ``{"checkpoint_path": CheckpointPath, "snapshot": <name>}``.
        """
        if checkpoint_path:
            checkpoint_path = str(checkpoint_path)
            if "://" in checkpoint_path:
                raise SandboxError(
                    f"checkpoint_path {checkpoint_path!r} is a URL: pass a "
                    "directory, or none for a boxd:// handle"
                )
            if remote and not os.path.isabs(checkpoint_path):
                raise SandboxError(
                    "A remote checkpoint_path must be absolute, since other "
                    f"nodes restore from it: got {checkpoint_path!r}"
                )
            checkpoint_path = os.path.abspath(checkpoint_path)
            self._check_checkpoint_dir(checkpoint_path)
        meta = self._meta_of(sandbox_id)
        config = _carried(meta)
        name = f"{self.settings.name_prefix}ckpt-{uuid.uuid4().hex[:12]}"
        try:
            snap = self.client.snapshots.create(sandbox_id, name)
        except Exception as err:
            if not _is_auth(err):
                # The server may have saved it although the call failed.
                try:
                    self._delete_snapshot(name)
                except SandboxError:
                    pass
            raise _map_error(
                err, SandboxError, f"boxd snapshot of {sandbox_id}"
            ) from err
        try:
            self._wait_snapshot(name, timeout_seconds)
            record = {
                "snapshot": name,
                "snapshot_id": getattr(snap, "id", None),
                "source": sandbox_id,
                "path": checkpoint_path,
                "cwd": meta.get("cwd"),
                "config": config,
            }
            if not checkpoint_path:
                path = CheckpointPath(
                    _make_handle(name, {**config, "cwd": meta.get("cwd")}),
                    remote=True,
                    cpu=config.get("cpu"),
                    memory=config.get("memory"),
                )
            else:
                node_id = self._write_checkpoint(
                    checkpoint_path, record, leave_running, remote
                )
                path = CheckpointPath(
                    checkpoint_path,
                    node_id=node_id,
                    remote=remote,
                    cpu=config.get("cpu"),
                    memory=config.get("memory"),
                )
        except BaseException:
            # No checkpoint names the snapshot.
            try:
                self._delete_snapshot(name)
            except Exception as err:
                logger.warning(
                    "boxd backend: could not delete snapshot %s: %s", name, err
                )
            raise
        if not leave_running:
            try:
                self.delete_sandbox(sandbox_id)
            except SandboxError as err:
                # The checkpoint holds the sandbox's state: hand it back, and
                # leave the machine for a later delete().
                logger.warning(
                    "boxd backend: checkpointed %s with leave_running=False, but "
                    "could not delete its machine: %s",
                    sandbox_id,
                    err,
                )
        return {"checkpoint_path": path, "snapshot": name}

    def _write_checkpoint(
        self,
        checkpoint_path: str,
        record: Dict[str, Any],
        leave_running: bool,
        remote: bool,
    ) -> Optional[str]:
        os.makedirs(checkpoint_path, mode=0o700, exist_ok=True)
        os.chmod(checkpoint_path, 0o700)
        manifest_file = os.path.join(checkpoint_path, MANIFEST)
        old = None
        try:
            with open(manifest_file, encoding="utf-8") as f:
                old_record = json.load(f).get("boxd") or {}
            # Only the snapshot of a checkpoint written at this very path: a
            # copied directory names another checkpoint's snapshot.
            if old_record.get("path") == checkpoint_path and _CHECKPOINT_NAME.search(
                str(old_record.get("snapshot") or "")
            ):
                old = old_record["snapshot"]
        except (OSError, ValueError, AttributeError):
            pass
        config = record["config"]
        manifest = create_manifest(
            sandbox_id=record["source"],
            config=SandboxConfig(
                image=config.get("image") or "unknown",
                cpu=config.get("cpu") or 0.0,
                memory=config.get("memory") or 0,
                env=dict(config.get("env") or {}),
                workdir=config.get("workdir"),
                shell=config.get("shell") or DEFAULT_SHELL,
            ),
            cwd=record.get("cwd") or "/",
            leave_running=leave_running,
            remote=remote,
            cidr_allowlist=config.get("cidr_allowlist"),
        )
        manifest["backend"] = "boxd"
        manifest["boxd"] = record
        os.makedirs(os.path.join(checkpoint_path, "state"), mode=0o700, exist_ok=True)
        _write_json(manifest_file, manifest)
        # A new checkpoint at a path replaces the one there, as on gVisor.
        if old and old != record["snapshot"]:
            try:
                self._delete_snapshot(old)
            except SandboxError as err:
                logger.warning(
                    "boxd backend: could not delete replaced snapshot %s: %s", old, err
                )
        return manifest.get("node_id")

    def _load(self, checkpoint: str) -> Dict[str, Any]:
        """The snapshot and config of a checkpoint handle or directory."""
        if _is_handle(checkpoint):
            parsed = _parse_handle(checkpoint)
            config = dict(parsed["config"])
            return {
                "snapshot": parsed["snapshot"],
                "cwd": config.pop("cwd", None),
                "config": config,
            }
        try:
            with open(os.path.join(checkpoint, MANIFEST), encoding="utf-8") as f:
                manifest = json.load(f)
        except (OSError, ValueError) as err:
            raise SandboxError(f"No boxd checkpoint at {checkpoint!r}: {err}") from err
        record = manifest.get("boxd") if isinstance(manifest, dict) else None
        if manifest.get("backend") != "boxd" or not isinstance(record, dict):
            raise SandboxError(f"No boxd checkpoint at {checkpoint!r}")
        if not record.get("snapshot"):
            raise SandboxError(f"No boxd checkpoint at {checkpoint!r}")
        return record

    def restore_sandbox(
        self,
        checkpoint_path: str,
        cpu: Optional[float] = None,
        memory: Optional[Union[str, int, float]] = None,
        timeout_seconds: float = 30.0,
        **kwargs,
    ) -> str:
        """Create a new sandbox from a checkpoint's snapshot.

        The checkpoint stays and can be restored any number of times.

        Args:
            checkpoint_path: The ``CheckpointPath``, path, or handle that
                ``checkpoint`` returned.
            cpu: A new CPU limit for the container, within its machine's size.
            memory: A new memory limit for the container, within its
                machine's size.
            timeout_seconds: How long the new machine may take to start.
            **kwargs: ``env``, ``workdir`` and ``shell`` apply to later
                commands; ``image`` must be the checkpoint's; options the
                checkpointed container has, such as ``network``, must match
                it; others, such as ``remote``, are ignored.

        Returns:
            The restored sandbox's id.
        """
        given = {k: kwargs[k] for k in ("mounts", "gpu_ids", "disk") if k in kwargs}
        if given:
            self._validate_config(
                types.SimpleNamespace(**given), error=SandboxError, when=" on restore"
            )
        workdir = kwargs.get("workdir")
        if workdir and not posixpath.isabs(workdir):
            raise SandboxError(f"workdir must be an absolute path, got {workdir!r}")
        checkpoint = str(checkpoint_path)
        record = self._load(checkpoint)
        recorded = dict(record.get("config") or {})
        image = kwargs.get("image")
        if image is not None and recorded.get("image") and image != recorded["image"]:
            raise SandboxError(
                f"Checkpoint {checkpoint!r} is of image {recorded['image']!r}, "
                f"not {image!r}"
            )
        for key in _FIXED_ON_RESTORE:
            if kwargs.get(key) is None:
                continue
            default = "none" if key == "network" else None
            given_value, recorded_value = kwargs[key], recorded.get(key, default)
            if key == "capabilities":
                given_value = _capability_set(given_value)
                recorded_value = (
                    None if recorded_value is None else _capability_set(recorded_value)
                )
            if given_value != recorded_value:
                raise SandboxError(
                    f"The boxd sandbox backend can't change {key} on restore: the "
                    f"checkpoint has {recorded.get(key, default)!r}"
                )
        if kwargs.get("cidr_allowlist") is not None and normalize_cidr_allowlist(
            kwargs["cidr_allowlist"]
        ) != (recorded.get("cidr_allowlist") or []):
            raise SandboxError(
                "The boxd sandbox backend can't change cidr_allowlist on restore; "
                "call set_egress_allowlist() on the restored sandbox"
            )
        if cpu or memory:
            # The restored machine keeps the snapshot's size.
            self._check_fits(
                self._snapshot_size(record["snapshot"]),
                cpu,
                memory,
                SandboxError,
                f"Checkpoint {checkpoint!r}",
            )
        deadline = time.monotonic() + max(float(timeout_seconds or 0), 1.0)
        client = self.client
        name = self._new_name()
        try:
            machine = client.machines.create(
                name,
                from_snapshot=record["snapshot"],
                org=self.settings.org,
                isolated=True,
                auto_suspend_timeout=0,
                labels=self._labels(),
            )
        except Exception as err:
            if not _is_auth(err):
                self._delete_machine_named(name)
            raise _map_error(
                err, SandboxError, f"boxd restore of {record['snapshot']}"
            ) from err
        try:
            self._prepare_machine(machine.id)
            try:
                client.machines.wait_until_ready(
                    machine.id, timeout=max(deadline - time.monotonic(), 1.0)
                )
            except TimeoutError as err:
                raise SandboxTimeoutError(
                    f"boxd restore of {record['snapshot']} did not start within "
                    f"{timeout_seconds}s"
                ) from err
            update = []
            if cpu:
                update += ["--cpus", f"{float(cpu):g}"]
            memory_bytes = parse_memory_bytes(memory) or 0
            if memory_bytes:
                update += [
                    "--memory",
                    str(memory_bytes),
                    "--memory-swap",
                    str(memory_bytes),
                ]
            if update:
                result = self._helper(
                    machine.id, "update", *update, timeout=self.settings.rpc_timeout
                )
                if result.exit_code != 0:
                    raise SandboxError(
                        "Can't set the restored sandbox's cpu and memory: "
                        + result.stderr.decode("utf-8", errors="replace").strip()
                    )
            self._close_machine_egress(machine.id, recorded.get("network") or "none")
        except SandboxError:
            self._delete_machine(machine.id)
            raise
        except BaseException as err:
            self._delete_machine(machine.id)
            if isinstance(err, Exception):
                raise _map_error(
                    err, SandboxError, f"boxd restore of {record['snapshot']}"
                ) from err
            raise
        meta = {
            **recorded,
            "shell": kwargs.get("shell") or recorded.get("shell") or DEFAULT_SHELL,
            "cwd": workdir or record.get("cwd") or recorded.get("workdir") or "/",
            "network": recorded.get("network") or "none",
        }
        if workdir:
            meta["workdir"] = workdir
        if kwargs.get("env"):
            meta["env"] = {**(recorded.get("env") or {}), **kwargs["env"]}
            meta["exec_env"] = dict(kwargs["env"])
        if cpu is not None:
            meta["cpu"] = cpu
        if memory is not None:
            meta["memory"] = memory
        with self._lock:
            self._meta[machine.id] = meta
        return machine.id

    def delete_checkpoint(self, checkpoint_path: str) -> None:
        """Delete a checkpoint's snapshot and files; later restores fail.

        Args:
            checkpoint_path: The checkpoint, as ``checkpoint`` returned it.
        """
        checkpoint = str(checkpoint_path)
        if _is_handle(checkpoint):
            self._delete_checkpoint_snapshot(_parse_handle(checkpoint)["snapshot"])
            return
        path = refuse_unsafe_checkpoint_dir(checkpoint)
        record = self._load(path)
        self._delete_checkpoint_snapshot(record["snapshot"])
        shutil.rmtree(path, ignore_errors=True)

    def pause_sandbox(
        self, sandbox_id: str, timeout_seconds: Optional[float] = None
    ) -> None:
        """Suspend the sandbox's machine; return once it reads as paused.

        If the machine reads as running after the call, pause it again,
        until ``timeout_seconds`` (default ``RAY_BOXD_RPC_TIMEOUT_S``).
        """
        timeout = float(timeout_seconds or self.settings.rpc_timeout)
        deadline = time.monotonic() + timeout
        what = f"boxd pause {sandbox_id}"
        client = self.client
        while True:
            conflict = None
            try:
                client.machines.pause(sandbox_id)
            except Exception as err:
                if not _is_conflict(err):
                    raise _map_error(err, SandboxError, what) from err
                conflict = err  # paused already, or not running
            try:
                status = str(client.machines.get(sandbox_id).status)
            except Exception as err:
                raise _map_error(err, SandboxError, what) from err
            if _STATUS.get(status) == SandboxStatus.PAUSED:
                return
            if conflict is not None and status != "running":
                raise _map_error(conflict, SandboxError, what) from conflict
            if time.monotonic() >= deadline:
                raise SandboxTimeoutError(
                    f"Sandbox '{sandbox_id}' did not pause within {timeout}s"
                )
            time.sleep(0.1)

    def resume_sandbox(
        self, sandbox_id: str, timeout_seconds: Optional[float] = None
    ) -> None:
        client = self.client
        try:
            machine = client.machines.get(sandbox_id)
            status = str(machine.status)
            if status == "suspended":
                client.machines.resume(sandbox_id)
            elif status == "hibernated":
                client.machines.wake(sandbox_id)
                client.machines.wait_until_ready(
                    sandbox_id,
                    timeout=float(timeout_seconds or self.settings.rpc_timeout),
                )
            elif status in ("stopped", "failed", "destroyed"):
                raise SandboxError(
                    f"Can't resume sandbox '{sandbox_id}': its machine is {status}"
                )
        except SandboxError:
            raise
        except Exception as err:
            if _is_conflict(err):
                return  # running already: a call woke it meanwhile
            raise _map_error(err, SandboxError, f"boxd resume {sandbox_id}") from err


def _gone(result: Any, call_id: str) -> bool:
    """Whether the helper reported the container not running for this call."""
    marker = f"{_GONE_MARKER}{call_id}".encode()
    return result.exit_code == _GONE_STATUS and result.stderr.rstrip().endswith(marker)


def _no_container(sandbox_id: str) -> SandboxNotFoundError:
    return SandboxNotFoundError(
        f"Sandbox '{sandbox_id}' has no running container (its machine "
        "restarted, or the container exited)"
    )


__all__ = [
    "BoxdSandboxBackend",
    "BoxdSettings",
    "handle_info",
]
