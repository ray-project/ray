"""Sandbox backend on Agent Substrate, through the ate-env-api service.

``SubstrateSandboxBackend`` runs ``SandboxRuntime`` sandboxes as Agent
Substrate environments instead of gVisor sandboxes on the Ray node. Select it
with ``RAY_SANDBOX_BACKEND=substrate`` or ``SandboxRuntime(backend="substrate")``.

It needs the ``ate-env-rl`` Python package, which Ray does not install::

    pip install ate-env-rl

Copy restores and ``checkpoint(leave_running=True)`` need ``Client.fork``
(the ``ForkEnvironment`` RPC): an ate-env-rl release newer than 0.2.1 (the
first with fork support; ``MIN_FORK_SDK_RELEASE`` names that release once there
is one). They also check, once per client, that the
server lists ``fork_environment`` in ``GetServerInfo``. The SDK needs
``grpcio>=1.85.1`` and ``protobuf>=7.35``. The SDK is imported only
when the backend first talks to ate-env-api: importing
``ray.experimental.sandbox`` and the default gVisor backend never import it.

Configuration, from the environment of the process that runs the backend:

* ``RAY_SUBSTRATE_ENDPOINT``: ate-env-api ``host:port``; default
  ``ate-env-api.ate-env.svc:7777``.
* ``RAY_SUBSTRATE_AUTH_TOKEN_FILE`` or ``RAY_SUBSTRATE_AUTH_TOKEN``: bearer
  token; the file wins. Surrounding whitespace (a Secret's trailing newline)
  is stripped, and a blank value counts as unset.
* ``RAY_SUBSTRATE_ATESPACE``: atespace of the environments; default ``ate-env``.
* ``RAY_SUBSTRATE_TEMPLATE``: template of the environments this process
  creates; unset, the server's default template.
* ``RAY_SUBSTRATE_WORKER_SELECTOR``: worker selector of the environments this
  process creates and copies, ``k=v,k2=v2`` or JSON; unset, none.
* ``RAY_SUBSTRATE_SUSPEND_MODE``: ``local`` (default) or ``durable``.
* ``RAY_SUBSTRATE_RPC_TIMEOUT_S``: deadline of a control call (create,
  suspend, delete, status, files) that has no timeout of its own; default 300.
  ``exec`` without ``timeout`` has no deadline, as on gVisor.

Environment ids start with ``rsb-``.

Processes: the backend's state is per process (one event loop thread, one
gRPC channel per endpoint). A grpc.aio channel doesn't survive ``os.fork()``,
so don't use the backend before forking: in the child of a process that had
made calls, every call raises ``SandboxError`` (instead of crashing or
hanging). A child forked before any call, or a spawned process, works.

Placement: a create carries ``RAY_SUBSTRATE_WORKER_SELECTOR`` and
``RAY_SUBSTRATE_TEMPLATE``, when set. A deployment that wants each sandbox on
the node of the Ray worker that asks for it sets the worker's selector to
that node's placement domain (for example ``ate-env/domain=d3``), and the
template of that node's CPU family. Copies that ``restore`` makes get the
restoring worker's selector; they keep the checkpoint's template, so restore
on nodes of the same CPU family.

Options: the Substrate template decides resources, network and isolation.
``create`` raises ``SandboxCreationError`` for options the backend can't
honor: ``mounts``, ``cidr_allowlist``, ``dns``, ``capabilities`` (other than
Docker's defaults, ``DOCKER_DEFAULT_CAPABILITIES``, which the HTTP API passes
when a request names none: those count as unset), ``gpu_ids``, a non-zero
``disk``, ``oom_score_adj``, and a ``network`` other than the default
``"none"``. With the default ``network="none"``, a create carries an egress
policy that denies all egress when ate-env-api lists the ``egress_policy``
feature and the SDK has ``EgressPolicy``. A server with a default egress policy
(``default_egress_policy``) would give a sandbox created without one that
policy, so with an SDK that can't send one, create raises. A server with
neither feature leaves egress to the template (use one without egress where
sandboxes must have none). Copies (restores and ``leave_running=True``
checkpoints) get the source's egress policy.
``cpu`` and ``memory`` are logged once and not enforced: callers always pass
them (``Sandbox`` uses them for its Ray reservation), and they size the
sandbox rather than isolate it. ``rootless`` and the private
``_oci_spec_transform_fn`` and ``_ignore_cgroups`` have no Substrate meaning
and are ignored. ``env``, ``workdir`` and ``shell`` are honored. Images must be
pinned by digest (``repo@sha256:...``). ``restore`` applies the same rules to
the options it is given, honors ``env``, an absolute ``workdir`` and ``shell``,
and records ``cpu`` and ``memory``. A restored sandbox lives in its
checkpoint's atespace, whatever ``RAY_SUBSTRATE_ATESPACE`` says.

``workdir`` works as on gVisor: commands run there, relative file paths
resolve against it, and a missing one is created (by the first command that
finds it missing: one extra call, once). Without ``workdir``, commands and
relative paths use ``/``, not the image's ``WORKDIR`` (the guest's default).

Status: a new environment starts suspended, so ``get_status`` reports
``PAUSED`` until its first command or file call wakes it (unlike gVisor's
``RUNNING``); any call works either way. A suspended environment that never
ran holds no snapshot on a template without a ready golden snapshot, so a
fork of it (a ``leave_running=True`` checkpoint, or a copy of a
``leave_running=False`` one) fails with FailedPrecondition: the backend then
wakes it with one short command and forks again, once.

Checkpoints and restores. A checkpoint is a suspended Substrate environment
that belongs to the checkpoint:

* ``checkpoint(leave_running=False)`` suspends the sandbox, which becomes the
  checkpoint. Its id stops naming a usable sandbox in this process: exec on it
  raises ``SandboxNotFoundError``, and ``delete`` of it does nothing, so the
  checkpoint survives. (Another process that knows the id can still use it.)
* ``checkpoint(leave_running=True)`` copies the sandbox (``ForkEnvironment``)
  into a new environment, born suspended, which is the checkpoint. Later
  commands in the sandbox don't change it. The fork suspends the sandbox for
  the length of the call (its background processes pause), and its next call
  wakes it.
* ``restore`` makes a new sandbox, copied from the checkpoint with one
  ``ForkEnvironment`` call, and leaves the checkpoint in place: restore it as
  often as you like. Concurrent copies of one checkpoint serialize: Substrate
  refuses a fork of a source that another fork holds (ABORTED), and the
  backend retries with jittered exponential backoff until the restore's
  ``timeout_seconds`` runs out. For a fan-out of N copies of one
  checkpoint, give ``timeout_seconds`` of about N times the fork latency (the
  top-level ``sandbox.restore()`` defaults to 30 s too). Concurrent forks of
  one environment are serialized; server-side coalescing is planned. Deleting
  a checkpoint environment that copies keep busy is retried the same way. A
  fork that fails on the client side (a timeout) may still finish on the
  server, so the backend deletes that copy once it exists.
* ``restore(..., resume_in_place=True)`` hands the checkpoint environment
  itself back, without any call: Substrate
  wakes it on its next command. That uses the checkpoint up, and another
  restore of it raises ``SandboxError``. It fits a loop that suspends a
  sandbox between steps and resumes it once per step.
* ``SandboxRuntime.delete_checkpoint(checkpoint)`` deletes a checkpoint's
  environment and its files (not files written by a new checkpoint at the
  same path meanwhile). Nothing else deletes it, except a new checkpoint
  at the same ``checkpoint_path``, which replaces the earlier one there, and
  resume-in-place, which turns it back into a sandbox. Flows that copy should
  delete the checkpoints they no longer need.
* ``checkpoint`` refuses a ``checkpoint_path`` that is a non-empty directory
  without a checkpoint, as on gVisor.

``checkpoint`` returns a ``CheckpointPath``. Without a ``checkpoint_path`` it
is a ``substrate://<atespace>/<env-id>?g=...&c=...`` handle that carries the
checkpoint's generation and the sandbox's config, and restores from any node
(``remote=True``): ``ray.experimental.sandbox.restore()`` accepts it as a
string too. Each checkpoint has its own handle, also the checkpoints of one
sandbox that is resumed in place and checkpointed again. With one, the
backend writes there a ``manifest.json`` (``create_manifest``'s format plus a
``substrate`` section) and an empty ``state`` directory, so that
``ray.experimental.sandbox.restore()`` and ``Sandbox(restore_from=...)``
accept it. ``remote`` then says whether that path is on storage that every
node mounts, as for gVisor: the environment itself is reachable from any node.
``restore`` ignores its own ``remote`` argument. With the default local
suspend mode, a snapshot reaches object storage in the background: until it
does, losing the Substrate node loses the checkpoint.

Coordination through ``checkpoint_path``: the checkpoint's authoritative
state (environment, generation, and status: active, resumed or deleted) is
the content of ``<checkpoint_path>/.substrate.lock`` (files 0600, directories
0700, as gVisor's), read and written through
an ``flock`` on that file (written with fsync under LOCK_EX). Writing,
resuming in place and deleting a checkpoint take it exclusively; a copy takes
it shared, briefly, before each fork attempt and after the fork, not across
the fork. Taking the lock revalidates that file's cached data on NFS, where a
lookup of ``manifest.json`` can see a stale directory entry for a few
seconds; ``manifest.json`` is still written, for #67485's readers. So a resume
never mixes a new checkpoint at the path with the old one, one checkpoint
resumes once, and a copy copies the old checkpoint or the new one (whichever
is there at that attempt), stops when the checkpoint was used up, and is
deleted if the checkpoint changed while it forked (then the checkpoint there
now is copied, while the timeout lasts). That works for the processes of one
node, or on shared storage with POSIX locks (NFS, not gcsfuse; with several
nodes, mounted with ``lookupcache=positive``, else a node can miss a lock file
created after it looked). Handles coordinate within one process only: another
process (another ``Sandbox`` actor) can resume a handle that one resumed or
deleted.

Commands: a string runs as ``[shell, "-c", command]`` with the ``shell`` of
the call or of create (``/bin/bash`` by default), as on gVisor; a list runs as
is, without a shell. An exec is two calls, StartProcess and its output
stream (as in the SDK's ``Env.shell``); output is raw bytes, and
``combine_output`` keeps the chunks in the order the guest streams them.
``user`` is not supported. With a ``timeout``, the guest kills the command
then, and the backend waits a few seconds more for the output stream (a
descendant that left the command's session can hold it open), then kills the
command; a timeout that isn't positive fails at once. The guest truncates
output past 10 MiB (older guests fail a 4 MiB burst): read large output from a
file. ``write_file(append=True)`` reads the size (``stat -L`` with
``/bin/sh`` and the system PATH) and then writes at it: two calls, not atomic
against other writers. A missing file is a ``SandboxError``;
``SandboxNotFoundError`` means the environment itself is gone (checked with a
status call when a guest call fails with NotFound, or with the router's
UNIMPLEMENTED for a deleted environment, or one being deleted). ``pause``
suspends (Substrate has no pause without a snapshot); ``resume`` does nothing,
since the next command wakes the sandbox.
"""

import asyncio
import atexit
import base64
import collections
import concurrent.futures
import errno
import fcntl
import functools
import importlib.util
import inspect
import json
import logging
import math
import os
import posixpath
import random
import shutil
import sys
import threading
import time
import urllib.parse
import uuid
import weakref
from types import SimpleNamespace
from typing import Any, Callable, Coroutine, Dict, List, Mapping, Optional, Tuple, Union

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

HANDLE_SCHEME = "substrate://"
MANIFEST = "manifest.json"
LOCK_FILE = ".substrate.lock"
# Statuses of a path checkpoint, in its lock file.
_ACTIVE, _RESUMED, _DELETED = "active", "resumed", "deleted"
DEFAULT_ENDPOINT = "ate-env-api.ate-env.svc:7777"
DEFAULT_ATESPACE = "ate-env"
DEFAULT_SHELL = "/bin/bash"
DEFAULT_RPC_TIMEOUT_S = 300.0
# The first ate-env-rl release with Client.fork (ForkEnvironment), newer than
# 0.2.1. None until that release exists: until then the check is on
# hasattr(Client, "fork") alone.
MIN_FORK_SDK_RELEASE: Optional[str] = None
FORK_SDK_REQUIREMENT = (
    f"ate-env-rl>={MIN_FORK_SDK_RELEASE}"
    if MIN_FORK_SDK_RELEASE
    else "an ate-env-rl release newer than 0.2.1 (the first with fork support)"
)
SERVER_FORK_FEATURE = "fork_environment"
# CreateEnvironment takes egress_policy.
SERVER_EGRESS_FEATURE = "egress_policy"
# The server gives an environment created without egress_policy its default.
SERVER_DEFAULT_EGRESS_FEATURE = "default_egress_policy"
# Prefix of the environment ids (cleanup tooling matches it).
_ID_PREFIX = "rsb"
# Test hook, not a supported setting: ``package.module:attr`` or
# ``/path/to/file.py:attr``, a callable that takes the settings and returns a
# client to use instead of ``ate_env_rl.Client``.
_CLIENT_FACTORY_ENV = "_RAY_SUBSTRATE_CLIENT_FACTORY"
SDK_MISSING_MESSAGE = "pip install ate-env-rl to use the Substrate sandbox backend"
# ate-env-api SuspendMode values.
_SUSPEND_DURABLE = 1
_SUSPEND_LOCAL = 2
# Extra seconds a caller waits past an operation's own timeout, so that the
# server's answer wins a close race.
_GRACE_S = 30.0
# The same for an exec with a timeout: the guest kills the command at the
# timeout, but its output stream stays open while a descendant that left the
# command's session holds it.
_EXEC_GRACE_S = 5.0
# How long the kill of a command whose caller gave up may take.
_KILL_S = 5.0
# PATH of the backend's own helper commands, not the sandbox's.
_SYSTEM_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
# Entries kept in each per-process map; the least recently used go first.
_MAP_CAP = 65536
# Ids checkpointed with leave_running=False are kept far longer, with a
# warning when one is dropped (its delete() would then delete the checkpoint).
_RETIRED_CAP = 1 << 20
# Pauses between fork attempts that Substrate answered with ABORTED.
_FORK_BACKOFF_FIRST_S = 0.05
_FORK_BACKOFF_MAX_S = 2.0
# A fork attempt starts only with at least this long left before the deadline.
_FORK_MIN_ATTEMPT_S = 1.0
# First pause between the deletes of copies that a failed fork may still make.
_EVENTUAL_DELETE_FIRST_S = 1.0
# Pause between those deletes while shutdown() waits for them.
_DRAIN_PAUSE_S = 0.2

# Options the backend can't honor, with the value that means "not set".
_UNSUPPORTED = {
    "mounts": None,
    "cidr_allowlist": None,
    "dns": None,
    "capabilities": None,
    "gpu_ids": None,
    "oom_score_adj": None,
}
# Options that are logged once and otherwise ignored, with their defaults.
_IGNORED = {"cpu": 0.0, "memory": 0, "rootless": True}
# The config that a checkpoint carries to its restores.
_CARRIED = ("image", "shell", "env", "workdir", "cpu", "memory")


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


def _parse_pairs(text: str) -> Dict[str, str]:
    text = text.strip()
    if not text:
        return {}
    if text.startswith("{"):
        pairs = json.loads(text)
        if not isinstance(pairs, dict):
            raise ValueError(f"expected a JSON object, got {text!r}")
        out = {}
        for k, v in pairs.items():
            if not isinstance(v, (str, int, float)) or isinstance(v, bool):
                raise ValueError(f"expected a string value for {k!r}, got {v!r}")
            out[str(k)] = str(v)
    else:
        out = {}
        for raw in text.replace("\n", ",").split(","):
            item = raw.split("#", 1)[0].strip()
            if not item:
                continue
            key, sep, value = item.partition("=")
            if not sep:
                raise ValueError(f"expected key=value, got {item!r}")
            out[key.strip()] = value.strip()
    if "" in out:
        raise ValueError(f"empty key in {text!r}")
    return out


def _read_token(e: Mapping[str, str]) -> Optional[str]:
    path = e.get("RAY_SUBSTRATE_AUTH_TOKEN_FILE")
    if path:
        with open(path, encoding="utf-8") as f:
            return f.read().strip() or None
    # Stripped like the file: a value from a Secret often ends in a newline,
    # which gRPC metadata rejects.
    return (e.get("RAY_SUBSTRATE_AUTH_TOKEN") or "").strip() or None


class SubstrateSettings:
    """Configuration of the Substrate backend; ``from_env`` reads it.

    Args:
        endpoint: ate-env-api ``host:port``.
        auth_token: Bearer token, or None.
        atespace: Atespace of the environments.
        template: Template of new environments; None for the server's default.
        worker_selector: Worker selector of new environments and copies.
        suspend_mode: ``local`` or ``durable``.
        rpc_timeout: Deadline of a control call without its own timeout.
        client_factory: Test hook (see ``_RAY_SUBSTRATE_CLIENT_FACTORY``).
    """

    def __init__(
        self,
        *,
        endpoint: str = DEFAULT_ENDPOINT,
        auth_token: Optional[str] = None,
        atespace: str = DEFAULT_ATESPACE,
        template: Optional[str] = None,
        worker_selector: Optional[Dict[str, str]] = None,
        suspend_mode: str = "local",
        rpc_timeout: float = DEFAULT_RPC_TIMEOUT_S,
        client_factory: Optional[str] = None,
    ):
        self.endpoint = endpoint
        self.auth_token = auth_token
        self.atespace = atespace
        self.template = template
        self.worker_selector = worker_selector
        self.suspend_mode = suspend_mode.lower()
        if self.suspend_mode not in ("local", "durable"):
            raise ValueError(
                "RAY_SUBSTRATE_SUSPEND_MODE must be local or durable, "
                f"not {suspend_mode!r}"
            )
        self.rpc_timeout = float(rpc_timeout)
        if not (math.isfinite(self.rpc_timeout) and self.rpc_timeout > 0):
            raise ValueError(
                "RAY_SUBSTRATE_RPC_TIMEOUT_S must be a positive number of seconds, "
                f"not {rpc_timeout!r}"
            )
        self.client_factory = client_factory

    @classmethod
    def from_env(
        cls, environ: Optional[Mapping[str, str]] = None
    ) -> "SubstrateSettings":
        """Read the settings from ``environ`` (default ``os.environ``)."""
        e = os.environ if environ is None else environ
        selector = e.get("RAY_SUBSTRATE_WORKER_SELECTOR", "")
        return cls(
            endpoint=e.get("RAY_SUBSTRATE_ENDPOINT") or DEFAULT_ENDPOINT,
            auth_token=_read_token(e),
            atespace=e.get("RAY_SUBSTRATE_ATESPACE") or DEFAULT_ATESPACE,
            template=e.get("RAY_SUBSTRATE_TEMPLATE") or None,
            worker_selector=_parse_pairs(selector) if selector.strip() else None,
            suspend_mode=e.get("RAY_SUBSTRATE_SUSPEND_MODE") or "local",
            rpc_timeout=float(
                e.get("RAY_SUBSTRATE_RPC_TIMEOUT_S") or DEFAULT_RPC_TIMEOUT_S
            ),
            client_factory=e.get(_CLIENT_FACTORY_ENV) or None,
        )

    def placement(self) -> Tuple[Optional[Dict[str, str]], Optional[str]]:
        """Return ``(worker_selector, template)`` for a create.

        Returns:
            The worker selector (None for no placement) and the template
            (None for the server's default).
        """
        selector = dict(self.worker_selector) if self.worker_selector else None
        return selector, self.template or None


# ---------------------------------------------------------------------------
# Process-wide state: one event loop thread, one client per endpoint
# ---------------------------------------------------------------------------


class _BoundedDict:
    """A thread-safe dict that drops its least recently used entries past ``cap``."""

    def __init__(self, cap: int = _MAP_CAP, name: Optional[str] = None):
        self._data: "collections.OrderedDict[Any, Any]" = collections.OrderedDict()
        self._lock = threading.Lock()
        self.cap = cap
        self.name = name

    def get(self, key: Any, default: Any = None) -> Any:
        with self._lock:
            if key not in self._data:
                return default
            self._data.move_to_end(key)
            return self._data[key]

    def __contains__(self, key: Any) -> bool:
        with self._lock:
            return key in self._data

    def __setitem__(self, key: Any, value: Any) -> None:
        dropped = []
        with self._lock:
            self._data[key] = value
            self._data.move_to_end(key)
            while len(self._data) > self.cap:
                dropped.append(self._data.popitem(last=False)[0])
        if dropped and self.name:
            logger.warning(
                "Substrate backend: forgot %d %s, such as %s",
                len(dropped),
                self.name,
                dropped[0],
            )

    def pop(self, key: Any, default: Any = None) -> Any:
        with self._lock:
            return self._data.pop(key, default)

    def clear(self) -> None:
        with self._lock:
            self._data.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._data)


def _init_process_state() -> None:
    """Set (or, in a forked child, reset) every piece of per-process state."""
    global _lock, _loop, _loop_thread, _clients, _client_locks, _warned
    global _meta, _retired, _used_handles, _handle_locks, _path_locks
    global _server_features, _forked_with_clients, _background, _drain_events
    global _epoch
    _lock = threading.Lock()
    _loop = None
    _loop_thread = None
    _clients = {}
    _client_locks = {}
    _warned = set()
    # Bumped by shutdown(): a client looked up before it is not used after.
    _epoch = 0
    # Background deletes in flight, which shutdown() lets finish.
    _background = set()
    # The event of each loop that tells background deletes to make their last
    # attempt now (shutdown() sets it).
    _drain_events = weakref.WeakKeyDictionary()
    # Set in a child of os.fork() whose parent had clients (see below).
    _forked_with_clients = False
    # Config of the sandboxes this process knows, for execs and checkpoints.
    _meta = _BoundedDict(
        name="sandbox configs (later commands on those sandboxes use defaults)"
    )
    # Ids checkpointed with leave_running=False: their checkpoint owns them.
    _retired = _BoundedDict(
        _RETIRED_CAP, name="checkpointed sandboxes (delete() of one now deletes it)"
    )
    # substrate:// handles used up in this process: "resumed" or "deleted".
    _used_handles = _BoundedDict(
        name="used-up substrate:// handles (they could be restored again)"
    )
    # The GetServerInfo features of each client's server, asked once.
    _server_features = weakref.WeakKeyDictionary()
    # Locks of the substrate:// handles of this process, while in use.
    _handle_locks = weakref.WeakValueDictionary()
    # In-process locks of checkpoint paths, while in use: on NFS, flock is a
    # POSIX lock, which the threads of one process share.
    _path_locks = weakref.WeakValueDictionary()


# What a forked child inherited from its parent's backend: kept referenced
# forever, because destroying a grpc.aio channel (or its loop) in the child
# runs gRPC's C++ teardown on state that the fork left unusable, which can
# crash or hang the child inside os.fork() itself.
_abandoned_after_fork: List[Any] = []


def _after_fork_in_child() -> None:
    # A grpc.aio channel does not survive os.fork(): the child of a process
    # that had one would crash or hang on its first call. So such a child
    # refuses to make calls (see _shared_client); a child of a process that
    # had no client yet starts over with its own.
    had_clients = bool(_clients)
    _abandoned_after_fork.append(
        (_clients, _loop, _loop_thread, _server_features, _background, _drain_events)
    )
    _init_process_state()
    global _forked_with_clients
    _forked_with_clients = had_clients


_init_process_state()
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)


def _warn_once(key: str, msg: str, *args: Any) -> None:
    with _lock:
        if key in _warned:
            return
        _warned.add(key)
    logger.warning(msg, *args)


# The epoch of the shared client this thread looked up last (None: a client
# of its own), so that a call doesn't take a client of a loop that shutdown()
# stopped meanwhile onto a new loop.
_tls = threading.local()


def _get_loop_locked() -> asyncio.AbstractEventLoop:
    """Return this process's background event loop, starting it once.

    The caller holds ``_lock``.
    """
    global _loop, _loop_thread
    if _loop is None:
        loop = asyncio.new_event_loop()
        _drain_events[loop] = asyncio.Event()
        thread = threading.Thread(
            target=loop.run_forever, name="ray-substrate-backend", daemon=True
        )
        thread.start()
        _loop, _loop_thread = loop, thread
    return _loop


def _submit(coro: Coroutine, background: bool = False) -> concurrent.futures.Future:
    """Schedule ``coro`` on the loop; ``background`` ones shutdown() waits for."""
    # Under _lock, so that shutdown() (which swaps the loop under it first)
    # cancels whatever was scheduled on the loop it stops.
    with _lock:
        epoch = getattr(_tls, "epoch", None)
        if epoch is not None and epoch != _epoch:
            coro.close()
            raise _shut_down()
        fut = asyncio.run_coroutine_threadsafe(coro, _get_loop_locked())
        if background:
            _background.add(fut)
    if background:
        fut.add_done_callback(_background.discard)
    return fut


async def _pause(seconds: float) -> None:
    """Sleep between delete attempts: ``seconds``, or briefly once shutdown()
    wants background deletes done (it waits for them, within its timeout)."""
    event = _drain_events.get(asyncio.get_running_loop())
    if event is None:
        await asyncio.sleep(seconds)
    elif event.is_set():
        await asyncio.sleep(min(seconds, _DRAIN_PAUSE_S))
    else:
        try:
            await asyncio.wait_for(event.wait(), seconds)
        except asyncio.TimeoutError:
            pass


_factory_modules: Dict[str, Any] = {}


def _load_factory(spec: str) -> Any:
    """Load ``package.module:attr`` or ``/path/to/file.py:attr``."""
    target, _, attr = spec.rpartition(":")
    if target.endswith(".py") or os.sep in target:
        with _lock:
            module = _factory_modules.get(target)
        if module is None:
            name = (
                "_substrate_client_factory_"
                + uuid.uuid5(uuid.NAMESPACE_URL, target).hex
            )
            module_spec = importlib.util.spec_from_file_location(name, target)
            module = importlib.util.module_from_spec(module_spec)
            # Registered, as an import would: classes find their module.
            sys.modules[name] = module
            module_spec.loader.exec_module(module)
            with _lock:
                module = _factory_modules.setdefault(target, module)
        return getattr(module, attr)
    from ray.experimental.sandbox.backend.registry import load_import_path

    return load_import_path(spec)


async def _make_client(settings: SubstrateSettings) -> Any:
    if settings.client_factory:
        return _load_factory(settings.client_factory)(settings)
    try:
        import ate_env_rl
    except ImportError as err:
        raise ImportError(SDK_MISSING_MESSAGE) from err
    # Built on the loop thread: a grpc.aio channel belongs to the loop that
    # creates it. One channel (one HTTP/2 connection) per process. An empty
    # token sends none; None would make the SDK read SUBSTRATE_ENV_AUTH_TOKEN,
    # which this backend doesn't use.
    return ate_env_rl.Client(settings.endpoint, auth_token=settings.auth_token or "")


def _shared_client(settings: SubstrateSettings) -> Any:
    key = (settings.client_factory, settings.endpoint, settings.auth_token)
    with _lock:
        if _forked_with_clients:
            raise SandboxError(
                "The Substrate sandbox backend was used before os.fork(), and "
                "its gRPC channel doesn't survive a fork: create sandboxes "
                "only after forking, or start workers with spawn"
            )
        client = _clients.get(key)
        _tls.epoch = _epoch
        if client is not None:
            return client
        if threading.current_thread() is _loop_thread:
            # Building it would wait on this very thread.
            raise SandboxError(
                "Substrate client looked up on the backend's event loop "
                "thread before it exists; resolve it on the calling thread"
            )
        key_lock = _client_locks.setdefault(key, threading.Lock())
    # One creator per key, so that racing threads don't build extra channels.
    with key_lock:
        with _lock:
            client = _clients.get(key)
            epoch = _tls.epoch = _epoch
        if client is None:
            fut = _submit(_make_client(settings))
            try:
                client = fut.result(settings.rpc_timeout)
            except concurrent.futures.TimeoutError as err:
                fut.cancel()
                raise SandboxTimeoutError(
                    f"Timed out after {settings.rpc_timeout}s creating the "
                    "Substrate client"
                ) from err
            except concurrent.futures.CancelledError as err:
                raise _shut_down() from err
            with _lock:
                if epoch != _epoch:  # its loop was stopped meanwhile
                    raise _shut_down()
                _clients[key] = client
    return client


def _shut_down() -> SandboxError:
    return SandboxError(
        "The Substrate sandbox backend was shut down during the call; retry it"
    )


def shutdown(timeout: float = 5.0) -> None:
    """Close this process's clients and stop its event loop (runs at exit).

    Background deletes in flight (of replaced checkpoints, and of copies or
    environments that a timed-out call may still make) first get one last
    attempt, within ``timeout``. Calls still running on the loop then fail
    with ``SandboxError``.
    """
    global _loop, _loop_thread, _epoch
    with _lock:
        loop, thread, clients = _loop, _loop_thread, list(_clients.values())
        pending = list(_background)
        _background.clear()
        _clients.clear()
        _loop, _loop_thread = None, None
        _epoch += 1
    if loop is None:
        return
    deadline = time.monotonic() + timeout
    if pending:
        event = _drain_events.get(loop)
        if event is not None:
            loop.call_soon_threadsafe(event.set)
        concurrent.futures.wait(pending, timeout=timeout)

    async def _close():
        for client in clients:
            close = getattr(client, "close", None)
            if close is not None:
                try:
                    await close()
                except Exception:
                    pass
        # Calls that other threads still wait for: fail them, rather than
        # leave them waiting on a stopped loop.
        for task in asyncio.all_tasks():
            if task is not asyncio.current_task():
                task.cancel()

    try:
        asyncio.run_coroutine_threadsafe(_close(), loop).result(
            max(deadline - time.monotonic(), 0.1)
        )
    except Exception:
        pass
    loop.call_soon_threadsafe(loop.stop)
    if thread is not None:
        thread.join(max(deadline - time.monotonic(), 0.1))
        if not thread.is_alive():
            loop.close()  # its selector and self-pipe descriptors


atexit.register(shutdown)


def _sdk_version() -> str:
    try:
        from importlib.metadata import version

        return version("ate-env-rl")
    except Exception:
        return "(unknown version)"


def _egress_policy_type(client: Any) -> Optional[type]:
    """The SDK's ``EgressPolicy``, from the module of ``client``'s class."""
    module = sys.modules.get(type(client).__module__)
    return getattr(module, "EgressPolicy", None)


@functools.lru_cache(maxsize=None)
def _create_takes_egress_policy(client_type: type) -> bool:
    """Whether ``client_type.create`` takes ``egress_policy`` (asked once)."""
    return _accepts(getattr(client_type, "create", None), "egress_policy")


def _accepts(fn: Callable, name: str) -> bool:
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    return name in params or any(p.kind == p.VAR_KEYWORD for p in params.values())


def _check_timeout(timeout: Optional[float], default: float) -> float:
    """Return ``timeout`` (``default`` if None); a non-positive one expired."""
    if timeout is None:
        return default
    value = float(timeout)
    if not math.isfinite(value):
        raise ValueError(f"timeout must be a finite number of seconds, not {timeout}")
    if value <= 0:
        raise SandboxTimeoutError(f"Timed out: the timeout was {timeout}s")
    return value


# ---------------------------------------------------------------------------
# Errors and statuses, matched by name so that a fake client works too
# ---------------------------------------------------------------------------


def _code_name(err: BaseException) -> Optional[str]:
    code = getattr(err, "code", None)
    if callable(code):  # a raw grpc.RpcError
        try:
            code = code()
        except Exception:
            return None
    return getattr(code, "name", None)


def _is_not_found(err: BaseException) -> bool:
    return type(err).__name__ == "NotFoundError" or _code_name(err) == "NOT_FOUND"


def _is_aborted(err: BaseException) -> bool:
    if _code_name(err) == "ABORTED":
        return True
    # Fallback for an error without a status code: ate-env-api relays
    # Substrate's "another operation is in progress" for a busy source.
    return "another operation is in progress" in str(err)


def _is_no_snapshot(err: BaseException) -> bool:
    """Whether a fork failed because its source has never run.

    On a template without a ready golden snapshot, an environment that never
    woke holds no snapshot to copy (its suspend was a no-op).
    """
    failed_precondition = (
        type(err).__name__ == "FailedPreconditionError"
        or _code_name(err) == "FAILED_PRECONDITION"
    )
    return failed_precondition and "no external snapshot" in str(err)


def _maybe_env_gone(err: BaseException) -> bool:
    """A guest call error that may mean the environment itself is gone.

    The guest answers NotFound for a missing file too, and the router turns
    a call to a deleted environment into UNIMPLEMENTED ("actor ... not
    found"), so callers confirm with a control call.
    """
    return _is_not_found(err) or (
        _code_name(err) == "UNIMPLEMENTED" and "not found" in str(err)
    )


def _is_missing_dir(err: BaseException) -> bool:
    """A process start that failed on a missing directory (chdir ENOENT)."""
    return not isinstance(err, SandboxError) and (
        "no such file or directory" in str(err).lower()
    )


def _map_error(err: BaseException, default: type, what: str) -> SandboxError:
    if isinstance(err, SandboxTimeoutError):
        return SandboxTimeoutError(f"{what}: {err}")
    if isinstance(err, SandboxError):
        return err
    if _is_not_found(err):
        return SandboxNotFoundError(f"{what}: {err}")
    if isinstance(err, (TimeoutError, concurrent.futures.TimeoutError)):
        return SandboxTimeoutError(f"{what}: timed out {err}")
    return default(f"{what}: {type(err).__name__}: {err}")


def _sandbox_status(status: Any) -> SandboxStatus:
    """Map an ate-env-api EnvironmentStatus (enum or int) to SandboxStatus."""
    names = {
        1: "RESUMING",
        2: "RUNNING",
        3: "SUSPENDING",
        4: "SUSPENDED",
        5: "PAUSING",
        6: "PAUSED",
        7: "CRASHED",
        8: "DELETING",
    }
    name = getattr(status, "name", None) or names.get(int(status), "")
    return {
        "RUNNING": SandboxStatus.RUNNING,
        "RESUMING": SandboxStatus.PENDING,
        "SUSPENDING": SandboxStatus.PAUSED,
        "SUSPENDED": SandboxStatus.PAUSED,
        "PAUSING": SandboxStatus.PAUSED,
        "PAUSED": SandboxStatus.PAUSED,
        "CRASHED": SandboxStatus.ERROR,
        "DELETING": SandboxStatus.TERMINATED,
    }.get(name, SandboxStatus.ERROR)


# ---------------------------------------------------------------------------
# Checkpoint handles and files
# ---------------------------------------------------------------------------


def _carried(config: Mapping[str, Any]) -> Dict[str, Any]:
    return {k: config[k] for k in _CARRIED if config.get(k) not in (None, {}, "")}


def _make_handle(
    atespace: str, env_id: str, config: Mapping[str, Any], generation: str
) -> str:
    # The generation tells the checkpoints of one environment apart (resumed
    # in place, then checkpointed again), so that each has its own handle.
    query = {"g": generation}
    carried = _carried(config)
    if carried:
        blob = base64.urlsafe_b64encode(json.dumps(carried).encode()).decode()
        query["c"] = blob.rstrip("=")
    return f"{HANDLE_SCHEME}{atespace}/{env_id}?{urllib.parse.urlencode(query)}"


def _is_handle(checkpoint: str) -> bool:
    """Whether ``checkpoint`` is a ``substrate://`` handle (any case)."""
    return checkpoint[: len(HANDLE_SCHEME)].lower() == HANDLE_SCHEME


def _parse_handle(handle: str) -> Dict[str, Any]:
    malformed = SandboxError(f"Malformed Substrate checkpoint handle {handle!r}")
    if not _is_handle(handle):
        raise malformed
    rest, _, query = handle[len(HANDLE_SCHEME) :].partition("?")
    atespace, _, env_id = rest.partition("/")
    params = urllib.parse.parse_qs(query)
    generation = params.get("g", [""])[0]
    if not atespace or not env_id or "/" in env_id or not generation:
        raise malformed
    config: Any = {}
    blob = params.get("c", [""])[0]
    if blob:
        blob += "=" * (-len(blob) % 4)
        try:  # binascii.Error and JSONDecodeError are ValueErrors
            config = json.loads(base64.urlsafe_b64decode(blob.encode()))
        except (ValueError, UnicodeDecodeError):
            raise malformed from None
    if not isinstance(config, dict) or not isinstance(config.get("env") or {}, dict):
        raise malformed
    return {
        "env_id": env_id,
        "atespace": atespace,
        "config": config,
        "generation": generation,
    }


def _handle_key(record: Mapping[str, Any]) -> Tuple[str, str, str]:
    """What identifies a handle's checkpoint, however the handle is spelled."""
    return (record["atespace"], record["env_id"], record["generation"])


def handle_info(handle: str) -> Dict[str, Any]:
    """Return what a ``substrate://`` handle tells a restore that schedules it.

    A handle restores on any node, and carries the checkpointed sandbox's
    ``cpu`` and ``memory`` (None when it had none).

    Args:
        handle: A ``substrate://`` handle, as a string.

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


def _read_json(path: str) -> Optional[Dict[str, Any]]:
    for attempt in range(2):
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            return None
        except OSError as err:
            # On NFS, a read that races another client's os.replace can get
            # ESTALE once: the new file is there on a second look.
            if err.errno != errno.ESTALE or attempt:
                raise
    return None


class _HandleLock:
    """A threading lock that a WeakValueDictionary can hold."""

    def __init__(self):
        self._lock = threading.Lock()

    def acquire(self, timeout: float = -1) -> bool:
        return self._lock.acquire(timeout=timeout)

    def release(self) -> None:
        self._lock.release()

    def __enter__(self) -> "_HandleLock":
        self._lock.acquire()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._lock.release()


class _FileLock:
    """An flock on a checkpoint's lock file, which holds the checkpoint's state.

    The state (env_id, atespace, generation, status) lives in the locked file
    itself, read and written through the locked descriptor: on NFS, taking
    the lock revalidates that file's cached data, where a lookup of another
    file in the directory can still see a stale entry for a few seconds.

    ``shared`` takes LOCK_SH (copies, which only read), else LOCK_EX.
    ``create`` creates the file (writing a checkpoint); otherwise a missing
    file raises FileNotFoundError. A per-path in-process lock comes first,
    since on NFS an flock is a POSIX lock that a process's threads share.
    Once locked, the path must still name the locked file (a delete may have
    removed it meanwhile): if not, a creator starts over, others raise
    FileNotFoundError.
    """

    def __init__(
        self, path: str, timeout: float, shared: bool = False, create: bool = False
    ):
        self.path = path
        self.timeout = timeout
        self.shared = shared
        self.create = create
        self._fd: Optional[int] = None
        self._plock: Optional[_HandleLock] = None

    def __enter__(self) -> "_FileLock":
        # The real path: a symlink to a checkpoint shares the lock of its
        # target.
        key = os.path.realpath(self.path)
        with _lock:
            plock = _path_locks.get(key)
            if plock is None:
                plock = _path_locks[key] = _HandleLock()
        deadline = time.monotonic() + self.timeout
        if not plock.acquire(timeout=max(self.timeout, 0)):
            raise SandboxTimeoutError(
                f"Timed out after {self.timeout}s waiting for {self.path}"
            )
        self._plock = plock
        try:
            self._lock_file(deadline)
        except BaseException:
            self._plock = None
            plock.release()
            raise
        return self

    def _lock_file(self, deadline: float) -> None:
        if self.create:
            flags = os.O_RDWR | os.O_CREAT
        else:
            flags = os.O_RDONLY if self.shared else os.O_RDWR
        mode = fcntl.LOCK_SH if self.shared else fcntl.LOCK_EX
        missing = 0
        while True:
            try:
                fd = os.open(self.path, flags, 0o600)
            except FileNotFoundError:
                missing += 1
                if not self.create or missing > 3:
                    raise
                # A delete removed the checkpoint directory meanwhile: a
                # creator makes it again.
                _make_checkpoint_dir(os.path.dirname(self.path))
                continue
            delay = 0.005
            while True:
                try:
                    fcntl.flock(fd, mode | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        os.close(fd)
                        raise SandboxTimeoutError(
                            f"Timed out after {self.timeout}s waiting for {self.path}"
                        ) from None
                    time.sleep(delay)
                    delay = min(delay * 2, 0.1)
            try:
                held, named = os.fstat(fd), os.stat(self.path)
                same = (held.st_dev, held.st_ino) == (named.st_dev, named.st_ino)
            except FileNotFoundError:
                same = False
            if same:
                self._fd = fd
                return
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
            if not self.create:
                raise FileNotFoundError(errno.ENOENT, "checkpoint removed", self.path)

    def read_state(self) -> Optional[Dict[str, Any]]:
        """The state in the lock file, or None if it holds none."""
        chunks, offset = [], 0
        while True:
            chunk = os.pread(self._fd, 65536, offset)
            if not chunk:
                break
            chunks.append(chunk)
            offset += len(chunk)
        data = b"".join(chunks)
        if not data.strip():
            return None
        try:
            return json.loads(data)
        except ValueError as err:
            raise SandboxError(f"Corrupt checkpoint state in {self.path}") from err

    def write_state(self, state: Mapping[str, Any]) -> None:
        """Replace the state in the lock file, durably (needs LOCK_EX)."""
        data = json.dumps(state).encode()
        os.pwrite(self._fd, data, 0)
        os.ftruncate(self._fd, len(data))
        os.fsync(self._fd)

    def __exit__(self, *exc: Any) -> None:
        try:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
        finally:
            os.close(self._fd)
            self._fd = None
            plock, self._plock = self._plock, None
            plock.release()


def _unlink(path: str) -> None:
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


def _make_checkpoint_dir(path: str) -> None:
    """Create a checkpoint directory (0700, as gVisor's), if missing.

    On NFS, a lookup cached before another node created the directory (a
    negative dentry) can make it look missing while mkdir finds it there:
    listing the parent refreshes that, and the creation is retried.
    """
    for _ in range(2):
        try:
            os.makedirs(path, mode=0o700, exist_ok=True)
            return
        except (FileExistsError, FileNotFoundError):
            pass
        try:
            os.listdir(os.path.dirname(path) or ".")
        except OSError:
            pass
    os.makedirs(path, mode=0o700, exist_ok=True)


def _new_env_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:20]}"


def _argv(command: Union[str, List[str]], shell: str) -> List[str]:
    """Return the argv that runs a command as gVisor would."""
    if isinstance(command, str):
        return [shell, "-c", command]
    return [str(a) for a in command]


def _resolve(path: str, workdir: Optional[str]) -> str:
    """Resolve a relative guest path against the sandbox's workdir (or /)."""
    if not posixpath.isabs(path):
        return posixpath.join(workdir or "/", path)
    return path


def _nonzero_size(value: Any) -> bool:
    try:
        return bool(parse_memory_bytes(value))
    except (TypeError, ValueError):
        return bool(value)


def _used_up(checkpoint: str, how: str) -> SandboxError:
    if how == "deleted":
        return SandboxError(f"Substrate checkpoint {checkpoint!r} was deleted")
    return SandboxError(
        f"Substrate checkpoint {checkpoint!r} was already resumed in place "
        "(single use)"
    )


# ---------------------------------------------------------------------------
# Backend
# ---------------------------------------------------------------------------


class _NoopImageManager:
    """Substrate pulls images itself; nothing is cached on the Ray node."""

    images_dir = ""

    def pull_image(self, image: str, timeout_seconds: float = 120.0, **kwargs) -> str:
        return image

    def release_image(self, *args, **kwargs) -> None:
        return None


class SubstrateSandboxBackend(BaseSandboxBackend):
    """Sandbox backend on Agent Substrate; see the module docstring.

    Thread-safe. All instances in a process share one event loop thread and
    one client per endpoint and token, so one instance per thread is cheap.

    Args:
        image_manager: Unused; Substrate pulls images itself.
        settings: Configuration; None reads the environment.
        client: A client object to use instead of the shared one.
    """

    needs_image_manager = False
    checkpoint_format = "substrate"

    def __init__(
        self,
        image_manager: Optional[Any] = None,
        *,
        settings: Optional[SubstrateSettings] = None,
        client: Optional[Any] = None,
    ):
        super().__init__(image_manager=image_manager or _NoopImageManager())
        self.settings = settings or SubstrateSettings.from_env()
        self._client = client
        if client is None and not self.settings.client_factory:
            if importlib.util.find_spec("ate_env_rl") is None:
                raise ImportError(SDK_MISSING_MESSAGE)

    # --- plumbing ---

    @property
    def client(self) -> Any:
        """The client this backend talks to ate-env-api with.

        The process-wide one is looked up on each use rather than kept, so
        that a backend built before ``os.fork()`` uses the child's client.
        """
        if self._client is not None:
            _tls.epoch = None
            return self._client
        return _shared_client(self.settings)

    def _features(self, client: Any) -> Tuple[str, ...]:
        """The server's GetServerInfo features, asked once per client."""
        with _lock:
            try:
                features = _server_features.get(client)
            except TypeError:  # not weakly referenceable: ask every time
                features = None
        if features is not None:
            return features
        info = self._run(client.server_info())
        features = tuple(getattr(info, "features", ()) or ())
        with _lock:
            try:
                _server_features[client] = features
            except TypeError:
                pass
        return features

    def _egress_policy(self, client: Any) -> Dict[str, Any]:
        """The create argument that denies all egress (``network="none"``).

        Sent when the server takes ``egress_policy`` and the SDK can send
        it. Otherwise nothing is sent, which an ate-env-api with a default
        egress policy would turn into that policy: such a server, with an SDK
        that can't send one, is refused.
        """
        try:
            features = self._features(client)
        except Exception as err:
            if _code_name(err) != "UNIMPLEMENTED":
                raise SandboxCreationError(
                    "Could not read ate-env-api's features (GetServerInfo: "
                    f"{type(err).__name__}: {err})"
                ) from err
            features = ()  # a server that predates GetServerInfo
        if SERVER_EGRESS_FEATURE in features:
            policy = _egress_policy_type(client)
            if policy is not None and _create_takes_egress_policy(type(client)):
                return {"egress_policy": policy()}
        if SERVER_DEFAULT_EGRESS_FEATURE in features:
            raise SandboxCreationError(
                f"ate-env-api at {self.settings.endpoint} gives an environment "
                "created without an egress policy its default one, and "
                f"ate-env-rl {_sdk_version()} can't send the deny-all policy that "
                'network="none" needs: install an ate-env-rl release with '
                "EgressPolicy"
            )
        return {}

    def _require_fork(self) -> None:
        """Check, once per client, that the SDK and the server can fork."""
        client = self.client
        if not hasattr(client, "fork"):
            raise SandboxError(
                f"ate-env-rl {_sdk_version()} has no Client.fork "
                "(ForkEnvironment), which copy restores and "
                f"checkpoint(leave_running=True) need: install {FORK_SDK_REQUIREMENT}, "
                "or restore with resume_in_place=True"
            )
        try:
            features = self._features(client)
        except Exception as err:
            raise SandboxError(
                "Could not check that ate-env-api serves ForkEnvironment "
                f"(GetServerInfo: {type(err).__name__}: {err})"
            ) from err
        if SERVER_FORK_FEATURE not in features:
            raise SandboxError(
                f"ate-env-api at {self.settings.endpoint} does not serve "
                f"ForkEnvironment (its features lack {SERVER_FORK_FEATURE!r}), which "
                "copy restores and checkpoint(leave_running=True) need: upgrade "
                "ate-env-api, or restore with resume_in_place=True"
            )

    def _require_suspend_mode(self) -> None:
        try:
            params = inspect.signature(self.client.suspend).parameters
        except (TypeError, ValueError):
            return
        if "mode" not in params and not any(
            p.kind == p.VAR_KEYWORD for p in params.values()
        ):
            raise SandboxError(
                f"ate-env-rl {_sdk_version()} has no Client.suspend(mode=...): "
                "install a newer ate-env-rl"
            )

    def _run(
        self, coro: Coroutine, timeout: Optional[float] = None, bounded: bool = True
    ) -> Any:
        """Run ``coro`` on the loop and wait at most ``timeout`` seconds.

        ``timeout`` None means ``RAY_SUBSTRATE_RPC_TIMEOUT_S``; with
        ``bounded=False`` it means no deadline.
        """
        fut = _submit(coro)
        if timeout is None and bounded:
            timeout = self.settings.rpc_timeout
        try:
            return fut.result(timeout)
        except concurrent.futures.TimeoutError as err:
            # Not the builtin TimeoutError before Python 3.11.
            fut.cancel()
            raise SandboxTimeoutError(f"Timed out after {timeout}s") from err
        except concurrent.futures.CancelledError as err:
            raise _shut_down() from err

    def _deadline(self, timeout: Optional[float]) -> float:
        """How long a suspend may take: ``timeout`` plus grace."""
        return _check_timeout(timeout, self.settings.rpc_timeout) + (
            0.0 if timeout is None else _GRACE_S
        )

    def _atespace(self, sandbox_id: str) -> str:
        """The atespace of a sandbox: a restore's is its checkpoint's."""
        meta = _meta.get(sandbox_id)
        return (meta or {}).get("atespace") or self.settings.atespace

    def _env(self, sandbox_id: str) -> Any:
        return self.client.env(sandbox_id, atespace=self._atespace(sandbox_id))

    # The helpers below run on the event loop thread, so they take the client
    # from their caller: looking it up there could wait on the loop itself.

    @staticmethod
    async def _delete_until_gone(
        client: Any, env_id: str, atespace: str, budget: float
    ) -> Optional[BaseException]:
        """Delete ``env_id``, retrying ABORTED (a busy source) for ``budget`` s.

        A checkpoint environment can be busy with the forks of copies. Returns
        None once it is gone, else the last error.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + budget
        delay = _FORK_BACKOFF_FIRST_S
        while True:
            try:
                await client.delete(env_id, atespace=atespace)
                return None
            except Exception as err:
                if _is_not_found(err):
                    return None
                pause = delay * random.uniform(0.5, 1.5)
                if not _is_aborted(err) or loop.time() + pause >= deadline:
                    return err
                await _pause(pause)
                delay = min(delay * 2, _FORK_BACKOFF_MAX_S)

    def _release_in_background(self, env_id: str, atespace: Optional[str]):
        """Delete a checkpoint environment that no checkpoint names any more."""
        client = self.client
        atespace = atespace or self.settings.atespace

        async def _release():
            if await self._delete_until_gone(
                client, env_id, atespace, self.settings.rpc_timeout
            ):
                await self._delete_eventually_coro(client, [env_id], atespace)

        return _submit(_release(), background=True)

    def _delete_eventually(self, env_ids: List[str], atespace: str):
        """Delete copies that a failed fork call may still make.

        A fork that timed out on the client can still finish on the server,
        so a single delete can come too early. Retry, with growing pauses, for
        ``RAY_SUBSTRATE_RPC_TIMEOUT_S`` (NotFound until then is expected).
        ``shutdown()`` (at exit) has them retry quickly, while it waits.
        """
        return _submit(
            self._delete_eventually_coro(self.client, env_ids, atespace),
            background=True,
        )

    async def _delete_eventually_coro(
        self, client: Any, env_ids: List[str], atespace: str
    ) -> None:
        horizon = self.settings.rpc_timeout
        pending, waited, pause = set(env_ids), 0.0, _EVENTUAL_DELETE_FIRST_S
        while pending:
            for env_id in list(pending):
                try:
                    await client.delete(env_id, atespace=atespace)
                    pending.discard(env_id)
                except Exception:
                    pass
            if waited >= horizon:
                return
            await _pause(pause)
            waited += pause
            pause = min(pause * 2, horizon)

    def _check_live(self, sandbox_id: str) -> None:
        with _lock:
            retired = sandbox_id in _retired
        if retired:
            raise SandboxNotFoundError(
                f"Sandbox {sandbox_id} was checkpointed with leave_running=False "
                "and belongs to its checkpoint now; restore the checkpoint"
            )

    # --- lifecycle ---

    def _validate_config(
        self, config: Any, error: type = SandboxCreationError, when: str = ""
    ) -> None:
        # Any set value counts, capabilities=[] ("none") too; no mounts is {}.
        # Docker's default capabilities, which the HTTP API passes when a
        # request names none, count as unset: the template decides. Restore
        # applies the same rules to the options it is given.
        bad = []
        for name, unset in _UNSUPPORTED.items():
            value = getattr(config, name, unset)
            if value in (unset, {}):
                continue
            if name == "capabilities":
                try:
                    if set(value) == set(DOCKER_DEFAULT_CAPABILITIES):
                        continue
                except TypeError:
                    bad.append(f"capabilities={value!r}")
                    continue
            bad.append(name)
        network = getattr(config, "network", None)
        if network is not None and network != "none":
            bad.append(f"network={network!r}")
        if _nonzero_size(getattr(config, "disk", 0)):
            bad.append("disk")
        if bad:
            raise error(
                f"The Substrate sandbox backend can't honor {', '.join(bad)}"
                f"{when}: the Substrate template decides network, isolation and "
                "resources"
            )
        ignored = [
            name
            for name, default in _IGNORED.items()
            if getattr(config, name, default) not in (default, None)
        ]
        if ignored:
            _warn_once(
                "ignored:" + ",".join(ignored),
                "SubstrateSandboxBackend does not enforce %s: the Substrate "
                "template decides resources",
                ignored,
            )

    def check_resources(self, cpu: float = 0.0, memory: Union[str, int, float] = 0):
        """Nothing to check on this node: the Substrate template sizes sandboxes."""
        return None

    def create_sandbox(self, config: SandboxConfig) -> str:
        self._validate_config(config)
        selector, template = self.settings.placement()
        if "@sha256:" not in config.image:
            _warn_once(
                "unpinned",
                "image %r is not pinned by digest; ate-env-api needs repo@sha256:...",
                config.image,
            )
        env_id = _new_env_id(_ID_PREFIX)
        timeout = config.timeout_seconds
        atespace = self.settings.atespace
        client = self.client
        # network="none": deny all egress, where the server can be told to.
        egress = self._egress_policy(client)
        try:
            env = self._run(
                client.create(
                    env_id,
                    atespace=atespace,
                    template_name=template,
                    rootfs_image=config.image,
                    worker_selector=selector,
                    **egress,
                ),
                timeout=timeout if timeout and timeout > 0 else None,
            )
        except SandboxTimeoutError as err:
            # The server may still finish the create, after a first delete
            # would have found nothing: keep deleting until it's gone.
            self._delete_eventually([env_id], atespace)
            raise SandboxCreationError(
                f"Substrate create of {env_id} timed out after {timeout}s"
            ) from err
        except Exception as err:
            raise _map_error(
                err, SandboxCreationError, f"Substrate create {env_id} ({config.image})"
            ) from err
        with _lock:
            _meta[env.id] = {
                "image": config.image,
                "shell": config.shell or DEFAULT_SHELL,
                "env": dict(config.env or {}),
                "workdir": config.workdir,
                "cpu": config.cpu,
                "memory": config.memory,
                "atespace": atespace,
            }
        return env.id

    def delete_sandbox(self, sandbox_id: str) -> None:
        with _lock:
            if sandbox_id in _retired:
                return  # its checkpoint owns it
            meta = _meta.get(sandbox_id)
            if meta is not None:
                meta["deleting"] = True  # see get_termination_reason
        try:
            self._run(
                self.client.delete(sandbox_id, atespace=self._atespace(sandbox_id))
            )
        except Exception as err:
            if not _is_not_found(err):
                # Still there: keep its config (workdir, env) for later calls.
                if meta is not None:
                    meta.pop("deleting", None)
                raise _map_error(
                    err, SandboxError, f"Substrate delete {sandbox_id}"
                ) from err
        _meta.pop(sandbox_id, None)

    def get_status(self, sandbox_id: str) -> SandboxStatus:
        with _lock:
            if sandbox_id in _retired:
                # Its checkpoint owns it now, as a gVisor sandbox checkpointed
                # with leave_running=False is gone.
                return SandboxStatus.TERMINATED
        try:
            info = self._run(
                self.client.get(sandbox_id, atespace=self._atespace(sandbox_id))
            )
        except Exception as err:
            if _is_not_found(err):
                return SandboxStatus.TERMINATED
            raise _map_error(err, SandboxError, f"Substrate get {sandbox_id}") from err
        return _sandbox_status(info.status)

    def get_termination_reason(self, sandbox_id: str) -> Optional[str]:
        try:
            status = self.get_status(sandbox_id)
        except SandboxError as err:
            # Unknown for now (ate-env-api unreachable, say): not terminated.
            logger.debug("Substrate status of %s unknown: %s", sandbox_id, err)
            return None
        if status == SandboxStatus.ERROR:
            return "Substrate environment crashed"
        with _lock:
            meta = _meta.get(sandbox_id)
            tracked = (
                meta is not None
                and not meta.get("deleting")
                and sandbox_id not in _retired
            )
        if status == SandboxStatus.TERMINATED and tracked:
            # Not deleted by delete(): something else deleted it.
            return "Substrate environment was deleted outside this runtime"
        return None

    def get_config(self, sandbox_id: str) -> SandboxConfig:
        """Return the configuration of a sandbox this process tracks.

        Args:
            sandbox_id: The sandbox's id.

        Returns:
            The sandbox's image, cpu, memory, env, workdir and shell; other
            options are at their defaults (the template decides them).

        Raises:
            SandboxNotFoundError: This process doesn't track the sandbox.
        """
        self._check_live(sandbox_id)
        with _lock:
            meta = _meta.get(sandbox_id)
        if meta is None:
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
        )

    # --- commands and files ---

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
        if user is not None:
            raise SandboxExecError(
                "The Substrate sandbox backend does not support exec(user=...)"
            )
        self._check_live(sandbox_id)
        if timeout is not None:
            # As on gVisor, a timeout that has run out fails before the command
            # starts. Below the wire's microsecond, it would round to none.
            timeout = max(_check_timeout(timeout, 0.0), 1e-6)
        with _lock:
            meta = _meta.get(sandbox_id) or {}
        argv = _argv(command, shell or meta.get("shell") or DEFAULT_SHELL)
        env = {**(meta.get("env") or {}), **(env or {})}
        workdir = meta.get("workdir")
        cwd = cwd or workdir or ""
        t0 = time.monotonic()
        what = f"Substrate exec in {sandbox_id}"
        try:
            chunks, exit_info = self._exec(sandbox_id, argv, cwd, env, timeout)
        except Exception as err:
            if not (cwd == workdir and _is_missing_dir(err)):
                raise self._guest_error(
                    err, sandbox_id, SandboxExecError, what
                ) from err
            # gVisor creates a missing workdir; here the first command in it
            # does (an RPC only when the directory is missing).
            self._make_workdir(sandbox_id, workdir, err, what)
            try:
                chunks, exit_info = self._exec(sandbox_id, argv, cwd, env, timeout)
            except Exception as retry_err:
                raise self._guest_error(
                    retry_err, sandbox_id, SandboxExecError, what
                ) from retry_err
        duration = time.monotonic() - t0
        timed_out = getattr(exit_info, "timed_out", None)
        if timed_out is None:
            timed_out = (
                bool(timeout) and exit_info.exit_code == 137 and duration >= timeout
            )
        if timed_out:
            raise SandboxTimeoutError(
                f"Command timed out after {timeout}s in {sandbox_id}"
            )
        if combine_output:
            output = b"".join(data for _, data in chunks)
            return ExecResult(exit_info.exit_code, "", "", duration, output=output)
        stdout = b"".join(data for name, data in chunks if name == "stdout")
        stderr = b"".join(data for name, data in chunks if name == "stderr")
        return ExecResult(
            exit_info.exit_code,
            stdout.decode("utf-8", errors="replace"),
            stderr.decode("utf-8", errors="replace"),
            duration,
        )

    def _make_workdir(
        self, sandbox_id: str, workdir: str, err: BaseException, what: str
    ) -> None:
        """Create a missing workdir, after a start that failed with ENOENT.

        The guest's error doesn't tell a missing directory from a missing
        program, so the workdir is created only if it is missing; otherwise
        the start's error stands. A workdir that can't be created raises.
        """
        try:
            _, exit_info, stderr = self._system_sh(
                sandbox_id, '[ -d "$1" ] && exit 3; mkdir -p -- "$1"', workdir
            )
        except Exception as mkdir_err:
            raise self._guest_error(
                mkdir_err, sandbox_id, SandboxExecError, what
            ) from mkdir_err
        if exit_info.exit_code == 3:  # it exists: the program is missing
            raise self._guest_error(err, sandbox_id, SandboxExecError, what) from err
        if exit_info.exit_code != 0:
            raise SandboxExecError(
                f"{what}: can't create the workdir {workdir!r}: {stderr.strip()}"
            )

    def _system_sh(
        self, sandbox_id: str, script: str, *args: str
    ) -> Tuple[str, Any, str]:
        """Run a backend helper script with /bin/sh and the system PATH.

        Not with the sandbox's env, whose PATH can lack the tools. Returns
        stdout, the exit info and stderr.
        """
        chunks, exit_info = self._exec(
            sandbox_id,
            ["/bin/sh", "-c", script, "sh", *args],
            "/",
            {"PATH": _SYSTEM_PATH},
            _GRACE_S,
        )
        stdout = b"".join(d for n, d in chunks if n == "stdout").decode(
            "utf-8", errors="replace"
        )
        stderr = b"".join(d for n, d in chunks if n == "stderr").decode(
            "utf-8", errors="replace"
        )
        return stdout, exit_info, stderr

    def _exec(
        self,
        sandbox_id: str,
        argv: List[str],
        cwd: str,
        env: Dict[str, str],
        timeout: Optional[float],
    ) -> Tuple[List[Tuple[str, bytes]], Any]:
        """Run ``argv`` in the guest: StartProcess, then its output stream.

        The same two calls as the SDK's ``Env.shell``, without its
        ``sh -c`` and its text decoding: raw chunks, in the order they come.
        Returns the ``("stdout" | "stderr", bytes)`` chunks and the exit info.
        """
        env_handle = self._env(sandbox_id)

        async def _go():
            proc = None
            try:
                proc = await env_handle.start_process(
                    argv, cwd=cwd, env=env or None, timeout=timeout
                )
                chunks, exit_info = [], None
                async for out in proc.output(follow=True):
                    if out.stdout is not None:
                        chunks.append(("stdout", out.stdout))
                    elif out.stderr is not None:
                        chunks.append(("stderr", out.stderr))
                    elif out.exit is not None:
                        exit_info = out.exit
            except asyncio.CancelledError:
                # The caller gave up (its deadline, or shutdown): stop the
                # command too, rather than leave it running in the guest.
                kill = getattr(proc, "kill", None)
                if kill is not None:
                    try:
                        await asyncio.wait_for(kill(), _KILL_S)
                    except BaseException:
                        pass
                raise
            if exit_info is None:
                raise SandboxExecError("output stream ended before the process exited")
            return chunks, exit_info

        return self._run(
            _go(),
            # Without a timeout, exec waits as long as the command runs, as on
            # gVisor. With one, the guest kills the command then; the output
            # stream can stay open past it (a descendant that left the
            # command's session holds it), so stop waiting soon after.
            timeout=timeout + _EXEC_GRACE_S if timeout else None,
            bounded=False,
        )

    def _guest_error(
        self, err: BaseException, sandbox_id: str, default: type, what: str
    ) -> SandboxError:
        """Map a guest call's error; SandboxNotFoundError only if the env is gone."""
        if isinstance(err, SandboxError):
            return _map_error(err, default, what)
        if _maybe_env_gone(err):
            try:
                info = self._run(
                    self.client.get(sandbox_id, atespace=self._atespace(sandbox_id))
                )
            except Exception as get_err:
                if _is_not_found(get_err):
                    return SandboxNotFoundError(f"{what}: sandbox not found: {err}")
            else:
                if _sandbox_status(info.status) == SandboxStatus.TERMINATED:
                    # DELETING: as good as gone.
                    return SandboxNotFoundError(f"{what}: sandbox deleted: {err}")
            # The environment is there: a missing file, say, as on gVisor.
            return default(f"{what}: {type(err).__name__}: {err}")
        return _map_error(err, default, what)

    def write_file(
        self,
        sandbox_id: str,
        path: str,
        content: Union[str, bytes],
        append: bool = False,
    ) -> None:
        self._check_live(sandbox_id)
        with _lock:
            meta = _meta.get(sandbox_id) or {}
        # The guest resolves relative paths against its own working directory
        # (the image's WORKDIR): resolve them against the workdir, or /, as
        # commands do.
        path = _resolve(path, meta.get("workdir"))
        data = content.encode() if isinstance(content, str) else bytes(content)
        what = f"Substrate write {path} in {sandbox_id}"
        offset = 0
        if append:
            # The size of what the path names (a symlink's target): a missing
            # file is empty, a failed stat an error, never a truncation.
            try:
                out, exit_info, stderr = self._system_sh(
                    sandbox_id,
                    'if [ -e "$1" ]; then stat -L -c %s -- "$1"; else echo 0; fi',
                    path,
                )
            except Exception as err:
                raise self._guest_error(err, sandbox_id, SandboxError, what) from err
            try:
                if exit_info.exit_code != 0:
                    raise ValueError(stderr.strip())
                offset = int(out.strip())
            except ValueError as err:
                raise SandboxError(
                    f"{what}: can't read the size to append at: {err}"
                ) from None
        try:
            self._run(self._env(sandbox_id).write_file(path, data, seek_offset=offset))
        except Exception as err:
            raise self._guest_error(err, sandbox_id, SandboxError, what) from err

    def read_file(self, sandbox_id: str, path: str) -> bytes:
        self._check_live(sandbox_id)
        with _lock:
            meta = _meta.get(sandbox_id) or {}
        path = _resolve(path, meta.get("workdir"))
        try:
            return self._run(self._env(sandbox_id).read_file_bytes(path))
        except Exception as err:
            raise self._guest_error(
                err, sandbox_id, SandboxError, f"Substrate read {path} in {sandbox_id}"
            ) from err

    # --- checkpoint ---

    def _suspend(self, sandbox_id: str, timeout: Optional[float]) -> None:
        self._require_suspend_mode()
        mode = (
            _SUSPEND_DURABLE
            if self.settings.suspend_mode == "durable"
            else _SUSPEND_LOCAL
        )
        try:
            self._run(
                self.client.suspend(
                    sandbox_id, atespace=self._atespace(sandbox_id), mode=mode
                ),
                timeout=self._deadline(timeout),
            )
        except Exception as err:
            raise _map_error(
                err, SandboxError, f"Substrate suspend {sandbox_id}"
            ) from err

    def _wake(self, env_id: str, atespace: str) -> None:
        """Wake a suspended environment with one short command."""
        env_handle = self.client.env(env_id, atespace=atespace)

        async def _go():
            proc = await env_handle.start_process(["true"], timeout=_GRACE_S)
            async for _ in proc.output(follow=True):
                pass

        try:
            self._run(_go(), timeout=2 * _GRACE_S)
        except Exception as err:
            raise _map_error(err, SandboxError, f"Substrate wake of {env_id}") from err

    def _fork(
        self,
        env_id: str,
        atespace: str,
        timeout: Optional[float],
        worker_selector: Optional[Dict[str, str]] = None,
        source: Optional[Callable[[], Tuple[str, str]]] = None,
        deadline: Optional[float] = None,
    ) -> str:
        """Copy ``env_id`` once (ForkEnvironment, count 1); returns the copy.

        Substrate refuses a fork of a source that another operation holds,
        such as a concurrent fork of the same checkpoint, with ABORTED. Retry
        that with jittered exponential backoff until ``timeout`` (default
        ``RAY_SUBSTRATE_RPC_TIMEOUT_S``) runs out, or until ``deadline`` (a
        ``time.monotonic()`` value), so concurrent copies of one checkpoint
        serialize; an attempt in flight then gets grace to finish.
        ``source``, if given,
        is called before each attempt and returns the ``(env_id, atespace)``
        to fork now (it raises if there is nothing left to fork). A source
        that never ran, on a template without a ready golden snapshot, holds
        no snapshot to copy (FailedPrecondition): it is woken once and the
        fork retried.
        """
        if deadline is None:
            deadline = time.monotonic() + _check_timeout(
                timeout, self.settings.rpc_timeout
            )
        budget = deadline - time.monotonic()
        self._require_fork()
        copy_id = _new_env_id(_ID_PREFIX)
        delay = _FORK_BACKOFF_FIRST_S
        woken = False
        while True:
            if source is not None:
                env_id, atespace = source()
            kwargs: Dict[str, Any] = {"atespace": atespace, "ids": [copy_id]}
            if worker_selector:
                kwargs["worker_selector"] = worker_selector
            try:
                (env,) = self._run(
                    self.client.fork(env_id, 1, **kwargs),
                    timeout=max(deadline - time.monotonic(), _FORK_MIN_ATTEMPT_S)
                    + _GRACE_S,
                )
            except Exception as err:
                aborted = _is_aborted(err)
                pause = delay * random.uniform(0.5, 1.5)
                # Another attempt while the timeout lasts; one in flight
                # then gets grace to finish.
                if aborted and time.monotonic() + pause < deadline:
                    time.sleep(pause)
                    delay = min(delay * 2, _FORK_BACKOFF_MAX_S)
                    continue
                if _is_no_snapshot(err) and not woken:
                    # The source never ran, on a template without a ready
                    # golden snapshot: its suspend made none. Wake it (one
                    # cheap command) so that the fork's suspend makes one.
                    woken = True
                    self._wake(env_id, atespace)
                    continue
                if source is not None and _is_not_found(err):
                    # Replaced meanwhile: copy the new one, while time is left.
                    if source()[0] != env_id and time.monotonic() < deadline:
                        continue
                if not (aborted or _is_not_found(err)):
                    # A timeout or a lost answer: the server may still make
                    # the copy. An error answer too: the server undoes a failed
                    # fork, but a delete that fails there leaves the copy. So
                    # delete it once it exists.
                    self._delete_eventually([copy_id], atespace)
                if aborted:
                    raise SandboxError(
                        f"Substrate fork of {env_id}: the source stayed busy for "
                        f"{budget:.0f}s (concurrent forks of one environment are "
                        f"serialized; server-side coalescing is planned): "
                        f"{err}"
                    ) from err
                raise _map_error(
                    err, SandboxError, f"Substrate fork of {env_id}"
                ) from err
            if env.id != copy_id:
                self._delete_eventually([env.id, copy_id], atespace)
                raise SandboxError(f"ForkEnvironment returned {env.id}, not {copy_id}")
            return env.id

    def checkpoint_sandbox(
        self,
        sandbox_id: str,
        checkpoint_path: Optional[str] = None,
        leave_running: bool = True,
        compression: str = "none",
        exclude_committed_zero_pages: bool = True,
        direct: bool = False,
        timeout_seconds: float = 30.0,
        remote: bool = False,
        **kwargs,
    ) -> Dict[str, Any]:
        """Checkpoint a sandbox; see the module docstring for the semantics.

        Args:
            sandbox_id: The sandbox to checkpoint.
            checkpoint_path: Directory to write the checkpoint to; None
                returns a ``substrate://`` handle instead.
            leave_running: Copy the sandbox into the checkpoint (True), or
                suspend it and make it the checkpoint (False).
            compression: Ignored: Substrate keeps the snapshot.
            exclude_committed_zero_pages: Ignored.
            direct: Ignored.
            timeout_seconds: How long the suspend or fork may take (plus
                grace).
            remote: Whether ``checkpoint_path`` is on storage every node
                mounts, recorded in the manifest as on gVisor.
            **kwargs: Other gVisor options, ignored.

        Returns:
            ``{"checkpoint_path": CheckpointPath, "env_id": <checkpoint env>}``.
        """
        self._check_live(sandbox_id)
        _check_timeout(timeout_seconds, self.settings.rpc_timeout)
        if checkpoint_path:
            checkpoint_path = str(checkpoint_path)
            if "://" in checkpoint_path:
                raise SandboxError(
                    f"checkpoint_path {checkpoint_path!r} is a URL: pass a "
                    "directory, or none for a substrate:// handle"
                )
            if remote and not os.path.isabs(checkpoint_path):
                raise SandboxError(
                    "A remote checkpoint_path must be absolute, since other "
                    f"nodes restore from it: got {checkpoint_path!r}"
                )
            checkpoint_path = os.path.abspath(checkpoint_path)
            self._check_checkpoint_dir(checkpoint_path)
        atespace = self._atespace(sandbox_id)
        config = dict(_meta.get(sandbox_id) or {})
        if leave_running:
            # The checkpoint is a copy, born suspended. The fork suspends the
            # sandbox too, for the length of the call: its next call wakes it.
            env_id = self._fork(sandbox_id, atespace, timeout_seconds)
        else:
            self._suspend(sandbox_id, timeout_seconds)
            env_id = sandbox_id
        record = {
            "env_id": env_id,
            "atespace": atespace,
            "source": sandbox_id,
            "config": _carried(config),
            # Tells this checkpoint from a later one of the same environment
            # (resumed in place, then checkpointed again).
            "generation": uuid.uuid4().hex,
        }
        if not checkpoint_path:
            path = CheckpointPath(
                _make_handle(atespace, env_id, config, record["generation"]),
                remote=True,
                cpu=config.get("cpu"),
                memory=config.get("memory"),
            )
        else:
            try:
                node_id = self._write_checkpoint(
                    checkpoint_path, record, config, leave_running, remote
                )
            except BaseException:
                # No checkpoint holds the environment: a copy is deleted, and
                # a suspended sandbox stays this runtime's (it wakes on its
                # next call).
                if leave_running:
                    self._delete_eventually([env_id], atespace)
                raise
            path = CheckpointPath(
                checkpoint_path,
                node_id=node_id,
                remote=remote,
                cpu=config.get("cpu"),
                memory=config.get("memory"),
            )
        if not leave_running:
            _retired[sandbox_id] = True
        return {"checkpoint_path": path, "env_id": env_id}

    @staticmethod
    def _check_checkpoint_dir(checkpoint_path: str) -> None:
        """Refuse a non-empty directory that holds no checkpoint, as gVisor does."""
        try:
            names = set(os.listdir(checkpoint_path))
        except FileNotFoundError:
            return
        except NotADirectoryError:
            raise SandboxError(f"{checkpoint_path!r} is not a directory") from None
        # A lone lock file is what a deleted checkpoint can leave behind, and
        # a lock file with the state directory one whose delete stopped half
        # way (it holds the checkpoint's state).
        leftover = LOCK_FILE in names and names <= {LOCK_FILE, "state"}
        if names - {LOCK_FILE} and MANIFEST not in names and not leftover:
            raise SandboxError(
                f"Refusing to checkpoint into {checkpoint_path!r}: it is not empty "
                "and holds no checkpoint"
            )

    def _checkpoint_lock(
        self, checkpoint: str, shared: bool = False, create: bool = False
    ):
        """The lock of a checkpoint, which for a path holds its state.

        For a path it is an ``flock`` on ``<path>/.substrate.lock``, whose
        content is the checkpoint's authoritative state (see ``_FileLock``):
        writing, resuming in place and deleting take it exclusively, a copy
        takes it shared, briefly, before and after its fork (not across it).
        ``manifest.json`` is written alongside, for ``#67485`` readers.
        Handles change nothing on disk: their lock is in-process.
        """
        if _is_handle(checkpoint):
            key = _handle_key(_parse_handle(checkpoint))
            with _lock:
                lock = _handle_locks.get(key)
                if lock is None:
                    lock = _handle_locks[key] = _HandleLock()
            return lock
        return _FileLock(
            os.path.join(checkpoint, LOCK_FILE),
            self.settings.rpc_timeout,
            shared=shared,
            create=create,
        )

    def _write_checkpoint(
        self,
        checkpoint_path: str,
        record: Dict[str, Any],
        config: Dict[str, Any],
        leave_running: bool,
        remote: bool,
    ) -> Optional[str]:
        # Only the directory before the lock: a state directory without a
        # manifest would make a racing checkpoint refuse the path.
        _make_checkpoint_dir(checkpoint_path)
        manifest_file = os.path.join(checkpoint_path, MANIFEST)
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
            cwd=config.get("workdir") or "/",
            leave_running=leave_running,
            remote=remote,
        )
        manifest["backend"] = "substrate"
        manifest["substrate"] = record
        with self._checkpoint_lock(checkpoint_path, create=True) as lock:
            old = lock.read_state()
            _write_json(manifest_file, manifest)
            os.makedirs(
                os.path.join(checkpoint_path, "state"), mode=0o700, exist_ok=True
            )
            lock.write_state({**record, "status": _ACTIVE})
        # A new checkpoint at a path replaces the one there, as on gVisor. A
        # used-up one is not released: resumed, it is a sandbox again, and a
        # delete in flight deletes it itself.
        old = old or {}
        if (
            old.get("status") == _ACTIVE
            and old.get("env_id")
            and old["env_id"] != record["env_id"]
        ):
            _retired.pop(old["env_id"], None)
            self._release_in_background(old["env_id"], old.get("atespace"))
        return manifest.get("node_id")

    # --- restore ---

    def _record(self, checkpoint: str, state: Optional[Dict[str, Any]]):
        """The record in a path checkpoint's state, or raise why there's none."""
        if state is None:
            try:
                manifest = _read_json(os.path.join(checkpoint, MANIFEST))
            except NotADirectoryError:
                manifest = None
            if manifest is None:
                raise SandboxError(f"No checkpoint at {checkpoint!r}")
            raise SandboxError(f"{checkpoint!r} is not a Substrate checkpoint")
        status = state.get("status")
        if status != _ACTIVE:
            raise _used_up(checkpoint, status)
        return state

    def _load(self, checkpoint: str) -> Dict[str, Any]:
        """Return the record of a checkpoint (handle or path)."""
        if _is_handle(checkpoint):
            record = _parse_handle(checkpoint)
            used = _used_handles.get(_handle_key(record))
            if used is not None:
                raise _used_up(checkpoint, used)
            return record
        try:
            with self._checkpoint_lock(checkpoint, shared=True) as lock:
                state = lock.read_state()
        except (FileNotFoundError, NotADirectoryError):
            state = None
        return self._record(checkpoint, state)

    def _use_up(self, checkpoint: str, how: str) -> Dict[str, Any]:
        """Mark a checkpoint used (``resumed`` or ``deleted``), once.

        A path checkpoint already marked ``deleted`` can be deleted again (a
        delete that failed half way). Returns the record it used up.
        """
        if _is_handle(checkpoint):
            with self._checkpoint_lock(checkpoint):
                record = self._load(checkpoint)
                _used_handles[_handle_key(record)] = how
            return record
        try:
            with self._checkpoint_lock(checkpoint) as lock:
                state = lock.read_state()
                if how == _DELETED and (state or {}).get("status") == _DELETED:
                    return state
                record = self._record(checkpoint, state)
                lock.write_state({**record, "status": how})
        except (FileNotFoundError, NotADirectoryError):
            self._record(checkpoint, None)  # raises
        return record

    def _copy(self, checkpoint: str, timeout: float) -> Tuple[str, Dict[str, Any]]:
        """Return a new copy of a checkpoint, and the record it copied.

        The state is read before each fork attempt, so a copy waiting behind
        other forks follows a new checkpoint at the path and stops when the
        checkpoint is used up. After the fork it is read once more: if the
        checkpoint changed meanwhile (resumed in place and checkpointed
        again, or replaced: its old environment may have been resumed too),
        the copy may hold a resumed sandbox's later state, so it is deleted
        and the checkpoint now there is copied, until ``timeout`` runs out.
        If the checkpoint was used up, the restore fails.
        """
        selector = self.settings.placement()[0]
        current: Dict[str, Any] = {}
        deadline = time.monotonic() + _check_timeout(timeout, self.settings.rpc_timeout)

        def source() -> Tuple[str, str]:
            current["record"] = self._load(checkpoint)
            record = current["record"]
            return record["env_id"], record.get("atespace") or self.settings.atespace

        while True:
            copy = self._fork("", "", None, selector, source=source, deadline=deadline)
            record = current["record"]
            atespace = record.get("atespace") or self.settings.atespace
            try:
                after = self._load(checkpoint)
            except SandboxError as err:
                self._delete_eventually([copy], atespace)
                raise SandboxError(
                    f"Substrate checkpoint {checkpoint!r} was used up while it was "
                    f"being copied; deleted the copy: {err}"
                ) from err
            if (after["env_id"], after.get("generation")) == (
                record["env_id"],
                record.get("generation"),
            ):
                return copy, record
            self._delete_eventually([copy], atespace)
            if time.monotonic() + _FORK_MIN_ATTEMPT_S >= deadline:
                raise SandboxError(
                    f"Substrate checkpoint {checkpoint!r} was checkpointed again "
                    "while it was being copied, until the restore's timeout ran "
                    "out; deleted the copy"
                )

    def restore_sandbox(
        self,
        checkpoint_path: str,
        cpu: Optional[float] = None,
        memory: Optional[Union[str, int, float]] = None,
        background: Optional[bool] = None,
        direct: bool = False,
        timeout_seconds: float = 30.0,
        remote: Optional[bool] = None,
        resume_in_place: bool = False,
        **kwargs,
    ) -> str:
        """Restore a checkpoint; see the module docstring for the semantics.

        Args:
            checkpoint_path: The ``CheckpointPath``, path, or handle that
                ``checkpoint`` returned.
            cpu: Not enforced: the template decides resources.
            memory: Not enforced.
            background: Ignored.
            direct: Ignored.
            timeout_seconds: How long a copy may take, waiting for other
                copies of the same checkpoint included (plus grace).
            remote: Ignored: a Substrate checkpoint restores on any node that
                can read its path or handle.
            resume_in_place: Hand back the checkpointed environment itself,
                without a call, and use the checkpoint up, instead of making
                a copy (the default).
            **kwargs: ``env`` adds to the checkpoint's environment variables,
                ``workdir`` (absolute) replaces its working directory, and
                ``shell`` its shell. ``image``, if
                given, must be the checkpoint's. The options that ``create``
                can't honor (``network`` other than ``"none"``, ``dns``,
                ``cidr_allowlist``, ``capabilities`` other than Docker's
                defaults, ``mounts`` other than ``{}``, a non-zero ``disk``)
                raise ``SandboxError``, as in ``create``. Others, such as
                gVisor's ``_oci_spec_transform_fn``, are ignored.

        Returns:
            The restored sandbox's id.
        """
        _check_timeout(timeout_seconds, self.settings.rpc_timeout)
        given = {
            k: kwargs[k] for k in (*_UNSUPPORTED, "network", "disk") if k in kwargs
        }
        for name, value in (("cpu", cpu), ("memory", memory)):
            if value is not None:
                given[name] = value
        if kwargs.get("rootless") is not None:
            given["rootless"] = kwargs["rootless"]
        self._validate_config(
            SimpleNamespace(**given), error=SandboxError, when=" on restore"
        )
        workdir = kwargs.get("workdir")
        if workdir and not posixpath.isabs(workdir):
            raise SandboxError(f"workdir must be an absolute path, got {workdir!r}")
        checkpoint = str(checkpoint_path)
        image = kwargs.get("image")
        if image is not None:
            recorded = (self._load(checkpoint).get("config") or {}).get("image")
            if recorded and image != recorded:
                raise SandboxError(
                    f"Checkpoint {checkpoint!r} is of image {recorded!r}, not {image!r}"
                )
        if resume_in_place:
            record = self._use_up(checkpoint, _RESUMED)
            new_id = record["env_id"]
            _retired.pop(new_id, None)
            # No RPC: Substrate wakes the environment on its next call.
        else:
            new_id, record = self._copy(checkpoint, timeout_seconds)
        config = dict(record.get("config") or {})
        if kwargs.get("env"):
            config["env"] = {**(config.get("env") or {}), **kwargs["env"]}
        if workdir:
            config["workdir"] = workdir
        if kwargs.get("shell"):
            config["shell"] = kwargs["shell"]
        if cpu is not None:
            config["cpu"] = cpu
        if memory is not None:
            config["memory"] = memory
        # The checkpoint's atespace, where a copy is made too.
        config["atespace"] = record.get("atespace") or self.settings.atespace
        _meta[new_id] = config
        return new_id

    def delete_checkpoint(self, checkpoint_path: str) -> None:
        """Delete a checkpoint's environment and files; later restores fail.

        Args:
            checkpoint_path: The ``CheckpointPath``, path, or handle that
                ``checkpoint`` returned.

        Raises:
            SandboxError: The checkpoint was used up, or its environment
                couldn't be deleted in time (the backend keeps trying).
        """
        checkpoint = str(checkpoint_path)
        is_path = not _is_handle(checkpoint)
        link = None
        if is_path:
            # Only the path's safety before the lock: the state under the lock
            # decides, also for a delete that stopped half way (no manifest),
            # and a lookup there revalidates what NFS may have cached.
            real = refuse_unsafe_checkpoint_dir(checkpoint)
            if os.path.islink(checkpoint.rstrip(os.sep) or os.sep):
                link = checkpoint
            checkpoint = real
        # Before the checkpoint is marked deleted: without a client, it stays.
        client = self.client
        record = self._use_up(checkpoint, _DELETED)
        env_id = record["env_id"]
        atespace = record.get("atespace") or self.settings.atespace
        _retired.pop(env_id, None)
        _meta.pop(env_id, None)
        budget = self.settings.rpc_timeout
        try:
            err = self._run(
                self._delete_until_gone(client, env_id, atespace, budget),
                timeout=budget + _GRACE_S,
            )
        except Exception as run_err:
            err = run_err
        if is_path:
            # The checkpoint is gone either way: its files too.
            if self._remove_checkpoint_files(checkpoint, record.get("generation")):
                if link is not None:
                    _unlink(link)
        if err is not None:
            self._delete_eventually([env_id], atespace)
            raise _map_error(
                err,
                SandboxError,
                f"Substrate delete of checkpoint {checkpoint} (still retrying in "
                "the background)",
            ) from err

    def _remove_checkpoint_files(
        self, checkpoint: str, generation: Optional[str]
    ) -> bool:
        """Remove a deleted checkpoint's files, unless a new one replaced it.

        The state directory goes first and the lock file last, so that what
        is left at any point reads as a checkpoint being deleted. Returns
        whether the directory is gone.
        """
        try:
            with self._checkpoint_lock(checkpoint) as lock:
                state = lock.read_state() or {}
                if (
                    state.get("status") != _DELETED
                    or state.get("generation") != generation
                ):
                    return False  # a checkpoint written meanwhile: keep it
                shutil.rmtree(os.path.join(checkpoint, "state"), ignore_errors=True)
                _unlink(os.path.join(checkpoint, MANIFEST))
                _unlink(os.path.join(checkpoint, LOCK_FILE))
        except (FileNotFoundError, NotADirectoryError):
            return False
        try:
            os.rmdir(checkpoint)
        except OSError:
            return False  # not empty: someone else's files, or a new checkpoint
        return True

    def pause_sandbox(
        self, sandbox_id: str, timeout_seconds: Optional[float] = None
    ) -> None:
        self._check_live(sandbox_id)
        self._suspend(sandbox_id, timeout_seconds)

    def resume_sandbox(
        self, sandbox_id: str, timeout_seconds: Optional[float] = None
    ) -> None:
        self._check_live(sandbox_id)
        # Substrate wakes a suspended environment on its next call.
        return None

    # --- extras ---

    def server_info(self, timeout: float = 30.0) -> Any:
        """Return ate-env-api's GetServerInfo answer."""
        return self._run(self.client.server_info(), timeout=timeout)


__all__ = [
    "SubstrateSandboxBackend",
    "SubstrateSettings",
    "handle_info",
    "shutdown",
]
