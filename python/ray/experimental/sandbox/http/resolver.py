"""Creating and resolving the named detached ``SandboxHost`` actors.

Shared by the REST app (``app.py``) and the gRPC facade, and free of FastAPI
so the facade runs without the Serve extra.
"""

import asyncio
import hashlib
import itertools
import logging
import os
import re
import secrets
import string
import threading
import time
import uuid
from collections import OrderedDict
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from ray.experimental.sandbox.http.host import SandboxHost
from ray.experimental.sandbox.http.host_channel import HostChannel, HostChannelError
from ray.experimental.sandbox.http.node_host import (
    CHANNEL_METHODS,
    SandboxNodeHost,
    _at_least,
)
from ray.experimental.sandbox.http.schemas import SandboxAPISettings
from ray.experimental.sandbox.placement import image_scheduling_strategy
from ray.util.annotations import PublicAPI

logger = logging.getLogger(__name__)

SANDBOX_ID_PREFIX = "sb-"

# 22 hex chars (the gRPC facade's id shape too): long enough that random ids
# never collide in practice, so a fresh create skips get_if_exists and a
# collision could only fail loudly, never attach a second client to someone
# else's sandbox.
_SANDBOX_ID_HEX_CHARS = 22


# Name prefix of the per-node hosts (host_mode="node"); not SANDBOX_ID_PREFIX,
# so listings never mistake a host for a sandbox.
NODE_HOST_PREFIX = "sandbox-node-host-"
# Long polls (describe, get_exec) from every sandbox on a node share one host.
_NODE_HOST_MAX_CONCURRENCY = 100_000
# How long the list of nodes that can run sandboxes is reused.
_NODES_TTL_SECONDS = 30.0
# Node listings start at most this often: each lookup of an id whose node
# the last listing lacks needs a new one.
_MIN_LISTING_SECONDS = 1.0
# Bounds one probe of a host for room, including the host's lookup and a
# slab's placement. The host gets what is left of it and takes no share
# afterwards (see SandboxNodeHost.admit).
_ADMIT_TIMEOUT_SECONDS = 2.0
# How many hosts one create asks for room before it turns to Ray for a group
# of its own, and how long a replica skips a host that answered "full" to a
# demand no larger. Without them a create on a nearly full cluster would ask
# every host in turn.
_MAX_ADMIT_PROBES = 4
_FULL_HOST_SECONDS = 1.0
# How long a listing waits for the node hosts to report their sandboxes.
_LIST_HOSTS_SECONDS = 10.0
# How long prestart waits for the hosts it started to answer.
_PRESTART_SECONDS = 300.0
# The least time between two attempts to connect a host's channel. Calls to
# that host go through Ray until an attempt succeeds.
_CHANNEL_RETRY_SECONDS = 30.0
_CHANNEL_CONNECT_SECONDS = 10.0
# A channel call still unanswered this long after its own wait_seconds closes
# the channel, and calls to that host use Ray, which notices a dead node.
# Longer than the facade waits for any call, so a call never fails over the
# channel sooner than it would over Ray.
_CHANNEL_REPLY_SECONDS = 15.0
# A hosted sandbox's id names its node, so any resolver finds the sandbox
# without a registry: "sb-", then the first _NODE_PREFIX_CHARS hex characters
# of the node id, a marker that hex never contains, and 11 random base62
# characters (65 bits), 22 characters after "sb-" like every other sandbox
# id. The client SDK takes any base62 there.
_NODE_PREFIX_CHARS = 10
_HOSTED_MARKER = "z"
_BASE62 = string.digits + string.ascii_uppercase + string.ascii_lowercase
_HOSTED_ID = re.compile(
    rf"{SANDBOX_ID_PREFIX}([0-9a-f]{{{_NODE_PREFIX_CHARS}}}){_HOSTED_MARKER}"
    r"[0-9A-Za-z]{11}"
)


def _hosted_sandbox_id(node_id: str) -> str:
    random_part = "".join(secrets.choice(_BASE62) for _ in range(11))
    return (
        f"{SANDBOX_ID_PREFIX}{node_id[:_NODE_PREFIX_CHARS]}{_HOSTED_MARKER}"
        f"{random_part}"
    )


class _NoRoomError(Exception):
    """No node could take a hosted sandbox before its create's deadline."""


def _check_host_channel(settings: SandboxAPISettings) -> None:
    """Refuse ``host_channel`` on a TLS cluster; warn where it does nothing."""
    if not settings.host_channel:
        return
    if os.environ.get("RAY_USE_TLS", "0").lower() in ("1", "true"):
        raise ValueError(
            "host_channel=True can't be combined with RAY_USE_TLS=1: the "
            "channel would send in plaintext the command output and file "
            "contents that Ray sends over TLS. Set host_channel=False."
        )
    if settings.host_mode != "node":
        logger.warning(
            "host_channel=True has no effect with host_mode=%r: only node "
            "hosts serve the channel",
            settings.host_mode,
        )


class _ChannelSlot:
    """One event loop's channel to one node host (see host_channel)."""

    __slots__ = ("channel", "name", "retry_at", "task", "warned")

    def __init__(self, name: str) -> None:
        # The host actor's name, which ends with its node's id.
        self.name = name
        self.channel: Optional[HostChannel] = None
        self.retry_at = 0.0
        # The connect task while one runs (the loop keeps only weak
        # references to tasks).
        self.task: Optional[asyncio.Task] = None
        self.warned = False

    def unusable(self, reason: Any) -> None:
        """Log why the host's calls use Ray: one warning until a channel connects."""
        logger.log(
            logging.DEBUG if self.warned else logging.WARNING,
            "No channel to sandbox node host %s (its calls use Ray): %r",
            self.name,
            reason,
        )
        self.warned = True

    def close(self) -> None:
        """Run on the slot's event loop, including when evicted by a worker."""
        if self.task is not None:
            self.task.cancel()
        if self.channel is not None:
            self.channel.close()


class _HostedCall:
    """A call on a sandbox's host that follows the host across a restart.

    The resolver caches host handles, and a host started again under the same
    name (after its actor died) is a new actor: a call that fails because the
    cached one is gone looks the host up by name once and runs there. The new
    host has the sandboxes created on it and reports any other as
    terminated. Awaitable; a call nobody awaits still runs (on the cached
    host).
    """

    def __init__(
        self, handle: "HostedSandboxHandle", method: str, args: Any, kwargs: Any
    ) -> None:
        self._handle = handle
        self._method = method
        self._args = args
        self._kwargs = kwargs
        self._ref: Any = None
        self._sent: Any = None
        resolver = handle._resolver
        # Only methods in the host's read-only allowlist can be replayed.
        channel = (
            resolver._channel_for(handle.host, handle.host_name)
            if resolver is not None and method in CHANNEL_METHODS
            else None
        )
        if channel is not None:
            try:
                self._sent = channel.call(
                    method,
                    (handle.sandbox_id, *args),
                    kwargs,
                    # Every caller passes its long-poll budget by keyword.
                    float(kwargs.get("wait_seconds") or 0.0) + _CHANNEL_REPLY_SECONDS,
                )
            except HostChannelError:
                self._sent = None
        if self._sent is None:
            self._ref = self._submit()

    def _submit(self) -> Any:
        return getattr(self._handle.host, self._method).remote(
            self._handle.sandbox_id, *self._args, **self._kwargs
        )

    def __await__(self):
        return self._run().__await__()

    async def _run(self) -> Any:
        if self._sent is not None:
            try:
                return await self._sent
            except HostChannelError:
                # Only calls eligible for retry were sent over the channel.
                self._ref = self._submit()
        try:
            return await self._ref
        except Exception as exc:
            resolver = self._handle._resolver
            if (
                resolver is None
                or _is_actor_unavailable(exc)
                or not _is_actor_gone(exc)
            ):
                raise
            host = await asyncio.to_thread(resolver._refresh_host, self._handle)
            if host is None:
                raise
            return await getattr(host, self._method).remote(
                self._handle.sandbox_id, *self._args, **self._kwargs
            )


class _HostedMethod:
    __slots__ = ("_handle", "_method")

    def __init__(self, handle: "HostedSandboxHandle", method: str) -> None:
        self._handle = handle
        self._method = method

    def remote(self, *args: Any, **kwargs: Any) -> _HostedCall:
        return _HostedCall(self._handle, self._method, args, kwargs)


class HostedSandboxHandle:
    """A sandbox on a ``SandboxNodeHost``, with a ``SandboxHost`` handle's surface.

    ``handle.describe.remote(...)`` calls ``host.describe.remote(sandbox_id,
    ...)``, so the API layers drive both kinds of sandboxes the same way.
    """

    def __init__(
        self,
        host: Any,
        host_name: str,
        sandbox_id: str,
        resolver: Optional["RayActorHandleResolver"] = None,
    ) -> None:
        self.host = host
        self.host_name = host_name
        self.sandbox_id = sandbox_id
        self._resolver = resolver

    def __getattr__(self, name: str) -> _HostedMethod:
        if name.startswith("_"):
            raise AttributeError(name)
        return _HostedMethod(self, name)


def _probe_node() -> str:
    """Return the node on which Ray scheduled this resource request."""
    import ray

    return ray.get_runtime_context().get_node_id()


def _reservation_bundle(actor_options: Dict[str, Any]) -> Dict[str, float]:
    """The placement-group bundle that reserves what the host actor would have."""
    bundle: Dict[str, float] = {}
    if actor_options.get("num_cpus"):
        bundle["CPU"] = float(actor_options["num_cpus"])
    if actor_options.get("memory"):
        bundle["memory"] = float(actor_options["memory"])
    for key, value in (actor_options.get("resources") or {}).items():
        if value:
            bundle[key] = float(value)
    return bundle


def _new_random_sandbox_id() -> str:
    return f"{SANDBOX_ID_PREFIX}{uuid.uuid4().hex[:_SANDBOX_ID_HEX_CHARS]}"


def _sandbox_name_for_token(client_token: str) -> str:
    digest = hashlib.sha256(client_token.encode("utf-8")).hexdigest()
    return f"{SANDBOX_ID_PREFIX}{digest[:_SANDBOX_ID_HEX_CHARS]}"


def _is_unschedulable(exc: BaseException) -> bool:
    """True when Ray reports the actor can never fit the cluster's resources.

    Matched by class name for the same reason as ``_is_actor_gone``.
    """
    names = {type(exc).__name__, *(base.__name__ for base in type(exc).__mro__)}
    return any("ActorUnschedulableError" in name for name in names)


def _is_actor_unavailable(exc: BaseException) -> bool:
    """True when a remote call failed because the actor is *transiently*
    unreachable (a restart or network blip), not because it is gone.

    Ray makes ``ActorUnavailableError`` a subclass of ``RayActorError``, so
    this must be checked before ``_is_actor_gone`` — otherwise a recoverable
    blip is misread as a permanent death. Matched by class name for the same
    importability reason as ``_is_actor_gone``.
    """
    names = {type(exc).__name__, *(base.__name__ for base in type(exc).__mro__)}
    return any("ActorUnavailableError" in name for name in names)


def _is_actor_gone(exc: BaseException) -> bool:
    """True when a remote call failed because the actor no longer exists.

    Matched by class name because Ray re-raises remote failures as
    dynamically-built subclasses, and so this module stays importable (and
    unit-testable) without a live Ray context. Transient unreachability
    (``ActorUnavailableError``) is handled separately by
    ``_is_actor_unavailable`` and must be ruled out first.
    """
    names = {type(exc).__name__, *(base.__name__ for base in type(exc).__mro__)}
    return any("RayActorError" in name or "ActorDiedError" in name for name in names)


@PublicAPI(stability="alpha")
class RayActorHandleResolver:
    """Creates and resolves the named detached SandboxHost actors.

    The default (and only production) resolver; tests inject a fake with the
    same methods so the HTTP layer runs without a Ray cluster.

    Every method may wait on a GCS round trip, so the async layers call them
    from worker threads and the class is thread-safe. Handles of actors this
    resolver created under fresh random names are cached: such a name is
    never reused, so a cached handle can only go stale by its actor dying,
    which surfaces as "not found" on the next call. Deterministic names (a
    client token, a named sandbox) always resolve through ``ray.get_actor``,
    whose own cache follows actor deaths and re-creations.

    Args:
        settings: The sandbox API settings. The resolver uses their
            ``namespace`` for the sandbox actors, and ``host_mode`` chooses
            per-sandbox or per-node hosting.
        warm_templates: With ``host_mode="node"``, what each node host
            keeps booted ahead of creates: the ``warm_pool`` argument of
            ``SandboxNodeHost``. The gRPC facade builds it from
            ``settings.warm_pool``.

    Raises:
        ValueError: If ``settings.host_channel`` is set while Ray uses TLS
            (``RAY_USE_TLS=1``).
    """

    # Bounds the handle cache, far above the sandboxes one process serves.
    _MAX_CACHED_HANDLES = 65536
    # The host classes this resolver starts.
    _sandbox_host_class: type = SandboxHost
    _node_host_class: type = SandboxNodeHost

    def __init__(
        self,
        settings: SandboxAPISettings,
        warm_templates: Optional[List[Dict[str, Any]]] = None,
    ) -> None:
        _check_host_channel(settings)
        self._settings = settings
        self._warm_templates = list(warm_templates or [])
        self._lock = threading.Lock()
        self._host_class: Any = None
        self._node_host_actor_class: Any = None
        self._probe_task: Any = None
        self._handles: "OrderedDict[str, Any]" = OrderedDict()
        # host_mode="node": node id -> (actor name, handle), and the nodes
        # that sandboxes without a reservation spread over.
        self._node_hosts: Dict[str, Tuple[str, Any]] = {}
        # Alive nodes with CPUs, sorted, and for each hosted sandbox id's
        # prefix the nodes whose ids start with it: one, but for two nodes in
        # about 2**40 pairs. Replaced as a whole, so readers need no lock or
        # copy.
        self._nodes: Tuple[str, ...] = ()
        self._node_prefixes: Dict[str, Tuple[str, ...]] = {}
        # Held across a node listing, so listings run one at a time, and when
        # the last one started.
        self._nodes_lock = threading.Lock()
        self._nodes_at = 0.0
        self._refresh_task: Any = None
        # Node id -> when this resolver may ask its host for room again, and
        # the demand the host refused: a smaller one is still worth asking.
        self._full_hosts: Dict[str, Tuple[float, Dict[str, float]]] = {}
        self._spread = itertools.count()
        # Each connection belongs to the loop that opened it.
        self._channels: Dict[Tuple[str, asyncio.AbstractEventLoop], _ChannelSlot] = {}

    def _actor_class(self) -> Any:
        # One ActorClass for the resolver's lifetime: a fresh
        # ray.remote(SandboxHost) per create re-exports the class each time
        # and made creates about 12x slower.
        with self._lock:
            if self._host_class is None:
                import ray

                self._host_class = ray.remote(self._sandbox_host_class)
            return self._host_class

    def _cache(self, name: str, handle: Any) -> None:
        with self._lock:
            self._handles[name] = handle
            while len(self._handles) > self._MAX_CACHED_HANDLES:
                self._handles.popitem(last=False)

    # ------------------------------------------------------------------
    # host_mode="node": sandboxes hosted by one actor per node
    # ------------------------------------------------------------------

    def _node_host(self, node_id: str) -> Tuple[str, Any]:
        """The host on ``node_id``, created on first use."""
        with self._lock:
            entry = self._node_hosts.get(node_id)
            if entry is not None:
                return entry
            if self._node_host_actor_class is None:
                import ray

                self._node_host_actor_class = ray.remote(self._node_host_class)
            actor_class = self._node_host_actor_class
        from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

        name = f"{NODE_HOST_PREFIX}{node_id}"
        config = (
            {"CPU": self._settings.reservation_slab_cpus}
            if self._settings.reservation_slab_cpus
            else None,
            self._warm_templates,
            {
                "max_output_bytes": self._settings.max_output_bytes,
                "max_exec_history": self._settings.max_exec_history,
                "max_exec_history_bytes": self._settings.max_exec_history_bytes,
                "max_file_bytes": self._settings.max_file_bytes,
            },
        )
        handle = actor_class.options(
            name=name,
            namespace=self._settings.namespace,
            lifetime="detached",
            get_if_exists=True,
            num_cpus=0,
            max_concurrency=_NODE_HOST_MAX_CONCURRENCY,
            scheduling_strategy=NodeAffinitySchedulingStrategy(node_id, soft=False),
        ).remote(self._sandbox_host_class, *config)
        # The name may find a host an earlier deployment started, with other
        # settings: this resolver's apply from now on.
        handle.configure.remote(*config, host_channel=self._settings.host_channel)
        with self._lock:
            entry = self._node_hosts.setdefault(node_id, (name, handle))
            # Ids on this node then resolve from memory (see cached), even
            # before a node listing shows a node that joined since the last.
            prefix = node_id[:_NODE_PREFIX_CHARS]
            known = self._node_prefixes.get(prefix, ())
            if node_id not in known:
                self._node_prefixes = {
                    **self._node_prefixes,
                    prefix: known + (node_id,),
                }
        return entry

    def _cached_node_host(self, node_id: str) -> Optional[Tuple[str, Any]]:
        with self._lock:
            return self._node_hosts.get(node_id)

    async def _admit(
        self,
        demand: Dict[str, float],
        ctor_kwargs: Dict[str, Any],
        every_host: bool = False,
    ) -> Optional[HostedSandboxHandle]:
        """Place a sandbox in some node host's slab, round robin.

        Args:
            demand: The resources the sandbox requests, such as
                ``{"CPU": 0.25}``.
            ctor_kwargs: The ``SandboxHost`` constructor arguments.
            every_host: Ask every host that hasn't just refused such a
                demand, rather than stop after ``_MAX_ADMIT_PROBES``.

        Returns:
            The sandbox's handle, or None if the hosts it asked are full.
        """
        nodes = await self._nodes_for_admit()
        if not nodes:
            return None
        start = next(self._spread)
        full = self._full_hosts
        probes = 0
        for i in range(len(nodes)):
            node_id = nodes[(start + i) % len(nodes)]
            # The clock is read for each host: a probe can take seconds.
            until, smallest = full.get(node_id, (0.0, {}))
            if until > time.monotonic() and _at_least(demand, smallest):
                continue
            if probes >= _MAX_ADMIT_PROBES and not every_host:
                break
            probes += 1
            name = _hosted_sandbox_id(node_id)
            ticket = uuid.uuid4().hex
            # A host that doesn't answer is skipped whatever the demand.
            refused: Dict[str, float] = {}
            try:
                host_name, host, result = await asyncio.wait_for(
                    self._probe_host(
                        node_id,
                        name,
                        ticket,
                        demand,
                        time.monotonic() + _ADMIT_TIMEOUT_SECONDS,
                    ),
                    timeout=_ADMIT_TIMEOUT_SECONDS,
                )
            except Exception as exc:
                if not (
                    isinstance(exc, asyncio.TimeoutError)
                    or _is_actor_unavailable(exc)
                    or _is_actor_gone(exc)
                    or _is_unschedulable(exc)
                ):
                    raise
            else:
                if result.get("ok"):
                    return await self._activate(
                        host_name, host, name, ticket, ctor_kwargs
                    )
                if result.get("error_code") == "exiting":
                    # Refuses every demand; the node's next host takes them.
                    self._drop_node_host(node_id, host)
                else:
                    refused = demand
            full[node_id] = (time.monotonic() + _FULL_HOST_SECONDS, refused)
            if len(full) > 4 * len(nodes):
                # Nodes that left the cluster since they were marked.
                self._full_hosts = {
                    n: mark for n, mark in full.items() if mark[0] > time.monotonic()
                }
                full = self._full_hosts
        return None

    async def _probe_host(
        self,
        node_id: str,
        name: str,
        ticket: str,
        demand: Dict[str, float],
        deadline: float,
    ) -> Tuple[str, Any, Dict[str, Any]]:
        host_name, host = self._cached_node_host(node_id) or await asyncio.to_thread(
            self._node_host, node_id
        )
        try:
            result = await host.admit.remote(
                name, ticket, demand, deadline - time.monotonic()
            )
        except asyncio.CancelledError:
            # Giving up on the answer doesn't stop the call. The host takes
            # no share after the deadline it was given, but its clock starts
            # when the call does, which a host still starting delays.
            try:
                host.abort.remote(name, ticket)
            except Exception:
                logger.warning("Could not cancel sandbox %s", name, exc_info=True)
            raise
        except Exception as exc:
            if _is_actor_gone(exc) and not _is_actor_unavailable(exc):
                self._drop_node_host(node_id, host)
            raise
        return host_name, host, result

    def prestart(self) -> int:
        """Start the host on every node that can run sandboxes (host_mode="node").

        Hosts otherwise start with the first sandbox placed on their node,
        which then waits for the host's worker process. Every host starts at
        once, so a large cluster takes as long as one node.

        Returns:
            How many hosts were started or found.
        """
        import ray

        started = 0
        pending = self._cpu_nodes(refresh=True)
        for attempt in (0, 1):
            handles = [(node_id, self._node_host(node_id)[1]) for node_id in pending]
            refs = [handle.sandbox_ids.remote() for _, handle in handles]
            ray.wait(refs, num_returns=len(refs), timeout=_PRESTART_SECONDS)
            pending = []
            for (node_id, handle), ref in zip(handles, refs):
                try:
                    ray.get(ref, timeout=0)
                    started += 1
                except Exception as exc:
                    if attempt or not _is_actor_gone(exc):
                        logger.warning(
                            "Sandbox node host on %s did not start: %s", node_id, exc
                        )
                        continue
                    # A host this resolver cached has died; start another.
                    self._drop_node_host(node_id, handle)
                    pending.append(node_id)
            if not pending:
                break
        return started

    def _refresh_host(self, handle: HostedSandboxHandle) -> Optional[Any]:
        """The live host under ``handle``'s host name, if it isn't the one
        ``handle`` has; updates ``handle`` and the cache."""
        import ray

        node_id = handle.host_name[len(NODE_HOST_PREFIX) :]
        with self._lock:
            entry = self._node_hosts.get(node_id)
        if entry is not None and entry[1]._actor_id != handle.host._actor_id:
            # Another call already found the new host.
            self._discard_channels(handle.host)
            handle.host = entry[1]
            return entry[1]
        try:
            host = ray.get_actor(handle.host_name, namespace=self._settings.namespace)
        except ValueError:
            self._drop_node_host(node_id, handle.host)
            return None
        if host._actor_id == handle.host._actor_id:
            return None
        with self._lock:
            self._node_hosts[node_id] = (handle.host_name, host)
        self._discard_channels(handle.host)
        handle.host = host
        return host

    def _channel_for(self, host: Any, name: str) -> Optional[HostChannel]:
        """A connected channel to ``host`` for calls on this event loop, or None.

        With ``host_channel`` set in node mode, a call that finds no usable
        channel to its host starts connecting one in the background, at most
        once per _CHANNEL_RETRY_SECONDS. Calls go through Ray until it is up.
        """
        settings = self._settings
        if not settings.host_channel or settings.host_mode != "node":
            return None
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return None
        key = (host._actor_id.hex(), loop)
        with self._lock:
            slot = self._channels.get(key)
            if slot is None:
                slot = self._channels[key] = _ChannelSlot(name)
        channel = slot.channel
        if channel is not None:
            if channel.ready:
                return channel
            slot.channel = None
            slot.unusable(channel.error)
        now = time.monotonic()
        if slot.task is None and now >= slot.retry_at:
            slot.retry_at = now + _CHANNEL_RETRY_SECONDS
            slot.task = loop.create_task(self._open_channel(slot, host))
        return None

    async def _open_channel(self, slot: "_ChannelSlot", host: Any) -> None:
        channel = None
        try:
            endpoint = await asyncio.wait_for(
                host.channel_endpoint.remote(), _CHANNEL_CONNECT_SECONDS
            )
            if endpoint is None:
                raise HostChannelError("the host's channel is turned off")
            channel = HostChannel(endpoint)
            await asyncio.wait_for(channel.connect(), _CHANNEL_CONNECT_SECONDS)
            slot.channel = channel
            slot.warned = False
            logger.info("Connected a channel to sandbox node host %s", slot.name)
        except Exception as exc:  # noqa: BLE001 - Ray carries the calls meanwhile
            slot.unusable(exc)
        finally:
            if channel is not None and channel is not slot.channel:
                channel.close()
            slot.task = None

    def _close_channels(self, retired: Callable[[str, "_ChannelSlot"], bool]) -> None:
        """Forget and close the slots ``retired`` picks by actor id and slot."""
        with self._lock:
            slots = [
                (key[1], self._channels.pop(key))
                for key, slot in list(self._channels.items())
                if retired(key[0], slot)
            ]
        for loop, slot in slots:
            try:
                loop.call_soon_threadsafe(slot.close)
            except RuntimeError:
                # A loop may already have shut down in another thread.
                if not loop.is_closed():
                    raise

    def _discard_channels(self, host: Any) -> None:
        """Forget all connections to a retired actor without touching its replacement."""
        actor_id = host._actor_id.hex()
        self._close_channels(lambda slot_actor_id, _: slot_actor_id == actor_id)

    def _drop_node_host(self, node_id: str, handle: Any) -> None:
        """Forget a cached host that has died, so the next use starts another."""
        with self._lock:
            if self._node_hosts.get(node_id, (None, None))[1] is handle:
                del self._node_hosts[node_id]
        self._discard_channels(handle)

    def _cpu_nodes(self, refresh: bool = False) -> Tuple[str, ...]:
        """Alive nodes with CPUs, from a listing at most _NODES_TTL_SECONDS old.

        Listings run one at a time, and a caller that waited for one uses it,
        so a burst of lookups doesn't send the GCS a node listing each.

        Args:
            refresh: Use a listing that started after this call, which shows
                every node that a sandbox created before the call can be on.

        Returns:
            The node ids, sorted.
        """
        import ray

        called = time.monotonic()
        oldest = called if refresh else called - _NODES_TTL_SECONDS
        with self._nodes_lock:
            if self._nodes and self._nodes_at >= oldest:
                return self._nodes
            time.sleep(
                max(0.0, self._nodes_at + _MIN_LISTING_SECONDS - time.monotonic())
            )
            started = time.monotonic()
            # A memory-only request can reserve a node with no CPUs. Index
            # every live node for lookup, but prewarm only those with CPUs.
            live = [n for n in ray.nodes() if n.get("Alive")]
            nodes = tuple(
                sorted(
                    n["NodeID"]
                    for n in live
                    if n.get("Resources", {}).get("CPU", 0) > 0
                )
            )
            prefixes: Dict[str, Tuple[str, ...]] = {}
            for node_id in sorted(n["NodeID"] for n in live):
                prefix = node_id[:_NODE_PREFIX_CHARS]
                prefixes[prefix] = prefixes.get(prefix, ()) + (node_id,)
            with self._lock:
                self._nodes, self._node_prefixes = nodes, prefixes
            self._nodes_at = started
            # No call may ever notice that the host on a node that left is gone.
            alive = set(nodes)
            self._close_channels(
                lambda _, slot: slot.name[len(NODE_HOST_PREFIX) :] not in alive
            )
            return nodes

    async def _nodes_for_admit(self) -> Tuple[str, ...]:
        """``_cpu_nodes`` without leaving the event loop while a list is known.

        A stale list is used once more while one caller refreshes it in a
        worker thread, so a create never waits for the GCS's node listing.
        """
        nodes = self._nodes
        if not nodes:
            return await asyncio.to_thread(self._cpu_nodes)
        if (
            time.monotonic() - self._nodes_at > _NODES_TTL_SECONDS
            and not self._nodes_lock.locked()
            and (self._refresh_task is None or self._refresh_task.done())
        ):
            self._refresh_task = asyncio.ensure_future(
                asyncio.to_thread(self._cpu_nodes)
            )
            self._refresh_task.add_done_callback(self._refresh_done)
        return nodes

    @staticmethod
    def _refresh_done(task: asyncio.Task) -> None:
        if not task.cancelled():
            error = task.exception()
            if error is not None:
                logger.warning("Could not refresh sandbox nodes: %s", error)

    def _spread_node(self) -> str:
        """A node for a sandbox that reserves nothing: round robin over CPU nodes."""
        nodes = self._cpu_nodes()
        if not nodes:
            raise _NoRoomError("no alive node with CPUs to host a sandbox")
        return nodes[next(self._spread) % len(nodes)]

    def _nodes_for_prefix(self, prefix: str) -> Tuple[str, ...]:
        """The alive nodes whose ids start with ``prefix``: nearly always one.

        A prefix the last listing lacks is looked up in one that starts after
        this call, which has the node of any sandbox another replica created
        before it, even on a node that joined since.
        """
        nodes = self._node_prefixes.get(prefix)
        if nodes is None:
            self._cpu_nodes(refresh=True)
            nodes = self._node_prefixes.get(prefix, ())
        return nodes

    async def acreate(
        self,
        name: str,
        actor_options: Dict[str, Any],
        ctor_kwargs: Dict[str, Any],
        get_if_exists: bool = True,
    ) -> Any:
        """``create`` for event-loop callers.

        With ``host_mode="node"``, a fresh sandbox waits for its reservation
        and registration under one ``scheduling_grace_seconds`` deadline,
        and ``name`` is not used: a hosted sandbox's id names its node.

        Args:
            name: The sandbox id, used as the actor name.
            actor_options: Extra ``.options()`` (resources).
            ctor_kwargs: ``SandboxHost`` constructor arguments.
            get_if_exists: Atomic get-or-create, as in ``create``.

        Returns:
            The actor handle, or for a hosted sandbox a handle with the same
            methods.

        Raises:
            _NoRoomError: No node had room for a hosted sandbox in time.
        """
        if self._settings.host_mode != "node" or get_if_exists:
            return await asyncio.to_thread(
                self.create, name, actor_options, ctor_kwargs, get_if_exists
            )
        try:
            return await asyncio.wait_for(
                self._place(_reservation_bundle(actor_options), ctor_kwargs),
                timeout=self._settings.scheduling_grace_seconds,
            )
        except asyncio.TimeoutError:
            raise _NoRoomError("no node had room for the sandbox in time") from None

    async def _select_node(self, bundle: Dict[str, float]) -> str:
        """Probe with a short Ray task so autoscaling sees the demand.

        A replica can die while scheduling. It must never own a placement
        group that could survive until the Serve job exits. Only the node
        host reserves capacity and it rechecks placement before boot.
        """
        if not bundle:
            return await asyncio.to_thread(self._spread_node)
        import ray

        with self._lock:
            if self._probe_task is None:
                self._probe_task = ray.remote(_probe_node)
            probe = self._probe_task
        resources = dict(bundle)
        memory = resources.pop("memory", None)
        task = probe.options(
            num_cpus=resources.pop("CPU", 0),
            memory=int(memory) if memory is not None else None,
            resources=resources,
            scheduling_strategy="DEFAULT",
        ).remote()
        try:
            return await task
        except asyncio.CancelledError:
            ray.cancel(task)
            raise

    async def _place(
        self, bundle: Dict[str, float], ctor_kwargs: Dict[str, Any]
    ) -> HostedSandboxHandle:
        """Reserve the sandbox's resources on a node and add it to its host.

        With ``reservation_slab_cpus``, a sandbox that requests only CPUs
        first asks hosts for a share of a slab (see ``_admit_or_select``).
        The probe's node is not a reservation: Ray may put the reservation on
        another node, which then had room too. That, a host that has exited
        or is exiting, or one Ray cannot schedule because its node has died,
        starts over with a new probe, until ``acreate``'s deadline cancels
        this. A new probe of the same node gets the node's next host.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._settings.scheduling_grace_seconds
        while True:
            if self._settings.reservation_slab_cpus and set(bundle) == {"CPU"}:
                picked = await self._admit_or_select(bundle, ctor_kwargs)
                if isinstance(picked, HostedSandboxHandle):
                    return picked
                node_id = picked
            else:
                node_id = await self._select_node(bundle)
            name = _hosted_sandbox_id(node_id)
            ticket = uuid.uuid4().hex
            host_name, host = await asyncio.to_thread(self._node_host, node_id)
            try:
                reply = await host.reserve.remote(
                    name, ticket, bundle, deadline - loop.time()
                )
                if reply.get("ok"):
                    return await self._activate(
                        host_name, host, name, ticket, ctor_kwargs
                    )
            except Exception as exc:
                if _is_actor_unavailable(exc) or not (
                    _is_actor_gone(exc) or _is_unschedulable(exc)
                ):
                    raise
                self._drop_node_host(node_id, host)
                continue
            if reply["error_code"] == "timeout":
                raise _NoRoomError(reply["message"])
            if reply["error_code"] == "exiting":
                self._drop_node_host(node_id, host)

    async def _admit_or_select(
        self, bundle: Dict[str, float], ctor_kwargs: Dict[str, Any]
    ) -> Union[HostedSandboxHandle, str]:
        """A sandbox some host admitted into a slab, or else the node a probe
        task found room on, for a reservation of the sandbox's own."""
        handle = await self._admit(bundle, ctor_kwargs)
        if handle is not None:
            return handle
        # The individual placement below also signals autoscaling demand.
        select = asyncio.ensure_future(self._select_node(bundle))
        try:
            # While Ray finds no room outside the slabs, a host the probes
            # above didn't reach may have room in one of its.
            while True:
                done, _ = await asyncio.wait({select}, timeout=_FULL_HOST_SECONDS)
                if done:
                    return select.result()
                handle = await self._admit(bundle, ctor_kwargs, every_host=True)
                if handle is not None:
                    return handle
        finally:
            if not select.cancel() and not select.cancelled():
                # Already over: reading how keeps asyncio from logging a
                # failure as never retrieved.
                select.exception()

    async def _activate(
        self,
        host_name: str,
        host: Any,
        name: str,
        ticket: str,
        ctor_kwargs: Dict[str, Any],
    ) -> HostedSandboxHandle:
        try:
            reply = await host.add.remote(
                name, ctor_kwargs["spec"], ctor_kwargs["settings"], ticket
            )
        except BaseException:
            # An abort arriving before add invalidates its ticket. If add
            # already ran, the same abort shuts the sandbox down first.
            try:
                host.abort.remote(name, ticket)
            except Exception:
                logger.warning("Could not cancel sandbox %s", name, exc_info=True)
            raise
        if not reply.get("ok"):
            # The host released the reservation: this replica took longer
            # than the host's claim timeout to confirm it.
            raise _NoRoomError(reply["message"])
        handle = HostedSandboxHandle(host, host_name, name, self)
        self._cache(name, handle)
        return handle

    def _hosted(self, name: str) -> Optional[HostedSandboxHandle]:
        """The handle for a hosted sandbox id, or None if ``name`` isn't one.

        The id names the node; the node's host is the one live actor with
        that host name. A sandbox whose host has restarted since reads as
        terminated there.

        The id holds only the start of the node's id, which two alive nodes
        share once in about 2**40 pairs. The sandbox is then on the one whose
        host lists it. If neither does, the first answers, as any host does
        for a sandbox it doesn't hold.
        """
        import ray

        match = _HOSTED_ID.fullmatch(name)
        if match is None:
            return None
        hosts = [
            entry
            for entry in map(
                self._existing_node_host, self._nodes_for_prefix(match.group(1))
            )
            if entry is not None
        ]
        if not hosts:
            return None
        if len(hosts) > 1:
            for candidate in hosts:
                try:
                    held = ray.get(
                        candidate[1].sandbox_ids.remote(), timeout=_LIST_HOSTS_SECONDS
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "Sandbox node host %s didn't list its sandboxes: %s",
                        candidate[0],
                        exc,
                    )
                    continue
                if name in held:
                    handle = HostedSandboxHandle(candidate[1], candidate[0], name, self)
                    # Found by asking the hosts, which later lookups skip.
                    self._cache(name, handle)
                    return handle
        return HostedSandboxHandle(hosts[0][1], hosts[0][0], name, self)

    def _existing_node_host(self, node_id: str) -> Optional[Tuple[str, Any]]:
        """The host on ``node_id`` if one runs there. It's never created here."""
        import ray

        with self._lock:
            entry = self._node_hosts.get(node_id)
        if entry is not None:
            return entry
        host_name = f"{NODE_HOST_PREFIX}{node_id}"
        try:
            host = ray.get_actor(host_name, namespace=self._settings.namespace)
        except ValueError:
            return None
        with self._lock:
            return self._node_hosts.setdefault(node_id, (host_name, host))

    def create(
        self,
        name: str,
        actor_options: Dict[str, Any],
        ctor_kwargs: Dict[str, Any],
        get_if_exists: bool = True,
    ) -> Any:
        """Create the named detached host actor.

        Args:
            name: The sandbox id, used as the actor name.
            actor_options: Extra ``.options()`` (resources).
            ctor_kwargs: ``SandboxHost`` constructor arguments.
            get_if_exists: Atomic get-or-create, for idempotent names: two
                replicas racing on one client token converge on one actor
                (``boot()`` is idempotent). A fresh random name passes False,
                which skips a GCS lookup and makes its handle cacheable.

        Returns:
            The actor handle.
        """
        image = (ctor_kwargs.get("spec") or {}).get("image")
        options = dict(actor_options)
        # A placement that the caller set wins, and Ray takes only one of the
        # two.
        if image and not {"scheduling_strategy", "placement_group"} & options.keys():
            options["scheduling_strategy"] = image_scheduling_strategy(
                image,
                num_cpus=options.get("num_cpus"),
                num_gpus=options.get("num_gpus"),
                memory=options.get("memory"),
                resources=options.get("resources"),
            )
        handle = (
            self._actor_class()
            .options(
                name=name,
                namespace=self._settings.namespace,
                lifetime="detached",
                get_if_exists=get_if_exists,
                **options,
            )
            .remote(**ctor_kwargs)
        )
        if not get_if_exists:
            self._cache(name, handle)
        return handle

    def cached(self, name: str) -> Optional[Any]:
        """``get`` from memory alone, or None: never waits on the GCS.

        For event-loop callers, which then fall back to ``get`` in a thread.
        A hosted sandbox resolves here once its node's host is cached.

        Args:
            name: The sandbox id.

        Returns:
            The cached handle, or None.
        """
        with self._lock:
            handle = self._handles.get(name)
            if handle is not None:
                self._handles.move_to_end(name)
                return handle
        match = _HOSTED_ID.fullmatch(name)
        if match is None:
            return None
        # A node id is never reused, so a prefix the last listing knows still
        # names its node; one it doesn't know, or one that two nodes share,
        # is left to ``get``.
        nodes = self._node_prefixes.get(match.group(1), ())
        if len(nodes) != 1:
            return None
        (node_id,) = nodes
        with self._lock:
            entry = self._node_hosts.get(node_id)
        if entry is None:
            return None
        # Not cached: any well-formed id gets this far, and the handle is
        # cheap to make again.
        return HostedSandboxHandle(entry[1], entry[0], name, self)

    def get(self, name: str) -> Optional[Any]:
        """Look up a sandbox actor by name.

        Args:
            name: The actor name.

        Returns:
            The actor handle, from the cache or from ``ray.get_actor`` in the
            configured namespace, or None if no actor has that name.
        """
        handle = self.cached(name)
        if handle is not None:
            return handle
        import ray

        if _HOSTED_ID.fullmatch(name):
            return self._hosted(name)
        try:
            return ray.get_actor(name, namespace=self._settings.namespace)
        except ValueError:
            return None

    def forget(self, name: str) -> None:
        """Drop the cached handle of a sandbox whose actor is gone.

        Args:
            name: The actor name.
        """
        with self._lock:
            self._handles.pop(name, None)

    def list_names(self) -> List[str]:
        """List the names of the sandbox actors in the configured namespace.

        Returns:
            The names of the named actors in the namespace whose names start with
            the sandbox ID prefix.
        """
        import ray
        from ray.util import list_named_actors

        names: List[str] = []
        hosts = []
        for entry in list_named_actors(all_namespaces=True):
            if entry.get("namespace") != self._settings.namespace:
                continue
            name = entry.get("name", "")
            if name.startswith(SANDBOX_ID_PREFIX):
                names.append(name)
            elif name.startswith(NODE_HOST_PREFIX):
                try:
                    hosts.append(
                        ray.get_actor(name, namespace=self._settings.namespace)
                    )
                except ValueError:
                    pass
        # A dead or stuck host lists nothing rather than failing the listing.
        refs = [h.sandbox_ids.remote() for h in hosts]
        ready, missing = (
            ray.wait(refs, num_returns=len(refs), timeout=_LIST_HOSTS_SECONDS)
            if refs
            else ([], [])
        )
        for ref in ready:
            try:
                names.extend(ray.get(ref))
            except Exception as exc:  # noqa: BLE001
                logger.warning("A sandbox node host failed to list sandboxes: %s", exc)
        if missing:
            logger.warning(
                "%d sandbox node hosts did not answer the listing", len(missing)
            )
        return names

    def kill(self, handle: Any) -> None:
        """Kill a sandbox actor with ``ray.kill``, or remove a hosted sandbox.

        A failure to kill the actor is logged at debug level and not raised.

        Args:
            handle: The actor handle to kill.
        """
        import ray

        try:
            if isinstance(handle, HostedSandboxHandle):
                # Deletes the sandbox and frees its reservation; the host lives
                # on. Like every call on a hosted sandbox, it goes to the live
                # host under the host's name, which is another actor than the
                # handle's if that one has exited (see _HostedCall).
                self._refresh_host(handle)
                handle.host.remove.remote(handle.sandbox_id)
                return
            ray.kill(handle)
        except Exception as exc:
            logger.debug("Failed to kill sandbox actor: %s", exc)
