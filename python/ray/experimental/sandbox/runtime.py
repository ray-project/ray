import asyncio
import collections
import dataclasses
import functools
import json
import logging
import os
import queue
import socket
import tempfile
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Union

import ray
from ray.experimental.sandbox._internal import image_push
from ray.experimental.sandbox._internal.image_utils import image_cache_name
from ray.experimental.sandbox.backend.base import (
    BaseSandboxBackend,
    ExecResult,
    SandboxStatus,
)
from ray.experimental.sandbox.backend.registry import (
    BUILTIN_BACKENDS,
    resolve_backend_factory,
)
from ray.experimental.sandbox.config import (
    SandboxConfig,
    parse_memory_bytes,
    pop_removed_readonly,
)
from ray.experimental.sandbox.exceptions import SandboxCreationError, SandboxError
from ray.experimental.sandbox.image_manager import ImageManager
from ray.experimental.sandbox.warm_pool_store import (
    CLAIMED,
    READY,
    WarmPoolEntry,
    WarmPoolStore,
)
from ray.util.annotations import PublicAPI

logger = logging.getLogger(__name__)

# Warm-pool boots run a few at a time, so filling a pool leaves CPU for the
# creates that boot cold meanwhile.
_WARM_BOOT_CONCURRENCY = 4
# After a warm-pool boot fails (say, its image can't be pulled), its profile
# boots nothing for a while, and then a timer refills it: a second after the
# first failure, so that a passing error costs little, then twice as long
# after each failure that follows, up to this long.
_WARM_MAX_RETRY_SECONDS = 30.0
_WARM_FIRST_RETRY_SECONDS = 1.0
# A pool with a store publishes at least this often, and its entries go
# stale after three periods without a publish.
_PUBLISH_HEARTBEAT_SECONDS = 10.0
# After a publish, the pool waits this long before the next, so a burst of
# creates publishes a few times rather than once per create.
_PUBLISH_COALESCE_SECONDS = 0.05
# The (store, host) pairs that warm pools of this process publish as. Each
# pool that publishes to a store needs a host name of its own there, since a
# publish replaces everything the store holds for its host.
# Registration only runs on pool startup and shutdown. Compare stores by
# equality there so a custom store need not implement __hash__.
_PUBLISHING_HOSTS: List[tuple] = []
_PUBLISHING_HOSTS_LOCK = threading.Lock()


def _boot_key(cfg: SandboxConfig) -> Optional[tuple]:
    """What a booted sandbox must share with a create to stand in for it.

    Everything that is fixed when the sandbox boots; ``env``, ``ttl_seconds``
    and ``timeout_seconds`` are not, except that a GPU sandbox's
    ``NVIDIA_DRIVER_CAPABILITIES`` sets the driver capabilities runsc allows
    it at boot. The image counts by its cache entry, so every spelling of
    one image matches. None for a create no booted sandbox can serve (a
    custom OCI spec transform).
    """
    if cfg._oci_spec_transform_fn is not None:
        return None
    return (
        image_cache_name(cfg.image),
        float(cfg.cpu or 0.0),
        parse_memory_bytes(cfg.memory) or 0,
        cfg.workdir,
        bool(cfg.rootless),
        cfg.network,
        tuple(cfg.dns) if cfg.dns is not None else None,
        tuple(cfg.cidr_allowlist) if cfg.cidr_allowlist is not None else None,
        tuple(cfg.capabilities) if cfg.capabilities is not None else None,
        cfg.shell,
        parse_memory_bytes(cfg.disk) or 0,
        bool(cfg._ignore_cgroups),
        tuple(cfg.gpu_ids or ()),
        tuple(sorted((cfg.mounts or {}).items())),
        cfg.oom_score_adj,
        (cfg.env or {}).get("NVIDIA_DRIVER_CAPABILITIES") if cfg.gpu_ids else None,
    )


# The states of a warm-pool slot. Ready and claimed slots are the ones a
# store records.
_EMPTY = "empty"
_BOOTING = "booting"
_READY = READY
_CLAIMED = CLAIMED
_DELETING = "deleting"


def _default_host() -> str:
    """The name a pool publishes under when it's given none.

    Returns:
        The current actor's name, or this host and process outside an actor.

    Raises:
        ValueError: If the current actor has no name. Callers reach a host
            by the name it publishes, and Ray finds only named actors.
    """
    if ray.is_initialized():
        context = ray.get_runtime_context()
        # Outside an actor there is no name to ask for, and asking logs a
        # warning in a driver.
        if context.get_actor_id() is not None:
            name = context.get_actor_name()
            if not name:
                raise ValueError(
                    "A warm pool in an actor without a name needs a "
                    "warm_pool_host to publish to a store: callers reach a "
                    "host by the name it publishes, and Ray finds only named "
                    "actors. Name the actor, or pass a warm_pool_host that "
                    "callers can resolve."
                )
            return name
    return f"{socket.gethostname()}:{os.getpid()}"


def _node_id() -> Optional[str]:
    """The Ray node this process runs on, or None outside Ray."""
    if ray.is_initialized():
        return ray.get_runtime_context().get_node_id()
    return None


class _Slot:
    """A place for one sandbox in a warm pool.

    A slot is empty, booting, ready (booted and not handed out), claimed
    (handed to a create) or deleting (its sandbox died while ready). It
    holds one sandbox at a time and boots the next only once the last one
    is deleted.
    """

    __slots__ = ("key", "index", "state", "sandbox_id", "since")

    def __init__(self, key: tuple, index: int):
        self.key = key
        self.index = index
        self.state = _EMPTY
        self.sandbox_id: Optional[str] = None
        # When the slot entered its state, in seconds since the epoch.
        self.since = 0.0

    def enter(self, state: str) -> None:
        self.state = state
        self.since = time.time()


class _WarmPool:
    """A fixed number of sandbox slots per profile, booted ahead of creates.

    A create that matches a profile takes the sandbox of a ready slot, and
    the slot stays that sandbox's until it's deleted; only then does the
    pool boot a new one in it. So a profile never holds more than its size
    of sandboxes, ready or in use, and creates that find none ready boot
    outside the pool.
    """

    def __init__(
        self,
        runtime: "SandboxRuntime",
        profiles: List[Dict[str, Any]],
        store: Optional[WarmPoolStore] = None,
        host: Optional[str] = None,
    ):
        self._runtime = runtime
        self._lock = threading.Lock()
        # Notified whenever a slot fills or empties, and on close, for wait_full.
        self._changed = threading.Condition(self._lock)
        # Notified when what a store records changes, for the publisher.
        self._publish_wanted = threading.Condition(self._lock)
        self._dirty = False
        # Boot key -> the SandboxConfig its slots boot with.
        self._profiles: Dict[tuple, SandboxConfig] = {}
        # Boot key -> the profile's name, which a store records. Only a pool
        # with a store needs them.
        self._names: Dict[tuple, Optional[str]] = {}
        self._slots: Dict[tuple, List[_Slot]] = {}
        # Boot key -> its ready slots, in the order they became ready.
        self._ready: Dict[tuple, collections.deque] = {}
        # Sandbox ID -> the slot holding it, ready or claimed.
        self._held: Dict[str, _Slot] = {}
        self._failed_at: Dict[tuple, float] = {}
        # Boot key -> how many pauses in a row its failed boots have caused.
        self._failures: Dict[tuple, int] = {}
        # Boot key -> the timer that refills a profile once the pause after
        # its failed boot is over.
        self._retries: Dict[tuple, threading.Timer] = {}
        self._closed = False
        for profile in profiles:
            kwargs = dict(profile)
            size = kwargs.pop("size", 0)
            name = kwargs.pop("name", None)
            if kwargs.pop("ttl_seconds", None) is not None:
                raise ValueError(
                    f"Invalid warm_pool profile {profile!r}: a profile takes no "
                    "'ttl_seconds'. A sandbox's TTL starts when a create takes "
                    "it, so pass ttl_seconds to each create()."
                )
            pop_removed_readonly(kwargs)
            cfg = SandboxConfig(**kwargs)
            key = _boot_key(cfg)
            if (
                key is None
                or isinstance(size, bool)
                or not isinstance(size, int)
                or size <= 0
            ):
                raise ValueError(
                    f"Invalid warm_pool profile {profile!r}: it needs a positive "
                    "integer 'size' and no _oci_spec_transform_fn."
                )
            if key in self._profiles:
                raise ValueError(
                    f"Invalid warm_pool profile {profile!r}: an earlier profile "
                    "boots the same sandboxes (only env and timeout_seconds "
                    "differ)."
                )
            # A store lists sandboxes by profile name, on every host that
            # publishes to it. Without a store the names go nowhere.
            if store is not None:
                if not name or not isinstance(name, str):
                    raise ValueError(
                        f"Invalid warm_pool profile {profile!r}: with a "
                        "warm_pool_store it needs a 'name', which callers ask "
                        "the store for. The image can't stand in for one: "
                        "other hosts may spell it differently, or boot it "
                        "with another cpu or memory."
                    )
                if name in self._names.values():
                    raise ValueError(
                        f"Invalid warm_pool profile {profile!r}: an earlier "
                        f"profile is named {name!r}. Give each profile a 'name' "
                        "of its own."
                    )
            self._profiles[key] = cfg
            self._names[key] = name
            self._slots[key] = [_Slot(key, index) for index in range(size)]
            self._ready[key] = collections.deque()
        self._store = store
        self._host = host
        self._node_id = None
        self._publisher = None
        if store is not None:
            # Only a pool that publishes tells anyone where it is.
            self._host = host or _default_host()
            self._node_id = _node_id()
            with _PUBLISHING_HOSTS_LOCK:
                if (store, self._host) in _PUBLISHING_HOSTS:
                    raise ValueError(
                        f"Another warm pool in this process publishes to this "
                        f"store as host {self._host!r}, or a closed one is "
                        "still sending its last publish; give each pool a "
                        "warm_pool_host of its own."
                    )
                _PUBLISHING_HOSTS.append((store, self._host))
            # From here on the publisher frees the host, with its last
            # publish, once the pool is closed.
            self._publisher = threading.Thread(
                target=self._publish_loop, name="sandbox-warm-pool-publish", daemon=True
            )
            self._publisher.start()
        # Boots queue here and run a few at a time. So do the deletes of
        # sandboxes that died while ready: a pool whose sandboxes died
        # together would otherwise delete them all at once. The threads are
        # daemons, so a process that exits without closing its pool starts
        # none of the boots still queued.
        self._jobs: queue.SimpleQueue = queue.SimpleQueue()
        total = sum(len(slots) for slots in self._slots.values())
        self._workers = [
            threading.Thread(target=self._work, name="sandbox-warm-pool", daemon=True)
            for _ in range(min(_WARM_BOOT_CONCURRENCY, total))
        ]
        for worker in self._workers:
            worker.start()
        try:
            self.refill_all()
        except BaseException:
            # Nobody gets this pool to close it, and its publisher would keep
            # it, and its host name, for the life of the process.
            for instance_id in self.close():
                self._delete_quietly(instance_id, "warm-pool")
            raise

    def _work(self) -> None:
        """Run queued boots and discards until close queues a None."""
        while True:
            job = self._jobs.get()
            if job is None:
                return
            try:
                job()
            except Exception:
                # The thread has the jobs behind this one to run.
                logger.exception("A warm-pool boot or delete failed")

    def with_profile_env(self, cfg: SandboxConfig) -> SandboxConfig:
        """Give a create that matches a profile the profile's env, under its own.

        A sandbox of the pool booted with its profile's env. A create that
        finds none ready boots cold, and it gets the same env this way, so a
        create's env doesn't depend on whether a booted sandbox was free.
        """
        profile = self._profiles.get(_boot_key(cfg))
        if profile is None or not profile.env:
            return cfg
        return dataclasses.replace(cfg, env={**profile.env, **(cfg.env or {})})

    def take(self, cfg: SandboxConfig, prefer: Optional[str] = None) -> Optional[str]:
        """Claim a booted sandbox for ``cfg``, or return None.

        The sandbox's slot stays claimed until the sandbox is deleted, so
        taking one boots nothing.

        Args:
            cfg: The create's configuration.
            prefer: A sandbox to claim before any other, if it's still ready
                for ``cfg``: the one a caller chose from the store's records.

        Returns:
            The claimed sandbox's ID, or None if none is ready for ``cfg``.
        """
        key = _boot_key(cfg)
        if key not in self._profiles:
            return None
        taken = None
        with self._lock:
            ready = self._ready[key]
            preferred = self._held.get(prefer) if prefer is not None else None
            if (
                preferred is not None
                and preferred.key == key
                and preferred.state == _READY
            ):
                ready.remove(preferred)
                ready.appendleft(preferred)
            while ready and taken is None:
                slot = ready[0]
                if slot.state != _READY:  # deleted while it waited
                    ready.popleft()
                    continue
                # A transient status error must leave the slot in the queue.
                status = self._runtime.get_status(slot.sandbox_id)
                ready.popleft()
                if status == SandboxStatus.RUNNING:
                    slot.enter(_CLAIMED)
                    taken = slot.sandbox_id
                else:
                    # Died while ready: free what it holds. Queued under the
                    # lock, so none lands after close has stopped the workers.
                    slot.enter(_DELETING)
                    self._jobs.put(functools.partial(self._discard, slot.sandbox_id))
                self._mark_dirty()
        return taken

    def _discard(self, instance_id: str) -> None:
        """Delete a sandbox that died while ready, then boot its slot again."""
        self._delete_quietly(instance_id, "dead warm-pool")
        self.release(instance_id)

    def _delete_quietly(self, instance_id: str, what: str) -> None:
        try:
            self._runtime._backend.delete_sandbox(instance_id)
        except Exception as exc:
            logger.warning("Failed to delete %s sandbox %s: %s", what, instance_id, exc)

    def release(self, instance_id: str) -> None:
        """Empty the slot of a pooled sandbox that's been deleted, and refill it.

        Sandboxes the pool didn't boot are ignored.
        """
        with self._lock:
            slot = self._held.pop(instance_id, None)
            if slot is None:
                return
            slot.enter(_EMPTY)
            slot.sandbox_id = None
            self._mark_dirty()
            self._changed.notify_all()
        self.refill(slot.key)

    def _paused_for(self, key: tuple) -> float:
        """Seconds until a profile whose boot failed boots again, else <= 0."""
        failed_at = self._failed_at.get(key)
        if failed_at is None:
            return 0.0
        return failed_at + self._retry_delay(key) - time.monotonic()

    def _retry_delay(self, key: tuple) -> float:
        """How long a profile pauses after its latest failed boot."""
        doublings = min(self._failures.get(key, 1) - 1, 16)
        return min(_WARM_MAX_RETRY_SECONDS, _WARM_FIRST_RETRY_SECONDS * 2**doublings)

    def _refill_later(self, key: tuple, delay: float) -> None:
        """Refill a profile after ``delay`` seconds, unless a timer already will.

        The caller holds the lock.
        """
        if self._closed or key in self._retries:
            return
        timer = threading.Timer(delay, self._retry, args=(key,))
        timer.daemon = True
        self._retries[key] = timer
        timer.start()

    def _retry(self, key: tuple) -> None:
        with self._lock:
            self._retries.pop(key, None)
        self.refill(key)

    def refill(self, key: tuple) -> None:
        """Boot a sandbox in each of a profile's empty slots."""
        with self._lock:
            if self._closed:
                return
            paused_for = self._paused_for(key)
            if paused_for > 0:
                self._refill_later(key, paused_for)
                return
            for slot in self._slots[key]:
                if slot.state == _EMPTY:
                    slot.enter(_BOOTING)
                    # Queued under the lock, so none lands after close has
                    # stopped the workers.
                    self._jobs.put(functools.partial(self._boot, slot))

    def refill_all(self) -> None:
        for key in self._profiles:
            self.refill(key)

    def _boot(self, slot: _Slot) -> None:
        instance_id = None
        failed = False
        with self._lock:
            # Another boot of this profile failed while this one queued: the
            # timer that failure started refills the profile.
            boot = not self._closed and self._paused_for(slot.key) <= 0
        if boot:
            try:
                instance_id = self._runtime._backend.create_sandbox(
                    self._profiles[slot.key]
                )
            except Exception as exc:
                logger.warning("A warm-pool sandbox failed to boot: %s", exc)
                failed = True
        refill = False
        with self._lock:
            # Boots that started together fail together: they cause one
            # pause, not one each.
            if failed and self._paused_for(slot.key) <= 0:
                self._failures[slot.key] = self._failures.get(slot.key, 0) + 1
                self._failed_at[slot.key] = time.monotonic()
            if instance_id is not None and not self._closed:
                # A boot that works ends the profile's pause: the slots that
                # a failed boot left empty refill now, not when the pause's
                # timer fires.
                refill = self._failed_at.pop(slot.key, None) is not None
                self._failures.pop(slot.key, None)
                timer = self._retries.pop(slot.key, None)
                if timer is not None:
                    timer.cancel()
                slot.enter(_READY)
                slot.sandbox_id = instance_id
                self._held[instance_id] = slot
                self._ready[slot.key].append(slot)
                self._mark_dirty()
                instance_id = None
            else:
                slot.enter(_EMPTY)
                # Whoever empties a slot sees that it boots again: after the
                # pause, or at once if the profile isn't paused, which a boot
                # that worked since this one failed or was skipped may have
                # seen to.
                paused_for = self._paused_for(slot.key)
                if paused_for > 0:
                    self._refill_later(slot.key, paused_for)
                else:
                    refill = not self._closed
            self._changed.notify_all()
        if instance_id is not None:  # closed while it booted
            self._delete_quietly(instance_id, "warm-pool")
        if refill:
            self.refill(slot.key)

    def _full(self) -> bool:
        return all(
            slot.state in (_READY, _CLAIMED)
            for slots in self._slots.values()
            for slot in slots
        )

    def wait_full(self, timeout_seconds: float) -> bool:
        """Wait until every slot holds a booted sandbox; False on timeout or close."""
        deadline = time.monotonic() + timeout_seconds
        with self._changed:
            while not self._full():
                remaining = deadline - time.monotonic()
                if self._closed or remaining <= 0:
                    return False
                self._changed.wait(remaining)
        return True

    def close(self) -> List[str]:
        """Stop refilling; the ready sandboxes, for the caller to delete.

        Claimed sandboxes stay their creates'. Deleting them later boots
        nothing.
        """
        with self._lock:
            self._closed = True
            ready = []
            for ready_slots in self._ready.values():
                for slot in ready_slots:
                    if slot.state == _READY:
                        ready.append(slot.sandbox_id)
                        self._held.pop(slot.sandbox_id, None)
                        slot.enter(_EMPTY)
                        slot.sandbox_id = None
                ready_slots.clear()
            retries = list(self._retries.values())
            self._retries.clear()
            self._changed.notify_all()
            self._publish_wanted.notify_all()
        for timer in retries:
            timer.cancel()
        # Queued boots find the pool closed and boot nothing. One already
        # booting deletes its sandbox when it finishes, and close waits for
        # it, and for the deletes of sandboxes that died: once it returns,
        # the pool holds nothing.
        for _ in self._workers:
            self._jobs.put(None)
        for worker in self._workers:
            worker.join()
        if self._publisher is not None:
            # Its last publish removes this host from the store.
            self._publisher.join(timeout=_PUBLISH_HEARTBEAT_SECONDS)
        return ready

    def _mark_dirty(self) -> None:
        """Have the publisher publish soon. The caller holds the lock."""
        if self._store is not None:
            self._dirty = True
            self._publish_wanted.notify()

    def entries(self, expires_at: float) -> List[WarmPoolEntry]:
        """The pool's ready and claimed sandboxes. The caller holds the lock."""
        return [
            WarmPoolEntry(
                host=self._host,
                profile=self._names[key],
                slot=slot.index,
                sandbox_id=slot.sandbox_id,
                state=slot.state,
                node_id=self._node_id,
                since=slot.since,
                expires_at=expires_at,
            )
            for key, slots in self._slots.items()
            for slot in slots
            if slot.state in (_READY, _CLAIMED)
        ]

    def _publish_loop(self) -> None:
        """Publish the pool when it changes and every heartbeat; last, empty.

        Only once the last publish is done does another pool in this process
        get to publish as this host, so that no publish of this one, late
        with a slow store, replaces the other's records.
        """
        try:
            self._publish_until_closed()
        finally:
            with _PUBLISHING_HOSTS_LOCK:
                _PUBLISHING_HOSTS.remove((self._store, self._host))

    def _publish_until_closed(self) -> None:
        last_warned = None
        while True:
            with self._lock:
                self._publish_wanted.wait_for(
                    lambda: self._dirty or self._closed,
                    timeout=_PUBLISH_HEARTBEAT_SECONDS,
                )
                closed = self._closed
                self._dirty = False
                expires_at = time.time() + 3 * _PUBLISH_HEARTBEAT_SECONDS
                entries = [] if closed else self.entries(expires_at)
            try:
                self._store.publish(self._host, entries)
                if last_warned is not None:
                    logger.info(
                        "Publishing the warm pool of %s works again.", self._host
                    )
                    last_warned = None
            except Exception as exc:
                # Warn about the first failure, then at most once a minute.
                if last_warned is None or time.monotonic() - last_warned > 60:
                    logger.warning(
                        "Failed to publish the warm pool of %s: %s", self._host, exc
                    )
                    last_warned = time.monotonic()
            if closed:
                return
            # Let changes gather before the next publish, unless the pool
            # closes meanwhile.
            with self._lock:
                self._publish_wanted.wait_for(
                    lambda: self._closed, timeout=_PUBLISH_COALESCE_SECONDS
                )


def _checkpoint_format(checkpoint_path: str) -> Optional[str]:
    """The backend that took a checkpoint, if this process can tell.

    A ``<name>://`` handle names its backend when ``<name>`` is a built-in
    backend; other schemes are left to the backend.
    """
    if "://" in checkpoint_path:
        scheme = checkpoint_path.split("://", 1)[0].lower()
        return scheme if scheme in BUILTIN_BACKENDS else None
    try:
        with open(
            os.path.join(checkpoint_path, "manifest.json"), encoding="utf-8"
        ) as f:
            return json.load(f).get("backend", "gvisor")
    except (OSError, ValueError, AttributeError):
        return None


@PublicAPI(stability="alpha")
class SandboxRuntime:
    """Low-level interface for managing local sandbox runtime environments.

    Args:
        backend: A backend instance, or the name of one (see
            ``ray.experimental.sandbox.backend.registry``). None reads
            the ``RAY_SANDBOX_BACKEND`` environment variable and
            defaults to gVisor.
        warm_pool: Sandboxes to keep booted ahead of creates: a list of
            profiles, each the ``create()`` keyword arguments of one boot
            configuration plus its pool ``"size"``. A profile takes no
            ``ttl_seconds``: a TTL belongs to each create. None or empty
            keeps no pool.

            * What must match: every argument but ``env``, ``ttl_seconds``
              and ``timeout_seconds``, and a GPU sandbox's
              ``NVIDIA_DRIVER_CAPABILITIES`` in ``env``, since it's fixed at
              boot. A create that matches a profile takes one of its booted
              sandboxes at once.
            * What may differ: ``env``, ``ttl_seconds`` and
              ``timeout_seconds``. The sandbox runs every command with the
              create's ``env`` on top of the profile's.
            * What a miss does: a matching create that finds no sandbox
              ready boots cold, outside the pool, with the same ``env``.

            A profile holds at most ``size`` sandboxes, ready or in use: the
            runtime boots a new one when a sandbox it handed out is deleted,
            not when it's handed out.

            With a ``warm_pool_store``, every profile also needs a
            ``"name"``, which callers ask the store for. Give one name to
            the profiles that boot the same sandboxes, on whichever host,
            and to no others.
        warm_pool_store: Where to publish the warm pool's sandboxes, ready
            and in use, so that callers on other actors can find a runtime
            with ready ones and send their creates there. See
            :class:`~ray.experimental.sandbox.WarmPoolStore`; None
            publishes nothing.
        warm_pool_host: The name that callers use to reach this runtime,
            recorded with each of its sandboxes in ``warm_pool_store``.
            Defaults to the current actor's name, or the host name and
            process ID outside an actor. An actor without a name must pass
            one, and so must actors that share a name across namespaces:
            a store keeps one set of records for each host name.
    """

    def __init__(
        self,
        backend: Union[str, BaseSandboxBackend, None] = None,
        *,
        warm_pool: Optional[List[Dict[str, Any]]] = None,
        warm_pool_store: Optional[WarmPoolStore] = None,
        warm_pool_host: Optional[str] = None,
    ):
        if warm_pool_store is not None and not warm_pool:
            raise ValueError("warm_pool_store needs a warm_pool to publish.")
        if backend is None or isinstance(backend, str):
            self._backend = resolve_backend_factory(backend)()
        else:
            self._backend = backend
        self._image_manager = self._backend.image_manager
        if warm_pool and getattr(type(self._backend), "assign_config", None) in (
            None,
            BaseSandboxBackend.assign_config,
        ):
            raise ValueError(
                f"{type(self._backend).__name__} does not support warm pools."
            )
        self._ttl_timers: Dict[str, threading.Timer] = {}
        self._warm = (
            _WarmPool(self, warm_pool, warm_pool_store, warm_pool_host)
            if warm_pool
            else None
        )

    @property
    def image_manager(self) -> ImageManager:
        """The ImageManager instance used by this runtime."""
        return self._image_manager

    @property
    def backend(self) -> BaseSandboxBackend:
        """The backend instance used by this runtime."""
        return self._backend

    def pull_image(self, image: str, timeout_seconds: float = 120.0) -> str:
        """Download and extract container image into local cache.

        Args:
            image: Container image name or tar path.
            timeout_seconds: Request timeout.

        Returns:
            Extracted image directory path.
        """
        return self._image_manager.pull_image(image, timeout_seconds=timeout_seconds)

    def check_resources(
        self,
        cpu: float = 0.0,
        memory: Union[str, int, float] = 0,
    ) -> None:
        """Reject unsupported resource limits before downloading an image.

        The backend decides: by default (gVisor) the node's cgroups must be
        able to enforce them; a backend that runs sandboxes elsewhere may
        check nothing here.

        Args:
            cpu: CPU limit to enforce. Zero means no limit.
            memory: Memory limit to enforce, such as "512Mi". Zero means no limit.
        """
        try:
            self._backend.check_resources(cpu=cpu, memory=memory)
        except Exception as err:
            raise SandboxCreationError(
                f"Cannot enforce sandbox resources: {err}"
            ) from err

    def get_termination_reason(self, instance_id: str) -> Optional[str]:
        """Report an unexpected runtime exit, including a cgroup OOM kill.

        Args:
            instance_id: Sandbox instance ID.

        Returns:
            Why the sandbox stopped unexpectedly, or None if it's running or
            this runtime no longer tracks it.
        """
        return self._backend.get_termination_reason(instance_id)

    def create(
        self,
        image: str,
        cpu: float = 0.0,
        memory: Union[str, int, float] = 0,
        env: Optional[Dict[str, str]] = None,
        workdir: Optional[str] = None,
        ttl_seconds: Optional[int] = None,
        timeout_seconds: float = 30.0,
        rootless: bool = True,
        network: str = "none",
        dns: Optional[List[str]] = None,
        cidr_allowlist: Optional[List[str]] = None,
        capabilities: Optional[List[str]] = None,
        gpu_ids: Optional[List[Union[int, str]]] = None,
        _oci_spec_transform_fn: Optional[Callable[[Dict], Optional[Dict]]] = None,
        _ignore_cgroups: bool = False,
        disk: Union[str, int, float] = 0,
        warm_sandbox: Optional[str] = None,
        **kwargs,
    ) -> str:
        """Provision the sandbox instance and return unique instance ID.

        The sandbox writes to a private copy-on-write overlay over its image.
        Sandboxes that share an image don't see each other's writes, the
        cached image is never modified, and the overlay is discarded with
        the sandbox.

        Args:
            image: Container image for the sandbox environment.
            cpu: Number of CPU cores allocated to the sandbox.
            memory: Amount of memory allocated to the sandbox (e.g. "1Gi", "512Mi").
            env: Environment variables to inject into the sandbox.
            workdir: Working directory for commands; None uses the image's
                WORKDIR.
            ttl_seconds: Optional time-to-live in seconds, wall-clock from
                creation (not idle time), enforced by this runtime with a
                daemon timer. None (default) or <= 0 disables it.
            timeout_seconds: Timeout in seconds for sandbox creation.
            rootless: If True, run gVisor in rootless mode.
            network: Network mode ("none", "public", "host", "sandbox");
                see :class:`~ray.experimental.sandbox.config.SandboxConfig`.
                "public" is the recommended internet-access mode.
            dns: Optional nameserver IPs for the generated /etc/resolv.conf
                (public resolvers by default for "public").
            cidr_allowlist: Optional egress allowlist for network="public":
                only the listed destinations are reachable (plus DNS to
                the ``dns`` resolvers). None means the public internet,
                with internal addresses left out as a best effort, and a
                denylist keeps instance metadata and the Kubernetes API
                service closed whatever the list says; see
                :class:`~ray.experimental.sandbox.config.SandboxConfig`.
                Change it later with :meth:`set_egress_allowlist`.
            capabilities: Linux capabilities, written exactly (None keeps
                the runtime default; ``[]`` means none). Use
                ``DOCKER_DEFAULT_CAPABILITIES`` for Docker parity.
            gpu_ids: GPU device ids/UUIDs to expose via CDI; see
                :class:`~ray.experimental.sandbox.config.SandboxConfig`.
            _oci_spec_transform_fn: PRIVATE — development/testing only. Called with the fully-built OCI
                spec dict before it is written; may mutate in place or return a new dict. Must be
                cloudpickle-serializable. No stability guarantees. Accepts a transform function.
            _ignore_cgroups: PRIVATE — testing only. If True, passes --ignore-cgroups to runsc.
            disk: Size cap of the root filesystem overlay (e.g. "10Gi");
                writes past it fail with ENOSPC. Zero means no cap; see
                :class:`~ray.experimental.sandbox.config.SandboxConfig`.
            warm_sandbox: The ``sandbox_id`` of a
                :class:`~ray.experimental.sandbox.WarmPoolEntry` that this
                runtime published. The create takes that sandbox if it's
                still ready for these arguments, so the sandbox it returns
                is the one whose record the caller picked. It reserves
                nothing: if another create took that sandbox first, or it
                died, the create takes any other ready sandbox, and boots
                one cold if none is ready, as without it.
            **kwargs: Additional parameters. The removed ``readonly`` option
                is still recognized: ``readonly=False`` is ignored with a
                deprecation warning, and ``readonly=True`` raises a
                ``ValueError``.

        Returns:
            A unique string identifier for the created sandbox.
        """
        # The option is gone, but callers written for it still pass it.
        pop_removed_readonly(kwargs)
        cfg = SandboxConfig(
            image=image,
            cpu=cpu,
            memory=memory,
            env=env or {},
            workdir=workdir,
            ttl_seconds=ttl_seconds,
            timeout_seconds=timeout_seconds,
            rootless=rootless,
            network=network,
            dns=dns,
            cidr_allowlist=cidr_allowlist,
            capabilities=capabilities,
            gpu_ids=gpu_ids,
            _oci_spec_transform_fn=_oci_spec_transform_fn,
            _ignore_cgroups=_ignore_cgroups,
            disk=disk,
            **kwargs,
        )
        if self._warm is not None:
            cfg = self._warm.with_profile_env(cfg)
        instance_id = (
            self._warm.take(cfg, prefer=warm_sandbox)
            if self._warm is not None
            else None
        )
        if instance_id is not None:
            # It booted for its profile; from here on its config, with the
            # env and the TTL, is this create's.
            try:
                self._backend.assign_config(instance_id, cfg)
            except Exception as exc:
                # Say it died since take checked it. Deleting it frees its
                # slot, and the create boots cold instead.
                logger.warning(
                    "Couldn't hand warm-pool sandbox %s to a create, which boots "
                    "cold: %s",
                    instance_id,
                    exc,
                )
                try:
                    self.delete(instance_id)
                except Exception as delete_exc:
                    logger.warning(
                        "Failed to delete warm-pool sandbox %s: %s",
                        instance_id,
                        delete_exc,
                    )
                instance_id = None
        if instance_id is None:
            instance_id = self._backend.create_sandbox(cfg)
        if cfg.ttl_seconds is not None and cfg.ttl_seconds > 0:
            timer = threading.Timer(cfg.ttl_seconds, self._expire, args=(instance_id,))
            timer.daemon = True
            self._ttl_timers[instance_id] = timer
            timer.start()
        return instance_id

    def _expire(self, instance_id: str) -> None:
        """TTL callback: best-effort delete (the sandbox may already be gone)."""
        try:
            self.delete(instance_id)
        except Exception:
            pass

    def exec(
        self,
        instance_id: str,
        command: Union[str, List[str]],
        timeout: Optional[float] = None,
        cwd: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        shell: Optional[str] = None,
        user: Optional[str] = None,
        combine_output: bool = False,
        max_output_bytes: Optional[int] = None,
    ) -> ExecResult:
        """Execute a command inside the specified sandbox.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            command: Command to execute, either as a string or a list of arguments.
            timeout: Maximum execution time in seconds.
            cwd: Working directory inside the sandbox for command execution.
            env: Environment variables to set for the command.
            shell: Optional shell for string commands, overriding the
                sandbox's configured shell (default /bin/bash).
            user: Optional user to run as: a numeric uid, "uid:gid", or a
                user (optionally ":group") name, resolved against the
                /etc/passwd and /etc/group inside the running sandbox
                (default: the image user).
            combine_output: Return stdout and stderr together, as raw bytes in
                the order written, in ``ExecResult.output``.
            max_output_bytes: Keep at most this many bytes, plus one to show
                that there were more, of stdout and of stderr (of the
                combined output with ``combine_output``). The rest is read
                and dropped rather than held in memory. None keeps all of it.

        Returns:
            ExecResult containing exit code, stdout, and stderr.
        """
        return self._backend.exec_command(
            instance_id,
            command,
            timeout=timeout,
            cwd=cwd,
            env=env,
            shell=shell,
            user=user,
            combine_output=combine_output,
            max_output_bytes=max_output_bytes,
        )

    async def exec_async(
        self,
        instance_id: str,
        command: Union[str, List[str]],
        timeout: Optional[float] = None,
        cwd: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        shell: Optional[str] = None,
        user: Optional[str] = None,
        combine_output: bool = False,
        max_output_bytes: Optional[int] = None,
    ) -> ExecResult:
        """Execute a command inside the specified sandbox asynchronously.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            command: Command to execute, either as a string or a list of arguments.
            timeout: Maximum execution time in seconds.
            cwd: Working directory inside the sandbox for command execution.
            env: Environment variables to set for the command.
            shell: Optional shell for string commands, overriding the
                sandbox's configured shell (default /bin/bash).
            user: Optional user to run as: a numeric uid, "uid:gid", or a
                user (optionally ":group") name, resolved against the
                /etc/passwd and /etc/group inside the running sandbox
                (default: the image user).
            combine_output: Return stdout and stderr together, as raw bytes in
                the order written, in ``ExecResult.output``.
            max_output_bytes: Keep at most this many bytes, plus one to show
                that there were more, of stdout and of stderr (of the
                combined output with ``combine_output``). The rest is read
                and dropped rather than held in memory. None keeps all of it.

        Returns:
            ExecResult containing exit code, stdout, and stderr.
        """
        return await asyncio.to_thread(
            self.exec,
            instance_id,
            command,
            timeout=timeout,
            cwd=cwd,
            env=env,
            shell=shell,
            user=user,
            combine_output=combine_output,
            max_output_bytes=max_output_bytes,
        )

    def upload_file(self, instance_id: str, local_path: str, remote_path: str) -> None:
        """Copy local file into the sandbox.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            local_path: Path to the source file on the local filesystem.
            remote_path: Destination path inside the sandbox.
        """
        with open(local_path, "rb") as f:
            content = f.read()
        self._backend.write_file(instance_id, remote_path, content)

    def download_file(
        self, instance_id: str, remote_path: str, local_path: str
    ) -> None:
        """Copy file from the sandbox to local.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            remote_path: Path to the source file inside the sandbox.
            local_path: Destination path on the local filesystem.
        """
        content = self._backend.read_file(instance_id, remote_path)
        local_dir = os.path.dirname(os.path.abspath(local_path))
        if local_dir:
            os.makedirs(local_dir, exist_ok=True)
        with open(local_path, "wb") as f:
            f.write(content)

    def write_file(
        self,
        instance_id: str,
        path: str,
        content: Union[str, bytes],
        append: bool = False,
    ) -> None:
        """Write string or binary content directly to a file inside the sandbox.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            path: Destination file path inside the sandbox.
            content: String or binary content to write into the file.
            append: Append to the file instead of truncating it.
        """
        self._backend.write_file(instance_id, path, content, append=append)

    def read_file(
        self, instance_id: str, path: str, max_bytes: Optional[int] = None
    ) -> bytes:
        """Read binary content from a file inside the sandbox.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            path: Path to the file inside the sandbox to read.
            max_bytes: Refuse a file larger than this rather than read all
                of it. None reads any size.

        Returns:
            File content as bytes.

        Raises:
            SandboxFileTooLargeError: The file is larger than ``max_bytes``.
        """
        return self._backend.read_file(instance_id, path, max_bytes=max_bytes)

    def get_status(self, instance_id: str) -> SandboxStatus:
        """Query operational status of the sandbox.

        Args:
            instance_id: Unique identifier of the sandbox instance.

        Returns:
            SandboxStatus of the sandbox instance.
        """
        return self._backend.get_status(instance_id)

    def set_egress_allowlist(self, instance_id: str, cidrs: List[str]) -> None:
        """Replace the egress allowlist of a network="public" sandbox.

        The new list takes effect for the next packet of every flow; flows
        it no longer permits stall rather than being reset. No list opens
        the denylist; ``ALLOW_ALL_CIDRS`` opens everything else, private
        networks and any Ray node on them included.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            cidrs: The new allowlist, in the forms ``cidr_allowlist`` takes.
        """
        self._backend.set_egress_allowlist(instance_id, cidrs)

    def commit(
        self,
        instance_id: str,
        image: str,
        env: Optional[Dict[str, str]] = None,
        timeout_seconds: float = 1800.0,
    ) -> str:
        """Push the sandbox's base image and root filesystem changes to a registry.

        Mounts aren't included. Commit leaves the sandbox in the state it was
        in: a running sandbox is paused only while its changes are exported,
        and a paused sandbox stays paused. Registry credentials come from
        ``$DOCKER_CONFIG`` and must allow push.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            image: Target reference with a tag, such as ``registry/repo:tag``.
            env: Variables to replace or extend the base image config's Env.
            timeout_seconds: Timeout for export and each registry request.

        Returns:
            The immutable ``registry/repo@sha256:...`` reference.
        """
        if not hasattr(self._backend, "export_rootfs_changes"):
            raise NotImplementedError(
                f"{type(self._backend).__name__} does not support commit()"
            )
        cfg = self._backend.get_config(instance_id)
        # Fail before the export, which pauses a running sandbox.
        image_push.validate_commit(cfg.image, image, self._image_manager.images_dir)
        with tempfile.TemporaryDirectory(
            prefix="commit-", dir=self._backend.sandbox_dir(instance_id)
        ) as directory:
            rootfs_tar = os.path.join(directory, "rootfs.tar")
            self._backend.export_rootfs_changes(
                instance_id, rootfs_tar, timeout=timeout_seconds
            )
            layers = image_push.build_layers(
                rootfs_tar, directory, self._backend.mount_points(instance_id)
            )
            return image_push.push_image(
                cfg.image,
                image,
                layers,
                env,
                self._image_manager.images_dir,
                timeout_seconds,
            )

    def checkpoint(
        self,
        instance_id: str,
        checkpoint_path: Optional[str] = None,
        leave_running: bool = True,
        timeout_seconds: float = 30.0,
        remote: bool = False,
        **kwargs,
    ) -> str:
        """Create a checkpoint of the running sandbox.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            checkpoint_path: Path where the checkpoint directory will be saved.
                If None, a default directory inside the sandbox storage root is used.
            leave_running: If True, keep the sandbox running after checkpointing.
            timeout_seconds: Timeout for the checkpoint operation.
            remote: If True, mark checkpoint as remote/shared across VM nodes.
                Requires an absolute ``checkpoint_path`` on storage that every
                node mounts at the same path.
            **kwargs: Backend-specific arguments.

        Returns:
            Absolute path to the checkpoint directory.
        """
        try:
            res = self._backend.checkpoint_sandbox(
                sandbox_id=instance_id,
                checkpoint_path=checkpoint_path,
                leave_running=leave_running,
                remote=remote,
                timeout_seconds=timeout_seconds,
                **kwargs,
            )
        except BaseException:
            self._forget_if_deleted(instance_id)
            raise
        if not leave_running:
            timer = self._ttl_timers.pop(instance_id, None)
            if timer is not None:
                timer.cancel()
            # The backend deleted the stopped sandbox.
            if self._warm is not None:
                self._warm.release(instance_id)

        if isinstance(res, dict) and "checkpoint_path" in res:
            return res["checkpoint_path"]
        return checkpoint_path or ""

    def _forget_if_deleted(self, instance_id: str) -> None:
        """Cancel the TTL and free the warm-pool slot of a sandbox that a failed
        checkpoint deleted anyway.

        A stop-checkpoint can fail after the backend deleted the sandbox. A
        sandbox that a checkpoint stopped and couldn't restore is still
        tracked: it holds its bundle, cgroup and image until it's deleted,
        and so does its slot, as for any sandbox that dies.
        """
        try:
            deleted = (
                self._backend.get_status(instance_id) == SandboxStatus.TERMINATED
                and self._backend.get_termination_reason(instance_id) is None
            )
        except Exception:
            return
        if not deleted:
            return
        timer = self._ttl_timers.pop(instance_id, None)
        if timer is not None:
            timer.cancel()
        if self._warm is not None:
            self._warm.release(instance_id)

    def restore(
        self,
        checkpoint_path: str,
        cpu: Optional[float] = None,
        memory: Optional[Union[str, int, float]] = None,
        ttl_seconds: Optional[int] = None,
        timeout_seconds: float = 30.0,
        remote: Optional[bool] = None,
        **kwargs,
    ) -> str:
        """Restore a sandbox instance from a previously saved checkpoint.

        The restored sandbox preserves the full execution state, network mode,
        mounts, Linux capabilities, and process environment of the checkpointed
        sandbox. Cgroup resource allocations (cpu, memory) and lifecycle limits
        (ttl_seconds, timeout_seconds) can optionally be overridden.

        Args:
            checkpoint_path: Path to the checkpoint directory.
            cpu: CPU allocation override.
            memory: Memory allocation override.
            ttl_seconds: Optional time-to-live for the restored sandbox.
            timeout_seconds: Timeout for the restore operation.
            remote: If True, allow restore on a different VM node than where the
                checkpoint was taken. If None, inherits from checkpoint manifest.
            **kwargs: Backend-specific arguments. The removed ``readonly``
                option is handled as in ``create``.

        Returns:
            A unique string identifier for the restored sandbox.
        """
        pop_removed_readonly(kwargs)
        self._check_checkpoint_format(checkpoint_path)
        instance_id = self._backend.restore_sandbox(
            checkpoint_path=checkpoint_path,
            cpu=cpu,
            memory=memory,
            remote=remote,
            timeout_seconds=timeout_seconds,
            **kwargs,
        )
        # A backend can hand back an id this runtime already tracks (one that
        # resumes the checkpointed sandbox in place): its old timer must not
        # delete the restored sandbox, whatever ttl_seconds is now.
        old = self._ttl_timers.pop(instance_id, None)
        if old is not None:
            old.cancel()
        if ttl_seconds is not None and ttl_seconds > 0:
            timer = threading.Timer(ttl_seconds, self._expire, args=(instance_id,))
            timer.daemon = True
            self._ttl_timers[instance_id] = timer
            timer.start()
        return instance_id

    def _check_checkpoint_format(self, checkpoint_path: str) -> None:
        expected = getattr(self._backend, "checkpoint_format", None)
        found = _checkpoint_format(str(checkpoint_path))
        if expected is not None and found is not None and found != expected:
            raise SandboxError(
                f"The checkpoint at '{checkpoint_path}' was taken by the {found} "
                f"sandbox backend, but this runtime uses {expected}: select "
                f"{found} (RAY_SANDBOX_BACKEND={found}) to restore it"
            )

    def delete_checkpoint(self, checkpoint_path: str) -> None:
        """Delete a checkpoint that's no longer needed.

        On gVisor that removes the checkpoint directory. A backend whose
        checkpoints hold resources elsewhere releases them.

        Args:
            checkpoint_path: The checkpoint, as ``checkpoint()`` returned it.
        """
        self._check_checkpoint_format(checkpoint_path)
        self._backend.delete_checkpoint(checkpoint_path)

    def pause(self, instance_id: str, timeout_seconds: float = 10.0) -> None:
        """Pause a running sandbox instance.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            timeout_seconds: Timeout for pause operation.
        """
        self._backend.pause_sandbox(instance_id, timeout_seconds=timeout_seconds)

    def resume(self, instance_id: str, timeout_seconds: float = 10.0) -> None:
        """Resume a paused sandbox instance.

        Args:
            instance_id: Unique identifier of the sandbox instance.
            timeout_seconds: Timeout for resume operation.
        """
        self._backend.resume_sandbox(instance_id, timeout_seconds=timeout_seconds)

    def delete(self, instance_id: str) -> None:
        """Clean up and terminate the sandbox instance.

        Args:
            instance_id: Unique identifier of the sandbox instance.
        """
        timer = self._ttl_timers.pop(instance_id, None)
        if timer is not None:
            timer.cancel()
        try:
            self._backend.delete_sandbox(instance_id)
        finally:
            # The backend forgets a sandbox before it frees it, so a failed
            # delete still empties the sandbox's warm-pool slot.
            if self._warm is not None:
                self._warm.release(instance_id)

    def wait_for_warm_pool(self, timeout_seconds: float = 300.0) -> bool:
        """Wait until every warm-pool slot holds a booted sandbox, ready or in use.

        Args:
            timeout_seconds: How long to wait.

        Returns:
            True once the pools are full, or at once for a runtime with no
            pool, which has nothing to wait for; False on timeout, or if the
            pool is closed before it is full.
        """
        if self._warm is None:
            return True
        return self._warm.wait_full(timeout_seconds)

    def close(self) -> None:
        """Delete the warm pool's ready sandboxes, and stop refilling it.

        Waits for the boots that are under way, which delete their sandboxes
        when they end. Sandboxes that ``create`` returned stay; delete them
        with ``delete``, which then boots nothing in their place.
        """
        if self._warm is not None:
            for instance_id in self._warm.close():
                try:
                    self._backend.delete_sandbox(instance_id)
                except Exception as exc:
                    logger.warning(
                        "Failed to delete warm-pool sandbox %s: %s", instance_id, exc
                    )

    def terminate(self, instance_id: str) -> None:
        """Clean up and terminate the sandbox instance.

        Args:
            instance_id: Unique identifier of the sandbox instance.
        """
        self.delete(instance_id)

    async def delete_async(self, instance_id: str) -> None:
        """Clean up and terminate the sandbox instance asynchronously.

        Args:
            instance_id: Unique identifier of the sandbox instance.
        """
        await asyncio.to_thread(self.delete, instance_id)
