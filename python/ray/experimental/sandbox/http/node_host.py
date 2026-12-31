"""One actor per node that hosts many API sandboxes.

A ``SandboxHost`` actor per sandbox costs a Ray worker process per sandbox:
starting one takes about a CPU-second, so a burst of creates is bound by how
fast each node can start Python workers (measured: ~24 no-op actors/s per
30-CPU node, and 5 s for 100 sandboxes per node, against 1.2 s for the same
sandboxes without per-sandbox actors). A ``SandboxNodeHost`` runs the same
``SandboxHost`` objects in one long-lived actor per node instead, addressed
by sandbox id. Each sandbox's resources are reserved by a placement group,
its own one-bundle group or a share of a slab its host holds (see
``SandboxNodeHost.admit``), which Ray schedules (and the autoscaler sees)
like the actor's own request, without starting a process; the host releases
it when the sandbox goes. A host with nothing to host exits.

The resolver (``RayActorHandleResolver`` with ``host_mode="node"``) picks a
node, by asking hosts for room in their slabs or with a short probe task that
requests the sandbox's resources, and hands the API layers a proxy with the
``SandboxHost`` method surface, so they call a hosted sandbox as they call a
sandbox actor.

A host can also keep sandboxes booted ahead of the creates that will use
them: a warm pool per template spec. A create whose spec matches a template
adopts one of its sandboxes instead of booting (see ``SandboxNodeHost.add``
and ``warm_key``), and the host boots a replacement in the background.
"""

import asyncio
import collections
import logging
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from typing import Any, Callable, Coroutine, Dict, List, Optional, Set, Tuple

from ray.experimental.sandbox._internal.image_utils import image_cache_name
from ray.experimental.sandbox.http.host import HostSettings, SandboxHost, SandboxSpec
from ray.experimental.sandbox.http.host_channel import HostChannelServer
from ray.util.annotations import DeveloperAPI

logger = logging.getLogger(__name__)

# Threads for the blocking parts of every hosted sandbox (image pulls,
# `runsc run` until running, `runsc exec`), shared by the whole node.
_EXECUTOR_THREADS = 512
# A facade that dies or times out before confirming a reservation never
# starts a sandbox. Return the unclaimed capacity even if no caller retries.
_CLAIM_SECONDS = 10.0
# A host that has held nothing for this long exits: while any actor lives on
# a node, the autoscaler never sees the node idle. The next sandbox placed on
# the node starts a new host.
_IDLE_EXIT_SECONDS = 600.0
# A slab with no sandboxes left is released after this long, so a burst that
# follows a burst of terminates finds it still reserved.
_SLAB_IDLE_SECONDS = 60.0
# How long a host waits for a new slab's placement before calling itself
# full. Room on its own node places it at once; a slab still pending after
# this would only wait for a node to free up or join (and show the
# autoscaler demand nobody has), so it is released instead.
_SLAB_PLACEMENT_SECONDS = 1.0
# After a failed growth the host answers "full" at once for this long to
# demands no smaller than the one that failed, so a burst on a full cluster
# doesn't wait out a placement per admit. Each growth in a row that fails
# doubles the time, up to the maximum: a node that stays full is asked what
# it has free, and Ray for a group it cannot place, ever less often.
_FULL_SECONDS = 1.0
_FULL_MAX_SECONDS = 30.0
_EPSILON = 1e-9
# Concurrent boots a host spends refilling each warm pool, so a refill never
# crowds out the creates that drained it, and a template whose image pulls
# slowly holds up only its own pool.
_WARM_FILL_CONCURRENCY = 4
# After a warm boot fails (say, its image can't be pulled), its template
# boots no replacements for this long, rather than on every create, and then
# one: the rest of its pool follows only once that one runs.
_WARM_RETRY_SECONDS = 30.0
# While the sandboxes on a host start more execs a second than this, its
# refill boots one sandbox at a time: right after a burst drained the pool,
# full-speed refills cost the new sandboxes' execs ~30 % of their throughput.
_BUSY_EXECS_PER_SECOND = 50
# The spec fields a pre-booted sandbox need not share with the create that
# adopts it: ``SandboxHost._adopt`` applies the create's env, TTL and labels,
# and the timeouts only bound a boot. Every other field has to match (see
# warm_key), including any that ``SandboxSpec`` gains later.
_ADOPTED_FIELDS = frozenset(
    {
        "env",
        "ttl_seconds",
        "labels",
        "image_pull_timeout_seconds",
        "start_timeout_seconds",
    }
)
# The reads the gRPC facade makes, which are safe to repeat after a lost
# response. A command key can be evicted, so even keyed commands stay on Ray.
CHANNEL_METHODS = frozenset({"describe", "get_exec_by_key", "stdin_status"})


def warm_key(spec: SandboxSpec) -> tuple:
    """What a pre-booted sandbox must share with a create to stand in for it.

    Every field of the spec but ``_ADOPTED_FIELDS``, so a create with a
    workdir, a resource limit or an egress allowlist takes only a sandbox
    that booted with the same one.
    """
    # What a boot reads for a field the spec leaves out.
    fields = {"network": "none", "rootless": True, **spec}
    # Every spelling of one image (``python:3.12``,
    # ``docker.io/library/python:3.12``) is the same image.
    fields["image"] = image_cache_name(spec["image"])
    return tuple(
        sorted(
            (name, repr(value))
            for name, value in fields.items()
            if name not in _ADOPTED_FIELDS and value is not None
        )
    )


def _at_least(demand: Dict[str, float], refused: Dict[str, float]) -> bool:
    """True if ``demand`` asks for no less of any resource than ``refused`` did."""
    return all(demand.get(k, 0.0) + _EPSILON >= v for k, v in refused.items())


class _Slab:
    """One placement group this host reserved on its node, shared by sandboxes."""

    def __init__(self, reservation: Any, capacity: Dict[str, float]) -> None:
        self.reservation = reservation
        self.capacity = dict(capacity)
        self.used: Dict[str, float] = {k: 0.0 for k in capacity}
        self.sandboxes: Dict[str, Dict[str, float]] = {}
        self.idle_timer: Optional[asyncio.TimerHandle] = None

    def fits(self, demand: Dict[str, float]) -> bool:
        return all(
            self.used.get(k, 0.0) + v <= self.capacity.get(k, 0.0) + _EPSILON
            for k, v in demand.items()
        )

    def take(self, sandbox_id: str, demand: Dict[str, float]) -> None:
        if self.idle_timer is not None:
            self.idle_timer.cancel()
            self.idle_timer = None
        for k, v in demand.items():
            self.used[k] = self.used.get(k, 0.0) + v
        self.sandboxes[sandbox_id] = dict(demand)

    def give_back(self, sandbox_id: str) -> None:
        for k, v in self.sandboxes.pop(sandbox_id, {}).items():
            self.used[k] = max(0.0, self.used.get(k, 0.0) - v)


def _gone(sandbox_id: str, *_: Any) -> Dict[str, Any]:
    # Never placed here, or already released: the facade answers NOT_FOUND,
    # as for a sandbox actor that no longer exists.
    return {
        "error_code": "sandbox_not_found",
        "message": f"sandbox {sandbox_id!r} not found",
    }


def _terminated(sandbox_id: str, *_: Any) -> Dict[str, Any]:
    return {
        **_gone(sandbox_id),
        "sandbox_id": sandbox_id,
        "status": "terminated",
        "error": None,
    }


def _no_exec(sandbox_id: str, exec_key: str, *_: Any) -> Dict[str, Any]:
    return {"error_code": "exec_not_found", "message": f"unknown exec {exec_key!r}"}


def _no_exec_id(sandbox_id: str, exec_id: str, *_: Any) -> Dict[str, Any]:
    return {"error_code": "exec_not_found", "message": f"unknown exec id {exec_id!r}"}


def _hosted(
    name: str, missing: Callable[..., Any] = _gone
) -> Callable[..., Coroutine[Any, Any, Any]]:
    """The node host's method ``name``: the ``SandboxHost`` method of that
    name, called on the sandbox whose id comes first.

    Args:
        name: The ``SandboxHost`` method.
        missing: What answers for a sandbox this host doesn't have, given
            the call's positional arguments.

    Returns:
        The method.
    """

    async def call(
        self: "SandboxNodeHost", sandbox_id: str, *args: Any, **kwargs: Any
    ) -> Any:
        host = self._sandboxes.get(sandbox_id)
        if host is None:
            return missing(sandbox_id, *args)
        return await getattr(host, name)(*args, **kwargs)

    call.__name__ = name
    call.__qualname__ = f"SandboxNodeHost.{name}"
    return call


@DeveloperAPI
class SandboxNodeHost:
    """Hosts the API sandboxes placed on one node.

    Every method takes the sandbox id first and otherwise matches the
    ``SandboxHost`` method of the same name. A sandbox this host doesn't
    have (never placed here, or already gone) reads as terminated, with the
    error code ``sandbox_not_found``.

    Args:
        host_class: The per-sandbox host class (``SandboxHost`` or a
            subclass), instantiated in this process.
        slab: The smallest reservation the host makes at a time and shares
            among its sandboxes, such as ``{"CPU": 4}`` (see ``admit``).
            None reserves each sandbox on its own.
        warm_pool: Sandboxes to keep booted, as ``{"spec", "size"}`` dicts
            with an optional ``"reserve"``: resources to reserve in slabs
            for the full pool when the host takes this setting (ignored
            without ``slab``).
        warm_settings: The ``HostSettings`` that pre-booted sandboxes start
            with; a create that adopts one applies its own.
    """

    def __init__(
        self,
        host_class: type = SandboxHost,
        slab: Optional[Dict[str, float]] = None,
        warm_pool: Optional[List[Dict[str, Any]]] = None,
        warm_settings: Optional[HostSettings] = None,
    ) -> None:
        self._host_class = host_class
        self._sandboxes: Dict[str, SandboxHost] = {}
        self._reservations: Dict[str, Any] = {}
        self._tickets: Dict[str, str] = {}
        self._pending: Dict[str, asyncio.TimerHandle] = {}
        self._adding: Dict[str, asyncio.Event] = {}
        self._node_id: Optional[str] = None
        self._executor_set = False
        # Slab reservations (see admit): the smallest one this host reserves.
        self._slab_shape = dict(slab or {})
        self._slabs: list = []
        self._slab_of: Dict[str, _Slab] = {}
        self._grow_lock = asyncio.Lock()
        # The demands of the admits waiting for a growth, each under its own
        # key: two admits may ask for the same amount.
        self._waiting: Dict[object, Dict[str, float]] = {}
        # Until _full_until, a demand at least as large as _refused gets
        # "full" without a growth. The next growth that fails sets that for
        # _full_seconds.
        self._refused: Dict[str, float] = {}
        self._full_until = 0.0
        self._full_seconds = _FULL_SECONDS
        # Sandbox id -> ticket of each abort that found nothing to cancel
        # yet (see abort).
        self._aborted: Dict[str, str] = {}
        # Reserves still waiting for their placement group.
        self._reserving = 0
        self._idle_timer: Optional[asyncio.TimerHandle] = None
        self._exiting = False
        # Boots and refills run as tasks nobody awaits; the loop keeps only
        # weak references to tasks.
        self._background: Set[asyncio.Task] = set()
        # Warm pool: per template, sandboxes booted ahead of the creates
        # that will adopt them (see add), and the slabs to reserve for full
        # pools (see _set_warm_pool).
        self._warm_templates: Dict[tuple, Any] = {}
        self._warm_reserve: Dict[tuple, Dict[str, float]] = {}
        self._reserve_total: Dict[str, float] = {}
        self._warm: Dict[tuple, collections.deque] = {}
        self._warm_booting: Dict[tuple, int] = {}
        # When each template's last warm boot failed (see _WARM_RETRY_SECONDS).
        self._warm_failed_at: Dict[tuple, float] = {}
        self._set_warm_pool(warm_pool)
        self._warm_settings: HostSettings = dict(warm_settings or {})
        self._busy_slot = asyncio.Semaphore(1)
        self._exec_starts: collections.deque = collections.deque()
        # Listens only while the facade that configured this host last has
        # host_channel set (see configure and channel_endpoint).
        self._channel = HostChannelServer(self, CHANNEL_METHODS)
        self._channel_on = False

    def _set_warm_pool(self, warm_pool: Optional[List[Dict[str, Any]]]) -> None:
        """Set the warm pools; a pool no longer listed shuts its sandboxes down."""
        templates: Dict[tuple, Any] = {}
        # Reservations for full pools: {"CPU": size x cpu} per template that
        # asks for it (warm_pool "cpu"), and their sum: the free slab
        # capacity that _pregrow tops up to.
        reserve: Dict[tuple, Dict[str, float]] = {}
        total: Dict[str, float] = {}
        for profile in warm_pool or []:
            if int(profile.get("size", 0)) <= 0:
                continue
            key = warm_key(profile["spec"])
            templates[key] = (dict(profile["spec"]), int(profile["size"]))
            # Only creates placed in slabs use the reserve, so a host
            # without slabs would hold it beside each create's own group.
            if profile.get("reserve") and self._slab_shape:
                reserve[key] = {k: float(v) for k, v in profile["reserve"].items()}
                for k, v in reserve[key].items():
                    total[k] = total.get(k, 0.0) + v
        for key in set(self._warm) - set(templates):
            for host in self._warm.pop(key):
                self._spawn(host._shutdown())
            self._warm_failed_at.pop(key, None)
            if self._warm_booting.get(key) == 0:
                self._warm_booting.pop(key, None)
        for key, (_, size) in templates.items():
            pool = self._warm.setdefault(key, collections.deque())
            while len(pool) > size:
                self._spawn(pool.pop()._shutdown())
            self._warm_booting.setdefault(key, 0)
        self._warm_templates = templates
        self._warm_reserve = reserve
        self._reserve_total = total

    async def configure(
        self,
        slab: Optional[Dict[str, float]],
        warm_pool: Optional[List[Dict[str, Any]]],
        warm_settings: Optional[HostSettings],
        host_channel: bool = False,
    ) -> None:
        """Take the settings of the facade that calls this host.

        A host is detached and found by name, so it outlives the deployment
        that started it; each resolver sends its own settings on first use
        (see ``RayActorHandleResolver``). Slabs and booted sandboxes stay;
        later reservations and boots follow these settings.

        Args:
            slab: As in the constructor.
            warm_pool: As in the constructor.
            warm_settings: As in the constructor.
            host_channel: Whether to serve the host channel. False closes
                its listener and connections and forgets its token.
        """
        self._use_executor()
        # Before the other settings, so that none of them can fail and leave
        # a listener the facade turned off.
        self._channel_on = host_channel
        if not host_channel:
            await self._channel.close()
        self._slab_shape = dict(slab or {})
        self._warm_settings = dict(warm_settings or {})
        self._set_warm_pool(warm_pool)
        self._refill()
        if self._idle():
            # The pools this took away may have been all the host held.
            self._watch_idle()

    def _spawn(self, coro: Coroutine[Any, Any, Any]) -> None:
        task = asyncio.ensure_future(coro)
        self._background.add(task)
        task.add_done_callback(self._background_done)

    def _background_done(self, task: asyncio.Task) -> None:
        self._background.discard(task)
        if not task.cancelled():
            try:
                task.result()
            except Exception:
                logger.exception("Sandbox node host background task failed")

    def _use_executor(self) -> None:
        """Set up this process on the first call of any entry point."""
        if self._idle_timer is None:
            self._watch_idle()
        # asyncio.to_thread uses the loop's default executor, sized for a
        # handful of blocking calls; this process makes them for every
        # sandbox on the node.
        if not self._executor_set:
            asyncio.get_running_loop().set_default_executor(
                ThreadPoolExecutor(max_workers=_EXECUTOR_THREADS)
            )
            self._executor_set = True

    def _idle(self) -> bool:
        """True while this host holds nothing for anyone: no sandbox, no
        reservation, no slab, no pooled sandbox, booted or booting, and no
        reserve or admit waiting for a placement group."""
        return not (
            self._sandboxes
            or self._tickets
            or self._reserving
            or self._slabs
            or self._waiting
            or any(self._warm.values())
            or any(self._warm_booting.values())
        )

    def _watch_idle(self) -> None:
        """Exit ``_IDLE_EXIT_SECONDS`` from now if the host is idle then."""
        if self._idle_timer is not None:
            self._idle_timer.cancel()
        self._idle_timer = asyncio.get_running_loop().call_later(
            _IDLE_EXIT_SECONDS, self._exit_if_idle
        )

    def _exit_if_idle(self) -> None:
        if not self._idle():
            # What the host holds restarts the count when it lets go (see
            # _release and _drop_slab); until then, look again a whole
            # period later.
            self._watch_idle()
            return
        # A reserve or admit that arrives before the actor is gone is
        # refused, so the host never exits between one and its add.
        self._exiting = True
        logger.info("Sandbox node host exiting: nothing to host")
        self._exit()

    def _exit(self) -> None:
        """Kill this actor. Ray frees its name and removes its placement
        groups, so the next sandbox placed on this node starts a new host."""
        import ray

        ray.kill(ray.get_runtime_context().current_actor)

    def _local_node(self) -> str:
        if self._node_id is None:
            import ray

            self._node_id = ray.get_runtime_context().get_node_id()
        return self._node_id

    def _has_ticket(self, sandbox_id: str, ticket: str) -> bool:
        current = self._tickets.get(sandbox_id)
        if current is None:
            return False
        if current != ticket:
            raise ValueError("sandbox ID already has a different reservation")
        return True

    def _hold(self, sandbox_id: str, ticket: str) -> None:
        self._tickets[sandbox_id] = ticket
        self._pending[sandbox_id] = asyncio.get_running_loop().call_later(
            _CLAIM_SECONDS, self._release, sandbox_id
        )

    async def reserve(
        self, sandbox_id: str, ticket: str, bundle: Dict[str, float], timeout: float
    ) -> Dict[str, Any]:
        """Hold resources without booting until the facade confirms with add.

        Args:
            sandbox_id: The id the caller adds the sandbox under.
            ticket: Names this reservation in ``add`` and ``abort``.
            bundle: The resources to reserve on this node, or ``{}``.
            timeout: How long to wait for the reservation's placement.

        Returns:
            ``{"ok": True}``, or an error that says why nothing is held. The
            code is ``"misplaced"`` when Ray put the reservation on another
            node, which had room; ``"timeout"`` when no node had room in
            time; ``"exiting"`` when this host is exiting.
        """
        self._use_executor()
        if self._has_ticket(sandbox_id, ticket):
            return {"ok": True}
        if self._exiting:
            return {"error_code": "exiting", "message": "the node host is exiting"}
        if bundle:
            self._reserving += 1
            try:
                group, error = await self._reserve_here(bundle, timeout)
            finally:
                self._reserving -= 1
            if group is None:
                if self._idle():
                    self._watch_idle()
                return {
                    "error_code": error,
                    "message": f"the sandbox's reservation was {error}",
                }
            # Racing requests can have acquired separate groups while waiting.
            if sandbox_id in self._tickets:
                await self._remove_group(group, "a repeated reservation")
                self._has_ticket(sandbox_id, ticket)
                return {"ok": True}
            self._reservations[sandbox_id] = group
        self._hold(sandbox_id, ticket)
        return {"ok": True}

    async def _reserve_here(
        self, shape: Dict[str, float], timeout: float
    ) -> Tuple[Any, Optional[str]]:
        """Reserve ``shape`` on this node: the placed group, or None and why.

        This node is only the group's soft target: Ray puts a group that
        doesn't fit here on another node (``"misplaced"``) or leaves it
        pending (``"timeout"``). Either is removed. Ray also removes the
        group when its owner, this actor, dies.
        """
        from ray.util.placement_group import placement_group, placement_group_table

        node_id = self._local_node()
        group = await asyncio.to_thread(
            placement_group,
            [shape],
            strategy="STRICT_PACK",
            _soft_target_node_id=node_id,
        )
        error: Optional[str] = "timeout"
        try:
            # The core worker resolves ready() when the GCS reports the group
            # placed, so no thread waits for it, and the timeout keeps its
            # fractions of a second.
            await asyncio.wait_for(group.ready(), timeout)
            table = await asyncio.to_thread(placement_group_table, group)
            placed_here = table.get("bundles_to_node_id", {}).get(0) == node_id
            error = None if placed_here else "misplaced"
        except asyncio.TimeoutError:
            pass
        finally:
            if error is not None:
                await self._remove_group(group, "a misplaced or timed-out reservation")
        return (group, None) if error is None else (None, error)

    async def abort(self, sandbox_id: str, ticket: str) -> None:
        """Cancel only the caller's reservation, including a late add."""
        if self._tickets.get(sandbox_id) == ticket:
            await self.remove(sandbox_id)
        elif sandbox_id not in self._tickets:
            # The admit this cancels may still be waiting for a slab. It
            # takes no share once it sees this, which is forgotten when a
            # share it did take would have expired.
            self._aborted[sandbox_id] = ticket
            asyncio.get_running_loop().call_later(
                _CLAIM_SECONDS, self._aborted.pop, sandbox_id, None
            )

    async def add(
        self,
        sandbox_id: str,
        spec: SandboxSpec,
        settings: HostSettings,
        ticket: str,
    ) -> Dict[str, Any]:
        """Register a sandbox and start booting it. Idempotent.

        A create that a warm template matches takes a pre-booted sandbox
        instead, which is running already.

        Args:
            sandbox_id: The id the sandbox was reserved under.
            spec: The sandbox's spec, as for ``SandboxHost``.
            settings: The sandbox's host settings, as for ``SandboxHost``.
            ticket: The reservation's ticket, from ``reserve``.

        Returns:
            ``{"ok": True}``, or the error ``"reservation_expired"`` when the
            reservation under ``ticket`` was not confirmed in time or was
            aborted.
        """
        self._use_executor()
        if not self._has_ticket(sandbox_id, ticket):
            return self._expired()
        timer = self._pending.pop(sandbox_id, None)
        if timer is None:
            # A retry can arrive during the warm sandbox's status check.
            # Cancelling a retry must not cancel the original add.
            adding = self._adding.get(sandbox_id)
            if adding is not None:
                await adding.wait()
            if (
                self._tickets.get(sandbox_id) != ticket
                or sandbox_id not in self._sandboxes
            ):
                return self._expired()
            return {"ok": True}
        timer.cancel()
        # Identify this particular reservation, even if its ticket is reused.
        adding = self._adding[sandbox_id] = asyncio.Event()
        host = None
        try:
            host = await self._take_warm(spec)
            if self._adding.get(sandbox_id) is not adding:
                # Aborted while a pooled sandbox's status was being checked,
                # which released the reservation.
                if host is not None:
                    self._spawn(host._shutdown())
                return self._expired()
            if host is not None:
                host._adopt(
                    sandbox_id,
                    spec,
                    settings,
                    on_exit=lambda: self._release(sandbox_id),
                )
            else:
                host = self._host_class(
                    sandbox_id,
                    spec,
                    settings,
                    on_exit=lambda: self._release(sandbox_id),
                )
                self._spawn(host.boot())
            self._sandboxes[sandbox_id] = host
        except BaseException:
            if host is not None:
                self._spawn(host._shutdown())
            # Unless an abort already released the reservation.
            if self._adding.get(sandbox_id) is adding:
                self._release(sandbox_id)
            raise
        finally:
            if self._adding.get(sandbox_id) is adding:
                del self._adding[sandbox_id]
                adding.set()
        # Every create tops the pools up, which also fills them on a host
        # that prestart never reached (its node joined later) and after
        # a fill whose boots failed.
        self._refill()
        return {"ok": True}

    async def _take_warm(self, spec: SandboxSpec) -> Optional[SandboxHost]:
        """A running pre-booted sandbox that can stand in for ``spec``, if any."""
        if not self._warm:
            return None
        key = warm_key(spec)
        # The pool is looked up again after each check: configure may have
        # shut it down meanwhile.
        while self._warm.get(key):
            host = self._warm[key].popleft()
            try:
                # Off the event loop, as in describe: a backend may ask a
                # service for the status.
                running = await asyncio.to_thread(host._container_running)
            except Exception as exc:
                logger.warning("Could not check a pre-booted sandbox: %s", exc)
                running = False
            if running and not host._terminating:
                return host
            # Died while pooled, or nobody can tell: free what it holds and
            # try the next one.
            self._spawn(host._shutdown())
        return None

    def _discard_warm(self, key: tuple, host: SandboxHost) -> None:
        """Forget a pooled sandbox that ended on its own (its template's TTL)."""
        pool = self._warm.get(key)
        if pool is not None and host in pool:
            pool.remove(host)

    def _refill(self) -> None:
        """Boot sandboxes toward full pools, a few per template at a time."""
        if self._warm_reserve:
            reserve, self._warm_reserve = self._warm_reserve, {}
            self._spawn(self._pregrow(reserve))
        now = time.monotonic()
        for key, (_, size) in self._warm_templates.items():
            wanted = min(size - len(self._warm[key]), _WARM_FILL_CONCURRENCY)
            failed_at = self._warm_failed_at.get(key)
            if failed_at is not None:
                if now - failed_at < _WARM_RETRY_SECONDS:
                    continue
                # One boot finds out whether the template boots again.
                wanted = min(wanted, 1)
            for _ in range(wanted - self._warm_booting[key]):
                self._warm_booting[key] += 1
                self._spawn(self._boot_warm(key))

    async def _pregrow(self, reserve: Dict[tuple, Dict[str, float]]) -> None:
        """Reserve slabs for full warm pools ahead of the creates that use them.

        Each entry is one sandbox's demand times its pool's size. This runs
        once each time the host takes the setting; the slabs are like any
        others, released once no sandbox has used them for
        ``_SLAB_IDLE_SECONDS``.
        """
        for key, total in reserve.items():
            size = self._warm_templates.get(key, (None, 1))[1]
            one = {k: v / max(1, size) for k, v in total.items()}
            # While it waits, the pool's total rides along with any admit that
            # grows slabs; then only what the slabs lack free grows. Free,
            # not held: what running sandboxes use is no reserve.
            waiting = dict(total)
            token = object()
            self._waiting[token] = waiting
            try:
                async with self._grow_lock:
                    for k in waiting:
                        free = sum(
                            s.capacity.get(k, 0.0) - s.used.get(k, 0.0)
                            for s in self._slabs
                        )
                        waiting[k] = max(0.0, self._reserve_total.get(k, 0.0) - free)
                    if any(v > _EPSILON for v in waiting.values()):
                        await self._grow(one)
            except Exception as exc:
                logger.warning("Failed to reserve slabs for the warm pool: %s", exc)
            finally:
                del self._waiting[token]

    def _recent_exec_starts(self, now: float) -> int:
        """Execs this host's sandboxes started in the last second."""
        starts = self._exec_starts
        while starts and starts[0] < now - 1.0:
            starts.popleft()
        return len(starts)

    def _busy(self) -> bool:
        return self._recent_exec_starts(time.monotonic()) > _BUSY_EXECS_PER_SECOND

    async def _boot_warm(self, key: tuple) -> None:
        attempted = booted = False
        try:
            async with self._busy_slot if self._busy() else nullcontext():
                # The pool can shrink or a preceding boot can fail while
                # this task waits. Retire surplus slots without a boot.
                if key not in self._warm_templates:
                    return
                template, target = self._warm_templates[key]
                if len(self._warm[key]) + self._warm_booting[key] > target:
                    return
                failed_at = self._warm_failed_at.get(key)
                if (
                    failed_at is not None
                    and time.monotonic() - failed_at < _WARM_RETRY_SECONDS
                ):
                    return
                attempted = True
                host = self._host_class(
                    f"warm-{uuid.uuid4().hex[:12]}",
                    template,
                    self._warm_settings,
                    # Without one, a pooled sandbox that ends on its own would
                    # take this whole actor with it (see SandboxHost).
                    on_exit=lambda: self._discard_warm(key, host),
                    pooled=True,
                )
                await host.boot()
            booted = host._status == "running"
            if not booted:
                logger.warning("A warm sandbox failed to boot: %s", host._error)
            elif (
                key in self._warm_templates
                and len(self._warm[key]) < self._warm_templates[key][1]
            ):
                self._warm[key].append(host)
            else:
                await host._shutdown()  # The pool shrank or was removed.
        finally:
            self._warm_booting[key] -= 1
            if key not in self._warm_templates:
                if not self._warm_booting[key]:
                    del self._warm_booting[key]
            elif booted:
                self._warm_failed_at.pop(key, None)
            elif attempted:
                self._warm_failed_at[key] = time.monotonic()
            if self._idle():
                self._watch_idle()
        # The template's next boots, or none while it backs off.
        self._refill()

    async def admit(
        self, sandbox_id: str, ticket: str, demand: Dict[str, float], budget: float
    ) -> Dict[str, Any]:
        """Hold a share of a placed group until add confirms the create.

        A probe never starts a sandbox, so a caller that gets "full", or no
        answer in time, can try another host safely. An unconfirmed share
        expires.

        Args:
            sandbox_id: The id the caller adds the sandbox under.
            ticket: Names this reservation in ``add`` and ``abort``.
            demand: The resources the sandbox requests, such as
                ``{"CPU": 0.25}``.
            budget: How many seconds the caller still waits for the answer.
                Nobody confirms a share taken later, so none is taken.

        Returns:
            ``{"ok": True}``, or an error with the code ``"full"``, or
            ``"exiting"`` when this host is exiting.
        """
        self._use_executor()
        if self._exiting:
            return {"error_code": "exiting", "message": "the node host is exiting"}
        loop = asyncio.get_running_loop()
        deadline = loop.time() + budget
        slab = self._fitting_slab(demand)
        if slab is None:
            if self._refuses(demand):
                return self._full()
            waiting = object()
            self._waiting[waiting] = demand
            try:
                async with self._grow_lock:
                    slab = self._fitting_slab(demand)
                    if (
                        slab is None
                        and loop.time() < deadline
                        and not self._refuses(demand)
                    ):
                        slab = await self._grow(demand)
                        if slab is None:
                            self._refused = demand
                            self._full_until = loop.time() + self._full_seconds
                            self._full_seconds = min(
                                2 * self._full_seconds, _FULL_MAX_SECONDS
                            )
                        else:
                            self._full_seconds = _FULL_SECONDS
            finally:
                del self._waiting[waiting]
        # While this admit waited its caller may have given up, by the clock
        # or with an abort: a share taken now would be held for nobody.
        if (
            slab is None
            or loop.time() >= deadline
            or self._aborted.pop(sandbox_id, None) == ticket
        ):
            return self._full()
        slab.take(sandbox_id, demand)
        self._slab_of[sandbox_id] = slab
        self._hold(sandbox_id, ticket)
        return {"ok": True}

    def _full(self) -> Dict[str, Any]:
        return {"error_code": "full", "message": "no sandbox capacity on this node"}

    def _expired(self) -> Dict[str, Any]:
        return {
            "error_code": "reservation_expired",
            "message": "the sandbox's reservation expired",
        }

    def _refuses(self, demand: Dict[str, float]) -> bool:
        """True while a growth for a demand no larger than this just failed."""
        return asyncio.get_running_loop().time() < self._full_until and _at_least(
            demand, self._refused
        )

    def _fitting_slab(self, demand: Dict[str, float]) -> Optional[_Slab]:
        """The fullest slab with room for ``demand``.

        Filling the fullest first lets lightly used slabs drain, and an
        empty slab is released.
        """
        return min(
            (slab for slab in self._slabs if slab.fits(demand)),
            key=lambda slab: sum(
                slab.capacity.get(k, 0.0) - slab.used.get(k, 0.0) for k in demand
            ),
            default=None,
        )

    async def _grow(self, demand: Dict[str, float]) -> Optional[_Slab]:
        """Reserve slabs for every waiting admit; the one that fits ``demand``.

        The slabs for all the admits waiting right now are reserved at once,
        so a burst on a node waits for one round of reservations rather
        than one per slab. None when the node has no room.
        """
        need = {k: 0.0 for k in demand}
        for waiting in self._waiting.values():
            for k in need:
                need[k] += waiting.get(k, 0.0)
        # Never reserve past what the node has free: slabs that don't fit go
        # to other nodes (or pend), and capacity reserved but unused here is
        # capacity other hosts can't use. Ray's own count is the one that
        # includes what this host's slabs don't hold: each sandbox's own
        # group, and every other task and actor on the node.
        free = await asyncio.to_thread(self._node_free)
        if free is None:
            # Ray would put a group that doesn't fit here on another node.
            return None
        shapes = []
        while True:
            # Ray leaves a resource with nothing left out of a node's
            # available ones, so a missing one has none free.
            shape = {
                k: min(max(v, self._slab_shape.get(k, 0.0)), free.get(k, 0.0))
                for k, v in demand.items()
            }
            if any(shape[k] + _EPSILON < demand[k] for k in demand):
                break  # no room left for even this sandbox
            shapes.append(shape)
            for k in demand:
                need[k] -= shape[k]
                free[k] = free.get(k, 0.0) - shape[k]
            if all(need[k] <= _EPSILON for k in demand) or len(shapes) >= 64:
                break
        if not shapes:
            return None
        slabs = await asyncio.gather(*(self._grow_one(shape) for shape in shapes))
        grown = [slab for slab in slabs if slab is not None]
        return self._fitting_slab(demand) if grown else None

    def _node_free(self) -> Optional[Dict[str, float]]:
        """This node's unreserved resources, or None if Ray can't tell."""
        try:
            import ray

            return dict(
                ray._private.state.available_resources_per_node()[self._local_node()]
            )
        except Exception as exc:
            logger.warning("Can't read this node's free resources: %s", exc)
            return None

    async def _grow_one(self, shape: Dict[str, float]) -> Optional[_Slab]:
        """Reserve a slab on this node before accounting it as usable."""
        group, _ = await self._reserve_here(shape, _SLAB_PLACEMENT_SECONDS)
        return self._add_slab(group, shape) if group is not None else None

    def _add_slab(self, reservation: Any, shape: Dict[str, float]) -> _Slab:
        slab = _Slab(reservation, shape)
        self._slabs.append(slab)
        # Idle from the start, not only once a sandbox leaves: a slab no
        # admit ends up taking would stay reserved for good. A take cancels
        # this.
        slab.idle_timer = asyncio.get_running_loop().call_later(
            _SLAB_IDLE_SECONDS, self._drop_slab, slab
        )
        return slab

    def _release_slab_share(self, sandbox_id: str) -> None:
        slab = self._slab_of.pop(sandbox_id, None)
        if slab is None:
            return
        slab.give_back(sandbox_id)
        if not slab.sandboxes and slab.idle_timer is None:
            slab.idle_timer = asyncio.get_running_loop().call_later(
                _SLAB_IDLE_SECONDS, self._drop_slab, slab
            )

    def _drop_slab(self, slab: _Slab) -> None:
        slab.idle_timer = None
        if slab.sandboxes or slab not in self._slabs:
            return
        self._slabs.remove(slab)
        self._spawn(self._remove_group(slab.reservation, "a sandbox slab"))
        if self._idle():
            self._watch_idle()

    async def _remove_group(self, reservation: Any, what: str) -> None:
        """Release the reservation off the actor event loop."""
        from ray.util.placement_group import remove_placement_group

        try:
            await asyncio.to_thread(remove_placement_group, reservation)
        except Exception as exc:
            logger.warning("Failed to release %s: %s", what, exc)

    def _release(self, sandbox_id: str) -> None:
        """Forget a sandbox whose container is gone and free its reservation."""
        self._tickets.pop(sandbox_id, None)
        adding = self._adding.pop(sandbox_id, None)
        if adding is not None:
            adding.set()
        timer = self._pending.pop(sandbox_id, None)
        if timer is not None:
            timer.cancel()
        self._sandboxes.pop(sandbox_id, None)
        self._release_slab_share(sandbox_id)
        reservation = self._reservations.pop(sandbox_id, None)
        if reservation:
            self._spawn(
                self._remove_group(
                    reservation, f"the reservation of sandbox {sandbox_id}"
                )
            )
        if self._idle():
            self._watch_idle()

    # What the API layers call on a sandbox: its id, then the arguments of
    # the SandboxHost method of the same name. A hosted handle calls these by
    # name (see HostedSandboxHandle), so each method the API calls needs one.
    boot = _hosted("boot", lambda *_: None)
    describe = _hosted("describe", _terminated)
    set_network_access = _hosted("set_network_access")
    get_exec = _hosted("get_exec", _no_exec_id)
    get_exec_by_key = _hosted("get_exec_by_key", _no_exec)
    fs_read = _hosted("fs_read")
    fs_write_open = _hosted("fs_write_open")
    stdin_write = _hosted("stdin_write", _no_exec)
    stdin_status = _hosted("stdin_status", _no_exec)
    write_file = _hosted("write_file")
    read_file = _hosted("read_file")
    # The sandbox leaves this host shortly after (see SandboxHost.terminate).
    terminate = _hosted("terminate", lambda *_: {"ok": True})

    async def start_exec(
        self, sandbox_id: str, *args: Any, **kwargs: Any
    ) -> Dict[str, Any]:
        # Counted for _busy, which slows warm refills down while execs start.
        now = time.monotonic()
        self._recent_exec_starts(now)
        self._exec_starts.append(now)
        host = self._sandboxes.get(sandbox_id)
        if host is None:
            return _gone(sandbox_id)
        return await host.start_exec(*args, **kwargs)

    async def remove(self, sandbox_id: str) -> None:
        """Delete the sandbox and leave at once (the per-actor ``ray.kill``)."""
        host = self._sandboxes.get(sandbox_id)
        if host is not None:
            await host._shutdown()
        self._release(sandbox_id)

    async def channel_endpoint(self) -> Optional[Dict[str, Any]]:
        """Where and how to connect a host channel, or None while it is off.

        The listener starts with the first call after ``configure`` turned
        the channel on.
        """
        if not self._channel_on:
            return None
        import ray

        return await self._channel.start(ray.util.get_node_ip_address())

    async def sandbox_ids(self) -> list:
        """The sandboxes hosted here.

        Like every entry point, the first call sets up this process (see
        ``_use_executor``): ``prestart`` calls this to start a host.
        """
        self._use_executor()
        return list(self._sandboxes)
