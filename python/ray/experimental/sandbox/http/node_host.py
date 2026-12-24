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
"""

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Coroutine, Dict, Optional, Set, Tuple

from ray.experimental.sandbox.http.host import HostSettings, SandboxHost, SandboxSpec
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
    """

    def __init__(
        self,
        host_class: type = SandboxHost,
        slab: Optional[Dict[str, float]] = None,
    ) -> None:
        self._host_class = host_class
        self._sandboxes: Dict[str, SandboxHost] = {}
        self._reservations: Dict[str, Any] = {}
        self._tickets: Dict[str, str] = {}
        self._pending: Dict[str, asyncio.TimerHandle] = {}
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
        # Boots run as tasks nobody awaits; the loop keeps only weak
        # references to tasks.
        self._background: Set[asyncio.Task] = set()

    async def configure(self, slab: Optional[Dict[str, float]]) -> None:
        """Take the settings of the facade that calls this host.

        A host is detached and found by name, so it outlives the deployment
        that started it; each resolver sends its own settings on first use
        (see ``RayActorHandleResolver``). Slabs stay; later reservations
        follow these settings.

        Args:
            slab: As in the constructor.
        """
        self._slab_shape = dict(slab or {})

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
        reservation, no slab, and no reserve or admit waiting for a
        placement group."""
        return not (
            self._sandboxes
            or self._tickets
            or self._reserving
            or self._slabs
            or self._waiting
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
            return {
                "error_code": "reservation_expired",
                "message": "the sandbox's reservation expired",
            }
        if sandbox_id in self._sandboxes:
            return {"ok": True}
        timer = self._pending.pop(sandbox_id, None)
        if timer is not None:
            timer.cancel()
        try:
            self._sandboxes[sandbox_id] = self._host_class(
                sandbox_id,
                spec,
                settings,
                on_exit=lambda: self._release(sandbox_id),
            )
            self._spawn(self._sandboxes[sandbox_id].boot())
        except BaseException:
            self._release(sandbox_id)
            raise
        return {"ok": True}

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
    start_exec = _hosted("start_exec")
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

    async def remove(self, sandbox_id: str) -> None:
        """Delete the sandbox and leave at once (the per-actor ``ray.kill``)."""
        host = self._sandboxes.get(sandbox_id)
        if host is not None:
            await host._shutdown()
        self._release(sandbox_id)

    async def sandbox_ids(self) -> list:
        """The sandboxes hosted here.

        Like every entry point, the first call sets up this process (see
        ``_use_executor``): ``prestart`` calls this to start a host.
        """
        self._use_executor()
        return list(self._sandboxes)
