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
it when the sandbox goes.

The resolver (``RayActorHandleResolver`` with ``host_mode="node"``) picks
the host on the node Ray chose and hands the API
layers a proxy with the ``SandboxHost`` method surface, so they don't change.
"""

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Coroutine, Dict, Optional, Set

from ray.experimental.sandbox.http.host import HostSettings, SandboxHost, SandboxSpec
from ray.util.annotations import DeveloperAPI

logger = logging.getLogger(__name__)

# Threads for the blocking parts of every hosted sandbox (image pulls,
# `runsc run` until running, `runsc exec`), shared by the whole node.
_EXECUTOR_THREADS = 512
# A facade that dies or times out before confirming a reservation never
# starts a sandbox. Return the unclaimed capacity even if no caller retries.
_CLAIM_SECONDS = 10.0
# A slab with no sandboxes left is released after this long, so a burst that
# follows a burst of terminates finds it still reserved.
_SLAB_IDLE_SECONDS = 60.0
# How long a host waits for a new slab's placement before calling itself
# full. Room on its own node places it at once; a slab still pending after
# this would only wait for a node to free up or join (and show the
# autoscaler demand nobody has), so it is released instead.
_SLAB_PLACEMENT_SECONDS = 1.0
# After a failed growth the host answers "full" at once for this long (or
# until a sandbox leaves), so a burst on a full cluster doesn't wait out a
# placement per admit.
_FULL_SECONDS = 1.0
_EPSILON = 1e-9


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
        if sandbox_id in self.sandboxes:
            return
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
        node_resources: This node's total resources, such as ``{"CPU": 32}``.
            These cap growth. Only a placed group grants capacity.
    """

    def __init__(
        self,
        host_class: type = SandboxHost,
        slab: Optional[Dict[str, float]] = None,
        node_resources: Optional[Dict[str, float]] = None,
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
        self._waiting: list = []
        self._full_until = 0.0
        self._node_total = dict(node_resources or {})
        # Boots run as tasks nobody awaits; the loop keeps only weak
        # references to tasks.
        self._background: Set[asyncio.Task] = set()

    async def configure(
        self,
        slab: Optional[Dict[str, float]],
        node_resources: Optional[Dict[str, float]] = None,
    ) -> None:
        """Take the settings of the facade that calls this host.

        A host is detached and found by name, so it outlives the deployment
        that started it; each resolver sends its own settings on first use
        (see ``RayActorHandleResolver``). Slabs stay; later reservations
        follow these settings.

        Args:
            slab: As in the constructor.
            node_resources: As in the constructor.
        """
        self._slab_shape = dict(slab or {})
        if node_resources:
            self._node_total = dict(node_resources)

    def _spawn(self, coro: Coroutine[Any, Any, Any]) -> None:
        task = asyncio.ensure_future(coro)
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    def _use_executor(self) -> None:
        # asyncio.to_thread uses the loop's default executor, sized for a
        # handful of blocking calls; this process makes them for every
        # sandbox on the node.
        if not self._executor_set:
            asyncio.get_running_loop().set_default_executor(
                ThreadPoolExecutor(max_workers=_EXECUTOR_THREADS)
            )
            self._executor_set = True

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
    ) -> bool:
        """Hold resources without booting until the facade confirms with add."""
        if self._has_ticket(sandbox_id, ticket):
            return True
        if bundle:
            group = await self._reserve_here(bundle, timeout)
            if group is None:
                return False
            # Racing requests can have acquired separate groups while waiting.
            if sandbox_id in self._tickets:
                await self._remove_group(group, "a repeated reservation")
                return self._has_ticket(sandbox_id, ticket)
            self._reservations[sandbox_id] = group
        self._hold(sandbox_id, ticket)
        return True

    async def _reserve_here(self, shape: Dict[str, float], timeout: float) -> Any:
        """Reserve on this node. Ray removes the group when its owning actor dies."""
        from ray.util.placement_group import placement_group, placement_group_table

        node_id = self._local_node()
        group = await asyncio.to_thread(
            placement_group,
            [shape],
            strategy="STRICT_PACK",
            _soft_target_node_id=node_id,
        )
        keep = False
        try:
            if await asyncio.to_thread(group.wait, timeout):
                table = await asyncio.to_thread(placement_group_table, group)
                keep = table["bundles_to_node_id"].get(0) == node_id
            return group if keep else None
        finally:
            if not keep:
                await self._remove_group(group, "a misplaced or timed-out reservation")

    async def abort(self, sandbox_id: str, ticket: str) -> None:
        """Cancel only the caller's reservation, including a late add."""
        if self._tickets.get(sandbox_id) == ticket:
            await self.remove(sandbox_id)

    async def add(
        self,
        sandbox_id: str,
        spec: SandboxSpec,
        settings: HostSettings,
        ticket: str,
    ) -> Dict[str, Any]:
        """Register a sandbox and start booting it. Idempotent."""
        if not self._has_ticket(sandbox_id, ticket):
            raise asyncio.TimeoutError("sandbox reservation expired")
        if sandbox_id in self._sandboxes:
            return {"ok": True}
        self._pending.pop(sandbox_id).cancel()
        try:
            self._use_executor()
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
        self, sandbox_id: str, ticket: str, demand: Dict[str, float]
    ) -> Dict[str, Any]:
        """Hold a share of a placed group until add confirms the create.

        A timeout can race the reply. A probe never starts a sandbox, so
        another host can be tried safely. An unconfirmed share expires.
        """
        self._use_executor()
        if self._has_ticket(sandbox_id, ticket):
            return {"ok": True}
        slab = self._fitting_slab(demand)
        loop = asyncio.get_running_loop()
        if slab is None and loop.time() < self._full_until:
            return self._full()
        if slab is None:
            self._waiting.append(demand)
            try:
                async with self._grow_lock:
                    slab = self._fitting_slab(demand)
                    if slab is None and loop.time() >= self._full_until:
                        slab = await self._grow(demand)
                        if slab is None:
                            self._full_until = loop.time() + _FULL_SECONDS
            finally:
                self._waiting.remove(demand)
        # The same request may have won the race while this one waited.
        if self._has_ticket(sandbox_id, ticket):
            return {"ok": True}
        if slab is None:
            return self._full()
        slab.take(sandbox_id, demand)
        self._slab_of[sandbox_id] = slab
        self._hold(sandbox_id, ticket)
        return {"ok": True}

    def _full(self) -> Dict[str, Any]:
        return {"error_code": "full", "message": "no sandbox capacity on this node"}

    def _fitting_slab(self, demand: Dict[str, float]) -> Optional[_Slab]:
        for slab in self._slabs:
            if slab.fits(demand):
                return slab
        return None

    async def _grow(self, demand: Dict[str, float]) -> Optional[_Slab]:
        """Reserve slabs for every waiting admit; the one that fits ``demand``.

        The slabs for all the admits waiting right now are reserved at once,
        so a burst on a node waits for one round of reservations rather
        than one per slab. None when the node has no room.
        """
        need = {k: 0.0 for k in demand}
        for waiting in self._waiting:
            for k in need:
                need[k] += waiting.get(k, 0.0)
        # Never reserve past what the node has free: slabs that don't fit go
        # to other nodes (or pend), and capacity reserved but unused here is
        # capacity other hosts can't use.
        if self._node_total:
            # The host's own count, which costs the GCS nothing: listing
            # every node's resources from each host doesn't scale.
            free: Optional[Dict[str, float]] = {
                k: v - self._held(k) for k, v in self._node_total.items()
            }
        else:
            free = await asyncio.to_thread(self._node_free)
        shapes = []
        while True:
            shape = {}
            for k, v in demand.items():
                want = max(v, self._slab_shape.get(k, 0.0))
                if free is not None:
                    # Ray leaves a resource with nothing left out of a node's
                    # available ones, so a missing one has none free.
                    want = min(want, free.get(k, 0.0))
                shape[k] = want
            if any(shape[k] + _EPSILON < demand[k] for k in demand):
                break  # no room left for even this sandbox
            shapes.append(shape)
            for k in demand:
                need[k] -= shape[k]
                if free is not None:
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
        except Exception:
            return None

    async def _grow_one(self, shape: Dict[str, float]) -> Optional[_Slab]:
        """Reserve a slab on this node before accounting it as usable."""
        group = await self._reserve_slab(shape)
        return self._add_slab(group, shape) if group is not None else None

    async def _reserve_slab(self, shape: Dict[str, float]) -> Any:
        """A placed group of ``shape`` on this node, or None.

        This node is only the group's soft target: Ray puts a group that
        doesn't fit here on another node, or leaves it pending. Either is
        removed.
        """
        from ray.util.placement_group import placement_group, placement_group_table

        node_id = self._local_node()
        group = await asyncio.to_thread(
            placement_group,
            [shape],
            strategy="STRICT_PACK",
            _soft_target_node_id=node_id,
        )
        keep = False
        try:
            # Resolved by the core worker when the GCS reports the group
            # placed, so no thread waits with it.
            await asyncio.wait_for(group.ready(), _SLAB_PLACEMENT_SECONDS)
            table = await asyncio.to_thread(placement_group_table, group)
            keep = table["bundles_to_node_id"].get(0) == node_id
        except asyncio.TimeoutError:
            pass
        finally:
            if not keep:
                await self._remove_group(group, "a misplaced or timed-out slab")
        return group if keep else None

    def _add_slab(self, reservation: Any, shape: Dict[str, float]) -> _Slab:
        slab = _Slab(reservation, shape)
        self._slabs.append(slab)
        # Idle from the start, not only once a sandbox leaves: a slab no
        # admit ends up taking (a repeated admit whose sandbox was already
        # added, say) would stay reserved for good. A take cancels this.
        slab.idle_timer = asyncio.get_running_loop().call_later(
            _SLAB_IDLE_SECONDS, self._drop_slab, slab
        )
        return slab

    def _release_slab_share(self, sandbox_id: str) -> None:
        slab = self._slab_of.pop(sandbox_id, None)
        if slab is None:
            return
        slab.give_back(sandbox_id)
        self._full_until = 0.0  # room again
        if not slab.sandboxes and slab.idle_timer is None:
            slab.idle_timer = asyncio.get_running_loop().call_later(
                _SLAB_IDLE_SECONDS, self._drop_slab, slab
            )

    def _held(self, k: str) -> float:
        """How much of resource ``k`` this host's slabs hold."""
        return sum(s.capacity.get(k, 0.0) for s in self._slabs)

    def _drop_slab(self, slab: _Slab) -> None:
        slab.idle_timer = None
        if slab.sandboxes or slab not in self._slabs:
            return
        self._slabs.remove(slab)
        self._spawn(self._remove_group(slab.reservation, "a sandbox slab"))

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
        """The sandboxes hosted here."""
        self._use_executor()
        return list(self._sandboxes)
