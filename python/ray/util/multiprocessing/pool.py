import collections
import concurrent.futures
import gc
import itertools
import logging
import math
import os
import queue
import sys
import threading
import time
import weakref
from dataclasses import dataclass
from enum import Enum, auto
from multiprocessing import TimeoutError
from types import TracebackType
from typing import (
    Any,
    Callable,
    Dict,
    Hashable,
    Iterable,
    Iterator,
    List,
    Literal,
    Optional,
    Tuple,
    Type,
    Union,
)

import ray
from ray._common.usage import usage_lib
from ray.util import log_once
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy

try:
    from joblib.parallel import BatchedCalls, parallel_backend
except ImportError:
    BatchedCalls = None
    parallel_backend = None

try:
    from joblib._parallel_backends import SafeFunction
except ImportError:
    SafeFunction = None


logger = logging.getLogger(__name__)

RAY_ADDRESS_ENV = "RAY_ADDRESS"


def _put_in_dict_registry(
    obj: Any, registry_hashable: Dict[Hashable, ray.ObjectRef]
) -> ray.ObjectRef:
    if obj not in registry_hashable:
        ret = ray.put(obj)
        registry_hashable[obj] = ret
    else:
        ret = registry_hashable[obj]
    return ret


def _put_in_list_registry(
    obj: Any, registry: List[Tuple[Any, ray.ObjectRef]]
) -> ray.ObjectRef:
    try:
        ret = next((ref for o, ref in registry if o is obj))
    except StopIteration:
        ret = ray.put(obj)
        registry.append((obj, ret))
    return ret


def ray_put_if_needed(
    obj: Any,
    registry: Optional[List[Tuple[Any, ray.ObjectRef]]] = None,
    registry_hashable: Optional[Dict[Hashable, ray.ObjectRef]] = None,
) -> ray.ObjectRef:
    """ray.put obj in object store if it's not an ObjRef and bigger than 100 bytes,
    with support for list and dict registries"""
    if isinstance(obj, ray.ObjectRef) or sys.getsizeof(obj) < 100:
        return obj
    ret = obj
    if registry_hashable is not None:
        try:
            ret = _put_in_dict_registry(obj, registry_hashable)
        except TypeError:
            if registry is not None:
                ret = _put_in_list_registry(obj, registry)
    elif registry is not None:
        ret = _put_in_list_registry(obj, registry)
    return ret


def ray_get_if_needed(obj: Any) -> Any:
    """If obj is an ObjectRef, do ray.get, otherwise return obj"""
    if isinstance(obj, ray.ObjectRef):
        return ray.get(obj)
    return obj


if BatchedCalls is not None:

    class RayBatchedCalls(BatchedCalls):
        """Joblib's BatchedCalls with basic Ray object store management

        This functionality is provided through the put_items_in_object_store,
        which uses external registries (list and dict) containing objects
        and their ObjectRefs."""

        def put_items_in_object_store(
            self,
            registry: Optional[List[Tuple[Any, ray.ObjectRef]]] = None,
            registry_hashable: Optional[Dict[Hashable, ray.ObjectRef]] = None,
        ) -> None:
            """Puts all applicable (kw)args in self.items in object store

            Takes two registries - list for unhashable objects and dict
            for hashable objects. The registries are a part of a Pool object.
            The method iterates through all entries in items list (usually,
            there will be only one, but the number depends on joblib Parallel
            settings) and puts all of the args and kwargs into the object
            store, updating the registries.
            If an arg or kwarg is already in a registry, it will not be
            put again, and instead, the cached object ref will be used."""
            new_items = []
            for func, args, kwargs in self.items:
                args = [
                    ray_put_if_needed(arg, registry, registry_hashable) for arg in args
                ]
                kwargs = {
                    k: ray_put_if_needed(v, registry, registry_hashable)
                    for k, v in kwargs.items()
                }
                new_items.append((func, args, kwargs))
            self.items = new_items

        def __call__(self) -> List[Any]:
            # Exactly the same as in BatchedCalls, with the
            # difference being that it gets args and kwargs from
            # object store (which have been put in there by
            # put_items_in_object_store)

            # Set the default nested backend to self._backend but do
            # not set the change the default number of processes to -1
            with parallel_backend(self._backend, n_jobs=self._n_jobs):
                return [
                    func(
                        *[ray_get_if_needed(arg) for arg in args],
                        **{k: ray_get_if_needed(v) for k, v in kwargs.items()},
                    )
                    for func, args, kwargs in self.items
                ]

        def __reduce__(self) -> Tuple[Callable, tuple]:
            # Exactly the same as in BatchedCalls, with the
            # difference being that it returns RayBatchedCalls
            # instead
            if self._reducer_callback is not None:
                self._reducer_callback()
            # no need pickle the callback.
            return (
                RayBatchedCalls,
                (self.items, (self._backend, self._n_jobs), None, self._pickle_cache),
            )

else:
    RayBatchedCalls = None


# Helper function to divide a by b and round the result up.
def div_round_up(a: int, b: int) -> int:
    return -(-a // b)


class PoolTaskError(Exception):
    def __init__(self, underlying: BaseException) -> None:
        self.underlying = underlying


class _ActorSlotState(Enum):
    """Four logical states per actor slot, shared by fixed and adjustable pools.

    EMPTY -> STARTING: request an actor to meet demand or maintain min_size.
    STARTING -> ACTIVE: the readiness ping succeeds. Only ACTIVE accepts work.
    STARTING -> DRAINING: the scheduler cancels an unneeded actor request.
    ACTIVE -> DRAINING: retire an idle actor on timeout above min_size,
        after maxtasksperchild batches, or during close().
    DRAINING -> EMPTY: Ray confirms exit. Confirmed death releases a slot
        directly from any occupied state.

    EMPTY is implicit. All tracked slots count toward max_size until released.
    """

    EMPTY = auto()
    STARTING = auto()
    ACTIVE = auto()
    DRAINING = auto()


@dataclass(eq=False)
class _ActorSlot:
    # Identity is the generation. Every replacement gets a new object.
    actor: Any
    state: _ActorSlotState = _ActorSlotState.STARTING
    outstanding: int = 0
    tasks_submitted: int = 0
    idle_since: float = 0
    startup_failures: int = 0
    retry_ping_at: Optional[float] = None


_Results = Union[queue.SimpleQueue, "_BatchResults"]


@dataclass
class _Work:
    """Track the undispatched batches of one submission.

    Queued batches have no assigned actor. Dispatch consumes a batch even if
    submission fails. The pool never requeues it, since replay could repeat
    side effects. Ray handles any configured actor task retries.
    """

    func: ray.ObjectRef
    chunks: Iterator
    remaining: int
    results: _Results
    index: int = 0

    def take(self) -> Tuple[int, Any]:
        index = self.index
        batch = next(self.chunks)
        self.index += 1
        self.remaining -= 1
        return index, batch


_STARTUP_BACKOFF = (0.1, 0.5)
_WITHDRAWAL_GRACE_S = 0.1
_Control = Literal["ready", "exit"]
_Watch = Union[
    Tuple[_Control, _ActorSlot],
    Tuple[Literal["batch"], _ActorSlot, _Results, int],
]
_Event = Union[
    Tuple[Literal["close"]],
    Tuple[Literal["work"], _Work],
    Tuple[_Control, _ActorSlot, concurrent.futures.Future],
    Tuple[Literal["batch"], _ActorSlot, _Results, int, concurrent.futures.Future],
]


class _Scheduler(threading.Thread):
    """Own all slot transitions and dispatch one batch per execution slot.

    Producers and Ray callbacks enqueue events. Only this thread changes the
    backlog or actors. A successful submission moves a batch from the backlog
    to the in-flight count until its result or error arrives.

    Closing removes the capacity floor but still permits new actors for queued
    batches. The scheduler exits when no batches or actors remain. Termination
    or a scheduler failure aborts unfinished work instead.
    """

    def __init__(
        self,
        create_actor: Callable,
        floor: int,
        ceiling: int,
        timeout: float,
        limit: Optional[int],
        concurrency: int = 1,
        wait_for_startup: bool = False,
    ) -> None:
        super().__init__(daemon=True, name="pool-scheduler")
        self.create_actor = create_actor
        self.floor = floor
        self.ceiling = ceiling
        self.timeout = timeout
        self.limit = limit
        self.concurrency = concurrency
        self.events = queue.SimpleQueue()
        self.live_results = weakref.WeakSet()
        self.admission = threading.Lock()
        self.inflight = 0
        self.pending = collections.deque()
        self.backlog = 0
        self.slots = {}  # Preserve insertion order for initially ready actors.
        self.wait_for_startup = wait_for_startup
        # Track missing capacity independently of actor generations. A healthy
        # sibling must not reset a repeatedly failing replacement's budget.
        self.retries: List[Tuple[float, int]] = []
        self.exhausted: List[BaseException] = []
        self.replacements = 0
        self.withdrawals = collections.deque()
        self.readers = concurrent.futures.ThreadPoolExecutor(
            thread_name_prefix="pool-result"
        )
        self.closing = False
        self.stop = threading.Event()
        self.started = concurrent.futures.Future()
        self.error = None
        self.snapshot = []

    def watch(self, ref: ray.ObjectRef, event: _Watch) -> None:
        inbox = weakref.ref(self.events)

        def completed(future: concurrent.futures.Future) -> None:
            events = inbox()
            if events is not None:
                events.put((*event, future))

        if type(ref) is not ray.ObjectRef:
            # Ray Client owns its own completion protocol and cannot use
            # the local core worker.
            ref.future().add_done_callback(completed)
            return

        # ObjectRef.future() deserializes on Ray's I/O thread. A user
        # deserializer calling ray.get() there blocks its own response.
        # Even control replies need the same deserialization lock.
        readers = self.readers

        def fetch(error: Optional[BaseException]) -> None:
            if error is None:
                try:
                    readers.submit(ray.get, ref).add_done_callback(completed)
                    return
                except RuntimeError as exc:
                    error = exc
            failed = concurrent.futures.Future()
            failed.set_exception(error)
            completed(failed)

        ref._on_ready(fetch)

    def create(self, failures: int = 0) -> None:
        slot = _ActorSlot(self.create_actor(), startup_failures=failures)
        self.slots[slot] = None
        self.watch(slot.actor.ping.remote(), ("ready", slot))

    def retire(self, slot: _ActorSlot) -> None:
        pending = slot.state is _ActorSlotState.STARTING
        slot.state = _ActorSlotState.DRAINING
        self.watch(slot.actor.__ray_terminate__.remote(), ("exit", slot))
        if pending:
            ray.kill(slot.actor)

    def _startup_failed(self, slot: _ActorSlot, error: BaseException) -> None:
        constructing = self.wait_for_startup and not self.started.done()
        dead = isinstance(error, ray.exceptions.ActorDiedError)
        if dead:
            del self.slots[slot]
            if error.actor_init_failed or constructing:
                raise error
        elif not isinstance(error, ray.exceptions.ActorUnavailableError):
            raise error

        failures = slot.startup_failures + 1
        if failures > len(_STARTUP_BACKOFF):
            if constructing:
                # The constructor can't return a partially started fixed pool.
                raise error
            self.exhausted.append(error)
            if not dead:
                self.retire(slot)
            return
        deadline = time.monotonic() + _STARTUP_BACKOFF[failures - 1]
        if dead:
            self.retries.append((deadline, failures))
        else:
            # Unavailability doesn't prove death. Only retry the read-only ping.
            slot.startup_failures = failures
            slot.retry_ping_at = deadline

    def handle(self, event: _Event) -> None:
        kind, *args = event
        if kind == "close":
            self.closing = True
            return
        if kind == "work":
            (work,) = args
            if not self.backlog and not self.inflight:
                self.exhausted.clear()
            self.pending.append(work)
            self.backlog += work.remaining
            return
        slot, *meta, future = args
        error = future.exception()
        if kind == "batch":
            self.inflight -= 1
            results, index = meta
            batch = (
                [_TaskResult.failure(error)] if error is not None else future.result()
            )
            # Named actors created by older Pool versions return raw values.
            for i, item in enumerate(batch):
                if isinstance(item, PoolTaskError):
                    batch[i] = _TaskResult.failure(item.underlying)
                elif isinstance(item, Exception):
                    batch[i] = _TaskResult.failure(item)
                elif not isinstance(item, _TaskResult):
                    batch[i] = _TaskResult.success(item)
            results.put((index, batch))
        if slot not in self.slots:
            return
        if kind == "ready" and slot.state is _ActorSlotState.STARTING and error:
            self._startup_failed(slot, error)
            return
        if isinstance(error, ray.exceptions.ActorDiedError):
            if slot.state is _ActorSlotState.ACTIVE:
                self.replacements += 1
            del self.slots[slot]
            return
        if kind == "exit":
            if error:
                raise error
            del self.slots[slot]
            return
        if slot.state is _ActorSlotState.DRAINING:
            return
        if kind == "ready":
            slot.state = _ActorSlotState.ACTIVE
        else:
            slot.outstanding -= 1
        if not slot.outstanding:
            slot.idle_since = time.monotonic()
            if slot.tasks_submitted == self.limit:
                self.replacements += 1
                self.retire(slot)

    def dispatch(self, slot: _ActorSlot) -> None:
        work = self.pending.popleft()
        index, batch = work.take()
        self.backlog -= 1
        if work.remaining:
            self.pending.append(work)
        try:
            ref = slot.actor.run_batch.remote(work.func, batch)
        except Exception as exc:
            work.results.put((index, [_TaskResult.failure(exc)]))
            return
        self.inflight += 1
        slot.outstanding += 1
        slot.tasks_submitted += 1
        self.watch(ref, ("batch", slot, work.results, index))

    def _resize(self, active: List[_ActorSlot], floor: int) -> Optional[float]:
        busy = sum(s.outstanding > 0 for s in active)
        target = max(floor, min(self.ceiling, self.backlog + busy))
        needed = max(0, target - len(active))
        starting = [s for s in self.slots if s.state is _ActorSlotState.STARTING]
        now = time.monotonic()
        deadlines = []
        # imap refills from the caller after a result arrives. Don't cancel
        # a slow startup or forget its failures during that short gap.
        surplus = max(
            0, len(starting) + len(self.retries) + len(self.exhausted) - needed
        )
        if busy and not self.closing:
            while len(self.withdrawals) > surplus:
                self.withdrawals.pop()
            while len(self.withdrawals) < surplus:
                self.withdrawals.append(now + _WITHDRAWAL_GRACE_S)
            while self.withdrawals and self.withdrawals[0] <= now:
                self.withdrawals.popleft()
            if self.withdrawals:
                deadlines.append(self.withdrawals[0])
        else:
            self.withdrawals.clear()
        retain = needed + len(self.withdrawals)
        for slot in starting[retain:]:
            self.retire(slot)

        # A healthy actor can retire as demand falls. Its replacement must
        # not inherit a sibling's failed startup attempts.
        missing = max(0, needed - len(starting))
        self.replacements = min(self.replacements, needed)
        fresh = min(missing, self.replacements)
        keep = missing - fresh
        reserve = max(0, retain - len(starting) - fresh)
        del self.retries[reserve:]
        del self.exhausted[reserve - len(self.retries) :]
        retry_count = min(keep, len(self.retries))
        exhausted = min(keep - retry_count, len(self.exhausted))
        missing -= retry_count + exhausted
        if target and exhausted == target:
            raise self.exhausted[-1]

        for slot in starting[:needed]:
            if slot.retry_ping_at is None:
                continue
            if slot.retry_ping_at > now:
                deadlines.append(slot.retry_ping_at)
            else:
                slot.retry_ping_at = None
                self.watch(slot.actor.ping.remote(), ("ready", slot))

        for _ in range(min(missing, self.ceiling - len(self.slots))):
            if self.stop.is_set():
                return None
            self.create()
            if self.replacements:
                self.replacements -= 1
        # A draining actor still occupies its slot. Its exit wakes this loop.
        if retry_count:
            pending = self.retries
            self.retries = []
            for deadline, failures in pending[:retry_count]:
                if len(self.slots) < self.ceiling and not self.stop.is_set():
                    if deadline <= now:
                        self.create(failures)
                        continue
                    deadlines.append(deadline)
                self.retries.append((deadline, failures))
            self.retries.extend(pending[retry_count:])
        return min(deadlines, default=None)

    def schedule(self) -> Optional[float]:
        active = [s for s in self.slots if s.state is _ActorSlotState.ACTIVE]
        if not self.started.done() and len(active) >= self.floor:
            self.started.set_result(None)
        while self.backlog and not self.stop.is_set():
            slot = min(
                (s for s in active if s.tasks_submitted != self.limit),
                key=lambda s: (s.outstanding, s.idle_since),
                default=None,
            )
            if slot is None or slot.outstanding >= self.concurrency:
                break
            self.dispatch(slot)

        floor = 0 if self.closing else self.floor
        deadline = self._resize(active, floor)
        if not self.backlog:
            idle = sorted(
                (s for s in active if not s.outstanding), key=lambda s: s.idle_since
            )
            for slot in idle[: max(0, len(active) - floor)]:
                expires = slot.idle_since + self.timeout
                if not self.closing and expires > time.monotonic():
                    deadline = expires if deadline is None else min(expires, deadline)
                    break
                self.retire(slot)
        if deadline is not None:
            return min(threading.TIMEOUT_MAX, max(0, deadline - time.monotonic()))
        return None

    def run(self) -> None:
        try:
            while not self.stop.is_set():
                timeout = self.schedule()
                self.snapshot = [(s.state, s.outstanding) for s in self.slots]
                if self.closing and not (self.slots or self.backlog or self.inflight):
                    return
                # Bound each burst so a stream of submissions cannot starve dispatch.
                for i in range(self.ceiling):
                    try:
                        # SimpleQueue.get(timeout=0) can block on Python 3.10.
                        event = (
                            self.events.get_nowait()
                            if i or timeout == 0
                            else self.events.get(timeout=timeout)
                        )
                    except queue.Empty:
                        break
                    if event is None:
                        return
                    self.handle(event)
                    del event
        except BaseException as exc:
            self.error = exc
        finally:
            self.readers.shutdown(wait=False, cancel_futures=True)
            if self.error is not None or self.stop.is_set():
                exc = self.error or ray.exceptions.RayError("Pool terminated")
                if not self.started.done():
                    self.started.set_exception(exc)
                with self.admission:
                    for results in list(self.live_results):
                        results.put((None, exc))
                    # Late completions can only reach the discarded queue.
                    self.events = queue.SimpleQueue()
                try:
                    _kill_all_actors(s.actor for s in self.slots)
                except BaseException as failure:
                    self.error = failure
                self.pending.clear()
                self.slots.clear()
                self.snapshot = []


def _stop_scheduler(stop: threading.Event, inbox: weakref.ReferenceType) -> None:
    stop.set()
    events = inbox()
    if events is not None:
        events.put(None)


class _ActorSlotSet:
    """Own the scheduler on behalf of the pool and its pending results.

    Releasing the last owner stops the scheduler, even if an actor is still
    waiting for resources.
    """

    def __init__(
        self,
        create_actor: Callable,
        min_size: int,
        max_size: int,
        idle_timeout_s: float,
        maxtasksperchild: Optional[int] = None,
        wait_for_startup: bool = False,
        concurrency: int = 1,
    ) -> None:
        self.max_size = max_size
        self._min_size = min_size
        self._idle_timeout_s = idle_timeout_s
        self.scheduler = _Scheduler(
            create_actor,
            min_size,
            max_size,
            idle_timeout_s,
            maxtasksperchild,
            concurrency,
            wait_for_startup=wait_for_startup,
        )
        s = self.scheduler
        self._stop = weakref.finalize(
            self, _stop_scheduler, s.stop, weakref.ref(s.events)
        )
        s.start()
        if wait_for_startup:
            try:
                s.started.result()
            except BaseException:
                self.terminate()
                raise

    def submit(self, work: _Work) -> None:
        s = self.scheduler
        with s.admission:
            if s.error or s.stop.is_set():
                raise RuntimeError("Pool unavailable") from s.error
            s.live_results.add(work.results)
            s.events.put(("work", work))

    def snapshot(self) -> List[Tuple[_ActorSlotState, int]]:
        snapshot = self.scheduler.snapshot
        return snapshot + [(_ActorSlotState.EMPTY, 0)] * (self.max_size - len(snapshot))

    def close(self) -> None:
        self.scheduler.events.put(("close",))

    def terminate(self) -> None:
        self._stop()
        # Joblib may shut Ray down immediately on return.
        self.scheduler.join()

    def join(self) -> None:
        self.scheduler.join()
        if self.scheduler.error:
            raise RuntimeError("Pool failed") from self.scheduler.error


def _kill_all_actors(actors: Iterable[Any]) -> None:
    """Attempt every kill before reporting the first failure."""
    first_error = None
    for actor in actors:
        try:
            ray.kill(actor)
        except BaseException as error:
            if first_error is None:
                first_error = error
    if first_error is not None:
        raise first_error


@dataclass(frozen=True)
class _TaskResult:
    """Result envelope that distinguishes returned exceptions from failures."""

    value: Any = None
    error: Optional[BaseException] = None

    @classmethod
    def success(cls, value: Any) -> "_TaskResult":
        return cls(value=value)

    @classmethod
    def failure(cls, error: BaseException) -> "_TaskResult":
        return cls(error=error)


_Completion = Union[Tuple[int, List[_TaskResult]], Tuple[None, Optional[BaseException]]]


class _BatchResults:
    """Collect one asynchronous operation's indexed batches in input order.

    The first observed failure triggers the error callback. Once all batches
    finish, get() reports the first error in input order. A shutdown error
    ends collection without waiting for undispatched batches.
    """

    def __init__(
        self,
        handle: "AsyncResult",
        count: int,
        callback: Optional[Callable],
        error_callback: Optional[Callable],
        single: bool,
    ) -> None:
        self.handle = weakref.ref(handle)
        self.remaining = count
        self.callback = callback
        self.error_callback = error_callback
        self.single = single
        self.batches = {}
        self.error_index = count
        self.error = None
        self.value = None
        self.done = threading.Event()
        self.callback_done: Optional[threading.Event] = None
        self._readers = handle._owner.scheduler.readers

    def _notify(self, callback: Optional[Callable], arg: Any) -> None:
        if callback is None:
            return
        finished = self.callback_done = threading.Event()

        def invoke() -> None:
            try:
                callback(arg)
            except BaseException:
                logger.exception("Pool callback raised")
            finally:
                finished.set()

        # Joblib callbacks can submit more work or terminate the pool.
        try:
            threading.Thread(target=invoke, daemon=True).start()
        except RuntimeError:
            # Joblib waits for this notification. Reuse an existing worker
            # if the OS won't create another thread.
            try:
                self._readers.submit(invoke).add_done_callback(lambda _: finished.set())
            except RuntimeError:
                finished.set()
                logger.exception("Could not schedule Pool callback")

    def put(self, completion: _Completion) -> None:
        if self.done.is_set():
            return
        index, batch = completion
        if index is None:
            # Abort without materializing a failure for every undispatched batch.
            self.remaining = 0
            failure = batch
        else:
            self.remaining -= 1
            failure = next((r.error for r in batch if r.error is not None), None)
            if self.error is None and failure is None:
                self.batches[index] = [r.value for r in batch]
        if failure is not None:
            if self.error is None:
                self._notify(self.error_callback, failure)
                self.batches.clear()
            # The callback sees the first completion, get() follows input order.
            if self.error is None or (index is not None and index < self.error_index):
                self.error, self.error_index = failure, index
        if self.remaining:
            return
        if self.error is None:
            self.value = (
                self.batches[0][0]
                if self.single
                else [v for i in range(len(self.batches)) for v in self.batches[i]]
            )
            self.batches.clear()
            if self.callback is not None:
                self._notify(self.callback, self.result())
        self.callback = self.error_callback = self._readers = None
        handle = self.handle()
        if handle is not None:
            handle._owner = None
        self.done.set()

    def result(self) -> Any:
        """Give each map consumer its own outer list, preserving item identity."""
        return self.value if self.single else self.value.copy()


class AsyncResult:
    """A live handle keeps the pool running until its accepted work finishes."""

    def __init__(
        self,
        owner: _ActorSlotSet,
        count: int,
        callback: Optional[Callable],
        error_callback: Optional[Callable],
        single: bool = False,
    ) -> None:
        self._owner = owner
        self._results = _BatchResults(self, count, callback, error_callback, single)
        if not count:
            self._results.put((None, None))

    def wait(self, timeout: Optional[float] = None) -> None:
        """Wait for completion or until the timeout in seconds expires."""
        start = time.monotonic()
        if self._results.done.wait(timeout) and self._results.callback_done:
            if timeout is not None:
                timeout = max(0, timeout - (time.monotonic() - start))
            self._results.callback_done.wait(timeout)

    def get(self, timeout: Optional[float] = None) -> Any:
        """Return the result or raise the task error or TimeoutError."""
        self.wait(timeout)
        if not self.ready():
            raise TimeoutError
        if self._results.error is not None:
            raise self._results.error
        return self._results.result()

    def ready(self) -> bool:
        """Return whether the result is available."""
        return self._results.done.is_set() and (
            not self._results.callback_done or self._results.callback_done.is_set()
        )

    def successful(self) -> bool:
        """Return whether the completed operation succeeded."""
        if not self.ready():
            raise ValueError(f"{self!r} not ready")
        return self._results.error is None


def _snapshot_batch(batch: List[tuple]) -> Union[List[tuple], ray.ObjectRef]:
    # The pool owns the batch, but callers may still mutate its contents.
    scalars = (int, float, bool, str, bytes, type(None))
    for args, kwargs in batch:
        if kwargs is not None or (args is not None and type(args) is not tuple):
            return ray.put(batch)
        if any(type(x) not in scalars for x in args or ()):
            return ray.put(batch)
    return batch


class IMapIterator:
    """Prefetch at most one chunk per slot, including out-of-order results."""

    def __init__(
        self,
        pool: "Pool",
        func: Callable,
        iterable: Iterable,
        chunksize: Optional[int],
        ordered: bool,
    ) -> None:
        self._pool = pool
        self._iterator = iter(iterable)
        self._input_error: Optional[Exception] = None
        if chunksize is None:
            try:
                chunksize = pool._calculate_chunksize(iterable)
            except (TypeError, AttributeError):
                chunksize = 1
        if not isinstance(chunksize, int) or chunksize < 1:
            raise ValueError("chunksize must be positive")
        self._chunksize = chunksize
        self._ordered = ordered
        self._events = queue.SimpleQueue()
        self._buffer = {}
        self._ready = collections.deque()
        self._submitted = self._consumed = 0
        self._func = ray.put(func)
        for _ in range(pool._pool_size):
            if not self._submit_next_chunk():
                break
        if not self._submitted and self._input_error is not None:
            raise self._input_error

    def _submit_next_chunk(self) -> bool:
        if self._iterator is None or self._pool._closed:
            return False
        chunk = []
        try:
            for item in itertools.islice(self._iterator, self._chunksize):
                chunk.append(((item,), None))
        except Exception as error:
            # Preserve the partial chunk and deliver accepted results before
            # raising the producer error, even when refilling during next().
            self._input_error = error
        if len(chunk) < self._chunksize:
            self._iterator = None
        if not chunk:
            return False
        try:
            self._pool._enqueue(
                _Work(
                    self._func,
                    iter([_snapshot_batch(chunk)]),
                    1,
                    self._events,
                    self._submitted,
                )
            )
        except Exception as error:
            self._iterator = None
            if self._input_error is not None:
                error.__cause__ = self._input_error
            self._input_error = error
            return False
        self._submitted += 1
        return True

    def __iter__(self) -> "IMapIterator":
        return self

    def __next__(self) -> Any:
        return self.next()

    def next(self, timeout: Optional[float] = None) -> Any:
        if self._ready:
            return self._ready.popleft()
        if self._consumed == self._submitted:
            if self._input_error is not None:
                error, self._input_error = self._input_error, None
                raise error
            raise StopIteration
        deadline = None if timeout is None else time.monotonic() + timeout
        while self._consumed not in self._buffer:
            try:
                index, batch = (
                    self._events.get_nowait()
                    if timeout == 0
                    else self._events.get(timeout=timeout)
                )
            except queue.Empty:
                raise TimeoutError from None
            if index is None:
                self._consumed = self._submitted
                self._buffer.clear()
                self._input_error = None
                raise batch
            self._buffer[index if self._ordered else self._consumed] = batch
            if deadline is not None:
                timeout = max(0, deadline - time.monotonic())
        batch = self._buffer.pop(self._consumed)
        self._consumed += 1
        self._submit_next_chunk()
        self._ready.extend(
            PoolTaskError(r.error) if r.error is not None else r.value for r in batch
        )
        return self._ready.popleft()


@ray.remote(num_cpus=0)
class PoolActor:
    """Actor used to process tasks submitted to a Pool."""

    def __init__(
        self,
        initializer: Optional[Callable] = None,
        initargs: Optional[Iterable] = None,
    ) -> None:
        if initializer:
            initargs = initargs or ()
            initializer(*initargs)

    def ping(self) -> None:
        # Used to wait for this actor to be initialized.
        pass

    def run_batch(self, func: Callable, batch: List[tuple]) -> List[_TaskResult]:
        results = []
        for args, kwargs in batch:
            args = args or ()
            kwargs = kwargs or {}
            try:
                results.append(_TaskResult.success(func(*args, **kwargs)))
            except Exception as e:
                results.append(_TaskResult.failure(e))
        return results


_LEGACY_ACTOR_OPTION_DEFAULTS = {
    "get_if_exists": False,
    "max_concurrency": 1,
    "max_restarts": 0,
    "max_task_retries": 0,
}


def _pool_actor_options(options: Dict[str, Any]) -> Dict[str, Any]:
    """Capture the caller's placement group before starting the scheduler thread."""
    strategy = options.get("scheduling_strategy")
    if isinstance(strategy, PlacementGroupSchedulingStrategy):
        group = strategy.placement_group
        index = strategy.placement_group_bundle_index
        capture = strategy.placement_group_capture_child_tasks
    elif strategy is None:
        group = options.get("placement_group", "default")
        index = options.get("placement_group_bundle_index", -1)
        capture = options.get("placement_group_capture_child_tasks")
    else:
        return options

    if group == "default":
        group = ray.util.get_current_placement_group()
    if group is None:
        return options
    if capture is None:
        capture = (
            ray.get_runtime_context().should_capture_child_tasks_in_placement_group
        )
    if not capture:
        return options
    if strategy is None and "placement_group" in options:
        return dict(
            options, placement_group=group, placement_group_capture_child_tasks=True
        )
    return dict(
        options,
        scheduling_strategy=PlacementGroupSchedulingStrategy(
            group, index, placement_group_capture_child_tasks=True
        ),
    )


def _validate_pool_size(name: str, value: Optional[int], minimum: int) -> None:
    if value is not None and (
        isinstance(value, bool) or not isinstance(value, int) or value < minimum
    ):
        raise ValueError(f"{name} must be an integer >= {minimum}")


# https://docs.python.org/3/library/multiprocessing.html#module-multiprocessing.pool
class Pool:
    """Run tasks in parallel on Ray actors.

    By default, construction waits for all actors to start. Set ``min_size``,
    ``max_size``, or ``idle_timeout_s`` to adjust capacity with demand. An
    adjustable pool accepts work before actors start. Both modes dispatch
    batches only to ready actors.

    An initializer exception fails the pool. If an actor dies during fixed
    pool construction, construction fails. For other startups, the scheduler
    retries confirmed deaths and temporary readiness failures twice. Waiting
    for resources doesn't count as a failure. Healthy actors can keep working
    at reduced capacity. If no actor can make progress after retries, the pool
    fails.

    Args:
        processes: Number of actors in a fixed pool or the default maximum for
            an adjustable pool. Defaults to the cluster CPU count.
        initializer: function to be run in each actor when it starts up.
        initargs: iterable of arguments to the initializer function.
        maxtasksperchild: maximum number of Pool task batches accepted by each
            actor process. After accepting this many tasks, the actor is retired.
            The pool reuses the slot after Ray confirms the actor has exited.
        context: Accepted for ``multiprocessing.Pool`` API compatibility but
            ignored; Ray controls process initialization. A warning is logged
            if a non-None value is supplied.
        ray_address: address of the Ray cluster to run on. If None, a new local
            Ray cluster will be started on this machine. Otherwise, this will
            be passed to `ray.init()` to connect to a running cluster. This may
            also be specified using the `RAY_ADDRESS` environment variable.
        ray_remote_args: arguments used to configure the Ray Actors making up
            the pool. Each actor requests zero CPUs by default. See
            :func:`ray.remote` for details. Non-default actor
            concurrency, restart, retry, and get-or-create options require
            a fixed pool.
        min_size: minimum number of actors retained. Defaults to ``processes``
            when no capacity options are supplied, otherwise ``0``. Adjustable
            capacity may temporarily fall below this floor during actor
            replacement. After repeated startup failures, the pool can stay
            below this limit until it becomes idle and receives new work.
        max_size: maximum number of actors. Defaults to ``processes`` when
            given, otherwise the current cluster CPU count.
        idle_timeout_s: seconds an actor above ``min_size`` may remain idle
            before it is retired. Must be finite and non-negative. Defaults
            to 60 seconds.
    """

    def __init__(
        self,
        processes: Optional[int] = None,
        initializer: Optional[Callable] = None,
        initargs: Optional[Iterable] = None,
        maxtasksperchild: Optional[int] = None,
        context: Any = None,
        ray_address: Optional[str] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        min_size: Optional[int] = None,
        max_size: Optional[int] = None,
        idle_timeout_s: Optional[float] = None,
    ) -> None:
        usage_lib.record_library_usage("util.multiprocessing.Pool")

        self._closed = False
        self._pool_lock = threading.Lock()
        if maxtasksperchild is not None and (
            isinstance(maxtasksperchild, bool)
            or not isinstance(maxtasksperchild, int)
            or maxtasksperchild <= 0
        ):
            raise ValueError("maxtasksperchild must be a positive integer or None")
        _validate_pool_size("min_size", min_size, 0)
        _validate_pool_size("max_size", max_size, 1)
        if idle_timeout_s is not None and (
            not isinstance(idle_timeout_s, (int, float))
            or not math.isfinite(idle_timeout_s)
            or idle_timeout_s < 0
        ):
            raise ValueError("idle_timeout_s must be finite and non-negative")
        self._registry: List[Tuple[Any, ray.ObjectRef]] = []
        self._registry_hashable: Dict[Hashable, ray.ObjectRef] = {}
        ray_remote_args = ray_remote_args or {}
        capacity_options_provided = any(
            option is not None for option in (min_size, max_size, idle_timeout_s)
        )
        fixed_only_actor_options = {
            option: ray_remote_args[option]
            for option, default in _LEGACY_ACTOR_OPTION_DEFAULTS.items()
            if option in ray_remote_args and ray_remote_args[option] != default
        }
        if capacity_options_provided and fixed_only_actor_options:
            option, value = next(iter(fixed_only_actor_options.items()))
            raise ValueError(
                f"Ray Pool capacity options require "
                f"{option}={_LEGACY_ACTOR_OPTION_DEFAULTS[option]}; got {value!r}"
            )

        if context and log_once("context_argument_warning"):
            logger.warning(
                "The 'context' argument is not supported using "
                "ray. Please refer to the documentation for how "
                "to control ray initialization."
            )

        ray_cpus = self._init_ray(processes, ray_address)
        if not capacity_options_provided:
            processes = ray_cpus if processes is None else processes
            if processes <= 0:
                raise ValueError("Processes in the pool must be >0.")
            if ray_cpus < processes:
                raise ValueError(
                    "Tried to start a pool with {} processes on an "
                    "existing ray cluster, but there are only {} "
                    "CPUs in the ray cluster.".format(processes, ray_cpus)
                )

        if max_size is None:
            max_size = processes if processes is not None else ray_cpus
        if min_size is None:
            min_size = 0 if capacity_options_provided else max_size
        idle_timeout_s = 60.0 if idle_timeout_s is None else idle_timeout_s
        if max_size <= 0:
            raise ValueError("max_size must be greater than 0")
        if not 0 <= min_size <= max_size:
            raise ValueError("min_size must be between 0 and max_size")

        pool_actor = PoolActor.options(**_pool_actor_options(ray_remote_args))

        def create_actor() -> Any:
            return pool_actor.remote(initializer, initargs)

        self._pool_size = max_size
        self._actor_set = _ActorSlotSet(
            create_actor,
            min_size,
            max_size,
            idle_timeout_s,
            maxtasksperchild,
            wait_for_startup=not capacity_options_provided,
            concurrency=ray_remote_args.get("max_concurrency") or 1,
        )

    def _init_ray(
        self, processes: Optional[int] = None, ray_address: Optional[str] = None
    ) -> int:
        # Initialize ray. If ray is already initialized, we do nothing.
        # Else, the priority is:
        # ray_address argument > RAY_ADDRESS > start new local cluster.
        if not ray.is_initialized():
            # Cluster mode.
            if ray_address is None and (
                RAY_ADDRESS_ENV in os.environ
                or ray._private.utils.read_ray_address() is not None
            ):
                init_kwargs = {}
                if os.environ.get(RAY_ADDRESS_ENV) == "local":
                    init_kwargs["num_cpus"] = processes
                ray.init(**init_kwargs)
            elif ray_address is not None:
                init_kwargs = {}
                if ray_address == "local":
                    init_kwargs["num_cpus"] = processes
                ray.init(address=ray_address, **init_kwargs)
            # Local mode.
            else:
                ray.init(num_cpus=processes)

        return int(ray._private.state.cluster_resources().get("CPU", 0))

    def _enqueue(self, work: _Work) -> None:
        with self._pool_lock:
            self._check_running()
            self._actor_set.submit(work)

    def apply(
        self,
        func: Callable,
        args: Optional[Tuple] = None,
        kwargs: Optional[Dict] = None,
    ) -> Any:
        """Run the given function on a ready actor process and return the
        result synchronously.

        Args:
            func: function to run.
            args: optional arguments to the function.
            kwargs: optional keyword arguments to the function.

        Returns:
            The result.
        """

        return self.apply_async(func, args, kwargs).get()

    def apply_async(
        self,
        func: Callable,
        args: Optional[Tuple] = None,
        kwargs: Optional[Dict] = None,
        callback: Callable[[Any], None] = None,
        error_callback: Callable[[Exception], None] = None,
    ) -> AsyncResult:
        """Run the given function on a ready actor process and return an
        asynchronous interface to the result.

        Args:
            func: function to run.
            args: optional arguments to the function.
            kwargs: optional keyword arguments to the function.
            callback: callback to be executed on the result once it is finished
                only if it succeeds.
            error_callback: callback to be executed the result once it is
                finished only if the task errors. The exception raised by the
                task will be passed as the only argument to the callback.

        Returns:
            AsyncResult containing the result.
        """

        with self._pool_lock:
            self._check_running()
            func = self._convert_to_ray_batched_calls_if_needed(func)
        result = AsyncResult(self._actor_set, 1, callback, error_callback, single=True)
        self._enqueue(
            _Work(
                ray.put(func),
                iter([_snapshot_batch([(args, kwargs)])]),
                1,
                result._results,
            )
        )
        return result

    def _clear_joblib_cache(self) -> None:
        with self._pool_lock:
            self._registry.clear()
            self._registry_hashable.clear()

    def _convert_to_ray_batched_calls_if_needed(self, func: Callable) -> Callable:
        """Convert joblib's BatchedCalls to RayBatchedCalls for ObjectRef caching.

        This converts joblib's BatchedCalls callable, which is a collection of
        functions with their args and kwargs to be ran sequentially in an
        Actor, to a RayBatchedCalls callable, which provides identical
        functionality in addition to a method which ensures that common
        args and kwargs are put into the object store just once, saving time
        and memory. That method is then ran.

        If func is not a BatchedCalls instance, it is returned without changes.

        The ObjectRefs are cached inside two registries (_registry and
        _registry_hashable). Joblib clears them before each Parallel call.
        Closing or terminating the pool also releases them."""
        if RayBatchedCalls is None:
            return func
        orginal_func = func
        # SafeFunction is a Python 2 leftover and can be
        # safely removed.
        if SafeFunction is not None and isinstance(func, SafeFunction):
            func = func.func
        if isinstance(func, BatchedCalls):
            func = RayBatchedCalls(
                func.items,
                (func._backend, func._n_jobs),
                func._reducer_callback,
                func._pickle_cache,
            )
            # go through all the items and replace args and kwargs with
            # ObjectRefs, caching them in registries
            func.put_items_in_object_store(self._registry, self._registry_hashable)
        else:
            func = orginal_func
        return func

    def _calculate_chunksize(self, iterable: Iterable) -> int:
        chunksize, extra = divmod(len(iterable), self._pool_size * 4)
        if extra:
            chunksize += 1
        return max(chunksize, 1)

    def _map_async(
        self,
        func: Callable,
        iterable: Iterable,
        chunksize: Optional[int] = None,
        unpack_args: bool = False,
        callback: Optional[Callable] = None,
        error_callback: Optional[Callable] = None,
    ) -> AsyncResult:
        self._check_running()
        if chunksize is None:
            try:
                chunksize = self._calculate_chunksize(iterable)
            except (TypeError, AttributeError):
                # map already consumes the whole input before dispatch. Size
                # generators too, so the default doesn't make one call per item.
                iterable = list(iterable)
                chunksize = self._calculate_chunksize(iterable)
        if not isinstance(chunksize, int) or chunksize < 1:
            raise ValueError("chunksize must be positive")

        def chunks() -> Iterator[List[tuple]]:
            iterator = iter(iterable)
            while True:
                batch = [
                    (x if unpack_args else (x,), None)
                    for x in itertools.islice(iterator, chunksize)
                ]
                if not batch:
                    return
                yield batch

        # Snapshot mutable arguments at admission. Ray resolves top-level refs
        # on the worker, so no user deserializer runs in the driver.
        chunksize = min(chunksize, sys.maxsize)
        if isinstance(iterable, range):
            count = div_round_up(len(iterable), chunksize)
            batches = chunks()
        else:
            pending = collections.deque(_snapshot_batch(batch) for batch in chunks())
            count = len(pending)
            batches = (pending.popleft() for _ in range(count))
        result = AsyncResult(self._actor_set, count, callback, error_callback)
        if count:
            self._enqueue(_Work(ray.put(func), batches, count, result._results))
        return result

    def map(
        self, func: Callable, iterable: Iterable, chunksize: Optional[int] = None
    ) -> List[Any]:
        """Run the function on each iterable element across the actor processes.

        Args:
            func: function to run.
            iterable: iterable of objects to be passed as the sole argument to
                func.
            chunksize: number of tasks to submit as a batch to each actor
                process. If unspecified, a suitable chunksize will be chosen.

        Returns:
            A list of results.
        """

        return self._map_async(
            func, iterable, chunksize=chunksize, unpack_args=False
        ).get()

    def map_async(
        self,
        func: Callable,
        iterable: Iterable,
        chunksize: Optional[int] = None,
        callback: Callable[[List], None] = None,
        error_callback: Callable[[Exception], None] = None,
    ) -> AsyncResult:
        """Run the function on each iterable element across the actor processes
        and return an asynchronous interface to the results.

        Args:
            func: function to run.
            iterable: iterable of objects to be passed as the only argument to
                func.
            chunksize: number of tasks to submit as a batch to each actor
                process. If unspecified, a suitable chunksize will be chosen.
            callback: Will only be called if none of the results were errors,
                and will only be called once after all results are finished.
                A Python List of all the finished results will be passed as the
                only argument to the callback.
            error_callback: callback executed on the first errored result.
                The Exception raised by the task will be passed as the only
                argument to the callback.

        Returns:
            AsyncResult
        """
        return self._map_async(
            func,
            iterable,
            chunksize=chunksize,
            unpack_args=False,
            callback=callback,
            error_callback=error_callback,
        )

    def starmap(
        self, func: Callable, iterable: Iterable, chunksize: Optional[int] = None
    ) -> List[Any]:
        """Same as `map`, but unpacks each element of the iterable as the
        arguments to func like: [func(*args) for args in iterable].
        """

        return self._map_async(
            func, iterable, chunksize=chunksize, unpack_args=True
        ).get()

    def starmap_async(
        self,
        func: Callable,
        iterable: Iterable,
        callback: Callable[[List], None] = None,
        error_callback: Callable[[Exception], None] = None,
    ) -> AsyncResult:
        """Same as `map_async`, but unpacks each element of the iterable as the
        arguments to func like: [func(*args) for args in iterable].
        """

        return self._map_async(
            func,
            iterable,
            unpack_args=True,
            callback=callback,
            error_callback=error_callback,
        )

    def imap(
        self, func: Callable, iterable: Iterable, chunksize: Optional[int] = 1
    ) -> IMapIterator:
        """Yield results in input order with bounded prefetching.

        The iterator prefetches up to ``max_size`` batches. Completed batches
        waiting for earlier results count toward this limit.
        If the input iterator raises, you receive the items read so far
        before the iterator raises the original error. Closing the pool
        stops prefetching and can leave part of the input unprocessed.

        Args:
            func: Function to apply to each element of ``iterable``.
            iterable: Iterable of arguments to ``func``.
            chunksize: Number of elements to send to each worker per batch.

        Returns:
            IMapIterator
        """

        self._check_running()
        return IMapIterator(self, func, iterable, chunksize, ordered=True)

    def imap_unordered(
        self, func: Callable, iterable: Iterable, chunksize: Optional[int] = 1
    ) -> IMapIterator:
        """Yield individual results as each batch completes.

        The iterator uses the same prefetch limit as ``imap`` and preserves
        input order within each batch. It reports input errors after
        delivering accepted results. Closing the pool stops prefetching
        and can leave part of the input unprocessed.

        Args:
            func: Function to apply to each element of ``iterable``.
            iterable: Iterable of arguments to ``func``.
            chunksize: Number of elements to send to each worker per batch.

        Returns:
            IMapIterator
        """

        self._check_running()
        return IMapIterator(self, func, iterable, chunksize, ordered=False)

    def _check_running(self) -> None:
        if self._closed:
            raise ValueError("Pool not running")

    def __enter__(self) -> "Pool":
        self._check_running()
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[TracebackType],
    ) -> None:
        self.terminate()

    def close(self) -> None:
        """Reject new submissions and let accepted batches finish.

        The pool can still start actors for queued batches. Existing ``imap``
        and ``imap_unordered`` iterators stop fetching new input.
        """

        with self._pool_lock:
            if self._closed:
                return
            self._registry.clear()
            self._registry_hashable.clear()
            self._closed = True
            self._actor_set.close()
        gc.collect()

    def terminate(self) -> None:
        """Abort outstanding work and stop the scheduler.

        You can call this after ``close()`` to interrupt a drain, for example
        when no actor can acquire the resources needed to run queued work.
        """

        with self._pool_lock:
            self._closed = True
            self._registry.clear()
            self._registry_hashable.clear()
        self._actor_set.terminate()

    def join(self) -> None:
        """Wait for the scheduler to stop after ``close()`` or ``terminate()``.

        After ``close()``, this can block indefinitely if queued work needs
        resources that never become available.

        Raises:
            ValueError: If the pool is still open.
            RuntimeError: If the scheduler failed.
        """

        if not self._closed:
            raise ValueError("Pool is still running")
        self._actor_set.join()
