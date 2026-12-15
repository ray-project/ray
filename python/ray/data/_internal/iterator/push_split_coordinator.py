"""Push-based streaming_split.

A coordinator actor runs the streaming executor and pushes each split's
blocks to the actor hosting that split's ``PushBasedDataIterator`` (e.g. a
Ray Train worker), which iterates them from a local queue.

- The coordinator runs one streaming executor per epoch, behind a barrier
  that all ``n`` splits must reach, plus one pusher thread per split.
- Flow control is demand-driven and measured in rows: each consumer
  declares a ``prefetch_batches * batch_size`` row prefetch window and
  reports what it consumes; the coordinator pushes whole blocks while
  ``target_rows - (rows_pushed - rows_consumed)`` is positive. The
  consumer's local queue stores the prefetched blocks.
- Bytes sent but not yet consumed feed the executor's external-consumer
  backpressure, so a fast producer can't run far ahead of slow consumers.
- Deliveries are sequence-numbered and reordered on arrival, so consumers
  work regardless of the hosting actor's concurrency (Ray executes a
  multi-threaded actor's tasks out of order).
- Consumers reuse the standard batching pipeline (batch -> format/collate ->
  finalize), so ``iter_torch_batches`` works unchanged; only the ref-level
  prefetch/resolve stages are skipped.
- A consumer is any actor that mixes in ``PushSplitReceiverMixin`` (e.g. a
  Ray Train worker).

Overview::

                  PushSplitCoordinator actor
    +--------------------------------------------------+
    |  StreamingExecutor:  read -> ... -> split(n)     |
    |      split 0       split 1     ...    split n-1  |
    |         |             |                  |       |
    |     pusher 0      pusher 1          pusher n-1   |
    +---------|-------------^--------------------------+
              | blocks      | request_rows()
              | (by value)  | (declares the row window,
              |             |  reports consumption per
              |             |  block)
              v             |
    +--------------------------------------------------+
    |  consumer actor i  (mixes PushSplitReceiverMixin)|
    |    deliveries -> reorder by seq -> local queue   |
    |    PushBasedDataIterator: pop -> batch           |
    +--------------------------------------------------+

This module holds the coordinator; the consumer side lives in
``push_split_iterator.py``.

In the next PRs: stats/metrics export, locality-aware pushing, mid-epoch
consumer replacement.
"""

import collections
import logging
import queue as queue_module
import threading
import time
from dataclasses import dataclass
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Deque,
    Dict,
    List,
    Optional,
    Set,
    Tuple,
    Union,
)

import ray
from ray.data._internal.logical.operators.streaming_split_operator import StreamingSplit
from ray.data._internal.stats import DatasetStats
from ray.data._internal.util import byte_ranges_size
from ray.data.context import DataContext

if TYPE_CHECKING:
    from ray.data._internal.execution.external_consumer_tasks import (
        ExternalConsumerTasks,
        ExternalTaskHandle,
    )
    from ray.data.dataset import Dataset

logger = logging.getLogger(__name__)

BLOCKED_CLIENT_WARN_TIMEOUT = 30

# Identifies one split's receive state (its ``_PushReceiver``) inside the
# consumer actor's process: "<coordinator actor id hex>:<split index>". The
# consumer's PushBasedDataIterator builds it and registers it with the
# coordinator, which sends it with every delivery.
ReceiverKey = str


@dataclass
class _BlockPush:
    """Wire header for one pushed block; the block itself travels by value
    as a resolved top-level task arg."""

    size_bytes: int
    num_rows: int


@dataclass
class _EndOfEpoch:
    epoch_id: int


@dataclass
class _ExecutorError:
    error: Exception


@dataclass
class _LostBlock:
    """Placeholder for a pushed block whose input was lost before
    delivery. The receiver skips its seq, and the re-produced block arrives
    later under a new seq."""


# Sequenced deliveries; errors arrive unsequenced (fail fast).
_SequencedItem = Union[_BlockPush, _EndOfEpoch, _LostBlock]


@dataclass
class _PendingPush:
    """A push whose return ref hasn't resolved yet."""

    split_idx: int
    seq: int
    # From ``ExternalConsumerTasks.report_submission``. The watcher reports whether the
    # push delivered its block with it.
    external_task: "ExternalTaskHandle"
    # The pushed block, held by the split's flow until consumed.
    block_ref: ray.ObjectRef
    num_rows: int
    size_bytes: int


# Put on the watcher's queue to tell the watcher thread to exit.
_STOP_WATCHER = object()
# How long the watcher waits on pending pushes per pass.
_WATCH_WAIT_TIMEOUT_S = 0.1


class _SplitFlow:
    """Row-window flow control and pacing counters for one split and epoch.

    The consumer declares ``target_rows`` and reports consumption; senders
    may send while ``target_rows - (rows_pushed - rows_consumed) > 0``.
    Whole blocks are sent, so one send may overshoot the window, which only
    delays the next send until consumption catches up.

    Each sent block's ObjectRef is held until the consumer reports its bytes
    consumed. Blocks are sent by value, so the consumer holds no reference;
    holding one here keeps Ray Data counting delivered-but-unconsumed blocks
    against the operator's object-store usage, as it counts a pull
    consumer's prefetched refs. It adds no object-store memory: the consumer
    pins the object anyway.
    """

    def __init__(
        self,
        record_progress: Optional[Callable[[int, int], None]] = None,
    ):
        self._record_progress = record_progress
        self.cond = threading.Condition()
        self.target_rows = 0
        self.rows_pushed = 0
        self.rows_consumed = 0
        self.rows_yielded = 0
        self.bytes_pushed = 0
        self.bytes_consumed = 0
        self.finished = False
        # (block ref, size_bytes) of sent blocks not yet reported consumed,
        # in send order; consumers consume in send order.
        self._unconsumed_refs: Deque[Tuple[Any, int]] = collections.deque()
        self._released_bytes = 0
        # Observability (written by the split's pusher): time idle because
        # the window was full (consumer-bound) vs. blocked on the executor's
        # output (producer-bound).
        self.blocks_pushed = 0
        self.wait_demand_s = 0.0
        self.wait_output_s = 0.0

    def report(
        self,
        target_rows: int,
        consumed_rows: int,
        consumed_bytes: int,
        rows_yielded: int = 0,
    ):
        with self.cond:
            # Reports are fire-and-forget, so one sent before the consumer
            # finished can arrive after finish(); it must not reopen the
            # window.
            if self.finished:
                return
            self.target_rows = target_rows
            self.rows_consumed += consumed_rows
            self.bytes_consumed += consumed_bytes
            self._release_consumed_refs()
            if self._record_progress is not None:
                # Reports can arrive out of order. Rows entering the batcher
                # are distinct from rows in batches yielded to the application.
                self.rows_yielded = max(self.rows_yielded, rows_yielded)
                self._record_progress(self.rows_yielded, self.rows_pushed)
            self.cond.notify()

    def _release_consumed_refs(self) -> None:
        # Bytes are reported cumulatively, so a reordered report still
        # releases exactly the blocks consumed so far.
        while self._unconsumed_refs:
            _, size_bytes = self._unconsumed_refs[0]
            if self._released_bytes + size_bytes > self.bytes_consumed:
                break
            self._unconsumed_refs.popleft()
            self._released_bytes += size_bytes

    def rows_to_send(self) -> int:
        with self.cond:
            return self.target_rows - (self.rows_pushed - self.rows_consumed)

    def wait_for_room(self, timeout: float) -> bool:
        """Block until the window has room (or ``timeout``); True if it has."""
        with self.cond:
            if self.rows_to_send() > 0:
                return True
            self.cond.wait(timeout)
            return self.rows_to_send() > 0

    def record_push(
        self, num_rows: int, size_bytes: int, block_ref: Optional[Any] = None
    ) -> None:
        with self.cond:
            # A sender that was mid-fetch when the split finished must not
            # add bytes no consumer will read back.
            if self.finished:
                return
            self.rows_pushed += num_rows
            self.bytes_pushed += size_bytes
            self.blocks_pushed += 1
            if block_ref is not None:
                self._unconsumed_refs.append((block_ref, size_bytes))

    def num_unconsumed_refs(self) -> int:
        with self.cond:
            return len(self._unconsumed_refs)

    def record_loss(self, num_rows: int, size_bytes: int, block_ref: Any) -> None:
        """Un-count a push whose block was lost before delivery, so
        the window doesn't stay full while the block is reconstructed."""
        with self.cond:
            # finish() already dropped the split's counts and held refs.
            if self.finished:
                return
            # The lost block is never consumed. Left held, it would stop every
            # later block from being released.
            for i, (ref, _) in enumerate(self._unconsumed_refs):
                if ref == block_ref:
                    del self._unconsumed_refs[i]
                    break
            self.rows_pushed -= num_rows
            self.bytes_pushed -= size_bytes
            self.blocks_pushed -= 1
            self.cond.notify()

    def finish(self) -> None:
        """Close the window and drop this split's contribution to pacing."""
        with self.cond:
            self.finished = True
            self.rows_consumed = self.rows_pushed
            self.bytes_consumed = self.bytes_pushed
            self.target_rows = 0
            self._unconsumed_refs.clear()

    def in_flight_bytes(self) -> int:
        # Consumed never exceeds pushed: senders record a push before sending
        # it, and consumers only report blocks they received. The max() is
        # only a guard.
        with self.cond:
            return max(0, self.bytes_pushed - self.bytes_consumed)


@ray.remote(num_cpus=0)
class PushSplitCoordinator:
    """Coordinator actor for a push-based streaming split.

    Runs the streaming executor (one per epoch) plus one pusher thread per
    split, gated by that split's row window.
    """

    # How often a pusher waiting for room re-checks its stop event; reports
    # wake it immediately.
    DEMAND_WAIT_TIMEOUT_S = 0.5

    def __init__(self, dataset: "Dataset", n: int):
        self._data_context = dataset.context.copy()
        ray.data.DataContext._set_current(self._data_context)

        self._base_dataset = dataset
        self._n = n
        split_op = dataset._logical_plan.dag
        assert isinstance(split_op, StreamingSplit)
        self._consumers_per_split = split_op.consumers_per_split

        # Guards epoch/barrier/finished-splits state.
        self._lock = threading.RLock()
        # Barrier waiters sleep on this until the epoch can start.
        self._barrier_cond = threading.Condition(self._lock)
        self._dataset_state_lock = threading.Lock()
        self._schema = None

        self._current_executor = None
        self._shutdown_error: Optional[str] = None
        self._output_iterator = None
        self._cur_epoch = -1
        # Barrier waiters wait until the last arrival's teardown completes.
        self._teardown_complete_for: Optional[int] = None
        self._finished_splits: Set[int] = set()
        self._gen_epoch_error: Optional[Exception] = None
        # Set if tearing down the previous epoch failed; the next epoch then
        # fails for every split, as SplitCoordinator does.
        self._teardown_error: Optional[Exception] = None

        # Freeze the next epoch's receiver mapping when every distinct slot joins.
        self._next_consumers: Dict[int, Tuple[ray.actor.ActorHandle, ReceiverKey]] = {}
        self._consumers: Dict[int, Tuple[ray.actor.ActorHandle, ReceiverKey]] = {}
        self._pusher_threads: List[threading.Thread] = []
        self._pusher_stop_events: Dict[int, threading.Event] = {}
        # Where each push is reported as an external task.
        # Recreated with the executor every epoch. None when pushes aren't
        # tracked.
        self._external_consumer_tasks: Optional["ExternalConsumerTasks"] = None
        # The pushers hand each push to the watcher thread through
        # this queue. Both are recreated every epoch, and are None when pushes
        # aren't tracked.
        self._pending_push_q: Optional[queue_module.Queue] = None
        self._watcher_thread: Optional[threading.Thread] = None

        # Recreated every epoch, so a stale report can only land on the
        # previous epoch's discarded state.
        self._flows: Dict[int, _SplitFlow] = {}
        # Serializes compute-and-report of external consumer bytes, so a
        # stale total can't overwrite a newer one.
        self._pacing_lock = threading.Lock()

        # Time spent handling consumer calls, reported in stats().
        self._coordinator_overhead_s = 0.0

        logger.debug(f"PushSplitCoordinator created: {n=}")

    # ------------------------------------------------------------------
    # Control plane (actor tasks).
    # ------------------------------------------------------------------

    def start_epoch(
        self,
        split_idx: int,
        consumer: ray.actor.ActorHandle,
        key: ReceiverKey,
    ) -> int:
        """Register the receiver and wait for every distinct slot in this epoch."""
        self._check_split_idx(split_idx)
        # Without the mixin, deliveries and error reports can't reach the
        # consumer, which would wait forever; fail fast instead.
        if not hasattr(consumer, "_push_split_deliver"):
            raise ValueError(
                f"The consumer actor for split {split_idx} does not expose "
                "the push receiver methods. Mix PushSplitReceiverMixin into "
                "the actor class that hosts the PushBasedDataIterator."
            )
        return self._barrier(split_idx, consumer, key)

    def request_rows(
        self,
        split_idx: int,
        epoch_id: int,
        target_rows: int,
        consumed_rows: int,
        consumed_bytes: int,
        rows_yielded: int = 0,
    ) -> None:
        """Fire-and-forget consumer report: "my prefetch window is
        ``target_rows`` rows, and I consumed ``consumed_rows`` more rows
        (``consumed_bytes`` bytes)".

        Sent once at iteration start and once per consumed block. Reports
        for any epoch other than the current one are ignored.

        The external-consumer-bytes feed isn't refreshed here: sends refresh
        it, and between sends the reported total can only be higher than the
        real one (consumption lowers it), which the executor treats as more
        downstream capacity, never less.
        """
        start_time = time.perf_counter()
        with self._lock:
            flow = self._flows.get(split_idx)
            if epoch_id != self._cur_epoch or flow is None:
                return
            if self._shutdown_error is not None or self._gen_epoch_error is not None:
                # The initial window can arrive after failure, once the
                # receiver is ready to accept messages for this epoch.
                consumer, key = self._consumers[split_idx]
                consumer._push_split_deliver_error.remote(
                    key,
                    epoch_id,
                    _ExecutorError(
                        self._gen_epoch_error or RuntimeError(self._shutdown_error)
                    ),
                )
                return
        flow.report(target_rows, consumed_rows, consumed_bytes, rows_yielded)
        self._coordinator_overhead_s += time.perf_counter() - start_time

    def notify_split_finished(self, epoch_id: int, split_idx: int) -> None:
        """Consumer stopped iterating ``epoch_id``; stale epochs are ignored."""
        with self._lock:
            if epoch_id != self._cur_epoch:
                return
            stop_event = self._pusher_stop_events.get(split_idx)
        if stop_event is not None:
            stop_event.set()
        self._finish_split(epoch_id, split_idx)

    def debug_state(self) -> Dict[str, Dict[int, Any]]:
        """Snapshot of per-split flows, empty until an epoch starts."""
        state: Dict[str, Dict[int, Any]] = collections.defaultdict(dict)
        for i, flow in self._flows.items():
            state["target_rows"][i] = flow.target_rows
            state["rows_pushed"][i] = flow.rows_pushed
            state["rows_consumed"][i] = flow.rows_consumed
            state["bytes_pushed"][i] = flow.bytes_pushed
            state["bytes_consumed"][i] = flow.bytes_consumed
            state["unconsumed_refs"][i] = flow.num_unconsumed_refs()
            state["blocks_pushed"][i] = flow.blocks_pushed
            state["wait_demand_s"][i] = flow.wait_demand_s
            state["wait_output_s"][i] = flow.wait_output_s
        return dict(state)

    def get_dataset_schema(self):
        with self._dataset_state_lock:
            if self._schema is not None:
                return self._schema
            if self._current_executor is not None and self._current_executor.is_alive():
                raise RuntimeError(
                    "Cannot call schema() during active dataset execution. "
                    "Call schema() before or after iterating over the dataset, "
                    "or call schema() directly on the source Dataset object."
                )
            self._schema = self._base_dataset.schema()
            return self._schema

    def stats(self) -> DatasetStats:
        if self._current_executor:
            stats = self._current_executor.get_stats()
        else:
            stats = self._base_dataset._raw_stats()
        stats.streaming_split_coordinator_s.add(self._coordinator_overhead_s)
        return stats

    def get_dataset_context(self) -> "DataContext":
        return self._data_context

    def get_dataset_tag(self, output_split_idx: int) -> Dict[str, str]:
        # Fetched before the epoch starts; its executor is created lazily, so
        # the run index hasn't been incremented yet.
        return {
            "dataset": self._base_dataset._get_dataset_id_for_next_run(),
            "split_index": str(output_split_idx),
        }

    def shutdown_executor(self):
        with self._lock:
            replicated = self._consumers_per_split > 1
            for event in self._pusher_stop_events.values():
                event.set()
            if replicated and self._shutdown_error is None:
                self._shutdown_error = "Owner closed the replicated streaming split"
                self._next_consumers.clear()
                self._barrier_cond.notify_all()
                for idx, flow in self._flows.items():
                    flow.finish()
                    if idx in self._consumers and idx not in self._finished_splits:
                        consumer, key = self._consumers[idx]
                        consumer._push_split_deliver_error.remote(
                            key,
                            self._cur_epoch,
                            _ExecutorError(RuntimeError(self._shutdown_error)),
                        )
            executor = self._current_executor
        if executor is not None:
            executor.shutdown(force=replicated)

    def _check_split_idx(self, split_idx: int) -> None:
        if not 0 <= split_idx < self._n:
            raise ValueError(
                f"split_idx must be between 0 and {self._n - 1}, got {split_idx}."
            )

    def _is_executor_shutdown(self) -> bool:
        """For testing only."""
        with self._lock:
            executor = self._current_executor
        return executor is not None and executor._shutdown

    # ------------------------------------------------------------------
    # Epoch lifecycle.
    # ------------------------------------------------------------------

    def _barrier(
        self, split_idx: int, consumer: ray.actor.ActorHandle, key: ReceiverKey
    ) -> int:
        """Arrive and block until the start of the next epoch."""
        with self._lock:
            logger.debug(
                f"Split {split_idx} arriving at barrier for epoch "
                f"{self._cur_epoch + 1}."
            )
            starting_epoch = self._cur_epoch
            if self._shutdown_error is not None:
                raise RuntimeError(self._shutdown_error)
            if split_idx in self._next_consumers:
                raise ValueError(f"Reader {split_idx} already joined this epoch")
            self._next_consumers[split_idx] = (consumer, key)
            is_last_arrival = len(self._next_consumers) == self._n

        if is_last_arrival:
            # The last arrival tears down the previous epoch before the
            # barrier releases; done outside self._lock so exiting pushers
            # can still take it. A teardown failure is raised to every split
            # (see _try_start_new_epoch), but the barrier is still released:
            # otherwise the other splits would wait forever, and a retry
            # would push the arrival count below zero.
            teardown_error = None
            try:
                self._teardown_epoch()
            except Exception as e:
                logger.warning(f"Failed to tear down epoch {starting_epoch}: {e}")
                teardown_error = e
            finally:
                with self._barrier_cond:
                    self._teardown_error = teardown_error
                    self._teardown_complete_for = starting_epoch
                    self._barrier_cond.notify_all()

        def released() -> bool:
            return (
                self._shutdown_error is not None
                or self._cur_epoch != starting_epoch
                or (
                    len(self._next_consumers) == self._n
                    and self._teardown_complete_for == starting_epoch
                )
            )

        with self._barrier_cond:
            if not self._barrier_cond.wait_for(
                released, timeout=BLOCKED_CLIENT_WARN_TIMEOUT
            ):
                logger.warning(
                    f"Push-based split (epoch={starting_epoch}, "
                    f"split={split_idx}) blocked waiting on other clients for "
                    f"more than {BLOCKED_CLIENT_WARN_TIMEOUT}s. All clients "
                    "must iterate their splits at the same time."
                )
                self._barrier_cond.wait_for(released)

        self._try_start_new_epoch(starting_epoch)

        if self._output_iterator is None:
            raise ValueError(
                "Invalid iterator: output iterator is not initialized. "
                "This may indicate too many concurrent consumers."
            )
        if self._cur_epoch != starting_epoch + 1:
            raise ValueError(
                f"Invalid iterator: too many concurrent consumers detected. "
                f"Expected epoch {starting_epoch + 1}, got {self._cur_epoch}."
            )
        return self._cur_epoch

    def _teardown_epoch(self) -> None:
        """Stop pushers, force-shutdown the executor, join pusher threads.

        Shutdown must precede join: it is what unblocks a pusher waiting in
        get_next. The pusher state is taken under the lock; the blocking
        shutdown and joins run outside it, so exiting pushers can still take
        it.
        """
        with self._lock:
            stop_events = list(self._pusher_stop_events.values())
            threads = self._pusher_threads
            self._pusher_threads = []
            self._pusher_stop_events = {}
            executor = self._current_executor
            pending_push_q = self._pending_push_q
            watcher_thread = self._watcher_thread
            self._pending_push_q = None
            self._watcher_thread = None

        for event in stop_events:
            event.set()
        if pending_push_q is not None:
            pending_push_q.put(_STOP_WATCHER)
        if executor is not None:
            executor.shutdown(force=True)
        for thread in threads:
            thread.join(timeout=10)
            if thread.is_alive():
                logger.warning(f"Pusher thread {thread.name} did not exit in 10s.")
        if watcher_thread is not None:
            watcher_thread.join(timeout=10)
            if watcher_thread.is_alive():
                logger.warning("Push watcher thread did not exit in 10s.")

    def _try_start_new_epoch(self, starting_epoch: int) -> None:
        with self._lock:
            if self._shutdown_error is not None:
                raise RuntimeError(self._shutdown_error)
            # All waiters reach here after the previous epoch has been torn down.
            if self._cur_epoch == starting_epoch:
                self._cur_epoch += 1
                self._reset_state()
                try:
                    if self._teardown_error is not None:
                        raise self._teardown_error
                    ds = self._base_dataset
                    self._current_executor = ds._create_executor(
                        has_external_consumer=True
                    )
                    # Track pushes whenever Ray Data reconstruction is on, even
                    # if execute() turns it off for an unsupported plan. Ray Core
                    # reconstruction is off for the job then, so nothing can
                    # recover a lost pushed block. Tracking detects the
                    # loss, and allows the executor to fail the dataset. Without
                    # tracking, the receiver would wait on the lost block's seq
                    # forever.
                    self._external_consumer_tasks = (
                        self._current_executor.enable_external_consumer_tasks()
                        if self._data_context.enable_ray_data_reconstruction
                        else None
                    )
                    if self._consumers_per_split > 1:
                        self._current_executor.batch_readers = set(range(self._n))
                    self._output_iterator = ds._build_bundle_iterator(
                        self._current_executor
                    )
                    self._flows = {
                        i: _SplitFlow(
                            partial(self._current_executor.record_split_progress, i)
                            if self._consumers_per_split > 1
                            else None,
                        )
                        for i in range(self._n)
                    }
                    # Register the external consumers with the resource
                    # manager.
                    self._current_executor.set_external_consumer_bytes(0)
                    self._spawn_pushers()
                    logger.debug(
                        f"Starting epoch {self._cur_epoch} (all {self._n} "
                        "clients synced)."
                    )
                except Exception as e:
                    logger.warning(f"Error starting epoch {self._cur_epoch}: {e}")
                    self._gen_epoch_error = e
                finally:
                    self._teardown_error = None

        if self._gen_epoch_error is not None:
            raise self._gen_epoch_error

    def _reset_state(self) -> None:
        self._consumers, self._next_consumers = self._next_consumers, {}
        self._flows = {}
        self._finished_splits.clear()
        self._gen_epoch_error = None

    # ------------------------------------------------------------------
    # Pushers (plain threads, one per split per epoch).
    # ------------------------------------------------------------------

    def _spawn_pushers(self) -> None:
        self._pusher_stop_events = {i: threading.Event() for i in range(self._n)}
        self._pusher_threads = []
        self._pending_push_q = None
        self._watcher_thread = None
        if self._external_consumer_tasks is not None:
            self._pending_push_q = queue_module.Queue()
            self._watcher_thread = threading.Thread(
                target=self._watcher_loop,
                args=(
                    self._cur_epoch,
                    self._external_consumer_tasks,
                    self._pending_push_q,
                ),
                name="push_split_watcher",
                daemon=True,
            )
            self._watcher_thread.start()
        for i in range(self._n):
            thread = threading.Thread(
                target=self._pusher_loop,
                args=(self._cur_epoch, i, self._pusher_stop_events[i]),
                name=f"push_split_pusher_{i}",
                daemon=True,
            )
            thread.start()
            self._pusher_threads.append(thread)

    def _pusher_loop(
        self, epoch_id: int, split_idx: int, stop: threading.Event
    ) -> None:
        from ray.exceptions import ActorUnavailableError, RayActorError

        consumer, key = self._consumers[split_idx]
        output_iterator = self._output_iterator
        assert output_iterator is not None
        external_tasks = self._external_consumer_tasks
        pending_push_q = self._pending_push_q
        flow = self._flows[split_idx]
        # Deliveries carry a sequence number; the receiver reorders them.
        seq = 0
        # Checks whether the consumer is alive while this thread is parked.
        liveness_probe: Optional[ray.ObjectRef] = None
        try:
            while not stop.is_set():
                # Wait for room in the window; a report wakes this
                # immediately. A dead consumer stops reporting, which parks
                # this thread with the split's remaining data kept in the
                # executor.
                t0 = time.monotonic()
                has_room = flow.wait_for_room(self.DEMAND_WAIT_TIMEOUT_S)
                if not has_room:
                    flow.wait_demand_s += time.monotonic() - t0
                    # With external tasks tracked, the executor stays alive
                    # until every split finishes, and a dead consumer never
                    # finishes its split. Finish it here, so the other splits
                    # still get their end of epoch. Errors are classified like
                    # Serve's actor health checks. A consumer that restarts
                    # (max_restarts > 0) passes this check but loses its
                    # receiver, so its split stays parked. Ray Train workers
                    # don't restart individually.
                    if external_tasks is not None:
                        if liveness_probe is None:
                            liveness_probe = consumer.__ray_ready__.remote()
                        elif ray.wait([liveness_probe], timeout=0)[0]:
                            try:
                                ray.get(liveness_probe)
                            except ActorUnavailableError:
                                # Possibly restarting. Probe again on the
                                # next wait.
                                pass
                            except RayActorError:
                                logger.warning(
                                    f"Consumer of split {split_idx} died; "
                                    f"finishing the split for epoch {epoch_id}."
                                )
                                self._finish_split(epoch_id, split_idx)
                                return
                            liveness_probe = None
                    continue
                liveness_probe = None

                # Blocks in the executor's output queue, registering this
                # thread as a waiting consumer (preserving the executor's
                # backpressure signals); raises StopIteration at end of
                # stream. A multi-block bundle is sent whole.
                t0 = time.monotonic()
                bundle = output_iterator.get_next(split_idx)
                flow.wait_output_s += time.monotonic() - t0
                if stop.is_set():
                    # The consumer finished while this thread was waiting
                    # on the executor; don't send it more data.
                    return
                for entry in bundle.blocks:
                    size_bytes = entry.metadata.size_bytes or 0
                    num_rows = entry.metadata.num_rows
                    if num_rows is None:
                        # Unknown size: charge a full window so flow control
                        # still sends one block at a time. The consumer
                        # reports back this same count.
                        num_rows = max(1, flow.target_rows)
                    # Record before sending, so a fast consumer's report can
                    # never make consumed exceed pushed.
                    flow.record_push(num_rows, size_bytes, entry.ref)
                    # entry.ref is a top-level arg, so Ray resolves it and
                    # the consumer receives the Block by value — no
                    # ObjectRef crosses the wire. The return ref resolves
                    # once the block is delivered, or raises if its input
                    # was lost.
                    push_ref = consumer._push_split_deliver.remote(
                        key, epoch_id, seq, _BlockPush(size_bytes, num_rows), entry.ref
                    )
                    if external_tasks is not None:
                        # Created with the external tasks for each epoch.
                        assert pending_push_q is not None
                        external_task = external_tasks.report_submission(
                            entry.ref, bundle.reconstruction_stamp, split_idx
                        )
                        pending_push_q.put(
                            (
                                push_ref,
                                _PendingPush(
                                    split_idx,
                                    seq,
                                    external_task,
                                    entry.ref,
                                    num_rows,
                                    size_bytes,
                                ),
                            )
                        )
                    seq += 1
                self._update_external_consumer_bytes()
                # Fetching and sending count as coordinator overhead, like
                # SplitCoordinator.get() (which also blocks in get_next).
                self._coordinator_overhead_s += time.monotonic() - t0
        except StopIteration:
            if not stop.is_set():
                logger.debug(
                    f"Split {split_idx} epoch {epoch_id} exhausted; sending EOF."
                )
                # EOF is sequenced too, so it cannot overtake blocks that
                # are still fetching their args.
                consumer._push_split_deliver.remote(
                    key, epoch_id, seq, _EndOfEpoch(epoch_id)
                )
            return
        except Exception as e:
            if not stop.is_set():
                logger.warning(f"Split {split_idx} epoch {epoch_id} pusher failed: {e}")
                try:
                    error = _ExecutorError(e)
                    consumer._push_split_deliver_error.remote(key, epoch_id, error)
                except Exception:
                    # e.g. unpicklable exception.
                    error = _ExecutorError(RuntimeError(repr(e)))
                    consumer._push_split_deliver_error.remote(key, epoch_id, error)
            return

    def _watcher_loop(
        self,
        epoch_id: int,
        external_tasks: "ExternalConsumerTasks",
        pending_push_q: queue_module.Queue,
    ) -> None:
        """Resolve pushes and report each one as an external task.

        Shaped like ``ThreadedMetadataFetcher``'s fetch thread. The pushers hand
        each push to this thread through ``pending_push_q``, and only this thread
        touches the pushes it waits on.

        Replicas must fail together on loss to preserve batch order.
        For ordinary splits, a delivery completes the task. On loss the receiver gets a
        placeholder for the seq, the split's window is un-counted, and the lost
        input is reported, so the executor re-produces the block. Any other
        error, e.g. the consumer died: the external task's failure is reported,
        and the block isn't re-produced.

        TODO(push-split): a push whose input dies mid-fetch can hang without
        resolving. It needs a deadline plus a location check.
        """
        from ray.exceptions import ObjectLostError

        try:
            self._watch_pushes(epoch_id, external_tasks, pending_push_q)
        except Exception as e:
            if isinstance(e, ObjectLostError):
                error = _ExecutorError(e.with_traceback(None))
            else:
                logger.exception("Push watcher thread terminated unexpectedly.")
                error = _ExecutorError(
                    RuntimeError(f"Push watcher thread failed: {e!r}")
                )
            with self._lock:
                if self._pending_push_q is not pending_push_q:
                    return
                # A delayed reader may still be installing its receiver. Repeat
                # the error on its first window request.
                self._gen_epoch_error = error.error
                consumers = self._consumers
            for split_idx, (consumer, key) in consumers.items():
                consumer._push_split_deliver_error.remote(key, epoch_id, error)
                self.notify_split_finished(epoch_id, split_idx)

    def _watch_pushes(
        self,
        epoch_id: int,
        external_tasks: "ExternalConsumerTasks",
        pending_push_q: queue_module.Queue,
    ) -> None:
        from ray.exceptions import ObjectLostError, RayTaskError

        pending_pushes: Dict[ray.ObjectRef, _PendingPush] = {}
        while True:
            # Block on the queue only when idle. While pushes are pending, don't
            # block here, so they keep getting resolved.
            try:
                item = pending_push_q.get(block=not pending_pushes)
            except queue_module.Empty:
                item = None
            # Drain whatever else is already queued into this pass.
            while item is not None:
                if item is _STOP_WATCHER:
                    # The epoch is being torn down, so drop the pending pushes.
                    return
                push_ref, push = item
                pending_pushes[push_ref] = push
                try:
                    item = pending_push_q.get_nowait()
                except queue_module.Empty:
                    item = None
            if not pending_pushes:
                continue

            ready, _ = ray.wait(
                list(pending_pushes),
                num_returns=len(pending_pushes),
                timeout=_WATCH_WAIT_TIMEOUT_S,
                fetch_local=False,
            )
            for ref in ready:
                push = pending_pushes.pop(ref)
                try:
                    ray.get(ref)
                except ObjectLostError as e:
                    # A push whose input was lost raises the loss wrapped in
                    # RayTaskError. Unwrap it so reconstruction errors report the
                    # original loss.
                    lost = (
                        e.cause
                        if isinstance(e, RayTaskError)
                        and isinstance(e.cause, ObjectLostError)
                        else e
                    )
                    if self._consumers_per_split > 1:
                        # Skipping this sequence would let one rank train on a
                        # different batch before a retry or error reaches it.
                        raise lost
                    logger.warning(
                        f"Push to split {push.split_idx} (seq {push.seq}) lost "
                        "its input; reconstructing it."
                    )
                    self._flows[push.split_idx].record_loss(
                        push.num_rows, push.size_bytes, push.block_ref
                    )
                    # Fill the lost block's seq so the receiver's reorder buffer
                    # doesn't wait on it. The re-produced block arrives later
                    # under a new seq.
                    consumer, key = self._consumers[push.split_idx]
                    consumer._push_split_deliver.remote(
                        key, epoch_id, push.seq, _LostBlock()
                    )
                    external_tasks.report_lost_input(push.external_task, lost)
                except Exception:
                    logger.warning(
                        f"Push to split {push.split_idx} (seq {push.seq}) "
                        "failed; not retrying it.",
                        exc_info=True,
                    )
                    external_tasks.report_other_failure(push.external_task)
                else:
                    external_tasks.report_completion(push.external_task)
            if ready:
                self._update_external_consumer_bytes()

    def _finish_split(self, epoch_id: int, split_idx: int) -> None:
        executor_to_shutdown = None
        with self._lock:
            # notify_split_finished is fire-and-forget and this actor runs
            # calls concurrently, so a consumer's notify for epoch e can run
            # after its own start_epoch call has helped release the barrier
            # into epoch e + 1. The barrier already tore epoch e down, so
            # there is nothing left to finish.
            flow = self._flows.get(split_idx)
            if epoch_id != self._cur_epoch or flow is None:
                return
            # The consumer can notify that it finished and then die before its
            # pusher sees the death.
            if split_idx in self._finished_splits:
                return
            self._finished_splits.add(split_idx)
            if self._external_consumer_tasks is not None:
                self._external_consumer_tasks.finish_split(split_idx)
            logger.debug(
                f"Split {split_idx} epoch {epoch_id} finished; sent "
                f"{flow.rows_pushed} rows, {flow.rows_consumed} consumed."
            )
            flow.finish()
            if self._consumers_per_split > 1 and self._current_executor is not None:
                self._current_executor.discard_output_split(split_idx)
            if (
                len(self._finished_splits) == self._n
                and self._current_executor is not None
            ):
                executor_to_shutdown = self._current_executor
        self._update_external_consumer_bytes()
        # Shut down outside the lock (joins the scheduling thread).
        if executor_to_shutdown is not None:
            logger.debug(
                f"All splits finished epoch {epoch_id}; shutting down executor."
            )
            executor_to_shutdown.shutdown(force=True)

    def _update_external_consumer_bytes(self) -> None:
        """Report bytes sent to consumers but not yet consumed; this paces
        the producer.

        The row window only gates what's sent. Without this feed, a fast
        producer runs the whole epoch ahead of slow consumers and spills.
        """
        with self._lock:
            executor, flows = self._current_executor, self._flows
        if executor is None or not flows:
            return
        with self._pacing_lock:
            k = self._consumers_per_split
            if k == 1:
                total = sum(flow.in_flight_bytes() for flow in flows.values())
            else:
                # Replicas of a shard receive the same ordered byte stream.
                total = 0
                for first in range(0, self._n, k):
                    windows = []
                    for slot in range(first, first + k):
                        flow = flows[slot]
                        with flow.cond:
                            windows.append((flow.bytes_consumed, flow.bytes_pushed))
                    total += byte_ranges_size(windows)
            try:
                executor.set_external_consumer_bytes(total)
            except Exception:
                # The executor may be mid-shutdown during an epoch transition.
                pass
