import logging
import threading
import time
from typing import TYPE_CHECKING, Dict, Iterator, List, Optional, Set, Tuple

import ray
from ray.data._internal.block_batching.iter_batches import BatchProgress
from ray.data._internal.execution import streaming_executor_state
from ray.data._internal.execution.interfaces import (
    NodeIdStr,
    RefBundle,
)
from ray.data._internal.logical.operators.streaming_split_operator import StreamingSplit
from ray.data._internal.stats import DatasetStats
from ray.data._internal.util import byte_ranges_size
from ray.data.context import DataContext
from ray.data.iterator import DataIterator
from ray.types import ObjectRef
from ray.util.debug import log_once

if TYPE_CHECKING:

    from ray.data.dataset import Dataset, Schema

logger = logging.getLogger(__name__)


BLOCKED_CLIENT_WARN_TIMEOUT = 30


class StreamSplitDataIterator(DataIterator):
    """Implements a collection of iterators over a shared data stream."""

    YIELD_LOG_INTERVAL_S = 10

    @staticmethod
    def create(
        base_dataset: "Dataset",
        n: int,
        locality_hints: Optional[List[NodeIdStr]],
        *,
        consumers_per_split: int = 1,
    ) -> List["StreamSplitDataIterator"]:
        """Create a split iterator from the given base Dataset and options.

        See also: `Dataset.streaming_split`.
        """
        consumers_per_split = int(consumers_per_split)
        num_readers = n * consumers_per_split
        # All readers can be blocked at the epoch barrier concurrently.
        # We add 1 to the concurrency to allow for a shutdown_executor thread to run.
        coord_actor = SplitCoordinator.options(
            max_concurrency=num_readers + 1,
            label_selector={
                ray._raylet.RAY_NODE_ID_KEY: ray.get_runtime_context().get_node_id()
            },
        ).remote(base_dataset, num_readers, locality_hints)

        readers = [
            StreamSplitDataIterator(coord_actor, i, num_readers)
            for i in range(num_readers)
        ]
        for reader in readers:
            reader._is_replicated = consumers_per_split > 1
        return readers

    def __init__(
        self,
        coord_actor: ray.actor.ActorHandle,
        output_split_idx: int,
        world_size: int,
    ):
        self._coord_actor = coord_actor
        self._output_split_idx = output_split_idx
        self._world_size = world_size
        self._iter_stats = DatasetStats(metadata={}, parent=None)
        # Epoch this split is currently consuming. Set by ``gen_blocks``
        # once ``start_epoch`` returns (on the async-prefetch filling
        # worker thread); read and cleared by ``_on_iteration_end`` (on
        # the consumer thread). The two threads access this without a
        # lock — ordering is enforced by the protocol: ``start_epoch``
        # must return before any item is yielded, which must happen
        # before the consumer can exit and trigger ``_on_iteration_end``.
        # Plain attribute access (no lock) so this iterator stays
        # picklable, since users pass split iterators to ``@ray.remote``
        # tasks.
        self._active_epoch: Optional[int] = None
        logger.debug(
            f"StreamSplitDataIterator created: split={output_split_idx}, {world_size=}"
        )

    def _to_batch_ref_bundle_iterator(self, progress: Optional[BatchProgress]):
        return self._to_ref_bundle_iterator(progress=progress)

    def _to_ref_bundle_iterator(
        self,
        *,
        progress: Optional[BatchProgress] = None,
    ) -> Tuple[Iterator[RefBundle], Optional[DatasetStats], None]:
        def gen_blocks() -> Iterator[RefBundle]:
            logger.debug(f"Split {self._output_split_idx}: requesting new epoch.")
            cur_epoch = ray.get(
                self._coord_actor.start_epoch.remote(
                    self._output_split_idx, progress is not None
                )
            )
            logger.debug(f"Split {self._output_split_idx}: epoch {cur_epoch} started")

            self._active_epoch = cur_epoch

            # Initial get with 0 prefetched bytes.
            future: ObjectRef[Optional[RefBundle]] = self._coord_actor.get.remote(
                cur_epoch, self._output_split_idx, 0
            )
            last_log_time = 0.0
            while True:
                block_ref_and_md: Optional[RefBundle] = ray.get(future)
                if not block_ref_and_md:
                    break
                else:
                    # Calculate prefetched bytes: BatchIterator's current
                    # prefetch plus the block we just received (which will
                    # be added to BatchIterator's sliding window when we
                    # yield it).
                    prefetched_bytes = (
                        self._iter_stats.iter_prefetched_bytes
                        + block_ref_and_md.size_bytes()
                    )
                    future = self._coord_actor.get.remote(
                        cur_epoch,
                        self._output_split_idx,
                        prefetched_bytes,
                        progress.rows_yielded if progress is not None else None,
                    )
                    yield RefBundle(
                        blocks=block_ref_and_md.blocks,
                        owns_blocks=False,
                        schema=block_ref_and_md.schema,
                    )

                    # Log dispatch progress.
                    now = time.time()
                    if now - last_log_time >= self.YIELD_LOG_INTERVAL_S:
                        last_log_time = now
                        logger.debug(
                            f"Split {self._output_split_idx} epoch "
                            f"{cur_epoch}: consumer resumed after yield"
                        )

            logger.debug(f"Split {self._output_split_idx}: epoch {cur_epoch} exhausted")

        # The prefetched bytes stat should not accumulate across different executions
        # because this stat is used by the StreamingExecutor for backpressure decisions.
        self._iter_stats.iter_prefetched_bytes = 0

        # Return None for executor since StreamSplitDataIterator has its own
        # mechanism for reporting prefetched bytes via SplitCoordinator.
        return gen_blocks(), self._iter_stats, None

    def _on_iteration_end(self, executor) -> None:
        """Fire ``notify_split_finished`` from the consumer's thread.

        Runs synchronously on the consumer's thread from
        ``_iter_batches``'s ``finally`` (normal exhaustion, early
        ``break``, or exception), giving a deterministic shutdown path.
        Putting this on ``gen_blocks``'s ``finally`` instead would not
        work for early ``break``: ``gen_blocks`` runs inside
        ``make_async_gen``'s filling worker thread, which exits via the
        ``interrupted_event`` path without explicitly closing the
        generator — its cleanup is then GC-bound and arbitrarily delayed
        under CI load.

        ``executor`` is always ``None`` here — the executor lives on the
        remote ``SplitCoordinator`` actor and is shut down there once
        every split has finished.
        """
        epoch = self._active_epoch
        if epoch is None:
            # Iteration never started, or already cleaned up.
            return
        self._active_epoch = None
        self._coord_actor.notify_split_finished.remote(epoch, self._output_split_idx)

    def stats(self) -> str:
        """Implements DataIterator."""
        # Merge the locally recorded iter stats and the remotely recorded
        # stream execution stats.
        logger.debug(f"Split {self._output_split_idx}: fetching stats remote")
        stats = ray.get(self._coord_actor.stats.remote())
        summary = stats.to_summary()
        summary.iter_stats = self._iter_stats.to_summary().iter_stats
        summary.iter_stats.streaming_split_coord_time.add(
            stats.streaming_split_coordinator_s.get()
        )
        return summary.to_string()

    def schema(self) -> Optional["Schema"]:
        """Implements DataIterator."""
        return ray.get(self._coord_actor.get_dataset_schema.remote())

    def get_context(self) -> DataContext:
        return ray.get(self._coord_actor.get_dataset_context.remote())

    def world_size(self) -> int:
        """Returns the total number of consumer iterators, including replicas."""
        return self._world_size

    def _get_dataset_tag(self) -> Dict[str, str]:
        return ray.get(self._coord_actor.get_dataset_tag.remote(self._output_split_idx))


@ray.remote(num_cpus=0)
class SplitCoordinator:
    """Coordinator actor for routing blocks to output splits.

    This actor runs a streaming executor locally on its main thread. Clients can
    retrieve results via actor calls running on other threads.
    """

    DISPATCH_LOG_INTERVAL_S = 10

    def __init__(
        self,
        dataset: "Dataset",
        n: int,
        locality_hints: Optional[List[NodeIdStr]],
    ):

        # Set current DataContext.
        # This needs to be a deep copy so that updates to the base dataset's
        # context does not affect this process's global DataContext.
        self._data_context = dataset.context.copy()
        ray.data.DataContext._set_current(self._data_context)

        self._base_dataset = dataset
        self._n = n
        split_op = dataset._logical_plan.dag
        self._consumers_per_split = (
            split_op.consumers_per_split if isinstance(split_op, StreamingSplit) else 1
        )
        self._locality_hints = locality_hints
        self._lock = threading.RLock()
        self._dataset_state_lock = threading.Lock()
        self._schema = None
        self._current_executor = None
        self._shutdown_error: Optional[str] = None

        # Guarded by self._lock.
        self._next_bundle: Dict[int, RefBundle] = {}
        # Each distinct slot must join before the next epoch can start.
        self._unarrived_splits = set(range(n))
        # Splits that have finished consuming the current epoch (via
        # natural exhaustion or early ``break``). Reset on each new
        # epoch. Once every split has finished, the executor is shut
        # down so it stops producing blocks into the object store.
        # Guarded by self._lock.
        self._finished_splits: Set[int] = set()
        self._next_batch_readers: Set[int] = set()
        self._batch_readers: Set[int] = set()
        self._separate_byte_offsets: Set[int] = set()
        self._cur_epoch = -1

        # Track prefetched bytes reported by each client (from BatchIterator).
        # Guarded by self._lock.
        self._client_prefetched_bytes: Dict[int, int] = {}
        # Start/end byte offsets of the last block sent to each replica this epoch.
        self._last_delivery: Dict[int, Tuple[int, int]] = {}

        # Add a new stats field to track coordinator overhead
        self._coordinator_overhead_s = 0.0

        # Per-split row dispatch counters (reset each epoch in _barrier).
        self._num_rows_dispatched: Dict[int, int] = dict.fromkeys(range(n), 0)
        self._last_dispatch_log_time: float = 0.0

        self._output_iterator = None
        # Store the error raised from the `gen_epoch` call.
        self._gen_epoch_error: Optional[Exception] = None

        logger.debug(f"SplitCoordinator created: {n=}, {locality_hints=}")

    def get_dataset_context(self) -> DataContext:
        return self._data_context

    def get_dataset_tag(self, output_split_idx: int) -> Dict[str, str]:
        """Metrics tags for the dataset.

        ``dataset`` is the dataset id and ``split_index`` indicates the split.
        """
        # The tag is for the next epoch; its executor is created lazily, so the run index is not incremented yet.
        return {
            "dataset": self._base_dataset._get_dataset_id_for_next_run(),
            "split_index": str(output_split_idx),
        }

    def get_dataset_schema(self):
        with self._dataset_state_lock:
            if self._schema is not None:
                return self._schema
            if self._current_executor is not None and self._current_executor.is_alive():
                raise RuntimeError(
                    "Cannot call schema() during active dataset execution. "
                    "Call schema() before or after iterating over the dataset, or call "
                    "schema() directly on the source Dataset object."
                )
            self._schema = self._base_dataset.schema()
            return self._schema

    def stats(self) -> DatasetStats:
        """Returns stats from the base dataset."""
        if self._current_executor:
            stats = self._current_executor.get_stats()
        else:
            stats = self._base_dataset._raw_stats()

        # Set the tracked overhead time
        stats.streaming_split_coordinator_s.add(self._coordinator_overhead_s)

        return stats

    def start_epoch(self, split_idx: int, for_batches: bool = False) -> int:
        """Called to start an epoch.

        Args:
            split_idx: The split index of the caller; used as the barrier key
                so all split consumers synchronize before a new epoch starts.
            for_batches: Whether the consumer discards empty blocks when batching.

        Returns:
            Epoch number to use when accessing results via get().
        """

        # Wait for all clients to arrive at the barrier before starting a new epoch.
        epoch_id = self._barrier(split_idx, for_batches)
        return epoch_id

    def _try_start_new_epoch(self, starting_epoch: int):
        with self._lock:
            if self._shutdown_error is not None:
                raise RuntimeError(self._shutdown_error)
            # This check gates that we start epoch only once
            if self._cur_epoch == starting_epoch:
                # Reset state
                self._reset_state()
                # Ratchet epoch
                self._cur_epoch += 1

                try:
                    # Force executor shutdown if present
                    if self._current_executor is not None:
                        self._current_executor.shutdown(force=True)

                    ds = self._base_dataset
                    # Re-execute dataset
                    self._current_executor = ds._create_executor(
                        has_external_consumer=True
                    )
                    self._current_executor.batch_readers = self._batch_readers
                    self._output_iterator = ds._build_bundle_iterator(
                        self._current_executor
                    )
                    # Register the streaming split external consumers with the executor's resource manager.
                    self._current_executor.set_external_consumer_bytes(0)
                    logger.debug(
                        f"Starting epoch {self._cur_epoch} (all {self._n} clients "
                        "synced)."
                    )

                except Exception as e:
                    logger.warning(
                        f"Error creating executor for epoch {self._cur_epoch}: {e}"
                    )
                    self._gen_epoch_error = e

        if self._gen_epoch_error is not None:
            # If there was an error when advancing to the next epoch,
            # re-raise it for all threads.
            raise self._gen_epoch_error

    def _reset_state(self):
        self._unarrived_splits = set(range(self._n))
        self._finished_splits.clear()
        self._batch_readers = self._next_batch_readers
        self._next_batch_readers = set()
        self._next_bundle.clear()
        self._last_delivery.clear()
        self._separate_byte_offsets.clear()
        self._client_prefetched_bytes.clear()
        self._gen_epoch_error = None
        # Reset per-split dispatch counters for the new epoch.
        self._num_rows_dispatched = dict.fromkeys(range(self._n), 0)

    def get(
        self,
        epoch_id: int,
        output_split_idx: int,
        client_prefetched_bytes: int = 0,
        rows_consumed: Optional[int] = None,
    ) -> Optional[RefBundle]:
        """Blocking get operation.

        This is intended to be called concurrently from multiple clients.

        Args:
            epoch_id: The epoch ID from start_epoch().
            output_split_idx: The output split index for this client.
            client_prefetched_bytes: The prefetched bytes reported by the
                client's BatchIterator, used for resource accounting.
            rows_consumed: Rows yielded to the application this epoch. A direct
                block consumer acknowledges the preceding delivery at its next pull.

        Returns:
            The next RefBundle for this split, or None if the epoch is done.
        """
        start_time = time.perf_counter()
        with self._lock:
            if self._shutdown_error is not None:
                raise RuntimeError(self._shutdown_error)
            if epoch_id != self._cur_epoch:
                raise ValueError(
                    "Invalid iterator: the dataset has moved on to another epoch."
                )
            if output_split_idx in self._finished_splits:
                return None
            next_bundle = self._next_bundle.get(output_split_idx)
            output_iterator = self._output_iterator
            num_rows_dispatched = self._num_rows_dispatched[output_split_idx]
            if self._consumers_per_split > 1:
                executor = self._current_executor
                assert executor is not None, "start_epoch() must create the executor"
                executor.record_split_progress(
                    output_split_idx,
                    num_rows_dispatched if rows_consumed is None else rows_consumed,
                    num_rows_dispatched,
                )

        returned_normally = False
        contains_empty_bytes = False
        try:
            while next_bundle is None or not next_bundle.blocks:
                # Block outside the lock on this epoch's iterator.
                next_bundle = output_iterator.get_next(output_split_idx)
                if self._batch_readers and output_split_idx not in self._batch_readers:
                    contains_empty_bytes = any(
                        entry.metadata.num_rows == 0 and entry.metadata.size_bytes
                        for entry in next_bundle.blocks
                    )

            schema = next_bundle.schema
            last_entry = next_bundle.blocks[-1]
            next_bundle = RefBundle(
                blocks=next_bundle.blocks[:-1],
                schema=next_bundle.schema,
                owns_blocks=next_bundle.owns_blocks,
                output_split_idx=next_bundle.output_split_idx,
            )

            with self._lock:
                # A prefetched get can outlive its reader or epoch.
                if self._shutdown_error is not None:
                    raise RuntimeError(self._shutdown_error)
                if (
                    epoch_id != self._cur_epoch
                    or output_split_idx in self._finished_splits
                ):
                    return None
                self._next_bundle[output_split_idx] = next_bundle
                if not next_bundle.blocks:
                    del self._next_bundle[output_split_idx]

                if self._consumers_per_split > 1:
                    if contains_empty_bytes:
                        self._separate_byte_offsets.add(
                            output_split_idx // self._consumers_per_split
                        )
                    _, start = self._last_delivery.get(output_split_idx, (0, 0))
                    self._last_delivery[output_split_idx] = (
                        start,
                        start + (last_entry.metadata.size_bytes or 0),
                    )

                # Update client prefetched bytes and report to resource manager.
                self._client_prefetched_bytes[
                    output_split_idx
                ] = client_prefetched_bytes
                self._report_prefetched_bytes_to_executor()

                # Track per-split row dispatch count.
                self._num_rows_dispatched[output_split_idx] += (
                    last_entry.metadata.num_rows if last_entry.metadata.num_rows else 0
                )
                num_rows_dispatched = self._num_rows_dispatched[output_split_idx]

            self._maybe_log_dispatch(
                split_idx=output_split_idx,
                epoch_id=epoch_id,
                num_rows_dispatched=num_rows_dispatched,
                client_prefetched_bytes=client_prefetched_bytes,
            )

            returned_normally = True
            return RefBundle(
                [last_entry],
                schema=schema,
                owns_blocks=next_bundle.owns_blocks,
            )
        except streaming_executor_state.OutputSplitFinished:
            return None
        except StopIteration:
            if self._shutdown_error is not None:
                raise RuntimeError(self._shutdown_error)
            logger.debug(
                f"Split {output_split_idx} epoch {epoch_id} finished, dispatched "
                f"{num_rows_dispatched} rows."
            )
            return None
        except Exception as e:
            logger.warning(
                f"Split {output_split_idx} epoch {epoch_id} get() failed after "
                f"{num_rows_dispatched} rows: {e}"
            )
            raise
        finally:
            # Clear prefetched bytes on any exit (StopIteration or other
            # exceptions) to avoid stale backpressure data.
            if not returned_normally:
                with self._lock:
                    if (
                        epoch_id == self._cur_epoch
                        and output_split_idx not in self._finished_splits
                    ):
                        self._client_prefetched_bytes[output_split_idx] = 0
                        self._report_prefetched_bytes_to_executor()
            # Track overhead time in the instance variable
            self._coordinator_overhead_s += time.perf_counter() - start_time

    def _get_total_prefetched_bytes(self) -> int:
        """Get the total prefetched bytes including coordinator buffer and clients.

        Must be called while holding self._lock.
        """
        if self._consumers_per_split > 1:
            total = 0
            for first in range(0, self._n, self._consumers_per_split):
                # Once batching omits bytes, its offsets differ from an exact
                # reader's. Sum those two window unions conservatively; actual
                # object-store usage is charged once per ObjectID independently.
                separate = (
                    first // self._consumers_per_split in self._separate_byte_offsets
                )
                windows = ([], [])
                for slot in range(first, first + self._consumers_per_split):
                    if slot not in self._last_delivery:
                        continue
                    start, end = self._last_delivery[slot]
                    # The request reports the FIFO window before this delivery.
                    # The coordinator holds the remainder of the bundle after it.
                    prefetched = self._client_prefetched_bytes.get(slot, 0)
                    reader_windows = windows[separate and slot in self._batch_readers]
                    if prefetched:
                        reader_windows.append((start - prefetched, start))
                    pending = self._next_bundle.get(slot)
                    if pending is not None:
                        reader_windows.append((end, end + pending.size_bytes()))

                # All replicas read the same block sequence. Count overlapping
                # byte ranges once, and count disjoint ranges in full.
                for reader_windows in windows:
                    total += byte_ranges_size(reader_windows)
            return total

        # Bytes buffered in the coordinator.
        total = sum(bundle.size_bytes() for bundle in self._next_bundle.values())
        # Bytes prefetched by each client's BatchIterator.
        total += sum(self._client_prefetched_bytes.values())
        return total

    def _report_prefetched_bytes_to_executor(self) -> None:
        """Report total prefetched bytes to the executor's resource manager.

        Must be called while holding self._lock.
        """
        if self._current_executor is not None:
            total_bytes = self._get_total_prefetched_bytes()
            self._current_executor.set_external_consumer_bytes(total_bytes)

    def get_client_prefetched_bytes(self) -> Dict[int, int]:
        """Get prefetched bytes for each client (for testing)."""
        with self._lock:
            return dict(self._client_prefetched_bytes)

    def _is_executor_shutdown(self) -> bool:
        """Whether the current executor (if any) has been shut down.

        For testing only.
        """
        with self._lock:
            executor = self._current_executor
        return executor is not None and executor._shutdown

    def _maybe_log_dispatch(
        self,
        *,
        split_idx: int,
        epoch_id: int,
        num_rows_dispatched: int,
        client_prefetched_bytes: int,
    ) -> None:
        """Log dispatch progress, throttled to once per interval.

        The intention for throttling is to avoid overwhelming the logs with too many
        messages.
        """
        now = time.time()
        with self._lock:
            if now - self._last_dispatch_log_time < self.DISPATCH_LOG_INTERVAL_S:
                return
            self._last_dispatch_log_time = now

        logger.debug(
            f"Split {split_idx} epoch {epoch_id} returned block: "
            f"{num_rows_dispatched=}, {client_prefetched_bytes=}"
        )

    def shutdown_executor(self):
        """Shuts down the internal data executor."""
        logger.debug(f"Shutting down executor (epoch={self._cur_epoch}).")
        with self._lock:
            replicated = self._consumers_per_split > 1
            if replicated:
                self._shutdown_error = "Owner closed the replicated streaming split"
                self._next_bundle.clear()
                self._client_prefetched_bytes.clear()
            executor = self._current_executor
        if executor is not None:
            executor.shutdown(force=replicated)

    def notify_split_finished(self, epoch_id: int, split_idx: int) -> None:
        """Called by a split iterator when it stops consuming for ``epoch_id``.

        Triggered from ``_on_iteration_end`` on the consumer's thread on
        normal exhaustion, early ``break``, or an exception. Clears this
        split's prefetch state so resource accounting is accurate for the
        remaining consumers, and shuts down the executor once every split
        has finished the current epoch.
        """
        executor_to_shutdown = None
        with self._lock:
            # ``notify_split_finished`` is fire-and-forget on the consumer
            # side; in the time between the consumer firing it and the
            # actor processing it, the other splits may have completed
            # the current epoch and called ``start_epoch`` again, causing
            # ``_try_start_new_epoch`` to advance ``_cur_epoch`` past
            # ``epoch_id``. The state for the old epoch has already been
            # cleared by ``_reset_state``, so there's nothing left to do.
            if epoch_id != self._cur_epoch:
                return
            self._finished_splits.add(split_idx)
            if self._current_executor is not None:
                self._current_executor.discard_output_split(split_idx)

            self._client_prefetched_bytes[split_idx] = 0
            # Drop any blocks buffered for this split — the consumer won't
            # read them and they'd otherwise pin memory until the next epoch.
            self._next_bundle.pop(split_idx, None)
            self._report_prefetched_bytes_to_executor()

            if (
                len(self._finished_splits) == self._n
                and self._current_executor is not None
            ):
                executor_to_shutdown = self._current_executor

        # Shut down outside the lock: ``StreamingExecutor.shutdown`` joins
        # the scheduling thread (up to 2s) and we don't want to block other
        # coordinator calls in the meantime. ``shutdown`` is idempotent.
        if executor_to_shutdown is not None:
            logger.debug(
                f"All splits finished epoch {epoch_id}; shutting down " "executor."
            )
            executor_to_shutdown.shutdown(force=True)

    def _barrier(self, split_idx: int, for_batches: bool) -> int:
        """Arrive and block until the start of the given epoch."""
        # Decrement and await all clients to arrive here.
        with self._lock:
            logger.debug(
                f"Split {split_idx} arriving at barrier for epoch "
                f"{self._cur_epoch + 1}."
            )
            starting_epoch = self._cur_epoch
            if self._shutdown_error is not None:
                raise RuntimeError(self._shutdown_error)
            if split_idx not in self._unarrived_splits:
                raise ValueError(
                    f"Invalid reader {split_idx} or reader already joined this epoch"
                )
            self._unarrived_splits.remove(split_idx)
            if for_batches and self._consumers_per_split > 1:
                self._next_batch_readers.add(split_idx)

        start_time = time.time()
        while (
            self._cur_epoch == starting_epoch
            and self._unarrived_splits
            and self._shutdown_error is None
        ):
            if time.time() - start_time > BLOCKED_CLIENT_WARN_TIMEOUT:
                if log_once(f"stream_split_blocked_{split_idx}_{starting_epoch}"):
                    logger.warning(
                        f"StreamSplitDataIterator(epoch={starting_epoch}, "
                        f"split={split_idx}) blocked waiting on other clients "
                        f"for more than {BLOCKED_CLIENT_WARN_TIMEOUT}s. All "
                        "clients must read from the DataIterator splits at "
                        "the same time. This warning will not be printed again "
                        "for this epoch."
                    )
            time.sleep(0.1)

        # Advance to the next epoch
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
