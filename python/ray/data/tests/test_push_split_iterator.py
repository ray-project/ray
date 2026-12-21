"""Tests for the push-based streaming_split (push_split_iterator.py)."""

import threading
import time
from types import SimpleNamespace
from typing import Any, List, Optional

import pyarrow as pa
import pytest

import ray
from ray._common.test_utils import wait_for_condition
from ray.data._internal.iterator.push_split_coordinator import (
    _BlockPush,
    _EndOfEpoch,
    _ExecutorError,
)
from ray.data._internal.iterator.push_split_iterator import (
    PushSplitReceiverMixin,
    _BlockDelivery,
    _PushReceiver,
    streaming_split_push_based,
)
from ray.data.context import DataContext
from ray.data.tests.conftest import restore_data_context  # noqa: F401
from ray.exceptions import ObjectLostError
from ray.job_config import JobConfig

# ---------------------------------------------------------------------------
# _PushReceiver unit tests (no Ray involved).
# ---------------------------------------------------------------------------


def _drain(q) -> List[Any]:
    items = []
    while not q.empty():
        items.append(q.get_nowait())
    return items


def test_receiver_reorders_out_of_order_deliveries():
    receiver = _PushReceiver()
    receiver.begin_epoch(0)

    receiver.deliver(0, 1, _BlockPush(size_bytes=10, num_rows=5), "b1")
    # seq 0 hasn't arrived: nothing released yet.
    assert receiver.queue.qsize() == 0

    receiver.deliver(0, 0, _BlockPush(size_bytes=10, num_rows=5), "b0")
    items = _drain(receiver.queue)
    assert [item.block for item in items] == ["b0", "b1"]
    assert all(isinstance(item, _BlockDelivery) for item in items)


def test_receiver_eof_is_sequenced():
    receiver = _PushReceiver()
    receiver.begin_epoch(0)

    # EOF (seq 2) arrives before both blocks: it must not overtake them.
    receiver.deliver(0, 2, _EndOfEpoch(0))
    receiver.deliver(0, 1, _BlockPush(size_bytes=1, num_rows=1), "b1")
    assert receiver.queue.qsize() == 0
    receiver.deliver(0, 0, _BlockPush(size_bytes=1, num_rows=1), "b0")

    items = _drain(receiver.queue)
    assert [type(item) for item in items] == [
        _BlockDelivery,
        _BlockDelivery,
        _EndOfEpoch,
    ]


def test_receiver_drops_stale_or_early_deliveries():
    receiver = _PushReceiver()
    # Before begin_epoch, every delivery is dropped.
    receiver.deliver(0, 0, _BlockPush(size_bytes=1, num_rows=1), "early")
    assert receiver.queue.qsize() == 0

    receiver.begin_epoch(1)
    # Stale epoch dropped, current epoch delivered.
    receiver.deliver(0, 0, _BlockPush(size_bytes=1, num_rows=1), "stale")
    receiver.deliver(1, 0, _BlockPush(size_bytes=1, num_rows=1), "current")
    items = _drain(receiver.queue)
    assert [item.block for item in items] == ["current"]


def test_receiver_error_bypasses_sequencing():
    receiver = _PushReceiver()
    receiver.begin_epoch(0)

    # A sequencing gap is open (seq 0 missing), but errors fail fast.
    receiver.deliver(0, 1, _BlockPush(size_bytes=1, num_rows=1), "b1")
    error = _ExecutorError(RuntimeError("boom"))
    receiver.deliver_error(0, error)
    assert receiver.queue.get_nowait() is error


def test_receiver_reset_swaps_queue():
    receiver = _PushReceiver()
    receiver.begin_epoch(0)
    receiver.deliver(0, 0, _BlockPush(size_bytes=1, num_rows=1), "old")
    old_queue = receiver.queue

    receiver.reset()
    receiver.begin_epoch(1)
    receiver.deliver(1, 0, _BlockPush(size_bytes=1, num_rows=1), "new")

    # A generator stuck on the old epoch's queue sees nothing new; the new
    # epoch's queue holds only the new delivery.
    assert old_queue.qsize() == 1
    item = receiver.queue.get_nowait()
    assert isinstance(item, _BlockDelivery) and item.block == "new"


def test_receiver_tracks_queued_bytes():
    receiver = _PushReceiver()
    receiver.begin_epoch(0)
    # Out of order: seq 1 waits in the reorder buffer and isn't queued yet.
    receiver.deliver(0, 1, _BlockPush(size_bytes=30, num_rows=3), block="b1")
    assert receiver.queued_bytes == 0
    receiver.deliver(0, 0, _BlockPush(size_bytes=10, num_rows=1), block="b0")
    assert receiver.queued_bytes == 40

    epoch_queue = receiver.queue
    assert receiver.on_block_popped(epoch_queue, 10) == 30

    # After a reset, a stale generator's pops don't change the new count.
    receiver.reset()
    assert receiver.queued_bytes == 0
    assert receiver.on_block_popped(epoch_queue, 30) == 0


# ---------------------------------------------------------------------------
# End-to-end tests: a minimal consumer actor shaped like a Ray Train worker
# (single-threaded actor, consume loop on a background thread).
# ---------------------------------------------------------------------------


@ray.remote(num_cpus=0)
class _Consumer(PushSplitReceiverMixin):
    def __init__(self, data_iterator, lose_first_block: bool = False):
        self._it = data_iterator
        self._thread: Optional[threading.Thread] = None
        self._result = None
        # Fail the first block delivery with ObjectLostError, like a pushed
        # block lost before the delivery task could read it.
        self._lose_next_block = lose_first_block

    def _push_split_deliver(self, key, epoch_id, seq, item, block=None) -> None:
        if self._lose_next_block and isinstance(item, _BlockPush):
            self._lose_next_block = False
            raise ObjectLostError(ray.ObjectRef.nil().hex(), None, "injected by test")
        super()._push_split_deliver(key, epoch_id, seq, item, block)

    def start_epoch(
        self,
        batch_size: int = 100,
        delay_s: float = 0.0,
        max_rows: Optional[int] = None,
        prefetch_batches: int = 4,
    ) -> None:
        assert self._thread is None or not self._thread.is_alive()
        self._result = None

        def _run():
            try:
                rows = 0
                ids = []
                for batch in self._it.iter_batches(
                    batch_size=batch_size, prefetch_batches=prefetch_batches
                ):
                    rows += len(batch["id"])
                    ids.extend(batch["id"].tolist())
                    if delay_s:
                        time.sleep(delay_s)
                    if max_rows is not None and rows >= max_rows:
                        break
                self._result = {"rows": rows, "ids": ids}
            except BaseException as e:  # noqa: BLE001 - surfaced via epoch_result
                self._result = e

        self._thread = threading.Thread(target=_run, daemon=True)
        self._thread.start()

    def start_materialize(self) -> None:
        assert self._thread is None or not self._thread.is_alive()
        self._result = None

        def _run():
            try:
                materialized = self._it.materialize()
                ids = [row["id"] for row in materialized.take_all()]
                self._result = {"rows": len(ids), "ids": ids}
            except BaseException as e:  # noqa: BLE001 - surfaced via epoch_result
                self._result = e

        self._thread = threading.Thread(target=_run, daemon=True)
        self._thread.start()

    def prefetched_bytes(self) -> int:
        return self._it._iter_stats.iter_prefetched_bytes

    def stats(self) -> str:
        return self._it.stats()

    def schema(self):
        return self._it.schema()

    def epoch_result(self):
        """None while the epoch is still running; raises if it failed."""
        if self._thread is not None and self._thread.is_alive():
            return None
        result = self._result
        if isinstance(result, BaseException):
            raise result
        return result

    def checkpointer_calls(self):
        checkpointer = self._it._checkpointer
        return checkpointer.events, checkpointer.recorded_ids

    def num_receivers(self) -> int:
        # Imported here so this reads the worker process's registry; a
        # module-level name would be pickled by value with this class.
        from ray.data._internal.iterator import push_split_iterator

        return len(push_split_iterator._RECEIVER_REGISTRY)


def _make_consumers(iterators, **kwargs) -> List[Any]:
    # pyrefly: ignore[missing-attribute]  # @ray.remote hides ActorClass.remote
    return [_Consumer.remote(it, **kwargs) for it in iterators]


def _run_epochs(consumers, kwargs_list=None, timeout_s: float = 120.0):
    kwargs_list = kwargs_list or [{}] * len(consumers)
    ray.get([c.start_epoch.remote(**kw) for c, kw in zip(consumers, kwargs_list)])
    return _wait_for_epoch_results(consumers, timeout_s)


def _wait_for_epoch_results(consumers, timeout_s: float = 120.0):
    results = []
    for consumer in consumers:
        deadline = time.monotonic() + timeout_s
        while True:
            result = ray.get(consumer.epoch_result.remote())
            if result is not None:
                results.append(result)
                break
            if time.monotonic() > deadline:
                raise TimeoutError(f"epoch still running after {timeout_s}s")
            time.sleep(0.05)
    return results


def test_push_split_equal_across_epochs(ray_start_regular_shared):
    ds = ray.data.range(1000, override_num_blocks=20)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    consumers = _make_consumers(iterators)

    for _ in range(2):
        results = _run_epochs(consumers)
        assert [r["rows"] for r in results] == [500, 500]


def test_push_split_early_exit_then_full_epoch(ray_start_regular_shared):
    ds = ray.data.range(1000, override_num_blocks=20)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    consumers = _make_consumers(iterators)

    results = _run_epochs(consumers, [{"max_rows": 200}, {}])
    assert results[0]["rows"] == 200
    assert results[1]["rows"] == 500

    # Receive state is dropped when iteration ends, even after an early exit.
    assert ray.get([c.num_receivers.remote() for c in consumers]) == [0, 0]

    # The next epoch recovers and serves full shares.
    results = _run_epochs(consumers)
    assert [r["rows"] for r in results] == [500, 500]
    assert ray.get([c.num_receivers.remote() for c in consumers]) == [0, 0]


def test_push_split_error_propagation(ray_start_regular_shared):
    def _boom(row):
        raise ValueError("boom")

    ds = ray.data.range(100).map(_boom)
    iterators = streaming_split_push_based(ds, 2)
    consumers = _make_consumers(iterators)

    ray.get([c.start_epoch.remote(batch_size=10) for c in consumers])
    for consumer in consumers:

        def _errored(consumer=consumer):
            try:
                return ray.get(consumer.epoch_result.remote()) is not None
            except Exception:
                return True

        wait_for_condition(_errored, timeout=120)
        with pytest.raises(Exception, match="boom"):
            ray.get(consumer.epoch_result.remote())


def test_push_split_flow_control_bounds_buffering(ray_start_regular_shared):
    # 50-row blocks; window = 4 batches x 100 rows = 400 rows. A slow
    # consumer must never have more than window + one block outstanding.
    num_rows, num_blocks = 2000, 40
    block_rows = num_rows // num_blocks
    ds = ray.data.range(num_rows, override_num_blocks=num_blocks)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    consumers = _make_consumers(iterators)

    ray.get([c.start_epoch.remote(delay_s=0.2) for c in consumers])
    coordinator = iterators[0]._coord_actor

    target_rows = 4 * 100
    max_held_blocks = (target_rows + block_rows) // block_rows + 1
    sampled = 0
    held_refs_seen = False
    deadline = time.monotonic() + 120
    while sampled < 5 and time.monotonic() < deadline:
        state: Any = ray.get(coordinator.debug_state.remote())
        for split in state["rows_pushed"]:
            outstanding = state["rows_pushed"][split] - state["rows_consumed"][split]
            assert outstanding <= target_rows + block_rows, state
            # Refs to sent-but-unconsumed blocks are held (so Ray Data counts
            # them), but never more than the window's worth.
            assert state["unconsumed_refs"][split] <= max_held_blocks, state
            held_refs_seen |= state["unconsumed_refs"][split] > 0
        if any(pushed > 0 for pushed in state["rows_pushed"].values()):
            sampled += 1
        time.sleep(0.5)
    assert sampled == 5, "producer never started pushing"
    assert held_refs_seen, "no refs held for in-flight blocks"
    _run_epochs(consumers)


def test_push_split_materialize(ray_start_regular_shared):
    ds = ray.data.range(1000, override_num_blocks=20)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    consumers = _make_consumers(iterators)

    ray.get([c.start_materialize.remote() for c in consumers])
    results = _wait_for_epoch_results(consumers)
    assert [r["rows"] for r in results] == [500, 500]
    assert sorted(results[0]["ids"] + results[1]["ids"]) == list(range(1000))
    # materialize() ends the epoch itself: no receive state is left behind.
    assert ray.get([c.num_receivers.remote() for c in consumers]) == [0, 0]

    # A split can materialize one epoch and iterate batches in the next.
    results = _run_epochs(consumers)
    assert [r["rows"] for r in results] == [500, 500]


def test_push_split_materialize_empty_splits(ray_start_regular_shared):
    ds = ray.data.range(100).filter(lambda row: False)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    consumers = _make_consumers(iterators)

    ray.get([c.start_materialize.remote() for c in consumers])
    results = _wait_for_epoch_results(consumers)
    assert [r["rows"] for r in results] == [0, 0]
    assert ray.get([c.num_receivers.remote() for c in consumers]) == [0, 0]


def test_push_split_materialize_mixed_with_iter_batches(ray_start_regular_shared):
    # One split materializes while the other iterates batches in the same
    # epoch, as a train worker and a validation step may do.
    ds = ray.data.range(1000, override_num_blocks=20)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    consumers = _make_consumers(iterators)

    ray.get(
        [consumers[0].start_materialize.remote(), consumers[1].start_epoch.remote()]
    )
    results = _wait_for_epoch_results(consumers)
    assert [r["rows"] for r in results] == [500, 500]
    assert sorted(results[0]["ids"] + results[1]["ids"]) == list(range(1000))


def test_push_split_materialize_error_propagation(ray_start_regular_shared):
    def _boom(row):
        raise ValueError("boom")

    ds = ray.data.range(100).map(_boom)
    iterators = streaming_split_push_based(ds, 1)
    consumers = _make_consumers(iterators)

    ray.get(consumers[0].start_materialize.remote())

    def _errored():
        try:
            return ray.get(consumers[0].epoch_result.remote()) is not None
        except Exception:
            return True

    wait_for_condition(_errored, timeout=120)
    with pytest.raises(Exception, match="boom"):
        ray.get(consumers[0].epoch_result.remote())
    assert ray.get(consumers[0].num_receivers.remote()) == 0


def test_push_split_stats_match_pull_split(ray_start_regular_shared):
    """The push split reports the coordinator overhead time, like the pull
    split, and no prefetched bytes after an epoch.
    ``test_receiver_tracks_queued_bytes`` covers the prefetched bytes count."""
    ds = ray.data.range(1000, override_num_blocks=20)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    consumers = _make_consumers(iterators)
    _run_epochs(consumers)

    # Nothing is prefetched once the epoch ends.
    assert ray.get([c.prefetched_bytes.remote() for c in consumers]) == [0, 0]
    for stats in ray.get([c.stats.remote() for c in consumers]):
        assert "Streaming split coordinator overhead time" in stats


def test_push_split_checkpointing_records_yielded_row_ids(ray_start_regular_shared):
    # Define the class in the test so cloudpickle sends it by value. The
    # consumer actor can't import this test module.
    class _RecordingCheckpointer:
        """Stands in for ``RowIDBasedDataIteratorCheckpointer``. It records the
        calls that ``CheckpointingBatchIterator`` makes, in the consumer actor."""

        def __init__(self):
            self._id_column = "id"
            self._checkpoint_config = SimpleNamespace(generate_id_column=False)
            self.events: List[str] = []
            self.recorded_ids: List[int] = []

        def start_epoch(self) -> None:
            self.events.append("start_epoch")

        def end_epoch(self) -> None:
            self.events.append("end_epoch")

        def record_yielded_batch(self, batch) -> None:
            self.recorded_ids.extend(batch.metadata.row_ids.column("id").to_pylist())

    ds = ray.data.range(1000, override_num_blocks=20)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    for it in iterators:
        it._enable_checkpointing(
            _RecordingCheckpointer()  # pyrefly: ignore[bad-argument-type]
        )
    consumers = _make_consumers(iterators)

    results = _run_epochs(consumers)

    all_ids = []
    for consumer, result in zip(consumers, results):
        events, recorded_ids = ray.get(consumer.checkpointer_calls.remote())
        assert events == ["start_epoch", "end_epoch"]
        # Each split records exactly the row IDs it yielded, in order.
        assert recorded_ids == result["ids"]
        all_ids.extend(recorded_ids)
    assert sorted(all_ids) == list(range(1000))


def test_push_split_requires_actor_host(ray_start_regular_shared):
    ds = ray.data.range(100)
    iterators = streaming_split_push_based(ds, 1)
    with pytest.raises(RuntimeError, match="PushSplitReceiverMixin"):
        next(iter(iterators[0].iter_batches(batch_size=10)))


@ray.remote(num_cpus=0)
class _TaskThreadConsumer(PushSplitReceiverMixin):
    def iterate(self, data_iterator):
        # Runs on the default actor's task thread, which also has to run
        # the delivery tasks.
        next(iter(data_iterator.iter_batches(batch_size=10)))


def test_push_split_rejects_actor_task_thread(ray_start_regular_shared):
    ds = ray.data.range(100)
    iterators = streaming_split_push_based(ds, 1)
    consumer = _TaskThreadConsumer.remote()  # pyrefly: ignore[missing-attribute]
    with pytest.raises(Exception, match="background thread"):
        ray.get(consumer.iterate.remote(iterators[0]), timeout=60)


@pytest.mark.parametrize(
    "num_splits,early_query_splits",
    [
        (1, [0]),
        (2, []),
        (2, [0]),
        (2, [0, 1]),
    ],
)
def test_push_split_schema_reconciled_after_early_query(
    ray_start_regular_shared,
    restore_data_context,  # noqa: F811
    num_splits,
    early_query_splits,
):
    ctx = DataContext.get_current()
    ctx.enforce_schemas = True
    ctx.execution_options.preserve_order = True

    @ray.remote(num_cpus=0)
    class CallCounter:
        def __init__(self):
            self.calls = 0

        def inc(self) -> int:
            self.calls += 1
            return self.calls

        def get(self) -> int:
            return self.calls

    counter = CallCounter.remote()  # pyrefly: ignore[missing-attribute]

    def transform(batch: pa.Table) -> pa.Table:
        ray.get(counter.inc.remote())
        seed = batch.column("seed")[0].as_py()
        return pa.table(
            {
                "id": pa.array([seed * 2, seed * 2 + 1], type=pa.int64()),
                "score": [None, None] if seed == 0 else [0.8, 0.9],
            }
        )

    ds = ray.data.from_arrow(
        [pa.table({"seed": [0]}), pa.table({"seed": [1]})]
    ).map_batches(
        transform,
        batch_format="pyarrow",
        batch_size=None,
        compute=ray.data.TaskPoolStrategy(size=1),
    )

    iterators = streaming_split_push_based(ds, num_splits)
    consumers = _make_consumers(iterators)

    initial_expected = pa.schema(
        [pa.field("id", pa.int64()), pa.field("score", pa.null())]
    )

    def _consumer_base_schema(consumer: Any) -> Any:
        schema: Any = ray.get(consumer.schema.remote())
        assert schema is not None
        return schema.base_schema

    def _iterator_base_schema(it: Any) -> Any:
        schema = it.schema()
        assert schema is not None
        return schema.base_schema

    for idx in early_query_splits:
        assert _consumer_base_schema(consumers[idx]).equals(initial_expected)
        # Repeated schema() calls must hit the coordinator cache without
        # triggering another limit(1) execution.
        assert _iterator_base_schema(iterators[idx]).equals(initial_expected)

    expected_pre_calls = 1 if early_query_splits else 0
    assert ray.get(counter.get.remote()) == expected_pre_calls

    results = _run_epochs(consumers)
    assert sum(r["rows"] for r in results) == 4

    calls_after_epoch = expected_pre_calls + 2
    assert ray.get(counter.get.remote()) == calls_after_epoch

    reconciled_expected = pa.schema(
        [pa.field("id", pa.int64()), pa.field("score", pa.float64())]
    )
    for it, consumer in zip(iterators, consumers):
        reported = _consumer_base_schema(consumer)
        assert reported.equals(reconciled_expected)
        assert _iterator_base_schema(it).equals(reconciled_expected)
        assert pa.array([0.8], type=reported.field("score").type).to_pylist() == [0.8]

    assert ray.get(counter.get.remote()) == calls_after_epoch


def test_push_split_schema_evolution_across_epochs(
    ray_start_regular_shared,
    restore_data_context,  # noqa: F811
):
    ctx = DataContext.get_current()
    ctx.enforce_schemas = True
    ctx.execution_options.preserve_order = True

    @ray.remote(num_cpus=0)
    class EpochState:
        def __init__(self):
            self.epoch = 0
            self.calls = 0

        def set_epoch(self, epoch: int) -> None:
            self.epoch = epoch

        def record_call(self) -> int:
            self.calls += 1
            return self.epoch

        def get_calls(self) -> int:
            return self.calls

    state = EpochState.remote()  # pyrefly: ignore[missing-attribute]

    def transform(batch: pa.Table) -> pa.Table:
        epoch = ray.get(state.record_call.remote())
        seed = batch.column("seed")[0].as_py()
        if epoch == 0:
            vals = pa.array([seed + 1, seed + 2], type=pa.int32())
        else:
            vals = pa.array([2**40 + seed, 2**40 + seed + 1], type=pa.int64())
        return pa.table(
            {
                "id": pa.array([seed * 2, seed * 2 + 1], type=pa.int64()),
                "val": vals,
            }
        )

    ds = ray.data.from_arrow(
        [pa.table({"seed": [0]}), pa.table({"seed": [1]})]
    ).map_batches(
        transform,
        batch_format="pyarrow",
        batch_size=None,
        compute=ray.data.TaskPoolStrategy(size=1),
    )

    iterators = streaming_split_push_based(ds, 2)
    consumers = _make_consumers(iterators)

    int32_schema = pa.schema([pa.field("id", pa.int64()), pa.field("val", pa.int32())])
    int64_schema = pa.schema([pa.field("id", pa.int64()), pa.field("val", pa.int64())])

    def _consumer_base_schema(consumer: Any) -> Any:
        schema: Any = ray.get(consumer.schema.remote())
        assert schema is not None
        return schema.base_schema

    def _iterator_base_schema(it: Any) -> Any:
        schema = it.schema()
        assert schema is not None
        return schema.base_schema

    # Query schema before Epoch 0 (repeatedly and across both consumers).
    assert _consumer_base_schema(consumers[0]).equals(int32_schema)
    assert _iterator_base_schema(iterators[0]).equals(int32_schema)
    assert _consumer_base_schema(consumers[1]).equals(int32_schema)
    assert ray.get(state.get_calls.remote()) == 1

    # Epoch 0: emits int32.
    results = _run_epochs(consumers)
    assert sum(r["rows"] for r in results) == 4
    assert ray.get(state.get_calls.remote()) == 3

    # Switch UDF state for Epoch 1, then query schema between epochs:
    # cached Epoch 0 schema is returned without triggering a limit(1) run.
    ray.get(state.set_epoch.remote(1))
    assert _consumer_base_schema(consumers[0]).equals(int32_schema)
    assert _consumer_base_schema(consumers[1]).equals(int32_schema)
    assert ray.get(state.get_calls.remote()) == 3

    # Epoch 1: emits int64.
    results = _run_epochs(consumers)
    assert sum(r["rows"] for r in results) == 4
    assert ray.get(state.get_calls.remote()) == 5

    # After Epoch 1, both consumers report the updated int64 runtime schema
    # without extra dataset executions.
    for it, consumer in zip(iterators, consumers):
        reported = _consumer_base_schema(consumer)
        assert reported.equals(int64_schema)
        assert _iterator_base_schema(it).equals(int64_schema)
        assert pa.array([2**40], type=reported.field("val").type).to_pylist() == [
            2**40
        ]
    assert ray.get(state.get_calls.remote()) == 5


@pytest.mark.parametrize(
    "ray_start_regular_shared",
    [{"job_config": JobConfig(_disable_job_level_lineage_reconstruction=True)}],
    indirect=True,
    ids=["data_reconstruction_on"],
)
def test_push_split_dead_consumer_does_not_block_other_splits(
    ray_start_regular_shared,
):
    """With lineage reconstruction on, the executor stays alive until every
    split finishes. A consumer that dies never finishes its split, so its
    pusher finishes it, and the other split still gets its end of epoch."""
    ds = ray.data.range(4000, override_num_blocks=40)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    coordinator = iterators[0]._coord_actor
    healthy, dying = _make_consumers(iterators)
    ray.get(healthy.start_epoch.remote())
    # Slow enough that the dying consumer's window stays full.
    ray.get(dying.start_epoch.remote(delay_s=60))

    def dying_split_parked_with_rows_left() -> bool:
        state: Any = ray.get(coordinator.debug_state.remote())
        target = state["target_rows"][1]
        in_flight = state["rows_pushed"][1] - state["rows_consumed"][1]
        return 0 < target <= in_flight and state["rows_pushed"][1] < 2000

    # Its pusher is parked and its split still has output in the executor, so
    # nothing but the consumer's death can finish the split.
    wait_for_condition(dying_split_parked_with_rows_left)
    ray.kill(dying)

    (result,) = _wait_for_epoch_results([healthy], timeout_s=60)
    assert result["rows"] == 2000


@pytest.mark.parametrize(
    "ray_start_regular_shared",
    [{"job_config": JobConfig(_disable_job_level_lineage_reconstruction=True)}],
    indirect=True,
    ids=["data_reconstruction_on"],
)
def test_push_split_lost_block_fails_unsupported_plan(ray_start_regular_shared):
    """With lineage reconstruction on, Ray Core can't recover a lost block, and
    neither can Ray Data for a plan it doesn't support. Losing a pushed block
    fails the epoch on every split instead of hanging."""
    ds = ray.data.range(1000, override_num_blocks=20)
    # Ray Data lineage reconstruction doesn't support ordered output. Only this
    # dataset's own context copy changes.
    ds.context.execution_options.preserve_order = True
    iterators = streaming_split_push_based(ds, 2)
    consumers = _make_consumers(iterators, lose_first_block=True)
    ray.get([c.start_epoch.remote() for c in consumers])

    for consumer in consumers:
        with pytest.raises(ObjectLostError):
            _wait_for_epoch_results([consumer], timeout_s=60)


@pytest.mark.parametrize(
    "ray_start_regular_shared",
    [{"job_config": JobConfig(_disable_job_level_lineage_reconstruction=True)}],
    indirect=True,
    ids=["data_reconstruction_on"],
)
def test_push_split_equal_reconstructs_lost_block_on_its_split(
    ray_start_regular_shared,
):
    """An equal split loses a pushed block on one split. Lineage reconstruction
    re-produces it on the split that lost it, so every row arrives exactly once
    and the splits stay equal."""
    # 50-row blocks that divide evenly, so no block is sliced.
    ds = ray.data.range(1000, override_num_blocks=20)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    consumers = [
        *_make_consumers(iterators[:1], lose_first_block=True),
        *_make_consumers(iterators[1:]),
    ]

    results = _run_epochs(consumers)
    assert [r["rows"] for r in results] == [500, 500]
    assert sorted(results[0]["ids"] + results[1]["ids"]) == list(range(1000))


@pytest.mark.parametrize(
    "ray_start_regular_shared",
    [{"job_config": JobConfig(_disable_job_level_lineage_reconstruction=True)}],
    indirect=True,
    ids=["data_reconstruction_on"],
)
def test_push_split_watcher_failure_fails_every_split(ray_start_regular_shared):
    """If the thread that resolves pushes fails, the pushes it was waiting on
    are never reported. Every split gets the error instead of waiting on them
    forever."""
    ds = ray.data.range(1000, override_num_blocks=20)
    iterators = streaming_split_push_based(ds, 2, equal=True)
    coordinator = iterators[0]._coord_actor

    def _fail_on_lost_block(self):
        from ray.data._internal.iterator import push_split_coordinator

        def _failing_record_loss(*args, **kwargs):
            raise RuntimeError("record_loss failed by test")

        # Patches the class in the coordinator's process only.
        push_split_coordinator._SplitFlow.record_loss = _failing_record_loss

    ray.get(coordinator.__ray_call__.remote(_fail_on_lost_block))
    # The lost block sends the watcher down the path that now fails.
    consumers = _make_consumers(iterators, lose_first_block=True)
    ray.get([c.start_epoch.remote() for c in consumers])

    for consumer in consumers:
        with pytest.raises(Exception, match="record_loss failed by test"):
            _wait_for_epoch_results([consumer], timeout_s=60)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
