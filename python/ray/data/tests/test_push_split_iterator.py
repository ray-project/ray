"""Tests for the push-based streaming_split (push_split_iterator.py)."""

import threading
import time
from types import SimpleNamespace
from typing import Any, List, Optional

import numpy as np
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
from ray.data.tests.util import Counter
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
        shuffle_seed: Optional[int] = None,
    ) -> None:
        assert self._thread is None or not self._thread.is_alive()
        self._result = None

        def _run():
            try:
                batches = []
                rows = 0
                for batch in self._it.iter_batches(
                    batch_size=batch_size,
                    prefetch_batches=prefetch_batches,
                    local_shuffle_buffer_size=2 * batch_size
                    if shuffle_seed is not None
                    else None,
                    local_shuffle_seed=shuffle_seed,
                ):
                    rows += len(batch["id"])
                    batches.append(batch["id"].tolist())
                    if delay_s:
                        time.sleep(delay_s)
                    if max_rows is not None and rows >= max_rows:
                        break
                self._result = {"rows": rows, "batches": batches}
            except BaseException as e:  # noqa: BLE001 - surfaced via epoch_result
                self._result = e

        self._thread = threading.Thread(target=_run, daemon=True)
        self._thread.start()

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


@pytest.mark.parametrize("push", [False, True], ids=["pull", "push"])
def test_tensor_parallel_shards(ray_start_regular_shared, push):
    # pyrefly: ignore[missing-attribute]  # @ray.remote adds ActorClass.options
    counter = Counter.options(num_cpus=0).remote()

    def preprocess(row):
        ray.get(counter.increment.remote())
        return row

    ds = ray.data.range(32, override_num_blocks=8).map(preprocess)
    consumers_per_split = np.int64(2)
    if push:
        readers = streaming_split_push_based(
            ds, 2, equal=True, consumers_per_split=consumers_per_split
        )
    else:
        readers = ds.streaming_split(
            2, equal=True, consumers_per_split=consumers_per_split
        )
    consumers = _make_consumers(readers)

    for epoch in (1, 2):
        # One rank exits early, then rejoins for the next full epoch.
        options = [{"batch_size": 3, "shuffle_seed": 42} for _ in readers]
        if epoch == 1:
            options[0]["max_rows"] = 3
        a, b, c, d = [r["batches"] for r in _run_epochs(consumers, options)]
        assert a == (b[:1] if epoch == 1 else b)
        assert c == d
        assert sum(map(len, b)) == sum(map(len, c)) == 16
        assert sorted(i for batch in b + c for i in batch) == list(range(32))
        assert ray.get(counter.get.remote()) == 32 * epoch


@pytest.mark.parametrize("push", [False, True], ids=["pull", "push"])
@pytest.mark.parametrize("at_barrier", [False, True])
def test_replicated_owner_shutdown_wakes_readers(
    ray_start_regular_shared, push, at_barrier
):
    # pyrefly: ignore[no-matching-overload]  # Actor concurrency is a supported option.
    @ray.remote(num_cpus=0, max_concurrency=2)
    class Reader(PushSplitReceiverMixin):
        def first(self, shard):
            self.batches = iter(shard.iter_batches(batch_size=1, prefetch_batches=0))
            return len(next(self.batches)["id"])

        def drain(self):
            return sum(len(batch["id"]) for batch in self.batches)

    ds = ray.data.range(1000, override_num_blocks=20)
    shards = (
        streaming_split_push_based(ds, 1, consumers_per_split=2)
        if push
        else ds.streaming_split(1, consumers_per_split=2)
    )
    # Both concrete split iterators expose their coordinator internally.
    shard: Any = shards[0]
    coord = shard._coord_actor
    # pyrefly: ignore[missing-attribute]  # @ray.remote adds ActorClass.remote
    ranks = [Reader.remote() for _ in shards]
    first = ranks[0].first.remote(shards[0])
    if at_barrier:

        def waiting(c):
            return bool(c._next_consumers) if push else 0 not in c._unarrived_splits

        wait_for_condition(
            lambda: ray.get(coord.__ray_call__.remote(waiting)), timeout=30
        )
    else:
        assert ray.get([first, ranks[1].first.remote(shards[1])], timeout=30) == [1, 1]
        ray.kill(ranks[1])
    ray.get(coord.shutdown_executor.remote(), timeout=15)
    with pytest.raises(RuntimeError, match="Owner closed"):
        ray.get(first if at_barrier else ranks[0].drain.remote(), timeout=15)
    if push and not at_barrier:
        state: Any = ray.get(coord.debug_state.remote(), timeout=15)
        assert not any(state["unconsumed_refs"].values())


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
        pushed_by_split = state.get("rows_pushed", {})
        for split, pushed in pushed_by_split.items():
            outstanding = pushed - state["rows_consumed"][split]
            assert outstanding <= target_rows + block_rows, state
            # Refs to sent-but-unconsumed blocks are held (so Ray Data counts
            # them), but never more than the window's worth.
            assert state["unconsumed_refs"][split] <= max_held_blocks, state
            held_refs_seen |= state["unconsumed_refs"][split] > 0
        if any(pushed_by_split.values()):
            sampled += 1
        time.sleep(0.5)
    assert sampled == 5, "producer never started pushing"
    assert held_refs_seen, "no refs held for in-flight blocks"
    _wait_for_epoch_results(consumers)


def test_push_split_materialize_not_supported(ray_start_regular_shared):
    ds = ray.data.range(100)
    iterators = streaming_split_push_based(ds, 1)
    with pytest.raises(NotImplementedError, match="iter_batches"):
        iterators[0].materialize()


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
        assert recorded_ids == [
            row_id for batch in result["batches"] for row_id in batch
        ]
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
        if not state:  # The consumer threads have not joined the epoch yet.
            return False
        target = state["target_rows"][1]
        in_flight = state["rows_pushed"][1] - state["rows_consumed"][1]
        return 0 < target <= in_flight and state["rows_pushed"][1] < 2000

    # Its pusher is parked and its split still has output in the executor, so
    # nothing but the consumer's death can finish the split.
    wait_for_condition(dying_split_parked_with_rows_left, timeout=60)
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
def test_replicated_push_loss_fails_all_readers(ray_start_regular_shared):
    ds = ray.data.range(1000, override_num_blocks=20)
    # Even a nonzero error budget must not skip a block on only one rank.
    ds.context.max_errored_blocks = 1
    readers = streaming_split_push_based(ds, 1, consumers_per_split=2)
    consumers = [
        *_make_consumers(readers[:1], lose_first_block=True),
        *_make_consumers(readers[1:]),
    ]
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
    assert sorted(i for r in results for batch in r["batches"] for i in batch) == list(
        range(1000)
    )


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
