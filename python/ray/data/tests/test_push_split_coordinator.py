"""Tests for the push-based streaming_split coordinator."""

import threading
import time
from typing import Any

import pytest

import ray
from ray._common.test_utils import wait_for_condition
from ray.data._internal.iterator.push_split_coordinator import (
    UNBOUNDED_WINDOW_ROWS,
    PushSplitCoordinator,
    _rows_to_charge,
    _SplitFlow,
)
from ray.data._internal.iterator.push_split_iterator import (
    PushSplitReceiverMixin,
)
from ray.data._internal.util import create_streaming_split_dataset

# ---------------------------------------------------------------------------
# _SplitFlow unit tests (no Ray involved).
# ---------------------------------------------------------------------------


def test_flow_window_math():
    flow = _SplitFlow()
    # No window declared yet: nothing may be sent.
    assert flow.rows_to_send() == 0

    flow.report(target_rows=100, consumed_rows=0, consumed_bytes=0)
    assert flow.rows_to_send() == 100

    flow.record_push(num_rows=60, size_bytes=600)
    assert flow.rows_to_send() == 40

    # Whole blocks overshoot the window; sending resumes once consumed.
    flow.record_push(num_rows=60, size_bytes=600)
    assert flow.rows_to_send() == -20
    flow.report(target_rows=100, consumed_rows=60, consumed_bytes=600)
    assert flow.rows_to_send() == 40
    assert flow.in_flight_bytes() == 600


@pytest.mark.parametrize(
    "num_rows,target_rows,expected",
    [
        # A block of known size takes its own rows.
        (10, 100, 10),
        (10, UNBOUNDED_WINDOW_ROWS, 10),
        # A block of unknown size takes the full window.
        (None, 100, 100),
        (None, 0, 1),
        # An unbounded window paces nothing, so the block takes one row and
        # doesn't hold back the blocks after it.
        (None, UNBOUNDED_WINDOW_ROWS, 1),
    ],
)
def test_rows_to_charge(num_rows, target_rows, expected):
    assert _rows_to_charge(num_rows, target_rows) == expected


def test_flow_unbounded_window_keeps_room_after_unknown_size_block():
    flow = _SplitFlow()
    flow.report(UNBOUNDED_WINDOW_ROWS, 0, 0)
    flow.record_push(_rows_to_charge(None, flow.target_rows), 100)
    assert flow.rows_to_send() > 0


def test_flow_finish_clears_contribution():
    flow = _SplitFlow()
    flow.report(target_rows=100, consumed_rows=0, consumed_bytes=0)
    flow.record_push(num_rows=50, size_bytes=500)

    flow.finish()
    assert flow.in_flight_bytes() == 0
    assert flow.rows_to_send() == 0

    # A late report (sent before the consumer finished) doesn't reopen it.
    flow.report(target_rows=100, consumed_rows=10, consumed_bytes=100)
    assert flow.rows_to_send() == 0
    assert flow.in_flight_bytes() == 0

    # Neither does a push recorded by a sender that was mid-fetch.
    flow.record_push(num_rows=50, size_bytes=500)
    assert flow.in_flight_bytes() == 0


def test_flow_holds_refs_until_consumed():
    flow = _SplitFlow()
    flow.report(target_rows=100, consumed_rows=0, consumed_bytes=0)
    flow.record_push(num_rows=10, size_bytes=100, block_ref="b0")
    flow.record_push(num_rows=10, size_bytes=0, block_ref="b1")
    flow.record_push(num_rows=10, size_bytes=200, block_ref="b2")
    assert flow.num_unconsumed_refs() == 3

    # Consuming b0's bytes releases b0 and the empty block after it.
    flow.report(target_rows=100, consumed_rows=10, consumed_bytes=100)
    assert flow.num_unconsumed_refs() == 1

    # A partial byte count doesn't release b2.
    flow.report(target_rows=100, consumed_rows=10, consumed_bytes=150)
    assert flow.num_unconsumed_refs() == 1
    flow.report(target_rows=100, consumed_rows=10, consumed_bytes=50)
    assert flow.num_unconsumed_refs() == 0

    flow.record_push(num_rows=10, size_bytes=100, block_ref="b3")
    flow.finish()
    assert flow.num_unconsumed_refs() == 0
    # Nothing is held for a push recorded after finishing.
    flow.record_push(num_rows=10, size_bytes=100, block_ref="b4")
    assert flow.num_unconsumed_refs() == 0


def test_flow_wait_for_room_wakes_on_report():
    flow = _SplitFlow()
    assert not flow.wait_for_room(timeout=0.01)

    def report_later():
        time.sleep(0.2)
        flow.report(target_rows=10, consumed_rows=0, consumed_bytes=0)

    thread = threading.Thread(target=report_later)
    thread.start()
    start = time.monotonic()
    assert flow.wait_for_room(timeout=30)
    # Woken by the report, not by the timeout.
    assert time.monotonic() - start < 10
    thread.join()


# ---------------------------------------------------------------------------
# Coordinator actor tests.
# ---------------------------------------------------------------------------


@ray.remote(num_cpus=0)
class _Receiver(PushSplitReceiverMixin):
    # No iterator creates receive state for these keys, so any deliveries
    # are dropped.
    pass


def _get(ref: Any) -> Any:
    # Actor method results are untyped; keep type checkers from assuming the
    # list overload of ray.get.
    return ray.get(ref)


def _make_coordinator(num_rows: int = 100, n: int = 2):
    split_dataset = create_streaming_split_dataset(
        ray.data.range(num_rows), n, equal=True
    )
    # pyrefly: ignore[missing-attribute]  # @ray.remote hides ActorClass.options
    coordinator = PushSplitCoordinator.options(max_concurrency=n + 2).remote(
        split_dataset, n
    )
    ray.get(
        [
            # pyrefly: ignore[missing-attribute]  # @ray.remote hides .remote
            coordinator.register_consumer.remote(i, _Receiver.remote(), key=f"test:{i}")
            for i in range(n)
        ]
    )
    return coordinator


def test_barrier_starts_one_epoch_for_all_splits(ray_start_regular_shared):
    coordinator = _make_coordinator()

    assert ray.get([coordinator.start_epoch.remote(i) for i in range(2)]) == [0, 0]
    assert ray.get([coordinator.start_epoch.remote(i) for i in range(2)]) == [1, 1]


def test_barrier_waits_for_every_split(ray_start_regular_shared):
    coordinator = _make_coordinator()

    first = coordinator.start_epoch.remote(0)
    ready, _ = ray.wait([first], timeout=1)
    assert not ready, "epoch started before all splits arrived"

    second = coordinator.start_epoch.remote(1)
    assert ray.get([first, second]) == [0, 0]


@pytest.mark.parametrize("split_idx", [-1, 2])
def test_start_epoch_rejects_out_of_range_split(ray_start_regular_shared, split_idx):
    coordinator = _make_coordinator()
    with pytest.raises(ValueError, match="split_idx must be between"):
        _get(coordinator.start_epoch.remote(split_idx))


def test_teardown_failure_fails_epoch_for_all_splits(ray_start_regular_shared):
    coordinator = _make_coordinator()
    assert ray.get([coordinator.start_epoch.remote(i) for i in range(2)]) == [0, 0]

    def _failing_teardown(self):
        raise RuntimeError("teardown failed")

    # Make the previous epoch's teardown fail at the next barrier.
    ray.get(
        coordinator.__ray_call__.remote(
            lambda self: setattr(
                self, "_teardown_epoch", _failing_teardown.__get__(self)
            )
        )
    )
    # Every split gets the error instead of hanging.
    refs = [coordinator.start_epoch.remote(i) for i in range(2)]
    for ref in refs:
        with pytest.raises(Exception, match="teardown failed"):
            ray.get(ref, timeout=60)

    # Once teardown works again, the next epoch starts for every split.
    ray.get(
        coordinator.__ray_call__.remote(lambda self: delattr(self, "_teardown_epoch"))
    )
    epochs = ray.get([coordinator.start_epoch.remote(i) for i in range(2)], timeout=60)
    assert epochs[0] == epochs[1]


def test_register_rejects_out_of_range_split(ray_start_regular_shared):
    coordinator = _make_coordinator()
    receiver = _Receiver.remote()  # pyrefly: ignore[missing-attribute]
    with pytest.raises(ValueError, match="split_idx must be between"):
        _get(coordinator.register_consumer.remote(2, receiver, key="test:2"))


def test_request_rows_only_updates_current_epoch(ray_start_regular_shared):
    coordinator = _make_coordinator()
    ray.get([coordinator.start_epoch.remote(i) for i in range(2)])

    _get(coordinator.request_rows.remote(0, 0, 400, 50, 500))
    # Stale (and future) epochs are ignored.
    _get(coordinator.request_rows.remote(1, -1, 999, 999, 999))
    _get(coordinator.request_rows.remote(1, 5, 999, 999, 999))

    state = _get(coordinator.debug_state.remote())
    assert state["target_rows"] == {0: 400, 1: 0}
    assert state["rows_consumed"] == {0: 50, 1: 0}
    assert state["bytes_consumed"] == {0: 500, 1: 0}

    # A new epoch starts with fresh flow state.
    ray.get([coordinator.start_epoch.remote(i) for i in range(2)])
    state = _get(coordinator.debug_state.remote())
    assert state["target_rows"] == {0: 0, 1: 0}
    assert state["rows_consumed"] == {0: 0, 1: 0}


def test_shutdown_executor_stops_pushers(ray_start_regular_shared):
    coordinator = _make_coordinator()
    ray.get([coordinator.start_epoch.remote(i) for i in range(2)])

    def _num_live_pushers(self) -> int:
        return sum(t.is_alive() for t in self._pusher_threads)

    assert _get(coordinator.__ray_call__.remote(_num_live_pushers)) == 2

    _get(coordinator.shutdown_executor.remote())
    wait_for_condition(
        lambda: _get(coordinator.__ray_call__.remote(_num_live_pushers)) == 0
    )


def test_executor_shuts_down_after_all_splits_finish(ray_start_regular_shared):
    coordinator = _make_coordinator()
    ray.get([coordinator.start_epoch.remote(i) for i in range(2)])

    _get(coordinator.notify_split_finished.remote(0, 0))
    # A stale-epoch notification doesn't count.
    _get(coordinator.notify_split_finished.remote(-1, 1))
    assert not _get(coordinator._is_executor_shutdown.remote())

    _get(coordinator.notify_split_finished.remote(0, 1))
    wait_for_condition(lambda: _get(coordinator._is_executor_shutdown.remote()))


def test_dataset_metadata(ray_start_regular_shared):
    coordinator = _make_coordinator()

    assert _get(coordinator.get_dataset_schema.remote()).names == ["id"]
    tag = _get(coordinator.get_dataset_tag.remote(1))
    assert tag["split_index"] == "1"
    # Fetched before the first epoch, the tag names that epoch's run (0).
    assert tag["dataset"].endswith("_0")


def test_stats_include_coordinator_overhead(ray_start_regular_shared):
    coordinator = _make_coordinator()
    ray.get([coordinator.start_epoch.remote(i) for i in range(2)])
    _get(coordinator.request_rows.remote(0, 0, 400, 0, 0))

    stats = _get(coordinator.stats.remote())
    assert stats.streaming_split_coordinator_s.get() > 0


def test_get_dataset_schema_during_active_execution_raises(ray_start_regular_shared):
    from ray._common.test_utils import SignalActor
    from ray.exceptions import RayTaskError

    started = SignalActor.remote()  # pyrefly: ignore[missing-attribute]
    blocker = SignalActor.remote()  # pyrefly: ignore[missing-attribute]

    def blocking_fn(row):
        ray.get(started.send.remote())
        ray.get(blocker.wait.remote())
        return row

    split_dataset = create_streaming_split_dataset(
        ray.data.range(10, override_num_blocks=2).map(blocking_fn), 2, equal=True
    )
    # pyrefly: ignore[missing-attribute]  # @ray.remote hides ActorClass.options
    coordinator = PushSplitCoordinator.options(max_concurrency=4).remote(
        split_dataset, 2
    )
    ray.get(
        [
            # pyrefly: ignore[missing-attribute]  # @ray.remote hides .remote
            coordinator.register_consumer.remote(i, _Receiver.remote(), key=f"test:{i}")
            for i in range(2)
        ]
    )
    ray.get([coordinator.start_epoch.remote(i) for i in range(2)])
    ray.get(started.wait.remote())

    with pytest.raises(RayTaskError, match="Cannot call schema()"):
        _get(coordinator.get_dataset_schema.remote())

    ray.get(blocker.send.remote())
    _get(coordinator.shutdown_executor.remote())


def test_empty_prequery_preserves_active_execution_schema_guard(
    ray_start_regular_shared,
):
    import pyarrow as pa

    from ray._common.test_utils import SignalActor
    from ray.exceptions import RayTaskError

    @ray.remote(num_cpus=0)
    class _Gate:
        def __init__(self):
            self._open = False

        def open(self):
            self._open = True

        def is_open(self) -> bool:
            return self._open

    gate = _Gate.remote()  # pyrefly: ignore[missing-attribute]
    started = SignalActor.remote()  # pyrefly: ignore[missing-attribute]
    blocker = SignalActor.remote()  # pyrefly: ignore[missing-attribute]

    def empty_then_blocking(batch):
        if not ray.get(gate.is_open.remote()):
            return pa.table({})
        ray.get(started.send.remote())
        ray.get(blocker.wait.remote())
        return batch

    # UDF erases static schema; pre-query sees 0 rows/0 cols (None), then Epoch 0
    # runs actively after gate opens and must still raise RuntimeError.
    ds = ray.data.range(4, override_num_blocks=2).map_batches(
        empty_then_blocking, batch_format="pyarrow"
    )
    split_dataset = create_streaming_split_dataset(ds, 1, equal=True)
    # pyrefly: ignore[missing-attribute]
    coordinator = PushSplitCoordinator.options(max_concurrency=4).remote(
        split_dataset, 1
    )
    # pyrefly: ignore[missing-attribute]
    ray.get(coordinator.register_consumer.remote(0, _Receiver.remote(), key="test:0"))

    assert _get(coordinator.get_dataset_schema.remote()) is None

    ray.get(gate.open.remote())
    ray.get(coordinator.start_epoch.remote(0))
    ray.get(started.wait.remote())

    with pytest.raises(RayTaskError, match="Cannot call schema()"):
        _get(coordinator.get_dataset_schema.remote())

    ray.get(blocker.send.remote())
    _get(coordinator.shutdown_executor.remote())


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
