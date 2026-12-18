# Adapted from ray-project/ray PR #67180 by wangzhigang1999.
"""Completion must release tasks without bypassing output backpressure."""

from unittest.mock import MagicMock

import pytest

import ray
from ray._common.test_utils import SignalActor, wait_for_condition
from ray.data._internal.execution.block_ref_counter import BlockRefCounter
from ray.data._internal.execution.interfaces import (
    ExecutionOptions,
    physical_operator,
)
from ray.data._internal.execution.interfaces.physical_operator import (
    DataOpTask,
    TaskPullRequest,
    TaskPullResponse,
)
from ray.data._internal.execution.metadata_fetcher import (
    InlineMetadataFetcher,
    MetadataFetcher,
    ThreadedMetadataFetcher,
)
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.operators.map_transformer import (
    BlockMapTransformFn,
    MapTransformer,
)
from ray.data._internal.execution.streaming_executor_state import (
    OutputBackpressureGuard,
    build_streaming_topology,
    process_completed_tasks,
)
from ray.data._internal.execution.util import make_ref_bundles
from ray.data._internal.stats import Timer
from ray.data.block import BlockAccessor
from ray.data.context import DataContext
from ray.exceptions import GetTimeoutError, ObjectLostError


@pytest.fixture
def local_ray():
    ray.init(num_cpus=2, include_dashboard=False)
    try:
        yield
    finally:
        ray.shutdown()


def test_zero_budget_preserves_pending_pair(monkeypatch):
    generator = MagicMock()
    generator._stream_exhausted.return_value = True
    task = DataOpTask(0, generator, MagicMock(spec=BlockRefCounter), "test")
    task._pending_block_ref = ray.ObjectRef.from_random()
    task._pending_meta_ref = ray.ObjectRef.from_random()
    pair = (task._pending_block_ref, task._pending_meta_ref)
    fetcher = MagicMock(spec=MetadataFetcher)
    wait = MagicMock()
    monkeypatch.setattr(ray, "wait", wait)

    assert (
        task.on_data_ready(max_to_read=TaskPullRequest.zero(), metadata_fetcher=fetcher)
        == TaskPullResponse()
    )
    assert (task._pending_block_ref, task._pending_meta_ref) == pair
    assert not task.is_drained()
    generator._next_sync.assert_not_called()
    wait.assert_not_called()
    fetcher.in_data_ready_done.assert_not_called()


def test_zero_budget_retries_terminal_without_blocking(monkeypatch):
    generator = MagicMock()
    generator._stream_exhausted.return_value = True
    terminal = ray.ObjectRef.from_random()
    generator.completed.return_value = terminal
    task = DataOpTask(0, generator, MagicMock(spec=BlockRefCounter), "test")
    fetcher = MagicMock(spec=MetadataFetcher)
    clock = MagicMock()
    clock.monotonic.side_effect = [100.0, 100.0, 101.0]
    wait = MagicMock(side_effect=[([], [terminal]), ([terminal], [])])
    get = MagicMock(return_value=None)
    monkeypatch.setattr(physical_operator, "time", clock)
    monkeypatch.setattr(ray, "wait", wait)
    monkeypatch.setattr(ray, "get", get)

    assert (
        task.on_data_ready(max_to_read=TaskPullRequest.zero(), metadata_fetcher=fetcher)
        == TaskPullResponse()
    )
    assert (
        task.on_data_ready(max_to_read=TaskPullRequest.zero(), metadata_fetcher=fetcher)
        == TaskPullResponse()
    )
    assert wait.call_count == 1
    assert not task.is_drained()
    assert (
        task.on_data_ready(max_to_read=TaskPullRequest.zero(), metadata_fetcher=fetcher)
        == TaskPullResponse()
    )
    wait.assert_called_with([terminal], timeout=0, fetch_local=True)
    get.assert_called_once_with(terminal, timeout=0)
    fetcher.in_data_ready_done.assert_called_once_with(task)
    generator._next_sync.assert_not_called()


def test_zero_budget_retries_when_ready_terminal_get_times_out(monkeypatch):
    generator = MagicMock()
    generator._stream_exhausted.return_value = True
    terminal = ray.ObjectRef.from_random()
    generator.completed.return_value = terminal
    task = DataOpTask(0, generator, MagicMock(spec=BlockRefCounter), "test")
    fetcher = MagicMock(spec=MetadataFetcher)
    clock = MagicMock(return_value=1.0)
    wait = MagicMock(return_value=([terminal], []))
    get = MagicMock(side_effect=[GetTimeoutError("not locally ready"), None])
    monkeypatch.setattr(physical_operator.time, "monotonic", clock)
    monkeypatch.setattr(ray, "wait", wait)
    monkeypatch.setattr(ray, "get", get)

    request = TaskPullRequest.zero()
    assert (
        task.on_data_ready(max_to_read=request, metadata_fetcher=fetcher)
        == TaskPullResponse()
    )
    assert not task.is_drained()
    fetcher.in_data_ready_done.assert_not_called()

    assert (
        task.on_data_ready(max_to_read=request, metadata_fetcher=fetcher)
        == TaskPullResponse()
    )
    wait.assert_called_once_with([terminal], timeout=0, fetch_local=True)
    get.assert_called_once_with(terminal, timeout=0)

    clock.return_value += 1.0
    assert (
        task.on_data_ready(max_to_read=request, metadata_fetcher=fetcher)
        == TaskPullResponse()
    )
    assert task.is_drained()
    assert get.call_count == 2
    fetcher.in_data_ready_done.assert_called_once_with(task)
    generator._next_sync.assert_not_called()


def test_zero_budget_propagates_tracked_terminal_loss(monkeypatch):
    generator = MagicMock()
    generator._stream_exhausted.return_value = True
    terminal = ray.ObjectRef.from_random()
    generator.completed.return_value = terminal
    tracked = MagicMock()
    task = DataOpTask(
        0,
        generator,
        MagicMock(spec=BlockRefCounter),
        "test",
        lineage_task_id="tracked:0",
        block_ready_callback=tracked,
    )
    fetcher = MagicMock(spec=MetadataFetcher)
    monkeypatch.setattr(ray, "wait", MagicMock(return_value=([terminal], [])))
    error = ObjectLostError(terminal.hex(), None, "terminal loss")
    monkeypatch.setattr(ray, "get", MagicMock(side_effect=error))

    with pytest.raises(ObjectLostError) as caught:
        task.on_data_ready(max_to_read=TaskPullRequest.zero(), metadata_fetcher=fetcher)
    assert caught.value is error
    assert not task.is_drained()
    tracked.assert_called_once_with(terminal)
    fetcher.in_data_ready_done.assert_not_called()


@pytest.mark.parametrize("threaded", [False, True])
def test_zero_budget_releases_task_resources_with_queued_output(local_ray, threaded):
    """Completion releases task CPU accounting without forgetting queued bytes."""
    release = SignalActor.remote()

    def transform(blocks, ctx):
        yield from blocks
        # Keep the generator alive until its only output has reached the queue.
        ray.get(release.wait.remote())

    context = DataContext.get_current()
    inputs = make_ref_bundles([[42]])
    source = InputDataBuffer(context, [])
    op = MapOperator.create(
        MapTransformer([BlockMapTransformFn(transform, disable_block_shaping=True)]),
        source,
        context,
        ray_remote_args={"num_cpus": 1},
    )
    counter = BlockRefCounter()
    topology = build_streaming_topology(op, ExecutionOptions(), counter)
    guard = MagicMock(spec=OutputBackpressureGuard)
    guard.should_unblock.return_value = False

    class OutputBudget:
        name = "TestOutputBudget"
        budget = None

        def max_task_output_bytes_to_read(self, candidate):
            return self.budget if candidate is op else None

    policy = OutputBudget()
    fetcher = ThreadedMetadataFetcher() if threaded else InlineMetadataFetcher()
    fetcher.start()

    def step():
        assert (
            process_completed_tasks(
                topology, [policy], 0, guard, metadata_fetcher=fetcher
            ).num_errored_blocks
            == 0
        )

    try:
        op.add_input(inputs[0], 0)
        task = op.get_active_tasks()[0]

        def output_queued():
            step()
            return len(topology[op].output_queue) == 1

        wait_for_condition(output_queued)
        assert op.current_logical_usage().cpu == 1
        queued_bytes = topology[op].output_queue_bytes()
        assert queued_bytes > 0
        live_bytes = counter.get_object_store_memory_usage(op.id)
        assert live_bytes > 0

        policy.budget = 0
        ray.get(release.send.remote())
        ray.get(task.get_waitable().completed(), timeout=20)

        def task_finished():
            step()
            return not op.get_active_tasks()

        try:
            wait_for_condition(task_finished, timeout=5)
        except RuntimeError as error:
            raise AssertionError(
                f"task remained active at zero budget; cpu={op.current_logical_usage().cpu}; "
                f"queue_bytes={topology[op].output_queue_bytes()}; "
                f"live_bytes={counter.get_object_store_memory_usage(op.id)}"
            ) from error
        assert op.current_logical_usage().cpu == 0
        assert topology[op].output_queue_bytes() == queued_bytes
        assert counter.get_object_store_memory_usage(op.id) == live_bytes
        assert len(topology[op].output_queue) == 1
        bundle = topology[op].output_queue.pop()
        block = ray.get(bundle.block_refs[0])
        assert BlockAccessor.for_block(block).to_arrow().to_pydict() == {"id": [42]}
    finally:
        ray.get(release.send.remote())
        fetcher.stop()
        op.shutdown(timer=Timer())
        source.shutdown(timer=Timer())
