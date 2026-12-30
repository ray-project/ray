"""Unit tests for the actor-only scheduling loop's wiring: executor selection,
shutdown ordering, and when a step waits instead of spinning."""
import sys
import threading
from types import SimpleNamespace
from typing import Any, Callable, List, Optional, Set
from unittest.mock import MagicMock

import pytest

from ray.data._internal.execution.interfaces import (
    ExecutionResources,
    PhysicalOperator,
)
from ray.data._internal.execution.interfaces.physical_operator import (
    DataOpTask,
    TaskPullRequest,
    TaskPullResponse,
)
from ray.data._internal.execution.metadata_fetcher import ThreadedMetadataFetcher
from ray.data._internal.execution.resource_bank import ResourceBankBase
from ray.data._internal.execution.resource_manager import ResourceManager
from ray.data._internal.execution.streaming_executor import (
    StreamingExecutor,
    get_streaming_executor_cls,
)
from ray.data._internal.execution.streaming_executor_state import (
    CompletedTasks,
    Topology,
)
from ray.data._internal.execution.util import FireAndForgetRunner
from ray.data._internal.experimental.execution import (
    streaming_executor as executor_mod,
    streaming_executor_state as state_mod,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
    ExperimentalActorPoolMapOperator,
)
from ray.data._internal.experimental.execution.streaming_executor import (
    ExperimentalStreamingExecutor,
)
from ray.data.context import DataContext


def test_executor_is_selected_per_call_from_the_flag(monkeypatch):
    monkeypatch.setenv("RAY_DATA_ACTOR_ONLY_BACKEND", "1")
    assert (
        get_streaming_executor_cls(DataContext.get_current())
        is ExperimentalStreamingExecutor
    )
    monkeypatch.setenv("RAY_DATA_ACTOR_ONLY_BACKEND", "0")
    assert get_streaming_executor_cls(DataContext.get_current()) is StreamingExecutor


def test_executor_selection_honors_dataset_override(monkeypatch):
    monkeypatch.setenv("RAY_DATA_ACTOR_ONLY_BACKEND", "1")
    ctx = DataContext.get_current().copy()
    ctx._actor_only_backend_override = False
    # The override applies only to the dataset's own context.
    assert (
        get_streaming_executor_cls(ctx),
        get_streaming_executor_cls(DataContext.get_current()),
    ) == (StreamingExecutor, ExperimentalStreamingExecutor)


def test_shutdown_flushes_metrics_after_the_loop_stops():
    """The final metrics flush must not race the scheduling loop: it runs after
    the base shutdown (which stops the loop) and before the bank is cleared."""
    calls = []
    metrics = MagicMock()
    metrics.maybe_update.side_effect = lambda **kwargs: calls.append("flush")
    bank = MagicMock()
    bank.finalize_dataset.side_effect = lambda **kwargs: calls.append("finalize")
    executor = _bare_executor(
        base_shutdown=lambda force, exception=None: calls.append("base_shutdown"),
        resource_bank=bank,
        metrics=metrics,
    )

    executor.shutdown(force=False)

    assert calls == ["base_shutdown", "flush", "finalize"]


def test_shutdown_runs_queued_background_calls():
    """Calls queued by the scheduling loop, up to its last step, run before
    shutdown returns, and the runner's thread stops with the execution."""
    calls = []
    runner = FireAndForgetRunner(name="test-runner")
    executor = _bare_executor(
        base_shutdown=lambda force, exception=None: runner.submit(
            lambda: calls.append("actor")
        ),
        resource_bank=MagicMock(),
        metrics=MagicMock(),
    )
    executor._background_runner = runner

    executor.shutdown(force=False)

    assert calls == ["actor"]
    assert runner._thread is not None and not runner._thread.is_alive()


def test_progress_resources_use_logical_usage_under_actor_only():
    """The actor-only loop never calls ``ResourceManager.update_usages``, so the
    progress bar's per-op ``Resources:`` comes from the operator itself."""
    ctx = DataContext.get_current().copy()
    ctx._actor_only_backend_override = True
    op = MagicMock()
    op.data_context = ctx
    op.running_logical_usage.return_value = ExecutionResources(cpu=3, gpu=1)
    resource_manager = MagicMock(spec=ResourceManager)

    usage_str = ResourceManager.get_op_usage_str(resource_manager, op, verbose=True)

    assert usage_str == "3.0 CPU, 1.0 GPU"


class _StubBaseExecutor(StreamingExecutor):

    base_shutdown: Callable[..., None]

    def shutdown(self, force: bool, exception: Optional[Exception] = None):
        self.base_shutdown(force, exception)


class _ExecutorUnderTest(ExperimentalStreamingExecutor, _StubBaseExecutor):
    pass


def _bare_executor(
    *,
    base_shutdown: Callable[..., None],
    resource_bank: ResourceBankBase,
    metrics: Any,
) -> ExperimentalStreamingExecutor:
    executor = _ExecutorUnderTest.__new__(_ExecutorUnderTest)
    executor.base_shutdown = base_shutdown
    executor._resource_bank = resource_bank
    executor._actor_only_metrics = metrics
    executor._topology = {}
    executor._execution_started = True
    executor._shutdown = False
    executor._shutdown_lock = threading.RLock()
    return executor


def _executor_with(**private_fields: Any) -> ExperimentalStreamingExecutor:
    """An executor built without ``__init__``, with only the given private
    fields and methods set. Name each without its leading underscore."""
    executor = ExperimentalStreamingExecutor.__new__(ExperimentalStreamingExecutor)
    for name, value in private_fields.items():
        setattr(executor, f"_{name}", value)
    return executor


def _finalize_step(
    topology: Topology, completed: CompletedTasks, num_dispatched: int
) -> bool:
    """Stands in for the shared end of a step: keep running."""
    return True


class _Recorder:
    """A stand-in that defines only the methods it is given. Each call
    appends the method's name to ``calls`` and returns the given value; any
    other attribute raises ``AttributeError``."""

    def __init__(self, calls: List[str], **returns: Any):
        self._calls = calls
        self._returns = returns

    def __getattr__(self, name: str) -> Callable[..., Any]:
        if name.startswith("_") or name not in self._returns:
            raise AttributeError(name)

        def method(*args: Any, **kwargs: Any) -> Any:
            self._calls.append(name)
            return self._returns[name]

        return method


class _FakeBank(ResourceBankBase):
    """Records each finalize, so a test can tell whether a flush read a bank
    that another thread had already cleared."""

    def __init__(self):
        self.num_finalizes = 0

    def finalize_dataset(self, *, ops: Set[PhysicalOperator]) -> None:
        self.num_finalizes += 1


class _FakeMetrics:
    """Records, for each flush, how many finalizes had run before it."""

    def __init__(self, bank: _FakeBank):
        self._bank = bank
        self.finalizes_seen_by_flush: List[int] = []

    def maybe_update(self, *, topology, resource_bank, force: bool) -> None:
        self.finalizes_seen_by_flush.append(self._bank.num_finalizes)


def test_concurrent_shutdowns_flush_and_finalize_exactly_once():
    """Every split consumer of a streaming_split calls shutdown, so several
    threads can be in it at once. Only one may run the final flush + finalize;
    if two do, one thread's finalize clears the bank while the other is still
    flushing, and the flush reads a node with live outputs but no cumulative
    totals (a negative "freed")."""
    num_threads = 4
    # Hold every caller inside the base shutdown until all have arrived, so
    # each decides whether to finalize before any of them marks the executor
    # shut down.
    all_inside_base = threading.Barrier(num_threads, timeout=10)
    base_lock = threading.Lock()

    def base_shutdown(force, exception=None):
        if executor._shutdown:
            return
        all_inside_base.wait()
        with base_lock:
            executor._shutdown = True

    bank = _FakeBank()
    metrics = _FakeMetrics(bank)
    executor = _bare_executor(
        base_shutdown=base_shutdown, resource_bank=bank, metrics=metrics
    )

    errors: List[Optional[BaseException]] = []

    def call_shutdown():
        try:
            executor.shutdown(force=False)
        except BaseException as e:  # surfaced below
            errors.append(e)

    threads = [threading.Thread(target=call_shutdown) for _ in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    assert not errors
    assert bank.num_finalizes == 1
    # The single flush ran before the bank was cleared.
    assert metrics.finalizes_seen_by_flush == [0]


@pytest.mark.parametrize(
    "num_waiting_consumers, has_queued_outputs, expected_waiting",
    [
        pytest.param(0, False, False, id="no_consumer_waiting"),
        pytest.param(2, False, True, id="consumer_waiting_nothing_queued"),
        pytest.param(2, True, False, id="outputs_queued_for_paused_split"),
    ],
)
def test_escape_hatch_sees_consumption_queued_this_step(
    monkeypatch, num_waiting_consumers, has_queued_outputs, expected_waiting
):
    """Processing completed tasks can drop withheld outputs, which only queues
    their release. The hatch applies that queue first, so it never mistakes
    released outputs for a withheld deadlock. It is also told whether the
    external consumer is waiting with nothing queued for any consumer."""
    from ray.data._internal.experimental.execution import (
        streaming_executor as executor_mod,
    )

    calls: List[Any] = []
    monkeypatch.setattr(
        executor_mod,
        "relieve_output_deadlock",
        lambda **kwargs: calls.append(kwargs["external_consumer_waiting"]),
    )
    output_state = MagicMock(num_waiting_consumers=num_waiting_consumers)
    output_state.has_pending_output_bundles.return_value = has_queued_outputs
    executor = _executor_with(
        last_detection_timestamp=0.0,
        idle_detection_interval_s=0.0,
        output_node=(object(), output_state),
        resource_bank=_Recorder(calls, drain_consumed_blocks=None),
        topology={},
    )

    executor._maybe_run_escape_hatch()

    assert calls == ["drain_consumed_blocks", expected_waiting]


def test_bottleneck_observer_samples_after_tasks_launch():
    """The observer reads slots at one instant. Sampled before the launch,
    every slot a task freed this step looks idle though the launch refills
    it, which made producers look self-limited. It samples after."""
    calls: List[str] = []
    others: List[str] = []
    executor = _executor_with(
        resource_reporter=_Recorder(
            others,
            get_cluster_view=SimpleNamespace(
                reserved_by_node={}, recompute_inflight=False
            ),
            seconds_since_allocation_change=0.0,
        ),
        resource_bank=_Recorder(others, set_node_view=None, drain_consumed_blocks=None),
        actor_only_metrics=_Recorder(others, maybe_update=None),
        cluster_autoscaler=_Recorder(others, try_trigger_scaling=None),
        sizer=_Recorder(
            calls, maybe_build_cluster_state_snapshot=None, observe_after_launch=None
        ),
        metadata_fetcher=_Recorder(others, emit_ready=[], fire_done_callbacks=[]),
        lineage_tracker=None,
        max_errored_blocks=0,
        num_errored_blocks=0,
        topology={},
        # No consumer waits, so the step keeps taken outputs.
        output_node=(
            object(),
            SimpleNamespace(
                num_waiting_consumers=0, has_pending_output_bundles=lambda: False
            ),
        ),
        # Not due: the escape hatch returns at once.
        last_detection_timestamp=float("inf"),
        idle_detection_interval_s=0.0,
        launch_tasks=lambda: calls.append("launch") or 0,
        report_current_usage=lambda: None,
        finalize_scheduling_loop_step=_finalize_step,
        scheduler_wakeup=threading.Event(),
    )

    executor._scheduling_loop_step({})

    assert calls.index("launch") < calls.index("observe_after_launch")


class _PlacementFailedOp(ExperimentalActorPoolMapOperator):
    """An actor-pool op whose last actor placement may have failed.
    Skips the operator's ``__init__``."""

    def __init__(self, placement_failed: bool):
        self._placement_failed = placement_failed


class _RecomputingReporter:
    """Serves cluster views and records recompute requests. A requested
    recompute stays pending until the test says otherwise, and each view
    carries whether one is."""

    def __init__(self, recompute_inflight: bool):
        self.recompute_inflight = recompute_inflight
        self.num_recompute_requests = 0

    def get_cluster_view(self, *, recompute: bool = False) -> Any:
        if recompute:
            self.num_recompute_requests += 1
            self.recompute_inflight = True
        return SimpleNamespace(
            reserved_by_node={"n1": None}, recompute_inflight=self.recompute_inflight
        )

    def seconds_since_allocation_change(self) -> float:
        return 0.0


class _ViewSink:
    """Records each node view the bank receives and each cluster view the
    sizer builds its snapshot from."""

    def __init__(self):
        self.node_views: List[Any] = []
        self.cluster_views: List[Any] = []

    def set_node_view(self, *, node_view: Any) -> None:
        self.node_views.append(node_view)

    def drain_consumed_blocks(self) -> None:
        pass

    def maybe_build_cluster_state_snapshot(self, *, cluster_view: Any, **kwargs):
        self.cluster_views.append(cluster_view)
        return None

    def observe_after_launch(self) -> None:
        pass


@pytest.mark.parametrize(
    "placement_failed, recompute_inflight, num_requests, num_snapshots",
    [
        pytest.param(False, False, 0, 1, id="placed"),
        pytest.param(True, False, 1, 0, id="placement-failed"),
        pytest.param(False, True, 0, 0, id="recompute-in-flight"),
    ],
)
def test_failed_placement_asks_for_recompute_and_holds_sizing(
    monkeypatch, placement_failed, recompute_inflight, num_requests, num_snapshots
):
    """A placement that failed while completed tasks are processed asks for a
    recomputed reservation without waiting for it. Until it arrives the step
    skips sizing, since its view may still list the lost node, but launches
    tasks as usual. The op's flag is cleared either way."""
    from ray.data._internal.experimental.execution import (
        streaming_executor as executor_mod,
    )

    monkeypatch.setattr(
        executor_mod,
        "process_completed_tasks",
        lambda **kwargs: CompletedTasks(num_errored_blocks=0, idle=False),
    )
    op = _PlacementFailedOp(placement_failed)
    reporter = _RecomputingReporter(recompute_inflight)
    sink = _ViewSink()
    launches: List[str] = []
    others: List[str] = []
    executor = _executor_with(
        resource_reporter=reporter,
        resource_bank=sink,
        sizer=sink,
        actor_only_metrics=_Recorder(others, maybe_update=None),
        cluster_autoscaler=_Recorder(others, try_trigger_scaling=None),
        metadata_fetcher=None,
        lineage_tracker=None,
        max_errored_blocks=0,
        num_errored_blocks=0,
        topology={},
        # No consumer waits, so the step keeps taken outputs.
        output_node=(
            object(),
            SimpleNamespace(
                num_waiting_consumers=0, has_pending_output_bundles=lambda: False
            ),
        ),
        # Not due: the escape hatch returns at once.
        last_detection_timestamp=float("inf"),
        idle_detection_interval_s=0.0,
        # Steps that read the op's pool, which this op does not have.
        expire_pending_actors=lambda topology: None,
        release_drained_actors_of_completed_ops=lambda topology: None,
        sample_output_backpressure=lambda topology: None,
        send_output_grants=lambda topology: None,
        launch_tasks=lambda: launches.append("launch") or 0,
        report_current_usage=lambda: None,
        finalize_scheduling_loop_step=_finalize_step,
        scheduler_wakeup=threading.Event(),
    )
    topology: Any = {op: None}

    executor._scheduling_loop_step(topology)

    assert (
        reporter.num_recompute_requests,
        len(sink.cluster_views),
        launches,
        op.get_and_reset_placement_failed_flag(),
    ) == (num_requests, num_snapshots, ["launch"], False)


def test_launch_tasks_goes_consumers_first_and_drains_between_ops():
    """Consumers launch before their producers, and consumption is drained
    after each operator, so a producer launches against the output budget its
    consumers just freed."""
    calls: List[str] = []

    def op(name):
        mock = MagicMock(spec=ExperimentalActorPoolMapOperator)
        mock.can_submit_task.side_effect = [True, False]
        mock.launch_task.side_effect = lambda: calls.append(f"launch {name}")
        mock.has_queued_bundle.return_value = False
        return mock

    producer, consumer = op("producer"), op("consumer")
    executor = ExperimentalStreamingExecutor.__new__(ExperimentalStreamingExecutor)
    executor._topology = {producer: MagicMock(), consumer: MagicMock()}
    executor._resource_bank = MagicMock()
    executor._resource_bank.drain_consumed_blocks.side_effect = lambda: calls.append(
        "drain"
    )
    executor._last_progress_refresh_timestamp = float("inf")

    assert executor._launch_tasks() == 2
    assert calls == ["launch consumer", "drain", "launch producer", "drain"]


class _DrainingOp:
    """An actor-pool op whose draining actors finish one per
    ``process_draining_actors`` call."""

    def __init__(self, num_draining: int):
        self.op = MagicMock(spec=ExperimentalActorPoolMapOperator)
        self.op.has_completed.return_value = False
        self.num_draining = num_draining
        self.num_process_calls = 0
        pool = self.op.actor_pool
        pool.process_draining_actors.side_effect = self._process
        pool.num_draining_actors.side_effect = lambda: self.num_draining

    def _process(self):
        self.num_process_calls += 1
        self.num_draining = max(0, self.num_draining - 1)


def test_completed_op_keeps_releasing_draining_actors_until_none_left():
    fake = _DrainingOp(num_draining=2)
    topology: Any = {fake.op: MagicMock()}
    release = ExperimentalStreamingExecutor._release_drained_actors_of_completed_ops

    # Still running: its own refresh_state drains it.
    release(topology)
    assert fake.num_process_calls == 0

    fake.op.has_completed.return_value = True
    for _ in range(4):
        release(topology)
    # Two calls drain it; with nothing left draining it isn't processed again.
    assert fake.num_process_calls == 2


def test_actors_marked_draining_after_completion_are_released():
    # The sizer marks a completed op's actors draining on a later tick, and
    # lineage reconstruction can run a completed op again: either way they
    # appear after the op completed, and must still be released.
    fake = _DrainingOp(num_draining=0)
    topology: Any = {fake.op: MagicMock()}
    release = ExperimentalStreamingExecutor._release_drained_actors_of_completed_ops
    fake.op.has_completed.return_value = True
    release(topology)
    assert fake.num_process_calls == 0

    fake.num_draining = 3
    for _ in range(3):
        release(topology)

    assert fake.num_draining == 0
    assert fake.num_process_calls == 3


def _one_task_topology(pull_budget: TaskPullRequest):
    """A one-operator topology whose single data task has ``pull_budget``
    and reads nothing."""
    op = MagicMock(spec=ExperimentalActorPoolMapOperator)
    task = MagicMock(spec=DataOpTask)
    task.get_waitable.return_value = "waitable"
    task.task_index.return_value = 0
    task.on_data_ready.return_value = TaskPullResponse()
    op.get_active_tasks.return_value = [task]
    op.task_pull_request.return_value = pull_budget
    op.has_next.return_value = False
    op.has_completed.return_value = True
    state = MagicMock()
    state.op = op
    return {op: state}, task


@pytest.mark.parametrize(
    "pull_budget, waits_on_task",
    [
        pytest.param(
            TaskPullRequest(bytes_to_read=0, blocks_to_read=0), False, id="no_budget"
        ),
        pytest.param(
            TaskPullRequest(bytes_to_read=0, blocks_to_read=4), False, id="no_bytes"
        ),
        pytest.param(
            TaskPullRequest(bytes_to_read=1024, blocks_to_read=0), False, id="no_blocks"
        ),
        pytest.param(
            TaskPullRequest(bytes_to_read=1024, blocks_to_read=4), True, id="budget"
        ),
    ],
)
def test_zero_budget_task_is_not_waited_on(monkeypatch, pull_budget, waits_on_task):
    """A task its operator can't read is left out of ``ray.wait``, since its
    generator usually has output ready and the wait would return at once. It
    is still offered to ``on_data_ready`` so its backpressure time is
    tracked, and a call that waited on and read nothing is idle."""
    waited: List[list] = []

    def fake_wait(waitables, **kwargs):
        waited.append(list(waitables))
        return [], list(waitables)

    monkeypatch.setattr(state_mod.ray, "wait", fake_wait)
    topology, task = _one_task_topology(pull_budget)
    fetcher = MagicMock()
    fetcher.emit_ready_and_fire_done_callbacks.return_value = []

    completed = state_mod.process_completed_tasks(
        topology=topology, max_errored_blocks=0, metadata_fetcher=fetcher
    )

    assert waited == ([["waitable"]] if waits_on_task else [])
    assert completed.idle is not waits_on_task
    if not waits_on_task:
        task.on_data_ready.assert_called_once()


@pytest.mark.parametrize(
    "idle, num_dispatched, relieved, shutdown, waits",
    [
        pytest.param(True, 0, False, False, True, id="idle"),
        pytest.param(False, 0, False, False, False, id="read_or_waited"),
        pytest.param(True, 1, False, False, False, id="launched"),
        pytest.param(True, 0, True, False, False, id="escape_hatch_relieved"),
        pytest.param(True, 0, False, True, False, id="shutting_down"),
    ],
)
def test_step_waits_only_when_it_made_no_progress(
    idle, num_dispatched, relieved, shutdown, waits
):
    """A step that waited on and read nothing, launched nothing and got no
    escape-hatch upgrade would repeat itself, so it waits for a wakeup."""
    executor = ExperimentalStreamingExecutor.__new__(ExperimentalStreamingExecutor)
    executor._shutdown = shutdown
    executor._escape_hatch_relieved = relieved

    made_no_progress = executor._made_no_progress(
        {}, CompletedTasks(num_errored_blocks=0, idle=idle), num_dispatched
    )

    assert made_no_progress is waits


@pytest.mark.parametrize("upgraded_op", [None, object()])
def test_escape_hatch_reports_whether_it_relieved(monkeypatch, upgraded_op):
    monkeypatch.setattr(
        executor_mod, "relieve_output_deadlock", lambda **kwargs: upgraded_op
    )
    executor = ExperimentalStreamingExecutor.__new__(ExperimentalStreamingExecutor)
    executor._last_detection_timestamp = 0.0
    executor._idle_detection_interval_s = 0.0
    executor._output_node = (MagicMock(), MagicMock(num_waiting_consumers=0))
    executor._resource_bank = MagicMock()
    executor._topology = MagicMock()
    executor._actor_only_metrics = MagicMock()

    assert executor._maybe_run_escape_hatch() is (upgraded_op is not None)


@pytest.mark.parametrize("num_ready", [0, 1])
def test_metadata_fetcher_wakes_the_loop_when_it_publishes(num_ready):
    """The fetch thread calls ``on_results`` after publishing, so a loop waiting
    at the end of its step emits the new bundles at once. A pass that
    publishes nothing doesn't wake it."""
    woken: List[bool] = []
    refs: List = ["meta_ref"]  # Stands in for an ObjectRef.
    fetcher = ThreadedMetadataFetcher(
        wait_for_objects=lambda pending, **kwargs: (
            pending[:num_ready],
            pending[num_ready:],
        ),
        get_objects=lambda ready, timeout: [b"meta"] * len(ready),
        on_results=lambda: woken.append(True),
    )

    fetcher._fetch(refs)

    assert woken == ([True] if num_ready else [])


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
