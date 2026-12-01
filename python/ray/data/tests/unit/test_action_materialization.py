import gc
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any, Iterator, List, Optional, Tuple, cast
from unittest.mock import MagicMock

import pyarrow as pa
import pytest

import ray
from ray.data._internal.execution.action_materialization import (
    ActionMaterializationExecution,
    _RetainedInputs,
)
from ray.data._internal.execution.block_ref_counter import BlockRefCounter
from ray.data._internal.execution.execution_callback import ExecutionCallback
from ray.data._internal.execution.interfaces import (
    ExecutionOptions,
    ExecutionResources,
    OutputIterator,
    RefBundle,
)
from ray.data._internal.execution.interfaces.ref_bundle import BlockEntry, BlockSlice
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.union_operator import UnionOperator
from ray.data._internal.execution.resource_manager import ResourceManager
from ray.data._internal.execution.streaming_executor import StreamingExecutor
from ray.data._internal.logical.interfaces import (
    LogicalOperator,
    LogicalPlan,
    PhysicalPlan,
)
from ray.data._internal.logical.operators import InputData, Join, JoinType, Limit, Union
from ray.data._internal.logical.rules import ReuseMaterializedSubplan
from ray.data._internal.logical.rules.reuse_materialized_subplan import (
    SharedSubplan,
    select_shared_subplan,
)
from ray.data._internal.memory_tracing import SharedAllocationLease
from ray.data._internal.metadata_exporter import DataContextMetadata, Topology
from ray.data._internal.stats import (
    DatasetStats,
    ExecutionStatsContext,
    ExecutionStatsSnapshot,
    _StatsActor,
    _StatsManager,
)
from ray.data.block import Block, BlockMetadata
from ray.data.context import DataContext
from ray.types import ObjectRef


@pytest.fixture
def context(monkeypatch: pytest.MonkeyPatch) -> Iterator[DataContext]:
    original = DataContext.get_current()
    context = original.copy()
    context._enable_plan_dag_cse = True
    context._enable_ray_data_reconstruction = False
    context.enable_progress_bars = False
    context.print_on_execution_start = False
    context.enable_auto_log_stats = False
    DataContext._set_current(context)
    monkeypatch.setenv("RAY_DATA_ACTOR_ONLY_BACKEND", "0")
    try:
        yield context
    finally:
        DataContext._set_current(original)


@pytest.fixture
def bundle() -> RefBundle:
    return RefBundle(
        (
            BlockEntry(
                cast(ObjectRef[Block], ray.ObjectRef.from_random()),
                BlockMetadata(2, 32, None, None),
            ),
        ),
        owns_blocks=True,
        schema=pa.schema([("id", pa.int64()), ("value", pa.int64())]),
    )


def _plan(context: DataContext, bundle: RefBundle) -> LogicalPlan:
    source = InputData([bundle])
    producer = Join(
        source,
        source,
        JoinType.INNER,
        ("id",),
        ("id",),
        1,
        right_columns_suffix="_right",
    )
    return LogicalPlan(Union([producer, producer]), context)


def _candidate(plan: LogicalPlan) -> SharedSubplan:
    return SharedSubplan(plan.dag.input_dependencies[0], 2)


def _execution(context: DataContext) -> ActionMaterializationExecution:
    return ActionMaterializationExecution(
        context,
        "test",
        StreamingExecutor(context.copy(), "test", _register_logger=False),
    )


def _owner(
    candidate: SharedSubplan, *, max_bytes: int = 1024, max_entries: int = 100
) -> _RetainedInputs:
    return _RetainedInputs(max_bytes, max_entries, candidate.num_edges)


def _rewrite(
    retained: _RetainedInputs, plan: LogicalPlan, candidate: SharedSubplan
) -> LogicalOperator:
    rule = ReuseMaterializedSubplan(candidate.producer, retained.reader_bundles())
    rewritten = rule.apply(plan)
    retained.logical_inputs = rule.inputs
    return rewritten.dag


@pytest.mark.parametrize(
    "max_bytes,max_reader_edges,expected",
    [(0, 50, False), (512, 0, False), (512, 1, False), (512, 2, True)],
)
def test_selection_needs_complex_reuse(
    context: DataContext,
    bundle: RefBundle,
    monkeypatch: pytest.MonkeyPatch,
    max_bytes: int,
    max_reader_edges: int,
    expected: bool,
) -> None:
    monkeypatch.setattr(ray, "cluster_resources", MagicMock(side_effect=AssertionError))
    monkeypatch.setattr(ray, "get_runtime_context", MagicMock())
    context._enable_plan_dag_cse = False
    plan = _plan(context, bundle)
    selected = select_shared_subplan(
        plan, max_bytes=max_bytes, max_reader_edges=max_reader_edges
    )
    assert (selected is not None) == expected
    if selected is not None:
        assert selected.producer is plan.dag.input_dependencies[0]
    source = InputData([bundle])
    assert (
        select_shared_subplan(
            LogicalPlan(Union([source, source]), context),
            max_bytes=max_bytes,
            max_reader_edges=max_reader_edges,
        )
        is None
    )


def test_unselected_shared_parent_expands_replay_edges(
    context: DataContext, bundle: RefBundle, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ray, "get_runtime_context", MagicMock())
    producer = _plan(context, bundle).dag.input_dependencies[0]
    parent = Union([producer])
    plan = LogicalPlan(Union([parent, parent, producer]), context)
    selected = select_shared_subplan(plan, max_bytes=512, max_reader_edges=50)
    assert selected is not None and selected.num_edges == 3
    retained = _owner(selected)
    try:
        retained.add(bundle)
        rewritten = _rewrite(retained, plan, selected)
        assert len(retained.logical_inputs) == 3
        assert rewritten.input_dependencies[0] is not rewritten.input_dependencies[1]
        assert parent.input_dependencies == [producer]
    finally:
        retained.close()


@pytest.mark.parametrize(
    "setting,value",
    [
        ("_plan_dag_cse_max_retained_bytes", 0),
        ("_plan_dag_cse_max_retained_fraction", 1),
        ("_plan_dag_cse_max_retained_fraction", float("nan")),
        ("_plan_dag_cse_max_retained_fraction", "invalid"),
    ],
)
def test_invalid_retention_configuration_fails_before_execution(
    context: DataContext, bundle: RefBundle, setting: str, value: Any
) -> None:
    setattr(context, setting, value)
    action = _execution(context)
    with pytest.raises(ValueError, match=setting):
        action.execute(_plan(context, bundle), DatasetStats(metadata={}, parent=None))


def test_early_limits_keep_clones(context: DataContext, bundle: RefBundle) -> None:
    plan = _plan(context, bundle)
    producer = plan.dag.input_dependencies[0]
    plan = LogicalPlan(
        Union(
            [
                Limit(1, input_dependencies=[producer]),
                Limit(1, input_dependencies=[producer]),
            ]
        ),
        context,
    )
    assert select_shared_subplan(plan, max_bytes=512, max_reader_edges=50) is None


@pytest.mark.parametrize(
    "mode",
    [
        "disabled",
        "reconstruction",
        "checkpoint",
        "errored_blocks",
        "labels",
        "actor_only",
    ],
)
def test_action_incompatible_execution_modes_keep_clones(
    context: DataContext,
    bundle: RefBundle,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    tmp_path: Path,
) -> None:
    from ray.data._internal.execution import action_materialization
    from ray.data.checkpoint import CheckpointConfig

    context._enable_plan_dag_cse = mode != "disabled"
    context._enable_ray_data_reconstruction = mode == "reconstruction"
    if mode == "checkpoint":
        context.checkpoint_config = CheckpointConfig(
            id_column="id", checkpoint_path=str(tmp_path / "checkpoint")
        )
    if mode == "errored_blocks":
        context.max_errored_blocks = 1
    if mode == "labels":
        context.execution_options.label_selector = {"test": "label"}
    monkeypatch.setattr(
        action_materialization,
        "actor_only_backend_enabled",
        lambda: mode == "actor_only",
    )
    action = _execution(context)
    retention_limit = MagicMock(side_effect=AssertionError("unexpected resource query"))
    fallback = MagicMock(return_value=BundleIterator([]))
    monkeypatch.setattr(action, "_retention_limit", retention_limit)
    monkeypatch.setattr(action, "_execute_consumer", fallback)
    try:
        output = action.execute(
            _plan(context, bundle), DatasetStats(metadata={}, parent=None)
        )
        assert list(output) == []
        retention_limit.assert_not_called()
        fallback.assert_called_once()
    finally:
        action.shutdown(force=True)


@pytest.mark.parametrize("sliced", [False, True])
def test_inputs_have_independent_descriptors_and_full_object_accounting(
    context: DataContext, bundle: RefBundle, sliced: bool
) -> None:
    plan = _plan(context, bundle)
    candidate = _candidate(plan)
    retained = _owner(candidate)
    if sliced:
        bundle = replace(bundle, slices=(BlockSlice(0, 1),))
    try:
        retained.add(bundle)
        retained.add(bundle)
        assert retained.size_bytes == 32
        rewritten = _rewrite(retained, plan, candidate)
        first, second = rewritten.input_dependencies
        assert isinstance(first, InputData)
        assert isinstance(second, InputData)
        assert first is not second
        assert first.input_data[0] is not second.input_data[0]
        assert first.input_data[0].blocks == second.input_data[0].blocks
        assert first.input_data[0].slices == bundle.slices
        assert not first.input_data[0].owns_blocks
        assert plan.dag.input_dependencies == [candidate.producer, candidate.producer]
        first_buffer = InputDataBuffer(context, first.input_data)
        second_buffer = InputDataBuffer(context, second.input_data)
        first_buffer.get_next()
        assert first_buffer._input_data_index == 1
        assert second_buffer._input_data_index == 0
    finally:
        retained.close()


@pytest.mark.parametrize("limit", ["bytes", "metadata"])
def test_retention_overflow_does_not_commit_partial_bundle(
    context: DataContext, bundle: RefBundle, limit: str
) -> None:
    candidate = _candidate(_plan(context, bundle))
    retained = _owner(
        candidate,
        max_bytes=1 if limit == "bytes" else 1024,
        max_entries=1 if limit == "metadata" else 100,
    )
    try:
        with pytest.raises(RuntimeError, match="limit exceeded"):
            retained.add(bundle)
        assert not retained.bundles
        assert not retained.blocks
    finally:
        retained.close()


class BundleIterator(OutputIterator):
    def __init__(self, bundles: List[RefBundle]):
        self._bundles = iter(bundles)

    def get_next(self, output_split_idx=None) -> RefBundle:
        return next(self._bundles)


def _mock_planning(
    monkeypatch: pytest.MonkeyPatch, plan: LogicalPlan, bundles: List[RefBundle]
) -> List[StreamingExecutor]:
    from ray.data._internal.execution import action_materialization

    calls = []
    monkeypatch.setattr(
        action_materialization,
        "select_shared_subplan",
        lambda _, **__: _candidate(plan),
    )
    monkeypatch.setattr(
        ActionMaterializationExecution, "_retention_limit", lambda _: 1024
    )
    monkeypatch.setattr(
        StreamingExecutor,
        "get_stats_snapshot",
        lambda _: ExecutionStatsSnapshot(Topology(), {}, {}, None),
    )
    monkeypatch.setattr(
        action_materialization,
        "create_materialization_stats",
        _mock_materialization_stats,
    )

    def physical_plan(logical: LogicalPlan):
        if isinstance(logical.dag, Join):
            source = InputDataBuffer(logical.context, [], name="Producer")
            return PhysicalPlan(source, {}, logical.context), []
        sources = logical.dag.input_dependencies
        buffers = []
        for source in sources:
            assert isinstance(source, InputData)
            buffers.append(
                InputDataBuffer(logical.context, source.input_data, name=source.name)
            )
        return (
            PhysicalPlan(
                UnionOperator(logical.context, *buffers),
                dict(zip(buffers, sources)),
                logical.context,
            ),
            [],
        )

    def execute(executor, dag, initial_stats=None, callbacks=None, **kwargs):
        calls.append(executor)
        executor._initial_stats = initial_stats
        executor._topology = {}
        executor._execution_started = True
        executor._callbacks = callbacks or []
        executor._stats_context = kwargs.get("stats_context", ExecutionStatsContext())
        if len(calls) == 2:
            assert len(calls) == 2
            assert calls[0]._shutdown
            return BundleIterator(bundles * 2)
        return BundleIterator(bundles)

    def shutdown(executor, force, exception=None):
        if executor._shutdown:
            return
        executor._shutdown = True
        executor._unregister_dataset_logger()
        for callback in executor._callbacks:
            if exception is None:
                callback.after_execution_succeeds(executor)
            else:
                callback.after_execution_fails(executor, exception)

    monkeypatch.setattr(action_materialization, "get_execution_plan", physical_plan)
    monkeypatch.setattr(StreamingExecutor, "execute", execute)
    monkeypatch.setattr(StreamingExecutor, "shutdown", shutdown)
    monkeypatch.setattr(StreamingExecutor, "update_execution_state", lambda *_: None)
    return calls


def _mock_materialization_stats(
    preparation_stats: DatasetStats, snapshot: ExecutionStatsSnapshot, **kwargs: Any
) -> Tuple[DatasetStats, ExecutionStatsContext]:
    name = f"SharedMaterialization({kwargs['reader_edges']} edges)"
    return (
        DatasetStats(metadata={name: []}, parent=preparation_stats, base_name=name),
        ExecutionStatsContext(),
    )


@pytest.mark.parametrize("empty", [False, True])
def test_preparation_completes_before_consumers_and_cleanup_releases_inputs(
    context: DataContext,
    bundle: RefBundle,
    monkeypatch: pytest.MonkeyPatch,
    empty: bool,
) -> None:
    plan = _plan(context, bundle)
    bundles = [] if empty else [bundle]
    calls = _mock_planning(monkeypatch, plan, bundles)
    executor = _execution(context)
    try:
        output = executor.execute(plan, DatasetStats(metadata={}, parent=None))
        assert executor.retained_inputs is not None
        sources = executor.retained_inputs.logical_inputs[:]
        buffers = executor.retained_inputs.physical_inputs[:]
        assert list(output) == bundles * 2
        assert len(calls) == 2
        assert executor.get_stats().parents
        executor.shutdown(force=True)
        assert not executor.retained_inputs.bundles
        assert all(not source.input_data for source in sources)
        assert all(not buffer._input_data for buffer in buffers)
    finally:
        executor.shutdown(force=True)


def test_reader_lease_survives_action_retention_release(
    context: DataContext, bundle: RefBundle
) -> None:
    from ray.data._internal import memory_tracing

    retained = _owner(_candidate(_plan(context, bundle)))
    retained.add(bundle)
    reader = retained.reader_bundles()[0]
    retained.close()
    assert bundle.block_refs[0] in memory_tracing._retained_refs
    del reader
    gc.collect()
    assert bundle.block_refs[0] not in memory_tracing._retained_refs


def test_shutdown_callback_error_does_not_skip_retained_input_cleanup(
    context: DataContext, bundle: RefBundle, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = _plan(context, bundle)
    calls = _mock_planning(monkeypatch, plan, [bundle])
    action = _execution(context)
    output = action.execute(plan, DatasetStats(metadata={}, parent=None))
    assert action.retained_inputs is not None

    class RejectShutdown(ExecutionCallback):
        def after_execution_succeeds(self, executor: StreamingExecutor) -> None:
            raise RuntimeError("shutdown callback failed")

    calls[-1]._callbacks.append(RejectShutdown())
    with pytest.raises(RuntimeError, match="shutdown callback failed"):
        calls[-1].shutdown(force=True)
    assert not action.retained_inputs.blocks
    assert not action.retained_inputs.bundles
    del output


@pytest.mark.parametrize("shutdown_error", [None, RuntimeError("cleanup failed")])
def test_consumer_error_is_preserved_when_action_cleanup_fails(
    context: DataContext,
    monkeypatch: pytest.MonkeyPatch,
    shutdown_error: Optional[Exception],
) -> None:
    from ray.data._internal.execution.action_materialization import (
        _ActionOutputIterator,
    )
    from ray.exceptions import AuthenticationError

    error = AuthenticationError("consumer rejected")
    action = _execution(context)
    output = MagicMock(spec=OutputIterator)
    output.get_next.side_effect = error
    monkeypatch.setattr(action, "shutdown", MagicMock(side_effect=shutdown_error))
    iterator = _ActionOutputIterator(output, action)
    with pytest.raises(AuthenticationError) as raised:
        next(iterator)
    assert raised.value is error
    monkeypatch.setattr(action, "shutdown", lambda **_: None)


def test_cancellation_during_preparation_never_starts_consumers(
    context: DataContext, bundle: RefBundle, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = _plan(context, bundle)
    calls = _mock_planning(monkeypatch, plan, [bundle])
    started = threading.Event()
    cancelled = threading.Event()
    executor = _execution(context)
    execute = StreamingExecutor.execute

    class WaitingIterator(OutputIterator):
        def get_next(self, output_split_idx=None) -> RefBundle:
            started.set()
            assert cancelled.wait(10)
            raise StopIteration

    def start_preparation(active, *args, **kwargs):
        execute(active, *args, **kwargs)
        return WaitingIterator()

    def cancel(active, force, exception=None):
        active._shutdown = True
        active._unregister_dataset_logger()
        if active is executor._preparation_executor:
            cancelled.set()

    monkeypatch.setattr(StreamingExecutor, "execute", start_preparation)
    monkeypatch.setattr(StreamingExecutor, "shutdown", cancel)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            executor.execute, plan, DatasetStats(metadata={}, parent=None)
        )
        try:
            assert started.wait(10)
            executor.shutdown(force=True)
            with pytest.raises(RuntimeError, match="cancelled"):
                future.result(timeout=10)
            assert len(calls) == 1
            assert executor.retained_inputs is not None
        finally:
            cancelled.set()
            executor.shutdown(force=True)


def test_forced_shutdown_waits_for_concurrent_action_cleanup(
    context: DataContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    action = _execution(context)
    entered = threading.Event()
    release = threading.Event()

    def shutdown(force: bool, exception: Optional[Exception] = None) -> None:
        if not entered.is_set():
            entered.set()
            assert release.wait(10)

    monkeypatch.setattr(action.consumer_executor, "shutdown", shutdown)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(action.shutdown, force=False)
        assert entered.wait(10)
        second = pool.submit(action.shutdown, force=True)
        try:
            with pytest.raises(TimeoutError):
                second.result(timeout=0.1)
        finally:
            release.set()
        first.result(timeout=10)
        second.result(timeout=10)


@pytest.mark.parametrize("emitted", [0, 1])
def test_producer_failure_does_not_deliver_partial_results(
    context: DataContext,
    bundle: RefBundle,
    monkeypatch: pytest.MonkeyPatch,
    emitted: int,
) -> None:
    plan = _plan(context, bundle)
    calls = _mock_planning(monkeypatch, plan, [bundle])
    execute = StreamingExecutor.execute

    class FailingIterator(OutputIterator):
        def __init__(self):
            self._emitted = 0

        def get_next(self, output_split_idx=None) -> RefBundle:
            if self._emitted < emitted:
                self._emitted += 1
                return bundle
            raise RuntimeError("producer failed")

    def fail(active, *args, **kwargs):
        execute(active, *args, **kwargs)
        return FailingIterator()

    monkeypatch.setattr(StreamingExecutor, "execute", fail)
    executor = _execution(context)
    with pytest.raises(RuntimeError, match="producer failed"):
        executor.execute(plan, DatasetStats(metadata={}, parent=None))
    assert len(calls) == 1
    assert executor.retained_inputs is not None
    assert not executor.retained_inputs.blocks
    assert not executor.retained_inputs.bundles


def test_rewritten_input_endpoints_release_their_list_copies(
    context: DataContext, bundle: RefBundle
) -> None:
    plan = _plan(context, bundle)
    candidate = _candidate(plan)
    retained = _owner(candidate)
    try:
        retained.add(bundle)
        _rewrite(retained, plan, candidate)
        original = retained.logical_inputs[:]
        copied = [InputData(list(source.input_data)) for source in original]
        buffers = [InputDataBuffer(context, source.input_data) for source in copied]
        physical = PhysicalPlan(
            UnionOperator(context, *buffers), dict(zip(buffers, copied)), context
        )
        retained.bind(physical)
        assert all(not source.input_data for source in original)
        assert all(buffer.has_next() for buffer in buffers)
        retained.close()
        assert all(not source.input_data for source in copied)
        assert all(not buffer._input_data for buffer in buffers)
    finally:
        retained.close()


def test_rewritten_inputs_recheck_the_actual_metadata_footprint(
    context: DataContext, bundle: RefBundle
) -> None:
    plan = _plan(context, bundle)
    candidate = _candidate(plan)
    retained = _owner(candidate, max_entries=20)
    try:
        retained.add(bundle)
        _rewrite(retained, plan, candidate)
        original = retained.logical_inputs[:]
        copied = [
            InputData(list(source.input_data)) for source in (*original, original[0])
        ]
        buffers = [InputDataBuffer(context, source.input_data) for source in copied]
        physical = PhysicalPlan(
            UnionOperator(context, *buffers), dict(zip(buffers, copied)), context
        )
        with pytest.raises(RuntimeError, match="metadata limit exceeded"):
            retained.bind(physical)
    finally:
        retained.close()
    assert all(not source.input_data for source in copied)
    assert all(not buffer._input_data for buffer in buffers)


def test_tracing_failure_releases_all_local_retention(
    context: DataContext, bundle: RefBundle, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ray.data._internal import memory_tracing

    second = replace(
        bundle,
        blocks=(
            BlockEntry(
                cast(ObjectRef[Block], ray.ObjectRef.from_random()),
                bundle.blocks[0].metadata,
            ),
        ),
    )
    candidate = _candidate(_plan(context, bundle))
    retained = _owner(candidate)
    retained.add(bundle)
    retained.add(second)
    monkeypatch.setattr(
        memory_tracing,
        "_trace_deallocation",
        MagicMock(side_effect=RuntimeError("tracer unavailable")),
    )
    with pytest.raises(RuntimeError, match="tracer unavailable"):
        retained.close()
    assert not retained.blocks
    assert not retained.bundles
    assert all(
        ref not in memory_tracing._retained_refs
        for ref in (*bundle.block_refs, *second.block_refs)
    )


def test_retention_reacquired_before_tracing_defers_deallocation(
    context: DataContext, bundle: RefBundle, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ray.data._internal import memory_tracing

    ref = bundle.block_refs[0]
    deallocate = MagicMock()
    trace = memory_tracing.trace_deallocation
    monkeypatch.setattr(memory_tracing, "_trace_deallocation", deallocate)
    memory_tracing.retain_allocation(ref)

    def reacquire(ref: ObjectRef, location: str) -> None:
        memory_tracing.retain_allocation(ref)
        trace(ref, location)

    monkeypatch.setattr(memory_tracing, "trace_deallocation", reacquire)
    memory_tracing.release_allocation(ref, "first owner")
    assert not any(call.args[0] == ref for call in deallocate.call_args_list)
    monkeypatch.setattr(memory_tracing, "trace_deallocation", trace)
    memory_tracing.release_allocation(ref, "second owner")
    assert [call.args for call in deallocate.call_args_list if call.args[0] == ref] == [
        (ref, "first owner")
    ]


def test_derived_bundles_do_not_retain_unreferenced_blocks(
    context: DataContext, bundle: RefBundle, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ray.data._internal import memory_tracing

    second_ref = cast(ObjectRef[Block], ray.ObjectRef.from_random())
    lease = SharedAllocationLease((*bundle.block_refs, second_ref))
    full = RefBundle(
        (
            *bundle.blocks,
            BlockEntry(second_ref, bundle.blocks[0].metadata),
        ),
        schema=bundle.schema,
        owns_blocks=False,
        _shared_allocation_leases=(lease,),
    )
    sliced, remainder = full.slice(1)
    empty = RefBundle(
        (), schema=bundle.schema, owns_blocks=False, _shared_allocation_leases=(lease,)
    )
    assert not empty._shared_allocation_leases
    deallocate = MagicMock()
    monkeypatch.setattr(memory_tracing, "_trace_deallocation", deallocate)
    del lease, full, remainder
    gc.collect()
    assert second_ref not in memory_tracing._retained_refs
    assert bundle.block_refs[0] in memory_tracing._retained_refs
    del sliced
    gc.collect()
    assert bundle.block_refs[0] not in memory_tracing._retained_refs


def test_cancelled_clone_fallback_never_starts_execution(
    context: DataContext, bundle: RefBundle, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ray.data._internal.execution import action_materialization

    executor = _execution(context)
    plan = _plan(context, bundle)
    monkeypatch.setattr(
        action_materialization,
        "select_shared_subplan",
        lambda _, **__: None,
    )

    def cancel_during_planning(logical: LogicalPlan):
        executor.shutdown(force=True)
        return PhysicalPlan(InputDataBuffer(context, []), {}, context), []

    execute = MagicMock()
    monkeypatch.setattr(
        action_materialization, "get_execution_plan", cancel_during_planning
    )
    monkeypatch.setattr(StreamingExecutor, "execute", execute)
    with pytest.raises(RuntimeError, match="cancelled"):
        executor.execute(plan, DatasetStats(metadata={}, parent=None))
    execute.assert_not_called()


@pytest.mark.parametrize("retained_bytes", [0, 40])
def test_retained_bytes_reduce_only_the_consumer_object_store_budget(
    context: DataContext, retained_bytes: int
) -> None:
    sink = MagicMock()
    sink.output_dependencies = []
    options = ExecutionOptions(
        resource_limits=ExecutionResources.for_limits(cpu=3, object_store_memory=200),
        exclude_resources=ExecutionResources(cpu=1, object_store_memory=20),
    )
    context.override_object_store_memory_limit_fraction = 0.5
    manager = ResourceManager(
        {sink: MagicMock()},
        options,
        lambda: ExecutionResources(cpu=8, object_store_memory=1000),
        context,
        BlockRefCounter(add_object_out_of_scope_callback=lambda *_: True),
        retained_input_bytes=retained_bytes,
    )
    limits = manager.get_global_limits()
    assert limits.cpu == 2
    assert limits.object_store_memory == 180 - retained_bytes


def test_shrinking_budget_fails_instead_of_caching_invalid_headroom(
    context: DataContext,
) -> None:
    sink = MagicMock()
    sink.output_dependencies = []
    resources = ExecutionResources(cpu=2, object_store_memory=1000)
    context.override_object_store_memory_limit_fraction = 0.5
    manager = ResourceManager(
        {sink: MagicMock()},
        ExecutionOptions(),
        lambda: resources,
        context,
        BlockRefCounter(add_object_out_of_scope_callback=lambda *_: True),
        retained_input_bytes=100,
    )
    assert manager.get_global_limits().object_store_memory == 400
    resources = ExecutionResources(cpu=2, object_store_memory=200)
    manager._global_limits_last_update_time = 0
    for _ in range(2):
        with pytest.raises(RuntimeError, match="working headroom"):
            manager.get_global_limits()


def test_async_reservation_warmup_does_not_reject_retained_input(
    context: DataContext,
) -> None:
    sink = MagicMock()
    sink.output_dependencies = []
    resources = ExecutionResources.zero()
    context.override_object_store_memory_limit_fraction = 0.5
    manager = ResourceManager(
        {sink: MagicMock()},
        ExecutionOptions(),
        lambda: resources,
        context,
        BlockRefCounter(add_object_out_of_scope_callback=lambda *_: True),
        retained_input_bytes=100,
    )
    assert manager.get_global_limits().object_store_memory == 0
    resources = ExecutionResources(cpu=2, object_store_memory=1000)
    manager._global_limits_last_update_time = 0
    assert manager.get_global_limits().object_store_memory == 400
    resources = ExecutionResources.zero()
    manager._global_limits_last_update_time = 0
    with pytest.raises(RuntimeError, match="working headroom"):
        manager.get_global_limits()


@pytest.mark.parametrize(
    "max_bytes,excluded_bytes,expected",
    [(1024, 0, 512), (128, 0, 128), (1024, 4096, 0)],
)
def test_retention_limit_uses_the_resource_manager_budget(
    context: DataContext,
    monkeypatch: pytest.MonkeyPatch,
    max_bytes: int,
    excluded_bytes: int,
    expected: int,
) -> None:
    monkeypatch.setattr(ray, "is_initialized", lambda: True)
    monkeypatch.setattr(ray, "cluster_resources", lambda: {"object_store_memory": 4096})
    context.override_object_store_memory_limit_fraction = 0.5
    context.execution_options.exclude_resources = ExecutionResources(
        object_store_memory=excluded_bytes
    )
    assert (
        ResourceManager.get_retained_input_limit(context, max_bytes, 0.25) == expected
    )


def test_completed_phase_metrics_merge_without_recounting(
    context: DataContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ray.data._internal import stats

    actor = MagicMock()
    metric = MagicMock()
    metric.as_dict.return_value = {"num_tasks_finished": 1}
    monkeypatch.setattr(stats, "get_or_create_stats_actor", lambda: actor)
    monkeypatch.setattr(
        _StatsManager,
        "_aggregate_per_node_metrics",
        lambda _: {"node": {"num_tasks_finished": 1}},
    )
    _StatsManager.update_execution_metrics(
        "action",
        [metric],
        ["Map_0"],
        {},
        extra_operator_metrics={"preparation:Join_0": {"num_tasks_finished": 2}},
        extra_per_node_metrics={"node": {"num_tasks_finished": 2}},
    )
    _, metrics, tags, _, per_node = actor.update_execution_metrics.remote.call_args.args
    assert tags == ["Map_0", "preparation:Join_0"]
    assert sum(metric["num_tasks_finished"] for metric in metrics) == 3
    assert per_node["node"]["num_tasks_finished"] == 3


@pytest.mark.parametrize("action_start", [None, 1.0])
def test_stats_registration_preserves_only_explicit_action_start(
    context: DataContext, monkeypatch: pytest.MonkeyPatch, action_start
) -> None:
    from ray.data._internal import stats

    actor_type = cast(Any, _StatsActor).__ray_metadata__.modified_class
    actor = actor_type.__new__(actor_type)
    actor.datasets = {}
    actor.dataset_metadatas = {}
    actor._metadata_exporter = MagicMock()
    monkeypatch.setattr(stats.time, "time", lambda: 10.0)
    actor.register_dataset(
        "job", "action", [], Topology(), DataContextMetadata(), start_time=action_start
    )
    monkeypatch.setattr(stats.time, "time", lambda: 20.0)
    actor.update_dataset_metadata_state("action", "RUNNING")
    metadata = actor.dataset_metadatas["action"]
    assert metadata.execution_start_time == (20.0 if action_start is None else 1.0)
    assert not metadata.data_context.config


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
