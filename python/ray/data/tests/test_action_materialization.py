import gc
from typing import Iterator

import pyarrow as pa
import pytest

import ray
from ray.data._internal.execution.action_materialization import (
    ActionMaterializationExecution,
)
from ray.data._internal.execution.execution_callback import ExecutionCallback
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.streaming_executor import StreamingExecutor
from ray.data._internal.logical.operators import Join
from ray.data._internal.stats import _StatsManager
from ray.data.context import DataContext
from ray.data.expressions import col
from ray.data.tests.conftest import *  # noqa

pytestmark = pytest.mark.parametrize(
    "ray_start_2_cpus_shared",
    [{"object_store_memory": 128 * 1024 * 1024, "include_dashboard": False}],
    indirect=True,
)


@pytest.fixture
def context() -> Iterator[DataContext]:
    original = DataContext.get_current()
    context = original.copy()
    context._enable_plan_dag_cse = True
    context._enable_ray_data_reconstruction = False
    context.enable_progress_bars = False
    context.print_on_execution_start = False
    context.enable_auto_log_stats = False
    DataContext._set_current(context)
    try:
        yield context
    finally:
        DataContext._set_current(original)


@pytest.mark.parametrize("readers", [2, 4])
def test_action_reuses_join_without_persisting_an_intermediate_cache(
    context: DataContext,
    ray_start_2_cpus_shared,
    readers: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    executions = []
    registrations = []
    execute = StreamingExecutor.execute
    register = _StatsManager.register_dataset_to_stats_actor

    def record(executor, dag, *args, **kwargs):
        executions.append((executor, dag))
        return execute(executor, dag, *args, **kwargs)

    def record_registration(*args, **kwargs):
        registrations.append((args[2], kwargs.get("start_time")))
        return register(*args, **kwargs)

    monkeypatch.setattr(StreamingExecutor, "execute", record)
    monkeypatch.setattr(
        _StatsManager, "register_dataset_to_stats_actor", record_registration
    )
    shared = _shared_dataset()
    query = shared.union(*([shared] * (readers - 1)))
    original = query._logical_plan.dag
    for action in range(2):
        assert sorted(row["value"] for row in query.take_all()) == sorted(
            [10, 20] * readers
        )
        assert query._logical_plan.dag is original
        assert "SharedMaterialization" in query.stats()
        assert not shared._has_computed_output()
        assert len(executions) == 2 * (action + 1)
        assert len(registrations) == 2 * (action + 1)
        preparation, producer_dag = executions[-2]
        consumer, consumer_dag = executions[-1]
        assert preparation._topology is not None
        assert consumer._topology is not None
        assert type(preparation) is StreamingExecutor
        assert type(consumer) is StreamingExecutor
        assert any(
            isinstance(logical_op, Join)
            for op in producer_dag.post_order_iter()
            for logical_op in op._logical_operators
        )
        assert not any(
            isinstance(logical_op, Join)
            for op in consumer_dag.post_order_iter()
            for logical_op in op._logical_operators
        )
        inputs = [
            op
            for op in consumer._topology
            if isinstance(op, InputDataBuffer) and op.name.startswith("SharedInput")
        ]
        assert len(inputs) == readers
        assert all(not op._input_data for op in inputs)
        topology, started = registrations[-1]
        assert started == registrations[-2][1]
        boundary_op = next(
            op for op in topology.operators if op.id == "materialization_boundary"
        )
        assert boundary_op.input_dependencies
        assert any(op.id.startswith("preparation:") for op in topology.operators)
        assert all(
            op.input_dependencies == [boundary_op.id]
            for op in topology.operators
            if op.name.startswith("SharedInput")
        )
        assert set(consumer._get_state_dict("FINISHED")["operators"]) == {
            op.id for op in topology.operators
        }
        assert consumer.stats_context.completed is not None
        snapshots = consumer.stats_context.completed.operator_metrics
        assert sum(
            metrics.get("num_tasks_finished", 0)
            for tag, metrics in snapshots.items()
            if "/" not in tag
        ) == sum(op.metrics.num_tasks_finished for op in preparation._topology)
        assert snapshots["materialization_boundary"]["obj_store_mem_used"] == 0
        boundary = consumer.get_stats().parents[0]
        assert boundary.base_name == f"SharedMaterialization({readers} edges)"
        assert (
            consumer.get_stats().time_total_s
            >= boundary.extra_metrics["preparation_time_s"]
        )


def _shared_dataset() -> ray.data.Dataset:
    left = ray.data.from_arrow(pa.table({"id": [1, 2], "value": [10, 20]}))
    right = ray.data.from_arrow(pa.table({"id": [1, 2], "other": [100, 200]}))
    return left.join(right, join_type="inner", on=("id",), num_partitions=1)


def test_filter_only_columns_stay_in_the_shared_producer(
    context: DataContext, ray_start_2_cpus_shared
) -> None:
    shared = _shared_dataset()
    first = shared.select_columns(["id"])
    second = shared.filter(expr=col("value") > 10).select_columns(["id"])
    query = first.union(second)
    assert sorted(row["id"] for row in query.take_all()) == [1, 2, 2]
    assert "SharedMaterialization" in query.stats()


def test_one_branch_limit_does_not_discard_the_other_reader(
    context: DataContext, ray_start_2_cpus_shared
) -> None:
    shared = _shared_dataset()
    query = shared.sort("id").limit(1).union(shared)
    assert sorted(row["id"] for row in query.take_all()) == [1, 1, 2]
    assert "SharedMaterialization" in query.stats()


def test_runtime_retention_cap_fails_without_consumer_execution(
    context: DataContext, ray_start_2_cpus_shared, monkeypatch: pytest.MonkeyPatch
) -> None:
    summaries = []
    monkeypatch.setattr(
        "ray.data._internal.stats_summary_actor.report_stats_summary",
        summaries.append,
    )
    monkeypatch.setattr(
        "ray.data._internal.execution.streaming_executor.report_stats_summary",
        summaries.append,
    )
    context.enable_stats_summary_collection = True
    context._plan_dag_cse_max_retained_bytes = 1
    shared = _shared_dataset()
    query = shared.union(shared)
    with pytest.raises(RuntimeError, match="retained byte limit exceeded"):
        query.take_all()
    assert query._current_executor is None
    assert not shared._has_computed_output()
    assert len(summaries) == 1


def test_disabled_feature_keeps_the_existing_execution_path(
    context: DataContext, ray_start_2_cpus_shared
) -> None:
    context._enable_plan_dag_cse = False
    shared = _shared_dataset()
    query = shared.union(shared)
    assert sorted(row["id"] for row in query.take_all()) == [1, 1, 2, 2]
    assert "SharedMaterialization" not in query.stats()


@pytest.mark.parametrize("close", ["exhaustion", "executor", "dataset"])
def test_action_handle_owns_retention_until_iteration_ends(
    context: DataContext, ray_start_2_cpus_shared, close: str
) -> None:
    shared = _shared_dataset()
    query = shared.union(shared)
    bundles, _, consumer = query._execute_to_iterator()
    assert consumer is not None
    action = query._current_execution
    assert isinstance(action, ActionMaterializationExecution)
    assert action.consumer_executor is consumer
    retained = action.retained_inputs
    assert retained is not None and retained.blocks
    inputs = retained.logical_inputs[:]
    buffers = retained.physical_inputs[:]
    try:
        if close == "exhaustion":
            assert sum(bundle.num_rows() for bundle in bundles) == 4
        elif close == "executor":
            consumer.shutdown(force=True)
        else:
            query._synchronize_progress_bar()
        assert not retained.blocks
        assert not retained.bundles
        assert all(not source.input_data for source in inputs)
        assert all(not buffer._input_data for buffer in buffers)
    finally:
        action.shutdown(force=True)


@pytest.mark.parametrize("phase", ["preparation", "consumer"])
def test_startup_callback_failure_shuts_down_started_operators(
    context: DataContext, ray_start_2_cpus_shared, phase: str
) -> None:
    captured = []

    class RejectStartup(ExecutionCallback):
        def before_execution_starts(self, executor: StreamingExecutor) -> None:
            current_phase = executor.stats_context.phase
            if current_phase == phase:
                captured.append(executor)
                raise RuntimeError("startup callback failed")

    context.custom_execution_callback_classes.append(RejectStartup)
    shared = _shared_dataset()
    with pytest.raises(RuntimeError, match="startup callback failed"):
        shared.union(shared).take_all()
    assert len(captured) == 1
    assert captured[0]._shutdown
    assert captured[0]._topology is not None
    assert all(op._shutdown for op in captured[0]._topology)
    assert all(
        not op._input_data
        for op in captured[0]._topology
        if isinstance(op, InputDataBuffer) and op.name.startswith("SharedInput")
    )


def test_uncaptured_iterator_owns_action_cleanup(
    context: DataContext, ray_start_2_cpus_shared, monkeypatch: pytest.MonkeyPatch
) -> None:
    actions = []
    execute = ActionMaterializationExecution.execute

    def record(action, *args, **kwargs):
        actions.append(action)
        return execute(action, *args, **kwargs)

    monkeypatch.setattr(ActionMaterializationExecution, "execute", record)
    shared = _shared_dataset()
    query = shared.union(shared)
    bundles, _, _ = query._execute_to_iterator(capture_executor=False)
    assert query._current_execution is None
    assert len(actions) == 1
    action = actions[0]
    retained = action.retained_inputs
    assert retained is not None and retained.blocks
    try:
        del bundles
        gc.collect()
        assert not retained.blocks
        assert not retained.bundles
    finally:
        action.shutdown(force=True)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
