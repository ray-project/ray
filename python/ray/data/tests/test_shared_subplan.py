import json
from pathlib import Path
from typing import Callable, Dict, Iterator, List, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.execution.interfaces import PhysicalOperator
from ray.data._internal.execution.streaming_executor import StreamingExecutor
from ray.data._internal.execution.streaming_executor_state import Topology
from ray.data.context import DataContext
from ray.data.expressions import col, lit
from ray.data.tests.conftest import *  # noqa

NUM_ROWS = 200


@pytest.fixture
def context() -> Iterator[DataContext]:
    original = DataContext.get_current()
    context = original.copy()
    context._enable_plan_dag_cse = True
    context._enable_ray_data_reconstruction = False
    context.enable_progress_bars = False
    DataContext._set_current(context)
    try:
        yield context
    finally:
        DataContext._set_current(original)


@pytest.fixture
def executed_dags(monkeypatch: pytest.MonkeyPatch) -> List[PhysicalOperator]:
    """The physical plan of every execution, in order."""
    dags = []
    execute = StreamingExecutor.execute

    def record(self, dag, *args, **kwargs):
        dags.append(dag)
        return execute(self, dag, *args, **kwargs)

    monkeypatch.setattr(StreamingExecutor, "execute", record)
    return dags


def _joined() -> ray.data.Dataset:
    left = ray.data.from_items([{"id": i, "a": i % 7} for i in range(NUM_ROWS)])
    right = ray.data.from_items([{"id": i, "b": i % 3} for i in range(NUM_ROWS)])
    return left.join(right, join_type="inner", num_partitions=2, on=("id",))


def _operators(dag: PhysicalOperator) -> List[PhysicalOperator]:
    operators: Dict[str, PhysicalOperator] = {}

    def visit(op: PhysicalOperator) -> None:
        operators[op.id] = op
        for input_op in op.input_dependencies:
            visit(input_op)

    visit(dag)
    return list(operators.values())


def _num_shared_operators(dag: PhysicalOperator) -> int:
    return sum(len(op.output_dependencies) > 1 for op in _operators(dag))


def _num_tasks(dag: PhysicalOperator) -> int:
    return sum(op.metrics.num_tasks_finished for op in _operators(dag))


def _sorted_rows(ds: ray.data.Dataset) -> List[str]:
    return sorted(json.dumps(row, sort_keys=True) for row in ds.take_all())


def _run_with_and_without_sharing(
    context: DataContext, build: Callable[[], ray.data.Dataset]
) -> List[List[str]]:
    """Return the rows of ``build()`` run with shared subplans and then without."""
    rows = []
    for enabled in (True, False):
        # A dataset captures the context when it's created.
        context._enable_plan_dag_cse = enabled
        rows.append(_sorted_rows(build()))
    return rows


@pytest.mark.parametrize("num_consumers", [2, 4])
def test_join_read_by_several_consumers_runs_once(
    ray_start_regular_shared,
    context: DataContext,
    executed_dags: List[PhysicalOperator],
    num_consumers: int,
) -> None:
    def build() -> ray.data.Dataset:
        joined = _joined()
        return joined.union(*[joined] * (num_consumers - 1))

    shared_rows, unshared_rows = _run_with_and_without_sharing(context, build)

    assert shared_rows == unshared_rows
    assert len(shared_rows) == num_consumers * NUM_ROWS
    shared_dag, unshared_dag = executed_dags
    assert _num_shared_operators(shared_dag) == 1
    assert _num_shared_operators(unshared_dag) == 0
    # The join's tasks run once instead of once per consumer.
    assert _num_tasks(shared_dag) < _num_tasks(unshared_dag)


def test_self_join_shares_both_sides(
    ray_start_regular_shared,
    context: DataContext,
    executed_dags: List[PhysicalOperator],
) -> None:
    def build() -> ray.data.Dataset:
        joined = _joined()
        return joined.join(
            joined,
            join_type="inner",
            num_partitions=2,
            on=("id",),
            right_suffix="_right",
        )

    shared_rows, unshared_rows = _run_with_and_without_sharing(context, build)

    assert shared_rows == unshared_rows
    assert len(shared_rows) == NUM_ROWS
    assert _num_shared_operators(executed_dags[0]) == 1


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(
            lambda joined: joined.filter(expr=col("a") == 0).union(
                joined.filter(expr=col("b") == 0)
            ),
            id="filters",
        ),
        pytest.param(
            lambda joined: joined.select_columns(["id"]).join(
                joined.select_columns(["id", "b"]),
                join_type="inner",
                num_partitions=2,
                on=("id",),
            ),
            id="projections",
        ),
        # Literals that compare equal but compute different values.
        pytest.param(
            lambda joined: joined.with_column("x", col("a") * lit(0.0)).union(
                joined.with_column("x", col("a") * lit(-0.0))
            ),
            id="signed_zeros",
        ),
    ],
)
def test_consumers_that_use_different_parts_of_the_join_share_it(
    ray_start_regular_shared,
    context: DataContext,
    executed_dags: List[PhysicalOperator],
    build: Callable[[ray.data.Dataset], ray.data.Dataset],
) -> None:
    shared_rows, unshared_rows = _run_with_and_without_sharing(
        context, lambda: build(_joined())
    )

    assert shared_rows == unshared_rows
    assert _num_shared_operators(executed_dags[0]) == 1


def test_consumer_that_needs_the_whole_join_shares_it(
    ray_start_regular_shared,
    context: DataContext,
    executed_dags: List[PhysicalOperator],
) -> None:
    def build() -> ray.data.Dataset:
        joined = _joined()
        return joined.union(joined.filter(expr=col("a") == 0))

    shared_rows, unshared_rows = _run_with_and_without_sharing(context, build)

    assert shared_rows == unshared_rows
    assert _num_shared_operators(executed_dags[0]) == 1


@pytest.mark.parametrize("preserve_order", [False, True])
def test_limited_consumer_does_not_cut_off_the_others(
    ray_start_regular_shared,
    context: DataContext,
    executed_dags: List[PhysicalOperator],
    preserve_order: bool,
) -> None:
    context.execution_options.preserve_order = preserve_order
    joined = _joined()

    assert joined.limit(5).union(joined).count() == NUM_ROWS + 5
    assert _num_shared_operators(executed_dags[0]) == 1


def test_stopping_early_drops_the_bundles_queued_for_every_consumer(
    ray_start_regular_shared,
    context: DataContext,
    executed_dags: List[PhysicalOperator],
) -> None:
    joined = _joined()
    ds = joined.union(joined)

    batches = iter(ds.iter_batches(batch_size=1))
    next(batches)
    executor = cast(StreamingExecutor, ds._current_executor)
    executor.shutdown(force=True)

    assert _num_shared_operators(executed_dags[0]) == 1
    topology = cast(Topology, executor._topology)
    assert all(len(state.output_queue) == 0 for state in topology.values())


def test_every_execution_of_a_dataset_shares_the_join(
    ray_start_regular_shared,
    context: DataContext,
    executed_dags: List[PhysicalOperator],
) -> None:
    joined = _joined()
    ds = joined.union(joined.filter(expr=col("a") == 0))

    assert _sorted_rows(ds) == _sorted_rows(ds)
    assert [_num_shared_operators(dag) for dag in executed_dags] == [1, 1]


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize("assume_immutable_inputs", [True, False])
def test_parquet_join_is_shared_only_if_its_files_are_declared_immutable(
    ray_start_regular_shared,
    context: DataContext,
    datasource_v2: bool,
    executed_dags: List[PhysicalOperator],
    tmp_path: Path,
    assume_immutable_inputs: bool,
) -> None:
    context._plan_dag_cse_assume_immutable_inputs = assume_immutable_inputs
    ids = list(range(NUM_ROWS))
    pq.write_table(
        pa.table({"id": ids, "a": [i % 7 for i in ids]}), tmp_path / "left.parquet"
    )
    pq.write_table(
        pa.table({"id": ids, "b": [i % 3 for i in ids]}), tmp_path / "right.parquet"
    )
    joined = ray.data.read_parquet(str(tmp_path / "left.parquet")).join(
        ray.data.read_parquet(str(tmp_path / "right.parquet")),
        join_type="inner",
        num_partitions=2,
        on=("id",),
    )

    ds = joined.filter(expr=col("a") == 0).union(joined.filter(expr=col("a") == 0))

    assert _sorted_rows(ds) == sorted(
        2 * [json.dumps({"a": 0, "b": i % 3, "id": i}) for i in ids if i % 7 == 0]
    )
    assert _num_shared_operators(executed_dags[0]) == int(assume_immutable_inputs)


def test_user_defined_function_runs_once_per_consumer(
    ray_start_regular_shared,
    context: DataContext,
    executed_dags: List[PhysicalOperator],
) -> None:
    mapped = ray.data.range(NUM_ROWS).map_batches(lambda batch: batch)

    assert mapped.union(mapped).count() == 2 * NUM_ROWS
    assert _num_shared_operators(executed_dags[0]) == 0


def test_streaming_split_reads_a_shared_join(
    ray_start_regular_shared, context: DataContext
) -> None:
    joined = _joined()
    (split,) = joined.union(joined).streaming_split(1)

    assert sum(len(batch["id"]) for batch in split.iter_batches()) == 2 * NUM_ROWS


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
