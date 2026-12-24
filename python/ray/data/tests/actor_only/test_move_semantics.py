"""Moving intermediate blocks with Ray Core move semantics (``_consume_once``)
on the actor-only backend.

An actor-pool op whose only consumer is another actor-pool op produces its
outputs with ``_consume_once=True``. Ray Core then moves each block into the
consumer's node and frees the producer's copy. A moved block can be passed to
one actor task only, so every other topology keeps copying.
"""
import os
import sys
from typing import Any, Callable, Dict, List

import pytest

import ray
from ray import cloudpickle
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (  # noqa: E501
    ExperimentalActorPoolMapOperator,
)
from ray.data._internal.experimental.logical.rules.consume_once import (
    ConfigureConsumeOnceOutputs,
)
from ray.data._internal.logical.optimizers import (
    get_execution_plan,
    get_physical_ruleset,
)
from ray.job_config import JobConfig

NUM_ROWS = 200

Batch = Dict[str, Any]


class AddOne:
    def __call__(self, batch: Batch) -> Batch:
        batch["id"] = batch["id"] + 1
        return batch


class AddTen:
    def __call__(self, batch: Batch) -> Batch:
        batch["id"] = batch["id"] + 10
        return batch


class DieOnce:
    """Kills its actor process the first time it sees row 57."""

    def __init__(self, marker: str):
        self._marker = marker

    def __call__(self, batch: Batch) -> Batch:
        if 57 in batch["id"] and not os.path.exists(self._marker):
            open(self._marker, "w").close()
            os._exit(1)
        return batch


# Ray workers can't import this test module by name, so pickle the UDFs by value.
cloudpickle.register_pickle_by_value(sys.modules[__name__])


def _add_one(ds: ray.data.Dataset, **kwargs) -> ray.data.Dataset:
    return ds.map_batches(
        AddOne, batch_size=10, compute=ray.data.ActorPoolStrategy(size=2), **kwargs
    )


def _add_ten(ds: ray.data.Dataset, **kwargs) -> ray.data.Dataset:
    # A different pool size keeps it from fusing with ``_add_one``.
    return ds.map_batches(
        AddTen, batch_size=10, compute=ray.data.ActorPoolStrategy(size=3), **kwargs
    )


def _source() -> ray.data.Dataset:
    return ray.data.range(NUM_ROWS, override_num_blocks=20)


def _enable_move() -> None:
    ray.data.DataContext.get_current()._actor_backend_enable_move = True


def _actor_ops(ds: ray.data.Dataset) -> List[ExperimentalActorPoolMapOperator]:
    physical_plan, _ = get_execution_plan(ds._logical_plan)
    return [
        op
        for op in physical_plan.dag.post_order_iter()
        if isinstance(op, ExperimentalActorPoolMapOperator)
    ]


def _moved_ops(ds: ray.data.Dataset) -> Dict[str, List[bool]]:
    """Each actor-pool op of ``ds``'s physical plan, by name, mapped to whether
    it moves its outputs (one entry per op with that name, in post order)."""
    moved: Dict[str, List[bool]] = {}
    for op in _actor_ops(ds):
        moved.setdefault(op.name, []).append(op.consume_outputs_once)
    return moved


@pytest.mark.parametrize(
    "build, expected",
    [
        pytest.param(
            lambda ds: _add_ten(_add_one(ds)),
            {
                "ReadRange": [True],
                "MapBatches(AddOne)": [True],
                "MapBatches(AddTen)": [False],
            },
            id="map_then_map",
        ),
        pytest.param(
            lambda ds: _add_ten(_add_one(ds).limit(50)),
            {
                "ReadRange": [True],
                "MapBatches(AddOne)": [False],
                "MapBatches(AddTen)": [False],
            },
            id="limit_between",
        ),
        pytest.param(
            lambda ds: _add_ten(
                _add_one(ds).repartition(target_num_rows_per_block=7, strict=True)
            ),
            {
                "ReadRange": [True],
                "MapBatches(AddOne)": [False],
                "StreamingRepartition[num_rows_per_block=7,strict=True]": [False],
                "MapBatches(AddTen)": [False],
            },
            id="streaming_repartition_between",
        ),
        pytest.param(
            lambda ds: _add_ten(_add_one(ds).union(_add_one(_source()))),
            {
                "ReadRange": [True, True],
                "MapBatches(AddOne)": [True, True],
                "MapBatches(AddTen)": [False],
            },
            id="union_between",
        ),
        pytest.param(
            lambda ds: _add_ten(_add_one(ds).union(_add_one(_source()).limit(50))),
            {
                "ReadRange": [True, True],
                "MapBatches(AddOne)": [False, False],
                "MapBatches(AddTen)": [False],
            },
            id="union_with_an_input_that_cannot_move",
        ),
    ],
)
def test_only_outputs_with_one_actor_consumer_move(
    ray_start_10_cpus_shared, restore_data_context, build, expected
):
    _enable_move()
    assert _moved_ops(build(_source())) == expected


@pytest.mark.parametrize(
    "build, inputs_moved",
    [
        pytest.param(
            lambda ds: _add_ten(_add_one(ds).union(_add_one(_source()))),
            True,
            id="every_input_moves",
        ),
        pytest.param(
            lambda ds: _add_ten(_add_one(ds).union(_add_one(_source()).limit(50))),
            False,
            id="one_input_cannot_move",
        ),
    ],
)
def test_union_consumer_takes_only_moved_or_only_copied_inputs(
    ray_start_10_cpus_shared, restore_data_context, build, inputs_moved
):
    """A consumer behind a Union accounts for all its inputs one way, so it
    takes moved inputs only if every op feeding it moves its outputs."""
    _enable_move()
    (consumer,) = [
        op for op in _actor_ops(build(_source())) if op.name == "MapBatches(AddTen)"
    ]
    assert consumer.actor_pool._inputs_moved is inputs_moved


def test_consume_once_rule_runs_last():
    # It must see the final DAG: whether an op can move its outputs depends on
    # which op consumes them.
    assert list(get_physical_ruleset())[-1] is ConfigureConsumeOnceOutputs


def test_nothing_moves_when_disabled(ray_start_10_cpus_shared, restore_data_context):
    moved = _moved_ops(_add_ten(_add_one(_source())))
    assert moved and not any(any(flags) for flags in moved.values())


@pytest.mark.parametrize(
    "build, expected_ids",
    [
        pytest.param(
            lambda ds: _add_ten(_add_one(ds)),
            [i + 11 for i in range(NUM_ROWS)],
            id="map_then_map",
        ),
        pytest.param(
            lambda ds: _add_ten(
                _add_one(ds).repartition(target_num_rows_per_block=7, strict=True)
            ),
            [i + 11 for i in range(NUM_ROWS)],
            id="streaming_repartition_between",
        ),
        pytest.param(
            lambda ds: _add_ten(_add_one(ds).union(_add_one(_source()))),
            sorted([i + 11 for i in range(NUM_ROWS)] * 2),
            id="union_between",
        ),
    ],
)
def test_moved_pipeline_returns_every_row_once(
    ray_start_10_cpus_shared,
    restore_data_context,
    build: Callable[[ray.data.Dataset], ray.data.Dataset],
    expected_ids,
):
    _enable_move()
    ds = build(_source())
    assert any(any(flags) for flags in _moved_ops(ds).values())
    assert sorted(row["id"] for row in ds.take_all()) == expected_ids


def test_write_after_moved_pandas_blocks(
    ray_start_10_cpus_shared, restore_data_context, tmp_path
):
    """A Datasink write may probe its first input's schema in a normal task,
    which can't take a moved block, so blocks move into it only after that."""
    _enable_move()
    ray.data.DataContext.get_current().batch_to_block_arrow_format = False
    ds = _source().map_batches(
        lambda df: df,
        batch_format="pandas",
        compute=ray.data.ActorPoolStrategy(size=2),
    )

    # ``min_bytes_per_file`` keeps the write from fusing into the map.
    ds.write_parquet(str(tmp_path), min_bytes_per_file=1)

    assert ray.data.read_parquet(str(tmp_path)).count() == NUM_ROWS


def test_moved_blocks_cross_nodes(ray_start_cluster, restore_data_context):
    """Producer and consumer actors on different nodes: Ray Core pulls each
    moved block into the consumer's node."""
    cluster = ray_start_cluster
    cluster.add_node(num_cpus=1)
    ray.shutdown()
    ray.init(address=cluster.address)
    cluster.add_node(num_cpus=4, labels={"zone": "a"})
    cluster.add_node(num_cpus=4, labels={"zone": "b"})
    cluster.wait_for_nodes()
    _enable_move()

    ds = _add_ten(
        _add_one(_source(), label_selector={"zone": "a"}),
        label_selector={"zone": "b"},
    )

    assert any(any(flags) for flags in _moved_ops(ds).values())
    assert sorted(row["id"] for row in ds.take_all()) == [
        i + 11 for i in range(NUM_ROWS)
    ]


def test_dead_consumer_rebuilds_moved_inputs(
    shutdown_only, restore_data_context, tmp_path
):
    """A consumer actor that dies spends its moved inputs. Ray Data lineage
    reconstruction rebuilds them from the seed tasks instead of resubmitting
    them."""
    # Ray Core lineage reconstruction off turns Ray Data's on.
    ray.init(
        num_cpus=4,
        job_config=JobConfig(_disable_job_level_lineage_reconstruction=True),
    )
    _enable_move()
    marker = str(tmp_path / "died")

    ds = _add_one(_source()).map_batches(
        DieOnce,
        batch_size=10,
        compute=ray.data.ActorPoolStrategy(size=2),
        fn_constructor_kwargs={"marker": marker},
    )

    assert any(any(flags) for flags in _moved_ops(ds).values())
    assert sorted(row["id"] for row in ds.take_all()) == [
        i + 1 for i in range(NUM_ROWS)
    ]
    assert os.path.exists(marker)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
