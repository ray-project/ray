"""Moving intermediate blocks with Ray Core move semantics (``_consume_once``)
on the actor-only backend.

An actor-pool op whose only consumer is another actor-pool op produces its
outputs with ``_consume_once=True``. Ray Core then moves each block into the
consumer's node and frees the producer's copy. A moved block can be passed to
one actor task only, so every other topology keeps copying.
"""
import os
import sys
import time
from typing import Any, Callable, Dict

import numpy as np
import pytest

import ray
from ray import cloudpickle
from ray.data._internal.execution.execution_flags import (
    actor_backend_move_consistency,
)
from ray.data._internal.execution.resource_bank import ResourceBank
from ray.data._internal.experimental.execution.object_freed_recorder import (
    OBJECT_FREED_CONCURRENCY_GROUP,
    FreedRecordPoller,
    start_object_freed_recorder,
    with_object_freed_hook,
)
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


class SlowIdentity:
    """Keeps blocks in flight long enough for Ray Core to report frees."""

    def __call__(self, batch: Batch) -> Batch:
        time.sleep(0.5)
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


def _enable_move(consistency: str = "eventual") -> None:
    ctx = ray.data.DataContext.get_current()
    ctx._actor_backend_enable_move = True
    ctx._actor_backend_move_consistency = consistency


def _moved_ops(ds: ray.data.Dataset) -> Dict[str, bool]:
    """Each actor-pool op of ``ds``'s physical plan, by name, mapped to whether
    it moves its outputs."""
    physical_plan, _ = get_execution_plan(ds._logical_plan)
    return {
        op.name: op.consume_outputs_once
        for op in physical_plan.dag.post_order_iter()
        if isinstance(op, ExperimentalActorPoolMapOperator)
    }


@pytest.mark.parametrize(
    "build, expected",
    [
        pytest.param(
            lambda ds: _add_ten(_add_one(ds)),
            {
                "ReadRange": True,
                "MapBatches(AddOne)": True,
                "MapBatches(AddTen)": False,
            },
            id="map_then_map",
        ),
        pytest.param(
            lambda ds: _add_ten(_add_one(ds).limit(50)),
            {
                "ReadRange": True,
                "MapBatches(AddOne)": False,
                "MapBatches(AddTen)": False,
            },
            id="limit_between",
        ),
        pytest.param(
            lambda ds: _add_ten(
                _add_one(ds).repartition(target_num_rows_per_block=7, strict=True)
            ),
            {
                "ReadRange": True,
                "MapBatches(AddOne)": False,
                "StreamingRepartition[num_rows_per_block=7,strict=True]": False,
                "MapBatches(AddTen)": False,
            },
            id="streaming_repartition_between",
        ),
        pytest.param(
            lambda ds: _add_ten(_add_one(ds).union(_add_one(_source()))),
            {
                "ReadRange": True,
                "MapBatches(AddOne)": False,
                "MapBatches(AddTen)": False,
            },
            id="union_between",
        ),
    ],
)
def test_only_outputs_with_one_actor_consumer_move(
    ray_start_10_cpus_shared, restore_data_context, build, expected
):
    _enable_move()
    assert _moved_ops(build(_source())) == expected


def test_consume_once_rule_runs_last():
    # It must see the final DAG: whether an op can move its outputs depends on
    # which op consumes them.
    assert list(get_physical_ruleset())[-1] is ConfigureConsumeOnceOutputs


def test_nothing_moves_when_disabled(ray_start_10_cpus_shared, restore_data_context):
    moved = _moved_ops(_add_ten(_add_one(_source())))
    assert moved and not any(moved.values())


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
@pytest.mark.parametrize("consistency", ["eventual", "strict"])
def test_moved_pipeline_returns_every_row_once(
    ray_start_10_cpus_shared,
    restore_data_context,
    build: Callable[[ray.data.Dataset], ray.data.Dataset],
    expected_ids,
    consistency: str,
):
    _enable_move(consistency)
    ds = build(_source())
    assert any(_moved_ops(ds).values())
    assert sorted(row["id"] for row in ds.take_all()) == expected_ids


def test_write_after_moved_pandas_blocks(
    ray_start_10_cpus_shared, restore_data_context, tmp_path
):
    """A Datasink write may probe its first input's schema in a normal task,
    which can't take a moved block, so blocks aren't moved into it."""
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


@pytest.mark.parametrize("consistency", ["eventual", "strict"])
def test_moved_blocks_cross_nodes(
    ray_start_cluster, restore_data_context, consistency: str
):
    """Producer and consumer actors on different nodes: Ray Core pulls each
    moved block into the consumer's node."""
    cluster = ray_start_cluster
    cluster.add_node(num_cpus=1)
    ray.shutdown()
    ray.init(address=cluster.address)
    cluster.add_node(num_cpus=4, labels={"zone": "a"})
    cluster.add_node(num_cpus=4, labels={"zone": "b"})
    cluster.wait_for_nodes()
    _enable_move(consistency)

    ds = _add_ten(
        _add_one(_source(), label_selector={"zone": "a"}),
        label_selector={"zone": "b"},
    )

    assert any(_moved_ops(ds).values())
    assert sorted(row["id"] for row in ds.take_all()) == [
        i + 11 for i in range(NUM_ROWS)
    ]


@pytest.mark.parametrize("consistency", ["eventual", "strict"])
def test_dead_consumer_rebuilds_moved_inputs(
    shutdown_only, restore_data_context, tmp_path, consistency: str
):
    """A consumer actor that dies spends its moved inputs. Ray Data lineage
    reconstruction rebuilds them from the seed tasks instead of resubmitting
    them."""
    # Ray Core lineage reconstruction off turns Ray Data's on.
    ray.init(
        num_cpus=4,
        job_config=JobConfig(_disable_job_level_lineage_reconstruction=True),
    )
    _enable_move(consistency)
    marker = str(tmp_path / "died")

    ds = _add_one(_source()).map_batches(
        DieOnce,
        batch_size=10,
        compute=ray.data.ActorPoolStrategy(size=2),
        fn_constructor_kwargs={"marker": marker},
    )

    assert any(_moved_ops(ds).values())
    assert sorted(row["id"] for row in ds.take_all()) == [
        i + 1 for i in range(NUM_ROWS)
    ]
    assert os.path.exists(marker)


@pytest.mark.parametrize(
    "consistency, report_freed, inputs_moved",
    [
        # Eventual: the consumer's pool releases each moved input at submit.
        ("eventual", False, True),
        # Strict: the producer's actors report each free instead.
        ("strict", True, False),
    ],
)
def test_consistency_picks_who_releases_moved_blocks(
    ray_start_10_cpus_shared,
    restore_data_context,
    consistency: str,
    report_freed: bool,
    inputs_moved: bool,
):
    _enable_move(consistency)
    physical_plan, _ = get_execution_plan(_add_ten(_add_one(_source()))._logical_plan)
    ops = {
        op.name: op
        for op in physical_plan.dag.post_order_iter()
        if isinstance(op, ExperimentalActorPoolMapOperator)
    }
    producer, consumer = ops["MapBatches(AddOne)"], ops["MapBatches(AddTen)"]

    assert producer.report_freed_outputs is report_freed
    assert consumer.actor_pool._inputs_moved is inputs_moved
    # The consumer moves nothing, so it has nothing to report.
    assert not consumer.report_freed_outputs


def test_strict_releases_cross_node_moves_on_freed_reports(
    ray_start_cluster, restore_data_context, monkeypatch
):
    """Under strict consistency a block moved to another node stays charged to
    its producer until the producer's actor reports its copy freed. Only plasma
    objects are reported, so the blocks here are bigger than Ray inlines."""
    cluster = ray_start_cluster
    cluster.add_node(num_cpus=1)
    ray.shutdown()
    ray.init(address=cluster.address)
    cluster.add_node(num_cpus=4, labels={"zone": "a"})
    cluster.add_node(num_cpus=4, labels={"zone": "b"})
    cluster.wait_for_nodes()
    _enable_move("strict")

    reported = set()
    released_on_report = []
    poll = FreedRecordPoller.poll
    apply_consumed_ref = ResourceBank._apply_consumed_ref

    def recording_poll(self):
        freed = poll(self)
        reported.update(freed)
        return freed

    def recording_apply(self, *, ref_key):
        if ref_key in reported and ref_key in self.live_block_refs:
            released_on_report.append(ref_key)
        return apply_consumed_ref(self, ref_key=ref_key)

    monkeypatch.setattr(FreedRecordPoller, "poll", recording_poll)
    monkeypatch.setattr(ResourceBank, "_apply_consumed_ref", recording_apply)

    # 10 rows of 5000 int64s per block: 400 KB, past Ray's inlining limit.
    ds = (
        ray.data.range_tensor(NUM_ROWS, shape=(5000,), override_num_blocks=20)
        .map_batches(
            SlowIdentity,
            batch_size=10,
            compute=ray.data.ActorPoolStrategy(size=2),
            label_selector={"zone": "a"},
        )
        .map_batches(
            SlowIdentity,
            batch_size=10,
            compute=ray.data.ActorPoolStrategy(size=3),
            label_selector={"zone": "b"},
        )
    )

    assert ds.count() == NUM_ROWS
    assert released_on_report


def test_unknown_consistency_is_rejected(restore_data_context):
    ctx = ray.data.DataContext.get_current()
    ctx._actor_backend_move_consistency = "sometimes"
    with pytest.raises(ValueError, match="sometimes"):
        actor_backend_move_consistency(ctx)


class _Producer:
    def produce(self, num_bytes: int) -> np.ndarray:
        return np.zeros(num_bytes, dtype=np.uint8)


class _Consumer:
    def consume(self, block: np.ndarray) -> int:
        return len(block)


def test_hook_reports_moved_object(ray_start_10_cpus_shared):
    """A producer wrapped by ``with_object_freed_hook`` reports its copy of a
    moved object freed once the consumer takes it, while the driver still
    holds the ref."""
    recorder = start_object_freed_recorder()
    try:
        _check_hook_reports_moved_object(recorder)
    finally:
        ray.kill(recorder)


def _check_hook_reports_moved_object(recorder) -> None:
    poller = FreedRecordPoller(recorder)
    producer = (
        ray.remote(  # pyrefly: ignore[no-matching-overload]
            concurrency_groups={OBJECT_FREED_CONCURRENCY_GROUP: 1}
        )(with_object_freed_hook(_Producer, recorder))
        .options(num_cpus=0)
        .remote()
    )

    consumer = ray.remote(num_cpus=0)(_Consumer).remote()

    ref = producer.produce.options(_consume_once=True).remote(1 << 20)
    consumed = consumer.consume.remote(ref)  # pyrefly: ignore[missing-attribute]
    assert ray.get(consumed) == 1 << 20

    freed = []
    deadline = time.monotonic() + 30
    while ref.hex() not in freed and time.monotonic() < deadline:
        freed += poller.poll()
        time.sleep(0.05)
    assert ref.hex() in freed


def test_poller_returns_nothing_after_recorder_dies(ray_start_10_cpus_shared):
    recorder = start_object_freed_recorder()
    poller = FreedRecordPoller(recorder)
    ray.kill(recorder)

    deadline = time.monotonic() + 30
    while poller._in_flight is not None and time.monotonic() < deadline:
        assert poller.poll() == []
        time.sleep(0.05)
    assert poller._in_flight is None
    assert poller.poll() == []


def test_poller_does_not_restart_ray_after_shutdown(shutdown_only):
    """An executor finalized after ``ray.shutdown()`` polls once more; that
    must not start a new local cluster."""
    ray.shutdown()
    ray.init(num_cpus=1)
    poller = FreedRecordPoller(start_object_freed_recorder())
    ray.shutdown()

    assert poller.poll() == []
    assert not ray.is_initialized()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
