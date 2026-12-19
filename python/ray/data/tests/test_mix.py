import gc
import weakref
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from fractions import Fraction

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

import ray
from ray._common.test_utils import SignalActor, wait_for_condition
from ray.data._internal.execution.interfaces import ExecutionOptions
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.mix_operator import MixOperator
from ray.data._internal.execution.util import make_ref_bundles
from ray.data._internal.logical.operators.n_ary_operator import (
    MixStoppingCondition,
    estimate_num_mix_outputs,
)
from ray.data.block import BlockAccessor
from ray.data.tests.conftest import noop_counter


def _make_ds(source_id, num_rows, rows_per_block):
    """Create a dataset where every row has {"source": source_id}."""
    num_blocks = num_rows // rows_per_block
    return ray.data.from_items([{"source": source_id}] * num_rows).repartition(
        num_blocks
    )


@pytest.fixture
def make_mix_input(ray_start_10_cpus_shared):
    def create(source_id, block_sizes):
        offset = 0
        blocks = []
        for size in block_sizes:
            blocks.append(
                pa.table(
                    {
                        "source": np.full(size, source_id, dtype=np.int64),
                        "id": np.arange(offset, offset + size, dtype=np.int64),
                    }
                )
            )
            offset += size
        return ray.data.from_blocks(blocks)

    return create


@pytest.fixture
def mix_operator(ray_start_10_cpus_shared, request):
    context = ray.data.DataContext.get_current()
    op = MixOperator(
        context,
        InputDataBuffer(context, input_data=[]),
        InputDataBuffer(context, input_data=[]),
        weights=[1, 1],
        stopping_condition=getattr(
            request, "param", MixStoppingCondition.STOP_ON_SHORTEST
        ),
    )
    op.start(ExecutionOptions(), noop_counter())
    return op


@pytest.fixture
def mix_startup_bundles(make_mix_input):
    return [
        next(make_mix_input(i, [size]).iter_internal_ref_bundles())
        for i, size in enumerate([10, 0])
    ]


@pytest.mark.parametrize(
    "completion_order",
    [
        pytest.param([1, 0], id="empty_first"),
        pytest.param([0, 1], id="empty_late"),
    ],
)
def test_mix_stop_on_shortest_empty_completion_order(
    mix_operator, mix_startup_bundles, completion_order
):
    op = mix_operator
    output = []
    for i in completion_order:
        op.add_input(mix_startup_bundles[i], input_index=i)
        op.input_done(i)
        # Drain after each event so a later stop cannot hide leaked rows.
        while op.has_next():
            output.append(op.get_next())
        if op.has_completed():
            break

    assert [bundle.num_rows() for bundle in output] == [0]
    assert output[0].schema == mix_startup_bundles[1].schema


def test_mix_stop_on_shortest_waits_past_empty_bundle(
    mix_operator, mix_startup_bundles, make_mix_input
):
    op = mix_operator
    op.add_input(mix_startup_bundles[0], input_index=0)
    op.input_done(0)
    assert not op.has_next()

    op.add_input(mix_startup_bundles[1], input_index=1)
    assert not op.has_next()
    assert op.can_add_input()

    # One row-bearing bundle is enough to start streaming; input 1 isn't done.
    op.add_input(
        next(make_mix_input(1, [10]).iter_internal_ref_bundles()), input_index=1
    )
    output = []
    while op.has_next():
        for block in ray.get(op.get_next().block_refs):
            output.extend(block.to_pylist())
    assert output == [
        {"source": source, "id": i} for source in [0, 1] for i in range(10)
    ]


def test_mix_stop_on_shortest_rejects_unknown_row_counts(
    mix_operator, mix_startup_bundles
):
    bundle = mix_startup_bundles[0]
    unknown_rows = replace(
        bundle,
        blocks=tuple(
            replace(entry, metadata=replace(entry.metadata, num_rows=None))
            for entry in bundle.blocks
        ),
    )
    with pytest.raises(AssertionError, match="MixOperator requires known row counts"):
        mix_operator.add_input(unknown_rows, input_index=0)
    assert mix_operator.internal_input_queue_num_blocks() == 0
    assert not mix_operator.has_next()


@pytest.mark.parametrize(
    "mix_operator",
    [pytest.param(MixStoppingCondition.STOP_ON_LONGEST_DROP, id="longest")],
    indirect=True,
)
def test_mix_stop_on_longest_starts_before_other_inputs(
    mix_operator, mix_startup_bundles
):
    mix_operator.add_input(mix_startup_bundles[0], input_index=0)
    assert mix_operator.get_next().num_rows() == 10


@pytest.mark.parametrize(
    "block_sizes,weights,expected",
    [
        pytest.param([[20], [10] * 10], [1, 1], {0: 20, 1: 20}, id="fast_shorter"),
        pytest.param([[10] * 10, [20]], [1, 1], {0: 30, 1: 20}, id="fast_shorter_last"),
        pytest.param([[20], [10] * 20], [0.2, 0.8], {0: 20, 1: 90}, id="coarse_block"),
        pytest.param([[63], [1] * 100], [0.7, 0.3], {0: 63, 1: 27}, id="decimal_tie"),
        pytest.param(
            [[7], [1] * 4],
            [np.float32(0.7), np.float32(0.3)],
            {0: 7, 1: 3},
            id="numpy_float32_decimal_tie",
        ),
        pytest.param(
            [[1], [1] * 3],
            [np.float32(0.5), np.nextafter(np.float32(0.5), np.float32(1))],
            {0: 1, 1: 2},
            id="numpy_float32_distinct_weights",
        ),
        pytest.param([[30], [1] * 100], [0.1, 0.2], {0: 30, 1: 61}, id="unnormalized"),
        pytest.param([[30], [1] * 100], [1, 2], {0: 30, 1: 61}, id="integer_weights"),
        pytest.param(
            [[30], [1] * 100],
            [10**400, 2 * 10**400],
            {0: 30, 1: 61},
            id="large_integer_weights",
        ),
        pytest.param(
            [[1], [1] * 3],
            [np.int64(2**53), np.int64(2**53 + 1)],
            {0: 1, 1: 2},
            id="large_numpy_integer_weights",
        ),
        pytest.param(
            [[63], [1] * 100],
            [Fraction(7, 10), Fraction(3, 10)],
            {0: 63, 1: 27},
            id="fraction_weights",
        ),
        pytest.param(
            [[20], [80], [10] * 8],
            [0.2, 0.4, 0.4],
            {0: 20, 1: 80, 2: 60},
            id="three_uneven_inputs",
        ),
        pytest.param(
            [[30], [1] * 100, [1] * 100],
            [1, 1, 1],
            {0: 30, 1: 30, 2: 30},
            id="equal_thirds",
        ),
    ],
)
def test_mix_stop_on_shortest_block_boundaries(
    make_mix_input, block_sizes, weights, expected
):
    inputs = [make_mix_input(i, sizes) for i, sizes in enumerate(block_sizes)]
    mixed = inputs[0].mix(
        *inputs[1:],
        weights=weights,
        stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
    )
    assert Counter(row["source"] for row in mixed.take_all()) == expected


@pytest.mark.parametrize(
    "block_sizes,weights,task_indices,expected",
    [
        pytest.param(
            [[20], [10] * 10], [1, 1], [0, 1], {0: 20, 1: 20}, id="all_task_two"
        ),
        pytest.param(
            [[20], [80], [10] * 8],
            [0.2, 0.4, 0.4],
            [0, 1, 2],
            {0: 20, 1: 80, 2: 60},
            id="all_task_three",
        ),
        pytest.param([[20], [10] * 10], [1, 1], [1], {0: 20, 1: 20}, id="fast_shorter"),
        pytest.param(
            [[10] * 10, [20]], [1, 1], [0], {0: 30, 1: 20}, id="fast_shorter_last"
        ),
        pytest.param(
            [[20], [10] * 20], [0.2, 0.8], [1], {0: 20, 1: 90}, id="coarse_block"
        ),
        pytest.param(
            [[63], [1] * 100], [0.7, 0.3], [1], {0: 63, 1: 27}, id="decimal_tie"
        ),
        pytest.param(
            [[7], [1] * 4],
            [np.float32(0.7), np.float32(0.3)],
            [1],
            {0: 7, 1: 3},
            id="numpy_float32_decimal_tie",
        ),
    ],
)
def test_mix_stop_on_shortest_task_inputs(
    make_mix_input, block_sizes, weights, task_indices, expected
):
    inputs = [make_mix_input(i, sizes) for i, sizes in enumerate(block_sizes)]
    for i in task_indices:
        inputs[i] = inputs[i].map_batches(lambda batch: batch, batch_size=None)
    mixed = inputs[0].mix(
        *inputs[1:],
        weights=weights,
        stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
    )
    assert Counter(row["source"] for row in mixed.take_all()) == expected


def test_mix_stop_on_longest_numpy_float32_tie(make_mix_input):
    mixed = make_mix_input(0, [7, 7]).mix(
        make_mix_input(1, [1] * 4),
        weights=[np.float32(0.7), np.float32(0.3)],
        stopping_condition=MixStoppingCondition.STOP_ON_LONGEST_DROP,
    )
    # At 7:3, prefer the higher-weight input; longest mode still drains both.
    assert [
        (int(batch["source"][0]), len(batch["source"]))
        for batch in mixed.iter_batches(batch_size=None, prefetch_batches=0)
    ] == [(0, 7), (1, 1), (1, 1), (1, 1), (0, 7), (1, 1)]


@pytest.mark.parametrize(
    "block_sizes,weights,fast_index,expected",
    [
        pytest.param([[20], [10] * 10], [0.8, 0.2], 0, {0: 20, 1: 10}, id="fast_first"),
        pytest.param([[10] * 10, [20]], [0.2, 0.8], 1, {0: 10, 1: 20}, id="fast_last"),
        pytest.param(
            [[20], [80], [10] * 8],
            [0.2, 0.4, 0.4],
            1,
            {0: 20, 1: 80, 2: 60},
            id="middle_finishes_first",
        ),
    ],
)
def test_mix_stop_on_shortest_gated_inputs(
    make_mix_input, block_sizes, weights, fast_index, expected
):
    gate = SignalActor.remote()  # pyrefly: ignore[missing-attribute]

    def gated_identity(batch):
        # Let every input deliver data, but hold its later blocks until the
        # consumer receives the first output.
        if batch["id"][0] > 0:
            ray.get(gate.wait.remote())
        return batch

    inputs = [make_mix_input(i, sizes) for i, sizes in enumerate(block_sizes)]
    for i in set(range(len(inputs))) - {fast_index}:
        inputs[i] = inputs[i].map_batches(gated_identity, batch_size=None)
    mixed = inputs[0].mix(
        *inputs[1:],
        weights=weights,
        stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
    )
    batches = iter(mixed.iter_batches(batch_size=None, prefetch_batches=0))
    try:
        # Startup needs data from each input, not completion of every input.
        first = next(batches)
        assert first["source"].tolist() == [fast_index] * block_sizes[fast_index][0]
        ray.get(gate.send.remote())
        actual = Counter(first["source"])
        for batch in batches:
            actual.update(batch["source"])
        assert actual == expected
    finally:
        ray.get(gate.send.remote())
        batches.close()  # pyrefly: ignore[missing-attribute]  # The iterator is a generator.
        ray.kill(gate)


@pytest.mark.parametrize(
    "num_rows,expected",
    [
        pytest.param(0, {}, id="slow_empty"),
        pytest.param(10, {0: 10, 1: 10}, id="slow_nonempty"),
    ],
)
def test_mix_stop_on_shortest_slow_startup(make_mix_input, num_rows, expected):
    gate = SignalActor.remote()  # pyrefly: ignore[missing-attribute]

    def gated_batch(batch):
        ray.get(gate.wait.remote())
        return batch.slice(0, num_rows)

    mixed = make_mix_input(0, [10]).mix(
        make_mix_input(1, [10]).map_batches(
            gated_batch, batch_size=None, batch_format="pyarrow"
        ),
        weights=[1, 1],
        stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
    )
    with ThreadPoolExecutor(max_workers=1) as executor:
        result = executor.submit(mixed.to_pandas)
        try:
            # The slow input must remain schedulable while Mix waits for it.
            wait_for_condition(lambda: ray.get(gate.cur_num_waiters.remote()) == 1)
            ray.get(gate.send.remote())
            df = result.result(timeout=30)
            assert list(df.columns) == ["source", "id"]
            assert Counter(df["source"]) == expected
        finally:
            ray.get(gate.send.remote())
            ray.kill(gate)


@pytest.mark.timeout(60)
def test_mix_stop_on_shortest_startup_under_resource_limits(
    make_mix_input, restore_data_context
):
    context = restore_data_context
    context.execution_options.preserve_order = True
    # Buffered rows exceed this budget before the other input delivers data.
    # The executor must still schedule that input's remaining filter tasks.
    context.execution_options.resource_limits = (
        context.execution_options.resource_limits.copy(cpu=1, object_store_memory=1)
    )
    first = make_mix_input(0, [16] * 8).map_batches(
        lambda batch: batch, batch_size=None
    )
    second = make_mix_input(1, [16] * 8).filter(lambda row: row["id"] >= 112)
    mixed = first.mix(
        second,
        weights=[1, 1],
        stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
    )
    assert Counter(row["source"] for row in mixed.take_all()) == {0: 32, 1: 16}


@pytest.mark.parametrize(
    "block_sizes,transform,input_order,expected",
    [
        pytest.param([0], lambda ds: ds, [0, 1], {}, id="empty_first"),
        pytest.param([0], lambda ds: ds, [1, 0], {}, id="empty_second"),
        pytest.param([10], lambda ds: ds.limit(0), [0, 1], {}, id="empty_limit_first"),
        pytest.param([10], lambda ds: ds.limit(0), [1, 0], {}, id="empty_limit_last"),
        pytest.param(
            [10], lambda ds: ds.filter(lambda row: False), [0, 1], {}, id="empty_filter"
        ),
        pytest.param(
            [10, 10],
            lambda ds: ds.filter(lambda row: row["id"] >= 10),
            [0, 1],
            {0: 10, 1: 10},
            id="empty_block_then_rows",
        ),
    ],
)
def test_mix_stop_on_shortest_empty_blocks(
    make_mix_input, block_sizes, transform, input_order, expected
):
    inputs = [
        transform(make_mix_input(0, block_sizes)),
        make_mix_input(1, [10] * 10).map_batches(lambda batch: batch, batch_size=None),
    ]
    first, second = [inputs[i] for i in input_order]
    mixed = first.mix(
        second,
        weights=[1, 1],
        stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
    )
    df = mixed.to_pandas()
    assert list(df.columns) == ["source", "id"]
    assert Counter(df["source"]) == expected


def test_mix_stop_on_shortest_limit_zero_schema(make_mix_input):
    mixed = (
        make_mix_input(0, [10])
        .limit(0)
        .mix(
            make_mix_input(1, [10]),
            weights=[1, 1],
            stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
        )
    )
    df = mixed.to_pandas()
    assert df.empty
    assert list(df.columns) == ["source", "id"]


@pytest.mark.parametrize(
    "block",
    [
        pytest.param(
            pa.table({"id": pa.array([1], type=pa.int32())}).replace_schema_metadata(
                {"source": "mix-test"}
            ),
            id="arrow",
        ),
        pytest.param(pd.DataFrame({"id": pd.Series([1], dtype="Int32")}), id="pandas"),
    ],
)
def test_mix_stop_on_shortest_materializes_empty_schema(
    ray_start_10_cpus_shared, block
):
    source = ray.data.from_blocks([block])
    mixed = source.limit(0).mix(
        source.map_batches(lambda batch: batch, batch_size=None),
        weights=[1, 1],
        stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
    )
    result = mixed.materialize()
    assert result.take_all() == []
    # Check native types and Arrow schema metadata after materialization.
    assert str(result.schema().base_schema) == str(
        BlockAccessor.for_block(block).schema()
    )


def test_mix_stop_on_shortest_empty_input_without_schema(make_mix_input):
    source = make_mix_input(1, [10])
    result = (
        ray.data.from_blocks([])
        .mix(source, stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST)
        .materialize()
    )
    assert result.take_all() == []
    assert result.schema().base_schema == source.schema().base_schema


def test_mix_stop_on_shortest_empty_schema_does_not_wait_for_udf(make_mix_input):
    gate = SignalActor.remote()  # pyrefly: ignore[missing-attribute]

    def gated_identity(batch):
        ray.get(gate.wait.remote())
        return batch

    source = make_mix_input(0, [10])
    mixed = source.limit(0).mix(
        source.map_batches(gated_identity, batch_size=None),
        stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
    )
    with ThreadPoolExecutor(max_workers=1) as executor:
        result = executor.submit(mixed.materialize)
        try:
            empty = result.result(timeout=30)
            assert empty.take_all() == []
            assert empty.schema().base_schema == source.schema().base_schema
        finally:
            ray.get(gate.send.remote())
            ray.kill(gate)


def test_mix_stop_on_shortest_without_any_known_schema(ray_start_10_cpus_shared):
    result = (
        ray.data.from_blocks([])
        .mix(
            ray.data.from_blocks([]),
            stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
        )
        .materialize()
    )
    assert result.take_all() == []
    assert result.schema(fetch_if_missing=False) is None


def test_mix_stop_on_shortest_preserves_buffered_schema(
    mix_operator, mix_startup_bundles
):
    mix_operator.add_input(mix_startup_bundles[0], input_index=0)
    # Input 1 finishes without delivering even an empty block.
    mix_operator.input_done(1)
    output = mix_operator.get_next()
    assert output.num_rows() == 0
    assert output.schema == mix_startup_bundles[0].schema
    assert mix_operator.metrics.obj_store_mem_internal_inqueue_blocks == 0
    assert mix_operator.metrics.obj_store_mem_internal_outqueue_blocks == 0


def test_mix_stop_on_shortest_releases_discarded_inputs(mix_operator):
    op = mix_operator
    bundles = make_ref_bundles([[1], [2], [3]])
    discarded = [weakref.ref(bundle) for bundle in bundles[1:]]
    for bundle in bundles:
        op.add_input(bundle, input_index=1)
    del bundle, bundles
    op.add_input(make_ref_bundles([[0]])[0], input_index=0)
    assert op.internal_input_queue_num_blocks() == 2

    op.input_done(0)
    # Finishing again must neither discard queued outputs nor double-dequeue.
    op.mark_execution_finished()
    op.mark_execution_finished()
    gc.collect()
    assert op.internal_input_queue_num_blocks() == 0
    assert op.metrics.obj_store_mem_internal_inqueue_blocks == 0
    assert [ref() for ref in discarded] == [None, None]
    output = []
    while op.has_next():
        output.extend(ray.get(op.get_next().block_refs)[0]["id"].tolist())
    assert output == [0, 1]


def test_mix_stop_on_shortest_releases_cancelled_buffers(mix_operator):
    op = mix_operator
    bundles = make_ref_bundles([[0], [1], [2], [3]])
    refs = [weakref.ref(bundle) for bundle in bundles]
    for bundle in bundles[1:]:
        op.add_input(bundle, input_index=1)
    op.add_input(bundles[0], input_index=0)
    del bundle, bundles
    assert (
        op.internal_input_queue_num_blocks(),
        op.internal_output_queue_num_blocks(),
    ) == (2, 2)

    # Early executor shutdown clears both queues before inputs finish.
    # Repeated cleanup must not double-dequeue metrics.
    for _ in range(2):
        op.clear_internal_input_queue()
        op.clear_internal_output_queue()
    gc.collect()
    assert (
        op.internal_input_queue_num_blocks(),
        op.internal_output_queue_num_blocks(),
        op.metrics.obj_store_mem_internal_inqueue_blocks,
        op.metrics.obj_store_mem_internal_outqueue_blocks,
    ) == (0, 0, 0, 0)
    assert [ref() for ref in refs] == [None] * 4


def test_mix_stop_on_shortest_releases_cancelled_startup(mix_operator):
    bundles = make_ref_bundles([[0], [1]])
    refs = [weakref.ref(bundle) for bundle in bundles]
    for bundle in bundles:
        mix_operator.add_input(bundle, input_index=0)
    del bundle, bundles
    assert not mix_operator.has_next()

    # Cancel while the other input is still unknown, and repeat cleanup.
    for _ in range(2):
        mix_operator.mark_execution_finished()
        mix_operator.clear_internal_input_queue()
        mix_operator.clear_internal_output_queue()
    gc.collect()
    assert (
        mix_operator.internal_input_queue_num_blocks(),
        mix_operator.internal_output_queue_num_blocks(),
        mix_operator.metrics.obj_store_mem_internal_inqueue_blocks,
        mix_operator.metrics.obj_store_mem_internal_outqueue_blocks,
    ) == (0, 0, 0, 0)
    assert [ref() for ref in refs] == [None, None]


@pytest.mark.parametrize("weights", [[1, 1], None])
def test_mix_equal_weights(ray_start_10_cpus_shared, weights):
    """Equal weights with uniform blocks should produce 50/50 every 2 blocks.
    If weights are not provided, they should default to 1.0.
    """
    rows_per_block = 10
    ds1 = _make_ds(source_id=0, num_rows=500, rows_per_block=rows_per_block)
    ds2 = _make_ds(source_id=1, num_rows=500, rows_per_block=rows_per_block)
    mixed = ds1.mix(
        ds2,
        weights=weights,
        stopping_condition=MixStoppingCondition.STOP_ON_LONGEST_DROP,
    )
    # We should round robin between the two datasets.
    # The output should alternate 10 rows for each dataset.
    for batch in mixed.iter_batches(batch_size=2 * rows_per_block):
        ratio = np.sum(batch["source"] == 0) / len(batch["source"])
        assert ratio == 0.5


def test_mix_uneven_weights(ray_start_10_cpus_shared):
    """75/25 weights with uniform blocks should produce the right ratio every 4 blocks."""
    rows_per_block = 10
    ds1 = _make_ds(source_id=0, num_rows=750, rows_per_block=rows_per_block)
    ds2 = _make_ds(source_id=1, num_rows=250, rows_per_block=rows_per_block)
    mixed = ds1.mix(
        ds2,
        weights=[0.75, 0.25],
        stopping_condition=MixStoppingCondition.STOP_ON_LONGEST_DROP,
    )
    for batch in mixed.iter_batches(batch_size=4 * rows_per_block):
        ratio = np.sum(batch["source"] == 0) / len(batch["source"])
        assert ratio == 0.75


def test_mix_single_dataset(ray_start_10_cpus_shared):
    ds1 = _make_ds(source_id=0, num_rows=100, rows_per_block=10)
    mixed = ds1.mix(weights=[1.0])
    result = mixed.take_all()
    assert len(result) == 100


def test_mix_three_datasets(ray_start_10_cpus_shared):
    """Three datasets with 50/30/20 weights should produce the right ratio every 10 blocks."""
    rows_per_block = 10
    ds1 = _make_ds(source_id=0, num_rows=500, rows_per_block=rows_per_block)
    ds2 = _make_ds(source_id=1, num_rows=300, rows_per_block=rows_per_block)
    ds3 = _make_ds(source_id=2, num_rows=200, rows_per_block=rows_per_block)
    mixed = ds1.mix(
        ds2,
        ds3,
        weights=[0.5, 0.3, 0.2],
        stopping_condition=MixStoppingCondition.STOP_ON_LONGEST_DROP,
    )
    for batch in mixed.iter_batches(batch_size=10 * rows_per_block):
        ratio_ds1 = np.sum(batch["source"] == 0) / len(batch["source"])
        ratio_ds2 = np.sum(batch["source"] == 1) / len(batch["source"])
        ratio_ds3 = np.sum(batch["source"] == 2) / len(batch["source"])
        assert ratio_ds1 == 0.5
        assert ratio_ds2 == 0.3
        assert ratio_ds3 == 0.2


def test_mix_stop_on_shortest(ray_start_10_cpus_shared):
    """With STOP_ON_SHORTEST, the pipeline stops when the shorter
    dataset is exhausted. The ratio should hold up to the stop point."""
    ds1 = _make_ds(source_id=0, num_rows=20, rows_per_block=10)
    ds2 = _make_ds(source_id=1, num_rows=50, rows_per_block=10)
    mixed = ds1.mix(
        ds2,
        weights=[0.5, 0.5],
        stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
    )
    result = mixed.take_all()
    count_0 = sum(1 for r in result if r["source"] == 0)
    count_1 = sum(1 for r in result if r["source"] == 1)
    # ds1 is shorter (20 rows). All of ds1 should be consumed.
    assert count_0 == 20
    # ds2 should have contributed roughly the same amount. The tolerance
    # of 1 block accounts for the case where we let another block through
    # before the ds1 input is marked as exhausted.
    assert abs(count_1 - count_0) <= 10


def test_mix_stop_on_longest_drop(ray_start_10_cpus_shared):
    """With STOP_ON_LONGEST_DROP, shorter datasets drop out and longer
    datasets continue until all are exhausted."""
    rows_per_block = 10
    ds1 = _make_ds(source_id=0, num_rows=500, rows_per_block=rows_per_block)
    ds2 = _make_ds(source_id=1, num_rows=200, rows_per_block=rows_per_block)
    mixed = ds1.mix(
        ds2,
        weights=[0.5, 0.5],
        stopping_condition=MixStoppingCondition.STOP_ON_LONGEST_DROP,
    )
    ds2_rows_seen = 0
    for batch in mixed.iter_batches(batch_size=2 * rows_per_block):
        # We should round robin between the two datasets, until ds2 is exhausted.
        if ds2_rows_seen < 200:
            ratio = np.sum(batch["source"] == 0) / len(batch["source"])
            assert ratio == 0.5
            ds2_rows_seen += np.sum(batch["source"] == 1)

        # After that point, we should only see rows from ds1.
        else:
            ratio = np.sum(batch["source"] == 0) / len(batch["source"])
            assert ratio == 1.0


def test_mix_non_uniform_block_sizes(ray_start_10_cpus_shared):
    """Non-uniform block sizes: the deficit algorithm should still track
    the target ratio, just with wider oscillations."""
    ds1 = _make_ds(source_id=0, num_rows=480, rows_per_block=120)  # 120-row blocks
    ds2 = _make_ds(source_id=1, num_rows=160, rows_per_block=10)  # 10-row blocks
    mixed = ds1.mix(
        ds2,
        weights=[0.75, 0.25],
        stopping_condition=MixStoppingCondition.STOP_ON_LONGEST_DROP,
    )

    # Mix ordering: [ds0: 120], [ds1: 10, 10, 10, 10], ...
    # Expect every window of 160 rows to have a ratio of 0.75:0.25
    for batch in mixed.iter_batches(batch_size=160):
        ratio = np.sum(batch["source"] == 0) / len(batch["source"])
        assert ratio == 0.75


class TestEstimateNumMixOutputs:
    def test_stop_on_longest_drop(self):
        # Sum of all inputs.
        assert (
            estimate_num_mix_outputs(
                [100, 200], [0.5, 0.5], MixStoppingCondition.STOP_ON_LONGEST_DROP
            )
            == 300
        )

    def test_stop_on_shortest_equal_weights(self):
        # Limited by the smaller input: 100 / 0.5 = 200.
        assert (
            estimate_num_mix_outputs(
                [100, 200], [0.5, 0.5], MixStoppingCondition.STOP_ON_SHORTEST
            )
            == 200
        )

    def test_stop_on_shortest_uneven_weights(self):
        # ds1: 300 / 0.75 = 400, ds2: 100 / 0.25 = 400. Both sustain 400.
        assert (
            estimate_num_mix_outputs(
                [300, 100], [0.75, 0.25], MixStoppingCondition.STOP_ON_SHORTEST
            )
            == 400
        )

    def test_stop_on_shortest_bottleneck(self):
        # ds1: 100 / 0.75 = 133, ds2: 100 / 0.25 = 400. ds1 is bottleneck.
        assert (
            estimate_num_mix_outputs(
                [100, 100], [0.75, 0.25], MixStoppingCondition.STOP_ON_SHORTEST
            )
            == 133
        )

    def test_none_input(self):
        assert (
            estimate_num_mix_outputs(
                [100, None], [0.5, 0.5], MixStoppingCondition.STOP_ON_SHORTEST
            )
            is None
        )

    def test_three_datasets(self):
        # ds1: 500/0.5=1000, ds2: 300/0.3=1000, ds3: 200/0.2=1000.
        assert (
            estimate_num_mix_outputs(
                [500, 300, 200],
                [0.5, 0.3, 0.2],
                MixStoppingCondition.STOP_ON_SHORTEST,
            )
            == 1000
        )

    def test_single_dataset(self):
        assert (
            estimate_num_mix_outputs(
                [100], [1.0], MixStoppingCondition.STOP_ON_SHORTEST
            )
            == 100
        )

    def test_invalid_stopping_condition(self):
        with pytest.raises(ValueError, match="Unknown stopping condition"):
            estimate_num_mix_outputs(
                [100, 200], [0.5, 0.5], "invalid"  # type: ignore[arg-type]
            )


class TestMixOperatorEstimates:
    """Test that MixOperator.num_outputs_total and num_output_rows_total
    query the correct methods on input operators (blocks vs rows)."""

    def _make_mix_op(self, num_blocks, num_rows, weights, stopping_condition):
        """Create a MixOperator stub with mock input dependencies.

        Bypasses the full constructor (which requires real PhysicalOperators)
        and only sets the fields needed by num_outputs_total / num_output_rows_total.
        """
        from unittest.mock import MagicMock

        from ray.data._internal.execution.interfaces import PhysicalOperator

        mock_inputs = []
        for blocks, rows in zip(num_blocks, num_rows):
            mock = MagicMock(spec=PhysicalOperator)
            mock._name = "MockInput"
            mock.num_outputs_total.return_value = blocks
            mock.num_output_rows_total.return_value = rows
            mock.num_output_splits.return_value = 1
            mock._output_dependencies = []
            mock_inputs.append(mock)

        op = MixOperator(
            ray.data.DataContext.get_current(),
            *mock_inputs,
            weights=weights,
            stopping_condition=stopping_condition,
        )
        return op, mock_inputs

    def test_num_outputs_total_stop_on_longest_drop(self):
        op, _ = self._make_mix_op(
            num_blocks=[10, 20],
            num_rows=[1000, 500],
            weights=[0.5, 0.5],
            stopping_condition=MixStoppingCondition.STOP_ON_LONGEST_DROP,
        )
        # Should sum block counts (10 + 20 = 30), not row counts.
        assert op.num_outputs_total() == 30

    def test_num_outputs_total_stop_on_shortest(self):
        op, _ = self._make_mix_op(
            num_blocks=[10, 20],
            num_rows=[1000, 500],
            weights=[0.5, 0.5],
            stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
        )
        # Can't estimate block count for STOP_ON_SHORTEST.
        assert op.num_outputs_total() is None

    def test_num_output_rows_total_stop_on_longest_drop(self):
        op, mocks = self._make_mix_op(
            num_blocks=[10, 20],
            num_rows=[1000, 500],
            weights=[0.5, 0.5],
            stopping_condition=MixStoppingCondition.STOP_ON_LONGEST_DROP,
        )
        # Should sum row counts (1000 + 500 = 1500), not block counts.
        assert op.num_output_rows_total() == 1500

    def test_num_output_rows_total_stop_on_shortest(self):
        op, _ = self._make_mix_op(
            num_blocks=[10, 20],
            num_rows=[1000, 500],
            weights=[0.75, 0.25],
            stopping_condition=MixStoppingCondition.STOP_ON_SHORTEST,
        )
        # ds1: 1000/0.75 = 1333, ds2: 500/0.25 = 2000. Min = 1333.
        assert op.num_output_rows_total() == 1333


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
