import gc
import glob
import os
import sys
import tempfile
import time
import uuid
from unittest.mock import MagicMock, patch

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest

import ray
from ray.data._internal.execution.block_ref_counter import BlockRefCounter
from ray.data._internal.execution.interfaces import (
    BlockEntry,
    ExecutionOptions,
    RefBundle,
)
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_reduce_operator import (  # noqa: E501
    DiskHashShuffleReduceOp,
)
from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_runtime import (  # noqa: E501
    handle_from_block,
    handle_to_block,
    teardown_disk_shuffle,
)
from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_tasks import (  # noqa: E501
    DiskShuffleWriteFn,
)
from ray.data._internal.execution.operators.shuffle_operators.shuffle_map_operator import (  # noqa: E501
    ShuffleMapOp,
    make_partition_sentinel,
)
from ray.data._internal.execution.operators.shuffle_operators.shuffle_reduce_operator import (  # noqa: E501
    ShuffleReduceOp,
)
from ray.data._internal.execution.operators.shuffle_operators.shuffle_tasks import (
    SHUFFLE_PEAK_MEMORY_MULTIPLIER,
    _encode_partition_ipc,
    _get_shard_batch,
    _ipc_write_options,
    cap_polars_threads,
)
from ray.data._internal.execution.resource_manager import ResourceManager
from ray.data._internal.execution.streaming_executor_state import (
    build_streaming_topology,
)
from ray.data._internal.execution.util import make_ref_bundles
from ray.data._internal.logical.operators import DiskShuffleMap
from ray.data._internal.logical.optimizers import get_execution_plan
from ray.data._internal.planner.plan_all_to_all_op import (
    plan_disk_hash_shuffle_map,
    plan_disk_hash_shuffle_reduce,
)
from ray.data.aggregate import (
    AbsMax,
    AggregateFnV2,
    AsList,
    Mean,
    Quantile,
    Std,
    Sum,
    TopKUnique,
    ValueCounter,
)
from ray.data.block import BlockAccessor, BlockMetadata
from ray.data.context import DataContext, ShuffleStrategy
from ray.data.tests.conftest import *  # noqa: F401, F403
from ray.data.tests.conftest import noop_counter
from ray.data.tests.util import run_op_tasks_sync
from ray.exceptions import GetTimeoutError
from ray.tests.conftest import *  # noqa: F401, F403
from ray.util.annotations import RayDeprecationWarning
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy


def _keys_per_block(ds, columns):
    """Return, for each output block, the set of distinct key tuples it holds.

    Used to assert the hash-shuffle co-location guarantee: a key must appear in
    exactly one block.
    """
    per_block = []
    for ref_bundle in ds.iter_internal_ref_bundles():
        for block_ref in ref_bundle.block_refs:
            block = ray.get(block_ref)
            cols = [block[c].to_pylist() for c in columns]
            per_block.append(set(zip(*cols)))
    return per_block


def _assert_keys_colocated(per_block):
    """Every key tuple appears in at most one block."""
    all_keys = [k for block in per_block for k in block]
    assert len(all_keys) == len(
        set(all_keys)
    ), f"A key landed in more than one block: {per_block}"


@pytest.fixture(autouse=True)
def data_context_shuffle_v2(restore_data_context):
    ctx = restore_data_context
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2


@pytest.fixture(params=[False, True], ids=["object_store", "disk"])
def use_disk(request, data_context_shuffle_v2):
    """Run an API-level test on both shuffle v2 transports."""
    DataContext.get_current().use_disk_based_hash_shuffle = request.param
    return request.param


@pytest.fixture(autouse=True)
def _assert_no_leftover_shuffle_dirs():
    """No ``$TMPDIR/ray_shuffle_disk_*`` dir may outlive a test: the disk
    reduce's shutdown removes them eagerly and waits up to 5s."""
    pattern = os.path.join(tempfile.gettempdir(), "ray_shuffle_disk_*")
    pre_existing = set(glob.glob(pattern))
    yield
    gc.collect()
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        leftover = set(glob.glob(pattern)) - pre_existing
        if not leftover:
            return
        time.sleep(0.1)
    raise AssertionError(f"leftover shuffle dirs after test: {leftover}")


def _num_reduce_tasks(ds) -> int:
    """Number of shuffle reduce tasks a materialized dataset ran: the reduce
    stage's ``num_tasks_submitted``, found by walking the stats tree."""
    stats = ds._raw_stats()
    while "ShuffleReduce" not in stats.base_name:
        (stats,) = stats.parents
    return stats.extra_metrics["num_tasks_submitted"]


def _handle_bundle(handle) -> RefBundle:
    """What the disk-shuffle writer emits per task: one handle block. Tests
    pass the fields they care about; the rest get placeholders. The node id
    is this node's, so the regroup can start the node's real file server;
    tests call ``teardown`` to stop it."""
    handle = {
        "shuffle_id": "shuffle-0",
        "node_id": ray.get_runtime_context().get_node_id(),
        "path": "/shuffle/node",
        "map_id": 0,
        "attempt_token": 0,
        "record_ends": np.zeros(len(handle.get("num_rows", [])), np.int64),
        **handle,
    }
    block = handle_to_block(handle)
    return RefBundle(
        (BlockEntry(ray.put(block), BlockAccessor.for_block(block).get_metadata()),),
        schema=block.schema,
        owns_blocks=True,
    )


@pytest.mark.parametrize(
    "num_rows,num_partitions",
    [(0, 4), (12, 1), (12, 4), (11, 4), (10, 6), (3, 5)],
)
def test_slice_partition(num_rows, num_partitions):
    from ray.data._internal.execution.operators.hash_shuffle_v2 import (
        _make_slice_partition_fn,
    )
    from ray.data.extensions import ArrowTensorArray

    tensors = np.arange(48).reshape(12, 2, 2)
    table = pa.table(
        {
            "id": range(12),
            "tensor": ArrowTensorArray.from_numpy(tensors),
            "null": pa.nulls(12),
        }
    ).slice(0, num_rows)
    # Exercise slicing on chunked inputs as well.
    table = pa.concat_tables([table.slice(0, 5), table.slice(5)])
    partition_fn = _make_slice_partition_fn(num_partitions)
    partitions = partition_fn(table)
    num_slices = min(num_rows, num_partitions)
    assert set(partitions) == set(range(num_slices))
    slice_size, remainder = divmod(num_rows, num_slices) if num_slices else (0, 0)
    slice_ranges = []
    row_start = 0
    for partition_id in range(num_slices):
        current_slice_size = slice_size + (1 if partition_id < remainder else 0)
        slice_ranges.append((row_start, row_start + current_slice_size))
        row_start += current_slice_size
    for partition_id, shard in partitions.items():
        row_start, row_end = slice_ranges[partition_id]
        assert shard.schema == table.schema
        assert shard["id"].to_pylist() == list(range(row_start, row_end))
        assert shard["null"].null_count == shard.num_rows
        np.testing.assert_array_equal(
            shard["tensor"].combine_chunks().to_numpy(),
            tensors[row_start:row_end],
        )


# Empty input blocks, more rows than partitions with a remainder, and more
# partitions than rows (empty partitions). test_slice_partition covers the
# slicing arithmetic for more shapes without running a shuffle.
@pytest.mark.parametrize("num_rows,num_partitions", [(0, 4), (11, 4), (3, 5)])
def test_slice_repartition(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
    use_disk,
    num_rows,
    num_partitions,
):
    # Batch both input blocks into one object-store map task, so slicing must
    # be per input block rather than per batch. The disk writer runs one task
    # per block regardless (see
    # test_shuffle_input_batch_bytes_controls_map_task_batching).
    DataContext.get_current().shuffle_input_batch_bytes = 1024 * 1024
    tables = [
        pa.table({"id": list(range(start, start + num_rows))}) for start in (0, 100)
    ]
    out = (
        ray.data.from_arrow(tables)
        .repartition(num_partitions, shuffle=True)
        .materialize()
    )
    blocks = [
        ray.get(block_ref)
        for ref_bundle in out.iter_internal_ref_bundles()
        for block_ref in ref_bundle.block_refs
    ]
    assert len(blocks) == num_partitions
    assert all(block.schema == tables[0].schema for block in blocks)
    rows_by_partition = [block["id"].to_pylist() for block in blocks]
    assert sorted(row for rows in rows_by_partition for row in rows) == (
        list(range(num_rows)) + list(range(100, 100 + num_rows))
    )
    # Each input block's contiguous slices are assigned in partition order.
    num_slices = min(num_rows, num_partitions)
    slice_size, remainder = divmod(num_rows, num_slices) if num_slices else (0, 0)
    expected_shards = []
    row_start = 0
    for partition_id in range(num_slices):
        current_slice_size = slice_size + (1 if partition_id < remainder else 0)
        expected_shards.append(list(range(row_start, row_start + current_slice_size)))
        row_start += current_slice_size
    expected_shards.extend([[] for _ in range(num_partitions - num_slices)])
    expected_shards.sort()
    for start in (0, 100):
        shards = [
            [row - start for row in rows if start <= row < start + num_rows]
            for rows in rows_by_partition
        ]
        assert sorted(shards) == expected_shards
    prefix = "Disk" if use_disk else ""
    assert f"{prefix}SliceShuffleMap(partitions={num_partitions})" in out.stats()
    assert f"{prefix}SliceShuffleReduce(partitions={num_partitions})" in out.stats()


def test_slice_repartition_chunked_extensions(
    ray_start_regular_shared_2_cpus, use_disk
):
    from ray.data.extensions import ArrowPythonObjectArray, ArrowTensorArray

    tensors = np.arange(48).reshape(12, 2, 2)
    table = pa.table(
        {
            "id": range(12),
            "tensor": ArrowTensorArray.from_numpy(tensors),
            "object": ArrowPythonObjectArray.from_objects(
                [{"id": i} for i in range(12)]
            ),
        }
    )
    table = pa.concat_tables([table.slice(0, 5), table.slice(5)])
    assert all(column.num_chunks == 2 for column in table.columns)

    out = ray.data.from_arrow(table).repartition(4, shuffle=True).materialize()
    blocks = [
        ray.get(block_ref)
        for ref_bundle in out.iter_internal_ref_bundles()
        for block_ref in ref_bundle.block_refs
    ]
    assert len(blocks) == 4
    all_ids = []
    for block in blocks:
        assert block.schema == table.schema
        ids = block["id"].to_numpy()
        all_ids.extend(ids.tolist())
        np.testing.assert_array_equal(
            block["tensor"].combine_chunks().to_numpy(), tensors[ids]
        )
        assert block["object"].to_pylist() == [{"id": i} for i in ids]
    assert sorted(all_ids) == list(range(12))


def test_repartition_keys_preserves_rows(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
    use_disk,
):
    """No rows are lost or duplicated, and all-non-empty partitions => exactly
    num_partitions output blocks."""

    # 1000 distinct keys over 8 buckets => all 8 partitions are non-empty.
    ds = ray.data.range(1000, override_num_blocks=20)
    out = ds.repartition(8, keys=["id"]).materialize()
    assert out.num_blocks() == 8
    ids = [
        i
        for ref_bundle in out.iter_internal_ref_bundles()
        for block_ref in ref_bundle.block_refs
        for i in ray.get(block_ref)["id"].to_pylist()
    ]
    assert sorted(ids) == list(range(1000))


def test_multi_column_keys(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
    use_disk,
):
    """Composite keys hash on all columns: every distinct (a, b) tuple lands in
    exactly one block."""

    ds = ray.data.range(500, override_num_blocks=10).map(
        lambda row: {"a": row["id"] % 5, "b": row["id"] % 7, "v": row["id"]}
    )
    out = ds.repartition(4, keys=["a", "b"]).materialize()

    _assert_keys_colocated(_keys_per_block(out, ["a", "b"]))
    assert out.count() == 500


def test_more_partitions_than_keys_emits_empty_blocks(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
    use_disk,
):
    """Requesting more partitions than there are distinct keys emits the extra
    partitions as empty (0-row) blocks that still carry the dataset schema."""

    # 3 distinct keys into 50 partitions => at most 3 non-empty, >=47 empty.
    ds = ray.data.range(600, override_num_blocks=10).map(
        lambda row: {"k": row["id"] % 3, "v": row["id"]}
    )
    out = ds.repartition(50, keys=["k"]).materialize()

    assert out.count() == 600
    assert out.num_blocks() == 50

    rows_per_block = []
    schemas = []
    for ref_bundle in out.iter_internal_ref_bundles():
        for block_ref in ref_bundle.block_refs:
            block = ray.get(block_ref)
            rows_per_block.append(block.num_rows)
            schemas.append(block.schema)

    assert rows_per_block.count(0) >= 47
    assert all(schema.equals(schemas[0]) for schema in schemas)
    # Empty partitions skip the reduce task.
    assert _num_reduce_tasks(out) == 50 - rows_per_block.count(0)

    _assert_keys_colocated(_keys_per_block(out, ["k"]))


def test_fused_map_runs_on_empty_partitions(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
    use_disk,
):
    """A map fused into the reduce must run on every partition, including the
    empty ones (think of a Write), so no partition takes the empty fast path:
    one reduce task per partition. ``map_batches`` itself passes empty blocks
    through untouched, so the column is checked on the non-empty blocks."""
    # 3 distinct keys into 20 partitions => at least 17 empty partitions.
    out = (
        ray.data.range(600, override_num_blocks=10)
        .map(lambda row: {"k": row["id"] % 3, "v": row["id"]})
        .repartition(20, keys=["k"])
        .map_batches(
            lambda t: t.append_column("fused", pa.array([True] * t.num_rows)),
            batch_format="pyarrow",
        )
        .materialize()
    )

    assert out.count() == 600
    blocks = [
        ray.get(block_ref)
        for ref_bundle in out.iter_internal_ref_bundles()
        for block_ref in ref_bundle.block_refs
    ]
    assert all("fused" in block.column_names for block in blocks if block.num_rows)
    assert _num_reduce_tasks(out) == 20


# One partition takes hash_partition's single-partition shortcut; eight take the
# hashing path. Both run on both transports (disk-1 is the only single-partition
# disk repartition in this file).
@pytest.mark.parametrize(
    "use_disk,num_partitions",
    [
        pytest.param(False, 1, id="object_store-1"),
        pytest.param(False, 8, id="object_store-8"),
        pytest.param(True, 1, id="disk-1"),
        pytest.param(True, 8, id="disk-8"),
    ],
    indirect=["use_disk"],
)
def test_repartition_preserves_null_typed_rows(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
    use_disk,
    num_partitions,
):
    """A null-typed column has rows with ``tbl.nbytes == 0``. Empty-gating by
    bytes would drop the partition; gating by ``num_rows`` must keep them."""
    table = pa.table({"k": pa.nulls(10)})
    assert table.num_rows == 10
    assert table.nbytes == 0

    out = ray.data.from_arrow(table).repartition(num_partitions, keys=["k"])
    out = out.materialize()
    assert out.count() == 10
    assert out.num_blocks() == num_partitions


def test_repartition_empty_dataset(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
    use_disk,
):
    """Empty dataset should still output N blocks"""

    ds = ray.data.range(100, override_num_blocks=4).filter(lambda row: False)
    out = ds.repartition(4, keys=["id"]).materialize()
    assert out.count() == 0
    assert out.num_blocks() == 4
    rows_per_block = [
        ray.get(block_ref).num_rows
        for ref_bundle in out.iter_internal_ref_bundles()
        for block_ref in ref_bundle.block_refs
    ]
    assert rows_per_block == [0, 0, 0, 0]


def test_repartition_with_sort_produces_sorted_partitions(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
    use_disk,
):
    """Check that rows are sorted in every partition."""

    ds = ray.data.range(200, override_num_blocks=4)
    out = ds.repartition(4, keys=["id"], sort=True)

    for ref_bundle in out.iter_internal_ref_bundles():
        for block_ref in ref_bundle.block_refs:
            ids = ray.get(block_ref)["id"].to_pylist()
            assert ids == sorted(ids)


def test_reduce_peak_memory_multipliers(ray_start_regular_shared_2_cpus, use_disk):
    """Sorted reduces request 3x their input (sort_by materializes a sorted
    copy on top of the concatenated shards); plain concat reduces keep the
    2x default; join reduces request 4x. ``isinstance`` doubles as the flag
    routing check."""
    reduce_cls = DiskHashShuffleReduceOp if use_disk else ShuffleReduceOp

    sorted_dag = get_execution_plan(
        ray.data.range(10).repartition(2, keys=["id"], sort=True)._logical_plan
    )[0].dag
    assert isinstance(sorted_dag, reduce_cls)
    assert sorted_dag._peak_memory_multiplier == 3
    # The multiplier drives the reduce task's memory request.
    if use_disk:
        sorted_dag.input_dependencies[0]._partition_bytes_by_input[0][0] = 100
    else:
        sorted_dag.input_dependencies[0]._partition_bytes[0] = 100
    assert sorted_dag.incremental_resource_usage().memory == 300

    plain_dag = get_execution_plan(
        ray.data.range(10).repartition(2, keys=["id"])._logical_plan
    )[0].dag
    assert isinstance(plain_dag, reduce_cls)
    assert plain_dag._peak_memory_multiplier == SHUFFLE_PEAK_MEMORY_MULTIPLIER

    join_dag = get_execution_plan(
        ray.data.range(10)
        .join(ray.data.range(10), "inner", 2, on=("id",))
        ._logical_plan
    )[0].dag
    assert isinstance(join_dag, reduce_cls)
    assert join_dag._peak_memory_multiplier == 4


def test_get_shard_batch_no_timeout(ray_start_regular_shared_2_cpus):
    """timeout_s <= 0 fetches in a single blocking ray.get."""
    refs = [ray.put(i) for i in range(4)]
    out = _get_shard_batch(
        refs,
        partition_id=0,
        batch_index=0,
        num_batches=1,
        timeout_s=0,
    )
    assert out == [0, 1, 2, 3]


def test_get_shard_batch_returns_ready_values(ray_start_regular_shared_2_cpus):
    """A timeout that is never hit returns the values unchanged."""
    refs = [ray.put(i) for i in range(3)]
    out = _get_shard_batch(
        refs,
        partition_id=1,
        batch_index=0,
        num_batches=1,
        timeout_s=30.0,
    )
    assert out == [0, 1, 2]


def test_get_shard_batch_warns_then_raises_on_stall(
    ray_start_regular_shared_2_cpus, propagate_logs, caplog
):
    """A stalled fetch warns partway through, then raises at the timeout."""

    @ray.remote
    def _never_ready():
        import time

        time.sleep(1000)

    ref = _never_ready.remote()
    with caplog.at_level(
        "WARNING",
        logger="ray.data._internal.execution.operators.shuffle_operators.shuffle_tasks",
    ):
        with pytest.raises(GetTimeoutError):
            _get_shard_batch(
                [ref],
                partition_id=7,
                batch_index=0,
                num_batches=1,
                timeout_s=0.3,
            )
    assert [r.levelname for r in caplog.records].count("WARNING") == 1
    assert [r.levelname for r in caplog.records].count("ERROR") == 1
    assert "partition 7" in caplog.records[0].message
    ray.cancel(ref, force=True)


@pytest.mark.parametrize(
    "build_map_op,batch_bytes,expected_num_tasks",
    [
        (ShuffleMapOp, 0, 2),
        (ShuffleMapOp, 10**9, 1),
        (plan_disk_hash_shuffle_map, 0, 2),
        (plan_disk_hash_shuffle_map, 10**9, 2),
    ],
)
def test_shuffle_input_batch_bytes_controls_map_task_batching(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    build_map_op,
    batch_bytes,
    expected_num_tasks,
):
    restore_data_context.shuffle_input_batch_bytes = batch_bytes
    op = build_map_op(
        InputDataBuffer(restore_data_context, []),
        restore_data_context,
        num_partitions=2,
        partition_fn=lambda table: {},
    )
    op.start(ExecutionOptions(), noop_counter())

    for bundle in make_ref_bundles([[0], [1]]):
        op.add_input(bundle, 0)
    op.all_inputs_done()

    try:
        assert len(op.get_active_tasks()) == expected_num_tasks
    finally:
        # Drain the tasks so none outlives the test. With no reduce op in the
        # loop, nothing else removes the disk writer's files.
        run_op_tasks_sync(op)
        if build_map_op is plan_disk_hash_shuffle_map:
            file_servers = set()
            while op.has_next():
                handle = handle_from_block(ray.get(op.get_next().block_refs[0]))
                file_servers.add((handle["shuffle_id"], handle["node_id"]))
            teardown_disk_shuffle(file_servers)


def test_shuffle_map_task_uses_operator_name():
    ctx = DataContext.get_current()
    name = "JoinShuffleMapLeft(keys=('id',), parts=2)"
    op = ShuffleMapOp(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        partition_fn=lambda table: {},
        name=name,
    )
    op.start(ExecutionOptions(), noop_counter())

    with patch(
        "ray.data._internal.execution.operators.shuffle_operators."
        "shuffle_map_operator._shuffle_map_task"
    ) as shuffle_map_task:
        shuffle_map_task.options.return_value.remote.return_value = [
            MagicMock(),
            MagicMock(),
            MagicMock(),
        ]
        op._submit_shuffle_map_task([], [])

    assert shuffle_map_task.options.call_args.kwargs["name"] == name


def test_shuffle_reduce_task_uses_operator_name():
    ctx = DataContext.get_current()
    map_op = ShuffleMapOp(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=1,
        partition_fn=lambda table: {},
    )
    name = "JoinShuffleReduce(num_partitions=1)"
    op = ShuffleReduceOp(
        map_op,
        ctx,
        num_partitions=1,
        reduce_fn=lambda partition_id, tables_by_input: iter(()),
        reduce_ray_remote_args={"name": "caller-supplied-name"},
        name=name,
    )
    op.start(ExecutionOptions(), noop_counter())

    with patch(
        "ray.data._internal.execution.operators.shuffle_operators."
        "shuffle_reduce_operator._shuffle_reduce_task"
    ) as shuffle_reduce_task:
        shuffle_reduce_task.options.return_value.remote.return_value = MagicMock()
        op._submit_reduce_task(0, [RefBundle((), schema=None, owns_blocks=True)])

    assert shuffle_reduce_task.options.call_args.kwargs["name"] == name


@pytest.mark.parametrize(
    "map_op_cls,task_path,returns_multiple_refs",
    [
        pytest.param(
            ShuffleMapOp,
            "ray.data._internal.execution.operators.shuffle_operators."
            "shuffle_map_operator._shuffle_map_task",
            True,
            id="object_store",
        ),
        # The disk writer is a plain map op; see
        # test_disk_shuffle_map_is_plain_map_operator.
    ],
)
def test_shuffle_map_task_uses_context_label_selector(
    restore_data_context, map_op_cls, task_path, returns_multiple_refs
):
    restore_data_context.execution_options.label_selector = {
        "subcluster": "train",
        "zone": "us-west",
    }
    op = map_op_cls(
        InputDataBuffer(restore_data_context, []),
        restore_data_context,
        num_partitions=1,
        partition_fn=lambda table: {},
    )
    op.start(ExecutionOptions(), noop_counter())

    with patch(task_path) as shuffle_map_task:
        shuffle_map_task.options.return_value.remote.return_value = (
            [MagicMock(), MagicMock()] if returns_multiple_refs else MagicMock()
        )
        op._submit_shuffle_map_task([], [])

    assert shuffle_map_task.options.call_args.kwargs["label_selector"] == {
        "subcluster": "train",
        "zone": "us-west",
    }


@pytest.mark.parametrize(
    "remote_args, expected_options",
    [
        (
            {
                "num_cpus": 2,
                "num_gpus": 1,
                "resources": {"bar": 1},
                "runtime_env": {"env_vars": {"CUSTOM": "x"}},
            },
            {
                "num_cpus": 2,
                "num_gpus": 1,
                "resources": {"bar": 1},
                "runtime_env": {"env_vars": {"CUSTOM": "x"}},
            },
        ),
        # None means "default" to ray.remote and must not override the operator's ask.
        ({"num_cpus": None, "num_gpus": None, "memory": None}, {"num_cpus": 1}),
    ],
)
def test_disk_shuffle_map_applies_ray_remote_args(
    restore_data_context, remote_args, expected_options
):
    map_op = plan_disk_hash_shuffle_map(
        InputDataBuffer(restore_data_context, []),
        restore_data_context,
        num_partitions=1,
        partition_fn=lambda table: {},
        ray_remote_args=remote_args,
    )

    kwargs = map_op._get_dynamic_ray_remote_args()
    assert {k: kwargs[k] for k in expected_options} == expected_options
    assert ("num_gpus" in kwargs) == ("num_gpus" in expected_options)
    assert "memory" not in kwargs


def test_disk_shuffle_write_fn_caps_polars_threads_in_task(monkeypatch):
    """Shuffle map tasks cap polars at one thread from inside the task instead
    of through a runtime env, so the writer's remote args stay equal to the
    upstream read's and the two fuse. A cap the user already set wins."""
    from ray.data._internal.execution.interfaces.task_context import TaskContext

    write_fn = DiskShuffleWriteFn(
        partition_fn=lambda table: {},
        num_partitions=1,
        out_dir="unused",
        shuffle_id="s",
        compression=None,
        block_transformer=None,
    )
    seen = []

    def _fake_write(blocks, **kwargs):
        seen.append(os.environ.get("POLARS_MAX_THREADS"))
        return {"num_rows": np.zeros(1), "decoded_bytes": np.zeros(1)}

    ctx = TaskContext(task_idx=0, op_name="writer")
    with patch(
        "ray.data._internal.execution.operators.shuffle_operators."
        "disk_shuffle_tasks._write_disk_shuffle_file",
        side_effect=_fake_write,
    ):
        monkeypatch.delenv("POLARS_MAX_THREADS", raising=False)
        list(write_fn([], ctx))
        monkeypatch.setenv("POLARS_MAX_THREADS", "4")
        list(write_fn([], ctx))
    assert seen == ["1", "4"]

    # The object-store map task shares the helper; it cleans up after itself.
    monkeypatch.delenv("POLARS_MAX_THREADS", raising=False)
    with cap_polars_threads():
        assert os.environ["POLARS_MAX_THREADS"] == "1"
    assert "POLARS_MAX_THREADS" not in os.environ


def test_disk_shuffle_map_reports_shuffled_rows_and_bytes(
    ray_start_regular_shared_2_cpus, data_context_shuffle_v2
):
    """The writer yields a one-row handle per task; its stats and progress row
    count must describe the shuffled data instead (DATA-3860). File servers
    are owned by the regroup op and killed at executor shutdown, so none
    survive the finished execution."""
    from ray._common.test_utils import wait_for_condition
    from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_runtime import (  # noqa: E501
        _SHUFFLE_FILE_SERVER_NAMESPACE,
    )

    def _alive_file_servers():
        return [
            actor
            for actor in ray.util.list_named_actors(all_namespaces=True)
            if actor["namespace"] == _SHUFFLE_FILE_SERVER_NAMESPACE
        ]

    DataContext.get_current().use_disk_based_hash_shuffle = True
    ds = (
        ray.data.range(1000, override_num_blocks=4)
        .repartition(3, keys=["id"])
        .materialize()
    )
    wait_for_condition(lambda: not _alive_file_servers())

    stats = ds._raw_stats()
    while "HashShuffleMap" not in stats.base_name:
        assert len(stats.parents) == 1, f"no HashShuffleMap above {stats.base_name}"
        if "Regroup" in stats.base_name:
            regroup_rows_received = stats.extra_metrics["num_row_inputs_received"]
        (stats,) = stats.parents
    block_stats = [bs for bss in stats.metadata.values() for bs in bss]
    # 1000 int64 ids, no nulls: 8 decoded bytes per row.
    assert (
        sum(bs.num_rows for bs in block_stats),
        sum(bs.size_bytes for bs in block_stats),
        stats.extra_metrics["row_outputs_taken"],
        stats.extra_metrics["rows_task_outputs_generated"],
        regroup_rows_received,
    ) == (1000, 8000, 1000, 1000, 1000)


def test_disk_regroup_folds_handles_into_node_file_sizes(
    ray_start_regular_shared_2_cpus,
):
    ctx = DataContext.get_current()
    writer = plan_disk_hash_shuffle_map(
        InputDataBuffer(ctx, []), ctx, num_partitions=2, partition_fn=lambda t: {}
    )
    reduce_op = plan_disk_hash_shuffle_reduce(
        writer, ctx, num_partitions=2, reduce_fn=lambda *args: []
    )
    regroup_op = reduce_op.input_dependencies[0]
    regroup_op.start(ExecutionOptions(), BlockRefCounter())

    # Three map tasks on this node appended to its partition files: for
    # partition 0 in the order 0, 2, 1 and for partition 1 in the order 2, 0;
    # task 1 wrote nothing for partition 1. Handles arrive in any order. Task
    # 2 saw a null-typed column where task 0 saw int64; the table carries
    # the lowest map id's.
    shuffle_id = f"shuffle-{uuid.uuid4().hex[:8]}"
    node_id = ray.get_runtime_context().get_node_id()
    prefix = f"/shuffle/node_{node_id}"
    handles = [
        (2, [12, 4], pa.schema([("x", pa.null())])),
        (1, [21, 0], None),
        (0, [7, 8], pa.schema([("x", pa.int64())])),
    ]
    try:
        for map_id, record_ends, schema in handles:
            regroup_op.add_input(
                _handle_bundle(
                    {
                        "shuffle_id": shuffle_id,
                        "map_id": map_id,
                        "attempt_token": 100 + map_id,
                        "num_rows": np.array([1, 1]),
                        "path": prefix,
                        "record_ends": np.array(record_ends),
                        "schema": schema,
                    }
                ),
                0,
            )
        regroup_op.all_inputs_done()

        # Every partition's entry is the same shared node table.
        refs = [regroup_op.get_next().blocks[0].ref for _ in range(2)]
        assert refs[0] == refs[1]
        table = ray.get(refs[0])
        # Per node, per partition: the end of the last of the node's records.
        assert {n: s.tolist() for n, s in table["sizes_by_node"].items()} == {
            (shuffle_id, node_id, prefix): [21, 8]
        }
        assert table["committed_token_by_map_id"] == {0: 100, 1: 101, 2: 102}
        assert table["schema"] == pa.schema([("x", pa.int64())])
    finally:
        regroup_op.teardown()


def test_disk_shuffle_reduce_op_emits_partitions_in_order(restore_data_context):
    writer = plan_disk_hash_shuffle_map(
        InputDataBuffer(restore_data_context, []),
        restore_data_context,
        num_partitions=2,
        partition_fn=lambda table: {},
    )
    op = plan_disk_hash_shuffle_reduce(
        writer,
        restore_data_context,
        num_partitions=2,
        reduce_fn=lambda partition_id, tables_by_input: iter(()),
        preserve_partition_order=True,
    )
    op.start(ExecutionOptions(), noop_counter())
    with patch(
        "ray.data._internal.execution.operators.shuffle_operators."
        "disk_shuffle_reduce_operator._disk_shuffle_reduce_task"
    ) as reduce_task:
        reduce_task.options.return_value.remote.return_value = MagicMock()
        for partition_id in range(2):
            op._submit_reduce_task(
                partition_id, RefBundle((), schema=None, owns_blocks=True)
            )

    # Partition 1 finishes first; its output must wait behind partition 0's.
    outputs = [RefBundle((), schema=None, owns_blocks=True) for _ in range(2)]
    for partition_id in (1, 0):
        op._handle_reduce_output_ready(partition_id, outputs[partition_id])
        assert op.has_next() == (partition_id == 0)
        op._handle_reduce_done(partition_id, None, None, None, False)

    assert [op.get_next() for _ in range(2)] == outputs
    assert not op.has_next()


def test_disk_shuffle_map_is_plain_map_operator(restore_data_context):
    """The disk-shuffle map stage is a task-pool map feeding the reduce, and
    its tasks pick up the execution options' label selector like any map."""
    from ray.data._internal.execution.operators.task_pool_map_operator import (
        TaskPoolMapOperator,
    )

    restore_data_context.execution_options.label_selector = {
        "subcluster": "train",
        "zone": "us-west",
    }
    map_op = plan_disk_hash_shuffle_map(
        InputDataBuffer(restore_data_context, []),
        restore_data_context,
        num_partitions=1,
        partition_fn=lambda table: {},
    )
    assert isinstance(map_op, TaskPoolMapOperator)
    assert not map_op.isolate_workers
    assert map_op.supports_fusion()
    remote_args = map_op._get_dynamic_ray_remote_args()
    assert remote_args["label_selector"] == {
        "subcluster": "train",
        "zone": "us-west",
    }
    # No runtime env of its own: the polars thread cap is set in the task so
    # the writer's remote args match the upstream read's and the two fuse.
    assert "runtime_env" not in remote_args


@pytest.mark.parametrize(
    "map_op_cls,reduce_op_cls,task_path",
    [
        pytest.param(
            ShuffleMapOp,
            ShuffleReduceOp,
            "ray.data._internal.execution.operators.shuffle_operators."
            "shuffle_reduce_operator._shuffle_reduce_task",
            id="object_store",
        ),
        pytest.param(
            plan_disk_hash_shuffle_map,
            plan_disk_hash_shuffle_reduce,
            "ray.data._internal.execution.operators.shuffle_operators."
            "disk_shuffle_reduce_operator._disk_shuffle_reduce_task",
            id="disk",
        ),
    ],
)
def test_shuffle_reduce_task_merges_label_selector(
    restore_data_context, map_op_cls, reduce_op_cls, task_path
):
    restore_data_context.execution_options.label_selector = {
        "subcluster": "train",
        "zone": "us-west",
    }
    map_op = map_op_cls(
        InputDataBuffer(restore_data_context, []),
        restore_data_context,
        num_partitions=1,
        partition_fn=lambda table: {},
    )
    op = reduce_op_cls(
        map_op,
        restore_data_context,
        num_partitions=1,
        reduce_fn=lambda partition_id, tables_by_input: iter(()),
        reduce_ray_remote_args={
            "num_cpus": 2,
            "num_gpus": 1,
            "memory": None,
            "label_selector": {"subcluster": "validation", "node": "worker-1"},
        },
    )
    op.start(ExecutionOptions(), noop_counter())

    bundle = RefBundle((), schema=None, owns_blocks=True)
    with patch(task_path) as shuffle_reduce_task:
        shuffle_reduce_task.options.return_value.remote.return_value = MagicMock()
        if isinstance(op, DiskHashShuffleReduceOp):
            # The regroup hands the disk reduce one bundle per partition.
            op._submit_reduce_task(0, bundle)
        else:
            op._submit_reduce_task(0, [bundle])

    kwargs = shuffle_reduce_task.options.call_args.kwargs
    assert kwargs["label_selector"] == {
        "subcluster": "validation",
        "zone": "us-west",
        "node": "worker-1",
    }
    assert "memory" not in kwargs  # None must not override the estimate
    # Estimates and logical usage must advertise the same ask as the task.
    for usage in (op.incremental_resource_usage(), op.current_logical_usage()):
        assert (usage.cpu, usage.gpu) == (2, 1)


# --- Multi-input reduce -------------------------------------------------------
# TODO: move these multi-input ShuffleReduceOp tests (and the _get_shard_batch
# shuffle_tasks tests above) into a dedicated operator/task-level test file --
# they aren't specific to shuffle-v2.
def test_disk_flag_off_keeps_object_store_path(
    ray_start_regular_shared_2_cpus, disable_fallback_to_object_extension
):
    """With the flag off the planner must not build the disk-shuffle stage.
    Row count alone can't tell the two paths apart and the shuffle dir is
    cleaned up eagerly, so make constructing the writer's transform fail."""
    DataContext.get_current().use_disk_based_hash_shuffle = False
    with patch.object(
        DiskShuffleWriteFn,
        "__init__",
        side_effect=AssertionError("disk-shuffle stage built with flag=False"),
    ), pytest.warns(RayDeprecationWarning, match="object store"):
        # Planning the object-store path warns that it is deprecated, even
        # when the flag came from the environment and nothing assigned it.
        # ``count()`` alone answers from metadata without planning the shuffle.
        ds = ray.data.range(200).repartition(4, keys=["id"]).materialize()
    assert ds.count() == 200


def test_disk_regroup_emits_one_bundle_per_partition(
    ray_start_regular_shared_2_cpus,
):
    """The writer emits one handle block per task. The regroup tallies rows
    per partition from them and, once all inputs are done, emits one bundle
    per partition. The reduce emits an empty partition without a task and
    submits one task per remaining bundle as it arrives."""
    ctx = DataContext.get_current()
    writer = plan_disk_hash_shuffle_map(
        InputDataBuffer(ctx, []), ctx, num_partitions=3, partition_fn=lambda t: {}
    )
    reduce_op = plan_disk_hash_shuffle_reduce(
        writer, ctx, num_partitions=3, reduce_fn=lambda *args: []
    )
    regroup_op = reduce_op.input_dependencies[0]
    regroup_op.start(ExecutionOptions(), BlockRefCounter())
    reduce_op.start(ExecutionOptions(), BlockRefCounter())
    schema = pa.schema([("id", pa.int64())])
    shuffle_id = f"shuffle-{uuid.uuid4().hex[:8]}"
    try:
        for map_id, rows in enumerate(([5, 0, 3], [2, 0, 0])):
            regroup_op.add_input(
                _handle_bundle(
                    {
                        "shuffle_id": shuffle_id,
                        "map_id": map_id,
                        "num_rows": np.array(rows),
                        "schema": schema,
                    }
                ),
                0,
            )
        assert not regroup_op.has_next()

        regroup_op.all_inputs_done()
        bundles = []
        while regroup_op.has_next():
            bundles.append(regroup_op.get_next())
        assert [b.num_rows() for b in bundles] == [7, 0, 3]

        with patch.object(reduce_op, "_submit_reduce_task") as submit:
            for bundle in bundles:
                reduce_op.add_input(bundle, 0)
        # Partition 1 is empty: one typed empty block queued, no task.
        assert [b.num_rows() for b in reduce_op._output_queue] == [0]
        assert [c.args[0] for c in submit.call_args_list] == [0, 2]
    finally:
        regroup_op.teardown()


def test_disk_regroup_op_owns_file_servers(ray_start_regular_shared_2_cpus):
    """The regroup op, not the writer task, creates the per-node
    ``ShuffleFileServer``: none exists after the writer ran or while the
    handles are only buffered, exactly one (this node) exists once the
    regroup folds them in ``all_inputs_done``, and it is gone after the
    reduce op shuts down."""
    from ray._common.test_utils import wait_for_condition
    from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_runtime import (  # noqa: E501
        _SHUFFLE_FILE_SERVER_NAMESPACE,
        _file_server_name,
    )
    from ray.data._internal.stats import Timer

    ctx = DataContext.get_current()
    writer = plan_disk_hash_shuffle_map(
        InputDataBuffer(ctx, []), ctx, num_partitions=2, partition_fn=lambda t: {}
    )
    reduce_op = plan_disk_hash_shuffle_reduce(
        writer, ctx, num_partitions=2, reduce_fn=lambda *args: []
    )
    regroup_op = reduce_op.input_dependencies[0]
    writer.start(ExecutionOptions(), noop_counter())
    regroup_op.start(ExecutionOptions(), noop_counter())
    reduce_op.start(ExecutionOptions(), noop_counter())
    for bundle in make_ref_bundles([[0], [1]]):
        writer.add_input(bundle, 0)
    writer.all_inputs_done()
    run_op_tasks_sync(writer)

    handle_bundles = []
    while writer.has_next():
        handle_bundles.append(writer.get_next())
    handle = handle_from_block(ray.get(handle_bundles[0].block_refs[0]))
    key = (handle["shuffle_id"], handle["node_id"])
    assert key[1] == ray.get_runtime_context().get_node_id()

    def _server_registered() -> bool:
        try:
            ray.get_actor(
                _file_server_name(*key), namespace=_SHUFFLE_FILE_SERVER_NAMESPACE
            )
            return True
        except ValueError:
            return False

    # Writer done, nothing ingested by the regroup yet: no server.
    assert not _server_registered()
    assert regroup_op._file_servers == {}

    for bundle in handle_bundles:
        regroup_op.add_input(bundle, 0)
    # Buffered, not folded: still no server.
    assert not _server_registered()
    assert regroup_op._file_servers == {}

    regroup_op.all_inputs_done()
    assert list(regroup_op._file_servers) == [key]
    assert _server_registered()

    reduce_op.shutdown(Timer(), force=True)
    assert regroup_op._file_servers == {}
    wait_for_condition(lambda: not _server_registered())


def test_disk_regroup_op_folds_handles_in_all_inputs_done(
    ray_start_regular_shared_2_cpus,
):
    """``add_input`` only buffers the handle bundles (no ``ray.get``, no
    tallies); ``all_inputs_done`` fetches them in one ``ray.get`` and folds
    them."""
    ctx = DataContext.get_current()
    writer = plan_disk_hash_shuffle_map(
        InputDataBuffer(ctx, []), ctx, num_partitions=2, partition_fn=lambda t: {}
    )
    reduce_op = plan_disk_hash_shuffle_reduce(
        writer, ctx, num_partitions=2, reduce_fn=lambda *args: []
    )
    regroup_op = reduce_op.input_dependencies[0]
    writer.start(ExecutionOptions(), noop_counter())
    regroup_op.start(ExecutionOptions(), noop_counter())

    shuffle_id = f"shuffle-{uuid.uuid4().hex[:8]}"
    try:
        with patch("ray.get", wraps=ray.get) as get:
            for map_id, rows, nbytes in ((0, [5, 0], [50, 0]), (1, [2, 3], [20, 30])):
                regroup_op.add_input(
                    _handle_bundle(
                        {
                            "shuffle_id": shuffle_id,
                            "map_id": map_id,
                            "num_rows": np.array(rows),
                            "decoded_bytes": np.array(nbytes),
                        }
                    ),
                    0,
                )
            # Buffered: nothing fetched or tallied yet.
            assert get.call_count == 0
            assert regroup_op.partition_bytes_by_input[0].tolist() == [0, 0]
            assert regroup_op.metrics.obj_store_mem_internal_inqueue_blocks == 2

            regroup_op.all_inputs_done()
        assert get.call_count == 1
        assert len(get.call_args.args[0]) == 2
        assert regroup_op.metrics.obj_store_mem_internal_inqueue_blocks == 0
        assert regroup_op.partition_bytes_by_input[0].tolist() == [70, 30]
        assert regroup_op.num_output_rows_total() == 10
        assert [b.num_rows() for b in regroup_op._output_queue] == [7, 3]
    finally:
        regroup_op.teardown()


def test_disk_shuffle_resource_eligibility_by_phase(ray_start_regular_shared_2_cpus):
    """The regroup is a synchronization barrier, like ``ShuffleMapOp``: during
    the map phase the writer is the only operator eligible for resources, and
    once the regroup completes the reduce and its tail take over. Without the
    barrier, the idle reduce and the Write after it would hold a share of the
    pool for the whole map phase."""
    ctx = DataContext.get_current()
    writer = plan_disk_hash_shuffle_map(
        InputDataBuffer(ctx, []), ctx, num_partitions=2, partition_fn=lambda t: {}
    )
    reduce_op = plan_disk_hash_shuffle_reduce(
        writer, ctx, num_partitions=2, reduce_fn=lambda *args: []
    )
    regroup_op = reduce_op.input_dependencies[0]
    tail = MapOperator.create(MagicMock(), reduce_op, ctx, name="Write")
    topo = build_streaming_topology(tail, ExecutionOptions(), noop_counter())
    allocator = ResourceManager(
        topo,
        ExecutionOptions(),
        MagicMock(),
        ctx,
        BlockRefCounter(add_object_out_of_scope_callback=lambda *_: True),
    ).op_resource_allocator

    # Map phase.
    assert regroup_op.is_synchronization_barrier
    assert allocator._get_eligible_ops() == [writer]

    # Phase boundary: the writer has nothing more to emit, the regroup has
    # ingested the last handle and handed its bundles to the reduce. Both
    # partitions are empty, so the reduce emits typed empty blocks on the
    # driver and launches no task.
    try:
        regroup_op.add_input(
            _handle_bundle(
                {
                    "shuffle_id": f"shuffle-{uuid.uuid4().hex[:8]}",
                    "num_rows": np.array([0, 0]),
                    "schema": pa.schema([("id", pa.int64())]),
                }
            ),
            0,
        )
        writer.mark_execution_finished()
        regroup_op.all_inputs_done()
        while regroup_op.has_next():
            reduce_op.add_input(regroup_op.get_next(), 0)
        assert [b.num_rows() for b in reduce_op._output_queue] == [0, 0]

        # Reduce phase.
        assert allocator._get_eligible_ops() == [reduce_op, tail]
    finally:
        regroup_op.teardown()


@pytest.mark.parametrize(
    "override",
    [
        {"label_selector": {"pool": "b"}},
        {"fallback_strategy": [{"label_selector": {"pool": "b"}}]},
        {"label_selector": None},
        {
            "scheduling_strategy": NodeAffinitySchedulingStrategy(
                node_id="a" * 56, soft=False
            )
        },
    ],
    ids=["changed-selector", "fallback-strategy", "removed-selector", "node-affinity"],
)
def test_disk_shuffle_retains_coverage_after_selector_change(
    restore_data_context, override
):
    ctx = restore_data_context
    ctx.execution_options.label_selector = {"pool": "a"}
    writer = plan_disk_hash_shuffle_map(
        InputDataBuffer(ctx, []), ctx, num_partitions=2, partition_fn=lambda t: {}
    )
    reduce_op = plan_disk_hash_shuffle_reduce(
        writer, ctx, num_partitions=2, reduce_fn=lambda *args: []
    )
    regroup = reduce_op.input_dependencies[0]
    options = writer._get_dynamic_ray_remote_args()
    nodes = [
        {"NodeID": pool, "Alive": True, "Labels": {"pool": pool}}
        for pool in ("a", "b", "c")
    ]
    selector = reduce_op.task_label_constraint.selector
    with patch.object(ray, "nodes", return_value=nodes):
        assert set(regroup._cleanup_node_ids(selector)) == {"a"}
        writer.task_label_constraint.observe({**options, **override})
        assert set(regroup._cleanup_node_ids(selector)) == {"a", "b", "c"}
        writer.task_label_constraint.observe(options)
        assert set(regroup._cleanup_node_ids(selector)) == {"a", "b", "c"}


def test_disk_shuffle_teardown_cleans_nodes_without_mapper_handles():
    """Cleanup must not depend on successfully returned mapper handles."""
    ctx = DataContext.get_current()
    input_op = InputDataBuffer(ctx, [])

    writer = plan_disk_hash_shuffle_map(
        input_op,
        ctx,
        num_partitions=2,
        partition_fn=lambda table: {0: table},
    )
    reduce_op = plan_disk_hash_shuffle_reduce(
        writer,
        ctx,
        num_partitions=2,
        reduce_fn=lambda *args: [],
    )
    regroup_op = reduce_op.input_dependencies[0]

    logical_op = writer._logical_operators[0]
    assert isinstance(logical_op, DiskShuffleMap)

    shuffle_id = logical_op.shuffle_id

    # Simulate cancellation before any mapper returns a handle.
    assert regroup_op._file_servers == {}
    assert regroup_op._planned_shuffle_ids == {shuffle_id}

    completion_refs = (MagicMock(), MagicMock())

    nodes = [
        {"NodeID": "node-a", "Alive": True},
        {"NodeID": "node-b", "Alive": True},
        {"NodeID": "node-c", "Alive": False},
    ]

    module = (
        "ray.data._internal.execution.operators."
        "shuffle_operators.disk_shuffle_reduce_operator"
    )

    with (
        patch(f"{module}.ray.nodes", return_value=nodes) as get_nodes,
        patch(f"{module}.teardown_disk_shuffle") as cleanup,
    ):
        regroup_op.teardown(completion_refs=completion_refs)

        get_nodes.assert_called_once()
        cleanup.assert_called_once_with(
            {
                (shuffle_id, "node-a"),
                (shuffle_id, "node-b"),
            },
            completion_refs=completion_refs,
        )

        assert not regroup_op._planned_shuffle_ids

        # Repeated teardown must not query nodes or schedule cleanup again.
        get_nodes.reset_mock()
        cleanup.reset_mock()

        regroup_op.teardown()

        get_nodes.assert_not_called()
        cleanup.assert_called_once_with(set(), completion_refs=())


@pytest.mark.parametrize(
    "map_selector,reduce_selector,expected",
    [
        ({"pool": "a"}, {"pool": "a"}, {"a", "unknown"}),
        ({"pool": "a"}, {"pool": "b"}, {"a", "b", "unknown"}),
        (None, {"pool": "b"}, {"a", "b", "c", "unknown"}),
        ({"pool": "a"}, None, {"a", "b", "c", "unknown"}),
    ],
    ids=[
        "same-selector",
        "different-selectors",
        "unconstrained-mapper",
        "unconstrained-reducer",
    ],
)
def test_disk_shuffle_teardown_respects_label_selectors(
    restore_data_context, map_selector, reduce_selector, expected
):
    ctx = restore_data_context
    ctx.execution_options.label_selector = None
    writer = plan_disk_hash_shuffle_map(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        partition_fn=lambda t: {},
        ray_remote_args={"label_selector": map_selector},
    )
    reduce_op = plan_disk_hash_shuffle_reduce(
        writer,
        ctx,
        num_partitions=2,
        reduce_fn=lambda *args: [],
        reduce_ray_remote_args={"label_selector": reduce_selector},
    )
    shuffle_id = writer._logical_operators[0].shuffle_id
    nodes = [
        {"NodeID": pool, "Alive": True, "Labels": {"pool": pool}}
        for pool in ("a", "b", "c")
    ]
    nodes.append({"NodeID": "dead", "Alive": False, "Labels": {"pool": "a"}})
    nodes.append({"NodeID": "unknown", "Alive": True})

    # A cancelled writer may have created files without returning a handle.
    refs = (MagicMock(),)
    reduce_op._shutdown_completion_refs = refs
    module = (
        "ray.data._internal.execution.operators."
        "shuffle_operators.disk_shuffle_reduce_operator"
    )
    with (
        patch.object(ray, "nodes", return_value=nodes),
        patch(f"{module}.teardown_disk_shuffle") as cleanup,
    ):
        reduce_op._do_shutdown(force=False)

    cleanup.assert_called_once_with(
        {(shuffle_id, node) for node in expected}, completion_refs=refs
    )


def test_disk_shuffle_cleanup_respects_fused_writer_selector(restore_data_context):
    ctx = restore_data_context
    ctx.execution_options.label_selector = {"pool": "a"}
    writer = plan_disk_hash_shuffle_map(
        InputDataBuffer(ctx, []), ctx, num_partitions=2, partition_fn=lambda t: {}
    )
    # The first reducer writes the second shuffle on pool b.
    fused = plan_disk_hash_shuffle_reduce(
        writer,
        ctx,
        num_partitions=2,
        reduce_fn=lambda *args: [],
        reduce_ray_remote_args={"label_selector": {"pool": "b"}},
    )
    downstream = plan_disk_hash_shuffle_reduce(
        fused,
        ctx,
        num_partitions=2,
        reduce_fn=lambda *args: [],
        reduce_ray_remote_args={"label_selector": {"pool": "c"}},
    )
    regroup = downstream.input_dependencies[0]
    nodes = [
        {"NodeID": pool, "Alive": True, "Labels": {"pool": pool}}
        for pool in ("a", "b", "c", "d")
    ]
    with patch.object(ray, "nodes", return_value=nodes):
        selector = downstream.task_label_constraint.selector
        assert set(regroup._cleanup_node_ids(selector)) == {"b", "c"}


@pytest.mark.parametrize(
    "timed_out",
    [False, True],
    ids=["completed", "timed-out"],
)
def test_disk_shuffle_cleanup_before_and_after_task_completion(tmp_path, timed_out):
    from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_runtime import (
        _DISK_SHUFFLE_CLEANUP_WAIT_TIMEOUT_S,
        _cleanup_shuffle_dir,
    )

    map_dir = tmp_path / "map"
    reduce_dir = tmp_path / "reduce"

    map_dir.mkdir()
    reduce_dir.mkdir()

    (map_dir / "map_0.shf").touch()
    (reduce_dir / "reduce_p0.bin").touch()

    completion_refs = (MagicMock(), MagicMock())

    def wait_for_completion(refs, **kwargs):
        # Existing directories must already be removed before waiting.
        assert not map_dir.exists()
        assert not reduce_dir.exists()

        # Simulate tasks recreating directories during cancellation.
        map_dir.mkdir()
        reduce_dir.mkdir()

        (map_dir / "late_map.shf").touch()
        (reduce_dir / "late_reduce.bin").touch()

        if timed_out:
            return refs[:1], refs[1:]

        return refs, []

    with patch.object(
        ray,
        "wait",
        side_effect=wait_for_completion,
    ) as wait:
        _cleanup_shuffle_dir._function(
            str(map_dir),
            str(reduce_dir),
            completion_refs,
        )

    wait.assert_called_once_with(
        list(completion_refs),
        num_returns=len(completion_refs),
        timeout=_DISK_SHUFFLE_CLEANUP_WAIT_TIMEOUT_S,
        fetch_local=False,
    )

    # The second cleanup must run even if the wait times out.
    assert not map_dir.exists()
    assert not reduce_dir.exists()


def test_disk_shuffle_shutdown_completion_refs_are_reusable():
    from ray._raylet import ObjectRefGenerator

    ctx = DataContext.get_current()
    writer = plan_disk_hash_shuffle_map(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        partition_fn=lambda table: {0: table},
    )
    reduce_a = plan_disk_hash_shuffle_reduce(
        writer,
        ctx,
        num_partitions=2,
        reduce_fn=lambda *args: [],
    )

    # Simulate a reducer that also acts as the writer
    # for the next disk shuffle.
    reduce_b = plan_disk_hash_shuffle_reduce(
        reduce_a,
        ctx,
        num_partitions=2,
        reduce_fn=lambda *args: [],
    )

    def make_task():
        ref = MagicMock()
        generator = MagicMock(spec=ObjectRefGenerator)
        generator.completed.return_value = ref

        task = MagicMock()
        task.get_waitable.return_value = generator
        return task, ref

    writer_task, writer_ref = make_task()
    shared_task, shared_ref = make_task()
    reduce_task, reduce_ref = make_task()

    writer_tasks = [writer_task]
    reduce_a_tasks = [shared_task]
    reduce_b_tasks = [reduce_task]

    expected_a = {writer_ref, shared_ref}
    expected_b = {shared_ref, reduce_ref}

    def cancel(force):
        # Both shuffle cleanups must already have captured
        # their completion refs before cancellation starts.
        assert set(reduce_a._shutdown_completion_refs) == expected_a
        assert set(reduce_b._shutdown_completion_refs) == expected_b

    for task in (writer_task, shared_task, reduce_task):
        task._cancel.side_effect = cancel

    regroup_a = reduce_a.input_dependencies[0]
    regroup_b = reduce_b.input_dependencies[0]

    with (
        patch.object(writer, "get_active_tasks", return_value=writer_tasks),
        patch.object(reduce_a, "get_active_tasks", return_value=reduce_a_tasks),
        patch.object(reduce_b, "get_active_tasks", return_value=reduce_b_tasks),
        patch.object(regroup_a, "teardown") as cleanup_a,
        patch.object(regroup_b, "teardown") as cleanup_b,
    ):
        reduce_a.capture_shutdown_completion_refs()
        reduce_b.capture_shutdown_completion_refs()

        assert set(reduce_a._shutdown_completion_refs) == expected_a
        assert set(reduce_b._shutdown_completion_refs) == expected_b

        writer._cancel_active_tasks(force=False)
        writer_tasks.clear()

        reduce_a._do_shutdown(force=False)
        reduce_a_tasks.clear()

        reduce_b._do_shutdown(force=False)

        assert set(cleanup_a.call_args.kwargs["completion_refs"]) == expected_a

        assert set(cleanup_b.call_args.kwargs["completion_refs"]) == expected_b

    for task in (writer_task, shared_task, reduce_task):
        task._cancel.assert_called_once_with(force=False)


@pytest.mark.skipif(
    sys.platform != "linux",
    reason="Requires Linux SIGINT cancellation semantics",
)
@pytest.mark.parametrize(
    "cancel_during_mkdir,use_label_selector",
    [
        pytest.param(False, False, id="after-mkdir"),
        pytest.param(True, False, id="during-mkdir"),
        pytest.param(True, True, id="during-mkdir-label-constrained"),
    ],
)
def test_disk_shuffle_mid_map_cancel_cleans_directories(
    cancel_during_mkdir,
    use_label_selector,
):
    """Cancelled mappers must not strand disk shuffle directories."""
    import os
    import subprocess
    import textwrap

    # A separate process isolates SIGINT from the pytest runner and starts a
    # private Ray cluster. This test deliberately uses a single local node.
    script = textwrap.dedent(
        r"""
        import glob
        import os
        import shutil
        import signal
        import tempfile
        import threading
        import time
        from pathlib import Path
        from unittest.mock import patch

        import ray
        import ray.data._internal.planner.plan_all_to_all_op as planner
        from ray.data.context import DataContext, ShuffleStrategy

        cancel_during_mkdir = (
            os.environ["TEST_CANCEL_DURING_MKDIR"] == "1"
        )

        class GatedPartition:
            def __init__(self, marker, release):
                self.marker = str(marker)
                self.release = str(release)

            def __call__(self, table):
                # DiskShuffleWriteFn creates the map directory before invoking
                # partition_fn. Cancel only after the marker is written.
                Path(self.marker).touch()
                deadline = time.monotonic() + 40
                while not Path(self.release).exists():
                    if time.monotonic() > deadline:
                        raise TimeoutError("partition gate was not released")
                    time.sleep(0.05)
                return {0: table}

        class DelayedMkdirWriter:
            def __init__(self, writer, marker, completed):
                self.writer = writer
                self.marker = str(marker)
                self.completed = str(completed)

            def __call__(self, *args, **kwargs):
                original_makedirs = os.makedirs

                def delayed_makedirs(path, *args, **kwargs):
                    if os.fspath(path) != self.writer._out_dir:
                        return original_makedirs(path, *args, **kwargs)

                    Path(self.marker).touch()

                    try:
                        deadline = time.monotonic() + 30
                        while time.monotonic() < deadline:
                            time.sleep(0.05)
                        raise TimeoutError("mkdir was not cancelled")
                    except KeyboardInterrupt:
                        # Simulate a filesystem operation that completes
                        # after task cancellation has been requested.
                        time.sleep(2)
                        original_makedirs(path, *args, **kwargs)
                        Path(self.completed).touch()
                        raise

                os.makedirs = delayed_makedirs
                try:
                    yield from self.writer(*args, **kwargs)
                finally:
                    os.makedirs = original_makedirs

        def dirs():
            return set(glob.glob(os.path.join(
                tempfile.gettempdir(), "ray_shuffle_disk_*"
            )))

        ray.init(
            num_cpus=2,
            include_dashboard=False,
            labels={"shuffle-role": "active"},
        )
        baseline = dirs()
        gate_reached = threading.Event()
        stop_monitor = threading.Event()
        interrupted = False
        leftover = set()
        error = None

        try:
            ctx = DataContext.get_current()
            ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
            ctx.use_disk_based_hash_shuffle = True
            ctx.shuffle_input_batch_bytes = 0
            if os.environ["TEST_USE_LABEL_SELECTOR"] == "1":
                ctx.execution_options.label_selector = {"shuffle-role": "active"}

            with tempfile.TemporaryDirectory(prefix="disk_shuffle_gate_") as d:
                marker = Path(d) / "entered"
                release = Path(d) / "release"
                mkdir_completed = Path(d) / "mkdir_completed"

                original_writer = planner.DiskShuffleWriteFn

                def make_delayed_writer(*args, **kwargs):
                    return DelayedMkdirWriter(
                        original_writer(*args, **kwargs),
                        marker,
                        mkdir_completed,
                    )

                def watch_gate():
                    deadline = time.monotonic() + 30
                    while not stop_monitor.is_set() and time.monotonic() < deadline:
                        if marker.exists():
                            gate_reached.set()
                            os.kill(os.getpid(), signal.SIGINT)
                            return
                        time.sleep(0.05)

                monitor = threading.Thread(target=watch_gate, daemon=True)
                monitor.start()
                try:
                    ds = ray.data.range(1000, override_num_blocks=1).repartition(
                        4, keys=["id"]
                    )
                    if cancel_during_mkdir:
                        fault_injection = patch.object(
                            planner,
                            "DiskShuffleWriteFn",
                            side_effect=make_delayed_writer,
                        )
                    else:
                        fault_injection = patch.object(
                            planner,
                            "_make_hash_partition_fn",
                            return_value=GatedPartition(marker, release),
                        )

                    with fault_injection:
                        try:
                            ds.materialize()
                        except KeyboardInterrupt:
                            interrupted = True
                finally:
                    stop_monitor.set()
                    monitor.join(timeout=2)
                    release.touch()
                    if cancel_during_mkdir:
                        deadline = time.monotonic() + 15
                        while not mkdir_completed.exists():
                            if time.monotonic() > deadline:
                                raise AssertionError(
                                    "Delayed mkdir never completed after cancellation"
                                )
                            time.sleep(0.05)

            # Let async cancellation/cleanup tasks settle.
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                if not (dirs() - baseline):
                    break
                time.sleep(0.1)
            leftover = dirs() - baseline
            print(
                "CANCEL_RESULT",
                f"gate={gate_reached.is_set()}",
                f"interrupted={interrupted}",
                f"leftover={sorted(leftover)}",
                flush=True,
            )
        except BaseException as exc:
            error = exc
        finally:
            # Limit cleanup strictly to new paths in the local temp root.
            tmp_root = Path(tempfile.gettempdir()).resolve()
            for path in dirs() - baseline:
                p = Path(path)
                if (
                    p.parent.resolve() == tmp_root
                    and p.name.startswith("ray_shuffle_disk_")
                    and not p.is_symlink()
                ):
                    shutil.rmtree(p, ignore_errors=True)
            ray.shutdown()

        if error is not None:
            raise error
        assert gate_reached.is_set(), "map task never entered partition gate"
        assert interrupted, "driver did not catch cancellation SIGINT"
        assert not leftover, f"shuffle directories leaked: {sorted(leftover)}"
    """
    )

    # Keep the temporary root short to avoid exceeding the Unix domain
    # socket path length limit during Ray initialization.
    with tempfile.TemporaryDirectory(prefix="rds_", dir="/tmp") as tmp_dir:
        env = os.environ.copy()
        env.pop("RAY_ADDRESS", None)
        env["TMPDIR"] = tmp_dir
        env["TMP"] = tmp_dir
        env["TEMP"] = tmp_dir
        env["TEST_CANCEL_DURING_MKDIR"] = "1" if cancel_during_mkdir else "0"
        env["TEST_USE_LABEL_SELECTOR"] = "1" if use_label_selector else "0"

        completed = subprocess.run(
            [sys.executable, "-u", "-c", script],
            capture_output=True,
            text=True,
            timeout=120,
            env=env,
        )

        assert completed.returncode == 0, (
            f"child exited {completed.returncode}\n"
            f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
        )
        assert (
            "CANCEL_RESULT gate=True interrupted=True leftover=[]" in completed.stdout
        )


def _ipc_shard_bundle(partition_id, table):
    """One partition's shard as a ShuffleMapOp emits it: an IPC-encoded buffer
    stamped with the partition id."""
    from ray.data._internal.execution.interfaces import BlockEntry

    buf = _encode_partition_ipc(table, _ipc_write_options("none"))
    meta = BlockMetadata(
        num_rows=table.num_rows,
        size_bytes=table.nbytes,
        exec_stats=None,
        input_files=make_partition_sentinel(partition_id),
    )
    return RefBundle(
        (
            BlockEntry(
                ref=ray.put(buf),  # pyrefly: ignore[bad-argument-type]
                metadata=meta,
            ),
        ),
        schema=table.schema,
        owns_blocks=True,
    )


def _make_multi_input_reduce_op(reduce_fn, num_inputs=2, num_partitions=2):
    ctx = DataContext.get_current()
    maps = [
        ShuffleMapOp(
            InputDataBuffer(ctx, make_ref_bundles([[0]])),
            ctx,
            num_partitions=num_partitions,
            partition_fn=lambda t: {},
        )
        for _ in range(num_inputs)
    ]
    return ShuffleReduceOp(
        maps,
        ctx,
        num_partitions=num_partitions,
        reduce_fn=reduce_fn,
        disallow_block_splitting=True,
    )


def _drain_reduce_op_bundles(op, feed) -> list[list[pa.Table]]:
    """Run `op` over `feed` (bundle, input_index) pairs and return each output
    bundle's tables."""
    op.start(ExecutionOptions(), noop_counter())
    for bundle, input_index in feed:
        op.add_input(bundle, input_index)
    op.all_inputs_done()
    run_op_tasks_sync(op)
    bundles: list[list[pa.Table]] = []
    while op.has_next():
        bundles.append([ray.get(ref) for ref in op.get_next().block_refs])
    return bundles


def _drain_reduce_op(op, feed):
    """Run `op` over `feed` (bundle, input_index) pairs and return output tables."""
    tables = []
    for bundle_tables in _drain_reduce_op_bundles(op, feed):
        tables.extend(bundle_tables)
    return tables


def _concat_inputs_reduce_fn():
    def _reduce(partition_id, tables_by_input):
        tables = [t for shards in tables_by_input for t in shards]
        if tables:
            yield pa.concat_tables(tables)

    return _reduce


def test_reduce_op_combines_all_inputs(ray_start_regular_shared_2_cpus):
    """Both inputs' shards for a partition reach the reducer, in input order."""
    op = _make_multi_input_reduce_op(_concat_inputs_reduce_fn(), num_inputs=2)
    feed = [
        (_ipc_shard_bundle(0, pa.table({"src": ["L"], "v": [1]})), 0),
        (_ipc_shard_bundle(0, pa.table({"src": ["R"], "v": [2]})), 1),
    ]
    out = pa.concat_tables(_drain_reduce_op(op, feed))
    assert sorted(out.column("src").to_pylist()) == ["L", "R"]
    assert sorted(out.column("v").to_pylist()) == [1, 2]


def test_reduce_op_runs_when_an_input_is_missing(ray_start_regular_shared_2_cpus):
    """A partition that never receives one input (a block-less side) is still
    reduced -- the reducer sees an empty shard list for the missing input rather
    than the op hanging on a never-paired partition."""
    op = _make_multi_input_reduce_op(_concat_inputs_reduce_fn(), num_inputs=2)
    # Only input 0 delivers partition 0; input 1 never does.
    feed = [(_ipc_shard_bundle(0, pa.table({"src": ["L"], "v": [1]})), 0)]
    out = pa.concat_tables(_drain_reduce_op(op, feed))
    assert out.column("src").to_pylist() == ["L"]
    assert op.has_completed()


def _yield_each_shard_reduce_fn(fail_partition=None):
    """Yields one output block per shard, so a partition can yield several."""

    def _reduce(partition_id, tables_by_input):
        yield from tables_by_input[0]
        if partition_id == fail_partition:
            raise ValueError(f"reduce of partition {partition_id} failed")

    return _reduce


def _run_whole_partition_reduce_op(reduce_fn, feed):
    """Runs a one-input reduce op in whole-partition mode over ``feed``. Returns
    a (block count, sorted ``v`` values) pair per output bundle, sorted."""
    op = _make_multi_input_reduce_op(reduce_fn, num_inputs=1)
    op.set_emit_whole_partitions()
    bundles = _drain_reduce_op_bundles(op, [(bundle, 0) for bundle in feed])
    assert op.metrics.obj_store_mem_internal_outqueue == 0
    outputs = []
    for tables in bundles:
        values = pa.concat_tables(tables).column("v").to_pylist()
        outputs.append((len(tables), sorted(values)))
    return sorted(outputs)


def test_reduce_op_emits_whole_partitions(ray_start_regular_shared_2_cpus):
    """Each partition's output blocks come out together as one bundle."""
    shards = [_ipc_shard_bundle(0, pa.table({"v": [v]})) for v in range(3)]
    feed = [
        RefBundle.merge_ref_bundles(shards),
        _ipc_shard_bundle(1, pa.table({"v": [9]})),
    ]
    outputs = _run_whole_partition_reduce_op(_yield_each_shard_reduce_fn(), feed)
    assert outputs == [(1, [9]), (3, [0, 1, 2])]


def test_reduce_op_emits_whole_partition_after_retry(
    ray_start_regular_shared_2_cpus, tmp_path
):
    """A reduce task whose worker dies after yielding a block is retried, and
    its partition still comes out once, as one bundle."""
    crashed = tmp_path / "crashed"

    def _reduce(partition_id, tables_by_input):
        for table in tables_by_input[0]:
            yield table
            if not crashed.exists():
                crashed.touch()
                os._exit(1)

    shards = [_ipc_shard_bundle(0, pa.table({"v": [v]})) for v in range(3)]
    outputs = _run_whole_partition_reduce_op(
        _reduce, [RefBundle.merge_ref_bundles(shards)]
    )
    assert crashed.exists()
    assert outputs == [(3, [0, 1, 2])]


def test_reduce_op_drops_failed_partition(ray_start_regular_shared_2_cpus):
    """Blocks held for a partition whose reduce task fails aren't emitted."""
    op = _make_multi_input_reduce_op(
        _yield_each_shard_reduce_fn(fail_partition=0), num_inputs=1
    )
    op.set_emit_whole_partitions()
    feed = [(_ipc_shard_bundle(0, pa.table({"v": [1]})), 0)]
    with pytest.raises(Exception, match="reduce of partition 0 failed"):
        _drain_reduce_op(op, feed)

    assert not op.has_next()
    assert op.metrics.obj_store_mem_internal_outqueue == 0


_V2_OP_CLASSES = [
    (ShuffleMapOp, ShuffleReduceOp),
    (plan_disk_hash_shuffle_map, plan_disk_hash_shuffle_reduce),
]


def _make_map_op(map_op_cls, upstream_total_rows=None, block_transformer=None):
    ctx = DataContext.get_current()
    upstream = InputDataBuffer(ctx, [])
    upstream.num_output_rows_total = lambda: upstream_total_rows
    return map_op_cls(
        upstream,
        ctx,
        num_partitions=2,
        partition_fn=lambda table: {},
        block_transformer=block_transformer,
    )


@pytest.mark.parametrize("map_op_cls,reduce_op_cls", [(ShuffleMapOp, ShuffleReduceOp)])
def test_reduce_num_output_rows_total_unknown_with_block_transformer(
    map_op_cls, reduce_op_cls
):
    map_op = _make_map_op(
        map_op_cls, upstream_total_rows=100, block_transformer=lambda table: table
    )
    reduce_op = reduce_op_cls(
        map_op, map_op.data_context, num_partitions=2, reduce_fn=lambda *args: []
    )

    assert reduce_op.num_output_rows_total() is None


@pytest.mark.parametrize("map_op_cls", [ShuffleMapOp])
def test_map_num_outputs_total_is_num_partitions(map_op_cls):
    assert _make_map_op(map_op_cls).num_outputs_total() == 2


@pytest.mark.parametrize("map_op_cls", [ShuffleMapOp])
def test_map_num_outputs_total_is_zero_without_input(
    ray_start_regular_shared_2_cpus, map_op_cls
):
    """No map task ever ran, so no partition bundle is emitted."""
    op = _make_map_op(map_op_cls)
    op.start(ExecutionOptions(), noop_counter())
    op.all_inputs_done()
    assert not op.has_next()
    assert op.num_outputs_total() == 0


@pytest.mark.parametrize("map_op_cls", [ShuffleMapOp])
def test_map_op_records_task_metrics_and_stats(
    ray_start_regular_shared_2_cpus, map_op_cls
):
    ctx = DataContext.get_current()
    op = map_op_cls(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        partition_fn=lambda table: {0: table},
    )
    op.start(ExecutionOptions(), noop_counter())
    op.add_input(make_ref_bundles([[1, 2, 3]])[0], 0)
    # Inputs are batched per node; the final flush happens once inputs are done.
    op.all_inputs_done()
    assert op.metrics.num_tasks_submitted == 1
    run_op_tasks_sync(op)

    outputs = []
    while op.has_next():
        outputs.append(op.get_next())
    assert len(outputs) == 2

    d = op.metrics.as_dict()
    assert d["num_tasks_finished"] == 1
    assert d["num_tasks_running"] == 0
    assert d["num_outputs_taken"] == 2
    # The map task's own wall time reaches the operator (it used to be dropped).
    assert op.metrics.task_worker_completion_time_s > 0

    # One stats row per map task, under the phase name, stamped with its index.
    stats = op.get_stats()
    assert list(stats) == ["map"]
    (block_stats,) = stats["map"]
    assert block_stats.exec_stats.task_idx == 0


@pytest.mark.parametrize("map_op_cls,reduce_op_cls", _V2_OP_CLASSES)
def test_reduce_num_output_rows_total_borrows_map_total(map_op_cls, reduce_op_cls):
    map_op = _make_map_op(map_op_cls, upstream_total_rows=100)
    reduce_op = reduce_op_cls(
        map_op, map_op.data_context, num_partitions=2, reduce_fn=lambda *args: []
    )

    assert reduce_op.num_output_rows_total() == 100


@pytest.mark.parametrize("map_op_cls,reduce_op_cls", _V2_OP_CLASSES)
def test_reduce_num_output_rows_total_unknown_when_row_count_not_preserved(
    map_op_cls, reduce_op_cls
):
    map_op = _make_map_op(map_op_cls, upstream_total_rows=100)
    reduce_op = reduce_op_cls(
        map_op,
        map_op.data_context,
        num_partitions=2,
        reduce_fn=lambda *args: [],
        preserves_row_count=False,
    )

    assert reduce_op.num_output_rows_total() is None


def test_reduce_op_estimates_totals_from_finished_tasks(
    ray_start_regular_shared_2_cpus,
):
    """With the row count not preserved, totals come from finished reducers."""
    ctx = DataContext.get_current()
    map_op = ShuffleMapOp(
        InputDataBuffer(ctx, make_ref_bundles([[0]])),
        ctx,
        num_partitions=2,
        partition_fn=lambda t: {},
    )
    op = ShuffleReduceOp(
        map_op,
        ctx,
        num_partitions=2,
        reduce_fn=_concat_inputs_reduce_fn(),
        disallow_block_splitting=True,
        preserves_row_count=False,
    )
    assert op.num_outputs_total() is None
    assert op.num_output_rows_total() is None

    feed = [
        (_ipc_shard_bundle(0, pa.table({"v": [1, 2]})), 0),
        (_ipc_shard_bundle(1, pa.table({"v": [3, 4, 5, 6]})), 0),
    ]
    tables = _drain_reduce_op(op, feed)
    assert sum(t.num_rows for t in tables) == 6

    assert op.num_outputs_total() == 2
    assert op.num_output_rows_total() == 6
    d = op.metrics.as_dict()
    assert d["num_tasks_submitted"] == d["num_tasks_finished"] == 2
    assert d["num_tasks_running"] == 0
    assert d["row_outputs_taken"] == 6
    stats = op.get_stats()
    assert list(stats) == ["reduce"]
    assert len(stats["reduce"]) == 2


def _make_single_input_reduce_op(num_partitions, **kwargs):
    ctx = DataContext.get_current()
    map_op = ShuffleMapOp(
        InputDataBuffer(ctx, make_ref_bundles([[0]])),
        ctx,
        num_partitions=num_partitions,
        partition_fn=lambda t: {},
    )
    return ShuffleReduceOp(
        map_op,
        ctx,
        num_partitions=num_partitions,
        reduce_fn=_concat_inputs_reduce_fn(),
        disallow_block_splitting=True,
        preserves_row_count=False,
        **kwargs,
    )


_EMPTY_TABLE = pa.table({"v": pa.array([], pa.int64())})


@pytest.mark.parametrize("should_emit_empty_partitions", [True, False])
def test_reduce_op_totals_converge_with_empty_partitions(
    ray_start_regular_shared_2_cpus, should_emit_empty_partitions
):
    """Empty partitions skip the reduce task, so the finished-task average must
    not be scaled over them."""
    op = _make_single_input_reduce_op(
        4, should_emit_empty_partitions=should_emit_empty_partitions
    )
    op.start(ExecutionOptions(), noop_counter())
    op.add_input(_ipc_shard_bundle(1, pa.table({"v": [1]})), 0)
    run_op_tasks_sync(op)
    # One reducer finished and nothing is known about the other three
    # partitions yet, so the estimate assumes one bundle and one row each.
    assert op.num_outputs_total() == 4
    assert op.num_output_rows_total() == 4

    for partition_id in (0, 2, 3):
        op.add_input(_ipc_shard_bundle(partition_id, _EMPTY_TABLE), 0)
    op.all_inputs_done()
    num_empty_bundles = 3 if should_emit_empty_partitions else 0
    assert op.num_outputs_total() == 1 + num_empty_bundles
    assert op.num_output_rows_total() == 1
    outputs = []
    while op.has_next():
        outputs.append(op.get_next())
    assert len(outputs) == 1 + num_empty_bundles
    assert op.metrics.num_tasks_submitted == op.metrics.num_tasks_finished == 1


@pytest.mark.parametrize("should_emit_empty_partitions", [True, False])
def test_reduce_op_totals_resolve_when_every_partition_is_empty(
    ray_start_regular_shared_2_cpus, should_emit_empty_partitions
):
    op = _make_single_input_reduce_op(
        2, should_emit_empty_partitions=should_emit_empty_partitions
    )
    tables = _drain_reduce_op(
        op,
        [
            (_ipc_shard_bundle(0, _EMPTY_TABLE), 0),
            (_ipc_shard_bundle(1, _EMPTY_TABLE), 0),
        ],
    )
    expected = 2 if should_emit_empty_partitions else 0
    assert len(tables) == expected
    assert op.num_outputs_total() == expected
    assert op.num_output_rows_total() == 0
    assert op.metrics.num_tasks_submitted == 0


def test_reduce_op_none_target_emits_blocks_as_is(ray_start_regular_shared_2_cpus):
    """With block splitting disallowed (target_max_block_size=None), the reduce
    task must emit reduce_fn's blocks as-is instead of coalescing them into a
    single block."""

    def _one_row_blocks_reduce(partition_id, tables_by_input):
        tables = [t for shards in tables_by_input for t in shards]
        combined = pa.concat_tables(tables)
        for i in range(combined.num_rows):
            yield combined.slice(i, 1)

    op = _make_multi_input_reduce_op(_one_row_blocks_reduce, num_inputs=2)
    feed = [
        (_ipc_shard_bundle(0, pa.table({"v": [1, 2]})), 0),
        (_ipc_shard_bundle(0, pa.table({"v": [3, 4]})), 1),
    ]
    tables = _drain_reduce_op(op, feed)
    assert [t.num_rows for t in tables] == [1, 1, 1, 1]
    assert sorted(v for t in tables for v in t.column("v").to_pylist()) == [1, 2, 3, 4]


def test_shuffle_ops_report_per_task_exec_stats(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
    use_disk,
):
    """Shuffle map and reduce tasks build their exec stats worker-side, where
    the task index isn't known; the operators are responsible for stamping it.
    Without the stamp (or with the old zero-width reduce spans), shuffle
    operators silently vanish from per-task stats consumers."""

    # Few partitions: the default (200) adds reduce tasks, not coverage.
    ds = (
        ray.data.range(1000, override_num_blocks=4)
        .groupby("id", num_partitions=4)
        .count()
        .materialize()
    )

    stats = (
        ds._current_executor.get_stats() if ds._current_executor else ds._raw_stats()
    )
    block_stats_by_op = {}

    def visit(s):
        for name, block_stats in s.metadata.items():
            block_stats_by_op.setdefault(name, []).extend(block_stats)
        for parent in s.parents:
            visit(parent)

    visit(stats)

    for phase in ("HashAggregateMap", "HashAggregateReduce"):
        blocks = [
            bs for name, bss in block_stats_by_op.items() if phase in name for bs in bss
        ]
        assert blocks, (phase, sorted(block_stats_by_op))
        for bs in blocks:
            assert bs.exec_stats is not None, phase
            assert bs.exec_stats.task_idx is not None, phase
        assert (
            sum(bs.exec_stats.end_time_s - bs.exec_stats.start_time_s for bs in blocks)
            > 0
        ), phase


# --- Adaptive map-side partial aggregation -----------------------


def _partial_agg_test_aggs():
    from ray.data.aggregate import (
        Count,
        Max,
        Mean,
        Min,
        MissingValuePercentage,
        Sum,
        ZeroPercentage,
    )

    return (
        Sum("v"),
        Sum("v", ignore_nulls=False, alias_name="sum_v_nulls"),
        Count(),
        Count("v", ignore_nulls=True, alias_name="count_v_valid"),
        Count("v", alias_name="count_v_all"),
        Mean("f"),
        Mean("f", ignore_nulls=False, alias_name="mean_f_nulls"),
        Min("v"),
        Max("f"),
        Max("b"),
        ZeroPercentage("v"),
        ZeroPercentage("v", ignore_nulls=False, alias_name="zero_v_all"),
        MissingValuePercentage("f"),
    )


def _partial_agg_test_table(num_rows: int, num_keys: int) -> pa.Table:
    rng = np.random.default_rng(42)
    v = rng.integers(-3, 4, num_rows).astype(np.int32)
    f = rng.normal(size=num_rows)
    f[::7] = np.nan
    return pa.table(
        {
            "k": pa.array(np.arange(num_rows) % num_keys),
            # int32 values exercise casting raw state to the int64 partial sums.
            "v": pa.array(v, mask=(np.arange(num_rows) % 11 == 0)),
            "f": pa.array(f, mask=(np.arange(num_rows) % 13 == 0)),
            "b": pa.array(v > 0),
            "unused": pa.array(np.zeros(num_rows)),
        }
    )


def _make_partial_agg_transformer(mode, sample_rows=100, threshold=0.8):
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggPolicy,
        _make_aggregating_transformer,
    )

    return _make_aggregating_transformer(
        ("k",),
        _partial_agg_test_aggs(),
        policy=PartialAggPolicy(
            mode=mode, sample_rows=sample_rows, unique_ratio_threshold=threshold
        ),
    )


def _is_partial(table: pa.Table) -> bool:
    return any(name.startswith("__agg") for name in table.schema.names)


def test_partial_agg_estimate_skips_high_cardinality():
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
    )

    table = _partial_agg_test_table(num_rows=1000, num_keys=1000)
    out = _make_partial_agg_transformer(PartialAggMode.ESTIMATE)(table)

    assert not _is_partial(out)
    # Pruned to keys + the columns the aggregations read.
    assert out.schema.names == ["k", "v", "f", "b"]
    assert out.num_rows == 1000


def test_partial_agg_estimate_keeps_low_cardinality():
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
    )

    table = _partial_agg_test_table(num_rows=1000, num_keys=10)
    out = _make_partial_agg_transformer(PartialAggMode.ESTIMATE)(table)

    assert _is_partial(out)
    assert out.num_rows == 10


def test_partial_agg_estimate_skips_sampling_small_blocks():
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
    )

    table = _partial_agg_test_table(num_rows=50, num_keys=50)
    out = _make_partial_agg_transformer(PartialAggMode.ESTIMATE, sample_rows=100)(table)

    assert _is_partial(out)


def test_partial_agg_estimate_samples_whole_block():
    """Unique keys up front, then a few repeated keys: the first rows alone
    look unique, but the block as a whole collapses well, so it aggregates."""
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
    )

    head = _partial_agg_test_table(num_rows=100, num_keys=100)
    tail = _partial_agg_test_table(num_rows=5000, num_keys=10)
    table = pa.concat_tables([head, tail])
    out = _make_partial_agg_transformer(PartialAggMode.ESTIMATE, sample_rows=100)(table)

    assert _is_partial(out)


@pytest.mark.parametrize(
    "rows_per_key,expected",
    [(1, 100_000), (2, 50_000), (5, 20_000), (20_000, 5)],
)
def test_estimate_distinct_keys(rows_per_key, expected):
    """A sample of a block with a few rows per key sees most keys once; the
    estimate should still recover the block's distinct count."""
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        _estimate_distinct_keys,
    )

    table = pa.table({"k": np.arange(100_000) // rows_per_key})
    estimate = _estimate_distinct_keys(table, ["k"], sample_rows=5_000)

    assert estimate == pytest.approx(expected, rel=0.1)


@pytest.mark.parametrize("heavy_keys", [1, 10, 100])
def test_estimate_distinct_keys_unique_plus_heavy_keys(heavy_keys):
    """90% unique keys plus 10% of rows over a few heavy keys (e.g. null):
    the heavy keys must not drag the estimate for the unique ones down. Each
    heavy key holds at least 200 rows, so it shows up several times in the
    sample."""
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        _estimate_distinct_keys,
    )

    num_rows = 200_000
    keys = np.arange(num_rows)
    heavy = np.random.default_rng(0).random(num_rows) < 0.1
    keys[heavy] = -1 - (np.arange(heavy.sum()) % heavy_keys)
    table = pa.table({"k": keys})
    expected = len(np.unique(keys))

    estimate = _estimate_distinct_keys(table, ["k"], sample_rows=10_000)

    assert estimate == pytest.approx(expected, rel=0.1)


def test_estimate_distinct_keys_key_named_count_all():
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        _estimate_distinct_keys,
    )

    table = pa.table({"count_all": pa.array([str(i) for i in range(1_000)])})

    estimate = _estimate_distinct_keys(table, ["count_all"], sample_rows=100)

    assert estimate == pytest.approx(1_000, rel=0.1)


@pytest.mark.parametrize("mode,expect_partial", [("always", True), ("never", False)])
def test_partial_agg_forced_modes(mode, expect_partial):
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
    )

    table = _partial_agg_test_table(num_rows=1000, num_keys=10)
    out = _make_partial_agg_transformer(PartialAggMode(mode))(table)

    assert _is_partial(out) == expect_partial


def test_partial_agg_never_skips_without_raw_to_partial():
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
    )
    from ray.data.aggregate import Sum

    original = Sum._arrow_agg_spec

    def _spec_without_raw_to_partial(self):
        return original(self)._replace(raw_to_partial=None)

    table = _partial_agg_test_table(num_rows=1000, num_keys=1000)
    with patch.object(Sum, "_arrow_agg_spec", _spec_without_raw_to_partial):
        out = _make_partial_agg_transformer(PartialAggMode.NEVER)(table)

    assert _is_partial(out)


def _reduce_shards_table(shards) -> pa.Table:
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        _make_aggregating_reduce_fn,
    )

    reduce_fn = _make_aggregating_reduce_fn(("k",), _partial_agg_test_aggs())
    (out,) = list(reduce_fn(0, [shards]))
    return out


def _reduce_shards(shards):
    out = _reduce_shards_table(shards)
    return out.to_pandas().sort_values("k").reset_index(drop=True)


@pytest.mark.parametrize(
    "layout",
    [
        ("never", "never", "never"),
        ("always", "never", "never"),
        ("never", "always", "never"),
        ("always", "always", "never"),
    ],
)
def test_partial_agg_reduce_merges_raw_and_partial_shards(layout):
    """Any mix of raw and pre-aggregated shards reduces to the same result as
    the classic all-partial plan."""
    import pandas as pd

    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
    )

    table = _partial_agg_test_table(num_rows=900, num_keys=40)
    chunks = [table.slice(i * 300, 300) for i in range(3)]

    def shards_for(modes):
        return [
            _make_partial_agg_transformer(PartialAggMode(mode))(chunk)
            for mode, chunk in zip(modes, chunks)
        ]

    expected = _reduce_shards(shards_for(("always", "always", "always")))
    actual = _reduce_shards(shards_for(layout))

    pd.testing.assert_frame_equal(actual, expected, check_exact=False)


def test_partial_agg_reduce_mixed_shards_dictionary_keys():
    """Raw and pre-aggregated shards with dictionary-encoded keys still
    concatenate and group together in the reducer."""
    import pandas as pd

    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
    )

    table = _partial_agg_test_table(num_rows=900, num_keys=40)
    keys = pc.cast(table["k"], pa.string()).combine_chunks().dictionary_encode()
    table = table.set_column(0, "k", keys)
    chunks = [table.slice(i * 300, 300) for i in range(3)]

    def reduce_layout(modes):
        shards = [
            _make_partial_agg_transformer(PartialAggMode(mode))(chunk)
            for mode, chunk in zip(modes, chunks)
        ]
        out = _reduce_shards_table(shards)
        assert pa.types.is_dictionary(out.schema.field("k").type)
        df = out.to_pandas()
        df["k"] = df["k"].astype(str)
        return df.sort_values("k").reset_index(drop=True)

    expected = reduce_layout(("always", "always", "always"))
    actual = reduce_layout(("always", "never", "never"))
    pd.testing.assert_frame_equal(actual, expected, check_exact=False)


def test_choose_partial_agg_policy(restore_data_context):
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
    )
    from ray.data._internal.planner.plan_all_to_all_op import (
        _choose_partial_agg_policy,
    )

    ctx = restore_data_context

    # Estimating is the default.
    assert ctx.partial_aggregation_mode == "estimate"
    ctx.adaptive_partial_aggregation_sample_rows = 123
    ctx.adaptive_partial_aggregation_unique_ratio_threshold = 0.5
    policy = _choose_partial_agg_policy(ctx)
    assert policy.mode == PartialAggMode.ESTIMATE
    assert policy.sample_rows == 123
    assert policy.unique_ratio_threshold == 0.5

    ctx.partial_aggregation_mode = "never"
    assert _choose_partial_agg_policy(ctx).mode == PartialAggMode.NEVER

    ctx.partial_aggregation_mode = "always"
    assert _choose_partial_agg_policy(ctx).mode == PartialAggMode.ALWAYS

    ctx.partial_aggregation_mode = "bogus"
    with pytest.raises(ValueError, match="partial_aggregation_mode"):
        _choose_partial_agg_policy(ctx)


@pytest.mark.parametrize(
    "field,value",
    [
        ("adaptive_partial_aggregation_sample_rows", 0),
        ("adaptive_partial_aggregation_sample_rows", -1),
        ("adaptive_partial_aggregation_sample_rows", 1.5),
        ("adaptive_partial_aggregation_sample_rows", True),
        ("adaptive_partial_aggregation_unique_ratio_threshold", -0.1),
        ("adaptive_partial_aggregation_unique_ratio_threshold", 1.5),
        ("adaptive_partial_aggregation_unique_ratio_threshold", "0.8"),
    ],
)
def test_choose_partial_agg_policy_rejects_invalid_settings(
    restore_data_context, field, value
):
    from ray.data._internal.planner.plan_all_to_all_op import (
        _choose_partial_agg_policy,
    )

    ctx = restore_data_context
    ctx.partial_aggregation_mode = "estimate"
    setattr(ctx, field, value)
    with pytest.raises(ValueError, match=field):
        _choose_partial_agg_policy(ctx)


# Every mode on the object-store transport. On disk, "estimate" alone: one map
# task skips and one aggregates, so raw and pre-aggregated shards with different
# schemas share partition files, a superset of the all-raw ("never") and
# all-partial ("always") layouts.
@pytest.mark.parametrize(
    "use_disk,mode",
    [
        pytest.param(False, "estimate", id="estimate-object_store"),
        pytest.param(False, "always", id="always-object_store"),
        pytest.param(False, "never", id="never-object_store"),
        pytest.param(True, "estimate", id="estimate-disk"),
    ],
)
def test_adaptive_partial_agg_e2e(
    ray_start_regular_shared_2_cpus, restore_data_context, use_disk, mode
):
    """One map task sees unique keys (skips), the other few keys (aggregates);
    the result matches pandas either way.

    The main pipeline uses only vectorized aggregations (Arrow aggs, Std,
    AbsMax, Quantile), so ``never`` and ``estimate`` really ship raw shards; on
    disk, ``estimate`` mixes raw and pre-aggregated shards in the same
    partition files. A Python aggregation would move the whole query to the
    Python engine, where these built-ins have no ``raw_to_partial`` and nothing
    is ever skipped, so the Python ``raw_to_partial`` path runs as its own
    aggregation in the ``estimate`` cases."""
    import pandas as pd

    from ray.data.aggregate import Count, Max, Min

    ctx = restore_data_context
    ctx.use_disk_based_hash_shuffle = use_disk
    ctx.shuffle_input_batch_bytes = 0  # one map task per input block
    ctx.partial_aggregation_mode = mode
    ctx.adaptive_partial_aggregation_sample_rows = 10

    # Defined here so workers unpickle it by value (the test module isn't
    # importable on them).
    class SumOfSquares(AggregateFnV2):
        def __init__(self, on: str):
            super().__init__(f"sum_sq({on})", lambda: 0, on=on, ignore_nulls=True)

        def aggregate_block(self, block):
            column = BlockAccessor.for_block(block).to_arrow()[self._target_col_name]
            return pc.sum(pc.multiply(column, column)).as_py()

        def combine(self, current_accumulator, new):
            return current_accumulator + new

        def raw_to_partial(self, block):
            column = block[self._target_col_name]
            return pc.multiply(column, column)

    high = pd.DataFrame({"k": np.arange(200), "v": (np.arange(200) % 7) - 3})
    low = pd.DataFrame({"k": np.arange(200) % 5, "v": (np.arange(200) % 3) - 1})
    actual = (
        ray.data.from_pandas([high, low])
        .groupby("k", num_partitions=4)
        .aggregate(
            Sum("v"),
            Count(),
            Mean("v"),
            Min("v"),
            Max("v"),
            Std("v"),
            AbsMax("v"),
            Quantile("v", q=0.25),
        )
        .to_pandas()
        .sort_values("k")
        .reset_index(drop=True)
    )

    grouped = pd.concat([high, low]).groupby("k")["v"]
    expected = pd.DataFrame(
        {
            "k": sorted(grouped.groups),
            "sum(v)": grouped.sum().values,
            "count()": grouped.count().values,
            "mean(v)": grouped.mean().values,
            "min(v)": grouped.min().values,
            "max(v)": grouped.max().values,
            "std(v)": grouped.std().values,
            "abs_max(v)": grouped.apply(lambda s: s.abs().max()).values,
            "quantile(v)": grouped.quantile(0.25).values,
        }
    )
    pd.testing.assert_frame_equal(
        actual, expected, check_exact=False, check_dtype=False
    )

    if mode == "estimate":
        # Python engine: SumOfSquares alone keeps ``raw_to_partial`` available,
        # so the high-cardinality map task ships raw rows on this path too.
        actual_sq = (
            ray.data.from_pandas([high, low])
            .groupby("k", num_partitions=4)
            .aggregate(SumOfSquares("v"))
            .to_pandas()
            .sort_values("k")
            .reset_index(drop=True)
        )
        expected_sq = pd.DataFrame(
            {
                "k": sorted(grouped.groups),
                "sum_sq(v)": grouped.apply(lambda s: (s * s).sum()).values,
            }
        )
        pd.testing.assert_frame_equal(
            actual_sq, expected_sq, check_exact=False, check_dtype=False
        )


# --- Aggregations vectorized with list / value-count / Std state -------------


def _vectorized_vs_python_table(kind: str, seed: int, num_keys: int) -> pa.Table:
    rng = np.random.default_rng(seed)
    n = 300
    null = rng.random(n) < 0.1
    if kind == "float":
        values = pa.array(rng.normal(size=n) * 100 + 1e6, mask=null)
    elif kind == "int32":
        values = pa.array(rng.integers(-5, 6, n).astype(np.int32), mask=null)
    elif kind == "bool":
        values = pa.array(rng.random(n) < 0.3, mask=null)
    elif kind == "string":
        values = pa.array([f"s{x}" for x in rng.integers(0, 6, n)], mask=null)
    else:
        assert kind == "dictionary"
        values = pa.array([f"s{x}" for x in rng.integers(0, 6, n)]).dictionary_encode()
    keys = pa.array(rng.integers(0, num_keys, n), mask=rng.random(n) < 0.05)
    return pa.table({"k": keys, "v": values})


def _aggregate_shards(aggs, tables, modes):
    """Map each table with the given partial-agg mode, then reduce them all;
    ``modes=None`` runs the Python engine instead."""
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
        PartialAggPolicy,
        _fallback_aggregating_reduce_fn,
        _fallback_aggregating_transformer,
        _make_aggregating_reduce_fn,
        _make_aggregating_transformer,
    )

    if modes is None:
        transform = _fallback_aggregating_transformer(("k",), aggs)
        reduce_fn = _fallback_aggregating_reduce_fn(("k",), aggs)
        shards = [transform(t) for t in tables]
    else:
        reduce_fn = _make_aggregating_reduce_fn(("k",), aggs)
        shards = [
            _make_aggregating_transformer(
                ("k",), aggs, policy=PartialAggPolicy(mode=PartialAggMode(mode))
            )(t)
            for t, mode in zip(tables, modes)
        ]
    return pa.concat_tables(list(reduce_fn(0, [shards])))


def _comparable(value, sort_lists: bool):
    if isinstance(value, float):
        return None if np.isnan(value) else pytest.approx(value, rel=1e-9)
    if isinstance(value, dict):  # ValueCounter: order of values is unspecified
        return sorted(zip(map(repr, value["values"]), value["counts"]))
    if isinstance(value, list) and sort_lists:  # AsList: order is unspecified
        return sorted(map(repr, value))
    return value


def _rows_by_key(table: pa.Table, sort_lists: bool = False) -> dict:
    return {
        repr(row.pop("k")): {
            name: _comparable(value, sort_lists) for name, value in row.items()
        }
        for row in table.to_pylist()
    }


_VECTORIZED_CASES = {
    "float": lambda ignore_nulls: (
        Std("v", ignore_nulls=ignore_nulls),
        Std("v", ddof=0, ignore_nulls=ignore_nulls, alias_name="std0"),
        AbsMax("v", ignore_nulls=ignore_nulls),
        Quantile("v", q=0.3, ignore_nulls=ignore_nulls),
        Mean("v", ignore_nulls=ignore_nulls),
    ),
    "int32": lambda ignore_nulls: (
        Std("v", ignore_nulls=ignore_nulls),
        AbsMax("v", ignore_nulls=ignore_nulls),
        Quantile("v", q=0.75, ignore_nulls=ignore_nulls),
        TopKUnique("v", k=3, ignore_nulls=ignore_nulls),
        ValueCounter("v"),
        Sum("v", ignore_nulls=ignore_nulls),
    ),
    "bool": lambda ignore_nulls: (Std("v", ddof=0, ignore_nulls=ignore_nulls),),
    "string": lambda ignore_nulls: (
        TopKUnique("v", k=2, ignore_nulls=ignore_nulls),
        ValueCounter("v"),
    ),
    "dictionary": lambda ignore_nulls: (
        TopKUnique("v", k=2, ignore_nulls=ignore_nulls),
        ValueCounter("v"),
    ),
}


@pytest.mark.parametrize("kind", list(_VECTORIZED_CASES))
@pytest.mark.parametrize("ignore_nulls", [True, False])
@pytest.mark.parametrize("num_keys", [3, 300])
@pytest.mark.parametrize(
    "modes",
    [("always",) * 3, ("never",) * 3, ("always", "never", "never")],
)
def test_vectorized_aggs_match_python_engine(kind, ignore_nulls, num_keys, modes):
    """Std, AbsMax, Quantile, TopKUnique and ValueCounter give the Python
    engine's results for any mix of pre-aggregated and raw shards."""
    tables = [_vectorized_vs_python_table(kind, seed, num_keys) for seed in range(3)]
    aggs = _VECTORIZED_CASES[kind](ignore_nulls)
    expected = _rows_by_key(_aggregate_shards(aggs, tables, modes=None))
    assert _rows_by_key(_aggregate_shards(aggs, tables, modes)) == expected


@pytest.mark.parametrize("kind", ["int32", "string"])
@pytest.mark.parametrize("ignore_nulls", [True, False])
@pytest.mark.parametrize(
    "modes",
    [("always",) * 3, ("never",) * 3, ("always", "never", "never")],
)
def test_vectorized_as_list_matches_python_engine(kind, ignore_nulls, modes):
    tables = [_vectorized_vs_python_table(kind, seed, 20) for seed in range(3)]
    aggs = (AsList("v", ignore_nulls=ignore_nulls),)
    expected = _rows_by_key(_aggregate_shards(aggs, tables, None), sort_lists=True)
    actual = _rows_by_key(_aggregate_shards(aggs, tables, modes), sort_lists=True)
    assert actual == expected


def test_vectorized_aggs_nan_semantics():
    """NaN is a value: it makes Std NaN, as with Mean; Quantile skips it;
    TopKUnique counts it as null; ValueCounter counts it on its own. AbsMax
    skips it unless a group is all NaN, as with Max."""
    from ray.data.aggregate import Max

    nan = float("nan")
    table = pa.table({"k": [0, 0, 0, 0, 1], "v": [1.0, nan, -3.0, None, nan]})
    aggs = (
        AbsMax("v"),
        Max("v"),
        Std("v"),
        Mean("v"),
        Quantile("v"),
        TopKUnique("v", k=3),
        ValueCounter("v"),
    )
    for modes in [("always",), ("never",)]:
        row, all_nan = sorted(
            _aggregate_shards(aggs, [table], modes).to_pylist(), key=lambda r: r["k"]
        )
        assert row["abs_max(v)"] == 3.0 and row["max(v)"] == 1.0
        assert np.isnan(all_nan["abs_max(v)"]) and np.isnan(all_nan["max(v)"])
        assert np.isnan(row["std(v)"]) and np.isnan(row["mean(v)"])
        assert row["quantile(v)"] == -1.0
        assert row["topk_unique(v)"] == [None, -3.0, 1.0]
        counts = row["value_counter(v)"]
        assert sorted(zip(map(repr, counts["values"]), counts["counts"])) == [
            ("-3.0", 1),
            ("1.0", 1),
            ("None", 1),
            ("nan", 1),
        ]


def test_vectorized_std_is_numerically_stable():
    """Chan's merge keeps precision when the mean dwarfs the spread, where
    sum / sum-of-squares would cancel catastrophically."""
    rng = np.random.default_rng(0)
    values = 1e9 + rng.normal(size=3000)
    tables = [
        pa.table({"k": np.zeros(1000, dtype=np.int64), "v": values[i::3]})
        for i in range(3)
    ]
    for modes in [("always",) * 3, ("always", "never", "never")]:
        (row,) = _aggregate_shards((Std("v"),), tables, modes).to_pylist()
        assert row["std(v)"] == pytest.approx(np.std(values, ddof=1), rel=1e-6)


@pytest.mark.parametrize("mode", ["always", "estimate", "never"])
def test_unsupported_value_types_use_python_engine(mode):
    """Arrow can't group by list values, so a map task pre-aggregates a list
    column for TopKUnique on the Python engine (one row per key, tagged), in
    every mode, and the reducer merges on the Python engine."""
    table = pa.table({"k": [0, 0, 0, 1], "v": [[1, 2], [1, 2], [3], [4]]})
    aggs = (TopKUnique("v", k=1),)
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        _PYTHON_PARTIALS_MARKER,
        PartialAggMode,
        PartialAggPolicy,
        _make_aggregating_transformer,
    )

    shard = _make_aggregating_transformer(
        ("k",), aggs, policy=PartialAggPolicy(mode=PartialAggMode(mode))
    )(table)
    assert _PYTHON_PARTIALS_MARKER in shard.column_names
    assert shard.num_rows == 2  # one partial row per key, not the raw rows
    expected = _aggregate_shards(aggs, [table], modes=None).to_pylist()
    assert _aggregate_shards(aggs, [table], ("always",)).to_pylist() == expected
    assert sorted(expected, key=lambda r: r["k"]) == [
        {"k": 0, "topk_unique(v)": [[1, 2]]},
        {"k": 1, "topk_unique(v)": [[4]]},
    ]


@pytest.mark.parametrize("mode", ["always", "estimate", "never"])
@pytest.mark.parametrize("agg_cls", [AbsMax, Quantile, Std])
def test_decimal_pre_aggregates_on_python_engine(mode, agg_cls):
    """Decimal isn't supported by these specs. Map tasks pre-aggregate it on
    the Python engine, as master did, rather than shipping every row."""
    import decimal

    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
        PartialAggPolicy,
        _make_aggregating_transformer,
    )

    values = [decimal.Decimal(i) / 4 for i in range(-20, 20)]
    tables = [
        pa.table(
            {
                "k": pa.array([i % 3 for i in range(40)]),
                "v": pa.array(values, type=pa.decimal128(10, 2)),
            }
        )
        for _ in range(2)
    ]
    agg = agg_cls("v")
    shard = _make_aggregating_transformer(
        ("k",), (agg,), policy=PartialAggPolicy(mode=PartialAggMode(mode))
    )(tables[0])
    assert shard.num_rows == 3
    if agg_cls is Std:
        # Python's Std can't combine float and Decimal accumulators (as on
        # master).
        with pytest.raises(TypeError):
            _aggregate_shards((agg,), tables, (mode, mode))
        return
    expected = _rows_by_key(_aggregate_shards((agg,), tables, modes=None))
    assert _rows_by_key(_aggregate_shards((agg,), tables, (mode, mode))) == expected


def test_supported_and_unsupported_blocks_of_one_column():
    """Vectorized partials (int64 blocks) can't be turned into Python-engine
    accumulators to merge with decimal blocks' partials: a clear error."""
    import decimal

    ints = pa.table({"k": [0, 1], "v": [1, -5]})
    decimals = pa.table(
        {"k": [0, 1], "v": pa.array([decimal.Decimal("2.5")] * 2, pa.decimal128(5, 1))}
    )
    with pytest.raises(ValueError, match="different types"):
        _aggregate_shards((AbsMax("v"),), [ints, decimals], ("always", "always"))


@pytest.mark.parametrize("modes", [("always", "always"), ("never", "always")])
def test_all_null_block_with_unsupported_type(modes):
    """An all-null block has Arrow type null, which says nothing about the
    column's real type; another block's list values need the Python engine,
    so the null block must not be pre-aggregated either."""
    tables = [
        pa.table({"k": [0, 1], "v": pa.nulls(2)}),
        pa.table({"k": [0, 0], "v": [[1, 2], [1, 2]]}),
    ]
    aggs = (TopKUnique("v", k=1),)
    expected = _aggregate_shards(aggs, tables, modes=None).to_pylist()
    got = _aggregate_shards(aggs, tables, modes).to_pylist()
    assert sorted(got, key=lambda r: r["k"]) == sorted(expected, key=lambda r: r["k"])


@pytest.mark.parametrize(
    "modes",
    [
        ("always", "always"),
        ("never", "always"),
        ("always", "never"),
        ("never", "never"),
    ],
)
@pytest.mark.parametrize(
    "second,expected",
    [
        (
            {"k": [0, 0], "v": [-3, 2]},
            {
                0: (3, 3.5355339059327378, -0.5, [-3, 2, None], [-3, 2]),
                1: (None, None, None, [None], [None]),
            },
        ),
        (
            {"k": [0], "v": pa.nulls(1)},
            {
                0: (None, None, None, [None, None], [None]),
                1: (None, None, None, [None], [None]),
            },
        ),
    ],
    ids=["with_numeric_block", "all_null"],
)
def test_null_typed_block(modes, second, expected):
    """A block whose aggregated column is all null has Arrow type null. Each
    aggregation must handle it alone and next to numeric shards."""
    tables = [pa.table({"k": [0, 1], "v": pa.nulls(2)}), pa.table(second)]
    aggs = (
        AbsMax("v"),
        Std("v"),
        Quantile("v"),
        AsList("v"),
        TopKUnique("v", k=2),
    )
    rows = _aggregate_shards(aggs, tables, modes).to_pylist()
    got = {
        r["k"]: (
            r["abs_max(v)"],
            r["std(v)"],
            r["quantile(v)"],
            sorted(r["list(v)"], key=lambda x: (x is None, x)),
            r["topk_unique(v)"],
        )
        for r in rows
    }
    assert got == expected


@pytest.mark.parametrize(
    "num_groups", [1, 7, 2048, 2049, 70_000, 5_000_000], ids=lambda g: f"{g}_groups"
)
def test_group_order_is_a_stable_sort(num_groups):
    from ray.data._internal.arrow_aggregation import _group_order

    ids = np.random.default_rng(0).integers(0, num_groups, 200_000)
    assert np.array_equal(_group_order(ids, num_groups), np.argsort(ids, kind="stable"))


def _quantile_by_sorting(values, groups, num_groups, q):
    """Per group, linear-interpolation quantile of its values, by sorting."""
    out = np.full(num_groups, np.nan)
    for g in range(num_groups):
        xs = np.sort(values[groups == g])
        if len(xs):
            pos = q * (len(xs) - 1)
            lo, hi = xs[int(np.floor(pos))], xs[int(np.ceil(pos))]
            t = pos - np.floor(pos)
            out[g] = lo if lo == hi else (1 - t) * lo + t * hi
    return out


@pytest.mark.parametrize("q", [0.0, 0.3, 0.5, 1.0])
@pytest.mark.parametrize(
    "sizes",
    [
        [5000],  # one large group: np.partition
        [3, 1, 0, 2],  # small groups only: one (group, value) sort
        [1023, 1024, 1025, 1],  # either side of the partition threshold
        [20_000] + [2] * 500,  # skewed: one huge group and many tiny ones
    ],
    ids=["one_large", "small", "threshold", "skewed"],
)
def test_quantile_finalize_matches_sorting(sizes, q):
    from ray.data._internal.arrow_aggregation import quantile_spec

    rng = np.random.default_rng(0)
    groups = np.repeat(np.arange(len(sizes)), sizes)
    rng.shuffle(groups)
    values = rng.integers(0, 50, len(groups)).astype(float)  # with duplicates
    order = np.argsort(groups, kind="stable")
    offsets = np.concatenate([[0], np.cumsum(sizes)]).astype(np.int32)
    merged = pa.table(
        {
            "values": pa.ListArray.from_arrays(offsets, values[order]),
            "nulls": np.zeros(len(sizes), dtype=np.int64),
        }
    )
    got = quantile_spec(q, ignore_nulls=True).finalize(merged, ("values", "nulls"))
    expected = _quantile_by_sorting(values, groups, len(sizes), q)
    got = np.array([np.nan if x is None else x for x in got.to_pylist()])
    np.testing.assert_allclose(got, expected, equal_nan=True)


def test_quantile_with_infinities():
    """Infinities interpolate as in pc.quantile: equal neighbors give
    themselves, (-inf, finite) gives -inf, and (-inf, inf) is undefined."""
    inf = float("inf")
    table = pa.table(
        {
            "k": [0, 0, 0, 1, 2, 2, 3, 3],
            "v": [-inf, -inf, 1.0, inf, -inf, inf, -inf, 1.0],
        }
    )
    rows = _aggregate_shards((Quantile("v", q=0.3),), [table], ("always",))
    got = {r["k"]: r["quantile(v)"] for r in rows.to_pylist()}
    assert got[0] == -inf and got[1] == inf and np.isnan(got[2]) and got[3] == -inf


@pytest.mark.parametrize("modes", [("always", "never"), ("never", "never")])
def test_large_list_state(modes):
    """List state past int32 offsets is a LargeList; raw rows' state must not
    be cast down to a regular list when merged with it."""
    import ray.data._internal.arrow_aggregation as arrow_aggregation

    def _large_offsets(lengths):
        offsets = np.zeros(len(lengths) + 1, dtype=np.int64)
        np.cumsum(lengths, out=offsets[1:])
        return pa.array(offsets), pa.LargeListArray

    tables = [_vectorized_vs_python_table("int32", seed, 5) for seed in range(2)]
    aggs = (AsList("v"), Quantile("v"), TopKUnique("v", k=2), ValueCounter("v"))
    expected = _rows_by_key(_aggregate_shards(aggs, tables, modes), sort_lists=True)
    with patch.object(arrow_aggregation, "_list_offsets", _large_offsets):
        large = _aggregate_shards(aggs, tables, modes)
    assert pa.types.is_large_list(large.schema.field("list(v)").type)
    assert _rows_by_key(large, sort_lists=True) == expected


class _SumOfSquares(AggregateFnV2):
    """A Python-engine aggregation."""

    def __init__(self, on: str):
        super().__init__(f"sum_sq({on})", lambda: 0, on=on, ignore_nulls=True)

    def aggregate_block(self, block):
        column = BlockAccessor.for_block(block).to_arrow()[self._target_col_name]
        return pc.sum(pc.multiply(column, column)).as_py()

    def combine(self, current_accumulator, new):
        return current_accumulator + new


class _SumOfSquaresWithRawToPartial(_SumOfSquares):
    def raw_to_partial(self, block):
        column = block[self._target_col_name]
        return pc.multiply(column, column)


@pytest.mark.parametrize(
    "modes",
    [("never",) * 3, ("always", "never", "never"), ("always",) * 3],
)
def test_python_raw_to_partial_hook(modes):
    """A Python-engine aggregation implementing ``raw_to_partial`` lets map
    tasks skip partial aggregation, with the same result."""
    rng = np.random.default_rng(0)
    tables = [
        pa.table({"k": rng.integers(0, 50, 200), "v": rng.integers(-5, 5, 200)})
        for _ in range(3)
    ]
    expected = _rows_by_key(
        _aggregate_shards((_SumOfSquares("v"),), tables, ("always",) * 3)
    )
    result = _aggregate_shards((_SumOfSquaresWithRawToPartial("v"),), tables, modes)
    assert "__ray_raw_rows" not in result.column_names
    assert _rows_by_key(result) == expected


def test_python_engine_without_raw_to_partial_always_pre_aggregates():
    from ray.data._internal.execution.operators.hash_aggregate_v2 import (
        PartialAggMode,
        PartialAggPolicy,
        _make_aggregating_transformer,
    )

    table = pa.table({"k": np.arange(100), "v": np.arange(100)})
    shard = _make_aggregating_transformer(
        ("k",),
        (_SumOfSquares("v"),),
        policy=PartialAggPolicy(mode=PartialAggMode.NEVER),
    )(table)
    assert shard.column_names == ["k", "sum_sq(v)"]


@pytest.mark.parametrize(
    "modes",
    [None, ("always", "always"), ("never", "never"), ("always", "never")],
)
def test_std_keeps_precision_with_large_offset(modes):
    """[1e16, 1e16 + 2] has std 1, but its mean, 1e16 + 1, isn't a double,
    so a mean-first computation gives 1.414. Both values in one block, or one
    per block (pre-aggregated or raw), give 1."""
    tables = [pa.table({"k": [0], "v": [1e16]}), pa.table({"k": [0], "v": [1e16 + 2]})]
    if modes is not None:
        single = _aggregate_shards(
            (Std("v", ddof=0),), [pa.concat_tables(tables)], modes[:1]
        )
        assert single.to_pylist() == [{"k": 0, "std(v)": 1.0}]
    rows = _aggregate_shards((Std("v", ddof=0),), tables, modes)
    assert rows.to_pylist() == [{"k": 0, "std(v)": 1.0}]


def test_quantile_of_large_integers_matches_python_engine():
    """Integers past 2^53 round to doubles, as in pc.quantile."""
    table = pa.table({"k": [0, 0], "v": pa.array([10**18, 10**18 + 1], pa.int64())})
    aggs = (Quantile("v", q=0.5),)
    assert (
        _aggregate_shards(aggs, [table], ("always",)).to_pylist()
        == _aggregate_shards(aggs, [table], None).to_pylist()
    )


@pytest.mark.parametrize("q", [-0.5, 1.5, float("nan")])
def test_quantile_rejects_q_outside_zero_one(q):
    table = pa.table({"k": [0, 0, 0], "v": [1, 2, 3]})
    with pytest.raises(ValueError, match="between 0 and 1"):
        _aggregate_shards((Quantile("v", q=q),), [table], ("always",))


@pytest.mark.parametrize("dtype", [pa.int8(), pa.int16(), pa.int32()])
def test_absmax_of_narrow_int_min_widens_to_int64(dtype):
    """abs(-128) doesn't fit in int8: narrow signed ints give int64, as the
    Python engine does, and output_field says so."""
    low = -(2 ** (dtype.bit_width - 1))
    table = pa.table({"k": [0, 0], "v": pa.array([low, 1], dtype)})
    rows = _aggregate_shards((AbsMax("v"),), [table], ("always",))
    assert rows.to_pylist() == [{"k": 0, "abs_max(v)": -low}]
    assert rows.schema.field("abs_max(v)").type == pa.int64()
    assert AbsMax("v").output_field(table.schema).type == pa.int64()


@pytest.mark.parametrize(
    "agg, expected",
    [(TopKUnique("v", k=2), [2.0, 1.0]), (AbsMax("v"), 3.0)],
)
def test_float16_blocks_merge_with_float32_blocks(agg, expected):
    """float16 is widened to float32 (Arrow can't hash, sort or abs it), so
    float16 and float32 blocks of one column merge."""
    tables = [
        pa.table({"k": [0, 0, 0], "v": np.array([1, 1, 2], dtype=np.float16)}),
        pa.table({"k": [0, 0, 0], "v": np.array([2, 2, -3], dtype=np.float32)}),
    ]
    rows = _aggregate_shards((agg,), tables, ("always", "always"))
    assert rows.column(agg.name).to_pylist() == [expected]


class _Dot(AggregateFnV2):
    """Reads two columns, so it has no single target column (``on=None``)."""

    def __init__(self):
        super().__init__("dot", lambda key: 0, on=None, ignore_nulls=True)

    def aggregate_block(self, block):
        table = BlockAccessor.for_block(block).to_arrow()
        return pc.sum(pc.multiply(table["v"], table["w"])).as_py() or 0

    def combine(self, current_accumulator, new):
        return current_accumulator + new

    def raw_to_partial(self, block):
        return pc.multiply(block["v"], block["w"])


class _CountAndValues(AggregateFnV2):
    """Accumulator ``(count, [values])``: a tuple mixing an int and a list."""

    def __init__(self):
        super().__init__(
            "count_and_values", lambda key: (0, []), on="v", ignore_nulls=True
        )

    def aggregate_block(self, block):
        values = BlockAccessor.for_block(block).to_arrow()["v"].to_pylist()
        return (len(values), values)

    def combine(self, current_accumulator, new):
        return (
            current_accumulator[0] + new[0],
            list(current_accumulator[1]) + list(new[1]),
        )

    def finalize(self, accumulator):
        return f"{accumulator[0]}: {sorted(accumulator[1])}"

    def raw_to_partial(self, block):
        return [(1, [v]) for v in block["v"].to_pylist()]


@pytest.mark.parametrize("agg_cls", [_Dot, _CountAndValues])
@pytest.mark.parametrize(
    "modes", [("never", "never"), ("always", "never"), ("never", "always")]
)
def test_python_raw_rows_match_pre_aggregation(agg_cls, modes):
    """Raw rows keep every column an aggregation without a target column
    reads, and their accumulators merge with pre-aggregated ones."""
    tables = [
        pa.table({"k": [0, 1], "v": [1, 2], "w": [3, 4]}),
        pa.table({"k": [0, 1], "v": [5, 6], "w": [7, 8]}),
    ]
    expected = _aggregate_shards((agg_cls(),), tables, ("always", "always"))
    result = _aggregate_shards((agg_cls(),), tables, modes)
    assert _rows_by_key(result) == _rows_by_key(expected)


@pytest.mark.parametrize(
    "key",
    ["__ray_row", "__ray_python_partials", "__ray_raw_rows"],
)
def test_group_key_named_like_an_internal_column(key):
    """Internal columns pick names no key or target column uses."""
    import decimal

    ints = pa.table({key: [0, 0, 1], "v": [1, -5, 2]})
    decimals = pa.table(
        {key: [0, 1], "v": pa.array([decimal.Decimal("2.5")] * 2, pa.decimal128(5, 1))}
    )

    def run(aggs, tables, modes):
        from ray.data._internal.execution.operators.hash_aggregate_v2 import (
            PartialAggMode,
            PartialAggPolicy,
            _make_aggregating_reduce_fn,
            _make_aggregating_transformer,
        )

        shards = [
            _make_aggregating_transformer(
                (key,), aggs, policy=PartialAggPolicy(mode=PartialAggMode(mode))
            )(t)
            for t, mode in zip(tables, modes)
        ]
        reduce_fn = _make_aggregating_reduce_fn((key,), aggs)
        rows = pa.concat_tables(list(reduce_fn(0, [shards]))).to_pylist()
        return sorted(rows, key=lambda r: r[key])

    assert run((AsList("v"),), [ints], ("always",)) == [
        {key: 0, "list(v)": [1, -5]},
        {key: 1, "list(v)": [2]},
    ]
    # Vectorized partials and raw rows aren't mistaken for Python partials.
    assert run((AbsMax("v"),), [ints, ints], ("always", "never")) == [
        {key: 0, "abs_max(v)": 5},
        {key: 1, "abs_max(v)": 2},
    ]
    assert run((AbsMax("v"),), [decimals, decimals], ("always", "never")) == [
        {key: 0, "abs_max(v)": decimal.Decimal("2.5")},
        {key: 1, "abs_max(v)": decimal.Decimal("2.5")},
    ]
    custom = run(
        (_SumOfSquaresWithRawToPartial("v"),), [ints, ints], ("never", "always")
    )
    assert custom == [{key: 0, "sum_sq(v)": 52}, {key: 1, "sum_sq(v)": 8}]


def test_projection_pushdown_keeps_columns_for_aggregation_without_target():
    """A custom aggregation with ``on=None`` may read any column, so the
    optimizer mustn't prune the Aggregate's input to the keys."""
    from ray.data._internal.logical.operators import Aggregate
    from ray.data._internal.logical.operators.input_data_operator import InputData
    from ray.data.aggregate import Count

    source = InputData(input_data=[])
    custom = Aggregate(key="k", aggs=[_Dot()], input_dependencies=[source])
    assert custom.required_input_columns(None) is None
    # Count reads no column: still pruned to the key.
    count = Aggregate(key="k", aggs=[Count()], input_dependencies=[source])
    assert count.required_input_columns(None) == [{"k"}]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
