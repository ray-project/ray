import os
import random
from typing import List
from unittest import mock

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.execution.interfaces import (
    BlockEntry,
    ExecutionOptions,
    RefBundle,
)
from ray.data._internal.execution.operators.base_physical_operator import (
    AllToAllOperator,
)
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.operators.shuffle_operators import (
    disk_shuffle_tasks,
)
from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_reduce_operator import (  # noqa: E501
    DiskHashShuffleReduceOp,
    DiskHashShuffleRegroupOp,
    DiskRangeShuffleRegroupOp,
)
from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_runtime import (  # noqa: E501
    _decode_records,
    _KeyRange,
    _partition_input,
    _read_run_index,
    disk_shuffle_dirs,
    handle_to_block,
)
from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_tasks import (  # noqa: E501
    DiskSortRunWriteFn,
    _write_disk_sort_run,
)
from ray.data._internal.execution.operators.shuffle_operators.shuffle_map_operator import (  # noqa: E501
    ShuffleMapOp,
    make_partition_sentinel,
)
from ray.data._internal.execution.operators.shuffle_operators.shuffle_reduce_operator import (  # noqa: E501
    ShuffleReduceOp,
)
from ray.data._internal.execution.operators.shuffle_operators.sort_sampling_operator import (  # noqa: E501
    SORT_SAMPLE_ROWS_PER_BLOCK,
    SortSamplingOp,
)
from ray.data._internal.execution.operators.shuffle_operators.sort_shuffle_map_operator import (  # noqa: E501
    SortShuffleMapOp,
)
from ray.data._internal.execution.operators.sort_shuffle import (
    make_sort_reduce_fn,
    merge_sorted_runs,
    plan_range_partitions,
)
from ray.data._internal.execution.util import make_ref_bundles
from ray.data._internal.logical.optimizers import get_execution_plan
from ray.data._internal.planner.exchange.sort_task_spec import SortKey, SortTaskSpec
from ray.data._internal.planner.plan_all_to_all_op import (
    plan_disk_hash_shuffle_map,
    plan_disk_hash_shuffle_reduce,
)
from ray.data.block import BlockAccessor, BlockMetadata
from ray.data.context import DataContext, ShuffleStrategy
from ray.data.tests.conftest import *  # noqa: F401, F403
from ray.data.tests.conftest import noop_counter
from ray.data.tests.util import run_op_tasks_sync
from ray.tests.conftest import *  # noqa: F401, F403


def test_get_boundaries_from_samples():
    samples = [
        pa.table({"id": [0, 2, 4, 6, 8]}),
        pa.table({"id": [1, 3, 5, 7, 9]}),
    ]

    boundaries = SortTaskSpec.get_boundaries_from_samples(
        samples, SortKey("id"), num_reducers=2
    )

    assert boundaries == [(4,)]


def test_get_boundaries_from_empty_samples():
    boundaries = SortTaskSpec.get_boundaries_from_samples(
        [pa.table({"id": pa.array([], type=pa.int64())})],
        SortKey("id"),
        num_reducers=3,
    )

    assert boundaries == [None, None]


def test_sort_sampling_starts_with_upstream_and_forwards_original_inputs(
    ray_start_regular_shared_2_cpus,
):
    ctx = DataContext.get_current()
    bundles = make_ref_bundles([[9, 8], [1, 2], [6, 5]])
    op = SortSamplingOp(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        sort_key=SortKey("id"),
    )
    op.start(ExecutionOptions(), noop_counter())

    assert not op.supports_fusion()
    # Opted out of resource allocation while sampling (see the method's comment).
    assert op.throttling_disabled()
    op.add_input(bundles[0], 0)
    assert len(op.get_active_tasks()) == 1
    assert op.boundaries is None
    assert not op.has_next()

    run_op_tasks_sync(op, only_existing=True)
    assert not op.get_active_tasks()
    assert op.boundaries is None

    op.add_input(bundles[1], 0)
    op.add_input(bundles[2], 0)
    assert len(op.get_active_tasks()) == 2
    assert op.internal_input_queue_num_blocks() == 3
    assert op.internal_input_queue_num_bytes() == sum(
        bundle.size_bytes() for bundle in bundles
    )
    assert op.metrics.obj_store_mem_internal_inqueue == sum(
        bundle.size_bytes() for bundle in bundles
    )
    op.all_inputs_done()
    assert not op.has_next()
    run_op_tasks_sync(op)

    assert op.boundaries is not None
    assert not op.throttling_disabled()
    assert len(op.boundaries) == 1
    assert op.internal_input_queue_num_blocks() == 0
    assert op.internal_input_queue_num_bytes() == 0
    assert op.metrics.obj_store_mem_internal_inqueue == 0
    assert op.internal_output_queue_num_blocks() == 3

    output_bundles = []
    while op.has_next():
        output_bundles.append(op.get_next())

    assert [bundle.block_refs for bundle in output_bundles] == [
        bundle.block_refs for bundle in bundles
    ]
    assert op.has_completed()
    for bundle in output_bundles:
        bundle.destroy_if_owned()


@pytest.mark.parametrize(
    "num_partitions, estimated_num_input_blocks, expected_rows",
    [
        (2, None, SORT_SAMPLE_ROWS_PER_BLOCK),
        (5, 1, 5 * SortTaskSpec.SORT_SAMPLE_POINTS_PER_PARTITION),
        (4, 8, 4 * SortTaskSpec.SORT_SAMPLE_POINTS_PER_PARTITION // 8),
    ],
)
def test_sort_sampling_rows_per_block(
    ray_start_regular_shared_2_cpus,
    num_partitions,
    estimated_num_input_blocks,
    expected_rows,
):
    ctx = DataContext.get_current()
    bundle = make_ref_bundles([list(range(100))])[0]
    op = SortSamplingOp(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=num_partitions,
        sort_key=SortKey("id"),
        estimated_num_input_blocks=estimated_num_input_blocks,
    )
    op.start(ExecutionOptions(), noop_counter())

    op.add_input(bundle, 0)
    run_op_tasks_sync(op, only_existing=True)
    assert len(op._sample_results) == 1
    assert BlockAccessor.for_block(op._sample_results[0]).num_rows() == expected_rows

    op.all_inputs_done()
    run_op_tasks_sync(op)
    assert op.boundaries is not None
    while op.has_next():
        op.get_next().destroy_if_owned()
    assert op.has_completed()


def test_sort_sampling_samples_more_than_twenty_blocks(
    ray_start_regular_shared_2_cpus,
):
    ctx = DataContext.get_current()
    bundles = make_ref_bundles([[i] for i in range(21)])
    op = SortSamplingOp(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        sort_key=SortKey("id"),
    )
    op.start(ExecutionOptions(), noop_counter())

    for bundle in bundles:
        op.add_input(bundle, 0)

    # Submission is capped at the available parallelism; the rest wait in-op.
    assert op._max_sample_tasks_in_flight is not None
    assert len(op.get_active_tasks()) == op._max_sample_tasks_in_flight
    assert op._next_sample_task_idx == op._max_sample_tasks_in_flight
    assert op.progress_str() == f"sample: 0/{len(bundles)}"
    op.all_inputs_done()
    run_op_tasks_sync(op)

    assert op._next_sample_task_idx == len(bundles)
    assert op.progress_str() == f"sample: {len(bundles)}/{len(bundles)}"
    while op.has_next():
        op.get_next().destroy_if_owned()
    assert op.has_completed()


def test_sort_sampling_samples_nonempty_blocks_after_empty_blocks(
    ray_start_regular_shared_2_cpus,
):
    ctx = DataContext.get_current()
    bundles = make_ref_bundles([[], [], [3, 1, 2]])
    op = SortSamplingOp(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        sort_key=SortKey("id"),
    )
    op.start(ExecutionOptions(), noop_counter())

    for bundle in bundles:
        op.add_input(bundle, 0)
    op.all_inputs_done()
    run_op_tasks_sync(op)

    assert op.boundaries == [(2,)]
    while op.has_next():
        op.get_next().destroy_if_owned()
    assert op.has_completed()


def test_sort_sampling_handles_all_empty_blocks(
    ray_start_regular_shared_2_cpus,
):
    ctx = DataContext.get_current()
    bundles = make_ref_bundles([[], []])
    op = SortSamplingOp(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        sort_key=SortKey("id"),
    )
    op.start(ExecutionOptions(), noop_counter())

    for bundle in bundles:
        op.add_input(bundle, 0)
    op.all_inputs_done()
    run_op_tasks_sync(op)

    assert op.boundaries == [(None,)]
    while op.has_next():
        op.get_next().destroy_if_owned()
    assert op.has_completed()


def test_sort_shuffle_map_uses_user_boundaries_without_sampling(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
):
    ctx = DataContext.get_current()
    # One map task per input bundle so the task is visible right after add_input.
    ctx.shuffle_input_batch_bytes = 0
    bundle = make_ref_bundles([[3, 1, 2]])[0]
    op = SortShuffleMapOp(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        sort_key=SortKey("id", boundaries=[2]),
    )
    op.start(ExecutionOptions(), noop_counter())

    op.add_input(bundle, 0)

    assert op.boundaries == [(2,)]
    assert len(op.get_active_tasks()) == 1

    op.all_inputs_done()
    run_op_tasks_sync(op)
    outputs = []
    while op.has_next():
        outputs.append(op.get_next())
    assert op.has_completed()
    for bundle in outputs:
        bundle.destroy_if_owned()


# --- Disk sort: sorted runs cut by the reducers (late-cut) --------------------


def _write_sort_run(blocks, sort_key, out_dir, node_id="n", **kwargs):
    """``_write_disk_sort_run`` without a cluster."""
    params = dict(
        num_partitions=2,
        sample_rows=100,
        max_chunk_bytes=1 << 20,
        map_id=0,
        shuffle_id="shuffle",
        compression="lz4",
    )
    params.update(kwargs)
    with mock.patch.object(disk_shuffle_tasks.ray, "get_runtime_context") as ctx:
        ctx.return_value.get_node_id.return_value = node_id
        return _write_disk_sort_run(
            blocks, sort_key=sort_key, out_dir=out_dir, **params
        )


def _read_chunks(handle, ranges, compression="lz4"):
    """Decode the chunk records in ``ranges`` of the handle's run file."""
    committed = {int(handle["map_id"]): int(handle["attempt_token"])}
    fd = os.open(handle["path"], os.O_RDONLY)
    try:
        return [
            table
            for off, length in ranges
            for _, table in _decode_records(fd, off, length, committed, compression)
        ]
    finally:
        os.close(fd)


def _fetch_tables(handle, sort_key, lower, upper):
    """The tables a reducer for ``[lower, upper)`` gets from one run: the
    file server's cut of the run's chunk index, fetched and trimmed as the
    reducer does."""
    key_range = _KeyRange(sort_key, lower, upper)
    offset, length = key_range.chunk_range(_read_run_index(handle["path"]))
    return key_range.trim(_read_chunks(handle, [(offset, length)]) if length else [])


def _fetch_range(handle, sort_key, lower, upper):
    """The keys a reducer for ``[lower, upper)`` gets from one run."""
    return [
        k
        for table in _fetch_tables(handle, sort_key, lower, upper)
        for k in table.column(sort_key.get_columns()[0]).to_pylist()
    ]


def test_disk_sort_run_writer_sorts_and_chunks(tmp_path):
    """The run is sorted across input blocks and written in chunks; the index
    file next to it gives each chunk's first key, and the handle carries a
    random key sample but no per-chunk state."""
    sort_key = SortKey("k")
    blocks = [
        pa.table({"k": [42, 7, 19, 88], "v": [1, 2, 3, 4]}),
        pa.table({"k": [3, 55, 61, 10], "v": [5, 6, 7, 8]}),
    ]
    with mock.patch.object(disk_shuffle_tasks, "_sort_run_chunk_rows", return_value=3):
        handle = _write_sort_run(blocks, sort_key, str(tmp_path), sample_rows=4)

    index = _read_run_index(handle["path"])
    chunks = list(zip(index.offsets.tolist(), index.lengths.tolist()))
    run = pa.concat_tables(_read_chunks(handle, chunks))
    assert run.column("k").to_pylist() == [3, 7, 10, 19, 42, 55, 61, 88]
    assert run.column("v").to_pylist() == [5, 2, 8, 3, 1, 6, 7, 4]
    assert index.key_columns["k"].tolist() == [3, 19, 61]
    assert "chunk_index" not in handle and "chunk_first_keys" not in handle
    sample = handle["key_sample"].column("k").to_pylist()
    assert len(sample) == 4 and sample == sorted(sample)
    assert set(sample) < set(run.column("k").to_pylist())
    # Positions differ between map tasks, so pooled samples cover the key range.
    other = _write_sort_run(blocks, sort_key, str(tmp_path), sample_rows=4, map_id=1)
    assert other["key_sample"].column("k").to_pylist() != sample
    assert handle["run_num_rows"] == 8
    assert os.path.getsize(handle["path"]) == sum(chunks[-1])
    assert handle["schema"] == blocks[0].schema


def test_disk_sort_run_chunk_rows():
    """Chunks are about 1/8 of a partition's share of the run, within the
    64 KiB floor and the block size cap."""
    chunk_rows = disk_shuffle_tasks._sort_run_chunk_rows
    kib = 1024
    # 8 MiB run, 4 partitions: 8 MiB / 32 = 256 KiB chunks of 1 KiB rows.
    assert chunk_rows(8192, 8192 * kib, 4, 128 * 1024 * kib) == 256
    # A small run hits the floor: 64 KiB chunks.
    assert chunk_rows(8192, 512 * kib, 4, 128 * 1024 * kib) == 1024
    # A huge run hits the cap.
    assert chunk_rows(8192, 8192 * kib, 1, 1024 * kib) == 1024
    assert chunk_rows(5, 0, 4, 1024 * kib) == 5
    assert chunk_rows(0, 0, 4, 1024 * kib) == 1
    # No block size cap (target_max_block_size=None): the 1/8 rule alone.
    assert chunk_rows(8192, 8192 * kib, 1, None) == 1024


@pytest.mark.parametrize(
    "descending, boundary, expected",
    [
        # Ascending, boundary inside a chunk: both reducers fetch it and trim.
        (False, 20, ([3, 7, 10, 14, 19], [27, 42, 55, 61, 70, 88, 90])),
        # Boundary equal to a chunk's first key: equal keys go above it.
        (False, 42, ([3, 7, 10, 14, 19, 27], [42, 55, 61, 70, 88, 90])),
        # Descending: equal keys go below the boundary, as the partitioner does.
        (True, 42, ([90, 88, 70, 61, 55, 42], [27, 19, 14, 10, 7, 3])),
    ],
)
def test_key_range_sources_fetch_overlapping_chunks_and_trim(
    tmp_path, descending, boundary, expected
):
    sort_key = SortKey("k", descending=descending)
    blocks = [
        pa.table({"k": [42, 7, 19, 88]}),
        pa.table({"k": [3, 55, 61, 10]}),
        pa.table({"k": [27, 90, 14, 70]}),
    ]
    with mock.patch.object(disk_shuffle_tasks, "_sort_run_chunk_rows", return_value=2):
        handle = _write_sort_run(blocks, sort_key, str(tmp_path))
    index = _read_run_index(handle["path"])
    assert len(index.offsets) == 6
    file_size = int(index.offsets[-1] + index.lengths[-1])

    below = _KeyRange(sort_key, None, (boundary,)).chunk_range(index)
    above = _KeyRange(sort_key, (boundary,), None).chunk_range(index)
    # Only the chunks that can hold the range are read, and the chunk
    # holding the boundary is read by both sides.
    assert below[1] < file_size and above[1] < file_size
    assert below[1] + above[1] >= file_size

    assert _fetch_range(handle, sort_key, None, (boundary,)) == expected[0]
    assert _fetch_range(handle, sort_key, (boundary,), None) == expected[1]
    assert _fetch_range(handle, sort_key, None, None) == expected[0] + expected[1]
    # Repeated boundaries: an empty range reads nothing.
    repeated = _KeyRange(sort_key, (boundary,), (boundary,)).chunk_range(index)
    assert repeated == (0, 0)


def test_key_range_sources_multi_column_and_nulls(tmp_path):
    sort_key = SortKey(["a", "b"], descending=[False, True])
    block = pa.table(
        {"a": [1, None, 2, 1, 2, None], "b": [5, 1, 3, 9, None, 2]},
    )
    with mock.patch.object(disk_shuffle_tasks, "_sort_run_chunk_rows", return_value=2):
        handle = _write_sort_run([block], sort_key, str(tmp_path), num_partitions=3)
    rows = lambda lower, upper: [  # noqa: E731
        tuple(r.values())
        for t in _fetch_tables(handle, sort_key, lower, upper)
        for r in t.to_pylist()
    ]
    # Nulls sort last in both columns; the boundary (2, 3) is in the run.
    assert rows(None, (2, 3)) == [(1, 9), (1, 5)]
    assert rows((2, 3), None) == [(2, 3), (2, None), (None, 2), (None, 1)]
    assert rows((2, None), (None, 2)) == [(2, None)]


@pytest.mark.parametrize("descending", [[False, False], [True, False]])
def test_key_range_sources_string_keys(tmp_path, descending):
    """A string key column stays in Arrow in the index, and the chunks cut
    from it still agree with the reducer's trim at every boundary."""
    sort_key = SortKey(["s", "n"], descending=descending)
    block = pa.table(
        {
            "s": ["b", None, "a", "b", "", "zé", "a", None, "b", "ab"],
            "n": [2, 1, None, 1, 5, 3, 4, None, 2, 0],
        }
    )
    with mock.patch.object(disk_shuffle_tasks, "_sort_run_chunk_rows", return_value=2):
        handle = _write_sort_run([block], sort_key, str(tmp_path), num_partitions=3)
    assert isinstance(_read_run_index(handle["path"]).key_columns["s"], pa.Array)
    rows = lambda lower, upper: [  # noqa: E731
        tuple(r.values())
        for t in _fetch_tables(handle, sort_key, lower, upper)
        for r in t.to_pylist()
    ]
    run = rows(None, None)
    assert len(run) == block.num_rows
    for boundary in run + [("aa", 9), ("zz", 0)]:
        assert rows(None, boundary) + rows(boundary, None) == run


@pytest.mark.parametrize(
    "dtype, base",
    [
        pytest.param(pa.int64(), 2**60, id="int64_pos"),
        pytest.param(pa.int64(), -(2**63), id="int64_min"),
        pytest.param(pa.uint64(), 2**63, id="uint64_high"),
    ],
)
@pytest.mark.parametrize("descending", [False, True])
def test_key_range_sources_large_nullable_ints(tmp_path, dtype, base, descending):
    """Nullable int64/uint64 chunk indexes keep integer precision above 2**53
    instead of rounding through float64."""
    sort_key = SortKey("k", descending=descending)
    non_null = [base + i for i in range(6)]
    block = pa.table({"k": pa.array(non_null + [None], type=dtype)})
    with mock.patch.object(disk_shuffle_tasks, "_sort_run_chunk_rows", return_value=2):
        handle = _write_sort_run([block], sort_key, str(tmp_path), num_partitions=3)

    expected_non_null = list(reversed(non_null)) if descending else list(non_null)
    expected_run = expected_non_null + [None]
    assert _fetch_range(handle, sort_key, None, None) == expected_run

    for b in [base + 1, base + 3, base + 5, None]:
        if b is None:
            expected_below, expected_above = expected_non_null, [None]
        elif descending:
            expected_below = [k for k in expected_non_null if k >= b]
            expected_above = [k for k in expected_non_null if k < b] + [None]
        else:
            expected_below = [k for k in expected_non_null if k < b]
            expected_above = [k for k in expected_non_null if k >= b] + [None]
        assert _fetch_range(handle, sort_key, None, (b,)) == expected_below
        assert _fetch_range(handle, sort_key, (b,), None) == expected_above

    # Three-way partition split: catches both dropped rows and cross-partition
    # misrouting when consecutive boundaries round to the same float64.
    b_lo, b_hi = (base + 4, base + 2) if descending else (base + 2, base + 4)
    p0 = _fetch_range(handle, sort_key, None, (b_lo,))
    p1 = _fetch_range(handle, sort_key, (b_lo,), (b_hi,))
    p2 = _fetch_range(handle, sort_key, (b_hi,), None)
    assert p0 + p1 + p2 == expected_run
    if descending:
        assert (p0, p1, p2) == (
            [base + 5, base + 4],
            [base + 3, base + 2],
            [base + 1, base + 0, None],
        )
    else:
        assert (p0, p1, p2) == (
            [base + 0, base + 1],
            [base + 2, base + 3],
            [base + 4, base + 5, None],
        )

    # All-null integer chunks: every non-null boundary places all nulls above.
    all_null_dir = tmp_path / "all_null"
    all_null_dir.mkdir()
    all_null_block = pa.table({"k": pa.array([None, None, None, None], type=dtype)})
    with mock.patch.object(disk_shuffle_tasks, "_sort_run_chunk_rows", return_value=2):
        all_null_handle = _write_sort_run(
            [all_null_block], sort_key, str(all_null_dir), num_partitions=2
        )
    assert _fetch_range(all_null_handle, sort_key, None, (base + 1,)) == []
    assert _fetch_range(all_null_handle, sort_key, (base + 1,), None) == [None] * 4
    assert _fetch_range(all_null_handle, sort_key, None, (None,)) == []
    assert _fetch_range(all_null_handle, sort_key, (None,), None) == [None] * 4


@pytest.mark.parametrize(
    "descending",
    [[False, False], [False, True], [True, False], [True, True]],
)
def test_key_range_sources_string_and_large_nullable_int(tmp_path, descending):
    """Mixed Arrow string + nullable int64 > 2**53 chunk index exercises the
    mixed-column search loop with null-starting integer chunks."""
    base = 2**60
    sort_key = SortKey(["s", "k"], descending=descending)
    block = pa.table(
        {
            "s": ["a"] * 8 + ["b"] * 4,
            "k": pa.array(
                [
                    base + 0,
                    base + 1,
                    base + 2,
                    base + 3,
                    base + 4,
                    base + 5,
                    None,
                    None,
                    base + 0,
                    base + 1,
                    base + 2,
                    None,
                ],
                type=pa.int64(),
            ),
        }
    )
    with mock.patch.object(disk_shuffle_tasks, "_sort_run_chunk_rows", return_value=2):
        handle = _write_sort_run([block], sort_key, str(tmp_path), num_partitions=3)

    index = _read_run_index(handle["path"])
    assert isinstance(index.key_columns["s"], pa.Array)

    rows = lambda lower, upper: [  # noqa: E731
        tuple(r.values())
        for t in _fetch_tables(handle, sort_key, lower, upper)
        for r in t.to_pylist()
    ]
    run = rows(None, None)
    assert len(run) == block.num_rows

    def _sorts_before(row, boundary):
        s, k = row
        bs, bk = boundary
        if s != bs:
            return s > bs if descending[0] else s < bs
        if bk is None:
            return k is not None
        if k is None:
            return False
        if k != bk:
            return k > bk if descending[1] else k < bk
        return descending[0]

    for boundary in [
        ("a", base + 1),
        ("a", base + 2),
        ("a", base + 3),
        ("a", None),
        ("b", base + 1),
        ("b", None),
    ]:
        expected_below = [r for r in run if _sorts_before(r, boundary)]
        expected_above = [r for r in run if not _sorts_before(r, boundary)]
        assert rows(None, boundary) == expected_below
        assert rows(boundary, None) == expected_above


def test_plan_range_partitions_weights_samples_by_run_size():
    sort_key = SortKey("k")
    # Run A: 90 rows sampled every 10th; run B: 10 rows sampled every 1st.
    sample_a = pa.table({"k": list(range(0, 90, 10))})
    sample_b = pa.table({"k": list(range(90, 100))})

    boundaries, rows, nbytes = plan_range_partitions(
        [sample_a, sample_b], [10.0, 1.0], [80.0, 8.0], sort_key, 2
    )

    # Balanced by rows (50/50), not by sample count (9 vs 10).
    assert boundaries == [(50,)]
    assert rows.tolist() == [50, 50]
    assert nbytes.tolist() == [400, 400]

    # User boundaries are kept; the estimates follow them.
    boundaries, rows, _ = plan_range_partitions(
        [sample_a, sample_b],
        [10.0, 1.0],
        [80.0, 8.0],
        sort_key,
        3,
        boundaries=[(90,), (95,)],
    )
    assert boundaries == [(90,), (95,)]
    assert rows.tolist() == [90, 5, 5]

    # Descending keys.
    boundaries, rows, _ = plan_range_partitions(
        [sample_a, sample_b], [10.0, 1.0], [80.0, 8.0], SortKey("k", descending=True), 2
    )
    assert boundaries == [(50,)]
    assert rows.tolist() == [50, 50]

    # Nothing sampled: every partition is empty.
    boundaries, rows, _ = plan_range_partitions(
        [pa.table({"k": pa.array([], pa.int64())})], [0.0], [0.0], sort_key, 3
    )
    assert boundaries == [(None,), (None,)]
    assert rows.tolist() == [0, 0, 0]

    # A null boundary is None, not the NaN ``to_numpy`` renders it as, so the
    # descending insertion search puts it after the non-null keys.
    nulls = pa.table({"k": [5, 4, 3, None, None, None]})
    boundaries, rows, _ = plan_range_partitions(
        [nulls], [1.0], [1.0], SortKey("k", descending=True), 3
    )
    assert boundaries == [(4,), (None,)]
    # Descending: a key equal to the boundary goes below it, so 4 joins 5.
    assert rows.tolist() == [2, 1, 3]

    # A sort column named like a weight column does not collide with it.
    taken = pa.table({"__sort_sample_rows__": [1, 2, 3, 4]})
    boundaries, rows, _ = plan_range_partitions(
        [taken], [1.0], [1.0], SortKey("__sort_sample_rows__"), 2
    )
    assert boundaries == [(3,)]
    assert rows.tolist() == [2, 2]


@pytest.mark.parametrize(
    "dtype, base",
    [
        pytest.param(pa.int64(), 2**60, id="int64_pos"),
        pytest.param(pa.int64(), -(2**63), id="int64_min"),
        pytest.param(pa.uint64(), 2**63, id="uint64_high"),
    ],
)
@pytest.mark.parametrize("descending", [False, True])
def test_plan_range_partitions_preserves_large_nullable_int_boundaries(
    dtype, base, descending
):
    """Range boundaries extracted from nullable int64/uint64 samples keep
    exact integer values (> 2**53) and map nulls to None."""
    sample = pa.table(
        {
            "k": pa.array(
                [base + 0, base + 1, base + 2, base + 3, None, None],
                type=dtype,
            )
        }
    )
    boundaries, rows, _ = plan_range_partitions(
        [sample], [1.0], [8.0], SortKey("k", descending=descending), 3
    )

    # Sorted ASC:  [base+0, base+1, base+2, base+3, None, None]
    #   targets = [2, 4]; rows_through = [0, 1, 2, 3, 4, 5] -> indices [2, 4]
    #   boundaries = [(base+2,), (None,)]
    # Sorted DESC: [base+3, base+2, base+1, base+0, None, None]
    #   targets = [2, 4]; rows_through = [1, 2, 3, 4, 5, 6] -> indices [1, 3]
    #   boundaries = [(base+2,), (base+0,)]
    expected_boundaries = (
        [(base + 2,), (base + 0,)] if descending else [(base + 2,), (None,)]
    )

    assert boundaries == expected_boundaries
    for (val,) in boundaries:
        if val is not None:
            assert isinstance(val, (int, np.integer))
            assert not isinstance(val, (float, np.floating))
    assert rows.tolist() == [2, 2, 2]

    # Multi-column (string, nullable int64) boundary extraction.
    multi = pa.table(
        {
            "s": ["a", "a", "a", "a"],
            "k": pa.array([base + 1, base + 2, base + 3, None], type=dtype),
        }
    )
    multi_bounds, multi_rows, _ = plan_range_partitions(
        [multi], [1.0], [16.0], SortKey(["s", "k"], descending=[False, descending]), 2
    )
    expected_multi_k = base + 1 if descending else base + 3
    assert multi_bounds == [("a", expected_multi_k)]
    assert isinstance(multi_bounds[0][1], (int, np.integer))
    assert multi_rows.tolist() == [2, 2]


def test_disk_range_regroup_computes_boundaries_from_handles(
    ray_start_regular_shared_2_cpus, tmp_path
):
    """The regroup pools the writers' key samples into boundaries and size
    estimates, and hands each reduce task its key range; the reducer gets
    its byte range of each run from the node's file server."""
    ctx = DataContext.get_current()
    sort_key = SortKey("k")
    # The regroup pins a file server to each handle's node, so use a real one
    # and write the runs where it serves them from.
    node_id = ray.get_runtime_context().get_node_id()
    shuffle_id = f"regroup_{tmp_path.name}"
    handles = [
        _write_sort_run(
            [pa.table({"k": list(range(i, 40, 2))})],
            sort_key,
            disk_shuffle_dirs(shuffle_id)[0],
            node_id=node_id,
            map_id=i,
            shuffle_id=shuffle_id,
        )
        for i in range(2)
    ]
    regroup = DiskRangeShuffleRegroupOp(
        InputDataBuffer(ctx, []), ctx, num_partitions=4, sort_key=sort_key
    )
    regroup.start(ExecutionOptions(), noop_counter())
    for handle in handles:
        block = handle_to_block(handle)
        bundle = RefBundle(
            (
                BlockEntry(
                    ray.put(block),  # pyrefly: ignore[bad-argument-type]
                    BlockAccessor.for_block(block).get_metadata(),
                ),
            ),
            owns_blocks=True,
            schema=block.schema,
        )
        regroup._add_input_inner(bundle, 0)
    assert not regroup.partition_sizes_exact
    regroup.all_inputs_done()

    assert regroup.boundaries == [(10,), (20,), (30,)]
    assert regroup.num_output_rows_total() == 40
    bundles = []
    while regroup.has_next():
        bundles.append(regroup.get_next())
    assert [b.blocks[0].metadata.num_rows for b in bundles] == [10, 10, 10, 10]
    assert all(b.schema == handles[0]["schema"] for b in bundles)
    table = ray.get(bundles[0].blocks[0].ref)  # pyrefly: ignore[no-matching-overload]
    assert table["boundaries"] == regroup.boundaries
    assert [run.map_id for run in table["runs"]] == [0, 1]
    inputs = [_partition_input(table, p) for p in range(4)]
    # Every run overlaps every partition here, so each reducer reads both.
    assert [len(inp.sources) for inp in inputs] == [2, 2, 2, 2]
    bounds = [
        (inp.key_range._lower, inp.key_range._upper) for inp in inputs if inp.key_range
    ]
    assert len(bounds) == 4
    assert bounds[1] == ((10,), (20,))
    assert bounds[0][0] is None and bounds[3][1] is None
    regroup.teardown()


@pytest.mark.parametrize(
    "map_cls, reduce_cls",
    [
        (ShuffleMapOp, ShuffleReduceOp),
        (plan_disk_hash_shuffle_map, plan_disk_hash_shuffle_reduce),
    ],
)
def test_shuffle_reduce_preserves_partition_order(
    ray_start_regular_shared_2_cpus, map_cls, reduce_cls
):
    ctx = DataContext.get_current()
    map_op = map_cls(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        partition_fn=lambda table: {},
    )
    reduce_op = reduce_cls(
        map_op,
        ctx,
        num_partitions=2,
        reduce_fn=lambda partition_id, tables: [],
        preserve_partition_order=True,
    )
    partition_zero, partition_one = make_ref_bundles([[0], [1]])

    reduce_op._record_partition_output(1, partition_one, partition_complete=True)
    assert not reduce_op.has_next()

    reduce_op._record_partition_output(0, partition_zero, partition_complete=True)
    outputs = [reduce_op.get_next(), reduce_op.get_next()]
    first_ids = []
    for bundle in outputs:
        block = ray.get(bundle.block_refs[0])  # pyrefly: ignore[no-matching-overload]
        first_ids.append(block["id"].iloc[0])  # pyrefly: ignore[bad-index]
    assert first_ids == [0, 1]
    for bundle in outputs:
        bundle.destroy_if_owned()


def _empty_partition_bundle(partition_id: int) -> RefBundle:
    """A zero-row map-output wrapper stamped with ``partition_id``."""
    empty = pa.table({"id": pa.array([], pa.int64())})
    metadata = BlockMetadata(
        num_rows=0,
        size_bytes=0,
        input_files=make_partition_sentinel(partition_id),
        exec_stats=None,
    )
    return RefBundle(
        (BlockEntry(ray.put(empty), metadata),),  # pyrefly: ignore[bad-argument-type]
        owns_blocks=True,
        schema=empty.schema,
    )


@pytest.mark.parametrize(
    "map_cls, reduce_cls",
    [
        (ShuffleMapOp, ShuffleReduceOp),
        (plan_disk_hash_shuffle_map, plan_disk_hash_shuffle_reduce),
    ],
)
def test_shuffle_reduce_ordered_skips_discarded_empty_partition(
    ray_start_regular_shared_2_cpus, map_cls, reduce_cls
):
    """A discarded empty partition must not block later partitions' output."""
    ctx = DataContext.get_current()
    map_op = map_cls(
        InputDataBuffer(ctx, []),
        ctx,
        num_partitions=2,
        partition_fn=lambda table: {},
    )
    reduce_op = reduce_cls(
        map_op,
        ctx,
        num_partitions=2,
        reduce_fn=lambda partition_id, tables: [],
        preserve_partition_order=True,
        should_emit_empty_partitions=False,
    )
    (partition_one,) = make_ref_bundles([[1]])

    reduce_op._add_input_inner(_empty_partition_bundle(partition_id=0), 0)
    reduce_op._record_partition_output(1, partition_one, partition_complete=True)

    assert reduce_op.has_next()
    reduce_op.get_next().destroy_if_owned()
    assert not reduce_op.has_next()


_USE_DISK = [
    pytest.param(False, id="object_store"),
    pytest.param(True, id="disk"),
]

_SORT_TRANSPORTS = [
    pytest.param(False, SortShuffleMapOp, ShuffleReduceOp, "", id="object_store"),
    # The disk writer is a plain map op; a regroup sits between it and the reduce.
    pytest.param(True, MapOperator, DiskHashShuffleReduceOp, "Disk", id="disk"),
]


def _sort_map_op(reduce_op, use_disk):
    map_op = reduce_op.input_dependencies[0]
    if use_disk:
        assert isinstance(map_op, DiskHashShuffleRegroupOp)
        map_op = map_op.input_dependencies[0]
    return map_op


@pytest.mark.parametrize("use_disk, map_cls, reduce_cls, prefix", _SORT_TRANSPORTS)
def test_sort_planner_routes_to_shuffle_v2(
    restore_data_context, use_disk, map_cls, reduce_cls, prefix
):
    ctx = DataContext.get_current()
    # The dataset captures the context, so configure it first.
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk
    ctx.default_hash_shuffle_parallelism = 4
    ds = ray.data.range(10, override_num_blocks=2).sort("id")

    dag = get_execution_plan(ds._logical_plan)[0].dag
    assert isinstance(dag, reduce_cls)
    assert dag._preserve_partition_order
    assert dag.name.startswith(f"{prefix}SortShuffleReduce")
    map_op = _sort_map_op(dag, use_disk)
    assert isinstance(map_op, map_cls)
    assert f"{prefix}SortShuffleMap" in map_op.name
    assert dag._num_partitions == 2
    if use_disk:
        # The writers sort and write their input whole; the regroup computes
        # the boundaries from their key samples, so nothing holds the input.
        assert isinstance(dag.input_dependencies[0], DiskRangeShuffleRegroupOp)
        # Nothing sits between the read and the writer, so the two fuse.
        assert map_op.name.startswith("ReadRange->")
        assert not isinstance(map_op.input_dependencies[0], SortSamplingOp)
        write_fn = map_op._map_transformer._transform_fns[-1]._fn
        assert isinstance(write_fn, DiskSortRunWriteFn)
        assert write_fn._sample_rows == SortTaskSpec.SORT_SAMPLE_POINTS_PER_PARTITION
    else:
        sampling_op = map_op.input_dependencies[0]
        assert isinstance(sampling_op, SortSamplingOp)
        assert not sampling_op.supports_fusion()
        assert (
            sampling_op._sample_rows_per_block
            == SortTaskSpec.SORT_SAMPLE_POINTS_PER_PARTITION
        )

    read_op_cls = type(ds._logical_plan.dag.input_dependencies[0])
    with mock.patch.object(read_op_cls, "estimated_num_outputs", return_value=None):
        dag = get_execution_plan(ds._logical_plan)[0].dag
    assert isinstance(dag, reduce_cls)
    assert isinstance(_sort_map_op(dag, use_disk), map_cls)
    assert dag._num_partitions == ctx.default_hash_shuffle_parallelism

    # A single partition needs no boundaries, so the sampling op is skipped.
    ds_single = ray.data.range(10, override_num_blocks=1).sort("id")
    dag = get_execution_plan(ds_single._logical_plan)[0].dag
    assert isinstance(dag, reduce_cls)
    single_map_op = _sort_map_op(dag, use_disk)
    assert isinstance(single_map_op, map_cls)
    assert dag._num_partitions == 1
    if not use_disk:
        assert single_map_op.boundaries == []
    assert not isinstance(single_map_op.input_dependencies[0], SortSamplingOp)

    ds_with_boundaries = ray.data.range(10, override_num_blocks=2).sort(
        "id", boundaries=[5]
    )
    dag = get_execution_plan(ds_with_boundaries._logical_plan)[0].dag
    map_op = _sort_map_op(dag, use_disk)
    assert isinstance(map_op, map_cls)
    assert not isinstance(map_op.input_dependencies[0], SortSamplingOp)


def test_sort_planner_legacy_strategy(restore_data_context):
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SORT_SHUFFLE_PULL_BASED
    ds_legacy = ray.data.range(10, override_num_blocks=2).sort("id")
    dag = get_execution_plan(ds_legacy._logical_plan)[0].dag
    assert isinstance(dag, AllToAllOperator)


@pytest.mark.parametrize("use_disk, map_cls, reduce_cls, prefix", _SORT_TRANSPORTS)
def test_sort_fused_map_keeps_partition_order(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    use_disk,
    map_cls,
    reduce_cls,
    prefix,
):
    """Fusing a map into the sort reduce must keep ``preserve_partition_order``."""
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk

    ds = (
        ray.data.range(50, override_num_blocks=5)
        .sort("id", descending=True)
        .map_batches(lambda batch: batch)
    )
    dag = get_execution_plan(ds._logical_plan)[0].dag
    assert isinstance(dag, reduce_cls)
    assert "->" in dag.name
    assert dag._preserve_partition_order

    ids = [row["id"] for row in ds.take_all()]
    assert ids == list(range(49, -1, -1))


@pytest.mark.parametrize("use_disk", _USE_DISK)
def test_sort_shuffle_v2_end_to_end(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    use_disk,
):
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk

    rows = [{"a": i % 4, "b": i} for i in range(40)]
    random.Random(0).shuffle(rows)
    result = (
        ray.data.from_items(rows, override_num_blocks=4)
        .sort(["a", "b"], descending=[False, True])
        .take_all()
    )

    assert result == sorted(rows, key=lambda row: (row["a"], -row["b"]))


@pytest.mark.parametrize("use_disk", _USE_DISK)
def test_sort_batched_inputs_with_multi_block_partitions(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    use_disk,
):
    """Input blocks batched into one map task must still merge in key order."""
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk
    # Each partition spans several output blocks, so the reducer cuts its runs.
    ctx.target_max_block_size = 1024

    ids = list(range(4000))
    random.Random(0).shuffle(ids)
    ds = ray.data.from_items([{"id": i} for i in ids], override_num_blocks=4)

    assert [row["id"] for row in ds.sort("id").take_all()] == sorted(ids)


@pytest.mark.parametrize("use_disk", _USE_DISK)
@pytest.mark.parametrize("descending", [False, True])
def test_sort_shuffle_v2_duplicate_and_null_keys(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    use_disk,
    descending,
):
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk

    # Few distinct keys, so sampled boundaries repeat and partitions split on
    # ties; nulls sort last in both directions.
    rows = [{"k": i % 3 if i % 7 else None, "i": i} for i in range(60)]
    random.Random(1).shuffle(rows)
    result = (
        ray.data.from_items(rows, override_num_blocks=6)
        .sort("k", descending=descending)
        .materialize()
    )

    got = [row["k"] for row in result.iter_rows()]
    keys = sorted((r["k"] for r in rows if r["k"] is not None), reverse=descending)
    assert got == keys + [None] * 9
    assert sorted(row["i"] for row in result.iter_rows()) == list(range(60))
    # One partition per input block; repeated boundaries leave some empty.
    assert result.num_blocks() == 6

    # An empty input with no columns sorts to nothing.
    assert ray.data.from_arrow(pa.table({})).sort("k").take_all() == []


def _sorted_runs(rows, sort_key, num_runs, seed=0) -> List[pa.Table]:
    """Split ``rows`` at random into ``num_runs`` tables, each sorted."""
    rows = list(rows)
    random.Random(seed).shuffle(rows)
    order = sort_key.to_arrow_sort_args()
    return [
        pa.Table.from_pylist(rows[i::num_runs]).sort_by(order) for i in range(num_runs)
    ]


@pytest.mark.parametrize(
    "rows, sort_key",
    [
        pytest.param(
            [{"a": i} for i in range(5000)], SortKey("a"), id="ascending_ints"
        ),
        pytest.param(
            [{"a": i % 7, "b": -i} for i in range(5000)],
            SortKey(["a", "b"], [False, True]),
            id="multi_column_mixed_direction",
        ),
        pytest.param(
            [{"a": None if i % 10 == 0 else i, "b": i} for i in range(5000)],
            SortKey("a"),
            id="null_keys",
        ),
    ],
)
def test_merge_sorted_runs_emits_sorted_blocks_near_target(rows, sort_key):
    runs = _sorted_runs(rows, sort_key, num_runs=64)
    target_bytes = sum(run.nbytes for run in runs) // 10

    blocks = list(merge_sorted_runs(runs, sort_key, target_bytes))

    expected = pa.concat_tables(runs).sort_by(sort_key.to_arrow_sort_args())
    assert pa.concat_tables(blocks).to_pylist() == expected.to_pylist()
    assert 7 <= len(blocks) <= 10
    assert max(block.nbytes for block in blocks) <= 2 * target_bytes


def test_merge_sorted_runs_balances_blocks_across_uneven_runs():
    sort_key = SortKey("a")
    # Many tiny runs below one large run: the tiny runs hold most samples.
    runs = [pa.table({"a": [i] * 10}) for i in range(200)]
    runs.append(pa.table({"a": list(range(1000, 101_000))}))
    target_bytes = sum(run.nbytes for run in runs) // 8

    blocks = list(merge_sorted_runs(runs, sort_key, target_bytes))

    assert max(block.nbytes for block in blocks) <= 2 * target_bytes


@pytest.mark.parametrize("num_runs", [50, 90])
def test_merge_sorted_runs_balances_blocks_across_similar_runs(num_runs):
    sort_key = SortKey("a")
    # Runs with the same key distribution: sampled at the same quantiles they
    # would offer too few distinct cut keys for even blocks.
    rng = np.random.default_rng(0)
    runs = [
        pa.table({"a": np.sort(rng.integers(0, 1 << 40, 2000))})
        for _ in range(num_runs)
    ]
    target_bytes = sum(run.nbytes for run in runs) // 8

    blocks = list(merge_sorted_runs(runs, sort_key, target_bytes))

    assert max(block.nbytes for block in blocks) <= 1.15 * target_bytes


def test_merge_sorted_runs_cuts_only_between_distinct_keys():
    sort_key = SortKey("a")
    runs = _sorted_runs(({"a": i % 3, "b": i} for i in range(5000)), sort_key, 8)

    blocks = list(merge_sorted_runs(runs, sort_key, target_bytes=1024))

    # Equal keys cannot be split across blocks, so three keys give three blocks.
    assert [block["a"].unique().to_pylist() for block in blocks] == [[0], [1], [2]]
    assert sum(block.num_rows for block in blocks) == 5000


def test_merge_sorted_runs_holds_about_one_block_beyond_its_inputs():
    sort_key = SortKey("a")
    runs = _sorted_runs(({"a": i} for i in range(200_000)), sort_key, num_runs=16)
    input_bytes = sum(run.nbytes for run in runs)
    target_bytes = input_bytes // 10

    base = pa.total_allocated_bytes()
    peaks = []
    for block in merge_sorted_runs(runs, sort_key, target_bytes):
        peaks.append(pa.total_allocated_bytes() - base)
        del block

    # Concatenating and sorting everything at once would hold 2x the inputs.
    assert max(peaks) <= 2 * target_bytes + input_bytes // 10


def test_key_range_trims_records_into_one_table_per_run():
    key_range = _KeyRange(SortKey("a"), lower=(3,), upper=(8,))

    def chunks(*ranges):
        return [pa.table({"a": list(range(*r))}) for r in ranges]

    records = [(1, t) for t in chunks((0, 3), (3, 6), (6, 9))]
    records += [(2, t) for t in chunks((2, 5), (5, 7), (7, 12))]

    tables = key_range.trim_records(records)

    assert [t["a"].to_pylist() for t in tables] == [[3, 4, 5, 6, 7], [3, 4, 5, 6, 7]]


def test_sort_reduce_fn_keeps_schema_for_empty_partition():
    schema = pa.schema([("a", pa.int64()), ("b", pa.string())])
    reduce_fn = make_sort_reduce_fn(SortKey("a"), DataContext.get_current())

    empty_shards = [schema.empty_table(), schema.empty_table()]
    outputs = list(reduce_fn(0, [empty_shards]))

    assert len(outputs) == 1
    assert outputs[0].num_rows == 0
    assert outputs[0].schema == schema


def test_disk_sort_map_reports_sorted_rows_and_bytes(
    ray_start_regular_shared_2_cpus, restore_data_context
):
    """The sort writer yields a one-row handle per task; its stats and progress
    row count must describe the sorted data instead."""
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = True
    ds = ray.data.range(1000, override_num_blocks=4).sort("id").materialize()

    stats = ds._raw_stats()
    while "SortShuffleMap" not in stats.base_name:
        assert len(stats.parents) == 1, f"no SortShuffleMap above {stats.base_name}"
        (stats,) = stats.parents
    block_stats = [bs for bss in stats.metadata.values() for bs in bss]
    # 1000 int64 ids, no nulls: 8 decoded bytes per row.
    assert (
        sum(bs.num_rows for bs in block_stats),
        sum(bs.size_bytes for bs in block_stats),
        stats.extra_metrics["row_outputs_taken"],
        stats.extra_metrics["rows_task_outputs_generated"],
    ) == (1000, 8000, 1000, 1000)


@pytest.mark.parametrize("use_disk", _USE_DISK)
def test_sort_shuffle_v2_validates_sort_key(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    use_disk,
):
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk

    with pytest.raises(
        ValueError,
        match="You specified the column 'missing'.*dataset has columns: \\['id'\\]",
    ):
        ray.data.range(10, override_num_blocks=2).sort("missing").take_all()


def _parquet_v2_dataset(tmp_path):
    for i in range(2):
        pq.write_table(
            pa.table({"x": [3 + i, 1 + i, 2 + i]}), tmp_path / f"{i}.parquet"
        )
    return ray.data.read_parquet(str(tmp_path))


# Each case fuses a different upstream op into the sort writer; the key must be
# checked against the rows being sorted, not the fused op's input (a DataSource
# V2 read's file manifest, or the rows before a rename or map).
_FUSED_UPSTREAM_SORTS = [
    pytest.param(
        lambda tmp_path: _parquet_v2_dataset(tmp_path).sort("x"),
        "x",
        [1, 2, 2, 3, 3, 4],
        id="v2_read",
    ),
    pytest.param(
        lambda tmp_path: _parquet_v2_dataset(tmp_path)
        .rename_columns({"x": "y"})
        .sort("y", descending=True),
        "y",
        [4, 3, 3, 2, 2, 1],
        id="v2_read_rename",
    ),
    pytest.param(
        lambda tmp_path: ray.data.from_items([{"a": i} for i in range(4)])
        .map(lambda row: {"b": -row["a"]})
        .sort("b"),
        "b",
        [-3, -2, -1, 0],
        id="map",
    ),
]


@pytest.mark.parametrize("use_disk", _USE_DISK)
@pytest.mark.parametrize("make_sorted, key, expected", _FUSED_UPSTREAM_SORTS)
def test_sort_shuffle_v2_validates_sort_key_after_fused_upstream(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    tmp_path,
    use_disk,
    make_sorted,
    key,
    expected,
):
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk
    ctx.use_datasource_v2 = True

    assert [r[key] for r in make_sorted(tmp_path).take_all()] == expected


@pytest.mark.parametrize("use_disk", _USE_DISK)
@pytest.mark.parametrize(
    "make_ds, columns",
    [
        pytest.param(_parquet_v2_dataset, "\\['x'\\]", id="v2_read"),
        # Every block is empty, so the writer validates against the empty
        # schema instead of a sorted run.
        pytest.param(
            lambda tmp_path: ray.data.from_arrow(
                pa.table({"a": pa.array([], pa.int64())})
            ),
            "\\['a'\\]",
            id="empty_with_columns",
        ),
    ],
)
def test_sort_shuffle_v2_missing_sort_key_after_fused_upstream(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    tmp_path,
    use_disk,
    make_ds,
    columns,
):
    """A missing key still fails with the real columns, not the manifest's."""
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk
    ctx.use_datasource_v2 = True

    with pytest.raises(
        ValueError,
        match=f"You specified the column 'missing'.*dataset has columns: {columns}",
    ):
        make_ds(tmp_path).sort("missing").take_all()


@pytest.mark.parametrize("use_disk", _USE_DISK)
def test_sort_shuffle_v2_promotes_compatible_block_schemas(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    use_disk,
):
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk

    # Aggregations can produce a null-typed block for an all-null group and an
    # int64-typed block for non-null groups. Sort shuffle may merge these blocks
    # into one map task, so compatible schemas must be promoted before concat.
    null_block = pa.table(
        {
            "A": pa.array([0], type=pa.int64()),
            "sum(B)": pa.array([None], type=pa.null()),
        }
    )
    int_block = pa.table(
        {
            "A": pa.array([2, 1], type=pa.int64()),
            "sum(B)": pa.array([20, 10], type=pa.int64()),
        }
    )

    # Keep both blocks in one range partition so the shuffle map task must
    # concatenate their null and int64 column types.
    result = (
        ray.data.from_arrow([null_block, int_block])
        .sort("A", boundaries=[100])
        .take_all()
    )

    assert result == [
        {"A": 0, "sum(B)": None},
        {"A": 1, "sum(B)": 10},
        {"A": 2, "sum(B)": 20},
    ]


@pytest.mark.parametrize("use_disk", _USE_DISK)
def test_sort_shuffle_v2_samples_all_blocks_to_avoid_skew(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    use_disk,
):
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk

    num_input_blocks = 32
    num_output_partitions = 32
    num_rows = 320
    ctx.default_hash_shuffle_parallelism = num_output_partitions
    # Keep the input in descending order so early blocks cover a different key
    # range from later blocks. Sampling every block should still produce balanced
    # range partitions.
    rows = [{"id": i} for i in reversed(range(num_rows))]
    result = (
        ray.data.from_items(rows, override_num_blocks=num_input_blocks)
        .sort("id")
        .materialize()
    )

    assert [row["id"] for row in result.iter_rows()] == list(range(num_rows))
    assert result.num_blocks() == num_output_partitions
    block_num_rows = result._block_num_rows()
    # Every row is sampled, so boundaries are exact deciles; a boundary value
    # itself may land on either side, hence one row of slack per side.
    assert max(block_num_rows) - min(block_num_rows) <= 2


@pytest.mark.parametrize("use_disk", _USE_DISK)
def test_sort_shuffle_v2_splits_output_to_target_block_size(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    use_disk,
):
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk
    # ~80 KB of int64 rows over 2 partitions; force ~8 KB output blocks.
    ctx.target_max_block_size = 8 * 1024

    result = ray.data.range(10_000, override_num_blocks=2).sort("id").materialize()

    assert [row["id"] for row in result.iter_rows()] == list(range(10_000))
    assert result.num_blocks() > 2
    assert max(result._block_num_rows()) <= 2 * ctx.target_max_block_size // 8


@pytest.mark.parametrize("use_disk", _USE_DISK)
def test_sort_shuffle_v2_with_user_boundaries(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    use_disk,
):
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    ctx.use_disk_based_hash_shuffle = use_disk

    result = (
        ray.data.range(20, override_num_blocks=4)
        .sort("id", descending=True, boundaries=[5, 10, 15])
        .materialize()
    )

    assert [row["id"] for row in result.iter_rows()] == list(reversed(range(20)))
    assert result.num_blocks() == 4


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
