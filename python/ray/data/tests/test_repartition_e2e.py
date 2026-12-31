import warnings

import numpy as np
import pytest

import ray
from ray.data._internal.logical.optimizers import PhysicalOptimizer
from ray.data._internal.planner import create_planner
from ray.data.block import BlockAccessor
from ray.data.context import DataContext, ShuffleStrategy
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa

RANDOM_SEED = 123


def test_repartition_shuffle(
    ray_start_regular_shared_2_cpus, disable_fallback_to_object_extension
):
    ds = ray.data.range(20, override_num_blocks=10)
    assert ds._logical_plan.initial_num_blocks() == 10
    assert ds.sum() == 190

    ds2 = ds.repartition(5, shuffle=True)
    assert ds2._logical_plan.initial_num_blocks() == 5
    assert ds2.sum() == 190

    ds3 = ds2.repartition(20, shuffle=True)
    assert ds3._logical_plan.initial_num_blocks() == 20
    assert ds3.sum() == 190

    large = ray.data.range(10000, override_num_blocks=10)
    large = large.repartition(20, shuffle=True)
    assert large._logical_plan.initial_num_blocks() == 20
    assert large.sum() == 49995000


def test_key_based_repartition_shuffle(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    disable_fallback_to_object_extension,
):
    context = DataContext.get_current()

    context.shuffle_strategy = ShuffleStrategy.HASH_SHUFFLE
    context.hash_shuffle_operator_actor_num_cpus_override = 0.001

    ds = ray.data.range(20, override_num_blocks=10)
    assert ds._logical_plan.initial_num_blocks() == 10
    assert ds.sum() == 190
    assert ds._block_num_rows() == [2] * 10

    ds2 = ds.repartition(3, keys=["id"])
    assert ds2._logical_plan.initial_num_blocks() == 3
    assert ds2.sum() == 190

    ds3 = ds.repartition(5, keys=["id"])
    assert ds3._logical_plan.initial_num_blocks() == 5
    assert ds3.sum() == 190

    large = ray.data.range(10000, override_num_blocks=100)
    large = large.repartition(20, keys=["id"])
    assert large._logical_plan.initial_num_blocks() == 20

    # Assert block sizes distribution
    assert sum(large._block_num_rows()) == 10000
    assert 495 < np.mean(large._block_num_rows()) < 505

    assert large.sum() == 49995000


def test_repartition_noshuffle(
    ray_start_regular_shared_2_cpus, disable_fallback_to_object_extension
):
    ds = ray.data.range(20, override_num_blocks=10)
    assert ds._logical_plan.initial_num_blocks() == 10
    assert ds.sum() == 190
    assert ds._block_num_rows() == [2] * 10

    ds2 = ds.repartition(5, shuffle=False)
    assert ds2._logical_plan.initial_num_blocks() == 5
    assert ds2.sum() == 190
    assert ds2._block_num_rows() == [4, 4, 4, 4, 4]

    ds3 = ds2.repartition(20, shuffle=False)
    assert ds3._logical_plan.initial_num_blocks() == 20
    assert ds3.sum() == 190
    assert ds3._block_num_rows() == [1] * 20

    # Test num_partitions > num_rows
    ds4 = ds.repartition(40, shuffle=False)
    assert ds4._logical_plan.initial_num_blocks() == 40

    assert ds4.sum() == 190
    assert ds4._block_num_rows() == [1] * 20 + [0] * 20

    ds5 = ray.data.range(22).repartition(4)
    assert ds5._logical_plan.initial_num_blocks() == 4
    assert ds5._block_num_rows() == [5, 6, 5, 6]

    large = ray.data.range(10000, override_num_blocks=10)
    large = large.repartition(20)
    assert large._block_num_rows() == [500] * 20


def test_repartition_shuffle_arrow(
    ray_start_regular_shared_2_cpus, disable_fallback_to_object_extension
):
    ds = ray.data.range(20, override_num_blocks=10)
    assert ds._logical_plan.initial_num_blocks() == 10
    assert ds.count() == 20

    ds2 = ds.repartition(5, shuffle=True)
    assert ds2._logical_plan.initial_num_blocks() == 5
    assert ds2.count() == 20

    ds3 = ds2.repartition(20, shuffle=True)
    assert ds3._logical_plan.initial_num_blocks() == 20
    assert ds3.count() == 20

    large = ray.data.range(10000, override_num_blocks=10)
    large = large.repartition(20, shuffle=True)
    assert large._logical_plan.initial_num_blocks() == 20
    assert large.count() == 10000


@pytest.mark.parametrize(
    "total_rows,target_num_rows_per_block,expected_num_blocks",
    [
        (128, 1, 128),
        (128, 2, 64),
        (128, 4, 32),
        (128, 8, 16),
        (128, 128, 1),
    ],
)
def test_repartition_target_num_rows_per_block(
    ray_start_regular_shared_2_cpus,
    total_rows,
    target_num_rows_per_block,
    expected_num_blocks,
    disable_fallback_to_object_extension,
):
    num_blocks = 16

    # Each block is 8 ints
    ds = ray.data.range(total_rows, override_num_blocks=num_blocks).repartition(
        target_num_rows_per_block=target_num_rows_per_block,
        strict=True,
    )

    num_blocks = 0
    num_rows = 0
    all_data = []

    for ref_bundle in ds.iter_internal_ref_bundles():
        first = ref_bundle.blocks[0]
        block, block_metadata = ray.get(first.ref), first.metadata

        # NOTE: Because our block rows % target_num_rows_per_block == 0, we can
        #       assert equality here
        assert block_metadata.num_rows == target_num_rows_per_block

        num_blocks += 1
        num_rows += block_metadata.num_rows

        block_data = (
            BlockAccessor.for_block(block).to_pandas().to_dict(orient="records")
        )
        all_data.extend(block_data)

    # Verify total rows match
    assert num_rows == total_rows
    assert num_blocks == expected_num_blocks

    # Verify data consistency
    all_values = [row["id"] for row in all_data]
    assert sorted(all_values) == list(range(total_rows))


ONLY_ONE_TARGET_MSG = (
    "Only one of `num_blocks`, `target_num_rows_per_block` or "
    "`target_num_bytes_per_block` can be set."
)


@pytest.mark.parametrize(
    "kwargs, expected_exception_msg",
    [
        pytest.param(
            {},
            "One of `num_blocks`, `target_num_rows_per_block` or "
            "`target_num_bytes_per_block` must be set.",
            id="no_target",
        ),
        pytest.param(
            {"num_blocks": 4, "target_num_rows_per_block": 10},
            ONLY_ONE_TARGET_MSG,
            id="num_blocks_and_rows",
        ),
        pytest.param(
            {"num_blocks": 4, "target_num_bytes_per_block": 800},
            ONLY_ONE_TARGET_MSG,
            id="num_blocks_and_bytes",
        ),
        pytest.param(
            {"target_num_rows_per_block": 10, "target_num_bytes_per_block": 800},
            ONLY_ONE_TARGET_MSG,
            id="rows_and_bytes",
        ),
        pytest.param(
            {"target_num_rows_per_block": 10, "shuffle": True},
            "`shuffle` must be False when `target_num_rows_per_block` is set.",
            id="rows_and_shuffle",
        ),
        pytest.param(
            {"target_num_bytes_per_block": 800, "shuffle": True},
            "`shuffle` must be False when `target_num_bytes_per_block` is set.",
            id="bytes_and_shuffle",
        ),
        pytest.param(
            {"target_num_bytes_per_block": 800, "strict": True},
            "`strict` must be False when `target_num_bytes_per_block` is set",
            id="bytes_and_strict",
        ),
        pytest.param(
            {"target_num_bytes_per_block": 0},
            "target_num_bytes_per_block must be positive",
            id="zero_bytes",
        ),
    ],
)
def test_repartition_invalid_inputs(
    ray_start_regular_shared_2_cpus,
    kwargs,
    expected_exception_msg,
    disable_fallback_to_object_extension,
):
    with pytest.raises(ValueError, match=expected_exception_msg):
        ray.data.range(10).repartition(**kwargs)


def test_repartition_target_num_rows_per_block_shuffle_does_not_warn(
    ray_start_regular_shared_2_cpus, disable_fallback_to_object_extension
):
    """Regression test for https://github.com/ray-project/ray/issues/67604."""
    with warnings.catch_warnings(record=True) as caught:
        # pytest.ini ignores warnings by default; force capture so a stale
        # "shuffle is ignored" warning is observable.
        warnings.simplefilter("always")
        with pytest.raises(
            ValueError,
            match="`shuffle` must be False when `target_num_rows_per_block` is set.",
        ):
            ray.data.range(10).repartition(target_num_rows_per_block=10, shuffle=True)

    assert not any(
        "`shuffle` is ignored when `target_num_rows_per_block` is set."
        in str(warning.message)
        for warning in caught
    ), [str(warning.message) for warning in caught]


@pytest.mark.parametrize("shuffle", [True, False])
def test_repartition_empty_datasets(ray_start_regular_shared_2_cpus, shuffle):
    # Test repartitioning an empty dataset with shuffle=True
    num_partitions = 5
    ds_empty = ray.data.range(100).filter(lambda row: False)
    ds_repartitioned = ds_empty.repartition(num_partitions, shuffle=shuffle)

    ref_bundles = list(ds_repartitioned.iter_internal_ref_bundles())
    assert len(ref_bundles) == num_partitions
    for ref_bundle in ref_bundles:
        assert len(ref_bundle.blocks) == 1
        metadata = ref_bundle.blocks[0].metadata
        assert metadata.num_rows == 0
        assert metadata.size_bytes == 0


@pytest.mark.parametrize("streaming_repartition_first", [True, False])
@pytest.mark.parametrize("n_target_num_rows", [1, 5])
def test_streaming_repartition_write_with_operator_fusion(
    ray_start_regular_shared_2_cpus,
    tmp_path,
    disable_fallback_to_object_extension,
    streaming_repartition_first,
    n_target_num_rows,
):
    """Test that write with streaming repartition produces exact partitions
    with operator fusion.
    This test verifies:
    * StreamingRepartition and MapBatches operators are fused, with both orders
    """
    target_num_rows = 20

    def fn(batch):
        # Get number of rows from the first column (batch is a dict of column_name -> array)
        num_rows = len(batch["id"])
        assert num_rows == b_s, f"Expected batch size {b_s}, got {num_rows}"
        return batch

    # Configure shuffle strategy
    ctx = DataContext.get_current()
    ctx._shuffle_strategy = ShuffleStrategy.HASH_SHUFFLE

    num_rows = 100
    partition_col = "skewed_key"

    # Create sample data with skewed partitioning
    # 1 occurs for every 5th row (20 rows), 0 for others (80 rows)
    table = [{"id": n, partition_col: 1 if n % 5 == 0 else 0} for n in range(num_rows)]
    ds = ray.data.from_items(table)

    # Repartition by key to simulate shuffle
    ds = ds.repartition(num_blocks=2, keys=[partition_col])

    # mess up with the block size
    ds = ds.repartition(target_num_rows_per_block=30, strict=True)

    # Verify fusion of StreamingRepartition and MapBatches operators
    b_s = target_num_rows * n_target_num_rows
    if streaming_repartition_first:
        ds = ds.repartition(target_num_rows_per_block=target_num_rows, strict=True)
        ds = ds.map_batches(fn, batch_size=b_s)
    else:
        ds = ds.map_batches(fn, batch_size=b_s)
        ds = ds.repartition(target_num_rows_per_block=target_num_rows, strict=True)
    planner = create_planner()
    physical_plan, _ = planner.plan(ds._logical_plan)
    physical_plan = PhysicalOptimizer().optimize(physical_plan)
    physical_op = physical_plan.dag
    if streaming_repartition_first:
        # Not fused
        assert physical_op.name == "MapBatches(fn)"
    else:
        assert (
            physical_op.name
            == f"MapBatches(fn)->StreamingRepartition[num_rows_per_block={target_num_rows},strict=True]"
        )

    # Write output to local Parquet files partitioned by key
    ds.write_parquet(path=tmp_path, partition_cols=[partition_col])

    # Verify data can be read back correctly with expected row count
    ds_read_back = ray.data.read_parquet(str(tmp_path))
    assert (
        ds_read_back.count() == num_rows
    ), f"Expected {num_rows} total rows when reading back"

    # Verify per-partition row counts
    partition_0_ds = ray.data.read_parquet(str(tmp_path / f"{partition_col}=0"))
    partition_1_ds = ray.data.read_parquet(str(tmp_path / f"{partition_col}=1"))

    assert partition_0_ds.count() == 80, "Expected 80 rows in partition 0"
    assert partition_1_ds.count() == 20, "Expected 20 rows in partition 1"


def test_streaming_repartition_fusion_output_shape(
    ray_start_regular_shared_2_cpus,
    tmp_path,
    disable_fallback_to_object_extension,
):
    """
    When we use `map_batches -> streaming_repartition`, the output shape should be exactly the same as batch_size.
    """

    def fn(batch):
        # Get number of rows from the first column (batch is a dict of column_name -> array)
        num_rows = len(batch["id"])
        assert num_rows == 20, f"Expected batch size 20, got {num_rows}"
        return batch

    # Configure shuffle strategy
    ctx = DataContext.get_current()
    ctx._shuffle_strategy = ShuffleStrategy.HASH_SHUFFLE

    num_rows = 100
    partition_col = "skewed_key"

    # Create sample data with skewed partitioning
    # 1 occurs for every 5th row (20 rows), 0 for others (80 rows)
    table = [{"id": n, partition_col: 1 if n % 5 == 0 else 0} for n in range(num_rows)]
    ds = ray.data.from_items(table)

    # Repartition by key to simulate shuffle
    ds = ds.repartition(num_blocks=2, keys=[partition_col])

    # mess up with the block size
    ds = ds.repartition(target_num_rows_per_block=30, strict=True)

    # Verify fusion of StreamingRepartition and MapBatches operators
    ds = ds.map_batches(fn, batch_size=20)
    ds = ds.repartition(target_num_rows_per_block=20, strict=True)
    planner = create_planner()
    physical_plan, _ = planner.plan(ds._logical_plan)
    physical_plan = PhysicalOptimizer().optimize(physical_plan)
    physical_op = physical_plan.dag
    assert (
        physical_op.name
        == "MapBatches(fn)->StreamingRepartition[num_rows_per_block=20,strict=True]"
    )

    for block in ds.iter_batches(batch_size=None):
        assert len(block["id"]) == 20


@pytest.mark.parametrize(
    "num_rows,override_num_blocks_list,target_num_rows_per_block",
    [
        (128 * 4, [2, 4, 16], 128),  # testing split, exact and merge blocks
        (
            128 * 4 + 4,
            [2, 4, 16],
            128,
        ),  # Four blocks of 129 rows each, requiring rows to be merged across blocks.
    ],
)
def test_repartition_guarantee_row_num_to_be_exact(
    ray_start_regular_shared_2_cpus,
    num_rows,
    override_num_blocks_list,
    target_num_rows_per_block,
    disable_fallback_to_object_extension,
):
    """Test that repartition with target_num_rows_per_block guarantees exact row counts per block."""
    for override_num_blocks in override_num_blocks_list:
        ds = ray.data.range(num_rows, override_num_blocks=override_num_blocks)
        ds = ds.repartition(
            target_num_rows_per_block=target_num_rows_per_block,
            strict=True,
        )
        ds = ds.materialize()

        block_row_counts = [
            metadata.num_rows
            for bundle in ds.iter_internal_ref_bundles()
            for metadata in bundle.metadata
        ]
        # Assert that every block has exactly target_num_rows_per_block rows except at most one
        # block, which may have fewer rows if the total doesn't divide evenly. The smaller block
        # may appear anywhere in the output order, therefore we cannot assume it is last.
        expected_remaining_rows = num_rows % target_num_rows_per_block
        remaining_blocks = [
            c for c in block_row_counts if c != target_num_rows_per_block
        ]

        assert len(remaining_blocks) <= (1 if expected_remaining_rows > 0 else 0), (
            "Expected at most one block with a non-target row count when there is a remainder. "
            f"Found counts {block_row_counts} with target {target_num_rows_per_block}."
        )

        if expected_remaining_rows == 0:
            assert (
                not remaining_blocks
            ), f"All blocks should have exactly {target_num_rows_per_block} rows, got {block_row_counts}."
        elif remaining_blocks:
            assert remaining_blocks[0] == expected_remaining_rows, (
                f"Expected remainder block to have {expected_remaining_rows} rows, "
                f"got {remaining_blocks[0]}. Block counts: {block_row_counts}"
            )


def test_streaming_repartition_with_partial_last_block(
    ray_start_regular_shared_2_cpus, disable_fallback_to_object_extension
):
    """Test repartition with target_num_rows_per_block where last block has fewer rows.
    This test verifies:
    1. N-1 blocks have exactly target_num_rows_per_block rows
    2. Exactly one block has fewer rows, and it can appear anywhere
       in the output, StreamingRepartition does not guarantee ordering.
    """
    # Configure shuffle strategy
    ctx = DataContext.get_current()
    ctx._shuffle_strategy = ShuffleStrategy.HASH_SHUFFLE

    num_rows = 101
    target_num_rows_per_block = 20

    table = [{"id": n} for n in range(num_rows)]
    ds = ray.data.from_items(table)

    ds = ds.repartition(
        target_num_rows_per_block=target_num_rows_per_block, strict=True
    )

    ds = ds.materialize()

    block_row_counts = []
    for ref_bundle in ds.iter_internal_ref_bundles():
        for entry in ref_bundle.blocks:
            block_row_counts.append(entry.metadata.num_rows)

    assert sum(block_row_counts) == num_rows, f"Expected {num_rows} total rows"

    # Verify that all blocks have 20 rows except one block with 1 row
    # The smaller block may appear anywhere in the output order
    remainder_blocks = [c for c in block_row_counts if c != target_num_rows_per_block]
    assert (
        len(remainder_blocks) == 1
    ), f"Expected exactly one remainder block, got {block_row_counts}"
    assert remainder_blocks[0] == num_rows % target_num_rows_per_block, (
        f"Expected remainder block to have {num_rows % target_num_rows_per_block} rows, "
        f"got {remainder_blocks[0]}. Block counts: {block_row_counts}"
    )


def test_streaming_repartition_non_strict_mode(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
):
    """Test non-strict mode streaming repartition behavior.

    This test verifies:
    1. Non-strict mode produces at most 1 block < target per input block
    2. No stitching across input blocks
    """
    num_rows = 100
    target = 20

    # Create dataset with varying block sizes
    ds = ray.data.range(num_rows, override_num_blocks=10)  # 10 blocks of 10 rows each

    # Non-strict mode: should split each input block independently
    ds_non_strict = ds.repartition(target_num_rows_per_block=target, strict=False)
    ds_non_strict = ds_non_strict.materialize()

    # Collect block row counts
    block_row_counts = [
        metadata.num_rows
        for bundle in ds_non_strict.iter_internal_ref_bundles()
        for metadata in bundle.metadata
    ]

    # Verify non-strict mode behavior: no stitching across input blocks
    # For non-strict mode with input blocks of 10 rows and target of 20:
    # Each input block (10 rows) should produce exactly 1 block of 10 rows
    # (since 10 < 20, no splitting needed, and no stitching with other blocks)
    assert sum(block_row_counts) == num_rows, f"Expected {num_rows} total rows"
    assert (
        len(block_row_counts) == 10
    ), f"Expected 10 blocks, got {len(block_row_counts)}"
    assert all(
        count == 10 for count in block_row_counts
    ), f"Expected all blocks to have 10 rows (no stitching), got {block_row_counts}"


@pytest.mark.parametrize("batch_size", [30, 35, 45])
def test_streaming_repartition_fusion_non_strict(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
    batch_size,
):
    """Test that non-strict mode can fuse with any batch_size.

    This test verifies:
    1. MapBatches -> StreamingRepartition(strict=False) can fuse regardless of batch_size
    """
    num_rows = 100
    target = 20

    def fn(batch):
        # Just pass through, but verify we got data
        assert len(batch["id"]) > 0, "Batch should not be empty"
        return batch

    # Create dataset with 10 blocks (10 rows each) to ensure varied input block sizes
    ds = ray.data.range(num_rows, override_num_blocks=10)

    # Non-strict mode should fuse even when batch_size % target != 0
    ds = ds.map_batches(fn, batch_size=batch_size)
    ds = ds.repartition(target_num_rows_per_block=target, strict=False)

    # Verify fusion happened
    planner = create_planner()
    physical_plan, _ = planner.plan(ds._logical_plan)
    physical_plan = PhysicalOptimizer().optimize(physical_plan)
    physical_op = physical_plan.dag

    assert (
        f"MapBatches(fn)->StreamingRepartition[num_rows_per_block={target},strict=False]"
        in physical_op.name
    ), (
        f"Expected fusion for batch_size={batch_size}, target={target}, "
        f"but got operator name: {physical_op.name}"
    )

    # Verify correctness: count total rows and verify output block sizes
    assert ds.count() == num_rows, f"Expected {num_rows} rows"

    # In non-strict mode, blocks are NOT guaranteed to be exactly target size
    # because no stitching happens across input blocks from map_batches.
    # Just verify that data is preserved correctly.
    result = sorted([row["id"] for row in ds.take_all()])
    expected = list(range(num_rows))
    assert result == expected, "Data should be preserved correctly after fusion"


def _block_metadata(ds):
    return [m for bundle in ds.iter_internal_ref_bundles() for m in bundle.metadata]


# `ray.data.range` rows are one int64, 8 bytes each.
@pytest.mark.parametrize(
    "num_rows, num_input_blocks, target_num_bytes_per_block, expected_block_rows",
    [
        # 100 blocks of 80 bytes combine into blocks of 800 bytes.
        pytest.param(1000, 100, 800, [100] * 10, id="combine"),
        # One block of 8000 bytes splits into blocks of 800 bytes.
        pytest.param(1000, 1, 800, [100] * 10, id="split"),
        # Each block of 2000 bytes splits into two blocks of 800 bytes and a
        # 400-byte remainder.
        pytest.param(1000, 4, 800, [100] * 8 + [50] * 4, id="split_with_remainders"),
        # A target smaller than a row puts each row in a block of its own.
        pytest.param(20, 2, 1, [1] * 20, id="tiny_target"),
        # A target larger than the dataset combines it into one block.
        pytest.param(1000, 10, 10 * 1024**3, [1000], id="huge_target"),
    ],
)
def test_repartition_target_num_bytes_per_block(
    ray_start_regular_shared_2_cpus,
    num_rows,
    num_input_blocks,
    target_num_bytes_per_block,
    expected_block_rows,
    disable_fallback_to_object_extension,
):
    ds = (
        ray.data.range(num_rows, override_num_blocks=num_input_blocks)
        .repartition(target_num_bytes_per_block=target_num_bytes_per_block)
        .materialize()
    )

    assert sorted(m.num_rows for m in _block_metadata(ds)) == sorted(
        expected_block_rows
    )
    assert sorted(row["id"] for row in ds.take_all()) == list(range(num_rows))


def test_repartition_target_num_bytes_per_block_mixed_row_sizes(
    ray_start_regular_shared_2_cpus,
    disable_fallback_to_object_extension,
):
    """Blocks whose rows differ in size combine by bytes, not by rows.

    The repartition must also stay a separate operator from the map before it:
    fused into the map tasks, it couldn't combine the blocks of different tasks.
    """
    target = 4000

    def add_payload(batch):
        # Blocks alternate between rows of 10-byte and 100-byte strings.
        width = 10 if batch["id"][0] % 20 == 0 else 100
        return {"id": batch["id"], "payload": np.full(len(batch["id"]), "x" * width)}

    mapped = ray.data.range(400, override_num_blocks=40).map_batches(
        add_payload, batch_size=None
    )
    input_sizes = [m.size_bytes for m in _block_metadata(mapped.materialize())]
    # No input block reaches half the target, so the repartition splits none.
    assert max(input_sizes) < target / 2

    ds = mapped.repartition(target_num_bytes_per_block=target).materialize()

    sizes = sorted(m.size_bytes for m in _block_metadata(ds))
    # Only the block built from the leftover inputs can be under the target.
    assert all(target <= size < 1.5 * target for size in sizes[1:]), sizes
    assert sorted(row["id"] for row in ds.take_all()) == list(range(400))


def test_repartition_target_num_bytes_per_block_with_target_max_block_size(
    ray_start_regular_shared_2_cpus,
    restore_data_context,
    disable_fallback_to_object_extension,
):
    # The read cuts its output at 800 bytes, 100 rows.
    restore_data_context.target_max_block_size = 800
    ds = ray.data.range(1000, override_num_blocks=1).repartition(
        target_num_bytes_per_block=4000
    )

    # The byte target, not `target_max_block_size`, sizes the repartition's blocks.
    assert sorted(m.num_rows for m in _block_metadata(ds.materialize())) == [500, 500]

    # An operation after the repartition still cuts at `target_max_block_size`.
    ds = ds.map_batches(lambda batch: batch, batch_size=None)
    assert sorted(m.num_rows for m in _block_metadata(ds.materialize())) == [100] * 10


@pytest.mark.parametrize("ignored_kwargs", [{"keys": ["id"]}, {"sort": True}])
def test_repartition_target_num_bytes_per_block_warns_on_ignored_args(
    ray_start_regular_shared_2_cpus,
    ignored_kwargs,
    disable_fallback_to_object_extension,
):
    (arg,) = ignored_kwargs
    with pytest.warns(
        UserWarning, match=f"`{arg}` is ignored when `target_num_bytes_per_block`"
    ):
        ray.data.range(10).repartition(target_num_bytes_per_block=80, **ignored_kwargs)


@pytest.mark.timeout(60)
@pytest.mark.parametrize(
    "target_kwargs",
    [{"target_num_rows_per_block": 8}, {"target_num_bytes_per_block": 64}],
)
def test_streaming_repartition_empty_dataset(
    ray_start_regular_shared_2_cpus,
    target_kwargs,
    disable_fallback_to_object_extension,
):
    """Test streaming repartition with empty dataset (0 rows).

    This test reproduces the scenario where:
    1. Upstream produces empty results (e.g., filter, map, etc.)
    2. Repartition with a row or byte target is applied

    The test ensures that operation completes without hanging.
    Previously, empty bundles would get stuck in _pending_bundles.
    """
    # Create empty dataset via filter, then repartition
    ds = ray.data.range(10).filter(lambda x: x["id"] > 100).repartition(**target_kwargs)

    # Verify dataset is empty
    assert ds.count() == 0, "Expected empty dataset"


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
