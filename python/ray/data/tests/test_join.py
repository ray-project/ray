from typing import Optional
from unittest.mock import patch

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

import ray
from ray.data._internal.logical.operators import Join, JoinType
from ray.data._internal.util import MiB, rows_same
from ray.data.context import DataContext, ShuffleStrategy
from ray.data.dataset import Dataset
from ray.data.expressions import col, lit
from ray.exceptions import RayTaskError
from ray.tests.conftest import *  # noqa


@pytest.fixture(
    autouse=True,
    params=[
        (ShuffleStrategy.HASH_SHUFFLE, False),
        (ShuffleStrategy.SHUFFLE_V2, False),
        (ShuffleStrategy.SHUFFLE_V2, True),
    ],
    ids=["shufflev1", "shufflev2", "shufflev2disk"],
)
def hash_shuffle_version(request, restore_data_context):
    """Run every join test on v1 (old actor-based), v2 (object-store), and v2
    disk-based (file-transport) shuffle."""
    strategy, use_disk = request.param
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = strategy
    ctx.use_disk_based_hash_shuffle = use_disk
    if strategy == ShuffleStrategy.SHUFFLE_V2:
        # One map task per input bundle, so reducers see multiple shards per
        # partition (the default batching folds small test data into one mapper).
        ctx.shuffle_input_batch_bytes = 0
    return strategy


@pytest.mark.parametrize(
    "num_rows_left,num_rows_right,partition_size_hint",
    [
        (32, 32, 1 * MiB),
        (32, 16, None),
        (16, 32, None),
        # "Degenerate" cases with mostly empty partitions
        (32, 1, None),
        (1, 32, None),
    ],
)
def test_simple_inner_join(
    ray_start_regular_shared_2_cpus,
    num_rows_left: int,
    num_rows_right: int,
    partition_size_hint: Optional[int],
):
    # NOTE: We override max-block size to make sure that in cases when a partition
    #       size hint is not provided, we're not over-estimating amount of memory
    #       required for the aggregators
    DataContext.get_current().target_max_block_size = 1 * MiB

    doubles = ray.data.range(num_rows_left).map(
        lambda row: {"id": row["id"], "double": int(row["id"]) * 2}
    )

    squares = ray.data.range(num_rows_right).map(
        lambda row: {"id": row["id"], "square": int(row["id"]) ** 2}
    )

    doubles_pd = doubles.to_pandas()
    squares_pd = squares.to_pandas()

    # Join using Pandas (to assert against)
    expected_pd = doubles_pd.join(squares_pd.set_index("id"), on="id", how="inner")
    expected_pd_sorted = expected_pd.sort_values(by=["id"]).reset_index(drop=True)

    # Join using Ray Data
    joined: Dataset = doubles.join(
        squares,
        join_type="inner",
        num_partitions=16,
        on=("id",),
        partition_size_hint=partition_size_hint,
    )

    # TODO use native to_pandas() instead
    joined_pd = pd.DataFrame(joined.take_all())

    # Sort resulting frame and reset index (to be able to compare with expected one)
    joined_pd_sorted = joined_pd.sort_values(by=["id"]).reset_index(drop=True)
    expected_pd_sorted = expected_pd_sorted.astype(joined_pd_sorted.dtypes.to_dict())

    pd.testing.assert_frame_equal(expected_pd_sorted, joined_pd_sorted)


@pytest.mark.parametrize(
    "join_type",
    [
        "left_outer",
        "right_outer",
        "left_semi",
        "right_semi",
        "left_anti",
        "right_anti",
    ],
)
@pytest.mark.parametrize(
    "num_rows_left,num_rows_right",
    [
        (32, 32),
        (32, 16),
        (16, 32),
        # "Degenerate" cases with mostly empty partitions
        (1, 32),
        (32, 1),
    ],
)
def test_simple_left_right_outer_semi_anti_join(
    ray_start_regular_shared_2_cpus,
    join_type,
    num_rows_left,
    num_rows_right,
):
    # NOTE: We override max-block size to make sure that in cases when a partition
    #       size hint is not provided, we're not over-estimating amount of memory
    #       required for the aggregators
    DataContext.get_current().target_max_block_size = 1 * MiB

    doubles = ray.data.range(num_rows_left).map(
        lambda row: {"id": row["id"], "double": int(row["id"]) * 2}
    )

    squares = ray.data.range(num_rows_right).map(
        lambda row: {"id": row["id"], "square": int(row["id"]) ** 2}
    )

    doubles_pd = doubles.to_pandas()
    squares_pd = squares.to_pandas()

    # Join using Pandas (to assert against)
    if join_type == "left_outer":
        expected_pd = doubles_pd.join(
            squares_pd.set_index("id"), on="id", how="left"
        ).reset_index(drop=True)
    elif join_type == "right_outer":
        expected_pd = (
            doubles_pd.set_index("id")
            .join(squares_pd, on="id", how="right")
            .reset_index(drop=True)
        )
    elif join_type == "left_semi":
        # Left semi: left rows that have matches in right (left columns only)
        merged = doubles_pd.merge(squares_pd, on="id", how="inner")
        expected_pd = merged[["id", "double"]].drop_duplicates().reset_index(drop=True)
    elif join_type == "right_semi":
        # Right semi: right rows that have matches in left (right columns only)
        merged = doubles_pd.merge(squares_pd, on="id", how="inner")
        expected_pd = merged[["id", "square"]].drop_duplicates().reset_index(drop=True)
    elif join_type == "left_anti":
        # Left anti: left rows that don't have matches in right
        merged = doubles_pd.merge(squares_pd, on="id", how="left", indicator=True)
        expected_pd = merged[merged["_merge"] == "left_only"][
            ["id", "double"]
        ].reset_index(drop=True)
    elif join_type == "right_anti":
        # Right anti: right rows that don't have matches in left
        merged = doubles_pd.merge(squares_pd, on="id", how="right", indicator=True)
        expected_pd = merged[merged["_merge"] == "right_only"][
            ["id", "square"]
        ].reset_index(drop=True)
    else:
        raise ValueError(f"Unsupported join type: {join_type}")

    # Join using Ray Data
    joined: Dataset = doubles.join(
        squares,
        join_type=join_type,
        num_partitions=16,
        on=("id",),
    )

    joined_pd = pd.DataFrame(joined.take_all())

    # Handle empty results from Ray Data which may not preserve schema
    if len(joined_pd) == 0 and len(expected_pd) == 0:
        pass
    else:
        # Sort resulting frame and reset index (to be able to compare with expected one)
        joined_pd_sorted = joined_pd.sort_values(by=["id"]).reset_index(drop=True)
        expected_pd_sorted = expected_pd.sort_values(by=["id"]).reset_index(drop=True)
        expected_pd_sorted = expected_pd_sorted.astype(
            joined_pd_sorted.dtypes.to_dict()
        )

        pd.testing.assert_frame_equal(expected_pd_sorted, joined_pd_sorted)


@pytest.mark.parametrize(
    "num_rows_left,num_rows_right",
    [
        (32, 32),
        (32, 16),
        (16, 32),
        # # "Degenerate" cases with mostly empty partitions
        (1, 32),
        (32, 1),
    ],
)
def test_simple_full_outer_join(
    ray_start_regular_shared_2_cpus,
    num_rows_left,
    num_rows_right,
):
    # NOTE: We override max-block size to make sure that in cases when a partition
    #       size hint is not provided, we're not over-estimating amount of memory
    #       required for the aggregators
    DataContext.get_current().target_max_block_size = 1 * MiB

    doubles = ray.data.range(num_rows_left).map(
        lambda row: {"id": row["id"], "double": int(row["id"]) * 2}
    )

    squares = ray.data.range(num_rows_right).map(
        lambda row: {"id": row["id"] + num_rows_left, "square": int(row["id"]) ** 2}
    )

    doubles_pd = doubles.to_pandas()
    squares_pd = squares.to_pandas()

    # Join using Pandas (to assert against)
    expected_pd = doubles_pd.join(
        squares_pd.set_index("id"), on="id", how="outer"
    ).reset_index(drop=True)

    # Join using Ray Data
    joined: Dataset = doubles.join(
        squares,
        join_type="full_outer",
        num_partitions=16,
        on=("id",),
        # NOTE: We override this to reduce hardware requirements
        #       for every aggregator (by default requiring 1 logical CPU)
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )

    joined_pd = pd.DataFrame(joined.take_all())

    # Handle empty results from Ray Data which may not preserve schema
    if len(joined_pd) == 0 and len(expected_pd) == 0:
        pass
    else:
        # Sort resulting frame and reset index (to be able to compare with expected one)
        joined_pd_sorted = joined_pd.sort_values(by=["id"]).reset_index(drop=True)
        expected_pd_sorted = expected_pd.sort_values(by=["id"]).reset_index(drop=True)
        expected_pd_sorted = expected_pd_sorted.astype(
            joined_pd_sorted.dtypes.to_dict()
        )

        pd.testing.assert_frame_equal(expected_pd_sorted, joined_pd_sorted)


@pytest.mark.parametrize("left_suffix", [None, "_left"])
@pytest.mark.parametrize("right_suffix", [None, "_right"])
def test_simple_self_join(ray_start_regular_shared_2_cpus, left_suffix, right_suffix):
    # NOTE: We override max-block size to make sure that in cases when a partition
    #       size hint is not provided, we're not over-estimating amount of memory
    #       required for the aggregators
    DataContext.get_current().target_max_block_size = 1 * MiB

    doubles = ray.data.range(100).map(
        lambda row: {"id": row["id"], "double": int(row["id"]) * 2}
    )

    doubles_pd = doubles.to_pandas()

    # Self-join
    joined: Dataset = doubles.join(
        doubles,
        join_type="inner",
        num_partitions=16,
        on=("id",),
        left_suffix=left_suffix,
        right_suffix=right_suffix,
        # NOTE: We override this to reduce hardware requirements
        #       for every aggregator (by default requiring 1 logical CPU)
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )

    if left_suffix is None and right_suffix is None:
        with pytest.raises(RayTaskError) as exc_info:
            joined.count()

        assert "Left and right columns suffixes cannot be both None" in str(
            exc_info.value.cause
        )
    else:
        joined_pd = joined.to_pandas()

        # Join using Pandas (to assert against)
        expected_pd = doubles_pd.join(
            doubles_pd.set_index("id"),
            on="id",
            how="inner",
            lsuffix=left_suffix,
            rsuffix=right_suffix,
        ).reset_index(drop=True)

        assert rows_same(expected_pd, joined_pd), "Expected contents to be same"


def test_invalid_join_config(ray_start_regular_shared_2_cpus):
    ds = ray.data.range(32)

    with pytest.raises(ValueError) as exc_info:
        ds.join(
            ds,
            "inner",
            num_partitions=16,
            on="id",  # has to be tuple/list
            validate_schemas=True,
        )

    assert str(exc_info.value) == "Expected tuple or list as `on` (got str)"

    with pytest.raises(ValueError) as exc_info:
        ds.join(
            ds,
            "inner",
            num_partitions=16,
            on=("id",),
            right_on="id",  # has to be tuple/list
            validate_schemas=True,
        )

    assert str(exc_info.value) == "Expected tuple or list as `right_on` (got str)"


@pytest.mark.parametrize("join_type", [jt for jt in JoinType])  # noqa: C416
def test_invalid_join_not_matching_key_columns(
    ray_start_regular_shared_2_cpus, join_type
):
    # Case 1: Check on missing key column
    empty_ds = ray.data.range(0)

    non_empty_ds = ray.data.range(32)

    with pytest.raises(ValueError) as exc_info:
        empty_ds.join(
            non_empty_ds,
            join_type,
            num_partitions=16,
            on=("id",),
            validate_schemas=True,
        )

    assert (
        str(exc_info.value)
        == "Key columns are expected to be present and have the same types in both "
        "left and right operands of the join operation: left has None, but right "
        "has Column  Type\n------  ----\nid      int64"
    )

    # Case 2: Check mismatching key column
    id_int_type_ds = ray.data.range(32).map(lambda row: {"id": int(row["id"])})

    id_float_type_ds = ray.data.range(32).map(lambda row: {"id": float(row["id"])})

    with pytest.raises(ValueError) as exc_info:
        id_int_type_ds.join(
            id_float_type_ds,
            join_type,
            num_partitions=16,
            on=("id",),
            validate_schemas=True,
        )

    assert (
        str(exc_info.value)
        == "Key columns are expected to be present and have the same types in both "
        "left and right operands of the join operation: left has "
        "Column  Type\n------  ----\nid      int64, but right has "
        "Column  Type\n------  ----\nid      double"
    )


@pytest.mark.parametrize(
    "right_items, expected_error",
    [
        ([{"right_id": 1, "right_value": "b"}], None),
        ([{"other": 1, "right_value": "b"}], ValueError),
        ([{"right_id": "1", "right_value": "b"}], ValueError),
    ],
)
def test_validate_schemas_asymmetric_join_keys(
    ray_start_regular_shared_2_cpus, right_items, expected_error
):
    left = ray.data.from_items([{"left_id": 1, "left_value": "a"}])
    right = ray.data.from_items(right_items)

    if expected_error is not None:
        with pytest.raises(expected_error, match="Key columns are expected"):
            left.join(
                right,
                join_type="inner",
                num_partitions=1,
                on=("left_id",),
                right_on=("right_id",),
                validate_schemas=True,
            )
    else:
        left.join(
            right,
            join_type="inner",
            num_partitions=1,
            on=("left_id",),
            right_on=("right_id",),
            validate_schemas=True,
        )


def test_validate_schemas_multi_key_uses_join_key_order(
    ray_start_regular_shared_2_cpus,
):
    left = ray.data.from_items([{"a": 1, "b": "x"}])
    right = ray.data.from_items([{"b": "x", "a": 1}])

    left.join(
        right,
        join_type="inner",
        num_partitions=1,
        on=("b", "a"),
        right_on=("b", "a"),
        validate_schemas=True,
    )


@pytest.mark.parametrize(
    "on, right_on",
    [
        (("a", "a"), ("a", "b")),
        (("a", "b"), ("a", "a")),
    ],
)
def test_validate_schemas_rejects_duplicate_join_keys(
    ray_start_regular_shared_2_cpus,
    on,
    right_on,
):
    left = ray.data.from_items([{"a": 1, "b": 7}])
    right = ray.data.from_items([{"a": 1, "b": 1}])

    with pytest.raises(ValueError, match="Join key columns must be unique"):
        left.join(
            right,
            join_type="inner",
            num_partitions=2,
            on=on,
            right_on=right_on,
            validate_schemas=True,
        )


@pytest.mark.parametrize("join_type", ["left_anti", "right_anti"])
def test_anti_join_no_matches(
    ray_start_regular_shared_2_cpus,
    join_type,
):
    """Test anti-join when there are no matches - should return all rows from respective side"""
    DataContext.get_current().target_max_block_size = 1 * MiB

    doubles = ray.data.range(32).map(
        lambda row: {"id": row["id"], "double": int(row["id"]) * 2}
    )

    # Create squares with completely different keys
    squares = ray.data.range(32).map(
        lambda row: {"id": row["id"] + 100, "square": int(row["id"]) ** 2}
    )

    # Anti-join should return all rows from respective side
    joined: Dataset = doubles.join(
        squares,
        join_type=join_type,
        num_partitions=4,
        on=("id",),
    )

    joined_pd = pd.DataFrame(joined.take_all())

    if join_type == "left_anti":
        expected_pd = doubles.to_pandas()
    else:  # right_anti
        expected_pd = squares.to_pandas()

    # Should get all rows from the respective table
    joined_pd_sorted = joined_pd.sort_values(by=["id"]).reset_index(drop=True)
    expected_pd_sorted = expected_pd.sort_values(by=["id"]).reset_index(drop=True)
    expected_pd_sorted = expected_pd_sorted.astype(joined_pd_sorted.dtypes.to_dict())

    pd.testing.assert_frame_equal(expected_pd_sorted, joined_pd_sorted)


@pytest.mark.parametrize(
    "join_type",
    [
        "inner",
        "left_outer",
        "right_outer",
        "full_outer",
        "left_semi",
        "right_semi",
        "left_anti",
        "right_anti",
    ],
)
@pytest.mark.parametrize("empty_side", ["left", "right"])
def test_join_with_unknown_schema_empty_side(
    ray_start_regular_shared_2_cpus,
    hash_shuffle_version,
    join_type,
    empty_side,
):
    if hash_shuffle_version != ShuffleStrategy.SHUFFLE_V2:
        pytest.skip("Unknown-schema empty-side handling is specific to shuffle V2")

    non_empty = ray.data.from_items([{"id": 1, "value": "a"}, {"id": 2, "value": "b"}])
    unknown_schema_empty = ray.data.range(0).map_batches(lambda batch: batch)

    if empty_side == "left":
        left, right = unknown_schema_empty, non_empty
    else:
        left, right = non_empty, unknown_schema_empty

    result = left.join(
        right,
        join_type=join_type,
        on=("id",),
        num_partitions=1,
    ).take_all()

    preserves_non_empty_side = (
        join_type == "full_outer"
        or join_type in ("left_outer", "left_anti")
        and empty_side == "right"
        or join_type in ("right_outer", "right_anti")
        and empty_side == "left"
    )
    expected = (
        [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]
        if preserves_non_empty_side
        else []
    )
    assert sorted(result, key=lambda row: row["id"]) == expected


@pytest.mark.parametrize("join_type", ["left_anti", "right_anti"])
def test_anti_join_all_matches(
    ray_start_regular_shared_2_cpus,
    join_type,
):
    """Test anti-join when all rows match - should return empty result"""
    DataContext.get_current().target_max_block_size = 1 * MiB

    doubles = ray.data.range(32).map(
        lambda row: {"id": row["id"], "double": int(row["id"]) * 2}
    )

    squares = ray.data.range(32).map(
        lambda row: {"id": row["id"], "square": int(row["id"]) ** 2}
    )

    # Anti-join should return no rows since all keys match
    joined: Dataset = doubles.join(
        squares,
        join_type=join_type,
        num_partitions=4,
        on=("id",),
    )

    joined_pd = pd.DataFrame(joined.take_all())

    # Should get empty result
    assert len(joined_pd) == 0


@pytest.mark.parametrize("join_type", ["left_anti", "right_anti"])
def test_anti_join_multi_key(
    ray_start_regular_shared_2_cpus,
    join_type,
):
    """Test anti-join with multiple join keys"""
    DataContext.get_current().target_max_block_size = 1 * MiB

    # Create left dataset using ray.data.range for consistency
    left_ds = ray.data.range(32).map(
        lambda row: {
            "id": row["id"],
            "oddness": row["id"] % 2,  # Even
            "10x": row["id"] * 10,
        }
    )

    # Create right dataset with partial matches (16 vs 32 for partial overlap)
    right_ds = ray.data.range(16).map(
        lambda row: {
            "id": row["id"] % 2,
            "oddness": row["id"] % 2 + 1,  # odd
            "100x": row["id"] * 100,
        }
    )

    # Anti-join should return rows that don't have matching key1,key2 in the other dataset
    joined: Dataset = left_ds.join(
        right_ds,
        join_type=join_type,
        num_partitions=4,
        on=("id", "oddness"),
    )

    joined_pd = pd.DataFrame(joined.take_all())

    # Create expected data for pandas comparison
    left_pd = left_ds.to_pandas()
    right_pd = right_ds.to_pandas()

    # Calculate expected result using pandas
    if join_type == "left_anti":
        expected_cols = ["id", "oddness", "10x"]

        merged = left_pd.merge(
            right_pd, on=["id", "oddness"], how="left", indicator=True
        )
        expected_pd = merged[merged["_merge"] == "left_only"][expected_cols]
    else:
        expected_cols = ["id", "oddness", "100x"]

        merged = left_pd.merge(
            right_pd, on=["id", "oddness"], how="right", indicator=True
        )
        expected_pd = merged[merged["_merge"] == "right_only"][expected_cols]

    # Sort resulting frames and reset index (to be able to compare with expected one)
    expected_pd_sorted = expected_pd.sort_values(by=expected_cols).reset_index(
        drop=True
    )
    joined_pd_sorted = joined_pd.sort_values(by=expected_cols).reset_index(drop=True)
    expected_pd_sorted = expected_pd_sorted.astype(joined_pd_sorted.dtypes.to_dict())

    pd.testing.assert_frame_equal(expected_pd_sorted, joined_pd_sorted)


# Helper functions to reduce test code bloat
def _assert_columns_match(result, expected_columns):
    """Assert that result has the expected column schema."""
    actual_columns = set(result[0].keys())
    assert actual_columns == expected_columns


def _assert_list_values(result_by_id, expected_values):
    """Assert list column values match expected values."""
    for row_id, expected_list in expected_values.items():
        assert result_by_id[row_id]["list_col"] == expected_list


def _assert_tensor_values(result_by_id, expected_values):
    """Assert tensor column values match expected tensor data."""
    for row_id, expected_tensor in expected_values.items():
        assert np.array_equal(result_by_id[row_id]["tensor_col"], expected_tensor)


def _assert_none_values(result_by_id, none_checks):
    """Assert that specified columns are None for specified row IDs."""
    for row_id, columns in none_checks.items():
        for column in columns:
            assert result_by_id[row_id][column] is None


def _assert_scalar_values(result_by_id, expected_values):
    """Assert scalar column values match expected values."""
    for row_id, column_values in expected_values.items():
        for column, expected_value in column_values.items():
            assert result_by_id[row_id][column] == expected_value


def test_should_not_index_empty_schema_tables():
    import pyarrow as pa

    from ray.data._internal.execution.operators.join import _should_index_side

    supported_table = pa.table({"id": pa.array([1])})
    unsupported_table = pa.table({"unsupported": pa.array([[1]])})
    empty_schema_table = pa.table({})

    assert not _should_index_side(
        "left", empty_schema_table, unsupported_table, JoinType.LEFT_OUTER
    )
    assert not _should_index_side(
        "left", supported_table, empty_schema_table, JoinType.LEFT_OUTER
    )
    assert _should_index_side(
        "left", supported_table, unsupported_table, JoinType.LEFT_OUTER
    )


@pytest.mark.parametrize(
    "join_type",
    [
        "inner",
        "left_outer",
        "right_outer",
        "full_outer",
        "left_semi",
        "right_semi",
        "left_anti",
        "right_anti",
    ],
)
def test_join_with_unjoinable_non_key_columns(
    ray_start_regular_shared_2_cpus, join_type
):
    """Test that joins work correctly when non-key columns have unjoinable types."""
    # Left dataset with joinable key but unjoinable non-key columns

    # Create test data - centralized for clarity and maintainability
    list_data = [
        [1, 2, 3],  # list for id=0
        [4, 5, 6],  # list for id=1
        [7, 8, 9],  # list for id=2
    ]

    tensor_data = [
        np.array([[1.0, 2.0], [3.0, 4.0]], dtype=np.float32),  # 2x2 tensor for id=0
        np.array([[5.0, 6.0], [7.0, 8.0]], dtype=np.float32),  # 2x2 tensor for id=1
        np.array([[9.0, 10.0], [11.0, 12.0]], dtype=np.float32),  # 2x2 tensor for id=2
    ]

    scalar_data = ["a", "b", "c"]  # scalar data for id=0,1,2

    left_ds = ray.data.from_items(
        [
            {
                "id": 0,
                "list_col": list_data[0],
                "tensor_col": tensor_data[0],
                "data": scalar_data[0],
            },
            {
                "id": 1,
                "list_col": list_data[1],
                "tensor_col": tensor_data[1],
                "data": scalar_data[1],
            },
            {
                "id": 2,
                "list_col": list_data[2],
                "tensor_col": tensor_data[2],
                "data": scalar_data[2],
            },
        ]
    )

    # Right dataset with joinable key and columns
    # ids: 0, 1, 3 (so id=2 from left won't match, id=3 from right won't match)
    right_ds = ray.data.from_items(
        [
            {"id": 0, "value": "x", "score": 10},
            {"id": 1, "value": "y", "score": 20},
            {"id": 3, "value": "z", "score": 30},
        ]
    )

    # Verify the join worked and includes unjoinable columns
    joined = left_ds.join(right_ds, join_type=join_type, on=("id",), num_partitions=2)
    result = joined.take_all()
    result_by_id = {row["id"]: row for row in result}

    # Basic validation - join should succeed with unjoinable non-key columns
    if join_type == "inner":
        # Should have 2 rows (id=0 and id=1 match)
        assert len(result) == 2
        # Verify unjoinable columns are preserved
        _assert_list_values(result_by_id, {i: list_data[i] for i in [0, 1]})
        _assert_tensor_values(result_by_id, {i: tensor_data[i] for i in [0, 1]})

    elif join_type == "left_outer":
        # Should have 3 rows (all from left: id=0, 1, 2)
        assert len(result) == 3
        # All left unjoinable columns preserved
        _assert_list_values(result_by_id, {i: list_data[i] for i in [0, 1, 2]})
        _assert_tensor_values(result_by_id, {i: tensor_data[i] for i in [0, 1, 2]})
        # Unmatched left row (id=2) should have None for right columns
        _assert_none_values(result_by_id, {2: ["value"]})

    elif join_type == "right_outer":
        # Should have 3 rows (all from right: id=0, 1, 3)
        assert len(result) == 3
        # Matched rows should have unjoinable columns from left
        _assert_list_values(result_by_id, {i: list_data[i] for i in [0, 1]})
        _assert_tensor_values(result_by_id, {i: tensor_data[i] for i in [0, 1]})
        _assert_scalar_values(result_by_id, {3: {"value": "z"}})
        # Unmatched right row (id=3) should have None for left unjoinable columns
        _assert_none_values(result_by_id, {3: ["list_col", "tensor_col"]})

    elif join_type == "full_outer":
        # Should have 4 rows (all from both sides: id=0, 1, 2, 3)
        assert len(result) == 4
        # Matched rows (id=0, 1) should have data from both sides
        _assert_list_values(result_by_id, {i: list_data[i] for i in [0, 1, 2]})
        _assert_tensor_values(result_by_id, {i: tensor_data[i] for i in [0, 1, 2]})
        _assert_scalar_values(
            result_by_id,
            {
                0: {"value": "x"},
                1: {"value": "y"},
                2: {"data": scalar_data[2]},
                3: {"value": "z", "score": 30},
            },
        )
        # Unmatched rows should have None for columns from the other side
        _assert_none_values(
            result_by_id, {2: ["value", "score"], 3: ["list_col", "tensor_col", "data"]}
        )

    elif join_type == "left_semi":
        # Should return left rows that have matches in right (id=0, 1)
        assert len(result) == 2
        _assert_columns_match(result, {"id", "list_col", "tensor_col", "data"})
        _assert_list_values(result_by_id, {i: list_data[i] for i in [0, 1]})
        _assert_tensor_values(result_by_id, {i: tensor_data[i] for i in [0, 1]})

    elif join_type == "left_anti":
        # Should return left rows that DON'T have matches in right (id=2)
        assert len(result) == 1
        _assert_columns_match(result, {"id", "list_col", "tensor_col", "data"})
        _assert_list_values(result_by_id, {2: list_data[2]})
        _assert_tensor_values(result_by_id, {2: tensor_data[2]})
        _assert_scalar_values(result_by_id, {2: {"data": scalar_data[2]}})

    elif join_type == "right_semi":
        # Should return right rows that have matches in left (id=0, 1)
        assert len(result) == 2
        _assert_columns_match(result, {"id", "value", "score"})
        _assert_scalar_values(result_by_id, {0: {"value": "x"}, 1: {"value": "y"}})

    elif join_type == "right_anti":
        # Should return right rows that DON'T have matches in left (id=3)
        assert len(result) == 1
        _assert_columns_match(result, {"id", "value", "score"})
        _assert_scalar_values(result_by_id, {3: {"value": "z", "score": 30}})

    # For outer joins, ensure unjoinable columns are present
    if join_type in ["inner", "left_outer", "right_outer", "full_outer"]:
        _assert_columns_match(
            result, {"id", "list_col", "tensor_col", "data", "value", "score"}
        )


@pytest.mark.parametrize(
    "join_type,filter_side,should_push",
    [
        ("inner", "left", True),
        ("inner", "right", True),
        ("left_outer", "left", True),
        ("left_outer", "right", False),
    ],
    ids=["inner_left", "inner_right", "left_outer_left", "left_outer_right"],
)
def test_join_with_predicate_pushdown(
    ray_start_regular_shared_2_cpus, join_type, filter_side, should_push
):
    """Test that predicate pushdown works correctly with different join types.

    Filters on single-side predicates should push past the join when appropriate:
    - Inner join: can push to either side
    - Left outer: can push to left (preserved) side only
    - Right outer: can push to right (preserved) side only
    """
    from ray.data._internal.logical.optimizers import LogicalOptimizer
    from ray.data._internal.util import MiB
    from ray.data.expressions import col

    DataContext.get_current().target_max_block_size = 1 * MiB

    # Create datasets directly without map to allow filter pushdown through join
    # Both have ids 0-31 with different value columns
    left_data = [{"id": i, "left_val": i * 10} for i in range(32)]
    right_data = [{"id": i, "right_val": i * 100} for i in range(32)]

    left_ds = ray.data.from_items(left_data)
    right_ds = ray.data.from_items(right_data)

    # Join then filter
    joined = left_ds.join(
        right_ds,
        join_type=join_type,
        num_partitions=4,
        on=("id",),
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )

    # Filter on column from specified side
    if filter_side == "left":
        filtered_ds = joined.filter(expr=col("left_val") < 100)
    else:
        filtered_ds = joined.filter(expr=col("right_val") < 1000)

    left_pd = left_ds.to_pandas()
    right_pd = right_ds.to_pandas()

    # Compute expected join result
    if join_type == "inner":
        expected_pd = left_pd.merge(right_pd, on="id", how="inner")
    elif join_type == "left_outer":
        expected_pd = left_pd.merge(right_pd, on="id", how="left")
    else:
        raise ValueError(f"Unsupported join type for this test: {join_type}")

    # Apply filter (must match what we filtered in Ray Data)
    if filter_side == "left":
        # For left-side filter, use notna() to include NaN rows from outer joins
        expected_pd = expected_pd[expected_pd["left_val"] < 100]
    else:
        # For right-side filter in outer joins, NaN values fail the comparison
        # and are filtered out (matching Ray Data behavior)
        expected_pd = expected_pd[expected_pd["right_val"] < 1000]

    actual_df = filtered_ds.to_pandas()
    expected_df = expected_pd.reset_index(drop=True)

    assert rows_same(actual_df, expected_df), (
        f"Results don't match for {join_type} join with {filter_side} filter:\n"
        f"Actual:\n{actual_df}\n\nExpected:\n{expected_df}"
    )

    # Check plan to verify pushdown behavior
    logical_plan = filtered_ds._logical_plan
    optimized_plan = LogicalOptimizer().optimize(logical_plan)
    plan_str = optimized_plan.dag.dag_str

    join_idx = plan_str.find("Join[Join]")
    filter_idx = plan_str.find("Filter[Filter(")

    if should_push:
        # Filter should be pushed before join
        assert filter_idx != -1, f"Filter should exist in plan: {plan_str}"
        assert filter_idx < join_idx, (
            f"Filter should be pushed before Join for {join_type} with {filter_side} "
            f"predicate. Plan: {plan_str}"
        )
    else:
        # Filter should remain after join
        if filter_idx != -1:
            assert filter_idx > join_idx, (
                f"Filter should stay after Join for {join_type} with {filter_side} "
                f"predicate. Plan: {plan_str}"
            )


def test_join_cross_side_column_comparison_no_pushdown(ray_start_regular_shared_2_cpus):
    """Test PR bug: comparing differently-named join keys from both sides.

    When join keys have different names on left and right
    sides (e.g., left.id and right.user_id), a predicate like col("id") > col("user_id")
    references both sides but cannot be pushed to either side alone since each side
    only has one of these columns.

    Setup:
    - Left has columns: {id, user_id, left_val} - join on "id"
    - Right has columns: {id, user_id, right_val} - join on "user_id"
    - Join: left.id = right.user_id
    - Filter: col("id") > col("user_id") (with suffixes to avoid collision)
    """
    from ray.data._internal.logical.operators import Filter, Join
    from ray.data._internal.logical.optimizers import LogicalOptimizer
    from ray.data._internal.util import MiB
    from ray.data.expressions import col
    from ray.data.tests.test_util import plan_operator_comes_before

    DataContext.get_current().target_max_block_size = 1 * MiB

    # Left: has both id and user_id as columns, joins on "id"
    left_data = [{"id": i, "user_id": i + 5, "left_val": i * 10} for i in range(10)]
    # Right: has both id and user_id as columns, joins on "user_id"
    right_data = [{"id": i + 20, "user_id": i, "right_val": i * 5} for i in range(10)]

    left_ds = ray.data.from_items(left_data)
    right_ds = ray.data.from_items(right_data)

    # Join on left.id = right.user_id (different column names used as keys)
    # Need suffixes to avoid column name collision
    joined = left_ds.join(
        right_ds,
        join_type="inner",
        num_partitions=2,
        on=("id",),
        right_on=("user_id",),
        left_suffix="_l",
        right_suffix="_r",
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )

    # Filter comparing non-join-key columns from both sides
    # left_val exists only on left, right_val exists only on right
    # Neither side can evaluate this alone
    filtered_ds = joined.filter(expr=col("left_val") > col("right_val"))

    # Verify correctness
    result = filtered_ds.take_all()
    # left.id = right.user_id means they match (both 0-9)
    # left_val = id * 10, right_val = user_id * 5 = id * 5
    # So left_val > right_val means id*10 > id*5, true for all id > 0
    assert len(result) == 9, f"Should have 9 rows (id 1-9), got {len(result)}"
    assert all(row["left_val"] > row["right_val"] for row in result)

    # Check plan: filter should NOT be pushed down (should stay after join)
    logical_plan = filtered_ds._logical_plan
    optimized_plan = LogicalOptimizer().optimize(logical_plan)

    # Filter should come AFTER Join (not pushed down)
    # Before join: left has left_val but not right_val, right has right_val but not left_val
    assert not plan_operator_comes_before(optimized_plan, Filter, Join), (
        "Filter comparing columns from both sides should NOT be pushed before Join "
        "since neither side has both columns"
    )


def _optimized_plan(ds: Dataset):
    """Optimize the never-executed plan and check re-optimizing it is a no-op
    (execution rewires the dataset's DAG to the optimized one).
    """
    from ray.data._internal.logical.optimizers import LogicalOptimizer
    from ray.data.tests.test_util import assert_plans_structurally_equal

    plan = LogicalOptimizer().optimize(ds._logical_plan)
    assert_plans_structurally_equal(LogicalOptimizer().optimize(plan), plan)
    return plan


def _assert_filter_with(op, expected_predicate) -> None:
    """Assert ``op`` is an expression Filter with exactly ``expected_predicate``."""
    from ray.data._internal.logical.operators import Filter

    assert isinstance(op, Filter), f"Expected a Filter, got {op}"
    assert op.predicate_expr is not None, f"Expected an expression Filter, got {op}"
    assert op.predicate_expr.structurally_equals(
        expected_predicate
    ), f"Expected predicate {expected_predicate!r}, got {op.predicate_expr!r}"


def _assert_num_filters(plan, expected: int) -> None:
    from ray.data._internal.logical.operators import Filter
    from ray.data.tests.test_util import get_operators_of_type

    filters = get_operators_of_type(plan, Filter)
    assert (
        len(filters) == expected
    ), f"Expected {expected} Filters in {plan.dag.dag_str}"


def _unique_key_join_inputs():
    """Left ids 0-31, right ids 0-19: left rows above 19 have no match."""
    left_ds = ray.data.from_items([{"id": i, "left_val": i * 10} for i in range(32)])
    right_ds = ray.data.from_items([{"id": i, "right_val": i * 100} for i in range(20)])
    return left_ds, right_ds


def _duplicate_key_join_inputs():
    """Both sides keyed by ``i % 4``, so each key matches 4 x 4 row pairs."""
    left_ds = ray.data.from_items([{"k": i % 4, "left_val": i} for i in range(16)])
    right_ds = ray.data.from_items([{"k": i % 4, "right_val": i} for i in range(16)])
    return left_ds, right_ds


@pytest.mark.parametrize(
    "join_type,right_pushes",
    [("inner", True), ("left_outer", False)],
    ids=["inner", "left_outer"],
)
def test_join_predicate_pushdown_splits_conjuncts(
    ray_start_regular_shared_2_cpus, join_type, right_pushes
):
    """One-sided conjuncts go to their side (if the join type allows); the rest
    stays as a residual filter above the join (#66832).
    """
    from ray.data._internal.logical.operators import Filter, Join
    from ray.data.expressions import col
    from ray.data.tests.test_util import get_operators_of_type

    left_ds, right_ds = _unique_key_join_inputs()
    joined = left_ds.join(
        right_ds,
        join_type=join_type,
        num_partitions=2,
        on=("id",),
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    left_pred = col("left_val") >= 50
    right_pred = col("right_val") < 1500
    cross_pred = (col("left_val") + col("right_val")) > 1000
    filtered_ds = joined.filter(expr=left_pred & right_pred & cross_pred)

    plan = _optimized_plan(filtered_ds)
    (join,) = get_operators_of_type(plan, Join)
    left_input, right_input = join.input_dependencies
    _assert_filter_with(left_input, left_pred)
    if right_pushes:
        _assert_filter_with(right_input, right_pred)
        residual = cross_pred
        _assert_num_filters(plan, 3)
    else:
        assert not isinstance(right_input, Filter)
        residual = right_pred & cross_pred
        _assert_num_filters(plan, 2)
    _assert_filter_with(plan.dag, residual)
    assert plan.dag.input_dependencies[0] is join

    expected_pd = left_ds.to_pandas().merge(
        right_ds.to_pandas(),
        on="id",
        how="inner" if join_type == "inner" else "left",
    )
    expected_pd = expected_pd[
        (expected_pd["left_val"] >= 50)
        & (expected_pd["right_val"] < 1500)
        & (expected_pd["left_val"] + expected_pd["right_val"] > 1000)
    ].reset_index(drop=True)
    assert len(expected_pd) == 5  # ids 10-14
    assert rows_same(filtered_ds.to_pandas(), expected_pd)


def test_join_chained_one_sided_filters_both_push(ray_start_regular_shared_2_cpus):
    """Two chained one-sided filters are fused into one two-sided AND, which is
    split again at the join so both halves push (#66832).
    """
    from ray.data._internal.logical.operators import Join
    from ray.data.expressions import col

    left_ds, right_ds = _unique_key_join_inputs()
    joined = left_ds.join(
        right_ds,
        join_type="inner",
        num_partitions=2,
        on=("id",),
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    left_pred = col("left_val") >= 50
    right_pred = col("right_val") < 1500
    filtered_ds = joined.filter(expr=left_pred).filter(expr=right_pred)

    plan = _optimized_plan(filtered_ds)
    join = plan.dag
    assert isinstance(join, Join), f"Expected no filter above the join: {plan.dag}"
    _assert_filter_with(join.input_dependencies[0], left_pred)
    _assert_filter_with(join.input_dependencies[1], right_pred)
    _assert_num_filters(plan, 2)

    expected_pd = left_ds.to_pandas().merge(right_ds.to_pandas(), on="id")
    expected_pd = expected_pd[
        (expected_pd["left_val"] >= 50) & (expected_pd["right_val"] < 1500)
    ].reset_index(drop=True)
    assert len(expected_pd) == 10  # ids 5-14
    assert rows_same(filtered_ds.to_pandas(), expected_pd)


@pytest.mark.parametrize(
    "join_type,right_derives",
    [("inner", True), ("left_outer", False)],
    ids=["inner", "left_outer"],
)
def test_join_derives_one_sided_predicates_from_disjunction(
    ray_start_regular_shared_2_cpus, join_type, right_derives
):
    """TPC-H q7 shape: the OR stays above the join, but each allowed side gets
    the weaker predicate it implies (#66832).
    """
    from ray.data._internal.logical.operators import Filter, Join
    from ray.data.expressions import col
    from ray.data.tests.test_util import get_operators_of_type

    left_ds, right_ds = _duplicate_key_join_inputs()
    joined = left_ds.join(
        right_ds,
        join_type=join_type,
        num_partitions=2,
        on=("k",),
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    predicate = ((col("left_val") == 1) & (col("right_val") == 5)) | (
        (col("left_val") == 5) & (col("right_val") == 1)
    )
    filtered_ds = joined.filter(expr=predicate)

    plan = _optimized_plan(filtered_ds)
    (join,) = get_operators_of_type(plan, Join)
    left_input, right_input = join.input_dependencies
    _assert_filter_with(left_input, (col("left_val") == 1) | (col("left_val") == 5))
    if right_derives:
        _assert_filter_with(
            right_input, (col("right_val") == 5) | (col("right_val") == 1)
        )
        _assert_num_filters(plan, 3)
    else:
        assert not isinstance(right_input, Filter)
        _assert_num_filters(plan, 2)
    _assert_filter_with(plan.dag, predicate)
    assert plan.dag.input_dependencies[0] is join

    # The derived one-sided filters alone would also let (1, 1) and (5, 5) through.
    expected_pd = left_ds.to_pandas().merge(
        right_ds.to_pandas(),
        on="k",
        how="inner" if join_type == "inner" else "left",
    )
    expected_pd = expected_pd[
        ((expected_pd["left_val"] == 1) & (expected_pd["right_val"] == 5))
        | ((expected_pd["left_val"] == 5) & (expected_pd["right_val"] == 1))
    ].reset_index(drop=True)
    assert len(expected_pd) == 2
    assert rows_same(filtered_ds.to_pandas(), expected_pd)


def test_join_no_derivation_when_a_branch_is_other_sided(
    ray_start_regular_shared_2_cpus,
):
    """``left_only | right_only`` implies nothing about either side alone."""
    from ray.data._internal.logical.operators import Filter, Join
    from ray.data.expressions import col

    left_ds, right_ds = _duplicate_key_join_inputs()
    joined = left_ds.join(
        right_ds,
        join_type="inner",
        num_partitions=2,
        on=("k",),
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    predicate = (col("left_val") == 1) | (col("right_val") == 5)
    filtered_ds = joined.filter(expr=predicate)

    plan = _optimized_plan(filtered_ds)
    _assert_filter_with(plan.dag, predicate)
    join = plan.dag.input_dependencies[0]
    assert isinstance(join, Join)
    assert not any(isinstance(op, Filter) for op in join.input_dependencies)
    _assert_num_filters(plan, 1)

    expected_pd = left_ds.to_pandas().merge(right_ds.to_pandas(), on="k")
    expected_pd = expected_pd[
        (expected_pd["left_val"] == 1) | (expected_pd["right_val"] == 5)
    ].reset_index(drop=True)
    assert len(expected_pd) == 7  # 4 + 4 pairs sharing k == 1, minus (1, 5)
    assert rows_same(filtered_ds.to_pandas(), expected_pd)


def test_join_derived_predicates_chain_through_nested_joins(
    ray_start_regular_shared_2_cpus,
):
    """A derived predicate that is still two-sided at an inner join is derived
    again there, so every base table gets its own filter.
    """
    from ray.data._internal.logical.operators import Join
    from ray.data.expressions import col

    a_ds = ray.data.from_items([{"k": i, "a": i} for i in range(8)])
    b_ds = ray.data.from_items([{"k": i, "b": i} for i in range(8)])
    c_ds = ray.data.from_items([{"k": i, "c": i} for i in range(8)])
    join_kwargs = dict(
        join_type="inner",
        num_partitions=2,
        on=("k",),
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    joined = a_ds.join(b_ds, **join_kwargs).join(c_ds, **join_kwargs)
    predicate = ((col("a") == 1) & (col("b") == 1) & (col("c") == 1)) | (
        (col("a") == 2) & (col("b") == 2) & (col("c") == 2)
    )
    filtered_ds = joined.filter(expr=predicate)

    plan = _optimized_plan(filtered_ds)
    _assert_filter_with(plan.dag, predicate)
    outer_join = plan.dag.input_dependencies[0]
    assert isinstance(outer_join, Join)
    inner_side, c_side = outer_join.input_dependencies
    _assert_filter_with(c_side, (col("c") == 1) | (col("c") == 2))
    _assert_filter_with(
        inner_side,
        ((col("a") == 1) & (col("b") == 1)) | ((col("a") == 2) & (col("b") == 2)),
    )
    inner_join = inner_side.input_dependencies[0]
    assert isinstance(inner_join, Join)
    a_side, b_side = inner_join.input_dependencies
    _assert_filter_with(a_side, (col("a") == 1) | (col("a") == 2))
    _assert_filter_with(b_side, (col("b") == 1) | (col("b") == 2))
    _assert_num_filters(plan, 5)

    expected_pd = (
        a_ds.to_pandas().merge(b_ds.to_pandas(), on="k").merge(c_ds.to_pandas(), on="k")
    )
    expected_pd = expected_pd[expected_pd["k"].isin([1, 2])].reset_index(drop=True)
    assert rows_same(filtered_ds.to_pandas(), expected_pd)


def test_join_derived_predicate_fuses_with_pushed_conjunct_on_same_side(
    ray_start_regular_shared_2_cpus,
):
    """A derived predicate lands in the same Filter as the conjunct pushed to that
    side, in predicate order, instead of stacking a second Filter.
    """
    from ray.data._internal.logical.operators import Join
    from ray.data.expressions import col

    left_ds, right_ds = _duplicate_key_join_inputs()
    joined = left_ds.join(
        right_ds,
        join_type="inner",
        num_partitions=2,
        on=("k",),
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    exact = col("left_val") >= 5
    disjunction = ((col("left_val") == 1) & (col("right_val") == 5)) | (
        (col("left_val") == 5) & (col("right_val") == 1)
    )
    filtered_ds = joined.filter(expr=exact & disjunction)

    plan = _optimized_plan(filtered_ds)
    _assert_filter_with(plan.dag, disjunction)
    join = plan.dag.input_dependencies[0]
    assert isinstance(join, Join)
    left_input, right_input = join.input_dependencies
    derived_left = (col("left_val") == 1) | (col("left_val") == 5)
    _assert_filter_with(left_input, exact & derived_left)
    _assert_filter_with(right_input, (col("right_val") == 5) | (col("right_val") == 1))
    _assert_num_filters(plan, 3)

    expected_pd = left_ds.to_pandas().merge(right_ds.to_pandas(), on="k")
    expected_pd = expected_pd[
        (expected_pd["left_val"] >= 5)
        & (
            ((expected_pd["left_val"] == 1) & (expected_pd["right_val"] == 5))
            | ((expected_pd["left_val"] == 5) & (expected_pd["right_val"] == 1))
        )
    ].reset_index(drop=True)
    assert len(expected_pd) == 1  # only (5, 1) survives left_val >= 5
    assert rows_same(filtered_ds.to_pandas(), expected_pd)


def test_join_pushdown_with_pandas_inputs(ray_start_regular_shared_2_cpus):
    """Pandas inputs have no Arrow output schema; routing needs only the input
    column names, so a suffixed collision pushes like a unique column.
    """
    from ray.data._internal.logical.operators import Join
    from ray.data.expressions import col

    left_pd = pd.DataFrame(
        {"k": [0, 1, 2, 3], "left_val": [0, 10, 20, 30], "val": [0, 1, 2, 3]}
    )
    right_pd = pd.DataFrame(
        {"k": [0, 1, 2, 3], "right_val": [0, 1, 2, 3], "val": [10, 11, 12, 13]}
    )
    left_ds = ray.data.from_pandas(left_pd)
    right_ds = ray.data.from_pandas(right_pd)
    joined = left_ds.join(
        right_ds,
        join_type="inner",
        num_partitions=2,
        on=("k",),
        left_suffix="_l",
        right_suffix="_r",
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    unique_pred = col("left_val") >= 10
    colliding_pred = col("val_r") == 11
    filtered_ds = joined.filter(expr=unique_pred & colliding_pred)
    assert joined._logical_plan.dag.infer_schema() is None

    plan = _optimized_plan(filtered_ds)
    join = plan.dag
    assert isinstance(join, Join), f"Expected no filter above the join: {plan.dag}"
    _assert_filter_with(join.input_dependencies[0], unique_pred)
    _assert_filter_with(join.input_dependencies[1], col("val") == 11)
    _assert_num_filters(plan, 2)

    expected_pd = left_pd.merge(right_pd, on="k", suffixes=("_l", "_r"))
    expected_pd = expected_pd[
        (expected_pd["left_val"] >= 10) & (expected_pd["val_r"] == 11)
    ].reset_index(drop=True)
    assert len(expected_pd) == 1  # k == 1
    assert rows_same(filtered_ds.to_pandas()[list(expected_pd.columns)], expected_pd)


def test_join_pandas_inputs_right_column_named_like_left_suffixed(
    ray_start_regular_shared_2_cpus,
):
    """A right column named like a suffixed left collision (``v_l``) is a name
    both sides would emit, so a predicate on it stays above the join.
    """
    from ray.data._internal.logical.operators import Filter, Join
    from ray.data.expressions import col

    left_ds = ray.data.from_pandas(pd.DataFrame({"k": [0, 1, 2, 3], "v": [0, 1, 2, 3]}))
    right_ds = ray.data.from_pandas(
        pd.DataFrame(
            {"k": [0, 1, 2, 3], "v": [10, 11, 12, 13], "v_l": [100, 101, 102, 103]}
        )
    )
    joined = left_ds.join(
        right_ds,
        join_type="inner",
        num_partitions=2,
        on=("k",),
        left_suffix="_l",
        right_suffix="_r",
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    assert joined._logical_plan.dag.infer_schema() is None
    predicate = col("v_l") == 1
    filtered_ds = joined.filter(expr=predicate)

    plan = _optimized_plan(filtered_ds)
    _assert_filter_with(plan.dag, predicate)
    join = plan.dag.input_dependencies[0]
    assert isinstance(join, Join)
    assert not any(isinstance(op, Filter) for op in join.input_dependencies)

    rows = filtered_ds.take_all()
    assert len(rows) == 1 and rows[0]["k"] == 1 and rows[0]["v_l"] == 1


def test_join_derived_predicates_survive_replanning(ray_start_regular_shared_2_cpus):
    """Executing twice re-optimizes the already derived plan; the derived filters
    must not stack up.
    """
    from ray.data._internal.logical.operators import Filter
    from ray.data.expressions import Operation, col
    from ray.data.tests.test_util import get_operators_of_type
    from ray.data.util.expression_utils import _flatten_and_split_predicate_chain

    left_ds, right_ds = _duplicate_key_join_inputs()
    joined = left_ds.join(
        right_ds,
        join_type="inner",
        num_partitions=2,
        on=("k",),
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    predicate = ((col("left_val") == 1) & (col("right_val") == 5)) | (
        (col("left_val") == 5) & (col("right_val") == 1)
    )
    filtered_ds = joined.filter(expr=predicate)

    first = filtered_ds.to_pandas()
    first_plan_str = filtered_ds._logical_plan.dag.dag_str
    assert len(get_operators_of_type(filtered_ds._logical_plan, Filter)) == 3

    second = filtered_ds.to_pandas()
    assert filtered_ds._logical_plan.dag.dag_str == first_plan_str
    assert rows_same(first, second)

    # A filter added on top of the optimized plan fuses with the residual; its
    # conjunct is pushed, the residual's implications are not pushed again.
    extended = filtered_ds.filter(expr=col("left_val") < 100)
    third = extended.to_pandas()
    assert rows_same(first, third)
    filters = get_operators_of_type(extended._logical_plan, Filter)
    assert len(filters) == 3
    conjuncts = [
        conjunct
        for f in filters
        for conjunct in _flatten_and_split_predicate_chain(
            f.predicate_expr, Operation.AND
        )
    ]
    # Residual OR, left: derived OR + new conjunct, right: derived OR.
    assert len(conjuncts) == 4, [str(c) for c in conjuncts]
    for i, a in enumerate(conjuncts):
        assert not any(a.structurally_equals(b) for b in conjuncts[i + 1 :]), str(a)


@pytest.mark.parametrize(
    "join_type,left_suffix,right_suffix,column,pushed_to",
    [
        ("inner", None, "_r", "val", "left"),
        ("inner", None, "_r", "val_r", "right"),
        ("inner", "_l", None, "val", "right"),
        ("inner", "_l", None, "val_l", "left"),
        ("inner", "_l", "_r", "val_l", "left"),
        ("inner", "_l", "_r", "val_r", "right"),
        # ``val`` is the left column; a right outer join cannot push left.
        ("right_outer", None, "_r", "val", None),
        ("right_outer", None, "_r", "val_r", "right"),
    ],
)
def test_join_colliding_payload_column_routes_by_suffix(
    ray_start_regular_shared_2_cpus,
    join_type,
    left_suffix,
    right_suffix,
    column,
    pushed_to,
):
    """A filter on a suffixed output name is pushed to the input that produces it,
    rebound to the input's own column name.
    """
    from ray.data._internal.logical.operators import Filter, Join
    from ray.data.expressions import col

    left_ds = ray.data.from_items([{"k": i, "val": i} for i in range(4)])
    right_ds = ray.data.from_items([{"k": i, "val": i + 10} for i in range(6)])
    joined = left_ds.join(
        right_ds,
        join_type=join_type,
        num_partitions=2,
        on=("k",),
        left_suffix=left_suffix,
        right_suffix=right_suffix,
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    # Left values are 0-3, right values 10-15; both targets select k == 1.
    is_left_column = column == "val_l" or (column == "val" and left_suffix is None)
    target = 1 if is_left_column else 11
    predicate = col(column) == target
    filtered_ds = joined.filter(expr=predicate)

    plan = _optimized_plan(filtered_ds)
    if pushed_to is None:
        _assert_filter_with(plan.dag, predicate)
        join = plan.dag.input_dependencies[0]
        assert isinstance(join, Join)
        assert not any(isinstance(op, Filter) for op in join.input_dependencies)
        _assert_num_filters(plan, 1)
    else:
        join = plan.dag
        assert isinstance(join, Join), f"Expected no filter above the join: {plan.dag}"
        side = 0 if pushed_to == "left" else 1
        _assert_filter_with(join.input_dependencies[side], col("val") == target)
        assert not isinstance(join.input_dependencies[1 - side], Filter)
        _assert_num_filters(plan, 1)

    expected_pd = left_ds.to_pandas().merge(
        right_ds.to_pandas(),
        on="k",
        how="inner" if join_type == "inner" else "right",
        suffixes=(left_suffix, right_suffix),
    )
    expected_pd = expected_pd[expected_pd[column] == target].reset_index(drop=True)
    assert len(expected_pd) == 1
    assert rows_same(filtered_ds.to_pandas()[list(expected_pd.columns)], expected_pd)


@pytest.mark.parametrize(
    "join_type,right_pushes",
    [("inner", True), ("left_outer", False)],
    ids=["inner", "left_outer"],
)
def test_join_same_name_key_conjunct_pushes_to_every_side(
    ray_start_regular_shared_2_cpus, join_type, right_pushes
):
    """A conjunct on a same-named key is pushed to every side the join type allows."""
    from ray.data._internal.logical.operators import Filter, Join
    from ray.data.expressions import col

    left_ds, right_ds = _duplicate_key_join_inputs()
    joined = left_ds.join(
        right_ds,
        join_type=join_type,
        num_partitions=2,
        on=("k",),
        aggregator_ray_remote_args={"num_cpus": 0.01},
    )
    predicate = col("k") == 1
    filtered_ds = joined.filter(expr=predicate)

    plan = _optimized_plan(filtered_ds)
    join = plan.dag
    assert isinstance(join, Join), f"Expected no filter above the join: {plan.dag}"
    left_input, right_input = join.input_dependencies
    _assert_filter_with(left_input, predicate)
    if right_pushes:
        _assert_filter_with(right_input, predicate)
        _assert_num_filters(plan, 2)
    else:
        assert not isinstance(right_input, Filter)
        _assert_num_filters(plan, 1)

    expected_pd = left_ds.to_pandas().merge(
        right_ds.to_pandas(),
        on="k",
        how="inner" if join_type == "inner" else "left",
    )
    expected_pd = expected_pd[expected_pd["k"] == 1].reset_index(drop=True)
    assert len(expected_pd) == 16  # 4 left rows x 4 right rows with k == 1
    assert rows_same(filtered_ds.to_pandas(), expected_pd)


def test_chained_left_outer_join_with_empty_blocks(ray_start_regular_shared_2_cpus):
    """Regression test for https://github.com/ray-project/ray/issues/60013.

    The bug
    -------
    When a hash-shuffle join receives an **empty-row** block as the very first
    block for an input sequence, _shuffle_block() returns early (num_rows == 0)
    without sending any data to any aggregator.  The caller, however, marks
    _has_schemas_broadcasted[input_index] = True immediately after submitting
    the task. Every subsequent block for that sequence uses
    send_empty_blocks=False.  Aggregators that receive no non-empty rows from
    those subsequent blocks end up with an empty queue.  When finalize() is
    called, _combine([]) builds an ArrowBlockBuilder with zero blocks and
    returns a (0 rows, 0 columns) table.  The downstream join then fails with
    ColumnNotFoundError because the join key column is absent.

    We bypass the first join entirely and use ray.data.from_blocks() to build a
    dataset whose very first block is an explicit zero-row Arrow table that
    carries the full column schema.  With num_partitions=20 and only 10 data
    rows the second join has at least 10 aggregator partitions that receive no
    non-empty data.  Before the fix those partitions produce (0, 0) tables and
    the join raises ColumnNotFoundError.  After the fix schema-carrier blocks
    are broadcast even for the empty first block, so every aggregator can
    finalize correctly.
    """
    import pyarrow as pa

    # Build a dataset that simulates the output of a first left-outer join:
    #   - block 0: explicitly empty (0 rows) but carries the full schema
    #   - blocks 1-10: one row each, with b_val populated for id >= 5
    #
    # from_blocks() preserves block order and count exactly, so the empty block
    # is guaranteed to be the first block the second join's shuffle sees.
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("a_val", pa.string()),
            pa.field("b_val", pa.string()),
        ]
    )
    empty_block = schema.empty_table()  # shape (0, 3), schema but no rows

    data_blocks = [
        pa.table(
            {
                "id": pa.array([i], type=pa.int64()),
                "a_val": pa.array([f"a_{i}"], type=pa.string()),
                "b_val": pa.array([f"b_{i}" if i >= 5 else None], type=pa.string()),
            }
        )
        for i in range(10)
    ]

    # The first block must be the empty one so the bug fires.
    # from_blocks guarantees block order and count are preserved as-is.
    joined_1 = ray.data.from_blocks([empty_block] + data_blocks)

    # Second dataset for the chained join
    ds_c = ray.data.from_arrow(
        pa.table(
            {
                "id": pa.array(range(10), type=pa.int64()),
                "c_val": pa.array([f"c_{i}" for i in range(10)], type=pa.string()),
            }
        )
    )

    # num_partitions=20 with only 10 data rows means at least 10 aggregator
    # partitions receive no non-empty left-side data.
    joined_2 = joined_1.join(
        ds_c,
        join_type="left_outer",
        on=("id",),
        num_partitions=20,
    )

    result = joined_2.to_pandas()

    expected = pd.DataFrame(
        {
            "id": list(range(10)),
            "a_val": [f"a_{i}" for i in range(10)],
            "b_val": [f"b_{i}" if i >= 5 else None for i in range(10)],
            "c_val": [f"c_{i}" for i in range(10)],
        }
    )

    assert rows_same(result, expected)


@pytest.mark.parametrize(
    "join_type, expected_row_count",
    [
        ("inner", None),
        ("left_outer", None),
        ("right_outer", None),
        ("full_outer", None),
        ("left_semi", 1),
        ("right_semi", 1),
        ("left_anti", 1),
        ("right_anti", 0),
    ],
)
def test_overlapping_non_key_columns_without_suffixes(
    ray_start_regular_shared_2_cpus, join_type, expected_row_count
):
    """When both sides share a non-key column and no suffixes are provided,
    inner/outer joins must raise a clear ValueError (expected_row_count=None),
    while semi/anti joins should succeed because only one side's columns
    appear in the result."""
    left = ray.data.from_items([{"id": 1, "value": 10}, {"id": 2, "value": 20}])
    right = ray.data.from_items([{"id": 1, "value": 99}])

    joined = left.join(right, join_type=join_type, on=("id",), num_partitions=1)

    if expected_row_count is not None:
        assert len(joined.take_all()) == expected_row_count
    else:
        with pytest.raises(RayTaskError) as exc_info:
            joined.count()
        assert "Left and right columns suffixes cannot be both None" in str(
            exc_info.value.cause
        )


@pytest.mark.parametrize("side", ["left", "right"])
def test_join_tables_suffix_colliding_with_existing_column(side):
    """A suffix that renames a column onto a name already used on the same side
    must raise a clear ValueError naming it, not a Polars DuplicateError."""
    import pyarrow as pa

    from ray.data._internal.execution.operators.join import join_tables

    # The side carrying the suffix also already holds the suffixed name, and
    # that name is not shared with the other side, so nothing renames it out
    # of the way and renaming ``value`` would duplicate it.
    if side == "left":
        left = pa.table({"id": [1, 2], "value": [10, 20], "value_l": [0, 0]})
        right = pa.table({"id": [1], "value": [99]})
        suffixes = {"left_columns_suffix": "_l"}
        expected = "Left columns suffix '_l' collides with existing left columns"
    else:
        left = pa.table({"id": [1, 2], "value": [10, 20]})
        right = pa.table({"id": [1], "value": [99], "value_r": [0]})
        suffixes = {"right_columns_suffix": "_r"}
        expected = "Right columns suffix '_r' collides with existing right columns"

    with pytest.raises(ValueError) as exc_info:
        join_tables(
            left,
            right,
            join_type=JoinType.INNER,
            left_key_col_names=("id",),
            right_key_col_names=("id",),
            **suffixes,
        )

    assert expected in str(exc_info.value)
    assert f"value_{side[0]}" in str(exc_info.value)


def test_join_image_feature_vectors(ray_start_regular_shared_2_cpus):
    import pyarrow as pa

    left = ray.data.from_arrow(pa.table({"image_id": [101], "features": [[10]]}))
    right = ray.data.from_arrow(pa.table({"image_id": [101], "features": [[20]]}))
    joined = left.join(
        right, "inner", 1, on=("image_id",), left_suffix="_a", right_suffix="_b"
    )

    assert joined.schema().names == ["image_id", "features_a", "features_b"]
    assert joined.take_all() == [
        {"image_id": 101, "features_a": [10], "features_b": [20]}
    ]
    assert joined.select_columns(["features_b"]).take_all() == [{"features_b": [20]}]


def test_join_filter_on_payload_named_like_coalesced_key(
    ray_start_regular_shared_2_cpus,
):
    import pyarrow as pa

    left = ray.data.from_arrow(pa.table({"k": [1, 2], "f": [[10], [11]]}))
    right = ray.data.from_arrow(
        pa.table({"f_l_r": [1, 2], "f": [1000, 2000], "f_l": [100, 200]})
    )
    joined = left.join(
        right,
        "inner",
        1,
        on=("k",),
        right_on=("f_l_r",),
        left_suffix="_l",
        right_suffix="_r",
    )
    # The right key is coalesced into k. Its old name now belongs to the
    # right payload f_l, which collided with the suffixed left f.
    assert joined.filter(expr=col("f_l_r") == 100).take_all() == [
        {"k": 1, "f_l": [10], "f_r": 1000, "f_l_r": 100}
    ]


@pytest.mark.parametrize(
    "left_suffix,right_suffix,left_name,right_name",
    [
        pytest.param(
            "__",
            "_r",
            "__ray_join_condition_key_0__",
            "__ray_join_condition_key_0_r",
            id="explicit_suffix",
        ),
        pytest.param(
            "_",
            "_",
            "__ray_join_condition_key_0_",
            "__ray_join_condition_key_0__",
            id="fallback_suffix",
        ),
    ],
)
def test_join_condition_preserves_suffixed_payload(
    ray_start_regular_shared_2_cpus, left_suffix, right_suffix, left_name, right_name
):
    payload = "__ray_join_condition_key_0"
    left = ray.data.from_items([{"k": 1, "a": 2, payload: 7}])
    right = ray.data.from_items(
        [{"k": 1, "b": 2, payload: 8}, {"k": 1, "b": 3, payload: 9}]
    )
    joined = left.join(
        right,
        "inner",
        1,
        on=("k",),
        left_suffix=left_suffix,
        right_suffix=right_suffix,
        condition=col("a") == col("b"),
    )
    assert joined.take_all() == [{"k": 1, "a": 2, "b": 2, left_name: 7, right_name: 8}]


def test_join_tables_suffix_not_flagged_when_name_is_free():
    """The check must not fire when the suffixed name is unused: a left key
    sharing a name with a right payload column is renamed on the right only."""
    import pyarrow as pa

    from ray.data._internal.execution.operators.join import join_tables

    left = pa.table({"id": [1, 2], "value": [10, 20]})
    right = pa.table({"id": [1], "value": [99]})
    joined = join_tables(
        left,
        right,
        join_type=JoinType.INNER,
        left_key_col_names=("id",),
        right_key_col_names=("id",),
        left_columns_suffix="_l",
    )
    assert joined.column_names == ["id", "value_l", "value"]


def test_join_tables_suffix_when_occupant_is_also_renamed():
    """An already-suffixed column is not a conflict when the same mapping
    renames it too, since Polars applies the mapping in one step. This is the
    shape a self-join or a chained join hits once an earlier join has left
    suffixed columns behind."""
    import pyarrow as pa

    from ray.data._internal.execution.operators.join import join_tables

    # Both ``value`` and ``value_l`` are shared non-key columns, so both sides
    # rename both: the left mapping is {value: value_l, value_l: value_l_l}.
    left = pa.table({"id": [1, 2], "value": [10, 20], "value_l": [1, 2]})
    right = pa.table({"id": [1], "value": [99], "value_l": [9]})
    joined = join_tables(
        left,
        right,
        join_type=JoinType.INNER,
        left_key_col_names=("id",),
        right_key_col_names=("id",),
        left_columns_suffix="_l",
        right_columns_suffix="_r",
    )
    assert joined.column_names == [
        "id",
        "value_l",
        "value_l_l",
        "value_r",
        "value_l_r",
    ]
    assert joined.to_pylist() == [
        {"id": 1, "value_l": 10, "value_l_l": 1, "value_r": 99, "value_l_r": 9}
    ]


@pytest.mark.parametrize(
    "join_type",
    [JoinType.LEFT_SEMI, JoinType.LEFT_ANTI, JoinType.RIGHT_SEMI, JoinType.RIGHT_ANTI],
)
def test_join_tables_semi_anti_suffixes_do_not_rename_kept_side(join_type):
    """Semi/anti results contain one side only; suffixes must not rewrite names."""
    import pyarrow as pa

    from ray.data._internal.execution.operators.join import join_tables

    left = pa.table({"id": [1, 2], "value": [10, 20]})
    right = pa.table({"id": [1], "value": [99]})
    joined = join_tables(
        left,
        right,
        join_type=join_type,
        left_key_col_names=("id",),
        right_key_col_names=("id",),
        left_columns_suffix="_l",
        right_columns_suffix="_r",
    )
    assert "value" in joined.column_names
    assert "value_l" not in joined.column_names
    assert "value_r" not in joined.column_names

    rows = joined.to_pylist()
    if join_type is JoinType.LEFT_SEMI:
        assert rows == [{"id": 1, "value": 10}]
    elif join_type is JoinType.LEFT_ANTI:
        assert rows == [{"id": 2, "value": 20}]
    elif join_type is JoinType.RIGHT_SEMI:
        assert rows == [{"id": 1, "value": 99}]
    else:
        assert rows == []


@pytest.mark.parametrize(
    "join_type", ["left_semi", "left_anti", "right_semi", "right_anti"]
)
def test_semi_anti_overlapping_columns_ignore_suffixes(
    ray_start_regular_shared_2_cpus, join_type
):
    """Dataset.join semi/anti must keep original column names when suffixes are set."""
    left = ray.data.from_items([{"id": 1, "value": 10}, {"id": 2, "value": 20}])
    right = ray.data.from_items([{"id": 1, "value": 99}])
    joined = left.join(
        right,
        join_type=join_type,
        on=("id",),
        num_partitions=1,
        left_suffix="_l",
        right_suffix="_r",
    )
    result = sorted(joined.take_all(), key=lambda row: row["id"])
    assert all("value" in row and "value_l" not in row for row in result)

    if join_type == "left_semi":
        assert result == [{"id": 1, "value": 10}]
    elif join_type == "left_anti":
        assert result == [{"id": 2, "value": 20}]
    elif join_type == "right_semi":
        assert result == [{"id": 1, "value": 99}]
    else:
        assert result == []


@pytest.mark.parametrize("join_type", ["right_semi", "right_anti"])
def test_right_semi_anti_asymmetric_keys(ray_start_regular_shared_2_cpus, join_type):
    """Right semi/anti must swap join keys when Polars rewrites them as left joins."""
    left = ray.data.from_items(
        [{"id": 0, "lval": 10}, {"id": 1, "lval": 20}, {"id": 2, "lval": 30}]
    )
    right = ray.data.from_items(
        [
            {"user_id": 0, "rval": 100},
            {"user_id": 1, "rval": 200},
            {"user_id": 3, "rval": 300},
        ]
    )

    joined = left.join(
        right,
        join_type=join_type,
        num_partitions=2,
        on=("id",),
        right_on=("user_id",),
    )
    result = sorted(joined.take_all(), key=lambda row: row["user_id"])

    if join_type == "right_semi":
        assert result == [
            {"user_id": 0, "rval": 100},
            {"user_id": 1, "rval": 200},
        ]
    else:
        assert result == [{"user_id": 3, "rval": 300}]


@pytest.mark.parametrize(
    "join_type",
    [JoinType.INNER, JoinType.LEFT_OUTER, JoinType.FULL_OUTER],
)
def test_join_tables_asymmetric_keys_coalesce_into_left(join_type):
    """Inner/left/full joins coalesce the key into the left name.

    Matches the Arrow kernel, which drops the right key column.
    """
    import pyarrow as pa

    from ray.data._internal.execution.operators.join import join_tables

    left = pa.table({"id": [0, 1, 2], "lval": [10, 20, 30]})
    right = pa.table({"user_id": [0, 1, 3], "rval": [100, 200, 300]})
    joined = join_tables(
        left,
        right,
        join_type=join_type,
        left_key_col_names=("id",),
        right_key_col_names=("user_id",),
    )
    assert "id" in joined.column_names
    assert "user_id" not in joined.column_names

    # Plan-time schema inference joins empty tables; it must agree.
    empty_joined = join_tables(
        left.schema.empty_table(),
        right.schema.empty_table(),
        join_type=join_type,
        left_key_col_names=("id",),
        right_key_col_names=("user_id",),
    )
    assert empty_joined.column_names == joined.column_names

    rows = {row["id"]: row for row in joined.to_pylist()}
    if join_type is JoinType.INNER:
        assert set(rows) == {0, 1}
    elif join_type is JoinType.LEFT_OUTER:
        assert set(rows) == {0, 1, 2}
        assert rows[2]["rval"] is None
    else:
        assert set(rows) == {0, 1, 2, 3}
        assert rows[2]["rval"] is None
        assert rows[3]["lval"] is None


def test_join_tables_right_outer_asymmetric_keys_coalesce_into_right():
    """A right outer join coalesces the key into the *right* name.

    The preserved side owns the coalesced key, so ``right_on`` survives and
    ``on`` does not. This matches the Arrow kernel.
    """
    import pyarrow as pa

    from ray.data._internal.execution.operators.join import join_tables

    left = pa.table({"id": [0, 1, 2], "lval": [10, 20, 30]})
    right = pa.table({"user_id": [0, 1, 3], "rval": [100, 200, 300]})
    joined = join_tables(
        left,
        right,
        join_type=JoinType.RIGHT_OUTER,
        left_key_col_names=("id",),
        right_key_col_names=("user_id",),
    )
    assert "user_id" in joined.column_names
    assert "id" not in joined.column_names

    rows = {row["user_id"]: row for row in joined.to_pylist()}
    assert set(rows) == {0, 1, 3}
    assert rows[3]["lval"] is None
    assert rows[3]["rval"] == 300


@pytest.mark.parametrize("join_type", [JoinType.INNER, JoinType.LEFT_OUTER])
@pytest.mark.parametrize("id_right_side", ["left", "right"])
def test_join_tables_keeps_payload_column_named_like_suffixed_key(
    join_type, id_right_side
):
    """A payload column named ``{right_key}_right`` must survive the join.

    Post-join cleanup drops Polars-generated suffixed right keys. The
    Polars suffix defaults to ``_right`` even when the caller passed none,
    so a real ``id_right`` column on an ``id`` join must not be treated as
    a duplicate key.
    """
    import pyarrow as pa

    from ray.data._internal.execution.operators.join import join_tables

    if id_right_side == "left":
        left = pa.table({"id": [1, 2], "id_right": [10, 20], "lval": [100, 200]})
        right = pa.table({"id": [1], "rval": [99]})
    else:
        left = pa.table({"id": [1, 2], "lval": [100, 200]})
        right = pa.table({"id": [1], "id_right": [10], "rval": [99]})

    joined = join_tables(
        left,
        right,
        join_type=join_type,
        left_key_col_names=("id",),
        right_key_col_names=("id",),
    )
    assert "id_right" in joined.column_names
    rows = {row["id"]: row for row in joined.to_pylist()}
    assert rows[1]["id_right"] == 10
    if join_type is JoinType.LEFT_OUTER:
        assert 2 in rows
        if id_right_side == "left":
            assert rows[2]["id_right"] == 20
        else:
            assert rows[2]["id_right"] is None


def test_right_outer_asymmetric_keys(ray_start_regular_shared_2_cpus):
    """Dataset.join right_outer keeps `right_on` as the coalesced key name.

    The preserved (right) side owns the key, so unmatched right rows carry
    their own key value and `on` is not part of the output.
    """
    left = ray.data.from_items(
        [{"id": 0, "lval": 10}, {"id": 1, "lval": 20}, {"id": 2, "lval": 30}]
    )
    right = ray.data.from_items(
        [
            {"user_id": 0, "rval": 100},
            {"user_id": 1, "rval": 200},
            {"user_id": 3, "rval": 300},
        ]
    )

    joined = left.join(
        right,
        join_type="right_outer",
        num_partitions=2,
        on=("id",),
        right_on=("user_id",),
    )
    result = sorted(joined.take_all(), key=lambda row: row["user_id"])
    assert result == [
        {"user_id": 0, "lval": 10, "rval": 100},
        {"user_id": 1, "lval": 20, "rval": 200},
        {"user_id": 3, "lval": None, "rval": 300},
    ]


def test_join_tables_empty_yields_schema():
    """A 0-row Polars streaming join must still yield a schema-carrying table."""
    import pyarrow as pa

    from ray.data._internal.execution.operators.join import (
        _join_tables_iter,
        join_tables,
    )

    left = pa.schema(
        [pa.field("k", pa.string()), pa.field("lval", pa.int32())]
    ).empty_table()
    right = pa.schema(
        [pa.field("k", pa.string()), pa.field("rval", pa.float32())]
    ).empty_table()

    joined = join_tables(
        left,
        right,
        join_type=JoinType.INNER,
        left_key_col_names=("k",),
        right_key_col_names=("k",),
    )
    # Polars exports String as large_string.
    assert joined.schema == pa.schema(
        [
            pa.field("k", pa.large_string()),
            pa.field("lval", pa.int32()),
            pa.field("rval", pa.float32()),
        ]
    )

    batches = list(
        _join_tables_iter(
            left,
            right,
            join_type=JoinType.INNER,
            left_key_col_names=("k",),
            right_key_col_names=("k",),
        )
    )
    assert len(batches) == 1
    assert batches[0].num_rows == 0
    assert batches[0].schema == joined.schema


def test_chained_join_with_empty_partitions(ray_start_regular_shared_2_cpus):
    """A 0-row Polars streaming join must still yield a schema-carrying table.

    Mimics a TPCH-style chain (nation ⋈ region ⋈ supplier) where the first
    join uses more partitions than distinct keys, so many partitions have
    0 matching rows. If those partitions yield nothing, BlockOutputBuffer
    manufactures a 0-column sentinel that poisons the second join.
    """
    import pyarrow as pa

    nation = ray.data.from_arrow(
        pa.table(
            {
                "n_nationkey": pa.array(range(5), type=pa.int64()),
                "n_regionkey": pa.array([10, 11, 12, 13, 14], type=pa.int64()),
            }
        )
    )
    region = ray.data.from_arrow(
        pa.table(
            {
                "r_regionkey": pa.array(range(3), type=pa.int64()),
                "r_name": ["X", "Y", "Z"],
            }
        )
    )
    supplier = ray.data.from_arrow(
        pa.table(
            {
                "s_suppkey": pa.array(range(20), type=pa.int64()),
                "s_nationkey": pa.array([i % 5 for i in range(20)], type=pa.int64()),
            }
        )
    )

    nation_region = nation.join(
        region,
        join_type="inner",
        on=("n_regionkey",),
        right_on=("r_regionkey",),
        num_partitions=16,
    )
    result = nation_region.join(
        supplier,
        join_type="inner",
        on=("n_nationkey",),
        right_on=("s_nationkey",),
        num_partitions=16,
    )

    assert len(result.take_all()) == 0


def test_streaming_join(ray_start_regular_shared_2_cpus):
    """Join results are streamed out as many blocks for joins whose
    per-partition output does not fit into memory.

    ``target_max_block_size=None`` disables output reshaping, so the output
    block count directly exposes the join kernel's streamed batches.
    """
    import pyarrow as pa

    DataContext.get_current().target_max_block_size = None

    N = 10000
    dupes = pa.table({"id": np.ones(N)})

    ds = ray.data.from_arrow(dupes)

    joined_ds = ds.join(ds, join_type="full_outer", num_partitions=1)

    num_blocks = 0
    total_rows = 0

    for rb in joined_ds.iter_internal_ref_bundles():
        num_blocks += 1
        total_rows += rb.num_rows()

    assert total_rows == N**2
    assert num_blocks >= 1000


def _join_condition_inputs():
    """Left ``(k, a, x)`` and right ``(k2, b, y)``; ``k = k2`` matches one in
    four rows and ``a = b`` one in three, so the composite key prunes pairs
    that the first key alone would keep."""
    left = ray.data.from_items([{"k": i % 4, "a": i % 3, "x": i} for i in range(24)])
    right = ray.data.from_items(
        [{"k2": i % 4, "b": i % 3, "y": i * 10} for i in range(12)]
    )
    return left, right


def _expected_condition_join(left: Dataset, right: Dataset, how: str):
    """``k = k2`` is the ``on`` pair, coalesced into ``k``; ``a = b`` is the
    ``condition`` pair, so both of its columns stay."""
    expected = left.to_pandas().merge(
        right.to_pandas(), left_on=["k", "a"], right_on=["k2", "b"], how=how
    )
    return expected.drop(columns=["k2"])


def _expected_inner_join_where(left: Dataset, right: Dataset, keep):
    """The ``k = k2`` matches that satisfy ``keep`` (a predicate over the
    merged pandas frame), whether the join hashes on a conjunct or evaluates
    it on each match."""
    pairs = left.to_pandas().merge(right.to_pandas(), left_on="k", right_on="k2")
    return pairs[keep(pairs)].drop(columns=["k2"])


def _optimized_join(ds: Dataset) -> Join:
    from ray.data._internal.logical.optimizers import LogicalOptimizer

    optimized = LogicalOptimizer().optimize(ds._logical_plan)
    assert isinstance(optimized.dag, Join), optimized.dag.dag_str
    return optimized.dag


@pytest.mark.parametrize("join_type", ["inner", "left_outer"])
@pytest.mark.parametrize(
    "condition",
    [col("a") == col("b"), col("b") == col("a")],
    ids=["left_eq_right", "right_eq_left"],
)
def test_join_condition_extracts_equi_keys(
    ray_start_regular_shared_2_cpus, join_type, condition
):
    """An equality between a left and a right column in ``condition`` becomes
    a condition key, whichever side of ``==`` each column is on."""
    left, right = _join_condition_inputs()

    joined = left.join(
        right,
        join_type=join_type,
        num_partitions=4,
        on=("k",),
        right_on=("k2",),
        condition=condition,
    )

    join_op = _optimized_join(joined)
    assert join_op.left_key_columns == ("k",)
    assert join_op.right_key_columns == ("k2",)
    assert join_op.left_condition_key_columns == ("a",)
    assert join_op.right_condition_key_columns == ("b",)
    assert join_op.condition is None

    expected = _expected_condition_join(
        left, right, "inner" if join_type == "inner" else "left"
    )
    actual = joined.to_pandas()
    assert sorted(actual.columns) == ["a", "b", "k", "x", "y"]
    assert rows_same(actual[expected.columns], expected)
    assert joined.schema().names == list(actual.columns)


def test_join_condition_matches_composite_key_join(ray_start_regular_shared_2_cpus):
    left, right = _join_condition_inputs()

    via_keys = left.join(
        right, "inner", num_partitions=4, on=("k", "a"), right_on=("k2", "b")
    )
    via_condition = left.join(
        right,
        "inner",
        num_partitions=4,
        on=("k",),
        right_on=("k2",),
        condition=col("a") == col("b"),
    )

    assert rows_same(
        via_condition.to_pandas().drop(columns=["b"]), via_keys.to_pandas()
    )


def test_join_condition_skips_pairs_already_in_keys(ray_start_regular_shared_2_cpus):
    """A conjunct repeating an ``on``/``right_on`` pair is dropped rather than
    hashed twice; the other conjuncts are still extracted."""
    left, right = _join_condition_inputs()

    joined = left.join(
        right,
        "inner",
        num_partitions=4,
        on=("k",),
        right_on=("k2",),
        condition=(col("k") == col("k2")) & (col("a") == col("b")),
    )

    join_op = _optimized_join(joined)
    assert join_op.left_key_columns == ("k",)
    assert join_op.left_condition_key_columns == ("a",)
    assert join_op.right_condition_key_columns == ("b",)
    assert join_op.condition is None
    expected = _expected_condition_join(left, right, "inner")
    assert rows_same(joined.to_pandas()[expected.columns], expected)


def test_join_condition_residual_filters_key_matches(ray_start_regular_shared_2_cpus):
    """Non-equality conjuncts stay on the operator as the residual condition,
    which the join evaluates on each pair the keys matched."""
    left, right = _join_condition_inputs()

    joined = left.join(
        right,
        "inner",
        num_partitions=4,
        on=("k",),
        right_on=("k2",),
        condition=(col("a") == col("b")) & (col("x") < col("y")),
    )

    join_op = _optimized_join(joined)
    assert join_op.left_condition_key_columns == ("a",)
    assert join_op.right_condition_key_columns == ("b",)
    assert join_op.condition.structurally_equals(col("x") < col("y"))

    expected = _expected_inner_join_where(
        left,
        right,
        lambda pairs: (pairs["a"] == pairs["b"]) & (pairs["x"] < pairs["y"]),
    )
    actual = joined.to_pandas()
    assert rows_same(actual[expected.columns], expected)
    assert joined.schema().names == list(actual.columns)


@pytest.mark.parametrize(
    "condition, keep",
    [
        (col("a") == col("a"), lambda pairs: pairs["a"] == pairs["a"]),
        (col("a") == 1, lambda pairs: pairs["a"] == 1),
        (col("x") < col("y"), lambda pairs: pairs["x"] < pairs["y"]),
    ],
    ids=["same_side", "literal", "non_equality"],
)
def test_join_condition_without_cross_side_equality_is_residual(
    ray_start_regular_shared_2_cpus, condition, keep
):
    """A conjunct that isn't a cross-side equality can't become a key, so the
    whole condition is evaluated on the ``on`` matches."""
    left, right = _join_condition_inputs()

    joined = left.join(
        right,
        "inner",
        num_partitions=4,
        on=("k",),
        right_on=("k2",),
        condition=condition,
    )

    join_op = _optimized_join(joined)
    assert join_op.left_key_columns == ("k",)
    assert join_op.left_condition_key_columns == ()
    assert join_op.condition.structurally_equals(condition)

    expected = _expected_inner_join_where(left, right, keep)
    assert rows_same(joined.to_pandas()[expected.columns], expected)


# Key matches under ``v < w``: id 1 has a passing pair ((1, 3)), a failing one
# ((5, 3)) and a null one; id 2 only failing pairs, once per duplicate left row;
# id 3 has no right row and id 4 no left row.
_RESIDUAL_LEFT = [
    {"id": 1, "v": 1},
    {"id": 1, "v": 5},
    {"id": 1, "v": None},
    {"id": 2, "v": 1},
    {"id": 2, "v": 1},
    {"id": 3, "v": 0},
]
_RESIDUAL_RIGHT = [{"id": 1, "w": 3}, {"id": 2, "w": 0}, {"id": 4, "w": 9}]
_RESIDUAL_MATCH = {"id": 1, "v": 1, "w": 3}
_RESIDUAL_LEFT_ONLY = [
    {**row, "w": None} for row in _RESIDUAL_LEFT if row != {"id": 1, "v": 1}
]
_RESIDUAL_RIGHT_ONLY = [{"id": 2, "v": None, "w": 0}, {"id": 4, "v": None, "w": 9}]
_RESIDUAL_EXPECTED = {
    "inner": [_RESIDUAL_MATCH],
    "left_outer": [_RESIDUAL_MATCH, *_RESIDUAL_LEFT_ONLY],
    "right_outer": [_RESIDUAL_MATCH, *_RESIDUAL_RIGHT_ONLY],
    "full_outer": [_RESIDUAL_MATCH, *_RESIDUAL_LEFT_ONLY, *_RESIDUAL_RIGHT_ONLY],
    "left_semi": [{"id": 1, "v": 1}],
    "left_anti": [row for row in _RESIDUAL_LEFT if row != {"id": 1, "v": 1}],
    "right_semi": [{"id": 1, "w": 3}],
    "right_anti": [{"id": 2, "w": 0}, {"id": 4, "w": 9}],
}


def _sorted_rows(rows):
    return sorted(rows, key=lambda row: repr(sorted(row.items())))


def _block_schemas(ds: Dataset):
    """The distinct schemas of the dataset's blocks, metadata aside."""
    from ray.data.block import BlockAccessor

    return {
        BlockAccessor.for_block(ray.get(ref))
        .schema()
        .to_string(show_schema_metadata=False)
        for bundle in ds.materialize().iter_internal_ref_bundles()
        for ref in bundle.block_refs
    }


@pytest.mark.parametrize("join_type", list(_RESIDUAL_EXPECTED))
def test_join_condition_residual_has_on_clause_semantics(
    ray_start_regular_shared_2_cpus, join_type
):
    """A key match that fails the residual is not a match: an outer join
    emits the row padded with nulls instead of dropping it (``(1, 5)``,
    ``(1, None)`` and both ``(2, 1)`` rows on the left, ``(2, 0)`` on the right
    have only failing pairs), semi/anti joins count passing pairs only, and a
    row with no key match at all (``id`` 3 and 4) is treated as before.
    ``join().filter()`` can't express this for any join type but inner. The
    main pass and the null-padded tail must agree on one block schema."""
    left = ray.data.from_items(_RESIDUAL_LEFT)
    right = ray.data.from_items(_RESIDUAL_RIGHT)

    joined = left.join(
        right,
        join_type,
        num_partitions=2,
        on=("id",),
        condition=col("v") < col("w"),
    )

    expected = _RESIDUAL_EXPECTED[join_type]
    assert _sorted_rows(joined.take_all()) == _sorted_rows(expected)
    assert sorted(joined.schema().names) == sorted(expected[0])
    assert len(_block_schemas(joined)) == 1


@pytest.mark.parametrize(
    "join_type, residual_reads_list",
    [
        ("inner", False),
        ("full_outer", True),
        ("left_semi", True),
        ("right_anti", False),
    ],
)
def test_join_condition_residual_with_unjoinable_columns(
    ray_start_regular_shared_2_cpus, join_type, residual_reads_list
):
    """The residual can read a list column (``emb``, on the right) even when
    that side isn't output, as in a left semi join; list columns come through
    in the output as usual."""
    left = ray.data.from_items([{**row, "tags": [row["id"]]} for row in _RESIDUAL_LEFT])
    right = ray.data.from_items(
        [{**row, "emb": [float(row["w"])]} for row in _RESIDUAL_RIGHT]
    )
    condition = col("v") < col("w")
    if residual_reads_list:
        condition = condition & col("emb").is_not_null()

    joined = left.join(
        right,
        join_type,
        num_partitions=2,
        on=("id",),
        condition=condition,
    )

    def _left(row):
        return {**row, "tags": [row["id"]]}

    def _right(row):
        return {**row, "emb": [float(row["w"])]}

    match = {**_RESIDUAL_MATCH, "tags": [1], "emb": [3.0]}
    expected = {
        "inner": [match],
        "full_outer": [
            match,
            *({**_left(row), "emb": None} for row in _RESIDUAL_LEFT_ONLY),
            *({**_right(row), "tags": None} for row in _RESIDUAL_RIGHT_ONLY),
        ],
        "left_semi": [_left({"id": 1, "v": 1})],
        "right_anti": [_right(row) for row in _RESIDUAL_EXPECTED["right_anti"]],
    }[join_type]

    def _plain(row):
        return {
            name: list(value)
            if name in ("tags", "emb") and value is not None
            else value
            for name, value in row.items()
        }

    assert _sorted_rows(_plain(row) for row in joined.take_all()) == _sorted_rows(
        expected
    )


@pytest.mark.parametrize("join_type", ["left_outer", "left_anti"])
def test_join_condition_residual_spans_streaming_batches(
    ray_start_regular_shared_2_cpus, join_type
):
    """Each partition holds far more pairs than one streaming batch, so the
    rows an outer or anti join preserves are recorded across batches."""
    n = 120_000
    thresholds = [n // 4, n // 2, 3 * n // 4]
    left = ray.data.range(n).map_batches(
        lambda batch: {"k": batch["id"] % 4, "x": batch["id"]}, batch_format="numpy"
    )
    right = ray.data.from_items(
        [{"k2": k, "y": y} for k in range(4) for y in thresholds]
    )

    joined = left.join(
        right,
        join_type,
        num_partitions=2,
        on=("k",),
        right_on=("k2",),
        condition=col("x") < col("y"),
    )

    passing_pairs = (np.arange(n)[:, None] < np.array(thresholds)[None, :]).sum(axis=1)
    unmatched_rows = int((passing_pairs == 0).sum())
    expected = {
        "left_outer": int(passing_pairs.sum()) + unmatched_rows,
        "left_anti": unmatched_rows,
    }[join_type]
    assert joined.count() == expected
    assert len(_block_schemas(joined)) == 1


@pytest.mark.parametrize(
    "join_type", ["left_semi", "left_anti", "right_semi", "right_anti"]
)
def test_join_condition_residual_semi_anti_need_no_suffix(
    ray_start_regular_shared_2_cpus, join_type
):
    """Only one side is output, so overlapping names need no suffix even though
    the residual is evaluated on an inner pass over both sides, and a right
    column already named like Polars' default suffix doesn't collide."""
    left = ray.data.from_items(
        [{"id": 1, "v": 1, "name": "a"}, {"id": 2, "v": 1, "name": "b"}]
    )
    right = ray.data.from_items(
        [
            {"id": 1, "w": 2, "name": "x", "name_right": "p"},
            {"id": 2, "w": 0, "name": "y", "name_right": "q"},
        ]
    )

    joined = left.join(
        right,
        join_type,
        num_partitions=2,
        on=("id",),
        condition=col("v") < col("w"),
    )

    expected = {
        "left_semi": [{"id": 1, "v": 1, "name": "a"}],
        "left_anti": [{"id": 2, "v": 1, "name": "b"}],
        "right_semi": [{"id": 1, "w": 2, "name": "x", "name_right": "p"}],
        "right_anti": [{"id": 2, "w": 0, "name": "y", "name_right": "q"}],
    }[join_type]
    assert _sorted_rows(joined.take_all()) == _sorted_rows(expected)


def test_join_condition_without_columns_is_rejected(ray_start_regular_shared_2_cpus):
    """A residual that reads no column has no pair to be evaluated on."""
    left, right = _join_condition_inputs()

    with pytest.raises(ValueError, match="references no column"):
        left.join(
            right,
            "inner",
            num_partitions=4,
            on=("k",),
            right_on=("k2",),
            condition=(col("a") == col("b")) & lit(True),
        )


def test_join_condition_unknown_column_is_rejected(ray_start_regular_shared_2_cpus):
    """Input schemas are inferable here, so the bad column fails at ``join()``."""
    left, right = _join_condition_inputs()

    with pytest.raises(ValueError, match="'missing'.*not a column of either"):
        left.join(
            right,
            "inner",
            num_partitions=4,
            on=("k",),
            right_on=("k2",),
            condition=col("missing") == col("b"),
        )


def test_join_condition_ambiguous_column_is_rejected(ray_start_regular_shared_2_cpus):
    left, right = _join_condition_inputs()
    # ``a`` now exists on both sides, so ``col("a")`` can't be attributed.
    right = right.rename_columns({"b": "a"})

    with pytest.raises(ValueError, match="'a'.*ambiguous"):
        left.join(
            right,
            "inner",
            num_partitions=4,
            on=("k",),
            right_on=("k2",),
            right_suffix="_r",
            condition=col("a") == col("y"),
        )


@pytest.mark.parametrize(
    "condition, condition_keys, residual, keep",
    [
        (
            col("k") == col("b"),
            ((), ()),
            col("k") == col("b"),
            lambda pairs: pairs["k"] == pairs["b"],
        ),
        (
            (col("a") == col("b")) & (col("a") == col("y")),
            (("a",), ("b",)),
            col("a") == col("y"),
            lambda pairs: (pairs["a"] == pairs["b"]) & (pairs["a"] == pairs["y"]),
        ),
        (
            (col("a") == col("b")) & (col("x") == col("b")),
            (("a",), ("b",)),
            col("x") == col("b"),
            lambda pairs: (pairs["a"] == pairs["b"]) & (pairs["x"] == pairs["b"]),
        ),
    ],
    ids=["reuses_on_column", "left_column_twice", "right_column_twice"],
)
def test_join_condition_repeated_key_column_stays_residual(
    ray_start_regular_shared_2_cpus, condition, condition_keys, residual, keep
):
    """Hash partitioning needs distinct column names per side, so a second
    equality on a column that is already matched on isn't hashed twice; it is
    evaluated on the matches like any other residual conjunct."""
    left, right = _join_condition_inputs()

    joined = left.join(
        right,
        "inner",
        num_partitions=4,
        on=("k",),
        right_on=("k2",),
        condition=condition,
    )

    join_op = _optimized_join(joined)
    assert join_op.left_key_columns == ("k",)
    assert (
        join_op.left_condition_key_columns,
        join_op.right_condition_key_columns,
    ) == condition_keys
    assert join_op.condition.structurally_equals(residual)

    expected = _expected_inner_join_where(left, right, keep)
    assert rows_same(joined.to_pandas()[expected.columns], expected)


def test_join_condition_resolution_is_cached(ray_start_regular_shared_2_cpus):
    left, right = _join_condition_inputs()
    joined = left.join(
        right,
        "inner",
        num_partitions=4,
        on=("k",),
        right_on=("k2",),
        condition=col("a") == col("b"),
    )
    op = joined._logical_plan.dag

    with patch.object(
        type(op.input_dependencies[0]),
        "infer_schema",
        side_effect=AssertionError("schema inferred again"),
    ):
        resolved = op.resolve_condition()

    assert resolved.left_condition_key_columns == ("a",)
    assert resolved.right_condition_key_columns == ("b",)


_ON_CLAUSE_MATCHED = {"id": 1, "id1": 10, "a": "x", "id2": 10, "c": "p"}
_ON_CLAUSE_LEFT_ONLY = {"id": 2, "id1": 20, "a": "y", "id2": None, "c": None}
_ON_CLAUSE_RIGHT_ONLY = {"id": 2, "id1": None, "a": None, "id2": 99, "c": "q"}


@pytest.mark.parametrize(
    "join_type, expected",
    [
        ("inner", [_ON_CLAUSE_MATCHED]),
        ("left_outer", [_ON_CLAUSE_MATCHED, _ON_CLAUSE_LEFT_ONLY]),
        ("right_outer", [_ON_CLAUSE_MATCHED, _ON_CLAUSE_RIGHT_ONLY]),
        (
            "full_outer",
            [_ON_CLAUSE_MATCHED, _ON_CLAUSE_LEFT_ONLY, _ON_CLAUSE_RIGHT_ONLY],
        ),
        ("left_semi", [{"id": 1, "id1": 10, "a": "x"}]),
        ("left_anti", [{"id": 2, "id1": 20, "a": "y"}]),
        ("right_semi", [{"id": 1, "id2": 10, "c": "p"}]),
        ("right_anti", [{"id": 2, "id2": 99, "c": "q"}]),
    ],
)
def test_join_condition_keeps_both_columns(
    ray_start_regular_shared_2_cpus, join_type, expected
):
    """A ``condition`` pair has ``ON``-clause semantics: ``id1`` and ``id2``
    both stay in the output with their own values, so an unmatched row has a
    null in the other side's column instead of the two being coalesced. The
    ``on`` key ``id`` is still coalesced."""
    left = ray.data.from_items(
        [{"id": 1, "id1": 10, "a": "x"}, {"id": 2, "id1": 20, "a": "y"}]
    )
    right = ray.data.from_items(
        [{"id": 1, "id2": 10, "c": "p"}, {"id": 2, "id2": 99, "c": "q"}]
    )

    joined = left.join(
        right,
        join_type,
        num_partitions=2,
        on=("id",),
        condition=col("id1") == col("id2"),
    )

    def _sorted(rows):
        return sorted(rows, key=lambda row: repr(sorted(row.items())))

    actual = joined.take_all()
    assert _sorted(actual) == _sorted(expected)
    assert sorted(joined.schema().names) == sorted(expected[0])


def test_join_condition_unresolvable_does_not_break_schema_inference(
    ray_start_regular_shared_2_cpus,
):
    """``Join.infer_schema`` is called by ``Dataset.__repr__`` and by other
    rules; an unresolvable condition must make it return ``None``, not raise
    (``resolve_condition`` is where the error is reported)."""
    left, right = _join_condition_inputs()
    op = Join(
        left._logical_plan.dag,
        right._logical_plan.dag,
        "inner",
        ("k",),
        ("k2",),
        num_partitions=2,
        condition=col("missing") == col("b"),
    )

    assert op.infer_schema() is None
    with pytest.raises(ValueError, match="'missing'"):
        op.resolve_condition()


def test_join_condition_validate_schemas_checks_extracted_keys(
    ray_start_regular_shared_2_cpus,
):
    """``validate_schemas=True`` type-checks every pair the join matches on,
    including the one extracted from ``condition``."""
    left, _ = _join_condition_inputs()
    right = ray.data.from_items(
        [{"k2": i % 4, "b": float(i % 3), "y": i * 10} for i in range(12)]
    )

    with pytest.raises(ValueError, match="same types"):
        left.join(
            right,
            "inner",
            num_partitions=4,
            on=("k",),
            right_on=("k2",),
            condition=col("a") == col("b"),
            validate_schemas=True,
        )


def test_join_condition_is_evaluated_in_the_join_when_schemas_are_unknown(
    ray_start_regular_shared_2_cpus,
):
    """Row UDFs hide both input schemas, so ``ExtractEquiJoinKeys`` can't turn
    ``a = b`` into a key at planning time; the join resolves the whole
    condition against the partition's blocks and evaluates it on the ``k = k2``
    matches instead. The right input only has ``k2 = 0``, so partitions with
    no right rows see a synthesized empty side without ``b``."""
    left, right = _join_condition_inputs()
    right = ray.data.from_items(
        [{"k2": 0, "b": i % 3, "y": i * 10} for i in range(0, 12, 4)]
    )
    mapped = left.map(lambda row: row).join(
        right.map(lambda row: row),
        "inner",
        num_partitions=4,
        on=("k",),
        right_on=("k2",),
        condition=col("a") == col("b"),
    )

    join_op = _optimized_join(mapped)
    assert join_op.left_condition_key_columns == ()
    assert join_op.condition.structurally_equals(col("a") == col("b"))

    expected = _expected_condition_join(left, right, "inner")
    assert len(expected) == 6
    assert rows_same(mapped.to_pandas()[expected.columns], expected)


def test_join_condition_requires_keys(ray_start_regular_shared_2_cpus):
    left, right = _join_condition_inputs()

    with pytest.raises(ValueError, match="`condition` alone is not supported"):
        left.join(
            right, "inner", num_partitions=4, on=(), condition=col("a") == col("b")
        )

    with pytest.raises(ValueError, match="Expected an `Expr` as `condition`"):
        left.join(right, "inner", num_partitions=4, on=("k",), condition="a == b")


@pytest.mark.parametrize(
    "table,from_tables",
    [
        pytest.param(pa.table, ray.data.from_arrow, id="arrow"),
        pytest.param(pd.DataFrame, ray.data.from_pandas, id="pandas"),
        # An object column doesn't stop score from being restored.
        pytest.param(
            lambda data: pd.DataFrame(data).assign(
                note=pd.Series(["x"] * len(data["k"]), dtype=object)
            ),
            ray.data.from_pandas,
            id="pandas_object_column",
        ),
    ],
)
def test_join_missing_payload_keeps_suffixes(
    ray_start_regular_shared_2_cpus, table, from_tables
):
    # Only the first block declares score. With four partitions, some keys
    # hash away from k=1 and their partition can lack the entire column.
    left = from_tables([table({"k": [1], "score": [7]}), table({"k": [2, 3, 4, 5]})])
    right = from_tables(table({"k": [1, 2, 3, 4, 5], "score": [9] * 5}))
    result = left.join(
        right,
        join_type="inner",
        on=("k",),
        num_partitions=4,
        left_suffix="_l",
        right_suffix="_r",
    ).take_all()
    result = [
        {name: v for name, v in row.items() if not name.startswith("note")}
        for row in result
    ]
    expected = [
        {"k": k, "score_l": 7 if k == 1 else None, "score_r": 9} for k in range(1, 6)
    ]
    assert sorted(result, key=lambda row: row["k"]) == expected


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_join_scan_filter_prunes_entire_input(
    ray_start_regular_shared_2_cpus, tmp_path, datasource_v2
):
    import pyarrow.parquet as pq

    pq.write_table(pa.table({"k": [1]}), tmp_path / "left.parquet")
    pq.write_table(pa.table({"k": [1], "score": [5]}), tmp_path / "right.parquet")
    left = ray.data.read_parquet(str(tmp_path / "left.parquet"))
    right = ray.data.read_parquet(str(tmp_path / "right.parquet"))
    result = left.join(right, join_type="inner", on=("k",), num_partitions=2).filter(
        expr=col("score") > 10
    )
    assert result.take_all() == []
    assert result.schema().names == ["k", "score"]


def test_left_outer_sparse_right_keeps_suffixes(ray_start_regular_shared_2_cpus):
    left = ray.data.from_arrow(pa.table({"k": [1, 2, 3, 4, 5], "score": [7] * 5}))
    # V1 broadcasts the first block's schema, so put the sparse block first.
    right = ray.data.from_arrow(
        [pa.table({"k": [2]}), pa.table({"k": [1], "score": [9]})]
    )
    rows = left.join(
        right,
        join_type="left_outer",
        on=("k",),
        num_partitions=4,
        left_suffix="_l",
        right_suffix="_r",
    ).take_all()

    # k=2 matches a sparse row and k=3..5 have no match.
    assert sorted(rows, key=lambda row: row["k"]) == [
        {"k": k, "score_l": 7, "score_r": 9 if k == 1 else None} for k in range(1, 6)
    ]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
