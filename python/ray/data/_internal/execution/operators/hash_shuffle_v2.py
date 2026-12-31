from typing import Dict, Iterable, List

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ray.data._internal.arrow_ops.transform_pyarrow import hash_partition, take_table
from ray.data._internal.execution.operators.shuffle_operators.shuffle_tasks import (
    PartitionFn,
    ReduceFn,
)


def _drop_null_key_rows(block: pa.Table, key_columns: List[str]) -> pa.Table:
    """Drop rows with a null in any key column. NaN is a value, not a null."""
    keep = None
    for name in key_columns:
        column = block.column(name)
        if column.null_count:
            valid = pc.is_valid(column)
            keep = valid if keep is None else pc.and_(keep, valid)
    if keep is None:
        return block
    return take_table(block, np.flatnonzero(keep.to_numpy()))


def _make_hash_partition_fn(
    key_columns: List[str], num_partitions: int, *, drop_null_keys: bool = False
) -> PartitionFn:
    """Return a partition function that hash-partitions by key_columns.

    With ``drop_null_keys``, rows with a null in any key column are left out of
    every partition.
    """

    def _partition(block: pa.Table) -> Dict[int, pa.Table]:
        if drop_null_keys:
            block = _drop_null_key_rows(block, key_columns)
        return hash_partition(
            block, hash_cols=key_columns, num_partitions=num_partitions
        )

    return _partition


def _make_slice_partition_fn(num_partitions: int) -> PartitionFn:
    """Return a partitioner that assigns balanced contiguous slices in order."""

    def _partition(block: pa.Table) -> Dict[int, pa.Table]:
        partitions: Dict[int, pa.Table] = {}
        num_rows = block.num_rows
        if num_rows == 0:
            return partitions

        num_slices = min(num_partitions, num_rows)
        slice_size, remainder = divmod(num_rows, num_slices)
        row_start = 0
        for partition_id in range(num_slices):
            current_slice_size = slice_size + (1 if partition_id < remainder else 0)
            partitions[partition_id] = block.slice(row_start, current_slice_size)
            row_start += current_slice_size
        return partitions

    return _partition


def _concat_reduce(
    partition_id: int, tables_by_input: List[List[pa.Table]]
) -> Iterable[pa.Table]:
    """Concatenate all shards of a (single-input) partition into one block."""
    tables = tables_by_input[0]
    if not tables:
        return
    yield pa.concat_tables(tables) if len(tables) > 1 else tables[0]


def _sort_reduce(key_columns: List[str]) -> ReduceFn:
    """Return a reduce function that concatenates then sorts by key_columns.

    Requires blocking mode because sorting needs all shards before emitting.
    """

    def _reduce(
        partition_id: int, tables_by_input: List[List[pa.Table]]
    ) -> Iterable[pa.Table]:
        tables = tables_by_input[0]
        if not tables:
            return
        combined = pa.concat_tables(tables) if len(tables) > 1 else tables[0]
        yield combined.sort_by([(k, "ascending") for k in key_columns])

    return _reduce
