from typing import Dict, Iterable, List, Optional

import pyarrow as pa

from ray.data._internal.arrow_ops.transform_pyarrow import concat, hash_partition
from ray.data._internal.execution.operators.shuffle_operators.shuffle_tasks import (
    PartitionFn,
    ReduceFn,
)
from ray.data.block import Block, BlockAccessor


def _make_drop_duplicates_partition_fn(
    subset: Optional[List[str]], num_partitions: int
) -> PartitionFn:
    """Return a partition function that removes block-local duplicates first."""

    def _partition(block: pa.Table) -> Dict[int, pa.Table]:
        drop_block = BlockAccessor.for_block(block).drop_duplicates(subset)
        assert isinstance(drop_block, pa.Table)
        hash_cols = sorted(drop_block.column_names) if subset is None else subset
        if not hash_cols and drop_block.num_rows:
            # All rows share an empty key. Arrow take would lose the row count.
            return {0: drop_block}
        return hash_partition(
            drop_block, hash_cols=hash_cols, num_partitions=num_partitions
        )

    return _partition


def _make_drop_duplicates_reduce_fn(subset: Optional[List[str]]) -> ReduceFn:
    def _reduce(
        _partition_id: int, tables_by_input: List[List[pa.Table]]
    ) -> Iterable[Block]:
        tables = [table for table in tables_by_input[0] if table.num_rows > 0]
        if tables:
            # Arrow concat cannot preserve row counts for zero-column blocks.
            block = (
                concat(tables, promote_types=True)
                if tables[0].num_columns
                else tables[0]
            )
            yield BlockAccessor.for_block(block).drop_duplicates(subset)

    return _reduce
