import math
from typing import Any, Dict, Iterable, List, Optional, Tuple, cast

import numpy as np
import pandas as pd
import pyarrow as pa

from ray.data._internal.arrow_block import get_concat_and_sort_transform
from ray.data._internal.arrow_ops import transform_pyarrow
from ray.data._internal.execution.operators.shuffle_operators.shuffle_tasks import (
    PartitionFn,
    ReduceFn,
)
from ray.data._internal.planner.exchange.sort_task_spec import SortKey
from ray.data._internal.table_block import TableBlockAccessor, _to_search_column
from ray.data.block import BlockAccessor, BlockType
from ray.data.context import DataContext

_SAMPLE_ROWS_COLUMN = "__sort_sample_rows__"
_SAMPLE_BYTES_COLUMN = "__sort_sample_bytes__"


def _weight_columns(sort_key: SortKey) -> Tuple[str, str]:
    """Names for the per-sample weight columns that no sort column uses."""
    names = []
    for base in (_SAMPLE_ROWS_COLUMN, _SAMPLE_BYTES_COLUMN):
        name = base
        while name in sort_key.get_columns():
            name += "_"
        names.append(name)
    return names[0], names[1]


def _is_na(value: Any) -> bool:
    """``to_numpy`` renders a null key as NaN or NaT; the partitioner's
    insertion search only knows None, so boundaries must carry None."""
    return np.ndim(value) == 0 and bool(pd.isna(value))


def user_boundaries(sort_key: SortKey) -> Optional[List[Tuple]]:
    """The user's ``sort(boundaries=...)`` as the partitioner's key tuples, in
    the sort's direction; None when the user gave none."""
    if not sort_key.boundaries:
        return None
    boundaries = [(boundary,) for boundary in sort_key.boundaries]
    if sort_key.get_descending()[0]:
        boundaries.reverse()
    return boundaries


def plan_range_partitions(
    samples: List[pa.Table],
    rows_per_sample: List[float],
    bytes_per_sample: List[float],
    sort_key: SortKey,
    num_partitions: int,
    boundaries: Optional[List[Tuple]] = None,
) -> Tuple[List[Tuple], np.ndarray, np.ndarray]:
    """Range boundaries and the estimated rows and bytes of each partition.

    Each sample table holds sort-key rows drawn at random from one sorted run;
    ``rows_per_sample[i]`` and ``bytes_per_sample[i]`` are the rows and
    decoded bytes of that run each of its sampled keys stands for. Unless
    ``boundaries`` is given, the boundaries are the weighted quantiles of the
    pooled samples, so partitions are balanced by rows rather than by sample
    count. The estimates are the weights of the pooled samples that fall in
    each partition.

    Returns ``(boundaries, estimated_rows, estimated_bytes)`` with
    ``num_partitions - 1`` boundaries and ``num_partitions`` estimates.
    """
    rows_column, bytes_column = _weight_columns(sort_key)
    weighted = []
    for sample, rows, nbytes in zip(samples, rows_per_sample, bytes_per_sample):
        if sample.num_rows == 0:
            continue
        weighted.append(
            sample.append_column(
                rows_column, pa.array(np.full(sample.num_rows, float(rows)))
            ).append_column(
                bytes_column, pa.array(np.full(sample.num_rows, float(nbytes)))
            )
        )
    estimated_rows = np.zeros(num_partitions, dtype=np.int64)
    estimated_bytes = np.zeros(num_partitions, dtype=np.int64)
    if not weighted:
        if boundaries is None:
            empty = tuple(None for _ in sort_key.get_columns())
            boundaries = [empty] * (num_partitions - 1)
        return boundaries, estimated_rows, estimated_bytes

    pooled = (
        transform_pyarrow.concat(weighted, promote_types=True)
        if len(weighted) > 1
        else weighted[0]
    )
    pooled = cast(pa.Table, BlockAccessor.for_block(pooled).sort(sort_key))
    if boundaries is None:
        row_weights = pooled.column(rows_column).to_numpy()
        cumulative_rows = np.cumsum(row_weights)
        # Boundary k is the first sample at or past k/P of the total rows. A
        # row equal to a boundary falls above it, or below it when the
        # primary key is descending (see ``find_insertion_index``), so count
        # the boundary sample on that side.
        if sort_key.get_descending()[0]:
            rows_through = cumulative_rows
        else:
            rows_through = cumulative_rows - row_weights
        targets = cumulative_rows[-1] * np.arange(1, num_partitions) / num_partitions
        indices = np.minimum(
            np.searchsorted(rows_through, targets, side="left"), pooled.num_rows - 1
        )
        search_columns = [
            _to_search_column(pooled.column(col)) for col in sort_key.get_columns()
        ]
        boundaries = [
            tuple(
                None
                if (mask is not None and mask[i])
                or (mask is None and _is_na(values[i]))
                else values[i]
                for values, mask in search_columns
            )
            for i in indices.tolist()
        ]
    if boundaries:
        pieces = cast(
            List[pa.Table],
            BlockAccessor.for_block(pooled)._find_partitions_sorted(
                boundaries, sort_key
            ),
        )
    else:
        pieces = [pooled]
    for partition_id, piece in enumerate(pieces):
        if piece.num_rows:
            estimated_rows[partition_id] = int(
                piece.column(rows_column).to_numpy().sum()
            )
            estimated_bytes[partition_id] = int(
                piece.column(bytes_column).to_numpy().sum()
            )
    return boundaries, estimated_rows, estimated_bytes


def make_range_partition_fn(
    boundaries: List,
    sort_key: SortKey,
    data_context: DataContext,
) -> PartitionFn:
    """Return a function that locally sorts and range-partitions an Arrow table."""

    def _partition(block: pa.Table) -> Dict[int, pa.Table]:
        with DataContext.current(data_context):
            partitions = BlockAccessor.for_block(block).sort_and_partition(
                boundaries, sort_key
            )
        return dict(enumerate(partitions))

    return _partition


# Sample rows per output block when choosing the keys that cut the sorted inputs,
# and the cap per input run that keeps the pooled sample small for tiny targets.
_MERGE_SAMPLES_PER_BLOCK = 100
_MERGE_MAX_SAMPLES_PER_RUN = 4096
# Golden ratio fraction: successive multiples spread evenly over [0, 1).
_SAMPLE_OFFSET_STEP = 0.6180339887498949


def merge_sorted_runs(
    runs: List[pa.Table], sort_key: SortKey, target_bytes: Optional[int]
) -> Iterable[pa.Table]:
    """Merge tables that are each sorted by ``sort_key`` into sorted blocks of
    about ``target_bytes``, yielded in key order.

    Each run is cut once at keys sampled from all runs, then each block is the
    concatenation and sort of its slices. Peak memory is the inputs plus one
    block, instead of the inputs plus a concatenated and a sorted copy of all
    of them.
    """
    runs = [run for run in runs if run.num_rows > 0]
    if not runs:
        return
    runs = cast(
        List[pa.Table], TableBlockAccessor.normalize_block_types(runs, BlockType.ARROW)
    )
    total_bytes = sum(run.nbytes for run in runs)
    total_rows = sum(run.num_rows for run in runs)
    num_blocks = (
        1 if not target_bytes else max(1, math.ceil(total_bytes / target_bytes))
    )
    concat_and_sort = get_concat_and_sort_transform(DataContext.get_current())
    if num_blocks == 1:
        yield concat_and_sort(runs, sort_key, promote_types=True)
        return

    # Evenly spaced rows of a sorted run sample its distribution. The per-run
    # minimum and cap skew the sample counts, so weight each by its rows.
    columns = sort_key.get_columns()
    samples = []
    for run_index, run in enumerate(runs):
        n = max(
            num_blocks - 1,
            round(_MERGE_SAMPLES_PER_BLOCK * num_blocks * run.num_rows / total_rows),
        )
        n = min(n, _MERGE_MAX_SAMPLES_PER_RUN, run.num_rows)
        # Similar runs sampled at the same quantiles would pool into only n
        # distinct cut candidates, so each run starts at a different offset.
        offset = (run_index * _SAMPLE_OFFSET_STEP + 0.5) % 1.0
        positions = np.minimum(
            ((np.arange(n) + offset) * run.num_rows / n).astype(np.int64),
            run.num_rows - 1,
        )
        samples.append(transform_pyarrow.take_table(run.select(columns), positions))
    cuts, _, _ = plan_range_partitions(
        samples,
        [run.num_rows / sample.num_rows for run, sample in zip(runs, samples)],
        [run.nbytes / sample.num_rows for run, sample in zip(runs, samples)],
        sort_key,
        num_blocks,
    )

    slices_by_run = [
        BlockAccessor.for_block(run)._find_partitions_sorted(cuts, sort_key)
        for run in runs
    ]
    for block_idx in range(num_blocks):
        block = [slices[block_idx] for slices in slices_by_run]
        block = [piece for piece in block if piece.num_rows > 0]
        if block:
            yield concat_and_sort(block, sort_key, promote_types=True)


def make_sort_reduce_fn(
    sort_key: SortKey,
    data_context: DataContext,
) -> ReduceFn:
    """Return a reducer that merges a range partition's sorted shards into
    sorted tables of about ``target_max_block_size``."""

    def _reduce(
        partition_id: int, tables_by_input: List[List[pa.Table]]
    ) -> Iterable[pa.Table]:
        tables = tables_by_input[0]
        if not tables:
            return
        if not any(table.num_rows for table in tables):
            yield tables[0]
            return
        with DataContext.current(data_context):
            yield from merge_sorted_runs(
                tables, sort_key, data_context.target_max_block_size
            )

    return _reduce
