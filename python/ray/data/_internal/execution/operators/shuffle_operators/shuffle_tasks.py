"""Shared remote tasks + helpers for ShuffleMapOp / ShuffleReduceOp."""

import abc
import contextlib
import functools
import inspect
import logging
import math
import os
import sys
import time
import typing
from dataclasses import replace
from typing import (
    Callable,
    Dict,
    Generator,
    Iterable,
    Iterator,
    List,
    Optional,
    Tuple,
    Union,
)

import pyarrow as pa

import ray
from ray import ObjectRef
from ray.data._internal.arrow_ops import transform_pyarrow
from ray.data._internal.execution.interfaces.task_context import TaskContext
from ray.data._internal.execution.util import yield_block_with_stats
from ray.data._internal.output_buffer import BlockOutputBuffer, OutputBlockSizeOption
from ray.data._internal.table_block import TableBlockAccessor
from ray.data._internal.utils.transform_pyarrow import _create_empty_table
from ray.data.block import (
    Block,
    BlockAccessor,
    BlockExecStats,
    BlockMetadata,
    BlockMetadataWithSchema,
    BlockType,
    TaskExecWorkerStats,
)
from ray.data.context import DataContext
from ray.exceptions import GetTimeoutError

if typing.TYPE_CHECKING:
    from ray.data._internal.execution.operators.map_transformer import MapTransformer

logger = logging.getLogger(__name__)

PartitionFn = Callable[[pa.Table], Dict[int, pa.Table]]
ReduceFn = Callable[[int, List[List[pa.Table]]], Iterable[Block]]
BlockTransformer = Callable[["pa.Table"], "pa.Table"]


class TaskScopedPartitioner(abc.ABC):
    """A partitioner whose partition function depends on the map task index.

    Map tasks call ``bind(task_index)`` once and partition every block with the
    returned function. Used where mappers must not share state, e.g. random
    shuffle seeds.
    """

    @abc.abstractmethod
    def bind(self, task_index: int) -> PartitionFn:
        ...


def resolve_partition_fn(
    partition_fn: Union[PartitionFn, TaskScopedPartitioner], task_index: int
) -> PartitionFn:
    if isinstance(partition_fn, TaskScopedPartitioner):
        return partition_fn.bind(task_index)
    return partition_fn


# Peak working-set of a shuffle map/reduce task is ~2x the input bytes
SHUFFLE_PEAK_MEMORY_MULTIPLIER = 2


def _ipc_write_options(compression: Optional[str]) -> pa.ipc.IpcWriteOptions:
    """Arrow IPC write options for the given shard compression codec.

    Args:
        compression: A pyarrow codec name such as "lz4" or "zstd", or "none"
            (or None) to write shards uncompressed. See pyarrow.Codec for the
            full list of supported codecs:
            https://arrow.apache.org/docs/python/generated/pyarrow.Codec.html

    Returns:
        IpcWriteOptions for encoding shards; no compression for "none"/None.
    """
    if not compression or compression == "none":
        return pa.ipc.IpcWriteOptions()
    return pa.ipc.IpcWriteOptions(compression=pa.Codec(compression))


def _partition_blocks_to_shards(
    blocks: Tuple[Block, ...], partition_fn: PartitionFn
) -> Dict[int, List[pa.Table]]:
    """Partition each block independently, grouping shards by partition id."""
    partition_accumulators: Dict[int, List[pa.Table]] = {}
    for block in blocks:
        block = TableBlockAccessor.try_convert_block_type(
            block, block_type=BlockType.ARROW
        )
        if block.num_rows == 0:
            continue
        assert isinstance(block, pa.Table), f"Expected pa.Table, got {type(block)}"
        if any(col.num_chunks > 1 for col in block.columns):
            block = block.combine_chunks()
        block_partitions = partition_fn(block)
        for partition_id, shard in block_partitions.items():
            if shard.num_rows > 0:
                partition_accumulators.setdefault(partition_id, []).append(shard)
        del block, block_partitions
    return partition_accumulators


def _encode_partition_ipc(
    table: pa.Table,
    ipc_write_options: pa.ipc.IpcWriteOptions,
) -> pa.Buffer:
    """Encode one partition's shard as a single Arrow IPC stream."""
    if table.num_columns > 0:
        table = table.combine_chunks()

    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema, options=ipc_write_options) as writer:
        for batch in table.to_batches():
            writer.write_batch(batch)
    return sink.getvalue()


_POLARS_POOL_WARNED = False


@contextlib.contextmanager
def cap_polars_threads() -> Iterator[None]:
    """Restrict the polars thread pool to the CPUs this task was given.

    Polars reads ``POLARS_MAX_THREADS`` once at import, so the cap only
    takes if it runs first in the worker. A user-set value is left alone. If
    polars was already imported with a bigger pool, the task runs on that
    pool and the mismatch is logged once per worker. On exit the variable is
    removed again if this set it, since the worker is reused by other tasks.
    """
    set_here = "POLARS_MAX_THREADS" not in os.environ
    if set_here:
        os.environ["POLARS_MAX_THREADS"] = str(_task_cpu_reservation())
    _warn_once_if_polars_pool_exceeds_cap()
    try:
        yield
    finally:
        if set_here:
            os.environ.pop("POLARS_MAX_THREADS", None)


def with_polars_thread_cap(fn):
    """Run ``fn``, a plain or generator function, under ``cap_polars_threads``."""
    if inspect.isgeneratorfunction(fn):

        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            with cap_polars_threads():
                yield from fn(*args, **kwargs)

    else:

        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            with cap_polars_threads():
                return fn(*args, **kwargs)

    return wrapper


def _warn_once_if_polars_pool_exceeds_cap() -> None:
    pl = sys.modules.get("polars")
    if pl is None:
        return
    global _POLARS_POOL_WARNED
    if _POLARS_POOL_WARNED:
        return
    try:
        pool = int(pl.thread_pool_size())
        cap = int(os.environ["POLARS_MAX_THREADS"])
    except (AttributeError, ValueError):
        return
    if pool > cap:
        _POLARS_POOL_WARNED = True
        logger.warning(
            f"polars was imported with a {pool}-thread pool before Ray Data "
            f"could cap it at {cap}; shuffle tasks in this worker will run "
            "polars with that pool."
        )


def _task_cpu_reservation() -> int:
    """Return the CPUs reserved for the running task, at least 1.

    Outside a worker (driver, unit tests) there is no reservation: returns 1.
    """
    try:
        cpus = ray.get_runtime_context().get_assigned_resources().get("CPU", 1)
    except Exception:
        return 1
    return max(1, int(cpus))


@ray.remote  # pyrefly: ignore[no-matching-overload]
@with_polars_thread_cap
def _shuffle_map_task(
    *blocks: Block,
    partition_fn: PartitionFn,
    num_partitions: int,
    compression: Optional[str],
    block_transformer: Optional[BlockTransformer] = None,
    combine_input_blocks: bool = False,
) -> Tuple[
    Union[Tuple[BlockMetadata, Dict[int, Tuple[int, int]], "pa.Schema"], pa.Buffer],
    ...,
]:
    """Map stage: partition the input blocks and return one shard per partition."""
    stats = BlockExecStats.builder()

    # Use BlockAccessor so we also work for non-Arrow blocks (pandas, numpy)
    accessors = [BlockAccessor.for_block(b) for b in blocks]
    total_rows = sum(a.num_rows() for a in accessors)
    total_bytes = sum((a.size_bytes() or 0) for a in accessors)

    if block_transformer is not None or combine_input_blocks:
        arrow_inputs = [
            TableBlockAccessor.try_convert_block_type(b, block_type=BlockType.ARROW)
            for a, b in zip(accessors, blocks)
            if a.num_rows() > 0
        ] or [
            TableBlockAccessor.try_convert_block_type(
                blocks[0], block_type=BlockType.ARROW
            )
        ]
        combined_input = transform_pyarrow.concat(arrow_inputs, promote_types=True)
        if block_transformer is not None:
            combined_input = block_transformer(combined_input)
        shard_source_blocks: Tuple[Block, ...] = (combined_input,)
        partition_accumulators = _partition_blocks_to_shards(
            shard_source_blocks, partition_fn
        )
    else:
        shard_source_blocks = blocks
        partition_accumulators = (
            {}
            if total_rows == 0
            else _partition_blocks_to_shards(shard_source_blocks, partition_fn)
        )

    ipc_write_options = _ipc_write_options(compression)
    output_schema = TableBlockAccessor.try_convert_block_type(
        shard_source_blocks[0], block_type=BlockType.ARROW
    ).schema
    empty_shard = _encode_partition_ipc(
        _create_empty_table(output_schema), ipc_write_options
    )

    shard_sizes: Dict[int, Tuple[int, int]] = {}
    partition_bufs: List[pa.Buffer] = []
    for partition_id in range(num_partitions):
        tables = partition_accumulators.pop(partition_id, None)
        if not tables:
            partition_bufs.append(empty_shard)
            continue
        merged = (
            transform_pyarrow.concat(
                tables,
                promote_types=True,
                preserve_order=True,
            )
            if len(tables) > 1
            else tables[0]
        )
        shard_sizes[partition_id] = (merged.num_rows, merged.nbytes)
        partition_bufs.append(_encode_partition_ipc(merged, ipc_write_options))
        del merged

    input_meta = BlockAccessor.for_block(blocks[0]).get_metadata(
        block_exec_stats=stats.build(block_ser_time_s=0),
    )
    input_meta = replace(input_meta, num_rows=total_rows, size_bytes=total_bytes)
    return (input_meta, shard_sizes, output_schema), *partition_bufs


def _read_partition_ipc(buf: pa.Buffer) -> Optional[pa.Table]:
    """Decompress one partition shard."""
    if len(buf) == 0:
        return None
    reader = pa.ipc.open_stream(buf)
    schema = reader.schema
    batches: List[pa.RecordBatch] = []
    while True:
        try:
            batch = reader.read_next_batch()
        except StopIteration:
            break
        if batch.num_rows > 0:
            batches.append(batch)
    return pa.Table.from_batches(batches, schema=schema)


# Warn once a shard fetch has stalled for this fraction of the fail timeout
_REDUCE_GET_WARN_AT_FRACTION = 1 / 3


def _get_shard_batch(
    batch: List[ObjectRef],
    partition_id: int,
    batch_index: int,
    num_batches: int,
    timeout_s: float,
) -> List[Optional[pa.Buffer]]:
    """``ray.get`` a batch of shard refs, warning then failing if the fetch stalls.

    Args:
        batch: Shard ObjectRefs to fetch (a slice of one partition's shards).
        partition_id: Partition this reducer owns (for logging).
        batch_index: 0-based index of this batch within the partition.
        num_batches: Total number of batches for the partition (for logging).
        timeout_s: ``ray.get`` timeout in seconds.  A non-positive value disables
            the timeout (single blocking fetch).

    Returns:
        The dereferenced shard buffers (some entries may be ``None``).

    Raises:
        GetTimeoutError: If the shards are not available within ``timeout_s``.
    """
    if timeout_s <= 0:
        return ray.get(batch)

    wait_start_s = time.perf_counter()
    warn_timeout_s = timeout_s * _REDUCE_GET_WARN_AT_FRACTION
    try:
        return ray.get(batch, timeout=warn_timeout_s)
    except GetTimeoutError:
        logger.warning(
            f"Shuffle reduce task for partition {partition_id} has waited "
            f"{time.perf_counter() - wait_start_s:.0f}s for {len(batch)} "
            f"shard(s) in batch {batch_index + 1}/{num_batches}."
        )

    try:
        return ray.get(batch, timeout=timeout_s - warn_timeout_s)
    except GetTimeoutError:
        logger.error(
            f"Shuffle reduce task for partition {partition_id} timed out after "
            f"{time.perf_counter() - wait_start_s:.0f}s waiting for {len(batch)} "
            f"shard(s) in batch {batch_index + 1}/{num_batches}."
        )
        raise


def _gather_input_shards(
    shard_refs: List[ObjectRef],
    partition_id: int,
    batch_size: int,
    get_timeout_s: float,
) -> List[pa.Table]:
    """Fetch + decompress every shard of one input for one partition."""
    tables: List[pa.Table] = []
    num_batches = math.ceil(len(shard_refs) / batch_size) if batch_size else 0
    for batch_index, batch_start in enumerate(range(0, len(shard_refs), batch_size)):
        batch = shard_refs[batch_start : batch_start + batch_size]
        for buf in _get_shard_batch(
            batch, partition_id, batch_index, num_batches, get_timeout_s
        ):
            if buf is None:
                continue
            table = _read_partition_ipc(buf)
            if table is None:
                continue
            tables.append(table)
    return tables


@ray.remote
@with_polars_thread_cap
def _shuffle_reduce_task(
    shard_refs_by_input: List[List[ObjectRef]],
    partition_id: int,
    reduce_fn: ReduceFn,
    target_max_block_size: Optional[int],
    batch_size: int,
    get_timeout_s: float,
    map_transformer: Optional["MapTransformer"],
    map_task_context: Optional["TaskContext"],
    data_context: Optional["DataContext"],
) -> Generator[Union[Block, bytes], None, None]:
    """Reduce stage: fetch this partition's shards and run reduce_fn over them.

    ``shard_refs_by_input`` carries one shard-ref list per upstream input -- one
    for single-input shuffles (repartition/sort), several for multi-input ones
    (e.g. join).  Every input's full shard list is accumulated, then reduce_fn is
    called once with ``tables_by_input`` aligned with ``shard_refs_by_input``.

    Args:
        shard_refs_by_input: Per-input lists of ObjectRefs to this partition's
            IPC shards from every mapper.  May contain None for empty shards.
        partition_id: Partition this reducer owns.
        reduce_fn: User-supplied reduce callable.
        target_max_block_size: Output block size.  None emits blocks as-is.
        batch_size: Number of shard refs to ray.get() at a time.
        get_timeout_s: Timeout for batch ray.get().
        map_transformer: Fused downstream map applied to reduce output (or None).
        map_task_context: TaskContext for the fused map, built by the reduce op
            -- carries task_idx, op_name, the block-size override, and per-task
            kwargs (e.g. a Write's ``write_uuid``); None when nothing is fused.
        data_context: DataContext to install for the fused map (or None).
    """
    start_time_s = time.perf_counter()

    output_buffer: Optional[BlockOutputBuffer] = None

    exec_stats_builder = BlockExecStats.builder()

    def _yield_with_stats(block: Block):
        """Yield a block then its pickled metadata (streaming-gen protocol)."""
        exec_stats_builder.finish()

        def build_metadata(block_ser_time_s):
            nonlocal exec_stats_builder
            meta = BlockMetadataWithSchema.from_block(
                block,
                block_exec_stats=exec_stats_builder.build(
                    block_ser_time_s=block_ser_time_s,
                    task_idx=partition_id,
                ),
                task_exec_stats=TaskExecWorkerStats(
                    task_wall_time_s=time.perf_counter() - start_time_s,
                ),
            )
            exec_stats_builder = BlockExecStats.builder()
            return meta

        yield from yield_block_with_stats(block, build_metadata)

    def _flush(tables_by_input: List[List[pa.Table]]):
        nonlocal output_buffer
        if output_buffer is None and target_max_block_size is not None:
            output_buffer = BlockOutputBuffer(
                OutputBlockSizeOption.of(
                    target_max_block_size=target_max_block_size,
                )
            )
        for block in reduce_fn(partition_id, tables_by_input):
            # Yield raw blocks: a fused map (and `_yield_with_stats`) is applied
            # downstream of ``_reduce_output_blocks``.
            if output_buffer is None:
                yield block
            else:
                output_buffer.add_block(block)
                yield from output_buffer.iter_ready_blocks()

    def _reduce_output_blocks():
        # Gather every input's full shard list, then call reduce_fn exactly once
        # with all inputs together (no streaming: a multi-input reducer needs
        # every input's shards, and single-input reducers run blocking too).
        tables_by_input = [
            _gather_input_shards(shard_refs, partition_id, batch_size, get_timeout_s)
            for shard_refs in shard_refs_by_input
        ]
        if any(tables_by_input):
            yield from _flush(tables_by_input)

        # Finalize the buffer to flush any partial block.
        if output_buffer is not None:
            output_buffer.finalize()
            yield from output_buffer.iter_ready_blocks()

    if map_transformer is None:
        for block in _reduce_output_blocks():
            yield from _yield_with_stats(block)
    else:
        assert map_task_context is not None and data_context is not None
        with DataContext.current(data_context), TaskContext.current(map_task_context):
            from ray.data._internal.execution.operators.map_transformer import (
                TransformClock,
            )

            map_transformer.override_target_max_block_size(
                map_task_context.target_max_block_size_override
            )
            for block in map_transformer.apply_transform(
                _reduce_output_blocks(),
                map_task_context,
                clock=TransformClock(),
            ):
                if BlockAccessor.for_block(block).num_rows() == 0:
                    # An unfused MapOperator bundles empty inputs with non-empty
                    # ones, so it never emits an empty block for them; a fused
                    # map sees one partition per task and would. Drop them.
                    continue
                yield from _yield_with_stats(block)
