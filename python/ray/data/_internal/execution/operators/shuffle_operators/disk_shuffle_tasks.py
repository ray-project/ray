import os
import pickle
import random
import secrets
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import (
    TYPE_CHECKING,
    Any,
    Generator,
    Iterable,
    Iterator,
    List,
    Optional,
    Tuple,
    Union,
    cast,
)

import numpy as np
import pyarrow as pa

import ray
from ray._raylet import (
    StreamingGeneratorStats,  # pyrefly: ignore[missing-module-attribute]
)
from ray.data._internal.arrow_ops import transform_pyarrow
from ray.data._internal.execution.interfaces.task_context import TaskContext
from ray.data._internal.execution.operators.map_transformer import (
    CustomOpStatsReportFn,
    _noop_report_custom_op_stats,
)
from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_runtime import (  # noqa: E402,E501
    ShuffleDiskError,
    ShuffleHandle,
    _append_record,
    _compute_prefetch_layout,
    _counts_to_array,
    _decode_records,
    _encode_shard,
    _fetch_members,
    _group_by_server,
    _is_disk_exhausted,
    _NodeTable,
    _order_by_map_id,
    _partition_input,
    _PartitionWriter,
    _PwriteSink,
    _record_ends,
    _RunTable,
    _write_run_index,
    disk_shuffle_dirs,
    handle_to_block,
)

# PartitionFn/ReduceFn/BlockTransformer contracts are shared with the
# object-store variant.
from ray.data._internal.execution.operators.shuffle_operators.shuffle_tasks import (  # noqa: E402,E501
    BlockTransformer,
    PartitionFn,
    ReduceFn,
    TaskScopedPartitioner,
    resolve_partition_fn,
    with_polars_thread_cap,
)
from ray.data._internal.output_buffer import (
    BlockOutputBuffer,
    OutputBlockSizeOption,
)
from ray.data._internal.table_block import TableBlockAccessor
from ray.data._internal.utils.transform_pyarrow import (
    _create_empty_table,
    _is_pa_extension_type,
)
from ray.data.block import (
    Block,
    BlockAccessor,
    BlockExecStats,
    BlockMetadataWithSchema,
    BlockStatsOverride,
    BlockType,
    TaskExecWorkerStats,
)
from ray.data.context import DataContext

if TYPE_CHECKING:
    from ray.data._internal.planner.exchange.sort_task_spec import SortKey

# CAP on fetch connections per reducer: n_threads = min(#file-servers, this).
_DEFAULT_FETCH_THREADS = 16

# Chunks per partition share of a sorted run: more chunks mean less over-fetch
# (at most two partial chunks per run), fewer mean fewer IPC decodes per reducer.
_SORT_RUN_CHUNKS_PER_PARTITION = 8
_SORT_RUN_MIN_CHUNK_BYTES = 64 * 1024


def _write_disk_shuffle_file(
    blocks: Iterable[Block],
    *,
    partition_fn: Union[PartitionFn, TaskScopedPartitioner],
    num_partitions: int,
    out_dir: str,
    map_id: int,
    shuffle_id: str,
    compression: Optional[str],
    block_transformer: Optional[BlockTransformer],
) -> ShuffleHandle:
    """Partition ``blocks``, append each partition's IPC frame to this node's
    file for it (``out_dir/node_{node_id}_p{p}.shf``) and return the
    ``ShuffleHandle`` the regroup folds into its node table. Shuffle bytes
    never enter the object store.

    - Every map task on a node appends to the same per-partition files, in
      one ``O_APPEND`` ``writev`` per record (``_append_record``), so there
      is no coordinator and a reducer fetches one file per node. A partition
      over ``_MAX_RECORD_DECODED_BYTES`` becomes several records.
    - Records carry the map id and a per-attempt token. A failed attempt's
      records stay in the files with a token the regroup never commits;
      reducers skip them.
    - Files are removed with the shuffle directory in
      ``teardown_disk_shuffle``.

    Args:
        blocks: Input blocks to partition.
        partition_fn: Hash partitioner returning ``Dict[partition_id, Table]``.
        num_partitions: Total downstream partitions M.
        out_dir: This node's directory for the shuffle's partition files.
        map_id: This map task's index.
        shuffle_id: Unique per-shuffle id; part of the file server's actor name.
        compression: Arrow IPC codec name (e.g. "lz4", "zstd") or None.
        block_transformer: Optional transform applied to the concatenation of
            all input blocks before partitioning (e.g. map-side partial
            aggregation). May change the block schema.

    Returns:
        ShuffleHandle describing the on-disk records for reducers to fetch.
    """
    if block_transformer is not None:
        # The transformer (map-side combiner) needs the whole input at once.
        blocks = list(blocks)
        arrow_inputs = [
            TableBlockAccessor.try_convert_block_type(block, block_type=BlockType.ARROW)
            for block in blocks
            if BlockAccessor.for_block(block).num_rows() > 0
        ] or [
            # Run on an empty typed block so a global aggregate over empty
            # input still produces its identity row.
            TableBlockAccessor.try_convert_block_type(block, block_type=BlockType.ARROW)
            for block in blocks[:1]
        ]
        if arrow_inputs:
            combined_input = transform_pyarrow.concat(arrow_inputs, promote_types=True)
            blocks = (block_transformer(combined_input),)
    node_id = ray.get_runtime_context().get_node_id()

    os.makedirs(out_dir, exist_ok=True)
    # The node id is part of the file name: raylets that share a temp dir
    # (several raylets on one host, TMPDIR on a shared filesystem) share
    # ``out_dir``, and each node's file server must serve only the records
    # its own map tasks wrote, or a reducer decodes them once per node.
    prefix = os.path.join(out_dir, f"node_{node_id}")
    # Tells this attempt's records from those a dead earlier attempt of the
    # same map task left in the files.
    attempt_token = secrets.randbits(64)
    writer = _PartitionWriter(prefix, map_id, attempt_token, compression)
    partition_fn = resolve_partition_fn(partition_fn, map_id)
    output_schema: Optional[pa.Schema] = None
    for block in blocks:
        # Accept any Ray Data Block (Arrow / pandas / ...) at the boundary and
        # normalize to ``pa.Table`` here. Downstream (partition_fn, IPC
        # serialize) is Arrow-only. No-op when already Arrow.
        if not isinstance(block, pa.Table):
            block = BlockAccessor.for_block(block).to_arrow()
        if output_schema is None:
            # First-seen schema; reducer uses it to type empty partitions
            # (ShuffleHandle["schema"]).
            output_schema = getattr(block, "schema", None)
        if block.num_rows == 0:
            continue
        for partition_id, shard in partition_fn(block).items():
            writer.add_shard(partition_id, shard)
    writer.flush_all()

    return {
        "path": prefix,
        # Dense [num_partitions] end offsets of this task's last record in
        # ``{prefix}_p{p}.shf``; the regroup folds them into file sizes.
        "record_ends": _record_ends(writer.index, num_partitions),
        "shuffle_id": shuffle_id,
        "node_id": node_id,
        "map_id": map_id,
        "attempt_token": attempt_token,
        # Dense [num_partitions] row counts; empty-gating uses this, not nbytes.
        "num_rows": _counts_to_array(writer.rows_per_partition, num_partitions),
        # Dense [num_partitions] decoded tbl.nbytes; reduce memory estimates.
        "decoded_bytes": _counts_to_array(
            writer.decoded_bytes_per_partition, num_partitions
        ),
        "schema": output_schema,
    }


class DiskShuffleWriteFn:
    """Block transform that closes a disk-shuffle map task: partition the
    task's blocks, append them to the node's per-partition files, and yield
    the handle block (``handle_to_block``).

    The handle block is a one-row stand-in for the rows written to the files,
    so the writer reports those rows and their decoded bytes as the block's
    ``BlockStatsOverride``. Stats, progress bars and row estimates then
    describe the shuffled data, while object store accounting still sees the
    small handle.
    """

    def __init__(
        self,
        *,
        partition_fn: Union[PartitionFn, TaskScopedPartitioner],
        num_partitions: int,
        out_dir: str,
        shuffle_id: str,
        compression: Optional[str],
        block_transformer: Optional[BlockTransformer],
    ):
        self._partition_fn = partition_fn
        self._num_partitions = num_partitions
        self._out_dir = out_dir
        self._shuffle_id = shuffle_id
        # Raw ``DataContext.shuffle_compression``, as the object-store
        # ShuffleMapOp passes it. Normalization (casing and the "none"
        # sentinel) lives in ``_codec_for``, which both the map (encode) and
        # reduce (decode) sides go through, so they can't disagree on the codec.
        self._compression = compression
        self._block_transformer = block_transformer

    @with_polars_thread_cap
    def __call__(
        self,
        blocks: Iterable[Block],
        ctx: "TaskContext",
        report_custom_op_stats: CustomOpStatsReportFn = _noop_report_custom_op_stats,
    ) -> Iterator[Block]:
        handle = _write_disk_shuffle_file(
            blocks,
            partition_fn=self._partition_fn,
            num_partitions=self._num_partitions,
            out_dir=self._out_dir,
            map_id=ctx.task_idx,
            shuffle_id=self._shuffle_id,
            compression=self._compression,
            block_transformer=self._block_transformer,
        )
        # Rows written, after any map-side combiner, and their decoded (not
        # on-disk) bytes, the unit every other block's size is measured in.
        # int(): the handle holds numpy sums, and BlockStats requires ints.
        report_custom_op_stats(
            BlockStatsOverride(
                num_rows=int(handle["num_rows"].sum()),
                size_bytes=int(handle["decoded_bytes"].sum()),
            )
        )
        yield handle_to_block(handle)


def _sort_run_chunk_rows(
    num_rows: int, nbytes: int, num_partitions: int, max_chunk_bytes: Optional[int]
) -> int:
    """Rows per chunk of a sorted run (see ``_SORT_RUN_CHUNKS_PER_PARTITION``)."""
    if num_rows == 0 or nbytes == 0:
        return max(1, num_rows)
    chunk_bytes = nbytes / (num_partitions * _SORT_RUN_CHUNKS_PER_PARTITION)
    chunk_bytes = max(chunk_bytes, _SORT_RUN_MIN_CHUNK_BYTES)
    if max_chunk_bytes is not None:
        chunk_bytes = min(chunk_bytes, max_chunk_bytes)
    return max(1, int(chunk_bytes * num_rows / nbytes))


def _to_arrow(block: Block) -> pa.Table:
    """Accept any Ray Data Block (Arrow / pandas / ...) at the boundary and
    normalize to ``pa.Table``; downstream (sorting, IPC serialize) is
    Arrow-only. No-op when already Arrow."""
    if isinstance(block, pa.Table):
        return block
    return BlockAccessor.for_block(block).to_arrow()


def _write_disk_sort_run(
    blocks: Iterable[Block],
    *,
    sort_key: "SortKey",
    num_partitions: int,
    sample_rows: int,
    max_chunk_bytes: Optional[int],
    out_dir: str,
    map_id: int,
    shuffle_id: str,
    compression: Optional[str],
) -> ShuffleHandle:
    """Sort ``blocks`` by ``sort_key`` and write the sorted run to its own
    file in ``out_dir`` as consecutive chunk records, returning the
    ``ShuffleHandle`` the regroup computes the range boundaries from.

    Unlike ``_write_disk_shuffle_file`` the run is not partitioned: the range
    boundaries are not known when the task runs. Instead a chunk index with
    each chunk's first key is written next to the run (``_write_run_index``),
    from which the node's file server later picks the chunks that can hold a
    reducer's key range, and the handle carries a key sample (``sample_rows``
    keys of the run at random positions) for the boundaries. Chunks
    are records (``_append_record``) so reducers decode them like any
    shuffle file; the file is this attempt's own, so a retried task never
    appends to a dead attempt's file.

    Args:
        blocks: Input blocks; sorted together as one run.
        sort_key: Sort columns and directions.
        num_partitions: Number of reducers, which sizes the chunks.
        sample_rows: Upper bound on the number of sampled keys.
        max_chunk_bytes: Upper bound on a chunk's decoded size, or None for
            no bound.
        out_dir: This node's directory for the shuffle's files.
        map_id: This map task's index.
        shuffle_id: Unique per-shuffle id; part of the file server's actor name.
        compression: Arrow IPC codec name (e.g. "lz4", "zstd") or None.

    Returns:
        ShuffleHandle describing the on-disk run.
    """
    node_id = ray.get_runtime_context().get_node_id()
    output_schema: Optional[pa.Schema] = None
    tables: List[pa.Table] = []
    for block in blocks:
        block = _to_arrow(block)
        if output_schema is None:
            output_schema = getattr(block, "schema", None)
        if block.num_rows > 0:
            tables.append(block)

    key_columns = sort_key.get_columns()
    if tables:
        # Promote compatible schemas (e.g. null vs int64 column) as the
        # partitioned writer does; plain ``pa.concat_tables`` would reject them.
        run = (
            transform_pyarrow.concat(tables, promote_types=True)
            if len(tables) > 1
            else tables[0]
        )
        del tables
        # The only check of the sort key against the sorted rows: the op's
        # first input isn't their schema once upstream ops fuse into it.
        sort_key.validate_schema(run.schema)
        run = cast(pa.Table, BlockAccessor.for_block(run).sort(sort_key))
        output_schema = run.schema
        keys = run.select(key_columns)
    else:
        run = None
        sort_key.validate_schema(output_schema)
        # An empty input may have no columns at all (validate_schema allows it).
        keys = (
            _create_empty_table(output_schema).select(key_columns)
            if output_schema is not None
            and set(key_columns) <= set(output_schema.names)
            else pa.table({})
        )

    os.makedirs(out_dir, exist_ok=True)
    attempt_token = secrets.randbits(64)
    path = os.path.join(out_dir, f"run_{map_id}_{attempt_token:016x}.shf")
    chunk_index: List[Tuple[int, int]] = []
    chunk_starts: List[int] = []
    if run is not None:
        rows_per_chunk = _sort_run_chunk_rows(
            run.num_rows, run.nbytes, num_partitions, max_chunk_bytes
        )
        # Once per run: native combine is safe iff no column is an extension type.
        combine_native_ok = not any(_is_pa_extension_type(f.type) for f in run.schema)
        for start in range(0, run.num_rows, rows_per_chunk):
            chunk = run.slice(start, rows_per_chunk)
            buf = _encode_shard(chunk, compression, combine_native_ok)
            chunk_index.append(_append_record(path, map_id, attempt_token, buf))
            chunk_starts.append(start)

    num_rows = run.num_rows if run is not None else 0
    if num_rows > 0:
        # Random positions, not every k-th row: runs with the same distribution
        # would sample the same quantiles, leaving only k distinct boundaries.
        rng = np.random.default_rng(map_id)
        positions = rng.choice(
            num_rows, min(max(1, sample_rows), num_rows), replace=False
        )
        key_sample = transform_pyarrow.take_table(keys, np.sort(positions))
        _write_run_index(
            path,
            np.asarray(chunk_index, dtype=np.int64).reshape(-1, 2),
            transform_pyarrow.take_table(keys, np.asarray(chunk_starts)),
        )
    else:
        key_sample = keys
    return {
        "path": path,
        "shuffle_id": shuffle_id,
        "node_id": node_id,
        "map_id": map_id,
        "attempt_token": attempt_token,
        "schema": output_schema,
        "key_sample": key_sample,
        "run_num_rows": num_rows,
        "run_decoded_bytes": run.nbytes if run is not None else 0,
    }


class DiskSortRunWriteFn:
    """Block transform that closes a disk sort map task: sort the task's
    blocks, write the run to its own file in chunk records, and yield the
    handle block (``handle_to_block``). See ``_write_disk_sort_run``.
    """

    def __init__(
        self,
        *,
        sort_key: "SortKey",
        num_partitions: int,
        sample_rows: int,
        max_chunk_bytes: Optional[int],
        out_dir: str,
        shuffle_id: str,
        compression: Optional[str],
    ):
        self._sort_key = sort_key
        self._num_partitions = num_partitions
        self._sample_rows = sample_rows
        self._max_chunk_bytes = max_chunk_bytes
        self._out_dir = out_dir
        self._shuffle_id = shuffle_id
        self._compression = compression

    @with_polars_thread_cap
    def __call__(
        self,
        blocks: Iterable[Block],
        ctx: "TaskContext",
        report_custom_op_stats: CustomOpStatsReportFn = _noop_report_custom_op_stats,
    ) -> Iterator[Block]:
        handle = _write_disk_sort_run(
            blocks,
            sort_key=self._sort_key,
            num_partitions=self._num_partitions,
            sample_rows=self._sample_rows,
            max_chunk_bytes=self._max_chunk_bytes,
            out_dir=self._out_dir,
            map_id=ctx.task_idx,
            shuffle_id=self._shuffle_id,
            compression=self._compression,
        )
        # The handle stands in for the sorted run, as in ``DiskShuffleWriteFn``.
        report_custom_op_stats(
            BlockStatsOverride(
                num_rows=int(handle["run_num_rows"]),
                size_bytes=int(handle["run_decoded_bytes"]),
            )
        )
        yield handle_to_block(handle)


@ray.remote  # pyrefly: ignore[no-matching-overload]
@with_polars_thread_cap
def _disk_shuffle_reduce_task(
    *tables_by_input: Union[_NodeTable, _RunTable],
    partition_id: int,
    reduce_fn: ReduceFn,
    fetch_threads: int,
    target_max_block_size: Optional[int],
    map_transformer: Optional[Any],
    map_task_context: Optional["TaskContext"],
    data_context: Optional["DataContext"],
    emit_empty_partition: bool = True,
) -> Generator[Union[Block, bytes], None, None]:
    """Reduce stage: fetch this partition's shards from every mapper node (over
    Arrow Flight, or straight from disk for this task's own node), run
    ``reduce_fn`` on the accumulated tables, and yield ``(block, pickled
    metadata)`` pairs. Shuffle bytes stay out of the Ray object store: they
    land in a per-partition local staging file, then this task decodes from
    that file.

    Fetch + decode are pipelined: one thread per mapper node pwrites its
    records into this partition's ``reduce_p{partition_id}.bin`` at
    pre-assigned offsets, and this generator ``pread``-decodes each region as
    its future completes.

    Args:
        *tables_by_input: One node table per upstream input (one for
            repartition/sort/aggregate, two for join), shared by every
            partition; see ``_partition_input``. The table lists passed to
            ``reduce_fn`` are aligned with this order.
        partition_id: Partition this reducer owns.
        reduce_fn: User-supplied reduce callable.
        fetch_threads: Concurrent per-file-server fetch threads.
        target_max_block_size: Output block size cap. None emits as-is.
        map_transformer: Fused downstream map applied to the full reduce
            output stream (or None).
        map_task_context: TaskContext for the fused map, or None.
        data_context: DataContext to install for the fused map, or None.
        emit_empty_partition: If True (default), a single-input partition with
            no shards yields one schema-typed empty block, or nothing if no
            mapper reported a schema. Aggregations pass False (the mappers'
            pre-finalize schema would conflict with finalized partitions).
            Multi-input reduces always run reduce_fn.
    """
    start_time_s = time.perf_counter()

    num_inputs = len(tables_by_input)
    inputs = [_partition_input(table, partition_id) for table in tables_by_input]
    sources_by_input: List[List[Any]] = [inp.sources for inp in inputs]
    schemas_by_input: List[Optional[pa.Schema]] = [inp.schema for inp in inputs]
    output_schema: Optional[pa.Schema] = next(
        (s for s in schemas_by_input if s is not None), None
    )

    def _with_typed_empty_inputs(
        tables_by_input: List[List[pa.Table]],
    ) -> List[List[pa.Table]]:
        if num_inputs == 1:
            return tables_by_input
        out: List[List[pa.Table]] = []
        for tables, schema in zip(tables_by_input, schemas_by_input):
            if not tables and schema is not None:
                tables = [_create_empty_table(schema)]
            out.append(tables)
        return out

    exec_stats_builder = BlockExecStats.builder()

    def _yield_with_stats(block: Block):
        """Yield ``block`` then its pickled metadata. The two-yield protocol
        lets the executor slot ``StreamingGeneratorStats`` in between for
        accurate ``block_ser_time_s``."""
        nonlocal exec_stats_builder
        exec_stats_builder.finish()
        gen_stats: StreamingGeneratorStats = yield block
        exec_stats = exec_stats_builder.build(
            block_ser_time_s=(gen_stats.object_creation_dur_s if gen_stats else None),
            task_idx=partition_id,
        )
        exec_stats_builder = BlockExecStats.builder()
        yield pickle.dumps(
            BlockMetadataWithSchema.from_block(
                block,
                block_exec_stats=exec_stats,
                task_exec_stats=TaskExecWorkerStats(
                    task_wall_time_s=time.perf_counter() - start_time_s,
                ),
            )
        )

    def _emit_blocks(blocks):
        """Apply fused map (if any) over the full reduce stream, then yield."""
        if map_transformer is None:
            for block in blocks:
                yield from _yield_with_stats(block)
            return
        assert map_task_context is not None and data_context is not None
        with DataContext.current(data_context), TaskContext.current(map_task_context):
            from ray.data._internal.execution.operators.map_transformer import (
                TransformClock,
            )

            map_transformer.override_target_max_block_size(
                map_task_context.target_max_block_size_override
            )
            for out_block in map_transformer.apply_transform(
                blocks, map_task_context, clock=TransformClock()
            ):
                yield from _yield_with_stats(out_block)

    if num_inputs == 1:

        def _no_input_blocks():
            # No mapper saw a block (e.g. an empty aggregation upstream), so there
            # is no schema to type an empty block with.
            if not emit_empty_partition or output_schema is None:
                return
            yield _create_empty_table(output_schema)

    else:

        def _no_input_blocks():
            yield from reduce_fn(
                partition_id,
                _with_typed_empty_inputs([[] for _ in range(num_inputs)]),
            )

    if not any(sources_by_input):
        yield from _emit_blocks(_no_input_blocks())
    else:
        shuffle_id = next(s for srcs in sources_by_input for s in srcs).shuffle_id
        _, staging_dir = disk_shuffle_dirs(shuffle_id)
        os.makedirs(staging_dir, exist_ok=True)
        prefetch_file = os.path.join(staging_dir, f"reduce_p{partition_id}.bin")

        groups_by_input = [_group_by_server(srcs) for srcs in sources_by_input]
        flat_groups = [group for groups in groups_by_input for group in groups]
        # Committed attempt token per map id, per fetch group's input.
        committed_token_by_map_id_by_group = [
            inp.committed_token_by_map_id
            for inp, groups in zip(inputs, groups_by_input)
            for _ in groups
        ]

        try:
            # Fetch each source region in parallel, pwrite at pre-assigned offsets
            # into this partition's staging file (disjoint → lock-free). Buffered
            # pwrite lands in page cache so the decode-side ``pread``s hit cache.
            total_size, base_offsets, node_sizes = _compute_prefetch_layout(flat_groups)

            # One slot per fetch group so regions decode as they land;
            # _order_by_map_id restores map task order afterwards.
            records_by_group: List[List[Tuple[int, pa.Table]]] = [
                [] for _ in flat_groups
            ]
            output_buffer: Optional[BlockOutputBuffer] = None
            # Codec from data_context.shuffle_compression (same field the map used).
            _compression = (
                data_context if data_context is not None else DataContext.get_current()
            ).shuffle_compression

            def _flush(tables_by_input: List[List[pa.Table]]):
                """Call reduce_fn on ``tables_by_input`` and yield reshaped raw blocks.

                Fused map / stats are applied downstream of ``_reduce_output_blocks``.
                """
                nonlocal output_buffer
                if output_buffer is None and target_max_block_size is not None:
                    output_buffer = BlockOutputBuffer(
                        OutputBlockSizeOption.of(
                            target_max_block_size=target_max_block_size,
                        )
                    )
                tables_by_input = _with_typed_empty_inputs(tables_by_input)
                for block in reduce_fn(partition_id, tables_by_input):
                    if output_buffer is None:
                        # target_max_block_size=None: emit blocks as-is.
                        yield block
                    else:
                        output_buffer.add_block(block)
                        while output_buffer.has_next():
                            yield output_buffer.next()

            def _reduce_output_blocks():
                # O_RDWR: same fd serves ``os.pwrite`` from fetch threads AND
                # ``os.pread`` from decode. Plain file I/O (no ``pa.memory_map``).
                fd = os.open(prefetch_file, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
                try:
                    if total_size > 0:
                        try:
                            os.posix_fallocate(  # pyrefly: ignore[missing-attribute]
                                fd, 0, total_size
                            )  # Linux only
                        except AttributeError:
                            # posix_fallocate not on this platform (macOS /
                            # Windows / minimal Python). Fall back to sparse
                            # ftruncate; pwrite allocates blocks on demand and
                            # will surface a real ENOSPC if the disk fills.
                            os.ftruncate(fd, total_size)
                        except OSError as e:
                            if _is_disk_exhausted(e):
                                raise ShuffleDiskError(
                                    f"Disk exhausted pre-allocating {total_size} "
                                    f"bytes for {prefetch_file}: {e}"
                                ) from e
                            raise

                    n_threads = min(len(flat_groups), max(1, fetch_threads))
                    work = list(
                        zip(
                            range(len(flat_groups)),
                            base_offsets,
                            node_sizes,
                            flat_groups,
                        )
                    )
                    # Randomize submission order per reducer (seeded by partition_id →
                    # deterministic/retry-stable) so concurrent fan-in spreads evenly
                    # across file servers. Disjoint offsets make reordering safe.
                    if work:
                        random.Random(partition_id).shuffle(work)

                    local_node_id = ray.get_runtime_context().get_node_id()
                    with ThreadPoolExecutor(max_workers=n_threads) as ex:
                        futs = {
                            ex.submit(
                                _fetch_members,
                                _PwriteSink(fd, base),
                                group.shuffle_id,
                                group.node_id,
                                group.members,
                                local_node_id,
                            ): (base, size, group_idx)
                            for group_idx, base, size, group in work
                        }
                        for fut in as_completed(futs):
                            fut.result()
                            base, size, group_idx = futs[fut]
                            if size > 0:
                                records_by_group[group_idx] = _decode_records(
                                    fd,
                                    base,
                                    size,
                                    committed_token_by_map_id_by_group[group_idx],
                                    _compression,
                                )

                    # Decoded: unlink now so the kernel drops its dirty pages.
                    decoded_fd, fd = fd, -1
                    os.close(decoded_fd)
                    try:
                        os.unlink(prefetch_file)
                    except OSError:
                        pass

                    accum_tables_by_input: List[List[pa.Table]] = []
                    start = 0
                    for inp, groups in zip(inputs, groups_by_input):
                        end = start + len(groups)
                        if inp.key_range is None:
                            tables = _order_by_map_id(records_by_group[start:end])
                        else:
                            records = [
                                rec
                                for group in records_by_group[start:end]
                                for rec in group
                            ]
                            records.sort(key=lambda rec: rec[0])
                            tables = inp.key_range.trim_records(records)
                        accum_tables_by_input.append(tables)
                        start = end
                    # Chunks that trim to nothing leave an empty partition,
                    # the same as one with no sources.
                    if any(accum_tables_by_input):
                        yield from _flush(accum_tables_by_input)
                    else:
                        yield from _no_input_blocks()
                    if output_buffer is not None:
                        output_buffer.finalize()
                        yield from output_buffer.iter_ready_blocks()
                finally:
                    if fd >= 0:
                        os.close(fd)

            yield from _emit_blocks(_reduce_output_blocks())
        finally:
            # Unlink this reducer's own file.
            try:
                os.unlink(prefetch_file)
            except OSError:
                pass
