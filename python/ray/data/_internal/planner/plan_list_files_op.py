"""Physical planner for the V2 ``ListFiles`` source operator.

Emits ``FileManifest`` blocks by (a) sharding user-supplied paths into
parallel listing tasks, (b) invoking the configured ``FileIndexer`` (which
shuffles listed files after path discovery and before metadata fetch when a
shuffle config is set), and optionally (c) size-balanced bucketing before
the downstream ``ReadFiles`` physical op consumes them.

A later FileDiscovery physical step will split path listing from metadata
fetch; this planner only relocates shuffle into the indexer.

Checkpoint filtering is not attached here — it's wrapped around the
downstream ``ReadFiles`` physical op by
:func:`plan_read_files_op_with_checkpoint_filter`, matching V1's
dispatch pattern.
"""
from __future__ import annotations

import logging
import math
from functools import partial
from typing import List, cast

import numpy as np
import pyarrow as pa

import ray
from ray.data._internal.compute import (
    ActorPoolStrategy,
    ComputeStrategy,
    TaskPoolStrategy,
)
from ray.data._internal.datasource_v2.common.listing_utils import (
    list_files_for_each_block,
    partition_files_per_task,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import PATH_COLUMN_NAME
from ray.data._internal.execution.execution_flags import actor_only_backend_enabled
from ray.data._internal.execution.interfaces import (
    BlockEntry,
    PhysicalOperator,
    RefBundle,
)
from ray.data._internal.execution.operators.input_data_buffer import (
    InputDataBuffer,
)
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.operators.map_transformer import (
    BlockMapTransformFn,
    MapTransformer,
    MapTransformFn,
)
from ray.data._internal.logical.operators import ListFiles
from ray.data._internal.untrusted_unpickling import guard_iterator
from ray.data.block import Block, BlockAccessor
from ray.data.context import DataContext
from ray.types import ObjectRef

logger = logging.getLogger(__name__)


def _guarded_list_files_for_each_block(blocks, ctx, **kwargs):
    # Listing tasks parse file footers: set the forbid flag.
    yield from guard_iterator(partial(list_files_for_each_block, blocks, ctx, **kwargs))


# Cap on the number of parallel listing tasks. In practice most reads
# pass a single directory (one task); this matters when users hand in
# thousands of explicit paths.
DEFAULT_MAX_NUM_LIST_FILES_TASKS = 200

# Under the actor-only backend, the fewest paths one listing block holds. A
# listing task per path costs an actor round trip for a single stat, so small
# path lists go in one block; large ones still split up to the cap above.
ACTOR_ONLY_MIN_PATHS_PER_LISTING_BLOCK = 256


def _num_listing_blocks(
    *, num_paths: int, should_parallelize: bool, min_paths_per_block: int
) -> int:
    """Number of blocks the input paths are split into, one listing task each.

    A single prefix (the common case) lists in one block -> 1.
    """
    if should_parallelize and num_paths:
        return min(
            DEFAULT_MAX_NUM_LIST_FILES_TASKS,
            math.ceil(num_paths / min_paths_per_block),
        )
    return 1


def _listing_compute_strategy(
    *, num_listing_blocks: int, data_context: DataContext
) -> ComputeStrategy:
    """An unsized task pool (one task per block), or under the actor-only
    backend an autoscaling actor pool of 1 up to one actor per block.

    Execution starts once one actor is up, as it does with tasks. Sized
    explicitly: an unsized task pool would promote to an unbounded actor pool.
    """
    if actor_only_backend_enabled(data_context):
        return ActorPoolStrategy(min_size=1, max_size=num_listing_blocks)
    return TaskPoolStrategy()


def plan_list_files_op(
    op: ListFiles,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> MapOperator:
    assert len(physical_children) == 0

    # NOTE: Avoid capturing ``op`` inside closures — only its field values.
    file_extensions = op.file_extensions
    partition_filter = op.partition_filter
    filesystem = op.filesystem
    indexer = op.file_indexer
    partitioner = op.file_partitioner

    shuffle_config = op.shuffle_config_factory()

    # A single task is required when shuffle needs one global RNG over the full
    # listing (the indexer shuffles after path discovery), when the partitioner
    # packs globally (it must see every listing row, not just this shard's), or
    # when planning already listed the files (they go in one bundle).
    should_parallelize = (
        shuffle_config is None
        and not (partitioner is not None and partitioner.requires_global_input)
        and op.prelisted_file_infos is None
    )
    num_listing_blocks = _num_listing_blocks(
        num_paths=len(op.paths),
        should_parallelize=should_parallelize,
        # One path per block keeps the classic backend's split unchanged.
        min_paths_per_block=(
            ACTOR_ONLY_MIN_PATHS_PER_LISTING_BLOCK
            if actor_only_backend_enabled(data_context)
            else 1
        ),
    )

    transform_fns: List[MapTransformFn] = [
        BlockMapTransformFn(
            partial(
                _guarded_list_files_for_each_block,
                indexer=indexer,
                filesystem=filesystem,
                prelisted_file_infos=op.prelisted_file_infos is not None,
                file_extensions=file_extensions,
                partition_filter=partition_filter,
                partition_pruner=op.partition_pruner,
                preserve_order=data_context.execution_options.preserve_order,
                # Pushed-down read constraints; metadata-aware indexers use them
                # to prune row groups, stop early, and size projected columns.
                predicate=op.predicate,
                limit=op.limit,
                projected_columns=op.projected_columns,
                shuffle_config=shuffle_config,
                execution_idx=data_context._execution_idx,
            ),
            # Disable block-shaping: produce manifest blocks as-is.
            disable_block_shaping=True,
        ),
    ]

    if partitioner is not None:
        if num_listing_blocks > 1:
            partitioner = partitioner.for_listing_shard()
        transform_fns.append(
            BlockMapTransformFn(
                partition_files_per_task(partitioner),
                disable_block_shaping=True,
            )
        )

    map_transformer = MapTransformer(transform_fns)

    map_op = MapOperator.create(
        map_transformer,
        _create_input_data_buffer(
            op,
            data_context,
            should_parallelize=should_parallelize,
            num_listing_blocks=num_listing_blocks,
        ),
        data_context,
        name="ListFiles",
        # Listing is extremely fast; default backpressure would starve the
        # downstream reader of inputs.
        generator_backpressure_disabled=True,
        compute_strategy=_listing_compute_strategy(
            num_listing_blocks=num_listing_blocks, data_context=data_context
        ),
        # Don't fuse into the downstream ``ReadFiles`` — listing and reading
        # have different resource profiles.
        supports_fusion=False,
    )
    map_op.throttling_disabled = lambda: True
    return map_op


def _create_input_data_buffer(
    op: ListFiles,
    data_context: DataContext,
    *,
    should_parallelize: bool,
    num_listing_blocks: int,
) -> InputDataBuffer:
    """Wrap root paths or retained file infos into listing-input RefBundles.

    Prelisted blocks share one bundle so the listing transform can apply a
    global file shuffle and feed one bin packer with the complete stream.
    """
    if op.prelisted_file_infos is not None:
        entries = []
        for block in op.prelisted_file_infos:
            metadata = BlockAccessor.for_block(block).get_metadata(
                input_files=None, block_exec_stats=None
            )
            prelisted_block_ref = cast(ObjectRef[Block], ray.put(block))
            entries.append(BlockEntry(prelisted_block_ref, metadata))
        if not entries:
            return InputDataBuffer(data_context, input_data=[])
        return InputDataBuffer(
            data_context,
            input_data=[
                RefBundle(
                    tuple(entries),
                    owns_blocks=False,
                    schema=BlockAccessor.for_block(op.prelisted_file_infos[0]).schema(),
                )
            ],
        )

    if should_parallelize and op.paths:
        path_splits = np.array_split(list(op.paths), num_listing_blocks)
    else:
        path_splits = [list(op.paths)]

    input_data: List[RefBundle] = []
    for path_split in path_splits:
        paths = list(path_split)
        if not paths:
            continue
        block = pa.Table.from_pydict({PATH_COLUMN_NAME: paths})
        metadata = BlockAccessor.for_block(block).get_metadata(
            input_files=None, block_exec_stats=None
        )
        block_ref: ray.ObjectRef[Block] = ray.put(block)
        ref_bundle = RefBundle(
            (
                # pyrefly: ignore[bad-argument-type]
                BlockEntry(block_ref, metadata),
            ),
            # ``owns_blocks=False``: these are the root of the DAG and
            # must not be freed eagerly, or the DAG can't be reconstructed.
            owns_blocks=False,
            schema=BlockAccessor.for_block(block).schema(),
        )
        input_data.append(ref_bundle)

    return InputDataBuffer(data_context, input_data=input_data)
