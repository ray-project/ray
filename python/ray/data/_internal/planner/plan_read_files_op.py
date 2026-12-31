"""Physical planner for the V2 ``ReadFiles`` logical operator.

``ReadFiles`` consumes ``FileManifest`` blocks from an upstream
``ListFiles`` physical op. This planner wires one map transform —
``do_read`` — that calls ``scanner.create_reader().read(manifest)`` for
each incoming bucket.

V2 reads never rename columns at the read stage; column renaming is
always handled by a ``Project`` operator above ``ReadFiles``.

Listing, shuffling, and size-balanced bucketing previously lived here;
they've moved to :func:`plan_list_files_op` where they belong.

Checkpoint wrapping (when ``data_context.checkpoint_config`` is set) is
handled by the companion
:func:`ray.data._internal.planner.checkpoint.plan_read_files_op.plan_read_files_op_with_checkpoint_filter`,
registered via the planner's ``_get_plan_fns_for_checkpointing`` hook —
same dispatch shape V1 uses for ``plan_read_op_with_checkpoint_filter``.
"""

from __future__ import annotations

import logging
from functools import partial
from typing import Iterable, List

from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.execution.interfaces import PhysicalOperator
from ray.data._internal.execution.interfaces.task_context import TaskContext
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.operators.map_transformer import (
    BlockMapTransformFn,
    MapTransformer,
)
from ray.data._internal.logical.operators import ReadFiles
from ray.data._internal.output_buffer import OutputBlockSizeOption
from ray.data._internal.untrusted_unpickling import (
    forbid_untrusted_unpickling,
    guard_iterator,
)
from ray.data.block import Block, BlockAccessor
from ray.data.context import DataContext

logger = logging.getLogger(__name__)


def plan_read_files_op(
    op: ReadFiles,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> MapOperator:
    """Convert a ``ReadFiles`` logical op into a reader ``MapOperator``.

    Expects exactly one physical child: the upstream ``ListFiles`` op,
    which produces balanced manifest blocks via its transform chain.
    """
    assert len(physical_children) == 1
    upstream = physical_children[0]

    # NOTE: Avoid capturing the whole ``op`` in closures — only field values.
    scanner = op.scanner
    block_udf = op.block_udf

    def do_read(blocks: Iterable[Block], _: TaskContext) -> Iterable[Block]:
        # Scanner code runs with the forbid flag set, like ``reader.read``.
        with forbid_untrusted_unpickling():
            reader = scanner.create_reader()
        # ``prune_input_split`` is an identity by default; ``FileScanner``
        # overrides it to drop files failing a pushed-down partition predicate.
        for block in blocks:
<<<<<<< HEAD
            with forbid_untrusted_unpickling():
                manifest = scanner.prune_input_split(FileManifest(block))
=======
            # A block can arrive empty and without the manifest's columns,
            # such as when a checkpoint filter upstream dropped all its rows.
            if BlockAccessor.for_block(block).num_rows() == 0:
                continue
            manifest = scanner.prune_input_split(FileManifest(block))
>>>>>>> e4b65243e3 ([Data] read_mcap: read training and labeling samples, one row per sample)
            if len(manifest) == 0:
                continue
            # Forbid unpickling flag set around the reader only; ``block_udf`` and fused
            # downstream transforms run between yields, unguarded.
            for table in guard_iterator(partial(reader.read, manifest)):
                if block_udf is not None:
                    table = block_udf(table)
                yield table

    return MapOperator.create(
        MapTransformer(
            [
                BlockMapTransformFn(
                    do_read,
                    output_block_size_option=OutputBlockSizeOption.of(
                        target_max_block_size=data_context.target_max_block_size,
                    ),
                ),
            ]
        ),
        upstream,
        data_context,
        name=op.name,
        compute_strategy=op.compute,
        ray_remote_args=op.ray_remote_args,
        isolate_workers=data_context.isolate_read_workers,
        memory_from_input_estimate=data_context.read_task_memory_estimate_enabled,
        is_read_op=True,
    )
