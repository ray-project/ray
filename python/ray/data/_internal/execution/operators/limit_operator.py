from collections import deque
from dataclasses import replace
from typing import Deque, List, Optional, Tuple

import ray
from ray.data._internal.execution.interfaces import (
    BlockEntry,
    PhysicalOperator,
    RefBundle,
)
from ray.data._internal.remote_fn import cached_remote_fn
from ray.data._internal.stats import StatsDict
from ray.data.block import Block, BlockAccessor, BlockMetadata, BlockStats
from ray.data.context import DataContext
from ray.types import ObjectRef


def slice_fn(
    block: Block, metadata: BlockMetadata, num_rows: int
) -> Tuple[Block, BlockMetadata]:
    # Module-level so `cached_remote_fn` reuses one remote function across
    # executions. The name is the Ray task name shown in metrics, so keep it stable.
    block = BlockAccessor.for_block(block).slice(0, num_rows, copy=False)
    # The slice is a NEW object living on whichever node ran this task, and it
    # was not produced by the upstream actor. Restamping both keeps object-store
    # accounting from charging it to the wrong node, and from attributing it to
    # an actor that never produced it.
    exec_stats = metadata.exec_stats
    metadata = replace(
        metadata,
        num_rows=num_rows,
        size_bytes=BlockAccessor.for_block(block).size_bytes(),
        node_id=ray.get_runtime_context().get_node_id(),
        exec_stats=(
            replace(exec_stats, actor_id=None) if exec_stats is not None else None
        ),
    )
    return block, metadata


class LimitOperator(PhysicalOperator):
    """Physical operator for limit."""

    def __init__(
        self,
        limit: int,
        input_op: PhysicalOperator,
        data_context: DataContext,
    ):
        self._limit = limit
        self._consumed_rows = 0
        self._buffer: Deque[RefBundle] = deque()
        self._name = f"limit={limit}"
        self._output_blocks_stats: List[BlockStats] = []
        self._cur_output_bundles = 0
        super().__init__(self._name, [input_op], data_context)
        if self._limit <= 0:
            self.mark_execution_finished()

    def _limit_reached(self) -> bool:
        return self._consumed_rows >= self._limit

    def _add_input_inner(self, refs: RefBundle, input_index: int) -> None:
        assert not self.has_completed()
        assert input_index == 0, input_index
        if self._limit_reached():
            # Dropped: release the blocks so their producers' output budgets
            # are freed.
            if self._resource_bank is not None:
                for ref in refs.block_refs:
                    self._resource_bank.on_block_consumed(input_ref=ref)
            return
        out_blocks: List[ObjectRef[Block]] = []
        out_metadata: List[BlockMetadata] = []
        for i, entry in enumerate(refs.blocks):
            block = entry.ref
            metadata = entry.metadata
            num_rows = metadata.num_rows
            assert num_rows is not None
            if self._consumed_rows + num_rows <= self._limit:
                out_blocks.append(block)
                out_metadata.append(metadata)
                self._output_blocks_stats.append(metadata.to_stats())
                self._consumed_rows += num_rows
                if self._consumed_rows == self._limit:
                    # Avoid slicing the next block to zero rows.
                    if self._resource_bank is not None:
                        for dropped in refs.blocks[len(out_blocks) :]:
                            self._resource_bank.on_block_consumed(input_ref=dropped.ref)
                    break
            else:
                # Slice the last block.
                slice_task = cached_remote_fn(slice_fn, num_cpus=0, num_returns=2)
                label_selector = self.data_context.execution_options.label_selector
                if label_selector:
                    slice_task = slice_task.options(label_selector=label_selector)
                sliced_block, sliced_metadata_ref = slice_task.remote(
                    block,
                    metadata,
                    self._limit - self._consumed_rows,
                )
                out_blocks.append(sliced_block)
                sliced_metadata = ray.get(sliced_metadata_ref)
                if self._resource_bank is not None:
                    # Sliced blocks are new ObjectRefs; register them so the
                    # bank's withdraw on consumption matches an on_new_output.
                    self._resource_bank.on_new_output(
                        op=self,
                        ref=sliced_block,
                        bm=sliced_metadata,
                    )
                    # Now remove the old block from tracking, and the blocks
                    # after it, which are past the limit.
                    for dropped in refs.blocks[i:]:
                        self._resource_bank.on_block_consumed(input_ref=dropped.ref)
                # Slicing creates a new block; register it for memory tracking.
                self._block_ref_counter.on_block_produced(
                    sliced_block, sliced_metadata.size_bytes or 0, self.id
                )
                out_metadata.append(sliced_metadata)
                self._output_blocks_stats.append(sliced_metadata.to_stats())
                self._consumed_rows = self._limit
                break
        self._cur_output_bundles += 1
        out_refs = RefBundle(
            [BlockEntry(b, m) for b, m in zip(out_blocks, out_metadata)],
            owns_blocks=refs.owns_blocks,
            schema=refs.schema,
        )
        self._buffer.append(out_refs)
        self._metrics.on_output_queued(out_refs)
        if self._limit_reached():
            self.mark_execution_finished()

        # We cannot estimate if we have only consumed empty blocks,
        # or if the input dependency's total number of output bundles is unknown.
        num_inputs = self.input_dependencies[0].num_outputs_total()
        if self._consumed_rows > 0 and num_inputs is not None:
            # Estimate number of output bundles
            # Check the case where _limit > # of input rows
            estimated_total_output_rows = min(
                self._limit, self._consumed_rows / self._cur_output_bundles * num_inputs
            )
            # _consumed_rows / _limit is roughly equal to
            # _cur_output_bundles / total output blocks
            self._estimated_num_output_bundles = round(
                estimated_total_output_rows
                / self._consumed_rows
                * self._cur_output_bundles
            )

    def has_next(self) -> bool:
        return len(self._buffer) > 0

    def _get_next_inner(self) -> RefBundle:
        output = self._buffer.popleft()
        self._metrics.on_output_dequeued(output)
        return output

    def get_stats(self) -> StatsDict:
        return {self._name: self._output_blocks_stats}

    def num_outputs_total(self) -> Optional[int]:
        # Before execution is completed, we don't know how many output
        # bundles we will have. We estimate based off the consumption so far.
        if self.has_execution_finished():
            return self._cur_output_bundles
        return self._estimated_num_output_bundles

    def num_output_rows_total(self) -> Optional[int]:
        # The total number of rows is simply the limit or the number
        # of input rows, whichever is smaller
        input_num_rows = self.input_dependencies[0].num_output_rows_total()
        if input_num_rows is None:
            return None
        return min(self._limit, input_num_rows)

    def throttling_disabled(self) -> bool:
        return True
