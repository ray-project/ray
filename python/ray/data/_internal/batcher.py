import copy
import logging
import warnings
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional, Set, Tuple

import numpy as np
import pyarrow as pa

from ray.data._internal.arrow_block import ArrowBlockAccessor
from ray.data._internal.arrow_ops import transform_pyarrow
from ray.data._internal.block_batching.arrow_block_cursor import (
    ArrowBlockCursor,
    create_arrow_block_cursor,
)
from ray.data._internal.delegating_block_builder import DelegatingBlockBuilder
from ray.data._internal.execution.util import memory_string
from ray.data._internal.tensor_extensions.chunked_tensor_take import (
    PreparedTensorTake,
    try_prepare_chunked_tensor_take,
)
from ray.data._internal.util import get_total_obj_store_mem_on_node
from ray.data._internal.utils.transform_pyarrow import (
    _is_multi_chunk_extension_column,
)
from ray.data.block import Block, BlockAccessor
from ray.util import log_once

logger = logging.getLogger(__name__)

# Delay compaction until the shuffle buffer has reached this ratio over the min
# shuffle buffer size. Setting this to 1 minimizes memory usage, at the cost of
# frequent compactions. Setting this to higher values increases memory usage but
# reduces compaction frequency.
SHUFFLE_BUFFER_COMPACTION_RATIO = 1.5

# Ratio of remaining compacted rows to shuffle_buffer_min_size at which
# compaction (and re-shuffling of indices) is triggered. Experiments show 0.5
# is a good trade-off between throughput and randomness.
SHUFFLE_BUFFER_COMPACTION_THRESHOLD = 0.5


def _prepare_local_shuffle_arrow_table(
    table: pa.Table,
) -> Tuple[pa.Table, Dict[int, PreparedTensorTake]]:
    """Prepare an Arrow table for repeated local-shuffle row takes.

    Args:
        table: Arrow shuffle buffer to prepare.
    Returns:
        A table with unsupported multi-chunk columns combined and a mapping of
        column positions to reusable prepared tensor takes.
    """
    if not any(column.num_chunks > 1 for column in table.columns):
        return table, {}

    prepared_takes = {}
    columns = []
    for index, column in enumerate(table.columns):
        if column.num_chunks <= 1:
            columns.append(column)
        elif _is_multi_chunk_extension_column(column):
            try:
                take_plan = try_prepare_chunked_tensor_take(
                    column, max_output_rows=table.num_rows
                )
            except Exception:
                logger.warning(
                    "Shuffle tensor preparation failed for column %s; combining column",
                    index,
                    exc_info=True,
                )
                take_plan = None
            if take_plan is not None:
                prepared_takes[index] = take_plan
                columns.append(column)
            else:
                columns.append(transform_pyarrow.combine_chunked_array(column))
        else:
            columns.append(transform_pyarrow.combine_chunked_array(column))
    return pa.Table.from_arrays(columns, schema=table.schema), prepared_takes


@dataclass
class _ShuffleBufferState:
    """One logical shuffle-buffer generation and its consumption state.

    The block, permutation, cursor, and prepared tensor takes must always refer
    to the same generation. Replacing this object atomically starts a new
    generation and prevents partially reset combinations of those fields.
    """

    block: Block
    shuffled_indices: np.ndarray
    prepared_tensor_takes: Dict[int, PreparedTensorTake]
    batch_head: int = 0
    # A failed plan stays disabled even if combining its source column raises.
    failed_tensor_columns: Set[int] = field(default_factory=set)

    @property
    def remaining_rows(self) -> int:
        """Return the number of rows not yet yielded from this generation."""
        return len(self.shuffled_indices) - self.batch_head

    def materialize_remaining(self) -> Block:
        """Copy unyielded rows in permutation order for the next generation."""
        assert self.remaining_rows > 0
        return self._take(self.shuffled_indices[self.batch_head :])

    def take_next(self, batch_size: int) -> Block:
        """Take the next batch and advance this generation's cursor."""
        assert self.remaining_rows > 0
        rows_to_take = min(batch_size, self.remaining_rows)
        indices = self.shuffled_indices[
            self.batch_head : self.batch_head + rows_to_take
        ]
        result = self._take(indices)
        self.batch_head += rows_to_take
        return result

    def _take(self, indices: np.ndarray) -> Block:
        """Take rows through the implementation chosen for this generation."""
        if not self.prepared_tensor_takes and not self.failed_tensor_columns:
            return self._take_standard(indices)
        return self._take_arrow(indices)

    def _combine_failed_tensor_column(self, index: int) -> pa.ChunkedArray:
        """Persist the standard representation before clearing a failed column."""
        column = transform_pyarrow.combine_chunked_array(self.block.column(index))
        self.block = self.block.set_column(
            index, self.block.schema.field(index), column
        )
        self.failed_tensor_columns.remove(index)
        return self.block.column(index)

    def _take_arrow(self, indices: np.ndarray) -> pa.Table:
        """Reuse plans, permanently replacing failed columns with standard storage.

        Standard operations run outside the exception handler. If combining a
        failed column also raises, its pending marker prevents re-preparation
        on retry. Once combined, later batches reuse the replacement source.
        """
        assert isinstance(self.block, pa.Table)
        columns = []
        for index, column in enumerate(self.block.columns):
            take_plan = self.prepared_tensor_takes.get(index)
            if take_plan is None:
                if index in self.failed_tensor_columns:
                    column = self._combine_failed_tensor_column(index)
                result = column.take(indices)
            else:
                try:
                    result = take_plan.take(indices)
                except Exception:
                    logger.warning(
                        "Shuffle tensor take failed for column %s; using standard take",
                        index,
                        exc_info=True,
                    )
                    self.failed_tensor_columns.add(index)
                    del self.prepared_tensor_takes[index]
                    take_plan = None
                if take_plan is None:
                    column = self._combine_failed_tensor_column(index)
                    result = column.take(indices)
            columns.append(result)
        return pa.Table.from_arrays(columns, schema=self.block.schema)

    def _take_standard(self, indices) -> Block:
        """Take rows through the standard block accessor path."""
        return BlockAccessor.for_block(self.block).take(indices)


class BatcherInterface:
    def add(self, block: Block):
        """Add a block to the block buffer.

        Args:
            block: Block to add to the block buffer.
        """
        raise NotImplementedError()

    def done_adding(self) -> bool:
        """Indicate to the batcher that no more blocks will be added to the buffer."""
        raise NotImplementedError()

    def has_batch(self) -> bool:
        """Whether this Batcher has any full batches."""
        raise NotImplementedError()

    def has_any(self) -> bool:
        """Whether this Batcher has any data."""
        raise NotImplementedError()

    def next_batch(self) -> Block:
        """Get the next batch from the block buffer.

        Returns:
            A batch represented as a Block.
        """
        raise NotImplementedError()


class _BufferedBlock:
    """One input block with staged views and a committed row offset."""

    def __init__(
        self,
        block: Block,
        accessor: BlockAccessor,
        batch_size: Optional[int],
    ):
        # Reuse the decoded accessor for IPC byte inputs when batching.
        self._block = block if batch_size is None else accessor.to_block()
        self._accessor = accessor
        self._num_rows = accessor.num_rows()
        self._offset = 0
        self._batch_size = batch_size
        self._prepared = False
        self._cursor: Optional[ArrowBlockCursor] = None

    @property
    def remaining_rows(self) -> int:
        return self._num_rows - self._offset

    def peek(self, num_rows: int) -> Block:
        assert 0 < num_rows <= self.remaining_rows
        if not self._prepared:
            if (
                self._batch_size is not None
                and self._num_rows > self._batch_size
                and isinstance(self._accessor, ArrowBlockAccessor)
            ):
                table = self._accessor.to_arrow()
                if any(column.num_chunks > 1 for column in table.columns):
                    self._cursor = create_arrow_block_cursor(table)
            self._prepared = True
        if self._cursor is not None:
            return self._cursor.peek(num_rows)
        if self._offset == 0 and num_rows == self._num_rows:
            return self._block
        return self._accessor.slice(self._offset, self._offset + num_rows, copy=False)

    def advance(self, num_rows: int) -> None:
        # Single-chunk and non-Arrow inputs use accessor slices without a cursor.
        if self._cursor is not None:
            self._cursor.advance(num_rows)
        self._offset += num_rows


class Batcher(BatcherInterface):
    """Chunks blocks into batches."""

    # Stage forward-only views; commit consumption only after output succeeds.

    def __init__(
        self,
        batch_size: Optional[int],
        ensure_copy: bool = False,
        skip_copy: Optional[Callable[[Block], bool]] = None,
    ):
        """Construct a batcher that yields batches of batch_sizes rows.

        Args:
            batch_size: The size of batches to yield.
            ensure_copy: Whether batches are always copied from the underlying base
                blocks (not zero-copy views).
            skip_copy: Called on each batch when ``ensure_copy`` is set. If it
                returns True, the batch isn't copied, because the caller makes
                its own full copy later.
        """
        if batch_size is not None and batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self._batch_size = batch_size
        self._buffer: deque[_BufferedBlock] = deque()
        self._buffer_size = 0
        self._done_adding = False
        self._ensure_copy = ensure_copy
        self._skip_copy = skip_copy

    def add(self, block: Block) -> None:
        """Add a block to the block buffer.

        Note empty block is not added to buffer.

        Args:
            block: Block to add to the block buffer.
        """
        accessor = BlockAccessor.for_block(block)
        if accessor.num_rows() > 0:
            buffered = _BufferedBlock(block, accessor, self._batch_size)
            self._buffer.append(buffered)
            self._buffer_size += buffered.remaining_rows

    def done_adding(self) -> bool:
        """Indicate to the batcher that no more blocks will be added to the batcher."""
        self._done_adding = True

    def has_batch(self) -> bool:
        """Whether this Batcher has any full batches."""
        return self.has_any() and (
            self._batch_size is None or self._buffer_size >= self._batch_size
        )

    def has_any(self) -> bool:
        """Whether this Batcher has any data."""
        return self._buffer_size > 0

    def next_batch(self) -> Block:
        """Get the next batch from the block buffer.

        Returns:
            A batch represented as a Block.
        """
        assert self.has_batch() or (self._done_adding and self.has_any())
        needs_copy = self._ensure_copy
        # If no batch size, short-circuit.
        if self._batch_size is None:
            assert len(self._buffer) == 1
            block = self._buffer[0].peek(self._buffer_size)
            if needs_copy and not self._caller_copies(block):
                accessor = BlockAccessor.for_block(block)
                block = accessor.slice(0, accessor.num_rows(), copy=True)
            self._buffer.clear()
            self._buffer_size = 0
            return block
        output = DelegatingBlockBuilder()
        rows_to_take = min(self._batch_size, self._buffer_size)
        needed = rows_to_take
        selected = []
        for buffered in self._buffer:
            num_rows = min(needed, buffered.remaining_rows)
            output.add_block(buffered.peek(num_rows))
            selected.append((buffered, num_rows))
            needed -= num_rows
            if needed == 0:
                break
        assert needed == 0

        needs_copy = needs_copy and not output.will_build_yield_copy()
        batch = output.build()
        if needs_copy and not self._caller_copies(batch):
            accessor = BlockAccessor.for_block(batch)
            batch = accessor.slice(0, accessor.num_rows(), copy=True)

        # Commit only after all staging, construction, and copies succeed.
        for buffered, num_rows in selected:
            buffered.advance(num_rows)
            if buffered.remaining_rows == 0:
                consumed = self._buffer.popleft()
                assert consumed is buffered
        self._buffer_size -= rows_to_take
        return batch

    def _caller_copies(self, batch: Block) -> bool:
        return self._skip_copy is not None and self._skip_copy(batch)


class ShufflingBatcher(BatcherInterface):
    """Chunks blocks into shuffled batches, using a local in-memory shuffle buffer.

    Uses an **incremental index** approach: on each compaction a permutation
    array is generated over the buffer rows, and each ``next_batch()`` call
    gathers a small slice of that permutation via ``take``.

    Properties of this approach:

    * **Memory-efficient** -- the data buffer is kept as-is; only a
      lightweight int64 index array is allocated on top.
    * **Smooth per-batch latency** -- each ``take`` operates on a small
      slice of indices, so per-batch work is short and uniform, making it
      easy to hide behind prefetch threads.

    Example with ``batch_size=3`` and a 9-row buffer::

        buffer:  [A, B, C, D, E, F, G, H, I]
        indices: [4, 7, 1, 0, 8, 3, 6, 2, 5]   # random permutation

        next_batch() -> take([4, 7, 1]) -> [E, H, B]   # batch_head 0 -> 3
        next_batch() -> take([0, 8, 3]) -> [A, I, D]   # batch_head 3 -> 6
        next_batch() -> take([6, 2, 5]) -> [G, C, F]   # batch_head 6 -> 9
    """

    def __init__(
        self,
        batch_size: Optional[int],
        shuffle_buffer_min_size: int,
        shuffle_seed: Optional[int] = None,
    ):
        """Constructs a random-shuffling block batcher.

        Args:
            batch_size: Record batch size.
            shuffle_buffer_min_size: Minimum number of rows that must be in the local
                in-memory shuffle buffer in order to yield a batch. When there are no
                more rows to be added to the buffer, the number of rows in the buffer
                *will* decrease below this value while yielding the remaining batches,
                and the final batch may have less than ``batch_size`` rows. Increasing
                this will improve the randomness of the shuffle but may increase the
                latency to the first batch.
            shuffle_seed: The seed to use for the local random shuffle.
        """
        if batch_size is None:
            raise ValueError("Must specify a batch_size if using a local shuffle.")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self._batch_size = batch_size
        self._rng = np.random.default_rng(shuffle_seed)
        if shuffle_buffer_min_size < batch_size:
            # Round it up internally to `batch_size` since our algorithm requires it.
            # This is harmless since it only offers extra randomization.
            shuffle_buffer_min_size = batch_size
        self._shuffle_buffer_min_size = shuffle_buffer_min_size

        # At least one full batch, otherwise half the shuffle buffer. The 0.5
        # watermark is when to keep using the current permutation; it must not
        # fall below ``batch_size`` or a compacted remainder can be sliced into
        # a short batch while more rows are waiting.
        self._min_rows_to_yield_batch = max(
            self._batch_size,
            int(shuffle_buffer_min_size * SHUFFLE_BUFFER_COMPACTION_THRESHOLD),
        )
        self._min_rows_to_trigger_compaction = int(
            shuffle_buffer_min_size * SHUFFLE_BUFFER_COMPACTION_RATIO
        )
        self._builder = DelegatingBlockBuilder()
        self._buffer_state: Optional[_ShuffleBufferState] = None
        self._done_adding = False

        self._total_object_store_nbytes = get_total_obj_store_mem_on_node()
        self._total_num_rows_added = 0
        self._total_nbytes_added = 0

    def add(self, block: Block):
        """Add a block to the shuffle buffer.

        Note empty block is not added to buffer.

        Args:
            block: Block to add to the shuffle buffer.
        """
        # Because Arrow tables are memory mapped, blocks in the builder reside in object
        # store memory and not local heap memory. So, if you specify a large buffer size
        # and there isn't enough object store memory on the node, you encounter
        # spilling.
        if (
            self._estimated_min_nbytes_in_buffers is not None
            and self._estimated_min_nbytes_in_buffers > self._total_object_store_nbytes
            and log_once("shuffle_buffer_mem_warning")
        ):
            warnings.warn(
                "The node you're iterating on has "
                f"{memory_string(self._total_object_store_nbytes)} object "
                "store memory, but the shuffle buffer is estimated to use "
                f"{memory_string(self._estimated_min_nbytes_in_buffers)}. If you don't "
                f"decrease the shuffle buffer size from "
                f"{self._shuffle_buffer_min_size} rows, you might encounter spilling."
            )

        block_accessor = BlockAccessor.for_block(block)
        if block_accessor.num_rows() > 0:
            self._builder.add_block(block)
            self._total_num_rows_added += block_accessor.num_rows()
            self._total_nbytes_added += block_accessor.size_bytes()

    @property
    def _average_row_nbytes(self) -> Optional[int]:
        """Return the average number of bytes per row added to this batcher."""
        return (
            self._total_nbytes_added // self._total_num_rows_added
            if self._total_num_rows_added > 0
            else None
        )

    @property
    def _estimated_min_nbytes_in_buffers(self) -> Optional[int]:
        """Return the estimated minimum number of bytes across all buffers.

        This includes data in both the compacted and uncompacted buffers.
        """
        if self._average_row_nbytes is None:
            return None

        return self._average_row_nbytes * self._min_rows_to_trigger_compaction

    def done_adding(self) -> bool:
        """Indicate to the batcher that no more blocks will be added to the batcher.

        No more blocks should be added to the batcher after calling this.
        """
        self._done_adding = True

    def has_any(self) -> bool:
        """Whether this batcher has any data."""
        return self._num_rows() > 0

    def has_batch(self) -> bool:
        """Whether this batcher has any batches."""
        num_rows = self._num_rows()

        if not self._done_adding:
            # Delay pulling of batches until the buffer is large enough in order to
            # amortize compaction overhead.
            return num_rows >= self._batch_size and (
                self._num_compacted_rows() >= self._min_rows_to_yield_batch
                or num_rows - self._batch_size >= self._min_rows_to_trigger_compaction
            )
        else:
            return num_rows >= self._batch_size

    def _num_rows(self) -> int:
        """Return the total number of rows that haven't been yielded yet.

        This includes rows in both the compacted and uncompacted buffers.
        """
        return self._num_compacted_rows() + self._num_uncompacted_rows()

    def _num_compacted_rows(self) -> int:
        """Return number of unyielded rows in the compacted buffer."""
        return self._buffer_state.remaining_rows if self._buffer_state else 0

    def _num_uncompacted_rows(self) -> int:
        """Return number of unyielded rows in the uncompacted buffer."""
        return self._builder.num_rows()

    def _start_new_shuffle_generation(self) -> None:
        """Prepare a generation locally and publish it only after success."""
        additional_blocks = []
        if self._buffer_state is not None and self._buffer_state.remaining_rows > 0:
            additional_blocks.append(self._buffer_state.materialize_remaining())

        # Combine pending blocks and carry-over together: an intermediate build
        # can copy the payload and perform irreversible dtype promotion.
        block = self._builder.build(additional_blocks=additional_blocks)
        accessor = BlockAccessor.for_block(block)
        prepared_takes = {}
        if isinstance(accessor, ArrowBlockAccessor):
            block, prepared_takes = _prepare_local_shuffle_arrow_table(block)
            accessor = BlockAccessor.for_block(block)

        # Failed preparation must leave both pending rows and random state intact.
        next_rng = copy.deepcopy(self._rng)
        shuffled_indices = next_rng.permutation(accessor.num_rows()).astype(
            np.int64, copy=False
        )
        next_state = _ShuffleBufferState(
            block=block,
            shuffled_indices=shuffled_indices,
            prepared_tensor_takes=prepared_takes,
        )
        self._rng, self._builder, self._buffer_state = (
            next_rng,
            DelegatingBlockBuilder(),
            next_state,
        )

    def next_batch(self) -> Block:
        """Get the next shuffled batch from the shuffle buffer.

        Returns:
            A batch represented as a Block.
        """
        assert self.has_batch() or (self._done_adding and self.has_any())
        if self._num_uncompacted_rows() > 0 and (
            self._done_adding
            or self._num_compacted_rows() <= self._min_rows_to_yield_batch
        ):
            self._start_new_shuffle_generation()

        assert self._buffer_state is not None
        return self._buffer_state.take_next(self._batch_size)
