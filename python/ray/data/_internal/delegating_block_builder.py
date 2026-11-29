import collections
from typing import Any, Mapping, Optional, Sequence

from ray.data._internal.arrow_block import ArrowBlockBuilder
from ray.data._internal.block_builder import BlockBuilder
from ray.data._internal.table_block import TableBlockAccessor
from ray.data.block import Block, BlockAccessor, BlockType, DataBatch


class DelegatingBlockBuilder(BlockBuilder):
    def __init__(self):
        self._builder = None
        self._empty_block = None

    @property
    def _inferred_block_type(self) -> Optional[BlockType]:
        """The block type inferred from the first item added to the builder."""
        if self._builder is not None:
            return self._builder.block_type()
        return None

    def add(self, item: Mapping[str, Any]) -> None:
        assert isinstance(item, collections.abc.Mapping), item

        if self._builder is None:
            self._builder = ArrowBlockBuilder()

        self._builder.add(item)

    def add_batch(self, batch: DataBatch):
        """Add a user-facing data batch to the builder.

        This data batch will be converted to an internal block and then added to the
        underlying builder.
        """
        block = BlockAccessor.batch_to_block(batch, self._inferred_block_type)
        return self.add_block(block)

    def add_block(self, block: Block):
        accessor = BlockAccessor.for_block(block)
        if accessor.num_rows() == 0:
            # Don't infer types of empty lists. Store the block and use it if no
            # other data is added. https://github.com/ray-project/ray/issues/20290
            self._empty_block = block
            return
        if self._builder is None:
            self._builder = accessor.builder()
            self._builder.add_block(accessor.to_block())
        else:
            self._builder.add_block(self._to_inferred_block_type(block))

    def _to_inferred_block_type(self, block: Block) -> Block:
        # A dataset can hold both Arrow and Pandas blocks, e.g. the union of a
        # `from_pandas` dataset with one read from files. Convert to the type
        # this builder already holds, like `normalize_block_types` does for the
        # sort and aggregate reduce.
        target_type = self._inferred_block_type
        assert target_type is not None
        accessor = BlockAccessor.for_block(block)
        if accessor.block_type() == target_type:
            return accessor.to_block()
        return TableBlockAccessor.try_convert_block_type(block, target_type)

    def will_build_yield_copy(self) -> bool:
        if self._builder is None:
            return True
        return self._builder.will_build_yield_copy()

    def build(self, *, additional_blocks: Sequence[Block] = ()) -> Block:
        if self._builder is None:
            if additional_blocks:
                builder = DelegatingBlockBuilder()
                if self._empty_block is not None:
                    builder.add_block(self._empty_block)
                for block in additional_blocks:
                    builder.add_block(block)
                return builder.build()
            if self._empty_block is not None:
                self._builder = BlockAccessor.for_block(self._empty_block).builder()
                self._builder.add_block(self._empty_block)
            else:
                self._builder = ArrowBlockBuilder()
        return self._builder.build(
            additional_blocks=[
                self._to_inferred_block_type(block) for block in additional_blocks
            ]
        )

    def num_rows(self) -> int:
        return self._builder.num_rows() if self._builder is not None else 0

    def get_estimated_memory_usage(self) -> int:
        if self._builder is None:
            return 0
        return self._builder.get_estimated_memory_usage()
