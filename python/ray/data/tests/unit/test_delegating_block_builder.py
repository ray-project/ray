import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.delegating_block_builder import DelegatingBlockBuilder
from ray.data.block import BlockAccessor


@pytest.mark.parametrize("first", ["arrow", "pandas"])
def test_add_block_mixed_block_types(first):
    arrow_block = pa.table({"id": [0, 1], "s": ["a", "b"]})
    pandas_block = pd.DataFrame({"id": [2, 3], "s": ["c", "d"]})
    blocks = [arrow_block, pandas_block]
    if first == "pandas":
        blocks.reverse()

    builder = DelegatingBlockBuilder()
    for block in blocks:
        builder.add_block(block)
    result = builder.build()

    # The output keeps the type of the first block added.
    assert isinstance(result, type(blocks[0]))
    assert builder.num_rows() == 4
    expected_ids = [0, 1, 2, 3] if first == "arrow" else [2, 3, 0, 1]
    assert BlockAccessor.for_block(result).to_arrow().to_pydict() == {
        "id": expected_ids,
        "s": ["abcd"[i] for i in expected_ids],
    }


def test_build_additional_blocks_mixed_block_types():
    builder = DelegatingBlockBuilder()
    builder.add_block(pa.table({"id": [0, 1]}))
    result = builder.build(additional_blocks=[pd.DataFrame({"id": [2, 3]})])

    assert isinstance(result, pa.Table)
    assert result.column("id").to_pylist() == [0, 1, 2, 3]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
