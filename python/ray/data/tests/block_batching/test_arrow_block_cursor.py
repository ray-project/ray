import numpy as np
import pyarrow as pa
import pytest

from ray.data._internal.arrow_block import ArrowBlockAccessor
from ray.data._internal.batcher import Batcher
from ray.data._internal.block_batching.arrow_block_cursor import (
    _AlignedArrowBlockCursor,
    _ColumnArrowBlockCursor,
    create_arrow_block_cursor,
)


def _chunked_array(values, boundaries):
    """Split an Arrow array into views, preserving empty chunks and offsets."""
    return pa.chunked_array(
        [
            values.slice(start, end - start)
            for start, end in zip(boundaries, boundaries[1:])
        ]
    )


@pytest.mark.parametrize("batch_size", [1, 3, 8])
@pytest.mark.parametrize("sliced", [False, True])
@pytest.mark.parametrize(
    "cuts,cursor_type",
    [
        pytest.param([[0, 4, 9, 19]], _AlignedArrowBlockCursor, id="single-column"),
        pytest.param(
            [[0, 4, 9, 19], [0, 4, 9, 19]],
            _AlignedArrowBlockCursor,
            id="aligned",
        ),
        pytest.param(
            [[0, 4, 9, 19], [0, 3, 8, 19]],
            _ColumnArrowBlockCursor,
            id="same-count-different-boundaries",
        ),
        pytest.param(
            [[0, 4, 9, 19], [0, 5, 19]],
            _ColumnArrowBlockCursor,
            id="different-counts",
        ),
        pytest.param(
            [[0, 19], [0, 4, 9, 19]], _ColumnArrowBlockCursor, id="dense-and-chunked"
        ),
        pytest.param(
            [[0, 0, 4, 4, 9, 19, 19]] * 2,
            _AlignedArrowBlockCursor,
            id="aligned-empty-chunks",
        ),
        pytest.param(
            [[0, 0, 4, 4, 9, 19, 19], [0, 3, 3, 8, 19, 19]],
            _ColumnArrowBlockCursor,
            id="misaligned-empty-chunks",
        ),
        pytest.param(
            [[0, 19], [0, 0, 4, 4, 9, 19, 19]],
            _ColumnArrowBlockCursor,
            id="dense-and-empty-chunks",
        ),
    ],
)
def test_cursor_layouts(cuts, cursor_type, sliced, batch_size):
    columns = []
    for index, boundaries in enumerate(cuts):
        values = pa.array(
            [None if row % 7 == 3 else index * 100 + row for row in range(23)],
            type=pa.int64(),
        ).slice(2, 19)
        columns.append(_chunked_array(values, boundaries))
    schema = pa.schema(
        [
            pa.field(str(i), column.type, metadata={b"column": str(i).encode()})
            for i, column in enumerate(columns)
        ],
        metadata={b"table": b"value"},
    )
    source = pa.Table.from_arrays(columns, schema=schema)
    if sliced:
        source = source.slice(1, 17)
    source_buffers = [
        {
            buffer.address
            for chunk in column.chunks
            for buffer in chunk.buffers()
            if buffer is not None
        }
        for column in source.columns
    ]
    cursor = create_arrow_block_cursor(source)
    assert isinstance(cursor, cursor_type)
    for offset in range(0, len(source), batch_size):
        num_rows = min(batch_size, len(source) - offset)
        batch = cursor.peek(num_rows)
        assert batch.equals(source.slice(offset, num_rows), check_metadata=True)
        for column, buffers in zip(batch.columns, source_buffers):
            for chunk in column.chunks:
                if len(chunk):
                    assert all(
                        buffer.address in buffers
                        for buffer in chunk.buffers()
                        if buffer is not None
                    )
        cursor.advance(num_rows)


@pytest.mark.parametrize("prefix_rows", [0, 1])
@pytest.mark.parametrize("sparse_first", [False, True])
@pytest.mark.parametrize("num_sparse_columns", [1, 2])
def test_continuous_columns_stay_continuous(
    prefix_rows, sparse_first, num_sparse_columns
):
    values = np.arange(8192, dtype=np.float64)
    sparse_values = values + 10000
    source = pa.table(
        {
            "dense": values,
            "sparse": _chunked_array(
                pa.array(sparse_values), range(0, len(values) + 1, 64)
            ),
        }
    )
    if sparse_first:
        source = source.select(["sparse", "dense"])
    if num_sparse_columns == 2:
        other_values = values + 20000
        source = source.append_column(
            "sparse_two",
            _chunked_array(pa.array(other_values), range(0, len(values) + 1, 32)),
        )
    schema = pa.schema(
        [
            field.with_metadata({b"column": field.name.encode()})
            for field in source.schema
        ],
        metadata={b"table": b"value"},
    )
    source = pa.Table.from_arrays(source.columns, schema=schema)
    batcher = Batcher(batch_size=512)
    if prefix_rows:
        batcher.add(source.slice(0, prefix_rows))
    batcher.add(source)
    batcher.done_adding()
    batches = []
    while batcher.has_any():
        batch = batcher.next_batch()
        if not prefix_rows or batches:
            assert batch["dense"].num_chunks == 1
            before = pa.total_allocated_bytes()
            arrays = ArrowBlockAccessor(batch).to_numpy()
            assert np.shares_memory(arrays["dense"], values)
            # Only the genuinely fragmented column needs a contiguous copy.
            assert (
                pa.total_allocated_bytes() - before
                <= batch.num_rows * 8 * num_sparse_columns
            )
            del arrays
        batches.append(batch)
    expected = pa.concat_tables([source.slice(0, prefix_rows), source])
    assert pa.concat_tables(batches).equals(expected, check_metadata=True)


def test_columns_do_not_expand_to_union_of_boundaries():
    columns = []
    for shift in range(4):
        values = pa.array(np.arange(16) + shift * 100)
        cuts = [0, 2 + shift, 6 + shift, 10 + shift, 16]
        columns.append(_chunked_array(values, cuts))
    source = pa.Table.from_arrays(columns, names=[str(i) for i in range(4)])
    cursor = create_arrow_block_cursor(source)
    batch = cursor.peek(12)
    assert batch.equals(source.slice(0, 12))
    assert sum(c.num_chunks for c in batch.columns) <= sum(
        c.num_chunks for c in source.columns
    )


@pytest.mark.parametrize("batch_size", [1, 17, 256])
def test_column_chunk_visits_are_linear(monkeypatch, batch_size):
    columns = []
    for shift in (0, 3, 7):
        values = pa.array(np.arange(512) + shift * 100)
        cuts = [0, *range(16 + shift, 512, 16), 512]
        columns.append(_chunked_array(values, cuts))
    source = pa.Table.from_arrays(columns, names=["a", "b", "c"])
    cursor = _ColumnArrowBlockCursor(source)
    chunk_reads = []

    class CountingColumn:
        def __init__(self, column):
            self.column = column
            self.type = column.type

        def chunk(self, index):
            chunk_reads.append(index)
            return self.column.chunk(index)

    monkeypatch.setattr(
        cursor, "_columns", [CountingColumn(column) for column in source.columns]
    )
    batches = []
    for start in range(0, len(source), batch_size):
        rows = min(batch_size, len(source) - start)
        batches.append(cursor.peek(rows))
        cursor.advance(rows)
    assert pa.concat_tables(batches).equals(source)
    assert len(chunk_reads) <= 2 * sum(c.num_chunks for c in source.columns)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
