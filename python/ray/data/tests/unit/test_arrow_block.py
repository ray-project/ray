import pickle
import sys
from typing import Union

import numpy as np
import pyarrow as pa
import pytest

from ray.data._internal.arrow_block import (
    ArrowBlockAccessor,
    ArrowBlockBuilder,
    ArrowBlockColumnAccessor,
    _get_max_chunk_size,
)
from ray.data._internal.arrow_ops.transform_pyarrow import combine_chunked_array, concat
from ray.data._internal.size_estimator import SizeEstimator
from ray.data._internal.tensor_extensions.arrow import (
    ArrowTensorArray,
)
from ray.data.block import CONSUMER_MEMORY_BYTES_METADATA_KEY, BlockMetadataWithSchema


def simple_array():
    return pa.array([1, 2, None, 6], type=pa.int64())


def simple_chunked_array():
    return pa.chunked_array([pa.array([1, 2]), pa.array([None, 6])])


def _wrap_as_pa_scalar(v, dtype: pa.DataType):
    return pa.scalar(v, type=dtype)


@pytest.mark.parametrize("arr", [simple_array(), simple_chunked_array()])
@pytest.mark.parametrize("as_py", [True, False])
class TestArrowBlockColumnAccessor:
    @pytest.mark.parametrize(
        "ignore_nulls, expected",
        [
            (True, 3),
            (False, 4),
        ],
    )
    def test_count(self, arr, ignore_nulls, as_py, expected):
        accessor = ArrowBlockColumnAccessor(arr)
        result = accessor.count(ignore_nulls=ignore_nulls, as_py=as_py)

        if not as_py:
            expected = _wrap_as_pa_scalar(expected, dtype=pa.int64())

        assert result == expected

    @pytest.mark.parametrize(
        "ignore_nulls, expected",
        [
            (True, 9),
            (False, None),
        ],
    )
    def test_sum(self, arr, ignore_nulls, as_py, expected):
        accessor = ArrowBlockColumnAccessor(arr)
        result = accessor.sum(ignore_nulls=ignore_nulls, as_py=as_py)

        if not as_py:
            expected = _wrap_as_pa_scalar(expected, dtype=pa.int64())

        assert result == expected

    @pytest.mark.parametrize(
        "ignore_nulls, expected",
        [
            (True, 1),
            (False, None),
        ],
    )
    def test_min(self, arr, ignore_nulls, as_py, expected):
        accessor = ArrowBlockColumnAccessor(arr)
        result = accessor.min(ignore_nulls=ignore_nulls, as_py=as_py)

        if not as_py:
            expected = _wrap_as_pa_scalar(expected, dtype=pa.int64())

        assert result == expected

    @pytest.mark.parametrize(
        "ignore_nulls, expected",
        [
            (True, 6),
            (False, None),
        ],
    )
    def test_max(self, arr, ignore_nulls, as_py, expected):
        accessor = ArrowBlockColumnAccessor(arr)
        result = accessor.max(ignore_nulls=ignore_nulls, as_py=as_py)

        if not as_py:
            expected = _wrap_as_pa_scalar(expected, dtype=pa.int64())

        assert result == expected

    @pytest.mark.parametrize(
        "ignore_nulls, expected",
        [
            (True, 3),
            (False, None),
        ],
    )
    def test_mean(self, arr, ignore_nulls, as_py, expected):
        accessor = ArrowBlockColumnAccessor(arr)
        result = accessor.mean(ignore_nulls=ignore_nulls, as_py=as_py)

        if not as_py:
            expected = _wrap_as_pa_scalar(expected, dtype=pa.float64())

        assert result == expected

    @pytest.mark.parametrize(
        "provided_mean, expected",
        [
            (3.0, 14.0),
            (None, 14.0),
        ],
    )
    def test_sum_of_squared_diffs_from_mean(self, arr, provided_mean, as_py, expected):
        accessor = ArrowBlockColumnAccessor(arr)
        result = accessor.sum_of_squared_diffs_from_mean(
            ignore_nulls=True, mean=provided_mean, as_py=as_py
        )

        if not as_py:
            expected = _wrap_as_pa_scalar(expected, dtype=pa.float64())

        assert result == expected

    def test_to_pylist(self, arr, as_py):
        accessor = ArrowBlockColumnAccessor(arr)
        assert accessor.to_pylist() == arr.to_pylist()


@pytest.mark.parametrize("dtype", [pa.int64(), pa.uint64()])
def test_sum_of_squared_diffs_from_mean_large_integers(dtype):
    # Integers beyond 2**53 cannot be cast to float64 with a checked cast.
    values = [2**53 + 2, None, 2**53 + 6]
    accessor = ArrowBlockColumnAccessor(pa.chunked_array([values], type=dtype))
    result = accessor.sum_of_squared_diffs_from_mean(ignore_nulls=True)

    assert result == 8.0


@pytest.mark.parametrize(
    "input_,expected_output",
    [
        # Empty chunked array
        (pa.chunked_array([], type=pa.int8()), pa.array([], type=pa.int8())),
        # Fixed-shape tensors
        (
            pa.chunked_array(
                [
                    ArrowTensorArray.from_numpy(np.arange(3).reshape(3, 1)),
                    ArrowTensorArray.from_numpy(np.arange(3).reshape(3, 1)),
                ]
            ),
            ArrowTensorArray.from_numpy(
                np.concatenate(
                    [
                        np.arange(3).reshape(3, 1),
                        np.arange(3).reshape(3, 1),
                    ]
                )
            ),
        ),
        # Ragged (variable-shaped) tensors
        (
            pa.chunked_array(
                [
                    ArrowTensorArray.from_numpy(np.arange(3).reshape(3, 1)),
                    ArrowTensorArray.from_numpy(np.arange(5).reshape(5, 1)),
                ]
            ),
            ArrowTensorArray.from_numpy(
                np.concatenate(
                    [
                        np.arange(3).reshape(3, 1),
                        np.arange(5).reshape(5, 1),
                    ]
                )
            ),
        ),
        # Small (< 2 GiB) arrays
        (
            pa.chunked_array(
                [
                    pa.array([1, 2, 3], type=pa.int16()),
                    pa.array([4, 5, 6], type=pa.int16()),
                ]
            ),
            pa.array([1, 2, 3, 4, 5, 6], type=pa.int16()),
        ),
    ],
)
def test_combine_chunked_array_small(
    input_, expected_output: Union[pa.Array, pa.ChunkedArray]
):
    result = combine_chunked_array(input_)

    assert expected_output.equals(result)


@pytest.mark.parametrize(
    "input_block, fill_column_name, fill_value, expected_output_block",
    [
        (
            pa.Table.from_pydict({"a": [0, 1]}),
            "b",
            2,
            pa.Table.from_pydict({"a": [0, 1], "b": [2, 2]}),
        ),
        (
            pa.Table.from_pydict({"a": [0, 1]}),
            "b",
            pa.scalar(2),
            pa.Table.from_pydict({"a": [0, 1], "b": [2, 2]}),
        ),
    ],
)
def test_fill_column(input_block, fill_column_name, fill_value, expected_output_block):
    block_accessor = ArrowBlockAccessor.for_block(input_block)

    actual_output_block = block_accessor.fill_column(fill_column_name, fill_value)

    assert actual_output_block.equals(expected_output_block)


def test_add_blocks_with_different_column_names():
    builder = ArrowBlockBuilder()

    builder.add_block(pa.Table.from_pydict({"col1": ["spam"]}))
    builder.add_block(pa.Table.from_pydict({"col2": ["foo"]}))
    block = builder.build()

    expected_table = pa.Table.from_pydict(
        {"col1": ["spam", None], "col2": [None, "foo"]}
    )
    assert block.equals(expected_table)


@pytest.mark.parametrize(
    "table_data,max_chunk_size_bytes,expected",
    [
        ({"a": []}, 100, None),
        ({"a": list(range(100))}, 7, 1),
        ({"a": list(range(100))}, 10, 1),
        ({"a": list(range(100))}, 25, 3),
        ({"a": list(range(100))}, 50, 6),
        ({"a": list(range(100))}, 100, 12),
    ],
)
def test_arrow_block_max_chunk_size(table_data, max_chunk_size_bytes, expected):
    table = pa.table(table_data)
    assert _get_max_chunk_size(table, max_chunk_size_bytes) == expected


def test_arrow_block_concat():
    table1 = pa.table(
        {
            "a": [1, 2, 3],
            "s": [{"x": 1} for _ in range(3)],
        }
    )
    table2 = pa.table(
        {
            "b": [4, 5, 6],
        }
    )
    concatenated = concat([table1, table2])
    assert set(concatenated.column_names) == {"a", "s", "b"}
    expected = pa.table(
        {
            "a": [1, 2, 3, None, None, None],
            "s": [{"x": 1} for _ in range(3)] + [None] * 3,
            "b": [None, None, None, 4, 5, 6],
        }
    )
    assert concatenated.select(["a", "s", "b"]) == expected


def test_table_block_builder_compaction_row_and_size_accounting(monkeypatch):
    import ray.data._internal.table_block as table_block_mod

    monkeypatch.setattr(SizeEstimator, "_real_size", lambda self, item: 16)
    monkeypatch.setattr(table_block_mod, "MAX_UNCOMPACTED_SIZE_BYTES", 1)

    builder = ArrowBlockBuilder()
    builder.add({"a": 1, "b": "hello"})
    assert builder.num_rows() == 1

    builder.add({"a": 2, "b": "world"})
    assert builder.num_rows() == 2

    built = builder.build()
    assert built.num_rows == 2
    assert built.to_pydict() == {"a": [1, 2], "b": ["hello", "world"]}
    assert (
        builder.get_estimated_memory_usage()
        == ArrowBlockAccessor.for_block(built).size_bytes()
    )


def test_table_block_builder_interleaved_add_and_add_block_preserves_order(
    monkeypatch,
):
    monkeypatch.setattr(SizeEstimator, "_real_size", lambda self, item: 16)

    builder = ArrowBlockBuilder()
    builder.add({"a": 1})
    builder.add({"a": 2})
    builder.add_block(pa.Table.from_pydict({"a": [3, 4]}))
    builder.add({"a": 5})

    assert builder.num_rows() == 5
    built = builder.build()
    assert built.num_rows == 5
    assert built.to_pydict() == {"a": [1, 2, 3, 4, 5]}


def test_get_metadata_reads_consumer_memory_bytes():
    table = pa.table({"a": [1, 2, 3]})
    assert ArrowBlockAccessor(table).get_metadata().consumer_memory_bytes is None

    stamped = table.replace_schema_metadata(
        {CONSUMER_MEMORY_BYTES_METADATA_KEY: b"1234"}
    )
    metadata = ArrowBlockAccessor(stamped).get_metadata()
    assert metadata.consumer_memory_bytes == 1234

    # The estimate survives the trip a task's output metadata takes to the driver.
    with_schema = BlockMetadataWithSchema.from_metadata(metadata, schema=stamped.schema)
    restored = pickle.loads(pickle.dumps(with_schema))
    assert restored.consumer_memory_bytes == 1234
    assert restored.metadata.consumer_memory_bytes == 1234


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
