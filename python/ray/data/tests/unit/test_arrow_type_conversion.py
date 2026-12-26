import gc
from dataclasses import dataclass, field

import numpy as np
import pyarrow as pa
import pytest

from ray.data import DataContext
from ray.data._internal.execution.util import memory_string
from ray.data._internal.tensor_extensions.arrow import (
    ArrowConversionError,
    ArrowTensorArray,
    _convert_to_pyarrow_native_array,
    _infer_pyarrow_type,
    convert_to_pyarrow_array,
)
from ray.data._internal.tensor_extensions.utils import create_ragged_ndarray
from ray.data._internal.util import MiB
from ray.tests.conftest import *  # noqa

import psutil


@dataclass
class UserObj:
    i: int = field()


@pytest.mark.parametrize("shape", [(0, 5), (0, 2, 2), (0, 0)])
@pytest.mark.parametrize("dtype", [np.int32, np.float32])
def test_convert_empty_numpy_tensor(
    shape, dtype, tensor_format_context, disable_fallback_to_object_extension
):
    values = np.empty(shape, dtype=dtype)

    converted = convert_to_pyarrow_array(values, "tensor")

    expected = ArrowTensorArray.from_numpy(values)
    assert converted.type == expected.type
    restored = converted.to_numpy_ndarray()
    assert restored.shape == values.shape
    assert restored.dtype == values.dtype


@pytest.mark.parametrize("shape", [(0, 2, 2), (1, 2, 2)])
def test_convert_array_like_tensor(
    shape, tensor_format_context, disable_fallback_to_object_extension
):
    values = np.arange(np.prod(shape), dtype=np.int32).reshape(shape)

    class ArrayLike:
        @property
        def ndim(self):
            return values.ndim

        def __len__(self):
            return len(values)

        def __array__(self, dtype=None, copy=None):
            array = np.asarray(values, dtype=dtype)
            return array.copy() if copy else array

    converted = convert_to_pyarrow_array(ArrayLike(), "tensor")

    expected = ArrowTensorArray.from_numpy(values)
    assert converted.type == expected.type
    restored = converted.to_numpy_ndarray()
    assert restored.dtype == values.dtype
    np.testing.assert_array_equal(restored, values)


@pytest.mark.parametrize("values", [[], np.array([], dtype=np.int32)])
def test_convert_empty_scalar_column(values, disable_fallback_to_object_extension):
    converted = convert_to_pyarrow_array(values, "scalar")

    assert converted.equals(pa.array(values))


@pytest.mark.parametrize(
    "input",
    [
        # Python native lists
        [
            [1, 2],
            [3, 4],
        ],
        # Python native tuples
        [
            (1, 2),
            (3, 4),
        ],
        # Lists as PA scalars
        [
            pa.scalar([1, 2]),
            pa.scalar([3, 4]),
        ],
    ],
)
def test_arrow_native_list_conversion(input, disable_fallback_to_object_extension):
    """Test asserts that nested lists are represented as native Arrow lists
    upon serialization into Arrow format (and are NOT converted to numpy
    tensor using extension)"""

    pa_arr = convert_to_pyarrow_array(input, "a")

    # Should be able to natively convert back to Pyarrow array,
    # not using any extensions
    assert pa_arr.type == pa.list_(pa.int64()), pa_arr.type
    assert pa.array(input) == pa_arr, pa_arr


@pytest.mark.parametrize("arg_type", ["list", "ndarray"])
@pytest.mark.parametrize(
    "numpy_precision, expected_arrow_timestamp_type",
    [
        ("ms", pa.timestamp("ms")),
        ("us", pa.timestamp("us")),
        ("ns", pa.timestamp("ns")),
        # The coarsest resolution Arrow supports is seconds.
        ("Y", pa.timestamp("s")),
        ("M", pa.timestamp("s")),
        ("D", pa.timestamp("s")),
        ("h", pa.timestamp("s")),
        ("m", pa.timestamp("s")),
        ("s", pa.timestamp("s")),
        # The finest resolution Arrow supports is nanoseconds.
        ("ps", pa.timestamp("ns")),
        ("fs", pa.timestamp("ns")),
        ("as", pa.timestamp("ns")),
    ],
)
def test_convert_datetime_array(
    numpy_precision: str,
    expected_arrow_timestamp_type: pa.TimestampType,
    arg_type: str,
    restore_data_context,
):
    DataContext.get_current().enable_fallback_to_arrow_object_ext_type = False

    ndarray = np.ones(1, dtype=f"datetime64[{numpy_precision}]")

    if arg_type == "ndarray":
        column_values = ndarray
    elif arg_type == "list":
        column_values = [ndarray]
    else:
        pytest.fail(f"Unknown type: {arg_type}")

    # Step 1: Convert to PA array
    converted = convert_to_pyarrow_array(column_values, "")

    if arg_type == "ndarray":
        expected = pa.array(
            column_values.astype(f"datetime64[{expected_arrow_timestamp_type.unit}]")
        )
    elif arg_type == "list":
        expected = ArrowTensorArray.from_numpy(
            [
                column_values[0].astype(
                    f"datetime64[{expected_arrow_timestamp_type.unit}]"
                )
            ]
        )
    else:
        pytest.fail(f"Unknown type: {arg_type}")

    assert expected.type == converted.type
    assert expected == converted


@pytest.mark.parametrize(
    "dtype",
    [
        np.dtype("int32"),
        np.dtype("int64"),
        np.dtype("uint16"),
        np.dtype("float32"),
        np.dtype("float64"),
    ],
)
def test_convert_big_endian_tensor(dtype):
    values = np.array([[1, 2], [3, 4]], dtype=dtype.newbyteorder(">"))
    converted = convert_to_pyarrow_array(values, "tensor")

    assert converted.type.value_type == pa.from_numpy_dtype(dtype)
    np.testing.assert_array_equal(converted.to_numpy(), values.astype(dtype))


def test_convert_big_endian_variable_shaped_tensor():
    base = np.array([1, 2, 3, 4, 5], dtype=">i4")
    # Slices share a base, so concatenation returns a view and keeps the dtype.
    values = create_ragged_ndarray([base[:2], base[2:]])
    converted = convert_to_pyarrow_array(values, "tensor")

    assert converted.type.value_type == pa.int32()
    assert [array.tolist() for array in converted.to_numpy()] == [
        [1, 2],
        [3, 4, 5],
    ]


@pytest.mark.parametrize("variable_shaped", [False, True])
def test_convert_day_precision_datetime_tensor(variable_shaped):
    rows = [
        np.array(["2020-01-01", "2020-01-02"], dtype="datetime64[D]"),
        np.array(["2020-01-03", "2020-01-04"], dtype="datetime64[D]"),
    ]
    if variable_shaped:
        rows[1] = rows[1][:1]
    values = create_ragged_ndarray(rows)
    converted = convert_to_pyarrow_array(values, "tensor")

    assert converted.type.value_type == pa.timestamp("s")
    actual = converted.to_numpy()
    expected = [row.astype("datetime64[s]") for row in rows]
    if variable_shaped:
        for row, expected_row in zip(actual, expected):
            np.testing.assert_array_equal(row, expected_row)
    else:
        np.testing.assert_array_equal(actual, np.stack(expected))


@pytest.mark.parametrize("dtype", ["int64", "float64", "datetime64[ns]"])
def test_infer_type_does_not_leak_memory(dtype):
    # Test for https://github.com/apache/arrow/issues/45493.
    ndarray = np.zeros(923040, dtype=dtype)  # A ~7 MiB column

    process = psutil.Process()
    gc.collect()
    pa.default_memory_pool().release_unused()
    before = process.memory_info().rss

    # Call the function several times. If there's a memory leak, this loop will leak
    # as much as 1 GiB of memory with 8 repetitions. 8 was chosen arbitrarily.
    num_repetitions = 8
    for _ in range(num_repetitions):
        _infer_pyarrow_type(ndarray)

    gc.collect()
    pa.default_memory_pool().release_unused()
    after = process.memory_info().rss

    margin_of_error = 64 * MiB
    assert after - before < margin_of_error, memory_string(after - before)


@pytest.mark.parametrize(
    "dtype",
    [
        "bool",
        "int8",
        "int16",
        "int32",
        "int64",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
        "float16",
        "float32",
        "float64",
        "timedelta64[ns]",
        "timedelta64[s]",
    ],
)
def test_infer_type_numeric_ndarray_matches_pyarrow(dtype):
    ndarray = np.arange(10).astype(dtype)

    assert _infer_pyarrow_type(ndarray) == pa.infer_type(ndarray)
    assert _infer_pyarrow_type(ndarray[::2]) == pa.infer_type(ndarray[::2])
    assert convert_to_pyarrow_array(ndarray, "c").equals(pa.array(ndarray))


def test_pa_infer_type_failing_to_infer():
    # Represent a single column that will be using `ArrowPythonObjectExtension` type
    # to ser/de native Python objects into bytes
    column_vals = create_ragged_ndarray(
        [
            "hi",
            1,
            None,
            [[[[]]]],
            {"a": [[{"b": 2, "c": UserObj(i=123)}]]},
            UserObj(i=456),
        ]
    )

    inferred_dtype = _infer_pyarrow_type(column_vals)

    # Arrow (17.0) seems to fallback to assume the dtype of the first element
    assert pa.string().equals(inferred_dtype)


def test_convert_to_pyarrow_array_object_ext_type_fallback():
    column_values = create_ragged_ndarray(
        [
            "hi",
            1,
            None,
            [[[[]]]],
            {"a": [[{"b": 2, "c": UserObj(i=123)}]]},
            UserObj(i=456),
        ]
    )
    column_name = "py_object_column"

    # First, assert that straightforward conversion into Arrow native types fails
    with pytest.raises(ArrowConversionError) as exc_info:
        _convert_to_pyarrow_native_array(column_values, column_name)

    assert (
        str(exc_info.value)
        == "Error converting column 'py_object_column' (target type: string) to Arrow: ['hi' 1 None list([[[[]]]]) {'a': [[{'b': 2, 'c': UserObj(i=123)}]]}\n UserObj(i=456)]"  # noqa: E501
    )

    # Subsequently, assert that fallback to `ArrowObjectExtensionType` succeeds
    pa_array = convert_to_pyarrow_array(column_values, column_name)

    assert pa_array.to_pylist() == column_values.tolist()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-x", __file__]))
