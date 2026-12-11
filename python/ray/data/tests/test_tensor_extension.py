import itertools
import threading
from unittest.mock import patch

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.arrow_ops.transform_pyarrow import combine_chunked_array
from ray.data._internal.tensor_extensions.arrow import (
    ArrowConversionError,
    ArrowTensorArray,
    ArrowTensorType,
    ArrowTensorTypeV2,
    ArrowVariableShapedTensorArray,
    ArrowVariableShapedTensorType,
    FixedShapeTensorFormat,
    FixedShapeTensorType,
    _are_contiguous_1d_views,
    _concat_ndarrays,
    concat_tensor_arrays,
    create_arrow_fixed_shape_tensor_type,
    native_tensor_array_to_numpy,
    unify_tensor_arrays,
)
from ray.data._internal.tensor_extensions.pandas import (
    TensorArray,
    TensorArrayElement,
    TensorDtype,
)
from ray.data._internal.tensor_extensions.utils import (
    _is_ndarray_variable_shaped_tensor,
    _should_convert_to_tensor,
    create_ragged_ndarray,
)
from ray.data.context import DataContext


@pytest.mark.parametrize(
    "values",
    [
        [np.zeros((3, 1)), np.zeros((3, 2))],
        [np.zeros((3,))],
    ],
)
def test_create_ragged_ndarray(values, tensor_format_context):
    ragged_array = create_ragged_ndarray(values)
    assert len(ragged_array) == len(values)
    for actual_array, expected_array in zip(ragged_array, values):
        np.testing.assert_array_equal(actual_array, expected_array)


def test_tensor_array_validation():
    # Test unknown input type raises TypeError.
    with pytest.raises(TypeError):
        TensorArray(object())

    # Test non-primitive element raises TypeError.
    with pytest.raises(TypeError):
        TensorArray(np.array([object(), object()]))

    with pytest.raises(TypeError):
        TensorArray([object(), object()])


def test_tensor_array_from_tensor_array_element():
    # NumPy 2 made ``np.array(..., copy=False)`` raise whenever a copy is needed,
    # which is always the case for the single-element list built here.
    arr = TensorArray(np.arange(12).reshape((3, 2, 2)))
    element = arr[1]
    assert isinstance(element, TensorArrayElement)

    t_arr = TensorArray(element)

    assert len(t_arr) == 1
    np.testing.assert_array_equal(t_arr.to_numpy(), np.arange(4, 8).reshape((1, 2, 2)))


def test_pandas_to_arrow_fixed_shape_tensor_conversion(tensor_format_context):
    # First, convert Pandas serise w/ nulls to numpy
    array = pd.Series([1, 2, 3, None], dtype=pd.Int64Dtype).to_numpy().reshape((2, 2))

    # First, check on singular tensor of shape (2, 2, 2)
    input_tensor = np.stack([array, array])

    pa_tensor = ArrowTensorArray.from_numpy(input_tensor)
    res_tensor = pa_tensor.to_numpy_ndarray()

    np.testing.assert_array_equal(res_tensor, np.stack([array.astype(np.float64)] * 2))

    # Next, check "ragged" tensor
    #   - Outermost ndarray is of shape (2,) (dtype='O')
    #   - Internal ndarrays are homogeneously shaped (2, 2) (dtype='O')
    input_tensor = create_ragged_ndarray([array, array])

    pa_tensor = ArrowTensorArray.from_numpy(input_tensor)
    res_tensor = pa_tensor.to_numpy_ndarray()
    np.testing.assert_array_equal(res_tensor, np.stack([array.astype(np.float64)] * 2))


def test_pandas_to_arrow_var_shape_tensor_conversion():
    # First, convert Pandas series w/ nulls to numpy
    array = pd.Series([1, 2, 3, None], dtype=pd.Int64Dtype).to_numpy()

    input_tensor = create_ragged_ndarray([array.reshape(1, 4), array.reshape((2, 2))])

    # For ragged arrays, we need to convert each element individually
    expected_np_tensor = create_ragged_ndarray(
        [t.astype(np.float64) for t in input_tensor]
    )

    pa_tensor = ArrowVariableShapedTensorArray.from_numpy(input_tensor)
    res_tensor = pa_tensor.to_numpy()

    assert len(res_tensor) == len(expected_np_tensor)
    for actual, expected in zip(res_tensor, expected_np_tensor):
        np.testing.assert_array_equal(actual, expected)


def test_arrow_scalar_tensor_array_roundtrip(tensor_format_context):
    tensor_format = tensor_format_context

    arr = np.arange(1000).reshape((10, 1, 100))
    ata = ArrowTensorArray.from_numpy(arr)
    assert isinstance(ata.type, tensor_format.to_type())
    assert len(ata) == len(arr)
    if tensor_format == FixedShapeTensorFormat.ARROW_NATIVE:
        out = ata.to_numpy_ndarray()
    else:
        out = ata.to_numpy()
    np.testing.assert_array_equal(out, arr)


def test_arrow_scalar_tensor_array_roundtrip_boolean(tensor_format_context):
    arr = np.array([True, False, False, True])
    ata = ArrowTensorArray.from_numpy(arr)
    assert isinstance(ata.type, pa.DataType)
    assert len(ata) == len(arr)
    # Zero-copy is not possible since Arrow bitpacks boolean arrays while NumPy does
    # not.
    out = ata.to_numpy(zero_copy_only=False)
    np.testing.assert_array_equal(out, arr)


def test_scalar_tensor_array_roundtrip(tensor_format_context):
    tensor_format = tensor_format_context

    arr = np.arange(1000).reshape(10, 1, 100)
    ta = TensorArray(arr)
    assert isinstance(ta.dtype, TensorDtype)
    assert len(ta) == len(arr)
    out = ta.to_numpy()
    np.testing.assert_array_equal(out, arr)

    # Check Arrow conversion.
    ata = ta.__arrow_array__()
    assert isinstance(ata.type, pa.DataType)
    assert len(ata) == len(arr)
    if tensor_format == FixedShapeTensorFormat.ARROW_NATIVE:
        out = ata.to_numpy_ndarray()
    else:
        out = ata.to_numpy()
    np.testing.assert_array_equal(out, arr)


def test_arrow_variable_shaped_tensor_array_validation(tensor_format_context):
    # Test tensor elements with differing dimensions raises ValueError.
    with pytest.raises(ValueError):
        ArrowVariableShapedTensorArray.from_numpy([np.ones((2, 2)), np.ones((3, 3, 3))])

    # Test arbitrary object raises ValueError.
    with pytest.raises(ValueError):
        ArrowVariableShapedTensorArray.from_numpy(object())

    # Test empty array raises ValueError.
    with pytest.raises(ValueError):
        ArrowVariableShapedTensorArray.from_numpy(np.array([]))

    # Test deeply ragged tensor raises ValueError.
    with pytest.raises(ValueError):
        ArrowVariableShapedTensorArray.from_numpy(
            np.array(
                [
                    np.array(
                        [
                            np.array([1, 2]),
                            np.array([3, 4, 5]),
                        ],
                        dtype=object,
                    ),
                    np.array(
                        [
                            np.array([5, 6, 7, 8]),
                        ],
                        dtype=object,
                    ),
                    np.array(
                        [
                            np.array([5, 6, 7, 8]),
                            np.array([5, 6, 7, 8]),
                            np.array([5, 6, 7, 8]),
                        ],
                        dtype=object,
                    ),
                ],
                dtype=object,
            )
        )


def test_arrow_variable_shaped_tensor_array_roundtrip(restore_data_context):
    shapes = [(2, 2), (3, 3), (4, 4)]
    cumsum_sizes = np.cumsum([0] + [np.prod(shape) for shape in shapes[:-1]])
    arrs = [
        np.arange(offset, offset + np.prod(shape)).reshape(shape)
        for offset, shape in zip(cumsum_sizes, shapes)
    ]

    arr = create_ragged_ndarray(arrs)
    ata = ArrowVariableShapedTensorArray.from_numpy(arr)

    assert isinstance(ata.type, ArrowVariableShapedTensorType)
    assert len(ata) == len(arr)

    out = ata.to_numpy()
    for o, a in zip(out, arr):
        np.testing.assert_array_equal(o, a)


def test_arrow_variable_shaped_tensor_array_roundtrip_boolean(restore_data_context):
    arr = np.array(
        [[True, False], [False, False, True], [False], [True, True, False, True]],
        dtype=object,
    )
    ata = ArrowVariableShapedTensorArray.from_numpy(arr)
    assert isinstance(ata.type, ArrowVariableShapedTensorType)
    assert len(ata) == len(arr)
    out = ata.to_numpy()
    for o, a in zip(out, arr):
        np.testing.assert_array_equal(o, a)


def test_arrow_variable_shaped_tensor_array_roundtrip_contiguous_optimization(
    restore_data_context,
):
    # Test that a roundtrip on slices of an already-contiguous 1D base array does not
    # create any unnecessary copies.
    base = np.arange(6)
    base_address = base.__array_interface__["data"][0]
    arr = np.array([base[:2], base[2:]], dtype=object)
    ata = ArrowVariableShapedTensorArray.from_numpy(arr)
    assert isinstance(ata.type, ArrowVariableShapedTensorType)
    assert len(ata) == len(arr)
    assert ata.storage.field("data").buffers()[3].address == base_address
    out = ata.to_numpy()
    for o, a in zip(out, arr):
        assert o.base.address == base_address
        np.testing.assert_array_equal(o, a)


def test_arrow_variable_shaped_tensor_array_slice(restore_data_context):
    shapes = [(2, 2), (3, 3), (4, 4)]
    cumsum_sizes = np.cumsum([0] + [np.prod(shape) for shape in shapes[:-1]])
    arrs = [
        np.arange(offset, offset + np.prod(shape)).reshape(shape)
        for offset, shape in zip(cumsum_sizes, shapes)
    ]
    arr = np.array(arrs, dtype=object)
    ata = ArrowVariableShapedTensorArray.from_numpy(arr)
    assert isinstance(ata.type, ArrowVariableShapedTensorType)
    assert len(ata) == len(arr)
    indices = [0, 1, 2]
    for i in indices:
        np.testing.assert_array_equal(ata[i], arr[i])
    slices = [
        slice(0, 1),
        slice(1, 2),
        slice(2, 3),
        slice(0, 2),
        slice(1, 3),
        slice(0, 3),
    ]
    for slice_ in slices:
        ata_slice = ata[slice_]
        ata_slice_np = ata_slice.to_numpy()
        arr_slice = arr[slice_]
        # Check for equivalent dtypes and shapes.
        assert ata_slice_np.dtype == arr_slice.dtype
        assert ata_slice_np.shape == arr_slice.shape
        # Iteration over tensor array slices triggers NumPy conversion.
        for o, e in zip(ata_slice, arr_slice):
            np.testing.assert_array_equal(o, e)


def test_arrow_variable_shaped_bool_tensor_array_slice(restore_data_context):
    arr = np.array(
        [
            [True],
            [True, False],
            [False, True, False],
        ],
        dtype=object,
    )
    ata = ArrowVariableShapedTensorArray.from_numpy(arr)
    assert isinstance(ata.type, ArrowVariableShapedTensorType)
    assert len(ata) == len(arr)
    indices = [0, 1, 2]
    for i in indices:
        np.testing.assert_array_equal(ata[i], arr[i])

    slices = [
        slice(0, 1),
        slice(1, 2),
        slice(2, 3),
        slice(0, 2),
        slice(1, 3),
        slice(0, 3),
    ]
    for slice_ in slices:
        ata_slice = ata[slice_]
        ata_slice_np = ata_slice.to_numpy()
        arr_slice = arr[slice_]
        # Check for equivalent dtypes and shapes.
        assert ata_slice_np.dtype == arr_slice.dtype
        assert ata_slice_np.shape == arr_slice.shape
        # Iteration over tensor array slices triggers NumPy conversion.
        for o, e in zip(ata_slice, arr_slice):
            np.testing.assert_array_equal(o, e)


def test_arrow_variable_shaped_string_tensor_array_slice(restore_data_context):
    arr = np.array(
        [
            ["Philip", "J", "Fry"],
            ["Leela", "Turanga"],
            ["Professor", "Hubert", "J", "Farnsworth"],
            ["Lrrr"],
        ],
        dtype=object,
    )
    ata = ArrowVariableShapedTensorArray.from_numpy(arr)
    assert isinstance(ata.type, ArrowVariableShapedTensorType)
    assert len(ata) == len(arr)
    indices = [0, 1, 2, 3]
    for i in indices:
        np.testing.assert_array_equal(ata[i], arr[i])
    slices = [
        slice(0, 1),
        slice(1, 2),
        slice(2, 3),
        slice(3, 4),
        slice(0, 2),
        slice(1, 3),
        slice(2, 4),
        slice(0, 3),
        slice(1, 4),
        slice(0, 4),
    ]
    for slice_ in slices:
        ata_slice = ata[slice_]
        ata_slice_np = ata_slice.to_numpy()
        arr_slice = arr[slice_]
        # Check for equivalent dtypes and shapes.
        assert ata_slice_np.dtype == arr_slice.dtype
        assert ata_slice_np.shape == arr_slice.shape
        # Iteration over tensor array slices triggers NumPy conversion.
        for o, e in zip(ata_slice, arr_slice):
            np.testing.assert_array_equal(o, e)


def test_variable_shaped_tensor_array_roundtrip(restore_data_context):
    shapes = [(2, 2), (3, 3), (4, 4)]
    cumsum_sizes = np.cumsum([0] + [np.prod(shape) for shape in shapes[:-1]])
    arrs = [
        np.arange(offset, offset + np.prod(shape)).reshape(shape)
        for offset, shape in zip(cumsum_sizes, shapes)
    ]
    arr = np.array(arrs, dtype=object)
    ta = TensorArray(arr)
    assert isinstance(ta.dtype, TensorDtype)
    assert len(ta) == len(arr)
    out = ta.to_numpy()
    for o, a in zip(out, arr):
        np.testing.assert_array_equal(o, a)

    # Check Arrow conversion.
    ata = ta.__arrow_array__()
    assert isinstance(ata.type, ArrowVariableShapedTensorType)
    assert len(ata) == len(arr)
    out = ata.to_numpy()
    for o, a in zip(out, arr):
        np.testing.assert_array_equal(o, a)


def test_variable_shaped_tensor_array_slice(restore_data_context):
    shapes = [(2, 2), (3, 3), (4, 4)]
    cumsum_sizes = np.cumsum([0] + [np.prod(shape) for shape in shapes[:-1]])
    arrs = [
        np.arange(offset, offset + np.prod(shape)).reshape(shape)
        for offset, shape in zip(cumsum_sizes, shapes)
    ]
    arr = np.array(arrs, dtype=object)
    ta = TensorArray(arr)
    assert isinstance(ta.dtype, TensorDtype)
    assert len(ta) == len(arr)
    indices = [0, 1, 2]
    for i in indices:
        np.testing.assert_array_equal(ta[i], arr[i])
    slices = [
        slice(0, 1),
        slice(1, 2),
        slice(2, 3),
        slice(0, 2),
        slice(1, 3),
        slice(0, 3),
    ]
    for slice_ in slices:
        for o, e in zip(ta[slice_], arr[slice_]):
            np.testing.assert_array_equal(o, e)


def test_tensor_array_ops(tensor_format_context):
    outer_dim = 3
    inner_shape = (2, 2, 2)
    shape = (outer_dim,) + inner_shape
    num_items = np.prod(np.array(shape))
    arr = np.arange(num_items).reshape(shape)

    df = pd.DataFrame({"one": [1, 2, 3], "two": TensorArray(arr)})

    def apply_arithmetic_ops(arr):
        return 2 * (arr + 1) / 3

    def apply_comparison_ops(arr):
        return arr % 2 == 0

    def apply_logical_ops(arr):
        return arr & (3 * arr) | (5 * arr)

    # Op tests, using NumPy as the groundtruth.
    np.testing.assert_equal(apply_arithmetic_ops(arr), apply_arithmetic_ops(df["two"]))

    np.testing.assert_equal(apply_comparison_ops(arr), apply_comparison_ops(df["two"]))

    np.testing.assert_equal(apply_logical_ops(arr), apply_logical_ops(df["two"]))


def test_tensor_array_array_protocol(tensor_format_context):
    outer_dim = 3
    inner_shape = (2, 2, 2)
    shape = (outer_dim,) + inner_shape
    num_items = np.prod(np.array(shape))
    arr = np.arange(num_items).reshape(shape)

    t_arr = TensorArray(arr)

    np.testing.assert_array_equal(
        np.asarray(t_arr, dtype=np.float32), arr.astype(np.float32)
    )

    t_arr_elem = t_arr[0]

    np.testing.assert_array_equal(
        np.asarray(t_arr_elem, dtype=np.float32), arr[0].astype(np.float32)
    )


def test_tensor_array_dataframe_repr(tensor_format_context):
    outer_dim = 3
    inner_shape = (2, 2)
    shape = (outer_dim,) + inner_shape
    num_items = np.prod(np.array(shape))
    arr = np.arange(num_items).reshape(shape)

    t_arr = TensorArray(arr)
    df = pd.DataFrame({"a": t_arr})

    expected_repr = """                      a
0  [[ 0,  1], [ 2,  3]]
1  [[ 4,  5], [ 6,  7]]
2  [[ 8,  9], [10, 11]]"""
    assert repr(df) == expected_repr


def test_tensor_array_scalar_cast(tensor_format_context):
    outer_dim = 3
    inner_shape = (1,)
    shape = (outer_dim,) + inner_shape
    num_items = np.prod(np.array(shape))
    arr = np.arange(num_items).reshape(shape)

    t_arr = TensorArray(arr)

    for t_arr_elem, arr_elem in zip(t_arr, arr):
        assert float(t_arr_elem) == float(arr_elem)

    arr = np.arange(1).reshape((1, 1, 1))
    t_arr = TensorArray(arr)
    assert float(t_arr) == float(arr)


def test_tensor_array_reductions(tensor_format_context):
    outer_dim = 3
    inner_shape = (2, 2, 2)
    shape = (outer_dim,) + inner_shape
    num_items = np.prod(np.array(shape))
    arr = np.arange(num_items).reshape(shape)

    df = pd.DataFrame({"one": list(range(outer_dim)), "two": TensorArray(arr)})

    # Reduction tests, using NumPy as the groundtruth.
    for name, reducer in TensorArray.SUPPORTED_REDUCERS.items():
        np_kwargs = {}
        if name in ("std", "var"):
            # Pandas uses a ddof default of 1 while NumPy uses 0.
            # Give NumPy a ddof kwarg of 1 in order to ensure equivalent
            # standard deviation calculations.
            np_kwargs["ddof"] = 1
        np.testing.assert_equal(df["two"].agg(name), reducer(arr, axis=0, **np_kwargs))


@pytest.mark.parametrize("shape", [(2, 0), (2, 5, 0), (0, 5), (0, 0)])
def test_zero_length_arrow_tensor_array_roundtrip(tensor_format_context, shape):
    arr = np.empty(shape, dtype=np.int8)
    t_arr = ArrowTensorArray.from_numpy(arr)
    assert len(t_arr) == len(arr)
    out = t_arr.to_numpy_ndarray()
    np.testing.assert_array_equal(out, arr)


@pytest.mark.parametrize("chunked", [False, True])
def test_arrow_tensor_array_getitem(chunked, tensor_format_context):
    tensor_format = tensor_format_context

    outer_dim = 3
    inner_shape = (2, 2, 2)
    shape = (outer_dim,) + inner_shape
    num_items = np.prod(np.array(shape))
    arr = np.arange(num_items).reshape(shape)

    t_arr = ArrowTensorArray.from_numpy(arr)
    if chunked:
        t_arr = pa.chunked_array(t_arr)

    for idx in range(outer_dim):
        item = t_arr[idx]
        # Returns native FixedShapeTensorScalar
        np.testing.assert_array_equal(item.to_numpy(), arr[idx])

        # NOTE: In addition we verify that for existing ``ArrowTensorScalar``
        #       implements `__array__` method therefore implementing Numpy
        #       array protocol
        if tensor_format != FixedShapeTensorFormat.ARROW_NATIVE:
            np.testing.assert_array_equal(item, arr[idx])

    # Test __iter__.
    for t_subarr, subarr in zip(t_arr, arr):
        # Returns native FixedShapeTensorScalar
        np.testing.assert_array_equal(t_subarr.to_numpy(), subarr)

    # Test to_pylist.
    # Note: With tensor_format_context fixture, ARROW_NATIVE is only tested when
    # FixedShapeTensorType is available (PyArrow >= 12), so no fallback needed.
    if tensor_format == FixedShapeTensorFormat.ARROW_NATIVE:
        np.testing.assert_array_equal(t_arr.to_pylist(), arr.reshape(outer_dim, -1))
    else:
        np.testing.assert_array_equal(t_arr.to_pylist(), list(arr))

    # Test slicing and indexing.
    t_arr2 = t_arr[1:]
    if chunked:
        # For extension arrays, ChunkedArray.to_numpy() concatenates chunk storage
        # arrays and calls to_numpy() on the resulting array, which returns the wrong
        # ndarray.
        # TODO(Clark): Fix this in Arrow by (1) providing an ExtensionArray hook for
        # concatenation, and (2) using that + a to_numpy() call on the resulting
        # ExtensionArray.
        t_arr2_npy = t_arr2.chunk(0).to_numpy_ndarray()
    else:
        t_arr2_npy = t_arr2.to_numpy_ndarray()

    np.testing.assert_array_equal(t_arr2_npy, arr[1:])

    for idx in range(1, outer_dim):
        item = t_arr2[idx - 1]
        # Returns native FixedShapeTensorScalar
        np.testing.assert_array_equal(item.to_numpy(), arr[idx])


@pytest.mark.parametrize("chunked", [False, True])
def test_arrow_variable_shaped_tensor_array_getitem(chunked, tensor_format_context):
    shapes = [(2, 2), (3, 3), (4, 4)]
    outer_dim = len(shapes)
    cumsum_sizes = np.cumsum([0] + [np.prod(shape) for shape in shapes[:-1]])
    arrs = [
        np.arange(offset, offset + np.prod(shape)).reshape(shape)
        for offset, shape in zip(cumsum_sizes, shapes)
    ]
    arr = np.array(arrs, dtype=object)
    t_arr = ArrowVariableShapedTensorArray.from_numpy(arr)

    if chunked:
        t_arr = pa.chunked_array(t_arr)

    for idx in range(outer_dim):
        np.testing.assert_array_equal(t_arr[idx], arr[idx])

    # Test __iter__.
    for t_subarr, subarr in zip(t_arr, arr):
        np.testing.assert_array_equal(t_subarr, subarr)

    # Test to_pylist.
    for t_subarr, subarr in zip(t_arr.to_pylist(), list(arr)):
        np.testing.assert_array_equal(t_subarr, subarr)

    # Test slicing and indexing.
    t_arr2 = t_arr[1:]
    if chunked:
        # For extension arrays, ChunkedArray.to_numpy() concatenates chunk storage
        # arrays and calls to_numpy() on the resulting array, which returns the wrong
        # ndarray.
        # TODO(Clark): Fix this in Arrow by (1) providing an ExtensionArray hook for
        # concatenation, and (2) using that + a to_numpy() call on the resulting
        # ExtensionArray.
        t_arr2_npy = t_arr2.chunk(0).to_numpy()
    else:
        t_arr2_npy = t_arr2.to_numpy()

    for t_subarr, subarr in zip(t_arr2_npy, arr[1:]):
        np.testing.assert_array_equal(t_subarr, subarr)

    for idx in range(1, outer_dim):
        np.testing.assert_array_equal(t_arr2[idx - 1], arr[idx])


@pytest.mark.parametrize(
    "test_arr,dtype",
    [
        ([[1, 2], [3, 4], [5, 6], [7, 8]], None),
        ([[1, 2], [3, 4], [5, 6], [7, 8]], np.int32),
        ([[1, 2], [3, 4], [5, 6], [7, 8]], np.int16),
        ([[1, 2], [3, 4], [5, 6], [7, 8]], np.longlong),
        ([[1.5, 2.5], [3.3, 4.2], [5.2, 6.9], [7.6, 8.1]], None),
        ([[1.5, 2.5], [3.3, 4.2], [5.2, 6.9], [7.6, 8.1]], np.float32),
        ([[1.5, 2.5], [3.3, 4.2], [5.2, 6.9], [7.6, 8.1]], np.float16),
        ([["B", "A"], ["A", "B"], ["A", "A"], ["B", "B"]], None),
        ([[False, True], [True, False], [True, True], [False, False]], None),
    ],
)
def test_arrow_tensor_array_slice(test_arr, dtype, tensor_format_context):
    # Test that ArrowTensorArray slicing works as expected.
    arr = np.array(test_arr, dtype=dtype)
    ata = ArrowTensorArray.from_numpy(arr)
    np.testing.assert_array_equal(ata.to_numpy_ndarray(), arr)
    slice1 = ata.slice(0, 2)
    np.testing.assert_array_equal(slice1.to_numpy_ndarray(), arr[0:2])
    np.testing.assert_array_equal(slice1[1].as_py(), arr[1])
    slice2 = ata.slice(2, 2)
    np.testing.assert_array_equal(slice2.to_numpy_ndarray(), arr[2:4])
    np.testing.assert_array_equal(slice2[1].as_py(), arr[3])


pytest_tensor_array_concat_shapes = [(1, 2, 2), (3, 2, 2), (2, 3, 3)]
pytest_tensor_array_concat_arrs = [
    np.arange(np.prod(shape)).reshape(shape)
    for shape in pytest_tensor_array_concat_shapes
]
pytest_tensor_array_concat_arrs += [
    create_ragged_ndarray(
        [np.arange(4).reshape((2, 2)), np.arange(4, 13).reshape((3, 3))]
    )
]
pytest_tensor_array_concat_arr_combinations = list(
    itertools.combinations(pytest_tensor_array_concat_arrs, 2)
)


@pytest.mark.parametrize("a1,a2", pytest_tensor_array_concat_arr_combinations)
def test_tensor_array_concat(a1, a2, tensor_format_context):
    ta1 = TensorArray(a1)
    ta2 = TensorArray(a2)
    ta = TensorArray._concat_same_type([ta1, ta2])
    assert len(ta) == a1.shape[0] + a2.shape[0]
    assert ta.dtype.element_dtype == ta1.dtype.element_dtype
    if a1.shape[1:] == a2.shape[1:]:
        assert ta.dtype.element_shape == a1.shape[1:]
        np.testing.assert_array_equal(ta.to_numpy(), np.concatenate([a1, a2]))
    else:
        assert ta.dtype.element_shape == (None,) * (len(a1.shape) - 1)
        for arr, expected in zip(
            ta.to_numpy(), np.array([e for a in [a1, a2] for e in a], dtype=object)
        ):
            np.testing.assert_array_equal(arr, expected)


@pytest.mark.parametrize("a1,a2", pytest_tensor_array_concat_arr_combinations)
def test_arrow_tensor_array_concat(a1, a2, tensor_format_context):
    tensor_format = tensor_format_context

    ta1 = ArrowTensorArray.from_numpy(a1)
    ta2 = ArrowTensorArray.from_numpy(a2)
    ta = concat_tensor_arrays([ta1, ta2])
    assert len(ta) == a1.shape[0] + a2.shape[0]

    if a1.shape[1:] == a2.shape[1:]:
        # With tensor_format_context, ARROW_NATIVE is only tested when
        # FixedShapeTensorType is available, so to_type() is safe to use
        assert isinstance(ta.type, tensor_format.to_type())
        assert ta.type.storage_type == ta1.type.storage_type
        assert ta.type.storage_type == ta2.type.storage_type
        assert tuple(ta.type.shape) == a1.shape[1:]

        np.testing.assert_array_equal(ta.to_numpy_ndarray(), np.concatenate([a1, a2]))

    else:
        assert isinstance(ta.type, ArrowVariableShapedTensorType)
        assert pa.types.is_struct(ta.type.storage_type)
        for arr, expected in zip(
            ta.to_numpy(), np.array([e for a in [a1, a2] for e in a], dtype=object)
        ):
            np.testing.assert_array_equal(arr, expected)


def test_variable_shaped_tensor_array_chunked_concat(tensor_format_context):
    # Test that chunking a tensor column and concatenating its chunks preserves typing
    # and underlying data.
    shape1 = (2, 2, 2)
    shape2 = (3, 4, 4)
    a1 = np.arange(np.prod(shape1)).reshape(shape1)
    a2 = np.arange(np.prod(shape2)).reshape(shape2)
    ta1 = ArrowTensorArray.from_numpy(a1)
    ta2 = ArrowTensorArray.from_numpy(a2)
    unified_arrs = unify_tensor_arrays([ta1, ta2])
    ta = concat_tensor_arrays(unified_arrs)
    assert len(ta) == shape1[0] + shape2[0]
    assert isinstance(ta.type, ArrowVariableShapedTensorType)
    assert pa.types.is_struct(ta.type.storage_type)
    for arr, expected in zip(
        ta.to_numpy(), np.array([e for a in [a1, a2] for e in a], dtype=object)
    ):
        np.testing.assert_array_equal(arr, expected)


@pytest.mark.parametrize("fixed_first", [True, False])
def test_unify_fixed_shaped_with_lower_ndim_variable_shaped(
    fixed_first, tensor_format_context
):
    # Unifying a fixed-shaped 2D tensor array with a variable-shaped 1D one
    # requires padding the 1D shapes with a leading singleton axis.
    fixed = np.arange(8).reshape((2, 2, 2))
    ragged = [np.arange(2), np.arange(3)]
    ta_fixed = ArrowTensorArray.from_numpy(fixed)
    ta_ragged = ArrowVariableShapedTensorArray.from_numpy(ragged)

    expected = list(fixed) + [r[np.newaxis] for r in ragged]
    arrs = [ta_fixed, ta_ragged]
    if not fixed_first:
        arrs.reverse()
        expected = expected[2:] + expected[:2]

    ta = concat_tensor_arrays(unify_tensor_arrays(arrs))
    assert isinstance(ta.type, ArrowVariableShapedTensorType)
    assert ta.type.ndim == 2
    assert len(ta) == len(expected)
    for arr, exp in zip(ta.to_numpy(), expected):
        np.testing.assert_array_equal(arr, exp)


def test_unify_fixed_shaped_with_lower_ndim_variable_shaped_null_rows(
    tensor_format_context,
):
    # Null rows must stay null after the shapes are padded.
    ta_fixed = ArrowTensorArray.from_numpy(np.arange(8).reshape((2, 2, 2)))
    ta_ragged = ArrowVariableShapedTensorArray.from_numpy(
        [np.arange(2), np.arange(3), np.arange(4)]
    ).take(pa.array([0, None, 1, 2], type=pa.int64()))
    # Slice so the null mask has an offset.
    ta_ragged = ta_ragged.slice(1)

    ta = concat_tensor_arrays(unify_tensor_arrays([ta_fixed, ta_ragged]))
    assert ta.type.ndim == 2
    assert ta.is_null().to_pylist() == [False, False, True, False, False]
    # Read rows one at a time: converting null tensor rows with to_numpy() is
    # a separate issue.
    expected = [*np.arange(8).reshape((2, 2, 2)), None, [np.arange(3)], [np.arange(4)]]
    for i, exp in enumerate(expected):
        row = ta[i].as_py()
        if exp is None:
            assert row is None
        else:
            np.testing.assert_array_equal(row, exp)


@pytest.mark.parametrize("fixed_first", [True, False])
@pytest.mark.parametrize("ragged_kind", ["all_null", "empty"])
def test_unify_fixed_shaped_with_lower_ndim_variable_shaped_no_valid_rows(
    ragged_kind, fixed_first, tensor_format_context
):
    # With no valid rows, pa.array() can't infer the shape type from the
    # values, so it has to be passed explicitly.
    fixed = np.arange(8).reshape((2, 2, 2))
    ta_fixed = ArrowTensorArray.from_numpy(fixed)
    ta_ragged = ArrowVariableShapedTensorArray.from_numpy([np.arange(2), np.arange(3)])
    if ragged_kind == "all_null":
        ta_ragged = ta_ragged.take(pa.array([None, None], type=pa.int64()))
        expected = [*fixed, None, None]
    else:
        ta_ragged = ta_ragged.slice(0, 0)
        expected = [*fixed]
    arrs = [ta_fixed, ta_ragged]
    if not fixed_first:
        arrs.reverse()
        expected = expected[2:] + expected[:2]

    ta = concat_tensor_arrays(unify_tensor_arrays(arrs))
    assert ta.type.ndim == 2
    assert ta.is_null().to_pylist() == [exp is None for exp in expected]
    for i, exp in enumerate(expected):
        row = ta[i].as_py()
        if exp is None:
            assert row is None
        else:
            np.testing.assert_array_equal(row, exp)


def test_variable_shaped_tensor_array_uniform_dim(tensor_format_context):
    shape1 = (3, 2, 2)
    shape2 = (3, 4, 4)
    a1 = np.arange(np.prod(shape1)).reshape(shape1)
    a2 = np.arange(np.prod(shape2)).reshape(shape2)
    ta = TensorArray([a1, a2])
    assert len(ta) == 2
    assert ta.is_variable_shaped
    for a, expected in zip(ta.to_numpy(), [a1, a2]):
        np.testing.assert_array_equal(a, expected)


def test_large_arrow_tensor_array(tensor_format_context):
    tensor_format = tensor_format_context
    test_arr = np.ones((1000, 550), dtype=np.uint8)

    if tensor_format == FixedShapeTensorFormat.V1:
        with pytest.raises(ArrowConversionError) as exc_info:
            ta = ArrowTensorArray.from_numpy([test_arr] * 4000)

        assert (
            repr(exc_info.value.__cause__)
            == "ArrowInvalid('Negative offsets in list array')"
        )
    else:
        ta = ArrowTensorArray.from_numpy([test_arr] * 4000)
        assert len(ta) == 4000
        ta = ta.to_numpy_ndarray()
        for arr in ta:
            assert arr.shape == (1000, 550)


def test_tensor_array_string_tensors_simple(tensor_format_context):
    """Simple test for fixed-shape string tensor arrays with pandas/arrow roundtrip."""
    # Create fixed-shape string tensor
    string_tensors = np.array(
        [["hello", "world"], ["arrow", "pandas"], ["tensor", "string"]]
    )

    # Create pandas DataFrame with TensorArray
    df_pandas = pd.DataFrame({"id": [1, 2, 3], "strings": TensorArray(string_tensors)})
    # Convert to Arrow table
    arrow_table = pa.Table.from_pandas(df_pandas)

    # Verify the roundtrip preserves the data
    original_strings = df_pandas["strings"].to_numpy()
    roundtrip_strings = combine_chunked_array(arrow_table["strings"]).to_numpy_ndarray()

    np.testing.assert_array_equal(original_strings, roundtrip_strings)
    np.testing.assert_array_equal(roundtrip_strings, string_tensors)


def test_tensor_type_equality_checks():
    # Test that different types are not equal
    fs_tensor_type_v1 = ArrowTensorType((2, 3), pa.int64())
    fs_tensor_type_v2 = ArrowTensorTypeV2((2, 3), pa.int64())

    assert fs_tensor_type_v1 != fs_tensor_type_v2

    # Test different shapes/dtypes aren't equal
    assert fs_tensor_type_v1 != ArrowTensorType((3, 3), pa.int64())
    assert fs_tensor_type_v1 != ArrowTensorType((2, 3), pa.float64())
    assert fs_tensor_type_v2 != ArrowTensorTypeV2((3, 3), pa.int64())
    assert fs_tensor_type_v2 != ArrowTensorTypeV2((2, 3), pa.float64())

    # Test var-shaped tensor type
    vs_tensor_type = ArrowVariableShapedTensorType(pa.int64(), 2)

    # Test that different types are not equal
    assert vs_tensor_type == ArrowVariableShapedTensorType(pa.int64(), 3)
    assert vs_tensor_type != ArrowVariableShapedTensorType(pa.float64(), 2)
    assert vs_tensor_type != fs_tensor_type_v1
    assert vs_tensor_type != fs_tensor_type_v2


class TestCreateFixedShapeTensorType:
    """Tests for the create_arrow_fixed_shape_tensor_type factory function."""

    @pytest.mark.parametrize(
        "tensor_format,expected_type_if_native_available,expected_type_fallback",
        [
            # V1
            (FixedShapeTensorFormat.V1, ArrowTensorType, ArrowTensorType),
            # V2 (default)
            (FixedShapeTensorFormat.V2, ArrowTensorTypeV2, ArrowTensorTypeV2),
            # NATIVE with V2 fallback when NATIVE unavailable
            (
                FixedShapeTensorFormat.ARROW_NATIVE,
                FixedShapeTensorType,
                ArrowTensorTypeV2,
            ),
        ],
    )
    def test_context_defaults(
        self,
        tensor_format_context,
        expected_type_if_native_available,
        expected_type_fallback,
    ):
        """Test default tensor type based on context settings with fallback behavior."""
        tensor_type = create_arrow_fixed_shape_tensor_type(
            shape=(2, 3), dtype=pa.int64()
        )

        if FixedShapeTensorType is not None:
            assert isinstance(tensor_type, expected_type_if_native_available)
        else:
            assert isinstance(tensor_type, expected_type_fallback)

    @pytest.mark.parametrize(
        "dtype",
        [pa.int8(), pa.int16(), pa.int32(), pa.int64(), pa.float32(), pa.float64()],
    )
    def test_various_dtypes(self, tensor_format_context, dtype):
        """Test factory works with various PyArrow dtypes across all formats."""
        tensor_type = create_arrow_fixed_shape_tensor_type(shape=(2, 2), dtype=dtype)
        assert tensor_type.value_type == dtype


def test_arrow_fixed_shape_tensor_format_eq_with_concat(tensor_format_context):
    """Test that ArrowTensorType, ArrowTensorTypeV2, and native tensor type __eq__
    methods work correctly when concatenating Arrow arrays with the same tensor type."""

    tensor_format = tensor_format_context
    # Create the appropriate tensor type based on format
    if tensor_format == FixedShapeTensorFormat.V1:
        tensor_type = ArrowTensorType((2, 3), pa.int64())
    elif tensor_format == FixedShapeTensorFormat.V2:
        tensor_type = ArrowTensorTypeV2((2, 3), pa.int64())
    else:  # ARROW_NATIVE
        tensor_type = pa.fixed_shape_tensor(pa.int64(), (2, 3))

    first = ArrowTensorArray.from_numpy(np.ones((2, 2, 3), dtype=np.int64))
    second = ArrowTensorArray.from_numpy(np.zeros((3, 2, 3), dtype=np.int64))

    assert first.type == second.type
    # Assert commutation
    assert tensor_type == first.type
    assert first.type == tensor_type

    # Test concatenation works appropriately
    concatenated = pa.concat_arrays([first, second])
    assert len(concatenated) == 5
    assert concatenated.type == tensor_type

    expected = np.vstack([first.to_numpy_ndarray(), second.to_numpy_ndarray()])
    np.testing.assert_array_equal(concatenated.to_numpy_ndarray(), expected)


def test_arrow_variable_shaped_tensor_type_eq_with_concat():
    """Test that ArrowVariableShapedTensorType __eq__ method works correctly
    when concatenating Arrow arrays with variable shaped tensors."""
    from ray.data.extensions.tensor_extension import (
        ArrowVariableShapedTensorArray,
    )

    #
    # Case 1: Tensors are variable-shaped but same ``ndim``
    #

    # Create arrays with variable-shaped tensors (but same ndim)
    first_tensors = [
        # (2, 2)
        np.array([[1, 2], [3, 4]]),
        # (2, 3)
        np.array([[5, 6, 7], [8, 9, 10]]),
    ]
    second_tensors = [
        # (1, 4)
        np.array([[11, 12, 13, 14]]),
        # (3, 1)
        np.array([[15], [16], [17]]),
    ]

    first_arr = ArrowVariableShapedTensorArray.from_numpy(first_tensors)
    second_arr = ArrowVariableShapedTensorArray.from_numpy(second_tensors)

    # Assert commutation
    assert first_arr.type == second_arr.type
    assert second_arr.type == first_arr.type
    # Assert hashing is correct
    assert hash(first_arr.type) == hash(second_arr.type)

    assert first_arr.type.ndim == 2
    assert second_arr.type.ndim == 2

    # Test concatenation works appropriately
    concatenated = pa.concat_arrays([first_arr, second_arr])
    assert len(concatenated) == 4
    assert concatenated.type == first_arr.type

    result_ndarray = concatenated.to_numpy()

    for i, expected_ndarray in enumerate(
        itertools.chain.from_iterable([first_tensors, second_tensors])
    ):
        assert result_ndarray[i].shape == expected_ndarray.shape

        np.testing.assert_array_equal(result_ndarray[i], expected_ndarray)

    #
    # Case 2: Tensors are variable-shaped, with diverging ``ndim``s
    #

    # Create arrays with variable-shaped tensors (but different ndim)
    first_tensors = [
        # (1, 2, 1)
        np.array([[[1], [2]], [[3], [4]]]),
        # (2, 3, 1)
        np.array([[[5], [6], [7]], [[8], [9], [10]]]),
    ]
    second_tensors = [
        # (1, 4)
        np.array([[11, 12, 13, 14]]),
        # (3, 1)
        np.array([[15], [16], [17]]),
    ]

    first_arr = ArrowVariableShapedTensorArray.from_numpy(first_tensors)
    second_arr = ArrowVariableShapedTensorArray.from_numpy(second_tensors)

    # Assert commutation
    assert first_arr.type == second_arr.type
    assert second_arr.type == first_arr.type
    # Assert hashing is correct
    assert hash(first_arr.type) == hash(second_arr.type)

    assert first_arr.type.ndim == 3
    assert second_arr.type.ndim == 2

    # Test concatenation works appropriately
    concatenated = pa.concat_arrays([first_arr, second_arr])

    assert len(concatenated) == 4
    assert concatenated.type == first_arr.type

    result_ndarray = concatenated.to_numpy()

    for i, expected_ndarray in enumerate(
        itertools.chain.from_iterable([first_tensors, second_tensors])
    ):
        assert result_ndarray[i].shape == expected_ndarray.shape

        np.testing.assert_array_equal(result_ndarray[i], expected_ndarray)


def test_reverse_order():
    """Test views in reverse order."""
    base = np.arange(100, dtype=np.float64)

    raveled = np.empty(3, dtype=np.object_)
    raveled[0] = base[50:60].ravel()
    raveled[1] = base[30:50].ravel()
    raveled[2] = base[0:30].ravel()

    # Reverse order views should NOT be contiguous
    assert not _are_contiguous_1d_views(raveled)


def test_concat_ndarrays_zero_copy():
    """Test that _concat_ndarrays performs zero-copy concatenation when possible."""
    # Case 1: Create a base array and contiguous views
    base = np.arange(100, dtype=np.int64)

    arrs = [base[0:20], base[20:50], base[50:100]]

    result = _concat_ndarrays(arrs)

    np.testing.assert_array_equal(result, base)
    # Verify it's a zero-copy view (shares memory with base)
    assert np.shares_memory(result, base)

    # Case 2: Verify empty views are skipped
    arrs = [base[0:10], base[10:10], base[10:20]]  # Empty array

    result = _concat_ndarrays(arrs)
    expected = np.concatenate([base[0:10], base[10:20]])

    np.testing.assert_array_equal(result, expected)
    # Verify it's a zero-copy view (shares memory with base)
    assert np.shares_memory(result, base)

    # Case 3: Singleton ndarray is returned as is
    result = _concat_ndarrays([base])

    # Should return the same array or equivalent
    assert result is base


def test_concat_ndarrays_non_contiguous_fallback():
    """Test that _concat_ndarrays falls back to np.concatenate when arrays aren't contiguous."""

    # Case 1: Non-contiguous arrays
    arr1 = np.arange(10, dtype=np.float32)
    _ = np.arange(1000)  # Create gap to prevent contiguity
    arr2 = np.arange(10, 20, dtype=np.float32)
    _ = np.arange(1000)  # Create gap to prevent contiguity
    arr3 = np.arange(20, 30, dtype=np.float32)

    arrs = [arr1, arr2, arr3]

    result = _concat_ndarrays(arrs)

    expected = np.concatenate(arrs)
    np.testing.assert_array_equal(result, expected)

    assert all(not np.shares_memory(result, a) for a in arrs)

    # Case 2: Non-contiguous arrays (take 2)
    base = np.arange(100, dtype=np.float64)

    arrs = [base[0:10], base[20:30], base[30:40]]  # Gap from 10-20

    result = _concat_ndarrays(arrs)
    expected = np.concatenate(arrs)

    np.testing.assert_array_equal(result, expected)
    # Should have created a copy since there's a gap
    assert not np.shares_memory(result, base)


def test_concat_ndarrays_diff_dtypes_fallback():
    """Different dtypes"""

    base_int16 = np.arange(50, dtype=np.int16)
    base_int32 = np.arange(50, dtype=np.int32)

    # Different dtypes should use fallback
    arrs = [base_int16, base_int32]

    # This should use np.concatenate with type promotion
    result = _concat_ndarrays(arrs)
    expected = np.concatenate(arrs)

    np.testing.assert_array_equal(result, expected)
    assert result.dtype == expected.dtype


def test_are_contiguous_1d_views_non_raveled():
    """Test that _are_contiguous_1d_views rejects non-1D arrays."""
    base = np.arange(100, dtype=np.int64).reshape(10, 10)

    arrs = [
        base[0:2].ravel(),  # 1D view
        base[2:4],  # 2D array
    ]

    # Should reject because second array is not 1D
    assert not _are_contiguous_1d_views(arrs)


def test_are_contiguous_1d_views_non_c_contiguous():
    """Test _are_contiguous_1d_views with non-C-contiguous arrays."""
    base = np.arange(100, dtype=np.int64).reshape(10, 10)

    # Column slices are not C-contiguous
    arrs = [base[:, 0], base[:, 1]]

    assert not _are_contiguous_1d_views(arrs)


def test_are_contiguous_1d_views_different_bases():
    """Test _are_contiguous_1d_views with views from different base arrays."""
    base1 = np.arange(50, dtype=np.int64)
    _ = np.arange(1000, dtype=np.int64)  # Create gap to prevent contiguity
    base2 = np.arange(50, 100, dtype=np.int64)

    arrs = [base1, base2]

    # Different base arrays
    assert not _are_contiguous_1d_views(arrs)


def test_are_contiguous_1d_views_overlapping():
    """Test _are_contiguous_1d_views with overlapping views."""
    base = np.arange(100, dtype=np.float64)

    arrs = [base[0:20], base[10:30]]  # Overlaps with first

    # Overlapping views are not contiguous
    assert not _are_contiguous_1d_views(arrs)


def test_concat_ndarrays_complex_views():
    """Test _concat_ndarrays with complex view scenarios."""
    # Create a 2D array and take contiguous row views
    base_2d = np.arange(100, dtype=np.int64).reshape(10, 10)
    base = base_2d.ravel()  # Get 1D view

    # Take contiguous slices of the 1D view
    arrs = [base[0:30], base[30:60], base[60:100]]

    result = _concat_ndarrays(arrs)
    np.testing.assert_array_equal(result, base)
    assert np.shares_memory(
        result, base_2d
    )  # Should share memory with original 2D array


def test_concat_ndarrays_strided_views():
    """Test _concat_ndarrays with strided (non-contiguous) views."""
    base = np.arange(100, dtype=np.float64)

    # Every other element - these are strided views
    arrs = [base[::2], base[1::2]]  # Even indices  # Odd indices

    # Strided views are not C-contiguous
    result = _concat_ndarrays(arrs)
    expected = np.concatenate(arrs)

    np.testing.assert_array_equal(result, expected)
    # Should have created a copy
    assert not np.shares_memory(result, base)


def test_arrow_extension_serialize_deserialize_cache():
    """Test caching behavior of ArrowExtensionSerializeDeserializeCache."""
    # Test 1: Serialization cache is instance-level
    # Create a fresh test instance
    tensor_type = ArrowTensorType(shape=(2, 3), dtype=pa.int64())

    # Clear the instance's serialization cache to ensure fresh test
    tensor_type._serialize_cache = None

    # Track calls to _arrow_ext_serialize_compute to verify caching
    with patch.object(
        tensor_type,
        "_arrow_ext_serialize_compute",
        wraps=tensor_type._arrow_ext_serialize_compute,
    ) as mock_serialize:
        # First serialization should call compute function
        serialized1 = tensor_type.__arrow_ext_serialize__()
        assert mock_serialize.call_count == 1
        assert serialized1 is not None
        assert isinstance(serialized1, bytes)

        # Second serialization should use cache (no additional call)
        serialized2 = tensor_type.__arrow_ext_serialize__()
        assert mock_serialize.call_count == 1  # Still 1, proving cache hit
        assert serialized1 == serialized2

    # Test 2: Deserialization cache is class-level (shared across instances)
    # Clear the lru_cache to ensure fresh test
    ArrowTensorType._arrow_ext_deserialize_cache.cache_clear()
    storage_type = pa.list_(pa.int64())

    # Track calls to _arrow_ext_deserialize_compute to verify caching
    with patch.object(
        ArrowTensorType,
        "_arrow_ext_deserialize_compute",
        wraps=ArrowTensorType._arrow_ext_deserialize_compute,
    ) as mock_deserialize:
        # First deserialization should call compute function
        deserialized1 = ArrowTensorType.__arrow_ext_deserialize__(
            storage_type, serialized1
        )
        assert mock_deserialize.call_count == 1
        assert deserialized1.shape == (2, 3)
        assert deserialized1.value_type == pa.int64()

        # Second deserialization with same key should use cache (no additional call)
        deserialized2 = ArrowTensorType.__arrow_ext_deserialize__(
            storage_type, serialized1
        )
        assert mock_deserialize.call_count == 1  # Still 1, proving cache hit
        assert deserialized1.shape == deserialized2.shape
        assert deserialized1.value_type == deserialized2.value_type
        assert deserialized1.extension_name == deserialized2.extension_name

    # Test 3: Different serialized data produces different cache entries
    tensor_type2 = ArrowTensorType(shape=(3, 4), dtype=pa.int32())
    tensor_type2._serialize_cache = None
    different_serialized = tensor_type2.__arrow_ext_serialize__()
    storage_type2 = pa.list_(pa.int32())

    deserialized3 = ArrowTensorType.__arrow_ext_deserialize__(
        storage_type2, different_serialized
    )
    # Should be different from previous deserialization
    assert deserialized3.shape == (3, 4)
    assert deserialized3.value_type == pa.int32()
    assert deserialized3.shape != deserialized1.shape

    # Test 4: Cache parameter generation works correctly
    param1 = ArrowTensorType._get_deserialize_parameter(storage_type, serialized1)
    param2 = ArrowTensorType._get_deserialize_parameter(storage_type, serialized1)
    assert param1 == param2  # Same inputs should produce same parameters

    param3 = ArrowTensorType._get_deserialize_parameter(
        storage_type2, different_serialized
    )
    assert param1 != param3  # Different inputs should produce different parameters

    # Test 5: Multiple instances have separate serialization caches
    tensor_type_a = ArrowTensorType(shape=(2, 3), dtype=pa.int64())
    tensor_type_b = ArrowTensorType(shape=(2, 3), dtype=pa.int64())

    # Clear caches
    tensor_type_a._serialize_cache = None
    tensor_type_b._serialize_cache = None

    # Track calls to verify separate caches
    with patch.object(
        tensor_type_a,
        "_arrow_ext_serialize_compute",
        wraps=tensor_type_a._arrow_ext_serialize_compute,
    ) as mock_a, patch.object(
        tensor_type_b,
        "_arrow_ext_serialize_compute",
        wraps=tensor_type_b._arrow_ext_serialize_compute,
    ) as mock_b:
        # Serialize both instances
        serialized_a = tensor_type_a.__arrow_ext_serialize__()
        serialized_b = tensor_type_b.__arrow_ext_serialize__()

        # Each should have been called once (separate caches)
        assert mock_a.call_count == 1
        assert mock_b.call_count == 1
        # Both should produce the same serialized data (same shape and dtype)
        assert serialized_a == serialized_b

        # Second calls should use respective caches (no additional calls)
        assert tensor_type_a.__arrow_ext_serialize__() == serialized_a
        assert tensor_type_b.__arrow_ext_serialize__() == serialized_b
        assert mock_a.call_count == 1  # Cache hit
        assert mock_b.call_count == 1  # Cache hit

    # Test 6: Deserialization cache is shared (class-level)
    # The cache is class-level, so all instances share it
    # Note: deserialized1 and deserialized2 were already created in Test 2,
    # so the cache should already have this entry. Let's verify it's reused.
    with patch.object(
        ArrowTensorType,
        "_arrow_ext_deserialize_compute",
        wraps=ArrowTensorType._arrow_ext_deserialize_compute,
    ) as mock_deserialize_shared:
        # These should use the cache from Test 2 (no new compute calls)
        deserialized_a = ArrowTensorType.__arrow_ext_deserialize__(
            storage_type, serialized1
        )
        deserialized_b = ArrowTensorType.__arrow_ext_deserialize__(
            storage_type, serialized1
        )
        # Should not call compute again (cache hit from Test 2)
        assert mock_deserialize_shared.call_count == 0
        # Both should be equal (cache hit)
        assert deserialized_a.shape == deserialized_b.shape
        assert deserialized_a.value_type == deserialized_b.value_type
        assert deserialized_a.extension_name == deserialized_b.extension_name


def test_arrow_extension_deserialize_cache_per_class():
    """Test that different classes have separate deserialization caches."""
    # Create instances of different classes with the same shape and dtype
    tensor_type_v1 = ArrowTensorType(shape=(2, 3), dtype=pa.int64())
    tensor_type_v2 = ArrowTensorTypeV2(shape=(2, 3), dtype=pa.int64())

    # Serialize both (they should produce the same serialized data since shape is the same)
    serialized_v1 = tensor_type_v1.__arrow_ext_serialize__()
    serialized_v2 = tensor_type_v2.__arrow_ext_serialize__()
    # They should have the same serialized representation (same shape)
    assert serialized_v1 == serialized_v2

    # Clear both caches to ensure fresh test
    ArrowTensorType._arrow_ext_deserialize_cache.cache_clear()
    ArrowTensorTypeV2._arrow_ext_deserialize_cache.cache_clear()

    # Get storage types for each class
    storage_type_v1 = pa.list_(pa.int64())  # ArrowTensorType uses list_
    storage_type_v2 = pa.large_list(pa.int64())  # ArrowTensorTypeV2 uses large_list

    # Track calls to verify each class has its own cache
    with patch.object(
        ArrowTensorType,
        "_arrow_ext_deserialize_compute",
        wraps=ArrowTensorType._arrow_ext_deserialize_compute,
    ) as mock_v1, patch.object(
        ArrowTensorTypeV2,
        "_arrow_ext_deserialize_compute",
        wraps=ArrowTensorTypeV2._arrow_ext_deserialize_compute,
    ) as mock_v2:
        # Deserialize using ArrowTensorType
        deserialized_v1_1 = ArrowTensorType.__arrow_ext_deserialize__(
            storage_type_v1, serialized_v1
        )
        assert mock_v1.call_count == 1
        assert mock_v2.call_count == 0  # V2 cache not affected

        # Deserialize using ArrowTensorTypeV2 with compatible parameters
        # Note: We use the same serialized data but different storage type
        deserialized_v2_1 = ArrowTensorTypeV2.__arrow_ext_deserialize__(
            storage_type_v2, serialized_v2
        )
        assert mock_v1.call_count == 1  # V1 cache not affected
        assert mock_v2.call_count == 1

        # Verify they are different instances (different classes)
        assert type(deserialized_v1_1) is not type(deserialized_v2_1)
        assert isinstance(deserialized_v1_1, ArrowTensorType)
        assert isinstance(deserialized_v2_1, ArrowTensorTypeV2)
        assert not isinstance(deserialized_v1_1, ArrowTensorTypeV2)
        assert not isinstance(deserialized_v2_1, ArrowTensorType)

        # Verify they have the same shape and dtype (same logical content)
        assert deserialized_v1_1.shape == deserialized_v2_1.shape
        assert deserialized_v1_1.value_type == deserialized_v2_1.value_type

        # But different extension names (different classes)
        assert deserialized_v1_1.extension_name != deserialized_v2_1.extension_name
        assert deserialized_v1_1.extension_name == "ray.data.arrow_tensor"
        assert deserialized_v2_1.extension_name == "ray.data.arrow_tensor_v2"

        # Verify each class uses its own cache (second calls should hit cache)
        deserialized_v1_2 = ArrowTensorType.__arrow_ext_deserialize__(
            storage_type_v1, serialized_v1
        )
        deserialized_v2_2 = ArrowTensorTypeV2.__arrow_ext_deserialize__(
            storage_type_v2, serialized_v2
        )

        # Both should use cache (no additional compute calls)
        assert mock_v1.call_count == 1  # Cache hit for V1
        assert mock_v2.call_count == 1  # Cache hit for V2

        # Verify cache returns same instances for same class
        assert deserialized_v1_1 is deserialized_v1_2  # Same instance from V1 cache
        assert deserialized_v2_1 is deserialized_v2_2  # Same instance from V2 cache

        # But instances from different classes are different
        assert deserialized_v1_1 is not deserialized_v2_1
        assert deserialized_v1_2 is not deserialized_v2_2


def test_arrow_extension_serialize_deserialize_cache_thread_safety():
    """Test that ArrowExtensionSerializeDeserializeCache is thread-safe."""
    tensor_type = ArrowTensorType(shape=(2, 3), dtype=pa.int64())
    storage_type = pa.list_(pa.int64())
    serialized = tensor_type.__arrow_ext_serialize__()

    results = []
    errors = []

    def deserialize_worker():
        try:
            result = ArrowTensorType.__arrow_ext_deserialize__(storage_type, serialized)
            results.append(result)
        except Exception as e:
            errors.append(e)

    # Create multiple threads that deserialize simultaneously
    threads = [threading.Thread(target=deserialize_worker) for _ in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    # Should have no errors
    assert len(errors) == 0, f"Errors occurred: {errors}"

    # All results should be equal (same deserialized type)
    assert len(results) == 10
    for result in results[1:]:
        assert result.shape == results[0].shape
        assert result.value_type == results[0].value_type


def _arrow_values_view(arr: pa.ExtensionArray) -> np.ndarray:
    """The primitive tensor payload buffer, viewed as raw bytes."""
    data_array = arr.storage
    if isinstance(arr, ArrowVariableShapedTensorArray):
        data_array = data_array.field("data")
    return np.frombuffer(data_array.buffers()[3], dtype=np.uint8)


def _to_pandas(arr: ArrowVariableShapedTensorArray) -> TensorArray:
    """Convert through the pandas extension protocol, as a pandas batch does."""
    return TensorDtype(
        None, arr.storage.field("data").type.value_type.to_pandas_dtype()
    ).__from_arrow__(arr)


def test_variable_shaped_uniform_rows_to_pandas_is_zero_copy():
    """Uniform rows reach pandas as a view, without copying the payload.

    A variable-shaped tensor column whose rows all happen to have the same shape
    holds its values contiguously, so the dense array pandas wants is already
    there. Building it used to stack the per-row views, copying everything.
    """
    data = np.arange(12, dtype=np.float32).reshape(3, 4)
    arr = ArrowVariableShapedTensorArray.from_numpy(data)

    tensor_array = _to_pandas(arr)

    np.testing.assert_array_equal(tensor_array.to_numpy(), data)
    assert np.shares_memory(tensor_array._tensor, _arrow_values_view(arr))


def test_variable_shaped_uniform_rows_sliced_to_pandas_is_zero_copy():
    """Slicing offsets the view rather than defeating it."""
    data = np.arange(20, dtype=np.float32).reshape(5, 4)
    arr = ArrowVariableShapedTensorArray.from_numpy(data)

    tensor_array = _to_pandas(arr.slice(1, 3))

    np.testing.assert_array_equal(tensor_array.to_numpy(), data[1:4])
    assert np.shares_memory(tensor_array._tensor, _arrow_values_view(arr))


def test_variable_shaped_ragged_rows_to_pandas_unchanged():
    """Genuinely ragged rows cannot share one view, and still convert correctly."""
    rows = [np.arange(3, dtype=np.float32), np.arange(5, dtype=np.float32)]
    arr = ArrowVariableShapedTensorArray.from_numpy(rows)

    tensor_array = _to_pandas(arr)

    assert len(tensor_array) == 2
    for actual, expected in zip(tensor_array.to_numpy(), rows):
        np.testing.assert_array_equal(actual, expected)


def test_variable_shaped_to_numpy_still_returns_one_ndarray_per_row():
    """``to_numpy`` keeps returning per-row views, including for uniform rows.

    The dense fast path is opt-in through ``_to_dense_numpy_or_none`` rather
    than folded into ``to_numpy``. A one-row slice of a ragged column is
    trivially uniform, so folding it in would change what ``to_numpy`` returns
    for a ragged column depending on how it was sliced.
    """
    uniform = ArrowVariableShapedTensorArray.from_numpy(
        np.arange(12, dtype=np.float32).reshape(3, 4)
    )
    assert uniform.to_numpy().dtype == object

    ragged = ArrowVariableShapedTensorArray.from_numpy(
        [np.zeros((2, 2)), np.zeros((3, 3))]
    )
    assert ragged.to_numpy().dtype == object
    assert ragged.slice(0, 1).to_numpy().dtype == object


def test_variable_shaped_multidimensional_rows_to_pandas_is_zero_copy():
    """Uniform rows of more than one dimension share the view too."""
    data = np.arange(24, dtype=np.float32).reshape(4, 2, 3)
    arr = ArrowVariableShapedTensorArray.from_numpy(data)

    tensor_array = _to_pandas(arr)

    np.testing.assert_array_equal(tensor_array.to_numpy(), data)
    assert np.shares_memory(tensor_array._tensor, _arrow_values_view(arr))


def test_to_dense_numpy_or_none_declines_rows_differing_in_one_extent():
    """Rows of the same rank but different extents are still ragged."""
    arr = ArrowVariableShapedTensorArray.from_numpy(
        [np.zeros((2, 3)), np.zeros((2, 4))]
    )
    assert arr._to_dense_numpy_or_none() is None


def test_to_dense_numpy_or_none_declines_rows_of_equal_size_but_different_shape():
    """Rows can hold the same number of items and still not share a shape.

    ``(2, 3)`` and ``(3, 2)`` are six items either way, so the rows sit adjacent
    in the buffer at a fixed stride and every check but the shapes themselves
    passes. A view over them would report the second row's shape as the first's.
    """
    arr = ArrowVariableShapedTensorArray.from_numpy(
        [np.arange(6).reshape(2, 3), np.arange(6).reshape(3, 2)]
    )
    assert arr._to_dense_numpy_or_none() is None


def test_to_dense_numpy_or_none_declines_ragged_rows():
    """The fast path reports that it cannot describe ragged rows."""
    ragged = ArrowVariableShapedTensorArray.from_numpy(
        [np.zeros((2, 2)), np.zeros((3, 3))]
    )
    assert ragged._to_dense_numpy_or_none() is None

    uniform = ArrowVariableShapedTensorArray.from_numpy(
        np.arange(12, dtype=np.float32).reshape(3, 4)
    )
    dense = uniform._to_dense_numpy_or_none()
    assert dense is not None
    assert dense.shape == (3, 4)
    assert dense.dtype == np.float32


def test_variable_shaped_columns_with_nothing_to_view_still_convert():
    """A column with no rows, or rows of no items, has no payload to share.

    Both decline: an empty column is not worth a second path, and a zero-size
    row leaves nothing for a view to point at. Converting them has to keep
    working either way, since an empty block and a zero-width tensor are both
    ordinary. See https://github.com/ray-project/ray/issues/64766.
    """
    empty = ArrowVariableShapedTensorArray.from_numpy(
        np.arange(20, dtype=np.float32).reshape(5, 4)
    ).slice(0, 0)
    assert empty._to_dense_numpy_or_none() is None
    assert len(_to_pandas(empty)) == 0

    for shape in [(3, 0), (3, 2, 0)]:
        zero_sized = ArrowVariableShapedTensorArray.from_numpy(
            np.zeros(shape, dtype=np.float32)
        )
        assert zero_sized._to_dense_numpy_or_none() is None
        assert _to_pandas(zero_sized).to_numpy().shape == shape


def _with_null_row(
    arr: ArrowVariableShapedTensorArray, level: str
) -> ArrowVariableShapedTensorArray:
    """``arr`` with row 1 marked null at ``level``.

    ``from_numpy`` never makes a null row, and ``take`` with a null index marks
    one at all three levels at once, which hides what each is doing. The storage
    is ``struct<data: large_list, shape: list>``, and validity on the struct is
    independent of validity on either child.
    """
    mask = pa.array([False, True, False])
    data, shape = arr.storage.field("data"), arr.storage.field("shape")
    struct_mask = None
    if level == "struct":
        struct_mask = mask
    elif level == "data":
        data = pa.LargeListArray.from_arrays(data.offsets, data.values, mask=mask)
    elif level == "shape":
        shape = pa.ListArray.from_arrays(shape.offsets, shape.values, mask=mask)
    else:
        raise ValueError(level)

    storage = pa.StructArray.from_arrays(
        [data, shape], names=["data", "shape"], mask=struct_mask
    )
    return pa.ExtensionArray.from_storage(arr.type, storage)


@pytest.mark.parametrize("level", ["struct", "data", "shape"])
def test_to_dense_numpy_or_none_declines_null_rows(level):
    """A null row has no shape, so no single view can describe the column.

    Each level has to be checked on its own. A null marked only on the struct,
    or only on the ``data`` child, leaves uniform shapes and adjacent offsets
    behind it, so every other check passes and the view that comes back presents
    the null row's untouched buffer contents as data.
    """
    arr = ArrowVariableShapedTensorArray.from_numpy(
        np.arange(12, dtype=np.float32).reshape(3, 4)
    )
    assert arr._to_dense_numpy_or_none() is not None

    assert _with_null_row(arr, level)._to_dense_numpy_or_none() is None


def test_variable_shaped_null_rows_to_pandas_unchanged():
    """Declining leaves a null-bearing column converting exactly as it did.

    Pandas has no null tensor to convert one into, so what the old path made of
    a null row is what this one has to keep making of it.
    """
    arr = ArrowVariableShapedTensorArray.from_numpy(
        np.arange(12, dtype=np.float32).reshape(3, 4)
    ).take(pa.array([0, None, 2], type=pa.int64()))
    assert arr.null_count > 0

    expected = arr.to_numpy(zero_copy_only=False)
    actual = _to_pandas(arr).to_numpy()

    assert len(actual) == len(expected)
    for actual_row, expected_row in zip(actual, expected):
        np.testing.assert_array_equal(actual_row, expected_row)


def _fixed_tensors():
    return ArrowTensorArray.from_numpy(np.arange(12, dtype=np.float32).reshape(2, 3, 2))


def _boolean_tensors():
    return ArrowTensorArray.from_numpy(
        np.array([[True, False, True], [False, False, True]])
    )


def _string_tensors():
    return ArrowTensorArray.from_numpy(np.array([["ab", "c"], ["d", "ef"]]))


def _variable_shaped_tensors():
    return ArrowVariableShapedTensorArray.from_numpy(
        create_ragged_ndarray([np.zeros((2, 2)), np.ones((3, 1))])
    )


def _rows(values):
    return [None if row is None else row.tolist() for row in values]


def _with_sliced_tensor_child(tensors):
    """Keep the rows but give their primitive child a nonzero buffer offset."""
    storage = tensors.storage
    variable_shaped = isinstance(tensors, ArrowVariableShapedTensorArray)
    data = storage.field("data") if variable_shaped else storage
    values = pa.concat_arrays([pa.repeat(data.values[0], 9), data.values]).slice(9)
    data = type(data).from_arrays(data.offsets, values, mask=data.is_null())
    assert data.values.offset == 9
    if variable_shaped:
        storage = pa.StructArray.from_arrays(
            [data, storage.field("shape")],
            names=["data", "shape"],
            mask=storage.is_null(),
        )
    else:
        storage = data
    return tensors.type.wrap_array(storage)


@pytest.fixture(
    params=[
        pytest.param((FixedShapeTensorFormat.V1, _fixed_tensors), id="v1_numeric"),
        pytest.param((FixedShapeTensorFormat.V2, _fixed_tensors), id="v2_numeric"),
        pytest.param((FixedShapeTensorFormat.V1, _boolean_tensors), id="v1_boolean"),
        pytest.param((FixedShapeTensorFormat.V2, _boolean_tensors), id="v2_boolean"),
        pytest.param((FixedShapeTensorFormat.V1, _string_tensors), id="v1_unicode"),
        pytest.param((FixedShapeTensorFormat.V2, _string_tensors), id="v2_unicode"),
    ]
)
def fixed_tensors_with_sliced_child(request, restore_data_context):
    tensor_format, make_tensors = request.param
    DataContext.get_current().arrow_fixed_shape_tensor_format = tensor_format
    tensors = make_tensors()
    tensors = pa.concat_arrays([tensors, tensors[:1]])
    expected = tensors.to_numpy()
    return _with_sliced_tensor_child(tensors), expected


def test_fixed_tensor_sliced_child_to_numpy_and_pandas(fixed_tensors_with_sliced_child):
    """List offsets and the child's buffer offset both locate each tensor."""
    tensors, expected = fixed_tensors_with_sliced_child
    dtype = TensorDtype(tensors.type.shape, expected.dtype)

    for start in [0, 1, len(tensors)]:
        sliced = tensors[start:]
        as_numpy = sliced.to_numpy()
        as_pandas = dtype.__from_arrow__(sliced).to_numpy()
        np.testing.assert_array_equal(as_numpy, expected[start:])
        np.testing.assert_array_equal(as_pandas, expected[start:])
        if len(sliced) > 0 and expected.dtype != np.bool_:
            assert np.shares_memory(as_numpy, _arrow_values_view(tensors))
            assert np.shares_memory(as_pandas, _arrow_values_view(tensors))


def test_fixed_tensor_sliced_child_with_null_rows(fixed_tensors_with_sliced_child):
    """Null rows keep their place without changing where valid rows begin."""
    tensors, expected = fixed_tensors_with_sliced_child
    storage = tensors.storage
    with_null = tensors.type.wrap_array(
        type(storage).from_arrays(
            storage.offsets, storage.values, mask=pa.array([False, True, False])
        )
    )
    expected_rows = _rows(expected)
    expected_rows[1] = None

    assert _rows(with_null.to_numpy(zero_copy_only=False)) == expected_rows
    assert _rows(with_null[1:].to_numpy(zero_copy_only=False)) == expected_rows[1:]
    assert _rows(with_null[len(with_null) :].to_numpy(zero_copy_only=False)) == []


def test_variable_tensor_sliced_child_ragged_and_null_rows():
    """Ragged views include child offsets before and after a missing row."""
    tensors = _variable_shaped_tensors()
    tensors = pa.concat_arrays([tensors, tensors[:1]])
    expected = _rows(tensors.to_numpy())
    tensors = _with_sliced_tensor_child(tensors)

    assert _rows(tensors.to_numpy()) == expected
    assert _rows(tensors[1:].to_numpy()) == expected[1:]
    assert _rows(tensors[len(tensors) :].to_numpy()) == []

    with_null = _with_null_row(tensors, "struct")
    expected[1] = None
    assert _rows(with_null.to_numpy(zero_copy_only=False)) == expected
    assert _rows(with_null[1:].to_numpy(zero_copy_only=False)) == expected[1:]
    assert _rows(with_null[len(with_null) :].to_numpy(zero_copy_only=False)) == []


def test_variable_tensor_sliced_child_dense_and_pandas():
    """Dense and pandas views use the sliced child's values without copying."""
    expected = np.arange(20, dtype=np.float32).reshape(5, 4)
    tensors = _with_sliced_tensor_child(
        ArrowVariableShapedTensorArray.from_numpy(expected)
    )
    sliced = tensors[1:]
    dense = sliced._to_dense_numpy_or_none()
    np.testing.assert_array_equal(dense, expected[1:])
    assert np.shares_memory(dense, _arrow_values_view(tensors))

    for tensor_array in [
        _to_pandas(sliced),
        _to_pandas_chunked([tensors[:0], sliced, tensors[len(tensors) :]]),
    ]:
        actual = tensor_array.to_numpy()
        np.testing.assert_array_equal(actual, expected[1:])
        assert np.shares_memory(actual, _arrow_values_view(tensors))

    np.testing.assert_array_equal(
        _to_pandas_chunked([tensors[:2], tensors[2:]]).to_numpy(), expected
    )


def test_variable_tensor_sliced_child_zero_dim_boolean():
    """A scalar Boolean row still counts one bit when its shape is empty."""
    tensors = ArrowVariableShapedTensorType(pa.bool_(), 0).wrap_array(
        pa.StructArray.from_arrays(
            [
                pa.array([[True], [False], [True]], pa.large_list(pa.bool_())),
                pa.array([[], [], []], pa.list_(pa.int64())),
            ],
            names=["data", "shape"],
        )
    )
    tensors = _with_sliced_tensor_child(tensors)

    assert _rows(tensors.to_numpy()) == [True, False, True]
    assert _rows(tensors[1:].to_numpy()) == [False, True]
    np.testing.assert_array_equal(_to_pandas(tensors[1:]).to_numpy(), [False, True])


@pytest.mark.parametrize(
    "make_tensors",
    [_fixed_tensors, _boolean_tensors, _string_tensors, _variable_shaped_tensors],
)
def test_tensor_array_to_numpy_with_null_rows(make_tensors):
    """A tensor array that holds a null row converts to one ndarray per row with
    None for the null row, for a sliced array too, since a dense array has no
    slot for a missing row."""
    tensors = make_tensors()
    expected = _rows(tensors.to_numpy(zero_copy_only=False))
    with_null = pa.concat_arrays([tensors, pa.nulls(1, type=tensors.type), tensors])

    as_numpy = with_null.to_numpy(zero_copy_only=False)
    sliced = with_null[1:4].to_numpy(zero_copy_only=False)

    assert as_numpy.dtype == object
    assert _rows(as_numpy) == expected + [None] + expected
    assert _rows(sliced) == [expected[1], None, expected[0]]
    assert _rows(with_null.to_pylist()) == expected + [None] + expected


@pytest.mark.parametrize(
    "values, expected",
    [
        ([None, np.ones(2), np.ones(2)], True),
        ([None, None, np.ones(2)], True),
        (create_ragged_ndarray([None, np.ones(2)]), True),
        ([None, 1, 2], False),
        ([None, [1.0, 2.0]], False),
        ([None, None], False),
    ],
)
def test_should_convert_to_tensor_skips_leading_nulls(values, expected):
    """A None at the front of a column is a null row, not the column's type.
    The decision to make a tensor column looks at the first value that is
    not None, so a column of ndarrays with a leading None is still a tensor
    column, and a column with no ndarray is not."""
    assert _should_convert_to_tensor(values, "x") is expected


def test_should_convert_to_tensor_accepts_array_like_without_iteration():
    """An ndarray-like column that supports ``__array__`` and ``__len__`` but
    not iteration, such as some tensor wrappers, is a tensor column. The check
    must decide on the collection itself before it looks at any element."""

    class ArrayLike:
        def __len__(self):
            return 2

        def __array__(self, dtype=None, copy=None):
            return np.ones((2, 2))

    assert _should_convert_to_tensor(ArrayLike(), "x") is True


def test_variable_shaped_check_skips_null_rows():
    """Null rows have no shape, so they neither make a column variable-shaped
    nor hide that its tensors differ in shape."""
    fixed = create_ragged_ndarray([None, np.ones((2, 2)), None, np.ones((2, 2))])
    ragged = create_ragged_ndarray([None, np.ones((2, 2)), np.ones((3, 2))])

    assert not _is_ndarray_variable_shaped_tensor(fixed)
    assert _is_ndarray_variable_shaped_tensor(ragged)


def test_unify_tensor_arrays_with_only_null_rows(tensor_format_context):
    """A slice of a tensor column that holds only null rows, as the batcher can
    cut one, unifies with a column of another shape. It becomes null rows of
    the variable-shaped type instead of failing to rebuild a tensor from
    nothing."""
    with_null = ArrowTensorArray.from_numpy([None, np.ones((2, 2)), None])
    only_nulls = with_null[0:1]
    other_shape = ArrowTensorArray.from_numpy(np.ones((1, 3, 2)))

    unified = unify_tensor_arrays([only_nulls, other_shape])

    assert all(isinstance(a.type, ArrowVariableShapedTensorType) for a in unified)
    assert unified[0].null_count == len(unified[0]) == 1
    assert _rows(unified[1].to_numpy()) == [[[1, 1], [1, 1], [1, 1]]]


def test_tensor_dtype_from_arrow_keeps_shape_with_null_rows(tensor_format_context):
    """A tensor column with a null row converts to a pandas TensorArray whose
    rows keep the tensor shape, with None for the null row. pyarrow's native
    fixed-shape storage reads back flat, so each row is reshaped."""
    tensor = np.ones((2, 2), np.float32)
    arrow_array = ArrowTensorArray.from_numpy([None, tensor, tensor])
    dtype = TensorDtype((2, 2), np.dtype(np.float32))

    single = dtype.__from_arrow__(arrow_array).to_numpy()
    chunked = dtype.__from_arrow__(
        pa.chunked_array([arrow_array, arrow_array[1:]])
    ).to_numpy()

    def shapes(rows):
        return [None if r is None else r.shape for r in rows]

    assert shapes(single) == [None, (2, 2), (2, 2)]
    assert shapes(chunked) == [None, (2, 2), (2, 2), (2, 2), (2, 2)]


@pytest.mark.parametrize(
    "make_tensors", [_fixed_tensors, _boolean_tensors, _string_tensors]
)
def test_tensor_array_to_numpy_slice_after_null_row(make_tensors):
    """A null-free slice taken after a null row reads its own rows, not its
    neighbours'. The null row holds no values, so the slice's first offset is
    not a multiple of the tensor size, and the dense path has to start from
    it rather than from the slice position."""
    tensors = make_tensors()
    expected = _rows(tensors.to_numpy(zero_copy_only=False))
    with_null = pa.concat_arrays([tensors, pa.nulls(1, type=tensors.type), tensors])

    after_null = with_null[3:5]

    assert after_null.null_count == 0
    assert _rows(after_null.to_numpy(zero_copy_only=False)) == expected
    assert _rows(with_null[4:5].to_numpy(zero_copy_only=False)) == expected[1:]


@pytest.mark.parametrize(
    "tensor_format", [FixedShapeTensorFormat.V1, FixedShapeTensorFormat.V2]
)
def test_unify_tensor_arrays_with_all_null_chunk(restore_data_context, tensor_format):
    """A chunk of only null rows, typed as a fixed-shape tensor, unifies with
    a chunk of another shape into a ragged column. The null rows stay null."""
    DataContext.get_current().arrow_fixed_shape_tensor_format = tensor_format
    small = ArrowTensorArray.from_numpy(np.ones((1, 2, 2), np.float32))
    big = ArrowTensorArray.from_numpy(np.ones((1, 3, 2), np.float32))
    all_null = pa.nulls(2, type=small.type)

    unified = unify_tensor_arrays([all_null, big])
    column = pa.chunked_array(unified)

    assert isinstance(column.type, ArrowVariableShapedTensorType)
    assert column.to_pylist()[:2] == [None, None]
    np.testing.assert_array_equal(column.to_pylist()[2], np.ones((3, 2), np.float32))


def test_native_tensor_array_to_numpy_with_null_rows():
    """A pyarrow native fixed-shape tensor array with a null row converts to
    one ndarray per row with None for the null row, instead of the zeros that
    pyarrow reads from the null row's storage. Without a null row it stays one
    dense array."""
    tensor_type = pa.fixed_shape_tensor(pa.int64(), (2,))
    tensors = pa.array([[1, 1], [2, 2], [3, 3]], type=tensor_type)
    with_null = tensors.take(pa.array([0, None, 2]))

    dense = native_tensor_array_to_numpy(tensors)
    with_none = native_tensor_array_to_numpy(with_null)

    assert dense.shape == (3, 2) and dense.dtype == np.int64
    assert _rows(with_none) == [[1, 1], None, [3, 3]]
    assert _rows(native_tensor_array_to_numpy(with_null[1:])) == [None, [3, 3]]
    assert _rows(native_tensor_array_to_numpy(pa.nulls(2, tensor_type))) == [
        None,
        None,
    ]


def test_variable_shaped_tensor_array_to_numpy_with_null_children():
    """A variable-shaped row whose data or shape child is null, rather than the
    struct slot, reads back as None too, instead of as a neighbour's bytes."""
    tensor_type = ArrowVariableShapedTensorType(pa.float64(), 2)
    storage = pa.array(
        [
            {"data": [1.0, 2.0], "shape": [1, 2]},
            None,
            {"data": None, "shape": [1, 1]},
            {"data": [3.0], "shape": None},
            {"data": [4.0], "shape": [1, 1]},
        ],
        type=tensor_type.storage_type,
    )

    rows = tensor_type.wrap_array(storage).to_numpy(zero_copy_only=False)

    assert _rows(rows) == [[[1.0, 2.0]], None, None, None, [[4.0]]]


@pytest.mark.parametrize("as_list", [False, True])
def test_tensor_array_from_numpy_with_none_rows(as_list):
    """Tensors with None among them become a tensor array with null rows, for
    uniform and for ragged shapes, and read back unchanged."""
    square = np.zeros((2, 2), np.float32)
    big = np.ones((3, 3), np.float32)
    uniform = [None, square, square]
    ragged = [square, None, big]

    for rows, expected_type in [
        (uniform, ArrowTensorArray),
        (ragged, ArrowVariableShapedTensorArray),
    ]:
        values = rows if as_list else create_ragged_ndarray(rows)

        tensors = ArrowTensorArray.from_numpy(values)

        assert isinstance(tensors, expected_type)
        assert tensors.null_count == 1
        assert _rows(tensors.to_numpy(zero_copy_only=False)) == _rows(rows)

    # Without a tensor there is no type to build the column from.
    with pytest.raises(ArrowConversionError):
        ArrowTensorArray.from_numpy(create_ragged_ndarray([None, None]))


@pytest.mark.parametrize("other_shape", [(2, 2), (3, 3)])
def test_unify_tensor_arrays_null_chunk_becomes_null_rows(other_shape):
    """A null-typed chunk among tensor chunks becomes null rows of the unified
    tensor type, in place, whether the tensor chunks share a shape or not."""
    tensors = ArrowTensorArray.from_numpy(np.zeros((2, 2, 2), np.int32))
    other = ArrowTensorArray.from_numpy(np.ones((1,) + other_shape, np.int32))
    nulls = pa.nulls(3)

    unified = unify_tensor_arrays([tensors, nulls, other])

    assert [chunk.type for chunk in unified] == [unified[0].type] * 3
    assert [chunk.null_count for chunk in unified] == [0, 3, 0]
    assert [len(chunk) for chunk in unified] == [2, 3, 1]
    assert unified[0].type == unify_tensor_arrays([tensors, other])[0].type


def test_unify_tensor_arrays_keeps_null_rows_through_shape_promotion():
    """A fixed-shape chunk that already holds a null row keeps that row null
    when a differently shaped chunk promotes it to the variable-shaped type,
    for a sliced chunk too, instead of reading a neighbour's tensor."""
    ones = np.ones((2, 2), np.float32)
    sevens = np.full((2, 2), 7, np.float32)
    with_null = ArrowTensorArray.from_numpy(create_ragged_ndarray([ones, None, sevens]))
    other = ArrowTensorArray.from_numpy(np.zeros((1, 3, 3), np.float32))

    promoted = unify_tensor_arrays([with_null, other])[0]
    promoted_slice = unify_tensor_arrays([with_null[1:], other])[0]

    assert isinstance(promoted.type, ArrowVariableShapedTensorType)
    assert promoted.null_count == 1
    assert _rows(promoted.to_numpy(zero_copy_only=False)) == _rows([ones, None, sevens])
    assert _rows(promoted_slice.to_numpy(zero_copy_only=False)) == _rows([None, sevens])


def test_tensor_column_with_null_rows_to_pandas_and_back():
    """A chunked tensor column with null rows converts to pandas with those rows
    missing, and converts back to a tensor column with the same null rows."""
    tensors = ArrowTensorArray.from_numpy(np.zeros((2, 2), np.float32))
    column = pa.chunked_array([tensors, pa.nulls(1, type=tensors.type), tensors])
    table = pa.table({"x": column})

    df = table.to_pandas()
    back = pa.table({"x": pa.array(df["x"])})

    assert list(df["x"].isna()) == [False, False, True, False, False]
    assert np.asarray(df["x"].iloc[0]).tolist() == [0.0, 0.0]
    assert back.schema.field("x").type == tensors.type
    assert back["x"].null_count == 1
    assert _rows(back["x"].to_pylist()) == _rows(column.to_pylist())


def _to_pandas_chunked(chunks) -> TensorArray:
    """Convert a multi-chunk column, as a batch spanning several blocks does."""
    column = pa.chunked_array(chunks)
    return column.type.to_pandas_dtype().__from_arrow__(column)


def test_variable_shaped_uniform_rows_multi_chunk_to_pandas_skips_per_row(
    monkeypatch,
):
    """Uniform rows spread over several chunks are joined without per-row views.

    A batch that spans two blocks reaches pandas as a two-chunk column. Each
    chunk is dense on its own, so it is joined with one concatenation instead of
    going through ``to_numpy``, which returns one view per row for the result to
    be stacked from.
    """
    data = np.arange(24, dtype=np.float32).reshape(6, 4)
    arr = ArrowVariableShapedTensorArray.from_numpy(data)

    to_numpy_calls = []
    original_to_numpy = ArrowVariableShapedTensorArray.to_numpy

    def spy_to_numpy(self, *args, **kwargs):
        to_numpy_calls.append(len(self))
        return original_to_numpy(self, *args, **kwargs)

    monkeypatch.setattr(ArrowVariableShapedTensorArray, "to_numpy", spy_to_numpy)

    tensor_array = _to_pandas_chunked([arr.slice(0, 2), arr.slice(2)])

    assert to_numpy_calls == []
    assert tensor_array._tensor.dtype == np.float32
    np.testing.assert_array_equal(tensor_array.to_numpy(), data)


@pytest.mark.parametrize(
    "chunk_rows",
    [
        # #66122 noted that a dense chunk can't be concatenated with a ragged one.
        [np.ones((2, 4)), [np.ones(2), np.ones(5)]],
        [[np.ones(2), np.ones(5)], np.ones((2, 4))],
        # Each chunk is dense, but not with the same row shape.
        [np.ones((2, 4)), np.zeros((3, 5))],
    ],
    ids=["dense_then_ragged", "ragged_then_dense", "dense_different_shapes"],
)
def test_variable_shaped_mixed_chunks_to_pandas(chunk_rows):
    """Chunks that can't share one dense array fall back to one ndarray per row."""
    chunks = [ArrowVariableShapedTensorArray.from_numpy(rows) for rows in chunk_rows]
    expected = [row for rows in chunk_rows for row in rows]

    tensor_array = _to_pandas_chunked(chunks)

    assert tensor_array._tensor.dtype == object
    assert len(tensor_array) == len(expected)
    for actual_row, expected_row in zip(tensor_array.to_numpy(), expected):
        np.testing.assert_array_equal(actual_row, expected_row)


def test_variable_shaped_zero_dim_mixed_chunks_to_pandas():
    """0-d rows next to a null row still fall back to one ndarray per row.

    A dense chunk of 0-d rows is 1-d, like a chunk of per-row ndarrays, so the
    row shapes alone can't tell them apart.
    """
    # from_numpy can't build 0-d rows, so build the storage directly.
    zero_dim = pa.ExtensionArray.from_storage(
        ArrowVariableShapedTensorType(pa.float32(), 0),
        pa.StructArray.from_arrays(
            [
                pa.array([[1.0], [2.0], [3.0]], pa.large_list(pa.float32())),
                pa.array([[], [], []], pa.list_(pa.int64())),
            ],
            names=["data", "shape"],
        ),
    )
    with_null = _with_null_row(zero_dim, "struct")
    assert zero_dim._to_dense_numpy_or_none() is not None

    tensor_array = _to_pandas_chunked([zero_dim, with_null])

    expected = list(zero_dim.to_numpy()) + list(
        with_null.to_numpy(zero_copy_only=False)
    )
    actual = tensor_array.to_numpy()
    assert len(actual) == len(expected)
    for actual_row, expected_row in zip(actual, expected):
        np.testing.assert_array_equal(actual_row, expected_row)


def test_variable_shaped_multi_chunk_with_empty_chunks_to_pandas_is_zero_copy():
    """Empty chunks are skipped, so one remaining chunk is still a view."""
    data = np.arange(12, dtype=np.float32).reshape(3, 4)
    arr = ArrowVariableShapedTensorArray.from_numpy(data)

    tensor_array = _to_pandas_chunked([arr.slice(0, 0), arr, arr.slice(0, 0)])

    np.testing.assert_array_equal(tensor_array.to_numpy(), data)
    assert np.shares_memory(tensor_array._tensor, _arrow_values_view(arr))


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-x", __file__]))
