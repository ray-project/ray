import sys

import numpy as np
import pyarrow as pa
import pytest
import torch

from ray.data._internal.tensor_extensions.arrow import ArrowTensorArray
from ray.data._internal.tensor_extensions.utils import create_ragged_ndarray
from ray.data.util.torch_utils import (
    arrow_batch_to_tensors,
    concat_tensors_to_device,
    convert_ndarray_to_torch_tensor,
    convert_table_to_torch_tensor,
    move_tensors_to_device,
)
from ray.util.debug import _test_some_code_for_memory_leaks

data_batch = pa.table({"A": [1, 2, 3], "B": [4, 5, 6]})


class TestConvertTableToTorch:
    def test_invalid_args(self):
        with pytest.raises(TypeError):
            convert_table_to_torch_tensor(
                data_batch, columns=["A", "B"], column_dtypes=[torch.float, torch.float]
            )

    def test_single_tensor(self):
        tensor = convert_table_to_torch_tensor(data_batch)
        assert tensor.size() == (data_batch.num_rows, data_batch.num_columns)
        expected = np.array([[1, 4], [2, 5], [3, 6]])
        assert np.array_equal(tensor.numpy(), expected)

    def test_single_tensor_dtype(self):
        tensor = convert_table_to_torch_tensor(data_batch, column_dtypes=torch.float)
        assert tensor.size() == (data_batch.num_rows, data_batch.num_columns)
        assert tensor.dtype == torch.float
        expected = np.array([[1, 4], [2, 5], [3, 6]])
        assert np.array_equal(tensor.numpy(), expected)

    def test_single_tensor_columns(self):
        tensor = convert_table_to_torch_tensor(data_batch, columns=["A"])
        assert tensor.size() == (data_batch.num_rows, 1)
        expected = data_batch.column("A").to_numpy().reshape(-1, 1)
        assert np.array_equal(tensor.numpy(), expected)

    def test_multi_input(self):
        tensors = convert_table_to_torch_tensor(data_batch, columns=[["A"], ["B"]])
        assert len(tensors) == 2

        for i, col_name in enumerate(data_batch.column_names):
            tensor = tensors[i]
            assert tensor.size() == (data_batch.num_rows, 1)
            expected = data_batch.column(col_name).to_numpy().reshape(-1, 1)
            assert np.array_equal(tensor.numpy(), expected)

    def test_multi_input_single_dtype(self):
        tensors = convert_table_to_torch_tensor(
            data_batch, columns=[["A"], ["B"]], column_dtypes=torch.float
        )
        assert len(tensors) == 2

        for i, col_name in enumerate(data_batch.column_names):
            tensor = tensors[i]
            assert tensor.dtype == torch.float
            assert tensor.size() == (data_batch.num_rows, 1)
            expected = data_batch.column(col_name).to_numpy().reshape(-1, 1)
            assert np.array_equal(tensor.numpy(), expected)

    def test_multi_input_multi_dtype(self):
        column_dtypes = [torch.long, torch.float]
        tensors = convert_table_to_torch_tensor(
            data_batch, columns=[["A"], ["B"]], column_dtypes=column_dtypes
        )
        assert len(tensors) == 2

        for i, col_name in enumerate(data_batch.column_names):
            tensor = tensors[i]
            assert tensor.dtype == column_dtypes[i]
            assert tensor.size() == (data_batch.num_rows, 1)
            expected = data_batch.column(col_name).to_numpy().reshape(-1, 1)
            assert np.array_equal(tensor.numpy(), expected)

    def test_tensor_column_no_memory_leak(self):
        # Test that converting a table containing an extension-typed tensor
        # column doesn't leak memory. Casting these tensors directly with
        # torch.as_tensor() currently leaks memory; see
        # https://github.com/ray-project/ray/issues/30629#issuecomment-1330954556
        from ray.data.extensions.tensor_extension import ArrowTensorArray

        def code():
            arr = np.ones((1000, 100, 100))
            table = pa.table({"a": ArrowTensorArray.from_numpy(arr)})
            convert_table_to_torch_tensor(
                table, columns=[["a"]], column_dtypes=[torch.int]
            )

        suspicious_stats = _test_some_code_for_memory_leaks(
            desc="Testing convert_table_to_torch_tensor for memory leaks.",
            init=None,
            code=code,
            repeats=10,
            # Ignore small increases (<100KB) from internal caches and
            # allocator artifacts. The real leak this guards against
            # (torch.as_tensor on extension arrays) leaks tens of MB.
            min_memory_increase=100_000,
        )
        assert not suspicious_stats


def test_convert_ndarray_with_none_rows_names_the_null_rows():
    """An object array that holds None cannot become a tensor, and the error says
    the rows are missing rather than ragged."""
    with_none = create_ragged_ndarray([np.zeros(2), None])
    ragged = create_ragged_ndarray([np.zeros(2), np.zeros(3)])

    with pytest.raises(RuntimeError, match="holds None"):
        convert_ndarray_to_torch_tensor(with_none)
    with pytest.raises(RuntimeError, match="ragged tensor"):
        convert_ndarray_to_torch_tensor(ragged)


def test_move_tensors_to_device():
    """Test that move_tensors_to_device moves and concatenates tensors correctly."""
    device = torch.device("cpu")

    # torch.Tensor
    batch = torch.ones(1)
    t = move_tensors_to_device(batch, device)
    assert torch.equal(t, torch.ones(1))

    # Tuple[torch.Tensor]
    batch = (torch.ones(1), torch.ones(1))
    t1, t2 = move_tensors_to_device(batch, device)
    assert torch.equal(t1, torch.ones(1))
    assert torch.equal(t2, torch.ones(1))

    # List[torch.Tensor]
    batch = [torch.ones(1), torch.ones(1)]
    t1, t2 = move_tensors_to_device(batch, device)
    assert torch.equal(t1, torch.ones(1))
    assert torch.equal(t2, torch.ones(1))

    # List/Tuple[List/Tuple[torch.Tensor]]
    batch = [(torch.ones(1), torch.ones(1)), [torch.ones(1)]]
    t1, t2 = move_tensors_to_device(batch, device)
    assert torch.equal(t1, torch.ones(2))
    assert torch.equal(t2, torch.ones(1))

    # Dict[str, torch.Tensor]
    batch = {"a": torch.ones(1), "b": torch.ones(1)}
    out = move_tensors_to_device(batch, device)
    assert torch.equal(out["a"], torch.ones(1))
    assert torch.equal(out["b"], torch.ones(1))

    # Dict[str, List/Tuple[torch.Tensor]]
    batch = {"a": [torch.ones(1)], "b": (torch.ones(1), torch.ones(1))}
    out = move_tensors_to_device(batch, device)
    assert torch.equal(out["a"], torch.ones(1))
    assert torch.equal(out["b"], torch.ones(2))


def test_move_tensors_to_device_no_concat():
    """With concat=False, nested sequences are moved tensor-by-tensor and the
    structure is preserved — independently shaped tensors are allowed."""
    device = torch.device("cpu")

    # Dict[str, List[torch.Tensor]] with ragged shapes (would raise with
    # concat=True). NOTE: mapping values must be homogeneous (all sequences);
    # wrap flat tensors in single-element lists.
    batch = {"masks": [torch.ones(2, 3), torch.ones(4, 5)], "flat": [torch.ones(1)]}
    out = move_tensors_to_device(batch, device, concat=False)
    assert isinstance(out["masks"], list)
    assert torch.equal(out["masks"][0], torch.ones(2, 3))
    assert torch.equal(out["masks"][1], torch.ones(4, 5))
    assert isinstance(out["flat"], list)
    assert torch.equal(out["flat"][0], torch.ones(1))

    # Nested sequences keep their container types.
    batch = [(torch.ones(1), torch.ones(2)), [torch.ones(3)]]
    out = move_tensors_to_device(batch, device, concat=False)
    assert isinstance(out[0], tuple) and isinstance(out[1], list)
    assert torch.equal(out[0][1], torch.ones(2))
    assert torch.equal(out[1][0], torch.ones(3))


def test_move_invalid_batch_type():
    """Test that move_tensors_to_device raises an error for invalid batch types."""
    device = torch.device("cpu")
    with pytest.raises(ValueError, match="Invalid input type"):
        move_tensors_to_device("invalid", device)

    with pytest.raises(ValueError, match="Invalid input type: list[int | list[int]]*"):
        move_tensors_to_device([1, 2, [3]], device)

    with pytest.raises(
        ValueError, match="Invalid input type: list[Tensor | list[Tensor]]*"
    ):
        move_tensors_to_device([torch.ones(1), [torch.ones(1)]], device)

    with pytest.raises(
        ValueError, match="Invalid input type: dict[str, Tensor | list[Tensor]]*"
    ):
        move_tensors_to_device({"a": torch.ones(1), "b": [torch.ones(1)]}, device)


def test_concat_tensors_to_device_no_copy():
    """Test concat_tensors_to_device when copy is not needed.

    This tests the optimization path where there is only one tensor
    and its device already matches the target device, so the tensor
    is returned directly without copying.
    """
    # Test case 1: Single tensor with device=None (no copy needed)
    tensor = torch.tensor([1.0, 2.0, 3.0])
    result = concat_tensors_to_device([tensor], device=None)
    # Should return the same tensor object, not a copy
    assert result is tensor
    assert torch.equal(result, tensor)

    # Test case 2: Single tensor on CPU with device="cpu" (no copy needed)
    tensor = torch.tensor([4.0, 5.0, 6.0], device="cpu")
    result = concat_tensors_to_device([tensor], device="cpu")
    # Should return the same tensor object, not a copy
    assert result is tensor
    assert torch.equal(result, tensor)

    # Test case 3: Single tensor on CPU with device=torch.device("cpu") (no copy needed)
    tensor = torch.tensor([7.0, 8.0, 9.0], device="cpu")
    result = concat_tensors_to_device([tensor], device=torch.device("cpu"))
    # Should return the same tensor object, not a copy
    assert result is tensor
    assert torch.equal(result, tensor)


def test_arrow_batch_to_tensors_combines_small_chunks():
    """Small chunks become one tensor. Large ones stay apart to avoid a copy."""
    state = np.arange(12, dtype=np.float32).reshape(4, 3)
    image = np.arange(4 * 2**19, dtype=np.uint8).reshape(4, 2**19)
    batch = pa.table(
        {
            "reward": pa.chunked_array([[0.0], [1.0], [2.0], [3.0]]),
            "state": pa.chunked_array(
                [ArrowTensorArray.from_numpy(state[i : i + 1]) for i in range(4)]
            ),
            "image": pa.chunked_array(
                [ArrowTensorArray.from_numpy(image[i : i + 1]) for i in range(4)]
            ),
        }
    )

    tensors = arrow_batch_to_tensors(batch, combine_chunks=False)

    assert {name: len(chunks) for name, chunks in tensors.items()} == {
        "reward": 1,
        "state": 1,
        "image": 4,
    }
    assert torch.equal(torch.cat(tensors["reward"]), torch.arange(4.0).double())
    assert torch.equal(torch.cat(tensors["state"]), torch.from_numpy(state))
    assert torch.equal(torch.cat(tensors["image"]), torch.from_numpy(image))


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
