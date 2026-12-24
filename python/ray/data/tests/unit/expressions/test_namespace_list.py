"""Unit tests for list namespace expressions.

These tests verify expression construction and block-level evaluation without
requiring a Ray cluster.
"""

import pyarrow as pa
import pytest

from ray.data._internal.planner.plan_expression.expression_evaluator import eval_expr
from ray.data.expressions import PyArrowComputeUDFExpr, col


def _eval_list(arr, expr):
    table = pa.table({"items": arr})
    result = eval_expr(expr, table)
    if isinstance(result, pa.ChunkedArray):
        return result.combine_chunks()
    return result


class TestListNamespaceErrors:
    """Tests for proper error handling in list namespace."""

    def test_list_invalid_index_type(self):
        """Test list bracket notation rejects invalid types."""
        with pytest.raises(TypeError, match="List indices must be integers or slices"):
            col("items").list["invalid"]

    @pytest.mark.parametrize("step", [0, -1])
    def test_list_slice_non_positive_step_with_negative_bound(self, step):
        """Test negative slice rejects non-positive step values."""
        arr = pa.array([[1, 2, 3], [4, 5]])
        with pytest.raises(pa.ArrowInvalid, match="step"):
            _eval_list(arr, col("items").list.slice(-2, None, step))

    def test_list_get_negative_out_of_bounds_raises(self):
        """Test negative index past the start of a non-null list raises ArrowInvalid."""
        arr = pa.array([[1, 2, 3], [4, 5]])
        with pytest.raises(pa.ArrowInvalid, match="out of bounds"):
            _eval_list(arr, col("items").list.get(-3))

    def test_list_get_negative_empty_list_raises(self):
        """Test negative index on an empty list raises ArrowInvalid."""
        arr = pa.array([[1, 2], []])
        with pytest.raises(pa.ArrowInvalid, match="out of bounds"):
            _eval_list(arr, col("items").list.get(-1))


class TestListNamespaceNegativeIndexing:
    """Tests for negative indexing and slicing in list namespace."""

    def test_non_negative_preserves_pyarrow_compute_expr(self):
        """Non-negative get and slice keep PyArrowComputeUDFExpr."""
        assert isinstance(col("items").list.get(0), PyArrowComputeUDFExpr)
        assert isinstance(col("items").list[2], PyArrowComputeUDFExpr)
        assert isinstance(col("items").list[1:3], PyArrowComputeUDFExpr)
        assert isinstance(col("items").list.slice(0, 2, 1), PyArrowComputeUDFExpr)

    @pytest.mark.parametrize(
        "list_type",
        [
            pa.list_(pa.int64()),
            pa.large_list(pa.int64()),
            pa.list_view(pa.int64()),
            pa.large_list_view(pa.int64()),
        ],
    )
    @pytest.mark.parametrize("index", [-1, -2])
    def test_list_get_negative_variable_types(self, list_type, index):
        """Negative get works across variable-length list types with nulls."""
        rows = [[1, 2, 3], [4, 5], None, [6, 7, 8, 9]]
        arr = pa.array(rows, type=list_type)

        out_method = _eval_list(arr, col("items").list.get(index))
        out_bracket = _eval_list(arr, col("items").list[index])
        expected = [r[index] if r is not None else None for r in rows]

        assert out_method.to_pylist() == expected
        assert out_bracket.to_pylist() == expected
        assert out_method.type == pa.int64()

    def test_list_get_negative_fixed_size_list(self):
        """Negative get works on FixedSizeListArray including nulls and slicing."""
        arr = pa.FixedSizeListArray.from_arrays(
            pa.array([10, 20, 30, 40, 50, 60, 70, 80, 90], type=pa.int64()),
            3,
            mask=pa.array([False, True, False]),
        )
        assert _eval_list(arr, col("items").list.get(-1)).to_pylist() == [
            30,
            None,
            90,
        ]
        assert _eval_list(arr.slice(1), col("items").list[-2]).to_pylist() == [
            None,
            80,
        ]
        with pytest.raises(pa.ArrowInvalid, match="out of bounds"):
            _eval_list(arr, col("items").list.get(-4))

        all_null_fsl = pa.array([None, None], type=pa.list_(pa.int64(), 2))
        out_null = _eval_list(all_null_fsl, col("items").list.get(-5))
        assert out_null.to_pylist() == [None, None]
        assert out_null.type == pa.int64()

    def test_list_get_negative_masked_null_and_sliced_and_chunked(self):
        """Negative get handles null rows spanning child values, slices, and chunks."""
        masked = pa.ListArray.from_arrays(
            pa.array([0, 2, 5, 7], type=pa.int32()),
            pa.array([10, 20, 30, 40, 50, 60, 70], type=pa.int64()),
            mask=pa.array([True, False, False]),
        )
        assert _eval_list(masked, col("items").list.get(-1)).to_pylist() == [
            None,
            50,
            70,
        ]
        assert _eval_list(masked.slice(1), col("items").list[-2]).to_pylist() == [
            40,
            60,
        ]

        chunked = pa.chunked_array([masked.slice(0, 2), masked.slice(2, 1)])
        assert _eval_list(chunked, col("items").list[-1]).to_pylist() == [
            None,
            50,
            70,
        ]

    def test_list_get_negative_empty_and_all_null_arrays(self):
        """Negative get handles empty and all-null arrays without error."""
        empty = pa.array([], type=pa.list_(pa.int64()))
        out_empty = _eval_list(empty, col("items").list.get(-1))
        assert out_empty.to_pylist() == []
        assert out_empty.type == pa.int64()

        all_null = pa.array([None, None], type=pa.list_(pa.int64()))
        out_null = _eval_list(all_null, col("items").list.get(-1))
        assert out_null.to_pylist() == [None, None]
        assert out_null.type == pa.int64()

    @pytest.mark.parametrize(
        "list_type",
        [
            pa.list_(pa.int64()),
            pa.list_(pa.field("element", pa.int64())),
            pa.large_list(pa.int64()),
            pa.list_view(pa.int64()),
            pa.large_list_view(pa.int64()),
        ],
    )
    @pytest.mark.parametrize(
        "sl",
        [
            slice(-2, None),
            slice(None, -1),
            slice(-3, -1),
            slice(-5, -1, 2),
            slice(1, -1),
            slice(2, -2),
            slice(-1, -3),
            slice(-10, None),
            slice(None, -10),
        ],
    )
    def test_list_slice_negative_variable_types(self, list_type, sl):
        """Negative slice matches Python semantics and preserves exact list type."""
        rows = [[1, 2, 3, 4, 5], [10, 20], [99], [], None]
        arr = pa.array(rows, type=list_type)

        out = _eval_list(arr, col("items").list[sl])
        expected = [r[sl] if r is not None else None for r in rows]

        assert out.to_pylist() == expected
        assert out.type == list_type

    @pytest.mark.parametrize(
        "sl",
        [
            slice(-2, None),
            slice(None, -1),
            slice(-3, -1),
            slice(-3, None, 2),
            slice(-1, -3),
            slice(1, -1),
        ],
    )
    def test_list_slice_negative_fixed_size_list(self, sl):
        """Negative slice on FixedSizeListArray preserves fixed-size output type."""
        rows = [[1, 2, 3], None, [4, 5, 6]]
        arr = pa.array(rows, type=pa.list_(pa.int64(), 3))

        out = _eval_list(arr, col("items").list[sl])
        expected = [r[sl] if r is not None else None for r in rows]

        assert out.to_pylist() == expected
        assert pa.types.is_fixed_size_list(out.type)

    def test_list_slice_negative_masked_null_empty_and_sliced(self):
        """Negative slice handles masked null rows, sliced inputs, and empty arrays."""
        masked = pa.ListArray.from_arrays(
            pa.array([0, 2, 6, 7], type=pa.int32()),
            pa.array([10, 20, 30, 40, 50, 60, 70], type=pa.int64()),
            mask=pa.array([True, False, False]),
        )
        assert _eval_list(masked, col("items").list[-2:]).to_pylist() == [
            None,
            [50, 60],
            [70],
        ]
        assert _eval_list(masked.slice(1), col("items").list[:-1]).to_pylist() == [
            [30, 40, 50],
            [],
        ]

        empty = pa.array([], type=pa.large_list(pa.int64()))
        out_empty = _eval_list(empty, col("items").list[-2:])
        assert out_empty.to_pylist() == []
        assert out_empty.type == pa.large_list(pa.int64())

        all_null = pa.array([None, None], type=pa.list_(pa.int64()))
        out_null = _eval_list(all_null, col("items").list[:-1])
        assert out_null.to_pylist() == [None, None]
        assert out_null.type == pa.list_(pa.int64())


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
