import numpy as np
import pandas as pd
import pytest

import ray
from ray.data.preprocessors import PowerTransformer


def test_power_transformer():
    """Tests basic PowerTransformer functionality."""

    # yeo-johnson
    col_a = [-1, 0]
    col_b = [0, 1]
    in_df = pd.DataFrame.from_dict({"A": col_a, "B": col_b})
    ds = ray.data.from_pandas(in_df)

    # yeo-johnson power=0
    transformer = PowerTransformer(["A", "B"], power=0)
    transformed = transformer.transform(ds)
    out_df = transformed.to_pandas()

    processed_col_a = [-1.5, 0]
    processed_col_b = [0, np.log(2)]
    expected_df = pd.DataFrame.from_dict(
        {"A": processed_col_a, "B": processed_col_b}
    ).astype(out_df.dtypes.to_dict())

    pd.testing.assert_frame_equal(out_df, expected_df, check_like=True)

    # yeo-johnson power=2
    transformer = PowerTransformer(["A", "B"], power=2)
    transformed = transformer.transform(ds)
    out_df = transformed.to_pandas()
    processed_col_a = [-np.log(2), 0]
    processed_col_b = [0, 1.5]
    expected_df = pd.DataFrame.from_dict(
        {"A": processed_col_a, "B": processed_col_b}
    ).astype(out_df.dtypes.to_dict())

    pd.testing.assert_frame_equal(out_df, expected_df, check_like=True)

    # box-cox
    col_a = [1, 2]
    col_b = [3, 4]
    in_df = pd.DataFrame.from_dict({"A": col_a, "B": col_b})
    ds = ray.data.from_pandas(in_df)

    # box-cox power=0
    transformer = PowerTransformer(["A", "B"], power=0, method="box-cox")
    transformed = transformer.transform(ds)
    out_df = transformed.to_pandas()

    processed_col_a = [0, np.log(2)]
    processed_col_b = [np.log(3), np.log(4)]
    expected_df = pd.DataFrame.from_dict(
        {"A": processed_col_a, "B": processed_col_b}
    ).astype(out_df.dtypes.to_dict())

    pd.testing.assert_frame_equal(out_df, expected_df, check_like=True)

    # box-cox power=2
    transformer = PowerTransformer(["A", "B"], power=2, method="box-cox")
    transformed = transformer.transform(ds)
    out_df = transformed.to_pandas()
    processed_col_a = [0, 1.5]
    processed_col_b = [4, 7.5]
    expected_df = pd.DataFrame.from_dict(
        {"A": processed_col_a, "B": processed_col_b}
    ).astype(out_df.dtypes.to_dict())

    pd.testing.assert_frame_equal(out_df, expected_df, check_like=True)

    # Test append mode
    # First test that providing wrong number of output columns raises error
    with pytest.raises(
        ValueError, match="The length of columns and output_columns must match."
    ):
        PowerTransformer(columns=["A", "B"], power=2, output_columns=["A_transformed"])

    # Test append mode with correct output columns
    transformer = PowerTransformer(
        columns=["A", "B"],
        power=2,
        method="box-cox",
        output_columns=["A_transformed", "B_transformed"],
    )
    transformed = transformer.transform(ds)
    out_df = transformed.to_pandas()

    # Transformed columns should have the expected values
    processed_col_a = [0, 1.5]
    processed_col_b = [4, 7.5]

    expected_df = pd.DataFrame(
        {
            "A": col_a,
            "B": col_b,
            "A_transformed": processed_col_a,
            "B_transformed": processed_col_b,
        }
    ).astype(out_df.dtypes.to_dict())

    pd.testing.assert_frame_equal(out_df, expected_df, check_like=True)


def test_power_transformer_serialization():
    """Test PowerTransformer serialization and deserialization functionality."""
    from ray.data.preprocessor import SerializablePreprocessorBase

    # Create transformer with test data
    transformer = PowerTransformer(columns=["A", "B"], power=2.0, method="yeo-johnson")

    # Serialize using CloudPickle
    serialized = transformer.serialize()

    # Verify it's binary CloudPickle format
    assert isinstance(serialized, bytes)
    assert serialized.startswith(SerializablePreprocessorBase.MAGIC_CLOUDPICKLE)

    # Deserialize
    deserialized = PowerTransformer.deserialize(serialized)

    # Verify type and field values
    assert isinstance(deserialized, PowerTransformer)
    assert deserialized.columns == ["A", "B"]
    assert deserialized.power == 2.0
    assert deserialized.method == "yeo-johnson"
    assert deserialized.output_columns == ["A", "B"]

    # Verify it works correctly
    df = pd.DataFrame({"A": [1.0, 2.0, 3.0], "B": [4.0, 5.0, 6.0]})
    result = deserialized.transform_batch(df.copy())

    # Verify transformation was applied
    # For power=2, yeo-johnson on positive values: ((x+1)^2 - 1) / 2
    expected_a_0 = ((1.0 + 1) ** 2.0 - 1) / 2.0
    assert abs(result["A"][0] - expected_a_0) < 1e-10
    assert "A" in result.columns
    assert "B" in result.columns


def test_power_transformer_empty_batch():
    """Tests PowerTransformer (yeo-johnson) on an empty batch."""
    transformer = PowerTransformer(columns=["A", "B"], power=2.0, method="yeo-johnson")

    empty_df = pd.DataFrame(
        {"A": pd.Series([], dtype="float64"), "B": pd.Series([], dtype="float64")}
    )
    empty_out = transformer.transform_batch(empty_df)
    assert len(empty_out) == 0
    assert list(empty_out.columns) == ["A", "B"]


@pytest.mark.parametrize("dtype", [np.int32, np.int64, np.uint64])
def test_power_transformer_integer_negative_power(dtype):
    """Tests PowerTransformer with negative powers on NumPy integer columns."""
    # box-cox with negative integer power
    df_boxcox = pd.DataFrame({"x": pd.Series([1, 2, 4], dtype=dtype)})
    transformer = PowerTransformer(["x"], power=-1, method="box-cox")
    out_boxcox = transformer.transform_batch(df_boxcox.copy())
    expected_boxcox = transformer.transform_batch(df_boxcox.astype("float64"))
    assert out_boxcox["x"].dtype == np.dtype("float64")
    pd.testing.assert_frame_equal(out_boxcox, expected_boxcox)
    np.testing.assert_allclose(out_boxcox["x"].to_numpy(), [0.0, 0.5, 0.75])

    # yeo-johnson with negative integer power on non-negative values
    df_yj_nonneg = pd.DataFrame({"x": pd.Series([0, 1, 3], dtype=dtype)})
    transformer = PowerTransformer(["x"], power=-1, method="yeo-johnson")
    out_yj_nonneg = transformer.transform_batch(df_yj_nonneg.copy())
    expected_yj_nonneg = transformer.transform_batch(df_yj_nonneg.astype("float64"))
    assert out_yj_nonneg["x"].dtype == np.dtype("float64")
    pd.testing.assert_frame_equal(out_yj_nonneg, expected_yj_nonneg)

    if np.issubdtype(dtype, np.signedinteger):
        df_yj_signed = pd.DataFrame({"x": pd.Series([-3, -1, 0, 1, 3], dtype=dtype)})

        # yeo-johnson with power=-1 across negative and positive values
        t_neg = PowerTransformer(["x"], power=-1, method="yeo-johnson")
        out_neg = t_neg.transform_batch(df_yj_signed.copy())
        expected_neg = t_neg.transform_batch(df_yj_signed.astype("float64"))
        assert out_neg["x"].dtype == np.dtype("float64")
        pd.testing.assert_frame_equal(out_neg, expected_neg)

        # yeo-johnson with power=3 uses (2 - power) = -1 on the negative branch
        t_gt2 = PowerTransformer(["x"], power=3, method="yeo-johnson")
        out_gt2 = t_gt2.transform_batch(df_yj_signed.copy())
        expected_gt2 = t_gt2.transform_batch(df_yj_signed.astype("float64"))
        assert out_gt2["x"].dtype == np.dtype("float64")
        pd.testing.assert_frame_equal(out_gt2, expected_gt2)
        np.testing.assert_allclose(out_gt2["x"].iloc[:2].to_numpy(), [-0.75, -0.5])


def test_power_transformer_integer_overflow():
    """Tests PowerTransformer avoids silent int64/uint64 overflow on large integers."""
    # yeo-johnson power=2 on positive large integers
    df_pos = pd.DataFrame(
        {
            "a": pd.Series([4_000_000_000], dtype=np.int64),
            "b": pd.Series([4_000_000_000], dtype=np.uint64),
        }
    )
    t_yj = PowerTransformer(["a", "b"], power=2, method="yeo-johnson")
    out_yj = t_yj.transform_batch(df_pos.copy())
    expected_yj = t_yj.transform_batch(df_pos.astype("float64"))
    assert out_yj["a"].dtype == np.dtype("float64")
    assert out_yj["b"].dtype == np.dtype("float64")
    pd.testing.assert_frame_equal(out_yj, expected_yj)
    assert out_yj["a"].iloc[0] > 0
    np.testing.assert_allclose(
        out_yj["a"].iloc[0], ((4_000_000_000.0 + 1) ** 2 - 1) / 2
    )

    # yeo-johnson power=0 on negative large integers uses (2 - power) = 2
    df_neg = pd.DataFrame({"a": pd.Series([-4_000_000_000], dtype=np.int64)})
    t_yj_zero = PowerTransformer(["a"], power=0, method="yeo-johnson")
    out_yj_zero = t_yj_zero.transform_batch(df_neg.copy())
    expected_yj_zero = t_yj_zero.transform_batch(df_neg.astype("float64"))
    assert out_yj_zero["a"].dtype == np.dtype("float64")
    pd.testing.assert_frame_equal(out_yj_zero, expected_yj_zero)

    # box-cox power=2 on positive large integers
    t_bc = PowerTransformer(["a", "b"], power=2, method="box-cox")
    out_bc = t_bc.transform_batch(df_pos.copy())
    expected_bc = t_bc.transform_batch(df_pos.astype("float64"))
    assert out_bc["a"].dtype == np.dtype("float64")
    assert out_bc["b"].dtype == np.dtype("float64")
    pd.testing.assert_frame_equal(out_bc, expected_bc)
    np.testing.assert_allclose(out_bc["a"].iloc[0], (4_000_000_000.0**2 - 1) / 2)


@pytest.mark.parametrize("method", ["yeo-johnson", "box-cox"])
@pytest.mark.parametrize("power", [-1, 2])
def test_power_transformer_integer_append_mode(method, power):
    """Tests append mode keeps original integer input dtypes and outputs float64."""
    df = pd.DataFrame(
        {
            "a": pd.Series([1, 2, 4], dtype=np.int32),
            "b": pd.Series([1, 2, 4_000_000_000], dtype=np.int64),
            "c": pd.Series([1, 2, 4_000_000_000], dtype=np.uint64),
        }
    )
    transformer = PowerTransformer(
        columns=["a", "b", "c"],
        power=power,
        method=method,
        output_columns=["a_out", "b_out", "c_out"],
    )
    out = transformer.transform_batch(df.copy())

    assert out["a"].dtype == np.dtype("int32")
    assert out["b"].dtype == np.dtype("int64")
    assert out["c"].dtype == np.dtype("uint64")
    pd.testing.assert_frame_equal(out[["a", "b", "c"]], df)

    expected_out = PowerTransformer(
        columns=["a", "b", "c"],
        power=power,
        method=method,
    ).transform_batch(df.astype("float64"))
    expected_out.columns = ["a_out", "b_out", "c_out"]

    for col in ("a_out", "b_out", "c_out"):
        assert out[col].dtype == np.dtype("float64")
    pd.testing.assert_frame_equal(out[["a_out", "b_out", "c_out"]], expected_out)


def test_power_transformer_extension_dtypes_unchanged():
    """Tests pandas nullable and sparse integer dtypes are not forced to float64."""
    df = pd.DataFrame(
        {
            "a": pd.Series([1, 2, pd.NA], dtype="Int64"),
            "b": pd.Series([1, 2, pd.NA], dtype="UInt64"),
        }
    )
    out = PowerTransformer(["a", "b"], power=2, method="box-cox").transform_batch(
        df.copy()
    )
    assert out["a"].dtype == pd.Float64Dtype()
    assert out["b"].dtype == pd.Float64Dtype()
    np.testing.assert_allclose(out["a"].iloc[:2].to_numpy(dtype=float), [0.0, 1.5])
    np.testing.assert_allclose(out["b"].iloc[:2].to_numpy(dtype=float), [0.0, 1.5])
    assert pd.isna(out["a"].iloc[2])
    assert pd.isna(out["b"].iloc[2])

    df_sparse = pd.DataFrame({"a": pd.Series([1, 2, 4], dtype=pd.SparseDtype("int64"))})
    out_sparse = PowerTransformer(["a"], power=2, method="box-cox").transform_batch(
        df_sparse.copy()
    )
    assert isinstance(out_sparse["a"].dtype, pd.SparseDtype)
    np.testing.assert_allclose(out_sparse["a"].to_numpy(), [0.0, 1.5, 7.5])


def test_power_transformer_arrow_int_dtype_unchanged():
    """Tests ArrowDtype integer columns are not forced to NumPy float64."""
    pa = pytest.importorskip("pyarrow")
    df = pd.DataFrame({"a": pd.Series([1, 2, pd.NA], dtype=pd.ArrowDtype(pa.int64()))})
    out = PowerTransformer(["a"], power=2, method="box-cox").transform_batch(df.copy())
    assert isinstance(out["a"].dtype, pd.ArrowDtype)
    assert pa.types.is_floating(out["a"].dtype.pyarrow_dtype)
    np.testing.assert_allclose(out["a"].iloc[:2].to_numpy(dtype=float), [0.0, 1.5])
    assert pd.isna(out["a"].iloc[2])


@pytest.mark.parametrize("method", ["yeo-johnson", "box-cox"])
@pytest.mark.parametrize("power", [-1, 2])
def test_power_transformer_empty_batch_integer(method, power):
    """Tests PowerTransformer on an empty batch with NumPy integer columns."""
    empty_df = pd.DataFrame(
        {
            "a": pd.Series([], dtype=np.int32),
            "b": pd.Series([], dtype=np.int64),
            "c": pd.Series([], dtype=np.uint64),
        }
    )

    out_inplace = PowerTransformer(
        columns=["a", "b", "c"], power=power, method=method
    ).transform_batch(empty_df.copy())
    assert len(out_inplace) == 0
    assert list(out_inplace.columns) == ["a", "b", "c"]

    out_append = PowerTransformer(
        columns=["a", "b", "c"],
        power=power,
        method=method,
        output_columns=["a_out", "b_out", "c_out"],
    ).transform_batch(empty_df.copy())
    assert len(out_append) == 0
    assert list(out_append.columns) == ["a", "b", "c", "a_out", "b_out", "c_out"]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-sv", __file__]))
