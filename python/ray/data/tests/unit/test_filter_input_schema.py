import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.execution.interfaces.task_context import TaskContext
from ray.data._internal.planner.plan_expression import expression_evaluator
from ray.data._internal.planner.plan_udf_map_op import (
    _make_block_filter,
    _widen_filter_columns,
)
from ray.data._internal.tensor_extensions.arrow import ArrowConversionError
from ray.data.block import BlockAccessor
from ray.data.context import DataContext
from ray.data.datatype import DataType
from ray.data.expressions import UDFExpr, col, monotonically_increasing_id, random
from ray.data.extensions import ArrowPythonObjectType

SCHEMA = pa.schema([("k", pa.int64()), ("score", pa.int64())])

SPARSE_BLOCKS = [
    pytest.param(pa.table({"k": [1, 2]}), id="arrow"),
    pytest.param(pd.DataFrame({"k": [1, 2]}), id="pandas"),
    pytest.param(
        pd.DataFrame({"k": [1, 2]}, index=pd.Index([4, 4], name="row")),
        id="pandas_index",
    ),
]


def _column(block, name):
    return BlockAccessor.for_block(block).to_arrow()[name].to_pylist()


@pytest.mark.parametrize(
    "predicate, expected",
    [
        pytest.param(col("score") > 0, [], id="skip"),
        pytest.param(col("score").is_null(), [1, 2], id="mask"),
    ],
)
def test_sparse_arrow_ipc_filter(predicate, expected):
    table = pa.table({"k": [1, 2]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)

    result = _make_block_filter(predicate, SCHEMA)(sink.getvalue().to_pybytes())
    assert isinstance(result, pa.Table)
    assert result.to_pydict() == {"k": expected}


@pytest.mark.parametrize("block", SPARSE_BLOCKS)
@pytest.mark.parametrize(
    "predicate",
    [
        pytest.param(col("score") > 0, id="comparison"),
        pytest.param((col("score") > 0) & (col("k") > 0), id="and"),
    ],
)
def test_null_rejecting_filter_skips_sparse_block(block, predicate, monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError("A skipped block must not be evaluated")

    monkeypatch.setattr(expression_evaluator, "eval_expr", fail)
    result = _make_block_filter(predicate, SCHEMA)(block)

    assert type(result) is type(block)
    assert BlockAccessor.for_block(result).num_rows() == 0
    assert BlockAccessor.for_block(result).to_arrow().column_names == ["k"]
    if isinstance(block, pd.DataFrame):
        pd.testing.assert_index_equal(result.index, block.index[:0])


@pytest.mark.parametrize("as_pandas", [False, True])
@pytest.mark.parametrize(
    "predicate",
    [
        pytest.param(monotonically_increasing_id() >= 100, id="monotonic_id"),
        pytest.param(random(seed=42) < 0.5, id="seeded_random"),
    ],
)
def test_sparse_block_advances_task_counters(predicate, as_pandas):
    # These expressions count the task's blocks or rows as they're evaluated, so
    # skipping a block would change which rows pass in the blocks after it.
    keys = pa.array(range(100))
    sparse = pa.table({"k": keys})
    null_filled = pa.table({"k": keys, "score": pa.nulls(100, pa.int64())})
    complete = pa.table({"k": keys, "score": pa.array([1] * 100)})
    filter_block = _make_block_filter((col("score") > 0) & predicate, SCHEMA)

    def run(*blocks):
        with TaskContext.current(TaskContext(task_idx=0, op_name="test")):
            return [filter_block(b.to_pandas() if as_pandas else b) for b in blocks]

    dropped, actual = run(sparse, complete)
    _, expected = run(null_filled, complete)

    assert BlockAccessor.for_block(dropped).to_arrow().column_names == ["k"]
    assert _column(dropped, "k") == []
    assert _column(expected, "k")
    assert _column(actual, "k") == _column(expected, "k")


@pytest.mark.parametrize("arrow_backed", [True, False])
@pytest.mark.parametrize("block", SPARSE_BLOCKS)
@pytest.mark.parametrize(
    "predicate, expected",
    [
        pytest.param(col("score").is_null(), [1, 2], id="is_null"),
        pytest.param(col("score") != 0, [], id="not_equal"),
        pytest.param(~(col("score") == 0), [], id="negated_equality"),
        pytest.param((col("score") != 0).is_null(), [1, 2], id="comparison_is_null"),
        pytest.param((col("score") != 0) | (col("k") == 2), [2], id="nullable_or"),
        pytest.param(col("score").abs() != 0, [], id="abs"),
        pytest.param(
            col("score").cast(DataType.from_arrow(pa.float64())) != 0, [], id="cast"
        ),
        pytest.param((col("k") == 2) | (col("score") > 0), [2], id="or"),
        pytest.param(col("score").is_null() & (col("k") == 1), [1], id="and"),
        pytest.param((col("score") + 1) > 0, [], id="arithmetic"),
    ],
)
def test_filter_evaluates_missing_column_as_nulls(
    block, predicate, expected, arrow_backed, restore_data_context
):
    DataContext.get_current().enable_arrow_backed_pandas_conversion = arrow_backed
    result = _make_block_filter(predicate, SCHEMA)(block)

    # The missing column decides which rows pass but isn't added.
    assert BlockAccessor.for_block(result).to_arrow().column_names == ["k"]
    assert _column(result, "k") == expected
    assert BlockAccessor.for_block(block).to_arrow().column_names == ["k"]


@pytest.mark.parametrize("block", SPARSE_BLOCKS)
@pytest.mark.parametrize(
    "data_type",
    [
        pytest.param(pa.null(), id="null"),
        pytest.param(pa.dictionary(pa.int32(), pa.string()), id="dictionary"),
    ],
)
def test_filter_missing_column_without_pandas_arrow_dtype(block, data_type):
    # Ray's Arrow-to-pandas conversion doesn't map these to ``pd.ArrowDtype``.
    schema = pa.schema([("k", pa.int64()), ("payload", data_type)])
    result = _make_block_filter(col("payload").is_null(), schema)(block)
    assert _column(result, "k") == [1, 2]
    result = _make_block_filter(col("payload") != "inactive", schema)(block)
    assert _column(result, "k") == []


def test_sparse_pandas_filter_only_converts_referenced_columns(restore_data_context):
    # The mixed object column cannot be converted to a native Arrow array.
    restore_data_context.enable_fallback_to_arrow_object_ext_type = False
    block = pd.DataFrame(
        {"k": [1, 2, 3], "extra": ["a", 1, "c"]},
        index=pd.Index([7, 4, 7], name="row"),
    )
    schema = pa.schema([("k", pa.int64()), ("status", pa.string())])
    predicate = (col("status").str.upper() != "X") | (col("k") == 3)
    result = _make_block_filter(predicate, schema)(block)
    pd.testing.assert_frame_equal(result, block.iloc[[2]])


def test_sparse_pandas_filter_uses_arrow_null_semantics_for_nan():
    block = pd.DataFrame({"k": [float("nan"), 1.0, 2.0]})
    schema = pa.schema([("k", pa.float64()), ("score", pa.int64())])
    predicate = col("score").is_null() & (col("k") != 1.0)
    result = _make_block_filter(predicate, schema)(block)
    pd.testing.assert_frame_equal(result, block.iloc[[2]])


@pytest.mark.parametrize("allow_fallback", [True, False])
def test_sparse_pandas_filter_mixed_objects(allow_fallback, restore_data_context):
    restore_data_context.enable_fallback_to_arrow_object_ext_type = allow_fallback
    block = pd.DataFrame({"payload": ["a", 1]})
    schema = pa.schema([("payload", ArrowPythonObjectType()), ("score", pa.int64())])
    predicate = col("score").is_null() & col("payload").is_not_null()
    filter_block = _make_block_filter(predicate, schema)
    if allow_fallback:
        pd.testing.assert_frame_equal(filter_block(block), block)
    else:
        with pytest.raises(ArrowConversionError, match="column 'payload'"):
            filter_block(block)


def test_sparse_pandas_filter_preserves_all_null_string_type():
    block = pd.DataFrame({"text": pd.Series([None, None], dtype="string")})
    schema = pa.schema([("text", pa.string()), ("score", pa.int64())])
    predicate = col("score").is_null() & col("text").str.upper().is_null()
    pd.testing.assert_frame_equal(_make_block_filter(predicate, schema)(block), block)


def test_sparse_pandas_filter_rejects_duplicate_column():
    block = pd.DataFrame([[1, 2]], columns=["k", "k"])
    predicate = (col("score") > 0) & (col("k") > 0)
    with pytest.raises(KeyError, match="Ambiguous filter column 'k'"):
        _make_block_filter(predicate, SCHEMA)(block)


def _int8_block(kind, values):
    """A block that stores ``score`` as int8, narrower than ``SCHEMA`` declares."""
    keys = list(range(len(values)))
    if kind == "arrow":
        return pa.table({"k": keys, "score": pa.array(values, type=pa.int8())})
    dtype = {
        "numpy": "int8",
        "nullable": "Int8",
        "arrow_dtype": pd.ArrowDtype(pa.int8()),
    }[kind]
    return pd.DataFrame({"k": keys, "score": pd.Series(values, dtype=dtype)})


BLOCK_KINDS = ["arrow", "numpy", "nullable", "arrow_dtype"]


@pytest.mark.parametrize("kind", BLOCK_KINDS)
@pytest.mark.parametrize("sparse", [False, True])
@pytest.mark.parametrize(
    "predicate",
    [
        pytest.param((col("score") + col("score")) > 0, id="add"),
        pytest.param(
            (col("score") + col("score")).cast(DataType.from_arrow(pa.int64())) > 0,
            id="cast_result",
        ),
        pytest.param((col("score") * col("score")) == 10000, id="multiply"),
    ],
)
def test_filter_evaluates_narrow_column_with_declared_type(kind, sparse, predicate):
    # In int8, 100 + 100 wraps to -56 and 100 * 100 to 16.
    block = _int8_block(kind, [100, 100])
    schema = SCHEMA
    if sparse:
        schema = SCHEMA.append(pa.field("status", pa.string()))
        predicate = predicate & col("status").is_null()
    result = _make_block_filter(predicate, schema)(block)

    # Every row passes, and the output keeps its columns and narrow type.
    assert BlockAccessor.for_block(result).schema() == (
        BlockAccessor.for_block(block).schema()
    )
    assert _column(result, "k") == [0, 1]


@pytest.mark.parametrize("kind", BLOCK_KINDS)
def test_filter_widens_abs_of_smallest_integer(kind):
    block = _int8_block(kind, [-128, 1])
    result = _make_block_filter(col("score").abs() > 1, SCHEMA)(block)
    assert _column(result, "k") == [0]


@pytest.mark.parametrize("as_pandas", [False, True])
def test_filter_evaluates_integers_as_declared_float(as_pandas):
    schema = pa.schema([("k", pa.int64()), ("score", pa.float64())])
    block = pa.table({"k": [0], "score": [2**40]})
    if as_pandas:
        block = block.to_pandas()
    # In int64, 2**80 wraps to 0.
    result = _make_block_filter((col("score") * col("score")) > 0, schema)(block)
    assert _column(result, "k") == [0]


@pytest.mark.parametrize("as_pandas", [False, True])
def test_filter_never_rounds_large_integers(as_pandas):
    # float64 rounds 2**53 + 1 to 2**53.
    schema = pa.schema([("k", pa.int64()), ("score", pa.float64())])
    block = pa.table({"k": [0, 1], "score": [2**53, 2**53 + 1]})
    if as_pandas:
        block = block.to_pandas()
    result = _make_block_filter(col("score") > 2**53, schema)(block)
    assert _column(result, "k") == [1]


@pytest.mark.skipif(
    np.dtype(np.longdouble).itemsize <= 8, reason="longdouble is float64 here"
)
def test_filter_accepts_pandas_type_arrow_lacks():
    schema = pa.schema([("score", pa.float64())])
    block = pd.DataFrame({"score": np.array([-1, 2], dtype=np.longdouble)})
    result = _make_block_filter(col("score") > 0, schema)(block)
    pd.testing.assert_frame_equal(result, block.iloc[[1]])


@pytest.mark.parametrize("as_pandas", [False, True])
@pytest.mark.parametrize(
    "actual, declared, value",
    [
        # A mixed Arrow and pandas input declares only its first block's schema.
        pytest.param(pa.int64(), pa.int8(), 300, id="integer"),
        pytest.param(pa.float64(), pa.int64(), 0.5, id="float"),
    ],
)
def test_filter_never_narrows_column(actual, declared, value, as_pandas):
    schema = pa.schema([("k", pa.int64()), ("score", declared)])
    block = pa.table({"k": [0], "score": pa.array([value], type=actual)})
    if as_pandas:
        block = block.to_pandas()
    result = _make_block_filter(col("score") > 0, schema)(block)
    assert _column(result, "score") == [value]


@pytest.mark.parametrize("as_pandas", [False, True])
def test_filter_evaluates_uint64_as_declared_int64(as_pandas):
    # In uint64, 1 - 2 wraps to a large number.
    schema = pa.schema([("z", pa.int64()), ("w", pa.uint64())])
    block = pa.table({"z": pa.array([1], pa.uint64()), "w": pa.array([2], pa.uint64())})
    if as_pandas:
        block = block.to_pandas()
    result = _make_block_filter((col("z") - col("w")) > col("z"), schema)(block)
    assert _column(result, "z") == []


def test_filter_keeps_uint64_column_declared_as_int64():
    # Arrow promotes uint64 to int64, where this value is negative.
    block = pd.DataFrame({"k": [0], "score": pd.Series([2**63], dtype="uint64")})
    result = _make_block_filter(col("score") > 0, SCHEMA)(block)
    pd.testing.assert_frame_equal(result, block)


def test_widening_pandas_columns_shares_other_columns():
    block = pd.DataFrame(
        {
            "a": pd.Series([1, 2], dtype="int8"),
            "b": pd.Series([3, 4], dtype="int16"),
            "payload": [0.5, 1.5],
        }
    )
    original = block.copy()
    widened = _widen_filter_columns(block, {"a": pa.int64(), "b": pa.int64()})

    assert widened.dtypes.tolist() == [np.int64, np.int64, np.float64]
    assert np.shares_memory(widened["payload"].to_numpy(), block["payload"].to_numpy())
    pd.testing.assert_frame_equal(block, original)


def test_filter_widens_pandas_block_with_duplicate_index():
    block = pd.DataFrame(
        {"score": pd.Series([100, 0, 100], dtype="int8")},
    ).set_index(pd.Index([4, 4, 7]))
    result = _make_block_filter((col("score") + col("score")) > 0, SCHEMA)(block)
    pd.testing.assert_frame_equal(result, block.iloc[[0, 2]])


def _make_score_udf_filter(fn):
    predicate = UDFExpr(
        fn=fn, args=[col("score")], kwargs={}, data_type=DataType.from_arrow(pa.bool_())
    )
    return _make_block_filter(predicate, SCHEMA)


def test_missing_pandas_column_udf_receives_typed_arrow_nulls():
    def is_null(column):
        assert column.type == pa.int64()
        assert column.null_count == 2
        return column.is_null()

    block = pd.DataFrame({"k": [1, 2]})
    result = _make_score_udf_filter(is_null)(block)
    pd.testing.assert_frame_equal(result, block)


def test_complete_pandas_block_preserves_udf_series():
    block = pd.DataFrame({"k": [1, 2], "score": [None, 1]}, index=[7, 4])

    def is_null(column):
        pd.testing.assert_series_equal(column, block["score"])
        return column.isna()

    result = _make_score_udf_filter(is_null)(block)
    pd.testing.assert_frame_equal(result, block.iloc[[0]])


@pytest.mark.parametrize("block", SPARSE_BLOCKS)
@pytest.mark.parametrize(
    "predicate",
    [
        pytest.param(col("typo") > 0, id="alone"),
        pytest.param((col("score") > 0) & (col("typo") > 0), id="with_missing"),
        # Boolean whatever its operand's type, so only the schema rules it out.
        pytest.param(
            (col("score") > 0) & col("typo").is_not_null(), id="typed_with_missing"
        ),
    ],
)
def test_undeclared_filter_column_raises(block, predicate):
    with pytest.raises(KeyError, match="typo"):
        _make_block_filter(predicate, SCHEMA)(block)


@pytest.mark.parametrize(
    "names, predicate",
    [
        pytest.param(["score", "score"], col("score").is_null(), id="referenced"),
        pytest.param(
            ["k", "k"], (col("score") > 0) & (col("k") > 0), id="with_missing"
        ),
    ],
)
def test_duplicate_filter_column_raises(names, predicate):
    # A duplicated column is ambiguous, not missing.
    block = pa.Table.from_arrays([pa.array([1]), pa.array([2])], names=names)
    with pytest.raises(KeyError, match="exists 2 times"):
        _make_block_filter(predicate, SCHEMA)(block)


def test_non_boolean_filter_raises_on_sparse_block():
    filter_block = _make_block_filter(col("score"), SCHEMA)
    with pytest.raises(pa.ArrowNotImplementedError):
        filter_block(pa.table({"k": [1], "score": [1]}))
    with pytest.raises(pa.ArrowNotImplementedError):
        filter_block(pa.table({"k": [1]}))
    with pytest.raises(TypeError, match="boolean array"):
        filter_block(pd.DataFrame({"k": [1]}))


def test_sparse_pandas_filter_rejects_wrong_length_mask():
    def first_only(column):
        return column.is_null().slice(0, 1)

    with pytest.raises(ValueError, match="one value per row"):
        _make_score_udf_filter(first_only)(pd.DataFrame({"k": [1, 2]}))


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-sv", __file__]))
