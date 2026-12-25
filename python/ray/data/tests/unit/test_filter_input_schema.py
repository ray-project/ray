import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.planner.plan_expression import expression_evaluator
from ray.data._internal.planner.plan_udf_map_op import _make_block_filter
from ray.data.block import BlockAccessor
from ray.data.context import DataContext
from ray.data.expressions import col

SCHEMA = pa.schema([("k", pa.int64()), ("score", pa.int64())])

SPARSE_BLOCKS = [
    pytest.param(pa.table({"k": [1, 2]}), id="arrow"),
    pytest.param(pd.DataFrame({"k": [1, 2]}), id="pandas"),
    pytest.param(pd.DataFrame({"k": [1, 2]}, index=[4, 4]), id="pandas_index"),
]


def _column(block, name):
    return BlockAccessor.for_block(block).to_arrow()[name].to_pylist()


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
    assert BlockAccessor.for_block(result).column_names() == ["k"]


@pytest.mark.parametrize("arrow_backed", [True, False])
@pytest.mark.parametrize("block", SPARSE_BLOCKS)
@pytest.mark.parametrize(
    "predicate, expected",
    [
        pytest.param(col("score").is_null(), [1, 2], id="is_null"),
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
    assert BlockAccessor.for_block(result).column_names() == ["k"]
    assert _column(result, "k") == expected
    assert BlockAccessor.for_block(block).column_names() == ["k"]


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


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-sv", __file__]))
