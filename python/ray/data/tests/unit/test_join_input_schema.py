import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.execution.operators.join import (
    JoiningAggregation,
    _conform_join_input,
    _declared_arrow_schema,
    _make_join_reduce_fn,
)
from ray.data._internal.logical.operators import JoinType
from ray.data._internal.pandas_block import PandasBlockSchema
from ray.data.context import DataContext
from ray.data.extensions import ArrowTensorTypeV2


def test_declared_arrow_schema_preserves_arrow_fields():
    schema = pa.schema([pa.field("k", pa.int64(), nullable=False)])
    assert _declared_arrow_schema(schema, ("k",)) is schema


def test_declared_arrow_schema_maps_pandas_nullable_dtypes():
    schema = PandasBlockSchema(
        ["k", "score", "valid", "label"],
        [np.dtype("int64"), pd.Int32Dtype(), pd.BooleanDtype(), pd.StringDtype()],
    )
    assert _declared_arrow_schema(schema, ("k",)) == pa.schema(
        [
            ("k", pa.int64()),
            ("score", pa.int32()),
            ("valid", pa.bool_()),
            ("label", pa.string()),
        ]
    )


@pytest.mark.parametrize(
    "schema",
    [
        pytest.param(None, id="unknown"),
        pytest.param(PandasBlockSchema(["k"], [np.dtype("object")]), id="object_key"),
        pytest.param(
            PandasBlockSchema(["k", "v"], [np.dtype("int64"), np.dtype("object")]),
            id="object_payload",
        ),
        pytest.param(
            PandasBlockSchema(["v"], [np.dtype("int64")]), id="undeclared_key"
        ),
        pytest.param(
            PandasBlockSchema(
                ["k", "v"], [np.dtype("int64"), pd.ArrowDtype(pa.list_(pa.int64()))]
            ),
            id="nested_payload",
        ),
    ],
)
def test_declared_arrow_schema_skips_unresolved_inputs(schema):
    assert _declared_arrow_schema(schema, ("k",)) is None


@pytest.fixture(params=["v1", "v2"])
def join_partition(request):
    left = pa.table({"k": [1], "score": [7]})
    options = dict(
        join_type=JoinType.INNER,
        left_key_col_names=("k",),
        right_key_col_names=("k",),
        left_columns_suffix="_l",
        right_columns_suffix="_r",
        left_schema=left.schema,
        right_schema=left.schema,
    )
    if request.param == "v1":
        agg = JoiningAggregation(data_context=DataContext.get_current(), **options)
        return lambda right: agg.finalize({0: [left], 1: [right]})
    reduce = _make_join_reduce_fn(**options)
    return lambda right: reduce(0, [[left], [right]])


@pytest.mark.parametrize(
    "right,expected",
    [
        pytest.param(pa.table({}), [], id="schema_less_empty"),
        pytest.param(
            pa.table({"k": pa.array([], type=pa.int64())}),
            [],
            id="typed_empty_missing_payload",
        ),
        pytest.param(
            pa.table({"k": [1]}),
            [{"k": 1, "score_l": 7, "score_r": None}],
            id="nonempty_missing_payload",
        ),
    ],
)
def test_join_partition_uses_declared_payload_columns(join_partition, right, expected):
    result = pa.concat_tables(list(join_partition(right)))
    assert result.to_pylist() == expected
    assert result.schema == pa.schema(
        [("k", pa.int64()), ("score_l", pa.int64()), ("score_r", pa.int64())]
    )


def test_v2_restores_declared_keys_before_typing_unknown_empty_side():
    schema = pa.schema([("k", pa.int64()), ("score", pa.int64())])
    reduce = _make_join_reduce_fn(
        join_type=JoinType.INNER,
        left_key_col_names=("k",),
        right_key_col_names=("other_k",),
        left_schema=schema,
    )
    left = schema.empty_table().select(["score"])
    result = list(reduce(0, [[left], [pa.table({})]]))
    assert result == [schema.empty_table()]


def test_join_schema_alignment_keeps_extra_columns_and_existing_types():
    table = pa.table({"extra": ["keep"], "value": [1.5], "k": [1]})
    declared = pa.schema([("k", pa.int64()), ("value", pa.int64())])
    result = _conform_join_input(table, declared, ("k",))
    assert result.equals(table.select(["k", "value", "extra"]))


def test_join_missing_required_field_only_becomes_nullable_with_rows():
    field = pa.field("score", pa.int64(), nullable=False, metadata={b"unit": b"points"})
    schema = pa.schema([("k", pa.int64()), field])
    table = pa.table({"k": [1, 2]})
    result = _conform_join_input(table, schema, ("k",))
    assert result.schema.field("score").equals(
        field.with_nullable(True), check_metadata=True
    )
    assert result["score"].to_pylist() == [None, None]
    empty = _conform_join_input(table.slice(0, 0), schema, ("k",))
    assert empty.schema.equals(schema, check_metadata=True)


def test_join_missing_tensor_payload():
    tensor = ArrowTensorTypeV2((2,), pa.int64())
    schema = pa.schema([("k", pa.int64()), ("tensor", tensor)])
    result = _conform_join_input(pa.table({"k": [1, 2]}), schema, ("k",))
    assert result.schema == schema
    assert result["tensor"].null_count == 2


def test_join_schema_alignment_rejects_missing_keys():
    with pytest.raises(ValueError, match="Join input is missing key columns.*k"):
        _conform_join_input(
            pa.table({"payload": [1]}),
            pa.schema([("k", pa.int64()), ("payload", pa.int64())]),
            ("k",),
        )


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-sv", __file__]))
