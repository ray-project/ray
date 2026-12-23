import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from ray.data._internal.execution.operators.join import (
    JoiningAggregation,
    _conform_join_input,
    _make_join_reduce_fn,
    _resolve_join_input_schema,
)
from ray.data._internal.logical.operators import JoinType
from ray.data._internal.pandas_block import PandasBlockSchema
from ray.data.context import DataContext
from ray.data.extensions import ArrowTensorTypeV2, TensorDtype


class _UnconvertibleDtype(pd.api.extensions.ExtensionDtype):
    name = "unconvertible"
    type = object

    @classmethod
    def construct_array_type(cls):
        raise RuntimeError("no array type")


def test_resolve_schema_preserves_arrow_fields():
    schema = pa.schema([pa.field("k", pa.int64(), nullable=False)])
    resolved = _resolve_join_input_schema(schema, ("k",))
    assert resolved.restorable is schema
    assert resolved.column_names == ("k",)


@pytest.mark.parametrize(
    "values",
    [
        pytest.param(np.array([1], dtype="int64"), id="int64"),
        pytest.param(pd.array([1], dtype="Int32"), id="nullable_int"),
        pytest.param(pd.array([True], dtype="boolean"), id="nullable_bool"),
        pytest.param(pd.array(["a"], dtype="string"), id="string"),
        pytest.param(pd.to_datetime(["2020-01-01"]).tz_localize("UTC"), id="tz"),
        pytest.param(pd.Categorical(["a"]), id="categorical"),
        pytest.param(
            pd.array([1], dtype=pd.ArrowDtype(pa.decimal128(5, 2))), id="arrow_dtype"
        ),
    ],
)
def test_resolve_schema_matches_converted_pandas_block(values):
    df = pd.DataFrame({"k": [1], "value": values})
    resolved = _resolve_join_input_schema(
        PandasBlockSchema(list(df.columns), list(df.dtypes)), ("k",)
    )
    expected = pa.Table.from_pandas(df, preserve_index=False).schema
    assert resolved.restorable.equals(expected, check_metadata=False)


@pytest.mark.parametrize(
    "dtype",
    [
        pytest.param(np.dtype("object"), id="object"),
        pytest.param(pd.ArrowDtype(pa.list_(pa.int64())), id="nested"),
        pytest.param(TensorDtype((2,), np.dtype("int64")), id="tensor"),
        pytest.param(_UnconvertibleDtype(), id="conversion_error"),
    ],
)
def test_resolve_schema_skips_only_unconvertible_columns(dtype):
    int64 = np.dtype("int64")
    schema = PandasBlockSchema(["k", "skipped", "score"], [int64, dtype, int64])
    resolved = _resolve_join_input_schema(schema, ("k",))
    assert resolved.restorable == pa.schema([("k", pa.int64()), ("score", pa.int64())])
    assert resolved.column_names == ("k", "skipped", "score")
    # Without a key type, the side counts as unknown.
    assert _resolve_join_input_schema(schema, ("k", "skipped")) is None


@pytest.mark.parametrize(
    "schema",
    [
        pytest.param(None, id="unknown"),
        pytest.param(
            PandasBlockSchema(["v"], [np.dtype("int64")]), id="undeclared_key"
        ),
    ],
)
def test_resolve_schema_returns_none_without_key_types(schema):
    assert _resolve_join_input_schema(schema, ("k",)) is None


def _run_join(version, left, right, left_schema, right_schema, join_type):
    suffixed = "semi" not in join_type.value and "anti" not in join_type.value
    options = dict(
        join_type=join_type,
        left_key_col_names=("k",),
        right_key_col_names=("k",),
        left_columns_suffix="_l" if suffixed else None,
        right_columns_suffix="_r" if suffixed else None,
        left_schema=left_schema,
        right_schema=right_schema,
    )
    if version == "v1":
        agg = JoiningAggregation(data_context=DataContext.get_current(), **options)
        blocks = agg.finalize({0: [left], 1: [right]})
    else:
        blocks = _make_join_reduce_fn(**options)(0, [[left], [right]])
    return pa.concat_tables(list(blocks))


@pytest.mark.parametrize("version", ["v1", "v2"])
@pytest.mark.parametrize("join_type", list(JoinType))
def test_join_restores_columns_next_to_an_object_column(version, join_type):
    left = pa.table({"k": [1], "score": [7]})
    full = pa.table({"k": [1], "note": ["x"], "score": [9]})
    int64 = np.dtype("int64")
    left_schema = _resolve_join_input_schema(left.schema, ("k",))
    right_schema = _resolve_join_input_schema(
        PandasBlockSchema(["k", "note", "score"], [int64, np.dtype("object"), int64]),
        ("k",),
    )

    def join(right):
        return _run_join(version, left, right, left_schema, right_schema, join_type)

    expected = _run_join(version, left, full, None, None, join_type)
    assert join(full).equals(expected)
    # A partition without score has the same columns in the same order.
    sparse = join(full.select(["k", "note"]))
    assert sparse.schema.names == expected.schema.names
    assert sparse.num_rows == expected.num_rows


def test_v2_object_key_still_borrows_key_type_for_empty_side():
    left = pa.table({"k": ["a"], "score": [7]})
    right_schema = _resolve_join_input_schema(
        PandasBlockSchema(["k", "other"], [np.dtype("object"), np.dtype("int64")]),
        ("k",),
    )
    result = _run_join(
        "v2",
        left,
        pa.table({}),
        _resolve_join_input_schema(left.schema, ("k",)),
        right_schema,
        JoinType.LEFT_OUTER,
    )
    assert result.to_pylist() == [{"k": "a", "score": 7}]


@pytest.fixture(params=["v1", "v2"])
def join_partition(request):
    left = pa.table({"k": [1], "score": [7]})
    schema = _resolve_join_input_schema(left.schema, ("k",))
    return lambda right: _run_join(
        request.param, left, right, schema, schema, JoinType.INNER
    )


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
    result = join_partition(right)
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
        left_schema=_resolve_join_input_schema(schema, ("k",)),
    )
    left = schema.empty_table().select(["score"])
    result = list(reduce(0, [[left], [pa.table({})]]))
    assert result == [schema.empty_table()]


def _conform(table, schema):
    return _conform_join_input(
        table, _resolve_join_input_schema(schema, ("k",)), ("k",)
    )


def test_join_schema_alignment_keeps_extra_columns_and_existing_types():
    table = pa.table({"extra": ["keep"], "value": [1.5], "k": [1]})
    declared = pa.schema([("k", pa.int64()), ("value", pa.int64())])
    result = _conform(table, declared)
    assert result.equals(table.select(["k", "value", "extra"]))


def test_join_missing_required_field_only_becomes_nullable_with_rows():
    field = pa.field("score", pa.int64(), nullable=False, metadata={b"unit": b"points"})
    schema = pa.schema([("k", pa.int64()), field])
    table = pa.table({"k": [1, 2]})
    result = _conform(table, schema)
    assert result.schema.field("score").equals(
        field.with_nullable(True), check_metadata=True
    )
    assert result["score"].to_pylist() == [None, None]
    empty = _conform(table.slice(0, 0), schema)
    assert empty.schema.equals(schema, check_metadata=True)


def test_join_missing_tensor_payload():
    tensor = ArrowTensorTypeV2((2,), pa.int64())
    schema = pa.schema([("k", pa.int64()), ("tensor", tensor)])
    result = _conform(pa.table({"k": [1, 2]}), schema)
    assert result.schema == schema
    assert result["tensor"].null_count == 2


def test_join_schema_alignment_rejects_missing_keys():
    with pytest.raises(ValueError, match="Join input is missing key columns.*k"):
        _conform(
            pa.table({"payload": [1]}),
            pa.schema([("k", pa.int64()), ("payload", pa.int64())]),
        )
