import pyarrow as pa
import pytest

from ray.data._internal.execution.operators.join import (
    _conform_join_input,
    _make_join_reduce_fn,
)
from ray.data._internal.logical.operators import JoinType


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
def test_join_partition_uses_declared_payload_columns(right, expected):
    left = pa.table({"k": [1], "score": [7]})
    reduce = _make_join_reduce_fn(
        join_type=JoinType.INNER,
        left_key_col_names=("k",),
        right_key_col_names=("k",),
        left_columns_suffix="_l",
        right_columns_suffix="_r",
        left_schema=left.schema,
        right_schema=left.schema,
    )
    result = pa.concat_tables(list(reduce(0, [[left], [right]])))
    assert result.to_pylist() == expected
    assert result.schema == pa.schema(
        [("k", pa.int64()), ("score_l", pa.int64()), ("score_r", pa.int64())]
    )


def test_join_schema_alignment_keeps_extra_columns_and_existing_types():
    table = pa.table({"k": [1], "value": [1.5], "extra": ["keep"]})
    declared = pa.schema([("k", pa.int64()), ("value", pa.int64())])
    result = _conform_join_input(table, declared, ("k",))
    assert result.equals(table)


def test_join_schema_alignment_rejects_missing_keys():
    with pytest.raises(ValueError, match="Join input is missing key columns.*k"):
        _conform_join_input(
            pa.table({"payload": [1]}),
            pa.schema([("k", pa.int64()), ("payload", pa.int64())]),
            ("k",),
        )
