from dataclasses import dataclass

import polars as pl
import pyarrow as pa
import pytest

from ray.data._internal.execution.operators import join as join_module
from ray.data._internal.execution.operators.join import join_tables
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan
from ray.data._internal.logical.operators import Filter, Join, JoinType
from ray.data._internal.logical.rules.predicate_pushdown import PredicatePushdown
from ray.data.context import DataContext
from ray.data.expressions import col


@pytest.mark.parametrize(
    "left_value,right_value,left_suffix,right_suffix,left_name,right_name",
    [
        pytest.param([10], 20, "_l", "_r", "v_l", "v_r", id="list_scalar"),
        pytest.param(10, [20], None, "_r", "v", "v_r", id="scalar_list"),
        pytest.param({"x": 10}, [20, 21], "_l", None, "v_l", "v", id="struct_list"),
        pytest.param([10], [20], "_x", "_x", "v_x", "v_x_x", id="same_suffix"),
        pytest.param([10], [20], "", "", "v", "v_right", id="empty_suffix"),
    ],
)
def test_join_tables_deferred_payload_names(
    left_value, right_value, left_suffix, right_suffix, left_name, right_name
):
    left = pa.table({"id": [1], "v": [left_value]})
    right = pa.table({"id": [1], "v": [right_value]})
    kwargs = dict(
        join_type=JoinType.INNER,
        left_key_col_names=("id",),
        right_key_col_names=("id",),
        left_columns_suffix=left_suffix,
        right_columns_suffix=right_suffix,
    )
    joined = join_tables(left, right, **kwargs)
    expected = pa.table(
        {"id": left["id"], left_name: left["v"], right_name: right["v"]}
    )
    assert sorted(joined.column_names) == sorted(expected.column_names)
    assert joined.select(expected.column_names).equals(expected)
    assert join_tables(left.slice(0, 0), right, **kwargs).schema == joined.schema


@pytest.mark.parametrize(
    "nested_type",
    [
        pytest.param(pa.list_(pa.int64()), id="list"),
        pytest.param(pa.struct([("x", pa.int64())]), id="struct"),
    ],
)
def test_join_tables_preserves_all_null_nested_payload(nested_type):
    # A sparse partition can supply a typed null for the entire right payload.
    # Its name must still participate in suffixing before Polars sees the data.
    left = pa.table({"id": [1, 2], "score": [7, 8]})
    right = pa.table({"id": [1], "score": pa.nulls(1, type=nested_type)})
    joined = join_tables(
        left,
        right,
        join_type=JoinType.LEFT_OUTER,
        left_key_col_names=("id",),
        right_key_col_names=("id",),
        left_columns_suffix="_l",
        right_columns_suffix="_r",
    )
    expected = pa.table(
        {"id": [1, 2], "score_l": [7, 8], "score_r": pa.nulls(2, type=nested_type)}
    )
    assert joined.sort_by("id").equals(expected)


def test_join_tables_fallback_suffix_collides_with_deferred_payload():
    left = pa.table({"id": [1], "v": [10], "v_x_x": [[30]]})
    right = pa.table({"id": [1], "v": [[20]]})
    # Both v columns become v_x. The right would then become v_x_x, which
    # already belongs to the left payload set aside during the join.
    with pytest.raises(pl.exceptions.DuplicateError, match="v_x_x"):
        join_tables(
            left,
            right,
            join_type=JoinType.INNER,
            left_key_col_names=("id",),
            right_key_col_names=("id",),
            left_columns_suffix="_x",
            right_columns_suffix="_x",
        )


@pytest.mark.parametrize(
    "payload",
    [pytest.param([9, 8, 7], id="scalar"), pytest.param([[9], [8], [7]], id="list")],
)
def test_join_tables_right_outer_keeps_coalesced_key_when_left_shares_name(payload):
    """If the left has a non-key named like the right key, Polars suffixes
    the coalesced key. That suffixed column is the key and must survive.
    """
    left = pa.table({"id": [0, 1, 2], "user_id": payload, "lval": [10, 20, 30]})
    right = pa.table({"user_id": [0, 1, 3], "rval": [100, 200, 300]})
    kwargs = dict(
        join_type=JoinType.RIGHT_OUTER,
        left_key_col_names=("id",),
        right_key_col_names=("user_id",),
    )
    joined = join_tables(left, right, **kwargs)
    # "user_id" is the left payload; "user_id_right" is the coalesced key.
    assert sorted(joined.column_names) == ["lval", "rval", "user_id", "user_id_right"]
    assert sorted(joined.to_pylist(), key=lambda row: row["user_id_right"]) == [
        {"user_id": payload[0], "lval": 10, "user_id_right": 0, "rval": 100},
        {"user_id": payload[1], "lval": 20, "user_id_right": 1, "rval": 200},
        {"user_id": None, "lval": None, "user_id_right": 3, "rval": 300},
    ]
    assert (
        join_tables(left.slice(0, 0), right.slice(0, 0), **kwargs).schema
        == joined.schema
    )


@pytest.mark.parametrize(
    "join_type",
    [JoinType.INNER, JoinType.LEFT_OUTER, JoinType.LEFT_SEMI, JoinType.LEFT_ANTI],
)
def test_join_tables_residual_reattaches_deferred_payload_to_output_rows_only(
    monkeypatch, join_type
):
    # Nine key-matched pairs, one of which passes the residual.
    left = pa.table({"id": [1, 1, 1], "v": [0, 5, 5], "emb": [[0.0], [1.0], [2.0]]})
    right = pa.table({"id": [1, 1, 1], "w": [1, 0, 0]})
    reattached_rows = []
    add_back = join_module._add_back_unsupported_columns

    def _spy(**kwargs):
        reattached_rows.append(kwargs["joined_table"].num_rows)
        return add_back(**kwargs)

    monkeypatch.setattr(join_module, "_add_back_unsupported_columns", _spy)
    joined = join_tables(
        left,
        right,
        join_type=join_type,
        left_key_col_names=("id",),
        right_key_col_names=("id",),
        condition=col("v") < col("w"),
    )
    assert sum(reattached_rows) == joined.num_rows


@pytest.mark.parametrize(
    "payload_name",
    [
        "__ray_join_left_row__",
        "__ray_join_right_row__",
        "__ray_join_residual_left_0__",
    ],
)
def test_join_tables_residual_keeps_payload_named_like_internal_column(payload_name):
    left = pa.table({"id": [1, 1, 2], "v": [1, 9, 3], payload_name: [100, 200, 300]})
    right = pa.table({"id": [1, 2, 3], "w": [5, 5, 5]})
    joined = join_tables(
        left,
        right,
        join_type=JoinType.LEFT_OUTER,
        left_key_col_names=("id",),
        right_key_col_names=("id",),
        condition=col("v") < col("w"),
    )
    expected = pa.table(
        {
            "id": [1, 1, 2],
            "v": [1, 9, 3],
            payload_name: [100, 200, 300],
            "w": [5, None, 5],
        }
    )
    assert joined.sort_by(payload_name).equals(expected)


@pytest.fixture
def nested_join_tables():
    return (
        pa.table({"id": [1, 2], "v": [[10], [11]]}),
        pa.table({"rid": [1, 3], "v": [[20], [21]]}),
    )


@pytest.mark.parametrize(
    "join_type,left_rows,right_rows,output_key,expected_rows",
    [
        pytest.param(JoinType.INNER, 2, 2, "id", [(1, [10], [20])], id="inner"),
        pytest.param(
            JoinType.LEFT_OUTER,
            2,
            2,
            "id",
            [(1, [10], [20]), (2, [11], None)],
            id="left_outer",
        ),
        pytest.param(
            JoinType.RIGHT_OUTER,
            2,
            2,
            "rid",
            [(1, [10], [20]), (3, None, [21])],
            id="right_outer",
        ),
        pytest.param(
            JoinType.FULL_OUTER,
            2,
            2,
            "id",
            [(1, [10], [20]), (2, [11], None), (3, None, [21])],
            id="full_outer",
        ),
        pytest.param(JoinType.INNER, 0, 2, "id", [], id="inner_empty_left"),
        pytest.param(JoinType.INNER, 2, 0, "id", [], id="inner_empty_right"),
        pytest.param(
            JoinType.LEFT_OUTER,
            2,
            0,
            "id",
            [(1, [10], None), (2, [11], None)],
            id="left_outer_empty_right",
        ),
        pytest.param(
            JoinType.RIGHT_OUTER,
            0,
            2,
            "rid",
            [(1, None, [20]), (3, None, [21])],
            id="right_outer_empty_left",
        ),
        pytest.param(
            JoinType.FULL_OUTER,
            0,
            2,
            "id",
            [(1, None, [20]), (3, None, [21])],
            id="full_outer_empty_left",
        ),
        pytest.param(
            JoinType.FULL_OUTER,
            2,
            0,
            "id",
            [(1, [10], None), (2, [11], None)],
            id="full_outer_empty_right",
        ),
    ],
)
def test_join_tables_deferred_payload_with_asymmetric_keys(
    nested_join_tables, join_type, left_rows, right_rows, output_key, expected_rows
):
    left, right = nested_join_tables
    kwargs = dict(
        join_type=join_type,
        left_key_col_names=("id",),
        right_key_col_names=("rid",),
        left_columns_suffix="_l",
        right_columns_suffix="_r",
    )
    joined = join_tables(left.slice(0, left_rows), right.slice(0, right_rows), **kwargs)
    schema = pa.schema(
        [
            (output_key, pa.int64()),
            ("v_l", pa.list_(pa.int64())),
            ("v_r", pa.list_(pa.int64())),
        ]
    )
    expected = pa.Table.from_pylist(
        [dict(zip(schema.names, row)) for row in expected_rows], schema=schema
    )
    assert joined.sort_by(output_key).equals(expected)
    assert join_tables(left.slice(0, 0), right.slice(0, 0), **kwargs).schema == schema


@dataclass(frozen=True, repr=False, eq=False)
class _SchemaInput(LogicalOperator):
    schema: pa.Schema

    def infer_schema(self):
        return self.schema


@pytest.fixture
def make_logical_join():
    def make_join(
        left_schema,
        right_schema,
        *,
        left_on=("id",),
        right_on=("id",),
        left_suffix="_l",
        right_suffix="_r"
    ):
        return Join(
            _SchemaInput(left_schema),
            _SchemaInput(right_schema),
            join_type=JoinType.INNER,
            left_key_columns=left_on,
            right_key_columns=right_on,
            num_partitions=1,
            left_columns_suffix=left_suffix,
            right_columns_suffix=right_suffix,
        )

    return make_join


def test_join_tables_explicit_suffix_allows_payload_filter_pushdown(make_logical_join):
    join = make_logical_join(
        pa.schema([("id", pa.int64()), ("v", pa.list_(pa.int64()))]),
        pa.schema([("id", pa.int64()), ("v", pa.int64())]),
    )
    filtered = Filter(input_dependencies=[join], predicate_expr=col("v_r") == 20)
    plan = PredicatePushdown().apply(LogicalPlan(filtered, DataContext.get_current()))

    assert isinstance(plan.dag, Join)
    left, right = plan.dag.input_dependencies
    assert left is join.input_dependencies[0]
    assert isinstance(right, Filter)
    assert right.predicate_expr is not None
    assert right.predicate_expr.structurally_equals(col("v") == 20)
    # Keeping both original v columns preserves the requested suffix.
    assert join.required_input_columns({"v_r"}) == [{"id", "v"}, {"id", "v"}]


def test_join_tables_fallback_suffix_declines_pushdown(make_logical_join):
    join = make_logical_join(
        pa.schema([("id", pa.int64()), ("v", pa.list_(pa.int64()))]),
        pa.schema([("id", pa.int64()), ("v", pa.int64())]),
        left_suffix="_x",
        right_suffix="_x",
    )
    predicate = col("v_x_x") == 20
    filtered = Filter(input_dependencies=[join], predicate_expr=predicate)
    plan = PredicatePushdown().apply(LogicalPlan(filtered, DataContext.get_current()))

    # Until the logical mapping tracks the second suffix, retain the filter
    # and both complete inputs rather than binding it to the wrong column.
    assert isinstance(plan.dag, Filter)
    assert plan.dag.predicate_expr is not None
    assert plan.dag.predicate_expr.structurally_equals(predicate)
    assert plan.dag.input_dependencies == [join]
    assert join.required_input_columns({"v_x_x"}) is None


def test_join_tables_reused_coalesced_key_declines_filter_pushdown(make_logical_join):
    join = make_logical_join(
        pa.schema([("k", pa.int64()), ("f", pa.list_(pa.int64()))]),
        pa.schema([("f_l_r", pa.int64()), ("f", pa.int64()), ("f_l", pa.int64())]),
        left_on=("k",),
        right_on=("f_l_r",),
    )
    predicate = col("f_l_r") == 100
    filtered = Filter(input_dependencies=[join], predicate_expr=predicate)
    plan = PredicatePushdown().apply(LogicalPlan(filtered, DataContext.get_current()))

    # f_l_r is now a payload name, so it must not filter the old right key.
    assert isinstance(plan.dag, Filter)
    assert plan.dag.predicate_expr is not None
    assert plan.dag.predicate_expr.structurally_equals(predicate)
    assert plan.dag.input_dependencies == [join]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
