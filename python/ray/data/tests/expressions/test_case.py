"""Integration tests for CASE expressions built with ``when(...).otherwise(...)``."""

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.logical.interfaces import (
    LogicalOperatorSupportsProjectionPushdown,
    LogicalPlan,
)
from ray.data._internal.logical.optimizers import LogicalOptimizer
from ray.data._internal.util import rows_same
from ray.data.expressions import col, when
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa

TABLE = pa.table(
    {
        "score": pa.array([95, None, 72, 40]),
        "bonus": pa.array([True, None, False, True]),
    }
)

MAKE_DS = [
    pytest.param(lambda: ray.data.from_arrow(TABLE), id="arrow"),
    pytest.param(lambda: ray.data.from_pandas(TABLE.to_pandas()), id="pandas"),
]


@pytest.mark.parametrize("make_ds", MAKE_DS)
def test_with_column(ray_start_regular_shared, make_ds):
    grade = (
        when(col("score") >= 90, "A")
        .when(col("bonus"), "B")
        .when(col("score") >= 70, "C")
        .otherwise(None)
    )

    actual = make_ds().with_column("grade", grade).to_pandas()

    expected = TABLE.to_pandas().assign(grade=["A", None, "C", "B"])
    assert rows_same(actual, expected)


@pytest.mark.parametrize("make_ds", MAKE_DS)
def test_filter(ray_start_regular_shared, make_ds):
    passed = when(col("bonus"), col("score") >= 40).otherwise(col("score") >= 90)

    actual = make_ds().filter(expr=passed).to_pandas()

    assert rows_same(actual, TABLE.take([0, 3]).to_pandas())


@pytest.mark.parametrize(
    "call,value,match",
    [
        pytest.param(
            lambda ds, e: ds.with_column("x", e),
            when(col("id") > 0, 1),
            r"\.otherwise\(",
            id="with_column",
        ),
        pytest.param(
            lambda ds, e: ds.with_columns({"x": e}),
            when(col("id") > 0, 1),
            r"\.otherwise\(",
            id="with_columns",
        ),
        pytest.param(
            lambda ds, e: ds.filter(expr=e),
            when(col("id") > 0, True),
            r"\.otherwise\(",
            id="filter",
        ),
        pytest.param(
            lambda ds, e: ds.groupby("id").with_column("x", e),
            when(col("id") > 0, 1),
            r"\.otherwise\(",
            id="groupby_with_column",
        ),
        pytest.param(
            lambda ds, e: ds.with_column("x", e),
            "id",
            "expects an expression, got str",
            id="not_an_expression",
        ),
    ],
)
def test_rejects_unfinished_when(ray_start_regular_shared, call, value, match):
    with pytest.raises(TypeError, match=match):
        call(ray.data.range(1), value)


def test_schema_is_known_before_execution(ray_start_regular_shared):
    ds = ray.data.from_arrow(TABLE).with_column(
        "points", when(col("bonus"), col("score")).otherwise(0.5)
    )

    planned = ds.schema(fetch_if_missing=False)

    assert planned.types == ds.materialize().schema().types
    assert planned.types == [pa.int64(), pa.bool_(), pa.float64()]


@pytest.mark.parametrize(
    "make_ds,expected",
    [
        pytest.param(
            lambda: ray.data.from_arrow(pa.table({"x": pa.array([], pa.int64())})),
            [],
            id="empty",
        ),
        pytest.param(
            lambda: ray.data.from_items([{"x": None}, {"x": None}]),
            [{"x": None, "sign": "neg"}, {"x": None, "sign": "neg"}],
            id="all_null",
        ),
    ],
)
def test_empty_and_all_null(ray_start_regular_shared, make_ds, expected):
    sign = when(col("x") > 0, "pos").otherwise("neg")

    assert make_ds().with_column("sign", sign).take_all() == expected


def test_read_keeps_columns_case_uses(ray_start_regular_shared, tmp_path):
    pq.write_table(
        pa.table({"a": [1, -1], "b": ["x", "y"], "unused": [0, 0]}),
        tmp_path / "data.parquet",
    )
    ds = (
        ray.data.read_parquet(str(tmp_path))
        .with_column("c", when(col("a") > 0, col("b")).otherwise("neg"))
        .select_columns(["c"])
    )

    plan = LogicalOptimizer().optimize(ds._logical_plan)
    assert isinstance(plan, LogicalPlan)
    (read,) = [
        op
        for op in plan.dag.post_order_iter()
        if isinstance(op, LogicalOperatorSupportsProjectionPushdown)
    ]

    assert read.infer_schema() == pa.schema([("a", pa.int64()), ("b", pa.string())])
    assert rows_same(ds.to_pandas(), pd.DataFrame({"c": ["x", "neg"]}))


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
