import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.logical.operators import Expect
from ray.data._internal.logical.optimizers import LogicalOptimizer
from ray.data._internal.util import rows_same
from ray.data.datatype import DataType
from ray.data.exceptions import DataQualityError
from ray.data.expressions import col, udf
from ray.tests.conftest import *  # noqa


@udf(return_dtype=DataType.from_arrow(pa.bool_()))
def is_even(x):
    return pc.equal(pc.bit_wise_and(x, 1), 0)


@pytest.mark.parametrize(
    "make_ds",
    [
        pytest.param(
            lambda: ray.data.from_items(
                [{"amount": 10}, {"amount": 0}], override_num_blocks=1
            ),
            id="arrow",
        ),
        pytest.param(
            lambda: ray.data.from_pandas(pd.DataFrame({"amount": [10, 0]})),
            id="pandas",
        ),
    ],
)
def test_expect_passes_rows_through(ray_start_regular_shared, make_ds):
    actual = make_ds().expect(col("amount") >= 0).to_pandas()
    assert rows_same(actual, pd.DataFrame({"amount": [10, 0]}))


@pytest.mark.parametrize(
    "make_ds,rule,match",
    [
        pytest.param(
            lambda: ray.data.from_items(
                [{"amount": 10}, {"amount": -1}], override_num_blocks=1
            ),
            col("amount") >= 0,
            r"1 of 2 rows in a block don't satisfy Dataset.expect\(col\('amount'\) >= 0\)",
            id="false",
        ),
        pytest.param(
            lambda: ray.data.from_items(
                [{"amount": 10}, {"amount": None}], override_num_blocks=1
            ),
            col("amount") >= 0,
            r"1 of 2 rows",
            id="null",
        ),
        pytest.param(
            lambda: ray.data.from_pandas(pd.DataFrame({"amount": [10, None]})),
            col("amount") >= 0,
            r"1 of 2 rows",
            id="pandas_null",
        ),
        pytest.param(
            lambda: ray.data.range(4, override_num_blocks=1),
            # pyrefly: ignore[not-callable]  # @udf mis-annotates the decorated
            # function as UDFExpr; it is a callable producing UDFExpr.
            is_even(col("id")),
            r"2 of 4 rows in a block don't satisfy Dataset.expect\(is_even\(col\('id'\)\)\)",
            id="udf",
        ),
    ],
)
def test_expect_raises_on_failing_rows(ray_start_regular_shared, make_ds, rule, match):
    with pytest.raises(DataQualityError, match=match):
        make_ds().expect(rule).materialize()


def test_expect_checks_rows_on_count(ray_start_regular_shared):
    # from_items knows its row count, so count() must not answer from
    # metadata and skip the check.
    ds = ray.data.from_items([{"amount": -1}]).expect(col("amount") >= 0)
    with pytest.raises(DataQualityError):
        ds.count()


def test_expect_checks_each_chained_rule(ray_start_regular_shared):
    ds = ray.data.range(10).expect(col("id") >= 0).expect(col("id") < 5)
    with pytest.raises(DataQualityError, match=r"col\('id'\) < 5"):
        ds.materialize()


def test_expect_passes_empty_blocks(ray_start_regular_shared):
    ds = ray.data.range(10).filter(expr=col("id") < 0).expect(col("id") > 100)
    assert ds.take_all() == []


def test_expect_ignores_max_errored_blocks(
    ray_start_regular_shared, restore_data_context
):
    restore_data_context.max_errored_blocks = -1
    ds = ray.data.range(10).expect(col("id") < 5)
    with pytest.raises(DataQualityError):
        ds.materialize()


def test_expect_rejects_non_boolean_expression(ray_start_regular_shared):
    ds = ray.data.range(10).expect(col("id") + 1)
    with pytest.raises(TypeError, match="boolean column"):
        ds.materialize()


@udf(return_dtype=DataType.from_arrow(pa.bool_()))
class IsPositive:
    def __call__(self, x):
        return pc.greater(x, 0)


@pytest.mark.parametrize(
    "rule,error",
    [
        pytest.param("id > 0", TypeError, id="string"),
        pytest.param(IsPositive()(col("id")), ValueError, id="callable_class_udf"),
    ],
)
def test_expect_rejects_unsupported_rule(ray_start_regular_shared, rule, error):
    with pytest.raises(error):
        ray.data.range(10).expect(rule)


def test_expect_keeps_projection_pushdown(ray_start_regular_shared, tmp_path):
    pq.write_table(
        pa.table({"a": [1, 2], "b": [3, 4], "c": [5, 6]}), tmp_path / "t.parquet"
    )
    ds = ray.data.read_parquet(str(tmp_path)).expect(col("a") > 0)
    ds = ds.select_columns(["b"])

    op = LogicalOptimizer().optimize(ds._logical_plan).dag
    while not isinstance(op, Expect):
        op = op.input_dependencies[0]
    schema = op.input_dependencies[0].infer_schema()
    assert schema is not None and set(schema.names) == {"a", "b"}
    assert rows_same(ds.to_pandas(), pd.DataFrame({"b": [3, 4]}))


def test_expect_checks_rows_a_later_filter_drops(ray_start_regular_shared, tmp_path):
    # Predicate pushdown must not move the filter below the check, or into the
    # read, where the row that breaks the rule would never be checked.
    pq.write_table(pa.table({"a": [1, -1], "b": [10, 0]}), tmp_path / "t.parquet")
    ds = ray.data.read_parquet(str(tmp_path)).expect(col("a") > 0)
    ds = ds.filter(expr=col("b") > 5)
    with pytest.raises(DataQualityError):
        ds.materialize()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
