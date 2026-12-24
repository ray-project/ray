"""Integration tests for ``LogicalOperator.infer_schema()`` (Phase 1).

Asserts that ``Dataset.schema()`` resolves the output schema **without**
falling back to a ``limit(1)`` execution for every non-UDF chain. UDF
chains (``map``, ``map_batches``, ``flat_map``) correctly return ``None``.

The headline guarantee is verified by calling ``ds.schema(fetch_if_missing=False)``
through the public API: this disables the ``limit(1)`` fallback in
``_base_schema``, so a non-``None`` return proves the static
``LogicalOperator.infer_schema()`` path resolved the schema without
materializing any blocks.
"""

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.logical.operators import Aggregate, Project
from ray.data._internal.logical.rules import ProjectionPushdown
from ray.data._internal.util import rows_same
from ray.data.aggregate import (
    AggregateFnV2,
    AsList,
    Count,
    CountDistinct,
    Max,
    Mean,
    Min,
    MissingValuePercentage,
    Quantile,
    Sum,
    Unique,
    ZeroPercentage,
)
from ray.data.block import BlockAccessor
from ray.data.expressions import col, lit, star
from ray.data.tests.conftest import *  # noqa: F401,F403
from ray.data.tests.util import assert_exprs_equal


@pytest.fixture(scope="module")
def parquet_path(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("infer_schema")
    table = pa.table(
        {
            "a": pa.array([1, 2, 3, 4, 5], type=pa.int32()),
            "b": pa.array([1.0, 2.0, 3.0, 4.0, 5.0], type=pa.float32()),
            "k": pa.array(["x", "x", "y", "y", "z"], type=pa.string()),
        }
    )
    pq.write_table(table, tmp / "data.parquet")
    return tmp


def _static_schema(ds: ray.data.Dataset) -> pa.Schema:
    """Return the dataset's schema via the static path only.

    ``fetch_if_missing=False`` disables ``_base_schema``'s ``limit(1)``
    fallback, so a non-``None`` return proves the chain's
    ``infer_schema()`` resolved without materializing any blocks. Returns
    ``None`` if the static path failed.
    """
    schema = ds.schema(fetch_if_missing=False)
    return None if schema is None else schema.base_schema


class TestSourceAndPassthroughs:
    def test_read_parquet(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = ray.data.read_parquet(str(parquet_path))
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("a", pa.int32()),
                pa.field("b", pa.float32()),
                pa.field("k", pa.string()),
            ]
        )

    def test_filter_with_expr_passthrough(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        ds = ray.data.read_parquet(str(parquet_path)).filter(expr=col("a") > 0)
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("a", pa.int32()),
                pa.field("b", pa.float32()),
                pa.field("k", pa.string()),
            ]
        )

    def test_filter_with_fn_passthrough(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        # Filter with a callable still preserves the input schema.
        ds = ray.data.read_parquet(str(parquet_path)).filter(lambda row: row["a"] > 0)
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("a", pa.int32()),
                pa.field("b", pa.float32()),
                pa.field("k", pa.string()),
            ]
        )

    def test_limit_passthrough(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = ray.data.read_parquet(str(parquet_path)).limit(2)
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("a", pa.int32()),
                pa.field("b", pa.float32()),
                pa.field("k", pa.string()),
            ]
        )

    def test_sort_passthrough(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = ray.data.read_parquet(str(parquet_path)).sort("a")
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("a", pa.int32()),
                pa.field("b", pa.float32()),
                pa.field("k", pa.string()),
            ]
        )


class TestProject:
    def test_select_columns(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = ray.data.read_parquet(str(parquet_path)).select_columns(["a", "b"])
        assert _static_schema(ds) == pa.schema(
            [pa.field("a", pa.int32()), pa.field("b", pa.float32())]
        )

    def test_with_column(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = ray.data.read_parquet(str(parquet_path)).with_column(
            "s", col("a") + col("b")
        )
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("a", pa.int32()),
                pa.field("b", pa.float32()),
                pa.field("k", pa.string()),
                pa.field("s", pa.float32()),
            ]
        )

    def test_rename_columns(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = ray.data.read_parquet(str(parquet_path)).rename_columns({"a": "x"})
        # Renamed columns occupy the source column's position so the static
        # schema matches the materialized column order.
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("x", pa.int32()),
                pa.field("b", pa.float32()),
                pa.field("k", pa.string()),
            ]
        )

    def test_with_column_chain(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .with_column("s", col("a") + col("b"))
            .with_column("d", col("s") * lit(2.0))
        )
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("a", pa.int32()),
                pa.field("b", pa.float32()),
                pa.field("k", pa.string()),
                pa.field("s", pa.float32()),
                pa.field("d", pa.float64()),
            ]
        )


class TestDropColumns:
    """Phase 3: ``Dataset.drop_columns`` reshapes into a ``Project`` over
    the surviving columns when the input schema is known, so the typed
    chain stays intact through it."""

    def test_drop_columns_static_schema(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        ds = ray.data.read_parquet(str(parquet_path)).drop_columns(["b"])
        # Reshaped to a ``Project`` (not a UDF ``MapBatches``), so the
        # typed schema chain survives.
        assert isinstance(ds._logical_plan.dag, Project)
        assert _static_schema(ds) == pa.schema(
            [pa.field("a", pa.int32()), pa.field("k", pa.string())]
        )

    def test_drop_columns_missing_raises_eagerly(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        ds = ray.data.read_parquet(str(parquet_path))
        with pytest.raises(KeyError, match="not found in dataset schema"):
            ds.drop_columns(["does_not_exist"])

    def test_drop_columns_after_map_batches_falls_back(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        # Input schema is unknown downstream of ``map_batches``, so the
        # implementation falls back to a ``MapBatches`` closure and the
        # typed-chain guarantee no longer holds.
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .map_batches(lambda b: b)
            .drop_columns(["b"])
        )
        assert ds.schema(fetch_if_missing=False) is None


class TestAggregate:
    @pytest.mark.parametrize(
        "aggs,expected,suffixed_column",
        [
            pytest.param(
                [Quantile("a", q=0.25), Quantile("a", q=0.75)],
                pa.table(
                    {
                        "k": ["x", "y", "z"],
                        "quantile(a)": [1.25, 3.25, 5.0],
                        "quantile(a)_2": [1.75, 3.75, 5.0],
                    }
                ),
                "quantile(a)_2",
                id="duplicate_default_names",
            ),
            pytest.param(
                [
                    Sum("a", alias_name="a"),
                    Max("a", alias_name="a_2"),
                    Min("a", alias_name="a"),
                ],
                pa.table(
                    {
                        "k": ["x", "y", "z"],
                        "a": [3, 7, 5],
                        "a_2": pa.array([2, 4, 5], type=pa.int32()),
                        "a_3": pa.array([1, 3, 5], type=pa.int32()),
                    }
                ),
                "a_2",
                id="explicit_collision_chain",
            ),
        ],
    )
    def test_resolved_names_in_schema_and_consumers(
        self,
        ray_start_regular_shared_2_cpus,
        parquet_path,
        aggs,
        expected,
        suffixed_column,
    ):
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .groupby("k", num_partitions=2)
            .aggregate(*aggs)
        )
        assert _static_schema(ds) == expected.schema
        expected_df = expected.to_pandas()
        assert rows_same(
            ds.with_column("new", lit(1)).to_pandas(), expected_df.assign(new=1)
        )
        assert rows_same(
            ds.drop_columns([suffixed_column]).to_pandas(),
            expected_df.drop(columns=[suffixed_column]),
        )

        selected = ds.select_columns([suffixed_column])
        optimized = ProjectionPushdown().apply(selected._logical_plan)
        aggregate = next(
            op for op in optimized.dag.post_order_iter() if isinstance(op, Aggregate)
        )
        # The suffix must be recognized so pruning can remove the unused b column.
        assert aggregate.input_dependencies[0].infer_schema() == pa.schema(
            [("a", pa.int32()), ("k", pa.string())]
        )
        assert rows_same(selected.to_pandas(), expected_df[[suffixed_column]])

    @pytest.mark.parametrize(
        "keys,aggs,expected",
        [
            pytest.param(
                ["k", "a"],
                [Count(alias_name="k")],
                pa.table(
                    {
                        "k": pa.array([1] * 5, type=pa.int64()),
                        "a": pa.array([1, 2, 3, 4, 5], type=pa.int32()),
                    },
                    schema=pa.schema(
                        [
                            pa.field("k", pa.int64(), nullable=False),
                            pa.field("a", pa.int32()),
                        ]
                    ),
                ),
                id="direct_key_overwrite",
            ),
            pytest.param(
                ["k", "a_2"],
                [Count(alias_name="a"), Count(alias_name="a")],
                pa.table(
                    {"k": ["x", "x", "y", "y", "z"], "a_2": [1] * 5, "a": [1] * 5},
                    schema=pa.schema(
                        [
                            pa.field("k", pa.string()),
                            pa.field("a_2", pa.int64(), nullable=False),
                            pa.field("a", pa.int64(), nullable=False),
                        ]
                    ),
                ),
                id="suffixed_key_overwrite",
            ),
        ],
    )
    def test_key_overwrite_preserves_field_order(
        self, ray_start_regular_shared_2_cpus, parquet_path, keys, aggs, expected
    ):
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .with_column("a_2", col("a"))
            .groupby(keys, num_partitions=2)
            .aggregate(*aggs)
        )
        assert _static_schema(ds) == expected.schema
        assert rows_same(ds.to_pandas(), expected.to_pandas())

    def test_whole_row_aggregation_keeps_input_columns(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        class WholeRowSum(AggregateFnV2):
            def __init__(self):
                super().__init__(
                    "total", zero_factory=lambda: 0, on=None, ignore_nulls=True
                )

            def aggregate_block(self, block):
                return BlockAccessor.for_block(block).sum("b", ignore_nulls=True)

            def combine(self, current_accumulator, new):
                return current_accumulator + new

            def output_field(self, input_schema):
                return pa.field(self.name, pa.float64())

        ds = (
            ray.data.read_parquet(str(parquet_path))
            .groupby("k", num_partitions=2)
            .aggregate(Count(alias_name="total"), WholeRowSum())
            .select_columns(["total_2"])
        )
        assert _static_schema(ds) == pa.schema([pa.field("total_2", pa.float64())])
        optimized = ProjectionPushdown().apply(ds._logical_plan)
        aggregate = next(
            op for op in optimized.dag.post_order_iter() if isinstance(op, Aggregate)
        )
        assert aggregate.input_dependencies[0].infer_schema() == pa.schema(
            [("a", pa.int32()), ("b", pa.float32()), ("k", pa.string())]
        )
        assert rows_same(ds.to_pandas(), pd.DataFrame({"total_2": [3.0, 7.0, 5.0]}))

    def test_groupby_multi_aggs(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .groupby("k")
            .aggregate(Sum("a"), Mean("b"), Count("a"), Max("a"), Min("a"))
        )
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("k", pa.string()),
                pa.field("sum(a)", pa.int64()),
                pa.field("mean(b)", pa.float64()),
                pa.field("count(a)", pa.int64(), nullable=False),
                pa.field("max(a)", pa.int32()),
                pa.field("min(a)", pa.int32()),
            ]
        )

    def test_groupby_multi_key(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .groupby(["k", "a"])
            .aggregate(Count("b"))
        )
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("k", pa.string()),
                pa.field("a", pa.int32()),
                pa.field("count(b)", pa.int64(), nullable=False),
            ]
        )

    def test_groupby_then_sort(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .groupby("k")
            .aggregate(Sum("a"))
            .sort("k")
        )
        assert _static_schema(ds) == pa.schema(
            [pa.field("k", pa.string()), pa.field("sum(a)", pa.int64())]
        )

    def test_groupby_list_and_percentage_aggs(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .groupby("k")
            .aggregate(
                CountDistinct("a"),
                Unique("a"),
                AsList("b"),
                Quantile("a", q=0.5),
                MissingValuePercentage("a"),
                ZeroPercentage("b"),
            )
        )
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("k", pa.string()),
                pa.field("count_distinct(a)", pa.int64(), nullable=False),
                pa.field("unique(a)", pa.list_(pa.int32())),
                pa.field("list(b)", pa.list_(pa.float32())),
                pa.field("quantile(a)", pa.float64()),
                pa.field("missing_pct(a)", pa.float64()),
                pa.field("zero_pct(b)", pa.float64()),
            ]
        )

    def test_quantile_on_string_falls_back(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        # ``pc.quantile`` has no kernel for strings, so the aggregator can't
        # declare its output type and the whole chain falls back.
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .groupby("k")
            .aggregate(Quantile("k", q=0.5))
        )
        assert ds.schema(fetch_if_missing=False) is None

    def test_unique_on_list_column_falls_back(self, ray_start_regular_shared_2_cpus):
        # ``Unique`` over a nested column is computed by polars, which rewrites
        # ``list`` to ``large_list``, so its output type isn't declared.
        # ``AsList`` keeps the input type verbatim and stays resolvable.
        table = pa.table(
            {
                "k": ["x", "y"],
                "l": pa.array([[1, 2], [3]], type=pa.list_(pa.int16())),
            }
        )
        unique_ds = ray.data.from_arrow(table).groupby("k").aggregate(Unique("l"))
        assert unique_ds.schema(fetch_if_missing=False) is None

        as_list_ds = ray.data.from_arrow(table).groupby("k").aggregate(AsList("l"))
        assert _static_schema(as_list_ds) == pa.schema(
            [
                pa.field("k", pa.string()),
                pa.field("list(l)", pa.list_(pa.list_(pa.int16()))),
            ]
        )


class TestNAry:
    def test_union(self, ray_start_regular_shared_2_cpus, parquet_path):
        # Disjoint-but-overlapping column sets exercise the schema
        # unification: ``a`` only in the first input, ``k`` only in the
        # second, ``b`` shared. The output is the merged superset.
        ds_a = ray.data.read_parquet(str(parquet_path)).select_columns(["a", "b"])
        ds_b = ray.data.read_parquet(str(parquet_path)).select_columns(["b", "k"])
        ds = ds_a.union(ds_b)
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("a", pa.int32()),
                pa.field("b", pa.float32()),
                pa.field("k", pa.string()),
            ]
        )

    def test_zip_disjoint_columns(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds_a = ray.data.read_parquet(str(parquet_path)).select_columns(["a"])
        ds_b = ray.data.read_parquet(str(parquet_path)).select_columns(["b"])
        ds = ds_a.zip(ds_b)
        assert _static_schema(ds) == pa.schema(
            [pa.field("a", pa.int32()), pa.field("b", pa.float32())]
        )

    def test_zip_overlapping_columns_get_suffixed(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        # When both inputs have a column named "a", the second input's
        # column is renamed to "a_1" to match runtime ``_zip`` behavior.
        ds_a = ray.data.read_parquet(str(parquet_path)).select_columns(["a"])
        ds_b = ray.data.read_parquet(str(parquet_path)).select_columns(["a"])
        ds = ds_a.zip(ds_b)
        assert _static_schema(ds) == pa.schema(
            [pa.field("a", pa.int32()), pa.field("a_1", pa.int32())]
        )

    def test_union_incompatible_column_types_returns_none(
        self, ray_start_regular_shared_2_cpus, tmp_path
    ):
        # Same column name, irreconcilable types: ``infer_schema`` must
        # return None (and ``Dataset.schema(fetch_if_missing=False)`` along
        # with it), not surface an ArrowTypeError from unify_schemas.
        a_path = tmp_path / "a.parquet"
        b_path = tmp_path / "b.parquet"
        pq.write_table(pa.table({"x": pa.array([1, 2], type=pa.int32())}), a_path)
        pq.write_table(
            pa.table({"x": pa.array([[1.0], [2.0]], type=pa.list_(pa.float64()))}),
            b_path,
        )
        ds = ray.data.read_parquet(str(a_path)).union(
            ray.data.read_parquet(str(b_path))
        )
        assert ds.schema(fetch_if_missing=False) is None


class TestJoin:
    def test_inner_join(self, ray_start_regular_shared_2_cpus, tmp_path):
        left = pa.table(
            {
                "k": pa.array(["a", "b", "c"]),
                "lval": pa.array([1, 2, 3], type=pa.int32()),
            }
        )
        right = pa.table(
            {
                "k": pa.array(["a", "b", "c"]),
                "rval": pa.array([10.0, 20.0, 30.0], type=pa.float32()),
            }
        )
        l_path = tmp_path / "left.parquet"
        r_path = tmp_path / "right.parquet"
        pq.write_table(left, l_path)
        pq.write_table(right, r_path)
        ds = ray.data.read_parquet(str(l_path)).join(
            ray.data.read_parquet(str(r_path)),
            on=("k",),
            join_type="inner",
            num_partitions=2,
        )
        # Polars exports String as large_string, so join inference uses
        # that width even when the parquet inputs were pa.string().
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("k", pa.large_string()),
                pa.field("lval", pa.int32()),
                pa.field("rval", pa.float32()),
            ]
        )


class TestUDFFallback:
    def test_map_batches_returns_none(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        # The headline guarantee inverse: UDF maps return None from
        # infer_schema, so ds.schema(fetch_if_missing=False) returns None
        # (it would only return a value via the limit(1) fallback, which
        # we've disabled).
        ds = ray.data.read_parquet(str(parquet_path)).map_batches(lambda b: b)
        assert ds.schema(fetch_if_missing=False) is None

    def test_select_after_map_batches_also_returns_none(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        # The transitive break: anything downstream of a UDF can't infer
        # schema either.
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .map_batches(lambda b: b)
            .select_columns(["a"])
        )
        assert ds.schema(fetch_if_missing=False) is None


class TestEndToEndStaticResolution:
    """The headline Phase 1 guarantee: a complex non-UDF chain resolves
    via ``Dataset.schema()`` without triggering the ``limit(1)`` fallback.

    The check is:
    - ``ds.schema(fetch_if_missing=False)`` returns the expected schema.
      Because ``fetch_if_missing=False`` disables the ``limit(1)``
      fallback in ``_base_schema``, a non-``None`` return proves that
      ``LogicalOperator.infer_schema()`` resolved the schema statically.
    """

    def test_complex_typed_chain(self, ray_start_regular_shared_2_cpus, parquet_path):
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .filter(expr=col("a") > 0)
            .select_columns(["a", "b", "k"])
            .with_column("s", col("a") + col("b"))
            .groupby("k")
            .aggregate(Sum("a"), Mean("b"))
            .sort("k")
        )
        assert _static_schema(ds) == pa.schema(
            [
                pa.field("k", pa.string()),
                pa.field("sum(a)", pa.int64()),
                pa.field("mean(b)", pa.float64()),
            ]
        )


class TestEagerStarExpansion:
    """``Project.__post_init__`` should expand ``StarExpr`` to
    explicit ``col()`` references when the input schema is known, so
    downstream optimizer rules never see ``StarExpr`` on typed chains."""

    def test_with_column_expands_star(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        ds = ray.data.read_parquet(str(parquet_path)).with_column(
            "new", col("a") + lit(10)
        )
        project = ds._logical_plan.dag
        assert isinstance(project, Project)
        # Star expanded to explicit input cols + the new aliased expr; no
        # ``StarExpr`` remains on this typed chain.
        assert_exprs_equal(
            project.exprs,
            [col("a"), col("b"), col("k"), (col("a") + lit(10)).alias("new")],
        )

    def test_rename_columns_expands_star(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        ds = ray.data.read_parquet(str(parquet_path)).rename_columns({"a": "A"})
        project = ds._logical_plan.dag
        assert isinstance(project, Project)
        # The rename AliasExpr substitutes for its source column "a" *in
        # place* (position preserved), matching runtime ``eval_projection``
        # / ``exprlist_to_fields`` ordering.
        assert_exprs_equal(project.exprs, [col("a")._rename("A"), col("b"), col("k")])

    def test_udf_chain_preserves_star(
        self, ray_start_regular_shared_2_cpus, parquet_path
    ):
        # Input schema is unknown after map_batches, so StarExpr must
        # stay for runtime ``eval_projection`` to expand per-block.
        ds = (
            ray.data.read_parquet(str(parquet_path))
            .map_batches(lambda b: b)
            .with_column("new", col("a") + lit(10))
        )
        project = ds._logical_plan.dag
        assert isinstance(project, Project)
        assert_exprs_equal(project.exprs, [star(), (col("a") + lit(10)).alias("new")])


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main([__file__, "-xvs"]))
