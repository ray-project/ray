from decimal import Decimal
from typing import Callable, List, Optional

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

import ray
from ray.data._internal.execution.operators.hash_aggregate_v2 import (
    PartialAggMode,
    PartialAggPolicy,
    _make_partial_aggregating_block_fn,
    _make_partial_state_transformer,
)
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan
from ray.data._internal.logical.operators import (
    Aggregate,
    AggregateMode,
    Join,
    JoinSide,
    PartialAggregate,
)
from ray.data._internal.logical.optimizers import (
    LogicalOptimizer,
    get_execution_plan,
)
from ray.data._internal.logical.rules import EagerAggregation
from ray.data.aggregate import (
    AbsMax,
    AggregateFn,
    AsList,
    Count,
    Max,
    Mean,
    Min,
    MissingValuePercentage,
    Sum,
    ZeroPercentage,
)
from ray.data.context import DataContext, ShuffleStrategy
from ray.data.dataset import Dataset
from ray.data.expressions import col, random
from ray.data.tests.conftest import *  # noqa: F401, F403
from ray.tests.conftest import *  # noqa: F401, F403

NUM_PARTITIONS = 4
NUM_ORDERS = 60
NUM_LINES = 600
GROUP_KEYS = ["o_key", "o_date", "o_prio"]
REVENUE = col("l_price") * (1 - col("l_disc"))


ALL_SUPPORTED_AGGS = (
    Sum(on="revenue"),
    Mean(on="revenue"),
    Count(),
    Count(on="revenue", ignore_nulls=True, alias_name="non_null"),
    Min(on="revenue"),
    Max(on="revenue"),
    Sum(on="revenue", ignore_nulls=False, alias_name="strict_sum"),
    MissingValuePercentage(on="revenue"),
    ZeroPercentage(on="revenue"),
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest.fixture
def shuffle_v2(ray_start_2_cpus_shared, restore_data_context):
    ctx = DataContext.get_current()
    ctx.shuffle_strategy = ShuffleStrategy.SHUFFLE_V2
    # One map task per block, so partitions get several shards.
    ctx.shuffle_input_batch_bytes = 0
    yield ctx


def _from_table(table: pa.Table, num_blocks: int = 6) -> Dataset:
    """Arrow blocks whose schema is known at plan time, like a Parquet read."""
    chunks = np.array_split(np.arange(table.num_rows), num_blocks)
    return ray.data.from_arrow([table.take(idx) for idx in chunks])


def _orders_table() -> pa.Table:
    keys = np.arange(NUM_ORDERS)
    return pa.table({"o_key": keys, "o_date": keys % 7, "o_prio": keys % 3})


def _lineitem_table() -> pa.Table:
    """Five lines per key on average, in no key order, so a key's lines are
    spread over the blocks. Half of the keys have no order, and some prices
    are null."""
    rng = np.random.default_rng(0)
    return pa.table(
        {
            "l_key": rng.integers(0, 2 * NUM_ORDERS, NUM_LINES),
            "l_price": pa.array(
                rng.integers(0, 100, NUM_LINES).astype(np.float64),
                mask=rng.random(NUM_LINES) < 0.1,
            ),
            "l_disc": rng.integers(0, 4, NUM_LINES) / 4,
            "l_flag": rng.integers(0, 3, NUM_LINES),
        }
    )


def _orders() -> Dataset:
    return _from_table(_orders_table())


def _lineitem() -> Dataset:
    return _from_table(_lineitem_table())


def _join(
    left: Optional[Dataset] = None,
    right: Optional[Dataset] = None,
    join_type: str = "inner",
) -> Dataset:
    """Orders joined to their lines on ``o_key = l_key``, as in TPC-H q3."""
    return (_orders() if left is None else left).join(
        _lineitem() if right is None else right,
        join_type=join_type,
        num_partitions=NUM_PARTITIONS,
        on=("o_key",),
        right_on=("l_key",),
    )


def _join_with_dup(right_suffix: Optional[str] = "_r") -> Dataset:
    """Both inputs have a column named ``dup``, which gets a suffix."""
    return (
        _orders()
        .with_column("dup", col("o_date"))
        .join(
            _lineitem().with_column("dup", col("l_flag")),
            join_type="inner",
            num_partitions=NUM_PARTITIONS,
            on=("o_key",),
            right_on=("l_key",),
            left_suffix="_l",
            right_suffix=right_suffix,
        )
    )


def _sparse_lineitem(columns: List[str], missing: str) -> Dataset:
    """Two blocks with ``columns``, the second one without ``missing``."""
    table = _lineitem_table().select(columns)
    return ray.data.from_arrow(
        [table.slice(0, 300), table.slice(300).drop_columns([missing])]
    )


def _decimal_lineitem() -> Dataset:
    """Two blocks whose prices have different scales. Materialized, so the
    schema known at plan time is the first block's only."""
    prices = [[Decimal("1.5"), Decimal("2.5")], [Decimal("1.25"), Decimal("4.75")]]
    return ray.data.from_arrow(
        [pa.table({"l_key": [0, 1], "l_price": block}) for block in prices]
    ).materialize()


def _q3(*aggs: AggregateFn, num_partitions: Optional[int] = None) -> Dataset:
    """Revenue per order: the aggregation reads a column computed from the
    join's right input only."""
    aggs = aggs or (Sum(on="revenue", alias_name="revenue"),)
    return (
        _join()
        .with_column("revenue", REVENUE)
        .groupby(GROUP_KEYS, num_partitions=num_partitions)
        .aggregate(*aggs)
    )


def _column_names(op: LogicalOperator) -> List[str]:
    schema = op.infer_schema()
    assert schema is not None
    return list(schema.names)


def _optimized_dag(ds: Dataset) -> LogicalOperator:
    plan = LogicalOptimizer().optimize(ds._logical_plan)
    assert isinstance(plan, LogicalPlan)
    return plan.dag


def _physical_op_names(ds: Dataset) -> List[str]:
    physical_plan, _ = get_execution_plan(ds._logical_plan)
    return [op.name for op in physical_plan.dag.post_order_iter()]


def _partial_aggregates(ds: Dataset) -> List[PartialAggregate]:
    return [
        op
        for op in _optimized_dag(ds).post_order_iter()
        if isinstance(op, PartialAggregate)
    ]


def _without_rule(build: Callable[[], Dataset]) -> Dataset:
    """Build the baseline dataset under SHUFFLE_V2 with EagerAggregation skipped."""
    ctx = DataContext.get_current()
    previous = ctx.enable_eager_aggregation
    ctx.enable_eager_aggregation = False
    try:
        ds = build()
    finally:
        ctx.enable_eager_aggregation = previous
    assert not _partial_aggregates(ds)
    return ds


def _assert_same_result(actual: Dataset, expected: Dataset, keys: List[str]) -> None:
    """Same schema and rows. The two plans add floats in a different order, so
    values are compared with a tolerance."""
    assert actual.schema().base_schema.equals(expected.schema().base_schema)
    actual_df = actual.to_pandas().sort_values(keys).reset_index(drop=True)
    expected_df = expected.to_pandas().sort_values(keys).reset_index(drop=True)
    assert len(expected_df) > 0
    pd.testing.assert_frame_equal(actual_df, expected_df, check_exact=False)


# ---------------------------------------------------------------------------
# End to end: the rewritten query returns the same rows
# ---------------------------------------------------------------------------


def test_q3_matches_pandas(shuffle_v2):
    """Checks the rewritten plan against a result computed without Ray."""
    ds = _q3()
    assert len(_partial_aggregates(ds)) == 1

    joined = (
        _orders_table()
        .to_pandas()
        .merge(_lineitem_table().to_pandas(), left_on="o_key", right_on="l_key")
    )
    joined["revenue"] = joined["l_price"] * (1 - joined["l_disc"])
    expected = joined.groupby(GROUP_KEYS)["revenue"].sum(min_count=1).reset_index()
    actual = ds.to_pandas().sort_values(GROUP_KEYS).reset_index(drop=True)
    # Ray returns pyarrow-backed dtypes, pandas numpy ones.
    pd.testing.assert_frame_equal(
        actual, expected, check_dtype=False, check_exact=False
    )


@pytest.mark.parametrize(
    "build,keys",
    [
        # The aggregated input is the join's left one.
        pytest.param(
            lambda: _lineitem()
            .join(
                _orders(),
                on=("l_key",),
                right_on=("o_key",),
                join_type="inner",
                num_partitions=NUM_PARTITIONS,
            )
            .groupby(["l_key", "o_date"])
            .aggregate(Mean(on="l_price"), Count()),
            ["l_key", "o_date"],
            id="left_input",
        ),
        # Every order twice: each partial row joins two orders.
        pytest.param(
            lambda: _join(left=_orders().union(_orders()))
            .groupby(["o_key"])
            .aggregate(Sum(on="l_price"), Count()),
            ["o_key"],
            id="duplicate_keys_on_other_input",
        ),
        # Equi-join condition extracted into condition keys by ExtractEquiJoinKeys.
        pytest.param(
            lambda: _orders()
            .join(
                _lineitem(),
                join_type="inner",
                num_partitions=NUM_PARTITIONS,
                on=("o_key",),
                right_on=("l_key",),
                condition=(col("o_prio") == col("l_flag")),
            )
            .groupby(["o_key", "o_prio"])
            .aggregate(Sum(on="l_price"), Count()),
            ["o_key", "o_prio"],
            id="condition_equi_keys",
        ),
        # Null join keys (dropped by inner join) and an all-null group.
        pytest.param(
            lambda: _from_table(
                pa.table(
                    {
                        "o_key": pa.array([0, 1, None, 2], pa.int64()),
                        "o_date": pa.array([10, 20, 30, 40], pa.int64()),
                    }
                ),
                num_blocks=2,
            )
            .join(
                _from_table(
                    pa.table(
                        {
                            "l_key": pa.array([0, 0, 1, 1, None, None], pa.int64()),
                            "revenue": pa.array(
                                [1.0, 2.0, None, None, 5.0, 6.0], pa.float64()
                            ),
                        }
                    ),
                    num_blocks=2,
                ),
                join_type="inner",
                num_partitions=NUM_PARTITIONS,
                on=("o_key",),
                right_on=("l_key",),
            )
            .groupby(["o_key", "o_date"])
            .aggregate(*ALL_SUPPORTED_AGGS),
            ["o_key", "o_date"],
            id="null_keys_and_all_null_group",
        ),
        # Full TPC-H q3 three-way join shape: (customer ⋈ orders) ⋈ lineitem,
        # joining customer->orders on one key and orders->lineitem on another.
        pytest.param(
            lambda: _from_table(
                pa.table({"c_custkey": np.arange(4), "c_seg": np.arange(4) % 2}),
                num_blocks=2,
            )
            .join(
                _orders(),
                join_type="inner",
                num_partitions=NUM_PARTITIONS,
                on=("c_custkey",),
                right_on=("o_date",),
            )
            .join(
                _lineitem(),
                join_type="inner",
                num_partitions=NUM_PARTITIONS,
                on=("o_key",),
                right_on=("l_key",),
            )
            .with_column("revenue", REVENUE)
            .groupby(["o_key", "c_custkey", "o_prio"])
            .aggregate(Sum(on="revenue", alias_name="revenue")),
            ["o_key", "c_custkey", "o_prio"],
            id="three_way_join_q3",
        ),
        pytest.param(
            lambda: _join().groupby(["o_key"]).aggregate(Count()),
            ["o_key"],
            id="count_only",
        ),
        # Both inputs name the key alike, and it is the only column read.
        pytest.param(
            lambda: _orders()
            .rename_columns({"o_key": "key"})
            .join(
                _lineitem().rename_columns({"l_key": "key"}),
                on=("key",),
                join_type="inner",
                num_partitions=NUM_PARTITIONS,
            )
            .groupby("key")
            .aggregate(Count(on="key"), Sum(on="key")),
            ["key"],
            id="reads_shared_key",
        ),
        pytest.param(
            lambda: _join().groupby(["o_key", "l_flag"]).aggregate(Sum(on="l_flag")),
            ["o_key", "l_flag"],
            id="target_is_partial_key",
        ),
        # Both inputs have "dup", but the query doesn't use it.
        pytest.param(
            lambda: _join_with_dup().groupby(["o_key"]).aggregate(Sum(on="l_price")),
            ["o_key"],
            id="unused_suffix",
        ),
        # "dup" is the right input's here, and stays there as a key.
        pytest.param(
            lambda: _join_with_dup(right_suffix=None)
            .groupby(["o_key", "dup_l", "dup"])
            .aggregate(Sum(on="l_price")),
            ["o_key", "dup_l", "dup"],
            id="key_keeps_its_suffix",
        ),
        # A block of the aggregated input lacks the column that is aggregated,
        # read by the Project, or grouped by.
        pytest.param(
            lambda: _join(
                right=_sparse_lineitem(["l_key", "l_price"], missing="l_price")
            )
            .groupby(["o_key"])
            .aggregate(Sum(on="l_price")),
            ["o_key"],
            id="block_without_target",
        ),
        pytest.param(
            lambda: _join(
                right=_sparse_lineitem(["l_key", "l_price"], missing="l_price")
            )
            .with_column("x", col("l_price") * 2)
            .groupby(["o_key"])
            .aggregate(Sum(on="x")),
            ["o_key"],
            id="block_without_project_input",
        ),
        pytest.param(
            lambda: _join(
                right=_sparse_lineitem(["l_key", "l_price", "l_flag"], missing="l_flag")
            )
            .groupby(["o_key", "l_flag"])
            .aggregate(Sum(on="l_price")),
            ["o_key", "l_flag"],
            id="block_without_group_key",
        ),
        # Sums of blocks with different decimal scales only fit a decimal256,
        # which Polars can't join.
        pytest.param(
            lambda: _join(right=_decimal_lineitem())
            .groupby(["o_key"])
            .aggregate(Sum(on="l_price"), Mean(on="l_price")),
            ["o_key"],
            id="decimal_scales_differ",
        ),
        pytest.param(
            lambda: _join()
            .groupby(["o_key", "l_flag", "l_flag"])
            .aggregate(Sum(on="l_price")),
            ["o_key", "l_flag"],
            id="repeated_group_key",
        ),
        # The same, with the final aggregation's own shuffle.
        pytest.param(
            lambda: _join()
            .groupby(["o_key", "o_key"], num_partitions=NUM_PARTITIONS + 1)
            .aggregate(Sum(on="l_price")),
            ["o_key"],
            id="repeated_group_key_with_shuffle",
        ),
        # Repartitioning into more blocks than rows leaves blocks with no rows
        # and no columns on the aggregated input.
        pytest.param(
            lambda: _join(
                right=_from_table(
                    _lineitem_table().slice(0, 8), num_blocks=1
                ).repartition(16)
            )
            .groupby(["o_key"])
            .aggregate(Sum(on="l_price")),
            ["o_key"],
            id="empty_blocks",
        ),
    ],
)
def test_same_result(shuffle_v2, build: Callable[[], Dataset], keys: List[str]):
    ds = build()
    assert len(_partial_aggregates(ds)) == 1
    _assert_same_result(ds, _without_rule(build), keys)


def test_no_matching_rows(shuffle_v2):
    """Every block of the aggregated input is empty, but has its columns."""

    def build() -> Dataset:
        lines = _lineitem().filter(expr=col("l_key") < 0)
        return _join(right=lines).groupby(["o_key"]).aggregate(Sum(on="l_price"))

    ds = build()
    assert len(_partial_aggregates(ds)) == 1
    assert ds.count() == 0
    assert ds.schema().base_schema.equals(_without_rule(build).schema().base_schema)


# ---------------------------------------------------------------------------
# The rule: plan shape
# ---------------------------------------------------------------------------


def test_plan_shape(shuffle_v2):
    """Aggregate(FINAL) -> Join -> [orders, PartialAggregate -> Project]."""
    dag = _optimized_dag(_q3())

    assert isinstance(dag, Aggregate)
    assert dag.mode is AggregateMode.FINAL
    assert dag.key == GROUP_KEYS
    assert _column_names(dag) == [*GROUP_KEYS, "revenue"]
    (join,) = dag.input_dependencies
    assert isinstance(join, Join)
    assert _column_names(join) == [*GROUP_KEYS, "__agg0_sum"]
    # It reads the keys and the state columns, nothing else.
    assert dag.required_input_columns(None) == [{*GROUP_KEYS, "__agg0_sum"}]

    orders, partial = join.input_dependencies
    assert isinstance(partial, PartialAggregate)
    assert partial.key == ["l_key"]
    assert list(partial.aggs) == list(dag.aggs)
    assert _column_names(partial) == ["l_key", "__agg0_sum"]
    # The revenue expression moved below the join with it.
    assert _column_names(partial.input_dependencies[0]) == ["l_key", "revenue"]
    assert not any(isinstance(op, PartialAggregate) for op in orders.post_order_iter())


@pytest.mark.parametrize(
    "keys,side",
    [
        # Neither input has group-by keys of its own.
        (["o_key"], JoinSide.RIGHT),
        (["o_key", "o_date"], JoinSide.RIGHT),
        (["o_key", "l_flag"], JoinSide.LEFT),
        # Both do.
        (["o_key", "o_date", "l_flag"], JoinSide.RIGHT),
    ],
)
def test_count_picks_input_without_own_group_keys(
    shuffle_v2, keys: List[str], side: JoinSide
):
    """``Count()`` reads neither input, so either could be aggregated."""
    dag = _optimized_dag(_join().groupby(keys).aggregate(Count()))
    (join,) = dag.input_dependencies
    aggregated = [isinstance(op, PartialAggregate) for op in join.input_dependencies]
    assert aggregated == [side is JoinSide.LEFT, side is JoinSide.RIGHT]


def test_rule_does_not_rewrite_its_own_output(shuffle_v2):
    # Count() would match again. Applies the rule alone, since the optimizer
    # would loop forever.
    ds = _join().groupby(["o_key"]).aggregate(Count())
    plan = EagerAggregation().apply(ds._logical_plan)
    assert isinstance(plan, LogicalPlan)
    assert isinstance(plan.dag, Aggregate)
    assert plan.dag.mode is AggregateMode.FINAL
    assert EagerAggregation().apply(plan) is plan


@pytest.mark.parametrize(
    "build",
    [
        # A partial row can't stand in for an order without lines.
        pytest.param(
            lambda: _join(join_type="left_outer")
            .groupby(["o_key"])
            .aggregate(Sum(on="l_price")),
            id="outer_join",
        ),
        # The group-by would shuffle again after the join.
        pytest.param(
            lambda: _join().groupby(["o_date"]).aggregate(Sum(on="l_price")),
            id="keys_without_join_key",
        ),
        pytest.param(
            lambda: _join()
            .with_column("x", col("l_price") * col("o_prio"))
            .groupby(["o_key"])
            .aggregate(Sum(on="x")),
            id="reads_both_inputs",
        ),
        # Arrow's kernels can't merge the partial state of AsList.
        pytest.param(
            lambda: _join().groupby(["o_key"]).aggregate(AsList(on="l_price")),
            id="unsupported_agg",
        ),
        # AbsMax sends some column types to the Python engine.
        pytest.param(
            lambda: _join().groupby(["o_key"]).aggregate(AbsMax(on="l_price")),
            id="type_checked_agg",
        ),
        # Non-deterministic random() would evaluate on different rows below the join.
        pytest.param(
            lambda: _join()
            .with_column("x", col("l_price") * random())
            .groupby(["o_key"])
            .aggregate(Sum(on="x")),
            id="non_idempotent_expression",
        ),
        # Without the right input's "dup", the left one would lose its suffix.
        pytest.param(
            lambda: _join_with_dup()
            .groupby(["o_key", "dup_l"])
            .aggregate(Sum(on="l_price")),
            id="suffixed_group_key",
        ),
        # The aggregated input calls this key "dup".
        pytest.param(
            lambda: _join_with_dup()
            .groupby(["o_key", "dup_r"])
            .aggregate(Sum(on="l_price")),
            id="suffixed_key_of_aggregated_input",
        ),
        # Blocks can have different dictionaries, which Arrow can't group by.
        pytest.param(
            lambda: _join(
                right=ray.data.from_arrow(
                    pa.table(
                        {
                            "l_key": [0, 1],
                            "l_price": [1.0, 2.0],
                            "l_flag": pa.array(["a", "b"]).dictionary_encode(),
                        }
                    )
                )
            )
            .groupby(["o_key", "l_flag"])
            .aggregate(Sum(on="l_price")),
            id="dictionary_group_key",
        ),
        # Non-equi residual condition stays on the join.
        pytest.param(
            lambda: _orders()
            .join(
                _lineitem(),
                join_type="inner",
                num_partitions=NUM_PARTITIONS,
                on=("o_key",),
                right_on=("l_key",),
                condition=(col("o_prio") < col("l_flag")),
            )
            .groupby(["o_key"])
            .aggregate(Sum(on="l_price")),
            id="residual_condition",
        ),
        # Partial-state column name clashes with the other join input (kept as
        # a group-by key so ProjectionPushdown does not prune it beforehand).
        pytest.param(
            lambda: _orders()
            .with_column("__agg0_sum", col("o_date"))
            .join(
                _lineitem(),
                join_type="inner",
                num_partitions=NUM_PARTITIONS,
                on=("o_key",),
                right_on=("l_key",),
            )
            .groupby(["o_key", "__agg0_sum"])
            .aggregate(Sum(on="l_price")),
            id="state_column_clash",
        ),
        # Project modifies a group-by key instead of preserving it.
        pytest.param(
            lambda: _join()
            .with_column("o_date", col("o_date") + 1)
            .groupby(["o_key", "o_date"])
            .aggregate(Sum(on="l_price")),
            id="project_modifies_group_key",
        ),
        # Invalid join with colliding payload columns and no suffixes must stay
        # failing rather than having the collision pruned away.
        pytest.param(
            lambda: _orders()
            .with_column("dup", col("o_date"))
            .join(
                _lineitem().with_column("dup", col("l_flag")),
                join_type="inner",
                num_partitions=NUM_PARTITIONS,
                on=("o_key",),
                right_on=("l_key",),
            )
            .groupby(["o_key"])
            .aggregate(Sum(on="l_price")),
            id="invalid_colliding_join_no_suffix",
        ),
        # Invalid Project referencing the coalesced-away right join key must
        # not be pushed onto the right input where that column exists.
        pytest.param(
            lambda: _join()
            .with_column("bad", col("l_key") * col("l_price"))
            .groupby(["o_key"])
            .aggregate(Sum(on="bad")),
            id="invalid_coalesced_right_key_ref",
        ),
    ],
)
def test_not_applied(shuffle_v2, build: Callable[[], Dataset]):
    dag = _optimized_dag(build())
    assert isinstance(dag, Aggregate)
    assert dag.mode is AggregateMode.COMPLETE
    assert not any(isinstance(op, PartialAggregate) for op in dag.post_order_iter())


@pytest.mark.parametrize(
    "setting,value",
    [("enable_eager_aggregation", False), ("partial_aggregation_mode", "never")],
)
def test_disabled(shuffle_v2, setting: str, value):
    setattr(shuffle_v2, setting, value)
    dag = _optimized_dag(_q3())
    assert isinstance(dag, Aggregate) and dag.mode is AggregateMode.COMPLETE
    assert not any(isinstance(op, PartialAggregate) for op in dag.post_order_iter())


# ---------------------------------------------------------------------------
# The physical plan
# ---------------------------------------------------------------------------


def test_final_aggregate_skips_its_shuffle(shuffle_v2):
    """One shuffle in total (the join's); the partial aggregation fuses with
    the maps before it."""

    def build() -> Dataset:
        return _q3(*ALL_SUPPORTED_AGGS)

    ds = build()
    names = _physical_op_names(ds)
    # Fused with the maps before it and the join's shuffle writer after it.
    assert any("->PartialAggregate(key_columns=('l_key',))" in name for name in names)
    assert any("mode=final" in name for name in names)
    assert not any("HashAggregateMap" in name for name in names)
    _assert_same_result(ds, _without_rule(build), GROUP_KEYS)


def test_final_aggregate_with_its_own_shuffle(shuffle_v2):
    """When the shuffle can't be skipped (here another partition count), its
    map side passes the partial state on and its reducer merges it."""

    def build() -> Dataset:
        return _q3(*ALL_SUPPORTED_AGGS, num_partitions=NUM_PARTITIONS + 1)

    ds = build()
    assert len(_partial_aggregates(ds)) == 1
    names = _physical_op_names(ds)
    assert any("HashAggregateMap" in name for name in names)
    # mode=final only appears on the shuffle-skipped local HashAggregate op.
    assert not any("mode=final" in name for name in names)
    _assert_same_result(ds, _without_rule(build), GROUP_KEYS)


# ---------------------------------------------------------------------------
# The block functions
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "mode,num_rows",
    [
        pytest.param(PartialAggMode.ALWAYS, 3, id="always"),
        # Skips, since most keys are unique: one row per input row.
        pytest.param(PartialAggMode.ESTIMATE, 4, id="estimate"),
    ],
)
def test_partial_aggregating_block_fn_has_one_layout(
    mode: PartialAggMode, num_rows: int
):
    """Aggregated, skipped and empty blocks all have the state columns."""
    block_fn = _make_partial_aggregating_block_fn(
        ("k",),
        (Sum(on="v"), Mean(on="v"), Count(), Min(on="v"), Max(on="v")),
        PartialAggPolicy(mode=mode, sample_rows=2),
    )
    assert block_fn is not None
    block = pa.table({"k": [1, 1, 2, 3], "v": [1.0, None, 3.0, 4.0]})
    partials = block_fn(block)
    assert partials.column_names == [
        "k",
        "__agg0_sum",
        "__agg1_sum",
        "__agg1_count",
        "__agg2_count",
        "__agg3_minmax",
        "__agg4_minmax",
    ]
    assert partials.num_rows == num_rows
    empty = block_fn(block.slice(0, 0))
    assert empty.num_rows == 0
    assert empty.schema.equals(partials.schema)


@pytest.mark.parametrize(
    "mode,num_rows",
    [
        pytest.param(PartialAggMode.ALWAYS, 2, id="merges"),
        # Skipping only prunes the block to the keys and state columns.
        pytest.param(PartialAggMode.NEVER, 4, id="skips"),
    ],
)
def test_final_map_side_merges_partial_state(mode: PartialAggMode, num_rows: int):
    """Before a FINAL aggregation's own shuffle, each block's partial rows are
    merged by key, as a regular group-by's map side does with raw rows."""
    aggs = (Sum(on="v"), Mean(on="v"))
    partial_fn = _make_partial_aggregating_block_fn(("k",), aggs)
    map_fn = _make_partial_state_transformer(
        ("k",), aggs, PartialAggPolicy(mode=mode, sample_rows=2)
    )
    assert partial_fn is not None and map_fn is not None
    partials = partial_fn(pa.table({"k": [1, 1, 2], "v": [1.0, 2.0, 3.0]}))
    # Each of the two partial rows joined two rows of the other input.
    joined = pa.concat_tables([partials, partials]).append_column(
        "other", pa.array([0, 1, 2, 3])
    )
    merged = map_fn(joined)
    assert merged.column_names == partials.column_names
    assert merged.num_rows == num_rows


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
