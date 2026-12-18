from typing import cast

import pyarrow as pa
import pytest

from ray.data._internal.compute import TaskPoolStrategy
from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
    ParquetScanner,
)
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import (
    Filter,
    InputData,
    Join,
    JoinType,
    ReadFiles,
)
from ray.data._internal.logical.optimizers import LogicalOptimizer
from ray.data.context import DataContext
from ray.data.expressions import col
from ray.data.tests.test_util import (
    assert_plans_structurally_equal,
)


@pytest.fixture
def outer_join():
    left = InputData(
        input_data=[], schema=pa.schema([("k", pa.int64()), ("score", pa.int64())])
    )
    right = InputData(
        input_data=[], schema=pa.schema([("k", pa.int64()), ("score", pa.int8())])
    )
    return Join(
        left_input_op=left,
        right_input_op=right,
        join_type=JoinType.LEFT_OUTER,
        left_key_columns=("k",),
        right_key_columns=("k",),
        num_partitions=2,
        right_columns_suffix="_r",
    )


@pytest.fixture
def enabled_context(restore_data_context):
    restore_data_context.enable_outer_join_simplification = True
    return restore_data_context.copy()


def _optimize(plan: LogicalPlan) -> LogicalPlan:
    optimized = cast(LogicalPlan, LogicalOptimizer().optimize(plan))
    repeated = cast(LogicalPlan, LogicalOptimizer().optimize(optimized))
    assert_plans_structurally_equal(repeated, optimized)
    return optimized


def _join_of(plan: LogicalPlan) -> Join:
    (join,) = [op for op in plan.dag.post_order_iter() if isinstance(op, Join)]
    return join


def _assert_filter_with(op, predicate) -> Filter:
    assert isinstance(op, Filter)
    assert op.predicate_expr is not None
    assert op.predicate_expr.structurally_equals(predicate)
    return op


@pytest.mark.parametrize(
    "predicate",
    [
        pytest.param(col("score_r").is_null(), id="null_accepted"),
        pytest.param((col("score_r") > 0) | (col("score") == 0), id="left_can_be_true"),
        pytest.param(col("k") > 0, id="coalesced_key"),
        pytest.param(col("score_r") != 0, id="not_equal"),
        pytest.param(~(col("score_r") > 0), id="negation"),
        pytest.param(col("score_r").not_in([1]), id="membership"),
        pytest.param(col("score_r") > False, id="invalid_boolean_comparison"),
    ],
)
def test_outer_join_kept_for_unsupported_predicate(
    outer_join, enabled_context, predicate
):
    filtered = Filter(predicate_expr=predicate, input_dependencies=[outer_join])
    plan = _optimize(LogicalPlan(filtered, enabled_context))
    join = _join_of(plan)
    assert join.join_type is JoinType.LEFT_OUTER


def test_outer_join_retains_cross_side_filter(outer_join, enabled_context):
    predicate = col("score_r") > col("score")
    filtered = Filter(predicate_expr=predicate, input_dependencies=[outer_join])
    plan = _optimize(LogicalPlan(filtered, enabled_context))
    join = _join_of(plan)
    assert join.join_type is JoinType.INNER
    _assert_filter_with(plan.dag, predicate)


def test_outer_join_parquet_preserves_filter_compute(enabled_context):
    left = InputData(input_data=[], schema=pa.schema([("k", pa.int64())]))
    schema = pa.schema([("k", pa.int64()), ("score", pa.int64())])
    right = ReadFiles(
        datasource_name="Parquet",
        scanner=ParquetScanner(schema=schema),
        schema=schema,
        parallelism=1,
        input_dependencies=[InputData(input_data=[])],
    )
    joined = Join(
        left_input_op=left,
        right_input_op=right,
        join_type=JoinType.LEFT_OUTER,
        left_key_columns=("k",),
        right_key_columns=("k",),
        num_partitions=1,
    )
    compute = TaskPoolStrategy(size=1)
    predicate = col("score") > 0
    filtered = Filter(
        predicate_expr=predicate, input_dependencies=[joined], compute=compute
    )
    plan = _optimize(LogicalPlan(filtered, enabled_context))
    join = _join_of(plan)
    assert join.join_type is JoinType.LEFT_OUTER
    assert _assert_filter_with(plan.dag, predicate).compute == compute


def test_outer_join_revisits_processed_conjuncts():
    left = InputData(
        input_data=[], schema=pa.schema([("k", pa.int64()), ("keep", pa.int64())])
    )
    right = InputData(
        input_data=[], schema=pa.schema([("k", pa.int64()), ("score", pa.int64())])
    )
    joined = Join(
        left_input_op=left,
        right_input_op=right,
        join_type=JoinType.LEFT_OUTER,
        left_key_columns=("k",),
        right_key_columns=("k",),
        num_partitions=2,
    )
    predicate = ((col("keep") > 0) & (col("score") > 0)) | (
        (col("keep") < 0) & (col("score") < 0)
    )
    filtered = Filter(predicate_expr=predicate, input_dependencies=[joined])
    outer_plan = _optimize(
        LogicalPlan(filtered, DataContext(enable_outer_join_simplification=False))
    )
    context = outer_plan.context.copy()
    context.enable_outer_join_simplification = True
    inner_plan = _optimize(LogicalPlan(outer_plan.dag, context))
    join = _join_of(inner_plan)
    assert join.join_type is JoinType.INNER
    _assert_filter_with(
        join.input_dependencies[1], (col("score") > 0) | (col("score") < 0)
    )


def test_outer_join_uses_captured_plan_context(
    outer_join, enabled_context, restore_data_context
):
    filtered = Filter(
        predicate_expr=col("score_r") > 0, input_dependencies=[outer_join]
    )
    query = LogicalPlan(filtered, enabled_context)
    restore_data_context.enable_outer_join_simplification = False
    plan = _optimize(query)
    join = _join_of(plan)
    assert join.join_type is JoinType.INNER


def test_outer_join_simplification_is_opt_in(outer_join):
    filtered = Filter(
        predicate_expr=col("score_r") > 0, input_dependencies=[outer_join]
    )
    plan = _optimize(LogicalPlan(filtered, DataContext()))
    join = _join_of(plan)
    assert join.join_type is JoinType.LEFT_OUTER
