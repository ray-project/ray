import pyarrow as pa
import pytest

from ray.data._internal.compute import TaskPoolStrategy
from ray.data._internal.datasource_v2.common.synthesized_columns import PathColumn
from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
    ParquetScanner,
)
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan
from ray.data._internal.logical.operators import (
    Filter,
    Project,
    ReadFiles,
    Sort,
    Union,
)
from ray.data._internal.logical.optimizers import LogicalOptimizer
from ray.data._internal.logical.rules.predicate_pushdown import PredicatePushdown
from ray.data._internal.planner.exchange.sort_task_spec import SortKey
from ray.data.context import DataContext
from ray.data.datatype import DataType
from ray.data.expressions import Expr, UDFExpr, col


def _positive(values):
    raise NotImplementedError("This UDF is only used to build logical plans.")


_positive_expr = UDFExpr(
    fn=_positive, args=[col("id")], kwargs={}, data_type=DataType(bool)
)


def _remote_args():
    return {"num_cpus": 2}


def _assert_rebound_filter(
    op: LogicalOperator, *, expected_predicate: Expr, filter_options: dict
) -> Filter:
    assert isinstance(op, Filter)
    assert {name: getattr(op, name) for name in filter_options} == filter_options
    assert op.predicate_expr is not None
    assert op.predicate_expr.structurally_equals(expected_predicate)
    assert op.per_block_limit is None
    assert op.processed_join_conjuncts == ()
    return op


@pytest.fixture
def filter_options():
    return dict(
        compute=TaskPoolStrategy(size=2),
        ray_remote_args={"num_cpus": 2, "runtime_env": {"env_vars": {"FILTER": "yes"}}},
        ray_remote_args_fn=_remote_args,
    )


@pytest.fixture
def parquet_read():
    schema = pa.schema([("id", pa.int64())])
    return ReadFiles(
        datasource_name="ParquetV2",
        scanner=ParquetScanner(schema=schema, synthesized_columns=(PathColumn(),)),
        schema=schema,
        parallelism=1,
        input_dependencies=[LogicalOperator()],
    )


@pytest.mark.parametrize(
    "upstream_options,downstream_options",
    [
        pytest.param({"ray_remote_args": {"num_gpus": 1}}, {}, id="num_gpus"),
        pytest.param(
            {"ray_remote_args_fn": _remote_args}, {}, id="upstream_dynamic_args"
        ),
        pytest.param(
            {"compute": TaskPoolStrategy(size=2)},
            {"compute": TaskPoolStrategy(size=4)},
            id="compute",
        ),
    ],
)
def test_filter_fusion_rejects_incompatible_options(
    upstream_options, downstream_options
):
    upstream = Filter(
        predicate_expr=col("id") > 0,
        input_dependencies=[LogicalOperator()],
        **upstream_options,
    )
    downstream = Filter(
        predicate_expr=col("id") < 4,
        input_dependencies=[upstream],
        **downstream_options,
    )

    assert PredicatePushdown._try_fuse_filters(downstream) is downstream


def test_filter_fusion_preserves_options_and_inherits_placement():
    source = LogicalOperator()
    compute = TaskPoolStrategy(size=2)
    remote_args = {"num_cpus": 2, "runtime_env": {"env_vars": {"FILTER": "yes"}}}
    upstream_remote_args = {
        **remote_args,
        "scheduling_strategy": "SPREAD",
        "label_selector": {"zone": "a"},
    }
    upstream = Filter(
        predicate_expr=col("id") > 0,
        input_dependencies=[source],
        compute=compute,
        ray_remote_args=upstream_remote_args.copy(),
        processed_join_conjuncts=(col("id") > 0,),
    )
    downstream = Filter(
        predicate_expr=col("id") < 4,
        input_dependencies=[upstream],
        compute=compute,
        ray_remote_args=remote_args.copy(),
        per_block_limit=1,
        processed_join_conjuncts=(col("id") < 4,),
    )

    fused = PredicatePushdown._try_fuse_filters(downstream)

    assert isinstance(fused, Filter)
    assert fused.input_dependencies == [source]
    assert fused.compute == compute
    assert fused.ray_remote_args == upstream_remote_args
    assert fused.ray_remote_args is not upstream.ray_remote_args
    assert downstream.ray_remote_args == remote_args
    assert fused.per_block_limit is None
    assert (
        fused.processed_join_conjuncts
        == downstream.processed_join_conjuncts + upstream.processed_join_conjuncts
    )
    assert fused.predicate_expr is not None
    assert downstream.predicate_expr is not None
    assert upstream.predicate_expr is not None
    assert fused.predicate_expr.structurally_equals(
        downstream.predicate_expr & upstream.predicate_expr
    )


@pytest.mark.parametrize(
    "upstream_resources,downstream_resources,can_fuse",
    [
        pytest.param(
            {"up_zero": 0, "up_absent": None, "keep": 1},
            {"down_zero": 0, "down_absent": None, "keep": 1},
            True,
            id="compatible",
        ),
        pytest.param(
            {"up_zero": 0, "up_absent": None, "keep": 1},
            {"down_zero": 0, "down_absent": None, "keep": 2},
            False,
            id="incompatible",
        ),
    ],
)
def test_filter_fusion_does_not_mutate_resources(
    upstream_resources, downstream_resources, can_fuse
):
    expected_upstream = upstream_resources.copy()
    expected_downstream = downstream_resources.copy()
    upstream = Filter(
        predicate_expr=col("id") > 0,
        input_dependencies=[LogicalOperator()],
        ray_remote_args={"resources": upstream_resources},
    )
    downstream = Filter(
        predicate_expr=col("id") < 4,
        input_dependencies=[upstream],
        ray_remote_args={"resources": downstream_resources},
    )

    fused = PredicatePushdown._try_fuse_filters(downstream)

    assert (fused is not downstream) == can_fuse
    assert upstream_resources == expected_upstream
    assert downstream_resources == expected_downstream


@pytest.mark.parametrize(
    "predicate,residual,pushed",
    [
        pytest.param(
            (col("id") > 0) & _positive_expr,
            _positive_expr,
            col("id") > 0,
            id="nonconvertible_residual",
        ),
        pytest.param(
            (col("id") > 0) & (col("path") == "foo"),
            col("path") == "foo",
            col("id") > 0,
            id="scanner_residual",
        ),
        pytest.param(
            (col("id") > 0) & (col("path") == "foo") & _positive_expr,
            (col("path") == "foo") & _positive_expr,
            col("id") > 0,
            id="both_residuals",
        ),
        pytest.param(
            col("path") == "foo",
            col("path") == "foo",
            None,
            id="scanner_declines_everything",
        ),
    ],
)
def test_read_residual_preserves_options_and_converges(
    parquet_read, filter_options, predicate, residual, pushed
):
    original = Filter(
        predicate_expr=predicate,
        input_dependencies=[parquet_read],
        per_block_limit=1,
        processed_join_conjuncts=(predicate,),
        **filter_options,
    )
    plan = LogicalPlan(original, DataContext())
    first = PredicatePushdown().apply(plan)
    second = PredicatePushdown().apply(first)
    optimized = LogicalOptimizer().optimize(plan)
    assert isinstance(optimized, LogicalPlan)
    assert (
        LogicalOptimizer().optimize(optimized).dag.dag_str
        == optimized.dag.dag_str
        == second.dag.dag_str
        == first.dag.dag_str
    )
    for candidate in (second, optimized):
        filters = [
            op for op in candidate.dag.post_order_iter() if isinstance(op, Filter)
        ]
        (remaining,) = filters
        remaining = _assert_rebound_filter(
            remaining, expected_predicate=residual, filter_options=filter_options
        )
        (underlying_read,) = remaining.input_dependencies
        assert isinstance(underlying_read, ReadFiles)
        actual_pushed = underlying_read.get_current_predicate()
        if pushed is None:
            assert actual_pushed is None
        else:
            assert actual_pushed is not None
            assert actual_pushed.structurally_equals(pushed)


@pytest.mark.parametrize(
    "make_operator,predicate,expected_predicate",
    [
        pytest.param(
            lambda source: Project(
                exprs=[col("id")._rename("renamed")], input_dependencies=[source]
            ),
            col("renamed") > 0,
            col("id") > 0,
            id="rename",
        ),
        pytest.param(
            lambda source: Sort(sort_key=SortKey("id"), input_dependencies=[source]),
            col("id") > 0,
            col("id") > 0,
            id="sort",
        ),
        pytest.param(
            lambda source: Union([source, LogicalOperator()]),
            col("id") > 0,
            col("id") > 0,
            id="union",
        ),
    ],
)
def test_relocated_filter_preserves_execution_options(
    filter_options, make_operator, predicate, expected_predicate
):
    operator = make_operator(LogicalOperator())
    original = Filter(
        predicate_expr=predicate,
        input_dependencies=[operator],
        per_block_limit=1,
        processed_join_conjuncts=(predicate,),
        **filter_options,
    )

    result = PredicatePushdown._try_push_down_predicate(original)

    for branch, source in zip(
        result.input_dependencies, operator.input_dependencies, strict=True
    ):
        branch = _assert_rebound_filter(
            branch,
            expected_predicate=expected_predicate,
            filter_options=filter_options,
        )
        assert branch.input_dependencies == [source]


def test_convertible_filter_has_no_residual(parquet_read, filter_options):
    predicate = col("id") > 0
    result = PredicatePushdown._try_push_down_predicate(
        Filter(
            predicate_expr=predicate,
            input_dependencies=[parquet_read],
            **filter_options,
        )
    )

    assert isinstance(result, ReadFiles)
    actual_pushed = result.get_current_predicate()
    assert actual_pushed is not None
    assert actual_pushed.structurally_equals(predicate)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
