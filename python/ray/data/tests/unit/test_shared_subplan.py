from typing import Callable, Iterator, List, Optional, cast

import pyarrow as pa
import pytest

import ray
from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.execution.interfaces.ref_bundle import BlockEntry
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan
from ray.data._internal.logical.operators import (
    Filter,
    InputData,
    Join,
    JoinType,
    Project,
    SharedSubplanInput,
    Union,
)
from ray.data._internal.logical.optimizers import (
    LogicalOptimizer,
    _can_share_subplans,
)
from ray.data._internal.logical.shared_subplan import (
    SplitPlan,
    split_shared_subplans,
)
from ray.data.block import Block, BlockMetadata
from ray.data.checkpoint import CheckpointConfig
from ray.data.context import DataContext
from ray.data.expressions import Expr, col, lit
from ray.types import ObjectRef


@pytest.fixture
def context(monkeypatch: pytest.MonkeyPatch) -> Iterator[DataContext]:
    original = DataContext.get_current()
    context = original.copy()
    context._enable_plan_dag_cse = True
    DataContext._set_current(context)
    monkeypatch.setenv("RAY_DATA_ACTOR_ONLY_BACKEND", "0")
    try:
        yield context
    finally:
        DataContext._set_current(original)


def _source(value_column: str) -> InputData:
    return InputData(
        [
            RefBundle(
                (
                    BlockEntry(
                        cast(ObjectRef[Block], ray.ObjectRef.from_random()),
                        BlockMetadata(2, 32, None, None),
                    ),
                ),
                owns_blocks=True,
                schema=pa.schema([("id", pa.int64()), (value_column, pa.int64())]),
            )
        ]
    )


def _join(join_type: JoinType = JoinType.INNER) -> Join:
    return Join(_source("a"), _source("b"), join_type, ("id",), ("id",), 1)


def _filter(op: LogicalOperator, column: str) -> Filter:
    return Filter(predicate_expr=col(column) < lit(1), input_dependencies=[op])


def _udf_filter(op: LogicalOperator) -> Filter:
    return Filter(fn=lambda row: True, input_dependencies=[op])


def _try_split(dag: LogicalOperator, context: DataContext) -> Optional[SplitPlan]:
    def optimize(dag: LogicalOperator) -> LogicalOperator:
        optimized = LogicalOptimizer().optimize(LogicalPlan(dag, context)).dag
        return cast(LogicalOperator, optimized)

    return split_shared_subplans(dag, context, optimize)


def _split(dag: LogicalOperator, context: DataContext) -> SplitPlan:
    split = _try_split(dag, context)
    assert split is not None
    return split


def _column_names(op: LogicalOperator) -> List[str]:
    return cast(pa.Schema, op.infer_schema()).names


def _is_read_of(op: LogicalOperator, subplan: LogicalOperator) -> bool:
    return isinstance(op, SharedSubplanInput) and op.subplan is subplan


def test_join_read_by_two_consumers_is_shared(context: DataContext) -> None:
    join = _join()

    split = _split(Union([join, join]), context)

    (subplan,) = split.subplans
    assert type(split.subplans[subplan]) is Join
    left, right = split.root.input_dependencies
    # Each consumer reads through its own leaf.
    assert left is not right
    assert _is_read_of(left, subplan) and _is_read_of(right, subplan)


@pytest.mark.parametrize(
    "build",
    [
        # Nothing to save, and sharing it would block operator fusion.
        lambda: _filter(_source("a"), "a"),
        # Might not produce the same rows on every run.
        lambda: Join(
            _udf_filter(_source("a")), _source("b"), JoinType.INNER, ("id",), ("id",), 1
        ),
        lambda: _join(JoinType.LEFT_OUTER),
    ],
    ids=["no_join", "udf", "outer_join"],
)
def test_ineligible_subplan_runs_once_per_consumer(
    context: DataContext, build: Callable[[], LogicalOperator]
) -> None:
    subplan = build()

    assert _try_split(Union([subplan, subplan]), context) is None


def test_consumers_with_different_filters_share_rows_that_pass_either(
    context: DataContext,
) -> None:
    join = _join()

    split = _split(Union([_filter(join, "a"), _filter(join, "b")]), context)

    (subplan,) = split.subplans
    tree = split.subplans[subplan]
    assert type(tree) is Filter and type(tree.input_dependencies[0]) is Join
    assert cast(Expr, tree.predicate_expr).structurally_equals(
        (col("a") < lit(1)) | (col("b") < lit(1))
    )
    # Each consumer still applies its own filter to what it reads.
    for consumer, column in zip(split.root.input_dependencies, "ab"):
        assert type(consumer) is Filter
        assert cast(Expr, consumer.predicate_expr).structurally_equals(
            col(column) < lit(1)
        )
        assert _is_read_of(consumer.input_dependencies[0], subplan)


def test_consumer_that_needs_the_whole_subplan_shares_it(context: DataContext) -> None:
    join = _join()

    split = _split(Union([join, _filter(join, "a")]), context)

    (subplan,) = split.subplans
    whole, filtered = split.root.input_dependencies
    assert _is_read_of(whole, subplan)
    # The filter stays above the join instead of narrowing a second copy.
    assert type(filtered) is Filter
    assert _is_read_of(filtered.input_dependencies[0], subplan)


def test_consumers_with_different_projections_share_the_columns_either_uses(
    context: DataContext,
) -> None:
    join = _join()

    def project(*columns: str) -> Project:
        return Project(
            exprs=[col(column) for column in columns], input_dependencies=[join]
        )

    split = _split(Union([project("id", "a"), project("id")]), context)

    (subplan,) = split.subplans
    # Nobody reads ``b``, so the shared join doesn't produce it.
    assert _column_names(split.subplans[subplan]) == ["id", "a"]
    wide, narrow = split.root.input_dependencies
    assert _is_read_of(wide, subplan)
    assert type(narrow) is Project and _column_names(narrow) == ["id"]
    assert _is_read_of(narrow.input_dependencies[0], subplan)


def test_input_of_an_ineligible_consumer_read_twice_is_shared(
    context: DataContext,
) -> None:
    udf = _udf_filter(_join())

    split = _split(Union([udf, udf]), context)

    (subplan,) = split.subplans
    assert type(subplan) is Join
    left, right = split.root.input_dependencies
    # The UDF itself still runs once per consumer.
    assert type(left) is Filter and type(right) is Filter and left is not right
    assert _is_read_of(left.input_dependencies[0], subplan)
    assert _is_read_of(right.input_dependencies[0], subplan)


def test_shared_subplan_can_read_another_shared_subplan(context: DataContext) -> None:
    inner = _join()
    outer = Join(inner, _source("c"), JoinType.INNER, ("id",), ("id",), 1)

    split = _split(Union([outer, outer, inner]), context)

    assert {type(tree) for tree in split.subplans.values()} == {Join}
    assert len(split.subplans) == 2
    (inner_subplan,) = [
        subplan
        for subplan in split.subplans
        if not any(type(op) is Join for op in subplan.input_dependencies)
    ]
    (outer_tree,) = [
        tree for subplan, tree in split.subplans.items() if subplan is not inner_subplan
    ]
    assert _is_read_of(outer_tree.input_dependencies[0], inner_subplan)
    assert _is_read_of(split.root.input_dependencies[2], inner_subplan)


@pytest.mark.parametrize(
    "build, rejected",
    [
        (lambda: _join(), False),
        (lambda: _filter(_join(), "a"), False),
        (lambda: _join(JoinType.FULL_OUTER), True),
        (lambda: _udf_filter(_join()), True),
        # Not a plain value: its equality across runs isn't established.
        (
            lambda: Filter(
                predicate_expr=col("a").is_in([1]), input_dependencies=[_join()]
            ),
            True,
        ),
        (lambda: Union([_join(), _join()]), True),
    ],
    ids=["join", "column_filter", "outer_join", "udf", "is_in", "union"],
)
def test_only_a_deterministic_subplan_is_shared(
    context: DataContext, build: Callable[[], LogicalOperator], rejected: bool
) -> None:
    subplan = build()

    split = _try_split(Union([subplan, subplan]), context)

    # A rejected subplan's inputs can still be shared.
    assert (split is None or subplan not in split.subplans) == rejected


def test_shared_subplans_are_enabled_by_the_flag(context: DataContext) -> None:
    assert _can_share_subplans(context)


@pytest.mark.parametrize(
    "option, value",
    [
        ("_enable_plan_dag_cse", False),
        (
            "checkpoint_config",
            CheckpointConfig(id_column="id", checkpoint_path="/tmp/unused"),
        ),
        ("_enable_ray_data_reconstruction", True),
        ("max_errored_blocks", 1),
    ],
)
def test_unsupported_mode_keeps_one_copy_per_consumer(
    context: DataContext, option: str, value: object
) -> None:
    setattr(context, option, value)

    assert not _can_share_subplans(context)


def test_actor_only_backend_keeps_one_copy_per_consumer(
    context: DataContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RAY_DATA_ACTOR_ONLY_BACKEND", "1")

    assert not _can_share_subplans(context)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
