from dataclasses import replace
from typing import Dict, List, Optional, Set, Tuple, Type

import pyarrow as pa

from ray.data._internal.compute import TaskPoolStrategy
from ray.data._internal.execution.operators.hash_aggregate_v2 import (
    PartialAggMode,
    _partial_state_columns,
    _partial_state_specs,
)
from ray.data._internal.logical.interfaces import (
    LogicalOperator,
    LogicalPlan,
    Plan,
    Rule,
)
from ray.data._internal.logical.operators import (
    Aggregate,
    AggregateMode,
    Join,
    JoinSide,
    JoinType,
    PartialAggregate,
    Project,
    RestoreColumns,
)
from ray.data._internal.logical.rules.extract_equi_join_keys import ExtractEquiJoinKeys
from ray.data._internal.logical.rules.predicate_pushdown import PredicatePushdown
from ray.data._internal.logical.rules.projection_pushdown import ProjectionPushdown
from ray.data._internal.planner.exchange.sort_task_spec import SortKey
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data.context import ShuffleStrategy
from ray.data.expressions import Expr, col

__all__ = [
    "EagerAggregation",
]


class EagerAggregation(Rule):
    """Pushes a partial aggregation below an inner join, so the join shuffles
    pre-aggregated rows instead of every row (eager aggregation, Yan & Larson
    1995)::

        Aggregate                     Aggregate(mode=FINAL)
          Project (optional)            Join
            Join               ->         A
              A                           PartialAggregate(key=B's join keys)
              B                             Project (optional)
                                              RestoreColumns
                                                B

    ``B`` is the join input that every aggregation reads. ``PartialAggregate``
    aggregates each block of ``B`` by the join keys into partial state, the
    join carries the state columns like any other column, and the
    ``Aggregate`` merges them by its own keys. For an inner join the result is
    the same: a partial row joins the same rows of ``A`` as each of the raw
    rows it stands for.

    Applies under the ``SHUFFLE_V2`` strategy when all of these hold:

    - The join is an inner equi-join.
    - The group-by keys include the join keys. The join's output is then
      already partitioned for the ``Aggregate``, which needs no shuffle (see
      EliminateAggregateShuffle).
    - Every aggregation has mergeable partial state (Sum, Count, Min, Max,
      Mean, ...) and reads columns of ``B`` only, directly or through the
      ``Project``. If either input would do (e.g. ``Count()``), ``B`` is the
      one that adds no group-by keys of its own.
    - No key of the partial aggregation is dictionary-encoded.
    - The ``Project``, if any, may run before the join: it is idempotent and
      runs in tasks.
    """

    @classmethod
    def dependencies(cls) -> List[Type[Rule]]:
        # ExtractEquiJoinKeys turns the equalities of Join.condition into keys.
        # The pushdowns clear the way between the Aggregate and the Join: they
        # move a Filter below the Join and merge chained Projects into one.
        return [ExtractEquiJoinKeys, ProjectionPushdown, PredicatePushdown]

    def apply(self, plan: Plan) -> Plan:
        assert isinstance(plan, LogicalPlan)
        if not plan.context.enable_eager_aggregation:
            return plan
        # Only SHUFFLE_V2 plans an Aggregate in FINAL mode. Skipping when
        # partial aggregation is disabled ("never") avoids widening rows into
        # partial-state columns without collapsing any rows before the join.
        if (
            plan.context.shuffle_strategy != ShuffleStrategy.SHUFFLE_V2
            or plan.context.partial_aggregation_mode == PartialAggMode.NEVER
        ):
            return plan
        dag = plan.dag._apply_transform(self._rewrite)
        if dag is plan.dag:
            return plan
        return LogicalPlan(dag=dag, context=plan.context)

    @staticmethod
    def _rewrite(op: LogicalOperator) -> LogicalOperator:
        # A FINAL aggregation is this rule's own output: never rewrite it again.
        if not isinstance(op, Aggregate) or op.mode is not AggregateMode.COMPLETE:
            return op
        return _push_partial_aggregate_below_join(op) or op


def _push_partial_aggregate_below_join(aggregate: Aggregate) -> Optional[Aggregate]:
    """Returns the rewritten aggregation, or None if the rule doesn't apply."""
    keys = SortKey(aggregate.key).get_columns()
    unpacked = _partial_state_specs(tuple(keys), tuple(aggregate.aggs))
    if unpacked is None:
        return None
    aggs, specs = unpacked

    project: Optional[Project] = None
    child = aggregate.input_dependencies[0]
    if isinstance(child, Project):
        project, child = child, child.input_dependencies[0]
    if not isinstance(child, Join):
        return None
    join = child

    if join.join_type is not JoinType.INNER or join.condition is not None:
        return None
    # The join's output is hash-partitioned on its left key columns.
    if not set(join.left_key_columns + join.left_condition_key_columns) <= set(keys):
        return None
    if project is not None and not _may_run_before_join(project, keys):
        return None

    # What each aggregation reads, as an expression over the join's output.
    targets: List[str] = []
    for agg in aggs:
        target = agg.get_target_column()
        # Count() reads no column, and two aggregations may read the same one.
        if target is not None and target not in targets:
            targets.append(target)
    target_exprs = _output_exprs(project, targets)
    if target_exprs is None:
        return None

    # Fail closed if the join's schema is unknown (e.g., colliding columns
    # without suffixes) so PartialAggregate doesn't mask an invalid join.
    join_schema = join.infer_schema()
    if join_schema is None:
        return None
    side_columns = join.output_to_input_columns()
    if side_columns is None:
        return None
    referenced: Set[str] = set()
    for expr in target_exprs.values():
        referenced.update(get_column_references(expr))
    # Every referenced column must exist in the join's output (e.g. not a
    # coalesced-away right join key that only exists on the right input).
    if not referenced <= set(join_schema.names):
        return None
    side = _side_to_aggregate(join, keys, referenced, side_columns)
    if side is None:
        return None
    this_side, other_side = side_columns[side.value], side_columns[1 - side.value]

    if side is JoinSide.LEFT:
        join_keys = join.left_key_columns + join.left_condition_key_columns
    else:
        join_keys = join.right_key_columns + join.right_condition_key_columns
    # Group-by keys that belong only to this input. The schema check at the
    # end rejects the rewrite if one has a suffix.
    own_group_keys = [k for k in keys if k in this_side and k not in other_side]
    # Each key once: on the left input, the join keys are group-by keys too.
    partial_keys: List[str] = []
    for key in [*join_keys, *own_group_keys]:
        if key not in partial_keys:
            partial_keys.append(key)

    state_columns: Set[str] = set()
    for agg_columns in _partial_state_columns(specs):
        state_columns.update(agg_columns)
    other_input = join.input_dependencies[1 - side.value]
    other_schema = other_input.infer_schema()
    if other_schema is None:
        return None
    side_schema = join.input_dependencies[side.value].infer_schema()
    if not isinstance(side_schema, pa.Schema):
        return None
    # Arrow's group_by fails on a key whose chunks have different dictionaries,
    # e.g. pandas categoricals read from several Parquet files.
    for field in side_schema:
        if field.name in partial_keys and pa.types.is_dictionary(field.type):
            return None
    # A column the aggregation computes must not shadow one it groups by
    # (reading the key itself is fine), and the state columns must not clash
    # with any column that reaches the join.
    computed: List[str] = []
    for target in targets:
        if target not in partial_keys:
            computed.append(target)
        elif not target_exprs[target].structurally_equals(col(target)):
            return None
    if state_columns & (set(other_schema.names) | set(partial_keys)):
        return None

    # Blocks may lack a column that others have. The join fills it with nulls,
    # but what now runs before the join needs it too.
    side_input = RestoreColumns(
        key_columns=list(join_keys),
        input_dependencies=[join.input_dependencies[side.value]],
    )
    if project is not None:
        side_input = Project(
            exprs=[col(k) for k in partial_keys] + [target_exprs[t] for t in computed],
            input_dependencies=[side_input],
            compute=project.compute,
            ray_remote_args=project.ray_remote_args,
            ray_remote_args_fn=project.ray_remote_args_fn,
        )
    partial_aggregate = PartialAggregate(
        key=partial_keys, aggs=list(aggs), input_dependencies=[side_input]
    )
    join_inputs = list(join.input_dependencies)
    join_inputs[side.value] = partial_aggregate
    new_join = join._with_new_input_dependencies(join_inputs)

    # Fail closed: verify the rewritten join exposes all keys and state columns.
    # A key is missing if it lost its suffix with the other input's column of
    # that name. infer_schema() is None for unsupported input types.
    joined_schema = new_join.infer_schema()
    if joined_schema is None:
        return None
    if not (set(keys) | state_columns) <= set(joined_schema.names):
        return None
    output_schema = aggregate.infer_schema()
    if output_schema is None:
        return None

    return replace(
        aggregate,
        mode=AggregateMode.FINAL,
        output_schema=output_schema,
        input_dependencies=[new_join],
    )


def _may_run_before_join(project: Project, keys: List[str]) -> bool:
    """Whether ``project``'s expressions may be evaluated on a join input
    instead of the join's output, with the group-by ``keys`` passing through
    it unchanged."""
    return (
        not project.has_star_expr()
        # Set by CommonSubExprElimination, which runs after the rule loop.
        and not project.get_common_sub_exprs()
        # Row counts differ before vs. after the join, so non-deterministic
        # expressions like random() would produce different values.
        and project.is_idempotent()
        # A callable-class UDF runs in an actor pool; don't move one.
        and isinstance(project.compute, TaskPoolStrategy)
        and project.preserves_columns(keys)
    )


def _output_exprs(
    project: Optional[Project], columns: List[str]
) -> Optional[Dict[str, Expr]]:
    """Return the expression producing each column in ``columns`` above the
    join (from ``project`` if present, otherwise ``col(name)``), or ``None``
    if any column is missing."""
    if project is None:
        return {column: col(column) for column in columns}
    # The last expression for a name wins, as in eval_projection.
    exprs = {expr.name: expr for expr in project.exprs}
    if any(column not in exprs for column in columns):
        return None
    return {column: exprs[column] for column in columns}


def _side_to_aggregate(
    join: Join,
    keys: List[str],
    columns: Set[str],
    side_columns: Tuple[Dict[str, str], Dict[str, str]],
) -> Optional[JoinSide]:
    """Return the join input to aggregate: one that provides all ``columns``
    under the same names, or ``None`` if neither does."""
    sides: List[JoinSide] = []
    for side in JoinSide:
        output_to_input = side_columns[side.value]
        if all(output_to_input.get(column) == column for column in columns):
            sides.append(side)
    if len(sides) < 2:
        return sides[0] if sides else None
    # Count(), or only join keys that both inputs name alike are read: either
    # input gives the same result. Prefer the one that adds no group-by keys of
    # its own, since its rows merge into one per join key. The right input if
    # that doesn't decide.
    join_keys = {
        *join.left_key_columns,
        *join.left_condition_key_columns,
        *join.right_condition_key_columns,
    }
    for side in (JoinSide.RIGHT, JoinSide.LEFT):
        own = side_columns[side.value].keys() - side_columns[1 - side.value].keys()
        if not (own & set(keys)) - join_keys:
            return side
    return JoinSide.RIGHT
