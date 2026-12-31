"""Answer a global ``Dataset.min()`` or ``max()`` from file statistics.

The rule matches an ``Aggregate`` with no group key whose aggregates are all
``Min`` or ``Max``, directly over a ``ReadFiles``, and pushes their columns to
the scanner through ``SupportsMinMaxPushdown``. The plan keeps its shape: the
reader replaces each piece of a file whose statistics give the columns' min,
max and nulls with a few rows built from them, and reads the rest. Under a pushed
filter, only pieces whose every row passes it are replaced. The ``Aggregate``
is unchanged, so null handling, empty input, aliases and the result type are
those of a full read::

    Aggregate(Max("x"))                Aggregate(Max("x"))
          |                                  |
    ReadFiles(scanner)        ->       ReadFiles(scanner.push_min_max(["x"]))
                                             |  per piece of a file:
                                             |  statistics exact -> min, max, null-or-min
                                             |  otherwise        -> read the piece
"""

from dataclasses import replace
from typing import List, Type

from ray.data._internal.datasource_v2.interfaces.pushdown import (
    SupportsMinMaxPushdown,
)
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan, Rule
from ray.data._internal.logical.operators.all_to_all_operator import Aggregate
from ray.data._internal.logical.operators.read_operator import ReadFiles
from ray.data._internal.logical.rules.limit_pushdown import LimitPushdownRule
from ray.data._internal.logical.rules.predicate_pushdown import PredicatePushdown
from ray.data._internal.logical.rules.projection_pushdown import ProjectionPushdown
from ray.data.aggregate import Max, Min


def _rewrite(op: LogicalOperator) -> LogicalOperator:
    if not isinstance(op, Aggregate) or op.key is not None or not op.aggs:
        return op
    read_files = op.input_dependencies[0]
    if not isinstance(read_files, ReadFiles) or read_files.block_udf is not None:
        return op
    scanner = read_files.scanner
    if not isinstance(scanner, SupportsMinMaxPushdown):
        return op

    columns: List[str] = []
    for fn in op.aggs:
        # Exact types: a subclass may compute something else from the same rows.
        if type(fn) is not Min and type(fn) is not Max:
            return op
        column = fn.get_target_column()
        if column is None:
            return op
        if column not in columns:
            columns.append(column)

    pushed = scanner.push_min_max(columns=columns)
    if pushed is None or pushed is scanner:
        return op
    read = replace(read_files, scanner=pushed, min_max_pushdown_applied=True)
    return replace(op, input_dependencies=[read])


class PushdownMinMaxFiles(Rule):
    """Answer a global ``min()`` or ``max()`` from file statistics.

    See the module docstring.
    """

    @classmethod
    def dependencies(cls) -> List[Type[Rule]]:
        # ProjectionPushdown folds a ``Project`` between the ``Aggregate`` and
        # the ``ReadFiles`` (``select_columns(["x"]).min("x")``) so the
        # ``Aggregate`` sits directly on the read. Predicate and limit pushdown
        # move filters and limits into the scanner, which ``push_min_max``
        # needs to see to stay exact.
        return [ProjectionPushdown, PredicatePushdown, LimitPushdownRule]

    def apply(self, plan: LogicalPlan) -> LogicalPlan:  # pyrefly: ignore[bad-override]
        dag = plan.dag._apply_transform(_rewrite)
        return plan if dag is plan.dag else LogicalPlan(dag, plan.context)
