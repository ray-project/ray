"""Skip the parts of files that a top-N over a file read can't use.

The rule matches a ``TopN`` directly over a ``ReadFiles`` and pushes its first
sort column, direction and limit to the scanner through
``SupportsTopNPushdown``. The plan keeps its shape and the ``TopN`` is
unchanged; ``DeriveListFilesPushdown`` then hands the top-N to the ``ListFiles``
that feeds the read, whose indexer leaves out the parts of files whose metadata
puts every sort key strictly after ``limit`` other rows::

    TopN(key, limit)                  TopN(key, limit)
          |                                 |
    ReadFiles(scanner)       ->       ReadFiles(scanner.push_top_n(...))
          |                                 |
    ListFiles                         ListFiles(top_n=...)
                                            |  per part of a file:
                                            |  every key past the threshold -> skipped
                                            |  otherwise                    -> listed

Design decisions:

- Only the first sort column prunes. A row whose first key sorts strictly
  after ``limit`` rows' first keys is out whatever its other keys are.
- The rule doesn't apply under ``preserve_order``. Skipping holds parts back
  and lists them out of file order, which changes which of several rows tied
  on every sort key an ordered run returns.
- The rule doesn't apply when rows the listing counts may never reach the
  ``TopN``: a checkpoint filters finished rows out after the read, and
  ``max_errored_blocks`` lets a read task that fails drop its rows.
- A scanner declines (returns ``None``) when it can't be exact; see
  ``SupportsTopNPushdown``.
"""

from dataclasses import replace
from typing import List, Type

from ray.data._internal.datasource_v2.interfaces.pushdown import (
    SupportsTopNPushdown,
    TopNPushdown,
)
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan, Rule
from ray.data._internal.logical.operators import TopN
from ray.data._internal.logical.operators.read_operator import ReadFiles
from ray.data._internal.logical.rules.predicate_pushdown import PredicatePushdown
from ray.data._internal.logical.rules.projection_pushdown import ProjectionPushdown
from ray.data._internal.logical.rules.top_n_rewrite import TopNRewriteRule


def _rewrite(op: LogicalOperator) -> LogicalOperator:
    if not isinstance(op, TopN):
        return op
    read_files = op.input_dependencies[0]
    if not isinstance(read_files, ReadFiles) or read_files.block_udf is not None:
        return op
    scanner = read_files.scanner
    if not isinstance(scanner, SupportsTopNPushdown):
        return op
    pushed = scanner.push_top_n(
        top_n=TopNPushdown(
            column=op.sort_key.get_columns()[0],
            descending=op.sort_key.get_descending()[0],
            limit=op.limit,
        )
    )
    if pushed is None or pushed is scanner:
        return op
    return replace(op, input_dependencies=[replace(read_files, scanner=pushed)])


class PushdownTopNFiles(Rule):
    """Skip the parts of files that a top-N over a file read can't use.

    See the module docstring.
    """

    @classmethod
    def dependencies(cls) -> List[Type[Rule]]:
        # TopNRewriteRule creates the ``TopN``. ProjectionPushdown folds a
        # ``Project`` between it and the ``ReadFiles`` so the ``TopN`` sits
        # directly on the read. PredicatePushdown moves filters into the
        # scanner; the listing counts only rows that pass them.
        return [TopNRewriteRule, ProjectionPushdown, PredicatePushdown]

    def apply(self, plan: LogicalPlan) -> LogicalPlan:  # pyrefly: ignore[bad-override]
        context = plan.context
        if (
            context.execution_options.preserve_order
            or context.checkpoint_config is not None
            or context.max_errored_blocks != 0
        ):
            return plan
        dag = plan.dag._apply_transform(_rewrite)
        return plan if dag is plan.dag else LogicalPlan(dag, plan.context)
