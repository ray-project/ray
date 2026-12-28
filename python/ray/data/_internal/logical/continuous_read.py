"""What a plan may do with a continuous read.

A continuous read (``PollFiles``) never runs out of input. An operation that
needs all of its input, or a sink that commits once every write is done, would
never finish, so the plan is rejected before it runs. A ``Limit`` makes the
data after it finite again.
"""

from typing import Dict

from ray.data._internal.datasource.kafka_datasink import KafkaDatasink
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan
from ray.data._internal.logical.operators import (
    AbstractMap,
    Download,
    Limit,
    PollFiles,
    StreamingSplit,
    Write,
)
from ray.data.datasource.file_datasink import _FileDatasink

# Operations that handle each block on its own, so they keep streaming.
_STREAMING_OPS = (AbstractMap, Download, Limit, StreamingSplit)
# Sinks whose write tasks each leave final output, with nothing to commit at
# the end.
_STREAMING_SINKS = (_FileDatasink, KafkaDatasink)


def is_unbounded(op: LogicalOperator) -> bool:
    """Whether ``op`` outputs data from a continuous read without a limit."""
    if isinstance(op, PollFiles):
        return True
    if isinstance(op, Limit):
        return False
    return any(is_unbounded(dep) for dep in op.input_dependencies)


def check_unbounded_plan(plan: LogicalPlan) -> None:
    """Raise ``ValueError`` if ``plan`` can't run on a continuous read.

    Args:
        plan: The plan to run.

    Raises:
        ValueError: If an operation needs all the data of a continuous read, a
            sink commits only once every write is done, or job-level
            checkpointing is on.
    """
    unbounded: Dict[LogicalOperator, bool] = {}
    for op in plan.dag.post_order_iter():
        if isinstance(op, PollFiles):
            unbounded[op] = True
            continue
        reads_unbounded = any(unbounded[dep] for dep in op.input_dependencies)
        if reads_unbounded:
            _check_streams(op)
        unbounded[op] = reads_unbounded and not isinstance(op, Limit)

    if any(unbounded.values()) and plan.context.checkpoint_config is not None:
        raise ValueError(
            "Job-level checkpointing doesn't support continuous reads. Unset "
            "DataContext.checkpoint_config."
        )


def _check_streams(op: LogicalOperator) -> None:
    if isinstance(op, Write):
        sink = op.datasink_or_legacy_datasource
        if not isinstance(sink, _STREAMING_SINKS):
            raise ValueError(
                f"{type(sink).__name__} commits once all data is written, which "
                "never happens on a continuous read. Write to files or Kafka, or "
                "call limit() first."
            )
    elif not isinstance(op, _STREAMING_OPS):
        raise ValueError(
            f"{op.name} needs all of its input, which never ends on a continuous "
            "read. Call limit() before it."
        )
