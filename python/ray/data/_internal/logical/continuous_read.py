"""What a plan may do with a continuous read.

A continuous read (``PollFiles``) never runs out of input. An operation that
needs all of its input, or a sink that commits once every write is done, would
never finish, so the plan is rejected before it runs. A ``Limit`` makes the
data after it finite again.
"""

from ray.data._internal.datasource.kafka_datasink import KafkaDatasink
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan
from ray.data._internal.logical.operators import (
    AbstractOneToOne,
    Limit,
    PollFiles,
    StreamingSplit,
    Write,
)
from ray.data.datasource.file_datasink import _FileDatasink

# Operations that handle each block on its own, so they keep streaming.
_STREAMING_OPS = (AbstractOneToOne, StreamingSplit)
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
        ValueError: If an operation other than a per-block one reads a
            continuous read, a sink commits only once every write is done, or
            job-level checkpointing is on.
    """
    ops = list(plan.dag.post_order_iter())
    for op in ops:
        if not any(is_unbounded(dep) for dep in op.input_dependencies):
            continue
        if not isinstance(op, _STREAMING_OPS):
            raise ValueError(
                f"{op.name} isn't supported on a continuous read, which never "
                "ends. Only per-block operations, limit() and streaming_split() "
                "are. Call limit() before it."
            )
        if isinstance(op, Write) and not isinstance(
            op.datasink_or_legacy_datasource, _STREAMING_SINKS
        ):
            raise ValueError(
                f"{type(op.datasink_or_legacy_datasource).__name__} commits once "
                "all data is written, which never happens on a continuous read. "
                "Write to files or Kafka, or call limit() first."
            )

    # The planner would enable checkpointing for a continuous write, since
    # ReadFiles supports it, but restoring never-ending reads isn't supported
    # yet. Raise instead of the planner's warn-and-disable: a job that never
    # ends would otherwise run without the checkpointing the user asked for.
    if plan.context.checkpoint_config is not None and any(
        isinstance(op, PollFiles) for op in ops
    ):
        raise ValueError(
            "Job-level checkpointing doesn't support continuous reads. Unset "
            "DataContext.checkpoint_config."
        )
