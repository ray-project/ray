"""Bind V2 read columns to the checkpoint loaded for this execution."""

from dataclasses import replace
from functools import partial
from typing import Callable, Dict, List, Optional, Tuple

from ray.data._internal.datasource_v2.interfaces.pushdown import (
    SupportsColumnPruning,
    SupportsLimitPushdown,
    SupportsMinMaxPushdown,
)
from ray.data._internal.datasource_v2.interfaces.scanner import Scanner
from ray.data._internal.execution.interfaces import PhysicalOperator
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan
from ray.data._internal.logical.operators import ReadFiles
from ray.data._internal.logical.rules.derive_list_files_pushdown import (
    DeriveListFilesPushdown,
)
from ray.data._internal.planner.checkpoint.plan_read_op import (
    IdCheckpoint,
    apply_checkpoint_filter,
    load_id_checkpoint,
)
from ray.data._internal.planner.plan_read_files_op import plan_read_files_op
from ray.data.checkpoint.checkpoint_filter import NumpyArrayBasedCheckpointFilter
from ray.data.checkpoint.interfaces import InvalidCheckpointingConfig
from ray.data.context import DataContext


def _without_min_max(op: ReadFiles) -> ReadFiles:
    """A checkpoint must filter real rows, including non-extremal IDs."""
    if not op.min_max_pushdown_applied:
        return op
    scanner = op.scanner
    assert isinstance(scanner, SupportsMinMaxPushdown)
    try:
        scanner = scanner.without_min_max()
    except NotImplementedError as exc:
        raise InvalidCheckpointingConfig(
            f"{type(scanner).__name__} must implement without_min_max() to "
            "restore a checkpoint after min/max pushdown."
        ) from exc
    return replace(op, scanner=scanner, min_max_pushdown_applied=False)


def _restore_read(op: ReadFiles, config) -> Tuple[ReadFiles, Optional[List[str]]]:
    """Read extra filter inputs only until the checkpoint actor has run."""
    op = _without_min_max(op)
    scanner = op.scanner
    # The logical Limit must run after checkpoint filtering.
    if isinstance(scanner, SupportsLimitPushdown) and scanner.limit is not None:
        scanner = replace(scanner, limit=None)

    output = None
    if isinstance(scanner, SupportsColumnPruning):
        projected = scanner.pruned_column_names()
        # prune_columns intersects with the previous projection. Rebuild from
        # the source selection, retaining pushed predicates and snapshot state.
        source = replace(scanner, columns=op.source_columns)
        custom = config.checkpoint_filter_cls not in (
            None,
            NumpyArrayBasedCheckpointFilter,
        )
        key = config.id_column
        if custom or op.block_udf is not None:
            # Neither a custom filter nor an opaque post-read transform
            # declares its dependencies.
            scanner = source
        else:
            schema = source.read_schema()
            if schema is not None and schema.get_field_index(key) < 0:
                raise InvalidCheckpointingConfig(
                    f"Checkpoint ID column {key!r} is missing from the source "
                    "selection. Include it in the read's columns."
                )
            if projected is not None and key not in projected:
                scanner = source.prune_columns([*projected, key])
        if projected is not None and scanner.pruned_column_names() != projected:
            output = list(projected)
    assert isinstance(scanner, Scanner)
    return replace(op, scanner=scanner), output


def prepare_checkpoint_reads(
    plan: LogicalPlan, data_file_dir, data_file_filesystem
) -> Tuple[LogicalPlan, Callable]:
    """Resolve IDs once, before planning any of the upstream listings."""
    if not any(isinstance(op, ReadFiles) for op in plan.dag.post_order_iter()):
        return plan, plan_read_files_op
    checkpoint = load_id_checkpoint(plan.context, data_file_dir, data_file_filesystem)
    if checkpoint is None:
        return plan, plan_read_files_op

    projections: Dict[ReadFiles, List[str]] = {}

    def bind(op: LogicalOperator) -> LogicalOperator:
        if not isinstance(op, ReadFiles):
            return op
        read, output = _restore_read(op, plan.context.checkpoint_config)
        # Re-derive listing constraints before the child is planned. In
        # particular its old column list could exclude the ID or filter input.
        read = DeriveListFilesPushdown().apply(LogicalPlan(read, plan.context)).dag
        assert isinstance(read, ReadFiles)
        if output is not None:
            projections[read] = output
        return read

    dag = plan.dag._apply_transform(bind)
    return LogicalPlan(dag, plan.context), partial(
        plan_read_files_op_with_checkpoint_filter, checkpoint, projections
    )


def plan_read_files_op_with_checkpoint_filter(
    checkpoint: IdCheckpoint,
    projections: Dict[ReadFiles, List[str]],
    op: ReadFiles,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> PhysicalOperator:
    """Drop restoration-only columns inside the existing non-fusible actor."""
    physical_read_op = plan_read_files_op(op, physical_children, data_context)
    return apply_checkpoint_filter(
        physical_read_op, data_context, checkpoint, projections.get(op)
    )
