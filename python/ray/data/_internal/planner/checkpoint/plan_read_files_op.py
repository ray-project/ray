"""Checkpoint-aware planner for the V2 ``ReadFiles`` logical operator.

Mirrors :func:`plan_read_op_with_checkpoint_filter` (the V1 ``Read``
variant) so V2 uses the same wrapping ActorPool ``CheckpointFilter``
``MapOperator`` downstream of the read: same
``_CheckpointFilterFn`` / ``_get_checkpoint_map_transformer``, same
memory reservation formula, and ``supports_fusion=False`` so the
filter stays a distinct op.

Registered via ``Planner._get_plan_fns_for_checkpointing`` so it only
runs when ``DataContext.checkpoint_config`` is set *and* the logical
plan is a ``Write`` or ``StreamingSplit`` with a ``ReadFiles`` at the
leaf. V2's plain ``plan_read_files_op`` stays checkpoint-unaware; this
file is the only place V2 reads pick up a checkpoint filter.
"""
from dataclasses import replace
from typing import List, Optional

import pyarrow
import pyarrow.fs

from ray.data._internal.datasource_v2.interfaces.pushdown import SupportsMinMaxPushdown
from ray.data._internal.execution.interfaces import PhysicalOperator
from ray.data._internal.logical.operators import ReadFiles
from ray.data._internal.planner.checkpoint.plan_read_op import (
    apply_checkpoint_filter,
    load_id_checkpoint,
)
from ray.data._internal.planner.plan_read_files_op import plan_read_files_op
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


def plan_read_files_op_with_checkpoint_filter(
    data_file_dir: Optional[str],
    data_file_filesystem: Optional["pyarrow.fs.FileSystem"],
    op: ReadFiles,
    physical_children: List[PhysicalOperator],
    data_context: DataContext,
) -> PhysicalOperator:
    """Restore real rows before constructing the physical read."""
    checkpoint = load_id_checkpoint(data_context, data_file_dir, data_file_filesystem)
    if checkpoint is None:
        return plan_read_files_op(op, physical_children, data_context)
    read = plan_read_files_op(_without_min_max(op), physical_children, data_context)
    return apply_checkpoint_filter(read, data_context, checkpoint)
