"""Ray Data usage-stats collector.

Accumulates per-execution usage data (environment, workload description,
performance) and flushes it to GCS via ``record_extra_usage_tag``.

The usage payload for each execution is assembled by :class:`UsageCallback`;
this module owns the builder functions collecting usage data and forwards each
entry to the cluster-wide :class:`UsageCollectionActor`, which owns the buffer of
recent executions and is the single writer of the GCS tag.
"""

import hashlib
import importlib.metadata
import logging
import os
from dataclasses import dataclass, field
from functools import cache
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple

from ray._common.usage.usage_lib import usage_stats_enabled
from ray._private.worker import global_worker
from ray.data._internal.logical.interfaces import LogicalOperator
from ray.data._internal.logical.operators import MapBatches
from ray.data._internal.usage.actor import get_or_create_usage_collection_actor
from ray.data._internal.usage.util import anonymize_op_name, query_prometheus_counters
from ray.data.block import VALID_BATCH_FORMATS, _apply_batch_format

if TYPE_CHECKING:
    from ray.data._internal.execution.interfaces.distribution_tracker import (
        DistributionTracker,
    )
    from ray.data._internal.execution.interfaces.physical_operator import (
        PhysicalOperator,
    )
    from ray.data._internal.execution.streaming_executor import StreamingExecutor
    from ray.data._internal.issue_detection.issue_detector import IssueType
    from ray.data._internal.logical.interfaces.logical_plan import LogicalPlan

logger = logging.getLogger(__name__)

# Cumulative cluster-wide counters (Prometheus metric names), scoped to the
# current session at query time via ``_session_scoped_metric_query``.
_SPILLED_BYTES_METRIC = "ray_spill_manager_objects_bytes"
_NODE_FAILURE_METRIC = "ray_node_failure_total"
_OOM_KILL_METRIC = "ray_memory_manager_worker_eviction_total"
_UNEXPECTED_WORKER_KILL_METRIC = "ray_node_manager_unexpected_worker_failure_total"
# Core worker counters for lost-object recovery and task retries.
_OBJECT_RECOVERY_ATTEMPTS_METRIC = "ray_object_recovery_attempts_total"
_TASK_RETRY_SUBMISSIONS_METRIC = "ray_task_retry_submissions_total"


@dataclass(frozen=True)
class OpConfig:
    """Configuration for an operator"""

    batch_format: Optional[str] = None


@dataclass(frozen=True)
class LogicalOp:
    """An operator in the plan"""

    usage_id: str
    name: str
    config: Optional[OpConfig] = None


@dataclass(frozen=True)
class PlanNode:
    """A node in the anonymized plan tree (one logical operator)."""

    usage_id: str
    op: str
    inputs: List["PlanNode"] = field(default_factory=list)


@dataclass(frozen=True)
class WorkloadInfo:
    """The anonymized plan tree, a human-readable rendering of it, and the
    per-op flat list (with config)."""

    plan: PlanNode
    plan_str: str
    ops: List[LogicalOp]
    # ``plan_str`` with each node suffixed by its usage_id, so a detected
    # issue's operator field can be located in the plan.
    plan_str_with_ids: Optional[str] = None


# Execution settings by name, as collected from ``_EXECUTION_SETTINGS``. Values
# are ``None`` or JSON scalars.
ContextInfo = Dict[str, Any]


@dataclass(frozen=True)
class EnvInfo:
    pyarrow: Optional[str]
    context: ContextInfo = field(default_factory=dict)


# Metric names shared by the poller (metric-value keys), the execution callback,
# and the PipelinePerf / LineageReconstructionInfo fields below. Keep these
# equal to the field names.
METRIC_BYTES_SPILLED = "bytes_spilled"
METRIC_NODE_DEATHS = "node_deaths"
METRIC_OOM_KILLS = "oom_kills"
METRIC_UNEXPECTED_WORKER_KILLS = "unexpected_worker_kills"
METRIC_OBJECT_RECONSTRUCTION_ATTEMPTS = "object_reconstruction_attempts"
METRIC_TASK_RETRIES = "task_retries"


@dataclass(frozen=True)
class MemoryStats:
    """Summary statistics over a stream of memory samples, in bytes."""

    num_samples: int
    min: Optional[float]
    max: Optional[float]
    mean: Optional[float]
    sum: Optional[float]
    variance: Optional[float]


@dataclass(frozen=True)
class LineageReconstructionInfo:
    # Lost objects that lineage reconstruction tried to rebuild. Counted per
    # object, so one re-run task producing many lost blocks counts many times.
    # Counted by Ray Data when ``env.context.enable_ray_data_reconstruction`` is
    # set (Ray Core lineage reconstruction is then off for the job), else by Ray
    # Core.
    object_reconstruction_attempts: Optional[int] = None
    # Failed tasks whose error was caused by a lost object (e.g. lineage
    # reconstruction failed or the object's owner died).
    num_object_lost_task_failures: Optional[int] = None


@dataclass(frozen=True)
class CheckpointInfo:
    """How much work the checkpoint already covered when this execution
    started, read from the loaded checkpoint rather than from task metrics."""

    # Whether this run resumed from a checkpoint with committed rows.
    checkpoint_restored: bool
    # Number of IDs in the loaded checkpoint, for both ``id_column`` and
    # ``generated_id_column`` checkpoints. ``id_column`` counts checkpoint rows
    # (duplicates included); ``generated_id_column`` counts distinct committed
    # rows. ``None`` from a custom checkpoint manager that doesn't report it.
    checkpoint_num_committed_ids: Optional[int] = None
    # On-disk size in bytes of the committed checkpoint files under
    # ``checkpoint_path`` (before any partition filter), for both checkpoint
    # modes. ``None`` when unavailable.
    checkpoint_committed_size_bytes: Optional[int] = None
    # Wall-clock seconds the driver spent waiting on the checkpoint load, for
    # both modes. ``id_column`` includes pending-checkpoint cleanup;
    # ``generated_id_column`` doesn't. Summed across reads (each loads it).
    # ``None`` from a custom checkpoint manager that doesn't report it.
    checkpoint_load_duration_s: Optional[float] = None
    # ``generated_id_column`` checkpoints (DSv2 Parquet-scanner reads): number of
    # files or row groups the loaded checkpoint records as fully committed. ``None``
    # for ``id_column`` checkpoints.
    checkpoint_num_done_read_units: Optional[int] = None
    # ``generated_id_column`` checkpoints: number of row groups the loaded
    # checkpoint records as partly committed. ``None`` for ``id_column`` checkpoints.
    checkpoint_num_partial_row_groups: Optional[int] = None


@dataclass(frozen=True)
class PipelinePerf:
    bytes_spilled: Optional[int]
    oom_kills: Optional[int] = None
    unexpected_worker_kills: Optional[int] = None
    node_deaths: Optional[int] = None
    # Task re-submissions, from both failure retries and lineage reconstruction.
    task_retries: Optional[int] = None
    # Ray Data's object store usage, sampled once per scheduling loop step.
    object_store_memory_bytes: Optional[MemoryStats] = None
    # Peak USS (heap) memory of each finished task, across all operators.
    task_max_uss_bytes: Optional[MemoryStats] = None
    lineage_reconstruction: Optional[LineageReconstructionInfo] = None
    # Set only when the planner enabled checkpointing for this execution.
    checkpoint: Optional[CheckpointInfo] = None


@dataclass(frozen=True)
class Issue:
    """An issue detected during execution, tied to an anonymized operator."""

    issue_type: str
    operator: str


# Globally unique per-execution id (uuid4 hex), the key for deduplicating
# executions in the usage buffer.
ExecutionId = str


@dataclass
class UsageInfo:
    """Per-execution usage payload: the entry buffered and flushed to GCS."""

    id: ExecutionId
    started_at: float
    env: EnvInfo
    workload: WorkloadInfo
    performance: Optional[PipelinePerf] = None
    detected_issues: List[Issue] = field(default_factory=list)


# A callable that records config information for a logical operator.
OpConfigFn = Callable[[LogicalOperator], Optional[OpConfig]]

# A callable that returns the anonymized name for a logical operator.
# Allows subclasses to add custom anonymization logic.
OpNameFn = Callable[[LogicalOperator], str]


def _checkpoint_write_num_threads(executor: "StreamingExecutor") -> Optional[int]:
    config = executor.checkpoint_config
    # ``CheckpointConfig`` doesn't validate this argument, so record it only
    # when it's an int. Any other value could be free-form user data.
    if config is None or not isinstance(config.write_num_threads, int):
        return None
    return config.write_num_threads


# Settings the ``StreamingExecutor`` ran with, recorded with each execution and
# keyed by name. Each maps to how to read it off the executor. Only add fields
# whose values are not user-defined data (no paths, names, or free-form strings).
_EXECUTION_SETTINGS: Dict[str, Callable[["StreamingExecutor"], Any]] = {
    "enable_ray_data_reconstruction": lambda executor: (
        executor.ray_data_reconstruction_enabled
    ),
    "checkpoint_enabled": lambda executor: executor.checkpoint_config is not None,
    "checkpoint_storage_backend": lambda executor: (
        config.backend.value if (config := executor.checkpoint_config) else None
    ),
    "checkpoint_write_num_threads": _checkpoint_write_num_threads,
}


def usage_collection_disabled() -> bool:
    """True when the user has opted out of usage stats (via
    ``RAY_USAGE_STATS_ENABLED=0``, ``ray disable-usage-stats``, or
    ``~/.ray/config.json``) or when ``RAY_DATA_USAGE_DISABLED=1`` is set.
    """
    return not usage_stats_enabled() or os.environ.get("RAY_DATA_USAGE_DISABLED") == "1"


def cluster_metrics_collection_disabled() -> bool:
    """True when ``RAY_DATA_USAGE_CLUSTER_METRICS_DISABLED=1`` is set. This
    turns off only the cluster metrics read from Prometheus (spilled bytes,
    node deaths, OOM kills, unexpected worker kills, object reconstruction
    attempts and task retries), so the rest of usage collection still runs.
    """
    return os.environ.get("RAY_DATA_USAGE_CLUSTER_METRICS_DISABLED") == "1"


def _session_name() -> Optional[str]:
    """This Ray session's name, used to scope Prometheus queries to this
    cluster. None if Ray isn't connected (before init / after shutdown).
    """
    node = global_worker.node
    if node is None:
        return None
    return node.session_name


def _session_scoped_metric_query(
    metric: str,
    session_name: Optional[str],
    extra_labels: Optional[Dict[str, str]] = None,
) -> str:
    """Cluster-wide ``sum`` of a metric counter, scoped to this session via the
    ``SessionName`` label plus any ``extra_labels``. Falls back to an unscoped
    sum when the session name is unknown.
    """
    labels = dict(extra_labels or {})
    if session_name:
        labels["SessionName"] = session_name
    if labels:
        matchers = ",".join(f"{k}='{v}'" for k, v in labels.items())
        selector = f"{metric}{{{matchers}}}"
    else:
        selector = metric
    return f"sum({selector})"


def collect_cluster_metrics() -> Dict[str, Optional[int]]:
    """Cluster-wide cumulative value of every cluster metric, keyed by metric
    name, read from Prometheus in a single request and scoped to this session.
    Every metric is None if the request failed.
    """
    return query_prometheus_counters(_cluster_metric_queries())


def _cluster_metric_queries() -> Dict[str, str]:
    """The PromQL for each cluster metric, keyed by metric name."""
    session_name = _session_name()
    return {
        # Spilled bytes.
        METRIC_BYTES_SPILLED: _session_scoped_metric_query(
            _SPILLED_BYTES_METRIC, session_name, {"State": "Spilled"}
        ),
        # Node failures.
        METRIC_NODE_DEATHS: _session_scoped_metric_query(
            _NODE_FAILURE_METRIC, session_name
        ),
        # OOM (memory-manager) worker evictions.
        METRIC_OOM_KILLS: _session_scoped_metric_query(_OOM_KILL_METRIC, session_name),
        # Unexpected (system-error) worker failures.
        METRIC_UNEXPECTED_WORKER_KILLS: _session_scoped_metric_query(
            _UNEXPECTED_WORKER_KILL_METRIC, session_name
        ),
        # Lineage reconstruction attempts for lost objects.
        METRIC_OBJECT_RECONSTRUCTION_ATTEMPTS: _session_scoped_metric_query(
            _OBJECT_RECOVERY_ATTEMPTS_METRIC, session_name, {"Type": "Reconstruct"}
        ),
        # Task retries.
        METRIC_TASK_RETRIES: _session_scoped_metric_query(
            _TASK_RETRY_SUBMISSIONS_METRIC, session_name
        ),
    }


def record_usage_info(info: UsageInfo) -> None:
    """Forward ``info`` to the cluster-wide ``UsageCollectionActor``, which
    buffers it (evicting the oldest entry when full) and flushes the merged
    buffer to GCS via ``record_extra_usage_tag``.

    The callback calls this both before execution starts (so attempted
    executions are captured even if the execution fails) and after it finishes
    (to overwrite the same entry with performance and issue data).

    Short-circuits when the user has opted out of Ray usage stats (via
    ``RAY_USAGE_STATS_ENABLED=0``, ``ray disable-usage-stats``, or
    ``~/.ray/config.json``) or when ``RAY_DATA_USAGE_DISABLED=1`` is set.
    """
    if usage_collection_disabled():
        return
    try:
        _send_to_usage_actor(info)
    except Exception:
        logger.debug("Failed to record usage info", exc_info=True)


def _send_to_usage_actor(info: UsageInfo) -> None:
    """Fire-and-forget the entry to the actor; never blocks the executor."""
    get_or_create_usage_collection_actor().record.remote(info)


def build_usage_id_map(
    logical_plan: "LogicalPlan",
    op_name_fn: Optional[OpNameFn] = None,
) -> Dict[int, str]:
    """Build the ``id(logical_op) -> usage_id`` map for a plan.

    The IDs are computed based on the hash of the (post-order index, anonymized name) tuple. These are
    used to identify logical ops after anonymization (i.e. MapBatches-<id1>, MapBatches-<id2>, etc.).

    Short-circuits to an empty map when the user has opted out of usage stats:
    without a recorded payload there is nothing for the IDs to reference.
    """
    if usage_collection_disabled():
        return {}
    if op_name_fn is None:
        op_name_fn = anonymize_op_name
    try:
        ordered_logical_ops: List[Tuple[LogicalOperator, str]] = []
        _build_plan(logical_plan.dag, ordered_logical_ops, op_name_fn)
        return {id(op): usage_id for op, usage_id in ordered_logical_ops}
    except Exception:
        logger.debug("Failed to build usage id map", exc_info=True)
        return {}


def physical_op_name_with_id(
    operator: "PhysicalOperator",
    usage_id_map: Optional[Dict[int, str]] = None,
    op_name_fn: Optional[OpNameFn] = None,
) -> str:
    """Anonymized name for a physical op. Fused ops join their constituent logical
    ops with '->' to signal operator fusion. We need physical op name as
    issues from the issue detector reference physical ops."""
    if op_name_fn is None:
        op_name_fn = anonymize_op_name
    logical_ops = operator._logical_operators
    if not logical_ops:
        return "Unknown"
    return "->".join(
        _logical_op_name_with_id(op, usage_id_map, op_name_fn) for op in logical_ops
    )


def _logical_op_name_with_id(
    logical_op: LogicalOperator,
    usage_id_map: Optional[Dict[int, str]] = None,
    op_name_fn: OpNameFn = anonymize_op_name,
) -> str:
    """Logical op is formatted as ``<anonymized_name>-<usage_id>``. The usage ID map is populated before execution starts in the usage callback."""
    name = op_name_fn(logical_op)
    if usage_id_map:
        # Correlate with the IDs assigned to the logical ops in the workload plan.
        usage_id = usage_id_map.get(id(logical_op))
        if usage_id is not None:
            return f"{name}-{usage_id}"
    return name


def collect_checkpoint_info(executor: "StreamingExecutor") -> Optional[CheckpointInfo]:
    """How this execution resumed from its checkpoint, or ``None`` when the
    planner didn't enable checkpointing. Only counts, never read unit ids
    (which hold file paths)."""
    # Lazy import: importing it at module load is circular with ``ray.data``.
    from ray.data.checkpoint.load_checkpoint_callback import LoadCheckpointCallback

    config = executor.checkpoint_config
    if config is None:
        return None
    callback = next(
        cb for cb in executor._callbacks if isinstance(cb, LoadCheckpointCallback)
    )
    if config.has_generated_id_column:
        checkpoint = callback._generated_id_checkpoint
        # The checkpoint isn't loaded on runs that don't restore (e.g. later
        # epochs).
        num_done = len(checkpoint.done_unit_ids) if checkpoint else 0
        num_partial = checkpoint.partial_masks.num_rows if checkpoint else 0
        restored = num_done + num_partial > 0
        return CheckpointInfo(
            checkpoint_restored=restored,
            checkpoint_num_committed_ids=(
                callback.num_checkpointed_ids if restored else 0
            ),
            checkpoint_committed_size_bytes=(
                callback.checkpoint_committed_size_bytes if restored else 0
            ),
            checkpoint_load_duration_s=(
                callback.checkpoint_load_duration_s if restored else 0.0
            ),
            checkpoint_num_done_read_units=num_done,
            checkpoint_num_partial_row_groups=num_partial,
        )
    if not callback.id_checkpoint_restored:
        return CheckpointInfo(
            checkpoint_restored=False,
            checkpoint_num_committed_ids=0,
            checkpoint_committed_size_bytes=0,
            checkpoint_load_duration_s=0.0,
        )
    assert callback.id_checkpoint_restored
    return CheckpointInfo(
        checkpoint_restored=True,
        checkpoint_num_committed_ids=callback.num_checkpointed_ids,
        checkpoint_committed_size_bytes=callback.checkpoint_committed_size_bytes,
        checkpoint_load_duration_s=callback.checkpoint_load_duration_s,
    )


def collect_memory_stats(
    tracker: Optional["DistributionTracker"],
) -> Optional[MemoryStats]:
    """Convert a ``DistributionTracker`` into ``MemoryStats``. None if the
    tracker has no samples."""
    if tracker is None or tracker.num_samples == 0:
        return None
    return MemoryStats(
        num_samples=tracker.num_samples,
        min=tracker.min,
        max=tracker.max,
        mean=tracker.mean,
        sum=tracker.mean * tracker.num_samples,
        variance=tracker.variance,
    )


def collect_issues(
    detected_issues: Optional[List[Tuple["IssueType", str]]],
) -> List[Issue]:
    """Convert (issue_type, operator) pairs into ``Issue`` records, mapping
    each ``IssueType`` enum to its string value."""
    if not detected_issues:
        return []
    return [
        Issue(issue_type=issue_type.value, operator=operator)
        for issue_type, operator in detected_issues
    ]


def collect_env(executor: "StreamingExecutor") -> EnvInfo:
    return EnvInfo(
        pyarrow=_safe_version("pyarrow"),
        context=collect_context(executor, _EXECUTION_SETTINGS),
    )


def collect_context(
    executor: "StreamingExecutor",
    readers: Dict[str, Callable[["StreamingExecutor"], Any]],
) -> ContextInfo:
    """Read each field in ``readers`` off ``executor``. Values other than
    ``None`` and JSON scalars are recorded as their string form. A field the
    executor doesn't have is recorded as ``None``."""
    result: ContextInfo = {}
    for name, read in readers.items():
        try:
            value = read(executor)
        except AttributeError:
            logger.debug(f"Failed to read context field {name}", exc_info=True)
            value = None
        result[name] = (
            value
            if value is None or isinstance(value, (bool, int, float, str))
            else str(value)
        )
    return result


def _safe_version(pkg: str) -> Optional[str]:
    try:
        return importlib.metadata.version(pkg)
    except importlib.metadata.PackageNotFoundError:
        return None


def collect_workload(
    logical_plan: "LogicalPlan",
    op_config_fn: Optional[OpConfigFn] = None,
    op_name_fn: Optional[OpNameFn] = None,
) -> WorkloadInfo:
    """Collect the anonymized plan tree, indented text rendering, and per-op
    config list in a single DAG walk.

    ``op_config_fn`` builds the per-op config; it defaults to ``collect_op_config``
    and is overridable if subclasses need to extract custom config info.
    ``op_name_fn`` anonymizes each operator's name; it defaults to
    ``anonymize_op_name`` and is overridable the same way.
    """
    if op_config_fn is None:
        op_config_fn = collect_op_config
    if op_name_fn is None:
        op_name_fn = anonymize_op_name
    dag = logical_plan.dag
    ordered_logical_ops: List[Tuple[LogicalOperator, str]] = []
    plan = _build_plan(dag, ordered_logical_ops, op_name_fn)
    usage_id_map = {id(op): usage_id for op, usage_id in ordered_logical_ops}
    return WorkloadInfo(
        plan=plan,
        plan_str=_format_plan_str(dag, op_name_fn),
        plan_str_with_ids=_format_plan_str(dag, op_name_fn, usage_id_map=usage_id_map),
        ops=_build_ops(ordered_logical_ops, op_config_fn, op_name_fn),
    )


def _build_plan(
    op: LogicalOperator,
    ordered_logical_ops: List[Tuple[LogicalOperator, str]],
    op_name_fn: OpNameFn,
) -> PlanNode:
    """Build the plan tree and record logical ops in post-order.

    Deduplicates shared operator instances (e.g. ``ds.zip(ds)``), so each
    operator is assigned a single usage_id even when reachable via multiple
    plan branches.
    """

    @cache
    def _build_cached(op: LogicalOperator) -> PlanNode:
        child_plans = [_build_cached(child) for child in op.input_dependencies]
        name = op_name_fn(op)
        usage_id = make_usage_op_id(len(ordered_logical_ops), name)
        ordered_logical_ops.append((op, usage_id))
        return PlanNode(usage_id=usage_id, op=name, inputs=child_plans)

    return _build_cached(op)


def _build_ops(
    ordered_logical_ops: List[Tuple[LogicalOperator, str]],
    op_config_fn: OpConfigFn,
    op_name_fn: OpNameFn,
) -> List[LogicalOp]:
    """Build the flat logical-op list from the canonical post-order traversal."""
    ops: List[LogicalOp] = []
    for op, usage_id in ordered_logical_ops:
        name = op_name_fn(op)
        ops.append(
            LogicalOp(
                usage_id=usage_id,
                name=name,
                config=op_config_fn(op),
            )
        )
    return ops


def collect_op_config(op: LogicalOperator) -> Optional[OpConfig]:
    # MapBatches is the only operator with a user-facing batch_format.
    if not isinstance(op, MapBatches):
        return None
    batch_format = op.batch_format
    if batch_format == "default":
        batch_format = _apply_batch_format(batch_format)
    if batch_format in VALID_BATCH_FORMATS:
        return OpConfig(batch_format=batch_format)
    logger.debug(f"Unexpected batch format: {batch_format!r}")
    return OpConfig(batch_format="unknown")


def make_usage_op_id(index: int, name: str) -> str:
    return hashlib.sha256(f"{index}:{name}".encode()).hexdigest()[:4]


def _format_plan_str(
    op: LogicalOperator,
    op_name_fn: OpNameFn = anonymize_op_name,
    depth: int = 0,
    usage_id_map: Optional[Dict[int, str]] = None,
) -> str:
    """Render the anonymized DAG as an indented tree, using ``op_name_fn`` to
    avoid leaking UDF / datasource details. When ``usage_id_map`` is given,
    each node is suffixed with its usage_id.
    """
    name = _logical_op_name_with_id(op, usage_id_map, op_name_fn)
    if depth == 0:
        line = f"{name}\n"
    else:
        line = f"{' ' * ((depth - 1) * 3)}+- {name}\n"
    for child in op.input_dependencies:
        line += _format_plan_str(child, op_name_fn, depth + 1, usage_id_map)
    return line
