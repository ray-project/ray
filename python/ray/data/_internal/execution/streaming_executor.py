import logging
import math
import os
import threading
import time
import typing
from typing import Dict, List, Optional, Tuple

import ray
from ray.data._internal.actor_autoscaler import (
    create_actor_autoscaler,
)
from ray.data._internal.cluster_autoscaler import (
    ClusterAutoscaler,
    create_cluster_autoscaler,
)
from ray.data._internal.execution import create_ranker
from ray.data._internal.execution.backpressure_policy import (
    BackpressurePolicy,
    get_backpressure_policies,
)
from ray.data._internal.execution.block_ref_counter import (
    BlockRefCounter,
    NoOpBlockRefCounter,
)
from ray.data._internal.execution.bundle_queue import ExactMultipleSize
from ray.data._internal.execution.dataset_state import DatasetState
from ray.data._internal.execution.execution_callback import ExecutionCallback
from ray.data._internal.execution.execution_flags import actor_only_backend_enabled
from ray.data._internal.execution.external_consumer_tasks import (
    ExternalConsumerTasks,
)
from ray.data._internal.execution.interfaces import (
    ExecutionOptions,
    Executor,
    OutputIterator,
    PhysicalOperator,
    RefBundle,
)
from ray.data._internal.execution.lineage_tracker import LineageTracker
from ray.data._internal.execution.metadata_fetcher import make_metadata_fetcher
from ray.data._internal.execution.no_progress_guard import (
    NoProgressGuard,
    check_timeout_setting,
    running_operators_lines,
)
from ray.data._internal.execution.operators.base_physical_operator import (
    InternalQueueOperatorMixin,
)
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.lineage_reconstruction_mixin import (
    LineageReconstructionMixin,
)
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.operators.output_splitter import OutputSplitter
from ray.data._internal.execution.resource_bank import ResourceBank, ResourceBankBase
from ray.data._internal.execution.resource_manager import (
    ResourceManager,
)
from ray.data._internal.execution.streaming_executor_state import (
    WAIT_FOR_TASK_COMPLETION_TIMEOUT_S,
    CompletedTasks,
    OpState,
    OutputBackpressureGuard,
    Topology,
    build_streaming_topology,
    format_op_state_summary,
    process_completed_tasks,
    process_external_consumer_tasks,
    select_operator_to_run,
    update_operator_states,
)
from ray.data._internal.logging import (
    get_log_directory,
    register_dataset_logger,
    unregister_dataset_logger,
)
from ray.data._internal.metadata_exporter import (
    Topology as TopologyMetadata,
    sanitize_for_struct,
)
from ray.data._internal.operator_schema_exporter import (
    OperatorSchema,
    get_operator_schema_exporter,
)
from ray.data._internal.progress import get_progress_manager
from ray.data._internal.stats import DatasetStats, Timer, _StatsManager
from ray.data._internal.stats_summary_actor import report_stats_summary
from ray.data.context import OK_PREFIX, WARN_PREFIX, DataContext
from ray.data.exceptions import ExecutionTimeoutError
from ray.exceptions import UserCodeException
from ray.util.debug import log_once
from ray.util.metrics import Gauge

if typing.TYPE_CHECKING:
    from ray.data._internal.execution.interfaces.op_runtime_metrics import (
        OpRuntimeMetrics,
    )
    from ray.data._internal.issue_detection.issue_detector_manager import (
        IssueDetectorManager,
    )
    from ray.data._internal.progress.base_progress import BaseExecutionProgressManager
    from ray.data.block import Schema

logger = logging.getLogger(__name__)

# Interval for logging execution progress updates and operator metrics.
DEBUG_LOG_INTERVAL_SECONDS = 5

# Maximum string/sequence length for DataContext logging. Set high to avoid truncation
# while still protecting against pathological cases.
DATA_CONTEXT_LOG_TRUNCATE_LENGTH = 10000

# Visible for testing.
_num_shutdown = 0


# Extra environment variables to log that don't start with RAY_DATA.
_EXTRA_ENV_VARS_TO_LOG = (
    # We historically recommended users configure this value. If a Ray Data job uses
    # more object store memory than expected, it's worth checking how this environment
    # variable has been configured.
    "RAY_DEFAULT_OBJECT_STORE_MEMORY_PROPORTION",
)


def _log_ray_data_env_vars() -> None:
    env_vars = {
        k: v
        for k, v in os.environ.items()
        if k.startswith("RAY_DATA") or k in _EXTRA_ENV_VARS_TO_LOG
    }
    if env_vars:
        formatted = ", ".join(f"{k}={v}" for k, v in sorted(env_vars.items()))
        logger.debug(f"RAY_DATA environment variables: {formatted}")
    else:
        logger.debug("No RAY_DATA environment variables set.")


def _reconstruction_unsupported_reason(
    dag: PhysicalOperator,
    options: ExecutionOptions,
    tracks_external_consumer_tasks: bool = False,
) -> Optional[str]:
    """Why Ray Data lineage reconstruction can't run this plan, or ``None``.

    Only plans made entirely of map operators fed by a source are supported,
    optionally ending in a split whose consumers report the tasks that consume
    its outputs.

    A map operator whose bundler slices blocks (strict streaming repartition) is
    not supported either: it splits one block across several tasks, but the
    lineage graph records whole-block dependencies, so reconstructing any of
    those tasks would drop or duplicate rows. An equal split also slices blocks,
    but in a task that writes each slice to a new block. The lineage graph has
    no record of those blocks, so losing one fails the dataset instead.

    ``preserve_order`` is not supported either. A reconstruction attempt is
    submitted under a fresh task index, so the ordered output queue would emit
    the re-produced rows after every task submitted before it.

    Args:
        dag: The physical plan's output operator.
        options: The execution options of the dataset being executed.
        tracks_external_consumer_tasks: Whether the executor's external
            consumers report every task that consumes its outputs. See
            ``StreamingExecutor.enable_external_consumer_tasks``.

    Returns:
        A reason for the warning log, or ``None`` if the plan is supported.
    """
    if options.preserve_order:
        return "it runs with preserve_order=True"
    for op in dag.post_order_iter():
        if isinstance(op, InputDataBuffer):
            continue
        if isinstance(op, MapOperator) and not isinstance(
            op._block_ref_bundler._strategy, ExactMultipleSize
        ):
            continue
        # A split's outputs are only covered when its consumers report the
        # tasks that consume them, so a pull-based split stays unsupported.
        if isinstance(op, OutputSplitter) and tracks_external_consumer_tasks:
            continue
        return f"it contains operator {op.name!r}"
    return None


def _disable_data_reconstruction_if_unsupported(
    dag: PhysicalOperator,
    options: ExecutionOptions,
    dataset_id: str,
    tracks_external_consumer_tasks: bool = False,
) -> bool:
    """Whether Ray Data lineage reconstruction must be disabled for this plan
    (see ``_reconstruction_unsupported_reason``).

    Warns once per dataset when disabling, since Ray Core lineage reconstruction
    is also off for this job and a lost object will fail the dataset.

    Args:
        dag: The physical plan's output operator.
        options: The execution options of the dataset being executed.
        dataset_id: The ID of the dataset being executed.
        tracks_external_consumer_tasks: Whether the executor's external
            consumers report every task that consumes its outputs. See
            ``StreamingExecutor.enable_external_consumer_tasks``.

    Returns:
        True if the plan contains an operator reconstruction does not support,
        or requires ordered output.
    """
    reason = _reconstruction_unsupported_reason(
        dag, options, tracks_external_consumer_tasks
    )
    if reason is None:
        return False
    if log_once(f"ray_data_reconstruction_unsupported_{dataset_id}"):
        logger.warning(
            f"Ray Data lineage reconstruction is disabled for dataset "
            f"{dataset_id}: {reason}, which reconstruction doesn't support. Ray "
            "Core lineage reconstruction is also disabled for this job, so a lost "
            "object will fail the dataset."
        )
    return True


def _mark_external_consumer_producer(dag: PhysicalOperator) -> None:
    """Mark the operator whose outputs leave the executor to external consumer
    tasks, so its reconstructed outputs aren't released to an operator.

    Args:
        dag: The physical plan's output operator.
    """
    if isinstance(dag, OutputSplitter):
        producer = dag.input_dependencies[0]
    else:
        producer = dag
    # A producer that isn't lineage-tracked runs no tasks to reconstruct.
    if isinstance(producer, LineageReconstructionMixin):
        producer.set_has_external_consumer()


class StreamingExecutor(Executor, threading.Thread):
    """A streaming Dataset executor.

    This implementation executes Dataset DAGs in a fully streamed way. It runs
    by setting up the operator topology, and then routing blocks through operators in
    a way that maximizes throughput under resource constraints.
    """

    UPDATE_METRICS_INTERVAL_S: float = 5.0

    def __init__(
        self,
        data_context: DataContext,
        dataset_id: str = "unknown_dataset",
        has_external_consumer: bool = True,
    ):
        """Initialize the executor.

        Args:
            data_context: The DataContext for this execution.
            dataset_id: The ID of the dataset being executed.
            has_external_consumer: Whether an external consumer (an iterator
                or ``streaming_split``) pulls the output. False when the caller
                drains every output bundle itself (``Dataset.materialize`` and
                ``write_datasink``); the terminal operator's output reads then
                skip the resource-budget limit.
        """
        self._data_context = data_context
        self._has_external_consumer = has_external_consumer
        # Resolved once so the backend can't change mid-execution.
        self._actor_only_backend = actor_only_backend_enabled(data_context)
        self._ranker = create_ranker()
        self._start_time: Optional[float] = None
        self._initial_stats: Optional[DatasetStats] = None
        self._final_stats: Optional[DatasetStats] = None
        self._progress_manager: Optional["BaseExecutionProgressManager"] = None
        self._callbacks: List["ExecutionCallback"] = []

        # The executor can be shutdown while still running.
        self._shutdown_lock = threading.RLock()
        self._execution_started = False
        self._shutdown = False
        # Wakes the scheduling loop from its end-of-step wait. Set by consumer
        # activity, by the metadata fetcher publishing results, and by
        # shutdown().
        self._scheduler_wakeup = threading.Event()

        # Internal execution state shared across thread boundaries. We run the control
        # loop on a separate thread so that it doesn't become stalled between
        # generator `yield`s.
        self._topology: Optional[Topology] = None
        self._output_node: Optional[Tuple[PhysicalOperator, OpState]] = None
        self._backpressure_policies: List[BackpressurePolicy] = []
        self._op_schema: Dict[PhysicalOperator, Schema] = {}
        self._lineage_tracker: Optional[LineageTracker] = None
        # Live object-store accounting. Only the actor-only backend feeds it, so
        # it stays None (and every ResourceBank method is unreachable) otherwise.
        self._resource_bank: Optional[ResourceBankBase] = (
            ResourceBank(
                data_context=data_context,
                has_external_consumer=self._has_external_consumer,
            )
            if self._actor_only_backend
            else None
        )

        self._dataset_id = dataset_id
        # Set by IssueDetectionExecutionCallback when issue detection is registered;
        # otherwise remains None. Access via the issue_detector_manager property.
        self._issue_detector_manager: Optional["IssueDetectorManager"] = None
        # Stores if an operator is completed,
        # used for marking when an op has just completed.
        self._has_op_completed: Optional[Dict[PhysicalOperator, bool]] = None
        self._max_errored_blocks = self._data_context.max_errored_blocks
        self._num_errored_blocks = 0

        self._last_debug_log_time = 0

        self._data_context.set_dataset_logger_id(
            register_dataset_logger(self._dataset_id)
        )

        # This stores the last time we updated the metrics.
        # This allows us to update metrics on some interval,
        # by comparing it with the current timestamp.
        self._metrics_last_updated: float = 0.0

        self._sched_loop_duration_s = Gauge(
            "data_sched_loop_duration_s",
            description="Duration of the scheduling loop in seconds",
            tag_keys=("dataset",),
        )

        # Resolves pulled (block_ref, meta_ref) pairs into emitted RefBundles.
        # The threaded fetcher (default) fetches metadata on a background thread
        # so the scheduling loop never blocks on ``ray.get(meta_refs)``; the
        # inline fetcher reproduces the synchronous, master-identical path.
        # Its published results wake the end-of-step wait, so they're emitted
        # without waiting out the timeout.
        self._metadata_fetcher = make_metadata_fetcher(
            on_results=self._scheduler_wakeup.set
        )

        # Tasks outside the executor that consume its outputs, such
        # as the push-based split's delivery of a block to a train worker. None
        # unless `enable_external_consumer_tasks` was called.
        self._external_consumer_tasks: Optional[ExternalConsumerTasks] = None

        Executor.__init__(self, self._data_context.execution_options)
        thread_name = f"StreamingExecutor-{self._dataset_id}"
        threading.Thread.__init__(self, daemon=True, name=thread_name)

    @property
    def issue_detector_manager(self) -> Optional["IssueDetectorManager"]:
        """The issue detector manager, or None if issue detection isn't registered."""
        return self._issue_detector_manager

    @property
    def ray_data_reconstruction_enabled(self) -> bool:
        """Whether this execution runs Ray Data lineage reconstruction: the
        context requested it and the DAG supports it. False before ``execute``."""
        return self._lineage_tracker is not None

    def execute(
        self,
        dag: PhysicalOperator,
        initial_stats: Optional[DatasetStats] = None,
        callbacks: Optional[List] = None,
    ) -> OutputIterator:
        """Executes the DAG using a streaming execution strategy.

        We take an event-loop approach to scheduling. We block on the next scheduling
        event using `ray.wait`, updating operator state and dispatching new tasks.
        """

        if callbacks is not None:
            self._callbacks = callbacks
        else:
            self._callbacks = []

        self._initial_stats = initial_stats
        self._execution_timeout_s = self._data_context.execution_timeout_s
        check_timeout_setting("execution_timeout_s", self._execution_timeout_s)
        self._start_time = time.perf_counter()

        if logger.isEnabledFor(logging.DEBUG):
            _log_ray_data_env_vars()

        if not isinstance(dag, InputDataBuffer):
            if self._data_context.print_on_execution_start:
                message = f"Starting execution of Dataset {self._dataset_id}."
                log_path = get_log_directory()
                if log_path is not None:
                    message += f" Full logs are in {log_path}"
                logger.info(message)
                logger.info(
                    f"Execution plan of Dataset {self._dataset_id}: {dag.dag_str}"
                )

            # Log the full DataContext for traceability
            if logger.isEnabledFor(logging.DEBUG) and log_once(
                f"ray_data_log_context_{self._dataset_id}"
            ):
                logger.debug(
                    f"Data Context for dataset {self._dataset_id}:\n%s",
                    sanitize_for_struct(
                        self._data_context,
                        truncate_length=DATA_CONTEXT_LOG_TRUNCATE_LENGTH,
                    ),
                )

        # Setup the streaming DAG topology and start the runner thread.
        self._lineage_tracker = None
        if (
            self._data_context.enable_ray_data_reconstruction
            and not _disable_data_reconstruction_if_unsupported(
                dag,
                self._options,
                self._dataset_id,
                self._external_consumer_tasks is not None,
            )
        ):
            self._lineage_tracker = LineageTracker()
            if self._external_consumer_tasks is not None:
                _mark_external_consumer_producer(dag)
        self._block_ref_counter = (
            NoOpBlockRefCounter() if self._actor_only_backend else BlockRefCounter()
        )
        self._topology = build_streaming_topology(
            dag,
            self._options,
            self._block_ref_counter,
            self._lineage_tracker,
            resource_bank=self._resource_bank,
        )

        if self._actor_only_backend:
            # Reject shuffle / all-to-all ops and unsupported options here,
            # while the topology is still just a plan: the actor-only backend
            # has no implementation for them and would otherwise stall midway.
            from ray.data._internal.experimental.execution.topology_validation import (
                validate_actor_only_supported_topology,
            )

            validate_actor_only_supported_topology(self._topology, self._options)
            # Actors are never restarted, so only Ray Data lineage
            # reconstruction can recover a lost actor or node. Without it the
            # dataset still runs, but the first such loss fails it. A plan
            # reconstruction doesn't support (split, union, mix, limit) also
            # runs without it; `_disable_data_reconstruction_if_unsupported`
            # already warned.
            if not self._data_context.enable_ray_data_reconstruction and log_once(
                f"ray_data_actor_only_without_reconstruction_{self._dataset_id}"
            ):
                logger.warning(
                    f"Dataset {self._dataset_id} runs on the actor-only backend "
                    "without Ray Data lineage reconstruction. Its actors are never "
                    "restarted, so losing an actor or node fails the dataset. To "
                    "recover from such losses, start Ray with ray.init(job_config="
                    "JobConfig(_disable_job_level_lineage_reconstruction=True))."
                )
        else:
            # Actor-only operators switch their DataContext to grouped
            # block + metadata yields. If the same context later runs with the
            # backend off, workers must go back to one object per yield.
            self._data_context._use_grouped_streaming_generator_yields = False

        self._resource_manager = ResourceManager(
            self._topology,
            self._options,
            lambda: self._cluster_autoscaler.get_total_resources(),
            self._data_context,
            self._block_ref_counter,
            has_external_consumer=self._has_external_consumer,
        )

        # Constructed once per executor (not per scheduling iteration) so the
        # guard's idle-detection state accumulates across scheduling iterations.
        self._output_backpressure_guard = OutputBackpressureGuard(
            self._topology,
            self._resource_manager,
            release_interval_s=(
                self._data_context.output_backpressure_guard_release_interval_s
            ),
        )
        # Setup progress manager
        self._progress_manager = get_progress_manager(
            self._data_context,
            self._dataset_id,
            self._topology,
            self._options.verbose_progress,
        )
        self._progress_manager.start()

        self._backpressure_policies = get_backpressure_policies(
            self._data_context, self._topology, self._resource_manager
        )
        self._cluster_autoscaler = self._create_cluster_autoscaler()
        self._actor_autoscaler = create_actor_autoscaler(
            self._topology,
            self._resource_manager,
            config=self._data_context.autoscaling_config,
        )
        self._no_progress_guard = NoProgressGuard(
            self._topology,
            self._data_context.execution_no_progress_timeout_s,
        )

        self._has_op_completed = dict.fromkeys(self._topology, False)

        self._output_node = dag, self._topology[dag]

        op_to_id = {op: op_state.op_tag() for op, op_state in self._topology.items()}
        _StatsManager.register_dataset_to_stats_actor(
            self._dataset_id,
            self._get_operator_tags(),
            TopologyMetadata.create_topology_metadata(dag, op_to_id),
            self._data_context,
        )
        for callback in self._callbacks:
            callback.before_execution_starts(self)

        self.bootstrap()

        self.start()
        self._execution_started = True

        return _ClosingIterator(self)

    def _create_cluster_autoscaler(self) -> ClusterAutoscaler:
        """Build this executor's cluster autoscaler."""
        assert self._topology is not None
        return create_cluster_autoscaler(
            self._topology,
            self._resource_manager,
            self._data_context,
            execution_id=self._dataset_id,
        )

    def bootstrap(self):
        """Additional code to run before streaming execution starts"""
        pass

    def __del__(self):
        # NOTE: Upon garbage-collection we're allowing running tasks
        #       to be terminated asynchronously (ie avoid unnecessary
        #       synchronization on their completion)
        self.shutdown(force=False)

    def shutdown(self, force: bool, exception: Optional[Exception] = None):
        global _num_shutdown

        with self._shutdown_lock:
            if not self._execution_started or self._shutdown:
                return

            start = time.perf_counter()

            if exception is None:
                status_detail = "completed successfully"
            elif isinstance(exception, UserCodeException):
                # For a user-code error, str(exception) is the (already-logged)
                # user traceback, so interpolating it here just re-dumps the stack
                # a third time. Log only the exception type. Genuine internal /
                # system errors keep the full exception below for diagnostics.
                status_detail = f"failed with {type(exception).__name__}"
            else:
                status_detail = f"failed with {exception}"

            logger.debug(
                f"Shutting down executor for dataset {self._dataset_id} "
                f"({status_detail})"
            )

            _num_shutdown += 1
            self._shutdown = True
            self._scheduler_wakeup.set()
            # Give the scheduling loop some time to finish processing.
            self.join(timeout=2.0)
            # Stop the metadata fetcher (after the loop thread that feeds it has
            # been joined). No-op for the inline fetcher.
            self._metadata_fetcher.stop()

            if not ray.is_initialized():
                self._shutdown_without_ray(force, exception)
                return

            self._update_stats_metrics(
                state=DatasetState.FINISHED.name
                if exception is None
                else DatasetState.FAILED.name,
                force_update=True,
            )
            # Freeze the stats and save it.
            self._final_stats = self._generate_stats()
            final_summary = self._final_stats.to_summary()
            if self._data_context.enable_stats_summary_collection:
                report_stats_summary(final_summary)
            stats_summary_string = final_summary.to_string(include_parent=False)
            # Reset the scheduling loop duration gauge + resource manager budgets/usages.
            self._resource_manager.update_usages()
            self.update_metrics(0)
            if self._data_context.enable_auto_log_stats:
                logger.info(stats_summary_string)
            # Close the progress manager with a finishing message.
            if exception is None:
                desc = (
                    f"{OK_PREFIX} Dataset {self._dataset_id} execution finished in "
                    f"{self._final_stats.time_total_s:.2f} seconds"
                )
            else:
                desc = f"{WARN_PREFIX} Dataset {self._dataset_id} execution failed"

            self._progress_manager.close_with_finishing_description(
                desc, exception is None
            )
            logger.info(desc)

            from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_reduce_operator import (  # noqa: E501
                DiskHashShuffleReduceOp,
            )

            timer = Timer()

            # Capture disk shuffle task completion refs before any
            # operator releases its active tasks during shutdown.
            for op in self._topology.keys():
                if isinstance(op, DiskHashShuffleReduceOp):
                    op.capture_shutdown_completion_refs()

            for op in self._topology.keys():
                op.shutdown(timer, force=force)

            self._clear_topology_queues_post_shutdown(force, exception)

            min_ = round(timer.min(), 3)
            max_ = round(timer.max(), 3)
            total = round(timer.get(), 3)
            logger.debug(
                f"Shut down operator hierarchy for dataset {self._dataset_id}"
                f" (min/max/total={min_}/{max_}/{total}s)"
            )

            if exception is None:
                for callback in self._callbacks:
                    callback.after_execution_succeeds(self)
            else:
                for callback in self._callbacks:
                    callback.after_execution_fails(self, exception)

            self._cluster_autoscaler.on_executor_shutdown()

            dur = time.perf_counter() - start

            logger.debug(
                f"Shut down executor for dataset {self._dataset_id} "
                f"(took {round(dur, 3)}s)"
            )

            # Unregister should be called after all operators are shut down to
            # capture as many logs as possible.
            self._data_context.set_dataset_logger_id(
                unregister_dataset_logger(self._dataset_id)
            )

    def _shutdown_without_ray(
        self, force: bool, exception: Optional[Exception] = None
    ) -> None:
        """Release driver-local state only, for a shutdown that runs after
        ``ray.shutdown()``.

        The rest of ``shutdown`` talks to the cluster (stats actor, autoscaling
        coordinator, task cancellation, actor kills). With Ray down, calls like
        ``ray.wait`` and ``ray.kill`` would auto-start a new cluster, which hangs
        when this runs from a finalizer at interpreter exit. The tasks and actors
        of this execution already went away with the driver's connection.
        """
        logger.debug(
            f"Ray is shut down; skipping cluster cleanup for dataset "
            f"{self._dataset_id}."
        )
        self._progress_manager.close_with_finishing_description(
            f"{WARN_PREFIX} Dataset {self._dataset_id} execution stopped by "
            "ray.shutdown()",
            False,
        )
        self._clear_topology_queues_post_shutdown(force, exception)
        self._data_context.set_dataset_logger_id(
            unregister_dataset_logger(self._dataset_id)
        )

    def _clear_topology_queues_post_shutdown(
        self, force: bool, exception: Optional[Exception] = None
    ) -> None:
        """Drain topology queues after operator shutdown (releases block refs)."""
        for op, state in self._topology.items():
            if isinstance(op, InternalQueueOperatorMixin):
                op.clear_internal_input_queue()
                op.clear_internal_output_queue()
            # Input queues alias upstream output queues; clears the DAG except the sink.
            for inqueue in state.input_queues:
                inqueue.clear()

        output_op, _ = self._output_node
        # Clear sink output unless cooperative multi-split success (splits may still read).
        is_live_multi_split_sink = (
            output_op.num_output_splits() > 1 and not force and exception is None
        )
        if not is_live_multi_split_sink:
            self._topology[output_op].output_queue.clear()

    def run(self):
        """Run the control loop in a helper thread.

        Results are returned via the output node's outqueue.
        """
        exc: Optional[Exception] = None
        self._metadata_fetcher.start()
        try:
            # Run scheduling loop until complete.
            while True:
                # Use `perf_counter` rather than `process_time` to ensure we include
                # time spent on IO, like RPCs to Ray Core.
                t_start = time.perf_counter()
                continue_sched = self._scheduling_loop_step(self._topology)

                sched_loop_duration = time.perf_counter() - t_start

                self.update_metrics(sched_loop_duration)
                if self._initial_stats:
                    self._initial_stats.streaming_exec_schedule_s.add(
                        sched_loop_duration
                    )

                for callback in self._callbacks:
                    callback.on_execution_step(self)
                if self._shutdown:
                    break
                if not continue_sched:
                    # An output taken by an external consumer is not done until
                    # the task consuming it completes. If it is lost, the
                    # executor must still be running to reconstruct it.
                    if not self._has_unresolved_external_consumer_tasks():
                        break
                    time.sleep(0.05)
        except Exception as e:
            # Propagate it to the result iterator.
            exc = e
        finally:
            # Mark state of outputting operator as finished
            _, state = self._output_node
            state.mark_finished(exc)

    def update_metrics(self, sched_loop_duration: int):
        self._sched_loop_duration_s.set(
            sched_loop_duration, tags={"dataset": self._dataset_id}
        )

    def get_stats(self):
        """Return the stats object for the streaming execution.

        The stats object will be updated as streaming execution progresses.
        """
        if self._final_stats:
            return self._final_stats
        else:
            return self._generate_stats()

    def enable_external_consumer_tasks(self) -> ExternalConsumerTasks:
        """Track every task outside the executor that consumes its outputs,
        and return what the external consumer reports those tasks to.

        Call before ``execute``, since it decides whether the plan supports
        lineage reconstruction. The executor keeps running while any external
        task is unresolved, so a lost input can still be reconstructed.
        """
        assert self._topology is None, "Enable before execute()."
        assert (
            self._external_consumer_tasks is None
        ), "External consumer tasks are already enabled."
        self._external_consumer_tasks = ExternalConsumerTasks()
        return self._external_consumer_tasks

    def _output_splitter(self) -> Optional[OutputSplitter]:
        output_op, _ = self._output_node
        return output_op if isinstance(output_op, OutputSplitter) else None

    def _has_unresolved_external_consumer_tasks(self) -> bool:
        external_tasks = self._external_consumer_tasks
        if external_tasks is None:
            return False
        if external_tasks.has_unresolved():
            return True
        # Outputs still waiting in the output queue count too. The operators can
        # all complete long before a slow consumer drains the queue, and a block
        # in the queue can be lost like a taken one.
        output_op, output_state = self._output_node
        if isinstance(output_op, OutputSplitter):
            finished_splits = external_tasks.finished_splits()
            return any(
                output_state.output_queue.has_next(i)
                for i in range(output_op.num_output_splits())
                if i not in finished_splits
            )
        return output_state.output_queue.has_next()

    def set_external_consumer_bytes(self, num_bytes: int) -> None:
        """Set the bytes buffered by external consumers."""
        if self._resource_manager is not None:
            # Iterators report after every batch, usually with an unchanged
            # count. Only a decrease can free output budget, so only it wakes
            # the scheduling loop.
            freed = num_bytes < self._resource_manager.get_external_consumer_bytes()
            self._resource_manager.set_external_consumer_bytes(num_bytes)
            if freed:
                self._scheduler_wakeup.set()

    def _generate_stats(self) -> DatasetStats:
        """Create a new stats object reflecting execution status so far."""
        stats = self._initial_stats or DatasetStats(metadata={}, parent=None)
        for op in self._topology:
            if isinstance(op, InputDataBuffer):
                continue
            builder = stats.child_builder(op.name, override_start_time=self._start_time)
            stats = builder.build_multioperator(op.get_stats())
            stats.extra_metrics = op.metrics.as_dict(skip_internal_metrics=True)
        # Always assign a ``Timer`` so downstream consumers can call
        # ``.get()`` / ``.avg()`` / ``.max()`` / ``.percentile()``
        # unconditionally. When ``_initial_stats`` is absent we hand
        # back an empty Timer; zero-sample semantics yield 0 across all
        # four.
        stats.streaming_exec_schedule_s = (
            self._initial_stats.streaming_exec_schedule_s
            if self._initial_stats
            else Timer()
        )
        return stats

    def _scheduling_loop_step(self, topology: Topology) -> bool:
        """Run one step of the scheduling loop.

        This runs a few general phases:
            1. Waiting for the next task completion using `ray.wait()`.
            2. Pulling completed refs into operator outqueues.
            3. Selecting and dispatching new inputs to operators.

        Args:
            topology: The :class:`Topology` of operators being executed.

        Returns:
            True if we should continue running the scheduling loop.
        """
        # Clear before update_usages() reads the output queue and consumer state,
        # so any consumer activity from here on cuts the end-of-step wait short.
        self._scheduler_wakeup.clear()
        self._resource_manager.update_usages()
        # Note: calling process_completed_tasks() is expensive since it incurs
        # ray.wait() overhead, so make sure to allow multiple dispatch per call for
        # greater parallelism.
        completed = process_completed_tasks(
            topology,
            self._backpressure_policies,
            self._max_errored_blocks,
            output_backpressure_guard=self._output_backpressure_guard,
            lineage_tracker=self._lineage_tracker,
            metadata_fetcher=self._metadata_fetcher,
        )
        if self._max_errored_blocks > 0:
            self._max_errored_blocks -= completed.num_errored_blocks
        self._num_errored_blocks += completed.num_errored_blocks
        if self._external_consumer_tasks is not None:
            num_errored_blocks = process_external_consumer_tasks(
                topology,
                self._lineage_tracker,
                self._external_consumer_tasks,
                self._output_splitter(),
                self._max_errored_blocks,
            )
            if self._max_errored_blocks > 0:
                self._max_errored_blocks -= num_errored_blocks
            self._num_errored_blocks += num_errored_blocks

        self._resource_manager.update_usages()
        # Dispatch as many operators as we can for completed tasks.
        self._report_current_usage()

        i = 0
        while True:
            op = select_operator_to_run(
                topology,
                self._resource_manager,
                self._backpressure_policies,
                # If consumer is idling (there's nothing for it to consume)
                # enforce liveness, ie that at least a single task gets scheduled
                ensure_liveness=self._consumer_idling(),
                ranker=self._ranker,
            )

            if op is None:
                break

            topology[op].dispatch_next_task()

            self._resource_manager.update_usages()

            i += 1
            if i % self._progress_manager.TOTAL_PROGRESS_REFRESH_EVERY_N_STEPS == 0:
                self._refresh_progress_manager(topology)

        # Trigger autoscaling
        self._cluster_autoscaler.try_trigger_scaling()
        self._actor_autoscaler.try_trigger_scaling()

        return self._finalize_scheduling_loop_step(topology, completed, i)

    def _finalize_scheduling_loop_step(
        self,
        topology: Topology,
        completed: CompletedTasks,
        num_dispatched: int,
    ) -> bool:
        """Shared tail of a scheduling-loop step.

        Updates operator states, refreshes progress/stats,
        exports schemas, logs newly-completed operators, and returns whether the
        loop should keep running. Factored out so the actor-only
        ``ExperimentalStreamingExecutor`` can reuse it after its own (different)
        task-dispatch phase.
        """

        update_operator_states(topology)
        self._refresh_progress_manager(topology)

        self._update_stats_metrics(state=DatasetState.RUNNING.name)
        if time.time() - self._last_debug_log_time >= DEBUG_LOG_INTERVAL_SECONDS:
            _log_op_metrics(topology)
            _debug_dump_topology(topology, self._resource_manager)
            self._maybe_warn_output_splitter_memory_constrained()
            self._last_debug_log_time = time.time()

        for op, state in topology.items():
            # Export operator schema if it's updated
            if state._schema is not None and self._op_schema.get(op) != state._schema:
                self._op_schema[op] = state._schema
                self._export_operator_schema(op)

            # Log metrics of newly completed operators.
            if not op.has_completed():
                op.refresh_state()
            elif not self._has_op_completed[op]:
                log_str = (
                    f"Operator {op} completed. "
                    f"Operator Metrics:\n{op._metrics.as_dict(skip_internal_metrics=True)}"
                )
                logger.debug(log_str)
                self._has_op_completed[op] = True
                self._validate_operator_queues_empty(op, state)

        # Check until all oprators have completed.
        should_continue = not all(op.has_completed() for op in topology)
        self._no_progress_guard.check()
        self._check_execution_timeout(topology)

        if should_continue and self._made_no_progress(
            topology, completed, num_dispatched
        ):
            self._scheduler_wakeup.wait(WAIT_FOR_TASK_COMPLETION_TIMEOUT_S)
        return should_continue

    def _check_execution_timeout(self, topology: Topology) -> None:
        """Raise ``ExecutionTimeoutError`` once the execution has run longer than
        ``DataContext.execution_timeout_s``."""
        elapsed_s = time.perf_counter() - self._start_time
        if not 0 < self._execution_timeout_s <= elapsed_s:
            return
        lines = [
            f"Dataset {self._dataset_id} ran for {elapsed_s:.0f}s, longer than "
            f"its time limit of {self._execution_timeout_s:.0f}s "
            "(DataContext.execution_timeout_s)."
        ]
        lines.extend(running_operators_lines(topology))
        lines.append(
            "To raise the limit for this Dataset, set "
            "`ds.context.execution_timeout_s = <seconds>`, or set it to -1 to "
            "disable. To change the default, set "
            "`DataContext.get_current().execution_timeout_s` before creating a "
            "Dataset, or set RAY_DATA_EXECUTION_TIMEOUT_S before starting the "
            "process."
        )
        raise ExecutionTimeoutError("\n".join(lines))

    def _get_operator_progress_extra(self, op_state: OpState) -> str:
        return ""

    def _made_no_progress(
        self, topology: Topology, completed: CompletedTasks, num_dispatched: int
    ) -> bool:
        """Whether this step had nothing to wait on and read, dispatched and
        pulled nothing, so running the next step right away would spin.

        Consumer activity and shutdown end the wait early. Changes nothing
        signals, such as cluster resources, actor restarts or the liveness
        guard's release interval, are picked up when the wait times out.
        Checking ``_shutdown`` here covers a shutdown whose wakeup landed before
        this step cleared it.
        """
        return (
            completed.idle
            and num_dispatched == 0
            and not self._shutdown
            and not any(op.has_next() for op in topology)
        )

    def _refresh_progress_manager(self, topology: Topology):
        # Update the progress manager to reflect scheduling decisions.
        if self._progress_manager:
            for op_state in topology.values():
                if not isinstance(op_state.op, InputDataBuffer):
                    self._progress_manager.update_operator_progress(
                        op_state,
                        self._resource_manager,
                        extra_summary=self._get_operator_progress_extra(op_state),
                    )
            self._progress_manager.refresh()

    def _consumer_idling(self) -> bool:
        """Returns whether the user thread is blocked on topology execution."""
        _, state = self._output_node
        return len(state.output_queue) == 0

    def _export_operator_schema(self, op: PhysicalOperator) -> None:
        schema = self._op_schema.get(op)
        operator_schema_exporter = get_operator_schema_exporter()
        if (
            operator_schema_exporter is not None
            and hasattr(schema, "names")
            and hasattr(schema, "types")
        ):
            names = [str(n) for n in schema.names]
            types = [str(t) for t in schema.types]
            operator_schema = OperatorSchema(
                operator_uuid=op.id,
                schema_fields=dict(zip(names, types)),
            )
            operator_schema_exporter.export_operator_schema(operator_schema)

    def _validate_operator_queues_empty(
        self, op: PhysicalOperator, state: OpState
    ) -> None:
        """Validate that all queues are empty when an operator completes.

        Args:
            op: The completed operator to validate.
            state: The operator's execution state.
        """
        error_msg = "Expected {} Queue for {} to be empty, but found {} bundles"

        if isinstance(op, InternalQueueOperatorMixin):
            # 1) Check Internal Input Queue is empty
            assert op.internal_input_queue_num_blocks() == 0, error_msg.format(
                "Internal Input", op.name, op.internal_input_queue_num_blocks()
            )

            # 2) Check Internal Output Queue is empty
            assert op.internal_output_queue_num_blocks() == 0, error_msg.format(
                "Internal Output",
                op.name,
                op.internal_output_queue_num_blocks(),
            )

        # 3) Check that External Input Queue is empty
        for input_q in state.input_queues:
            assert len(input_q) == 0, error_msg.format(
                "External Input", op.name, len(input_q)
            )

    def _maybe_warn_output_splitter_memory_constrained(self) -> None:
        """Let a terminal OutputSplitter (from `Dataset.streaming_split`) warn if
        the blocks training workers need to have prefetched can take up a large
        share of an operator's share of the object store."""
        output_op, _ = self._output_node
        if not isinstance(output_op, OutputSplitter):
            return
        limit = self._resource_manager.get_global_limits().object_store_memory
        num_eligible_ops = sum(
            self._resource_manager.is_op_eligible(op) for op in self._topology
        )
        # A limit of 0 means it isn't known yet (e.g., the cluster autoscaler
        # hasn't reserved resources yet).
        if not num_eligible_ops or math.isinf(limit) or limit <= 0:
            return
        output_op.maybe_warn_memory_constrained(
            object_store_memory_share_per_op=limit / num_eligible_ops,
        )

    def _report_current_usage(self) -> None:
        # running_usage is the amount of resources that have been requested but
        # not necessarily available
        # TODO(sofian) https://github.com/ray-project/ray/issues/47520
        # We need to split the reported resources into running, pending-scheduling,
        # pending-node-assignment.
        running_usage = self._resource_manager.get_global_running_usage()
        pending_usage = self._resource_manager.get_global_pending_usage()
        limits = self._resource_manager.get_global_limits()
        resources_status = (
            f"Active & requested resources: "
            f"{running_usage.cpu:.4g}/{limits.cpu:.4g} CPU, "
        )
        if running_usage.memory > 0:
            resources_status += (
                f"{running_usage.memory_str()}/{limits.memory_str()} memory, "
            )
        if running_usage.gpu > 0:
            resources_status += f"{running_usage.gpu:.4g}/{limits.gpu:.4g} GPU, "
        resources_status += (
            f"{running_usage.object_store_memory_str()}/"
            f"{limits.object_store_memory_str()} object store"
        )

        # Only include pending section when there are pending resources.
        pending_parts = []
        if pending_usage.cpu:
            pending_parts.append(f"{pending_usage.cpu:.4g} CPU")
        if pending_usage.memory:
            pending_parts.append(f"{pending_usage.memory_str()} memory")
        if pending_usage.gpu:
            pending_parts.append(f"{pending_usage.gpu:.4g} GPU")
        if pending_parts:
            resources_status += f" (pending: {', '.join(pending_parts)})"

        self._progress_manager.update_total_resource_status(resources_status)

    def _get_operator_tags(self):
        """Returns a list of operator tags."""
        return [f"{op_state.op_tag()}" for op_state in self._topology.values()]

    def _get_phase_metrics(self) -> Dict[str, Dict[str, "OpRuntimeMetrics"]]:
        """Returns each multi-phase operator's phase metrics, keyed by its tag."""
        return {
            op_state.op_tag(): phase_metrics
            for op, op_state in self._topology.items()
            if (phase_metrics := op.get_phase_metrics())
        }

    def _get_state_dict(self, state):
        last_op, last_state = list(self._topology.items())[-1]
        return {
            "state": state,
            "progress": last_state.num_completed_tasks,
            "total": last_op.num_outputs_total(),
            "total_rows": last_op.num_output_rows_total(),
            "end_time": time.time()
            if state in (DatasetState.FINISHED.name, DatasetState.FAILED.name)
            else None,
            "operators": {
                f"{op_state.op_tag()}": {
                    "name": op.name,
                    "progress": op_state.num_completed_tasks,
                    "total": op.num_outputs_total(),
                    "total_rows": op.num_output_rows_total(),
                    "queued_blocks": op_state.total_enqueued_input_blocks(),
                    "state": DatasetState.FINISHED.name
                    if op.has_execution_finished()
                    else state,
                }
                for i, (op, op_state) in enumerate(self._topology.items())
            },
        }

    def _update_stats_metrics(self, state: str, force_update: bool = False):
        now = time.time()
        if (
            force_update
            or (now - self._metrics_last_updated) > self.UPDATE_METRICS_INTERVAL_S
        ):
            _StatsManager.update_execution_metrics(
                self._dataset_id,
                [op.metrics for op in self._topology],
                self._get_operator_tags(),
                self._get_state_dict(state=state),
                phase_metrics=self._get_phase_metrics(),
            )
            self._metrics_last_updated = now


def get_streaming_executor_cls(data_context: DataContext) -> type:
    """Return the ``StreamingExecutor`` class to instantiate.

    Under the actor-only backend this returns the
    ``ExperimentalStreamingExecutor`` subclass (which overrides the scheduling
    loop for the pull-based actor design); otherwise the base
    ``StreamingExecutor``. A dataset's ``_actor_only_backend_override`` wins
    over the process-wide flag, matching ``actor_only_backend_enabled``. This
    is the executor-selection wiring seam, mirroring the operator factories in
    ``operators/__init__.py``.
    """
    from ray.data._internal.execution.execution_flags import actor_only_backend_enabled

    if actor_only_backend_enabled(data_context):
        from ray.data._internal.experimental.execution.streaming_executor import (
            ExperimentalStreamingExecutor,
        )

        return ExperimentalStreamingExecutor
    return StreamingExecutor


def _debug_dump_topology(topology: Topology, resource_manager: ResourceManager) -> None:
    """Log current execution state for the topology for debugging.

    Args:
        topology: The topology to debug.
        resource_manager: The resource manager for this topology.
    """
    logger.debug("Execution Progress:")
    for i, (op, state) in enumerate(topology.items()):
        summary_str = format_op_state_summary(state, resource_manager, verbose=True)
        logger.debug(
            f"{i}: {op.name} - {summary_str}, "
            f"Blocks Outputted: {state.num_completed_tasks}/{op.num_outputs_total()}"
        )


def _log_op_metrics(topology: Topology) -> None:
    """Logs the metrics of each operator.

    Args:
        topology: The topology to debug.
    """
    log_str = "Operator Metrics:\n"
    for op in topology:
        metrics_dict = op.metrics.as_dict(skip_internal_metrics=True)
        log_str += f"{op.name}: {metrics_dict}\n"
    logger.debug(log_str)


class _ClosingIterator(OutputIterator):
    """Iterator automatically shutting down executor upon exhausting the
    iterable sequence.

    NOTE: If this iterator isn't fully exhausted, executor still have to
          be closed manually by the caller!
    """

    def __init__(self, executor: StreamingExecutor):
        self._executor = executor

    def get_next(self, output_split_idx: Optional[int] = None) -> RefBundle:
        try:
            op, state = self._executor._output_node
            bundle = state.get_output_blocking(
                output_split_idx, self._executor._scheduler_wakeup
            )
            external_tasks = self._executor._external_consumer_tasks
            if external_tasks is not None:
                external_tasks.track_output_awaiting_submission(
                    bundle, output_split_idx
                )

            # Update progress-bars
            if self._executor._progress_manager:
                self._executor._progress_manager.update_total_progress(
                    bundle.num_rows() or 0, op.num_output_rows_total()
                )

            return bundle

        # Have to be BaseException to catch ``KeyboardInterrupt``
        #
        # NOTE: This also handles ``StopIteration``
        except BaseException as e:
            # Asynchronously shutdown the executor (ie avoid unnecessary
            # synchronization on tasks termination)
            self._executor.shutdown(
                force=False, exception=e if not isinstance(e, StopIteration) else None
            )
            raise

    def __del__(self):
        # NOTE: Upon garbage-collection we're allowing running tasks
        #       to be terminated asynchronously (ie avoid unnecessary
        #       synchronization on their completion)
        self._executor.shutdown(force=False)
