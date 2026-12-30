"""The actor-only backend's streaming executor.

``ExperimentalStreamingExecutor`` keeps the standard executor's thread,
lifecycle, progress reporting and error handling, and replaces the scheduling
loop's dispatch model:

- **Pull-based dispatch.** Operators never dispatch on their own. Each step
  processes completed tasks (reading each task up to the pull budget its
  operator quotes), then asks every actor-pool operator ``can_submit_task()`` /
  ``launch_task()`` until it declines. Backpressure policies and the
  ``ResourceManager``-driven operator ranking are not consulted: admission is
  owned by the per-actor input/output budgets.
- **One resource view.** An ``ActorOnlyResourceReporter`` over the shared
  ``AutoscalingCoordinator`` and the ``ResourceBank`` feeds the cluster
  autoscaler's utilization gauge, the ``ResourceBank``'s per-node capacity view,
  the sizer, and the progress status line, so they all agree.
- **Sizing.** Actor-pool sizing belongs to the ``OperatorSizer`` alone; the
  standard actor autoscaler is never triggered.
- **Deadlock escape hatch.** ``relieve_output_deadlock`` runs on an
  adaptive interval and raises one stuck operator's output limit (see
  ``output_limit_escape_hatch``).
- **No busy-spin.** Like the standard loop, a step that had nothing to wait on
  and read, launched nothing and left nothing to pull ends with a bounded wait
  on ``_scheduler_wakeup``, which consumer activity and shutdown cut short.
  An escape-hatch upgrade counts as progress. Changes nothing signals (sizer
  ticks, cluster resources) are picked up when the wait times out.
"""

from __future__ import annotations

import logging
import time
from typing import Dict, List, Optional, Tuple

from typing_extensions import override

from ray.data._internal.cluster_autoscaler import (
    ClusterAutoscaler,
    DefaultAutoscalingCoordinator,
    create_cluster_autoscaler,
)
from ray.data._internal.cluster_autoscaler.resource_utilization_gauge import (
    RollingLogicalUtilizationGauge,
)
from ray.data._internal.execution.streaming_executor import StreamingExecutor
from ray.data._internal.execution.streaming_executor_state import (
    CompletedTasks,
    OpState,
    Topology,
)
from ray.data._internal.execution.util import FireAndForgetRunner
from ray.data._internal.experimental.execution.actor_only_metrics import (
    ActorOnlyMetrics,
)
from ray.data._internal.experimental.execution.actor_only_resource_reporter import (
    ActorOnlyResourceReporter,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
    GrantStepStats,
)
from ray.data._internal.experimental.execution.output_limit_escape_hatch import (
    relieve_output_deadlock,
)
from ray.data._internal.experimental.execution.sizer.operator_sizer import (
    OperatorSizer,
)
from ray.data._internal.experimental.execution.streaming_executor_state import (
    process_completed_tasks,
)

__all__ = ["ExperimentalStreamingExecutor"]


logger = logging.getLogger(__name__)


def _mark(part: str) -> Tuple[str, float, float]:
    """Benchmark only: the wall and CPU time at which a part of a step ended."""
    return part, time.perf_counter(), time.thread_time()


def _log_step_stats(
    marks: List[Tuple[str, float, float]],
    num_launched: int,
    grant_stats: Dict[str, GrantStepStats],
) -> None:
    """Benchmark only: log how long each part of a step took, as wall/CPU seconds,
    and how many actors got tasks and grants."""
    parts = " ".join(
        f"{part}={wall - prev_wall:.4f}/{cpu - prev_cpu:.4f}"
        for (_, prev_wall, prev_cpu), (part, wall, cpu) in zip(marks, marks[1:])
    )
    ops = " | ".join(
        f"{name}: running={s.num_running} with_task={s.num_with_task} "
        f"given_task={s.num_given_task} grants={s.num_grants} "
        f"grants_with_new_task={s.num_grants_with_new_task}"
        for name, s in grant_stats.items()
    )
    logger.debug("StepStats: %s launched=%d | %s", parts, num_launched, ops)


class ExperimentalStreamingExecutor(StreamingExecutor):
    """Actor-only-backend streaming executor. See the module docstring."""

    # The escape-hatch scan interval halves after a hit (something was stuck,
    # more may be) and doubles after a miss, within these bounds.
    MIN_IDLE_DETECTION_INTERVAL_S: float = 0.1
    MAX_IDLE_DETECTION_INTERVAL_S: float = 2.0
    # How often the progress display and its resource line refresh. Each
    # refresh reads every operator's object store use, too costly for every
    # step. ``_launch_tasks`` can run long on a large backlog, so it also
    # refreshes from inside at this cadence to keep the display moving.
    PROGRESS_REFRESH_INTERVAL_S: float = 1.0
    # How long shutdown waits for the background runner's queued calls.
    BACKGROUND_RUNNER_SHUTDOWN_TIMEOUT_S: float = 5.0

    # Handles actor pool sizing and placement
    _sizer: Optional[OperatorSizer] = None
    _resource_reporter: Optional[ActorOnlyResourceReporter] = None
    _actor_only_metrics: Optional[ActorOnlyMetrics] = None
    # Kills drained actors and sends output grants off the scheduling loop, since
    # both can block. The runner makes one call at a time, so a slow kill delays the
    # grants queued behind it.
    _background_runner: Optional[FireAndForgetRunner] = None
    # Used to ensure shutting down the executor is thread-safe
    _finalized: bool = False
    # Whether this step's escape hatch raised an output limit.
    _escape_hatch_relieved: bool = False

    @override
    def _create_cluster_autoscaler(self) -> ClusterAutoscaler:
        """Same factory (and RAY_DATA_CLUSTER_AUTOSCALER selection) as the
        standard path, over a coordinator shared with the sizer and a gauge fed
        by the actor-only reporter."""
        assert self._topology is not None
        assert self._resource_bank is not None
        coordinator = DefaultAutoscalingCoordinator(
            requester_id=self._dataset_id,
            subcluster_selector=self._data_context.execution_options.label_selector,
        )
        self._resource_reporter = ActorOnlyResourceReporter(
            topology=self._topology,
            autoscaling_coordinator=coordinator,
            resource_bank=self._resource_bank,
        )
        self._resource_reporter.bootstrap()
        return create_cluster_autoscaler(
            self._topology,
            self._resource_manager,
            self._data_context,
            execution_id=self._dataset_id,
            autoscaling_coordinator=coordinator,
            resource_utilization_calculator=RollingLogicalUtilizationGauge(
                resource_reporter=self._resource_reporter,
                execution_id=self._dataset_id,
            ),
        )

    @override
    def bootstrap(self) -> None:
        assert self._topology is not None
        assert self._resource_reporter is not None
        # 1. IDLE detection logic
        self._last_detection_timestamp: float = time.perf_counter()
        self._last_progress_refresh_timestamp: float = 0.0
        self._idle_detection_interval_s: float = 1.0

        # 2. Sizing
        self._sizer = OperatorSizer(dataset_id=self._dataset_id)
        self._sizer.bootstrap(topology=self._topology)

        # 3. Metrics and the background runner
        self._background_runner = FireAndForgetRunner(
            name=f"ray-data-background-runner-{self._dataset_id}"
        )
        self._actor_only_metrics = ActorOnlyMetrics(
            dataset_id=self._dataset_id,
            update_interval=self.UPDATE_METRICS_INTERVAL_S,
        )
        for op, op_state in self._topology.items():
            if isinstance(op, ExperimentalActorPoolMapOperator):
                op.set_actor_only_metrics(self._actor_only_metrics, op_state.op_tag())
                op.set_background_runner(self._background_runner)

    @override
    def _scheduling_loop_step(self, topology: Topology) -> bool:
        """One step of the actor-only scheduling loop. Returns whether the loop
        should keep running."""
        assert self._resource_bank is not None
        assert self._resource_reporter is not None
        assert self._sizer is not None
        assert self._actor_only_metrics is not None

        # Clear before anything reads consumer state (consumed blocks, output
        # queues), so consumer activity from here on cuts the end-of-step wait
        # short.
        self._scheduler_wakeup.clear()
        marks: List[Tuple[str, float, float]] = [_mark("start")]

        # 1. Get the cluster snapshot view. This holds current, pending
        # pg, and other node resource usage. A failed actor placement (step 3)
        # asks for a recomputed one, which a later step's view picks up.
        cluster_view = self._resource_reporter.get_cluster_view()
        self._resource_bank.set_node_view(node_view=cluster_view.reserved_by_node)
        self._resource_bank.drain_consumed_blocks()
        if self._external_consumer_waiting():
            self._resource_bank.release_taken_sink_outputs()

        # 2. Update running tasks state to completed.
        completed = process_completed_tasks(
            topology=topology,
            max_errored_blocks=self._max_errored_blocks,
            metadata_fetcher=self._metadata_fetcher,
            lineage_tracker=self._lineage_tracker,
        )
        if self._max_errored_blocks > 0:
            self._max_errored_blocks -= completed.num_errored_blocks
        self._num_errored_blocks += completed.num_errored_blocks
        marks.append(_mark("complete"))

        # 3. If an actor placement failed, ask for a recomputed
        # reservation. The step doesn't wait for it.
        if self._any_placement_failed(topology):
            cluster_view = self._resource_reporter.get_cluster_view(recompute=True)

        # 4. If there are any operators that are IDLE, execute escape hatch
        self._escape_hatch_relieved = self._maybe_run_escape_hatch()

        # 5. Build a cluster snapshot if ready for sizing decision. Sizing
        # waits while a recomputed reservation is on its way: this step's view
        # may still list the node a placement just failed on. Tasks
        # keep launching meanwhile.
        if not cluster_view.recompute_inflight:
            cluster_state_snapshot = self._sizer.maybe_build_cluster_state_snapshot(
                cluster_view=cluster_view,
                seconds_since_allocation_change=(
                    self._resource_reporter.seconds_since_allocation_change()
                ),
            )
            if cluster_state_snapshot is not None:
                self._sizer.perform_sizing_decision(
                    cluster_state_snapshot=cluster_state_snapshot
                )

        # TODO(Justin): This is only here until the old backend is gone, but otherwise,
        # this can be shunted inside op.refresh_state() in the base class.
        self._expire_pending_actors(topology)
        self._release_drained_actors_of_completed_ops(topology)
        self._resource_bank.drain_consumed_blocks()

        marks.append(_mark("size"))
        # 6. Launch tasks
        num_launched = self._launch_tasks()
        marks.append(_mark("launch"))

        # 7. Grant output room. The steps above can consume outputs, raise limits
        # and submit tasks, so grants come after those steps.
        grant_stats = self._send_output_grants(topology)
        marks.append(_mark("grant"))

        # 8. Update metrics and logs
        self._sizer.observe_after_launch()
        self._sample_output_backpressure(topology)
        self._actor_only_metrics.maybe_update(
            topology=topology, resource_bank=self._resource_bank
        )

        # 9. Node-level cluster autoscaling.
        self._cluster_autoscaler.try_trigger_scaling()

        keep_running = self._finalize_scheduling_loop_step(
            topology, completed, num_launched
        )
        marks.append(_mark("finish"))
        if num_launched > 0 or any(s.num_grants > 0 for s in grant_stats.values()):
            _log_step_stats(marks, num_launched, grant_stats)
        return keep_running

    @staticmethod
    def _any_placement_failed(topology: Topology) -> bool:
        """Whether any op had an actor placement fail since the last step.
        Clears every op's flag.

        Args:
            topology: The operators to check.

        Returns:
            True if at least one op's placement failed.
        """
        # A list, not ``any()``: every op's flag must be taken (and so
        # cleared), or one left set would ask for another recompute later.
        failed = [
            op
            for op in topology
            if isinstance(op, ExperimentalActorPoolMapOperator)
            and op.get_and_reset_placement_failed_flag()
        ]
        return bool(failed)

    @staticmethod
    def _expire_pending_actors(topology: Topology) -> None:
        """Expire stuck pendings, on every step.

        A pending that can never become ready (its target node went away, a
        stuck env install) would hold its op's sizing forever through the
        pending gate, so it is expired and re-placed against current cluster
        state on the next sizing tick.
        """
        for op in topology:
            if (
                isinstance(op, ExperimentalActorPoolMapOperator)
                and op.get_autoscaling_actor_pools()
            ):
                op.actor_pool.release_expired_pending_actors()

    @staticmethod
    def _release_drained_actors_of_completed_ops(topology: Topology) -> None:
        """Keep releasing a completed op's draining actors as their outputs
        are consumed downstream.

        ``has_completed()`` means the op starts no more tasks, not that its
        actors are released. Both steps of releasing them come after
        completion: the sizer marks a completed op's whole pool draining on a
        later tick, and a draining actor is torn down only once its outputs
        are consumed downstream. The op's own teardown path
        (``refresh_state``) no longer runs by then, so without this the
        actors hold their node's resources until the dataset ends. Checked
        every step rather than tracked from completion, also because lineage
        reconstruction can run a completed op again and leave it with new
        draining actors.
        """
        for op in topology:
            if (
                isinstance(op, ExperimentalActorPoolMapOperator)
                and op.has_completed()
                and op.actor_pool.num_draining_actors() > 0
            ):
                op.actor_pool.process_draining_actors()

    @override
    def _made_no_progress(
        self, topology: Topology, completed: CompletedTasks, num_dispatched: int
    ) -> bool:
        """Like the standard loop's check, and false after an escape-hatch
        upgrade: the raised output limit lets the next step read at once."""
        return not self._escape_hatch_relieved and super()._made_no_progress(
            topology, completed, num_dispatched
        )

    def _maybe_run_escape_hatch(self) -> bool:
        """Relieve one output-limit deadlock if the hatch is due.

        Returns:
            Whether the hatch raised an operator's output limit.
        """
        now = time.perf_counter()
        if now - self._last_detection_timestamp < self._idle_detection_interval_s:
            return False
        assert self._output_node is not None
        assert self._resource_bank is not None
        assert self._topology is not None
        # Apply the consumption reports queued since the step began first:
        # processing completed tasks can drop withheld outputs, and the hatch
        # must not count those as still withheld.
        self._resource_bank.drain_consumed_blocks()
        relieved_op = relieve_output_deadlock(
            output_operator=self._output_node[0],
            resource_bank=self._resource_bank,
            external_consumer_waiting=self._external_consumer_waiting(),
        )
        # The operator records its own grant metric, by deadlock kind.
        if relieved_op is not None:
            self._idle_detection_interval_s = max(
                self.MIN_IDLE_DETECTION_INTERVAL_S, self._idle_detection_interval_s / 2
            )
        else:
            self._idle_detection_interval_s = min(
                self.MAX_IDLE_DETECTION_INTERVAL_S, self._idle_detection_interval_s * 2
            )
        self._last_detection_timestamp = now
        return relieved_op is not None

    def _external_consumer_waiting(self) -> bool:
        assert self._output_node is not None
        output_op_state = self._output_node[1]
        # Outputs queued for a paused split are backpressure, not a stall, so a
        # waiting consumer counts only when nothing is queued for anyone.
        return (
            output_op_state.num_waiting_consumers > 0
            and not output_op_state.has_pending_output_bundles()
        )

    def _launch_tasks(self) -> int:
        """Launch on every actor-pool operator until each declines. Returns
        the number of tasks launched.

        Operators go in reverse topological order, consumers before their
        producers. A consumer's tasks consume its producers' outputs, and
        draining those reports after each operator frees the producers' output
        budget before they launch, so a producer actor that was
        output-backpressured can take a task in the same step.
        """
        assert self._topology is not None
        assert self._resource_bank is not None
        num_launched = 0
        for op in reversed(self._topology):
            if not isinstance(op, ExperimentalActorPoolMapOperator):
                continue
            while op.can_submit_task():
                op.launch_task()
                num_launched += 1
            # Classic metric, kept for backwards compatibility: a ready bundle
            # no serving actor will take is this backend's submission
            # backpressure. While no actor is serving yet the op is starting
            # up, not backpressured (matching the output-backpressure sample).
            op.notify_in_task_submission_backpressure(
                op.has_queued_bundle() and op.actor_pool.num_serving_actors() > 0,
                "ActorAdmission",
            )
            self._resource_bank.drain_consumed_blocks()

        return num_launched

    @staticmethod
    def _send_output_grants(topology: Topology) -> Dict[str, GrantStepStats]:
        """Send output grants to the actors of every actor-pool operator.

        Args:
            topology: The operators of the running dataset.

        Returns:
            Each operator's counts for this step, for the benchmark logs. The key
            has the operator's position, because names can repeat.
        """
        return {
            f"{index}:{op.name}": op.send_output_grants()
            for index, op in enumerate(topology)
            if isinstance(op, ExperimentalActorPoolMapOperator)
        }

    def _sample_output_backpressure(self, topology: Topology) -> None:
        """Classic per-op output-backpressure metric, kept for backwards
        compatibility: an op is backpressured when all its serving actors are
        blocked on their output budget."""
        for op in topology:
            if not isinstance(op, ExperimentalActorPoolMapOperator):
                continue
            pool = op.actor_pool
            blocked = pool.num_output_backpressured_actors()
            serving = pool.num_serving_actors()
            op.notify_in_task_output_backpressure(
                not op.has_completed() and serving > 0 and blocked == serving,
                "Output",
            )

    @override
    def shutdown(self, force: bool, exception: Optional[Exception] = None):
        # Several threads can call shutdown at once (every split consumer of a
        # streaming_split does), so exactly one of them must claim the final
        # flush + finalize. Otherwise one thread's finalize clears the bank
        # while another is mid-flush, and the flush reads half-cleared stats.
        with self._shutdown_lock:
            should_finalize = (
                self._topology is not None
                and self._execution_started
                and not self._finalized
            )
            if should_finalize:
                self._finalized = True
        try:
            return super().shutdown(force, exception)
        finally:
            if should_finalize:
                assert self._resource_bank is not None
                assert self._topology is not None
                try:
                    # Final flush so the dashboards see the end state. Runs
                    # after the base shutdown has stopped the scheduling loop
                    # (the only other writer) and before finalize clears the
                    # bank's stats.
                    if self._actor_only_metrics is not None:
                        self._actor_only_metrics.maybe_update(
                            topology=self._topology,
                            resource_bank=self._resource_bank,
                            force=True,
                        )
                finally:
                    self._resource_bank.finalize_dataset(ops=set(self._topology.keys()))
                    # Runs after the base shutdown has stopped the scheduling
                    # loop, which submits the calls.
                    if self._background_runner is not None:
                        self._background_runner.shutdown(
                            timeout=self.BACKGROUND_RUNNER_SHUTDOWN_TIMEOUT_S
                        )
            # The base shutdown cancels the coordinator allocation through the
            # cluster autoscaler; the sizer holds no coordinator lifecycle.
            self._sizer = None

    @override
    def _update_stats_metrics(self, state: str, force_update: bool = False):
        # Backwards compatibility only: this backend has no ResourceManager
        # usages, so fill the classic per-op metrics it would have set. Remove
        # with them once task pools are gone, in favor of the actor-only metrics.
        if (
            force_update
            or time.time() - self._metrics_last_updated > self.UPDATE_METRICS_INTERVAL_S
        ):
            assert self._topology is not None
            assert self._resource_bank is not None
            for op, op_state in self._topology.items():
                op.metrics.obj_store_mem_used = self._resource_bank.live_object_store(
                    op=op
                ).total_bytes()
                if isinstance(op, ExperimentalActorPoolMapOperator):
                    op_state.refresh_actor_metrics()
        super()._update_stats_metrics(state, force_update=force_update)

    @override
    def _refresh_progress_manager(self, topology: Topology) -> None:
        """Refresh the progress display and its resource line at most once
        per ``PROGRESS_REFRESH_INTERVAL_S``, and once more when every operator
        has completed, so the display ends on the final counts."""
        now = time.perf_counter()
        if now - self._last_progress_refresh_timestamp < (
            self.PROGRESS_REFRESH_INTERVAL_S
        ) and not all(op.has_completed() for op in topology):
            return
        self._last_progress_refresh_timestamp = now
        self._report_current_usage()
        super()._refresh_progress_manager(topology)

    @override
    def _get_operator_progress_extra(self, op_state: OpState) -> str:
        assert self._resource_bank is not None
        return str(self._resource_bank.live_object_store(op=op_state.op))

    @override
    def _report_current_usage(self) -> None:
        assert self._topology is not None
        assert self._resource_bank is not None
        assert self._resource_reporter is not None

        num_inputs = 0
        num_pulled_outputs = 0
        num_prebuffered_outputs = 0
        for op in self._topology:
            live = self._resource_bank.live_object_store(op=op)
            num_inputs += live.num_input_blocks
            num_pulled_outputs += live.num_pulled_output_blocks
            num_prebuffered_outputs += live.num_prebuffered_output_blocks

        # Usage and limits from the shared reporter, so this line and the
        # cluster autoscaler's scale-up signal agree and limits reflect the
        # coordinator allocation.
        running_usage = self._resource_reporter.get_global_usage()
        pending_usage = self._resource_reporter.get_global_pending_usage()
        limits = self._resource_reporter.get_global_limits()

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
            f"{limits.object_store_memory_str()} object store "
            f"(input={num_inputs}, "
            f"outputs={num_pulled_outputs + num_prebuffered_outputs}, "
            f"prebuffered={num_prebuffered_outputs})"
        )

        pending_parts = []
        if pending_usage.cpu:
            pending_parts.append(f"{pending_usage.cpu:.4g} CPU")
        if pending_usage.memory:
            pending_parts.append(f"{pending_usage.memory_str()} memory")
        if pending_usage.gpu:
            pending_parts.append(f"{pending_usage.gpu:.4g} GPU")
        if pending_parts:
            resources_status += f" (pending: {', '.join(pending_parts)})"

        if self._progress_manager is not None:
            self._progress_manager.update_total_resource_status(resources_status)
