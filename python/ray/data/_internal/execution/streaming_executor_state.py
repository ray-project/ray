"""Contains classes that encapsulate streaming executor state.

This is split out from streaming_executor.py to facilitate better unit testing.
"""

import dataclasses
import logging
import threading
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    DefaultDict,
    Dict,
    List,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    cast,
)

import ray
from ray.data._internal.actor_autoscaler.autoscaling_actor_pool import ActorPoolInfo
from ray.data._internal.execution import execution_flags
from ray.data._internal.execution.backpressure_policy import BackpressurePolicy
from ray.data._internal.execution.block_ref_counter import BlockRefCounter
from ray.data._internal.execution.bundle_queue import (
    ThreadSafeBundleQueue,
    create_bundle_queue,
)
from ray.data._internal.execution.interfaces import (
    ExecutionOptions,
    PhysicalOperator,
    RefBundle,
)
from ray.data._internal.execution.interfaces.physical_operator import (
    DataOpTask,
    MetadataOpTask,
    OpTask,
    TaskPullRequest,
    Waitable,
    is_data_lineage_recoverable_error,
)
from ray.data._internal.execution.interfaces.ref_bundle import BlockSlice
from ray.data._internal.execution.operators.base_physical_operator import (
    InternalQueueOperatorMixin,
)
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.lineage_reconstruction_mixin import (
    ClaimedInput,
    LineageReconstructionMixin,
    SurvivingInput,
)
from ray.data._internal.execution.ranker import Ranker
from ray.data._internal.execution.resource_manager import (
    ResourceManager,
    terminal_operator_from_topology,
)
from ray.data._internal.execution.util import memory_string
from ray.data._internal.util import (
    unify_schemas_with_validation,
)
from ray.data.exceptions import LineageReconstructionError
from ray.exceptions import (
    ObjectLostError,
    RayActorError,
    RayTaskError,
    UserCodeException,
)
from ray.experimental.locations import get_local_object_locations

if TYPE_CHECKING:
    from ray.data._internal.execution.lineage_tracker import (
        LineageTaskId,
        LineageTracker,
        ParentBlockOutput,
    )
    from ray.data._internal.execution.metadata_fetcher import MetadataFetcher
    from ray.data._internal.execution.resource_bank import ResourceBankBase
    from ray.data.block import Schema

logger = logging.getLogger(__name__)


# Holds the full execution state of the streaming topology. It's a dict mapping each
# operator to tracked streaming exec state.
Topology = Dict[PhysicalOperator, "OpState"]

# Maximum time `process_completed_tasks` will block in `ray.wait()` waiting for tasks to complete.
WAIT_FOR_TASK_COMPLETION_TIMEOUT_S = 0.1


class CompletedTasks(NamedTuple):
    """What one ``process_completed_tasks`` call did."""

    num_errored_blocks: int
    # No task could be waited on and no task output was read, so the call
    # couldn't have freed anything for the scheduler.
    idle: bool


class IdleDetector:
    """Utility class for detecting idle operators.

    Note, stalling can happen when there are less resources than Data executor
    expects. E.g., when some resources are preempted by non-Data code, see
    `test_no_deadlock_on_resource_contention` as an example.

    This class is used to detect potential stalling and allow the execution
    to make progress.
    """

    # The interval to detect idle operators.
    # When downstream is idle, we'll allow reading at least one task output
    # per this interval,
    DETECTION_INTERVAL_S = 10.0
    # Print a warning if an operator is idle for this time.
    WARN_ON_IDLE_TIME_S = 60.0
    # Whether a warning has been printed.
    _warn_printed = False

    def __init__(self):
        # per-op fields
        self.last_num_outputs = defaultdict(int)
        self.last_output_time = defaultdict(lambda: time.time())
        self.last_detection_time = defaultdict(lambda: time.time())

    def detect_idle(self, op: PhysicalOperator):
        cur_time = time.time()
        if cur_time - self.last_detection_time[op] > self.DETECTION_INTERVAL_S:
            cur_num_outputs = op.metrics.num_task_outputs_generated
            if cur_num_outputs > self.last_num_outputs[op]:
                self.last_num_outputs[op] = cur_num_outputs
                self.last_output_time[op] = cur_time
                self.last_detection_time[op] = cur_time
            else:
                self.print_warning_if_idle_for_too_long(
                    op, cur_time - self.last_output_time[op]
                )
                return True

        return False

    @classmethod
    def print_warning_if_idle_for_too_long(cls, op: PhysicalOperator, idle_time: float):
        """Print a warning if an operator is idle for too long."""
        if idle_time < cls.WARN_ON_IDLE_TIME_S or cls._warn_printed:
            return
        cls._warn_printed = True
        msg = (
            f"Operator {op} is running but has no outputs for {idle_time} seconds."
            " Execution may be slower than expected.\n"
            "Ignore this warning if your UDF is expected to be slow."
            " Otherwise, this can happen when there are fewer cluster resources"
            " available to Ray Data than expected."
            " If you have non-Data tasks or actors running in the cluster, exclude"
            " their resources from Ray Data with"
            " `DataContext.get_current().execution_options.exclude_resources`."
            " This message will only print once."
        )

        logger.warning(msg)


class OutputBackpressureGuard:
    """Escape hatch for streaming output backpressure.

    When backpressure policies collectively allow 0 bytes of task output to be
    read for an operator, the pipeline can deadlock if downstream is also
    starved (no active tasks, no queued inputs). This guard inspects the
    topology and resource state and decides whether to unblock the backpressure.

    The guard owns per-operator idle-detection state across the lifetime of
    a single executor, so it must be constructed once and reused across
    scheduling-loop iterations.
    """

    def __init__(
        self,
        topology: Topology,
        resource_manager: ResourceManager,
        release_interval_s: Optional[float] = None,
    ):
        self._topology = topology
        self._resource_manager = resource_manager
        self._idle_detector = IdleDetector()
        # Per-op minimum interval between releases. ``None`` or non-positive
        # disables it and preserves the legacy behavior of releasing whenever
        # the raw evaluation says so. Wall clock (``time.time()``) matches the
        # idiom already used by ``IdleDetector``.
        if release_interval_s is None or release_interval_s <= 0:
            self._release_interval_s = 0.0
        else:
            self._release_interval_s = float(release_interval_s)
        # Per-op timestamp of the last release that actually produced output.
        # A missing entry reads as 0, which falls outside the interval so the
        # first release for each op is not throttled.
        self._last_release_time: Dict[PhysicalOperator, float] = {}

    def notify_release_emitted(self, op: PhysicalOperator) -> None:
        """Record that a release granted to ``op`` actually yielded output.

        Callers must invoke this only once task output was really read, so the
        interval throttles the rate at which upstream tasks are unblocked to
        produce more output rather than the rate at which releases are merely
        offered. A release that turns out to be a no-op leaves the interval
        untouched and stays available for the next iteration."""
        self._last_release_time[op] = time.time()

    def should_unblock(self, op: PhysicalOperator) -> bool:
        """Return True if output backpressure should be relaxed for ``op``
        to preserve pipeline liveness.

        With a positive ``release_interval_s``, releases that produced output
        are rate-limited to at most one per interval per op. This is a pure
        query: the caller is responsible for calling ``notify_release_emitted``
        once the granted release actually yields output."""
        # Evaluate first, unconditionally so the idle-detection state advances
        # (and its idle warning keeps firing) regardless of the throttle. The
        # unblock it may authorize is still gated by the interval below; only the
        # idle bookkeeping itself is not.
        if not self._evaluate_unblock_raw(op):
            return False
        if self._release_interval_s <= 0:
            return True
        last_release_time = self._last_release_time.get(op, 0)
        return time.time() - last_release_time >= self._release_interval_s

    def _evaluate_unblock_raw(self, op: PhysicalOperator) -> bool:
        """Underlying liveness check without interval throttling."""
        downstream_eligible_ops = list(
            self._resource_manager.get_downstream_eligible_ops(op)
        )

        # If this operator is a terminal one (no downstream eligible ops):
        # - No external consumer (e.g., write pipelines where we control draining):
        #   always unblock to maintain liveness.
        # - External consumer (iter_batches, streaming_split): only unblock if
        #   consumers are starving (blocked waiting in get_output_blocking). This
        #   prevents blocks from piling up when consumers are slow, while still
        #   maintaining liveness when the budget is too small for even one block.
        if not downstream_eligible_ops:
            if not self._resource_manager.has_external_consumer:
                return True
            # Check the DAG root rather than the last eligible op because
            # consumers block in get_output_blocking on the root's OpState,
            # which may differ (e.g., OutputSplitter or LimitOperator).
            output_op = terminal_operator_from_topology(self._topology)
            output_op_state = self._topology[output_op]
            return output_op_state.num_waiting_consumers > 0

        for downstream_op in downstream_eligible_ops:
            # To maintain liveness of the pipeline, we relax output backpressure
            # in one of the following cases.
            if downstream_op.num_active_tasks() == 0:
                downstream_op_state = self._topology[downstream_op]

                # Case 1: Downstream operator
                #   - Does *not* have running tasks and
                #   - Is not able to schedule (resource constrained)
                #
                # In this case by relaxing output backpressure we allow upstream
                # operator's task to complete sooner to free up resources.
                if not self._can_submit_new_task(downstream_op):
                    return True

                # Case 2: Downstream operator
                #   - Does *not* have running tasks and
                #   - *Can* schedule new tasks
                #   - Does *not* have any input blocks in the queue
                #
                # In this case we relax output backpressure to produce at least
                # 1 block for downstream operator.
                elif downstream_op_state.total_enqueued_input_blocks() == 0:
                    return True

        # As a last resort we check whether operator has been idling (ie not
        # producing any outputs) for a while, and unblock in that case.
        return self._idle_detector.detect_idle(op)

    def _can_submit_new_task(self, op: PhysicalOperator) -> bool:
        """Whether ``op`` can submit a new task under current resource budgets.

        Falls back to True when no op-level resource allocator is enabled —
        in that case there is no budget-based throttling to wait on, so the
        liveness check shouldn't claim downstream is blocked on resources.
        """
        if not self._resource_manager.op_resource_allocator_enabled():
            return True
        return self._resource_manager.op_resource_allocator.can_submit_new_task(op)


class OpBufferQueue:
    """A FIFO queue to buffer RefBundles between upstream and downstream operators.
    This class is thread-safe.

    Args:
        num_splits: Number of output splits operator's output is partitioned into.
            In case of `num_splits` > 1, bundles are routed to corresponding queue
             based on their `bundle.output_split_idx`.
    """

    def __init__(self, num_splits: int):
        assert num_splits >= 1, f"n_splits must be >= 1, got {num_splits}"

        self._queues: List[ThreadSafeBundleQueue] = [
            ThreadSafeBundleQueue(create_bundle_queue()) for _ in range(num_splits)
        ]

    @property
    def memory_usage(self) -> int:
        """The total memory usage of the queue in bytes."""
        return sum(q.estimate_size_bytes() for q in self._queues)

    @property
    def num_blocks(self) -> int:
        """The total number of blocks in the queue."""
        return sum(q.num_blocks() for q in self._queues)

    def __len__(self):
        return sum(len(q) for q in self._queues)

    def has_next(self, output_split_idx: Optional[int] = None) -> bool:
        """Whether next RefBundle is available.

        Args:
            output_split_idx: If specified, only check ref bundles with the
                given output split. When None, checks the default queue (index 0).

        Returns:
            ``True`` if a ``RefBundle`` is available for the requested split.
        """
        return self._get_queue_for(output_split_idx).has_next()

    def append(self, bundle: RefBundle):
        """Append a RefBundle to the queue."""
        self._get_queue_for(bundle.output_split_idx).add(bundle)

    def pop(self, output_split_idx: Optional[int] = None) -> Optional[RefBundle]:
        """Pop a RefBundle from the queue.

        Args:
            output_split_idx: If specified, only pop a RefBundle
                with the given output split. When None, pops from the default
                queue (index 0).
        Returns:
            A RefBundle if available, otherwise None.
        """
        try:
            bundle = self._get_queue_for(output_split_idx).get_next()
            # NOTE: We're making a copy of the `RefBundle` object to seal off
            #       any potential modifcations to it from propagating backwards:
            #
            #       For ex, `OutputSplitter` modifies `RefBundle.output_split_idx`
            #       that could affect original bundles that could be materialized,
            #       therefore undermining these when these are being reused.
            return dataclasses.replace(bundle)
        except IndexError:
            return None

    def clear(self):
        for q in self._queues:
            q.clear()

    def _get_queue_for(self, output_split_idx: Optional[int]) -> ThreadSafeBundleQueue:
        assert output_split_idx is not None or len(self._queues) == 1, (
            "Setting `output_split_idx` to null is only allowed for queues "
            f"with no output splitting (got {len(self._queues)} total queues)"
        )

        target_output_split_idx = output_split_idx or 0

        assert target_output_split_idx < len(self._queues), (
            f"Output split index is out of range (got {target_output_split_idx}, "
            f"but only {list(range(len(self._queues)))} splits are available)"
        )

        # If output split idx is null, fallback to the first queue
        return self._queues[target_output_split_idx]


@dataclass
class OpSchedulingStatus:
    """The scheduling status of an operator.

    This will be updated each time when StreamingExecutor makes
    a scheduling decision, i.e., in each `select_operator_to_run`
    call.
    """

    # Whether the op was considered runnable in the last scheduling
    # decision.
    runnable: bool = False
    # Whether the resources were sufficient for the operator to run
    # in the last scheduling decision.
    under_resource_limits: bool = False


class OpState:
    """The execution state tracked for each PhysicalOperator.

    This tracks state to manage input and output buffering for StreamingExecutor and
    progress bars, which is separate from execution state internal to the operators.

    Note: we use the `deque` data structure here because it is thread-safe, enabling
    operator queues to be shared across threads.
    """

    def __init__(self, op: PhysicalOperator, inqueues: List[OpBufferQueue], index: int):
        # Each input queue is connected to another operator's output queue.
        assert len(inqueues) == len(op.input_dependencies), (op, inqueues)
        self.input_queues: List[OpBufferQueue] = inqueues
        # The output queue is connected to another operator's input queue (same object).
        #
        # Note: this queue is also accessed concurrently from the consumer thread.
        # (in addition to the streaming executor thread). Hence, it must be a
        # thread-safe type such as `deque`.
        self.output_queue: OpBufferQueue = OpBufferQueue(
            num_splits=op.num_output_splits()
        )
        self.op = op
        self.num_completed_tasks = 0
        self.inputs_done_called = False
        # Tracks whether `input_done` is called for each input op.
        self.input_done_called = [False] * len(op.input_dependencies)
        # Used for StreamingExecutor to signal exception or end of execution
        self._finished: bool = False
        self._exception: Optional[Exception] = None
        self._scheduling_status = OpSchedulingStatus()
        self._schema: Optional["Schema"] = None
        self._warned_on_schema_divergence: bool = False
        # Tracks consumers blocked in get_output_blocking().
        # Used to detect consumer starvation.
        # _output_lock guards all fields mutated concurrently by consumer
        # threads (num_waiting_consumers, outqueue metrics) since += / -=
        # are not atomic.
        self._num_waiting_consumers: int = 0
        self._output_lock = threading.Lock()
        self._index = index

    @property
    def num_waiting_consumers(self) -> int:
        """Return the number of consumers currently blocked in get_output_blocking."""
        return self._num_waiting_consumers

    def __repr__(self):
        return f"OpState({self.op.name})"

    def has_pending_input_bundles(self) -> bool:
        return any(len(q) > 0 for q in self.input_queues)

    def has_pending_output_bundles(self) -> bool:
        return len(self.output_queue) > 0

    def total_enqueued_input_blocks(self) -> int:
        """Total number of blocks currently enqueued among:
        1. Input queue(s) pending dispatching (``OpState.input_queues``)
        2. Operator's internal queues (like ``MapOperator``s ref-bundler, etc)
        """
        external_queue_size = sum(q.num_blocks for q in self.input_queues)
        internal_queue_size = (
            self.op.internal_input_queue_num_blocks()
            if isinstance(self.op, InternalQueueOperatorMixin)
            else 0
        )
        return external_queue_size + internal_queue_size

    def total_enqueued_input_blocks_bytes(self) -> int:
        """Total number of bytes occupied by input bundles currently enqueued among:
        1. Input queue(s) pending dispatching (``OpState.input_queues``)
        2. Operator's internal queues (like ``MapOperator``s ref-bundler, etc)
        """
        internal_queue_size_bytes = (
            self.op.internal_input_queue_num_bytes()
            if isinstance(self.op, InternalQueueOperatorMixin)
            else 0
        )
        return self.input_queue_bytes() + internal_queue_size_bytes

    def total_enqueued_output_blocks(self) -> int:
        """Total number of blocks currently enqueued among:

        1. Output queue(s) pending dispatching (``OpState.output_queue``)
        2. Operator's internal output queues (like ``MapOperator``s reordering
        bundle-queue, when ``preserve_order=True`` etc)
        """
        external_queue_size = self.output_queue.num_blocks
        internal_queue_size = (
            self.op.internal_output_queue_num_blocks()
            if isinstance(self.op, InternalQueueOperatorMixin)
            else 0
        )

        return external_queue_size + internal_queue_size

    def total_enqueued_output_blocks_bytes(self) -> int:
        """Total number of bytes occupied by output bundles currently enqueued
        among:

        1. Output queue(s) pending dispatching (``OpState.output_queue``)
        2. Operator's internal output queues (like ``MapOperator``s reordering
        bundle-queue, when ``preserve_order=True`` etc)
        """
        internal_queue_size_bytes = (
            self.op.internal_output_queue_num_bytes()
            if isinstance(self.op, InternalQueueOperatorMixin)
            else 0
        )

        return self.output_queue_bytes() + internal_queue_size_bytes

    def add_output(self, ref: RefBundle) -> None:
        """Move a bundle produced by the operator to its outqueue."""

        if ref.schema is not None:
            out_ref, diverged = dedupe_schemas_with_validation(
                self._schema,
                ref,
                enforce_schemas=self.op.data_context.enforce_schemas,
            )

            if (
                diverged
                and not self._warned_on_schema_divergence
                and self.op.data_context.enforce_schemas
            ):
                warning_message = _build_schemas_mismatch_warning(
                    self._schema, ref.schema
                )
                logger.warning(warning_message)

            ref = out_ref
            self._schema = ref.schema
            self._warned_on_schema_divergence |= diverged

        self.output_queue.append(ref)
        self.num_completed_tasks += 1

        self.refresh_actor_metrics()
        # Near zero under the actor-only backend, which moves inputs into the
        # operator as soon as they arrive.
        for next_op in self.op.output_dependencies:
            next_op.metrics.num_external_inqueue_blocks += len(ref.blocks)
            next_op.metrics.num_external_inqueue_bytes += ref.size_bytes()
        self.op.metrics.num_external_outqueue_blocks += len(ref.blocks)
        self.op.metrics.num_external_outqueue_bytes += ref.size_bytes()

    def refresh_actor_metrics(self) -> None:
        """Copy the operator's actor-pool counts into its runtime metrics."""
        actor_info = self.op.get_actor_info()
        self.op.metrics.num_alive_actors = actor_info.running
        self.op.metrics.num_restarting_actors = actor_info.restarting
        self.op.metrics.num_pending_actors = actor_info.pending
        # Update actor pool utilization metrics for monitoring scaling behavior
        self.op.metrics.num_active_actors = actor_info.active
        self.op.metrics.num_idle_actors = actor_info.idle
        self.op.metrics.pool_utilization = actor_info.pool_utilization
        self.op.metrics.num_tasks_in_flight = actor_info.tasks_in_flight

    def move_input_into_op(self) -> None:
        """Move a bundle from the operator inqueue to the operator itself."""
        for i, inqueue in enumerate(self.input_queues):
            ref = inqueue.pop()
            if ref is not None:
                self.op.add_input(ref, input_index=i)
                self.op.metrics.num_external_inqueue_bytes -= ref.size_bytes()
                self.op.metrics.num_external_inqueue_blocks -= len(ref.blocks)
                input_op = self.op.input_dependencies[i]
                # TODO: This needs to be cleaned up.
                # the input_op's output queue = curr_op's input queue
                input_op.metrics.num_external_outqueue_blocks -= len(ref.blocks)
                input_op.metrics.num_external_outqueue_bytes -= ref.size_bytes()
                return

        assert False, "Nothing to dispatch"

    def dispatch_next_task(self) -> None:
        """Move a bundle from the operator inqueue to the operator itself."""
        self.move_input_into_op()

    def get_output_blocking(
        self, output_split_idx: Optional[int], scheduler_wakeup: threading.Event
    ) -> RefBundle:
        """Get an item from this node's output queue, blocking as needed.

        This method must be thread-safe.

        Args:
            output_split_idx: Optional output split index for streaming-split
                consumers; ``None`` reads from the default output queue.
            scheduler_wakeup: Set when this consumer takes output or starts
                waiting for it, either of which can free capacity for the
                scheduling loop.

        Returns:
            The RefBundle from the output queue, or an error / end of stream indicator.

        Raises:
            StopIteration: If all outputs are already consumed.
            Exception: If there was an exception raised during execution.
        """
        starving = False
        try:
            while True:
                # Check if StreamingExecutor has caught an exception or is done
                # execution.
                if self._exception is not None:
                    raise self._exception
                elif self._finished and not self.output_queue.has_next(
                    output_split_idx
                ):
                    raise StopIteration()
                ref = self.output_queue.pop(output_split_idx)
                if ref is not None:
                    # Update outqueue metrics and ResourceBank under the same
                    # lock: multiple consumer threads call get_output_blocking()
                    # concurrently so -= and ResourceBank dict mutations are
                    # not atomic without it.
                    # TODO: Abstract queue-releated metrics to queue.
                    with self._output_lock:
                        self.op.metrics.num_external_outqueue_blocks -= len(ref.blocks)
                        self.op.metrics.num_external_outqueue_bytes -= ref.size_bytes()
                        if self.op._resource_bank is not None:
                            for br in ref.block_refs:
                                self.op._resource_bank.on_block_consumed(input_ref=br)
                    scheduler_wakeup.set()
                    return ref
                if not starving:
                    # Queue is empty — mark this consumer as starving.
                    with self._output_lock:
                        self._num_waiting_consumers += 1
                    scheduler_wakeup.set()
                    starving = True
                time.sleep(0.01)
        finally:
            if starving:
                with self._output_lock:
                    self._num_waiting_consumers -= 1

    def input_queue_bytes(self) -> int:
        """Return the object store memory of this operator's inqueue."""
        total = 0
        for op, inq in zip(self.op.input_dependencies, self.input_queues):
            # Exclude existing input data items from dynamic memory usage.
            if not isinstance(op, InputDataBuffer):
                total += inq.memory_usage
        return total

    def output_queue_bytes(self) -> int:
        """Return the object store memory of this operator's outqueue."""
        return self.output_queue.memory_usage

    def mark_finished(self, exception: Optional[Exception] = None):
        """Marks this operator as finished. Used for exiting get_output_blocking."""
        if exception is None:
            self._finished = True
        else:
            self._exception = exception

    def op_tag(self) -> str:
        return f"{self.op.name}_{self._index}"


def build_streaming_topology(
    dag: PhysicalOperator,
    options: ExecutionOptions,
    block_ref_counter: BlockRefCounter,
    lineage_tracker: Optional["LineageTracker"] = None,
    resource_bank: Optional["ResourceBankBase"] = None,
) -> Topology:
    """Instantiate the streaming operator state topology for the given DAG.

    This involves creating the operator state for each operator in the DAG,
    registering it with this class, and wiring up the inqueues/outqueues of
    dependent operator states.

    Args:
        dag: The operator DAG to instantiate.
        options: The execution options to use to start operators.
        block_ref_counter: The executor-wide shared counter for tracking
            object-store memory.
        lineage_tracker: Optional tracker for experimental lineage reconstruction.
            Attached to every operator so they can record task lineage as they
            execute. ``None`` disables tracking.
        resource_bank: Optional per-executor ResourceBankBase for actor-only
            accounting.

    Returns:
        The topology dict holding the streaming execution state.
    """

    topology: Topology = {}

    # DFS walk to wire up operator states.
    def setup_state(op: PhysicalOperator) -> OpState:
        if op in topology:
            raise ValueError("An operator can only be present in a topology once.")

        # Wire up the input outqueues to this op's inqueues.
        inqueues = []
        for parent in op.input_dependencies:
            parent_state = setup_state(parent)
            inqueues.append(parent_state.output_queue)

        # Create state.
        op_state = OpState(op, inqueues, index=len(topology))
        topology[op] = op_state
        op.start(
            options, block_ref_counter, lineage_tracker, resource_bank=resource_bank
        )
        return op_state

    setup_state(dag)
    return topology


def _clear_downstream_completion_state(
    topology: Topology, start_op: PhysicalOperator
) -> None:
    """Clear the completion state of ``start_op`` and everything downstream so a
    re-injected seed input can flow through again.

    A finished op clears its external input queue every tick and is filtered out
    of dispatch (see ``update_operator_states`` / ``get_eligible_operators``), and
    ``_is_execution_marked_finished`` / ``inputs_done_called`` are one-way latches.
    Walk the operator subgraph downstream of ``start_op`` and clear them; normal
    completion re-fires once the reconstructed partition finishes draining.
    """
    stack = [start_op]
    seen = set()
    while stack:
        op = stack.pop()
        if op in seen:
            continue
        seen.add(op)
        op._is_execution_marked_finished = False
        op._inputs_complete = False
        op_state = topology[op]
        op_state.inputs_done_called = False
        op_state.input_done_called = [False] * len(op.input_dependencies)
        stack.extend(op.output_dependencies)

    logger.info(
        "[lineage-reconstruction] Cleared completion state for operators: "
        + ", ".join(f'"{op.name}"' for op in seen)
    )


def _reconstruct_lost_object(
    topology: Topology,
    lineage_tracker: "LineageTracker",
    state: "OpState",
    task: OpTask,
    lost_error: Exception,
) -> None:
    """Plan and trigger a reconstruction for a lost task output.

    Walks the failed task's dependencies to its seed tasks, gets their retained seed inputs,
    and resubmits them to the source operator. Only the branches on the
    path to the lost object are re-executed -- outputs the plan does not need are
    dropped as ``OBJECT_PRUNED`` rather than re-emitted. With
    ``FT_TRACK_SURVIVING_INPUTS``, the failed task's inputs that are still alive
    are kept for its re-run, and only the lost ones are traced (see
    ``_plan_input_reuse``). If none is lost, the task re-runs on its own input
    and nothing else re-runs.

    Args:
        topology: The executor's operator topology, searched for the operator
            that retained each seed task's input.
        lineage_tracker: The tracker recording the dataset's task lineage.
        state: The state of the operator whose task output was lost.
        task: The task whose output was lost.
        lost_error: The error raised when reading the lost output.

    Raises:
        LineageReconstructionError: If reconstruction cannot start. It is the
            only exception raised for a "cannot reconstruct" path: this runs on the
            executor thread, so the caller catches it and falls back to the error
            path rather than tearing down the whole dataset.
    """
    if not isinstance(task, DataOpTask) or not task.is_lineage_tracked:
        raise LineageReconstructionError(
            lost_error,
            f"task {task.task_index()} on operator {state.op.name!r} is not tracked "
            "by the lineage graph.",
        ) from lost_error

    reuse = (
        _plan_input_reuse(
            topology=topology,
            op=state.op,
            task=task,
            lineage_tracker=lineage_tracker,
            lost_error=lost_error,
        )
        if execution_flags.FT_TRACK_SURVIVING_INPUTS
        else None
    )
    reused_inputs = frozenset(reuse.reused) if reuse is not None else frozenset()

    # A retry of a failed reconstruction attempt reuses the reconstruction plans it served; a fresh failure
    # opens a new one. Plans keep separate buckets on shared ancestors, so concurrent
    # plans do not interfere.
    # A plan's trace can stop at a task with a queued reconstruction task and return
    # no seeds, while another plan of the same task reaches a seed. So each seed is
    # re-executed only for the plans whose trace returned it.
    seed_to_plan_ids: Dict[str, Set[str]] = defaultdict(set)
    reconstruction_plan_ids: Set[str] = set()
    try:
        if task.reconstruction_plan_ids:
            for failed_plan_id in sorted(task.reconstruction_plan_ids):
                seed_ids, reconstruction_plan_id = lineage_tracker.register_task_failed(
                    task.lineage_task_id, failed_plan_id, reused_inputs=reused_inputs
                )
                for seed_id in seed_ids:
                    seed_to_plan_ids[seed_id].add(reconstruction_plan_id)
                reconstruction_plan_ids.add(reconstruction_plan_id)
        else:
            seed_ids, reconstruction_plan_id = lineage_tracker.register_task_failed(
                task.lineage_task_id, reused_inputs=reused_inputs
            )
            for seed_id in seed_ids:
                seed_to_plan_ids[seed_id].add(reconstruction_plan_id)
            reconstruction_plan_ids.add(reconstruction_plan_id)
    except ValueError as err:
        raise LineageReconstructionError(
            lost_error,
            f"task {task.lineage_task_id} on operator {state.op.name!r} is not "
            f"registered with the lineage graph ({err}).",
        ) from lost_error

    seed_task_ids = sorted(seed_to_plan_ids)
    plans_str = ", ".join(sorted(reconstruction_plan_ids))

    # Get each seed's retained input from the tracker, and the operator that ran the
    # seed, which is where the input is re-injected.
    resubmissions = []
    for seed_id in seed_task_ids:
        try:
            seed_input = lineage_tracker.get_seed_input(seed_id)
        except ValueError as err:
            raise LineageReconstructionError(
                lost_error, f"no retained input for seed task {seed_id} ({err})."
            ) from lost_error
        seed_op = next(
            (
                op
                for op in topology
                if isinstance(op, LineageReconstructionMixin)
                and op.owns_data_task(seed_id)
            ),
            None,
        )
        if seed_op is None:
            raise LineageReconstructionError(
                lost_error, f"no operator owns seed task {seed_id}."
            ) from lost_error
        resubmissions.append((seed_id, seed_op, seed_input))

    if reuse is not None:
        if reuse.restart_input is not None and (
            reuse.consumer_op.join_queued_reconstruction_task(
                reuse.lineage_task_id, reconstruction_plan_ids
            )
        ):
            # A queued re-run of this task already holds its input. Plans that
            # became ready at different times can release the same blocks, so
            # that input can share blocks with this attempt's: keep those
            # charged for it, and let the abort release the rest.
            queued = reuse.consumer_op.queued_input_block_ids(reuse.lineage_task_id)
            reuse.consumer_op.commit_claimed_inputs(
                task.task_index(),
                [claim for claim in reuse.claims if claim.block_id in queued],
                reuse.producer_op,
            )
            logger.debug(
                "[lineage-reconstruction] Plan(s) %s joined the queued "
                "reconstruction task of task %s on operator %r.",
                plans_str,
                task.lineage_task_id,
                state.op.name,
            )
            reuse = None
        else:
            # The abort must keep the claimed inputs charged instead of
            # releasing them.
            reuse.consumer_op.commit_claimed_inputs(
                task.task_index(), reuse.claims, reuse.producer_op
            )
            logger.debug(
                "[lineage-reconstruction] Task %s keeps %d surviving input "
                "block(s) for its re-run.",
                task.lineage_task_id,
                len(reuse.claims),
            )
    # Abort the task so the operator releases every resource it reserved. It's
    # not counted as failed since its lost output is being reconstructed.
    task.mark_aborted(lost_error, aborted_for_reconstruction=True)
    if reuse is not None:
        if reuse.restart_input is not None:
            _requeue_failed_task(
                topology=topology,
                op=reuse.consumer_op,
                lineage_task_id=reuse.lineage_task_id,
                reconstruction_plan_ids=reconstruction_plan_ids,
                restart_input=reuse.restart_input,
            )
            return
        # The plan's re-run of the failed task waits for its lost inputs and
        # takes the surviving ones from here.
        (reconstruction_plan_id,) = reconstruction_plan_ids
        reuse.producer_op.seed_reused_inputs(
            reconstruction_plan_id=reconstruction_plan_id,
            failed_lineage_task_id=reuse.lineage_task_id,
            reused=reuse.reused,
        )

    for seed_id, seed_op, seed_input in resubmissions:
        # Clear the completion state of the seed op and everything downstream so a
        # re-injected seed input can flow through again.
        _clear_downstream_completion_state(topology, seed_op)
        seed_plan_ids = seed_to_plan_ids[seed_id]
        seed_plans_str = ", ".join(sorted(seed_plan_ids))
        # If a reconstruction task for this seed is already queued, these plans join it.
        if seed_op.join_queued_reconstruction_task(seed_id, seed_plan_ids):
            logger.info(
                "[lineage-reconstruction] Plan(s) %s joined the queued reconstruction task "
                "of seed task %s on operator %r.",
                seed_plans_str,
                seed_id,
                seed_op.name,
            )
            continue
        # `OpState.output_queue` of the source is the seed op's `input_queues[0]`
        # (same object, wired in `build_streaming_topology`).
        # Backpressure gates the resubmission like any other input.
        # The seed's identity travels on the bundle as its `reconstruction_stamp`.
        # Without it the resubmitted bundle is minted a fresh id and the plan never
        # resolves.
        seed_input = seed_op.stamp_seed_reconstruction_task(
            seed_id, seed_plan_ids, seed_input
        )
        source_op = seed_op.input_dependencies[0]
        topology[source_op].add_output(seed_input)
        logger.info(
            "[lineage-reconstruction] Re-injected seed task %s on operator %r "
            "(~%s bytes) for plan(s) %s.",
            seed_id,
            seed_op.name,
            seed_input.size_bytes(),
            seed_plans_str,
        )

    if not seed_task_ids:
        logger.warning(
            "Reconstructing lost object for task %s via plan(s) %s from pending "
            "reconstruction tasks. No seed task is resubmitted.",
            task.lineage_task_id,
            plans_str,
        )
        return
    logger.warning(
        "Reconstructing lost object for task %s via plan(s) %s from seed task(s) %s.",
        task.lineage_task_id,
        plans_str,
        ", ".join(seed_task_ids),
    )


@dataclass
class _InputReuse:
    """The surviving inputs a failed task reuses (see ``_plan_input_reuse``)."""

    # The failed task.
    lineage_task_id: "LineageTaskId"
    # The surviving inputs the consumer operator claimed. The plan withholds
    # them until the lost inputs are rebuilt.
    claims: List[ClaimedInput]
    # The failed task's operator, which claimed them.
    consumer_op: LineageReconstructionMixin
    # The operator that produced every input of the task.
    producer_op: LineageReconstructionMixin
    # The task's whole input, in its original order, when every input is kept:
    # the task re-runs on it directly instead of waiting for a rebuild.
    restart_input: Optional[RefBundle] = None

    @property
    def reused(self) -> Dict["ParentBlockOutput", RefBundle]:
        """The claimed inputs, each a one-block bundle, by the output it is."""
        return {c.survivor.dependency: c.survivor.bundle for c in self.claims}


def _requeue_failed_task(
    *,
    topology: Topology,
    op: LineageReconstructionMixin,
    lineage_task_id: "LineageTaskId",
    reconstruction_plan_ids: Set[str],
    restart_input: RefBundle,
) -> None:
    """Queue a failed task's re-run on its own input, which it kept whole."""
    _clear_downstream_completion_state(topology, op)
    stamped = op.stamp_restart_task(
        lineage_task_id, reconstruction_plan_ids, restart_input
    )
    topology[op.input_dependencies[0]].add_output(stamped)
    logger.info(
        "[lineage-reconstruction] Re-queued task %s on operator %r on its own "
        "%d input block(s), all still alive, for plan(s) %s.",
        lineage_task_id,
        op.name,
        len(restart_input.blocks),
        ", ".join(sorted(reconstruction_plan_ids)),
    )


def _is_own_actor_death(error: Exception) -> bool:
    """Whether ``error`` says the actor running the failed task died, rather
    than the producer of one of its inputs.

    Ray raises the two differently:

    - The task's own actor died: a bare ``RayActorError`` (or a subclass such
      as ``ActorDiedError``). Its inputs are untouched, so the task can re-run
      on them.
    - An input's producer actor died: the input object stores that error, and
      reading it raises it wrapped in a ``RayTaskError`` (an instance of both
      classes). That input is lost, so a re-run on the same input would fail
      again.
    """
    return isinstance(error, RayActorError) and not isinstance(error, RayTaskError)


def _failed_object_hex(error: Exception) -> Optional[str]:
    """The object a task failed to read its input from, if ``error`` names one."""
    for candidate in (error, getattr(error, "cause", None)):
        if isinstance(candidate, ObjectLostError):
            return candidate.object_ref_hex
    return None


def _plan_input_reuse(
    *,
    topology: Topology,
    op: PhysicalOperator,
    task: DataOpTask,
    lineage_tracker: "LineageTracker",
    lost_error: Exception,
) -> Optional[_InputReuse]:
    """Let the failed task's operator claim the task's inputs that are still
    alive, so they stay charged until its re-run takes them, and only the lost
    inputs are rebuilt.

    If no input is lost because the task's own actor died, and every input
    can be claimed, the task re-runs on its whole input (``restart_input``).

    Returns ``None`` to reconstruct every input as before, which happens when:
      - the operator doesn't keep the task's input, or the task serves more
        than one plan;
      - the input doesn't match the task's recorded dependencies, or comes from
        more than one operator;
      - no input is lost and the task's own actor didn't die;
      - no input survives that the operator can claim.
    """
    if not isinstance(op, LineageReconstructionMixin):
        return None
    lineage_task_id = task.lineage_task_id
    if lineage_task_id is None:
        return None

    def declined(reason: str, *args: Any) -> None:
        logger.debug(
            "[lineage-reconstruction] Task %s reuses none of its inputs: " + reason,
            lineage_task_id,
            *args,
        )
        return None

    if len(task.reconstruction_plan_ids) > 1:
        return declined("it serves %d plans.", len(task.reconstruction_plan_ids))
    if len(op.input_dependencies) != 1:
        return declined("it reads from %d operators.", len(op.input_dependencies))
    task_index = task.task_index()
    inputs = op.running_task_input(task_index)
    if inputs is None or not inputs.blocks:
        return declined("its input is not kept.")
    try:
        dependencies = lineage_tracker.task_input_dependencies(lineage_task_id)
    except ValueError:
        return declined("its dependencies are not tracked.")
    if len(dependencies) != len(inputs.blocks):
        return declined(
            "%d input blocks but %d dependencies.",
            len(inputs.blocks),
            len(dependencies),
        )
    producer_ops = {
        next(
            (
                other
                for other in topology
                if isinstance(other, LineageReconstructionMixin)
                and other.owns_data_task(dependency.parent_lineage_task_id)
            ),
            None,
        )
        for dependency in dependencies
    }
    if len(producer_ops) != 1:
        return declined("its inputs come from %d operators.", len(producer_ops))
    (producer_op,) = producer_ops
    if producer_op is None:
        return declined("no operator owns its producer tasks.")

    # The driver owns every block, so this is a local lookup. Core drops a dead
    # node's copies when it learns of the death. A block whose primary copy (on
    # the node that made it) is gone is lost even if other copies survive:
    # without Core lineage reconstruction its owner marks it failed, and every
    # later read raises. A block small enough to live in the driver's memory
    # store reports no node either, so it is rebuilt, as without reuse.
    # ``Any``: block refs are typed ``ray.types.ObjectRef``, which neither
    # matches the ``ray.ObjectRef`` the lookup takes nor declares ``hex``.
    refs: List[Any] = [entry.ref for entry in inputs.blocks]
    locations: Dict[Any, Dict[str, Any]] = get_local_object_locations(refs)
    failed_hex = _failed_object_hex(lost_error)
    survivors: List[SurvivingInput] = []
    num_lost = 0
    # ``RefBundle.__post_init__`` always fills in ``slices``.
    slices = cast(Tuple[Optional[BlockSlice], ...], inputs.slices)
    for dependency, entry, block_slice, ref in zip(
        dependencies, inputs.blocks, slices, refs
    ):
        node_ids = (locations.get(ref) or {}).get("node_ids") or []
        primary = entry.metadata.node_id
        if (
            not node_ids
            or (primary is not None and primary not in node_ids)
            or ref.hex() == failed_hex
        ):
            num_lost += 1
            continue
        survivors.append(
            SurvivingInput(
                dependency=dependency,
                bundle=RefBundle(
                    blocks=(entry,),
                    owns_blocks=inputs.owns_blocks,
                    schema=inputs.schema,
                    slices=(block_slice,),
                ),
                node_ids=frozenset(node_ids),
            )
        )
    if num_lost == 0 and not _is_own_actor_death(lost_error):
        return declined(
            "all %d input block(s) still have their primary copy, but its own "
            "actor didn't die.",
            len(refs),
        )

    claims = op.claim_surviving_inputs(
        task_index=task_index, survivors=survivors, producer_op=producer_op
    )
    if not claims:
        return declined(
            "%d of %d block(s) are lost and none of the %d survivor(s) can be kept.",
            num_lost,
            len(refs),
            len(survivors),
        )
    return _InputReuse(
        lineage_task_id=lineage_task_id,
        claims=claims,
        consumer_op=op,
        producer_op=producer_op,
        restart_input=(
            inputs if num_lost == 0 and len(claims) == len(survivors) else None
        ),
    )


def _handle_data_op_task_exception(
    exc: BaseException,
    operator_name: str,
    max_errored_blocks: int,
    num_errored_blocks: int,
) -> int:
    """Apply ``max_errored_blocks`` accounting to a block-level error.

    Increments the errored-block count, then either logs+ignores or re-raises
    once the budget is exhausted. Returns the updated count so callers can
    keep a running total without relying on ``nonlocal``.
    """
    num_errored_blocks += 1
    should_ignore = max_errored_blocks < 0 or max_errored_blocks >= num_errored_blocks
    error_message = (
        f'An exception was raised from a task of operator "{operator_name}".'
    )
    if should_ignore:
        remaining = (
            max_errored_blocks - num_errored_blocks
            if max_errored_blocks >= 0
            else "unlimited"
        )
        error_message += (
            " Ignoring this exception with remaining"
            f" max_errored_blocks={remaining}."
        )
        logger.error(error_message, exc_info=exc)
    else:
        error_message += (
            " Dataset execution will now abort."
            " To ignore this exception and continue, set"
            " DataContext.max_errored_blocks."
        )
        # For a user-code error the traceback is re-logged (cleaned) when the
        # exception propagates to the top-level handler, so don't dump it here
        # too. Genuine internal / system errors keep the full traceback in
        # place for diagnostics.
        if isinstance(exc, UserCodeException):
            logger.error(error_message)
        else:
            logger.error(error_message, exc_info=exc)
        raise exc from None
    return num_errored_blocks


def recover_or_count_lost_output(
    *,
    topology: Topology,
    lineage_tracker: Optional["LineageTracker"],
    state: "OpState",
    task: OpTask,
    error: Exception,
    max_errored_blocks: int,
    num_errored_blocks: int,
) -> Tuple[int, bool]:
    """Start lineage reconstruction for a task whose output was lost (or whose
    actor died), else count ``error`` against ``max_errored_blocks``.

    Reconstruction applies only to a still-live, lineage-tracked task and a
    recoverable error (see ``is_data_lineage_recoverable_error``). Returns the
    updated errored-block count and whether a reconstruction started.
    """
    if (
        lineage_tracker is None
        or not isinstance(task, DataOpTask)
        or not task.is_lineage_tracked
        or task.has_finished
        or not is_data_lineage_recoverable_error(error)
    ):
        num_errored_blocks = _handle_data_op_task_exception(
            error, state.op.name, max_errored_blocks, num_errored_blocks
        )
        return num_errored_blocks, False
    logger.info(
        "[lineage-reconstruction] Detected %s on task %s of operator %r; "
        "attempting lineage reconstruction.",
        type(error).__name__,
        task.task_index(),
        state.op.name,
    )
    lineage_tracker.num_object_reconstruction_attempts += 1
    try:
        _reconstruct_lost_object(topology, lineage_tracker, state, task, error)
    except LineageReconstructionError as recon_error:
        # Reconstruction could not start: abort the task once and count it.
        task.mark_aborted(recon_error)
        num_errored_blocks = _handle_data_op_task_exception(
            recon_error, state.op.name, max_errored_blocks, num_errored_blocks
        )
        return num_errored_blocks, False
    return num_errored_blocks, True


def recover_or_count_fetch_failures(
    *,
    topology: Topology,
    lineage_tracker: Optional["LineageTracker"],
    failures: List[Tuple[DataOpTask, BaseException]],
    max_errored_blocks: int,
    num_errored_blocks: int,
) -> int:
    """Route deferred metadata-fetch failures like inline ``on_data_ready``
    errors: a lost block of a tracked task is reconstructed, anything else is
    counted against ``max_errored_blocks``.

    A task can fail several fetches in one pass. Once one of them starts a
    reconstruction, the plan re-produces all of that task's outputs, so its
    remaining failures are dropped rather than counted."""
    if not failures:
        return num_errored_blocks
    state_by_op_id = {op.id: op_state for op, op_state in topology.items()}
    reconstructed: Set[DataOpTask] = set()
    for task, error in failures:
        if task in reconstructed:
            continue
        state = state_by_op_id.get(task.producer_id)
        if state is None or not isinstance(error, Exception):
            num_errored_blocks = _handle_data_op_task_exception(
                error, task.operator_name, max_errored_blocks, num_errored_blocks
            )
            continue
        num_errored_blocks, started = recover_or_count_lost_output(
            topology=topology,
            lineage_tracker=lineage_tracker,
            state=state,
            task=task,
            error=error,
            max_errored_blocks=max_errored_blocks,
            num_errored_blocks=num_errored_blocks,
        )
        if started:
            reconstructed.add(task)
    return num_errored_blocks


def route_metadata_fetch_failures(
    *,
    topology: Topology,
    lineage_tracker: Optional["LineageTracker"],
    metadata_fetcher: "MetadataFetcher",
    max_errored_blocks: int,
    num_errored_blocks: int,
) -> int:
    """Emit the fetcher's ready pairs and fire its postponed done-callbacks,
    routing each step's failures through ``recover_or_count_fetch_failures``.

    Emit failures are routed before done-callbacks fire: a drained task whose
    last fetch failed is still live then, so it can be reconstructed rather
    than marked done and its loss counted."""
    for step in (metadata_fetcher.emit_ready, metadata_fetcher.fire_done_callbacks):
        num_errored_blocks = recover_or_count_fetch_failures(
            topology=topology,
            lineage_tracker=lineage_tracker,
            failures=step(),
            max_errored_blocks=max_errored_blocks,
            num_errored_blocks=num_errored_blocks,
        )
    return num_errored_blocks


def process_completed_tasks(
    topology: Topology,
    backpressure_policies: List[BackpressurePolicy],
    max_errored_blocks: int,
    output_backpressure_guard: OutputBackpressureGuard,
    metadata_fetcher: "MetadataFetcher",
    lineage_tracker: Optional["LineageTracker"] = None,
) -> CompletedTasks:
    """Process any newly completed tasks. To update operator
    states, call `update_operator_states()` afterwards.

    Args:
        topology: The topology of operators.
        backpressure_policies: The backpressure policies to use.
        max_errored_blocks: Max number of errored blocks to allow,
            unlimited if negative.
        output_backpressure_guard: Escape hatch for streaming output
            backpressure. Bumps a fully-throttled output limit (0 bytes) to
            1 byte when the guard signals a stall.
        metadata_fetcher: Resolves pulled (block_ref, meta_ref) pairs into
            emitted RefBundles. The threaded fetcher defers metadata fetches to
            a background thread (emitting in per-op order as they become ready);
            the inline fetcher emits synchronously.
        lineage_tracker: Optional tracker for experimental lineage reconstruction.
            When set, a lost task output is reconstructed from its lineage instead
            of counting as an errored block. ``None`` disables reconstruction.

    Returns:
        The number of errored blocks, and whether the call was idle.
    """
    # All active tasks, keyed by their waitables.
    active_tasks: Dict[Waitable, Tuple[OpState, OpTask]] = {}
    for op, state in topology.items():
        for task in op.get_active_tasks():
            active_tasks[task.get_waitable()] = (state, task)

    remaining_output_budget: Dict[OpState, int] = {}
    # Ops the guard unblocked this iteration. The release only counts against
    # the guard's interval once output is actually read below, so a release that
    # finds nothing to read doesn't consume the op's window.
    guard_released_ops: Set[PhysicalOperator] = set()
    for op, state in topology.items():
        # Check all backpressure policies for max_task_output_bytes_to_read
        # Use the minimum limit from all policies (most restrictive)
        max_bytes_to_read = None
        # Track the first policy that limits output (returning 0 bytes)
        limiting_policy = None
        for policy in backpressure_policies:
            policy_limit = policy.max_task_output_bytes_to_read(op)
            if policy_limit is not None:
                if policy_limit == 0 and limiting_policy is None:
                    limiting_policy = policy.name
                if max_bytes_to_read is None:
                    max_bytes_to_read = policy_limit
                else:
                    max_bytes_to_read = min(max_bytes_to_read, policy_limit)

        assert (
            max_bytes_to_read is None or max_bytes_to_read >= 0
        ), f"Max bytes to read must either be null or >= 0 (got {max_bytes_to_read})"

        # Apply the escape hatch after aggregating across all policies so it
        # fires regardless of which policy drove the limit to 0.
        if max_bytes_to_read == 0 and output_backpressure_guard.should_unblock(op):
            max_bytes_to_read = 1
            # Confirmed further down, once this op's output is really read.
            guard_released_ops.add(op)

        # When the guard bumped the limit above 0, clear the policy attribution too
        in_backpressure = max_bytes_to_read == 0
        op.notify_in_task_output_backpressure(
            in_backpressure, limiting_policy if in_backpressure else None
        )

        if max_bytes_to_read is not None:
            remaining_output_budget[state] = max_bytes_to_read

    # Process completed Ray tasks and notify operators.
    num_errored_blocks = 0
    waitables: List[Waitable] = []
    num_bytes_read = 0

    if active_tasks:
        # A task whose operator may read 0 bytes this iteration can't make
        # progress, yet its streaming generator usually has its next output
        # ready, so waiting on it would return immediately and busy-spin the
        # scheduling loop. Wait only on the other tasks. If there are none, the
        # scheduling loop waits at the end of its step instead. Still process
        # the output-backpressured tasks below so `on_data_ready(0)` keeps
        # tracking their backpressure time and drained tasks still reach the
        # fetcher.
        output_backpressured: List[Waitable] = []
        for waitable, (state, task) in active_tasks.items():
            if isinstance(task, DataOpTask) and remaining_output_budget.get(state) == 0:
                output_backpressured.append(waitable)
            else:
                waitables.append(waitable)

        ready = []
        if waitables:
            ready, _ = ray.wait(
                waitables,
                num_returns=len(waitables),
                fetch_local=False,
                timeout=WAIT_FOR_TASK_COMPLETION_TIMEOUT_S,
            )
        ready += output_backpressured

        # Organize tasks by the operator they belong to, and sort them by task index.
        # So that we'll process them in a deterministic order.
        # This is because backpressure policies may limit the number of blocks to read
        # per operator. In this case, we want to have fewer tasks finish quickly and
        # yield resources, instead of having all tasks output blocks together.
        ready_tasks_by_op: DefaultDict[OpState, List[OpTask]] = defaultdict(list)
        for ref in ready:
            state, task = active_tasks[ref]
            ready_tasks_by_op[state].append(task)

        # Per-op task processing. ``metadata_fetcher`` decides how each pulled
        # (block_ref, meta_ref) pair becomes an emitted RefBundle:
        # - inline mode: ``on_data_ready`` fetches + emits each pair inline and
        #   fires the task's done-callback at end-of-stream (``submit`` is a
        #   no-op).
        # - threaded mode: every pulled pair is deferred (budget arithmetic uses
        #   the block's local ``object_size``, no per-ref ``ray.get``) and handed
        #   to the background fetcher by ``submit``; emission and the postponed
        #   done-callback happen in ``route_metadata_fetch_failures``, preserving the per-op,
        #   per-task, per-pair emission order.
        for state, ready_tasks in ready_tasks_by_op.items():
            # TODO elaborate why sorting (helps preserve_order case)
            ready_tasks = sorted(ready_tasks, key=lambda t: t.task_index())
            op_data_tasks: List[DataOpTask] = []
            try:
                for task in ready_tasks:
                    if isinstance(task, DataOpTask):
                        try:
                            soft_upper_bound = TaskPullRequest(
                                bytes_to_read=remaining_output_budget.get(
                                    state, float("inf")
                                ),
                                blocks_to_read=float("inf"),
                            )
                            response = task.on_data_ready(
                                max_to_read=soft_upper_bound,
                                metadata_fetcher=metadata_fetcher,
                            )
                            num_bytes_read += response.bytes_read
                            if (
                                response.bytes_read > 0
                                and state.op in guard_released_ops
                            ):
                                # The guard's release produced real output, so
                                # start this op's interval from here.
                                guard_released_ops.discard(state.op)
                                output_backpressure_guard.notify_release_emitted(
                                    state.op
                                )
                            if state in remaining_output_budget:
                                # Clamp remaining output budget at 0
                                remaining_output_budget[state] = max(
                                    remaining_output_budget[state]
                                    - int(response.bytes_read),
                                    0,
                                )
                            op_data_tasks.append(task)
                        except (ObjectLostError, RayActorError) as e:
                            num_errored_blocks, _ = recover_or_count_lost_output(
                                topology=topology,
                                lineage_tracker=lineage_tracker,
                                state=state,
                                task=task,
                                error=e,
                                max_errored_blocks=max_errored_blocks,
                                num_errored_blocks=num_errored_blocks,
                            )
                        except Exception as e:
                            num_errored_blocks = _handle_data_op_task_exception(
                                e,
                                state.op.name,
                                max_errored_blocks,
                                num_errored_blocks,
                            )
                    else:
                        assert isinstance(task, MetadataOpTask)
                        task.on_task_finished()
            finally:
                # Hand this op's just-deferred pairs to the fetcher, and register
                # any end-of-stream tasks for a postponed done-callback (a no-op
                # in inline mode, where the pairs already emitted above). In a
                # ``finally`` so a thrown error can't strand pairs already
                # deferred into the fetcher this iteration.
                metadata_fetcher.submit(state, op_data_tasks)

    # Emit whatever's ready, in per-op order, then fire any postponed done
    # callbacks — UNCONDITIONALLY, even when there are no active tasks this
    # iteration. Pairs deferred in earlier iterations (their tasks may already
    # be gone) can still have metadata land later; gating this on `active_tasks`
    # would strand them and stall output forever. Deferred metadata-fetch
    # failures go through the same `max_errored_blocks` accounting as inline
    # `on_data_ready` errors. (Inline mode returns nothing here.)
    num_errored_blocks = route_metadata_fetch_failures(
        topology=topology,
        lineage_tracker=lineage_tracker,
        metadata_fetcher=metadata_fetcher,
        max_errored_blocks=max_errored_blocks,
        num_errored_blocks=num_errored_blocks,
    )

    # Pull any operator outputs into the streaming op state.
    for op, op_state in topology.items():
        while op.has_next():
            op_state.add_output(op.get_next())

    return CompletedTasks(
        num_errored_blocks, idle=not waitables and num_bytes_read == 0
    )


def update_operator_states(topology: Topology) -> None:
    """Update operator states accordingly for newly completed tasks.
    Should be called after `process_completed_tasks()`."""

    for op, op_state in topology.items():
        # Call inputs_done() on ops where no more inputs are coming.
        if op_state.inputs_done_called:
            continue
        all_inputs_done = True
        for idx, dep in enumerate(op.input_dependencies):
            if dep.has_completed() and not topology[dep].output_queue:
                if not op_state.input_done_called[idx]:
                    op.input_done(idx)
                    op_state.input_done_called[idx] = True
            else:
                all_inputs_done = False

        if all_inputs_done:
            op.all_inputs_done()
            op_state.inputs_done_called = True

    # Traverse the topology in reverse topological order.
    # For each op, if all of its downstream operators have completed,
    # call mark_execution_finished() to also complete this op.
    for op, op_state in reversed(list(topology.items())):
        dependents_completed = len(op.output_dependencies) > 0 and all(
            dep.has_completed() for dep in op.output_dependencies
        )
        # For terminal operators (no output dependencies, e.g. OutputSplitter),
        # mark execution finished once the operator has fully completed so that
        # internal queues are properly cleared via clear_internal_input_queue()
        # and clear_internal_output_queue().
        terminal_completed = len(op.output_dependencies) == 0 and op.has_completed()
        if dependents_completed or terminal_completed:
            op.mark_execution_finished()

        # Drain external input queue if current operator is execution finished.
        # This is needed when the limit is reached, and `mark_execution_finished`
        # is called manually.
        if op.has_execution_finished():
            for input_queue in op_state.input_queues:
                # Drain input queue
                input_queue.clear()


def get_eligible_operators(
    topology: Topology,
    backpressure_policies: List[BackpressurePolicy],
    *,
    ensure_liveness: bool,
) -> List[PhysicalOperator]:
    """This method returns all operators that are eligible for execution in the current state
    of the pipeline.

    Operator is considered eligible for execution iff:

        1. It's NOT completed
        2. It has at least 1 input block (in the input queue)
        3. It can accept new inputs
        4. It's not currently throttled (for task-submission)

    """

    dispatchable_ops: List[PhysicalOperator] = []
    # Filter to ops that are eligible for execution, ie ones that are
    #   - Dispatchable
    #   - Not throttled
    eligible_ops: List[PhysicalOperator] = []

    for op, state in topology.items():
        # Operator is considered being in task-submission back-pressure if any
        # back-pressure policy is violated. Track the first triggered policy.
        triggered_policy = None
        for p in backpressure_policies:
            if not p.can_add_input(op):
                triggered_policy = p.name
                break
        in_backpressure = triggered_policy is not None

        op_runnable = False

        # Check whether operator could start executing immediately:
        #   - It's not completed
        #   - It can accept at least one input
        #   - Its input queue has a valid bundle
        if (
            not op.has_completed()
            and op.can_add_input()
            and state.has_pending_input_bundles()
        ):
            if not in_backpressure:
                op_runnable = True
                eligible_ops.append(op)
            else:
                dispatchable_ops.append(op)

        # Update scheduling status
        state._scheduling_status = OpSchedulingStatus(
            runnable=op_runnable,
            under_resource_limits=not in_backpressure,
        )

        # Signal whether op in backpressure for stats collections
        op.notify_in_task_submission_backpressure(in_backpressure, triggered_policy)

    # To ensure liveness, allow at least 1 operator to schedule tasks regardless of
    # limits in case when topology is entirely idle (no active tasks running)
    if (
        not eligible_ops
        and ensure_liveness
        and all(op.num_active_tasks() == 0 for op in topology)
    ):
        return dispatchable_ops

    return eligible_ops


def select_operator_to_run(
    topology: Topology,
    resource_manager: ResourceManager,
    backpressure_policies: List[BackpressurePolicy],
    ensure_liveness: bool,
    ranker: "Ranker",
) -> Optional[PhysicalOperator]:
    """Select next operator to launch new tasks.

    The objective of this method is to maximize the throughput of the overall
    pipeline, subject to defined memory, parallelism and other constraints.

    To achieve that this method implements following protocol:

        1. Collects all _eligible_ to run operators (check `_get_eligible_ops`
           for more details)
        2. Applies stack-ranking algorithm to select the best operator (check
           `_create_eligible_ops_ranker` for more details)

    """
    eligible_ops = get_eligible_operators(
        topology,
        backpressure_policies,
        ensure_liveness=ensure_liveness,
    )

    if not eligible_ops:
        return None

    ranks = ranker.rank_operators(eligible_ops, topology, resource_manager)

    assert len(eligible_ops) == len(ranks), (eligible_ops, ranks)

    next_op, _ = min(zip(eligible_ops, ranks), key=lambda t: t[1])

    return next_op


def _actor_info_summary_str(info: ActorPoolInfo) -> str:
    total = info.running + info.pending + info.restarting + info.draining
    base = f"Actors: {total}"

    if total == info.running:
        return base
    else:
        return f"{base} ({info})"


def _format_schema_mismatch_section(
    title: str, entries: List[str], truncate_num_mismatched_fields_to: int
) -> str:
    """Generate a titled section of the schema mismatch warning.

    Args:
        title: Section title describing the mismatched fields.
        entries: Field detail strings (name + type).
        truncate_num_mismatched_fields_to: Max entries shown before truncation.

    Returns:
        A formatted message for the warning section, or "" if entries is empty.
    """
    if not entries:
        return ""

    shown = entries[:truncate_num_mismatched_fields_to]
    remainder = len(entries) - truncate_num_mismatched_fields_to

    body = "\n".join(f"    {line}" for line in shown)
    suffix = f"\n    ... and {remainder} more" if remainder > 0 else ""

    return f"{title} ({len(entries)} total):\n{body}{suffix}\n"


def _build_schemas_mismatch_warning(
    old_schema: "Schema", new_schema: Optional["Schema"], truncation_length: int = 20
) -> str:
    from ray.data.block import _is_empty_schema

    if _is_empty_schema(new_schema):
        old_fields_info = [
            f"{name}: {str(t)}" for name, t in zip(old_schema.names, old_schema.types)
        ]
        is_empty_message = _format_schema_mismatch_section(
            "Operator produced a RefBundle with an empty/unknown schema.",
            old_fields_info,
            truncate_num_mismatched_fields_to=truncation_length,
        )
        return is_empty_message + "This may lead to unexpected behavior."

    # We assume old_schema and new_schema have the same underlying type
    # and can only either be PyArrow schemas or PandasBlockSchema
    old_fields = {name: str(t) for name, t in zip(old_schema.names, old_schema.types)}
    new_fields = {name: str(t) for name, t in zip(new_schema.names, new_schema.types)}

    new_exclusive_fields = [name for name in new_fields if name not in old_fields]
    old_exclusive_fields = [name for name in old_fields if name not in new_fields]
    changed_fields = [
        name
        for name in new_fields
        if name in old_fields and new_fields[name] != old_fields[name]
    ]

    new_excl_fields_info = [
        f"{field}: {new_fields[field]}" for field in new_exclusive_fields
    ]
    old_excl_fields_info = [
        f"{field}: {old_fields[field]}" for field in old_exclusive_fields
    ]
    changed_fields_info = [
        f"{field}: {old_fields[field]} => {new_fields[field]}"
        for field in changed_fields
    ]

    new_excl_fields_message = _format_schema_mismatch_section(
        "Fields exclusive to the incoming schema",
        new_excl_fields_info,
        truncate_num_mismatched_fields_to=truncation_length,
    )
    old_excl_fields_message = _format_schema_mismatch_section(
        "Fields exclusive to the old schema",
        old_excl_fields_info,
        truncate_num_mismatched_fields_to=truncation_length,
    )
    changed_fields_message = _format_schema_mismatch_section(
        "Fields that have different types across the old and the incoming schemas",
        changed_fields_info,
        truncate_num_mismatched_fields_to=truncation_length,
    )

    disordered_message = ""
    if not new_exclusive_fields and not old_exclusive_fields and not changed_fields:
        assert old_fields == new_fields
        disordered_message = "Some fields are ordered differently across the old and the incoming schemas.\n"

    return (
        "Operator produced a RefBundle with a different schema "
        "than the previous one.\n"
        + new_excl_fields_message
        + old_excl_fields_message
        + changed_fields_message
        + disordered_message
        + "This may lead to unexpected behavior."
    )


def dedupe_schemas_with_validation(
    old_schema: Optional["Schema"],
    bundle: "RefBundle",
    enforce_schemas: bool = False,
) -> Tuple["RefBundle", bool]:
    """Unify/Dedupe two schemas

    Args:
        old_schema: The old schema to unify. This can be `None`, in which case
            the new schema will be used as the old schema.
        bundle: The new `RefBundle` to unify with the old schema.
        enforce_schemas: If `True`, allow the schemas to diverge and return unified schema.
            If `False`, but keep the old schema.

    Returns:
        A ref bundle with the unified schema of the two input schemas.
    """

    # Note, often times the refbundles correspond to only one schema. We can reduce the
    # memory footprint of multiple schemas by keeping only one copy.
    diverged = False

    from ray.data.block import _is_empty_schema

    if _is_empty_schema(old_schema):
        return bundle, diverged

    # This check is fast assuming pyarrow schemas
    if old_schema == bundle.schema:
        return bundle, diverged

    diverged = True
    if enforce_schemas:
        old_schema = unify_schemas_with_validation([old_schema, bundle.schema])

    return (
        RefBundle(
            bundle.blocks,
            schema=old_schema,
            owns_blocks=bundle.owns_blocks,
            output_split_idx=bundle.output_split_idx,
            reconstruction_stamp=bundle.reconstruction_stamp,
            _cached_object_meta=bundle._cached_object_meta,
            _cached_preferred_locations=bundle._cached_preferred_locations,
        ),
        diverged,
    )


def format_op_state_summary(
    op_state: OpState,
    resource_manager: ResourceManager,
    verbose: bool = False,
    extra_summary: str = "",
) -> str:
    """Get a formatted summary of the OpState for progress reporting."""
    # Active tasks
    active = op_state.op.num_active_tasks()
    desc = f"Tasks: {active}"
    backpressure = op_state.op.backpressure_progress_str()
    if backpressure:
        desc += f" {backpressure}"

    # Actors info
    desc += f"; {_actor_info_summary_str(op_state.op.get_actor_info())}"

    # Queued blocks
    desc += f"; Queued blocks: {op_state.total_enqueued_input_blocks()} ({memory_string(op_state.total_enqueued_input_blocks_bytes())})"
    desc += f"; Resources: {resource_manager.get_op_usage_str(op_state.op, verbose=verbose)}"

    # Any additional operator specific information.
    suffix = op_state.op.progress_str()
    if suffix:
        desc += f"; {suffix}"
    if extra_summary:
        desc += f"; Obj store: {extra_summary}"

    # Lineage reconstruction status; empty unless reconstruction is enabled.
    reconstruction = op_state.op.lineage_reconstruction_progress_str()
    if reconstruction:
        desc += f"; {reconstruction}"

    return desc
