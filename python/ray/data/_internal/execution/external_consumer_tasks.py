"""Track the lineage of external consumer tasks, which represent the tasks that
consume output blocks produced by the final operator.

An external consumer takes outputs from the executor and consumes them in tasks
that are submitted and monitored outside the executor's thread, such as the
push-based split delivering blocks to train workers. The consumer reports each
task's submission and outcome from its own threads. The executor applies those
reports to the lineage tracker once per scheduling step, on its own thread,
which is the only thread that touches the tracker.

Each external task is registered with the lineage tracker as a child of the
tasks that produced its blocks. If its input was lost, it is the target of a
reconstruction plan like a task inside the executor that hit a lost object. Only the blocks
it consumed are re-produced.
"""

import enum
import itertools
import threading
from typing import (
    TYPE_CHECKING,
    Dict,
    FrozenSet,
    List,
    NamedTuple,
    Optional,
    Set,
)

from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.execution.interfaces.ref_bundle import ReconstructionStamp
from ray.data._internal.execution.lineage_tracker import (
    LineageTaskId,
    ReconstructionPlanId,
)
from ray.exceptions import ObjectLostError
from ray.types import ObjectRef

if TYPE_CHECKING:
    from ray.data._internal.execution.lineage_tracker import LineageTracker

# Identifies one external task. Returned by ``ExternalConsumerTasks.report_submission`` and
# passed back to report the task's outcome.
ExternalTaskHandle = int


class ExternalTaskLostInput(NamedTuple):
    """An external task whose input was lost, to be reconstructed by the
    executor."""

    lineage_task_id: LineageTaskId
    # The plans the task served, or empty for a fresh task.
    reconstruction_plan_ids: FrozenSet[ReconstructionPlanId]
    error: ObjectLostError
    # The output split the task's input went to, if the executor's output is
    # split. The re-produced input goes back to it.
    output_split_idx: Optional[int] = None


class _RegisteredTask(NamedTuple):
    """An external task registered with the lineage tracker, whose outcome
    isn't applied yet."""

    lineage_task_id: LineageTaskId
    reconstruction_plan_ids: FrozenSet[ReconstructionPlanId]
    output_split_idx: Optional[int]


class _ExternalTaskEventType(enum.Enum):
    SUBMITTED = enum.auto()
    COMPLETED = enum.auto()
    INPUT_LOST = enum.auto()
    FAILED = enum.auto()


class _ExternalTaskEvent(NamedTuple):
    """One submission or outcome of an external task, as a consumer thread
    reported it."""

    type: _ExternalTaskEventType
    handle: ExternalTaskHandle
    # Set for SUBMITTED.
    block_ref: Optional[ObjectRef] = None
    stamp: Optional[ReconstructionStamp] = None
    output_split_idx: Optional[int] = None
    # Set for INPUT_LOST.
    error: Optional[ObjectLostError] = None


class ExternalConsumerTasks:
    """Records the external tasks that consumer threads report, and applies them
    to the lineage tracker on the executor thread.

    Consumer threads append events to one list. The executor drains it once per
    step and applies the events in the order they were reported. Every method is
    thread-safe except ``has_unresolved`` and ``update_lineage``, which only the
    executor thread calls.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._next_handle = itertools.count()
        # Blocks the executor handed out that no external task was submitted
        # for yet, mapped to the output split that took them.
        self._outputs_awaiting_submission: Dict[ObjectRef, Optional[int]] = {}
        # Events the executor hasn't applied yet, in the order they were
        # reported. A task's submission is always reported before its outcome.
        self._events: List[_ExternalTaskEvent] = []
        # Output splits whose consumer stopped early.
        self._finished_splits: Set[int] = set()

        # Executor thread only. Each registered task whose outcome isn't
        # applied yet.
        self._registered_tasks: Dict[ExternalTaskHandle, _RegisteredTask] = {}

    def track_output_awaiting_submission(
        self, bundle: RefBundle, output_split_idx: Optional[int] = None
    ) -> None:
        """Called by the executor when the external consumer task takes an output.

        Keeps the executor alive until the consumer submits an external task for
        each of the output's blocks, or until the consumer's split finishes.

        Args:
            bundle: The output the consumer took.
            output_split_idx: The split the consumer reads, if the executor
                splits its output.
        """
        # The push-based split submits one external task per block. A fresh
        # output can hold any number of blocks. A reconstructed output is the
        # input of one failed external task, so it holds exactly one block.
        # More blocks would make several tasks retry the same failed task.
        is_reconstruction = bundle.reconstruction_stamp is not None
        if is_reconstruction:
            assert len(bundle.blocks) == 1, bundle
        with self._lock:
            # The consumer of a finished split never submits tasks for these
            # blocks, so don't wait on them.
            if output_split_idx in self._finished_splits:
                return
            for entry in bundle.blocks:
                self._outputs_awaiting_submission[entry.ref] = output_split_idx

    def report_submission(
        self,
        block_ref: ObjectRef,
        stamp: Optional[ReconstructionStamp],
        output_split_idx: Optional[int] = None,
    ) -> ExternalTaskHandle:
        """The consumer submitted an external task that consumes a block the
        executor handed out.

        Args:
            block_ref: The block the task consumes. It must have been handed out
                by the executor, and not consumed by another task yet.
            stamp: The ``reconstruction_stamp`` of the bundle the block came in.
                Set when the block is the re-produced input of a failed external
                task, which this task then retries.
            output_split_idx: The output split that took the block, if the
                executor's output is split.

        Returns:
            A handle to report the task's outcome with.
        """
        with self._lock:
            # Already dropped if its split finished while the task was being
            # submitted.
            self._outputs_awaiting_submission.pop(block_ref, None)
            handle = next(self._next_handle)
            self._events.append(
                _ExternalTaskEvent(
                    _ExternalTaskEventType.SUBMITTED,
                    handle,
                    block_ref=block_ref,
                    stamp=stamp,
                    output_split_idx=output_split_idx,
                )
            )
            return handle

    def report_completion(self, handle: ExternalTaskHandle) -> None:
        """The external task received its input."""
        self._enqueue_event(
            _ExternalTaskEvent(_ExternalTaskEventType.COMPLETED, handle)
        )

    def report_lost_input(
        self, handle: ExternalTaskHandle, error: ObjectLostError
    ) -> None:
        """The external task's input was lost before it was received. The
        executor re-produces it and hands it out again to the same split.

        Only for a lost input. Report any other failure with
        ``report_other_failure``, since reconstruction can't help it.
        """
        self._enqueue_event(
            _ExternalTaskEvent(_ExternalTaskEventType.INPUT_LOST, handle, error=error)
        )

    def report_other_failure(self, handle: ExternalTaskHandle) -> None:
        """The external task failed for a reason other than a lost input, e.g.
        its consumer died. The input isn't re-produced."""
        self._enqueue_event(_ExternalTaskEvent(_ExternalTaskEventType.FAILED, handle))

    def _enqueue_event(self, event: _ExternalTaskEvent) -> None:
        with self._lock:
            self._events.append(event)

    def finish_split(self, output_split_idx: int) -> None:
        """The consumer of ``output_split_idx`` stopped. Its queued outputs no
        longer keep the executor running.

        A re-produced block that the output splitter routes to a finished split
        is dropped. That's acceptable, since a split that stops early already
        makes the epoch partial.
        """
        with self._lock:
            self._finished_splits.add(output_split_idx)
            # Its consumer stopped, so the outputs it took but never submitted a
            # task for won't be consumed.
            self._outputs_awaiting_submission = {
                block_ref: split_idx
                for block_ref, split_idx in self._outputs_awaiting_submission.items()
                if split_idx != output_split_idx
            }

    def finished_splits(self) -> Set[int]:
        with self._lock:
            return set(self._finished_splits)

    def has_unresolved(self) -> bool:
        """Whether any taken output or submitted task isn't resolved yet,
        including events the executor hasn't applied. Executor thread only."""
        with self._lock:
            if self._outputs_awaiting_submission or self._events:
                return True
        return bool(self._registered_tasks)

    def update_lineage(
        self, lineage_tracker: Optional["LineageTracker"]
    ) -> List[ExternalTaskLostInput]:
        """Apply the queued external task events to the lineage tracker.
        These events are reported by external consumer threads.
        Returns the tasks whose input was lost, for the caller
        to reconstruct or count against ``max_errored_blocks``. Executor thread
        only.

        Registers submitted tasks and completed ones with
        ``lineage_tracker``, which also garbage collects them accordingly. Completes
        failed ones as well, as these are unreconstructable.

        Args:
            lineage_tracker: The executor's lineage tracker, or None if lineage
                reconstruction is disabled.

        Returns:
            The tasks whose input was lost.
        """
        with self._lock:
            events, self._events = self._events, []

        lost_inputs = []
        for event in events:
            lost_input = self._update_lineage_for_event(event, lineage_tracker)
            if lost_input is not None:
                lost_inputs.append(lost_input)
        return lost_inputs

    def _update_lineage_for_event(
        self, event: _ExternalTaskEvent, lineage_tracker: Optional["LineageTracker"]
    ) -> Optional[ExternalTaskLostInput]:
        """Apply one event to ``_registered_tasks`` and to ``lineage_tracker``, if
        there is one. Executor thread only.

        A submitted task is registered in the tracker as a child of the task that
        produced its block. A completed one is registered as complete in the tracker, and
        can be garbage collected. A failed one is completed the same way, since
        reconstruction can't help it.

        Args:
            event: The event to apply.
            lineage_tracker: The executor's lineage tracker, or None if lineage
                reconstruction is disabled.

        Returns:
            The lost input, if the event reports one.
        """
        if event.type is _ExternalTaskEventType.SUBMITTED:
            assert event.handle not in self._registered_tasks, event
            if event.stamp is not None:
                lineage_task_id = event.stamp.lineage_task_id
                plan_ids = event.stamp.reconstruction_plan_ids
            else:
                lineage_task_id, plan_ids = f"consumer:{event.handle}", frozenset()
            self._registered_tasks[event.handle] = _RegisteredTask(
                lineage_task_id, plan_ids, event.output_split_idx
            )
            if lineage_tracker is not None:
                dependencies = lineage_tracker.resolve_dependencies(
                    [event.block_ref.hex()]  # pyrefly: ignore[missing-attribute]
                )
                for plan_id in sorted(plan_ids) or [None]:
                    lineage_tracker.register_task_submission(
                        lineage_task_id, dependencies, plan_id
                    )
            return None

        # The task was registered by an earlier event, and this is its only
        # outcome.
        assert event.handle in self._registered_tasks, event
        lineage_task_id, plan_ids, output_split_idx = self._registered_tasks.pop(
            event.handle
        )
        if event.type in (
            _ExternalTaskEventType.COMPLETED,
            _ExternalTaskEventType.FAILED,
        ):
            if lineage_tracker is not None:
                # The task produces nothing, so completing it garbage collects
                # it and whatever lineage only it still needed. A failed task is
                # completed too. Reconstruction can't help it, so nothing will
                # need its input again.
                for plan_id in sorted(plan_ids) or [None]:
                    lineage_tracker.register_task_complete(
                        lineage_task_id, num_outputs=0, reconstruction_plan_id=plan_id
                    )
        elif event.type is _ExternalTaskEventType.INPUT_LOST:
            assert event.error is not None, event
            return ExternalTaskLostInput(
                lineage_task_id, plan_ids, event.error, output_split_idx
            )
        return None
