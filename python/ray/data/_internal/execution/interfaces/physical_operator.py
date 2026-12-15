import abc
import logging
import pickle
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum, auto
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    FrozenSet,
    Iterator,
    List,
    Optional,
    Tuple,
    Union,
)

import ray
from .ref_bundle import BlockEntry, RefBundle
from ray._raylet import ObjectRefGenerator
from ray.data._internal.actor_autoscaler.autoscaling_actor_pool import (
    ActorPoolInfo,
    AutoscalingActorPool,
)
from ray.data._internal.execution.block_ref_counter import BlockRefCounter
from ray.data._internal.execution.interfaces.execution_options import (
    ExecutionOptions,
    ExecutionResources,
)
from ray.data._internal.execution.interfaces.op_runtime_metrics import OpRuntimeMetrics
from ray.data._internal.execution.interfaces.resource_request import (
    execution_resource_dict,
)
from ray.data._internal.logical.interfaces import LogicalOperator, Operator
from ray.data._internal.logical.interfaces.partitioning import HashPartitioning
from ray.data._internal.output_buffer import OutputBlockSizeOption
from ray.data._internal.stats import StatsDict, Timer
from ray.data.block import (
    Block,
    BlockMetadata,
    BlockMetadataWithSchema,
    TaskExecWorkerStats,
)
from ray.data.context import DataContext
from ray.exceptions import (
    ActorUnavailableError,
    ObjectLostError,
    OutOfMemoryError,
    RayActorError,
    RayTaskError,
)

if TYPE_CHECKING:
    from ray.data._internal.execution.lineage_tracker import LineageTracker
    from ray.data._internal.execution.metadata_fetcher import MetadataFetcher
    from ray.data._internal.execution.resource_bank import ResourceBankBase
    from ray.data.block import BlockMetadataWithSchema

logger = logging.getLogger(__name__)

# Timeout for waiting for metadata object to become available (in seconds)
METADATA_WAIT_TIMEOUT_S = 0.1

# Timeout (s) for a blocking metadata/end-of-stream ``ray.get``. The timeout
# includes shipping the object to this node, so a 0 timeout could cancel an
# in-flight download; a small non-zero value avoids that.
METADATA_GET_TIMEOUT_S = 1.0

# TODO(hchen): Ray Core should have a common interface for these two types.
Waitable = Union[ray.ObjectRef, ObjectRefGenerator]


@dataclass(kw_only=True, slots=True, eq=False)
class TaskPullRequest:
    """A budget for pulling task outputs, in bytes and blocks.

    Used by pull-based dispatch: an operator quotes how much output it can
    absorb per actor (``ExperimentalActorPoolMapOperator.task_pull_request``),
    and the streaming executor caps each generator read to that budget.
    """

    bytes_to_read: float
    blocks_to_read: float

    def max(self, other: "TaskPullRequest"):
        return TaskPullRequest(
            bytes_to_read=max(self.bytes_to_read, other.bytes_to_read),
            blocks_to_read=max(self.blocks_to_read, other.blocks_to_read),
        )

    def all_fields_gt(self, other: "TaskPullRequest") -> bool:
        return (
            self.bytes_to_read > other.bytes_to_read
            and self.blocks_to_read > other.blocks_to_read
        )

    @classmethod
    def zero(cls) -> "TaskPullRequest":
        return cls(bytes_to_read=0, blocks_to_read=0)

    @classmethod
    def inf(cls) -> "TaskPullRequest":
        return cls(bytes_to_read=float("inf"), blocks_to_read=float("inf"))


@dataclass
class TaskPullResponse:
    """What one ``on_data_ready`` pull actually consumed of its
    ``TaskPullRequest`` budget, in bytes and blocks."""

    bytes_read: float = 0
    blocks_read: float = 0

    def all_fields_lt(self, other: "TaskPullRequest"):
        a = self.bytes_read < other.bytes_to_read
        b = self.blocks_read < other.blocks_to_read
        return a and b


class OpTask(ABC):
    """Abstract class that represents a task that is created by an PhysicalOperator.

    The task can be either a regular task or an actor task.
    """

    def __init__(
        self,
        task_index: int,
        task_resource_bundle: Optional[ExecutionResources] = None,
        task_resource_request: Optional[Dict[str, float]] = None,
    ):
        self._task_index: int = task_index
        self._task_resource_bundle: Optional[ExecutionResources] = task_resource_bundle
        self._task_resource_request: Optional[Dict[str, float]] = task_resource_request

    def task_index(self) -> int:
        """Return the index of the task."""
        return self._task_index

    def get_requested_resource_bundle(self) -> Optional[ExecutionResources]:
        return self._task_resource_bundle

    def get_requested_resource_request(self) -> Optional[Dict[str, float]]:
        return self._task_resource_request

    @abstractmethod
    def get_waitable(self) -> Waitable:
        """Return the ObjectRef or ObjectRefGenerator to wait on."""
        ...

    def _cancel(self, force: bool):
        waitable = self.get_waitable()

        try:
            ray.cancel(waitable, recursive=True, force=force)
        except ValueError:
            # Actor tasks can't be force cancelled.
            # If the task is an actor task, fallback to force=False.
            ray.cancel(waitable, recursive=True, force=False)

    def get_task_id(self) -> ray.TaskID:
        object_ref = self.get_waitable()

        # Get generator's `ObjectRef`
        if isinstance(object_ref, ObjectRefGenerator):
            object_ref = object_ref._generator_ref
        return object_ref.task_id()


@dataclass(frozen=True)
class TaskExecDriverStats:
    """Task's execution stats reported from the driver"""

    task_output_backpressure_s: float


# Called as (exception, worker_stats, driver_stats, aborted). ``aborted`` is True
# only for a task torn down because lineage reconstruction is rebuilding its lost
# output; ``exception`` is then the lost-object error (see
# ``DataOpTask.mark_aborted``).
TaskDoneCallbackType = Callable[
    [
        Optional[Exception],
        Optional[TaskExecWorkerStats],
        Optional[TaskExecDriverStats],
        bool,
    ],
    None,
]


@dataclass(slots=True)
class DeferredEmit:
    """A pulled (block_ref, meta_ref) pair whose ``RefBundle`` emit is
    deferred until its metadata has been fetched.

    Populated by :meth:`DataOpTask.on_data_ready`; consumed by the
    ``ThreadedMetadataFetcher``, which fetches ``meta_ref`` on a background
    thread and emits the pair (in per-op append order) once the bytes are
    available. The fetched bytes are carried by the fetcher, not on this object.

    The budget size used inside ``on_data_ready`` comes from the block's
    local ``object_size`` (a local-only lookup, no RPC; pairs whose size
    isn't known yet are not consumed).
    """

    task: "DataOpTask"
    block_ref: "ray.ObjectRef[Block]"
    meta_ref: "ray.ObjectRef[BlockMetadata]"


class TaskGeneratorState(Enum):
    """Lifecycle of a ``DataOpTask``'s streaming generator, as seen by the
    data driver. Advances strictly ACTIVE -> DRAINED -> FINISHED."""

    ACTIVE = auto()
    DRAINED = auto()
    FINISHED = auto()


def is_data_lineage_recoverable_error(error: BaseException) -> bool:
    """Whether Ray Data lineage reconstruction can recover from ``error``.

    Recoverable, wrapped in ``RayTaskError`` or not:

    - ``ObjectLostError``: an object the task read or produced is lost.
    - Any actor death (see ``is_actor_death``) other than an OOM kill: the actor
      that ran the task, or the producer of one of its inputs.

    Not recoverable:

    - An ``OutOfMemoryError``, plain or wrapped. The actor-only backend
      resubmits a task whose own worker was OOM-killed (see
      ``is_task_resubmittable_error``); any other OOM counts against
      ``max_errored_blocks``.

    - A plain ``ActorUnavailableError``: the task's actor is only temporarily
      unreachable. With ``max_task_retries=-1`` (the actor-only default) core
      retries the task, and fails it with ``ActorDiedError`` once the actor is
      declared dead, so a real death still lands here. A wrapped one is an
      input producer's death (see ``is_actor_death``).
    - Anything else, such as a ``RayTaskError`` wrapping a user exception.
    """
    return isinstance(error, ObjectLostError) or (
        is_actor_death(error) and not isinstance(error, OutOfMemoryError)
    )


def is_task_resubmittable_error(error: BaseException) -> bool:
    """Whether a task that failed with ``error`` can be resubmitted on its own
    input.

    True only when the task's own worker was OOM-killed: the memory monitor
    fails the task with a plain ``OutOfMemoryError``, and its input is intact.
    An ``OutOfMemoryError`` wrapped in ``RayTaskError`` came through an input
    whose producer was OOM-killed, so the input itself is lost. It counts against
    ``max_errored_blocks``, like any error that isn't resubmittable or lineage
    recoverable (see ``is_data_lineage_recoverable_error``).

    Args:
        error: The error the task failed with.

    Returns:
        Whether the task can be resubmitted on its own input.
    """
    return isinstance(error, OutOfMemoryError) and not isinstance(error, RayTaskError)


def is_actor_death(error: BaseException, actor_id: Optional[str] = None) -> bool:
    """Whether ``error`` is the death of an actor or worker: any one, or with
    ``actor_id``, that actor.

    An actor or worker death is a ``RayActorError`` (e.g. ``ActorDiedError``)
    or an ``OutOfMemoryError`` (the memory monitor fails an OOM-killed actor's
    tasks with it rather than ``ActorDiedError``), raised plainly or wrapped in
    ``RayTaskError``. Ray core wraps an error from inside a task with
    ``RayTaskError.as_instanceof_cause``, whose result subclasses both, so
    ``RayTaskError(ActorDiedError)`` is also an ``ActorDiedError``: an input of
    the task holds the error because the input's producer died.

    An input holds that error only when it is lost: a dead actor's outputs stay
    readable while its node is up. When its node dies too, Ray core can't re-run
    the producer on the dead actor and stores the ``ActorDiedError`` that names
    the producer in the lost outputs (the ``ObjectLostError`` family comes only
    from producers core gave up re-running, such as a normal task out of
    retries).

    With ``actor_id``, the death of the actor the task ran on, decided in order:

    1. An error naming its actor: True iff that is ``actor_id``. A wrapped one
       names an input's producer.
    2. An error naming no actor (``OutOfMemoryError``, or a ``RayActorError``
       without a death context): True iff raised plainly. Ray core raises the
       death of the task's own actor plainly and wraps one that came through
       an input.

    The caller then releases the dead actor. When an input's producer died
    instead, the task's actor is healthy and must not be released.

    False for a plain ``ActorUnavailableError``: the task's actor is only
    unreachable, and with ``max_task_retries=-1`` core fails the task with
    ``ActorDiedError`` once the actor is declared dead. A wrapped one counts as
    a death: when an actor with ``max_task_retries`` other than -1 loses its
    node mid-stream, core fails the stream before the actor is declared dead
    and stores ``ActorUnavailableError`` naming it in the outputs it reported.
    They hold it permanently, so the consumer's input is lost just as if the
    producer had died, whether or not the actor restarts.

    Args:
        error: The error the task failed with.
        actor_id: The hex ID of the actor the task ran on, to ask whether that
            actor died, or None to ask whether any actor did.

    Returns:
        Whether an actor died, or with ``actor_id``, whether that actor did.
    """
    if isinstance(error, ActorUnavailableError) and not isinstance(error, RayTaskError):
        return False
    if not isinstance(error, (RayActorError, OutOfMemoryError)):
        return False
    if actor_id is None:
        return True
    died_actor_id = error.actor_id if isinstance(error, RayActorError) else None
    if died_actor_id is not None:
        return died_actor_id == actor_id
    return not isinstance(error, RayTaskError)


class DataOpTask(OpTask):
    """Represents an OpTask that handles Block data."""

    def __init__(
        self,
        task_index: int,
        streaming_gen: ObjectRefGenerator,
        block_ref_counter: BlockRefCounter,
        producer_id: str,
        output_ready_callback: Callable[[RefBundle], None] = lambda bundle: None,
        task_done_callback: TaskDoneCallbackType = lambda exc, worker_stats, driver_stats, aborted: None,
        block_ready_callback: Callable[
            [ray.ObjectRef[Block]], None
        ] = lambda block_ref: None,
        metadata_ready_callback: Callable[
            [ray.ObjectRef[BlockMetadata]], None
        ] = lambda metadata_ref: None,
        object_size_ready_callback: Callable[
            [ray.ObjectRef[Block], int], None
        ] = lambda block_ref, object_size: None,
        task_resource_bundle: Optional[ExecutionResources] = None,
        task_resource_request: Optional[Dict[str, float]] = None,
        operator_name: str = "Unknown",
        lineage_task_id: Optional[str] = None,
        reconstruction_plan_ids: FrozenSet[str] = frozenset(),
        cancel_callback: Optional[Callable[[], None]] = None,
    ):
        """Create a DataOpTask
        Args:
            task_index: Index of the task. Used for callbacks.
            streaming_gen: The streaming generator of this task. It should yield blocks.
            block_ref_counter: The centralized block reference counter. on_block_produced
                is called for each block yielded by this task.
            producer_id: The id of the operator that produces the blocks from this task.
            output_ready_callback: The callback to call when a new RefBundle is output
                from the generator.
            task_done_callback: The callback to call when the task is done.
            block_ready_callback: A callback that's invoked when a new block reference
                is ready. This is exposed as a seam for testing.
            metadata_ready_callback: A callback that's invoked when a new block metadata
                reference is ready. This is exposed as a seam for testing.
            object_size_ready_callback: A callback invoked with
                ``(block_ref, object_size)`` once a pulled pair's output-budget
                size is resolved (before the pair is emitted/deferred). Exposed
                as a seam for testing the metadata-fetch branches.
            task_resource_bundle: The execution resources of this task.
            task_resource_request: The exact scheduling resource request for this task.
            operator_name: The name of the physical operator that created this task.
                Used for logging the operator name in warnings/errors.
            lineage_task_id: Logical Ray Data ID of this task, stable across lineage
                reconstruction attempts.
            reconstruction_plan_ids: The reconstruction plans this attempt serves; empty
                for a fresh attempt. Carried here because the output and completion
                callbacks need them after submission.
            cancel_callback: Stops the Ray task when it is aborted. Defaults to
                cancelling ``streaming_gen``. This is exposed as a seam for testing.
        """
        super().__init__(task_index, task_resource_bundle, task_resource_request)
        # TODO(hchen): Right now, the streaming generator is required to yield a Block
        # and a BlockMetadata each time. We should unify task submission with an unified
        # interface. So each individual operator don't need to take care of the
        # BlockMetadata.
        self._streaming_gen = streaming_gen
        self._output_ready_callback = output_ready_callback
        self._task_done_callback = task_done_callback
        self._block_ready_callback = block_ready_callback
        self._metadata_ready_callback = metadata_ready_callback
        self._object_size_ready_callback = object_size_ready_callback
        self._operator_name = operator_name
        self._block_ref_counter: BlockRefCounter = block_ref_counter
        self._producer_id: str = producer_id
        self._lineage_task_id = lineage_task_id
        self._reconstruction_plan_ids: FrozenSet[str] = reconstruction_plan_ids
        # Store only an injected callback. Defaulting to a lambda that
        # captures ``self`` would make every task a reference cycle, keeping
        # finished tasks (and the input block refs their callbacks capture)
        # alive until the cyclic GC runs.
        self._cancel_callback: Optional[Callable[[], None]] = cancel_callback
        # Whether this task's Ray task has been cancelled (e.g. by an
        # operator's shutdown), so ``mark_aborted`` doesn't cancel it again.
        self._cancelled = False

        # If the generator hasn't produced block metadata yet, or if the block metadata
        # object isn't available after we get a reference, we need store the pending
        # references and wait until Ray (re)constructs the block metadata. Either case
        # can happen if a node dies after producing a block.
        self._pending_block_ref: ray.ObjectRef[Block] = ray.ObjectRef.nil()
        self._pending_meta_ref: ray.ObjectRef[BlockMetadata] = ray.ObjectRef.nil()

        self._last_block_meta: Optional[BlockMetadata] = None

        # Generator lifecycle (see ``TaskGeneratorState``). The driver moves it
        # ACTIVE -> DRAINED (generator exhausted/failed, all pairs pulled) ->
        # FINISHED (all pairs' metadata emitted, ``task_done_callback`` fired).
        # Completion is postponed to FINISHED — rather than fired at DRAINED —
        # so a task's output is delivered before its completion is signalled.
        self._state: TaskGeneratorState = TaskGeneratorState.ACTIVE

        # If the task failed, the exception to pass to ``task_done_callback``
        # when it transitions to FINISHED (None for normal completion).
        self._task_error: Optional[Exception] = None

        # Count of this task's pulled pairs not yet emitted by the async
        # ``ThreadedMetadataFetcher``. The DRAINED -> FINISHED transition happens
        # only once this reaches 0 (all of the task's bundles emitted).
        self._pending_emit_count: int = 0

        self._start_output_backpressure_s: Optional[float] = None
        self._total_output_backpressure_s: float = 0

    def _cancel(self, force: bool) -> None:
        self._cancelled = True
        super()._cancel(force)

    def get_waitable(self) -> ObjectRefGenerator:
        return self._streaming_gen

    def on_data_ready(
        self,
        *,
        max_to_read: TaskPullRequest,
        metadata_fetcher: "MetadataFetcher",
    ) -> TaskPullResponse:
        """Pull ready ``(block_ref, meta_ref)`` pairs from the streaming
        generator and let ``metadata_fetcher`` turn each into an emitted
        ``RefBundle``.

        "Emitting" a pair means invoking this task's ``output_ready_callback``
        with a ``RefBundle`` wrapping the block ref and its resolved metadata —
        i.e. handing the block downstream into the operator's output queue. In
        the inline mode a pair is emitted synchronously inside this call; in the
        threaded mode emission is deferred and happens later, once the fetcher's
        background thread has the metadata (so a pair pulled here may not be
        emitted until a subsequent scheduling iteration).

        This method owns the shared pull loop; how a pair's metadata is fetched
        and emitted is delegated to ``metadata_fetcher``
        (:meth:`MetadataFetcher.in_data_ready_get_object_size`). The generator yields a block
        ref then its metadata ref. Each iteration pulls one pair and ends in one
        of these outcomes:
        - both refs available -> ``in_data_ready_get_object_size`` handles the pair (emit
          inline, or defer for background fetch), charge its size, continue;
        - block ref not yet yielded -> stop, retry next call;
        - metadata ref not yet yielded -> stop, retry next call;
        - metadata not available yet (``in_data_ready_get_object_size`` returns ``None``) ->
          stop, retry next call;
        - generator exhausted before a block -> end of stream (normal
          completion) -> ``DRAINED``;
        - generator raises after a block -> task failure -> ``DRAINED``,
          recording the error.

        On ``DRAINED``: in the inline mode the ``task_done_callback`` fires here
        (re-raising a task failure, as before); in the threaded mode completion
        is postponed until the task's deferred pairs have emitted.

        Args:
            max_to_read: Soft max bytes of blocks to read. Hard max on
                the number of blocks to read (since we can pull 1 block at a
                time). Will stop pulling from streaming generators when the
                first limit is reached.
            metadata_fetcher: Strategy that fetches/emits each pulled pair.

        Returns:
            The number of bytes and blocks accounted for (for the budget loop).
        """

        response = TaskPullResponse()

        self._track_task_output_backpressure(max_to_read)

        if self._state is not TaskGeneratorState.ACTIVE or self.has_pending_emits():
            # Already DRAINED, or earlier pairs still await their background
            # metadata fetch. Don't pull further output ahead of unfetched
            # metadata; retry once the pending pairs have emitted.
            return response

        while response.all_fields_lt(max_to_read):

            if self._pending_block_ref.is_nil():
                assert self._pending_meta_ref.is_nil(), (
                    "This method expects streaming generators to yield blocks then "
                    "metadata. So, if we have a reference to metadata but not the "
                    "block, it means there's an error in the implementation."
                )

                # Poll for the next block non-blockingly (timeout_s=0) while the
                # task is still producing. Once the stream is exhausted, the same
                # `_next_sync` call must `ray.get` the generator's return object
                # to surface StopIteration / task errors. A 0 timeout there
                # issues and then immediately cancels the pull of a
                # plasma-resident return object on every poll, so it would never
                # arrive and the task would never be observed as finished. In
                # that end-of-stream case only, use a bounded blocking timeout so
                # the return object can be pulled; on timeout (e.g. lost to a
                # dead node) we still fall through and retry on a later call.
                next_timeout_s = (
                    METADATA_GET_TIMEOUT_S
                    if self._streaming_gen._stream_exhausted()
                    else 0
                )
                try:
                    self._pending_block_ref = self._streaming_gen._next_sync(
                        timeout_s=next_timeout_s
                    )
                except StopIteration:
                    self._state = TaskGeneratorState.DRAINED
                    break

                if self._pending_block_ref.is_nil():
                    # The generator currently doesn't have new output.
                    # And it's not stopped yet.
                    break

                self._block_ready_callback(self._pending_block_ref)

            if self._pending_meta_ref.is_nil():
                try:
                    self._pending_meta_ref = self._streaming_gen._next_sync(
                        timeout_s=METADATA_WAIT_TIMEOUT_S
                    )
                except StopIteration:
                    # The generator should always yield 2 values (block and metadata)
                    # each time. If we get a StopIteration here, it means an error
                    # happened in the task.
                    # And in this case, the block_ref is the exception object.
                    # TODO(hchen): Ray Core should have a better interface for
                    # detecting and obtaining the exception.
                    try:
                        ray.get(self._pending_block_ref)
                        assert False, "Above ray.get should raise an exception."
                    except Exception as ex:
                        # Propagate a tracked task's loss so the executor can
                        # attempt lineage reconstruction, which needs the task
                        # still live to abort it deliberately. Any other error,
                        # including an untracked task's loss, drains the task so
                        # its outputs already in flight still land.
                        if (
                            self.is_lineage_tracked
                            and is_data_lineage_recoverable_error(ex)
                        ):
                            raise
                        self._task_error = ex
                        self._state = TaskGeneratorState.DRAINED
                        break

                if self._pending_meta_ref.is_nil():
                    # We have a reference to the block but the metadata isn't ready
                    # yet.
                    break

                self._metadata_ready_callback(self._pending_meta_ref)

            # Delegate metadata fetch + emit (inline) or defer (threaded). The
            # fetcher reads the pair off the task (``pending_block_ref`` /
            # ``pending_meta_ref``). A None result means the metadata isn't
            # available yet: leave the pair pending (refs stay set) and retry
            # next call.
            object_size = metadata_fetcher.in_data_ready_get_object_size(self)
            if object_size is None:
                break
            self._object_size_ready_callback(self._pending_block_ref, object_size)

            # Charge the budget at pull time (the block already exists in the
            # object store). Not refunded on a later drop: the budget is
            # recomputed each scheduling iteration, so there's no balance to
            # restore.
            response.bytes_read += object_size
            response.blocks_read += 1
            self._pending_block_ref = ray.ObjectRef.nil()
            self._pending_meta_ref = ray.ObjectRef.nil()

        # Once drained, let the fetcher decide how completion is signalled:
        # inline fires the done-callback now (re-raising a task failure);
        # threaded postpones it until the deferred pairs emit (a no-op here).
        if self.is_drained():
            metadata_fetcher.in_data_ready_done(self)

        return response

    def _track_task_output_backpressure(self, max_to_read: TaskPullRequest):
        has_unread_output = (
            not self._pending_block_ref.is_nil()
            or not self._pending_meta_ref.is_nil()
            or not self._streaming_gen._stream_exhausted()
        )

        if not max_to_read.all_fields_gt(TaskPullRequest.zero()) and has_unread_output:
            # A zero read budget counts as output backpressure only while the
            # task still has output to consume.
            if self._start_output_backpressure_s is None:
                self._start_output_backpressure_s = time.perf_counter()

        elif self._start_output_backpressure_s is not None:
            self._total_output_backpressure_s += (
                time.perf_counter() - self._start_output_backpressure_s
            )
            self._start_output_backpressure_s = None

    @property
    def lineage_task_id(self) -> Optional[str]:
        """Logical lineage id, stable across reconstruction attempts.

        None if untracked. Branch on ``is_lineage_tracked`` rather than on this.
        """
        return self._lineage_task_id

    @property
    def producer_id(self) -> str:
        """The id of the operator that produced this task."""
        return self._producer_id

    @property
    def is_lineage_tracked(self) -> bool:
        """Whether the operator that owns this task registered this task with the lineage tracker.

        Only then can a lost output be reconstructed from lineage. An operator
        mints a ``lineage_task_id`` exactly when it registers the task, so this is
        derived from the id rather than stored separately.
        """
        return self._lineage_task_id is not None

    @property
    def reconstruction_plan_ids(self) -> FrozenSet[str]:
        """The reconstruction plans this attempt serves; empty if fresh."""
        return self._reconstruction_plan_ids

    @property
    def has_finished(self) -> bool:
        return self._state is TaskGeneratorState.FINISHED

    @property
    def operator_name(self) -> str:
        return self._operator_name

    @property
    def task_error(self) -> Optional[Exception]:
        return self._task_error

    @property
    def pending_block_ref(self) -> "ray.ObjectRef[Block]":
        """The block ref of the pair currently being handled by the fetcher
        (nil when no pair is in flight)."""
        return self._pending_block_ref

    @property
    def pending_meta_ref(self) -> "ray.ObjectRef[BlockMetadata]":
        """The metadata ref of the pair currently being handled by the fetcher
        (nil when no pair is in flight)."""
        return self._pending_meta_ref

    def is_drained(self) -> bool:
        return self._state is TaskGeneratorState.DRAINED

    def has_pending_emits(self) -> bool:
        return self._pending_emit_count > 0

    def add_pending_metadata_ref(self) -> None:
        self._pending_emit_count += 1

    def mark_emitted(self) -> None:
        self._pending_emit_count -= 1

    def produce_block(
        self, block_ref: "ray.ObjectRef[Block]", meta_bytes: bytes
    ) -> int:
        """Deserialize ``meta_bytes``, emit the block's ``RefBundle``, and
        return ``meta.size_bytes`` (the inline mode's output-budget size).

        Never returns None: for ``in_data_ready_get_object_size`` callers, None
        is reserved for "pair not consumed, retry", and this method has already
        emitted the block. In practice ``RefBundle`` requires a known
        ``size_bytes`` (the emit raises otherwise), so the ``or 0`` is
        defensive."""
        meta_with_schema: BlockMetadataWithSchema = pickle.loads(meta_bytes)
        meta = meta_with_schema.metadata
        self._block_ref_counter.on_block_produced(
            block_ref, meta.size_bytes or 0, self._producer_id
        )
        self._output_ready_callback(
            RefBundle(
                [BlockEntry(block_ref, meta)],
                owns_blocks=True,
                schema=meta_with_schema.schema,
            ),
        )
        self._last_block_meta = meta
        return meta.size_bytes or 0

    def mark_done(self) -> None:
        """Transition DRAINED -> FINISHED and fire ``task_done_callback``.
        A failed task reports the error with no stats; a successful one
        reports the final block's stats."""
        if self._task_error is not None:
            self._task_done_callback(
                self._task_error,
                None,  # TaskExecStats
                None,  # TaskExecDriverStats
                False,  # aborted
            )
        else:
            self._task_done_callback(
                None,  # exception
                self._last_block_meta.task_exec_stats
                if self._last_block_meta is not None
                else None,
                TaskExecDriverStats(
                    task_output_backpressure_s=self._total_output_backpressure_s,
                ),
                False,  # aborted
            )
        self._state = TaskGeneratorState.FINISHED

    def mark_aborted(
        self,
        exception: Exception,
        aborted_for_reconstruction: bool = False,
        aborted_for_resubmission: bool = False,
    ) -> None:
        """Tear down a task whose output was lost, without reading its stream.

        ``exception`` is why the task is torn down. With
        ``aborted_for_reconstruction``, lineage reconstruction is re-running the
        task to rebuild its lost output, so the done-callback gets
        ``aborted=True`` and the operator doesn't count the task as finished or
        failed: the re-run task is counted instead. ``aborted_for_resubmission``
        does the same for a task resubmitted on its own input after its worker was
        OOM-killed, which needs no lineage tracking.

        Cancels the Ray task, which may still be running: Ray core retries a
        task whose node died, and nothing reads the retry's stream once it is
        aborted, so it would hold its resources on generator backpressure
        while the operator has already released them. A task already
        cancelled (e.g. by its operator's shutdown) isn't cancelled again.

        Transitions the task to FINISHED and runs the normal done-callback
        so the owning operator releases every resource the task reserved --
        running-task metrics, logical CPU/GPU/memory usage, actor-pool slot, and
        pending input refs -- and pops it from ``_data_tasks``. Callers must use
        this instead of dropping the task from ``_data_tasks`` directly, which
        would leave those separately-tracked reservations leaked for the rest of
        the run.
        """
        if self._state is TaskGeneratorState.FINISHED:
            # `task_done_callback` already fired (normal completion or an
            # earlier abort); firing it twice would double-release the task's
            # resource reservations.
            return
        # Only lineage reconstruction re-runs a task, so only a lineage-tracked
        # task can be aborted for it.
        assert not aborted_for_reconstruction or self.is_lineage_tracked
        if not self._cancelled:
            if self._cancel_callback is not None:
                self._cancel_callback()
            else:
                self._cancel(force=False)
        self._task_done_callback(
            exception,
            None,  # TaskExecStats
            None,  # TaskExecDriverStats
            aborted_for_reconstruction or aborted_for_resubmission,  # aborted
        )
        self._state = TaskGeneratorState.FINISHED


class MetadataOpTask(OpTask):
    """Represents an OpTask that only handles metadata, instead of Block data."""

    def __init__(
        self,
        task_index: int,
        object_ref: ray.ObjectRef,
        task_done_callback: Callable[[], None],
        task_resource_bundle: Optional[ExecutionResources] = None,
        task_resource_request: Optional[Dict[str, float]] = None,
    ):
        """Initialize a metadata-only OpTask.

        Args:
            task_index: Index identifying this task within its operator.
            object_ref: The ObjectRef of the task.
            task_done_callback: The callback to call when the task is done.
            task_resource_bundle: Optional resource bundle reserved for this task.
            task_resource_request: Optional exact scheduling resource request for
                this task, as a resource dict.
        """
        super().__init__(task_index, task_resource_bundle, task_resource_request)
        self._object_ref = object_ref
        self._task_done_callback = task_done_callback

    def get_waitable(self) -> ray.ObjectRef:
        return self._object_ref

    def on_task_finished(self):
        """Callback when the task is finished."""
        self._task_done_callback()


class PhysicalOperator(Operator):
    """Abstract class for physical operators.

    An operator transforms one or more input streams of RefBundles into a single
    output stream of RefBundles.

    Physical operators are stateful and non-serializable; they live on the driver side
    of the Dataset only.

    Here's a simple example of implementing a basic "Map" operator:

        class MapOperator(PhysicalOperator):
            def __init__(self):
                self.active_tasks = []

            def add_input(self, refs, _):
                self.active_tasks.append(map_task.remote(refs))

            def has_next(self):
                ready, _ = ray.wait(self.active_tasks, timeout=0)
                return len(ready) > 0

            def get_next(self):
                ready, remaining = ray.wait(self.active_tasks, num_returns=1)
                self.active_tasks = remaining
                return ready[0]

    Note that the above operator fully supports both bulk and streaming execution,
    since `add_input` and `get_next` can be called in any order. In bulk execution
    (now deprecated), all inputs would be added up-front, but in streaming
    execution (now the default execution mode) the calls could be interleaved.
    """

    _OPERATOR_ID_LABEL_KEY = "__data_operator_id"

    def __init__(
        self,
        name: str,
        input_dependencies: List["PhysicalOperator"],
        data_context: DataContext,
        target_max_block_size_override: Optional[int] = None,
        num_output_splits: int = 1,
    ):
        self._name = name
        self._input_dependencies = input_dependencies
        self._output_dependencies: List["PhysicalOperator"] = []

        for input in input_dependencies:
            assert isinstance(
                input, PhysicalOperator
            ), "Must inherit from PhysicalOperator"

            # Assert that number of output splits produced by this operator is not
            # exceeded by its input deps
            assert num_output_splits >= input.num_output_splits(), (
                f"Number of output splits of the upstream may not exceed that one of the downstream: "
                f"{num_output_splits} for {self}, {input.num_output_splits()} for {input}"
            )

        # Number of output splits this operator partitions its output by
        self._num_output_splits = num_output_splits

        self._wire_output_deps(input_dependencies)
        self._inputs_complete = not input_dependencies
        self._output_block_size_option_override = OutputBlockSizeOption.of(
            target_max_block_size=target_max_block_size_override
        )
        self._started = False
        self._shutdown = False
        self._lineage_tracker: Optional["LineageTracker"] = None
        self._resource_bank: Optional["ResourceBankBase"] = None
        self._in_task_submission_backpressure = False
        self._task_submission_backpressure_policy: Optional[str] = None
        self._in_task_output_backpressure = False
        self._task_output_backpressure_policy: Optional[str] = None
        self._estimated_num_output_bundles = None
        self._estimated_output_num_rows = None
        self._is_execution_marked_finished = False
        # The LogicalOperator(s) which were translated to create this PhysicalOperator.
        # Set via `PhysicalOperator.set_logical_operators()`.
        self._logical_operators: List[LogicalOperator] = []
        self._output_partitioning: Optional[HashPartitioning] = None
        self._data_context = data_context
        self._id = str(uuid.uuid4())
        # Initialize metrics after data_context is set
        self._metrics = OpRuntimeMetrics(self)

    def __reduce__(self):
        raise ValueError("Operator is not serializable.")

    @property
    def id(self) -> str:
        """Return a unique identifier for this operator."""
        return self._id

    @property
    def data_context(self) -> DataContext:
        return self._data_context

    # Override the following methods to correct type hints.

    @property
    def name(self) -> str:
        return self._name

    @property
    def input_dependencies(self) -> List["PhysicalOperator"]:
        return self._input_dependencies

    @property
    def dag_str(self) -> str:
        """String representation of the whole physical DAG."""
        if self.input_dependencies:
            out_str = ", ".join([x.dag_str for x in self.input_dependencies])
            out_str += " -> "
        else:
            out_str = ""
        out_str += f"{self.__class__.__name__}[{self._name}]"
        return out_str

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}[{self._name}]"

    def __str__(self) -> str:
        return repr(self)

    @property
    def output_dependencies(self) -> List["PhysicalOperator"]:
        return self._output_dependencies

    @property
    def output_partitioning(self) -> Optional[HashPartitioning]:
        """How this operator's output is hash-partitioned, or ``None`` if unknown.

        Lets EliminateAggregateShuffle skip a redundant group-by shuffle.
        """
        return self._output_partitioning

    def post_order_iter(self) -> Iterator["PhysicalOperator"]:
        return super().post_order_iter()  # type: ignore

    def _apply_transform(
        self, transform: Callable[["PhysicalOperator"], "PhysicalOperator"]
    ) -> "PhysicalOperator":
        # 1) Recursively transform input operators first.
        transformed_input_ops = []
        has_changes = False

        for input_op in self.input_dependencies:
            transformed_input_op = input_op._apply_transform(transform)
            transformed_input_ops.append(transformed_input_op)
            if transformed_input_op is not input_op:
                has_changes = True

        # 2) If any input changed, create a shallow copy of the current node,
        # rebind its inputs, and rewire reverse dependencies from old inputs
        # to transformed inputs.
        if has_changes:
            target = self._copy_for_transform()
            for input_op in self.input_dependencies:
                assert isinstance(input_op, PhysicalOperator), input_op
                input_op._output_dependencies = [
                    dep for dep in input_op._output_dependencies if dep is not self
                ]
            target._input_dependencies = transformed_input_ops
            target._wire_output_deps(transformed_input_ops)
        else:
            target = self

        # 3) Apply transform on the current node itself. If transform replaces
        # the current node, rewire reverse dependencies from old node inputs
        # to the returned replacement node inputs.
        # Returning the same node must not mutate inputs in-place.
        original_inputs = tuple(target.input_dependencies)
        transformed_target = transform(target)
        if transformed_target is not target:
            for input_op in original_inputs:
                assert isinstance(input_op, PhysicalOperator), input_op
                input_op._output_dependencies = [
                    dep for dep in input_op._output_dependencies if dep is not target
                ]
            transformed_target._rewire_output_deps(
                target, transformed_target.input_dependencies
            )
        else:
            assert (
                tuple(transformed_target.input_dependencies) == original_inputs
            ), "In-place input mutation is not supported; return a new node instead."
        return transformed_target

    def _copy_for_transform(self) -> "PhysicalOperator":
        # copy.copy() is not safe here because PhysicalOperator.__reduce__()
        # intentionally raises. Use a side-effect-free shallow copy to avoid
        # re-running __init__ wiring/ID/metrics initialization during transform.
        target = object.__new__(type(self))
        target.__dict__ = self.__dict__.copy()
        # The transformed node should have a distinct identity and metrics owner.
        target._id = str(uuid.uuid4())
        target._metrics = OpRuntimeMetrics(target)
        target._resource_bank = None
        # The copied node belongs to a new transformed DAG. Reverse edges are
        # rewired by parents, so avoid carrying stale downstream references.
        target._output_dependencies = []
        return target

    def _rewire_output_deps(
        self,
        source_op: "PhysicalOperator",
        input_dependencies: List["PhysicalOperator"],
    ) -> None:
        for input_op in input_dependencies:
            assert isinstance(input_op, PhysicalOperator), input_op
            input_op._output_dependencies = [
                dep for dep in input_op._output_dependencies if dep is not source_op
            ]
            if self not in input_op._output_dependencies:
                input_op._output_dependencies.append(self)

    def _wire_output_deps(self, input_dependencies: List["PhysicalOperator"]) -> None:
        for input_op in input_dependencies:
            assert isinstance(input_op, PhysicalOperator), input_op
            input_op._output_dependencies.append(self)

    def set_logical_operators(
        self,
        *logical_ops: LogicalOperator,
    ):
        self._logical_operators = list(logical_ops)

    @property
    def target_max_block_size_override(self) -> Optional[int]:
        """Target max block size output by this operator. If this returns None,
        then the default from DataContext should be used.
        """
        if self._output_block_size_option_override is None:
            return None
        else:
            return self._output_block_size_option_override.target_max_block_size

    def override_target_max_block_size(self, target_max_block_size: Optional[int]):
        self._output_block_size_option_override = OutputBlockSizeOption.of(
            target_max_block_size=target_max_block_size
        )

    def mark_execution_finished(self):
        """Manually mark that this operator has finished execution."""
        self._is_execution_marked_finished = True

    def will_launch_no_more_tasks(self) -> bool:
        """Return True when this operator will not launch any more tasks.

        Unlike ``has_execution_finished()``, this ignores tasks still in
        flight. It usually goes from False to True once. Lineage
        reconstruction can reopen the operator and turn it back to False.
        Subclasses that override ``has_execution_finished()`` with extra
        conditions don't update this method.
        """
        from ..operators.base_physical_operator import InternalQueueOperatorMixin

        internal_input_queue_num_blocks = 0
        if isinstance(self, InternalQueueOperatorMixin):
            internal_input_queue_num_blocks = self.internal_input_queue_num_blocks()

        # NOTE: This operator will not launch more tasks if:
        #   - The operator was explicitly marked finished OR
        #   - The following auto-completion conditions are met
        #       - All input blocks have been ingested
        #       - Internal queue is empty
        return self._is_execution_marked_finished or (
            self._inputs_complete and internal_input_queue_num_blocks == 0
        )

    def has_execution_finished(self) -> bool:
        """Return True when this operator has finished execution.

        The outputs may or may not have been taken. An operator marked
        finished counts as finished even while tasks are still in flight:
        nothing reads their outputs, and shutdown cancels them.
        """
        # NOTE: Execution is considered finished if
        #   - The operator was explicitly marked finished OR
        #   - It will launch no more tasks and has no active or pending tasks
        return self._is_execution_marked_finished or (
            self.will_launch_no_more_tasks() and self.num_active_tasks() == 0
        )

    def has_completed(self) -> bool:
        """Returns whether this operator has been fully completed.

        An operator is completed iff:
            * The operator has finished execution (i.e., `has_execution_finished()` is True).
            * All outputs have been taken (i.e., `has_next()` is False) from it.
        """
        from ..operators.base_physical_operator import InternalQueueOperatorMixin

        internal_output_queue_num_blocks = 0
        if isinstance(self, InternalQueueOperatorMixin):
            internal_output_queue_num_blocks = self.internal_output_queue_num_blocks()

        # NOTE: We check for (internal_output_queue_size == 0) and
        # (not self.has_next()) because ReorderingBundleQueue can
        # return False for self.has_next(), but have a non-empty queue size.
        # Draining the internal output queue is important to free object refs.
        return (
            self.has_execution_finished()
            and internal_output_queue_num_blocks == 0
            # TODO following check is redundant; remove
            and not self.has_next()
        )

    def get_stats(self) -> StatsDict:
        """Return recorded execution stats for use with DatasetStats."""
        raise NotImplementedError

    @property
    def metrics(self) -> OpRuntimeMetrics:
        """Returns the runtime metrics of this operator."""
        self._metrics._extra_metrics = self._extra_metrics()
        return self._metrics

    def _extra_metrics(self) -> Dict[str, Any]:
        """Subclasses should override this method to report extra metrics
        that are specific to them."""
        return {}

    def get_phase_metrics(self) -> Dict[str, OpRuntimeMetrics]:
        """Returns runtime metrics for each internal phase of this operator.

        Operators that run several phases behind one operator (e.g. a GPU
        shuffle's shuffle and finalize stages) override this so each phase
        whose metrics are not already ``metrics`` is exported alongside it
        under its own tag. Keys are phase names.
        """
        return {}

    def _get_logical_args(self) -> Dict[str, Dict[str, Any]]:
        """Return the logical arguments that were translated to create this
        PhysicalOperator."""
        res = {}
        for i, logical_op in enumerate(self._logical_operators):
            logical_op_id = f"{logical_op}_{i}"
            res[logical_op_id] = logical_op._get_args()
        return res

    # TODO(@balaji): Disambiguate this with `incremental_resource_usage`.
    def per_task_resource_allocation(
        self: "PhysicalOperator",
    ) -> ExecutionResources:
        """The amount of logical resources used by each task.

        For regular tasks, these are the resources required to schedule a task. For
        actor tasks, these are the resources required to schedule an actor divided by
        the number of actor threads (i.e., `max_concurrency`).

        Returns:
            The resource requirement per task.
        """
        return ExecutionResources.zero()

    def get_max_concurrency_limit(self: "PhysicalOperator") -> Optional[int]:
        """The maximum number of tasks that can be run concurrently.

        Some operators manually configure a maximum concurrency. For example, if you
        specify `concurrency` in `map_batches`.
        """
        return None

    # TODO(@balaji): Disambiguate this with `base_resource_usage`.
    def min_scheduling_resources(
        self: "PhysicalOperator",
    ) -> ExecutionResources:
        """The minimum resource bundle required to schedule a worker.

        For regular tasks, this is the resources required to schedule a task. For actor
        tasks, this is the resources required to schedule an actor.
        """
        return self.incremental_resource_usage()

    def progress_str(self) -> str:
        """Return any extra status to be displayed in the operator progress bar.

        For example, `<N> actors` to show current number of actors in an actor pool.
        """
        return ""

    def lineage_reconstruction_progress_str(self) -> str:
        """Return the object-loss reconstruction status to be displayed in the
        operator progress bar, or "" if this operator has no reconstruction
        activity."""
        return ""

    def num_outputs_total(self) -> Optional[int]:
        """Returns the total number of output bundles of this operator,
        or ``None`` if unable to provide a reasonable estimate (for example,
        if no tasks have finished yet).

        The value returned may be an estimate based off the consumption so far.
        This is useful for reporting progress.

        Subclasses should either override this method, or update
        ``self._estimated_num_output_bundles`` appropriately.
        """
        return self._estimated_num_output_bundles

    def num_output_rows_total(self) -> Optional[int]:
        """Returns the total number of output rows of this operator,
        or ``None`` if unable to provide a reasonable estimate (for example,
        if no tasks have finished yet).

        The value returned may be an estimate based off the consumption so far.
        This is useful for reporting progress.

        Subclasses should either override this method, or update
        ``self._estimated_output_num_rows`` appropriately.
        """
        return self._estimated_output_num_rows

    def num_output_splits(self) -> int:
        """Returns the number of splits for this operator's output is partitioned into.

        Most operators have a single output split.
        """
        return self._num_output_splits

    def start(
        self,
        options: ExecutionOptions,
        block_ref_counter: BlockRefCounter,
        lineage_tracker: Optional["LineageTracker"] = None,
        resource_bank: Optional["ResourceBankBase"] = None,
    ) -> None:
        """Called by the executor when execution starts for an operator.

        Args:
            options: The global options used for the overall execution.
            block_ref_counter: The executor-wide shared counter for tracking
                object-store memory.
            lineage_tracker: The executor-wide lineage metadata tracker, which
                helps trigger lineage reconstruction on object loss.
            resource_bank: Optional per-executor ResourceBankBase instance.
        """
        self._block_ref_counter = block_ref_counter
        self._lineage_tracker = lineage_tracker
        self._resource_bank = resource_bank
        self._started = True

    def can_add_input(self) -> bool:
        """Return whether it is desirable to add input to this operator right now.

        Operators can customize the implementation of this method to apply additional
        backpressure (e.g., waiting for internal actors to be created).
        """
        return True

    def launch_task(self):
        """Launch one queued task, for operators that opt into pull-based
        dispatch (they also define ``can_submit_task()``, which must have
        returned True). The streaming executor drives both; the default is a
        no-op for push-dispatched operators."""
        return None

    def add_input(self, refs: RefBundle, input_index: int) -> None:
        """Called when an upstream result is available.

        Inputs may be added in any order, and calls to `add_input` may be interleaved
        with calls to `get_next` / `has_next` to implement streaming execution.

        Subclasses should override `_add_input_inner` instead of this method.

        Args:
            refs: The ref bundle that should be added as input.
            input_index: The index identifying the input dependency producing the
                input. For most operators, this is always `0` since there is only
                one upstream input operator.
        """
        assert 0 <= input_index < len(self._input_dependencies), (
            f"Input index out of bounds (total inputs {len(self._input_dependencies)}, "
            f"index is {input_index})"
        )

        self._metrics.on_input_received(refs)
        self._add_input_inner(refs, input_index)

    def _add_input_inner(self, refs: RefBundle, input_index: int) -> None:
        """Subclasses should override this method to implement `add_input`."""
        raise NotImplementedError

    def input_done(self, input_index: int) -> None:
        """Called when the upstream operator at index `input_index` has_completed().

        After this is called, the executor guarantees that no more inputs will be added
        via `add_input` for the given input index.
        """
        pass

    def all_inputs_done(self) -> None:
        """Called when all upstream operators has_completed().

        After this is called, the executor guarantees that no more inputs will be added
        via `add_input` for any input index.
        """
        self._inputs_complete = True

    def has_next(self) -> bool:
        """Returns when a downstream output is available.

        When this returns true, it is safe to call `get_next()`.
        """
        raise NotImplementedError

    def get_next(self) -> RefBundle:
        """Get the next downstream output.

        It is only allowed to call this if `has_next()` has returned True.

        Subclasses should override `_get_next_inner` instead of this method.
        """
        output = self._get_next_inner()
        self._metrics.on_output_taken(output)
        return output

    def _get_next_inner(self) -> RefBundle:
        """Subclasses should override this method to implement `get_next`."""
        raise NotImplementedError

    def get_active_tasks(self) -> List[OpTask]:
        """Get a list of the active tasks of this operator.

        Subclasses should return *all* running normal/actor tasks. The
        StreamingExecutor will wait on these tasks and trigger callbacks.
        """
        return []

    def num_active_tasks(self) -> int:
        """Return the number of active tasks.

        This method is used for 2 purposes:
        * Determine if this operator is completed.
        * Displaying active task info in the progress bar.
        Thus, the return value can be less than `len(get_active_tasks())`,
        if some tasks are not needed for the above purposes. E.g., for the
        actor pool map operator, readiness checking tasks can be excluded
        from `num_active_tasks`, but they should be included in
        `get_active_tasks`.

        Subclasses can override this as a performance optimization.
        """
        return len(self.get_active_tasks())

    def throttling_disabled(self) -> bool:
        """Whether to disable resource throttling for this operator.

        This should return True for operators that only manipulate bundle metadata
        (e.g., the OutputSplitter operator). This hints to the execution engine that
        these operators should not be throttled based on resource usage.
        """
        return False

    @property
    def is_synchronization_barrier(self) -> bool:
        """True if no downstream operator can start until this one has
        completed, i.e. its whole output must exist before any of it is usable.
        """
        return False

    def shutdown(self, timer: Timer, force: bool = False) -> None:
        """Abort execution and release all resources used by this operator.

        This release any Ray resources acquired by this operator such as active
        tasks, actors, and objects.
        """
        if self._shutdown:
            return
        elif not self._started:
            raise ValueError("Operator must be started before being shutdown.")

        # Mark operator as shut down
        self._shutdown = True
        # Time shutdown sequence duration
        with timer.timer():
            self._do_shutdown(force)

    def _do_shutdown(self, force: bool):
        # Default implementation simply cancels any outstanding active task
        self._cancel_active_tasks(force=force)

    def current_logical_usage(self) -> ExecutionResources:
        """Returns the current estimated CPU, GPU, and memory usage of this operator,
        excluding object store memory.

        This method is called by the executor to decide how to allocate resources
        between different operators.
        """
        return ExecutionResources.zero()

    def estimate_object_store_usage(self) -> int:
        """Returns this operator's object store memory usage in bytes.

        ShuffleMapOperator overrides this since its outputs are intermediate
        partitions managed by the reduce stage.
        """
        return self._block_ref_counter.get_object_store_memory_usage(self.id)

    def running_logical_usage(self) -> ExecutionResources:
        """Returns the estimated running CPU, GPU, and memory usage of this operator,
        excluding object store memory.

        This method is called by the resource manager and the streaming
        executor to display the number of currently running CPUs, GPUs, and memory in
        the progress bar.

        Note, this method returns `current_logical_usage() -
        pending_logical_usage()` by default. Subclasses should only override
        `pending_logical_usage()` if needed.
        """
        usage = self.current_logical_usage()
        usage = usage.subtract(self.pending_logical_usage())
        return usage

    def pending_logical_usage(self) -> ExecutionResources:
        """Returns the estimated pending CPU, GPU, and memory usage of this operator,
        excluding object store memory.

        This method is called by the resource manager and the streaming
        executor to display the number of currently pending actors in the
        progress bar.
        """
        return ExecutionResources.zero()

    def min_max_resource_requirements(
        self,
    ) -> Tuple[ExecutionResources, ExecutionResources]:
        """Returns lower/upper boundary of resource requirements for this operator:

        - Minimal: lower bound (min) of resources required to start this operator
        (for most operators this is 0, except the ones that utilize actors)
        - Maximum: upper bound (max) of how many resources this operator could
        utilize.
        """
        min_resources = self.min_scheduling_resources()
        max_resource_usage = ExecutionResources.for_limits(
            gpu=0 if min_resources.gpu == 0 else None
        )
        return ExecutionResources.zero(), max_resource_usage

    def incremental_resource_usage(self) -> ExecutionResources:
        """Returns the incremental resources required for processing another input.

        For example, an operator that launches a task per input could return
        ExecutionResources(cpu=1) as its incremental usage.
        """
        return ExecutionResources()

    def notify_in_task_submission_backpressure(
        self, in_backpressure: bool, policy_name: Optional[str] = None
    ) -> None:
        """Called periodically from the executor to update internal in backpressure
        status for stats collection purposes.

        Args:
            in_backpressure: Value this operator's in_backpressure should be set to.
            policy_name: Name of the backpressure policy that triggered.
        """
        # only update on change to in_backpressure
        if self._in_task_submission_backpressure != in_backpressure:
            self._metrics.on_toggle_task_submission_backpressure(in_backpressure)
            self._in_task_submission_backpressure = in_backpressure
        self._task_submission_backpressure_policy = policy_name

    def notify_in_task_output_backpressure(
        self, in_backpressure: bool, policy_name: Optional[str] = None
    ) -> None:
        """Called periodically from the executor to update internal output backpressure
        status for stats collection purposes.

        Args:
            in_backpressure: Value this operator's output backpressure should be set to.
            policy_name: Name of the backpressure policy that triggered.
        """
        # only update on change to in_backpressure
        if self._in_task_output_backpressure != in_backpressure:
            self._metrics.on_toggle_task_output_backpressure(in_backpressure)
            self._in_task_output_backpressure = in_backpressure
        self._task_output_backpressure_policy = policy_name

    @property
    def in_task_output_backpressure(self) -> bool:
        """Whether reading this operator's task outputs is currently blocked."""
        return self._in_task_output_backpressure

    @property
    def in_task_submission_backpressure(self) -> bool:
        """Whether submitting new tasks for this operator is currently blocked."""
        return self._in_task_submission_backpressure

    def backpressure_progress_str(self) -> str:
        """Progress-bar tag describing active backpressure, or "" if none.

        Overridable so an operator can report a more informative quantity than
        the policy name that tripped: an actor pool, for instance, knows what
        share of its actors is actually blocked.
        """
        backpressure_types = []
        if self._in_task_submission_backpressure:
            # The op is backpressured from submitting new tasks.
            policy = self._task_submission_backpressure_policy or ""
            backpressure_types.append(f"tasks({policy})")
        if self._in_task_output_backpressure:
            # The op is backpressured from producing new outputs.
            policy = self._task_output_backpressure_policy or ""
            backpressure_types.append(f"outputs({policy})")
        if not backpressure_types:
            return ""
        return f"[backpressured:{','.join(backpressure_types)}]"

    def get_autoscaling_actor_pools(self) -> List[AutoscalingActorPool]:
        """Return a list of `AutoscalingActorPool`s managed by this operator."""
        return []

    def _get_base_resource_requests(self) -> List[Dict[str, float]]:
        """Return the exact requests of this operator's in-flight tasks/actors.

        Falls back to the task's logical bundle, which loses custom resources but
        keeps the standard ones.
        """
        requests = []
        for task in self.get_active_tasks():
            request = task.get_requested_resource_request()
            if request:
                requests.append(request)
                continue
            resources = task.get_requested_resource_bundle()
            if resources is not None and not resources.is_zero():
                requests.append(execution_resource_dict(resources))
        return requests

    def get_resource_requests(self) -> List[Dict[str, float]]:
        """Return the exact resource request of every in-flight task or actor.

        Each entry is the shape one worker needs to be scheduled, custom resources
        included. Object store memory is not added: it is node-level usage, and
        folding it in could make a shape unhostable. It is still reported if a
        task's own remote args ask for it.
        """
        return self._get_base_resource_requests()

    def supports_fusion(self) -> bool:
        """Returns ```True``` if this operator can be fused with other operators."""
        return False

    def refresh_state(self):
        """Refreshes the state of the operator at runtime.

        This method will be called at runtime in each StreamingExecutor iteration.
        Subclasses can override it to account for asynchronous updates, like restarting
        actors, retrying tasks, or lost objects which are NOT transparent to the
        StreamingExecutor.

        TODO: Currently this method is synchronous. We should consider making this async,
        or calling it in an asynchronous context.
        """
        pass

    def get_actor_info(self) -> ActorPoolInfo:
        """Returns the current status of actors being used by the operator"""
        return ActorPoolInfo(
            running=0,
            restarting=0,
            pending=0,
            active=0,
            draining=0,
            idle=0,
            pool_utilization=0,
            tasks_in_flight=0,
        )

    def _cancel_active_tasks(self, force: bool):
        tasks: List[OpTask] = self.get_active_tasks()

        # Interrupt all (still) running tasks immediately
        for task in tasks:
            task._cancel(force=force)

        # In case of forced cancellation block until task actually return
        # to guarantee all tasks are done upon return from this method
        if force:
            # Wait for all tasks to get cancelled before returning
            for task in tasks:
                try:
                    ray.get(task.get_waitable())
                except ray.exceptions.RayError:
                    # Cancellation either succeeded, or the task might have already
                    # failed with a different error, or cancellation failed.
                    # In all cases, we swallow the exception.
                    pass

    def upstream_op_num_outputs(self):
        upstream_op_num_outputs = sum(
            op.num_outputs_total() or 0 for op in self.input_dependencies
        )
        return upstream_op_num_outputs


class ReportsExtraResourceUsage(abc.ABC):
    @abc.abstractmethod
    def extra_resource_usage(self: PhysicalOperator) -> ExecutionResources:
        """Returns resources used by this operator beyond standard accounting."""
        ...


def estimate_total_num_of_blocks(
    num_tasks_submitted: int,
    upstream_op_num_outputs: int,
    metrics: OpRuntimeMetrics,
    total_num_tasks: Optional[int] = None,
) -> Tuple[int, int, int]:
    """This method is trying to estimate total number of blocks/rows based on
    - How many outputs produced by the input deps
    - How many blocks/rows produced by tasks of this operator
    """

    if (
        upstream_op_num_outputs > 0
        and metrics.average_num_inputs_per_task
        and metrics.average_num_outputs_per_task
        and metrics.average_rows_outputs_per_task
    ):
        estimated_num_tasks = total_num_tasks
        if estimated_num_tasks is None:
            estimated_num_tasks = (
                upstream_op_num_outputs / metrics.average_num_inputs_per_task
            )

        estimated_num_output_bundles = round(
            estimated_num_tasks * metrics.average_num_outputs_per_task
        )
        estimated_output_num_rows = round(
            estimated_num_tasks * metrics.average_rows_outputs_per_task
        )

        return (
            estimated_num_tasks,
            estimated_num_output_bundles,
            estimated_output_num_rows,
        )

    return (0, 0, 0)
