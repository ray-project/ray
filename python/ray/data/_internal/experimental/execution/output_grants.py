"""Object store output grants: each pool actor limits its own outputs.

An actor yields a block only while the actor has output room. The executor grants
more room as downstream operators consume the actor's blocks. The outputs of an
actor therefore stay within the actor's limit. The executor needs no estimate of
unread outputs, because the actor stops on its own.

Data flow, for a producer actor and a consumer actor::

    producer actor                 executor                  consumer actor
    --------------                 --------                  --------------
    wait for output room
    yield block ----------------> on_output_read
                                   submit(block) ----------> inputs arrive
                                   (consumed now, if moved
                                   or on the same node)
                                   on_block_consumed <------ task finishes
                                   (other blocks)
    widen the window <------------ grant_object_store_output_room(total)

    abort the task (lineage reconstruction re-runs the task):
    give back unread room <------- abort_task(task_id, read)

Where each class runs::

    actor process      ActorOutputWindow      what the actor may still yield
                       OutputWindowMapWorker  the Ray actor that holds the window
    executor (driver)  ExecutorGrantLedger    what each actor was granted, and
                                              what the executor read

``ExperimentalActorPoolMapOperator.send_output_grants`` sends the ledger's grants
to the actors. The window and the ledger make no Ray calls.

Design choices:

- A grant is a running total ("500 blocks and 2 GiB since the actor started"), not
  an increment. A late, repeated or reordered grant changes nothing.
- Room comes back in two ways. A grant covers the blocks that the executor read.
  ``abort_task`` covers the blocks that the executor will never read, because Ray
  Core frees those blocks without telling the actor.
- Only blocks count. The actor yields a block's metadata right after the block,
  without waiting for room. The executor needs both to use the block.
- The byte limit is soft. The actor yields the block that crosses the limit,
  because the size of a block is unknown until the block exists.
- The executor reports a moved block as consumed at submit, before Ray Core frees
  the producer's copy. The producer may exceed its limit during the transfer. In
  return, a queued consumer task never delays the producer's grant.
- The executor holds back a small grant (``_GRANT_FRACTION``), unless the actor is
  almost out of room. An actor gets at most one grant per scheduling step.
"""

from __future__ import annotations

import itertools
import threading
from dataclasses import dataclass, field
from typing import (
    AbstractSet,
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    NamedTuple,
    Optional,
    Set,
    cast,
)

from typing_extensions import override

import ray
from ray.data._internal.execution.interfaces import BlockSlice, TaskContext
from ray.data._internal.execution.interfaces.common import ActorId
from ray.data._internal.execution.operators.actor_pool_map_operator import _MapWorker
from ray.data._internal.execution.operators.map_operator import _map_task
from ray.data.block import Block, BlockMetadata
from ray.data.context import DataContext
from ray.exceptions import TaskCancelledError

# Grants run in a separate concurrency group. Otherwise a grant would wait behind
# the map tasks that wait for the grant. One thread is enough, because applying a
# grant is instant.
OUTPUT_GRANT_CONCURRENCY_GROUP = "ray_data_output_grants"
OUTPUT_GRANT_CONCURRENCY_GROUP_SIZE = 1

# How often a task that waits for output room checks for cancellation. A short
# interval keeps the operator's shutdown fast.
_CANCEL_POLL_INTERVAL_S = 0.5

# Send a grant once the grant adds this fraction of the actor's limit. A lower
# value sends more grants. A higher value lets an actor run out of room sooner.
_GRANT_FRACTION = 0.25


class OutputRoom(NamedTuple):
    """An amount of output, in blocks and bytes.

    NOTE: ``inf`` means no limit.
    """

    blocks: float
    num_bytes: float


_NO_OUTPUT = OutputRoom(blocks=0, num_bytes=0)


class _TaskAbortedError(Exception):
    """Actor side: ends a map task that the executor aborted."""


class ActorOutputWindow:
    """Actor side: tracks how much output the actor may still yield.

    Each actor process has one window. All map tasks of the actor share the window.

    NOTE: The window is thread-safe. Map tasks and grants run on different threads.
    """

    def __init__(
        self,
        first_room: OutputRoom,
        *,
        is_canceled: Callable[[], bool],
    ):
        """Create a window.

        Args:
            first_room: The output room before the first grant.
            is_canceled: Returns whether the calling task was cancelled.
        """
        self._granted = first_room
        self._is_canceled = is_canceled
        self._yielded_blocks: float = 0
        self._yielded_bytes: float = 0
        # Task id -> output counted. An abort gives back the unread part, and a retry
        # doesn't count the same blocks again.
        #
        # NOTE: This dict grows without bound, by about 215 bytes per task, until the
        # actor exits. The executor could tell the actor to forget a task once the
        # executor has read all of the task's output. That cleanup is only safe with
        # Ray Data lineage reconstruction, which re-runs a task under a new task id.
        # Without it (not fully supported), Ray Core can re-run a completed task
        # under the same id. The actor would count the blocks twice, and lose that
        # output room for good. Keep every task for simplicity, until the growth is a
        # problem in practice.
        self._output_by_task: Dict[str, OutputRoom] = {}
        # Keeps the ids for the actor's lifetime. An aborted task may still be queued,
        # and Ray Core may retry the task.
        self._aborted_task_ids: Set[str] = set()
        self._condition = threading.Condition()

    def wait_for_room(self, *, task_id: str, block_index: int, num_bytes: int) -> None:
        """Wait for output room, then count the block as yielded.

        Args:
            task_id: The Ray task that yields the block.
            block_index: The index of the block within the task.
            num_bytes: The size of the block.

        Raises:
            TaskCancelledError: If Ray Core cancels the task during the wait.
            _TaskAbortedError: If the executor aborted the task.

        NOTE: The window counts each block once, even if the task is retried. Ray
        Core retries a failed task under the same task id, and the retry yields the
        same blocks again.
        """
        with self._condition:
            self._raise_if_aborted(task_id)
            counted = self._output_by_task.get(task_id, _NO_OUTPUT)
            if block_index < counted.blocks:
                return
            while not self._has_room():
                self._condition.wait(timeout=_CANCEL_POLL_INTERVAL_S)
                if self._is_canceled():
                    raise TaskCancelledError(
                        error_message="Cancelled while waiting for output room."
                    )
                self._raise_if_aborted(task_id)
            self._yielded_blocks += 1
            self._yielded_bytes += num_bytes
            self._output_by_task[task_id] = OutputRoom(
                blocks=counted.blocks + 1, num_bytes=counted.num_bytes + num_bytes
            )

    def grant(self, total: OutputRoom) -> None:
        """Raise the total output the actor may yield.

        Args:
            total: The output the actor may yield, counted since the actor started.

        NOTE: A total below an earlier total changes nothing.
        """
        with self._condition:
            self._granted = OutputRoom(
                blocks=max(self._granted.blocks, total.blocks),
                num_bytes=max(self._granted.num_bytes, total.num_bytes),
            )
            self._condition.notify_all()

    def abort_task(self, task_id: str, *, read: OutputRoom) -> None:
        """Give back the room of a task's unread blocks, and stop the task.

        The task stops at the task's next block.

        Args:
            task_id: The Ray task that the executor aborted.
            read: The output of the task that the executor read. Grants cover this
                output, so this output stays counted.

        NOTE: A repeated call changes nothing. Ray Core may retry the call.
        """
        with self._condition:
            if task_id in self._aborted_task_ids:
                return
            self._aborted_task_ids.add(task_id)
            counted = self._output_by_task.pop(task_id, _NO_OUTPUT)
            self._yielded_blocks -= counted.blocks - read.blocks
            self._yielded_bytes -= counted.num_bytes - read.num_bytes
            self._condition.notify_all()

    def is_aborted(self, task_id: str) -> bool:
        """Check whether the executor aborted a task.

        Args:
            task_id: The Ray task to check.

        Returns:
            True if the executor aborted the task.
        """
        with self._condition:
            return task_id in self._aborted_task_ids

    def _raise_if_aborted(self, task_id: str) -> None:
        if task_id in self._aborted_task_ids:
            raise _TaskAbortedError

    def _has_room(self) -> bool:
        return (
            self._yielded_blocks < self._granted.blocks
            and self._yielded_bytes < self._granted.num_bytes
        )


class OutputWindowMapWorker(_MapWorker):
    """Actor side: a map worker that waits for output room before each block."""

    def __init__(self, *args, first_output_room: OutputRoom, **kwargs):
        # Create the window first, because the base constructor can run user code.
        self._output_window = ActorOutputWindow(
            first_output_room,
            is_canceled=lambda: ray.get_runtime_context().is_canceled(),
        )
        super().__init__(*args, **kwargs)

    @ray.method(concurrency_group=OUTPUT_GRANT_CONCURRENCY_GROUP, num_returns=0)
    def grant_object_store_output_room(self, total: OutputRoom) -> None:
        """Raise the total output the actor may yield.

        Args:
            total: The output the actor may yield, counted since the actor started.
        """
        self._output_window.grant(total)

    @ray.method(concurrency_group=OUTPUT_GRANT_CONCURRENCY_GROUP, num_returns=0)
    def abort_task(self, task_id: str, read: OutputRoom) -> None:
        """Give back the room of a task's unread blocks, and stop the task.

        Args:
            task_id: The Ray task that the executor aborted.
            read: The output of the task that the executor read.
        """
        self._output_window.abort_task(task_id, read=read)

    @override
    def submit(
        self,
        data_context: DataContext,
        ctx: TaskContext,
        *blocks: Block,
        slices: Optional[List[BlockSlice]] = None,
        **kwargs: Dict[str, Any],
    ) -> Iterator[Any]:
        """Run a map task that waits for output room before each block.

        Args:
            data_context: The ``DataContext`` of the dataset.
            ctx: The ``TaskContext`` of the task.
            *blocks: The input blocks.
            slices: The slices of the input blocks to process.
            **kwargs: Extra arguments for the map transformer.

        Yields:
            Any: Each block, followed by its pickled metadata.

        NOTE: An aborted task ends without an error. An error could make Ray Core
        retry the task, and nobody reads the task's output.
        """
        # The task id is never None, because ``submit`` always runs in a Ray task.
        task_id = cast(str, ray.get_runtime_context().get_task_id())
        if self._output_window.is_aborted(task_id):
            return
        block_indices = itertools.count()

        def wait_for_output_room(block_meta: BlockMetadata) -> None:
            self._output_window.wait_for_room(
                task_id=task_id,
                block_index=next(block_indices),
                num_bytes=block_meta.size_bytes or 0,
            )

        try:
            yield from _map_task(
                self._map_transformer,
                data_context,
                ctx,
                *blocks,
                slices=slices,
                actor_id=self._logical_actor_id,
                wait_for_output_room=wait_for_output_room,
                **kwargs,
            )
        except _TaskAbortedError:
            return


@dataclass
class _ActorGrants:
    """What the executor granted to one actor, and read from that actor."""

    # The last total sent to the actor.
    sent: OutputRoom
    # The output the executor has read since the actor started.
    read_blocks: int = 0
    read_bytes: int = 0
    # Task id -> output read. Holds only tasks in flight.
    read_by_task: Dict[str, OutputRoom] = field(default_factory=dict)


def _total_allowed(*, read: float, limit: float, outstanding: float) -> float:
    """Compute the total output an actor may yield, counted since the actor started.

    Example: The limit is 100 MB. The executor has read 300 MB, and 40 MB of that is
    outstanding. The free room is 60 MB, so the total is 360 MB.

    Args:
        read: The output the executor has read since the actor started.
        limit: The most output the actor may hold.
        outstanding: The part of ``read`` that is not consumed yet.

    Returns:
        ``read`` plus the free room.

    NOTE: All values share one unit, either blocks or bytes.
    """
    free_room = max(0.0, limit - outstanding)
    return read + free_room


def _is_worth_sending(
    *, new_total: float, sent_total: float, read: float, limit: float
) -> bool:
    """Decide whether to send a new total to an actor now.

    Args:
        new_total: The total output the actor may yield now.
        sent_total: The last total sent to the actor.
        read: The output the executor has read since the actor started.
        limit: The most output the actor may hold.

    Returns:
        True if the increase is large, or if the total increased and the actor is
        almost out of room.

    NOTE: All values share one unit, either blocks or bytes.

    NOTE: An actor that is almost out of room may already be waiting. Any increase
    helps that actor, even the single block that an escape hatch grants.
    """
    if new_total <= sent_total:
        return False
    threshold = _GRANT_FRACTION * limit
    is_large_increase = new_total - sent_total >= threshold
    # Unread output also uses room, so the actor may have even less room than this.
    is_almost_out_of_room = sent_total - read <= threshold
    return is_large_increase or is_almost_out_of_room


@dataclass
class ExecutorGrantLedger:
    """Executor side: tracks what an operator granted to, and read from, each actor.

    Each operator has one ledger, which covers all actors of the operator. The
    ledger grants each actor this total::

        total = read + max(0, limit - outstanding)

    The unread and outstanding outputs of an actor together stay within the limit.
    """

    # The output room of every actor before the first grant.
    first_room: OutputRoom
    _actors: Dict[ActorId, _ActorGrants] = field(default_factory=dict)

    def on_output_read(
        self, *, actor_id: ActorId, task_id: str, num_bytes: int
    ) -> None:
        """Count a block that the executor read from an actor.

        Args:
            actor_id: The actor that yielded the block.
            task_id: The Ray task that yielded the block.
            num_bytes: The size of the block.

        NOTE: Call this for every block, even a block that lineage reconstruction
        drops. The actor counts every block it yields.
        """
        actor = self._get(actor_id)
        actor.read_blocks += 1
        actor.read_bytes += num_bytes
        read = actor.read_by_task.get(task_id, _NO_OUTPUT)
        actor.read_by_task[task_id] = OutputRoom(
            blocks=read.blocks + 1, num_bytes=read.num_bytes + num_bytes
        )

    def on_task_completed(self, *, actor_id: ActorId, task_id: str) -> None:
        """Record that a task ended and the executor read all of the task's output.

        Args:
            actor_id: The actor that ran the task.
            task_id: The Ray task that ended.

        NOTE: A task can finish on the actor earlier, while the executor still has
        blocks to read. Don't call this until the executor has read every block.
        """
        self._get(actor_id).read_by_task.pop(task_id, None)

    def on_task_aborted(self, *, actor_id: ActorId, task_id: str) -> OutputRoom:
        """Record that the executor stopped reading a task.

        Args:
            actor_id: The actor that runs the task.
            task_id: The Ray task that the executor aborted.

        Returns:
            The output of the task that the executor read, to send to the actor.
        """
        return self._get(actor_id).read_by_task.pop(task_id, _NO_OUTPUT)

    def next_grant(
        self, *, actor_id: ActorId, limit: OutputRoom, outstanding: OutputRoom
    ) -> Optional[OutputRoom]:
        """Get the grant to send to an actor now, and record the grant as sent.

        Args:
            actor_id: The actor that receives the grant.
            limit: The most output the actor may hold.
            outstanding: The actor's output that is read but not consumed yet.

        Returns:
            The new total, or None if no grant is worth sending.

        NOTE: The executor can't take back a grant. After a limit goes down, the
        actor gets no new room until enough of the actor's outputs are consumed.
        """
        actor = self._get(actor_id)
        new_total = OutputRoom(
            blocks=_total_allowed(
                read=actor.read_blocks,
                limit=limit.blocks,
                outstanding=outstanding.blocks,
            ),
            num_bytes=_total_allowed(
                read=actor.read_bytes,
                limit=limit.num_bytes,
                outstanding=outstanding.num_bytes,
            ),
        )
        is_worth_sending = _is_worth_sending(
            new_total=new_total.blocks,
            sent_total=actor.sent.blocks,
            read=actor.read_blocks,
            limit=limit.blocks,
        ) or _is_worth_sending(
            new_total=new_total.num_bytes,
            sent_total=actor.sent.num_bytes,
            read=actor.read_bytes,
            limit=limit.num_bytes,
        )
        if not is_worth_sending:
            return None
        # Keep the higher total. ``new_total`` can go down when a limit goes down.
        actor.sent = OutputRoom(
            blocks=max(actor.sent.blocks, new_total.blocks),
            num_bytes=max(actor.sent.num_bytes, new_total.num_bytes),
        )
        return actor.sent

    def num_actors(self) -> int:
        """Count the actors in the ledger."""
        return len(self._actors)

    def keep_only(self, actor_ids: AbstractSet[ActorId]) -> None:
        """Forget all other actors.

        Args:
            actor_ids: The actors to keep.
        """
        self._actors = {
            actor_id: actor
            for actor_id, actor in self._actors.items()
            if actor_id in actor_ids
        }

    def _get(self, actor_id: ActorId) -> _ActorGrants:
        actor = self._actors.get(actor_id)
        if actor is None:
            actor = self._actors[actor_id] = _ActorGrants(sent=self.first_room)
        return actor
