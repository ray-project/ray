import time
from collections import deque
from typing import TYPE_CHECKING, Any, Deque, List, Optional, Tuple

import ray
from ray.data._internal.execution.interfaces import (
    BlockEntry,
    ExecutionOptions,
    PhysicalOperator,
    RefBundle,
)
from ray.data._internal.execution.interfaces.physical_operator import (
    MetadataOpTask,
    OpTask,
)
from ray.data._internal.execution.operators.base_physical_operator import (
    InternalQueueOperatorMixin,
)
from ray.data._internal.remote_fn import cached_remote_fn
from ray.data._internal.stats import StatsDict
from ray.data.block import Block, BlockAccessor
from ray.data.context import DataContext

if TYPE_CHECKING:
    from ray.data._internal.datasource_v2.interfaces.continuous_listing import (
        SupportsContinuousListing,
    )
    from ray.data._internal.execution.block_ref_counter import BlockRefCounter
    from ray.data._internal.execution.lineage_tracker import LineageTracker
    from ray.data._internal.execution.resource_bank import ResourceBankBase


def _list_new(
    indexer: "SupportsContinuousListing", positions: Any
) -> Tuple[List[Block], Any]:
    manifests, positions = indexer.list_new(positions)
    return [manifest.as_block() for manifest in manifests], positions


class PollFilesOperator(PhysicalOperator):
    """Source operator of a continuous read.

    Keeps the source's positions, such as each Kafka partition's next offset,
    in driver memory. Every ``poll_interval_s`` it launches one task that calls
    ``indexer.list_new(positions)``, tracked as a ``MetadataOpTask`` so the
    scheduling loop never waits on it. Each manifest the task lists becomes one
    output bundle for the downstream read.

    It doesn't poll while the downstream read has manifests it hasn't started,
    so a backlog stays in the source instead of piling up as small tasks. It
    never finishes on its own: a downstream ``Limit``, or the consumer, marks it
    finished.
    """

    def __init__(
        self,
        data_context: DataContext,
        indexer: "SupportsContinuousListing",
        poll_interval_s: float,
    ):
        super().__init__("PollFiles", [], data_context)
        self._indexer = indexer
        self._poll_interval_s = poll_interval_s
        self._positions: Any = None
        self._poll_task: Optional[MetadataOpTask] = None
        self._num_polls = 0
        self._next_poll_time = 0.0
        self._output: Deque[RefBundle] = deque()

    def start(
        self,
        options: ExecutionOptions,
        block_ref_counter: "BlockRefCounter",
        lineage_tracker: Optional["LineageTracker"] = None,
        resource_bank: Optional["ResourceBankBase"] = None,
    ) -> None:
        super().start(options, block_ref_counter, lineage_tracker, resource_bank)
        self._maybe_poll()

    def refresh_state(self):
        self._maybe_poll()

    def _downstream_backlog(self) -> int:
        """Emitted bundles the downstream read hasn't started yet.

        Called only while this op's own output queue is empty, so every bundle
        it emitted has been taken.
        """
        downstream = self.output_dependencies[0]
        backlog = (
            self.metrics.num_outputs_taken - downstream.metrics.num_inputs_received
        )
        if isinstance(downstream, InternalQueueOperatorMixin):
            backlog += downstream.internal_input_queue_num_blocks()
        return backlog

    def _maybe_poll(self) -> None:
        if (
            self._poll_task is not None
            or self._is_execution_marked_finished
            or self._output
            or time.monotonic() < self._next_poll_time
            or self._downstream_backlog() > 0
        ):
            return
        list_new = cached_remote_fn(_list_new, num_cpus=0)
        label_selector = self.data_context.execution_options.label_selector
        if label_selector:
            list_new = list_new.options(label_selector=label_selector)
        self._next_poll_time = time.monotonic() + self._poll_interval_s
        self._poll_task = MetadataOpTask(
            task_index=self._num_polls,
            object_ref=list_new.remote(self._indexer, self._positions),
            task_done_callback=self._on_poll_done,
        )
        self._num_polls += 1

    def _on_poll_done(self) -> None:
        assert self._poll_task is not None
        # The task is done, so this doesn't wait. A failed poll raises here and
        # fails the read.
        blocks, self._positions = ray.get(self._poll_task.get_waitable())
        self._poll_task = None
        for block in blocks:
            accessor = BlockAccessor.for_block(block)
            metadata = accessor.get_metadata()
            block_ref = ray.put(block)
            self._block_ref_counter.on_block_produced(
                block_ref, metadata.size_bytes or 0, self.id
            )
            bundle = RefBundle(
                # pyrefly: ignore[bad-argument-type]
                (BlockEntry(block_ref, metadata),),
                owns_blocks=True,
                schema=accessor.schema(),
            )
            self._output.append(bundle)
            self._metrics.on_output_queued(bundle)

    def has_next(self) -> bool:
        return bool(self._output)

    def _get_next_inner(self) -> RefBundle:
        bundle = self._output.popleft()
        self._metrics.on_output_dequeued(bundle)
        return bundle

    def _add_input_inner(self, refs: RefBundle, input_index: int) -> None:
        raise ValueError("PollFiles takes no inputs.")

    def get_active_tasks(self) -> List[OpTask]:
        return [self._poll_task] if self._poll_task is not None else []

    def mark_execution_finished(self):
        super().mark_execution_finished()
        # Stop tracking an in-flight poll, which only lists offsets and ends on
        # its own.
        self._poll_task = None

    def will_launch_no_more_tasks(self) -> bool:
        # A source op starts with its inputs complete; only a downstream Limit
        # or the consumer finishes this one.
        return self._is_execution_marked_finished

    def throttling_disabled(self) -> bool:
        # Its outputs are a few bytes of offsets each.
        return True

    def get_stats(self) -> StatsDict:
        return {}
