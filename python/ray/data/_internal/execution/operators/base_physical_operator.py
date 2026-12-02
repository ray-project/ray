import abc
import typing
from typing import List, Optional

from typing_extensions import override

from ray.data._internal.execution.bundle_queue import BaseBundleQueue, FIFOBundleQueue
from ray.data._internal.execution.bundle_queue.base import BundleQueue
from ray.data._internal.execution.interfaces import (
    AllToAllTransformFn,
    PhysicalOperator,
    RefBundle,
    TaskContext,
)
from ray.data._internal.execution.operators.sub_progress import SubProgressBarMixin
from ray.data._internal.stats import StatsDict
from ray.data.context import DataContext

if typing.TYPE_CHECKING:
    from ray.data._internal.execution.resource_bank import ResourceBankBase
    from ray.data._internal.progress.base_progress import BaseProgressBar


def clear_and_release_blocks(
    queue: BundleQueue,
    resource_bank: Optional["ResourceBankBase"],
):
    """Clear ``queue``, reporting each dropped block to ``resource_bank`` as
    consumed.

    The bank frees a block's charge against its producing actor only when the
    block is consumed. A dropped block that isn't reported keeps that actor's
    output budget used up, so the executor never reads the actor's in-flight
    tasks and they never finish.

    Args:
        queue: The queue to clear. Only bundles that ``get_next()`` can return
            are reported, so a queue holding bundles it can't return yet, such
            as a ``RebundleQueue`` with pending bundles, must be finalized
            first.
        resource_bank: The executor's resource bank, or ``None`` if the
            backend doesn't track live blocks.
    """
    if resource_bank is not None:
        while queue.has_next():
            for ref in queue.get_next().block_refs:
                resource_bank.on_block_consumed(input_ref=ref)
    else:
        queue.clear()

    assert queue.num_bundles() == 0


class InternalQueueOperatorMixin(PhysicalOperator, abc.ABC):
    @property
    @abc.abstractmethod
    def _input_queues(self) -> List["BaseBundleQueue"]:
        """Return all the internal input buffer queues for this operator."""
        ...

    @property
    @abc.abstractmethod
    def _output_queues(self) -> List["BaseBundleQueue"]:
        """Return all the internal output buffer queues for this operator."""
        ...

    def internal_input_queue_num_blocks(self) -> int:
        """Returns Operator's internal input queue size (in blocks)"""
        return sum(input_buffer.num_blocks() for input_buffer in self._input_queues)

    def internal_input_queue_num_bytes(self) -> int:
        """Returns Operator's internal input queue size (in bytes)"""
        return sum(
            input_buffer.estimate_size_bytes() for input_buffer in self._input_queues
        )

    def internal_output_queue_num_blocks(self) -> int:
        """Returns Operator's internal output queue size (in blocks)"""
        return sum(output_buffer.num_blocks() for output_buffer in self._output_queues)

    def internal_output_queue_num_bytes(self) -> int:
        """Returns Operator's internal output queue size (in bytes)"""
        return sum(
            output_buffer.estimate_size_bytes() for output_buffer in self._output_queues
        )

    def clear_internal_input_queue(self) -> None:
        """Clear internal input queue(s), releasing the dropped blocks."""
        for input_buffer in self._input_queues:
            clear_and_release_blocks(input_buffer, self._resource_bank)

    def clear_internal_output_queue(self) -> None:
        """Clear internal output queue(s), releasing the dropped blocks."""
        for output_buffer in self._output_queues:
            clear_and_release_blocks(output_buffer, self._resource_bank)

    def mark_execution_finished(self) -> None:
        """Mark execution as finished and clear internal queues.

        This default implementation calls the parent's mark_execution_finished()
        and then clears internal input and output queues.
        """
        super().mark_execution_finished()
        self.clear_internal_input_queue()
        self.clear_internal_output_queue()

    def min_num_rows_needed_to_make_progress(self) -> int:
        """Some operators, like ExperimentalActorPoolMapOperator and OutputSplitter(equal=True)
        require a certain # of rows before it can launch a task/pass the input into
        the output queue. This is used in idle detection"""
        return 0


class AllToAllOperator(
    InternalQueueOperatorMixin, SubProgressBarMixin, PhysicalOperator
):
    """A blocking operator that executes once its inputs are complete.

    This operator implements distributed sort / shuffle operations, etc.
    """

    def __init__(
        self,
        bulk_fn: AllToAllTransformFn,
        input_op: PhysicalOperator,
        data_context: DataContext,
        target_max_block_size_override: Optional[int] = None,
        num_outputs: Optional[int] = None,
        sub_progress_bar_names: Optional[List[str]] = None,
        name: str = "AllToAll",
    ):
        """Create an AllToAllOperator.
        Args:
            bulk_fn: The blocking transformation function to run. The inputs are the
                list of input ref bundles, and the outputs are the output ref bundles
                and a stats dict.
            input_op: Operator generating input data for this op.
            data_context: The DataContext instance containing configuration settings.
            target_max_block_size_override: The target maximum number of bytes to
                include in an output block.
            num_outputs: The number of expected output bundles for progress bar.
            sub_progress_bar_names: The names of internal sub progress bars.
            name: The name of this operator.
        """
        self._bulk_fn = bulk_fn
        self._next_task_index = 0
        self._num_outputs = num_outputs
        self._output_rows = 0
        self._sub_progress_bar_names = sub_progress_bar_names
        self._sub_progress_bar_dict = None
        self._input_buffer: FIFOBundleQueue = FIFOBundleQueue()
        self._output_buffer: FIFOBundleQueue = FIFOBundleQueue()
        self._stats: StatsDict = {}
        super().__init__(name, [input_op], data_context, target_max_block_size_override)

    @property
    @override
    def _input_queues(self) -> List["BaseBundleQueue"]:
        return [self._input_buffer]

    @property
    @override
    def _output_queues(self) -> List["BaseBundleQueue"]:
        return [self._output_buffer]

    def num_outputs_total(self) -> Optional[int]:
        return (
            self._num_outputs
            if self._num_outputs
            else self.input_dependencies[0].num_outputs_total()
        )

    def num_output_rows_total(self) -> Optional[int]:
        return (
            self._output_rows
            if self._output_rows
            else self.input_dependencies[0].num_output_rows_total()
        )

    def _add_input_inner(self, refs: RefBundle, input_index: int) -> None:
        assert not self.has_completed()
        assert input_index == 0, input_index
        self._input_buffer.add(refs)
        self._metrics.on_input_queued(refs, input_index=0)

    def all_inputs_done(self) -> None:
        ctx = TaskContext(
            task_idx=self._next_task_index,
            op_name=self.name,
            sub_progress_bar_dict=self._sub_progress_bar_dict,
            target_max_block_size_override=self.target_max_block_size_override,
        )
        # NOTE: We don't account object store memory use from intermediate `bulk_fn`
        # outputs (e.g., map outputs for map-reduce).

        input_bundles = self._input_buffer.to_list()
        # Register only new blocks. A bulk_fn may return its input bundles
        # unchanged, and registering a block that another worker owns raises.
        input_refs = {entry.ref for b in input_bundles for entry in b.blocks}
        output_buffer, self._stats = self._bulk_fn(input_bundles, ctx)
        self._output_buffer = FIFOBundleQueue(output_buffer)

        for bundle in output_buffer:
            for entry in bundle.blocks:
                if entry.ref in input_refs:
                    # skip calling on_block_produced for forwarded blocks
                    continue
                self._block_ref_counter.on_block_produced(
                    entry.ref, entry.metadata.size_bytes or 0, self.id
                )

        while self._input_buffer.has_next():
            refs = self._input_buffer.get_next()
            self._metrics.on_input_dequeued(refs, input_index=0)

        for ref in self._output_buffer:
            self._metrics.on_output_queued(ref)

        self._next_task_index += 1

        super().all_inputs_done()

    def has_next(self) -> bool:
        return len(self._output_buffer) > 0

    def _get_next_inner(self) -> RefBundle:
        bundle = self._output_buffer.get_next()
        self._metrics.on_output_dequeued(bundle)
        self._output_rows += bundle.num_rows()
        return bundle

    def get_stats(self) -> StatsDict:
        return self._stats

    def get_transformation_fn(self) -> AllToAllTransformFn:
        return self._bulk_fn

    def progress_str(self) -> str:
        return f"{self.num_output_rows_total() or 0} rows output"

    def get_sub_progress_bar_names(self) -> Optional[List[str]]:
        return self._sub_progress_bar_names

    def set_sub_progress_bar(self, name: str, pg: "BaseProgressBar"):
        if self._sub_progress_bar_dict is None:
            self._sub_progress_bar_dict = {}
        self._sub_progress_bar_dict[name] = pg

    def supports_fusion(self):
        return True

    def throttling_disabled(self) -> bool:
        # Disable resource allocation and throttling for the operator
        return True

    @property
    def is_synchronization_barrier(self) -> bool:
        # The bulk fn runs on the whole input; nothing downstream can start
        # until it has.
        return True


class NAryOperator(PhysicalOperator):
    """An operator that has multiple input dependencies and one output.

    This operator serves as the base for union, zip, etc.
    """

    def __init__(
        self,
        data_context: DataContext,
        *input_ops: PhysicalOperator,
        name: Optional[str] = None,
    ):
        """Create a NAryOperator.

        Args:
            data_context: The DataContext instance containing configuration settings.
            *input_ops: Operators generating input data for this op.
            name: Optional override for the operator display name.
        """
        if name is None:
            input_names = ", ".join([op._name for op in input_ops])
            name = f"{self.__class__.__name__}({input_names})"
        super().__init__(
            name,
            list(input_ops),
            data_context,
        )
