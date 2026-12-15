import logging
import math
import time
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Collection, Dict, List, Optional, Set, Tuple

if TYPE_CHECKING:
    from ray.data._internal.execution.block_ref_counter import BlockRefCounter
    from ray.data._internal.execution.lineage_tracker import LineageTracker
    from ray.data._internal.execution.resource_bank import ResourceBankBase

from typing_extensions import override

import ray
from ray._common.utils import env_float
from ray.data._internal.execution.bundle_queue import (
    BaseBundleQueue,
    FIFOBundleQueue,
    HashLinkedQueue,
)
from ray.data._internal.execution.execution_flags import actor_only_backend_enabled
from ray.data._internal.execution.interfaces import (
    BlockEntry,
    ExecutionOptions,
    NodeIdStr,
    PhysicalOperator,
    RefBundle,
)
from ray.data._internal.execution.lineage_tracker import LineageTaskId
from ray.data._internal.execution.operators.base_physical_operator import (
    InternalQueueOperatorMixin,
)
from ray.data._internal.execution.util import locality_string, memory_string
from ray.data._internal.remote_fn import cached_remote_fn
from ray.data._internal.stats import StatsDict
from ray.data.block import Block, BlockAccessor, BlockMetadata
from ray.data.context import DataContext
from ray.types import ObjectRef
from ray.util.debug import log_once

logger = logging.getLogger(__name__)

DEFAULT_OUTPUT_SPLITTER_MAX_BUFFERING_FACTOR = env_float(
    "RAY_DATA_DEFAULT_OUTPUT_SPLITTER_MAX_BUFFERING_FACTOR", 2
)

# Warn when the blocks training workers need can take up at least this fraction
# of an operator's even share of the object store.
# Note that this warning threshold is based on the ReservationOpResourceAllocator
# and roughly matches the part of that share guaranteed to the operator.
MEMORY_CONSTRAINED_WARNING_FRACTION = 0.5


class OutputSplitter(InternalQueueOperatorMixin, PhysicalOperator):
    """An operator that splits the given data into `n` output splits.

    This operator divides rows among `n` logical splits. With `equal=True`,
    it truncates the Dataset as needed to give each split the same row count.
    Each split delivers the same block references to its consumers. The
    `output_split_idx` on each bundle identifies the destination consumer.

    Implementation wise, this operator keeps an internal buffer of bundles. The buffer
    has a minimum size calculated to enable a good locality hit rate, as well as ensure
    we can satisfy the `equal` requirement.

    OutputSplitter does not provide any ordering guarantees.
    """

    def __init__(
        self,
        input_op: PhysicalOperator,
        n: int,
        equal: bool,
        data_context: DataContext,
        locality_hints: Optional[List[NodeIdStr]] = None,
        *,
        consumers_per_split: int = 1,
    ):
        if consumers_per_split > 1 and actor_only_backend_enabled():
            # The resource bank releases a block on the first downstream dequeue.
            raise NotImplementedError(
                "Replicated splits do not yet support the actor-only Data backend"
            )
        self.batch_readers: Optional[Set[int]] = None
        self.consumers_per_split = consumers_per_split
        super().__init__(
            f"split({n}, equal={equal})",
            [input_op],
            data_context,
            num_output_splits=n * consumers_per_split,
        )
        self._equal = equal
        # Buffer of bundles not yet assigned to output splits.
        self._buffer: HashLinkedQueue = HashLinkedQueue()
        # The outputted bundles with output_split attribute set.
        self._output_queue: FIFOBundleQueue = FIFOBundleQueue()
        # The number of rows output to each output split so far.
        self._num_output: List[int] = [0 for _ in range(n)]
        # The time of the overhead for the output splitter (operator level)
        self._output_splitter_overhead_time = 0

        if locality_hints is not None:
            if n != len(locality_hints):
                raise ValueError(
                    "Locality hints list must have length `n`: "
                    f"len({locality_hints}) != {n}"
                )
        self._locality_hints = locality_hints

        # To optimize locality, we might defer dispatching of the bundles to allow
        # for better node affinity by allowing next receiver to wait for a block
        # with preferred locality (minimizing data movement).
        #
        # However, to guarantee liveness we cap buffering to not exceed
        #
        #   DEFAULT_OUTPUT_SPLITTER_MAX_BUFFERING_FACTOR * N
        #
        # Where N is the number of outputs the sequence is being split into
        if locality_hints:
            self._max_buffer_size = DEFAULT_OUTPUT_SPLITTER_MAX_BUFFERING_FACTOR * n
        else:
            self._max_buffer_size = 0

        self._locality_hits = 0
        self._locality_misses = 0

        # Executor thread only. The split each reconstructed block goes to,
        # keyed by the lineage task whose input was lost.
        self._reconstructed_block_splits: Dict[LineageTaskId, int] = {}

        logger.debug(
            f"OutputSplitter created: {n=}, {equal=}, {locality_hints=}, "
            f"{self._max_buffer_size=}"
        )

    @property
    @override
    def _input_queues(self) -> List["BaseBundleQueue"]:
        return [self._buffer]

    @property
    @override
    def _output_queues(self) -> List["BaseBundleQueue"]:
        return [self._output_queue]

    @override
    def min_num_rows_needed_to_make_progress(self) -> int:
        rows_per_bundle = max(1, self._buffer.num_rows() // max(1, len(self._buffer)))
        locality_rows = math.ceil(self._max_buffer_size) * rows_per_bundle
        equal_rows = self.num_output_splits() * rows_per_bundle if self._equal else 0
        return max(locality_rows, equal_rows)

    def num_outputs_total(self) -> Optional[int]:
        count = self.input_dependencies[0].num_outputs_total()
        return None if count is None else count * self.consumers_per_split

    def num_output_rows_total(self) -> Optional[int]:
        rows = self.input_dependencies[0].num_output_rows_total()
        return None if rows is None else rows * self.consumers_per_split

    def start(
        self,
        options: ExecutionOptions,
        block_ref_counter: "BlockRefCounter",
        lineage_tracker: Optional["LineageTracker"] = None,
        resource_bank: Optional["ResourceBankBase"] = None,
    ) -> None:
        if options.preserve_order:
            # If preserve_order is set, we need to ignore locality hints to ensure determinism.
            self._locality_hints = None
            self._max_buffer_size = 0

        super().start(
            options, block_ref_counter, lineage_tracker, resource_bank=resource_bank
        )

    def maybe_warn_memory_constrained(
        self,
        *,
        object_store_memory_share_per_op: float,
    ) -> None:
        """Warn once if the blocks training workers need to have prefetched can
        take up a large share of an operator's share of the object store.

        Blocks buffered here and in consumers' prefetch stay charged to the
        upstream operators that produced them. If they can take up most of
        what those operators get, the operators can't produce more, and
        ingestion slows down or stalls (for example, while the locality buffer
        waits to fill up).

        Args:
            object_store_memory_share_per_op: The global object store limit
                split evenly across operators eligible for resource allocation,
                in bytes.
        """
        num_inputs = self._metrics.num_inputs_received
        if not num_inputs:
            # The bundle size isn't known yet.
            return
        avg_bundle_bytes = self._metrics.bytes_inputs_received / num_inputs
        # Colocated replicas can prefetch the same block. Count one distinct
        # bundle per logical split for the minimum at prefetch_batches=1.
        required_bytes = (
            self._max_buffer_size + len(self._num_output)
        ) * avg_bundle_bytes
        if required_bytes < (
            MEMORY_CONSTRAINED_WARNING_FRACTION * object_store_memory_share_per_op
        ):
            return
        if not log_once("output_splitter_memory_constrained"):
            return
        logger.warning(
            "Training ingest object store memory requirements may exceed the "
            "amount allotted by Ray Data: at least "
            f"{memory_string(required_bytes)} of blocks need to be generated and "
            "held in the object store for training workers to prefetch, while the "
            "last operator producing data only gets about "
            f"{memory_string(object_store_memory_share_per_op)} of object store "
            "memory budget. This large memory requirement may trigger Ray Data "
            "budget backpressure, causing training ingestion to slow down or "
            "stall. To fix this, either:\n"
            "  - Increase the available object store memory: add nodes or use "
            "larger ones, or increase the "
            "`RAY_DEFAULT_OBJECT_STORE_MEMORY_PROPORTION` environment variable "
            "when starting the Ray cluster.\n"
            "  - Reduce training-side buffering: lower `prefetch_batches` in your "
            "`iter_batches` call and/or disable shard locality by setting "
            "`DataConfig(enable_shard_locality=False)`."
        )

    def throttling_disabled(self) -> bool:
        """Disables resource-based throttling.

        It doesn't make sense to throttle the inputs to this operator, since all that
        would do is lower the buffer size and prevent us from emitting outputs /
        reduce the locality hit rate.
        """
        return True

    def has_next(self) -> bool:
        return self._output_queue.has_next()

    def _get_next_inner(self) -> RefBundle:
        output = self._output_queue.get_next()
        self._metrics.on_output_dequeued(output)
        return output

    def get_stats(self) -> StatsDict:
        return {"split": []}  # TODO(ekl) add split metrics?

    def _extra_metrics(self) -> Dict[str, Any]:
        stats = {}
        for i, num in enumerate(self._num_output):
            stats[f"num_output_{i}"] = num
        stats["output_splitter_overhead_time"] = self._output_splitter_overhead_time
        return stats

    def route_reconstructed_block_to_split(
        self, lineage_task_id: LineageTaskId, output_split_idx: int
    ) -> None:
        """Send the block reconstructed for an external consumer task to the
        split that received the original block before it was lost. Executor
        thread only.

        Args:
            lineage_task_id: The external task whose input was lost. The
                reconstructed block carries it on its ``reconstruction_stamp``.
            output_split_idx: The split that received the original block.
        """
        self._reconstructed_block_splits[lineage_task_id] = output_split_idx

    def _add_input_inner(self, bundle, input_index) -> None:
        num_rows = bundle.num_rows()
        if num_rows is None:
            raise ValueError("OutputSplitter requires bundles with known row count")
        if self._route_to_lost_input_split(bundle):
            return
        if (
            num_rows == 0
            and self.batch_readers
            and all(b.metadata.num_rows == 0 for b in bundle.blocks)
        ):
            if len(self.batch_readers) == self.num_output_splits():
                return
            if (
                self._equal
                and not self._locality_hints
                and self._buffer
                and self._select_next_output_index() == 0
                and all(
                    i in self.batch_readers
                    for i in range(self.consumers_per_split, self.num_output_splits())
                )
            ):
                # Giving the blocked FIFO head to split 0 leaves too few earlier
                # rows to equalize it again before this empty bundle. At EOF
                # split 0's allocation fits entirely within the blocked head.
                return
        self._buffer.add(bundle)
        self._metrics.on_input_queued(bundle, input_index=0)
        # Try dispatch buffered bundles
        self._try_dispatch_bundles()

    def _route_to_lost_input_split(self, bundle: RefBundle) -> bool:
        """Send a reconstructed block straight to the split that received
        the original block before it was lost. Returns whether or not it was
        routed.

        The lost rows were already counted for that split, so the bundle skips
        the buffer and the row counts. Counting them again, or sending them to
        another split, would break an equal split's row counts.
        """
        stamp = bundle.reconstruction_stamp
        if stamp is None:
            return False
        output_split_idx = self._reconstructed_block_splits.pop(
            stamp.lineage_task_id, None
        )
        if output_split_idx is None:
            # No split was recorded for the lost input. Dispatch it like any
            # other input.
            return False
        bundle = replace(bundle, output_split_idx=output_split_idx)
        self._output_queue.add(bundle)
        self._metrics.on_output_queued(bundle)
        return True

    def all_inputs_done(self) -> None:
        super().all_inputs_done()

        # First, attempt to dispatch bundles based on the locality preferences
        # (if configured)
        if self._locality_hints:
            # NOTE: If equal distribution is not requested, we will force
            #       the dispatching
            self._try_dispatch_bundles(force=not self._equal)

            if not self._equal:
                assert not self._buffer, "All bundles should have been dispatched"
                return

        if not self._buffer:
            return

        # Otherwise:
        # Need to finalize distribution of buffered data to output splits.
        buffer_size = self._buffer.num_rows()
        max_n = max(self._num_output)

        # First calculate the min rows to add per output to equalize them.
        allocation = [max_n - n for n in self._num_output]
        remainder = buffer_size - sum(allocation)
        # Invariant: buffer should always be large enough to equalize.
        assert remainder >= 0, (remainder, buffer_size, allocation)

        # Equally distribute remaining rows in buffer to outputs.
        x = remainder // len(allocation)
        allocation = [a + x for a in allocation]

        # Execute the split.
        for i, count in enumerate(allocation):
            bundles = self._split_from_buffer(count)
            for b in bundles:
                self._enqueue_for_consumers(b, i)
        # Drain truncated remainder through the metrics layer.
        # A bare self._buffer.clear() would bypass on_input_dequeued,
        # orphaning RefBundle references in _metrics._internal_inqueues
        # that pin ObjectRefs in the object store.
        self.clear_internal_input_queue()

    def progress_str(self) -> str:
        if self._locality_hints:
            return locality_string(self._locality_hits, self._locality_misses)
        else:
            return "[locality disabled]"

    def _try_dispatch_bundles(self, force: bool = False) -> None:
        start_time = time.perf_counter()

        # Currently, there are 2 modes of operation when dispatching
        # accumulated bundles:
        #
        #   1. Best-effort: we do a single pass over the whole buffer
        #      and try to dispatch all bundles either
        #
        #      a) Based on their locality (if feasible)
        #      b) Longest-waiting if buffer exceeds max-size threshold
        #
        #   2. Mandatory: when whole buffer has to be dispatched (for ex,
        #      upon completion of the dataset execution)
        #
        for _ in range(len(self._buffer)):
            # Get target output index of the next receiver
            target_output_index = self._select_next_output_index()
            # Look up preferred bundle
            preferred_bundle = self._find_preferred_bundle(target_output_index)

            if preferred_bundle:
                target_bundle = preferred_bundle
            elif len(self._buffer) >= self._max_buffer_size or force:
                # If we're not able to find a preferred bundle and buffer size is above
                # the cap, we pop the longest awaiting and pass to the next receiver
                target_bundle = self._buffer.peek_next()
                assert target_bundle is not None
            else:
                # Provided that we weren't able to either locate preferred bundle
                # or dequeue the head one, we bail out from iteration
                break

            # In case, when we can't safely dispatch (to avoid violating distribution
            # requirements), short-circuit
            if not self._can_safely_dispatch(
                target_output_index, target_bundle.num_rows()
            ):
                break

            # Pop preferred bundle from the buffer
            self._buffer.remove(target_bundle)
            self._metrics.on_input_dequeued(target_bundle, input_index=0)

            self._num_output[target_output_index] += target_bundle.num_rows()
            self._enqueue_for_consumers(target_bundle, target_output_index)

            if self._locality_hints:
                if preferred_bundle:
                    self._locality_hits += 1
                else:
                    self._locality_misses += 1

        self._output_splitter_overhead_time += time.perf_counter() - start_time

    def _enqueue_for_consumers(self, bundle: RefBundle, split_idx: int) -> None:
        first = split_idx * self.consumers_per_split
        # Both batchers discard empty blocks. Exact block consumers, including
        # materialize(), need the original references and per-block schemas.
        batch_bundle = bundle
        if self.batch_readers and any(b.metadata.num_rows == 0 for b in bundle.blocks):
            slices = bundle.slices
            assert slices is not None  # RefBundle normalizes full-block slices.
            keep = [i for i, b in enumerate(bundle.blocks) if b.metadata.num_rows != 0]
            batch_bundle = (
                replace(
                    bundle,
                    blocks=tuple(bundle.blocks[i] for i in keep),
                    slices=tuple(slices[i] for i in keep),
                    _cached_object_meta=None,
                    _cached_preferred_locations=None,
                )
                if keep
                else None
            )
        for idx in range(first, first + self.consumers_per_split):
            delivery = (
                batch_bundle
                if self.batch_readers and idx in self.batch_readers
                else bundle
            )
            if delivery is None:
                continue
            out = replace(
                delivery,
                output_split_idx=idx,
                owns_blocks=bundle.owns_blocks and self.consumers_per_split == 1,
            )
            self._output_queue.add(out)
            self._metrics.on_output_queued(out)

    def _select_next_output_index(self) -> int:
        # Greedily dispatch to the consumer with the least data so far.
        i, _ = min(enumerate(self._num_output), key=lambda t: t[1])
        return i

    def _find_preferred_bundle(self, target_output_index: int) -> Optional[RefBundle]:
        if self._locality_hints:
            preferred_loc = self._locality_hints[target_output_index]

            # TODO make this more efficient (adding inverse hash-map)
            for bundle in self._buffer:
                if preferred_loc in self._get_locations(bundle):
                    return bundle

        return None

    def _can_safely_dispatch(self, target_index: int, target_num_rows: int) -> bool:
        if not self._equal:
            # If not in equals mode, dispatch away with no buffer requirements.
            return True

        # Simulate dispatching a bundle to the target receiver
        output_distribution = self._num_output.copy()
        output_distribution[target_index] += target_num_rows
        buffer_requirement = self._calculate_buffer_requirement(output_distribution)
        # Subtract target bundle size from the projected buffer
        buffer_size = self._buffer.num_rows() - target_num_rows
        # Check if we have enough rows LEFT after dispatching to equalize.
        return buffer_size >= buffer_requirement

    def _calculate_buffer_requirement(self, output_distribution: List[int]) -> int:
        # Calculate the new number of rows that we'd need to equalize the row
        # distribution after the bundle dispatch.
        max_n = max(output_distribution)
        return sum([max_n - n for n in output_distribution])

    def _split_from_buffer(self, nrow: int) -> List[RefBundle]:
        output = []
        acc = 0
        label_selector = self.data_context.execution_options.label_selector
        while acc < nrow:
            b = self._buffer.get_next()
            self._metrics.on_input_dequeued(b, input_index=0)
            if acc + b.num_rows() <= nrow:
                output.append(b)
                acc += b.num_rows()
            else:
                input_refs = {entry.ref for entry in b.blocks}
                left, right = _split(b, nrow - acc, label_selector)
                output_refs = {
                    entry.ref for part in (left, right) for entry in part.blocks
                }
                # Only register genuinely new blocks created by _split_block.
                for part in (left, right):
                    for entry in part.blocks:
                        if entry.ref not in input_refs:
                            self._block_ref_counter.on_block_produced(
                                entry.ref,
                                entry.metadata.size_bytes or 0,
                                self.id,
                            )
                            if self._resource_bank is not None:
                                self._resource_bank.on_new_output(
                                    op=self,
                                    ref=entry.ref,
                                    bm=entry.metadata,
                                )
                # Withdraw the replaced original so live accounting does not leak.
                if self._resource_bank is not None:
                    for ref in input_refs - output_refs:
                        self._resource_bank.on_block_consumed(input_ref=ref)
                output.append(left)
                acc += left.num_rows()
                self._buffer.add(right)
                self._metrics.on_input_queued(right, input_index=0)
                assert acc == nrow, (acc, nrow)

        assert sum(b.num_rows() for b in output) == nrow, (acc, nrow)
        return output

    @staticmethod
    def _get_locations(bundle: RefBundle) -> Collection[NodeIdStr]:
        """Fetches list of node ids holding the objects of the given bundle.

        This method may be overridden for testing.

        Args:
            bundle: The ``RefBundle`` whose object locations to look up.

        Returns:
            A list of node ids where the objects in the bundle are located
        """
        preferred_locations = bundle.get_preferred_object_locations()

        return preferred_locations.keys()


def _split(
    bundle: RefBundle,
    left_size: int,
    label_selector: Optional[Dict[str, str]] = None,
) -> Tuple[RefBundle, RefBundle]:
    left_blocks, left_meta = [], []
    right_blocks, right_meta = [], []
    acc = 0
    for entry in bundle.blocks:
        b = entry.ref
        m = entry.metadata
        if acc >= left_size:
            right_blocks.append(b)
            right_meta.append(m)
        elif acc + m.num_rows <= left_size:
            left_blocks.append(b)
            left_meta.append(m)
            acc += m.num_rows
        else:
            # Trouble case: split it up. The pieces are new objects, so their
            # metadata (including node_id) comes back from the worker that
            # created them rather than being copied off the source block.
            lb, rb, lm, rm = _split_block(b, m, left_size - acc, label_selector)
            left_meta.append(lm)
            right_meta.append(rm)
            left_blocks.append(lb)
            right_blocks.append(rb)
            acc += lm.num_rows
            assert acc == left_size
    left = RefBundle(
        [BlockEntry(b, m) for b, m in zip(left_blocks, left_meta)],
        owns_blocks=bundle.owns_blocks,
        schema=bundle.schema,
    )
    right = RefBundle(
        [BlockEntry(b, m) for b, m in zip(right_blocks, right_meta)],
        owns_blocks=bundle.owns_blocks,
        schema=bundle.schema,
    )
    assert left.num_rows() == left_size
    assert left.num_rows() + right.num_rows() == bundle.num_rows()
    return left, right


def _split_meta(
    m: BlockMetadata, left_size: int, node_id: str
) -> Tuple[BlockMetadata, BlockMetadata]:
    """Row and byte estimates for the two pieces of a split block.

    ``node_id`` is the node the pieces were created on. Both pieces are new
    objects, so they share that node rather than the source block's node.
    ``exec_stats`` stays unset: the pieces were not produced by the upstream
    task.
    """
    left_bytes = int(math.floor(m.size_bytes * (left_size / m.num_rows)))
    left = BlockMetadata(
        num_rows=left_size,
        size_bytes=left_bytes,
        input_files=m.input_files,
        exec_stats=None,
        node_id=node_id,
    )
    right = BlockMetadata(
        num_rows=m.num_rows - left_size,
        size_bytes=m.size_bytes - left_bytes,
        input_files=m.input_files,
        exec_stats=None,
        node_id=node_id,
    )
    return left, right


def _split_block(
    b: ObjectRef[Block],
    metadata: BlockMetadata,
    left_size: int,
    label_selector: Optional[Dict[str, str]] = None,
) -> Tuple[ObjectRef[Block], ObjectRef[Block], BlockMetadata, BlockMetadata]:
    split_single_block = cached_remote_fn(_split_single_block)
    options: Dict[str, Any] = {"num_cpus": 0, "num_returns": 4}
    if label_selector:
        options["label_selector"] = label_selector
    left, right, left_meta_ref, right_meta_ref = split_single_block.options(
        **options
    ).remote(b, metadata, left_size)
    left_meta, right_meta = ray.get([left_meta_ref, right_meta_ref])
    return left, right, left_meta, right_meta


def _split_single_block(
    b: Block, metadata: BlockMetadata, left_size: int
) -> Tuple[Block, Block, BlockMetadata, BlockMetadata]:
    acc = BlockAccessor.for_block(b)
    left = acc.slice(0, left_size)
    right = acc.slice(left_size, acc.num_rows())
    assert BlockAccessor.for_block(left).num_rows() == left_size
    assert BlockAccessor.for_block(right).num_rows() == (acc.num_rows() - left_size)
    # Both slices are new objects on this worker. The task is not pinned to
    # the source block's node, so copying metadata.node_id would charge
    # locality, per-node metrics, remote reads, and ResourceBank accounting
    # to the wrong node. Same reason LimitOperator restamps on the worker.
    node_id = ray.get_runtime_context().get_node_id()
    left_meta, right_meta = _split_meta(metadata, left_size, node_id)
    return left, right, left_meta, right_meta
