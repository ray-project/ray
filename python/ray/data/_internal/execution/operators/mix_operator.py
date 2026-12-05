import math
import numbers
from fractions import Fraction
from typing import List, Optional, Union, cast

import numpy as np
from typing_extensions import override

import ray
from ray.data._internal.execution.bundle_queue import BaseBundleQueue, FIFOBundleQueue
from ray.data._internal.execution.interfaces import (
    BlockEntry,
    PhysicalOperator,
    RefBundle,
)
from ray.data._internal.execution.operators.base_physical_operator import (
    InternalQueueOperatorMixin,
    NAryOperator,
)
from ray.data._internal.logical.operators.n_ary_operator import (
    MixStoppingCondition,
    estimate_num_mix_outputs,
)
from ray.data._internal.stats import StatsDict
from ray.data._internal.utils.transform_pyarrow import _create_empty_table
from ray.data.block import Block, BlockAccessor, Schema, _is_empty_schema
from ray.data.context import DataContext
from ray.types import ObjectRef


class MixOperator(InternalQueueOperatorMixin, NAryOperator):
    """An operator that interleaves blocks from multiple input operators
    into a single output stream, respecting target row ratios specified
    by weights.

    Tracks cumulative row counts per input and always pulls from whichever
    input has fallen furthest behind its target ratio. This ensures the
    output row ratio converges to the target weights regardless of input
    block size variance. STOP_ON_SHORTEST stops when the next selected input
    is exhausted, or any input is known to be empty. It waits for at least
    one row from every input before emitting data.
    """

    def __init__(
        self,
        data_context: DataContext,
        *input_ops: PhysicalOperator,
        weights: List[float],
        stopping_condition: MixStoppingCondition = MixStoppingCondition.STOP_ON_SHORTEST,
        input_schemas: Optional[List[Optional[Schema]]] = None,
    ):
        assert len(input_ops) >= 1
        assert len(weights) == len(input_ops)
        if any(w <= 0 for w in weights):
            raise ValueError("Weights must be positive.")

        total_weight = sum(weights)
        self._weights: List[float] = [w / total_weight for w in weights]
        self._exact_weights: Optional[List[Fraction]] = None
        if all(
            isinstance(w, (numbers.Integral, Fraction)) or math.isfinite(w)
            for w in weights
        ):
            # Preserve decimal float weights and rational weights exactly so
            # rounding cannot change deficit ties, even at large row counts.
            # Stringify NumPy floats before widening them to Python floats;
            # float32(0.7), for example, should retain the decimal weight 0.7.
            exact_weights = [
                (Fraction(int(w)) if isinstance(w, numbers.Integral) else Fraction(w))
                if isinstance(w, (numbers.Integral, Fraction))
                else Fraction(str(w) if isinstance(w, np.floating) else str(float(w)))
                for w in weights
            ]
            exact_total = sum(exact_weights)
            self._exact_weights = [w / exact_total for w in exact_weights]

        self._stopping_condition = stopping_condition
        # A completed input such as limit(0) may never deliver a bundle. Keep
        # its plan-time schema so an empty result still has typed columns.
        self._input_schemas: List[Optional[Schema]] = (
            list(input_schemas)
            if input_schemas is not None
            else [None] * len(input_ops)
        )
        assert len(self._input_schemas) == len(input_ops)

        self._input_buffers: List[BaseBundleQueue] = [
            FIFOBundleQueue() for _ in range(len(input_ops))
        ]
        self._output_buffer: BaseBundleQueue = FIFOBundleQueue()

        # Cumulative rows output per input, used for deficit calculation.
        self._rows_seen: List[int] = [0] * len(input_ops)
        self._input_done_flags: List[bool] = [False] * len(input_ops)
        self._stopped: bool = False

        self._stats: StatsDict = {"Mix": []}

        input_names = ", ".join([op._name for op in input_ops])
        weights_str = [round(w, 2) for w in self._weights]
        name = f"Mix({input_names}, weights={weights_str})"
        super().__init__(data_context, *input_ops, name=name)

    # ------------------------------------------------------------------
    # InternalQueueOperatorMixin interface
    # ------------------------------------------------------------------

    @property
    @override
    def _input_queues(self) -> List[BaseBundleQueue]:
        return self._input_buffers

    @property
    @override
    def _output_queues(self) -> List[BaseBundleQueue]:
        return [self._output_buffer]

    @override
    def clear_internal_input_queue(self) -> None:
        for i, queue in enumerate(self._input_buffers):
            while queue.has_next():
                bundle = queue.get_next()
                self._metrics.on_input_dequeued(bundle, input_index=i)

    @override
    def clear_internal_output_queue(self) -> None:
        while self._output_buffer.has_next():
            bundle = self._output_buffer.get_next()
            self._metrics.on_output_dequeued(bundle)

    # ------------------------------------------------------------------
    # PhysicalOperator interface
    # ------------------------------------------------------------------

    @override
    def mark_execution_finished(self) -> None:
        # Override InternalQueueOperatorMixin's version to preserve the
        # output buffer for draining.
        PhysicalOperator.mark_execution_finished(self)
        self.clear_internal_input_queue()

    @override
    def _add_input_inner(self, refs: RefBundle, input_index: int) -> None:
        assert not self.has_completed()
        assert 0 <= input_index < len(self._input_dependencies), input_index
        if self._stopped:
            return
        if self._stopping_condition == MixStoppingCondition.STOP_ON_SHORTEST:
            # Queue totals treat unknown row counts as zero. Validate before
            # buffering so they can't be mistaken for a completed empty input.
            assert refs.num_rows() is not None, "MixOperator requires known row counts"
            if not _is_empty_schema(refs.schema):
                self._input_schemas[input_index] = refs.schema
        self._input_buffers[input_index].add(refs)
        self._metrics.on_input_queued(refs, input_index=input_index)
        self._try_output()

    @override
    def input_done(self, input_index: int) -> None:
        self._input_done_flags[input_index] = True
        self._try_output()

    @override
    def all_inputs_done(self) -> None:
        super().all_inputs_done()
        self._try_output()

    @override
    def has_next(self) -> bool:
        return len(self._output_buffer) > 0

    @override
    def _get_next_inner(self) -> RefBundle:
        refs = self._output_buffer.get_next()
        self._metrics.on_output_dequeued(refs)
        return refs

    @override
    def num_outputs_total(self) -> Optional[int]:
        if self._stopping_condition == MixStoppingCondition.STOP_ON_SHORTEST:
            # Can't accurately estimate output block count because weights
            # control row ratios, not block ratios. With non-uniform block
            # sizes, the block count doesn't follow the weight distribution.
            return None

        return estimate_num_mix_outputs(
            [op.num_outputs_total() for op in self.input_dependencies],
            self._weights,
            self._stopping_condition,
        )

    @override
    def num_output_rows_total(self) -> Optional[int]:
        return estimate_num_mix_outputs(
            [op.num_output_rows_total() for op in self.input_dependencies],
            self._weights,
            self._stopping_condition,
        )

    @override
    def get_stats(self) -> StatsDict:
        return self._stats

    @override
    def throttling_disabled(self) -> bool:
        return True

    # ------------------------------------------------------------------
    # Output selection
    # ------------------------------------------------------------------

    def _preserve_empty_output(self, input_index: int) -> None:
        """Keep a typed empty block, including when the empty input sent no blocks."""
        if self._output_buffer.has_next():
            return

        queue = self._input_buffers[input_index]
        bundle = None
        if queue.has_next():
            bundle = queue.get_next()
            self._metrics.on_input_dequeued(bundle, input_index=input_index)

        if bundle is None or _is_empty_schema(bundle.schema):
            schema = self._input_schemas[input_index]
            if _is_empty_schema(schema):
                # Dataset.mix requires matching input schemas. Use another
                # known input schema when the empty input has none.
                schema = next(
                    (s for s in self._input_schemas if not _is_empty_schema(s)), None
                )
            if schema is not None:
                import pandas as pd
                import pyarrow as pa

                if isinstance(schema, pa.Schema):
                    block = _create_empty_table(schema)
                else:
                    block = pd.DataFrame(
                        {
                            name: pd.Series(dtype=dtype)
                            for name, dtype in zip(schema.names, schema.types)
                        }
                    )
                metadata = BlockAccessor.for_block(block).get_metadata()
                block_ref = ray.put(block)
                self._block_ref_counter.on_block_produced(
                    block_ref, metadata.size_bytes or 0, self.id
                )
                ref = cast(ObjectRef[Block], block_ref)
                if self._resource_bank is not None:
                    self._resource_bank.on_new_output(op=self, ref=ref, bm=metadata)
                bundle = RefBundle(
                    (BlockEntry(ref, metadata),), schema=schema, owns_blocks=True
                )

        if bundle is not None:
            self._output_buffer.add(bundle)
            self._metrics.on_output_queued(bundle)

    def _is_input_exhausted(self, index: int) -> bool:
        """An input is exhausted when it's done and its buffer is empty."""
        return (
            self._input_done_flags[index] and not self._input_buffers[index].has_next()
        )

    def _select_most_behind_input(self, *, skip_exhausted: bool) -> int:
        """Select which input to pull from next.

        Returns the index of the input that has fallen furthest
        behind its target row ratio. Ties are broken by weight (prefer higher),
        then by index. If skip_exhausted is True, exhausted inputs are excluded.
        Returns -1 if no eligible input remains.
        """
        total = sum(self._rows_seen)
        best_index = -1
        most_behind: Union[float, Fraction] = float("-inf")
        best_weight: Union[float, Fraction] = -1.0
        weights = self._exact_weights or self._weights

        for i in range(len(self._input_buffers)):
            if skip_exhausted and self._is_input_exhausted(i):
                continue
            # How far behind this input is: positive means underrepresented.
            gap = weights[i] * total - self._rows_seen[i]
            # Tie-break by weight.
            if gap > most_behind or (gap == most_behind and weights[i] > best_weight):
                most_behind = gap
                best_weight = weights[i]
                best_index = i

        return best_index

    def _try_output(self) -> None:
        """Move blocks from input buffers to the output buffer.

        On each iteration, selects the input furthest behind its target ratio.
        If that input has blocks, one is moved to the output. If not, we wait
        rather than pulling from a different input — this keeps the output
        deterministic regardless of block arrival timing.
        STOP_ON_SHORTEST includes exhausted inputs in selection and stops when
        one is selected; known empty inputs stop the mix immediately. Until
        every input has delivered a row, no data can be emitted safely.
        """
        if self._stopped:
            return

        while True:
            if self._stopping_condition == MixStoppingCondition.STOP_ON_SHORTEST:
                all_inputs_nonempty = True
                for i, queue in enumerate(self._input_buffers):
                    if self._rows_seen[i] == 0 and queue.num_rows() == 0:
                        if not self._input_done_flags[i]:
                            # Empty bundles don't prove the input is empty.
                            # Keep accepting inputs until rows or completion
                            # arrive, even if another input is ready to emit.
                            all_inputs_nonempty = False
                            continue
                        self._preserve_empty_output(i)
                        self._stopped = True
                        self.mark_execution_finished()
                        return
                if not all_inputs_nonempty:
                    return
            elif self._stopping_condition != MixStoppingCondition.STOP_ON_LONGEST_DROP:
                raise ValueError(
                    f"Unknown stopping condition: {self._stopping_condition}"
                )

            best_index = self._select_most_behind_input(
                skip_exhausted=(
                    self._stopping_condition
                    == MixStoppingCondition.STOP_ON_LONGEST_DROP
                )
            )
            if best_index == -1:
                return

            if self._is_input_exhausted(best_index):
                self._stopped = True
                self.mark_execution_finished()
                return

            if not self._input_buffers[best_index].has_next():
                # Selected input has no blocks yet — wait rather than
                # pulling from a lower-deficit input.
                return

            # Move one block from the selected input to the output buffer.
            bundle = self._input_buffers[best_index].get_next()
            self._metrics.on_input_dequeued(bundle, input_index=best_index)

            num_rows = bundle.num_rows()
            assert num_rows is not None
            self._rows_seen[best_index] += num_rows

            self._output_buffer.add(bundle)
            self._metrics.on_output_queued(bundle)
