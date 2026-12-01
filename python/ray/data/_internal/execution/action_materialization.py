"""Coordinate two-stage materialization within a single Dataset action."""

import logging
import math
import threading
import time
from contextlib import AbstractContextManager
from dataclasses import replace
from typing import TYPE_CHECKING, Dict, List, Optional

from ray.data._internal.execution.dataset_state import DatasetState
from ray.data._internal.execution.execution_callback import ExecutionCallback
from ray.data._internal.execution.execution_flags import actor_only_backend_enabled
from ray.data._internal.execution.interfaces import OutputIterator, RefBundle
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.resource_manager import ResourceManager
from ray.data._internal.execution.streaming_executor import StreamingExecutor
from ray.data._internal.logical.interfaces import LogicalPlan, PhysicalPlan
from ray.data._internal.logical.operators import InputData
from ray.data._internal.logical.optimizers import get_execution_plan
from ray.data._internal.logical.rules import ReuseMaterializedSubplan
from ray.data._internal.logical.rules.reuse_materialized_subplan import (
    select_shared_subplan,
    validate_shared_subplan,
)
from ray.data._internal.memory_tracing import (
    SharedAllocationLease,
    release_allocations,
    retain_allocation,
)
from ray.data._internal.stats import (
    DatasetStats,
    ExecutionStatsContext,
    create_materialization_stats,
    report_failed_action,
)
from ray.data.context import DataContext
from ray.exceptions import AuthenticationError
from ray.types import ObjectRef

if TYPE_CHECKING:
    from ray.data.block import Schema

logger = logging.getLogger(__name__)


class _RetainedInputs:
    """Own one materialization's blocks and branch-local input descriptors."""

    def __init__(
        self, max_bytes: int, max_metadata_entries: int, num_readers: int
    ) -> None:
        self.bundles: List[RefBundle] = []
        self.blocks: Dict[ObjectRef, int] = {}
        self.logical_inputs: List[InputData] = []
        self.physical_inputs: List[InputDataBuffer] = []
        self.size_bytes = 0
        self.metadata_entries = 2 * num_readers
        self._max_bytes = max_bytes
        self._max_metadata_entries = max_metadata_entries
        self._num_readers = num_readers

    def add(self, bundle: RefBundle) -> None:
        additions = {}
        for entry in bundle.blocks:
            size = entry.metadata.size_bytes
            if size is None or size < 0:
                raise ValueError("Action CSE requires known non-negative block sizes")
            additions[entry.ref] = max(
                additions.get(entry.ref, self.blocks.get(entry.ref, 0)), size
            )
        retained_bytes = self.size_bytes + sum(
            size - self.blocks.get(ref, 0) for ref, size in additions.items()
        )
        # Include the canonical list, per-reader descriptors, and buffer list copies.
        entries = (1 + len(bundle.blocks)) * (1 + self._num_readers)
        entries += 2 * self._num_readers
        if retained_bytes > self._max_bytes:
            raise RuntimeError(
                f"Action CSE retained byte limit exceeded: {retained_bytes} > "
                f"{self._max_bytes}"
            )
        if self.metadata_entries + entries > self._max_metadata_entries:
            raise RuntimeError("Action CSE retained metadata limit exceeded")
        for ref, size in additions.items():
            if ref not in self.blocks:
                retain_allocation(ref)
            self.blocks[ref] = size
        self.bundles.append(bundle)
        self.size_bytes = retained_bytes
        self.metadata_entries += entries

    def reader_bundles(self) -> List[RefBundle]:
        return [
            replace(
                bundle,
                owns_blocks=False,
                _shared_allocation_leases=(
                    *bundle._shared_allocation_leases,
                    SharedAllocationLease(bundle.block_refs),
                ),
            )
            for bundle in self.bundles
        ]

    def bind(self, plan: PhysicalPlan) -> None:
        previous = self.logical_inputs
        current = []
        for op, logical_op in plan.op_map.items():
            if not isinstance(op, InputDataBuffer):
                continue
            if (
                not any(
                    entry.ref in self.blocks
                    for bundle in getattr(op, "_input_data", ())
                    for entry in bundle.blocks
                )
                and logical_op not in previous
            ):
                continue
            self.physical_inputs.append(op)
            if not isinstance(logical_op, InputData):
                raise ValueError("Action CSE requires retained InputData endpoints")
            if logical_op not in current:
                current.append(logical_op)
        active_lists = {id(source.input_data) for source in current}
        for source in previous:
            if id(source.input_data) not in active_lists:
                source.input_data.clear()
        self.logical_inputs = current
        actual_entries = (
            sum(1 + len(bundle.blocks) for bundle in self.bundles)
            + sum(
                1 + len(bundle.blocks)
                for source in current
                for bundle in source.input_data
            )
            + sum(len(buffer._input_data) for buffer in self.physical_inputs)
            + 2 * (len(current) + len(self.physical_inputs))
        )
        self.metadata_entries = max(self.metadata_entries, actual_entries)
        if self.metadata_entries > self._max_metadata_entries:
            raise RuntimeError("Action CSE retained metadata limit exceeded")

    def close(self) -> None:
        for source in self.logical_inputs:
            source.input_data.clear()
        for buffer in self.physical_inputs:
            buffer._input_data.clear()
        self.logical_inputs.clear()
        self.physical_inputs.clear()
        self.bundles.clear()
        self.size_bytes = 0
        self.metadata_entries = 0
        blocks = self.blocks
        self.blocks = {}
        release_allocations(blocks, "RetainedInputs.close")


class ActionMaterializationExecution(AbstractContextManager):
    """Own one action's preparation and consumer executions without scheduling."""

    def __init__(
        self,
        data_context: DataContext,
        dataset_id: str,
        consumer_executor: StreamingExecutor,
    ) -> None:
        self.consumer_executor = consumer_executor
        self.retained_inputs: Optional[_RetainedInputs] = None
        self._data_context = data_context.copy()
        self._dataset_id = dataset_id
        self._active_executor = consumer_executor
        self._preparation_executor: Optional[StreamingExecutor] = None
        self._initial_stats: Optional[DatasetStats] = None
        self._final_stats: Optional[DatasetStats] = None
        self._action_start_time: Optional[float] = None
        self._materialization_stats: Optional[DatasetStats] = None
        self._lock = threading.RLock()
        self._closed = False
        self._shutdown_finished = threading.Event()
        self._shutdown_thread_id: Optional[int] = None

    def execute(
        self,
        plan: LogicalPlan,
        initial_stats: DatasetStats,
        preserve_order: bool = False,
    ) -> OutputIterator:
        self._initial_stats = initial_stats
        action_start = time.perf_counter()
        action_start_wall = time.time()
        ordered = preserve_order or plan.require_preserve_order()
        self._data_context.execution_options.preserve_order |= ordered
        preparation = None
        try:
            self._validate_config()
            max_bytes = self._retention_limit() if self._can_materialize(plan) else 0
            max_entries = self._data_context._plan_dag_cse_max_metadata_entries
            candidate = select_shared_subplan(
                plan, max_bytes=max_bytes, max_reader_edges=max_entries // 2
            )
            if candidate is None:
                return self._execute_consumer(plan, initial_stats, ordered)

            self._action_start_time = action_start
            producer_logical_plan = LogicalPlan(
                candidate.producer, self._data_context.copy()
            )
            producer_logical_plan.context.enable_stats_summary_collection = False
            producer_logical_plan.context.enable_auto_log_stats = False
            producer_plan, callbacks = get_execution_plan(producer_logical_plan)
            reason = validate_shared_subplan(
                producer_logical_plan.dag, producer_logical_plan.context
            )
            if reason:
                logger.info("Action CSE cloned rewritten producer: %s", reason)
                return self._execute_consumer(plan, initial_stats, ordered)

            preparation = StreamingExecutor(
                producer_logical_plan.context, self._dataset_id
            )
            with self._lock:
                self._check_open()
                self._preparation_executor = preparation
                self._active_executor = preparation
                self.retained_inputs = _RetainedInputs(
                    max_bytes, max_entries, candidate.num_edges
                )
                bundles = preparation.execute(
                    producer_plan.dag,
                    initial_stats=initial_stats,
                    callbacks=callbacks,
                    preserve_order=ordered,
                    stats_context=ExecutionStatsContext(
                        phase="preparation",
                        operator_id_prefix="preparation:",
                        start_time=action_start_wall,
                        is_final_phase=False,
                    ),
                )
            logger.info(
                "Action CSE preparing %s for %d consumer edges",
                type(candidate.producer).__name__,
                candidate.num_edges,
            )
            for bundle in bundles:
                with self._lock:
                    self._check_open()
                    self.retained_inputs.add(bundle)
            preparation.shutdown(force=True)

            with self._lock:
                self._check_open()
                retained = self.retained_inputs
                if retained.size_bytes > self._retention_limit():
                    raise RuntimeError(
                        "Action CSE retained input exceeds consumer working headroom"
                    )
                preparation_end = time.time()
                preparation_end_monotonic = time.perf_counter()
                rewrite = ReuseMaterializedSubplan(
                    candidate.producer, retained.reader_bundles()
                )
                consumer_logical_plan = rewrite.apply(
                    LogicalPlan(plan.dag, self._data_context)
                )
                retained.logical_inputs = rewrite.inputs

            consumer_plan, callbacks = get_execution_plan(consumer_logical_plan)
            with self._lock:
                self._check_open()
                retained.bind(consumer_plan)
                (
                    self._materialization_stats,
                    stats_context,
                ) = create_materialization_stats(
                    preparation.get_stats(),
                    preparation.get_stats_snapshot(),
                    action_start_time=action_start,
                    action_start_wall_time=action_start_wall,
                    preparation_end_time=preparation_end,
                    preparation_end_monotonic=preparation_end_monotonic,
                    retained_bytes=retained.size_bytes,
                    metadata_entries=retained.metadata_entries,
                    reader_edges=candidate.num_edges,
                    materialized_rows=sum(
                        bundle.num_rows() or 0 for bundle in retained.bundles
                    ),
                    reader_ids=[op.id for op in retained.physical_inputs],
                )
                callbacks.insert(0, _RetainedInputsCleanup(self))
                self._active_executor = self.consumer_executor
                logger.info("Action CSE starting consumer execution after preparation")
                output = self.consumer_executor.execute(
                    consumer_plan.dag,
                    initial_stats=self._materialization_stats,
                    callbacks=callbacks,
                    preserve_order=ordered,
                    retained_input_blocks=retained.blocks,
                    max_retained_input_fraction=(
                        self._data_context._plan_dag_cse_max_retained_fraction
                    ),
                    stats_context=stats_context,
                )
                self._preparation_executor = None
                return _ActionOutputIterator(output, self)
        except BaseException as error:
            self._shutdown_after_error(error, force=True)
            raise
        finally:
            if preparation is not None:
                preparation.shutdown(force=True)

    def _validate_config(self) -> None:
        for name in (
            "_plan_dag_cse_max_retained_bytes",
            "_plan_dag_cse_max_metadata_entries",
        ):
            value = getattr(self._data_context, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        fraction = self._data_context._plan_dag_cse_max_retained_fraction
        if (
            type(fraction) not in (int, float)
            or not math.isfinite(fraction)
            or not 0 < fraction < 1
        ):
            raise ValueError(
                "_plan_dag_cse_max_retained_fraction must be between 0 and 1"
            )

    def _can_materialize(self, plan: LogicalPlan) -> bool:
        context = plan.context
        return (
            context._enable_plan_dag_cse
            and context.checkpoint_config is None
            and not context.enable_ray_data_reconstruction
            and context.max_errored_blocks == 0
            and not context.execution_options.label_selector
            and not actor_only_backend_enabled()
        )

    def _retention_limit(self) -> int:
        return ResourceManager.get_retained_input_limit(
            self._data_context,
            self._data_context._plan_dag_cse_max_retained_bytes,
            self._data_context._plan_dag_cse_max_retained_fraction,
        )

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("Action CSE execution was cancelled")

    def _shutdown_after_error(self, error: BaseException, force: bool) -> None:
        try:
            self.shutdown(
                force=force,
                exception=error if isinstance(error, Exception) else None,
            )
        except AuthenticationError:
            if isinstance(error, AuthenticationError):
                raise error
            raise
        except Exception:
            logger.debug("Action CSE cleanup failed after an execution error")

    def _execute_consumer(
        self, plan: LogicalPlan, initial_stats: DatasetStats, preserve_order: bool
    ) -> OutputIterator:
        physical_plan, callbacks = get_execution_plan(
            LogicalPlan(plan.dag, self._data_context)
        )
        with self._lock:
            self._check_open()
            self._active_executor = self.consumer_executor
            output = self.consumer_executor.execute(
                physical_plan.dag,
                initial_stats=initial_stats,
                callbacks=callbacks,
                preserve_order=preserve_order,
            )
            return _ActionOutputIterator(output, self)

    def get_output_schema(self) -> Optional["Schema"]:
        return self.consumer_executor.get_output_schema()

    def get_stats(self) -> DatasetStats:
        if self._final_stats is not None:
            return self._final_stats
        if self.consumer_executor.execution_started:
            return self.consumer_executor.get_stats()
        if self._materialization_stats is not None:
            return self._materialization_stats
        if (
            self._preparation_executor is not None
            and self._preparation_executor.execution_started
        ):
            return self._preparation_executor.get_stats()
        return self._initial_stats or DatasetStats(metadata={}, parent=None)

    def shutdown(self, force: bool, exception: Optional[Exception] = None) -> None:
        with self._lock:
            already_closed = self._closed
            if not already_closed:
                self._closed = True
                self._shutdown_thread_id = threading.get_ident()
            active = self._active_executor
        if already_closed:
            if force and self._shutdown_thread_id != threading.get_ident():
                self._shutdown_finished.wait()
                active.shutdown(force=True, exception=exception)
            return
        try:
            try:
                active.shutdown(force, exception)
            finally:
                with self._lock:
                    if self.retained_inputs is not None:
                        self.retained_inputs.close()
                    self.consumer_executor.stats_context.release_completed_resources()
                if self.consumer_executor.execution_started:
                    self.consumer_executor.update_execution_state(
                        DatasetState.FINISHED.name
                        if exception is None
                        else DatasetState.FAILED.name
                    )
                elif active.execution_started:
                    self._final_stats = self.get_stats()
                    active.update_execution_state(DatasetState.FAILED.name)
                    if self._data_context.enable_stats_summary_collection:
                        stats = self.get_stats()
                        assert self._action_start_time is not None
                        report_failed_action(stats, self._action_start_time)
        finally:
            with self._lock:
                self._preparation_executor = None
                self._active_executor = self.consumer_executor
            self._shutdown_finished.set()

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.shutdown(force=True, exception=exc_value)


class _RetainedInputsCleanup(ExecutionCallback):
    def __init__(self, action: ActionMaterializationExecution) -> None:
        self._action = action

    def after_execution_succeeds(self, executor: StreamingExecutor) -> None:
        self._action.shutdown(force=False)

    def after_execution_fails(
        self, executor: StreamingExecutor, error: Exception
    ) -> None:
        self._action.shutdown(force=False, exception=error)


class _ActionOutputIterator(OutputIterator):
    def __init__(
        self, output: OutputIterator, action: ActionMaterializationExecution
    ) -> None:
        self._output = output
        self._action = action

    def get_next(self, output_split_idx: Optional[int] = None) -> RefBundle:
        try:
            return self._output.get_next(output_split_idx)
        except StopIteration:
            self._action.shutdown(force=False)
            raise
        except BaseException as error:
            self._action._shutdown_after_error(error, force=False)
            raise

    def __del__(self) -> None:
        self._action.shutdown(force=False)
