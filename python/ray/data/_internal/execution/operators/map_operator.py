from __future__ import annotations

import copy
import functools
import logging
import math
import time
from abc import ABC, abstractmethod
from dataclasses import replace
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Final,
    FrozenSet,
    Iterable,
    Iterator,
    List,
    Optional,
    Union,
)

from typing_extensions import override

from ray._private.ray_constants import (
    DEFAULT_OBJECT_STORE_MEMORY_PROPORTION,
    DEFAULT_SYSTEM_RESERVED_MEMORY_PROPORTION,
)
from ray.data._internal.util import GiB

if TYPE_CHECKING:
    import pyarrow as pa

    from ray.data._internal.execution.block_ref_counter import BlockRefCounter
    from ray.data._internal.execution.lineage_tracker import LineageTracker
    from ray.data._internal.execution.resource_bank import ResourceBankBase

import ray
from ray import ObjectRef
from ray._raylet import ObjectRefGenerator
from ray.data._internal.compute import (
    ActorPoolStrategy,
    ComputeStrategy,
    TaskPoolStrategy,
    maybe_promote_compute_strategy,
)
from ray.data._internal.execution.bundle_queue import (
    BaseBundleQueue,
    EstimateSize,
    FIFOBundleQueue,
    RebundleQueue,
    ReorderingBundleQueue,
)
from ray.data._internal.execution.execution_flags import actor_only_backend_enabled
from ray.data._internal.execution.interfaces import (
    BlockSlice,
    ExecutionOptions,
    ExecutionResources,
    PhysicalOperator,
    RefBundle,
    TaskContext,
)
from ray.data._internal.execution.interfaces.common import LogicalActorId
from ray.data._internal.execution.interfaces.physical_operator import (
    DataOpTask,
    MetadataOpTask,
    OpTask,
    TaskExecDriverStats,
    estimate_total_num_of_blocks,
)
from ray.data._internal.execution.interfaces.ref_bundle import (
    RerunStamp,
    _iter_sliced_blocks,
)
from ray.data._internal.execution.lineage_tracker import (
    LineageTaskId,
    ObjectReuseStatus,
    ParentBlockOutput,
    ReconstructionPlanId,
)
from ray.data._internal.execution.operators.lineage_reconstruction_mixin import (
    LineageReconstructionMixin,
)
from ray.data._internal.execution.operators.map_transformer import (
    BlockMapTransformFn,
    CustomOpStatsReporter,
    MapTransformer,
    TransformClock,
)
from ray.data._internal.execution.util import (
    memory_string,
    merge_label_selector,
    yield_block_with_stats,
)
from ray.data._internal.logical.interfaces.partitioning import HashPartitioning
from ray.data._internal.stats import StatsDict
from ray.data._internal.util import MemoryProfiler, iterate_with_retry
from ray.data.block import (
    Block,
    BlockAccessor,
    BlockExecStats,
    BlockMetadataWithSchema,
    BlockStats,
    TaskExecWorkerStats,
    to_stats,
)
from ray.data.context import DataContext

logger = logging.getLogger(__name__)

SAFE_DEFAULT_LOGICAL_MEMORY_PER_CPU: Final[int] = int(
    4
    * GiB
    * (
        1
        - DEFAULT_SYSTEM_RESERVED_MEMORY_PROPORTION
        - DEFAULT_OBJECT_STORE_MEMORY_PROPORTION
    )
)
"""A safe default logical memory to request for map tasks and actors per logical CPU.

Ray Data aims to guarantee that if you set each UDF's logical memory to at least
the heap memory that UDF needs, the system won't oversubscribe tasks and actors.

The problem is that if you set logical memory for some UDFs but not others, the
unspecified ones fall back to 0 and the system oversubscribes anyway.

To avoid that, we can default to ~2.57 GiB per CPU core. Here's where that magic number
comes from: We want to pick the largest logical memory (so it's safe) that won't
decrease concurrency (so we don't regress performance). Hyperscaler nodes usually
have 4 GiB per CPU core, and Ray Core sets logical memory to physical memory minus
30% for the object store and 10% for system-reserved memory. So, in the typical
case, you end up with 4 GiB * 60% = ~2.57 GiB GiB of logical memory per core, and
that's the highest you can go before you start decreasing concurrency.

We use this heuristic over more sophisticated alternatives because a constant
default is easy to reason about.
"""


def get_safe_default_logical_memory(ray_remote_args: Dict[str, Any]) -> int:
    """Return a safe default logical memory (in bytes) for the given remote args."""
    num_cpus = ray_remote_args.get("num_cpus")
    if not num_cpus:
        # If the map tasks or actors don't require logical CPUs, just assume it
        # requires one logical CPU for the purpose of computing a default value.
        default_memory = math.ceil(SAFE_DEFAULT_LOGICAL_MEMORY_PER_CPU)
    else:
        default_memory = math.ceil(SAFE_DEFAULT_LOGICAL_MEMORY_PER_CPU * num_cpus)

    assert isinstance(default_memory, int), default_memory
    assert default_memory > 0, default_memory
    return default_memory


@ray.remote(num_cpus=0)
def _get_arrow_schema_from_block(block: Block) -> "pa.Schema":
    """Extract PyArrow schema from a block by converting a 1-row sample.

    This runs on a worker to avoid fetching block data to the driver.
    Uses num_cpus=0 since it's a lightweight metadata operation.

    Slices to 1 row before converting to Arrow to minimize conversion overhead
    for large Pandas blocks. This ensures schema is consistent with actual
    block conversion logic (e.g., pa.Table.from_pandas).
    """
    accessor = BlockAccessor.for_block(block)
    sample_block = accessor.slice(0, 1)
    sample_accessor = BlockAccessor.for_block(sample_block)
    return sample_accessor.to_arrow().schema


def _get_schema_from_bundle(
    bundle: RefBundle,
    label_selector: Optional[Dict[str, str]] = None,
) -> Optional["pa.Schema"]:
    """Extract PyArrow schema from a RefBundle.

    For Arrow schemas, returns directly. For Pandas blocks, runs a lightweight
    remote task to convert a 1-row sample to Arrow and extract the schema.
    This ensures schema consistency with actual block conversion logic without
    fetching block data to the driver.
    """
    import pyarrow as pa

    from ray.data._internal.pandas_block import PandasBlockSchema
    from ray.data.dataset import Schema

    if bundle.schema is None:
        return None

    schema = bundle.schema

    # Unwrap Schema wrapper if present
    if isinstance(schema, Schema):
        schema = schema.base_schema

    # Already a PyArrow schema - use directly
    if isinstance(schema, pa.Schema):
        return schema

    # PandasBlockSchema - use remote task to convert via actual block conversion
    # This runs on a worker to avoid fetching block data to the driver
    if isinstance(schema, PandasBlockSchema):
        if not bundle.blocks:
            return None
        block_ref = bundle.blocks[0].ref
        task = _get_arrow_schema_from_block
        if label_selector:
            task = task.options(label_selector=label_selector)
        schema_ref = task.remote(block_ref)
        return ray.get(schema_ref)

    return None


class MapOperator(LineageReconstructionMixin, PhysicalOperator, ABC):
    """A streaming operator that maps input bundles 1:1 to output bundles.

    This operator implements the distributed map operation, supporting both task
    and actor compute strategies.
    """

    MAP_UDF_WARN_SIZE_THRESHOLD = 100 * 1024**2
    """
    Warn if the size of the map UDF exceeds this threshold.
    """

    is_read_op: bool = False
    """Whether this op reads from a datasource. Set by the read planners (and
    propagated through fusion)."""

    def __init__(
        self,
        map_transformer: MapTransformer,
        input_op: PhysicalOperator,
        data_context: DataContext,
        name: str,
        target_max_block_size_override: Optional[int],
        min_rows_per_bundle: Optional[int],
        ref_bundler: Optional[RebundleQueue],
        supports_fusion: bool,
        map_task_kwargs: Optional[Dict[str, Any]],
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]],
        ray_remote_args: Optional[Dict[str, Any]],
        on_start: Optional[Callable[[Optional["pa.Schema"]], None]] = None,
        default_logical_memory_enabled: bool = False,
        generator_backpressure_disabled: bool = False,
    ):
        # NOTE: This constructor should not be called directly; use MapOperator.create()
        # instead.
        # NOTE: This constructor must be called by subclasses.
        if map_task_kwargs is None:
            map_task_kwargs = {}

        if ray_remote_args is None:
            ray_remote_args = {}

        ray_remote_args = _canonicalize_ray_remote_args(ray_remote_args)

        # Configure a default logical memory to improve memory safety when the user has
        # specified memory for some UDFs but not others.
        if default_logical_memory_enabled:
            default_memory = get_safe_default_logical_memory(ray_remote_args)
            ray_remote_args.setdefault("memory", default_memory)
            logger.debug(
                f"Operator {name!r} set default logical memory to {default_memory}"
            )

        self._map_transformer = map_transformer
        self._supports_fusion = supports_fusion
        self._map_task_kwargs = map_task_kwargs
        self._ray_remote_args = ray_remote_args
        self._ray_remote_args_fn = ray_remote_args_fn
        # When True, subclasses emit no streaming-generator backpressure keys
        # for this operator's tasks (Ray core treats an absent key as
        # disabled).
        self._generator_backpressure_disabled = generator_backpressure_disabled
        self._remote_args_for_metrics = copy.deepcopy(self._ray_remote_args)

        # Bundles block references up to the min_rows_per_bundle target.
        self._block_ref_bundler = (
            RebundleQueue(EstimateSize(min_rows_per_bundle))
            if ref_bundler is None
            else ref_bundler
        )

        # Queue for task outputs, either ordered or unordered (this is set by start()).
        self._output_queue: Optional[BaseBundleQueue] = None
        # Output metadata, added to on get_next().
        self._output_blocks_stats: List[BlockStats] = []
        # All active `DataOpTask`s.
        self._data_tasks: Dict[int, DataOpTask] = {}
        self._next_data_task_idx = 0
        # All active `MetadataOpTask`s.
        self._metadata_tasks: Dict[int, MetadataOpTask] = {}
        self._next_metadata_task_idx = 0
        # Keep track of all finished streaming generators.
        super().__init__(name, [input_op], data_context, target_max_block_size_override)

        # If set, then all output blocks will be split into
        # this many sub-blocks. This is to avoid having
        # too-large blocks, which may reduce parallelism for
        # the subsequent operator.
        self._additional_split_factor = None
        # Callback functions that generate additional task kwargs
        # for the map task.
        self._map_task_kwargs_fns: List[Callable[[], Dict[str, Any]]] = []
        # Callback for when first input bundle is ready (before task submission).
        # Receives schema from the first bundle for deferred initialization
        # (e.g., schema evolution for Iceberg writes via on_write_start).
        self._on_start: Optional[Callable[[Optional["pa.Schema"]], None]] = on_start
        self._on_start_called = False

    @functools.cached_property
    def _map_transformer_ref(self) -> ObjectRef[MapTransformer]:
        """Lazily serialize _map_transformer to object store on first access.

        Deferred until first task submission so that on_start callbacks
        (e.g., on_write_start for Iceberg) can modify the transformer state
        before serialization.
        """
        # _map_transformer_ref is lazily initialized on first access.
        # This ensures on_start callback (if registered) can modify the transformer
        # before serialization (e.g., for Iceberg schema evolution).
        ref = ray.put(self._map_transformer)
        self._warn_large_udf(ref)
        return ref

    @functools.cached_property
    def _data_context_ref(self) -> ObjectRef[DataContext]:
        return ray.put(self.data_context)

    def add_map_task_kwargs_fn(self, map_task_kwargs_fn: Callable[[], Dict[str, Any]]):
        """Add a callback function that generates additional kwargs for the map tasks.
        In the map tasks, the kwargs can be accessible via `TaskContext.kwargs`.
        """
        self._map_task_kwargs_fns.append(map_task_kwargs_fn)

    def _notify_first_input(self, bundled_input: RefBundle) -> None:
        """Invoke on_start callback with schema if registered and not yet invoked.

        Used for deferred initialization that needs schema from the first bundle
        (e.g., schema evolution for Iceberg writes via on_write_start).
        """
        if not self._on_start_called and self._on_start is not None:
            schema = _get_schema_from_bundle(
                bundled_input,
                label_selector=self.data_context.execution_options.label_selector,
            )
            self._on_start(schema)
            self._on_start_called = True
            # Note: _map_transformer_ref is lazily initialized, so no need to
            # re-serialize here - it will be created with the updated state
            # when first accessed in _add_bundled_input.

    def get_map_task_kwargs(self) -> Dict[str, Any]:
        """Get the kwargs for the map task.
        Subclasses should pass the returned kwargs to the map tasks.
        In the map tasks, the kwargs can be accessible via `TaskContext.kwargs`.
        """
        kwargs = self._map_task_kwargs.copy()
        for fn in self._map_task_kwargs_fns:
            kwargs.update(fn())
        return kwargs

    def get_additional_split_factor(self) -> int:
        if self._additional_split_factor is None:
            return 1
        return self._additional_split_factor

    def set_additional_split_factor(self, k: int):
        self._additional_split_factor = k

    @property
    def name(self) -> str:
        name = super().name
        if self._additional_split_factor is not None:
            name += f"->SplitBlocks({self._additional_split_factor})"
        return name

    @override
    def min_num_rows_needed_to_make_progress(self) -> int:
        return self._block_ref_bundler.min_rows_per_bundle

    @classmethod
    def create(
        cls,
        map_transformer: MapTransformer,
        input_op: PhysicalOperator,
        data_context: DataContext,
        target_max_block_size_override: Optional[int] = None,
        name: str = "Map",
        # TODO(ekl): slim down ComputeStrategy to only specify the compute
        # config and not contain implementation code.
        compute_strategy: Optional[ComputeStrategy] = None,
        min_rows_per_bundle: Optional[int] = None,
        ref_bundler: Optional[RebundleQueue] = None,
        supports_fusion: bool = True,
        map_task_kwargs: Optional[Dict[str, Any]] = None,
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        per_block_limit: Optional[int] = None,
        on_start: Optional[Callable[[Optional["pa.Schema"]], None]] = None,
        isolate_workers: bool = False,
        generator_backpressure_disabled: bool = False,
        is_read_op: bool = False,
        output_partitioning: Optional[HashPartitioning] = None,
        memory_from_input_estimate: bool = False,
    ) -> "MapOperator":
        """Create a MapOperator.

        This factory creates the MapOperator pool implementation that corresponds to the
        compute argument:
            - If None or TaskPoolStrategy -> TaskPoolMapOperator
            - If ActorPoolStrategy -> ActorPoolMapOperator

        Args:
            map_transformer: The :class:`MapTransformer` to apply to each ref
                bundle input.
            input_op: Operator generating input data for this op.
            data_context: The :class:`DataContext` to use for this operator.
            target_max_block_size_override: Override for target max-block-size.
            name: The name of this operator.
            compute_strategy: Customize the compute strategy for this op.
            min_rows_per_bundle: The number of rows to gather per batch passed to the
                transform_fn, or None to use the block size. Setting the batch size is
                important for the performance of GPU-accelerated transform functions.
                The actual rows passed may be less if the dataset is small.
            ref_bundler: The ref bundler to use for this operator.
            supports_fusion: Whether this operator supports fusion with other operators.
            map_task_kwargs: A dictionary of kwargs to pass to the map task. You can
                access these kwargs through the `TaskContext.kwargs` dictionary.
            ray_remote_args_fn: A function that returns a dictionary of remote args
                passed to each map worker. The purpose of this argument is to generate
                dynamic arguments for each actor/task, and will be called each time
                prior to initializing the worker. Args returned from this dict will
                always override the args in ``ray_remote_args``. Note: this is an
                advanced, experimental feature.
            ray_remote_args: Customize the :func:`ray.remote` args for this op's tasks.
            per_block_limit: Maximum number of rows to process per block, for early termination.
            on_start: Optional callback invoked with the schema from the first input
                bundle before any tasks are submitted. Used for deferred initialization
                that requires schema from actual data (e.g., schema evolution for
                Iceberg writes).
            isolate_workers: If ``True``, ensure that other operators' tasks don't get
                scheduled on the same worker processes as this operator's. This flag
                is useful to prevent side-effects from affecting other operators, like
                large PyArrow memory allocations.
            generator_backpressure_disabled: If ``True``, apply no streaming-generator
                backpressure to this operator's tasks (no per-task or actor-wide
                buffer bounds). For fast, lightweight operators (e.g. file listing)
                that default backpressure would starve downstream of inputs.
            is_read_op: Whether this op reads from a datasource.
            output_partitioning: See ``PhysicalOperator.output_partitioning``.
            memory_from_input_estimate: If ``True``, each task requests as its
                logical ``memory`` the estimate its input blocks carry in
                ``BlockMetadata.consumer_memory_bytes``. Task pools only, since an
                actor's memory is fixed when it is created.

        Returns:
            A ``MapOperator`` instance whose concrete subclass depends on the
            requested compute strategy.
        """
        if (ref_bundler is not None and min_rows_per_bundle is not None) or (
            min_rows_per_bundle is not None and ref_bundler is not None
        ):
            raise ValueError(
                "min_rows_per_bundle and ref_bundler cannot be used together"
            )

        if compute_strategy is None:
            compute_strategy = TaskPoolStrategy()

        # The actor-only backend transparently promotes ``TaskPoolStrategy`` to
        # ``ActorPoolStrategy`` here; this is a no-op otherwise. The decision is
        # self-gated inside the helper so this factory stays backend-agnostic.
        compute_strategy = maybe_promote_compute_strategy(
            compute_strategy, data_context
        )

        # Apply per-block limit to the map transformer if set
        if per_block_limit is not None:
            map_transformer = _wrap_transformer_with_limit(
                map_transformer, per_block_limit
            )
        if isinstance(compute_strategy, TaskPoolStrategy):
            from ray.data._internal.execution.operators import (
                get_task_pool_map_operator_cls,
            )

            TaskPoolMapOperator = get_task_pool_map_operator_cls()
            op = TaskPoolMapOperator(
                map_transformer,
                input_op,
                data_context,
                name=name,
                target_max_block_size_override=target_max_block_size_override,
                min_rows_per_bundle=min_rows_per_bundle,
                ref_bundler=ref_bundler,
                max_concurrency=compute_strategy.size,
                supports_fusion=supports_fusion,
                map_task_kwargs=map_task_kwargs,
                ray_remote_args_fn=ray_remote_args_fn,
                ray_remote_args=ray_remote_args,
                on_start=on_start,
                isolate_workers=isolate_workers,
                default_logical_memory_enabled=data_context.default_map_logical_memory_enabled,
                generator_backpressure_disabled=generator_backpressure_disabled,
                memory_from_input_estimate=memory_from_input_estimate,
            )
            op.is_read_op = is_read_op
        elif isinstance(compute_strategy, ActorPoolStrategy):
            from ray.data._internal.execution.operators import (
                get_actor_pool_map_operator_cls,
            )

            if isolate_workers:
                logger.debug(
                    "`isolate_workers` is set but has no effect with "
                    "`ActorPoolStrategy` because actors are already isolated."
                )

            ActorPoolMapOperator = get_actor_pool_map_operator_cls(data_context)
            op = ActorPoolMapOperator(
                map_transformer,
                input_op,
                data_context,
                target_max_block_size_override=target_max_block_size_override,
                compute_strategy=compute_strategy,
                name=name,
                min_rows_per_bundle=min_rows_per_bundle,
                ref_bundler=ref_bundler,
                supports_fusion=supports_fusion,
                map_task_kwargs=map_task_kwargs,
                ray_remote_args_fn=ray_remote_args_fn,
                ray_remote_args=ray_remote_args,
                on_start=on_start,
                default_logical_memory_enabled=data_context.default_map_logical_memory_enabled,
                generator_backpressure_disabled=generator_backpressure_disabled,
                is_read_op=is_read_op,
            )
        else:
            raise ValueError(f"Unsupported execution strategy {compute_strategy}")
        op._output_partitioning = output_partitioning
        return op

    def start(
        self,
        options: "ExecutionOptions",
        block_ref_counter: "BlockRefCounter",
        lineage_tracker: Optional["LineageTracker"] = None,
        resource_bank: Optional["ResourceBankBase"] = None,
    ):
        super().start(
            options, block_ref_counter, lineage_tracker, resource_bank=resource_bank
        )
        # Create output queue with desired ordering semantics.
        self._output_queue = self._create_output_queue(options.preserve_order)
        self._apply_additional_block_split()

    def _create_output_queue(self, preserve_order: bool) -> BaseBundleQueue:
        """Build the operator's output queue. Overridable so a backend can pick a
        different implementation (e.g. the actor-only backend uses a priority
        queue that serves draining actors' outputs first)."""
        if preserve_order:
            return ReorderingBundleQueue()
        return FIFOBundleQueue()

    def _apply_additional_block_split(self) -> None:
        map_transformer = self._map_transformer
        # Apply additional block split if needed.
        if self.get_additional_split_factor() > 1:
            split_factor = self.get_additional_split_factor()
            split_transformer = MapTransformer(
                [
                    BlockMapTransformFn(
                        lambda blocks, ctx: _split_blocks(blocks, split_factor),
                        # NOTE: Disable block-shaping to avoid it overriding
                        #       splitting
                        disable_block_shaping=True,
                    )
                ]
            )
            map_transformer = map_transformer.fuse(split_transformer)

        # Store the potentially modified map_transformer for later use
        self._map_transformer = map_transformer

    def _warn_large_udf(self, udf: ObjectRef[MapTransformer]):
        """Print a warning if the UDF is too large."""
        udf_size = ray.experimental.get_local_object_locations([udf])[udf][
            "object_size"
        ]
        if udf_size > self.MAP_UDF_WARN_SIZE_THRESHOLD:
            logger.warning(
                f"The UDF of operator {self.name} is too large "
                f"(size = {memory_string(udf_size)}). "
                "Check if the UDF has accidentally captured large objects. "
                "Load the large objects in the __init__ method "
                "or pass them as ObjectRefs instead."
            )

    def _add_input_inner(self, refs: RefBundle, input_index: int):
        assert input_index == 0, input_index

        # Add RefBundle to the bundler. A reconstruction input (one carrying a
        # `reconstruction_stamp`) passes through the bundler unchanged.
        self._block_ref_bundler.add(refs)
        self._metrics.on_input_queued(refs, input_index=0)

        self._maybe_dispatch_next_bundle()

    def _maybe_dispatch_next_bundle(self) -> None:
        """Dispatch a task for the next full bundle, if the bundler has one.

        Extension point used after each input is added. The base (push)
        implementation self-dispatches a task as soon as a full bundle is
        available. The actor-only backend overrides this so inputs are instead
        enqueued for the scheduling loop to pull via ``launch_task()``.
        """
        if self._block_ref_bundler.has_next():
            # The ref bundler combines one or more `RefBundle`s into a new
            # `RefBundle`. To update metrics appropriately, we need to deque
            # original input bundles.
            (
                bundled_input,
                input_refs,
            ) = self._block_ref_bundler.get_next_with_original()
            for bundle in input_refs:
                self._metrics.on_input_dequeued(bundle, input_index=0)

            # If the bundler has a full bundle, add it to the operator's task
            # submission queue.
            #
            # NOTE: The standard backend keeps this a strict path (the operator
            #       is *required* to launch at least 1 task). Under the
            #       actor-only backend admission is enforced by per-actor
            #       budgets instead, so a bundle that cannot be placed right
            #       now is queued rather than forced.
            self._try_schedule_task(
                bundled_input, strict=not actor_only_backend_enabled(self.data_context)
            )

    def _get_dynamic_ray_remote_args(
        self, input_bundle: Optional[RefBundle] = None
    ) -> Dict[str, Any]:
        ray_remote_args = copy.deepcopy(self._ray_remote_args)

        # max_calls isn't supported in `.options()`, so we remove it when generating dynamic ray_remote_args
        ray_remote_args.pop("max_calls", None)

        # Override parameters from user provided remote args function.
        if self._ray_remote_args_fn:
            new_remote_args = self._ray_remote_args_fn()
            for k, v in new_remote_args.items():
                ray_remote_args[k] = v
        # For tasks with small args, we will use SPREAD by default to optimize for
        # compute load-balancing. For tasks with large args, we will use DEFAULT to
        # allow the Ray locality scheduler a chance to optimize task placement.
        if "scheduling_strategy" not in ray_remote_args:
            ctx = self.data_context
            if input_bundle and input_bundle.size_bytes() > ctx.large_args_threshold:
                ray_remote_args[
                    "scheduling_strategy"
                ] = ctx.scheduling_strategy_large_args
                # Takes precedence over small args case. This is to let users know
                # when the large args case is being triggered.
                self._remote_args_for_metrics = copy.deepcopy(ray_remote_args)
            else:
                ray_remote_args["scheduling_strategy"] = ctx.scheduling_strategy
                # Only save to metrics if we haven't already done so.
                if "scheduling_strategy" not in self._remote_args_for_metrics:
                    self._remote_args_for_metrics = copy.deepcopy(ray_remote_args)
        ray_remote_args = merge_label_selector(
            ray_remote_args, self.data_context.execution_options.label_selector
        )
        return ray_remote_args

    @abstractmethod
    def _try_schedule_task(self, refs: RefBundle, strict: bool):
        """Method to try schedule task handling provided bundle

        Args:
            refs: The fully-bundled ref bundle that should be added as input.
            strict: Controls whether operator has to strictly follow the input handling
                    protocol and guarantee that at least 1 task is launched.
        """
        pass

    def stamp_task_for_rerun(self, task: DataOpTask) -> RefBundle:
        """Get a running task's input, stamped to resubmit the task on it.

        Call this before aborting the task: aborting drops its input.

        Args:
            task: The running task whose own worker was OOM-killed.

        Returns:
            The task's input, stamped with the task's index and the number of
            outputs earlier attempts already queued.
        """
        task_info = self._metrics._running_tasks[task.task_index()]
        previous = task_info.inputs.rerun_stamp
        # Outputs reach the output callback in index order, and each one is either
        # skipped or queued. So this attempt's output count is how many outputs are
        # downstream, unless it failed before passing an earlier attempt's count.
        return replace(
            task_info.inputs,
            rerun_stamp=RerunStamp(
                task_index=task.task_index(),
                num_outputs_to_skip=max(
                    previous.num_outputs_to_skip if previous is not None else 0,
                    task_info.num_outputs,
                ),
            ),
        )

    @override
    def _enqueue_reconstruction_output(self, bundle: RefBundle, task_index: int):
        self._output_queue.add(bundle, **self._output_add_kwargs(task_index))
        self._metrics.on_output_queued(bundle)

    def _on_output_withheld(
        self, task_index: int, output: RefBundle, displaced: Optional[RefBundle]
    ) -> None:
        """Hook: ``output`` of ``task_index`` is withheld for a reconstruction
        child. ``displaced`` is an earlier copy of the same slot it replaced
        (a re-run re-produced it), which no consumer will read."""

    def _context_task_idx(self, inputs: Optional[RefBundle]) -> int:
        """The ``TaskContext.task_idx`` of the task about to be submitted on ``inputs``.

        A reconstruction task reuses the index of the task it re-runs. Output file
        names, random seeds and ``monotonically_increasing_id`` derive from this
        index, so a re-run overwrites and reproduces the original rather than
        writing a second file or drawing different values. The operator's own
        bookkeeping keeps using the fresh ``_next_data_task_idx``, except for a
        rerun, which is submitted under the index of the task it replaces.
        """
        stamp = inputs.reconstruction_stamp if inputs is not None else None
        if stamp is not None:
            return self._task_index_of(stamp.lineage_task_id)
        rerun_stamp = inputs.rerun_stamp if inputs is not None else None
        if rerun_stamp is not None:
            return rerun_stamp.task_index
        return self._next_data_task_idx

    def _submit_data_task(
        self,
        gen: ObjectRefGenerator,
        inputs: RefBundle,
        task_output_ready_callback: Optional[Callable[[RefBundle], None]] = None,
        task_done_callback: Optional[
            Callable[[RefBundle, int, Optional[Exception]], None]
        ] = None,
        task_resource_request: Optional[Dict[str, float]] = None,
    ):
        """Submit a new data-handling task."""
        # TODO(hchen):
        # 1. Move this to the base PhyscialOperator class.
        # 2. This method should only take a block-processing function as input,
        #    instead of a streaming generator. The logic of submitting ray tasks
        #    can also be capsulated in the base class.
        # A rerun is submitted under the index of the task it replaces, which was
        # aborted and released that index (see ``RerunStamp``).
        rerun_stamp = inputs.rerun_stamp
        if rerun_stamp is not None:
            task_index = rerun_stamp.task_index
        else:
            task_index = self._next_data_task_idx
            self._next_data_task_idx += 1

        # Resolve this attempt's lineage identity up front so the callbacks below
        # can close over it. Both stay None when this operator has no lineage
        # tracker. The callbacks branch on the tracker, which is set exactly when
        # the identity is.
        lineage_tracker = self._lineage_tracker
        lineage_task_id: Optional[LineageTaskId] = None
        reconstruction_plan_ids: FrozenSet[ReconstructionPlanId] = frozenset()
        # The last output this reconstruction task withholds for its child reconstruction tasks. Read
        # once at submission.
        last_withheld_output_index: Optional[int] = None
        # A rerun drops the outputs earlier attempts already queued (see
        # ``RerunStamp``), with or without a lineage tracker.
        num_outputs_to_skip = (
            rerun_stamp.num_outputs_to_skip if rerun_stamp is not None else 0
        )
        if lineage_tracker is not None:
            (
                lineage_task_id,
                reconstruction_plan_ids,
                dependencies,
            ) = self._lineage_for_submission(lineage_tracker, task_index, inputs)
            # Sort by logical task ID for repeatability
            sorted_reconstruction_plan_ids = sorted(reconstruction_plan_ids)
            if sorted_reconstruction_plan_ids:
                for reconstruction_plan_id in sorted_reconstruction_plan_ids:
                    lineage_tracker.register_task_submission(
                        lineage_task_id, dependencies, reconstruction_plan_id
                    )
                last_withheld_output_index = self._last_withheld_output_index(
                    lineage_task_id, reconstruction_plan_ids
                )
            elif rerun_stamp is None:
                lineage_tracker.register_task_submission(lineage_task_id, dependencies)
                # A fresh seed task retains its input, so reconstruction can resubmit it.
                if self._is_seed_operator():
                    lineage_tracker.register_seed_input(lineage_task_id, inputs)
            # A rerun continues the attempt it replaces: that attempt was aborted
            # without ending in the tracker, so the rerun registers nothing here.

        # This task's next output_index. A per-task closure local, so it is scoped
        # exactly right and resets naturally on a re-execution.
        next_output_index = 0

        def _output_ready_callback(
            task_index,
            output: RefBundle,
        ):
            nonlocal next_output_index
            # Since output is streamed, it should only contain one block.
            assert len(output) == 1
            output_index = next_output_index
            next_output_index += 1
            self._metrics.on_task_output_generated(task_index, output)

            if output_index < num_outputs_to_skip:
                # An earlier attempt already queued this output, so queueing it
                # again would duplicate its rows.
                return

            if lineage_tracker is not None:
                if sorted_reconstruction_plan_ids:
                    statuses = {
                        reconstruction_plan_id: lineage_tracker.get_object_reuse_status(
                            lineage_task_id, output_index, reconstruction_plan_id
                        )
                        for reconstruction_plan_id in sorted_reconstruction_plan_ids
                    }
                    # Attribute the block to (this task, output_index) so whichever
                    # downstream task consumes it can name its own dependencies. Only
                    # for blocks that will reach a consumer: a dropped one would never
                    # be resolved, leaving its entry behind for the rest of the run.
                    if any(
                        status
                        in (
                            ObjectReuseStatus.OBJECT_REUSED,
                            ObjectReuseStatus.OBJECT_NEW,
                        )
                        for status in statuses.values()
                    ):
                        lineage_tracker.register_block_output(
                            lineage_task_id, output.block_refs[0].hex(), output_index
                        )
                    for reconstruction_plan_id, status in statuses.items():
                        # REUSED: withhold until the child reconstruction task's whole input set is
                        # re-produced, then release it as one bundle
                        # (`_release_reconstruction_blocks_to_child`). Emitting now would run the
                        # child reconstruction task against part of its input.
                        if status is ObjectReuseStatus.OBJECT_REUSED:
                            held = self._reconstruction_outputs.setdefault(
                                reconstruction_plan_id, {}
                            )
                            slot = ParentBlockOutput(
                                parent_lineage_task_id=lineage_task_id,
                                output_index=output_index,
                            )
                            displaced = held.get(slot)
                            held[slot] = output
                            self._on_output_withheld(task_index, output, displaced)
                        # NEW: no earlier attempt delivered this output, so queue it now.
                        # Only the plan this task is the target of returns NEW, so this
                        # runs at most once per output. An output is never both NEW and
                        # REUSED, so a NEW output is never also withheld.
                        elif status is ObjectReuseStatus.OBJECT_NEW:
                            lineage_tracker.register_block_queued(
                                lineage_task_id, output_index, reconstruction_plan_id
                            )
                            self._enqueue_reconstruction_output(output, task_index)
                            if task_output_ready_callback:
                                task_output_ready_callback(output)
                    # Outputs arrive in index order. So once the last withheld output
                    # is produced, every output this task withholds is held, and the
                    # child reconstruction tasks whose whole input set is held are released now instead
                    # of when the task completes. Release checks each child reconstruction task's input
                    # set itself.
                    if output_index == last_withheld_output_index:
                        self._release_reconstruction_blocks_to_child(
                            lineage_task_id, reconstruction_plan_ids, task_index
                        )
                    # PRUNED (a copy of the rows outlives the loss) or UNRELATED (the
                    # plan already finished with this task), so block is dropped.
                    return
                else:
                    # This is a fresh task
                    lineage_tracker.register_block_output(
                        lineage_task_id, output.block_refs[0].hex(), output_index
                    )
                    lineage_tracker.register_block_queued(lineage_task_id, output_index)

            # Notify output queue that the task has produced an new output.
            # ``_output_add_kwargs`` lets subclasses tag the bundle differently
            # (e.g. the actor-only backend keys by producing actor id).
            self._output_queue.add(output, **self._output_add_kwargs(task_index))
            self._metrics.on_output_queued(output)

            if task_output_ready_callback:
                task_output_ready_callback(output)

        def _task_done_callback(
            task_index: int,
            exception: Optional[Exception],
            task_exec_stats: Optional[TaskExecWorkerStats],
            task_exec_driver_stats: Optional[TaskExecDriverStats],
            aborted: bool,
        ):
            # NOTE: `TaskExecStats` could be null in case there's no blocks
            #       emitted (current limitation, since it's emitted along with
            #       `BlockMetadata`)
            assert (
                exception or task_exec_driver_stats
            ), "Driver's task execution stats must be provided on task's successful completion"

            if aborted:
                self._metrics.on_task_aborted(task_index)
            else:
                self._metrics.on_task_finished(
                    task_index, exception, task_exec_stats, task_exec_driver_stats
                )

            # Estimate number of tasks and rows from inputs received and tasks
            # submitted so far
            (
                _,
                self._estimated_num_output_bundles,
                self._estimated_output_num_rows,
            ) = estimate_total_num_of_blocks(
                self._next_data_task_idx, self.upstream_op_num_outputs(), self._metrics
            )

            if lineage_tracker is not None and exception is None:
                # Child reconstruction tasks are released at the last withheld output. Releasing again
                # here is the fallback for withheld outputs that index did not
                # cover, such as ones added by a plan re-traced mid-run. It runs
                # before reporting the completion itself.
                if sorted_reconstruction_plan_ids:
                    self._release_reconstruction_blocks_to_child(
                        lineage_task_id, reconstruction_plan_ids, task_index
                    )
                    self._num_reconstruction_tasks_finished += 1
                    for reconstruction_plan_id in sorted_reconstruction_plan_ids:
                        lineage_tracker.register_task_complete(
                            lineage_task_id,
                            num_outputs=next_output_index,
                            reconstruction_plan_id=reconstruction_plan_id,
                        )
                else:
                    # The output count lets the tracker garbage collect this task
                    # once every output has been consumed by a collected task.
                    lineage_tracker.register_task_complete(
                        lineage_task_id, num_outputs=next_output_index
                    )
                # A completed write task's rows are durable, so its lineage is no
                # longer needed.
                if self._is_sink_operator():
                    lineage_tracker.try_garbage_collect_lineage(lineage_task_id)

            self._data_tasks.pop(task_index)
            # Notify output queue that this task is complete.
            self._output_queue.finalize(key=task_index)
            if task_done_callback:
                task_done_callback(inputs, task_index, exception)

        data_task = DataOpTask(
            task_index,
            gen,
            self._block_ref_counter,
            self.id,
            output_ready_callback=lambda output: _output_ready_callback(
                task_index, output
            ),
            task_done_callback=functools.partial(_task_done_callback, task_index),
            task_resource_request=task_resource_request,
            operator_name=self.name,
            lineage_task_id=lineage_task_id,
            reconstruction_plan_ids=reconstruction_plan_ids,
        )
        self._metrics.on_task_submitted(
            task_index, inputs, task_id=data_task.get_task_id()
        )
        self._data_tasks[task_index] = data_task

    def _submit_metadata_task(
        self, result_ref: ObjectRef, task_done_callback: Callable[[], None]
    ):
        """Submit a new metadata-handling task."""
        # TODO(hchen): Move this to the base PhyscialOperator class.
        task_index = self._next_metadata_task_idx
        self._next_metadata_task_idx += 1

        def _task_done_callback():
            self._metadata_tasks.pop(task_index)
            task_done_callback()

        self._metadata_tasks[task_index] = MetadataOpTask(
            task_index, result_ref, _task_done_callback
        )

    def get_active_tasks(self) -> List[OpTask]:
        return list(self._metadata_tasks.values()) + list(self._data_tasks.values())

    def all_inputs_done(self):
        self._block_ref_bundler.finalize()

        # Handle any bundles still in the bundler
        while self._block_ref_bundler.has_next():
            # The ref bundler combines one or more `RefBundle`s into a new
            # `RefBundle`. To update metrics appropriately, we need to deque
            # original input bundles.
            (
                bundled_input,
                input_refs,
            ) = self._block_ref_bundler.get_next_with_original()
            for bundle in input_refs:
                self._metrics.on_input_dequeued(bundle, input_index=0)

            # NOTE: When `all_inputs_done` is invoked we can't guarantee that the
            #       task will be launched since all actors might be busy.
            self._try_schedule_task(bundled_input, strict=False)

        assert (
            self._block_ref_bundler.estimate_size_bytes() == 0
        ), f"Bundler in {self} must be empty (got {self._block_ref_bundler.num_blocks()} blocks)"

        super().all_inputs_done()

    def has_next(self) -> bool:
        assert self._started
        return self._output_queue.has_next()

    def lineage_reconstruction_progress_str(self) -> str:
        if self._lineage_tracker is None:
            return ""
        num_queued = len(self._batched_plans)
        num_running = sum(
            1 for task in self._data_tasks.values() if task.reconstruction_plan_ids
        )
        num_finished = self._num_reconstruction_tasks_finished
        if not (num_queued or num_running or num_finished):
            return ""
        return (
            f"Reconstruction: {num_queued} queued, {num_running} running, "
            f"{num_finished} finished"
        )

    def _get_next_inner(self) -> RefBundle:
        assert self._started
        bundle = self._output_queue.get_next()
        self._record_output_dequeued(bundle)
        return bundle

    def _record_output_dequeued(self, bundle: RefBundle) -> None:
        self._metrics.on_output_dequeued(bundle)
        self._output_blocks_stats.extend(to_stats(bundle.metadata))

    def _output_add_kwargs(self, task_index: int) -> Dict[str, Any]:
        return {"key": task_index}

    @abstractmethod
    def progress_str(self) -> str:
        raise NotImplementedError

    def _extra_metrics(self) -> Dict[str, Any]:
        return {"ray_remote_args": dict(sorted(self._remote_args_for_metrics.items()))}

    def get_stats(self) -> StatsDict:
        return {self._name: self._output_blocks_stats}

    def get_map_transformer(self) -> MapTransformer:
        return self._map_transformer

    def _do_shutdown(self, force: bool = False):
        # Invoke base-class sequence
        super()._do_shutdown(force)
        # Release refs
        self._data_tasks.clear()
        self._metadata_tasks.clear()

    @abstractmethod
    def current_logical_usage(self) -> ExecutionResources:
        raise NotImplementedError

    @abstractmethod
    def pending_logical_usage(self) -> ExecutionResources:
        raise NotImplementedError

    @abstractmethod
    def incremental_resource_usage(self) -> ExecutionResources:
        raise NotImplementedError

    def supports_fusion(self) -> bool:
        return self._supports_fusion

    def num_active_tasks(self) -> int:
        # Override `num_active_tasks` to only include data tasks and exclude
        # metadata tasks, which are used by the actor-pool map operator to
        # check if a newly created actor is ready.
        # The reasons are because:
        # 1. `PhysicalOperator.has_completed` checks `num_active_tasks`. The operator
        #   should be considered completed if there are still pending actors.
        # 2. The number of active tasks in the progress bar will be more accurate
        #   to reflect the actual data processing tasks.
        return len(self._data_tasks)


def _map_task(
    map_transformer: MapTransformer,
    data_context: DataContext,
    ctx: TaskContext,
    *blocks: Block,
    actor_id: Optional[LogicalActorId] = None,
    slices: Optional[List[BlockSlice]] = None,
    **kwargs: Dict[str, Any],
) -> Iterator[Union[Block, "BlockMetadataWithSchema"]]:
    """Remote function for a single operator task.

    Args:
        map_transformer: The :class:`MapTransformer` to apply, taking
            ``Iterator[Block]`` as input and yielding ``Iterator[Block]``.
        data_context: The :class:`DataContext` to install for this task.
        ctx: The :class:`TaskContext` for the task, used to look up
            per-task settings and propagate context to the UDF.
        *blocks: The concrete block values from the task ref bundle.
        actor_id: The globally unique logical actor id created by Ray Data.
        slices: List of block slices for this task to process.
        **kwargs: Additional keyword arguments stored on ``ctx.kwargs`` and
            forwarded to the map transformer.

    Yields:
        Union[Block, BlockMetadataWithSchema]: A generator of blocks, followed by the
        list of BlockMetadata for the blocks as the last generator return.
    """
    task_start_s = time.perf_counter()

    blk_exec_stats_builder = BlockExecStats.builder()

    logger.debug(
        "Executing map task of operator %s with task index %d",
        ctx.op_name,
        ctx.task_idx,
    )

    ctx.kwargs.update(kwargs)

    with DataContext.current(data_context), TaskContext.current(ctx):
        map_transformer.override_target_max_block_size(
            ctx.target_max_block_size_override
        )

        retry_on = data_context.retried_map_errors

        # NOTE: We avoid the cost of deduping schemas in the task because
        # each yielded block should have the same schema, since each one
        # is a slice of the UDF's single output block, and we know that
        # slicing preserves the schema (so all yielded blocks will have
        # the same schema)
        yielded_schema: bool = False

        # Defines a reporter a transform calls to report its ``CustomOpStats``
        # which are recorded during the task execution on the worker.
        # This is owned by _map_task so it belongs to actual, possibly-fused, running task
        # rather than a transformer instance reused across tasks.
        op_stats_reporter = CustomOpStatsReporter()
        # Likewise owned by _map_task: an actor pool shares one transformer
        # across every task the actor runs, and with
        # `max_concurrent_calls_per_actor > 1` several run at once.
        clock = TransformClock()

        match retry_on:
            case True:
                to_match = None
            case False:
                to_match = []
            case _:
                to_match = retry_on
        max_attempts = data_context.max_map_retries + 1
        attempts_started = 0

        def transform_iter_factory():
            nonlocal attempts_started
            # Tell the transform whether this attempt can still be rerun, so it
            # knows whether to emit its buffered rows before an error.
            attempts_started += 1
            ctx.rerun_policy = ctx.rerun_policy.with_map_retries(
                max_attempts - attempts_started, to_match
            )
            # Clear any per-task custom stats before each attempt (the reporter
            # is reused across retries of this task), so a prior attempt's stats
            # can't leak into this one. A producing transform repopulates it
            # before the first block is yielded.
            op_stats_reporter.clear()
            clock.drain()
            blocks_iter = (
                _iter_sliced_blocks(blocks, slices) if slices else iter(blocks)
            )
            output_blocks = map_transformer.apply_transform(
                blocks_iter,
                ctx,
                op_stats_reporter.report,
                clock=clock,
            )
            # Pair each block with the override reported just before it as it
            # leaves the chain. A retry replays the chain and skips the blocks
            # an earlier attempt yielded; pairing here drops a skipped block's
            # override with it instead of leaving it for the next block.
            return (
                (block, op_stats_reporter.pop_block_stats_override())
                for block in output_blocks
            )

        block_iter = iterate_with_retry(
            transform_iter_factory,
            description="apply UDF transform",
            match=to_match,
            max_attempts=max_attempts,
            unwrap_cause=True,
        )

        with MemoryProfiler(data_context.memory_usage_poll_interval_s) as profiler:
            for block, stats_override in block_iter:
                block_meta = BlockAccessor.for_block(block).get_metadata()
                block_schema = BlockAccessor.for_block(block).schema()

                # Finish processing before yielding the block!
                blk_exec_stats_builder.finish()

                def build_metadata(block_ser_time_s):
                    phase_times = clock.drain()
                    exec_stats = blk_exec_stats_builder.build(
                        block_ser_time_s=block_ser_time_s,
                        block_transform_time_s=phase_times.total_s,
                        input_prep_time_s=phase_times.input_prep_s,
                        function_body_time_s=phase_times.function_body_s,
                        output_build_time_s=phase_times.output_build_s,
                        stage_time_s=phase_times.stage_s,
                        task_idx=ctx.task_idx,
                        actor_id=actor_id,
                    )
                    # NOTE: This tracks task duration up to this point, though we're
                    # primarily interested in task total duration.
                    # TODO figure out a better way to track task total duration
                    task_dur_s = time.perf_counter() - task_start_s
                    return BlockMetadataWithSchema.from_metadata(
                        replace(
                            block_meta,
                            exec_stats=exec_stats,
                            task_exec_stats=TaskExecWorkerStats(
                                task_wall_time_s=task_dur_s,
                                max_uss_bytes=profiler.estimate_max_uss(),
                                # Reported by producing transforms through the
                                # per-task reporter; empty if the op reports nothing.
                                custom_op_stats=op_stats_reporter.get_stats(),
                            ),
                            stats_override=stats_override,
                        ),
                        schema=block_schema if not yielded_schema else None,
                    )

                yield from yield_block_with_stats(block, build_metadata)

                # Reset trackers
                yielded_schema = True
                blk_exec_stats_builder = BlockExecStats.builder()

            # Each block takes the override reported before it, so one left
            # over was reported for a block the transform never yielded.
            if op_stats_reporter.pop_block_stats_override() is not None:
                raise RuntimeError(
                    "A BlockStatsOverride was reported after the task's last "
                    "block. Report it immediately before yielding the block it "
                    "describes."
                )


def _canonicalize_ray_remote_args(ray_remote_args: Dict[str, Any]) -> Dict[str, Any]:
    """Enforce rules on ray remote args for map tasks.

    Map tasks default to 1 CPU. GPU map tasks that don't specify ``num_cpus`` also
    reserve 1 CPU, so the scheduler accounts for the CPU work GPU UDFs always do and
    doesn't overpack CPU tasks onto the node hosting them. Users can opt out by
    explicitly passing ``num_cpus=0``.
    """
    ray_remote_args = ray_remote_args.copy()

    # TODO: Might be better to log this warning at composition-time rather than at
    # execution. Validating inputs early is a good practice.
    if ray_remote_args.get("num_cpus") and ray_remote_args.get("num_gpus"):
        logger.warning(
            "Specifying both num_cpus and num_gpus for map tasks is experimental, "
            "and may result in scheduling or stability issues. "
            "Please report any issues to the Ray team: "
            "https://github.com/ray-project/ray/issues/new/choose"
        )

    if "num_cpus" not in ray_remote_args:
        # Map tasks default to 1 CPU. GPU map tasks that don't specify num_cpus also
        # reserve 1 CPU, so the scheduler accounts for the CPU work GPU UDFs always do and
        # doesn't overpack CPU tasks onto the node hosting them. Users can opt out by
        # explicitly passing num_cpus=0.
        ray_remote_args["num_cpus"] = 1

    return ray_remote_args


def _splitrange(n, k):
    """Calculates array lens of np.array_split().

    This is the equivalent of
    `[len(x) for x in np.array_split(range(n), k)]`.
    """
    base = n // k
    output = [base] * k
    rem = n - sum(output)
    for i in range(len(output)):
        if rem > 0:
            output[i] += 1
            rem -= 1
    assert rem == 0, (rem, output, n, k)
    assert sum(output) == n, (output, n, k)
    return output


def _split_blocks(blocks: Iterable[Block], split_factor: float) -> Iterable[Block]:
    for block in blocks:
        block = BlockAccessor.for_block(block)
        offset = 0
        split_sizes = _splitrange(block.num_rows(), split_factor)
        for size in split_sizes:
            if size <= 0:
                continue
            yield block.slice(offset, offset + size, copy=False)
            offset += size


def _wrap_transformer_with_limit(
    map_transformer: MapTransformer, per_block_limit: int
) -> MapTransformer:
    """Wrap a MapTransformer with per-block limit functionality."""

    # Create a new limit transform function that goes at the end
    limit_transform_fn = _create_per_block_limit_transform_fn(per_block_limit)

    # Add the limit transform as the last step
    # Appending at the end so that the cap applies to the final output
    # blocks after all prior transforms.
    existing_transform_fns = map_transformer.get_transform_fns()
    new_transform_fns = existing_transform_fns + [limit_transform_fn]

    # Create new transformer with the limit added
    # TODO: Modify `add_transform_fns` to do this operation internally instead of modifying in place.
    new_transformer = MapTransformer(
        new_transform_fns,
        init_fn=map_transformer._init_fn,
        output_block_size_option_override=map_transformer._output_block_size_option_override,
    )

    return new_transformer


def _per_block_limit_fn(
    input: Iterable[Block], ctx: TaskContext, per_block_limit: int
) -> Iterable[Block]:
    """Apply per-block limit to the input blocks."""
    from ray.data.block import BlockAccessor

    # This is used to track the number of rows processed within this task.
    processed_rows = 0

    for block in input:
        if processed_rows >= per_block_limit:
            # We've hit the limit, stop processing
            break

        block_accessor = BlockAccessor.for_block(block)
        block_rows = block_accessor.num_rows()

        if processed_rows + block_rows <= per_block_limit:
            # Entire block fits within limit
            processed_rows += block_rows
            yield block
        else:
            # Need to truncate this block
            remaining_rows = per_block_limit - processed_rows
            truncated_block = block_accessor.slice(0, remaining_rows, copy=False)
            processed_rows += remaining_rows
            yield truncated_block


def _create_per_block_limit_transform_fn(per_block_limit: int) -> BlockMapTransformFn:
    """Create a transform function that applies per-block row limits."""
    limit_fn = functools.partial(_per_block_limit_fn, per_block_limit=per_block_limit)
    return BlockMapTransformFn(limit_fn)
