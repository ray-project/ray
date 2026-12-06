import copy
import math
import warnings
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple

if TYPE_CHECKING:
    import pyarrow as pa

from typing_extensions import override

from ray.data._internal.execution.bundle_queue import (
    BaseBundleQueue,
    RebundleQueue,
)
from ray.data._internal.execution.interfaces import (
    ExecutionResources,
    PhysicalOperator,
    RefBundle,
    ReportsExtraResourceUsage,
    TaskContext,
    task_resource_dict,
)
from ray.data._internal.execution.interfaces.task_context import RerunPolicy
from ray.data._internal.execution.operators.map_operator import (
    MapOperator,
    _map_task,
    get_safe_default_logical_memory,
)
from ray.data._internal.execution.operators.map_transformer import MapTransformer
from ray.data._internal.remote_fn import (
    _add_system_error_to_retry_exceptions,
    cached_remote_fn,
)
from ray.data._internal.utils.cached_ray_internals import (
    get_local_ongoing_lineage_reconstruction_tasks,
    get_max_single_node_memory,
)
from ray.data.context import DataContext
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy


class TaskPoolMapOperator(MapOperator, ReportsExtraResourceUsage):
    """A MapOperator implementation that executes tasks on a task pool."""

    def __init__(
        self,
        map_transformer: MapTransformer,
        input_op: PhysicalOperator,
        data_context: DataContext,
        name: str = "TaskPoolMap",
        target_max_block_size_override: Optional[int] = None,
        min_rows_per_bundle: Optional[int] = None,
        ref_bundler: Optional[RebundleQueue] = None,
        max_concurrency: Optional[int] = None,
        supports_fusion: bool = True,
        map_task_kwargs: Optional[Dict[str, Any]] = None,
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        on_start: Optional[Callable[[Optional["pa.Schema"]], None]] = None,
        isolate_workers: bool = False,
        default_logical_memory_enabled: bool = False,
        generator_backpressure_disabled: bool = False,
        memory_from_input_estimate: bool = False,
    ):
        """Create an TaskPoolMapOperator instance.

        Args:
            map_transformer: The :class:`MapTransformer` to apply to each ref
                bundle input.
            input_op: Operator generating input data for this op.
            data_context: The :class:`DataContext` to use for this operator.
            name: The name of this operator.
            target_max_block_size_override: Override for target max-block-size.
            min_rows_per_bundle: The number of rows to gather per batch passed to the
                transform_fn, or None to use the block size. Setting the batch size is
                important for the performance of GPU-accelerated transform functions.
                The actual rows passed may be less if the dataset is small.
            ref_bundler: The ref bundler to use for this operator.
            max_concurrency: The maximum number of Ray tasks to use concurrently,
                or None to use as many tasks as possible.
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
            on_start: Optional callback invoked with the schema from the first input
                bundle before any tasks are submitted.
            isolate_workers: If ``True``, ensure that other operators' tasks don't get
                scheduled on the same worker processes as this operator's. This flag
                is useful to prevent side-effects from affecting other operators, like
                large PyArrow memory allocations.
            default_logical_memory_enabled: If ``True``, the operator launches tasks
                with a default logical ``memory``. The method for choosing the
                default is an implementation detail.
            generator_backpressure_disabled: If ``True``, apply no
                streaming-generator backpressure to this operator's tasks.
            memory_from_input_estimate: If ``True``, each task requests as its
                logical ``memory`` the estimate its input blocks carry in
                ``BlockMetadata.consumer_memory_bytes``, capped at the safe
                default and at the largest node's memory. A ``memory`` in
                ``ray_remote_args`` wins over the estimate; the estimate wins
                over the default logical memory and over a ``memory`` from
                ``ray_remote_args_fn``, which on a read is only
                ``ConfigureMapTaskMemoryRule``'s. The resource manager still
                admits tasks on the static ``memory``.
        """
        super().__init__(
            map_transformer,
            input_op,
            data_context,
            name,
            target_max_block_size_override,
            min_rows_per_bundle,
            ref_bundler,
            supports_fusion,
            map_task_kwargs,
            ray_remote_args_fn,
            ray_remote_args,
            on_start,
            default_logical_memory_enabled,
            generator_backpressure_disabled,
        )

        self._isolate_workers = isolate_workers
        # The estimate only replaces a default: a memory the caller set wins.
        self._memory_from_input_estimate = (
            memory_from_input_estimate and "memory" not in (ray_remote_args or {})
        )

        if max_concurrency is not None and max_concurrency <= 0:
            raise ValueError(f"max_concurrency have to be > 0 (got {max_concurrency})")

        self._max_concurrency = max_concurrency
        self._current_logical_usage = ExecutionResources.zero()

        # NOTE: Unlike static Ray remote args, dynamic arguments extracted from the
        #       blocks themselves are going to be passed inside `fn.options(...)`
        #       invocation
        #
        # Static args are part of the `cached_remote_fn` cache key, so per-operator
        # values (the operator id label and the isolation `runtime_env`) are set in
        # `_get_dynamic_ray_remote_args` instead.
        ray_remote_static_args = {
            **(self._ray_remote_args or {}),
            "num_returns": "streaming",
        }

        self._map_task = cached_remote_fn(_map_task, **ray_remote_static_args)

    def _add_unique_runtime_env(
        self, ray_remote_args: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Return a copy of the remote args with a runtime env that's unique to this
        operator.
        """
        ray_remote_args = copy.deepcopy(ray_remote_args)

        runtime_env = ray_remote_args.get("runtime_env") or {}
        # Env vars live under `runtime_env`; keep the user's and add the operator id.
        env_vars = runtime_env.get("env_vars") or {}
        env_vars["__RAY_DATA_OPERATOR_ID"] = self.id
        runtime_env["env_vars"] = env_vars

        ray_remote_args["runtime_env"] = runtime_env
        return ray_remote_args

    @property
    def isolate_workers(self) -> bool:
        """Return whether this operator launches tasks on isolated worker processes.

        If ``True``, other operators' tasks won't get scheduled on the same worker
        processes as this operator's. This flag is useful to prevent side-effects
        from affecting other operators, like large PyArrow memory allocations.
        """
        return self._isolate_workers

    @property
    def memory_from_input_estimate(self) -> bool:
        """Return whether each task requests its input blocks' memory estimates."""
        return self._memory_from_input_estimate

    @property
    @override
    def _input_queues(self) -> List["BaseBundleQueue"]:
        return [self._block_ref_bundler]

    @property
    @override
    def _output_queues(self) -> List["BaseBundleQueue"]:
        return [self._output_queue]

    @override
    def _get_dynamic_ray_remote_args(
        self, input_bundle: Optional[RefBundle] = None
    ) -> Dict[str, Any]:
        ray_remote_args = super()._get_dynamic_ray_remote_args(input_bundle)
        # A placement group's bundles may hold no memory, so a task asking for some
        # would never schedule; ``ConfigureMapTaskMemoryRule`` skips them too.
        in_placement_group = isinstance(
            ray_remote_args.get("scheduling_strategy"), PlacementGroupSchedulingStrategy
        )
        if (
            self._memory_from_input_estimate
            and input_bundle is not None
            and not in_placement_group
        ):
            memory = self._input_memory_estimate(input_bundle)
            if memory is not None:
                ray_remote_args["memory"] = memory
        # `.options()` replaces `_labels` wholesale, so user labels would erase the
        # operator id that lineage reconstruction accounting keys on. Merge instead.
        ray_remote_args["_labels"] = {
            **(ray_remote_args.pop("_labels", None) or {}),
            self._OPERATOR_ID_LABEL_KEY: self.id,
        }
        # Ray Core doesn't share workers for tasks with different `runtime_env`s. We
        # use this property to implicitly ensure that this operator's tasks run on
        # isolated workers.
        if self._isolate_workers:
            ray_remote_args = self._add_unique_runtime_env(ray_remote_args)
        return ray_remote_args

    def _input_memory_estimate(self, bundle: RefBundle) -> Optional[int]:
        """The memory to request for the task consuming ``bundle``: its blocks'
        estimates summed, a sliced block's by its share of the rows, capped at the
        safe default and at the largest node's memory. ``None`` when a block
        carries no estimate.
        """
        if not bundle.metadata:
            return None
        total = 0.0
        for metadata, block_slice in zip(bundle.metadata, bundle.slices):
            memory = metadata.consumer_memory_bytes
            if memory is None:
                return None
            if block_slice is not None and metadata.num_rows:
                memory *= block_slice.num_rows / metadata.num_rows
            total += memory
        cap = get_safe_default_logical_memory(self._ray_remote_args)
        # A task asking for more than any node holds would never schedule.
        max_node_memory = get_max_single_node_memory()
        if max_node_memory is not None:
            cap = min(cap, max_node_memory)
        return min(math.ceil(total), cap)

    def _try_schedule_task(self, bundle: RefBundle, strict: bool):
        # Notify first input for deferred initialization (e.g., Iceberg schema evolution).
        self._notify_first_input(bundle)
        # Submit the task as a normal Ray task.
        dynamic_ray_remote_args = self._get_dynamic_ray_remote_args(input_bundle=bundle)
        ctx = TaskContext(
            task_idx=self._context_task_idx(bundle),
            op_name=self.name,
            target_max_block_size_override=self.target_max_block_size_override,
            rerun_policy=_task_rerun_policy(dynamic_ray_remote_args),
        )
        dynamic_ray_remote_args["name"] = self.name
        logical_usage = ExecutionResources.from_resource_dict(dynamic_ray_remote_args)
        resource_request = task_resource_dict(dynamic_ray_remote_args)

        if (
            not self._generator_backpressure_disabled
            and "_generator_backpressure_num_objects" not in dynamic_ray_remote_args
            and self.data_context._max_num_blocks_in_streaming_gen_buffer is not None
        ):
            # The `_generator_backpressure_num_objects` parameter should be
            # `2 * _max_num_blocks_in_streaming_gen_buffer` because we yield
            # 2 objects for each block: the block and the block metadata.
            dynamic_ray_remote_args["_generator_backpressure_num_objects"] = (
                2 * self.data_context._max_num_blocks_in_streaming_gen_buffer
            )

        gen = self._map_task.options(**dynamic_ray_remote_args).remote(
            self._map_transformer_ref,
            self._data_context_ref,
            ctx,
            *bundle.block_refs,
            slices=bundle.slices,
            **self.get_map_task_kwargs(),
        )

        self._current_logical_usage = self._current_logical_usage.add(logical_usage)

        def task_done_callback(
            inputs: RefBundle, task_index: int, exception: Optional[Exception]
        ) -> None:
            self._current_logical_usage = self._current_logical_usage.subtract(
                logical_usage
            )

        self._submit_data_task(
            gen,
            bundle,
            task_done_callback=task_done_callback,
            task_resource_request=resource_request,
        )

    def progress_str(self) -> str:
        return ""

    def current_logical_usage(self) -> ExecutionResources:
        return self._current_logical_usage

    def pending_logical_usage(self) -> ExecutionResources:
        return ExecutionResources()

    def incremental_resource_usage(self) -> ExecutionResources:
        return self.per_task_resource_allocation()

    def per_task_resource_allocation(self) -> ExecutionResources:
        return ExecutionResources(
            cpu=self._ray_remote_args.get("num_cpus", 0),
            gpu=self._ray_remote_args.get("num_gpus", 0),
            memory=self._ray_remote_args.get("memory", 0),
        )

    def extra_resource_usage(self) -> ExecutionResources:
        """Returns resources occupied by lineage reconstruction tasks.

        When an output object is lost, Ray Core re-runs the task that produced
        it. Those retries aren't submitted by this operator, so they don't show
        up in the operator's own accounting, but they occupy real resources. The
        resource manager adds this on top of the standard usage so backpressure
        doesn't hand out budget that Ray Core has already spent.

        Returns zero when
        `DataContext.enable_lineage_reconstruction_resource_accounting` is off.
        """
        if not self.data_context.enable_lineage_reconstruction_resource_accounting:
            return ExecutionResources.zero()

        return self.incremental_resource_usage().scale(
            self._num_lineage_reconstruction_tasks()
        )

    def _num_lineage_reconstruction_tasks(self) -> int:
        # Reconstruction tasks inherit the labels of the task they replay, so
        # they carry the `_OPERATOR_ID_LABEL_KEY` set in `_get_dynamic_ray_remote_args`.
        task_infos = get_local_ongoing_lineage_reconstruction_tasks()
        return sum(
            num_tasks
            for task_info, num_tasks in task_infos
            if task_info.labels.get(self._OPERATOR_ID_LABEL_KEY) == self.id
        )

    def min_scheduling_resources(
        self: "PhysicalOperator",
    ) -> ExecutionResources:
        return self.incremental_resource_usage()

    def get_max_concurrency_limit(self) -> Optional[int]:
        return self._max_concurrency

    def _num_runnable_tasks(self, num_queued_input_blocks: int) -> int:
        """Number of tasks this operator could run with the work it holds now.

        This counts tasks that are already submitted plus input blocks queued
        for dispatch. Input that hasn't arrived yet is excluded on purpose: the
        fair-share allocator re-evaluates this bound every scheduling round, and
        reserving for work that can't run yet would keep resources away from
        downstream runnable operators.
        """
        return self._metrics.num_tasks_running + num_queued_input_blocks

    def min_max_resource_requirements(
        self,
        num_queued_input_blocks: int = 0,
    ) -> Tuple[ExecutionResources, ExecutionResources]:
        """Returns min/max resource requirements for this operator.

        - Min: resources needed for one task (minimum to make progress)
        - Max: resources for ``max_concurrency`` tasks if the user configured a
          limit, otherwise resources for the tasks that can run right now.
        """
        per_task = self.per_task_resource_allocation()
        obj_store_per_task = (
            self._metrics.obj_store_mem_max_pending_output_per_task or 0
        )

        min_resource_usage = per_task.copy(object_store_memory=obj_store_per_task)

        # Cap resources to 0 if this operator doesn't use them.
        # This prevents operators from hoarding resource budget they don't need.
        if self._max_concurrency is not None:
            # A user-configured concurrency limit is a deliberate bound; keep
            # reporting it even when fewer inputs are available right now.
            max_concurrency = self._max_concurrency
        else:
            # Without a configured limit, an operator with one runnable input
            # can only run one task, so reporting infinite demand would let it
            # hold budget it cannot use. With no queued work at all, keep the
            # bound unbounded: there is nothing to hoard budget from.
            num_runnable = self._num_runnable_tasks(num_queued_input_blocks)
            max_concurrency = num_runnable if num_runnable > 0 else float("inf")
        max_resource_usage = ExecutionResources(
            cpu=0 if per_task.cpu == 0 else per_task.cpu * max_concurrency,
            gpu=0 if per_task.gpu == 0 else per_task.gpu * max_concurrency,
            memory=0 if per_task.memory == 0 else per_task.memory * max_concurrency,
            # Set the max `object_store_memory` requirement to 'inf', because we
            # don't know how much data each task can output.
            object_store_memory=float("inf"),
        )

        return min_resource_usage, max_resource_usage

    def all_inputs_done(self):
        super().all_inputs_done()

        if (
            self._max_concurrency is not None
            and self._metrics.num_inputs_received < self._max_concurrency
        ):
            warnings.warn(
                f"The maximum number of concurrent tasks for '{self.name}' is set to "
                f"{self._max_concurrency}, but the operator only received "
                f"{self._metrics.num_inputs_received} input(s). This means that the "
                f"operator can launch at most {self._metrics.num_inputs_received} "
                "task(s), which is less than the concurrency limit. You might be able "
                "to increase the number of concurrent tasks by configuring "
                "`override_num_blocks` earlier in the pipeline."
            )


def _task_rerun_policy(ray_remote_args: Dict[str, Any]) -> RerunPolicy:
    """The errors on which Ray reruns a task with ``ray_remote_args``.

    ``cached_remote_fn`` defaults ``max_retries`` to -1 (unlimited); with 0, Ray
    reruns on nothing. Otherwise it also reruns on ``RaySystemError``, which
    ``cached_remote_fn`` adds to ``retry_exceptions``.
    """
    if ray_remote_args.get("max_retries", -1) == 0:
        return RerunPolicy.from_retry_exceptions(False)
    retried = ray_remote_args.get("retry_exceptions", False)
    # A copy, since adding ``RaySystemError`` appends to a list in place.
    args = {"retry_exceptions": list(retried) if isinstance(retried, list) else retried}
    _add_system_error_to_retry_exceptions(args)
    return RerunPolicy.from_retry_exceptions(args["retry_exceptions"])
