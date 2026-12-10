"""Transformations that keep a subset of rows and leave the columns unchanged.

API group: Basic Transformations.
"""

import warnings
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
    Tuple,
    Union,
)

import numpy as np

from ray.data._internal.compute import ComputeStrategy
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import Filter, Limit
from ray.data._internal.random_config import RandomSeedConfig
from ray.data._internal.util import (
    get_compute_strategy,
    merge_resources_to_ray_remote_args,
)
from ray.data.block import DataBatch, UserDefinedFunction
from ray.data.context import DataContext
from ray.data.dataset._remote_args import (
    _merge_named_ray_remote_args,
    _warn_on_ray_remote_args,
    _warn_on_ray_remote_args_fn,
)
from ray.data.dataset.api_groups import BT_API_GROUP
from ray.data.dataset.base import _DatasetBase
from ray.data.expressions import Expr
from ray.util.annotations import PublicAPI

# ray.data.dataset builds Dataset and MaterializedDataset from the mixins in this
# package, then binds them into this module so that methods can use them.
if TYPE_CHECKING:
    from ray.data.dataset import Dataset


class _FilterMixin(_DatasetBase):
    """Keeps a subset of rows."""

    @PublicAPI(api_group=BT_API_GROUP)
    def filter(
        self,
        fn: Optional[UserDefinedFunction[Dict[str, Any], bool]] = None,
        expr: Optional[Union[str, Expr]] = None,
        *,
        compute: Optional[ComputeStrategy] = None,
        fn_args: Optional[Iterable[Any]] = None,
        fn_kwargs: Optional[Dict[str, Any]] = None,
        fn_constructor_args: Optional[Iterable[Any]] = None,
        fn_constructor_kwargs: Optional[Dict[str, Any]] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        concurrency: Optional[Union[int, Tuple[int, int], Tuple[int, int, int]]] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        ray_remote_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Filter out rows that don't satisfy the given predicate.

        You can use either a function or a callable class or an expression to
        perform the transformation.
        For functions, Ray Data uses stateless Ray tasks. For classes, Ray Data uses
        stateful Ray actors. For more information, see
        :ref:`Stateful Transforms <stateful_transforms>`.

        .. tip::
           If you use the `expr` parameter with a predicate expression, Ray Data
           optimizes your filter with native Arrow interfaces.

        .. deprecated::
           String expressions are deprecated and will be removed in a future version.
           Use predicate expressions from `ray.data.expressions` instead.

        Examples:

            >>> import ray
            >>> from ray.data.expressions import col
            >>> ds = ray.data.range(100)
            >>> # String expressions (deprecated - will warn)
            >>> ds.filter(expr="id <= 4").take_all()
            [{'id': 0}, {'id': 1}, {'id': 2}, {'id': 3}, {'id': 4}]
            >>> # Using predicate expressions (preferred)
            >>> ds.filter(expr=(col("id") > 10) & (col("id") < 20)).take_all()
            [{'id': 11}, {'id': 12}, {'id': 13}, {'id': 14}, {'id': 15}, {'id': 16}, {'id': 17}, {'id': 18}, {'id': 19}]

        Time complexity: O(dataset size / parallelism)

        Args:
            fn: The predicate to apply to each row, or a class type
                that can be instantiated to create such a callable.
            expr: An expression that represents a predicate (boolean condition) for filtering.
                Can be either a string expression (deprecated) or a predicate expression
                from `ray.data.expressions`.
            compute: The compute strategy to use for the map operation.

                * If ``compute`` is not specified for a function, will use ``ray.data.TaskPoolStrategy()`` to launch concurrent tasks based on the available resources and number of input blocks.

                * Use ``ray.data.TaskPoolStrategy(size=n)`` to launch at most ``n`` concurrent Ray tasks.

                * If ``compute`` is not specified for a callable class, will use ``ray.data.ActorPoolStrategy(min_size=1, max_size=None)`` to launch an autoscaling actor pool from 1 to unlimited workers.

                * Use ``ray.data.ActorPoolStrategy(size=n)`` to use a fixed size actor pool of ``n`` workers.

                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n)`` to use an autoscaling actor pool from ``m`` to ``n`` workers.

                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n, initial_size=initial)`` to use an autoscaling actor pool from ``m`` to ``n`` workers, with an initial size of ``initial``.

            fn_args: Positional arguments to pass to ``fn`` after the first argument.
                These arguments are top-level arguments to the underlying Ray task.
            fn_kwargs: Keyword arguments to pass to ``fn``. These arguments are
                top-level arguments to the underlying Ray task.
            fn_constructor_args: Positional arguments to pass to ``fn``'s constructor.
                You can only provide this if ``fn`` is a callable class. These arguments
                are top-level arguments in the underlying Ray actor construction task.
            fn_constructor_kwargs: Keyword arguments to pass to ``fn``'s constructor.
                This can only be provided if ``fn`` is a callable class. These arguments
                are top-level arguments in the underlying Ray actor construction task.

            num_cpus: The number of CPUs to reserve for each parallel map worker.
            num_gpus: The number of GPUs to reserve for each parallel map worker. For
                example, specify `num_gpus=1` to request 1 GPU for each parallel map
                worker.
            memory: The heap memory in bytes to reserve for each parallel map worker.
            concurrency: This argument is deprecated. Use ``compute`` argument.
            label_selector: Labels required on the node where each worker runs.
            fallback_strategy: Alternative label requirements that Ray tries in order
                when ``label_selector`` can't be satisfied.
            max_calls: The maximum number of calls a task worker handles before exiting.
                This option only applies to task workers.
            resources: Custom resources to reserve for each worker, expressed as a
                mapping from resource name to quantity.
            accelerator_type: The accelerator type required on the node where each
                worker runs.
            runtime_env: The runtime environment to use for each worker.
            ray_remote_args_fn: A function that returns a dictionary of remote args
                passed to each map worker. The purpose of this argument is to generate
                dynamic arguments for each actor/task, and will be called each time
                prior to initializing the worker. Args returned from this dict will
                always override the args in ``ray_remote_args``. Note: this is an
                advanced, experimental feature. This argument is deprecated and will be
                removed in Ray 2.64.
            **ray_remote_args: Additional resource requirements to request from
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details. This argument is deprecated and will be
                removed in Ray 2.64.

        Returns:
            A new :class:`Dataset` containing only the rows that satisfy the predicate.
        """
        _warn_on_ray_remote_args_fn(ray_remote_args_fn)
        _warn_on_ray_remote_args(ray_remote_args)

        # Ensure exactly one of fn or expr is provided
        provided_params = sum([fn is not None, expr is not None])
        if provided_params != 1:
            raise ValueError("Exactly one of 'fn' or 'expr' must be provided.")

        # Helper function to check for incompatible function parameters
        def _check_fn_params_incompatible(param_type):
            if (
                fn_args is not None
                or fn_kwargs is not None
                or fn_constructor_args is not None
                or fn_constructor_kwargs is not None
            ):
                raise ValueError(
                    f"when '{param_type}' is used, 'fn_args/fn_kwargs' or 'fn_constructor_args/fn_constructor_kwargs' cannot be used."
                )

        # Merge ray remote args early
        ray_remote_args = merge_resources_to_ray_remote_args(
            num_cpus,
            num_gpus,
            memory,
            ray_remote_args,
        )
        ray_remote_args = _merge_named_ray_remote_args(
            ray_remote_args,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
        )

        # Initialize Filter operator arguments with proper types
        input_op = self._logical_plan.dag
        predicate_expr: Optional[Expr] = None
        filter_fn: Optional[UserDefinedFunction] = None
        filter_fn_args: Optional[Iterable[Any]] = None
        filter_fn_kwargs: Optional[Dict[str, Any]] = None
        filter_fn_constructor_args: Optional[Iterable[Any]] = None
        filter_fn_constructor_kwargs: Optional[Dict[str, Any]] = None
        filter_compute: Optional[ComputeStrategy] = None

        if expr is not None:
            _check_fn_params_incompatible("expr")

            # Check if expr is a string (deprecated) or Expr object
            if isinstance(expr, str):
                warnings.warn(
                    "String expressions are deprecated and will be removed in a future version. "
                    "Use predicate expressions from ray.data.expressions instead. "
                    "For example: from ray.data.expressions import col; "
                    "ds.filter(expr=col('column_name') > 5)",
                    DeprecationWarning,
                    stacklevel=2,
                )

                from ray.data._internal.planner.plan_expression.expression_evaluator import (  # noqa: E501
                    ExpressionEvaluator,
                )

                # TODO: (srinathk) bind the expression to the actual schema.
                # If expr is a string, convert it to a pyarrow.dataset.Expression
                # Initialize ExpressionEvaluator with valid columns, if available
                # str -> Ray Data's Expression
                predicate_expr = ExpressionEvaluator.parse_native_expression(expr)
            else:
                # expr is an Expr object (predicate expression)
                predicate_expr = expr

            filter_compute = get_compute_strategy(
                fn=None,
                compute=compute,
                concurrency=concurrency,
                data_context=self.context,
            )
        else:
            warnings.warn(
                "Use 'expr' instead of 'fn' when possible for performant filters."
            )

            if not callable(fn):
                raise ValueError(
                    f"fn must be a UserDefinedFunction, but got "
                    f"{type(fn).__name__} instead."
                )

            filter_fn = fn
            filter_fn_args = fn_args
            filter_fn_kwargs = fn_kwargs
            filter_fn_constructor_args = fn_constructor_args
            filter_fn_constructor_kwargs = fn_constructor_kwargs
            filter_compute = get_compute_strategy(
                fn=fn,
                fn_constructor_args=fn_constructor_args,
                compute=compute,
                concurrency=concurrency,
                data_context=self.context,
            )

        # Create Filter operator with explicitly typed arguments
        filter_op = Filter(
            predicate_expr=predicate_expr,
            fn=filter_fn,
            input_dependencies=[input_op],
            fn_args=filter_fn_args,
            fn_kwargs=filter_fn_kwargs,
            fn_constructor_args=filter_fn_constructor_args,
            fn_constructor_kwargs=filter_fn_constructor_kwargs,
            compute=filter_compute,
            ray_remote_args_fn=ray_remote_args_fn,
            ray_remote_args=ray_remote_args,
        )

        logical_plan = LogicalPlan(filter_op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=BT_API_GROUP)
    def random_sample(
        self, fraction: float, *, seed: Optional[Union[int, RandomSeedConfig]] = None
    ) -> "Dataset":
        """Returns a new :class:`Dataset` containing a random fraction of the rows.
        In other words, this method "randomly filters" the rows of the dataset without
        shuffling (i.e., changing the order of the rows).

        .. note::

            This method returns roughly ``fraction * total_rows`` rows. An exact number
            of rows isn't guaranteed.

        Examples:
            >>> import ray
            >>> from ray.data import RandomSeedConfig
            >>> ds1 = ray.data.range(100)
            >>> ds1.random_sample(0.1).count()  # doctest: +SKIP
            10
            >>> # Deterministic across executions
            >>> ds2 = ray.data.range(1000)
            >>> ds2.random_sample(0.123, seed=42).take(2)  # doctest: +SKIP
            [{'id': 2}, {'id': 9}]
            >>> ds2.random_sample(0.123, seed=42).take(2)  # doctest: +SKIP
            [{'id': 2}, {'id': 9}]
            >>> # Different sample each execution
            >>> ds2.random_sample(0.123, seed=RandomSeedConfig(seed=42, reseed_after_execution=True)).take(2)  # doctest: +SKIP
            [{'id': 2}, {'id': 9}]
            >>> ds2.random_sample(0.123, seed=RandomSeedConfig(seed=42, reseed_after_execution=True)).take(2)  # doctest: +SKIP
            [{'id': 15}, {'id': 23}]

        Args:
            fraction: The fraction of elements to sample. It must be between 0 and 1 (inclusive).
            seed: An optional random seed. Can be an integer or a :class:`RandomSeedConfig`
                object. If an integer is provided, it defaults to fully deterministic
                behavior (same sample across executions). If None, the sample
                is non-deterministic. See :class:`RandomSeedConfig` for more details on
                seed behavior.

        Returns:
            Returns a :class:`Dataset` containing the sampled rows.
        """
        import pandas as pd
        import pyarrow as pa

        if self._logical_plan.initial_num_blocks() == 0:
            raise ValueError("Cannot sample from an empty Dataset.")

        if fraction < 0 or fraction > 1:
            raise ValueError("Fraction must be between 0 and 1.")

        seed_config = RandomSeedConfig.create_seed_config(seed)

        from ray.data._internal.execution.interfaces.task_context import TaskContext

        def random_sample(
            batch: DataBatch, seed_config: RandomSeedConfig, data_context: DataContext
        ):
            ctx = TaskContext.get_current()

            seed_result = seed_config.get_seed_tuple(data_context=data_context)

            if "rng" in ctx.kwargs:
                rng = ctx.kwargs["rng"]
            elif seed_result is None:
                rng = np.random.default_rng()
                ctx.kwargs["rng"] = rng
            else:
                rng = np.random.default_rng(seed_result.to_rng_args(ctx.task_idx))
                ctx.kwargs["rng"] = rng

            mask_idx = np.where(rng.random(len(batch)) < fraction)[0]
            if isinstance(batch, pa.Table):
                return batch.take(mask_idx)
            elif isinstance(batch, pd.DataFrame):
                return batch.iloc[mask_idx, :]

            raise ValueError(f"Unsupported batch type: {type(batch)}")

        return self.map_batches(
            random_sample,
            fn_args=(seed_config, self.context),
            batch_format=None,
            batch_size=None,
        )

    @PublicAPI(api_group=BT_API_GROUP)
    def limit(self, limit: int) -> "Dataset":
        """Truncate the dataset to the first ``limit`` rows.

        Unlike :meth:`~Dataset.take`, this method doesn't move data to the caller's
        machine. Instead, it returns a new :class:`Dataset` pointing to the truncated
        distributed data.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(1000)
            >>> ds.limit(5).count()
            5

        Time complexity: O(limit specified)

        Args:
            limit: The size of the dataset to truncate to.

        Returns:
            The truncated dataset.
        """
        op = Limit(limit=limit, input_dependencies=[self._logical_plan.dag])
        logical_plan = LogicalPlan(op, self.context)
        return Dataset._from_parent(self, logical_plan)
