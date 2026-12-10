"""Transformations that compute columns from expressions.

API group: Expressions. ``with_column`` and ``with_columns`` plan a ``Project``
logical operator from :mod:`ray.data.expressions` objects.
"""

from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Union

from ray.data._internal.compute import ComputeStrategy
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.util import merge_resources_to_ray_remote_args
from ray.data.dataset._remote_args import (
    _merge_named_ray_remote_args,
    _warn_on_ray_remote_args,
)
from ray.data.dataset.api_groups import EXPRESSION_API_GROUP
from ray.data.dataset.base import _DatasetBase
from ray.data.expressions import Expr, StarExpr, UnnestExpr
from ray.util.annotations import PublicAPI

# ray.data.dataset builds Dataset and MaterializedDataset from the mixins in this
# package, then binds them into this module so that methods can use them.
if TYPE_CHECKING:
    from ray.data.dataset import Dataset


class _ExpressionsMixin(_DatasetBase):
    """Computes columns from expressions."""

    @PublicAPI(api_group=EXPRESSION_API_GROUP, stability="alpha")
    def with_columns(
        self,
        exprs: Optional[Union[Mapping[str, "Expr"], "UnnestExpr"]] = None,
        *more_exprs: Union[Mapping[str, "Expr"], "UnnestExpr"],
        compute: Optional[ComputeStrategy] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Add or overwrite multiple columns via expressions in a single projection.

        This is the multi-column counterpart of :meth:`with_column`. All
        expressions are evaluated within one projection over the existing
        columns, which avoids the repeated work of chaining several
        ``with_column`` calls.

        In addition to a mapping from column name to expression, positional
        arguments may be :func:`~ray.data.expressions.unnest` expressions:
        each wraps a struct-typed expression and contributes one output
        column per struct field, named after the fields.

        Examples:
            >>> import ray
            >>> from ray.data.expressions import col
            >>> ds = ray.data.range(100)
            >>> ds.with_columns({
            ...     "id_2": col("id") * 2,
            ...     "id_3": col("id") * 3,
            ... }).show(2)
            {'id': 0, 'id_2': 0, 'id_3': 0}
            {'id': 1, 'id_2': 2, 'id_3': 3}

            See :func:`~ray.data.expressions.unnest` for expanding a
            struct-returning UDF into multiple columns, including mixed
            usage such as ``ds.with_columns({"a2": col("a") * 2},
            unnest(make_features(col("a"), col("b"))))``.

        Args:
            exprs: A mapping from new column name to the expression that
                defines its values, or an
                :func:`~ray.data.expressions.unnest` expression. Column
                order follows the mapping's insertion order.
            *more_exprs: Additional mappings or
                :func:`~ray.data.expressions.unnest` expressions, appended
                in argument order.
            compute: The compute strategy to use for the projection operation.
            num_cpus: The number of CPUs to reserve for each worker.
            num_gpus: The number of GPUs to reserve for each worker.
            memory: The heap memory in bytes to reserve for each worker.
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
            **ray_remote_args: Additional resource requirements to request from
                Ray for the map tasks (e.g., ``num_gpus=1``). This argument is
                deprecated and will be removed in Ray 2.64.

        Returns:
            A new dataset with the added or overwritten columns.
        """
        from ray.data.expressions import DownloadExpr

        _warn_on_ray_remote_args(ray_remote_args)

        args = [] if exprs is None else [exprs]
        args.extend(more_exprs)

        projection_exprs: List[Expr] = [StarExpr()]
        for arg in args:
            if isinstance(arg, UnnestExpr):
                projection_exprs.append(arg)
            elif isinstance(arg, Mapping):
                if any(isinstance(expr, DownloadExpr) for expr in arg.values()):
                    raise ValueError(
                        "`with_columns` does not support DownloadExpr. "
                        "Use `with_column` for download expressions instead."
                    )
                projection_exprs.extend(expr.alias(name) for name, expr in arg.items())
            else:
                raise TypeError(
                    "`with_columns` arguments must be mappings from column "
                    "name to expression, or unnest() expressions, got "
                    f"{type(arg).__name__}."
                )
        if len(projection_exprs) == 1:
            return self

        from ray.data._internal.logical.operators import Project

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

        project_op = Project(
            exprs=projection_exprs,
            input_dependencies=[self._logical_plan.dag],
            compute=compute,
            ray_remote_args=ray_remote_args,
        )
        logical_plan = LogicalPlan(project_op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=EXPRESSION_API_GROUP, stability="alpha")
    def with_column(
        self,
        column_name: str,
        expr: Expr,
        *,
        compute: Optional[ComputeStrategy] = None,
        num_cpus: Optional[float] = None,
        num_gpus: Optional[float] = None,
        memory: Optional[float] = None,
        # Advanced Ray ``remote`` parameters
        label_selector: Optional[Dict[str, str]] = None,
        fallback_strategy: Optional[List[Dict[str, Any]]] = None,
        max_calls: Optional[int] = None,
        resources: Optional[Dict[str, float]] = None,
        accelerator_type: Optional[str] = None,
        runtime_env: Optional[Dict[str, Any]] = None,
        **ray_remote_args,
    ) -> "Dataset":
        """Add a new column to the dataset via an expression.

        This method allows you to add a new column to a dataset by applying an
        expression. The expression can be composed of existing columns, literals,
        and user-defined functions (UDFs).

        For callable class UDFs, Ray Data automatically uses actor semantics to maintain
        state across batches. You can customize the compute strategy to control parallelism
        and resource allocation.

        Examples:
            >>> import ray
            >>> from ray.data.expressions import col
            >>> ds = ray.data.range(100)
            >>> # Add a new column 'id_2' by multiplying 'id' by 2.
            >>> ds.with_column("id_2", col("id") * 2).show(2)
            {'id': 0, 'id_2': 0}
            {'id': 1, 'id_2': 2}

            >>> # Using a UDF with with_column
            >>> from ray.data.datatype import DataType
            >>> from ray.data.expressions import udf
            >>> import pyarrow.compute as pc
            >>>
            >>> @udf(return_dtype=DataType.int32())
            ... def add_one(column):
            ...     return pc.add(column, 1)
            >>>
            >>> ds.with_column("id_plus_one", add_one(col("id"))).show(2)
            {'id': 0, 'id_plus_one': 1}
            {'id': 1, 'id_plus_one': 2}

            >>> # Using a callable class UDF (automatically uses actors)
            >>> @udf(return_dtype=DataType.int32())
            ... class AddOffset:
            ...     def __init__(self, offset):
            ...         self.offset = offset
            ...     def __call__(self, x):
            ...         return pc.add(x, self.offset)
            >>>
            >>> add_five = AddOffset(5)
            >>> ds.with_column("id_plus_five", add_five(col("id"))).show(2)
            {'id': 0, 'id_plus_five': 5}
            {'id': 1, 'id_plus_five': 6}

        Args:
            column_name: The name of the new column.
            expr: An expression that defines the new column values. For
                :func:`~ray.data.expressions.download`, see that function for
                how missing objects and transient download failures are handled.
            compute: The compute strategy to use for the projection operation.
                If not specified and the expression contains callable class UDFs,
                Ray Data automatically uses ``ActorPoolStrategy`` for actor semantics.
                Otherwise, uses ``TaskPoolStrategy``.

                * Use ``ray.data.ActorPoolStrategy(size=n)`` to use a fixed size
                  actor pool of ``n`` workers.
                * Use ``ray.data.ActorPoolStrategy(min_size=m, max_size=n)`` to use
                  an autoscaling actor pool from ``m`` to ``n`` workers.
            num_cpus: The number of CPUs to reserve for each worker.
            num_gpus: The number of GPUs to reserve for each worker.
            memory: The heap memory in bytes to reserve for each worker.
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
            **ray_remote_args: Additional resource requirements to request from
                Ray for the map tasks (e.g., `num_gpus=1`). This argument is deprecated
                and will be removed in Ray 2.64.

        Returns:
            A new dataset with the added column evaluated via the expression.
        """
        # TODO: update schema based on the expression AST.
        from ray.data._internal.logical.operators import Download

        # TODO: Once the expression API supports UDFs, we can clean up the code here.
        from ray.data.expressions import DownloadExpr

        if isinstance(expr, DownloadExpr):
            _warn_on_ray_remote_args(ray_remote_args)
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
            download_op = Download(
                uri_column_names=[expr.uri_column_name],
                output_bytes_column_names=[column_name],
                input_dependencies=[self._logical_plan.dag],
                ray_remote_args=ray_remote_args,
                filesystem=expr.filesystem,
            )
            logical_plan = LogicalPlan(download_op, self.context)
            return Dataset._from_parent(self, logical_plan)

        return self.with_columns(
            {column_name: expr},
            compute=compute,
            num_cpus=num_cpus,
            num_gpus=num_gpus,
            memory=memory,
            label_selector=label_selector,
            fallback_strategy=fallback_strategy,
            max_calls=max_calls,
            resources=resources,
            accelerator_type=accelerator_type,
            runtime_env=runtime_env,
            **ray_remote_args,
        )
