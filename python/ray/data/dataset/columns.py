"""Transformations that add, drop, select or rename columns.

API group: Basic Transformations. Most of these plan a ``Project`` logical
operator. Columns computed from expressions are in ``expressions.py``.
"""

from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple, Union

import numpy as np

from ray.data._internal.compute import ComputeStrategy, TaskPoolStrategy
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import Project
from ray.data._internal.util import merge_resources_to_ray_remote_args
from ray.data.block import DataBatch, DataBatchColumn
from ray.data.dataset._remote_args import (
    _merge_named_ray_remote_args,
    _warn_on_ray_remote_args,
)
from ray.data.dataset.api_groups import BT_API_GROUP
from ray.data.dataset.base import _DatasetBase
from ray.data.expressions import StarExpr, col
from ray.util.annotations import Deprecated, PublicAPI

# ray.data.dataset builds Dataset and MaterializedDataset from the mixins in this
# package, then binds them into this module so that methods can use them.
if TYPE_CHECKING:
    from ray.data.dataset import Dataset


class _ColumnsMixin(_DatasetBase):
    """Adds, drops, selects and renames columns."""

    @Deprecated(message="Use `with_column` API instead")
    @PublicAPI(api_group=BT_API_GROUP)
    def add_column(
        self,
        col: str,
        fn: Callable[
            [DataBatch],
            DataBatchColumn,
        ],
        *,
        batch_format: Optional[str] = "pandas",
        compute: Optional[ComputeStrategy] = None,
        concurrency: Optional[int] = None,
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
        """Add the given column to the dataset.

        A function generating the new column values given the batch in pyarrow or pandas
        format must be specified. This function must operate on batches of
        `batch_format`.

        Examples:


            >>> import ray
            >>> ds = ray.data.range(100)
            >>> ds.schema()
            Column  Type
            ------  ----
            id      int64

            Add a new column equal to ``id * 2``.

            >>> ds.add_column("new_id", lambda df: df["id"] * 2).schema()
            Column  Type
            ------  ----
            id      int64
            new_id  int64

        Time complexity: O(dataset size / parallelism)

        Args:
            col: Name of the column to add. If the name already exists, the
                column is overwritten.
            fn: Map function generating the column values given a batch of
                records in pandas format.
            batch_format: If ``"default"`` or ``"numpy"``, batches are
                ``Dict[str, numpy.ndarray]``. If ``"pandas"``, batches are
                ``pandas.DataFrame``. If ``"pyarrow"``, batches are
                ``pyarrow.Table``. If ``"cudf"`` [Experimental], batches are
                ``cudf.DataFrame``.
                If ``"numpy"``, batches are ``Dict[str, numpy.ndarray]``.
            compute: This argument is deprecated. Use ``concurrency`` argument.
            concurrency: The maximum number of Ray workers to use concurrently.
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
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details. This argument is deprecated and will be
                removed in Ray 2.64.

        Returns:
            A new :class:`Dataset` with the specified column added or overwritten.
        """
        # Check that batch_format
        accepted_batch_formats = ["pandas", "pyarrow", "numpy", "cudf"]
        if batch_format not in accepted_batch_formats:
            raise ValueError(
                f"batch_format argument must be on of {accepted_batch_formats}, "
                f"got: {batch_format}"
            )

        def add_column(batch: DataBatch) -> DataBatch:
            column = fn(batch)
            if batch_format == "pandas":
                import pandas as pd

                # The index of the column must be set
                # to align with the index of the batch.
                if isinstance(column, (pd.DataFrame, pd.Index, pd.Series)):
                    column.index = batch.index
                batch.loc[:, col] = column
                return batch
            elif batch_format == "pyarrow":
                import pyarrow as pa

                assert isinstance(column, (pa.Array, pa.ChunkedArray)), (
                    f"For pyarrow batch format, the function must return a pyarrow "
                    f"Array, got: {type(column)}"
                )
                # Historically, this method was written for pandas batch format.
                # To resolve https://github.com/ray-project/ray/issues/48090,
                # we also allow pyarrow batch format which is preferred but would be
                # a breaking change to enforce.

                # For pyarrow, the index of the column will be -1 if it is missing in
                # which case we'll want to append it
                column_idx = batch.schema.get_field_index(col)
                if column_idx == -1:
                    return batch.append_column(col, column)
                return batch.set_column(column_idx, col, column)

            elif batch_format == "cudf":
                import cudf

                # cuDF uses pandas-like API: batch[col] = column
                if isinstance(column, (cudf.DataFrame, cudf.Index, cudf.Series)):
                    column.index = batch.index
                batch[col] = column
                return batch

            else:
                # batch format is assumed to be numpy since we checked at the
                # beginning of the add_column function
                assert isinstance(column, np.ndarray), (
                    f"For numpy batch format, the function must return a "
                    f"numpy.ndarray, got: {type(column)}"
                )
                batch[col] = column
                return batch

        if not callable(fn):
            raise ValueError("`fn` must be callable, got {}".format(fn))

        return self.map_batches(
            add_column,
            batch_format=batch_format,
            compute=compute,
            concurrency=concurrency,
            zero_copy_batch=True,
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

    @PublicAPI(api_group=BT_API_GROUP)
    def drop_columns(
        self,
        cols: List[str],
        *,
        compute: Optional[ComputeStrategy] = None,
        concurrency: Optional[int] = None,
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
        """Drop one or more columns from the dataset.

        Examples:

            >>> import ray
            >>> ds = ray.data.read_parquet("s3://anonymous@ray-example-data/iris.parquet")
            >>> ds.schema()
            Column        Type
            ------        ----
            sepal.length  double
            sepal.width   double
            petal.length  double
            petal.width   double
            variety       string
            >>> ds.drop_columns(["variety"]).schema()
            Column        Type
            ------        ----
            sepal.length  double
            sepal.width   double
            petal.length  double
            petal.width   double

        Time complexity: O(dataset size / parallelism)

        Args:
            cols: Names of the columns to drop. If any name does not exist,
                an exception is raised. Column names must be unique. When the
                input schema is known statically, missing columns are reported
                at the ``drop_columns`` call; otherwise the error surfaces
                during materialization.
            compute: This argument is deprecated. Use ``concurrency`` argument.
            concurrency: The maximum number of Ray workers to use concurrently.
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
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details. This argument is deprecated and will be
                removed in Ray 2.64.

        Returns:
            A new :class:`Dataset` with the specified columns removed.
        """  # noqa: E501
        import pyarrow as pa

        # Dropping no columns is a no-op; return early to avoid schema
        # inference, the uniqueness check, and a redundant ``Project`` that
        # would just select every column.
        if not cols:
            _warn_on_ray_remote_args(ray_remote_args)
            return self

        cols_set = set(cols)
        if len(cols) != len(cols_set):
            raise ValueError(f"drop_columns expects unique column names, got: {cols}")

        # When the input schema is known, reshape into a ``Project`` over the
        # surviving columns so the typed schema chain stays intact and
        # ``Dataset.schema()`` resolves without a ``limit(1)`` execution.
        # When ``keep`` is empty (all columns dropped), fall through to the
        # ``MapBatches`` path — ``select_columns([])`` would yield an
        # internal ``__bsp_stub`` placeholder column, but the empty-table
        # semantics of ``pyarrow.Table.drop(all_columns)`` are what users
        # expect from ``drop_columns``.
        input_schema = self._logical_plan.dag.infer_schema()
        if isinstance(input_schema, pa.Schema):
            input_schema_names_set = set(input_schema.names)
            missing = [c for c in cols if c not in input_schema_names_set]
            if missing:
                raise KeyError(
                    f"drop_columns: column(s) not found in dataset schema: "
                    f"{missing}. Available columns: {input_schema.names}"
                )
            keep = [c for c in input_schema.names if c not in cols_set]
            if keep:
                return self.select_columns(
                    keep,
                    compute=compute,
                    concurrency=concurrency,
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

        # Fallback: input schema unknown (UDF chain) or all columns dropped.
        def drop_columns(batch):
            return batch.drop(cols)

        return self.map_batches(
            drop_columns,
            batch_format="pyarrow",
            zero_copy_batch=True,
            compute=compute,
            concurrency=concurrency,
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

    @PublicAPI(api_group=BT_API_GROUP)
    def select_columns(
        self,
        cols: Union[str, List[str]],
        *,
        compute: Optional[ComputeStrategy] = None,
        concurrency: Optional[int] = None,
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
        """Select one or more columns from the dataset.

        Specified columns must be in the dataset schema.

        .. tip::
            If you're reading parquet files with :meth:`ray.data.read_parquet`,
            you might be able to speed it up by using projection pushdown; see
            :ref:`Parquet column pruning <parquet_column_pruning>` for details.

        Examples:

            >>> import ray
            >>> ds = ray.data.read_parquet("s3://anonymous@ray-example-data/iris.parquet")
            >>> ds.schema()
            Column        Type
            ------        ----
            sepal.length  double
            sepal.width   double
            petal.length  double
            petal.width   double
            variety       string
            >>> ds.select_columns(["sepal.length", "sepal.width"]).schema()
            Column        Type
            ------        ----
            sepal.length  double
            sepal.width   double

        Time complexity: O(dataset size / parallelism)

        Args:
            cols: Names of the columns to select. If a name isn't in the
                dataset schema, an exception is raised. Columns also should be unique.
            compute: This argument is deprecated. Use ``concurrency`` argument.
            concurrency: The maximum number of Ray workers to use concurrently.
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
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details. This argument is deprecated and will be
                removed in Ray 2.64.

        Returns:
            A new :class:`Dataset` composed with the specified columns.
        """  # noqa: E501
        from ray.data.expressions import col

        _warn_on_ray_remote_args(ray_remote_args)

        if isinstance(cols, str):
            exprs = [col(cols)]
        elif isinstance(cols, list):
            if not all(isinstance(col, str) for col in cols):
                raise ValueError(
                    "select_columns requires all elements of 'cols' to be strings."
                )
            if len(cols) != len(set(cols)):
                raise ValueError(
                    "select_columns expected unique column names, "
                    f"got duplicate column names: {cols}"
                )
            exprs = [col(c) for c in cols]
        else:
            raise TypeError(
                "select_columns requires 'cols' to be a string or a list of strings."
            )
        compute = TaskPoolStrategy(size=concurrency)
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

        select_op = Project(
            exprs=exprs,
            input_dependencies=[self._logical_plan.dag],
            compute=compute,
            ray_remote_args=ray_remote_args,
        )
        logical_plan = LogicalPlan(select_op, self.context)
        return Dataset._from_parent(self, logical_plan)

    @PublicAPI(api_group=BT_API_GROUP)
    def rename_columns(
        self,
        names: Union[List[str], Dict[str, str]],
        *,
        concurrency: Optional[Union[int, Tuple[int, int], Tuple[int, int, int]]] = None,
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
        """Rename columns in the dataset.

        Examples:

            >>> import ray
            >>> ds = ray.data.read_parquet("s3://anonymous@ray-example-data/iris.parquet")
            >>> ds.schema()
            Column        Type
            ------        ----
            sepal.length  double
            sepal.width   double
            petal.length  double
            petal.width   double
            variety       string

            You can pass a dictionary mapping old column names to new column names.

            >>> ds.rename_columns({"variety": "category"}).schema()
            Column        Type
            ------        ----
            sepal.length  double
            sepal.width   double
            petal.length  double
            petal.width   double
            category      string

            Or you can pass a list of new column names.

            >>> ds.rename_columns(
            ...     ["sepal_length", "sepal_width", "petal_length", "petal_width", "variety"]
            ... ).schema()
            Column        Type
            ------        ----
            sepal_length  double
            sepal_width   double
            petal_length  double
            petal_width   double
            variety       string

        Args:
            names: A dictionary that maps old column names to new column names, or a
                list of new column names.
            concurrency: The maximum number of Ray workers to use concurrently.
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
                Ray (e.g., num_gpus=1 to request GPUs for the map tasks). See
                :func:`ray.remote` for details. This argument is deprecated and will be
                removed in Ray 2.64.

        Returns:
            A new :class:`Dataset` with the specified columns renamed.
        """  # noqa: E501

        _warn_on_ray_remote_args(ray_remote_args)

        if isinstance(names, dict):
            if not names:
                raise ValueError("rename_columns received 'names' with no entries.")

            if len(names.values()) != len(set(names.values())):
                raise ValueError(
                    f"rename_columns received duplicate values in the 'names': {names}"
                )

            if not all(
                isinstance(k, str) and isinstance(v, str) for k, v in names.items()
            ):
                raise ValueError(
                    "rename_columns requires both keys and values in the 'names' "
                    "to be strings."
                )

            exprs = [col(prev)._rename(new) for prev, new in names.items()]

        elif isinstance(names, list):
            if not names:
                raise ValueError(
                    "rename_columns requires 'names' with at least one column name."
                )

            if len(names) != len(set(names)):
                raise ValueError(
                    f"rename_columns received duplicate values in the 'names': {names}"
                )

            if not all(isinstance(col, str) for col in names):
                raise ValueError(
                    "rename_columns requires all elements in the 'names' to be strings."
                )

            current_names = self.schema().names
            if len(current_names) != len(names):
                raise ValueError(
                    f"rename_columns requires 'names': {names} length match current "
                    f"schema names: {current_names}."
                )

            exprs = [col(prev)._rename(new) for prev, new in zip(current_names, names)]
        else:
            raise TypeError(
                f"rename_columns expected names to be either List[str] or "
                f"Dict[str, str], got {type(names)}."
            )

        if concurrency is not None and not isinstance(concurrency, int):
            raise ValueError(
                f"Expected `concurrency` to be an integer or `None`, but "
                f"got {concurrency}."
            )

        # Construct the plan and project operation

        compute = TaskPoolStrategy(size=concurrency)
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

        select_op = Project(
            exprs=[StarExpr(), *exprs],
            input_dependencies=[self._logical_plan.dag],
            compute=compute,
            ray_remote_args=ray_remote_args,
        )
        logical_plan = LogicalPlan(select_op, self.context)
        return Dataset._from_parent(self, logical_plan)
