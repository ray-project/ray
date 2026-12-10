"""Information about a Dataset other than its rows, and how it displays itself.

API group: Inspecting Metadata.
"""

import html
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Union

from ray._private.thirdparty.tabulate.tabulate import tabulate
from ray.data._internal.dataset_repr import (
    build_dataset_ascii_repr,
    build_dataset_summary_repr,
)
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import Count, Project, StreamingSplit
from ray.data._internal.stats import DatasetStats, DatasetStatsSummary
from ray.data._internal.util import ConsumptionAPI, explain_plan
from ray.data.block import _take_first_non_empty_schema
from ray.data.dataset.api_groups import IM_API_GROUP
from ray.data.dataset.base import _DatasetBase
from ray.data.dataset.schema import Schema
from ray.util.annotations import DeveloperAPI, PublicAPI
from ray.widgets import Template
from ray.widgets.util import repr_with_fallback

if TYPE_CHECKING:
    import pyarrow


# ray.data.dataset builds Dataset and MaterializedDataset from the mixins in this
# package, then binds them into this module so that methods can use them.
if TYPE_CHECKING:
    from ray.data.dataset import Dataset, MaterializedDataset


class _MetadataMixin(_DatasetBase):
    """Reports the schema, size, statistics and plan of a Dataset."""

    @ConsumptionAPI(
        if_more_than_read=True,
        datasource_metadata="row count",
        pattern="Examples:",
    )
    @PublicAPI(api_group=IM_API_GROUP)
    def count(self) -> int:
        """Count the number of rows in the dataset.

        For Datasets which only read Parquet files (created with
        :meth:`~ray.data.read_parquet`), this method reads the file metadata to
        efficiently count the number of rows without reading in the entire data.
        A plain read with ``merge_schema=True`` may use row counts recorded
        during planning; files changed or removed afterwards may not be reflected.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10)
            >>> ds.count()
            10

        Returns:
            The number of records in the dataset.
        """
        # Handle empty dataset.
        if self._logical_plan.initial_num_blocks() == 0:
            return 0

        # For parquet, we can return the count directly from metadata.
        meta_count = self._meta_count()
        if meta_count is not None:
            return meta_count

        from ray.data._internal.logical.operators.read_operator import (
            ListFiles,
            ReadFiles,
        )

        read = self._logical_plan.dag
        if (
            isinstance(read, ReadFiles)
            and read.planned_num_rows is not None
            and read.block_udf is None
            and self.context.checkpoint_config is None
            and read.scanner.metadata_row_count_is_exact()
            and read.get_projection_map() is None
            and isinstance(read.input_dependencies[0], ListFiles)
        ):
            listing = read.input_dependencies[0]
            if (
                listing.partition_filter is None
                and listing.predicate is None
                and listing.limit is None
                and listing.partition_pruner is None
                and listing.projected_columns is None
            ):
                return read.planned_num_rows

        # NOTE: Project the dataset to avoid the need to carry actual
        #       data when we're only interested in the total count
        count_op = Count(
            input_dependencies=[
                Project(exprs=[], input_dependencies=[self._logical_plan.dag])
            ]
        )
        logical_plan = LogicalPlan(count_op, self.context)
        count_ds = Dataset._from_parent(self, logical_plan)

        count = 0
        for batch in count_ds.iter_batches(batch_size=None):
            assert Count.COLUMN_NAME in batch, (
                "Outputs from the 'Count' logical operator should contain a column "
                f"named '{Count.COLUMN_NAME}'"
            )
            count += batch[Count.COLUMN_NAME].sum()
        # Explicitly cast to int to avoid returning `np.int64`, which is the result
        # from calculating `sum()` from numpy batches.
        return int(count)

    def _base_schema(
        self, fetch_if_missing: bool = True
    ) -> Optional[Union[type, "pyarrow.lib.Schema"]]:
        """Gets the underlying raw schema value not wrapped in Schema class."""
        config = self._logical_plan.context.checkpoint_config
        generated_id = config.generated_id_column if config is not None else None
        base_schema = self._cache.get_schema(
            self._logical_plan.dag, generated_id=generated_id
        )
        if base_schema is None:
            base_schema = self._logical_plan.dag.infer_schema()

        # ``BindGeneratedIdColumn`` adds the configured generated ID column
        # when the plan is optimized for execution, possibly after this
        # dataset was built (Ray Train sets ``checkpoint_config`` on built
        # datasets). Re-infer over the bound plan when the column is missing
        # from the current answer, so the schema matches the rows execution
        # produces — also when the schema was cached before the config was
        # set.
        schema_names = getattr(base_schema, "names", None)
        if generated_id is not None and (
            schema_names is None or generated_id not in schema_names
        ):
            # Lazy import: the rules package imports back into ``ray.data``.
            from ray.data._internal.logical.rules.bind_generated_id_column import (
                BindGeneratedIdColumn,
            )

            bound_plan = BindGeneratedIdColumn().apply(self._logical_plan)
            if bound_plan is not self._logical_plan:
                bound_schema = bound_plan.dag.infer_schema()
                # ``None`` when an op erases the schema (e.g. a UDF). The
                # current answer may come from executed blocks and is the
                # best one available; never trade a known schema for None.
                if bound_schema is not None:
                    base_schema = bound_schema

        if base_schema is None and fetch_if_missing:
            # Lazily execute only the first block to minimize computation.
            # We achieve this by appending a Limit[1] operation to a copy of
            # this plan, which we then execute to get its schema.
            dag = self._logical_plan.dag
            if isinstance(dag, StreamingSplit):
                # Unwrap StreamingSplit since it is a terminal operator
                # that cannot be wrapped into other ops like Limit.
                dag = dag.input_dependencies[0]
                limited_ds = Dataset(
                    LogicalPlan(dag, self.context),
                    self.context,
                    DatasetStats(metadata={}, parent=None),
                ).limit(1)
            else:
                limited_ds = self.limit(1)
            iter_ref_bundles, _, executor = limited_ds._execute_to_iterator()
            if executor is not None:
                # Make sure executor is fully shutdown upon exiting
                with executor:
                    base_schema = _take_first_non_empty_schema(
                        bundle.schema for bundle in iter_ref_bundles
                    )
        if base_schema is not None:
            self._cache.set_schema(
                self._logical_plan.dag, base_schema, generated_id=generated_id
            )
        return base_schema

    @ConsumptionAPI(
        if_more_than_read=True,
        datasource_metadata="schema",
        extra_condition="or if ``fetch_if_missing=True`` (the default)",
        pattern="Time complexity:",
    )
    @PublicAPI(api_group=IM_API_GROUP)
    def schema(self, fetch_if_missing: bool = True) -> Optional["Schema"]:
        """Return the schema of the dataset.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10)
            >>> ds.schema()
            Column  Type
            ------  ----
            id      int64

        Time complexity: O(1)

        Args:
            fetch_if_missing: If True, synchronously fetch the schema if it's
                not known. If False, None is returned if the schema is not known.
                Default is True.

        Returns:
            The :class:`ray.data.Schema` class of the records, or None if the
            schema is not known and fetch_if_missing is False.
        """
        base_schema = self._base_schema(fetch_if_missing=fetch_if_missing)
        if base_schema is not None:
            return Schema(base_schema, data_context=self.context)
        return None

    @ConsumptionAPI(
        if_more_than_read=True,
        datasource_metadata="schema",
        extra_condition="or if ``fetch_if_missing=True`` (the default)",
        pattern="Time complexity:",
    )
    @PublicAPI(api_group=IM_API_GROUP)
    def columns(self, fetch_if_missing: bool = True) -> Optional[List[str]]:
        """Returns the columns of this Dataset.

        Time complexity: O(1)

        Example:
            >>> import ray
            >>> # Create dataset from synthetic data.
            >>> ds = ray.data.range(1000)
            >>> ds.columns()
            ['id']

        Args:
            fetch_if_missing: If True, synchronously fetch the column names from the
                schema if it's not known. If False, None is returned if the schema is
                not known. Default is True.

        Returns:
            A list of the column names for this Dataset or None if schema is not known
            and `fetch_if_missing` is False.

        """
        schema = self.schema(fetch_if_missing=fetch_if_missing)
        if schema is not None:
            return schema.names
        return None

    @PublicAPI(api_group=IM_API_GROUP)
    def num_blocks(self) -> int:
        """Return the number of blocks of this :class:`Dataset`.

        This method is only implemented for :class:`~ray.data.MaterializedDataset`,
        since the number of blocks may dynamically change during execution.
        For instance, during read and transform operations, Ray Data may dynamically
        adjust the number of blocks to respect memory limits, increasing the
        number of blocks at runtime.

        Returns:
            The number of blocks of this :class:`Dataset`.
        """
        raise NotImplementedError(
            "Number of blocks is only available for `MaterializedDataset`,"
            "because the number of blocks may dynamically change during execution."
            "Call `ds.materialize()` to get a `MaterializedDataset`."
        )

    @ConsumptionAPI
    @PublicAPI(api_group=IM_API_GROUP)
    def size_bytes(self) -> int:
        """Return the in-memory size of the dataset.

        Examples:
            >>> import ray
            >>> ds = ray.data.range(10)
            >>> ds.size_bytes()
            80

        Returns:
            The in-memory size of the dataset in bytes.
        """
        # If the size is known from metadata, return it.
        if self._logical_plan.dag.infer_metadata().size_bytes is not None:
            return self._logical_plan.dag.infer_metadata().size_bytes

        cached = self._cache.get_size_bytes(self._logical_plan.dag)
        if cached is not None:
            return cached
        return self._execute().size_bytes()

    @ConsumptionAPI
    @PublicAPI(api_group=IM_API_GROUP)
    def input_files(self) -> List[str]:
        """Return the list of input files for the dataset.

        Examples:
            >>> import ray
            >>> ds = ray.data.read_binary_files(
            ...     "s3://anonymous@ray-example-data/pdf-sample_0.pdf"
            ... )
            >>> ds.input_files()
            ['ray-example-data/pdf-sample_0.pdf']

        Returns:
            The list of input files used to create the dataset, or an empty
            list if the input files is not known.
        """
        return self._logical_plan.input_files() or []

    @PublicAPI(api_group=IM_API_GROUP)
    def stats(self) -> str:
        """Returns a string containing execution timing information.

        Note that this does not trigger execution, so if the dataset has not yet
        executed, an empty string is returned.

        Examples:

        >>> import ray
        >>> ds = ray.data.range(10)
        >>> ds.stats()
        ''
        >>> ds = ds.materialize()
        >>> print(ds.stats())
        Operator 1 ReadRange...: ... tasks executed, ... blocks produced in ...
        * Remote wall time: ...

        Returns:
            A string containing execution timing information, or an empty string if
            the dataset has not been executed.
        """
        return self.get_stats_summary().to_string()

    @PublicAPI(api_group=IM_API_GROUP, stability="alpha")
    def explain(self) -> None:
        """Show the logical plan and physical plan of the dataset.

        Examples:

        >>> import ray
        >>> from ray.data import Dataset
        >>> ds: Dataset = ray.data.range(10,  override_num_blocks=10)
        >>> ds = ds.map(lambda x: x + 1)
        >>> ds.explain()
        <BLANKLINE>
        -------- Logical Plan --------
        MapRows[Map(<lambda>)]
        +- Read[ReadRange]
        <BLANKLINE>
        -------- Logical Plan (Optimized) --------
        MapRows[Map(<lambda>)]
        +- Read[ReadRange]
        <BLANKLINE>
        -------- Physical Plan --------
        TaskPoolMapOperator[Map(<lambda>)]
        +- TaskPoolMapOperator[ReadRange]
           +- InputDataBuffer[Input]
        <BLANKLINE>
        -------- Physical Plan (Optimized) --------
        TaskPoolMapOperator[ReadRange->Map(<lambda>)]
        +- InputDataBuffer[Input]
        <BLANKLINE>
        """
        print(explain_plan(self._logical_plan))

    def _get_stats_summary(self) -> DatasetStatsSummary:
        return self._raw_stats().to_summary()

    @DeveloperAPI
    def get_stats_summary(self, detail: bool = False) -> DatasetStatsSummary:
        """Get stats summary from dataset, handling both streaming and plan stats.

        After materialize() with streaming execution, stats are stored in
        _current_executor. This method returns the correct stats summary
        regardless of execution mode.

        Args:
            detail: If True, also collect scheduling overhead statistics
                via the Ray State API.

        Returns:
            DatasetStatsSummary object containing execution statistics.
        """
        if self._current_executor:
            summary = self._current_executor.get_stats().to_summary()
        elif self._write_ds is not None and self._write_ds._has_computed_output():
            summary = self._write_ds.get_stats_summary(detail=detail)
        else:
            summary = self._raw_stats().to_summary()

        if detail:
            from ray.data._internal.scheduling_overhead import (
                collect_scheduling_overhead,
            )

            op_names = [op.operator_name for op in summary.operators_stats]
            overhead_by_op = collect_scheduling_overhead(op_names)
            for op in summary.operators_stats:
                if op.operator_name in overhead_by_op:
                    op.scheduling_overhead = overhead_by_op[op.operator_name]

        return summary

    @repr_with_fallback(["ipywidgets", "8"])
    def _repr_mimebundle_(self, **kwargs: Any) -> Dict[str, Any]:
        """Return a mimebundle with an ipywidget repr and a simple text repr.

        Depending on the frontend where the data is being displayed,
        different mimetypes are used from this bundle.
        See https://ipython.readthedocs.io/en/stable/config/integrating.html
        for information about this method, and
        https://ipywidgets.readthedocs.io/en/latest/embedding.html
        for more information about the jupyter widget mimetype.

        Args:
            **kwargs: Additional arguments passed to the widget's _repr_mimebundle_ method.

        Returns:
            A mimebundle containing an ipywidget repr and a simple text repr.
        """
        import ipywidgets

        title = ipywidgets.HTML(f"<h2>{self.__class__.__name__}</h2>")
        tab = self._tab_repr_()
        widget = ipywidgets.VBox([title, tab], layout=ipywidgets.Layout(width="100%"))

        # Get the widget mime bundle, but replace the plaintext
        # with the Datastream repr
        bundle = widget._repr_mimebundle_(**kwargs)
        bundle.update(
            {
                "text/plain": repr(self),
            }
        )
        return bundle

    def _tab_repr_(self):
        from ipywidgets import HTML, Tab

        metadata = {
            "num_blocks": self._logical_plan.initial_num_blocks(),
            "num_rows": self._meta_count(),
        }
        # Show metadata if available, but don't trigger execution.
        schema = self.schema(fetch_if_missing=False)
        if schema is None:
            schema_repr = Template("rendered_html_common.html.j2").render(
                content="<h5>Unknown schema</h5>"
            )
        elif isinstance(schema, type):
            schema_repr = Template("rendered_html_common.html.j2").render(
                content=f"<h5>Data type: <code>{html.escape(str(schema))}</code></h5>"
            )
        else:
            schema_data = {}
            for sname, stype in zip(schema.names, schema.types):
                schema_data[sname] = getattr(stype, "__name__", str(stype))

            schema_repr = Template("scrollableTable.html.j2").render(
                table=tabulate(
                    tabular_data=schema_data.items(),
                    tablefmt="html",
                    showindex=False,
                    headers=["Name", "Type"],
                ),
                max_height="300px",
            )

        children = []
        children.append(
            HTML(
                Template("scrollableTable.html.j2").render(
                    table=tabulate(
                        tabular_data=metadata.items(),
                        tablefmt="html",
                        showindex=False,
                        headers=["Field", "Value"],
                    ),
                    max_height="300px",
                )
            )
        )
        children.append(HTML(schema_repr))
        return Tab(children, titles=["Metadata", "Schema"])

    def __repr__(self) -> str:
        return self._tabular_repr()

    def _tabular_repr(self) -> str:
        schema = self.schema(fetch_if_missing=False)
        if schema is None or not isinstance(schema, Schema):
            return build_dataset_summary_repr(self)

        is_materialized = isinstance(self, MaterializedDataset)
        return build_dataset_ascii_repr(self, schema, is_materialized)

    def __str__(self) -> str:
        return repr(self)
