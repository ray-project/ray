"""Grouping, and aggregations that reduce rows to values.

API group: Grouped and Global Aggregations.
"""

from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Tuple,
    Union,
)

from ray.data._internal.planner.exchange.sort_task_spec import SortKey
from ray.data._internal.util import AllToAllAPI, ConsumptionAPI
from ray.data.aggregate import (
    AggregateFn,
    AggregateFnV2,
    Max,
    Mean,
    Min,
    Std,
    Sum,
    Unique,
)
from ray.data.block import U
from ray.data.dataset.api_groups import GGA_API_GROUP
from ray.data.dataset.base import _DatasetBase
from ray.data.datatype import DataType
from ray.util.annotations import PublicAPI

if TYPE_CHECKING:
    from ray.data.grouped_data import GroupedData
    from ray.data.stats import DatasetSummary


class _AggregateMixin(_DatasetBase):
    """Groups rows and computes aggregations."""

    @AllToAllAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def groupby(
        self,
        key: Union[str, List[str], None],
        num_partitions: Optional[int] = None,
    ) -> "GroupedData":
        """Group rows of a :class:`Dataset` according to a column.

        Use this method to transform data based on a
        categorical variable.

        .. tip::

            Grouping hash-shuffles the dataset by key. Under
            ``ShuffleStrategy.SHUFFLE_V2`` the shuffle goes through
            :ref:`disk-based shuffle <disk-based-shuffle>` by default, so it isn't
            bounded by the cluster's aggregate object-store memory. Shuffling
            through the object store instead
            (``ray.data.DataContext.get_current().use_disk_based_hash_shuffle = False``
            or ``RAY_DATA_ENABLE_DISK_SHUFFLE=0``) is deprecated and will be
            removed in Ray 2.64.

        Examples:

            >>> import pandas as pd
            >>> import ray
            >>> def normalize_variety(group: pd.DataFrame) -> pd.DataFrame:
            ...     for feature in group.drop(columns=["variety"]).columns:
            ...         group[feature] = group[feature] / group[feature].abs().max()
            ...     return group
            >>> ds = (
            ...     ray.data.read_parquet("s3://anonymous@ray-example-data/iris.parquet")
            ...     .groupby("variety")
            ...     .map_groups(normalize_variety, batch_format="pandas")
            ... )

        Time complexity: O(dataset size * log(dataset size / parallelism))

        Args:
            key: A column name or list of column names.
                If this is ``None``, place all rows in a single group.

            num_partitions: Number of partitions data will be partitioned into (only
                relevant if hash-shuffling strategy is used). When not set defaults
                to `DataContext.min_parallelism`.

        Returns:
            A lazy :class:`~ray.data.grouped_data.GroupedData`.

        .. seealso::

            :meth:`~ray.data.grouped_data.GroupedData.map_groups`
                Call this method to transform groups of data.
        """
        from ray.data.grouped_data import GroupedData

        # Always allow None since groupby interprets that as grouping all
        # records into a single global group.
        if key is not None:
            # Fetching the schema can trigger execution, so don't fetch it for
            # input validation.
            SortKey(key).validate_schema(self.schema(fetch_if_missing=False))

        if num_partitions is not None and num_partitions <= 0:
            raise ValueError("`num_partitions` must be a positive integer")

        return GroupedData(self, key, num_partitions=num_partitions)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def unique(self, column: str, ignore_nulls: bool = False) -> List[Any]:
        """List the unique elements in a given column.

        Examples:

            >>> import ray
            >>> ds = ray.data.from_items([1, 2, 3, 2, 3])
            >>> sorted(ds.unique("item"))
            [1, 2, 3]

            This function is very useful for computing labels
            in a machine learning dataset:

            >>> import ray
            >>> ds = ray.data.read_csv("s3://anonymous@ray-example-data/iris.csv")
            >>> sorted(ds.unique("target"))
            [0, 1, 2]

            One common use case is to convert the class labels
            into integers for training and inference:

            >>> classes = {0: 'Setosa', 1: 'Versicolor', 2: 'Virginica'}
            >>> def preprocessor(df, classes):
            ...     df["variety"] = df["target"].map(classes)
            ...     return df
            >>> train_ds = ds.map_batches(
            ...     preprocessor, fn_kwargs={"classes": classes}, batch_format="pandas", batch_size="auto")
            >>> train_ds.sort("sepal length (cm)").take(1)  # Sort to make it deterministic
            [{'sepal length (cm)': 4.3, ..., 'variety': 'Setosa'}]

        Time complexity: O(dataset size / parallelism)

        Args:
            column: The column to collect unique elements over.
            ignore_nulls: If ``True``, ignore null values in the column.

        Returns:
            A list with unique elements in the given column.
        """  # noqa: E501
        ret = self._aggregate_on(Unique, column, ignore_nulls=ignore_nulls)
        return self._aggregate_result(ret) or []

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def aggregate(self, *aggs: AggregateFn) -> Union[Any, Dict[str, Any]]:
        """Aggregate values using one or more functions.

        Use this method to compute metrics like the product of a column.

        Examples:

            >>> import ray
            >>> from ray.data.aggregate import AggregateFn
            >>> ds = ray.data.from_items([{"number": i} for i in range(1, 10)])
            >>> aggregation = AggregateFn(
            ...     init=lambda column: 1,
            ...     # Apply this to each row to produce a partial aggregate result
            ...     accumulate_row=lambda a, row: a * row["number"],
            ...     # Apply this to merge partial aggregate results into a final result
            ...     merge=lambda a1, a2: a1 * a2,
            ...     name="prod"
            ... )
            >>> print(ds.aggregate(aggregation))
            {'prod': 362880}

        Time complexity: O(dataset size / parallelism)

        Args:
            *aggs: :class:`Aggregations <ray.data.aggregate.AggregateFn>` to perform.

        Returns:
            A ``dict`` where each each value is an aggregation for a given column.
        """
        ret = self.groupby(None).aggregate(*aggs).take(1)
        return ret[0] if len(ret) > 0 else None

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def sum(
        self, on: Optional[Union[str, List[str]]] = None, ignore_nulls: bool = True
    ) -> Union[Any, Dict[str, Any]]:
        """Compute the sum of one or more columns.

        Examples:
            >>> import ray
            >>> ray.data.range(100).sum("id")
            4950
            >>> ray.data.from_items([
            ...     {"A": i, "B": i**2}
            ...     for i in range(100)
            ... ]).sum(["A", "B"])
            {'sum(A)': 4950, 'sum(B)': 328350}

        Args:
            on: a column name or a list of column names to aggregate.
            ignore_nulls: Whether to ignore null values. If ``True``, null
                values are ignored when computing the sum. If ``False``,
                when a null value is encountered, the output is ``None``.
                Ray Data considers ``np.nan``, ``None``, and ``pd.NaT`` to be null
                values. Default is ``True``.

        Returns:
            The sum result.

            For different values of ``on``, the return varies:

            - ``on=None``: a dict containing the column-wise sum of all
              columns,
            - ``on="col"``: a scalar representing the sum of all items in
              column ``"col"``,
            - ``on=["col_1", ..., "col_n"]``: an n-column ``dict``
              containing the column-wise sum of the provided columns.

            If the dataset is empty, all values are null. If ``ignore_nulls`` is
            ``False`` and any value is null, then the output is ``None``.
        """
        ret = self._aggregate_on(Sum, on, ignore_nulls=ignore_nulls)
        return self._aggregate_result(ret)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def min(
        self, on: Optional[Union[str, List[str]]] = None, ignore_nulls: bool = True
    ) -> Union[Any, Dict[str, Any]]:
        """Return the minimum of one or more columns.

        Examples:
            >>> import ray
            >>> ray.data.range(100).min("id")
            0
            >>> ray.data.from_items([
            ...     {"A": i, "B": i**2}
            ...     for i in range(100)
            ... ]).min(["A", "B"])
            {'min(A)': 0, 'min(B)': 0}

        Args:
            on: a column name or a list of column names to aggregate.
            ignore_nulls: Whether to ignore null values. If ``True``, null
                values are ignored when computing the min; if ``False``,
                when a null value is encountered, the output is ``None``.
                This method considers ``np.nan``, ``None``, and ``pd.NaT`` to be null
                values. Default is ``True``.

        Returns:
            The min result.

            For different values of ``on``, the return varies:

            - ``on=None``: an dict containing the column-wise min of
              all columns,
            - ``on="col"``: a scalar representing the min of all items in
              column ``"col"``,
            - ``on=["col_1", ..., "col_n"]``: an n-column dict
              containing the column-wise min of the provided columns.

            If the dataset is empty, all values are null. If ``ignore_nulls`` is
            ``False`` and any value is null, then the output is ``None``.
        """
        ret = self._aggregate_on(Min, on, ignore_nulls=ignore_nulls)
        return self._aggregate_result(ret)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def max(
        self, on: Optional[Union[str, List[str]]] = None, ignore_nulls: bool = True
    ) -> Union[Any, Dict[str, Any]]:
        """Return the maximum of one or more columns.

        Examples:
            >>> import ray
            >>> ray.data.range(100).max("id")
            99
            >>> ray.data.from_items([
            ...     {"A": i, "B": i**2}
            ...     for i in range(100)
            ... ]).max(["A", "B"])
            {'max(A)': 99, 'max(B)': 9801}

        Args:
            on: a column name or a list of column names to aggregate.
            ignore_nulls: Whether to ignore null values. If ``True``, null
                values are ignored when computing the max; if ``False``,
                when a null value is encountered, the output is ``None``.
                This method considers ``np.nan``, ``None``, and ``pd.NaT`` to be null
                values. Default is ``True``.

        Returns:
            The max result.

            For different values of ``on``, the return varies:

            - ``on=None``: an dict containing the column-wise max of
              all columns,
            - ``on="col"``: a scalar representing the max of all items in
              column ``"col"``,
            - ``on=["col_1", ..., "col_n"]``: an n-column dict
              containing the column-wise max of the provided columns.

            If the dataset is empty, all values are null. If ``ignore_nulls`` is
            ``False`` and any value is null, then the output is ``None``.
        """
        ret = self._aggregate_on(Max, on, ignore_nulls=ignore_nulls)
        return self._aggregate_result(ret)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def mean(
        self, on: Optional[Union[str, List[str]]] = None, ignore_nulls: bool = True
    ) -> Union[Any, Dict[str, Any]]:
        """Compute the mean of one or more columns.

        Examples:
            >>> import ray
            >>> ray.data.range(100).mean("id")
            49.5
            >>> ray.data.from_items([
            ...     {"A": i, "B": i**2}
            ...     for i in range(100)
            ... ]).mean(["A", "B"])
            {'mean(A)': 49.5, 'mean(B)': 3283.5}

        Args:
            on: a column name or a list of column names to aggregate.
            ignore_nulls: Whether to ignore null values. If ``True``, null
                values are ignored when computing the mean; if ``False``,
                when a null value is encountered, the output is ``None``.
                This method considers ``np.nan``, ``None``, and ``pd.NaT`` to be null
                values. Default is ``True``.

        Returns:
            The mean result.

            For different values of ``on``, the return varies:

            - ``on=None``: an dict containing the column-wise mean of
              all columns,
            - ``on="col"``: a scalar representing the mean of all items in
              column ``"col"``,
            - ``on=["col_1", ..., "col_n"]``: an n-column dict
              containing the column-wise mean of the provided columns.

            If the dataset is empty, all values are null. If ``ignore_nulls`` is
            ``False`` and any value is null, then the output is ``None``.
        """
        ret = self._aggregate_on(Mean, on, ignore_nulls=ignore_nulls)
        return self._aggregate_result(ret)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP)
    def std(
        self,
        on: Optional[Union[str, List[str]]] = None,
        ddof: int = 1,
        ignore_nulls: bool = True,
    ) -> Union[Any, Dict[str, Any]]:
        """Compute the standard deviation of one or more columns.

        .. note::
            This method uses Welford's online method for an accumulator-style
            computation of the standard deviation. This method has
            numerical stability, and is computable in a single pass. This may give
            different (but more accurate) results than NumPy, Pandas, and sklearn, which
            use a less numerically stable two-pass algorithm.
            To learn more, see
            `the Wikapedia article <https://en.wikipedia.org/wiki/Algorithms_for_calculating_variance#Welford's_online_algorithm>`_.

        Examples:
            >>> import ray
            >>> round(ray.data.range(100).std("id", ddof=0), 5)
            28.86607
            >>> result = ray.data.from_items([
            ...     {"A": i, "B": i**2}
            ...     for i in range(100)
            ... ]).std(["A", "B"])
            >>> [(key, round(value, 10)) for key, value in result.items()]
            [('std(A)', 29.0114919759), ('std(B)', 2968.1748039269)]

        Args:
            on: a column name or a list of column names to aggregate.
            ddof: Delta Degrees of Freedom. The divisor used in calculations
                is ``N - ddof``, where ``N`` represents the number of elements.
            ignore_nulls: Whether to ignore null values. If ``True``, null
                values are ignored when computing the std; if ``False``,
                when a null value is encountered, the output is ``None``.
                This method considers ``np.nan``, ``None``, and ``pd.NaT`` to be null
                values. Default is ``True``.

        Returns:
            The standard deviation result.

            For different values of ``on``, the return varies:

            - ``on=None``: an dict containing the column-wise std of
              all columns,
            - ``on="col"``: a scalar representing the std of all items in
              column ``"col"``,
            - ``on=["col_1", ..., "col_n"]``: an n-column dict
              containing the column-wise std of the provided columns.

            If the dataset is empty, all values are null. If ``ignore_nulls`` is
            ``False`` and any value is null, then the output is ``None``.
        """  # noqa: E501
        ret = self._aggregate_on(Std, on, ignore_nulls=ignore_nulls, ddof=ddof)
        return self._aggregate_result(ret)

    @AllToAllAPI
    @ConsumptionAPI
    @PublicAPI(api_group=GGA_API_GROUP, stability="alpha")
    def summary(
        self,
        columns: Optional[List[str]] = None,
        override_dtype_agg_mapping: Optional[
            Dict[DataType, Callable[[str], List[AggregateFnV2]]]
        ] = None,
    ) -> "DatasetSummary":
        """Generate a statistical summary of the dataset, organized by data type.

        This method computes various statistics for different column dtypes:

        - For numerical dtypes (int*, float*, decimal, bool): count, mean, min, max, std, approx_quantile (median), missing%, zero%
        - For string and binary dtypes: count, missing%, approx_top_k (top 10 values)
        - For temporal dtypes (timestamp, date, time, duration): count, min, max, missing%
        - For other dtypes: count, missing%, approx_top_k

        You can customize the aggregations performed for specific data types using the
        `override_dtype_agg_mapping` parameter.

        The summary separates statistics into two tables:
        - Schema-matching stats: Statistics that preserve the original column type (e.g., min/max for integers)
        - Schema-changing stats: Statistics that change the type (e.g., mean converts int to float)

        Examples:
            >>> import ray
            >>> ds = ray.data.from_items([
            ...     {"age": 25, "salary": 50000, "name": "Alice", "city": "NYC"},
            ...     {"age": 30, "salary": 60000, "name": None, "city": "LA"},
            ...     {"age": 0, "salary": None, "name": "Bob", "city": None},
            ... ])
            >>> summary = ds.summary()
            >>> # Get combined pandas DataFrame with all statistics
            >>> summary.to_pandas()  # doctest: +SKIP
                      statistic        age                         city                           name        salary
            0  approx_quantile[0]  25.000000                         None                           None  60000.000000
            1      approx_topk[0]        NaN   {'city': 'LA', 'count': 1}    {'count': 1, 'name': 'Bob'}           NaN
            2      approx_topk[1]        NaN  {'city': 'NYC', 'count': 1}  {'count': 1, 'name': 'Alice'}           NaN
            3               count   3.000000                            3                              3      3.000000
            4                 max  30.000000                          NaN                            NaN  60000.000000
            5                mean  18.333333                         None                           None  55000.000000
            6                 min   0.000000                          NaN                            NaN  50000.000000
            7         missing_pct   0.000000                    33.333333                      33.333333     33.333333
            8                 std  13.123346                         None                           None   5000.000000
            9            zero_pct  33.333333                         None                           None      0.000000

            >>> # Access individual column statistics
            >>> summary.get_column_stats("age")  # doctest: +SKIP
            statistic               value
            0   approx_quantile[0]  25.000000
            1       approx_topk[0]        NaN
            2       approx_topk[1]        NaN
            3                count   3.000000
            4                  max  30.000000
            5                 mean  18.333333
            6                  min   0.000000
            7          missing_pct   0.000000
            8                  std  13.123346
            9            zero_pct  33.333333

            Custom aggregations for specific types:

            >>> from ray.data.datatype import DataType
            >>> from ray.data.aggregate import Sum, Count
            >>> # Override aggregations for int64 columns
            >>> custom_mapping = {
            ...     DataType.int64(): lambda col: [Count(on=col), Sum(on=col)]
            ... }
            >>> summary = ds.summary(override_dtype_agg_mapping=custom_mapping)

        Args:
            columns: Optional list of column names to include in the summary.
                If None, all columns will be included.
            override_dtype_agg_mapping: Optional mapping from DataType to factory
                functions. Each factory function takes a column name and returns a
                list of aggregators for that column. This will be merged with the
                default mapping, with user-provided mappings taking precedence.

        Returns:
            A DatasetSummary object with methods to access statistics and the
            original dataset schema. Use `to_pandas()` to get all statistics
            as a DataFrame, or `get_column_stats(col)` for a specific column
        """
        from ray.data.stats import (
            DatasetSummary,
            _build_summary_table,
            _dtype_aggregators_for_dataset,
            _parse_summary_stats,
        )

        # Compute aggregations
        dtype_aggs = _dtype_aggregators_for_dataset(
            self.schema(),
            columns=columns,
            dtype_agg_mapping=override_dtype_agg_mapping,
        )

        if not dtype_aggs.aggregators:
            raise ValueError(
                "summary() requires at least one column with a supported type. "
                f"Columns provided: {columns if columns is not None else 'all'}. "
                "Check that the specified columns exist and have supported types "
                "(numeric, string, binary, or temporal). Columns with None or "
                "object types are skipped."
            )

        aggs_dataset = self.groupby(None).aggregate(*dtype_aggs.aggregators)
        agg_result = aggs_dataset.take(1)[0]

        # Separate statistics by whether they preserve original column types
        original_schema = self.schema().base_schema
        agg_schema = aggs_dataset.schema().base_schema
        (
            schema_matching_stats,
            schema_changing_stats,
            all_columns,
        ) = _parse_summary_stats(
            agg_result, original_schema, agg_schema, dtype_aggs.aggregators
        )

        # Build PyArrow tables
        schema_matching_table = _build_summary_table(
            schema_matching_stats, all_columns, original_schema, preserve_types=True
        )
        schema_changing_table = _build_summary_table(
            schema_changing_stats, all_columns, original_schema, preserve_types=False
        )

        return DatasetSummary(
            _stats_matching_column_dtype=schema_matching_table,
            _stats_mismatching_column_dtype=schema_changing_table,
            dataset_schema=original_schema,
            columns=list(all_columns),
        )

    def _aggregate_on(
        self, agg_cls: type, on: Optional[Union[str, List[str]]], *args, **kwargs
    ):
        """Helper for aggregating on a particular subset of the dataset.

        This validates the `on` argument, and converts a list of column names
        or lambdas to a multi-aggregation. A null `on` results in a
        multi-aggregation on all columns for an Arrow Dataset, and a single
        aggregation on the entire row for a simple Dataset.
        """
        aggs = self._build_multicolumn_aggs(agg_cls, on, *args, **kwargs)
        return self.aggregate(*aggs)

    def _build_multicolumn_aggs(
        self,
        agg_cls: type,
        on: Optional[Union[str, List[str]]],
        *args,
        skip_cols: Optional[List[str]] = None,
        **kwargs,
    ):
        """Build set of aggregations for applying a single aggregation to
        multiple columns.
        """
        # Expand None into an aggregation for each column.
        if on is None:
            schema = self.schema(fetch_if_missing=True)
            if schema is not None and not isinstance(schema, type):
                if not skip_cols:
                    skip_cols = []
                if len(schema.names) > 0:
                    on = [col for col in schema.names if col not in skip_cols]

        if not isinstance(on, list):
            on = [on]

        if len(on) == 0:
            raise ValueError("At least 1 column to aggregate on has to be provided")

        return [agg_cls(on_, *args, **kwargs) for on_ in on]

    def _aggregate_result(self, result: Union[Tuple, Mapping]) -> U:
        if result is not None and len(result) == 1:
            if isinstance(result, tuple):
                return result[0]
            else:
                # NOTE (kfstorm): We cannot call `result[0]` directly on
                # `PandasRow` because indexing a column with position is not
                # supported by pandas.
                return list(result.values())[0]
        else:
            return result
