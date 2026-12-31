"""Summary statistics such as count, sum, min, max, mean and quantiles."""

import math
from typing import Any, Callable, List, Optional, Protocol, TypeVar, Union

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ray.data._internal.arrow_aggregation import (
    ArrowAggSpec,
    absmax_input_type,
    absmax_spec,
    count_spec,
    mean_spec,
    minmax_spec,
    quantile_spec,
    std_spec,
    sum_spec,
)
from ray.data._internal.util import is_null
from ray.data.aggregate.base import AggregateFnV2, VectorizedAggregateFnV2
from ray.data.block import (
    AggType,
    Block,
    BlockAccessor,
    BlockColumn,
    BlockColumnAccessor,
    U,
)
from ray.util.annotations import PublicAPI


class _SupportsRichComparison(Protocol):
    def __lt__(self, other: Any) -> bool:
        ...

    def __le__(self, other: Any) -> bool:
        ...

    def __gt__(self, other: Any) -> bool:
        ...

    def __ge__(self, other: Any) -> bool:
        ...


SupportsRichComparisonType = TypeVar(
    "SupportsRichComparisonType", bound=_SupportsRichComparison
)


def _agg_output_field(
    name: str,
    input_schema: "pa.Schema",
    target_col: Optional[str],
    pyarrow_kernel: Callable[[pa.Array], pa.Scalar],
) -> Optional["pa.Field"]:
    """Compute the output field of a scalar reduction aggregator by running
    its PyArrow compute kernel on an empty array of the target column's type.

    Args:
        name: Name of the *output* column the aggregation produces (the
            aggregator's alias, e.g. ``"sum(a)"`` or a user-supplied
            ``alias_name``). This becomes the name of the returned field.
        input_schema: Schema of the aggregator's input (pre-aggregation)
            blocks, used to look up the target column's type.
        target_col: Name of the *input* column being aggregated (the ``on=``
            argument). This is the column the kernel reads, not the group-by
            key. ``None`` for aggregations that don't read a column (e.g.
            ``Count()`` over rows), in which case the type can't be inferred.
        pyarrow_kernel: The PyArrow compute kernel implementing the reduction
            (e.g. ``pc.sum``), run on an empty array to derive the output type.

    Returns:
        The output ``pa.Field`` (``name`` with the inferred type), or ``None``
        if ``target_col`` is ``None``/missing or the pyarrow_kernel rejects the
        column's type (e.g., ``pc.sum`` on a string column).
    """
    if target_col is None:
        return None
    try:
        in_type = input_schema.field(target_col).type
    except (KeyError, ValueError):
        return None
    try:
        result = pyarrow_kernel(pa.array([], type=in_type))
    except (pa.ArrowNotImplementedError, pa.ArrowInvalid, pa.ArrowTypeError):
        # The kernel has no implementation for this column's type
        # (e.g. ``pc.sum`` on a string/struct/list column). Fall back to
        # an unresolved schema rather than masking a real error.
        return None
    out_type = result.type
    return pa.field(name, out_type, nullable=True)


@PublicAPI
class Count(VectorizedAggregateFnV2[int, int]):
    """Defines count aggregation.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import Count
        >>> ds = ray.data.range(100)
        >>> # Schema: {'id': int64}
        >>> ds = ds.add_column(
        ...     "group_key", lambda batch: batch["id"].astype("int64") % 3
        ... )
        >>> # Schema: {'id': int64, 'group_key': int64}
        >>> # Counting all rows:
        >>> result = ds.aggregate(Count())
        >>> # result: {'count()': 100}
        >>> # Counting all rows per group:
        >>> result = ds.groupby("group_key").aggregate(Count(on="id")).take_all()
        >>> # result: [{'group_key': 0, 'count(id)': 34},
        >>> #          {'group_key': 1, 'count(id)': 33},
        >>> #          {'group_key': 2, 'count(id)': 33}]


    Args:
        on: Optional name of the column to count values on. If None, counts rows.
        ignore_nulls: Whether to ignore null values when counting. Only applies if
            `on` is specified. Default is `False` which means `Count()` on a column
            will count nulls by default. To match pandas default behavior of not counting nulls,
            set `ignore_nulls=True`.
        alias_name: Optional name for the resulting column.
    """

    def __init__(
        self,
        on: Optional[str] = None,
        ignore_nulls: bool = False,
        alias_name: Optional[str] = None,
    ):
        super().__init__(
            alias_name if alias_name else f"count({on or ''})",
            on=on,
            ignore_nulls=ignore_nulls,
            zero_factory=lambda: 0,
        )

    def aggregate_block(self, block: Block) -> int:
        block_accessor = BlockAccessor.for_block(block)

        if self._target_col_name is None:
            # In case of global count, simply fetch number of rows
            return block_accessor.num_rows()

        return block_accessor.count(
            self._target_col_name, ignore_nulls=self._ignore_nulls
        )

    def combine(self, current_accumulator: int, new: int) -> int:
        return current_accumulator + new

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        return pa.field(self.name, pa.int64(), nullable=False)

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        return count_spec()  # Count() (no column) counts all rows -> count_all

    def _combine_column(self, accumulator_col: BlockColumn) -> AggType:
        return BlockColumnAccessor.for_column(accumulator_col).sum(
            ignore_nulls=self._ignore_nulls
        )


@PublicAPI
class Sum(VectorizedAggregateFnV2[Union[int, float], Union[int, float]]):
    """Defines sum aggregation.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import Sum
        >>> ds = ray.data.range(100)
        >>> # Schema: {'id': int64}
        >>> ds = ds.add_column(
        ...     "group_key", lambda batch: batch["id"].astype("int64") % 3
        ... )
        >>> # Schema: {'id': int64, 'group_key': int64}
        >>> # Summing all rows per group:
        >>> result = ds.aggregate(Sum(on="id"))
        >>> # result: {'sum(id)': 4950}

    Args:
        on: The name of the numerical column to sum. Must be provided.
        ignore_nulls: Whether to ignore null values during summation. If `True` (default),
                      nulls are skipped. If `False`, the sum will be null if any
                      value in the group is null.
        alias_name: Optional name for the resulting column.
    """

    def __init__(
        self,
        on: Optional[str] = None,
        ignore_nulls: bool = True,
        alias_name: Optional[str] = None,
    ):
        super().__init__(
            alias_name if alias_name else f"sum({str(on)})",
            on=on,
            ignore_nulls=ignore_nulls,
            zero_factory=lambda: 0,
        )

    def aggregate_block(self, block: Block) -> Union[int, float]:
        return BlockAccessor.for_block(block).sum(
            self._target_col_name, self._ignore_nulls
        )

    def combine(
        self, current_accumulator: Union[int, float], new: Union[int, float]
    ) -> Union[int, float]:
        return current_accumulator + new

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        return _agg_output_field(self.name, input_schema, self._target_col_name, pc.sum)

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        return sum_spec() if isinstance(self._target_col_name, str) else None

    def _combine_column(self, accumulator_col: BlockColumn) -> AggType:
        return BlockColumnAccessor.for_column(accumulator_col).sum(
            ignore_nulls=self._ignore_nulls
        )


@PublicAPI
class Min(
    VectorizedAggregateFnV2[SupportsRichComparisonType, SupportsRichComparisonType]
):
    """Defines min aggregation.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import Min
        >>> ds = ray.data.range(100)
        >>> # Schema: {'id': int64}
        >>> ds = ds.add_column(
        ...     "group_key", lambda batch: batch["id"].astype("int64") % 3
        ... )
        >>> # Schema: {'id': int64, 'group_key': int64}
        >>> # Finding the minimum value per group:
        >>> result = ds.groupby("group_key").aggregate(Min(on="id")).take_all()
        >>> # result: [{'group_key': 0, 'min(id)': 0},
        >>> #          {'group_key': 1, 'min(id)': 1},
        >>> #          {'group_key': 2, 'min(id)': 2}]

    Args:
        on: The name of the column to find the minimum value from. Must be provided.
        ignore_nulls: Whether to ignore null values. If `True` (default), nulls are
                      skipped. If `False`, the minimum will be null if any value in
                      the group is null (for most data types, or follow type-specific
                      comparison rules with nulls).
        alias_name: Optional name for the resulting column.
        zero_factory: A callable that returns the initial "zero" value for the
                      accumulator. For example, for a float column, this would be
                      `lambda: float("+inf")`. Default is `lambda: float("+inf")`.
    """

    def __init__(
        self,
        on: Optional[str] = None,
        ignore_nulls: bool = True,
        alias_name: Optional[str] = None,
        zero_factory: Callable[[], SupportsRichComparisonType] = lambda: float("+inf"),
    ):
        super().__init__(
            alias_name if alias_name else f"min({str(on)})",
            on=on,
            ignore_nulls=ignore_nulls,
            zero_factory=zero_factory,
        )

    def aggregate_block(self, block: Block) -> SupportsRichComparisonType:
        return BlockAccessor.for_block(block).min(
            self._target_col_name, self._ignore_nulls
        )

    def combine(
        self,
        current_accumulator: SupportsRichComparisonType,
        new: SupportsRichComparisonType,
    ) -> SupportsRichComparisonType:
        return min(current_accumulator, new)

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        return _agg_output_field(self.name, input_schema, self._target_col_name, pc.min)

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        return minmax_spec("min") if isinstance(self._target_col_name, str) else None

    def _combine_column(self, accumulator_col: BlockColumn) -> AggType:
        return BlockColumnAccessor.for_column(accumulator_col).min(
            ignore_nulls=self._ignore_nulls
        )


@PublicAPI
class Max(
    VectorizedAggregateFnV2[SupportsRichComparisonType, SupportsRichComparisonType]
):
    """Defines max aggregation.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import Max
        >>> ds = ray.data.range(100)
        >>> # Schema: {'id': int64}
        >>> ds = ds.add_column(
        ...     "group_key", lambda batch: batch["id"].astype("int64") % 3
        ... )
        >>> # Schema: {'id': int64, 'group_key': int64}
        >>> # Finding the maximum value per group:
        >>> result = ds.groupby("group_key").aggregate(Max(on="id")).take_all()
        >>> # result: [{'group_key': 0, 'max(id)': ...},
        >>> #          {'group_key': 1, 'max(id)': ...},
        >>> #          {'group_key': 2, 'max(id)': ...}]

    Args:
        on: The name of the column to find the maximum value from. Must be provided.
        ignore_nulls: Whether to ignore null values. If `True` (default), nulls are
                      skipped. If `False`, the maximum will be null if any value in
                      the group is null (for most data types, or follow type-specific
                      comparison rules with nulls).
        alias_name: Optional name for the resulting column.
        zero_factory: A callable that returns the initial "zero" value for the
                      accumulator. For example, for a float column, this would be
                      `lambda: float("-inf")`. Default is `lambda: float("-inf")`.
    """

    def __init__(
        self,
        on: Optional[str] = None,
        ignore_nulls: bool = True,
        alias_name: Optional[str] = None,
        zero_factory: Callable[[], SupportsRichComparisonType] = lambda: float("-inf"),
    ):
        super().__init__(
            alias_name if alias_name else f"max({str(on)})",
            on=on,
            ignore_nulls=ignore_nulls,
            zero_factory=zero_factory,
        )

    def aggregate_block(self, block: Block) -> SupportsRichComparisonType:
        return BlockAccessor.for_block(block).max(
            self._target_col_name, self._ignore_nulls
        )

    def combine(
        self,
        current_accumulator: SupportsRichComparisonType,
        new: SupportsRichComparisonType,
    ) -> SupportsRichComparisonType:
        return max(current_accumulator, new)

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        return _agg_output_field(self.name, input_schema, self._target_col_name, pc.max)

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        return minmax_spec("max") if isinstance(self._target_col_name, str) else None

    def _combine_column(self, accumulator_col: BlockColumn) -> AggType:
        return BlockColumnAccessor.for_column(accumulator_col).max(
            ignore_nulls=self._ignore_nulls
        )


@PublicAPI
class Mean(AggregateFnV2[List[Union[int, float]], float]):
    """Defines mean (average) aggregation.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import Mean
        >>> ds = ray.data.range(100)
        >>> # Schema: {'id': int64}
        >>> ds = ds.add_column(
        ...     "group_key", lambda batch: batch["id"].astype("int64") % 3
        ... )
        >>> # Schema: {'id': int64, 'group_key': int64}
        >>> # Calculating the mean value per group:
        >>> result = ds.groupby("group_key").aggregate(Mean(on="id")).take_all()
        >>> # result: [{'group_key': 0, 'mean(id)': ...},
        >>> #          {'group_key': 1, 'mean(id)': ...},
        >>> #          {'group_key': 2, 'mean(id)': ...}]

    Args:
        on: The name of the numerical column to calculate the mean on. Must be provided.
        ignore_nulls: Whether to ignore null values. If `True` (default), nulls are
                      skipped. If `False`, the mean will be null if any value in the
                      group is null.
        alias_name: Optional name for the resulting column.
    """

    def __init__(
        self,
        on: Optional[str] = None,
        ignore_nulls: bool = True,
        alias_name: Optional[str] = None,
    ):
        super().__init__(
            alias_name if alias_name else f"mean({str(on)})",
            on=on,
            ignore_nulls=ignore_nulls,
            # The accumulator is: [current_sum, current_count].
            # NOTE: We copy the returned list `list([0,0])` as some internal mechanisms
            # might modify accumulators in-place.
            zero_factory=lambda: list([0, 0]),  # noqa: C410
        )

    def aggregate_block(self, block: Block) -> Optional[List[Union[int, float]]]:
        block_acc = BlockAccessor.for_block(block)
        count = block_acc.count(self._target_col_name, self._ignore_nulls)

        if count == 0 or count is None:
            # Empty or all null.
            return None

        sum_ = block_acc.sum(self._target_col_name, self._ignore_nulls)

        if is_null(sum_):
            # In case of ignore_nulls=False and column containing 'null'
            # return as is (to prevent unnecessary type conversions, when, for ex,
            # using Pandas and returning None)
            return sum_

        return [sum_, count]

    def combine(
        self, current_accumulator: List[Union[int, float]], new: List[Union[int, float]]
    ) -> List[Union[int, float]]:
        return [current_accumulator[0] + new[0], current_accumulator[1] + new[1]]

    def finalize(self, accumulator: List[Union[int, float]]) -> Optional[float]:
        # The final accumulator for a group is [total_sum, total_count].
        if accumulator[1] == 0:
            # If total_count is 0 (e.g., group was empty or all nulls ignored),
            # the mean is undefined. Return NaN
            return np.nan

        return accumulator[0] / accumulator[1]

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        return pa.field(self.name, pa.float64(), nullable=True)

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        return mean_spec() if isinstance(self._target_col_name, str) else None


@PublicAPI
class Std(AggregateFnV2[List[Union[int, float]], float]):
    """Defines standard deviation aggregation.

    Uses Welford's online algorithm for numerical stability. This method computes
    the standard deviation in a single pass. Results may differ slightly from
    libraries like NumPy or Pandas that use a two-pass algorithm but are generally
    more accurate.

    See: https://en.wikipedia.org/wiki/Algorithms_for_calculating_variance#Welford's_online_algorithm

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import Std
        >>> ds = ray.data.range(100)
        >>> # Schema: {'id': int64}
        >>> ds = ds.add_column(
        ...     "group_key", lambda batch: batch["id"].astype("int64") % 3
        ... )
        >>> # Schema: {'id': int64, 'group_key': int64}
        >>> # Calculating the standard deviation per group:
        >>> result = ds.groupby("group_key").aggregate(Std(on="id")).take_all()
        >>> # result: [{'group_key': 0, 'std(id)': ...},
        >>> #          {'group_key': 1, 'std(id)': ...},
        >>> #          {'group_key': 2, 'std(id)': ...}]

    Args:
        on: The name of the column to calculate standard deviation on.
        ddof: Delta Degrees of Freedom. The divisor used in calculations is `N - ddof`,
            where `N` is the number of elements. Default is 1.
        ignore_nulls: Whether to ignore null values. Default is True.
        alias_name: Optional name for the resulting column.
    """

    def __init__(
        self,
        on: Optional[str] = None,
        ddof: int = 1,
        ignore_nulls: bool = True,
        alias_name: Optional[str] = None,
    ):
        super().__init__(
            alias_name if alias_name else f"std({str(on)})",
            on=on,
            ignore_nulls=ignore_nulls,
            # Accumulator: [M2, mean, count]
            # M2: sum of squares of differences from the current mean
            # mean: current mean
            # count: current count of non-null elements
            # We need to copy the list as it might be modified in-place by some aggregations.
            zero_factory=lambda: list([0, 0, 0]),  # noqa: C410
        )

        self._ddof = ddof

    def aggregate_block(self, block: Block) -> List[Union[int, float]]:
        block_acc = BlockAccessor.for_block(block)
        count = block_acc.count(self._target_col_name, ignore_nulls=self._ignore_nulls)
        if count == 0 or count is None:
            # Empty or all null.
            return None
        # Take the mean from the block rather than `sum / count`: an integer
        # sum can overflow and wrap around.
        mean = block_acc.mean(self._target_col_name, self._ignore_nulls)
        if is_null(mean):
            # If mean is null (e.g., ignore_nulls=False and a null was encountered),
            # return as is to prevent type conversions.
            return mean
        M2 = block_acc.sum_of_squared_diffs_from_mean(
            self._target_col_name, self._ignore_nulls, mean
        )
        return [M2, mean, count]

    def combine(
        self, current_accumulator: List[float], new: List[float]
    ) -> List[float]:
        # Merges two accumulators [M2, mean, count] using a parallel algorithm.
        # See: https://en.wikipedia.org/wiki/Algorithms_for_calculating_variance#Parallel_algorithm
        M2_a, mean_a, count_a = current_accumulator
        M2_b, mean_b, count_b = new
        delta = mean_b - mean_a
        count = count_a + count_b
        # NOTE: We use this mean calculation since it's more numerically
        # stable than mean_a + delta * count_b / count, which actually
        # deviates from Pandas in the ~15th decimal place and causes our
        # exact comparison tests to fail.
        mean = (mean_a * count_a + mean_b * count_b) / count
        # Update the sum of squared differences.
        M2 = M2_a + M2_b + (delta**2) * count_a * count_b / count
        return [M2, mean, count]

    def finalize(self, accumulator: List[float]) -> Optional[float]:
        # Compute the final standard deviation from the accumulated
        # sum of squared differences from current mean and the count.
        # Final accumulator: [M2, mean, count]
        M2, mean, count = accumulator
        # Denominator for variance calculation is count - ddof
        if count - self._ddof <= 0:
            # If count - ddof is not positive, variance/std is undefined (or zero).
            # Return NaN, consistent with pandas/numpy.
            return np.nan
        # Standard deviation is the square root of variance (M2 / (count - ddof))
        return math.sqrt(M2 / (count - self._ddof))

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        return pa.field(self.name, pa.float64(), nullable=True)

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        if not isinstance(self._target_col_name, str):
            return None
        return std_spec(self._ddof)


@PublicAPI
class AbsMax(
    VectorizedAggregateFnV2[SupportsRichComparisonType, SupportsRichComparisonType]
):
    """Defines absolute max aggregation.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import AbsMax
        >>> ds = ray.data.range(100)
        >>> # Schema: {'id': int64}
        >>> ds = ds.add_column(
        ...     "group_key", lambda batch: batch["id"].astype("int64") % 3
        ... )
        >>> # Schema: {'id': int64, 'group_key': int64}
        >>> # Calculating the absolute maximum value per group:
        >>> result = ds.groupby("group_key").aggregate(AbsMax(on="id")).take_all()
        >>> # result: [{'group_key': 0, 'abs_max(id)': ...},
        >>> #          {'group_key': 1, 'abs_max(id)': ...},
        >>> #          {'group_key': 2, 'abs_max(id)': ...}]

    Args:
        on: The name of the column to calculate absolute maximum on. Must be provided.
        ignore_nulls: Whether to ignore null values. Default is True.
        alias_name: Optional name for the resulting column.
        zero_factory: A callable that returns the initial "zero" value for the
                      accumulator. For example, for a float column, this would be
                      `lambda: 0`. Default is `lambda: 0`.
    """

    def __init__(
        self,
        on: Optional[str] = None,
        ignore_nulls: bool = True,
        alias_name: Optional[str] = None,
        zero_factory: Callable[[], SupportsRichComparisonType] = lambda: 0,
    ):
        if on is None or not isinstance(on, str):
            raise ValueError(f"Column to aggregate on has to be provided (got {on})")

        super().__init__(
            alias_name if alias_name else f"abs_max({str(on)})",
            on=on,
            ignore_nulls=ignore_nulls,
            zero_factory=zero_factory,
        )

    def aggregate_block(self, block: Block) -> Optional[SupportsRichComparisonType]:
        block_accessor = BlockAccessor.for_block(block)

        max_ = block_accessor.max(self._target_col_name, self._ignore_nulls)
        min_ = block_accessor.min(self._target_col_name, self._ignore_nulls)

        if is_null(max_) or is_null(min_):
            return None

        return max(abs(max_), abs(min_))

    def combine(
        self,
        current_accumulator: SupportsRichComparisonType,
        new: SupportsRichComparisonType,
    ) -> SupportsRichComparisonType:
        return max(current_accumulator, new)

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        # AbsMax = max(abs(x)). Compose abs + max into a single kernel so the
        # output type (and the type-support check) come from the same pyarrow
        # kernels, returning None for types abs/max reject (e.g. strings).
        return _agg_output_field(
            self.name,
            input_schema,
            self._target_col_name,
            lambda a: pc.max(pc.abs(pc.cast(a, absmax_input_type(a.type)))),
        )

    def _combine_column(self, accumulator_col: BlockColumn) -> AggType:
        return BlockColumnAccessor.for_column(accumulator_col).max(
            ignore_nulls=self._ignore_nulls
        )

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        return absmax_spec()


@PublicAPI
class Quantile(VectorizedAggregateFnV2[List[Any], List[Any]]):
    """Defines Quantile aggregation.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import Quantile
        >>> ds = ray.data.range(100)
        >>> # Schema: {'id': int64}
        >>> ds = ds.add_column(
        ...     "group_key", lambda batch: batch["id"].astype("int64") % 3
        ... )
        >>> # Schema: {'id': int64, 'group_key': int64}
        >>> # Calculating the 50th percentile (median) per group:
        >>> result = ds.groupby("group_key").aggregate(Quantile(q=0.5, on="id")).take_all()
        >>> # result: [{'group_key': 0, 'quantile(id)': ...},
        >>> #          {'group_key': 1, 'quantile(id)': ...},
        >>> #          {'group_key': 2, 'quantile(id)': ...}]

    Args:
        on: The name of the column to calculate the quantile on. Must be provided.
        q: The quantile to compute, which must be between 0 and 1 inclusive.
           For example, q=0.5 computes the median.
        ignore_nulls: Whether to ignore null values. Default is True.
        alias_name: Optional name for the resulting column.
    """

    def __init__(
        self,
        on: Optional[str] = None,
        q: float = 0.5,
        ignore_nulls: bool = True,
        alias_name: Optional[str] = None,
    ):
        self._q = q

        super().__init__(
            alias_name if alias_name else f"quantile({str(on)})",
            on=on,
            ignore_nulls=ignore_nulls,
            zero_factory=list,
        )

    def combine(self, current_accumulator: List[Any], new: List[Any]) -> List[Any]:
        if isinstance(current_accumulator, List) and isinstance(new, List):
            current_accumulator.extend(new)
            return current_accumulator

        if isinstance(current_accumulator, List) and (not isinstance(new, List)):
            if new is not None and new != "":
                current_accumulator.append(new)
            return current_accumulator

        if isinstance(new, List) and (not isinstance(current_accumulator, List)):
            if current_accumulator is not None and current_accumulator != "":
                new.append(current_accumulator)
            return new

        ls = []

        if current_accumulator is not None and current_accumulator != "":
            ls.append(current_accumulator)

        if new is not None and new != "":
            ls.append(new)

        return ls

    def aggregate_block(self, block: Block) -> AggType:
        accessor = BlockColumnAccessor.for_column(block[self._target_col_name])
        # Return whole column as is
        #
        # NOTE: We have to make sure that the column is represented in an
        #       Arrow-compatible format (either ``pyarrow.Array`` or Python's ``list``)
        #       to make sure it's not converted into a tensor downstream
        return accessor._to_arrow_compatible_container()

    def finalize(self, accumulator: AggType) -> Optional[U]:
        accessor = BlockColumnAccessor.for_column(accumulator)

        return accessor.quantile(q=self._q, ignore_nulls=self._ignore_nulls)

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        return _agg_output_field(
            self.name,
            input_schema,
            self._target_col_name,
            lambda arr: pc.quantile(arr, q=self._q),
        )

    def _combine_column(self, accumulator_col: BlockColumn) -> AggType:
        # Combine all the lists in a column into a single value (ie flatten it)
        return BlockColumnAccessor.for_column(accumulator_col).flatten()

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        if not isinstance(self._target_col_name, str):
            return None
        return quantile_spec(self._q, self._ignore_nulls)
