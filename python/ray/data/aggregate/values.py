"""Aggregations over a column's values: lists, distinct values, frequencies."""

import collections
import enum
from typing import Any, Collection, Dict, List, Optional, Set, Union

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ray.data._internal.arrow_aggregation import (
    ArrowAggSpec,
    _count_values_by_group,
    distinct_spec,
    list_spec,
    topk_unique_spec,
    value_counter_spec,
)
from ray.data._internal.util import is_null
from ray.data.aggregate.base import (
    AccumulatorType,
    VectorizedAggregateFnV2,
    _fold_accumulator_column,
)
from ray.data.block import AggType, Block, BlockColumn, BlockColumnAccessor
from ray.util.annotations import PublicAPI


@PublicAPI
class AsList(VectorizedAggregateFnV2[List, List]):
    """Listing aggregation combining all values within the group into a single
    list element.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import AsList
        >>> ds = ray.data.range(10)
        >>> # Schema: {'id': int64}
        >>> ds = ds.add_column(
        ...     "group_key", lambda batch: batch["id"].astype("int64") % 3
        ... )
        >>> # Schema: {'id': int64, 'group_key': int64}
        >>> # Listing all elements per group:
        >>> result = ds.groupby("group_key").aggregate(AsList(on="id")).take_all()
        >>> # result: [{'group_key': 0, 'list(id)': [0, 3, 6, 9]},
        >>> #          {'group_key': 1, 'list(id)': [1, 4, 7]},
        >>> #          {'group_key': 2, 'list(id)': [2, 5, 8]}

    Args:
        on: The name of the column to collect values from. Must be provided.
        alias_name: Optional name for the resulting column.
        ignore_nulls: Whether to ignore null values when collecting. If `True`,
            nulls are skipped. If `False` (default), nulls are included in the list.
    """

    def __init__(
        self,
        on: str,
        alias_name: Optional[str] = None,
        ignore_nulls: bool = False,
    ):
        super().__init__(
            alias_name if alias_name else f"list({on or ''})",
            on=on,
            ignore_nulls=ignore_nulls,
            zero_factory=lambda: [],
        )

    def aggregate_block(self, block: Block) -> AccumulatorType:
        # NOTE: We simply return target column (array) as an aggregation result
        accessor = BlockColumnAccessor.for_column(block[self._target_col_name])

        if self._ignore_nulls:
            accessor = BlockColumnAccessor.for_column(accessor.dropna())

        # NOTE: We have to make sure that the column is represented in an
        #       Arrow-compatible format (either ``pyarrow.Array`` or Python's ``list``)
        #       to make sure it's not converted into a tensor downstream
        return accessor._to_arrow_compatible_container()

    def combine(
        self, current_accumulator: AccumulatorType, new: AccumulatorType
    ) -> AccumulatorType:
        return current_accumulator + new

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        if not isinstance(self._target_col_name, str):
            return None
        try:
            in_type = input_schema.field(self._target_col_name).type
        except (KeyError, ValueError):
            return None
        return pa.field(self.name, pa.list_(in_type), nullable=True)

    def _combine_column(self, accumulator_col: BlockColumn) -> AggType:
        return BlockColumnAccessor.for_column(accumulator_col).flatten()

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        return list_spec(self._ignore_nulls)


def _to_hashable(value: Any) -> Any:
    """Make a list-like value usable as a set member or dict key.

    Lists, tuples and arrays become tuples; anything else is returned as is.
    """
    return tuple(value) if isinstance(value, (list, tuple, np.ndarray)) else value


# Errors that mean the vectorized path is unavailable for a column's type:
# Arrow has no kernel for it (e.g. extension types such as tensors), or it
# needs the optional `polars` package (uniqueness of list-typed columns).
_PYTHON_FALLBACK_ERRORS = (pa.ArrowNotImplementedError, ImportError)


@PublicAPI
class Unique(VectorizedAggregateFnV2[Set[Any], List[Any]]):
    """Defines unique aggregation.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import Unique
        >>> ds = ray.data.range(100)
        >>> ds = ds.add_column(
        ...     "group_key", lambda batch: batch["id"].astype("int64") % 3
        ... )
        >>> # Calculating the unique values per group:
        >>> result = ds.groupby("group_key").aggregate(Unique(on="id")).take_all()
        >>> # result: [{'group_key': 0, 'unique(id)': ...},
        >>> #          {'group_key': 1, 'unique(id)': ...},
        >>> #          {'group_key': 2, 'unique(id)': ...}]

    Args:
        on: The name of the column from which to collect unique values.
        ignore_nulls: Whether to ignore null values when collecting unique items.
                      Default is True (nulls are excluded).
        alias_name: Optional name for the resulting column.
        encode_lists: If `True`, encode list elements.  If `False`, encode
            whole lists (i.e., the entire list is considered as a single object).
            `False` by default. Note that this is a top-level flatten (not a recursive
            flatten) operation.

    Values that the vectorized path can't handle (column types without an
    Arrow ``unique`` kernel, such as tensors, or list-typed columns when the
    optional ``polars`` package isn't installed) are collected in Python
    instead; lists and arrays become tuples.
    """

    class ListEncodingMode(str, enum.Enum):
        """Controls how to encode individual elements inside the list column:

        - NONE: no encoding applied, elements (lists) are stored as is and
                unique ones are returned.
        - FLATTEN: column of element lists is flattened into a single list.
        - HASH: each list element is hashed, a list of unique hashes is returned.
        """

        FLATTEN = "FLATTEN"
        HASH = "HASH"

    def __init__(
        self,
        on: Optional[str] = None,
        ignore_nulls: bool = False,
        alias_name: Optional[str] = None,
        encode_lists: Union[bool, ListEncodingMode, None] = None,
    ):
        super().__init__(
            alias_name if alias_name else f"unique({str(on)})",
            on=on,
            ignore_nulls=ignore_nulls,
            zero_factory=set,
        )

        if isinstance(encode_lists, Unique.ListEncodingMode):
            self._list_encoding_mode = encode_lists
        elif isinstance(encode_lists, bool) and encode_lists:
            self._list_encoding_mode = Unique.ListEncodingMode.FLATTEN
        else:
            self._list_encoding_mode = None

    def combine(self, current_accumulator: Set[Any], new: Set[Any]) -> Set[Any]:
        return self._to_set(current_accumulator) | self._to_set(new)

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        if not isinstance(self._target_col_name, str):
            return None
        try:
            in_type = input_schema.field(self._target_col_name).type
        except (KeyError, ValueError):
            return None
        if pa.types.is_nested(in_type) or isinstance(in_type, pa.ExtensionType):
            return None
        return pa.field(self.name, pa.list_(in_type), nullable=True)

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        # Only the plain (scalar-column, no list-encoding) form vectorizes; the
        # single-phase `distinct` kernel returns the per-group set of values.
        if self._list_encoding_mode is not None or not isinstance(
            self._target_col_name, str
        ):
            return None
        return distinct_spec(
            "distinct", lambda merged, component_cols: merged[component_cols[0]]
        )

    def _compute_unique(self, block: Block) -> BlockColumn:
        column = block[self._target_col_name]
        column_accessor = BlockColumnAccessor.for_column(column)

        if (
            column_accessor.is_composed_of_lists()
            and self._list_encoding_mode is not None
        ):
            if self._list_encoding_mode == Unique.ListEncodingMode.FLATTEN:
                column_accessor = BlockColumnAccessor.for_column(
                    column_accessor.flatten()
                )
            elif self._list_encoding_mode == Unique.ListEncodingMode.HASH:
                column_accessor = BlockColumnAccessor.for_column(column_accessor.hash())
            else:
                raise ValueError(
                    f"list encoding mode not supported: {self._list_encoding_mode}"
                )

        if self._ignore_nulls:
            column_accessor = BlockColumnAccessor.for_column(column_accessor.dropna())

        return column_accessor.unique()

    def aggregate_block(self, block: Block) -> AggType:
        try:
            column = self._compute_unique(block)
        except _PYTHON_FALLBACK_ERRORS:
            if self._list_encoding_mode == Unique.ListEncodingMode.HASH:
                raise
            return self._unique_in_python(block)

        # Return column of unique values as is
        #
        # NOTE: We have to make sure that the column is represented in an
        #       Arrow-compatible format (either ``pyarrow.Array`` or Python's ``list``)
        #       to make sure it's not converted into a tensor downstream
        return BlockColumnAccessor.for_column(column)._to_arrow_compatible_container()

    def _unique_in_python(self, block: Block) -> List[Any]:
        """Collect the unique values of a block when the vectorized path can't
        handle the column's type. Lists and arrays become tuples."""
        values = set()
        column = BlockColumnAccessor.for_column(block[self._target_col_name])
        for value in column.to_pylist():
            if self._list_encoding_mode == Unique.ListEncodingMode.FLATTEN and (
                isinstance(value, (list, np.ndarray))
            ):
                values.update(_to_hashable(element) for element in value)
            else:
                values.add(_to_hashable(value))
        if self._ignore_nulls:
            values = {value for value in values if not is_null(value)}
        return list(self._normalize_nans(values))

    @staticmethod
    def _to_set(x):
        if isinstance(x, set):
            return Unique._normalize_nans(x)

        elif isinstance(x, list):
            if len(x) > 0 and isinstance(x[0], list):
                # necessary because pyarrow converts all tuples to
                # list internally.
                x = map(lambda v: None if v is None else tuple(v), x)

            return Unique._normalize_nans(x)
        else:
            return {x}

    @staticmethod
    def _normalize_nans(x: Collection) -> Set:
        # NOTE: Pandas when converting to Python objects instantiates
        #       new `float('nan')` objects which are incomparable b/w each
        #       other. Here we canonicalize any nan instances replacing them
        #       w/ `np.nan`
        return {v if not (isinstance(v, float) and np.isnan(v)) else np.nan for v in x}

    def _combine_column(self, accumulator_col: BlockColumn) -> AggType:
        column_accessor = BlockColumnAccessor.for_column(accumulator_col)

        try:
            # Combine all the lists in a column into a single value (ie flatten it)
            flattened = column_accessor.flatten()
            return BlockColumnAccessor.for_column(flattened).unique()
        except _PYTHON_FALLBACK_ERRORS:
            merged = set()
            for partial in column_accessor.to_pylist():
                if partial is not None:
                    merged.update(_to_hashable(value) for value in partial)
            return list(self._normalize_nans(merged))


@PublicAPI
class CountDistinct(Unique):
    """Defines distinct count aggregation.

    This aggregation computes the count of distinct values in a column.
    It is similar to SQL's COUNT(DISTINCT column_name) operation.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import CountDistinct
        >>> # Create a dataset with repeated values
        >>> ds = ray.data.from_items([
        ...     {"category": "A"}, {"category": "B"}, {"category": "A"},
        ...     {"category": "C"}, {"category": "A"}, {"category": "B"}
        ... ])
        >>> # Count distinct categories
        >>> result = ds.aggregate(CountDistinct(on="category"))
        >>> # result: {'count_distinct(category)': 3}
        >>> # Using with groupby
        >>> ds = ray.data.from_items([
        ...     {"group": "X", "category": "A"}, {"group": "X", "category": "B"},
        ...     {"group": "Y", "category": "A"}, {"group": "Y", "category": "A"}
        ... ])
        >>> result = ds.groupby("group").aggregate(CountDistinct(on="category")).take_all()
        >>> # result: [{'group': 'X', 'count_distinct(category)': 2},
        >>> #          {'group': 'Y', 'count_distinct(category)': 1}]

    Args:
        on: The name of the column to count distinct values on.
        ignore_nulls: Whether to ignore null values when counting distinct items.
                      Default is True (nulls are excluded from the count).
        alias_name: Optional name for the resulting column. If not provided,
            defaults to "count_distinct({on})".
    """

    def __init__(
        self,
        on: str,
        ignore_nulls: bool = True,
        alias_name: Optional[str] = None,
    ):
        super().__init__(
            on=on,
            ignore_nulls=ignore_nulls,
            alias_name=alias_name if alias_name else f"count_distinct({str(on)})",
        )

    def finalize(self, accumulator: Set[Any]) -> int:
        """Return the count of distinct values.

        Args:
            accumulator: The set of distinct values collected across blocks.

        Returns:
            The number of distinct values.
        """
        return len(accumulator)

    def output_field(self, input_schema: "pa.Schema") -> Optional["pa.Field"]:
        return pa.field(self.name, pa.int64(), nullable=False)

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        # Same gate as Unique, but the `count_distinct` kernel returns the count.
        if self._list_encoding_mode is not None or not isinstance(
            self._target_col_name, str
        ):
            return None
        return distinct_spec(
            "count_distinct",
            lambda merged, component_cols: pc.cast(
                merged[component_cols[0]], pa.int64()
            ),
        )

    # NOTE: `CountDistinct` stays on the row-wise accumulation path: its
    #       accumulator has to remain a Python set so that the NaN
    #       canonicalization in `Unique._to_set` keeps applying.
    def aggregate_block(self, block: Block) -> List[Any]:
        column = self._compute_unique(block)
        return BlockColumnAccessor.for_column(column).to_pylist()

    def _combine_column(self, accumulator_col: BlockColumn) -> AggType:
        return _fold_accumulator_column(self, accumulator_col)


@PublicAPI
class ValueCounter(VectorizedAggregateFnV2[Dict[str, List], Dict[str, List]]):
    """Counts the number of times each value appears in a column.

    This aggregation computes value counts for a specified column, similar to pandas'
    `value_counts()` method. It returns a dictionary with two lists: "values" containing
    the unique values found in the column, and "counts" containing the corresponding
    count for each value.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import ValueCounter
        >>> # Create a dataset with repeated values
        >>> ds = ray.data.from_items([
        ...     {"category": "A"}, {"category": "B"}, {"category": "A"},
        ...     {"category": "C"}, {"category": "A"}, {"category": "B"}
        ... ])
        >>> # Count occurrences of each category
        >>> result = ds.aggregate(ValueCounter(on="category"))
        >>> # result: {'value_counter(category)': {'values': ['A', 'B', 'C'], 'counts': [3, 2, 1]}}
        >>> # Using with groupby
        >>> ds = ray.data.from_items([
        ...     {"group": "X", "category": "A"}, {"group": "X", "category": "B"},
        ...     {"group": "Y", "category": "A"}, {"group": "Y", "category": "A"}
        ... ])
        >>> result = ds.groupby("group").aggregate(ValueCounter(on="category")).take_all()
        >>> # result: [{'group': 'X', 'value_counter(category)': {'values': ['A', 'B'], 'counts': [1, 1]}},
        >>> #          {'group': 'Y', 'value_counter(category)': {'values': ['A'], 'counts': [2]}}]

    Args:
        on: The name of the column to count values in. Must be provided.
        alias_name: Optional name for the resulting column. If not provided,
            defaults to "value_counter({column_name})".
    """

    def __init__(
        self,
        on: str,
        alias_name: Optional[str] = None,
    ):
        super().__init__(
            alias_name if alias_name else f"value_counter({str(on)})",
            on=on,
            ignore_nulls=True,
            zero_factory=lambda: {"values": [], "counts": []},
        )

    def aggregate_block(self, block: Block) -> Dict[str, List]:

        col_accessor = BlockColumnAccessor.for_column(block[self._target_col_name])
        return col_accessor.value_counts()

    def _combine_column(
        self, accumulator_col: BlockColumn
    ) -> Optional[Dict[str, List]]:
        if len(accumulator_col) == 0:
            return None

        if isinstance(accumulator_col, (pa.Array, pa.ChunkedArray)):
            if accumulator_col.null_count == len(accumulator_col):
                return None
            try:
                values = pc.list_flatten(pc.struct_field(accumulator_col, ["values"]))
                counts = pc.list_flatten(pc.struct_field(accumulator_col, ["counts"]))
                merged_values, merged_counts = _count_values_by_group(
                    values,
                    np.zeros(len(values), dtype=np.int64),
                    1,
                    weights=counts,
                )
                return {
                    "values": merged_values.values.to_pylist(),
                    "counts": merged_counts.values.to_pylist(),
                }
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
                pass

        values: List[Any] = []
        counts: List[int] = []
        value_to_index: Dict[Any, int] = {}
        has_non_null = False

        for accumulator in BlockColumnAccessor.for_column(accumulator_col).to_pylist():
            if accumulator is None:
                continue
            has_non_null = True
            for v_new, c_new in zip(accumulator["values"], accumulator["counts"]):
                v_norm = _to_hashable(v_new)
                if isinstance(v_norm, float) and np.isnan(v_norm):
                    v_norm = np.nan
                idx = value_to_index.get(v_norm)
                if idx is not None:
                    counts[idx] += c_new
                else:
                    value_to_index[v_norm] = len(values)
                    values.append(v_norm)
                    counts.append(c_new)

        if not has_non_null:
            return None

        return {"values": values, "counts": counts}

    def combine(
        self,
        current_accumulator: Dict[str, List],
        new_accumulator: Dict[str, List],
    ) -> Dict[str, List]:
        """Merge the value counts of two accumulators.

        Counts for values in both accumulators are summed. Values only in
        ``new_accumulator`` are appended with their counts.

        Args:
            current_accumulator: The accumulated ``values`` and ``counts`` lists.
                This accumulator is updated in place.
            new_accumulator: The ``values`` and ``counts`` lists to merge in.

        Returns:
            ``current_accumulator``, updated with the counts from ``new_accumulator``.
        """
        values = current_accumulator["values"]
        counts = current_accumulator["counts"]

        # Build a value → index map once (avoid repeated lookups)
        value_to_index = {v: i for i, v in enumerate(values)}

        for v_new, c_new in zip(new_accumulator["values"], new_accumulator["counts"]):
            if v_new in value_to_index:
                idx = value_to_index[v_new]
                counts[idx] += c_new
            else:
                value_to_index[v_new] = len(values)
                values.append(v_new)
                counts.append(c_new)

        return current_accumulator

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        return value_counter_spec()


@PublicAPI
class TopKUnique(VectorizedAggregateFnV2[Dict[str, List], List[Any]]):
    """Defines an exact top-k-by-frequency unique aggregation.

    Counts value frequencies globally (summed across all blocks) and returns the
    ``k`` most frequent values. The ranking is global: a value that is only
    moderately frequent in every individual block but frequent overall is
    correctly preferred over a value that is frequent in a single block.

    Unlike :class:`ApproximateTopK`, the result is exact, no third-party
    dependency is required, and the output is a plain list of values (like
    :class:`Unique`) rather than value/count records. The price is that the
    accumulator holds every distinct value with its count until the final
    ranking, so memory grows with the number of distinct values. Values that
    Arrow can't count natively (for example tensors) are counted in Python.

    Ties are broken deterministically: values with equal counts are ordered by
    value (ascending), with nulls last.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import TopKUnique
        >>> ds = ray.data.from_items([
        ...     {"word": "apple"}, {"word": "banana"}, {"word": "apple"},
        ...     {"word": "cherry"}, {"word": "apple"}, {"word": "banana"}
        ... ])
        >>> result = ds.aggregate(TopKUnique(on="word", k=2))
        >>> # result: {'topk_unique(word)': ['apple', 'banana']}

    Args:
        on: The name of the column to aggregate.
        k: The number of most frequent values to return.
        ignore_nulls: Whether to ignore null values when counting. If ``False``
            (the default, matching :class:`Unique`), nulls are counted like any
            other value and ``None`` can appear in the result.
        alias_name: Optional name for the resulting column. Defaults to
            ``"topk_unique({on})"``.
        encode_lists: If ``True``, list-type column elements are flattened so
            that each list element is counted individually. If ``False``, entire
            lists are treated as single values (converted to tuples for
            hashability). Note that this is a top-level flatten (not a recursive
            flatten) operation.
    """

    def __init__(
        self,
        on: str,
        k: int,
        ignore_nulls: bool = False,
        alias_name: Optional[str] = None,
        encode_lists: bool = False,
    ):
        if k <= 0:
            raise ValueError(f"`k` must be a positive integer (got {k})")

        self._k = k
        self._encode_lists = bool(encode_lists)

        super().__init__(
            alias_name if alias_name else f"topk_unique({str(on)})",
            on=on,
            ignore_nulls=ignore_nulls,
            zero_factory=lambda: {"values": [], "counts": []},
        )

    def aggregate_block(self, block: Block) -> Dict[str, List]:
        accessor = BlockColumnAccessor.for_column(block[self._target_col_name])

        if self._encode_lists and accessor.is_composed_of_lists():
            accessor = BlockColumnAccessor.for_column(accessor.flatten())

        if accessor.is_composed_of_lists():
            # Whole lists are treated as single values. There's no vectorized
            # `value_counts` kernel for list types, so count in Python over
            # tuples (mirroring how `Unique` makes whole-list values hashable).
            #
            # NOTE: A row in a list column is either list-like or missing, and
            #       missing rows can be None, NaN or pd.NA depending on the block
            #       type - none of which is iterable.
            counter = collections.Counter(
                _to_hashable(value)
                if isinstance(value, (list, tuple, np.ndarray))
                else None
                for value in accessor.to_pylist()
            )
            value_counts = {
                "values": list(counter.keys()),
                "counts": list(counter.values()),
            }
        else:
            try:
                value_counts = accessor.value_counts() or {"values": [], "counts": []}
            except pa.ArrowNotImplementedError:
                # Arrow has no `value_counts` kernel for this type (e.g. extension
                # types such as tensors), so count in Python over hashable values.
                counter = collections.Counter(
                    _to_hashable(value) for value in accessor.to_pylist()
                )
                value_counts = {
                    "values": list(counter.keys()),
                    "counts": list(counter.values()),
                }

        values: List[Any] = []
        counts: List[int] = []
        # Both block types now report nulls from `value_counts` as a single
        # canonical `None` entry. Strip null-ish entries here and re-add one
        # `None` entry below, so the accumulator does not depend on block type
        # and honours `ignore_nulls`.
        null_count_from_entries = 0
        for value, count in zip(value_counts["values"], value_counts["counts"]):
            if is_null(value):
                null_count_from_entries += count
                continue
            # Convert lists to tuples for hashability in `combine`, mirroring
            # how `Unique` treats whole-list values.
            values.append(tuple(value) if isinstance(value, list) else value)
            counts.append(count)

        if not self._ignore_nulls:
            # Whichever accounting is complete for this block type wins: the
            # Arrow entries above cover both None and NaN, while the count
            # delta covers everything a pandas `value_counts` dropped.
            total = accessor.count(ignore_nulls=False) or 0
            non_null = accessor.count(ignore_nulls=True) or 0
            null_count = max(null_count_from_entries, total - non_null)
            if null_count > 0:
                values.append(None)
                counts.append(null_count)

        return {"values": values, "counts": counts}

    def combine(
        self,
        current_accumulator: Dict[str, List],
        new: Dict[str, List],
    ) -> Dict[str, List]:
        # NOTE: The engine merges whole accumulator columns through
        #       `_combine_column`. This pairwise merge is the row-wise
        #       equivalent, kept as a fallback for values Arrow can't group.
        values = [self._normalize_value(v) for v in current_accumulator["values"]]
        counts = list(current_accumulator["counts"])

        value_to_index = {v: i for i, v in enumerate(values)}

        for v_new, c_new in zip(new["values"], new["counts"]):
            v_new = self._normalize_value(v_new)
            if v_new in value_to_index:
                counts[value_to_index[v_new]] += c_new
            else:
                value_to_index[v_new] = len(values)
                values.append(v_new)
                counts.append(c_new)

        return {"values": values, "counts": counts}

    def _combine_column(self, accumulator_col: BlockColumn) -> AggType:
        # NOTE: The result must itself be a valid accumulator: the reduce side
        #       repeatedly re-combines partially combined blocks before
        #       finalizing. In particular, counts are kept and the top-k cut is
        #       only applied in `finalize`.
        if isinstance(accumulator_col, (pa.Array, pa.ChunkedArray)):
            try:
                # Null accumulator rows (empty groups) flatten to nothing.
                merged = (
                    pa.table(
                        {
                            "value": pc.list_flatten(
                                pc.struct_field(accumulator_col, "values")
                            ),
                            "count": pc.list_flatten(
                                pc.struct_field(accumulator_col, "counts")
                            ),
                        }
                    )
                    .group_by("value")
                    .aggregate([("count", "sum")])
                )
                return {
                    "values": merged["value"].to_pylist(),
                    "counts": merged["count_sum"].to_pylist(),
                }
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
                # Values Arrow can't group by (e.g. whole lists)
                pass

        merged_accumulator = self._zero_accumulator()
        for accumulator in BlockColumnAccessor.for_column(accumulator_col).to_pylist():
            if accumulator is not None:
                merged_accumulator = self.combine(merged_accumulator, accumulator)
        return merged_accumulator

    def finalize(self, accumulator: Dict[str, List]) -> List[Any]:
        values, counts = accumulator["values"], accumulator["counts"]
        if not values:
            return []

        try:
            table = pa.table(
                {"value": pa.array(values), "count": pa.array(counts, pa.int64())}
            )
            # NOTE: Arrow places nulls last, matching the fallback below.
            ranked = pc.sort_indices(
                table, sort_keys=[("count", "descending"), ("value", "ascending")]
            )
            return pc.take(table["value"], ranked[: self._k]).to_pylist()
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
            # Values Arrow can't sort (e.g. whole lists, mixed types)
            pass

        pairs = list(zip(values, counts))
        try:
            pairs.sort(key=lambda pair: (-pair[1], pair[0] is None, pair[0]))
        except TypeError:
            # Values aren't mutually comparable (mixed types) - fall back to
            # their string representation for a deterministic tie-break.
            pairs.sort(key=lambda pair: (-pair[1], pair[0] is None, str(pair[0])))
        return [value for value, _ in pairs[: self._k]]

    @staticmethod
    def _zero_accumulator() -> Dict[str, List]:
        return {"values": [], "counts": []}

    def _arrow_agg_spec(self) -> Optional[ArrowAggSpec]:
        if self._encode_lists:
            return None
        return topk_unique_spec(self._k, self._ignore_nulls)

    @staticmethod
    def _normalize_value(value: Any) -> Any:
        # Partial accumulators round-trip through Arrow between combine steps,
        # which turns tuples back into lists - re-canonicalize so lookups in
        # `combine` stay consistent. NaN objects are likewise canonicalized
        # since distinct float('nan') instances hash differently.
        if isinstance(value, list):
            return tuple(value)
        if isinstance(value, float) and np.isnan(value):
            return np.nan
        return value
