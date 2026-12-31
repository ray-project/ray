"""Approximate aggregations that use Apache DataSketches."""

import pickle
from typing import Any, Dict, List, Optional

from ray.data.aggregate.base import AggregateFnV2
from ray.data.block import Block, BlockAccessor
from ray.util.annotations import PublicAPI


@PublicAPI(stability="alpha")
class ApproximateQuantile(AggregateFnV2):
    """Computes the approximate quantiles of a column by using a datasketches kll_floats_sketch.
    https://datasketches.apache.org/docs/KLL/KLLSketch.html

    The accuracy of the KLL quantile sketch is a function of the configured quantile precision, which also affects
    the overall size of the sketch.
    The KLL Sketch has absolute error. For example, a specified rank accuracy of 1% at the
    median (rank = 0.50) means that the true quantile (if you could extract it from the set)
    should be between getQuantile(0.49) and getQuantile(0.51). This same 1% error applied at a
    rank of 0.95 means that the true quantile should be between getQuantile(0.94) and getQuantile(0.96).
    In other words, the error is a fixed +/- epsilon for the entire range of ranks.

    Typical single-sided rank error by quantile_precision (use for getQuantile/getRank):
        - quantile_precision=100 → ~2.61%
        - quantile_precision=200 → ~1.33%
        - quantile_precision=400 → ~0.68%
        - quantile_precision=800 → ~0.35%

    See https://datasketches.apache.org/docs/KLL/KLLAccuracyAndSize.html for details on accuracy and size.

    Null values in the target column are ignored when constructing the sketch.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import ApproximateQuantile
        >>> # Create a dataset with some values
        >>> ds = ray.data.from_items(
        ...     [{"value": 20.0}, {"value": 40.0}, {"value": 60.0},
        ...     {"value": 80.0}, {"value": 100.0}]
        ... )
        >>> result = ds.aggregate(ApproximateQuantile(on="value", quantiles=[0.1, 0.5, 0.9]))
        >>> # Result: {'approx_quantile(value)': [20.0, 60.0, 100.0]}


    Args:
        on: The name of the column to calculate the quantile on. Must be a numeric column.
        quantiles: The list of quantiles to compute. Must be between 0 and 1 inclusive. For example, quantiles=[0.5] computes the median. Null entries in the source column are skipped.
        quantile_precision: Controls the accuracy and memory footprint of the sketch (K in KLL); higher values yield lower error but use more memory. Defaults to 800. See https://datasketches.apache.org/docs/KLL/KLLAccuracyAndSize.html for details on accuracy and size.
        alias_name: Optional name for the resulting column. If not provided, defaults to "approx_quantile({column_name})".
    """

    def _require_datasketches(self):
        try:
            from datasketches import kll_floats_sketch  # type: ignore[import]
        except ImportError as exc:
            raise ImportError(
                "ApproximateQuantile requires the `datasketches` package. "
                "Install it with `pip install datasketches`."
            ) from exc
        return kll_floats_sketch

    def __init__(
        self,
        on: str,
        quantiles: List[float],
        quantile_precision: int = 800,
        alias_name: Optional[str] = None,
    ):
        self._sketch_cls = self._require_datasketches()
        self._quantiles = quantiles
        self._quantile_precision = quantile_precision
        super().__init__(
            alias_name if alias_name else f"approx_quantile({str(on)})",
            on=on,
            ignore_nulls=True,
            zero_factory=lambda: self.zero(quantile_precision).serialize(),
        )

    def zero(self, quantile_precision: int):
        """Create an empty KLL sketch.

        Args:
            quantile_precision: The ``k`` parameter of the sketch, which sets its
                accuracy and size.

        Returns:
            An empty ``kll_floats_sketch``.
        """
        return self._sketch_cls(k=quantile_precision)

    def aggregate_block(self, block: Block) -> bytes:
        block_acc = BlockAccessor.for_block(block)
        table = block_acc.to_arrow()
        column = table.column(self.get_target_column())
        sketch = self.zero(self._quantile_precision)
        for value in column:
            # we ignore nulls here
            if value.as_py() is not None:
                sketch.update(float(value.as_py()))
        return sketch.serialize()

    def combine(self, current_accumulator: bytes, new: bytes) -> bytes:
        combined = self.zero(self._quantile_precision)
        combined.merge(self._sketch_cls.deserialize(current_accumulator))
        combined.merge(self._sketch_cls.deserialize(new))
        return combined.serialize()

    def finalize(self, accumulator: bytes) -> List[float]:
        return self._sketch_cls.deserialize(accumulator).get_quantiles(self._quantiles)


@PublicAPI(stability="alpha")
class ApproximateTopK(AggregateFnV2):
    """Computes the approximate top k items in a column by using a datasketches frequent_strings_sketch.
    https://datasketches.apache.org/docs/Frequency/FrequentItemsOverview.html

    For an exact variant that returns a plain list of values (at the cost of
    keeping all distinct values in the accumulator), see :class:`TopKUnique`.

    Guarantees:
        - Any item with true frequency > N / (2^log_capacity) is guaranteed to appear in the results
        - Reported counts may have an error of at most ± N / (2^log_capacity).


    If log_capacity is too small for your data:
        - Low-frequency items may be evicted from the sketch, potentially causing the top-k
          results to miss items that should appear in the output.
        - The error bounds increase, reducing the accuracy of the reported counts.

    Examples:
        >>> import ray
        >>> from ray.data.aggregate import ApproximateTopK
        >>> ds = ray.data.from_items([
        ...     {"word": "apple"}, {"word": "banana"}, {"word": "apple"},
        ...     {"word": "cherry"}, {"word": "apple"}
        ... ])
        >>> result = ds.aggregate(ApproximateTopK(on="word", k=2))
        >>> # Result: {'approx_topk(word)': [{'word': 'apple', 'count': 3}, {'word': 'banana', 'count': 1}]}

    Args:
        on: The name of the column to aggregate.
        k: The number of top items to return.
        log_capacity: Base 2 logarithm of the maximum size of the internal hash map.
            Higher values increase accuracy but use more memory. Defaults to 15.
        alias_name: The name of the aggregate. Defaults to None.
        encode_lists: If `True`, encode list elements.  If `False`, encode
            whole lists (i.e., the entire list is considered as a single object).
            `False` by default. Note that this is a top-level flatten (not a recursive
            flatten) operation.
    """

    def _require_datasketches(self):
        try:
            from datasketches import frequent_strings_sketch
        except ImportError as exc:
            raise ImportError(
                "ApproximateTopK requires the `datasketches` package. "
                "Install it with `pip install datasketches`."
            ) from exc
        return frequent_strings_sketch

    def __init__(
        self,
        on: str,
        k: int,
        log_capacity: int = 15,
        alias_name: Optional[str] = None,
        encode_lists: bool = False,
    ):

        self.k = k
        self._log_capacity = log_capacity
        self._frequent_strings_sketch = self._require_datasketches()
        self._encode_lists = encode_lists

        super().__init__(
            alias_name if alias_name else f"approx_topk({str(on)})",
            on=on,
            ignore_nulls=True,
            zero_factory=lambda: self.zero(log_capacity).serialize(),
        )

    def zero(self, log_capacity: int):
        """Create an empty frequent-items sketch.

        Args:
            log_capacity: The base-2 logarithm of the sketch's capacity, passed to the
                sketch as ``lg_max_k``.

        Returns:
            An empty ``frequent_strings_sketch``.
        """
        return self._frequent_strings_sketch(lg_max_k=log_capacity)

    def aggregate_block(self, block: Block) -> bytes:
        # Note: The datasketches Python bindings only expose frequent_strings_sketch
        # (not type-specific variants like frequent_ints_sketch). We use pickle
        # serialization as a workaround, which is less performant than native
        # type-specific sketches. Revisit if type-specific bindings are added.
        block_acc = BlockAccessor.for_block(block)
        table = block_acc.to_arrow()
        column = table.column(self.get_target_column())
        sketch = self.zero(self._log_capacity)
        for value in column:
            py_value = value.as_py()
            if self._encode_lists and isinstance(py_value, list):
                for item in py_value:
                    if item is None:
                        continue
                    dump = pickle.dumps(item).hex()
                    sketch.update(dump)
            elif py_value is not None:
                dump = pickle.dumps(py_value).hex()
                sketch.update(dump)
        return sketch.serialize()

    def combine(self, current_accumulator: bytes, new: bytes) -> bytes:
        combined = self.zero(self._log_capacity)
        combined.merge(self._frequent_strings_sketch.deserialize(current_accumulator))
        combined.merge(self._frequent_strings_sketch.deserialize(new))
        return combined.serialize()

    def finalize(self, accumulator: bytes) -> List[Dict[str, Any]]:
        from datasketches import frequent_items_error_type

        column = self.get_target_column()

        frequent_items = self._frequent_strings_sketch.deserialize(
            accumulator
        ).get_frequent_items(frequent_items_error_type.NO_FALSE_NEGATIVES)

        return [
            {column: pickle.loads(bytes.fromhex(item[0])), "count": int(item[1])}
            for item in frequent_items[: self.k]
        ]
