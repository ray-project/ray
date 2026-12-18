---
myst:
  html_meta:
    description: "Aggregate Ray Data Datasets with built-in aggregations and custom aggregators, including a worked example building a custom mean aggregator."
---

(aggregations)=

# Aggregating data

This page describes how to aggregate a {class}`~ray.data.dataset.Dataset` with the built-in aggregation functions in Ray Data and with custom aggregators that you implement.

(basic-aggregations)=

## Use built-in aggregations

Ray Data provides built-in aggregation functions such as {meth}`~ray.data.Dataset.max`, {meth}`~ray.data.Dataset.min`, and {meth}`~ray.data.Dataset.sum`.

You can call these functions directly on a Dataset or on a GroupedData object, as the following example shows:

```{testcode}
import ray

# Create a sample dataset
ds = ray.data.range(100)
ds = ds.add_column("group_key", lambda x: x["id"].to_numpy() % 3)
# Schema: {'id': int64, 'group_key': int64}

# Find the max
result = ds.max("id")
# result: 99

# Find the minimum value per group
result = ds.groupby("group_key").min("id")
# result: [{'group_key': 0, 'min(id)': 0}, {'group_key': 1, 'min(id)': 1}, {'group_key': 2, 'min(id)': 2}]
```

For the full list of built-in aggregation functions, see the {ref}`Dataset API reference <dataset-api>`.

Each of the preceding methods also has a corresponding {ref}`AggregateFnV2 <aggregations_api_ref>` object. Pass these objects to {meth}`~ray.data.Dataset.aggregate()` or {meth}`Dataset.groupby().aggregate() <ray.data.grouped_data.GroupedData.aggregate>`.

The following example uses aggregation objects directly with a Dataset:

```{testcode}
import ray
from ray.data.aggregate import Count, Mean, Quantile

# Create a sample dataset
ds = ray.data.range(100)
ds = ds.add_column("group_key", lambda x: x["id"].to_numpy() % 3)

# Count all rows
result = ds.aggregate(Count())
# result: {'count()': 100}

# Calculate mean per group
result = ds.groupby("group_key").aggregate(Mean(on="id")).take_all()
# result: [{'group_key': 0, 'mean(id)': ...},
#          {'group_key': 1, 'mean(id)': ...},
#          {'group_key': 2, 'mean(id)': ...}]

# Calculate 75th percentile
result = ds.aggregate(Quantile(on="id", q=0.75))
# result: {'quantile(id)': 75.0}
```

You can also compute multiple aggregations at once:

```{testcode}
import ray
from ray.data.aggregate import Count, Mean, Min, Max, Std

ds = ray.data.range(100)
ds = ds.add_column("group_key", lambda x: x["id"].to_numpy() % 3)

# Compute multiple aggregations at once
result = ds.groupby("group_key").aggregate(
    Count(on="id"),
    Mean(on="id"),
    Min(on="id"),
    Max(on="id"),
    Std(on="id")
).take_all()
# result: [{'group_key': 0, 'count(id)': 34, 'mean(id)': ..., 'min(id)': ..., 'max(id)': ..., 'std(id)': ...},
#          {'group_key': 1, 'count(id)': 33, 'mean(id)': ..., 'min(id)': ..., 'max(id)': ..., 'std(id)': ...},
#          {'group_key': 2, 'count(id)': 33, 'mean(id)': ..., 'min(id)': ..., 'max(id)': ..., 'std(id)': ...}]
```

(custom-aggregations)=

## Create custom aggregations

To create a custom aggregation, implement the {class}`~ray.data.aggregate.AggregateFnV2` interface. You must implement the following two methods:

1. `aggregate_block`: Processes a single block of data and returns a partial aggregation result.
1. `combine`: Merges two partial aggregation results into a single result.

You can also override `finalize`, which transforms the final accumulated result into the desired output format. By default, `finalize` returns the accumulator unchanged, which suits aggregations such as sum, count, min, and max.

Optionally, implement `raw_to_partial`, which turns each row of a block into its own accumulator. With the default `SHUFFLE_V2` shuffle strategy, map tasks run `aggregate_block` on every group before shuffling. When most group keys are unique, that work shrinks nothing, so if every aggregation in the query implements `raw_to_partial`, map tasks can skip it and ship rows as they are. The reducer then converts them with `raw_to_partial` and merges them with `combine`.

Ray Data runs an aggregation in the following steps:

1. **Initialization**: Ray Data creates an initial accumulator with `zero_factory` for each group, or for the entire dataset when you don't group.
1. **Block aggregation**: Ray Data applies the `aggregate_block` method to each block independently.
1. **Combination**: The `combine` method merges partial results into a single accumulator.
1. **Finalization**: The `finalize` method transforms the final accumulator into the desired output.

### Example: Create a custom mean aggregator

The following example creates a custom aggregator that calculates the mean of the values in a column:

```{testcode}
import numpy as np
from ray.data.aggregate import AggregateFnV2
from ray.data._internal.util import is_null
from ray.data.block import Block, BlockAccessor, AggType, U
import pyarrow.compute as pc
from typing import List, Optional

class Mean(AggregateFnV2):
    """Defines mean aggregation."""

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
            # NOTE: We've to copy returned list here, as some
            #       aggregations might be modifying elements in-place
            zero_factory=lambda: list([0, 0]),  # noqa: C410
        )

    def aggregate_block(self, block: Block) -> AggType:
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

    def combine(self, current_accumulator: AggType, new: AggType) -> AggType:
        return [current_accumulator[0] + new[0], current_accumulator[1] + new[1]]

    def finalize(self, accumulator: AggType) -> Optional[U]:
        if accumulator[1] == 0:
            return np.nan

        return accumulator[0] / accumulator[1]

    def raw_to_partial(self, block: Block) -> List[Optional[List]]:
        # What `aggregate_block` returns for a block holding only that row.
        values = BlockAccessor.for_block(block).to_arrow()[self._target_col_name]
        return [None if v is None else [v, 1] for v in values.to_pylist()]
```

(aggregation-shuffle)=

## How aggregations shuffle

Group-bys and aggregations run on {ref}`shuffle v2 <shuffle-v2>`, the default `ShuffleStrategy.SHUFFLE_V2`. Map tasks hash-partition rows by the group keys and write each partition to local disk, and one reduce task per partition finalizes the groups. {ref}`Disk-based shuffle <disk-based-shuffle>` explains the transport.

Before shuffling, each map task combines rows that share a key into partial results, such as one running sum per key, so reduce tasks receive less data. When most keys are distinct that step adds work without shrinking anything, so each map task samples its input and skips partial aggregation when the estimated number of distinct keys exceeds 80% of the sampled rows. You can force the step on or off with `DataContext.partial_aggregation_mode`, and {ref}`Adaptive partial aggregation <adaptive-partial-aggregation>` covers the other settings.

:::{warning}
`ShuffleStrategy.HASH_SHUFFLE`, `ShuffleStrategy.SORT_SHUFFLE_PULL_BASED`, and `ShuffleStrategy.SORT_SHUFFLE_PUSH_BASED` are deprecated and will be removed in Ray 2.64.
:::
