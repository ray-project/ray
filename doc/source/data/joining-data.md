---
myst:
  html_meta:
    description: "Join Ray Data Datasets on key columns using the supported join types, and tune the partition and aggregator counts."
---

(joining-data)=

# Joining data

:::{note}
Joins are experimental, and some behavior might not work as expected. Joins are available in Ray 2.46 and later.
:::

Ray Data joins multiple {class}`~ray.data.dataset.Dataset` instances on the key columns you provide, using any of the supported join types:

```{testcode}
import ray

doubles_ds = ray.data.range(4).map(
    lambda row: {"id": row["id"], "double": int(row["id"]) * 2}
)

squares_ds = ray.data.range(4).map(
    lambda row: {"id": row["id"], "square": int(row["id"]) ** 2}
)

doubles_and_squares_ds = doubles_ds.join(
    squares_ds,
    join_type="inner",
    num_partitions=2,
    on=("id",),
)
```

Ray Data supports the following join types:

- **Inner and outer joins**: Inner, left outer, right outer, and full outer.
- **Semi joins**: Left semi and right semi joins return all rows that have at least one matching row in the other table. They return only the columns from the requested side.
- **Anti joins**: Left anti and right anti joins return rows that have no matching rows in the other table. They return only the columns from the requested side.

See {meth}`Dataset.join <ray.data.Dataset.join>` for the current list.

(join-conditions)=

## Join on more than one column pair

`on` and `right_on` name the key columns that Ray Data hash-partitions both datasets on, and they accept several columns. When the two datasets must agree on more than one column pair, list every pair as a key instead of filtering after the join: a filter runs only after the join has materialized every row pair that matches the first key, while a composite key lets the hash partitioning enforce all of them.

You can also pass the extra equalities as a `condition` expression over the input column names. Ray Data hash-partitions on each `col("a") == col("b")` conjunct that compares a column of one dataset with a column of the other, the same as on a key pair, so the two joins below match the same rows:

```{testcode}
from ray.data.expressions import col

orders_ds = ray.data.from_items(
    [{"order_id": i, "customer": i % 3, "region": i % 2} for i in range(6)]
)
customers_ds = ray.data.from_items(
    [{"id": i, "home_region": i % 2} for i in range(3)]
)

composite_key_ds = orders_ds.join(
    customers_ds,
    join_type="inner",
    num_partitions=2,
    on=("customer", "region"),
    right_on=("id", "home_region"),
)

condition_ds = orders_ds.join(
    customers_ds,
    join_type="inner",
    num_partitions=2,
    on=("customer",),
    right_on=("id",),
    condition=col("region") == col("home_region"),
)
```

The two differ in their output columns. A key pair from `on` and `right_on` becomes one column, named after the left key (after the right key for a `right_outer` join), so `composite_key_ds` has `region` but no `home_region`. A pair from a `condition` keeps both columns with their own values, so `condition_ds` has `region` and `home_region`, the same columns as filtering on `col("region") == col("home_region")` after the join. In an outer join, a row without a match has nulls in the other dataset's columns, including its `condition` column. A `condition` complements `on`; it can't replace it. A column name that exists in both datasets is ambiguous in a `condition`, so rename it on one side first. Ray Data hash-partitions on each column only once, so an equality on a column that's already in `on` or `right_on`, or a second equality on the same column, doesn't become a key pair. Ray Data evaluates such an equality, and every conjunct that isn't an equality between a column of each dataset, such as `col("quantity") < col("limit")`, on each key-matched pair of rows as the join runs.

These conjuncts have the semantics of a SQL `ON` clause for every join type: a pair of rows that fails one isn't a match. An outer join still emits a row whose pairs all fail, with nulls in the other dataset's columns, and semi and anti joins count only the pairs that pass. Filtering after the join with {meth}`Dataset.filter <ray.data.Dataset.filter>` returns the same rows only for an inner join.

Internally, joins hash-partition both datasets on the join keys and join each partition with Polars. By default, joins use {ref}`shuffle v2 <shuffle-v2>`, which is the `ShuffleStrategy.SHUFFLE_V2` strategy. See {ref}`Tune shuffle v2 <tuning-shuffle-v2>` for its settings. The previous {ref}`hash-shuffle implementation <hash-shuffle>`, `ShuffleStrategy.HASH_SHUFFLE`, is deprecated and will be removed in Ray 2.64.

(configuring-joins)=

## Configure joins

Joins are generally memory-intensive and require accurate memory accounting and projection, so they're sensitive to skew and imbalance in the dataset.

Joins accept the following two partitioning parameters. Only `num_partitions` affects join performance:

- `num_partitions`: Required. The number of hash partitions to split both incoming datasets into. See {ref}`Configure the number of partitions <joins_configuring_num_partitions>` for tuning guidance.
- `partition_size_hint`: Deprecated. A hint to the join operator about the estimated average size of an individual partition, in bytes. Ray Data ignores this parameter, and a future release removes it. Passing a value emits a `DeprecationWarning`. Instead of a hint, the join path sizes reduce-task memory from observed partition sizes.

(joins_configuring_num_partitions)=
(configuring-the-number-of-partitions)=

## Configure the number of partitions

The number of partitions, also called blocks, sets a trade-off between the size of the batch of rows that each task handles and the memory that the operation on those rows requires.

As a rule of thumb, keep partitions large, but not so large that they cause out-of-memory (OOM) errors. Joined partitions that are too large to fit in memory cause OOM errors. Don't create too many small partitions either, because passing a large number of smaller objects adds overhead.

(configuring-the-number-of-aggregators)=

## Configure the number of aggregators

:::{warning}
Aggregators belong to the deprecated `ShuffleStrategy.HASH_SHUFFLE` strategy. The default {ref}`shuffle v2 <shuffle-v2>` runs joins as reduce tasks and has no aggregator actors, so it ignores `DataContext.max_hash_shuffle_aggregators`. That setting is deprecated and will be removed in Ray 2.64 together with `HASH_SHUFFLE`.
:::

*Aggregators* are worker actors that perform the joins, aggregations, and shuffling. They receive individual partition chunks from the incoming blocks and aggregate them as the operation requires.

Consider the following when you configure the number of aggregators in your pool:

- The number of aggregators defaults to the smallest of `num_partitions`, the number of CPUs in the cluster, and `DataContext.max_hash_shuffle_aggregators`, which is 128 by default.
- An individual aggregator might handle more than one partition. Ray Data splits partitions evenly among the aggregators in round-robin fashion.
- Aggregators are stateful components that hold the partitions in memory during shuffling.

:::{note}
As a rule of thumb, avoid setting `num_partitions` far higher than the number of aggregators, because doing so might create bottlenecks.
:::

To cap the number of aggregators, set `DataContext.max_hash_shuffle_aggregators`. Ray Data also caps the number of aggregators at the number of CPUs in the cluster. To allocate one partition per aggregator, set `max_hash_shuffle_aggregators >= num_partitions` and make sure the cluster has at least `num_partitions` CPUs.
