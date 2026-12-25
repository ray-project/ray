---
myst:
  html_meta:
    description: "Configuration options that control Ray Data execution on top of the Ray Core cluster, including job-level checkpointing."
---

(execution_configurations)=

# Execution configurations

Ray Data provides configuration options that control how a {class}`~ray.data.Dataset` executes, in addition to the configuration of the Ray Core cluster itself.

You configure Ray Data primarily through {class}`~ray.data.ExecutionOptions` or {class}`~ray.data.DataContext`.

This guide describes the most important of these options and when to use them.

(configuring-executionoptions)=

## Configure {class}`~ray.data.ExecutionOptions`

Use the {class}`~ray.data.ExecutionOptions` class to configure options for Dataset execution. To use it, modify the attributes in the current {class}`~ray.data.DataContext` object's `execution_options`, as the following example shows:

```{testcode}
:hide:

import ray
```

```{testcode}
ctx = ray.data.DataContext.get_current()
ctx.execution_options.preserve_order = True
```

The following are some of the most important options:

* `resource_limits`: Set a soft limit on resource usage during execution. For example, if other parts of your code require a minimum amount of resources, you might want to limit the resources that Ray Data uses. Auto-detected by default.
* `exclude_resources`: Deprecated. Use `label_selector` to constrain Ray Data work to labeled nodes.
* `preserve_order`: Set this to preserve the ordering between blocks processed by operators under the streaming executor. Off by default.
* `actor_locality_enabled`: Deprecated. Ray Data manages actor locality internally.
* `verbose_progress`: Whether to report progress individually per operator. When off, Ray Data reports only global progress and progress for AllToAll operators. Use this option for performance debugging. On by default.

For more details on each of the preceding options, see {class}`~ray.data.ExecutionOptions`.

(configuring-datacontext)=

## Configure {class}`~ray.data.DataContext`

Use the {class}`~ray.data.DataContext` class to configure more general Ray Data options, such as observability and logging, error handling and retry behavior, and internal data formats. To use it, modify the attributes in the current {class}`~ray.data.DataContext` object, as the following example shows:

```{testcode}
:hide:

import ray
```

```{testcode}
ctx = ray.data.DataContext.get_current()
ctx.verbose_stats_logs = True
```

Many {class}`~ray.data.DataContext` options are for advanced use cases or debugging, and you usually don't need to modify them. The following are some of the most important options:

* `max_errored_blocks`: The maximum number of blocks that can have errors. A negative value means no limit. Set this option to tolerate application-level exceptions in block processing tasks. UDFs can raise these exceptions, for example on corrupted data samples, and IO errors can also cause them. A failed map task keeps the rows it produced before the error, and Ray Data drops the rest of the task's input. While Ray Data or Ray can still rerun the task, through `retried_map_errors` or the task's `max_retries` and `retry_exceptions`, a failed attempt emits no rows, so the rerun produces each row once. Use this option to keep a long-running job from failing because of a small number of bad blocks. By default, Ray Data tolerates no blocks with errors.
* `retried_io_errors`: A list of error message patterns that trigger a retry when reading or writing files. Ray Data matches each pattern first as literal text and then as a regular expression. Use it to handle transient errors from remote storage systems. By default, Ray Data retries on common transient AWS S3 errors. This option replaces the deprecated `write_file_retry_on_errors`.
* `io_retry_max_attempts`: Maximum total attempts (the first try plus retries) for Ray Data's shared file IO retry wrappers and Parquet reads. Defaults to 10, or the `RAY_DATA_IO_RETRY_MAX_ATTEMPTS` environment variable if set. Must be at least 1. Set it before creating a Dataset; filesystem wrappers created earlier keep the budget they were built with.
* `verbose_stats_logs`: Whether stats logs are verbose. Verbose logs include fields such as `extra_metrics` in the stats output, which are otherwise excluded. Off by default.
* `log_internal_stack_trace`: Whether to write the full internal stack frames from Ray Data and Ray Core to the Ray Data log file when logging a user-code error. Ray Data always omits these internal frames from `stdout`, and by default also omits them from the log file. Set this to `True` to include them in the log file. Off by default.
* `raise_original_map_exception`: Whether to raise the original exception from a map UDF instead of wrapping it in a `UserCodeException`.

For more details on each of the preceding options, see {class}`~ray.data.DataContext`.

(experimental-plan-dag-cse)=

### Share a repeated subplan experimentally

`DataContext._enable_plan_dag_cse` is an experimental option that's off by default.
When several consumers in one execution read the same intermediate dataset, Ray Data
runs an eligible subplan once and streams its output to every consumer, instead of
running it once per consumer. The whole plan still runs in one streaming execution,
and Ray Data doesn't materialize the shared output.

For example, the following query runs the join once for both branches of the union:

```python
import ray
from ray.data.expressions import col

ctx = ray.data.DataContext.get_current()
ctx._enable_plan_dag_cse = True

suppliers = ray.data.from_items([{"id": 1, "price": 10}, {"id": 2, "price": 20}])
regions = ray.data.from_items([{"id": 1, "region": "west"}, {"id": 2, "region": "east"}])
joined = suppliers.join(regions, join_type="inner", num_partitions=2, on=("id",))
result = joined.union(joined.filter(expr=col("price") < 15))
rows = result.take_all()
```

Ray Data shares a subplan when the same intermediate dataset, such as `joined` in the example, appears more than once in the query. A subplan that you build twice from the same inputs runs once for each time you build it.

The shared subplan produces the rows and columns that at least one consumer uses:

- If consumers select different columns, the subplan produces every column that a consumer selects.
- If every consumer filters the subplan's output, the subplan keeps the rows that pass at least one consumer's filter.
- A consumer that uses fewer rows or columns than the subplan produces, as the second branch in the example does, applies its own filter and column selection to what it reads.

A subplan is eligible when it contains an inner join and only reads in-memory inputs,
selects columns, and filters with column expressions. Ray Data doesn't assume that
user-defined functions are deterministic, so it never shares them. External Parquet
sources require `_plan_dag_cse_assume_immutable_inputs=True`.

Sharing runs fewer tasks, which doesn't always make a query faster. A query whose consumers each filter the join down to a small part can run slower with sharing than without it.

Sharing has three costs:

- A consumer that reads more slowly than the others keeps the blocks that it hasn't
  read yet in the object store. These blocks count against the shared operator's
  budget, so backpressure applies as usual.
- Ray Data doesn't fuse a consumer's operators into a shared subplan. A consumer that
  starts with an expensive map can run slower than it does without sharing.
- If consumers filter on columns from different inputs of the join, Ray Data can't apply either filter before the shared join. The join then produces rows that each consumer's own copy would've skipped.

Checkpointing, lineage reconstruction, executions that set `max_errored_blocks`, and
the actor-only backend keep one copy of the subplan per consumer.

(job-level-checkpointing)=

### Configure job-level checkpointing

Ray Data supports job-level checkpointing to improve fault tolerance for long-running batch pipelines. When you enable it, Ray Data can resume a failed job by skipping rows that a previous run processed successfully, instead of restarting from the beginning.

To configure job-level checkpointing, specify a {class}`~ray.data.checkpoint.CheckpointConfig` on the current {class}`~ray.data.DataContext`.

The following example configures job-level checkpointing:

```python
import ray
from ray.data.checkpoint import CheckpointConfig

ctx = ray.data.DataContext.get_current()
ctx.checkpoint_config = CheckpointConfig(
    id_column="id",
    checkpoint_path="s3://my-bucket/ray-data-checkpoints",  # Must be accessible by all nodes
    delete_checkpoint_on_success=False,  # Preserves checkpoints after successful runs
)
```

Job-level checkpointing suits pipelines where each input row produces one output row, such as `map`-style batch inference that ends in a file write. Ray Data processes each input row at least once. It doesn't checkpoint join or aggregation state.

#### Checkpoint without an ID column

Checkpointing needs a way to identify each input row. If your dataset has a unique ID column, pass it as `id_column`. If it doesn't, set `generated_id_column` instead. Ray Data then generates an ID for every row from where the row lives in its Parquet file: the file, the row group, and the row's position in that row group.

```python
ctx.checkpoint_config = CheckpointConfig(
    generated_id_column="row_id",
    checkpoint_path="s3://my-bucket/ray-data-checkpoints",
)
```

When a job resumes, Ray Data skips committed work before reading it. It doesn't list files whose rows are all committed, doesn't read row groups whose rows are all committed, and processes only the uncommitted rows of a partly committed row group.

Keep the following in mind when you use generated row IDs:

- Ray Data generates row IDs only for Parquet inputs that `ray.data.read_parquet` reads on the V2 datasource path, which is the default. For other inputs, running the dataset raises an error. Use `id_column` for them instead.
- Run the same pipeline when you resume, including any filters. Ray Data counts each row's position after it applies the filters it pushes into the read, so a changed filter gives rows different IDs.
- Ray Data writes the generated ID column to the output. If you select columns, keep the generated column, or the write fails.
