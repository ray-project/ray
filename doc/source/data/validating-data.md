---
myst:
  html_meta:
    description: "Stop a Ray Data pipeline when rows break a rule with Dataset.expect, find the failing rows, and route them to a quarantine location."
---

(validating_data)=

# Validating data

Use {meth}`Dataset.expect() <ray.data.Dataset.expect>` to stop a pipeline when rows break a rule, before bad data reaches a sink or a model. This page shows how to write rules, what happens when a row fails, and how to split good rows from bad ones.

(validating-data-rules)=

## Check rows against a rule

Pass {meth}`~ray.data.Dataset.expect` a boolean expression built with the {ref}`expressions API <expressions-api>`. It returns a dataset with the same rows. Ray Data checks each block against the rule while the dataset executes, in the same task as the operators around it, so the check doesn't read the data a second time.

```{testcode}
import ray
from ray.data.expressions import col

ds = ray.data.from_items(
    [
        {"user_id": 1, "amount": 25.0},
        {"user_id": 2, "amount": 40.0},
    ]
)
ds = ds.expect(col("amount") >= 0).expect(col("user_id").is_not_null())
print(ds.count())
```

```{testoutput}
2
```

A row fails a rule when the expression is false or null for it. These are the rows that {meth}`Dataset.filter(expr=...) <ray.data.Dataset.filter>` with the same expression would drop. To accept nulls, say so in the rule:

```{testcode}
ds = ray.data.from_items([{"amount": 25.0}, {"amount": None}])
ds = ds.expect(col("amount").is_null() | (col("amount") >= 0))
print(ds.count())
```

```{testoutput}
2
```

A rule can use any expression that `filter(expr=...)` accepts, including a function decorated with {func}`~ray.data.expressions.udf` that returns a boolean column. A callable-class UDF needs an actor, so compute its value with {meth}`~ray.data.Dataset.with_column` first and pass that column to `expect()`.

(validating-data-failures)=

## Handle a failed check

The first block with a failing row raises {class}`~ray.data.exceptions.DataQualityError`, and the execution stops. The error names the rule and counts the failing rows in that block. It doesn't include row values, because the message reaches logs and the Ray Dashboard.

```{testcode}
from ray.data.exceptions import DataQualityError

ds = ray.data.from_items([{"amount": 25.0}, {"amount": -3.0}])
rule = col("amount") >= 0
try:
    ds.expect(rule).materialize()
except DataQualityError:
    failing_rows = ds.filter(expr=~rule | rule.is_null()).take_all()
    print(failing_rows)
```

```{testoutput}
[{'amount': -3.0}]
```

The preceding example finds the failing rows with `filter()`, which keeps rows where the rule is false or null.

Keep the following in mind when you use `expect()`:

- Ray Data checks only the rows the execution reads. For example, `ds.expect(rule).take(10)` checks about 10 rows.
- `DataContext.max_errored_blocks` doesn't skip a `DataQualityError`. Skipping the block would drop the rows that broke the rule without a trace.

:::{warning}
A sink such as {meth}`~ray.data.Dataset.write_parquet` might write blocks that passed before a later block fails. Write to a staging location, and move the output after the run succeeds.
:::

(validating-data-quarantine)=

## Quarantine rows that fail

To keep the good rows and set the bad ones aside instead of stopping, compute the rule once as a column, then split on it:

```{testcode}
import tempfile

ds = ray.data.from_items([{"amount": 25.0}, {"amount": -3.0}, {"amount": None}])
rule = col("amount") >= 0

flagged = ds.with_column("valid", rule).materialize()
good = flagged.filter(expr=col("valid")).drop_columns(["valid"])
bad = flagged.filter(expr=~col("valid") | col("valid").is_null())
bad = bad.drop_columns(["valid"])

good.write_parquet(tempfile.mkdtemp())
bad.write_parquet(tempfile.mkdtemp())
print(good.count(), bad.count())
```

```{testoutput}
1 2
```

{meth}`~ray.data.Dataset.materialize` runs the pipeline once and holds the flagged rows in the Ray object store. Without it, each of the two writes runs the whole pipeline again, and a pipeline that isn't deterministic could put a row in both outputs or in neither.
