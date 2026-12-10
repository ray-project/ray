# The `Dataset` API

`ray.data.Dataset` is built from mixins, one per family of operations. Each
family lives in its own module of this package, and `__init__.py` composes them
into `Dataset` and `MaterializedDataset`. Users still import `ray.data.Dataset`,
and `ray.data.dataset.Dataset` keeps working.

## Layout

| Module | Mixin | What goes there | API group |
| --- | --- | --- | --- |
| `base.py` | `_DatasetBase` | State every Dataset carries (logical plan, context, stats, execution cache), name and ids, pickling, Python protocols | none |
| `map.py` | `_MapMixin` | Apply a user-defined function to rows or batches: `map`, `map_batches`, `flat_map` | Basic Transformations |
| `columns.py` | `_ColumnsMixin` | Add, drop, select or rename columns: `select_columns`, `drop_columns`, `rename_columns` | Basic Transformations |
| `expressions.py` | `_ExpressionsMixin` | Compute columns from `ray.data.expressions`: `with_column`, `with_columns` | Expressions |
| `filter.py` | `_FilterMixin` | Keep a subset of rows: `filter`, `limit`, `random_sample` | Basic Transformations |
| `shuffle.py` | `_ShuffleMixin` | Reorder rows or move them between blocks: `sort`, `random_shuffle`, `repartition` | Sorting, Shuffling and Repartitioning |
| `split.py` | `_SplitMixin` | Turn one Dataset into several: `split`, `streaming_split`, `train_test_split` | Splitting, Merging, Joining Datasets |
| `combine.py` | `_CombineMixin` | Turn several Datasets into one: `union`, `join`, `mix`, `zip` | Splitting, Merging, Joining Datasets |
| `aggregate.py` | `_AggregateMixin` | Group rows, or reduce them to values: `groupby`, `aggregate`, `sum`, `unique` | Grouped and Global Aggregations |
| `consume.py` | `_ConsumeMixin` | Return rows or batches to the caller: `take`, `iter_batches`, `iter_torch_batches` | Consuming Data |
| `metadata.py` | `_MetadataMixin` | Report anything but the rows: `count`, `schema`, `stats`, `explain`, and the repr | Inspecting Metadata |
| `convert.py` | `_ConvertMixin` | Convert to another library's data structure or to object refs: `to_pandas`, `to_arrow_refs` | I/O and Conversion |
| `write.py` | `_WriteMixin` | `write_datasink`, which every writer delegates to | I/O and Conversion |
| `write_files.py` | `_WriteFilesMixin` | Tabular file formats: Parquet, CSV, JSON, ORC | I/O and Conversion |
| `write_ml_files.py` | `_WriteMLFilesMixin` | ML file formats: images, NumPy, TFRecords, WebDataset | I/O and Conversion |
| `write_tables.py` | `_WriteTablesMixin` | Table formats that commit through a log or catalog: Iceberg, Delta Lake, Lance | I/O and Conversion |
| `write_databases.py` | `_WriteDatabasesMixin` | Databases, warehouses and streaming services: SQL, Snowflake, BigQuery, Kafka | I/O and Conversion |
| `execution.py` | `_ExecutionMixin` | Run the plan: `materialize`, lineage serialization, the private `_execute*` methods | Execution |

Every mixin subclasses `_DatasetBase`, and the writers subclass `_WriteMixin`.
`Dataset` lists the other mixins in the order of this table, and inherits
`_DatasetBase` and `_WriteMixin` through them.

Supporting modules:

- `api_groups.py`: the API group names.
- `schema.py`: `Schema`, which `Dataset.schema()` returns.
- `_remote_args.py`: helpers for the named remote arguments that transformations and reads accept.

## Finding a method

A method's section in the API reference names its module in the table above,
and each mixin is named after its module: `write_ml_files.py` holds
`_WriteMLFilesMixin`. From Python, `ray.data.Dataset.<method>.__module__`
names the module. `columns()` and `schema()` report metadata, so they're in
`metadata.py`, not in `columns.py` or `schema.py`.

## Where a new method goes

1. Choose the `api_group` for the method, which sets its section in the API
   reference. The table lists the modules for each group.
2. Within that group, pick the module whose "What goes there" describes the
   method. A `write_*` method goes in the `write_*` module for its
   destination, a `to_*` method in `convert.py`, and an `iter_*` method in
   `consume.py`.
3. Add the method to that module's mixin.

`tests/unit/test_dataset_layout.py` fails if a method's `api_group` or name
prefix doesn't match its module.

If no module fits, add one: create `<family>.py` with a `_<Family>Mixin`
that subclasses `_DatasetBase` (or `_WriteMixin` for a writer), add it to the
bases of `Dataset` in `__init__.py`, and add it to the table above and to
`test_dataset_layout.py`. Mixin names start with an underscore because they
aren't public API: users only see their methods, through `Dataset`.

## Rules

- Each module stays under 1,000 lines, and `test_dataset_layout.py` enforces it.
  When a module nears the limit, split it along a seam a reader can predict:
  the writers are split by destination, and `expressions.py` by API group.
- Each name, private helpers included, is defined in one mixin only. The
  mixins sit side by side in `Dataset`, so a second definition would silently
  shadow the first. `test_dataset_layout.py` enforces it. Only
  `MaterializedDataset` overrides a mixin method (`num_blocks`).
- Mixins add methods only. Every instance attribute is set in `_DatasetBase`.
- A transformation returns `Dataset._from_parent(self, logical_plan)`. That is a
  plain `Dataset` even when `self` is a `MaterializedDataset`.
- `Dataset` and `MaterializedDataset` are built from the mixins, so the mixin
  modules can't import them. `__init__.py` binds both classes into every mixin
  module after composing them, so methods can use them like any other global.
  Import them under `TYPE_CHECKING` for type checkers. Only the modules of
  `Dataset`'s bases get this binding: a helper module imports `Dataset` inside
  the function that uses it.
- CI type-checks this package with pyrefly, except the modules listed in
  `ci/lint/pyrefly-excluded-files.txt`. The modules split from `dataset.py`
  are excluded for now, as `dataset.py` was, but a new module isn't. A mixin's
  `self` only has the methods of its own class and its bases, so annotate
  `self: "Dataset"` on a method that calls another family's methods.
- A helper that only one family uses goes in that family's module. A helper
  that several families use goes in a private module of this package, like
  `_remote_args.py`.

## Adding an operation end to end

The `Dataset` method is only the entry point. A new operation usually touches
these places, in order:

1. **API method**, in the module of this package that the table names. It
   validates arguments and appends a logical operator:
   `Dataset._from_parent(self, LogicalPlan(op, self.context))`.
2. **Logical operator**, in `_internal/logical/operators/`. The file is chosen
   by the operator's shape: `map_operator.py` for row and batch transforms
   (including `Filter` and `Project`), `one_to_one_operator.py` (`Limit`),
   `all_to_all_operator.py` (sorts, shuffles, repartitions, aggregates),
   `n_ary_operator.py` (`Union`, `Zip`, `Mix`), `join_operator.py`,
   `streaming_split_operator.py`, `count_operator.py`, `read_operator.py` and
   `write_operator.py`.
3. **Optimizer rules**, if the operator can be pushed down, fused or
   eliminated, in `_internal/logical/rules/`.
4. **Physical planning**: a `plan_*` function in `_internal/planner/`, registered
   for the logical operator in `_DEFAULT_PLAN_FNS` in `planner.py`.
5. **Physical operator**, in `_internal/execution/operators/`, if no existing
   one can run it. Most transformations reuse `MapOperator`.
6. **Tests**, in `python/ray/data/tests/`. Tests that don't need a Ray cluster
   go in `tests/unit/`.
7. **Docs**: annotated methods appear in the `Dataset` API reference under
   their `api_group` automatically. Writers and converters are also listed by
   format in `doc/source/data/api/saving_data.rst`.
