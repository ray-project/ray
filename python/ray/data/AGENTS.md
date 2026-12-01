# Agent Instructions for Ray Data

> These instructions apply to all AI-assisted contributions under `python/ray/data/`.
> They are in addition to the repository-wide policy in the root
> [`AGENTS.md`](../../../AGENTS.md), which always applies.

## PR Description Requirements

Every Ray Data PR description must follow these rules:

### 1. Be succinct

- Lead with one or two sentences stating what the PR changes and why.
- No filler, no restating the diff file-by-file, no boilerplate sections that
  don't apply. If a section would be empty, omit it.

### 2. Include a mermaid diagram of the new data flow

If the PR changes how data moves — through operators, planners, datasources,
block transforms, the streaming executor, or between processes — include a
mermaid diagram showing the **new** data flow:

```mermaid
flowchart LR
    A[ReadParquet] --> B[MapBatches]
    B --> C[StreamingRepartition]
    C --> D[Write]
```

Keep the diagram scoped to the components the PR actually touches. A diagram
of the entire execution pipeline is not useful; a diagram of the changed path
is.

### 3. Clearly state the before and after state

Describe both states explicitly so reviewers don't have to reverse-engineer
the baseline from the diff:

- **Before:** what the system did prior to this PR (behavior, data flow,
  performance characteristic, or bug).
- **After:** what it does with this PR applied, and what users or operators
  will observe differently.

When possible, express before vs. after as a single mermaid diagram with
color coding so the difference is interpretable at a glance: put the two
states in `Before` and `After` subgraphs, and color components that are
removed, added, or changed — leave unchanged components uncolored.

Structure each side **from high level to low level**: start at the subsystem
(use the vocabulary from section 4), then the component within it, down to
the specific piece that changed. The diagram should show a reviewer not just
*what* changed but *which subsystem it lives in and where inside that
subsystem* — demonstrating the author has that context is the point.

```mermaid
flowchart TD
    subgraph Before
        subgraph BS[Subsystem: execution]
            subgraph BC[Component: streaming executor]
                B1[MapBatches] --> B2[Write]
            end
        end
    end
    subgraph After
        subgraph AS[Subsystem: execution]
            subgraph AC[Component: streaming executor]
                A1[MapBatches] --> A3[StreamingRepartition] --> A2[Write]
            end
        end
    end
    classDef removed fill:#ffcdd2,stroke:#c62828,color:#000
    classDef added fill:#c8e6c9,stroke:#2e7d32,color:#000
    classDef changed fill:#fff9c4,stroke:#f9a825,color:#000
    class A3 added
```

Pick the drill-down depth that locates the change precisely: subsystem →
module → operator/class → method, stopping at the level where the change
actually lives. Collapse levels that add no information.

If behavior is unchanged (pure refactor), say so explicitly and state what
invariant was preserved and how it was verified.

### 4. List the Ray Data subsystems touched

Name the subsystems the PR changes so reviewers and CODEOWNERS can route and
scope their review. Use these names (with the main code location):

- **API** — public `Dataset`/`DataIterator`/`read_*` surface (`dataset.py`, `read_api.py`, `iterator/`)
- **Logical planning / query optimization** — logical operators, optimizer rules (`_internal/logical/`)
- **Physical planning** — logical-to-physical translation (`_internal/planner/`)
- **Execution** — streaming executor, physical operators (`_internal/execution/`)
- **Resource allocation / backpressure** — resource manager, backpressure policies, autoscaling (`_internal/execution/resource_manager.py`, `backpressure_policy/`, `autoscaler/`, `actor_autoscaler/`, `cluster_autoscaler/`)
- **IO** — datasources and datasinks (`_internal/datasource/`, `_internal/datasource_v2/`, `datasource/`)
- **Block / data format** — block builders, Arrow/pandas blocks, batching (`arrow_block.py`, `pandas_block.py`, `block_batching/`, `batcher.py`)
- **Shuffle / aggregation** — sorts, joins, repartitions, aggregates (`aggregate.py`, `gpu_shuffle/`, shuffle operators)
- **Observability** — stats, metrics, progress, issue detection (`stats.py`, `progress/`, `issue_detection/`, exporters)

A single line is enough, e.g. `Subsystems: physical planning, execution`. If a
change spans many subsystems, call out which one carries the behavioral change
versus which are mechanical ripple edits.

### 5. Describe the PR stack (stacked PRs only)

If the PR is part of a stack, reviewers need to see where it sits and what
is deliberately left for later PRs. Add a `Stack` section that:

- Lists every PR in the stack in merge order, each with its link (or branch
  name if not yet opened) and a one-line summary. Mark the current PR.
- Names the base this PR targets. Until the PRs below it merge, the diff
  includes their changes, so tell reviewers which commits belong to this PR.
- States what this PR deliberately leaves out and which later PR covers it,
  so reviewers don't flag planned follow-up work as missing.
- Says whether this PR can merge on its own or depends on the PRs below it.

Keep it current: when a PR in the stack merges, is reordered, or changes
scope, update the section in every open PR of the stack. Omit the section
for standalone PRs.

### Template

````markdown
## Summary
<one or two sentences: what changed and why>

## Before
<prior behavior / data flow / bug>

## After
<new behavior and what's observably different>

<!-- Where possible, show before vs. after as one color-coded mermaid diagram
     (Before/After subgraphs; red = removed, green = added, yellow = changed),
     structured high level to low level: subsystem -> component -> change -->

## Subsystems
<e.g. logical planning, execution, resource allocation>

## Data flow
<!-- Optional - include only if data flow changes -->
```mermaid
flowchart LR
    ...
```

## Stack
<!-- Optional - include only for stacked PRs -->
1. #<pr> <one-line summary> (merged / in review)
2. **#<pr> <one-line summary> ← this PR** (base: `<branch>`)
3. `<branch or #pr>` <one-line summary> (planned)

Deferred to later PRs: <what's intentionally not here, and which PR covers it>

## Testing
<commands run and results>
````

## Design Principles

These hold across every Ray Data component. A change that breaks one needs an
explicit justification in the PR.

- **Lazy and streaming.** Transforms only build a plan; execution starts when
  the dataset is consumed. Never materialize all blocks where a streaming
  path exists.
- **Bounded memory.** Object store usage is budgeted per operator and enforced
  by backpressure. New operators must report usage and honor backpressure.
- **Arrow-first, zero-copy.** Blocks are `pa.Table` by default; pandas is a
  fallback. Slice, don't copy; avoid `to_pandas()`/`to_pylist()` on hot paths.
- **Immutable plans.** `Dataset` and logical operators are immutable; a
  transform returns a new `Dataset`, an optimizer rule returns a new DAG.
- **Config lives in `DataContext`.** A dataset captures a copy of the context
  at creation; internals pass that copy along instead of calling
  `DataContext.get_current()` or reading env vars.
- **Fault tolerance stops at the driver.** Task, worker, actor, and lost
  objects are recovered (Ray Core retries/lineage, actor restarts,
  `max_errored_blocks`). Execution state lives only in driver memory, so a
  driver or head failure fails the run. This is an accepted design trade-off,
  not a bug to fix; the only recovery is job-level checkpointing (`ray.data.checkpoint`, enabled via `DataContext.checkpoint_config`, at-least-once, no join/aggregate state).
- **Work stays off the driver.** Listing, reading, and per-block work run in
  tasks; the driver only schedules.

## Key Modules

Paths are relative to `python/ray/data/`. Per-subsystem review rules live in
the `REVIEW.md` next to the code; read it before changing that subsystem.

### API: `Dataset`, `read_*`, `DataIterator`
- **Owns:** the public surface (`dataset.py`, `read_api.py`, `grouped_data.py`,
  `iterator.py`, `expressions.py`). Builds the logical plan; triggers execution.
- **Pattern:** each transform wraps a new logical op over
  `self._logical_plan.dag` and returns `Dataset._from_parent(...)`. Plan state
  (`_logical_plan`, `_context`, `_cache`) lives on `Dataset`; there is no
  `ExecutionPlan` class. `_ExecutionCache` is keyed on the identity of the
  (optimized) DAG.
- **Lives by:** consumption (`iter_*`, `take`, `write_*`, `materialize`) is the
  only trigger. `materialize()` returns a `MaterializedDataset` over
  `InputData`.

### `DataContext` (`context.py`)
- **Owns:** every tunable knob, as typed dataclass fields defaulting to
  env-backed `DEFAULT_*` constants, plus a free-form `get_config`/`set_config`.
- **Pattern:** a process-global default; datasets take a deep copy at creation
  and ship it to workers explicitly (`_set_current(ctx)` in tasks/actors).
- **Lives by:** add new knobs here, never as module-level env reads.

### Logical plan and optimizer (`_internal/logical/`)
- **Owns:** logical operators (`operators/`), rules (`rules/`), rule ordering
  (`ruleset.py`), and the pipeline (`optimizers.py`).
- **Pattern:** operators are frozen dataclasses; rewrites go bottom-up through
  `_apply_transform` and copy only changed nodes. Capabilities are mixins
  (`LogicalOperatorSupports*Pushdown`) that rules check for. Two rulesets:
  logical (before planning) and physical (after planning). Each runs to a fixpoint;
  order comes from a topological sort over `Rule.dependencies()`/`dependents()`.
- **Lives by:** rules are semantics-preserving and idempotent, declare
  ordering through dependencies, and never mutate shared operators.

### Planner (`_internal/planner/`)
- **Owns:** logical → physical translation.
- **Pattern:** a registry dict `_DEFAULT_PLAN_FNS` from logical op type to plan
  function (first `isinstance` match wins), applied post-order. Not a visitor.
  An unregistered op fails at planning time.
- **Lives by:** `ray_remote_args`, concurrency, block sizes, and `DataContext`
  overrides survive translation.

### Expressions (`expressions.py`, `_internal/planner/plan_expression/`)
- **Owns:** column expressions for projections, filters, and `with_column`.
- **Pattern:** an immutable tree of frozen dataclasses, traversed by visitors
  (`_ExprVisitor`: PyArrow lowering, column collection, substitution,
  fingerprinting). `==` builds an expression; compare with
  `structurally_equals`.
- **Lives by:** pushdown is done by logical rules (`PredicatePushdown`,
  `ProjectionPushdown`), never inside the expression.

### Streaming executor (`_internal/execution/`)
- **Owns:** running the physical DAG: dispatching tasks, moving bundles
  between operators, feeding the consumer.
- **Pattern:** `StreamingExecutor` is a daemon thread running one scheduling
  loop (`_scheduling_loop_step`): `ray.wait` (0.1s) → collect outputs →
  repeatedly `select_operator_to_run` + `dispatch_next_task` → autoscalers →
  update state. The consumer thread polls a thread-safe output queue.
  Helper threads: metadata prefetch, and `BlockRefCounter` callbacks on a
  Ray Core thread.
- **Lives by:** the loop never blocks (no `ray.get` on it). Every backpressure
  path keeps liveness: if nothing is running and the consumer is idle, an
  operator runs anyway. Loop exceptions are raised to the consumer.

### Physical operators (`_internal/execution/operators/`, `interfaces/`)
- **Owns:** per-stage execution: `add_input` / `has_next` / `get_next` /
  `all_inputs_done` over `RefBundle` streams.
- **Pattern:** stateful, non-serializable, driver-only objects. Families:
  `MapOperator` (task pool or actor pool, chosen by compute strategy),
  `AllToAllOperator` (barrier), `HashShufflingOperatorBase` (map →
  partition → stateful aggregator actors), `InputDataBuffer` (source),
  `OutputSplitter` (for `streaming_split`).
- **Lives by:** `RefBundle.owns_blocks` has unique/shared-pointer semantics;
  every bundle is released exactly once, since a leftover `ObjectRef` leaks
  object store memory. Metrics and queue accounting stay consistent.

### Resource allocation and backpressure (`resource_manager.py`, `backpressure_policy/`, `ranker.py`, `actor_autoscaler/`, `cluster_autoscaler/`)
- **Owns:** budgets, admission control, and scaling.
- **Pattern:** `ReservationOpResourceAllocator` reserves a share of global
  limits per eligible operator and shares the rest evenly. Backpressure policies are
  pluggable (`DataContext.set_config` key `backpressure_policies.enabled`): any policy can block a submission,
  and output reads take the minimum across policies. Operator ranking (`Ranker`) and both autoscalers are
  strategies selected by env var. Cluster requests go through one detached
  `AutoscalingCoordinator` actor shared by all datasets.
- **Lives by:** a minimum one-task reservation per operator prevents deadlock
  on small clusters. Autoscaler changes are tested for both scale-up and scale-down.

### IO

#### Datasources (reads)

**DSv2 (`_internal/datasource_v2/`), the current read path**
- **Owns:** reads, on by default (`DataContext.use_datasource_v2`).
- **Pattern:** layered abstract classes, not a factory: `DataSourceV2` →
  `Scanner` → `FileIndexer` (`list_files` → `FileManifest`) →
  `FilePartitioner` → `Reader.read` yielding `pa.Table`. Pushdowns are opt-in
  `Supports*` mixins; the optimizer calls `push_*` and gets a new scanner.
  Strict layering: `interfaces/` ← `common/` ← `formats/<name>/`.
- **Lives by:** a new format adds only `formats/<name>/` (see `README.md`);
  parquet is the reference implementation. A scanner never claims a pushdown
  its reader doesn't enforce. Components are pickled into tasks, so connections
  are opened only in `list_files`/`read`. Any Arrow table from external input
  goes through `raise_on_pickle_object_columns`.

**v1 datasources and public read APIs (`_internal/datasource/`, `datasource/`)**
- **Status: bound for deprecation.** v1 is being ported to DSv2 and will be
  removed. New read features, formats, and pushdowns use the DSv2 interfaces
  (`_internal/datasource_v2/interfaces/`), never v1.
- **Owns:** legacy readers and the public `Datasource`/`ReadTask` extension
  points.
- **Lives by:** v1 accepts only bug and security fixes. Public extension APIs
  stay backward compatible for user subclasses until they are formally
  deprecated.

#### Datasinks (writes: `datasource/datasink.py`, `datasource/file_datasink.py`, `_internal/datasource/*_datasink.py`)
- **Owns:** every write path. `Dataset.write_*` → `write_datasink()` → a
  logical `Write` op, planned by `_internal/planner/plan_write_op.py` into a
  map op that calls `Datasink.write` per task. DSv2 has no write interface;
  `Datasink` is the current write API, not part of the v1 deprecation.
- **Pattern:** a lifecycle template: `on_write_start` (driver, once) →
  `write(blocks, ctx)` (per task) → `on_write_complete(WriteResult)` (driver,
  commit) or `on_write_failed` (best effort). File sinks subclass
  `RowBasedFileDatasink` or `BlockBasedFileDatasink` and implement only the
  per-row or per-block file write.
- **Lives by:** `on_write_start` runs before any write task (file sinks call
  it before execution; others defer it to the first input bundle so it can see
  the schema). `on_write_complete` is the commit point and must succeed
  before `write_datasink()` returns. Sinks tune batching through
  `min_rows_per_write`/`min_bytes_per_write` (not both) and set
  `supports_distributed_writes=False` to pin writes to the driver node.
  Write semantics are chosen through `SaveMode`.

### Blocks (`block.py`, `_internal/arrow_block.py`, `pandas_block.py`, `table_block.py`, `output_buffer.py`, `tensor_extensions/`)
- **Owns:** the data unit, `Block = pa.Table | pd.DataFrame`, and operations on it.
- **Pattern:** `BlockAccessor.for_block` dispatches to the Arrow or pandas
  accessor; `DelegatingBlockBuilder` starts as Arrow and asserts that block
  types are never mixed.
- **Lives by:** blocks target `target_max_block_size` (128 MiB; 1 GiB for
  shuffle). `BlockOutputBuffer` splits only at ≥1.5× the target, using zero-copy
  slices. Tensors use Arrow extension types. Falling back to pickled object
  columns is opt-in and treated as a security boundary.

### Shuffle and aggregation (`aggregate.py`, `_internal/planner/plan_all_to_all_op.py`, `_internal/execution/operators/{shuffle_operators/,hash_shuffle.py,join.py}`, `_internal/gpu_shuffle/`)
- **Owns:** sort, groupby/aggregate, join, repartition, random shuffle.
- **Pattern:** `DataContext.shuffle_strategy` selects an implementation at
  planning time: `SHUFFLE_V2` (default; map/reduce ops, object store or disk
  transport), `HASH_SHUFFLE` (actor-based with `ShuffleAggregation`
  plug-ins), `GPU_SHUFFLE`, or legacy `SORT_SHUFFLE_*` (`planner/exchange/`).
  User aggregations implement `AggregateFnV2`
  (`aggregate_block` → `combine` → `finalize`).
- **Lives by:** not every strategy supports every op (TopN requires
  `SHUFFLE_V2`). `_internal/aggregate.py` is empty; the logic is elsewhere.

### Fault tolerance: lineage tracker (`_internal/execution/lineage_tracker.py`)
- **Owns:** Ray Data's own reconstruction of lost blocks, as an alternative to
  Ray Core lineage reconstruction.
- **Pattern:** a driver-side graph of data tasks and their output blocks,
  owned by `StreamingExecutor`. It is kept free of Ray types. On
  `ObjectLostError`, it resubmits the lineage chain through normal
  scheduling and backpressure.
- **Lives by:** experimental and opt-in; it is enabled only with
  `JobConfig(_disable_job_level_lineage_reconstruction=True)`, which also turns
  off Ray Core reconstruction. It supports only read + map plans without
  `preserve_order` or strict repartition; otherwise it is disabled with a
  warning that a lost object fails the dataset. Retries of one task share a
  lineage task ID.

### Observability (`_internal/stats.py`, `execution/interfaces/op_runtime_metrics.py`, `progress/`, `issue_detection/`, `*_exporter.py`)
- **Owns:** execution stats, metrics, progress bars, issue detection, and
  export events.
- **Pattern:** per-operator metrics are declared with `metric_field(...)` on
  `OpRuntimeMetrics`, pushed by the executor to one detached `_StatsActor` per
  cluster (through `_StatsManager`), and emitted as `ray.util.metrics`
  Gauge/Counter/Histogram. Ray Data never calls OpenTelemetry directly: Ray
  Core's metrics pipeline handles export (OpenTelemetry/Prometheus).
  Progress managers (Noop/Logging/Tqdm/Rich) and
  `IssueDetector`s are plug-ins; exporters are an ABC plus a logger
  implementation, gated by the export API.
- **Lives by:** observability never fails a pipeline (`_StatsManager` logs
  remote errors and does not raise them). The public `stats.py` holds only
  `DatasetSummary` (`Dataset.summary()`); it is not execution stats.

### Iteration and splitting (`_internal/iterator/`, `_internal/block_batching/`)
- **Owns:** `iter_batches`, framework conversion, `streaming_split`.
- **Pattern:** `BatchIterator` is a pipeline on a background thread:
  prefetch → resolve → batch/shuffle → format in a thread pool → reorder.
  `streaming_split` runs one executor inside a `SplitCoordinator` actor
  pinned to the driver node; N serializable iterators pull from it, and each
  epoch re-runs the dataset behind a barrier.

## Gotchas

- **Empty inputs.** Empty blocks, empty datasets, zero-row batches, and
  missing or all-null columns reach every operator. Handle them, not just
  the happy path.
- **Tensor and extension columns.** Arrow tensor extension types don't
  survive naive `pa.concat_tables`, `to_pylist`, or pandas round-trips.
  Use the block accessor helpers.
- **Pickled object columns are a security boundary.** Arrow tables from
  external input must pass `raise_on_pickle_object_columns` before they are
  yielded.
- **`==` on an `Expr` builds an expression.** Use `structurally_equals` to
  compare expressions, and never use an `Expr` in a boolean context.
- **Context capture.** Changing `DataContext.get_current()` after a dataset
  is created does not affect that dataset. Workers see only the copy shipped
  with the dataset.
- **Optimizer mutates the dataset's plan.** `get_execution_plan` replaces the
  logical plan's DAG with the optimized one, so the cache key and the
  `explain()` output reflect the optimized DAG.
- **`stats.py` is not execution stats.** Those live in `_internal/stats.py`.
  `_internal/aggregate.py` is empty; aggregation lives in `aggregate.py`
  and the shuffle operators.
- **Re-execution.** Every consumption of a non-materialized dataset re-runs
  the whole pipeline, including each `streaming_split` epoch.

## Scoping and External Libraries

### Feature scope
- **Scope is decided, not inherited.** What a dependency or underlying system
  can do is not a reason for us to support it. Every option and code path
  we expose is a commitment to test, document, and maintain, so each one needs
  a real user need behind it.
- **Scope is explicit before code.** Before implementing, state what is in
  scope and what is deliberately out. If the task doesn't define the scope,
  ask the user; don't fill the gap with assumptions.
- **Out of scope is visible.** Unsupported behavior fails clearly or is
  documented as unsupported; it never half-works through an unvetted
  passthrough. The PR description records what was left out.
- **Start narrow.** Widening scope later is backward compatible; narrowing it
  is a breaking change.

### External libraries
- **Every dependency is a liability.** It costs install size, version
  conflicts for users, security surface, and maintenance. Prefer the standard
  library and what's already installed; add a library only when the problem
  can't reasonably be solved without it.
- **Optional by default.** A library needed by one feature must not become a
  cost for every user. Import it lazily where it's used, and fail with an
  actionable install message when it's missing (`_check_import` in
  `_internal/util.py`).
- **New dependencies need human approval.** Name the library, the need, and
  the alternatives considered, and get the user's confirmation before adding
  it.
- **Depend on contracts, not internals.** Use a library's public, stable API,
  and keep its types and quirks behind our own interfaces so they don't spread
  through the codebase.
- **Respect the dependency workflow.** Requirements and lock files change only
  through Ray's dependency tooling (the `ray-dependencies` skill), never by
  hand.

## Cross-Cutting Change Checklist

Before opening a PR, answer each item that applies, and note the answers in
the PR's Testing or After section.

- **Metrics and stats:** does a new operator, queue, or resource need an
  `OpRuntimeMetrics` field, a stats summary entry, or a progress bar update?
  Are existing metrics still accurate?
- **Resource impact:** were CPU, memory (heap and object store), network,
  and disk I/O evaluated? Is anything now per-row or per-block that was
  per-dataset? Is anything new serialized or copied?
- **Backpressure and liveness:** does new work report its resource usage to
  `ResourceManager` and honor backpressure? Can it deadlock on a small
  cluster or with `max_concurrency=1`?
- **Driver load:** does anything new run on the driver or block the
  scheduling loop?
- **Fault tolerance:** what happens on task retry, actor restart, lost
  objects, or lineage reconstruction? Is the new op idempotent under retry?
- **Configuration:** are new knobs `DataContext` fields with
  backward-compatible defaults?
- **Optimizer interaction:** does a new logical op declare its pushdown
  capability mixins, and do existing rules (fusion, limit, projection,
  predicate pushdown) still preserve semantics around it?
- **Ordering and determinism:** is `preserve_order` respected? Is output
  deterministic where users rely on it?
- **Data shapes:** have you tested empty data, nulls, tensor columns,
  pandas blocks, and very large or very small blocks?
- **Observability for users:** do error messages name the operator and the
  fix? Do `issue_detection` detectors need updating?
- **Public surface:** if the change is user-visible, are docs, docstrings,
  and the API reference updated? (See the root `AGENTS.md`.)
