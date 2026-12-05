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

Paths are relative to `python/ray/data/`. Each component's architecture
(responsibility, design pattern, invariants) and the checks a change must pass
live in the `REVIEW.md` named on its line. **Before writing or changing code in
a component, read that `REVIEW.md` and treat its "Always check" items as coding
requirements, not just review criteria.** The top-level `REVIEW.md` applies to
every change.

- **API** (`dataset.py`, `read_api.py`, `grouped_data.py`, `iterator.py`): lazy, immutable `Dataset`s that build a logical plan; consumption triggers execution. → `REVIEW.md`
- **`DataContext`** (`context.py`): every config knob; copied into each dataset at creation and shipped to workers. → `REVIEW.md`
- **Logical plan and optimizer** (`_internal/logical/`): frozen operator DAG rewritten by dependency-ordered rules run to a fixpoint. → `_internal/logical/REVIEW.md`
- **Expressions** (`expressions.py`): immutable expression trees traversed by visitors; pushdown happens in logical rules. → `_internal/logical/REVIEW.md`
- **Planner** (`_internal/planner/`): logical → physical translation through a registry of plan functions per op type. → `_internal/planner/REVIEW.md`
- **Shuffle and aggregation** (`aggregate.py`, `_internal/planner/plan_all_to_all_op.py`, shuffle operators): `DataContext.shuffle_strategy` picks the implementation at planning time. → `_internal/planner/REVIEW.md`
- **Streaming executor** (`_internal/execution/`): one scheduling-loop thread that dispatches tasks and moves `RefBundle`s between operators; never blocks. → `_internal/execution/REVIEW.md`
- **Physical operators** (`_internal/execution/operators/`): stateful, driver-only stages over `RefBundle` streams (map, all-to-all, shuffle, split). → `_internal/execution/REVIEW.md`
- **Resources and backpressure** (`_internal/execution/resource_manager.py`, `backpressure_policy/`, autoscalers): per-operator budgets, pluggable backpressure policies, and autoscaling strategies. → `_internal/execution/REVIEW.md`
- **Lineage tracker** (`_internal/execution/lineage_tracker.py`): experimental, opt-in reconstruction of lost blocks by re-running the work that produced them. → `_internal/execution/REVIEW.md`
- **Datasources: DSv2** (`_internal/datasource_v2/`): the current read path; layered interfaces (`Scanner` → `FileIndexer` → `FilePartitioner` → `Reader`) with opt-in pushdown mixins. → `_internal/datasource_v2/REVIEW.md`
- **Datasources: v1** (`_internal/datasource/`): legacy readers, bound for deprecation; new read work goes to DSv2. → `_internal/datasource/REVIEW.md`
- **Datasinks** (`datasource/datasink.py`, `_internal/datasource/*_datasink.py`): the write API; start → write per task → commit or fail lifecycle. → `datasource/REVIEW.md`
- **Blocks** (`block.py`, `_internal/arrow_block.py`, `_internal/pandas_block.py`): Arrow-first `pa.Table | pd.DataFrame` blocks behind `BlockAccessor`. → `REVIEW.md`
- **Observability** (`_internal/stats.py`, `_internal/progress/`, `_internal/issue_detection/`): metrics, stats, progress, and issue detection; never fails a pipeline. → `REVIEW.md`
- **Iteration and splitting** (`_internal/iterator/`, `_internal/block_batching/`): background-thread batch pipeline and `streaming_split` coordination. → `_internal/iterator/REVIEW.md`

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
- **The optimizer returns a new plan.** It never edits operators in place; it
  builds a new, optimized DAG, and the dataset then holds that DAG. After a
  dataset runs, its plan is the optimized one, not the one its transforms
  built.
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
