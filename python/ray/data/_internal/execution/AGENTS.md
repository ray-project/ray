# Agent instructions: execution

## Component Design Principles

### Streaming executor (`_internal/execution/streaming_executor.py`, `streaming_executor_state.py`)
- **Owns:** running the physical plan: deciding what runs next, moving data
  between operators, and handing results to the consumer.
- **Pattern:** one scheduling loop makes every scheduling decision. Everything
  else (metadata fetches, reference callbacks, the consumer) runs beside it and
  talks to it through thread-safe handoffs.
- **Lives by:** the loop never waits on work, because its speed bounds the
  pipeline's throughput. Progress beats fairness: when nothing is running,
  something runs. Failures reach the consumer; the loop never swallows them.

### Physical operators (`_internal/execution/operators/`, `interfaces/`)
- **Owns:** each stage of execution.
- **Pattern:** operators are stateful objects owned by the driver that consume
  and produce references to blocks. Data moves between workers; only references
  pass through the driver.
- **Lives by:** ownership of every block reference is explicit and released
  exactly once. Operators report what they hold, so the scheduler can budget
  it.

### Resource allocation and backpressure (`resource_manager.py`, `backpressure_policy/`, `ranker.py`, `_internal/actor_autoscaler/`, `_internal/cluster_autoscaler/`)
- **Owns:** how much each operator may use, when it must wait, and how the
  cluster and actor pools scale.
- **Pattern:** budgets are carved per operator out of global limits.
  Admission policies are pluggable and combine conservatively: any one policy
  can make an operator wait. Scaling strategies are swappable.
- **Lives by:** memory stays bounded, and every operator can always make
  minimal progress, so budgets never deadlock a pipeline.

### Lineage tracker (`_internal/execution/lineage_tracker.py`)
- **Owns:** recovering lost blocks by re-running the work that produced them.
- **Pattern:** a record of which task produced which block, kept independent
  of Ray internals. Recovery goes through normal scheduling, not a side path.
- **Lives by:** experimental and opt-in. It claims recovery only for plans it
  can replay correctly; otherwise it says so up front instead of risking wrong
  results.

## Review checks

The checks a change here must pass are in `REVIEW.md`; treat them as coding
requirements.

@REVIEW.md
