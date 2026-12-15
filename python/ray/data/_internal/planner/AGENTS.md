# Agent instructions: physical planning

## Component Design Principles

### Planner (`_internal/planner/`)
- **Owns:** translating logical intent into physical execution.
- **Pattern:** each logical operator maps to its physical form through one
  registered translation. Translation is mechanical; optimization happens
  before and after it.
- **Lives by:** translation loses nothing the user specified, and a plan that
  can't be translated fails at planning time, not at runtime.

### Shuffle and aggregation (`aggregate.py`, `_internal/planner/plan_all_to_all_op.py`, `_internal/execution/operators/{shuffle_operators/,hash_shuffle.py,join.py}`, `_internal/gpu_shuffle/`)
- **Owns:** operations that need data from many blocks at once: sort,
  group, join, repartition.
- **Pattern:** the algorithm is a strategy chosen at planning time, and
  operations target a common contract so strategies can be swapped. User
  aggregations decompose into partial, combine, and finalize steps.
- **Lives by:** strategies may differ in what they support, and they say so
  explicitly instead of silently falling back.

## Review checks

The checks a change here must pass are in `REVIEW.md`; treat them as coding
requirements.

@REVIEW.md
