# Agent instructions: logical planning / query optimization

## Component Design Principles

### Logical plan and optimizer (`_internal/logical/`)
- **Owns:** the user's intent as an operator graph, and rewriting it into an
  equivalent, cheaper plan.
- **Pattern:** plans are immutable; a rule produces a new plan instead of
  modifying the old one. Operators declare their capabilities, and rules act
  only on what is declared. Rule ordering is explicit, never incidental.
- **Lives by:** optimization never changes results.

### Expressions (`expressions.py`, `_internal/planner/plan_expression/`)
- **Owns:** column-level computations used by projections and filters.
- **Pattern:** immutable trees interpreted by separate visitors, so a new
  backend or analysis doesn't change the tree.
- **Lives by:** expressions describe a computation; optimizer rules decide
  where it runs.

## Review checks

The checks a change here must pass are in `REVIEW.md`; treat them as coding
requirements.

@REVIEW.md
