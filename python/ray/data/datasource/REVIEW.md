## Component Design Principles

### Public read APIs (`datasource.py`, `file_based_datasource.py`)
- **Owns:** the contract users implement to plug in their own sources.
- **Lives by:** stability over convenience; user subclasses written against
  an older version keep working.

### Datasinks (`datasink.py`, `file_datasink.py`, built-in sinks in `../_internal/datasource/`)
- **Owns:** every write path, through one contract shared by built-in and
  user sinks.
- **Pattern:** a lifecycle: prepare once on the driver, write in parallel
  tasks, then commit once on the driver, or clean up on failure.
  Specializations implement only what is unique to their target.
- **Lives by:**
  - Nothing counts as written until the commit succeeds.
  - Writes are safe to retry; a retried task never duplicates or corrupts
    output.
  - A sink declares its own constraints (batching, placement) instead of the
    engine guessing them.
  - Write semantics (append, overwrite, and so on) are the user's explicit
    choice, never inferred.

## Review instructions: public datasource API

Checks for changes under `python/ray/data/datasource/` (the public
`Datasource`/`Datasink` interfaces and helpers users subclass), in addition
to `python/ray/data/REVIEW.md`.

## What Important means here

This directory is a public extension surface: anything that breaks existing
user subclasses of `Datasource`, `Datasink`, `FileBasedDatasource`, or the
partitioning/metadata helpers is Important.

## Always check

- Interface changes are backward compatible for subclasses: new methods have
  default implementations, new parameters have defaults, and abstract-method
  signatures don't change without a deprecation cycle.
- Every public class/method carries the right stability annotation
  (`@PublicAPI`, `@DeveloperAPI`, `@Deprecated`) and a docstring; moved or
  removed APIs add a `doc/redirects/current.yaml` entry.
- Behavior changes here are reflected in the implementation trees that use
  them. `_internal/datasource_v2/` is the current architecture;
  `_internal/datasource/` (v1) is deprecated and in maintenance mode, so new
  capability on this surface should be driven by v2's needs, not v1's.
- Defaults stay safe: retry/recoverability defaults, `num_rows_per_write`,
  and filename providers must not change semantics for existing user code.
