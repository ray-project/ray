# Agent instructions: public datasource API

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

## Review checks

The checks a change here must pass are in `REVIEW.md`; treat them as coding
requirements.

@REVIEW.md
