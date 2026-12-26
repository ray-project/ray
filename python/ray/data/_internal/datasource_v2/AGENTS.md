# Agent instructions: datasources (v2)

## Component Design Principles

- **Owns:** turning external data into blocks: deciding what to read,
  dividing it into tasks, and decoding it.
- **Pattern:** reading is split into stages, each behind its own contract:
  planning what to read, dividing it into tasks, and reading inside tasks.
  Formats compose shared building blocks and implement only what is specific
  to them. Optimizations such as pushdowns are capabilities a format opts
  into, not behavior every format must provide. Dependencies point one way:
  shared contracts know nothing about any format.
- **Lives by:**
  - A new format plugs in without changing the shared contracts; anything a
    second format would also need belongs in shared code.
  - A capability a source claims is a capability it enforces; never advertise
    an optimization the read doesn't guarantee.
  - The driver plans and tasks do the work. Anything shipped to a task is
    serializable and carries no live resources; connections and handles are
    acquired where they are used.

## Review checks

The checks a change here must pass are in `REVIEW.md`; treat them as coding
requirements.

@REVIEW.md
