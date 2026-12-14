# Agent instructions: datasources (v1 internal — DEPRECATED)

## Component Design Principles

- **Owns:** legacy read implementations, kept working until their DSv2
  replacement lands. It also hosts the built-in datasink implementations,
  which are not deprecated (see `python/ray/data/datasource/AGENTS.md`).
- **Lives by:** the design is frozen. No new patterns or capabilities are
  added here; changes are fixes.

## Review checks

The checks a change here must pass are in `REVIEW.md`; treat them as coding
requirements.

@REVIEW.md
