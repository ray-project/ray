# Agent instructions: iteration and splitting

## Component Design Principles

Covers `_internal/iterator/` and `_internal/block_batching/`.

- **Owns:** delivering data to consumers: batching, format conversion, and
  splitting across consumers.
- **Pattern:** consumption is pipelined in the background, so fetching,
  batching, and formatting overlap with the user's own work. Splitting runs one
  execution shared by many consumers.
- **Lives by:** a consumer never waits on work that could have been done ahead
  of time.
