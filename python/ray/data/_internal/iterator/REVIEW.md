## Component Design Principles

- **Owns:** delivering data to consumers: batching, format conversion, and
  splitting across consumers.
- **Pattern:** consumption is pipelined in the background, so fetching,
  batching, and formatting overlap with the user's own work. Splitting runs one
  execution shared by many consumers.
- **Lives by:** a consumer never waits on work that could have been done ahead
  of time.

## Review instructions: iteration and splitting

Checks for changes under `python/ray/data/_internal/iterator/` and
`python/ray/data/_internal/block_batching/` (batch iteration, framework
conversion, `streaming_split`), in addition to `python/ray/data/REVIEW.md`.
