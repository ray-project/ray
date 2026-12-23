# Bugbot Rules

## Rule: Unpickling in Ray Data readers
- If Ray Data code calls a datasource's or reader's `get_read_tasks` or `estimate_inmemory_data_size` directly instead of `guarded_get_read_tasks` / `guarded_estimate_inmemory_data_size`, post:

> ⚠️ Only the `guarded_*` entry points run datasource code under the unpickling guard. Call those instead.

- If a change adds a place that runs datasource, scanner, reader, indexer or metadata-reader code that can open external bytes (a driver call, planner op, optimizer rule, actor method or task), or submits such work to a thread pool or thread (Parquet footers, file schemas and metadata count), and that code is not under `forbid_untrusted_unpickling()` / `guard_iterator` (pool work: `with_caller_unpickling_guard(fn)`; a `threading.Thread`: `contextvars.copy_context().run`), post:

> ⚠️ This runs code that reads external bytes outside the unpickling guard. Wrap it in `forbid_untrusted_unpickling()` (or `guard_iterator` for a generator). The flag doesn't reach other threads: wrap work submitted to a thread pool in `with_caller_unpickling_guard(fn)`, and start a `threading.Thread` with `contextvars.copy_context().run`. Parsing a footer or schema rebuilds its column types, so a footer alone can bring a pickled-object column into the read's schema.

- If a changed datasource read path calls `allow_unsafe_unpickling()` around anything other than a `ray.get` or `loads` of Ray's own objects (it must never cover objects built from a file, stream or service), decodes data in a thread it starts or hands to a library that decodes on its own threads without a `raise_on_pickle_object_columns` check on the guarded thread, wraps such bytes in `ArrowPythonObjectType` / `ArrowPythonObjectArray.from_objects`, or adds `allow_unsafe_unpickling()` without a user-facing opt-in that defaults off, post:

> ⚠️ Datasource code runs with unpickling blocked on the thread that runs it. Lifting the guard around `ray.get` is reserved for objects Ray produced, and threads the reader starts run unguarded. Wrapping external bytes in the pickled-object Arrow type defers the unpickle to consumers outside the guard. A reader that must unpickle exposes an explicit opt-in (like `read_numpy(allow_pickle=True)`), wraps only that call in `allow_unsafe_unpickling()`, and adds a reject test that plants a payload in real file bytes and proves it never runs.

## Rule: Casting partition values parsed from paths
- If a change casts a value parsed from a file path (a partition value) to a type taken from a schema, with `.cast()`, `pa.scalar(..., type=...)` or similar, other than through `_broadcast_partition_value` or after `_check_partition_value_target_type`, post:

> ⚠️ A file's schema can give a partition key's column any type, including an extension type such as `ray.data.arrow_pickled_object`. Casting a directory name to it makes path bytes data that unpickles on access. Cast through `_broadcast_partition_value`, or call `_check_partition_value_target_type` first, so extension types are refused.
