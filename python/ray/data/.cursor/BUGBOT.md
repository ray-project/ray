# Bugbot Rules

## Rule: Read schemas from table metadata
- If a change makes a reader take its read schema from table metadata (a Delta log, a catalog or a manifest) rather than from file footers, and doesn't call `raise_on_pickle_object_schema` on that schema inside `forbid_untrusted_unpickling()` where it's converted to Arrow, post:

> ⚠️ This schema doesn't come from file footers, so the unpickling guard never parses it. If it declares `ray.data.arrow_pickled_object` (also nested in a struct or list), the reader casts the files' plain bytes to that type and reading a row unpickles them. Check the schema with `raise_on_pickle_object_schema` inside `forbid_untrusted_unpickling()` where it's converted.

## Rule: Unpickling in Ray Data readers
- If Ray Data code calls a datasource's or reader's `get_read_tasks` or `estimate_inmemory_data_size` directly instead of `guarded_get_read_tasks` / `guarded_estimate_inmemory_data_size`, post:

> ⚠️ Only the `guarded_*` entry points run datasource code under the unpickling guard. Call those instead.

- If a change adds a place that runs datasource, scanner, reader, indexer or metadata-reader code that can open external bytes (a driver call, planner op, optimizer rule, actor method or task), or starts a thread that does, and that code is not under `forbid_untrusted_unpickling()` / `guard_iterator` (threads: `contextvars.copy_context().run`), post:

> ⚠️ This runs code that reads external bytes outside the unpickling guard. Wrap it in `forbid_untrusted_unpickling()` (or `guard_iterator` for a generator), and start helper threads with `contextvars.copy_context().run` so they inherit the flag.

- If a changed datasource read path calls `allow_unsafe_unpickling()` around anything other than a `ray.get` or `loads` of Ray's own objects (it must never cover objects built from a file, stream or service), decodes data in a thread it starts or hands to a library that decodes on its own threads without a `raise_on_pickle_object_columns` check on the guarded thread, wraps such bytes in `ArrowPythonObjectType` / `ArrowPythonObjectArray.from_objects`, or adds `allow_unsafe_unpickling()` without a user-facing opt-in that defaults off, post:

> ⚠️ Datasource code runs with unpickling blocked on the thread that runs it. Lifting the guard around `ray.get` is reserved for objects Ray produced, and threads the reader starts run unguarded. Wrapping external bytes in the pickled-object Arrow type defers the unpickle to consumers outside the guard. A reader that must unpickle exposes an explicit opt-in (like `read_numpy(allow_pickle=True)`), wraps only that call in `allow_unsafe_unpickling()`, and adds a reject test that plants a payload in real file bytes and proves it never runs.
