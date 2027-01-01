"""Runs the DuckDB queries of :meth:`ray.data.Dataset.map_sql`."""

import functools
import math
from typing import TYPE_CHECKING

import ray

if TYPE_CHECKING:
    import duckdb
    import pyarrow as pa

# The view that holds each batch.
BATCH_VIEW = "batch"


def validate_query(query: str) -> None:
    """Raise unless ``query`` is one ``SELECT`` statement.

    Parsing on the driver reports a syntax error before the dataset runs. Any
    other statement could write files or change the database that the worker
    reuses for later batches.

    Args:
        query: The query passed to ``map_sql``.

    Raises:
        duckdb.ParserException: If ``query`` isn't valid DuckDB SQL.
        ValueError: If ``query`` isn't exactly one ``SELECT`` statement.
    """
    import duckdb

    with duckdb.connect() as connection:
        statements = connection.extract_statements(query)
    if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
        raise ValueError(
            f"`map_sql` takes one SELECT statement that reads from the "
            f"`{BATCH_VIEW}` view, got: {query!r}"
        )


@functools.lru_cache(maxsize=None)
def _database(threads: int) -> "duckdb.DuckDBPyConnection":
    # Opening a database takes about 10 ms and a cursor on it a few
    # microseconds, so each worker process keeps one in-memory database per
    # thread count, and each batch gets its own cursor.
    import duckdb

    database = duckdb.connect(config={"threads": threads})
    # Timestamps with a time zone follow DuckDB's TimeZone setting, which the
    # ICU extension adds with the node's local time zone as its default. Set
    # UTC so they don't depend on which node ran the batch. Set it here, not in
    # connect()'s config: DuckDB applies that config before it loads the ICU it
    # ships with, so it would try to download ICU, which fails offline. LOAD
    # only uses a copy that's built in or already installed, and a build
    # without ICU has no TimeZone setting.
    try:
        database.execute("LOAD icu")
    except duckdb.IOException:
        return database
    database.execute("SET GLOBAL TimeZone = 'UTC'")
    return database


def map_sql(batch: "pa.Table", query: str) -> "pa.Table":
    """Run ``query`` on ``batch``, registered as the ``batch`` view."""
    import pyarrow as pa

    extension_columns = [
        field.name
        for field in batch.schema
        if isinstance(field.type, pa.BaseExtensionType)
    ]
    if extension_columns:
        raise ValueError(
            "`map_sql` doesn't support columns with Arrow extension types, such "
            f"as tensors, which DuckDB returns as plain lists: {extension_columns}. "
            "Select the columns that the query needs before calling `map_sql`."
        )

    # One DuckDB thread per CPU reserved for the task: the rule Ray uses to
    # set OMP_NUM_THREADS.
    cpus = ray.get_runtime_context().get_assigned_resources().get("CPU", 1)
    with _database(max(math.floor(cpus), 1)).cursor() as connection:
        connection.register(BATCH_VIEW, batch)
        return connection.sql(query).to_arrow_table()
