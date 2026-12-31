"""Run SQL queries over Ray Data Datasets."""

from typing import Mapping

from ray.data.dataset import Dataset
from ray.util.annotations import PublicAPI


@PublicAPI(stability="alpha")
def sql(query: str, tables: Mapping[str, Dataset]) -> Dataset:
    """Run a SQL ``SELECT`` statement over Datasets.

    ``sql`` translates the query into Dataset operations, such as
    :meth:`~ray.data.Dataset.filter`, :meth:`~ray.data.Dataset.with_columns`,
    :meth:`~ray.data.Dataset.sort` and :meth:`~ray.data.Dataset.limit`, and
    returns the resulting Dataset. Like those operations, it's lazy: the query
    runs when you consume the result.

    It parses the query as DuckDB SQL and supports a subset of it. SQL that Ray
    Data can't translate raises ``NotImplementedError``. See
    :ref:`querying-data-with-sql` for what's supported, when ``sql`` runs part of
    an input to learn its columns, and where the results differ from DuckDB's.

    This function requires `sqlglot <https://github.com/tobymao/sqlglot>`_.

    Examples:
        >>> import ray
        >>> users = ray.data.from_items(
        ...     [{"name": "Alice", "age": 31}, {"name": "Bob", "age": 25}]
        ... )
        >>> ds = ray.data.sql(
        ...     "SELECT name, age + 1 AS next_age FROM users WHERE age > 30",
        ...     {"users": users},
        ... )
        >>> ds.take_all()
        [{'name': 'Alice', 'next_age': 32}]

    Args:
        query: A single SQL query.
        tables: The Datasets the query can read, keyed by table name.

    Returns:
        A Dataset with the query's result.

    Raises:
        ImportError: If sqlglot isn't installed.
        TypeError: If a value in ``tables`` isn't a Dataset.
        ValueError: If the query can't be parsed, or names a table or column that
            doesn't exist.
        NotImplementedError: If the query uses SQL that Ray Data can't
            translate.
    """
    try:
        import sqlglot  # noqa: F401
    except ImportError:
        raise ImportError(
            "`ray.data.sql` needs sqlglot. Install it with `pip install sqlglot`."
        ) from None
    from ray.data._internal.sql.translate import translate

    return translate(query, tables)
