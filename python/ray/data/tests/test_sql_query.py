"""Tests for ``ray.data.sql``."""

import sys

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.util import rows_same
from ray.data.context import DataContext
from ray.exceptions import UserCodeException
from ray.tests.conftest import *  # noqa

PEOPLE = pa.table(
    {
        "name": ["Alice", "Bob", "Carol", "Dan"],
        "age": [31, 25, None, 42],
        "city": ["Paris", "Oslo", "Paris", None],
    }
)


@pytest.fixture(scope="module")
def tables(ray_start_regular_shared, tmp_path_factory):
    # Like conftest's configure_shuffle_method, shuffle these few rows into a
    # few partitions instead of the default 200. Each Dataset keeps a copy of
    # the context it's created with.
    ctx = DataContext.get_current()
    parallelism = ctx.default_hash_shuffle_parallelism
    ctx.default_hash_shuffle_parallelism = 8
    # Two files, so that sorts span blocks and filters can push into the read.
    path = tmp_path_factory.mktemp("people")
    pq.write_table(PEOPLE.slice(0, 2), path / "0.parquet")
    pq.write_table(PEOPLE.slice(2), path / "1.parquet")
    yield {
        "people": ray.data.read_parquet(str(path)),
        # Columns named like the translator's hidden columns.
        "reserved": ray.data.from_items(
            [
                {"__sql_nulls_0": 2, "__sql_agg_0": "b"},
                {"__sql_nulls_0": 1, "__sql_agg_0": "a"},
            ]
        ),
    }
    ctx.default_hash_shuffle_parallelism = parallelism


@pytest.mark.parametrize(
    "query, expected",
    [
        pytest.param("SELECT * FROM people", PEOPLE.to_pandas(), id="star"),
        pytest.param(
            "SELECT name FROM people WHERE age > 30",
            {"name": ["Alice", "Dan"]},
            id="where",
        ),
        pytest.param(
            "SELECT name AS n, age + 1 AS next_age FROM people WHERE city = 'Paris'",
            {"n": ["Alice", "Carol"], "next_age": [32, None]},
            id="aliases",
        ),
        pytest.param(
            "SELECT age + 1, upper(name) FROM people WHERE name = 'Bob'",
            {"age + 1": [26], "UPPER(name)": ["BOB"]},
            id="unaliased_expressions",
        ),
        pytest.param(
            "SELECT city AS name, name AS city FROM people WHERE age = 25",
            {"name": ["Oslo"], "city": ["Bob"]},
            id="swapped_names",
        ),
        pytest.param(
            "SELECT *, age * 2 AS double_age FROM people WHERE name = 'Bob'",
            {"name": ["Bob"], "age": [25], "city": ["Oslo"], "double_age": [50]},
            id="star_and_expression",
        ),
        pytest.param(
            "SELECT p.name FROM people AS p WHERE p.age > 40",
            {"name": ["Dan"]},
            id="table_alias",
        ),
        pytest.param(
            "SELECT people.* FROM people WHERE people.age > 40",
            {"name": ["Dan"], "age": [42], "city": [None]},
            id="qualified_star",
        ),
        # SQL drops a row whose condition is null, so Dan, whose city is null,
        # matches neither condition.
        pytest.param(
            "SELECT name FROM people WHERE city NOT IN ('Paris')",
            {"name": ["Bob"]},
            id="not_in_null",
        ),
        pytest.param(
            "SELECT name FROM people WHERE NOT age < 30",
            {"name": ["Alice", "Dan"]},
            id="not_null",
        ),
        pytest.param(
            "SELECT name FROM people WHERE name LIKE 'C%' OR age BETWEEN 25 AND 30",
            {"name": ["Bob", "Carol"]},
            id="like_or_between",
        ),
    ],
)
def test_query(tables, query, expected):
    actual = ray.data.sql(query, tables).to_pandas()
    assert rows_same(actual, pd.DataFrame(expected))


def _rows(names, **columns):
    return [
        {"name": name, **{k: v[i] for k, v in columns.items()}}
        for i, name in enumerate(names)
    ]


@pytest.mark.parametrize(
    "query, expected",
    [
        # Like DuckDB, nulls sort last unless the query says otherwise.
        pytest.param(
            "SELECT name FROM people ORDER BY age",
            _rows(["Bob", "Alice", "Dan", "Carol"]),
            id="nulls_last",
        ),
        pytest.param(
            "SELECT name FROM people ORDER BY age DESC",
            _rows(["Dan", "Alice", "Bob", "Carol"]),
            id="descending_nulls_last",
        ),
        pytest.param(
            "SELECT name FROM people ORDER BY age NULLS FIRST",
            _rows(["Carol", "Bob", "Alice", "Dan"]),
            id="nulls_first",
        ),
        pytest.param(
            "SELECT name, age AS a FROM people ORDER BY a DESC NULLS FIRST",
            _rows(["Carol", "Dan", "Alice", "Bob"], a=[None, 42, 31, 25]),
            id="output_alias",
        ),
        pytest.param(
            "SELECT name FROM people ORDER BY 1 DESC",
            _rows(["Dan", "Carol", "Bob", "Alice"]),
            id="position",
        ),
        pytest.param(
            "SELECT name FROM people ORDER BY city, name",
            _rows(["Bob", "Alice", "Carol", "Dan"]),
            id="two_keys",
        ),
        pytest.param(
            "SELECT name FROM people ORDER BY length(name) DESC, name",
            _rows(["Alice", "Carol", "Bob", "Dan"]),
            id="expression",
        ),
        pytest.param(
            "SELECT * FROM people ORDER BY age LIMIT 2",
            _rows(["Bob", "Alice"], age=[25, 31], city=["Oslo", "Paris"]),
            id="star_limit",
        ),
        pytest.param(
            "SELECT name FROM people ORDER BY age DESC LIMIT 1",
            _rows(["Dan"]),
            id="top_one",
        ),
        # The hidden null flag of the sort key doesn't replace the input column
        # that has its name.
        pytest.param(
            "SELECT * FROM reserved ORDER BY __sql_nulls_0",
            [
                {"__sql_nulls_0": 1, "__sql_agg_0": "a"},
                {"__sql_nulls_0": 2, "__sql_agg_0": "b"},
            ],
            id="hidden_column_name",
        ),
    ],
)
def test_ordered_query(tables, query, expected):
    assert ray.data.sql(query, tables).take_all() == expected


@pytest.mark.parametrize("limit", [0, 2])
def test_limit(tables, limit):
    query = f"SELECT name FROM people LIMIT {limit}"
    assert ray.data.sql(query, tables).count() == limit


@pytest.mark.parametrize(
    "query, error, match",
    [
        pytest.param(
            "SELECT nope FROM people",
            ValueError,
            "Column `nope` doesn't exist",
            id="unknown_column",
        ),
        pytest.param(
            "SELECT name FROM people WHERE nope > 1",
            ValueError,
            "Column `nope` doesn't exist",
            id="unknown_column_in_where",
        ),
        pytest.param(
            "SELECT people.name FROM people AS p",
            ValueError,
            "doesn't refer to a table",
            id="aliased_table_name",
        ),
        pytest.param(
            "SELECT name, name FROM people",
            ValueError,
            "more than one column named `name`",
            id="duplicate_name",
        ),
        pytest.param(
            "SELECT name FROM people ORDER BY 2",
            ValueError,
            "ORDER BY position 2 is out of range",
            id="order_by_position",
        ),
        pytest.param(
            "SELECT * EXCLUDE (age) FROM people",
            NotImplementedError,
            "doesn't support",
            id="star_exclude",
        ),
        pytest.param(
            "SELECT name FROM people AS p(a, b, c)",
            NotImplementedError,
            "doesn't support",
            id="column_aliases",
        ),
        pytest.param(
            "SELECT name FROM people LIMIT -1",
            NotImplementedError,
            "doesn't support",
            id="negative_limit",
        ),
    ],
)
def test_invalid_query(tables, query, error, match):
    with pytest.raises(error, match=match):
        ray.data.sql(query, tables)


@pytest.mark.parametrize(
    "query",
    [
        pytest.param("SELECT id FROM t WHERE id > 0 ORDER BY id LIMIT 1", id="select"),
    ],
)
def test_query_is_lazy(ray_start_regular_shared, query):
    def fail(row):
        raise RuntimeError("the input ran")

    # The schema of `t` is unknown until it runs.
    result = ray.data.sql(query, {"t": ray.data.range(3).map(fail)})
    with pytest.raises(UserCodeException, match="the input ran"):
        result.take_all()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
