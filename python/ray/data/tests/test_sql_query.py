"""Tests for ``ray.data.sql``."""

import statistics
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
CITIES = pa.table(
    {"city": ["Paris", "Oslo", "Rome"], "country": ["France", "Norway", "Italy"]}
)
COUNTRIES = pa.table({"country": ["France", "Norway"], "currency": ["EUR", "NOK"]})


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
        "cities": ray.data.from_arrow(CITIES),
        "countries": ray.data.from_arrow(COUNTRIES),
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
        # Like SQL, a GROUP BY puts the nulls of a key in one group.
        pytest.param(
            "SELECT city, COUNT(*) AS n FROM people GROUP BY city",
            {"city": ["Oslo", "Paris", None], "n": [1, 2, 1]},
            id="group_by",
        ),
        pytest.param(
            "SELECT COUNT(*) AS n, COUNT(age) AS ages, SUM(age) AS total, "
            "AVG(age) AS mean, MIN(age) AS lo, MAX(age) AS hi FROM people",
            {
                "n": [4],
                "ages": [3],
                "total": [98],
                "mean": [98 / 3],
                "lo": [25],
                "hi": [42],
            },
            id="aggregates_skip_nulls",
        ),
        pytest.param(
            "SELECT STDDEV(age) AS sample, STDDEV_POP(age) AS population FROM people",
            {
                "sample": [statistics.stdev([31, 25, 42])],
                "population": [statistics.pstdev([31, 25, 42])],
            },
            id="stddev",
        ),
        pytest.param(
            "SELECT COUNT(DISTINCT city) AS cities FROM people",
            {"cities": [2]},
            id="count_distinct",
        ),
        pytest.param(
            "SELECT city, SUM(age) AS total FROM people WHERE name = 'Carol' "
            "GROUP BY city",
            {"city": ["Paris"], "total": [None]},
            id="sum_of_nulls",
        ),
        pytest.param(
            "SELECT SUM(age * 2) AS doubled FROM people",
            {"doubled": [196]},
            id="aggregate_expression",
        ),
        pytest.param(
            "SELECT city, MAX(age) - MIN(age) AS spread FROM people GROUP BY city",
            {"city": ["Oslo", "Paris", None], "spread": [0, 0, 0]},
            id="expression_of_aggregates",
        ),
        pytest.param(
            "SELECT upper(city) AS c, COUNT(*) AS n FROM people GROUP BY upper(city)",
            {"c": ["OSLO", "PARIS", None], "n": [1, 2, 1]},
            id="group_by_expression",
        ),
        pytest.param(
            "SELECT city AS c, COUNT(*) AS n FROM people GROUP BY c",
            {"c": ["Oslo", "Paris", None], "n": [1, 2, 1]},
            id="group_by_alias",
        ),
        pytest.param(
            "SELECT p.city, COUNT(*) AS n FROM people AS p GROUP BY 1",
            {"city": ["Oslo", "Paris", None], "n": [1, 2, 1]},
            id="group_by_position",
        ),
        pytest.param(
            "SELECT city FROM people GROUP BY city",
            {"city": ["Oslo", "Paris", None]},
            id="group_by_without_aggregates",
        ),
        pytest.param(
            "SELECT city, COUNT(*) AS n FROM people GROUP BY city HAVING COUNT(*) > 1",
            {"city": ["Paris"], "n": [2]},
            id="having",
        ),
        pytest.param(
            "SELECT DISTINCT city FROM people",
            {"city": ["Oslo", "Paris", None]},
            id="distinct",
        ),
        pytest.param(
            "SELECT DISTINCT * FROM people",
            PEOPLE.to_pandas(),
            id="distinct_star",
        ),
        pytest.param(
            "SELECT p.name, c.country FROM people AS p JOIN cities AS c "
            "ON p.city = c.city",
            {
                "name": ["Alice", "Bob", "Carol"],
                "country": ["France", "Norway", "France"],
            },
            id="inner",
        ),
        # Dan's city is null, and a null key matches nothing.
        pytest.param(
            "SELECT p.name, c.country FROM people p LEFT JOIN cities c ON p.city = c.city",
            {
                "name": ["Alice", "Bob", "Carol", "Dan"],
                "country": ["France", "Norway", "France", None],
            },
            id="left",
        ),
        pytest.param(
            "SELECT p.name, c.country FROM people p RIGHT JOIN cities c "
            "ON p.city = c.city",
            {
                "name": ["Alice", "Bob", "Carol", None],
                "country": ["France", "Norway", "France", "Italy"],
            },
            id="right",
        ),
        # Each table keeps its own key column, null where it has no match.
        pytest.param(
            "SELECT p.city AS person_city, c.city AS city FROM people p "
            "FULL OUTER JOIN cities c ON p.city = c.city",
            {
                "person_city": ["Paris", "Paris", "Oslo", None, None],
                "city": ["Paris", "Paris", "Oslo", None, "Rome"],
            },
            id="full",
        ),
        pytest.param(
            "SELECT name, country FROM people JOIN cities "
            "ON people.city = cities.city WHERE country = 'Norway'",
            {"name": ["Bob"], "country": ["Norway"]},
            id="unqualified_columns",
        ),
        pytest.param(
            "SELECT p.*, c.country FROM people p JOIN cities c ON p.city = c.city "
            "WHERE p.name = 'Bob'",
            {"name": ["Bob"], "age": [25], "city": ["Oslo"], "country": ["Norway"]},
            id="table_star",
        ),
        pytest.param(
            "SELECT a.name AS first, b.name AS second FROM people a JOIN people b "
            "ON a.city = b.city WHERE a.name < b.name",
            {"first": ["Alice"], "second": ["Carol"]},
            id="self_join",
        ),
        pytest.param(
            "SELECT a.name FROM people a JOIN people b "
            "ON a.name = b.name AND a.city = b.city",
            {"name": ["Alice", "Bob", "Carol"]},
            id="join_two_keys",
        ),
        pytest.param(
            "SELECT p.name FROM people p JOIN cities c ON p.city = c.city AND p.age > 30",
            {"name": ["Alice"]},
            id="inner_join_other_condition",
        ),
        pytest.param(
            "SELECT p.name, k.currency FROM people p JOIN cities c ON p.city = c.city "
            "JOIN countries k ON c.country = k.country",
            {"name": ["Alice", "Bob", "Carol"], "currency": ["EUR", "NOK", "EUR"]},
            id="three_tables",
        ),
        pytest.param(
            "SELECT c.country, COUNT(*) AS n FROM people p JOIN cities c "
            "ON p.city = c.city GROUP BY c.country",
            {"country": ["France", "Norway"], "n": [2, 1]},
            id="join_group_by",
        ),
        pytest.param(
            "SELECT name FROM people WHERE age > 30 "
            "UNION ALL SELECT name FROM people WHERE city = 'Paris'",
            {"name": ["Alice", "Dan", "Alice", "Carol"]},
            id="union_all",
        ),
        pytest.param(
            "SELECT name FROM people WHERE age > 30 "
            "UNION SELECT name FROM people WHERE city = 'Paris'",
            {"name": ["Alice", "Dan", "Carol"]},
            id="union",
        ),
        # Like SQL, UNION matches columns by position and takes the first
        # query's names.
        pytest.param(
            "SELECT name AS x, city AS y FROM people WHERE name = 'Bob' "
            "UNION ALL SELECT city, name FROM people WHERE name = 'Alice'",
            {"x": ["Bob", "Paris"], "y": ["Oslo", "Alice"]},
            id="union_by_position",
        ),
        pytest.param(
            "WITH adults AS (SELECT * FROM people WHERE age >= 30) "
            "SELECT name FROM adults",
            {"name": ["Alice", "Dan"]},
            id="with",
        ),
        pytest.param(
            "WITH a AS (SELECT name, age FROM people), "
            "b AS (SELECT name FROM a WHERE age > 30) SELECT name FROM b",
            {"name": ["Alice", "Dan"]},
            id="with_using_earlier_query",
        ),
        # Inside its own definition, `people` is still the table.
        pytest.param(
            "WITH people AS (SELECT name FROM people WHERE age > 40) "
            "SELECT name FROM people",
            {"name": ["Dan"]},
            id="with_shadowing_table",
        ),
        pytest.param(
            "SELECT n FROM (SELECT name AS n, age FROM people WHERE age > 30) AS s "
            "WHERE s.age < 40",
            {"n": ["Alice"]},
            id="subquery",
        ),
        pytest.param(
            "SELECT MAX(n) AS most FROM "
            "(SELECT city, COUNT(*) AS n FROM people GROUP BY city) AS counts",
            {"most": [2]},
            id="aggregate_of_subquery",
        ),
        pytest.param(
            "SELECT p.name, s.n FROM people p JOIN "
            "(SELECT city, COUNT(*) AS n FROM people GROUP BY city) AS s "
            "ON p.city = s.city",
            {"name": ["Alice", "Bob", "Carol"], "n": [2, 1, 2]},
            id="join_subquery",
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
        pytest.param(
            "SELECT city, COUNT(*) AS n FROM people GROUP BY city ORDER BY n DESC, city",
            [
                {"city": "Paris", "n": 2},
                {"city": "Oslo", "n": 1},
                {"city": None, "n": 1},
            ],
            id="order_by_aggregate_alias",
        ),
        pytest.param(
            "SELECT city FROM people GROUP BY city ORDER BY COUNT(*) DESC LIMIT 1",
            [{"city": "Paris"}],
            id="order_by_aggregate",
        ),
        pytest.param(
            "SELECT DISTINCT city FROM people ORDER BY city DESC",
            [{"city": "Paris"}, {"city": "Oslo"}, {"city": None}],
            id="distinct",
        ),
        # SQL returns one row here, with a count of 0. Ray Data's aggregations
        # return no rows for empty input.
        pytest.param(
            "SELECT COUNT(*) AS n FROM people WHERE age > 100",
            [],
            id="aggregate_of_empty_input",
        ),
        # An aggregate's hidden name doesn't collide with a group key that has
        # it.
        pytest.param(
            "SELECT __sql_agg_0, COUNT(*) AS n FROM reserved GROUP BY __sql_agg_0 "
            "ORDER BY 1",
            [{"__sql_agg_0": "a", "n": 1}, {"__sql_agg_0": "b", "n": 1}],
            id="hidden_aggregate_name",
        ),
        pytest.param(
            "SELECT p.name, c.country FROM people p LEFT JOIN cities c "
            "ON p.city = c.city ORDER BY c.country NULLS FIRST, p.name",
            [
                {"name": "Dan", "country": None},
                {"name": "Alice", "country": "France"},
                {"name": "Carol", "country": "France"},
                {"name": "Bob", "country": "Norway"},
            ],
            id="join",
        ),
        pytest.param(
            "SELECT name FROM people UNION ALL SELECT city FROM cities "
            "ORDER BY 1 LIMIT 3",
            [{"name": "Alice"}, {"name": "Bob"}, {"name": "Carol"}],
            id="union",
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
        pytest.param(
            "SELECT name, COUNT(*) FROM people GROUP BY city",
            ValueError,
            "`name` must be in GROUP BY",
            id="ungrouped_column",
        ),
        pytest.param(
            "SELECT * FROM people GROUP BY city",
            ValueError,
            "can't be used with GROUP BY",
            id="star_with_group_by",
        ),
        pytest.param(
            "SELECT city FROM people GROUP BY 2",
            ValueError,
            "GROUP BY position 2 is out of range",
            id="group_by_position",
        ),
        pytest.param(
            "SELECT DISTINCT city FROM people ORDER BY age",
            NotImplementedError,
            "SELECT DISTINCT",
            id="distinct_order_by_other_column",
        ),
        pytest.param(
            "SELECT MEDIAN(age) FROM people",
            NotImplementedError,
            "doesn't support",
            id="median",
        ),
        pytest.param(
            "SELECT SUM(DISTINCT age) FROM people",
            NotImplementedError,
            "doesn't support",
            id="sum_distinct",
        ),
        pytest.param(
            "SELECT SUM(COUNT(age)) FROM people",
            NotImplementedError,
            "doesn't support",
            id="nested_aggregate",
        ),
        pytest.param(
            "SELECT COUNT(*) FILTER (WHERE age > 30) FROM people",
            NotImplementedError,
            "doesn't support",
            id="aggregate_filter",
        ),
        pytest.param(
            "SELECT city, COUNT(*) FROM people GROUP BY ROLLUP (city)",
            NotImplementedError,
            "doesn't support",
            id="rollup",
        ),
        pytest.param(
            "SELECT DISTINCT ON (city) name FROM people",
            NotImplementedError,
            "doesn't support",
            id="distinct_on",
        ),
        pytest.param(
            "SELECT city FROM people p JOIN cities c ON p.city = c.city",
            ValueError,
            "Column `city` is in more than one table",
            id="ambiguous_column",
        ),
        pytest.param(
            "SELECT * FROM people p JOIN cities c ON p.city = c.city",
            ValueError,
            "more than one column named `city`",
            id="star_with_shared_column",
        ),
        pytest.param(
            "SELECT p.name FROM people p JOIN people p ON p.city = p.city",
            ValueError,
            "more than one table named `p`",
            id="same_alias",
        ),
        pytest.param(
            "SELECT p.name FROM people p CROSS JOIN cities c",
            NotImplementedError,
            "doesn't support",
            id="cross_join",
        ),
        pytest.param(
            "SELECT p.name FROM people p, cities c",
            NotImplementedError,
            "doesn't support",
            id="comma_join",
        ),
        pytest.param(
            "SELECT p.name FROM people p JOIN cities c USING (city)",
            NotImplementedError,
            "doesn't support",
            id="using",
        ),
        pytest.param(
            "SELECT p.name FROM people p JOIN cities c ON p.age > 1",
            NotImplementedError,
            "compares a column of each table",
            id="no_equality",
        ),
        pytest.param(
            "SELECT p.name FROM people p LEFT JOIN cities c "
            "ON p.city = c.city AND c.country = 'France'",
            NotImplementedError,
            "outer joins",
            id="outer_join_other_condition",
        ),
        pytest.param(
            "SELECT name FROM people UNION SELECT name, age FROM people",
            ValueError,
            "different numbers of columns",
            id="union_column_count",
        ),
        pytest.param(
            "SELECT name FROM people INTERSECT SELECT name FROM people",
            NotImplementedError,
            "only SELECT and UNION",
            id="intersect",
        ),
        pytest.param(
            "SELECT name FROM people UNION BY NAME SELECT name FROM people",
            NotImplementedError,
            "doesn't support",
            id="union_by_name",
        ),
        pytest.param(
            "WITH RECURSIVE r AS (SELECT name FROM people) SELECT name FROM r",
            NotImplementedError,
            "doesn't support",
            id="recursive",
        ),
        pytest.param(
            "WITH c(x) AS (SELECT name FROM people) SELECT x FROM c",
            NotImplementedError,
            "doesn't support",
            id="with_column_names",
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
        pytest.param("SELECT id, COUNT(*) AS n FROM t GROUP BY id", id="group_by"),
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
