---
myst:
  html_meta:
    description: "Run SQL SELECT queries over Ray Data Datasets with ray.data.sql, and see which SQL it supports and where its results differ from DuckDB's."
---

(querying-data-with-sql)=

# Querying data with SQL

{func}`ray.data.sql` runs a SQL `SELECT` statement over Datasets and returns the result as a Dataset. It translates the query into Dataset operations such as {meth}`~ray.data.Dataset.filter`, {meth}`~ray.data.Dataset.with_columns`, {meth}`~ray.data.Dataset.sort` and {meth}`~ray.data.Dataset.limit`, so the query runs lazily and streams like any other Ray Data pipeline. Ray Data's optimizer treats these operations the same way it treats the ones you write by hand, so it can push a filter or a column selection into the read.

:::{note}
`ray.data.sql` is experimental, and supports a subset of SQL. It needs the `sqlglot` package, which parses the query: `pip install sqlglot`.
:::

## Run a query

Pass the query and a mapping from each table name in the query to the Dataset it reads:

```{testcode}
import ray

users = ray.data.from_items(
    [
        {"name": "Alice", "age": 31, "city": "Paris"},
        {"name": "Bob", "age": 25, "city": "Oslo"},
        {"name": "Carol", "age": 47, "city": "Paris"},
    ]
)

ds = ray.data.sql(
    "SELECT name, age FROM users WHERE city = 'Paris' ORDER BY age DESC LIMIT 1",
    {"users": users},
)
print(ds.take_all())
```

```{testoutput}
[{'name': 'Carol', 'age': 47}]
```

`ray.data.sql` parses the query as DuckDB SQL. It checks table and column names when you call it, if Ray Data knows the input's schema without running it. Otherwise, a misspelled column fails when the query runs.

## Supported SQL

A query reads one table, or several joined tables, and can use the following clauses:

- `SELECT` with columns, `*`, `<table>.*`, expressions, and `AS` aliases. A computed column without an alias takes the expression's SQL text as its name, such as `UPPER(name)`.
- `SELECT DISTINCT`.
- `FROM` with a table, optionally aliased as in `FROM users AS u`, or a subquery, as in `FROM (SELECT ...) AS s`. A joined table can be a subquery too.
- `[INNER] JOIN`, `LEFT [OUTER] JOIN`, `RIGHT [OUTER] JOIN` and `FULL [OUTER] JOIN` with an `ON` condition that compares at least one column of each table for equality. An inner join's condition can have other terms too, which Ray Data applies as a filter after the join.
- `WHERE`.
- `GROUP BY` with columns, expressions, positions in the `SELECT` list, and `SELECT` aliases that aren't also column names.
- `HAVING`.
- `ORDER BY` with `ASC`, `DESC`, `NULLS FIRST` and `NULLS LAST`. A key can be an output column name, a position in the `SELECT` list, or an expression over the table's columns. After `SELECT DISTINCT`, a key must be an output column.
- `LIMIT` with an integer.
- `WITH`, whose queries the main query and later `WITH` queries can read like tables.
- `UNION` and `UNION ALL`, optionally followed by `ORDER BY` and `LIMIT` over the combined result.

Expressions can use the following operators and functions:

| Kind | Supported |
|---|---|
| Arithmetic | `+`, `-`, `*`, `/`, `//`, `%`, `^`, unary `-` |
| Comparison | `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN` with a list of literals, `IS [NOT] NULL` |
| Logic | `AND`, `OR`, `NOT` |
| Strings | `\|\|`, `LIKE`, `ILIKE`, `UPPER`, `LOWER`, `LENGTH`, `TRIM`, `LTRIM`, `RTRIM`, `SUBSTRING`, `REPLACE` |
| Math | `ABS`, `CEIL`, `FLOOR`, `POWER`, `LN`, `EXP` |
| Dates and times | `YEAR`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, `SECOND`, `EXTRACT` of those parts |
| Aggregates | `COUNT(*)`, `COUNT`, `COUNT(DISTINCT ...)`, `SUM`, `AVG`, `MIN`, `MAX`, `STDDEV`, `STDDEV_SAMP`, `STDDEV_POP` |
| Types | `CAST` to `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE`, `BOOLEAN`, `VARCHAR`, `DATE` or `TIMESTAMP`, and `DATE '...'` or `TIMESTAMP '...'` literals |

Like SQL's aggregate functions, the aggregates skip nulls, and `GROUP BY` puts the rows whose key is null in one group. For example, count the people in each city:

```{testcode}
ds = ray.data.sql(
    "SELECT city, COUNT(*) AS n, AVG(age) AS mean_age FROM users GROUP BY city ORDER BY n DESC",
    {"users": users},
)
print(ds.take_all())
```

```{testoutput}
[{'city': 'Paris', 'n': 2, 'mean_age': 39.0}, {'city': 'Oslo', 'n': 1, 'mean_age': 25.0}]
```

To join tables, pass each one in `tables`:

```{testcode}
cities = ray.data.from_items(
    [{"city": "Paris", "country": "France"}, {"city": "Oslo", "country": "Norway"}]
)
ds = ray.data.sql(
    "SELECT u.name, c.country FROM users AS u JOIN cities AS c ON u.city = c.city ORDER BY u.name",
    {"users": users, "cities": cities},
)
print(ds.take_all())
```

```{testoutput}
[{'name': 'Alice', 'country': 'France'}, {'name': 'Bob', 'country': 'Norway'}, {'name': 'Carol', 'country': 'France'}]
```

Anything else, such as `CROSS JOIN`, comma joins, `USING`, `NATURAL` and `SEMI` joins, an outer join whose condition has terms other than column equalities, subqueries outside `FROM` and `JOIN`, `WITH RECURSIVE`, `INTERSECT`, `EXCEPT`, `OFFSET`, `ROLLUP`, `DISTINCT ON`, `SUM(DISTINCT ...)`, window functions, `CASE`, `COALESCE`, and a function applied only to constants, such as `UPPER('x')`, raises `NotImplementedError` that names the unsupported part of the query.

## Differences from DuckDB

`ray.data.sql` follows DuckDB's semantics where Ray Data's operations allow it, including SQL's handling of nulls: a comparison with a null is null, `WHERE` drops rows where the condition is null, and `NOT IN` is null for a null input. Results differ from DuckDB's in these cases:

- Table and column names are case-sensitive, quoted or not.
- An aggregate query without `GROUP BY` returns no rows when its input is empty. SQL returns one row, with a `COUNT` of 0 and null for the other aggregates.
- `//` and `%` round toward negative infinity, as in Python. DuckDB rounds toward zero, so `-7 // 2` is `-4` here and `-3` in DuckDB.
- Dividing an integer by zero raises an error instead of returning null.
- `CAST` of a float with a fractional part to an integer type raises an error instead of rounding.
- A number with a decimal point, such as `1.5`, is a 64-bit float rather than a `DECIMAL`.
- `WHERE`, `HAVING` and expressions in `ORDER BY` can't refer to an alias from the `SELECT` list. A bare alias as an `ORDER BY` key works, and so does a `GROUP BY` key if Ray Data knows the table's columns.
- A join needs its tables' column names when you call `ray.data.sql`, to keep columns with the same name apart. If Ray Data doesn't know them, it runs part of the input to find them.
- `SELECT *` over a join raises an error if two tables share a column name. DuckDB returns both columns.
- `UNION` matches columns by position and takes its column names from the first query, as SQL does, but it doesn't convert types: both queries must return the same types. It needs both queries' column names when you call `ray.data.sql`, and runs part of the input to find them if Ray Data doesn't know them.
- A `WITH` query runs once for each place that reads it.
- To place `*` next to other columns, as in `SELECT *, age + 1 AS next_age`, `ray.data.sql` needs the input's column names when you call it. If Ray Data doesn't know them, it runs part of the input to find them.
