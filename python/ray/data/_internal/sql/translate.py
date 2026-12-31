"""Translate a SQL query into Ray Data Dataset operations."""

import functools
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Set, Tuple, Type

import sqlglot
from sqlglot import exp

from ray.data._internal.sql.expressions import (
    DIALECT,
    Resolver,
    check_args,
    literal_value,
    to_expr,
    unsupported,
)
from ray.data.aggregate import (
    AggregateFn,
    Count,
    CountDistinct,
    Max,
    Mean,
    Min,
    Std,
    Sum,
)
from ray.data.dataset import Dataset
from ray.data.expressions import ColumnExpr, Expr, col

# Clause names for error messages, where they aren't the argument's name in
# capitals.
_CLAUSES = {"windows": "WINDOW"}

# Ray Data's join type for each `(side, kind)` of a SQL join.
_JOIN_TYPES = {
    ("", ""): "inner",
    ("", "INNER"): "inner",
    ("LEFT", ""): "left_outer",
    ("LEFT", "OUTER"): "left_outer",
    ("RIGHT", ""): "right_outer",
    ("RIGHT", "OUTER"): "right_outer",
    ("FULL", ""): "full_outer",
    ("FULL", "OUTER"): "full_outer",
}

# SQL aggregate functions. Like SQL's, Ray Data's aggregations skip nulls.
_AGGREGATES: Dict[Type[exp.Expr], Callable[..., AggregateFn]] = {
    exp.Sum: Sum,
    exp.Avg: Mean,
    exp.Min: Min,
    exp.Max: Max,
    exp.Stddev: Std,
    exp.StddevSamp: Std,
    exp.StddevPop: functools.partial(Std, ddof=0),
}

# What a query can read under a table name: a Dataset, and its column names if
# the translator knows them. A join or UNION needs the columns of what it reads,
# and knowing a query's output columns spares running the query to find them.
_Source = Tuple[Dataset, Optional[List[str]]]


def translate(query: str, tables: Mapping[str, Dataset]) -> Dataset:
    """Translate a SQL query into operations on ``tables``; see ``ray.data.sql``."""
    try:
        statements = [s for s in sqlglot.parse(query, read=DIALECT) if s is not None]
    except sqlglot.errors.SqlglotError as e:
        raise ValueError(f"Couldn't parse the SQL query: {e}") from e
    if len(statements) != 1:
        raise ValueError(f"Expected one SQL statement, got {len(statements)}.")
    sources = {name: (ds, None) for name, ds in tables.items()}
    return _query(statements[0], sources)[0]


def _query(node: exp.Expr, sources: Mapping[str, _Source]) -> _Source:
    """Translate a SELECT or UNION query, with its WITH clause."""
    with_ = node.args.get("with_")
    if with_ is not None:
        sources = _with(with_, sources)
    if isinstance(node, exp.Subquery):
        check_args(node, ("this",))
        return _query(node.this, sources)
    if isinstance(node, exp.Select):
        return _select(node, sources)
    if isinstance(node, exp.Union):
        return _union(node, sources)
    raise NotImplementedError(
        "Ray Data SQL supports only SELECT and UNION queries, not "
        f"`{node.sql(dialect=DIALECT)}`."
    )


def _with(with_: exp.With, sources: Mapping[str, _Source]) -> Dict[str, _Source]:
    """Return ``sources`` with the WITH clause's queries added."""
    # `WITH RECURSIVE`.
    check_args(with_, ("expressions",))
    sources = dict(sources)
    for cte in with_.expressions:
        # `MATERIALIZED`, and column names as in `WITH c(a, b) AS (...)`.
        check_args(cte, ("this", "alias"))
        check_args(cte.args["alias"], ("this",))
        # A query can use the tables and the queries before it.
        sources[cte.alias] = _query(cte.this, sources)
    return sources


def _union(union: exp.Union, sources: Mapping[str, _Source]) -> _Source:
    """Apply UNION or UNION ALL, and the ORDER BY and LIMIT that follow it."""
    check_args(union, ("this", "expression", "distinct", "with_", "order", "limit"))
    left, columns = _query(union.this, sources)
    right, right_columns = _query(union.expression, sources)
    # Like SQL, UNION matches columns by position and takes the left query's
    # names.
    columns = _columns(left, columns, "the first query of the UNION")
    right_columns = _columns(right, right_columns, "the second query of the UNION")
    if len(columns) != len(right_columns):
        raise ValueError(
            f"The queries in a UNION return different numbers of columns: "
            f"{columns} and {right_columns}."
        )
    if right_columns != columns:
        right = right.rename_columns(dict(zip(right_columns, columns)))
    ds = left.union(right)
    if union.args.get("distinct"):
        ds = _distinct(ds, columns)
    # Apply ORDER BY and LIMIT as `SELECT <columns> FROM (<union>) ...`.
    scope = _Scope([_Table("", columns, "")])
    select = exp.Select(
        expressions=[exp.column(c, quoted=True) for c in columns],
        order=union.args.get("order"),
        limit=union.args.get("limit"),
    )
    return _project(ds, select, scope, scope.resolve)


@dataclass
class _Table:
    """A table in the FROM clause."""

    # The table's alias, or its name.
    name: str
    # The table's column names, if known.
    columns: Optional[List[str]]
    # The prefix of the table's columns in the Dataset.
    prefix: str


class _Scope:
    """The tables of a query's FROM clause, for resolving column references.

    A single table's columns keep their names. A join renames each table's
    columns to ``__sql_<i>_<name>``, so that columns with the same name in two
    tables, and the two sides of a self-join, stay apart.
    """

    def __init__(self, tables: Optional[List[_Table]] = None):
        self.tables: List[_Table] = tables or []

    @property
    def columns(self) -> Optional[List[str]]:
        """The names of the columns in the Dataset, if known."""
        if any(table.columns is None for table in self.tables):
            return None
        return [t.prefix + c for t in self.tables for c in t.columns or []]

    def lacks_column(self, name: str) -> bool:
        """Whether no table has a column ``name``, as far as is known."""
        return all(t.columns is not None and name not in t.columns for t in self.tables)

    def add(
        self, ds: Dataset, name: str, columns: Optional[List[str]], renamed: bool
    ) -> Dataset:
        """Add a table, and return its Dataset with its columns renamed."""
        if any(table.name == name for table in self.tables):
            raise ValueError(
                f"The FROM clause has more than one table named `{name}`. Give "
                "each a different alias."
            )
        if not renamed:
            if columns is None:
                schema = ds.schema(fetch_if_missing=False)
                columns = None if schema is None else list(schema.names)
            self.tables.append(_Table(name, columns, ""))
            return ds
        columns = _columns(ds, columns, f"`{name}`")
        prefix = f"__sql_{len(self.tables)}_"
        self.tables.append(_Table(name, columns, prefix))
        return ds.rename_columns({c: prefix + c for c in columns})

    def _table(self, node: exp.Column) -> _Table:
        for table in self.tables:
            if table.name == node.table:
                return table
        raise ValueError(
            f"`{node.sql(dialect=DIALECT)}` doesn't refer to a table in the FROM "
            f"clause, which has {[t.name for t in self.tables]}."
        )

    def resolve(self, node: exp.Expr) -> Optional[Expr]:
        if not isinstance(node, exp.Column):
            return None
        check_args(node, ("this", "table"))
        if node.table:
            tables = [self._table(node)]
        else:
            tables = [
                t for t in self.tables if t.columns is None or node.name in t.columns
            ]
            if len(tables) > 1:
                raise ValueError(
                    f"Column `{node.name}` is in more than one table. Qualify it "
                    "with the table's name or alias."
                )
        if not tables or (
            tables[0].columns is not None and node.name not in tables[0].columns
        ):
            raise ValueError(
                f"Column `{node.name}` doesn't exist. The columns are "
                f"{ {t.name: t.columns for t in (tables or self.tables)} }."
            )
        return col(tables[0].prefix + node.name)

    def star(self, node: exp.Expr) -> Optional[List[_Table]]:
        """Return the tables that ``*`` or ``<table>.*`` expands, or None."""
        if isinstance(node, exp.Column) and isinstance(node.this, exp.Star):
            check_args(node, ("this", "table"))
            tables, node = [self._table(node)], node.this
        elif isinstance(node, exp.Star):
            tables = self.tables
        else:
            return None
        # `* EXCLUDE (...)`, `* REPLACE (...)` and the like.
        check_args(node, ())
        return tables


def _select(select: exp.Select, sources: Mapping[str, _Source]) -> _Source:
    for key, value in select.args.items():
        if value and key not in (
            "expressions",
            "distinct",
            "from_",
            "joins",
            "where",
            "with_",
            "group",
            "having",
            "order",
            "limit",
        ):
            raise NotImplementedError(
                f"Ray Data SQL doesn't support {_CLAUSES.get(key, key.upper())}."
            )
    from_ = select.args.get("from_")
    if from_ is None:
        raise NotImplementedError("Ray Data SQL doesn't support SELECT without FROM.")
    ds, scope = _from(from_.this, select.args.get("joins") or [], sources)
    where = select.args.get("where")
    if where is not None:
        ds = ds.filter(expr=to_expr(where.this, scope.resolve))
    resolve: Resolver = scope.resolve
    having = select.args.get("having")
    if select.args.get("group") or having or _aggregate_calls(select):
        if any(scope.star(item) is not None for item in select.expressions):
            raise ValueError(
                "SELECT * can't be used with GROUP BY or aggregate functions."
            )
        ds, resolve = _aggregate(ds, select, scope)
    if having is not None:
        ds = ds.filter(expr=to_expr(having.this, resolve))
    return _project(ds, select, scope, resolve)


def _table(
    node: exp.Expr, sources: Mapping[str, _Source]
) -> Tuple[Dataset, str, Optional[List[str]]]:
    """Return a FROM clause table's Dataset, alias or name, and known columns."""
    if not isinstance(node, (exp.Table, exp.Subquery)):
        raise unsupported(node)
    check_args(node, ("this", "alias"))
    alias = node.args.get("alias")
    if alias is not None:
        check_args(alias, ("this",))
    if isinstance(node, exp.Subquery):
        ds, columns = _query(node.this, sources)
        return ds, node.alias_or_name, columns
    if node.name not in sources:
        raise ValueError(
            f"Table `{node.name}` isn't in `tables`, which has {sorted(sources)}."
        )
    ds, columns = sources[node.name]
    if not isinstance(ds, Dataset):
        raise TypeError(
            f"`tables[{node.name!r}]` must be a Dataset, got {type(ds).__name__}."
        )
    return ds, node.alias_or_name, columns


def _from(
    node: exp.Expr, joins: List[exp.Join], sources: Mapping[str, _Source]
) -> Tuple[Dataset, _Scope]:
    """Apply the FROM clause and its joins."""
    scope = _Scope()
    ds, name, columns = _table(node, sources)
    ds = scope.add(ds, name, columns, renamed=bool(joins))
    for join in joins:
        left_columns = set(scope.columns or [])
        right, right_name, right_columns = _table(join.this, sources)
        right = scope.add(right, right_name, right_columns, renamed=True)
        ds = _join(ds, right, join, scope, left_columns)
    return ds, scope


def _join(
    left: Dataset,
    right: Dataset,
    join: exp.Join,
    scope: _Scope,
    left_columns: Set[str],
) -> Dataset:
    """Join two Datasets as a SQL join does.

    Args:
        left: The tables before the join.
        right: The joined table.
        join: The JOIN clause.
        scope: The tables, including the joined one.
        left_columns: The columns of ``left``.

    Returns:
        The joined Dataset.
    """
    check_args(join, ("this", "side", "kind", "on"))
    join_type = _JOIN_TYPES.get((join.side, join.kind))
    on = join.args.get("on")
    if join_type is None or on is None:
        raise unsupported(join)
    keys: List[Tuple[str, str]] = []
    others: List[exp.Expr] = []
    for condition in on.flatten() if isinstance(on, exp.And) else [on]:
        pair = _key_pair(condition, scope, left_columns)
        if pair is None:
            others.append(condition)
        else:
            keys.append(pair)
    if not keys:
        raise NotImplementedError(
            "Ray Data SQL supports only joins whose ON condition compares a "
            f"column of each table for equality, not `{on.sql(dialect=DIALECT)}`."
        )
    if others and join_type != "inner":
        raise NotImplementedError(
            "Ray Data SQL supports only outer joins whose ON condition compares "
            "columns of the two tables for equality, not "
            f"`{on.sql(dialect=DIALECT)}`."
        )
    # Join on copies of the key columns. Ray Data merges a key pair into one
    # column, and SQL keeps each table's own key columns.
    names = [f"__sql_key_{i}" for i in range(len(keys))]
    left = left.with_columns({n: col(k) for n, (k, _) in zip(names, keys)})
    right = right.with_columns({n: col(k) for n, (_, k) in zip(names, keys)})
    ds = left.join(
        right,
        join_type=join_type,
        # Like GROUP BY's shuffle, use the input's context.
        num_partitions=left.context.default_hash_shuffle_parallelism,
        on=tuple(names),
    ).drop_columns(names)
    for condition in others:
        ds = ds.filter(expr=to_expr(condition, scope.resolve))
    return ds


def _key_pair(
    condition: exp.Expr, scope: _Scope, left_columns: Set[str]
) -> Optional[Tuple[str, str]]:
    """Return the left and right key columns that a join condition compares.

    Returns None unless the condition is ``<column> = <column>`` with one column
    from each side of the join.
    """
    if not isinstance(condition, exp.EQ):
        return None
    a = to_expr(condition.this, scope.resolve)
    b = to_expr(condition.expression, scope.resolve)
    if not (isinstance(a, ColumnExpr) and isinstance(b, ColumnExpr)):
        return None
    if a.name in left_columns and b.name not in left_columns:
        return a.name, b.name
    if b.name in left_columns and a.name not in left_columns:
        return b.name, a.name
    return None


def _aggregate_calls(select: exp.Select) -> List[exp.Expr]:
    """Return the aggregate calls in the SELECT list, HAVING and ORDER BY."""
    trees = list(select.expressions)
    for key in ("having", "order"):
        if select.args.get(key) is not None:
            trees.append(select.args[key])
    return [call for tree in trees for call in tree.find_all(exp.AggFunc)]


def _canonical(node: exp.Expr, resolve: Resolver) -> str:
    """Return SQL text for ``node`` that's the same for equal expressions.

    Column references become the names they resolve to, so ``age`` and
    ``people.age`` match.
    """

    def column(n: exp.Expr) -> exp.Expr:
        resolved = resolve(n) if isinstance(n, exp.Column) else None
        if isinstance(resolved, ColumnExpr):
            return exp.column(resolved.name, quoted=True)
        return n

    return node.transform(column).sql(dialect=DIALECT)


def _aggregate(
    ds: Dataset, select: exp.Select, scope: _Scope
) -> Tuple[Dataset, Resolver]:
    """Apply GROUP BY and the aggregate functions.

    Args:
        ds: The Dataset to group, after WHERE.
        select: The query.
        scope: The tables that the query reads.

    Returns:
        The grouped Dataset, which has a column per group key and per aggregate
        call, and a resolver that maps the query's group keys and aggregate
        calls to those columns.
    """
    # Group keys and aggregate arguments that aren't plain columns become
    # columns computed before grouping.
    computed: Dict[str, Expr] = {}

    def column_for(node: exp.Expr, prefix: str) -> str:
        expr = to_expr(node, scope.resolve)
        if isinstance(expr, ColumnExpr):
            return expr.name
        name = _unused(prefix, [*computed, *(scope.columns or [])])
        computed[name] = expr
        return name

    keys: Dict[str, str] = {}
    group = select.args.get("group")
    if group is not None:
        check_args(group, ("expressions",))
        for node in group.expressions:
            node = _group_key(node, select, scope)
            canonical = _canonical(node, scope.resolve)
            if canonical not in keys:
                keys[canonical] = column_for(node, "__sql_group_")

    aggregates: Dict[str, AggregateFn] = {}

    def aggregate_name() -> str:
        taken = [*keys.values(), *(a.name for a in aggregates.values())]
        return _unused("__sql_agg_", taken)

    for call in _aggregate_calls(select):
        canonical = _canonical(call, scope.resolve)
        if canonical not in aggregates:
            aggregates[canonical] = _aggregate_fn(call, aggregate_name(), column_for)
    if not aggregates:
        # GROUP BY without aggregates still needs one aggregation to group by.
        aggregates[""] = Count(alias_name=aggregate_name())

    if computed:
        ds = ds.with_columns(computed)
    ds = ds.groupby(list(keys.values()) or None).aggregate(*aggregates.values())

    def resolve(node: exp.Expr) -> Optional[Expr]:
        if isinstance(node, exp.AggFunc):
            return col(aggregates[_canonical(node, scope.resolve)].name)
        canonical = _canonical(node, scope.resolve)
        if canonical in keys:
            return col(keys[canonical])
        if isinstance(node, exp.Column):
            raise ValueError(
                f"`{node.sql(dialect=DIALECT)}` must be in GROUP BY or in an "
                "aggregate function."
            )
        return None

    return ds, resolve


def _group_key(node: exp.Expr, select: exp.Select, scope: _Scope) -> exp.Expr:
    """Return the expression that a GROUP BY key stands for.

    Like DuckDB, an integer is a position in the SELECT list, and a bare name
    that isn't a column of a table can be an alias from the SELECT list.
    """
    items = select.expressions
    if isinstance(node, exp.Literal) and node.is_int:
        position = int(node.this)
        if (
            not 1 <= position <= len(items)
            or scope.star(items[position - 1]) is not None
        ):
            raise ValueError(f"GROUP BY position {position} is out of range.")
        return items[position - 1].unalias()
    if (
        isinstance(node, exp.Column)
        and not node.table
        and scope.lacks_column(node.name)
    ):
        for item in items:
            if isinstance(item, exp.Alias) and item.alias == node.name:
                return item.this
    return node


def _aggregate_fn(
    call: exp.Expr, name: str, column_for: Callable[[exp.Expr, str], str]
) -> AggregateFn:
    """Return the Ray Data aggregation for a SQL aggregate call."""
    if isinstance(call, exp.Count):
        check_args(call, ("this", "big_int"))
        argument = call.this
        if isinstance(argument, exp.Star):
            check_args(argument, ())
            return Count(alias_name=name)
        if isinstance(argument, exp.Distinct):
            check_args(argument, ("expressions",))
            if len(argument.expressions) != 1:
                raise unsupported(call)
            on = column_for(argument.expressions[0], "__sql_arg_")
            return CountDistinct(on, alias_name=name)
        return Count(
            column_for(argument, "__sql_arg_"), ignore_nulls=True, alias_name=name
        )
    aggregation = _AGGREGATES.get(type(call))
    if aggregation is None or isinstance(call.this, exp.Distinct):
        raise unsupported(call)
    check_args(call, ("this",))
    return aggregation(column_for(call.this, "__sql_arg_"), alias_name=name)


def _project(
    ds: Dataset, select: exp.Select, scope: _Scope, resolve: Resolver
) -> _Source:
    """Apply the SELECT list, DISTINCT, ORDER BY and LIMIT.

    Args:
        ds: The Dataset to project.
        select: The query.
        scope: The tables that the query reads.
        resolve: Resolves the query's column references to ``ds``'s columns.

    Returns:
        The result, and its column names if known.
    """
    items = select.expressions
    distinct = select.args.get("distinct")
    if distinct is not None:
        # `DISTINCT ON (...)`.
        check_args(distinct, ())
    # `SELECT *` alone keeps a single table's input as it is, so it needs no
    # schema.
    star_only = (
        len(items) == 1
        and scope.star(items[0]) is not None
        and len(scope.tables) == 1
        and distinct is None
    )
    outputs: Dict[str, Expr] = {}
    if not star_only:
        for item in items:
            star_tables = scope.star(item)
            if star_tables is not None:
                _add_star(ds, outputs, star_tables)
                continue
            if isinstance(item, (exp.Alias, exp.Column)):
                name = item.alias_or_name
            else:
                name = item.sql(dialect=DIALECT)
            _add_output(outputs, name, to_expr(item.unalias(), resolve))
    # Names that hidden columns must avoid: the outputs and the input columns.
    taken = [*outputs, *(scope.columns or [])]

    # An ORDER BY key is an output column, or a hidden column computed with
    # the outputs and dropped at the end.
    hidden: Dict[str, Expr] = {}
    order_keys: List[Tuple[str, exp.Ordered]] = []
    order = select.args.get("order")
    if order is not None:
        check_args(order, ("expressions",))
    for ordered in order.expressions if order else []:
        check_args(ordered, ("this", "desc", "nulls_first"))
        name, expr = _sort_key(ordered.this, outputs, star_only, resolve)
        if name is None:
            if distinct is not None:
                raise NotImplementedError(
                    "Ray Data SQL doesn't support ORDER BY an expression that isn't "
                    "in the SELECT list of a SELECT DISTINCT."
                )
            name = _unused("__sql_sort_", [*hidden, *taken])
            hidden[name] = expr
        order_keys.append((name, ordered))

    if star_only:
        if hidden:
            ds = ds.with_columns(hidden)
    elif hidden or any(
        not (isinstance(expr, ColumnExpr) and expr.name == name)
        for name, expr in outputs.items()
    ):
        ds = ds.with_columns({**outputs, **hidden})
        ds = ds.select_columns([*outputs, *hidden])
    else:
        ds = ds.select_columns(list(outputs))
    if distinct is not None:
        ds = _distinct(ds, list(outputs))
    if order_keys:
        # Each key sorts after a hidden flag that's true for nulls, so nulls go
        # first or last as the query says, whatever Ray Data's sort does with
        # them.
        flags = {}
        for name, _ in order_keys:
            flag = _unused("__sql_nulls_", [*flags, *hidden, *taken])
            flags[flag] = col(name).is_null()
        ds = ds.with_columns(flags)
        hidden.update(flags)
        ds = ds.sort(
            [key for flag, (name, _) in zip(flags, order_keys) for key in (flag, name)],
            descending=[
                value
                for _, ordered in order_keys
                for value in (
                    bool(ordered.args.get("nulls_first")),
                    bool(ordered.args.get("desc")),
                )
            ],
        )
    limit = select.args.get("limit")
    if limit is not None:
        ds = ds.limit(_limit_value(limit))
    if hidden:
        ds = ds.drop_columns(list(hidden))
    return ds, scope.columns if star_only else list(outputs)


def _distinct(ds: Dataset, columns: List[str]) -> Dataset:
    """Drop duplicate rows by grouping on all of their columns."""
    count = _unused("__sql_count_", columns)
    ds = ds.groupby(columns).aggregate(Count(alias_name=count))
    return ds.drop_columns([count])


def _columns(ds: Dataset, known: Optional[List[str]], what: str) -> List[str]:
    """Return ``known``, or else ``ds``'s column names.

    Getting the column names of a Dataset whose schema isn't known up front runs
    it until its first row.
    """
    if known is not None:
        return known
    columns = ds.columns()
    if columns is None:
        raise ValueError(f"Couldn't get the columns of {what}.")
    return columns


def _add_star(ds: Dataset, outputs: Dict[str, Expr], tables: List[_Table]) -> None:
    for table in tables:
        # Only a single table's columns can be unknown, so `ds` has them.
        for name in _columns(ds, table.columns, f"`{table.name}`"):
            _add_output(outputs, name, col(table.prefix + name))


def _add_output(outputs: Dict[str, Expr], name: str, expr: Expr) -> None:
    if name in outputs:
        raise ValueError(
            f"The query returns more than one column named `{name}`. Give each "
            "a different name with AS."
        )
    outputs[name] = expr


def _sort_key(
    node: exp.Expr,
    outputs: Dict[str, Expr],
    star_only: bool,
    resolve: Resolver,
) -> Tuple[Optional[str], Expr]:
    """Return the output column that an ORDER BY key names, if any, and its value.

    Like DuckDB, a bare name that matches an output column refers to it, and an
    integer is a position in the SELECT list.
    """
    if isinstance(node, exp.Literal) and node.is_int:
        position = int(node.this)
        if star_only:
            raise NotImplementedError(
                "Ray Data SQL doesn't support ORDER BY a position after SELECT *."
            )
        if not 1 <= position <= len(outputs):
            raise ValueError(f"ORDER BY position {position} is out of range.")
        name = list(outputs)[position - 1]
        return name, outputs[name]
    if isinstance(node, exp.Column) and not node.table and node.name in outputs:
        return node.name, outputs[node.name]
    expr = to_expr(node, resolve)
    if star_only and isinstance(expr, ColumnExpr):
        return expr.name, expr
    return None, expr


def _unused(prefix: str, taken: Iterable[str]) -> str:
    """Return a column name that starts with ``prefix`` and isn't in ``taken``."""
    taken = set(taken)
    i = 0
    while f"{prefix}{i}" in taken:
        i += 1
    return f"{prefix}{i}"


def _limit_value(limit: exp.Expr) -> int:
    if not isinstance(limit, exp.Limit):
        raise unsupported(limit)
    check_args(limit, ("expression",))
    value = literal_value(limit.expression)
    if type(value) is not int or value < 0:
        raise unsupported(limit)
    return value
