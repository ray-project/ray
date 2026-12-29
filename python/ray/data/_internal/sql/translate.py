"""Translate a SQL query into Ray Data Dataset operations."""

from typing import Callable, Dict, Iterable, List, Mapping, Optional, Tuple, Type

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

_CLAUSES = {
    "joins": "JOIN",
    "offset": "OFFSET",
    "qualify": "QUALIFY",
    "windows": "WINDOW",
    "with_": "WITH",
}

# SQL aggregate functions. Like SQL's, Ray Data's aggregations skip nulls.
_AGGREGATES: Dict[Type[exp.Expr], Callable[..., AggregateFn]] = {
    exp.Sum: Sum,
    exp.Avg: Mean,
    exp.Min: Min,
    exp.Max: Max,
    exp.Stddev: Std,
    exp.StddevSamp: Std,
}


def translate(query: str, tables: Mapping[str, Dataset]) -> Dataset:
    """Translate a SQL query into operations on the given Datasets.

    Args:
        query: A single SQL ``SELECT`` statement.
        tables: The Datasets the query can read, keyed by table name.

    Returns:
        A Dataset that computes the query's result.

    Raises:
        ValueError: If the query can't be parsed or names a table or column that
            doesn't exist.
        NotImplementedError: If the query uses SQL that Ray Data can't
            translate.
    """
    try:
        statements = [s for s in sqlglot.parse(query, read=DIALECT) if s is not None]
    except sqlglot.errors.SqlglotError as e:
        raise ValueError(f"Couldn't parse the SQL query: {e}") from e
    if len(statements) != 1:
        raise ValueError(f"Expected one SQL statement, got {len(statements)}.")
    statement = statements[0]
    if not isinstance(statement, exp.Select):
        raise NotImplementedError(
            "Ray Data SQL supports only SELECT statements, not "
            f"`{statement.sql(dialect=DIALECT)}`."
        )
    return _select(statement, tables)


class _Relation:
    """The table that a query reads, for resolving its column references."""

    def __init__(self, name: str, ds: Dataset):
        self.name = name
        schema = ds.schema(fetch_if_missing=False)
        self.columns = None if schema is None else list(schema.names)

    def resolve(self, node: exp.Expression) -> Optional[Expr]:
        if not isinstance(node, exp.Column):
            return None
        check_args(node, ("this", "table"))
        if node.table and node.table != self.name:
            raise ValueError(
                f"`{node.sql(dialect=DIALECT)}` doesn't refer to the table "
                f"`{self.name}`."
            )
        if self.columns is not None and node.name not in self.columns:
            raise ValueError(
                f"Column `{node.name}` doesn't exist. The columns of "
                f"`{self.name}` are {self.columns}."
            )
        return col(node.name)

    def is_star(self, node: exp.Expression) -> bool:
        """Whether ``node`` is ``*`` or ``<table>.*``."""
        if isinstance(node, exp.Column) and isinstance(node.this, exp.Star):
            check_args(node, ("this", "table"))
            if node.table != self.name:
                raise ValueError(
                    f"`{node.sql(dialect=DIALECT)}` doesn't refer to the table "
                    f"`{self.name}`."
                )
            node = node.this
        if not isinstance(node, exp.Star):
            return False
        # `* EXCLUDE (...)`, `* REPLACE (...)` and the like.
        check_args(node, ())
        return True


def _select(select: exp.Select, tables: Mapping[str, Dataset]) -> Dataset:
    for key, value in select.args.items():
        if value and key not in (
            "expressions",
            "distinct",
            "from_",
            "where",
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
    ds, relation = _table(from_.this, tables)
    where = select.args.get("where")
    if where is not None:
        ds = ds.filter(expr=to_expr(where.this, relation.resolve))
    resolve: Resolver = relation.resolve
    having = select.args.get("having")
    if select.args.get("group") or having or _aggregate_calls(select):
        if any(relation.is_star(item) for item in select.expressions):
            raise ValueError(
                "SELECT * can't be used with GROUP BY or aggregate functions."
            )
        ds, resolve = _aggregate(ds, select, relation)
    if having is not None:
        ds = ds.filter(expr=to_expr(having.this, resolve))
    return _project(ds, select, relation, resolve)


def _table(
    node: exp.Expression, tables: Mapping[str, Dataset]
) -> Tuple[Dataset, _Relation]:
    if not isinstance(node, exp.Table):
        raise unsupported(node)
    check_args(node, ("this", "alias"))
    alias = node.args.get("alias")
    if alias is not None:
        check_args(alias, ("this",))
    if node.name not in tables:
        raise ValueError(
            f"Table `{node.name}` isn't in `tables`, which has {sorted(tables)}."
        )
    ds = tables[node.name]
    if not isinstance(ds, Dataset):
        raise TypeError(
            f"`tables[{node.name!r}]` must be a Dataset, got {type(ds).__name__}."
        )
    return ds, _Relation(node.alias_or_name, ds)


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
    ds: Dataset, select: exp.Select, relation: _Relation
) -> Tuple[Dataset, Resolver]:
    """Apply GROUP BY and the aggregate functions.

    Args:
        ds: The Dataset to group, after WHERE.
        select: The query.
        relation: The table that the query reads.

    Returns:
        The grouped Dataset, which has a column per group key and per aggregate
        call, and a resolver that maps the query's group keys and aggregate
        calls to those columns.
    """
    # Group keys and aggregate arguments that aren't plain columns become
    # columns computed before grouping.
    computed: Dict[str, Expr] = {}

    def column_for(node: exp.Expression, prefix: str) -> str:
        expr = to_expr(node, relation.resolve)
        if isinstance(expr, ColumnExpr):
            return expr.name
        name = _unused(prefix, [*computed, *(relation.columns or [])])
        computed[name] = expr
        return name

    keys: Dict[str, str] = {}
    group = select.args.get("group")
    if group is not None:
        check_args(group, ("expressions",))
        for node in group.expressions:
            node = _group_key(node, select, relation)
            canonical = _canonical(node, relation.resolve)
            if canonical not in keys:
                keys[canonical] = column_for(node, "__sql_group_")

    aggregates: Dict[str, AggregateFn] = {}
    for call in _aggregate_calls(select):
        canonical = _canonical(call, relation.resolve)
        if canonical not in aggregates:
            name = f"__sql_agg_{len(aggregates)}"
            aggregates[canonical] = _aggregate_fn(call, name, column_for)
    if not aggregates:
        # GROUP BY without aggregates still needs one aggregation to group by.
        aggregates[""] = Count(alias_name="__sql_agg_0")

    if computed:
        ds = ds.with_columns(computed)
    ds = ds.groupby(list(keys.values()) or None).aggregate(*aggregates.values())

    def resolve(node: exp.Expression) -> Optional[Expr]:
        if isinstance(node, exp.AggFunc):
            return col(aggregates[_canonical(node, relation.resolve)].name)
        canonical = _canonical(node, relation.resolve)
        if canonical in keys:
            return col(keys[canonical])
        if isinstance(node, exp.Column):
            raise ValueError(
                f"`{node.sql(dialect=DIALECT)}` must be in GROUP BY or in an "
                "aggregate function."
            )
        return None

    return ds, resolve


def _group_key(
    node: exp.Expression, select: exp.Select, relation: _Relation
) -> exp.Expression:
    """Return the expression that a GROUP BY key stands for.

    Like DuckDB, an integer is a position in the SELECT list, and a bare name
    that isn't a column of the table can be an alias from the SELECT list.
    """
    items = select.expressions
    if isinstance(node, exp.Literal) and node.is_int:
        position = int(node.this)
        if not 1 <= position <= len(items) or relation.is_star(items[position - 1]):
            raise ValueError(f"GROUP BY position {position} is out of range.")
        return items[position - 1].unalias()
    if (
        isinstance(node, exp.Column)
        and not node.table
        and relation.columns is not None
        and node.name not in relation.columns
    ):
        for item in items:
            if isinstance(item, exp.Alias) and item.alias == node.name:
                return item.this
    return node


def _aggregate_fn(
    call: exp.Expr, name: str, column_for: Callable[[exp.Expression, str], str]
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
    if isinstance(call, exp.StddevPop):
        check_args(call, ("this",))
        return Std(column_for(call.this, "__sql_arg_"), ddof=0, alias_name=name)
    aggregation = _AGGREGATES.get(type(call))
    if aggregation is None or isinstance(call.this, exp.Distinct):
        raise unsupported(call)
    check_args(call, ("this",))
    return aggregation(column_for(call.this, "__sql_arg_"), alias_name=name)


def _project(
    ds: Dataset, select: exp.Select, relation: _Relation, resolve: Resolver
) -> Dataset:
    """Apply the SELECT list, DISTINCT, ORDER BY and LIMIT."""
    items = select.expressions
    distinct = select.args.get("distinct")
    if distinct is not None:
        # `DISTINCT ON (...)`.
        check_args(distinct, ())
    # `SELECT *` alone keeps the input as it is, so it needs no schema.
    star_only = len(items) == 1 and relation.is_star(items[0]) and distinct is None
    outputs: Dict[str, Expr] = {}
    if not star_only:
        for item in items:
            if relation.is_star(item):
                _add_star(ds, outputs)
                continue
            if isinstance(item, (exp.Alias, exp.Column)):
                name = item.alias_or_name
            else:
                name = item.sql(dialect=DIALECT)
            _add_output(outputs, name, to_expr(item.unalias(), resolve))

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
            name = _unused(
                "__sql_sort_", [*hidden, *outputs, *(relation.columns or [])]
            )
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
            flag = _unused("__sql_nulls_", [*flags, *hidden, *outputs])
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
    return ds


def _distinct(ds: Dataset, columns: List[str]) -> Dataset:
    """Drop duplicate rows by grouping on all of their columns."""
    count = _unused("__sql_count_", columns)
    ds = ds.groupby(columns).aggregate(Count(alias_name=count))
    return ds.drop_columns([count])


def _add_star(ds: Dataset, outputs: Dict[str, Expr]) -> None:
    # Expanding `*` needs the input's columns, which can run part of the input
    # when its schema isn't known up front.
    columns = ds.columns()
    if columns is None:
        raise ValueError("Couldn't expand `*` because the table's schema is unknown.")
    for name in columns:
        _add_output(outputs, name, col(name))


def _add_output(outputs: Dict[str, Expr], name: str, expr: Expr) -> None:
    if name in outputs:
        raise ValueError(
            f"The query returns more than one column named `{name}`. Give each "
            "a different name with AS."
        )
    outputs[name] = expr


def _sort_key(
    node: exp.Expression,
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


def _limit_value(limit: exp.Expression) -> int:
    if not isinstance(limit, exp.Limit):
        raise unsupported(limit)
    check_args(limit, ("expression",))
    value = literal_value(limit.expression)
    if type(value) is not int or value < 0:
        raise unsupported(limit)
    return value
