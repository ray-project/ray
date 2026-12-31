"""Translate a SQL query into Ray Data Dataset operations."""

from dataclasses import dataclass
from typing import Dict, Iterable, List, Mapping, Optional, Tuple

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
from ray.data.dataset import Dataset
from ray.data.expressions import ColumnExpr, Expr, col

# Clause names for error messages, where they aren't the argument's name in
# capitals.
_CLAUSES = {
    "distinct": "SELECT DISTINCT",
    "group": "GROUP BY",
    "joins": "JOIN",
    "windows": "WINDOW",
    "with_": "WITH",
}


def translate(query: str, tables: Mapping[str, Dataset]) -> Dataset:
    """Translate a SQL query into operations on ``tables``; see ``ray.data.sql``."""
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
    """The tables of a query's FROM clause, for resolving column references."""

    def __init__(self):
        self.tables: List[_Table] = []

    @property
    def columns(self) -> Optional[List[str]]:
        """The names of the columns in the Dataset, if known."""
        if any(table.columns is None for table in self.tables):
            return None
        return [t.prefix + c for t in self.tables for c in t.columns or []]

    def add(self, ds: Dataset, name: str) -> Dataset:
        """Add a table, and return its Dataset."""
        schema = ds.schema(fetch_if_missing=False)
        columns = None if schema is None else list(schema.names)
        self.tables.append(_Table(name, columns, ""))
        return ds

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


def _select(select: exp.Select, tables: Mapping[str, Dataset]) -> Dataset:
    for key, value in select.args.items():
        if value and key not in ("expressions", "from_", "where", "order", "limit"):
            raise NotImplementedError(
                f"Ray Data SQL doesn't support {_CLAUSES.get(key, key.upper())}."
            )
    from_ = select.args.get("from_")
    if from_ is None:
        raise NotImplementedError("Ray Data SQL doesn't support SELECT without FROM.")
    scope = _Scope()
    ds, name = _table(from_.this, tables)
    ds = scope.add(ds, name)
    where = select.args.get("where")
    if where is not None:
        ds = ds.filter(expr=to_expr(where.this, scope.resolve))
    return _project(ds, select, scope, scope.resolve)


def _table(node: exp.Expr, tables: Mapping[str, Dataset]) -> Tuple[Dataset, str]:
    """Return a FROM clause table's Dataset, and its alias or name."""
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
    return ds, node.alias_or_name


def _project(
    ds: Dataset, select: exp.Select, scope: _Scope, resolve: Resolver
) -> Dataset:
    """Apply the SELECT list, ORDER BY and LIMIT."""
    items = select.expressions
    # `SELECT *` alone keeps a single table's input as it is, so it needs no
    # schema.
    star_only = (
        len(items) == 1 and scope.star(items[0]) is not None and len(scope.tables) == 1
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
    return ds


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
