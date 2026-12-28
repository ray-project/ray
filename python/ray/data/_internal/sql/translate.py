"""Translate a SQL query into Ray Data Dataset operations."""

from typing import Dict, List, Mapping, Optional, Tuple

import sqlglot
from sqlglot import exp

from ray.data._internal.sql.expressions import (
    DIALECT,
    check_args,
    literal_value,
    to_expr,
    unsupported,
)
from ray.data.dataset import Dataset
from ray.data.expressions import ColumnExpr, Expr, col

_CLAUSES = {
    "distinct": "SELECT DISTINCT",
    "group": "GROUP BY",
    "having": "HAVING",
    "joins": "JOIN",
    "offset": "OFFSET",
    "qualify": "QUALIFY",
    "windows": "WINDOW",
    "with_": "WITH",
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
        if value and key not in ("expressions", "from_", "where", "order", "limit"):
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
    return _project(ds, select, relation)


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


def _project(ds: Dataset, select: exp.Select, relation: _Relation) -> Dataset:
    """Apply the SELECT list, ORDER BY and LIMIT."""
    items = select.expressions
    # `SELECT *` alone keeps the input as it is, so it needs no schema.
    star_only = len(items) == 1 and relation.is_star(items[0])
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
            _add_output(outputs, name, to_expr(item.unalias(), relation.resolve))

    # Each ORDER BY key sorts after a hidden flag that's true for nulls, so
    # nulls go first or last as the query says, whatever Ray Data's sort does
    # with them.
    hidden: Dict[str, Expr] = {}
    sort_keys: List[str] = []
    descending: List[bool] = []
    order = select.args.get("order")
    if order is not None:
        check_args(order, ("expressions",))
    for ordered in order.expressions if order else []:
        check_args(ordered, ("this", "desc", "nulls_first"))
        name, expr = _sort_key(ordered.this, outputs, star_only, relation)
        if name is None:
            name = _hidden_name(hidden, outputs, relation)
            hidden[name] = expr
        nulls = _hidden_name(hidden, outputs, relation)
        hidden[nulls] = expr.is_null()
        sort_keys += [nulls, name]
        descending += [
            bool(ordered.args.get("nulls_first")),
            bool(ordered.args.get("desc")),
        ]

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
    if sort_keys:
        ds = ds.sort(sort_keys, descending=descending)
    limit = select.args.get("limit")
    if limit is not None:
        ds = ds.limit(_limit_value(limit))
    if hidden:
        ds = ds.drop_columns(list(hidden))
    return ds


def _add_star(ds: Dataset, outputs: Dict[str, Expr]) -> None:
    # Placing `*` among other items needs the input's columns, which can run
    # part of the input when its schema isn't known up front.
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
    relation: _Relation,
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
    expr = to_expr(node, relation.resolve)
    if star_only and isinstance(expr, ColumnExpr):
        return expr.name, expr
    return None, expr


def _hidden_name(
    hidden: Dict[str, Expr], outputs: Dict[str, Expr], relation: _Relation
) -> str:
    taken = {*hidden, *outputs, *(relation.columns or [])}
    i = len(hidden)
    while f"__sql_sort_{i}" in taken:
        i += 1
    return f"__sql_sort_{i}"


def _limit_value(limit: exp.Expression) -> int:
    if not isinstance(limit, exp.Limit):
        raise unsupported(limit)
    check_args(limit, ("expression",))
    value = literal_value(limit.expression)
    if type(value) is not int or value < 0:
        raise unsupported(limit)
    return value
