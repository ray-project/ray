"""Checks that an expression, a schema or a filesystem acts the same on every run.

Logical operators use these checks to answer ``LogicalOperator.is_deterministic``.
Each check accepts an exact list of types that are known to act the same on
every run. It rejects every other type, and every subclass of a listed type,
because either can run user code.
"""

from typing import TYPE_CHECKING, Optional

from ray.data.expressions import (
    AliasExpr,
    BinaryExpr,
    ColumnExpr,
    Expr,
    LiteralExpr,
    Operation,
    StarExpr,
    UnaryExpr,
)

if TYPE_CHECKING:
    import pyarrow as pa
    from pyarrow.fs import FileSystem

    from ray.data.block import Schema

__all__ = [
    "is_deterministic_expr",
    "is_known_filesystem",
    "is_plain_arrow_schema",
]


def is_deterministic_expr(expr: Optional[Expr]) -> bool:
    """Whether ``expr`` only applies built-in operations to columns and plain values."""
    if type(expr) in (ColumnExpr, StarExpr):
        return True
    if type(expr) is LiteralExpr:
        return type(expr.value) in (type(None), bool, int, float, str, bytes)
    if type(expr) is AliasExpr:
        return is_deterministic_expr(expr.expr)
    if type(expr) is UnaryExpr:
        return type(expr.op) is Operation and is_deterministic_expr(expr.operand)
    if type(expr) is BinaryExpr:
        return (
            type(expr.op) is Operation
            and is_deterministic_expr(expr.left)
            and is_deterministic_expr(expr.right)
        )
    return False


def is_plain_arrow_schema(schema: Optional["Schema"]) -> bool:
    """Whether ``schema`` is an Arrow schema without extension types."""
    import pyarrow as pa

    def is_plain(data_type: "pa.DataType") -> bool:
        if isinstance(data_type, pa.ExtensionType):
            return False
        if pa.types.is_struct(data_type) or pa.types.is_union(data_type):
            return all(is_plain(child.type) for child in data_type)
        if (
            pa.types.is_list(data_type)
            or pa.types.is_large_list(data_type)
            or pa.types.is_fixed_size_list(data_type)
        ):
            return is_plain(data_type.value_type)
        if pa.types.is_map(data_type):
            return is_plain(data_type.key_type) and is_plain(data_type.item_type)
        if pa.types.is_dictionary(data_type):
            return is_plain(data_type.value_type)
        return True

    return isinstance(schema, pa.Schema) and all(
        is_plain(field.type) for field in schema
    )


def is_known_filesystem(filesystem: "FileSystem") -> bool:
    """Whether ``filesystem`` is a local or S3 filesystem that Ray Data built."""
    import pyarrow.fs as fs

    from ray.data._internal.util import (
        RetryingPyFileSystem,
        RetryingPyFileSystemHandler,
    )

    if type(filesystem) is RetryingPyFileSystem:
        if type(filesystem.handler) is not RetryingPyFileSystemHandler:
            return False
        filesystem = filesystem.unwrap()

    return type(filesystem) in (fs.LocalFileSystem, fs.S3FileSystem)
