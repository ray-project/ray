import numbers
from typing import TYPE_CHECKING, Callable, Iterable, List, Optional, cast

from ray.data._internal.datasource.sql_datasource import Connection, _connect
from ray.data._internal.execution.interfaces import TaskContext
from ray.data.block import Block, BlockAccessor
from ray.data.datasource.datasink import Datasink, WriteResult

if TYPE_CHECKING:
    from ray.data._internal.table_block import TableBlockAccessor


class SQLDatasink(Datasink[Optional[List[str]]]):
    def __init__(
        self,
        sql: str,
        connection_factory: Callable[[], Connection],
        column_names: Optional[List[str]],
        batch_size: int = 128,
    ):
        if (
            not isinstance(batch_size, numbers.Integral)
            or isinstance(batch_size, bool)
            or batch_size < 1
        ):
            raise ValueError(
                f"`batch_size` must be a positive integer, got {batch_size}."
            )
        self.sql = sql
        self.connection_factory = connection_factory
        self.column_names = column_names
        self.batch_size = batch_size

    def write(
        self,
        blocks: Iterable[Block],
        ctx: TaskContext,
    ) -> Optional[List[str]]:
        """Insert the rows of ``blocks``, binding their values by column name.

        If the dataset's column order wasn't known up front, the order of the
        first nonempty block is used and returned, so that
        ``on_write_complete`` can compare it across tasks.
        """
        column_names = self.column_names
        with _connect(self.connection_factory) as cursor:
            for block in blocks:
                block_accessor = cast(
                    "TableBlockAccessor", BlockAccessor.for_block(block)
                )
                # An empty block has no rows to insert and may have no columns.
                if not block_accessor.num_rows():
                    continue
                actual = block_accessor.column_names()
                if column_names is None:
                    column_names = actual
                else:
                    # Only this check sees every block: `on_write_complete` gets
                    # one order per task, and only if the order wasn't known.
                    self._validate_columns(expected=column_names, actual=actual)

                values = []
                for row in block_accessor.iter_rows(public_row_format=False):
                    values.append(tuple(row[name] for name in column_names))
                    assert len(values) <= self.batch_size, len(values)
                    if len(values) == self.batch_size:
                        cursor.executemany(self.sql, values)
                        values = []

                if values:
                    cursor.executemany(self.sql, values)

        return column_names if self.column_names is None else None

    def on_write_complete(self, write_result: WriteResult[Optional[List[str]]]) -> None:
        """Raise if the write tasks didn't all use the same column order."""
        orders = (order for order in write_result.write_returns if order is not None)
        first = next(orders, None)
        if first is not None:
            for order in orders:
                self._validate_columns(expected=first, actual=order)

    def _validate_columns(self, expected: List[str], actual: List[str]) -> None:
        """Raise if ``actual`` doesn't have the same columns as ``expected``.

        If the dataset's column order wasn't known up front, the order must
        match too, because nothing says which order the SQL parameters follow.
        """
        if actual == expected:
            return
        missing = sorted(set(expected) - set(actual))
        unexpected = sorted(set(actual) - set(expected))
        if missing or unexpected or len(actual) != len(expected):
            hint = (
                "Ensure each block provides the required columns, then use "
                "Dataset.select_columns() to set their order. "
                if self.column_names is None
                else ""
            )
            raise ValueError(
                f"SQL write expected columns {expected}, got {actual}. "
                f"Missing columns: {missing}. Unexpected columns: {unexpected}. "
                f"{hint}Other write tasks may already have committed rows."
            )
        if self.column_names is None:
            raise ValueError(
                f"SQL write found inconsistent column order: {expected} and {actual}. "
                "Use Dataset.select_columns() to set the SQL parameter order. "
                "Other write tasks may already have committed rows."
            )
