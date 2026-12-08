"""``Reader`` that decodes an Iceberg read unit through PyIceberg.

A read unit is a ``FileManifest`` of whole data files. Each row's pickled
``FileScanTask`` goes to PyIceberg's ``ArrowScan`` unchanged, one file at a
time, so deletes, schema evolution and partition backfill stay PyIceberg's job:

    manifest row -> FileScanTask -> ArrowScan (one file) -> record batches
                 -> pickle check -> cast to the projected schema -> block

The reader yields a block per record batch and stops once the pushed limit is
reached. Filter parts PyArrow's statistics could get wrong (see
``iceberg_filter_pushdown``) are applied after ``ArrowScan``, with Ray's own
evaluator, and the columns read only for them are then dropped.

One file per call bounds memory but re-reads a delete file shared by several
data files once per file; ``IcebergConfig.read_file_tasks_sequentially =
False`` trades the other way, passing the whole unit in one call as V1 does.

A read of no columns (``count()``) opens no file whose ``record_count`` is
exact (no delete files, an ``AlwaysTrue`` residual, and no after-read
filter): those files become one block of that many null rows, and only the
other files are read.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Iterator, List, Optional, Tuple

import pyarrow as pa

from ray.data._internal.arrow_block import (
    _BATCH_SIZE_PRESERVING_STUB_COL_NAME,
    ArrowBlockAccessor,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
    scan_tasks_from_manifest,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.reader import Reader
from ray.data._internal.object_extensions.arrow import raise_on_pickle_object_columns
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyiceberg.expressions import BooleanExpression
    from pyiceberg.io import FileIO
    from pyiceberg.io.pyarrow import ArrowScan
    from pyiceberg.schema import Schema
    from pyiceberg.table.metadata import TableMetadata

    from ray.data.expressions import Expr


@DeveloperAPI
class IcebergFileReader(Reader[FileManifest]):
    """Decodes a manifest's files with PyIceberg's ``ArrowScan``, one at a time.

    ``ArrowScan`` reads Parquet and ORC data files; Avro ones raise
    ``ValueError``, as in V1. It holds every batch of the files it is given, so
    one file per call keeps memory to one file. With
    ``DataContext.iceberg_config.read_file_tasks_sequentially = False`` the
    whole unit goes in one call, as in V1.
    """

    def __init__(
        self,
        *,
        table_metadata: "TableMetadata",
        io: "FileIO",
        projected_schema: "Schema",
        row_filter: "BooleanExpression",
        case_sensitive: bool = True,
        limit: Optional[int] = None,
        drop_all_columns: bool = False,
        after_read_filter: Optional["Expr"] = None,
        output_columns: Optional[List[str]] = None,
    ):
        self._table_metadata = table_metadata
        self._io = io
        self._projected_schema = projected_schema
        self._row_filter = row_filter
        self._case_sensitive = case_sensitive
        self._limit = limit
        # Zero columns were asked for; see ``IcebergScanner.create_reader``.
        self._drop_all_columns = drop_all_columns
        # Applied by Ray after ``ArrowScan``; see ``iceberg_filter_pushdown``.
        self._after_read_filter = after_read_filter
        # The columns to keep after reading, ``None`` for all of them.
        self._output_columns = output_columns

    def _scan(self, limit: Optional[int]) -> "ArrowScan":
        from pyiceberg.io.pyarrow import ArrowScan

        return ArrowScan(
            table_metadata=self._table_metadata,
            io=self._io,
            projected_schema=self._projected_schema,
            row_filter=self._row_filter,
            case_sensitive=self._case_sensitive,
            limit=limit,
        )

    def read(self, input_split: FileManifest) -> Iterator[pa.Table]:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        # Files can disagree on ``string`` vs ``large_string``, so every batch is
        # cast to the declared schema, as V1 does.
        target_schema = schema_to_pyarrow(
            self._projected_schema, include_field_ids=False
        )

        rows_yielded = 0
        if self._drop_all_columns:
            input_split, exact_rows = self._without_exact_counts(input_split)
            if self._limit is not None:
                exact_rows = min(exact_rows, self._limit)
            if exact_rows:
                yield _null_rows(exact_rows)
                rows_yielded = exact_rows
        # ``ArrowScan`` doesn't count the after-read filter, so it gets no limit
        # then; this loop stops instead.
        limit = (
            None
            if self._limit is None or self._after_read_filter is not None
            else self._limit - rows_yielded
        )
        for record_batch in self._record_batches(input_split, limit=limit):
            if self._limit is not None and rows_yielded >= self._limit:
                return
            table = pa.Table.from_batches([record_batch])
            # Before the cast, which fails opaquely on a pickled column.
            raise_on_pickle_object_columns(table)
            table = table.cast(target_schema)
            table = self._apply_after_read_filter(table)
            if self._limit is not None:
                table = table.slice(0, self._limit - rows_yielded)
            rows_yielded += table.num_rows
            if self._drop_all_columns:
                table = _null_rows(table.num_rows)
            yield table

    def _apply_after_read_filter(self, table: pa.Table) -> pa.Table:
        if self._after_read_filter is not None:
            table = ArrowBlockAccessor(table).filter(self._after_read_filter)
        if self._output_columns is not None:
            table = table.select(self._output_columns)
        return table

    def _record_batches(
        self, input_split: FileManifest, *, limit: Optional[int]
    ) -> Iterator[pa.RecordBatch]:
        from ray.data.context import DataContext

        if limit is not None and limit <= 0:
            return
        tasks = list(scan_tasks_from_manifest(manifest=input_split))
        if not tasks:
            return
        if not DataContext.get_current().iceberg_config.read_file_tasks_sequentially:
            # One call reads a delete file shared by several files once, but
            # holds every file's batches. A list, since PyIceberg iterates twice.
            yield from self._scan(limit=limit).to_record_batches(tasks)
            return
        rows_read = 0
        for task in tasks:
            remaining = None if limit is None else limit - rows_read
            if remaining is not None and remaining <= 0:
                return
            for record_batch in self._scan(limit=remaining).to_record_batches([task]):
                rows_read += record_batch.num_rows
                yield record_batch

    def _without_exact_counts(self, manifest: FileManifest) -> Tuple[FileManifest, int]:
        """``manifest`` without the files whose ``record_count`` is exact, and how
        many rows those hold.

        A file's count is exact when it has no delete files and its residual is
        ``AlwaysTrue``, under a filter ``_residuals_match_arrow`` accepts. Not
        under an after-read filter: its residual was planned with ``| is_nan``,
        so it can keep rows Ray drops.
        """
        from pyiceberg.expressions import AlwaysTrue

        trusted = self._after_read_filter is None and _residuals_match_arrow(
            self._row_filter
        )
        tasks = list(scan_tasks_from_manifest(manifest=manifest))
        exact = [
            trusted and isinstance(task.residual, AlwaysTrue) and not task.delete_files
            for task in tasks
        ]
        block = manifest.as_block()
        assert isinstance(block, pa.Table)
        keep = pa.array([not is_exact for is_exact in exact], pa.bool_())
        exact_rows = sum(
            task.file.record_count for task, is_exact in zip(tasks, exact) if is_exact
        )
        return FileManifest(block.filter(keep)), exact_rows


def _residuals_match_arrow(row_filter: "BooleanExpression") -> bool:
    """Whether an ``AlwaysTrue`` residual means ``ArrowScan`` keeps every row.

    Iceberg plans residuals from partition values with ``null != 3`` true, but
    PyArrow evaluates it as null and drops the row. So only filters built from
    operators that treat null the same way in both qualify.
    """
    from pyiceberg.expressions import (
        AlwaysFalse,
        AlwaysTrue,
        And,
        EqualTo,
        GreaterThan,
        GreaterThanOrEqual,
        In,
        IsNaN,
        IsNull,
        LessThan,
        LessThanOrEqual,
        NotNull,
        Or,
    )
    from pyiceberg.expressions.visitors import rewrite_not

    def agrees(expr: "BooleanExpression") -> bool:
        if isinstance(expr, (And, Or)):
            return agrees(expr.left) and agrees(expr.right)
        return isinstance(
            expr,
            (
                AlwaysTrue,
                AlwaysFalse,
                EqualTo,
                GreaterThan,
                GreaterThanOrEqual,
                In,
                IsNaN,
                IsNull,
                LessThan,
                LessThanOrEqual,
                NotNull,
            ),
        )

    return agrees(rewrite_not(row_filter))


def _null_rows(num_rows: int) -> pa.Table:
    """A block of ``num_rows`` rows and no data.

    Zero-column tables lose their length on concat, so it holds the shared
    ``FileReader``'s null stub column.
    """
    return pa.table({_BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(num_rows)})
