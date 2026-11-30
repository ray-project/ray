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

One file per call bounds memory; a delete file several of the unit's data
files share is fetched once and kept for the unit
(``iceberg_delete_file_cache``). ``IcebergConfig.read_file_tasks_sequentially
= False`` passes the whole unit in one call instead, as V1 does.

Row-group runs the listing sent through ``iceberg_parquet_route`` are read
with Ray's Parquet reader, in the same pipeline; their position deletes come
through the same delete-file cache.

A read of no columns (``count()``) opens no row the listing marked
``fully_matched``: their row counts are exact, so they become one block of
that many null rows, and only the other rows are read.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Iterator, List, Optional, Tuple

import pyarrow as pa

from ray.data._internal.arrow_block import (
    _BATCH_SIZE_PRESERVING_STUB_COL_NAME,
    ArrowBlockAccessor,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
    scan_tasks_by_row,
    scan_tasks_from_manifest,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_parquet_route import (
    is_routed_row,
    read_routed_rows,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FileChunk,
    FileManifest,
)
from ray.data._internal.datasource_v2.interfaces.reader import Reader
from ray.data._internal.object_extensions.arrow import raise_on_pickle_object_columns
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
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
        scan_predicate: Optional["Expr"] = None,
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
        # The pushed parts ``row_filter`` holds in Iceberg form, which Ray's
        # Parquet reader filters routed rows with.
        self._scan_predicate = scan_predicate

    def _scan(self, limit: Optional[int], io: Optional["FileIO"] = None) -> "ArrowScan":
        from pyiceberg.io.pyarrow import ArrowScan

        return ArrowScan(
            table_metadata=self._table_metadata,
            io=self._io if io is None else io,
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
            input_split, matched_rows = _without_fully_matched(input_split)
            if self._limit is not None:
                matched_rows = min(matched_rows, self._limit)
            if matched_rows:
                yield _null_rows(matched_rows)
                rows_yielded = matched_rows
        # Neither reader counts the after-read filter, so neither gets a limit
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
        delete_io = self._delete_io(input_split)
        rows_read = 0
        for rows, routed in _split_by_route(input_split):
            remaining = None if limit is None else limit - rows_read
            if remaining is not None and remaining <= 0:
                return
            if routed:
                record_batches = self._read_routed(
                    rows, limit=remaining, delete_io=delete_io
                )
            else:
                record_batches = self._arrow_scan(rows, limit=remaining, io=delete_io)
            for record_batch in record_batches:
                rows_read += record_batch.num_rows
                yield record_batch

    def _delete_io(self, manifest: FileManifest) -> "FileIO":
        """The ``FileIO`` that fetches a delete file the unit's files share once."""
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_delete_file_cache import (  # noqa: E501
            with_shared_delete_files_cached,
        )

        tasks = [task for task in scan_tasks_by_row(manifest) if task is not None]
        return with_shared_delete_files_cached(self._io, tasks)

    def _read_routed(
        self,
        rows: FileManifest,
        *,
        limit: Optional[int],
        delete_io: Optional["FileIO"] = None,
    ) -> Iterator[pa.RecordBatch]:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        # The listing routes only reads of at least one column.
        assert not self._drop_all_columns
        columns = [field.name for field in self._projected_schema.columns]
        names = set(columns)
        if self._scan_predicate is not None:
            names.update(get_column_references(self._scan_predicate))
        schema = self._table_metadata.schema().select(*sorted(names))
        return read_routed_rows(
            rows,
            io=self._io,
            delete_io=self._io if delete_io is None else delete_io,
            table_location=self._table_metadata.location,
            columns=columns,
            schema=schema_to_pyarrow(schema, include_field_ids=False),
            predicate=self._scan_predicate,
            limit=limit,
        )

    def _arrow_scan(
        self, rows: FileManifest, *, limit: Optional[int], io: "FileIO"
    ) -> Iterator[pa.RecordBatch]:
        from ray.data.context import DataContext

        tasks = list(scan_tasks_from_manifest(manifest=rows))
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
            scan = self._scan(limit=remaining, io=io)
            for record_batch in scan.to_record_batches([task]):
                rows_read += record_batch.num_rows
                yield record_batch


def _split_by_route(manifest: FileManifest) -> Iterator[Tuple[FileManifest, bool]]:
    """Consecutive rows that share a reader, and whether they were routed."""
    block = manifest.as_block()
    assert isinstance(block, pa.Table)
    routed = [is_routed_row(chunk) for chunk in manifest.file_chunk_metadatas]
    start = 0
    for end in range(1, len(routed) + 1):
        if end == len(routed) or routed[end] != routed[start]:
            yield FileManifest(block.slice(start, end - start)), routed[start]
            start = end


def _without_fully_matched(manifest: FileManifest) -> Tuple[FileManifest, int]:
    """``manifest`` without its ``fully_matched`` rows, and how many rows those hold."""
    chunks = [FileChunk.from_metadata(c) for c in manifest.file_chunk_metadatas]
    block = manifest.as_block()
    assert isinstance(block, pa.Table)
    keep = pa.array([not chunk.fully_matched for chunk in chunks], pa.bool_())
    matched_rows = sum(chunk.num_rows for chunk in chunks if chunk.fully_matched)
    return FileManifest(block.filter(keep)), matched_rows


def _null_rows(num_rows: int) -> pa.Table:
    """A block of ``num_rows`` rows and no data.

    Zero-column tables lose their length on concat, so it holds the shared
    ``FileReader``'s null stub column.
    """
    return pa.table({_BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(num_rows)})
