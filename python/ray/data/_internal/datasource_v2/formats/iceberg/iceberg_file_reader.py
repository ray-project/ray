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

Files are read one at a time, streaming each file's batches, and each delete
file is read once: the listing decoded the position delete files shared by
several data files (``iceberg_delete_files``) and found where each deletion
vector sits; the read task reads each vector's bytes and decodes the other
delete files once, dropping each after the last file that needs it. A file's
deleted positions are sorted once (``_SortedPositions``), so each batch finds
its own by binary search instead of PyIceberg's per-batch set.
A filtered read of a Parquet file with position deletes reads only the row
groups whose statistics may match (``_filtered_batches_with_deletes``), which
PyIceberg skips only for files without deletes, and reads none of the file's
deletes when no row group may match.
``IcebergConfig.read_file_tasks_sequentially = False`` passes the whole unit
to ``ArrowScan`` in one call instead, as V1 does: files read in parallel, but
every file's batches are held.

A read of no columns (``count()``) opens no row the listing marked
``fully_matched``: their row counts are exact, so they become one block of
that many null rows, and only the other rows are read.

A read for a global ``min()`` or ``max()`` (``min_max_from_bounds``) opens no
file whose manifest bounds and null counts give its columns' min, max and
nulls: each becomes three stand-in rows, as Parquet's row groups do (see
``pushdown_min_max_files``), and only the other files are read.
"""

from __future__ import annotations

import functools
import threading
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
)

import numpy as np
import pyarrow as pa

from ray.data._internal.arrow_block import (
    _BATCH_SIZE_PRESERVING_STUB_COL_NAME,
    ArrowBlockAccessor,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_delete_files import (
    ReadTaskDeletes,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
    listed_deletes_from_manifest,
    scan_tasks_from_manifest,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FileChunk,
    FileManifest,
)
from ray.data._internal.datasource_v2.interfaces.reader import Reader
from ray.data._internal.object_extensions.arrow import raise_on_pickle_object_columns
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyiceberg.expressions import BooleanExpression
    from pyiceberg.io import FileIO
    from pyiceberg.io.pyarrow import ArrowScan
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadata
    from pyiceberg.types import IcebergType, NestedField

    from ray.data.expressions import Expr


@DeveloperAPI
class IcebergFileReader(Reader[FileManifest]):
    """Decodes a manifest's files with PyIceberg's ``ArrowScan``, one at a time.

    ``ArrowScan`` reads Parquet and ORC data files; Avro ones raise
    ``ValueError``, as in V1. Each file's batches stream out as they are
    decoded. With ``DataContext.iceberg_config.read_file_tasks_sequentially =
    False`` the whole unit goes to ``ArrowScan.to_record_batches`` in one call,
    which holds every file's batches, as in V1.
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
        min_max_from_bounds: bool = False,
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
        # Only a global ``min()`` or ``max()`` reads the columns, so files whose
        # bounds give them are answered with stand-in rows; see ``read``.
        self._min_max_from_bounds = min_max_from_bounds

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
            input_split, matched_rows = _without_fully_matched(input_split)
            if self._limit is not None:
                matched_rows = min(matched_rows, self._limit)
            if matched_rows:
                yield _null_rows(matched_rows)
                rows_yielded = matched_rows
        if self._min_max_from_bounds:
            input_split, stand_ins = _answer_from_bounds(
                manifest=input_split,
                fields=self._projected_schema.fields,
                schema=target_schema,
            )
            if stand_ins is not None:
                yield stand_ins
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
            # Holds every file's batches. A list, since PyIceberg iterates twice.
            yield from self._scan(limit=limit).to_record_batches(tasks)
            return
        deletes = ReadTaskDeletes(
            io=self._io,
            tasks=tasks,
            listed=list(listed_deletes_from_manifest(manifest=input_split)),
        )
        rows_read = 0
        for index in deletes.read_order:
            remaining = None if limit is None else limit - rows_read
            if remaining is not None and remaining <= 0:
                return
            task = tasks[index]
            scan = self._scan(limit=remaining)
            if task.delete_files and _prunes_row_groups(scan=scan, task=task):
                batches = _filtered_batches_with_deletes(
                    scan=scan,
                    task=task,
                    positions=functools.partial(deletes.positions, index=index),
                )
            else:
                positions = deletes.positions(index=index)
                if positions:
                    _install_sorted_dropper()
                    positions = _SortedPositions(positions)
                # The lazy form of ``to_record_batches``, given decoded deletes.
                batches = scan._record_batches_from_scan_tasks_and_deletes(
                    tasks=[task],
                    deletes_per_file={task.file.file_path: positions},
                )
            for record_batch in batches:
                rows_read += record_batch.num_rows
                yield record_batch
            deletes.release(index=index)


class _SortedPositions(list):
    """A file's deleted positions as PyIceberg takes them, plus all of them
    sorted once, so each batch finds its own with two binary searches.

    PyIceberg's ``_combine_positional_deletes`` builds each batch's row numbers
    from Python ints and hashes every position of the file again per batch.
    """

    def __init__(self, positions: List[pa.ChunkedArray]):
        super().__init__(positions)
        self.sorted = np.unique(
            np.concatenate([np.empty(0, np.int64)] + [p.to_numpy() for p in positions])
        )

    def kept(self, start_index: int, end_index: int) -> pa.Array:
        """The indices in ``[0, end_index - start_index)`` whose file
        position isn't deleted, as ``_combine_positional_deletes`` returns."""
        low, high = np.searchsorted(self.sorted, [start_index, end_index])
        keep = np.ones(end_index - start_index, dtype=bool)
        keep[self.sorted[low:high] - start_index] = False
        return pa.array(np.flatnonzero(keep), pa.int64())

    def in_row_groups(self, row_groups: List[Tuple[int, int]]) -> "_SortedPositions":
        """These positions numbered as if only ``row_groups``, each a
        ``(first row, row count)``, were read, in that order."""
        renumbered, rows_before = [np.empty(0, np.int64)], 0
        for first_row, num_rows in row_groups:
            low, high = np.searchsorted(self.sorted, [first_row, first_row + num_rows])
            renumbered.append(self.sorted[low:high] - first_row + rows_before)
            rows_before += num_rows
        return _SortedPositions([pa.chunked_array([np.concatenate(renumbered)])])


_pyiceberg_combine_positional_deletes = None
_install_lock = threading.Lock()


def _combine_positional_deletes(positional_deletes, start_index, end_index):
    if isinstance(positional_deletes, _SortedPositions):
        return positional_deletes.kept(start_index, end_index)
    assert _pyiceberg_combine_positional_deletes is not None
    return _pyiceberg_combine_positional_deletes(
        positional_deletes, start_index, end_index
    )


def _install_sorted_dropper() -> None:
    """Route ``_SortedPositions`` around PyIceberg's per-batch delete
    function; every other caller still gets PyIceberg's own."""
    global _pyiceberg_combine_positional_deletes
    import pyiceberg.io.pyarrow as pyiceberg_pyarrow

    # Read tasks can share a process; two installing at once must not save
    # this module's function as PyIceberg's.
    with _install_lock:
        current = pyiceberg_pyarrow._combine_positional_deletes
        if current is not _combine_positional_deletes:
            _pyiceberg_combine_positional_deletes = current
            pyiceberg_pyarrow._combine_positional_deletes = _combine_positional_deletes


def _prunes_row_groups(scan: "ArrowScan", task: "FileScanTask") -> bool:
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.manifest import FileFormat

    return task.file.file_format == FileFormat.PARQUET and not isinstance(
        scan._bound_row_filter, AlwaysTrue
    )


def _filtered_batches_with_deletes(
    scan: "ArrowScan",
    task: "FileScanTask",
    positions: Callable[[], List[pa.ChunkedArray]],
) -> Iterator[pa.RecordBatch]:
    """PyIceberg's ``_task_to_record_batches`` for a filtered read of a Parquet
    file with position deletes, reading only the row groups whose statistics
    may match the filter.

    PyIceberg reads every row group of such a file, since deletes name rows by
    their position in the file; here the positions are renumbered to the row
    groups read, and ``positions`` (which reads the deletes) is called only if
    some row group may match. Its other steps (schema, projection, filter) are
    PyIceberg's.
    """
    import pyarrow.dataset as ds
    from pyiceberg.expressions.visitors import bind, translate_column_names
    from pyiceberg.io.pyarrow import (
        ONE_MEGABYTE,
        _get_column_projection_values,
        _get_file_format,
        _to_requested_schema,
        expression_to_pyarrow,
        pyarrow_to_schema,
    )
    from pyiceberg.schema import prune_columns

    metadata = scan._table_metadata
    downcast = scan._downcast_ns_timestamp_to_us
    if downcast is None:
        downcast = metadata.format_version <= 2
    file_format = _get_file_format(
        task.file.file_format, pre_buffer=True, buffer_size=ONE_MEGABYTE * 8
    )
    with scan._io.new_input(task.file.file_path).open() as file:
        fragment = file_format.make_fragment(file)
        physical_schema = fragment.physical_schema
        file_schema = pyarrow_to_schema(
            physical_schema,
            metadata.name_mapping(),
            downcast_ns_timestamp_to_us=downcast,
            format_version=metadata.format_version,
        )
        missing_fields = _get_column_projection_values(
            task.file,
            scan._projected_schema,
            metadata.schema(),
            metadata.specs().get(task.file.spec_id),
            file_schema.field_ids,
        )
        file_filter = translate_column_names(
            scan._bound_row_filter,
            file_schema,
            case_sensitive=scan._case_sensitive,
            projected_field_values=missing_fields,
        )
        arrow_filter = expression_to_pyarrow(
            bind(file_schema, file_filter, case_sensitive=scan._case_sensitive),
            file_schema,
        )
        read_schema = prune_columns(
            file_schema, scan._projected_field_ids, select_full_types=False
        )
        kept = fragment.subset(filter=arrow_filter, schema=physical_schema)
        if not kept.row_groups:
            return
        footer = fragment.metadata
        first_rows = np.cumsum(
            [0] + [footer.row_group(i).num_rows for i in range(footer.num_row_groups)]
        )
        kept_positions = _SortedPositions(positions()).in_row_groups(
            [(int(first_rows[group.id]), group.num_rows) for group in kept.row_groups]
        )
        scanner = ds.Scanner.from_fragment(
            fragment=kept,
            schema=physical_schema,
            columns=[column.name for column in read_schema.columns],
        )
        rows_scanned = 0
        for batch in scanner.to_batches():
            end = rows_scanned + len(batch)
            batch = batch.take(kept_positions.kept(rows_scanned, end))
            rows_scanned = end
            table = pa.Table.from_batches([batch]).filter(arrow_filter)
            if table.num_rows:
                yield _to_requested_schema(
                    scan._projected_schema,
                    read_schema,
                    table.combine_chunks().to_batches()[0],
                    downcast_ns_timestamp_to_us=downcast,
                    projected_missing_fields=missing_fields,
                    allow_timestamp_tz_mismatch=True,
                )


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


def exact_bound_size(field_type: "IcebergType") -> Optional[int]:
    """The byte length of a bound of ``field_type`` that is the exact value.

    ``None`` for types whose bounds may be rounded or truncated (decimals,
    strings, binary) or that Ray doesn't take from bounds.
    """
    from pyiceberg import types

    # Bytes per bound, from Iceberg's binary single-value serialization:
    # https://iceberg.apache.org/spec/#binary-single-value-serialization
    sizes: Dict[type, int] = {
        types.BooleanType: 1,
        types.IntegerType: 4,
        types.DateType: 4,
        types.FloatType: 4,
        types.LongType: 8,
        types.DoubleType: 8,
        types.TimeType: 8,
        types.TimestampType: 8,
        types.TimestamptzType: 8,
    }
    return sizes.get(type(field_type))


def _answer_from_bounds(
    manifest: FileManifest, fields: Sequence["NestedField"], schema: pa.Schema
) -> Tuple[FileManifest, Optional[pa.Table]]:
    """Stand-in rows for the files whose bounds give ``fields``, and the rest.

    Args:
        manifest: The read task's files.
        fields: The columns read.
        schema: Their Arrow types.

    Returns:
        A manifest of the files left to read, and the stand-in rows of the
        others, ``None`` if there are none.
    """
    values: Dict[str, List[Any]] = {field.name: [] for field in fields}
    keep = []
    for task in scan_tasks_from_manifest(manifest=manifest):
        rows = _stand_in_rows(task=task, fields=fields)
        keep.append(rows is None)
        for name, column_rows in (rows or {}).items():
            values[name].extend(column_rows)
    block = manifest.as_block()
    assert isinstance(block, pa.Table)
    remaining = FileManifest(block.filter(pa.array(keep, pa.bool_())))
    if not values[fields[0].name]:
        return remaining, None
    stand_ins = pa.table(
        {
            name: pa.array(column_values, type=schema.field(name).type)
            for name, column_values in values.items()
        }
    )
    return remaining, stand_ins


def _stand_in_rows(
    task: "FileScanTask", fields: Sequence["NestedField"]
) -> Optional[Dict[str, List[Any]]]:
    """Three rows per field with the file's min, max and nulls: its min, its
    max, and a null if it has nulls, else its min again.

    ``None`` if the read could drop rows (delete files, a residual filter) or a
    field's null count or bounds are missing or may not be exact.
    """
    from pyiceberg.conversions import from_bytes
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.types import DoubleType, FloatType

    data_file = task.file
    if task.delete_files or not isinstance(task.residual, AlwaysTrue):
        return None
    if data_file.record_count == 0:
        return {field.name: [] for field in fields}
    rows = {}
    for field in fields:
        field_id = field.field_id
        nulls = (data_file.null_value_counts or {}).get(field_id)
        lower = (data_file.lower_bounds or {}).get(field_id)
        upper = (data_file.upper_bounds or {}).get(field_id)
        if nulls is None:
            return None
        if lower is not None and upper is not None:
            # A file written before a type promotion (int to long) has bounds
            # of the old size.
            size = exact_bound_size(field_type=field.field_type)
            if len(lower) != size or len(upper) != size:
                return None
            # Bounds leave NaN out.
            if isinstance(field.field_type, (FloatType, DoubleType)) and (
                (data_file.nan_value_counts or {}).get(field_id) != 0
            ):
                return None
            lo = from_bytes(field.field_type, lower)
            hi = from_bytes(field.field_type, upper)
            if isinstance(lo, float):
                # Arrow writes the largest finite float as the min of only +inf,
                # and its negative as the max of only -inf.
                width = (
                    np.float32
                    if isinstance(field.field_type, FloatType)
                    else np.float64
                )
                largest = float(np.finfo(width).max)
                if lo == largest or hi == -largest:
                    return None
                # Writers store a zero min as -0.0 whichever zero the rows hold.
                lo += 0.0
        elif nulls == data_file.record_count:
            lo = hi = None
        else:
            return None
        rows[field.name] = [lo, hi, None if nulls else lo]
    return rows
