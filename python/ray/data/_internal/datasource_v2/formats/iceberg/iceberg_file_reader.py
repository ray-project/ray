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

A read of no columns (``count()``) opens no row the listing marked
``fully_matched``: their row counts are exact, so they become one block of
that many null rows, and only the other rows are read. Nor does it open a file
that no filter touches and whose deletes are Parquet position delete files or
one deletion vector: its count is its ``record_count`` less the positions its
delete files name for it, and each delete file is read once per read task
(``_DeleteFiles``).

A read for a global ``min()`` or ``max()`` (``min_max_from_bounds``) opens no
file whose manifest bounds and null counts give its columns' min, max and
nulls: each becomes three stand-in rows, as Parquet's row groups do (see
``pushdown_min_max_files``), and only the other files are read.
"""

from __future__ import annotations

from collections import Counter
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, Sequence, Tuple

import numpy as np
import pyarrow as pa

from ray.data._internal.arrow_block import (
    _BATCH_SIZE_PRESERVING_STUB_COL_NAME,
    ArrowBlockAccessor,
)
from ray.data._internal.datasource_v2.common.column_statistics import MinMaxNulls
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
    scan_tasks_from_manifest,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_row_match import (
    RowMatchCheck,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_file_chunking_utils import (
    _row_group_unit_id,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FileChunk,
    FileManifest,
)
from ray.data._internal.datasource_v2.interfaces.read_units import (
    FinishedReadUnit,
    ReadUnit,
)
from ray.data._internal.datasource_v2.interfaces.reader import Reader
from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
    ReadUnitPosition,
    SynthesizedColumn,
)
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
        min_max_from_bounds: bool = False,
        synthesized_columns: Tuple[SynthesizedColumn, ...] = (),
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
        # Appended to every batch. Their values depend on a row's place in its
        # file, so with any of them each file is read on its own.
        self._synthesized_columns = synthesized_columns
        # See ``finished_read_units``.
        self._finished_read_units: List[FinishedReadUnit] = []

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
            if self._after_read_filter is None:
                input_split, live_rows = _without_counted_from_deletes(
                    manifest=input_split,
                    io=self._io,
                    row_match=RowMatchCheck(
                        schema=self._table_metadata.schema(),
                        row_filter=self._row_filter,
                        case_sensitive=self._case_sensitive,
                        filters_after_read=False,
                    ),
                    limit=None if self._limit is None else self._limit - matched_rows,
                )
                matched_rows += live_rows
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
        for task, record_batches in self._record_batches_by_file(
            input_split, limit=limit
        ):
            unit = None
            if task is not None and self._synthesized_columns:
                unit = _whole_file_unit(task)
            # Rows already yielded from this file, counted after every filter.
            rows_before = 0
            for record_batch in record_batches:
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
                if unit is not None:
                    position = ReadUnitPosition(unit=unit, rows_before=rows_before)
                    for column in self._synthesized_columns:
                        table = table.append_column(
                            column.name, column.compute(position, table.num_rows)
                        )
                    rows_before += table.num_rows
                yield table
            # A limit can stop a file's scan early, so its count isn't the file's.
            if unit is not None and self._limit is None:
                self._finished_read_units.append(
                    FinishedReadUnit(unit=unit, num_rows_produced=rows_before)
                )

    def finished_read_units(self) -> List[FinishedReadUnit]:
        return list(self._finished_read_units)

    def _apply_after_read_filter(self, table: pa.Table) -> pa.Table:
        if self._after_read_filter is not None:
            table = ArrowBlockAccessor(table).filter(self._after_read_filter)
        if self._output_columns is not None:
            table = table.select(self._output_columns)
        return table

    def _record_batches_by_file(
        self, input_split: FileManifest, *, limit: Optional[int]
    ) -> Iterator[Tuple[Optional["FileScanTask"], Iterator[pa.RecordBatch]]]:
        """Yield each file's scan task with its record batches.

        With ``read_file_tasks_sequentially`` off, one call reads every file and
        the task is ``None``; a synthesized column needs the file of each batch,
        so it turns that off.
        """
        from ray.data.context import DataContext

        if limit is not None and limit <= 0:
            return
        tasks = list(scan_tasks_from_manifest(manifest=input_split))
        if not tasks:
            return
        sequential = (
            DataContext.get_current().iceberg_config.read_file_tasks_sequentially
        )
        if not sequential and not self._synthesized_columns:
            # One call reads a delete file shared by several files once, but
            # holds every file's batches. A list, since PyIceberg iterates twice.
            yield None, self._scan(limit=limit).to_record_batches(tasks)
            return
        rows_read = 0

        def count_rows(
            record_batches: Iterator[pa.RecordBatch],
        ) -> Iterator[pa.RecordBatch]:
            nonlocal rows_read
            for record_batch in record_batches:
                rows_read += record_batch.num_rows
                yield record_batch

        for task in tasks:
            remaining = None if limit is None else limit - rows_read
            if remaining is not None and remaining <= 0:
                return
            yield task, count_rows(
                self._scan(limit=remaining).to_record_batches([task])
            )


def _whole_file_unit(task: "FileScanTask") -> ReadUnit:
    """The read unit of a data file, which is always read whole.

    It is the file's only piece, so it takes the id a Parquet file's first row
    group has: the id a checkpoint keys a partly done piece's row mask on.
    """
    path = task.file.file_path
    if task.file.record_count < 0:
        raise ValueError(
            f"The Iceberg data file {path!r} doesn't record its row count, which "
            "a generated ID column needs."
        )
    return ReadUnit(
        id=_row_group_unit_id(path, 0),
        source=path,
        index=0,
        count=1,
        num_rows=task.file.record_count,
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


def _without_counted_from_deletes(
    manifest: FileManifest, io: "FileIO", row_match: RowMatchCheck, limit: Optional[int]
) -> Tuple[FileManifest, int]:
    """``manifest`` without the files counted from their deletes, and their rows.

    Counting stops once ``limit`` rows are counted; the rest stay in the
    manifest.
    """
    tasks = list(scan_tasks_from_manifest(manifest=manifest))
    delete_files = _DeleteFiles(io=io, tasks=tasks)
    keep = []
    live_rows = 0
    for task in tasks:
        rows = None
        if limit is None or live_rows < limit:
            rows = _live_rows_from_deletes(
                task=task, delete_files=delete_files, row_match=row_match
            )
        delete_files.release(task)
        keep.append(rows is None)
        live_rows += rows or 0
    block = manifest.as_block()
    assert isinstance(block, pa.Table)
    return FileManifest(block.filter(pa.array(keep, pa.bool_()))), live_rows


def _live_rows_from_deletes(
    task: "FileScanTask", delete_files: "_DeleteFiles", row_match: RowMatchCheck
) -> Optional[int]:
    """The rows of ``task``'s file that its deletes leave, without opening it.

    ``None`` if the filter may drop a row of the file, or its deletes aren't
    Parquet position delete files or a single deletion vector.
    """
    from pyiceberg.manifest import DataFileContent, FileFormat

    data_file = task.file
    deletes = task.delete_files
    if (
        not deletes
        or not row_match.every_row_matches_before_deletes(task)
        or any(d.content != DataFileContent.POSITION_DELETES for d in deletes)
    ):
        return None
    formats = {d.file_format for d in deletes}
    if formats == {FileFormat.PARQUET}:
        positions = np.unique(
            np.concatenate(
                [
                    delete_files.positions(
                        delete_path=d.file_path, data_path=data_file.file_path
                    )
                    for d in deletes
                ]
            )
        )
        # PyIceberg skips positions past the file's end.
        deleted = np.count_nonzero(
            (positions >= 0) & (positions < data_file.record_count)
        )
    elif formats == {FileFormat.PUFFIN} and len(deletes) == 1:
        (puffin,) = deletes
        deleted = delete_files.cardinality(
            puffin_path=puffin.file_path, data_path=data_file.file_path
        )
    else:
        return None
    return data_file.record_count - int(deleted)


class _DeleteFiles:
    """A read task's delete files for ``count()``, each read at most once.

    A read keeps only the task's files, and is dropped after the last file that
    names it, so this holds about what reading file by file would.
    """

    def __init__(self, io: "FileIO", tasks: List["FileScanTask"]):
        self._io = io
        self._data_paths = [task.file.file_path for task in tasks]
        self._uses = Counter(d.file_path for task in tasks for d in task.delete_files)
        # Parquet delete file path -> data file path -> the positions it names.
        self._positions: Dict[str, Dict[str, np.ndarray]] = {}
        # Puffin file path -> data file path -> its deletion vector's cardinality.
        self._cardinalities: Dict[str, Dict[str, int]] = {}

    def positions(self, delete_path: str, data_path: str) -> np.ndarray:
        """The positions a Parquet position delete file names for ``data_path``."""
        if delete_path not in self._positions:
            self._positions[delete_path] = _deleted_positions(
                io=self._io, delete_path=delete_path, data_paths=self._data_paths
            )
        return self._positions[delete_path].get(data_path, np.empty(0, np.int64))

    def cardinality(self, puffin_path: str, data_path: str) -> int:
        """How many rows the Puffin file's deletion vector for ``data_path`` deletes.

        0 if no vector names the file.
        """
        if puffin_path not in self._cardinalities:
            self._cardinalities[puffin_path] = _deletion_vector_cardinalities(
                io=self._io, puffin_path=puffin_path
            )
        return self._cardinalities[puffin_path].get(data_path, 0)

    def release(self, task: "FileScanTask") -> None:
        """Drops each delete file ``task`` was the last file to need."""
        for delete in task.delete_files:
            self._uses[delete.file_path] -= 1
            if not self._uses[delete.file_path]:
                self._positions.pop(delete.file_path, None)
                self._cardinalities.pop(delete.file_path, None)


def _deleted_positions(
    io: "FileIO", delete_path: str, data_paths: List[str]
) -> Dict[str, np.ndarray]:
    """The positions a Parquet position delete file names for each of ``data_paths``.

    Reads only ``file_path`` and ``pos``, and skips row groups whose
    ``file_path`` statistics exclude every file.
    """
    import pyarrow.compute as pc
    import pyarrow.dataset as ds

    with io.new_input(delete_path).open() as file:
        table = (
            ds.ParquetFileFormat()
            .make_fragment(file)
            .to_table(
                columns=["file_path", "pos"],
                filter=pc.field("file_path").isin(data_paths),
            )
        )
    raise_on_pickle_object_columns(table)
    grouped = table.group_by("file_path").aggregate([("pos", "list")])
    return {
        path: np.asarray(positions.values)
        for path, positions in zip(
            grouped.column("file_path").to_pylist(), grouped.column("pos_list")
        )
    }


class _DeletionVectorBlob(StrEnum):
    """Names from https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type."""

    TYPE = "deletion-vector-v1"
    CARDINALITY = "cardinality"
    REFERENCED_DATA_FILE = "referenced-data-file"


def _deletion_vector_cardinalities(io: "FileIO", puffin_path: str) -> Dict[str, int]:
    """Each deletion vector's data file and cardinality, from the Puffin footer.

    Without listing positions. Both properties are required by the spec.
    """
    from pyiceberg.table.puffin import PuffinFile

    with io.new_input(puffin_path).open() as file:
        footer = PuffinFile(file.read()).footer
    cardinalities: Dict[str, int] = {}
    for blob in footer.blobs:
        if blob.type == _DeletionVectorBlob.TYPE:
            data_path = blob.properties[_DeletionVectorBlob.REFERENCED_DATA_FILE]
            cardinalities[data_path] = int(
                blob.properties[_DeletionVectorBlob.CARDINALITY]
            )
    return cardinalities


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
        schema: The read's Arrow schema, with exactly ``fields``.

    Returns:
        A manifest of the files left to read, and the stand-in rows of the
        others, ``None`` if there are none.
    """
    values: Dict[str, List[Any]] = {field.name: [] for field in fields}
    keep = []
    for task in scan_tasks_from_manifest(manifest=manifest):
        stats = _min_max_nulls_from_bounds(task=task, fields=fields)
        keep.append(stats is None)
        for name, field_stats in (stats or {}).items():
            values[name].extend(field_stats.stand_in_values())
    block = manifest.as_block()
    assert isinstance(block, pa.Table)
    remaining = FileManifest(block.filter(pa.array(keep, pa.bool_())))
    if not values[fields[0].name]:
        return remaining, None
    # The read's schema, so the block keeps ``not null`` and field metadata.
    stand_ins = pa.Table.from_arrays(
        [
            pa.array(values[field.name], type=schema.field(field.name).type)
            for field in fields
        ],
        schema=schema,
    )
    return remaining, stand_ins


def _min_max_nulls_from_bounds(
    task: "FileScanTask", fields: Sequence["NestedField"]
) -> Optional[Dict[str, MinMaxNulls]]:
    """The min, max and nulls of each field in the file, from its bounds.

    Empty if the file has no rows. ``None`` if the file isn't Parquet, the read
    could drop rows (delete files, a residual filter) or a field's null count or
    bounds are missing or may not be exact.
    """
    from pyiceberg.conversions import from_bytes
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.manifest import FileFormat
    from pyiceberg.types import DoubleType, FloatType

    data_file = task.file
    # Parquet bounds come from exact footer statistics; ORC writers round
    # timestamp bounds to milliseconds.
    if (
        data_file.file_format != FileFormat.PARQUET
        or task.delete_files
        or not isinstance(task.residual, AlwaysTrue)
    ):
        return None
    if data_file.record_count == 0:
        return {}
    result = {}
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
        result[field.name] = MinMaxNulls(min=lo, max=hi, has_nulls=nulls > 0)
    return result
