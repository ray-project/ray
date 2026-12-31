"""Row IDs that Ray Data generates for ``CheckpointConfig(generated_id_column=...)``.

A generated ID names where a row lives in its Parquet file: the file, the row
group, and the row's position in that row group. Ray Data stamps it on every
row with :class:`GeneratedIdColumn`, a synthesized column the V2 Parquet
reader appends to each batch, so checkpointing works without a unique ID
column in the input.

The ID is a struct whose path and row-group fields are constant within a row
group, so they are dictionary-encoded and cost almost nothing per row. Its
field names, order and types are the checkpoint format: changing them would
make existing checkpoints unreadable.
"""

import posixpath
from dataclasses import dataclass, field
from typing import Dict, Iterator, List, Mapping, Union

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ray.data._internal.datasource_v2.formats.parquet.parquet_file_chunking_utils import (
    _row_group_unit_id,
)
from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
    ReadUnitPosition,
    SynthesizedColumn,
)
from ray.util.annotations import DeveloperAPI

PATH_PREFIX_FIELD = "path_prefix"
FILE_NAME_FIELD = "file_name"
FRAGMENT_FIELD = "fragment"
NUM_FRAGMENTS_FIELD = "num_fragments"
NUM_ROWS_FIELD = "num_rows"
ROW_ID_FIELD = "row_id"

GENERATED_ID_COLUMN_FIELDS = {
    # Directory and base name of the source file.
    PATH_PREFIX_FIELD: pa.dictionary(pa.int32(), pa.string()),
    FILE_NAME_FIELD: pa.dictionary(pa.int32(), pa.string()),
    # Index of the row group in the file, and the file's row group count.
    FRAGMENT_FIELD: pa.dictionary(pa.int32(), pa.int32()),
    NUM_FRAGMENTS_FIELD: pa.dictionary(pa.int32(), pa.int32()),
    # Rows in the row group as stored on disk.
    NUM_ROWS_FIELD: pa.dictionary(pa.int32(), pa.int32()),
    # Position of the row among the rows the reader produced from its row
    # group, counted after any pushed-down filter.
    ROW_ID_FIELD: pa.int32(),
}

GENERATED_ID_COLUMN_TYPE = pa.struct(
    [
        pa.field(name, dtype, nullable=False)
        for name, dtype in GENERATED_ID_COLUMN_FIELDS.items()
    ]
)


def _build_generated_ids(
    path: str,
    row_group_index: int,
    num_row_groups: int,
    row_group_num_rows: int,
    rows_before: int,
    num_rows: int,
) -> pa.StructArray:
    """Build the generated IDs of ``num_rows`` consecutive rows of one row group.

    Args:
        path: Path of the source file.
        row_group_index: Index of the row group in the file.
        num_row_groups: Number of row groups in the file.
        row_group_num_rows: Rows in the row group as stored on disk.
        rows_before: Rows the reader already produced from this row group;
            the first row gets ``row_id == rows_before``.
        num_rows: Number of IDs to build.

    Returns:
        A struct array of type ``GENERATED_ID_COLUMN_TYPE`` with ``num_rows``
        entries.
    """
    # Readers of the ID rejoin these with ``posixpath.join``; that must give
    # back the exact source path, which holds for any separator.
    constants = {
        PATH_PREFIX_FIELD: (posixpath.dirname(path), pa.string()),
        FILE_NAME_FIELD: (posixpath.basename(path), pa.string()),
        FRAGMENT_FIELD: (row_group_index, pa.int32()),
        NUM_FRAGMENTS_FIELD: (num_row_groups, pa.int32()),
        NUM_ROWS_FIELD: (row_group_num_rows, pa.int32()),
    }
    # A one-entry dictionary indexed by zeros encodes a constant column
    # without materializing ``num_rows`` copies of the value.
    zeros = np.zeros(num_rows, dtype=np.int32)
    arrays = [
        pa.DictionaryArray.from_arrays(zeros, pa.array([value], type=value_type))
        for value, value_type in constants.values()
    ]
    arrays.append(
        pa.array(np.arange(rows_before, rows_before + num_rows), type=pa.int32())
    )
    return pa.StructArray.from_arrays(arrays, fields=list(GENERATED_ID_COLUMN_TYPE))


@DeveloperAPI
@dataclass
class GeneratedIdColumn(SynthesizedColumn):
    """The row ID column behind ``CheckpointConfig(generated_id_column=...)``.

    Needs read unit boundaries: every batch must come from a single row
    group so its rows can be numbered within that row group.

    Attributes:
        name: Name of the generated column.
    """

    name: str
    type = GENERATED_ID_COLUMN_TYPE
    requires_read_unit_boundaries = True

    def compute(self, position: ReadUnitPosition, num_rows: int) -> pa.Array:
        unit = position.unit
        if unit.id == unit.source or unit.count is None or unit.num_rows is None:
            # A whole-file unit can't say which row group a row came from, so
            # IDs built from it wouldn't match the row-group IDs checkpoints
            # are keyed on. Parquet reads list files by footer and always get
            # row-group units; fail loudly rather than write wrong IDs.
            raise ValueError(
                f"`generated_id_column` needs each row group of {unit.source!r} "
                "read on its own, but the file was read as a single unit. "
                "Generated row IDs are supported only for Parquet reads listed "
                "by footer on the V2 datasource path."
            )
        return _build_generated_ids(
            path=unit.source,
            row_group_index=unit.index,
            num_row_groups=unit.count,
            row_group_num_rows=unit.num_rows,
            rows_before=position.rows_before,
            num_rows=num_rows,
        )


@DeveloperAPI
@dataclass(frozen=True)
class GeneratedIdCheckpoint:
    """What a generated-ID checkpoint says is already done, in read-unit terms.

    Kept in Arrow, so it stays compact on the driver and cheap to send to
    the tasks that use it.

    Attributes:
        done_unit_ids: String array of read unit ids whose rows are all
            committed: a file's path when all its row groups are done,
            otherwise ``"<path>#rg<N>"`` for each done row group. Listing
            drops these units before reading.
        partial_masks: One row per row group with only some rows committed:
            its read unit id (``unit_id``) and a boolean mask indexed by
            ``row_id`` (``partial_mask``; ``True`` means committed). The
            rows it marks are dropped after the read.
    """

    done_unit_ids: pa.Array = field(
        default_factory=lambda: pa.array([], type=pa.string())
    )
    partial_masks: pa.Table = field(
        default_factory=lambda: _COMPACTED_CHECKPOINT_SCHEMA.empty_table()
    )


# One row per done or partly done read unit, built by ``_compact_file_ids``.
# ``partial_mask`` is null when every row of the unit is committed.
_COMPACTED_CHECKPOINT_SCHEMA = pa.schema(
    [
        ("unit_id", pa.string()),
        ("partial_mask", pa.list_(pa.bool_())),
    ]
)


def _id_field(
    ids: Union[pa.Array, pa.ChunkedArray], name: str, value_type: pa.DataType
) -> np.ndarray:
    # Fields are looked up by name: the struct's field order isn't guaranteed
    # to survive a Parquet round trip.
    values = pc.cast(pc.struct_field(ids, name), value_type)
    return values.to_numpy(zero_copy_only=False)


def _compact_file_ids(ids: Union[pa.Array, pa.ChunkedArray]) -> pa.Table:
    """Compact the committed generated IDs of one file into read units.

    Each row group with committed rows is either done (all its on-disk rows
    are committed) or partial, in which case its committed ``row_id`` values
    become a boolean mask. When every row group is done, the whole file is a
    single done unit. Duplicate IDs, from rows written more than once, are
    counted once.

    Args:
        ids: Generated IDs that all name the same file.

    Returns:
        A table with ``_COMPACTED_CHECKPOINT_SCHEMA``: one row per done or
        partly done read unit.
    """
    if len(ids) == 0:
        return _COMPACTED_CHECKPOINT_SCHEMA.empty_table()
    # All IDs passed to _compact_file_ids belong to the same file, so slicing
    # the first element is sufficient to extract the shared path_prefix,
    # file_name, and num_row_groups metadata.
    first_id = ids.slice(0, 1)
    path_prefix = _id_field(first_id, PATH_PREFIX_FIELD, pa.string())[0]
    file_name = _id_field(first_id, FILE_NAME_FIELD, pa.string())[0]
    path = posixpath.join(path_prefix, file_name)
    num_row_groups = int(_id_field(first_id, NUM_FRAGMENTS_FIELD, pa.int32())[0])
    row_groups = _id_field(ids, FRAGMENT_FIELD, pa.int32())
    row_group_sizes = _id_field(ids, NUM_ROWS_FIELD, pa.int32())
    row_ids = _id_field(ids, ROW_ID_FIELD, pa.int32())

    if len(row_groups) > 1 and np.any(row_groups[1:] < row_groups[:-1]):
        order = np.argsort(row_groups, kind="stable")
        row_groups = row_groups[order]
        row_group_sizes = row_group_sizes[order]
        row_ids = row_ids[order]

    split_points = np.flatnonzero(row_groups[1:] != row_groups[:-1]) + 1
    starts = np.concatenate(([0], split_points))
    ends = np.concatenate((split_points, [len(row_groups)]))

    done_row_groups: List[int] = []
    partial_row_groups: List[int] = []
    partial_masks: List[np.ndarray] = []
    for start, end in zip(starts.tolist(), ends.tolist()):
        row_group = int(row_groups[start])
        size = int(row_group_sizes[start])
        group_row_ids = row_ids[start:end]
        # Only IDs inside the row group count; anything else must never mark
        # rows done.
        valid_ids = group_row_ids[(group_row_ids >= 0) & (group_row_ids < size)]
        mask = np.zeros(max(size, 0), dtype=bool)
        mask[valid_ids] = True
        if len(valid_ids) >= size and mask.all():
            done_row_groups.append(row_group)
        else:
            partial_row_groups.append(row_group)
            partial_masks.append(mask)

    if len(done_row_groups) == num_row_groups:
        unit_ids = [path]
    else:
        unit_ids = [
            _row_group_unit_id(path, row_group)
            for row_group in done_row_groups + partial_row_groups
        ]
    # Done units come first with a null mask. Masks stay numpy: no per-row
    # Python bools.
    num_done = len(unit_ids) - len(partial_masks)
    mask_lengths = [0] * num_done + [len(mask) for mask in partial_masks]
    offsets = np.concatenate([[0], np.cumsum(mask_lengths)]).astype(np.int32)
    values = np.concatenate(partial_masks) if partial_masks else np.array([], bool)
    masks = pa.ListArray.from_arrays(
        pa.array(offsets),
        pa.array(values, type=pa.bool_()),
        mask=pa.array([True] * num_done + [False] * len(partial_masks)),
    )
    return pa.Table.from_arrays(
        [pa.array(unit_ids, type=pa.string()), masks],
        schema=_COMPACTED_CHECKPOINT_SCHEMA,
    )


def _checkpoint_from_compacted(compacted: pa.Table) -> GeneratedIdCheckpoint:
    """Turn compacted read-unit rows into done unit ids and partial masks.

    Args:
        compacted: Rows with ``_COMPACTED_CHECKPOINT_SCHEMA``.

    Returns:
        The checkpoint, in read-unit terms.
    """
    is_done = pc.is_null(compacted["partial_mask"])
    done_unit_ids = pc.filter(compacted["unit_id"], is_done).combine_chunks()
    partial_masks = compacted.filter(pc.invert(is_done)).combine_chunks()
    return GeneratedIdCheckpoint(done_unit_ids, partial_masks)


def _partial_mask_lookup(partial_masks: pa.Table) -> Dict[str, np.ndarray]:
    """Index :attr:`GeneratedIdCheckpoint.partial_masks` by read unit id.

    Each mask is a slice of the flattened bool values, so no per-row Python
    bools are built. Only row groups in flight when a job stopped are partly
    done, so there are few of them.
    """
    masks = partial_masks["partial_mask"].combine_chunks()
    offsets = masks.offsets.to_numpy()
    values = masks.values.to_numpy(zero_copy_only=False)
    return {
        unit_id: values[offsets[i] : offsets[i + 1]]
        for i, unit_id in enumerate(partial_masks["unit_id"].to_pylist())
    }


def _row_group_indices(*fields: pa.Array) -> Iterator[Union[slice, np.ndarray]]:
    """Yield positions with the same file and row group within one chunk."""
    size = len(fields[0])
    keys = []
    for column in fields:
        # Dictionary codes are local to the chunk. The reader normally
        # produces one-entry dictionaries, so no row comparisons are needed.
        if not pa.types.is_dictionary(column.type):
            column = pc.dictionary_encode(column)
        if column.dictionary.null_count:
            raise ValueError("Generated ID dictionary contains null values")
        if len(column.dictionary) > 1:
            keys.append(column.indices.to_numpy())

    if not keys:
        yield slice(0, size)
        return

    def boundaries(codes):
        changed = np.zeros(size - 1, dtype=bool)
        for key in codes:
            changed |= key[1:] != key[:-1]
        return changed

    # A file change can reset the row group number. Process contiguous
    # runs as slices even when their codes go backwards. Only regroup many
    # short runs, where a Python mask lookup per run can dominate the sort.
    # Allow at least 64 boundaries, then one per 1024 rows on larger chunks.
    changed = boundaries(keys)
    order = None
    if np.count_nonzero(changed) > max(64, size // 1024) and any(
        np.any(key[1:] < key[:-1]) for key in keys
    ):
        order = np.lexsort(keys)
        changed = boundaries(key[order] for key in keys)

    start = 0
    for end in np.append(np.flatnonzero(changed) + 1, size):
        yield slice(start, end) if order is None else order[start:end]
        start = end


def _drop_committed_rows(
    table: pa.Table, id_column: str, partial_masks: Mapping[str, np.ndarray]
) -> pa.Table:
    """Drop the rows that the checkpoint's partial masks mark as committed.

    Each row's generated ID names its file, row group and ``row_id``, so the
    row group's mask (from :func:`_partial_mask_lookup`) says whether the row
    is already committed. A table can hold rows of several row groups.
    Rows past the end of a mask are kept. Generated IDs and the fields used
    for matching must be non-null.

    Args:
        table: Rows with a generated ID column.
        id_column: Name of the generated ID column.
        partial_masks: Masks of partly done row groups, keyed by read unit id.

    Returns:
        ``table`` without the committed rows.
    """
    if not partial_masks or table.num_rows == 0:
        return table
    drop = None
    offset = 0
    for ids in table[id_column].iterchunks():
        if len(ids) == 0:
            continue
        start = offset
        offset += len(ids)
        prefixes = ids.field(PATH_PREFIX_FIELD)
        names = ids.field(FILE_NAME_FIELD)
        groups = ids.field(FRAGMENT_FIELD)
        rows = ids.field(ROW_ID_FIELD)
        # StructArray.field() does not propagate the parent validity bitmap.
        # Never use a null ID's backing values to discard an uncommitted row.
        if ids.null_count or any(
            field.null_count for field in (prefixes, names, groups, rows)
        ):
            raise ValueError("Generated ID or one of its required fields is null")

        row_ids = rows.to_numpy()
        for indices in _row_group_indices(prefixes, names, groups):
            first = int(indices.start if isinstance(indices, slice) else indices[0])
            path = posixpath.join(prefixes[first].as_py(), names[first].as_py())
            group = groups[first].as_py()
            mask = partial_masks.get(_row_group_unit_id(path, group))
            if mask is None or len(mask) == 0:
                continue

            if drop is None:
                drop = np.zeros(table.num_rows, dtype=bool)
            chunk_drop = drop[start:offset]
            positions = row_ids[indices]
            covered = (positions >= 0) & (positions < len(mask))
            if covered.all():
                chunk_drop[indices] = mask[positions]
            else:
                selected = np.zeros(len(positions), dtype=bool)
                selected[covered] = mask[positions[covered]]
                chunk_drop[indices] = selected
    if drop is None or not drop.any():
        return table
    return table.filter(pa.array(~drop))
