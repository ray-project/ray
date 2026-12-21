"""Unit tests for compacting committed generated IDs into what a resumed job
can skip: done read units and row masks of partly done row groups."""

from typing import Iterable, List, Sequence, Tuple

import numpy as np
import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.interfaces.read_units import (
    FinishedReadUnit,
    ReadUnit,
)
from ray.data.checkpoint.checkpoint_filter import _add_file_key_columns
from ray.data.checkpoint.generated_id import (
    _COMPACTED_CHECKPOINT_SCHEMA,
    FILE_NAME_FIELD,
    GENERATED_ID_COLUMN_TYPE,
    PATH_PREFIX_FIELD,
    GeneratedIdCheckpoint,
    _build_generated_ids,
    _checkpoint_from_compacted,
    _compact_file_ids,
    _count_records,
    _drop_committed_rows,
    _partial_mask_lookup,
)

PATH = "bucket/dir/a.parquet"
NUM_ROW_GROUPS = 3
ROW_GROUP_SIZE = 4


def _ids(
    path: str,
    committed_rows_by_row_group: Iterable[Tuple[int, Sequence[int]]],
    num_row_groups: int = NUM_ROW_GROUPS,
) -> pa.ChunkedArray:
    """Generated IDs of the committed ``(row_group, [row_ids])`` pairs."""
    arrays: List[pa.Array] = []
    for row_group, row_ids in committed_rows_by_row_group:
        for row_id in row_ids:
            arrays.append(
                _build_generated_ids(
                    path,
                    row_group_index=row_group,
                    num_row_groups=num_row_groups,
                    row_group_num_rows=ROW_GROUP_SIZE,
                    rows_before=row_id,
                    num_rows=1,
                )
            )
    return pa.chunked_array(arrays)


def _compact(*files: pa.ChunkedArray) -> pa.Table:
    return pa.concat_tables([_compact_file_ids(ids) for ids in files])


def test_compact_marks_done_and_partial_row_groups():
    compacted = _compact_file_ids(_ids(PATH, [(0, [0, 1, 2, 3]), (2, [1, 3])]))

    assert compacted.schema == _COMPACTED_CHECKPOINT_SCHEMA
    assert compacted.to_pylist() == [
        {"unit_id": f"{PATH}#rg0", "partial_mask": None},
        {"unit_id": f"{PATH}#rg2", "partial_mask": [False, True, False, True]},
    ]


def test_compact_names_whole_file_when_all_row_groups_done():
    every_row = list(range(ROW_GROUP_SIZE))
    compacted = _compact_file_ids(
        _ids(PATH, [(g, every_row) for g in range(NUM_ROW_GROUPS)])
    )

    assert compacted.to_pylist() == [{"unit_id": PATH, "partial_mask": None}]


def test_compact_counts_duplicate_ids_once():
    """A row written twice must not make a partly done row group look done."""
    compacted = _compact_file_ids(_ids(PATH, [(1, [0, 0, 1, 1])]))

    assert compacted.to_pylist() == [
        {"unit_id": f"{PATH}#rg1", "partial_mask": [True, True, False, False]}
    ]


def test_compact_ignores_row_ids_outside_the_row_group():
    """Out-of-range IDs must never make a row group look done."""
    compacted = _compact_file_ids(_ids(PATH, [(0, [-1, 0, 1, 7])]))

    assert compacted.to_pylist() == [
        {"unit_id": f"{PATH}#rg0", "partial_mask": [True, True, False, False]}
    ]


def _unit(row_group: int) -> ReadUnit:
    return ReadUnit(
        id=f"{PATH}#rg{row_group}",
        source=PATH,
        index=row_group,
        count=NUM_ROW_GROUPS,
        num_rows=ROW_GROUP_SIZE,
    )


def _with_count_records(
    ids: pa.ChunkedArray, rows_by_row_group: Iterable[Tuple[int, int]]
) -> pa.ChunkedArray:
    """``ids`` plus a count record per ``(row_group, rows the reader produced)``."""
    records = _count_records(
        [
            FinishedReadUnit(unit=_unit(row_group), num_rows_produced=rows)
            for row_group, rows in rows_by_row_group
        ]
    )
    return pa.chunked_array([*ids.chunks, records], type=GENERATED_ID_COLUMN_TYPE)


def test_count_records_only_for_units_left_short():
    """A unit that produced every stored row needs no record."""
    records = _count_records(
        [
            FinishedReadUnit(unit=_unit(0), num_rows_produced=ROW_GROUP_SIZE),
            FinishedReadUnit(unit=_unit(1), num_rows_produced=2),
            FinishedReadUnit(unit=_unit(2), num_rows_produced=0),
        ]
    )

    assert records.type == GENERATED_ID_COLUMN_TYPE
    assert [(r["fragment"], r["row_id"]) for r in records.to_pylist()] == [
        (1, -3),
        (2, -1),
    ]


def test_compact_count_record_finishes_a_row_group_left_short():
    """A filter kept 2 of row group 0's 4 rows and none of row group 1's."""
    committed = _ids(PATH, [(0, [0, 1]), (2, [0, 1])])

    compacted = _compact_file_ids(_with_count_records(committed, [(0, 2), (1, 0)]))

    assert compacted.to_pylist() == [
        {"unit_id": f"{PATH}#rg0", "partial_mask": None},
        {"unit_id": f"{PATH}#rg1", "partial_mask": None},
        {"unit_id": f"{PATH}#rg2", "partial_mask": [True, True, False, False]},
    ]


def test_compact_names_whole_file_when_count_records_finish_it():
    committed = _ids(PATH, [(0, [0, 1, 2, 3]), (1, [0])])

    compacted = _compact_file_ids(_with_count_records(committed, [(1, 1), (2, 0)]))

    assert compacted.to_pylist() == [{"unit_id": PATH, "partial_mask": None}]


def test_compact_count_record_waits_for_its_rows():
    """The reader produced 3 rows but only 1 is committed; a row group with a
    record and no committed row is left out."""
    committed = _ids(PATH, [(0, [1])])

    compacted = _compact_file_ids(_with_count_records(committed, [(0, 3), (1, 2)]))

    assert compacted.to_pylist() == [
        {"unit_id": f"{PATH}#rg0", "partial_mask": [False, True, False]}
    ]


@pytest.mark.parametrize(
    "counts", [[(0, 1), (0, 2)], [(0, 1)]], ids=["disagree", "row_past_the_count"]
)
def test_compact_ignores_a_count_record_it_cannot_trust(counts):
    committed = _ids(PATH, [(0, [0, 1])])

    compacted = _compact_file_ids(_with_count_records(committed, counts))

    assert compacted.to_pylist() == [
        {"unit_id": f"{PATH}#rg0", "partial_mask": [True, True, False, False]}
    ]


def test_compact_empty_ids():
    compacted = _compact_file_ids(pa.array([], type=GENERATED_ID_COLUMN_TYPE))

    assert len(compacted) == 0
    assert compacted.schema == _COMPACTED_CHECKPOINT_SCHEMA


def test_compact_handles_unsorted_and_interleaved_row_groups():
    """Row groups committed out of order or across interleaved chunks must
    still be compacted in sorted row-group order inside done and partial sets."""
    compacted = _compact_file_ids(
        _ids(
            PATH,
            [(2, [1]), (0, [2, 3]), (1, [0, 1]), (2, [3]), (0, [0, 1])],
        )
    )

    assert compacted.to_pylist() == [
        {"unit_id": f"{PATH}#rg0", "partial_mask": None},
        {"unit_id": f"{PATH}#rg1", "partial_mask": [True, True, False, False]},
        {"unit_id": f"{PATH}#rg2", "partial_mask": [False, True, False, True]},
    ]


def test_file_key_columns_use_64_bit_offsets():
    """The grouping keys must be ``large_string``, not ``string``.

    They repeat a file's directory and name on every committed row, and the
    group-by joins each shuffle partition's chunks into one array. A
    ``string`` array holds at most 2 GiB, so a partition with tens of millions
    of committed rows failed with ``ArrowInvalid: offset overflow while
    concatenating arrays``. Proving that takes over 2 GiB of keys, so this
    checks the type that prevents it.
    """
    ids = _ids(PATH, [(0, [0, 1]), (1, [2])])

    keyed = _add_file_key_columns(pa.table({"generated_id": ids}), "generated_id")

    assert keyed.schema.field(PATH_PREFIX_FIELD).type == pa.large_string()
    assert keyed.schema.field(FILE_NAME_FIELD).type == pa.large_string()
    assert keyed[PATH_PREFIX_FIELD].to_pylist() == ["bucket/dir"] * 3
    assert keyed[FILE_NAME_FIELD].to_pylist() == ["a.parquet"] * 3
    assert keyed["generated_id"].equals(ids)


def test_checkpoint_names_whole_file_when_all_row_groups_done():
    every_row = list(range(ROW_GROUP_SIZE))
    compacted = _compact(_ids(PATH, [(g, every_row) for g in range(NUM_ROW_GROUPS)]))

    checkpoint = _checkpoint_from_compacted(compacted)

    assert checkpoint.done_unit_ids.to_pylist() == [PATH]
    assert checkpoint.partial_masks.num_rows == 0


def test_checkpoint_names_done_row_groups_and_partial_masks():
    other = "bucket/dir/b.parquet"
    compacted = _compact(
        _ids(PATH, [(0, [0, 1, 2, 3]), (1, [2])]),
        _ids(other, [(2, [0, 1, 2, 3])]),
    )

    checkpoint = _checkpoint_from_compacted(compacted)

    assert set(checkpoint.done_unit_ids.to_pylist()) == {
        f"{PATH}#rg0",
        f"{other}#rg2",
    }
    assert checkpoint.partial_masks.schema == _COMPACTED_CHECKPOINT_SCHEMA
    assert checkpoint.partial_masks.to_pylist() == [
        {"unit_id": f"{PATH}#rg1", "partial_mask": [False, False, True, False]}
    ]


def test_empty_checkpoint_skips_nothing():
    checkpoint = GeneratedIdCheckpoint()

    assert len(checkpoint.done_unit_ids) == 0
    assert checkpoint.partial_masks.num_rows == 0
    assert checkpoint.partial_masks.schema == _COMPACTED_CHECKPOINT_SCHEMA


@pytest.mark.parametrize(
    "path",
    ["a.parquet", "/abs/dir/a.parquet", "C:\\data\\a.parquet"],
    ids=["no_directory", "absolute", "backslashes"],
)
def test_compacted_path_matches_the_source_path(path):
    """IDs split a path into directory and name; joining them back must give
    the exact path the reader used, or listing would never match it."""
    every_row = list(range(ROW_GROUP_SIZE))
    compacted = _compact(_ids(path, [(0, every_row)], num_row_groups=1))

    assert _checkpoint_from_compacted(compacted).done_unit_ids.to_pylist() == [path]


def test_partial_mask_lookup_indexes_masks_by_unit_id():
    """Masks come back as numpy arrays, also across table chunks."""
    other = "bucket/dir/b.parquet"
    checkpoint = _checkpoint_from_compacted(
        _compact(_ids(PATH, [(1, [2])]), _ids(other, [(0, [0, 3])]))
    )

    lookup = _partial_mask_lookup(checkpoint.partial_masks)

    assert set(lookup) == {f"{PATH}#rg1", f"{other}#rg0"}
    np.testing.assert_array_equal(lookup[f"{PATH}#rg1"], [False, False, True, False])
    np.testing.assert_array_equal(lookup[f"{other}#rg0"], [True, False, False, True])


def _rows(
    path: str,
    row_group: int,
    row_ids: Sequence[int],
    num_row_groups: int = NUM_ROW_GROUPS,
) -> pa.Table:
    """A table of rows from one row group: a value column plus their IDs."""
    ids = pa.chunked_array(
        [
            _build_generated_ids(
                path,
                row_group_index=row_group,
                num_row_groups=num_row_groups,
                row_group_num_rows=ROW_GROUP_SIZE,
                rows_before=row_id,
                num_rows=1,
            )
            for row_id in row_ids
        ]
    )
    values = [f"{path}:{row_group}:{row_id}" for row_id in row_ids]
    return pa.table({"value": values, "generated_id": ids})


def test_drop_committed_rows_uses_each_row_groups_mask():
    """A block can mix row groups and files; each row is checked against the
    mask of its own row group."""
    other = "bucket/dir/b.parquet"
    table = pa.concat_tables(
        [
            _rows(PATH, 0, [0, 1, 2, 3]),
            _rows(PATH, 1, [0, 1, 2, 3]),
            _rows(other, 1, [0, 1, 2, 3]),
        ]
    )
    masks = {
        f"{PATH}#rg1": np.array([True, False, True, False]),
        f"{other}#rg1": np.array([False, False, False, True]),
    }

    kept = _drop_committed_rows(table, "generated_id", masks)

    expected = pa.concat_tables(
        [
            _rows(PATH, 0, [0, 1, 2, 3]),
            _rows(PATH, 1, [1, 3]),
            _rows(other, 1, [0, 1, 2]),
        ]
    )
    assert kept.equals(expected)


def test_drop_committed_rows_keeps_rows_outside_the_mask():
    """Rows past the end of a mask, or with a negative row_id, are kept: a
    bad id must never drop a row that isn't committed."""
    table = _rows(PATH, 2, [-1, 0, 1, 2, 3])

    kept = _drop_committed_rows(
        table, "generated_id", {f"{PATH}#rg2": np.array([True, False, True])}
    )

    assert kept.equals(_rows(PATH, 2, [-1, 1, 3]))


@pytest.mark.parametrize(
    "masks",
    [{}, {"bucket/dir/other.parquet#rg0": np.ones(ROW_GROUP_SIZE, dtype=bool)}],
    ids=["no_masks", "other_row_group"],
)
def test_drop_committed_rows_without_a_matching_mask_keeps_everything(masks):
    table = _rows(PATH, 0, [0, 1, 2, 3])

    assert _drop_committed_rows(table, "generated_id", masks).equals(table)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
