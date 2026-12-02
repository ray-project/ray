"""Tests for reading SizeStatistics from the footer.

A desynced cursor returns wrong numbers rather than raising, so hand-built payloads
pin each skip width PyArrow footers never exercise.
"""

import sys

import pytest
from hypothesis import given, settings, strategies as st
from packaging.version import parse as parse_version

import ray.data._internal.datasource_v2.formats.parquet.parquet_size_statistics as pss
from ray.data._internal.datasource_v2.formats.parquet.parquet_size_statistics import (
    footer_bytes,
    read_footer_stats,
)
from ray.data._internal.utils.arrow_utils import get_pyarrow_version

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

# PyArrow 17 writes no SizeStatistics; 23 does (18 to 22 unchecked).
pyarrow_version = get_pyarrow_version()
requires_pyarrow_23 = pytest.mark.skipif(
    pyarrow_version is None or pyarrow_version < parse_version("23.0.0"),
    reason="PyArrow 17 writes no SizeStatistics",
)

N = 500
_DISTINCT = [f"value-{i:03d}" * (1 + i % 3) for i in range(100)]


def _write_dictionary(tmp_path, **write_kwargs):
    path = tmp_path / "dictionary.parquet"
    table = pa.table({"a": pa.array([_DISTINCT[i % 100] for i in range(N)])})
    pq.write_table(table, path, **write_kwargs)
    return path


def _walk(buf):
    return pss._CompactReader(buf).read()


def _one_leaf_footer(column_metadata):
    """A footer of one row group of one leaf, around ``ColumnMetaData``'s fields."""
    # row_groups (field 4), a list of one struct; its columns (field 1), a list of
    # one struct; its meta_data (field 3), a struct.
    head = [0x49, 0x1C, 0x19, 0x1C, 0x3C]
    # The ColumnChunk's, RowGroup's and FileMetaData's STOP bytes.
    return memoryview(bytes(head + column_metadata + [0x00] * 3)).cast("B")


def test_footer_bytes(tmp_path):
    metadata = pq.read_metadata(str(_write_dictionary(tmp_path)))
    buf = footer_bytes(metadata)
    assert buf is not None

    # ``__reduce__`` hands back exactly the serialized footer, unsigned: a
    # signed view would make every byte >= 0x80 negative.
    assert len(buf) == metadata.serialized_size
    assert buf.format == "B"

    class NoReduce:
        def __reduce__(self):
            raise TypeError("not picklable")

    assert footer_bytes(NoReduce()) is None


@requires_pyarrow_23
@pytest.mark.parametrize(
    "values, arrow_type, expected",
    [
        # String bytes without their 4-byte length prefixes.
        (["hello", "worldworld", "x"] * 1000, pa.string(), (16_000, (), (0, 3000))),
        # Definition level 0 counts the nulls, the last level the values.
        (
            [None if i % 3 == 0 else "abc" for i in range(999)],
            pa.string(),
            (3 * 666, (), (333, 666)),
        ),
        # Repetition level 0 counts the lists, level 1 the continuations; a
        # numeric leaf records no string bytes.
        (
            [[1, 2, 3]] * 1000,
            pa.list_(pa.int64()),
            (None, (1000, 2000), (0, 0, 0, 3000)),
        ),
    ],
    ids=["string-bytes", "nulls", "lists"],
)
def test_size_statistics_match_ground_truth(tmp_path, values, arrow_type, expected):
    path = tmp_path / "truth.parquet"
    pq.write_table(pa.table({"a": pa.array(values, arrow_type)}), path)
    stats = read_footer_stats(pq.read_metadata(str(path)))

    assert stats is not None
    assert stats[0] == [pss.LeafSizeStats(*expected)]


# Thrift compact type ids, copied from the spec rather than taken from ``pss``:
# payloads built from a wrong id in the module would carry it too and still pass.
_BOOL_TRUE, _BYTE, _I64 = 1, 3, 6
_DOUBLE, _BINARY, _LIST, _STRUCT = 7, 8, 9, 12


def _list_header(size, element_type):
    # The count in the high 4 bits, the element type id in the low 4.
    return (size << 4) | element_type


# A field type and its payload, which a wrong skip width would overrun.
_SKIPPED = {
    "doubles": (_LIST, [_list_header(3, _DOUBLE)] + [0xFF] * 24),
    "bytes": (_LIST, [_list_header(3, _BYTE), 0x01, 0x02, 0x03]),
    # A bool takes a byte in a container, not its type nibble.
    "bools": (_LIST, [_list_header(3, _BOOL_TRUE), 0x01, 0x02, 0x01]),
    # Varints are the one element whose width is in the data.
    "varints": (_LIST, [_list_header(3, _I64), 0xAC, 0x02, 0x02, 0x80, 0x01]),
    # Binary elements carry their own lengths: 3 bytes, then 1.
    "binary": (_LIST, [_list_header(2, _BINARY), 3, 0xA, 0xB, 0xC, 1, 0xD]),
    # Delta 0, I64: the field id follows as a varint (zigzag 32 == 16).
    "long-form-id": (_STRUCT, [0x06, 0x20, 0x0A, 0x00]),
    # A struct field holding a struct with one I64.
    "nested-struct": (_STRUCT, [0x1C, 0x16, 0x02, 0x00, 0x00]),
    # An empty list may declare element type 0, not a valid type id:
    # arrow-rs #8826 rejected such footers by checking the type first.
    "empty-list-type-0": (_STRUCT, [0x19, 0x00, 0x00]),
}


@pytest.mark.parametrize("field_type, payload", _SKIPPED.values(), ids=list(_SKIPPED))
def test_skip_consumes_exactly_the_payload(field_type, payload):
    # The payload as field 1, then field 16, which a wrong skip width would
    # garble. Field 16 holds SizeStatistics with field 1 set to 5.
    size_statistics_5 = [0xFC, 0x16, 0x0A, 0x00, 0x00]
    footer = _one_leaf_footer([0x10 | field_type, *payload, *size_statistics_5])
    assert _walk(footer) == [[pss.LeafSizeStats(5, (), ())]]


@pytest.mark.parametrize(
    "payload, expected",
    [
        # SizeStatistics given as field 16 in long form, after a long-form
        # field 5: no reliance on ascending deltas (arrow-rs #8190).
        ([0x06, 0x0A, 0x02, 0x0C, 0x20, 0x16, 0x0A, 0x00, 0x00], (5, (), ())),
        # Field 16 after field 20: only an absolute id can go backwards.
        ([0x0C, 0x28, 0x00, 0x0C, 0x20, 0x16, 0x0A, 0x00, 0x00], (5, (), ())),
        # Fields 5 and 6, field 16, then a future field 20 to skip.
        (
            [0x56, 0x02, 0x16, 0x04, 0x0C, 0x20, 0x16, 0x0A, 0x00, 0x0C, 0x28, 0x00]
            + [0x00],
            (5, (), ()),
        ),
        # Both histograms empty lists of element type 0.
        ([0x0C, 0x20, 0x16, 0x0A, 0x19, 0x00, 0x19, 0x00, 0x00, 0x00], (5, (), ())),
        # No field 16: a writer without SizeStatistics.
        ([0x56, 0x02, 0x00], None),
    ],
    ids=["long-form", "descending-id", "unknown-field", "empty-histograms", "absent"],
)
def test_column_metadata_payloads(payload, expected):
    leaf = None if expected is None else pss.LeafSizeStats(*expected)
    assert _walk(_one_leaf_footer(payload)) == [[leaf]]


@pytest.mark.parametrize(
    "payload",
    [
        # Field 17, geospatial statistics, is a struct too: a cursor that drifted
        # onto it as field 16 is caught by its field 1, which isn't an i64.
        [0x0C, 0x20, 0x1C, 0x00, 0x00, 0x00],
        # Field 16 as an i64 rather than a struct.
        [0x06, 0x20, 0x02, 0x00],
        # String bytes of -1 (zigzag 1).
        [0x0C, 0x20, 0x16, 0x01, 0x00, 0x00],
        # A repetition histogram holding -1.
        [0x0C, 0x20, 0x29, 0x16, 0x01, 0x00, 0x00],
    ],
    ids=[
        "geospatial",
        "size-statistics-not-a-struct",
        "negative-bytes",
        "negative-histogram",
    ],
)
def test_impossible_fields_are_rejected(payload):
    """A field of the wrong type or a negative count means the cursor desynced."""
    with pytest.raises(pss._ThriftDesync):
        _walk(_one_leaf_footer(payload))


def test_bytes_after_the_footer_are_rejected():
    """Bytes the walk doesn't reach mean the buffer isn't one footer."""
    footer = bytes(_one_leaf_footer([0x00])) + b"\x00"
    with pytest.raises(pss._ThriftDesync, match="after the footer"):
        _walk(memoryview(footer).cast("B"))


def test_truncated_footer_gives_none(tmp_path, monkeypatch):
    """An IndexError from running off the end must not reach the caller."""
    metadata = pq.read_metadata(str(_write_dictionary(tmp_path)))
    monkeypatch.setattr(
        pss,
        "footer_bytes",
        lambda md: memoryview(md.__reduce__()[1][0]).cast("B")[:20],
    )
    assert read_footer_stats(metadata) is None


@pytest.mark.parametrize(
    "payload",
    [
        # Field 1 as a map of about 2**40 double keys and values, which skipping
        # reads no bytes of: the count must raise rather than loop.
        [0x1B, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x3F, 0x77] + [0x00] * 56,
        # Field 1 as a struct whose field 1 is a struct, and so on, past the
        # recursion limit.
        [0x1C] * sys.getrecursionlimit(),
    ],
    ids=["count-past-the-buffer", "nested-structs"],
)
def test_corrupt_footer_gives_none(tmp_path, monkeypatch, payload):
    metadata = pq.read_metadata(str(_write_dictionary(tmp_path)))
    buf = memoryview(bytes(payload)).cast("B")
    monkeypatch.setattr(pss, "footer_bytes", lambda md: buf)
    assert read_footer_stats(metadata) is None


def _row_groups_metadata(lengths, rows):
    """The footer of a file with a row group per entry: ``rows[i]`` rows of values
    ``lengths[i]`` long."""
    schema = pa.schema([("a", pa.string()), ("b", pa.list_(pa.int64()))])
    sink = pa.BufferOutputStream()
    with pq.ParquetWriter(sink, schema) as writer:
        for length, count in zip(lengths, rows):
            columns = {"a": ["x" * length] * count, "b": [[1] * length] * count}
            writer.write_table(pa.table(columns, schema=schema))
    return pq.read_metadata(pa.BufferReader(sink.getvalue()))


# 60 row groups: each longer than the one before, or all the same.
_DIFFERING = dict(lengths=range(1, 61), rows=range(20, 80))
_ALIKE = dict(lengths=[1] * 60, rows=[20] * 60)


@pytest.mark.parametrize("row_groups", [_DIFFERING, _ALIKE], ids=["differing", "alike"])
@pytest.mark.parametrize(
    "rg_ids_to_read",
    [[0, 29, 59], [59], [3, 4, 40]],
    ids=["spread", "last", "adjacent"],
)
def test_row_groups_to_read_match_the_full_walk(row_groups, rg_ids_to_read):
    metadata = _row_groups_metadata(**row_groups)
    every = read_footer_stats(metadata)
    stats = read_footer_stats(metadata, rg_ids_to_read=rg_ids_to_read)

    assert every is not None and stats is not None
    assert stats == [
        leaves if group in rg_ids_to_read else [] for group, leaves in enumerate(every)
    ]


def _footer(metadata):
    footer = footer_bytes(metadata)
    assert footer is not None
    return bytes(footer)


def _row_group_starts(footer):
    """Where each row group starts in ``footer``, from walking them all."""
    reader = pss._CompactReader(footer)
    for field in reader._fields():
        if field.id == pss._FILE_META_ROW_GROUPS:
            starts = []
            for _ in range(reader._list_header().count):
                starts.append(reader._pos)
                reader._row_group()
            return starts
        reader._skip(field.type)
    raise AssertionError("The footer lists no row groups.")


@settings(derandomize=True, deadline=None, max_examples=50)
@given(
    # Few distinct shapes, so row groups often end in the same bytes.
    shapes=st.lists(
        st.tuples(st.integers(1, 3), st.integers(1, 3)), min_size=2, max_size=10
    )
)
def test_find_row_group_gives_where_the_walk_reaches_it(shapes):
    """Searched for from the footer's start or from the row group before."""
    lengths, rows = zip(*shapes)
    metadata = _row_groups_metadata(lengths=lengths, rows=rows)
    footer = _footer(metadata)
    starts = _row_group_starts(footer)
    for row_group in range(1, len(shapes)):
        for start in (0, starts[row_group - 1]):
            found = pss._find_row_group(
                footer=footer, start=start, metadata=metadata, row_group=row_group
            )
            assert found == starts[row_group]


def test_row_group_not_found_walks_them_all():
    """Another file's row groups aren't in this footer."""
    metadata, other = _row_groups_metadata(**_DIFFERING), _row_groups_metadata(**_ALIKE)
    reader = pss._CompactReader(_footer(metadata))
    stats = reader.read(metadata=other, rg_ids_to_read=[59])
    assert stats == read_footer_stats(metadata)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
