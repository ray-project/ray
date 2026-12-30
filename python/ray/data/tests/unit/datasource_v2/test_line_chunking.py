"""Unit tests for byte-range line chunking of CSV and JSONL on DataSourceV2."""

import json
import pickle
import random
from unittest import mock

import fsspec
import pyarrow as pa
import pyarrow.dataset as pds
import pyarrow.json as pajson
import pytest
from pyarrow.fs import FSSpecHandler, LocalFileSystem, PyFileSystem

from ray.data._internal.datasource_v2.common import line_chunking
from ray.data._internal.datasource_v2.common.file_reader import FileFormat, FileReader
from ray.data._internal.datasource_v2.common.line_chunk_file_indexer import (
    LineChunkFileIndexer,
)
from ray.data._internal.datasource_v2.common.line_chunkable_file_reader import (
    LineChunkableFileReader,
    one_block_size,
)
from ray.data._internal.datasource_v2.common.line_chunking import (
    iter_line_pieces,
    line_chunk_byte_range,
    read_line_aligned,
    split_into_line_chunks,
)
from ray.data._internal.datasource_v2.common.open_stream import open_file_stream
from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FileChunk,
    FileManifest,
)
from ray.data._internal.object_extensions.arrow import ArrowPythonObjectType
from ray.data._internal.untrusted_unpickling import forbid_untrusted_unpickling
from ray.data._internal.util import infer_compression


def _read_chunks(data: bytes, chunk_size: int):
    file = pa.BufferReader(data)
    chunks = []
    bytes_returned = 0
    for chunk in split_into_line_chunks(len(data), chunk_size=chunk_size):
        start, end = line_chunk_byte_range(
            index=chunk.unit_ids[0], chunk_size=chunk_size, file_size=len(data)
        )
        lines, reaches_eof = read_line_aligned(
            file, start=start, end=end, file_size=len(data)
        )
        bytes_returned += len(lines)
        assert reaches_eof == (bool(lines) and bytes_returned == len(data))
        chunks.append(bytes(lines))
    return chunks


def test_a_line_belongs_to_the_chunk_holding_its_first_byte():
    assert _read_chunks(b"a\nbb\nc\n", chunk_size=3) == [b"a\nbb\n", b"c\n", b""]


@pytest.mark.parametrize("probe_bytes", [1, 4, 64 * 1024])
def test_chunks_join_back_into_the_file(monkeypatch, probe_bytes):
    # A small probe sends lines that cross a chunk's end through the
    # follow-up reads in ``_read_through_newline``.
    monkeypatch.setattr(line_chunking, "_LINE_PROBE_BYTES", probe_bytes)
    rng = random.Random(0)
    for _ in range(300):
        data = bytes(rng.choice(b"ab\n\r") for _ in range(rng.randint(1, 40)))
        for chunk_size in range(1, len(data) + 2):
            chunks = _read_chunks(data, chunk_size)
            assert b"".join(chunks) == data, (data, chunk_size, chunks)
            # Every non-empty chunk ends a line, except the file's last line.
            non_empty = [c for c in chunks if c]
            assert all(c.endswith(b"\n") for c in non_empty[:-1])


def test_a_file_that_shrinks_between_a_chunks_reads_fails(monkeypatch):
    monkeypatch.setattr(line_chunking, "_LINE_PROBE_BYTES", 1)
    # The first read returns "aaaa" and no newline; the follow-up finds the
    # file gone from byte 4 on, though it was listed with 10 bytes.
    file = pa.BufferReader(b"aaaa")
    with pytest.raises(OSError, match="shorter than when it was listed"):
        read_line_aligned(file, start=0, end=3, file_size=10)


@pytest.mark.parametrize(
    "path,expected_rows",
    [
        ("data.csv", 4),
        ("data.jsonl", 4),
        ("data.csv.gz", 1),
        ("data.CSV.GZ", 1),
        ("data.csv.br", 1),
        ("data.csv.zst", 1),
        ("data.csv.snappy", 1),
    ],
)
def test_indexer_splits_only_uncompressed_files(path, expected_rows):
    indexer = LineChunkFileIndexer(chunk_size=10, ignore_missing_paths=False)
    metadatas = indexer._chunk_metadatas_of_file(FileInfo(path=path, size=35))
    assert len(metadatas) == expected_rows
    if expected_rows > 1:
        chunks = [FileChunk.from_metadata(md) for md in metadatas if md is not None]
        assert [c.unit_ids for c in chunks] == [(0,), (1,), (2,), (3,)]
        assert [c.size_bytes for c in chunks] == [10, 10, 10, 5]


@pytest.mark.parametrize("size", [10, None], ids=["fits", "unknown_size"])
def test_indexer_keeps_a_file_that_fits_in_one_chunk_whole(size):
    # A file of unknown size (e.g. HTTP without ``Content-Length``) can't be cut
    # into byte ranges, so it's read whole too.
    indexer = LineChunkFileIndexer(chunk_size=10, ignore_missing_paths=False)
    assert indexer._chunk_metadatas_of_file(FileInfo(path="a.csv", size=size)) == [None]


@pytest.mark.parametrize(
    "size, expected",
    [(0, 1), (7, 7), (3 << 20, 3 << 20), (2**31 + 5, 2**31 - 1)],
    ids=["empty_floors_at_1", "small", "above_default_block", "capped_at_int32"],
)
def test_one_block_size_is_the_buffer_length_within_pyarrow_bounds(size, expected):
    lines = mock.MagicMock()
    lines.__len__.return_value = size
    assert one_block_size(lines) == expected


class _JsonlReader(LineChunkableFileReader):
    def _iter_streamed_unit_tables(self, fragment_to_read, scanner_kwargs):
        path = fragment_to_read.unit.source
        if infer_compression(path) is None:
            yield from FileReader._iter_unit_tables(
                self, fragment_to_read, scanner_kwargs
            )
            return
        with open_file_stream(path, self._filesystem) as file:
            decoded = memoryview(file.read_buffer())
        fragment = self._make_chunk_fragment(
            decoded, starts_at_file_start=True, path=path
        )
        if fragment is not None:
            yield from self._iter_fragment_tables(fragment, scanner_kwargs)

    def _make_chunk_fragment(self, lines, *, starts_at_file_start, path):
        if not bytes(lines).strip():
            return None
        read_options = pajson.ReadOptions(block_size=one_block_size(lines))
        return pds.JsonFileFormat(read_options=read_options).make_fragment(
            pa.py_buffer(lines)
        )


def _write_jsonl(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    return str(path)


def _list(paths, *, chunk_size):
    indexer = LineChunkFileIndexer(chunk_size=chunk_size, ignore_missing_paths=False)
    rows_paths, sizes, metadatas = [], [], []
    for path in paths:
        size = LocalFileSystem().get_file_info(path).size
        for metadata in indexer._chunk_metadatas_of_file(FileInfo(path, size)):
            rows_paths.append(path)
            sizes.append(size)
            metadatas.append(metadata)
    return FileManifest.construct_manifest(
        paths=rows_paths, sizes=sizes, chunk_metadatas=metadatas
    )


def _read_manifest(
    manifest,
    *,
    chunk_size,
    schema,
    columns=None,
    filesystem=None,
    reader_cls=_JsonlReader,
):
    reader = reader_cls(
        FileFormat.JSON,
        chunk_size=chunk_size,
        filesystem=filesystem or LocalFileSystem(),
        schema=schema,
        columns=columns,
    )
    return list(reader.read(manifest))


def _read(paths, *, chunk_size, schema, **read_kwargs):
    manifest = _list(paths, chunk_size=chunk_size)
    return manifest, _read_manifest(
        manifest, chunk_size=chunk_size, schema=schema, **read_kwargs
    )


def _assert_sorted_column(tables, name, expected, **concat_kwargs):
    actual = pa.concat_tables(tables, **concat_kwargs).sort_by(name).column(name)
    assert actual.equals(pa.chunked_array([expected])), actual


@pytest.mark.parametrize("chunk_size", [7, 20, 64, 10_000])
def test_reader_reads_every_row_exactly_once(tmp_path, chunk_size):
    path = _write_jsonl(tmp_path / "a.jsonl", [{"id": i} for i in range(200)])
    manifest, tables = _read(
        [path], chunk_size=chunk_size, schema=pa.schema([("id", pa.int64())])
    )
    _assert_sorted_column(tables, "id", pa.array(range(200), pa.int64()))
    if chunk_size < 10_000:
        assert len(manifest) > 1


def test_reader_reads_an_unsplit_file_larger_than_a_chunk_whole(tmp_path):
    # A whole-file row must not take the chunk path, which would read only the
    # file's first ``chunk_size`` bytes.
    path = _write_jsonl(tmp_path / "a.jsonl", [{"id": i} for i in range(200)])
    manifest = FileManifest.construct_manifest(
        paths=[path],
        sizes=[LocalFileSystem().get_file_info(path).size],
        chunk_metadatas=[None],
    )
    reader = _JsonlReader(
        FileFormat.JSON,
        chunk_size=20,
        filesystem=LocalFileSystem(),
        schema=pa.schema([("id", pa.int64())]),
    )
    _assert_sorted_column(
        list(reader.read(manifest)), "id", pa.array(range(200), pa.int64())
    )


def test_reader_reads_the_listed_bytes_of_a_file_that_grew(tmp_path):
    path = tmp_path / "a.jsonl"
    _write_jsonl(path, [{"id": i} for i in range(50)])
    manifest = _list([str(path)], chunk_size=40)
    with open(path, "a") as f:
        f.write("".join(json.dumps({"id": i}) + "\n" for i in range(50, 90)))

    tables = _read_manifest(
        manifest, chunk_size=40, schema=pa.schema([("id", pa.int64())])
    )

    _assert_sorted_column(tables, "id", pa.array(range(50), pa.int64()))


def test_reader_fails_on_a_file_that_shrank_after_listing(tmp_path):
    path = tmp_path / "a.jsonl"
    _write_jsonl(path, [{"id": i} for i in range(50)])
    manifest = _list([str(path)], chunk_size=40)
    path.write_text('{"id": 0}\n')

    with pytest.raises(OSError, match="shorter than when it was listed"):
        _read_manifest(manifest, chunk_size=40, schema=pa.schema([("id", pa.int64())]))


class _FlakyFile:
    """A file whose chosen ``read_at`` calls (1-based) come back one byte short."""

    def __init__(self, data: bytes, short_calls):
        self._file = pa.BufferReader(data)
        self._short_calls = set(short_calls)
        self._calls = 0

    def read_at(self, nbytes, offset):
        self._calls += 1
        data = self._file.read_at(nbytes, offset)
        return data[:-1] if self._calls in self._short_calls else data


@pytest.mark.parametrize(
    "short_call, probe_bytes",
    [(1, 64 * 1024), (2, 1)],
    ids=["first_read", "follow_up_read"],
)
def test_a_short_read_of_an_intact_file_is_read_again(
    monkeypatch, short_call, probe_bytes
):
    monkeypatch.setattr(line_chunking, "_LINE_PROBE_BYTES", probe_bytes)
    data = b"aaaa\nbb\n"

    lines, _ = read_line_aligned(
        _FlakyFile(data, {short_call}), start=0, end=3, file_size=len(data)
    )

    assert bytes(lines) == b"aaaa\n"


def test_a_file_that_grew_past_its_unterminated_last_line_fails():
    # Listed as ``1,1`` before a writer finished the line as ``1,1234``.
    with pytest.raises(OSError, match="longer than when it was listed"):
        read_line_aligned(pa.BufferReader(b"1,1234\n"), start=0, end=3, file_size=3)


def test_a_file_that_grew_while_a_line_crossed_a_chunks_end_fails(monkeypatch):
    monkeypatch.setattr(line_chunking, "_LINE_PROBE_BYTES", 1)
    with pytest.raises(OSError, match="longer than when it was listed"):
        read_line_aligned(pa.BufferReader(b"aaaa\n"), start=0, end=2, file_size=4)


@pytest.mark.parametrize(
    "name, codec",
    [("a.jsonl.zst", "zstd"), ("A.JSONL.GZ", "gzip"), ("a.jsonl.br", "brotli")],
)
def test_reader_does_not_inspect_a_compressed_file_without_a_plan_schema(
    tmp_path, name, codec
):
    path = tmp_path / name
    rows = b"".join(b'{"id": %d}\n' % i for i in range(200))
    path.write_bytes(pa.Codec(codec).compress(rows).to_pybytes())
    manifest = _list([str(path)], chunk_size=40)

    tables = _read_manifest(manifest, chunk_size=40, schema=None)

    _assert_sorted_column(tables, "id", pa.array(range(200), pa.int64()))


def test_reader_rejects_a_pickled_object_column_without_unpickling(
    tmp_path, monkeypatch
):
    monkeypatch.delenv("RAY_DATA_AUTOLOAD_PICKLE_OBJECT_SCALAR", raising=False)
    marker = tmp_path / "unpickled"

    class Payload:
        def __reduce__(self):
            return type(marker).touch, (marker,)

    class PickleReader(_JsonlReader):
        def _make_chunk_fragment(self, lines, *, starts_at_file_start, path):
            storage = pa.array([pickle.dumps(Payload())], type=pa.large_binary())
            values = pa.ExtensionArray.from_storage(ArrowPythonObjectType(), storage)
            table = pa.table({"x": values})
            return next(iter(pds.dataset(table).get_fragments()))

    path = _write_jsonl(tmp_path / "a.jsonl", [{"id": 1}])
    with forbid_untrusted_unpickling(), pytest.raises(
        ValueError, match="arrow_pickled_object"
    ):
        _read([path], chunk_size=1, schema=None, reader_cls=PickleReader)
    assert not marker.exists()


@pytest.mark.parametrize("trailing", ["\n", "\n\n\n\n", "\r\n"])
def test_reader_skips_a_chunk_of_only_blank_lines(tmp_path, trailing):
    path = tmp_path / "a.jsonl"
    path.write_text('{"id": 1}\n{"id": 2}\n' + trailing)
    manifest, tables = _read(
        [str(path)], chunk_size=18, schema=pa.schema([("id", pa.int64())])
    )
    assert len(manifest) > 1
    _assert_sorted_column(tables, "id", pa.array([1, 2], pa.int64()))


def test_reader_infers_types_per_chunk_and_null_fills_missing_columns(tmp_path):
    rows = [{"x": 1}] * 5 + [{"x": 1.5, "y": "new"}] * 5
    path = _write_jsonl(tmp_path / "a.jsonl", rows)
    schema = pa.schema([("x", pa.int64()), ("z", pa.string())])
    _, tables = _read([path], chunk_size=40, schema=schema)

    x_types = {table.schema.field("x").type for table in tables}
    assert x_types == {pa.int64(), pa.float64()}
    assert all(table.column("z").null_count == len(table) for table in tables)
    _assert_sorted_column(
        tables,
        "x",
        pa.array([1.0] * 5 + [1.5] * 5, pa.float64()),
        promote_options="permissive",
    )


def test_reader_projects_a_column_one_chunk_lacks(tmp_path):
    path = _write_jsonl(tmp_path / "a.jsonl", [{"a": 1}] * 5 + [{"b": 2}] * 5)
    schema = pa.schema([("a", pa.int64()), ("b", pa.int64())])
    _, tables = _read([path], chunk_size=30, schema=schema, columns=["b"])
    _assert_sorted_column(
        tables,
        "b",
        pa.array([2] * 5 + [None] * 5, pa.int64()),
        promote_options="permissive",
    )


def test_reader_projects_a_column_one_chunk_lacks_without_a_schema(tmp_path):
    path = _write_jsonl(tmp_path / "a.jsonl", [{"a": 1}] * 5 + [{"b": 2}] * 5)
    _, tables = _read([path], chunk_size=30, schema=None, columns=["b"])
    _assert_sorted_column(
        tables,
        "b",
        pa.array([2] * 5 + [None] * 5, pa.int64()),
        promote_options="permissive",
    )


# Rows past the first MiB, the default ``block_size`` pyarrow infers types from.
_EARLY_ROWS = [{"i": i, "x": 1, "pad": "y" * 100} for i in range(12_000)]
_LATE_ROWS = [{"i": i, "x": 1.5, "pad": "y" * 100, "k": i} for i in range(12_000)]


@pytest.mark.parametrize("chunk_size", [2 << 20, 8 << 20], ids=["split", "whole"])
def test_reader_reads_a_key_first_seen_after_the_first_mib(tmp_path, chunk_size):
    path = _write_jsonl(tmp_path / "a.jsonl", _EARLY_ROWS + _LATE_ROWS)
    schema = pa.schema([("i", pa.int64()), ("x", pa.int64()), ("pad", pa.string())])
    _, tables = _read([path], chunk_size=chunk_size, schema=schema)
    _assert_sorted_column(
        tables,
        "k",
        pa.array(list(range(12_000)) + [None] * 12_000, pa.int64()),
        promote_options="permissive",
    )


@pytest.mark.parametrize("chunk_size", [2 << 20, 8 << 20], ids=["split", "whole"])
def test_reader_reads_whole_numbers_then_decimals(tmp_path, chunk_size):
    path = _write_jsonl(tmp_path / "a.jsonl", _EARLY_ROWS + _LATE_ROWS)
    schema = pa.schema([("i", pa.int64()), ("x", pa.int64()), ("pad", pa.string())])
    _, tables = _read([path], chunk_size=chunk_size, schema=schema)
    _assert_sorted_column(
        tables,
        "x",
        pa.array([1.0] * 12_000 + [1.5] * 12_000, pa.float64()),
        promote_options="permissive",
    )


class _CountingHandler(FSSpecHandler):
    def __init__(self):
        super().__init__(fsspec.filesystem("file"))
        self.opened = []

    def open_input_file(self, path):
        self.opened.append(path)
        return super().open_input_file(path)


def test_reader_opens_a_small_file_once(tmp_path):
    paths = [
        _write_jsonl(tmp_path / f"{i}.jsonl", [{"id": i}, {"id": i}]) for i in range(3)
    ]
    handler = _CountingHandler()
    _, tables = _read(
        paths,
        chunk_size=10_000,
        schema=pa.schema([("id", pa.int64())]),
        filesystem=PyFileSystem(handler),
    )
    assert sum(len(table) for table in tables) == 6
    assert sorted(handler.opened) == sorted(paths)


def test_reader_reads_a_file_that_fits_in_one_chunk_whole(tmp_path):
    path = _write_jsonl(tmp_path / "a.jsonl", [{"id": i} for i in range(3)])
    manifest, tables = _read(
        [path], chunk_size=10_000, schema=pa.schema([("id", pa.int64())])
    )
    assert list(manifest.file_chunk_metadatas) == [None]
    _assert_sorted_column(tables, "id", pa.array([0, 1, 2], pa.int64()))


def test_chunk_units_name_their_byte_offset(tmp_path):
    path = _write_jsonl(tmp_path / "a.jsonl", [{"id": i} for i in range(20)])
    manifest, _ = _read([path], chunk_size=50, schema=pa.schema([("id", pa.int64())]))
    reader = _JsonlReader(FileFormat.JSON, chunk_size=50, filesystem=LocalFileSystem())
    dataset = pds.dataset([path], format="json", filesystem=LocalFileSystem())
    units = reader._get_fragments_to_read(dataset, manifest)
    assert [u.unit.id for u in units] == [f"{path}#chunk{i}" for i in range(len(units))]
    assert [u.unit_start_row for u in units] == [50 * i for i in range(len(units))]


@pytest.mark.parametrize(
    "text, piece_size, expected",
    [
        (b"a\nb\nc\n", 100, [b"a\nb\nc\n"]),
        (b"aa\nbb\ncc\ndd\n", 5, [b"aa\nbb\n", b"cc\ndd\n"]),
        (b"aa\nbb\ncc", 5, [b"aa\nbb\n", b"cc"]),
        (b"a very long line\nb\n", 4, [b"a very long line\n", b"b\n"]),
        (b"", 4, []),
        (b"a\nbbbbbbbbbb\nc\n", 4, [b"a\n", b"bbbbbbbbbb\nc\n"]),
        (b"aaa\nbbb\n", 4, [b"aaa\n", b"bbb\n"]),
        (b"\n\n\n\n\n", 2, [b"\n\n", b"\n\n", b"\n"]),
        (b"abcdefghij", 4, [b"abcdefghij"]),
    ],
    ids=[
        "one_piece",
        "cut_at_a_newline",
        "no_final_newline",
        "long_line",
        "empty",
        "newline_before_the_piece_fills",
        "newline_at_a_read_boundary",
        "only_newlines",
        "no_newline",
    ],
)
def test_iter_line_pieces_cuts_a_stream_at_newlines(text, piece_size, expected):
    with mock.patch.object(line_chunking, "_STREAM_READ_BYTES", 3):
        pieces = list(iter_line_pieces(pa.BufferReader(text), piece_size))

    assert pieces == expected


@pytest.mark.parametrize(
    "data, piece_size, ln_delimiter, expected",
    [
        (b"aa|bb|cc|", 4, b"|", [b"aa|bb|", b"cc|"]),
        (b"aa\r\nbb\r\ncc", 3, b"\r\n", [b"aa\r\n", b"bb\r\n", b"cc"]),
        (b"a\nb|c|", 2, b"|", [b"a\nb|", b"c|"]),
    ],
    ids=["one_byte", "straddles_a_read", "ignores_newlines"],
)
def test_iter_line_pieces_cuts_at_a_custom_delimiter(
    data, piece_size, ln_delimiter, expected
):
    with mock.patch.object(line_chunking, "_STREAM_READ_BYTES", 3):
        pieces = iter_line_pieces(
            pa.BufferReader(data), piece_size, ln_delimiter=ln_delimiter
        )

        assert list(pieces) == expected


def test_iter_line_pieces_pieces_stay_valid_while_iterating():
    with mock.patch.object(line_chunking, "_STREAM_READ_BYTES", 3):
        pieces = iter_line_pieces(pa.BufferReader(b"aa\nbb\ncc\ndd\n"), 5)
        views = [memoryview(piece) for piece in pieces]

    assert b"".join(bytes(view) for view in views) == b"aa\nbb\ncc\ndd\n"


class _ShortReads:
    """A stream whose ``read(n)`` returns between one and ``n`` bytes."""

    def __init__(self, data: bytes, rng: random.Random):
        self._data = data
        self._pos = 0
        self._rng = rng

    def read(self, n: int) -> bytes:
        size = self._rng.randint(1, n)
        part = self._data[self._pos : self._pos + size]
        self._pos += size
        return part


def test_iter_line_pieces_rejoins_to_the_stream():
    rng = random.Random(0)
    for _ in range(200):
        data = bytes(rng.choice(b"ab\n") for _ in range(rng.randint(0, 60)))
        pieces = list(iter_line_pieces(_ShortReads(data, rng), rng.randint(1, 12)))

        assert b"".join(pieces) == data
        assert all(pieces)
        assert all(piece.endswith(b"\n") for piece in pieces[:-1])


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
