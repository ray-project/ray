"""Unit tests for the plain-text DataSourceV2: reader, scanner and datasource."""

import gzip
import io
from pathlib import Path
from unittest.mock import Mock

import pyarrow as pa
import pytest
import snappy
from pyarrow.fs import HadoopFileSystem, LocalFileSystem

import ray.data.read_api as read_api
from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource_v2.common.open_stream import decompress_snappy
from ray.data._internal.datasource_v2.common.synthesized_columns import PathColumn
from ray.data._internal.datasource_v2.formats.text.text_datasource_v2 import (
    TextDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.text.text_reader import (
    TEXT_COLUMN_NAME,
    TextReader,
)
from ray.data._internal.datasource_v2.formats.text.text_scanner import TextScanner
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.file_partitioner import PartitionHints
from ray.data._internal.util import RetryingPyFileSystem
from ray.data.context import DataContext
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.expressions import col
from ray.data.tests.unit.datasource_v2.manifest_testing import manifest_of

TEXT_SCHEMA = pa.schema([(TEXT_COLUMN_NAME, pa.string())])


def _write(path: Path, content: str, encoding: str = "utf-8") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content.encode(encoding))
    return path


def _read(reader: TextReader, *paths: Path) -> pa.Table:
    tables = list(reader.read(manifest_of(*paths)))
    if not tables:
        return TEXT_SCHEMA.empty_table()
    return pa.concat_tables(tables)


def _lines(reader: TextReader, *paths: Path) -> list:
    return _read(reader, *paths).column(TEXT_COLUMN_NAME).to_pylist()


# -- reader --------------------------------------------------------------------


def test_reader_yields_one_table_per_file_in_manifest_order(tmp_path):
    first = _write(tmp_path / "a.txt", "hello\nworld\n")
    second = _write(tmp_path / "b.txt", "goodbye")

    tables = list(TextReader().read(manifest_of(first, second)))

    assert [table.column(TEXT_COLUMN_NAME).to_pylist() for table in tables] == [
        ["hello", "world"],
        ["goodbye"],
    ]
    assert all(table.schema == TEXT_SCHEMA for table in tables)


@pytest.mark.parametrize(
    "content, expected",
    [("a\r\nb", ["a", "b"]), ("\n", [""])],
    ids=["crlf_no_trailing_newline", "one_blank"],
)
def test_reader_splits_lines_like_v1(tmp_path, content, expected):
    path = _write(tmp_path / "data.txt", content)
    assert _lines(TextReader(drop_empty_lines=False), path) == expected


@pytest.mark.parametrize("drop_empty_lines", [True, False])
def test_reader_drop_empty_lines_also_drops_whitespace_only(tmp_path, drop_empty_lines):
    path = _write(tmp_path / "data.txt", "a\n\n  \t\nb\n")

    lines = _lines(TextReader(drop_empty_lines=drop_empty_lines), path)

    assert lines == (["a", "b"] if drop_empty_lines else ["a", "", "  \t", "b"])


def test_reader_decodes_with_the_requested_encoding(tmp_path):
    path = _write(tmp_path / "data.txt", "café\n", encoding="latin-1")

    assert _lines(TextReader(encoding="latin-1"), path) == ["café"]
    with pytest.raises(UnicodeDecodeError):
        _lines(TextReader(), path)


def test_reader_empty_file_yields_no_tables(tmp_path):
    path = _write(tmp_path / "empty.txt", "")
    assert list(TextReader().read(manifest_of(path))) == []


def test_reader_limit_stops_within_and_across_files(tmp_path):
    first = _write(tmp_path / "a.txt", "1\n2\n3\n")
    second = _write(tmp_path / "b.txt", "4\n5\n")

    assert _lines(TextReader(limit=2), first, second) == ["1", "2"]
    assert _lines(TextReader(limit=4), first, second) == ["1", "2", "3", "4"]
    assert _lines(TextReader(limit=10), first, second) == ["1", "2", "3", "4", "5"]


def test_reader_limit_does_not_open_later_files(tmp_path):
    first = _write(tmp_path / "a.txt", "1\n2\n")
    missing = tmp_path / "missing.txt"
    manifest = FileManifest.construct_manifest(
        paths=[str(first), str(missing)], sizes=[4, 1], chunk_metadatas=[None, None]
    )

    tables = list(TextReader(limit=2).read(manifest))

    assert pa.concat_tables(tables).column(TEXT_COLUMN_NAME).to_pylist() == ["1", "2"]


def test_reader_empty_projection_preserves_rows(tmp_path):
    path = _write(tmp_path / "data.txt", "a\nb\nc\n")

    scanner = TextScanner(schema=TEXT_SCHEMA).prune_columns([])
    tables = list(scanner.create_reader().read(manifest_of(path)))

    assert scanner.read_schema().names == []
    assert sum(table.num_rows for table in tables) == 3
    assert all(
        table.column_names == [_BATCH_SIZE_PRESERVING_STUB_COL_NAME] for table in tables
    )


@pytest.mark.parametrize(
    "columns",
    [None, ["path", "year", TEXT_COLUMN_NAME], ["year"]],
    ids=["no_projection", "reordered", "partition_only"],
)
def test_reader_synthesizes_partition_and_path_columns(tmp_path, columns):
    path = _write(tmp_path / "year=2024" / "data.txt", "a\nb\n")
    partitioning = Partitioning(
        PartitionStyle.HIVE, base_dir=str(tmp_path), field_types={"year": int}
    )
    schema = pa.schema(
        [(TEXT_COLUMN_NAME, pa.string()), ("year", pa.int64()), ("path", pa.string())]
    )
    reader = TextReader(
        columns=columns,
        partitioning=partitioning,
        synthesized_columns=(PathColumn(),),
        schema=schema,
    )

    table = _read(reader, path)

    expected_names = columns or [TEXT_COLUMN_NAME, "year", "path"]
    assert table.column_names == expected_names
    assert table.num_rows == 2
    if "year" in expected_names:
        assert table.column("year").type == pa.int64()
        assert table.column("year").to_pylist() == [2024, 2024]
    if "path" in expected_names:
        assert table.column("path").to_pylist() == [str(path)] * 2
    if TEXT_COLUMN_NAME in expected_names:
        assert table.column(TEXT_COLUMN_NAME).to_pylist() == ["a", "b"]


def test_reader_null_fills_partition_columns_of_root_files(tmp_path):
    root = _write(tmp_path / "root.txt", "r\n")
    nested = _write(tmp_path / "year=2024" / "data.txt", "n\n")
    schema = pa.schema(
        [(TEXT_COLUMN_NAME, pa.string()), ("year", pa.string()), ("path", pa.string())]
    )
    reader = TextReader(
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        synthesized_columns=(PathColumn(),),
        schema=schema,
    )

    tables = list(reader.read(manifest_of(root, nested)))

    assert [table.schema for table in tables] == [schema, schema]
    assert pa.concat_tables(tables).to_pylist() == [
        {TEXT_COLUMN_NAME: "r", "year": None, "path": str(root)},
        {TEXT_COLUMN_NAME: "n", "year": "2024", "path": str(nested)},
    ]


def test_reader_rejects_partition_field_named_text(tmp_path):
    path = _write(tmp_path / "text=a" / "data.txt", "line\n")
    reader = TextReader(
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        schema=TEXT_SCHEMA,
    )

    with pytest.raises(ValueError, match="Partition field 'text'"):
        list(reader.read(manifest_of(path)))


def test_reader_rejects_root_file_when_partition_type_is_declared(tmp_path):
    root = _write(tmp_path / "root.txt", "r\n")
    reader = TextReader(
        partitioning=Partitioning(
            PartitionStyle.HIVE, base_dir=str(tmp_path), field_types={"year": int}
        ),
    )

    with pytest.raises(ValueError, match="Expected partition field 'year'"):
        list(reader.read(manifest_of(root)))


def test_reader_applies_partition_predicate_before_opening(tmp_path):
    root = _write(tmp_path / "root.txt", "r\n")
    nested = _write(tmp_path / "year=2024" / "data.txt", "n\n")
    schema = pa.schema([(TEXT_COLUMN_NAME, pa.string()), ("year", pa.string())])
    opened = []

    class CountingReader(TextReader):
        def _read_bytes(self, path):
            opened.append(path)
            return super()._read_bytes(path)

    reader = CountingReader(
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        partition_predicate=col("year").is_null(),
        schema=schema,
    )

    assert _lines(reader, root, nested) == ["r"]
    assert opened == [str(root)]


def _snappy_stream_compress(data: bytes) -> bytes:
    out = io.BytesIO()
    snappy.stream_compress(io.BytesIO(data), out)
    return out.getvalue()


@pytest.mark.parametrize(
    "suffix, compress",
    [(".txt.gz", gzip.compress), (".txt.snappy", _snappy_stream_compress)],
    ids=["gzip", "snappy"],
)
def test_reader_decompresses_by_extension(tmp_path, suffix, compress):
    path = tmp_path / f"data{suffix}"
    path.write_bytes(compress("a\nb\n".encode("utf-8")))

    assert _lines(TextReader(), path) == ["a", "b"]


def test_reader_decompresses_snappy_named_in_open_stream_args(tmp_path):
    path = tmp_path / "data.txt"
    path.write_bytes(_snappy_stream_compress("a\nb\n".encode("utf-8")))

    reader = TextReader(open_stream_args={"compression": "snappy"})

    assert _lines(reader, path) == ["a", "b"]


def test_reader_open_stream_args_compression_wins_over_extension(tmp_path):
    path = tmp_path / "data.txt.bz2"
    path.write_bytes(gzip.compress("a\nb\n".encode("utf-8")))

    reader = TextReader(open_stream_args={"compression": "gzip"})

    assert _lines(reader, path) == ["a", "b"]


def test_decompress_snappy_uses_hadoop_framing_for_hdfs():
    data = b"a\nb\n"
    framed = io.BytesIO()
    snappy.stream_compress(
        io.BytesIO(data), framed, compressor_cls=snappy.HadoopStreamCompressor
    )
    hdfs = Mock(spec=HadoopFileSystem)

    decompressed = decompress_snappy(io.BytesIO(framed.getvalue()), hdfs)

    assert decompressed.to_pybytes() == data


def test_reader_retries_transient_errors(tmp_path, monkeypatch):
    path = _write(tmp_path / "data.txt", "a\n")
    monkeypatch.setattr(
        DataContext.get_current(), "retried_io_errors", ["flaky storage"]
    )
    attempts = []
    original = TextReader._read_file

    def flaky(self, file_path, limit):
        attempts.append(file_path)
        if len(attempts) == 1:
            raise OSError("flaky storage")
        return original(self, file_path, limit)

    monkeypatch.setattr(TextReader, "_read_file", flaky)
    # ``tests/unit/conftest.py`` makes ``time.sleep`` raise.
    monkeypatch.setattr("ray.data._internal.util.time.sleep", lambda _: None)

    assert _lines(TextReader(), path) == ["a"]
    assert len(attempts) == 2


def test_reader_respects_io_retry_max_attempts(tmp_path, monkeypatch):
    path = _write(tmp_path / "data.txt", "a\n")
    attempts = []

    def flaky(self, file_path, limit):
        attempts.append(file_path)
        raise OSError("flaky storage")

    monkeypatch.setattr(TextReader, "_read_file", flaky)
    # ``tests/unit/conftest.py`` makes ``time.sleep`` raise.
    monkeypatch.setattr("ray.data._internal.util.time.sleep", lambda _: None)
    ctx = DataContext(io_retry_max_attempts=3)
    monkeypatch.setattr(ctx, "retried_io_errors", ["flaky storage"])

    with DataContext.current(ctx):
        with pytest.raises(OSError, match="flaky storage"):
            list(TextReader().read(manifest_of(path)))

    assert len(attempts) == 3


# -- scanner -------------------------------------------------------------------


def test_scanner_read_schema_projects_planned_columns():
    schema = pa.schema(
        [(TEXT_COLUMN_NAME, pa.string()), ("year", pa.int64()), ("path", pa.string())]
    )
    scanner = TextScanner(schema=schema)

    assert scanner.read_schema() == schema
    assert scanner.prune_columns(["path", TEXT_COLUMN_NAME]).read_schema() == pa.schema(
        [("path", pa.string()), (TEXT_COLUMN_NAME, pa.string())]
    )


def test_scanner_options_and_pushdowns_reach_the_reader(tmp_path):
    path = _write(tmp_path / "data.txt", "café\n\nb\nc\n", encoding="latin-1")
    scanner = (
        TextScanner(schema=TEXT_SCHEMA, encoding="latin-1", drop_empty_lines=False)
        .prune_columns([TEXT_COLUMN_NAME])
        .push_limit(3)
        .push_limit(9)
    )

    tables = list(scanner.create_reader().read(manifest_of(path)))

    assert pa.concat_tables(tables).column(TEXT_COLUMN_NAME).to_pylist() == [
        "café",
        "",
        "b",
    ]


def test_scanner_prunes_partitions_by_typed_path_values_and_keeps_root_files(
    tmp_path,
):
    kept = _write(tmp_path / "year=2024" / "a.txt", "a\n")
    dropped = _write(tmp_path / "year=2023" / "b.txt", "b\n")
    root = _write(tmp_path / "root.txt", "r\n")
    scanner = TextScanner(
        schema=pa.schema([(TEXT_COLUMN_NAME, pa.string()), ("year", pa.int64())]),
        partitioning=Partitioning(
            PartitionStyle.HIVE, base_dir=str(tmp_path), field_names=["year"]
        ),
    ).prune_partitions(col("year") == 2024)

    pruned = scanner.prune_input_split(manifest_of(kept, dropped, root))
    rows = pa.concat_tables(list(scanner.create_reader().read(pruned))).to_pylist()

    assert pruned.paths.tolist() == [str(kept), str(root)]
    assert rows == [{TEXT_COLUMN_NAME: "a", "year": 2024}]


# -- datasource ----------------------------------------------------------------


def test_datasource_infer_schema_is_fixed_and_opens_no_files(tmp_path):
    paths = [str(tmp_path / "missing.txt")]
    sample = FileManifest.construct_manifest(
        paths=paths, sizes=[1], chunk_metadatas=[None]
    )

    datasource = TextDatasourceV2([str(tmp_path)])

    assert datasource.schema_needs_file_sample
    assert datasource.infer_schema(sample) == TEXT_SCHEMA
    assert datasource.infer_schema(None) == TEXT_SCHEMA


def test_datasource_infer_schema_adds_partition_and_path_columns(tmp_path):
    first = _write(tmp_path / "year=2023" / "a.txt", "a\n")
    second = _write(tmp_path / "year=2024" / "b.txt", "b\n")
    datasource = TextDatasourceV2(
        [str(tmp_path)],
        partitioning=Partitioning(
            PartitionStyle.HIVE, base_dir=str(tmp_path), field_types={"year": int}
        ),
        include_paths=True,
    )

    schema = datasource.infer_schema(manifest_of(first, second))

    assert schema == pa.schema(
        [(TEXT_COLUMN_NAME, pa.string()), ("year", pa.int64()), ("path", pa.string())]
    )


def test_datasource_infer_schema_with_untyped_root_file(tmp_path):
    root = _write(tmp_path / "root.txt", "a\n")
    nested = _write(tmp_path / "year=2024" / "b.txt", "b\n")
    datasource = TextDatasourceV2(
        [str(tmp_path)],
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
    )

    schema = datasource.infer_schema(manifest_of(root, nested))

    assert schema == pa.schema([(TEXT_COLUMN_NAME, pa.string()), ("year", pa.string())])


def test_datasource_infer_schema_rejects_partition_field_named_text(tmp_path):
    path = _write(tmp_path / "text=a" / "data.txt", "line\n")
    datasource = TextDatasourceV2(
        [str(tmp_path)],
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
    )

    with pytest.raises(ValueError, match="Partition field 'text'"):
        datasource.infer_schema(manifest_of(path))


def test_datasource_filesystem_retries_listing_errors(tmp_path):
    datasource = TextDatasourceV2([str(tmp_path)])

    assert isinstance(datasource.filesystem, RetryingPyFileSystem)
    assert isinstance(datasource.filesystem.unwrap(), LocalFileSystem)


def test_datasource_sizes_read_tasks_without_opening_files(tmp_path):
    datasource = TextDatasourceV2([str(tmp_path)])
    manifest = FileManifest.construct_manifest(
        paths=[str(tmp_path / "missing.txt")], sizes=[4], chunk_metadatas=[None]
    )

    assert datasource.get_file_partitioner(hints=None) is None
    partitioner = datasource.get_file_partitioner(
        hints=PartitionHints(min_bucket_size=0, max_bucket_size=1024, num_buckets=1)
    )
    assert partitioner is not None
    partitioner.add_input(manifest)
    partitioner.finalize()

    assert partitioner.has_partition()
    assert partitioner.next_partition().paths.tolist() == manifest.paths.tolist()


def test_datasource_keeps_caller_paths_for_lineage(tmp_path):
    uri = f"file://{tmp_path}"

    datasource = TextDatasourceV2([uri])

    assert datasource.source_paths == [uri]
    assert datasource.paths == [str(tmp_path)]
    assert datasource.supports_distributed_reads


# -- read_api routing ----------------------------------------------------------


def test_read_text_routes_to_v2_and_forwards_read_options(monkeypatch, tmp_path):
    result = object()
    captured = {}

    def _read_datasource_v2(datasource, **kwargs):
        captured["datasource"] = datasource
        captured["kwargs"] = kwargs
        return result

    monkeypatch.setattr(read_api, "_read_datasource_v2", _read_datasource_v2)
    monkeypatch.setattr(read_api.DataContext.get_current(), "use_datasource_v2", True)
    partition_filter = Mock()

    actual = read_api.read_text(
        str(tmp_path),
        encoding="latin-1",
        drop_empty_lines=False,
        partition_filter=partition_filter,
        include_paths=True,
        file_extensions=["txt"],
        concurrency=4,
        parallelism=2,
        override_num_blocks=3,
        arrow_open_stream_args={"compression": "gzip"},
    )

    datasource = captured["datasource"]
    assert actual is result
    assert isinstance(datasource, TextDatasourceV2)
    assert datasource.paths == [str(tmp_path)]
    assert datasource.file_extensions == ["txt"]
    schema = datasource.infer_schema(None)
    assert schema.names == [TEXT_COLUMN_NAME, "path"]
    path = tmp_path / "data.txt"
    path.write_bytes(gzip.compress("café\n\n".encode("latin-1")))
    reader = datasource.create_scanner(schema).create_reader()
    assert pa.concat_tables(list(reader.read(manifest_of(path)))).to_pylist() == [
        {TEXT_COLUMN_NAME: "café", "path": str(path)},
        {TEXT_COLUMN_NAME: "", "path": str(path)},
    ]
    assert captured["kwargs"]["parallelism"] == 2
    assert captured["kwargs"]["concurrency"] == 4
    assert captured["kwargs"]["partition_filter"] is partition_filter


def test_read_text_routes_to_v1_when_v2_is_disabled(monkeypatch, tmp_path):
    open_stream_args = {"compression": "gzip"}
    result = object()
    captured = {}
    path = str(tmp_path)

    class FakeTextDatasource:
        def __init__(self, *args, **kwargs):
            captured["v1_init_args"] = args
            captured["v1_init_kwargs"] = kwargs

    def _read_datasource(datasource, **kwargs):
        captured["datasource"] = datasource
        captured["kwargs"] = kwargs
        return result

    def _unexpected_v2(*args, **kwargs):
        raise AssertionError("read_text must not route to V2 here")

    monkeypatch.setattr(read_api, "TextDatasource", FakeTextDatasource)
    monkeypatch.setattr(read_api, "read_datasource", _read_datasource)
    monkeypatch.setattr(read_api, "_read_datasource_v2", _unexpected_v2)
    monkeypatch.setattr(read_api.DataContext.get_current(), "use_datasource_v2", False)

    actual = read_api.read_text(
        path,
        include_paths=True,
        parallelism=2,
        override_num_blocks=3,
        arrow_open_stream_args=open_stream_args,
    )

    assert actual is result
    assert isinstance(captured["datasource"], FakeTextDatasource)
    assert captured["v1_init_args"] == (path,)
    assert captured["v1_init_kwargs"]["include_paths"] is True
    assert captured["v1_init_kwargs"]["open_stream_args"] == open_stream_args
    assert captured["kwargs"]["parallelism"] == 2
    assert captured["kwargs"]["override_num_blocks"] == 3


def test_partition_pruner_needs_partitioning_and_predicate():
    spec = Partitioning(PartitionStyle.HIVE, field_names=["year"])
    cases = ({"partitioning": spec}, {"partition_predicate": col("year") == 2024})
    for kwargs in cases:
        scanner = TextScanner(schema=TEXT_SCHEMA, **kwargs)
        assert scanner.pushed_partition_pruner() is None


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
