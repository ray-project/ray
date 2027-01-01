"""Unit tests for the shared byte-stream reader, scanner and datasource,
through a minimal format."""

import io
from pathlib import Path
from typing import Any, Iterator, List, Optional
from unittest.mock import Mock

import pyarrow as pa
import pytest
import snappy
from fsspec.implementations.local import LocalFileSystem as FsspecLocalFileSystem
from pyarrow.fs import FileSystem, FSSpecHandler, LocalFileSystem, PyFileSystem

from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource_v2.common import (
    file_stream_reader as file_stream_reader_mod,
)
from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
    FixedRowsPerFileMetadata,
)
from ray.data._internal.datasource_v2.common.file_stream_scanner import (
    FileStreamScanner,
)
from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
    NonSamplingFileIndexer,
)
from ray.data._internal.datasource_v2.common.synthesized_columns import PathColumn
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.supports_metadata import (
    MetadataType,
)
from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
    ReadUnitPosition,
    SynthesizedColumn,
)
from ray.data._internal.object_extensions.arrow import ArrowPythonObjectArray
from ray.data._internal.untrusted_unpickling import forbid_untrusted_unpickling
from ray.data._internal.util import RetryingPyFileSystem
from ray.data.context import DataContext
from ray.data.datasource.partitioning import (
    HIVE_DEFAULT_PARTITION,
    Partitioning,
    PartitionStyle,
)
from ray.data.expressions import col
from ray.data.tests.unit.datasource_v2.manifest_testing import manifest_of

LINE_SCHEMA = pa.schema([("line", pa.string())])


class LineReader(FileStreamReader):
    """Yields each line of a file as its own one-row table, plus an empty one."""

    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        yield pa.table({"line": pa.array([], type=pa.string())})
        for line in stream.readall().decode().splitlines():
            yield pa.table({"line": [line]})


class ThreadedLineReader(LineReader):
    num_threads_per_task = 2


class LineScanner(FileStreamScanner):
    def create_reader(self) -> LineReader:
        return LineReader(**self._reader_kwargs())


class LineDatasource(FileStreamDatasourceV2):
    def __init__(self, paths: List[str], **kwargs: Any):
        super().__init__(paths, name="Line", **kwargs)

    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        return LINE_SCHEMA

    def create_scanner(
        self,
        schema: pa.Schema,
        filesystem: Optional[FileSystem] = None,
        **options: Any,
    ) -> LineScanner:
        return LineScanner(**self._scanner_kwargs(schema, filesystem, options))


class DeferredLineDatasource(LineDatasource):
    """Plans no schema."""

    def _infer_file_schema(self, sample: Optional[FileManifest]) -> None:
        return None


class OffsetColumn(SynthesizedColumn):
    """Records where each table sits in its file."""

    name = "offset"
    type = pa.int64()

    def compute(self, position: ReadUnitPosition, num_rows: int) -> pa.Array:
        return pa.array(
            [position.rows_before + i for i in range(num_rows)], type=pa.int64()
        )


def _write(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


def _write_bytes(path: Path, content: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


def _snappy_stream_compress(data: bytes) -> bytes:
    out = io.BytesIO()
    snappy.stream_compress(io.BytesIO(data), out)
    return out.getvalue()


def _rows(reader: FileStreamReader, *paths: Path) -> List[dict]:
    tables = list(reader.read(manifest_of(*paths)))
    assert all(table.num_rows > 0 for table in tables)
    return pa.concat_tables(tables).to_pylist() if tables else []


def test_reader_tracks_rows_before_across_the_tables_of_one_file(tmp_path):
    first = _write(tmp_path / "a.txt", "a\nb\n")
    second = _write(tmp_path / "b.txt", "c\n")

    rows = _rows(LineReader(synthesized_columns=(OffsetColumn(),)), first, second)

    assert rows == [
        {"line": "a", "offset": 0},
        {"line": "b", "offset": 1},
        {"line": "c", "offset": 0},
    ]


def test_reader_limit_slices_tables_and_stops_opening_files(tmp_path):
    first = _write(tmp_path / "a.txt", "a\nb\nc\n")
    missing = tmp_path / "missing.txt"
    manifest = FileManifest.construct_manifest(
        paths=[str(first), str(missing)], sizes=[6, 1], chunk_metadatas=[None, None]
    )

    tables = list(LineReader(limit=2).read(manifest))

    assert pa.concat_tables(tables).column("line").to_pylist() == ["a", "b"]


def test_reader_threads_keep_manifest_order(tmp_path):
    files = [_write(tmp_path / f"{i}.txt", f"{i}\n") for i in range(5)]

    rows = _rows(ThreadedLineReader(), *files)

    assert [row["line"] for row in rows] == ["0", "1", "2", "3", "4"]


@pytest.mark.parametrize("setting", ["limit_of_one", "preserve_order"])
def test_reader_reads_one_file_at_a_time_under_a_limit_of_one_or_preserve_order(
    tmp_path, monkeypatch, setting
):
    files = [_write(tmp_path / f"{i}.txt", f"{i}\n") for i in range(3)]
    monkeypatch.setattr(
        file_stream_reader_mod,
        "make_async_gen",
        Mock(side_effect=AssertionError("read with threads")),
    )
    if setting == "preserve_order":
        monkeypatch.setattr(
            DataContext.get_current().execution_options, "preserve_order", True
        )
        reader, expected = ThreadedLineReader(), ["0", "1", "2"]
    else:
        reader, expected = ThreadedLineReader(limit=1), ["0"]

    assert [row["line"] for row in _rows(reader, *files)] == expected


def test_reader_uses_no_more_threads_than_the_limit(tmp_path, monkeypatch):
    files = [_write(tmp_path / f"{i}.txt", f"{i}\n") for i in range(6)]
    monkeypatch.setattr(ThreadedLineReader, "num_threads_per_task", 4)
    spy = Mock(wraps=file_stream_reader_mod.make_async_gen)
    monkeypatch.setattr(file_stream_reader_mod, "make_async_gen", spy)

    rows = _rows(ThreadedLineReader(limit=3), *files)

    assert [row["line"] for row in rows] == ["0", "1", "2"]
    assert spy.call_args.kwargs["num_workers"] == 3


def test_reader_retries_by_reopening_the_file(tmp_path, monkeypatch):
    path = _write(tmp_path / "a.txt", "a\nb\n")
    monkeypatch.setattr(
        DataContext.get_current(), "retried_io_errors", ["flaky storage"]
    )
    monkeypatch.setattr("ray.data._internal.util.time.sleep", lambda _: None)
    opened = []

    class FlakyReader(LineReader):
        def _read_stream(self, stream, path):
            opened.append(path)
            yield from super()._read_stream(stream, path)
            if len(opened) == 1:
                raise OSError("flaky storage")

    rows = _rows(FlakyReader(), path)

    assert [row["line"] for row in rows] == ["a", "b"]
    assert len(opened) == 2


def test_reader_retries_up_to_io_retry_max_attempts_once(
    tmp_path, monkeypatch, restore_data_context
):
    """A ``RetryingPyFileSystem`` around the filesystem adds no retries of its own."""
    path = _write(tmp_path / "a.txt", "a\n")
    ctx = DataContext.get_current()
    ctx.retried_io_errors = ["flaky storage"]
    ctx.io_retry_max_attempts = 3
    monkeypatch.setattr("ray.data._internal.util.time.sleep", lambda _: None)
    opens = []

    class FlakyFileSystem(FsspecLocalFileSystem):
        def _open(self, path, *args, **kwargs):
            opens.append(path)
            raise OSError("flaky storage")

    filesystem = RetryingPyFileSystem.wrap(
        PyFileSystem(FSSpecHandler(FlakyFileSystem())),
        retryable_errors=ctx.retried_io_errors,
    )

    with pytest.raises(OSError, match="flaky storage"):
        list(LineReader(filesystem=filesystem).read(manifest_of(path)))
    assert len(opens) == 3


def test_reader_rejects_chunked_manifests(tmp_path):
    path = _write(tmp_path / "a.txt", "a\n")
    manifest = FileManifest.construct_manifest(
        paths=[str(path)], sizes=[2], chunk_metadatas=[{"size_bytes": 2}]
    )

    with pytest.raises(ValueError, match="reads whole files"):
        list(LineReader().read(manifest))


def test_reader_bad_file_fails_the_read_after_earlier_files(tmp_path):
    good = _write(tmp_path / "a.txt", "a\n")
    bad = _write(tmp_path / "b.txt", "b\n")

    class CorruptReader(LineReader):
        def _read_stream(self, stream, path):
            if path == str(bad):
                raise ValueError(f"corrupt file {path}")
            yield from super()._read_stream(stream, path)

    tables = CorruptReader().read(manifest_of(good, bad))

    assert next(tables).column("line").to_pylist() == ["a"]
    with pytest.raises(ValueError, match="corrupt file"):
        next(tables)


def test_reader_empty_projection_keeps_the_row_count(tmp_path):
    path = _write(tmp_path / "a.txt", "a\nb\n")
    reader = LineScanner(schema=LINE_SCHEMA).prune_columns([]).create_reader()

    table = pa.concat_tables(list(reader.read(manifest_of(path))))

    assert table.column_names == [_BATCH_SIZE_PRESERVING_STUB_COL_NAME]
    assert table.num_rows == 2


def test_reader_raises_on_a_projected_column_the_file_lacks(tmp_path):
    path = _write(tmp_path / "a.txt", "a\n")

    with pytest.raises(ValueError, match="Column 'nope' isn't in the data"):
        _rows(LineReader(columns=["line", "nope"]), path)


@pytest.mark.parametrize(
    "columns",
    [None, ["path", "year", "line"], ["year"]],
    ids=["no_projection", "reordered", "partition_only"],
)
def test_reader_appends_partition_and_synthesized_columns(tmp_path, columns):
    path = _write(tmp_path / "year=2024" / "a.txt", "a\n")
    schema = pa.schema(
        [("line", pa.string()), ("year", pa.int64()), ("path", pa.string())]
    )
    reader = LineReader(
        columns=columns,
        partitioning=Partitioning(
            PartitionStyle.HIVE, base_dir=str(tmp_path), field_types={"year": int}
        ),
        synthesized_columns=(PathColumn(),),
        schema=schema,
    )

    rows = _rows(reader, path)

    expected = {"line": "a", "year": 2024, "path": str(path)}
    wanted = columns or ["line", "year", "path"]
    assert rows == [{name: expected[name] for name in wanted}]


def test_reader_null_fills_partition_columns_of_root_files(tmp_path):
    root = _write(tmp_path / "root.txt", "r\n")
    nested = _write(tmp_path / "year=2024" / "a.txt", "n\n")
    schema = pa.schema([("line", pa.string()), ("year", pa.string())])
    reader = LineReader(
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        schema=schema,
    )

    tables = list(reader.read(manifest_of(root, nested)))

    assert [table.schema for table in tables] == [schema, schema]
    assert pa.concat_tables(tables).to_pylist() == [
        {"line": "r", "year": None},
        {"line": "n", "year": "2024"},
    ]


def test_reader_rejects_a_partition_field_named_like_a_data_column(tmp_path):
    path = _write(tmp_path / "line=a" / "a.txt", "a\n")
    reader = LineReader(
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        schema=LINE_SCHEMA,
    )

    with pytest.raises(ValueError, match="Partition field 'line'"):
        list(reader.read(manifest_of(path)))


def test_reader_drops_partition_keys_the_schema_does_not_plan(tmp_path):
    # The schema's partition columns come from sampled paths; a key only an
    # unsampled path has must not give its block an extra column.
    path = _write(tmp_path / "year=2024" / "a.txt", "a\n")
    reader = LineReader(
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        schema=LINE_SCHEMA,
    )

    table = pa.concat_tables(list(reader.read(manifest_of(path))))

    assert table.equals(pa.table({"line": ["a"]}, schema=LINE_SCHEMA))


def test_reader_applies_partition_predicate_before_opening(tmp_path):
    root = _write(tmp_path / "root.txt", "r\n")
    nested = _write(tmp_path / "year=2024" / "a.txt", "n\n")
    opened = []

    class CountingReader(LineReader):
        def _open_stream(self, path):
            opened.append(path)
            return super()._open_stream(path)

    reader = CountingReader(
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        partition_predicate=col("year").is_null(),
        schema=pa.schema([("line", pa.string()), ("year", pa.string())]),
    )

    assert _rows(reader, root, nested) == [{"line": "r", "year": None}]
    assert opened == [str(root)]


def test_reader_passes_open_stream_args_to_the_stream(tmp_path):
    path = _write_bytes(tmp_path / "data.txt", _snappy_stream_compress(b"hello\n"))

    rows = _rows(LineReader(open_stream_args={"compression": "snappy"}), path)

    assert rows == [{"line": "hello"}]


def test_reader_rejects_pickled_object_columns(tmp_path):
    path = _write(tmp_path / "a.txt", "a\n")

    class PickledReader(LineReader):
        def _read_stream(self, stream, path):
            yield pa.table({"obj": ArrowPythonObjectArray.from_objects([object()])})

    # Read tasks run under this guard, which is what makes the check raise.
    with forbid_untrusted_unpickling():
        with pytest.raises(ValueError, match="arrow_pickled_object"):
            list(PickledReader().read(manifest_of(path)))


def test_scanner_metadata_row_count_is_exact_until_a_pushdown_drops_rows():
    scanner = LineScanner(
        schema=pa.schema([("line", pa.string()), ("year", pa.int64())]),
        partitioning=Partitioning(
            PartitionStyle.HIVE, base_dir="/data", field_names=["year"]
        ),
    )

    assert scanner.metadata_row_count_is_exact()
    assert scanner.prune_columns([]).metadata_row_count_is_exact()
    assert not scanner.push_limit(1).metadata_row_count_is_exact()
    assert not scanner.prune_partitions(
        col("year") == 2024
    ).metadata_row_count_is_exact()


def test_fixed_rows_per_file_metadata_counts_without_opening_files(tmp_path):
    class TwoRowReader(LineReader, FixedRowsPerFileMetadata):
        rows_per_file = 2

    manifest = FileManifest.construct_manifest(
        paths=[str(tmp_path / "missing1.txt"), str(tmp_path / "missing2.txt")],
        sizes=[1, None],
        chunk_metadatas=[None, None],
    )
    reader = TwoRowReader()

    assert [m.num_rows for m in reader.read_metadata(manifest)] == [2, 2]
    assert reader.available_metadata() == {MetadataType.NUM_ROWS}


def test_scanner_options_and_pushdowns_reach_the_reader(tmp_path):
    kept = _write_bytes(
        tmp_path / "year=2024" / "a.txt.snappy", _snappy_stream_compress(b"a\n")
    )
    dropped = _write(tmp_path / "year=2023" / "b.txt", "b\n")
    second = _write(tmp_path / "year=2024" / "c.txt", "c\n")
    schema = pa.schema(
        [("line", pa.string()), ("year", pa.int64()), ("path", pa.string())]
    )
    scanner = (
        LineScanner(
            schema=schema,
            synthesized_columns=(PathColumn(),),
            partitioning=Partitioning(
                PartitionStyle.HIVE, base_dir=str(tmp_path), field_names=["year"]
            ),
        )
        .prune_columns(["path", "line"])
        .push_limit(1)
        .prune_partitions(col("year") == 2024)
    )

    pruned = scanner.prune_input_split(manifest_of(kept, dropped, second))
    rows = pa.concat_tables(list(scanner.create_reader().read(pruned))).to_pylist()

    assert scanner.read_schema() == pa.schema(
        [("path", pa.string()), ("line", pa.string())]
    )
    assert pruned.paths.tolist() == [str(kept), str(second)]
    assert rows == [{"path": str(kept), "line": "a"}]


def test_datasource_schema_adds_partition_and_path_columns(tmp_path):
    sample = FileManifest.construct_manifest(
        paths=[str(tmp_path / "year=2024" / "missing.txt")],
        sizes=[1],
        chunk_metadatas=[None],
    )
    datasource = LineDatasource(
        [str(tmp_path)],
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        include_paths=True,
    )

    assert datasource.infer_schema(sample) == pa.schema(
        [("line", pa.string()), ("year", pa.string()), ("path", pa.string())]
    )
    assert LineDatasource([str(tmp_path)]).infer_schema(None) == LINE_SCHEMA


def test_datasource_rejects_a_partition_field_named_like_a_data_column(tmp_path):
    sample = FileManifest.construct_manifest(
        paths=[str(tmp_path / "line=a" / "missing.txt")],
        sizes=[1],
        chunk_metadatas=[None],
    )
    datasource = LineDatasource(
        [str(tmp_path)],
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
    )

    with pytest.raises(ValueError, match="Partition field 'line'"):
        datasource.infer_schema(sample)


def test_datasource_lists_empty_files(tmp_path):
    empty = _write(tmp_path / "empty.txt", "")
    indexer = LineDatasource([str(tmp_path)])._get_file_indexer()
    whole_file_indexer = indexer.as_whole_file_indexer()
    assert isinstance(indexer, NonSamplingFileIndexer)
    assert isinstance(whole_file_indexer, NonSamplingFileIndexer)

    listed = [
        [
            (info.path, info.size)
            for info in each.list_file_infos(
                pa.array([str(tmp_path)]), filesystem=LocalFileSystem()
            )
        ]
        for each in (indexer, whole_file_indexer)
    ]

    assert listed == [[(str(empty), 0)], [(str(empty), 0)]]


def test_datasource_may_leave_the_schema_to_the_first_block(tmp_path):
    path = _write(tmp_path / "year=2024" / "a.txt", "a\n")
    datasource = DeferredLineDatasource(
        [str(tmp_path)],
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        include_paths=True,
    )

    assert datasource.infer_schema(manifest_of(path)) is None
    scanner = datasource.create_scanner(None)
    assert scanner.read_schema() is None
    pruned = scanner.prune_columns(["line", "year", "path"])
    assert pruned.read_schema() is None
    assert _rows(pruned.create_reader(), path) == [
        {"line": "a", "year": "2024", "path": str(path)}
    ]


def test_datasource_without_a_schema_types_partitions_from_field_types(tmp_path):
    # With no planned schema, the reader and the listing-time pruner take the
    # partition types from ``field_types``.
    typed = _write(tmp_path / "year=2024" / "a.txt", "a\n")
    older = _write(tmp_path / "year=2023" / "b.txt", "b\n")
    null = _write(tmp_path / f"year={HIVE_DEFAULT_PARTITION}" / "c.txt", "c\n")
    datasource = DeferredLineDatasource(
        [str(tmp_path)],
        partitioning=Partitioning(
            PartitionStyle.HIVE,
            base_dir=str(tmp_path),
            field_types={"year": int},
            null_fallback=HIVE_DEFAULT_PARTITION,
        ),
    )
    scanner = datasource.create_scanner(datasource.infer_schema(manifest_of(typed)))
    manifest = manifest_of(typed, older, null)

    table = pa.concat_tables(list(scanner.create_reader().read(manifest)))
    assert table.column("year").type == pa.int64()
    assert table.column("year").to_pylist() == [2024, 2023, None]

    filtered = scanner.prune_partitions(col("year") > 2023)
    pruned = filtered.prune_input_split(manifest)
    rows = pa.concat_tables(list(filtered.create_reader().read(pruned))).to_pylist()
    assert rows == [{"line": "a", "year": 2024}]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
