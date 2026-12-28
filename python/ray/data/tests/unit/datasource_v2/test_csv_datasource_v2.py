"""Unit tests for the CSV datasource on DataSourceV2."""

import collections
import dataclasses
import gzip
import io
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.csv as pcsv
import pytest
from pyarrow.fs import LocalFileSystem

import ray.cloudpickle as cloudpickle
import ray.data.read_api as read_api
from ray.data._internal.datasource_v2.common.line_chunk_file_indexer import (
    LineChunkFileIndexer,
)
from ray.data._internal.datasource_v2.common.listing_utils import batch_file_infos
from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
    NonSamplingFileIndexer,
)
from ray.data._internal.datasource_v2.common.round_robin_partitioner import (
    RoundRobinPartitioner,
)
from ray.data._internal.datasource_v2.common.size_estimators import (
    OnDiskSizeEstimator,
)
from ray.data._internal.datasource_v2.formats.csv import csv_datasource_v2
from ray.data._internal.datasource_v2.formats.csv.csv_datasource_v2 import (
    CsvDatasourceV2,
    CsvFileIndexer,
)
from ray.data._internal.datasource_v2.formats.csv.csv_file_reader import (
    _QUOTE_SCAN_BUFFER_BYTES,
    FIRST_BLOCK_SCHEMA_KEY,
    _chunk_ends_in_quoted_value,
    invalid_csv_chunk_error,
)
from ray.data._internal.datasource_v2.formats.csv.header_reader import HeaderReader
from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.file_partitioner import PartitionHints
from ray.data._internal.datasource_v2.interfaces.read_units import (
    ReadUnit,
    ReadUnitFragment,
)
from ray.data._internal.util import RetryingPyFileSystem
from ray.data.context import DataContext
from ray.data.datasource.partitioning import (
    HIVE_DEFAULT_PARTITION,
    Partitioning,
    PartitionStyle,
)


def _write(path, text: str) -> str:
    path.write_text(text)
    return str(path)


def _read_tables(
    datasource: CsvDatasourceV2,
    paths,
    columns: Optional[Tuple[str, ...]] = None,
    schema: Optional[pa.Schema] = None,
) -> List[pa.Table]:
    """List, plan and read ``paths`` in-process, as one read task."""
    sample = FileManifest.construct_manifest(
        paths=paths,
        sizes=[datasource.filesystem.get_file_info(p).size for p in paths],
        chunk_metadatas=[None] * len(paths),
    )
    schema = schema or datasource.infer_schema(sample)
    manifest = FileManifest.concat(
        list(
            datasource._get_file_indexer().list_files(
                pa.array(paths), filesystem=datasource.filesystem
            )
        )
    )
    scanner = datasource.create_scanner(
        schema=schema, partitioning=datasource.resolve_partitioning(sample)
    )
    if columns is not None:
        scanner = dataclasses.replace(scanner, columns=columns)
    reader = scanner.create_reader()
    return list(reader.read(manifest))


def _read_all(
    datasource: CsvDatasourceV2,
    paths,
    columns: Optional[Tuple[str, ...]] = None,
    schema: Optional[pa.Schema] = None,
) -> pa.Table:
    return pa.concat_tables(
        _read_tables(datasource, paths, columns, schema), promote_options="permissive"
    )


def _first_block_schema(chunk_metadata: Dict[str, Any]) -> pa.Schema:
    return pa.ipc.read_schema(pa.py_buffer(chunk_metadata[FIRST_BLOCK_SCHEMA_KEY]))


@pytest.fixture(autouse=True)
def inline_header_reads(monkeypatch):
    # Header reads stay in this process; the actor pool is covered in
    # ``tests/datasource_v2/test_csv_header_listing.py``.
    monkeypatch.setenv("RAY_DATA_CSV_HEADER_NUM_ACTORS", "0")


@pytest.fixture
def small_chunks(monkeypatch):
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", "64")


def test_reads_every_row_of_a_split_file_once(tmp_path, small_chunks):
    path = _write(
        tmp_path / "a.csv", "id,name\n" + "".join(f"{i},n{i}\n" for i in range(300))
    )
    datasource = CsvDatasourceV2([path])
    assert isinstance(datasource._get_file_indexer(), LineChunkFileIndexer)

    table = _read_all(datasource, [path])

    assert sorted(table.column("id").to_pylist()) == list(range(300))
    assert table.column_names == ["id", "name"]


@pytest.fixture
def small_first_block(small_chunks):
    """CSV arguments whose first block is a few rows of a split file."""
    return {"read_options": pcsv.ReadOptions(block_size=32)}


@pytest.mark.parametrize(
    "first, later",
    [
        ("SW1A 1AA", "02139"),
        ("x", "NA"),
        ("x", ""),
        ("x", "true"),
        ("x", "2024-01-01"),
        ("4.5", "4"),
        ("2024-01-01 00:00:00", "2024-01-02"),
        ("1", "NA"),
        ("", "NA"),
    ],
)
def test_split_files_keep_the_types_of_the_first_block(
    tmp_path, small_first_block, first, later
):
    # The later pieces hold only ``later``, which alone suggests another type.
    rows = f"1,{first}\n" * 20 + f"2,{later}\n" * 60
    path = _write(tmp_path / "a.csv", "id,x\n" + rows)
    # V1 reads the file this way.
    with pcsv.open_csv(path, **small_first_block) as file:
        expected = file.read_all()

    tables = _read_tables(
        CsvDatasourceV2([path], arrow_csv_args=small_first_block), [path]
    )

    assert len(tables) > 2
    assert {table.schema for table in tables} == {expected.schema}
    assert pa.concat_tables(tables).to_pydict() == expected.to_pydict()


@pytest.mark.parametrize(
    "first, later",
    [
        ("1", "1.5"),
        ("1", "SW1A 1AA"),
        ("1", "12345678901234567890"),
        ("1.5", "x"),
        ("", "02139"),
    ],
)
def test_raises_when_a_later_value_does_not_fit_the_first_block(
    tmp_path, small_first_block, first, later
):
    path = _write(
        tmp_path / "a.csv", "id,x\n" + f"1,{first}\n" * 20 + f"2,{later}\n" * 60
    )
    with pytest.raises(pa.ArrowInvalid), pcsv.open_csv(
        path, **small_first_block
    ) as file:
        file.read_all()

    with pytest.raises(ValueError, match=r"a\.csv.*column_types"):
        _read_all(CsvDatasourceV2([path], arrow_csv_args=small_first_block), [path])


@pytest.mark.parametrize(
    "include_columns, columns", [(["id"], None), ([], ("id",)), ([], ())]
)
def test_ignores_later_values_of_a_column_that_is_not_read(
    tmp_path, small_first_block, include_columns, columns
):
    path = _write(tmp_path / "a.csv", "id,x\n" + "1,1\n" * 20 + "2,abc\n" * 60)
    datasource = CsvDatasourceV2(
        [path],
        arrow_csv_args={
            **small_first_block,
            "convert_options": pcsv.ConvertOptions(include_columns=include_columns),
        },
    )

    assert _read_all(datasource, [path], columns=columns).num_rows == 80


def test_column_types_win_over_the_types_of_the_first_block(
    tmp_path, small_first_block
):
    path = _write(tmp_path / "a.csv", "x,y,z\n" + "1,1.5,\n" * 20 + "01,2,02139\n" * 60)
    types = {"x": pa.string(), "y": pa.float32(), "z": pa.string()}
    datasource = CsvDatasourceV2(
        [path],
        arrow_csv_args={
            **small_first_block,
            "convert_options": pcsv.ConvertOptions(column_types=types),
        },
    )

    tables = _read_tables(datasource, [path])

    assert {table.schema for table in tables} == {pa.schema(types)}
    assert pa.concat_tables(tables).to_pydict() == {
        "x": ["1"] * 20 + ["01"] * 60,
        "y": [1.5] * 20 + [2] * 60,
        "z": [""] * 20 + ["02139"] * 60,
    }


def test_each_split_file_keeps_its_own_types_in_a_projected_read(
    tmp_path, small_first_block
):
    doubles = _write(tmp_path / "a.csv", "id,x\n" + "1,1.5\n" * 20 + "1,2\n" * 60)
    ints = _write(tmp_path / "b.csv", "x,id\n" + "7,1\n" * 20 + "NA,1\n" * 60)
    paths = [doubles, ints]

    tables = _read_tables(
        CsvDatasourceV2(paths, arrow_csv_args=small_first_block), paths, columns=("x",)
    )

    values = collections.Counter(
        (str(table.schema.field("x").type), value)
        for table in tables
        for value in table.column("x").to_pylist()
    )
    assert values == {
        ("double", 1.5): 20,
        ("double", 2.0): 60,
        ("int64", 7): 20,
        ("int64", None): 60,
    }


@pytest.mark.parametrize(
    "read_options",
    [
        pcsv.ReadOptions(column_names=["id", "name"]),
        pcsv.ReadOptions(autogenerate_column_names=True),
    ],
)
def test_reads_headerless_files_in_chunks(tmp_path, small_chunks, read_options):
    # Eight bytes a row, so the last chunk is one row, which has no newline.
    rows = {i: f"{'n' if i < 200 else '0'}{i % 100:02}" for i in range(100, 301)}
    path = _write(tmp_path / "a.csv", "\n".join(f"{i},{rows[i]}" for i in rows))
    datasource = CsvDatasourceV2([path], arrow_csv_args={"read_options": read_options})
    assert isinstance(datasource._get_file_indexer(), CsvFileIndexer)

    table = _read_all(datasource, [path])

    values = zip(*(column.to_pylist() for column in table.columns))
    assert list(values) == list(rows.items())


def test_names_a_split_file_from_its_own_header(tmp_path, small_chunks):
    first = _write(tmp_path / "a.csv", "id,name\n1,x\n")
    second = _write(
        tmp_path / "b.csv", "name,id\n" + "".join(f"n{i},{i}\n" for i in range(100))
    )

    table = _read_all(CsvDatasourceV2([first, second]), [first, second])

    rows = {(row["id"], row["name"]) for row in table.to_pylist()}
    assert rows == {(1, "x")} | {(i, f"n{i}") for i in range(100)}


@pytest.fixture
def provisioned_actors(monkeypatch):
    """Record the header actors a listing starts, without starting any."""
    provisioned = []

    class _FakeActorClass:
        @staticmethod
        def options(**_options):
            class _Builder:
                @staticmethod
                def remote(**kwargs):
                    provisioned.append(kwargs)
                    return object()

            return _Builder

    monkeypatch.setattr(csv_datasource_v2, "HeaderReaderActor", _FakeActorClass)
    monkeypatch.setenv("RAY_DATA_CSV_HEADER_NUM_ACTORS", "2")
    return provisioned


@pytest.mark.parametrize("chunk_bytes", ["1073741824", "64"], ids=["whole", "split"])
def test_starts_no_actors_for_few_split_files(
    tmp_path, monkeypatch, provisioned_actors, chunk_bytes
):
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", chunk_bytes)
    monkeypatch.setenv("RAY_DATA_CSV_HEADER_BATCH_SIZE", "3")
    paths = [
        _write(tmp_path / f"{i}.csv", f"id{i},x\n" + "1,2\n" * 50) for i in range(3)
    ]
    datasource = CsvDatasourceV2(paths)

    manifest = FileManifest.concat(
        list(
            datasource._get_file_indexer().list_files(
                pa.array(paths), filesystem=datasource.filesystem
            )
        )
    )

    assert provisioned_actors == []
    names = {
        tuple(_first_block_schema(metadata).names)
        for metadata in manifest.file_chunk_metadatas
        if metadata is not None
    }
    assert names == (
        set() if chunk_bytes != "64" else {(f"id{i}", "x") for i in range(3)}
    )


def test_lists_a_split_file_with_its_column_names(tmp_path, small_chunks):
    split = _write(tmp_path / "a.csv", '"order id",amount\n' + "1,2\n" * 100)
    whole = _write(tmp_path / "b.csv", "x\n1\n")
    datasource = CsvDatasourceV2([split, whole])
    indexer = datasource._get_file_indexer()
    assert isinstance(indexer, CsvFileIndexer)

    manifest = FileManifest.concat(
        list(
            indexer.list_files(
                pa.array([split, whole]), filesystem=datasource.filesystem
            )
        )
    )

    names = [
        None if metadata is None else tuple(_first_block_schema(metadata).names)
        for metadata in manifest.file_chunk_metadatas
    ]
    assert names.count(None) == 1
    assert set(names) - {None} == {("order id", "amount")}


def test_header_reader_reads_each_files_header(tmp_path):
    # ``HeaderReader`` is a plain class, unit-tested here as ``FooterReader``
    # is; the indexer runs it as an actor pool.
    filesystem = LocalFileSystem()
    reader = HeaderReader(
        filesystem=filesystem,
        read_options=pcsv.ReadOptions(),
        parse_options=pcsv.ParseOptions(invalid_row_handler=lambda row: "skip"),
        # ``include_columns`` doesn't drop names from a header.
        convert_options=pcsv.ConvertOptions(include_columns=["x"]),
        io_concurrency=2,
    )
    # An actor gets the options pickled, and still skips the invalid row.
    reader = cloudpickle.loads(cloudpickle.dumps(reader))
    paths = [_write(tmp_path / f"{i}.csv", f"id{i},x\n1,a\n1,a,b\n") for i in range(3)]
    files = [
        FileInfo(path=path, size=filesystem.get_file_info(path).size) for path in paths
    ]

    schemas = [
        pa.schema([(f"id{i}", pa.int64()), ("x", pa.string())]) for i in range(3)
    ]
    assert reader.read_header(files[0]) == schemas[0]
    assert reader.read_headers(files) == schemas


@pytest.mark.parametrize(
    "chunk_bytes, column_types",
    [
        # Every piece takes the types of the first MiB, which has no notes.
        (str(4 << 20), {"note": pa.string(), "price": pa.float64()}),
        (str(8 << 20), {}),
    ],
    ids=["split", "whole"],
)
def test_reads_values_whose_type_shows_after_the_first_block(
    tmp_path, monkeypatch, chunk_bytes, column_types
):
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", chunk_bytes)

    def rows(note: str, price: str) -> str:
        return "".join(f"{i},{'x' * 60},{note},{price}\n" for i in range(30_000))

    path = _write(
        tmp_path / "a.csv", "id,pad,note,price\n" + rows("", "10") + rows("late", "7.5")
    )
    convert_options = pcsv.ConvertOptions(column_types=column_types)

    table = _read_all(
        CsvDatasourceV2([path], arrow_csv_args={"convert_options": convert_options}),
        [path],
    )

    assert table.column("note").to_pylist().count("late") == 30_000
    assert collections.Counter(table.column("price").to_pylist()) == {
        10: 30_000,
        7.5: 30_000,
    }


@pytest.mark.parametrize("chunk_bytes", ["64", "1073741824"], ids=["split", "whole"])
@pytest.mark.parametrize("country_first", [False, True])
def test_reads_a_file_holding_its_partition_column(
    tmp_path, monkeypatch, chunk_bytes, country_first
):
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", chunk_bytes)
    partition_dir = tmp_path / "country=US"
    partition_dir.mkdir()
    rows = [("country", "id")] + [("US", str(i)) for i in range(100)]
    path = _write(
        partition_dir / "a.csv",
        "".join(",".join(row if country_first else row[::-1]) + "\n" for row in rows),
    )

    table = _read_all(
        CsvDatasourceV2([path], partitioning=Partitioning(PartitionStyle.HIVE)),
        [path],
    )

    assert table.column_names == (
        ["country", "id"] if country_first else ["id", "country"]
    )
    assert sorted(table.column("id").to_pylist()) == list(range(100))
    assert set(table.column("country").to_pylist()) == {"US"}


@pytest.mark.parametrize("chunk_bytes", ["64", "1073741824"], ids=["split", "whole"])
def test_raises_when_a_file_column_differs_from_its_partition_value(
    tmp_path, monkeypatch, chunk_bytes
):
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", chunk_bytes)
    partition_dir = tmp_path / "country=US"
    partition_dir.mkdir()
    rows = ["id,country"] + [f"{i},{'US' if i else 'CA'}" for i in range(100)]
    path = _write(partition_dir / "a.csv", "\n".join(rows) + "\n")

    with pytest.raises(ValueError, match="Partition column country exists"):
        _read_all(
            CsvDatasourceV2([path], partitioning=Partitioning(PartitionStyle.HIVE)),
            [path],
        )


@pytest.mark.parametrize("chunk_bytes", ["64", "1073741824"], ids=["split", "whole"])
def test_raises_when_a_projected_file_column_differs_from_its_partition_value(
    tmp_path, monkeypatch, chunk_bytes
):
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", chunk_bytes)
    partition_dir = tmp_path / "country=US"
    partition_dir.mkdir()
    path = _write(
        partition_dir / "a.csv",
        "id,country\n" + "".join(f"{i},CA\n" for i in range(100)),
    )
    datasource = CsvDatasourceV2([path], partitioning=Partitioning(PartitionStyle.HIVE))

    with pytest.raises(ValueError, match="Partition column country exists"):
        _read_all(datasource, [path], columns=("country", "id"))


@pytest.mark.parametrize(
    "rows, matches",
    [("1,\n2,\n", True), ("1,a\n2,\n", False)],
    ids=["all-null-column", "partly-null-column"],
)
def test_null_partition_value_matches_only_an_all_null_file_column(
    tmp_path, rows, matches
):
    partition_dir = tmp_path / f"grp={HIVE_DEFAULT_PARTITION}"
    partition_dir.mkdir()
    path = _write(partition_dir / "a.csv", "id,grp\n" + rows)
    datasource = CsvDatasourceV2(
        [path],
        partitioning=Partitioning(
            PartitionStyle.HIVE, null_fallback=HIVE_DEFAULT_PARTITION
        ),
    )

    if matches:
        assert _read_all(datasource, [path]).column("grp").to_pylist() == [None, None]
    else:
        with pytest.raises(ValueError, match="Partition column grp exists"):
            _read_all(datasource, [path])


@pytest.mark.parametrize(
    "arrow_csv_args",
    [
        {"parse_options": pcsv.ParseOptions(newlines_in_values=True)},
        {"parse_options": pcsv.ParseOptions(escape_char="\\")},
        {"read_options": pcsv.ReadOptions(skip_rows=1)},
        {"read_options": pcsv.ReadOptions(skip_rows_after_names=1)},
        {"read_options": pcsv.ReadOptions(encoding="utf-16")},
    ],
)
def test_reads_files_whole_when_rows_may_not_end_at_newlines(arrow_csv_args):
    datasource = CsvDatasourceV2(["/tmp"], arrow_csv_args=arrow_csv_args)
    indexer = datasource._get_file_indexer()
    assert type(indexer) is NonSamplingFileIndexer


def test_hints_newlines_in_values_when_a_piece_fails_to_parse(tmp_path, monkeypatch):
    # The first piece ends inside a quoted value; the second piece's first
    # row then holds more fields than the header names, so pyarrow raises
    # and the reader points at ``newlines_in_values``. The chunk boundary
    # is placed right before the value's second half.
    head = "id,note\n" + "".join(f'{i},"short"\n' for i in range(4)) + '4,"multi\n'
    tail = 'w,x,y,z"\n' + "".join(f'{i},"short"\n' for i in range(5, 20))
    path = _write(tmp_path / "a.csv", head + tail)
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", str(len(head)))

    with pytest.raises(ValueError, match="newlines_in_values"):
        _read_all(CsvDatasourceV2([path]), [path])


@pytest.mark.parametrize("quote_char", ['"', "'"])
@pytest.mark.parametrize("newline", ["\n", "\r\n"])
@pytest.mark.parametrize("double_quote", [True, False])
@pytest.mark.parametrize("literal_quote", [False, True])
def test_rejects_a_chunk_ending_inside_a_quoted_value(
    tmp_path, monkeypatch, quote_char, newline, double_quote, literal_quote
):
    # Both pieces parse successfully in isolation, turning one quoted row into
    # two rows. A quote in an unquoted field also defeats a quote-count check.
    head = f"text{newline}"
    if literal_quote:
        head += f"5{quote_char} pipe{newline}"
    head += f"{quote_char}first{newline}"
    tail = f"second{quote_char}{newline}plain{newline}"
    path = _write(tmp_path / "a.csv", head + tail)
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", str(len(head)))
    parse_options = pcsv.ParseOptions(quote_char=quote_char, double_quote=double_quote)

    with pytest.raises(ValueError, match="newlines_in_values"):
        _read_all(
            CsvDatasourceV2([path], arrow_csv_args={"parse_options": parse_options}),
            [path],
        )

    # The documented workaround must retain the original multi-line value.
    parse_options.newlines_in_values = True
    table = _read_all(
        CsvDatasourceV2([path], arrow_csv_args={"parse_options": parse_options}),
        [path],
    )
    expected = ([f"5{quote_char} pipe"] if literal_quote else []) + [
        f"first{newline}second",
        "plain",
    ]
    assert table.column("text").to_pylist() == expected


@pytest.mark.parametrize(
    "quote_char,values",
    [
        pytest.param('"', ['5" pipe', "5' pipe", "plain"], id="double_quotes"),
        pytest.param("'", ['5" pipe', "5' pipe", "plain"], id="single_quotes"),
        pytest.param(
            False, ['5" pipe', "5' pipe", '"unfinished', "plain"], id="disabled"
        ),
    ],
)
def test_split_files_preserve_quotes_in_unquoted_values(
    tmp_path, small_chunks, quote_char, values
):
    values = values * 40
    path = _write(tmp_path / "a.csv", "text\n" + "\n".join(values))

    table = _read_all(
        CsvDatasourceV2(
            [path],
            arrow_csv_args={"parse_options": pcsv.ParseOptions(quote_char=quote_char)},
        ),
        [path],
    )

    assert table.column("text").to_pylist() == values


@pytest.mark.parametrize(
    "prefix,expected",
    [
        pytest.param(b"", False, id="unquoted"),
        pytest.param(b"'", True, id="open_quote"),
    ],
)
def test_quote_free_tail_respects_chunk_boundaries(prefix, expected):
    # Both adjacent chunks contain a quote. Only the opening quote inside
    # this chunk can make its final newline part of a field.
    chunk = prefix + b"x" * _QUOTE_SCAN_BUFFER_BYTES + b"\n"
    adjacent = b"'\n"
    lines = memoryview(adjacent + chunk + adjacent)[len(adjacent) : -len(adjacent)]
    assert (
        _chunk_ends_in_quoted_value(lines, pcsv.ParseOptions(quote_char="'"))
        == expected
    )


@pytest.mark.parametrize("delimiter", [",", ";"])
def test_split_files_preserve_escaped_quotes(tmp_path, small_chunks, delimiter):
    path = _write(
        tmp_path / "a.csv",
        f"id{delimiter}text\n"
        + "".join(f'{i}{delimiter}"said ""hello"""\n' for i in range(40)),
    )

    table = _read_all(
        CsvDatasourceV2(
            [path],
            arrow_csv_args={"parse_options": pcsv.ParseOptions(delimiter=delimiter)},
        ),
        [path],
    )

    assert table.column("text").to_pylist() == ['said "hello"'] * 40


@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_rejects_a_cut_value_after_a_long_run_of_escaped_quotes(
    tmp_path, monkeypatch, newline
):
    head = (
        f"text{newline}" + '"' * (2 * _QUOTE_SCAN_BUFFER_BYTES + 1) + f"first{newline}"
    )
    path = _write(tmp_path / "a.csv", head + f'second"{newline}')
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", str(len(head)))

    with pytest.raises(ValueError, match="newlines_in_values"):
        _read_all(CsvDatasourceV2([path]), [path])


def test_split_files_preserve_many_empty_quoted_values(tmp_path, monkeypatch):
    path = _write(tmp_path / "a.csv", "text\n" + '""\n' * 100000)
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", "131072")

    table = _read_all(CsvDatasourceV2([path]), [path])

    assert table.num_rows == 100000


@pytest.mark.parametrize(
    "message, hint",
    [
        ("CSV parse error: Expected 2 columns, got 4: ...", "newlines_in_values"),
        ("CSV conversion error to int64: invalid value 'abc'", "column_types"),
    ],
    ids=["column_count", "conversion"],
)
def test_hints_at_the_option_that_avoids_an_error(message, hint):
    error = invalid_csv_chunk_error("a.csv", pa.ArrowInvalid(message))

    assert message in str(error)
    hints = [h for h in ("newlines_in_values", "column_types") if h in str(error)]
    assert hints == [hint]


@pytest.mark.parametrize("chunk_bytes", ["64", "1073741824"], ids=["split", "whole"])
@pytest.mark.parametrize(
    "include_columns, names",
    [(["b"], ["b"]), (["c", "a"], ["c", "a"])],
    ids=["one", "reordered"],
)
def test_reads_only_the_included_columns(
    tmp_path, monkeypatch, chunk_bytes, include_columns, names
):
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", chunk_bytes)
    path = _write(
        tmp_path / "a.csv", "a,b,c\n" + "".join(f"{i},{i},{i}\n" for i in range(100))
    )
    datasource = CsvDatasourceV2(
        [path],
        arrow_csv_args={
            "convert_options": pcsv.ConvertOptions(include_columns=include_columns)
        },
    )

    table = _read_all(datasource, [path])

    assert table.column_names == names
    assert sorted(table.column(names[0]).to_pylist()) == list(range(100))


@pytest.mark.parametrize("name", ["a.csv", "a.csv.gz"], ids=["plain", "gzip"])
def test_projects_a_column_outside_include_columns(tmp_path, name):
    path = str(tmp_path / name)
    text = b"id,name\n1,a\n"
    with open(path, "wb") as f:
        f.write(gzip.compress(text) if name.endswith(".gz") else text)
    datasource = CsvDatasourceV2(
        [path],
        arrow_csv_args={"convert_options": pcsv.ConvertOptions(include_columns=["id"])},
    )

    table = _read_all(datasource, [path], columns=("id", "name"))

    assert table.to_pylist() == [{"id": 1, "name": "a"}]


@pytest.mark.parametrize("name", ["a.csv.gz", "a.CSV.GZ"])
def test_checks_a_partition_column_outside_include_columns_in_a_gzip_file(
    tmp_path, name
):
    partition_dir = tmp_path / "country=US"
    partition_dir.mkdir()
    path = str(partition_dir / name)
    with open(path, "wb") as f:
        f.write(gzip.compress(b"id,country\n1,CA\n"))
    datasource = CsvDatasourceV2(
        [path],
        partitioning=Partitioning(PartitionStyle.HIVE),
        arrow_csv_args={"convert_options": pcsv.ConvertOptions(include_columns=["id"])},
    )

    with pytest.raises(ValueError, match="Partition column country exists"):
        _read_all(datasource, [path], columns=("country", "id"))


@pytest.mark.parametrize(
    "name,compress",
    [
        ("a.csv.gz", gzip.compress),
        ("a.CSV.GZ", gzip.compress),
        ("a.csv.br", pa.Codec("brotli").compress),
        ("a.csv.zst", pa.Codec("zstd").compress),
    ],
)
def test_reads_compressed_files_whole(tmp_path, small_chunks, name, compress):
    path = str(tmp_path / name)
    with open(path, "wb") as f:
        f.write(compress(b"id\n" + b"".join(b"%d\n" % i for i in range(200))))
    table = _read_all(CsvDatasourceV2([path]), [path])
    assert sorted(table.column("id").to_pylist()) == list(range(200))


def test_streams_a_compressed_file_with_projection_and_null_fill(tmp_path):
    path = str(tmp_path / "a.csv.gz")
    with open(path, "wb") as f:
        f.write(gzip.compress(b"id,name\n0,n0\n1,n1\n"))

    table = _read_all(
        CsvDatasourceV2([path]),
        [path],
        columns=("name", "missing"),
        schema=pa.schema([("id", pa.int64())]),
    )

    assert table.to_pylist() == [
        {"name": "n0", "missing": None},
        {"name": "n1", "missing": None},
    ]


class CountingStream:
    closed = False

    def __init__(self, stream):
        self._stream = stream
        self.bytes_read = 0

    def read(self, n=-1):
        data = self._stream.read(n)
        self.bytes_read += len(data)
        return data


@pytest.fixture
def open_csv_calls(monkeypatch):
    """The ``(stream, convert_options)`` of each ``pcsv.open_csv`` call."""
    calls = []
    open_csv = pcsv.open_csv

    def spy_open_csv(stream, *args, **kwargs):
        stream = CountingStream(stream)
        calls.append((stream, kwargs["convert_options"]))
        return open_csv(stream, *args, **kwargs)

    monkeypatch.setattr(pcsv, "open_csv", spy_open_csv)
    return calls


@pytest.mark.parametrize("partitioned", [False, True], ids=["plain", "hive"])
def test_streams_a_compressed_file_converting_only_the_projected_columns(
    tmp_path, open_csv_calls, partitioned
):
    directory = tmp_path / "country=US" if partitioned else tmp_path
    directory.mkdir(exist_ok=True)
    path = str(directory / "a.csv.gz")
    with open(path, "wb") as f:
        f.write(gzip.compress(b"id,name,extra\n1,a,x\n"))
    datasource = CsvDatasourceV2(
        [path], partitioning=Partitioning(PartitionStyle.HIVE) if partitioned else None
    )
    columns = ("name", "missing") + (("country",) if partitioned else ())

    table = _read_all(datasource, [path], columns=columns)

    converted = [options.include_columns for _, options in open_csv_calls]
    assert [columns for columns in converted if columns] == [["name", "missing"]]
    expected = {"name": "a", "missing": None}
    assert table.to_pylist() == [
        {**expected, "country": "US"} if partitioned else expected
    ]


def test_streams_a_file_without_reading_it_all_before_the_first_table(
    tmp_path, open_csv_calls
):
    path = str(tmp_path / "a.csv")
    with open(path, "wb") as f:
        f.write(b"id\n" + b"".join(b"%d\n" % i for i in range(200_000)))
    file_size = (tmp_path / "a.csv").stat().st_size
    datasource = CsvDatasourceV2(
        [path],
        arrow_csv_args={"read_options": pcsv.ReadOptions(block_size=1024)},
    )
    scanner = datasource.create_scanner(schema=pa.schema([("id", pa.int64())]))
    # An unknown size sends the file down the streamed path.
    manifest = FileManifest.construct_manifest(
        paths=[path], sizes=[None], chunk_metadatas=[None]
    )

    next(scanner.create_reader().read(manifest))

    assert len(open_csv_calls) == 1
    assert open_csv_calls[0][0].bytes_read < file_size // 2


def test_opens_a_streamed_file_with_the_streaming_read_buffer_size(
    tmp_path, monkeypatch
):
    path = str(tmp_path / "a.csv.gz")
    with open(path, "wb") as f:
        f.write(gzip.compress(b"id\n1\n"))
    buffer_sizes = []
    open_input_stream = RetryingPyFileSystem.open_input_stream

    def spy_open_input_stream(self, path, **kwargs):
        buffer_sizes.append(kwargs.get("buffer_size"))
        return open_input_stream(self, path, **kwargs)

    monkeypatch.setattr(
        RetryingPyFileSystem, "open_input_stream", spy_open_input_stream
    )

    _read_all(CsvDatasourceV2([path]), [path])

    assert buffer_sizes
    assert set(buffer_sizes) == {DataContext.get_current().streaming_read_buffer_size}


def test_reads_snappy_files_whole(tmp_path):
    snappy = pytest.importorskip("snappy")
    path = str(tmp_path / "a.csv.snappy")
    with open(path, "wb") as f:
        snappy.stream_compress(io.BytesIO(b"id,name\n1,a\n2,b\n"), f)

    table = _read_all(CsvDatasourceV2([path]), [path])

    assert table.to_pylist() == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]


def test_retries_filesystem_io_errors(tmp_path):
    path = _write(tmp_path / "a.csv", "id\n1\n")
    filesystem = CsvDatasourceV2([path]).filesystem
    assert isinstance(filesystem, RetryingPyFileSystem)
    assert filesystem.retryable_errors == DataContext.get_current().retried_io_errors


def test_wraps_parse_errors_like_v1(tmp_path):
    path = str(tmp_path / "a.csv")
    with open(path, "wb") as f:
        f.write(b"PAR1\x00\x01not,a\ncsv")
    with pytest.raises(ValueError, match="Failed to read CSV file"):
        _read_all(CsvDatasourceV2([path]), [path])


def test_weighs_a_chunk_by_its_own_bytes(tmp_path, small_chunks):
    path = _write(tmp_path / "a.csv", "id\n" + "1\n" * 100)
    datasource = CsvDatasourceV2([path])
    manifest = FileManifest.concat(
        list(
            datasource._get_file_indexer().list_files(
                pa.array([path]), filesystem=datasource.filesystem
            )
        )
    )
    assert OnDiskSizeEstimator().estimate_in_memory_sizes(manifest).tolist() == [
        64,
        64,
        64,
        11,
    ]


def test_batches_keep_files_of_unknown_size():
    infos = [FileInfo("a", None), FileInfo("b", 10), FileInfo("c", None)]
    assert [[info.path for info in batch] for batch in batch_file_infos(infos, 2)] == [
        ["a", "b"],
        ["c"],
    ]


def test_weighs_a_file_of_unknown_size_as_unknown(tmp_path):
    manifest = FileManifest.construct_manifest(
        paths=["a", "b"], sizes=[None, 10], chunk_metadatas=[None, None]
    )
    sizes = OnDiskSizeEstimator().estimate_in_memory_sizes(manifest)
    assert np.isnan(sizes[0])
    assert sizes[1] == 10


def test_reads_no_header_for_a_file_of_unknown_size(tmp_path, small_chunks):
    path = _write(tmp_path / "a.csv", "id\n" + "1\n" * 100)
    indexer = CsvFileIndexer(
        chunk_size=64,
        ignore_missing_paths=False,
        filesystem=LocalFileSystem(),
        read_options=pcsv.ReadOptions(),
        parse_options=pcsv.ParseOptions(),
        convert_options=pcsv.ConvertOptions(),
    )
    assert indexer._is_chunked(FileInfo(path, 1000))
    assert not indexer._is_chunked(FileInfo(path, None))
    assert indexer._chunk_metadatas_of_file(FileInfo(path, None)) == [None]


def test_reads_a_file_of_unknown_size_whole_without_asking_for_its_size(tmp_path):
    path = _write(tmp_path / "a.csv", "id\n" + "".join(f"{i}\n" for i in range(5)))
    datasource = CsvDatasourceV2([path])
    sample = FileManifest.construct_manifest(
        paths=[path], sizes=[None], chunk_metadatas=[None]
    )
    reader = datasource.create_scanner(
        schema=datasource.infer_schema(sample)
    ).create_reader()

    table = pa.concat_tables(list(reader.read(sample)))

    assert table.column("id").to_pylist() == list(range(5))

    class _CannotOpen:
        def open(self):
            raise AssertionError("opened a file of unknown size for its size")

    unit = ReadUnitFragment(_CannotOpen(), ReadUnit(id=path, source=path))
    assert reader._read_whole_file(unit) is None


def test_preserve_order_fills_one_bucket_at_a_time(monkeypatch):
    ctx = DataContext.get_current()
    hints = PartitionHints(min_bucket_size=1, max_bucket_size=100, num_buckets=8)
    datasource = CsvDatasourceV2(["/tmp"])

    def num_buckets() -> int:
        partitioner = datasource.get_file_partitioner(hints=hints)
        assert isinstance(partitioner, RoundRobinPartitioner)
        return partitioner.num_buckets

    assert num_buckets() == 8
    monkeypatch.setattr(ctx.execution_options, "preserve_order", True)
    assert num_buckets() == 1


def test_read_csv_routes_to_v2(monkeypatch, tmp_path):
    captured = {}

    def _read_datasource_v2(datasource, **kwargs):
        captured["datasource"] = datasource
        captured["kwargs"] = kwargs

    monkeypatch.setattr(read_api, "_read_datasource_v2", _read_datasource_v2)
    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", True)

    read_api.read_csv(
        str(tmp_path),
        parse_options=pcsv.ParseOptions(delimiter="\t"),
        override_num_blocks=3,
        concurrency=2,
    )

    assert isinstance(captured["datasource"], CsvDatasourceV2)
    assert captured["datasource"]._parse_options.delimiter == "\t"
    assert captured["kwargs"]["parallelism"] == 3
    assert captured["kwargs"]["concurrency"] == 2


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
