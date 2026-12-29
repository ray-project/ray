"""DataSourceV2 file-read contract shared by Parquet and ORC.

These tests exercise ``read_parquet()`` and ``read_orc()`` through the same
scenarios so a behavior fixed or broken in the shared reader code is checked
for both formats. Only the format's writer, reader entry point and read trace
vary; Parquet- or ORC-only options stay in their own test file.
"""

import inspect
import json
import logging
import os
from dataclasses import fields
from pathlib import Path

import fsspec
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import orc
from pyarrow.fs import FSSpecHandler, PyFileSystem

import ray
from ray.data._internal.arrow_block import ArrowBlockAccessor
from ray.data._internal.datasource_v2.formats.orc.orc_datasource_v2 import (
    OrcDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.orc.orc_file_reader import OrcFileReader
from ray.data._internal.datasource_v2.formats.orc.orc_scanner import OrcScanner
from ray.data._internal.datasource_v2.formats.parquet.parquet_datasource_v2 import (
    ParquetDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_file_reader import (
    ParquetFileReader,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
    ParquetScanner,
)
from ray.data._internal.logical.operators import ListFiles
from ray.data.context import DataContext
from ray.data.datasource.file_based_datasource import FileShuffleConfig
from ray.data.datasource.partitioning import (
    Partitioning,
    PartitionStyle,
    PathPartitionFilter,
)
from ray.data.expressions import Expr, col


def _native_filter(table: pa.Table, expr: Expr) -> pa.Table:
    # The per-block filter an in-memory ``Dataset.filter(expr=...)`` runs,
    # without a Ray Data execution.
    return ArrowBlockAccessor(table).filter(expr)


def _trace_reads(monkeypatch, trace_path, fmt):
    """Record reads, fragment scans and file opens made by the V2 readers."""
    reader_source = str(Path(inspect.getfile(fmt.reader_cls)).resolve())
    original_create_scanner = fmt.datasource_cls.create_scanner

    class TracingScanner(fmt.scanner_cls):
        def create_reader(self):
            reader = super().create_reader()
            original_read = reader.read
            original_iter = reader._iter_fragment_tables

            def record(kind, **kwargs):
                with open(trace_path, "a") as trace:
                    trace.write(json.dumps({"kind": kind, **kwargs}) + "\n")

            class TrackingHandler(FSSpecHandler):
                def open_input_file(self, path):
                    record("open", path=path)
                    return super().open_input_file(path)

                def open_input_stream(self, path):
                    record("open", path=path)
                    return super().open_input_stream(path)

            reader._filesystem = PyFileSystem(
                TrackingHandler(fsspec.filesystem("file"))
            )

            class Fragment:
                def __init__(self, fragment):
                    self._fragment = fragment

                def __getattr__(self, name):
                    return getattr(self._fragment, name)

                def scanner(self, **kwargs):
                    record(
                        "scan",
                        path=self._fragment.path,
                        columns=kwargs.get("columns"),
                        filter=str(kwargs.get("filter")),
                        source=reader_source,
                    )
                    return self._fragment.scanner(**kwargs)

            def traced_iter(fragment, scanner_kwargs):
                yield from original_iter(Fragment(fragment), scanner_kwargs)

            def traced_read(input_split):
                record(
                    "read",
                    paths=input_split.paths.tolist(),
                    pid=os.getpid(),
                    source=reader_source,
                )
                yield from original_read(input_split)

            reader._iter_fragment_tables = traced_iter
            reader.read = traced_read
            return reader

    def create_scanner(datasource, schema, filesystem=None, **options):
        scanner = original_create_scanner(datasource, schema, filesystem, **options)
        return TracingScanner(
            **{field.name: getattr(scanner, field.name) for field in fields(scanner)}
        )

    monkeypatch.setattr(fmt.datasource_cls, "create_scanner", create_scanner)


def _trace_records(trace_path, kind=None):
    records = [json.loads(line) for line in Path(trace_path).read_text().splitlines()]
    return [record for record in records if kind is None or record["kind"] == kind]


class _ParquetFormat:
    suffix = "parquet"
    datasource_cls = ParquetDatasourceV2
    scanner_cls = ParquetScanner
    reader_cls = ParquetFileReader
    reader_source = (
        "python/ray/data/_internal/datasource_v2/formats/parquet/parquet_file_reader.py"
    )

    @staticmethod
    def write(path, table, chunk_rows=None):
        pq.write_table(table, str(path), row_group_size=chunk_rows)

    @staticmethod
    def read(paths, **kwargs):
        return ray.data.read_parquet(paths, **kwargs)


class _OrcFormat:
    suffix = "orc"
    datasource_cls = OrcDatasourceV2
    scanner_cls = OrcScanner
    reader_cls = OrcFileReader
    reader_source = (
        "python/ray/data/_internal/datasource_v2/formats/orc/orc_file_reader.py"
    )

    @staticmethod
    def write(path, table, chunk_rows=None):
        # ORC files are read as whole-file fragments, so there is no chunk rows option.
        with pa.OSFile(str(path), "wb") as sink:
            orc.write_table(table, sink)

    @staticmethod
    def read(paths, **kwargs):
        return ray.data.read_orc(paths, **kwargs)


@pytest.fixture(params=[_ParquetFormat, _OrcFormat], ids=["parquet", "orc"])
def fmt(request):
    return request.param


@pytest.fixture
def v2_context(ray_start_regular_shared, monkeypatch):
    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", True)


def _write_typed_partition_files(
    fmt, root, style, arrow_type=pa.int64(), chunk_rows=None
):
    paths = []
    for year, ids in [(2023, [0, 1, 2, 3]), (2024, [4, 5, 6, 7])]:
        directory = root / (
            f"year={year}" if style == PartitionStyle.HIVE else str(year)
        )
        directory.mkdir(parents=True)
        path = directory / f"data.{fmt.suffix}"
        fmt.write(
            path,
            pa.table({"id": ids, "year": pa.array([year] * 4, type=arrow_type)}),
            chunk_rows=chunk_rows,
        )
        paths.append(str(path))
    return paths


@pytest.mark.parametrize(
    "merge_schema", [False, True], ids=["merge_schema_false", "merge_schema_true"]
)
@pytest.mark.parametrize(
    "explicit_type", [False, True], ids=["explicit_type_false", "explicit_type_true"]
)
def test_partition_conversion_error_includes_file_path(
    tmp_path, v2_context, fmt, merge_schema, explicit_type
):
    path = tmp_path / "year=invalid" / f"data.{fmt.suffix}"
    path.parent.mkdir()
    fmt.write(path, pa.table({"id": [1], "year": [2024]}))
    partitioning = Partitioning(
        PartitionStyle.HIVE, field_types={"year": int} if explicit_type else {}
    )
    error_type = ValueError if explicit_type else pa.ArrowInvalid
    with pytest.raises(error_type, match="year=invalid") as error:
        fmt.read(
            str(path), partitioning=partitioning, merge_schema=merge_schema
        ).filter(expr=col("year") == 2024).take_all()
    assert str(path) in str(error.value)


# The style decides how a path is parsed and the type what its value is cast
# to; the two are independent, so both styles run with both types.
@pytest.mark.parametrize(
    "style, arrow_type",
    [
        pytest.param(PartitionStyle.HIVE, pa.int32(), id="hive-int32"),
        pytest.param(PartitionStyle.HIVE, pa.int64(), id="hive-int64"),
        pytest.param(PartitionStyle.DIRECTORY, pa.int32(), id="dir-int32"),
        pytest.param(PartitionStyle.DIRECTORY, pa.int64(), id="dir-int64"),
    ],
)
def test_partition_predicate_matches_memory_logical_schema(
    tmp_path, v2_context, fmt, style, arrow_type
):
    paths = _write_typed_partition_files(fmt, tmp_path, style, arrow_type)
    partitioning = Partitioning(style, base_dir=str(tmp_path), field_names=["year"])

    def read():
        return fmt.read(paths, partitioning=partitioning, override_num_blocks=2)

    source_schema = read().schema()
    assert source_schema is not None
    schema = source_schema.base_schema
    assert isinstance(schema, pa.Schema)
    assert schema.field("year").type == arrow_type
    # The rows the files hold, in the read's logical schema: what an in-memory
    # dataset of the same data would filter.
    expected_all = [{"id": i, "year": 2023 if i < 4 else 2024} for i in range(8)]
    table = pa.Table.from_pylist(expected_all).cast(schema)
    assert table.schema.equals(schema, check_metadata=True)
    assert sorted(read().take_all(), key=lambda row: row["id"]) == expected_all

    expected = [{"id": i, "year": 2024} for i in [4, 5, 6, 7]]
    for expr in [col("year") == 2024, col("year") > 2023]:
        memory_rows = sorted(
            _native_filter(table, expr).to_pylist(), key=lambda row: row["id"]
        )
        file_rows = sorted(
            read().filter(expr=expr).take_all(), key=lambda row: row["id"]
        )
        assert memory_rows == expected, expr
        assert file_rows == expected, expr
    assert partitioning.field_types == {}


def test_partition_predicate_uses_float32_logical_type(tmp_path, v2_context, fmt):
    directory = tmp_path / "year=16777217"
    directory.mkdir()
    fmt.write(
        directory / f"data.{fmt.suffix}",
        pa.table(
            {
                "id": [1],
                "year": pa.array([16777217.0], type=pa.float32()),
            }
        ),
    )

    source = fmt.read(
        str(tmp_path),
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year"]),
        override_num_blocks=1,
    )
    schema = source.schema().base_schema
    assert isinstance(schema, pa.Schema)
    assert schema.field("year").type == pa.float32()

    rows = source.filter(expr=col("year") == 16777216.0).take_all()
    assert rows == [{"id": 1, "year": 16777216.0}]


def test_partition_predicate_does_not_cast_unused_invalid_field(
    tmp_path, v2_context, fmt
):
    directory = tmp_path / "year=invalid" / "country=US"
    directory.mkdir(parents=True)
    fmt.write(
        directory / f"data.{fmt.suffix}",
        pa.table({"id": [1], "year": pa.array([2024], type=pa.int32())}),
    )

    source = fmt.read(
        str(tmp_path),
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year", "country"]),
        override_num_blocks=1,
    )
    schema = source.schema().base_schema
    assert isinstance(schema, pa.Schema)
    assert schema.field("year").type == pa.int32()

    rows = source.filter(expr=col("country") == "US").select_columns(["id"]).take_all()
    assert rows == [{"id": 1}]

    # Explicit field types still apply to a column the predicate doesn't use.
    explicit = fmt.scanner_cls(
        schema=pa.schema(
            [("id", pa.int64()), ("year", pa.int32()), ("country", pa.string())]
        ),
        partitioning=Partitioning(PartitionStyle.HIVE, field_types={"year": int}),
    ).prune_partitions(col("country") == "US")
    explicit_pruner = explicit.pushed_partition_pruner()
    assert explicit_pruner is not None
    with pytest.raises(ValueError):
        explicit_pruner.should_include(str(directory / f"data.{fmt.suffix}"))


@pytest.mark.parametrize("operation", ["and", "or", "limit", "empty"])
@pytest.mark.parametrize(
    "reverse_paths", [False, True], ids=["forward_paths", "reverse_paths"]
)
def test_partition_logical_type_with_projection_filters_and_limit(
    tmp_path, v2_context, fmt, operation, reverse_paths
):
    paths = _write_typed_partition_files(
        fmt, tmp_path, PartitionStyle.HIVE, chunk_rows=2
    )
    if reverse_paths:
        paths.reverse()
    ds = fmt.read(
        paths,
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year"]),
        override_num_blocks=2,
    )
    predicate = col("year") == 2024
    if operation == "and":
        predicate = predicate & (col("id") > 5)
    elif operation == "or":
        predicate = predicate | (col("id") == 0)
    elif operation == "empty":
        predicate = col("year") == 2025
    ds = ds.filter(expr=predicate).select_columns(["id"])
    if operation == "limit":
        # Limit's row choice is unordered; require the right count and partition.
        rows = ds.limit(2).take_all()
        assert len(rows) == 2
        assert all(row["id"] in [4, 5, 6, 7] for row in rows)
    else:
        expected = {"and": [6, 7], "or": [0, 4, 5, 6, 7], "empty": []}[operation]
        assert sorted(row["id"] for row in ds.take_all()) == expected


@pytest.mark.parametrize(
    "stored_partition", [False, True], ids=["no_stored_partition", "stored_partition"]
)
@pytest.mark.parametrize(
    "predicate, expected_ids",
    [
        pytest.param((col("year") == "2024") & (col("id") > 2), [3, 4], id="and_both"),
        pytest.param((col("year") == "2024") | (col("id") == 1), [1, 3, 4], id="or"),
        pytest.param(~(col("year") == "2024"), [1, 2], id="not_2024"),
        pytest.param("id > 2", [3, 4], id="id_gt_2_string"),
        pytest.param("id == 2", [2], id="id_eq_2_string"),
    ],
)
def test_stored_partition_predicates_and_limit(
    tmp_path, v2_context, fmt, stored_partition, predicate, expected_ids
):
    for year, ids in [("2023", [1, 2]), ("2024", [3, 4])]:
        directory = tmp_path / f"year={year}"
        directory.mkdir()
        data = {"id": ids, "payload": ["unused"] * 2}
        if stored_partition:
            data["year"] = pa.array([year, None], type=pa.string())
        fmt.write(directory / f"data.{fmt.suffix}", pa.table(data))
    ds = fmt.read(
        str(tmp_path),
        partitioning=Partitioning(PartitionStyle.HIVE),
        override_num_blocks=2,
    ).filter(expr=predicate)
    assert (
        sorted(row["id"] for row in ds.select_columns(["id"]).take_all())
        == expected_ids
    )
    limited = ds.select_columns(["year"]).limit(1).take_all()
    assert len(limited) == 1
    assert limited[0]["year"] in {
        "2023" if value < 3 else "2024" for value in expected_ids
    }


@pytest.mark.parametrize(
    "reverse_paths", [False, True], ids=["forward_paths", "reverse_paths"]
)
def test_partition_logical_type_count_and_empty_projection(
    tmp_path, v2_context, fmt, reverse_paths
):
    paths = _write_typed_partition_files(fmt, tmp_path, PartitionStyle.HIVE)
    if reverse_paths:
        paths.reverse()

    def read():
        return fmt.read(
            paths, partitioning=Partitioning(PartitionStyle.HIVE), override_num_blocks=2
        )

    # ``count()`` already projects to no columns, so ``select_columns([])``
    # before it would run the same plan again.
    assert read().filter(expr=col("year") == 2024).count() == 4
    assert read().filter(expr=col("year") == 2025).select_columns([]).count() == 0
    assert read().filter(expr=col("year") == 2024).select_columns([]).count() == 4


# Listing pruning drops a file wherever it sits, so path order only matters to
# the unpruned case, where ``limit(2)`` decides how far the read goes.
@pytest.mark.parametrize(
    "listing_pruning, reverse_paths",
    [
        pytest.param(True, False, id="pruning_forward_paths"),
        pytest.param(False, False, id="no_pruning_forward_paths"),
        pytest.param(False, True, id="no_pruning_reverse_paths"),
    ],
)
def test_partition_logical_type_prunes_before_worker_read(
    tmp_path, v2_context, monkeypatch, fmt, listing_pruning, reverse_paths
):
    root = tmp_path / "input"
    paths = _write_typed_partition_files(fmt, root, PartitionStyle.HIVE)
    matching_path = paths[1]
    if reverse_paths:
        paths.reverse()
    trace_path = str(tmp_path / "worker-reads.jsonl")
    if not listing_pruning:
        monkeypatch.setattr(
            fmt.scanner_cls, "pushed_partition_pruner", lambda self: None
        )
    _trace_reads(monkeypatch, trace_path, fmt)
    ds = (
        fmt.read(
            paths, partitioning=Partitioning(PartitionStyle.HIVE), override_num_blocks=2
        )
        .filter(expr=col("year") == 2024)
        .select_columns(["id"])
    )
    if not listing_pruning:
        ds = ds.limit(2)
    rows = ds.take_all()
    if listing_pruning:
        assert sorted(row["id"] for row in rows) == [4, 5, 6, 7]
    else:
        assert len(rows) == 2
        assert all(row["id"] in [4, 5, 6, 7] for row in rows)
    records = _trace_records(trace_path, kind="read")
    assert records
    assert {path for record in records for path in record["paths"]} == {matching_path}
    assert all(record["pid"] != os.getpid() for record in records)
    assert all(record["source"].endswith(fmt.reader_source) for record in records)


@pytest.mark.parametrize("operation", ["projection", "partition_filter", "data_filter"])
@pytest.mark.parametrize(
    "stored_partition", [False, True], ids=["no_stored_partition", "stored_partition"]
)
def test_partitioned_scan_optimizations(
    tmp_path, v2_context, monkeypatch, fmt, operation, stored_partition
):
    trace_path = str(tmp_path / "scan-requests.jsonl")
    _trace_reads(monkeypatch, trace_path, fmt)
    for year, ids in [("2023", [1, 2]), ("2024", [3, 4])]:
        directory = tmp_path / f"year={year}"
        directory.mkdir()
        data = {"id": ids, "payload": ["wide" * 1024] * 2}
        if stored_partition:
            data["year"] = ["wrong"] * 2
        fmt.write(directory / f"data.{fmt.suffix}", pa.table(data))
    ds = fmt.read(
        str(tmp_path),
        partitioning=Partitioning(PartitionStyle.HIVE),
        override_num_blocks=2,
    )
    if operation == "partition_filter":
        ds = ds.filter(expr=col("year") == "2024")
    elif operation == "data_filter":
        ds = ds.filter(expr=col("id") > 2)
    ds = ds.select_columns(["id"])
    assert sorted(row["id"] for row in ds.take_all()) == (
        [1, 2, 3, 4] if operation == "projection" else [3, 4]
    )
    events = _trace_records(trace_path)
    requests = [event for event in events if event["kind"] == "scan"]
    if operation == "partition_filter" or (
        # Parquet's row-group statistics skip the file whose ids all fail id > 2.
        operation == "data_filter"
        and fmt is _ParquetFormat
    ):
        assert len(requests) == 1
    else:
        assert len(requests) == 2
    assert all(request["columns"] == ["id"] for request in requests)
    assert all(request["source"].endswith(fmt.reader_source) for request in requests)
    if operation == "partition_filter":
        manifests = [event for event in events if event["kind"] == "read"]
        opened = [event for event in events if event["kind"] == "open"]
        assert manifests and opened
        assert {path for event in manifests for path in event["paths"]} == {
            str(tmp_path / "year=2024" / f"data.{fmt.suffix}")
        }
        assert all("year=2024" in event["path"] for event in opened + requests)
    assert all(
        (request["filter"] != "None") == (operation == "data_filter")
        for request in requests
    )


@pytest.mark.parametrize(
    "field_names", [None, ["year"]], ids=["default_partition_fields", "year_field"]
)
@pytest.mark.parametrize(
    "root_has_year", [False, True], ids=["root_without_year", "root_with_year"]
)
@pytest.mark.parametrize(
    "reverse", [False, True], ids=["forward_paths", "reverse_paths"]
)
@pytest.mark.parametrize(
    "predicate,with_root_year,without_root_year",
    [
        pytest.param(col("year") == "2024", [3], [3], id="eq_2024"),
        pytest.param(col("year") == "from-file", [1], [], id="eq_from_file"),
        pytest.param(col("year").is_null(), [], [1], id="is_null"),
        pytest.param(~(col("year") == "2024"), [1], [], id="not_eq_2024"),
        pytest.param(
            (col("year") == "2024") | (col("id") == 1),
            [1, 3],
            [1, 3],
            id="or_id_eq_1",
        ),
        pytest.param(
            (col("year").is_null()) & (col("id") > 0),
            [],
            [1],
            id="is_null_and_id_gt_0",
        ),
    ],
)
def test_partition_filters_preserve_root_rows(
    tmp_path,
    v2_context,
    fmt,
    field_names,
    root_has_year,
    reverse,
    predicate,
    with_root_year,
    without_root_year,
):
    root = tmp_path / f"root.{fmt.suffix}"
    directory = tmp_path / "year=2024"
    directory.mkdir()
    partitioned = directory / f"data.{fmt.suffix}"
    data = {"id": [1]}
    if root_has_year:
        data["year"] = ["from-file"]
    fmt.write(root, pa.table(data))
    fmt.write(partitioned, pa.table({"id": [3]}))
    paths = [str(partitioned), str(root)] if reverse else [str(root), str(partitioned)]
    ds = fmt.read(
        paths,
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=field_names),
        override_num_blocks=1,
    )
    rows = ds.filter(expr=predicate).select_columns(["id"]).limit(2).take_all()
    expected = with_root_year if root_has_year else without_root_year
    assert sorted(row["id"] for row in rows) == expected


@pytest.mark.parametrize(
    "predicate,expected",
    [
        pytest.param("id > 100", [], id="id_gt_100"),
        pytest.param("year == '2025'", [], id="year_2025"),
        pytest.param("year == '2024'", [{"id": 1}], id="year_2024"),
        pytest.param("year == 'wrong' or id < 0", [], id="stored_year_or_negative_id"),
    ],
)
def test_filters_use_path_partition_values(
    tmp_path, v2_context, fmt, predicate, expected
):
    directory = tmp_path / "year=2024"
    directory.mkdir()
    fmt.write(
        directory / f"data.{fmt.suffix}", pa.table({"id": [1], "year": ["wrong"]})
    )
    ds = (
        fmt.read(
            str(tmp_path),
            partitioning=Partitioning(PartitionStyle.HIVE),
            override_num_blocks=1,
        )
        .filter(expr=predicate)
        .select_columns(["id"])
    )
    assert ds.take_all() == expected


@pytest.mark.parametrize(
    "file_year",
    ["wrong", None, "2024"],
    ids=["stored_year_wrong", "stored_year_null", "stored_year_matches_path"],
)
@pytest.mark.parametrize("operation", ["full", "project", "filter", "filter_only"])
def test_partition_values_use_path_over_stored_column(
    tmp_path, v2_context, fmt, file_year, operation
):
    directory = tmp_path / "year=2024"
    directory.mkdir()
    table = pa.table(
        {"id": [1, 2], "year": pa.array([file_year, None], type=pa.string())}
    )
    fmt.write(directory / f"data.{fmt.suffix}", table)
    ds = fmt.read(
        str(tmp_path),
        partitioning=Partitioning(PartitionStyle.HIVE),
        override_num_blocks=1,
    )
    if operation in {"filter", "filter_only"}:
        ds = ds.filter(expr=(col("year") == "2024") & (col("id") > 1))
    if operation in {"project", "filter"}:
        ds = ds.select_columns(["year", "id"])
    elif operation == "filter_only":
        ds = ds.select_columns(["id"])
    rows = ds.take_all()
    assert rows == (
        [{"id": 2}]
        if operation == "filter_only"
        else [
            {"id": value, "year": "2024"}
            for value in ([2] if operation == "filter" else [1, 2])
        ]
    )


@pytest.mark.parametrize(
    "reverse", [False, True], ids=["forward_paths", "reverse_paths"]
)
@pytest.mark.parametrize("numeric", [False, True], ids=["string_year", "numeric_year"])
@pytest.mark.parametrize(
    "mixed", [False, True], ids=["partition_filter_only", "mixed_with_id_filter"]
)
def test_mixed_root_partition_filter_order(
    tmp_path, v2_context, fmt, reverse, numeric, mixed
):
    matching_value = 2024 if numeric else "2024"
    other_value = 2023 if numeric else "2023"
    root = tmp_path / f"root.{fmt.suffix}"
    matching_dir = tmp_path / "year=2024"
    other_dir = tmp_path / "year=2023"
    matching_dir.mkdir()
    other_dir.mkdir()
    matching = matching_dir / f"data.{fmt.suffix}"
    other = other_dir / f"data.{fmt.suffix}"
    fmt.write(root, pa.table({"id": [0, -1], "year": [matching_value, other_value]}))
    fmt.write(matching, pa.table({"id": [1, 2]}))
    fmt.write(other, pa.table({"id": [3]}))
    paths = [str(root), str(matching), str(other)]
    if reverse:
        paths.reverse()
    ds = fmt.read(
        paths, partitioning=Partitioning(PartitionStyle.HIVE), override_num_blocks=1
    )
    predicate = col("year") == matching_value
    if mixed:
        predicate = predicate | (col("id") < 0)
    filtered = ds.filter(expr=predicate)
    rows = sorted(filtered.take_all(), key=lambda row: row["id"])
    expected = [{"id": value, "year": matching_value} for value in [0, 1, 2]]
    if mixed:
        expected.insert(0, {"id": -1, "year": other_value})
    assert rows == expected
    projected = filtered.select_columns(["id"]).limit(2).take_all()
    assert len(projected) == 2
    assert all(set(row) == {"id"} for row in projected)
    assert {row["id"] for row in projected}.issubset({row["id"] for row in expected})


@pytest.mark.parametrize("as_list", [False, True], ids=["uri_string", "uri_list"])
def test_list_files_keeps_caller_source_paths(tmp_path, v2_context, fmt, as_list):
    # Lineage tracking reads ``ListFiles.source_paths``. ``paths`` holds the
    # resolved paths, which lose the URI scheme.
    fmt.write(tmp_path / f"data.{fmt.suffix}", pa.table({"id": [1, 2, 3]}))
    uri = f"file://{tmp_path}"

    ds = fmt.read([uri] if as_list else uri)

    list_files_op = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files_op, ListFiles)
    assert list_files_op.paths == [str(tmp_path)]
    assert list_files_op.source_paths == [uri]


@pytest.mark.parametrize("use_datasource_v2", [False, True], ids=["v1", "v2"])
def test_include_paths(
    tmp_path,
    ray_start_regular_shared,
    monkeypatch,
    target_max_block_size_infinite_or_default,
    use_datasource_v2,
    fmt,
):
    monkeypatch.setattr(
        DataContext.get_current(), "use_datasource_v2", use_datasource_v2
    )
    path = str(tmp_path / f"data.{fmt.suffix}")
    fmt.write(Path(path), pa.table({"animals": ["cat", "dog"]}))

    ds = fmt.read(path, include_paths=True)

    assert "path" in ds.schema().names
    rows = ds.take_all()
    assert all("path" in row for row in rows)
    assert all(row["path"].endswith(f"data.{fmt.suffix}") for row in rows)
    assert [row["path"] for row in rows] == [path, path]


@pytest.mark.parametrize(
    "file_count", [1, 3, 17], ids=["one_file", "three_files", "seventeen_files"]
)
def test_merge_schema_discovers_column_after_default_sample(
    tmp_path, v2_context, fmt, file_count
):
    for i in range(file_count):
        if i == file_count - 1:
            table = pa.table({"id": [i], "late": ["value"]}).cast(
                pa.schema(
                    [
                        pa.field("id", pa.int64()),
                        pa.field("late", pa.string(), nullable=False),
                    ]
                )
            )
        else:
            table = pa.table({"id": [i]})
        fmt.write(tmp_path / f"f{i:02d}.{fmt.suffix}", table)

    bounded = fmt.read(str(tmp_path))
    merged = fmt.read(str(tmp_path), merge_schema=True, include_paths=True)

    assert ("late" in bounded.schema().names) is (file_count <= 16)
    assert merged.schema().names == ["id", "late", "path"]
    list_files = merged._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files, ListFiles)
    assert list_files.prelisted_file_infos is not None
    assert sum(len(block) for block in list_files.prelisted_file_infos) == file_count
    rows = sorted(merged.take_all(), key=lambda row: row["id"])
    assert len(rows) == file_count
    assert all(row["late"] is None for row in rows[:-1])
    assert rows[-1]["late"] == "value"
    assert all(row["path"].endswith(f"f{row['id']:02d}.{fmt.suffix}") for row in rows)
    assert merged.filter(expr=col("late") == "value").select_columns(
        ["id", "late"]
    ).take_all() == [{"id": file_count - 1, "late": "value"}]


def test_merge_schema_fails_on_incompatible_file_outside_sample(
    tmp_path, v2_context, fmt
):
    for i in range(16):
        fmt.write(tmp_path / f"f{i:02d}.{fmt.suffix}", pa.table({"id": [i]}))
    if fmt is _ParquetFormat:
        fmt.write(
            tmp_path / "f16.parquet",
            pa.table({"id": pa.array([["bad"]], type=pa.list_(pa.string()))}),
        )
        error_type = pa.ArrowTypeError
    else:
        fmt.write(tmp_path / "f16.orc", pa.table({"id": ["incompatible"]}))
        error_type = (pa.ArrowTypeError, pa.ArrowInvalid)

    assert fmt.read(str(tmp_path)).schema().names == ["id"]
    with pytest.raises(error_type, match="f16") as error:
        fmt.read(str(tmp_path), merge_schema=True)
    assert f"f16.{fmt.suffix}" in str(error.value)


def test_merge_schema_reuses_candidates_across_actions_and_lineage(
    tmp_path, v2_context, monkeypatch, fmt
):
    from ray.data._internal.datasource_v2.common import listing_utils
    from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
        NonSamplingFileIndexer,
    )

    class NoRelistingIndexer(NonSamplingFileIndexer):
        listed = False

        def list_file_infos(self, *args, **kwargs):
            assert not self.listed, "Execution must reuse planning-time candidates"
            self.listed = True
            yield from super().list_file_infos(*args, **kwargs)

    monkeypatch.setattr(listing_utils, "DEFAULT_SCHEMA_FILE_INFO_BLOCK_SIZE", 1)
    monkeypatch.setattr(
        fmt.datasource_cls,
        "_get_file_indexer",
        lambda _: NoRelistingIndexer(ignore_missing_paths=False),
    )
    for i in range(4):
        fmt.write(tmp_path / f"f{i}.{fmt.suffix}", pa.table({"id": [i]}))
    ds = fmt.read(str(tmp_path), merge_schema=True, shuffle=FileShuffleConfig(seed=13))
    listing = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(listing, ListFiles)
    assert listing.prelisted_file_infos is not None
    assert len(listing.prelisted_file_infos) == 4
    assert all(
        block.column_names == ["__path", "__file_size"]
        for block in listing.prelisted_file_infos
    )
    restored = ray.data.Dataset.deserialize_lineage(ds.serialize_lineage())
    fmt.write(
        tmp_path / f"new.{fmt.suffix}",
        pa.table({"id": [99], "new": ["excluded"]}),
    )

    assert ds.schema().names == ["id"]
    assert sorted(row["id"] for row in ds.take_all()) == [0, 1, 2, 3]
    assert ds.count() == 4
    assert sorted(row["id"] for row in ds.take_all()) == [0, 1, 2, 3]
    assert sorted(row["id"] for row in restored.take_all()) == [0, 1, 2, 3]


def test_merge_schema_applies_initial_partition_filter(tmp_path, v2_context, fmt):
    keep = tmp_path / "group=keep"
    skip = tmp_path / "group=skip"
    keep.mkdir()
    skip.mkdir()
    fmt.write(keep / f"data.{fmt.suffix}", pa.table({"id": [1]}))
    fmt.write(skip / f"data.{fmt.suffix}", pa.table({"id": [2], "excluded": [3]}))
    fmt.write(keep / "ignored.other", pa.table({"excluded": [4]}))
    fmt.write(tmp_path / f".hidden.{fmt.suffix}", pa.table({"excluded": [5]}))
    (keep / f"empty.{fmt.suffix}").touch()
    partition_filter = PathPartitionFilter.of(
        lambda parts: parts["group"] == "keep", base_dir=str(tmp_path)
    )
    ds = fmt.read(
        [str(tmp_path), str(tmp_path / "missing.orc")],
        merge_schema=True,
        partitioning=None,
        partition_filter=partition_filter,
        ignore_missing_paths=True,
    )

    assert ds.schema().names == ["id"]
    assert ds.take_all() == [{"id": 1}]


def test_merge_schema_partition_filtered_count(tmp_path, v2_context, fmt):
    for year, count in (("2024", 2), ("2025", 3)):
        directory = tmp_path / f"year={year}"
        directory.mkdir()
        fmt.write(
            directory / f"data.{fmt.suffix}", pa.table({"id": list(range(count))})
        )
    ds = fmt.read(
        str(tmp_path),
        merge_schema=True,
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
    )

    assert ds.count() == 5
    assert ds.filter(expr=col("year") == "2025").count() == 3


def test_merge_schema_warns_for_large_candidate_set(
    tmp_path, v2_context, fmt, monkeypatch, caplog
):
    import ray.data.read_api as read_api

    for i in range(2):
        fmt.write(tmp_path / f"f{i}.{fmt.suffix}", pa.table({"id": [i]}))
    monkeypatch.setattr(read_api, "_FULL_SCHEMA_INFERENCE_WARNING_FILE_COUNT", 1)
    monkeypatch.setattr(read_api.logger, "handlers", [caplog.handler])
    monkeypatch.setattr(read_api.logger, "propagate", False)

    with caplog.at_level(logging.WARNING, logger="ray.data.read_api"):
        fmt.read(str(tmp_path), merge_schema=True)

    messages = [
        record.getMessage()
        for record in caplog.records
        if record.name == "ray.data.read_api"
        and "candidate files" in record.getMessage()
    ]
    assert len(messages) == 1
    assert "2 candidate files" in messages[0]
    assert "read_parquet" not in messages[0]


def test_merge_schema_rejects_empty_candidates(tmp_path, v2_context, fmt):
    fmt.write(tmp_path / "ignored.other", pa.table({"id": [1]}))
    with pytest.raises(ValueError, match="no files found"):
        fmt.read(str(tmp_path), merge_schema=True)
