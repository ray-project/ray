import json
import os
from dataclasses import fields
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pytest
from pyarrow import orc

import ray
from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource.orc_datasink import ORCDatasink
from ray.data._internal.datasource.orc_datasource import ORCDatasource
from ray.data._internal.object_extensions.arrow import ArrowPythonObjectType
from ray.data._internal.untrusted_unpickling import guard_iterator
from ray.data._internal.util import rows_same
from ray.data.block import BlockAccessor
from ray.data.context import DataContext
from ray.data.expressions import col


def _write_orc(path, table):
    with pa.OSFile(path, "wb") as sink:
        orc.write_table(table, sink)


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_zip_preserves_orc_file_order(
    ray_start_regular_shared: object,
    tmp_path: Path,
    restore_data_context: DataContext,
    datasource_v2: bool,
) -> None:
    restore_data_context.execution_options.preserve_order = False
    restore_data_context.read_op_min_num_blocks = 4
    restore_data_context.target_min_block_size = 1
    ids = []
    for index in range(16):
        # The first file is larger so the files don't weigh the same.
        num_rows = 100 if index == 0 else 1
        path = tmp_path / f"{index:02d}" / "data.orc"
        path.parent.mkdir(exist_ok=True)
        _write_orc(str(path), pa.table({"id": [index] * num_rows}))
        ids += [index] * num_rows

    # ``zip()`` turns on ordering at execution time. Listing a nested directory
    # depends on it during planning, so this also covers when it's enabled.
    ds = ray.data.read_orc(str(tmp_path)).zip(
        ray.data.range(len(ids)).rename_columns({"id": "expected_id"})
    )

    assert ds.take_all() == [
        {"id": id_, "expected_id": index} for index, id_ in enumerate(ids)
    ]


def _list_visible_files(directory):
    return sorted(
        filename for filename in os.listdir(directory) if not filename.startswith(".")
    )


def _read_orc_dir(directory):
    return pa.concat_tables(
        orc.read_table(os.path.join(directory, filename))
        for filename in _list_visible_files(directory)
    )


def test_read_orc_skips_empty_stripes(monkeypatch):
    record_batches = [
        pa.record_batch([pa.array([], type=pa.int64())], names=["id"]),
        pa.record_batch([pa.array([1], type=pa.int64())], names=["id"]),
    ]

    class FakeORCFile:
        nstripes = len(record_batches)

        def read_stripe(self, stripe_index):
            return record_batches[stripe_index]

    monkeypatch.setattr(orc, "ORCFile", lambda _: FakeORCFile())

    datasource = ORCDatasource.__new__(ORCDatasource)
    tables = list(datasource._read_stream(None, "unused"))

    assert tables == [pa.table({"id": [1]})]


def test_read_orc_rejects_pickle_object_columns(monkeypatch):
    # The stripe bytes come from the file: build them as Arrow IPC and let
    # ``read_stripe`` parse them, the way pyarrow's ORC reader would, so the
    # pickled-object type is rebuilt during the read and refused there.
    storage = pa.array([b"payload"], type=pa.large_binary())
    extension_array = pa.ExtensionArray.from_storage(ArrowPythonObjectType(), storage)
    record_batch = pa.record_batch([extension_array], names=["col"])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, record_batch.schema) as writer:
        writer.write_batch(record_batch)
    stripe_bytes = sink.getvalue()

    class FakeORCFile:
        nstripes = 1

        def read_stripe(self, stripe_index):
            assert stripe_index == 0
            return pa.ipc.open_stream(stripe_bytes).read_next_batch()

    monkeypatch.setattr(orc, "ORCFile", lambda _: FakeORCFile())

    datasource = ORCDatasource.__new__(ORCDatasource)
    # Run the read function the way the read operator does: under the guard.
    with pytest.raises(ValueError, match="arrow_pickled_object"):
        list(guard_iterator(lambda: datasource._read_stream(None, "unused")))


def test_read_orc_basic(ray_start_regular_shared, tmp_path, datasource_v2):
    path = os.path.join(tmp_path, "data.orc")
    table = pa.table({"id": [0, 1, 2], "name": ["a", "b", "c"]})
    _write_orc(path, table)

    ds = ray.data.read_orc(path)

    assert ds.count() == 3
    assert set(ds.schema().names) == {"id", "name"}
    assert sorted(row["id"] for row in ds.take_all()) == [0, 1, 2]


def test_read_orc_multiple_files(ray_start_regular_shared, tmp_path, datasource_v2):
    for i in range(3):
        _write_orc(os.path.join(tmp_path, f"part_{i}.orc"), pa.table({"id": [i]}))

    ds = ray.data.read_orc(str(tmp_path))

    assert ds.count() == 3
    assert sorted(row["id"] for row in ds.take_all()) == [0, 1, 2]


def test_read_orc_v2_filter_path_from_directory(
    ray_start_regular_shared, tmp_path, monkeypatch
):
    from ray.data.context import DataContext

    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", True)
    _write_orc(str(tmp_path / "first.orc"), pa.table({"id": [1]}))
    path = str(tmp_path / "matching.orc")
    _write_orc(path, pa.table({"id": [2]}))
    ds = ray.data.read_orc(str(tmp_path), include_paths=True)
    assert ds.filter(expr=col("path") == path).take_all() == [{"id": 2, "path": path}]


def test_read_orc_ignore_missing_paths(
    ray_start_regular_shared, tmp_path, datasource_v2
):
    existing = os.path.join(tmp_path, "data.orc")
    _write_orc(existing, pa.table({"id": [0, 1]}))
    missing = os.path.join(tmp_path, "does_not_exist.orc")

    ds = ray.data.read_orc([existing, missing], ignore_missing_paths=True)
    assert ds.count() == 2

    with pytest.raises(FileNotFoundError):
        ray.data.read_orc([existing, missing], ignore_missing_paths=False).materialize()


def test_read_orc_file_extensions_filtering(
    ray_start_regular_shared, tmp_path, datasource_v2
):
    _write_orc(os.path.join(tmp_path, "data.orc"), pa.table({"id": [0, 1]}))
    # A non-ORC file in the same directory should be filtered out by default.
    with open(os.path.join(tmp_path, "_SUCCESS"), "w") as f:
        f.write("")

    ds = ray.data.read_orc(str(tmp_path))
    assert ds.count() == 2

    # A directory with no matching files raises a clear error.
    empty_dir = os.path.join(tmp_path, "empty")
    os.makedirs(empty_dir)
    with open(os.path.join(empty_dir, "_SUCCESS"), "w") as f:
        f.write("")
    with pytest.raises(ValueError):
        ray.data.read_orc(empty_dir)


def test_read_orc_override_num_blocks(
    ray_start_regular_shared, tmp_path, datasource_v2
):
    path = os.path.join(tmp_path, "data.orc")
    _write_orc(path, pa.table({"id": list(range(100))}))

    ds = ray.data.read_orc(path, override_num_blocks=1)

    assert ds.count() == 100
    assert ds.materialize().num_blocks() == 1


def test_read_orc_partitioned(ray_start_regular_shared, tmp_path, datasource_v2):
    from ray.data.datasource.partitioning import Partitioning, PartitionStyle

    os.makedirs(os.path.join(tmp_path, "year=2024"))
    _write_orc(
        os.path.join(tmp_path, "year=2024", "data.orc"),
        pa.table({"data": [0, 1]}),
    )

    ds = ray.data.read_orc(
        str(tmp_path), partitioning=Partitioning(PartitionStyle.HIVE)
    )

    rows = ds.take_all()
    assert sorted(row["data"] for row in rows) == [0, 1]
    assert all(row["year"] == "2024" for row in rows)


def test_read_orc_v2_unifies_schema_and_hive_partitions(
    ray_start_regular_shared, tmp_path, monkeypatch
):
    from ray.data.context import DataContext
    from ray.data.datasource.partitioning import Partitioning, PartitionStyle

    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", True)

    for year in ("2023", "2024"):
        partition_dir = tmp_path / f"year={year}"
        partition_dir.mkdir()
    _write_orc(str(tmp_path / "year=2023" / "first.orc"), pa.table({"id": [1]}))
    _write_orc(
        str(tmp_path / "year=2024" / "second.orc"),
        pa.table({"id": [2], "name": ["two"]}),
    )

    ds = ray.data.read_orc(
        str(tmp_path),
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        include_paths=True,
        override_num_blocks=1,
    )

    materialized = ds.materialize()
    rows = sorted(materialized.take_all(), key=lambda row: row["id"])
    assert ds.schema().names == ["id", "name", "year", "path"]
    assert rows[0]["id"] == 1
    assert rows[0]["name"] is None
    assert rows[0]["year"] == "2023"
    assert rows[0]["path"].endswith("first.orc")
    assert rows[1]["id"] == 2
    assert rows[1]["name"] == "two"
    assert rows[1]["year"] == "2024"
    assert rows[1]["path"].endswith("second.orc")
    assert materialized.num_blocks() == 1


def test_read_orc_v1_fallback(ray_start_regular_shared, tmp_path, monkeypatch):
    from ray.data.context import DataContext

    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", False)
    path = os.path.join(tmp_path, "data.orc")
    _write_orc(path, pa.table({"id": [1, 2]}))

    ds = ray.data.read_orc(path)

    assert sorted(row["id"] for row in ds.take_all()) == [1, 2]


def test_read_orc_partitioned_with_partition_filter(
    ray_start_regular_shared, tmp_path, datasource_v2
):
    from ray.data.datasource.partitioning import (
        Partitioning,
        PartitionStyle,
        PathPartitionFilter,
    )

    for year in ("2023", "2024"):
        os.makedirs(os.path.join(tmp_path, f"year={year}"))
        _write_orc(
            os.path.join(tmp_path, f"year={year}", "data.orc"),
            pa.table({"data": [0, 1]}),
        )

    partition_filter = PathPartitionFilter.of(
        filter_fn=lambda partitions: partitions["year"] == "2024",
        style=PartitionStyle.HIVE,
    )
    ds = ray.data.read_orc(
        str(tmp_path),
        partitioning=Partitioning(PartitionStyle.HIVE),
        partition_filter=partition_filter,
    )

    rows = ds.take_all()
    assert len(rows) == 2
    assert all(row["year"] == "2024" for row in rows)


def test_read_orc_multiple_stripes(ray_start_regular_shared, tmp_path, datasource_v2):

    path = os.path.join(tmp_path, "multi.orc")
    table = pa.table({"id": list(range(10000))})
    with pa.OSFile(path, "wb") as sink:
        orc.write_table(table, sink, stripe_size=64 * 1024)

    ds = ray.data.read_orc(path)

    assert ds.count() == 10000
    assert sorted(row["id"] for row in ds.take_all()) == list(range(10000))


def test_read_orc_empty_file(ray_start_regular_shared, tmp_path, datasource_v2):
    path = os.path.join(tmp_path, "empty.orc")
    table = pa.table(
        {
            "id": pa.array([], type=pa.int64()),
            "name": pa.array([], type=pa.string()),
        }
    )
    with pa.OSFile(path, "wb") as sink:
        orc.write_table(table, sink)

    ds = ray.data.read_orc(path)

    assert ds.count() == 0
    assert ds.take_all() == []


def test_orc_write(ray_start_regular_shared, tmp_path):
    input_df = pd.DataFrame({"id": [0, 1, 2], "name": ["a", "b", "c"]})
    ds = ray.data.from_blocks([input_df])

    ds.write_orc(tmp_path)

    output_df = _read_orc_dir(tmp_path).to_pandas()
    assert rows_same(input_df, output_df)


@pytest.mark.parametrize("override_num_blocks", [None, 2])
def test_orc_roundtrip(
    ray_start_regular_shared, tmp_path, override_num_blocks, datasource_v2
):
    df = pd.DataFrame({"one": [1, 2, 3], "two": ["a", "b", "c"]})

    ds = ray.data.from_pandas([df], override_num_blocks=override_num_blocks)
    ds.write_orc(tmp_path)

    ds2 = ray.data.read_orc(str(tmp_path))
    ds2df = ds2.to_pandas()
    assert rows_same(ds2df, df)
    for entry in ds2._execute().blocks:
        assert (
            # pyrefly: ignore[no-matching-overload]
            BlockAccessor.for_block(ray.get(entry.ref)).size_bytes()
            == entry.metadata.size_bytes
        )


def test_orc_write_rejects_stream_compression(tmp_path):
    with pytest.raises(
        ValueError,
        match=(
            "Pass the compression parameter straight to write_orc "
            "instead of via open_stream_args"
        ),
    ):
        ORCDatasink(str(tmp_path), open_stream_args={"compression": "gzip"})


def test_orc_write_rejects_zero_user_columns(tmp_path):
    block = BlockAccessor.for_block(
        pa.table({_BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(3)})
    )
    datasink = ORCDatasink(str(tmp_path))

    with pa.OSFile(os.path.join(tmp_path, "data.orc"), "wb") as file:
        with pytest.raises(ValueError, match="at least one column"):
            datasink.write_block_to_file(block, file)


def test_orc_write_strips_internal_columns(tmp_path):
    block = BlockAccessor.for_block(
        pa.table(
            {
                _BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(3),
                "id": [1, 2, 3],
            }
        )
    )
    output_path = os.path.join(tmp_path, "data.orc")
    datasink = ORCDatasink(str(tmp_path))

    with pa.OSFile(output_path, "wb") as file:
        datasink.write_block_to_file(block, file)

    output = orc.read_table(output_path)
    assert output.schema.names == ["id"]
    assert output.column("id").to_pylist() == [1, 2, 3]


def test_orc_write_compression(ray_start_regular_shared, tmp_path):
    input_df = pd.DataFrame({"id": [0, 1, 2]})
    ds = ray.data.from_blocks([input_df])

    ds.write_orc(tmp_path, compression="zstd")

    filenames = _list_visible_files(tmp_path)
    assert len(filenames) == 1
    output_file = os.path.join(tmp_path, filenames[0])
    assert orc.ORCFile(output_file).compression == "ZSTD"
    output_df = orc.read_table(output_file).to_pandas()
    assert rows_same(input_df, output_df)


def test_orc_write_args_fn_overrides_args(ray_start_regular_shared, tmp_path):
    ds = ray.data.range(3)

    ds.write_orc(
        tmp_path,
        arrow_orc_args_fn=lambda: {"compression": "zstd"},
        compression="uncompressed",
    )

    filenames = _list_visible_files(tmp_path)
    assert filenames
    assert all(
        orc.ORCFile(os.path.join(tmp_path, filename)).compression == "ZSTD"
        for filename in filenames
    )


def test_orc_write_empty(ray_start_regular_shared, tmp_path):
    df = pd.DataFrame({"id": pd.Series([], dtype="int64")})
    ds = ray.data.from_pandas(df)

    ds.write_orc(tmp_path)

    assert _list_visible_files(tmp_path) == []


@pytest.mark.parametrize("min_rows_per_file", [5, 10, 50])
def test_orc_write_min_rows_per_file(
    tmp_path, ray_start_regular_shared, min_rows_per_file
):
    ray.data.range(100, override_num_blocks=20).write_orc(
        tmp_path, min_rows_per_file=min_rows_per_file
    )

    filenames = _list_visible_files(tmp_path)
    assert len(filenames) == 100 // min_rows_per_file
    for filename in filenames:
        num_rows_written = orc.read_table(os.path.join(tmp_path, filename)).num_rows
        assert num_rows_written == min_rows_per_file


@pytest.mark.parametrize("min_rows_per_file", [0, -1])
def test_orc_write_rejects_non_positive_min_rows_per_file(
    ray_start_regular_shared, tmp_path, min_rows_per_file
):
    with pytest.raises(
        ValueError, match="min_rows_per_file must be a positive integer"
    ):
        ray.data.range(1).write_orc(tmp_path, min_rows_per_file=min_rows_per_file)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("project", [False, True])
def test_read_orc_mixed_partition_projection(
    ray_start_regular_shared, tmp_path, datasource_v2, reverse, project
):
    from ray.data.datasource.partitioning import Partitioning, PartitionStyle

    root = tmp_path / "root.orc"
    partition_dir = tmp_path / "year=2024"
    partition_dir.mkdir()
    partition = partition_dir / "data.orc"
    _write_orc(str(root), pa.table({"id": [1]}))
    _write_orc(str(partition), pa.table({"id": [3]}))
    paths = [str(partition), str(root)] if reverse else str(tmp_path)
    ds = ray.data.read_orc(
        paths, partitioning=Partitioning(PartitionStyle.HIVE), override_num_blocks=1
    )
    if project:
        ds = ds.select_columns(["year", "id"])
    assert sorted(ds.take_all(), key=lambda row: row["id"]) == [
        {"id": 1, "year": None},
        {"id": 3, "year": "2024"},
    ]


@pytest.mark.parametrize("field_names", [None, ["year"]])
def test_read_orc_partition_conflict_follows_reader_version(
    ray_start_regular_shared, tmp_path, datasource_v2, field_names
):
    from ray.data.datasource.partitioning import Partitioning, PartitionStyle
    from ray.data.expressions import col
    from ray.exceptions import RayTaskError

    root = tmp_path / "root.orc"
    partition_dir = tmp_path / "year=2024"
    partition_dir.mkdir()
    partition = partition_dir / "data.orc"
    _write_orc(str(root), pa.table({"id": [1], "year": ["from-file"]}))
    _write_orc(str(partition), pa.table({"id": [2], "year": ["from-file"]}))
    ds = ray.data.read_orc(
        [str(root), str(partition)],
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=field_names),
        override_num_blocks=1,
    )
    expected_exceptions: tuple[type[Exception], ...] = (
        ValueError,
        RayTaskError,
    )
    filtered = ds.filter(expr=col("year") == "from-file").select_columns(["id"])
    if not datasource_v2:
        with pytest.raises(expected_exceptions, match="Partition column year"):
            filtered.take_all()
    else:
        # Declaring partition keys must not change a root file's stored value.
        assert filtered.take_all() == [{"id": 1}]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "operation", ["full", "project", "filter", "filter_only", "partition_filter"]
)
@pytest.mark.parametrize(
    "physical_type,logical_type,path_value,stored_value,root_value,expected",
    [
        pytest.param(
            pa.float32(),
            pa.float64(),
            "0.1",
            0.1,
            0.2,
            0.1,
            id="inferred-float-widening",
        ),
        pytest.param(
            pa.int32(),
            pa.int64(),
            "2147483647",
            2147483647,
            2147483648,
            2147483647,
            id="inferred-integer-widening",
        ),
        pytest.param(
            pa.decimal128(6, 2),
            pa.decimal128(10, 4),
            "1.2300",
            Decimal("1.23"),
            Decimal("2.3400"),
            Decimal("1.2300"),
            id="inferred-decimal-scale",
        ),
        pytest.param(
            pa.bool_(),
            pa.bool_(),
            "true",
            True,
            False,
            True,
            id="bool",
        ),
    ],
)
def test_read_orc_v2_stored_partition_logical_types(
    ray_start_regular_shared,
    tmp_path,
    monkeypatch,
    operation,
    reverse,
    physical_type,
    logical_type,
    path_value,
    stored_value,
    root_value,
    expected,
):
    from ray.data.context import DataContext
    from ray.data.datasource.partitioning import Partitioning, PartitionStyle

    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", True)
    root = tmp_path / "root.orc"
    directory = tmp_path / f"key={path_value}"
    directory.mkdir()
    partition = directory / "data.orc"
    _write_orc(
        str(root),
        pa.table({"id": [0], "key": pa.array([root_value], type=logical_type)}),
    )
    _write_orc(
        str(partition),
        pa.table(
            {
                "id": [1, 2, 3],
                "key": pa.array([stored_value, None, stored_value], type=physical_type),
            }
        ),
    )
    # Discovery and typed path pruning must agree in either sample order.
    paths = [str(partition), str(root)] if reverse else [str(root), str(partition)]
    ds = ray.data.read_orc(
        paths,
        partitioning=Partitioning(PartitionStyle.HIVE),
        override_num_blocks=1,
    )
    assert ds.schema().base_schema.field("key").type == logical_type
    if operation in {"filter", "filter_only"}:
        ds = ds.filter(expr=(col("key") == expected) | (col("id") < 0)).limit(2)
    if operation == "partition_filter":
        ds = ds.filter(expr=col("key") == expected).limit(2)
    if operation == "project":
        ds = ds.select_columns(["key", "id"])
    elif operation == "filter_only":
        ds = ds.select_columns(["id"])
    rows = sorted(ds.take_all(), key=lambda row: row["id"])
    if operation == "filter_only":
        assert rows == [{"id": 1}, {"id": 2}]
    elif operation in {"filter", "partition_filter"}:
        assert rows == [{"id": 1, "key": expected}, {"id": 2, "key": expected}]
    else:
        assert rows == [{"id": 0, "key": root_value}] + [
            {"id": value, "key": expected} for value in [1, 2, 3]
        ]


def _trace_orc_batch_sizing(monkeypatch, trace_path):
    from ray.data._internal.datasource_v2.formats.orc.orc_datasource_v2 import (
        OrcDatasourceV2,
    )
    from ray.data._internal.datasource_v2.formats.orc.orc_scanner import OrcScanner

    original_create_scanner = OrcDatasourceV2.create_scanner

    class TracingScanner(OrcScanner):
        def create_reader(self):
            import uuid

            reader = super().create_reader()
            reader_id = uuid.uuid4().hex
            read_count = 0
            original_read = reader.read
            original_iter = reader._iter_fragment_tables

            def traced_read(input_split):
                nonlocal read_count
                read_count += 1
                yield from original_read(input_split)

            def traced_iter(fragment, scanner_kwargs):
                with open(trace_path, "a") as trace:
                    trace.write(
                        json.dumps(
                            {
                                "event": "scan",
                                "reader": reader_id,
                                "read_count": read_count,
                                "path": fragment.path,
                                "target": reader._target_block_size,
                                "batch_size": scanner_kwargs["batch_size"],
                            }
                        )
                        + "\n"
                    )
                for table in original_iter(fragment, scanner_kwargs):
                    with open(trace_path, "a") as trace:
                        trace.write(
                            json.dumps(
                                {
                                    "event": "batch",
                                    "rows": table.num_rows,
                                    "nbytes": table.nbytes,
                                }
                            )
                            + "\n"
                        )
                    yield table

            reader.read = traced_read
            reader._iter_fragment_tables = traced_iter
            return reader

    def create_scanner(datasource, schema, filesystem=None, **options):
        scanner = original_create_scanner(datasource, schema, filesystem, **options)
        return TracingScanner(
            **{field.name: getattr(scanner, field.name) for field in fields(scanner)}
        )

    monkeypatch.setattr(OrcDatasourceV2, "create_scanner", create_scanner)


@pytest.mark.parametrize("file_count", [1, 2])
def test_read_orc_v2_batch_sizing_fallback(
    ray_start_regular_shared, tmp_path, monkeypatch, file_count
):
    from ray.data._internal.datasource_v2.common.file_reader import (
        _ARROW_DEFAULT_BATCH_SIZE,
    )
    from ray.data.context import DataContext

    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", True)
    monkeypatch.setattr(DataContext.get_current(), "target_max_block_size", 128)
    trace_path = str(tmp_path / "batch-sizing.jsonl")
    _trace_orc_batch_sizing(monkeypatch, trace_path)
    for index in range(file_count):
        _write_orc(
            str(tmp_path / f"part-{index}.orc"),
            pa.table({"id": [index], "payload": [[None, "x" * 512]]}),
        )
    rows = ray.data.read_orc(str(tmp_path), override_num_blocks=file_count).take_all()
    assert sorted(rows, key=lambda row: row["id"]) == [
        {"id": index, "payload": [None, "x" * 512]} for index in range(file_count)
    ]
    with open(trace_path) as trace:
        records = [json.loads(line) for line in trace]
    requests = [record for record in records if record["event"] == "scan"]
    assert len(requests) == file_count
    assert all(request["read_count"] == 1 for request in requests)
    assert all(request["target"] == 128 for request in requests)
    assert all(
        request["batch_size"] == _ARROW_DEFAULT_BATCH_SIZE for request in requests
    )


@pytest.mark.parametrize("target", [65536, 131072])
@pytest.mark.parametrize("project_narrow", [False, True])
def test_read_orc_v2_initial_batch_sizing(
    ray_start_regular_shared, tmp_path, monkeypatch, target, project_narrow
):
    from ray.data.context import DataContext

    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", True)
    monkeypatch.setattr(DataContext.get_current(), "target_max_block_size", target)
    trace_path = str(tmp_path / "initial-batch-sizing.jsonl")
    _trace_orc_batch_sizing(monkeypatch, trace_path)
    table = pa.table({"id": range(256), "payload": ["x" * 4096] * 256})
    path = str(tmp_path / "data.orc")
    _write_orc(path, table)
    dataset = ray.data.read_orc(path, override_num_blocks=1)
    if project_narrow:
        dataset = dataset.select_columns(["id"])
    rows = sorted(dataset.take_all(), key=lambda row: row["id"])
    assert rows == (table.select(["id"]) if project_narrow else table).to_pylist()
    with open(trace_path) as trace:
        records = [json.loads(line) for line in trace]
    scans = [record for record in records if record["event"] == "scan"]
    batches = [record for record in records if record["event"] == "batch"]
    expected_size = 256 if project_narrow else target // 4096
    assert len(scans) == 1
    assert scans[0]["read_count"] == 1
    assert scans[0]["target"] == target
    assert scans[0]["batch_size"] == expected_size
    assert batches[0]["rows"] == expected_size
    assert sum(batch["rows"] for batch in batches) == 256
    assert all(batch["rows"] <= expected_size for batch in batches)
    if not project_narrow:
        assert batches[0]["nbytes"] < table.nbytes


def test_read_orc_v1_fallback_preserves_columns_outside_v2_sample(
    ray_start_regular_shared, tmp_path, monkeypatch
):
    from ray.data.context import DataContext

    # V1 preserves columns that are absent from the V2 schema sample.
    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", False)
    for index in range(20):
        table: dict[str, list[int] | list[str]] = {"id": [index]}
        if index == 19:
            table["extra"] = ["late"]
        _write_orc(str(tmp_path / f"part-{index:02d}.orc"), pa.table(table))
    rows = sorted(
        ray.data.read_orc(str(tmp_path), override_num_blocks=1).take_all(),
        key=lambda row: row["id"],
    )
    assert len(rows) == 20
    assert rows[-1] == {"id": 19, "extra": "late"}


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
