"""Unit tests for :class:`ParquetDatasourceV2`.

These tests exercise schema inference, scanner/estimator creation, and
include-paths schema augmentation against a local tmpdir.
"""

import os
import sys
from unittest.mock import Mock, PropertyMock

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

from ray.data._internal.datasource_v2.common import file_reader
from ray.data._internal.datasource_v2.common.file_pruners import (
    PartitionPredicatePruner,
)
from ray.data._internal.datasource_v2.common.online_bin_packer import (
    OnlineBinPacker,
)
from ray.data._internal.datasource_v2.common.schema_inference import (
    _SCHEMA_READ_BATCH_SIZE,
)
from ray.data._internal.datasource_v2.common.synthesized_columns import RowHashColumn
from ray.data._internal.datasource_v2.formats.parquet.footer_file_indexer import (
    ChunkedFile,
    FooterFileIndexer,
)
from ray.data._internal.datasource_v2.formats.parquet.footer_reader import (
    FooterReader,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_datasource_v2 import (
    DEFAULT_BIN_PACKING_BYTES,
    ParquetDatasourceV2,
    _read_parquet_schema,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_file_reader import (
    ParquetFileReader,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
    ParquetScanner,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_utils import (
    read_format_kwargs,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FileChunk,
    FileManifest,
)
from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
    PartitionHints,
)
from ray.data._internal.util import unify_schemas_with_validation
from ray.data.context import DataContext
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.expressions import col


def test_read_pruning_does_not_depend_on_listing_hook(tmp_path):
    class NoListingPruner(ParquetScanner):
        def pushed_partition_pruner(self):
            return None

    scanner = NoListingPruner(
        schema=pa.schema([("id", pa.int64()), ("year", pa.int64())]),
        partitioning=Partitioning(PartitionStyle.HIVE),
    ).prune_partitions(col("year") == 2024)
    paths = [
        str(tmp_path / "root.parquet"),
        str(tmp_path / "year=2024" / "data.parquet"),
        str(tmp_path / "year=2023" / "data.parquet"),
    ]
    manifest = FileManifest.construct_manifest(
        paths=paths, sizes=[1] * 3, chunk_metadatas=[None] * 3
    )
    assert scanner.pushed_partition_pruner() is None
    assert scanner.prune_input_split(manifest).paths.tolist() == paths[:2]


def test_reader_partition_conversion_error_has_path_and_cause(tmp_path):
    import pyarrow.dataset as pds

    path = tmp_path / "year=invalid" / "data.parquet"
    path.parent.mkdir()
    pq.write_table(pa.table({"id": [1], "year": [2024]}), path)
    reader = ParquetFileReader(
        schema=pa.schema([("id", pa.int64()), ("year", pa.int64())]),
        partitioning=Partitioning(PartitionStyle.HIVE),
        predicate=col("year") == 2024,
    )
    fragment = next(pds.dataset(str(path), format="parquet").get_fragments())
    with pytest.raises(pa.ArrowInvalid) as error:
        list(reader._iter_fragment_tables(fragment, {}))
    assert str(path) in str(error.value)
    assert isinstance(error.value.__cause__, pa.ArrowInvalid)


def _write_parquet(path: str, table: pa.Table) -> None:
    pq.write_table(table, path)


def _manifest_of(paths):
    sizes = [os.path.getsize(p) for p in paths]
    return FileManifest.construct_manifest(
        paths=paths, sizes=sizes, chunk_metadatas=[None] * len(paths)
    )


@pytest.mark.parametrize("size", [None, 123])
def test_parquet_schema_reader_uses_listed_size_and_retries(monkeypatch, size):
    import pyarrow.dataset as pds

    expected = pa.schema([("a", pa.int64())])
    metadata = Mock()
    metadata.schema.to_arrow_schema.return_value = expected
    fragment = Mock()
    metadata_property = PropertyMock(
        side_effect=[OSError("retryable footer error"), metadata]
    )
    type(fragment).metadata = metadata_property
    file_format = Mock()
    file_format.make_fragment.return_value = fragment
    monkeypatch.setattr(pds, "ParquetFileFormat", lambda: file_format)
    monkeypatch.setattr(DataContext.get_current(), "retried_io_errors", ["retryable"])
    monkeypatch.setattr("ray._common.retry.time.sleep", lambda _: None)
    filesystem = pafs.LocalFileSystem()

    assert _read_parquet_schema("test.parquet", filesystem, size) == expected
    file_format.make_fragment.assert_called_once_with(
        "test.parquet", filesystem=filesystem, file_size=size
    )
    assert metadata_property.call_count == 2


@pytest.mark.parametrize("attempts", [1, 3])
def test_parquet_schema_reader_respects_io_retry_max_attempts(monkeypatch, attempts):
    import pyarrow.dataset as pds

    fragment = Mock()
    metadata_property = PropertyMock(side_effect=OSError("retryable footer error"))
    type(fragment).metadata = metadata_property
    file_format = Mock()
    file_format.make_fragment.return_value = fragment
    monkeypatch.setattr(pds, "ParquetFileFormat", lambda: file_format)
    monkeypatch.setattr("ray._common.retry.time.sleep", lambda _: None)
    ctx = DataContext(io_retry_max_attempts=attempts)
    ctx.retried_io_errors = ["retryable"]

    with DataContext.current(ctx):
        with pytest.raises(OSError, match="retryable footer error"):
            _read_parquet_schema("test.parquet", pafs.LocalFileSystem(), 123)

    assert metadata_property.call_count == attempts


def test_infer_schema_unpartitioned(tmp_path):
    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"a": [1, 2, 3], "b": ["x", "y", "z"]}))

    datasource = ParquetDatasourceV2([str(file_path)])
    schema = datasource.infer_schema(_manifest_of([str(file_path)]))

    assert schema.names == ["a", "b"]
    assert schema.field("a").type == pa.int64()
    assert schema.field("b").type == pa.string()


def test_infer_schema_preserves_unifier_nullability_for_missing_field(tmp_path):
    first = str(tmp_path / "first.parquet")
    second = str(tmp_path / "second.parquet")
    first_schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
    second_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("late", pa.string(), nullable=False),
        ]
    )
    _write_parquet(first, pa.Table.from_arrays([pa.array([1])], schema=first_schema))
    _write_parquet(
        second,
        pa.Table.from_arrays(
            [pa.array([2]), pa.array(["value"])], schema=second_schema
        ),
    )

    datasource = ParquetDatasourceV2([str(tmp_path)])
    schema = datasource.infer_schema(_manifest_of([first, second]))

    expected = unify_schemas_with_validation(
        [pq.read_schema(first), pq.read_schema(second)]
    )
    assert schema == expected


def test_infer_schema_preserves_unifier_nullability_for_missing_struct_child(tmp_path):
    first = str(tmp_path / "first.parquet")
    second = str(tmp_path / "second.parquet")
    first_schema = pa.schema(
        [
            pa.field(
                "nested",
                pa.struct([pa.field("a", pa.int64(), nullable=False)]),
                nullable=False,
            )
        ]
    )
    second_schema = pa.schema(
        [
            pa.field(
                "nested",
                pa.struct(
                    [
                        pa.field("a", pa.int64(), nullable=False),
                        pa.field("late", pa.string(), nullable=False),
                    ]
                ),
                nullable=False,
            )
        ]
    )
    _write_parquet(
        first, pa.Table.from_pylist([{"nested": {"a": 1}}], schema=first_schema)
    )
    _write_parquet(
        second,
        pa.Table.from_pylist(
            [{"nested": {"a": 2, "late": "value"}}], schema=second_schema
        ),
    )

    datasource = ParquetDatasourceV2([str(tmp_path)])
    schema = datasource.infer_schema(_manifest_of([first, second]))

    expected = unify_schemas_with_validation(
        [pq.read_schema(first), pq.read_schema(second)]
    )
    assert schema == expected


def test_infer_schema_promotes_null_field_to_struct(tmp_path):
    first = str(tmp_path / "first.parquet")
    second = str(tmp_path / "second.parquet")
    _write_parquet(first, pa.table({"nested": pa.array([None], type=pa.null())}))
    _write_parquet(
        second,
        pa.table({"nested": pa.array([{"a": 1}], type=pa.struct([("a", pa.int64())]))}),
    )

    datasource = ParquetDatasourceV2([str(tmp_path)])
    schema = datasource.infer_schema(_manifest_of([first, second]))

    assert pa.types.is_struct(schema.field("nested").type)
    assert schema.field("nested").type.field("a").type == pa.int64()


def test_infer_schema_unifies_across_footer_batches(tmp_path):
    paths = []
    for i in range(_SCHEMA_READ_BATCH_SIZE + 1):
        path = str(tmp_path / f"f{i:03d}.parquet")
        if i == _SCHEMA_READ_BATCH_SIZE:
            table = pa.table({"a": [i], "late": ["value"]})
        else:
            table = pa.table({"a": [i]})
        _write_parquet(path, table)
        paths.append(path)

    datasource = ParquetDatasourceV2([str(tmp_path)])
    schema = datasource.infer_schema(_manifest_of(paths))

    assert schema.names == ["a", "late"]


def test_infer_schema_hive_partitioned(tmp_path):
    for part in ["a", "b"]:
        d = tmp_path / f"color={part}"
        d.mkdir()
        _write_parquet(str(d / "data.parquet"), pa.table({"x": [1, 2]}))

    first_file = str(tmp_path / "color=a" / "data.parquet")
    datasource = ParquetDatasourceV2(
        [str(tmp_path)], partitioning=Partitioning(PartitionStyle.HIVE)
    )
    schema = datasource.infer_schema(_manifest_of([first_file]))

    assert "x" in schema.names
    assert "color" in schema.names
    assert schema.field("color").type == pa.string()


def test_partition_path_outside_schema_sample_uses_logical_values(tmp_path):
    roots = []
    for index in range(16):
        path = tmp_path / f"root-{index}.parquet"
        pq.write_table(pa.table({"id": [index], "year": ["2023"]}), path)
        roots.append(str(path))
    partition = tmp_path / "year=2024" / "data.parquet"
    partition.parent.mkdir()
    pq.write_table(pa.table({"id": [100]}), partition)
    datasource = ParquetDatasourceV2([*roots, str(partition)])
    sample = _manifest_of(roots)
    schema = datasource.infer_schema(sample)
    scanner = datasource.create_scanner(
        schema, partitioning=datasource.resolve_partitioning(sample)
    )
    scanner, residual = scanner.push_filters(col("year") == "2024")
    assert residual is None
    rows = [
        row
        for table in scanner.create_reader().read(
            _manifest_of([*roots, str(partition)])
        )
        for row in table.to_pylist()
    ]
    assert rows == [{"id": 100, "year": "2024"}]


@pytest.mark.parametrize("fallback", [False, True])
@pytest.mark.parametrize("operation", ["and", "or"])
def test_mixed_root_reader_uses_logical_types_before_filtering(
    tmp_path, monkeypatch, fallback, operation
):
    from ray.data._internal.datasource_v2.formats.parquet import parquet_file_reader

    normalizations = []
    normalize = Partitioning._normalize_base_dir

    def track_normalization(scheme):
        normalizations.append(scheme.base_dir)
        normalize(scheme)

    monkeypatch.setattr(Partitioning, "_normalize_base_dir", track_normalization)
    root = tmp_path / "root.parquet"
    partition = tmp_path / "year=2024" / "data.parquet"
    partition.parent.mkdir()
    pq.write_table(pa.table({"id": [-1, -2], "year": ["2024", "2023"]}), root)
    pq.write_table(pa.table({"id": [1, 2], "year": ["1900", "1900"]}), partition)
    schema = pa.schema([("id", pa.int64()), ("year", pa.int64())])
    predicate = (
        ((col("year") == 2024) & (col("id") > 0))
        if operation == "and"
        else ((col("year") == 2024) | (col("id") == -2))
    )
    monkeypatch.setattr(
        parquet_file_reader, "_needs_nested_type_fallback", lambda *args: fallback
    )
    reader = ParquetFileReader(
        schema=schema,
        partitioning=Partitioning(
            PartitionStyle.HIVE, field_names=["year"], field_types={"year": int}
        ),
        predicate=predicate,
    )
    rows = [
        row
        for table in reader.read(_manifest_of([str(root), str(partition)]))
        for row in table.to_pylist()
    ]
    expected = [1, 2] if operation == "and" else [-2, -1, 1, 2]
    assert sorted(row["id"] for row in rows) == expected
    assert all(isinstance(row["year"], int) for row in rows)
    assert {row["year"] for row in rows if row["id"] > 0} == {2024}
    assert len(normalizations) == 1


@pytest.mark.parametrize("prelisted", [False, True])
def test_footer_listing_stops_after_proven_partition_survivors(
    tmp_path, monkeypatch, prelisted
):
    import ray
    from ray.data._internal.datasource_v2.common.listing_utils import (
        list_files_for_each_block,
    )
    from ray.data._internal.datasource_v2.formats.parquet import footer_file_indexer
    from ray.data._internal.execution.interfaces.task_context import TaskContext

    root = tmp_path / "root.parquet"
    first = tmp_path / "year=2024" / "first.parquet"
    tail = tmp_path / "year=2024" / "tail.parquet"
    rejected = tmp_path / "year=2023" / "rejected.parquet"
    first.parent.mkdir()
    rejected.parent.mkdir()
    root_table = pa.table({"id": list(range(100)), "year": ["2024"] + ["2023"] * 99})
    pq.write_table(root_table, root, row_group_size=100)
    pq.write_table(pa.table({"id": list(range(100, 120))}), first)
    pq.write_table(pa.table({"id": list(range(120, 140))}), tail)
    pq.write_table(root_table, rejected)
    scheme = Partitioning(PartitionStyle.HIVE, field_names=["year"])
    pruner = PartitionPredicatePruner(
        scheme, col("year") == "2024", schema=root_table.schema, keep_unknown=True
    )
    scanned = []

    class Actor:
        def __init__(self, *args, **kwargs):
            self.reader = FooterReader(*args, **kwargs)
            self.read_footers = self

        def remote(self, files, **kwargs):
            def results():
                for file in files:
                    scanned.append(file.path)
                    yield [self.reader._read_and_chunk(file)]

            return results()

    class ActorClass:
        @staticmethod
        def options(**kwargs):
            class Builder:
                @staticmethod
                def remote(*args, **kwargs):
                    return Actor(*args, **kwargs)

            return Builder

    monkeypatch.setattr(footer_file_indexer, "FooterReaderActor", ActorClass)
    monkeypatch.setattr(ray, "get", lambda ref: ref)
    monkeypatch.setattr(ray, "kill", lambda actor: None)
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_NUM_ACTORS", "1")
    indexer = FooterFileIndexer(
        ignore_missing_paths=False,
        partitioning=scheme,
        footer_batch_size=1,
        max_inflight_batches=1,
    )
    paths = [str(root), str(rejected), str(first), str(tail)]
    blocks = list(
        list_files_for_each_block(
            [_manifest_of(paths).as_block()],
            TaskContext(task_idx=0, op_name="ListFiles"),
            indexer=indexer,
            filesystem=ParquetDatasourceV2([str(root)]).filesystem,
            partition_pruner=pruner,
            limit=10,
            preserve_order=True,
            prelisted_file_infos=prelisted,
        )
    )
    assert scanned == [str(root), str(first)]
    assert [
        str(path) for block in blocks for path in FileManifest(block).paths
    ] == scanned


@pytest.mark.parametrize("filtered", [False, True])
def test_tensor_reader_preserves_projected_partition_values(tmp_path, filtered):
    from ray.data._internal.tensor_extensions.arrow import ArrowTensorTypeV2

    path = tmp_path / "year=2024" / "data.parquet"
    path.parent.mkdir()
    tensor = pa.ExtensionArray.from_storage(
        ArrowTensorTypeV2((1,), pa.int64()),
        pa.array([[1], [2]], type=pa.large_list(pa.int64())),
    )
    table = pa.table({"id": [1, 2], "tensor": tensor})
    pq.write_table(table, path)
    columns = ["tensor", "year"]
    reader = ParquetFileReader(
        schema=table.schema.append(pa.field("year", pa.string())),
        columns=columns,
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year"]),
        predicate=col("year") == "2024" if filtered else None,
    )
    assert reader._file_dataset_schema is None
    batches = list(reader.read(_manifest_of([str(path)])))
    assert sum(batch.num_rows for batch in batches) == 2
    assert all(batch.column_names == columns for batch in batches)
    assert all(
        batch["year"].to_pylist() == ["2024"] * batch.num_rows for batch in batches
    )
    assert [value for batch in batches for value in batch["tensor"].to_pylist()] == [
        [1],
        [2],
    ]


def test_infer_schema_with_include_paths(tmp_path):
    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"a": [1, 2]}))

    datasource = ParquetDatasourceV2([str(file_path)], include_paths=True)
    schema = datasource.infer_schema(_manifest_of([str(file_path)]))

    assert "path" in schema.names
    assert schema.field("path").type == pa.string()


def test_infer_schema_returns_empty_schema_on_empty_manifest(tmp_path):
    datasource = ParquetDatasourceV2([str(tmp_path)])
    empty = FileManifest.construct_manifest(paths=[], sizes=[], chunk_metadatas=[])
    schema = datasource.infer_schema(empty)
    assert schema.names == []


def test_create_scanner_returns_parquet_scanner(tmp_path):
    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"a": [1]}))

    datasource = ParquetDatasourceV2([str(file_path)])
    schema = datasource.infer_schema(_manifest_of([str(file_path)]))
    scanner = datasource.create_scanner(schema)

    assert isinstance(scanner, ParquetScanner)
    assert scanner.schema == schema


@pytest.mark.parametrize("cap,expected_workers", [(2, 2), (4, 3), (0, None)])
def test_parquet_fragment_workers(tmp_path, monkeypatch, cap, expected_workers):
    monkeypatch.setattr(file_reader, "_MAX_FRAGMENT_WORKERS", cap)
    monkeypatch.setattr(
        DataContext.get_current().execution_options, "preserve_order", False
    )
    paths = [str(tmp_path / f"{i}.parquet") for i in range(3)]
    schema = pa.schema([("id", pa.int64())])
    for i, path in enumerate(paths):
        pq.write_table(pa.table({"id": [i]}, schema=schema), path)
    pool = Mock(wraps=file_reader.make_async_gen)
    monkeypatch.setattr(file_reader, "make_async_gen", pool)

    scanner = ParquetDatasourceV2(paths).create_scanner(schema)
    batches = scanner.create_reader().read(_manifest_of(paths))
    ids = [value for batch in batches for value in batch["id"].to_pylist()]
    assert sorted(ids) == [0, 1, 2]
    if expected_workers is None:
        pool.assert_not_called()
    else:
        pool.assert_called_once()
        assert pool.call_args.kwargs["num_workers"] == expected_workers
        assert pool.call_args.kwargs["preserve_ordering"]


def _bin_bytes(partitioner, sizes):
    """The bytes in each bin ``partitioner`` makes of one file's row groups."""
    partitioner.add_input(
        FileManifest.construct_manifest(
            paths=["f"] * len(sizes),
            sizes=[sum(sizes)] * len(sizes),
            chunk_metadatas=[
                FileChunk(unit_ids=(i,), num_rows=1, size_bytes=size).to_metadata()
                for i, size in enumerate(sizes)
            ],
        )
    )
    partitioner.finalize()
    bins = []
    while partitioner.has_partition():
        chunks = partitioner.next_partition().file_chunk_metadatas
        bins.append(sum(chunk["size_bytes"] for chunk in chunks))
    return bins


@pytest.mark.parametrize(
    "bucket",
    [
        pytest.param(2, id="small_block_target"),
        pytest.param(sys.maxsize, id="block_sizing_off"),
    ],
)
def test_file_partitioner_bins_ignore_the_block_target(tmp_path, bucket):
    """Bins close at ``DEFAULT_BIN_PACKING_BYTES`` whatever the block target."""
    budget = DEFAULT_BIN_PACKING_BYTES
    datasource = ParquetDatasourceV2([str(tmp_path)])
    hints = PartitionHints(min_bucket_size=1, max_bucket_size=bucket, num_buckets=7)
    partitioner = datasource.get_file_partitioner(hints=hints)
    assert isinstance(partitioner, OnlineBinPacker)
    assert _bin_bytes(partitioner, [budget // 2] * 4) == [budget, budget]


@pytest.mark.parametrize(
    "schema, expected",
    [
        pytest.param(None, {"a"}, id="no_cast"),
        pytest.param(pa.schema([("a", pa.string())]), set(), id="cast_to_string"),
        pytest.param(
            pa.schema([("a", pa.dictionary(pa.int32(), pa.string()))]),
            {"a"},
            id="cast_to_dictionary",
        ),
    ],
)
def test_read_passes_the_dictionary_columns_its_cast_keeps(schema, expected):
    """A read that casts to the schema passes ``dictionary_columns`` only for the
    columns the schema holds as dictionaries."""
    kwargs = read_format_kwargs({"dictionary_columns": ["a"]}, schema)
    assert set(kwargs.get("dictionary_columns", ())) == expected


def test_paths_and_filesystem_resolved(tmp_path):
    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"a": [1]}))

    datasource = ParquetDatasourceV2([str(file_path)])
    # _resolve_paths_and_filesystem produces a concrete filesystem even when
    # the caller passed None.
    assert datasource.filesystem is not None
    assert len(datasource.paths) == 1


def test_none_file_extensions_disables_filtering(tmp_path):
    file_path = tmp_path / "data"
    _write_parquet(str(file_path), pa.table({"a": [1]}))

    datasource = ParquetDatasourceV2([str(file_path)], file_extensions=None)

    assert datasource.file_extensions is None


def test_default_file_extensions_filters_for_parquet(tmp_path):
    datasource = ParquetDatasourceV2([str(tmp_path)])

    assert datasource.file_extensions == ["parquet"]


def test_infer_schema_with_include_row_hash(tmp_path):
    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"a": [1, 2]}))

    datasource = ParquetDatasourceV2([str(file_path)], include_row_hash=True)
    schema = datasource.infer_schema(_manifest_of([str(file_path)]))

    assert "row_hash" in schema.names
    assert schema.field("row_hash").type == pa.uint64()


def test_infer_schema_with_include_row_hash_existing_column_promoted_to_uint64(
    tmp_path,
):
    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"val": [1, 2], "row_hash": [10, 20]}))

    datasource = ParquetDatasourceV2([str(file_path)], include_row_hash=True)
    schema = datasource.infer_schema(_manifest_of([str(file_path)]))

    assert schema.field("row_hash").type == pa.uint64()


def test_create_scanner_propagates_include_row_hash(tmp_path):
    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"a": [1]}))

    datasource = ParquetDatasourceV2([str(file_path)], include_row_hash=True)
    schema = datasource.infer_schema(_manifest_of([str(file_path)]))
    scanner = datasource.create_scanner(schema)

    assert scanner.synthesized_columns == (RowHashColumn(),)


@pytest.mark.parametrize("fallback", [False, True])
def test_missing_partition_column_without_projection(
    ray_start_regular_shared, tmp_path, fallback
):
    import ray

    root = tmp_path / "root.parquet"
    partition = tmp_path / "year=2024" / "data.parquet"
    partition.parent.mkdir()
    pq.write_table(pa.table({"id": [1]}), root)
    pq.write_table(pa.table({"id": [2]}), partition)

    @ray.remote
    def read_files(paths, force_fallback):
        import os
        from unittest.mock import patch

        import pyarrow as pa

        from ray.data._internal.datasource_v2.formats.parquet import parquet_file_reader
        from ray.data._internal.datasource_v2.formats.parquet.parquet_file_reader import (
            ParquetFileReader,
        )
        from ray.data._internal.datasource_v2.interfaces.file_manifest import (
            FileManifest,
        )
        from ray.data.datasource.partitioning import Partitioning, PartitionStyle

        with patch.object(
            parquet_file_reader,
            "_needs_nested_type_fallback",
            return_value=force_fallback,
        ):
            reader = ParquetFileReader(
                schema=pa.schema([("id", pa.int64()), ("year", pa.int64())]),
                partitioning=Partitioning(
                    PartitionStyle.HIVE,
                    field_names=["year"],
                    field_types={"year": int},
                ),
            )
            manifest = FileManifest.construct_manifest(
                paths=paths,
                sizes=[os.path.getsize(path) for path in paths],
                chunk_metadatas=[None] * len(paths),
            )
            return list(reader.read(manifest))

    tables = ray.get(read_files.remote([str(root), str(partition)], fallback))
    rows = sorted(
        (row for table in tables for row in table.to_pylist()), key=lambda r: r["id"]
    )
    assert rows == [{"id": 1, "year": None}, {"id": 2, "year": 2024}]
    assert all(table.schema.field("year").type == pa.int64() for table in tables)


def test_nested_fallback_handles_schema_evolution(tmp_path, monkeypatch):
    """Regression: when the nested-type fallback fires on a fragment that
    lacks a filter-referenced column, the V2 reader must null-fill the
    missing column instead of letting pyarrow raise. Matches the
    scanner path, which null-fills via dataset-level schema pinning.
    """
    import pyarrow.dataset as pds

    from ray.data._internal.datasource_v2.formats.parquet import parquet_file_reader
    from ray.data._internal.datasource_v2.formats.parquet.parquet_file_reader import (
        ParquetFileReader,
    )
    from ray.data.expressions import col

    _write_parquet(
        str(tmp_path / "with_b.parquet"),
        pa.table({"a": [1, 2, 3], "b": [10, 20, 30]}),
    )
    _write_parquet(
        str(tmp_path / "without_b.parquet"),
        pa.table({"a": [4, 5, 6]}),
    )

    unified_schema = pa.schema([("a", pa.int64()), ("b", pa.int64())])
    predicate = col("b") > 15

    # Force the fallback path by patching the name the reader module resolves
    # at call time.
    monkeypatch.setattr(
        parquet_file_reader, "_needs_nested_type_fallback", lambda *a, **kw: True
    )

    reader = ParquetFileReader(
        columns=["a"], predicate=predicate, schema=unified_schema
    )
    dataset = pds.dataset(str(tmp_path), format="parquet", schema=unified_schema)
    scanner_kwargs = {
        "columns": ["a"],
        "filter": predicate.to_pyarrow(),
        "batch_size": None,
    }

    rows_by_fragment = {}
    for fragment in dataset.get_fragments():
        tables = list(reader._iter_fragment_tables(fragment, scanner_kwargs))
        rows_by_fragment[os.path.basename(fragment.path)] = sum(
            t.num_rows for t in tables
        )

    # with_b: rows where b > 15 → 2 rows (b=20, b=30)
    # without_b: b is null-filled → null > 15 is null → 0 rows
    assert rows_by_fragment == {"with_b.parquet": 2, "without_b.parquet": 0}


def test_datasource_uses_footer_indexer(tmp_path):
    """``ParquetDatasourceV2`` uses the footer-based indexer for row-group reads."""
    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"a": [1, 2, 3]}))

    datasource = ParquetDatasourceV2([str(file_path)])
    assert isinstance(datasource._get_file_indexer(), FooterFileIndexer)


def test_footer_indexer_skip_paths_excludes_listed_file(tmp_path):
    """``skip_paths`` must reach ``FooterFileIndexer`` or excluded files are read."""
    keep = tmp_path / "keep.parquet"
    skip = tmp_path / "skip.parquet"
    _write_parquet(str(keep), pa.table({"a": [1]}))
    _write_parquet(str(skip), pa.table({"a": [2]}))

    datasource = ParquetDatasourceV2([str(keep), str(skip)], skip_paths=[str(skip)])
    indexer = datasource._get_file_indexer()
    assert isinstance(indexer, FooterFileIndexer)

    infos = list(
        indexer.list_file_infos(
            pa.array(datasource.paths), filesystem=datasource.filesystem
        )
    )
    assert [info.path for info in infos] == [datasource.paths[0]]


def test_footer_indexer_skip_paths_ignores_missing_named_path(tmp_path):
    """A skip-only missing path must not fail listing on the footer indexer."""
    keep = tmp_path / "keep.parquet"
    missing = str(tmp_path / "gone.parquet")
    _write_parquet(str(keep), pa.table({"a": [1]}))

    datasource = ParquetDatasourceV2([str(keep), missing], skip_paths=[missing])
    indexer = datasource._get_file_indexer()
    assert isinstance(indexer, FooterFileIndexer)

    infos = list(
        indexer.list_file_infos(
            pa.array(datasource.paths), filesystem=datasource.filesystem
        )
    )
    assert [info.path for info in infos] == [datasource.paths[0]]


class _FakeFooterActor:
    """Stands in for a ``FooterReaderActor`` handle.

    Lets the wiring be asserted without spinning up Ray: ``read_footers.remote``
    returns the batch's chunks inline, in ``batch`` order like the real
    ``read_footers``, shaped like the streaming generator the driver expects (an
    iterable of refs, each resolving to a list of ``ChunkedFile``).
    """

    def __init__(self):
        self.read_footers = self

    def remote(self, batch, *, result_batch_size, partition_values):
        return [
            [
                ChunkedFile(
                    file=file,
                    row_groups=(
                        FileChunk(unit_ids=(0,), size_bytes=file.size, num_rows=1),
                    ),
                )
            ]
            for file in batch
        ]


@pytest.fixture
def fake_footer_actors(monkeypatch):
    """Replace the ``FooterReaderActor`` pool with in-process fakes."""
    import ray
    from ray.data._internal.datasource_v2.formats.parquet import footer_file_indexer

    class _FakeActorClass:
        @staticmethod
        def options(**_kwargs):
            class _Builder:
                @staticmethod
                def remote(*_args, **_kwargs):
                    return _FakeFooterActor()

            return _Builder

    monkeypatch.setattr(footer_file_indexer, "FooterReaderActor", _FakeActorClass)
    # The driver resolves refs and tears the pool down; neither needs a real Ray.
    monkeypatch.setattr(ray, "get", lambda ref: ref)
    monkeypatch.setattr(ray, "kill", lambda _actor: None)


@pytest.mark.parametrize("errors", [[], ["custom footer error"]])
@pytest.mark.parametrize("attempts", [1, 3])
def test_footer_indexer_snapshots_and_forwards_io_retry_config(
    tmp_path, monkeypatch, errors, attempts
):
    import ray
    from ray.data._internal.datasource_v2.formats.parquet import footer_file_indexer

    path = tmp_path / "ids.parquet"
    _write_parquet(str(path), pa.table({"id": [1]}))
    actor_class = Mock()
    actor_class.options.return_value.remote.return_value = _FakeFooterActor()
    monkeypatch.setattr(footer_file_indexer, "FooterReaderActor", actor_class)
    monkeypatch.setattr(ray, "get", lambda ref: ref)
    monkeypatch.setattr(ray, "kill", lambda actor: None)
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_NUM_ACTORS", "1")
    ctx = DataContext(io_retry_max_attempts=attempts)
    ctx.retried_io_errors = list(errors)

    with DataContext.current(ctx):
        datasource = ParquetDatasourceV2([str(path)])
        indexer = datasource._get_file_indexer()
        ctx.io_retry_max_attempts = 9
        ctx.retried_io_errors.append("later error")
        manifests = list(
            indexer.list_files(
                pa.array(datasource.paths), filesystem=datasource.filesystem
            )
        )

    assert manifests
    actor_class.options.assert_called_once_with(scheduling_strategy="SPREAD")
    kwargs = actor_class.options.return_value.remote.call_args.kwargs
    assert kwargs["io_retry_max_attempts"] == attempts
    assert kwargs["retried_io_errors"] == errors
    assert kwargs["retried_io_errors"] is not ctx.retried_io_errors


def test_footer_indexer_preserves_listing_order_across_batches(
    tmp_path, monkeypatch, fake_footer_actors
):
    """Order must hold across footer batches, not only within one.

    ``read_footers`` orders a single batch; the driver's FIFO drain of dispatched
    batches is what makes the overall manifest order the listing order.
    """
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_NUM_ACTORS", "3")
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_BATCH_SIZE", "2")
    paths = []
    for i in range(6):
        path = tmp_path / f"f{i}.parquet"
        _write_parquet(str(path), pa.table({"a": [i]}))
        paths.append(str(path))

    datasource = ParquetDatasourceV2(paths)
    indexer = datasource._get_file_indexer()

    manifests = list(
        indexer.list_files(
            pa.array(datasource.paths),
            filesystem=datasource.filesystem,
            preserve_order=True,
        )
    )

    listed = [str(p) for m in manifests for p in m.paths]
    assert listed == datasource.paths


def _write_multi_row_group_parquet(path, num_rows: int, row_group_size: int):
    table = pa.table({"id": list(range(num_rows))})
    pq.write_table(table, path, row_group_size=row_group_size)
    return table


def _row_group_manifest(path, row_group_ids, num_rows):
    """A one-row footer-path manifest selecting explicit row groups of a file."""
    return FileManifest.construct_manifest(
        paths=[path],
        sizes=[0],
        chunk_metadatas=[
            FileChunk(
                unit_ids=tuple(row_group_ids),
                num_rows=num_rows,
                # Nominal projected uncompressed size (8-byte int64 ids); only
                # used for footer-free batch sizing, not row selection.
                size_bytes=num_rows * 8,
            ).to_metadata()
        ],
    )


def test_parquet_file_reader_reads_selected_row_groups(tmp_path):
    """The reader reads exactly the row groups named by the footer metadata."""
    file_path = str(tmp_path / "data.parquet")
    # 200 rows, 10 row groups of 20 rows each.
    _write_multi_row_group_parquet(file_path, num_rows=200, row_group_size=20)

    # Select row groups 0, 2, 5 -> rows [0,20) + [40,60) + [100,120).
    manifest = _row_group_manifest(file_path, row_group_ids=[0, 2, 5], num_rows=60)
    tables = list(ParquetFileReader().read(manifest))
    rows = sorted(pa.concat_tables(tables).column("id").to_pylist())
    expected = list(range(0, 20)) + list(range(40, 60)) + list(range(100, 120))
    assert rows == sorted(expected)


def test_parquet_file_reader_row_group_row_hashes_are_unique(tmp_path):
    """Row hashes stay unique across per-row-group sub-fragments of one file.

    With ``RowHashColumn`` the footer path fans one sub-fragment per row
    group, each seeded with its cumulative file row offset, so hashes can't
    collide across row groups that share ``fragment.path``.
    """
    file_path = str(tmp_path / "data.parquet")
    expected_rows = 200
    _write_multi_row_group_parquet(file_path, num_rows=expected_rows, row_group_size=20)

    manifest = _row_group_manifest(
        file_path, row_group_ids=range(10), num_rows=expected_rows
    )
    reader = ParquetFileReader(synthesized_columns=(RowHashColumn(),))
    hashes = pa.concat_tables(reader.read(manifest)).column("row_hash").to_pylist()
    assert len(hashes) == expected_rows
    assert len(set(hashes)) == expected_rows


def test_parquet_file_reader_reads_after_pickling(tmp_path):
    """A reader pickled before its first read still sizes its batches.

    Regression: an unset sampled batch size was an ``object()`` sentinel that
    unpickled as a different object, so the reader passed it to pyarrow as the
    batch size.
    """
    import ray.cloudpickle as cloudpickle

    file_path = str(tmp_path / "data.parquet")
    _write_multi_row_group_parquet(file_path, num_rows=40, row_group_size=20)
    manifest = _row_group_manifest(file_path, row_group_ids=[0, 1], num_rows=40)
    reader = ParquetFileReader()

    reader = cloudpickle.loads(cloudpickle.dumps(reader))

    tables = list(reader.read(manifest))
    assert sorted(pa.concat_tables(tables).column("id").to_pylist()) == list(range(40))


def test_parquet_v2_page_checksum_verification_catches_corruption(tmp_path):
    """``page_checksum_verification=True`` must not be overwritten by default scan options."""
    import pyarrow.dataset as pds

    file_path = tmp_path / "damaged.parquet"
    table = pa.table({"x": list(range(1000, 2000))})
    pq.write_table(
        table,
        str(file_path),
        compression="none",
        use_dictionary=False,
        write_page_checksum=True,
    )
    data = bytearray(file_path.read_bytes())
    idx = data.index((1500).to_bytes(8, "little"))
    data[idx] ^= 1
    file_path.write_bytes(bytes(data))

    for ds_kwargs in [
        {"parquet_format_kwargs": {"page_checksum_verification": True}},
        {"arrow_parquet_args": {"page_checksum_verification": True}},
        {
            "arrow_parquet_args": {
                "fragment_scan_options": pds.ParquetFragmentScanOptions(
                    page_checksum_verification=True
                )
            }
        },
    ]:
        datasource = ParquetDatasourceV2([str(file_path)], **ds_kwargs)
        manifest = _manifest_of([str(file_path)])
        schema = datasource.infer_schema(manifest)
        reader = datasource.create_scanner(schema).create_reader()
        with pytest.raises(OSError, match="checksum"):
            list(reader.read(manifest))


def test_parquet_v2_coerce_int96_timestamp_unit_infers_and_reads(tmp_path):
    """``coerce_int96_timestamp_unit`` applies during schema inference and reading."""
    import datetime

    file_path = tmp_path / "int96.parquet"
    expected_dt = datetime.datetime(9999, 12, 31)
    table = pa.table({"valid_to": pa.array([expected_dt], pa.timestamp("us"))})
    pq.write_table(table, str(file_path), use_deprecated_int96_timestamps=True)

    datasource = ParquetDatasourceV2(
        [str(file_path)],
        arrow_parquet_args={"coerce_int96_timestamp_unit": "us"},
    )
    manifest = _manifest_of([str(file_path)])
    schema = datasource.infer_schema(manifest)
    assert schema.field("valid_to").type == pa.timestamp("us")

    reader = datasource.create_scanner(schema).create_reader()
    result = pa.concat_tables(reader.read(manifest))
    assert result.column("valid_to").to_pylist() == [expected_dt]


def test_parquet_v2_rejects_unknown_arrow_parquet_args(tmp_path):
    """Unknown top-level PyArrow options fail with TypeError instead of being dropped."""
    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"x": [1]}))

    with pytest.raises(TypeError, match="colums"):
        ParquetDatasourceV2(
            [str(file_path)],
            arrow_parquet_args={"colums": ["x"]},
        )
    with pytest.raises(TypeError, match="colums"):
        ParquetDatasourceV2(
            [str(file_path)],
            parquet_format_kwargs={"colums": ["x"]},
        )


def test_parquet_v2_option_conflicts_and_validation(tmp_path):
    """Conflicting or invalid PyArrow options fail eagerly on construction."""
    import pyarrow.dataset as pds

    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"x": [1]}))

    with pytest.raises(ValueError, match="both `dataset_kwargs` and top-level"):
        ParquetDatasourceV2(
            [str(file_path)],
            arrow_parquet_args={"coerce_int96_timestamp_unit": "us"},
            parquet_format_kwargs={"coerce_int96_timestamp_unit": "ms"},
        )

    with pytest.raises(ValueError, match="both `fragment_scan_options`"):
        ParquetDatasourceV2(
            [str(file_path)],
            arrow_parquet_args={
                "fragment_scan_options": pds.ParquetFragmentScanOptions(),
                "page_checksum_verification": True,
            },
        )

    with pytest.raises(ValueError, match="both `fragment_scan_options`"):
        ParquetDatasourceV2(
            [str(file_path)],
            arrow_parquet_args={
                "fragment_scan_options": pds.ParquetFragmentScanOptions()
            },
            parquet_format_kwargs={"pre_buffer": False},
        )

    with pytest.raises(TypeError, match="ParquetFragmentScanOptions"):
        ParquetDatasourceV2(
            [str(file_path)],
            arrow_parquet_args={"fragment_scan_options": "invalid"},
        )

    with pytest.raises(TypeError, match="binary_type"):
        ParquetDatasourceV2(
            [str(file_path)],
            arrow_parquet_args={"binary_type": "invalid"},
        )

    with pytest.raises(ValueError, match="Invalid time unit"):
        ParquetDatasourceV2(
            [str(file_path)],
            arrow_parquet_args={"coerce_int96_timestamp_unit": "bad"},
        )


def test_parquet_v2_fragment_scan_options_preserve_user_overrides(tmp_path):
    """User-specified scan kwargs override Ray's buffered-stream defaults."""
    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"x": [1, 2]}))

    datasource = ParquetDatasourceV2(
        [str(file_path)],
        arrow_parquet_args={
            "use_buffered_stream": False,
            "buffer_size": 4096,
            "pre_buffer": False,
            "page_checksum_verification": True,
        },
    )
    schema = datasource.infer_schema(_manifest_of([str(file_path)]))
    reader = datasource.create_scanner(schema).create_reader()
    fso = reader._arrow_scanner_kwargs()["fragment_scan_options"]
    assert fso.use_buffered_stream is False
    assert fso.buffer_size == 4096
    assert fso.pre_buffer is False
    assert fso.page_checksum_verification is True


def test_parquet_v2_ignores_tuning_options_with_warning_and_stays_picklable(
    tmp_path, caplog
):
    """Tuning-only scanner options warn, are ignored, and don't break pickling."""
    import logging
    import ray.cloudpickle as cloudpickle

    file_path = tmp_path / "data.parquet"
    _write_parquet(str(file_path), pa.table({"x": [1, 2]}))

    with caplog.at_level(
        logging.WARNING,
        logger="ray.data._internal.datasource_v2.formats.parquet.parquet_utils",
    ):
        datasource = ParquetDatasourceV2(
            [str(file_path)],
            arrow_parquet_args={
                "batch_size": 10,
                "batch_readahead": 2,
                "fragment_readahead": 2,
                "use_threads": False,
                "cache_metadata": False,
                "memory_pool": pa.default_memory_pool(),
                "coerce_int96_timestamp_unit": "us",
            },
        )
    assert "ignores the PyArrow scan options" in caplog.text
    manifest = _manifest_of([str(file_path)])
    schema = datasource.infer_schema(manifest)
    scanner = cloudpickle.loads(cloudpickle.dumps(datasource.create_scanner(schema)))
    assert scanner.parquet_format_kwargs == {"coerce_int96_timestamp_unit": "us"}


def test_parquet_v2_type_options_apply_to_schema_inference_and_full_metadata(
    tmp_path,
):
    """``dictionary_columns``, ``binary_type``, ``list_type``, and INT96 apply to schema."""
    import datetime

    file_path = tmp_path / "types.parquet"
    expected_dt = datetime.datetime(9999, 12, 31)
    table = pa.table(
        {
            "ts": pa.array([expected_dt], pa.timestamp("us")),
            "s": pa.array(["a"], pa.string()),
            "b": pa.array([b"xy"], pa.binary()),
            "lst": pa.array([[1, 2]], pa.list_(pa.int64())),
        }
    )
    pq.write_table(
        table,
        str(file_path),
        use_deprecated_int96_timestamps=True,
        store_schema=False,
    )

    datasource = ParquetDatasourceV2(
        [str(file_path)],
        arrow_parquet_args={
            "coerce_int96_timestamp_unit": "us",
            "binary_type": pa.large_binary(),
            "list_type": pa.LargeListType,
        },
    )
    manifest = _manifest_of([str(file_path)])
    schema = datasource.infer_schema(manifest)
    assert schema.field("ts").type == pa.timestamp("us")
    assert schema.field("b").type == pa.large_binary()
    assert pa.types.is_large_list(schema.field("lst").type)

    full_result = datasource.infer_full_schema_with_metadata(
        manifest, ray_remote_args={}
    )
    assert full_result.schema.equals(schema)

    # PyArrow applies ``binary_type`` ahead of ``dictionary_columns`` on strings,
    # so verify ``dictionary_columns`` independently as well.
    dict_ds = ParquetDatasourceV2(
        [str(file_path)],
        arrow_parquet_args={"dictionary_columns": ["s"]},
    )
    dict_schema = dict_ds.infer_schema(manifest)
    assert pa.types.is_dictionary(dict_schema.field("s").type)


def test_parquet_v2_fallback_reader_applies_checksum_and_int96_options(
    tmp_path, monkeypatch
):
    """The ARROW-5030 ``pq.ParquetFile`` fallback honors checksum and INT96 options."""
    import datetime
    from ray.data._internal.datasource_v2.formats.parquet import parquet_file_reader

    monkeypatch.setattr(
        parquet_file_reader, "_needs_nested_type_fallback", lambda *args, **kwargs: True
    )

    # 1. Corrupt page + checksum verification
    damaged = tmp_path / "damaged.parquet"
    pq.write_table(
        pa.table({"x": list(range(1000, 2000))}),
        str(damaged),
        compression="none",
        use_dictionary=False,
        write_page_checksum=True,
    )
    data = bytearray(damaged.read_bytes())
    data[data.index((1500).to_bytes(8, "little"))] ^= 1
    damaged.write_bytes(bytes(data))

    ds_damaged = ParquetDatasourceV2(
        [str(damaged)], arrow_parquet_args={"page_checksum_verification": True}
    )
    manifest_damaged = _manifest_of([str(damaged)])
    reader_damaged = ds_damaged.create_scanner(
        ds_damaged.infer_schema(manifest_damaged)
    ).create_reader()
    with pytest.raises(OSError, match="checksum"):
        list(reader_damaged.read(manifest_damaged))

    # 2. INT96 timestamp coercion
    int96 = tmp_path / "int96.parquet"
    expected_dt = datetime.datetime(9999, 12, 31)
    pq.write_table(
        pa.table({"valid_to": pa.array([expected_dt], pa.timestamp("us"))}),
        str(int96),
        use_deprecated_int96_timestamps=True,
    )
    ds_int96 = ParquetDatasourceV2(
        [str(int96)], arrow_parquet_args={"coerce_int96_timestamp_unit": "us"}
    )
    manifest_int96 = _manifest_of([str(int96)])
    reader_int96 = ds_int96.create_scanner(
        ds_int96.infer_schema(manifest_int96)
    ).create_reader()
    out = pa.concat_tables(reader_int96.read(manifest_int96))
    assert out.column("valid_to").to_pylist() == [expected_dt]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
