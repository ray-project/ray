"""Unit tests for the Delta Lake ``DataSourceV2`` (no Ray cluster)."""

import sys
from types import SimpleNamespace
from typing import List, Optional, Sequence

import pyarrow as pa
import pytest

import ray.cloudpickle as cloudpickle
from ray.data._internal.datasource_v2.formats.delta.delta_datasource_v2 import (
    DeltaDatasourceV2,
    DeltaTableInfo,
    check_delta_scan_options,
    check_delta_table_is_readable,
)
from ray.data._internal.datasource_v2.formats.delta.delta_file_indexer import (
    DeltaFileIndexer,
    DeltaTableSnapshot,
    resolve_data_file_path,
)
from ray.data._internal.datasource_v2.formats.delta.delta_scanner import (
    DeltaScanner,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_datasource_v2 import (
    DEFAULT_BIN_PACKING_BYTES,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FileChunk,
    FileManifest,
)
from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
    PartitionHints,
)
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import InputData, ReadFiles

deltalake = pytest.importorskip("deltalake")


def _write(path: str, table: pa.Table, **kwargs) -> None:
    deltalake.write_deltalake(path, table, **kwargs)


def _open(path: str, version: Optional[int] = None) -> "deltalake.DeltaTable":
    return deltalake.DeltaTable(path, version=version, without_files=True)


def _datasource(path: str, **kwargs) -> DeltaDatasourceV2:
    return DeltaDatasourceV2(_open(path, kwargs.pop("version", None)), **kwargs)


def _listed_paths(indexer, **kwargs) -> List[str]:
    return [
        info.path for info in indexer.list_file_infos(pa.array(["label"]), **kwargs)
    ]


def _log_paths(path: str, version: Optional[int] = None) -> List[str]:
    table = deltalake.DeltaTable(path, version=version)
    # Sorted by the logged path, as the listing gives them.
    return [
        resolve_data_file_path(p)
        for p in sorted(
            pa.table(table.get_add_actions(flatten=True))["path"].to_pylist()
        )
    ]


@pytest.fixture
def partitioned_table(tmp_path) -> str:
    path = str(tmp_path / "partitioned")
    _write(
        path,
        pa.table(
            {
                "id": [1, 2, 3, 4],
                "grp": ["a b", "e=f", None, "a b"],
                "value": [1.0, 2.0, 3.0, 4.0],
            }
        ),
        partition_by=["grp"],
    )
    return path


def test_datasource_lists_the_pinned_version(tmp_path):
    path = str(tmp_path / "table")
    _write(path, pa.table({"x": [1, 2]}))
    _write(path, pa.table({"x": [3]}), mode="append")

    datasource = _datasource(path, version=0)
    indexer = datasource._get_file_indexer()

    assert isinstance(indexer, DeltaFileIndexer)
    assert datasource.version == 0
    assert _listed_paths(indexer) == _log_paths(path, version=0)


def test_datasource_takes_schema_and_partitioning_from_the_log(partitioned_table):
    datasource = _datasource(partitioned_table)

    schema = datasource.infer_schema(None)
    assert schema.names == ["id", "grp", "value"]
    assert schema.field("grp").type == pa.string()

    scanner = datasource.create_scanner(schema=schema, partitioning=None)

    assert isinstance(scanner, DeltaScanner)
    assert scanner.partitioning is not None
    assert scanner.partitioning.field_names == ["grp"]


@pytest.mark.parametrize(
    "columns, include_paths, expected",
    [
        (["value", "grp"], False, ("value", "grp")),
        (["value"], True, ("value", "path")),
        (None, True, ("id", "grp", "value", "path")),
        # ``path`` comes last, as with the V1 reader.
        (["path", "value"], True, ("value", "path")),
    ],
)
def test_datasource_projects_columns_in_order(
    partitioned_table, columns, include_paths, expected
):
    datasource = _datasource(
        partitioned_table, columns=columns, include_paths=include_paths
    )
    schema = datasource.infer_schema(None)

    scanner = datasource.create_scanner(schema=schema)

    assert scanner.columns == expected
    assert tuple(scanner.read_schema().names) == expected


def test_datasource_rejects_unknown_columns(partitioned_table):
    with pytest.raises(ValueError, match=r"\['missing'\] don't exist"):
        _datasource(partitioned_table, columns=["id", "missing"])
    # ``path`` exists only with ``include_paths``.
    with pytest.raises(ValueError, match=r"\['path'\] don't exist"):
        _datasource(partitioned_table, columns=["id", "path"])


@pytest.mark.parametrize("log_has_row_counts", [True, False])
def test_indexer_and_scanner_survive_worker_serialization(
    partitioned_table, monkeypatch, log_has_row_counts
):
    """Listing and read tasks receive the indexer and the scanner pickled, and
    a read task creates its reader from the scanner. The reader opens each data
    file with its size from the log: ``deltalake``'s storage asks for the size
    of a file it wasn't told, a HEAD request per open on S3. ``count()`` takes
    the row counts from the log, and reads a file's footer only without one."""
    deltalake_fs = pytest.importorskip("deltalake.fs")
    opens, unsized_opens = [], []

    class _RecordingStorage(deltalake_fs.DeltaStorageHandler):
        def __init__(self, table_uri, options=None, known_sizes=None):
            super().__init__(table_uri, options=options, known_sizes=known_sizes)
            self.known_paths = set(known_sizes or ())

        def open_input_file(self, path):
            opens.append(path)
            if path not in self.known_paths:
                unsized_opens.append(path)
            return super().open_input_file(path)

    monkeypatch.setattr(deltalake_fs, "DeltaStorageHandler", _RecordingStorage)
    if not log_has_row_counts:
        add_actions = DeltaTableSnapshot.add_actions
        monkeypatch.setattr(
            DeltaTableSnapshot,
            "add_actions",
            lambda self: add_actions(self).drop_columns(["num_records"]),
        )
    datasource = _datasource(partitioned_table)
    scanner = datasource.create_scanner(schema=datasource.infer_schema(None))

    indexer = cloudpickle.loads(cloudpickle.dumps(datasource._get_file_indexer()))
    reader = cloudpickle.loads(cloudpickle.dumps(scanner)).create_reader()

    assert _listed_paths(indexer) == _log_paths(partitioned_table)
    manifests = list(
        indexer.as_whole_file_indexer().list_files(pa.array(["label"]), filesystem=None)
    )
    rows = [
        (row["id"], row["grp"])
        for m in manifests
        for t in reader.read(m)
        for row in t.to_pylist()
    ]
    assert sorted(rows) == [(1, "a b"), (2, "e=f"), (3, None), (4, "a b")]

    opens.clear()
    counts = [meta.num_rows for m in manifests for meta in reader.read_metadata(m)]
    assert sum(counts) == 4
    assert len(opens) == (0 if log_has_row_counts else 3)
    assert unsized_opens == []


def test_file_partitioner_bins_ignore_the_block_target(partitioned_table):
    """Bins close at ``DEFAULT_BIN_PACKING_BYTES`` whatever the block target, as for
    Parquet."""
    half = DEFAULT_BIN_PACKING_BYTES // 2
    hints = PartitionHints(min_bucket_size=1, max_bucket_size=2, num_buckets=7)
    partitioner = _datasource(partitioned_table).get_file_partitioner(hints=hints)
    partitioner.add_input(
        FileManifest.construct_manifest(
            paths=["f"] * 4,
            sizes=[4 * half] * 4,
            chunk_metadatas=[
                FileChunk(unit_ids=(i,), num_rows=1, size_bytes=half).to_metadata()
                for i in range(4)
            ],
        )
    )
    partitioner.finalize()
    bins = []
    while partitioner.has_partition():
        chunks = partitioner.next_partition().file_chunk_metadatas
        bins.append(sum(chunk["size_bytes"] for chunk in chunks))
    assert bins == [DEFAULT_BIN_PACKING_BYTES] * 2


def _stub_table(
    *,
    reader_version: int = 1,
    reader_features: Optional[List[str]] = None,
    configuration: Optional[dict] = None,
    partition_columns: Optional[List[str]] = None,
    column_names: Sequence[str] = ("x",),
    schema: Optional[pa.Schema] = None,
) -> SimpleNamespace:
    """A stand-in for ``DeltaTable`` with just what the eligibility check reads."""
    if schema is None:
        schema = pa.schema([(name, pa.int64()) for name in column_names])
    return SimpleNamespace(
        protocol=lambda: SimpleNamespace(
            min_reader_version=reader_version, reader_features=reader_features
        ),
        metadata=lambda: SimpleNamespace(
            configuration=configuration or {},
            partition_columns=partition_columns or [],
        ),
        schema=lambda: SimpleNamespace(to_arrow=lambda: schema),
    )


@pytest.mark.parametrize(
    "table, include_paths, error, match",
    [
        (
            _stub_table(reader_version=3, reader_features=["timestampNtz"]),
            False,
            None,
            "",
        ),
        (
            _stub_table(reader_version=3, reader_features=["v2Checkpoint"]),
            False,
            None,
            "",
        ),
        # Reader version 2 and ``columnMapping`` allow column mapping; with
        # the mode ``none`` the data files use the column names.
        (_stub_table(reader_version=2), False, None, ""),
        (
            _stub_table(reader_version=3, reader_features=["columnMapping"]),
            False,
            None,
            "",
        ),
        (
            _stub_table(
                reader_version=2, configuration={"delta.columnMapping.mode": "name"}
            ),
            False,
            None,
            "",
        ),
        (
            _stub_table(
                reader_version=2, configuration={"delta.columnMapping.mode": "id"}
            ),
            False,
            None,
            "",
        ),
        (
            _stub_table(
                reader_version=2, configuration={"delta.columnMapping.mode": "other"}
            ),
            False,
            NotImplementedError,
            "`delta.columnMapping.mode` is 'other'",
        ),
        (
            _stub_table(
                reader_version=3, reader_features=["timestampNtz", "deletionVectors"]
            ),
            False,
            None,
            "",
        ),
        (
            _stub_table(
                reader_version=3,
                reader_features=["typeWidening", "typeWidening-preview"],
            ),
            False,
            None,
            "",
        ),
        # Only the unsupported features are named.
        (
            _stub_table(
                reader_version=3, reader_features=["timestampNtz", "variantType"]
            ),
            False,
            NotImplementedError,
            r"reader features \['variantType'\]",
        ),
        (_stub_table(reader_version=4), False, NotImplementedError, "reader version 4"),
        (
            _stub_table(
                schema=pa.schema([("x", pa.int64()), ("b", pa.binary())]),
                partition_columns=["b"],
            ),
            False,
            NotImplementedError,
            "{'b': 'binary'}",
        ),
        (_stub_table(column_names=["path"]), True, ValueError, "own `path` column"),
        (_stub_table(column_names=["path"]), False, None, ""),
    ],
)
def test_check_delta_table_is_readable(table, include_paths, error, match):
    if error is None:
        check_delta_table_is_readable(table, include_paths=include_paths)
    else:
        with pytest.raises(error, match=match):
            check_delta_table_is_readable(table, include_paths=include_paths)


@pytest.mark.parametrize(
    "options, match",
    [
        ({}, None),
        ({"batch_size": 2, "use_threads": False}, None),
        ({"filter": object()}, r"filter\(expr=expr\)"),
        ({"batch_size": 2, "fragment_scan_options": object()}, "fragment_scan_options"),
    ],
)
def test_check_delta_scan_options(options, match):
    """Options that only tuned V1's reading are ignored; others are rejected,
    not dropped."""
    if match is None:
        check_delta_scan_options(options)
    else:
        with pytest.raises(ValueError, match=match):
            check_delta_scan_options(options)


def test_delta_datasource_v2_supports_a_real_table(partitioned_table):
    """Catches a ``deltalake`` whose ``protocol()``, ``metadata()`` or
    ``schema()`` changed, which would reject every table."""
    info = DeltaTableInfo.from_table(_open(partitioned_table))

    assert info.schema.names == ["id", "grp", "value"]
    assert info.partition_columns == ("grp",)


def _bind_generated_id_column(datasource: DeltaDatasourceV2, tmp_path) -> LogicalPlan:
    from ray.data._internal.logical.rules.bind_generated_id_column import (
        BindGeneratedIdColumn,
    )
    from ray.data.checkpoint import CheckpointConfig
    from ray.data.context import DataContext

    schema = datasource.infer_schema(None)
    read_files = ReadFiles(
        datasource_name=datasource.name,
        scanner=datasource.create_scanner(schema=schema),
        schema=schema,
        parallelism=-1,
        input_dependencies=[InputData(input_data=[])],
    )
    context = DataContext.get_current().copy()
    context.checkpoint_config = CheckpointConfig(
        checkpoint_path=str(tmp_path / "ckpt"), generated_id_column="generated_id"
    )
    return BindGeneratedIdColumn().apply(LogicalPlan(dag=read_files, context=context))


@pytest.mark.parametrize("pinned", [False, True])
def test_generated_id_column_is_bound(partitioned_table, tmp_path, monkeypatch, pinned):
    """The ID column is added to the read; without ``version=``, a warning says
    a resumed job could read a newer version."""
    from ray.data._internal.logical.rules import bind_generated_id_column

    warnings = []
    monkeypatch.setattr(
        bind_generated_id_column.logger,
        "warning",
        lambda message, *args: warnings.append(message),
    )
    datasource = DeltaDatasourceV2(
        _open(partitioned_table, version=0 if pinned else None),
        version_pinned_by_caller=pinned,
    )

    plan = _bind_generated_id_column(datasource, tmp_path)

    assert isinstance(plan.dag, ReadFiles), plan.dag
    schema = plan.dag.scanner.read_schema()
    assert schema is not None
    assert schema.names == ["id", "grp", "value", "generated_id"]
    if pinned:
        assert warnings == []
    else:
        (warning,) = warnings
        assert "version=" in warning and partitioned_table in warning


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
