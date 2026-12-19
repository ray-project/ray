"""Lance V2 reader, planning and public routing tests."""

import sys
import weakref
from pathlib import Path

import lance
import numpy as np
import pyarrow as pa
import pytest

import ray
from ray import cloudpickle
from ray.data._internal.datasource.lance_datasource import LanceDatasource
from ray.data._internal.datasource_v2.formats.lance.lance_datasource_v2 import (
    LanceDatasourceV2,
    LanceScanner,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.file_partitioner import PartitionHints
from ray.data._internal.logical.operators import ListFiles, Read, ReadFiles
from ray.data._internal.logical.optimizers import LogicalOptimizer
from ray.data._internal.planner.plan_expression.expression_evaluator import eval_expr
from ray.data.block import BlockAccessor
from ray.data.checkpoint import CheckpointConfig
from ray.data.checkpoint.checkpoint_writer import BatchBasedCheckpointWriter
from ray.data.expressions import col, lit
from ray.data.read_api import _read_datasource_v2


@pytest.fixture
def vectors(tmp_path):
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False, metadata={b"unit": b"user"}),
            pa.field("score", pa.int32()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
        ],
        metadata={b"source": b"demo"},
    )
    table = pa.Table.from_arrays(
        [range(10), [0, 1] * 5, [[1.0, 2.0]] * 10], schema=schema
    )
    return lance.write_dataset(
        table,
        str(tmp_path / "vectors.lance"),
        max_rows_per_file=2,
        max_rows_per_group=2,
    )


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_snapshot_and_projection(ray_start_regular_shared, datasource_v2, vectors):
    expected = vectors.to_table(columns=["score", "id"], filter="score = 1")
    source = LanceDatasourceV2(
        vectors.uri, columns=["score", "id"], filter="score = 1", batch_size=1
    )
    ds = _read_datasource_v2(source, parallelism=2)
    ctx = ray.data.DataContext.get_current()
    ctx.use_datasource_v2 = False
    try:
        v1 = ray.data.read_lance(
            vectors.uri, columns=["score", "id"], filter="score = 1"
        )
    finally:
        ctx.use_datasource_v2 = True
    assert (
        pa.concat_tables(ray.get(v1.to_arrow_refs()))
        .sort_by("id")
        .equals(expected, check_metadata=True)
    )
    vectors.delete("id = 1")
    actual = pa.concat_tables(ray.get(ds.to_arrow_refs())).sort_by("id")
    assert actual.equals(expected, check_metadata=True)
    assert ds.schema().base_schema.equals(expected.schema, check_metadata=True)


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_empty_table(ray_start_regular_shared, datasource_v2, tmp_path):
    uri = str(tmp_path / "empty.lance")
    empty = pa.table({"id": pa.array([], type=pa.int64())})
    lance.write_dataset(empty, uri)
    ds = _read_datasource_v2(LanceDatasourceV2(uri))
    assert ds.schema().base_schema.equals(empty.schema, check_metadata=True)
    assert ds.take(1) == []


def _list(source, **kwargs):
    return source._get_file_indexer().list_files(
        pa.array(source.paths), filesystem=None, **kwargs
    )


def _reader(source):
    scanner = source.create_scanner(source.infer_schema(None))
    return cloudpickle.loads(cloudpickle.dumps(scanner)).create_reader()


def _partitions(source, hints, **kwargs):
    partitioner = source.get_file_partitioner(hints=hints)
    for manifest in _list(source, **kwargs):
        partitioner.add_input(manifest)
        while partitioner.has_partition():
            yield partitioner.next_partition()
    partitioner.finalize()
    while partitioner.has_partition():
        yield partitioner.next_partition()


def test_grouping_and_filter(vectors, monkeypatch):
    ids = [f.metadata.id for f in vectors.get_fragments()]
    source = LanceDatasourceV2(vectors.uri, columns=["id"], filter="score = 1")
    calls = []
    scan = lance.LanceDataset.scanner

    def record(ds, **kwargs):
        calls.append(
            (
                kwargs["columns"],
                kwargs["filter"],
                [f.metadata.id for f in kwargs["fragments"]],
            )
        )
        return scan(ds, **kwargs)

    def unexpected_count(*args, **kwargs):
        pytest.fail("Listing should not scan the predicate to count matches")

    monkeypatch.setattr(lance.LanceFragment, "count_rows", unexpected_count)
    monkeypatch.setattr(lance.LanceDataset, "scanner", record)
    reader = _reader(source)
    tables = []
    for group in _partitions(source, PartitionHints(0, 4096, 2)):
        tables.extend(reader.read(group))
    assert pa.concat_tables(tables)["id"].to_pylist() == [1, 3, 5, 7, 9]
    assert calls == [(["id"], "score = 1", ids[:3]), (["id"], "score = 1", ids[3:])]


def test_evolved_schema_and_deletions(vectors):
    vectors.delete("id = 1")
    vectors.add_columns(pa.field("added", pa.int32()))
    source = LanceDatasourceV2(vectors.uri, columns=["added", "id"])
    manifest = next(_list(source))
    reader = _reader(source)
    vectors.delete("id = 3")
    actual = pa.concat_tables(reader.read(manifest))
    assert actual["id"].to_pylist() == [0, 2, 3, 4, 5, 6, 7, 8, 9]
    assert actual["added"].equals(pa.chunked_array([pa.nulls(9, type=pa.int32())]))


def test_missing_fragment_fails_whole_group(vectors, monkeypatch):
    source = LanceDatasourceV2(vectors.uri)
    manifest = next(_list(source))
    get = lance.LanceDataset.get_fragment
    monkeypatch.setattr(
        lance.LanceDataset,
        "get_fragment",
        lambda ds, fid: None if fid == 2 else get(ds, fid),
    )
    with pytest.raises(ValueError, match="fragment 2"):
        next(_reader(source).read(manifest))


def test_exclude_only_completed_units(vectors):
    source = LanceDatasourceV2(vectors.uri)
    items = list(
        source._get_file_indexer().list_file_infos(
            pa.array(source.paths), filesystem=None
        )
    )
    manifests = list(_list(source, excluded_read_unit_ids={items[1].path, "unknown"}))
    assert [path for m in manifests for path in m.paths] == [
        i.path for i in items if i != items[1]
    ]


def test_completed_units_are_snapshot_scoped(vectors):
    first = LanceDatasourceV2(vectors.uri)
    (before,) = _list(first)
    completed = set(before.paths)
    assert not list(_list(first, excluded_read_unit_ids=completed))

    # A deletion leaves the numeric fragment IDs unchanged in a new version.
    vectors.delete("id = 1")
    second = LanceDatasourceV2(vectors.uri)
    (after,) = _list(second, excluded_read_unit_ids=completed)
    assert set(after.paths).isdisjoint(completed)
    assert after.extra_columns["fragment_id"].equals(
        before.extra_columns["fragment_id"]
    )
    assert after.extra_columns["fragment_count"].to_pylist() == [5] * 5
    assert pa.concat_tables(_reader(second).read(after))["id"].to_pylist() == [
        0,
        *range(2, 10),
    ]


def test_reader_reorders_batches(vectors, monkeypatch):
    source = LanceDatasourceV2(vectors.uri, columns=["score", "id"], batch_size=1)
    expected = vectors.to_table(columns=["score", "id"])
    scan = lance.LanceDataset.scanner

    def reorder(dataset, **kwargs):
        kwargs["columns"] = ["id", "score"]
        return scan(dataset, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "scanner", reorder)
    actual = pa.concat_tables(_reader(source).read(next(_list(source))))
    assert actual.equals(expected, check_metadata=True)


@pytest.mark.parametrize(
    "columns, error",
    [
        pytest.param(["id"], "score", id="missing"),
        pytest.param(["id", "score"], "schema metadata", id="metadata"),
    ],
)
def test_reader_rejects_inconsistent_schema(vectors, monkeypatch, columns, error):
    source = LanceDatasourceV2(vectors.uri, columns=["id", "score"])
    schema = vectors.to_table(columns=columns).schema.remove_metadata()

    class EmptyScan:
        def to_reader(self):
            return pa.RecordBatchReader.from_batches(schema, [])

    monkeypatch.setattr(lance.LanceDataset, "scanner", lambda *a, **kw: EmptyScan())
    with pytest.raises(ValueError, match=error):
        next(_reader(source).read(next(_list(source))))


def test_version_and_read_schema(vectors):
    version = vectors.version
    expected = vectors.to_table()
    vectors.delete("id = 1")
    source = LanceDatasourceV2(vectors.uri, version=version)
    reader = _reader(source)
    actual = pa.concat_tables(reader.read(next(_list(source))))
    assert actual.equals(expected, check_metadata=True)


@pytest.mark.parametrize(
    "columns, message",
    [
        pytest.param([], "non-empty", id="zero_columns"),
        pytest.param(["id", "id"], "unique", id="duplicate"),
        pytest.param(["missing"], "Unknown Lance column", id="unknown"),
    ],
)
def test_invalid_projection(vectors, columns, message):
    with pytest.raises(ValueError, match=message):
        LanceDatasourceV2(vectors.uri, columns=columns)


@pytest.mark.parametrize(
    "dtype",
    [pa.string(), pa.dictionary(pa.int32(), pa.string())],
    ids=["strings", "dictionary"],
)
def test_unknown_width_reuses_handle_but_scans_sequentially(
    tmp_path, dtype, monkeypatch
):
    # Dictionary index width doesn't include the memory of its values.
    values = pa.array(["a" * 4096, "b" * 4096] * 3, type=dtype)
    table = pa.table({"s": values})
    ds = lance.write_dataset(
        table,
        str(tmp_path / "strings.lance"),
        max_rows_per_file=2,
        max_rows_per_group=2,
    )
    source = LanceDatasourceV2(ds.uri)
    (group,) = _partitions(source, PartitionHints(0, 128, 1))
    assert group.extra_columns["decoded_bytes"].null_count == 3
    groups = _partitions(source, PartitionHints(1, 128, 2))
    assert [len(bucket) for bucket in groups] == [2, 1]
    scan = lance.LanceDataset.scanner
    calls = []

    def record(dataset, **kwargs):
        calls.append((dataset, [f.metadata.id for f in kwargs["fragments"]]))
        return scan(dataset, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "scanner", record)
    result = pa.concat_tables(list(_reader(source).read(group)))
    assert result["s"].to_pylist() == values.to_pylist()
    assert [ids for _, ids in calls] == [[f.metadata.id] for f in ds.get_fragments()]
    assert all(h is calls[0][0] for h, _ in calls)


def test_manifest_for_different_table_is_rejected(vectors, tmp_path):
    other = lance.write_dataset(vectors.to_table(), str(tmp_path / "other.lance"))
    manifest = next(_list(LanceDatasourceV2(other.uri)))
    reader = _reader(LanceDatasourceV2(vectors.uri))
    with pytest.raises(ValueError, match="does not belong"):
        next(reader.read(manifest))


@pytest.fixture
def transient_read(restore_data_context, vectors, monkeypatch):
    config = restore_data_context.lance_config
    config.read_fragments_max_attempts = 2
    config.read_fragments_retry_max_backoff_s = 0
    config.read_fragments_errors_to_retry = ["transient Lance error"]
    source = LanceDatasourceV2(vectors.uri, columns=["id"], batch_size=1)
    manifest = next(_list(source))
    scan = lance.LanceDataset.scanner
    versions = []

    def inject(fail_at):
        def record(ds, **kwargs):
            batches = scan(ds, **kwargs).to_reader()
            versions.append(ds.version)

            class InterruptOnce:
                schema = batches.schema

                def to_reader(self):
                    return self

                def __iter__(self):
                    for i, batch in enumerate(batches):
                        if len(versions) == 1 and i == fail_at:
                            raise OSError("transient Lance error")
                        yield batch

            return InterruptOnce()

        monkeypatch.setattr(lance.LanceDataset, "scanner", record)
        return _reader(source).read(manifest), versions

    return inject


def test_retry_first_batch(transient_read, vectors):
    batches, versions = transient_read(0)
    version = vectors.version
    vectors.delete("id = 1")
    assert pa.concat_tables(list(batches))["id"].to_pylist() == list(range(10))
    assert versions == [version, version]


def test_no_replay_after_output(transient_read, vectors):
    batches, versions = transient_read(1)
    assert next(batches)["id"].to_pylist() == [0]
    with pytest.raises(OSError, match="transient Lance error") as exc:
        next(batches)
    if sys.version_info >= (3, 11):
        ids = [f.metadata.id for f in vectors.get_fragments()]
        assert f"fragments {ids}" in exc.value.__notes__[0]
    assert versions == [vectors.version]


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_object_store_snapshot(
    ray_start_regular_shared, datasource_v2, s3_server, s3_fs, s3_path, aws_credentials
):
    uri = f"{s3_path}/table.lance"
    options = {
        "aws_endpoint": s3_server,
        "aws_allow_http": "true",
        "aws_region": "us-west-2",
        "aws_access_key_id": aws_credentials["access_key"],
        "aws_secret_access_key": aws_credentials["secret_key"],
    }
    table = pa.table({"id": [10, 11, 12], "name": ["a", "b", "c"]})
    lance.write_dataset(table, uri, storage_options=options)
    source = LanceDatasourceV2(uri, columns=["id"], storage_options=options)
    options.clear()
    ds = _read_datasource_v2(source)
    actual = pa.concat_tables(ray.get(ds.to_arrow_refs())).sort_by("id")
    assert actual.equals(table.select(["id"]), check_metadata=True)


@pytest.mark.parametrize("uri", ["t.lance", Path("t.lance")], ids=["str", "path"])
def test_relative_path_pinned_on_driver(tmp_path, monkeypatch, uri):
    # Both tables have version 1, fragment 0 and the same schema.
    for name, value in [("driver", 10), ("worker", 99)]:
        (tmp_path / name).mkdir()
        lance.write_dataset(pa.table({"id": [value]}), str(tmp_path / name / "t.lance"))
    monkeypatch.chdir(tmp_path / "driver")
    source = LanceDatasourceV2(uri)
    monkeypatch.chdir(tmp_path / "worker")
    actual = next(_reader(source).read(next(_list(source))))
    assert actual.to_pydict() == {"id": [10]}


@pytest.mark.parametrize("uri", ["~/t.lance", Path("~/t.lance")], ids=["str", "path"])
def test_home_path_pinned_on_driver(tmp_path, monkeypatch, uri):
    # Lance expands "~" itself, so a literal "~" directory under the cwd must
    # not shadow the table in the driver's home directory.
    home, cwd = tmp_path / "home", tmp_path / "cwd"
    for path, value in [(home, 10), (cwd / "~", 99)]:
        path.mkdir(parents=True)
        lance.write_dataset(pa.table({"id": [value]}), str(path / "t.lance"))
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.chdir(cwd)
    source = LanceDatasourceV2(uri)
    monkeypatch.setenv("HOME", str(tmp_path / "worker"))
    actual = next(_reader(source).read(next(_list(source))))
    assert actual.to_pydict() == {"id": [10]}


def test_file_uri_is_not_rewritten(tmp_path, monkeypatch):
    path = tmp_path / "t.lance"
    lance.write_dataset(pa.table({"id": [10]}), str(path))
    monkeypatch.chdir(tmp_path)
    source = LanceDatasourceV2(path.as_uri())
    actual = next(_reader(source).read(next(_list(source))))
    assert actual.to_pydict() == {"id": [10]}


_BLOB = pa.field("blob", pa.large_binary(), metadata={"lance-encoding:blob": "true"})
_BLOB_VALUES = [b"a", b"bb", b"ccc", b"dddd"]


def _blob_dataset(tmp_path, layout):
    uri = str(tmp_path / f"{layout}.lance")
    ids = pa.field("id", pa.int64())
    if layout == "blob":
        schema = pa.schema([ids, _BLOB])
        table = pa.table({"id": range(4), "blob": _BLOB_VALUES}, schema=schema)
        return lance.write_dataset(table, uri, max_rows_per_file=2)
    if layout == "blob_v2":
        if not hasattr(lance, "blob_array"):
            pytest.skip("Blob v2 requires a newer PyLance")
        table = pa.table(
            {
                "id": pa.array(range(4), pa.int64()),
                "blob": lance.blob_array(_BLOB_VALUES),
            }
        )
        return lance.write_dataset(
            table, uri, max_rows_per_file=2, data_storage_version="2.2"
        )
    if layout == "nested":
        struct = pa.struct([_BLOB.with_name("data"), pa.field("x", pa.int32())])
        schema = pa.schema([ids, pa.field("blob", struct)])
        rows = [{"data": v, "x": i} for i, v in enumerate(_BLOB_VALUES)]
        table = pa.table({"id": range(4), "blob": rows}, schema=schema)
        return lance.write_dataset(table, uri, max_rows_per_file=2)
    # The first fragment predates the blob column.
    assert layout == "evolved"
    lance.write_dataset(pa.table({"id": pa.array([0, 1], pa.int64())}), uri)
    lance.dataset(uri).add_columns(_BLOB)
    table = pa.table(
        {"id": [2, 3], "blob": _BLOB_VALUES[2:]}, schema=pa.schema([ids, _BLOB])
    )
    return lance.write_dataset(table, uri, mode="append")


@pytest.mark.parametrize("layout", ["blob", "blob_v2", "nested", "evolved"])
@pytest.mark.parametrize(
    "columns, filter",
    [(None, None), (["blob", "id"], "id > 0")],
    ids=["all", "projected"],
)
def test_blob_columns_read_as_descriptors(tmp_path, layout, columns, filter):
    ds = _blob_dataset(tmp_path, layout)
    names = columns or ds.schema.names
    expected = ds.scanner(columns=names, filter=filter).to_table().sort_by("id")
    source = LanceDatasourceV2(ds.uri, columns=columns, filter=filter, batch_size=1)
    schema = source.infer_schema(None)
    assert schema.equals(expected.schema, check_metadata=True)
    assert schema.field("blob").type != ds.schema.field("blob").type
    # Blob widths are unknown, so each fragment gets its own native scan
    # and the reader validates every fragment's schema against the pin.
    reader = _reader(source)
    actual = pa.concat_tables([t for m in _list(source) for t in reader.read(m)])
    assert actual.sort_by("id").equals(expected, check_metadata=True)


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize("layout", ["blob", "blob_v2"])
def test_blob_columns_match_v1(
    ray_start_regular_shared, datasource_v2, tmp_path, layout
):
    ds = _blob_dataset(tmp_path, layout)
    # Use the V1 datasource directly, since read_lance() may route to V2.
    v1 = ray.data.read_datasource(LanceDatasource(ds.uri))
    v2 = _read_datasource_v2(LanceDatasourceV2(ds.uri))
    expected = pa.concat_tables(ray.get(v1.to_arrow_refs())).sort_by("id")
    actual = pa.concat_tables(ray.get(v2.to_arrow_refs())).sort_by("id")
    assert actual.equals(expected, check_metadata=True)
    assert v2.schema().base_schema.equals(expected.schema, check_metadata=True)


def test_streaming_releases_first_batch(vectors, monkeypatch):
    source = LanceDatasourceV2(vectors.uri, columns=["id"], batch_size=1)
    manifest = next(_list(source))
    scan = lance.LanceDataset.scanner
    refs = []

    def track(ds, **kwargs):
        batches = scan(ds, **kwargs).to_reader()

        class TrackBatches:
            schema = batches.schema

            def to_reader(self):
                return self

            def __iter__(self):
                for batch in batches:
                    refs.append(weakref.ref(batch))
                    yield batch

        return TrackBatches()

    monkeypatch.setattr(lance.LanceDataset, "scanner", track)
    stream = _reader(source).read(manifest)
    next(stream)
    next(stream)
    assert refs[0]() is None


def test_grouping_across_listing_batches(tmp_path):
    # 129 fragments span two batches. Exclude a completed unit on each side
    # of the boundary and keep the last group in the original order.
    uri = str(tmp_path / "many.lance")
    lance.write_dataset(
        pa.table({"id": range(131)}), uri, max_rows_per_file=1, max_rows_per_group=1
    )
    source = LanceDatasourceV2(uri)
    paths = [p for m in _list(source) for p in m.paths]
    groups = list(
        _partitions(
            source,
            PartitionHints(0, 4096, 2),
            excluded_read_unit_ids={paths[1], paths[-1], "unknown", "another-unknown"},
        )
    )
    assert [len(g) for g in groups] == [65, 64]
    reader = _reader(source)
    actual = pa.concat_tables([t for g in groups for t in reader.read(g)])
    assert actual["id"].to_pylist() == [0] + list(range(2, 130))


def test_minimum_and_decoded_byte_budget(vectors):
    # One two-row int64 fragment takes 18 bytes including validity.
    source = LanceDatasourceV2(vectors.uri, columns=["id"])
    groups = _partitions(source, PartitionHints(30, 45, 5))
    assert [len(group) for group in groups] == [2, 2, 1]
    groups = _partitions(source, PartitionHints(0, 45, 1))
    assert [len(group) for group in groups] == [2, 2, 1]


def test_missing_fragment_ids(vectors):
    source = LanceDatasourceV2(vectors.uri)
    manifest = next(_list(source))
    broken = FileManifest(manifest.as_block().drop(["fragment_id"]))
    with pytest.raises(ValueError, match="fragment IDs"):
        next(_reader(source).read(broken))


def _optimized_read(ds):
    plan = LogicalOptimizer().optimize(ds._logical_plan)
    (read,) = [op for op in plan.dag.post_order_iter() if isinstance(op, ReadFiles)]
    assert read.datasource_name == "LanceV2"
    scanner = read.scanner
    (listing,) = read.input_dependencies
    assert isinstance(scanner, LanceScanner)
    assert isinstance(listing, ListFiles)
    return scanner, listing


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_public_projection(
    ray_start_regular_shared, datasource_v2, vectors, monkeypatch
):
    ds = ray.data.read_lance(
        vectors.uri,
        columns=["score", "vector", "id"],
        scanner_options={"batch_size": 1},
    )
    assert ds.input_files() == []
    ids = ds.filter(expr=col("score") >= 1).select_columns(["id"])
    expected = vectors.to_table(columns=["id"], filter="score >= 1")
    scanner, listing = _optimized_read(ids)
    assert scanner.read_schema().equals(expected.schema, check_metadata=True)
    assert listing.projected_columns == ["id"]
    assert _optimized_read(ds)[0].columns is None

    calls = []
    scan = lance.LanceDataset.scanner

    def record(dataset, **kwargs):
        calls.append((kwargs["columns"], kwargs["filter"], kwargs["batch_size"]))
        return scan(dataset, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "scanner", record)
    (manifest,) = listing.file_indexer.list_files(
        pa.array(listing.paths),
        filesystem=listing.filesystem,
        projected_columns=listing.projected_columns,
        predicate=listing.predicate,
    )
    # Both the returned ID and the condition consume memory, not the vector.
    assert manifest.extra_columns is not None
    assert manifest.extra_columns["decoded_bytes"].to_pylist() == [28] * 5
    actual = pa.concat_tables(scanner.create_reader().read(manifest))
    assert actual.equals(expected, check_metadata=True)
    assert calls == [(["id"], "(`score` >= 1)", 1)]
    blocks = ids.materialize()
    assert "ReadFilesLanceV2" in blocks.stats()
    assert (
        pa.concat_tables(ray.get(blocks.to_arrow_refs()))
        .sort_by("id")
        .equals(expected, check_metadata=True)
    )


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_residual_and_mixed_or(ray_start_regular_shared, datasource_v2, vectors):
    ds = ray.data.read_lance(vectors.uri)
    mixed = (col("score") == 1) | (col("id") + 1 < 4)
    query = ds.filter(expr=(col("id") >= 1) & mixed).select_columns(["id"])
    scanner, _ = _optimized_read(query)
    assert scanner.filter == "(`id` >= 1)"
    assert scanner.columns is not None
    assert set(scanner.columns) == {"id", "score"}
    assert sorted(row["id"] for row in query.take_all()) == [1, 2, 3, 5, 7, 9]
    assert query.count() == 6
    assert ds.filter(expr=mixed).count() == 7


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_computed_projection_and_native_filter(
    ray_start_regular_shared, datasource_v2, vectors
):
    ds = ray.data.read_lance(vectors.uri, filter="id = 0 OR id = 3")
    query = (
        ds.filter(expr=col("score") == 1)
        .with_column("next", col("id") + 1)
        .select_columns(["next"])
    )
    scanner, _ = _optimized_read(query)
    assert scanner.columns == ("id",)
    assert scanner.filter == "(id = 0 OR id = 3) AND (`score` = 1)"
    assert query.take_all() == [{"next": 4}]


@pytest.mark.parametrize(
    "expr",
    [
        col("score") >= 1.5,
        col("id") == float(2**53),
        col("score") == True,  # noqa: E712
        col("score") > 2**31,
        col("id") == -(2**63),
        col("id") > col("score"),
        col("vector").is_null(),
        (col("id") == 1) | (col("score") < 1),
        col("vector") == 0,
        col("missing") == 1,
    ],
    ids=[
        "float",
        "rounded",
        "bool",
        "overflow",
        "int64_min",
        "columns",
        "null",
        "or",
        "vector",
        "unknown",
    ],
)
def test_declines_unsafe_predicates(vectors, expr):
    source = LanceDatasourceV2(vectors.uri)
    scanner = source.create_scanner(source.infer_schema(None))
    same, residual = scanner.push_filters(expr)
    assert same is scanner and residual is expr


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_zero_column_counts(
    ray_start_regular_shared, datasource_v2, vectors, monkeypatch
):
    vectors.delete("id = 1")
    ds = ray.data.read_lance(vectors.uri)
    filtered = ds.filter(expr=col("score") >= 1)
    scanner, listing = _optimized_read(ds.select_columns([]))
    assert scanner.columns == ()
    (manifest,) = listing.file_indexer.list_files(
        pa.array(listing.paths), filesystem=listing.filesystem
    )
    scan = lance.LanceDataset.scanner
    calls = []

    def record(dataset, **kwargs):
        calls.append(kwargs["columns"])
        return scan(dataset, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "scanner", record)
    tables = list(scanner.create_reader().read(manifest))
    assert pa.concat_tables(tables).num_rows == 9
    assert calls == []
    filtered_scanner, _ = _optimized_read(filtered.select_columns([]))
    tables = list(filtered_scanner.create_reader().read(manifest))
    assert pa.concat_tables(tables).num_rows == 4
    assert calls == [[]]
    assert ds.count() == 9
    assert filtered.count() == 4
    assert ds.limit(3).count() == 3
    assert filtered.limit(2).count() == 2
    assert ds.filter(expr=col("id") >= 1000).count() == 0


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_v1_fallback(ray_start_regular_shared, datasource_v2, vectors):
    def legacy(uri, **options):
        return isinstance(ray.data.read_lance(uri, **options)._logical_plan.dag, Read)

    assert legacy([vectors.uri, vectors.uri])
    assert legacy(vectors.uri, scanner_options={"with_row_id": True})
    assert legacy(
        vectors.uri, scanner_options={"fragments": vectors.get_fragments()[:1]}
    )
    assert legacy(vectors.uri, scanner_options={"limit": 1})
    assert legacy(
        vectors.uri,
        scanner_options={"nearest": {"column": "vector", "q": [0.0, 1.0], "k": 1}},
    )
    assert legacy(vectors.uri, scanner_options={"columns": {"next": "id + 1"}})
    ctx = ray.data.DataContext.get_current()
    ctx.use_datasource_v2 = False
    assert legacy(vectors.uri)


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize("ray_start_regular_shared", [{"num_cpus": 4}], indirect=True)
def test_lance_checkpoint_partial_fragments(
    ray_start_regular_shared, datasource_v2, vectors, tmp_path
):
    ds = ray.data.read_lance(vectors.uri).select_columns(["score"])
    config = CheckpointConfig(
        id_column="id",
        checkpoint_path=str(tmp_path / "ckpt"),
        delete_checkpoint_on_success=False,
    )
    ds.context.checkpoint_config = config
    BatchBasedCheckpointWriter(config).write_block_checkpoint(
        BlockAccessor.for_block(pa.table({"id": [1, 2, 4]}))
    )
    (split,) = ds.streaming_split(1)
    batches = list(split.iter_batches(batch_format="pyarrow"))
    result = pa.concat_tables(batches)
    assert result.schema.equals(
        vectors.to_table(columns=["score"]).schema, check_metadata=True
    )
    assert sorted(result["score"].to_pylist()) == [0, 0, 0, 1, 1, 1, 1]
    assert _optimized_read(ds)[0].columns == ("score",)
    assert len(ds.take_all()) == 10


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_projected_snapshot_and_schema(
    ray_start_regular_shared, datasource_v2, vectors
):
    vectors.add_columns(pa.field("added", pa.int32()))
    ds = ray.data.read_lance(vectors.uri).select_columns(["added", "id"], concurrency=1)
    expected = vectors.to_table(columns=["added", "id"])
    vectors.delete("id = 1")
    assert ds.schema().base_schema.equals(expected.schema, check_metadata=True)
    result = pa.concat_tables(ray.get(ds.to_arrow_refs())).sort_by("id")
    assert result.equals(expected, check_metadata=True)
    assert result["added"].null_count == 10
    # Older fragments lack the physical column. Null tests must use the
    # pinned schema and retain the rows Lance pads with nulls.
    filtered = ds.filter(expr=col("added").is_null()).select_columns(["id"])
    assert sorted(row["id"] for row in filtered.take_all()) == list(range(10))


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_integer_boundaries(ray_start_regular_shared, datasource_v2, tmp_path):
    values = [-(2**63), -1, 0, 2**63 - 1, None]
    table = pa.table({"id": range(5), "Order": pa.array(values, type=pa.int64())})
    uri = str(tmp_path / "ints.lance")
    lance.write_dataset(table, uri)
    ds = ray.data.read_lance(uri)
    for predicate, ids in [
        (col("Order") >= 2**63 - 1, [3]),
        (col("Order") != -1, [0, 2, 3]),
        (col("Order") == -(2**63), [0]),
    ]:
        query = ds.filter(expr=predicate).select_columns(["id"])
        assert sorted(row["id"] for row in query.take_all()) == ids


@pytest.fixture
def labels(tmp_path):
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False, metadata={b"key": b"source"}),
            pa.field("Order", pa.string()),
            pa.field("large", pa.large_string()),
            pa.field("flag", pa.bool_()),
            pa.field("x", pa.float64()),
        ],
        metadata={b"test": b"labels"},
    )
    values = ["cat", "O'Reilly", None, 'a"b', "猫", "cat"]
    table = pa.Table.from_arrays(
        [
            range(6),
            values,
            values,
            [True, None, False, True, False, False],
            [2.0, 3.0, None, 1.0, 0.0, float("nan")],
        ],
        schema=schema,
    )
    return lance.write_dataset(
        table, str(tmp_path / "labels.lance"), max_rows_per_file=3, max_rows_per_group=3
    )


@pytest.mark.parametrize(
    "expr, sql, ids",
    [
        pytest.param(
            col("Order") == "O'Reilly", "`Order` = 'O''Reilly'", [1], id="quote"
        ),
        pytest.param(
            col("large").is_in(["猫", 'a"b']),
            """`large` IN ('猫', 'a"b')""",
            [3, 4],
            id="large",
        ),
        pytest.param(col("flag") == lit(True), "`flag` = TRUE", [0, 3], id="bool"),
        pytest.param(
            col("flag") != lit(True), "`flag` <> TRUE", [2, 4, 5], id="bool-ne"
        ),
        pytest.param(
            col("flag").is_in([True]), "`flag` IN (TRUE)", [0, 3], id="bool-in"
        ),
        pytest.param(
            col("id").is_in([1, np.int64(4)]),
            "`id` IN (1, 4)",
            [1, 4],
            id="python-and-numpy",
        ),
        pytest.param(
            col("id").is_in([np.int32(1), np.int64(4)]),
            "`id` IN (1, 4)",
            [1, 4],
            id="signed-widths",
        ),
        pytest.param(col("Order").is_null(), "`Order` IS NULL", [2], id="null"),
        pytest.param(
            col("x").is_not_null(), "`x` IS NOT NULL", [0, 1, 3, 4, 5], id="nan"
        ),
        pytest.param(lit(3) < col("id"), "`id` > 3", [4, 5], id="reverse"),
        pytest.param(col("id") >= np.int32(4), "`id` >= 4", [4, 5], id="numpy"),
        pytest.param(
            col("id").is_in([0, 4]), "`id` IN (0, 4)", [0, 4], id="integer-in"
        ),
    ],
)
def test_scalar_filter_scanner(labels, expr, sql, ids, monkeypatch):
    source = LanceDatasourceV2(labels.uri)
    scanner, residual = source.create_scanner(labels.schema).push_filters(expr)
    assert residual is None
    table = labels.to_table()
    expected = table.filter(eval_expr(expr, table)).select(["id"])
    assert expected["id"].to_pylist() == ids
    scan = lance.LanceDataset.scanner
    calls = []

    def record(dataset, **kwargs):
        assert kwargs["columns"] == ["id"]
        assert kwargs["filter"] == f"({sql})"
        calls.extend(f.metadata.id for f in kwargs["fragments"])
        return scan(dataset, **kwargs)

    monkeypatch.setattr(lance.LanceDataset, "scanner", record)
    reader = scanner.prune_columns(["id"]).create_reader()
    manifest = next(_list(source, projected_columns=["id"], predicate=expr))
    actual = pa.concat_tables(reader.read(manifest))
    assert actual.equals(expected, check_metadata=True)
    assert calls == [f.metadata.id for f in labels.get_fragments()]


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_scalar_filter_residual(ray_start_regular_shared, datasource_v2, labels):
    ds = ray.data.read_lance(labels.uri)
    match = col("Order") == "cat"
    threshold = col("x") > 1.0
    selected = ds.filter(expr=match).select_columns(["id"])
    scanner, _ = _optimized_read(selected)
    assert scanner.columns == ("id",)
    assert scanner.filter == "(`Order` = 'cat')"
    assert sorted(row["id"] for row in selected.take_all()) == [0, 5]

    mixed = ds.filter(expr=match & threshold).select_columns(["id"])
    scanner, _ = _optimized_read(mixed)
    assert scanner.filter == "(`Order` = 'cat')"
    assert scanner.columns is not None
    assert set(scanner.columns) == {"id", "x"}
    # Lance would also return the NaN in row 5 for x > 1.
    actual = pa.concat_tables(ray.get(mixed.to_arrow_refs()))
    assert actual.equals(
        labels.to_table(columns=["id"]).slice(0, 1), check_metadata=True
    )
    either = ds.filter(expr=match | threshold).select_columns(["id"])
    scanner, _ = _optimized_read(either)
    assert scanner.filter is None
    assert scanner.columns is not None
    assert set(scanner.columns) == {"id", "Order", "x"}
    assert sorted(row["id"] for row in either.take_all()) == [0, 1, 5]


def test_user_sql_excluded_from_generated_budget(labels):
    native = "id = 0 OR `Order` = '" + "猫" * 1500 + "'"
    source = LanceDatasourceV2(labels.uri, filter=native)
    scanner = source.create_scanner(labels.schema)
    once, residual = scanner.push_filters(col("id") >= 0)
    assert residual is None
    twice, residual = once.push_filters(col("id") < 2)
    assert residual is None
    assert twice.filter == f"(({native}) AND (`id` >= 0)) AND (`id` < 2)"
    reader = twice.prune_columns(["id"]).create_reader()
    actual = pa.concat_tables(reader.read(next(_list(source))))
    assert actual["id"].to_pylist() == [0]


def test_sql_budget_and_scanner_identity(labels):
    source = LanceDatasourceV2(labels.uri)
    initial = source.create_scanner(labels.schema)
    small, residual = initial.push_filters(col("id").is_in(list(range(64))))
    assert residual is None
    labels.delete("id = 0")
    newer = LanceDatasourceV2(labels.uri).create_scanner(labels.schema)
    assert len({initial, small, newer}) == 3
    assert small != initial
    short = col("Order") == ""
    template, _ = initial.push_filters(short)
    # Count UTF-8 bytes after SQL escaping and preserve the previous push.
    assert template.filter is not None
    padding = 4096 - len(template.filter.encode()) - len("猫''".encode())
    value = "猫'" + "x" * padding
    full, residual = initial.push_filters(col("Order") == value)
    assert residual is None
    assert full.filter is not None
    assert len(full.filter.encode()) == 4096
    extra = col("id") > 1
    same, residual = full.push_filters(extra)
    assert same is full and residual is extra
    overflow = col("Order") == value + "x"
    same, residual = initial.push_filters(overflow)
    assert same is initial and residual is overflow
    combined, residual = initial.push_filters(overflow & extra)
    assert combined.filter == "(`id` > 1)" and residual is overflow


@pytest.mark.parametrize(
    "expr",
    [
        pytest.param(col("id").is_in([np.int64(1), np.uint64(2)]), id="mixed-signs"),
        pytest.param(col("id").is_in([True, 1]), id="bool-and-int"),
        pytest.param(
            col("id").is_in([np.timedelta64(1, "ns"), 1]), id="timedelta-and-int"
        ),
        pytest.param(col("Order").is_in([]), id="empty"),
        pytest.param(col("Order").is_in(["cat", None]), id="null-in-set"),
        pytest.param(col("Order").is_in(["foo", 1]), id="mixed"),
        pytest.param(col("Order").not_in(["cat"]), id="not-in"),
        pytest.param(col("Order") == "cat\x00", id="nul"),
        pytest.param(col("Order") == "cat\n", id="control"),
        pytest.param(col("id").is_in(list(range(65))), id="oversized"),
        pytest.param(col("x") > 0.5, id="floating"),
        pytest.param(col("id") == np.timedelta64(1, "D"), id="duration-days"),
        pytest.param(col("id") == np.timedelta64(1, "ns"), id="duration-ns"),
        pytest.param(col("id") > np.uint64(2**63), id="uint-overflow"),
    ],
)
def test_unsupported_scalar_filters(labels, expr):
    initial = LanceDatasourceV2(labels.uri).create_scanner(labels.schema)
    same, residual = initial.push_filters(expr)
    assert same is initial and residual is expr


def test_count_partitioning_and_unknown_estimates(tmp_path, monkeypatch):
    table = pa.table({"id": range(16)})
    ds = lance.write_dataset(
        table, str(tmp_path / "count.lance"), max_rows_per_file=2, max_rows_per_group=2
    )
    source = LanceDatasourceV2(ds.uri)
    groups = list(_partitions(source, PartitionHints(1, 4096, 4), projected_columns=[]))
    assert [len(group) for group in groups] == [2, 2, 2, 2]
    reader = source.create_scanner(ds.schema).prune_columns([]).create_reader()
    calls = []
    scan = reader._scan

    def record(fragments):
        calls.append(len(fragments))
        yield from scan(fragments)

    monkeypatch.setattr(reader, "_scan", record)
    assert sum(t.num_rows for g in groups for t in reader.read(g)) == 16
    assert calls == [2, 2, 2, 2]
    filtered = next(_list(source, projected_columns=[], predicate=col("id") > 1))
    assert filtered.extra_columns["decoded_bytes"].to_pylist() == [18] * 8
    unknown = next(_list(source, projected_columns=["missing"]))
    assert unknown.extra_columns["decoded_bytes"].null_count == 8


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_reject_generated_ids(
    ray_start_regular_shared, datasource_v2, vectors, tmp_path
):
    from ray.data._internal.logical.interfaces import LogicalPlan
    from ray.data._internal.logical.operators import StreamingSplit
    from ray.data._internal.planner.planner import Planner
    from ray.data.checkpoint.interfaces import InvalidCheckpointingConfig

    ds = ray.data.read_lance(vectors.uri)
    ds.context.checkpoint_config = CheckpointConfig(
        generated_id_column="row_id", checkpoint_path=str(tmp_path / "ckpt")
    )
    root = StreamingSplit(1, False, input_dependencies=[ds._logical_plan.dag])
    with pytest.raises(InvalidCheckpointingConfig, match="only Parquet"):
        Planner().plan(LogicalPlan(root, ds.context))
