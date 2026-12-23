import os
import pickle
from unittest.mock import Mock, patch

import lance
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from packaging.version import Version
from pytest_lazy_fixtures import lf as lazy_fixture

import ray
from ray._common.test_utils import wait_for_condition
from ray.data import Schema
from ray.data._internal.datasource.lance_datasink import (
    _WRITE_LANCE_FRAGMENTS_DESCRIPTION,
    LanceDatasink,
    _align_block_to_schema,
    _null_column,
    _write_fragment,
)
from ray.data._internal.datasource.lance_datasource import LanceDatasource
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import Filter, Project, Read
from ray.data._internal.logical.optimizers import LogicalOptimizer, get_execution_plan
from ray.data._internal.object_extensions.arrow import ArrowPythonObjectType
from ray.data.checkpoint import CheckpointConfig
from ray.data.checkpoint.checkpoint_filter import NumpyArrayBasedCheckpointFilter
from ray.data.datasource import SaveMode
from ray.data.datasource.path_util import _unwrap_protocol
from ray.data.datatype import DataType
from ray.data.expressions import UDFExpr, col

# Skip tests for older pylance versions (<=0.3.19) due to incompatible lance API changes with pyarrow v9.0.0
pytestmark = pytest.mark.skipif(
    Version(lance.__version__) <= Version("0.3.19"),
    reason=f"pylance {lance.__version__} <= 0.3.19; API incompatible",
)


def test_read_lance_allows_pickle_object_columns_with_env_var(
    tmp_path, shutdown_only, monkeypatch
):
    # Set the environment variable on both the driver and the worker processes.
    monkeypatch.setenv("RAY_DATA_AUTOLOAD_PICKLE_OBJECT_SCALAR", "1")
    ray.init(runtime_env={"env_vars": {"RAY_DATA_AUTOLOAD_PICKLE_OBJECT_SCALAR": "1"}})

    ext_type = ArrowPythonObjectType()
    storage = pa.array([pickle.dumps({"key": "value"})], type=ext_type.storage_type)
    table = pa.table({"col": pa.ExtensionArray.from_storage(ext_type, storage)})
    path = os.path.join(str(tmp_path), "trusted.lance")
    lance.write_dataset(table, path)

    rows = ray.data.read_lance(path).take_all()

    assert rows == [{"col": {"key": "value"}}]


@pytest.mark.parametrize(
    "fs,data_path",
    [
        (None, lazy_fixture("local_path")),
        (lazy_fixture("local_fs"), lazy_fixture("local_path")),
        (lazy_fixture("s3_fs"), lazy_fixture("s3_path")),
        (
            lazy_fixture("s3_fs_with_space"),
            lazy_fixture("s3_path_with_space"),
        ),  # Path contains space.
        (
            lazy_fixture("s3_fs_with_anonymous_crendential"),
            lazy_fixture("s3_path_with_anonymous_crendential"),
        ),
    ],
)
@pytest.mark.parametrize(
    "batch_size",
    [None, 100],
)
def test_lance_read_basic(fs, data_path, batch_size, ray_start_regular_shared):
    df1 = pa.table({"one": [2, 1, 3, 4, 6, 5], "two": ["b", "a", "c", "e", "g", "f"]})
    setup_data_path = _unwrap_protocol(data_path)
    path = os.path.join(setup_data_path, "test.lance")
    lance.write_dataset(df1, path)

    ds_lance = lance.dataset(path)
    assert ds_lance is not None
    df2 = pa.table(
        {
            "one": [1, 2, 3, 4, 5, 6],
            "three": [4, 5, 8, 9, 12, 13],
            "four": ["u", "v", "w", "x", "y", "z"],
        }
    )
    ds_lance.merge(df2, "one")

    if batch_size is None:
        ds = ray.data.read_lance(path)
    else:
        ds = ray.data.read_lance(path, scanner_options={"batch_size": batch_size})

    # Test metadata-only ops.
    assert ds.count() == 6
    assert ds.schema() == Schema(
        pa.schema(
            {
                "one": pa.int64(),
                "two": pa.string(),
                "three": pa.int64(),
                "four": pa.string(),
            }
        )
    )

    # Test read.
    values = [[s["one"], s["two"]] for s in ds.take_all()]
    assert sorted(values) == [
        [1, "a"],
        [2, "b"],
        [3, "c"],
        [4, "e"],
        [5, "f"],
        [6, "g"],
    ]

    # Test column projection.
    ds = ray.data.read_lance(path, columns=["one"])
    values = [s["one"] for s in ds.take_all()]
    assert sorted(values) == [1, 2, 3, 4, 5, 6]
    assert ds.schema().names == ["one"]


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_lance_read_with_scanner_fragments(data_path, ray_start_regular_shared):
    table = pa.table({"one": [2, 1, 3, 4, 6, 5], "two": ["b", "a", "c", "e", "g", "f"]})
    setup_data_path = _unwrap_protocol(data_path)
    path = os.path.join(setup_data_path, "test.lance")
    dataset = lance.write_dataset(table, path, max_rows_per_file=2)
    assert dataset is not None

    fragments = dataset.get_fragments()
    ds = ray.data.read_lance(path, scanner_options={"fragments": fragments[:1]})
    values = [[s["one"], s["two"]] for s in ds.take_all()]
    assert values == [
        [2, "b"],
        [1, "a"],
    ]


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_read_lance_multi_uri_null_fills_missing_columns(
    data_path, ray_start_regular_shared
):
    # Heterogeneous multi-URI read: each block must null-fill the columns
    # that exist only in the other dataset so it matches the unified schema.
    setup_data_path = _unwrap_protocol(data_path)
    p1 = os.path.join(setup_data_path, "part1.lance")
    p2 = os.path.join(setup_data_path, "part2.lance")
    lance.write_dataset(pa.table({"a": [1, 2], "b": ["x", "y"]}), p1)
    lance.write_dataset(pa.table({"a": [3, 4], "c": [True, False]}), p2)

    ds = ray.data.read_lance([p1, p2])
    assert set(ds.schema().names) == {"a", "b", "c"}
    projected = ds.select_columns(["c", "a"])
    assert isinstance(LogicalOptimizer().optimize(projected._logical_plan).dag, Project)
    assert sorted((r["a"], r["c"]) for r in projected.take_all()) == [
        (1, None),
        (2, None),
        (3, True),
        (4, False),
    ]

    collected = ds.take_all()
    assert len(collected) == 4
    for row in collected:
        assert set(row.keys()) == {"a", "b", "c"}
        if row["a"] <= 2:
            assert row["b"] in ("x", "y")
            assert row["c"] is None
        else:
            assert row["b"] is None
            assert row["c"] in (True, False)


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_read_lance_block_columns_match_unified_schema_order(
    data_path, ray_start_regular_shared
):
    # Per-dataset scanners return columns in their own order; _fill_missing_columns
    # must reorder every block to the unified ReadTask schema so positional
    # consumers (Table.cast, RecordBatchReader.from_batches) see a stable order.
    from ray.data._internal.datasource.lance_datasource import _fill_missing_columns

    schema = pa.schema([("a", pa.int64()), ("b", pa.string())])

    # Missing column is appended in schema order.
    out = _fill_missing_columns(pa.table({"a": [1]}), schema, {})
    assert out.schema.names == ["a", "b"]

    # A reversed column order is reordered to the unified schema order.
    out = _fill_missing_columns(pa.table({"b": ["x"], "a": [1]}), schema, {})
    assert out.schema.names == ["a", "b"]

    # Missing + reversed: appends in schema order, then reorders the block.
    out = _fill_missing_columns(pa.table({"b": ["x"]}), schema, {})
    assert out.schema.names == ["a", "b"]

    # Already-ordered blocks are left in place (no-op).
    out = _fill_missing_columns(pa.table({"a": [1], "b": ["x"]}), schema, {})
    assert out.schema.names == ["a", "b"]

    # Under `columns=` projection the block is returned untouched.
    out = _fill_missing_columns(pa.table({"b": ["x"]}), schema, {"columns": ["b"]})
    assert out.schema.names == ["b"]


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_lance_read_many_files(data_path, ray_start_regular_shared):
    setup_data_path = _unwrap_protocol(data_path)
    path = os.path.join(setup_data_path, "test.lance")
    num_rows = 1024
    data = pa.table({"id": pa.array(range(num_rows))})
    lance.write_dataset(data, path, max_rows_per_file=1)

    def test_lance():
        ds = ray.data.read_lance(path)
        return ds.count() == num_rows

    wait_for_condition(test_lance, timeout=10)


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_lance_write(data_path, ray_start_regular_shared):
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("str", pa.string())])

    ray.data.range(10).map(
        lambda x: {"id": x["id"], "str": f"str-{x['id']}"}
    ).write_lance(data_path, schema=schema)

    ds = lance.dataset(data_path)
    assert ds is not None
    ds.count_rows() == 10
    assert ds.schema.names == schema.names
    # The schema is platform-dependent, because numpy uses int32 on Windows.
    # So we observe the schema that is written and use that.
    schema = ds.schema

    tbl = ds.to_table()
    assert sorted(tbl["id"].to_pylist()) == list(range(10))
    assert set(tbl["str"].to_pylist()) == {f"str-{i}" for i in range(10)}

    ray.data.range(10).map(
        lambda x: {"id": x["id"] + 10, "str": f"str-{x['id'] + 10}"}
    ).write_lance(data_path, mode=SaveMode.APPEND)

    ds = lance.dataset(data_path)
    assert ds is not None
    ds.count_rows() == 20
    tbl = ds.to_table()
    assert sorted(tbl["id"].to_pylist()) == list(range(20))
    assert set(tbl["str"].to_pylist()) == {f"str-{i}" for i in range(20)}

    ray.data.range(10).map(
        lambda x: {"id": x["id"], "str": f"str-{x['id']}"}
    ).write_lance(data_path, schema=schema, mode=SaveMode.OVERWRITE)

    ds = lance.dataset(data_path)
    assert ds is not None
    ds.count_rows() == 10
    assert ds.schema == schema


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_lance_write_create_errors_if_exists(data_path, ray_start_regular_shared):
    table_path = os.path.join(data_path, "my_table")
    ds = ray.data.range(10)

    # First CREATE succeeds on an empty destination.
    ds.write_lance(table_path, mode=SaveMode.CREATE)
    assert lance.dataset(table_path).count_rows() == 10

    # A second CREATE must error instead of silently overwriting.
    with pytest.raises(ValueError, match="already exists"):
        ray.data.range(5).write_lance(table_path, mode=SaveMode.CREATE)

    # Existing data is untouched.
    assert lance.dataset(table_path).count_rows() == 10

    # CREATE is also the default mode, so it must guard too.
    with pytest.raises(ValueError, match="already exists"):
        ray.data.range(5).write_lance(table_path)
    assert lance.dataset(table_path).count_rows() == 10

    # OVERWRITE replaces the existing data.
    ray.data.range(5).write_lance(table_path, mode=SaveMode.OVERWRITE)
    assert lance.dataset(table_path).count_rows() == 5


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_lance_write_append_errors_if_missing(data_path, ray_start_regular_shared):
    table_path = os.path.join(data_path, "missing_table")
    # APPEND surfaces Lance's own "not found" error. We don't pin the message,
    # since it can change across Lance versions.
    expected_errors: tuple[type[Exception], ...] = (
        ValueError,
        OSError,
        FileNotFoundError,
    )
    with pytest.raises(expected_errors):
        ray.data.range(5).write_lance(table_path, mode=SaveMode.APPEND)
    assert not os.path.exists(table_path)


def test_align_block_to_schema_reorders_fills_and_validates():
    """Unit test for the schema-alignment helper used before Lance writes."""
    schema = pa.schema(
        [
            pa.field("a", pa.int64()),
            pa.field("b", pa.string()),
            pa.field("c", pa.float64()),
        ]
    )

    # Already aligned: returned unchanged.
    aligned = pa.table({"a": [1], "b": ["x"], "c": [1.0]})
    assert _align_block_to_schema(aligned, schema) is aligned

    # Same fields, different order: reordered to the schema's order. This guards
    # the reorder behavior we preserved from ``reorder_columns_by_schema``.
    reordered = pa.table({"c": [1.0], "a": [1], "b": ["x"]})
    out = _align_block_to_schema(reordered, schema)
    assert out.schema.names == ["a", "b", "c"]
    assert out["a"].to_pylist() == [1]

    # Missing column: filled with nulls of the target type.
    subset = pa.table({"a": [1, 2], "b": ["x", "y"]})
    out = _align_block_to_schema(subset, schema)
    assert out.schema.names == ["a", "b", "c"]
    assert out.schema.field("c").type == pa.float64()
    assert out["c"].null_count == 2

    # Column not in the target schema: clear error instead of a silent drop.
    with pytest.raises(ValueError, match="not present in the target Lance schema"):
        _align_block_to_schema(pa.table({"a": [1], "z": [9]}), schema)


def test_null_column_supports_extension_and_nested_types():
    """``_null_column`` builds all-null columns for extension types (e.g. Lance's
    ``arrow.json``), where ``pa.nulls`` may not construct directly, and for
    nested types."""

    class _MyExtensionType(pa.ExtensionType):
        def __init__(self):
            super().__init__(pa.string(), "test.myext")

        def __arrow_ext_serialize__(self):
            return b""

        @classmethod
        def __arrow_ext_deserialize__(cls, storage_type, serialized):
            return cls()

    ext = _null_column(_MyExtensionType(), 3)
    assert len(ext) == 3
    assert ext.null_count == 3

    nested = _null_column(pa.list_(pa.int64()), 2)
    assert len(nested) == 2
    assert nested.null_count == 2


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_lance_write_append_fills_missing_columns_with_null(data_path):
    """Appending a subset of the dataset's columns fills the rest with null
    instead of failing on the field-set mismatch."""
    table_path = os.path.join(data_path, "subset_append")
    schema = pa.schema(
        [
            pa.field("a", pa.int64()),
            pa.field("b", pa.int64()),
            pa.field("c", pa.int64()),
        ]
    )

    ray.data.from_items([{"a": 1, "b": 4, "c": 7}]).write_lance(
        table_path, schema=schema, mode=SaveMode.CREATE
    )

    # New rows provide only (a, b); "c" must be written as null, not raise.
    ray.data.from_items([{"a": 10, "b": 40}, {"a": 11, "b": 41}]).write_lance(
        table_path, mode=SaveMode.APPEND
    )

    tbl = lance.dataset(table_path).to_table()
    assert tbl.num_rows == 3
    assert tbl.schema.names == ["a", "b", "c"]
    rows = {row["a"]: row for row in tbl.to_pylist()}
    assert rows[1]["c"] == 7  # existing row untouched
    assert rows[10]["b"] == 40 and rows[10]["c"] is None
    assert rows[11]["b"] == 41 and rows[11]["c"] is None


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_lance_write_min_rows_per_file(data_path, ray_start_regular_shared):
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("str", pa.string())])

    ray.data.range(10).map(
        lambda x: {"id": x["id"], "str": f"str-{x['id']}"}
    ).write_lance(data_path, schema=schema, min_rows_per_file=100)

    ds = lance.dataset(data_path)
    assert ds is not None
    assert ds.count_rows() == 10
    assert ds.schema == schema

    assert len(ds.get_fragments()) == 1


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_lance_write_max_rows_per_file(data_path, ray_start_regular_shared):
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("str", pa.string())])

    ray.data.range(10).map(
        lambda x: {"id": x["id"], "str": f"str-{x['id']}"}
    ).write_lance(data_path, schema=schema, max_rows_per_file=1)

    ds = lance.dataset(data_path)
    assert ds is not None
    assert ds.count_rows() == 10
    assert ds.schema == schema

    assert len(ds.get_fragments()) == 10


@pytest.mark.parametrize("data_path", [lazy_fixture("local_path")])
def test_lance_read_with_version(data_path, ray_start_regular_shared):
    # Write an initial dataset (version 1)
    df1 = pa.table({"one": [2, 1, 3, 4, 6, 5], "two": ["b", "a", "c", "e", "g", "f"]})
    setup_data_path = _unwrap_protocol(data_path)
    path = os.path.join(setup_data_path, "test_version.lance")
    lance.write_dataset(df1, path)

    # Merge new data to create a later version (latest)
    ds_lance = lance.dataset(path)
    assert ds_lance is not None
    # Get the initial version
    initial_version = ds_lance.version

    df2 = pa.table(
        {
            "one": [1, 2, 3, 4, 5, 6],
            "three": [4, 5, 8, 9, 12, 13],
            "four": ["u", "v", "w", "x", "y", "z"],
        }
    )
    ds_lance.merge(df2, "one")

    # Default read should return the latest (merged) dataset.
    ds_latest = ray.data.read_lance(path)

    assert ds_latest.count() == 6
    # Latest dataset should contain merged columns
    assert "three" in ds_latest.schema().names

    # Read the initial version and ensure it contains the original columns
    ds_prev = ray.data.read_lance(path, version=initial_version)
    assert ds_prev.count() == 6
    assert ds_prev.schema().names == ["one", "two"]

    values_prev = [[s["one"], s["two"]] for s in ds_prev.take_all()]
    assert sorted(values_prev) == [
        [1, "a"],
        [2, "b"],
        [3, "c"],
        [4, "e"],
        [5, "f"],
        [6, "g"],
    ]

    ds_filtered = ray.data.read_lance(
        path, version=initial_version, scanner_options={"filter": "one >= 3"}
    )
    count = ds_filtered.count()
    train, test = ds_filtered.train_test_split(test_size=0.2)
    train_ids = {row["one"] for row in train.take_all()}
    test_ids = {row["one"] for row in test.take_all()}
    assert (count, train.count(), test.count()) == (4, 3, 1)
    assert train_ids.isdisjoint(test_ids)
    assert train_ids | test_ids == {3, 4, 5, 6}


@pytest.fixture
def mock_lance_write(monkeypatch):
    captured = {}

    class _FakeLanceDatasink:
        def __init__(self, path, **kwargs):
            captured["path"] = path
            captured["kwargs"] = kwargs

    def _fake_write_datasink(self, datasink, **kwargs):
        captured["datasink"] = datasink
        captured["write_kwargs"] = kwargs

    monkeypatch.setattr(ray.data.dataset, "LanceDatasink", _FakeLanceDatasink)
    monkeypatch.setattr(ray.data.Dataset, "write_datasink", _fake_write_datasink)

    return captured, _FakeLanceDatasink


def test_write_lance_passes_namespace_args(mock_lance_write, ray_start_regular_shared):
    captured, fake_lance_datasink_cls = mock_lance_write
    table_id = ["db", "table"]
    namespace_impl = "dir"
    namespace_properties = {"path": "/tmp/ns"}

    ds = ray.data.range(1)
    ds.write_lance(
        "/tmp/lance-namespace-test",
        table_id=table_id,
        namespace_impl=namespace_impl,
        namespace_properties=namespace_properties,
    )

    assert captured["path"] == "/tmp/lance-namespace-test"
    assert captured["kwargs"]["table_id"] == table_id
    assert captured["kwargs"]["namespace_impl"] == namespace_impl
    assert captured["kwargs"]["namespace_properties"] == namespace_properties
    assert isinstance(captured["datasink"], fake_lance_datasink_cls)


@pytest.mark.parametrize("mode", [SaveMode.APPEND, SaveMode.OVERWRITE])
def test_lance_namespace_write_rejects_non_create_mode(monkeypatch, mode):
    class _FakeNamespace:
        pass

    monkeypatch.setattr(
        "ray.data._internal.datasource.lance_datasink.get_or_create_namespace",
        lambda namespace_impl, namespace_properties: _FakeNamespace(),
    )

    with pytest.raises(ValueError, match="Namespace writes currently only support"):
        LanceDatasink(
            uri="/tmp/lance-namespace-test",
            mode=mode,
            table_id=["db", "table"],
            namespace_impl="dir",
            namespace_properties={"path": "/tmp/ns"},
        )


@pytest.mark.parametrize(
    "max_attempts,expected_blocks_consumed_before_write",
    [(1, 1), (2, 3)],
)
def test_write_fragment_only_materializes_stream_when_retrying(
    monkeypatch, max_attempts, expected_blocks_consumed_before_write
):
    import lance.fragment

    consumed = {"count": 0}
    blocks = [pa.table({"id": [i]}) for i in range(3)]

    def block_stream():
        for block in blocks:
            consumed["count"] += 1
            yield block

    def fake_write_fragments(reader, uri, **kwargs):
        assert consumed["count"] == expected_blocks_consumed_before_write
        return []

    monkeypatch.setattr(lance.fragment, "write_fragments", fake_write_fragments)

    _write_fragment(
        block_stream(),
        "/tmp/lance-materialization-test",
        retry_params={
            "description": _WRITE_LANCE_FRAGMENTS_DESCRIPTION,
            "match": [],
            "max_attempts": max_attempts,
            "max_backoff_s": 0,
        },
    )


def test_read_lance_rejects_pickle_object_columns(tmp_path, ray_start_regular_shared):
    marker = tmp_path / "exploit_marker"

    class Exploit:
        def __reduce__(self):
            import os

            return (os.system, (f"touch {marker}",))

    ext_type = ArrowPythonObjectType()
    storage = pa.array([pickle.dumps(Exploit())], type=ext_type.storage_type)
    table = pa.table({"col": pa.ExtensionArray.from_storage(ext_type, storage)})
    path = os.path.join(str(tmp_path), "exploit.lance")
    lance.write_dataset(table, path)

    # Lance resolves the dataset schema when the datasource is constructed, so
    # the column is refused at ``read_lance()`` time.
    with pytest.raises(Exception, match="arrow_pickled_object"):
        ray.data.read_lance(path).take_all()

    assert not marker.exists(), "pickle.load executed attacker code"


@pytest.fixture
def lance_count_dataset(tmp_path):
    path = str(tmp_path / "counts.lance")
    table = pa.table({"id": range(28)})
    return lance.write_dataset(table, path, max_rows_per_file=7, max_rows_per_group=7)


def _run_task_and_capture_scanner_columns(task):
    with patch.object(
        lance.LanceDataset,
        "scanner",
        autospec=True,
        side_effect=lance.LanceDataset.scanner,
    ) as scanner:
        blocks = list(task())
    scanner.assert_called_once()
    return blocks, scanner.call_args.kwargs.get("columns")


def _only_arrow_batch(dataset):
    (batch,) = dataset.iter_batches(batch_format="pyarrow")
    assert isinstance(batch, pa.Table)
    return batch


@pytest.fixture
def lance_vectors(tmp_path):
    uri = str(tmp_path / "vectors.lance")
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False, metadata={b"unit": b"user"}),
            pa.field("score", pa.int32(), metadata={b"scale": b"points"}),
            pa.field("vector", pa.list_(pa.float64())),
        ],
        metadata={b"source": b"vectors"},
    )
    lance.write_dataset(
        pa.Table.from_arrays([[1, 2, 3], [0, 1, 2], [[1.0]] * 3], schema=schema),
        uri,
    )
    return uri, schema


@pytest.mark.parametrize("residual", [False, True])
def test_lance_projection_with_filter(
    lance_vectors, ray_start_regular_shared, residual
):
    uri, schema = lance_vectors
    source = ray.data.read_lance(uri)
    score = col("score")
    predicate = (
        UDFExpr(
            fn=lambda values: pc.greater(values, 0),
            args=[score],
            kwargs={},
            data_type=DataType.from_arrow(pa.bool_()),
        )
        if residual
        else score > 0
    )
    ids = source.filter(expr=predicate).select_columns(["id"])
    dag = LogicalOptimizer().optimize(ids._logical_plan).dag
    (read,) = [op for op in dag.post_order_iter() if isinstance(op, Read)]
    if residual:
        assert isinstance(dag, Project)
        expected = ["id", "score"]
    else:
        assert dag is read
        assert read.get_current_predicate() is not None
        expected = ["id"]
    expected_schema = pa.schema(
        [schema.field(c) for c in expected], metadata=schema.metadata
    )
    assert expected_schema.equals(read.infer_schema(), check_metadata=True)
    (task,) = read.datasource.get_read_tasks(1)
    assert expected_schema.equals(task.schema, check_metadata=True)
    (block,), scanner_columns = _run_task_and_capture_scanner_columns(task)
    assert scanner_columns == expected
    assert block.schema.equals(expected_schema, check_metadata=True)
    output = _only_arrow_batch(ids)
    assert output.schema.equals(
        pa.schema([schema.field("id")], metadata=schema.metadata), check_metadata=True
    )
    assert ids.take_all() == [{"id": 2}, {"id": 3}]
    assert source.schema().names == ["id", "score", "vector"]


@pytest.mark.parametrize(
    "select,first_id",
    [
        pytest.param(
            lambda ds: ds.filter(expr=col("score") >= 1).select_columns(["id"]),
            2,
            id="filtered",
        ),
        pytest.param(
            lambda ds: ds.select_columns(["id"], concurrency=2), 1, id="scheduled"
        ),
    ],
)
def test_lance_limit_preserves_projection_schema(
    lance_vectors, ray_start_regular_shared, select, first_id
):
    uri, schema = lance_vectors
    ids = select(ray.data.read_lance(uri))
    limited = ids.limit(1)
    plan = LogicalOptimizer().optimize(limited._logical_plan)
    assert isinstance(plan, LogicalPlan)
    expected = pa.schema([schema.field("id")], metadata=schema.metadata)
    assert expected.equals(plan.dag.infer_schema(), check_metadata=True)
    first = _only_arrow_batch(limited)
    # Executing the parent can change where Limit sits relative to Project.
    ids.take_all()
    repeated = _only_arrow_batch(ids.limit(1))
    assert first.equals(repeated, check_metadata=True)
    assert first.to_pylist() == [{"id": first_id}]
    assert first.schema.equals(expected, check_metadata=True)


def test_lance_scheduled_projection_reuses_read(
    lance_vectors, ray_start_regular_shared
):
    uri, _ = lance_vectors
    source = ray.data.read_lance(uri).select_columns(["id", "score"])
    source.take_all()
    # A reordered projection still needs to reach the scanner.
    names = ["score", "id"]
    ds = source.select_columns(names, concurrency=2)
    plan = LogicalOptimizer().optimize(ds._logical_plan)
    assert isinstance(plan.dag, Project)
    plan.dag.infer_schema()
    with patch.object(
        lance.LanceDataset,
        "get_fragments",
        autospec=True,
        side_effect=lance.LanceDataset.get_fragments,
    ) as get_fragments:
        dag = LogicalOptimizer().optimize(plan).dag
        assert isinstance(dag, Project)
        dag.infer_schema()
    get_fragments.assert_not_called()
    (read,) = dag.input_dependencies
    assert isinstance(read, Read)
    (task,) = read.datasource.get_read_tasks(1)
    _, scanner_columns = _run_task_and_capture_scanner_columns(task)
    assert scanner_columns == names


@pytest.mark.parametrize(
    "schedule",
    [{}, {"concurrency": 2}, {"num_cpus": 0.5}, {"concurrency": 2, "num_cpus": 0.5}],
)
def test_lance_selection_scheduling_and_schema(
    tmp_path, ray_start_regular_shared, schedule
):
    uri = str(tmp_path / "scheduled.lance")
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False, metadata={b"unit": b"user"}),
            pa.field("other", pa.int16(), metadata={b"tag": b"optional"}),
            pa.field("payload", pa.string()),
        ],
        metadata={b"source": b"scheduled"},
    )
    lance.write_dataset(
        pa.Table.from_arrays([[1, 2], [None, 3], ["a", "b"]], schema=schema), uri
    )
    names = ["other", "id"]
    expected = pa.schema([schema.field(c) for c in names], metadata=schema.metadata)
    ds = ray.data.read_lance(uri).select_columns(names, **schedule)
    plan = LogicalOptimizer().optimize(ds._logical_plan)
    assert isinstance(plan, LogicalPlan)
    assert isinstance(plan.dag, Project if schedule else Read)
    assert expected.equals(plan.dag.infer_schema(), check_metadata=True)
    (read,) = [op for op in plan.dag.post_order_iter() if isinstance(op, Read)]
    (task,) = read.datasource.get_read_tasks(1)
    (block,), scanner_columns = _run_task_and_capture_scanner_columns(task)
    assert scanner_columns == names
    assert block.schema.equals(expected, check_metadata=True)
    physical, _ = get_execution_plan(plan)
    if schedule:
        assert isinstance(physical.dag, MapOperator)
        assert physical.dag.get_max_concurrency_limit() == schedule.get("concurrency")
        if "num_cpus" in schedule:
            assert physical.dag._ray_remote_args["num_cpus"] == schedule["num_cpus"]
    manual = _only_arrow_batch(ray.data.read_lance(uri, columns=names))
    actual = _only_arrow_batch(ds)
    assert actual.equals(manual, check_metadata=True)
    assert actual.schema.equals(expected, check_metadata=True)

    if schedule == {"concurrency": 2}:
        chained = ds.select_columns(["id"], concurrency=1)
        chained_schema = pa.schema([schema.field("id")], metadata=schema.metadata)
        output = _only_arrow_batch(chained)
        assert output.schema.equals(chained_schema, check_metadata=True)


@pytest.mark.parametrize(
    "ray_start_regular_shared",
    [{"num_cpus": 4, "resources": {"select_only": 1}}],
    indirect=True,
)
@pytest.mark.parametrize(
    "has_checkpoint,explicit", [(False, True), (True, True), (True, False)]
)
def test_lance_restore_after_projected_read(
    tmp_path, ray_start_regular_shared, has_checkpoint, explicit, monkeypatch
):
    original_columns = ["id", "shard"] if explicit else ["id", "shard", "payload"]

    class ShardFilter(NumpyArrayBasedCheckpointFilter):
        def filter_rows_for_block(self, block):
            # The checkpoint covers the old partition. User-explicit columns
            # must still bound the input, even during restore.
            assert block.column_names == original_columns
            if pc.all(pc.equal(block["shard"], "new")).as_py():
                return block
            return super().filter_rows_for_block(block)

    uri = str(tmp_path / "input.lance")
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False, metadata={b"unit": b"user"}),
            ("shard", pa.string()),
            ("payload", pa.string()),
        ],
        metadata={b"source": b"checkpoint"},
    )
    lance.write_dataset(
        pa.Table.from_arrays([[10, 20], ["old", "new"], ["a", "b"]], schema=schema), uri
    )
    ds = ray.data.read_lance(
        uri, columns=original_columns if explicit else None, override_num_blocks=1
    ).select_columns(["id"], concurrency=2, resources={"select_only": 1})
    physical, _ = get_execution_plan(LogicalPlan(ds._logical_plan.dag, ds.context))
    assert isinstance(physical.dag, MapOperator)
    assert physical.dag.get_max_concurrency_limit() == 2
    assert physical.dag._ray_remote_args["resources"] == {"select_only": 1}
    expected = pa.schema([schema.field("id")], metadata=schema.metadata)
    first = _only_arrow_batch(ds)
    assert first.schema.equals(expected, check_metadata=True)
    checkpoint = tmp_path / "checkpoint"
    checkpoint.mkdir()
    if has_checkpoint:
        pq.write_table(pa.table({"id": [10]}), checkpoint / "saved.parquet")
    config = CheckpointConfig(
        id_column="id",
        checkpoint_path=str(checkpoint),
        checkpoint_filter_cls=ShardFilter,
    )
    config.checkpoint_actor_pool_min_size = config.checkpoint_actor_pool_max_size = 1
    config.checkpoint_actor_memory_bytes = 32 * 1024**2
    monkeypatch.setattr(ds.context, "checkpoint_config", config)

    # Inspect the actual scanner options of the read task selected for this
    # execution. Driver patches are not inherited by remote workers.
    get_tasks = LanceDatasource.get_read_tasks
    seen = []

    def observe_tasks(source, *args, **kwargs):
        tasks = get_tasks(source, *args, **kwargs)
        if kwargs.get("data_context") is not None:
            _, columns = _run_task_and_capture_scanner_columns(tasks[0])
            seen.append(columns)
        return tasks

    monkeypatch.setattr(LanceDatasource, "get_read_tasks", observe_tasks)
    out = str(tmp_path / "out")
    ds.write_parquet(out)
    expected_columns = (
        (original_columns if explicit else None) if has_checkpoint else ["id"]
    )
    assert seen == [expected_columns]
    result = pq.read_table(out)
    assert result.schema.equals(expected, check_metadata=True)
    assert result["id"].to_pylist() == ([20] if has_checkpoint else [10, 20])
    # The reusable plan still selects only id.
    assert ds.take_all() == [{"id": 10}, {"id": 20}]


@pytest.mark.parametrize("ray_start_regular_shared", [{"num_cpus": 4}], indirect=True)
def test_default_checkpoint_filters_before_lance_selection(
    tmp_path, ray_start_regular_shared
):
    uri = str(tmp_path / "input.lance")
    lance.write_dataset(
        pa.table({"id": [10, 20], "shard": ["old", "new"], "payload": ["a", "b"]}), uri
    )
    checkpoint = tmp_path / "checkpoint"
    checkpoint.mkdir()
    pq.write_table(pa.table({"id": [10]}), checkpoint / "saved.parquet")
    ds = ray.data.read_lance(uri, override_num_blocks=1).select_columns(["shard"])
    read = LogicalOptimizer().optimize(ds._logical_plan).dag
    assert isinstance(read, Read)
    assert isinstance(read.datasource, LanceDatasource)
    restored = read.datasource._for_checkpoint_filter("id", custom_filter=False)
    (task,) = restored.get_read_tasks(1)
    _, columns = _run_task_and_capture_scanner_columns(task)
    assert columns == ["shard", "id"]
    config = CheckpointConfig(id_column="id", checkpoint_path=str(checkpoint))
    config.checkpoint_actor_pool_min_size = config.checkpoint_actor_pool_max_size = 1
    config.checkpoint_actor_memory_bytes = 32 * 1024**2
    ds.context.checkpoint_config = config
    (split,) = ds.streaming_split(1)
    assert list(split.iter_rows()) == [{"shard": "new"}]


def test_lance_projection_reorders_and_preserves_nulls(
    tmp_path, ray_start_regular_shared
):
    uri = str(tmp_path / "evolved.lance")
    original = lance.write_dataset(pa.table({"id": [1, 2], "payload": ["a", "b"]}), uri)
    original.add_columns(pa.field("new_field", pa.int32()))
    lance.write_dataset(
        pa.table(
            {"id": [3], "payload": ["c"], "new_field": pa.array([42], pa.int32())}
        ),
        uri,
        mode="append",
    )
    options = {"batch_size": 8}
    source = ray.data.read_lance(
        uri, columns=["payload", "id", "new_field"], scanner_options=options
    )
    assert options == {"batch_size": 8}
    assert source.schema().names == ["payload", "id", "new_field"]
    ds = source.select_columns(["new_field", "id"])
    dag = LogicalOptimizer().optimize(ds._logical_plan).dag
    assert isinstance(dag, Read)
    assert dag.infer_schema() == pa.schema(
        [("new_field", pa.int32()), ("id", pa.int64())]
    )
    rows = ds.take_all()
    assert list(rows[0]) == ["new_field", "id"]
    assert sorted((r["id"], r["new_field"]) for r in rows) == [
        (1, None),
        (2, None),
        (3, 42),
    ]
    # A later pushed filter must not re-introduce a field hidden by this Project.
    hidden = ds.filter(expr=col("payload") == "a")
    assert isinstance(LogicalOptimizer().optimize(hidden._logical_plan).dag, Filter)
    reordered = dag.apply_projection({"id": "id", "new_field": "new_field"})
    assert reordered.infer_schema() == pa.schema(
        [("id", pa.int64()), ("new_field", pa.int32())]
    )
    assert dag.infer_schema() == pa.schema(
        [("new_field", pa.int32()), ("id", pa.int64())]
    )


@pytest.mark.parametrize(
    "options",
    [
        {"nearest": {"column": "vector", "q": [1.0], "k": 1}},
        {"with_row_id": True},
        {"columns": {"id": "id + 1"}},
    ],
)
def test_lance_special_scan_keeps_project(
    lance_count_dataset, ray_start_regular_shared, options
):
    ds = ray.data.read_lance(
        lance_count_dataset.uri, scanner_options=options
    ).select_columns(["id"])
    assert isinstance(LogicalOptimizer().optimize(ds._logical_plan).dag, Project)


def test_lance_declines_computed_and_empty_projection(
    lance_count_dataset, ray_start_regular_shared
):
    ds = ray.data.read_lance(lance_count_dataset.uri)
    computed = ds.with_column("copy", col("id") + 1).select_columns(["copy"])
    plan = LogicalOptimizer().optimize(computed._logical_plan)
    assert isinstance(plan.dag, Project)
    (read,) = plan.dag.input_dependencies
    assert isinstance(read, Read)
    assert read.get_projection_map() is None
    assert computed.take(1) == [{"copy": 1}]
    empty = Project(exprs=[], input_dependencies=[ds._logical_plan.dag])
    assert isinstance(
        LogicalOptimizer().optimize(LogicalPlan(empty, ds.context)).dag, Project
    )


def test_lance_blob_descriptor_keeps_project(tmp_path, ray_start_regular_shared):
    uri = str(tmp_path / "blobs.lance")
    blob = pa.field(
        "blob", pa.large_binary(), metadata={b"lance-encoding:blob": b"true"}
    )
    schema = pa.schema([("id", pa.int64()), blob])
    dataset = lance.write_dataset(
        pa.Table.from_arrays([[1], [b"abc"]], schema=schema), uri
    )
    ds = ray.data.read_lance(uri).select_columns(["blob"])
    assert isinstance(LogicalOptimizer().optimize(ds._logical_plan).dag, Project)
    assert ds.take_all() == dataset.to_table(columns=["blob"]).to_pylist()


@pytest.mark.parametrize("filter_kind", ["argument", "arrow", "pushdown", "combined"])
def test_lance_filtered_planning_does_not_scan(
    lance_count_dataset, monkeypatch, filter_kind
):
    if filter_kind == "arrow":
        source = LanceDatasource(
            lance_count_dataset.uri,
            scanner_options={"filter": pc.field("id") >= 21},
        )
    else:
        source = LanceDatasource(
            lance_count_dataset.uri,
            filter=None if filter_kind == "pushdown" else "id >= 21",
        )
    if filter_kind in {"pushdown", "combined"}:
        source = source.apply_predicate(col("id") < 27)

    scanner = Mock(side_effect=AssertionError("Planning must not scan data"))
    fragment_count = Mock(side_effect=AssertionError("Filtered count must be unknown"))
    monkeypatch.setattr(lance.LanceDataset, "scanner", scanner)
    monkeypatch.setattr(
        type(lance_count_dataset.get_fragments()[0]), "count_rows", fragment_count
    )
    tasks = source.get_read_tasks(3)
    assert tasks
    assert all(task.metadata.num_rows is None for task in tasks)
    scanner.assert_not_called()
    fragment_count.assert_not_called()


@pytest.mark.parametrize(
    "options",
    [
        {"limit": 3},
        {"limit": 0},
        {"nearest": {"column": "vector", "q": [0.0], "k": 1}},
        {"future_row_set_option": True},
        {"fast_search": True},
        {"include_deleted_rows": True},
        {"filter": {"expr_filter": "id > 0"}},
    ],
)
def test_lance_row_set_options_have_unknown_count(lance_count_dataset, options):
    source = LanceDatasource(lance_count_dataset.uri, scanner_options=dict(options))
    tasks = source.get_read_tasks(1)
    assert tasks
    assert all(task.metadata.num_rows is None for task in tasks)


def test_lance_unfiltered_count_uses_fragment_metadata(
    lance_count_dataset, monkeypatch
):
    source = LanceDatasource(
        lance_count_dataset.uri, scanner_options={"fast_search": False}
    )
    scanner = Mock(side_effect=AssertionError("Unfiltered count must not scan data"))
    monkeypatch.setattr(lance.LanceDataset, "scanner", scanner)
    tasks = source.get_read_tasks(1)
    assert [task.metadata.num_rows for task in tasks] == [28]
    scanner.assert_not_called()


@pytest.mark.parametrize("filter_kind", ["argument", "pushdown"])
def test_lance_filtered_count_and_split(
    lance_count_dataset, ray_start_regular_shared, monkeypatch, filter_kind
):
    scanner = None
    if filter_kind == "pushdown":
        scanner = Mock(side_effect=AssertionError("Planning must not scan data"))
        monkeypatch.setattr(lance.LanceDataset, "scanner", scanner)
        ds = ray.data.read_lance(lance_count_dataset.uri, override_num_blocks=4)
        ds = ds.filter(expr=col("id") >= 21)
        rows = ds.take(1)
        assert len(rows) == 1 and rows[0]["id"] >= 21
    else:
        ds = ray.data.read_lance(
            lance_count_dataset.uri, filter="id >= 21", override_num_blocks=4
        )

    count = ds.count()
    train, test = ds.train_test_split(test_size=0.2)
    train_ids = {row["id"] for row in train.take_all()}
    test_ids = {row["id"] for row in test.take_all()}
    assert (count, train.count(), test.count()) == (7, 5, 2)
    assert (len(train_ids), len(test_ids)) == (5, 2)
    assert train_ids.isdisjoint(test_ids)
    assert train_ids | test_ids == set(range(21, 28))
    if scanner is not None:
        scanner.assert_not_called()
    else:
        assert (
            ray.data.read_lance(lance_count_dataset.uri, filter="id > 100").count() == 0
        )


def test_lance_random_filter_split(tmp_path, ray_start_regular_shared):
    # Use enough rows that either split is overwhelmingly likely to be non-empty.
    path = str(tmp_path / "random.lance")
    lance.write_dataset(pa.table({"id": range(1000)}), path)
    ds = ray.data.read_lance(path, filter="random() < 0.5", override_num_blocks=1)
    train, test = ds.train_test_split(test_size=0.2)
    train_rows = train.take_all()
    test_rows = test.take_all()
    train_ids = {row["id"] for row in train_rows}
    test_ids = {row["id"] for row in test_rows}
    assert train_ids.isdisjoint(test_ids)
    assert train.count() + test.count() == len(train_ids | test_ids)
    total = len(train_ids | test_ids)
    assert len(train_ids) == int(total * 0.8)
    assert len(test_ids) == total - int(total * 0.8)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
