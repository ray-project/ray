"""Tests for the public HiveServer2 read API."""

import sys
from types import SimpleNamespace
from typing import Any, Callable, cast

import pyarrow as pa
import pytest

from ray.data.datatype import DataType
from ray.data.expressions import col, udf
from ray.data.read_api import read_hive


@pytest.fixture
def hive_source(ray_start_regular_shared, tmp_path):
    from functools import partial

    from ray.data.tests.unit.datasource_v2.test_hive_hs2 import _Connection, _Cursor

    trace = tmp_path / "statements"
    trace.write_text("")

    class Cursor(_Cursor):
        def execute(self, statement):
            trace.write_text(statement)
            if statement.startswith("SELECT 1 AS"):
                self.description = [("__ray_hive_row", "INT", *self.description[0][2:])]
                self.batches = [[(1,)], [(1,)]]
                return
            rows = [(1, "a"), (2, "b")]
            if "WHERE (`id` >= CAST('2' AS BIGINT))" in statement:
                rows = rows[1:]
            projected = statement.startswith("SELECT `name`")
            self.description = self.description[1:] if projected else self.description
            if projected:
                rows = [(name,) for _, name in rows]
            self.batches = [rows]

    factory = partial(lambda password: _Connection(Cursor()), "synthetic_password")
    return read_hive("analytics.events", connection_factory=factory), trace, factory


def test_table_projection_through_public_api(hive_source):
    from ray.data._internal.metadata_exporter import sanitize_for_struct

    ds, trace, factory = hive_source
    exported = str(sanitize_for_struct(ds._logical_plan.dag._get_args(), 1000))
    assert "synthetic_" not in exported
    rows = ds.select_columns(["name"], concurrency=2).take_all()
    assert [dict(row) for row in rows] == [{"name": "a"}, {"name": "b"}]
    assert trace.read_text() == "SELECT `name` FROM `analytics`.`events`"
    assert [(row["id"], row["name"]) for row in ds.take_all()] == [(1, "a"), (2, "b")]
    assert len(ds.select_columns([]).take_all()) == 2
    assert trace.read_text() == "SELECT 1 AS `__ray_hive_row` FROM `analytics`.`events`"
    rows = ds.filter(expr=col("id") >= 2).select_columns(["name"]).limit(1).take_all()
    assert [row["name"] for row in rows] == ["b"]
    assert trace.read_text() == (
        "SELECT `name` FROM `analytics`.`events` WHERE (`id` >= CAST('2' AS BIGINT)) LIMIT 1"
    )
    rows = (
        ds.filter(expr=(col("id") >= 2) | col("name").str.match_regex("^missing$"))
        .limit(1)
        .take_all()
    )
    assert [dict(row) for row in rows] == [{"id": 2, "name": "b"}]
    assert trace.read_text() == "SELECT * FROM `analytics`.`events`"
    source_limited = read_hive("analytics.events", limit=2, connection_factory=factory)
    for limited in (source_limited, ds.limit(2)):
        rows = limited.filter(expr=col("id") >= 2).limit(1).take_all()
        assert [row["id"] for row in rows] == [2]
        assert trace.read_text() == "SELECT * FROM `analytics`.`events` LIMIT 2"


def _name_is_a(values):
    return pa.array([value == "a" for value in values.to_pylist()], type=pa.bool_())


_name_is_a = cast(
    Callable[..., Any], udf(return_dtype=DataType.from_arrow(pa.bool_()))(_name_is_a)
)


def test_table_filter_pushes_comparison_before_udf(hive_source):
    dataset, trace, _ = hive_source
    rows = (
        dataset.filter(expr=col("id") >= 2)
        .filter(expr=_name_is_a(col("name")))
        .take_all()
    )
    assert rows == []
    assert trace.read_text() == (
        "SELECT * FROM `analytics`.`events` WHERE (`id` >= CAST('2' AS BIGINT))"
    )


@pytest.mark.parametrize(
    "limits,suffix,count",
    [
        pytest.param((True,), "", 1, id="bool_true"),
        pytest.param((False,), None, 0, id="bool_false"),
        pytest.param((2**31 - 1,), f" LIMIT {2**31 - 1}", 2, id="hive_max"),
        pytest.param((2**31,), "", 2, id="above_hive_max"),
        pytest.param((10, 2**31), " LIMIT 10", 2, id="limit_then_overflow"),
    ],
)
def test_table_limits_through_public_api(hive_source, limits, suffix, count):
    dataset, trace, _ = hive_source
    for limit in limits:
        dataset = dataset.limit(limit)
    assert len(dataset.take_all()) == count
    expected = "" if suffix is None else f"SELECT * FROM `analytics`.`events`{suffix}"
    assert trace.read_text() == expected


@pytest.mark.parametrize("max_errored_blocks", [0, 3, -1])
@pytest.mark.parametrize("block_count", [None, 1, 4])
def test_public_api_passes_task_options_without_repartition(
    monkeypatch, max_errored_blocks, block_count
):
    from ray.data import read_api

    class FakeDataset:
        context = SimpleNamespace(max_errored_blocks=max_errored_blocks)

    dataset = FakeDataset()
    calls = []
    warnings = []
    monkeypatch.setattr(read_api.logger, "warning", warnings.append)
    monkeypatch.setattr(
        read_api,
        "_read_datasource_v2",
        lambda datasource, **kwargs: calls.append((datasource, kwargs)) or dataset,
    )
    schema = pa.schema([("id", pa.int64())])
    result = read_hive(
        connection_factory=lambda: pytest.fail(
            "Explicit query schema must not connect"
        ),
        user="session-user",
        query="SELECT id FROM events",
        schema=schema,
        num_cpus=2,
        resources={"custom": 1},
        override_num_blocks=block_count,
    )
    assert result is dataset
    assert calls[0][0].infer_schema(None) == schema
    assert calls[0][0]._spec.user == "session-user"
    assert calls[0][1]["parallelism"] == 1
    assert calls[0][1]["ray_remote_args"] == {"max_retries": 0}
    assert calls[0][1]["num_cpus"] == 2
    assert calls[0][1]["resources"] == {"custom": 1}
    assert dataset.context.max_errored_blocks == max_errored_blocks
    if block_count is None:
        assert warnings == []
    else:
        assert len(warnings) == 1
        assert "override_num_blocks" in warnings[0]
        assert "ignored" in warnings[0]
        assert "preserve streaming" in warnings[0]


@pytest.mark.parametrize("block_count", [0, -1, True, 1.5])
def test_public_api_rejects_invalid_block_counts(monkeypatch, block_count):
    from ray.data import read_api

    warnings = []
    monkeypatch.setattr(read_api.logger, "warning", warnings.append)
    with pytest.raises(ValueError, match="override_num_blocks"):
        read_hive(
            connection_factory=lambda: pytest.fail("Invalid hints must not connect"),
            query="SELECT id FROM events",
            schema=pa.schema([("id", pa.int64())]),
            override_num_blocks=block_count,
        )
    assert warnings == []


def test_public_api_requires_connection_factory():
    with pytest.raises(TypeError, match="connection_factory"):
        cast(Callable[..., Any], read_hive)(
            query="SELECT id FROM events",
            schema=pa.schema([("id", pa.int64())]),
        )


@pytest.mark.parametrize("keyword", ["host", "password", "auth_mechanism"])
def test_public_api_rejects_replaced_connection_keywords(keyword):
    with pytest.raises(TypeError, match=keyword):
        cast(Callable[..., Any], read_hive)(
            connection_factory=lambda: object(),
            query="SELECT id FROM events",
            schema=pa.schema([("id", pa.int64())]),
            **{keyword: "unused"},
        )


@pytest.mark.parametrize(
    "options,error",
    [
        ({"read_mode": "auto"}, ValueError),
        ({"merge_schema": "true"}, TypeError),
        ({"merge_schema": True}, ValueError),
        ({"filesystem": object()}, ValueError),
        (
            {"read_mode": "direct", "schema": pa.schema([("id", pa.int64())])},
            ValueError,
        ),
        (
            {
                "read_mode": "direct",
                "query": "SELECT id FROM events",
                "schema": pa.schema([("id", pa.int64())]),
            },
            ValueError,
        ),
    ],
)
def test_public_api_rejects_native_options_before_connecting(options, error):
    with pytest.raises(error):
        read_hive(
            None if "query" in options else "events",
            connection_factory=lambda: pytest.fail("Invalid options must not connect"),
            **options,
        )


@pytest.fixture
def iceberg_metadata(monkeypatch):
    """Serve a real PyIceberg metadata document from an in-memory file."""
    from io import BytesIO

    pytest.importorskip("pyiceberg")
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC
    from pyiceberg.schema import Schema
    from pyiceberg.table.metadata import new_table_metadata
    from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
    from pyiceberg.types import NestedField, StringType

    from ray.data._internal.datasource_v2.formats.hive import hive_direct

    location = "s3a://warehouse/events"
    registration = hive_direct.HiveIcebergTable(
        location, f"{location}/metadata/00001.metadata.json", "warehouse"
    )
    metadata = new_table_metadata(
        Schema(NestedField(1, "label", StringType())),
        UNPARTITIONED_PARTITION_SPEC,
        UNSORTED_SORT_ORDER,
        location,
    )

    def serve(*, payload=None, **changes):
        if payload is None:
            payload = metadata.model_copy(update=changes).model_dump_json().encode()

        def open_metadata(io, location):
            assert location == registration.metadata_location
            return SimpleNamespace(location=location, open=lambda: BytesIO(payload))

        monkeypatch.setattr(PyArrowFileIO, "new_input", open_metadata)
        return registration

    return serve


@pytest.fixture
def iceberg_table(iceberg_metadata):
    def load(**changes):
        table = iceberg_metadata(**changes)
        return table.create_datasource(("analytics", "events")).table

    return load


@pytest.fixture
def read_registered_iceberg(iceberg_metadata):
    from ray.data.tests.unit.datasource_v2.test_hive_hs2 import _Connection, _Cursor

    table = iceberg_metadata()
    handler = "org.apache.iceberg.mr.hive.HiveIcebergStorageHandler"

    class Cursor(_Cursor):
        def fetchall(self):
            assert self.statements == ["DESCRIBE FORMATTED `analytics`.`events`"]
            return [
                ("old_label", "string", None),
                ("# Detailed Table Information", None, None),
                ("Table Type:", "EXTERNAL_TABLE", None),
                ("Location:", table.location, None),
                ("Table Parameters:", None, None),
                ("", "storage_handler", handler),
                ("", "table_type", "ICEBERG"),
                ("", "metadata_location", table.metadata_location),
            ]

    return lambda **options: read_hive(
        "analytics.events",
        connection_factory=lambda: _Connection(Cursor()),
        read_mode="direct",
        **options,
    )


def test_direct_iceberg_uses_registered_schema(
    ray_start_regular_shared, read_registered_iceberg
):
    dataset = read_registered_iceberg()
    assert dataset.schema().base_schema == pa.schema([("label", pa.large_string())])
    assert dataset.take_all() == []


def test_direct_iceberg_rejects_non_s3_filesystem(read_registered_iceberg):
    from pyarrow.fs import LocalFileSystem

    with pytest.raises(ValueError, match="S3FileSystem"):
        read_registered_iceberg(filesystem=LocalFileSystem())


def test_direct_iceberg_default_s3_uses_native_resolution(monkeypatch):
    from unittest.mock import Mock

    import pyarrow.fs as fs

    pytest.importorskip("pyiceberg")
    from ray.data._internal.datasource_v2.formats.hive.hive_iceberg import (
        _HiveIcebergFileIO,
    )

    # Keep region and credential discovery offline.
    s3 = Mock()
    monkeypatch.setattr(fs, "resolve_s3_region", lambda bucket: "us-west-2")
    monkeypatch.setattr(fs, "S3FileSystem", s3)
    io = _HiveIcebergFileIO("ray-iceberg-native", None)
    io.new_input("s3://ray-iceberg-native/metadata/00001.metadata.json")
    options = s3.call_args.kwargs
    assert options["region"] == "us-west-2"
    assert options.get("endpoint_override") is None
    assert options.get("access_key") is None and options.get("secret_key") is None


def test_direct_iceberg_custom_filesystem_survives_serialization():
    from pyarrow.fs import S3FileSystem

    pytest.importorskip("pyiceberg")
    from ray import cloudpickle
    from ray.data._internal.datasource_v2.formats.hive.hive_iceberg import (
        _HiveIcebergFileIO,
    )

    filesystem = S3FileSystem(
        endpoint_override="store.example.test", region="us-east-1", anonymous=True
    )
    io = _HiveIcebergFileIO("warehouse", filesystem)
    restored = cloudpickle.loads(cloudpickle.dumps(io))
    assert restored.fs_by_scheme("s3a", "warehouse").equals(filesystem)
    location = "s3://warehouse/data/key=a%2Fb/file.parquet"
    assert restored.new_input(location).location == location


def test_direct_iceberg_checks_version_before_metadata_io(
    read_registered_iceberg, monkeypatch
):
    import pyiceberg
    from pyiceberg.io.pyarrow import PyArrowFileIO

    monkeypatch.setattr(pyiceberg, "__version__", "0.10.0")
    monkeypatch.setattr(
        PyArrowFileIO, "new_input", lambda *_: pytest.fail("Unexpected metadata access")
    )
    with pytest.raises(ImportError, match=r"pyiceberg >= 0\.11\.0"):
        read_registered_iceberg()


@pytest.mark.parametrize(
    "changes,message",
    [
        pytest.param(
            {"location": "s3a://warehouse/other"},
            "registered table location",
            id="wrong_table",
        ),
        pytest.param(
            {"payload": b"invalid"}, "Invalid metadata JSON", id="malformed_metadata"
        ),
    ],
)
def test_direct_iceberg_rejects_bad_metadata(iceberg_table, changes, message):
    with pytest.raises(ValueError, match=message):
        iceberg_table(**changes)


def test_direct_iceberg_preserves_partition_history(iceberg_table):
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import IdentityTransform

    old_spec = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "label"))
    current = PartitionSpec(spec_id=1)
    table = iceberg_table(partition_specs=[old_spec, current], default_spec_id=1)
    assert table.spec().is_unpartitioned()
    assert table.specs()[0] == old_spec


def test_direct_iceberg_preserves_only_name_mapping(iceberg_table):
    from pyiceberg.schema import Schema
    from pyiceberg.types import NestedField, StringType

    from ray import cloudpickle

    schema = Schema(NestedField(1, "old_label", StringType()))
    mapping = schema.name_mapping.model_dump_json()
    table = iceberg_table(
        properties={
            "schema.name-mapping.default": mapping,
            "s3.secret-access-key": "synthetic_table_secret",
            "s3.endpoint": "https://untrusted.invalid",
            "s3.region": "us-west-2",
            "py-io-impl": "untrusted.module.FileIO",
        }
    )
    assert table.name_mapping().model_dump_json() == mapping
    assert table.properties == {"schema.name-mapping.default": mapping}
    assert not table.io.properties
    assert b"synthetic_table_secret" not in cloudpickle.dumps(
        (table.metadata, table.io)
    )


@pytest.mark.parametrize(
    "uri,message",
    [
        pytest.param("file:///data/file.parquet", "absolute s3://", id="scheme"),
        pytest.param("s3a://other/data/file.parquet", "table's S3 bucket", id="bucket"),
    ],
)
def test_direct_iceberg_rejects_unregistered_files(iceberg_table, uri, message):
    table = iceberg_table()
    with pytest.raises(ValueError, match=message):
        table.io.new_input(uri)


@pytest.fixture
def direct_table(tmp_path, monkeypatch):
    from ray.data._internal.datasource_v2.formats.hive import hive_direct

    def read(file_format, schema, *, positional=False, **options):
        monkeypatch.setattr(
            hive_direct,
            "read_direct_table_metadata",
            lambda spec: hive_direct.HiveFileTable(
                str(tmp_path),
                file_format,
                schema,
                force_positional_evolution=positional,
            ),
        )
        return read_hive(
            "events",
            connection_factory=lambda: pytest.fail("HS2 replay is forbidden"),
            read_mode="direct",
            **options,
        )

    return read


def test_direct_api_forwards_native_execution_options(monkeypatch, direct_table):
    from unittest.mock import MagicMock

    from ray.data import read_api

    read = MagicMock(return_value=object())
    monkeypatch.setattr(read_api, "_read_datasource_v2", read)
    assert (
        direct_table("parquet", pa.schema([("id", pa.int64())]), override_num_blocks=4)
        is read.return_value
    )
    assert read.call_args.kwargs["parallelism"] == 4
    assert "ray_remote_args" not in read.call_args.kwargs


def test_direct_parquet_converts_values_before_filter_projection_and_limit(
    ray_start_regular_shared, tmp_path, direct_table
):
    from datetime import datetime, timedelta

    import pyarrow.parquet as pq

    from ray.data.expressions import col

    pq.write_table(
        pa.table(
            {
                "ID": range(5),
                " code": [None, "ab", "ab", "中文😀abc", ""],
                "tag ": [None, "abcdef", "abcdef", "中文😀abc", ""],
                "ts": pa.array([None, 1001, 1001, -1, 0], type=pa.timestamp("ns")),
            }
        ),
        tmp_path / "part",
    )
    declared = pa.schema(
        [
            ("id", pa.int64()),
            pa.field(" code", pa.string(), metadata={b"hive_type": b"char(4)"}),
            pa.field("tag ", pa.string(), metadata={b"hive_type": b"varchar(3)"}),
            ("ts", pa.timestamp("us")),
        ]
    )
    dataset = direct_table("parquet", declared)
    epoch = datetime(1970, 1, 1)
    result = sorted(dataset.take_all(), key=lambda row: row["id"])
    assert [(row[" code"], row["tag "], row["ts"]) for row in result] == [
        (None, None, None),
        *[("ab  ", "abc", epoch + timedelta(microseconds=1))] * 2,
        ("中文😀a", "中文😀", epoch - timedelta(microseconds=1)),
        ("    ", "", epoch),
    ]
    selected = (
        dataset.filter(
            expr=(col(" code") == "ab  ")
            & (col("tag ") == "abc")
            & (col("ts") == epoch + timedelta(microseconds=1))
        )
        .select_columns(["id", "tag ", "ts"])
        .limit(1)
    )
    assert selected.schema().base_schema == pa.schema(
        [("id", pa.int64()), ("tag ", pa.string()), ("ts", pa.timestamp("us"))]
    )
    assert selected.take_all() == [
        {"id": 1, "tag ": "abc", "ts": epoch + timedelta(microseconds=1)}
    ]


@pytest.mark.parametrize(
    "file_format,positional", [("parquet", False), ("orc", False), ("orc", True)]
)
def test_direct_full_schema_retains_candidates_and_lineage(
    ray_start_regular_shared, tmp_path, direct_table, file_format, positional
):
    from datetime import datetime, timedelta

    import pyarrow.parquet as pq
    from pyarrow import orc

    import ray
    from ray.data.expressions import col

    writer = pq.write_table if file_format == "parquet" else orc.write_table
    expected = []
    for index in range(17):
        prefix = ("new_" if index == 16 else "old_") if positional else ""
        values = {
            prefix + "id": pa.array([index], type=pa.int32()),
            prefix
            + "payload": pa.array(
                [None if index == 0 else {"ts": -1 if index % 2 else 1001}],
                type=pa.struct([("ts", pa.timestamp("ns"))]),
            ),
        }
        if index == 16:
            values[prefix + "late"] = ["present"]
        writer(pa.table(values), tmp_path / f"{index:06d}_0")
        expected.append(
            {
                "id": index,
                "payload": None
                if index == 0
                else {
                    "ts": datetime(1970, 1, 1)
                    + timedelta(microseconds=-1 if index % 2 else 1)
                },
                "late": "present" if index == 16 else None,
            }
        )
    declared = pa.schema(
        [
            ("id", pa.int64()),
            ("payload", pa.struct([("ts", pa.timestamp("us"))])),
            ("late", pa.string()),
        ]
    )
    dataset = direct_table(
        file_format, declared, merge_schema=True, positional=positional
    )
    writer(
        pa.table({"id": [99], "late": ["not planned"]}), tmp_path / "published_later"
    )
    assert dataset.schema().base_schema == declared
    assert sorted(dataset.take_all(), key=lambda row: row["id"]) == expected
    assert dataset.filter(expr=col("id") < 2).select_columns(["late"]).take_all() == [
        {"late": None},
        {"late": None},
    ]
    assert dataset.select_columns([]).count() == 17
    restored = ray.data.Dataset.deserialize_lineage(dataset.serialize_lineage())
    selected = (
        restored.filter(expr=col("id") >= 16)
        .select_columns(["payload", "late"])
        .limit(2)
    )
    assert selected.schema().base_schema == pa.schema(
        [declared.field("payload"), declared.field("late")]
    )
    assert selected.take_all() == [
        {"payload": expected[-1]["payload"], "late": "present"}
    ]


@pytest.mark.parametrize(
    "file_format,kind,error",
    [
        ("parquet", "type", "type mismatch"),
        ("orc", "type", "type mismatch"),
        ("parquet", "case", "column name changes"),
        ("parquet", "ambiguous", "ambiguous"),
        ("orc", "ambiguous", "ambiguous"),
    ],
)
def test_direct_late_file_failure_does_not_replay_hs2(
    ray_start_regular_shared, tmp_path, direct_table, file_format, kind, error
):
    import pyarrow.parquet as pq
    from pyarrow import orc

    writer = pq.write_table if file_format == "parquet" else orc.write_table
    for index in range(17):
        data = (
            {"id": [index]}
            if index < 16
            else {
                "type": {"id": ["bad"]},
                "case": {"ID": [42]},
                "ambiguous": {"id": [42], "ID": [43]},
            }[kind]
        )
        writer(pa.table(data), tmp_path / f"{index:06d}_0")

    dataset = direct_table(file_format, pa.schema([("id", pa.int64())]))
    with pytest.raises(Exception, match=error) as failure:
        dataset.take_all()
    assert "HS2 replay is forbidden" not in str(failure.value)
    if file_format == "parquet" and kind == "type":
        with pytest.raises((pa.ArrowInvalid, pa.ArrowTypeError)):
            direct_table(
                file_format, pa.schema([("id", pa.int64())]), merge_schema=True
            )


@pytest.mark.parametrize(
    "file_format,merge_schema", [("parquet", True), ("orc", False), ("orc", True)]
)
def test_direct_empty_table_preserves_schema(
    ray_start_regular_shared, direct_table, file_format, merge_schema
):

    declared = pa.schema([("id", pa.int64())])
    dataset = direct_table(file_format, declared, merge_schema=merge_schema)
    assert dataset.take_all() == []
    assert dataset.schema().base_schema == declared


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
