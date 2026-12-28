import os
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.datasource.hudi_datasource import HudiDatasource
from ray.data._internal.object_extensions.arrow import (
    ArrowPythonObjectArray,
    _contains_pickle_object_type,
)
from ray.data.datasource.path_util import (
    _resolve_paths_and_filesystem,
    _unwrap_protocol,
)


def _extract_testing_table(fixture_path: str, table_dir: str, target_dir: str) -> str:
    with zipfile.ZipFile(fixture_path, "r") as zip_ref:
        zip_ref.extractall(target_dir)
    return os.path.join(target_dir, table_dir)


def _select_rows(ds, columns, sort_key=None):
    """Return the rows of `ds` with only `columns`, sorted by `sort_key` in Python."""
    rows = ds.take_all()
    if sort_key:
        rows = sorted(rows, key=lambda row: row[sort_key])
    return [{column: row[column] for column in columns} for row in rows]


def _get_hudi_table_path(fs, data_path, table_name, testing_dir="test_hudi") -> str:
    setup_data_path = _unwrap_protocol(data_path)
    target_testing_dir = os.path.join(setup_data_path, testing_dir)
    fixture_path, _ = _resolve_paths_and_filesystem(
        f"example://hudi-tables/{table_name}.zip", fs
    )
    return _extract_testing_table(fixture_path[0], table_name, target_testing_dir)


def test_hudi_snapshot_query_v6_trips_table(ray_start_regular_shared, local_path):
    table_path = _get_hudi_table_path(None, local_path, "v6_trips_8i1u")

    ds = ray.data.read_hudi(
        table_path, filters=[("city", "=", "san_francisco")]
    ).materialize()

    assert ds.schema().names == [
        "_hoodie_commit_time",
        "_hoodie_commit_seqno",
        "_hoodie_record_key",
        "_hoodie_partition_path",
        "_hoodie_file_name",
        "ts",
        "uuid",
        "rider",
        "driver",
        "fare",
        "city",
    ]
    assert ds.count() == 4
    rows = _select_rows(
        ds, ["_hoodie_commit_time", "ts", "rider", "fare"], sort_key="fare"
    )
    first_commit = "20250715043008154"
    second_commit = "20250715043011090"
    assert rows == [
        {
            "_hoodie_commit_time": first_commit,
            "ts": 1695159649087,
            "rider": "rider-A",
            "fare": 19.10,
        },
        {
            "_hoodie_commit_time": second_commit,
            "ts": 1695046462179,
            "rider": "rider-D",
            "fare": 25.0,
        },
        {
            "_hoodie_commit_time": first_commit,
            "ts": 1695091554788,
            "rider": "rider-C",
            "fare": 27.70,
        },
        {
            "_hoodie_commit_time": first_commit,
            "ts": 1695332066204,
            "rider": "rider-E",
            "fare": 93.50,
        },
    ]


def test_hudi_incremental_query_v6_trips_table(ray_start_regular_shared, local_path):
    table_path = _get_hudi_table_path(None, local_path, "v6_trips_8i1u")

    first_commit = "20250715043008154"
    second_commit = "20250715043011090"
    ds = ray.data.read_hudi(
        table_path,
        query_type="incremental",
        hudi_options={
            "hoodie.read.file_group.start_timestamp": first_commit,
            "hoodie.read.file_group.end_timestamp": second_commit,
        },
    ).materialize()

    assert ds.schema().names == [
        "_hoodie_commit_time",
        "_hoodie_commit_seqno",
        "_hoodie_record_key",
        "_hoodie_partition_path",
        "_hoodie_file_name",
        "ts",
        "uuid",
        "rider",
        "driver",
        "fare",
        "city",
    ]
    assert ds.count() == 1
    rows = _select_rows(ds, ["_hoodie_commit_time", "ts", "rider", "fare"])
    assert rows == [
        {
            "_hoodie_commit_time": second_commit,
            "ts": 1695046462179,
            "rider": "rider-D",
            "fare": 25.0,
        },
    ]


# Commits of the v8_nonpartitioned table, as (requested time, completion time).
V8_FIRST_COMMIT = ("20250713010535797", "20250713010536200")
V8_SECOND_COMMIT = ("20250713010536861", "20250713010537206")


def test_hudi_snapshot_query_v8_table(ray_start_regular_shared, local_path):
    table_path = _get_hudi_table_path(None, local_path, "v8_nonpartitioned")

    ds = ray.data.read_hudi(table_path).materialize()

    assert ds.schema().names[:6] == [
        "_hoodie_commit_time",
        "_hoodie_commit_seqno",
        "_hoodie_record_key",
        "_hoodie_partition_path",
        "_hoodie_file_name",
        "id",
    ]
    assert ds.count() == 4
    rows = _select_rows(ds, ["_hoodie_commit_time", "id", "name"], sort_key="id")
    assert rows == [
        {"_hoodie_commit_time": V8_SECOND_COMMIT[0], "id": 1, "name": "Alice"},
        {"_hoodie_commit_time": V8_FIRST_COMMIT[0], "id": 2, "name": "Bob"},
        {"_hoodie_commit_time": V8_FIRST_COMMIT[0], "id": 3, "name": "Carol"},
        {"_hoodie_commit_time": V8_SECOND_COMMIT[0], "id": 4, "name": "Diana"},
    ]


@pytest.mark.parametrize(
    "start_ts,end_ts,expected",
    [
        # Timestamps bound commit completion times on table version 8+.
        (
            V8_FIRST_COMMIT[1],
            None,
            [(1, V8_SECOND_COMMIT[0]), (4, V8_SECOND_COMMIT[0])],
        ),
        (
            V8_FIRST_COMMIT[0],
            V8_SECOND_COMMIT[1],
            [
                (1, V8_SECOND_COMMIT[0]),
                (2, V8_FIRST_COMMIT[0]),
                (3, V8_FIRST_COMMIT[0]),
                (4, V8_SECOND_COMMIT[0]),
            ],
        ),
        (
            "0",
            V8_FIRST_COMMIT[1],
            [
                (1, V8_FIRST_COMMIT[0]),
                (2, V8_FIRST_COMMIT[0]),
                (3, V8_FIRST_COMMIT[0]),
            ],
        ),
    ],
)
def test_hudi_incremental_query_v8_table(
    ray_start_regular_shared, local_path, start_ts, end_ts, expected
):
    table_path = _get_hudi_table_path(None, local_path, "v8_nonpartitioned")
    hudi_options = {"hoodie.read.file_group.start_timestamp": start_ts}
    if end_ts is not None:
        hudi_options["hoodie.read.file_group.end_timestamp"] = end_ts

    ds = ray.data.read_hudi(
        table_path, query_type="incremental", hudi_options=hudi_options
    )

    rows = _select_rows(ds, ["id", "_hoodie_commit_time"], sort_key="id")
    assert [(r["id"], r["_hoodie_commit_time"]) for r in rows] == expected


# Commits of the v9_mor_log_files table, as (requested time, completion time).
V9_MOR_INSERT = ("20261227214625632", "20261227214629601")
V9_MOR_UPDATE = ("20261227214631321", "20261227214632200")
V9_MOR_LOG_ONLY_INSERT = ("20261227214634658", "20261227214635525")


@pytest.mark.parametrize(
    "filters,hudi_options,expected",
    [
        (
            None,
            None,
            [
                (1, "Alice", V9_MOR_INSERT[0]),
                (2, "Bobby", V9_MOR_UPDATE[0]),
                (5, "Eve", V9_MOR_LOG_ONLY_INSERT[0]),
            ],
        ),
        # The only file slice of this partition has no base file.
        ([("city", "=", "la")], None, [(5, "Eve", V9_MOR_LOG_ONLY_INSERT[0])]),
        # A log file deletes every row of this partition.
        ([("city", "=", "nyc")], None, []),
        (
            None,
            {"hoodie.read.use.read_optimized.mode": "true"},
            [
                (1, "Alice", V9_MOR_INSERT[0]),
                (2, "Bob", V9_MOR_INSERT[0]),
                (3, "Carol", V9_MOR_INSERT[0]),
                (4, "Dan", V9_MOR_INSERT[0]),
            ],
        ),
    ],
)
def test_hudi_snapshot_query_mor_table(
    ray_start_regular_shared, local_path, filters, hudi_options, expected
):
    table_path = _get_hudi_table_path(None, local_path, "v9_mor_log_files")

    ds = ray.data.read_hudi(table_path, filters=filters, hudi_options=hudi_options)

    # Count before reading the rows, to catch a wrong row count in the metadata of
    # the read tasks.
    assert ds.count() == len(expected)
    rows = _select_rows(ds, ["id", "name", "_hoodie_commit_time"], sort_key="id")
    assert [tuple(row.values()) for row in rows] == expected


def test_hudi_snapshot_query_v6_mor_table(ray_start_regular_shared, local_path):
    table_path = _get_hudi_table_path(None, local_path, "v6_trips_8i3d")

    ds = ray.data.read_hudi(table_path)

    # Log files delete the rows of rider-A, rider-C and rider-D.
    rows = _select_rows(ds, ["rider", "city"], sort_key="rider")
    assert [(row["rider"], row["city"]) for row in rows] == [
        ("rider-E", "san_francisco"),
        ("rider-F", "sao_paulo"),
        ("rider-G", "sao_paulo"),
        ("rider-I", "chennai"),
        ("rider-J", "chennai"),
    ]


def test_hudi_mor_table_requires_hudi_0_7(
    ray_start_regular_shared, local_path, monkeypatch
):
    monkeypatch.setattr("hudi.__version__", "0.6.0")
    mor_path = _get_hudi_table_path(None, local_path, "v9_mor_log_files")
    cow_path = _get_hudi_table_path(None, local_path, "v8_nonpartitioned")

    with pytest.raises(ImportError, match="requires hudi>=0.7.0"):
        ray.data.read_hudi(mor_path).materialize()

    read_optimized = {"hoodie.read.use.read_optimized.mode": "true"}
    assert ray.data.read_hudi(mor_path, hudi_options=read_optimized).count() == 4
    assert ray.data.read_hudi(cow_path).count() > 0


@pytest.mark.parametrize("query_type", ["snapshot", "incremental"])
@pytest.mark.parametrize(
    "table_name", ["v6_trips_8i3d", "v9_mor_log_files", "v6_trips_8i1u"]
)
def test_hudi_ignores_commit_completed_after_planning(
    local_path, table_name, query_type
):
    table_path = _get_hudi_table_path(None, local_path, table_name)
    timeline_dir = os.path.join(table_path, ".hoodie")
    if table_name.startswith("v9"):
        timeline_dir = os.path.join(timeline_dir, "timeline")
    last_commit = os.path.join(
        timeline_dir,
        max(f for f in os.listdir(timeline_dir) if f.endswith("commit")),
    )

    def read_rows(read_tasks):
        return sorted(
            (row["_hoodie_record_key"], row["_hoodie_commit_time"])
            for read_task in read_tasks
            for table in read_task()
            for row in table.to_pylist()
        )

    # Plan the read while the last commit is still inflight.
    os.rename(last_commit, os.path.join(local_path, "last_commit"))
    read_tasks = HudiDatasource(table_path, query_type).get_read_tasks(2)
    expected = read_rows(read_tasks)
    assert expected

    os.rename(os.path.join(local_path, "last_commit"), last_commit)
    assert read_rows(read_tasks) == expected


@pytest.mark.parametrize("query_type", ["snapshot", "incremental"])
def test_hudi_table_without_commits(ray_start_regular_shared, local_path, query_type):
    table_path = _get_hudi_table_path(None, local_path, "v6_trips_8i3d")
    timeline_dir = os.path.join(table_path, ".hoodie")
    for file_name in os.listdir(timeline_dir):
        if file_name.endswith("commit"):
            os.remove(os.path.join(timeline_dir, file_name))

    assert ray.data.read_hudi(table_path, query_type=query_type).count() == 0


def test_hudi_input_files_mor_table(ray_start_regular_shared, local_path):
    table_path = _get_hudi_table_path(None, local_path, "v9_mor_log_files")

    input_files = ray.data.read_hudi(table_path).input_files()

    assert sorted(os.path.relpath(path, table_path) for path in input_files) == sorted(
        os.path.join(partition, name)
        for partition in ("city=la", "city=nyc", "city=sf")
        for name in os.listdir(os.path.join(table_path, partition))
        if name != ".hoodie_partition_metadata"
    )


@pytest.mark.parametrize(
    "start_ts,end_ts,expected",
    [
        (V9_MOR_INSERT[1], None, [(2, "Bobby"), (5, "Eve")]),
        (V9_MOR_INSERT[1], V9_MOR_UPDATE[1], [(2, "Bobby")]),
        ("0", None, [(1, "Alice"), (2, "Bobby"), (5, "Eve")]),
        (V9_MOR_LOG_ONLY_INSERT[1], None, []),
    ],
)
def test_hudi_incremental_query_mor_table(
    ray_start_regular_shared, local_path, start_ts, end_ts, expected
):
    table_path = _get_hudi_table_path(None, local_path, "v9_mor_log_files")
    hudi_options = {"hoodie.read.file_group.start_timestamp": start_ts}
    if end_ts is not None:
        hudi_options["hoodie.read.file_group.end_timestamp"] = end_ts

    ds = ray.data.read_hudi(
        table_path, query_type="incremental", hudi_options=hudi_options
    )

    rows = _select_rows(ds, ["id", "name"], sort_key="id")
    assert [tuple(row.values()) for row in rows] == expected


def test_hudi_rejects_pickle_object_columns(ray_start_regular_shared, local_path):
    """A tampered base data file must not be able to run its embedded pickle."""
    table_path = _get_hudi_table_path(None, local_path, "v6_trips_8i1u")
    marker = os.path.join(local_path, "exploit_marker")

    class Exploit:
        def __reduce__(self):
            return (os.system, (f"touch {marker}",))

    # Swap a column of one base data file for an attacker-controlled pickled object.
    victim = ray.data.read_hudi(table_uri=table_path).input_files()[0]
    original = pq.ParquetFile(victim).read()
    columns = {name: original.column(name) for name in original.schema.names}
    columns["rider"] = ArrowPythonObjectArray.from_objects(
        [Exploit()] * original.num_rows
    )
    pq.write_table(pa.table(columns), victim)

    # hudi-rs reads base files against the table's schema, so the tampered column
    # doesn't come back as pickled objects.
    ds = ray.data.read_hudi(table_uri=table_path)
    for batch in ds.iter_batches(batch_format="pyarrow"):
        assert isinstance(batch, pa.Table)
        assert not _contains_pickle_object_type(batch.schema.field("rider").type)
    assert not os.path.exists(marker), "pickle.load executed attacker code"


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
