"""``read_iceberg``'s incremental reads: ``start_snapshot_id`` and ``end_snapshot_id``."""

import sys
from typing import Any, Dict, List, Tuple

import pyarrow as pa
import pyiceberg.table
import pytest
from pyiceberg.catalog import load_catalog
from pyiceberg.table import Table
from pyiceberg.types import DoubleType

import ray
from ray.data import SaveMode
from ray.data.expressions import col

_HAS_INCREMENTAL_SCAN = hasattr(pyiceberg.table, "IncrementalAppendScan")
needs_incremental_scan = pytest.mark.skipif(
    not _HAS_INCREMENTAL_SCAN, reason="needs PyIceberg 0.12.0 or later"
)
pytestmark = pytest.mark.usefixtures("ray_start_regular_shared")


@pytest.fixture
def iceberg_table(tmp_path) -> Tuple[Table, Dict[str, Any]]:
    """An empty table ``db.t`` with columns ``id`` and ``name``."""
    catalog_kwargs = {
        "name": "incremental",
        "type": "sql",
        "uri": f"sqlite:///{tmp_path}/catalog.db",
        "warehouse": f"file://{tmp_path}",
    }
    catalog = load_catalog(**catalog_kwargs)
    catalog.create_namespace("db")
    table = catalog.create_table(
        "db.t", schema=pa.schema([("id", pa.int64()), ("name", pa.string())])
    )
    return table, catalog_kwargs


def _current_snapshot_id(table: Table) -> int:
    snapshot = table.current_snapshot()
    assert snapshot is not None
    return snapshot.snapshot_id


def _last_operation(table: Table) -> str:
    snapshot = table.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    return snapshot.summary.operation.value


def _append(table: Table, ids: List[int]) -> int:
    """Append one row per id and return the new snapshot's id."""
    table.append(
        pa.table({"id": pa.array(ids, pa.int64()), "name": [str(i) for i in ids]})
    )
    return _current_snapshot_id(table)


def _read(catalog_kwargs: Dict[str, Any], **kwargs: Any) -> ray.data.Dataset:
    return ray.data.read_iceberg(
        table_identifier="db.t", catalog_kwargs=dict(catalog_kwargs), **kwargs
    )


def _ids(ds: ray.data.Dataset) -> List[int]:
    return sorted(row["id"] for row in ds.take_all())


@needs_incremental_scan
def test_reads_rows_appended_after_start(iceberg_table):
    table, catalog_kwargs = iceberg_table
    first = _append(table, [0, 1])
    second = _append(table, [2, 3])
    _append(table, [4])

    # The start is excluded and the end included.
    ds = _read(catalog_kwargs, start_snapshot_id=first, end_snapshot_id=second)
    assert _ids(ds) == [2, 3]

    # Without an end, the read runs to the current snapshot. Count before
    # reading, when the snapshot summary, which counts all five rows, would
    # otherwise answer.
    ds = _read(catalog_kwargs, start_snapshot_id=first)
    assert ds.count() == 3
    assert _ids(ds) == [2, 3, 4]


@needs_incremental_scan
def test_start_at_the_end_reads_nothing(iceberg_table):
    # A pipeline that polls with its last snapshot gets an empty dataset when
    # nothing was committed since; PyIceberg alone rejects that range.
    table, catalog_kwargs = iceberg_table
    _append(table, [0])
    current = _append(table, [1])

    ds = _read(catalog_kwargs, start_snapshot_id=current)
    assert ds.take_all() == []
    assert ds.schema().names == ["id", "name"]


@needs_incremental_scan
def test_end_is_pinned_when_read_is_called(iceberg_table):
    table, catalog_kwargs = iceberg_table
    first = _append(table, [0])
    _append(table, [1])

    ds = _read(catalog_kwargs, start_snapshot_id=first)
    _append(table, [2])
    assert _ids(ds) == [1]


@needs_incremental_scan
def test_filter_and_column_pruning(iceberg_table):
    table, catalog_kwargs = iceberg_table
    first = _append(table, [0, 3])
    _append(table, [2, 3, 4])

    ds = (
        _read(catalog_kwargs, start_snapshot_id=first)
        .filter(expr=col("id") >= 3)
        .select_columns(["name"])
    )
    assert sorted(row["name"] for row in ds.take_all()) == ["3", "4"]


@needs_incremental_scan
def test_reads_rows_in_the_current_schema(iceberg_table):
    table, catalog_kwargs = iceberg_table
    start = _append(table, [0])
    _append(table, [1])
    with table.update_schema() as update:
        # pyrefly: ignore[missing-argument]  # pydantic fills ``root``.
        update.add_column("score", DoubleType())
    table.append(pa.table({"id": [2], "name": ["2"], "score": [0.5]}))

    rows = _read(catalog_kwargs, start_snapshot_id=start).take_all()
    assert sorted(rows, key=lambda row: row["id"]) == [
        {"id": 1, "name": "1", "score": None},
        {"id": 2, "name": "2", "score": 0.5},
    ]


@needs_incremental_scan
@pytest.mark.parametrize(
    "delete_filter, operation",
    [
        # Drops the whole file that the second append wrote.
        ("id >= 2", "delete"),
        # Replaces that file with a new one that holds only row 2.
        ("id == 3", "overwrite"),
    ],
)
def test_skips_deletes_in_the_range(iceberg_table, delete_filter, operation):
    table, catalog_kwargs = iceberg_table
    start = _append(table, [0, 1])
    _append(table, [2, 3])
    table.delete(delete_filter)
    assert _last_operation(table) == operation
    _append(table, [4])

    # The deleted rows still appear, and the file the overwrite wrote isn't
    # read, so row 2 appears once.
    assert _ids(_read(catalog_kwargs, start_snapshot_id=start)) == [2, 3, 4]


@needs_incremental_scan
def test_skips_rows_an_upsert_writes(iceberg_table):
    table, catalog_kwargs = iceberg_table
    start = _append(table, [0])
    _append(table, [1, 2])
    ray.data.from_items(
        [{"id": 2, "name": "two"}, {"id": 3, "name": "3"}]
    ).write_iceberg(
        table_identifier="db.t",
        catalog_kwargs=dict(catalog_kwargs),
        mode=SaveMode.UPSERT,
        upsert_kwargs={"join_cols": ["id"]},
    )
    table.refresh()
    assert _last_operation(table) == "overwrite"

    # The upsert commits one overwrite, so neither its update of row 2 nor
    # its new row 3 is read.
    rows = _read(catalog_kwargs, start_snapshot_id=start).take_all()
    assert sorted((row["id"], row["name"]) for row in rows) == [(1, "1"), (2, "2")]


@needs_incremental_scan
@pytest.mark.parametrize(
    "start, end, message",
    [
        ("second", "first", "isn't an ancestor"),
        ("missing", None, "isn't an ancestor"),
        ("first", "missing", "has no snapshot 12345"),
    ],
)
def test_rejects_snapshots_outside_the_history(iceberg_table, start, end, message):
    table, catalog_kwargs = iceberg_table
    ids = {
        "first": _append(table, [0]),
        "second": _append(table, [1]),
        "missing": 12345,
        None: None,
    }
    with pytest.raises(ValueError, match=message):
        _read(catalog_kwargs, start_snapshot_id=ids[start], end_snapshot_id=ids[end])


@needs_incremental_scan
def test_rejects_a_start_on_a_table_without_snapshots(iceberg_table):
    _, catalog_kwargs = iceberg_table
    with pytest.raises(ValueError, match="has no snapshots"):
        _read(catalog_kwargs, start_snapshot_id=1)


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"end_snapshot_id": 1}, "needs `start_snapshot_id`"),
        ({"snapshot_id": 1, "start_snapshot_id": 2}, "can't be combined"),
        (
            {"scan_kwargs": {"snapshot_id": 1}, "start_snapshot_id": 2},
            "can't be combined",
        ),
    ],
)
def test_rejects_conflicting_arguments(iceberg_table, kwargs, message):
    _, catalog_kwargs = iceberg_table
    with pytest.raises(ValueError, match=message):
        _read(catalog_kwargs, **kwargs)


def test_v1_reader_rejects_incremental_reads(iceberg_table, restore_data_context):
    _, catalog_kwargs = iceberg_table
    restore_data_context.use_datasource_v2 = False
    with pytest.raises(ValueError, match="need the V2 Iceberg reader"):
        _read(catalog_kwargs, start_snapshot_id=1)


@pytest.mark.skipif(_HAS_INCREMENTAL_SCAN, reason="this PyIceberg reads incrementally")
def test_needs_pyiceberg_with_incremental_scans(iceberg_table):
    _, catalog_kwargs = iceberg_table
    with pytest.raises(ImportError, match="pyiceberg >= 0.12.0"):
        _read(catalog_kwargs, start_snapshot_id=1)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
