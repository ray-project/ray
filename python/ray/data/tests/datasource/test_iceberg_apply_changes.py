"""``write_iceberg`` applying a change feed: ``SaveMode.UPSERT`` with
``change_type_column`` and ``sequence_column``."""

import sys
from typing import Any, Dict, List, Tuple

import pyarrow as pa
import pyiceberg
import pytest
from packaging.version import Version
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.table import Table

import ray
from ray.data import SaveMode
from ray.data._internal.datasource.iceberg_datasink import IcebergDatasink

pytestmark = pytest.mark.usefixtures("ray_start_regular_shared")

_SCHEMA = pa.schema(
    [("id", pa.int64()), ("name", pa.string()), ("region", pa.string())]
)
_CHANGE_FEED = {
    "join_cols": ["id"],
    "change_type_column": "op",
    "sequence_column": "seq",
}


@pytest.fixture(params=[False, True], ids=["unpartitioned", "partitioned"])
def iceberg_table(request, tmp_path) -> Tuple[Table, Dict[str, Any]]:
    """Table ``db.t`` holding ids 1, 2 and 3, partitioned by ``region`` or not."""
    catalog_kwargs = {
        "name": "changes",
        "type": "sql",
        "uri": f"sqlite:///{tmp_path}/catalog.db",
        "warehouse": f"file://{tmp_path}",
    }
    catalog = load_catalog(**catalog_kwargs)
    catalog.create_namespace("db")
    table = catalog.create_table("db.t", schema=_SCHEMA)
    if request.param:
        with table.update_spec() as update:
            update.add_identity("region")
    table.append(
        pa.table(
            {"id": [1, 2, 3], "name": ["a", "b", "c"], "region": ["us", "eu", "us"]},
            schema=_SCHEMA,
        )
    )
    return table, catalog_kwargs


def _apply(
    catalog_kwargs: Dict[str, Any],
    changes: List[Dict[str, Any]],
    num_blocks: int = 1,
    **upsert_kwargs: Any,
) -> None:
    ray.data.from_items(changes, override_num_blocks=num_blocks).write_iceberg(
        table_identifier="db.t",
        catalog_kwargs=dict(catalog_kwargs),
        mode=SaveMode.UPSERT,
        upsert_kwargs={**_CHANGE_FEED, **upsert_kwargs},
    )


def _rows(table: Table) -> List[Tuple[int, str, str]]:
    table.refresh()
    return sorted(
        (row["id"], row["name"], row["region"])
        for row in table.scan().to_arrow().to_pylist()
    )


def _change(id: int, op: str, seq: int, name: Any = None, region: str = "us"):
    return {"id": id, "name": name, "region": region, "op": op, "seq": seq}


@pytest.mark.parametrize("one_block_per_change", [False, True])
def test_applies_each_keys_last_change(iceberg_table, one_block_per_change, tmp_path):
    table, catalog_kwargs = iceberg_table
    snapshots = len(table.metadata.snapshots)
    changes = [
        # Updated three times, out of order, and moved to another region. An
        # update's before-image shares its sequence value and is ignored.
        _change(1, "UPDATE_BEFORE", 1, "a"),
        _change(1, "UPDATE_AFTER", 1, "a1"),
        _change(1, "UPDATE_BEFORE", 3, "a2"),
        _change(1, "UPDATE_AFTER", 3, "a3", region="eu"),
        _change(1, "UPDATE_AFTER", 2, "a2"),
        # Updated, then deleted.
        _change(2, "UPDATE_AFTER", 1, "b1", region="eu"),
        _change(2, "DELETE", 2, region="eu"),
        # Deleted, then inserted again.
        _change(3, "DELETE", 1),
        _change(3, "INSERT", 2, "c2"),
        # Inserted, then deleted: never in the table.
        _change(4, "INSERT", 1, "d1"),
        _change(4, "DELETE", 2),
        _change(5, "INSERT", 1, "e1"),
    ]
    # One block per change makes every write task hold one change, so the order
    # across tasks is settled at commit time.
    _apply(
        catalog_kwargs, changes, num_blocks=len(changes) if one_block_per_change else 1
    )

    assert _rows(table) == [(1, "a3", "eu"), (3, "c2", "us"), (5, "e1", "us")]
    # One commit, and the change type isn't a column of the table.
    assert len(table.metadata.snapshots) == snapshots + 1
    snapshot = table.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    assert snapshot.summary.operation.value == "overwrite"
    assert table.schema().column_names == ["id", "name", "region", "seq"]
    # The scratch changes files are gone.
    assert not list(tmp_path.rglob("ray-changes-*"))


def test_applies_a_feed_of_only_deletes(iceberg_table):
    # A delete's other columns are null, so ``name`` has Arrow's null type.
    table, catalog_kwargs = iceberg_table
    _apply(catalog_kwargs, [_change(1, "DELETE", 1), _change(9, "DELETE", 1)])
    assert _rows(table) == [(2, "b", "eu"), (3, "c", "us")]


def test_applies_rows_with_a_column_that_is_null_in_every_row(iceberg_table):
    table, catalog_kwargs = iceberg_table
    _apply(catalog_kwargs, [_change(1, "UPDATE_AFTER", 1), _change(6, "INSERT", 1)])
    assert _rows(table) == [
        (1, None, "us"),
        (2, "b", "eu"),
        (3, "c", "us"),
        (6, None, "us"),
    ]


def test_rejects_a_tie_for_a_keys_last_change(iceberg_table):
    table, catalog_kwargs = iceberg_table
    with pytest.raises(ValueError, match="same `seq` value"):
        _apply(
            catalog_kwargs,
            [_change(1, "UPDATE_AFTER", 2, "x"), _change(1, "DELETE", 2)],
            num_blocks=2,
        )
    assert _rows(table) == [(1, "a", "us"), (2, "b", "eu"), (3, "c", "us")]


@pytest.mark.parametrize(
    "change, message",
    [
        (_change(1, "UPSERT", 1, "x"), "must hold one of INSERT"),
        ({**_change(1, "INSERT", 1, "x"), "op": None}, "'op' column has nulls"),
        ({**_change(1, "INSERT", 1, "x"), "id": None}, "'id' column has nulls"),
        ({**_change(1, "INSERT", 1, "x"), "seq": None}, "'seq' column has nulls"),
    ],
)
def test_rejects_an_invalid_change(iceberg_table, change, message):
    table, catalog_kwargs = iceberg_table
    # A valid change in the same write isn't applied either.
    with pytest.raises(ValueError, match=message):
        _apply(catalog_kwargs, [_change(2, "DELETE", 1), change])
    assert _rows(table) == [(1, "a", "us"), (2, "b", "eu"), (3, "c", "us")]


@pytest.mark.parametrize(
    "upsert_kwargs, message",
    [
        ({"sequence_column": None}, "needs both"),
        ({"change_type_column": None}, "needs both"),
        ({"sequence_column": "op"}, "two different columns"),
        ({"join_cols": ["id", "seq"]}, "can't be join columns"),
    ],
)
def test_rejects_conflicting_arguments(upsert_kwargs, message):
    kwargs = {k: v for k, v in {**_CHANGE_FEED, **upsert_kwargs}.items() if v}
    with pytest.raises(ValueError, match=message):
        IcebergDatasink("db.t", mode=SaveMode.UPSERT, upsert_kwargs=kwargs)


@pytest.mark.parametrize(
    "rename, message",
    [
        ({"seq": "sequence"}, "no 'seq' column"),
        ({"op": "kind"}, "no 'op' column"),
    ],
)
def test_rejects_a_feed_without_its_columns(iceberg_table, rename, message):
    table, catalog_kwargs = iceberg_table
    change = _change(1, "DELETE", 1)
    change = {rename.get(name, name): value for name, value in change.items()}
    with pytest.raises(ValueError, match=message):
        _apply(catalog_kwargs, [change])
    assert _rows(table) == [(1, "a", "us"), (2, "b", "eu"), (3, "c", "us")]


def test_rejects_a_sequence_column_that_isnt_ordered_by_number_or_time(iceberg_table):
    table, catalog_kwargs = iceberg_table
    change = {**_change(1, "DELETE", 1), "seq": "0/16B6C50"}
    with pytest.raises(ValueError, match="must be an integer or timestamp"):
        _apply(catalog_kwargs, [change])
    assert _rows(table) == [(1, "a", "us"), (2, "b", "eu"), (3, "c", "us")]


def test_fails_when_another_write_commits_first(iceberg_table, monkeypatch):
    table, catalog_kwargs = iceberg_table
    commit = IcebergDatasink._commit_upsert_scan_merge

    def commit_after_another_write(self, *args, **kwargs):
        load_catalog(**catalog_kwargs).load_table("db.t").append(
            pa.table({"id": [7], "name": ["g"], "region": ["us"]}, schema=_SCHEMA)
        )
        return commit(self, *args, **kwargs)

    monkeypatch.setattr(
        IcebergDatasink, "_commit_upsert_scan_merge", commit_after_another_write
    )
    # PyIceberg 0.11 rejects the commit; 0.12 retries it, and its check for files
    # added in the meantime fails it at the default serializable isolation.
    expected: type[Exception] = (
        ValidationException
        if Version(pyiceberg.__version__) >= Version("0.12.0")
        else CommitFailedException
    )
    with pytest.raises(expected):
        _apply(catalog_kwargs, [_change(1, "DELETE", 1)])
    # Only the other write committed.
    assert _rows(table) == [
        (1, "a", "us"),
        (2, "b", "eu"),
        (3, "c", "us"),
        (7, "g", "us"),
    ]


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
