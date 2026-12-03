"""Compare full row results and actual worker scans, through the existing Arrow pruning path."""

import json
import os
from datetime import date, datetime

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.arrow_block import ArrowBlockAccessor
from ray.data.context import DataContext
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.datatype import DataType
from ray.data.expressions import col, monotonically_increasing_id, random, udf, uuid

pytestmark = pytest.mark.parametrize(
    "datasource_v2", [pytest.param(True, id="v2")], indirect=True
)


@pytest.fixture(scope="module")
def ray_with_scan_observer():
    def install_observer():
        from ray.data._internal.datasource_v2.formats.parquet.parquet_file_reader import (
            ParquetFileReader,
        )

        original = ParquetFileReader._iter_fragment_tables

        def observed(self, fragment, scanner_kwargs):
            log_dir = DataContext.get_current().get_config("test_scan_log_dir")
            with (log_dir / f"{os.getpid()}.jsonl").open("a") as log:
                log.write(
                    json.dumps([fragment.path, [g.id for g in fragment.row_groups]])
                    + "\n"
                )
            yield from original(self, fragment, scanner_kwargs)

        ParquetFileReader._iter_fragment_tables = observed

    ray.init(
        num_cpus=2,
        include_dashboard=False,
        runtime_env={"worker_process_setup_hook": install_observer},
    )
    try:
        yield
    finally:
        ray.shutdown()


@pytest.fixture
def scanned_groups(tmp_path, monkeypatch, ray_with_scan_observer, datasource_v2):
    log_dir = tmp_path / "scans"
    log_dir.mkdir()
    monkeypatch.setenv("RAY_DATA_PARQUET_FOOTER_NUM_ACTORS", "1")
    context = DataContext.get_current()
    # Each read task carries its test's directory, even when workers are reused.
    context.set_config("test_scan_log_dir", log_dir)

    def recorded():
        groups = []
        for path in log_dir.glob("*.jsonl"):
            assert int(path.stem) != os.getpid()
            for line in path.read_text().splitlines():
                file, ids = json.loads(line)
                groups.extend((file, i) for i in ids)
            path.unlink()
        assert len(groups) == len(set(groups)), "Unexpected repeated scan"
        return set(groups)

    return recorded


@pytest.fixture
def partitioned_data(tmp_path):
    """Two partitions with four groups each; directory values override stored p."""
    root = tmp_path / "data"
    tables = []
    for i, p in enumerate(("a", "b")):
        path = root / f"p={p}" / "data.parquet"
        path.parent.mkdir(parents=True)
        table = pa.table(
            {
                "id": range(i * 100, i * 100 + 40),
                "x": pa.array(range(40), pa.int8()),
                # Present directory values override this; absent keys must not.
                "p": ["b"] * 40,
                "blob": [None, b"\x00\xff"] * 20,
                "time": pa.array([None, 123456789] * 20, pa.timestamp("us")),
            }
        )
        pq.write_table(table, path, row_group_size=10)
        tables.append(table.set_column(2, "p", pa.array([p] * 40)))
    return root, pa.concat_tables(tables)


def _read_partitioned(root, schema, **kwargs):
    return ray.data.read_parquet(
        str(root),
        schema=schema,
        partitioning=Partitioning(
            PartitionStyle.HIVE,
            base_dir=str(root),
            field_names=["p"],
            null_fallback="__NULL__",
        ),
        **kwargs,
    )


@pytest.mark.parametrize(
    "predicate,pushed_predicate,groups",
    [
        ((col("p") == "a") | (col("x") >= 25), None, 6),
        ((col("p") == "a") | (col("x") >= 25), col("x") >= 15, 5),
        ((col("p") == "absent") | (col("x") < 0), None, 0),
    ],
    ids=["mixed_or", "pushed_filter", "empty"],
)
def test_mixed_predicates(
    partitioned_data, scanned_groups, predicate, pushed_predicate, groups
):
    root, table = partitioned_data
    ds = _read_partitioned(root, table.schema)
    if pushed_predicate is not None:
        ds = ds.filter(expr=pushed_predicate)
        table = ArrowBlockAccessor(table).filter(pushed_predicate)
    expected = ArrowBlockAccessor(table).filter(predicate).to_pylist()
    actual = (
        ds.filter(expr=predicate)
        .map_batches(lambda batch: batch, batch_format="pyarrow")
        .take_all()
    )
    assert sorted(actual, key=lambda row: row["id"]) == expected
    assert len(scanned_groups()) == groups


@pytest.mark.parametrize(
    "directory,partition_value,predicate",
    [
        ("p=__NULL__", None, col("p").is_null() | (col("x") >= 25)),
        ("unkeyed", "b", (col("p") == "b") | (col("x") >= 25)),
    ],
    ids=["null_partition", "missing_key_uses_physical_column"],
)
def test_partition_values(
    partitioned_data, scanned_groups, directory, partition_value, predicate
):
    root, table = partitioned_data
    (root / "p=b").rename(root / directory)
    oracle = table.set_column(2, "p", pa.array(["a"] * 40 + [partition_value] * 40))
    expected = ArrowBlockAccessor(oracle).filter(predicate).to_pylist()

    actual = _read_partitioned(root, table.schema).filter(expr=predicate).take_all()
    assert sorted(actual, key=lambda row: row["id"]) == expected
    assert len(scanned_groups()) == 6


def test_synthesized_path_overrides_stored_column(tmp_path, scanned_groups):
    folder = tmp_path / "year=2024"
    folder.mkdir()
    file = folder / "data.parquet"
    table = pa.table({"id": [0, 1], "path": ["stored", "stored"]})
    pq.write_table(table, file, row_group_size=1)

    ds = ray.data.read_parquet(
        str(tmp_path),
        include_paths=True,
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year"]),
    )
    predicate = (col("path") == str(file)) | (col("year") == "1999")
    expected = [{"id": i, "path": str(file), "year": "2024"} for i in range(2)]
    assert (
        sorted(ds.filter(expr=predicate).take_all(), key=lambda row: row["id"])
        == expected
    )
    assert len(scanned_groups()) == 2


@pytest.mark.parametrize(
    "values,predicate,row_group_size,expected_ids,schema",
    [
        (pa.array([35.0, 40.0, float("nan")]), ~(col("x") >= 30.0), 3, [2], None),
        (pa.array([100, 1], pa.int8()), (col("x") + 100) > 120, 1, [0], None),
        (
            pa.array([datetime(2020, 1, 1, 12), datetime(2020, 1, 2)]),
            col("x") == date(2020, 1, 1),
            2,
            [0],
            pa.schema([("id", pa.int64()), ("x", pa.date32()), ("p", pa.string())]),
        ),
    ],
    ids=["nan_negation", "int8_arithmetic", "reader_cast"],
)
def test_residual_preserves_row_evaluation(
    tmp_path, scanned_groups, values, predicate, row_group_size, expected_ids, schema
):
    folder = tmp_path / "p=other"
    folder.mkdir()
    file = folder / "data.parquet"
    pq.write_table(
        pa.table({"id": range(len(values)), "x": values}),
        file,
        row_group_size=row_group_size,
    )
    rows = (
        ray.data.read_parquet(str(tmp_path), schema=schema)
        .filter(expr=(col("p") == "keep") | predicate)
        .take_all()
    )
    assert sorted(row["id"] for row in rows) == expected_ids
    assert scanned_groups() == {
        (str(file), i) for i in range(len(values) // row_group_size)
    }


@udf(return_dtype=DataType.from_arrow(pa.bool_()))
def y_above_7(y):
    # pyrefly: ignore[missing-attribute]  # PyArrow generates compute functions.
    return pc.greater(y, 7)


@pytest.mark.parametrize(
    "extra_predicate,include_paths,expected_ids",
    [
        (col("x") != 40.0, False, [13, 15, 17, 19]),
        (col("path") != "nope", True, list(range(12, 20))),
        # pyrefly: ignore[not-callable]  # udf returns a callable wrapper.
        (y_above_7(col("y")), False, [16, 17, 18, 19]),
    ],
    ids=["unsafe_float", "synthesized_path", "udf"],
)
def test_safe_conjunct_still_prunes(
    tmp_path, scanned_groups, extra_predicate, include_paths, expected_ids
):
    file = tmp_path / "p=other" / "data.parquet"
    file.parent.mkdir()
    pq.write_table(
        pa.table(
            {
                "id": range(20),
                "y": [i // 2 for i in range(20)],
                "x": [40.0, float("nan")] * 10,
            }
        ),
        file,
        row_group_size=2,
    )
    predicate = ((col("p") == "keep") | (col("y") > 5)) & extra_predicate
    rows = (
        ray.data.read_parquet(str(tmp_path), include_paths=include_paths)
        .filter(expr=predicate)
        .take_all()
    )
    assert sorted(row["id"] for row in rows) == expected_ids
    assert scanned_groups() == {(str(file), i) for i in range(6, 10)}


def test_unpartitioned_filter_prunes_different_integer_types(tmp_path, scanned_groups):
    # The last file differs from the first 16 files sampled for schema inference.
    for i, dtype in enumerate([pa.int64()] * 16 + [pa.int32()]):
        pq.write_table(
            pa.table({"x": pa.array(range(40), type=dtype)}),
            tmp_path / f"part-{i:02d}.parquet",
            row_group_size=10,
        )

    rows = (
        ray.data.read_parquet(str(tmp_path), partitioning=None)
        .filter(expr=col("x") >= 35)
        .take_all()
    )
    assert sorted(row["x"] for row in rows) == sorted(list(range(35, 40)) * 17)
    assert scanned_groups() == {
        (str(tmp_path / f"part-{i:02d}.parquet"), 3) for i in range(17)
    }


@pytest.mark.parametrize(
    "predicate",
    [
        pytest.param(random(seed=0) < 0, id="random"),
        pytest.param(uuid() == "not-a-uuid", id="uuid"),
    ],
)
def test_random_conjunct_keeps_read_pruning(tmp_path, scanned_groups, predicate):
    file = tmp_path / "data.parquet"
    pq.write_table(pa.table({"x": range(40)}), file, row_group_size=10)

    rows = (
        ray.data.read_parquet(str(file), partitioning=None)
        .filter(expr=(col("x") >= 35) & predicate)
        .take_all()
    )
    # These random predicates always reject, so a missing residual is observable.
    assert rows == []
    assert scanned_groups() == {(str(file), 3)}


def test_delta_mixed_filter_prunes_null_partition(
    tmp_path, scanned_groups, restore_data_context
):
    deltalake = pytest.importorskip("deltalake")
    restore_data_context._use_delta_datasource_v2 = True
    path = str(tmp_path / "table")
    deltalake.write_deltalake(
        path,
        pa.table(
            {
                "p": [None] * 25 + ["a"] * 25,
                "x": list(range(25)) + list(range(100, 125)),
            }
        ),
        partition_by=["p"],
        writer_properties=deltalake.WriterProperties(max_row_group_size=5),
    )

    rows = (
        ray.data.read_delta(path)
        .filter(expr=col("p").is_null() | (col("x") < 10))
        .take_all()
    )
    assert sorted(rows, key=lambda row: row["x"]) == [
        {"p": None, "x": x} for x in range(25)
    ]
    assert len(scanned_groups()) == 5


def test_uint64_partition_preserves_type(tmp_path, scanned_groups):
    file = tmp_path / f"p={2**63}" / "data.parquet"
    file.parent.mkdir()
    pq.write_table(pa.table({"x": [0, 1]}), file, row_group_size=1)

    rows = (
        ray.data.read_parquet(
            str(tmp_path), schema=pa.schema([("x", pa.int64()), ("p", pa.uint64())])
        )
        .filter(expr=col("p").is_null() | (col("x") >= 1))
        .take_all()
    )
    assert rows == [{"x": 1, "p": 2**63}]
    assert scanned_groups() == {(str(file), 1)}


def test_row_position_filter_keeps_rows(tmp_path, scanned_groups):
    file = tmp_path / "p=other" / "data.parquet"
    file.parent.mkdir()
    pq.write_table(pa.table({"y": range(10)}), file, row_group_size=1)
    predicate = ((col("p") == "keep") | (col("y") > 5)) & (
        monotonically_increasing_id() >= 6
    )
    # This small file fits in one read task, so IDs match the row positions.
    rows = ray.data.read_parquet(str(tmp_path)).filter(expr=predicate).take_all()
    assert sorted(row["y"] for row in rows) == [6, 7, 8, 9]
    assert scanned_groups() == {(str(file), i) for i in range(10)}


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
