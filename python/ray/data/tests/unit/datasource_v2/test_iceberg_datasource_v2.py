"""Ray-free unit tests for the Iceberg DataSourceV2 reader."""

import sys

import pyarrow as pa
import pytest

from ray.data.expressions import col


@pytest.fixture
def iceberg_reader_input():
    pytest.importorskip("pyiceberg")

    from pyiceberg import schema as pyi_schema, types as pyi_types
    from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
    from pyiceberg.partitioning import PartitionSpec
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import new_table_metadata
    from pyiceberg.table.sorting import SortOrder
    from pyiceberg.typedef import Record

    schema = pyi_schema.Schema(
        pyi_types.NestedField(1, "id", pyi_types.LongType(), required=False)
    )
    metadata = new_table_metadata(
        schema=schema,
        partition_spec=PartitionSpec(),
        sort_order=SortOrder(),
        location="memory://reader-limit",
    )
    tasks = [
        FileScanTask(
            DataFile.from_args(
                content=DataFileContent.DATA,
                file_path=f"memory://reader-limit/{i}.parquet",
                file_format=FileFormat.PARQUET,
                partition=Record(),
                record_count=2,
                file_size_in_bytes=16,
            )
        )
        for i in range(3)
    ]
    return schema, metadata, tasks


@pytest.mark.parametrize(
    "limit,expected_ids,expected_batches",
    [
        pytest.param(0, [], 0, id="zero"),
        pytest.param(1, [2], 2, id="partial-batch"),
        pytest.param(3, [2, 3, 4], 3, id="across-batches"),
    ],
)
def test_after_read_filter_limit_stops_fetching_batches(
    monkeypatch, iceberg_reader_input, limit, expected_ids, expected_batches
):
    """Stop fetching batches at the post-filter limit, without pushing it down."""
    from pyiceberg import expressions as pyi_expr
    from pyiceberg.io import pyarrow as pyi_pa_io

    from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_reader import (
        IcebergFileReader,
    )
    from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
        manifest_from_scan_tasks,
    )

    schema, metadata, tasks = iceberg_reader_input
    batches = {
        task.file.file_path: pa.record_batch({"id": [2 * i, 2 * i + 1]})
        for i, task in enumerate(tasks)
    }
    consumed_tasks = []

    class FakeArrowScan:
        def __init__(self, *, limit, **kwargs):
            assert limit is None, "Apply the limit after the after-read filter"

        def to_record_batches(self, scan_tasks):
            for task in scan_tasks:
                consumed_tasks.append(task.file.file_path)
                yield batches[task.file.file_path]

    monkeypatch.setattr(pyi_pa_io, "ArrowScan", FakeArrowScan)
    reader = IcebergFileReader(
        table_metadata=metadata,
        io=pyi_pa_io.PyArrowFileIO(),
        projected_schema=schema,
        row_filter=pyi_expr.AlwaysTrue(),
        after_read_filter=col("id") >= 2,
        limit=limit,
    )

    blocks = list(reader.read(manifest_from_scan_tasks(tasks)))

    assert [value for block in blocks for value in block["id"].to_pylist()] == (
        expected_ids
    )
    assert consumed_tasks == [task.file.file_path for task in tasks[:expected_batches]]


def test_metadata_count_satisfying_limit_does_not_scan_files(
    monkeypatch, iceberg_reader_input
):
    """Scan no remaining file when metadata counts already satisfy the limit."""
    from pyiceberg import expressions as pyi_expr
    from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO

    from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_reader import (
        IcebergFileReader,
    )
    from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
        manifest_from_scan_tasks,
    )

    schema, metadata, tasks = iceberg_reader_input

    def unexpected_scan(self, scan_tasks):
        pytest.fail("The limit was satisfied without scanning any data files")

    monkeypatch.setattr(ArrowScan, "to_record_batches", unexpected_scan)
    reader = IcebergFileReader(
        table_metadata=metadata,
        io=PyArrowFileIO(),
        projected_schema=schema,
        row_filter=pyi_expr.AlwaysTrue(),
        after_read_filter=col("id") >= 0,
        drop_all_columns=True,
        limit=1,
    )
    manifest = manifest_from_scan_tasks(tasks, fully_matched=[True, False, False])

    assert sum(block.num_rows for block in reader.read(manifest)) == 1


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
