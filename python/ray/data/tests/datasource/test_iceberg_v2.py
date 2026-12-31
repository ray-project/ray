"""End-to-end tests for the Iceberg DataSourceV2 reader."""

import json
import math
import os
import sys
import tempfile
import uuid
from fractions import Fraction
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import given, settings, strategies as st
from packaging.version import Version
from pyiceberg import (
    catalog as pyi_catalog,
    expressions as pyi_expr,
    schema as pyi_schema,
    types as pyi_types,
)
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io import FileIO
from pyiceberg.manifest import DataFile, FileFormat
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.table import FileScanTask, Table
from pyiceberg.table.snapshots import (
    TOTAL_EQUALITY_DELETES,
    TOTAL_POSITION_DELETES,
    TOTAL_RECORDS,
)

from ray.data import read_iceberg
from ray.data._internal.arrow_block import ArrowBlockAccessor
from ray.data._internal.datasource.parquet_datasource import (
    PARQUET_ENCODING_RATIO_ESTIMATE_DEFAULT,
)
from ray.data._internal.logical.operators import Filter
from ray.data._internal.logical.optimizers import LogicalOptimizer
from ray.data._internal.object_extensions.arrow import ArrowPythonObjectArray
from ray.data._internal.untrusted_unpickling import guard_iterator
from ray.data._internal.util import rows_same
from ray.data.expressions import col
from ray.data.tests.datasource.iceberg_test_utils import (
    _DB_NAME,
    _SERVER_SIDE_PLANNING_ON,
    _TABLE_NAME,
    _append_files,
    _assert_filter_placement,
    _requires_server_side_planning,
    _walk,
    clean_table as clean_table,
    empty_iceberg_table as empty_iceberg_table,
    fake_rest_catalog as fake_rest_catalog,
    iceberg_catalog as iceberg_catalog,
    iceberg_catalog_kwargs as iceberg_catalog_kwargs,
    min_max_catalog as min_max_catalog,
    nan_null_iceberg_table as nan_null_iceberg_table,
    pyiceberg_table as pyiceberg_table,
    widened_iceberg_table as widened_iceberg_table,
)

pytestmark = pytest.mark.usefixtures("pyiceberg_table")


def _nullable_floats(width: int) -> st.SearchStrategy:
    """Floats of ``width`` bits, often an edge (+-inf, +-0.0, +-largest), or None."""
    largest = float(np.finfo(np.float32 if width == 32 else np.float64).max)
    edges = [math.inf, -math.inf, 0.0, -0.0, largest, -largest]
    return st.none() | st.sampled_from(edges) | st.floats(width=width)


_COUNT_ROWS = 200


@pytest.fixture(scope="module")
def count_rows_table(tmp_path_factory):
    """One data file of ``_COUNT_ROWS`` rows. Yields ``(table, task)``."""
    warehouse = tmp_path_factory.mktemp("count_rows")
    catalog = SqlCatalog(
        "count_rows",
        uri=f"sqlite:///{warehouse}/catalog.db",
        warehouse=f"file://{warehouse}",
    )
    catalog.create_namespace("ns")
    table = catalog.create_table("ns.rows", schema=pa.schema([("x", pa.int64())]))
    table.append(pa.table({"x": pa.array(range(_COUNT_ROWS), pa.int64())}))
    (task,) = table.scan().plan_files()
    yield table, task


class _RecordingIO(FileIO):
    """A ``FileIO`` that records every path it opens."""

    def __init__(self, io: FileIO):
        super().__init__(properties=io.properties)
        self._io = io
        self.opened: List[str] = []

    def new_input(self, location: str):
        self.opened.append(location)
        return self._io.new_input(location)

    def new_output(self, location: str):
        return self._io.new_output(location)

    def delete(self, location) -> None:
        self._io.delete(location)


class TestIcebergDatasourceV2:
    """Tests for the V2-only machinery, which has no V1 counterpart.

    The parity tests above cover behavior shared with V1; these cover the three
    pieces V2 adds: the manifest that carries per-file Iceberg state from the
    listing task to the read tasks, the bin packing that decides how many read
    tasks there are, and the ``count()`` that takes a file's row count from
    that manifest instead of reading the file, when every row passes.
    """

    @staticmethod
    def _load_table(iceberg_catalog_kwargs: Dict[str, str]) -> Table:
        return pyi_catalog.load_catalog(**iceberg_catalog_kwargs).load_table(
            f"{_DB_NAME}.{_TABLE_NAME}"
        )

    @classmethod
    def _indexer(cls, iceberg_catalog_kwargs: Dict[str, str], reads_footers=False):
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_indexer import (  # noqa: E501
            IcebergFileIndexer,
        )

        table = cls._load_table(iceberg_catalog_kwargs)
        indexer = IcebergFileIndexer(
            table_metadata=table.metadata,
            io=table.io,
            scan_kwargs={},
            snapshot_id=None,
            row_filter=pyi_expr.AlwaysTrue(),
        )
        if not reads_footers:
            # Size files from Iceberg's metadata alone.
            def no_footer_sampling(*args: Any) -> None:
                return None

            indexer.__dict__["_sampled_bytes_per_row"] = no_footer_sampling
        return indexer

    @classmethod
    def _listed_chunks(
        cls, iceberg_catalog_kwargs: Dict[str, str], columns, reads_footers=True
    ):
        """Each listed file's ``FileChunk``, by path."""
        from ray.data._internal.datasource_v2.interfaces.file_manifest import (
            FileChunk,
        )

        return {
            path: FileChunk.from_metadata(metadata)
            for manifest in cls._indexer(
                iceberg_catalog_kwargs, reads_footers=reads_footers
            ).list_files(None, filesystem=None, projected_columns=columns)
            for path, metadata in zip(manifest.paths, manifest.file_chunk_metadatas)
        }

    def test_manifest_preserves_every_field_the_reader_uses(
        self, iceberg_catalog_kwargs
    ):
        """A manifest round trip must return each scan task field-for-field."""
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            manifest_from_scan_tasks,
            scan_tasks_from_manifest,
        )

        table = self._load_table(iceberg_catalog_kwargs)
        tasks = list(table.scan(row_filter="col_a >= 5").plan_files())
        assert tasks, "fixture table should plan at least one file"

        manifest = manifest_from_scan_tasks(tasks)
        assert len(manifest) == len(tasks)

        rebuilt = list(scan_tasks_from_manifest(manifest))
        assert len(rebuilt) == len(tasks)
        for original, copied in zip(tasks, rebuilt):
            assert copied.file.file_path == original.file.file_path
            assert copied.file.file_format == original.file.file_format
            assert copied.file.spec_id == original.file.spec_id
            assert copied.file.record_count == original.file.record_count
            assert copied.file.file_size_in_bytes == original.file.file_size_in_bytes
            assert copied.file.partition == original.file.partition
            assert copied.residual == original.residual
            assert copied.delete_files == original.delete_files

    def test_manifest_carries_delete_files(self, iceberg_catalog_kwargs):
        """Delete files attached to a task must survive the round trip.

        Built by hand rather than from the fixture: PyIceberg 0.11.1 deletes
        copy-on-write (it rewrites the data files), so no scan task it plans
        ever carries one -- yet a table written by an engine that deletes
        merge-on-read will, and dropping them would silently resurrect deleted
        rows.
        """
        from pyiceberg.manifest import DataFileContent, FileFormat

        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            manifest_from_scan_tasks,
            scan_tasks_from_manifest,
        )

        table = self._load_table(iceberg_catalog_kwargs)
        task = list(table.scan().plan_files())[0]
        delete_paths = [
            "s3://bucket/deletes/b.parquet",
            "s3://bucket/deletes/a.parquet",
        ]
        deletes = {
            DataFile.from_args(
                content=DataFileContent.POSITION_DELETES,
                file_path=path,
                file_format=FileFormat.PARQUET,
                partition=task.file.partition,
                record_count=1,
                file_size_in_bytes=1,
            )
            for path in delete_paths
        }
        with_deletes = FileScanTask(task.file, delete_files=deletes)

        (rebuilt,) = scan_tasks_from_manifest(manifest_from_scan_tasks([with_deletes]))
        assert {f.file_path for f in rebuilt.delete_files} == set(delete_paths)
        assert all(
            f.content == DataFileContent.POSITION_DELETES for f in rebuilt.delete_files
        )

    def test_rebuilt_scan_tasks_decode_identically(self, iceberg_catalog_kwargs):
        """The rebuilt tasks must read byte-for-byte what the originals do."""
        from pyiceberg.io.pyarrow import ArrowScan

        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            manifest_from_scan_tasks,
            scan_tasks_from_manifest,
        )

        table = self._load_table(iceberg_catalog_kwargs)
        scan = table.scan()
        tasks = list(scan.plan_files())
        rebuilt = list(scan_tasks_from_manifest(manifest_from_scan_tasks(tasks)))

        def read(scan_tasks):
            return ArrowScan(
                table_metadata=table.metadata,
                io=table.io,
                projected_schema=scan.projection(),
                row_filter=pyi_expr.AlwaysTrue(),
                case_sensitive=True,
            ).to_table(scan_tasks)

        assert read(rebuilt).equals(read(tasks))

    def test_reader_rejects_pickle_object_columns(
        self, iceberg_catalog_kwargs, monkeypatch, tmp_path
    ):
        """A decoded batch with a pickled-object column is rejected unread.

        The V2 counterpart of ``test_get_read_task_rejects_pickle_object_columns``.
        The marker file shows nothing was unpickled.
        """
        from pyiceberg.io import pyarrow as pyi_pa_io

        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_reader import (  # noqa: E501
            IcebergFileReader,
        )
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            manifest_from_scan_tasks,
        )

        marker = tmp_path / "exploit_marker"

        class Exploit:
            def __reduce__(self):
                return (os.system, (f"touch {marker}",))

        poisoned = pa.table(
            {
                "value": [1, 2],
                "evil": ArrowPythonObjectArray.from_objects([Exploit()] * 2),
            }
        )

        class FakeArrowScan:
            def __init__(self, **kwargs):
                pass

            def to_record_batches(self, tasks):
                yield from poisoned.to_batches()

        monkeypatch.setattr(pyi_pa_io, "ArrowScan", FakeArrowScan)

        table = self._load_table(iceberg_catalog_kwargs)
        manifest = manifest_from_scan_tasks(list(table.scan().plan_files())[:1])
        reader = IcebergFileReader(
            table_metadata=table.metadata,
            io=table.io,
            projected_schema=table.scan().projection(),
            row_filter=pyi_expr.AlwaysTrue(),
        )
        with pytest.raises(ValueError, match="arrow_pickled_object"):
            list(guard_iterator(lambda: reader.read(manifest)))
        assert not marker.exists()

    def test_listing_skips_excluded_read_units(self, iceberg_catalog_kwargs):
        """A file whose path is an excluded read unit id is not listed again."""
        indexer = self._indexer(iceberg_catalog_kwargs)
        listed = [
            path
            for manifest in indexer.list_files(None, filesystem=None)
            for path in manifest.paths.tolist()
        ]
        assert len(listed) > 1, "need more than one file to exclude one of them"

        remaining = [
            path
            for manifest in indexer.list_files(
                None, filesystem=None, excluded_read_unit_ids={listed[0]}
            )
            for path in manifest.paths.tolist()
        ]
        assert sorted(remaining) == sorted(listed[1:])

    @staticmethod
    def _rest_table(uri: str, **properties: str) -> Table:
        return pyi_catalog.load_catalog(
            "fake_rest", type="rest", uri=uri, **properties
        ).load_table(f"{_DB_NAME}.{_TABLE_NAME}")

    @_requires_server_side_planning
    def test_listing_lists_the_rest_catalogs_plan(self, fake_rest_catalog):
        """With server-side planning on, the listing task asks the server.

        The indexer goes through a pickle round trip, as on its way to the
        listing task, and the server gets the driver's snapshot and filter.
        """
        from pyiceberg.catalog.rest.scan_planning import PlanTableScanRequest
        from pyiceberg.expressions.parser import parse

        import ray.cloudpickle as cloudpickle
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_indexer import (  # noqa: E501
            IcebergFileIndexer,
            ServerSidePlanning,
        )

        table = self._rest_table(
            fake_rest_catalog.uri, token="secret-token", **_SERVER_SIDE_PLANNING_ON
        )
        server_side_planning = ServerSidePlanning.for_table(table)
        assert server_side_planning is not None
        assert "secret-token" not in repr(server_side_planning)
        snapshot_id = table.current_snapshot().snapshot_id
        row_filter = parse("col_a >= 0")
        indexer = cloudpickle.loads(
            cloudpickle.dumps(
                IcebergFileIndexer(
                    table_metadata=table.metadata,
                    io=table.io,
                    scan_kwargs={},
                    snapshot_id=snapshot_id,
                    row_filter=row_filter,
                    server_side_planning=server_side_planning,
                )
            )
        )
        fake_rest_catalog.requests.clear()

        listed = [
            path
            for manifest in indexer.list_files(None, filesystem=None)
            for path in manifest.paths.tolist()
        ]

        assert listed == [fake_rest_catalog.planned_path]
        plans = [
            PlanTableScanRequest.model_validate(body)
            for method, path, body in fake_rest_catalog.requests
            if method == "POST" and path.endswith("/plan")
        ]
        assert len(plans) == 1
        assert plans[0].snapshot_id == snapshot_id
        assert plans[0].filter == row_filter

    @_requires_server_side_planning
    def test_no_server_side_planning_unless_the_catalog_plans(
        self, iceberg_catalog_kwargs, fake_rest_catalog
    ):
        """Listing plans locally for a REST catalog with planning off, or a SQL one."""
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_indexer import (  # noqa: E501
            ServerSidePlanning,
        )

        rest_table = self._rest_table(fake_rest_catalog.uri)
        assert ServerSidePlanning.for_table(rest_table) is None
        assert (
            ServerSidePlanning.for_table(self._load_table(iceberg_catalog_kwargs))
            is None
        )

    @_requires_server_side_planning
    def test_count_matches_the_read_when_the_server_plans(
        self, fake_rest_catalog, restore_data_context
    ):
        """A filtered ``count()`` agrees with the read when the server plans.

        The fake server sends no residual, which PyIceberg reads as
        ``AlwaysTrue``.
        """
        restore_data_context.use_datasource_v2 = True
        path = fake_rest_catalog.planned_path.removeprefix("file://")
        values = sorted(
            pq.ParquetFile(path).read(columns=["col_a"])["col_a"].to_pylist()
        )
        row_filter = pyi_expr.GreaterThanOrEqual("col_a", values[len(values) // 2])

        def read():
            return read_iceberg(
                table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
                catalog_kwargs={
                    "name": "fake_rest",
                    "type": "rest",
                    "uri": fake_rest_catalog.uri,
                    **_SERVER_SIDE_PLANNING_ON,
                },
                row_filter=row_filter,
            )

        # A fresh Dataset each time: one that has been read counts its rows.
        assert read().count() == len(read().take_all())

    @pytest.mark.parametrize(
        "row_filter, day, every_row_matches",
        [
            ("ts >= '2026-11-02T12:00:00'", "2026-11-03", True),
            ("ts >= '2026-11-02T12:00:00'", "2026-11-02", False),
            ("ts != '2026-11-02T11:00:00'", "2026-11-02", False),
        ],
    )
    def test_server_planned_residual_comes_from_the_partition(
        self, row_filter, day, every_row_matches
    ):
        """A server-planned file's residual comes from its partition values.

        The REST spec sends a ``day(ts)`` value as a string, which PyIceberg
        compares as days since 1970.
        """
        from pyiceberg.expressions.parser import parse
        from pyiceberg.io import load_file_io
        from pyiceberg.manifest import DataFileContent
        from pyiceberg.table import DataScan
        from pyiceberg.table.metadata import new_table_metadata
        from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
        from pyiceberg.transforms import DayTransform
        from pyiceberg.typedef import Record

        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_indexer import (  # noqa: E501
            _residual_from_partition,
        )

        metadata = new_table_metadata(
            pyi_schema.Schema(
                pyi_types.NestedField(
                    1, "ts", pyi_types.TimestampType(), required=False
                )
            ),
            PartitionSpec(
                PartitionField(
                    source_id=1, field_id=1000, transform=DayTransform(), name="ts_day"
                )
            ),
            UNSORTED_SORT_ORDER,
            "file:///unused",
        )
        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path="file:///unused/f.parquet",
            file_format=FileFormat.PARQUET,
            partition=Record(day),
            record_count=1,
            file_size_in_bytes=1,
        )
        data_file.spec_id = metadata.default_spec_id
        scan = DataScan(
            table_metadata=metadata, io=load_file_io(), row_filter=parse(row_filter)
        )

        residual = _residual_from_partition(scan, FileScanTask(data_file))

        assert isinstance(residual, pyi_expr.AlwaysTrue) == every_row_matches

    def test_listing_sizes_files_by_the_columns_read(self, iceberg_catalog_kwargs):
        """Without footer reads, a file is its read columns' bytes times 5, as in V1."""

        def sizes(columns):
            return {
                path: chunk.size_bytes
                for path, chunk in self._listed_chunks(
                    iceberg_catalog_kwargs, columns, reads_footers=False
                ).items()
            }

        files = [
            task.file
            for task in self._load_table(iceberg_catalog_kwargs).scan().plan_files()
        ]
        assert sizes(["col_a"]) == {
            file.file_path: file.column_sizes[1]
            * PARQUET_ENCODING_RATIO_ESTIMATE_DEFAULT
            for file in files
        }
        assert sizes(None) == {
            file.file_path: sum(file.column_sizes.values())
            * PARQUET_ENCODING_RATIO_ESTIMATE_DEFAULT
            for file in files
        }

    def test_listing_sizes_parquet_files_from_their_footers(
        self, iceberg_catalog_kwargs, monkeypatch
    ):
        """A Parquet file is sized at its rows times the most decoded bytes per row
        among the sampled files, with the memory decoding takes."""
        from ray.data._internal.datasource_v2.formats.iceberg import (
            iceberg_footer_sizing,
        )

        monkeypatch.setattr(iceberg_footer_sizing, "_SAMPLED_FOOTERS", 100)
        chunks = self._listed_chunks(iceberg_catalog_kwargs, ["col_a"])
        assert chunks, "fixture table should plan at least one file"
        # A fixed-width column, so the footer estimate is exact.
        bytes_per_row = max(
            Fraction(
                pq.ParquetFile(path.removeprefix("file://"))
                .read(columns=["col_a"])
                .nbytes,
                chunk.num_rows,
            )
            for path, chunk in chunks.items()
        )
        for chunk in chunks.values():
            assert chunk.size_bytes == math.ceil(bytes_per_row * chunk.num_rows)
            assert chunk.peak_decoded_memory_bytes is not None
            assert chunk.peak_decoded_memory_bytes > chunk.size_bytes

    def test_listing_sizes_a_renamed_column_from_its_footer(
        self, iceberg_catalog_kwargs
    ):
        """A column the files store under an old name is found by its field id."""
        before = self._listed_chunks(iceberg_catalog_kwargs, ["col_b"])
        table = self._load_table(iceberg_catalog_kwargs)
        table.update_schema().rename_column("col_b", "col_b_renamed").commit()

        assert self._listed_chunks(iceberg_catalog_kwargs, ["col_b_renamed"]) == before

    def test_read_unit_requests_the_memory_its_files_take(self, iceberg_catalog_kwargs):
        """A packed read unit carries its files' summed decode memory to its task."""
        from ray.data._internal.datasource_v2.common.online_bin_packer import (
            OnlineBinPacker,
        )
        from ray.data._internal.datasource_v2.interfaces.file_manifest import (
            FileChunk,
        )
        from ray.data.block import CONSUMER_MEMORY_BYTES_METADATA_KEY

        manifests = list(
            self._indexer(iceberg_catalog_kwargs, reads_footers=True).list_files(
                None, filesystem=None, projected_columns=["col_a"]
            )
        )
        packer = OnlineBinPacker(max_bin_bytes=1 << 30)
        for manifest in manifests:
            packer.add_input(manifest)
        packer.finalize()
        (read_unit,) = [
            packer.next_partition() for _ in iter(packer.has_partition, False)
        ]

        metadata = read_unit.as_block().schema.metadata
        peak_decoded_memory = [
            FileChunk.from_metadata(chunk).peak_decoded_memory_bytes
            for manifest in manifests
            for chunk in manifest.file_chunk_metadatas
        ]
        assert all(value is not None for value in peak_decoded_memory)
        memory = sum(value for value in peak_decoded_memory if value is not None)
        assert int(metadata[CONSUMER_MEMORY_BYTES_METADATA_KEY]) == memory

    def test_select_columns_keeps_the_requested_order(
        self, iceberg_catalog_kwargs, restore_data_context
    ):
        """Rows come back in the order ``select_columns`` asked for.

        V1 reports this order in the schema but returns rows in table order.
        """
        restore_data_context.use_datasource_v2 = True

        ds = read_iceberg(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        ).select_columns(["col_c", "col_a"])

        assert ds.schema().names == ["col_c", "col_a"]
        assert list(ds.take(1)[0]) == ["col_c", "col_a"]

    def test_planning_samples_no_file(
        self, iceberg_catalog_kwargs, monkeypatch, restore_data_context
    ):
        """Plan time must not open -- or even list -- a single data file.

        ``schema_needs_file_sample = False`` is what buys this: the catalog
        already names every column, so ``_read_datasource_v2`` skips
        ``sample_files`` outright. ``test_read_table_with_no_data_files``
        covers the *consequence* (a table with no files still plans); this
        covers the *mechanism*, by making any sampling attempt fail loudly
        instead of merely being unnecessary.

        ``sample_files`` is imported inside ``_read_datasource_v2``, so the
        patch has to land on the module that defines it.
        """
        from ray.data._internal.datasource_v2.common import listing_utils

        restore_data_context.use_datasource_v2 = True

        def explode(*args, **kwargs):
            raise AssertionError("plan time sampled a file")

        monkeypatch.setattr(listing_utils, "sample_files", explode)

        ds = read_iceberg(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        )
        # ``schema()`` is what forces plan-time inference, so if anything were
        # going to sample, it would happen here.
        assert ds.schema().names == ["col_a", "col_b", "col_c"]

    def test_schema_hooks_accept_a_missing_sample(self, iceberg_catalog_kwargs):
        """The two ``Optional[FileManifest]`` hooks, called the way the planner
        calls them for this source.

        Passing ``None`` explicitly pins both halves of the no-sample contract:
        the schema really does come from the catalog, and Iceberg claims no
        path-derived partitioning. The second matters because Iceberg
        partitioning is hidden behind transforms -- ``col_c`` is an identity
        partition here, but a ``day(ts)`` column would leave a path component
        that is not a column value at all, so there is nothing a path parser
        should be handed.
        """
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_datasource_v2 import (  # noqa: E501
            IcebergDatasourceV2,
        )

        datasource = IcebergDatasourceV2(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        )

        assert datasource.schema_needs_file_sample is False
        assert datasource.infer_schema(None).names == ["col_a", "col_b", "col_c"]
        assert datasource.resolve_partitioning(None) is None

    def test_count_opens_no_file_whose_rows_all_match(
        self, iceberg_catalog_kwargs, restore_data_context, clean_table
    ):
        """``count()`` sums ``record_count`` for files every row of which passes.

        Their data files are gone, so opening one would fail the count.
        """
        _, table = clean_table
        _append_files(table, [{"col_a": 1, "col_c": 1}, {"col_a": 2, "col_c": 1}])
        _append_files(table, [{"col_a": 3, "col_c": 2}])
        for task in table.scan().plan_files():
            os.remove(task.file.file_path.removeprefix("file://"))
        restore_data_context.use_datasource_v2 = True

        ds = read_iceberg(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        ).filter(expr=col("col_c") == 1)

        assert ds.count() == 2

    @pytest.mark.parametrize(
        "predicate,free",
        [
            (col("col_c") == 3, True),
            (col("col_a") < 50, False),
            (col("col_b") == "a", False),
        ],
        ids=["partition_column", "data_column", "unprojected_data_column"],
    )
    def test_count_under_a_filter(
        self, iceberg_catalog_kwargs, restore_data_context, predicate, free
    ):
        """A filtered ``count()`` agrees with the read.

        Iceberg plans a residual per file, the part of the filter the file's
        partition values don't already satisfy, so a filter on the partition
        column leaves every listed file countable from its ``record_count``.
        Files with a data-column residual are decoded instead.
        """
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            scan_tasks_from_manifest,
        )

        restore_data_context.use_datasource_v2 = True
        ds = read_iceberg(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        ).filter(expr=predicate)

        # ``count()`` first, on a fresh ``Dataset``: a materialized one answers
        # from the blocks it already holds.
        counted = ds.count()
        expected = len(ds.take_all())
        assert expected > 0, "predicate must match something to be a real test"
        assert counted == expected

        # The count was free exactly when every file's residual is ``AlwaysTrue``.
        residuals = [
            isinstance(task.residual, pyi_expr.AlwaysTrue)
            for manifest in self._indexer(iceberg_catalog_kwargs).list_files(
                None, filesystem=None, predicate=predicate
            )
            for task in scan_tasks_from_manifest(manifest)
        ]
        assert residuals and all(residuals) == free

    def test_count_under_a_limit(self, iceberg_catalog_kwargs, restore_data_context):
        """A limit caps the rows taken from ``record_count`` too."""
        restore_data_context.use_datasource_v2 = True
        ds = read_iceberg(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        ).limit(7)

        assert ds.count() == 7

    @pytest.mark.parametrize(
        "row_filter",
        [
            pyi_expr.NotEqualTo("col_c", 3),
            pyi_expr.Not(pyi_expr.EqualTo("col_c", 3)),
        ],
        ids=["not_equal", "not_of_equal"],
    )
    def test_count_agrees_with_the_read_on_a_null_partition(
        self, iceberg_catalog_kwargs, restore_data_context, clean_table, row_filter
    ):
        """``count()`` doesn't take ``record_count`` for a null partition under ``!=``.

        Iceberg gives that file an ``AlwaysTrue`` residual, but ``ArrowScan``
        drops its row, since ``null != 3`` is null in PyArrow.
        """
        _, table = clean_table
        _append_files(
            table,
            [
                {"col_a": 1, "col_b": "a", "col_c": 3},
                {"col_a": 2, "col_b": "b", "col_c": None},
                {"col_a": 3, "col_b": "c", "col_c": 4},
            ],
        )
        restore_data_context.use_datasource_v2 = True

        def read():
            return read_iceberg(
                table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
                catalog_kwargs=iceberg_catalog_kwargs.copy(),
                row_filter=row_filter,
            )

        assert len(read().take_all()) == 1
        assert read().count() == 1

    def test_count_takes_record_count_when_bounds_prove_the_filter(
        self, iceberg_catalog_kwargs, restore_data_context, clean_table
    ):
        """A data-column filter that a file's bounds prove marks it ``fully_matched``.

        Only the file whose every ``col_a`` passes is counted from metadata;
        one that straddles the filter, or holds a null, is decoded.
        """
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            scan_tasks_from_manifest,
        )
        from ray.data._internal.datasource_v2.interfaces.file_manifest import (
            FileChunk,
        )

        _, table = clean_table
        _append_files(table, [{"col_a": 1, "col_c": 1}, {"col_a": 2, "col_c": 1}])
        _append_files(table, [{"col_a": 5, "col_c": 2}, {"col_a": 6, "col_c": 2}])
        _append_files(table, [{"col_a": None, "col_c": 3}, {"col_a": 7, "col_c": 3}])
        restore_data_context.use_datasource_v2 = True
        predicate = col("col_a") >= 2

        matched_partitions = []
        for manifest in self._indexer(iceberg_catalog_kwargs).list_files(
            None, filesystem=None, predicate=predicate
        ):
            tasks = scan_tasks_from_manifest(manifest)
            for task, chunk in zip(tasks, manifest.file_chunk_metadatas):
                if FileChunk.from_metadata(chunk).fully_matched:
                    matched_partitions.append(task.file.partition[0])
        assert matched_partitions == [2]

        def read():
            return read_iceberg(
                table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
                catalog_kwargs=iceberg_catalog_kwargs.copy(),
            ).filter(expr=predicate)

        assert read().count() == len(read().take_all()) == 4

    @pytest.mark.parametrize(
        "row_filter,overrides,expected",
        [
            (pyi_expr.GreaterThanOrEqual("x", 2), {}, True),
            (pyi_expr.GreaterThanOrEqual("x", 3), {}, False),
            (pyi_expr.GreaterThanOrEqual("x", 2), {"null_value_counts": {1: 1}}, False),
            (pyi_expr.GreaterThanOrEqual("x", 2), {"null_value_counts": {}}, False),
            (pyi_expr.GreaterThanOrEqual("f", 1.0), {}, True),
            (pyi_expr.GreaterThanOrEqual("f", 1.0), {"nan_value_counts": {}}, False),
            (pyi_expr.NotEqualTo("x", 1), {}, False),
            (pyi_expr.NotEqualTo("x", 1), {"residual": pyi_expr.AlwaysTrue()}, False),
            (pyi_expr.EqualTo("x", 9), {"residual": pyi_expr.AlwaysTrue()}, True),
            (pyi_expr.GreaterThanOrEqual("x", 2), {"delete_files": {"d"}}, False),
            (pyi_expr.GreaterThanOrEqual("x", 2), {"filters_after_read": True}, False),
        ],
        ids=[
            "bounds_prove",
            "bounds_straddle",
            "null_in_column",
            "no_null_count",
            "float_with_nan_count",
            "float_without_nan_count",
            "not_equal",
            "not_equal_with_true_residual",
            "true_residual",
            "delete_files",
            "after_read_filter",
        ],
    )
    def test_every_row_matches(self, row_filter, overrides, expected):
        """``RowMatchCheck`` proves a file only when nothing could drop a row.

        ``!=`` fails closed even when PyIceberg's strict evaluator, or an
        ``AlwaysTrue`` residual, says every row matches: Iceberg treats
        ``null != 1`` as true and PyArrow drops the row.
        """
        from pyiceberg.conversions import to_bytes

        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_row_match import (  # noqa: E501
            RowMatchCheck,
        )

        long_type, double_type = pyi_types.LongType(), pyi_types.DoubleType()
        schema = pyi_schema.Schema(
            pyi_types.NestedField(1, "x", long_type, required=False),
            pyi_types.NestedField(2, "f", double_type, required=False),
        )
        data_file = SimpleNamespace(
            file_path="data.parquet",
            record_count=4,
            value_counts={1: 4, 2: 4},
            null_value_counts=overrides.get("null_value_counts", {1: 0, 2: 0}),
            nan_value_counts=overrides.get("nan_value_counts", {2: 0}),
            lower_bounds={1: to_bytes(long_type, 2), 2: to_bytes(double_type, 1.0)},
            upper_bounds={1: to_bytes(long_type, 5), 2: to_bytes(double_type, 3.0)},
        )
        task = SimpleNamespace(
            file=data_file,
            residual=overrides.get("residual", row_filter),
            delete_files=overrides.get("delete_files", set()),
        )
        check = RowMatchCheck(
            schema=schema,
            row_filter=row_filter,
            case_sensitive=True,
            filters_after_read=overrides.get("filters_after_read", False),
        )

        assert check.every_row_matches(task) == expected

    @pytest.mark.parametrize(
        "predicate,expected_files",
        [(None, 2), (col("col_a").is_in([1, 3, 5]), 3)],
        ids=["no_filter", "filter_no_file_proves"],
    )
    def test_listing_stops_at_the_limit(
        self,
        iceberg_catalog_kwargs,
        restore_data_context,
        clean_table,
        predicate,
        expected_files,
    ):
        """Listing stops once ``fully_matched`` files hold the limit's rows.

        No file's bounds prove ``is_in([1, 3, 5])``, so every file is listed.
        """
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            scan_tasks_from_manifest,
        )
        from ray.data._internal.logical.operators.read_operator import ListFiles

        _, table = clean_table
        for value in (1, 3, 5):
            _append_files(
                table,
                [
                    {"col_a": value, "col_c": value},
                    {"col_a": value + 1, "col_c": value},
                ],
            )
        restore_data_context.use_datasource_v2 = True

        listed = [
            task
            for manifest in self._indexer(iceberg_catalog_kwargs).list_files(
                None, filesystem=None, predicate=predicate, limit=3
            )
            for task in scan_tasks_from_manifest(manifest)
        ]
        assert len(listed) == expected_files

        ds = read_iceberg(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        )
        if predicate is not None:
            ds = ds.filter(expr=predicate)
        ds = ds.limit(3)
        plan = LogicalOptimizer().optimize(ds._logical_plan)
        (list_files,) = [op for op in _walk(plan.dag) if isinstance(op, ListFiles)]
        assert list_files.limit == 3
        assert len(ds.take_all()) == 3

    def test_file_without_its_partition_column(
        self, iceberg_catalog_kwargs, restore_data_context, clean_table, tmp_path
    ):
        """A file lacking its identity-partition column filters on the partition value.

        A table migrated from Hive keeps that value only in the partition, and
        PyIceberg fills the column from it only when the column is read.
        """
        from pyiceberg.manifest import DataFileContent
        from pyiceberg.typedef import Record

        _, table = clean_table
        path = tmp_path / "part-0.parquet"
        pq.write_table(
            pa.table(
                {"col_a": [1, 2, 3], "col_b": ["x", "y", "z"]},
                schema=pa.schema(
                    [
                        pa.field(
                            "col_a", pa.int32(), metadata={"PARQUET:field_id": "1"}
                        ),
                        pa.field(
                            "col_b", pa.string(), metadata={"PARQUET:field_id": "2"}
                        ),
                    ]
                ),
            ),
            path,
        )
        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=f"file://{path}",
            file_format=FileFormat.PARQUET,
            partition=Record(2),
            record_count=3,
            file_size_in_bytes=path.stat().st_size,
        )
        data_file.spec_id = table.metadata.default_spec_id
        with table.transaction() as tx:
            with tx.update_snapshot().fast_append() as append:
                append.append_data_file(data_file)
        restore_data_context.use_datasource_v2 = True

        def read(row_filter):
            return read_iceberg(
                table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
                catalog_kwargs=iceberg_catalog_kwargs.copy(),
                row_filter=row_filter,
            )

        on_partition = pyi_expr.EqualTo("col_c", 2)
        both = pyi_expr.And(on_partition, pyi_expr.GreaterThan("col_a", 1))
        assert read(both).count() == 2
        rows = read(on_partition).select_columns(["col_a"]).take_all()
        assert sorted(row["col_a"] for row in rows) == [1, 2, 3]
        assert all(set(row) == {"col_a"} for row in rows)

    def test_count_subtracts_deleted_rows(self, iceberg_catalog_kwargs, tmp_path):
        """A read of no columns applies a file's delete files.

        ``record_count`` counts rows the file holds, including ones a delete
        file removes, so the listing never marks such a file ``fully_matched``
        and the reader subtracts the positions its delete files name.
        """
        from pyiceberg.manifest import DataFileContent

        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_reader import (  # noqa: E501
            IcebergFileReader,
        )
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            manifest_from_scan_tasks,
            scan_tasks_from_manifest,
        )
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
            _get_empty_projection_schema,
        )

        table = self._load_table(iceberg_catalog_kwargs)
        task = list(table.scan().plan_files())[0]
        reader = IcebergFileReader(
            table_metadata=table.metadata,
            io=table.io,
            projected_schema=_get_empty_projection_schema(),
            row_filter=pyi_expr.AlwaysTrue(),
            drop_all_columns=True,
        )

        def count(scan_task) -> int:
            manifest = manifest_from_scan_tasks([scan_task])
            return sum(block.num_rows for block in reader.read(manifest))

        clean_count = count(task)
        assert clean_count == task.file.record_count

        deleted_positions = [0, 2]
        delete_path = tmp_path / "count-pos-deletes.parquet"
        pq.write_table(
            pa.table(
                {
                    "file_path": pa.array(
                        [task.file.file_path] * len(deleted_positions), pa.string()
                    ),
                    "pos": pa.array(deleted_positions, pa.int64()),
                }
            ),
            delete_path,
        )
        delete_file = DataFile.from_args(
            content=DataFileContent.POSITION_DELETES,
            file_path=f"file://{delete_path}",
            file_format=FileFormat.PARQUET,
            partition=task.file.partition,
            record_count=len(deleted_positions),
            file_size_in_bytes=delete_path.stat().st_size,
        )
        dirty = FileScanTask(task.file, delete_files={delete_file})

        assert count(dirty) == clean_count - len(deleted_positions)
        # The carried task still has the pre-delete number, so the subtraction
        # is the reader's doing, not the encoder's.
        (carried,) = scan_tasks_from_manifest(manifest_from_scan_tasks([dirty]))
        assert carried.file.record_count == clean_count

    @pytest.mark.parametrize(
        "row_filter",
        [
            pyi_expr.NotEqualTo("col_c", 3),
            pyi_expr.Not(pyi_expr.EqualTo("col_c", 3)),
        ],
        ids=["not_equal", "not_of_equal"],
    )
    def test_count_from_deletes_agrees_with_the_read_on_a_null_partition(
        self, clean_table, tmp_path, row_filter
    ):
        """``count()`` doesn't count a null partition's file from its deletes under ``!=``.

        Iceberg gives that file an ``AlwaysTrue`` residual, but ``ArrowScan``
        drops its rows, since ``null != 3`` is null in PyArrow.
        """
        from pyiceberg.io.pyarrow import ArrowScan
        from pyiceberg.manifest import DataFileContent

        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_reader import (  # noqa: E501
            IcebergFileReader,
        )
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            manifest_from_scan_tasks,
        )
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
            _get_empty_projection_schema,
        )

        _, table = clean_table
        _append_files(
            table,
            [
                {"col_a": 1, "col_b": "a", "col_c": None},
                {"col_a": 2, "col_b": "b", "col_c": None},
            ],
        )
        (task,) = table.scan(row_filter=row_filter).plan_files()
        delete_path = tmp_path / "null-partition-pos-deletes.parquet"
        pq.write_table(
            pa.table(
                {
                    "file_path": pa.array([task.file.file_path], pa.string()),
                    "pos": pa.array([0], pa.int64()),
                }
            ),
            delete_path,
        )
        delete_file = DataFile.from_args(
            content=DataFileContent.POSITION_DELETES,
            file_path=f"file://{delete_path}",
            file_format=FileFormat.PARQUET,
            partition=task.file.partition,
            record_count=1,
            file_size_in_bytes=delete_path.stat().st_size,
        )
        dirty = FileScanTask(
            task.file, delete_files={delete_file}, residual=task.residual
        )
        reader = IcebergFileReader(
            table_metadata=table.metadata,
            io=table.io,
            projected_schema=_get_empty_projection_schema(),
            row_filter=row_filter,
            drop_all_columns=True,
        )

        manifest = manifest_from_scan_tasks([dirty])
        count = sum(block.num_rows for block in reader.read(manifest))
        read = ArrowScan(table.metadata, table.io, table.schema(), row_filter)
        assert count == read.to_table([dirty]).num_rows == 0

    @pytest.mark.parametrize("one_file_per_call", [True, False])
    @pytest.mark.parametrize(
        "predicate",
        [
            ~(col("f") < 1.0),
            col("f") != 0.1,
            (col("f") > 0.15) & ~(col("f") < 1.0),
            ~col("x").is_in([1]),
            (~col("x").is_in([1])).alias("keep"),
            col("x").not_in([1]),
        ],
        ids=[
            "not_less_than",
            "not_equal",
            "mixed",
            "not_is_in",
            "aliased_not_is_in",
            "not_in",
        ],
    )
    def test_pushed_filter_keeps_nan_and_null_rows(
        self,
        iceberg_catalog_kwargs,
        restore_data_context,
        nan_null_iceberg_table,
        predicate,
        one_file_per_call,
    ):
        """A pushed filter returns exactly the rows Ray's own filter keeps.

        Ray keeps the NaN row for ``~(f < 1.0)`` and ``f != 0.1``, and the null
        row for ``~x.is_in([1])``, aliased or not; file bounds, row-group
        statistics and PyIceberg's one-value ``NotIn`` would each drop it.
        """
        identifier, full_table = nan_null_iceberg_table
        restore_data_context.use_datasource_v2 = True
        restore_data_context.iceberg_config.read_file_tasks_sequentially = (
            one_file_per_call
        )
        ds = read_iceberg(
            table_identifier=identifier, catalog_kwargs=iceberg_catalog_kwargs.copy()
        ).filter(expr=predicate)

        _assert_filter_placement(LogicalOptimizer().optimize(ds._logical_plan))
        expected = ArrowBlockAccessor(full_table).filter(predicate).to_pandas()
        assert len(expected) > 0
        assert rows_same(ds.to_pandas(), expected)
        assert ds.count() == len(expected)

    @pytest.mark.parametrize(
        "predicate",
        [
            col("i") < 2**40,
            (col("i") < 2**40).alias("keep"),
            col("i").alias("j") < 2**40,
            col("w") != 2**40,
            col("i").not_in([float("nan")]),
            col("i").is_in([0, 0.0]),
        ],
        ids=[
            "literal_out_of_range",
            "aliased_filter",
            "aliased_column",
            "widened_column",
            "not_in_nan",
            "mixed_in_list",
        ],
    )
    def test_filter_literal_pyiceberg_binds_differently(
        self,
        iceberg_catalog_kwargs,
        restore_data_context,
        widened_iceberg_table,
        predicate,
    ):
        """A literal PyIceberg binds unlike Ray still gives Ray's rows and count.

        PyIceberg turns ``i < 2**40`` on an ``int`` into always-true, which keeps
        the null row, keeps the old file's null row for ``w != 2**40``, and has
        no literal for NaN or for ``0.0`` on an ``int``. An alias on the filter
        or on its column changes none of this.
        """
        identifier, full_table = widened_iceberg_table
        restore_data_context.use_datasource_v2 = True
        ds = read_iceberg(
            table_identifier=identifier, catalog_kwargs=iceberg_catalog_kwargs.copy()
        ).filter(expr=predicate)

        expected = ArrowBlockAccessor(full_table).filter(predicate).to_pandas()
        assert len(expected) > 0
        assert rows_same(ds.to_pandas(), expected)
        assert ds.count() == len(expected)

    def test_after_read_filter_columns_are_dropped(
        self, iceberg_catalog_kwargs, restore_data_context, nan_null_iceberg_table
    ):
        """A column read only for the after-read filter isn't returned."""
        identifier, full_table = nan_null_iceberg_table
        restore_data_context.use_datasource_v2 = True
        predicate = ~(col("f") < 1.0)
        ds = (
            read_iceberg(
                table_identifier=identifier,
                catalog_kwargs=iceberg_catalog_kwargs.copy(),
            )
            .filter(expr=predicate)
            .select_columns(["x"])
        )

        expected = ArrowBlockAccessor(full_table).filter(predicate).to_pandas()
        assert rows_same(ds.to_pandas(), expected[["x"]])
        assert ds.schema().names == ["x"]

    def test_after_read_filter_stops_at_the_limit(
        self, iceberg_catalog_kwargs, restore_data_context, nan_null_iceberg_table
    ):
        """The limit counts rows after the after-read filter, not before."""
        identifier, _ = nan_null_iceberg_table
        restore_data_context.use_datasource_v2 = True
        ds = (
            read_iceberg(
                table_identifier=identifier,
                catalog_kwargs=iceberg_catalog_kwargs.copy(),
            )
            .filter(expr=col("f") != 0.1)
            .limit(2)
        )

        rows = ds.take_all()
        assert len(rows) == 2
        assert all(row["f"] != 0.1 for row in rows)

    def test_filter_that_does_not_bind_stays_above_the_read(
        self, iceberg_catalog_kwargs, restore_data_context
    ):
        """``col_a >= 1.5`` on an ``int`` column fails Iceberg's bind, so Ray keeps it."""
        restore_data_context.use_datasource_v2 = True
        predicate = (col("col_c") >= 3) & (col("col_a") >= 1.5)
        ds = read_iceberg(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        ).filter(expr=predicate)

        optimized_plan = LogicalOptimizer().optimize(ds._logical_plan)
        (filter_op,) = [
            op for op in _walk(optimized_plan.dag) if isinstance(op, Filter)
        ]
        assert filter_op.predicate_expr is not None
        assert filter_op.predicate_expr.structurally_equals(col("col_a") >= 1.5)
        expected = self._load_table(iceberg_catalog_kwargs).scan().to_pandas()
        expected = expected[(expected["col_c"] >= 3) & (expected["col_a"] >= 1.5)]
        assert len(expected) > 0
        assert rows_same(ds.to_pandas(), expected)

    def test_count_is_answered_from_the_snapshot_summary(
        self, iceberg_catalog_kwargs, restore_data_context
    ):
        """``count()`` reads the snapshot's ``total-records`` and runs no task."""
        restore_data_context.use_datasource_v2 = True
        table = self._load_table(iceberg_catalog_kwargs)
        expected = len(table.scan().to_arrow())
        assert table.current_snapshot().summary[TOTAL_RECORDS] == str(expected)
        ds = read_iceberg(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        )

        assert ds._meta_count() == expected
        assert ds.count() == expected
        assert ds.select_columns(["col_a"])._meta_count() == expected

    @pytest.mark.parametrize(
        "make_dataset",
        [
            lambda read: read().filter(expr=col("col_c") >= 3),
            lambda read: read(row_filter="col_c >= 3"),
        ],
        ids=["filter", "row_filter"],
    )
    def test_snapshot_count_declines_under_a_filter(
        self, iceberg_catalog_kwargs, restore_data_context, make_dataset
    ):
        """The summary counts the whole snapshot, so a filter declines it."""
        restore_data_context.use_datasource_v2 = True

        def read(**kwargs):
            return read_iceberg(
                table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
                catalog_kwargs=iceberg_catalog_kwargs.copy(),
                **kwargs,
            )

        ds = make_dataset(read)
        assert ds._meta_count() is None
        expected = len(
            self._load_table(iceberg_catalog_kwargs)
            .scan(row_filter=pyi_expr.GreaterThanOrEqual("col_c", 3))
            .to_arrow()
        )
        assert expected > 0
        assert ds.count() == expected

    def test_snapshot_count_declines_under_a_limit(
        self, iceberg_catalog_kwargs, restore_data_context
    ):
        """A scanner holding a limit doesn't report the snapshot's count."""
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_scanner import (
            IcebergScanner,
        )
        from ray.data._internal.logical.operators.read_operator import ReadFiles

        restore_data_context.use_datasource_v2 = True
        ds = read_iceberg(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        )
        (read_files,) = [
            op for op in _walk(ds._logical_plan.dag) if isinstance(op, ReadFiles)
        ]
        assert isinstance(read_files.scanner, IcebergScanner)
        assert read_files.scanner.exact_row_count() is not None
        assert read_files.scanner.push_limit(7).exact_row_count() is None
        assert ds.limit(7).count() == 7

    @pytest.mark.parametrize(
        "overrides",
        [
            {TOTAL_RECORDS: None},
            {TOTAL_POSITION_DELETES: None},
            {TOTAL_EQUALITY_DELETES: None},
            {TOTAL_POSITION_DELETES: "3"},
            {TOTAL_EQUALITY_DELETES: "3"},
            {TOTAL_RECORDS: "not a number"},
        ],
        ids=[
            "no_records",
            "no_position_deletes",
            "no_equality_deletes",
            "position_deletes",
            "equality_deletes",
            "not_a_number",
        ],
    )
    def test_snapshot_count_declines_an_incomplete_summary(
        self, iceberg_catalog_kwargs, overrides
    ):
        """A missing key, a delete, or a non-number in the summary declines."""
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_datasource_v2 import (  # noqa: E501
            IcebergDatasourceV2,
        )

        datasource = IcebergDatasourceV2(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        )
        assert datasource._snapshot_row_count() is not None
        snapshot_id = datasource.snapshot_id
        assert snapshot_id is not None
        snapshot = datasource.table.snapshot_by_id(snapshot_id)
        assert snapshot is not None and snapshot.summary is not None
        # The datasource's own loaded copy of the metadata; the catalog's is untouched.
        for key, value in overrides.items():
            if value is None:
                snapshot.summary._additional_properties.pop(key)
            else:
                snapshot.summary[key] = value
        assert datasource._snapshot_row_count() is None

    def test_snapshot_count_of_a_table_with_no_snapshot(
        self, iceberg_catalog_kwargs, empty_iceberg_table
    ):
        """A table nothing was written to counts zero."""
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_datasource_v2 import (  # noqa: E501
            IcebergDatasourceV2,
        )

        datasource = IcebergDatasourceV2(
            table_identifier=empty_iceberg_table,
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        )
        assert datasource.snapshot_id is None
        assert datasource._snapshot_row_count() == 0

    @staticmethod
    def _min_max_columns(ds) -> Tuple[str, ...]:
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_scanner import (
            IcebergScanner,
        )
        from ray.data._internal.logical.operators.read_operator import ReadFiles

        plan = LogicalOptimizer().optimize(ds._logical_plan)
        (read_files,) = [op for op in _walk(plan.dag) if isinstance(op, ReadFiles)]
        assert isinstance(read_files.scanner, IcebergScanner)
        return read_files.scanner.min_max_columns

    def test_min_max_answered_from_bounds(self, tmp_path, restore_data_context):
        """A global ``min()``/``max()`` opens no file whose bounds give it."""
        import datetime

        from ray.data.aggregate import Max, Min

        catalog_kwargs = {
            "name": "bounds",
            "type": "sql",
            "uri": f"sqlite:///{tmp_path}/catalog.db",
            "warehouse": f"file://{tmp_path}",
        }
        catalog = pyi_catalog.load_catalog(**catalog_kwargs)
        catalog.create_namespace("db")
        data = pa.table(
            {
                "i": pa.array([3, None, -1], pa.int64()),
                "b": [True, None, False],
                "d": [datetime.date(2024, 1, 3), None, datetime.date(2024, 1, 1)],
                "ts": pa.array([5, None, 1], pa.timestamp("us")),
                # All null, so it has no bounds; its null count answers it.
                "n": pa.array([None, None, None], pa.int32()),
                # PyIceberg writes no NaN counts, so this column is read.
                "f": [0.5, None, 2.0],
            }
        )
        table = catalog.create_table("db.t", schema=data.schema)
        table.append(data)
        table.append(data.slice(2))
        restore_data_context.use_datasource_v2 = True
        ds = read_iceberg(table_identifier="db.t", catalog_kwargs=catalog_kwargs)
        bounded = ["i", "b", "d", "ts", "n"]
        aggs = [
            agg
            for name in bounded
            for agg in (
                Min(name),
                Max(name),
                Min(name, ignore_nulls=False, alias_name=f"min_{name}_with_nulls"),
            )
        ]
        expected = ds.materialize().aggregate(*aggs)
        assert self._min_max_columns(ds.groupby(None).aggregate(*aggs)) == tuple(
            bounded
        )

        # Break every data file's pages but keep its footer.
        for task in table.scan().plan_files():
            path = task.file.file_path[len("file://") :]
            metadata = pq.read_metadata(path)
            with open(path, "rb") as f:
                raw = bytearray(f.read())
            for row_group in range(metadata.num_row_groups):
                for column in range(metadata.num_columns):
                    chunk = metadata.row_group(row_group).column(column)
                    for offset in (
                        chunk.dictionary_page_offset,
                        chunk.data_page_offset,
                    ):
                        if offset:
                            raw[offset : offset + 8] = b"\xff" * 8
            with open(path, "wb") as f:
                f.write(raw)

        with pytest.raises(Exception):
            ds.sum("i")
        with pytest.raises(Exception):
            ds.max("f")
        assert ds.aggregate(*aggs) == expected

    @staticmethod
    def _position_delete_file(path, rows) -> DataFile:
        """Write ``(data file path, position)`` rows as a position delete file."""
        from pyiceberg.manifest import DataFileContent

        rows = sorted(rows)
        pq.write_table(
            pa.table(
                {
                    "file_path": pa.array([row[0] for row in rows], pa.string()),
                    "pos": pa.array([row[1] for row in rows], pa.int64()),
                }
            ),
            path,
        )
        return DataFile.from_args(
            content=DataFileContent.POSITION_DELETES,
            file_path=f"file://{path}",
            file_format=FileFormat.PARQUET,
            record_count=len(rows),
            file_size_in_bytes=path.stat().st_size,
        )

    @staticmethod
    def _count(task: FileScanTask, table: Table, io: FileIO) -> int:
        """``count()`` of ``task`` through the reader."""
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_reader import (  # noqa: E501
            IcebergFileReader,
        )
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            manifest_from_scan_tasks,
        )
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
            _get_empty_projection_schema,
        )

        reader = IcebergFileReader(
            table_metadata=table.metadata,
            io=io,
            projected_schema=_get_empty_projection_schema(),
            row_filter=pyi_expr.AlwaysTrue(),
            drop_all_columns=True,
        )
        manifest = manifest_from_scan_tasks([task])
        return sum(block.num_rows for block in reader.read(manifest))

    @staticmethod
    def _count_with_arrow_scan(task: FileScanTask, table: Table) -> int:
        """``count()`` of ``task`` as PyIceberg's ``ArrowScan`` reads it."""
        from pyiceberg.io.pyarrow import ArrowScan

        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
            _get_empty_projection_schema,
        )

        scan = ArrowScan(
            table_metadata=table.metadata,
            io=table.io,
            projected_schema=_get_empty_projection_schema(),
            row_filter=pyi_expr.AlwaysTrue(),
        )
        return sum(batch.num_rows for batch in scan.to_record_batches([task]))

    @given(
        deleted=st.lists(
            st.lists(st.integers(0, _COUNT_ROWS + 20), max_size=60),
            min_size=1,
            max_size=3,
        )
    )
    def test_count_from_position_delete_files(self, count_rows_table, deleted):
        """``count()`` of a file with Parquet position deletes opens only them.

        Each inner list of ``deleted`` is one delete file; it also names the
        same positions for another data file, and may repeat a position or name
        one past the file's end.
        """
        import tempfile
        from pathlib import Path

        table, task = count_rows_table
        data_path = task.file.file_path
        io = _RecordingIO(table.io)
        with tempfile.TemporaryDirectory() as directory:
            delete_files = {
                self._position_delete_file(
                    path=Path(directory) / f"{i}.parquet",
                    rows=[(path, p) for p in positions for path in (data_path, "o")],
                )
                for i, positions in enumerate(deleted)
            }
            dirty = FileScanTask(task.file, delete_files=delete_files)
            counted = self._count(task=dirty, table=table, io=io)
            on_arrow_scan = self._count_with_arrow_scan(task=dirty, table=table)

        removed = {p for positions in deleted for p in positions if p < _COUNT_ROWS}
        assert counted == on_arrow_scan == _COUNT_ROWS - len(removed)
        assert data_path not in io.opened

    @staticmethod
    def _deletion_vectors(path, positions) -> Dict[str, DataFile]:
        """Write one Puffin file holding a deletion vector per data file path."""
        import zlib

        from pyiceberg.manifest import DataFileContent
        from pyroaring import BitMap

        puffin = b"PFA1"
        blobs = []
        for data_path, rows in positions.items():
            # Magic, then one bitmap, for the positions under 2**32.
            vector = (
                b"\xd1\xd3\x39\x64"
                + (1).to_bytes(8, "little")
                + bytes(4)
                + BitMap(rows).serialize()
            )
            blob = (
                len(vector).to_bytes(4, "big")
                + vector
                + zlib.crc32(vector).to_bytes(4, "big")
            )
            blobs.append(
                {
                    "type": "deletion-vector-v1",
                    "fields": [2147483645],
                    "snapshot-id": -1,
                    "sequence-number": -1,
                    "offset": len(puffin),
                    "length": len(blob),
                    "properties": {
                        "referenced-data-file": data_path,
                        "cardinality": str(len(rows)),
                    },
                }
            )
            puffin += blob
        footer = json.dumps({"blobs": blobs}).encode()
        puffin += b"PFA1" + footer + len(footer).to_bytes(4, "little")
        puffin += bytes(4) + b"PFA1"
        path.write_bytes(puffin)
        return {
            data_path: DataFile.from_args(
                content=DataFileContent.POSITION_DELETES,
                file_path=f"file://{path}",
                file_format=FileFormat.PUFFIN,
                record_count=len(rows),
                file_size_in_bytes=len(puffin),
            )
            for data_path, rows in positions.items()
        }

    @given(
        deleted=st.sets(st.integers(0, _COUNT_ROWS - 1), max_size=60),
        others=st.sets(st.integers(0, _COUNT_ROWS - 1), max_size=60),
    )
    def test_count_from_deletion_vector(self, count_rows_table, deleted, others):
        """``count()`` of a file with a deletion vector reads only the Puffin file.

        The Puffin file also holds another data file's vector, ``others``.
        """
        import tempfile
        from pathlib import Path

        table, task = count_rows_table
        data_path = task.file.file_path
        io = _RecordingIO(table.io)
        with tempfile.TemporaryDirectory() as directory:
            vectors = self._deletion_vectors(
                path=Path(directory) / "dv.puffin",
                positions={data_path: sorted(deleted), "o": sorted(others)},
            )
            dirty = FileScanTask(task.file, delete_files={vectors[data_path]})
            counted = self._count(task=dirty, table=table, io=io)
            on_arrow_scan = self._count_with_arrow_scan(task=dirty, table=table)

        assert counted == on_arrow_scan == _COUNT_ROWS - len(deleted)
        assert data_path not in io.opened

    @pytest.mark.parametrize(
        "drop_rows",
        [lambda ds: ds.limit(2), lambda ds: ds.filter(expr=col("col_a") > 1)],
    )
    def test_min_max_not_answered_from_bounds_when_rows_are_dropped(
        self, iceberg_catalog_kwargs, restore_data_context, drop_rows
    ):
        from ray.data.aggregate import Max

        restore_data_context.use_datasource_v2 = True
        ds = read_iceberg(
            table_identifier=f"{_DB_NAME}.{_TABLE_NAME}",
            catalog_kwargs=iceberg_catalog_kwargs.copy(),
        )
        assert self._min_max_columns(ds.groupby(None).aggregate(Max("col_a"))) == (
            "col_a",
        )
        dropped = drop_rows(ds).groupby(None).aggregate(Max("col_a"))
        assert self._min_max_columns(dropped) == ()

    @settings(deadline=None, derandomize=True, max_examples=50)
    @given(
        files=st.lists(
            st.tuples(
                st.lists(
                    st.tuples(
                        st.none() | st.integers(-(2**63), 2**63 - 1),
                        _nullable_floats(width=64),
                        _nullable_floats(width=32),
                    ),
                    min_size=1,
                    max_size=8,
                ),
                st.none() | st.sets(st.integers(0, 7)),
            ),
            min_size=1,
            max_size=3,
        ),
        nan_counts_recorded=st.booleans(),
    )
    def test_min_max_from_bounds_match_the_rows(
        self, min_max_catalog, files, nan_counts_recorded
    ):
        """Stand-in rows give each column the min, max, nulls and NaNs of the
        rows no delete file names, and only files that need it are opened.

        Each file is ``(rows, deleted positions)``, ``None`` for no delete file.
        PyIceberg records no NaN counts; ``nan_counts_recorded`` adds them, as
        Spark does, so float columns are answered from bounds too.
        """

        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_reader import (  # noqa: E501
            IcebergFileReader,
        )
        from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
            manifest_from_scan_tasks,
        )

        def is_nan(value) -> bool:
            return isinstance(value, float) and math.isnan(value)

        def exact_float_bounds(values, width) -> bool:
            """No NaN for the bounds to leave out, and no bound equal to the
            largest finite float, which Arrow before 25 also writes for only
            +inf or only -inf."""
            present = [v for v in values if v is not None]
            if not present:
                return True
            if not nan_counts_recorded or any(map(is_nan, present)):
                return False
            largest = float(np.finfo(width).max)
            if Version(pa.__version__) >= Version("25.0.0"):
                return min(present) != largest and max(present) != -largest
            return min(present) < largest and max(present) > -largest

        schema = pa.schema(
            [("i", pa.int64()), ("d", pa.float64()), ("f", pa.float32())]
        )
        floats = {"d": np.float64, "f": np.float32}
        table = min_max_catalog.create_table(f"ns.t{uuid.uuid4().hex}", schema=schema)
        tasks, live, expected_rows = [], [], 0
        with tempfile.TemporaryDirectory() as directory:
            for n, (rows, deleted) in enumerate(files):
                columns: dict[str, list[Any]] = {
                    name: [r[k] for r in rows] for k, name in enumerate("idf")
                }
                listed = {task.file.file_path for task in tasks}
                table.append(pa.table(columns, schema=schema))
                (task,) = [
                    t
                    for t in table.scan().plan_files()
                    if t.file.file_path not in listed
                ]
                file = task.file
                data_file = DataFile.from_args(
                    content=file.content,
                    file_path=file.file_path,
                    file_format=file.file_format,
                    partition=file.partition,
                    record_count=file.record_count,
                    file_size_in_bytes=file.file_size_in_bytes,
                    null_value_counts=file.null_value_counts,
                    nan_value_counts={
                        table.schema()
                        .find_field(name)
                        .field_id: sum(map(is_nan, columns[name]))
                        for name in floats
                        if nan_counts_recorded
                    },
                    lower_bounds=file.lower_bounds,
                    upper_bounds=file.upper_bounds,
                )
                data_file.spec_id = file.spec_id
                delete_files = set()
                if deleted is not None:
                    delete_files.add(
                        self._position_delete_file(
                            path=Path(directory) / f"{n}.parquet",
                            rows=[(file.file_path, p) for p in deleted],
                        )
                    )
                tasks.append(FileScanTask(data_file, delete_files=delete_files))
                kept = [r for p, r in enumerate(rows) if p not in (deleted or ())]
                live += kept
                answered = deleted is None and all(
                    exact_float_bounds(columns[name], width)
                    for name, width in floats.items()
                )
                expected_rows += 3 if answered else len(kept)

            reader = IcebergFileReader(
                table_metadata=table.metadata,
                io=table.io,
                projected_schema=table.schema(),
                row_filter=pyi_expr.AlwaysTrue(),
                min_max_from_bounds=True,
            )
            read = {name: [] for name in schema.names}
            for block in reader.read(manifest_from_scan_tasks(tasks)):
                for name, values in read.items():
                    values += block[name].to_pylist()

        def summary(values):
            present = [v for v in values if v is not None and not is_nan(v)]
            return (
                min(present, default=None),
                max(present, default=None),
                None in values,
                any(map(is_nan, values)),
            )

        for column, name in enumerate(read):
            assert summary(read[name]) == summary([r[column] for r in live])
        assert len(read["i"]) == expected_rows


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
