"""Tests for ``FooterReader`` -- footer IO and row-group chunking.

``FooterReader`` is a plain class (the actor is built from it separately), so
these drive it directly against local Parquet fixtures. No Ray cluster needed.
"""

import operator
import tempfile
import time
from datetime import date, datetime
from pathlib import Path
from unittest.mock import Mock, PropertyMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from pyarrow.fs import LocalFileSystem

from ray.data._internal.datasource_v2.common.file_pruners import (
    PartitionPredicatePruner,
)
from ray.data._internal.datasource_v2.formats.parquet.footer_reader import (
    FooterReader,
    _filter_null_state,
    _FilterNullState,
)
from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo
from ray.data._internal.planner.plan_expression.expression_evaluator import eval_expr
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.expressions import col


def _write(path, table, row_group_size, **write_kwargs):
    pq.write_table(table, path, row_group_size=row_group_size, **write_kwargs)
    return str(path), path.stat().st_size


@pytest.fixture
def four_row_groups(tmp_path):
    """One file, 4 row groups of 25 rows; ``id`` ascends 0..99."""
    table = pa.table({"id": list(range(100)), "pad": ["x" * 8] * 100})
    return _write(tmp_path / "data.parquet", table, row_group_size=25)


def _reader(**kwargs):
    return FooterReader(filesystem=LocalFileSystem(), io_concurrency=2, **kwargs)


@pytest.mark.parametrize(
    "attempts, errors, expected_calls",
    [
        (1, ["custom footer error"], 1),
        (3, ["custom footer error"], 3),
        (3, [], 1),
        (3, ["unrelated error"], 1),
    ],
)
def test_footer_reader_uses_explicit_io_retry_config(
    monkeypatch, attempts, errors, expected_calls
):
    from ray.data.context import DataContext

    monkeypatch.setattr("ray._common.retry.time.sleep", lambda _: None)
    ctx = DataContext(io_retry_max_attempts=9)
    ctx.retried_io_errors = ["custom footer error"]
    reader = _reader(io_retry_max_attempts=attempts, retried_io_errors=errors)
    errors.append("later error")
    assert "later error" not in reader.retried_io_errors
    fragment = Mock()
    metadata = PropertyMock(side_effect=OSError("custom footer error"))
    type(fragment).metadata = metadata
    reader.file_format = Mock()
    reader.file_format.make_fragment.return_value = fragment

    with reader.pool, DataContext.current(ctx):
        with pytest.raises(OSError, match="custom footer error"):
            reader._read_and_chunk(FileInfo("ids.parquet", 123))

    assert metadata.call_count == expected_calls


def _filter_leaves(reader, metadata):
    return reader._locate_filter_columns(metadata.schema)


def _null_state(reader, metadata, rg_idx=0):
    """Run the null-count check the way ``_rg_can_fully_match`` does."""
    row_group = metadata.row_group(rg_idx)
    indices = _filter_leaves(reader, metadata).indices
    return _filter_null_state(row_group, indices)


def _rg_can_fully_match(reader, metadata, rg_idx=0):
    """Run the fully-match guard the way ``_read_and_chunk`` does."""
    row_group = metadata.row_group(rg_idx)
    return reader._rg_can_fully_match(row_group, _filter_leaves(reader, metadata))


def test_partition_parser_is_reused_by_concurrent_footer_reads(tmp_path, monkeypatch):
    normalizations = []
    normalize = Partitioning._normalize_base_dir

    def track_normalization(scheme):
        normalizations.append(scheme.base_dir)
        normalize(scheme)

    monkeypatch.setattr(Partitioning, "_normalize_base_dir", track_normalization)
    table = pa.table({"id": [1], "year": [2024]})
    files = []
    for name in ["root.parquet", "year=2024/a.parquet", "year=2024/b.parquet"]:
        path = tmp_path / name
        path.parent.mkdir(exist_ok=True)
        files.append(FileInfo(*_write(path, table, row_group_size=1)))
    reader = _reader(
        filter_expr=col("year") == 2024,
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        logical_schema=table.schema,
    )
    assert normalizations == [str(tmp_path)]
    with reader.pool as pool:
        chunks = list(pool.map(reader._read_and_chunk, files))
    assert [chunk.file for chunk in chunks] == files
    assert all(len(chunk.row_groups) == 1 for chunk in chunks)
    assert all(chunk.row_groups[0].fully_matched for chunk in chunks)
    assert normalizations == [str(tmp_path)]


@pytest.mark.parametrize("coalesce_bytes", [0, 1 << 20])
def test_partition_filter_root_survivor_counts_are_not_file_counts(
    tmp_path, coalesce_bytes
):
    root = tmp_path / "root.parquet"
    table = pa.table({"id": list(range(100)), "year": ["2024"] + ["2023"] * 99})
    path, size = _write(root, table, row_group_size=100)
    scheme = Partitioning(PartitionStyle.HIVE, field_names=["year"])
    pruner = PartitionPredicatePruner(
        scheme, col("year") == "2024", schema=table.schema, keep_unknown=True
    )
    assert pruner.should_include(path)
    chunks = _reader(
        partitioning=scheme,
        partition_pruner=pruner,
        coalesce_bytes=coalesce_bytes,
    )._read_and_chunk(FileInfo(path, size))
    assert sum(group.num_rows for group in chunks.row_groups) == 100
    assert not any(group.fully_matched for group in chunks.row_groups)


@pytest.mark.parametrize("physical_year", ["2023", "2024"])
def test_path_value_overrides_physical_statistics_and_preserves_exact_counts(
    tmp_path, physical_year
):
    path = tmp_path / "year=2024" / "data.parquet"
    path.parent.mkdir()
    table = pa.table({"id": list(range(40)), "year": [physical_year] * 40})
    path, size = _write(path, table, row_group_size=20)
    scheme = Partitioning(PartitionStyle.HIVE, field_names=["year"])
    pruner = PartitionPredicatePruner(
        scheme, col("year") == "2024", schema=table.schema, keep_unknown=True
    )
    reader = _reader(partitioning=scheme, partition_pruner=pruner)
    chunks = reader._read_and_chunk(FileInfo(path, size))
    assert len(chunks.row_groups) == 2
    assert all(group.fully_matched for group in chunks.row_groups)
    assert sum(group.num_rows for group in chunks.row_groups) == 40


def test_partition_filter_keeps_physical_statistics_pruning(tmp_path):
    path = tmp_path / "year=2024" / "data.parquet"
    path.parent.mkdir()
    table = pa.table({"id": list(range(100))})
    path, size = _write(path, table, row_group_size=25)
    schema = table.schema.append(pa.field("year", pa.string()))
    scheme = Partitioning(PartitionStyle.HIVE, field_names=["year"])
    pruner = PartitionPredicatePruner(
        scheme, col("year") == "2024", schema=schema, keep_unknown=True
    )
    chunks = _reader(
        filter_expr=col("id") >= 50, partitioning=scheme, partition_pruner=pruner
    )._read_and_chunk(FileInfo(path, size))
    assert [group.unit_ids for group in chunks.row_groups] == [(2,), (3,)]
    assert all(group.fully_matched for group in chunks.row_groups)


@pytest.mark.parametrize(
    "year, unit_ids",
    [
        pytest.param("2024", [(2,), (3,)], id="other_partition"),
        pytest.param("2023", [(0,), (1,), (2,), (3,)], id="matching_partition"),
    ],
)
def test_mixed_filter_prunes_by_the_files_partition_value(tmp_path, year, unit_ids):
    """``(year == "2023") | (id >= 50)`` prunes on ``id`` where ``year`` differs."""
    path = tmp_path / f"year={year}" / "data.parquet"
    path.parent.mkdir()
    path, size = _write(path, pa.table({"id": list(range(100))}), row_group_size=25)
    chunks = _reader(
        filter_expr=(col("year") == "2023") | (col("id") >= 50),
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year"]),
    )._read_and_chunk(FileInfo(path, size))
    assert [group.unit_ids for group in chunks.row_groups] == unit_ids
    assert not any(group.fully_matched for group in chunks.row_groups)


def test_unsampled_partition_column_does_not_use_overridden_statistics(tmp_path):
    path = tmp_path / "year=2024" / "data.parquet"
    path.parent.mkdir()
    path, size = _write(
        path, pa.table({"id": [1, 2], "year": ["2023", "2023"]}), row_group_size=1
    )
    chunks = _reader(
        filter_expr=col("year") == "2024",
        partitioning=Partitioning(PartitionStyle.HIVE),
    )._read_and_chunk(FileInfo(path, size))
    assert len(chunks.row_groups) == 2
    assert not any(group.fully_matched for group in chunks.row_groups)


def test_root_physical_condition_can_still_prove_exact_survivors(tmp_path):
    table = pa.table({"id": list(range(40)), "year": ["2024"] * 40})
    path, size = _write(tmp_path / "root.parquet", table, row_group_size=20)
    scheme = Partitioning(PartitionStyle.HIVE, field_names=["year"])
    pruner = PartitionPredicatePruner(
        scheme, col("year") == "2024", schema=table.schema, keep_unknown=True
    )
    chunks = _reader(partition_pruner=pruner)._read_and_chunk(FileInfo(path, size))
    assert len(chunks.row_groups) == 2
    assert all(group.fully_matched for group in chunks.row_groups)


def test_root_statistics_with_different_logical_type_remain_unknown(tmp_path):
    table = pa.table({"id": [1, 2], "year": ["2024", "2024"]})
    path, size = _write(tmp_path / "root.parquet", table, row_group_size=1)
    schema = pa.schema([("id", pa.int64()), ("year", pa.int64())])
    scheme = Partitioning(PartitionStyle.HIVE, field_names=["year"])
    pruner = PartitionPredicatePruner(
        scheme, col("year") == 2024, schema=schema, keep_unknown=True
    )
    chunks = _reader(partition_pruner=pruner)._read_and_chunk(FileInfo(path, size))
    assert len(chunks.row_groups) == 2
    assert not any(group.fully_matched for group in chunks.row_groups)


def test_footer_partition_conversion_error_has_path_and_cause(tmp_path):
    path = tmp_path / "year=invalid" / "data.parquet"
    path.parent.mkdir()
    table = pa.table({"id": [1], "year": [2024]})
    pq.write_table(table, path)
    pruner = PartitionPredicatePruner(
        Partitioning(PartitionStyle.HIVE),
        col("year") == 2024,
        schema=table.schema,
        keep_unknown=True,
    )
    reader = _reader(partition_pruner=pruner)
    with pytest.raises(pa.ArrowInvalid) as error:
        reader._filter_for_file(str(path), pq.read_schema(path))
    assert str(path) in str(error.value)
    assert isinstance(error.value.__cause__, pa.ArrowInvalid)


def test_declared_schema_cast_prevents_raw_statistics_pruning(tmp_path):
    table = pa.table({"year": pa.array([2.50000001], type=pa.float64())})
    path, size = _write(tmp_path / "root.parquet", table, row_group_size=1)
    chunks = _reader(
        filter_expr=col("year") == 2.5,
        logical_schema=pa.schema([("year", pa.float32())]),
    )._read_and_chunk(FileInfo(path, size))
    assert len(chunks.row_groups) == 1
    assert not chunks.row_groups[0].fully_matched


_INT_TYPES = [pa.int8(), pa.int16(), pa.int32(), pa.int64()]


@settings(
    max_examples=200,
    derandomize=True,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    operation=st.sampled_from([operator.add, operator.sub, operator.mul]),
    stored=st.sampled_from(_INT_TYPES),
    read=st.sampled_from(_INT_TYPES + [None]),
    value=st.integers(-100, 100),
    matches=st.booleans(),
)
# int8 100 * 100 wraps to 16, but a read that widens ``x`` to int64 gives 10000.
@example(
    operation=operator.mul, stored=pa.int8(), read=pa.int64(), value=100, matches=True
)
def test_arithmetic_prunes_only_files_stored_at_the_read_types(
    tmp_path, operation, stored, read, value, matches
):
    """An arithmetic filter drops a row group only when the read drops its rows."""
    table = pa.table({"x": pa.array([value], stored)})
    path, size = _write(
        Path(tempfile.mkdtemp(dir=tmp_path)) / "data.parquet", table, row_group_size=1
    )
    read_schema = pa.schema([("x", read)]) if read is not None else None
    expression = operation(col("x"), col("x"))
    read_table = table if read_schema is None else table.cast(read_schema)
    answer = eval_expr(expr=expression, block=read_table)[0].as_py()

    chunks = _reader(
        filter_expr=expression == (answer if matches else answer + 1),
        read_schema=read_schema,
    )._read_and_chunk(FileInfo(path, size))

    # Only a file stored at the read's types is pruned on arithmetic.
    assert (len(chunks.row_groups) == 0) == (not matches and read == stored)


class _FakeStatistics:
    def __init__(self, has_null_count, null_count):
        self.has_null_count = has_null_count
        self.null_count = null_count


class _FakeColumn:
    def __init__(self, path, statistics):
        self.path = self.path_in_schema = path
        self.statistics = statistics
        self.physical_type = "INT64"
        self.logical_type = None


class _FakeMetadata:
    """Enough of ``FileMetaData`` for ``_filter_null_state``: one row group.

    Doubles as its own ``ParquetSchema`` and ``RowGroupMetaData``, since the
    leaves line up one-to-one. Statistics states that no PyArrow writer emits
    -- notably a ``Statistics`` with ``has_null_count`` false -- are reachable
    in files written by other Parquet implementations, so they are faked rather
    than written.
    """

    def __init__(self, *columns):
        self._columns = columns

    def row_group(self, rg_idx):
        return self

    @property
    def schema(self):
        return self

    @property
    def num_columns(self):
        return len(self._columns)

    def __len__(self):
        return len(self._columns)

    def column(self, j):
        return self._columns[j]


class TestReadAndChunk:
    def test_yields_every_row_group_without_a_predicate(self, four_row_groups):
        path, size = four_row_groups

        chunks = _reader()._read_and_chunk(FileInfo(path, size))

        assert chunks.file == FileInfo(path, size)
        assert [rg.unit_ids[0] for rg in chunks.row_groups] == [0, 1, 2, 3]
        assert [rg.num_rows for rg in chunks.row_groups] == [25, 25, 25, 25]
        # No predicate means every group is an exact survivor, which is what
        # lets limit push-down count rows without re-filtering.
        assert all(rg.fully_matched for rg in chunks.row_groups)
        assert all(rg.size_bytes > 0 for rg in chunks.row_groups)

    def test_predicate_prunes_row_groups_by_statistics(self, four_row_groups):
        path, size = four_row_groups

        # id >= 50 excludes the first two row groups (0-24, 25-49) outright.
        chunks = _reader(filter_expr=col("id") >= 50)._read_and_chunk(
            FileInfo(path, size)
        )

        assert [rg.unit_ids[0] for rg in chunks.row_groups] == [2, 3]

    def test_midnight_datetime_prunes_date_row_groups(self, tmp_path):
        # Two days per row group (Jan 1-2, 3-4, 5-6, 7-8): with one, PyArrow
        # prunes even by a timestamp.
        days = [date(1995, 1, 1 + 2 * (i // 25) + i % 2) for i in range(100)]
        table = pa.table({"d": pa.array(days, pa.date32())})
        path, size = _write(tmp_path / "data.parquet", table, row_group_size=25)

        chunks = _reader(
            filter_expr=col("d") >= datetime(1995, 1, 5), read_schema=table.schema
        )._read_and_chunk(FileInfo(path, size))

        assert [rg.unit_ids[0] for rg in chunks.row_groups] == [2, 3]

    def test_fully_matched_marks_only_wholly_surviving_groups(self, four_row_groups):
        path, size = four_row_groups

        # id >= 30 splits row group 1 (25-49) and fully covers 2 and 3.
        chunks = _reader(filter_expr=col("id") >= 30)._read_and_chunk(
            FileInfo(path, size)
        )

        by_idx = {rg.unit_ids[0]: rg.fully_matched for rg in chunks.row_groups}
        assert by_idx[1] is False, "partially matching group must not count as exact"
        assert by_idx[2] is True
        assert by_idx[3] is True

    def test_footer_answer_columns_zeroes_only_matched_runs(self, four_row_groups):
        path, size = four_row_groups

        def runs(footer_answer_columns):
            reader = _reader(
                filter_expr=col("id") >= 30, footer_answer_columns=footer_answer_columns
            )
            chunked = reader._read_and_chunk(FileInfo(path, size))
            return {
                rg.unit_ids[0]: (rg.size_bytes, rg.peak_decoded_memory_bytes)
                for rg in chunked.row_groups
            }

        read, answered = runs(None), runs(frozenset())
        # Row group 1 is partial, so it keeps its sizes; 2 and 3 cost nothing.
        assert (0, 0) not in read.values()
        assert answered == {1: read[1], 2: (0, 0), 3: (0, 0)}

    def test_predicate_matching_nothing_yields_no_row_groups(self, four_row_groups):
        path, size = four_row_groups

        chunks = _reader(filter_expr=col("id") > 10_000)._read_and_chunk(
            FileInfo(path, size)
        )

        assert chunks.row_groups == ()

    def test_projection_accounts_only_the_projected_columns(self, four_row_groups):
        path, size = four_row_groups
        full = _reader()._read_and_chunk(FileInfo(path, size))
        ids = _reader(projected_cols=["id"])._read_and_chunk(FileInfo(path, size))
        pads = _reader(projected_cols=["pad"])._read_and_chunk(FileInfo(path, size))

        def total(c):
            return sum(rg.size_bytes for rg in c.row_groups)

        def peak(c):
            return sum(rg.peak_decoded_memory_bytes for rg in c.row_groups)

        # Each projection sizes only its own column; its peak also carries the
        # file's I/O.
        assert total(ids) + total(pads) == total(full)
        assert 0 < peak(ids) < peak(full)
        assert 0 < peak(pads) < peak(full)
        assert peak(full) < peak(ids) + peak(pads)
        assert [rg.num_rows for rg in ids.row_groups] == [
            rg.num_rows for rg in full.row_groups
        ]

    def test_filter_columns_outside_the_projection_are_accounted(self, four_row_groups):
        # The scanner is handed the projection alone, but it still decodes every
        # predicate column to evaluate the filter -- so a column the predicate
        # reads and the projection drops is bytes the read task really fetches.
        # Sizing without it undercounts, and a large non-projected filter column
        # would then overfill read tasks.
        path, size = four_row_groups
        # Matches every row, so no group is pruned and the three readers below
        # produce the same groups -- only their sizes differ.
        predicate = col("pad") != "y"

        def sizes(**kwargs):
            reader = _reader(**kwargs)
            return [
                rg.size_bytes
                for rg in reader._read_and_chunk(FileInfo(path, size)).row_groups
            ]

        filtered = sizes(projected_cols=["id"], filter_expr=predicate)
        union = sizes(projected_cols=["id", "pad"], filter_expr=predicate)
        projection_only = sizes(projected_cols=["id"])

        assert filtered == union
        assert all(a > b for a, b in zip(filtered, projection_only))

    def test_records_the_read_columns_uncompressed_size(self, four_row_groups):
        # ``uncompressed_size_bytes`` is the footer's uncompressed bytes of the
        # columns the read decodes: the projection's and the predicate's.
        path, size = four_row_groups
        metadata = pq.read_metadata(path)

        def footer(leaves):
            return [
                sum(
                    metadata.row_group(i).column(j).total_uncompressed_size
                    for j in leaves
                )
                for i in range(metadata.num_row_groups)
            ]

        def recorded(**kwargs):
            chunked = _reader(**kwargs)._read_and_chunk(FileInfo(path, size))
            return [rg.uncompressed_size_bytes for rg in chunked.row_groups]

        assert recorded() == footer([0, 1])
        assert recorded(projected_cols=["id"]) == footer([0])
        predicate = col("pad") != "y"
        assert recorded(projected_cols=["id"], filter_expr=predicate) == footer([0, 1])
        # A count answers row groups 2 and 3 from the footer, so they're never read.
        answered = recorded(
            filter_expr=col("id") >= 30, footer_answer_columns=frozenset()
        )
        assert answered == [footer([0, 1])[1], None, None]

    def test_coalescing_merges_contiguous_groups(self, four_row_groups):
        path, size = four_row_groups

        uncoalesced = _reader()._read_and_chunk(FileInfo(path, size))
        per_rg = uncoalesced.row_groups[0].size_bytes
        coalesced = _reader(coalesce_bytes=per_rg * 2)._read_and_chunk(
            FileInfo(path, size)
        )

        assert len(coalesced.row_groups) < len(uncoalesced.row_groups)
        # Coalescing regroups descriptors; it must not lose rows.
        assert sum(rg.num_rows for rg in coalesced.row_groups) == 100


class TestNullsAreNeverExactSurvivors:
    """A null in a predicate column means ``num_rows`` is not an exact count.

    Parquet min/max statistics are computed over non-null values only, so
    bounds can never rule out nulls. Under three-valued logic a null row
    satisfies neither ``filter`` nor ``~filter``, so the negation test alone
    would mark such a group fully matched and limit push-down would stop early
    and silently under-deliver.
    """

    @pytest.mark.parametrize(
        "values,survivors,expected_exact_rows",
        [
            # ``survivors`` is how many rows really pass ``id >= 30``.
            # ``expected_exact_rows`` is how many of those the footer alone can
            # vouch for. A row group is all or nothing here -- either its whole
            # ``num_rows`` is an exact survivor count or the group contributes
            # nothing -- and a null makes ``num_rows`` an overstatement, so the
            # first two files end up vouching for no rows at all.
            pytest.param([35, 40, 45, None], 3, 0, id="one-null-rest-satisfy"),
            pytest.param([35, None, None, None], 1, 0, id="mostly-null"),
            pytest.param([35, 40, 45, 50], 4, 4, id="no-nulls-is-exact"),
        ],
    )
    def test_exact_counts_come_only_from_null_free_groups(
        self, tmp_path, values, survivors, expected_exact_rows
    ):
        path, size = _write(
            tmp_path / "n.parquet",
            pa.table({"id": pa.array(values, pa.int64())}),
            row_group_size=len(values),
        )

        chunks = _reader(filter_expr=col("id") >= 30)._read_and_chunk(
            FileInfo(path, size)
        )

        # Measured rather than restated: this guard exists because a null row
        # passes neither the filter nor its negation, so pin what the filter
        # actually returns instead of trusting the number above.
        assert pq.read_table(path, filters=[("id", ">=", 30)]).num_rows == survivors

        exact_rows = sum(rg.num_rows for rg in chunks.row_groups if rg.fully_matched)
        assert exact_rows == expected_exact_rows

    @pytest.mark.parametrize(
        "column", ["id", "sepal.length"], ids=["plain", "dotted-flat-name"]
    )
    def test_guard_applies_to_dotted_flat_column_names(self, tmp_path, column):
        """A flat column's *name* may contain dots -- ``sepal.length`` is real.

        Matching a leaf by its first dot-separated segment gets nested columns
        right and this case silently wrong: the guard finds no matching leaf,
        concludes "no nulls", and the group is marked fully matched.
        """
        path, _ = _write(
            tmp_path / "dotted.parquet",
            pa.table({column: pa.array([35, 40, 45, None], pa.int64())}),
            row_group_size=4,
        )
        reader = _reader(filter_expr=col(column) >= 30)

        state = _null_state(reader, pq.ParquetFile(path).metadata)
        assert state == _FilterNullState.HAS_NULLS

    def test_file_without_statistics_fails_closed(self, tmp_path):
        """No statistics at all means nothing was verified, so assume nulls.

        The data here is null-free; the point is that the footer does not say
        so, and inferring "no nulls" from silence is what over-counts.
        """
        path, size = _write(
            tmp_path / "nostats.parquet",
            pa.table({"id": pa.array([35, 40, 45, 50], pa.int64())}),
            row_group_size=4,
            write_statistics=False,
        )
        reader = _reader(filter_expr=col("id") >= 30)

        state = _null_state(reader, pq.ParquetFile(path).metadata)
        assert state == _FilterNullState.UNKNOWN
        assert not any(
            rg.fully_matched
            for rg in reader._read_and_chunk(FileInfo(path, size)).row_groups
        )

    @pytest.mark.parametrize(
        "statistics,expected",
        [
            pytest.param([None], _FilterNullState.UNKNOWN, id="no-statistics"),
            pytest.param(
                [_FakeStatistics(has_null_count=False, null_count=0)],
                _FilterNullState.UNKNOWN,
                id="null-count-absent",
            ),
            pytest.param(
                [_FakeStatistics(has_null_count=True, null_count=1)],
                _FilterNullState.HAS_NULLS,
                id="null-count-positive",
            ),
            pytest.param(
                [_FakeStatistics(has_null_count=True, null_count=0)],
                _FilterNullState.NULL_FREE,
                id="null-count-zero",
            ),
            pytest.param(
                [
                    _FakeStatistics(has_null_count=False, null_count=0),
                    _FakeStatistics(has_null_count=True, null_count=1),
                ],
                _FilterNullState.HAS_NULLS,
                id="absent-then-positive",
            ),
            pytest.param(
                [
                    _FakeStatistics(has_null_count=True, null_count=1),
                    _FakeStatistics(has_null_count=False, null_count=0),
                ],
                _FilterNullState.HAS_NULLS,
                id="positive-then-absent",
            ),
        ],
    )
    def test_only_a_written_zero_null_count_counts_as_null_free(
        self, statistics, expected
    ):
        """A null count is only trustworthy when the writer actually wrote one.

        ``null_count`` reads as ``0`` on statistics that never recorded it, so
        the value is meaningless unless ``has_null_count`` is set. A null recorded
        in one column still wins over a missing count in another, in either order.
        """
        row_group = _FakeMetadata(
            *(_FakeColumn(f"c{i}", stats) for i, stats in enumerate(statistics))
        )

        assert _filter_null_state(row_group, list(range(len(statistics)))) == expected

    def test_unlocatable_predicate_column_fails_closed(self, tmp_path):
        """Not finding a predicate column means unverified, not fully matched.

        The found columns can still be null-free; ``_rg_can_fully_match`` is
        what fails closed on the missing one.
        """
        path, _ = _write(
            tmp_path / "missing.parquet",
            pa.table({"id": pa.array([35, 40, 45, 50], pa.int64())}),
            row_group_size=4,
        )
        reader = _reader(filter_expr=col("id") >= 30)
        reader.filter_columns = ["id", "not_in_this_file"]
        metadata = pq.ParquetFile(path).metadata

        assert _null_state(reader, metadata) == _FilterNullState.NULL_FREE
        assert not _rg_can_fully_match(reader, metadata)

    def test_survives_a_sharper_statistics_pruner(self, tmp_path):
        """Correctness must not rest on PyArrow declining to prune.

        PyArrow currently does not use ``null_count`` to sharpen the inverted
        predicate, so ``~filter`` fails to prune and the negation test looks
        safe. Pruning would be *semantically correct* here, though -- no row
        satisfies ``id < 30``. This stands in for an engine that does prune, and
        pins that the null check alone carries the invariant.
        """
        path, size = _write(
            tmp_path / "adv.parquet",
            pa.table({"id": pa.array([35, 40, 45, None], pa.int64())}),
            row_group_size=4,
        )
        reader = _reader(filter_expr=col("id") >= 30)

        class _PrunesInvertedPredicate:
            def __init__(self, fragment, positive):
                self._fragment, self._positive = fragment, positive

            def __getattr__(self, name):
                return getattr(self._fragment, name)

            def split_by_row_group(self, expr):
                if str(expr) != str(self._positive):
                    return []
                return self._fragment.split_by_row_group(expr)

        class _Format:
            def __init__(self, real, positive):
                self._real, self._positive = real, positive

            def make_fragment(self, *args, **kwargs):
                return _PrunesInvertedPredicate(
                    self._real.make_fragment(*args, **kwargs), self._positive
                )

        reader.file_format = _Format(reader.file_format, reader.filter)
        chunks = reader._read_and_chunk(FileInfo(path, size))

        assert not any(rg.fully_matched for rg in chunks.row_groups)


class TestFloatsAreNeverExactSurvivors:
    """A predicate on a float column means ``num_rows`` is not an exact count.

    Parquet min/max statistics are computed over non-NaN values, so a NaN row
    is invisible to the bounds: ``[35.0, 40.0, NaN]`` reports min 35 / max 40,
    which makes ``~(id >= 30)`` look impossible even though the NaN row does
    satisfy it and does not survive the filter. Nothing in the footer counts
    NaNs, so no float predicate column can be cleared.
    """

    @pytest.mark.parametrize("dtype", [pa.float64(), pa.float32()])
    def test_a_nan_row_does_not_count_as_a_survivor(self, tmp_path, dtype):
        path, size = _write(
            tmp_path / "nan.parquet",
            pa.table({"id": pa.array([35.0, 40.0, float("nan")], dtype)}),
            row_group_size=3,
        )
        reader = _reader(filter_expr=col("id") >= 30)

        # The null guard cannot catch this: NaN is not null, so the writer
        # records a zero null count and the bounds exclude the NaN outright.
        metadata = pq.ParquetFile(path).metadata
        statistics = metadata.row_group(0).column(0).statistics
        assert (statistics.min, statistics.max) == (35.0, 40.0)
        assert statistics.null_count == 0 and statistics.has_null_count
        assert _null_state(reader, metadata) == _FilterNullState.NULL_FREE

        chunks = reader._read_and_chunk(FileInfo(path, size))

        # Two of the three rows survive, so the group's num_rows would
        # over-count and limit push-down would stop a row early.
        assert pq.read_table(path).filter(col("id").to_pyarrow() >= 30).num_rows == 2
        assert [rg.num_rows for rg in chunks.row_groups] == [3]
        assert not any(rg.fully_matched for rg in chunks.row_groups)

    def test_a_nan_free_float_column_is_also_not_exact(self, tmp_path):
        """Conservative by necessity: no footer field counts NaNs.

        This data has none, but nothing in the file says so, and inferring it
        from min/max is exactly the inference that over-counts.
        """
        path, size = _write(
            tmp_path / "clean.parquet",
            pa.table({"id": pa.array([35.0, 40.0, 45.0], pa.float64())}),
            row_group_size=3,
        )

        chunks = _reader(filter_expr=col("id") >= 30)._read_and_chunk(
            FileInfo(path, size)
        )

        assert [rg.unit_ids[0] for rg in chunks.row_groups] == [0]
        assert not any(rg.fully_matched for rg in chunks.row_groups)

    def test_a_float_leaf_outside_the_predicate_stays_exact(self, tmp_path):
        """Only the predicate's own columns can distort its survivor count."""
        path, size = _write(
            tmp_path / "other.parquet",
            pa.table(
                {
                    "id": pa.array([35, 40, 45], pa.int64()),
                    "score": pa.array([1.0, float("nan"), 3.0], pa.float64()),
                }
            ),
            row_group_size=3,
        )

        chunks = _reader(filter_expr=col("id") >= 30)._read_and_chunk(
            FileInfo(path, size)
        )

        assert all(rg.fully_matched for rg in chunks.row_groups)

    @pytest.mark.parametrize(
        "column,arrow_type,expected",
        [
            pytest.param("id", pa.float64(), True, id="double"),
            pytest.param("id", pa.float32(), True, id="float"),
            # Half floats ride on FIXED_LEN_BYTE_ARRAY, so a physical-type check
            # alone would miss them; only the logical type gives them away.
            pytest.param("id", pa.float16(), True, id="float16"),
            pytest.param("id", pa.int64(), False, id="int"),
            # A wide decimal shares the half float's physical type -- the reason
            # the check reads the logical type rather than widening to cover
            # FIXED_LEN_BYTE_ARRAY -- but cannot be NaN.
            pytest.param("id", pa.decimal128(21, 2), False, id="decimal"),
            pytest.param("sepal.length", pa.float64(), True, id="dotted-flat-name"),
        ],
    )
    def test_leaf_classification(self, tmp_path, column, arrow_type, expected):
        values = pa.array([1, 2, 3]).cast(arrow_type)
        path, _ = _write(
            tmp_path / "leaf.parquet",
            pa.table({column: values}),
            row_group_size=3,
        )
        reader = _reader(filter_expr=col(column) >= 0)

        leaves = _filter_leaves(reader, pq.ParquetFile(path).metadata)

        assert leaves.all_filter_columns_found
        assert leaves.has_float_leaf is expected

    def test_a_nested_float_leaf_disqualifies_its_top_level_column(self, tmp_path):
        """A predicate names a top-level column; any leaf under it can be NaN."""
        path, _ = _write(
            tmp_path / "nested.parquet",
            pa.table({"outer": [{"a": 1, "b": 2.0}] * 3}),
            row_group_size=3,
        )
        reader = _reader(filter_expr=col("outer") >= 0)
        metadata = pq.ParquetFile(path).metadata

        leaves = _filter_leaves(reader, metadata)

        assert [metadata.schema.column(j).path for j in leaves.indices] == [
            "outer.a",
            "outer.b",
        ]
        assert leaves.has_float_leaf
        assert not _rg_can_fully_match(reader, metadata)

    def test_a_file_without_statistics_still_reports_its_float_leaves(self, tmp_path):
        """Leaf types come off the schema, which a statistics-less file still has."""
        path, _ = _write(
            tmp_path / "nostats.parquet",
            pa.table({"id": pa.array([35.0, 40.0], pa.float64())}),
            row_group_size=2,
            write_statistics=False,
        )
        reader = _reader(filter_expr=col("id") >= 30)

        assert _filter_leaves(reader, pq.ParquetFile(path).metadata).has_float_leaf


class TestMissingFilterColumnsSkipPruning:
    """A file that predates a filter column must not abort footer reads.

    PyArrow's ``split_by_row_group`` raises ``ArrowInvalid`` when the field is
    absent. Schema evolution null-fills that column at read time, so every
    row group is kept and none is an exact survivor.
    """

    def test_keeps_every_group_and_marks_none_fully_matched(self, tmp_path):
        path, size = _write(
            tmp_path / "no_b.parquet",
            pa.table({"a": pa.array([1, 2, 3, 4], pa.int64())}),
            row_group_size=2,
        )

        chunks = _reader(filter_expr=col("b") > 0)._read_and_chunk(FileInfo(path, size))

        assert [rg.unit_ids[0] for rg in chunks.row_groups] == [0, 1]
        assert not any(rg.fully_matched for rg in chunks.row_groups)

    def test_does_not_abort_sibling_files_in_the_batch(self, tmp_path):
        with_b = _write(
            tmp_path / "with_b.parquet",
            pa.table({"a": [1, 2], "b": [10, 20]}),
            row_group_size=2,
        )
        without_b = _write(
            tmp_path / "without_b.parquet",
            pa.table({"a": [3, 4]}),
            row_group_size=2,
        )

        reader = _reader(filter_expr=col("b") > 0)
        batches = list(
            reader.read_footers(  # pyrefly: ignore[not-callable]
                [FileInfo(*with_b), FileInfo(*without_b)], result_batch_size=1
            )
        )
        by_path = {fc.file.path: fc for batch in batches for fc in batch}

        assert set(by_path) == {with_b[0], without_b[0]}
        assert all(rg.fully_matched for rg in by_path[with_b[0]].row_groups)
        assert not any(rg.fully_matched for rg in by_path[without_b[0]].row_groups)

    def test_split_exception_keeps_every_group(self, four_row_groups):
        """A raise from the *positive* split must fail closed, not abort."""
        path, size = four_row_groups
        reader = _reader(filter_expr=col("id") >= 50)

        class _Raises:
            def __init__(self, fragment):
                self._fragment = fragment

            def __getattr__(self, name):
                return getattr(self._fragment, name)

            def split_by_row_group(self, expr):
                raise RuntimeError("injected split failure")

        class _Format:
            def __init__(self, real):
                self._real = real

            def make_fragment(self, *args, **kwargs):
                return _Raises(self._real.make_fragment(*args, **kwargs))

        reader.file_format = _Format(reader.file_format)
        chunks = reader._read_and_chunk(FileInfo(path, size))

        assert [rg.unit_ids[0] for rg in chunks.row_groups] == [0, 1, 2, 3]
        assert not any(rg.fully_matched for rg in chunks.row_groups)


class TestSizingLeaves:
    """Which leaves a read task decodes, as ``_file_sizing`` resolves them per file."""

    @staticmethod
    def _sizing(reader, path, size):
        fragment = reader.file_format.make_fragment(path, filesystem=reader.filesystem)
        metadata = pq.ParquetFile(path).metadata
        return reader._file_sizing(
            file=FileInfo(path, size),
            fragment=fragment,
            metadata=metadata,
        )

    @staticmethod
    def _paths(sizing, indices):
        return [sizing.columns[j].path for j in indices]

    # A projection naming a column this file predates, under schema evolution,
    # would size the row group at zero bytes and let the packer fill a bin
    # without bound, so it falls back to every column -- an over-count.
    @pytest.mark.parametrize("projection", [None, ["absent"]])
    def test_every_leaf_without_a_projection_match(self, four_row_groups, projection):
        path, size = four_row_groups

        sizing = self._sizing(_reader(projected_cols=projection), path, size)

        assert sizing.leaf_indices == list(range(len(sizing.columns)))

    def test_selects_only_projected_leaves(self, four_row_groups):
        path, size = four_row_groups

        sizing = self._sizing(_reader(projected_cols=["id"]), path, size)

        assert self._paths(sizing, sizing.leaf_indices) == ["id"]

    def test_filter_leaves_outside_the_projection_are_read_first(self, four_row_groups):
        # The scanner is handed the projection alone but still decodes ``pad`` to
        # evaluate the filter, before the projection's columns, so ``pad``'s
        # bytes belong in the row group's size and ``pad`` is read first.
        path, size = four_row_groups

        sizing = self._sizing(
            _reader(projected_cols=["id"], filter_expr=col("pad") != "y"), path, size
        )

        paths = [self._paths(sizing, leaves) for leaves in sizing.column_leaves]
        assert paths == [["pad"], ["id"]]

    def test_projection_matching_no_leaf_sizes_all_columns(self, four_row_groups):
        path, size = four_row_groups

        absent = _reader(projected_cols=["absent"])._read_and_chunk(
            FileInfo(path, size)
        )
        full = _reader()._read_and_chunk(FileInfo(path, size))

        assert [rg.size_bytes for rg in absent.row_groups] == [
            rg.size_bytes for rg in full.row_groups
        ]
        assert all(rg.size_bytes > 0 for rg in absent.row_groups)

    def test_nested_column_expands_to_all_its_leaves(self, tmp_path):
        table = pa.table(
            {
                "outer": [{"a": 1, "b": 2}] * 4,
                "other": [9] * 4,
            }
        )
        path, size = _write(tmp_path / "nested.parquet", table, row_group_size=2)

        sizing = self._sizing(_reader(projected_cols=["outer"]), path, size)

        assert self._paths(sizing, sizing.leaf_indices) == ["outer.a", "outer.b"]

    def test_a_missing_column_is_not_a_dotted_one(self, tmp_path):
        """A filter on ``sepal``, which this file lacks, isn't its ``sepal.length``."""
        table = pa.table({"sepal.length": [1.0, 2.0, 3.0, 4.0]})
        path, size = _write(tmp_path / "dotted.parquet", table, row_group_size=2)
        reader = _reader(projected_cols=["sepal.length"], filter_expr=col("sepal") > 0)

        sizing = self._sizing(reader, path, size)

        assert sizing.column_leaves == [[0]]


class TestReadFootersBatching:
    @pytest.fixture
    def three_files(self, tmp_path):
        files = []
        for i in range(3):
            table = pa.table({"id": list(range(10))})
            files.append(
                FileInfo(*_write(tmp_path / f"f{i}.parquet", table, row_group_size=5))
            )
        return files

    @pytest.mark.parametrize(
        "result_batch_size,expected_batch_sizes",
        [(1, [1, 1, 1]), (2, [2, 1]), (3, [3]), (10, [3])],
    )
    def test_batches_results(
        self, three_files, result_batch_size, expected_batch_sizes
    ):
        # ``@ray.method`` only tags the function, so it stays directly callable
        # as a generator -- no actor needed. Pyrefly still types it as a remote
        # method shell, which is not callable.
        batches = list(
            _reader().read_footers(  # pyrefly: ignore[not-callable]
                three_files, result_batch_size=result_batch_size
            )
        )

        assert [len(b) for b in batches] == expected_batch_sizes
        # Every file appears exactly once regardless of batching.
        paths = [fc.file.path for batch in batches for fc in batch]
        assert sorted(paths) == sorted(f.path for f in three_files)

    def test_empty_input_yields_nothing(self):
        # pyrefly: ignore[not-callable]
        assert list(_reader().read_footers([], result_batch_size=1)) == []

    def test_yields_in_listing_order(self, three_files, monkeypatch):
        # Enough concurrency for every read to be in flight at once, and delays
        # that shrink with position, so completion order is the reverse of the
        # listing order and yielding in completion order would be caught.
        reader = FooterReader(
            filesystem=LocalFileSystem(), io_concurrency=len(three_files)
        )
        read_and_chunk = reader._read_and_chunk
        delay_by_path = {
            file.path: 0.05 * (len(three_files) - i)
            for i, file in enumerate(three_files)
        }

        def delayed_read_and_chunk(file, partition_values):
            time.sleep(delay_by_path[file.path])
            return read_and_chunk(file, partition_values)

        monkeypatch.setattr(reader, "_read_and_chunk", delayed_read_and_chunk)

        batches = list(
            reader.read_footers(  # pyrefly: ignore[not-callable]
                three_files, result_batch_size=1
            )
        )

        paths = [fc.file.path for batch in batches for fc in batch]
        assert paths == [f.path for f in three_files]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
