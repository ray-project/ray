"""Partition pruning on a ``FileScanner`` that has no filter pushdown.

Partition values come from file paths, so any file format gets partition
pruning from ``FileScanner`` itself. These tests use a scanner that
implements nothing beyond the two abstract methods and check that a
predicate on a partition column still reaches it.
"""

from dataclasses import dataclass
from typing import Iterator, Optional

import pyarrow as pa
import pytest
from pyarrow.fs import LocalFileSystem

from ray.data._internal.datasource_v2.common.arrow_file_scanner import (
    ArrowFileScanner,
)
from ray.data._internal.datasource_v2.common.file_pruners import (
    PartitionPredicatePruner,
)
from ray.data._internal.datasource_v2.common.file_scanner import FileScanner
from ray.data._internal.datasource_v2.common.file_stream_scanner import (
    FileStreamScanner,
)
from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
    NonSamplingFileIndexer,
)
from ray.data._internal.datasource_v2.common.pushdown_utils import (
    derive_list_files_pushdown,
)
from ray.data._internal.datasource_v2.common.synthesized_columns import (
    PathColumn,
    RowHashColumn,
)
from ray.data._internal.datasource_v2.formats.orc.orc_scanner import OrcScanner
from ray.data._internal.datasource_v2.formats.text.text_scanner import TextScanner
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FILE_CHUNK_METADATA_COLUMN_NAME,
    FILE_SIZE_COLUMN_NAME,
    PATH_COLUMN_NAME,
    FileManifest,
)
from ray.data._internal.datasource_v2.interfaces.file_pruner import FilePruner
from ray.data._internal.datasource_v2.interfaces.pushdown import SupportsFilterPushdown
from ray.data._internal.datasource_v2.interfaces.reader import Reader
from ray.data._internal.logical.operators import Filter, ListFiles, ReadFiles
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.expressions import col

SCHEMA = pa.schema([("a", pa.int64()), ("country", pa.string())])
PARTITIONING = Partitioning(
    PartitionStyle.HIVE, base_dir="/root", field_names=["country"]
)


class _NoopReader(Reader[FileManifest]):
    def read(self, input_split: FileManifest) -> Iterator[pa.Table]:
        yield from ()


@dataclass(frozen=True)
class _ConcreteArrowScanner(ArrowFileScanner):
    """A concrete ``ArrowFileScanner`` so its ``read_schema`` can be called."""

    def create_reader(self) -> Reader[FileManifest]:
        return _NoopReader()


@dataclass(frozen=True)
class _ConcreteFileStreamScanner(FileStreamScanner):
    """A concrete ``FileStreamScanner`` so its methods can be called."""

    def create_reader(self) -> Reader[FileManifest]:
        return _NoopReader()


@dataclass(frozen=True)
class _PartitionOnlyScanner(FileScanner):
    """A file scanner with no pushdown of its own."""

    def read_schema(self) -> pa.Schema:
        return SCHEMA

    def create_reader(self) -> Reader[FileManifest]:
        return _NoopReader()


@dataclass(frozen=True)
class _SynthesizingScanner(_PartitionOnlyScanner):
    synthesized_columns: tuple = ()


class _NoListingPartitionOnlyScanner(_PartitionOnlyScanner):
    def pushed_partition_pruner(self) -> Optional[FilePruner]:
        return None


def _read_files(scanner: FileScanner) -> ReadFiles:
    list_files = ListFiles(
        paths=["/root"],
        file_indexer=NonSamplingFileIndexer(ignore_missing_paths=False),
        filesystem=LocalFileSystem(),
        source_paths=["/root"],
    )
    return ReadFiles(
        datasource_name="test",
        scanner=scanner,
        schema=SCHEMA,
        parallelism=-1,
        input_dependencies=[list_files],
    )


def _manifest(*paths: str) -> FileManifest:
    return FileManifest(
        pa.table(
            {
                PATH_COLUMN_NAME: list(paths),
                FILE_SIZE_COLUMN_NAME: [1] * len(paths),
                FILE_CHUNK_METADATA_COLUMN_NAME: [None] * len(paths),
            }
        )
    )


def test_scanner_without_filter_pushdown_still_takes_partition_predicates():
    scanner = _PartitionOnlyScanner(partitioning=PARTITIONING)
    assert not isinstance(scanner, SupportsFilterPushdown)
    op = _read_files(scanner)

    assert op.supports_predicate_pushdown() is True

    result = op.apply_predicate(col("country") == "US")

    assert isinstance(result, ReadFiles) and result is not op
    assert isinstance(result.scanner, _PartitionOnlyScanner)
    assert result.scanner.partition_predicate is not None
    assert result.scanner.partition_predicate.structurally_equals(
        col("country") == "US"
    )


def test_data_conjuncts_stay_in_a_filter_above_the_read():
    op = _read_files(_PartitionOnlyScanner(partitioning=PARTITIONING))

    result = op.apply_predicate((col("a") > 0) & (col("country") == "US"))

    assert isinstance(result, Filter)
    assert result.predicate_expr is not None
    assert result.predicate_expr.structurally_equals(col("a") > 0)
    new_read = result.input_dependencies[0]
    assert isinstance(new_read, ReadFiles)
    new_scanner = new_read.scanner
    assert isinstance(new_scanner, _PartitionOnlyScanner)
    assert new_scanner.partition_predicate is not None
    assert new_scanner.partition_predicate.structurally_equals(col("country") == "US")


@pytest.mark.parametrize(
    "scanner",
    [
        _PartitionOnlyScanner(partitioning=PARTITIONING),
        _PartitionOnlyScanner(),
    ],
    ids=["data_only_predicate", "no_partitioning_spec"],
)
def test_nothing_to_push_keeps_the_original_filter(scanner):
    op = _read_files(scanner)

    # ``PredicatePushdown`` keeps its ``Filter`` when ``apply_predicate``
    # hands back the same operator.
    assert op.apply_predicate(col("a") > 0) is op


def test_listing_gets_the_same_pruner_as_the_reader():
    scanner = _PartitionOnlyScanner(partitioning=PARTITIONING).prune_partitions(
        col("country") == "US"
    )

    pushdown = derive_list_files_pushdown(scanner)

    assert isinstance(pushdown.partition_pruner, PartitionPredicatePruner)
    assert pushdown.predicate is None


def test_prune_input_split_drops_files_by_path():
    scanner = _PartitionOnlyScanner(partitioning=PARTITIONING).prune_partitions(
        col("country") == "US"
    )
    manifest = _manifest(
        "/root/country=US/a.csv", "/root/country=CA/b.csv", "/root/country=US/c.csv"
    )

    kept = scanner.prune_input_split(manifest)

    assert list(kept.paths) == ["/root/country=US/a.csv", "/root/country=US/c.csv"]
    # Without a spec there is nothing to parse, so the split passes through.
    assert _PartitionOnlyScanner().prune_input_split(manifest) is manifest


@pytest.mark.parametrize(
    "synthesized_columns, expected",
    [
        ((PathColumn(),), {"row_hash", "country"}),
        ((PathColumn(), RowHashColumn()), {"country"}),
    ],
)
def test_partition_columns_exclude_enabled_synthesized_columns(
    synthesized_columns, expected
):
    scanner = _SynthesizingScanner(
        partitioning=Partitioning(
            PartitionStyle.HIVE, field_names=["path", "row_hash", "country"]
        ),
        synthesized_columns=synthesized_columns,
    )

    assert scanner.partition_columns == expected


@pytest.mark.parametrize("country", ["US", "CA", "missing"])
@pytest.mark.parametrize("empty", [False, True])
def test_read_pruning_does_not_depend_on_listing_hook(country, empty):
    scanner = _NoListingPartitionOnlyScanner(partitioning=PARTITIONING)
    op = _read_files(scanner)
    result = op.apply_predicate(col("country") == country)
    assert isinstance(result, ReadFiles)
    assert isinstance(result.scanner, _NoListingPartitionOnlyScanner)
    scanner = result.scanner
    assert derive_list_files_pushdown(scanner).partition_pruner is None
    paths = (
        []
        if empty
        else [
            "/root/country=US/a.csv",
            "/root/country=CA/b.csv",
            "/root/country=US/c.csv",
        ]
    )
    manifest = _manifest(*paths)
    expected = [i for i, path in enumerate(paths) if f"country={country}/" in path]
    actual = scanner.prune_input_split(manifest).as_block()
    assert actual.equals(manifest.as_block().take(pa.array(expected, type=pa.int64())))

    mixed = op.apply_predicate((col("country") == country) & (col("a") > 0))
    assert isinstance(mixed, Filter)
    assert mixed.predicate_expr is not None
    assert mixed.predicate_expr.structurally_equals(col("a") > 0)


# Characterization tests for the shared scanner helpers. Each
# scanner class is exercised through its own method so that sharing the body
# between them cannot change what it returns.

_PRUNER_SCANNERS = [_ConcreteFileStreamScanner, TextScanner, OrcScanner]
_PRUNER_SCANNER_IDS = ["file_stream", "text", "orc"]

_READ_SCHEMA_SCANNERS = [_ConcreteArrowScanner, _ConcreteFileStreamScanner, TextScanner]
_READ_SCHEMA_SCANNER_IDS = ["arrow", "file_stream", "text"]


@pytest.mark.parametrize("scanner_cls", _PRUNER_SCANNERS, ids=_PRUNER_SCANNER_IDS)
@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"partitioning": PARTITIONING},
        {"partition_predicate": col("country") == "US"},
    ],
    ids=["neither", "partitioning_only", "predicate_only"],
)
def test_create_partition_pruner_returns_none_without_both(scanner_cls, kwargs):
    scanner = scanner_cls(schema=SCHEMA, **kwargs)

    assert scanner._create_partition_pruner() is None


@pytest.mark.parametrize("scanner_cls", _PRUNER_SCANNERS, ids=_PRUNER_SCANNER_IDS)
def test_create_partition_pruner_keeps_unknown_path_values(scanner_cls):
    scanner = scanner_cls(
        schema=SCHEMA,
        partitioning=PARTITIONING,
        partition_predicate=col("country") == "US",
    )

    pruner = scanner._create_partition_pruner()

    assert isinstance(pruner, PartitionPredicatePruner)
    assert pruner.partitioning is PARTITIONING
    assert pruner.schema is SCHEMA
    assert pruner.should_include("/root/country=US/a.csv") is True
    assert pruner.should_include("/root/country=CA/b.csv") is False
    # The ``keep_unknown`` policy leaves a file whose path lacks the key to
    # the reader rather than dropping it.
    assert pruner.should_include("/root/root_file.csv") is True


@pytest.mark.parametrize(
    "scanner_cls", _READ_SCHEMA_SCANNERS, ids=_READ_SCHEMA_SCANNER_IDS
)
def test_read_schema_without_projection_returns_full_schema(scanner_cls):
    scanner = scanner_cls(schema=SCHEMA)

    assert scanner.read_schema() is SCHEMA


@pytest.mark.parametrize(
    "scanner_cls", _READ_SCHEMA_SCANNERS, ids=_READ_SCHEMA_SCANNER_IDS
)
def test_read_schema_projects_in_requested_order(scanner_cls):
    scanner = scanner_cls(schema=SCHEMA, columns=("country", "a"))

    projected = scanner.read_schema()

    assert projected.names == ["country", "a"]
    assert projected.types == [pa.string(), pa.int64()]


@pytest.mark.parametrize(
    "scanner_cls", _READ_SCHEMA_SCANNERS, ids=_READ_SCHEMA_SCANNER_IDS
)
def test_read_schema_empty_projection_returns_empty_schema(scanner_cls):
    scanner = scanner_cls(schema=SCHEMA, columns=())

    projected = scanner.read_schema()

    assert projected.names == []
    assert projected.types == []


@pytest.mark.parametrize(
    "scanner_cls", _READ_SCHEMA_SCANNERS, ids=_READ_SCHEMA_SCANNER_IDS
)
def test_read_schema_rejects_unknown_projected_column(scanner_cls):
    scanner = scanner_cls(schema=SCHEMA, columns=("a", "missing"))

    with pytest.raises(AssertionError, match="Column missing not found in schema"):
        scanner.read_schema()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
