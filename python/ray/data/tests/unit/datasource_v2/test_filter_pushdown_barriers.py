import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.common.synthesized_columns import RowHashColumn
from ray.data._internal.datasource_v2.formats.orc.orc_scanner import OrcScanner
from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
    ParquetScanner,
)
from ray.data._internal.logical.interfaces import LogicalOperator, LogicalPlan
from ray.data._internal.logical.operators import Filter, ReadFiles
from ray.data._internal.logical.rules.predicate_pushdown import PredicatePushdown
from ray.data.context import DataContext
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.expressions import col


@pytest.mark.parametrize("scanner_cls", [ParquetScanner, OrcScanner])
def test_data_filters_stay_above_existing_limit(scanner_cls):
    original = col("x") < 10
    predicate = col("x") > 0
    scanner = scanner_cls(
        schema=pa.schema([("x", pa.int64())]), predicate=original, limit=1
    )
    pushed, residual = scanner.push_filters(predicate)
    assert pushed is scanner
    assert residual is predicate


@pytest.mark.parametrize("scanner_cls", [ParquetScanner, OrcScanner])
def test_data_filters_push_before_row_hash_synthesis(scanner_cls):
    # Row hashes use the reader's post-filter output positions.
    scanner = scanner_cls(
        schema=pa.schema([("x", pa.int64())]),
        synthesized_columns=(RowHashColumn(),),
    )
    predicate = col("x") > 0
    pushed, residual = scanner.push_filters(predicate)
    assert residual is None
    assert pushed.predicate.structurally_equals(predicate)


def test_declined_predicate_preserves_filter_options():
    scanner = ParquetScanner(
        schema=pa.schema([("x", pa.int64())]),
        synthesized_columns=(RowHashColumn(),),
    )
    read = ReadFiles(
        datasource_name="test",
        scanner=scanner,
        schema=scanner.read_schema(),
        parallelism=-1,
        input_dependencies=[LogicalOperator()],
    )
    # The scanner cannot filter a column it synthesizes after reading.
    op = Filter(
        predicate_expr=col("row_hash") > 0,
        input_dependencies=[read],
        ray_remote_args={"num_cpus": 2},
    )
    plan = LogicalPlan(op, DataContext.get_current())
    assert PredicatePushdown().apply(plan).dag is op


@pytest.mark.parametrize("predicate", [col("x") > 0, col("part") > 0])
def test_read_limit_precedes_data_and_partition_filters(predicate):
    schema = pa.schema([("x", pa.int64()), ("part", pa.int64())])
    scanner = ParquetScanner(
        schema=schema,
        limit=1,
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["part"]),
    )
    read = ReadFiles(
        datasource_name="test",
        scanner=scanner,
        schema=schema,
        parallelism=-1,
        input_dependencies=[LogicalOperator()],
    )
    assert read.apply_predicate(predicate) is read


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-sv", __file__]))
