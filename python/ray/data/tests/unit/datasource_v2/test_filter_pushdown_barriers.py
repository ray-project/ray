import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.common.synthesized_columns import RowHashColumn
from ray.data._internal.datasource_v2.formats.orc.orc_scanner import OrcScanner
from ray.data._internal.datasource_v2.formats.parquet.parquet_scanner import (
    ParquetScanner,
)
from ray.data._internal.logical.interfaces import LogicalOperator
from ray.data._internal.logical.operators import ReadFiles
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.expressions import col


@pytest.mark.parametrize("scanner_cls", [ParquetScanner, OrcScanner])
@pytest.mark.parametrize(
    "options",
    [
        pytest.param({"limit": 1}, id="existing_limit"),
        pytest.param({"synthesized_columns": (RowHashColumn(),)}, id="row_hash"),
        pytest.param(
            {"synthesized_columns": (RowHashColumn(),), "columns": ("x", "row_hash")},
            id="row_hash_projected",
        ),
    ],
)
def test_data_filters_preserve_read_boundaries(scanner_cls, options):
    original = col("x") < 10
    predicate = col("x") > 0
    scanner = scanner_cls(
        schema=pa.schema([("x", pa.int64())]), predicate=original, **options
    )
    pushed, residual = scanner.push_filters(predicate)
    assert pushed is scanner
    assert residual is predicate


@pytest.mark.parametrize("scanner_cls", [ParquetScanner, OrcScanner])
@pytest.mark.parametrize("columns", [("x",), ()], ids=["row_hash_pruned", "empty"])
def test_filters_push_when_row_hash_is_projected_away(scanner_cls, columns):
    # The reader doesn't compute a synthesized column that projection removed,
    # so pushing the filter can't change any output value.
    scanner = scanner_cls(
        schema=pa.schema([("x", pa.int64())]),
        synthesized_columns=(RowHashColumn(),),
        columns=columns,
    )
    predicate = col("x") > 0
    pushed, residual = scanner.push_filters(predicate)
    assert residual is None
    assert pushed.predicate.structurally_equals(predicate)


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
