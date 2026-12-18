import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data.expressions import col
from ray.tests.conftest import *  # noqa


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_pruned_scan_keeps_materialized_schema(
    ray_start_regular_shared_2_cpus, tmp_path, datasource_v2
):
    pq.write_table(pa.table({"k": [1], "score": [-1]}), tmp_path / "data.parquet")
    result = (
        ray.data.read_parquet(str(tmp_path / "data.parquet"))
        .filter(expr=col("score") > 0)
        .materialize()
    )
    assert result.take_all() == []
    schema = result.schema()
    assert schema is not None
    assert schema.names == ["k", "score"]
