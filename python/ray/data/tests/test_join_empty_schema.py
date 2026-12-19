import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data.context import ShuffleStrategy
from ray.data.expressions import col
from ray.tests.conftest import *  # noqa


@pytest.mark.parametrize(
    "configure_shuffle_method",
    [
        pytest.param((ShuffleStrategy.HASH_SHUFFLE, False), id="v1"),
        pytest.param((ShuffleStrategy.SHUFFLE_V2, False), id="v2_memory"),
        pytest.param((ShuffleStrategy.SHUFFLE_V2, True), id="v2_disk"),
    ],
    indirect=True,
)
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_join_both_scans_pruned_keeps_materialized_schema(
    ray_start_regular_shared_2_cpus, tmp_path, configure_shuffle_method, datasource_v2
):
    pq.write_table(pa.table({"k": [1], "keep": [0]}), tmp_path / "left.parquet")
    pq.write_table(pa.table({"k": [1], "score": [-1]}), tmp_path / "right.parquet")
    left = ray.data.read_parquet(str(tmp_path / "left.parquet")).filter(
        expr=col("keep") > 0
    )
    right = ray.data.read_parquet(str(tmp_path / "right.parquet")).filter(
        expr=col("score") > 0
    )
    result = left.join(right, "inner", 2, on=("k",)).materialize()
    assert result.take_all() == []
    schema = result.schema()
    assert schema is not None
    assert schema.names == ["k", "keep", "score"]
