"""Reads under the actor-only backend."""
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray


def test_count_over_parquet(ray_start_2_cpus_shared, tmp_path, datasource_v2):
    """``count()`` over Parquet runs. Under DataSourceV2 the count is served
    from file footers by a map op that inherits the read's remote args, so the
    read must not carry a default scheduling strategy that op rejects."""
    pq.write_table(pa.table({"id": list(range(10))}), tmp_path / "a.parquet")

    assert ray.data.read_parquet(str(tmp_path)).count() == 10


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
