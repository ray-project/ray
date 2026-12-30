import os
import sys

import duckdb
import numpy as np
import pandas as pd
import pytest

import ray
from ray._common.test_utils import run_string_as_driver
from ray.data._internal.util import rows_same
from ray.exceptions import UserCodeException


def test_map_sql(ray_start_2_cpus_shared):
    ds = ray.data.from_items(
        [
            {"name": "Luna", "age": 4},
            {"name": "Rory", "age": 14},
            {"name": None, "age": 9},
        ]
    )

    actual = ds.map_sql(
        "SELECT coalesce(upper(name), 'UNKNOWN') AS name, age * 7 AS dog_years "
        "FROM batch WHERE age > 5"
    ).to_pandas()

    expected = pd.DataFrame({"name": ["RORY", "UNKNOWN"], "dog_years": [98, 63]})
    assert rows_same(actual, expected)


def test_map_sql_runs_the_query_on_each_batch(ray_start_2_cpus_shared):
    ds = ray.data.range(10, override_num_blocks=1)

    actual = ds.map_sql("SELECT count(*) AS n FROM batch", batch_size=4).to_pandas()

    assert rows_same(actual, pd.DataFrame({"n": [4, 4, 2]}))


def test_map_sql_duckdb_settings(tmp_path):
    # Its own driver and workers, in a time zone other than UTC, and unable to
    # install DuckDB extensions, as on a machine without network access: DuckDB
    # keeps them under ~/.duckdb/extensions, and here ~/.duckdb is a file.
    (tmp_path / ".duckdb").touch()
    env = {**os.environ, "HOME": str(tmp_path), "TZ": "Asia/Tokyo"}
    script = """
import pyarrow as pa
import ray

ray.init(address="local", num_cpus=2)
ds = ray.data.from_arrow(
    pa.table({"ts": pa.array([0], pa.timestamp("s", tz="Asia/Tokyo"))})
)
mapped = ds.map_sql(
    "SELECT ts, current_setting('threads') AS threads FROM batch", num_cpus=2
)
actual = pa.concat_tables(ray.get(mapped.to_arrow_refs()))
expected = pa.table(
    {
        "ts": pa.array([0], pa.timestamp("us", tz="UTC")),
        "threads": pa.array([2], pa.int64()),
    }
)
assert actual.equals(expected), actual
"""
    run_string_as_driver(script, env)


@pytest.mark.parametrize(
    "query, error, match",
    [
        pytest.param(
            "SELEC * FROM batch", duckdb.ParserException, "syntax error", id="syntax"
        ),
        pytest.param(
            "CREATE TABLE t AS SELECT * FROM batch",
            ValueError,
            "one SELECT statement",
            id="not_select",
        ),
        pytest.param(
            "SELECT 1; SELECT 2", ValueError, "one SELECT statement", id="two_selects"
        ),
        pytest.param("", ValueError, "one SELECT statement", id="empty"),
    ],
)
def test_map_sql_rejects_query(ray_start_2_cpus_shared, query, error, match):
    with pytest.raises(error, match=match):
        ray.data.range(1).map_sql(query)


def test_map_sql_rejects_extension_columns(ray_start_2_cpus_shared):
    ds = ray.data.from_numpy(np.zeros((2, 3)))

    with pytest.raises(UserCodeException, match=r"extension types.*\['data'\]"):
        ds.map_sql("SELECT * FROM batch").materialize()


def test_map_sql_without_duckdb(ray_start_2_cpus_shared, monkeypatch):
    monkeypatch.setitem(sys.modules, "duckdb", None)

    with pytest.raises(ImportError, match="pip install duckdb"):
        ray.data.range(1).map_sql("SELECT * FROM batch")


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
