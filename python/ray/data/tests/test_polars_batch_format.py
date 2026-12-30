import subprocess
import sys
from typing import List

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from polars.testing import assert_frame_equal

import ray
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa


@pytest.mark.parametrize("block_type", ["arrow", "pandas"])
def test_take_and_iter_batches_polars(ray_start_regular_shared, block_type):
    df = pd.DataFrame({"id": [0, 1, 2, 3], "s": ["a", "b", None, "d"]})
    if block_type == "pandas":
        ds = ray.data.from_pandas(df)
    else:
        ds = ray.data.from_arrow(pa.Table.from_pandas(df, preserve_index=False))
    expected = pl.DataFrame({"id": [0, 1, 2, 3], "s": ["a", "b", None, "d"]})

    batch = ds.take_batch(4, batch_format="polars")
    assert isinstance(batch, pl.DataFrame)
    assert_frame_equal(batch, expected)

    batches: List[pl.DataFrame] = []
    for b in ds.iter_batches(batch_size=3, batch_format="polars"):
        assert isinstance(b, pl.DataFrame)
        batches.append(b)
    assert [len(b) for b in batches] == [3, 1]
    assert_frame_equal(pl.concat(batches), expected)


def test_polars_batch_format_rejects_tensor_columns(ray_start_regular_shared):
    # Polars would turn a (2, 2) tensor column into a flat list column.
    ds = ray.data.range_tensor(4, shape=(2, 2))
    with pytest.raises(ValueError, match="Column 'data' has type ArrowTensorType"):
        ds.take_batch(batch_format="polars")


def test_map_batches_polars_in_and_out(ray_start_regular_shared):
    def add_one(df):
        assert isinstance(df, pl.DataFrame)
        return df.with_columns(pl.col("id") + 1)

    ds = ray.data.range(10, override_num_blocks=2)
    out = ds.map_batches(add_one, batch_format="polars", batch_size=3)
    assert sorted(row["id"] for row in out.take_all()) == list(range(1, 11))


@pytest.mark.parametrize("batch_format", ["numpy", "pandas", "pyarrow"])
def test_map_batches_udf_returns_polars(ray_start_regular_shared, batch_format):
    def double(batch):
        return (pl.Series("id", batch["id"]) * 2).to_frame()

    ds = ray.data.range(5, override_num_blocks=1)
    out = ds.map_batches(double, batch_format=batch_format)
    assert sorted(row["id"] for row in out.take_all()) == [0, 2, 4, 6, 8]


def test_map_batches_polars_empty_output(ray_start_regular_shared):
    def drop_all(df):
        return df.filter(pl.col("id") < 0)

    ds = ray.data.range(5).map_batches(drop_all, batch_format="polars")
    assert ds.count() == 0
    assert ds.schema().names == ["id"]


def test_map_groups_polars(ray_start_regular_shared):
    def total(df):
        return df.select(pl.col("g").first(), pl.col("v").sum())

    ds = ray.data.from_items([{"g": i % 2, "v": i} for i in range(6)])
    out = ds.groupby("g").map_groups(total, batch_format="polars")
    assert sorted(out.take_all(), key=lambda row: row["g"]) == [
        {"g": 0, "v": 6},
        {"g": 1, "v": 9},
    ]


def test_map_batches_rejects_lazyframe(ray_start_regular_shared):
    def lazy(df):
        return df.lazy()

    ds = ray.data.range(3).map_batches(lazy, batch_format="polars", max_retries=0)
    with pytest.raises(ValueError, match="LazyFrame"):
        ds.materialize()


def test_non_polars_batches_dont_import_polars():
    # Checking a batch's type runs on every batch, so it must not import polars.
    code = (
        "import sys\n"
        "import pandas as pd\n"
        "from ray.data.block import BlockAccessor\n"
        "from ray.data._internal.planner.plan_udf_map_op import "
        "_validate_batch_output\n"
        "batch = pd.DataFrame({'id': [1]})\n"
        "_validate_batch_output(batch)\n"
        "BlockAccessor.batch_to_block(batch)\n"
        "assert 'polars' not in sys.modules\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
