"""Integration tests for datetime namespace expressions.

These tests require Ray and test end-to-end datetime namespace expression evaluation.
"""

import datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ray
from ray.data._internal.util import rows_same
from ray.data.expressions import col
from ray.data.tests.conftest import *  # noqa
from ray.exceptions import UserCodeException
from ray.tests.conftest import *  # noqa


class TestDatetimeNamespace:
    """Tests for datetime namespace operations."""

    def test_datetime_namespace_all_operations(self, ray_start_regular_shared):
        """Test all datetime namespace operations on a datetime column."""
        ts = datetime.datetime(2024, 1, 2, 10, 30, 0)

        ds = ray.data.from_items([{"ts": ts}])

        result_ds = (
            ds.with_column("year", col("ts").dt.year())
            .with_column("month", col("ts").dt.month())
            .with_column("day", col("ts").dt.day())
            .with_column("hour", col("ts").dt.hour())
            .with_column("minute", col("ts").dt.minute())
            .with_column("second", col("ts").dt.second())
            .with_column("date_str", col("ts").dt.strftime("%Y-%m-%d"))
            .with_column("ts_floor", col("ts").dt.floor("day"))
            .with_column("ts_ceil", col("ts").dt.ceil("day"))
            .with_column("ts_round", col("ts").dt.round("day"))
            .drop_columns(["ts"])
        )

        actual = result_ds.to_pandas()

        expected = pd.DataFrame(
            [
                {
                    "year": 2024,
                    "month": 1,
                    "day": 2,
                    "hour": 10,
                    "minute": 30,
                    "second": 0,
                    "date_str": "2024-01-02",
                    "ts_floor": pd.Timestamp("2024-01-02"),
                    "ts_ceil": pd.Timestamp("2024-01-03"),
                    # round("day") rounds to nearest day; 10:30 < 12:00 so rounds down
                    "ts_round": pd.Timestamp("2024-01-02"),
                }
            ]
        )

        assert rows_same(actual, expected)

    def test_dt_namespace_invalid_dtype_raises(self, ray_start_regular_shared):
        """Test that dt namespace on non-datetime column raises an error."""
        ds = ray.data.from_items([{"value": 1}])

        with pytest.raises(Exception):
            ds.with_column("year", col("value").dt.year()).to_pandas()

    @pytest.mark.parametrize(
        "from_table",
        [
            pytest.param(ray.data.from_arrow, id="arrow"),
            pytest.param(lambda t: ray.data.from_pandas(t.to_pandas()), id="pandas"),
        ],
    )
    def test_timezone_operations(self, ray_start_regular_shared, from_table):
        """Test localizing naive timestamps, then converting their timezone."""
        table = pa.table(
            {"ts": pa.array([datetime.datetime(2024, 1, 1), None], pa.timestamp("us"))}
        )
        utc = col("ts").dt.assume_timezone("UTC")

        actual = (
            from_table(table)
            .with_column("utc", utc)
            .with_column("new_york", utc.dt.tz_convert("America/New_York"))
            .drop_columns(["ts"])
            .to_pandas()
        )

        times = pa.array(
            [datetime.datetime(2024, 1, 1), None], pa.timestamp("us", "UTC")
        )
        expected = pa.table(
            {
                "utc": times,
                "new_york": times.cast(pa.timestamp("us", "America/New_York")),
            }
        ).to_pandas(types_mapper=pd.ArrowDtype)
        pd.testing.assert_frame_equal(actual, expected)

    def test_assume_timezone_dst_options(self, ray_start_regular_shared):
        """Test local times that New York's clocks repeat or skip."""
        ds = ray.data.from_items(
            [
                {
                    "repeated": datetime.datetime(2024, 11, 3, 1, 30),
                    "skipped": datetime.datetime(2024, 3, 10, 2, 30),
                }
            ]
        )
        for name, option in [("repeated", "ambiguous"), ("skipped", "nonexistent")]:
            ds = ds.with_column(
                name,
                col(name).dt.assume_timezone("America/New_York", **{option: "latest"}),
            )

        utc = datetime.timezone.utc
        row = ds.take_all()[0]
        assert {name: ts.astimezone(utc) for name, ts in row.items()} == {
            "repeated": datetime.datetime(2024, 11, 3, 6, 30, tzinfo=utc),
            "skipped": datetime.datetime(2024, 3, 10, 7, tzinfo=utc),
        }

    def test_tz_convert_naive_raises(self, ray_start_regular_shared):
        """Test that tz_convert doesn't treat naive timestamps as UTC."""
        ds = ray.data.from_items([{"ts": datetime.datetime(2024, 1, 1)}])

        with pytest.raises(UserCodeException, match="requires timezone-aware"):
            ds.with_column("ts", col("ts").dt.tz_convert("UTC")).to_pandas()

    def test_timezone_filter_on_read(
        self, ray_start_regular_shared, tmp_path, datasource_v2
    ):
        """Test a filter with a pushable and a non-pushable timezone function."""
        times = [datetime.datetime(2024, 1, 1, hour) for hour in (0, 12, 13)]
        pq.write_table(pa.table({"ts": times}), tmp_path / "data.parquet")
        utc = col("ts").dt.assume_timezone("UTC")
        noon = datetime.datetime(2024, 1, 1, 12, tzinfo=datetime.timezone.utc)

        ds = ray.data.read_parquet(str(tmp_path)).filter(
            expr=(utc >= noon) & (utc.dt.tz_convert("America/New_York").dt.hour() < 8)
        )

        assert ds.take_all() == [{"ts": times[1]}]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
