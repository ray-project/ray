import datetime
import gzip
import json
import os
from typing import Any, Dict, List

import pandas as pd
import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.json as pajson
import pytest
from fsspec.implementations.http import HTTPFileSystem

import ray
from ray.data import Schema
from ray.data._internal.datasource.json_datasource import PandasJSONDatasource
from ray.data._internal.logical.operators import ReadFiles
from ray.data._internal.pandas_block import PandasBlockBuilder
from ray.data._internal.util import rows_same
from ray.data.block import BlockAccessor
from ray.data.context import DataContext
from ray.data.datasource.file_based_datasource import (
    FILE_SIZE_FETCH_PARALLELIZATION_THRESHOLD,
)
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.tests.conftest import *  # noqa
from ray.data.tests.mock_http_server import *  # noqa
from ray.data.tests.mock_http_server import json_file, json_num_rows
from ray.data.tests.util import snappy_compress
from ray.exceptions import RayTaskError
from ray.tests.conftest import *  # noqa

# Set the test timeout to 6 minutes
pytestmark = pytest.mark.timeout(360)


@pytest.fixture
def json_v2_small_chunks(restore_data_context, monkeypatch):
    """Use the V2 reader with 256-byte chunks and 1 KiB read tasks."""
    restore_data_context.use_datasource_v2 = True
    restore_data_context.target_min_block_size = 1
    restore_data_context.target_max_block_size = 1024
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", "256")


def test_json_read(
    ray_start_regular_shared,
    target_max_block_size_infinite_or_default,
    tmp_path,
    datasource_v2,
):
    df1 = pd.DataFrame({"one": [1, 2, 3], "two": ["a", "b", "c"]})
    path1 = os.path.join(tmp_path, "test1.json")
    df1.to_json(path1, orient="records", lines=True)
    ds = ray.data.read_json(path1)
    dsdf = ds.to_pandas()
    pd.testing.assert_frame_equal(df1.astype(dsdf.dtypes.to_dict()), dsdf)
    # Metadata ops.
    assert ds.count() == 3
    assert ds.schema() == Schema(pa.schema([("one", pa.int64()), ("two", pa.string())]))


def test_zipped_json_read(
    ray_start_regular_shared,
    tmp_path,
    target_max_block_size_infinite_or_default,
    datasource_v2,
):
    df1 = pd.DataFrame({"one": [1, 2, 3], "two": ["a", "b", "c"]})
    path1 = os.path.join(tmp_path, "test1.json.gz")
    df1.to_json(path1, compression="gzip", orient="records", lines=True)
    ds = ray.data.read_json(path1)
    dsdf = ds.to_pandas()
    pd.testing.assert_frame_equal(df1.astype(dsdf.dtypes.to_dict()), dsdf)
    # Metadata ops.
    assert ds.count() == 3


def test_read_json_fallback_from_pyarrow_failure(
    ray_start_regular_shared,
    local_path,
    target_max_block_size_infinite_or_default,
    datasource_v2,
):
    # Try to read this with read_json() to trigger fallback logic
    # to read bytes with json.load().
    data = [{"one": [1]}, {"one": [1, 2]}]
    path1 = os.path.join(local_path, "test1.json")
    with open(path1, "w") as f:
        json.dump(data, f)

    # pyarrow.json cannot read JSONs containing arrays of different lengths.
    from pyarrow import ArrowInvalid

    with pytest.raises(ArrowInvalid):
        pajson.read_json(path1)

    # Ray Data successfully reads this in by
    # falling back to json.load() when pyarrow fails.
    ds = ray.data.read_json(path1)
    assert ds.take_all() == data


def test_json_read_with_read_options(
    ray_start_regular_shared,
    tmp_path,
    target_max_block_size_infinite_or_default,
    datasource_v2,
):
    # Arrow's JSON ReadOptions isn't serializable in pyarrow < 8.0.0, so this test
    # covers our custom ReadOptions serializer.
    # TODO(Clark): Remove this test and our custom serializer once we require
    # pyarrow >= 8.0.0.

    df1 = pd.DataFrame({"one": [1, 2, 3], "two": ["a", "b", "c"]})
    path1 = os.path.join(tmp_path, "test1.json")
    df1.to_json(path1, orient="records", lines=True)
    ds = ray.data.read_json(
        path1,
        read_options=pajson.ReadOptions(use_threads=False, block_size=2**30),
    )
    dsdf = ds.to_pandas()
    pd.testing.assert_frame_equal(df1.astype(dsdf.dtypes.to_dict()), dsdf)
    # Test metadata ops.
    assert ds.count() == 3
    assert ds.schema() == Schema(pa.schema([("one", pa.int64()), ("two", pa.string())]))


def test_json_read_with_parse_options(
    ray_start_regular_shared,
    tmp_path,
    target_max_block_size_infinite_or_default,
    datasource_v2,
):
    # Arrow's JSON ParseOptions isn't serializable in pyarrow < 8.0.0, so this test
    # covers our custom ParseOptions serializer, similar to ReadOptions in above test.
    # TODO(chengsu): Remove this test and our custom serializer once we require
    # pyarrow >= 8.0.0.

    df1 = pd.DataFrame({"one": [1, 2, 3], "two": ["a", "b", "c"]})
    path1 = os.path.join(tmp_path, "test1.json")
    df1.to_json(path1, orient="records", lines=True)
    ds = ray.data.read_json(
        path1,
        parse_options=pajson.ParseOptions(
            explicit_schema=pa.schema([("two", pa.string())]),
            unexpected_field_behavior="ignore",
        ),
    )
    dsdf = ds.to_pandas()
    assert len(dsdf.columns) == 1
    pd.testing.assert_series_equal(df1["two"].astype(dsdf["two"].dtype), dsdf["two"])
    # Test metadata ops.
    assert ds.count() == 3
    assert ds.schema() == Schema(pa.schema([("two", pa.string())]))


def test_json_read_invalid_format_includes_path(
    ray_start_regular_shared, tmp_path, datasource_v2
):
    path = tmp_path / "malformed.json"
    path.write_text(
        """
        [
          {"name": "A", "value": 1},
          {"name": "B", "value": }
        ]
        """
    )

    with pytest.raises(
        json.JSONDecodeError,
        match="Failed to read JSON file",
    ) as exc_info:
        ray.data.read_json(str(path)).materialize()

    assert path.as_posix() in str(exc_info.value)


def test_json_read_invalid_utf8_includes_path(
    ray_start_regular_shared, tmp_path, datasource_v2
):
    path = tmp_path / "malformed_encoding.json"
    path.write_bytes(b'[{"name": "\xff"}]')

    with pytest.raises(UnicodeDecodeError) as exc_info:
        ray.data.read_json(str(path)).materialize()

    error_message = str(exc_info.value)
    assert path.as_posix() in error_message
    assert "utf-8" in error_message.lower()


@pytest.fixture
def invalid_utf8_json_path(tmp_path):
    path = tmp_path / "malformed_encoding.json"
    path.write_bytes(b'[{"name": "\xff"}]')
    return path


@pytest.mark.parametrize("datasource_v2", [False], indirect=True)
def test_json_read_invalid_utf8_raises_from_a_task_v1(
    ray_start_regular_shared, invalid_utf8_json_path, datasource_v2
):
    with pytest.raises(RayTaskError) as exc_info:
        ray.data.read_json(str(invalid_utf8_json_path)).materialize()

    assert isinstance(exc_info.value.cause, UnicodeDecodeError)


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_json_read_invalid_utf8_raises_while_planning_v2(
    ray_start_regular_shared, invalid_utf8_json_path, datasource_v2
):
    # V2 reads a file for its schema on the driver, outside a task.
    with pytest.raises(UnicodeDecodeError):
        ray.data.read_json(str(invalid_utf8_json_path)).materialize()


@pytest.mark.parametrize("filename", ["test.json", "test.json.gz"])
@pytest.mark.parametrize("datasource_v2", [False], indirect=True)
def test_json_input_files_v1(
    ray_start_regular_shared, tmp_path, datasource_v2, filename
):
    path = os.path.join(tmp_path, filename)
    pd.DataFrame({"one": [1]}).to_json(path, orient="records", lines=True)

    assert ray.data.read_json(path).input_files() == [path]


@pytest.mark.parametrize("filename", ["test.json", "test.json.gz"])
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_json_input_files_v2(
    ray_start_regular_shared, tmp_path, datasource_v2, filename
):
    path = os.path.join(tmp_path, filename)
    pd.DataFrame({"one": [1]}).to_json(path, orient="records", lines=True)

    # V2 lists files at execution time.
    assert ray.data.read_json(path).input_files() == []


@pytest.mark.parametrize(
    "content",
    [
        # Fails while estimating the chunk size.
        '{"name": "A", "value":\n',
        # Chunk-size estimation succeeds, then the actual read fails.
        '{"name": "A", "value": 1}\n' '{"name": "B", "value":\n',
    ],
)
def test_jsonl_read_invalid_format_includes_path(
    ray_start_regular_shared, tmp_path, datasource_v2, content
):
    path = tmp_path / "malformed.jsonl"
    path.write_text(content)

    with pytest.raises(
        ValueError,
        match="Failed to parse line-delimited JSON from file",
    ) as exc_info:
        ray.data.read_json(str(path), lines=True).materialize()

    assert path.as_posix() in str(exc_info.value)
    assert "Expected object or value" in str(exc_info.value)


@pytest.mark.parametrize(
    "content",
    [
        # Invalid UTF-8 during chunk-size estimation.
        b'{"name": "\xff"}\n',
        # Estimation succeeds, but streaming read encounters invalid UTF-8.
        b'{"name": "valid"}\n'
        + (b'{"name": "' + b"x" * 100 + b'"}\n') * 100
        + b'{"name": "\xff"}\n',
    ],
    ids=["chunk-size-estimation", "streaming-read"],
)
def test_jsonl_read_invalid_utf8_includes_path(
    ray_start_regular_shared, tmp_path, datasource_v2, content
):
    path = tmp_path / "malformed_encoding.jsonl"
    path.write_bytes(content)

    with pytest.raises(UnicodeDecodeError) as exc_info:
        ray.data.read_json(str(path), lines=True).materialize()

    error = exc_info.value
    assert isinstance(error, RayTaskError)
    assert isinstance(error.cause, UnicodeDecodeError)
    assert path.as_posix() in str(error)
    assert "utf-8" in str(error).lower()


@pytest.mark.parametrize("override_num_blocks", [None, 1, 3])
def test_jsonl_lists(
    ray_start_regular_shared,
    tmp_path,
    datasource_v2,
    override_num_blocks,
    target_max_block_size_infinite_or_default,
):
    """Test JSONL with mixed types and schemas."""
    data = [
        ["ray", "rocks", "hello"],
        ["oh", "no"],
        ["rocking", "with", "ray"],
    ]

    path = os.path.join(tmp_path, "test.jsonl")
    with open(path, "w") as f:
        for record in data:
            json.dump(record, f)
            f.write("\n")

    ds = ray.data.read_json(path, lines=True, override_num_blocks=override_num_blocks)
    result = ds.take_all()

    assert result[0] == {"0": "ray", "1": "rocks", "2": "hello"}
    assert result[1] == {"0": "oh", "1": "no", "2": None}
    assert result[2] == {"0": "rocking", "1": "with", "2": "ray"}


def test_jsonl_mixed_types(
    ray_start_regular_shared,
    tmp_path,
    datasource_v2,
    target_max_block_size_infinite_or_default,
):
    """Test JSONL with mixed types and schemas."""
    data = [
        {"a": 1, "b": {"c": 2}},  # Nested dict
        {"a": 1, "b": {"c": 3}},  # Nested dict
        {"a": 1, "b": {"c": {"hello": "world"}}},  # Mixed Schema
    ]

    path = os.path.join(tmp_path, "test.jsonl")
    with open(path, "w") as f:
        for record in data:
            json.dump(record, f)
            f.write("\n")

    ds = ray.data.read_json(path, lines=True)
    result = ds.take_all()

    assert result[0] == data[0]  # Dict stays as is
    assert result[1] == data[1]
    assert result[2] == data[2]


@pytest.mark.parametrize(
    "param, value",
    [
        ("filesystem", fs.LocalFileSystem()),
        ("arrow_open_stream_args", {"compression": "gzip"}),
        ("arrow_json_args", {"read_options": pajson.ReadOptions()}),
    ],
)
def test_jsonl_rejects_unsupported_args(tmp_path, param, value):
    path = os.path.join(tmp_path, "test.jsonl")
    with pytest.raises(ValueError, match=f"`{param}` is not supported"):
        ray.data.read_json(path, lines=True, **{param: value})


def test_json_write(
    ray_start_regular_shared, tmp_path, target_max_block_size_infinite_or_default
):
    input_df = pd.DataFrame({"id": [0]})
    ds = ray.data.from_blocks([input_df])

    ds.write_json(tmp_path)

    output_df = pd.concat(
        [
            pd.read_json(os.path.join(tmp_path, filename), lines=True)
            for filename in os.listdir(tmp_path)
        ]
    )

    assert rows_same(input_df, output_df)


@pytest.mark.parametrize("block_format", ["arrow", "pandas"])
@pytest.mark.parametrize(
    "pandas_json_args, expected_ts, expected_td",
    [({}, 1704110400000, 90000), ({"date_unit": "s"}, 1704110400, 90)],
)
def test_json_write_non_nanosecond_temporal_columns(
    ray_start_regular_shared,
    tmp_path,
    block_format,
    pandas_json_args,
    expected_ts,
    expected_td,
):
    # Regression test for https://github.com/ray-project/ray/issues/42920.
    ts = datetime.datetime(2024, 1, 1, 12)
    td = datetime.timedelta(seconds=90)
    units = ["s", "ms", "us", "ns"]
    table = pa.table(
        {
            **{f"ts_{u}": pa.array([ts, None], pa.timestamp(u)) for u in units},
            # The sub-millisecond part is truncated, as pandas does.
            "ts_us_submillis": pa.array(
                [ts + datetime.timedelta(microseconds=500), None], pa.timestamp("us")
            ),
            "ts_us_utc": pa.array([ts, None], pa.timestamp("us", tz="UTC")),
            **{f"td_{u}": pa.array([td, None], pa.duration(u)) for u in units},
        }
    )
    block = table if block_format == "arrow" else table.to_pandas()

    ray.data.from_blocks([block]).write_json(tmp_path, **pandas_json_args)

    [filename] = os.listdir(tmp_path)
    with open(os.path.join(tmp_path, filename)) as f:
        rows = [json.loads(line) for line in f]
    expected = {
        name: expected_ts if name.startswith("ts_") else expected_td
        for name in table.column_names
    }
    assert rows == [expected, dict.fromkeys(table.column_names)]


@pytest.mark.parametrize("block_format", ["arrow", "pandas"])
@pytest.mark.parametrize(
    "pandas_json_args, expected",
    [
        ({}, {"ts": 253402214400000, "td": 90000}),
        (
            {"date_format": "iso"},
            {"ts": "9999-12-31T00:00:00.000", "td": "P0DT0H1M30S"},
        ),
        # orient="table" writes ISO dates by default.
        (
            {"orient": "table", "lines": False},
            {"ts": "9999-12-31T00:00:00.000", "td": "P0DT0H1M30S"},
        ),
    ],
)
def test_json_write_date_outside_nanosecond_range(
    ray_start_regular_shared, tmp_path, block_format, pandas_json_args, expected
):
    # 9999-12-31 can't be stored in nanoseconds, so it must be written without
    # converting the column to nanoseconds.
    table = pa.table(
        {
            "ts": pa.array([datetime.datetime(9999, 12, 31)], pa.timestamp("us")),
            "td": pa.array([datetime.timedelta(seconds=90)], pa.duration("s")),
        }
    )
    block = table if block_format == "arrow" else table.to_pandas()

    ray.data.from_blocks([block]).write_json(tmp_path, **pandas_json_args)

    [filename] = os.listdir(tmp_path)
    with open(os.path.join(tmp_path, filename)) as f:
        written = json.loads(f.read())
    [row] = written["data"] if "data" in written else [written]
    assert {"ts": row["ts"], "td": row["td"]} == expected


@pytest.mark.parametrize("block_format", ["arrow", "pandas"])
@pytest.mark.parametrize(
    "date_unit, expected",
    [
        ("ms", [1704067200000, 253402214400000, None]),
        ("s", [1704067200, 253402214400, None]),
    ],
)
def test_json_write_date_columns(
    ray_start_regular_shared, tmp_path, block_format, date_unit, expected
):
    # pandas 3 raises NotImplementedError on Arrow-backed date columns, and
    # pandas < 3 overflows on dates after 2262.
    dates = [datetime.date(2024, 1, 1), datetime.date(9999, 12, 31), None]
    table = pa.table(
        {"d32": pa.array(dates, pa.date32()), "d64": pa.array(dates, pa.date64())}
    )
    if block_format == "arrow":
        block = table
    else:
        block = table.to_pandas(types_mapper=pd.ArrowDtype)

    ray.data.from_blocks([block]).write_json(tmp_path, date_unit=date_unit)

    [filename] = os.listdir(tmp_path)
    with open(os.path.join(tmp_path, filename)) as f:
        rows = [json.loads(line) for line in f]
    assert rows == [{"d32": value, "d64": value} for value in expected]


@pytest.mark.parametrize("block_format", ["arrow", "pandas"])
@pytest.mark.parametrize(
    "date_unit, expected",
    [
        ("ms", [1704067200000, -86400000]),
        ("s", [1704067200, -86400]),
    ],
)
def test_json_write_date64_time_of_day(
    ray_start_regular_shared, tmp_path, block_format, date_unit, expected
):
    # date64 values that aren't whole days are written as the day they fall in,
    # like pandas < 3 does.
    table = pa.table({"d": pa.array([1704067200123, -1], pa.date64())})
    if block_format == "arrow":
        block = table
    else:
        block = table.to_pandas(types_mapper=pd.ArrowDtype)

    ray.data.from_blocks([block]).write_json(tmp_path, date_unit=date_unit)

    [filename] = os.listdir(tmp_path)
    with open(os.path.join(tmp_path, filename)) as f:
        rows = [json.loads(line) for line in f]
    assert rows == [{"d": value} for value in expected]


@pytest.mark.parametrize("override_num_blocks", [None, 2])
def test_json_roundtrip(
    ray_start_regular_shared,
    tmp_path,
    override_num_blocks,
    target_max_block_size_infinite_or_default,
    datasource_v2,
):
    df = pd.DataFrame({"one": [1, 2, 3], "two": ["a", "b", "c"]})

    ds = ray.data.from_pandas([df], override_num_blocks=override_num_blocks)
    ds.write_json(tmp_path)

    ds2 = ray.data.read_json(tmp_path)
    ds2df = ds2.to_pandas()
    assert rows_same(ds2df, df)
    for entry in ds2._execute().blocks:
        assert (
            # pyrefly: ignore[no-matching-overload]
            BlockAccessor.for_block(ray.get(entry.ref)).size_bytes()
            == entry.metadata.size_bytes
        )


def test_json_read_small_file_unit_block_size(
    ray_start_regular_shared,
    tmp_path,
    target_max_block_size_infinite_or_default,
    datasource_v2,
):
    """Test reading a small JSON file with unit block_size."""

    df1 = pd.DataFrame({"one": [1, 2, 3], "two": ["a", "b", "c"]})
    path1 = os.path.join(tmp_path, "test1.json")
    df1.to_json(path1, orient="records", lines=True)
    ds = ray.data.read_json(path1, read_options=pajson.ReadOptions(block_size=1))
    dsdf = ds.to_pandas()
    pd.testing.assert_frame_equal(df1.astype(dsdf.dtypes.to_dict()), dsdf)
    # Test metadata ops.
    assert ds.count() == 3
    assert ds.schema() == Schema(pa.schema([("one", pa.int64()), ("two", pa.string())]))


def test_json_read_file_larger_than_block_size(
    ray_start_regular_shared,
    tmp_path,
    target_max_block_size_infinite_or_default,
    datasource_v2,
):
    """Test reading a JSON file larger than the block size."""
    block_size = 1024
    num_chars = 2500
    num_rows = 3
    df2 = pd.DataFrame(
        {
            "one": ["a" * num_chars for _ in range(num_rows)],
            "two": ["b" * num_chars for _ in range(num_rows)],
        }
    )
    path2 = os.path.join(tmp_path, "test2.json")
    df2.to_json(path2, orient="records", lines=True)
    ds = ray.data.read_json(
        path2, read_options=pajson.ReadOptions(block_size=block_size)
    )
    dsdf = ds.to_pandas()
    pd.testing.assert_frame_equal(df2.astype(dsdf.dtypes.to_dict()), dsdf)
    # Test metadata ops.
    assert ds.count() == num_rows
    assert ds.schema() == Schema(
        pa.schema([("one", pa.string()), ("two", pa.string())])
    )


def test_json_read_negative_block_size_fallback(
    ray_start_regular_shared,
    tmp_path,
    target_max_block_size_infinite_or_default,
    datasource_v2,
):
    """Test reading JSON with negative block_size triggers fallback to json.load()."""

    df3 = pd.DataFrame({"one": [1, 2, 3], "two": ["a", "b", "c"]})
    path3 = os.path.join(tmp_path, "test3.json")
    df3.to_json(path3, orient="records", lines=True)

    # Negative Buffer Size, fails with arrow but succeeds in fallback to json.load()
    ds = ray.data.read_json(path3, read_options=pajson.ReadOptions(block_size=-1))
    dsdf = ds.to_pandas()
    pd.testing.assert_frame_equal(df3.astype(dsdf.dtypes.to_dict()), dsdf)


def test_json_read_zero_block_size_failure(
    ray_start_regular_shared,
    tmp_path,
    target_max_block_size_infinite_or_default,
    datasource_v2,
):
    """Test reading JSON with zero block_size fails in both arrow and fallback."""

    df3 = pd.DataFrame({"one": [1, 2, 3], "two": ["a", "b", "c"]})
    path3 = os.path.join(tmp_path, "test3.json")
    df3.to_json(path3, orient="records", lines=True)

    # Zero Buffer Size, fails with arrow and fails in fallback to json.load()
    with pytest.raises(json.decoder.JSONDecodeError, match="Extra data"):
        ds = ray.data.read_json(path3, read_options=pajson.ReadOptions(block_size=0))
        dsdf = ds.to_pandas()
        assert dsdf.equals(df3)


@pytest.mark.parametrize("min_rows_per_file", [5, 10, 50])
def test_write_min_rows_per_file(
    tmp_path,
    ray_start_regular_shared,
    min_rows_per_file,
    target_max_block_size_infinite_or_default,
):
    ray.data.range(100, override_num_blocks=20).write_json(
        tmp_path, min_rows_per_file=min_rows_per_file
    )

    for filename in os.listdir(tmp_path):
        with open(os.path.join(tmp_path, filename), "r") as file:
            num_rows_written = len(file.read().splitlines())
            assert num_rows_written == min_rows_per_file


def test_mixed_gzipped_json_files(
    ray_start_regular_shared, tmp_path, target_max_block_size_infinite_or_default
):
    # Create a non-empty gzipped JSON file
    non_empty_file_path = os.path.join(tmp_path, "non_empty.json.gz")
    data = [{"col1": "value1", "col2": "value2", "col3": "value3"}]
    with gzip.open(non_empty_file_path, "wt", encoding="utf-8") as f:
        for record in data:
            json.dump(record, f)
            f.write("\n")

    # Create an empty gzipped JSON file
    empty_file_path = os.path.join(tmp_path, "empty.json.gz")
    with gzip.open(empty_file_path, "wt", encoding="utf-8"):
        pass  # Write nothing to create an empty file

    # Attempt to read both files with Ray
    ds = ray.data.read_json(
        [non_empty_file_path, empty_file_path],
        arrow_open_stream_args={"compression": "gzip"},
    )

    # The dataset should only contain data from the non-empty file
    assert ds.count() == 1
    # Iterate through each row in the dataset and compare with the expected data
    for row in ds.iter_rows():
        assert row == data[0], f"Row {row} does not match expected {data[0]}"

    # Verify the data content using take
    retrieved_data = ds.take(1)[0]
    assert (
        retrieved_data == data[0]
    ), f"Retrieved data {retrieved_data} does not match expected {data[0]}."


def test_json_with_http_path_parallelization(
    ray_start_regular_shared,
    httpserver,
    target_max_block_size_infinite_or_default,
    datasource_v2,
):
    num_files = FILE_SIZE_FETCH_PARALLELIZATION_THRESHOLD
    urls = []
    for i in range(num_files):
        httpserver.expect_request(f"/file{i}.json").respond_with_json({"id": i})
        urls.append(httpserver.url_for(f"/file{i}.json"))

    ds = ray.data.read_json(urls)
    actual_rows = ds.take_all()

    expected_rows = [{"id": i} for i in range(num_files)]
    assert sorted(actual_rows, key=lambda row: row["id"]) == sorted(
        expected_rows, key=lambda row: row["id"]
    )


@pytest.mark.parametrize(
    "file_name,lines", [("data.jsonl", False), ("data.json", True)]
)
def test_read_json_v2_splits_json_lines_files(
    ray_start_regular_shared, tmp_path, json_v2_small_chunks, file_name, lines
):
    path = tmp_path / file_name
    path.write_text("".join(json.dumps({"id": i}) + "\n" for i in range(1000)))

    ds = ray.data.read_json(str(path), lines=lines, include_paths=True).materialize()
    rows = ds.take_all()

    assert ds.num_blocks() > 1
    assert sorted(row["id"] for row in rows) == list(range(1000))
    assert {row["path"] for row in rows} == {str(path)}


_RAGGED_LINES_ROWS: List[Dict[str, Any]] = [
    {"0": 1, "1": 2, "2": None},
    {"0": 3, "1": 4, "2": 5.0},
]


@pytest.mark.parametrize(
    "rows,expected",
    [
        pytest.param(
            [{"code": 1}, {"code": "A1"}] * 100,
            [{"code": 1}, {"code": "A1"}] * 100,
            id="mixed_types",
        ),
        pytest.param(
            [[1, 2], [3, 4, 5]] * 100,
            _RAGGED_LINES_ROWS * 100,
            id="array_lines",
        ),
        pytest.param(
            [{"a": {"b": 1}}, {"a": 5}] * 100,
            [{"a": {"b": 1}}, {"a": 5}] * 100,
            id="key_changes_type",
        ),
        pytest.param(
            [{"a": {"b": i}} for i in range(200)],
            [{"a": {"b": i}} for i in range(200)],
            id="nested_dict",
        ),
    ],
)
def test_read_json_lines_v2_reads_what_pandas_reads(
    ray_start_regular_shared, tmp_path, json_v2_small_chunks, rows, expected
):
    path = tmp_path / "data.jsonl"
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))

    df = ray.data.read_json(str(path), lines=True).to_pandas()

    actual = df.astype(object).where(df.notna(), None).to_dict("records")
    assert sorted(map(json.dumps, actual)) == sorted(map(json.dumps, expected))


def test_read_json_lines_v2_applies_projection_limit_and_path(
    ray_start_regular_shared, tmp_path, json_v2_small_chunks
):
    path = tmp_path / "data.jsonl"
    path.write_text(
        "".join(json.dumps({"id": i, "s": "x" * 20}) + "\n" for i in range(500))
    )

    ds = (
        ray.data.read_json(str(path), lines=True, include_paths=True)
        .select_columns(["path", "id"])
        .limit(10)
    )

    rows = ds.take_all()
    assert len(rows) == 10
    assert {tuple(row) for row in rows} == {("path", "id")}
    assert {row["path"] for row in rows} == {str(path)}


def test_read_json_lines_v2_streams_compressed_files(
    ray_start_regular_shared, tmp_path, json_v2_small_chunks
):
    path = tmp_path / "data.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write("".join(json.dumps({"id": i}) + "\n" for i in range(5000)))

    ds = ray.data.read_json(str(path), lines=True)

    assert sorted(row["id"] for row in ds.take_all()) == list(range(5000))


def test_read_json_lines_v2_skips_blank_lines(
    ray_start_regular_shared, tmp_path, json_v2_small_chunks
):
    path = tmp_path / "data.jsonl"
    path.write_text(
        "".join(json.dumps({"id": i}) + "\n" for i in range(50)) + "\n" * 500
    )

    ds = ray.data.read_json(str(path), lines=True)

    assert sorted(row["id"] for row in ds.take_all()) == list(range(50))


@pytest.mark.parametrize("lines", [False, True])
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_read_json_uses_v2(ray_start_regular_shared, tmp_path, datasource_v2, lines):
    path = tmp_path / "data.jsonl"
    path.write_text('{"id": 1}\n')

    ds = ray.data.read_json(str(path), lines=lines)

    assert isinstance(ds._logical_plan.dag, ReadFiles)


@pytest.mark.parametrize(
    "kwargs,match",
    [
        pytest.param(
            {"arrow_open_stream_args": {"foo": 1}},
            r"arrow_open_stream_args \['foo'\].*\['buffer_size', 'compression'\]",
            id="stream",
        ),
        pytest.param(
            {"memory_pool": pa.default_memory_pool()},
            r"arrow_json_args \['memory_pool'\].*\['parse_options', 'read_options'\]",
            id="memory_pool",
        ),
    ],
)
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_read_json_v2_rejects_unsupported_args(tmp_path, datasource_v2, kwargs, match):
    path = tmp_path / "data.jsonl"
    path.write_text('{"id": 1}\n')

    with pytest.raises(ValueError, match=match):
        ray.data.read_json(str(path), **kwargs)


# Larger than every test file, so each is read whole.
_MiB = str(1024 * 1024)
_IDS_JSONL = "".join(json.dumps({"id": i}) + "\n" for i in range(100)).encode()


@pytest.mark.parametrize(
    "filename,compress,open_stream_args,chunk_bytes",
    [
        # Only ``.jsonl`` files are split when ``lines=False``.
        pytest.param(
            "data.jsonl", gzip.compress, {"compression": "gzip"}, "64", id="gzip_split"
        ),
        pytest.param(
            "data.json",
            gzip.compress,
            {"compression": "gzip", "buffer_size": 1024},
            _MiB,
            id="gzip_whole",
        ),
        pytest.param(
            "data.json",
            snappy_compress,
            {"compression": "snappy"},
            _MiB,
            id="snappy",
        ),
    ],
)
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_read_json_v2_decompresses_with_given_compression(
    ray_start_regular_shared,
    tmp_path,
    datasource_v2,
    monkeypatch,
    filename,
    compress,
    open_stream_args,
    chunk_bytes,
):
    monkeypatch.setenv("RAY_DATA_LINE_CHUNK_BYTES", chunk_bytes)
    # No codec extension, so only ``compression`` names the codec.
    path = tmp_path / filename
    path.write_bytes(compress(_IDS_JSONL))

    ds = ray.data.read_json(str(path), arrow_open_stream_args=open_stream_args)

    assert isinstance(ds._logical_plan.dag, ReadFiles)
    assert sorted(row["id"] for row in ds.take_all()) == list(range(100))


@pytest.mark.parametrize("datasource_v2", [False], indirect=True)
def test_read_json_uses_v1_when_v2_is_off(
    ray_start_regular_shared, tmp_path, datasource_v2
):
    path = tmp_path / "data.jsonl"
    path.write_text('{"id": 1}\n')

    assert not isinstance(ray.data.read_json(str(path))._logical_plan.dag, ReadFiles)


@pytest.mark.parametrize(
    "text,column,expected",
    [
        pytest.param(
            "".join(json.dumps({"a": i}) + "\n" for i in range(200_000))
            + json.dumps({"a": -1, "late": "x"})
            + "\n",
            "late",
            ["x"],
            id="jsonl_key_after_the_sample",
        ),
        pytest.param(
            json.dumps([{"s": "x" * 1000}] * 1100),
            "s",
            ["x" * 1000] * 1100,
            id="array_over_the_sample",
        ),
    ],
)
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_read_json_selects_a_column_the_planning_sample_lacks(
    ray_start_regular_shared, tmp_path, datasource_v2, text, column, expected
):
    path = tmp_path / "data.jsonl" if column == "late" else tmp_path / "data.json"
    path.write_text(text)

    ds = ray.data.read_json(str(path)).select_columns([column])

    assert ds.columns() == [column]
    assert [v for v in ds.to_pandas()[column] if pd.notna(v)] == expected


@pytest.mark.parametrize("select", [None, ["id"], ["path", "country"]])
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_read_json_lines_matches_the_arrow_reader(
    ray_start_regular_shared, tmp_path, datasource_v2, select
):
    for country in ("US", "CA"):
        (tmp_path / f"country={country}").mkdir()
        (tmp_path / f"country={country}" / "a.jsonl").write_text(
            "".join(json.dumps({"id": i, "name": f"n{i}"}) + "\n" for i in range(50))
        )

    def read(lines):
        ds = ray.data.read_json(
            str(tmp_path),
            lines=lines,
            include_paths=True,
            partitioning=Partitioning(PartitionStyle.HIVE),
        )
        return (ds if select is None else ds.select_columns(select)).to_pandas()

    assert rows_same(read(lines=True), read(lines=False))


@pytest.mark.parametrize("lines", [False, True])
@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
def test_read_json_limit(ray_start_regular_shared, tmp_path, datasource_v2, lines):
    path = tmp_path / "data.jsonl"
    path.write_text("".join(json.dumps({"id": i}) + "\n" for i in range(100)))

    rows = ray.data.read_json(str(path), lines=lines).limit(7).take_all()

    assert [row["id"] for row in rows] == list(range(7))


def test_read_json_v2_keeps_a_key_first_seen_late_in_a_chunk(
    ray_start_regular_shared, tmp_path, monkeypatch
):
    # pyarrow.dataset infers a JSON fragment's schema from its first 1 MiB
    # block; the V2 reader must not drop a key that first appears after it.
    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", True)
    path = tmp_path / "data.jsonl"
    rows = [{"a": i} for i in range(200_000)] + [{"a": -1, "late": "x"}]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))

    late = ray.data.read_json(str(path)).filter(lambda row: row["a"] == -1).take_all()

    assert late == [{"a": -1, "late": "x"}]


def test_read_json_v2_lines_reports_the_file_of_a_bad_line(
    ray_start_regular_shared, tmp_path, monkeypatch
):
    monkeypatch.setattr(DataContext.get_current(), "use_datasource_v2", True)
    path = tmp_path / "malformed.jsonl"
    path.write_text('{"name": "A", "value": 1}\n{"name": "B", "value":\n')

    with pytest.raises(
        ValueError, match="Failed to parse line-delimited JSON from file"
    ) as exc_info:
        ray.data.read_json(str(path), lines=True).materialize()

    assert path.as_posix() in str(exc_info.value)


class TestPandasJSONDatasource:
    @pytest.mark.parametrize(
        "data",
        [{"a": []}, {"a": [1]}, {"a": [1, 2, 3]}],
        ids=["empty", "single", "multiple"],
    )
    @pytest.mark.parametrize(
        "compression,filename",
        [("gzip", "test.json.gz"), ("infer", "test.json")],  # infer = default
    )
    def test_read_stream(
        self,
        data,
        tmp_path,
        compression,
        filename,
        target_max_block_size_infinite_or_default,
    ):
        # Setup test file.
        df = pd.DataFrame(data)
        path = os.path.join(tmp_path, filename)
        df.to_json(path, orient="records", lines=True, compression=compression)

        # Setup datasource.
        local_filesystem = fs.LocalFileSystem()
        source = PandasJSONDatasource(
            path, target_output_size_bytes=1, filesystem=local_filesystem
        )

        # Read stream.
        block_builder = PandasBlockBuilder()
        with source._open_input_source(local_filesystem, path) as f:
            for block in source._read_stream(f, path):
                block_builder.add_block(block)
        block = block_builder.build()

        # Verify.
        assert rows_same(block, df)

    def test_read_stream_with_target_output_size_bytes(
        self, tmp_path, target_max_block_size_infinite_or_default
    ):
        # Setup test file. It contains 16 lines, each line is 8 MiB.
        df = pd.DataFrame({"data": ["a" * 8 * 1024 * 1024] * 16})
        path = os.path.join(tmp_path, "test.json")
        df.to_json(path, orient="records", lines=True)

        # Setup datasource. It should read 32 MiB (4 lines) per output.
        local_filesystem = fs.LocalFileSystem()
        source = PandasJSONDatasource(
            path,
            target_output_size_bytes=32 * 1024 * 1024,
            filesystem=local_filesystem,
        )

        # Read stream.
        block_builder = PandasBlockBuilder()
        with source._open_input_source(local_filesystem, path) as f:
            for block in source._read_stream(f, path):
                assert len(block) == 4
                block_builder.add_block(block)
        block = block_builder.build()

        # Verify.
        assert rows_same(block, df)

    def test_read_stream_with_advanced_file_pointer(
        self, tmp_path, target_max_block_size_infinite_or_default
    ):
        # Setup test file.
        df = pd.DataFrame({"one": [1, 2, 3], "two": ["a", "b", "c"]})
        path = os.path.join(tmp_path, "test.json")
        df.to_json(path, orient="records", lines=True)

        # Setup datasource.
        local_filesystem = fs.LocalFileSystem()
        source = PandasJSONDatasource(
            path, target_output_size_bytes=1, filesystem=local_filesystem
        )

        # Simulate retrying a stream read on a file handle that was already consumed.
        block_builder = PandasBlockBuilder()
        with source._open_input_source(local_filesystem, path) as f:
            f.read(1)
            for block in source._read_stream(f, path):
                block_builder.add_block(block)
        block = block_builder.build()

        # Verify.
        assert rows_same(block, df)


@pytest.mark.parametrize("filesystem", [HTTPFileSystem(), None], ids=["fsspec", "auto"])
@pytest.mark.parametrize("num_paths", [1, 2])
def test_read_json_http_file_system(
    ray_start_regular_shared, http_server, datasource_v2, filesystem, num_paths
):
    """The server sends no ``Content-Length``, so the filesystem reports no size
    for the file and V2 must read it whole, not skip it."""
    ds = ray.data.read_json([json_file] * num_paths, filesystem=filesystem)

    assert isinstance(ds._logical_plan.dag, ReadFiles) == datasource_v2
    ids = sorted(row["id"] for row in ds.take_all())
    assert ids == sorted(list(range(json_num_rows)) * num_paths)


@pytest.mark.parametrize("datasource_v2", [True], indirect=True)
@pytest.mark.parametrize("num_paths", [1, 2])
def test_read_json_lines_http_file_system(
    ray_start_regular_shared, http_server, datasource_v2, num_paths
):
    """V2 only: V1's pandas reader fails on this file with "Cannot seek streaming
    HTTP file", because it can't read a file whose size is unknown."""
    ds = ray.data.read_json([json_file] * num_paths, lines=True)

    assert isinstance(ds._logical_plan.dag, ReadFiles)
    ids = sorted(row["id"] for row in ds.take_all())
    assert ids == sorted(list(range(json_num_rows)) * num_paths)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
