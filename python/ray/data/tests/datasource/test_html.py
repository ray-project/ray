import pandas as pd
import pyarrow as pa
import pytest

import ray
from ray.data import Schema
from ray.data._internal.util import rows_same
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa


@pytest.fixture
def html_dir(tmp_path):
    (tmp_path / "a.html").write_text(
        "<title>A</title><meta name=description content='About A'><p>Page A</p>"
    )
    (tmp_path / "b.htm").write_text("<p>Page B</p>")
    # Not read: its extension isn't in `file_extensions`.
    (tmp_path / "notes.txt").write_text("<p>Notes</p>")
    return tmp_path


def test_read_html(ray_start_regular_shared, html_dir):
    ds = ray.data.read_html(str(html_dir))

    expected = pd.DataFrame(
        {
            "text": ["Page A", "Page B"],
            "title": ["A", None],
            "description": ["About A", None],
        }
    )
    assert rows_same(ds.to_pandas(), expected)


def test_read_html_adds_partition_and_path_columns(ray_start_regular_shared, tmp_path):
    path = tmp_path / "year=2024" / "a.html"
    path.parent.mkdir()
    path.write_text("<p>Page A</p>")

    ds = ray.data.read_html(
        str(tmp_path),
        partitioning=Partitioning(PartitionStyle.HIVE),
        include_paths=True,
    )

    expected = pd.DataFrame(
        {
            "text": ["Page A"],
            "title": [None],
            "description": [None],
            "year": ["2024"],
            "path": [str(path)],
        }
    )
    assert rows_same(ds.to_pandas(), expected)


def test_read_html_plans_and_counts_without_opening_files(
    ray_start_regular_shared, html_dir
):
    # The files aren't gzip files, so reading them as gzip fails.
    ds = ray.data.read_html(
        str(html_dir), arrow_open_stream_args={"compression": "gzip"}
    )

    expected_schema = pa.schema(
        [("text", pa.string()), ("title", pa.string()), ("description", pa.string())]
    )
    assert (ds.schema(), ds.count()) == (Schema(expected_schema), 2)
    with pytest.raises(OSError, match="inflate"):
        ds.materialize()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
