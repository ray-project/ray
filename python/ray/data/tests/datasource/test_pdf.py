import pandas as pd
import pytest

import ray
from ray.data._internal.util import rows_same
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.tests.conftest import *  # noqa
from ray.data.tests.unit.datasource_v2.pdf_testing import write_pdf
from ray.tests.conftest import *  # noqa


@pytest.fixture
def pdf_dir(tmp_path):
    write_pdf(tmp_path / "a.pdf", ["a1", "a2"])
    write_pdf(tmp_path / "b.pdf", ["b1"])
    # Not read: its extension isn't in `file_extensions`.
    (tmp_path / "notes.txt").write_text("not a PDF")
    return tmp_path


@pytest.mark.parametrize(
    "granularity, expected",
    [
        pytest.param(
            "page",
            pd.DataFrame({"text": ["a1", "a2", "b1"], "page_number": [1, 2, 1]}),
            id="page",
        ),
        pytest.param(
            "document",
            pd.DataFrame({"text": ["a1\n\na2", "b1"], "num_pages": [2, 1]}),
            id="document",
        ),
    ],
)
def test_read_pdfs(ray_start_regular_shared, pdf_dir, granularity, expected):
    ds = ray.data.read_pdfs(str(pdf_dir), granularity=granularity)

    assert rows_same(ds.to_pandas(), expected)


def test_read_pdfs_adds_partition_and_path_columns(ray_start_regular_shared, tmp_path):
    path = write_pdf(tmp_path / "year=2024" / "a.pdf", ["a1"])

    ds = ray.data.read_pdfs(
        str(tmp_path),
        partitioning=Partitioning(PartitionStyle.HIVE),
        include_paths=True,
    )

    expected = pd.DataFrame(
        {"text": ["a1"], "page_number": [1], "year": ["2024"], "path": [str(path)]}
    )
    assert rows_same(ds.to_pandas(), expected)


@pytest.mark.parametrize(
    "granularity, num_rows",
    [pytest.param("page", 3, id="page"), pytest.param("document", 2, id="document")],
)
def test_read_pdfs_count_and_limit(
    ray_start_regular_shared, pdf_dir, granularity, num_rows
):
    ds = ray.data.read_pdfs(str(pdf_dir), granularity=granularity)

    assert (ds.count(), ds.limit(1).count()) == (num_rows, 1)


def test_read_pdfs_without_text(ray_start_regular_shared, pdf_dir):
    ds = ray.data.read_pdfs(str(pdf_dir)).select_columns(["page_number"])

    assert rows_same(ds.to_pandas(), pd.DataFrame({"page_number": [1, 2, 1]}))


def test_read_pdfs_ignores_missing_paths(ray_start_regular_shared, tmp_path):
    path = write_pdf(tmp_path / "a.pdf", ["a1"])

    ds = ray.data.read_pdfs(
        [str(path), str(tmp_path / "missing.pdf")], ignore_missing_paths=True
    )

    assert ds.count() == 1


def test_read_pdfs_fails_on_a_file_that_is_not_a_pdf(
    ray_start_regular_shared, tmp_path
):
    write_pdf(tmp_path / "a.pdf", ["a1"])
    (tmp_path / "bad.pdf").write_bytes(b"not a PDF")

    with pytest.raises(ValueError, match="Failed to read PDF file .*bad.pdf"):
        ray.data.read_pdfs(str(tmp_path)).materialize()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
