"""Unit tests for the PDF DataSourceV2: readers, scanner and datasource."""

import gzip
from pathlib import Path
from typing import List

import pyarrow as pa
import pypdf
import pytest

from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
)
from ray.data._internal.datasource_v2.formats.pdf.pdf_datasource_v2 import (
    PDFDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.pdf.pdf_reader import (
    PDFDocumentReader,
    PDFPageReader,
)
from ray.data._internal.datasource_v2.formats.pdf.pdf_scanner import PDFScanner
from ray.data.tests.unit.datasource_v2.manifest_testing import manifest_of
from ray.data.tests.unit.datasource_v2.pdf_testing import write_pdf


def _rows(reader: FileStreamReader, *paths: Path) -> List[dict]:
    return pa.concat_tables(list(reader.read(manifest_of(*paths)))).to_pylist()


@pytest.mark.parametrize(
    "reader, expected",
    [
        pytest.param(
            PDFPageReader(),
            [
                {"text": "alpha", "page_number": 1},
                {"text": "", "page_number": 2},
                {"text": "gamma", "page_number": 3},
            ],
            id="page",
        ),
        pytest.param(
            PDFDocumentReader(),
            [{"text": "alpha\n\n\n\ngamma", "num_pages": 3}],
            id="document",
        ),
    ],
)
def test_reader_rows(tmp_path, reader, expected):
    path = write_pdf(tmp_path / "a.pdf", ["alpha", "", "gamma"])

    assert _rows(reader, path) == expected


def test_page_reader_stops_at_the_limit(tmp_path):
    first = write_pdf(tmp_path / "a.pdf", ["a1", "a2", "a3"])
    second = write_pdf(tmp_path / "b.pdf", ["b1"])

    assert _rows(PDFPageReader(limit=2), first, second) == [
        {"text": "a1", "page_number": 1},
        {"text": "a2", "page_number": 2},
    ]


# With a parsing budget of one token, pypdf fails to extract any page's text.
_NO_TEXT_EXTRACTION = {"stream_parsing_work_maximum_count": 1}


@pytest.mark.parametrize(
    "reader", [PDFPageReader(), PDFDocumentReader()], ids=["page", "document"]
)
def test_reader_names_the_page_whose_text_it_cant_extract(tmp_path, reader):
    path = write_pdf(tmp_path / "a.pdf", ["alpha", "beta"])

    with pypdf.apply_configuration(**_NO_TEXT_EXTRACTION):
        with pytest.raises(ValueError, match="page 1 of PDF file .*a.pdf"):
            _rows(reader, path)


@pytest.mark.parametrize(
    "reader, expected",
    [
        pytest.param(
            PDFPageReader(columns=["page_number"]),
            [{"page_number": 1}, {"page_number": 2}],
            id="page",
        ),
        pytest.param(
            PDFDocumentReader(columns=["num_pages"]), [{"num_pages": 2}], id="document"
        ),
    ],
)
def test_reader_without_the_text_column_extracts_no_text(tmp_path, reader, expected):
    path = write_pdf(tmp_path / "a.pdf", ["alpha", "beta"])

    with pypdf.apply_configuration(**_NO_TEXT_EXTRACTION):
        assert _rows(reader, path) == expected


def test_reader_reads_a_compressed_file(tmp_path):
    path = write_pdf(tmp_path / "a.pdf", ["alpha"])
    compressed = tmp_path / "a.pdf.gz"
    compressed.write_bytes(gzip.compress(path.read_bytes()))

    assert _rows(PDFPageReader(), compressed) == [{"text": "alpha", "page_number": 1}]


def test_reader_opens_a_file_encrypted_without_a_user_password(tmp_path):
    path = write_pdf(tmp_path / "a.pdf", ["alpha"], user_password="")

    assert _rows(PDFPageReader(), path) == [{"text": "alpha", "page_number": 1}]


@pytest.mark.parametrize(
    "reader", [PDFPageReader(), PDFDocumentReader()], ids=["page", "document"]
)
def test_reader_raises_on_a_file_that_needs_a_password(tmp_path, reader):
    path = write_pdf(tmp_path / "a.pdf", ["alpha"], user_password="secret")

    with pytest.raises(ValueError, match="a.pdf.*encrypted with a password"):
        _rows(reader, path)


@pytest.mark.parametrize(
    "reader", [PDFPageReader(), PDFDocumentReader()], ids=["page", "document"]
)
def test_reader_raises_on_a_file_that_is_not_a_pdf(tmp_path, reader):
    path = tmp_path / "bad.pdf"
    path.write_bytes(b"not a pdf")

    with pytest.raises(ValueError, match="Failed to read PDF file .*bad.pdf"):
        _rows(reader, path)


@pytest.mark.parametrize(
    "granularity, reader_type, data_columns",
    [
        pytest.param("page", PDFPageReader, ["text", "page_number"], id="page"),
        pytest.param(
            "document", PDFDocumentReader, ["text", "num_pages"], id="document"
        ),
    ],
)
def test_datasource_plans_the_columns_its_reader_yields(
    tmp_path, granularity, reader_type, data_columns
):
    path = write_pdf(tmp_path / "a.pdf", ["alpha"])
    datasource = PDFDatasourceV2(
        [str(path)], granularity=granularity, include_paths=True
    )

    schema = datasource.infer_schema(manifest_of(path))
    scanner = datasource.create_scanner(schema)
    reader = scanner.create_reader()
    table = pa.concat_tables(list(reader.read(manifest_of(path))))

    assert isinstance(scanner, PDFScanner)
    assert isinstance(reader, reader_type)
    assert schema.names == data_columns + ["path"]
    assert table.schema == schema


def test_datasource_rejects_an_unknown_granularity():
    with pytest.raises(ValueError, match="Unsupported granularity 'line'"):
        PDFDatasourceV2(
            ["a.pdf"], granularity="line"  # pyrefly: ignore[bad-argument-type]
        )


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
