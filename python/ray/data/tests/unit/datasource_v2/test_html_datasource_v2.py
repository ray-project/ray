"""Unit tests for the HTML DataSourceV2: reader and datasource."""

import codecs
from html.parser import HTMLParser
from typing import List, Optional

import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.formats.html.html_datasource_v2 import (
    HTMLDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.html.html_reader import HTMLReader
from ray.data.tests.unit.datasource_v2.manifest_testing import manifest_of


def _row(text: str, title: Optional[str] = None, description: Optional[str] = None):
    return {"text": text, "title": title, "description": description}


def _read(tmp_path, data: bytes) -> List[dict]:
    path = tmp_path / "a.html"
    path.write_bytes(data)
    return pa.concat_tables(list(HTMLReader().read(manifest_of(path)))).to_pylist()


@pytest.mark.parametrize(
    "data, expected",
    [
        pytest.param(
            b"<html><head><title> My\n  page </title>"
            b"<meta name=Description content='About  it'>"
            b"<style>p { color: red }</style>"
            b"<script>document.write('<p>no</p>')</script></head>"
            b"<body><h1>Head</h1><p>One <b>bold</b>, <a href=x>link</a>.</p>"
            b"<p>Two\n  lines</p><ul><li>a</li><li>b</li></ul>"
            b"A &amp; B&nbsp;C<!-- comment --></body></html>",
            _row(
                "Head\nOne bold, link.\nTwo lines\na\nb\nA & B C", "My page", "About it"
            ),
            id="page",
        ),
        pytest.param(b"", _row(""), id="empty_file"),
        pytest.param(
            b"<title>Page</title><p>x<svg><title>Icon</title></svg></p>",
            _row("x", "Page"),
            id="svg_title",
        ),
        pytest.param(
            '<meta charset="shift_jis"><title>\u65e5\u672c</title><p>\u8a9e</p>'.encode(
                "shift_jis"
            ),
            _row("\u8a9e", "\u65e5\u672c"),
            id="meta_charset",
        ),
        pytest.param(
            '<meta http-equiv="Content-Type" content="text/html; charset=windows-1252">'
            "<p>caf\u00e9 \u2019</p>".encode("cp1252"),
            _row("caf\u00e9 \u2019"),
            id="http_equiv_charset",
        ),
        pytest.param(
            codecs.BOM_UTF8 + "<p>caf\u00e9</p>".encode("utf-8"),
            _row("caf\u00e9"),
            id="utf8_bom",
        ),
        pytest.param(
            "<p>caf\u00e9</p>".encode("utf-16"), _row("caf\u00e9"), id="utf16_bom"
        ),
        pytest.param(b"<p>a\xffb</p>", _row("a\ufffdb"), id="invalid_utf8"),
        pytest.param(
            "<meta charset=unknown><p>caf\u00e9</p>".encode("utf-8"),
            _row("caf\u00e9"),
            id="unknown_charset",
        ),
    ],
)
def test_reader_rows(tmp_path, data, expected):
    assert _read(tmp_path, data) == [expected]


def test_reader_names_the_file_it_cant_parse(tmp_path, monkeypatch):
    # Older Python patch releases raise this on some malformed markup.
    def fail(self, data):
        raise AssertionError("expected name token")

    monkeypatch.setattr(HTMLParser, "feed", fail)

    with pytest.raises(ValueError, match="Failed to parse HTML file .*a.html"):
        _read(tmp_path, b"<p>x</p>")


def test_datasource_plans_the_columns_its_reader_yields(tmp_path):
    # No title or description, so those columns are all null.
    path = tmp_path / "a.html"
    path.write_bytes(b"<p>x</p>")
    datasource = HTMLDatasourceV2([str(path)], include_paths=True)

    schema = datasource.infer_schema(manifest_of(path))
    reader = datasource.create_scanner(schema).create_reader()
    table = pa.concat_tables(list(reader.read(manifest_of(path))))

    assert schema.names == ["text", "title", "description", "path"]
    assert table.schema == schema


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
