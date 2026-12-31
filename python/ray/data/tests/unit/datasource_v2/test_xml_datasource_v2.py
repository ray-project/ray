"""Unit tests for the XML DataSourceV2: reader, scanner and datasource."""

import gzip
import io
from pathlib import Path
from typing import List, Optional

import pyarrow as pa
import pytest

from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource_v2.formats.xml.xml_datasource_v2 import (
    XMLDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.xml.xml_reader import XMLReader
from ray.data._internal.datasource_v2.formats.xml.xml_scanner import XMLScanner
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.tests.unit.datasource_v2.manifest_testing import manifest_of


def _write(path: Path, xml: str, encoding: str = "utf-8") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(xml.encode(encoding))
    return path


def _read(reader: XMLReader, *paths: Path) -> pa.Table:
    return pa.concat_tables(list(reader.read(manifest_of(*paths))))


@pytest.mark.parametrize(
    "xml, record_tag, expected",
    [
        pytest.param(
            '<r><row id="1"><name>x</name><size unit="cm">3</size></row></r>',
            "row",
            [{"@id": "1", "name": "x", "size": "3", "size.@unit": "cm"}],
            id="attributes_and_children",
        ),
        pytest.param(
            "<r><row><a><b><c>deep</c></b></a></row></r>",
            "row",
            [{"a.b.c": "deep"}],
            id="nested_children",
        ),
        pytest.param(
            "<r><row><tag>x</tag><tag>y</tag></row><row><tag>z</tag></row><row/></r>",
            "row",
            [{"tag": ["x", "y"]}, {"tag": ["z"]}, {"tag": None}],
            id="repeated_tag_is_a_list_in_every_row",
        ),
        pytest.param(
            "<r><row><author><name>A</name><email>a@x</email></author>"
            "<author><name>B</name></author></row></r>",
            "row",
            [{"author.name": ["A", "B"], "author.email": ["a@x", None]}],
            id="repeated_elements_stay_grouped",
        ),
        pytest.param(
            "<r><row><author><alias>a1</alias><alias>a2</alias></author>"
            "<author><alias>b1</alias></author><author/></row></r>",
            "row",
            [{"author.alias": [["a1", "a2"], ["b1"], None]}],
            id="repetition_inside_repetition",
        ),
        pytest.param(
            '<r><row lang="en">Hello, <b>big</b>world</row></r>',
            "row",
            [{"#text": "Hello, world", "@lang": "en", "b": "big"}],
            id="record_text_and_mixed_content",
        ),
        pytest.param(
            "<r>\n  <row>\n    <name>  Alice  </name>\n    <nick/>\n  </row>\n"
            "  <row><nick>Al</nick></row>\n</r>",
            "row",
            [{"name": "Alice", "nick": None}, {"name": None, "nick": "Al"}],
            id="whitespace_and_empty_elements",
        ),
        pytest.param(
            "<doc><head><row-count>2</row-count></head>"
            "<group><row><v>1</v></row></group><row><v>2</v></row></doc>",
            "row",
            [{"v": "1"}, {"v": "2"}],
            id="records_at_any_depth",
        ),
        pytest.param(
            "<r><row><v>1</v><row><v>2</v></row></row></r>",
            "row",
            [{"v": "1", "row.v": "2"}],
            id="record_inside_a_record",
        ),
        pytest.param(
            '<r xmlns="urn:a" xmlns:x="urn:x"><row x:id="1"><n>v</n></row></r>',
            "{urn:a}row",
            [{"@{urn:x}id": "1", "{urn:a}n": "v"}],
            id="namespaces",
        ),
    ],
)
def test_reader_rows(tmp_path, xml, record_tag, expected):
    path = _write(tmp_path / "a.xml", xml)

    assert _read(XMLReader(record_tag=record_tag), path).to_pylist() == expected


def test_reader_types_each_column_by_its_repeated_tags(tmp_path):
    path = _write(
        tmp_path / "a.xml",
        "<r><row><title>t</title><author><alias>a1</alias><alias>a2</alias>"
        "</author><author/></row><row><title>u</title></row></r>",
    )

    table = _read(XMLReader(record_tag="row"), path)

    assert table.schema == pa.schema(
        [
            ("title", pa.string()),
            ("author.alias", pa.list_(pa.list_(pa.string()))),
        ]
    )


@pytest.mark.parametrize(
    "xml, encoding",
    [
        pytest.param('<?xml version="1.0"?><r><row>café</row></r>', "utf-8-sig"),
        pytest.param(
            '<?xml version="1.0" encoding="UTF-16"?><r><row>café</row></r>', "utf-16"
        ),
        pytest.param(
            '<?xml version="1.0" encoding="ISO-8859-1"?><r><row>café</row></r>',
            "latin-1",
        ),
    ],
    ids=["utf8_bom", "utf16", "latin1"],
)
def test_reader_takes_the_encoding_from_the_file(tmp_path, xml, encoding):
    path = _write(tmp_path / "a.xml", xml, encoding)

    assert _read(XMLReader(record_tag="row"), path).to_pylist() == [{"#text": "café"}]


@pytest.mark.parametrize(
    "content, error",
    [
        pytest.param(b"<r><row><v>1</v></r>", "mismatched tag", id="malformed"),
        pytest.param(b"", "no element found", id="empty"),
        pytest.param(
            '<?xml version="1.0" encoding="Shift_JIS"?><r><row>日本</row></r>'.encode(
                "shift_jis"
            ),
            "multi-byte encodings are not supported",
            id="multi_byte_encoding",
        ),
        pytest.param(
            b'<?xml version="1.0"?><!DOCTYPE r [<!ENTITY x SYSTEM "file:///etc/passwd">]>'
            b"<r><row>&x;</row></r>",
            "undefined entity",
            id="external_entity",
        ),
        pytest.param(
            b"<r><row><a><b>1</b></a><a.b>2</a.b></row></r>",
            "two different elements or attributes map to the column 'a.b'",
            id="dotted_tag_name",
        ),
    ],
)
def test_reader_raises_naming_the_file(tmp_path, content, error):
    path = tmp_path / "bad.xml"
    path.write_bytes(content)

    with pytest.raises(ValueError, match=f"Failed to read XML file .*bad.xml.*{error}"):
        _read(XMLReader(record_tag="row"), path)


def test_reader_reads_a_compressed_file(tmp_path):
    path = tmp_path / "a.xml.gz"
    path.write_bytes(gzip.compress(b"<r><row><v>1</v></row></r>"))

    assert _read(XMLReader(record_tag="row"), path).to_pylist() == [{"v": "1"}]


def test_reader_makes_the_list_tags_lists_where_they_occur_once(tmp_path):
    path = _write(
        tmp_path / "a.xml",
        '<r><row><tag k="1">a</tag><author><alias>x</alias></author></row>'
        "<row/></r>",
    )
    reader = XMLReader(record_tag="row", list_tags=frozenset({"tag", "alias"}))

    assert _read(reader, path).to_pylist() == [
        {"tag": ["a"], "tag.@k": ["1"], "author.alias": ["x"]},
        {"tag": None, "tag.@k": None, "author.alias": None},
    ]


def test_reader_types_do_not_depend_on_the_limit(tmp_path):
    # `Dataset.schema()` reads with a limit of one row, and must show the
    # types a full read gives: `tag` repeats in the second record only.
    path = _write(
        tmp_path / "a.xml",
        "<r><row><tag>a</tag></row><row><tag>b</tag><tag>c</tag></row></r>",
    )

    rows = _read(XMLReader(record_tag="row", limit=1), path).to_pylist()

    assert rows == [{"tag": ["a"]}]


@pytest.mark.parametrize(
    "columns, expected",
    [
        pytest.param(["b"], [{"b": "2"}, {"b": None}], id="one_column"),
        pytest.param(
            [], [{_BATCH_SIZE_PRESERVING_STUB_COL_NAME: None}] * 2, id="count"
        ),
    ],
)
def test_reader_applies_the_projection(tmp_path, columns, expected):
    path = _write(tmp_path / "a.xml", "<r><row><a>1</a><b>2</b></row><row/></r>")

    rows = _read(XMLReader(record_tag="row", columns=columns), path).to_pylist()

    assert rows == expected


def _records(num_records: int) -> bytes:
    return (
        "<r>" + "".join(f"<row><v>{i}</v></row>" for i in range(num_records)) + "</r>"
    ).encode()


def test_reader_ends_tables_at_the_target_block_size(tmp_path, restore_data_context):
    restore_data_context.target_max_block_size = 64 * 1024
    path = tmp_path / "a.xml"
    path.write_bytes(_records(20_000))

    tables = list(XMLReader(record_tag="row").read(manifest_of(path)))

    assert len(tables) > 1
    assert pa.concat_tables(tables).column("v").to_pylist() == [
        str(i) for i in range(20_000)
    ]


class _ShortReads(io.BytesIO):
    """Returns at most 7 bytes per read, as a network stream can."""

    def read(self, size: Optional[int] = -1, /) -> bytes:
        return super().read(7 if size is None or size < 0 else min(size, 7))


def test_reader_ends_tables_at_the_same_records_after_short_reads(
    restore_data_context,
):
    # A retry replays a file's tables and skips the ones already yielded, so
    # where tables end mustn't depend on how many bytes each read returns.
    restore_data_context.target_max_block_size = 1024
    data = _records(5_000)
    reader = XMLReader(record_tag="row")

    def table_sizes(stream: pa.NativeFile) -> List[int]:
        return [table.num_rows for table in reader._read_stream(stream, "a.xml")]

    assert table_sizes(pa.PythonFile(_ShortReads(data), mode="r")) == table_sizes(
        pa.BufferReader(data)
    )


def test_datasource_plans_no_data_columns_and_reads_them_first(tmp_path):
    path = _write(tmp_path / "year=2024" / "a.xml", '<r><row id="1">x</row></r>')
    datasource = XMLDatasourceV2(
        [str(tmp_path)],
        record_tag="row",
        partitioning=Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path)),
        include_paths=True,
    )

    schema = datasource.infer_schema(manifest_of(path))
    scanner = datasource.create_scanner(schema)
    table = _read(scanner.create_reader(), path)

    assert isinstance(scanner, XMLScanner)
    assert (schema.names, scanner.read_schema()) == (["year", "path"], None)
    assert table.column_names == ["#text", "@id", "year", "path"]
    assert table.to_pylist() == [
        {"#text": "x", "@id": "1", "year": "2024", "path": str(path)}
    ]


@pytest.mark.parametrize("record_tag", ["", None])
def test_datasource_rejects_a_missing_record_tag(record_tag):
    with pytest.raises(ValueError, match="`record_tag` must be the tag"):
        XMLDatasourceV2(
            ["a.xml"], record_tag=record_tag  # pyrefly: ignore[bad-argument-type]
        )


def test_datasource_rejects_a_string_of_list_tags():
    with pytest.raises(ValueError, match="`list_tags` must be a list of tags"):
        XMLDatasourceV2(
            ["a.xml"],
            record_tag="row",
            list_tags="author",  # pyrefly: ignore[bad-argument-type]
        )


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
