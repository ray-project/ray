import gzip

import pandas as pd
import pyarrow as pa
import pytest

import ray
from ray.data._internal.tensor_extensions.arrow import ArrowSchemaUnificationError
from ray.data._internal.util import rows_same
from ray.data.datasource.partitioning import Partitioning, PartitionStyle
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa

BOOKS = """<?xml version="1.0" encoding="UTF-8"?>
<catalog>
  <book id="1">
    <title>Dune</title>
    <author><name>Frank Herbert</name></author>
  </book>
  <book id="2">
    <title>Good Omens</title>
    <author><name>Terry Pratchett</name></author>
    <author><name>Neil Gaiman</name></author>
  </book>
</catalog>
"""


@pytest.fixture
def books_dir(tmp_path):
    (tmp_path / "a.xml").write_text(BOOKS)
    (tmp_path / "b.xml.gz").write_bytes(
        gzip.compress(
            b'<catalog><book id="3"><title>Emma</title>'
            b"<author><name>Jane Austen</name></author>"
            b"<author><name>Ann</name></author></book></catalog>"
        )
    )
    # Not read: its extension isn't in `file_extensions`.
    (tmp_path / "notes.txt").write_text("<catalog><book id='4'/></catalog>")
    return tmp_path


def test_read_xml(ray_start_regular_shared, books_dir):
    ds = ray.data.read_xml(str(books_dir), record_tag="book")

    assert sorted(ds.take_all(), key=lambda row: row["@id"]) == [
        {"@id": "1", "title": "Dune", "author.name": ["Frank Herbert"]},
        {
            "@id": "2",
            "title": "Good Omens",
            "author.name": ["Terry Pratchett", "Neil Gaiman"],
        },
        {"@id": "3", "title": "Emma", "author.name": ["Jane Austen", "Ann"]},
    ]


def test_read_xml_schema_shows_the_types_of_a_full_read(
    ray_start_regular_shared, tmp_path
):
    # `author` repeats in the second book only, and `schema()` reads one row.
    path = tmp_path / "a.xml"
    path.write_text(BOOKS)

    schema = ray.data.read_xml(str(path), record_tag="book").schema()

    assert (schema.names, schema.types) == (
        ["@id", "title", "author.name"],
        [pa.string(), pa.string(), pa.list_(pa.string())],
    )


def test_read_xml_count_limit_and_projection(ray_start_regular_shared, books_dir):
    ds = ray.data.read_xml(str(books_dir), record_tag="book")

    titles = sorted(row["title"] for row in ds.select_columns(["title"]).take_all())
    assert (ds.count(), ds.limit(1).count(), titles) == (
        3,
        1,
        ["Dune", "Emma", "Good Omens"],
    )


def test_read_xml_adds_partition_and_path_columns_after_the_data(
    ray_start_regular_shared, tmp_path
):
    path = tmp_path / "year=2024" / "a.xml"
    path.parent.mkdir()
    path.write_text('<r><row id="1"><v>x</v></row></r>')

    ds = ray.data.read_xml(
        str(tmp_path),
        record_tag="row",
        partitioning=Partitioning(PartitionStyle.HIVE),
        include_paths=True,
    )

    assert ds.columns() == ["@id", "v", "year", "path"]
    assert ds.take_all() == [{"@id": "1", "v": "x", "year": "2024", "path": str(path)}]


def test_read_xml_fills_columns_a_file_lacks_with_nulls(
    ray_start_regular_shared, tmp_path
):
    (tmp_path / "a.xml").write_text("<r><row><a>1</a></row></r>")
    (tmp_path / "b.xml").write_text("<r><row><b>2</b></row></r>")

    ds = ray.data.read_xml(str(tmp_path), record_tag="row")

    expected = pd.DataFrame({"a": ["1", None], "b": [None, "2"]})
    assert rows_same(ds.to_pandas(), expected)


@pytest.fixture
def one_and_two_authors(tmp_path):
    # `author` repeats in b.xml only, so its columns are a string in a.xml
    # and a list in b.xml unless `list_tags` names it.
    (tmp_path / "a.xml").write_text(
        '<r><book id="1"><author><name>A</name></author></book></r>'
    )
    (tmp_path / "b.xml").write_text(
        '<r><book id="2"><author><name>B</name></author>'
        "<author><name>C</name></author></book></r>"
    )
    return tmp_path


def test_read_xml_fails_when_files_disagree_on_a_repeated_tag(
    ray_start_regular_shared, one_and_two_authors
):
    ds = ray.data.read_xml(str(one_and_two_authors), record_tag="book")

    with pytest.raises(ArrowSchemaUnificationError, match="'author.name': "):
        ds.to_pandas()


def test_read_xml_list_tags_make_files_agree(
    ray_start_regular_shared, one_and_two_authors
):
    ds = ray.data.read_xml(
        str(one_and_two_authors), record_tag="book", list_tags=["author"]
    )

    assert sorted(ds.take_all(), key=lambda row: row["@id"]) == [
        {"@id": "1", "author.name": ["A"]},
        {"@id": "2", "author.name": ["B", "C"]},
    ]


def test_read_xml_ignores_missing_paths(ray_start_regular_shared, books_dir):
    ds = ray.data.read_xml(
        [str(books_dir / "a.xml"), str(books_dir / "missing.xml")],
        record_tag="book",
        ignore_missing_paths=True,
    )

    assert ds.count() == 2


def test_read_xml_fails_on_a_malformed_file(ray_start_regular_shared, tmp_path):
    (tmp_path / "a.xml").write_text(BOOKS)
    (tmp_path / "bad.xml").write_text("<catalog><book></catalog>")

    with pytest.raises(ValueError, match="Failed to read XML file .*bad.xml"):
        ray.data.read_xml(str(tmp_path), record_tag="book").materialize()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
