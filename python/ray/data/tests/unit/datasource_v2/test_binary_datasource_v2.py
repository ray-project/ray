"""Unit tests for what the binary DataSourceV2 adds to the ``FileStream*`` bases.

Opening, decompression, retries, the row limit, partition and ``path`` columns
and the pushdowns are the bases' and are covered by
``test_file_stream_reader.py``.
"""

import pyarrow as pa
import pytest

from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource_v2.formats.binary.binary_datasource_v2 import (
    BinaryDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.binary.binary_reader import (
    BINARY_SCHEMA,
    BYTES_COLUMN_NAME,
    BinaryReader,
)
from ray.data._internal.datasource_v2.formats.binary.binary_scanner import (
    BinaryScanner,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest


@pytest.mark.parametrize(
    "content",
    [
        pytest.param(b"\x00\x01hello", id="bytes"),
        pytest.param(b"", id="empty_file"),
    ],
)
def test_reader_decodes_a_stream_into_one_bytes_row(content):
    tables = list(BinaryReader()._read_stream(pa.BufferReader(content), "a.bin"))

    assert tables == [pa.table({BYTES_COLUMN_NAME: [content]}, schema=BINARY_SCHEMA)]


def test_reader_keeps_the_row_without_reading_when_bytes_is_projected_away():
    stream = pa.BufferReader(b"a")

    tables = list(BinaryReader(columns=["path"])._read_stream(stream, "a.bin"))

    assert tables == [pa.table({_BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(1)})]
    assert stream.tell() == 0


def test_reader_counts_one_row_per_file_without_opening_any():
    manifest = FileManifest.construct_manifest(
        paths=["/missing/a.bin", "/missing/b.bin"],
        sizes=[1, None],
        chunk_metadatas=[None, None],
    )
    reader = BinaryScanner(schema=BINARY_SCHEMA).create_reader()

    assert [m.num_rows for m in reader.read_metadata(manifest)] == [1, 1]


def test_datasource_has_a_fixed_schema_and_builds_a_binary_reader():
    datasource = BinaryDatasourceV2(["/data"], open_stream_args={"compression": "gzip"})

    schema = datasource.infer_schema(None)
    scanner = datasource.create_scanner(schema)

    assert schema == BINARY_SCHEMA
    assert scanner.open_stream_args == {"compression": "gzip"}
    assert type(scanner.create_reader()) is BinaryReader


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
