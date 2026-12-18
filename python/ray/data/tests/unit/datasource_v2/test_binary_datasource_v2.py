"""Unit tests for what the binary DataSourceV2 adds to the ``FileStream*`` bases.

Opening, decompression, retries, the row limit, partition and ``path`` columns
and the pushdowns are the bases' and are covered by
``test_file_stream_reader.py``.
"""

import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.common.synthesized_columns import PathColumn
from ray.data._internal.datasource_v2.formats.binary.binary_reader import (
    BinaryReader,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest


def test_reader_opens_no_file_when_bytes_is_projected_away():
    paths = ["/missing/a.bin", "/missing/b.bin"]
    manifest = FileManifest.construct_manifest(
        paths=paths, sizes=[1, 1], chunk_metadatas=[None, None]
    )
    reader = BinaryReader(columns=["path"], synthesized_columns=(PathColumn(),))

    tables = list(reader.read(manifest))

    assert pa.concat_tables(tables).to_pylist() == [{"path": path} for path in paths]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
