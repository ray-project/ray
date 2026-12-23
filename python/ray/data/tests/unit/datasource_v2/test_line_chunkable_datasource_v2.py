"""Unit tests for the shared line-chunkable datasource base (CSV, JSONL)."""

import pyarrow as pa
import pytest
from pyarrow import orc

from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.common.line_chunkable_datasource_v2 import (
    LineChunkableDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.csv.csv_datasource_v2 import (
    CsvDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.orc.orc_datasource_v2 import (
    OrcDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.text.text_datasource_v2 import (
    TextDatasourceV2,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data.datasource.partitioning import Partitioning, PartitionStyle


def _write(path, text: str) -> str:
    path.write_text(text)
    return str(path)


def _manifest(*paths) -> FileManifest:
    return FileManifest.construct_manifest(
        paths=[str(path) for path in paths],
        sizes=[1] * len(paths),
        chunk_metadatas=[None] * len(paths),
    )


def _write_orc(path, table) -> None:
    with pa.OSFile(str(path), "wb") as sink:
        orc.write_table(table, sink)


class _FixedSchemaFileStreamDatasource(FileStreamDatasourceV2):
    """A ``FileStreamDatasourceV2`` whose file schema is fixed for the test."""

    def __init__(self, paths, schema: pa.Schema, **kwargs):
        super().__init__(paths, name="FixedLine", **kwargs)
        self._file_schema = schema

    def _infer_file_schema(self, sample):
        return self._file_schema

    def create_scanner(self, schema, filesystem=None, **options):
        raise NotImplementedError


class _FixedSchemaLineChunkableDatasource(LineChunkableDatasourceV2):
    """A ``LineChunkableDatasourceV2`` whose per-file schema is fixed."""

    def __init__(self, paths, schema: pa.Schema, **kwargs):
        super().__init__(paths, name="FixedLineChunkable", **kwargs)
        self._file_schema = schema

    def _read_file_schema(self, path):
        return self._file_schema

    def create_scanner(self, schema, filesystem=None, **options):
        raise NotImplementedError


def test_discovers_partition_keys_from_later_sampled_files(tmp_path):
    # The first sampled file has no ``key=value`` directories; the shared
    # ``resolve_partitioning`` walks the rest, as Parquet, ORC and Text do.
    plain = _write(tmp_path / "a.csv", "id\n1\n")
    part_dir = tmp_path / "country=US"
    part_dir.mkdir()
    partitioned = _write(part_dir / "b.csv", "id\n2\n")
    datasource = CsvDatasourceV2(
        [plain, partitioned], partitioning=Partitioning(PartitionStyle.HIVE)
    )
    sample = FileManifest.construct_manifest(
        paths=[plain, partitioned],
        sizes=[1, 1],
        chunk_metadatas=[None, None],
    )

    resolved = datasource.resolve_partitioning(sample)

    assert resolved is not None
    assert resolved.field_names == ["country"]


def test_resolves_partitioning_without_a_sample():
    datasource = CsvDatasourceV2(
        ["/tmp/a.csv"], partitioning=Partitioning(PartitionStyle.HIVE)
    )

    resolved = datasource.resolve_partitioning(None)

    assert resolved is not None
    assert resolved.field_names is None


# -- synthesized-column schema append/replace branches, in all four datasources --


def test_file_stream_datasource_appends_and_replaces_synthesized_columns(tmp_path):
    appended = _FixedSchemaFileStreamDatasource(
        [str(tmp_path)],
        pa.schema([("line", pa.string())]),
        include_paths=True,
    )
    replaced = _FixedSchemaFileStreamDatasource(
        [str(tmp_path)],
        pa.schema([("line", pa.string()), ("path", pa.int64())]),
        include_paths=True,
    )

    # Absent synthesized column: appended as ``path`` (string).
    assert appended.infer_schema(None) == pa.schema(
        [("line", pa.string()), ("path", pa.string())]
    )
    # Present with a different type: replaced in place, not appended again.
    assert replaced.infer_schema(None) == pa.schema(
        [("line", pa.string()), ("path", pa.string())]
    )


def test_line_chunkable_datasource_appends_and_replaces_synthesized_columns(tmp_path):
    appended = _FixedSchemaLineChunkableDatasource(
        [str(tmp_path)],
        pa.schema([("line", pa.string())]),
        include_paths=True,
    )
    replaced = _FixedSchemaLineChunkableDatasource(
        [str(tmp_path)],
        pa.schema([("line", pa.string()), ("path", pa.int64())]),
        include_paths=True,
    )
    sample = _manifest(tmp_path / "data.csv")

    # Absent synthesized column: the loop body appends ``path`` (string).
    assert appended.infer_schema(sample) == pa.schema(
        [("line", pa.string()), ("path", pa.string())]
    )
    # Present with a different type: replaced in place, not appended again.
    assert replaced.infer_schema(sample) == pa.schema(
        [("line", pa.string()), ("path", pa.string())]
    )
    # No sample: the base returns an empty schema before reaching the loop.
    assert appended.infer_schema(None) == pa.schema([])


def test_orc_datasource_appends_and_replaces_synthesized_columns(tmp_path):
    plain = tmp_path / "plain.orc"
    _write_orc(plain, pa.table({"id": [1]}))
    with_path = tmp_path / "with_path.orc"
    _write_orc(with_path, pa.table({"id": [1], "path": pa.array([2], type=pa.int64())}))

    appended = OrcDatasourceV2([str(tmp_path)], include_paths=True)
    replaced = OrcDatasourceV2([str(tmp_path)], include_paths=True)

    # Absent synthesized column: appended as ``path`` (string).
    assert appended.infer_schema(_manifest(plain)) == pa.schema(
        [("id", pa.int64()), ("path", pa.string())]
    )
    # Present with a different type: replaced in place, not appended again.
    assert replaced.infer_schema(_manifest(with_path)) == pa.schema(
        [("id", pa.int64()), ("path", pa.string())]
    )
    with pytest.raises(AssertionError):
        appended.infer_schema(None)


def test_text_datasource_appends_and_replaces_synthesized_columns(tmp_path):
    appended = TextDatasourceV2([str(tmp_path)], include_paths=True)
    replaced = TextDatasourceV2(
        [str(tmp_path)],
        partitioning=Partitioning(
            PartitionStyle.HIVE,
            base_dir=str(tmp_path),
            field_types={"path": int},
        ),
        include_paths=True,
    )

    # Absent synthesized column: appended as ``path`` (string).
    assert appended.infer_schema(_manifest(tmp_path / "data.txt")) == pa.schema(
        [("text", pa.string()), ("path", pa.string())]
    )
    # A ``path`` partition column has type int64: replaced in place.
    assert replaced.infer_schema(
        _manifest(tmp_path / "path=2024" / "data.txt")
    ) == pa.schema([("text", pa.string()), ("path", pa.string())])


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
