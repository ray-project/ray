"""Characterization tests for the file-based datasources' shared surface.

Pins the values every file-based datasource exposes (paths, filesystem,
partitioning, schema inference and listing) before their shared code is moved
into a private base class.
"""

from pathlib import Path
from typing import Any, List, Optional

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import orc
from pyarrow.fs import FileInfo, FileType, LocalFileSystem

from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.common.line_chunkable_datasource_v2 import (
    LineChunkableDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.orc.orc_datasource_v2 import (
    OrcDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_datasource_v2 import (
    ParquetDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.text.text_datasource_v2 import (
    TextDatasourceV2,
)
from ray.data._internal.datasource_v2.formats.webdataset.webdataset_datasource_v2 import (
    WebDatasetDatasourceV2,
)
from ray.data._internal.datasource_v2.interfaces.datasource_v2 import FileDataSourceV2
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.util import RetryingPyFileSystem
from ray.data.datasource.partitioning import Partitioning, PartitionStyle

LINE_SCHEMA = pa.schema([("line", pa.string())])


class _FixedSchemaFileStreamDatasource(FileStreamDatasourceV2):
    def __init__(self, paths: List[str], schema: pa.Schema, **kwargs: Any):
        super().__init__(paths, name="FixedFileStream", **kwargs)
        self._file_schema = schema

    def _infer_file_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        return self._file_schema

    def create_scanner(self, schema: pa.Schema, filesystem=None, **options: Any):
        raise NotImplementedError


class _FixedSchemaLineChunkableDatasource(LineChunkableDatasourceV2):
    def __init__(self, paths: List[str], schema: pa.Schema, **kwargs: Any):
        super().__init__(paths, name="FixedLineChunkable", **kwargs)
        self._file_schema = schema

    def _read_file_schema(self, path: str) -> pa.Schema:
        return self._file_schema

    def create_scanner(self, schema: pa.Schema, filesystem=None, **options: Any):
        raise NotImplementedError


class _SizeNoneLocalFileSystem(LocalFileSystem):
    """Reports size ``None`` for any requested file path."""

    def get_file_info(self, paths, *args, **kwargs):
        if isinstance(paths, str):
            return FileInfo(paths, FileType.File, size=None)
        return super().get_file_info(paths, *args, **kwargs)


def _write_text(path: Path, content: str = "a\n") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


def _write_orc(path: Path, table: pa.Table) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with pa.OSFile(str(path), "wb") as sink:
        orc.write_table(table, sink)
    return path


def _write_parquet(path: Path, table: pa.Table) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return path


def _manifest(*paths: Path) -> FileManifest:
    return FileManifest.construct_manifest(
        paths=[str(path) for path in paths],
        sizes=[path.stat().st_size for path in paths],
        chunk_metadatas=[None] * len(paths),
    )


def _hive(tmp_path: Path, **kwargs: Any) -> Partitioning:
    return Partitioning(PartitionStyle.HIVE, base_dir=str(tmp_path), **kwargs)


def _write_partitioned_file(tmp_path: Path, kind: str) -> Path:
    if kind == "file_stream":
        return _write_text(tmp_path / "year=2024" / "data.txt")
    if kind == "line_chunkable":
        return _write_text(tmp_path / "year=2024" / "data.csv", "line\n1\n")
    if kind == "text":
        return _write_text(tmp_path / "year=2024" / "data.txt")
    if kind == "orc":
        return _write_orc(
            tmp_path / "year=2024" / "data.orc", pa.table({"line": ["a"]})
        )
    raise AssertionError(kind)


def _make_datasource(
    kind: str,
    paths: List[str],
    partitioning: Optional[Partitioning] = None,
    **kwargs: Any,
):
    if kind == "file_stream":
        return _FixedSchemaFileStreamDatasource(
            paths, LINE_SCHEMA, partitioning=partitioning, **kwargs
        )
    if kind == "line_chunkable":
        return _FixedSchemaLineChunkableDatasource(
            paths, LINE_SCHEMA, partitioning=partitioning, **kwargs
        )
    if kind == "text":
        return TextDatasourceV2(paths, partitioning=partitioning, **kwargs)
    if kind == "orc":
        return OrcDatasourceV2(paths, partitioning=partitioning, **kwargs)
    raise AssertionError(kind)


KINDS = ["file_stream", "line_chunkable", "text", "orc"]


def test_file_stream_paths_and_properties(tmp_path):
    uri = f"file://{tmp_path}"
    datasource = _FixedSchemaFileStreamDatasource(
        [uri],
        LINE_SCHEMA,
        partitioning=_hive(tmp_path),
        file_extensions=["txt"],
        shuffle="files",
    )

    assert datasource.paths == [str(tmp_path)]
    assert datasource.source_paths == [uri]
    assert isinstance(datasource.filesystem, RetryingPyFileSystem)
    assert isinstance(datasource.filesystem.unwrap(), LocalFileSystem)
    assert datasource.file_extensions == ["txt"]
    assert datasource.shuffle == "files"
    assert datasource.schema_needs_file_sample is True

    defaults = _FixedSchemaFileStreamDatasource([uri], LINE_SCHEMA)
    assert defaults.file_extensions is None
    assert defaults.shuffle is None


def test_line_chunkable_paths_and_properties(tmp_path):
    uri = f"file://{tmp_path}"
    datasource = _FixedSchemaLineChunkableDatasource(
        [uri],
        LINE_SCHEMA,
        partitioning=_hive(tmp_path),
        file_extensions=["csv"],
        shuffle="files",
    )

    assert datasource.paths == [str(tmp_path)]
    assert datasource.source_paths == [uri]
    assert isinstance(datasource.filesystem, RetryingPyFileSystem)
    assert isinstance(datasource.filesystem.unwrap(), LocalFileSystem)
    assert datasource.file_extensions == ["csv"]
    assert datasource.shuffle == "files"
    assert datasource.schema_needs_file_sample is True

    defaults = _FixedSchemaLineChunkableDatasource([uri], LINE_SCHEMA)
    assert defaults.file_extensions is None
    assert defaults.shuffle is None


def test_text_paths_and_properties(tmp_path):
    uri = f"file://{tmp_path}"
    datasource = TextDatasourceV2(
        [uri],
        partitioning=_hive(tmp_path),
        file_extensions=["txt"],
        shuffle="files",
    )

    assert datasource.paths == [str(tmp_path)]
    assert datasource.source_paths == [uri]
    assert isinstance(datasource.filesystem, RetryingPyFileSystem)
    assert isinstance(datasource.filesystem.unwrap(), LocalFileSystem)
    assert datasource.file_extensions == ["txt"]
    assert datasource.shuffle == "files"
    assert datasource.schema_needs_file_sample is True

    defaults = TextDatasourceV2([uri])
    assert defaults.file_extensions is None
    assert defaults.shuffle is None


def test_orc_paths_and_properties(tmp_path):
    uri = f"file://{tmp_path}"
    datasource = OrcDatasourceV2(
        [uri],
        partitioning=_hive(tmp_path),
        file_extensions=["orc"],
        shuffle="files",
    )

    assert datasource.paths == [str(tmp_path)]
    assert datasource.source_paths == [uri]
    assert not isinstance(datasource.filesystem, RetryingPyFileSystem)
    assert isinstance(datasource.filesystem, LocalFileSystem)
    assert datasource.file_extensions == ["orc"]
    assert datasource.shuffle == "files"
    assert datasource.schema_needs_file_sample is True

    defaults = OrcDatasourceV2([uri])
    assert defaults.file_extensions is None
    assert defaults.shuffle is None


@pytest.mark.parametrize("kind", KINDS)
def test_resolve_partitioning(tmp_path, kind):
    file_path = _write_partitioned_file(tmp_path, kind)
    partitioning = _hive(tmp_path, field_types={"year": int})
    datasource = _make_datasource(kind, [str(tmp_path)], partitioning=partitioning)
    sample = _manifest(file_path)

    resolved = datasource.resolve_partitioning(sample)
    assert resolved is not None
    assert resolved is not partitioning
    assert resolved.style == PartitionStyle.HIVE
    assert resolved.base_dir == str(tmp_path)
    assert resolved.field_names == ["year"]
    assert resolved.field_types == {"year": int}

    resolved_without_sample = datasource.resolve_partitioning(None)
    assert resolved_without_sample is not None
    assert resolved_without_sample.style == PartitionStyle.HIVE
    assert resolved_without_sample.base_dir == str(tmp_path)
    assert resolved_without_sample.field_names is None
    assert resolved_without_sample.field_types == {"year": int}


@pytest.mark.parametrize(
    "kind, data_column",
    [
        ("file_stream", "line"),
        ("line_chunkable", "line"),
        ("text", "text"),
        ("orc", "line"),
    ],
)
def test_infer_schema_adds_partition_and_synthesized_columns(
    tmp_path, kind, data_column
):
    file_path = _write_partitioned_file(tmp_path, kind)
    datasource = _make_datasource(
        kind,
        [str(tmp_path)],
        partitioning=_hive(tmp_path, field_types={"year": int}),
        include_paths=True,
    )
    sample = _manifest(file_path)

    schema = datasource.infer_schema(sample)

    assert schema == pa.schema(
        [
            (data_column, pa.string()),
            ("year", pa.int64()),
            ("path", pa.string()),
        ]
    )


@pytest.mark.parametrize(
    "kind, data_column",
    [
        ("file_stream", "line"),
        ("line_chunkable", "line"),
        ("text", "text"),
        ("orc", "line"),
    ],
)
def test_infer_schema_without_synthesized_columns(tmp_path, kind, data_column):
    file_path = _write_partitioned_file(tmp_path, kind)
    datasource = _make_datasource(kind, [str(tmp_path)], partitioning=_hive(tmp_path))
    sample = _manifest(file_path)

    schema = datasource.infer_schema(sample)

    assert schema == pa.schema([(data_column, pa.string()), ("year", pa.string())])


def test_infer_schema_replaces_synthesized_column_of_other_type(tmp_path):
    file_path = _write_text(tmp_path / "data.txt")
    datasource = _FixedSchemaFileStreamDatasource(
        [str(tmp_path)],
        pa.schema([("line", pa.string()), ("path", pa.int64())]),
        include_paths=True,
    )

    schema = datasource.infer_schema(_manifest(file_path))

    assert schema == pa.schema([("line", pa.string()), ("path", pa.string())])


def test_file_stream_infer_schema_raises_on_partition_column_clash(tmp_path):
    file_path = _write_partitioned_file(tmp_path, "file_stream")
    datasource = _FixedSchemaFileStreamDatasource(
        [str(tmp_path)],
        pa.schema([("year", pa.int64())]),
        partitioning=_hive(tmp_path),
    )

    with pytest.raises(ValueError) as exc_info:
        datasource.infer_schema(_manifest(file_path))

    assert str(exc_info.value) == (
        "Partition field 'year' clashes with a column the files produce. "
        "Rename the partition directory."
    )


def test_text_infer_schema_raises_on_text_partition_field(tmp_path):
    file_path = _write_text(tmp_path / "text=a" / "data.txt", "line\n")
    datasource = TextDatasourceV2([str(tmp_path)], partitioning=_hive(tmp_path))

    with pytest.raises(ValueError) as exc_info:
        datasource.infer_schema(_manifest(file_path))

    assert str(exc_info.value) == (
        "Partition field 'text' clashes with the column `read_text` produces. "
        "Rename the partition directory."
    )


def test_line_chunkable_infer_schema_skips_existing_partition_column(tmp_path):
    file_path = _write_partitioned_file(tmp_path, "line_chunkable")
    datasource = _FixedSchemaLineChunkableDatasource(
        [str(tmp_path)],
        pa.schema([("year", pa.int64())]),
        partitioning=_hive(tmp_path),
    )

    schema = datasource.infer_schema(_manifest(file_path))

    assert schema == pa.schema([("year", pa.int64())])


def test_orc_infer_schema_skips_existing_partition_column(tmp_path):
    file_path = _write_orc(tmp_path / "id=1" / "data.orc", pa.table({"id": [1]}))
    datasource = OrcDatasourceV2([str(tmp_path)], partitioning=_hive(tmp_path))

    schema = datasource.infer_schema(_manifest(file_path))

    assert schema == pa.schema([("id", pa.int64())])


def test_orc_keeps_its_own_infer_schema():
    assert "infer_schema" in OrcDatasourceV2.__dict__


def test_public_datasource_inheritance_is_unchanged():
    for cls in (
        FileStreamDatasourceV2,
        LineChunkableDatasourceV2,
        TextDatasourceV2,
        OrcDatasourceV2,
    ):
        assert issubclass(cls, FileDataSourceV2)
    assert not issubclass(TextDatasourceV2, FileStreamDatasourceV2)
    assert not issubclass(TextDatasourceV2, LineChunkableDatasourceV2)


def test_file_stream_indexer_keeps_empty_files(tmp_path):
    normal = _write_text(tmp_path / "a.txt", "abc\n")
    empty = _write_text(tmp_path / "empty.txt", "")
    datasource = _FixedSchemaFileStreamDatasource([str(tmp_path)], LINE_SCHEMA)

    infos = list(
        datasource._get_file_indexer().list_file_infos(
            pa.array([str(tmp_path)]),
            filesystem=datasource.filesystem,
            preserve_order=True,
        )
    )

    assert sorted((info.path, info.size) for info in infos) == [
        (str(normal), 4),
        (str(empty), 0),
    ]


def test_line_chunkable_indexer_lists_files(tmp_path):
    normal = _write_text(tmp_path / "a.csv", "line\n1\n")
    datasource = _FixedSchemaLineChunkableDatasource([str(tmp_path)], LINE_SCHEMA)

    infos = list(
        datasource._get_file_indexer().list_file_infos(
            pa.array([str(tmp_path)]),
            filesystem=datasource.filesystem,
            preserve_order=True,
        )
    )

    assert [(info.path, info.size) for info in infos] == [
        (str(normal), normal.stat().st_size)
    ]


def test_orc_indexer_drops_empty_files(tmp_path):
    normal = _write_orc(tmp_path / "data.orc", pa.table({"id": [1]}))
    _write_text(tmp_path / "empty.orc", "")
    datasource = OrcDatasourceV2([str(tmp_path)], file_extensions=["orc"])

    infos = list(
        datasource._get_file_indexer().list_file_infos(
            pa.array([str(tmp_path)]),
            filesystem=datasource.filesystem,
            preserve_order=True,
        )
    )

    assert [(info.path, info.size) for info in infos] == [
        (str(normal), normal.stat().st_size)
    ]


def test_text_indexer_keeps_empty_files_and_handles_missing_paths(tmp_path):
    normal = _write_text(tmp_path / "normal.txt", "abc\n")
    empty = _write_text(tmp_path / "zero.txt", "")
    missing = tmp_path / "missing.txt"

    keep_missing = TextDatasourceV2([str(tmp_path)], ignore_missing_paths=True)
    indexer = keep_missing._get_file_indexer()
    infos = list(
        indexer.list_file_infos(
            pa.array([str(tmp_path)]),
            filesystem=keep_missing.filesystem,
            preserve_order=True,
        )
    )
    assert sorted((info.path, info.size) for info in infos) == [
        (str(normal), 4),
        (str(empty), 0),
    ]

    assert (
        list(
            indexer.list_file_infos(
                pa.array([str(missing)]),
                filesystem=keep_missing.filesystem,
                preserve_order=True,
            )
        )
        == []
    )

    strict = TextDatasourceV2([str(tmp_path)], ignore_missing_paths=False)
    with pytest.raises(FileNotFoundError) as exc_info:
        list(
            strict._get_file_indexer().list_file_infos(
                pa.array([str(missing)]),
                filesystem=strict.filesystem,
                preserve_order=True,
            )
        )
    assert str(exc_info.value) == str(missing)

    none_size = list(
        indexer.list_file_infos(
            pa.array(["/virtual/size_none.txt"]),
            filesystem=_SizeNoneLocalFileSystem(),
            preserve_order=True,
        )
    )
    assert [(info.path, info.size) for info in none_size] == [
        ("/virtual/size_none.txt", None)
    ]

    whole = indexer.as_whole_file_indexer()
    assert type(whole).__name__ == "_TextFileIndexer"
    whole_infos = list(
        whole.list_file_infos(
            pa.array([str(tmp_path)]),
            filesystem=keep_missing.filesystem,
            preserve_order=True,
        )
    )
    assert sorted((info.path, info.size) for info in whole_infos) == [
        (str(normal), 4),
        (str(empty), 0),
    ]


def test_parquet_paths_and_properties(tmp_path):
    uri = f"file://{tmp_path}"
    datasource = ParquetDatasourceV2(
        [uri],
        partitioning=_hive(tmp_path, field_types={"year": int}),
        file_extensions=["pq"],
        shuffle="files",
    )

    assert datasource.paths == [str(tmp_path)]
    assert datasource.source_paths == [uri]
    assert isinstance(datasource.filesystem, RetryingPyFileSystem)
    assert isinstance(datasource.filesystem.unwrap(), LocalFileSystem)
    assert datasource.file_extensions == ["pq"]
    assert datasource.shuffle == "files"
    assert datasource.schema_needs_file_sample is True
    assert datasource.partitioning.style == PartitionStyle.HIVE
    assert datasource.partitioning.base_dir == str(tmp_path)
    assert datasource.partitioning.field_types == {"year": int}
    assert datasource.supports_distributed_reads is True

    defaults = ParquetDatasourceV2([str(tmp_path)])
    assert defaults.paths == [str(tmp_path)]
    assert defaults.source_paths == [str(tmp_path)]
    assert defaults.file_extensions == ["parquet"]
    assert defaults.shuffle is None
    assert defaults.schema_needs_file_sample is True


def test_parquet_resolve_partitioning(tmp_path):
    file_path = _write_parquet(
        tmp_path / "year=2024" / "data.parquet", pa.table({"a": [1]})
    )
    partitioning = _hive(tmp_path, field_types={"year": int})
    datasource = ParquetDatasourceV2([str(tmp_path)], partitioning=partitioning)

    resolved = datasource.resolve_partitioning(_manifest(file_path))
    assert resolved is not None
    assert resolved is not partitioning
    assert resolved.field_names == ["year"]
    assert resolved.field_types == {"year": int}

    explicit = ParquetDatasourceV2(
        [str(tmp_path)],
        partitioning=Partitioning(
            PartitionStyle.HIVE,
            field_names=["region"],
            field_types={"region": int},
        ),
    )
    resolved_explicit = explicit.resolve_partitioning(_manifest(file_path))
    assert resolved_explicit is not None
    assert resolved_explicit.field_names == ["region"]
    assert resolved_explicit.field_types == {"region": int}

    with pytest.raises(AssertionError) as exc_info:
        datasource.resolve_partitioning(None)
    assert str(exc_info.value) == "Parquet always receives a sample"


def test_parquet_infer_schema_adds_partition_and_synthesized_columns(tmp_path):
    file_path = _write_parquet(
        tmp_path / "year=2024" / "data.parquet", pa.table({"a": [1]})
    )
    datasource = ParquetDatasourceV2(
        [str(tmp_path)],
        partitioning=_hive(tmp_path, field_types={"year": int}),
        include_paths=True,
    )

    schema = datasource.infer_schema(_manifest(file_path))

    assert schema == pa.schema(
        [("a", pa.int64()), ("year", pa.int64()), ("path", pa.string())]
    )


def test_parquet_infer_schema_with_explicit_partition_field_names(tmp_path):
    file_path = _write_parquet(tmp_path / "data.parquet", pa.table({"a": [1]}))
    datasource = ParquetDatasourceV2(
        [str(tmp_path)],
        partitioning=Partitioning(PartitionStyle.HIVE, field_names=["year"]),
    )

    schema = datasource.infer_schema(_manifest(file_path))

    assert schema == pa.schema([("a", pa.int64()), ("year", pa.string())])


def test_parquet_infer_schema_reappends_existing_synthesized_column(tmp_path):
    file_path = _write_parquet(tmp_path / "data.parquet", pa.table({"a": [1]}))

    same_type = ParquetDatasourceV2(
        [str(tmp_path)],
        include_paths=True,
        schema=pa.schema([("path", pa.string()), ("a", pa.int64())]),
    )
    other_type = ParquetDatasourceV2(
        [str(tmp_path)],
        include_paths=True,
        schema=pa.schema([("path", pa.int64()), ("a", pa.int64())]),
    )

    expected = pa.schema([("a", pa.int64()), ("path", pa.string())])
    assert same_type.infer_schema(_manifest(file_path)) == expected
    assert other_type.infer_schema(_manifest(file_path)) == expected


def test_webdataset_paths_and_properties(tmp_path):
    uri = f"file://{tmp_path}"
    datasource = WebDatasetDatasourceV2([uri], file_extensions=["tar"], shuffle="files")

    assert datasource.paths == [str(tmp_path)]
    assert datasource.source_paths == [uri]
    assert isinstance(datasource.filesystem, RetryingPyFileSystem)
    assert isinstance(datasource.filesystem.unwrap(), LocalFileSystem)
    assert datasource.file_extensions == ["tar"]
    assert datasource.shuffle == "files"
    assert datasource.schema_needs_file_sample is True
    assert datasource.supports_distributed_reads is True

    defaults = WebDatasetDatasourceV2([str(tmp_path)])
    assert defaults.paths == [str(tmp_path)]
    assert defaults.source_paths == [str(tmp_path)]
    assert defaults.file_extensions is None
    assert defaults.shuffle is None
    assert defaults.schema_needs_file_sample is True


def test_webdataset_resolve_partitioning_and_infer_schema(tmp_path):
    file_path = _write_text(tmp_path / "year=2024" / "data.tar", "")
    datasource = WebDatasetDatasourceV2([str(tmp_path)], include_paths=True)

    assert datasource.resolve_partitioning(None) is None
    assert datasource.resolve_partitioning(_manifest(file_path)) is None
    assert datasource.infer_schema(_manifest(file_path)) is None


def test_parquet_and_webdataset_inherit_from_file_datasource():
    assert issubclass(ParquetDatasourceV2, FileDataSourceV2)
    assert issubclass(WebDatasetDatasourceV2, FileDataSourceV2)
