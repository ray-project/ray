"""Contract tests for ``DataSourceV2`` and its two subclasses."""

from typing import List

import pyarrow as pa
import pyarrow.fs as pafs
import pytest

from ray.data._internal.datasource_v2.common.non_sampling_file_indexer import (
    NonSamplingFileIndexer,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_datasource_v2 import (
    ParquetDatasourceV2,
)
from ray.data._internal.datasource_v2.interfaces.datasource_v2 import (
    DatasourceCategory,
    DataSourceV2,
    DataSourceWithMetadata,
    FileDataSourceV2,
)
from ray.data._internal.datasource_v2.interfaces.file_indexer import FileIndexer
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.scanner import Scanner
from ray.data._internal.object_extensions.arrow import ArrowPythonObjectType
from ray.data._internal.untrusted_unpickling import UntrustedUnpicklingError
from ray.data.read_api import _read_datasource_v2

_SCHEMA = pa.schema([("x", pa.int64())])

# The auto-init wrapper on ``_read_datasource_v2`` would start Ray; the planning
# code underneath it does not need a cluster.
_plan_read = _read_datasource_v2.__wrapped__  # pyrefly: ignore[missing-attribute]


class _RecordingScanner(Scanner):
    """Minimal scanner that remembers the filesystem it was created with."""

    def __init__(self, filesystem):
        self.filesystem = filesystem

    def read_schema(self) -> pa.Schema:
        return _SCHEMA

    def create_reader(self):
        raise NotImplementedError


class _Members:
    """The abstract ``DataSourceV2`` members shared by the fakes below,
    except ``schema_needs_file_sample`` which each fake decides itself."""

    @property
    def paths(self) -> List[str]:
        return ["fake://table"]

    def _get_file_indexer(self) -> FileIndexer:
        return NonSamplingFileIndexer(ignore_missing_paths=False)

    def infer_schema(self, sample) -> pa.Schema:
        return _SCHEMA

    def create_scanner(self, schema, filesystem=None, **options) -> Scanner:
        self.scanner = _RecordingScanner(filesystem)
        return self.scanner

    def get_file_partitioner(self, *, hints=None):
        return None


class _MetadataSource(_Members, DataSourceWithMetadata):
    """Implements exactly the abstract members of ``DataSourceWithMetadata``."""

    def __init__(self):
        super().__init__("table", DatasourceCategory.DATA_LAKE)


class _FileSource(_Members, FileDataSourceV2):
    def __init__(self):
        super().__init__("files", DatasourceCategory.FILE_BASED)

    @property
    def filesystem(self) -> pafs.FileSystem:
        return pafs.LocalFileSystem()

    @property
    def schema_needs_file_sample(self) -> bool:
        return False


class _BareSource(_Members, DataSourceV2):
    """Extends the base directly, which the read path rejects."""

    def __init__(self):
        super().__init__("bare", DatasourceCategory.DATABASE)

    @property
    def schema_needs_file_sample(self) -> bool:
        return False


def test_table_source_has_no_filesystem_members():
    source = _MetadataSource()
    for member in ("filesystem", "file_extensions", "shuffle", "source_paths"):
        assert not hasattr(source, member), member
    assert source.schema_needs_file_sample is False


def test_file_source_requires_filesystem():
    class _NoFilesystem(_Members, FileDataSourceV2):
        def __init__(self):
            super().__init__("broken", DatasourceCategory.FILE_BASED)

        @property
        def schema_needs_file_sample(self) -> bool:
            return False

    with pytest.raises(TypeError, match="filesystem"):
        _NoFilesystem()  # pyrefly: ignore[bad-instantiation]


def test_file_source_defaults():
    source = _FileSource()
    assert isinstance(source, DataSourceV2)
    assert source.file_extensions is None
    assert source.shuffle is None
    assert source.source_paths == source.paths


def test_file_source_full_schema_defaults_to_infer_schema(mocker):
    source = _FileSource()
    sample = FileManifest.construct_manifest(
        paths=["example.parquet"], sizes=[1], chunk_metadatas=[None]
    )
    infer_schema = mocker.spy(source, "infer_schema")
    result = source.infer_full_schema(sample, ray_remote_args={})

    infer_schema.assert_called_once()
    assert infer_schema.call_args.args[0] is sample
    assert result is _SCHEMA
    hook = mocker.patch.object(source, "infer_full_schema", return_value=_SCHEMA)
    args = {"num_cpus": 0}
    result = source.infer_full_schema_with_metadata(sample, ray_remote_args=args)
    hook.assert_called_once_with(sample, ray_remote_args=args)
    assert result.schema is _SCHEMA and result.num_rows is None


def test_parquet_is_a_file_source():
    assert issubclass(ParquetDatasourceV2, FileDataSourceV2)


def test_read_passes_none_for_table_source():
    source = _MetadataSource()
    ds = _plan_read(source)
    list_files_op = ds._logical_plan.dag.input_dependencies[0]
    assert list_files_op.filesystem is None
    assert list_files_op.file_extensions is None
    assert list_files_op.shuffle_config_factory() is None
    assert source.scanner.filesystem is None


def test_read_forwards_file_source_members():
    source = _FileSource()
    ds = _plan_read(source)
    list_files_op = ds._logical_plan.dag.input_dependencies[0]
    assert isinstance(list_files_op.filesystem, pafs.LocalFileSystem)
    assert isinstance(source.scanner.filesystem, pafs.LocalFileSystem)


def test_read_captures_unknown_file_size_override(restore_data_context, mocker):
    restore_data_context.unknown_file_size_estimate_bytes = 8 * 1024**2
    source = _FileSource()
    get_partitioner = mocker.spy(source, "get_file_partitioner")
    _plan_read(source)

    hints = get_partitioner.call_args.kwargs["hints"]
    assert hints.unknown_file_size_estimate_bytes == 8 * 1024**2


@pytest.mark.parametrize(
    "schema",
    [
        pa.schema([("x", ArrowPythonObjectType())]),
        pa.schema([("x", pa.struct([("y", pa.list_(ArrowPythonObjectType()))]))]),
    ],
    ids=["top_level", "nested"],
)
def test_read_refuses_a_pickled_object_schema_from_any_source(schema):
    # The source builds its schema from table metadata, which no footer check
    # sees. Planning refuses it without the source checking anything itself.
    class _PickledSchemaSource(_MetadataSource):
        def infer_schema(self, sample) -> pa.Schema:
            return schema

    with pytest.raises(UntrustedUnpicklingError, match="arrow_pickled_object"):
        _plan_read(_PickledSchemaSource())


def test_read_rejects_direct_base_subclass():
    with pytest.raises(TypeError, match="FileDataSourceV2.*DataSourceWithMetadata"):
        _plan_read(_BareSource())


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
