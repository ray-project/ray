"""Read a Hive-registered Iceberg table with native or caller-provided S3 access."""

from typing import Optional, Tuple

from pyarrow.fs import FileSystem, S3FileSystem
from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.exceptions import ValidationError
from pyiceberg.io.pyarrow import PyArrowFile, PyArrowFileIO
from pyiceberg.serializers import FromInputFile
from pyiceberg.table import StaticTable

from ray.data._internal.datasource_v2.formats.hive.hive_direct import (
    HiveIcebergTable,
    parse_iceberg_s3_uri,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_datasource_v2 import (
    IcebergDatasourceV2,
)
from ray.data._internal.untrusted_unpickling import forbid_untrusted_unpickling


class _HiveIcebergFileIO(PyArrowFileIO):
    """Use the same S3 filesystem for metadata, footer sampling and reads."""

    def __init__(self, bucket: str, filesystem: Optional[S3FileSystem]):
        super().__init__()
        self._bucket = bucket
        self._filesystem = filesystem
        if filesystem is not None:
            # Ray also calls fs_by_scheme directly when sampling Parquet footers.
            self.fs_by_scheme = lambda scheme, netloc: filesystem

    def __reduce__(self):
        # PyArrowFileIO rebuilds its default resolver when unpickled. Reapply
        # the caller's filesystem instead, without serializing the resolver cache.
        return type(self), (self._bucket, self._filesystem)

    def new_input(self, location: str) -> PyArrowFile:
        if parse_iceberg_s3_uri(location).netloc != self._bucket:
            raise ValueError(
                "Hive Iceberg direct-read requires files in the table's S3 bucket"
            )
        return super().new_input(location)


def create_iceberg_datasource(
    table: HiveIcebergTable,
    identifier: Tuple[str, str],
    filesystem: Optional[FileSystem],
) -> IcebergDatasourceV2:
    if filesystem is not None and not isinstance(filesystem, S3FileSystem):
        raise ValueError("Hive Iceberg direct-read requires a PyArrow S3FileSystem")
    file_io = _HiveIcebergFileIO(table.bucket, filesystem)
    # Load the exact metadata file and keep the same FileIO for its contents.
    # StaticTable.from_metadata also lets the table properties select FileIO.
    try:
        with forbid_untrusted_unpickling():
            metadata = FromInputFile.table_metadata(
                file_io.new_input(table.metadata_location)
            )
    except (ValidationError, UnicodeError):
        # Validation errors can include the original metadata properties.
        raise ValueError("Invalid metadata JSON for the Hive Iceberg table") from None
    expected = parse_iceberg_s3_uri(table.location)
    actual = parse_iceberg_s3_uri(metadata.location)
    if (actual.netloc, actual.path.rstrip("/")) != (
        expected.netloc,
        expected.path.rstrip("/"),
    ):
        raise ValueError(
            "Hive Iceberg metadata does not match the registered table location"
        )
    # The read uses the name mapping for files without field IDs. Other
    # properties are for writing or I/O setup and may contain credentials.
    name_mapping_key = "schema.name-mapping.default"
    name_mapping = metadata.properties.get(name_mapping_key)
    metadata = metadata.model_copy(
        update={"properties": {name_mapping_key: name_mapping} if name_mapping else {}}
    )
    return IcebergDatasourceV2._from_table(
        StaticTable(
            identifier=identifier,
            metadata=metadata,
            metadata_location=table.metadata_location,
            io=file_io,
            catalog=NoopCatalog("hive"),
        )
    )
