"""Load a Hive-registered Iceberg table using the settings resolved by HS2."""

from typing import Tuple

from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.exceptions import ValidationError
from pyiceberg.io.pyarrow import PyArrowFile, PyArrowFileIO
from pyiceberg.serializers import FromInputFile
from pyiceberg.table import StaticTable

from ray.data._internal.datasource_v2.formats.hive.hive_direct import (
    HiveIcebergTable,
    parse_iceberg_s3a_uri,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_datasource_v2 import (
    IcebergDatasourceV2,
)
from ray.data._internal.untrusted_unpickling import forbid_untrusted_unpickling


class _HiveIcebergFileIO(PyArrowFileIO):
    """Limit metadata, manifest, data and delete reads to the registered S3A bucket."""

    def __init__(self, table: HiveIcebergTable):
        super().__init__(properties=table.io_properties)
        self._bucket = table.bucket

    def new_input(self, location: str) -> PyArrowFile:
        if parse_iceberg_s3a_uri(location).netloc != self._bucket:
            raise ValueError(
                "Hive Iceberg direct-read requires files in the table's S3 bucket"
            )
        return super().new_input(location)


def create_iceberg_datasource(
    table: HiveIcebergTable, identifier: Tuple[str, str]
) -> IcebergDatasourceV2:
    file_io = _HiveIcebergFileIO(table)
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
    expected = parse_iceberg_s3a_uri(table.location)
    actual = parse_iceberg_s3a_uri(metadata.location)
    if (actual.netloc, actual.path.rstrip("/")) != (
        expected.netloc,
        expected.path.rstrip("/"),
    ):
        raise ValueError(
            "Hive Iceberg metadata does not match the registered table location"
        )
    if any(not spec.is_unpartitioned() for spec in metadata.specs().values()):
        raise ValueError("Hive Iceberg direct-read requires an unpartitioned table")
    # PyArrowFileIO prefers s3.region over the client.region alias.
    properties = metadata.properties
    region = properties.get("s3.region") or properties.get("client.region")
    if region and region != file_io.properties["s3.region"]:
        raise ValueError(
            "Hive Iceberg direct-read does not support overriding the S3 region"
        )
    for key in ("py-io-impl", "io-impl", "s3.endpoint", "s3.force-virtual-addressing"):
        if key in properties and properties[key] != file_io.properties.get(key):
            raise ValueError(
                f"Hive Iceberg direct-read does not support overriding {key} in table metadata"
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
