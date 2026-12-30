"""Hive Parquet registration and column mapping checks."""

from typing import Any, Mapping

from ray.data._internal.datasource_v2.formats.hive.hive_metadata import (
    read_hive_setting,
)

PARQUET_FORMAT = (
    "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
    "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
)
_COLUMN_INDEX_ACCESS = "parquet.column.index.access"


def has_unsupported_parquet_mapping(properties: Mapping[str, str]) -> bool:
    """Only an absent or explicitly disabled index option is safe on any table."""
    return properties.get(_COLUMN_INDEX_ACCESS, "false").lower() != "false"


def validate_parquet_settings(cursor: Any) -> None:
    """Require name-based mapping in the session that described the table."""
    value = read_hive_setting(cursor, _COLUMN_INDEX_ACCESS, "false")
    if value not in ("true", "false"):
        raise ValueError("Cannot determine Hive Parquet column mapping mode")
    if value == "true":
        raise ValueError(
            "Hive direct-read does not support Parquet positional column access"
        )
