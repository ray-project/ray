"""Hive Parquet registration and column mapping checks."""

from typing import Any

from ray.data._internal.datasource_v2.formats.hive.hive_metadata import (
    read_hive_setting,
)

PARQUET_FORMAT = (
    "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
    "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
)


def validate_parquet_settings(cursor: Any) -> None:
    """Require name-based mapping in the session that described the table."""
    value = read_hive_setting(cursor, "parquet.column.index.access", "false")
    if value not in ("true", "false"):
        raise ValueError("Cannot determine Hive Parquet column mapping mode")
    if value == "true":
        raise ValueError(
            "Hive direct-read does not support Parquet positional column access"
        )
