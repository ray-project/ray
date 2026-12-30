"""Hive ORC registration and schema evolution settings."""

from dataclasses import replace
from typing import Any, Mapping, Optional

from ray.data._internal.datasource_v2.formats.hive.hive_metadata import (
    HiveFileTable,
    read_hive_setting,
)

ORC_FORMAT = (
    "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
    "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
)
_FORCE_POSITIONAL_EVOLUTION = "orc.force.positional.evolution"


def has_unsupported_orc_mapping(
    properties: Mapping[str, str], file_format: Optional[str]
) -> bool:
    """Only ORC tables use the session setting instead of the stored property."""
    return (
        file_format != "orc"
        and properties.get(_FORCE_POSITIONAL_EVOLUTION, "false").lower() != "false"
    )


def apply_orc_settings(cursor: Any, table: HiveFileTable) -> HiveFileTable:
    """Resolve ORC schema evolution in the session that described the table."""
    value = read_hive_setting(cursor, _FORCE_POSITIONAL_EVOLUTION)
    if value not in ("true", "false"):
        raise ValueError("Cannot determine Hive ORC positional mapping mode")
    level = read_hive_setting(cursor, "orc.force.positional.evolution.level", "1")
    if level != "1":
        raise ValueError(
            "Hive direct-read supports only top-level ORC positional evolution"
        )
    evolution = read_hive_setting(cursor, "hive.exec.schema.evolution")
    if evolution != "true":
        raise ValueError("Hive direct-read requires ORC schema evolution")
    tolerate = read_hive_setting(cursor, "orc.tolerate.missing.schema")
    if tolerate is None:
        tolerate = read_hive_setting(
            cursor, "hive.exec.orc.tolerate.missing.schema", "true"
        )
    if tolerate not in ("true", "false"):
        raise ValueError("Cannot determine Hive ORC missing schema mode")
    case_sensitive = read_hive_setting(
        cursor, "orc.schema.evolution.case.sensitive", "true"
    )
    if case_sensitive not in ("true", "false"):
        raise ValueError("Cannot determine Hive ORC name matching mode")
    return replace(
        table,
        force_positional_evolution=value == "true",
        tolerate_missing_schema=tolerate == "true",
        schema_evolution_case_sensitive=case_sensitive == "true",
    )
