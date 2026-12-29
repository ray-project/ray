"""Hive ORC registration and schema evolution settings."""

from dataclasses import replace
from typing import Any

from ray.data._internal.datasource_v2.formats.hive.hive_metadata import (
    HiveFileTable,
    read_hive_setting,
)

ORC_FORMAT = (
    "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
    "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
)


def apply_orc_settings(cursor: Any, table: HiveFileTable) -> HiveFileTable:
    """Resolve ORC schema evolution in the session that described the table."""
    value = read_hive_setting(cursor, "orc.force.positional.evolution")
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
