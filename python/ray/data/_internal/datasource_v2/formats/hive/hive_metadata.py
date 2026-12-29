"""HiveServer2 metadata for direct reads. No file access occurs here."""

from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pyarrow as pa

from ray.data._internal.datasource_v2.formats.hive.hive_schema import hive_type_to_arrow


@dataclass(frozen=True)
class HiveFileTable:
    """Validated nonpartitioned file table; contains no HS2 connection."""

    location: str
    file_format: str
    schema: pa.Schema
    force_positional_evolution: bool = False
    tolerate_missing_schema: bool = True
    schema_evolution_case_sensitive: bool = False


def read_hive_setting(
    cursor: Any, option: str, default: Optional[str] = None
) -> Optional[str]:
    """Read one setting from the metadata cursor's actual HS2 session."""
    cursor.execute(f"SET {option}")
    rows = cursor.fetchall()
    if len(rows) != 1 or len(rows[0]) != 1:
        raise ValueError(f"Cannot determine Hive setting {option}")
    text = str(rows[0][0]).strip()
    if text == f"{option} is undefined":
        return default
    key, separator, value = text.partition("=")
    if key.strip() != option or not separator:
        raise ValueError(f"Cannot determine Hive setting {option}")
    return value.strip().lower()


@dataclass(repr=False)
class HiveTableMetadata:
    """Driver-only DESCRIBE sections. Properties can contain sensitive values."""

    columns: List[pa.Field]
    details: Dict[str, str]
    table_properties: List[Tuple[str, str]]
    serde_properties: List[Tuple[str, str]]


def normalized_properties(pairs: Iterable[Tuple[str, str]]) -> Dict[str, str]:
    """Apply the file-table lookup rules without changing the original pairs."""
    return {key.strip().casefold(): value.strip() for key, value in pairs}


def parse_describe_formatted(rows: Iterable[Tuple[Any, ...]]) -> HiveTableMetadata:
    """Decode the sections of a nonpartitioned table's DESCRIBE FORMATTED."""
    columns: List[pa.Field] = []
    details: Dict[str, str] = {}
    table_properties: List[Tuple[str, str]] = []
    serde_properties: List[Tuple[str, str]] = []
    in_columns = True
    properties: Optional[List[Tuple[str, str]]] = None
    for row in rows:
        if len(row) < 3:
            raise ValueError("Hive direct-read requires complete table metadata")
        name, data, comment = ("" if item is None else str(item) for item in row[:3])
        key, value = name.strip(), data.strip()
        if key.startswith("# Partition Information"):
            raise ValueError("Hive direct-read does not yet support partitioned tables")
        if key.startswith("# Detailed Table Information"):
            in_columns = False
        if key.startswith("#"):
            if in_columns and not (key == "# col_name" and value == "data_type"):
                raise ValueError("Unsupported Hive column metadata header")
            properties = None
            continue
        if not key and not value:
            continue
        if in_columns:
            if not key or not value:
                raise ValueError("Hive direct-read requires complete column metadata")
            columns.append(
                pa.field(
                    # DESCRIBE preserves literal column names, including spaces.
                    name,
                    hive_type_to_arrow(value),
                    metadata={b"hive_type": value.encode()},
                )
            )
        elif key == "Table Parameters:":
            properties = table_properties
        elif key == "Storage Desc Params:":
            properties = serde_properties
        elif key.endswith(":"):
            properties = None
            details[key] = value
        elif properties is not None:
            # HS2 can put the property name in either of the first two fields.
            # Preserve duplicates, case and literal whitespace for the format.
            properties.append((name, data) if key else (data, comment))

    return HiveTableMetadata(columns, details, table_properties, serde_properties)
