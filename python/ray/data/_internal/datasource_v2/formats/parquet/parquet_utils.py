"""Parquet helpers shared by the V2 Parquet datasource, scanner, reader and
footer indexer.

These used to live in the legacy
``ray.data._internal.datasource.parquet_datasource`` module. They moved here so
that ``datasource_v2`` does not depend on the legacy package; the legacy module
imports them from here instead. Its only Ray Data import is the size constant
from ``ray.data._internal.util``, so it can be imported from anywhere without
creating import cycles.
"""

import logging
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Mapping, Optional, Tuple

import pyarrow as pa

from ray._common.utils import env_integer
from ray.data._internal.util import GiB, MiB

if TYPE_CHECKING:
    import pyarrow.dataset
    import pyarrow.parquet

logger = logging.getLogger(__name__)

# File extensions a Parquet datasource lists by default.
PARQUET_FILE_EXTENSIONS: List[str] = ["parquet"]

# Arrow's nested type chunking limit
# See: https://github.com/apache/arrow/issues/21526 (ARROW-5030)
_ARROW_CHUNK_LIMIT = 2 * GiB

# PyArrow's CPU pool in a read task, set by ``ParquetFileReader`` and used by the
# footer reader to size the decode peak; 0 or less leaves PyArrow's default. Capped
# at 1 because each read task holds one Ray CPU; a larger pool oversubscribes the
# node when many read tasks run concurrently.
READER_CPU_COUNT = env_integer("RAY_DATA_PARQUET_READER_CPU_COUNT", 1)


# ``ParquetFileFormat`` options that only change the Arrow types of a read.
_TYPE_OPTIONS = ("dictionary_columns", "binary_type", "list_type")

PARQUET_READ_OPTION_KEYS = frozenset(
    {
        "dictionary_columns",
        "coerce_int96_timestamp_unit",
        "binary_type",
        "list_type",
    }
)

PARQUET_FRAGMENT_SCAN_OPTION_KEYS = frozenset(
    {
        "use_buffered_stream",
        "buffer_size",
        "pre_buffer",
        "cache_options",
        "thrift_string_size_limit",
        "thrift_container_size_limit",
        "schema_depth_limit",
        "decryption_config",
        "decryption_properties",
        "page_checksum_verification",
        "arrow_extensions_enabled",
    }
)

PARQUET_FORMAT_OPTION_KEYS = (
    PARQUET_READ_OPTION_KEYS | PARQUET_FRAGMENT_SCAN_OPTION_KEYS
)

# PyArrow Scanner tuning options managed by DataSourceV2 itself; accepted with
# a warning for V1 compatibility.
IGNORED_PARQUET_SCAN_OPTIONS = frozenset(
    {
        "batch_size",
        "batch_readahead",
        "fragment_readahead",
        "use_threads",
        "cache_metadata",
        "memory_pool",
    }
)


def make_parquet_format(
    format_kwargs: Optional[Mapping[str, Any]] = None,
    fragment_scan_options: Optional[
        "pyarrow.dataset.ParquetFragmentScanOptions"
    ] = None,
) -> "pyarrow.dataset.ParquetFileFormat":
    """Construct a ``ParquetFileFormat`` from format kwargs and scan options."""
    import pyarrow.dataset as pds

    kwargs = dict(format_kwargs or {})
    if fragment_scan_options is None:
        return pds.ParquetFileFormat(**kwargs)
    return pds.ParquetFileFormat(
        default_fragment_scan_options=fragment_scan_options, **kwargs
    )


def make_fragment_scan_options(
    format_kwargs: Optional[Mapping[str, Any]] = None,
    fragment_scan_options: Optional[
        "pyarrow.dataset.ParquetFragmentScanOptions"
    ] = None,
    *,
    default_use_buffered_stream: bool = True,
    default_buffer_size: int = 8 * MiB,
) -> "pyarrow.dataset.ParquetFragmentScanOptions":
    """Build ``ParquetFragmentScanOptions`` preserving user settings over defaults."""
    import pyarrow.dataset as pds

    if fragment_scan_options is not None:
        return fragment_scan_options
    scan_kwargs = {
        k: v
        for k, v in (format_kwargs or {}).items()
        if k in PARQUET_FRAGMENT_SCAN_OPTION_KEYS
    }
    scan_kwargs.setdefault("use_buffered_stream", default_use_buffered_stream)
    scan_kwargs.setdefault("buffer_size", default_buffer_size)
    return pds.ParquetFragmentScanOptions(**scan_kwargs)


def parquet_file_kwargs(
    format_kwargs: Optional[Mapping[str, Any]] = None,
    fragment_scan_options: Optional[
        "pyarrow.dataset.ParquetFragmentScanOptions"
    ] = None,
    *,
    pinned_schema: Optional[pa.Schema] = None,
) -> Dict[str, Any]:
    """Extract ``pyarrow.parquet.ParquetFile`` kwargs for the row-level fallback."""
    kwargs: Dict[str, Any] = {}
    fmt_kwargs = dict(format_kwargs or {})
    read_kwargs = read_format_kwargs(fmt_kwargs, pinned_schema=pinned_schema)
    if "dictionary_columns" in read_kwargs:
        kwargs["read_dictionary"] = read_kwargs["dictionary_columns"]
    if "coerce_int96_timestamp_unit" in fmt_kwargs:
        kwargs["coerce_int96_timestamp_unit"] = fmt_kwargs[
            "coerce_int96_timestamp_unit"
        ]

    if fragment_scan_options is not None:
        for attr in (
            "pre_buffer",
            "decryption_properties",
            "thrift_string_size_limit",
            "thrift_container_size_limit",
            "schema_depth_limit",
            "page_checksum_verification",
            "arrow_extensions_enabled",
        ):
            kwargs[attr] = getattr(fragment_scan_options, attr)
        if fragment_scan_options.use_buffered_stream:
            kwargs["buffer_size"] = fragment_scan_options.buffer_size
    else:
        for key in (
            "pre_buffer",
            "decryption_properties",
            "thrift_string_size_limit",
            "thrift_container_size_limit",
            "schema_depth_limit",
            "page_checksum_verification",
            "arrow_extensions_enabled",
        ):
            if key in fmt_kwargs:
                kwargs[key] = fmt_kwargs[key]
        if fmt_kwargs.get("use_buffered_stream") and "buffer_size" in fmt_kwargs:
            kwargs["buffer_size"] = fmt_kwargs["buffer_size"]
    return kwargs


def resolve_parquet_options(
    arrow_parquet_args: Optional[Mapping[str, Any]],
    parquet_format_kwargs: Optional[Mapping[str, Any]],
) -> Tuple[Dict[str, Any], Optional["pyarrow.dataset.ParquetFragmentScanOptions"]]:
    """Validate and merge top-level PyArrow args and ``parquet_format_kwargs``.

    Returns:
        A ``(format_kwargs, fragment_scan_options)`` tuple ready for schema
        inference, footer indexing, and scanning.
    """
    import pyarrow.dataset as pds

    arrow_args = dict(arrow_parquet_args or {})
    format_kwargs = dict(parquet_format_kwargs or {})

    if "filter" in arrow_args:
        raise ValueError(
            "`filter=` on `read_parquet` is not supported. "
            "Use `ray.data.read_parquet(path).filter(expr=expr)` instead."
        )

    valid_top_level = (
        PARQUET_FORMAT_OPTION_KEYS
        | {"fragment_scan_options"}
        | IGNORED_PARQUET_SCAN_OPTIONS
    )
    unknown_top = sorted(set(arrow_args) - valid_top_level)
    if unknown_top:
        raise TypeError(
            f"read_parquet() got an unexpected keyword argument {unknown_top[0]!r}"
        )

    unknown_fmt = sorted(set(format_kwargs) - PARQUET_FORMAT_OPTION_KEYS)
    if unknown_fmt:
        raise TypeError(
            f"ParquetFileFormat() got an unexpected keyword argument {unknown_fmt[0]!r}"
        )

    duplicates = sorted(set(format_kwargs) & set(arrow_args))
    if duplicates:
        raise ValueError(
            f"Cannot specify {duplicates[0]!r} in both `dataset_kwargs` and "
            "top-level keyword arguments."
        )

    fragment_scan_options = arrow_args.pop("fragment_scan_options", None)
    if fragment_scan_options is not None:
        if not isinstance(fragment_scan_options, pds.ParquetFragmentScanOptions):
            raise TypeError(
                "`fragment_scan_options` must be a "
                "pyarrow.dataset.ParquetFragmentScanOptions, got "
                f"{type(fragment_scan_options).__name__}."
            )
        scan_conflicts = sorted(
            (set(arrow_args) | set(format_kwargs)) & PARQUET_FRAGMENT_SCAN_OPTION_KEYS
        )
        if scan_conflicts:
            raise ValueError(
                "Cannot specify both `fragment_scan_options` and "
                f"{scan_conflicts[0]!r}."
            )

    ignored = sorted(set(arrow_args) & IGNORED_PARQUET_SCAN_OPTIONS)
    if ignored:
        logger.warning(
            "`read_parquet` ignores the PyArrow scan options %s: the V2 reader "
            "sets its own batch size, readahead, threads, and memory pool.",
            ignored,
        )
        for key in ignored:
            arrow_args.pop(key)

    merged_format_kwargs = {**format_kwargs, **arrow_args}
    if (
        "binary_type" in merged_format_kwargs
        and merged_format_kwargs["binary_type"] is not None
        and not isinstance(merged_format_kwargs["binary_type"], pa.DataType)
    ):
        raise TypeError(
            "`binary_type` must be a pyarrow.DataType, got "
            f"{type(merged_format_kwargs['binary_type']).__name__}."
        )
    if (
        "list_type" in merged_format_kwargs
        and merged_format_kwargs["list_type"] is not None
        and not isinstance(merged_format_kwargs["list_type"], type)
    ):
        raise TypeError(
            "`list_type` must be a pyarrow list type class, got "
            f"{type(merged_format_kwargs['list_type']).__name__}."
        )

    if merged_format_kwargs or fragment_scan_options is not None:
        make_parquet_format(merged_format_kwargs, fragment_scan_options)

    return merged_format_kwargs, fragment_scan_options


def read_format_kwargs(
    kwargs: Dict[str, Any], pinned_schema: Optional[pa.Schema]
) -> Dict[str, Any]:
    """The ``ParquetFileFormat`` kwargs a read task passes. A read that casts to
    ``pinned_schema`` drops the type options, which the cast undoes, but keeps the
    ``dictionary_columns`` it pins as dictionaries."""
    if pinned_schema is None:
        return dict(kwargs)
    read = {k: v for k, v in kwargs.items() if k not in _TYPE_OPTIONS}
    dictionary_columns = [
        name
        for name in kwargs.get("dictionary_columns") or ()
        if pinned_schema.get_field_index(name) >= 0
        and pa.types.is_dictionary(pinned_schema.field(name).type)
    ]
    if dictionary_columns:
        read["dictionary_columns"] = dictionary_columns
    return read


def check_for_legacy_tensor_type(schema: pa.Schema) -> None:
    """Check for the legacy tensor extension type and raise an error if found.

    Ray Data uses an extension type to represent tensors in Arrow tables. Previously,
    the extension type extended `PyExtensionType`. However, this base type can expose
    users to arbitrary code execution. To prevent this, we don't load the type by
    default.
    """
    for name, type in zip(schema.names, schema.types):
        if isinstance(type, pa.UnknownExtensionType):
            raise RuntimeError(
                f"Ray Data couldn't infer the type of column '{name}' (got "
                f"`UnknownExtensionType` with pickled class ref "
                f"'{type.__arrow_ext_serialize__()}'). This might mean you're trying "
                f"to read data written with an older version of Ray. Reading data "
                f"written with older versions of Ray might expose you to arbitrary code "
                f"execution. To try reading the data anyway, install pyarrow < 21 and "
                f"preset `RAY_DATA_AUTOLOAD_PYEXTENSIONTYPE=1` on *all* nodes. "
                "To learn more, see https://github.com/ray-project/ray/issues/41314."
            )


def _has_susceptible_nested_types(schema: pa.Schema) -> bool:
    """Check if a schema contains nested column types wrapping variable-length
    leaves that are susceptible to Arrow's chunked array limitation (ARROW-5030).

    The error only occurs when a nested container (list, struct, map) contains
    a variable-length leaf (string, binary, and their large/view variants) whose
    data exceeds ~2GB in a single row group. Fixed-width leaves (int, float,
    bool, etc.) never trigger chunking.
    """
    # is_string_view / is_binary_view only exist in PyArrow >= 16.0
    _has_view_types = hasattr(pa.types, "is_string_view")

    def _is_variable_length(t):
        return (
            pa.types.is_string(t)
            or pa.types.is_binary(t)
            or pa.types.is_large_string(t)
            or pa.types.is_large_binary(t)
            or (_has_view_types and pa.types.is_string_view(t))
            or (_has_view_types and pa.types.is_binary_view(t))
        )

    def _is_nested(t):
        return (
            pa.types.is_list(t)
            or pa.types.is_large_list(t)
            or pa.types.is_struct(t)
            or pa.types.is_map(t)
            or pa.types.is_fixed_size_list(t)
        )

    def _nested_contains_variable_length(t):
        """Recursively check if a nested type contains a variable-length leaf."""
        if _is_variable_length(t):
            return True
        if (
            pa.types.is_list(t)
            or pa.types.is_large_list(t)
            or pa.types.is_fixed_size_list(t)
        ):
            return _nested_contains_variable_length(t.value_type)
        if pa.types.is_struct(t):
            return any(_nested_contains_variable_length(f.type) for f in t)
        if pa.types.is_map(t):
            return _nested_contains_variable_length(
                t.key_type
            ) or _nested_contains_variable_length(t.item_type)
        return False

    return any(
        _is_nested(field.type) and _nested_contains_variable_length(field.type)
        for field in schema
    )


def _row_group_uncompressed_size(
    rg_meta: "pyarrow.parquet.RowGroupMetaData",
    column_indices: Optional[Iterable[int]] = None,
) -> int:
    """Total uncompressed byte size of columns in a row group.

    When *column_indices* is ``None`` all columns are summed, otherwise only
    the listed (leaf-level) column indices are included.

    NOTE: We intentionally avoid ``rg_meta.total_byte_size`` because it can
    return the *compressed* size for some files (apache/arrow#48138).
    """
    indices = range(rg_meta.num_columns) if column_indices is None else column_indices
    return sum(rg_meta.column(i).total_uncompressed_size for i in indices)


def _resolve_leaf_column_indices(
    metadata: "pyarrow.parquet.FileMetaData",
    columns: List[str],
) -> List[int]:
    """Map top-level column names to Parquet metadata leaf column indices.

    Parquet metadata enumerates *leaf* columns (nested types are flattened),
    and each leaf's ``path_in_schema`` starts with the top-level field name.
    """
    col_set = set(columns)
    return [
        i
        for i in range(metadata.num_columns)
        if metadata.row_group(0).column(i).path_in_schema.split(".")[0] in col_set
    ]


def _get_safe_batch_size_for_nested_types(
    pf: "pyarrow.parquet.ParquetFile",
    column_indices: Optional[List[int]] = None,
) -> int:
    """Compute a batch size that keeps each batch under Arrow's ~2GB nested-type
    chunking threshold.

    Uses Parquet row group metadata (uncompressed column sizes) to estimate
    bytes per row, then picks a batch size with a 50% safety margin.
    """
    safe_batch_size = pf.metadata.num_rows
    for rg_idx in range(pf.metadata.num_row_groups):
        rg_meta = pf.metadata.row_group(rg_idx)
        if rg_meta.num_rows == 0:
            continue
        uncompressed = _row_group_uncompressed_size(rg_meta, column_indices)
        if uncompressed == 0:
            continue
        bytes_per_row = uncompressed / rg_meta.num_rows
        rg_safe = max(int(_ARROW_CHUNK_LIMIT // bytes_per_row // 2), 1)
        safe_batch_size = min(safe_batch_size, rg_safe)
    return safe_batch_size


def _needs_nested_type_fallback(
    fragment: "pyarrow.dataset.ParquetFileFragment",
    columns: Optional[List[str]] = None,
) -> bool:
    """Check if a fragment requires the fallback reader for nested types.

    Returns True if the *requested* columns (or all columns when ``columns``
    is ``None``) contain nested types AND any row group has uncompressed data
    exceeding Arrow's ~2GB chunking threshold.
    This is a metadata-only check (no data read).
    """
    physical_schema = fragment.physical_schema
    if columns is not None:
        physical_schema = pa.schema(
            [
                physical_schema.field(c)
                for c in columns
                if physical_schema.get_field_index(c) != -1
            ]
        )
    if not _has_susceptible_nested_types(physical_schema):
        return False
    metadata = fragment.metadata
    column_indices = (
        _resolve_leaf_column_indices(metadata, columns)
        if columns is not None and metadata.num_row_groups > 0
        else None
    )
    # fragment.row_groups is non-None when the fragment is a subset of the
    # file (e.g. only row group 0).  Only inspect those row groups to avoid
    # falsely triggering the fallback because of a *different* large row
    # group elsewhere in the same file.
    if fragment.row_groups is not None:
        rg_indices = [rg.id for rg in fragment.row_groups]
    else:
        rg_indices = range(metadata.num_row_groups)
    return any(
        _row_group_uncompressed_size(metadata.row_group(rg_idx), column_indices)
        >= _ARROW_CHUNK_LIMIT
        for rg_idx in rg_indices
    )


def _resolve_read_columns(
    columns: Optional[List[str]],
    filter_expr: Optional["pyarrow.dataset.Expression"],
    filter_columns: Optional[List[str]],
) -> Optional[List[str]]:
    """Compute the union of projected and filter-referenced columns.

    When a filter references columns outside the projection, we must read
    the union so the filter can evaluate.  Returns ``None`` (meaning "all
    columns") when filter_columns is unknown.
    """
    if filter_expr is not None and columns is not None:
        if filter_columns is not None:
            return list(dict.fromkeys(columns + filter_columns))
        return None
    return columns


def _bounds_convert_exactly(arrow_type: pa.DataType) -> bool:
    """Whether ``Statistics.min``/``max`` hold this type's footer bounds exactly.

    ``time64[ns]`` bounds become ``datetime.time``, which drops nanoseconds, so a
    max could fall below the values it bounds and drop matching rows.
    """
    t = arrow_type.value_type if pa.types.is_dictionary(arrow_type) else arrow_type
    return (
        pa.types.is_boolean(t)
        or pa.types.is_integer(t)
        or pa.types.is_float32(t)
        or pa.types.is_float64(t)
        or pa.types.is_string(t)
        or pa.types.is_large_string(t)
        or pa.types.is_binary(t)
        or pa.types.is_large_binary(t)
        or pa.types.is_date32(t)
        or pa.types.is_timestamp(t)
        or pa.types.is_decimal(t)
    )
