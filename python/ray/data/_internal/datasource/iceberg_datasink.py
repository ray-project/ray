"""Module to write a Ray Dataset into an iceberg table, by using the Ray Datasink API."""
import logging
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
    Tuple,
    Union,
)

import ray
from ray._common.retry import call_with_retry
from ray.data._internal.datasource.parquet_datasource import (
    PARQUET_ENCODING_RATIO_ESTIMATE_DEFAULT,
)
from ray.data._internal.execution.interfaces import TaskContext
from ray.data._internal.savemode import SaveMode
from ray.data._internal.util import MiB
from ray.data.block import Block, BlockAccessor
from ray.data.context import DataContext
from ray.data.datasource.datasink import Datasink, WriteResult
from ray.data.expressions import Expr
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    import pyarrow as pa
    from pyiceberg.catalog import Catalog
    from pyiceberg.expressions import BooleanExpression
    from pyiceberg.io import FileIO
    from pyiceberg.manifest import DataFile
    from pyiceberg.schema import Schema
    from pyiceberg.table import DataScan, FileScanTask, Table
    from pyiceberg.table.metadata import TableMetadata
    from pyiceberg.table.update.schema import UpdateSchema

logger = logging.getLogger(__name__)

_REWRITE_STALL_TIMEOUT_S = 600

# A Python scalar from a join column, as returned by ``pa.Scalar.as_py()``.
ColumnValue = Any


def _merge_key_bounds(
    bounds: Dict[str, Tuple[ColumnValue, ColumnValue]],
    keys_table: "pa.Table",
    upsert_cols: List[str],
) -> Tuple[int, int]:
    """Fold one block's join keys into running per-column ``(min, max)`` bounds.

    Rows with a NULL in any join column cannot match an existing row (NULL != NULL), so
    they are left out of the bounds, which is where the driver used to filter them.

    Args:
        bounds: Per-column bounds accumulated so far; updated in place.
        keys_table: The block's join key columns.
        upsert_cols: Names of the join columns.

    Returns:
        The number of rows folded into the bounds and the number dropped for a NULL key.
    """
    import functools

    import pyarrow.compute as pc

    masks = (pc.is_valid(keys_table[col]) for col in upsert_cols)
    kept = keys_table.filter(functools.reduce(pc.and_, masks))
    dropped = len(keys_table) - len(kept)
    if len(kept) == 0:
        return 0, dropped

    for col in upsert_cols:
        min_max = pc.min_max(kept[col])
        col_min, col_max = min_max["min"].as_py(), min_max["max"].as_py()
        if col_min is None:
            continue
        if col in bounds:
            prev_min, prev_max = bounds[col]
            bounds[col] = (min(prev_min, col_min), max(prev_max, col_max))
        else:
            bounds[col] = (col_min, col_max)
    return len(kept), dropped


@ray.remote
def _collect_upsert_keys(
    data_files: List["DataFile"],
    upsert_cols: List[str],
    table_metadata: "TableMetadata",
    io: "FileIO",
) -> "pa.Table":
    """Read the join key columns out of the data files this write just produced.

    The keys are columns of the dataset that was written, so they are already in those
    files and reading them here keeps them off the driver: the driver only holds a
    reference to the result, which every rewrite task then shares.

    Rows with a NULL in any join column are dropped, and the result is deduplicated to
    keep the anti-join hash table in the rewrite tasks as small as possible.
    """
    import functools

    import pyarrow.compute as pc
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan
    from pyiceberg.table import FileScanTask

    # ``DataFile.from_args`` keeps only the manifest struct fields, so the files
    # ``_dataframe_to_data_files`` returns have no ``spec_id`` on PyIceberg <= 0.12, and
    # ``ArrowScan`` needs one. They were written against the default spec, so restore
    # that, leaving any spec_id a newer PyIceberg already carries untouched.
    # Remove this once the minimum supported PyIceberg includes
    # https://github.com/apache/iceberg-python/pull/3954.
    for data_file in data_files:
        if not hasattr(data_file, "spec_id"):
            data_file.spec_id = table_metadata.default_spec_id

    # ``ArrowScan`` reads the files concurrently on PyIceberg's shared executor and
    # resolves columns by field ID, the same way the rewrite tasks read their files.
    keys = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=table_metadata.schema().select(*upsert_cols),
        row_filter=AlwaysTrue(),
    ).to_table([FileScanTask(data_file) for data_file in data_files])
    masks = (pc.is_valid(keys[col]) for col in upsert_cols)
    keys = keys.filter(functools.reduce(pc.and_, masks))
    deduped = keys.group_by(list(upsert_cols)).aggregate([])
    logger.info(
        "[upsert] collected %d key row(s), %d after distinct, from %d data file(s)",
        len(keys),
        len(deduped),
        len(data_files),
    )
    return deduped


@ray.remote
def _rewrite_iceberg_file_by_filter(
    file_scan_task: "FileScanTask",
    overwrite_filter: "BooleanExpression",
    case_sensitive: bool,
    table_metadata: "TableMetadata",
    io: "FileIO",
) -> "tuple[Optional[DataFile], List[DataFile]]":
    """Read one Iceberg file and write back the rows an overwrite filter does not match.

    Rows matching ``overwrite_filter`` are the ones being replaced, so they are dropped
    and the rest are written as new data files before the original file is deleted. Row
    selection uses PyIceberg's complement of the bound filter, so rows whose filter
    column is NULL -- which do not match the filter -- are preserved.

    The file is read in streaming fashion via ``ArrowScan.to_record_batches()`` so the
    full file is never materialised at once, matching ``_rewrite_iceberg_file``.

    Returns (original DataFile to delete, list of new DataFiles holding preserved rows).
    If every row matches, returns (file, []) so the file is deleted outright.
    If no row matches, returns (None, []) and the file is left untouched.
    """
    import hashlib
    import uuid as _uuid

    import pyarrow as pa
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.expressions.visitors import bind
    from pyiceberg.io.pyarrow import (
        ArrowScan,
        _dataframe_to_data_files,
        _expression_to_complementary_pyarrow,
    )

    schema = table_metadata.schema()
    bound_filter = bind(schema, overwrite_filter, case_sensitive=case_sensitive)
    preserve_row_filter = _expression_to_complementary_pyarrow(bound_filter, schema)

    record_batches = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=schema,
        row_filter=AlwaysTrue(),
    ).to_record_batches(tasks=[file_scan_task])

    preserved_batches: List["pa.Table"] = []
    total_in_rows = 0
    total_preserved_rows = 0

    for rb in record_batches:
        batch_table = pa.Table.from_batches([rb])
        if len(batch_table) == 0:
            continue
        total_in_rows += len(batch_table)

        kept = batch_table.filter(preserve_row_filter)
        if len(kept) > 0:
            preserved_batches.append(kept)
            total_preserved_rows += len(kept)

    if total_in_rows == 0:
        return (None, [])

    if total_preserved_rows == 0:
        # Every row matches the filter, so the whole file goes away.
        return (file_scan_task.file, [])

    if total_preserved_rows == total_in_rows:
        # The metrics said the file might match, but no row actually does.
        return (None, [])

    # Concatenate once, rather than per batch: repeated two-table concatenation walks
    # the accumulated chunk list every time.
    preserved_rows = pa.concat_tables(preserved_batches, promote_options="permissive")

    # Derive a deterministic write_uuid from the source file path so that task retries
    # overwrite the same object rather than leaking orphan files, as in
    # ``_rewrite_iceberg_file``.
    preserved_write_uuid = _uuid.UUID(
        hashlib.md5(file_scan_task.file.file_path.encode()).hexdigest()
    )
    return (
        file_scan_task.file,
        list(
            _dataframe_to_data_files(
                table_metadata=table_metadata,
                df=preserved_rows,
                io=io,
                write_uuid=preserved_write_uuid,
            )
        ),
    )


@ray.remote
def _rewrite_iceberg_file(
    file_scan_task: "FileScanTask",
    keys_ref: "pa.Table",
    upsert_cols: List[str],
    table_metadata: "TableMetadata",
    io: "FileIO",
) -> "tuple[Optional[DataFile], List[DataFile]]":
    """Read one Iceberg file, anti-join against upsert keys, write preserved rows.

    Preserved rows are rows in the file that are not in the upsert batch. The
    coarse range filter would delete them (see ``IcebergDatasink._coarse_filter_from_bounds``),
    so we preserve them by writing them as new data files before the delete.

    The file is read in streaming fashion via ``ArrowScan.to_record_batches()``
    so the full file is never materialised at once. The anti-join is applied
    per RecordBatch and preserved rows are accumulated, then concatenated and
    written as a single output once the stream is exhausted.

    Returns (original DataFile to delete, list of new preserved DataFiles).
    If the entire file is matched (no preserved rows), returns (file, []).
    If the file has no matched rows at all, returns (None, []), leave it untouched.
    """
    import hashlib
    import time as _time
    import uuid as _uuid

    import numpy as np
    import pyarrow as pa
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan, _dataframe_to_data_files

    file_path = file_scan_task.file.file_path
    file_name = file_path.split("/")[-1]
    file_size_mb = file_scan_task.file.file_size_in_bytes / MiB
    t_start = _time.perf_counter()

    # Cast target pulled from keys_ref once.  Applied per batch so PyArrow's join
    # doesn't raise ArrowInvalid on utf8/large_utf8 or similar width mismatches.
    target_key_schema = pa.schema([keys_ref.schema.field(c) for c in upsert_cols])

    record_batches = ArrowScan(
        table_metadata=table_metadata,
        io=io,
        projected_schema=table_metadata.schema(),
        row_filter=AlwaysTrue(),
    ).to_record_batches(tasks=[file_scan_task])

    preserved_batches: List["pa.Table"] = []
    total_in_rows = 0
    total_preserved_rows = 0
    n_batches = 0

    for rb in record_batches:
        n_batches += 1
        batch_table = pa.Table.from_batches([rb])
        if len(batch_table) == 0:
            continue
        total_in_rows += len(batch_table)

        batch_keys = batch_table.select(upsert_cols).cast(target_key_schema)

        idx_col = pa.array(np.arange(len(batch_table), dtype=np.int64))
        preserved_keys = batch_keys.append_column("__row_idx__", idx_col).join(
            keys_ref, keys=upsert_cols, join_type="left anti"
        )

        if len(preserved_keys) > 0:
            preserved_batches.append(batch_table.take(preserved_keys["__row_idx__"]))
            total_preserved_rows += len(preserved_keys)

    t_read = _time.perf_counter()
    logger.debug(
        "[rewrite] stream-read+join %d rows / %.1f MB (compressed) from %s "
        "across %d batch(es) in %.2fs",
        total_in_rows,
        file_size_mb,
        file_name,
        n_batches,
        t_read - t_start,
    )

    if total_in_rows == 0:
        return (None, [])

    if total_preserved_rows == 0:
        # Every row in this file is being upserted — delete the whole file, no preserved file needed.
        logger.debug(
            "[rewrite] %s: all %d rows matched -> whole-file delete",
            file_name,
            total_in_rows,
        )
        return (file_scan_task.file, [])

    if total_preserved_rows == total_in_rows:
        # No rows in this file match any upsert key — leave it alone entirely.
        logger.debug("[rewrite] %s: 0 rows matched -> untouched", file_name)
        return (None, [])

    # Concatenate once, rather than per batch: repeated two-table concatenation walks
    # the accumulated chunk list every time.
    preserved_rows = pa.concat_tables(preserved_batches, promote_options="permissive")

    # Derive a deterministic write_uuid from the source file path so that
    # task retries overwrite the same object rather than leaking orphan files.
    preserved_write_uuid = _uuid.UUID(hashlib.md5(file_path.encode()).hexdigest())
    preserved_files = list(
        _dataframe_to_data_files(
            table_metadata=table_metadata,
            df=preserved_rows,
            io=io,
            write_uuid=preserved_write_uuid,
        )
    )
    logger.debug(
        "[rewrite] %s: %d/%d rows preserved -> wrote %d preserved file(s) in %.2fs",
        file_name,
        total_preserved_rows,
        total_in_rows,
        len(preserved_files),
        _time.perf_counter() - t_read,
    )
    return (file_scan_task.file, preserved_files)


@dataclass
class IcebergWriteResult:
    """Result from writing blocks to Iceberg storage.

    Attributes:
        data_files: List of DataFile objects containing metadata about written Parquet files.
        upsert_key_bounds: For UPSERT, the (min, max) of each join column over the rows
            written by this task, ignoring rows with a NULL in any join column. This is
            all the driver needs to build the coarse range filter, so the keys themselves
            never travel to the driver.
        upsert_key_rows: Number of rows this task contributed to those bounds.
        upsert_null_key_rows: Number of rows dropped because a join column was NULL.
        schemas: List of PyArrow schemas from all non-empty blocks.
    """

    data_files: List["DataFile"] = field(default_factory=list)
    upsert_key_bounds: Optional[Dict[str, Tuple[ColumnValue, ColumnValue]]] = None
    upsert_key_rows: int = 0
    upsert_null_key_rows: int = 0
    schemas: List["pa.Schema"] = field(default_factory=list)


_UPSERT_COLS_ID = "join_cols"


def _contains_null_type(dtype: "pa.DataType") -> bool:
    """Return True if a PyArrow DataType is ``null`` or contains a nested ``null``."""
    import pyarrow as pa

    if pa.types.is_null(dtype):
        return True
    if (
        pa.types.is_list(dtype)
        or pa.types.is_large_list(dtype)
        or pa.types.is_fixed_size_list(dtype)
    ):
        return _contains_null_type(dtype.value_type)
    if pa.types.is_struct(dtype):
        return any(_contains_null_type(dtype[i].type) for i in range(dtype.num_fields))
    if pa.types.is_map(dtype):
        return _contains_null_type(dtype.key_type) or _contains_null_type(
            dtype.item_type
        )
    return False


def _strip_null_type(dtype: "pa.DataType") -> Optional["pa.DataType"]:
    """Strip ``pa.null()`` types recursively, returning None if nothing concrete remains."""
    import pyarrow as pa

    if not _contains_null_type(dtype):
        return dtype
    if pa.types.is_struct(dtype):
        fields = []
        for i in range(dtype.num_fields):
            sub_field = dtype[i]
            stripped = _strip_null_type(sub_field.type)
            if stripped is not None:
                fields.append(
                    pa.field(
                        sub_field.name,
                        stripped,
                        nullable=sub_field.nullable,
                        metadata=sub_field.metadata,
                    )
                )
        return pa.struct(fields) if fields else None
    if (
        pa.types.is_list(dtype)
        or pa.types.is_large_list(dtype)
        or pa.types.is_fixed_size_list(dtype)
    ):
        stripped = _strip_null_type(dtype.value_type)
        if stripped is None:
            return None
        value_field = pa.field(
            dtype.value_field.name,
            stripped,
            nullable=dtype.value_field.nullable,
            metadata=dtype.value_field.metadata,
        )
        if pa.types.is_list(dtype):
            return pa.list_(value_field)
        if pa.types.is_large_list(dtype):
            return pa.large_list(value_field)
        return pa.fixed_size_list(value_field, dtype.list_size)
    if pa.types.is_map(dtype):
        stripped_key = _strip_null_type(dtype.key_type)
        stripped_item = _strip_null_type(dtype.item_type)
        if stripped_key is None or stripped_item is None:
            return None
        return pa.map_(stripped_key, stripped_item)
    return None


def _strip_null_fields_from_schema(schema: "pa.Schema") -> "pa.Schema":
    """Return a copy of ``schema`` without ``pa.null()``-typed fields or subfields."""
    import pyarrow as pa

    fields = []
    for arrow_field in schema:
        stripped = _strip_null_type(arrow_field.type)
        if stripped is not None:
            fields.append(
                pa.field(
                    arrow_field.name,
                    stripped,
                    nullable=arrow_field.nullable,
                    metadata=arrow_field.metadata,
                )
            )
    return pa.schema(fields, metadata=schema.metadata)


@DeveloperAPI
class IcebergDatasink(Datasink[IcebergWriteResult]):
    """Iceberg datasink to write a Ray Dataset into an existing Iceberg table.
    This datasink handles concurrent writes by:
    - Each worker writes Parquet files to storage and returns DataFile metadata
    - The driver collects all DataFile objects and performs a single commit

    Schema evolution is supported:
    - New columns in incoming data are automatically added to the table schema
    - Type promotion across blocks is handled via schema reconciliation on the driver
    """

    def __init__(
        self,
        table_identifier: str,
        catalog_kwargs: Optional[Dict[str, Any]] = None,
        snapshot_properties: Optional[Dict[str, str]] = None,
        mode: SaveMode = SaveMode.APPEND,
        overwrite_filter: Optional["Expr"] = None,
        upsert_kwargs: Optional[Dict[str, Any]] = None,
        overwrite_kwargs: Optional[Dict[str, Any]] = None,
    ):
        """Initialize the IcebergDatasink

        Args:
            table_identifier: The identifier of the table such as `default.taxi_dataset`
            catalog_kwargs: Optional arguments to use when setting up the Iceberg catalog
            snapshot_properties: Custom properties to write to snapshot summary
            mode: Write mode - APPEND, UPSERT, or OVERWRITE. Defaults to APPEND.
                - APPEND: Add new data without checking for duplicates
                - UPSERT: Update existing rows or insert new ones based on a join condition
                - OVERWRITE: Replace table data (all data or filtered subset)
            overwrite_filter: Optional filter for OVERWRITE mode to perform partial overwrites.
                Must be a Ray Data expression from `ray.data.expressions`. Only rows matching
                this filter are replaced. If None with OVERWRITE mode, replaces all table data.
            upsert_kwargs: Optional arguments for upsert operations.
                Supported parameters: join_cols (List[str]), case_sensitive (bool),
                branch (str). Note: This implementation uses a copy-on-write strategy
                that always updates all columns for matched keys and inserts all new keys.
            overwrite_kwargs: Optional arguments to pass through to PyIceberg's table.overwrite()
                method. Supported parameters include case_sensitive (bool) and branch (str).
                See PyIceberg documentation for details.

        Note:
            Schema evolution is automatically enabled. New columns in the incoming data
            are automatically added to the table schema. The schema is extracted from
            the first input bundle when on_write_start is called.
        """
        self.table_identifier = table_identifier
        self._catalog_kwargs = (catalog_kwargs or {}).copy()
        self._snapshot_properties = (snapshot_properties or {}).copy()
        self._mode = mode
        self._overwrite_filter = overwrite_filter
        self._upsert_kwargs = (upsert_kwargs or {}).copy()
        self._overwrite_kwargs = (overwrite_kwargs or {}).copy()

        # Validate kwargs are only set for relevant modes
        if self._upsert_kwargs and self._mode != SaveMode.UPSERT:
            raise ValueError(
                f"upsert_kwargs can only be specified when mode is SaveMode.UPSERT, but mode is {self._mode}"
            )
        if self._overwrite_kwargs and self._mode != SaveMode.OVERWRITE:
            raise ValueError(
                f"overwrite_kwargs can only be specified when mode is SaveMode.OVERWRITE, but mode is {self._mode}"
            )
        if self._overwrite_filter and self._mode != SaveMode.OVERWRITE:
            raise ValueError(
                f"overwrite_filter can only be specified when mode is SaveMode.OVERWRITE, but mode is {self._mode}"
            )

        # Remove invalid parameters from overwrite_kwargs if present
        for invalid_param, reason in [
            (
                "overwrite_filter",
                "should be passed as a separate parameter to write_iceberg()",
            ),
            (
                "delete_filter",
                "is an internal PyIceberg parameter; use 'overwrite_filter' instead",
            ),
        ]:
            if self._overwrite_kwargs.pop(invalid_param, None) is not None:
                logger.warning(
                    f"Removed '{invalid_param}' from overwrite_kwargs: {reason}"
                )

        if "name" in self._catalog_kwargs:
            self._catalog_name = self._catalog_kwargs.pop("name")
        else:
            self._catalog_name = "default"

        self._table: "Table" = None
        self._io: "FileIO" = None
        self._table_metadata: "TableMetadata" = None
        self._data_context = DataContext.get_current()

    def __getstate__(self) -> dict:
        """Exclude `_table` during pickling."""
        state = self.__dict__.copy()
        state.pop("_table", None)
        return state

    def __setstate__(self, state: dict) -> None:
        self.__dict__.update(state)
        self._table = None

    def _with_retry(self, func: Callable, description: str) -> Any:
        """Execute a function with retry logic.

        This helper encapsulates the common retry pattern for Iceberg catalog
        operations, using the configured retry parameters from DataContext.

        Args:
            func: The callable to execute with retry logic.
            description: Human-readable description for logging/error messages.

        Returns:
            The result of calling func.
        """
        iceberg_config = self._data_context.iceberg_config
        return call_with_retry(
            func,
            description=description,
            match=iceberg_config.catalog_retried_errors,
            max_attempts=iceberg_config.catalog_max_attempts,
            max_backoff_s=iceberg_config.catalog_retry_max_backoff_s,
        )

    def _get_catalog(self) -> "Catalog":
        from pyiceberg import catalog

        return self._with_retry(
            lambda: catalog.load_catalog(self._catalog_name, **self._catalog_kwargs),
            description=f"load Iceberg catalog '{self._catalog_name}'",
        )

    def _reload_table(self) -> None:
        """Reload the Iceberg table from the catalog."""
        cat = self._get_catalog()
        self._table = self._with_retry(
            lambda: cat.load_table(self.table_identifier),
            description=f"load Iceberg table '{self.table_identifier}'",
        )
        self._io = self._table.io
        self._table_metadata = self._table.metadata

    def _get_upsert_cols(self) -> List[str]:
        """Get join columns for upsert, using table identifier fields as fallback."""
        upsert_cols = self._upsert_kwargs.get(_UPSERT_COLS_ID, [])
        if not upsert_cols:
            # Use table's identifier fields as fallback
            identifier_cols = []
            schema = self._table_metadata.schema()
            for field_id in schema.identifier_field_ids:
                col_name = schema.find_column_name(field_id)
                if col_name:
                    identifier_cols.append(col_name)
            return identifier_cols

        case_sensitive = self._upsert_kwargs.get("case_sensitive", True)

        # To support case insensitivity, we need to define a mapping of
        # provided (possibly case-modified) names to their original names in the schema
        if not case_sensitive:
            schema = self._table_metadata.schema()
            lower_to_original_mapping = {
                col.name.lower(): col.name for col in schema.fields
            }
            resolved_upsert_cols = []
            for upsert_col in upsert_cols:
                resolved_col = lower_to_original_mapping.get(upsert_col.lower())
                if resolved_col is None:
                    raise ValueError(
                        f"Upsert join column {upsert_col!r} does not match any column in "
                        f"table schema (case-insensitive)."
                    )
                resolved_upsert_cols.append(resolved_col)
            upsert_cols = resolved_upsert_cols

        return upsert_cols

    def _coarse_filter_from_bounds(
        self,
        key_bounds: Dict[str, Tuple[ColumnValue, ColumnValue]],
        upsert_cols: List[str],
    ) -> "BooleanExpression":
        """Build an O(1) coarse range filter from the aggregated key bounds.

        For each upsert column computes AND(GTE(col, min), LTE(col, max)). The bounds are
        aggregated from the write tasks, so this costs the driver nothing. The filter may
        match rows outside the upsert batch (filter overshoot); callers must anti-join to
        identify and preserve those rows.
        """
        from pyiceberg.expressions import (
            AlwaysTrue,
            And,
            GreaterThanOrEqual,
            LessThanOrEqual,
        )

        expr = None
        for col_name in upsert_cols:
            bounds = key_bounds.get(col_name)
            if bounds is None:
                continue
            min_val, max_val = bounds
            col_expr = And(
                GreaterThanOrEqual(col_name, min_val),
                LessThanOrEqual(col_name, max_val),
            )
            expr = col_expr if expr is None else And(expr, col_expr)

        return expr if expr is not None else AlwaysTrue()

    def _estimate_upsert_keys_memory(
        self, data_files: List["DataFile"], upsert_cols: List[str]
    ) -> int:
        """Estimate the heap ``_collect_upsert_keys`` needs to hold the join keys.

        The task only reads the join columns, so the estimate uses their on-disk sizes
        from the file metrics, falling back to the whole file when a file has none.
        """
        schema = self._table_metadata.schema()
        field_ids = [schema.find_field(col).field_id for col in upsert_cols]
        key_bytes = 0
        for data_file in data_files:
            column_sizes = data_file.column_sizes or {}
            if all(field_id in column_sizes for field_id in field_ids):
                key_bytes += sum(column_sizes[field_id] for field_id in field_ids)
            else:
                key_bytes += data_file.file_size_in_bytes
        return int(
            key_bytes
            * PARQUET_ENCODING_RATIO_ESTIMATE_DEFAULT
            * 2  # Bump memory estimate to account for the deduplicated copy of the keys
        )

    def _commit_upsert_scan_merge(
        self,
        txn: "Table.transaction",
        data_files: List["DataFile"],
        key_bounds: Dict[str, Tuple[ColumnValue, ColumnValue]],
        upsert_cols: List[str],
    ) -> None:
        """Upsert commit using coarse range filter + per-file distributed anti-join.

        ┌─────────────────────────────────────────────────────────────┐
        │  Stage 1: Build coarse filter (driver)                      │
        │    per-task min, max key bounds ──► coarse_filter           │
        └─────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
        ┌─────────────────────────────────────────────────────────────┐
        │  Stage 2: Plan candidate files (driver)                     │
        │    table.scan(coarse_filter).plan_files()                   │
        │        ──► file_scan_tasks                                  │
        └─────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
        ┌─────────────────────────────────────────────────────────────┐
        │  Stage 3: Rewrite (one _rewrite_iceberg_file task per file) │
        │    read file ─► anti-join keys ─► write preserved rows      │
        │    returns (old_file, preserved_files)                      │
        └─────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
        ┌─────────────────────────────────────────────────────────────┐
        │  Stage 4: Atomic overwrite (driver)                         │
        │    delete  old_file         (each rewritten candidate)      │
        │    append  preserved_files  (preserved rows kept)           │
        │    append  data_files       (new upsert payload)            │
        └─────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
                            commit_transaction

        1. Build an O(1) coarse range filter using min-max covering upsert key values (for each column).
        2. plan_files() on the driver to find candidate files that could be updated
        3. Dispatch one Ray task per candidate file. Each task reads its file,
           anti-joins against the upsert keys to find preserved rows (rows that
           the coarse delete would remove but that are NOT being upserted), and
           writes them as new data files directly to storage.
        4. Commit atomically via txn.update_snapshot().overwrite(): delete each
           original candidate file and append preserved files + new upsert data files.
        """
        import time

        case_sensitive = self._upsert_kwargs.get("case_sensitive", True)
        branch = self._upsert_kwargs.get("branch", "main")
        unknown = set(self._upsert_kwargs) - {
            _UPSERT_COLS_ID,
            "case_sensitive",
            "branch",
        }
        if unknown:
            logger.warning(
                "[scan-merge] ignoring unsupported upsert_kwargs: %s", sorted(unknown)
            )

        coarse_filter = self._coarse_filter_from_bounds(key_bounds, upsert_cols)
        logger.debug("[scan-merge] coarse_filter=%s", coarse_filter)

        # plan_files() reads only manifest metadata, no Parquet data on the driver.
        t0 = time.perf_counter()
        scan: "DataScan" = self._table.scan(
            row_filter=coarse_filter, case_sensitive=case_sensitive
        )
        # Use the specific branch for the scan
        scan = scan.use_ref(branch)
        file_scan_tasks: List["FileScanTask"] = list(scan.plan_files())

        logger.info(
            "[scan-merge] planned %d candidate file(s) in %.2fs",
            len(file_scan_tasks),
            time.perf_counter() - t0,
        )

        if not file_scan_tasks:
            # No existing files match the coarse filter, so it's a pure insert.
            self._append_and_commit(txn, data_files, branch=branch)
            return

        # The keys are columns of the data files this write just produced, so a single
        # task reads them and every rewrite task shares that one result. The reference is
        # passed on without being resolved, so the keys stay off the driver.
        keys_ref = _collect_upsert_keys.options(
            memory=self._estimate_upsert_keys_memory(data_files, upsert_cols)
        ).remote(data_files, upsert_cols, self._table_metadata, self._io)

        t0 = time.perf_counter()
        refs = [
            _rewrite_iceberg_file.options(
                memory=int(
                    task.file.file_size_in_bytes
                    * PARQUET_ENCODING_RATIO_ESTIMATE_DEFAULT
                    * 3  # Bump memory estimate to account for the anti-join and the preserved rows (also since to_record_batches materializes the entire table in memory, see https://github.com/apache/iceberg-python/issues/3036)
                ),
                num_cpus=1,
            ).remote(task, keys_ref, upsert_cols, self._table_metadata, self._io)
            for task in file_scan_tasks
        ]
        logger.info("[scan-merge] dispatched %d rewrite task(s)", len(refs))

        # Collect results with periodic progress logs so long rewrites aren't silent.
        results = []
        pending = list(refs)
        _LOG_INTERVAL = max(1, len(refs) // 10)  # log ~10 times total
        try:
            while pending:
                done, pending = ray.wait(
                    pending,
                    num_returns=min(_LOG_INTERVAL, len(pending)),
                    timeout=_REWRITE_STALL_TIMEOUT_S,
                    fetch_local=True,
                )
                if not done:
                    raise TimeoutError(
                        f"No Iceberg upsert rewrite task finished in "
                        f"{_REWRITE_STALL_TIMEOUT_S}s; {len(pending)}/{len(refs)} "
                        "still pending."
                    )
                results.extend(ray.get(done))
                logger.debug(
                    "[scan-merge] rewrite progress: %d/%d file(s) done (%.1fs elapsed)",
                    len(results),
                    len(refs),
                    time.perf_counter() - t0,
                )
        finally:
            # Results are discarded if we exit early, so don't leave rewrites running.
            for ref in pending:
                ray.cancel(ref)

        logger.info(
            "[scan-merge] all %d file(s) rewritten in %.2fs",
            len(refs),
            time.perf_counter() - t0,
        )

        # Count how many files were wholly deleted vs partially rewritten.
        n_whole_delete = n_partial = n_untouched = 0
        for old, preserved_files in results:
            if old is None:
                n_untouched += 1
            elif preserved_files:
                n_partial += 1
            else:
                n_whole_delete += 1
        logger.info(
            "[scan-merge] files: %d whole-delete, %d partial-rewrite, %d untouched",
            n_whole_delete,
            n_partial,
            n_untouched,
        )

        # Single atomic commit: schema update (already staged in txn), and overwrite.
        # _OverwriteFiles handles both file-level deletes and appends in one snapshot.
        t0 = time.perf_counter()
        with txn.update_snapshot(
            snapshot_properties=self._snapshot_properties, branch=branch
        ).overwrite() as snap:
            for old_file, preserved_files in results:
                if old_file is not None:
                    snap.delete_data_file(old_file)
                for preserved_file in preserved_files:
                    snap.append_data_file(preserved_file)
            for df in data_files:
                snap.append_data_file(df)

        self._with_retry(
            txn.commit_transaction,
            description=f"commit upsert transaction to Iceberg table '{self.table_identifier}'",
        )
        logger.info("[scan-merge] committed in %.2fs", time.perf_counter() - t0)

    def _append_and_commit(
        self,
        txn: "Table.transaction",
        data_files: List["DataFile"],
        branch: str = "main",
    ) -> None:
        """Append data files to a transaction and commit.

        Args:
            txn: PyIceberg transaction object
            data_files: List of DataFile objects to append
            branch: Iceberg branch to commit the snapshot to. Defaults to "main"
                to match pyiceberg's default
        """
        with txn._append_snapshot_producer(
            self._snapshot_properties, branch=branch
        ) as append_files:
            for data_file in data_files:
                append_files.append_data_file(data_file)

        self._with_retry(
            txn.commit_transaction,
            description=f"commit transaction to Iceberg table '{self.table_identifier}'",
        )

    def _commit_upsert(
        self,
        txn: "Table.transaction",
        data_files: List["DataFile"],
        key_bounds: Optional[Dict[str, Tuple[ColumnValue, ColumnValue]]],
    ) -> None:
        """Commit upsert transaction with copy-on-write strategy.

        Args:
            txn: PyIceberg transaction object
            data_files: List of DataFile objects to commit
            key_bounds: Per-join-column (min, max) over the rows written, as aggregated
                from the write tasks. Empty when every row had a NULL join key.
        """
        import time

        # Rows whose join column was NULL were excluded from the bounds by the write
        # tasks, so empty bounds mean nothing existing can match: this is a pure insert.
        if key_bounds:
            self._commit_upsert_scan_merge(
                txn, data_files, key_bounds, self._get_upsert_cols()
            )
            return

        logger.info(
            "[upsert commit] No non-NULL join keys, skipping the delete phase. "
            "Appending %d data files and committing ...",
            len(data_files),
        )
        t0 = time.perf_counter()
        branch = self._upsert_kwargs.get("branch", "main")
        self._append_and_commit(txn, data_files, branch=branch)
        logger.info(
            "[upsert commit] Append+commit done in %.2fs",
            time.perf_counter() - t0,
        )

    def _preserve_identifier_field_requirements(
        self, update: "UpdateSchema", table_schema: "Schema"
    ) -> None:
        """Ensure identifier fields remain required after schema union.

        When union_by_name is called with a schema that has nullable fields,
        PyIceberg may make identifier fields optional. Since identifier fields
        must be required, this helper ensures they remain required after union.

        Example:
            Table schema:   id: int (required, identifier), val: string
            Input schema:   id: int (optional),             val: string

            `union_by_name` merges them to:
                            id: int (optional),             val: string

            This violates the identifier constraint. This function forces `id`
            back to required in the pending update.

        Args:
            update: The UpdateSchema object from update_schema() context manager
            table_schema: The current table schema to get identifier field IDs from
        """
        from pyiceberg.types import NestedField

        identifier_field_ids = table_schema.identifier_field_ids
        for field_id in identifier_field_ids:
            # Check if this field has a pending update
            if field_id in update._updates:
                updated_field = update._updates[field_id]
                # If it was made optional (likely by union_by_name), force it back to required
                if not updated_field.required:
                    # Directly update the pending change to enforce required=True.
                    # We create a new NestedField because it might be immutable.
                    # We bypass _set_column_requirement because it has a check that
                    # incorrectly returns early if the original field is already required,
                    # ignoring the fact that we are overwriting a pending update.
                    update._updates[field_id] = NestedField(
                        field_id=updated_field.field_id,
                        name=updated_field.name,
                        field_type=updated_field.field_type,
                        doc=updated_field.doc,
                        required=True,
                        initial_default=updated_field.initial_default,
                        write_default=updated_field.write_default,
                    )

    def _update_schema_with_union(
        self,
        update: "UpdateSchema",
        new_schema: Union["pa.Schema", "Schema"],
        table_schema: "Schema",
    ) -> None:
        """Update schema using union_by_name while preserving identifier field requirements.

        Args:
            update: The UpdateSchema object.
            new_schema: The new schema to union with the table schema.
            table_schema: The current table schema.
        """
        update.union_by_name(new_schema)
        self._preserve_identifier_field_requirements(update, table_schema)

    def on_write_start(self, schema: Optional["pa.Schema"] = None) -> None:
        """Initialize table for writing and create a shared write UUID.

        Args:
            schema: The PyArrow schema of the data being written. This is
                automatically extracted from the first input bundle by the
                Write operator. Used to evolve the table schema before writing
                to avoid PyIceberg name mapping errors.
        """
        self._reload_table()

        # Evolve schema BEFORE any files are written
        # This prevents PyIceberg name mapping errors when incoming data has new columns
        if schema is not None:
            table_schema = self._table.metadata.schema()
            schema_to_union = (
                _strip_null_fields_from_schema(schema)
                if self._table_metadata.format_version < 3
                else schema
            )
            if len(schema_to_union) > 0:

                def _update_schema():
                    with self._table.update_schema() as update:
                        self._update_schema_with_union(
                            update, schema_to_union, table_schema
                        )

                self._with_retry(
                    _update_schema,
                    description=f"update schema for Iceberg table '{self.table_identifier}'",
                )
                # Succeeded, reload to get latest table version and exit.
                self._reload_table()

        # Validate join_cols for UPSERT mode before writing any files
        if self._mode == SaveMode.UPSERT:
            upsert_cols = self._upsert_kwargs.get(_UPSERT_COLS_ID, [])
            if not upsert_cols:
                # Check if table has identifier fields as fallback
                identifier_field_ids = (
                    self._table.metadata.schema().identifier_field_ids
                )
                if not identifier_field_ids:
                    raise ValueError(
                        "join_cols must be specified in upsert_kwargs for UPSERT mode "
                        "when table has no identifier fields"
                    )

    def _cast_null_columns_to_table_schema(
        self,
        pa_table: "pa.Table",
        table_arrow_schema: Optional["pa.Schema"],
    ) -> Tuple["pa.Table", Optional["pa.Schema"]]:
        """Cast null-typed columns to the Iceberg table's concrete Arrow types.

        PyArrow infers ``pa.null()`` for blocks where every row in a column is None,
        which PyIceberg rejects on format-version 2 tables. When the target column
        already exists in the table schema, casting the column preserves its nulls
        while giving PyIceberg a concrete type.
        """
        if not any(_contains_null_type(field.type) for field in pa_table.schema):
            return pa_table, table_arrow_schema

        import pyarrow as pa
        from pyiceberg.io import pyarrow as pyi_pa_io

        if table_arrow_schema is None:
            table_arrow_schema = pyi_pa_io.schema_to_pyarrow(
                self._table_metadata.schema()
            )

        for idx, arrow_field in enumerate(pa_table.schema):
            if not _contains_null_type(arrow_field.type):
                continue
            target_idx = table_arrow_schema.get_field_index(arrow_field.name)
            if target_idx == -1:
                if self._table_metadata.format_version < 3:
                    raise ValueError(
                        f"Column {arrow_field.name!r} has PyArrow null type (all values are "
                        f"null), which is not supported in Iceberg format version "
                        f"{self._table_metadata.format_version} and does not exist in "
                        f"table '{self.table_identifier}'. Cast the column to a "
                        f"concrete type before writing."
                    )
                continue
            target_type = table_arrow_schema.field(target_idx).type
            casted = pa_table.column(idx).cast(target_type)
            pa_table = pa_table.set_column(
                idx,
                pa.field(arrow_field.name, target_type, nullable=True),
                casted,
            )

        return pa_table, table_arrow_schema

    def write(self, blocks: Iterable[Block], ctx: TaskContext) -> IcebergWriteResult:
        """Write blocks to Parquet files in storage and return DataFile metadata with schemas.

        This runs on each worker in parallel. Files are written directly to storage
        (S3, HDFS, etc.) and only metadata is returned to the driver.
        Schema updates are NOT performed here - they happen on the driver.

        Args:
            blocks: Iterable of Ray Data blocks to write
            ctx: TaskContext object containing task-specific information

        Returns:
            IcebergWriteResult containing DataFile objects, upsert keys, and schemas.
        """
        from pyiceberg.io.pyarrow import _dataframe_to_data_files

        all_data_files = []
        block_schemas = []
        use_copy_on_write_upsert = self._mode == SaveMode.UPSERT
        key_bounds: Dict[str, Tuple[ColumnValue, ColumnValue]] = {}
        key_rows = 0
        null_key_rows = 0

        table_arrow_schema: Optional["pa.Schema"] = None

        for block in blocks:
            pa_table = BlockAccessor.for_block(block).to_arrow()
            if pa_table.num_rows > 0:
                pa_table, table_arrow_schema = self._cast_null_columns_to_table_schema(
                    pa_table, table_arrow_schema
                )
                block_schemas.append(pa_table.schema)

                # Fold this block's join keys into the running per-column bounds. Only
                # the bounds leave the task; see IcebergWriteResult.upsert_key_bounds.
                if use_copy_on_write_upsert:
                    upsert_cols = self._get_upsert_cols()
                    if len(upsert_cols) > 0:
                        kept, dropped = _merge_key_bounds(
                            key_bounds, pa_table.select(upsert_cols), upsert_cols
                        )
                        key_rows += kept
                        null_key_rows += dropped

                # Write data files to storage with retry for transient errors
                def _write_data_files():
                    return list(
                        _dataframe_to_data_files(
                            table_metadata=self._table_metadata,
                            df=pa_table,
                            io=self._io,
                        )
                    )

                iceberg_config = self._data_context.iceberg_config
                data_files = call_with_retry(
                    _write_data_files,
                    description=f"write data files to Iceberg table '{self.table_identifier}'",
                    match=self._data_context.retried_io_errors,
                    max_attempts=iceberg_config.write_file_max_attempts,
                    max_backoff_s=iceberg_config.write_file_retry_max_backoff_s,
                )
                all_data_files.extend(data_files)

        return IcebergWriteResult(
            data_files=all_data_files,
            upsert_key_bounds=key_bounds or None,
            upsert_key_rows=key_rows,
            upsert_null_key_rows=null_key_rows,
            schemas=block_schemas,
        )

    def _commit_overwrite(
        self, txn: "Table.transaction", data_files: List["DataFile"]
    ) -> None:
        """Commit data files using OVERWRITE mode.

        Follows the same two steps as PyIceberg's ``Transaction.delete()``: drop the
        files the filter covers entirely using manifest metadata alone, then rewrite the
        files it covers only partially. The difference is where the rewrite runs --
        PyIceberg reads and rewrites those files one at a time in the calling process,
        which here is the driver, so instead one Ray task per file does the work, the
        way ``_commit_upsert_scan_merge`` already does for UPSERT.
        """
        from pyiceberg.expressions import AlwaysTrue

        # Default - Full overwrite - delete all
        pyi_filter = AlwaysTrue()

        # Delete matching data if filter provided
        if self._overwrite_filter is not None:
            from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
                _IcebergExpressionVisitor,
            )

            visitor = _IcebergExpressionVisitor()
            pyi_filter = visitor.visit(self._overwrite_filter)

        # Append on the same branch the delete targeted (defaults to "main").
        branch = self._overwrite_kwargs.get("branch", "main")
        case_sensitive = self._overwrite_kwargs.get("case_sensitive", True)
        unknown = set(self._overwrite_kwargs) - {"branch", "case_sensitive"}
        if unknown:
            logger.warning(
                "[overwrite] ignoring unsupported overwrite_kwargs: %s", sorted(unknown)
            )

        # Step 1 (metadata only): drop the files the filter covers entirely. The
        # producer commits nothing when no whole file is affected.
        with txn.update_snapshot(
            snapshot_properties=self._snapshot_properties, branch=branch
        ).delete() as delete_snapshot:
            delete_snapshot.delete_by_predicate(pyi_filter, case_sensitive)

        # Step 2: the files the filter only partially covers have to be rewritten
        # without the matching rows.
        if delete_snapshot.rewrites_needed:
            self._rewrite_partially_matched_files(
                txn, pyi_filter, case_sensitive, branch
            )

        self._append_and_commit(txn, data_files, branch=branch)

    def _rewrite_partially_matched_files(
        self,
        txn: "Table.transaction",
        pyi_filter: "BooleanExpression",
        case_sensitive: bool,
        branch: str,
    ) -> None:
        """Rewrite files the overwrite filter partially covers, one Ray task per file.

        Each task reads its file, keeps the rows the filter does not match and writes
        them as new data files. The driver only plans the files (manifest metadata) and
        commits the resulting deletes and appends as a single OVERWRITE snapshot, which
        is the same snapshot PyIceberg's own rewrite path produces.
        """
        import time

        # Scan through the transaction, not the table, so the files the metadata-only
        # step already dropped are not planned again. This is what PyIceberg's own
        # ``Transaction.delete()`` does between its two steps.
        scan: "DataScan" = txn._scan(
            row_filter=pyi_filter, case_sensitive=case_sensitive
        )
        if branch is not None:
            scan = scan.use_ref(branch)
        # plan_files() reads only manifest metadata, no Parquet data on the driver.
        file_scan_tasks: List["FileScanTask"] = list(scan.plan_files())
        if not file_scan_tasks:
            return

        t0 = time.perf_counter()
        refs = [
            _rewrite_iceberg_file_by_filter.options(
                memory=int(
                    task.file.file_size_in_bytes
                    * PARQUET_ENCODING_RATIO_ESTIMATE_DEFAULT
                    * 3  # Bump memory estimate to account for the preserved rows
                ),
                num_cpus=1,
            ).remote(task, pyi_filter, case_sensitive, self._table_metadata, self._io)
            for task in file_scan_tasks
        ]
        logger.info("[overwrite] dispatched %d rewrite task(s)", len(refs))

        # Collect results with periodic progress logs, and fail instead of blocking
        # forever if no rewrite task finishes within the stall timeout.
        results = []
        pending = list(refs)
        _LOG_INTERVAL = max(1, len(refs) // 10)  # log ~10 times total
        try:
            while pending:
                done, pending = ray.wait(
                    pending,
                    num_returns=min(_LOG_INTERVAL, len(pending)),
                    timeout=_REWRITE_STALL_TIMEOUT_S,
                    fetch_local=True,
                )
                if not done:
                    raise TimeoutError(
                        f"No Iceberg overwrite rewrite task finished in "
                        f"{_REWRITE_STALL_TIMEOUT_S}s; {len(pending)}/{len(refs)} "
                        "still pending."
                    )
                results.extend(ray.get(done))
                logger.debug(
                    "[overwrite] rewrite progress: %d/%d file(s) done (%.1fs elapsed)",
                    len(results),
                    len(refs),
                    time.perf_counter() - t0,
                )
        except BaseException:
            for ref in pending:
                ray.cancel(ref)
            raise

        n_whole_delete = n_partial = n_untouched = 0
        for old_file, preserved_files in results:
            if old_file is None:
                n_untouched += 1
            elif preserved_files:
                n_partial += 1
            else:
                n_whole_delete += 1
        logger.info(
            "[overwrite] rewrote %d file(s) in %.2fs: %d whole-delete, %d partial, "
            "%d untouched",
            len(refs),
            time.perf_counter() - t0,
            n_whole_delete,
            n_partial,
            n_untouched,
        )
        # File metrics can say a file might match when no row does. If every task
        # came back untouched, there is nothing to delete or append, so skip the
        # snapshot rather than commit an empty OVERWRITE.
        if n_whole_delete == 0 and n_partial == 0:
            return

        with txn.update_snapshot(
            snapshot_properties=self._snapshot_properties, branch=branch
        ).overwrite() as snap:
            for old_file, preserved_files in results:
                if old_file is not None:
                    snap.delete_data_file(old_file)
                for preserved_file in preserved_files:
                    snap.append_data_file(preserved_file)

    def on_write_complete(self, write_result: WriteResult) -> None:
        """Complete the write by reconciling schemas and committing all data files.

        This runs on the driver after all workers finish writing files.
        Collects all DataFile objects and schemas from all workers, reconciles schemas
        (allowing type promotion), updates table schema if needed, then performs a single
        atomic commit.
        """
        import time

        t_start = time.perf_counter()
        logger.info("[on_write_complete] Starting commit phase (mode=%s)", self._mode)

        # Collect all data files and schemas from all workers
        all_data_files: List["DataFile"] = []
        all_schemas: List["pa.Schema"] = []
        key_bounds: Dict[str, Tuple[ColumnValue, ColumnValue]] = {}
        key_rows = 0
        null_key_rows = 0

        for write_return in write_result.write_returns:
            if not write_return:
                continue

            if write_return.data_files:  # Only add schema if we have data files
                all_data_files.extend(write_return.data_files)
                all_schemas.extend(write_return.schemas)
                key_rows += write_return.upsert_key_rows
                null_key_rows += write_return.upsert_null_key_rows
                for col, (col_min, col_max) in (
                    write_return.upsert_key_bounds or {}
                ).items():
                    if col in key_bounds:
                        prev_min, prev_max = key_bounds[col]
                        key_bounds[col] = (
                            min(prev_min, col_min),
                            max(prev_max, col_max),
                        )
                    else:
                        key_bounds[col] = (col_min, col_max)

        logger.info(
            "[on_write_complete] Collected results: %d data files, %d schema blocks, "
            "key bounds for %d column(s) over %d row(s) (%d dropped for NULL keys) "
            "(%.2fs)",
            len(all_data_files),
            len(all_schemas),
            len(key_bounds),
            key_rows,
            null_key_rows,
            time.perf_counter() - t_start,
        )

        if not all_data_files:
            logger.info("[on_write_complete] No data files written, nothing to commit")
            return

        # Reconcile all schemas from all blocks across all workers
        # Get table schema and union with reconciled schema using unify_schemas with promotion
        from pyiceberg.io import pyarrow as pyi_pa_io

        from ray.data._internal.arrow_ops.transform_pyarrow import unify_schemas

        logger.info("[on_write_complete] Reconciling %d schemas ...", len(all_schemas))
        t0 = time.perf_counter()
        table_schema = pyi_pa_io.schema_to_pyarrow(self._table.schema())
        final_reconciled_schema = unify_schemas(
            [table_schema] + all_schemas, promote_types=True
        )
        logger.info(
            "[on_write_complete] Schema reconciliation done in %.2fs",
            time.perf_counter() - t0,
        )

        # Create transaction and commit schema update + data files atomically
        txn = self._table.transaction()

        # Update table schema within the transaction if it differs
        if not final_reconciled_schema.equals(table_schema):
            logger.info(
                "[on_write_complete] Schema changed — updating table schema ..."
            )
            t0 = time.perf_counter()
            current_table_schema = self._table.metadata.schema()
            with txn.update_schema() as update:
                self._update_schema_with_union(
                    update, final_reconciled_schema, current_table_schema
                )
            logger.info(
                "[on_write_complete] Schema update done in %.2fs",
                time.perf_counter() - t0,
            )
        else:
            logger.info("[on_write_complete] Schema unchanged, skipping update")

        # Create transaction and commit based on mode
        logger.info(
            "[on_write_complete] Starting %s commit for %d data files ...",
            self._mode,
            len(all_data_files),
        )
        t0 = time.perf_counter()
        if self._mode == SaveMode.APPEND:
            self._append_and_commit(txn, all_data_files)
        elif self._mode == SaveMode.OVERWRITE:
            self._commit_overwrite(txn, all_data_files)
        elif self._mode == SaveMode.UPSERT:
            self._commit_upsert(txn, all_data_files, key_bounds)
        else:
            raise ValueError(f"Unsupported mode: {self._mode}")
        logger.info(
            "[on_write_complete] Commit complete in %.2fs (total on_write_complete=%.2fs)",
            time.perf_counter() - t0,
            time.perf_counter() - t_start,
        )
