import logging
import struct
import warnings
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, List, Optional

from ray._common.retry import call_with_retry
from ray._private.utils import INT32_MAX
from ray.data._internal.arrow_ops.transform_pyarrow import (
    reorder_columns_by_schema,
)
from ray.data._internal.execution.interfaces import TaskContext
from ray.data._internal.planner.plan_write_op import WRITE_UUID_KWARG_NAME
from ray.data._internal.savemode import SaveMode
from ray.data.block import Block, BlockAccessor
from ray.data.datasource.file_based_datasource import _resolve_kwargs
from ray.data.datasource.file_datasink import _FileDatasink
from ray.data.datasource.filename_provider import FilenameProvider

if TYPE_CHECKING:
    import pyarrow

WRITE_FILE_RETRY_MAX_BACKOFF_SECONDS = 32
FILE_FORMAT = "parquet"

# These args are part of https://arrow.apache.org/docs/python/generated/pyarrow.fs.FileSystem.html#pyarrow.fs.FileSystem.open_output_stream
# and are not supported by ParquetDatasink.
UNSUPPORTED_OPEN_STREAM_ARGS = {"path", "buffer", "metadata"}

# https://arrow.apache.org/docs/python/generated/pyarrow.dataset.write_dataset.html
ARROW_DEFAULT_MAX_ROWS_PER_GROUP = 1024 * 1024

DEFAULT_PARTITIONING_FLAVOR = "hive"

logger = logging.getLogger(__name__)


def choose_row_group_limits(
    row_group_size: Optional[int],
    min_rows_per_file: Optional[int],
    max_rows_per_file: Optional[int],
) -> tuple[Optional[int], Optional[int], Optional[int]]:
    """Configure row-group limits for Pyarrow's ``write_dataset`` API.

    Configures the ``min_rows_per_group``, ``max_rows_per_group``, and
    ``max_rows_per_file`` parameters based on Ray Data's configuration.

    Args:
        row_group_size: The requested row-group size.
        min_rows_per_file: The minimum number of rows per file.
        max_rows_per_file: The maximum number of rows per file.

    Returns:
        A tuple of (min_rows_per_group, max_rows_per_group, max_rows_per_file).
    """

    if (
        row_group_size is None
        and min_rows_per_file is None
        and max_rows_per_file is None
    ):
        return None, None, None

    elif row_group_size is None:
        # No explicit row group size provided. We are defaulting to
        # either the caller's min_rows_per_file or max_rows_per_file limits
        # or Arrow's defaults
        min_rows_per_group, max_rows_per_group, max_rows_per_file = (
            min_rows_per_file,
            max_rows_per_file,
            max_rows_per_file,
        )

        # If min_rows_per_group is provided and max_rows_per_group is not,
        # and min_rows_per_group is greater than Arrow's default max_rows_per_group,
        # we set max_rows_per_group to min_rows_per_group to avoid creating too many row groups.
        if (
            min_rows_per_group is not None
            and max_rows_per_group is None
            and min_rows_per_group > ARROW_DEFAULT_MAX_ROWS_PER_GROUP
        ):
            max_rows_per_group, max_rows_per_file = (
                min_rows_per_group,
                min_rows_per_group,
            )

        return min_rows_per_group, max_rows_per_group, max_rows_per_file

    elif row_group_size is not None and (
        min_rows_per_file is None or max_rows_per_file is None
    ):
        return row_group_size, row_group_size, max_rows_per_file

    else:
        # Clamp the requested `row_group_size` so that it is
        # * no smaller than `min_rows_per_file` (`lower`)
        # * no larger than `max_rows_per_file` (or Arrow's default cap) (`upper`)
        # This keeps each row-group within the per-file limits while staying
        # as close as possible to the requested size.
        clamped_group_size = max(
            min_rows_per_file, min(row_group_size, max_rows_per_file)
        )
        return clamped_group_size, clamped_group_size, max_rows_per_file


_UNPACK_INT32 = struct.Struct("=i").unpack_from
_UNPACK_INT64 = struct.Struct("=q").unpack_from


def _offset_span(array: "pyarrow.Array", *, large: bool) -> tuple[int, int]:
    """Return ``(start, length)`` from an offset-backed Arrow array's buffer.

    Reads only the two boundary offsets for ``array``'s logical slice
    ``[array.offset, array.offset + len(array)]`` without copying or
    materializing array data.

    Args:
        array: An offset-backed Arrow array (``string``, ``binary``, ``list``,
            ``map``, or their ``large_*`` variants).
        large: True if ``array`` uses 64-bit signed offsets, False for 32-bit.

    Returns:
        A ``(start, length)`` tuple giving the active byte span (for
        ``string``/``binary``) or child element slice (for ``list``/``map``).
    """
    n = len(array)
    if n == 0:
        return 0, 0
    offsets_buf = array.buffers()[1]
    if offsets_buf is None:
        return 0, 0
    if large:
        start = _UNPACK_INT64(offsets_buf, array.offset * 8)[0]
        end = _UNPACK_INT64(offsets_buf, (array.offset + n) * 8)[0]
    else:
        start = _UNPACK_INT32(offsets_buf, array.offset * 4)[0]
        end = _UNPACK_INT32(offsets_buf, (array.offset + n) * 4)[0]
    return start, end - start


class _OffsetCheckNode:
    """Tracks cumulative 32-bit offset usage for one node in an Arrow type tree."""

    __slots__ = (
        "field",
        "kind",
        "cumulative",
        "overflowed",
        "fully_overflowed",
        "child",
        "item_child",
        "struct_children",
    )

    def __init__(
        self,
        field: "pyarrow.Field",
        kind: str,
        *,
        child: Optional["_OffsetCheckNode"] = None,
        item_child: Optional["_OffsetCheckNode"] = None,
        struct_children: Optional[List[tuple[int, str, "_OffsetCheckNode"]]] = None,
    ):
        self.field = field
        self.kind = kind
        self.cumulative = 0
        self.overflowed = False
        self.fully_overflowed = False
        self.child = child
        self.item_child = item_child
        self.struct_children = struct_children

    def accumulate(self, array: "pyarrow.Array") -> None:
        """Accumulate active value bytes or child element counts from one chunk."""
        import pyarrow as pa

        if self.fully_overflowed or len(array) == 0:
            return
        atype = array.type
        if pa.types.is_null(atype):
            return

        kind = self.kind
        if kind == "string" or kind == "binary":
            if pa.types.is_string(atype) or pa.types.is_binary(atype):
                _, nbytes = _offset_span(array, large=False)
            elif pa.types.is_large_string(atype) or pa.types.is_large_binary(atype):
                _, nbytes = _offset_span(array, large=True)
            else:
                return
            self.cumulative += nbytes
            if self.cumulative > INT32_MAX:
                self.overflowed = True
                self.fully_overflowed = True

        elif kind == "list" or kind == "large_list":
            if pa.types.is_list(atype):
                start, count = _offset_span(array, large=False)
            elif pa.types.is_large_list(atype):
                start, count = _offset_span(array, large=True)
            elif pa.types.is_fixed_size_list(atype):
                # Heterogeneous-width fixed_size_list blocks unify to list /
                # large_list in the target schema while individual block chunks
                # remain FixedSizeListArray.
                start = array.offset * atype.list_size
                count = len(array) * atype.list_size
            else:
                return
            if kind == "list" and not self.overflowed:
                self.cumulative += count
                if self.cumulative > INT32_MAX:
                    self.overflowed = True
            child = self.child
            if child is not None and not child.fully_overflowed and count > 0:
                values = array.values
                if start != 0 or count != len(values):
                    values = values.slice(start, count)
                child.accumulate(values)
            if kind == "list":
                self.fully_overflowed = self.overflowed and (
                    child is None or child.fully_overflowed
                )
            else:
                assert child is not None
                self.fully_overflowed = child.fully_overflowed

        elif kind == "fixed_size_list":
            if not pa.types.is_fixed_size_list(atype):
                return
            child = self.child
            assert child is not None
            list_size = atype.list_size
            count = len(array) * list_size
            if count > 0:
                start = array.offset * list_size
                values = array.values
                if start != 0 or count != len(values):
                    values = values.slice(start, count)
                child.accumulate(values)
            self.fully_overflowed = child.fully_overflowed

        elif kind == "struct":
            if not pa.types.is_struct(atype):
                return
            struct_children = self.struct_children
            assert struct_children is not None
            num_fields = atype.num_fields
            all_done = True
            for idx, sub_name, sub_node in struct_children:
                if not sub_node.fully_overflowed:
                    if idx < num_fields and atype[idx].name == sub_name:
                        sub_node.accumulate(array.field(idx))
                    else:
                        found_idx = atype.get_field_index(sub_name)
                        if found_idx != -1:
                            sub_node.accumulate(array.field(found_idx))
                if not sub_node.fully_overflowed:
                    all_done = False
            self.fully_overflowed = all_done

        elif kind == "map":
            if not pa.types.is_map(atype):
                return
            start, count = _offset_span(array, large=False)
            key_node = self.child
            item_node = self.item_child
            if count > 0:
                # Access children through `array.values.field(...)` rather than
                # `array.keys` / `array.items` so any slice offset on the inner
                # entries StructArray is applied before slicing `[start, start + count]`.
                entries = array.values
                if key_node is not None and not key_node.fully_overflowed:
                    keys = entries.field(0)
                    if start != 0 or count != len(keys):
                        keys = keys.slice(start, count)
                    key_node.accumulate(keys)
                if item_node is not None and not item_node.fully_overflowed:
                    items = entries.field(1)
                    if start != 0 or count != len(items):
                        items = items.slice(start, count)
                    item_node.accumulate(items)
            self.fully_overflowed = (
                key_node is None or key_node.fully_overflowed
            ) and (item_node is None or item_node.fully_overflowed)

    def any_overflowed(self) -> bool:
        """Return True if this node or any descendant exceeded ``INT32_MAX``."""
        if self.overflowed:
            return True
        if self.child is not None and self.child.any_overflowed():
            return True
        if self.item_child is not None and self.item_child.any_overflowed():
            return True
        if self.struct_children is not None and any(
            sub_node.any_overflowed() for _, _, sub_node in self.struct_children
        ):
            return True
        return False

    def widen_field(self) -> "pyarrow.Field":
        """Rebuild ``self.field`` widening only overflowing nodes in its subtree."""
        import pyarrow as pa

        if not self.any_overflowed():
            return self.field

        dtype = self.field.type
        kind = self.kind
        if kind == "string":
            return self.field.with_type(pa.large_string())
        if kind == "binary":
            return self.field.with_type(pa.large_binary())
        if kind == "list":
            value_field = (
                self.child.widen_field()
                if self.child is not None
                else dtype.value_field
            )
            new_type = (
                pa.large_list(value_field) if self.overflowed else pa.list_(value_field)
            )
            return self.field.with_type(new_type)
        if kind == "large_list":
            assert self.child is not None
            return self.field.with_type(pa.large_list(self.child.widen_field()))
        if kind == "fixed_size_list":
            assert self.child is not None
            return self.field.with_type(
                pa.list_(self.child.widen_field(), dtype.list_size)
            )
        if kind == "struct":
            assert self.struct_children is not None
            widened_by_idx = {
                idx: sub_node.widen_field()
                for idx, _, sub_node in self.struct_children
                if sub_node.any_overflowed()
            }
            new_sub_fields = [
                widened_by_idx.get(idx, dtype[idx]) for idx in range(dtype.num_fields)
            ]
            return self.field.with_type(pa.struct(new_sub_fields))
        if kind == "map":
            new_key_field = (
                self.child.widen_field() if self.child is not None else dtype.key_field
            )
            new_item_field = (
                self.item_child.widen_field()
                if self.item_child is not None
                else dtype.item_field
            )
            return self.field.with_type(
                pa.map_(new_key_field, new_item_field, keys_sorted=dtype.keys_sorted)
            )
        return self.field


def _build_offset_check_node(field: "pyarrow.Field") -> Optional[_OffsetCheckNode]:
    """Build an ``_OffsetCheckNode`` tree for ``field``, or ``None`` if immune."""
    import pyarrow as pa

    dtype = field.type
    if isinstance(dtype, pa.BaseExtensionType):
        return None
    if pa.types.is_string(dtype):
        return _OffsetCheckNode(field, "string")
    if pa.types.is_binary(dtype):
        return _OffsetCheckNode(field, "binary")
    if pa.types.is_map(dtype):
        key_node = _build_offset_check_node(dtype.key_field)
        item_node = _build_offset_check_node(dtype.item_field)
        if key_node is None and item_node is None:
            return None
        return _OffsetCheckNode(field, "map", child=key_node, item_child=item_node)
    if pa.types.is_list(dtype):
        child = _build_offset_check_node(dtype.value_field)
        return _OffsetCheckNode(field, "list", child=child)
    if pa.types.is_large_list(dtype):
        child = _build_offset_check_node(dtype.value_field)
        if child is None:
            return None
        return _OffsetCheckNode(field, "large_list", child=child)
    if pa.types.is_fixed_size_list(dtype):
        child = _build_offset_check_node(dtype.value_field)
        if child is None:
            return None
        return _OffsetCheckNode(field, "fixed_size_list", child=child)
    if pa.types.is_struct(dtype):
        struct_children: List[tuple[int, str, _OffsetCheckNode]] = []
        for idx, sub_field in enumerate(dtype):
            sub_node = _build_offset_check_node(sub_field)
            if sub_node is not None:
                struct_children.append((idx, sub_field.name, sub_node))
        if not struct_children:
            return None
        return _OffsetCheckNode(field, "struct", struct_children=struct_children)
    return None


def _widen_offset_overflowing_columns(
    tables: List["pyarrow.Table"], schema: "pyarrow.Schema"
) -> "pyarrow.Schema":
    """Promote 32-bit-offset Arrow types to 64-bit variants when needed.

    Arrow addresses the data of ``string`` and ``binary`` arrays (at most
    ``INT32_MAX`` value bytes) and the child elements of ``list`` arrays (at
    most ``INT32_MAX`` child elements) with int32 offsets. When the Parquet
    writer coalesces blocks into a large row group (e.g. because
    ``min_rows_per_file`` set ``min_rows_per_group``), PyArrow concatenates
    each column and nested child array of that row group into one contiguous
    array. If any ``string``, ``binary``, or ``list`` node -- whether top-level
    or nested inside ``list``, ``large_list``, ``fixed_size_list``, ``struct``,
    or ``map`` -- exceeds ``INT32_MAX`` across the blocks in this write,
    ``write_dataset`` fails with an offset-overflow error or truncates data.

    Recursively inspects candidate columns by reading only the two boundary
    offsets per chunk (accounting for sliced chunks without materializing or
    concatenating data) across the write task's blocks and promotes only the
    specific overflowing nodes (``string -> large_string``,
    ``binary -> large_binary``, ``list -> large_list``), preserving field
    names, nullability, and field/schema metadata. Note that accumulation spans
    all blocks handed to the write task (so multi-row-group writes may promote
    conservatively), and ``map`` entry-offset counts exceeding ``INT32_MAX``
    cannot be widened because Arrow has no ``large_map`` type, though keys and
    values inside ``map`` are widened normally.

    Args:
        tables: The blocks about to be written together in one task.
        schema: The unified output schema for those blocks.

    Returns:
        ``schema`` unchanged when no node overflows, otherwise a copy with the
        overflowing 32-bit-offset nodes promoted to their ``large_*`` variant.
    """
    import pyarrow as pa

    root_nodes: List[tuple[int, str, _OffsetCheckNode]] = []
    for schema_idx, field in enumerate(schema):
        node = _build_offset_check_node(field)
        if node is not None:
            root_nodes.append((schema_idx, field.name, node))
    if not root_nodes:
        return schema

    for table in tables:
        if table.num_rows == 0:
            continue
        table_schema = table.schema
        num_cols = len(table_schema)
        all_done = True
        for schema_idx, name, node in root_nodes:
            if not node.fully_overflowed:
                if (
                    schema_idx < num_cols
                    and table_schema.field(schema_idx).name == name
                ):
                    col = table.column(schema_idx)
                else:
                    col_idx = table_schema.get_field_index(name)
                    if col_idx == -1:
                        all_done = False
                        continue
                    col = table.column(col_idx)
                for chunk in col.chunks:
                    node.accumulate(chunk)
                    if node.fully_overflowed:
                        break
            if not node.fully_overflowed:
                all_done = False
        if all_done:
            break

    if not any(node.any_overflowed() for _, _, node in root_nodes):
        return schema

    widened_by_idx = {
        schema_idx: node.widen_field()
        for schema_idx, _, node in root_nodes
        if node.any_overflowed()
    }
    new_fields = [
        widened_by_idx.get(idx, schema.field(idx)) for idx in range(len(schema))
    ]
    return pa.schema(new_fields, metadata=schema.metadata)


class ParquetDatasink(_FileDatasink):
    def __init__(
        self,
        path: str,
        *,
        partition_cols: Optional[List[str]] = None,
        arrow_parquet_args_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        arrow_parquet_args: Optional[Dict[str, Any]] = None,
        min_rows_per_file: Optional[int] = None,
        max_rows_per_file: Optional[int] = None,
        min_bytes_per_file: Optional[int] = None,
        filesystem: Optional["pyarrow.fs.FileSystem"] = None,
        try_create_dir: bool = True,
        open_stream_args: Optional[Dict[str, Any]] = None,
        filename_provider: Optional[FilenameProvider] = None,
        dataset_uuid: Optional[str] = None,
        mode: SaveMode = SaveMode.APPEND,
    ):
        if arrow_parquet_args_fn is None:
            arrow_parquet_args_fn = lambda: {}  # noqa: E731

        if arrow_parquet_args is None:
            arrow_parquet_args = {}

        self.arrow_parquet_args_fn = arrow_parquet_args_fn
        self.arrow_parquet_args = arrow_parquet_args
        self.min_rows_per_file = min_rows_per_file
        self.max_rows_per_file = max_rows_per_file
        self.min_bytes_per_file = min_bytes_per_file
        self.partition_cols = partition_cols

        if self.partition_cols and self.min_rows_per_file is not None:
            warnings.warn(
                "Using `min_rows_per_file` with non-empty `partition_cols` is "
                "deprecated and will no longer be supported after February 2027. "
                "Use `repartition(num_blocks=..., keys=partition_cols)` and "
                "`max_rows_per_file` instead.",
                DeprecationWarning,
                stacklevel=3,
            )

        if self.min_bytes_per_file is not None and self.min_bytes_per_file <= 0:
            raise ValueError("min_bytes_per_file must be a positive integer")

        if self.min_bytes_per_file is not None and any(
            value is not None
            for value in (self.min_rows_per_file, self.max_rows_per_file)
        ):
            raise ValueError(
                "min_bytes_per_file cannot be used with min_rows_per_file or "
                "max_rows_per_file"
            )

        if self.min_rows_per_file is not None and self.max_rows_per_file is not None:
            if self.min_rows_per_file > self.max_rows_per_file:
                raise ValueError(
                    "min_rows_per_file must be less than or equal to max_rows_per_file"
                )

        if open_stream_args is not None:
            intersecting_keys = UNSUPPORTED_OPEN_STREAM_ARGS.intersection(
                set(open_stream_args.keys())
            )
            if intersecting_keys:
                logger.warning(
                    "open_stream_args contains unsupported arguments: %s. These arguments "
                    "are not supported by ParquetDatasink. They will be ignored.",
                    intersecting_keys,
                )

            if "compression" in open_stream_args:
                self.arrow_parquet_args["compression"] = open_stream_args["compression"]

        if ("partitioning_flavor" in self.arrow_parquet_args) or (
            self.arrow_parquet_args_fn is not None
            and "partitioning_flavor" in self.arrow_parquet_args_fn()
        ):
            if self.partition_cols is None:
                raise ValueError(
                    "partition_cols must be provided when partitioning_flavor is set."
                )

        super().__init__(
            path,
            filesystem=filesystem,
            try_create_dir=try_create_dir,
            open_stream_args=open_stream_args,
            filename_provider=filename_provider,
            dataset_uuid=dataset_uuid,
            file_format=FILE_FORMAT,
            mode=mode,
        )

    def write(
        self,
        blocks: Iterable[Block],
        ctx: TaskContext,
    ) -> None:
        import pyarrow as pa

        blocks = list(blocks)

        if all(BlockAccessor.for_block(block).num_rows() == 0 for block in blocks):
            return

        blocks = [
            block for block in blocks if BlockAccessor.for_block(block).num_rows() > 0
        ]

        filename = self.filename_provider.get_filename_for_task(
            ctx.kwargs[WRITE_UUID_KWARG_NAME], ctx.task_idx
        )
        write_kwargs = _resolve_kwargs(
            self.arrow_parquet_args_fn, **self.arrow_parquet_args
        )
        user_schema = write_kwargs.pop("schema", None)

        # For partitioning_flavor, if it's not provided, the default is "hive"
        # Otherwise, it follows pyarrow's behavior: None for directory,
        # "hive" for hive, and "filename" for FilenamePartitioning.
        partitioning_flavor = write_kwargs.pop(
            "partitioning_flavor", DEFAULT_PARTITIONING_FLAVOR
        )

        def write_blocks_to_path():
            tables = [BlockAccessor.for_block(block).to_arrow() for block in blocks]
            if user_schema is None:
                output_schema = pa.unify_schemas([table.schema for table in tables])
                # Coalescing many blocks into one row group can push top-level
                # or nested `string`/`binary`/`list` nodes past Arrow's
                # int32-offset limit; promote overflowing nodes to their
                # `large_*` variant before writing.
                output_schema = _widen_offset_overflowing_columns(tables, output_schema)
            else:
                output_schema = user_schema

            self._write_parquet_files(
                tables,
                filename,
                output_schema,
                ctx.kwargs[WRITE_UUID_KWARG_NAME],
                write_kwargs,
                partitioning_flavor,
            )

        logger.debug(f"Writing {filename} file to {self.path}.")

        call_with_retry(
            write_blocks_to_path,
            description=f"write '{filename}' to '{self.path}'",
            match=self._data_context.retried_io_errors,
            max_attempts=self._data_context.io_retry_max_attempts,
            max_backoff_s=WRITE_FILE_RETRY_MAX_BACKOFF_SECONDS,
        )

    def _get_basename_template(self, filename: str, write_uuid: str) -> str:
        # Check if write_uuid is present in filename, add if missing
        if write_uuid not in filename and self.mode == SaveMode.APPEND:
            raise ValueError(
                f"Write UUID '{write_uuid}' missing from filename template '{filename}'. This could result in files being overwritten."
                f"Modify your FileNameProvider implementation to include the `write_uuid` into the filename template or change your write mode to SaveMode.OVERWRITE. "
            )
        # Check if filename is already templatized
        if "{i}" in filename:
            # Filename is already templatized, but may need file extension
            if not filename.endswith(f".{FILE_FORMAT}"):
                # Add file extension to templatized filename
                basename_template = f"{filename}.{FILE_FORMAT}"
            else:
                # Already has extension, use as-is
                basename_template = filename
        elif not filename.endswith(f".{FILE_FORMAT}"):
            # No extension and not templatized, add extension and template
            basename_template = f"{filename}-{{i}}.{FILE_FORMAT}"
        else:
            # TODO(@goutamvenkat-anyscale): Add a warning if you pass in a custom
            # filename provider and it isn't templatized.
            # Use pathlib.Path to properly handle filenames with dots
            filename_path = Path(filename)
            stem = filename_path.stem  # filename without extension
            assert "." not in stem, "Filename should not contain a dot"
            suffix = filename_path.suffix  # extension including the dot
            basename_template = f"{stem}-{{i}}{suffix}"
        return basename_template

    def _write_parquet_files(
        self,
        tables: List["pyarrow.Table"],
        filename: str,
        output_schema: "pyarrow.Schema",
        write_uuid: str,
        write_kwargs: Dict[str, Any],
        partitioning_flavor: Optional[str],
    ) -> None:
        import pyarrow.dataset as ds

        # Make every incoming batch conform to the final schema *before* writing.
        # `pa.unify_schemas` above fixed column order from the first block.
        for idx, table in enumerate(tables):
            if output_schema and not table.schema.equals(output_schema):
                table = reorder_columns_by_schema(table, output_schema)
                table = table.cast(output_schema)
            tables[idx] = table

        row_group_size = write_kwargs.pop("row_group_size", None)

        # We set this to "overwrite_or_ignore", to avoid the race condition seen in parallel writes when this is set to "error". The driver already handles the save mode check in on_write_start.
        existing_data_behavior = "overwrite_or_ignore"

        (
            min_rows_per_group,
            max_rows_per_group,
            max_rows_per_file,
        ) = choose_row_group_limits(
            row_group_size,
            min_rows_per_file=self.min_rows_per_file,
            max_rows_per_file=self.max_rows_per_file,
        )

        basename_template = self._get_basename_template(filename, write_uuid)

        # Note that the driver already handles the save mode logic, checking if the directory exists and raising an error if it does on SaveMode.ERROR
        ds.write_dataset(
            data=tables,
            base_dir=self.path,
            schema=output_schema,
            basename_template=basename_template,
            filesystem=self.filesystem,
            partitioning=self.partition_cols,
            format=FILE_FORMAT,
            existing_data_behavior=existing_data_behavior,
            partitioning_flavor=partitioning_flavor,
            use_threads=True,
            min_rows_per_group=min_rows_per_group,
            max_rows_per_group=max_rows_per_group,
            max_rows_per_file=max_rows_per_file,
            file_options=ds.ParquetFileFormat().make_write_options(**write_kwargs),
            create_dir=self.try_create_dir,
        )

    @property
    def min_rows_per_write(self) -> Optional[int]:
        return self.min_rows_per_file

    @property
    def min_bytes_per_write(self) -> Optional[int]:
        return self.min_bytes_per_file
