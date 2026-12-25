from __future__ import annotations

import logging
import math
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field as dataclass_field
from enum import Enum, auto
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Any,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    NamedTuple,
    Tuple,
)

import pyarrow as pa
import pyarrow.dataset as pds
import pyarrow.fs as pafs
from pyarrow.parquet import ColumnSchema, FileMetaData, ParquetSchema, RowGroupMetaData

import ray
from ray._common.utils import env_float, env_integer
from ray.data._internal.datasource_v2.common.file_pruners import (
    PartitionPredicatePruner,
)
from ray.data._internal.datasource_v2.common.file_reader import file_dataset_schema
from ray.data._internal.datasource_v2.common.partitioning_utils import (
    _evaluate_path_predicate,
    _PartitionValueParser,
)
from ray.data._internal.datasource_v2.common.pushdown_utils import (
    _split_predicate_by_columns,
    combine_predicates,
    has_arithmetic,
)
from ray.data._internal.datasource_v2.common.top_n_pruner import KeyBounds
from ray.data._internal.datasource_v2.formats.parquet.decoded_size import (
    LeafProfile,
    Read,
    added_bytes,
    build_leaf_profiles,
    estimate_added_columns,
    leaf_chunks,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_decode_peak import (
    estimate_cast,
    estimate_row_group_peak,
    estimate_row_group_work,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_file_chunking_utils import (
    _row_group_unit_id,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_row_group_coalescing import (
    coalesce_row_groups,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_size_statistics import (
    LeafSizeStats,
    read_footer_stats,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_utils import (
    READER_CPU_COUNT,
    _bounds_order_every_row,
    _row_group_uncompressed_size,
    read_format_kwargs,
)
from ray.data._internal.datasource_v2.formats.parquet.row_group_match_counts import (
    RowCount,
    RowGroupId,
    count_matching_rows,
)
from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileChunk
from ray.data._internal.planner.plan_expression.expression_visitors import (
    _ColumnSubstitutionVisitor,
    get_column_references,
)
from ray.data._internal.util import call_with_retry, filesystem_for_sized_opens
from ray.data.checkpoint.generated_id import GENERATED_ID_COLUMN_TYPE
from ray.data.datasource.partitioning import Partitioning, _broadcast_partition_value
from ray.data.expressions import Operation, lit
from ray.data.util.expression_utils import (
    _combine_predicate_chain,
    _flatten_and_split_predicate_chain,
)

if TYPE_CHECKING:
    import pyarrow.compute as pc

    from ray.data.expressions import Expr

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ChunkedFile:
    """The footer-derived runs of row groups for a single file."""

    file: FileInfo  # path and on-disk size, from the file listing
    row_groups: Tuple[FileChunk, ...]
    # Each run's bounds on the top-N sort column, in ``row_groups`` order;
    # empty when the listing wasn't asked for them.
    key_bounds: Tuple[KeyBounds | None, ...] = ()


def _column_leaves(
    columns: list[ColumnSchema], names: Iterable[str]
) -> dict[str, list[int]]:
    """Each of ``names`` the file has, in that order, as its leaf indices."""
    leaves: dict[str, list[int]] = {name: [] for name in names}
    for leaf_idx, column in enumerate(columns):
        # A leaf belongs to the longest of its path's dotted prefixes in ``names``,
        # once: a flat ``user.id`` beside a ``user`` column is ``user.id``'s alone.
        # A flat column's name may itself hold dots (``sepal.length``), so the
        # whole path is tried first.
        parts = column.path.split(".")
        for end in range(len(parts), 0, -1):
            indices = leaves.get(".".join(parts[:end]))
            if indices is not None:
                indices.append(leaf_idx)
                break
    return {name: indices for name, indices in leaves.items() if indices}


def _names_in_file(
    file_schema: pa.Schema, column_field_ids: Mapping[str, int]
) -> dict[str, str]:
    """The name ``file_schema`` gives each read column it names differently,
    matched by Parquet field id."""
    by_id = {}
    for field in file_schema:
        field_id = (field.metadata or {}).get(b"PARQUET:field_id")
        if field_id is not None:
            by_id[int(field_id)] = field.name
    taken = set(by_id.values())
    names = {}
    for name, field_id in column_field_ids.items():
        if field_id in by_id:
            if by_id[field_id] != name:
                names[name] = by_id[field_id]
        elif name in taken:
            # The file's column of this name is another column; this one is absent.
            names[name] = f"{name}#{field_id}"
    return names


class _FileSizing(NamedTuple):
    """What sizing a file's row groups needs, resolved once per file."""

    file_size: int | None  # the file's bytes on disk, if the filesystem knows
    columns: list[ColumnSchema]  # every leaf, by leaf index
    leaf_indices: list[int]  # the leaves a read task decodes
    column_leaves: list[list[int]]  # each column read, in PyArrow's order, as leaves
    # As PyArrow decodes them, ``None`` for a leaf or a file the estimator doesn't model.
    profiles: list[LeafProfile | None] | None
    # The schema a read task casts the file's batches to, ``None`` if to none.
    pinned_schema: pa.Schema | None
    # The columns the pin retypes, as their leaves, and the leaves as the pin
    # casts them; empty and ``None`` when it retypes none.
    cast_leaves: dict[str, list[int]]
    cast_profiles: list[LeafProfile | None] | None
    file_schema: pa.Schema | None
    read: Read  # the columns it appends


@dataclass(frozen=True)
class RowGroupSizingConfig:
    """The knobs of sizing a file's row groups from its footer. Each defaults to its
    environment variable, read where the config is built: on the driver."""

    # What a row group's unestimated leaves, those the estimator doesn't model, add
    # to its decoded size, and so to its peak: this many times their uncompressed
    # bytes, and never less than the floor.
    unestimated_ratio: float = dataclass_field(
        default_factory=lambda: env_float("RAY_DATA_PARQUET_UNESTIMATED_RATIO", 4.0)
    )
    unestimated_min_bytes: int = dataclass_field(
        default_factory=lambda: env_integer(
            "RAY_DATA_PARQUET_UNESTIMATED_MIN_BYTES", 12 << 20
        )
    )
    # Sizing a row group from the footer takes about 10 microseconds a leaf. A file
    # with more column chunks to size than this has only its first, middle and last
    # row groups sized, and the rest scaled from those three.
    max_sized_column_chunks: int = dataclass_field(
        default_factory=lambda: env_integer(
            "RAY_DATA_PARQUET_MAX_SIZED_COLUMN_CHUNKS", 1000
        )
    )
    # A scaled row group may hold longer values than the sized ones, so it leans high.
    scaled_size_factor: float = dataclass_field(
        default_factory=lambda: env_float("RAY_DATA_PARQUET_SCALED_SIZE_FACTOR", 1.25)
    )


class _RowGroupSizes(NamedTuple):
    """A row group's estimated decoded and peak bytes, and the part of each it pays
    whatever its rows."""

    decoded: int
    peak: int
    fixed_decoded: int
    fixed_peak: int


def _row_groups_to_size(
    rg_ids: list[int], num_leaves: int, max_sized_column_chunks: int
) -> list[int]:
    """The row groups sized from the footer; the others are scaled from them."""
    if num_leaves * len(rg_ids) <= max_sized_column_chunks:
        return rg_ids
    return sorted({rg_ids[0], rg_ids[(len(rg_ids) - 1) // 2], rg_ids[-1]})


class _SizedRates:
    """The most a file's sized row groups decode to and peak at, per row and per
    stored byte, and the least any peaks above its decoded bytes. The rates leave
    out the fixed part of the sizes, which a row group pays whatever its rows."""

    def __init__(self, scaled_size_factor: float):
        self._scaled_size_factor = scaled_size_factor
        self._decoded_per_row = self._decoded_per_byte = 0.0
        self._peak_per_row = self._peak_per_byte = 0.0
        self._fixed_decoded = self._fixed_peak = 0
        self._least_overhead = math.inf

    def add(
        self, row_group: RowGroupMetaData, uncompressed: int, sizes: _RowGroupSizes
    ) -> None:
        """Count a sized row group, whose read leaves are ``uncompressed`` bytes."""
        rows = max(row_group.num_rows, 1)
        stored = max(row_group.total_byte_size, 1)
        self._least_overhead = min(self._least_overhead, sizes.peak - sizes.decoded)
        self._fixed_decoded = max(self._fixed_decoded, sizes.fixed_decoded)
        self._fixed_peak = max(self._fixed_peak, sizes.fixed_peak)
        decoded = sizes.decoded - sizes.fixed_decoded
        peak = sizes.peak - sizes.fixed_peak
        self._decoded_per_row = max(self._decoded_per_row, decoded / rows)
        # No less than the uncompressed bytes, so a scaled row group isn't sized
        # under them either.
        self._decoded_per_byte = max(
            self._decoded_per_byte, decoded / stored, uncompressed / stored
        )
        self._peak_per_row = max(self._peak_per_row, peak / rows)
        self._peak_per_byte = max(self._peak_per_byte, peak / stored)

    def sizes(self, row_group: RowGroupMetaData) -> tuple[int, int]:
        """The decoded and peak bytes of a row group not sized itself."""
        rows, stored = row_group.num_rows, row_group.total_byte_size
        decoded = self._fixed_decoded + math.ceil(
            self._scaled_size_factor
            * max(self._decoded_per_row * rows, self._decoded_per_byte * stored)
        )
        peak = self._fixed_peak + self._scaled_size_factor * max(
            self._peak_per_row * rows, self._peak_per_byte * stored
        )
        return decoded, math.ceil(max(peak, decoded + self._least_overhead))


# The files' leaf profiles a reader keeps: a dataset's files mostly share a schema.
_MAX_KEPT_PROFILES = 8


class _KeptProfiles(NamedTuple):
    """What ``build_leaf_profiles`` returned for these arguments."""

    parquet_schema: ParquetSchema
    created_by: str
    pinned_schema: pa.Schema | None
    format_kwargs: dict
    profiles: list[LeafProfile | None] | None


# Half floats are the odd one out: they ride on FIXED_LEN_BYTE_ARRAY, which
# also carries decimals and UUIDs, so they are only identifiable by logical type.
_FLOAT_PHYSICAL_TYPES = frozenset({"FLOAT", "DOUBLE"})
_FLOAT16_LOGICAL_TYPE = "FLOAT16"


def _read_schema_matches_physical_schema(
    expr: "Expr", physical_schema: pa.Schema, read_schema: pa.Schema | None
) -> bool:
    """Whether the file stores every column of ``expr`` at the read's type."""
    if read_schema is None:
        return False
    return all(
        physical_schema.get_field_index(name) != -1
        and read_schema.get_field_index(name) != -1
        and physical_schema.field(name).type == read_schema.field(name).type
        for name in get_column_references(expr)
    )


def _cast_keeps_values(file_type: pa.DataType, read_type: pa.DataType) -> bool:
    """Whether the read's cast to ``read_type`` keeps every value or raises."""
    if pa.types.is_integer(file_type) and pa.types.is_integer(read_type):
        return True
    if pa.types.is_floating(file_type) and pa.types.is_floating(read_type):
        return read_type.bit_width >= file_type.bit_width
    return file_type == read_type


def _columns_changed_by_cast(
    names: Iterable[str], physical_schema: pa.Schema, read_schema: pa.Schema | None
) -> set[str]:
    """Columns whose file statistics may not bound the values the read sees.

    The read casts each file to ``read_schema``, and some casts change values
    without raising: float64 2.50000001 becomes float32 2.5.
    """
    if read_schema is None:
        return set()
    return {
        name
        for name in names
        if physical_schema.get_field_index(name) != -1
        and (
            read_schema.get_field_index(name) == -1
            or not _cast_keeps_values(
                physical_schema.field(name).type, read_schema.field(name).type
            )
        )
    }


def _is_float_leaf(column: ColumnSchema) -> bool:
    """Whether a Parquet leaf holds floating-point values, and so maybe NaN."""
    if column.physical_type in _FLOAT_PHYSICAL_TYPES:
        return True
    logical_type = column.logical_type
    return logical_type is not None and logical_type.type == _FLOAT16_LOGICAL_TYPE


class _FilterNullState(Enum):
    """What a row group's footer says about nulls in the filter columns."""

    HAS_NULLS = auto()
    NULL_FREE = auto()
    UNKNOWN = auto()


def _filter_null_state(
    row_group: RowGroupMetaData, indices: list[int]
) -> _FilterNullState:
    """What the footer records about nulls in these leaves of the row group.

    A null recorded in one leaf wins over a missing null count in another.
    """
    unknown = False
    for j in indices:
        stats = row_group.column(j).statistics
        if stats is None or not stats.has_null_count:
            unknown = True
        elif stats.null_count > 0:
            return _FilterNullState.HAS_NULLS
    return _FilterNullState.UNKNOWN if unknown else _FilterNullState.NULL_FREE


def _bind_partition_values(
    predicate: Expr, values: Mapping[str, Any], schema: pa.Schema | None
) -> Expr:
    """``predicate`` with each partition column replaced by this file's value."""
    return _ColumnSubstitutionVisitor(
        {
            name: lit(_broadcast_partition_value(name, values[name], 1, schema)[0])
            for name in get_column_references(predicate)
            if name in values
        }
    ).visit(predicate)


class _FilterLeaves(NamedTuple):
    """Where the predicate's columns sit in a file's schema.

    A Parquet file has one schema, so this holds for all of its row groups and
    is resolved once per file. ``all_filter_columns_found`` is false when some
    predicate column has no leaf in the schema at all; pruning is then skipped
    because PyArrow would raise on the missing field. ``has_float_leaf`` marks
    a predicate column that may hold NaN -- see ``_rg_can_fully_match``.
    """

    indices: list[int]
    all_filter_columns_found: bool
    has_float_leaf: bool = False
    # Each predicate column the file has, as its leaf indices.
    by_name: Mapping[str, list[int]] = {}


class FooterReader:
    """Reads Parquet footers and chunks files into row-group runs.

    Each run carries its estimated decoded size and PyArrow's estimated peak
    memory decoding it, both from the footer.

    Run as a pool of Ray actors (see :data:`FooterReaderActor`) to spread footer
    IO across the cluster instead of bottlenecking on the driver. ``read_footers``
    is a streaming generator that yields ``ChunkedFile`` in small batches as their
    footers land, so the driver does far fewer object-store fetches than one per
    file.
    """

    def __init__(
        self,
        filesystem: pafs.FileSystem,
        io_concurrency: int = 128,
        filter_expr: "Expr" | None = None,
        projected_cols: list[str] | None = None,
        coalesce_bytes: int = 0,
        retried_io_errors: list[str] | None = None,
        excluded_read_unit_ids: AbstractSet[str] | None = None,
        partitioning: Partitioning | None = None,
        partition_pruner: PartitionPredicatePruner | None = None,
        logical_schema: pa.Schema | None = None,
        format_kwargs: dict | None = None,
        read_schema: pa.Schema | None = None,
        synthesized_columns: Collection[str] = (),
        sizing_config: RowGroupSizingConfig | None = None,
        decode_threads: int = READER_CPU_COUNT,
        column_field_ids: Mapping[str, int] | None = None,
        *,
        io_retry_max_attempts: int | None = None,
        footer_answer_columns: frozenset[str] | None = None,
        top_n_column: str | None = None,
    ):
        from ray.data.context import (
            DEFAULT_IO_RETRY_MAX_ATTEMPTS,
            DEFAULT_RETRIED_IO_ERRORS,
        )

        self.retried_io_errors = (
            list(retried_io_errors)
            if retried_io_errors is not None
            else list(DEFAULT_RETRIED_IO_ERRORS)
        )
        if io_retry_max_attempts is None:
            io_retry_max_attempts = DEFAULT_IO_RETRY_MAX_ATTEMPTS
        self._io_retry_max_attempts = io_retry_max_attempts
        # Coalescing target: merge contiguous row groups into chunks of
        # ~coalesce_bytes of decoded size before returning them, so the driver packs
        # fewer items. 0 disables coalescing (one chunk per physical row group).
        self.coalesce_bytes = coalesce_bytes
        # Read unit ids a checkpoint already finished (``"<path>#rg<N>"`` for a
        # row group). Those row groups are left out of every ``ChunkedFile``.
        self.excluded_read_unit_ids: AbstractSet[str] = (
            excluded_read_unit_ids or frozenset()
        )
        self.filesystem = filesystem
        self.partitioning = (
            partition_pruner.partitioning
            if partition_pruner is not None
            else partitioning
        )
        self.logical_schema = (
            partition_pruner.schema if partition_pruner is not None else logical_schema
        )
        self._predicate = combine_predicates(
            filter_expr,
            partition_pruner.predicate if partition_pruner is not None else None,
        )
        # Set when the read needs only row counts and these folder columns; see
        # ``_answers_from_footer``.
        self._footer_answer_columns = footer_answer_columns
        # The sort column of a top-N above the read; each ``ChunkedFile`` then
        # carries its runs' bounds on it (``ChunkedFile.key_bounds``).
        self._top_n_column = top_n_column
        self._partition_value_parser = (
            _PartitionValueParser(self.partitioning)
            if self.partitioning is not None
            else None
        )
        filter_expr = self._predicate
        self.pool = ThreadPoolExecutor(max_workers=io_concurrency)
        # Match Arrow's process-wide pools to the actor's IO concurrency so
        # nested S3/footer work isn't bottlenecked on the default 8 threads.
        pa.set_io_thread_count(io_concurrency)
        # Lower the Ray Data predicate to a native PyArrow compute expression once
        # (per actor) so it can be pushed into split_by_row_group for row-group
        # pruning. ``None`` without a predicate, or when it has arithmetic,
        # which ``_filter_for_file`` types per file. The dataset schema gives a
        # date column compared with a midnight ``datetime`` a date literal,
        # which row-group statistics can prune by.
        self.filter: "pc.Expression" | None = (
            filter_expr.to_pyarrow(schema=read_schema)
            if filter_expr is not None and not has_arithmetic(expr=filter_expr)
            else None
        )
        # Top-level columns the predicate reads.
        self.filter_columns: list[str] = (
            list(dict.fromkeys(get_column_references(filter_expr)))
            if filter_expr is not None
            else []
        )
        # Top-level columns a read task decodes, in PyArrow's order: the
        # predicate's, decoded to filter even when projected out, then the
        # projection's. Sizing on the projection alone lets a large filter column
        # overfill read tasks. ``None`` means every column, the predicate's first.
        self.read_order: list[str] | None = (
            list(dict.fromkeys([*self.filter_columns, *projected_cols]))
            if projected_cols is not None
            else None
        )
        # Reused across files; make_fragment is what lets us apply
        # split_by_row_group.
        self.file_format = pds.ParquetFileFormat()
        # The read's ``ParquetFileFormat`` kwargs; the estimator doesn't model
        # some of their options.
        self.format_kwargs = dict(format_kwargs or {})
        # The dataset schema, and the names in it of the columns the read tasks
        # synthesize. They append its columns a file lacks.
        self.read_schema = read_schema
        self.synthesized_columns = frozenset(synthesized_columns)
        self.sizing_config = sizing_config or RowGroupSizingConfig()
        # The CPU threads a read task decodes on; 0 or less is a thread a column.
        self.decode_threads = decode_threads
        # The Parquet field id of each column read. When given, a file's columns
        # are matched to the read's by id, so a file written before a column was
        # renamed is still sized. The predicate's columns aren't matched this way.
        if column_field_ids is not None and self._predicate is not None:
            raise ValueError("column_field_ids can't be combined with a predicate")
        self.column_field_ids = column_field_ids
        # ``_pin`` by partition keys, which a hive layout names per path, and by
        # the read schema's names when ``column_field_ids`` renamed them for a file.
        self._pins: dict[
            tuple[frozenset[str], tuple[str, ...] | None],
            tuple[pa.Schema | None, dict],
        ] = {}
        # The last few ``_leaf_profiles``. The footer threads only ever swap in a
        # new list, so they need no lock.
        self._kept_profiles: list[_KeptProfiles] = []

    def _answers_from_footer(
        self, path: str, partition_values: Mapping[str, Any] | None
    ) -> bool:
        """Whether ``path``'s matched row groups are answered from the footer
        (``FileChunk.matched_rows``): its folders supply every projected column."""
        if self._footer_answer_columns is None:
            return False
        if partition_values is None:
            partition_values = self._partition_values(path)
        return self._footer_answer_columns <= partition_values.keys()

    def _partition_values(self, path: str) -> dict[str, Any]:
        """``path``'s partition values, as the read tasks parse them."""
        if self._partition_value_parser is None:
            return {}
        return self._partition_value_parser(path)

    def _pin(
        self, partition_values: Mapping[str, Any], read_schema: pa.Schema | None
    ) -> tuple[pa.Schema | None, dict]:
        """The schema a read task casts a file's batches to, ``None`` if to none, and
        the ``ParquetFileFormat`` kwargs it passes, for a file with these values."""
        # A layout that names no fields, or a listing that brought the values
        # itself, has the file's own keys.
        field_names = (
            None if self.partitioning is None else self.partitioning.field_names
        )
        partition_keys = frozenset(field_names or partition_values)
        key = (
            partition_keys,
            None
            if read_schema is None or read_schema is self.read_schema
            else tuple(read_schema.names),
        )
        pin = self._pins.get(key)
        if pin is None:
            schema = file_dataset_schema(
                schema=read_schema,
                partition_keys=partition_keys,
                synthesized_columns=self.synthesized_columns,
            )
            kwargs = read_format_kwargs(kwargs=self.format_kwargs, pinned_schema=schema)
            pin = self._pins[key] = schema, kwargs
        return pin

    def _leaf_profiles(
        self,
        metadata: FileMetaData,
        pinned_schema: pa.Schema | None,
        format_kwargs: dict,
    ) -> list[LeafProfile | None] | None:
        """``build_leaf_profiles`` for a file, kept for the files that share its
        schema and writer. ``pinned_schema`` and ``format_kwargs`` are ``_pin``'s
        own objects, so they compare by identity."""
        schema, created_by = metadata.schema, metadata.created_by or ""
        for kept in self._kept_profiles:
            if (
                kept.pinned_schema is pinned_schema
                and kept.format_kwargs is format_kwargs
                and kept.created_by == created_by
                and kept.parquet_schema.equals(schema)
            ):
                return kept.profiles
        profiles = build_leaf_profiles(
            parquet_schema=schema,
            pinned_schema=pinned_schema,
            format_kwargs=format_kwargs,
            file_metadata=metadata,
        )
        kept = _KeptProfiles(schema, created_by, pinned_schema, format_kwargs, profiles)
        self._kept_profiles = [*self._kept_profiles[1 - _MAX_KEPT_PROFILES :], kept]
        return profiles

    def _file_sizing(
        self,
        file: FileInfo,
        fragment: pds.ParquetFileFragment,
        metadata: FileMetaData,
        partition_values: Mapping[str, Any] | None = None,
    ) -> _FileSizing:
        """Resolve what sizing ``file``'s row groups needs, once per file.
        ``partition_values`` are the file's when the listing brought them; ``None``
        parses them from its path."""
        path = file.path
        file_size = file.size
        if file_size is None:
            # Ray's listing sizes every file; a row built without one looks it up.
            file_size = call_with_retry(
                lambda: self.filesystem.get_file_info(path).size,
                description=f"size {path}",
                match=self.retried_io_errors,
            )
        try:
            # Cached on the fragment by the footer read.
            file_schema: pa.Schema | None = fragment.physical_schema
        except pa.ArrowException as e:
            logger.debug(
                "Can't build the Arrow schema of %s, so its row groups are sized "
                "from their uncompressed bytes: %s",
                path,
                e,
            )
            file_schema = None
        schema = metadata.schema
        columns = [schema.column(j) for j in range(len(schema))]
        file_names = [] if file_schema is None else list(file_schema.names)
        read_order, read_schema = self.read_order, self.read_schema
        if self.column_field_ids is not None and file_schema is not None:
            # From here on the read's columns go by this file's names for them.
            in_file = _names_in_file(file_schema, self.column_field_ids)
            if in_file and read_order is not None:
                read_order = [in_file.get(name, name) for name in read_order]
            if in_file and read_schema is not None:
                read_schema = pa.schema(
                    [f.with_name(in_file.get(f.name, f.name)) for f in read_schema]
                )
        names: Iterable[str] | None = read_order
        if names is None:
            # Every column, the predicate's first. Without the file's schema, no
            # names: every leaf is sized below, not just the predicate's.
            names = (
                dict.fromkeys([*self.filter_columns, *file_names]) if file_names else []
            )
        if file_schema is not None:
            # Only the file's columns: a missing ``sepal`` would match the leaf of
            # a flat ``sepal.length`` too, and size it twice.
            present = set(file_names)
            names = [name for name in names if name in present]
        leaves = _column_leaves(columns=columns, names=names)
        if not leaves:
            # The file has none of the columns read: size it whole, the safe side.
            leaves = _column_leaves(columns=columns, names=file_names)
        column_leaves = list(leaves.values())
        leaf_indices = sorted(j for indices in column_leaves for j in indices)
        if not leaf_indices:
            leaf_indices = list(range(len(columns)))

        if partition_values is None:
            partition_values = self._partition_values(path)
        pinned, format_kwargs = self._pin(partition_values, read_schema)
        profiles = cast_profiles = None
        cast_leaves: dict[str, list[int]] = {}
        if file_schema is not None:
            # With a pin the reader drops ``format_kwargs``' type options, so
            # these are the file's own types, which the cast below retypes.
            profiles = self._leaf_profiles(
                metadata=metadata, pinned_schema=None, format_kwargs=format_kwargs
            )
        if profiles is not None and pinned is not None:
            assert file_schema is not None
            cast_leaves = {
                name: indices
                for name, indices in leaves.items()
                if file_schema.get_field_index(name) >= 0
                and pinned.get_field_index(name) >= 0
                and file_schema.field(name).type != pinned.field(name).type
            }
            if cast_leaves:
                cast_profiles = self._leaf_profiles(
                    metadata=metadata, pinned_schema=pinned, format_kwargs=format_kwargs
                )
                if cast_profiles is None:
                    # A cast the estimator doesn't model: charge every leaf as unestimated.
                    profiles = None
        return _FileSizing(
            file_size=file_size,
            columns=columns,
            leaf_indices=leaf_indices,
            column_leaves=column_leaves,
            profiles=profiles,
            pinned_schema=pinned,
            cast_leaves=cast_leaves,
            cast_profiles=cast_profiles,
            file_schema=file_schema,
            read=self._added_bytes(
                file_schema=file_schema,
                path=path,
                partition_values=partition_values,
                read_order=read_order,
                read_schema=read_schema,
            ),
        )

    def _row_group_sizes(
        self,
        row_group: RowGroupMetaData,
        sizing: _FileSizing,
        size_stats: list[LeafSizeStats | None] | None,
    ) -> _RowGroupSizes:
        """``row_group``'s sizes as a read task decodes it. They lean high: a read
        task over its estimate is what runs a node out of memory."""
        buffers = floor = 0
        # The columns Ray appends count for every file, estimated or not.
        decoded = estimate_added_columns(row_group=row_group, read=sizing.read)
        if sizing.profiles is None:
            unestimated = set(sizing.leaf_indices)
        else:
            leaves = leaf_chunks(
                row_group=row_group,
                leaf_profiles=sizing.profiles,
                leaf_indices=sizing.leaf_indices,
                size_stats=size_stats,
            )
            columns_decoded, buffers = estimate_row_group_work(
                row_group=row_group,
                columns=sizing.columns,
                column_leaves=sizing.column_leaves,
                leaves=leaves,
                decode_threads=self.decode_threads,
            )
            decoded += columns_decoded
            unestimated = {j for j in sizing.leaf_indices if j not in leaves}
            if sizing.cast_leaves:
                # ``_file_sizing`` resolved all three for the columns the pin retypes.
                assert (
                    sizing.cast_profiles is not None
                    and sizing.file_schema is not None
                    and sizing.pinned_schema is not None
                )
                cast_leaves = {}
                for name, indices in sizing.cast_leaves.items():
                    cast_leaves[name] = leaf_chunks(
                        row_group=row_group,
                        leaf_profiles=sizing.cast_profiles,
                        leaf_indices=indices,
                        size_stats=size_stats,
                    )
                    # A leaf unsized both as stored and as cast is charged once.
                    unestimated.update(j for j in indices if j not in cast_leaves[name])
                allocated, added = estimate_cast(
                    row_group=row_group,
                    cast_leaves=cast_leaves,
                    stored_leaves=leaves,
                    file_schema=sizing.file_schema,
                    pinned_schema=sizing.pinned_schema,
                )
                # The block holds each column once, as pinned; the peak holds it
                # as stored and as cast.
                decoded += added
                buffers += allocated - added
        if unestimated:
            # A leaf or cast the estimator doesn't model, such as a dictionary-encoded
            # string with neither SizeStatistics nor a min and max, a view or a struct
            # gaining a field.
            charge = math.ceil(
                self.sizing_config.unestimated_ratio
                * _row_group_uncompressed_size(
                    rg_meta=row_group, column_indices=unestimated
                )
            )
            floor = self.sizing_config.unestimated_min_bytes
            decoded += max(floor, charge)
        peak, fixed_peak = estimate_row_group_peak(
            row_group=row_group,
            leaf_indices=sizing.leaf_indices,
            row_group_work=decoded + buffers,
            fixed_work=floor,
            file_size=sizing.file_size,
        )
        return _RowGroupSizes(decoded, peak, floor, fixed_peak)

    def _locate_filter_columns(
        self, schema: ParquetSchema, columns: Iterable[str] | None = None
    ) -> _FilterLeaves:
        # Resolve the predicate's column names to Parquet leaf-column indices,
        # the same mapping ``_column_leaves`` does for the read columns.
        # Called once per file so the per-row-group null check below is an
        # index lookup instead of another scan over every leaf. Leaf order is
        # the schema's, so these index a row group's columns just as well.
        # Read off the schema rather than a row group because a leaf's logical
        # type lives there, whereas a row group only exposes it via statistics
        # -- which a file need not carry.
        columns = self.filter_columns if columns is None else columns
        if not columns:
            return _FilterLeaves([], True)
        wanted = set(columns)
        leaf_columns = [schema.column(j) for j in range(len(schema))]
        leaves = _column_leaves(columns=leaf_columns, names=wanted)
        indices = sorted(j for found in leaves.values() for j in found)
        has_float_leaf = any(_is_float_leaf(leaf_columns[j]) for j in indices)
        return _FilterLeaves(
            indices=indices,
            all_filter_columns_found=len(leaves) == len(wanted),
            has_float_leaf=has_float_leaf,
            by_name=leaves,
        )

    def _filter_for_file(
        self,
        path: str,
        physical_schema: pa.Schema,
        partition_values: Mapping[str, Any] | None = None,
    ) -> tuple[pc.Expression | None, Expr | None, bool]:
        """The conditions footer statistics can prune on, as a PyArrow and a Ray
        expression, and whether they cover the full filter.

        Conditions on a column the read's cast can change are left out (see
        ``_columns_changed_by_cast``). ``partition_values`` are the file's when the
        listing brought them; ``None`` parses them from ``path``.
        """
        if self._predicate is None or (
            self.partitioning is None
            and self.logical_schema is None
            and partition_values is None
            and self.filter is not None
            and not _columns_changed_by_cast(
                self.filter_columns, physical_schema, self.read_schema
            )
        ):
            return self.filter, self._predicate, True
        values = (
            self._partition_values(path)
            if partition_values is None
            else dict(partition_values)
        )
        split = _split_predicate_by_columns(self._predicate, set(values))
        complete = split.residual_predicate is None
        if split.partition_predicate is not None:
            # Without the logical schema, path types alone cannot prove the
            # reader's output values. Keep the groups but do not count them.
            complete = complete and self.logical_schema is not None
            if complete:
                complete = (
                    _evaluate_path_predicate(
                        split.partition_predicate,
                        values,
                        self.logical_schema,
                        path=path,
                    )
                    is True
                )
        logical_schema = self.logical_schema
        # The read types partition values and arithmetic with this schema.
        reader_schema = (
            logical_schema if logical_schema is not None else self.read_schema
        )
        physical = split.data_predicate
        if split.residual_predicate is not None:
            # Put in this file's partition values, so statistics prune by what
            # is left: ``(p == "a") | (x > 1)`` under ``p=b`` becomes ``x > 1``.
            physical = combine_predicates(
                physical,
                _bind_partition_values(split.residual_predicate, values, reader_schema),
            )
        if physical is not None and has_arithmetic(expr=physical):
            # Arithmetic prunes a file only when the file stores the columns at
            # the types the read computes with: a wider read changes the result.
            conjuncts = list(
                _flatten_and_split_predicate_chain(physical, Operation.AND)
            )
            typed = [
                conjunct
                for conjunct in conjuncts
                if not has_arithmetic(expr=conjunct)
                or (
                    _read_schema_matches_physical_schema(
                        expr=conjunct,
                        physical_schema=physical_schema,
                        read_schema=reader_schema,
                    )
                    and conjunct._is_pyarrow_convertible(schema=physical_schema)
                )
            ]
            complete = complete and len(typed) == len(conjuncts)
            physical = _combine_predicate_chain(typed, Operation.AND)
        if physical is not None:
            unsafe = _columns_changed_by_cast(
                get_column_references(physical), physical_schema, reader_schema
            )
            if unsafe:
                safe = _split_predicate_by_columns(physical, unsafe)
                physical = safe.data_predicate
                complete = False
        if physical is None:
            return None, None, complete
        expression = (
            self.filter
            if physical is self._predicate and self.filter is not None
            else physical.to_pyarrow(schema=physical_schema)
        )
        return expression, physical, complete

    def _rg_can_fully_match(
        self, row_group: RowGroupMetaData, filter_leaves: _FilterLeaves
    ) -> bool:
        """Whether this row group's ``num_rows`` can be an exact survivor count.

        Three conditions must all hold: every predicate column is present in
        the schema, no predicate column is floating point, and none of those
        columns has a null. A missing column is unverified, not null-free --
        treating it as null-free is what lets a partial survivor count as exact.

        Floats are excluded because Parquet min/max statistics skip NaN, so a
        NaN row is invisible to the bounds the negation test reasons over: a
        group of ``[35.0, 40.0, NaN]`` reports min 35 / max 40, which makes
        ``~(id >= 30)`` look impossible even though the NaN row does satisfy it
        and does not survive the filter. No footer field counts NaNs, so a float
        predicate column can never be cleared -- ``num_rows`` would over-count
        and limit push-down would stop early.
        """
        if not filter_leaves.all_filter_columns_found or filter_leaves.has_float_leaf:
            return False
        # A null satisfies neither the filter nor its negation, and min/max skip
        # nulls; a missing null count may hide one.
        return (
            _filter_null_state(row_group, filter_leaves.indices)
            == _FilterNullState.NULL_FREE
        )

    def _try_split_by_row_group(
        self, fragment, expr: "pc.Expression", path: str
    ) -> list[int] | None:
        """Row-group ids that statistics say may match ``expr``, or None on failure.

        ``None`` means pruning cannot be applied, so the caller must fail closed
        (keep every group / treat none as fully matched). Swallows the
        exception so one mismatched file cannot abort a ``read_footers`` batch.
        """
        try:
            return [sub.row_groups[0].id for sub in fragment.split_by_row_group(expr)]
        except Exception as e:
            logger.debug(
                "Error splitting by row group: %s for file %s",
                e,
                path,
                exc_info=True,
            )
            return None

    def _added_bytes(
        self,
        file_schema: pa.Schema | None,
        path: str,
        partition_values: Mapping[str, Any],
        read_order: list[str] | None,
        read_schema: pa.Schema | None,
    ) -> Read:
        """:func:`added_bytes` of the dataset schema's columns the file lacks or holds
        as nulls, less those the projection drops; it never drops the checkpoint ID."""
        if read_schema is None or file_schema is None:
            return Read()
        read_names = None if read_order is None else frozenset(read_order)
        added = []
        for field in read_schema:
            idx = file_schema.get_field_index(field.name)
            if pa.types.is_null(field.type) or (
                idx >= 0 and not pa.types.is_null(file_schema.field(idx).type)
            ):
                continue
            projected = read_names is None or field.name in read_names
            if projected or field.type == GENERATED_ID_COLUMN_TYPE:
                added.append(field)
        return added_bytes(added=added, path=path, partition_values=partition_values)

    def _read_and_chunk(
        self, file: FileInfo, partition_values: Mapping[str, Any] | None = None
    ) -> ChunkedFile:
        path = file.path
        # The listing's size spares the open a request for it (a HEAD on S3).
        fragment = self.file_format.make_fragment(
            path,
            filesystem=filesystem_for_sized_opens(self.filesystem),
            file_size=file.size,
        )
        # ``make_fragment`` is lazy, so this property is the footer read itself
        # (and caches it on the fragment). It raises on a truncated, non-Parquet,
        # or since-deleted file -- terminal conditions that must fail the read
        # rather than silently drop the file's rows, since the reader would fail
        # on the same file anyway.
        metadata = call_with_retry(
            lambda: fragment.metadata,
            description=f"read Parquet footer for {path}",
            match=self.retried_io_errors,
            max_attempts=self._io_retry_max_attempts,
        )
        # The predicate's leaves are schema-derived, and a Parquet file has a
        # single schema, so resolve them once rather than rescanning every leaf
        # for each group.
        file_filter, physical_filter, complete_filter = self._filter_for_file(
            path, fragment.physical_schema, partition_values
        )
        filter_leaves = self._locate_filter_columns(
            metadata.schema,
            get_column_references(physical_filter)
            if physical_filter is not None
            else [],
        )
        unprocessed_rg_ids = [
            i
            for i in range(metadata.num_row_groups)
            if _row_group_unit_id(path, i) not in self.excluded_read_unit_ids
        ]
        # Rows the predicate keeps in partly matched row groups the footer counted.
        # A read the footer can answer takes these from the footer too.
        partial_counts: dict[RowGroupId, RowCount] = {}
        if len(unprocessed_rg_ids) < metadata.num_row_groups:
            # Some row groups of this file are already checkpointed. Narrow the
            # fragment to the rest now, so that (1) the predicate split below
            # never emits a chunk for a finished row group, so the resumed job
            # does not read it again, and (2) the finished row groups' rows are
            # not summed toward a pushed-down limit, which would otherwise make
            # the listing stop early and the resumed job return too few rows.
            fragment = fragment.subset(row_group_ids=unprocessed_rg_ids)

        if file_filter is not None and filter_leaves.all_filter_columns_found:
            # Predicate pushdown: drop row groups whose Parquet statistics
            # contradict the filter, so we never emit chunks the reader would
            # skip anyway. Each returned fragment views a single surviving group.
            # Fail closed on any split error -- keep every group -- so a type
            # mismatch or similar cannot abort the rest of the read_footers batch.
            surviving: list[int] | None = self._try_split_by_row_group(
                fragment, file_filter, path
            )
            rg_indices: Iterable[int] = (
                unprocessed_rg_ids if surviving is None else surviving
            )
            # Classify surviving groups as fully- vs partially-matching via
            # predicate negation: a group is fully matched iff
            # ~filter cannot match any of its rows, i.e. the negation prunes it
            # out. For those, num_rows is an exact survivor count and can drive
            # the limit push-down. Any failure defaults to "not fully matched",
            # which is always safe (falls back to the post-filter stop). An
            # incomplete filter matches no group fully, so skip the split.
            not_fully_ids = (
                self._try_split_by_row_group(fragment, ~file_filter, path)
                if complete_filter
                else None
            )
            not_fully = set(rg_indices) if not_fully_ids is None else set(not_fully_ids)
            # The negation test alone is not sufficient: ``~filter`` can prune a
            # group that still holds a row the filter does not return, and then
            # ``num_rows`` over-counts and limit push-down stops early. Nulls do
            # this under three-valued logic and NaNs because min/max skip them,
            # so ``_rg_can_fully_match`` rules both out from the footer instead
            # -- which holds however clever the engine's statistics pruning gets.
            # PyArrow declines the null prune today but already makes the NaN one.
            fully_by_idx: dict[int, bool] = {
                i: complete_filter
                and i not in not_fully
                and self._rg_can_fully_match(metadata.row_group(i), filter_leaves)
                for i in rg_indices
            }
            # PyArrow keeps a row group with a null in a filter column unless
            # the column is all null or its min equals its max, so the footer
            # decides those.
            with_nulls = [
                i
                for i in rg_indices
                if _filter_null_state(
                    row_group=metadata.row_group(i), indices=filter_leaves.indices
                )
                == _FilterNullState.HAS_NULLS
            ]
            counts = (
                count_matching_rows(
                    predicate=physical_filter,
                    metadata=metadata,
                    physical_schema=fragment.physical_schema,
                    leaf_indices=filter_leaves.by_name,
                    row_group_ids=with_nulls,
                )
                if with_nulls and physical_filter is not None
                else {}
            )
            rg_indices = [i for i in rg_indices if counts.get(i) != 0]
            if complete_filter:
                for i, count in counts.items():
                    if count == metadata.row_group(i).num_rows:
                        fully_by_idx[i] = True
                    elif count:
                        partial_counts[i] = count
        elif file_filter is not None:
            # A predicate column is absent from this file's schema. PyArrow's
            # split_by_row_group raises ArrowInvalid ("No match for FieldRef.Name")
            # in that case, which would abort the whole read_footers batch.
            # Skip pruning: keep every row group and let the reader apply the
            # filter after null-fill. None can be an exact survivor.
            rg_indices = unprocessed_rg_ids
            fully_by_idx = dict.fromkeys(rg_indices, False)
        else:
            rg_indices = unprocessed_rg_ids
            # No physical predicate does not prove a missing path condition.
            fully_by_idx = dict.fromkeys(rg_indices, complete_filter)

        # A read of row counts and folder values answers fully matched and
        # footer-counted row groups from metadata (see ``FileChunk.matched_rows``),
        # so it sizes only the others.
        answered_ids = (
            {i for i in rg_indices if fully_by_idx.get(i, True) or i in partial_counts}
            if self._answers_from_footer(path=path, partition_values=partition_values)
            else set()
        )
        # A count's answered rows hold no values, so only folder values need a size.
        unsized_ids = set() if self._footer_answer_columns else answered_ids
        rg_ids = [i for i in rg_indices if i not in unsized_ids]
        rates = _SizedRates(self.sizing_config.scaled_size_factor)
        sizes: dict[int, tuple[int, int]] = {}
        sizing: _FileSizing | None = None
        if rg_ids:
            # One Thrift walk per file over the footer bytes ``metadata`` already
            # holds, reading only the row groups sized -- no extra IO, though
            # ``__reduce__`` re-serializes the footer, so skip it when no row
            # group needs a size.
            sized = _row_groups_to_size(
                rg_ids,
                num_leaves=metadata.num_columns,
                max_sized_column_chunks=self.sizing_config.max_sized_column_chunks,
            )
            scaled = len(sized) < len(rg_ids)
            size_stats = read_footer_stats(
                metadata,
                rg_ids_to_read=None if len(sized) == metadata.num_row_groups else sized,
            )
            sizing = self._file_sizing(
                file=file,
                fragment=fragment,
                metadata=metadata,
                partition_values=partition_values,
            )
            for rg_idx in sized:
                row_group = metadata.row_group(rg_idx)
                row_group_sizes = self._row_group_sizes(
                    row_group=row_group,
                    sizing=sizing,
                    size_stats=None if size_stats is None else size_stats[rg_idx],
                )
                sizes[rg_idx] = row_group_sizes.decoded, row_group_sizes.peak
                if scaled:
                    rates.add(
                        row_group=row_group,
                        uncompressed=_row_group_uncompressed_size(
                            row_group, sizing.leaf_indices
                        ),
                        sizes=row_group_sizes,
                    )
        per_rg: list[FileChunk] = []
        for rg_idx in rg_indices:
            row_group = metadata.row_group(rg_idx)
            answered = rg_idx in answered_ids
            decoded, peak = (
                (0, 0)
                if rg_idx in unsized_ids
                else (sizes.get(rg_idx) or rates.sizes(row_group))
            )
            uncompressed = (
                None
                if sizing is None or answered
                else _row_group_uncompressed_size(row_group, sizing.leaf_indices)
            )
            per_rg.append(
                FileChunk(
                    unit_ids=(rg_idx,),
                    num_rows=row_group.num_rows,
                    size_bytes=decoded,
                    peak_decoded_memory_bytes=peak,
                    fully_matched=fully_by_idx.get(rg_idx, True),
                    matched_rows=(
                        partial_counts.get(rg_idx, row_group.num_rows)
                        if answered
                        else None
                    ),
                    uncompressed_size_bytes=uncompressed,
                )
            )
        # Coalesce contiguous row groups into ~coalesce_bytes chunks (no-op when
        # coalesce_bytes == 0) so only a handful of descriptors per file reach the
        # driver's bin-packer instead of one per physical row group.
        row_groups = coalesce_row_groups(per_rg, self.coalesce_bytes)
        if self._top_n_column is None or self.read_schema is None:
            return ChunkedFile(file=file, row_groups=row_groups)
        return ChunkedFile(
            file=file,
            row_groups=row_groups,
            key_bounds=_key_bounds(
                column=self._top_n_column,
                read_schema=self.read_schema,
                runs=row_groups,
                metadata=metadata,
                physical_schema=fragment.physical_schema,
                counted={run.unit_ids[0] for run in per_rg if run.fully_matched},
            ),
        )

    @ray.method(num_returns="streaming")
    def read_footers(
        self,
        files: list[FileInfo],
        *,
        result_batch_size: int = 1,
        partition_values: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> Iterator[list[ChunkedFile]]:
        """Read the footers of ``files`` concurrently, yielding ``ChunkedFile``.

        ``partition_values`` holds, by path, the partition values of the files
        whose listing brought them, such as a Delta log's; the others' are parsed
        from their paths.

        Yields lists of ``ChunkedFile`` (not single results): each list the driver
        receives costs one object-store fetch, so batching cuts driver-side
        deserialization overhead ~``result_batch_size``-fold. At the default of
        ``1`` a directory of N files costs N fetches on the single listing task;
        callers set it via ``RAY_DATA_PARQUET_FOOTER_RESULT_BATCH_SIZE``.
        ``num_returns`` is fixed to ``"streaming"`` via ``@ray.method`` so
        results stream out as footers land.

        Results are always yielded in ``files`` order, never completion order.
        Ray Core retries this method when the actor dies (see
        :data:`FooterReaderActor`) and matches the retry's results to the first
        attempt's by position, so a run must yield the same file at each
        position. The reads are all submitted up front, so this delays only the
        yield of a footer that landed behind a slower one, never the read itself.
        """
        partition_values = partition_values or {}
        futures = [
            self.pool.submit(
                self._read_and_chunk, file, partition_values.get(file.path)
            )
            for file in files
        ]
        buffer: list[ChunkedFile] = []
        total_row_groups = 0
        for future in futures:
            chunk = future.result()
            if not chunk.row_groups:
                # Only occurs if the file is empty or all row groups are filtered out.
                continue
            total_row_groups += len(chunk.row_groups)
            buffer.append(chunk)
            if len(buffer) >= result_batch_size:
                yield buffer
                buffer = []
        if buffer:
            yield buffer
        logger.debug(
            "FooterReader batch: %d files, %d row groups",
            len(files),
            total_row_groups,
        )


def _key_bounds(
    column: str,
    read_schema: pa.Schema,
    runs: Tuple[FileChunk, ...],
    metadata: FileMetaData,
    physical_schema: pa.Schema,
    counted: AbstractSet[int],
) -> Tuple[KeyBounds | None, ...]:
    """Each run's bounds on the top-N sort column, from footer statistics.

    Args:
        column: The top-N sort column.
        read_schema: The dataset schema the read casts to.
        runs: The file's runs of row groups.
        metadata: The file's footer.
        physical_schema: The file's Arrow schema.
        counted: The row groups every row of which the read returns, so
            their non-null counts are counts of rows read.

    Returns:
        Per run, the bounds over its row groups, or ``None`` when the
        statistics of one of them can't give them.
    """
    unknown = (None,) * len(runs)
    # Bounds compare across files, so the file must store the column as the
    # type the read gives it, and as a flat column with ordered statistics.
    if (
        read_schema.get_field_index(column) == -1
        or physical_schema.get_field_index(column) == -1
        or physical_schema.field(column).type != read_schema.field(column).type
        or not _bounds_order_every_row(physical_schema.field(column).type)
    ):
        return unknown
    parquet_schema = metadata.schema
    leaves = _column_leaves(
        columns=[parquet_schema.column(i) for i in range(len(parquet_schema))],
        names=[column],
    )[column]
    if len(leaves) != 1:
        return unknown
    leaf = parquet_schema.column(leaves[0])
    if leaf.path != column or leaf.max_repetition_level > 0:
        return unknown

    def bounds(run: FileChunk) -> KeyBounds | None:
        lows, highs, num_rows = [], [], 0
        for rg_idx in run.unit_ids:
            row_group = metadata.row_group(rg_idx)
            stats = row_group.column(leaves[0]).statistics
            if stats is None or not stats.has_min_max or not stats.has_null_count:
                return None
            try:
                lows.append(stats.min)
                highs.append(stats.max)
            except (OverflowError, ValueError):
                # A date or timestamp outside Python's years 1 to 9999.
                return None
            if rg_idx in counted:
                num_rows += row_group.num_rows - stats.null_count
        return KeyBounds(min=min(lows), max=max(highs), num_rows=num_rows)

    return tuple(bounds(run) for run in runs)


# Restart a dead actor and retry its in-flight ``read_footers`` calls, so a
# footer-reader process or node death doesn't fail the listing task.
FooterReaderActor = ray.remote(max_restarts=-1, max_task_retries=-1)(FooterReader)
