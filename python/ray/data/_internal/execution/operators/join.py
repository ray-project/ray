import logging
import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, Set, Tuple, Type

from ray.data._internal.arrow_block import ArrowBlockAccessor
from ray.data._internal.execution.interfaces import PhysicalOperator
from ray.data._internal.execution.operators.hash_shuffle import (
    HashShufflingOperatorBase,
    ShuffleAggregation,
    _combine,
)
from ray.data._internal.execution.operators.shuffle_operators.shuffle_tasks import (
    ReduceFn,
)
from ray.data._internal.logical.operators import JoinType
from ray.data._internal.util import GiB, MiB
from ray.data._internal.utils.transform_pyarrow import (
    _create_empty_table,
    _is_pa_extension_type,
)
from ray.data.block import Block, Schema
from ray.data.context import DataContext

if TYPE_CHECKING:
    import pyarrow as pa


@dataclass(frozen=True)
class _DatasetPreprocessingResult:
    """Result of join preprocessing containing split tables.

    Separates tables into supported (directly joinable) and unsupported
    (requires indexing) column projections.
    """

    supported_projection: "pa.Table"
    unsupported_projection: "pa.Table"


# Polars has no right-semi / right-anti; those are rewritten to left-semi /
# left-anti after swapping the inputs. See ``_join_tables_iter``.
_JOIN_TYPE_TO_POLARS_JOIN_TYPE_MAP = {
    JoinType.INNER: "inner",
    JoinType.LEFT_OUTER: "left",
    JoinType.RIGHT_OUTER: "right",
    JoinType.FULL_OUTER: "full",
    JoinType.LEFT_SEMI: "semi",
    JoinType.LEFT_ANTI: "anti",
}


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _JoinInputSchema:
    """Columns a join input declares, resolved once at planning time."""

    # Columns that can be restored when a partition lacks them.
    restorable: "pa.Schema"
    # Every declared column in order, including those that can't be restored.
    column_names: Tuple[str, ...]
    # Whether the types account for every block. A pandas schema comes from the
    # first block only, where an all-NaN column of any type can look like float64.
    is_unified: bool


def _resolve_join_input_schema(
    schema: Optional[Schema], key_columns: Tuple[str, ...]
) -> Optional[_JoinInputSchema]:
    """Resolve a join input's schema without reading data.

    Skips pandas payload columns whose Arrow type isn't known or isn't a scalar
    that Polars handles directly. Returns ``None`` if the schema has no columns
    or a key column can't be resolved: V2 takes an empty side's key types from the
    other side only when this side has no schema at all.
    """
    import pandas as pd
    import pyarrow as pa

    from ray.data._internal.pandas_block import PandasBlockSchema

    if isinstance(schema, pa.Schema):
        if len(schema) == 0:
            return None
        return _JoinInputSchema(schema, tuple(schema.names), is_unified=True)
    if not isinstance(schema, PandasBlockSchema):
        return None

    fields = []
    for name, dtype in zip(schema.names, schema.types):
        try:
            arrow_type = pa.array(pd.array([], dtype=dtype)).type
        except Exception:
            # Extension dtypes can raise anything here.
            logger.debug(f"Can't convert dtype {dtype} of column {name!r} to Arrow.")
            continue
        # An object column converts to null, because its type depends on its values.
        if _is_pa_extension_type(arrow_type) or JoinOperator._is_pa_join_not_supported(
            arrow_type
        ):
            continue
        fields.append(pa.field(name, arrow_type))

    if not set(key_columns).issubset(field.name for field in fields):
        return None
    return _JoinInputSchema(pa.schema(fields), tuple(schema.names), is_unified=False)


def _conform_join_input(
    table: "pa.Table",
    schema: Optional[_JoinInputSchema],
    key_columns: Tuple[str, ...],
) -> "pa.Table":
    """Restore declared columns absent from an empty or sparse partition.

    Put declared columns in schema order, followed by extra columns in their
    original order. Preserve existing types, except that null-typed columns take
    their declared type: always for keys, which can't be joined on otherwise, and
    for payload only if the declared types account for every block. Only empty
    partitions can recover missing keys from the declared schema.
    """
    import pyarrow as pa

    if schema is None or table.schema.equals(schema.restorable):
        return table
    if table.num_rows == 0 and table.num_columns == 0:
        return _create_empty_table(schema.restorable)
    actual_names = set(table.column_names)
    missing = [field for field in schema.restorable if field.name not in actual_names]
    if table.num_rows and any(field.name in key_columns for field in missing):
        missing_keys = [field.name for field in missing if field.name in key_columns]
        raise ValueError(f"Join input is missing key columns: {missing_keys}")
    for field in missing:
        if table.num_rows:
            field = field.with_nullable(True)
        table = table.append_column(field, pa.nulls(table.num_rows, type=field.type))
    for field in schema.restorable:
        if field.name not in key_columns and not schema.is_unified:
            continue
        index = table.schema.get_field_index(field.name)
        if (
            index < 0
            or not pa.types.is_null(table.schema.field(index).type)
            or pa.types.is_null(field.type)
        ):
            continue
        if table.num_rows:
            field = field.with_nullable(True)
        table = table.set_column(
            index, field, pa.nulls(table.num_rows, type=field.type)
        )
    available_names = set(table.column_names)
    names = [name for name in schema.column_names if name in available_names]
    declared_names = set(names)
    names.extend(name for name in table.column_names if name not in declared_names)
    return table.select(names)


class JoiningAggregation(ShuffleAggregation):
    """Stateless aggregation for distributed joining of 2 sequences.

    This implementation performs hash-based distributed joining by:
        - Accumulating identical keys from both sequences into the same partition
        - Performing join on individual partitions independently

    For the in-partition join, Polars streaming join is used.
    """

    def __init__(
        self,
        *,
        join_type: JoinType,
        left_key_col_names: Tuple[str, ...],
        right_key_col_names: Tuple[str, ...],
        left_columns_suffix: Optional[str] = None,
        right_columns_suffix: Optional[str] = None,
        left_condition_key_col_names: Tuple[str, ...] = (),
        right_condition_key_col_names: Tuple[str, ...] = (),
        left_schema: Optional[_JoinInputSchema] = None,
        right_schema: Optional[_JoinInputSchema] = None,
        data_context: DataContext,
    ):
        assert (
            len(left_key_col_names) > 0
        ), "At least 1 column to join on has to be provided"
        assert len(right_key_col_names) == len(
            left_key_col_names
        ), "Number of columns for both left and right join operands has to match"

        assert isinstance(join_type, JoinType), (
            f"Join type is not currently supported (got: {join_type}; "  # noqa: C416
            f"supported: {[jt for jt in JoinType]})"  # noqa: C416
        )

        self._left_key_col_names: Tuple[str, ...] = left_key_col_names
        self._right_key_col_names: Tuple[str, ...] = right_key_col_names
        self._join_type: JoinType = join_type

        self._left_columns_suffix: Optional[str] = left_columns_suffix
        self._right_columns_suffix: Optional[str] = right_columns_suffix
        self._left_condition_key_col_names = left_condition_key_col_names
        self._right_condition_key_col_names = right_condition_key_col_names
        self._left_schema = left_schema
        self._right_schema = right_schema

    def finalize(self, partition_shards_map: Dict[int, List[Block]]) -> Iterator[Block]:
        """Performs join on blocks from left (seq 0) and right (seq 1) sequences."""

        assert (
            len(partition_shards_map) == 2
        ), f"Two input-sequences are expected (got {len(partition_shards_map)})"

        left_partition_shards = partition_shards_map[0]
        right_partition_shards = partition_shards_map[1]

        left_table = _conform_join_input(
            _combine(left_partition_shards),
            self._left_schema,
            self._left_key_col_names + self._left_condition_key_col_names,
        )
        right_table = _conform_join_input(
            _combine(right_partition_shards),
            self._right_schema,
            self._right_key_col_names + self._right_condition_key_col_names,
        )

        yield from _join_tables_iter(
            left_table,
            right_table,
            join_type=self._join_type,
            left_key_col_names=self._left_key_col_names,
            right_key_col_names=self._right_key_col_names,
            left_columns_suffix=self._left_columns_suffix,
            right_columns_suffix=self._right_columns_suffix,
            left_condition_key_col_names=self._left_condition_key_col_names,
            right_condition_key_col_names=self._right_condition_key_col_names,
        )


def _make_join_reduce_fn(
    *,
    join_type: JoinType,
    left_key_col_names: Tuple[str, ...],
    right_key_col_names: Tuple[str, ...],
    left_columns_suffix: Optional[str] = None,
    right_columns_suffix: Optional[str] = None,
    left_condition_key_col_names: Tuple[str, ...] = (),
    right_condition_key_col_names: Tuple[str, ...] = (),
    left_schema: Optional[_JoinInputSchema] = None,
    right_schema: Optional[_JoinInputSchema] = None,
) -> ReduceFn:
    """Build a V2-shuffle reduce fn that joins two co-partitioned inputs."""
    left_match_col_names = left_key_col_names + left_condition_key_col_names
    right_match_col_names = right_key_col_names + right_condition_key_col_names

    def _side_table(
        tables: List[Block],
        schema: Optional[_JoinInputSchema],
        keys: Tuple[str, ...],
    ) -> Optional["pa.Table"]:
        if tables:
            table = _combine(tables)
            if table.num_columns or table.num_rows:
                # An unknown empty peer may need this side's restored keys.
                return _conform_join_input(table, schema, keys)
        if schema is not None:
            return _create_empty_table(schema.restorable)
        return None

    def _empty_table_with_key_schema(
        table: "pa.Table",
        source_key_col_names: Tuple[str, ...],
        target_key_col_names: Tuple[str, ...],
    ) -> "pa.Table":
        return _create_empty_table(
            table.select(list(source_key_col_names)).schema
        ).rename_columns(list(target_key_col_names))

    def _reduce(
        partition_id: int, tables_by_input: List[List[Block]]
    ) -> Iterator[Block]:
        assert (
            len(tables_by_input) == 2
        ), f"Join reduce expects two inputs (got {len(tables_by_input)})"
        left_table = _side_table(tables_by_input[0], left_schema, left_match_col_names)
        right_table = _side_table(
            tables_by_input[1], right_schema, right_match_col_names
        )

        if left_table is None and right_table is None:
            return

        # Synthesize an unknown empty side's join-key schema from the known side.
        if left_table is None:
            left_table = _empty_table_with_key_schema(
                right_table,
                right_match_col_names,
                left_match_col_names,
            )
        elif right_table is None:
            right_table = _empty_table_with_key_schema(
                left_table,
                left_match_col_names,
                right_match_col_names,
            )
        yield from _join_tables_iter(
            left_table,
            right_table,
            join_type=join_type,
            left_key_col_names=left_key_col_names,
            right_key_col_names=right_key_col_names,
            left_columns_suffix=left_columns_suffix,
            right_columns_suffix=right_columns_suffix,
            left_condition_key_col_names=left_condition_key_col_names,
            right_condition_key_col_names=right_condition_key_col_names,
        )

    return _reduce


def join_tables(
    left_table: "pa.Table",
    right_table: "pa.Table",
    *,
    join_type: JoinType,
    left_key_col_names: Tuple[str, ...],
    right_key_col_names: Tuple[str, ...],
    left_columns_suffix: Optional[str] = None,
    right_columns_suffix: Optional[str] = None,
    left_condition_key_col_names: Tuple[str, ...] = (),
    right_condition_key_col_names: Tuple[str, ...] = (),
) -> "pa.Table":
    """Join two tables and return a single Arrow table.

    Shared with plan-time schema inference (``Join.infer_schema``), which
    calls this with empty tables built from the input schemas. Plan-time and
    runtime schemas therefore agree by construction. The physical executor
    uses ``_join_tables_iter`` so Polars can stream output batches.
    """
    import pyarrow as pa

    blocks = list(
        _join_tables_iter(
            left_table,
            right_table,
            join_type=join_type,
            left_key_col_names=left_key_col_names,
            right_key_col_names=right_key_col_names,
            left_columns_suffix=left_columns_suffix,
            right_columns_suffix=right_columns_suffix,
            left_condition_key_col_names=left_condition_key_col_names,
            right_condition_key_col_names=right_condition_key_col_names,
        )
    )
    if len(blocks) == 1:
        return blocks[0]
    return pa.concat_tables(blocks)


_TEMPORAL_UNIT_RANK = {"s": 0, "ms": 1, "us": 2, "ns": 3}


def _common_temporal_type(
    left_type: "pa.DataType", right_type: "pa.DataType"
) -> Optional["pa.DataType"]:
    """Return the finer type two timestamp or duration join keys can share.

    ``None`` is returned for other type pairs and for timestamps whose
    timezones differ: those are not a unit mismatch and keep their existing
    behavior (Polars rejects the join).
    """
    import pyarrow as pa

    if pa.types.is_timestamp(left_type) and pa.types.is_timestamp(right_type):
        if left_type.tz != right_type.tz:
            return None
        unit = max(
            (left_type.unit, right_type.unit), key=_TEMPORAL_UNIT_RANK.__getitem__
        )
        return pa.timestamp(unit, tz=left_type.tz)
    if pa.types.is_duration(left_type) and pa.types.is_duration(right_type):
        unit = max(
            (left_type.unit, right_type.unit), key=_TEMPORAL_UNIT_RANK.__getitem__
        )
        return pa.duration(unit)
    return None


def _unify_join_key_types(
    left_table: "pa.Table",
    right_table: "pa.Table",
    left_key_names: Tuple[str, ...],
    right_key_names: Tuple[str, ...],
) -> Tuple["pa.Table", "pa.Table"]:
    """Cast paired timestamp/duration join keys to their finer common unit.

    Hash partitioning now hashes timestamp and duration keys in microseconds,
    so shards whose key units differ can reach the same reducer. Polars still
    rejects keys whose dtypes differ (e.g. ``timestamp[s]`` vs ``timestamp[us]``).
    Cast each paired key to the finer unit before the join; that is the type
    permissive concatenation would have chosen, without losing sub-unit
    precision from the finer key.

    A column paired more than once (for example also used by a condition key)
    takes the finest unit among its pairs. Only the key columns are cast.
    """
    targets = {
        ("left", name): left_table.schema.field(name).type for name in left_key_names
    }
    targets.update(
        {
            ("right", name): right_table.schema.field(name).type
            for name in right_key_names
        }
    )
    pairs = [
        (("left", left_name), ("right", right_name))
        for left_name, right_name in zip(left_key_names, right_key_names)
    ]

    # A column used by several key pairs has to satisfy all of them. Iterate
    # until no pair asks for a finer unit than either side currently has.
    changed = True
    while changed:
        changed = False
        for left_key, right_key in pairs:
            common = _common_temporal_type(targets[left_key], targets[right_key])
            if common is None:
                continue
            for key in (left_key, right_key):
                if targets[key] != common:
                    targets[key] = common
                    changed = True

    def _cast(table: "pa.Table", side: str) -> "pa.Table":
        for i, field in enumerate(table.schema):
            target = targets.get((side, field.name))
            if target is not None and field.type != target:
                table = table.set_column(
                    i, field.with_type(target), table.column(i).cast(target)
                )
        return table

    return _cast(left_table, "left"), _cast(right_table, "right")


def _join_tables_iter(
    left_table: "pa.Table",
    right_table: "pa.Table",
    *,
    join_type: JoinType,
    left_key_col_names: Tuple[str, ...],
    right_key_col_names: Tuple[str, ...],
    left_columns_suffix: Optional[str] = None,
    right_columns_suffix: Optional[str] = None,
    left_condition_key_col_names: Tuple[str, ...] = (),
    right_condition_key_col_names: Tuple[str, ...] = (),
) -> Iterator[Block]:
    """Preprocess -> Polars streaming join -> postprocess, yielding Arrow batches.

    ``left_key_col_names`` / ``right_key_col_names`` are matched and coalesced
    into one output column per pair. The condition key pairs are only matched:
    both columns stay in the output with their own values, as with a SQL
    ``ON left.a = right.b``.
    """
    pl = _require_polars()

    left_table, right_table = _unify_join_key_types(
        left_table,
        right_table,
        tuple(left_key_col_names) + tuple(left_condition_key_col_names),
        tuple(right_key_col_names) + tuple(right_condition_key_col_names),
    )

    left_on = list(left_key_col_names)
    right_on = list(right_key_col_names)
    is_semi_or_anti = join_type in (
        JoinType.LEFT_SEMI,
        JoinType.LEFT_ANTI,
        JoinType.RIGHT_SEMI,
        JoinType.RIGHT_ANTI,
    )

    # Eagerly validate suffix conflicts so callers get a clear error instead
    # of an opaque schema-merge failure. Skip for semi/anti joins: only one
    # side's columns appear in the result, so overlapping non-key names
    # between left and right are harmless.
    if not is_semi_or_anti:
        left_cols = set(left_table.schema.names)
        # Right key columns are coalesced into the left keys, so only right
        # non-key columns can collide with left columns. Subtracting only
        # right_on (not left_on) correctly handles asymmetric key names.
        right_output_cols = set(right_table.schema.names) - set(right_on)
        collisions = left_cols & right_output_cols
        if left_columns_suffix is None and right_columns_suffix is None and collisions:
            raise ValueError(
                "Left and right columns suffixes cannot be both None "
                f"(overlapping columns: {sorted(collisions)})"
            )

        # Apply explicit suffixes to the whole input, including payload that
        # will be set aside during preprocessing. Ordinary join keys keep
        # their names; condition keys are payload as well as match inputs.
        left_table, left_condition_key_col_names = _suffix_join_columns(
            "left",
            left_table,
            left_columns_suffix,
            collisions - set(left_on),
            left_condition_key_col_names,
        )
        right_table, right_condition_key_col_names = _suffix_join_columns(
            "right",
            right_table,
            right_columns_suffix,
            collisions,
            right_condition_key_col_names,
        )

    preprocess_result_l, preprocess_result_r = _preprocess(
        left_table,
        right_table,
        left_on + list(left_condition_key_col_names),
        right_on + list(right_condition_key_col_names),
        join_type,
    )

    left_df = pl.from_arrow(
        preprocess_result_l.supported_projection, rechunk=False
    ).lazy()
    right_df = pl.from_arrow(
        preprocess_result_r.supported_projection, rechunk=False
    ).lazy()

    right_suffix = right_columns_suffix or "_right"
    condition_match_cols = []
    if left_condition_key_col_names:
        # A temporary key must be free both before the join and after Polars
        # applies its suffix to any remaining overlap.
        left_names = set(left_table.column_names)
        right_names = set(right_table.column_names)
        occupied = (
            left_names
            | right_names
            | {name + right_suffix for name in left_names & right_names}
        )
        for i in range(len(left_condition_key_col_names)):
            name = f"__ray_join_condition_key_{i}__"
            while name in occupied:
                name += "_"
            condition_match_cols.append(name)

        left_df = left_df.with_columns(
            [
                pl.col(key).alias(match_col)
                for key, match_col in zip(
                    left_condition_key_col_names, condition_match_cols
                )
            ]
        )
        right_df = right_df.with_columns(
            [
                pl.col(key).alias(match_col)
                for key, match_col in zip(
                    right_condition_key_col_names, condition_match_cols
                )
            ]
        )
        left_on = left_on + condition_match_cols
        right_on = right_on + condition_match_cols

    target_join_type = join_type
    # Polars has no right-semi / right-anti; swap sides and run the left form.
    if target_join_type in (JoinType.RIGHT_SEMI, JoinType.RIGHT_ANTI):
        left_df, right_df = right_df, left_df
        left_on, right_on = right_on, left_on
        right_suffix = left_columns_suffix or "_right"
        target_join_type = (
            JoinType.LEFT_SEMI
            if target_join_type is JoinType.RIGHT_SEMI
            else JoinType.LEFT_ANTI
        )

    # Names present on either input before the join. Used so we do not
    # drop a user payload column that happens to be named like a suffixed
    # right key (e.g. ``id_right`` on an ``id`` join).
    preexisting_cols = set(left_df.collect_schema().names()) | set(
        right_df.collect_schema().names()
    )
    joined = left_df.join(
        right_df,
        how=_JOIN_TYPE_TO_POLARS_JOIN_TYPE_MAP[target_join_type],
        left_on=left_on,
        right_on=right_on,
        suffix=right_suffix,
        coalesce=True,
    )

    if join_type not in (JoinType.FULL_OUTER, JoinType.RIGHT_OUTER):
        # Inner/left: drop coalesced-away right keys if Polars still emits
        # them as suffixed duplicates. Skip right_outer: it coalesces into
        # the right keys, so ``{right_key}{suffix}`` is the coalesced key
        # itself whenever the left already has that name.
        # Skip names that already existed on an input — those are payload
        # columns, not duplicate keys. Polars' suffix defaults to
        # ``_right`` even when the caller passed none.
        joined_cols = joined.collect_schema().names()
        duplicate_columns = [
            col
            for col in (f"{right_key}{right_suffix}" for right_key in right_on)
            if col in joined_cols and col not in preexisting_cols
        ]
        if duplicate_columns:
            joined = joined.drop(duplicate_columns)

    if condition_match_cols:
        joined = joined.drop(condition_match_cols)

    deferred_l = preprocess_result_l.unsupported_projection
    deferred_r = preprocess_result_r.unsupported_projection
    if not is_semi_or_anti and (deferred_l.num_columns or deferred_r.num_columns):
        # Polars suffixes remaining collisions on the right. Account for
        # fields it couldn't see, including the retained key of a right join.
        left_output = set(left_table.column_names)
        right_output = set(right_table.column_names)
        if join_type is JoinType.RIGHT_OUTER:
            left_output.difference_update(left_on)
        else:
            right_output.difference_update(right_on)
        polars_renames, arrow_renames = _resolve_deferred_column_collisions(
            left_output,
            right_output,
            set(deferred_l.column_names),
            set(deferred_r.column_names),
            right_suffix,
        )
        if polars_renames:
            joined = joined.rename(polars_renames)
        if arrow_renames:
            deferred_r = deferred_r.rename_columns(arrow_renames)

    has_output = False
    for batch in joined.collect_batches(engine="streaming"):
        has_output = True
        yield _postprocess(batch.to_arrow(), deferred_l, deferred_r)

    # Streaming collect can return no batches for a 0-row join. Yield a
    # schema-carrying empty table so downstream joins don't see a 0-column
    # sentinel.
    if not has_output:
        empty = pl.DataFrame(schema=joined.collect_schema()).to_arrow()
        yield _postprocess(empty, deferred_l, deferred_r)


def _resolve_deferred_column_collisions(
    left_output: Set[str],
    right_output: Set[str],
    deferred_left: Set[str],
    deferred_right: Set[str],
    right_suffix: str,
) -> Tuple[Dict[str, str], Dict[str, str]]:
    """Resolve output overlaps hidden from Polars by deferred payload columns.

    Args:
        left_output: Left output names after suffixing and key coalescing.
        right_output: Right output names after suffixing and key coalescing.
        deferred_left: Left names set aside during preprocessing.
        deferred_right: Right names set aside during preprocessing.
        right_suffix: Suffix Polars applies to remaining right-side overlaps.

    Returns:
        Rename mappings for the Polars output and deferred right Arrow table,
        respectively. Deferred left columns retain their names.
    """
    collisions = left_output & right_output
    occupied = left_output | (right_output - collisions)
    polars_renames = {}
    arrow_renames = {}
    for name in sorted(collisions):
        target = name + right_suffix
        if target in occupied:
            pl = _require_polars()
            raise pl.exceptions.DuplicateError(
                f"duplicate join output column: {target}"
            )
        if name in deferred_right:
            arrow_renames[name] = target
        elif name in deferred_left:
            polars_renames[name] = target
    return polars_renames, arrow_renames


def _suffix_join_columns(
    side: str,
    table: "pa.Table",
    suffix: Optional[str],
    renamed_col_names: Set[str],
    condition_keys: Tuple[str, ...],
) -> Tuple["pa.Table", Tuple[str, ...]]:
    """Rename payload fields and keep condition-key references bound to them."""
    if not suffix or not renamed_col_names:
        return table, condition_keys

    # A chained rename (v -> v_l, v_l -> v_l_l) vacates its targets.
    # Only an unrenamed column can already occupy a destination.
    renames = {c: f"{c}{suffix}" for c in renamed_col_names}
    unmoved_col_names = set(table.column_names) - renamed_col_names
    conflicting = sorted(unmoved_col_names.intersection(renames.values()))
    if conflicting:
        raise ValueError(
            f"{side.capitalize()} columns suffix {suffix!r} collides with existing "
            f"{side} columns: {conflicting}"
        )
    return table.rename_columns(renames), tuple(
        renames.get(c, c) for c in condition_keys
    )


def _require_polars():
    try:
        import polars as pl
    except ImportError as e:
        raise ImportError(
            "Dataset.join depends on 'polars', but Ray Data couldn't import it. "
            "Install it by running `pip install polars`."
        ) from e
    return pl


def _preprocess(
    left_table: "pa.Table",
    right_table: "pa.Table",
    left_on: List[str],
    right_on: List[str],
    join_type: JoinType,
) -> Tuple[_DatasetPreprocessingResult, _DatasetPreprocessingResult]:
    """Split inputs into supported/unsupported columns and add indices."""
    supported_l, unsupported_l = _split_unsupported_columns(left_table)
    supported_r, unsupported_r = _split_unsupported_columns(right_table)

    # Handle joins on unsupported columns
    conflicting_columns: Set[str] = set(unsupported_l.column_names) & set(left_on)
    if conflicting_columns:
        raise ValueError(
            f"Cannot join on columns with unjoinable types. "
            f"Left join key columns {conflicting_columns} have unjoinable types "
            f"(map, union, list, struct, etc.) which cannot be used for join operations."
        )

    conflicting_columns: Set[str] = set(unsupported_r.column_names) & set(right_on)
    if conflicting_columns:
        raise ValueError(
            f"Cannot join on columns with unjoinable types. "
            f"Right join key columns {conflicting_columns} have unjoinable types "
            f"(map, union, list, struct, etc.) which cannot be used for join operations."
        )

    # Index if we have unsupported columns
    should_index_l = _should_index_side("left", supported_l, unsupported_l, join_type)
    should_index_r = _should_index_side("right", supported_r, unsupported_r, join_type)

    # Add index columns for back-referencing if we have unsupported columns
    if should_index_l:
        supported_l = _append_index_column(
            table=supported_l, col_name=_index_name("left")
        )
    if should_index_r:
        supported_r = _append_index_column(
            table=supported_r, col_name=_index_name("right")
        )

    left = _DatasetPreprocessingResult(
        supported_projection=supported_l,
        unsupported_projection=unsupported_l,
    )
    right = _DatasetPreprocessingResult(
        supported_projection=supported_r,
        unsupported_projection=unsupported_r,
    )
    return left, right


def _postprocess(
    supported: "pa.Table",
    unsupported_l: "pa.Table",
    unsupported_r: "pa.Table",
) -> "pa.Table":
    """Re-attach unsupported columns to the joined table via the index column."""
    should_index_l = _index_name("left") in supported.schema.names
    should_index_r = _index_name("right") in supported.schema.names

    # Add back unsupported columns (join type logic is in should_index_* variables)
    if should_index_l:
        supported = _add_back_unsupported_columns(
            joined_table=supported,
            unsupported_table=unsupported_l,
            index_col_name=_index_name("left"),
        )

    if should_index_r:
        supported = _add_back_unsupported_columns(
            joined_table=supported,
            unsupported_table=unsupported_r,
            index_col_name=_index_name("right"),
        )

    return supported


def _index_name(suffix: str) -> str:
    return f"__rd_index_level_{suffix}__"


def _should_index_side(
    side: str,
    supported_table: "pa.Table",
    unsupported_table: "pa.Table",
    join_type: JoinType,
) -> bool:
    """Determine whether to create an index column for a given side of the join.

    A column is "supported" if it is "joinable", and "unsupported" otherwise.
    A supported_table is a table with only "supported" columns. Index columns are
    needed when we have both supported and unsupported columns in a table, and
    that table's columns will appear in the final result.

    Args:
        side: "left" or "right" to indicate which side of the join
        supported_table: Table containing ONLY joinable columns
        unsupported_table: Table containing ONLY unjoinable columns
        join_type: The join type, used to decide whether this side appears in
            the result (semi/anti joins drop one side).

    Returns:
        True if an index column should be created for this side
    """
    # Must have both supported and unsupported columns to need indexing.
    # We cannot rely on row_count because it can return a non-zero row count
    # for an empty-schema.
    if len(supported_table.schema) == 0 or len(unsupported_table.schema) == 0:
        return False

    # For semi/anti joins, only index the side that appears in the result
    if side == "left":
        # Left side appears in result for all joins except right_semi/right_anti
        return join_type not in [JoinType.RIGHT_SEMI, JoinType.RIGHT_ANTI]
    else:  # side == "right"
        # Right side appears in result for all joins except left_semi/left_anti
        return join_type not in [JoinType.LEFT_SEMI, JoinType.LEFT_ANTI]


def _split_unsupported_columns(
    table: "pa.Table",
) -> Tuple["pa.Table", "pa.Table"]:
    """Split a PyArrow table into two tables based on column joinability.

    Separates columns into supported types and unsupported types that cannot be
    directly joined on but should be preserved in results.

    Args:
        table: Input PyArrow table to split

    Returns:
        Tuple of (supported_table, unsupported_table) where:
        - supported_table contains columns with primitive/joinable types
        - unsupported_table contains columns with complex/unjoinable types
    """
    supported, unsupported = [], []
    for idx in range(len(table.columns)):
        col: "pa.ChunkedArray" = table.column(idx)
        col_type: "pa.DataType" = col.type

        if _is_pa_extension_type(col_type) or JoinOperator._is_pa_join_not_supported(
            col_type
        ):
            unsupported.append(idx)
        else:
            supported.append(idx)

    return table.select(supported), table.select(unsupported)


def _add_back_unsupported_columns(
    joined_table: "pa.Table",
    unsupported_table: "pa.Table",
    index_col_name: str,
) -> "pa.Table":
    # Extract the index column array and drop the column from the joined table
    i = joined_table.schema.get_field_index(index_col_name)
    indices = joined_table.column(i)
    joined_table = joined_table.remove_column(i)

    # Project the unsupported columns using the indices and combine with joined table
    projected = ArrowBlockAccessor(unsupported_table).take(indices)
    return ArrowBlockAccessor(joined_table).hstack(projected)


def _append_index_column(table: "pa.Table", col_name: str) -> "pa.Table":
    import numpy as np
    import pyarrow as pa

    index_col = pa.array(np.arange(table.num_rows))
    return table.append_column(col_name, index_col)


# TODO(youcheng): remove with ShuffleStrategy.HASH_SHUFFLE in Ray 2.64.
class JoinOperator(HashShufflingOperatorBase):
    def __init__(
        self,
        data_context: DataContext,
        left_input_op: PhysicalOperator,
        right_input_op: PhysicalOperator,
        left_key_columns: Tuple[str],
        right_key_columns: Tuple[str],
        join_type: JoinType,
        *,
        num_partitions: Optional[int] = None,
        left_columns_suffix: Optional[str] = None,
        right_columns_suffix: Optional[str] = None,
        partition_size_hint: Optional[int] = None,
        aggregator_ray_remote_args_override: Optional[Dict[str, Any]] = None,
        shuffle_aggregation_type: Optional[Type[ShuffleAggregation]] = None,
        left_condition_key_columns: Tuple[str, ...] = (),
        right_condition_key_columns: Tuple[str, ...] = (),
        left_schema: Optional[_JoinInputSchema] = None,
        right_schema: Optional[_JoinInputSchema] = None,
    ):
        # Use new stateless JoiningAggregation factory
        def _create_joining_aggregation() -> JoiningAggregation:
            if shuffle_aggregation_type is not None:
                if not issubclass(shuffle_aggregation_type, ShuffleAggregation):
                    raise TypeError(
                        f"shuffle_aggregation_type must be a subclass of {ShuffleAggregation}, "
                        f"got {shuffle_aggregation_type}"
                    )

            aggregation_class = shuffle_aggregation_type or JoiningAggregation

            return aggregation_class(
                join_type=join_type,
                left_key_col_names=left_key_columns,
                right_key_col_names=right_key_columns,
                left_columns_suffix=left_columns_suffix,
                right_columns_suffix=right_columns_suffix,
                left_condition_key_col_names=tuple(left_condition_key_columns),
                right_condition_key_col_names=tuple(right_condition_key_columns),
                left_schema=left_schema,
                right_schema=right_schema,
                data_context=data_context,
            )

        super().__init__(
            name_factory=(
                lambda num_partitions: f"Join(num_partitions={num_partitions})"
            ),
            input_ops=[left_input_op, right_input_op],
            data_context=data_context,
            key_columns=[
                tuple(left_key_columns) + tuple(left_condition_key_columns),
                tuple(right_key_columns) + tuple(right_condition_key_columns),
            ],
            num_input_seqs=2,
            num_partitions=num_partitions,
            partition_size_hint=partition_size_hint,
            partition_aggregation_factory=_create_joining_aggregation,
            aggregator_ray_remote_args_override=aggregator_ray_remote_args_override,
            shuffle_progress_bar_name="Shuffle",
            finalize_progress_bar_name="Join",
        )

    @staticmethod
    def _is_pa_join_not_supported(dtype: "pa.DataType") -> bool:
        """The latest pyarrow versions do not support joins where the
        tables contain the following types below (lists,
        structs, maps, unions, extension types, etc.)

        Args:
            dtype: The input type of column.

        Returns:
            True if the type cannot be present (non join-key) during joins.
            False if the type can be present.
        """
        import pyarrow as pa

        return (
            pa.types.is_map(dtype)
            or pa.types.is_union(dtype)
            or pa.types.is_list(dtype)
            or pa.types.is_struct(dtype)
            or pa.types.is_null(dtype)
            or pa.types.is_large_list(dtype)
            or pa.types.is_fixed_size_list(dtype)
            or pa.types.is_run_end_encoded(dtype)
            or pa.types.is_binary_view(dtype)
            or pa.types.is_string_view(dtype)
            or pa.types.is_list_view(dtype)
        )

    def _get_operator_num_cpus_override(self) -> float:
        return self.data_context.join_operator_actor_num_cpus_override

    @classmethod
    def _estimate_aggregator_memory_allocation(
        cls,
        *,
        num_aggregators: int,
        num_partitions: int,
        estimated_dataset_bytes: int,
    ) -> int:
        partition_byte_size_estimate = math.ceil(
            estimated_dataset_bytes / num_partitions
        )

        # Estimate of object store memory required to accommodate all partitions
        # handled by a single aggregator
        aggregator_shuffle_object_store_memory_required: int = math.ceil(
            estimated_dataset_bytes / num_aggregators
        )
        # Estimate of memory required to perform actual (in-memory) join
        # (inclusive of overhead allocated for Polars' in-memory join)
        #
        # NOTE:
        #   - 2x due to budgeted 100% overhead of the in-memory join
        join_memory_required: int = math.ceil(partition_byte_size_estimate * 2)
        # Estimate of memory required to accommodate single partition as an output
        # (inside Object Store)
        #
        # NOTE: x2 due to 2 sequences involved in joins
        output_object_store_memory_required: int = partition_byte_size_estimate

        aggregator_total_memory_required: int = (
            # Inputs (object store)
            aggregator_shuffle_object_store_memory_required
            +
            # Join (heap)
            join_memory_required
            +
            # Output (object store)
            output_object_store_memory_required
        )

        logger.info(
            f"Estimated memory requirement for joining aggregator "
            f"(partitions={num_partitions}, "
            f"aggregators={num_aggregators}, "
            f"dataset (estimate)={estimated_dataset_bytes / GiB:.1f}GiB): "
            f"shuffle={aggregator_shuffle_object_store_memory_required / MiB:.1f}MiB, "
            f"joining={join_memory_required / MiB:.1f}MiB, "
            f"output={output_object_store_memory_required / MiB:.1f}MiB, "
            f"total={aggregator_total_memory_required / MiB:.1f}MiB, "
        )

        return aggregator_total_memory_required
