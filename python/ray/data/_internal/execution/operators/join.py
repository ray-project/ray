import logging
import math
from dataclasses import dataclass
from enum import Enum
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
    Type,
)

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
from ray.data._internal.logical.operators import JoinSide, JoinType
from ray.data._internal.logical.operators.join_operator import (
    column_free_join_condition_error,
    resolve_condition_column_side,
)
from ray.data._internal.util import GiB, MiB
from ray.data._internal.utils.transform_pyarrow import (
    _create_empty_table,
    _is_pa_extension_type,
)
from ray.data.block import Block, Schema
from ray.data.context import DataContext
from ray.data.expressions import Expr, col

if TYPE_CHECKING:
    import polars as pl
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
        condition: Optional[Expr] = None,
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
        self._condition = condition

    def finalize(self, partition_shards_map: Dict[int, List[Block]]) -> Iterator[Block]:
        """Performs join on blocks from left (seq 0) and right (seq 1) sequences."""

        assert (
            len(partition_shards_map) == 2
        ), f"Two input-sequences are expected (got {len(partition_shards_map)})"

        left_partition_shards = partition_shards_map[0]
        right_partition_shards = partition_shards_map[1]

        left_table = _combine(left_partition_shards)
        right_table = _combine(right_partition_shards)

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
            condition=self._condition,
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
    condition: Optional[Expr] = None,
    left_schema: Optional[Schema] = None,
    right_schema: Optional[Schema] = None,
) -> ReduceFn:
    """Build a V2-shuffle reduce fn that joins two co-partitioned inputs."""
    import pyarrow as pa

    left_match_col_names = left_key_col_names + left_condition_key_col_names
    right_match_col_names = right_key_col_names + right_condition_key_col_names

    def _side_table(
        tables: List[Block], schema: Optional[Schema]
    ) -> Optional["pa.Table"]:
        if tables:
            return _combine(tables)
        if isinstance(schema, pa.Schema):
            return _create_empty_table(schema)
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
        left_table = _side_table(tables_by_input[0], left_schema)
        right_table = _side_table(tables_by_input[1], right_schema)

        if left_table is None and right_table is None:
            return

        # Synthesize an unknown empty side's join-key schema from the known side.
        # Such a side lacks the columns a condition references, and with no
        # rows on it there is no pair to evaluate the condition on anyway.
        partition_condition = condition
        if left_table is None:
            left_table = _empty_table_with_key_schema(
                right_table,
                right_match_col_names,
                left_match_col_names,
            )
            partition_condition = None
        elif right_table is None:
            right_table = _empty_table_with_key_schema(
                left_table,
                left_match_col_names,
                right_match_col_names,
            )
            partition_condition = None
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
            condition=partition_condition,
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
    condition: Optional[Expr] = None,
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
            condition=condition,
        )
    )
    if len(blocks) == 1:
        return blocks[0]
    return pa.concat_tables(blocks)


_SEMI_ANTI_JOIN_TYPES = frozenset(
    {
        JoinType.LEFT_SEMI,
        JoinType.LEFT_ANTI,
        JoinType.RIGHT_SEMI,
        JoinType.RIGHT_ANTI,
    }
)


@dataclass(frozen=True)
class _PolarsJoin:
    """How a Ray join runs as one Polars join; see ``_plan_polars_join``.

    ``left_on`` / ``right_on`` are in Polars' orientation, i.e. already
    swapped when ``swap_sides`` is set.
    """

    how: str
    left_on: Tuple[str, ...]
    right_on: Tuple[str, ...]
    suffix: str
    swap_sides: bool
    rename_collisions: bool

    def join(self, left_df: "pl.LazyFrame", right_df: "pl.LazyFrame") -> "pl.LazyFrame":
        return left_df.join(
            right_df,
            how=self.how,
            left_on=list(self.left_on),
            right_on=list(self.right_on),
            suffix=self.suffix,
            coalesce=True,
        )


def _plan_polars_join(
    join_type: JoinType,
    left_on: List[str],
    right_on: List[str],
    right_columns_suffix: Optional[str],
    has_residual: bool,
) -> _PolarsJoin:
    """Decide the Polars join that implements ``join_type``.

    - A semi/anti join with a residual condition runs as an inner join: the
      residual needs both sides' columns, which a semi/anti join doesn't emit,
      and ``_ResidualJoin`` applies the semi/anti afterwards. The inner pass's
      right columns are never output, so their suffix only has to avoid the
      right input's own names.
    - Polars has no right-semi / right-anti: the sides are swapped and the
      left form runs.
    - Every other join runs as itself. Only joins that output both sides
      rename colliding columns; a semi/anti join must leave the kept side's
      names alone.
    """
    if has_residual and join_type in _SEMI_ANTI_JOIN_TYPES:
        return _PolarsJoin(
            how=_JOIN_TYPE_TO_POLARS_JOIN_TYPE_MAP[JoinType.INNER],
            left_on=tuple(left_on),
            right_on=tuple(right_on),
            suffix="__ray_join_right__",
            swap_sides=False,
            rename_collisions=False,
        )
    # Polars' suffix defaults to ``_right`` even when the caller passed none.
    suffix = right_columns_suffix or "_right"
    if join_type in (JoinType.RIGHT_SEMI, JoinType.RIGHT_ANTI):
        mirrored = (
            JoinType.LEFT_SEMI
            if join_type is JoinType.RIGHT_SEMI
            else JoinType.LEFT_ANTI
        )
        return _PolarsJoin(
            how=_JOIN_TYPE_TO_POLARS_JOIN_TYPE_MAP[mirrored],
            left_on=tuple(right_on),
            right_on=tuple(left_on),
            suffix=suffix,
            swap_sides=True,
            rename_collisions=False,
        )
    return _PolarsJoin(
        how=_JOIN_TYPE_TO_POLARS_JOIN_TYPE_MAP[join_type],
        left_on=tuple(left_on),
        right_on=tuple(right_on),
        suffix=suffix,
        swap_sides=False,
        rename_collisions=join_type not in _SEMI_ANTI_JOIN_TYPES,
    )


def _validate_output_column_suffixes(
    left_table: "pa.Table",
    right_table: "pa.Table",
    left_on: List[str],
    right_on: List[str],
    left_columns_suffix: Optional[str],
    right_columns_suffix: Optional[str],
) -> None:
    """Eagerly validate suffix conflicts so callers get a clear error instead
    of an opaque schema-merge failure."""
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

    # The renamed sets mirror ``_rename_colliding_columns``, including the left
    # side's exclusion of its own key columns.
    _validate_suffix_collision(
        "left", left_columns_suffix, left_cols, collisions - set(left_on)
    )
    _validate_suffix_collision(
        "right",
        right_columns_suffix,
        set(right_table.schema.names),
        collisions,
    )


def _rename_colliding_columns(
    left_df: "pl.LazyFrame",
    right_df: "pl.LazyFrame",
    left_on: Tuple[str, ...],
    right_on: Tuple[str, ...],
    left_columns_suffix: Optional[str],
    right_columns_suffix: Optional[str],
) -> Tuple["pl.LazyFrame", "pl.LazyFrame"]:
    """Polars only suffixes the right side of name collisions
    (https://github.com/pola-rs/polars/issues/12418). Pre-rename colliding
    columns so left_suffix / right_suffix match Arrow join behavior."""
    left_cols = set(left_df.collect_schema().names())
    right_output_cols = set(right_df.collect_schema().names()) - set(right_on)
    collisions = left_cols & right_output_cols

    if left_columns_suffix:
        # Exclude left keys: left_on still references their original names.
        renameable_on_left = collisions - set(left_on)
        if renameable_on_left:
            left_df = left_df.rename(
                {c: f"{c}{left_columns_suffix}" for c in renameable_on_left}
            )

    if right_columns_suffix and collisions:
        right_df = right_df.rename(
            {c: f"{c}{right_columns_suffix}" for c in collisions}
        )
    return left_df, right_df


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
    condition: Optional[Expr] = None,
) -> Iterator[Block]:
    """Preprocess -> Polars streaming join -> postprocess, yielding Arrow batches.

    ``left_key_col_names`` / ``right_key_col_names`` are matched and coalesced
    into one output column per pair. The condition key pairs are only matched:
    both columns stay in the output with their own values, as with a SQL
    ``ON left.a = right.b``.

    ``condition`` is the residual join condition, an expression over the
    input column names (each on exactly one side). It is evaluated on every
    key-matched pair as the join streams, with SQL ``ON`` semantics: a pair
    that fails it is not an output row, and an outer join still emits a row
    none of whose pairs passed, padded with nulls. See ``_ResidualJoin``.
    """
    pl = _require_polars()

    left_keys = list(left_key_col_names)
    right_keys = list(right_key_col_names)
    # Skip for semi/anti joins: only one side's columns appear in the result,
    # so overlapping non-key names between left and right are harmless.
    if join_type not in _SEMI_ANTI_JOIN_TYPES:
        _validate_output_column_suffixes(
            left_table,
            right_table,
            left_keys,
            right_keys,
            left_columns_suffix,
            right_columns_suffix,
        )

    condition_match_cols = [
        f"__ray_join_condition_key_{i}__"
        for i in range(len(left_condition_key_col_names))
    ]
    polars_join = _plan_polars_join(
        join_type,
        left_keys + condition_match_cols,
        right_keys + condition_match_cols,
        right_columns_suffix,
        has_residual=condition is not None,
    )
    residual: Optional[_ResidualJoin] = None
    if condition is not None:
        residual = _ResidualJoin.bind(
            condition, join_type, left_table, right_table, polars_join
        )

    preprocess_result_l, preprocess_result_r = _preprocess(
        left_table,
        right_table,
        left_keys + list(left_condition_key_col_names),
        right_keys + list(right_condition_key_col_names),
        join_type,
        residual.reads_unjoinable if residual is not None else (False, False),
    )

    left_df = pl.from_arrow(
        preprocess_result_l.supported_projection, rechunk=False
    ).lazy()
    right_df = pl.from_arrow(
        preprocess_result_r.supported_projection, rechunk=False
    ).lazy()

    if condition_match_cols:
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
    if residual is not None:
        left_df, right_df = residual.add_columns(left_df, right_df)
    if polars_join.swap_sides:
        left_df, right_df = right_df, left_df
    if polars_join.rename_collisions:
        left_df, right_df = _rename_colliding_columns(
            left_df,
            right_df,
            polars_join.left_on,
            polars_join.right_on,
            left_columns_suffix,
            right_columns_suffix,
        )

    # Names present on either input before the join. Used so we do not
    # drop a user payload column that happens to be named like a suffixed
    # right key (e.g. ``id_right`` on an ``id`` join).
    preexisting_cols = set(left_df.collect_schema().names()) | set(
        right_df.collect_schema().names()
    )
    joined = polars_join.join(left_df, right_df)

    drop_cols = list(condition_match_cols)
    if join_type not in (JoinType.FULL_OUTER, JoinType.RIGHT_OUTER):
        # Inner/left: drop coalesced-away right keys if Polars still emits
        # them as suffixed duplicates. Skip right_outer: it coalesces into
        # the right keys, so ``{right_key}{suffix}`` is the coalesced key
        # itself whenever the left already has that name.
        # Skip names that already existed on an input — those are payload
        # columns, not duplicate keys.
        joined_cols = joined.collect_schema().names()
        drop_cols += [
            col
            for col in (
                f"{right_key}{polars_join.suffix}" for right_key in polars_join.right_on
            )
            if col in joined_cols and col not in preexisting_cols
        ]
    if drop_cols:
        joined = joined.drop(drop_cols)

    def _postprocess_batches(frame: "pl.LazyFrame") -> Iterator["pa.Table"]:
        for batch in frame.collect_batches(engine="streaming"):
            yield _postprocess(
                batch.to_arrow(),
                preprocess_result_l.unsupported_projection,
                preprocess_result_r.unsupported_projection,
            )

    if residual is None:
        batches = _postprocess_batches(joined)
        empty_schema_frame = joined
    else:
        batches = residual.apply(
            _postprocess_batches(joined),
            left_df,
            right_df,
            lambda frame: _postprocess_batches(frame.drop(drop_cols, strict=False)),
        )
        empty_schema_frame = residual.output_frame(joined, left_df, right_df).drop(
            drop_cols, strict=False
        )

    has_output = False
    for table in batches:
        has_output = True
        yield table

    # Streaming collect can return no batches for a 0-row join. Yield a
    # schema-carrying empty table so downstream joins don't see a 0-column
    # sentinel.
    if not has_output:
        empty = pl.DataFrame(schema=empty_schema_frame.collect_schema()).to_arrow()
        yield _postprocess(
            empty,
            preprocess_result_l.unsupported_projection,
            preprocess_result_r.unsupported_projection,
        )


_ROW_INDEX_COLS = {
    JoinSide.LEFT: "__ray_join_left_row__",
    JoinSide.RIGHT: "__ray_join_right_row__",
}


class _ResidualTail(Enum):
    """What a join type emits for a side once the key matches are filtered."""

    # The rows without a passing pair, padded with nulls for the other side.
    PADDED_REST = "padded_rest"
    # The rows with a passing pair.
    MATCHED = "matched"
    # The rows without one.
    REST = "rest"


_RESIDUAL_TAILS: Dict[JoinType, Tuple[Tuple[JoinSide, _ResidualTail], ...]] = {
    JoinType.LEFT_OUTER: ((JoinSide.LEFT, _ResidualTail.PADDED_REST),),
    JoinType.RIGHT_OUTER: ((JoinSide.RIGHT, _ResidualTail.PADDED_REST),),
    JoinType.FULL_OUTER: (
        (JoinSide.LEFT, _ResidualTail.PADDED_REST),
        (JoinSide.RIGHT, _ResidualTail.PADDED_REST),
    ),
    JoinType.LEFT_SEMI: ((JoinSide.LEFT, _ResidualTail.MATCHED),),
    JoinType.LEFT_ANTI: ((JoinSide.LEFT, _ResidualTail.REST),),
    JoinType.RIGHT_SEMI: ((JoinSide.RIGHT, _ResidualTail.MATCHED),),
    JoinType.RIGHT_ANTI: ((JoinSide.RIGHT, _ResidualTail.REST),),
}


@dataclass(frozen=True)
class _ResidualJoin:
    """Evaluates the residual join condition on the streamed key matches.

    The hash join only matches on the key columns, so the pairs it produces
    are a superset of the result; the residual is evaluated on each streamed
    batch of them, before the batch becomes an output block, and the failing
    pairs are dropped there. Its columns are carried through the join as
    copies under reserved names (``_aliases``), so neither the suffix renames
    nor the coalescing of key columns can move them; a column of an
    unjoinable type has no copy and is read after ``_postprocess`` re-attaches
    it under its own name.

    Outer, semi and anti joins keep SQL ``ON`` semantics. Both inputs get a
    row-index column, and an inner-style pass over the matches records, in a
    bitmap over the preserved side's rows, those that had a passing pair.
    ``_RESIDUAL_TAILS`` says what follows: an outer join emits the rest of
    that side null-padded (a join against the other side with no rows, so
    Polars does the padding and naming), a semi join emits exactly the
    recorded rows and an anti join their complement.
    """

    join_type: JoinType
    expr: Expr
    aliases: Tuple[Dict[str, str], Dict[str, str]]
    row_index_cols: Tuple[str, ...]
    num_rows: Tuple[int, int]
    # Per side, whether the residual reads a column of an unjoinable type, which
    # ``_preprocess`` must then index so that ``_postprocess`` re-attaches it.
    reads_unjoinable: Tuple[bool, bool]
    polars_join: _PolarsJoin

    @classmethod
    def bind(
        cls,
        condition: Expr,
        join_type: JoinType,
        left_table: "pa.Table",
        right_table: "pa.Table",
        polars_join: _PolarsJoin,
    ) -> "_ResidualJoin":
        from ray.data._internal.planner.plan_expression.expression_visitors import (
            _ColumnSubstitutionVisitor,
            get_column_references,
        )

        names = list(dict.fromkeys(get_column_references(condition)))
        if not names:
            raise column_free_join_condition_error(condition)
        tables = (left_table, right_table)
        left_columns, right_columns = (set(table.schema.names) for table in tables)
        aliases: Tuple[Dict[str, str], Dict[str, str]] = ({}, {})
        reads_unjoinable = [False, False]
        for name in names:
            side = resolve_condition_column_side(name, left_columns, right_columns)
            if _is_joinable_type(tables[side.value].schema.field(name).type):
                aliases[side.value][name] = (
                    f"__ray_join_residual_{side.name.lower()}_"
                    f"{len(aliases[side.value])}__"
                )
            else:
                reads_unjoinable[side.value] = True
        substitutions = {
            name: col(alias) for side in aliases for name, alias in side.items()
        }
        expr = (
            _ColumnSubstitutionVisitor(substitutions).visit(condition)
            if substitutions
            else condition
        )
        row_index_cols = (
            tuple(_ROW_INDEX_COLS.values()) if join_type in _RESIDUAL_TAILS else ()
        )
        return cls(
            join_type,
            expr,
            aliases,
            row_index_cols,
            (left_table.num_rows, right_table.num_rows),
            (reads_unjoinable[0], reads_unjoinable[1]),
            polars_join,
        )

    @property
    def _temp_cols(self) -> List[str]:
        return [
            *self.aliases[0].values(),
            *self.aliases[1].values(),
            *self.row_index_cols,
        ]

    def add_columns(
        self, left_df: "pl.LazyFrame", right_df: "pl.LazyFrame"
    ) -> Tuple["pl.LazyFrame", "pl.LazyFrame"]:
        pl = _require_polars()
        frames = []
        for side, frame in ((JoinSide.LEFT, left_df), (JoinSide.RIGHT, right_df)):
            frame = frame.with_columns(
                [
                    pl.col(name).alias(alias)
                    for name, alias in self.aliases[side.value].items()
                ]
            )
            if self.row_index_cols:
                frame = frame.with_row_index(_ROW_INDEX_COLS[side])
            frames.append(frame)
        return frames[0], frames[1]

    def output_frame(
        self,
        joined: "pl.LazyFrame",
        left_df: "pl.LazyFrame",
        right_df: "pl.LazyFrame",
    ) -> "pl.LazyFrame":
        """A frame with the output schema, for a join that produced no row."""
        if self.join_type in (JoinType.LEFT_SEMI, JoinType.LEFT_ANTI):
            frame = left_df
        elif self.join_type in (JoinType.RIGHT_SEMI, JoinType.RIGHT_ANTI):
            frame = right_df
        else:
            frame = joined
        return frame.drop(self._temp_cols, strict=False)

    def apply(
        self,
        matches: Iterator["pa.Table"],
        left_df: "pl.LazyFrame",
        right_df: "pl.LazyFrame",
        stream: Callable[["pl.LazyFrame"], Iterator["pa.Table"]],
    ) -> Iterator["pa.Table"]:
        """Filter ``matches`` (post-processed batches of the key-matched
        pairs) by the residual, then stream the rows the join type preserves."""
        import numpy as np
        import pyarrow.compute as pc

        from ray.data._internal.planner.plan_expression.expression_evaluator import (
            eval_expr,
        )

        pl = _require_polars()
        tails = _RESIDUAL_TAILS.get(self.join_type, ())
        emits_pairs = self.join_type not in _SEMI_ANTI_JOIN_TYPES
        preserved: Dict[JoinSide, np.ndarray] = {
            side: np.zeros(self.num_rows[side.value], dtype=bool) for side, _ in tails
        }
        temp_cols = self._temp_cols
        for table in matches:
            if table.num_rows == 0:
                continue
            keep = eval_expr(self.expr, table)
            if self.row_index_cols:
                # A row an outer join padded with nulls has no pair to
                # evaluate; it is kept as is. Nulls elsewhere mean "failed".
                left_index_col, right_index_col = self.row_index_cols
                unmatched = pc.or_(
                    pc.is_null(table[left_index_col]),
                    pc.is_null(table[right_index_col]),
                )
                keep = pc.fill_null(pc.or_kleene(keep, unmatched), False)
            table = table.filter(keep)
            for side, mask in preserved.items():
                mask[pc.drop_null(table[_ROW_INDEX_COLS[side]]).to_numpy()] = True
            if emits_pairs:
                yield table.drop_columns(temp_cols)

        frames = (left_df, right_df)
        for side, tail in tails:
            index_col = _ROW_INDEX_COLS[side]
            matched = pl.LazyFrame(
                {index_col: np.flatnonzero(preserved[side]).astype(np.uint32)}
            )
            rows = frames[side.value].join(
                matched,
                on=index_col,
                how="semi" if tail is _ResidualTail.MATCHED else "anti",
            )
            if tail is _ResidualTail.PADDED_REST:
                no_rows = frames[1 - side.value].limit(0)
                rows = (
                    self.polars_join.join(rows, no_rows)
                    if side is JoinSide.LEFT
                    else self.polars_join.join(no_rows, rows)
                )
            yield from stream(rows.drop(temp_cols, strict=False))


def _validate_suffix_collision(
    side: str,
    suffix: Optional[str],
    side_col_names: Set[str],
    renamed_col_names: Set[str],
) -> None:
    """Reject a suffix that renames a column onto a name already in use.

    A suffix can create a duplicate instead of resolving one: renaming ``c``
    to ``f"{c}{suffix}"`` collides when a column of that name already exists
    on the same side. Polars reports this from deep inside the lazy plan as a
    DuplicateError naming only the result, so name the inputs here.

    Only a column that keeps its name can be collided with. Polars applies a
    rename mapping in one step, so ``value`` -> ``value{suffix}`` is fine when
    ``value{suffix}`` -> ``value{suffix}{suffix}`` moves the occupant aside in
    the same mapping -- the shape a self-join or a chained join produces once
    an earlier join has already left suffixed columns behind. Two renamed
    columns can never collide with each other either, since appending one
    suffix to distinct names keeps them distinct.

    Args:
        side: ``"left"`` or ``"right"``, used in the error message.
        suffix: The suffix to apply, or None to skip the check.
        side_col_names: Every column name on that side.
        renamed_col_names: The subset that the suffix will be applied to.
    """
    if not suffix:
        return

    unmoved_col_names = side_col_names - renamed_col_names
    conflicting = sorted(
        f"{c}{suffix}" for c in renamed_col_names if f"{c}{suffix}" in unmoved_col_names
    )
    if conflicting:
        raise ValueError(
            f"{side.capitalize()} columns suffix {suffix!r} collides with existing "
            f"{side} columns: {conflicting}"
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
    index_sides: Tuple[bool, bool] = (False, False),
) -> Tuple[_DatasetPreprocessingResult, _DatasetPreprocessingResult]:
    """Split inputs into supported/unsupported columns and add indices.

    ``index_sides`` forces the index on a side whose unsupported columns the
    join reads itself (a residual condition), even if that side isn't output.
    """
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
    should_index_l = index_sides[0] or _should_index_side(
        "left", supported_l, unsupported_l, join_type
    )
    should_index_r = index_sides[1] or _should_index_side(
        "right", supported_r, unsupported_r, join_type
    )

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


def _is_joinable_type(col_type: "pa.DataType") -> bool:
    return not (
        _is_pa_extension_type(col_type)
        or JoinOperator._is_pa_join_not_supported(col_type)
    )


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
        if _is_joinable_type(table.column(idx).type):
            supported.append(idx)
        else:
            unsupported.append(idx)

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
        condition: Optional[Expr] = None,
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
                condition=condition,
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
