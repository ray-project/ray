from abc import ABC, abstractmethod
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, ClassVar, List, Optional, Set, Tuple

from typing_extensions import Self

from ray.data.expressions import Expr
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    import pyarrow as pa

    from ray.data._internal.datasource_v2.interfaces.file_pruner import FilePruner
    from ray.data._internal.datasource_v2.interfaces.scanner import Scanner
    from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
        SynthesizedColumn,
    )


@DeveloperAPI
class SupportsFilterPushdown(ABC):
    """Mixin for scanners that support filter/predicate pushdown.

    Filter pushdown allows predicates to be evaluated at the data source level,
    reducing the amount of data that needs to be read and transferred.

    Mix this in only when the reader filters rows itself: the optimizer
    drops the ``Filter`` operator on the strength of this promise.
    """

    # Set when the reader adds partition values before filtering; only then
    # does the optimizer push conjuncts mixing partition and data columns.
    reader_filters_partition_columns: ClassVar[bool] = False

    @abstractmethod
    def push_filters(self, predicate: "Expr") -> Tuple["Scanner", Optional["Expr"]]:
        """Push a filter predicate down to the scanner.

        Args:
            predicate: Expression representing the filter condition. It names
                partition columns only if :attr:`reader_filters_partition_columns`
                is set.

        Returns:
            Tuple of (new_scanner, residual_predicate) where:
            - new_scanner: New Scanner instance with the filter applied
            - residual_predicate: Any part of the predicate that couldn't be
              pushed down and must be applied post-scan. None if fully pushed.
              Return the parts the decoder cannot evaluate here; a
              ``Filter`` stays above the read for them.
        """
        ...

    def pushed_predicate(self) -> Optional["Expr"]:
        """The predicate this scanner will apply at read time, if any.

        This is the accepted result of :meth:`push_filters`, not the predicate
        that was offered to it. Planning derives upstream listing-time pruning
        from this value, so it must never be stronger than what the scanner
        actually evaluates -- returning ``None`` is always safe, returning a
        predicate the reader does not apply drops rows.

        Deliberately concrete rather than abstract: the safe answer is ``None``,
        and defaulting to it means an existing scanner keeps working (just
        without listing-time pruning) instead of failing to instantiate.
        """
        return None


@DeveloperAPI
@dataclass(frozen=True)
class SupportsColumnPruning(ABC):
    """Mixin for scanners that support column pruning/projection pushdown.

    Column pruning allows reading only the columns needed by the query,
    which is especially beneficial for columnar formats like Parquet.

    Mix this in to get column pruning. Your scanner should:

    1. Be a frozen dataclass, so the methods below can copy it.
    2. Read :attr:`columns` when it builds its reader -- that is where the
       accepted projection ends up.
    """

    # kw_only for the same reason as ``FileScanner``'s fields: a subclass must
    # stay free to declare its own required fields.
    columns: Optional[Tuple[str, ...]] = field(default=None, kw_only=True)

    def prune_columns(self, columns: List[str]) -> Self:
        """Prune the scanner to only read the specified columns.

        Args:
            columns: List of column names to read.

        Returns:
            A copy of this scanner configured to read only those columns.
        """
        if self.columns is not None:
            # Intersect: pruning an already-pruned scanner can only narrow it.
            # ``is not None``, not truthiness -- an empty projection is a real
            # state (``count()`` asks for zero columns) and must not re-widen.
            kept = set(self.columns)
            columns = [name for name in columns if name in kept]
        return replace(self, columns=tuple(columns))

    def pruned_column_names(self) -> Optional[Tuple[str, ...]]:
        """Physical column names selected after pruning, if any.

        Returns:
            ``None`` when no pruning has been applied (read all columns).
            A tuple (possibly empty) after :meth:`prune_columns` has been
            applied, listing on-disk / reader column names in read order.
        """
        return self.columns


@DeveloperAPI
@dataclass(frozen=True)
class SupportsGeneratedIds(SupportsColumnPruning):
    """Mixin for scanners whose reader can add checkpoint row IDs.

    ``CheckpointConfig(generated_id_column=...)`` works on any read whose
    scanner mixes this in. Your scanner should:

    1. Have a ``schema`` field: the read's schema before column pruning.
    2. Hand its reader :attr:`synthesized_columns`, and split each file into
       the same read units on every run, so a row gets the same ID again.
    """

    # Columns the reader appends to every batch instead of reading them.
    synthesized_columns: Tuple["SynthesizedColumn", ...] = field(
        default=(), kw_only=True
    )

    if TYPE_CHECKING:
        # Each scanner declares its own.
        schema: pa.Schema

    def check_generated_id_resume(self) -> None:
        """Warn or raise if a resumed job could give this read's rows other IDs.

        The default does nothing: plain files don't change between runs.
        """


@DeveloperAPI
@dataclass(frozen=True)
class SupportsLimitPushdown(ABC):
    """Mixin for scanners that support limit pushdown.

    Limit pushdown allows the scanner to stop early once the required number
    of rows has been read.

    Mix this in to get limit pushdown. Your scanner should:

    1. Be a frozen dataclass, so the methods below can copy it.
    2. Read :attr:`limit` when it builds its reader.

    Applying the limit per read unit rather than across the whole scan is
    fine: the ``Limit`` operator above the read enforces the total, so reading
    too many rows is wasted work, never a wrong answer.
    """

    limit: Optional[int] = field(default=None, kw_only=True)

    def push_limit(self, limit: int) -> Self:
        """Push a row limit down to the scanner.

        Args:
            limit: Maximum number of rows to read.

        Returns:
            A copy of this scanner with the limit applied.
        """
        combined = limit if self.limit is None else min(self.limit, limit)
        return replace(self, limit=combined)

    def pushed_limit(self) -> Optional[int]:
        """The row limit this scanner will stop at, if any.

        This is the accepted result of :meth:`push_limit`. Planning derives
        early-stop listing from it, so it must never be smaller than the limit
        the scanner actually honors.
        """
        return self.limit


@DeveloperAPI
class SupportsMinMaxPushdown(ABC):
    """Mixin for scanners whose reader can answer ``min()`` and ``max()`` from
    file statistics.

    The reader may replace part of a file with a few rows that have the same
    minimum, maximum and nulls in each pushed column, so the ``Min`` and
    ``Max`` aggregates above the read return what a full read would.

    Mix this in when your file statistics give exact bounds. Your scanner
    should:

    1. Return ``None`` from :meth:`push_min_max` when a limit was pushed, or
       when a column's values don't come from the file (folder or
       synthesized columns) or its statistics may be rounded or truncated.
    2. Read only the pushed columns.
    3. Have its reader yield, in place of each part it skips, rows with that
       part's minimum, maximum and nulls, and read the parts whose statistics
       can't give them. Under a filter, skip only parts whose every row
       passes it.
    """

    @abstractmethod
    def push_min_max(self, columns: List[str]) -> Optional["Scanner"]:
        """Push the columns of a global ``Min`` or ``Max`` down to the scanner.

        Args:
            columns: Columns whose minimum and maximum are all the read is for.

        Returns:
            A copy of this scanner that reads only ``columns`` and may answer
            them from statistics, or ``None`` if it can't do so exactly.
        """
        ...


@DeveloperAPI
class SupportsPartitionPruning(ABC):
    """Mixin for scanners that support partition pruning.

    Partition pruning allows skipping entire files/partitions based on
    predicates that reference partition columns.
    """

    @property
    @abstractmethod
    def partition_columns(self) -> Set[str]:
        """Names of columns that are partition keys.

        Callers (e.g. the predicate-pushdown rule) send conjuncts over these
        columns alone to :meth:`prune_partitions`, with what a mixed ``OR``
        implies about them. Conjuncts that also name data columns go to
        ``push_filters`` only if the scanner sets
        ``reader_filters_partition_columns``.
        Must be fully populated by schema inference at planning time.
        """
        ...

    @abstractmethod
    def prune_partitions(self, predicate: "Expr") -> "Scanner":
        """Prune partitions based on a predicate.

        The scanner determines its partition columns from its
        ``Partitioning`` configuration, which is fully populated
        by schema inference at planning time.

        Args:
            predicate: Expression to evaluate against partition values.

        Returns:
            New Scanner instance with partition pruning applied.
        """
        ...

    def pushed_partition_predicate(self) -> Optional["Expr"]:
        """The partition predicate this scanner will apply at read time, if any.

        Concrete rather than abstract, like
        :meth:`SupportsFilterPushdown.pushed_predicate`.
        """
        return None

    def pushed_partition_pruner(self) -> Optional["FilePruner"]:
        """A listing-time pruner equivalent to this scanner's partition predicate.

        ``None`` means listing cannot reproduce the pruning, and planning
        drops the limit instead.
        """
        return None


@dataclass(frozen=True, eq=False)
class ListFilesPushdown:
    """Constraints a ``ListFiles`` may safely apply while listing.

    Each field is ``None`` unless the scanner consuming the listing both
    implements the corresponding ``Supports*`` mixin and reports state it
    actually accepted, so a datasource that ignores a pushdown can never cause
    listing-time pruning.

    ``eq=False`` on purpose: a generated ``__eq__`` would compare ``predicate``
    with ``==``, and ``Expr.__eq__`` builds an expression rather than answering
    a bool -- two instances holding different predicates would compare equal.
    Callers compare fields themselves, identity for the expression ones.
    """

    predicate: Optional["Expr"] = None
    projected_columns: Optional[List[str]] = None
    limit: Optional[int] = None
    partition_pruner: Optional["FilePruner"] = None
