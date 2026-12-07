from dataclasses import dataclass, replace
from typing import ClassVar, List, Optional, Tuple

import pyarrow as pa
from pyarrow.fs import FileSystem
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_pruners import (
    PartitionPredicatePruner,
)
from ray.data._internal.datasource_v2.common.file_scanner import FileScanner
from ray.data._internal.datasource_v2.common.pushdown_utils import (
    _split_predicate_by_columns,
    combine_predicates,
    derive_implied_predicate,
)
from ray.data._internal.datasource_v2.interfaces.file_pruner import FilePruner
from ray.data._internal.datasource_v2.interfaces.pushdown import (
    SupportsColumnPruning,
    SupportsFilterPushdown,
    SupportsLimitPushdown,
)
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data.expressions import Expr
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class ArrowFileScanner(
    FileScanner,
    SupportsFilterPushdown,
    SupportsColumnPruning,
    SupportsLimitPushdown,
):
    """Base scanner for file-based datasources that use PyArrow's Dataset API.

    Holds shared Arrow types and options (schema, projection, filesystem,
    etc.). Subclasses set the file format in :meth:`create_reader`.

    Provides a default implementation of filter pushdown that works for all
    Arrow-backed formats. Column pruning and limit pushdown come from the
    ``Supports*`` mixins, partition pruning from :class:`FileScanner`.

    Non-Arrow file formats should subclass :class:`FileScanner` directly.
    """

    schema: pa.Schema
    batch_size: Optional[int] = None
    predicate: Optional[Expr] = None
    filesystem: Optional[FileSystem] = None
    ignore_prefixes: Optional[List[str]] = None
    # Whether the reader adds partition values before applying the pushed
    # filter, so conjuncts over partition columns can be pushed.
    reader_filters_partition_columns: ClassVar[bool] = False

    @override
    def _create_partition_pruner(self) -> Optional[FilePruner]:
        if self.partition_predicate is None or self.partitioning is None:
            return None
        # Projection only changes ``columns``; the full schema is also what
        # create_reader uses to synthesize path-derived partition values.
        return PartitionPredicatePruner(
            self.partitioning, self.partition_predicate, schema=self.schema
        )

    @override
    def metadata_row_count_is_exact(self) -> bool:
        """``True`` when no row-reducing pushdown is set on this scanner.

        A Parquet footer's ``num_rows`` is the file's total, with nothing in it
        to say how many rows survive a filter, so for this scanner the question
        collapses to "is anything reducing rows?". Column projection is
        deliberately not consulted: it changes the width of the output, never
        the row count.
        """
        return (
            self.predicate is None
            and self.partition_predicate is None
            and self.limit is None
        )

    def read_schema(self) -> pa.Schema:
        """Return the logical schema after column pruning.

        ``columns is None`` → no projection applied, return the full schema.
        ``columns = ()`` → empty projection (``ds.select_columns([])``),
        return an empty schema.

        The physical read may still inject a stub column (see
        ``_BATCH_SIZE_PRESERVING_STUB_COL_NAME``) so that row counts
        survive a zero-column scan; that stub is an execution-layer detail
        and is deliberately not reflected in this logical schema.
        """
        if self.columns is None:
            return self.schema
        fields = []
        for name in self.columns:
            idx = self.schema.get_field_index(name)
            assert idx >= 0, f"Column {name} not found in schema"
            fields.append(self.schema.field(idx))
        return pa.schema(fields)

    @override
    def push_filters(
        self, predicate: "Expr"
    ) -> Tuple["ArrowFileScanner", Optional["Expr"]]:
        """Push the conjuncts the reader can evaluate and return the rest.

        ANDs accepted conjuncts with any existing predicate. The Ray ``Expr`` is
        retained as the source of truth so the reader can introspect filter
        columns; conversion to a PyArrow expression happens at the
        scanner-kwargs boundary in :class:`FileReader`.

        The optimizer sends conjuncts over partition columns alone to
        :meth:`prune_partitions`, and the data and mixed ones here.
        Predicates referencing enabled synthesized columns must run after the
        reader computes them, and so must those referencing partition columns
        unless :attr:`reader_filters_partition_columns` is set. Only top-level
        AND conjuncts can be separated; a mixed OR or NOT stays intact. A
        pushed OR whose every branch names a partition column also prunes the
        partitions it rules out.

        Args:
            predicate: Ray Data expression to push down.

        Returns:
            A pair ``(scanner, residual)`` where ``scanner`` has accepted
            conjuncts merged into its PyArrow filter. ``residual`` contains
            the conjuncts that must run after the read or use arithmetic the
            schema can't type, or ``None`` if all conjuncts were accepted.
        """
        unpushable = self._synthesized_column_names()
        if not self.reader_filters_partition_columns:
            unpushable |= self.partition_columns
        # The reader types the pushed arithmetic with this schema.
        split = _split_predicate_by_columns(
            predicate=predicate,
            partition_columns=unpushable,
            schema=self.schema,
        )
        residual = combine_predicates(
            split.partition_predicate, split.residual_predicate
        )
        if split.data_predicate is None:
            return self, residual

        def on_partition_columns(conjunct: Expr) -> bool:
            columns = set(get_column_references(conjunct))
            return bool(columns) and columns <= self.partition_columns

        # A mixed OR whose every branch names a partition rules out the others.
        implied = derive_implied_predicate(split.data_predicate, on_partition_columns)
        return (
            replace(
                self,
                predicate=combine_predicates(self.predicate, split.data_predicate),
                partition_predicate=combine_predicates(
                    self.partition_predicate, implied
                ),
            ),
            residual,
        )

    @override
    def pushed_predicate(self) -> Optional["Expr"]:
        return self.predicate
