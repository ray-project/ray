from dataclasses import dataclass, replace
from typing import List, Optional, Tuple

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
)
from ray.data._internal.datasource_v2.interfaces.file_pruner import FilePruner
from ray.data._internal.datasource_v2.interfaces.pushdown import (
    SupportsColumnPruning,
    SupportsFilterPushdown,
    SupportsLimitPushdown,
)
from ray.data.expressions import Expr, Operation
from ray.data.util.expression_utils import (
    _combine_predicate_chain,
    _flatten_and_split_predicate_chain,
)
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
        """Push physical-column conjuncts down and retain synthesized filters.

        ANDs accepted conjuncts with any existing predicate. The Ray ``Expr`` is
        retained as the source of truth so the reader can introspect filter
        columns; conversion to a PyArrow expression happens at the
        scanner-kwargs boundary in :class:`FileReader`.

        This method handles data-column predicates only. Partition predicates
        should be pushed via :meth:`prune_partitions` instead; the optimizer
        is responsible for splitting them before calling either method.
        Predicates referencing enabled synthesized columns must run after the
        reader computes them. Only top-level AND conjuncts can be separated;
        a mixed OR or NOT stays intact as a residual.

        Args:
            predicate: Ray Data expression to push down.

        Returns:
            A pair ``(scanner, residual)`` where ``scanner`` has accepted
            conjuncts merged into its PyArrow filter. ``residual`` contains
            conjuncts requiring synthesized columns or using arithmetic the
            schema can't type, or ``None`` if all conjuncts were accepted.
        """
        split = _split_predicate_by_columns(predicate, self._synthesized_column_names())
        residual = combine_predicates(
            split.partition_predicate, split.residual_predicate
        )
        if split.data_predicate is None:
            return self, residual

        # The reader types arithmetic with this schema to compute Ray's answer.
        typed: List[Expr] = []
        for conjunct in _flatten_and_split_predicate_chain(
            split.data_predicate, Operation.AND
        ):
            if conjunct._is_pyarrow_convertible(schema=self.schema):
                typed.append(conjunct)
            else:
                residual = combine_predicates(residual, conjunct)
        if not typed:
            return self, residual

        combined = combine_predicates(
            self.predicate, _combine_predicate_chain(typed, Operation.AND)
        )
        return replace(self, predicate=combined), residual

    @override
    def pushed_predicate(self) -> Optional["Expr"]:
        return self.predicate
