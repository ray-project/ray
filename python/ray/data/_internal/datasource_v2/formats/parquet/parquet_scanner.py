from dataclasses import dataclass, field, replace
from typing import Any, ClassVar, Dict, List, Optional, Tuple, Type

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.arrow_file_scanner import ArrowFileScanner
from ray.data._internal.datasource_v2.common.file_pruners import (
    PartitionPredicatePruner,
)
from ray.data._internal.datasource_v2.common.pushdown_utils import (
    combine_predicates,
    float_column_names,
    is_statistics_safe,
)
from ray.data._internal.datasource_v2.formats.parquet.derived_predicates import (
    rewrite_derived_predicates,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_file_reader import (
    ParquetFileReader,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_utils import (
    _bounds_order_every_row,
    check_for_legacy_tensor_type,
)
from ray.data._internal.datasource_v2.interfaces.file_pruner import FilePruner
from ray.data._internal.datasource_v2.interfaces.pushdown import (
    SupportsMinMaxPushdown,
    SupportsTopNPushdown,
    TopNPushdown,
)
from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
    SynthesizedColumn,
)
from ray.data.expressions import Expr, Operation
from ray.data.util.expression_utils import (
    _combine_predicate_chain,
    _flatten_and_split_predicate_chain,
)
from ray.util.annotations import DeveloperAPI


def _has_exact_statistics(dtype: pa.DataType) -> bool:
    """Whether Parquet statistics give a column of this type its exact min and max.

    Decimals and strings are left out: writers may round or truncate them.
    """
    return (
        pa.types.is_boolean(dtype)
        or pa.types.is_integer(dtype)
        or pa.types.is_float32(dtype)
        or pa.types.is_float64(dtype)
        or pa.types.is_date(dtype)
        or pa.types.is_timestamp(dtype)
        or pa.types.is_time(dtype)
    )


@DeveloperAPI
@dataclass(frozen=True)
class ParquetScanner(ArrowFileScanner, SupportsMinMaxPushdown, SupportsTopNPushdown):
    """Parquet-specific scanner implementation.

    Inherits filter pushdown, column pruning, limit pushdown, and file
    shuffle from ArrowFileScanner. Partition pruning retains files whose
    path cannot determine the predicate. Reader creation keeps that predicate
    for row filtering, alongside adaptive batch sizing and the Parquet-only
    legacy-tensor-type schema check. Min/max pushdown answers a global
    ``min()`` or ``max()`` from row group statistics. Top-N pushdown has the
    listing leave out row groups whose statistics put every sort key after the
    top-N's rows; the reader is unchanged.
    """

    target_block_size: Optional[int] = None
    # Columns the reader appends to every batch instead of reading them
    # (``PathColumn`` for ``include_paths``, ``RowHashColumn`` for
    # ``include_row_hash``).
    synthesized_columns: Tuple[SynthesizedColumn, ...] = ()
    # Extra kwargs forwarded to ``pds.ParquetFileFormat(**kwargs)`` inside
    # the per-task ``ParquetFileReader`` (e.g. ``coerce_int96_timestamp_unit``,
    # ``pre_buffer``, ``dictionary_columns``). Carries the deprecated
    # ``dataset_kwargs`` payload from ``read_parquet`` to the worker.
    parquet_format_kwargs: Dict[str, Any] = field(default_factory=dict)
    # Columns whose min and max the reader may answer from row group statistics.
    min_max_columns: Tuple[str, ...] = ()
    # The top-N above the read, by which the listing skips row groups.
    top_n: Optional[TopNPushdown] = None
    # The reader ``create_reader`` builds; a format whose files are Parquet
    # can substitute a subclass.
    reader_class: ClassVar[Type[ParquetFileReader]] = ParquetFileReader
    # ``ParquetFileReader`` adds each file's partition values before filtering.
    reader_filters_partition_columns: ClassVar[bool] = True

    @override
    def push_min_max(self, columns: List[str]) -> Optional["ParquetScanner"]:
        if self.min_max_columns == tuple(columns):
            return self
        # A limit keeps an unknown subset of rows, which statistics can't tell.
        # Under a filter the reader answers only fully matched row groups.
        if self.limit is not None:
            return None
        schema = self.read_schema()
        not_stored = self.partition_columns | self._synthesized_column_names()
        for column in columns:
            if (
                column in not_stored
                or column not in schema.names
                or not _has_exact_statistics(dtype=schema.field(column).type)
            ):
                return None
        return replace(
            self.prune_columns(columns=columns), min_max_columns=tuple(columns)
        )

    @override
    def push_top_n(self, top_n: TopNPushdown) -> Optional["ParquetScanner"]:
        if self.top_n == top_n:
            return self
        # A limit keeps an unknown subset of rows, so row counts say nothing.
        if self.limit is not None:
            return None
        schema = self.read_schema()
        if (
            top_n.column in self.partition_columns | self._synthesized_column_names()
            or top_n.column not in schema.names
            or not _bounds_order_every_row(schema.field(top_n.column).type)
        ):
            return None
        return replace(self, top_n=top_n)

    @override
    def pushed_top_n(self) -> Optional[TopNPushdown]:
        return self.top_n

    @override
    def push_filters(self, predicate: Expr) -> Tuple[ArrowFileScanner, Optional[Expr]]:
        # Filters PyArrow would evaluate differently from Ray run after the read.
        safe: List[Expr] = []
        unsafe: List[Expr] = []
        float_columns = float_column_names(self.schema)
        for conjunct in _flatten_and_split_predicate_chain(predicate, Operation.AND):
            if is_statistics_safe(predicate=conjunct, float_columns=float_columns):
                safe.append(conjunct)
            else:
                unsafe.append(conjunct)
        safe_predicate = _combine_predicate_chain(safe, Operation.AND)
        unsafe_predicate = _combine_predicate_chain(unsafe, Operation.AND)
        if safe_predicate is None:
            return self, unsafe_predicate
        scanner, residual = super().push_filters(predicate=safe_predicate)
        return scanner, combine_predicates(residual, unsafe_predicate)

    @override
    def pushed_predicate(self) -> Optional[Expr]:
        # Listing skips on min/max statistics, which can't use ``(x + 1) > t`` or
        # ``starts_with``. Read tasks filter rows with ``self.predicate``.
        if self.predicate is None:
            return None
        return rewrite_derived_predicates(expr=self.predicate, schema=self.schema)

    @override
    def prune_partitions(self, predicate: Expr) -> "ParquetScanner":
        return replace(
            self,
            partition_predicate=combine_predicates(self.partition_predicate, predicate),
        )

    @override
    def _create_partition_pruner(self) -> Optional[FilePruner]:
        if self.partitioning is None or self.partition_predicate is None:
            return None
        return PartitionPredicatePruner(
            self.partitioning,
            self.partition_predicate,
            schema=self.schema,
            keep_unknown=True,
        )

    def read_schema(self) -> pa.Schema:
        """Return schema after column pruning and tensor check.

        Synthesized columns (``path``, ``row_hash``) are appended post-read by
        the file reader, but only for columns listed in ``self.columns`` (see
        ``file_reader.read``'s ``columns_to_synthesize`` filter). When a
        projection has pruned a synthesized column away, advertising it
        here would put the schema out of sync with the actual blocks — so
        only append when no projection is active or when it survives.
        """
        schema = super().read_schema()
        for column in self.synthesized_columns:
            if self.columns is not None and column.name not in self.columns:
                continue
            if schema.get_field_index(column.name) != -1:
                continue
            schema = schema.append(pa.field(column.name, column.type))

        check_for_legacy_tensor_type(schema)
        return schema

    def create_reader(self) -> ParquetFileReader:
        """Create a ParquetFileReader configured for this scanner.

        Returns:
            ParquetFileReader with all pushdowns and adaptive batch sizing.
        """
        return self.reader_class(
            batch_size=self.batch_size,
            columns=list(self.columns) if self.columns is not None else None,
            predicate=combine_predicates(self.predicate, self.partition_predicate),
            limit=self.limit,
            filesystem=self.filesystem,
            partitioning=self.partitioning,
            ignore_prefixes=self.ignore_prefixes,
            target_block_size=self.target_block_size,
            synthesized_columns=self.synthesized_columns,
            schema=self.schema,
            parquet_format_kwargs=dict(self.parquet_format_kwargs),
            min_max_columns=self.min_max_columns,
        )
