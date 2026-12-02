from dataclasses import dataclass, field, replace
from typing import Any, ClassVar, Dict, List, Optional, Tuple, Type

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.arrow_file_scanner import ArrowFileScanner
from ray.data._internal.datasource_v2.common.file_pruners import (
    PartitionPredicatePruner,
)
from ray.data._internal.datasource_v2.common.pushdown_utils import (
    append_unique_predicate,
    combine_predicates,
    float_column_names,
    has_column_arithmetic,
    is_statistics_safe,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_file_reader import (
    ParquetFileReader,
)
from ray.data._internal.datasource_v2.formats.parquet.parquet_utils import (
    check_for_legacy_tensor_type,
)
from ray.data._internal.datasource_v2.interfaces.file_pruner import FilePruner
from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
    SynthesizedColumn,
)
from ray.data.expressions import Expr, Operation
from ray.data.util.expression_utils import (
    _combine_predicate_chain,
    _flatten_predicate_chain,
)
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class ParquetScanner(ArrowFileScanner):
    """Parquet-specific scanner implementation.

    Inherits filter pushdown, column pruning, limit pushdown, and file
    shuffle from ArrowFileScanner. Partition pruning retains files whose
    path cannot determine the predicate. Reader creation keeps that predicate
    for row filtering, alongside adaptive batch sizing and the Parquet-only
    legacy-tensor-type schema check.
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
    # Conjuncts listing prunes row groups by but the reader doesn't apply; a
    # ``Filter`` above the read does.
    prune_predicate: Optional[Expr] = None
    # The reader ``create_reader`` builds; a format whose files are Parquet
    # can substitute a subclass.
    reader_class: ClassVar[Type[ParquetFileReader]] = ParquetFileReader

    @override
    def push_filters(self, predicate: Expr) -> Tuple[ArrowFileScanner, Optional[Expr]]:
        # Filters PyArrow would evaluate differently from Ray run after the read.
        safe: List[Expr] = []
        unsafe: List[Expr] = []
        float_columns = float_column_names(self.schema)
        for conjunct in _flatten_predicate_chain(predicate, Operation.AND):
            if is_statistics_safe(
                predicate=conjunct, float_columns=float_columns
            ) and not has_column_arithmetic(expr=conjunct):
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
    def push_prune_predicate(self, predicate: Expr) -> "ParquetScanner":
        # Keep what ``push_filters`` would accept, so pruning gets its checks.
        accepted = (
            replace(self, predicate=None).push_filters(predicate=predicate)[0].predicate
        )
        if accepted is None:
            return self
        conjuncts = (
            list(_flatten_predicate_chain(self.prune_predicate, Operation.AND))
            if self.prune_predicate is not None
            else []
        )
        count = len(conjuncts)
        for conjunct in _flatten_predicate_chain(accepted, Operation.AND):
            append_unique_predicate(conjuncts, conjunct)
        if len(conjuncts) == count:
            return self
        return replace(
            self, prune_predicate=_combine_predicate_chain(conjuncts, Operation.AND)
        )

    @override
    def pushed_prune_predicate(self) -> Optional[Expr]:
        return self.prune_predicate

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
        )
