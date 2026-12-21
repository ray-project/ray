"""``Scanner`` for Iceberg tables: the read state every read task gets.

``IcebergScanner`` is a frozen dataclass that travels to the read tasks. It
holds what PyIceberg's ``ArrowScan`` needs (table metadata, ``FileIO``,
projected schema, row filter) and creates one ``IcebergFileReader`` per task.

It takes column pruning, the limit and filters: pruned columns are reprojected
in the order asked for, the limit is handed to the reader, and a filter is
split at its ``&`` (``iceberg_filter_pushdown.split_predicate``). Parts Iceberg
can evaluate go into ``ArrowScan``'s row filter; float parts whose NaN rows
PyArrow's statistics could drop are applied by the reader after the read, so
their columns are read too; the rest stay in a ``Filter`` above the read.

With no filter or limit, it reports the pinned snapshot's row count from the
snapshot summary, so ``count()`` runs no task, and takes a global ``min()`` or
``max()`` of columns whose bounds are exact, which the reader answers per file
from the manifest (``IcebergFileReader``).
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, List, Optional, Tuple

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.pushdown_utils import combine_predicates
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_reader import (
    IcebergFileReader,
    exact_bound_size,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_filter_pushdown import (
    split_predicate,
    to_iceberg_filter,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
    _get_empty_projection_schema,
    filter_fields,
    with_fields,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.pushdown import (
    SupportsColumnPruning,
    SupportsFilterPushdown,
    SupportsLimitPushdown,
    SupportsMinMaxPushdown,
)
from ray.data._internal.datasource_v2.interfaces.scanner import Scanner
from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
    SupportsGeneratedIds,
    SynthesizedColumn,
)
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data.expressions import Expr, Operation
from ray.data.util.expression_utils import _combine_predicate_chain
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyiceberg.expressions import BooleanExpression
    from pyiceberg.io import FileIO
    from pyiceberg.schema import Schema
    from pyiceberg.table.metadata import TableMetadata


@DeveloperAPI
@dataclass(frozen=True)
class IcebergScanner(
    Scanner[FileManifest],
    SupportsFilterPushdown,
    SupportsColumnPruning,
    SupportsLimitPushdown,
    SupportsMinMaxPushdown,
    SupportsGeneratedIds,
):
    """What every read task needs to decode an Iceberg table's files.

    ``columns`` and ``limit`` come from the pushdown mixins.
    """

    # Arrow form of ``projected_schema``, before any column pruning.
    schema: pa.Schema
    projected_schema: "Schema"
    table_metadata: "TableMetadata"
    io: "FileIO"
    # ``read_iceberg``'s parsed ``row_filter`` argument.
    row_filter: "BooleanExpression"
    case_sensitive: bool = True
    # The accepted Ray predicate: ``scan`` and ``after_read`` parts only.
    predicate: Optional[Expr] = None
    # Rows in the pinned snapshot, from its summary; ``None`` if it doesn't say.
    snapshot_row_count: Optional[int] = None
    # Columns whose min and max the reader may answer from file bounds.
    min_max_columns: Tuple[str, ...] = ()
    # Columns the reader appends to every batch instead of reading them: the
    # generated ID column of a checkpointed job.
    synthesized_columns: Tuple[SynthesizedColumn, ...] = ()
    # The snapshot the read lists, and whether the caller chose it.
    snapshot_id: Optional[int] = None
    snapshot_pinned_by_caller: bool = False

    def _wanted_synthesized_columns(self) -> Tuple[SynthesizedColumn, ...]:
        """The synthesized columns a projection kept."""
        if self.columns is None:
            return self.synthesized_columns
        return tuple(c for c in self.synthesized_columns if c.name in self.columns)

    def _pruned_schema(self) -> "Schema":
        from pyiceberg.schema import Schema

        if self.columns is None:
            return self.projected_schema
        # No file holds a synthesized column.
        synthesized = {column.name for column in self.synthesized_columns}
        columns = [name for name in self.columns if name not in synthesized]
        pruned = self.projected_schema.select(
            *columns, case_sensitive=self.case_sensitive
        )
        # Keep the requested order; ``Schema.select`` uses schema order.
        return Schema(
            *(
                pruned.find_field(name, case_sensitive=self.case_sensitive)
                for name in columns
            ),
            schema_id=pruned.schema_id,
        )

    def read_schema(self) -> pa.Schema:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        if self.columns is None:
            return self.schema
        # The schema the reader projects to, so the column order matches. It
        # appends the synthesized columns last.
        schema = schema_to_pyarrow(self._pruned_schema(), include_field_ids=False)
        for column in self._wanted_synthesized_columns():
            schema = schema.append(pa.field(column.name, column.type))
        return schema

    @override
    def check_generated_id_resume(self) -> None:
        """Require the caller to name the snapshot to read.

        A generated ID counts a row's place among the rows read from its data
        file. A later snapshot can delete rows of a file without rewriting it,
        which moves every row after them, so a job resumed on that snapshot
        would skip rows it never wrote.
        """
        # Lazy import: ``ray.data.checkpoint`` imports ``ray.data.context``.
        from ray.data.checkpoint.interfaces import InvalidCheckpointingConfig

        if self.snapshot_pinned_by_caller or self.snapshot_id is None:
            return
        raise InvalidCheckpointingConfig(
            "`generated_id_column` needs `read_iceberg` to name the snapshot it "
            "reads. Without one a resumed job reads the snapshot that is latest "
            "then, and rows deleted in between change the IDs of the rows after "
            "them in the same data file. To read the current snapshot, pass "
            f"`snapshot_id={self.snapshot_id}` to `read_iceberg`."
        )

    @override
    def exact_row_count(self) -> Optional[int]:
        """The snapshot's row count, when no filter or limit is set.

        The summary counts the whole snapshot, so any filter declines it, even
        one Iceberg answers per file.
        """
        if not self._reads_every_row():
            return None
        return self.snapshot_row_count

    def _reads_every_row(self) -> bool:
        from pyiceberg.expressions import AlwaysTrue

        return (
            self.limit is None
            and self.predicate is None
            and isinstance(self.row_filter, AlwaysTrue)
        )

    @override
    def push_min_max(self, columns: List[str]) -> Optional["IcebergScanner"]:
        if self.min_max_columns == tuple(columns):
            return self
        # Bounds cover every row of a file only when nothing drops rows.
        if not self._reads_every_row():
            return None
        fields = {field.name: field for field in self.projected_schema.fields}
        for column in columns:
            if (
                column not in fields
                or exact_bound_size(field_type=fields[column].field_type) is None
            ):
                return None
        return replace(
            self.prune_columns(columns=columns), min_max_columns=tuple(columns)
        )

    @override
    def push_filters(self, predicate: Expr) -> Tuple["IcebergScanner", Optional[Expr]]:
        parts = split_predicate(
            predicate,
            table_metadata=self.table_metadata,
            case_sensitive=self.case_sensitive,
        )
        accepted = _combine_predicate_chain(
            parts.scan + parts.after_read, Operation.AND
        )
        residual = _combine_predicate_chain(parts.residual, Operation.AND)
        if accepted is None:
            return self, residual
        pushed = combine_predicates(self.predicate, accepted)
        return replace(self, predicate=pushed), residual

    @override
    def pushed_predicate(self) -> Optional[Expr]:
        return self.predicate

    def create_reader(self) -> IcebergFileReader:
        pruned = self._pruned_schema()
        output_columns = [field.name for field in pruned.fields]
        schema = self.table_metadata.schema()
        row_filter = self.row_filter
        after_read = None
        if self.predicate is not None:
            parts = split_predicate(
                self.predicate,
                table_metadata=self.table_metadata,
                case_sensitive=self.case_sensitive,
            )
            row_filter = to_iceberg_filter(
                self.row_filter,
                parts.scan,
                schema=schema,
                case_sensitive=self.case_sensitive,
            )
            after_read = _combine_predicate_chain(parts.after_read, Operation.AND)
        # PyIceberg fills a column a file lacks from the file's partition only
        # when it is projected, so read the row filter's columns too.
        read_schema = with_fields(
            pruned,
            filter_fields(schema, row_filter, case_sensitive=self.case_sensitive),
        )
        if after_read is not None:
            # Read the columns the after-read filter needs too.
            read_schema = with_fields(
                read_schema,
                [
                    schema.find_field(name, case_sensitive=self.case_sensitive)
                    for name in get_column_references(after_read)
                ],
            )
        # The reader drops columns read only for a filter.
        drop_filter_columns = read_schema is not pruned
        # PyIceberg returns zero rows for an empty projection (``count()``), so
        # project V1's stub field: no file has it, so it reads as one null per row.
        synthesized_columns = self._wanted_synthesized_columns()
        row_count_only = not output_columns and not synthesized_columns
        if len(read_schema.fields) == 0:
            read_schema = _get_empty_projection_schema()
            # Only synthesized columns are wanted, so drop the stub field.
            drop_filter_columns = drop_filter_columns or not row_count_only
        return IcebergFileReader(
            table_metadata=self.table_metadata,
            io=self.io,
            projected_schema=read_schema,
            row_filter=row_filter,
            case_sensitive=self.case_sensitive,
            limit=self.limit,
            drop_all_columns=row_count_only,
            after_read_filter=after_read,
            output_columns=output_columns if drop_filter_columns else None,
            # A filter or limit pushed after the min/max would leave rows the
            # bounds still count.
            min_max_from_bounds=bool(self.min_max_columns) and self._reads_every_row(),
            synthesized_columns=synthesized_columns,
        )
