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
snapshot summary, so ``count()`` runs no task.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, List, Optional, Tuple

import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.pushdown_utils import combine_predicates
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_file_reader import (
    IcebergFileReader,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_filter_pushdown import (
    split_predicate,
    to_iceberg_filter,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
    _get_empty_projection_schema,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.pushdown import (
    SupportsColumnPruning,
    SupportsFilterPushdown,
    SupportsLimitPushdown,
)
from ray.data._internal.datasource_v2.interfaces.scanner import Scanner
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
    from pyiceberg.types import NestedField


@DeveloperAPI
@dataclass(frozen=True)
class IcebergScanner(
    Scanner[FileManifest],
    SupportsFilterPushdown,
    SupportsColumnPruning,
    SupportsLimitPushdown,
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

    def _pruned_schema(self) -> "Schema":
        from pyiceberg.schema import Schema

        if self.columns is None:
            return self.projected_schema
        pruned = self.projected_schema.select(
            *self.columns, case_sensitive=self.case_sensitive
        )
        # Keep the requested order; ``Schema.select`` uses schema order.
        return Schema(
            *(
                pruned.find_field(name, case_sensitive=self.case_sensitive)
                for name in self.columns
            ),
            schema_id=pruned.schema_id,
        )

    def read_schema(self) -> pa.Schema:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        if self.columns is None:
            return self.schema
        # The schema the reader projects to, so the column order matches.
        return schema_to_pyarrow(self._pruned_schema(), include_field_ids=False)

    @override
    def exact_row_count(self) -> Optional[int]:
        """The snapshot's row count, when no filter or limit is set.

        The summary counts the whole snapshot, so any filter declines it, even
        one Iceberg answers per file.
        """
        from pyiceberg.expressions import AlwaysTrue

        if (
            self.limit is not None
            or self.predicate is not None
            or not isinstance(self.row_filter, AlwaysTrue)
        ):
            return None
        return self.snapshot_row_count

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
        row_filter = self.row_filter
        after_read = None
        scan_predicate = None
        if self.predicate is not None:
            schema = self.table_metadata.schema()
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
            scan_predicate = _combine_predicate_chain(parts.scan, Operation.AND)
        # PyIceberg fills a column a file lacks from the file's partition only
        # when it is projected, so read the row filter's columns too.
        read_schema = self._with_fields(pruned, self._filter_fields(row_filter))
        if after_read is not None:
            # Read the columns the after-read filter needs too.
            read_schema = self._with_fields(
                read_schema,
                [
                    self.projected_schema.find_field(
                        name, case_sensitive=self.case_sensitive
                    )
                    for name in get_column_references(after_read)
                ],
            )
        # The reader drops columns read only for a filter.
        drop_filter_columns = read_schema is not pruned
        # PyIceberg returns zero rows for an empty projection (``count()``), so
        # project V1's stub field: no file has it, so it reads as one null per row.
        row_count_only = not output_columns
        if len(read_schema.fields) == 0:
            read_schema = _get_empty_projection_schema()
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
            scan_predicate=scan_predicate,
        )

    def _filter_fields(self, row_filter: "BooleanExpression") -> List["NestedField"]:
        from pyiceberg.expressions.visitors import bind, extract_field_ids
        from pyiceberg.schema import prune_columns

        schema = self.table_metadata.schema()
        bound = bind(schema, row_filter, case_sensitive=self.case_sensitive)
        return list(prune_columns(schema, extract_field_ids(bound)).fields)

    def _with_fields(self, schema: "Schema", fields: List["NestedField"]) -> "Schema":
        from pyiceberg.schema import Schema

        have = {field.field_id for field in schema.fields}
        extra = {f.field_id: f for f in fields if f.field_id not in have}
        if not extra:
            return schema
        return Schema(*schema.fields, *extra.values(), schema_id=schema.schema_id)
