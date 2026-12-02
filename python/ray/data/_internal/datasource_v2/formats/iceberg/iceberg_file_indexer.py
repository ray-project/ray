"""``FileIndexer`` that lists an Iceberg table by asking PyIceberg to plan it.

Runs in the ``ListFiles`` task. It plans a ``DataScan`` from the table metadata
and ``FileIO`` the driver loaded, since the catalog's config may exist only on
the driver, and turns the planned ``FileScanTask``s into manifest blocks of up
to ``_FILES_PER_MANIFEST_BLOCK`` rows, one row per data file:

    plan_files() -> FileScanTask per data file -> manifest_from_scan_tasks
                 -> FileManifest blocks -> OnlineBinPacker -> read units

Each row is sized by the columns the read decodes (``projected_columns``, else
the scan's projection, plus the columns its filters use), so a narrow read of a
wide table packs many files per read task. Every Parquet file is sized as its
``record_count`` times the most decoded bytes per row among the footers of up
to 8 of the read's files (``iceberg_footer_sizing``); any other file, or every
file when none was sampled, from Iceberg's per-column sizes. A read of no
columns (``count()``) opens no ``fully_matched`` file, so such a row is sized by
its own bytes, and no footer is sampled.

Planning reads Iceberg metadata only. It prunes on ``read_iceberg``'s
``row_filter`` ANDed with the predicate the scanner accepted, in the planning
form ``iceberg_filter_pushdown`` gives it. Each row is marked ``fully_matched``
when ``iceberg_row_match`` proves every row of the file passes that filter, and
listing stops once those files hold the pushed limit's rows, as Parquet's
footer indexer does. The sampled footers are read once planning is done.

Plain Parquet files are listed by Parquet's footer indexer instead, one row per
row-group run (``iceberg_parquet_route``). They come after the other files.

When the table's REST catalog plans scans on its server, the task rebuilds the
catalog from the properties the driver resolved (``ServerSidePlanning``) and
gives it to the ``DataScan``, so PyIceberg asks the server for the file list
instead of reading the manifests itself, as ``Table.scan`` does on the driver.
The server may leave a file's residual out, so the listing works it out from
the file's partition values, as local planning does.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Any,
    Dict,
    Iterable,
    List,
    Optional,
    Tuple,
    Type,
)

from typing_extensions import override

from ray.data._internal.datasource_v2.formats.iceberg.iceberg_filter_pushdown import (
    split_predicate,
    to_iceberg_filter,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_footer_sizing import (
    IcebergFooterSizing,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_manifest import (
    manifest_from_scan_tasks,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_parquet_route import (
    IcebergParquetRoute,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_row_match import (
    RowMatchCheck,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
    scan_projection,
)
from ray.data._internal.datasource_v2.interfaces.file_indexer import (
    FileIndexer,
    FileInfo,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)
from ray.data.expressions import Operation
from ray.data.util.expression_utils import _combine_predicate_chain

if TYPE_CHECKING:
    from fractions import Fraction

    from pyarrow.fs import FileSystem
    from pyiceberg.catalog.rest import RestCatalog
    from pyiceberg.expressions import BooleanExpression
    from pyiceberg.io import FileIO
    from pyiceberg.schema import Schema
    from pyiceberg.table import DataScan, FileScanTask, Table
    from pyiceberg.table.metadata import TableMetadata
    from pyiceberg.types import IcebergType

    from ray.data._internal.datasource_v2.formats.iceberg.iceberg_filter_pushdown import (  # noqa: E501
        IcebergFilterParts,
    )
    from ray.data._internal.datasource_v2.interfaces.file_pruner import FilePruner
    from ray.data.block import BlockColumn
    from ray.data.datasource.file_based_datasource import FileShuffleConfig
    from ray.data.expressions import Expr

logger = logging.getLogger(__name__)

# Files encoded per manifest block. Big enough that building Arrow arrays once
# per block costs little next to planning, small enough that the packer can emit
# read units while later files are still being encoded. ``OnlineBinPacker``
# still decides the read units.
_FILES_PER_MANIFEST_BLOCK = 1024


@dataclass(frozen=True)
class ServerSidePlanning:
    """What a listing task needs to have the table's REST catalog plan the scan."""

    # The driver's catalog class, so a ``RestCatalog`` subclass plans the same way.
    catalog_class: Type["RestCatalog"]
    catalog_name: str
    # As the driver resolved them, server config included. Not new to the task:
    # ``table.io``'s properties already hold them. Never logged: they carry
    # credentials.
    catalog_properties: Dict[str, Any] = field(repr=False)
    table_identifier: Tuple[str, ...]

    @classmethod
    def for_table(cls, table: "Table") -> Optional["ServerSidePlanning"]:
        """Return how to reach the table's planning server.

        Args:
            table: A table the driver loaded.

        Returns:
            ``None`` unless the table's catalog is a REST catalog whose server
            plans scans and whose config turns that on; then listing plans
            locally.
        """
        from pyiceberg.catalog.rest import RestCatalog

        catalog = table.catalog
        # Older PyIceberg releases can't plan on the server.
        supports_server_side_planning = getattr(
            catalog, "supports_server_side_planning", None
        )
        if (
            not isinstance(catalog, RestCatalog)
            or supports_server_side_planning is None
            or not supports_server_side_planning()
        ):
            return None
        return cls(
            catalog_class=type(catalog),
            catalog_name=catalog.name,
            catalog_properties=dict(catalog.properties),
            table_identifier=table.name(),
        )

    def load_catalog(self) -> "RestCatalog":
        """Rebuild the driver's catalog, which fetches the server's config again.

        Returns:
            The catalog, configured as on the driver.

        Raises:
            RuntimeError: If the catalog can't be loaded where the task runs.
        """
        try:
            return self.catalog_class(self.catalog_name, **self.catalog_properties)
        except Exception as error:
            raise RuntimeError(
                f"The file-listing task couldn't load REST catalog "
                f"{self.catalog_name!r}, which plans scans on its server. Every "
                "node needs the driver's access to it: network, credentials, and "
                "files such as a CA bundle."
            ) from error


class IcebergFileIndexer(FileIndexer):
    """Lists an Iceberg table's data files with ``plan_files()``, one row each."""

    def __init__(
        self,
        *,
        table_metadata: "TableMetadata",
        io: "FileIO",
        scan_kwargs: Dict[str, Any],
        snapshot_id: Optional[int],
        row_filter: "BooleanExpression",
        time_travel: bool = False,
        selected_fields: Tuple[str, ...] = ("*",),
        reads_footers: bool = True,
        server_side_planning: Optional[ServerSidePlanning] = None,
    ):
        self._table_metadata = table_metadata
        self._selected_fields = selected_fields
        self._io = io
        self._scan_kwargs = scan_kwargs
        self._snapshot_id = snapshot_id
        # Whether the caller asked for ``snapshot_id``; see ``scan_projection``.
        self._time_travel = time_travel
        self._row_filter = row_filter
        self._server_side_planning = server_side_planning
        # Whether listing may read Parquet footers, to size files or route them.
        self._reads_footers = reads_footers

    @override
    def list_files(
        self,
        paths: "BlockColumn",
        *,
        filesystem: Optional["FileSystem"],
        pruners: Optional[List["FilePruner"]] = None,
        preserve_order: bool = False,
        predicate: Optional["Expr"] = None,
        limit: Optional[int] = None,
        projected_columns: Optional[List[str]] = None,
        shuffle_config: Optional["FileShuffleConfig"] = None,
        execution_idx: int = 0,
        excluded_read_unit_ids: Optional[AbstractSet[str]] = None,
    ) -> Iterable[FileManifest]:
        """Plan the table and yield the surviving files, one row each.

        ``excluded_read_unit_ids`` are file paths, since a read unit is a whole
        file, or Parquet row-group ids for a routed file. ``predicate`` is the
        scanner's accepted predicate, planned with ``read_iceberg``'s
        ``row_filter``. ``projected_columns`` and the filters' columns size
        each row from ``column_sizes``, or with ``reads_footers`` every Parquet
        file as its rows times the most bytes per row in a few sampled footers.
        ``limit`` stops listing once the ``fully_matched`` rows listed so far
        hold that many rows; ``plan_files()`` still plans the whole table
        first. The other arguments don't apply and are ignored.
        """
        scan, filters_after_read = self._data_scan(predicate)
        decoded = self._decoded_projection(scan, predicate, projected_columns)
        # ``None`` sizes whole files.
        field_ids = None if decoded is None else {f.field_id for f in decoded.fields}
        route = self._route(scan, predicate, projected_columns)
        routed_tasks: List["FileScanTask"] = []
        row_match = RowMatchCheck(
            schema=self._table_metadata.schema(),
            row_filter=scan.row_filter,
            case_sensitive=scan.case_sensitive,
            filters_after_read=filters_after_read,
        )
        planned_on_server = self._planning_server() is not None
        reads_no_columns = projected_columns == []
        tasks: List["FileScanTask"] = []
        matched: List[bool] = []
        matched_rows = 0
        for task in scan.plan_files():
            if planned_on_server:
                task.residual = _residual_from_partition(scan, task)
            if excluded_read_unit_ids and task.file.file_path in excluded_read_unit_ids:
                continue
            if route is not None and route.file_path(task) is not None:
                routed_tasks.append(task)
                continue
            tasks.append(task)
            matched.append(row_match.every_row_matches(task))
            if matched[-1]:
                matched_rows += task.file.record_count
            if limit is not None and matched_rows >= limit:
                # Only exact counts are summed, so the files listed so far
                # hold at least ``limit`` rows.
                routed_tasks = []
                break
        bytes_per_row = self._sampled_bytes_per_row(decoded, tasks)
        for start in range(0, len(tasks), _FILES_PER_MANIFEST_BLOCK):
            end = start + _FILES_PER_MANIFEST_BLOCK
            yield manifest_from_scan_tasks(
                tasks=tasks[start:end],
                projected_field_ids=field_ids,
                sampled_bytes_per_row=bytes_per_row,
                fully_matched=matched[start:end],
                reads_no_columns=reads_no_columns,
            )
        if routed_tasks:
            assert route is not None
            parts = self._split(predicate)
            yield from route.list_files(
                routed_tasks,
                predicate=(
                    None
                    if parts is None
                    else _combine_predicate_chain(parts.scan, Operation.AND)
                ),
                projected_columns=projected_columns,
                # The footer indexer counts its own exact rows only, and none
                # are exact while Ray filters after the read.
                limit=(
                    None
                    if limit is None or filters_after_read
                    else limit - matched_rows
                ),
                excluded_read_unit_ids=excluded_read_unit_ids,
                exact_counts=not filters_after_read,
            )

    def _route(
        self,
        scan: "DataScan",
        predicate: Optional["Expr"],
        projected_columns: Optional[List[str]],
    ) -> Optional["IcebergParquetRoute"]:
        if not self._reads_footers:
            return None
        columns = (
            [
                field.name
                for field in scan_projection(
                    scan, time_travel=self._time_travel
                ).columns
            ]
            if projected_columns is None
            else list(projected_columns)
        )
        if not columns:
            # Zero-column reads (``count()``) stay on ``ArrowScan``.
            return None
        if predicate is not None:
            columns += get_column_references(predicate)
        return IcebergParquetRoute.create(
            table_metadata=self._table_metadata,
            io=self._io,
            row_filter=self._row_filter,
            case_sensitive=scan.case_sensitive,
            columns=sorted(set(columns)),
        )

    def _split(self, predicate: Optional["Expr"]) -> Optional["IcebergFilterParts"]:
        if predicate is None:
            return None
        return split_predicate(
            predicate,
            table_metadata=self._table_metadata,
            case_sensitive=self._scan_kwargs.get("case_sensitive", True),
        )

    def _decoded_projection(
        self,
        scan: "DataScan",
        predicate: Optional["Expr"],
        projected_columns: Optional[List[str]],
    ) -> Optional["Schema"]:
        """The columns the read returns plus those its filters use, which
        ``ArrowScan`` decodes too; ``None`` for ``count()`` or no column."""
        from pyiceberg.expressions.visitors import bind, extract_field_ids
        from pyiceberg.schema import Schema, prune_columns

        if projected_columns == []:
            # ``count()`` sizes whole files: at zero, one task would get them all.
            return None
        projection = scan_projection(scan, time_travel=self._time_travel)
        if projected_columns is not None:
            projection = projection.select(
                *projected_columns, case_sensitive=scan.case_sensitive
            )
        schema = self._table_metadata.schema()
        names = get_column_references(predicate) if predicate is not None else []
        filter_ids = extract_field_ids(
            bind(schema, self._row_filter, case_sensitive=scan.case_sensitive)
        ) | {
            schema.find_field(name, case_sensitive=scan.case_sensitive).field_id
            for name in names
        }
        read_ids = {field.field_id for field in projection.fields}
        extra = [
            field
            for field in prune_columns(schema, filter_ids).fields
            if field.field_id not in read_ids
        ]
        if not extra:
            # No column at all sizes whole files too, as ``count()`` does.
            return projection if projection.fields else None
        return Schema(*projection.fields, *extra, schema_id=projection.schema_id)

    def _sampled_bytes_per_row(
        self, projection: Optional["Schema"], tasks: List["FileScanTask"]
    ) -> Optional["Fraction"]:
        """Decoded bytes per row for every Parquet file, from a few footers."""
        if not self._reads_footers or projection is None:
            # ``count()`` outputs no column, so needs no footer to size it.
            return None
        sizing = IcebergFooterSizing.create(
            table_metadata=self._table_metadata,
            io=self._io,
            projection=projection,
        )
        return None if sizing is None else sizing.sample(tasks)

    @override
    def list_file_infos(
        self,
        paths: "BlockColumn",
        *,
        filesystem: Optional["FileSystem"],
        pruners: Optional[List["FilePruner"]] = None,
        preserve_order: bool = False,
    ) -> Iterable[FileInfo]:
        """Paths and sizes of the table's data files.

        Unused: this only feeds schema sampling, and the schema comes from
        table metadata.
        """
        scan, _ = self._data_scan()
        for task in scan.plan_files():
            yield FileInfo(path=task.file.file_path, size=task.file.file_size_in_bytes)

    def _planning_server(self) -> Optional[ServerSidePlanning]:
        """The REST catalog that plans this scan, if any.

        None without a pinned snapshot: the server would plan whatever is
        current by then, and local planning lists nothing.
        """
        return self._server_side_planning if self._snapshot_id is not None else None

    def _data_scan(self, predicate: Optional["Expr"] = None) -> Tuple["DataScan", bool]:
        """The scan to plan, and whether part of ``predicate`` runs after the read."""
        from pyiceberg.table import DataScan

        row_filter = self._row_filter
        filters_after_read = False
        parts = self._split(predicate)
        if parts is not None:
            schema = self._table_metadata.schema()
            case_sensitive = self._scan_kwargs.get("case_sensitive", True)
            assert not parts.residual, f"the scanner never accepts {parts.residual}"
            row_filter = to_iceberg_filter(
                row_filter, parts.scan, schema=schema, case_sensitive=case_sensitive
            )
            row_filter = to_iceberg_filter(
                row_filter,
                parts.after_read,
                schema=schema,
                case_sensitive=case_sensitive,
                nan_safe=True,
            )
            filters_after_read = bool(parts.after_read)
        # Not ``Table.scan``: the ``Table`` stays on the driver. A ``DataScan``
        # with a catalog that plans on its server asks it for the file list.
        server = self._planning_server()
        planning_kwargs: Dict[str, Any] = {}
        if server is not None:
            planning_kwargs = {
                "catalog": server.load_catalog(),
                "table_identifier": server.table_identifier,
            }
        scan = DataScan(
            table_metadata=self._table_metadata,
            io=self._io,
            row_filter=row_filter,
            selected_fields=self._selected_fields,
            snapshot_id=self._snapshot_id,
            **planning_kwargs,
            **self._scan_kwargs,
        )
        logger.debug(
            "Planning Iceberg scan of %s (snapshot %s, filter %s)",
            self._table_metadata.location,
            self._snapshot_id,
            row_filter,
        )
        return scan, filters_after_read


def _residual_from_partition(
    scan: "DataScan", task: "FileScanTask"
) -> "BooleanExpression":
    """The residual local planning gives ``task``, from its partition values.

    PyIceberg reads a residual the REST server left out as ``AlwaysTrue``,
    which would make ``record_count`` look exact. Falls back to the whole
    filter.
    """
    from pyiceberg.expressions.visitors import residual_evaluator_of
    from pyiceberg.typedef import Record

    schema = scan.table_metadata.schema()
    try:
        spec = scan.table_metadata.specs()[task.file.spec_id]
        fields = spec.partition_type(schema).fields
        if len(task.file.partition) != len(fields):
            return scan.row_filter
        partition = Record(
            *(
                _partition_value(field.field_type, task.file.partition[i])
                for i, field in enumerate(fields)
            )
        )
        return residual_evaluator_of(
            spec=spec,
            expr=scan.row_filter,
            case_sensitive=scan.case_sensitive,
            schema=schema,
        ).residual_for(partition)
    except Exception:
        logger.debug("No residual for %s", task.file.file_path, exc_info=True)
        return scan.row_filter


def _partition_value(field_type: "IcebergType", value: Any) -> Any:
    """A REST partition value as PyIceberg keeps it.

    The REST spec sends dates, times and timestamps as strings; PyIceberg keeps
    them as days and microseconds.
    """
    from datetime import date, datetime, time

    from pyiceberg.conversions import from_json
    from pyiceberg.utils.datetime import (
        date_to_days,
        datetime_to_micros,
        time_to_micros,
    )

    if value is None:
        return None
    value = from_json(field_type, value)
    # A ``datetime`` is also a ``date``, so it goes first.
    if isinstance(value, datetime):
        return datetime_to_micros(value)
    if isinstance(value, date):
        return date_to_days(value)
    if isinstance(value, time):
        return time_to_micros(value)
    return value
