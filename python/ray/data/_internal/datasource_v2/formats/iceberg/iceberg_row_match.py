"""Decides at listing time whether every row of a data file passes the filter.

When it does, the file's ``record_count`` is its exact row count after the
filter, so the listing marks the file's chunk ``fully_matched`` and
``count()`` takes the count without decoding the file. A file with delete files
is never ``fully_matched``. The listing sets its task's ``residual`` to
``AlwaysTrue`` instead, and the reader's ``count()`` subtracts the deletes.

A file qualifies in one of two ways:

- ``count_matching_rows`` proves the Ray predicate from the file's column
  bounds and null and NaN counts. Not when ``read_iceberg``'s ``row_filter``
  filters too, since it isn't a Ray expression.
- its residual is ``AlwaysTrue``: the partition values alone satisfy the
  filter. Not when part of the filter runs after the read, nor when
  ``row_filter`` filters and a partition value is null: Iceberg plans
  ``null != 3`` as true, but PyArrow drops the row.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence

import pyarrow as pa

from ray.data._internal.datasource_v2.common.column_statistics import (
    ColumnStatistics,
    count_matching_rows,
)
from ray.data._internal.planner.plan_expression.expression_visitors import (
    get_column_references,
)

if TYPE_CHECKING:
    from pyiceberg.expressions import BooleanExpression
    from pyiceberg.manifest import DataFile
    from pyiceberg.table import DataScan, FileScanTask
    from pyiceberg.types import NestedField

    from ray.data.expressions import Expr

logger = logging.getLogger(__name__)


def every_row_matches(
    *,
    tasks: Sequence["FileScanTask"],
    scan: "DataScan",
    row_filter: "BooleanExpression",
    predicate: Optional["Expr"],
    filters_after_read: bool,
) -> List[bool]:
    """Whether every row of each task's file, deleted or not, passes the filter.

    Args:
        tasks: The tasks ``scan`` planned for ``row_filter`` and ``predicate``.
        scan: The planned scan.
        row_filter: ``read_iceberg``'s own filter.
        predicate: The Ray predicate, if any.
        filters_after_read: Whether part of ``predicate`` runs after the read.

    Returns:
        A flag per task, in order.
    """
    from pyiceberg.expressions import AlwaysTrue

    counts: List[Optional[int]] = [None] * len(tasks)
    only_ray_filters = isinstance(row_filter, AlwaysTrue)
    if only_ray_filters and predicate is not None:
        try:
            counts = _matching_rows(
                files=[task.file for task in tasks], scan=scan, predicate=predicate
            )
        except Exception:
            # ``count()`` opens the files instead.
            logger.debug("Can't check %s from statistics", predicate, exc_info=True)

    def partition_proves(task: "FileScanTask") -> bool:
        """Whether the partition values alone satisfy the filter."""
        return (
            not filters_after_read
            and isinstance(task.residual, AlwaysTrue)
            # A Ray ``x != 3`` is planned with ``& is_not_null(x)``.
            and (only_ray_filters or None not in task.file.partition)
        )

    return [
        # Old Avro imports have a count of -1.
        task.file.record_count >= 0
        and (count == task.file.record_count or partition_proves(task))
        for task, count in zip(tasks, counts)
    ]


def _matching_rows(
    files: List["DataFile"], scan: "DataScan", predicate: "Expr"
) -> List[Optional[int]]:
    """How many rows of each file ``predicate`` keeps, ``None`` if unknown."""
    table = scan.table_metadata.schema().as_struct()
    columns = {}
    for name in get_column_references(predicate):
        # ``None`` for a field inside a struct or list, which stays undecided.
        field = table.field_by_name(name, case_sensitive=scan.case_sensitive)
        if field is not None:
            columns[name] = _column_statistics(field=field, files=files)
    num_rows = pa.array([file.record_count for file in files], pa.int64())
    return count_matching_rows(
        predicate=predicate, columns=columns, num_rows=num_rows
    ).to_pylist()


def _column_statistics(
    field: "NestedField", files: List["DataFile"]
) -> ColumnStatistics:
    """``field``'s bounds and null and NaN counts in each of ``files``."""
    from pyiceberg.conversions import from_bytes
    from pyiceberg.io.pyarrow import schema_to_pyarrow
    from pyiceberg.types import FixedType, UUIDType

    def of_field(by_id: Optional[Dict[int, Any]]) -> Any:
        """``field``'s entry in one of a file's statistics, ``None`` if missing."""
        return (by_id or {}).get(field.field_id)

    def decode(bound: Optional[bytes]) -> Any:
        """The value of ``bound``, ``None`` if missing or unreadable."""
        try:
            return None if bound is None else from_bytes(field.field_type, bound)
        except Exception:
            # Written before a type promotion, such as int to long.
            return None

    arrow_type = schema_to_pyarrow(field.field_type)
    if isinstance(field.field_type, (FixedType, UUIDType)):
        # Writers cut a ``fixed[20]``'s bounds to 16 bytes, and PyArrow can't
        # compare its uuid type.
        arrow_type = pa.binary()
    return ColumnStatistics(
        lows=pa.array([decode(of_field(f.lower_bounds)) for f in files], arrow_type),
        highs=pa.array([decode(of_field(f.upper_bounds)) for f in files], arrow_type),
        null_counts=pa.array(
            [of_field(f.null_value_counts) for f in files], pa.int64()
        ),
        nan_counts=pa.array([of_field(f.nan_value_counts) for f in files], pa.int64()),
    )
