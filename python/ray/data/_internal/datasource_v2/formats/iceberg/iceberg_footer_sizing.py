"""Sizes an Iceberg read's Parquet files from a few sampled footers.

Iceberg's manifests record each column's compressed bytes on disk
(``column_sizes``), and ``_estimate_inmemory_file_size`` multiplies them by a
fixed 5. That can be far off: a string column of repeated text decodes to over
100 times its compressed bytes. Ray's Parquet decoded-size estimator reads a
file's decoded bytes from its footer, so a read reads the footers of up to
``_SAMPLED_FOOTERS`` of its files, spread over the plan, and sizes every
Parquet file as its own ``record_count`` times the most decoded bytes per row
among them:

    plan_files() -> FileScanTasks -> FooterReader on up to 8 of them, in the
        listing task (each file's decoded bytes per row)
        -> the largest x each file's record_count -> FileChunk.size_bytes
        -> OnlineBinPacker (bins of ~128 MiB decoded)

Listing reads a fixed number of footers however large the table is. A file
whose rows are wider than every sampled file's is undersized.

A read is sampled when the table's ``FileIO`` is ``PyArrowFileIO``, it reads at
least one column, the table has no name mapping (its files may lack field
ids), and no schema the table has had named a field nested in a column the
read uses differently. The footer reader finds each top-level column by its
field id, so a file written before a rename can be sampled; nested fields it
finds by name. A file can be sampled when it is Parquet and lives on the
filesystem of the table's location. Without a sample, a Parquet file keeps the
``column_sizes`` estimate, as any other file does.

The size is for what ``ArrowScan`` returns: the read schema is the projected
Iceberg schema as Arrow types, which every batch is cast to. Delete files are
not sized.
"""

from __future__ import annotations

from fractions import Fraction
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
)

from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo

if TYPE_CHECKING:
    import pyarrow as pa
    from pyarrow.fs import FileSystem
    from pyiceberg.io import FileIO
    from pyiceberg.manifest import DataFile
    from pyiceberg.schema import Schema
    from pyiceberg.table import FileScanTask
    from pyiceberg.table.metadata import TableMetadata

# How many of a read's Parquet files have their footers read.
_SAMPLED_FOOTERS = 8


class IcebergFooterSizing:
    """Which of a read's files can be sampled, and how."""

    def __init__(
        self,
        *,
        filesystem: "FileSystem",
        scheme: str,
        netloc: str,
        io_properties: Dict[str, Any],
        read_schema: "pa.Schema",
        column_field_ids: Mapping[str, int],
    ):
        self._filesystem = filesystem
        self._scheme = scheme
        self._netloc = netloc
        # Give a scheme-less path the ``FileIO``'s default scheme, as its reads do.
        self._io_properties = io_properties
        self._read_schema = read_schema
        self._column_field_ids = dict(column_field_ids)

    @classmethod
    def create(
        cls,
        *,
        table_metadata: "TableMetadata",
        io: "FileIO",
        projection: "Schema",
    ) -> Optional["IcebergFooterSizing"]:
        """The sizing for one read, or ``None`` when no file can be sampled.

        Args:
            table_metadata: The table's metadata.
            io: The table's ``FileIO``.
            projection: The Iceberg schema of the columns the read returns.

        Returns:
            The sizing, or ``None``.
        """
        from pyiceberg.io.pyarrow import PyArrowFileIO, schema_to_pyarrow

        if (
            not isinstance(io, PyArrowFileIO)
            or len(projection.fields) == 0
            or table_metadata.name_mapping() is not None
        ):
            return None
        if not _nested_names_stable(
            table_metadata, {field.field_id for field in projection.fields}
        ):
            return None
        scheme, netloc, _ = PyArrowFileIO.parse_location(
            table_metadata.location, io.properties
        )
        return cls(
            filesystem=io.fs_by_scheme(scheme, netloc),
            scheme=scheme,
            netloc=netloc,
            io_properties=io.properties,
            read_schema=schema_to_pyarrow(projection, include_field_ids=False),
            column_field_ids={
                field.name: field.field_id for field in projection.fields
            },
        )

    def file_path(self, task: "FileScanTask") -> Optional[str]:
        """``task``'s path on the sizing's filesystem, or ``None`` if it can't go."""
        from pyiceberg.io.pyarrow import PyArrowFileIO
        from pyiceberg.manifest import FileFormat

        if task.file.file_format != FileFormat.PARQUET:
            return None
        scheme, netloc, path = PyArrowFileIO.parse_location(
            task.file.file_path, self._io_properties
        )
        if (scheme, netloc) != (self._scheme, self._netloc):
            return None
        return path

    def sample(self, tasks: Sequence["FileScanTask"]) -> Optional[Fraction]:
        """Read a few of ``tasks``' footers.

        Args:
            tasks: The read's planned scan tasks.

        Returns:
            The most decoded bytes per row among up to ``_SAMPLED_FOOTERS``
            files spread over ``tasks``, or ``None`` if none could be sampled.
        """
        from ray.data._internal.datasource_v2.formats.parquet.footer_reader import (
            FooterReader,
        )

        files: Dict[str, "DataFile"] = {}
        for task in tasks:
            path = self.file_path(task)
            if path is not None:
                files.setdefault(path, task.file)
        paths = list(files)
        count = min(len(paths), _SAMPLED_FOOTERS)
        sampled = [paths[i * len(paths) // count] for i in range(count)]
        # In this process: a few footers don't pay for an actor pool.
        reader = FooterReader(
            self._filesystem,
            io_concurrency=_SAMPLED_FOOTERS,
            projected_cols=list(self._read_schema.names),
            read_schema=self._read_schema,
            column_field_ids=self._column_field_ids,
        )
        # Exact, so the widest sampled file is sized at exactly its decoded bytes.
        bytes_per_row: List[Fraction] = []
        try:
            # ``@ray.method`` types the plain call as an actor method.
            # pyrefly: ignore[not-callable]
            for chunked_files in reader.read_footers(
                [FileInfo(path=p, size=files[p].file_size_in_bytes) for p in sampled],
                result_batch_size=_SAMPLED_FOOTERS,
            ):
                for chunked in chunked_files:
                    rows = sum(run.num_rows for run in chunked.row_groups)
                    if rows > 0:
                        size = sum(run.size_bytes for run in chunked.row_groups)
                        bytes_per_row.append(Fraction(size, rows))
        finally:
            reader.pool.shutdown()
        return max(bytes_per_row) if bytes_per_row else None


def _nested_names_stable(table_metadata: "TableMetadata", field_ids: Set[int]) -> bool:
    """Whether every schema the table has had names the fields nested in the
    top-level columns ``field_ids`` alike."""
    from pyiceberg.schema import index_by_id, index_name_by_id

    paths: Dict[int, str] = {}
    owners: Dict[Tuple[int, str], int] = {}
    for schema in table_metadata.schemas:
        # Built once per schema, and only if a column read has nested fields.
        names: Optional[Dict[int, str]] = None
        for column in schema.columns:
            if column.field_id not in field_ids:
                continue
            for nested_id in index_by_id(column.field_type):
                if names is None:
                    names = index_name_by_id(schema)
                # The path below the column, whose own name the footer reader ignores.
                path = names[nested_id][len(column.name) + 1 :]
                if paths.setdefault(nested_id, path) != path:
                    return False
                if owners.setdefault((column.field_id, path), nested_id) != nested_id:
                    return False
    return True
