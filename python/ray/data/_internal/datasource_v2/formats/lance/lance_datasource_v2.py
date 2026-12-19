"""Single-table Lance reads with explicit columns and native SQL filters.

No optimizer column, predicate, partition or limit pushdown is advertised.
"""

import os
from dataclasses import dataclass, field
from hashlib import sha256
from typing import TYPE_CHECKING, Dict, Iterator, List, Optional, Union
from urllib.parse import urlsplit

import pyarrow as pa

from ray._common.retry import call_with_retry
from ray._common.utils import add_exception_note
from ray.data._internal.datasource_v2.formats.lance.lance_file_indexer import (
    LanceFileIndexer,
    LanceFragmentPartitioner,
    LanceSnapshot,
    estimate_row_width,
)
from ray.data._internal.datasource_v2.interfaces.datasource_v2 import (
    DatasourceCategory,
    DataSourceWithMetadata,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.file_partitioner import PartitionHints
from ray.data._internal.datasource_v2.interfaces.reader import Reader
from ray.data._internal.datasource_v2.interfaces.scanner import Scanner
from ray.data._internal.object_extensions.arrow import raise_on_pickle_object_columns
from ray.data._internal.untrusted_unpickling import forbid_untrusted_unpickling
from ray.data._internal.util import _check_import
from ray.data.context import DataContext

if TYPE_CHECKING:
    from lance import LanceDataset


class LanceDatasourceV2(DataSourceWithMetadata[FileManifest]):
    """Pin the schema and version together, leaving enumeration to ListFiles."""

    def __init__(
        self,
        uri: Union[str, os.PathLike],
        *,
        version: Optional[int] = None,
        columns: Optional[List[str]] = None,
        filter: Optional[str] = None,
        batch_size: Optional[int] = None,
        storage_options: Optional[Dict[str, str]] = None,
    ):
        super().__init__(name="LanceV2", category=DatasourceCategory.DATA_LAKE)
        _check_import(self, module="lance", package="pylance")
        import lance

        # The worker may have a different cwd or home directory containing a
        # different table at the same path (even at the same version and
        # fragment IDs). Expand "~" here, as Lance would, before abspath.
        uri = os.fspath(uri)
        if os.path.splitdrive(uri)[0] or not urlsplit(uri).scheme:
            uri = os.path.abspath(os.path.expanduser(uri))
        if batch_size is not None and batch_size <= 0:
            raise ValueError("Lance batch_size must be positive")
        if filter is not None and not isinstance(filter, str):
            raise TypeError("Lance V2 requires a SQL string filter")
        with forbid_untrusted_unpickling():
            dataset = lance.dataset(
                uri, version=version, storage_options=storage_options
            )
            schema = dataset.schema
            if version is not None and dataset.version != version:
                raise ValueError(
                    f"Expected Lance version {version}, got {dataset.version}"
                )
            self._snapshot = LanceSnapshot(
                uri=dataset.uri,
                version=dataset.version,
                storage_options=tuple((storage_options or {}).items()),
                label=f"lance://{sha256(dataset.uri.encode()).hexdigest()}/v{dataset.version}",
            )
        if columns is not None and not isinstance(columns, list):
            raise TypeError("Lance columns must be a list of field names")
        names = schema.names if columns is None else columns
        if (
            not names
            or len(names) != len(set(names))
            or len(schema.names) != len(set(schema.names))
        ):
            raise ValueError("Lance requires non-empty, unique column names")
        for name in names:
            if not isinstance(name, str) or not name or "." in name:
                raise ValueError("Lance requires top-level column names")
            if schema.get_field_index(name) == -1:
                raise ValueError(f"Unknown Lance column {name!r}")
        # Pin what a scan returns rather than the stored types. By default,
        # Lance reads blob columns, including blob fields nested in structs,
        # as position and size descriptors. The filter doesn't change the
        # output fields.
        self._schema = dataset.scanner(columns=names).projected_schema
        if self._schema.names != names:
            raise ValueError(
                f"Expected Lance columns {names}, got {self._schema.names}"
            )
        # Native SQL can reference columns outside the explicit projection.
        self._row_width = estimate_row_width(
            schema if filter is not None else self._schema
        )
        self._filter = filter
        self._batch_size = batch_size

    @property
    def paths(self) -> List[str]:
        return [self._snapshot.label]

    def _get_file_indexer(self) -> LanceFileIndexer:
        return LanceFileIndexer(self._snapshot, self._row_width)

    def get_file_partitioner(
        self, *, hints: Optional[PartitionHints] = None
    ) -> Optional[LanceFragmentPartitioner]:
        if hints is None:
            return None
        return LanceFragmentPartitioner(hints)

    def infer_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        return self._schema

    def create_scanner(
        self, schema: pa.Schema, filesystem=None, **options
    ) -> "LanceScanner":
        return LanceScanner(self._snapshot, schema, self._filter, self._batch_size)


@dataclass(frozen=True)
class LanceScanner(Scanner[FileManifest]):
    """Explicit projection and SQL only. No column, filter, partition or limit pushdown."""

    snapshot: LanceSnapshot
    schema: pa.Schema
    filter: Optional[str] = field(repr=False)
    batch_size: Optional[int]

    def read_schema(self) -> pa.Schema:
        return self.schema

    def create_reader(self) -> "LanceReader":
        return LanceReader(self)


def _projection_indices(actual: pa.Schema, expected: pa.Schema) -> Optional[List[int]]:
    """Validate the shared schema once per native reader and plan any reordering."""
    if actual.equals(expected, check_metadata=True):
        return None
    indices = []
    for expected_field in expected:
        index = actual.get_field_index(expected_field.name)
        if index < 0 or not expected_field.equals(
            actual.field(index), check_metadata=True
        ):
            raise ValueError(f"Unexpected Lance field {expected_field.name!r}")
        indices.append(index)
    if actual.metadata != expected.metadata:
        raise ValueError("Unexpected Lance schema metadata")
    return indices


class LanceReader(Reader[FileManifest]):
    """Resolve a complete group against the same version before yielding any rows."""

    def __init__(self, scanner: LanceScanner):
        self._scanner = scanner
        self._dataset: Optional["LanceDataset"] = None

    def _scan(self, fragments) -> Iterator[pa.Table]:
        spec = self._scanner
        schema = spec.schema
        try:
            assert self._dataset is not None
            scanner = self._dataset.scanner(
                fragments=fragments,
                columns=schema.names,
                filter=spec.filter,
                batch_size=spec.batch_size,
            )
            reader = scanner.to_reader()
            indices = _projection_indices(reader.schema, schema)
            for batch in reader:
                table = pa.Table.from_batches([batch])
                raise_on_pickle_object_columns(table)
                if indices is not None:
                    table = table.select(indices)
                yield table
        except Exception as exc:
            ids = [f.metadata.id for f in fragments]
            add_exception_note(
                exc, f"Reading Lance version {spec.snapshot.version}, fragments {ids}"
            )
            raise

    def _read_group(self, ids: List[int], sequential: bool) -> Iterator[pa.Table]:
        snapshot = self._scanner.snapshot
        if self._dataset is None:
            self._dataset = snapshot.open()
        fragments = []
        for fid in ids:
            fragment = self._dataset.get_fragment(fid)
            if fragment is None or fragment.metadata.id != fid:
                raise ValueError(
                    f"Missing Lance fragment {fid} in version {snapshot.version}"
                )
            fragments.append(fragment)
        if sequential:
            for fragment in fragments:
                yield from self._scan([fragment])
        else:
            yield from self._scan(fragments)

    def read(self, input_split: FileManifest) -> Iterator[pa.Table]:
        if not len(input_split):
            return
        extra = input_split.extra_columns
        if extra is None or not {"fragment_id", "decoded_bytes"} <= set(
            extra.column_names
        ):
            raise ValueError(
                "Expected Lance fragment IDs and sizing information in the manifest"
            )
        ids = extra["fragment_id"].to_pylist()
        for path, fid in zip(input_split.paths, ids):
            if fid is None or path != self._scanner.snapshot.fragment_path(fid):
                raise ValueError("Lance fragment does not belong to this snapshot")
        sequential = extra["decoded_bytes"].null_count > 0

        def start():
            tables = self._read_group(ids, sequential)
            return next(tables, None), tables

        context = DataContext.get_current()
        config = context.lance_config
        # Force the first I/O under retry. After any output, restarting the
        # group locally would duplicate rows from earlier batches or fragments.
        first, tables = call_with_retry(
            start,
            description="read Lance fragments",
            match=[*config.read_fragments_errors_to_retry, *context.retried_io_errors],
            max_attempts=config.read_fragments_max_attempts,
            max_backoff_s=config.read_fragments_retry_max_backoff_s,
        )
        if first is not None:
            yield first
            del first
            yield from tables
