"""Enumerate a single Lance snapshot and group consecutive fragments."""

from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Iterable, Optional, Tuple

import pyarrow as pa

from ray.data._internal.datasource_v2.interfaces.file_indexer import (
    FileIndexer,
    FileInfo,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
    FilePartitioner,
    PartitionHints,
)

# Bound the number of fragment objects held by a scanner even for tiny fragments.
_LISTING_BATCH_SIZE = 128


@dataclass(frozen=True)
class LanceSnapshot:
    """Serializable reopen parameters. Never ship a live dataset to a task."""

    uri: str = field(repr=False)
    version: int
    storage_options: Tuple[Tuple[str, str], ...] = field(repr=False)
    label: str

    def fragment_path(self, fragment_id: int) -> str:
        # FileIndexer exclusions identify whole units within a pinned snapshot.
        # A user-supplied checkpoint ID is filtered separately, row by row.
        return f"{self.label}/{fragment_id}"

    def open(self):
        import lance

        dataset = lance.dataset(
            self.uri, version=self.version, storage_options=dict(self.storage_options)
        )
        if dataset.version != self.version:
            raise ValueError(
                f"Expected Lance version {self.version}, got {dataset.version}"
            )
        return dataset


@dataclass(frozen=True)
class LanceFileIndexer(FileIndexer):
    snapshot: LanceSnapshot
    row_width: Optional[int]
    projection_schema: Optional[pa.Schema] = None

    def _fragments(self, paths, excluded=()):
        for path in paths:
            if str(path) != self.snapshot.label:
                raise ValueError("Unexpected Lance source or version")
            fragments = self.snapshot.open().get_fragments()
            # Count only completed units present in this snapshot. Fragment
            # IDs are in memory, so this does not scan data or re-list the table.
            total = len(fragments)
            if excluded:
                total -= sum(
                    self.snapshot.fragment_path(f.fragment_id) in excluded
                    for f in fragments
                )
            for fragment in fragments:
                label = self.snapshot.fragment_path(fragment.fragment_id)
                if label in excluded:
                    continue
                metadata = fragment.metadata
                # The Lance manifest encodes an unknown file size as zero.
                sizes = [
                    getattr(f, "file_size_bytes", None) or 0 for f in metadata.files
                ]
                size = sum(sizes) if sizes and all(n > 0 for n in sizes) else None
                yield FileInfo(path=label, size=size), metadata, total

    def list_file_infos(
        self, paths, *, filesystem=None, pruners=None, preserve_order=False
    ) -> Iterable[FileInfo]:
        if pruners:
            raise ValueError("Lance does not support file pruning")
        for info, _, _ in self._fragments(paths):
            yield info

    def list_files(
        self,
        paths,
        *,
        filesystem=None,
        pruners=None,
        preserve_order=False,
        predicate=None,
        limit=None,
        projected_columns=None,
        shuffle_config=None,
        execution_idx=0,
        excluded_read_unit_ids=None,
    ) -> Iterable[FileManifest]:
        if pruners or shuffle_config is not None:
            raise ValueError("Lance does not support file pruning or file shuffle")
        width = self.row_width
        if self.projection_schema is not None and projected_columns is not None:
            from ray.data._internal.planner.plan_expression.expression_visitors import (
                get_column_references,
            )

            names = set(projected_columns)
            if predicate is not None:
                names.update(get_column_references(predicate))
            # An empty selection has no byte-based scheduling signal. Unknown
            # fields disable the estimate, leaving validation to the reader.
            schema = self.projection_schema
            indices = [schema.get_field_index(name) for name in names]
            width = None
            if indices and min(indices) >= 0:
                width = estimate_row_width(
                    pa.schema([schema.field(i) for i in indices])
                )
        excluded = excluded_read_unit_ids or ()
        batch = []
        for info, metadata, total in self._fragments(paths, excluded):
            # physical_rows is a sizing bound, never a filtered row count.
            rows = metadata.physical_rows
            decoded_bytes = (
                rows * width if rows is not None and width is not None else None
            )
            batch.append((info, metadata.id, decoded_bytes, total))
            if len(batch) == _LISTING_BATCH_SIZE:
                yield _manifest(batch)
                batch = []
        if batch:
            yield _manifest(batch)


def _manifest(batch) -> FileManifest:
    infos, ids, decoded_bytes, totals = zip(*batch)
    return FileManifest.construct_manifest(
        paths=[info.path for info in infos],
        sizes=[info.size for info in infos],
        chunk_metadatas=[None] * len(batch),
        extra_columns=pa.table(
            {
                "fragment_id": pa.array(ids, type=pa.int64()),
                "decoded_bytes": pa.array(decoded_bytes, type=pa.int64()),
                "fragment_count": pa.array(totals, type=pa.int64()),
            }
        ),
    )


def _row_bytes(dtype: pa.DataType) -> Optional[int]:
    """Upper bound per fixed-width row, including space for validity bits."""
    if pa.types.is_dictionary(dtype):
        # bit_width describes only the indices, not the dictionary values.
        return None
    if pa.types.is_fixed_size_list(dtype):
        width = _row_bytes(dtype.value_type)
        return None if width is None else 1 + dtype.list_size * width
    try:
        return 1 + (dtype.bit_width + 7) // 8
    except ValueError:
        return None


def estimate_row_width(schema: pa.Schema) -> Optional[int]:
    width = 0
    for column in schema:
        size = _row_bytes(column.type)
        if size is None:
            return None
        width += size
    return width


class LanceFragmentPartitioner(FilePartitioner):
    """Group consecutive fragments, carrying at most one tail between listings."""

    def __init__(self, hints: PartitionHints):
        self._hints = hints
        self._ready: Deque[FileManifest] = deque()
        self._tail: Optional[FileManifest] = None

    def add_input(self, input_manifest: FileManifest) -> None:
        if not len(input_manifest):
            return
        if self._tail is not None:
            input_manifest = FileManifest.concat([self._tail, input_manifest])
            self._tail = None
        table = input_manifest.as_block()
        assert isinstance(table, pa.Table)
        total = table["fragment_count"][0].as_py()
        buckets = max(1, self._hints.num_buckets)
        target = (total + buckets - 1) // buckets
        budget = self._hints.max_bucket_size
        start = used = 0
        for i, size in enumerate(table["decoded_bytes"].to_pylist()):
            # Unknown widths share scheduling and a dataset handle, but the
            # reader streams their fragments through separate native scans.
            if size is not None and i > start and used + size > budget:
                self._ready.append(FileManifest(table.slice(start, i - start)))
                start, used = i, 0
            if size is not None:
                used += size
            count = i + 1 - start
            full = count >= _LISTING_BATCH_SIZE or used >= budget
            if full or (
                count >= target
                and (size is None or used >= self._hints.min_bucket_size)
            ):
                self._ready.append(FileManifest(table.slice(start, count)))
                start, used = i + 1, 0
        if start < len(table):
            self._tail = FileManifest(table.slice(start))

    def has_partition(self) -> bool:
        return bool(self._ready)

    def next_partition(self) -> FileManifest:
        return self._ready.popleft()

    def finalize(self) -> None:
        if self._tail is not None:
            self._ready.append(self._tail)
            self._tail = None
