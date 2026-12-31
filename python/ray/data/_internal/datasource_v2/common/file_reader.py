from collections import deque
from contextlib import closing
from contextvars import copy_context
from enum import Enum
from functools import cached_property, partial
from queue import SimpleQueue
from threading import Event, Thread
from typing import (
    Any,
    Collection,
    Dict,
    Generator,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
)

import pyarrow as pa
import pyarrow.dataset as pds
from pyarrow.fs import FileInfo, FileSystem, FileType, LocalFileSystem

from ray._common.utils import env_integer
from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource_v2.common.synthesized_columns import (  # noqa: F401
    INCLUDE_PATHS_COLUMN_NAME,
    ROW_HASH_COLUMN_NAME,
    # Re-exported: the legacy ``ParquetDatasource`` imports it from here.
    _compute_row_hashes,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.read_units import (
    ReadUnit,
    ReadUnitFragment,
)
from ray.data._internal.datasource_v2.interfaces.reader import Reader
from ray.data._internal.datasource_v2.interfaces.synthesized_columns import (
    ReadUnitPosition,
    SynthesizedColumn,
)
from ray.data._internal.util import (
    filesystem_for_sized_opens,
    iterate_with_retry,
    make_async_gen,
)
from ray.data.context import DataContext
from ray.data.datasource.file_based_datasource import _add_partitions_to_table
from ray.data.datasource.partitioning import (
    Partitioning,
    PathPartitionParser,
    _broadcast_partition_value,
)
from ray.data.expressions import Expr
from ray.util.annotations import DeveloperAPI

# https://arrow.apache.org/docs/python/generated/pyarrow.dataset.Scanner.html#pyarrow.dataset.Scanner.from_batches
# Default is specified by PyArrow.
_ARROW_DEFAULT_BATCH_SIZE = 131_072

# Number of batches read ahead per scanner. PyArrow's default is 16,
# which can retain a multi-GB working set when scanning jumbo tensor
# columns. 8 keeps I/O pipelined on remote filesystems for typical
# Parquet workloads without doubling memory peak. Drop to 1 via the
# env var when reading wide tensor columns.
_ARROW_SCANNER_BATCH_READAHEAD = env_integer(
    "RAY_DATA_ARROW_SCANNER_BATCH_READAHEAD", 8
)

# Maximum number of concurrent Python fragment scans per read task.
# A value of 1 or less makes the task scan fragments sequentially.
_MAX_FRAGMENT_WORKERS = env_integer("RAY_DATA_FILE_READER_MAX_FRAGMENT_WORKERS", 64)
# Overlap short multi-file previews without starting all 64 scans on a guess.
_INITIAL_FRAGMENT_READS = 4


def file_dataset_schema(
    schema: Optional[pa.Schema],
    partition_keys: Collection[str],
    synthesized_columns: Collection[str],
) -> Optional[pa.Schema]:
    """The schema a reader built with ``schema`` casts every batch to, ``None`` if it
    casts to none; ``FileReader._file_dataset_schema`` has the reasons."""
    if schema is None or any(isinstance(f.type, pa.ExtensionType) for f in schema):
        return None
    fields = [
        f
        for f in schema
        if f.name not in partition_keys and f.name not in synthesized_columns
    ]
    return pa.schema(fields) if fields else None


class FileFormat(str, Enum):
    PARQUET = "parquet"
    ORC = "orc"
    CSV = "csv"
    FEATHER = "feather"
    JSON = "json"
    ARROW = "arrow"
    IPC = "ipc"


@DeveloperAPI
class FileReader(Reader[FileManifest]):
    """Reader for file-based sources.

    PyArrow's Dataset API handles column pruning and batch-level filtering.
    Metadata pruning depends on the file format; for example, Parquet can
    prune row groups while ORC filters are applied after reading.
    """

    def __init__(
        self,
        format: FileFormat,
        batch_size: int = _ARROW_DEFAULT_BATCH_SIZE,
        columns: Optional[List[str]] = None,
        predicate: Optional[Expr] = None,
        limit: Optional[int] = None,
        filesystem: Optional[FileSystem] = None,
        partitioning: Optional[Partitioning] = None,
        ignore_prefixes: Optional[List[str]] = None,
        synthesized_columns: Sequence[SynthesizedColumn] = (),
        schema: Optional[pa.Schema] = None,
    ):
        """Initialize the reader.
        Refer to https://arrow.apache.org/docs/python/generated/pyarrow.dataset.dataset.html for more details.

        Args:
            format: Format of the files to read.
            batch_size: Number of rows per batch.
            columns: Columns to read. None means all columns.
            predicate: Ray Data expression for filtering. Converted to a
                PyArrow expression at the scanner-kwargs boundary.
            limit: Maximum number of rows to read.
            filesystem: Filesystem for reading files.
            partitioning: Ray ``Partitioning`` object. Partition columns are
                synthesized per-path via ``PathPartitionParser`` after each
                batch is read, producing string-typed columns (V1 parity).
            ignore_prefixes: Prefixes to ignore when reading files. Default is ['.', '_'] set by PyArrow.
            synthesized_columns: Columns appended to every batch instead of
                being read from the file -- ``PathColumn`` for
                ``include_paths``, ``RowHashColumn`` for ``include_row_hash``.
                A same-named column found in a file is replaced. When any of
                them requires read unit boundaries, each unit is scanned on
                its own so batches never span two units.
            schema: Caller-supplied unified schema used both to override
                pyarrow's per-fragment inference (so a file whose column
                is all-null doesn't pin the type to ``null``) and to cast
                path-derived partition values to their target types when
                ``Partitioning(field_types=...)`` is set.

        """
        self._format = format
        self._columns = columns
        self._predicate = predicate
        self._batch_size = batch_size
        self._limit = limit
        self._filesystem = filesystem
        self._partition_parser: Optional[PathPartitionParser] = (
            PathPartitionParser(partitioning) if partitioning is not None else None
        )
        self._ignore_prefixes = ignore_prefixes
        self._synthesized_columns: Tuple[SynthesizedColumn, ...] = tuple(
            synthesized_columns
        )
        self._schema = schema

    @cached_property
    def _partition_keys(self) -> Set[str]:
        """Partition keys parsed from paths, named by the partitioning."""
        if self._partition_parser is None:
            return set()
        return set(self._partition_parser._scheme.field_names or [])

    @cached_property
    def _file_dataset_schema(self) -> Optional[pa.Schema]:
        """Schema passed to ``pds.dataset`` — partition keys and synthesized
        columns stripped out since those are appended post-read.

        Pinning the caller-supplied schema at the pyarrow layer is how
        we cover the "first file has an all-null column, later files
        have the real type" case (e.g.
        ``test_read_null_data_in_first_file``): without the pin,
        pyarrow locks column X to ``null`` across the fragment group
        and the later string-typed file fails the cast.

        But pyarrow refuses extension-to-extension casts (e.g.
        ``ArrowTensorTypeV2(shape=X)`` → ``ArrowVariableShapedTensor``),
        and files with different per-file tensor shapes only unify
        through ``ArrowVariableShapedTensor``. When the caller schema
        contains *any* extension column we skip the pin entirely and
        let pyarrow infer per-file — downstream concat handles the
        heterogeneous blocks. Losing the all-null promotion in this
        narrow case is acceptable; the combination of an all-null
        first file *and* an extension column is uncommon, whereas
        reading multiple files with variable-shape tensors is a
        supported V1 feature.

        A synthesized column's type (``row_hash`` is ``uint64``) may not
        match an on-disk column of the same name; stripping it keeps pyarrow
        from attempting that cast.
        """
        return file_dataset_schema(
            schema=self._schema,
            partition_keys=self._partition_keys,
            synthesized_columns={c.name for c in self._synthesized_columns},
        )

    def _broadcast_partition_value(
        self, name: str, value: Any, num_rows: int
    ) -> pa.Array:
        """Broadcast a single path-derived partition value to ``num_rows``,
        casting to the caller-supplied schema's field type if set.

        Values are stringified first (``PathPartitionParser`` in
        ``explicit`` mode can return arrow-scalar-like non-strings) and
        then cast to the target type, so ``Partitioning(field_types=
        {"year": int})`` still promotes them correctly.
        """
        return _broadcast_partition_value(name, value, num_rows, self._schema)

    def _get_partition_values(self, path: str) -> Dict[str, Any]:
        """Return partition values for one file or fragment path."""
        return (
            self._partition_parser(path) if self._partition_parser is not None else {}
        )

    def _apply_partition_values(
        self,
        table: pa.Table,
        values: Mapping[str, Any],
        *,
        required_columns: Optional[Set[str]] = None,
    ) -> pa.Table:
        """Add typed path-derived partition values as columns.

        Format readers call this before residual filtering. The base read loop
        keeps its post-read placement for formats using the default path.

        A key that a file column already has is checked, not overwritten, by
        V1's ``_add_partitions_to_table``. The file column keeps its own type and
        position, and the path value must equal its values, with a null path value
        matching only an all-null column. A mismatch raises ``ValueError``, as in
        V1 CSV, JSON and ORC.

        Only readers that read the file's own column reach this check, such as
        CSV and JSON. Parquet and ORC scan a dataset schema without the partition
        keys, so a same-named file column is never read and the path value is the
        only one.

        Args:
            table: Batch receiving the path-derived values.
            values: Partition values for the current file or fragment.
            required_columns: Keys to synthesize, or None for all parsed keys.

        Returns:
            Table with the requested path values added.

        Raises:
            ValueError: A file column's values differ from the path value, or the
                path value can't be cast to the file column's type.
        """
        for name, value in values.items():
            if required_columns is not None and name not in required_columns:
                continue
            if name in table.column_names:
                table = _add_partitions_to_table(table, {name: value})
            else:
                table = table.append_column(
                    name,
                    self._broadcast_partition_value(name, value, table.num_rows),
                )
        return table

    def _make_dataset(self, input_split: FileManifest) -> pds.Dataset:
        """Return a ``pds.Dataset`` over the manifest's files."""
        # Dedupe paths before handing them to pyarrow. A manifest can carry
        # multiple rows per file — chunking emits one row per row-group
        # slice, and a user may deliberately list the same file more than
        # once; pyarrow only needs one fragment per file, and
        # ``_get_fragments_to_read`` fans out per manifest row from that
        # fragment, so repeated rows are each still read.
        #
        # Each file carries its on-disk size from the listing, so pyarrow
        # opens it without first asking the filesystem for the size (an
        # extra HEAD request per open on S3).
        file_sizes = dict(zip(input_split.paths, input_split.known_file_sizes))
        files = [
            FileInfo(path, FileType.File, size=size)
            for path, size in file_sizes.items()
        ]
        filesystem = filesystem_for_sized_opens(self._filesystem or LocalFileSystem())
        # Build a ``pds.Dataset`` over *all* manifest paths so pyarrow's
        # listing + column metadata is shared, but then iterate its
        # fragments one at a time. ``dataset.scanner(fragments=...)``
        # at the aggregate level would force a cross-fragment cast —
        # which breaks variable-shape tensor extensions where each
        # file has its own ``ArrowTensorTypeV2(shape=...)``. Per-
        # fragment scanners let pyarrow use the native per-file type,
        # and downstream concat handles unification.
        dataset = pds.dataset(
            source=files,
            format=self._make_format(),
            filesystem=filesystem,
            schema=self._file_dataset_schema,
            ignore_prefixes=self._ignore_prefixes,
        )
        return dataset

    def _on_disk_column_names(self, dataset: pds.Dataset) -> Set[str]:
        """Return the names of the columns pyarrow reads from the files.

        A requested column outside this set is synthesized after the read:
        a partition key, ``path`` or ``row_hash``.
        """
        return set(dataset.schema.names)

    def read(self, input_split: FileManifest) -> Iterator[pa.Table]:
        """Read data from the input bucket and yield Arrow tables.

        This method is called on workers to perform the actual read operation.
        It should respect all pushdowns configured on this reader.

        Args:
            input_split: Work unit describing what data to read.

        Yields:
            pa.Table: PyArrow Tables containing the read data.
        """
        if len(input_split) == 0 or (self._limit is not None and self._limit <= 0):
            return

        dataset = self._make_dataset(input_split)

        # Split the requested columns into ones the on-disk file has
        # (pyarrow reads these) and ones we need to synthesize post-read
        # (hive partition keys, ``path``, ``row_hash``). ``self._columns
        # is None`` means "no projection" — read every file column and
        # synthesize every available partition/synthesized column.
        on_disk_column_names = self._on_disk_column_names(dataset) - {
            c.name for c in self._synthesized_columns
        }
        if self._columns is None:
            columns_to_read_from_file: Optional[List[str]] = None
            columns_to_synthesize: Optional[Set[str]] = None
        else:
            columns_to_read_from_file = [
                c for c in self._columns if c in on_disk_column_names
            ]
            columns_to_synthesize = set(self._columns) - on_disk_column_names

        scanner_kwargs = {
            "columns": columns_to_read_from_file,
            "batch_size": self._resolve_batch_size(dataset, input_split),
            "batch_readahead": _ARROW_SCANNER_BATCH_READAHEAD,
        }
        scanner_kwargs.update(self._arrow_scanner_kwargs())

        rows_read = 0
        for table, position in self._read_fragment_batches(
            dataset, scanner_kwargs, input_split
        ):
            if self._limit is not None and len(table) > self._limit - rows_read:
                table = table.slice(0, self._limit - rows_read)

            if self._partition_parser is not None:
                table = self._apply_partition_values(
                    table,
                    self._get_partition_values(position.unit.source),
                    required_columns=columns_to_synthesize,
                )

            # Skip a synthesized column when projection pushdown has narrowed
            # ``columns`` to exclude it — the projection below would just
            # drop it. A same-named column in the file is replaced.
            for column in self._synthesized_columns:
                if (
                    columns_to_synthesize is not None
                    and column.name not in columns_to_synthesize
                ):
                    continue
                if column.name in table.column_names:
                    table = table.drop([column.name])
                table = table.append_column(
                    column.name, column.compute(position, table.num_rows)
                )

            if self._columns is not None:
                # Project/reorder to the caller's requested column order;
                # drop any that weren't produced (matches V1's lenient
                # behavior). Always select — an empty projection must
                # narrow the table to zero columns so the stub-column
                # guard below handles row preservation.
                produced = set(table.column_names)
                projected = [c for c in self._columns if c in produced]
                table = table.select(projected)

            if table.num_columns == 0 and table.num_rows > 0:
                # Guards against ``pa.concat_tables`` collapsing rows
                # when a batch has zero columns (e.g., empty projection
                # for a count query). The stub column is dropped by
                # downstream projections.
                table = table.append_column(
                    _BATCH_SIZE_PRESERVING_STUB_COL_NAME,
                    pa.nulls(table.num_rows),
                )

            self._on_batch_read(table)
            rows_read += len(table)
            yield table
            if self._limit is not None and rows_read >= self._limit:
                return

    def _resolve_batch_size(self, dataset: pds.Dataset, manifest: FileManifest) -> int:
        """Return the batch size to use for scanning.

        Subclasses can override this to implement adaptive batch sizing, using
        the ``manifest`` (e.g. footer-derived per-chunk stats) to avoid re-I/O.
        """
        return self._batch_size

    def _on_batch_read(self, table: pa.Table) -> None:
        """Hook called after each batch is read.

        Subclasses can override this to update internal state (e.g., refine
        batch size estimates from actual data).
        """
        pass

    def _arrow_scanner_kwargs(self) -> dict:
        """Additional keyword arguments passed to ``pds.Dataset.scanner()``.

        Subclasses override this to inject format-specific options.
        """
        return {}

    def _make_format(self) -> Any:
        """Format passed to ``pds.dataset(format=...)``.

        Defaults to the format string (e.g. ``"parquet"``); subclasses
        override to return a configured ``pds.FileFormat`` instance when
        format-specific options (read options, fragment scan options) need
        to be threaded through.
        """
        return self._format.value

    def _get_fragments_to_read(
        self,
        dataset: pds.Dataset,
        manifest: FileManifest,
    ) -> List[ReadUnitFragment]:
        """Return the :class:`ReadUnitFragment` list to scan for this manifest.

        Each pairs the :class:`ReadUnit` with the pyarrow fragment covering
        it and ``unit_start_row``, the pre-filter index in the file of the
        unit's first row. The reader copies that onto every
        :class:`ReadUnitPosition` it yields for the unit, so sub-fragments of
        one file position their rows correctly instead of all counting from
        zero.

        Default impl returns one whole-file fragment per *manifest row*,
        the unit named by its path. Paths are deduped in :meth:`read`
        before the dataset is built, so rows that repeat a path (the user
        listed the same file more than once) share one pyarrow fragment —
        but each row still yields its own :class:`ReadUnitFragment`, so
        every listed copy is read. A row whose chunk metadata names pieces of the
        file needs a subclass that overrides :meth:`_get_chunk_fragments`; the
        default raises :class:`NotImplementedError`.

        Subclasses that support per-row chunk metadata (e.g.
        :class:`ParquetFileReader`) override :meth:`_get_chunk_fragments` to
        fan a single file fragment out into N sub-fragments based on
        :attr:`FileManifest.file_chunk_metadatas`, each paired with its read
        unit and the row in the file where it starts. They override
        :meth:`_get_whole_file_fragment` to enrich the whole-file unit.
        """
        path_to_fragment = {
            fragment.path: fragment for fragment in dataset.get_fragments()
        }
        fragments: List[ReadUnitFragment] = []
        for path, file_size, chunk_metadata in zip(
            manifest.paths, manifest.known_file_sizes, manifest.file_chunk_metadatas
        ):
            fragment = path_to_fragment[path]
            if chunk_metadata is None:
                fragments.append(self._get_whole_file_fragment(fragment))
            else:
                fragments.extend(
                    self._get_chunk_fragments(fragment, chunk_metadata, file_size)
                )
        return fragments

    def _get_whole_file_fragment(self, fragment: pds.Fragment) -> ReadUnitFragment:
        """Return the read unit that scans all of ``fragment``'s file."""
        return ReadUnitFragment(
            fragment, ReadUnit(id=fragment.path, source=fragment.path, count=1)
        )

    def _get_chunk_fragments(
        self,
        fragment: pds.Fragment,
        chunk_metadata: Dict[str, Any],
        file_size: Optional[int],
    ) -> List[ReadUnitFragment]:
        """Return the read units for a manifest row that carries chunk metadata.

        A row whose metadata names no ``unit_ids`` is the whole file plus
        estimates, so the default reads the whole file. It raises when the
        metadata names pieces: reading the whole file for each piece would
        return the file's rows once per piece.

        Args:
            fragment: The file's pyarrow fragment.
            chunk_metadata: The row's :attr:`FileManifest.file_chunk_metadatas`
                entry.
            file_size: The file's size from the listing, if known.

        Returns:
            The units to scan for this row, in order.

        Raises:
            NotImplementedError: If the row names pieces of the file and the
                reader doesn't read chunked files.
        """
        if not tuple(chunk_metadata.get("unit_ids", ())):
            return [self._get_whole_file_fragment(fragment)]
        raise NotImplementedError(
            f"{type(self).__name__} can't read a manifest row that carries "
            f"chunk metadata, which {fragment.path} has."
        )

    def _read_fragment_batches(
        self,
        dataset: pds.Dataset,
        scanner_kwargs: dict,
        manifest: FileManifest,
    ) -> Iterator[Tuple[pa.Table, ReadUnitPosition]]:
        """Yield non-empty ``(table, position)`` pairs.

        ``position.rows_before`` is the post-filter row position of the
        first row of ``table`` within its read unit. ``iterate_with_retry``
        skips already-yielded items on retry, so the cursor reflects only
        the rows that actually surface to the caller — matching V1 row-hash
        semantics even when a fragment fails partway through.

        Retry is scoped per-fragment: if a fragment fails mid-read, only
        that fragment is re-read (skipping batches already yielded).
        Wrapping the whole manifest in a single retry would re-iterate
        fragments that already succeeded and double-emit their batches.

        Each fragment gets its own scanner so pyarrow uses the native
        per-file schema. A cross-fragment scanner would force a unified
        schema cast, which refuses extension-to-extension conversion
        (e.g. variable-shape tensors). V1 ``ParquetDatasource`` follows
        the same per-fragment pattern via ``fragment.to_batches``.

        When multiple workers are available and
        ``execution_options.preserve_order`` is False, fragments are read
        concurrently. For unrestricted scans we use :func:`make_async_gen` with
        ``preserve_ordering=True`` so a retried task yields its batches in
        the same order. That order depends on the worker count, so the
        fragment worker limit must be the same on every node.

        ``make_async_gen`` consumes the whole input iterator up front
        when preserving order. That is acceptable here because the input
        is the finite fragment manifest from ``_get_fragments_to_read``,
        which we materialize below anyway. File data is still read lazily
        by the worker threads.
        """
        ctx = DataContext.get_current()

        # ``preserve_ordering=True`` would drain the input iterator
        # eagerly anyway, so materialize once here to (a) cap
        # ``num_workers`` at the actual fragment count and (b) avoid
        # an early-fallback when the manifest has a single fragment.
        # Subclasses (e.g. ``ParquetFileReader``) override
        # ``_get_chunk_fragments`` to fan out chunk-level
        # sub-fragments from the manifest's chunk metadata.
        fragments_with_offsets = self._get_fragments_to_read(dataset, manifest)
        if not fragments_with_offsets:
            return

        num_workers = min(len(fragments_with_offsets), _MAX_FRAGMENT_WORKERS)
        if num_workers <= 1 or ctx.execution_options.preserve_order:
            yield from self._read_fragments_sequential(
                iter(fragments_with_offsets), scanner_kwargs
            )
            return

        # Sparse filters and limits beyond one batch round keep full concurrency.
        if self._limit is not None and self._predicate is None:
            size = scanner_kwargs.get("batch_size")
            if not size or self._limit <= num_workers * size:
                yield from self._read_limited_batches(
                    fragments_with_offsets, scanner_kwargs, num_workers, self._limit
                )
                return

        yield from make_async_gen(
            base_iterator=iter(fragments_with_offsets),
            fn=partial(self._read_fragments_sequential, scanner_kwargs=scanner_kwargs),
            preserve_ordering=True,
            num_workers=num_workers,
        )

    def _read_limited_batches(
        self,
        fragments: List[ReadUnitFragment],
        scanner_kwargs: dict,
        num_workers: int,
        limit: int,
    ) -> Iterator[Tuple[pa.Table, ReadUnitPosition]]:
        """Request one batch at a time in make_async_gen's round-robin order.

        Each worker owns its scanner for its entire lifetime. Each request
        carries the queue to reply on. Sending None stops a waiting worker.
        """
        context = copy_context()
        stopped = Event()
        empty = object()

        def scan(index: int, requests: SimpleQueue) -> None:
            reply = requests.get()
            try:
                first = True
                for n, i in enumerate(range(index, len(fragments), num_workers)):
                    if stopped.is_set():
                        return
                    # A leading empty file widens demand without forfeiting a turn.
                    if first and n in (1, 2):
                        reply.put(empty)
                    batches = self._read_fragments_sequential(
                        iter((fragments[i],)), scanner_kwargs, stopped=stopped
                    )
                    with closing(batches):
                        for batch in batches:
                            first = False
                            reply.put(batch)
                            del batch
                            reply = requests.get()
                            if reply is None or stopped.is_set():
                                return
                reply.put(None)
            except BaseException as exc:
                if reply is not None:
                    reply.put(exc)
                    del reply  # Break the queue -> traceback -> queue cycle.

        # Pending requests always cover a prefix of the active workers.
        workers: Dict[int, SimpleQueue] = {}
        active = deque(range(num_workers))
        pending = deque()
        rows = batches_read = 0
        initial = _INITIAL_FRAGMENT_READS
        window = 1 if limit <= initial else initial
        size = scanner_kwargs.get("batch_size")
        if size:
            window = max(window, (limit + size - 1) // size)
        try:
            while active:
                while len(pending) < min(window, len(active)):
                    if pending and not pending[0].empty():
                        break
                    index = active[len(pending)]
                    if index not in workers:
                        workers[index] = SimpleQueue()
                        Thread(
                            target=context.copy().run,
                            args=(scan, index, workers[index]),
                            name=f"file_reader-{index}",
                            daemon=True,
                        ).start()
                    pending.append(SimpleQueue())
                    workers[index].put(pending[-1])

                batch = pending[0].get()
                if isinstance(batch, BaseException):
                    raise batch
                if batch is empty or batch is None:
                    if batch is None:
                        active.popleft()
                        pending.popleft()
                    window = initial if window == 1 else num_workers
                    continue
                pending.popleft()
                active.rotate(-1)
                rows += len(batch[0])
                if rows >= limit:
                    break
                yield batch
                # Bound the estimate until we have a sample of several batches.
                batches_read += 1
                remaining = (limit - rows) * batches_read
                window = (remaining + rows - 1) // rows
                if batches_read < initial:
                    window = min(window, initial)
            else:
                return
        finally:
            stopped.set()
            for requests in workers.values():
                requests.put(None)
            pending.clear()
        # Release speculative reads even if the caller never asks for more.
        yield batch

    def _read_fragments_sequential(
        self,
        fragments_with_offsets: Iterator[ReadUnitFragment],
        scanner_kwargs: dict,
        *,
        stopped: Optional[Event] = None,
    ) -> Generator[Tuple[pa.Table, ReadUnitPosition], None, None]:
        """Read each fragment in ``fragments_with_offsets`` in order, yielding
        ``(table, position)`` pairs.

        Each input is a :class:`ReadUnitFragment`. Every yielded
        :class:`ReadUnitPosition` carries the fragment's ``unit`` and
        ``unit_start_row`` unchanged, plus ``rows_before``: a cursor that
        starts at zero for each unit and advances by each yielded table's
        row count. A synthesized column therefore keys off the right window
        even when chunking fans one file into several sub-fragments sharing
        ``fragment.path``.

        ``iterate_with_retry`` is scoped to a single fragment so a
        transient I/O failure only re-reads the failing file (skipping
        batches already yielded), not the whole input.

        A limited parallel scan sets the stop event when the consumer leaves,
        so a pending retry or an empty batch need not trigger more I/O.
        """
        ctx = DataContext.get_current()
        if stopped is None:
            read_unit = self._iter_unit_tables
        else:
            is_stopped = stopped.is_set

            # Recheck before a retry opens the file, and after in-flight I/O
            # returns an empty table that would otherwise trigger another read.
            def read_unit(**kwargs):
                if is_stopped():
                    return
                for table in self._iter_unit_tables(**kwargs):
                    if is_stopped():
                        return
                    yield table

        for fragment_to_read in fragments_with_offsets:
            fragment = fragment_to_read.fragment
            # Post-filter cursor: rows already yielded from this unit.
            rows_before = 0
            for table in iterate_with_retry(
                partial(
                    read_unit,
                    fragment_to_read=fragment_to_read,
                    scanner_kwargs=scanner_kwargs,
                ),
                f"read fragment {fragment.path}",
                match=ctx.retried_io_errors,
                max_attempts=ctx.io_retry_max_attempts,
            ):
                if len(table) > 0:
                    yield table, ReadUnitPosition(
                        unit=fragment_to_read.unit,
                        rows_before=rows_before,
                        unit_start_row=fragment_to_read.unit_start_row,
                    )
                    rows_before += len(table)

    def _iter_unit_tables(
        self,
        fragment_to_read: ReadUnitFragment,
        scanner_kwargs: dict,
    ) -> Iterator[pa.Table]:
        """Yield Arrow tables for one read unit.

        The default scans ``fragment_to_read.fragment`` through
        :meth:`_iter_fragment_tables`.

        Override this when building the unit's fragment needs IO, such as
        downloading a CSV byte range. It runs inside the retry loop and the
        scan threads, so that IO is retried and parallel. Your implementation
        should:

            1. Read what ``fragment_to_read.unit`` names.
            2. Yield its tables with ``scanner_kwargs`` applied.
        """
        yield from self._iter_fragment_tables(
            fragment=fragment_to_read.fragment, scanner_kwargs=scanner_kwargs
        )

    def _iter_fragment_tables(
        self,
        fragment: pds.Fragment,
        scanner_kwargs: dict,
    ) -> Iterator[pa.Table]:
        """Yield Arrow tables for a single fragment.

        Subclasses override this to swap in a format-specific reader for
        fragments that don't fit the default scanner-based path (e.g.
        Parquet's ARROW-5030 nested-type fallback). Subclasses that only need
        a different scan schema override :meth:`_get_scan_schema` instead.
        """
        scanner = fragment.scanner(
            **scanner_kwargs,
            filter=(
                self._predicate.to_pyarrow(schema=self._schema)
                if self._predicate is not None
                else None
            ),
            schema=self._get_scan_schema(fragment, scanner_kwargs),
        )
        for tagged in scanner.scan_batches():
            yield pa.Table.from_batches(batches=[tagged.record_batch])

    def _get_scan_schema(
        self, fragment: pds.Fragment, scanner_kwargs: dict
    ) -> pa.Schema:
        """Return the schema ``fragment`` is scanned with.

        Default: the caller schema when there is one, else the fragment's
        ``physical_schema``. Pinning the caller schema makes pyarrow
        null-fill any column it names but the fragment lacks (V1 parity —
        ``ParquetDatasource`` passes ``read_schema`` to
        ``fragment.to_batches``). The ``physical_schema`` fallback preserves
        the variable-shape tensor escape hatch already encoded in
        ``_file_dataset_schema``.
        """
        if self._file_dataset_schema is not None:
            return self._file_dataset_schema
        return fragment.physical_schema
