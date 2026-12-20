from __future__ import annotations

import bisect
import logging
import math
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Deque, Dict, Iterator, List, Optional, Set, Tuple

import pyarrow as pa

from ray.data._internal.arrow_ops import transform_pyarrow
from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    ChunkMetadata,
    FileChunk,
    FileManifest,
    sum_matched_rows,
    sum_peak_decoded_memory_bytes,
)
from ray.data._internal.datasource_v2.interfaces.file_partitioner import FilePartitioner
from ray.data.context import DataContext

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BinItem:
    """One listing row placed into a bin: a file's run of read units, or the
    whole file. ``file.path`` is the packer's "colour"."""

    file: FileInfo
    # ``None`` for a whole-file listing row: indivisible, sized by the listing.
    run: Optional[FileChunk] = None
    # This row's extra columns, as a one-row table (see
    # ``FileManifest.extra_columns``). The packer never looks inside; it hands
    # them back out in ``_bin_to_manifest``, so a source's per-file state
    # survives packing.
    extra_columns: Optional[pa.Table] = None

    @property
    def size_bytes(self) -> int:
        # What the packer budgets: the run's bytes for a run, else the on-disk
        # file size. A whole file of unknown size counts as zero bytes here;
        # ``OnlineBinPacker._place`` gives it a bin of its own.
        if self.run is not None:
            return self.run.size_bytes
        return 0 if self.file.size is None else self.file.size


@dataclass(frozen=True)
class Bin:
    """A sealed bin: a set of items (across one or more files) whose combined
    size targets one bin budget. Becomes one ``FileManifest`` block == one
    downstream read task."""

    items: Tuple[BinItem, ...]
    total_bytes: int


@dataclass
class _OpenBin:
    items: List[BinItem] = field(default_factory=list)
    used_bytes: int = 0
    # The files in ``items``, so checking for a repeated file is O(1).
    files: Set[FileInfo] = field(default_factory=set)

    def add(self, item: BinItem) -> None:
        self.items.append(item)
        self.used_bytes += item.size_bytes
        self.files.add(item.file)

    def seal(self) -> Bin:
        return Bin(tuple(self.items), self.used_bytes)


def _prefix_sums(unit_sizes: List[int]) -> List[int]:
    # prefix[i] == sum of the first i unit sizes (prefix[0] == 0).
    prefix = [0]
    for size in unit_sizes:
        prefix.append(prefix[-1] + size)
    return prefix


def _largest_prefix_fit(prefix_sums: List[int], start: int, capacity_left: int) -> int:
    # Largest end (exclusive), end >= start, such that the units [start, end)
    # sum to <= capacity_left. prefix_sums[i] is the cumulative size of the first i
    # units, so sum(sizes[start:end]) == prefix_sums[end] - prefix_sums[start]. Binary
    # search for the largest end with prefix_sums[end] <= capacity_left + prefix_sums[start].
    # Returns ``start`` when not even one unit fits (caller treats that as
    # "nothing fits here").
    end = bisect.bisect_right(prefix_sums, capacity_left + prefix_sums[start]) - 1
    return max(end, start)


def _fit_at_least_one(prefix_sums: List[int], start: int, capacity_left: int) -> int:
    # Like ``_largest_prefix_fit``, but never returns ``start``: a bin that is
    # known to be empty must swallow at least one unit, even an over-sized one
    # (the relaxation for a lone unit larger than a whole bin).
    return max(_largest_prefix_fit(prefix_sums, start, capacity_left), start + 1)


def _slice_bin_item(item: BinItem, prefix_sums: List[int], a: int, b: int) -> BinItem:
    # Units [a, b) of a multi-unit item as a new BinItem. Uses the exact
    # per-unit sizes/rows so num_rows stays an exact survivor count for the
    # limit push-down. ``prefix_sums`` is of the run's ``unit_sizes``.
    run = item.run
    assert run is not None
    # A run answered from metadata costs nothing, so it always fits a bin whole.
    assert run.needs_read
    size_bytes = prefix_sums[b] - prefix_sums[a]
    rows = run.unit_rows[a:b]
    memory = run.peak_decoded_memory_bytes
    if memory is not None:
        # No per-unit breakdown: the slice's share, by its bytes.
        memory = math.ceil(memory * size_bytes / max(run.size_bytes, 1))
    piece = FileChunk(
        unit_ids=run.unit_ids[a:b],
        num_rows=sum(rows),
        size_bytes=size_bytes,
        peak_decoded_memory_bytes=memory,
        fully_matched=run.fully_matched,
        unit_sizes=run.unit_sizes[a:b] if b - a > 1 else (),
        unit_rows=rows if b - a > 1 else (),
    )
    return BinItem(file=item.file, run=piece, extra_columns=item.extra_columns)


def _subitem(item: BinItem, prefix_sums: List[int], start: int, end: int) -> BinItem:
    # The item covering units [start, end). When that is the whole item, return it
    # unchanged (so a non-split item keeps its original run); otherwise carve
    # out the unit range -- only reached for splittable runs.
    if start == 0 and end == len(prefix_sums) - 1:
        return item
    return _slice_bin_item(item=item, prefix_sums=prefix_sums, a=start, b=end)


def _best_open_bin(
    bins: List[_OpenBin], prefix_sums: List[int], start: int, cap: int
) -> Tuple[Optional[_OpenBin], int]:
    # Among open bins, the one that swallows the largest prefix of units[start:]
    # with the least leftover space (best fit). Returns (bin, end); (None, start)
    # if no open bin can take even one unit.
    best: Optional[_OpenBin] = None
    best_end, best_gap = start, 0
    for bin in bins:
        room = cap - bin.used_bytes
        end = _largest_prefix_fit(prefix_sums, start, room)
        if end > start:
            gap = room - (prefix_sums[end] - prefix_sums[start])
            if best is None or end > best_end or (end == best_end and gap < best_gap):
                best, best_end, best_gap = bin, end, gap
    return best, best_end


class _BinPool:
    """Where a placer puts an item's units, and when it seals a bin.

    Placement is the same walk for every item -- acquire a bin plus the run of
    units it can take, add that run, let the pool decide whether the bin is done
    -- so the pool is the only thing that differs between light and heavy files.
    Sealed bins go straight into the packer's output deque.
    """

    def __init__(self, cap: int, output: Deque[Bin]):
        self._cap = cap
        self._output = output

    def acquire(self, prefix_sums: List[int], start: int) -> Tuple[_OpenBin, int]:
        # The bin to place into, and the exclusive end of the unit run it takes.
        # Always makes progress: the returned end is > start.
        raise NotImplementedError

    def after_add(self, bin_: _OpenBin) -> None:
        # Seal ``bin_`` if it can never take another unit.
        raise NotImplementedError

    def flush(self) -> None:
        # Seal everything still open.
        raise NotImplementedError

    def _seal(self, bin_: _OpenBin) -> None:
        self._output.append(bin_.seal())


class _SharedBinPool(_BinPool):
    """LIGHT files -> a pool of open bins holding chunks from mixed files."""

    def __init__(self, cap: int, output: Deque[Bin], max_open_bins: int):
        super().__init__(cap, output)
        self._max_open_bins = max_open_bins
        self._bins: List[_OpenBin] = []

    def try_whole(self, item: BinItem) -> bool:
        # First Fit on the WHOLE item: place it unsplit in the first bin it fits.
        # Returns False when it fits nowhere, leaving the caller to fall back to
        # the best-fit-per-unit walk.
        total = item.size_bytes
        target = next(
            (b for b in self._bins if b.used_bytes + total <= self._cap), None
        )
        if target is None:
            return False
        target.add(item)
        self.after_add(target)
        return True

    def acquire(self, prefix_sums: List[int], start: int) -> Tuple[_OpenBin, int]:
        # Best fit: the open bin that swallows the largest prefix of the remaining
        # units with the least leftover space. Open a fresh bin only when no open
        # bin can take even one unit.
        target, end = _best_open_bin(self._bins, prefix_sums, start, self._cap)
        if target is None:
            target = self._open_bin()
            end = _fit_at_least_one(prefix_sums, start, self._cap)
        return target, end

    def after_add(self, bin_: _OpenBin) -> None:
        # A shared bin at (or over) cap can never take another positive-size item:
        # ``_best_open_bin`` gives it end == start and ``try_whole`` fails its
        # ``used_bytes + total <= cap`` test. Leaving it in the pool just burns one
        # of the ``_max_open_bins`` slots, so seal and evict it.
        if bin_.used_bytes >= self._cap:
            self._bins.remove(bin_)
            self._seal(bin_)

    def flush(self) -> None:
        for bin_ in self._bins:
            if bin_.items:
                self._seal(bin_)
        self._bins = []

    def _open_bin(self) -> _OpenBin:
        if len(self._bins) >= self._max_open_bins:
            fullest = max(self._bins, key=lambda b: b.used_bytes)
            self._bins.remove(fullest)
            self._seal(fullest)
        bin_ = _OpenBin()
        self._bins.append(bin_)
        return bin_


class _SingleFileBinPool(_BinPool):
    """HEAVY files -> dedicated bins holding chunks of one file at a time.

    Next Fit over a single open bin: fill it at a unit boundary, seal it once
    full, and carry any remnant into the next bin. The open bin is allocated
    lazily, so "sealed a full bin" and "no heavy file yet" are the same state.
    """

    def __init__(self, cap: int, output: Deque[Bin]):
        super().__init__(cap, output)
        self._path: Optional[str] = None
        self._bin: Optional[_OpenBin] = None

    def switch_to(self, path: str) -> None:
        # Bins never mix heavy files, so moving to a new one seals the old bin.
        if self._path != path:
            self.flush()
            self._path = path

    def would_reorder(self, item: BinItem) -> bool:
        # ``_bin_to_manifest`` merges a file's runs in one bin into rows read
        # in unit id order, so a file may appear in a bin only as one
        # ascending stretch of runs. A path listed again breaks that, as in
        # ``[a, b, a]`` or a second copy of ``a`` restarting at unit 0.
        if self._bin is None or not self._bin.items:
            return False
        last = self._bin.items[-1]
        if last.file == item.file and last.run is not None and item.run is not None:
            return min(item.run.unit_ids, default=0) <= max(
                last.run.unit_ids, default=-1
            )
        return item.file in self._bin.files

    def acquire(self, prefix_sums: List[int], start: int) -> Tuple[_OpenBin, int]:
        if self._bin is None:
            self._bin = _OpenBin()
        end = _largest_prefix_fit(prefix_sums, start, self._cap - self._bin.used_bytes)
        if end == start:  # nothing fits the open bin
            if self._bin.items:  # seal it and retry on a fresh bin
                self._seal(self._bin)
                self._bin = _OpenBin()
            end = _fit_at_least_one(prefix_sums, start, self._cap)
        return self._bin, end

    def after_add(self, bin_: _OpenBin) -> None:
        # Seal a full bin right away so it can be scheduled early; ``acquire``
        # opens the next one only if more units follow.
        if bin_.used_bytes >= self._cap:
            self._seal(bin_)
            self._bin = None

    def flush(self) -> None:
        if self._bin is not None and self._bin.items:
            self._seal(self._bin)
        self._bin = None
        self._path = None


def _bin_items(manifest: FileManifest) -> List[BinItem]:
    """Read a listing manifest as bin items, one per row.

    A row carrying a :class:`FileChunk` becomes a run with exact stats. A row
    with no chunk metadata -- the plain whole-file listing path -- becomes a
    single indivisible item sized by the file itself, which is what lets this
    partitioner sit behind any indexer rather than only one that knows the
    file's units.
    """
    items: List[BinItem] = []
    extra_columns = manifest.extra_columns
    for row_index, (path, file_size, md) in enumerate(
        zip(manifest.paths, manifest.known_file_sizes, manifest.file_chunk_metadatas)
    ):
        file = FileInfo(path=str(path), size=file_size)
        run = (
            None if md is None or "unit_ids" not in md else FileChunk.from_metadata(md)
        )
        items.append(
            BinItem(
                file=file,
                run=run,
                # Zero-copy view of this row's extra columns, if it has any.
                extra_columns=(
                    None if extra_columns is None else extra_columns.slice(row_index, 1)
                ),
            )
        )
    return items


def _group_disjoint_runs(runs: List[FileChunk]) -> List[List[FileChunk]]:
    """Group ``runs`` of one file so no two runs in a group share a unit id.

    First fit: each run joins the first group whose unit ids it doesn't
    collide with, else opens a new group. E.g. a file listed twice, each
    copy split into runs {0,1} and {2}::

        runs in:  {0,1}    {2}   {0,1}    {2}
                    |        |     |        |
        group 1:  {0,1} + {2}     |        |      -> one row, units 0,1,2
        group 2:   (ids collide) {0,1} + {2}      -> one row, units 0,1,2

    A unit id that appears in N runs lands in exactly N groups, so reading
    every group's union scans it exactly N times — which copy of a
    duplicated file a run came from doesn't matter, the copies are the
    same bytes.
    """
    id_sets: List[set] = []
    groups: List[List[FileChunk]] = []
    for run in runs:
        ids = set(run.unit_ids)
        for seen, group in zip(id_sets, groups):
            if seen.isdisjoint(ids):
                seen.update(ids)
                group.append(run)
                break
        else:
            id_sets.append(ids)
            groups.append([run])
    return groups


def _merge_runs_by_stub(disjoint_runs: List[FileChunk]) -> Iterator[FileChunk]:
    """Merge a copy's runs into at most one stubbed run and one run to read.

    The reader answers the stubbed run without reading it, so row order does
    not matter.
    """
    stubbed = [run for run in disjoint_runs if not run.needs_read]
    to_read = [run for run in disjoint_runs if run.needs_read]
    for span in (stubbed, to_read):
        if span:
            yield FileChunk(
                unit_ids=tuple(sorted(i for run in span for i in run.unit_ids)),
                num_rows=sum(run.num_rows for run in span),
                size_bytes=sum(run.size_bytes for run in span),
                peak_decoded_memory_bytes=sum_peak_decoded_memory_bytes(span),
                fully_matched=all(run.fully_matched for run in span),
                matched_rows=sum_matched_rows(span),
            )


class OnlineBinPacker(FilePartitioner):
    """Streaming coloured bin packer over listing rows.

    Works for any format: a row is either a whole file or a :class:`FileChunk`
    of the file's read units, and the packer only sums ``size_bytes`` against
    its budget. Feed manifests via :meth:`add_input`; drain sealed bins via
    :meth:`has_partition` / :meth:`next_partition` as they become available;
    call :meth:`finalize` once all input is added to flush the still-open bins.

    By default it packs globally, so it needs every listing row
    (``requires_global_input=True``). Setting ``requires_global_input=False``
    lets listing run as parallel tasks: the listing planner
    (``plan_list_files_op``) splits the paths passed to ``read_*`` evenly across
    up to ``DEFAULT_MAX_NUM_LIST_FILES_TASKS`` (200) tasks, and a folder counts
    as one path. It still uses one task when the read shuffles files. The cost
    is that bins may not fill as well, since each task packs only its own
    files, which may lead to more read tasks.
    """

    def __init__(
        self,
        max_bin_bytes: int,
        *,
        max_shared_open_bins: int = 16,
        split_coalesced: bool = False,
        isolate_heavy_files: bool = True,
        requires_global_input: bool = True,
    ):
        # ``max_bin_bytes`` doubles as the "file turns heavy" isolate threshold.
        self._cap = max_bin_bytes
        # Whether the planner must feed every listing row to one instance
        # (global packing) or may run one instance per listing shard.
        self._requires_global_input = requires_global_input
        # When True, a multi-unit run that does not fit whole is split at unit
        # boundaries to fill residual bin space instead of opening a fresh bin.
        # Single units stay atomic, so with coalescing off (every run is one
        # unit) this is a no-op and the packer behaves exactly as when the flag
        # is False.
        self._split_coalesced = split_coalesced
        # When False, every item goes to the shared (mixed-file) pool. Used for
        # row-group shuffle: its input interleaves runs from many files, and the
        # heavy pool seals its bin on every file switch, which would shred that
        # input into one-run bins and undo the shuffle's cross-file mixing.
        # When preserve_order is True, this option is bypassed: ordered packing
        # uses the heavy pool's next-fit bin so repeated and interleaved runs
        # remain in stable listing order, which can create more small read tasks.
        self._isolate_heavy_files = isolate_heavy_files
        # Read from the listing task's DataContext on the first input, so it
        # reflects the dataset's execution options, including ordering that
        # ``zip()`` enables.
        self._preserve_order: Optional[bool] = None

        self._seen_bytes_by_path: dict = {}  # running w(f) per file
        self._output: Deque[Bin] = deque()  # sealed bins awaiting drain
        self._shared = _SharedBinPool(
            self._cap, self._output, max_shared_open_bins
        )  # non-isolated bins (mixed files)
        self._heavy = _SingleFileBinPool(self._cap, self._output)

    @property
    def requires_global_input(self) -> bool:
        return self._requires_global_input

    # === Feeding ===

    def add_input(self, input_manifest: FileManifest) -> None:
        if self._preserve_order is None:
            self._preserve_order = (
                DataContext.get_current().execution_options.preserve_order
            )
        for item in _bin_items(input_manifest):
            self._place(item)

    def _units(self, item: BinItem) -> List[int]:
        # The boundaries an item may be cut between, as unit sizes. A splittable
        # run (split_coalesced and more than one unit) yields one entry per
        # unit; anything else yields a single indivisible entry (the whole
        # item). Placement only ever cuts at unit boundaries.
        run = item.run
        if self._split_coalesced and run is not None and len(run.unit_ids) > 1:
            return list(run.unit_sizes)
        return [item.size_bytes]

    def _place(self, item: BinItem) -> None:
        if item.run is None and item.file.size is None:
            # A whole file of unknown size can't be budgeted against the
            # others, so it gets its own bin, one read task per file.
            if self._preserve_order:
                # Preserve the listing position instead of emitting this bin
                # ahead of the already-open ordered bin.
                self._heavy.flush()
            self._output.append(Bin((item,), 0))
            return
        if self._preserve_order:
            # Next fit: fill one open bin in listing order and seal it when the
            # next item doesn't fit, so bins and their rows keep listing order.
            if self._heavy.would_reorder(item):
                self._heavy.flush()
            self._pack(item, self._heavy)
            return
        item_bytes = item.size_bytes
        seen_bytes = self._seen_bytes_by_path.get(item.file.path, 0)
        self._seen_bytes_by_path[item.file.path] = seen_bytes + item_bytes

        if item_bytes > self._cap and len(self._units(item)) == 1:
            # Relaxation: an indivisible chunk bigger than a whole bin gets its own
            # bin. A splittable oversized run instead falls through and is cut into
            # bin-sized pieces by the placers.
            self._output.append(Bin((item,), item_bytes))
        elif seen_bytes < self._cap or not self._isolate_heavy_files:
            # Prefer keeping a light item whole; fall back to splitting it across
            # the shared bins. This also lets a first, splittable oversized
            # coalesced run fill residual shared-bin space. (With splitting off
            # the item is a single unit, so this reduces to the original First
            # Fit.)
            if not self._shared.try_whole(item):
                self._pack(item, self._shared)
        else:
            # Once earlier chunks from a file already fill a bin, route its
            # subsequent chunks to the heavy pool. This preserves per-file
            # isolation for large files while still allowing their first
            # splittable coalesced run to fill residual shared-bin capacity.
            self._heavy.switch_to(item.file.path)
            self._pack(item, self._heavy)

    def _pack(self, item: BinItem, pool: _BinPool) -> None:
        # Walk the item's units, handing each run the pool accepts to the bin it
        # picked. Cutting only at unit boundaries keeps every piece a run with
        # exact sizes and row counts.
        units = self._units(item)
        prefix_sums = _prefix_sums(units)
        start = 0
        while start < len(units):
            bin_, end = pool.acquire(prefix_sums, start)
            bin_.add(_subitem(item=item, prefix_sums=prefix_sums, start=start, end=end))
            pool.after_add(bin_)
            start = end

    # === Draining ===

    def has_partition(self) -> bool:
        return len(self._output) > 0

    def next_partition(self) -> FileManifest:
        bin_ = self._output.popleft()
        logger.debug(
            "Emitting bin with %d bytes: %s",
            bin_.total_bytes,
            [
                item.file.path
                if item.run is None
                else (item.file.path, item.run.unit_ids)
                for item in bin_.items
            ],
        )
        return self._bin_to_manifest(bin_)

    def finalize(self) -> None:
        # Flush everything still open, heavy bins first so they drain ahead of the
        # shared ones.
        self._heavy.flush()
        self._shared.flush()

    @staticmethod
    def _bin_to_manifest(bin_: Bin) -> FileManifest:
        # A whole-file item (no chunk metadata, or a run naming no units) is one
        # manifest row, as it came in; items repeating a path stay separate
        # rows, one per listed copy. A file's runs are unioned into one row per
        # group of pairwise-disjoint unit ranges: runs of a file listed once never
        # overlap, so they collapse to a single row, while a file the user
        # listed N times carries each unit id N times across its runs and
        # gets one row per copy — unioning those would silently drop the
        # repeats (the reader scans each row's unit set once). Within a copy,
        # stubbed runs (see ``FileChunk.matched_rows``) get a row of their own. Every row
        # keeps the on-disk file size the listing gave it; a run's bytes
        # live in its chunk metadata.
        files: List[FileInfo] = []
        chunk_metadatas: List[Optional[ChunkMetadata]] = []
        extra_columns: List[Optional[pa.Table]] = []
        runs_by_file: Dict[FileInfo, List[FileChunk]] = defaultdict(list)
        # A file can put several runs in one bin, and they merge into output
        # rows below. Every run of a file carries the same extra columns, even
        # across copies of a path listed more than once; keep the first.
        extra_columns_by_file: Dict[FileInfo, Optional[pa.Table]] = {}
        # Each output row's place in the bin: a whole-file row's own, a file's
        # merged runs' that of its first run. Rows keep that order, so a bin
        # packed in listing order reads in listing order.
        # This two-pass conversion intentionally appends whole-file rows while
        # collecting runs, then sorts all rows back to their original positions.
        # It is required for bins that mix runs and whole-file entries.
        positions: List[int] = []
        first_position_by_file: Dict[FileInfo, int] = {}
        for position, item in enumerate(bin_.items):
            if item.run is None or not item.run.unit_ids:
                positions.append(position)
                files.append(item.file)
                chunk_metadatas.append(
                    None if item.run is None else item.run.to_metadata()
                )
                extra_columns.append(item.extra_columns)
            else:
                runs_by_file[item.file].append(item.run)
                extra_columns_by_file.setdefault(item.file, item.extra_columns)
                first_position_by_file.setdefault(item.file, position)

        for file, runs in runs_by_file.items():
            for disjoint_runs in _group_disjoint_runs(runs):
                for merged in _merge_runs_by_stub(disjoint_runs):
                    positions.append(first_position_by_file[file])
                    files.append(file)
                    chunk_metadatas.append(merged.to_metadata())
                    extra_columns.append(extra_columns_by_file[file])
        order = sorted(range(len(files)), key=positions.__getitem__)
        files = [files[i] for i in order]
        chunk_metadatas = [chunk_metadatas[i] for i in order]
        extra_columns = [extra_columns[i] for i in order]
        # The bin's read task requests its runs' summed memory estimates; nothing
        # when the bin holds a whole file or a run without an estimate.
        runs = [item.run for item in bin_.items if item.run is not None]
        consumer_memory_bytes = (
            sum_peak_decoded_memory_bytes(runs)
            if len(runs) == len(bin_.items)
            else None
        )
        return FileManifest.construct_manifest(
            paths=[file.path for file in files],
            sizes=[file.size for file in files],
            chunk_metadatas=chunk_metadatas,
            consumer_memory_bytes=consumer_memory_bytes,
            extra_columns=_concat_extra_columns(extra_columns),
        )


def _concat_extra_columns(per_row: List[Optional[pa.Table]]) -> Optional[pa.Table]:
    """The bin's extra columns, one row per output row, or ``None`` for none."""
    # All-or-nothing: a bin can hold rows from several ``add_input`` calls, but
    # every manifest one source lists carries the same extra columns, built
    # with one explicit schema.
    present = [table for table in per_row if table is not None]
    if not present:
        return None
    assert len(present) == len(per_row), (
        f"{len(present)} of {len(per_row)} bin items carry extra columns; "
        "a manifest's rows either all have them or none do"
    )
    schema = present[0].schema
    assert all(table.schema.equals(schema) for table in present), (
        "a source's manifests must build their extra columns with one explicit "
        "schema, not one inferred from values"
    )
    # Each row arrived as its own one-row slice; merge them into one chunk per
    # column, since Ray serializes a column chunk by chunk.
    return transform_pyarrow.concat(present).combine_chunks()
