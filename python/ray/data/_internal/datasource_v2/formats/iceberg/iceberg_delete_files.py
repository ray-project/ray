"""Decodes each Iceberg position delete file once: in the listing, or in a read task.

A position delete file holds ``(file_path, pos)`` rows: row ``pos`` of data file
``file_path`` is deleted. One file can name a single data file, or every data
file of a partition. PyIceberg's ``ArrowScan`` decodes a data file's delete
files each time it reads that file, so a delete file named by N data files is
decoded N times.

Where each delete file is decoded:

    listing task: delete files that 2+ of the scan's data files name
        -> decoded once, in parallel (``decode_shared_delete_files``)
        -> each manifest row carries only its own data file's positions
    read task: every other delete file of its data files
        -> decoded once per read task (``ReadTaskDeletes``)
        -> dropped after the last data file that needs it

A shared delete file's data files can land in different read tasks, so only
the listing can decode it once for the whole read. A delete file named by one
data file is decoded once wherever it is decoded, so the listing leaves it to
the read task: decoding it there runs in parallel across the cluster instead
of before any read starts.

The listing holds every position it decodes until the manifests are built, so
it decodes shared delete files only up to ``_MAX_LISTING_DECODE_BYTES``; read
tasks decode the rest. A read task then reads the data files sharing such a
delete file back to back, so it holds the file only while they read.

``decode_delete_file`` reads a Parquet delete file's ``file_path`` and ``pos``
columns only, keeps ``file_path`` dictionary-encoded and selects rows by
dictionary index, and skips row groups whose ``file_path`` bounds hold none of
the wanted data files. It returns only those data files' positions. Other
formats (Puffin deletion vectors) go through PyIceberg's ``_read_deletes``.
"""

from __future__ import annotations

import bisect
import collections
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Dict,
    FrozenSet,
    List,
    Mapping,
    Sequence,
    Set,
    Tuple,
)

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ray.data._internal.util import MiB, NumBytes

if TYPE_CHECKING:
    from pyiceberg.io import FileIO
    from pyiceberg.manifest import DataFile
    from pyiceberg.table import FileScanTask

# Bytes a decoded position takes: Iceberg's ``pos`` is an int64.
BYTES_PER_POSITION = 8

# The most decoded positions, in bytes, the listing task holds; past it, read
# tasks decode the remaining shared delete files. 32M deleted rows, and about
# twice that at the listing's peak, with the manifests' copy.
_MAX_LISTING_DECODE_BYTES: NumBytes = 256 * MiB


@dataclass(frozen=True)
class ListedDeletes:
    """What the listing decoded for one data file."""

    # The delete files the listing decoded; the read task skips them.
    delete_files: FrozenSet[str]
    # The positions those delete files remove from the data file, int64.
    positions: pa.ChunkedArray


NO_LISTED_DELETES = ListedDeletes(
    delete_files=frozenset(), positions=pa.chunked_array([], pa.int64())
)


def decode_shared_delete_files(
    *, io: "FileIO", tasks: Sequence["FileScanTask"]
) -> Dict[str, ListedDeletes]:
    """Decode, once each, the delete files that two or more of ``tasks`` name.

    Args:
        io: The table's ``FileIO``.
        tasks: Every scan task of the read, one per data file.

    Returns:
        Per data file path, the delete files decoded for it and their
        positions. A data file naming none of them is absent.
    """
    from pyiceberg.utils.concurrent import ExecutorFactory

    delete_files: Dict[str, "DataFile"] = {}
    # Delete file path -> the data files naming it.
    data_paths_naming: Dict[str, Set[str]] = collections.defaultdict(set)
    for task in tasks:
        for delete_file in task.delete_files:
            delete_files[delete_file.file_path] = delete_file
            data_paths_naming[delete_file.file_path].add(task.file.file_path)
    budget_bytes = _MAX_LISTING_DECODE_BYTES
    shared_paths = []
    for path, data_paths in data_paths_naming.items():
        size_bytes = delete_files[path].record_count * BYTES_PER_POSITION
        if len(data_paths) > 1 and size_bytes <= budget_bytes:
            shared_paths.append(path)
            budget_bytes -= size_bytes
    if not shared_paths:
        return {}

    decoded = ExecutorFactory.get_or_create().map(
        lambda path: decode_delete_file(
            io=io, delete_file=delete_files[path], data_paths=data_paths_naming[path]
        ),
        shared_paths,
    )
    decoded_files: Dict[str, Set[str]] = collections.defaultdict(set)
    chunks: Dict[str, List[pa.Array]] = collections.defaultdict(list)
    for path, positions in zip(shared_paths, decoded):
        for data_path in data_paths_naming[path]:
            decoded_files[data_path].add(path)
            if data_path in positions:
                chunks[data_path].extend(positions[data_path].chunks)
    return {
        data_path: ListedDeletes(
            delete_files=frozenset(paths),
            positions=pa.chunked_array(chunks[data_path], pa.int64()),
        )
        for data_path, paths in decoded_files.items()
    }


class ReadTaskDeletes:
    """The positions each of one read task's data files loses.

    Decodes each delete file the listing didn't, once, when the first data file
    naming it is read, and drops it after the last.
    """

    def __init__(
        self,
        *,
        io: "FileIO",
        tasks: Sequence["FileScanTask"],
        listed: Sequence[ListedDeletes],
    ):
        self._io = io
        self._tasks = tasks
        self._listed = listed
        # Per task, its delete files the listing didn't decode.
        self._own_delete_files: List[List["DataFile"]] = [
            [
                d
                for d in task.delete_files
                if d.file_path not in listed_for_task.delete_files
            ]
            for task, listed_for_task in zip(tasks, listed)
        ]
        # Delete file path -> the data files of this read task that name it.
        self._data_paths_naming: Dict[str, Set[str]] = collections.defaultdict(set)
        for task, task_delete_files in zip(tasks, self._own_delete_files):
            for delete_file in task_delete_files:
                self._data_paths_naming[delete_file.file_path].add(task.file.file_path)
        self.read_order = _order_by_shared_deletes(
            own_delete_files=self._own_delete_files
        )
        # Delete file path -> index of the last task in ``read_order`` naming it.
        self._last_use = {
            delete_file.file_path: index
            for index in self.read_order
            for delete_file in self._own_delete_files[index]
        }
        # Delete file path -> data file path -> positions.
        self._held: Dict[str, Mapping[str, pa.ChunkedArray]] = {}

    def positions(self, *, index: int) -> List[pa.ChunkedArray]:
        """The positions the ``index``-th task's delete files remove."""
        from pyiceberg.utils.concurrent import ExecutorFactory

        not_decoded = [
            d for d in self._own_delete_files[index] if d.file_path not in self._held
        ]
        decoded = ExecutorFactory.get_or_create().map(
            lambda delete_file: decode_delete_file(
                io=self._io,
                delete_file=delete_file,
                data_paths=self._data_paths_naming[delete_file.file_path],
            ),
            not_decoded,
        )
        for delete_file, positions in zip(not_decoded, decoded):
            self._held[delete_file.file_path] = positions
        data_path = self._tasks[index].file.file_path
        deleted = [
            self._held[d.file_path][data_path]
            for d in self._own_delete_files[index]
            if data_path in self._held[d.file_path]
        ]
        deleted.append(self._listed[index].positions)
        # Empty arrays dropped: any array at all stops PyIceberg pushing the
        # row filter into the Parquet scan.
        return [positions for positions in deleted if len(positions)]

    def release(self, *, index: int) -> None:
        """Drop the delete files the ``index``-th task was the last to need."""
        for delete_file in self._own_delete_files[index]:
            if self._last_use[delete_file.file_path] == index:
                self._held.pop(delete_file.file_path, None)


def _order_by_shared_deletes(
    *, own_delete_files: Sequence[Sequence["DataFile"]]
) -> List[int]:
    """Task indexes, with tasks sharing a delete file next to each other.

    A stable sort, so tasks sharing none keep their order.
    """
    tasks_naming = collections.Counter(
        d.file_path for delete_files in own_delete_files for d in delete_files
    )

    def shared_paths(index: int) -> Tuple[str, ...]:
        return tuple(
            sorted(
                d.file_path
                for d in own_delete_files[index]
                if tasks_naming[d.file_path] > 1
            )
        )

    return sorted(range(len(own_delete_files)), key=shared_paths)


def decode_delete_file(
    *, io: "FileIO", delete_file: "DataFile", data_paths: AbstractSet[str]
) -> Mapping[str, pa.ChunkedArray]:
    """The positions ``delete_file`` removes from each of ``data_paths``.

    Args:
        io: The table's ``FileIO``.
        delete_file: A position delete file.
        data_paths: The data files whose positions to keep.

    Returns:
        Per data file path in ``data_paths`` that the delete file names, its
        deleted positions as int64.
    """
    from pyiceberg.manifest import FileFormat

    if delete_file.file_format != FileFormat.PARQUET:
        from pyiceberg.io.pyarrow import _read_deletes

        decoded = _read_deletes(io=io, data_file=delete_file)
        return {path: decoded[path] for path in data_paths if path in decoded}

    sorted_data_paths = sorted(data_paths)
    chunks: Dict[str, List[pa.Array]] = collections.defaultdict(list)
    with io.new_input(delete_file.file_path).open(seekable=True) as f:
        parquet = pq.ParquetFile(f, read_dictionary=["file_path"])
        metadata = parquet.metadata
        path_column = next(
            i
            for i in range(metadata.num_columns)
            if metadata.schema.column(i).path == "file_path"
        )
        for row_group in range(metadata.num_row_groups):
            stats = metadata.row_group(row_group).column(path_column).statistics
            if stats is not None and stats.has_min_max and isinstance(stats.min, str):
                # Skip row groups naming none of ``data_paths``.
                first = bisect.bisect_left(sorted_data_paths, stats.min)
                if (
                    first == len(sorted_data_paths)
                    or sorted_data_paths[first] > stats.max
                ):
                    continue
            table = parquet.read_row_group(row_group, columns=["file_path", "pos"])
            for record_batch in table.to_batches():
                paths = record_batch.column("file_path")
                if not pa.types.is_dictionary(paths.type):
                    paths = paths.dictionary_encode()
                pos = record_batch.column("pos")
                for index, path in enumerate(paths.dictionary.to_pylist()):
                    if path in data_paths:
                        # pyrefly: ignore[missing-attribute]  # pc functions are runtime-generated.
                        mask = pc.equal(
                            paths.indices, pa.scalar(index, paths.indices.type)
                        )
                        chunks[path].append(pos.filter(mask))
    return {
        path: pa.chunked_array(arrays, pa.int64()) for path, arrays in chunks.items()
    }
