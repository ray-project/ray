"""Reads each Iceberg delete file once per read.

A position delete file holds ``(file_path, pos)`` rows: row ``pos`` of data file
``file_path`` is deleted. ``ArrowScan`` decodes a data file's delete files each
time it reads that file, so a delete file named by N data files is decoded N
times. Here each is decoded once:

- The listing decodes the position delete files that two or more data files
  name (``decode_listed_deletes``), since those data files may land in
  different read tasks. Each manifest row carries one bitmap of its own file's
  rows they delete, or null.
- The listing reads only the footer of each Puffin file, which says where each
  data file's deletion vector (Iceberg v3: a Roaring bitmap of one data file's
  deleted rows) sits. The row carries that byte range, and the read task reads
  only those bytes.
- A read task decodes the rest (``ReadTaskDeletes``), each once, and drops each
  after the last data file that needs it.

``decode_delete_file`` reads only a delete file's ``file_path`` and ``pos``
columns and keeps the wanted data files' positions. Avro and ORC delete files go
through PyIceberg's ``_read_deletes``.
"""

from __future__ import annotations

import array
import bisect
import collections
import os
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Dict,
    FrozenSet,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
)

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ray.data._internal.util import MiB, NumBytes

if TYPE_CHECKING:
    from pyiceberg.io import FileIO
    from pyiceberg.manifest import DataFile
    from pyiceberg.table import FileScanTask
    from pyroaring import BitMap64

# Bytes a decoded position takes: Iceberg's ``pos`` is an int64.
BYTES_PER_POSITION = 8

# The most decoded positions, in bytes, the listing task holds; past it, read
# tasks decode the remaining shared delete files. 32M deleted rows, and about
# twice that at the listing's peak, with the manifests' copy.
_MAX_LISTING_DECODE_BYTES: NumBytes = 256 * MiB

# Puffin layout, https://iceberg.apache.org/puffin-spec/. A file ends with its
# footer's size (4 bytes), flags (4) and magic (4).
_PUFFIN_TRAILER_BYTES = 12
_PUFFIN_FOOTER_SIZE_BYTES = 4
# A deletion vector blob is its length (4 bytes), magic (4), bitmap and CRC-32
# checksum (4).
_VECTOR_HEADER_BYTES = 8
_VECTOR_CHECKSUM_BYTES = 4
# The blob properties naming the data file a deletion vector belongs to, and
# how many rows it deletes.
_REFERENCED_DATA_FILE_PROPERTY = "referenced-data-file"
_CARDINALITY_PROPERTY = "cardinality"


@dataclass(frozen=True)
class DeletionVector:
    """Where one data file's deletion vector sits in its Puffin file."""

    path: str
    # Byte range of the bitmap, without the blob's header and checksum.
    offset: int
    length: int
    # The rows it deletes.
    cardinality: int


@dataclass(frozen=True)
class ListedDeletes:
    """For one data file: the delete files the listing read, the rows they
    delete from it, and where its deletion vectors sit."""

    # Paths of the delete files the listing read; the read task skips them.
    delete_files: FrozenSet[str]
    # The rows the listed position delete files delete, or None if none.
    deleted_rows: Optional["BitMap64"] = None
    # The data file's deletion vectors; Iceberg allows at most one.
    deletion_vectors: Tuple[DeletionVector, ...] = ()


NO_LISTED_DELETES = ListedDeletes(delete_files=frozenset())


def decode_listed_deletes(
    *, io: "FileIO", tasks: Sequence["FileScanTask"]
) -> Dict[str, ListedDeletes]:
    """Decode, once each, the position delete files that two or more of
    ``tasks`` name, and find where each deletion vector sits.

    1. Map each delete file to the data files naming it.
    2. Keep the position delete files named by two or more, in order, while
       their rows fit in ``_MAX_LISTING_DECODE_BYTES``. Read tasks decode the
       rest.
    3. In parallel, decode the kept ones and read each Puffin file's footer.
    4. Merge each data file's positions into one bitmap.

    Args:
        io: The table's ``FileIO``.
        tasks: Every scan task of the read, one per data file.

    Returns:
        Per data file path, the delete files read for it, the rows they delete
        and its deletion vectors. A data file naming none of them is absent.
    """
    from pyiceberg.manifest import FileFormat
    from pyiceberg.utils.concurrent import ExecutorFactory
    from pyroaring import BitMap64

    delete_files: Dict[str, "DataFile"] = {}
    # Delete file path -> the data files naming it.
    data_paths_naming: Dict[str, Set[str]] = collections.defaultdict(set)
    for task in tasks:
        for delete_file in task.delete_files:
            delete_files[delete_file.file_path] = delete_file
            data_paths_naming[delete_file.file_path].add(task.file.file_path)
    puffin_paths = [
        path
        for path, delete_file in delete_files.items()
        if delete_file.file_format == FileFormat.PUFFIN
    ]
    budget_bytes = _MAX_LISTING_DECODE_BYTES
    shared_paths = []
    for path, data_paths in data_paths_naming.items():
        if delete_files[path].file_format == FileFormat.PUFFIN:
            continue
        size_bytes = delete_files[path].record_count * BYTES_PER_POSITION
        if len(data_paths) > 1 and size_bytes <= budget_bytes:
            shared_paths.append(path)
            budget_bytes -= size_bytes

    executor = ExecutorFactory.get_or_create()
    decoded = executor.map(
        lambda path: decode_delete_file(
            io=io, delete_file=delete_files[path], data_paths=data_paths_naming[path]
        ),
        shared_paths,
    )
    vectors = executor.map(
        lambda path: _find_deletion_vectors(
            io=io, path=path, data_paths=data_paths_naming[path]
        ),
        puffin_paths,
    )
    read_files: Dict[str, Set[str]] = collections.defaultdict(set)
    deleted_rows: Dict[str, BitMap64] = collections.defaultdict(BitMap64)
    deletion_vectors: Dict[str, List[DeletionVector]] = collections.defaultdict(list)
    for path, positions in zip(shared_paths, decoded):
        for data_path in data_paths_naming[path]:
            read_files[data_path].add(path)
            if data_path in positions:
                # pyroaring reads an ``array.array`` fast but iterates numpy.
                # Positions are never negative, so int64 bytes read as uint64.
                deleted_rows[data_path].update(
                    array.array("Q", positions[data_path].to_numpy().tobytes())
                )
    for path, vectors_in_file in zip(puffin_paths, vectors):
        for data_path in data_paths_naming[path]:
            read_files[data_path].add(path)
        for data_path, vector in vectors_in_file.items():
            deletion_vectors[data_path].append(vector)
    return {
        data_path: ListedDeletes(
            delete_files=frozenset(paths),
            deleted_rows=deleted_rows.get(data_path) or None,
            deletion_vectors=tuple(deletion_vectors.get(data_path, ())),
        )
        for data_path, paths in read_files.items()
    }


def _find_deletion_vectors(
    *, io: "FileIO", path: str, data_paths: AbstractSet[str]
) -> Dict[str, DeletionVector]:
    """Where Puffin file ``path`` holds ``data_paths``' deletion vectors.

    PyIceberg drops a deletion vector's offset when it plans, so this reads the
    file's footer, which lists every blob's byte range, and nothing else.
    """
    from pyiceberg.table.puffin import Footer

    with io.new_input(path).open() as f:
        size = f.seek(0, os.SEEK_END)
        f.seek(size - _PUFFIN_TRAILER_BYTES)
        footer_size = int.from_bytes(
            f.read(_PUFFIN_FOOTER_SIZE_BYTES), byteorder="little"
        )
        f.seek(size - _PUFFIN_TRAILER_BYTES - footer_size)
        footer = Footer.model_validate_json(f.read(footer_size))
    vectors = {}
    for blob in footer.blobs:
        data_path = blob.properties[_REFERENCED_DATA_FILE_PROPERTY]
        if data_path in data_paths:
            if blob.compression_codec is not None:
                raise ValueError(f"Compressed deletion vector in {path}")
            vectors[data_path] = DeletionVector(
                path=path,
                offset=blob.offset + _VECTOR_HEADER_BYTES,
                length=blob.length - _VECTOR_HEADER_BYTES - _VECTOR_CHECKSUM_BYTES,
                cardinality=int(blob.properties[_CARDINALITY_PROPERTY]),
            )
    return vectors


def _read_deletion_vector(*, io: "FileIO", vector: DeletionVector) -> "BitMap64":
    """Read one deletion vector's bitmap, and only its bytes."""
    from pyroaring import BitMap64

    with io.new_input(vector.path).open() as f:
        f.seek(vector.offset)
        return BitMap64.deserialize(f.read(vector.length))


class ReadTaskDeletes:
    """The positions each of one read task's data files loses.

    Decodes each delete file the listing didn't, once, when the first data file
    naming it is read, and drops it after the last. When a data file is read,
    reads its deletion vectors and turns them, with the listing's bitmap of its
    deleted rows, into positions.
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
        # Per task, its delete files the listing didn't read.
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
        listed = self._listed[index]
        rows = listed.deleted_rows
        for vector in listed.deletion_vectors:
            bitmap = _read_deletion_vector(io=self._io, vector=vector)
            rows = bitmap if rows is None else rows | bitmap
        if rows is not None:
            positions = np.frombuffer(rows.to_array(), np.uint64).view(np.int64)
            deleted.append(pa.chunked_array([pa.array(positions)]))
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
