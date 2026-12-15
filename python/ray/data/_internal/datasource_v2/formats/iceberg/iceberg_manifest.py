"""The Iceberg per-file state that travels from listing to reading.

``FileManifest`` is the only payload the framework moves between ``ListFiles``
and ``ReadFiles``, and its three built-in columns (path, size, chunk metadata)
describe a plain file. An Iceberg read also needs each data file's delete
files, partition values and residual filter, which only the listing task (the
one that called ``plan_files()``) has seen.

Each row's chunk metadata is the whole file as one ``FileChunk``, sized as the
file's decoded bytes for the columns read, which is what ``OnlineBinPacker``
budgets on, as it does Parquet's row groups. Every Parquet file is sized as
its ``record_count`` times the most decoded bytes per row among a few sampled
footers (``iceberg_footer_sizing``); any other file, or every file when none
was sampled, from ``column_sizes`` (``_estimate_inmemory_file_size``). Each row
requests ``_MEMORY_PER_DECODED_BYTE`` times its size as memory. Its
``fully_matched`` flag says the file's ``record_count`` is exact after the
filter (``iceberg_row_match``).

Each manifest row also carries the planned PyIceberg ``FileScanTask``
itself, pickled with Ray's ``cloudpickle`` as V1's read tasks are, and the
reader hands the unpickled task to ``ArrowScan`` unchanged. Carrying the task
rather than rebuilding it from typed columns keeps this module off PyIceberg's
internal constructors (``DataFile``, ``Record``), which change between
releases. Listing and reading run in one cluster, so both sides use the same
PyIceberg version.

The pickle is zlib-compressed, since a partition's data files often share the
same delete files and each row carries its own copy.

Each row also carries the delete files the listing read for its data file,
the positions they delete from it, as Arrow lists, and its deletion vector's
bitmap, or null (``iceberg_delete_files``), so the reader skips reading them.
Its memory request adds 8 bytes per position the read task can hold for the
file (those, its deletion vector's, plus up to the file's row count from its
other delete files), and the peak of decoding those other delete files, each
split among the data files naming it.
"""

from __future__ import annotations

import math
import zlib
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
)

import pyarrow as pa

from ray import cloudpickle
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_delete_files import (
    BYTES_PER_POSITION,
    NO_LISTED_DELETES,
    ListedDeletes,
)
from ray.data._internal.datasource_v2.formats.iceberg.iceberg_utils import (
    _estimate_inmemory_file_size,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FileChunk,
    FileManifest,
)
from ray.data._internal.untrusted_unpickling import allow_unsafe_unpickling

if TYPE_CHECKING:
    from fractions import Fraction

    from pyiceberg.table import FileScanTask

# The planned ``FileScanTask``, pickled.
SCAN_TASK_COLUMN_NAME = "__ib_scan_task"
# The delete files the listing read for the row's data file.
LISTED_DELETE_FILES_COLUMN_NAME = "__ib_listed_delete_files"
# The positions those delete files remove from the row's data file.
LISTED_POSITIONS_COLUMN_NAME = "__ib_listed_positions"
# The row's data file's deletion vector bitmap, or null.
LISTED_DELETION_VECTOR_COLUMN_NAME = "__ib_listed_deletion_vector"

# A read task's memory request per decoded byte it reads.
_MEMORY_PER_DECODED_BYTE = 3
# Peak bytes per delete-file row while ``decode_delete_file`` decodes it,
# measured at 20-28.
_DECODE_BYTES_PER_DELETE_ROW = 24


def manifest_from_scan_tasks(
    tasks: Sequence["FileScanTask"],
    *,
    projected_field_ids: Optional[Set[int]] = None,
    sampled_bytes_per_row: Optional["Fraction"] = None,
    fully_matched: Optional[Sequence[bool]] = None,
    reads_no_columns: bool = False,
    listed_deletes: Optional[Mapping[str, ListedDeletes]] = None,
    data_files_naming: Optional[Mapping[str, int]] = None,
) -> FileManifest:
    """Encode PyIceberg scan tasks as one manifest block, one row per task.

    Args:
        tasks: The planned scan tasks, one per data file.
        projected_field_ids: Primitive field ids the read decodes, the keys of
            ``column_sizes``; ``None`` for every column. Sizes each row for the
            bin packer.
        sampled_bytes_per_row: The most decoded bytes per row among a few
            sampled Parquet footers (``iceberg_footer_sizing``); each Parquet
            file is sized as that times its ``record_count``. Without it, or
            for any other file, the ``column_sizes`` estimate stands.
        fully_matched: Per task, whether every row passes the filter. ``None``
            marks no task.
        reads_no_columns: Whether the read decodes no column (``count()``).
            The reader then opens no ``fully_matched`` file, so such a row is
            sized by its own bytes.
        listed_deletes: Per data file path, the delete files the listing read,
            their positions and its deletion vector (``decode_listed_deletes``).
        data_files_naming: Per delete file path, how many of the read's data
            files name it. ``None`` charges each its whole decode.

    Returns:
        A manifest with one row per task, in order.
    """
    from pyiceberg.manifest import FileFormat

    if fully_matched is None:
        fully_matched = [False] * len(tasks)
    listed_per_task = [
        (listed_deletes or {}).get(task.file.file_path, NO_LISTED_DELETES)
        for task in tasks
    ]
    pickled_tasks = [zlib.compress(cloudpickle.dumps(task), 1) for task in tasks]
    chunks: List[Optional[Dict[str, Any]]] = []
    for task, pickled, matched, listed in zip(
        tasks, pickled_tasks, fully_matched, listed_per_task
    ):
        if reads_no_columns and matched:
            size_bytes = len(pickled)
        elif (
            sampled_bytes_per_row is not None
            and task.file.file_format == FileFormat.PARQUET
        ):
            size_bytes = math.ceil(sampled_bytes_per_row * task.file.record_count)
        else:
            size_bytes = _estimate_inmemory_file_size(task.file, projected_field_ids)
        # One unit per file: an Iceberg read unit is a whole file.
        chunks.append(
            FileChunk(
                unit_ids=(),
                num_rows=task.file.record_count,
                size_bytes=size_bytes,
                peak_decoded_memory_bytes=size_bytes * _MEMORY_PER_DECODED_BYTE
                + _delete_memory_bytes(
                    task=task,
                    listed=listed,
                    data_files_naming=data_files_naming or {},
                ),
                fully_matched=matched,
            ).to_metadata()
        )
    return FileManifest.construct_manifest(
        paths=[task.file.file_path for task in tasks],
        sizes=[task.file.file_size_in_bytes for task in tasks],
        chunk_metadatas=chunks,
        extra_columns=pa.table(
            {
                # 64-bit offsets, since a packed bin's tasks can pass binary's
                # 2 GiB limit.
                SCAN_TASK_COLUMN_NAME: pa.array(pickled_tasks, type=pa.large_binary()),
                LISTED_DELETE_FILES_COLUMN_NAME: pa.array(
                    [sorted(listed.delete_files) for listed in listed_per_task],
                    type=pa.list_(pa.string()),
                ),
                LISTED_POSITIONS_COLUMN_NAME: _list_array(
                    arrays=[listed.positions for listed in listed_per_task]
                ),
                LISTED_DELETION_VECTOR_COLUMN_NAME: pa.array(
                    [listed.deletion_vector for listed in listed_per_task],
                    type=pa.large_binary(),
                ),
            }
        ),
    )


def scan_tasks_from_manifest(manifest: FileManifest) -> Iterator["FileScanTask"]:
    """Unpickle each manifest row's scan task, in row order."""
    for data in manifest.as_block()[SCAN_TASK_COLUMN_NAME].to_pylist():
        # Ray pickled these on the driver, so they may be unpickled inside the
        # read's guard. Yield outside the block so the consumer stays guarded.
        with allow_unsafe_unpickling():
            task = cloudpickle.loads(zlib.decompress(data))
        yield task


def listed_deletes_from_manifest(manifest: FileManifest) -> Iterator[ListedDeletes]:
    """Each manifest row's listed deletes, in row order."""
    block = manifest.as_block()
    assert isinstance(block, pa.Table)
    for record_batch in block.to_batches():
        delete_files = record_batch.column(LISTED_DELETE_FILES_COLUMN_NAME)
        positions = record_batch.column(LISTED_POSITIONS_COLUMN_NAME)
        vectors = record_batch.column(LISTED_DELETION_VECTOR_COLUMN_NAME)
        for index in range(record_batch.num_rows):
            yield ListedDeletes(
                delete_files=frozenset(delete_files[index].as_py()),
                positions=pa.chunked_array([positions[index].values]),
                deletion_vector=vectors[index].as_py(),
            )


def _delete_memory_bytes(
    *,
    task: "FileScanTask",
    listed: ListedDeletes,
    data_files_naming: Mapping[str, int],
) -> int:
    """Memory a read task needs for ``task``'s deletes: the positions it holds,
    plus decoding the delete files the listing didn't."""
    from pyiceberg.manifest import FileFormat

    own = [d for d in task.delete_files if d.file_path not in listed.delete_files]
    # A deletion vector's row count is its exact number of positions.
    vector_rows = sum(
        d.record_count
        for d in task.delete_files
        if d.file_format == FileFormat.PUFFIN and d.file_path in listed.delete_files
    )
    held = (
        len(listed.positions)
        + vector_rows
        + min(task.file.record_count, sum(d.record_count for d in own))
    )
    decoding = sum(d.record_count // data_files_naming.get(d.file_path, 1) for d in own)
    return BYTES_PER_POSITION * held + _DECODE_BYTES_PER_DELETE_ROW * decoding


def _list_array(*, arrays: List[pa.ChunkedArray]) -> pa.ListArray:
    """One list per array, without copying the values to Python."""
    offsets = [0]
    for array in arrays:
        offsets.append(offsets[-1] + len(array))
    chunks = [chunk for array in arrays for chunk in array.chunks]
    values = pa.chunked_array(chunks, pa.int64()).combine_chunks()
    return pa.ListArray.from_arrays(pa.array(offsets, pa.int32()), values)
