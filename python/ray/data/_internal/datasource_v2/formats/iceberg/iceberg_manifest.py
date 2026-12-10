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
    Optional,
    Sequence,
    Set,
)

import pyarrow as pa

from ray import cloudpickle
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

# A read task's memory request per decoded byte it reads.
_MEMORY_PER_DECODED_BYTE = 3


def manifest_from_scan_tasks(
    tasks: Sequence["FileScanTask"],
    *,
    projected_field_ids: Optional[Set[int]] = None,
    sampled_bytes_per_row: Optional["Fraction"] = None,
    fully_matched: Optional[Sequence[bool]] = None,
    reads_no_columns: bool = False,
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

    Returns:
        A manifest with one row per task, in order.
    """
    from pyiceberg.manifest import FileFormat

    if fully_matched is None:
        fully_matched = [False] * len(tasks)
    pickled_tasks = [zlib.compress(cloudpickle.dumps(task), 1) for task in tasks]
    chunks: List[Optional[Dict[str, Any]]] = []
    for task, pickled, matched in zip(tasks, pickled_tasks, fully_matched):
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
                peak_decoded_memory_bytes=size_bytes * _MEMORY_PER_DECODED_BYTE,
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
            }
        ),
    )


def scan_tasks_from_manifest(manifest: FileManifest) -> Iterator["FileScanTask"]:
    """Unpickle each manifest row's scan task, in row order."""
    for data in manifest.as_block()[SCAN_TASK_COLUMN_NAME].to_pylist():
        # Rows ``iceberg_parquet_route`` listed carry none.
        assert data is not None, "a row-group run has no scan task"
        # Ray pickled these on the driver, so they may be unpickled inside the
        # read's guard. Yield outside the block so the consumer stays guarded.
        with allow_unsafe_unpickling():
            task = cloudpickle.loads(zlib.decompress(data))
        yield task
