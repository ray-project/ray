"""Reads each split CSV file's first block, to name and type its chunks' columns.

Mirrors ``parquet/footer_reader.py``: a plain class, run as a pool of Ray
actors (see :data:`HeaderReaderActor`) so header IO spreads across the
cluster instead of bottlenecking the listing task.
"""

from __future__ import annotations

import copy
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Iterable, List

import pyarrow as pa
import pyarrow.csv as pcsv

import ray
from ray.data._internal.datasource_v2.common.line_chunking import read_line_aligned
from ray.data._internal.datasource_v2.formats.csv.csv_file_reader import (
    csv_file_format,
    invalid_csv_error,
)

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem

    from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo


logger = logging.getLogger(__name__)


class HeaderReader:
    """Reads one CSV file's first block and returns its columns' names and types.

    Each :meth:`read_headers` actor call reads a batch of files' headers
    concurrently. A ``RetryingPyFileSystem`` supplies the transient-error
    retries; Ray restarts the actor and re-runs its batch on death or OOM, up
    to the indexer's ``max_restarts``/``max_task_retries``.
    """

    def __init__(
        self,
        *,
        filesystem: "FileSystem",
        read_options: pcsv.ReadOptions,
        parse_options: pcsv.ParseOptions,
        convert_options: pcsv.ConvertOptions,
        io_concurrency: int,
    ):
        """Initialize.

        Args:
            filesystem: Filesystem to read headers through, typically a
                ``RetryingPyFileSystem`` wrapping the resolved one.
            read_options: The read's options.
            parse_options: The read's options.
            convert_options: The read's options. ``include_columns`` is ignored,
                since it would drop names from a header.
            io_concurrency: Header reads to run at once per batch.
        """
        self._filesystem = filesystem
        self._read_options = read_options
        self._parse_options = parse_options
        self._convert_options = copy.copy(convert_options)
        self._convert_options.include_columns = []
        self._io_concurrency = io_concurrency

    @ray.method()
    def read_headers(self, files: "Iterable[FileInfo]") -> List[pa.Schema]:
        """Return the schema of each file's first block, in input order."""
        files = list(files)
        if not files:
            return []
        with ThreadPoolExecutor(
            max_workers=min(self._io_concurrency, len(files))
        ) as pool:
            return list(pool.map(self.read_header, files))

    def read_header(self, file_info: "FileInfo") -> pa.Schema:
        """Return the names and types pyarrow infers from one file's first block."""
        assert file_info.size is not None
        end = min(self._read_options.block_size, file_info.size)
        with self._filesystem.open_input_file(file_info.path) as file:
            block, _ = read_line_aligned(
                file, start=0, end=end, file_size=file_info.size
            )
        # Built here, since a pickled format loses its ``invalid_row_handler``.
        file_format = csv_file_format(
            self._read_options, self._parse_options, self._convert_options
        )
        try:
            return file_format.inspect(pa.py_buffer(block))
        except pa.ArrowInvalid as e:
            raise invalid_csv_error(file_info.path, e) from e


HeaderReaderActor = ray.remote(HeaderReader)
