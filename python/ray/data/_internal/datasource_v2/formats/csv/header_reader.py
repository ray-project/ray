"""Reads each split CSV file's header line, to name its chunks' columns.

Mirrors ``parquet/footer_reader.py``: a plain class, run as a pool of Ray
actors (see :data:`HeaderReaderActor`) so header IO spreads across the
cluster instead of bottlenecking the listing task.
"""

from __future__ import annotations

import io
import logging
from codecs import BOM_UTF8
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Iterable, List, Optional

import pyarrow as pa
import pyarrow.dataset as pds

import ray
from ray.data._internal.util import KiB, MiB

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem

    from ray.data._internal.datasource_v2.interfaces.file_indexer import FileInfo


logger = logging.getLogger(__name__)

_INITIAL_HEADER_PROBE_BYTES = 64 * KiB
_MAX_HEADER_PROBE_BYTES = 1 * MiB


def _read_header_for_first_chunk(
    file: io.BufferedReader[Any], chunk_size: int, ignore_empty_lines: bool
) -> Optional[bytes]:
    """Read the first chunk's header, or defer to the whole-file parser."""
    if not ignore_empty_lines:
        # An empty first record can name a single column.
        return file.readline()

    probe_size = _INITIAL_HEADER_PROBE_BYTES
    block = file.read(probe_size)
    offset = 0
    # Skip a file BOM when it belongs to an empty first record.
    if block.startswith((BOM_UTF8 + b"\r", BOM_UTF8 + b"\n")):
        offset = len(BOM_UTF8)
        block = block[offset:]

    while block:
        # Spaces and tabs can be column names and must reach Arrow.
        skipped = len(block) - len(block.lstrip(b"\r\n"))
        # Arrow skips both CR and LF, but read_line_aligned extends the first
        # chunk through the first LF at or beyond its last byte.
        last_lf = block.rfind(b"\n", 0, skipped)
        if last_lf != -1 and offset + last_lf + 1 >= chunk_size:
            return None
        if skipped < len(block):
            newline = block.find(b"\n", skipped)
            if newline == -1:
                header = block[skipped:] + file.readline()
            else:
                header = block[skipped : newline + 1]
            # Keep a BOM in a later column name when Arrow inspects it in isolation.
            if (offset or skipped) and header.startswith(BOM_UTF8):
                return b"\n" + header
            return header

        # Long runs of blank lines would otherwise need many small remote reads.
        offset += len(block)
        probe_size = min(probe_size * 2, _MAX_HEADER_PROBE_BYTES)
        remaining = chunk_size - offset
        block = file.read(min(probe_size, remaining) if remaining > 0 else probe_size)
    return None


class HeaderReader:
    """Reads one CSV file's header line and returns its column names.

    Each :meth:`read_headers` actor call reads a batch of files' headers
    concurrently. A ``RetryingPyFileSystem`` supplies the transient-error
    retries; Ray restarts the actor and re-runs its batch on death or OOM, up
    to the indexer's ``max_restarts``/``max_task_retries``.
    """

    def __init__(
        self,
        *,
        filesystem: "FileSystem",
        file_format: pds.CsvFileFormat,
        chunk_size: int,
        io_concurrency: int,
    ):
        """Initialize.

        Args:
            filesystem: Filesystem to read headers through, typically a
                ``RetryingPyFileSystem`` wrapping the resolved one.
            file_format: Format built with default convert options, so
                ``include_columns`` can't drop names from a header.
            chunk_size: First chunk's size in bytes before line alignment.
            io_concurrency: Header reads to run at once per batch.
        """
        self._filesystem = filesystem
        self._file_format = file_format
        self._chunk_size = chunk_size
        self._io_concurrency = io_concurrency

    @ray.method()
    def read_headers(self, files: "Iterable[FileInfo]") -> List[Optional[List[str]]]:
        """Return column names or a whole-file fallback for each file, in order."""
        files = list(files)
        if not files:
            return []
        with ThreadPoolExecutor(
            max_workers=min(self._io_concurrency, len(files))
        ) as pool:
            return list(pool.map(self.read_header, files))

    def read_header(self, file_info: "FileInfo") -> Optional[List[str]]:
        """Return the header's names, or ``None`` to read this file whole."""
        with io.BufferedReader(
            self._filesystem.open_input_file(file_info.path),
            buffer_size=_INITIAL_HEADER_PROBE_BYTES,
        ) as file:
            header = _read_header_for_first_chunk(
                file,
                self._chunk_size,
                self._file_format.parse_options.ignore_empty_lines,
            )
        if header is None:
            return None
        return self._file_format.inspect(pa.py_buffer(header)).names


HeaderReaderActor = ray.remote(HeaderReader)
