"""``BinaryReader``: reads each file whole into one ``bytes`` row.

The simplest :class:`FileStreamReader`: a file is one row, and its contents
are the row. Opening, decompression, retries, the row limit, partition and
``path`` columns and the projection all come from the base class. Every file
holds exactly one row, so ``count()`` is answered from the listing through
:class:`FixedRowsPerFileMetadata`, as V1's ``_rows_per_file`` did.
"""

from typing import Iterator

import pyarrow as pa
from pyarrow.fs import LocalFileSystem
from typing_extensions import override

from ray._private.utils import INT32_MAX
from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
    FixedRowsPerFileMetadata,
)
from ray.data._internal.datasource_v2.common.open_stream import resolve_compression
from ray.util.annotations import DeveloperAPI

BYTES_COLUMN_NAME = "bytes"
BINARY_SCHEMA = pa.schema([pa.field(BYTES_COLUMN_NAME, pa.binary())])


@DeveloperAPI
class BinaryReader(FileStreamReader, FixedRowsPerFileMetadata):
    """Reads the files a manifest assigns to one task, one row per file.

    The ``bytes`` column is ``binary``. A file over 2 GiB doesn't fit a
    ``binary`` cell, so its row is ``large_binary``, as in V1. A read that
    doesn't select ``bytes`` opens no file.

    An uncompressed file is opened for random access: its size is then known,
    so it is read into one buffer. A compressed file, or one whose size the
    filesystem can't tell or reports as 0, is read as a stream, which holds
    about twice the file's size at its peak.
    """

    @override
    def _read_file(self, path: str) -> Iterator[pa.Table]:
        if self._wants(BYTES_COLUMN_NAME):
            yield from super()._read_file(path)
            return
        row = pa.table({_BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(1)})
        yield self._finish(row, path, 0)

    @override
    def _open_stream(self, path: str) -> pa.NativeFile:
        if resolve_compression(path, self._open_stream_args) is not None:
            return super()._open_stream(path)
        file = (self._filesystem or LocalFileSystem()).open_input_file(path)
        try:
            size_is_known = file.size() > 0
        except ValueError:
            size_is_known = False
        if size_is_known:
            return file
        # No size (an HTTP response without ``Content-Length``) or a size of 0
        # that isn't the content's (procfs): read to the end of a stream.
        file.close()
        return super()._open_stream(path)

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        data = stream.read_buffer()
        size = data.size
        if size > INT32_MAX:
            # Past ``binary``'s 32-bit offsets, as V1 upcasts such a row.
            value_type, offset_type = pa.large_binary(), pa.int64()
        else:
            value_type, offset_type = pa.binary(), pa.int32()
        offsets = pa.array([0, size], type=offset_type).buffers()[1]
        column = pa.Array.from_buffers(value_type, 1, [None, offsets, data])
        yield pa.table({BYTES_COLUMN_NAME: column})
