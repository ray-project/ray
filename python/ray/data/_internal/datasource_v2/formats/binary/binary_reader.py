"""``BinaryReader``: reads each file whole into one ``bytes`` row.

The simplest :class:`FileStreamReader`: a file is one row, and its contents
are the row. Opening, decompression, retries, the row limit, partition and
``path`` columns and the projection all come from the base class. Every file
holds exactly one row, so ``count()`` is answered from the listing through
:class:`FixedRowsPerFileMetadata`, as V1's ``_rows_per_file`` did.
"""

from typing import Iterator

import pyarrow as pa
from typing_extensions import override

from ray._private.utils import INT32_MAX
from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource.binary_datasource import BYTES_COLUMN_NAME
from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
    FixedRowsPerFileMetadata,
)
from ray.util.annotations import DeveloperAPI

BINARY_SCHEMA = pa.schema([pa.field(BYTES_COLUMN_NAME, pa.binary())])


@DeveloperAPI
class BinaryReader(FileStreamReader, FixedRowsPerFileMetadata):
    """Reads the files a manifest assigns to one task, one row per file.

    The ``bytes`` column is ``binary``. A file over 2 GiB doesn't fit a
    ``binary`` cell, so its row is ``large_binary``, as in V1.
    """

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        if not self._wants(BYTES_COLUMN_NAME):
            # ``bytes`` is projected away: keep the row, skip decoding it.
            yield pa.table({_BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(1)})
            return
        # Arrow wraps the buffer as the column's data, without copying it.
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
