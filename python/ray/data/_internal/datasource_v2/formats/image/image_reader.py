"""``ImageReader``: decodes each image file into one row with Pillow."""

from typing import Any, Iterator, Optional, Tuple

import numpy as np
import pyarrow as pa
from typing_extensions import override

from ray.data._internal.arrow_block import _BATCH_SIZE_PRESERVING_STUB_COL_NAME
from ray.data._internal.datasource_v2.common.file_stream_reader import (
    FileStreamReader,
    FixedRowsPerFileMetadata,
)
from ray.data._internal.datasource_v2.common.image_utils import decode_image
from ray.data.block import BlockAccessor
from ray.util.annotations import DeveloperAPI

IMAGE_COLUMN_NAME = "image"


def image_table(array: np.ndarray) -> pa.Table:
    """Return one row holding ``array`` in the ``image`` column."""
    return BlockAccessor.batch_to_block({IMAGE_COLUMN_NAME: array[np.newaxis]})


@DeveloperAPI
class ImageReader(FileStreamReader, FixedRowsPerFileMetadata):
    """Reads the files a manifest assigns to one task, one row per file."""

    num_threads_per_task = 8

    def __init__(
        self,
        *,
        size: Optional[Tuple[int, int]] = None,
        mode: Optional[str] = None,
        **kwargs: Any,
    ):
        super().__init__(**kwargs)
        self._size = size
        self._mode = mode

    @override
    def _read_stream(self, stream: pa.NativeFile, path: str) -> Iterator[pa.Table]:
        if not self._wants(IMAGE_COLUMN_NAME):
            yield pa.table({_BATCH_SIZE_PRESERVING_STUB_COL_NAME: pa.nulls(1)})
            return
        array = decode_image(stream.readall(), path, self._size, self._mode)
        yield image_table(array)
