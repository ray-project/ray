"""The NumPy ``Scanner``: the read's options plus the optimizer's pushdowns."""

from dataclasses import dataclass
from typing import Optional

from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_scanner import (
    FileStreamScanner,
)
from ray.data._internal.datasource_v2.formats.numpy.numpy_reader import NumpyReader
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class NumpyScanner(FileStreamScanner):
    """Scanner for ``.npy`` files on DataSource V2.

    Supports column pruning, a per-task row limit and partition pruning.
    Filter pushdown is not claimed.
    """

    max_header_size: Optional[int] = None

    @override
    def create_reader(self) -> NumpyReader:
        return NumpyReader(
            max_header_size=self.max_header_size, **self._reader_kwargs()
        )
