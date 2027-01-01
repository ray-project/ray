"""The image ``Scanner``: the read's options plus the optimizer's pushdowns."""

from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple

from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_scanner import (
    FileStreamScanner,
)
from ray.data._internal.datasource_v2.formats.image.image_reader import ImageReader
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
@dataclass(frozen=True)
class ImageScanner(FileStreamScanner):
    """Scanner for image files on DataSource V2.

    Supports column pruning, a per-task row limit and partition pruning.

    Attributes:
        size: ``(height, width)`` to resize every image to, or ``None``.
        mode: Pillow mode to convert every image to, or ``None``.
    """

    size: Optional[Tuple[int, int]] = None
    mode: Optional[str] = None

    @override
    def create_reader(self) -> ImageReader:
        kwargs: Dict[str, Any] = self._reader_kwargs()
        return ImageReader(size=self.size, mode=self.mode, **kwargs)
