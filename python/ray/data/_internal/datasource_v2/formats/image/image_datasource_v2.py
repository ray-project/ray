"""Concrete ``DataSourceV2`` for image files, behind ``read_images``."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Tuple, Union

import numpy as np
import pyarrow as pa
from typing_extensions import override

from ray.data._internal.datasource_v2.common.file_stream_datasource_v2 import (
    FileStreamDatasourceV2,
)
from ray.data._internal.datasource_v2.common.image_utils import decoded_image_spec
from ray.data._internal.datasource_v2.formats.image.image_reader import image_table
from ray.data._internal.datasource_v2.formats.image.image_scanner import ImageScanner
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.in_memory_size_estimator import (
    InMemorySizeEstimator,
)
from ray.data._internal.util import _check_import
from ray.data.datasource.file_based_datasource import FileShuffleConfig
from ray.data.datasource.partitioning import Partitioning
from ray.util.annotations import DeveloperAPI

if TYPE_CHECKING:
    from pyarrow.fs import FileSystem


class _FixedImageSizeEstimator(InMemorySizeEstimator):
    """Sizes every file as one decoded image of a known shape and dtype."""

    def __init__(self, bytes_per_image: int):
        self._bytes_per_image = bytes_per_image

    def estimate_in_memory_sizes(self, manifest: FileManifest) -> np.ndarray:
        return np.full(len(manifest), float(self._bytes_per_image))


@DeveloperAPI
class ImageDatasourceV2(FileStreamDatasourceV2):
    """V2 datasource that lists image files and decodes each into one row.

    If both ``size`` and ``mode`` are given, every image has the same shape and
    dtype. The schema is then known without opening a file. Otherwise the first
    block that is read sets the schema.
    """

    def __init__(
        self,
        paths: List[str],
        *,
        size: Optional[Tuple[int, int]] = None,
        mode: Optional[str] = None,
        filesystem: Optional["FileSystem"] = None,
        open_stream_args: Optional[Dict[str, Any]] = None,
        partitioning: Optional[Partitioning] = None,
        file_extensions: Optional[List[str]] = None,
        ignore_missing_paths: bool = False,
        include_paths: bool = False,
        shuffle: Optional[Union[Literal["files"], FileShuffleConfig]] = None,
    ):
        _check_import(self, module="PIL", package="Pillow")
        if size is not None and len(size) != 2:
            raise ValueError(
                "Expected `size` to contain two integers for height and width, "
                f"but got {len(size)} integers instead."
            )
        if size is not None and (size[0] <= 0 or size[1] <= 0):
            raise ValueError(
                f"Expected `size` to contain positive integers, but got {size} instead."
            )
        self._size = size
        self._mode = mode
        # The shape and dtype of every decoded image. ``None`` if they are not
        # the same for every image.
        self._decoded_spec = decoded_image_spec(size, mode)
        super().__init__(
            paths,
            name="ImageV2",
            filesystem=filesystem,
            open_stream_args=open_stream_args,
            partitioning=partitioning,
            file_extensions=file_extensions,
            ignore_missing_paths=ignore_missing_paths,
            include_paths=include_paths,
            shuffle=shuffle,
        )

    @override
    def _size_estimator(self) -> InMemorySizeEstimator:
        """Return the estimator that sizes read tasks.

        If both ``size`` and ``mode`` are given, each image is sized as
        ``height * width * bytes per pixel``. Otherwise the size on disk is used.
        """
        if self._decoded_spec is None:
            return super()._size_estimator()
        shape, dtype = self._decoded_spec
        return _FixedImageSizeEstimator(int(np.prod(shape)) * dtype.itemsize)

    @override
    def _infer_file_schema(self, sample: Optional[FileManifest]) -> Optional[pa.Schema]:
        if self._decoded_spec is None:
            return None
        shape, dtype = self._decoded_spec
        # Use the function the reader uses, so this schema matches the blocks.
        return image_table(np.zeros(shape, dtype=dtype)).schema

    @override
    def create_scanner(
        self,
        schema: Optional[pa.Schema],
        filesystem: Optional["FileSystem"] = None,
        **options: Any,
    ) -> ImageScanner:
        return ImageScanner(
            **self._scanner_kwargs(schema, filesystem, options),
            size=self._size,
            mode=self._mode,
        )
