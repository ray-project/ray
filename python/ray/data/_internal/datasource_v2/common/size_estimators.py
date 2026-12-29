from typing import Optional

import numpy as np

from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.in_memory_size_estimator import (
    InMemorySizeEstimator,
)
from ray.data._internal.datasource_v2.interfaces.reader import Reader, guarded_read
from ray.data._internal.delegating_block_builder import DelegatingBlockBuilder
from ray.data.block import BlockAccessor
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
class SamplingInMemorySizeEstimator(InMemorySizeEstimator):
    """Estimates in-memory sizes by reading files.

    This class estimates the in-memory size of files by multiplying the on-disk
    size by an estimated encoding ratio. If an instance hasn't estimated an encoding
    ratio yet, it'll read a file to estimate it. Otherwise, it'll use the previously
    estimated encoding ratio.

    TODO: This approach doesn't work well for formats that produce multiple batches
    (because we assume a 1:1 encoding ratio) or for formats that vary in encoding
    ratios (e.g. videos).
    """

    def __init__(self, reader: Reader[FileManifest]):
        self._reader = reader

        self._encoding_ratio = None

    def estimate_in_memory_sizes(self, manifest: FileManifest) -> np.ndarray:
        """Return each row's estimated in-memory size.

        A row whose file size is unknown (``NaN`` in ``file_sizes``) gets a
        ``NaN`` estimate, which the partitioner treats as unknown.
        """
        file_sizes = manifest.file_sizes
        known = ~np.isnan(file_sizes.astype(float))
        assert np.all(file_sizes[known] >= 0)

        for path, file_size in zip(manifest.paths[known], file_sizes[known]):
            if self._encoding_ratio is None:
                # Estimating the encoding ratio can be expensive since it requires
                # reading the file. So, we only estimate the encoding ratio if we don't
                # already have one.
                self._encoding_ratio = self._estimate_encoding_ratio(path, file_size)
                break

        if self._encoding_ratio is None:
            # If we couldn't estimate the encoding ratio, assume a 1:1 encoding ratio.
            return file_sizes
        else:
            return file_sizes * self._encoding_ratio

    def _estimate_encoding_ratio(
        self,
        path: str,
        file_size: int,
    ) -> Optional[float]:
        """Estimate the encoding ratio (in-memory size / on-disk size) for a file.

        Args:
            path: The path to the file.
            file_size: The on-disk size of the file/chunk in bytes.

        Returns:
            The estimated encoding ratio of the file, or `None` if the ratio can't
            be estimated.
        """
        # If the file is empty, we can't estimate the encoding ratio.
        if not file_size:
            return None

        # Use ``None`` chunk metadata: the size estimator reads the file whole
        # to estimate the encoding ratio; chunk-level splitting is irrelevant here.
        manifest = FileManifest.construct_manifest(
            paths=[path],
            sizes=[file_size],
            chunk_metadatas=[None],
        )
        batches = guarded_read(self._reader, manifest)

        try:
            first_batch = next(batches)
        except StopIteration:
            # If there's no data, we can't estimate the encoding ratio.
            return None

        try:
            # Try to read a second batch. If it succeeds, it means the file contains
            # multiple batches.
            next(batches)
        except StopIteration:
            # Each file contains exactly one batch.
            builder = DelegatingBlockBuilder()
            builder.add_batch(first_batch)
            block = builder.build()

            in_memory_size = BlockAccessor.for_block(block).size_bytes()
        else:
            # Each file contains multiple batches.
            #
            # NOTE: To avoid reading the entire file to estimate the encoding ratio,
            # we assume the file is 1:1 encoded. We can't return `None` because if
            # all files contain multiple batches, then we'd try to re-estimate the
            # encoding ratio for every file, and that'd be very expensive.
            in_memory_size = file_size

        return in_memory_size / file_size


@DeveloperAPI
class OnDiskSizeEstimator(InMemorySizeEstimator):
    """Estimates each row's in-memory size as its bytes on disk.

    A chunk row weighs its own ``size_bytes``, not its whole file's size.
    V1 sizes CSV and JSON reads by on-disk bytes the same way, and nothing
    is read to estimate. A row whose file size is unknown (``NaN`` in
    ``file_sizes``) gets a ``NaN`` estimate, which the partitioner treats as
    unknown.
    """

    def estimate_in_memory_sizes(self, manifest: FileManifest) -> np.ndarray:
        return np.array(
            [
                file_size if metadata is None else metadata["size_bytes"]
                for file_size, metadata in zip(
                    manifest.file_sizes, manifest.file_chunk_metadatas
                )
            ],
            dtype=np.float64,
        )
