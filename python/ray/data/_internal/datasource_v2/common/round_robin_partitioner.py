import functools
import logging
from collections import deque
from typing import Optional

from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    ChunkMetadata,
    FileManifest,
)
from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
    FilePartitioner,
    PartitionHints,
)
from ray.data._internal.datasource_v2.interfaces.in_memory_size_estimator import (
    InMemorySizeEstimator,
)
from ray.data._internal.weighted_round_robin import WeightedRoundRobinPartitioner
from ray.data.context import DataContext

logger = logging.getLogger(__name__)

_MAX_UNKNOWN_FILES_PER_PARTITION = 64
_ManifestRow = tuple[str, Optional[int], Optional[ChunkMetadata]]


class RoundRobinPartitioner(FilePartitioner):
    """Group files with estimated in-memory sizes into weighted round-robin buckets.

    Files without a size estimate start in batches of one. Each full batch
    doubles the next batch size up to 64 files. Each input manifest emits its
    remaining unknown files so reads can start while listing continues.
    A single bucket groups only consecutive unknown files to preserve order.
    """

    def __init__(
        self,
        in_memory_size_estimator: InMemorySizeEstimator,
        *,
        hints: PartitionHints,
    ):
        self._in_memory_size_estimator = in_memory_size_estimator
        self._hints = hints
        self._ready: deque[list[_ManifestRow]] = deque()
        self._unknown_batch_size = 1

    @functools.cached_property
    def _partitioner(self) -> WeightedRoundRobinPartitioner:
        # Built on first use, in the listing task, so it sees the dataset's
        # execution options rather than those current when the read was created.
        preserve_order = DataContext.get_current().execution_options.preserve_order
        # One bucket fills in listing order; several deal files round-robin.
        return WeightedRoundRobinPartitioner[_ManifestRow](
            min_bucket_size=self._hints.min_bucket_size,
            max_bucket_size=self._hints.max_bucket_size,
            num_buckets=1 if preserve_order else self._hints.num_buckets,
        )

    def add_input(self, input_manifest: FileManifest):
        # ``next_partition`` rebuilds rows from the three required columns only.
        assert input_manifest.extra_columns is None, (
            "RoundRobinPartitioner would drop the manifest's extra columns; "
            "return an OnlineBinPacker from get_file_partitioner instead"
        )
        in_memory_size_estimates = (
            self._in_memory_size_estimator.estimate_in_memory_sizes(input_manifest)
        )
        single_bucket = self.num_buckets == 1
        unknown_files: list[_ManifestRow] = []
        for path, size, chunk_metadata, estimate in zip(
            input_manifest.paths,
            input_manifest.file_sizes,
            input_manifest.file_chunk_metadatas,
            in_memory_size_estimates,
        ):
            row = (path, size, chunk_metadata)
            # A missing estimate can be None or NaN.
            if estimate is None or estimate != estimate:
                if single_bucket and not unknown_files:
                    # Any buffered known files precede this unknown batch.
                    self._partitioner.finalize()
                unknown_files.append(row)
                if len(unknown_files) == self._unknown_batch_size:
                    self._queue_unknown_batch(unknown_files)
                    unknown_files = []
                    self._unknown_batch_size = min(
                        2 * self._unknown_batch_size, _MAX_UNKNOWN_FILES_PER_PARTITION
                    )
            else:
                if unknown_files and single_bucket:
                    self._queue_unknown_batch(unknown_files)
                    unknown_files = []
                self._partitioner.add_item(row, estimate)

        # Let reads start even if the next listing manifest is delayed.
        if unknown_files:
            self._queue_unknown_batch(unknown_files)

    def _queue_unknown_batch(self, files: list[_ManifestRow]) -> None:
        # Weighted partitions already emitted precede this batch. Later ones
        # stay in the weighted partitioner until the next batch or are read directly.
        while self._partitioner.has_partition():
            self._ready.append(self._partitioner.next_partition())
        self._ready.append(files)

    def has_partition(self) -> bool:
        return bool(self._ready) or self._partitioner.has_partition()

    @property
    def num_buckets(self) -> int:
        return self._partitioner.num_buckets

    def next_partition(self) -> FileManifest:
        partition = (
            self._ready.popleft() if self._ready else self._partitioner.next_partition()
        )
        paths, file_sizes, file_chunk_metadatas = zip(*partition)
        return FileManifest.construct_manifest(
            paths=list(paths),
            sizes=list(file_sizes),
            chunk_metadatas=list(file_chunk_metadatas),
        )

    def finalize(self):
        self._partitioner.finalize()
