import functools
import logging
from dataclasses import replace

from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
    FilePartitioner,
    PartitionHints,
)
from ray.data._internal.datasource_v2.interfaces.in_memory_size_estimator import (
    InMemorySizeEstimator,
)
from ray.data._internal.util import MiB, NumBytes
from ray.data._internal.weighted_round_robin import WeightedRoundRobinPartitioner
from ray.data.context import DataContext

logger = logging.getLogger(__name__)

# Assumed decoded size when an estimate is missing. Two such files fill a
# bucket at the default 128 MiB target block size.
_DEFAULT_UNKNOWN_FILE_SIZE_BYTES: NumBytes = 64 * MiB


class RoundRobinPartitioner(FilePartitioner):
    """Partitions input paths into blocks based on the in-memory size of files.

    This partitioning ensures read tasks effectively utilize the cluster and
    produce appropriately-sized blocks

    **Steps:**
        1. Initialize empty buckets.
        2. Iterate through input blocks and add paths to buckets. For each path:
            - If the current bucket falls below `min_bucket_size`, add the path and don't move
              to the next bucket.
            - If the current bucket exceeds `min_bucket_size` but not `max_bucket_size`,
              add the path and move to the next bucket.
            - If the current bucket exceeds `max_bucket_size`, yield the paths as a block, clear
              the bucket, and move to the next bucket.
        3. Yield any remaining paths in the buckets as blocks.

    An individual file can exceed the maximum, and a final bucket can be
    smaller than the minimum. A read that preserves order uses one bucket.
    Multiple buckets can reorder the input files.

    When a decoded size estimate is missing, use the datasource's
    ``default_unknown_file_size_bytes`` (64 MiB by default). An explicit
    ``DataContext.unknown_file_size_estimate_bytes`` takes precedence.
    """

    def __init__(
        self,
        in_memory_size_estimator: InMemorySizeEstimator,
        *,
        hints: PartitionHints,
        default_unknown_file_size_bytes: float = _DEFAULT_UNKNOWN_FILE_SIZE_BYTES,
    ):
        self._in_memory_size_estimator = in_memory_size_estimator
        fallback = hints.unknown_file_size_estimate_bytes
        if fallback is None:
            fallback = default_unknown_file_size_bytes
        if not (fallback > 0):
            raise ValueError(
                "The size estimate for files without a size must be positive, "
                f"got {fallback!r}"
            )
        self._unknown_file_size_estimate_bytes = fallback
        self._hints = hints

    def for_listing_shard(self) -> "RoundRobinPartitioner":
        minimum = self._hints.min_bucket_size_for_shards
        if minimum is None or minimum == self._hints.min_bucket_size:
            return self
        return RoundRobinPartitioner(
            self._in_memory_size_estimator,
            hints=replace(self._hints, min_bucket_size=minimum),
            default_unknown_file_size_bytes=self._unknown_file_size_estimate_bytes,
        )

    @functools.cached_property
    def _partitioner(self) -> WeightedRoundRobinPartitioner:
        # Built on first use, in the listing task, so it sees the dataset's
        # execution options rather than those current when the read was created.
        preserve_order = DataContext.get_current().execution_options.preserve_order
        # One bucket fills in listing order; several deal files round-robin.
        return WeightedRoundRobinPartitioner(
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
        for (
            file_path,
            file_size,
            file_chunk_metadata,
            in_memory_size_estimate,
        ) in zip(
            input_manifest.paths,
            input_manifest.file_sizes,
            input_manifest.file_chunk_metadatas,
            # Plain Python numbers. A missing estimate is None or NaN (x != x)
            # and weighs the fallback; the file keeps its listed size.
            in_memory_size_estimates.tolist(),
        ):
            self._partitioner.add_item(
                (file_path, file_size, file_chunk_metadata),
                self._unknown_file_size_estimate_bytes
                if in_memory_size_estimate is None
                or in_memory_size_estimate != in_memory_size_estimate
                else in_memory_size_estimate,
            )

    def has_partition(self) -> bool:
        return self._partitioner.has_partition()

    @property
    def num_buckets(self) -> int:
        return self._partitioner.num_buckets

    def next_partition(self) -> FileManifest:
        partition = self._partitioner.next_partition()
        paths, file_sizes, file_chunk_metadatas = zip(*partition)
        return FileManifest.construct_manifest(
            paths=list(paths),
            sizes=list(file_sizes),
            chunk_metadatas=list(file_chunk_metadatas),
        )

    def finalize(self):
        self._partitioner.finalize()
