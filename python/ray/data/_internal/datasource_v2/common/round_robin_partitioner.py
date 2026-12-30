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
from ray.data._internal.weighted_round_robin import WeightedRoundRobinPartitioner
from ray.data.context import DataContext

logger = logging.getLogger(__name__)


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

    This algorithm ensures that each block contains [min_bucket_size, max_bucket_size]
    worth of files.  It's a deterministic algorithm, but it doesn't maintain the order
    of the input paths unless the read preserves order, which selects one bucket.
    """

    def __init__(
        self,
        in_memory_size_estimator: InMemorySizeEstimator,
        *,
        hints: PartitionHints,
    ):
        self._in_memory_size_estimator = in_memory_size_estimator
        self._hints = hints

    def for_listing_shard(self) -> "RoundRobinPartitioner":
        minimum = self._hints.min_bucket_size_for_shards
        if minimum is None or minimum == self._hints.min_bucket_size:
            return self
        return RoundRobinPartitioner(
            self._in_memory_size_estimator,
            hints=replace(self._hints, min_bucket_size=minimum),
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
            in_memory_size_estimates,
        ):
            # A file of unknown size has a ``NaN`` (or ``None``) estimate.
            # Passing ``None`` spreads such files across buckets instead of
            # counting them as zero bytes, which would pile them all into one
            # read task. ``x != x`` is true only for ``NaN``.
            self._partitioner.add_item(
                (file_path, file_size, file_chunk_metadata),
                None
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
