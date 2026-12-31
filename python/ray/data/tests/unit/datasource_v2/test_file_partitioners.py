import sys
from unittest.mock import MagicMock

import numpy as np
import pyarrow as pa
import pytest

from ray.data._internal.datasource_v2.common.listing_utils import (
    partition_files,
    partition_files_per_task,
)
from ray.data._internal.datasource_v2.common.round_robin_partitioner import (
    RoundRobinPartitioner,
)
from ray.data._internal.datasource_v2.common.size_estimators import (
    OnDiskSizeEstimator,
    SamplingInMemorySizeEstimator,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import (
    FILE_CHUNK_METADATA_COLUMN_NAME,
    FILE_SIZE_COLUMN_NAME,
    PATH_COLUMN_NAME,
    FileManifest,
)
from ray.data._internal.datasource_v2.interfaces.file_partitioner import (
    PartitionHints,
)
from ray.data._internal.datasource_v2.interfaces.in_memory_size_estimator import (
    InMemorySizeEstimator,
)
from ray.data._internal.util import MiB
from ray.data._internal.weighted_round_robin import WeightedRoundRobinPartitioner
from ray.data.context import DataContext


@pytest.mark.parametrize(
    "num_paths, preserve_order, expected_partitions",
    (
        # These diagrams represent the state before leftover paths are yielded. Each
        # column represent a bucket, the height represent the max bucket size, and
        # numbers represent paths. There are two buckets, the min bucket size is 1, and
        # the max bucket size is 3.
        #
        # | | | |  Yeilds [1].
        # | | | |
        # |1| | |
        [1, False, [["1"]]],
        # | | | |  Move to the second bucket because ther first one exceeds the min
        # | | | |  bucket size (1).
        # |1| |2|
        [2, False, [["1"], ["2"]]],
        # | | | |  Spread paths round robin. Ends on the second bucket, so a reused
        # | | | |  partitioner that kept its position would emit these swapped.
        # |3| | |
        # |1| |2|
        [3, False, [["1", "3"], ["2"]]],
        # |5| | |    | | | |  Continue spreading paths because all buckets contain the
        # |3| |4| -> | | |4|  min bucket size. Once the first bucket is full, yield the
        # |1| |2|    | | |2|  paths, clear the bucket, and move to the second bucket.
        [5, False, [["1", "3", "5"], ["2", "4"]]],
        # | | |6|    | | | |  The second bucket is full, so we yield the paths, clear
        # | | |4| -> | | | |  the bucket, and move back to the first.
        # | | |2|    | | | |
        [6, False, [["1", "3", "5"], ["2", "4", "6"]]],
        # | | | |  Repeat.
        # | | | |
        # |7| | |
        [7, False, [["1", "3", "5"], ["2", "4", "6"], ["7"]]],
        pytest.param(
            7, True, [["1", "2", "3"], ["4", "5", "6"], ["7"]], id="preserve-order"
        ),
    ),
)
def test_round_robin_partitioner_produces_correct_partitions(
    num_paths, preserve_order, expected_partitions, monkeypatch
):
    input_table = pa.Table.from_pydict(
        {
            PATH_COLUMN_NAME: [str(i) for i in range(1, num_paths + 1)],
            FILE_SIZE_COLUMN_NAME: [1] * num_paths,
            FILE_CHUNK_METADATA_COLUMN_NAME: [None] * num_paths,
        }
    )

    class StubInMemorySizeEstimator(InMemorySizeEstimator):
        def estimate_in_memory_sizes(
            self,
            manifest,
        ) -> np.ndarray:
            return np.ones(len(manifest))

    partitioner = RoundRobinPartitioner(
        in_memory_size_estimator=StubInMemorySizeEstimator(),
        hints=PartitionHints(min_bucket_size=1, max_bucket_size=3, num_buckets=2),
    )
    # Set after construction: the listing task reads it on first input.
    monkeypatch.setattr(
        DataContext.get_current().execution_options, "preserve_order", preserve_order
    )
    # An actor runs every listing task with one transform, and a re-listing for
    # lineage reconstruction must repeat the first listing, so run it twice.
    partition_task_files = partition_files_per_task(partitioner)
    for _ in range(2):
        outputs = partition_task_files(iter([input_table]), MagicMock())
        partitions = [output[PATH_COLUMN_NAME].to_pylist() for output in outputs]
        assert partitions == expected_partitions


@pytest.mark.parametrize("sampling", [False, True], ids=["on_disk", "sampling"])
def test_unknown_file_sizes_emit_during_listing(sampling):
    reader = MagicMock()
    estimator = (
        SamplingInMemorySizeEstimator(reader) if sampling else OnDiskSizeEstimator()
    )

    # With 200 buckets, the 201st 64 MiB estimate fills the first 128 MiB bucket.
    def listing():
        yield FileManifest.construct_manifest(
            paths=[str(i) for i in range(201)],
            sizes=[None] * 201,
            chunk_metadatas=[None] * 201,
        ).as_block()
        raise AssertionError("Expected a partition before listing continued")

    partitioner = RoundRobinPartitioner(
        estimator,
        hints=PartitionHints(
            min_bucket_size=MiB, max_bucket_size=128 * MiB, num_buckets=200
        ),
    )
    outputs = iter(partition_files(listing(), MagicMock(), partitioner))
    first = FileManifest(next(outputs))
    assert first.paths.tolist() == ["0", "200"]
    reader.read.assert_not_called()


@pytest.mark.parametrize(
    "user_estimate, expected_groups",
    [
        pytest.param(None, [["a", "b", "c"]], id="datasource_default"),
        pytest.param(3.5, [["a", "b"], ["c"]], id="fractional_override"),
    ],
)
def test_unknown_file_size_estimate_precedence(user_estimate, expected_groups):
    manifest = FileManifest.construct_manifest(
        paths=["a", "b", "c"], sizes=[None] * 3, chunk_metadatas=[None] * 3
    )
    partitioner = RoundRobinPartitioner(
        OnDiskSizeEstimator(),
        hints=PartitionHints(
            min_bucket_size=1,
            max_bucket_size=7,
            num_buckets=1,
            unknown_file_size_estimate_bytes=user_estimate,
        ),
        default_unknown_file_size_bytes=2,
    )
    outputs = partition_files([manifest.as_block()], MagicMock(), partitioner)
    assert [FileManifest(block).paths.tolist() for block in outputs] == expected_groups


def test_listing_shard_keeps_datasource_unknown_size_estimate():
    manifest = FileManifest.construct_manifest(
        paths=["a", "b", "c"], sizes=[None] * 3, chunk_metadatas=[None] * 3
    )
    partitioner = RoundRobinPartitioner(
        OnDiskSizeEstimator(),
        hints=PartitionHints(
            min_bucket_size=0,
            max_bucket_size=8,
            num_buckets=2,
            min_bucket_size_for_shards=4,
        ),
        default_unknown_file_size_bytes=2,
    )
    shard = partitioner.for_listing_shard()
    outputs = partition_files([manifest.as_block()], MagicMock(), shard)
    assert [FileManifest(block).paths.tolist() for block in outputs] == [
        ["a", "b"],
        ["c"],
    ]


@pytest.mark.parametrize(
    "invalid", [0, -1, float("nan")], ids=["zero", "negative", "nan"]
)
def test_invalid_unknown_file_size_estimate(invalid):
    hints = PartitionHints(1, 8, 1, unknown_file_size_estimate_bytes=invalid)
    with pytest.raises(ValueError, match=f"must be positive, got {invalid!r}"):
        RoundRobinPartitioner(OnDiskSizeEstimator(), hints=hints)


def test_weighted_round_robin_partitioner_can_emit_before_overflow():
    partitioner = WeightedRoundRobinPartitioner(
        num_buckets=1,
        min_bucket_size=1,
        max_bucket_size=3,
        emit_before_overflow=True,
    )

    partitioner.add_item("a", 2)
    partitioner.add_item("b", 2)

    assert partitioner.has_partition()
    assert partitioner.next_partition() == ["a"]

    partitioner.finalize()
    assert partitioner.has_partition()
    assert partitioner.next_partition() == ["b"]


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
