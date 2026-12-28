"""Kafka on the DataSource V2 read path.

The ``ListFiles`` task lists the topics' partitions and resolves each one's
``start_offset`` and ``end_offset`` to an ``[start, end)`` range. Each
non-empty range is one manifest row and one read task, which reads the range
with confluent-kafka.

A continuous read (``read_kafka(trigger="continuous")``) calls
``KafkaIndexer.list_new`` in a task every poll interval instead. It lists each
partition from the offset the previous poll ended at to the current high
watermark, so a backlog stays in Kafka until the read catches up.

Pushdowns: none. ``KafkaScanner`` implements no column pruning, filter,
partition or limit pushdown, so Ray applies them after the read.
"""

import logging
from datetime import datetime
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    Optional,
    Tuple,
    Union,
)

import pyarrow as pa

from ray.data._internal.datasource.kafka_datasource import (
    KAFKA_MSG_SCHEMA,
    KAFKA_QUERY_OFFSET_TIMEOUT_S,
    KafkaAuthConfig,
    PerPartitionOffsets,
    _build_consumer_config_for_read,
    _check_offset_partitions_exist,
    _list_topic_partitions,
    _partition_offset,
    _read_partition,
    _resolve_offsets,
    _validate_read_args,
)
from ray.data._internal.datasource_v2.interfaces.continuous_listing import (
    SupportsContinuousListing,
)
from ray.data._internal.datasource_v2.interfaces.datasource_v2 import (
    DatasourceCategory,
    DataSourceWithMetadata,
)
from ray.data._internal.datasource_v2.interfaces.file_indexer import (
    FileIndexer,
    FileInfo,
)
from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.data._internal.datasource_v2.interfaces.reader import Reader
from ray.data._internal.datasource_v2.interfaces.scanner import Scanner
from ray.data._internal.util import _check_import
from ray.data.context import DataContext

if TYPE_CHECKING:
    from confluent_kafka import Consumer

logger = logging.getLogger(__name__)

# Manifest columns that carry one partition's offset range to its read task.
_TOPIC_COLUMN = "__kafka_topic"
_PARTITION_COLUMN = "__kafka_partition"
_START_OFFSET_COLUMN = "__kafka_start_offset"
_END_OFFSET_COLUMN = "__kafka_end_offset"
_OFFSET_RANGE_SCHEMA = pa.schema(
    [
        (_TOPIC_COLUMN, pa.string()),
        (_PARTITION_COLUMN, pa.int32()),
        (_START_OFFSET_COLUMN, pa.int64()),
        (_END_OFFSET_COLUMN, pa.int64()),
    ]
)

# ``(topic, partition, start, end)``: offsets ``[start, end)`` of one partition.
OffsetRange = Tuple[str, int, int, int]
# Each partition's next offset to read, as a continuous read polls.
Positions = Dict[Tuple[str, int], int]


def partition_path(topic: str, partition: int) -> str:
    """The manifest path, and read unit id, of one partition."""
    return f"kafka://{topic}/{partition}"


def offset_range_manifest(offset_range: OffsetRange) -> FileManifest:
    """A one-row manifest that tells a read task which offsets to read."""
    topic, partition, start, end = offset_range
    return FileManifest.construct_manifest(
        paths=[partition_path(topic, partition)],
        # Unknown until read: message sizes vary.
        sizes=[None],
        chunk_metadatas=[None],
        extra_columns=pa.Table.from_pylist(
            [
                {
                    _TOPIC_COLUMN: topic,
                    _PARTITION_COLUMN: partition,
                    _START_OFFSET_COLUMN: start,
                    _END_OFFSET_COLUMN: end,
                }
            ],
            schema=_OFFSET_RANGE_SCHEMA,
        ),
    )


class KafkaConnection:
    """What a task needs to open a consumer.

    The consumer config can hold credentials, so ``repr`` shows none of it.
    Ray Data exports scanner and indexer ``repr``s as operator metadata.
    """

    def __init__(
        self,
        bootstrap_servers: List[str],
        kafka_auth_config: Optional[KafkaAuthConfig],
        consumer_config: Optional[Dict[str, Any]],
    ):
        self._bootstrap_servers = bootstrap_servers
        self._kafka_auth_config = kafka_auth_config
        self._consumer_config = consumer_config

    def consumer(self) -> "Consumer":
        """Open a consumer. The caller closes it."""
        from confluent_kafka import Consumer

        return Consumer(
            _build_consumer_config_for_read(
                self._bootstrap_servers,
                self._kafka_auth_config,
                self._consumer_config,
            )
        )

    def __repr__(self) -> str:
        return "KafkaConnection(<hidden>)"


def resolve_offset_ranges(
    consumer: "Consumer",
    topics: List[str],
    start_offset: Union[int, datetime, Literal["earliest"], PerPartitionOffsets],
    end_offset: Union[int, datetime, Literal["latest"], PerPartitionOffsets],
) -> List[OffsetRange]:
    """Resolve ``start_offset`` and ``end_offset`` for every partition of
    ``topics``.

    Args:
        consumer: Consumer to ask for partitions and watermarks.
        topics: Topic names.
        start_offset: ``read_kafka``'s ``start_offset``.
        end_offset: ``read_kafka``'s ``end_offset``.

    Returns:
        One offset range per partition, in listing order, empty ones included.

    Raises:
        ValueError: If a topic or a partition named in a per-partition offset
            doesn't exist, or a partition's start is past its end.
    """
    from confluent_kafka import TopicPartition

    topic_partitions = _list_topic_partitions(consumer, topics)
    _check_offset_partitions_exist(topic_partitions, start_offset, end_offset)
    offset_ranges = []
    for topic, partition in topic_partitions:
        start, end = _resolve_offsets(
            consumer,
            TopicPartition(topic, partition),
            _partition_offset(start_offset, topic, partition, "earliest"),
            _partition_offset(end_offset, topic, partition, "latest"),
        )
        offset_ranges.append((topic, partition, start, end))
    return offset_ranges


def new_offset_ranges(
    consumer: "Consumer", topics: List[str], positions: Positions
) -> List[OffsetRange]:
    """List each partition from its position to its high watermark.

    A partition without a position appeared after the read started and is read
    from its earliest offset.

    Args:
        consumer: Consumer to ask for partitions and watermarks.
        topics: Topic names.
        positions: Each partition's next offset to read.

    Returns:
        One offset range per partition, in listing order, empty ones included.

    Raises:
        ValueError: If a partition's high watermark is below its position,
            which happens when a topic is deleted and created again.
    """
    from confluent_kafka import TopicPartition

    offset_ranges = []
    for topic, partition in _list_topic_partitions(consumer, topics):
        low, high = consumer.get_watermark_offsets(
            TopicPartition(topic, partition), timeout=KAFKA_QUERY_OFFSET_TIMEOUT_S
        )
        start = positions.get((topic, partition), low)
        if start > high:
            raise ValueError(
                f"Partition {partition} of topic {topic} ends at offset {high}, "
                f"but this read already reached offset {start}. Was the topic "
                "deleted and created again?"
            )
        if start < low:
            logger.warning(
                f"Offsets {start} to {low - 1} of partition {partition} in topic "
                f"{topic} were deleted, probably by Kafka retention, before this "
                f"read got to them. Reading from offset {low}."
            )
            start = low
        offset_ranges.append((topic, partition, start, high))
    return offset_ranges


class KafkaIndexer(FileIndexer, SupportsContinuousListing):
    """Emit one manifest per partition with messages to read.

    Runs in tasks, so the driver never connects to Kafka.
    """

    def __init__(
        self,
        connection: KafkaConnection,
        topics: List[str],
        start_offset: Union[int, datetime, Literal["earliest"], PerPartitionOffsets],
        end_offset: Union[int, datetime, Literal["latest"], PerPartitionOffsets],
    ):
        self._connection = connection
        self._topics = topics
        self._start_offset = start_offset
        self._end_offset = end_offset

    def list_files(
        self,
        paths,
        *,
        filesystem=None,
        pruners=None,
        preserve_order=False,
        predicate=None,
        limit=None,
        projected_columns=None,
        shuffle_config=None,
        execution_idx=0,
        excluded_read_unit_ids: Optional[AbstractSet[str]] = None,
    ) -> Iterable[FileManifest]:
        consumer = self._connection.consumer()
        try:
            offset_ranges = resolve_offset_ranges(
                consumer, self._topics, self._start_offset, self._end_offset
            )
        finally:
            consumer.close()

        excluded = excluded_read_unit_ids or frozenset()
        for offset_range in offset_ranges:
            topic, partition, start, end = offset_range
            if start < end and partition_path(topic, partition) not in excluded:
                yield offset_range_manifest(offset_range)

    def list_new(
        self, positions: Optional[Positions]
    ) -> Tuple[List[FileManifest], Positions]:
        consumer = self._connection.consumer()
        try:
            if positions is None:
                offset_ranges = resolve_offset_ranges(
                    consumer, self._topics, self._start_offset, "latest"
                )
            else:
                offset_ranges = new_offset_ranges(consumer, self._topics, positions)
        finally:
            consumer.close()

        manifests = [
            offset_range_manifest(offset_range)
            for offset_range in offset_ranges
            if offset_range[2] < offset_range[3]
        ]
        new_positions = {
            (topic, partition): end for topic, partition, _, end in offset_ranges
        }
        return manifests, new_positions

    def list_file_infos(
        self, paths, *, filesystem=None, pruners=None, preserve_order=False
    ) -> Iterable[FileInfo]:
        for path in paths:
            yield FileInfo(path=str(path), size=None)


class KafkaReader(Reader[FileManifest]):
    """Read each manifest row's offset range of one partition."""

    def __init__(
        self,
        connection: KafkaConnection,
        timeout_ms: Optional[int],
        target_max_block_size: Optional[int],
    ):
        self._connection = connection
        self._timeout_ms = timeout_ms
        self._target_max_block_size = target_max_block_size

    def read(self, input_split: FileManifest) -> Iterator[pa.Table]:
        extra_columns = input_split.extra_columns
        assert extra_columns is not None, "A Kafka manifest carries offset ranges"
        for row in extra_columns.to_pylist():
            consumer = self._connection.consumer()
            try:
                yield from _read_partition(
                    consumer,
                    row[_TOPIC_COLUMN],
                    row[_PARTITION_COLUMN],
                    row[_START_OFFSET_COLUMN],
                    row[_END_OFFSET_COLUMN],
                    self._timeout_ms,
                    self._target_max_block_size,
                )
            finally:
                consumer.close()


class KafkaScanner(Scanner[FileManifest]):
    """Scan whole Kafka messages. Supports no pushdowns."""

    def __init__(
        self,
        connection: KafkaConnection,
        timeout_ms: Optional[int],
        target_max_block_size: Optional[int],
    ):
        self._connection = connection
        self._timeout_ms = timeout_ms
        self._target_max_block_size = target_max_block_size

    def read_schema(self) -> pa.Schema:
        return KAFKA_MSG_SCHEMA

    def create_reader(self) -> KafkaReader:
        return KafkaReader(
            self._connection, self._timeout_ms, self._target_max_block_size
        )

    def __repr__(self) -> str:
        return "KafkaScanner()"


class KafkaDatasourceV2(DataSourceWithMetadata[FileManifest]):
    """Read Kafka topics between a start and an end offset."""

    def __init__(
        self,
        topics: Union[str, List[str]],
        bootstrap_servers: Union[str, List[str]],
        start_offset: Union[int, datetime, Literal["earliest"], PerPartitionOffsets],
        end_offset: Union[int, datetime, Literal["latest"], PerPartitionOffsets],
        kafka_auth_config: Optional[KafkaAuthConfig] = None,
        consumer_config: Optional[Dict[str, Any]] = None,
        timeout_ms: Optional[int] = None,
    ):
        """Validate the arguments without connecting to Kafka.

        Args:
            topics: Topic name or names to read.
            bootstrap_servers: Broker address or addresses, as ``host:port``.
            start_offset: Where each partition's read starts, as ``read_kafka``
                documents it.
            end_offset: Where each partition's read ends (exclusive), as
                ``read_kafka`` documents it.
            kafka_auth_config: Deprecated kafka-python style authentication.
            consumer_config: Confluent/librdkafka consumer options.
            timeout_ms: How long each read task polls before it returns what it
                has read, or ``None`` to poll until ``end_offset``.

        Raises:
            ImportError: If confluent-kafka is not installed.
            ValueError: If an argument is invalid.
        """
        super().__init__("KafkaV2", DatasourceCategory.STREAMING)
        _check_import(self, module="confluent_kafka", package="confluent-kafka")
        _validate_read_args(
            topics,
            bootstrap_servers,
            start_offset,
            end_offset,
            kafka_auth_config,
            consumer_config,
            timeout_ms,
        )
        self._topics = topics if isinstance(topics, list) else [topics]
        self._connection = KafkaConnection(
            bootstrap_servers
            if isinstance(bootstrap_servers, list)
            else [bootstrap_servers],
            kafka_auth_config,
            consumer_config,
        )
        self._start_offset = start_offset
        self._end_offset = end_offset
        self._timeout_ms = timeout_ms
        self._target_max_block_size = DataContext.get_current().target_max_block_size

    @property
    def paths(self) -> List[str]:
        return ["kafka://" + ",".join(self._topics)]

    def _get_file_indexer(self) -> FileIndexer:
        return KafkaIndexer(
            self._connection, self._topics, self._start_offset, self._end_offset
        )

    def get_file_partitioner(self, *, hints=None):
        # One task per partition, as the V1 reader does.
        return None

    def infer_schema(self, sample: Optional[FileManifest]) -> pa.Schema:
        return KAFKA_MSG_SCHEMA

    def create_scanner(
        self, schema: pa.Schema, filesystem=None, **options
    ) -> KafkaScanner:
        return KafkaScanner(
            self._connection, self._timeout_ms, self._target_max_block_size
        )
