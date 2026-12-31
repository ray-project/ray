"""Kafka datasource for bounded data reads.

This module provides a Kafka datasource implementation for Ray Data that supports
bounded reads with offset-based range queries. The helpers it shares with the
DataSource V2 reader live in ``datasource_v2/formats/kafka/kafka_utils.py``.
"""

from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Literal, Optional, Union

from ray.data._internal.datasource_v2.formats.kafka.kafka_utils import (
    KAFKA_MSG_SCHEMA,
    KafkaAuthConfig,
    KafkaConnection,
    PerPartitionOffsets,
    _check_offset_partitions_exist,
    _list_topic_partitions,
    _partition_offset,
    _read_partition,
    _resolve_offsets,
    _validate_read_args,
    partition_path,
)
from ray.data._internal.util import _check_import
from ray.data.block import Block, BlockMetadata
from ray.data.datasource import Datasource, ReadTask

if TYPE_CHECKING:
    from ray.data.context import DataContext


class KafkaDatasource(Datasource):
    """Kafka datasource for reading from Kafka topics with bounded reads."""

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
        """Initialize Kafka datasource.

        Args:
            topics: Kafka topic name(s) to read from.
            bootstrap_servers: Kafka broker addresses (string or list of strings).
            start_offset: Starting position. Can be:
                - int: Offset number
                - datetime: Read from the first message at or after this time.
                  datetimes with no timezone info are treated as UTC.
                - str: "earliest"
            end_offset: Ending position (exclusive). Can be:
                - int: Offset number
                - datetime: Read up to (but not including) the first message
                  at or after this time. datetimes with no timezone info are treated as UTC.
                - str: "latest"
            kafka_auth_config: Authentication configuration (kafka-python style). Deprecated; prefer consumer_config with Confluent keys. Mutually exclusive with consumer_config.
            consumer_config: Confluent/librdkafka consumer configuration dict.
                Keys and values are passed through to the underlying client. The
                `bootstrap.servers` option is derived from `bootstrap_servers` and
                cannot be overridden here.
            timeout_ms: Optional timeout in milliseconds for every read task to poll until reaching end_offset.
                If None (default), no task-level timeout is applied and each read task
                will poll until it reaches end_offset. If set, the read task will stop
                polling after the timeout and return the messages it has read so far.

        Raises:
            ValueError: If required configuration is missing.
            ImportError: If confluent-kafka is not installed.
        """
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

    def estimate_inmemory_data_size(self) -> Optional[int]:
        """Return an estimate of the in-memory data size, or None if unknown."""
        return None

    def get_read_tasks(
        self,
        parallelism: int,
        per_task_row_limit: Optional[int] = None,
        data_context: Optional["DataContext"] = None,
    ) -> List[ReadTask]:
        """Create read tasks for Kafka partitions.

        Creates one read task per partition.
        Each task reads from a single partition of a single topic.

        Args:
            parallelism: This argument is deprecated.
            per_task_row_limit: Maximum number of rows per read task.
            data_context: The data context to use to get read tasks. This is not used by this datasource.

        Returns:
            List of ReadTask objects, one per partition.
        """
        discovery_consumer = self._connection.consumer()
        try:
            topic_partitions = _list_topic_partitions(discovery_consumer, self._topics)
        finally:
            discovery_consumer.close()

        connection = self._connection
        start_offset = self._start_offset
        end_offset = self._end_offset
        timeout_ms = self._timeout_ms

        _check_offset_partitions_exist(topic_partitions, start_offset, end_offset)

        tasks = []
        for topic_name, partition_id in topic_partitions:

            def create_kafka_read_fn(
                topic_name: str = topic_name,
                partition_id: int = partition_id,
                start_offset: Optional[
                    Union[int, datetime, Literal["earliest"]]
                ] = start_offset,
                end_offset: Optional[
                    Union[int, datetime, Literal["latest"]]
                ] = end_offset,
            ):
                """Create a Kafka read function with captured variables."""

                def kafka_read_fn() -> Iterable[Block]:
                    """Read function for a single Kafka partition using confluent-kafka."""
                    from confluent_kafka import TopicPartition

                    consumer = connection.consumer()
                    try:
                        topic_partition = TopicPartition(topic_name, partition_id)
                        resolved_start, resolved_end = _resolve_offsets(
                            consumer, topic_partition, start_offset, end_offset
                        )
                        yield from _read_partition(
                            consumer,
                            topic_name,
                            partition_id,
                            resolved_start,
                            resolved_end,
                            timeout_ms,
                        )
                    finally:
                        consumer.close()

                return kafka_read_fn

            # TODO: We could output the offset range for every partition after the read is done.
            metadata = BlockMetadata(
                num_rows=None,
                size_bytes=None,
                input_files=[partition_path(topic_name, partition_id)],
                exec_stats=None,
            )

            kafka_read_fn = create_kafka_read_fn(
                topic_name,
                partition_id,
                start_offset=_partition_offset(
                    start_offset, topic_name, partition_id, "earliest"
                ),
                end_offset=_partition_offset(
                    end_offset, topic_name, partition_id, "latest"
                ),
            )

            # Create read task
            task = ReadTask(
                read_fn=kafka_read_fn,
                metadata=metadata,
                schema=KAFKA_MSG_SCHEMA,
                per_task_row_limit=per_task_row_limit,
            )
            tasks.append(task)

        return tasks
