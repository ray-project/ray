import asyncio
import random
import sys

import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from ray._common.test_utils import async_wait_for_condition
from ray.core.generated.events_base_event_pb2 import RayEvent
from ray.core.generated.events_event_aggregator_service_pb2 import (
    AddEventsRequest,
    RayEventsData,
)
from ray.dashboard.modules.aggregator.multi_consumer_event_buffer import (
    MultiConsumerEventBuffer,
)


def _create_test_event(
    event_id: bytes = b"test",
    event_type_enum=RayEvent.EventType.TASK_DEFINITION_EVENT,
    message: str = "test message",
):
    """Helper function to create a test RayEvent."""
    event = RayEvent()
    event.event_id = event_id
    event.source_type = RayEvent.SourceType.CORE_WORKER
    event.event_type = event_type_enum
    event.severity = RayEvent.Severity.INFO
    event.message = message
    event.session_name = "test_session"

    # Set timestamp
    timestamp = Timestamp()
    timestamp.GetCurrentTime()
    event.timestamp.CopyFrom(timestamp)

    return event


class TestMultiConsumerEventBuffer:
    @pytest.mark.asyncio
    async def test_add_and_consume_event_basic(self):
        """Test basic event addition."""
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=5)
        consumer_name = "test_consumer"
        await buffer.register_consumer(consumer_name)
        assert await buffer.size() == 0

        event = _create_test_event(b"event1")
        await buffer.add_event(event)

        assert await buffer.size() == 1

        batch = await buffer.wait_for_batch(consumer_name, timeout_seconds=0)
        assert len(batch) == 1
        assert batch[0] == event

    @pytest.mark.asyncio
    async def test_add_event_buffer_overflow(self):
        """Test buffer overflow behavior and eviction logic."""
        buffer = MultiConsumerEventBuffer(max_size=3, max_batch_size=2)
        consumer_name = "test_consumer"
        await buffer.register_consumer(consumer_name)

        # Add events to fill buffer
        events = []
        event_types = [
            RayEvent.EventType.TASK_DEFINITION_EVENT,
            RayEvent.EventType.TASK_LIFECYCLE_EVENT,
            RayEvent.EventType.ACTOR_TASK_DEFINITION_EVENT,
        ]
        for i in range(3):
            event = _create_test_event(f"event{i}".encode(), event_types[i])
            events.append(event)
            await buffer.add_event(event)

        assert await buffer.size() == 3

        # Add one more event to trigger eviction
        overflow_event = _create_test_event(
            b"overflow", RayEvent.EventType.TASK_PROFILE_EVENT
        )
        await buffer.add_event(overflow_event)

        assert await buffer.size() == 3  # Still max size

    @pytest.mark.asyncio
    async def test_wait_for_batch_multiple_events(self):
        """Test waiting for batch when multiple events are immediately available and when when not all events are available."""
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=3)
        consumer_name = "test_consumer"
        await buffer.register_consumer(consumer_name)

        # Add multiple events
        events = []
        for i in range(5):
            event = _create_test_event(f"event{i}".encode())
            events.append(event)
            await buffer.add_event(event)

        # Should get max_batch_size events immediately
        batch = await buffer.wait_for_batch(consumer_name, timeout_seconds=0.1)
        assert len(batch) == 3  # max_batch_size
        assert batch == events[:3]
        # should now get the leftover events (< max_batch_size)
        batch = await buffer.wait_for_batch(consumer_name, timeout_seconds=0.1)
        assert len(batch) == 2
        assert batch == events[3:]

    @pytest.mark.asyncio
    async def test_wait_for_batch_unknown_consumer(self):
        """Test error handling for unknown consumer."""
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=5)

        with pytest.raises(KeyError, match="unknown consumer"):
            await buffer.wait_for_batch("nonexistent_consumer", timeout_seconds=0)

    @pytest.mark.asyncio
    async def test_register_consumer_duplicate(self):
        """Test error handling for duplicate consumer registration."""
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=5)
        consumer_name = "test_consumer"
        await buffer.register_consumer(consumer_name)
        with pytest.raises(
            ValueError, match="consumer 'test_consumer' already registered"
        ):
            await buffer.register_consumer(consumer_name)

    @pytest.mark.asyncio
    async def test_multiple_consumers_independent_cursors(self):
        """Test that multiple consumers have independent cursors."""
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=2)
        consumer_name_1 = "test_consumer_1"
        consumer_name_2 = "test_consumer_2"
        await buffer.register_consumer(consumer_name_1)
        await buffer.register_consumer(consumer_name_2)

        # Add events
        events = []
        for i in range(10):
            event = _create_test_event(f"event{i}".encode())
            events.append(event)
            await buffer.add_event(event)

        # Consumer 1 reads first batch
        batch1 = await buffer.wait_for_batch(consumer_name_1, timeout_seconds=0.1)
        assert batch1 == events[:2]

        # Consumer 2 reads from beginning
        batch2 = await buffer.wait_for_batch(consumer_name_2, timeout_seconds=0.1)
        assert batch2 == events[:2]

        # consumer 1 reads another batch
        batch3 = await buffer.wait_for_batch(consumer_name_1, timeout_seconds=0.1)
        assert batch3 == events[2:4]

        # more events are added leading to events not consumed by consumer 2 getting evicted
        # 4 events get evicted, consumer 1 has processed all 4 evicted events previously
        # but consumer 2 has only processed 2 out of the 4 evicted events
        for i in range(4):
            event = _create_test_event(f"event{i + 10}".encode())
            events.append(event)
            await buffer.add_event(event)

        # Just ensure buffer remains at max size
        assert await buffer.size() == 10

        # consumer 1 will read the next 2 events, not affected by the evictions
        # consumer 1's cursor is adjusted internally to account for the evicted events
        batch4 = await buffer.wait_for_batch(consumer_name_1, timeout_seconds=0.1)
        assert batch4 == events[4:6]

        # consumer 2 will read 2 events, skipping the evicted events
        batch5 = await buffer.wait_for_batch(consumer_name_2, timeout_seconds=0.1)
        assert batch5 == events[4:6]  # events[2:4] are lost

    @pytest.mark.asyncio
    async def test_wait_for_batch_blocks_until_event_available(self):
        """Test that wait_for_batch blocks until at least one event is available."""
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=5)
        consumer_name = "test_consumer"
        await buffer.register_consumer(consumer_name)

        # Start waiting for batch (should block)
        async def wait_for_batch():
            return await buffer.wait_for_batch(consumer_name, timeout_seconds=2.0)

        wait_task = asyncio.create_task(wait_for_batch())

        # Wait a bit to ensure the task is waiting
        await asyncio.sleep(4.0)
        assert not wait_task.done()

        # Add an event
        event = _create_test_event(b"event1")
        await buffer.add_event(event)

        # Now the task should complete
        batch = await wait_task
        assert len(batch) == 1
        assert batch[0] == event

    @pytest.mark.asyncio
    async def test_concurrent_producer_consumer_random_sleeps_with_overall_timeout(
        self,
    ):
        """Producer with random sleeps and consumer reading until all events are received.

        Uses an overall asyncio timeout to ensure the test fails if it hangs
        before consuming all events.
        """
        total_events = 40
        max_batch_size = 2
        buffer = MultiConsumerEventBuffer(max_size=100, max_batch_size=max_batch_size)
        consumer_name = "test_consumer"
        await buffer.register_consumer(consumer_name)

        produced_events = []
        consumed_events = []

        random.seed(0)

        async def producer():
            for i in range(total_events):
                event = _create_test_event(f"e{i}".encode())
                produced_events.append(event)
                await buffer.add_event(event)
                await asyncio.sleep(random.uniform(0.0, 0.02))

        async def consumer():
            while len(consumed_events) < total_events:
                batch = await buffer.wait_for_batch(consumer_name, timeout_seconds=0.1)
                consumed_events.extend(batch)

        # The test should fail if this times out before all events are consumed
        await asyncio.wait_for(asyncio.gather(producer(), consumer()), timeout=5.0)

        assert len(consumed_events) == total_events
        assert consumed_events == produced_events

    @pytest.mark.asyncio
    async def test_consumed_events_do_not_evict_events_of_another_consumer(self):
        """Events that every accepting consumer has consumed leave the buffer, so
        they can't evict the events a consumer that isn't consuming waits for."""
        buffer = MultiConsumerEventBuffer(max_size=2, max_batch_size=10)
        await buffer.register_consumer(
            "definitions",
            accepts=lambda e: e.event_type == RayEvent.EventType.TASK_DEFINITION_EVENT,
        )
        await buffer.register_consumer("all")

        definition_1 = _create_test_event(b"definition1")
        profiles = [
            _create_test_event(
                f"profile{i}".encode(), RayEvent.EventType.TASK_PROFILE_EVENT
            )
            for i in range(5)
        ]
        definition_2 = _create_test_event(b"definition2")
        for event in [definition_1, *profiles, definition_2]:
            await buffer.add_event(event)
            assert await buffer.wait_for_batch("all", timeout_seconds=0) == [event]

        batch = await buffer.wait_for_batch("definitions", timeout_seconds=0.1)
        assert batch == [definition_1, definition_2]

    @pytest.mark.asyncio
    async def test_consumers_share_a_copy_of_the_added_event(self):
        """The buffer keeps a copy so that a queued event doesn't keep the request it
        was parsed from alive."""
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=10)
        await buffer.register_consumer("consumer1")
        await buffer.register_consumer("consumer2")
        request = AddEventsRequest.FromString(
            AddEventsRequest(
                events_data=RayEventsData(events=[_create_test_event(b"event")])
            ).SerializeToString()
        )
        event = request.events_data.events[0]
        await buffer.add_event(event)

        batch1 = await buffer.wait_for_batch("consumer1", timeout_seconds=0)
        batch2 = await buffer.wait_for_batch("consumer2", timeout_seconds=0)
        assert batch1[0] == event
        assert batch1[0] is not event
        assert batch1[0] is batch2[0]

    @pytest.mark.asyncio
    async def test_consumer_only_gets_events_added_after_registration(self):
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=10)
        await buffer.add_event(_create_test_event(b"before"))
        await buffer.register_consumer("test_consumer")
        after = _create_test_event(b"after")
        await buffer.add_event(after)

        batch = await buffer.wait_for_batch("test_consumer", timeout_seconds=0)
        assert batch == [after]

    @pytest.mark.asyncio
    async def test_wake_consumer_returns_empty_batch(self):
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=10)
        await buffer.register_consumer("test_consumer")

        wait_task = asyncio.create_task(
            buffer.wait_for_batch("test_consumer", timeout_seconds=0)
        )
        await asyncio.sleep(0.05)
        assert not wait_task.done()

        await buffer.wake_consumer("test_consumer")
        assert await asyncio.wait_for(wait_task, timeout=1) == []

        # The wake-up is consumed: the next call waits for an event again.
        wait_task = asyncio.create_task(
            buffer.wait_for_batch("test_consumer", timeout_seconds=0)
        )
        await asyncio.sleep(0.05)
        assert not wait_task.done()
        event = _create_test_event(b"event")
        await buffer.add_event(event)
        assert await asyncio.wait_for(wait_task, timeout=1) == [event]

        with pytest.raises(KeyError, match="unknown consumer"):
            await buffer.wake_consumer("unknown_consumer")

    @pytest.mark.asyncio
    async def test_wake_consumer_while_batch_is_filling(self):
        """A wake-up while a batch is filling doesn't also end the next wait."""
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=2)
        await buffer.register_consumer("test_consumer")
        events = [_create_test_event(f"event{i}".encode()) for i in range(3)]

        await buffer.add_event(events[0])
        wait_task = asyncio.create_task(
            buffer.wait_for_batch("test_consumer", timeout_seconds=60)
        )
        # The waiter has taken the first event and waits for the batch to fill.
        await async_wait_for_condition(
            lambda: len(buffer._consumers["test_consumer"].events) == 0
        )
        await buffer.wake_consumer("test_consumer")
        await buffer.add_event(events[1])
        assert await asyncio.wait_for(wait_task, timeout=5) == events[:2]

        wait_task = asyncio.create_task(
            buffer.wait_for_batch("test_consumer", timeout_seconds=0)
        )
        await asyncio.sleep(0.05)
        assert not wait_task.done()
        await buffer.add_event(events[2])
        assert await asyncio.wait_for(wait_task, timeout=5) == [events[2]]

    @pytest.mark.asyncio
    async def test_add_event_leaves_queues_unchanged_if_a_filter_raises(self):
        buffer = MultiConsumerEventBuffer(max_size=10, max_batch_size=10)
        await buffer.register_consumer("all")

        def raise_error(event):
            raise RuntimeError("filter failed")

        await buffer.register_consumer("broken", accepts=raise_error)

        with pytest.raises(RuntimeError, match="filter failed"):
            await buffer.add_event(_create_test_event(b"event"))
        assert await buffer.size() == 0

    @pytest.mark.asyncio
    async def test_evicting_unknown_event_types(self):
        """Events whose type this version doesn't know can be evicted, and they
        share one metric label."""
        buffer = MultiConsumerEventBuffer(max_size=1, max_batch_size=10)
        await buffer.register_consumer("all")
        await buffer.register_consumer(
            "tasks",
            accepts=lambda e: e.event_type == RayEvent.EventType.TASK_DEFINITION_EVENT,
        )
        recorded_tags = []
        buffer._metric_recorder.set_metric_value = (
            lambda name, tags, value: recorded_tags.append(tags)
        )

        unknown_events = []
        for i, event_type in enumerate([9999, 9998, 9997]):
            event = _create_test_event(f"unknown{i}".encode())
            event.event_type = event_type
            unknown_events.append(event)
            await buffer.add_event(event)

        assert [tags["event_type"] for tags in recorded_tags] == ["UNKNOWN", "UNKNOWN"]
        assert await buffer.wait_for_batch("all", timeout_seconds=0) == [
            unknown_events[2]
        ]

    @pytest.mark.asyncio
    async def test_max_size_bounds_events_across_consumers(self):
        """max_size bounds the events in all queues together. When the buffer is
        full, the oldest event is dropped from every queue that holds it."""
        buffer = MultiConsumerEventBuffer(max_size=4, max_batch_size=10)
        task = RayEvent.EventType.TASK_DEFINITION_EVENT
        actor = RayEvent.EventType.ACTOR_LIFECYCLE_EVENT
        await buffer.register_consumer("all")
        await buffer.register_consumer("tasks", accepts=lambda e: e.event_type == task)
        dropped = []
        buffer._metric_recorder.set_metric_value = lambda name, tags, value: (
            dropped.append((tags["consumer"], tags["event_type"]))
        )

        tasks = [_create_test_event(f"task{i}".encode(), task) for i in range(2)]
        actors = [_create_test_event(f"actor{i}".encode(), actor) for i in range(3)]
        for event in [*tasks, *actors]:
            await buffer.add_event(event)

        assert dropped == [
            ("all", "TASK_DEFINITION_EVENT"),
            ("tasks", "TASK_DEFINITION_EVENT"),
        ]
        assert await buffer.size() == 4
        batch = await buffer.wait_for_batch("all", timeout_seconds=0.1)
        assert batch == [tasks[1], *actors]
        batch = await buffer.wait_for_batch("tasks", timeout_seconds=0.1)
        assert batch == [tasks[1]]
        assert await buffer.size() == 0

    @pytest.mark.asyncio
    async def test_zero_max_size_keeps_no_events(self):
        buffer = MultiConsumerEventBuffer(max_size=0, max_batch_size=10)
        await buffer.register_consumer("test_consumer")
        await buffer.add_event(_create_test_event(b"event"))
        assert await buffer.size() == 0


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
