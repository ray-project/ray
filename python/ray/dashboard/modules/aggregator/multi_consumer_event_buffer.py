import asyncio
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

from ray._private.telemetry.open_telemetry_metric_recorder import (
    OpenTelemetryMetricRecorder,
)
from ray.core.generated import (
    events_base_event_pb2,
)
from ray.core.generated.events_base_event_pb2 import RayEvent
from ray.dashboard.modules.aggregator.constants import (
    AGGREGATOR_AGENT_METRIC_PREFIX,
    CONSUMER_TAG_KEY,
)


@dataclass
class _ConsumerState:
    # Returns whether this consumer wants the event. None means every event.
    accepts: Optional[Callable[[RayEvent], bool]]
    # Events waiting to be consumed by this consumer, oldest first
    events: deque = field(default_factory=deque)
    # Set by wake_consumer() to make wait_for_batch() return even without events
    wake_pending: bool = False


class MultiConsumerEventBuffer:
    """A buffer which allows adding one event at a time and consuming events in batches.
    Supports multiple consumers. Each consumer has its own queue that only holds the
    events it accepts, and an event leaves the buffer once every consumer that
    accepts it has consumed it. Tracks the number of events evicted for each consumer.

    Buffer is not thread-safe but is asyncio-friendly. All operations must be called from within the same event loop.

    Arguments:
        max_size: Maximum number of events to store in the buffer. An event that is
            in more than one consumer's queue counts once.
        max_batch_size: Maximum number of events to return in a batch when calling wait_for_batch.
        common_metric_tags: Tags to add to all metrics.
    """

    def __init__(
        self,
        max_size: int,
        max_batch_size: int,
        common_metric_tags: Optional[Dict[str, str]] = None,
    ):
        if max_size < 0:
            raise ValueError("max_size must be non-negative")
        self._max_size = max_size
        self._lock = asyncio.Lock()
        self._has_new_events_to_consume = asyncio.Condition(self._lock)
        self._consumers: Dict[str, _ConsumerState] = {}
        # Number of consumer queues that hold each buffered event, keyed by id(event)
        # and kept in arrival order
        self._num_queues_holding_event: OrderedDict[int, int] = OrderedDict()

        self._max_batch_size = max_batch_size

        self._common_metrics_tags = common_metric_tags or {}
        self._metric_recorder = OpenTelemetryMetricRecorder()
        self.evicted_events_metric_name = (
            f"{AGGREGATOR_AGENT_METRIC_PREFIX}_queue_dropped_events"
        )
        self._metric_recorder.register_counter_metric(
            self.evicted_events_metric_name,
            "Total number of events dropped because the publish/buffer queue was full.",
        )

    async def add_event(self, event: events_base_event_pb2.RayEvent) -> None:
        """Add an event to the queue of every consumer that accepts it.

        If the buffer is full, the oldest event is dropped from every queue that
        holds it.
        """
        async with self._lock:
            targets = [
                (consumer_name, consumer_state)
                for consumer_name, consumer_state in self._consumers.items()
                if consumer_state.accepts is None or consumer_state.accepts(event)
            ]
            if not targets:
                return

            # The event may come from a parsed request that holds other events. Keeping
            # a copy lets that request be freed while the event waits in a queue.
            event_copy = RayEvent()
            event_copy.CopyFrom(event)

            for _, consumer_state in targets:
                consumer_state.events.append(event_copy)
            self._num_queues_holding_event[id(event_copy)] = len(targets)

            while len(self._num_queues_holding_event) > self._max_size:
                # The first key is the oldest event, which is at the front of every
                # queue that holds it.
                oldest_event_id = next(iter(self._num_queues_holding_event))
                for consumer_name, consumer_state in self._consumers.items():
                    events = consumer_state.events
                    if not events or id(events[0]) != oldest_event_id:
                        continue
                    dropped_event = self._pop_oldest_event(consumer_state)
                    self._metric_recorder.set_metric_value(
                        self.evicted_events_metric_name,
                        {
                            **self._common_metrics_tags,
                            CONSUMER_TAG_KEY: consumer_name,
                            "event_type": _event_type_name(dropped_event),
                        },
                        1,
                    )

            # Signal the consumers that there are new events to consume
            self._has_new_events_to_consume.notify_all()

    def _pop_oldest_event(
        self, consumer_state: _ConsumerState
    ) -> events_base_event_pb2.RayEvent:
        event = consumer_state.events.popleft()
        self._num_queues_holding_event[id(event)] -= 1
        if self._num_queues_holding_event[id(event)] == 0:
            del self._num_queues_holding_event[id(event)]
        return event

    async def wake_consumer(self, consumer_name: str) -> None:
        """Make the consumer's pending or next wait_for_batch call stop waiting for
        its first event. If the consumer has no events, the call returns an empty
        batch. A call that already has events keeps its timeout.
        """
        async with self._lock:
            consumer_state = self._consumers.get(consumer_name)
            if consumer_state is None:
                raise KeyError(f"unknown consumer '{consumer_name}'")
            consumer_state.wake_pending = True
            self._has_new_events_to_consume.notify_all()

    async def wait_for_batch(
        self, consumer_name: str, timeout_seconds: float = 1.0
    ) -> List[events_base_event_pb2.RayEvent]:
        """Wait for batch respecting self.max_batch_size and timeout_seconds.

        Returns a batch of up to self.max_batch_size items. Waits for up to
        timeout_seconds after receiving the first event that will be in
        the next batch. After the timeout, returns as many items as are ready.

        Blocks until an item comes in, so the batch has at least one item, unless
        the consumer was woken by wake_consumer while it had no events. Then the
        batch is empty.

        Arguments:
            consumer_name: name of the consumer consuming the batch
            timeout_seconds: maximum time to wait for a batch

        Returns:
            A list of up to max_batch_size events ready for consumption.
        """
        max_batch = self._max_batch_size
        batch = []
        async with self._has_new_events_to_consume:
            consumer_state = self._consumers.get(consumer_name)
            if consumer_state is None:
                raise KeyError(f"unknown consumer '{consumer_name}'")
            events = consumer_state.events

            # Phase 1: wait until there is at least one event to consume or the consumer is woken up
            while not events and not consumer_state.wake_pending:
                await self._has_new_events_to_consume.wait()
            consumer_state.wake_pending = False
            if not events:
                return batch

            # Add the first event to the batch
            batch.append(self._pop_oldest_event(consumer_state))

            # Phase 2: add items to the batch up to timeout or until full
            deadline = time.monotonic() + max(0.0, float(timeout_seconds))
            while len(batch) < max_batch:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break

                # Drain whatever is available
                while len(batch) < max_batch and events:
                    batch.append(self._pop_oldest_event(consumer_state))

                if len(batch) >= max_batch:
                    break

                # There is still room in the batch, but no new events to consume; wait until notified or timeout
                try:
                    await asyncio.wait_for(
                        self._has_new_events_to_consume.wait(), remaining
                    )
                except asyncio.TimeoutError:
                    # Timeout, return the current batch
                    break

            # A wake-up that came while the batch was filling is served by this batch
            consumer_state.wake_pending = False

        return batch

    async def register_consumer(
        self,
        consumer_name: str,
        accepts: Optional[Callable[[RayEvent], bool]] = None,
    ) -> None:
        """Register a new consumer with a name.

        The consumer only gets events added after it registers.

        Arguments:
            consumer_name: A unique name for the consumer.
            accepts: Returns whether the consumer wants an event. Events it rejects
                aren't stored for it. None means every event.
        """
        async with self._lock:
            if self._consumers.get(consumer_name) is not None:
                raise ValueError(f"consumer '{consumer_name}' already registered")

            self._consumers[consumer_name] = _ConsumerState(accepts=accepts)

    async def size(self) -> int:
        """Get total number of events in the buffer."""
        return len(self._num_queues_holding_event)


def _event_type_name(event: events_base_event_pb2.RayEvent) -> str:
    # An event from a newer sender can carry an event type this version doesn't know.
    try:
        return RayEvent.EventType.Name(event.event_type)
    except ValueError:
        return "UNKNOWN"
