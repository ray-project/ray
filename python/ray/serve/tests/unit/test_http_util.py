import asyncio
import pickle
import socket
import sys
import threading
import time
from contextlib import asynccontextmanager
from typing import AsyncIterator, Generator, List, Tuple
from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI
from starlette.middleware import Middleware
from starlette.middleware.base import BaseHTTPMiddleware

from ray._common.test_utils import async_wait_for_condition
from ray._common.utils import get_or_create_event_loop
from ray.serve import HTTPOptions
from ray.serve._private.common import DeploymentID
from ray.serve._private.http_util import (
    ASGIAppReplicaWrapper,
    ASGIReceiveProxy,
    ASGIResponseQueue,
    MessageQueue,
    ResponseBatching,
    configure_http_middlewares,
    configure_http_options_with_defaults,
    convert_object_to_asgi_messages,
    get_http_response_status,
    retry_after_headers,
    send_http_response_on_exception,
    start_asgi_http_server,
)
from ray.serve._private.proxy_request_response import ResponseStatus
from ray.serve.exceptions import BackPressureError, DeploymentUnavailableError


@pytest.mark.asyncio
async def test_message_queue_nowait():
    queue = MessageQueue()

    # Check that wait_for_message hangs until a message is sent.
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(queue.wait_for_message(), 0.001)

    assert len(list(queue.get_messages_nowait())) == 0

    await queue({"type": "http.response.start"})
    await queue.wait_for_message()
    assert len(list(queue.get_messages_nowait())) == 1

    # Check that messages are cleared after being consumed.
    assert len(list(queue.get_messages_nowait())) == 0
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(queue.wait_for_message(), 0.001)

    # Check that consecutive messages are returned in order.
    await queue({"type": "http.response.start", "idx": 0})
    await queue({"type": "http.response.start", "idx": 1})
    await queue.wait_for_message()
    messages = list(queue.get_messages_nowait())
    assert len(messages) == 2
    assert messages[0]["idx"] == 0
    assert messages[1]["idx"] == 1

    assert len(list(queue.get_messages_nowait())) == 0
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(queue.wait_for_message(), 0.001)

    # Check that a concurrent waiter is notified when a message is available.
    loop = asyncio.get_running_loop()
    waiting_task = loop.create_task(queue.wait_for_message())
    for _ in range(1000):
        assert not waiting_task.done()

    await queue({"type": "http.response.start"})
    await waiting_task
    assert len(list(queue.get_messages_nowait())) == 1

    # Check that once the queue is closed, new messages should be rejected and
    # ongoing and subsequent calls to wait for messages should return immediately.
    waiting_task = loop.create_task(queue.wait_for_message())
    queue.close()
    await waiting_task  # Ongoing call should return.

    for _ in range(100):
        with pytest.raises(RuntimeError):
            await queue({"hello": "world"})
        await queue.wait_for_message()
        assert queue.get_messages_nowait() == []


@pytest.mark.asyncio
async def test_message_queue_wait():
    queue = MessageQueue()

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(queue.get_one_message(), 0.001)

    queue.put_nowait("A")
    assert await queue.get_one_message() == "A"

    # Check that messages are cleared after being consumed.
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(queue.get_one_message(), 0.001)

    # Check that consecutive messages are returned in order.
    queue.put_nowait("B")
    queue.put_nowait("C")
    assert await queue.get_one_message() == "B"
    assert await queue.get_one_message() == "C"

    # Check that messages are cleared after being consumed.
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(queue.get_one_message(), 0.001)

    # Check that a concurrent waiter is notified when a message is available.
    loop = asyncio.get_running_loop()
    fetch_task = loop.create_task(queue.get_one_message())
    for _ in range(1000):
        assert not fetch_task.done()
    queue.put_nowait("D")
    assert await fetch_task == "D"


@pytest.mark.asyncio
async def test_message_queue_wait_closed():
    queue = MessageQueue()

    queue.put_nowait("A")
    assert await queue.get_one_message() == "A"

    # Check that once the queue is closed, ongoing and subsequent calls
    # to get_one_message should raise an exception
    loop = asyncio.get_running_loop()
    fetch_task = loop.create_task(queue.get_one_message())
    queue.close()
    with pytest.raises(StopAsyncIteration):
        await fetch_task

    for _ in range(10):
        with pytest.raises(StopAsyncIteration):
            await queue.get_one_message()


@pytest.mark.asyncio
async def test_message_queue_wait_error():
    queue = MessageQueue()

    queue.put_nowait("A")
    assert await queue.get_one_message() == "A"

    # Check setting an error
    loop = asyncio.get_running_loop()
    fetch_task = loop.create_task(queue.get_one_message())
    queue.set_error(TypeError("uh oh! something went wrong."))
    with pytest.raises(TypeError, match="uh oh! something went wrong"):
        await fetch_task

    for _ in range(10):
        with pytest.raises(TypeError, match="uh oh! something went wrong"):
            await queue.get_one_message()


START = {"type": "http.response.start", "status": 200}
END = {"type": "http.response.body", "body": b"", "more_body": False}
# Longer than any test: a batch that's sent was sent for another reason.
NEVER_S = 3600


def chunk(body: bytes) -> dict:
    return {"type": "http.response.body", "body": body, "more_body": True}


async def next_batch(batches: AsyncIterator[List[dict]]) -> List[dict]:
    # A batch that never comes fails its test instead of hanging the file.
    return await asyncio.wait_for(anext(batches), 10)


async def assert_waits(task: asyncio.Task):
    for _ in range(20):
        await asyncio.sleep(0)
        assert not task.done()


def test_response_batching_waits_a_share_of_the_budget():
    batching = ResponseBatching(0.1, batches_per_s=5000)
    for streaming, wait_s in [(0, 0), (20, 0.004), (500, 0.1), (5000, 0.1)]:
        batching.num_streaming = streaming
        assert batching.wait_s() == pytest.approx(wait_s)
    # Without a budget, every response waits the timeout.
    assert ResponseBatching(0.1).wait_s() == 0.1


@pytest.mark.asyncio
@pytest.mark.parametrize("threadsafe", [False, True])
class TestASGIResponseQueue:
    async def test_batch_is_whatever_there_is(self, threadsafe: bool):
        queue = ASGIResponseQueue(batching=ResponseBatching(0), threadsafe=threadsafe)
        call = asyncio.get_running_loop().create_future()
        batches = queue.batches(call)

        queue.put(START)
        queue.put(chunk(b"a"))
        assert await next_batch(batches) == [START, chunk(b"a")]

        batch = asyncio.create_task(anext(batches))
        await assert_waits(batch)
        queue.put(chunk(b"b"))
        assert await batch == [chunk(b"b")]

        queue.put(END)
        call.set_result(None)
        assert await next_batch(batches) == [END]
        with pytest.raises(StopAsyncIteration):
            await next_batch(batches)

    @pytest.mark.parametrize(
        "last",
        [
            END,
            {"type": "http.response.body", "body": b"more_body defaults to False"},
            {"type": "http.response.body", "body": None},
            {"type": "http.response.trailers", "headers": []},
            chunk(b"x" * ASGIResponseQueue.MAX_GATHERED_BYTES),
        ],
        ids=["end", "end_by_default", "none_body", "trailers", "large_chunk"],
    )
    async def test_gathers_chunks_after_the_first(self, threadsafe: bool, last: dict):
        queue = ASGIResponseQueue(
            batching=ResponseBatching(NEVER_S), threadsafe=threadsafe
        )
        batches = queue.batches(asyncio.get_running_loop().create_future())

        # Neither the start of the response nor its first chunk is held back.
        queue.put(START)
        assert await next_batch(batches) == [START]
        queue.put(chunk(b"a"))
        assert await next_batch(batches) == [chunk(b"a")]

        # This one is put before the queue starts to gather.
        queue.put(chunk(b"b"))
        batch = asyncio.create_task(anext(batches))
        await assert_waits(batch)
        queue.put(chunk(b"c"))
        await assert_waits(batch)
        queue.put(last)
        assert await batch == [chunk(b"b"), chunk(b"c"), last]

    async def test_small_chunks_add_up_to_a_batch(self, threadsafe: bool):
        queue = ASGIResponseQueue(
            batching=ResponseBatching(NEVER_S), threadsafe=threadsafe
        )
        batches = queue.batches(asyncio.get_running_loop().create_future())
        kib = chunk(b"x" * 1024)
        n = ASGIResponseQueue.MAX_GATHERED_BYTES // 1024

        queue.put(kib)
        assert await next_batch(batches) == [kib]
        for _ in range(2):
            batch = asyncio.create_task(anext(batches))
            for _ in range(n - 1):
                queue.put(kib)
            await assert_waits(batch)
            queue.put(kib)
            assert await batch == [kib] * n

    async def test_sends_chunks_when_the_timeout_passes(self, threadsafe: bool):
        queue = ASGIResponseQueue(
            batching=ResponseBatching(0.01), threadsafe=threadsafe
        )
        batches = queue.batches(asyncio.get_running_loop().create_future())

        queue.put(chunk(b"a"))
        assert await next_batch(batches) == [chunk(b"a")]
        queue.put(chunk(b"b"))
        queue.put(chunk(b"c"))
        assert await next_batch(batches) == [chunk(b"b"), chunk(b"c")]

        # Once a timeout has passed with no chunk, the next one isn't held back.
        batch = asyncio.create_task(anext(batches))
        await asyncio.sleep(0.05)
        queue.put(chunk(b"d"))
        for _ in range(5):
            await asyncio.sleep(0)
        assert batch.done() and batch.result() == [chunk(b"d")]

    async def test_late_wake_up_does_not_end_a_batch(self, threadsafe: bool):
        queue = ASGIResponseQueue(
            batching=ResponseBatching(NEVER_S), threadsafe=threadsafe
        )
        batches = queue.batches(asyncio.get_running_loop().create_future())

        queue.put(chunk(b"a"))
        assert await next_batch(batches) == [chunk(b"a")]
        batch = asyncio.create_task(anext(batches))
        queue.put(chunk(b"b"))
        await asyncio.sleep(0)
        # What `put` does, here for a message that an earlier batch took along.
        queue._wake_up()
        await assert_waits(batch)
        queue.put(END)
        assert await batch == [chunk(b"b"), END]

    async def test_counts_the_responses_that_stream(self, threadsafe: bool):
        batching = ResponseBatching(NEVER_S)
        loop = asyncio.get_running_loop()
        a = ASGIResponseQueue(batching=batching, threadsafe=threadsafe)
        b = ASGIResponseQueue(batching=batching, threadsafe=threadsafe)
        a_call = loop.create_future()
        a_batches = a.batches(a_call)
        b_batches = b.batches(loop.create_future())

        a.put(START)
        assert await next_batch(a_batches) == [START]
        assert batching.num_streaming == 0
        a.put(chunk(b"a"))
        assert await next_batch(a_batches) == [chunk(b"a")]
        b.put(chunk(b"b"))
        assert await next_batch(b_batches) == [chunk(b"b")]
        assert batching.num_streaming == 2

        # A response that ends, or that's closed first, no longer counts.
        a.put(END)
        a_call.set_result(None)
        assert await next_batch(a_batches) == [END]
        assert batching.num_streaming == 1
        await b_batches.aclose()
        assert batching.num_streaming == 0

    @pytest.mark.parametrize("consumer_waiting", [False, True])
    async def test_idle_response_does_not_count(
        self, threadsafe: bool, consumer_waiting: bool
    ):
        batching = ResponseBatching(0.01)
        queue = ASGIResponseQueue(batching=batching, threadsafe=threadsafe)
        batches = queue.batches(asyncio.get_running_loop().create_future())

        queue.put(chunk(b"a"))
        assert await next_batch(batches) == [chunk(b"a")]
        assert batching.num_streaming == 1
        if not consumer_waiting:
            # While its batch is still being sent, the response isn't idle.
            await asyncio.sleep(0.05)
            assert batching.num_streaming == 1
        # Once it's sent, a deadline with nothing to send ends the count.
        batch = asyncio.create_task(anext(batches))
        await asyncio.sleep(0.05)
        assert batching.num_streaming == 0
        # Its next chunk goes at once, and it counts again.
        queue.put(chunk(b"b"))
        assert await batch == [chunk(b"b")]
        assert batching.num_streaming == 1

    async def test_pending_batch_still_counts(self, threadsafe: bool):
        batching = ResponseBatching(0.01)
        queue = ASGIResponseQueue(batching=batching, threadsafe=threadsafe)
        batches = queue.batches(asyncio.get_running_loop().create_future())
        queue.put(chunk(b"a"))
        assert await next_batch(batches) == [chunk(b"a")]
        queue.put(chunk(b"b"))
        await asyncio.sleep(0.05)
        assert batching.num_streaming == 1
        assert await next_batch(batches) == [chunk(b"b")]
        await batches.aclose()
        assert batching.num_streaming == 0

    @pytest.mark.parametrize("others", [0, 10**12])
    async def test_waits_its_share_of_the_budget(self, threadsafe: bool, others: int):
        batching = ResponseBatching(NEVER_S, batches_per_s=1_000_000)
        batching.num_streaming = others
        queue = ASGIResponseQueue(batching=batching, threadsafe=threadsafe)
        batches = queue.batches(asyncio.get_running_loop().create_future())

        queue.put(chunk(b"a"))
        assert await next_batch(batches) == [chunk(b"a")]
        batch = asyncio.create_task(anext(batches))
        await asyncio.sleep(0.01)
        queue.put(chunk(b"b"))
        if others:
            # So many stream that its share is the timeout.
            await assert_waits(batch)
            queue.put(END)
            assert await batch == [chunk(b"b"), END]
        else:
            # Alone, its share is a microsecond, long gone.
            assert await asyncio.wait_for(batch, 1) == [chunk(b"b")]

    async def test_never_holds_other_messages_back(self, threadsafe: bool):
        queue = ASGIResponseQueue(
            batching=ResponseBatching(NEVER_S), threadsafe=threadsafe
        )
        batches = queue.batches(asyncio.get_running_loop().create_future())

        for message in [
            {"type": "websocket.accept"},
            {"type": "websocket.send", "text": "a"},
            {"type": "websocket.send", "bytes": b"b"},
            {"type": "websocket.close", "code": 1000},
        ]:
            queue.put(message)
            assert await next_batch(batches) == [message]

    @pytest.mark.parametrize("batch_timeout_s", [0, NEVER_S])
    async def test_raises_the_calls_exception_after_its_messages(
        self, threadsafe: bool, batch_timeout_s: float
    ):
        queue = ASGIResponseQueue(
            batching=ResponseBatching(batch_timeout_s), threadsafe=threadsafe
        )
        call = asyncio.get_running_loop().create_future()
        batches = queue.batches(call)

        queue.put(chunk(b"a"))
        assert await next_batch(batches) == [chunk(b"a")]
        batch = asyncio.create_task(anext(batches))
        await asyncio.sleep(0)
        queue.put(chunk(b"b"))
        call.set_exception(ValueError("uh oh"))
        assert await batch == [chunk(b"b")]
        with pytest.raises(ValueError, match="uh oh"):
            await next_batch(batches)

    @pytest.mark.parametrize("batch_timeout_s", [0, NEVER_S])
    async def test_closing_cancels_the_call(
        self, threadsafe: bool, batch_timeout_s: float
    ):
        queue = ASGIResponseQueue(
            batching=ResponseBatching(batch_timeout_s), threadsafe=threadsafe
        )

        # While it's suspended at a batch.
        call = asyncio.get_running_loop().create_future()
        batches = queue.batches(call)
        queue.put(chunk(b"a"))
        await next_batch(batches)
        await batches.aclose()
        assert call.cancelled()

        # While it waits for one.
        call = asyncio.get_running_loop().create_future()
        batches = queue.batches(call)
        queue.put(chunk(b"a"))
        await next_batch(batches)
        batch = asyncio.create_task(anext(batches))
        await assert_waits(batch)
        batch.cancel()
        with pytest.raises(asyncio.CancelledError):
            await batch
        assert call.cancelled()

    @pytest.mark.parametrize("batch_timeout_s", [0, NEVER_S])
    async def test_lets_other_tasks_run(self, threadsafe: bool, batch_timeout_s: float):
        """A response with a message always ready takes turns with other tasks."""
        queue = ASGIResponseQueue(
            batching=ResponseBatching(batch_timeout_s), threadsafe=threadsafe
        )
        turns = 0

        async def count_turns():
            nonlocal turns
            while True:
                turns += 1
                await asyncio.sleep(0)

        other = asyncio.create_task(count_turns())
        num_batches = 0
        large_chunk = chunk(b"x" * ASGIResponseQueue.MAX_GATHERED_BYTES)
        queue.put(large_chunk)
        async for _ in queue.batches(asyncio.get_running_loop().create_future()):
            num_batches += 1
            if num_batches == 100:
                break
            queue.put(large_chunk)
        other.cancel()
        assert turns >= 99

    async def test_app_may_reuse_a_message(self, threadsafe: bool):
        queue = ASGIResponseQueue(
            batching=ResponseBatching(NEVER_S), threadsafe=threadsafe
        )
        batches = queue.batches(asyncio.get_running_loop().create_future())

        message = chunk(b"a")
        queue.put(message)
        assert await next_batch(batches) == [chunk(b"a")]
        for body in (b"b", b"c"):
            message["body"] = body
            queue.put(message)
        queue.put(END)
        assert await next_batch(batches) == [chunk(b"b"), chunk(b"c"), END]

    @pytest.mark.parametrize("as_view", [False, True], ids=["bytearray", "memoryview"])
    async def test_app_may_refill_a_buffer(self, threadsafe: bool, as_view: bool):
        queue = ASGIResponseQueue(
            batching=ResponseBatching(NEVER_S), threadsafe=threadsafe
        )
        batches = queue.batches(asyncio.get_running_loop().create_future())

        buffer = bytearray(1)
        message = chunk(memoryview(buffer) if as_view else buffer)

        def put(body: bytes):
            buffer[:] = body
            queue.put(message)
            buffer[:] = b"x"

        put(b"a")
        received = await next_batch(batches)
        put(b"b")
        put(b"c")
        queue.put(END)
        received += await next_batch(batches)
        # The replica pickles each batch, and pickle can't take a memoryview.
        received = pickle.loads(pickle.dumps(received))
        assert received == [chunk(b"a"), chunk(b"b"), chunk(b"c"), END]


@pytest.mark.asyncio
async def test_asgi_response_queue_sends_together_what_belongs_together():
    """User code on the loop gets two turns to add to a response's start, such as a
    middleware that passes on a response's start and its body in different turns."""
    queue = ASGIResponseQueue(batching=ResponseBatching(NEVER_S), threadsafe=False)

    async def respond():
        queue.put(START)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        queue.put(END)

    call = asyncio.create_task(respond())
    assert [batch async for batch in queue.batches(call)] == [[START, END]]


@pytest.mark.asyncio
async def test_asgi_response_queue_sends_websocket_messages_together():
    """WebSocket messages sent a turn apart go together, though none is held back."""
    queue = ASGIResponseQueue(batching=ResponseBatching(NEVER_S), threadsafe=False)
    a = {"type": "websocket.send", "text": "a"}
    b = {"type": "websocket.send", "text": "b"}

    async def respond():
        queue.put(a)
        await asyncio.sleep(0)
        queue.put(b)

    call = asyncio.create_task(respond())
    assert [batch async for batch in queue.batches(call)] == [[a, b]]


@pytest.fixture
def switch_threads_often():
    """Makes threads take turns as often as they can, to bring races out."""
    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    yield
    sys.setswitchinterval(interval)


@pytest.mark.asyncio
class TestASGIResponseQueueFromAnotherThread:
    async def test_wakes_consumer_on_loop_thread(self):
        loop = asyncio.get_running_loop()
        queue = ASGIResponseQueue(batching=ResponseBatching(0))
        batches = queue.batches(loop.create_future())
        batch = asyncio.create_task(anext(batches))
        await asyncio.sleep(0)  # Let the consumer start waiting on the event.

        # In debug mode asyncio rejects waking the waiter from a foreign thread.
        debug = loop.get_debug()
        try:
            loop.set_debug(True)
            await asyncio.to_thread(queue.put, END)
            assert await asyncio.wait_for(batch, 10) == [END]
        finally:
            loop.set_debug(debug)
        await batches.aclose()

    async def test_drain_while_sizing_a_chunk(self):
        """A concurrent drain must take a chunk and its byte count together."""
        loop = asyncio.get_running_loop()
        sizing = asyncio.Event()
        resume = threading.Event()

        class Body(bytes):
            def __len__(self):
                loop.call_soon_threadsafe(sizing.set)
                assert resume.wait(timeout=10)
                return super().__len__()

        queue = ASGIResponseQueue(batching=ResponseBatching(NEVER_S))
        batches = queue.batches(loop.create_future())
        queue.put(chunk(b"first"))
        large = chunk(Body(b"x" * queue.MAX_GATHERED_BYTES))
        producer = loop.run_in_executor(None, queue.put, large)
        try:
            await asyncio.wait_for(sizing.wait(), 10)
            received = await next_batch(batches)
        finally:
            resume.set()
            await producer
        # Either grouping is fine. No bytes should carry over to the next batch.
        if len(received) == 1:
            received.extend(await next_batch(batches))
        assert received == [chunk(b"first"), large]
        queue.put(chunk(b"x"))
        batch = asyncio.create_task(anext(batches))
        await assert_waits(batch)
        queue.put(END)
        assert await batch == [chunk(b"x"), END]
        await batches.aclose()

    @pytest.mark.parametrize("batch_timeout_s", [0, 0.001, NEVER_S])
    async def test_keeps_every_message_in_order(
        self, switch_threads_often, batch_timeout_s: float
    ):
        loop = asyncio.get_running_loop()
        for _ in range(50):
            batching = ResponseBatching(batch_timeout_s)
            queue = ASGIResponseQueue(batching=batching)
            call = loop.create_future()
            sent = [chunk(b"%d" % i) for i in range(200)] + [END]

            def put_all():
                for message in sent:
                    queue.put(message)
                loop.call_soon_threadsafe(call.set_result, None)

            async def take_all():
                return [m async for batch in queue.batches(call) for m in batch]

            thread = threading.Thread(target=put_all)
            thread.start()
            assert await asyncio.wait_for(take_all(), timeout=30) == sent
            thread.join()
            assert batching.num_streaming == 0

    async def test_misses_no_wake_up(self, switch_threads_often):
        """Each message is put as the loop starts to wait, once it took the one before,
        so there's no other message to make up for a missed wake-up. Bounded by time,
        so that a loaded machine runs fewer rounds instead of timing out."""
        loop = asyncio.get_running_loop()
        queue = ASGIResponseQueue(batching=ResponseBatching(0))
        call = loop.create_future()
        batches = queue.batches(call)
        num_put = 0
        num_taken = 0
        stop = False

        def put_one_at_a_time():
            nonlocal num_put
            deadline = time.monotonic() + 1
            try:
                while num_put < 20_000 and time.monotonic() < deadline:
                    # Spin, since a thread that sleeps wakes up too late for the race.
                    while num_taken < num_put:
                        if stop:
                            return
                    num_put += 1
                    queue.put(chunk(b"a"))
            finally:
                loop.call_soon_threadsafe(call.set_result, None)

        thread = threading.Thread(target=put_one_at_a_time)
        thread.start()
        try:
            while True:
                try:
                    # A missed wake-up leaves the loop waiting for good.
                    num_taken += len(await next_batch(batches))
                except StopAsyncIteration:
                    break
        finally:
            stop = True
            thread.join()
        assert num_taken == num_put > 0


@pytest.fixture
@pytest.mark.asyncio
def setup_receive_proxy(
    request,
) -> Generator[Tuple[ASGIReceiveProxy, MessageQueue], None, None]:
    # Param can be 'http' (default) or 'websocket' (ASGI scope type).
    type = getattr(request, "param", "http")

    queue = MessageQueue()

    async def receive_asgi_messages(request_id: str) -> bytes:
        await queue.wait_for_message()
        messages = queue.get_messages_nowait()
        for message in messages:
            if isinstance(message, Exception):
                raise message

        return pickle.dumps(messages)

    loop = get_or_create_event_loop()
    asgi_receive_proxy = ASGIReceiveProxy({"type": type}, "", receive_asgi_messages)
    receiver_task = loop.create_task(asgi_receive_proxy.fetch_until_disconnect())
    try:
        yield asgi_receive_proxy, queue
    except Exception:
        receiver_task.cancel()


@pytest.mark.asyncio
class TestASGIReceiveProxy:
    async def test_basic(
        self, setup_receive_proxy: Tuple[ASGIReceiveProxy, MessageQueue]
    ):
        asgi_receive_proxy, queue = setup_receive_proxy

        queue.put_nowait({"type": "foo"})
        queue.put_nowait({"type": "bar"})
        assert await asgi_receive_proxy() == {"type": "foo"}
        assert await asgi_receive_proxy() == {"type": "bar"}

        assert asgi_receive_proxy._queue.empty()

        # Once disconnect is received, it should be returned repeatedly.
        queue.put_nowait({"type": "http.disconnect"})
        for _ in range(100):
            assert await asgi_receive_proxy() == {"type": "http.disconnect"}

        # Subsequent messages should be ignored.
        queue.put_nowait({"type": "baz"})
        assert await asgi_receive_proxy() == {"type": "http.disconnect"}

    async def test_raises_exception(
        self, setup_receive_proxy: Tuple[ASGIReceiveProxy, MessageQueue]
    ):
        asgi_receive_proxy, queue = setup_receive_proxy

        queue.put_nowait({"type": "foo"})
        queue.put_nowait({"type": "bar"})
        assert await asgi_receive_proxy() == {"type": "foo"}
        assert await asgi_receive_proxy() == {"type": "bar"}

        queue.put_nowait(RuntimeError("oopsies"))
        with pytest.raises(RuntimeError, match="oopsies"):
            await asgi_receive_proxy()

    @pytest.mark.parametrize(
        "setup_receive_proxy",
        ["http", "websocket"],
        indirect=True,
    )
    async def test_return_disconnect_on_key_error(
        self, setup_receive_proxy: Tuple[ASGIReceiveProxy, MessageQueue]
    ):
        """If the proxy is no longer handling a given request, it raises a KeyError.

        In these cases, the ASGI receive proxy should return a disconnect message.

        See https://github.com/ray-project/ray/pull/44647 for details.
        """
        asgi_receive_proxy, queue = setup_receive_proxy

        queue.put_nowait({"type": "foo"})
        queue.put_nowait({"type": "bar"})
        assert await asgi_receive_proxy() == {"type": "foo"}
        assert await asgi_receive_proxy() == {"type": "bar"}

        queue.put_nowait(KeyError("not found"))
        for _ in range(100):
            if asgi_receive_proxy._type == "http":
                assert await asgi_receive_proxy() == {"type": "http.disconnect"}
            else:
                assert await asgi_receive_proxy() == {
                    "type": "websocket.disconnect",
                    "code": 1005,
                }

    async def test_receive_asgi_messages_raises(self):
        async def receive_asgi_messages(request_id: str) -> bytes:
            raise RuntimeError("maybe actor crashed")

        loop = get_or_create_event_loop()
        asgi_receive_proxy = ASGIReceiveProxy(
            {"type": "http"}, "", receive_asgi_messages
        )
        receiver_task = loop.create_task(asgi_receive_proxy.fetch_until_disconnect())

        try:
            with pytest.raises(RuntimeError, match="maybe actor crashed"):
                await asgi_receive_proxy()
        finally:
            receiver_task.cancel()


class MockMiddleware:
    """Mock middleware class for testing."""

    def __init__(self, name):
        self.name = name

    def __eq__(self, other):
        return isinstance(other, MockMiddleware) and self.name == other.name

    def __repr__(self):
        return f"MockMiddleware({self.name})"


@pytest.fixture
def base_http_options():
    """Provides basic HTTPOptions for testing."""
    return HTTPOptions(
        host="0.0.0.0",
        port=8000,
        request_timeout_s=30.0,
        keep_alive_timeout_s=5.0,
        middlewares=[],
    )


class TestConfigureHttpOptionsWithDefaults:
    """Test suite for configure_http_options_with_defaults function."""

    def test_basic_configuration(self, base_http_options):
        """Test basic configuration preserves settings."""
        result = configure_http_options_with_defaults(base_http_options)

        # Request timeout should be preserved
        assert result.request_timeout_s == 30.0
        # Keep alive timeout should be preserved (no env override)
        assert result.keep_alive_timeout_s == 5.0
        # Should initialize middlewares list
        assert result.middlewares == []
        # Original should not be modified
        assert base_http_options.request_timeout_s == 30.0

    @patch("ray.serve._private.http_util.call_function_from_import_path")
    @patch(
        "ray.serve._private.http_util.RAY_SERVE_HTTP_PROXY_CALLBACK_IMPORT_PATH",
        "my.module.callback",
    )
    def test_callback_middleware_injection(self, mock_call_function, base_http_options):
        """Test that the callback middleware is injected correctly."""

        # Arrange: Create a valid middleware by wrapping it with Starlette's Middleware class
        class CustomMiddleware(BaseHTTPMiddleware):
            async def dispatch(self, request, call_next):
                response = await call_next(request)  # Simply pass the request through
                return response

        # Mock the app argument
        mock_app = MagicMock()

        wrapped_middleware = Middleware(CustomMiddleware, app=mock_app)
        mock_call_function.return_value = [
            wrapped_middleware
        ]  # Return list of wrapped middleware

        # Act
        result = configure_http_middlewares(base_http_options)

        # Assert
        mock_call_function.assert_called_once_with(
            "my.module.callback"
        )  # Verify callback execution
        assert len(result.middlewares) == 1  # Ensure one middleware was injected
        assert isinstance(result.middlewares[0], Middleware)

    def test_callback_middleware_disabled(self, base_http_options):
        """Test that callback middleware is not loaded when disabled."""
        with patch(
            "ray.serve._private.http_util.RAY_SERVE_HTTP_PROXY_CALLBACK_IMPORT_PATH",
            "",
        ):
            result = configure_http_options_with_defaults(base_http_options)

            # Assert that no callback middleware is added
            assert result.middlewares == []

    def test_deep_copy_behavior(self, base_http_options):
        """Test that an original HTTPOptions object is not modified."""
        original_timeout = base_http_options.request_timeout_s

        result = configure_http_options_with_defaults(base_http_options)

        # Original should remain unchanged
        assert base_http_options.request_timeout_s == original_timeout
        # Result should be a different object
        assert result is not base_http_options


class TestBackpressureHTTPResponse:
    def test_backpressure_error_defaults_to_503_without_headers(self):
        status = get_http_response_status(BackPressureError(1, 1), None, "req-1")
        assert status.code == 503
        assert status.is_error
        assert status.headers is None
        assert "backpressure" in status.message

    def test_backpressure_error_with_configured_status_and_retry_after(self):
        exc = BackPressureError(1, 1, status_code=429, retry_after_s=7)
        status = get_http_response_status(exc, None, "req-1")
        assert status.code == 429
        assert status.is_error
        assert status.headers == [(b"retry-after", b"7")]

    def test_retry_after_headers_rounds_up_to_delay_seconds(self):
        assert retry_after_headers(None) is None
        assert retry_after_headers(0) == [(b"retry-after", b"0")]
        assert retry_after_headers(0.2) == [(b"retry-after", b"1")]
        assert retry_after_headers(7.5) == [(b"retry-after", b"8")]
        assert retry_after_headers(10) == [(b"retry-after", b"10")]
        # Negative values can't come from config (validated >= 0), but the
        # helper clamps at 0 so an invalid header is never sent on the wire.
        assert retry_after_headers(-5) == [(b"retry-after", b"0")]

    def test_deployment_unavailable_error_stays_503_without_headers(self):
        exc = DeploymentUnavailableError(DeploymentID(name="d", app_name="app"))
        status = get_http_response_status(exc, None, "req-1")
        assert status.code == 503
        assert status.headers is None

    def test_send_http_response_on_exception_emits_429_with_headers(self):
        status = ResponseStatus(
            code=429,
            is_error=True,
            message="Request dropped due to backpressure",
            headers=[(b"retry-after", b"5")],
        )
        messages = send_http_response_on_exception(status, response_started=False)
        start = messages[0]
        assert start["type"] == "http.response.start"
        assert start["status"] == 429
        assert [b"retry-after", b"5"] in [list(h) for h in start["headers"]]

        # Nothing can be sent if the response already started.
        assert send_http_response_on_exception(status, response_started=True) == []

    def test_convert_object_to_asgi_messages_extra_headers(self):
        messages = convert_object_to_asgi_messages(
            "hi", status_code=429, extra_headers=[(b"retry-after", b"3")]
        )
        headers = [list(h) for h in messages[0]["headers"]]
        assert [b"retry-after", b"3"] in headers

    def test_backpressure_error_pickle_round_trip(self):
        # The carried fields must survive pickling (e.g., when the error
        # crosses process boundaries wrapped in a RayTaskError).
        exc = pickle.loads(
            pickle.dumps(BackPressureError(3, 2, status_code=429, retry_after_s=1.5))
        )
        assert exc.status_code == 429
        assert exc.retry_after_s == 1.5
        assert "backpressure" in exc.message

        # Old-style construction without the new arguments still works.
        exc = pickle.loads(pickle.dumps(BackPressureError(3, 2)))
        assert exc.status_code == 503
        assert exc.retry_after_s is None


@pytest.mark.asyncio
@pytest.mark.parametrize("scope_type", ["http", "websocket"])
async def test_asgi_app_wrapper_copies_lifespan_state_into_request(scope_type):
    resource = object()

    @asynccontextmanager
    async def lifespan(app):
        yield {"resource": resource, "overridden": "lifespan"}

    wrapper = ASGIAppReplicaWrapper(FastAPI(lifespan=lifespan))
    await wrapper._run_asgi_lifespan_startup()

    seen = []

    async def record_scope(scope, receive, send):
        seen.append(scope["state"])

    wrapper._asgi_app = record_scope
    await wrapper(
        {"type": scope_type, "state": {"kept": 1, "overridden": "request"}}, None, None
    )
    request_state = seen[0]

    # The request has the lifespan's entries and its own, and its value wins.
    assert request_state == {"resource": resource, "kept": 1, "overridden": "request"}
    # The request gets a copy, so changing it doesn't change the lifespan state.
    assert request_state is not wrapper._serve_asgi_lifespan.state
    request_state["added"] = True
    assert wrapper._serve_asgi_lifespan.state == {
        "resource": resource,
        "overridden": "lifespan",
    }

    await wrapper._serve_asgi_lifespan.shutdown()


@pytest.mark.skipif(
    sys.platform != "linux",
    reason="Only on Linux do accepted sockets keep IPPROTO_TCP, which asyncio checks.",
)
def test_start_asgi_http_server_sets_tcp_nodelay():
    async def app(scope, receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    async def accepted_connection_nodelay() -> int:
        task, server = await start_asgi_http_server(
            app,
            HTTPOptions(host="127.0.0.1", port=0),
            event_loop=asyncio.get_running_loop(),
        )
        await async_wait_for_condition(lambda: server.started)
        port = server.servers[0].sockets[0].getsockname()[1]

        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n")
        await reader.readuntil(b"ok")
        (connection,) = server.server_state.connections
        nodelay = connection.transport.get_extra_info("socket").getsockopt(
            socket.IPPROTO_TCP, socket.TCP_NODELAY
        )

        writer.close()
        await writer.wait_closed()
        server.should_exit = True
        await task
        return nodelay

    # Plain asyncio: uvloop sets TCP_NODELAY on every TCP connection anyway.
    loop = asyncio.SelectorEventLoop()
    try:
        nodelay = loop.run_until_complete(accepted_connection_nodelay())
    finally:
        loop.close()
    assert nodelay


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
