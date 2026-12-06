"""Request/reply over ZMQ, for the P/D router's prefill call to a P replica.

``ZmqRpcClient`` keeps one DEALER socket per server and multiplexes concurrent
calls on it. ``ZmqRpcServer`` binds a ROUTER socket and runs each call as a task.
"""

import asyncio
import contextlib
import itertools
from typing import Awaitable, Callable, Dict, List, Optional, Tuple

import zmq
import zmq.asyncio as zmq_asyncio

from ray.llm._internal.serve.observability.logging import get_logger
from ray.llm._internal.serve.routing_policies.kv_aware.token_channel import (
    _close_socket,
    _new_socket,
)

logger = get_logger(__name__)

# Wire format. Client -> server: [call_id, kind, payload], where kind is _CALL
# or _CANCEL. Server -> client: [call_id, status, payload], where status is _OK
# (payload is the result) or _ERROR (payload is a UTF-8 message).
_CALL, _CANCEL = b"call", b"cancel"
_OK, _ERROR = b"ok", b"error"
# The client drops a connection that is silent this long, so calls to a node
# that vanished fail instead of waiting out their timeout.
_HEARTBEAT_INTERVAL_MS = 5_000
_HEARTBEAT_TIMEOUT_MS = 30_000


class ZmqRpcError(RuntimeError):
    """The server's handler raised. The message carries its error."""


class _RpcChannel:
    """One DEALER connection to a ``ZmqRpcServer`` and its calls in flight.

    The channel closes itself when the connection drops and fails its calls
    with ``ConnectionError``, since their replies can no longer arrive.
    """

    def __init__(self, context: zmq_asyncio.Context, endpoint: str):
        self.endpoint = endpoint
        self._pending: Dict[bytes, asyncio.Future] = {}
        socket = _new_socket(context, zmq.DEALER)
        socket.setsockopt(zmq.HEARTBEAT_IVL, _HEARTBEAT_INTERVAL_MS)
        socket.setsockopt(zmq.HEARTBEAT_TIMEOUT, _HEARTBEAT_TIMEOUT_MS)
        self._monitor = socket.get_monitor_socket(zmq.EVENT_DISCONNECTED)
        socket.connect(endpoint)
        self._socket = socket
        self._task = asyncio.create_task(self._run())

    @property
    def closed(self) -> bool:
        return self._task.done()

    async def call(self, call_id: bytes, payload: bytes) -> bytes:
        future = asyncio.get_running_loop().create_future()
        self._pending[call_id] = future
        try:
            try:
                # Queues while the connection is still being established.
                await self._socket.send_multipart([call_id, _CALL, payload], copy=False)
            except zmq.ZMQError as e:
                # E.g. the connection dropped and closed the socket mid-send.
                raise ConnectionError(f"Failed to call {self.endpoint}: {e}") from e
            return await future
        except BaseException:
            if self._pending.pop(call_id, None) is not None and not self.closed:
                # Cancelled or timed out: tell the server to stop the work
                # nobody awaits anymore. Best effort, the server may be gone.
                with contextlib.suppress(zmq.ZMQError):
                    sent = self._socket.send_multipart(
                        [call_id, _CANCEL, b""], flags=zmq.NOBLOCK
                    )
                    # Nobody awaits the send, so retrieve its error if it fails.
                    sent.add_done_callback(lambda f: f.cancelled() or f.exception())
            raise

    async def _run(self) -> None:
        poller = zmq_asyncio.Poller()
        poller.register(self._socket, zmq.POLLIN)
        poller.register(self._monitor, zmq.POLLIN)
        error = ConnectionError(f"Lost the connection to {self.endpoint}.")
        try:
            while True:
                ready = dict(await poller.poll())
                if self._socket in ready:
                    self._resolve(await self._socket.recv_multipart())
                if self._monitor in ready:
                    return  # Only EVENT_DISCONNECTED is monitored.
        except asyncio.CancelledError:
            error = ConnectionError(f"Closed the connection to {self.endpoint}.")
            raise
        finally:
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(error)
            self._pending.clear()
            with contextlib.suppress(zmq.ZMQError):
                self._socket.disable_monitor()
            _close_socket(self._monitor)
            _close_socket(self._socket)

    def _resolve(self, frames: List[bytes]) -> None:
        call_id, status, payload = frames
        future = self._pending.pop(call_id, None)
        if future is None or future.done():
            return  # The caller already gave up.
        if status == _OK:
            future.set_result(payload)
        else:
            future.set_exception(ZmqRpcError(payload.decode(errors="replace")))

    async def close(self) -> None:
        self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._task


class ZmqRpcClient:
    """Calls ``ZmqRpcServer`` endpoints, over one connection per server.

    A call returns the handler's reply, or raises ``ZmqRpcError`` (the handler
    raised), ``ConnectionError`` (the connection dropped, e.g. the server
    died), or ``asyncio.TimeoutError``. A call that times out or is cancelled
    cancels its handler on the server. Use from one event loop.
    """

    def __init__(self):
        self._context: Optional[zmq_asyncio.Context] = None
        self._channels: Dict[str, _RpcChannel] = {}
        self._call_ids = itertools.count()

    async def call(self, endpoint: str, payload: bytes, *, timeout_s: float) -> bytes:
        channel = self._channels.get(endpoint)
        if channel is None or channel.closed:
            if self._context is None:
                self._context = zmq_asyncio.Context()
            # Forget the servers whose connection dropped. A server that's
            # still there gets a new connection on its next call.
            self._channels = {e: c for e, c in self._channels.items() if not c.closed}
            channel = self._channels[endpoint] = _RpcChannel(self._context, endpoint)
        call_id = next(self._call_ids).to_bytes(8, "big")
        return await asyncio.wait_for(channel.call(call_id, payload), timeout_s)

    async def close(self) -> None:
        channels, self._channels = list(self._channels.values()), {}
        await asyncio.gather(*(channel.close() for channel in channels))
        if self._context is not None:
            self._context.term()
            self._context = None


class ZmqRpcServer:
    """Serves ``ZmqRpcClient`` calls on a ROUTER socket bound to a free port.

    Each call runs as its own task on this event loop, so a slow call never
    delays the others. A cancel frame from the caller cancels the call's task,
    which then sends no reply. A handler error is sent back as the reply.
    """

    def __init__(self, handler: Callable[[bytes], Awaitable[bytes]]):
        self._handler = handler
        self._socket: Optional[zmq_asyncio.Socket] = None
        self._task: Optional[asyncio.Task] = None
        self._calls: Dict[Tuple[bytes, bytes], asyncio.Task] = {}

    def start(self) -> int:
        """Bind to a free port, start serving calls, and return the port."""
        self._socket = _new_socket(zmq_asyncio.Context.instance(), zmq.ROUTER)
        port = self._socket.bind_to_random_port("tcp://*")
        self._task = asyncio.create_task(self._run())
        return port

    async def _run(self) -> None:
        while True:
            identity, call_id, kind, payload = await self._socket.recv_multipart()
            key = (identity, call_id)
            if kind == _CANCEL:
                task = self._calls.pop(key, None)
                if task is not None:
                    task.cancel()
            else:
                task = asyncio.create_task(self._serve(identity, call_id, payload))
                self._calls[key] = task
                task.add_done_callback(lambda _, key=key: self._calls.pop(key, None))

    async def _serve(self, identity: bytes, call_id: bytes, payload: bytes) -> None:
        try:
            reply = [_OK, await self._handler(payload)]
        except asyncio.CancelledError:
            return  # The caller gave up, or the server is closing.
        except Exception as e:
            logger.warning("ZMQ RPC handler failed: %r", e)
            reply = [_ERROR, f"{type(e).__name__}: {e}".encode()]
        # ZMQ drops a reply to a caller that has disconnected.
        await self._socket.send_multipart([identity, call_id, *reply], copy=False)

    async def close(self) -> None:
        tasks = [*self._calls.values(), self._task]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        _close_socket(self._socket)
