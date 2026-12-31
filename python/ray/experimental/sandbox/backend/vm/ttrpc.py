"""A minimal ttRPC client, for talking to kata-agent over a stream socket.

ttRPC (github.com/containerd/ttrpc) is gRPC's message model without HTTP/2:
each frame is a 10-byte header -- payload length and stream ID (big-endian
uint32), message type and flags (uint8) -- followed by a protobuf payload. A
call is one ``Request`` frame on a new, odd stream ID, answered by one
``Response`` frame on the same ID. Only unary calls are implemented, which is
all the kata-agent API uses.

Calls are multiplexed over one connection: any number of threads may call at
once, and a blocking call (``ReadStdout``, ``WaitProcess``) holds only its own
stream. The far end is the guest, which is untrusted, so frames past
``MAX_MESSAGE_BYTES`` end the connection instead of being buffered.
"""

import select
import socket
import struct
import threading
import time
from typing import Dict, Optional, Type, TypeVar

from google.protobuf.message import DecodeError, Message

from ray.experimental.sandbox.backend.vm._proto import ttrpc_pb2

# ttRPC's own limit (messageLengthMax in containerd/ttrpc).
MAX_MESSAGE_BYTES = 4 << 20

_HEADER = struct.Struct(">IIBB")
# The largest stream ID the header holds; past it, IDs start over at 1.
_MAX_STREAM_ID = 0xFFFFFFFF
_TYPE_REQUEST = 1
_TYPE_RESPONSE = 2

# gRPC status codes that callers tell apart.
CODE_DEADLINE_EXCEEDED = 4
CODE_NOT_FOUND = 5

T = TypeVar("T", bound=Message)


class TtrpcError(Exception):
    """A call the server answered with a non-OK status."""

    def __init__(self, method: str, code: int, message: str):
        super().__init__(f"{method} failed (code {code}): {message}")
        self.method = method
        self.code = code
        self.message = message


class TtrpcConnectionError(ConnectionError):
    """The connection to the server is gone, so no call on it can complete."""


class _Pending:
    __slots__ = ("done", "response", "error")

    def __init__(self):
        self.done = threading.Event()
        self.response: Optional[ttrpc_pb2.Response] = None
        self.error: Optional[BaseException] = None


class TtrpcClient:
    """A ttRPC client over a connected stream socket, which it takes over.

    Args:
        sock: A connected, blocking stream socket.
    """

    def __init__(self, sock: socket.socket):
        self._sock = sock
        self._send_lock = threading.Lock()
        self._lock = threading.Lock()
        self._next_stream_id = 1
        self._pending: Dict[int, _Pending] = {}
        self._closed: Optional[BaseException] = None
        self._reader = threading.Thread(
            target=self._read_loop, name="ttrpc-reader", daemon=True
        )
        self._reader.start()

    @property
    def closed(self) -> bool:
        """Whether the connection is gone."""
        return self._closed is not None

    def call(
        self,
        service: str,
        method: str,
        request: Message,
        response_type: Type[T],
        timeout: Optional[float] = None,
    ) -> T:
        """Call ``service/method`` and wait for its response.

        Args:
            service: The fully qualified service name, such as
                ``grpc.AgentService``.
            method: The method name.
            request: The request message.
            response_type: The response message class.
            timeout: Seconds to wait for the response, sent to the server as
                the call's deadline too. None waits as long as it takes.

        Returns:
            The decoded response.

        Raises:
            TtrpcError: The server answered with a non-OK status.
            TtrpcConnectionError: The connection broke before the response.
            TimeoutError: No response within ``timeout``, or the server gave
                the call up then.
        """
        envelope = ttrpc_pb2.Request(
            service=service,
            method=method,
            payload=request.SerializeToString(),
            timeout_nano=int(timeout * 1e9) if timeout else 0,
        )
        body = envelope.SerializeToString()
        if len(body) > MAX_MESSAGE_BYTES:
            raise ValueError(
                f"{method} request is {len(body)} bytes, over ttRPC's "
                f"{MAX_MESSAGE_BYTES}-byte limit"
            )
        pending = _Pending()
        with self._lock:
            if self._closed is not None:
                raise TtrpcConnectionError(
                    f"ttRPC connection is closed: {self._closed}"
                ) from self._closed
            stream_id = self._take_stream_id()
            self._pending[stream_id] = pending
        deadline = None if timeout is None else time.monotonic() + timeout
        try:
            self._send(
                method,
                _HEADER.pack(len(body), stream_id, _TYPE_REQUEST, 0) + body,
                deadline,
            )
            # Only this call times out: the connection, and every other call
            # on it, goes on, and a late answer is dropped.
            if not pending.done.wait(
                None if deadline is None else max(0.0, deadline - time.monotonic())
            ):
                raise TimeoutError(f"{method} got no response within {timeout} s")
        finally:
            with self._lock:
                self._pending.pop(stream_id, None)
        if pending.error is not None:
            raise TtrpcConnectionError(f"{method}: {pending.error}") from pending.error
        status = pending.response.status
        if status.code == CODE_DEADLINE_EXCEEDED and timeout is not None:
            # The server gave up at the same deadline, and said so first.
            raise TimeoutError(f"{method} got no response within {timeout} s")
        if status.code != 0:
            raise TtrpcError(method, status.code, status.message)
        return response_type.FromString(pending.response.payload)

    def _take_stream_id(self) -> int:
        """The next odd stream ID that no call waits on, under ``_lock``.

        IDs start over at 1 past the header's 32 bits, as a connection that
        lives for billions of calls, such as a long-lived sandbox's, gets
        there. The server keys a stream by its ID only while it's open.
        """
        while True:
            stream_id = self._next_stream_id
            self._next_stream_id += 2
            if self._next_stream_id > _MAX_STREAM_ID:
                self._next_stream_id = 1
            if stream_id not in self._pending:
                return stream_id

    def _send(self, method: str, frame: bytes, deadline: Optional[float]) -> None:
        """Send one frame whole, by ``deadline`` (``time.monotonic()``).

        A guest that stops reading, such as a paused VM's, fills the socket,
        and another call's frame may be waiting to go out; either way the
        call's timeout holds.

        Args:
            method: The call's method, for errors.
            frame: The frame.
            deadline: When to give up, or None to wait as long as it takes.

        Raises:
            TimeoutError: Nothing of the frame went out by ``deadline``; the
                connection goes on.
            TtrpcConnectionError: The connection failed, or only part of the
                frame went out, which leaves the stream unreadable.
        """

        def remaining() -> float:
            return -1 if deadline is None else max(0.0, deadline - time.monotonic())

        if not self._send_lock.acquire(timeout=remaining()):
            raise TimeoutError(f"{method} couldn't be sent within its timeout")
        view = memoryview(frame)
        try:
            poller = None
            while view:
                try:
                    view = view[self._sock.send(view, socket.MSG_DONTWAIT) :]
                    continue
                except BlockingIOError:
                    pass
                wait = remaining()
                if wait == 0:
                    break
                if poller is None:
                    poller = select.poll()
                    poller.register(self._sock.fileno(), select.POLLOUT)
                poller.poll(None if wait < 0 else wait * 1000)
        except (OSError, ValueError) as err:
            # ValueError: the socket was closed under the send.
            self._fail(err)
            raise TtrpcConnectionError(f"{method}: {err}") from err
        finally:
            self._send_lock.release()
        if not view:
            return
        if len(view) == len(frame):
            raise TimeoutError(f"{method} couldn't be sent within its timeout")
        error = TtrpcConnectionError(
            f"{method}: only part of the request went out within its timeout"
        )
        self._fail(error)
        raise error

    def close(self) -> None:
        """Close the connection, failing every call still waiting on it."""
        self._fail(TtrpcConnectionError("closed by the client"))
        try:
            self._sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._sock.close()

    def _fail(self, error: BaseException) -> None:
        with self._lock:
            if self._closed is None:
                self._closed = error
            waiting = list(self._pending.values())
            self._pending.clear()
        for pending in waiting:
            pending.error = error
            pending.done.set()

    def _recv_exactly(self, size: int) -> bytes:
        chunks = []
        while size:
            chunk = self._sock.recv(min(size, 1 << 20))
            if not chunk:
                raise TtrpcConnectionError("connection closed by the server")
            chunks.append(chunk)
            size -= len(chunk)
        return b"".join(chunks)

    def _read_loop(self) -> None:
        try:
            while True:
                length, stream_id, message_type, _ = _HEADER.unpack(
                    self._recv_exactly(_HEADER.size)
                )
                if length > MAX_MESSAGE_BYTES:
                    raise TtrpcConnectionError(
                        f"server sent a {length}-byte frame, over the "
                        f"{MAX_MESSAGE_BYTES}-byte limit"
                    )
                payload = self._recv_exactly(length)
                if message_type != _TYPE_RESPONSE:
                    continue
                with self._lock:
                    pending = self._pending.get(stream_id)
                if pending is None:
                    # A call that timed out, answered late.
                    continue
                try:
                    pending.response = ttrpc_pb2.Response.FromString(payload)
                except DecodeError as err:
                    pending.error = err
                pending.done.set()
        except (OSError, TtrpcConnectionError, struct.error) as err:
            self._fail(err)
        except BaseException as err:
            # Whatever ends the reader fails every call waiting on it, which
            # would otherwise wait for good, as calls without a timeout do.
            self._fail(err)
            raise
