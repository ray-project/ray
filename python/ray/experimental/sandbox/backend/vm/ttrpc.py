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

import socket
import struct
import threading
from typing import Dict, Optional, Type, TypeVar

from google.protobuf.message import DecodeError, Message

from ray.experimental.sandbox.backend.vm._proto import ttrpc_pb2

# ttRPC's own limit (messageLengthMax in containerd/ttrpc).
MAX_MESSAGE_BYTES = 4 << 20

_HEADER = struct.Struct(">IIBB")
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
            TimeoutError: No response within ``timeout``.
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
            stream_id = self._next_stream_id
            self._next_stream_id += 2
            self._pending[stream_id] = pending
        try:
            with self._send_lock:
                self._sock.sendall(
                    _HEADER.pack(len(body), stream_id, _TYPE_REQUEST, 0) + body
                )
            if not pending.done.wait(timeout):
                raise TimeoutError(f"{method} got no response within {timeout} s")
        except OSError as err:
            self._fail(err)
            raise TtrpcConnectionError(f"{method}: {err}") from err
        finally:
            with self._lock:
                self._pending.pop(stream_id, None)
        if pending.error is not None:
            raise TtrpcConnectionError(f"{method}: {pending.error}") from pending.error
        status = pending.response.status
        if status.code != 0:
            raise TtrpcError(method, status.code, status.message)
        return response_type.FromString(pending.response.payload)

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
