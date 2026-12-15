"""A direct call path from API replicas to sandbox node hosts.

A replica normally sends one Ray task per call to a node host. The opt-in
channel multiplexes the reads in CHANNEL_METHODS over one TCP connection per
replica event loop and host. Calls that can change state always travel via
Ray.

The channel answers a call with its result or not at all. When the method
raises, the reply is too large, the host stops answering or the connection
breaks, the caller gets ``HostChannelError`` and repeats the call through
Ray, so results, errors and timeouts are those of a Ray call. Only reads are
served, so the repeat is safe.

Enable this only on a trusted, isolated node network. The endpoint listens on
the node IP. The client obtains a token from the actor and sends it before
any request is decoded. The token and msgpack payloads travel in plaintext.
A network observer could read them and reuse the token.
"""

import asyncio
import hmac
import logging
import secrets
import socket
import struct
from typing import Any, Dict, FrozenSet, Optional, Set, Tuple

import msgpack

logger = logging.getLogger(__name__)

_HEADER = struct.Struct("!I")
# A request is a method name, ids and a wait time. A reply above its limit
# isn't sent: its caller gets the result through Ray.
_MAX_REQUEST_BYTES = 1 << 20
_MAX_REPLY_BYTES = 16 << 20
# Largest first frame (the token) a connection may send.
_MAX_HELLO_BYTES = 256
# How long a new connection may take to present its token, and how many may
# be doing so at once: the server's process hosts every sandbox on its node.
_HELLO_SECONDS = 2.0
_MAX_UNAUTHENTICATED = 16
# Calls one connection may have running; a replica's calls beyond this use Ray.
_MAX_CALLS_PER_CONNECTION = 10_000
# A peer that vanished without closing its connection is noticed in about
# 30 s: by probes while the connection is idle and, on Linux, by a bound on
# how long sent data may stay unacknowledged (milliseconds).
_KEEPALIVE = (
    ("TCP_KEEPIDLE", 10),
    ("TCP_KEEPINTVL", 5),
    ("TCP_KEEPCNT", 4),
    ("TCP_USER_TIMEOUT", 30_000),
)


class HostChannelError(ConnectionError):
    """The channel did not answer a call; repeat it through Ray."""


def _frame(data: bytes) -> bytes:
    return _HEADER.pack(len(data)) + data


def _pack(obj: Any) -> bytes:
    return _frame(msgpack.packb(obj, use_bin_type=True))


async def _read_bytes(reader: asyncio.StreamReader, limit: int) -> bytes:
    (size,) = _HEADER.unpack(await reader.readexactly(_HEADER.size))
    if size > limit:
        raise HostChannelError(f"frame of {size} bytes exceeds the limit")
    return await reader.readexactly(size)


async def _read_frame(reader: asyncio.StreamReader, limit: int) -> Any:
    data = await _read_bytes(reader, limit)
    return msgpack.unpackb(data, raw=False, strict_map_key=False)


def _keep_alive(writer: asyncio.StreamWriter) -> None:
    sock = writer.get_extra_info("socket")
    if sock is None:
        return
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    for name, value in _KEEPALIVE:
        option = getattr(socket, name, None)  # None where the platform lacks it
        if option is not None:
            sock.setsockopt(socket.IPPROTO_TCP, option, value)


def _use_ray(call_id: Any, reason: str) -> bytes:
    """The reply that makes the caller repeat its call through Ray."""
    return _pack([call_id, False, reason])


def _reply(call_id: Any, result: Any) -> bytes:
    """The reply that carries ``result``, or ``_use_ray`` if it can't be sent."""
    # Measured before packing, so a large file or output isn't copied on the
    # host's event loop only to be refused.
    values = result.values() if isinstance(result, dict) else (result,)
    if sum(len(v) for v in values if isinstance(v, (bytes, str))) <= _MAX_REPLY_BYTES:
        try:
            data = _pack([call_id, True, result])
        except Exception as exc:  # noqa: BLE001 - a result msgpack can't carry
            return _use_ray(call_id, repr(exc))
        # Text beyond ASCII packs to more bytes than the characters counted.
        if len(data) <= _MAX_REPLY_BYTES:
            return data
    return _use_ray(call_id, "the reply exceeds the channel's limit")


class HostChannelServer:
    """Serves ``methods`` of one object over token-checked connections.

    Args:
        target: The object whose (async or plain) methods are called.
        methods: Names of the methods connections may call.
    """

    def __init__(self, target: Any, methods: FrozenSet[str]) -> None:
        self._target = target
        self._methods = methods
        self._server: Optional[asyncio.AbstractServer] = None
        # How to connect, token included, while listening.
        self._endpoint: Optional[Dict[str, Any]] = None
        # Starts and closes take turns, so the last one decides.
        self._lock = asyncio.Lock()
        self._unauthenticated = 0
        # Hold each read until it finishes or its connection goes away.
        self._connections: Dict[asyncio.StreamWriter, Set[asyncio.Task]] = {}

    async def start(self, address: str) -> Dict[str, Any]:
        """Listen on ``address`` unless already listening; return how to connect."""
        async with self._lock:
            if self._server is None:
                self._server = await asyncio.start_server(
                    self._serve, host=address, port=0
                )
                self._endpoint = {
                    "address": address,
                    "port": self._server.sockets[0].getsockname()[1],
                    "token": secrets.token_hex(32),
                }
            return dict(self._endpoint)

    async def close(self) -> None:
        """Stop listening, drop every connection and forget the token.

        Callers fall back to Ray. A later ``start`` listens on a new port
        with a new token.
        """
        async with self._lock:
            server = self._server
            if server is not None:
                server.close()
            self._server = self._endpoint = None
            # Some event loops wait for accepted connections in wait_closed.
            await asyncio.gather(*(self._disconnect(w) for w in self._connections))
            if server is not None:
                await server.wait_closed()

    async def _disconnect(self, writer: asyncio.StreamWriter) -> None:
        calls = self._connections.pop(writer, None)
        if calls is None:
            return
        writer.close()
        for task in calls:
            task.cancel()
        if calls:
            await asyncio.gather(*calls, return_exceptions=True)

    async def _has_token(self, reader: asyncio.StreamReader) -> bool:
        if self._unauthenticated >= _MAX_UNAUTHENTICATED:
            return False
        self._unauthenticated += 1
        try:
            # Raw bytes, compared before this peer's input is decoded at all.
            hello = await asyncio.wait_for(
                _read_bytes(reader, _MAX_HELLO_BYTES), _HELLO_SECONDS
            )
        finally:
            self._unauthenticated -= 1
        endpoint = self._endpoint
        return endpoint is not None and hmac.compare_digest(
            hello, endpoint["token"].encode()
        )

    async def _serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        calls: Set[asyncio.Task] = set()
        self._connections[writer] = calls
        try:
            if self._endpoint is None or not await self._has_token(reader):
                return
            _keep_alive(writer)
            write_lock = asyncio.Lock()
            slots = asyncio.Semaphore(_MAX_CALLS_PER_CONNECTION)
            while True:
                request = await _read_frame(reader, _MAX_REQUEST_BYTES)
                if writer.is_closing():
                    return
                task = asyncio.ensure_future(
                    self._call(writer, write_lock, slots, *request)
                )
                calls.add(task)
                task.add_done_callback(calls.discard)
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError):
            pass
        except Exception as exc:  # noqa: BLE001 - a bad peer must not kill the host
            logger.warning("Closing a host channel connection: %r", exc)
        finally:
            await self._disconnect(writer)

    async def _call(
        self,
        writer: asyncio.StreamWriter,
        write_lock: asyncio.Lock,
        slots: asyncio.Semaphore,
        call_id: Any,
        method: str,
        args: list,
        kwargs: dict,
    ) -> None:
        result: Any = None
        refusal: Optional[str] = None
        try:
            if method not in self._methods:
                refusal = f"{method!r} is not served over the host channel"
            elif slots.locked():
                refusal = "too many calls in flight on this connection"
            else:
                async with slots:
                    result = getattr(self._target, method)(*args, **kwargs)
                    if asyncio.iscoroutine(result):
                        result = await result
        except BaseException:  # noqa: BLE001 - the caller's Ray call reports it
            if writer.is_closing():
                return
            # Logged here with its traceback; a cancellation is answered too,
            # so no caller waits for a reply that will never come.
            logger.exception("Host channel call %r failed", method)
            refusal = "the call failed on the host"
        # One reply at a time is packed and waits in the connection's buffer.
        async with write_lock:
            if writer.is_closing():
                return
            if refusal is None:
                writer.write(_reply(call_id, result))
            else:
                writer.write(_use_ray(call_id, refusal))
            try:
                await writer.drain()
            except OSError:
                pass


class HostChannel:
    """One connection to a node host's ``HostChannelServer``.

    Bound to the event loop it was created on; ``call`` must run there.
    """

    def __init__(self, endpoint: Dict[str, Any]) -> None:
        self._endpoint = endpoint
        self._writer: Optional[asyncio.StreamWriter] = None
        self._reader_task: Optional[asyncio.Task] = None
        # Call id -> the call's future and the timer of its deadline.
        self._pending: Dict[int, Tuple[asyncio.Future, asyncio.TimerHandle]] = {}
        self._next_id = 0
        # Why the channel stopped working, once it has.
        self.error: Optional[HostChannelError] = None

    async def connect(self) -> None:
        reader, writer = await asyncio.open_connection(
            self._endpoint["address"], self._endpoint["port"]
        )
        _keep_alive(writer)
        writer.write(_frame(self._endpoint["token"].encode()))
        self._writer = writer
        self._reader_task = asyncio.ensure_future(self._read_replies(reader))

    @property
    def ready(self) -> bool:
        return self._writer is not None and self.error is None

    def call(
        self, method: str, args: tuple, kwargs: dict, timeout: float
    ) -> "asyncio.Future[Any]":
        """Send a call now; the future resolves to its result.

        The future fails with ``HostChannelError`` when the channel can't
        answer the call, and so does sending arguments msgpack can't carry:
        the caller uses Ray instead. A call still unanswered after
        ``timeout`` seconds, awaited or not, means the host has stopped
        answering: it closes the channel, which fails every unanswered call.
        """
        if not self.ready:
            raise HostChannelError("the host channel is not connected")
        self._next_id += 1
        call_id = self._next_id
        try:
            data = _pack([call_id, method, list(args), kwargs])
        except Exception as exc:
            raise HostChannelError(f"arguments msgpack can't carry: {exc}") from exc
        if len(data) > _MAX_REQUEST_BYTES:
            raise HostChannelError("the arguments exceed the channel's limit")
        loop = asyncio.get_running_loop()
        try:
            self._writer.write(data)
        except Exception as exc:
            error = HostChannelError(f"host channel write failed: {exc!r}")
            self._fail(error)
            raise error from exc
        future = loop.create_future()
        timer = loop.call_later(
            timeout,
            self._fail,
            HostChannelError(f"no reply to a {method} call in {timeout:g} s"),
        )
        self._pending[call_id] = (future, timer)
        return future

    async def _read_replies(self, reader: asyncio.StreamReader) -> None:
        error = HostChannelError("the host closed the channel")
        try:
            while True:
                call_id, ok, value = await _read_frame(reader, _MAX_REPLY_BYTES)
                future, timer = self._pending.pop(call_id, (None, None))
                if future is None:
                    continue
                timer.cancel()
                if future.done():
                    continue  # its caller stopped waiting
                if ok is True:
                    future.set_result(value)
                else:
                    future.set_exception(HostChannelError(str(value)))
        except asyncio.CancelledError:
            error = HostChannelError("host channel closed")
            raise
        except Exception as exc:  # noqa: BLE001 - a lost or garbled connection
            error = HostChannelError(f"host channel lost: {exc!r}")
        finally:
            self._fail(error)

    def _fail(self, error: HostChannelError) -> None:
        """Close the channel; every unanswered call fails with ``error``."""
        if self.error is None:
            self.error = error
        pending, self._pending = self._pending, {}
        for future, timer in pending.values():
            timer.cancel()
            if not future.done():
                future.set_exception(error)
        if self._writer is not None:
            self._writer.close()

    def close(self) -> None:
        if self._reader_task is not None:
            self._reader_task.cancel()
        self._fail(HostChannelError("host channel closed"))
