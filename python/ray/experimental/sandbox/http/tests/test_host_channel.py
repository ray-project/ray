import asyncio
import logging
import socket
import struct
import sys
from types import SimpleNamespace

import msgpack
import pytest

from ray.experimental.sandbox.http import (
    grpc_facade,
    host_channel,
    resolver as resolver_module,
)
from ray.experimental.sandbox.http._proto import (
    sandbox_control_pb2 as api_pb2,
    sandbox_exec_pb2 as sr_pb2,
)
from ray.experimental.sandbox.http.host import SandboxHost
from ray.experimental.sandbox.http.host_channel import (
    HostChannel,
    HostChannelError,
    HostChannelServer,
)
from ray.experimental.sandbox.http.node_host import CHANNEL_METHODS, SandboxNodeHost
from ray.experimental.sandbox.http.resolver import (
    NODE_HOST_PREFIX,
    HostedSandboxHandle,
    RayActorHandleResolver,
)
from ray.experimental.sandbox.http.schemas import SandboxAPISettings
from ray.experimental.sandbox.http.tests.conftest import FakeSandboxRuntime

# Long enough that no call in these tests reaches its deadline by accident.
_NO_DEADLINE = 60.0


@pytest.fixture
def channel_log(caplog, monkeypatch):
    """Capture each record once, regardless of Ray's logger configuration."""
    loggers = [logging.getLogger(m.__name__) for m in (host_channel, resolver_module)]
    for logger in loggers:
        monkeypatch.setattr(logger, "propagate", False)
        logger.addHandler(caplog.handler)
        caplog.set_level(logging.DEBUG, logger=logger.name)
    try:
        yield caplog
    finally:
        for logger in loggers:
            logger.removeHandler(caplog.handler)


class _HostError(Exception):
    pass


class _Host:
    """Stands in for a SandboxNodeHost: async and plain methods."""

    def __init__(self) -> None:
        self.release = asyncio.Event()
        self.calls = []

    async def describe(self, sandbox_id, wait_seconds=0.0):
        self.calls.append("describe")
        if sandbox_id == "sb-undecodable":
            b"\xff".decode("utf-8")  # an exception built from five arguments
        if sandbox_id == "sb-custom":
            raise _HostError("custom failure")
        if sandbox_id == "sb-cancelled":
            raise asyncio.CancelledError()
        if sandbox_id == "sb-set":
            return {"labels": {1, 2}}  # msgpack can't carry a set
        return {"sandbox_id": sandbox_id, "status": "running"}

    async def get_exec_by_key(self, sandbox_id, exec_key, wait_seconds=0.0):
        self.calls.append("get_exec_by_key")
        if exec_key == "file":
            return {"content": bytes(range(256)) * (8 * 4096)}  # 8 MiB
        if exec_key == "text":
            return {"stdout": "é" * 600}
        await self.release.wait()
        return {"exec_key": exec_key, "status": "completed"}

    async def start_exec(self, sandbox_id, command, exec_key=None):
        self.calls.append("start_exec")
        raise ValueError(f"bad command {command!r}")

    def stdin_status(self, sandbox_id, exec_key):
        return {"sandbox_id": sandbox_id, "exec_key": exec_key}

    async def write_file(self, sandbox_id, path, content, append=False):
        return {"ok": True}

    async def warm_status(self):
        return {}


async def _connected(server: HostChannelServer) -> HostChannel:
    channel = HostChannel(await server.start("127.0.0.1"))
    await channel.connect()
    return channel


def _call(channel: HostChannel, method: str, *args, **kwargs) -> "asyncio.Future":
    return channel.call(method, args, kwargs, _NO_DEADLINE)


def test_calls_round_trip_and_other_methods_are_left_to_ray():
    async def scenario():
        server = HostChannelServer(_Host(), CHANNEL_METHODS)
        channel = await _connected(server)
        assert await _call(channel, "describe", "sb-1") == {
            "sandbox_id": "sb-1",
            "status": "running",
        }
        # Plain methods are served too.
        assert await _call(channel, "stdin_status", "sb-1", "k") == {
            "sandbox_id": "sb-1",
            "exec_key": "k",
        }
        # A lost command reply must not trigger a replay, and only the
        # listed methods are served: the caller is sent to Ray for the rest.
        with pytest.raises(HostChannelError, match="not served"):
            await _call(channel, "start_exec", "sb-1", ["x"], exec_key="k")
        with pytest.raises(HostChannelError, match="not served"):
            await _call(channel, "warm_status")
        # Arguments msgpack can't carry never leave the caller.
        with pytest.raises(HostChannelError):
            _call(channel, "describe", {1, 2})
        # The connection survives all of them.
        assert (await _call(channel, "describe", "sb-2"))["sandbox_id"] == "sb-2"
        channel.close()
        await server.close()

    asyncio.run(scenario())


def test_replies_far_above_the_stream_limit_round_trip():
    """A reply many times asyncio's 64 KiB stream limit arrives whole: a read
    for more than the buffer holds resumes the paused transport."""

    async def scenario():
        server = HostChannelServer(_Host(), CHANNEL_METHODS)
        channel = await _connected(server)
        try:
            result = await asyncio.wait_for(
                _call(channel, "get_exec_by_key", "sb-1", "file"), 30
            )
        finally:
            channel.close()
            await server.close()
        return result["content"] == bytes(range(256)) * (8 * 4096)

    assert asyncio.run(scenario())


def test_a_reply_over_the_limit_is_left_to_ray(monkeypatch):
    """Neither a result whose strings are over the limit nor one that only
    packs to more than the limit is sent; the connection stays usable."""
    monkeypatch.setattr(host_channel, "_MAX_REPLY_BYTES", 1024)
    packed = []
    pack = host_channel._pack
    monkeypatch.setattr(
        host_channel, "_pack", lambda obj: packed.append(obj) or pack(obj)
    )

    async def scenario():
        server = HostChannelServer(_Host(), CHANNEL_METHODS)
        channel = await _connected(server)
        # 8 MiB of bytes: refused by its length alone, never packed.
        with pytest.raises(HostChannelError, match="exceeds"):
            await _call(channel, "get_exec_by_key", "sb-1", "file")
        assert not any(reply[1] is True for reply in packed if len(reply) == 3)
        # 600 characters that pack to 1,200 bytes.
        with pytest.raises(HostChannelError, match="exceeds"):
            await _call(channel, "get_exec_by_key", "sb-1", "text")
        assert (await _call(channel, "describe", "sb-1"))["status"] == "running"
        channel.close()
        await server.close()

    asyncio.run(scenario())


def test_calls_run_concurrently():
    async def scenario():
        host = _Host()
        server = HostChannelServer(host, CHANNEL_METHODS)
        channel = await _connected(server)
        waiting = _call(channel, "get_exec_by_key", "sb-1", "k")
        # A long poll does not hold up the calls behind it.
        assert (await _call(channel, "describe", "sb-1"))["status"] == "running"
        assert not waiting.done()
        host.release.set()
        assert (await waiting)["status"] == "completed"
        channel.close()
        await server.close()

    asyncio.run(scenario())


def test_calls_beyond_a_connections_limit_are_left_to_ray(monkeypatch):
    monkeypatch.setattr(host_channel, "_MAX_CALLS_PER_CONNECTION", 1)

    async def scenario():
        host = _Host()
        server = HostChannelServer(host, CHANNEL_METHODS)
        channel = await _connected(server)
        waiting = _call(channel, "get_exec_by_key", "sb-1", "k")
        with pytest.raises(HostChannelError, match="too many calls"):
            await _call(channel, "describe", "sb-1")
        host.release.set()
        assert (await waiting)["status"] == "completed"
        assert (await _call(channel, "describe", "sb-1"))["status"] == "running"
        channel.close()
        await server.close()

    asyncio.run(scenario())


def _request(call_id: int, method: str, *args) -> bytes:
    data = msgpack.packb([call_id, method, list(args), {}])
    return struct.pack("!I", len(data)) + data


def test_a_wrong_token_runs_nothing():
    """A request sent right behind a wrong token is never read."""

    async def scenario():
        host = _Host()
        server = HostChannelServer(host, CHANNEL_METHODS)
        endpoint = await server.start("127.0.0.1")
        reader, writer = await asyncio.open_connection("127.0.0.1", endpoint["port"])
        token = b"x" * len(endpoint["token"])
        writer.write(struct.pack("!I", len(token)) + token)
        writer.write(_request(1, "describe", "sb-1"))
        await writer.drain()
        # The server hangs up without a reply.
        assert await reader.read() == b""
        writer.close()
        await server.close()
        return host.calls

    assert asyncio.run(asyncio.wait_for(scenario(), 5)) == []


def test_oversized_hello_is_refused():
    async def scenario():
        server = HostChannelServer(_Host(), CHANNEL_METHODS)
        endpoint = await server.start("127.0.0.1")
        reader, writer = await asyncio.open_connection("127.0.0.1", endpoint["port"])
        # Announces a 512 MiB first frame: refused before any of it is read.
        writer.write(struct.pack("!I", 1 << 29))
        await writer.drain()
        assert await reader.read() == b""
        writer.close()
        await server.close()

    asyncio.run(asyncio.wait_for(scenario(), 5))


@pytest.mark.parametrize(
    "frame",
    [
        struct.pack("!I", (1 << 20) + 1),  # announces more than a request may hold
        struct.pack("!I", 3) + b"\xc1\xc1\xc1",  # not msgpack
        struct.pack("!I", 1) + msgpack.packb(7),  # not a request
    ],
)
def test_a_bad_frame_behind_the_token_closes_only_its_connection(frame):
    async def scenario():
        host = _Host()
        server = HostChannelServer(host, CHANNEL_METHODS)
        endpoint = await server.start("127.0.0.1")
        reader, writer = await asyncio.open_connection("127.0.0.1", endpoint["port"])
        token = endpoint["token"].encode()
        writer.write(struct.pack("!I", len(token)) + token + frame)
        await writer.drain()
        assert await reader.read() == b""
        writer.close()
        # The host keeps serving other connections.
        channel = HostChannel(endpoint)
        await channel.connect()
        assert (await _call(channel, "describe", "sb-1"))["status"] == "running"
        channel.close()
        await server.close()

    asyncio.run(asyncio.wait_for(scenario(), 5))


def test_connections_without_a_token_are_capped_and_timed_out(monkeypatch):
    monkeypatch.setattr(host_channel, "_MAX_UNAUTHENTICATED", 2)
    monkeypatch.setattr(host_channel, "_HELLO_SECONDS", 0.3)

    async def scenario():
        server = HostChannelServer(_Host(), CHANNEL_METHODS)
        endpoint = await server.start("127.0.0.1")
        silent = [
            await asyncio.open_connection("127.0.0.1", endpoint["port"])
            for _ in range(2)
        ]
        await asyncio.sleep(0.05)
        # A third is turned away at once, however long the two stay silent.
        reader, writer = await asyncio.open_connection("127.0.0.1", endpoint["port"])
        assert await asyncio.wait_for(reader.read(), 0.2) == b""
        writer.close()
        # The silent ones are dropped when their time is up.
        for reader, writer in silent:
            assert await asyncio.wait_for(reader.read(), 2) == b""
            writer.close()
        channel = HostChannel(endpoint)
        await channel.connect()
        assert (await _call(channel, "describe", "sb-1"))["status"] == "running"
        channel.close()
        await server.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "sandbox_id", ["sb-undecodable", "sb-custom", "sb-cancelled", "sb-set"]
)
def test_a_call_the_host_cannot_answer_is_left_to_ray(sandbox_id, channel_log):
    """A method that raises (also an exception that takes several arguments,
    or a cancellation) or returns what msgpack can't carry gets a reply that
    sends the caller to Ray, and the connection stays usable."""

    async def scenario():
        server = HostChannelServer(_Host(), CHANNEL_METHODS)
        channel = await _connected(server)
        with pytest.raises(HostChannelError):
            await asyncio.wait_for(_call(channel, "describe", sandbox_id), 5)
        assert channel.ready
        assert (await _call(channel, "describe", "sb-1"))["status"] == "running"
        channel.close()
        await server.close()

    asyncio.run(scenario())
    # The host logs what its method raised, with the traceback.
    raised = [r.exc_info[0] for r in channel_log.records if r.exc_info]
    expected = {
        "sb-undecodable": [UnicodeDecodeError],
        "sb-custom": [_HostError],
        "sb-cancelled": [asyncio.CancelledError],
        "sb-set": [],
    }
    assert raised == expected[sandbox_id]


def test_a_reply_the_client_cannot_use_fails_the_channel_and_its_calls():
    """Whatever arrives in place of a reply, no call is left waiting."""

    async def scenario():
        async def garbled(reader, writer):
            await reader.readexactly(4 + 64)  # the token
            data = msgpack.packb(["not", "a", "reply", "at", "all"])
            writer.write(struct.pack("!I", len(data)) + data)

        peer = await asyncio.start_server(garbled, "127.0.0.1", 0)
        port = peer.sockets[0].getsockname()[1]
        channel = HostChannel({"address": "127.0.0.1", "port": port, "token": "x" * 64})
        await channel.connect()
        first = _call(channel, "describe", "sb-1")
        second = _call(channel, "describe", "sb-2")
        for call in (first, second):
            with pytest.raises(HostChannelError):
                await asyncio.wait_for(call, 5)
        assert not channel.ready and not channel._pending
        peer.close()

    asyncio.run(scenario())


def test_concurrent_first_starts_share_one_server():
    async def scenario():
        server = HostChannelServer(object(), frozenset())
        try:
            endpoints = await asyncio.gather(
                *(server.start("127.0.0.1") for _ in range(4))
            )
        finally:
            await server.close()
        return {endpoint["port"] for endpoint in endpoints}

    assert len(asyncio.run(scenario())) == 1


def test_a_closed_server_refuses_connections_until_started_again():
    async def scenario():
        server = HostChannelServer(_Host(), CHANNEL_METHODS)
        first = await server.start("127.0.0.1")
        channel = HostChannel(first)
        await channel.connect()
        assert (await _call(channel, "describe", "sb-1"))["status"] == "running"

        await server.close()
        with pytest.raises(HostChannelError):
            await asyncio.wait_for(_call(channel, "describe", "sb-1"), 5)
        with pytest.raises(OSError):
            await asyncio.open_connection("127.0.0.1", first["port"])

        # Listening again takes a new token: the old one opens nothing.
        second = await server.start("127.0.0.1")
        assert second["token"] != first["token"]
        stale = HostChannel(dict(second, token=first["token"]))
        await stale.connect()
        with pytest.raises(HostChannelError):
            await asyncio.wait_for(_call(stale, "describe", "sb-1"), 5)
        channel = HostChannel(second)
        await channel.connect()
        assert (await _call(channel, "describe", "sb-1"))["status"] == "running"
        channel.close()
        await server.close()
        # A close that overlaps a start still wins when it comes last.
        await asyncio.gather(server.start("127.0.0.1"), server.close())
        assert server._server is None and server._endpoint is None

    asyncio.run(scenario())


def test_keep_alive_tolerates_a_transport_without_a_socket():
    host_channel._keep_alive(SimpleNamespace(get_extra_info=lambda name: None))


def test_disconnect_cancels_only_its_reads_and_close_cancels_the_rest(channel_log):
    async def scenario():
        started = [asyncio.Event(), asyncio.Event()]
        stopped = [asyncio.Event(), asyncio.Event()]

        class SlowHost(_Host):
            async def describe(self, index):
                started[index].set()
                try:
                    await self.release.wait()
                finally:
                    stopped[index].set()

        server = HostChannelServer(SlowHost(), CHANNEL_METHODS)
        first = await _connected(server)
        second = await _connected(server)
        calls = [_call(first, "describe", 0), _call(second, "describe", 1)]
        try:
            await asyncio.wait_for(asyncio.gather(*(e.wait() for e in started)), 5)
            first.close()
            await asyncio.wait_for(stopped[0].wait(), 2)
            assert not stopped[1].is_set()
            await asyncio.wait_for(server.close(), 5)
            assert stopped[1].is_set()
            assert not server._connections
            for call in calls:
                with pytest.raises(HostChannelError):
                    await asyncio.wait_for(call, 5)
        finally:
            first.close()
            second.close()
            await server.close()
            await asyncio.gather(*calls, return_exceptions=True)

    asyncio.run(scenario())
    assert not [r for r in channel_log.records if r.exc_info]


def test_lost_connection_fails_pending_calls():
    async def scenario():
        server = HostChannelServer(_Host(), CHANNEL_METHODS)
        channel = await _connected(server)
        waiting = _call(channel, "get_exec_by_key", "sb-1", "k")
        await asyncio.sleep(0.05)
        await server.close()
        with pytest.raises(HostChannelError):
            await waiting
        assert not channel.ready
        with pytest.raises(HostChannelError):
            _call(channel, "describe", "sb-1")

    asyncio.run(scenario())


async def _silent_peer() -> asyncio.AbstractServer:
    """Accepts connections and never answers, like a node that vanished."""

    async def silent(reader, writer):
        await asyncio.Event().wait()

    return await asyncio.start_server(silent, "127.0.0.1", 0)


def test_a_silent_peer_closes_the_channel_at_a_calls_deadline():
    """A call nobody answers by its deadline closes the channel, whether or
    not its caller still waits, so that call and later ones use Ray."""

    async def scenario():
        peer = await _silent_peer()
        port = peer.sockets[0].getsockname()[1]
        channel = HostChannel({"address": "127.0.0.1", "port": port, "token": "x" * 64})
        await channel.connect()
        sock = channel._writer.get_extra_info("socket")
        assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE)

        abandoned = channel.call("describe", ("sb-1",), {}, 0.2)
        abandoned.cancel()
        waiting = channel.call("describe", ("sb-2",), {}, 30.0)
        # The abandoned call keeps its deadline: only a reply would clear it.
        assert len(channel._pending) == 2 and channel.ready
        with pytest.raises(HostChannelError, match="no reply"):
            await asyncio.wait_for(waiting, 5)
        assert not channel.ready and not channel._pending
        with pytest.raises(HostChannelError):
            channel.call("describe", ("sb-3",), {}, 30.0)
        peer.close()

    asyncio.run(scenario())


def test_an_abandoned_call_is_forgotten_when_its_reply_arrives():
    async def scenario():
        host = _Host()
        server = HostChannelServer(host, CHANNEL_METHODS)
        channel = await _connected(server)
        abandoned = _call(channel, "get_exec_by_key", "sb-1", "k")
        await asyncio.sleep(0.05)
        abandoned.cancel()
        assert len(channel._pending) == 1
        host.release.set()
        assert (await _call(channel, "describe", "sb-1"))["status"] == "running"
        assert not channel._pending and channel.ready
        channel.close()
        await server.close()

    asyncio.run(scenario())


class _Remote:
    def __init__(self, fn):
        self._fn = fn

    def remote(self, *args, **kwargs):
        return self._fn(*args, **kwargs)


class _HostHandle:
    """A node host actor handle: Ray-path calls run on ``target`` and are logged."""

    def __init__(self, target, server: HostChannelServer, actor_id: str = "a1") -> None:
        self._actor_id = SimpleNamespace(hex=lambda: actor_id)
        self.ray_calls = []
        self._target = target
        self._server = server

    def __getattr__(self, name):
        if name == "channel_endpoint":
            return _Remote(lambda: self._server.start("127.0.0.1"))

        async def via_ray(*args, **kwargs):
            self.ray_calls.append(name)
            return await getattr(self._target, name)(*args, **kwargs)

        return _Remote(via_ray)


def _channel_resolver() -> RayActorHandleResolver:
    return RayActorHandleResolver(
        SandboxAPISettings(host_mode="node", host_channel=True)
    )


async def _connect(resolver: RayActorHandleResolver) -> None:
    """Wait for the connection attempt that a call started, if it still runs."""
    (slot,) = resolver._channels.values()
    if slot.task is not None:
        await asyncio.wait_for(slot.task, 30)


def test_hosted_calls_use_the_channel_and_fall_back_to_ray(channel_log):
    async def scenario():
        target = _Host()
        server = HostChannelServer(target, CHANNEL_METHODS)
        host = _HostHandle(target, server)
        resolver = _channel_resolver()
        handle = HostedSandboxHandle(host, "host-a", "sb-1", resolver)

        # The first call goes through Ray while the channel connects.
        assert (await handle.describe.remote())["sandbox_id"] == "sb-1"
        assert host.ray_calls == ["describe"]
        await _connect(resolver)
        assert (await handle.describe.remote())["status"] == "running"
        assert host.ray_calls == ["describe"]

        # A call in flight when the connection breaks is repeated through Ray.
        waiting = asyncio.ensure_future(handle.get_exec_by_key.remote("k"))
        await asyncio.sleep(0.05)
        await server.close()
        await asyncio.sleep(0.05)
        target.release.set()
        assert (await waiting)["status"] == "completed"
        assert host.ray_calls == ["describe", "get_exec_by_key"]
        # Later calls use Ray until the retry interval has passed.
        assert (await handle.describe.remote())["status"] == "running"
        assert host.ray_calls == ["describe", "get_exec_by_key", "describe"]
        (slot,) = resolver._channels.values()
        assert slot.task is None and slot.channel is None

        # Then one more call through Ray starts a new connection.
        slot.retry_at = 0.0
        assert (await handle.describe.remote())["status"] == "running"
        await _connect(resolver)
        calls = list(host.ray_calls)
        assert calls == ["describe", "get_exec_by_key", "describe", "describe"]
        assert (await handle.describe.remote())["status"] == "running"
        assert host.ray_calls == calls
        await server.close()

    asyncio.run(scenario())
    messages = [(r.levelname, r.getMessage()) for r in channel_log.records]
    connected = ("INFO", "Connected a channel to sandbox node host host-a")
    assert [m for m in messages if m[0] == "INFO"] == [connected, connected]
    # One warning for the break, naming the host and the reason.
    (warning,) = [m[1] for m in messages if m[0] == "WARNING"]
    assert "host-a" in warning and "HostChannelError" in warning


def test_a_host_without_a_channel_is_warned_about_once(channel_log):
    """Each failed attempt keeps the calls on Ray; only the first is a
    warning, and it names the host and a reason even when str() has none."""

    async def scenario():
        target = _Host()
        attempts = []

        async def endpoint():
            attempts.append(1)
            if len(attempts) == 1:
                raise asyncio.TimeoutError()
            raise ConnectionRefusedError("no route")

        host = _HostHandle(target, None)
        host.channel_endpoint = _Remote(endpoint)
        resolver = _channel_resolver()
        handle = HostedSandboxHandle(host, "host-a", "sb-1", resolver)
        for _ in range(2):
            assert (await handle.describe.remote())["status"] == "running"
            await _connect(resolver)
            (slot,) = resolver._channels.values()
            # No further attempt before the retry interval has passed.
            await handle.describe.remote()
            assert slot.task is None
            slot.retry_at = 0.0
        return host.ray_calls, attempts

    ray_calls, attempts = asyncio.run(scenario())
    assert ray_calls == ["describe"] * 4 and len(attempts) == 2
    records = [r for r in channel_log.records if "No channel" in r.getMessage()]
    assert [r.levelname for r in records] == ["WARNING", "DEBUG"]
    assert "host-a" in records[0].getMessage()
    assert "TimeoutError()" in records[0].getMessage()
    assert "ConnectionRefusedError" in records[1].getMessage()


def test_a_host_that_stops_answering_is_left_to_ray(monkeypatch):
    """Over a channel to a silent peer, a call is repeated through Ray at its
    deadline, and so are the calls after it."""
    monkeypatch.setattr(resolver_module, "_CHANNEL_REPLY_SECONDS", 0.2)

    async def scenario():
        target = _Host()
        peer = await _silent_peer()
        port = peer.sockets[0].getsockname()[1]

        async def endpoint():
            return {"address": "127.0.0.1", "port": port, "token": "x" * 64}

        host = _HostHandle(target, None)
        host.channel_endpoint = _Remote(endpoint)
        resolver = _channel_resolver()
        handle = HostedSandboxHandle(host, "host-a", "sb-1", resolver)
        await handle.describe.remote()
        await _connect(resolver)
        assert host.ray_calls == ["describe"]

        assert (await asyncio.wait_for(handle.describe.remote(), 5))["status"]
        assert host.ray_calls == ["describe", "describe"]
        assert (await asyncio.wait_for(handle.describe.remote(), 5))["status"]
        assert host.ray_calls == ["describe"] * 3
        peer.close()

    asyncio.run(scenario())


def test_a_host_error_is_the_one_the_ray_call_raises():
    """A method that raises on the host is repeated through Ray, so the caller
    gets the same exception with the channel on as with it off."""

    class _Failing(_Host):
        async def describe(self, sandbox_id, wait_seconds=0.0):
            self.calls.append("describe")
            if self.calls.count("describe") > 1:
                raise asyncio.TimeoutError("as Ray would deliver it")
            return {"status": "running"}

    async def scenario():
        target = _Failing()
        server = HostChannelServer(target, CHANNEL_METHODS)
        host = _HostHandle(target, server)
        resolver = _channel_resolver()
        handle = HostedSandboxHandle(host, "host-a", "sb-1", resolver)
        await handle.describe.remote()
        await _connect(resolver)
        with pytest.raises(asyncio.TimeoutError, match="as Ray would deliver it"):
            await handle.describe.remote()
        # Once over the channel, once more through Ray.
        assert target.calls == ["describe"] * 3
        assert host.ray_calls == ["describe", "describe"]
        await server.close()

    asyncio.run(scenario())


def test_only_retryable_calls_use_the_channel(monkeypatch):
    async def scenario():
        target = _Host()
        host = _HostHandle(target, HostChannelServer(target, CHANNEL_METHODS))
        resolver = _channel_resolver()
        handle = HostedSandboxHandle(host, "host-a", "sb-1", resolver)
        sent = []

        async def lost_reply(method, args, kwargs, timeout):
            sent.append((method, timeout))
            raise HostChannelError("reply lost")

        channel = SimpleNamespace(call=lost_reply)
        monkeypatch.setattr(resolver, "_channel_for", lambda actor, name: channel)
        with pytest.raises(ValueError, match="bad command"):
            await handle.start_exec.remote(["echo"])
        await handle.write_file.remote("/file", b"x", append=True)
        await handle.write_file.remote("/file", b"y", True)
        assert sent == []
        assert host.ray_calls == ["start_exec", "write_file", "write_file"]

        with pytest.raises(ValueError, match="bad command"):
            await handle.start_exec.remote(["echo"], exec_key="job")
        assert sent == []
        assert host.ray_calls[-1] == "start_exec"
        assert (await handle.describe.remote(wait_seconds=2.0))["status"] == "running"
        # The deadline is the call's own wait plus the reply allowance.
        assert sent == [("describe", 2.0 + resolver_module._CHANNEL_REPLY_SECONDS)]
        assert host.ray_calls[-1] == "describe"

    asyncio.run(scenario())


def test_dropping_hosts_closes_connected_and_connecting_slots():
    async def scenario():
        resolver = _channel_resolver()
        for i in range(4):
            server = HostChannelServer(_Host(), CHANNEL_METHODS)
            host = _HostHandle(_Host(), server)
            resolver._node_hosts["node"] = ("name", host)
            assert resolver._channel_for(host, "name") is None
            slot = next(iter(resolver._channels.values()))
            await asyncio.wait_for(slot.task, timeout=30)
            assert slot.channel.ready
            await asyncio.to_thread(resolver._drop_node_host, "node", host)
            await asyncio.sleep(0)
            assert not resolver._channels and not slot.channel.ready
            await server.close()

        waiting = asyncio.Event()

        async def endpoint():
            waiting.set()
            await asyncio.Event().wait()

        host = SimpleNamespace(
            _actor_id=SimpleNamespace(hex=lambda: "old"),
            channel_endpoint=_Remote(endpoint),
        )
        resolver._channel_for(host, "name")
        await asyncio.wait_for(waiting.wait(), timeout=30)
        task = next(iter(resolver._channels.values())).task
        resolver._drop_node_host("node", host)
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=30)
        assert not resolver._channels

    asyncio.run(scenario())


def test_slots_of_hosts_whose_node_left_are_closed(monkeypatch):
    """No call may ever notice that such a host is gone, so the node listing
    forgets its slot."""
    import ray

    alive = {"NodeID": "aa" * 28, "Alive": True, "Resources": {"CPU": 4.0}}
    monkeypatch.setattr(ray, "nodes", lambda: [alive])

    async def scenario():
        resolver = _channel_resolver()
        slots = {}
        for actor_id, node_id in (("a1", "aa" * 28), ("b1", "bb" * 28)):
            server = HostChannelServer(_Host(), CHANNEL_METHODS)
            host = _HostHandle(_Host(), server, actor_id)
            name = f"{NODE_HOST_PREFIX}{node_id}"
            resolver._channel_for(host, name)
            slots[node_id] = resolver._channels[(actor_id, asyncio.get_running_loop())]
            await asyncio.wait_for(slots[node_id].task, 30)
        await asyncio.to_thread(resolver._cpu_nodes, True)
        await asyncio.sleep(0)
        assert list(resolver._channels.values()) == [slots["aa" * 28]]
        assert slots["aa" * 28].channel.ready
        assert not slots["bb" * 28].channel.ready

    asyncio.run(scenario())


def test_hosted_calls_skip_the_channel_when_disabled():
    async def scenario():
        target = _Host()
        host = _HostHandle(target, HostChannelServer(target, CHANNEL_METHODS))
        resolver = RayActorHandleResolver(
            SandboxAPISettings(host_mode="node", host_channel=False)
        )
        handle = HostedSandboxHandle(host, "host-a", "sb-1", resolver)
        for _ in range(3):
            await handle.describe.remote()
        assert host.ray_calls == ["describe"] * 3
        # No slot means no connection was attempted.
        assert not resolver._channels

    asyncio.run(scenario())


class _GrpcContext:
    """The parts of a ``grpc.aio`` servicer context the facade uses."""

    def invocation_metadata(self):
        return ()

    async def abort(self, code, details):
        raise AssertionError(f"the facade answered {code}: {details}")


def test_the_facade_reads_over_the_channel_and_writes_over_ray(
    monkeypatch, channel_log
):
    """With host_channel set, the facade's status and exec reads on a real
    node host go over its channel once connected; starting a command, which
    must not be repeated, stays on Ray. So does every read once the host has
    its channel turned off."""
    import ray

    monkeypatch.setattr(ray.util, "get_node_ip_address", lambda: "127.0.0.1")
    settings = SandboxAPISettings(host_mode="node", host_channel=True)
    # A channel call outlives the longest wait the facade gives a host call.
    assert (
        resolver_module._CHANNEL_REPLY_SECONDS > grpc_facade._SCHEDULING_GRACE_SECONDS
    )

    async def scenario():
        node = SandboxNodeHost()
        node._executor_set = True
        await node.configure(None, [], {}, host_channel=True)
        sandbox = node._sandboxes["sb-1"] = SandboxHost(
            "sb-1",
            grpc_facade._sandbox_spec(settings, "ubuntu:24.04", "none"),
            {},
            runtime_factory=FakeSandboxRuntime,
        )
        await sandbox.boot()
        host = _HostHandle(node, None)
        host.channel_endpoint = _Remote(node.channel_endpoint)
        resolver = RayActorHandleResolver(settings)
        monkeypatch.setattr(resolver, "prestart", lambda: 0)
        resolver._cache("sb-1", HostedSandboxHandle(host, "host-a", "sb-1", resolver))
        facade = grpc_facade.RaySandboxFacade(
            settings, handle_resolver=resolver, advertise_url="http://facade"
        )
        context = _GrpcContext()
        poll = api_pb2.SandboxWaitRequest(sandbox_id="sb-1", timeout=0)

        # The first read uses Ray and starts the connection.
        await facade.SandboxWait(poll, context)
        assert host.ray_calls == ["describe"]
        await _connect(resolver)

        await facade.TaskExecStart(
            sr_pb2.TaskExecStartRequest(
                task_id="sb-1", exec_id="ex-1", command_args=["true"]
            ),
            context,
        )
        waited = await facade.TaskExecWait(
            sr_pb2.TaskExecWaitRequest(task_id="sb-1", exec_id="ex-1"), context
        )
        status = await facade.TaskExecStdinStatus(
            sr_pb2.TaskExecStdinStatusRequest(task_id="sb-1", exec_id="ex-1"), context
        )
        still_running = await facade.SandboxWait(poll, context)
        over_channel = list(host.ray_calls)

        await node.configure(None, [], {})
        await asyncio.sleep(0.05)
        (slot,) = resolver._channels.values()
        slot.retry_at = 0.0
        await facade.SandboxWait(poll, context)
        await _connect(resolver)
        await facade.SandboxWait(poll, context)
        assert slot.channel is None
        return over_channel, host.ray_calls, waited.code, status.closed, still_running

    over_channel, ray_calls, exit_code, stdin_closed, still_running = asyncio.run(
        scenario()
    )
    # The reads were answered, and none of them by a Ray call.
    assert over_channel == ["describe", "start_exec"]
    assert exit_code == 0 and not still_running.HasField("result")
    assert stdin_closed is False
    assert ray_calls == over_channel + ["describe", "describe"]
    assert "the host's channel is turned off" in channel_log.text


def test_actor_mode_warns_about_the_channel_and_never_connects(channel_log):
    async def scenario(resolver):
        target = _Host()
        host = _HostHandle(target, HostChannelServer(target, CHANNEL_METHODS))
        handle = HostedSandboxHandle(host, "host-a", "sb-1", resolver)
        await handle.describe.remote()
        return host.ray_calls, dict(resolver._channels)

    resolver = RayActorHandleResolver(
        SandboxAPISettings(host_mode="actor", host_channel=True)
    )
    assert "host_channel=True has no effect" in channel_log.text
    assert asyncio.run(scenario(resolver)) == (["describe"], {})


@pytest.mark.parametrize("value", ["1", "true", "TRUE"])
def test_the_channel_is_refused_on_a_cluster_that_uses_tls(monkeypatch, value):
    """Ray's TLS would otherwise stop covering command output and files."""
    monkeypatch.setenv("RAY_USE_TLS", value)
    settings = SandboxAPISettings(host_mode="node", host_channel=True)
    with pytest.raises(ValueError, match="host_channel=True.*RAY_USE_TLS=1"):
        RayActorHandleResolver(settings)
    # The facade builds its resolver first, so it fails to start.
    with pytest.raises(ValueError, match="host_channel=True.*RAY_USE_TLS=1"):
        grpc_facade.RaySandboxFacade(settings, advertise_url="http://facade")
    # Without the channel the same cluster is served as before.
    RayActorHandleResolver(SandboxAPISettings(host_mode="node"))
    monkeypatch.setenv("RAY_USE_TLS", "0")
    RayActorHandleResolver(settings)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
