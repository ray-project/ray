import asyncio
import sys
from types import SimpleNamespace

import pytest

from ray.llm._internal.serve.routing_policies.kv_aware.zmq_rpc import (
    ZmqRpcClient,
    ZmqRpcError,
    ZmqRpcServer,
)


class _Handler:
    """Uppercases payloads. ``b"fail"`` raises, and ``b"hang"`` waits for
    ``release``."""

    def __init__(self):
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled = asyncio.Event()

    async def __call__(self, payload: bytes) -> bytes:
        if payload == b"fail":
            raise ValueError("bad request")
        if payload == b"hang":
            self.started.set()
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                self.cancelled.set()
                raise
        return payload.upper()


@pytest.fixture
async def rpc():
    handler = _Handler()
    client, server = ZmqRpcClient(), ZmqRpcServer(handler)
    endpoint = f"tcp://127.0.0.1:{server.start()}"

    def call(payload: bytes, timeout_s: float = 10):
        return client.call(endpoint, payload, timeout_s=timeout_s)

    yield SimpleNamespace(call=call, handler=handler, server=server)
    await client.close()
    await server.close()


@pytest.mark.asyncio
async def test_concurrent_calls_reply_independently(rpc):
    """A slow call doesn't delay a fast one on the same connection."""
    slow = asyncio.create_task(rpc.call(b"hang"))
    await rpc.handler.started.wait()
    assert await rpc.call(b"fast") == b"FAST"
    assert not slow.done()
    rpc.handler.release.set()
    assert await slow == b"HANG"


@pytest.mark.asyncio
async def test_handler_error_reaches_caller(rpc):
    with pytest.raises(ZmqRpcError, match="ValueError: bad request"):
        await rpc.call(b"fail")
    # The connection survives a failed call.
    assert await rpc.call(b"ok") == b"OK"


@pytest.mark.asyncio
@pytest.mark.parametrize("give_up", ["cancel", "timeout"])
async def test_abandoned_call_cancels_handler(rpc, give_up):
    if give_up == "cancel":
        call = asyncio.create_task(rpc.call(b"hang"))
        await rpc.handler.started.wait()
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
    else:
        with pytest.raises(asyncio.TimeoutError):
            await rpc.call(b"hang", timeout_s=0.5)
    await asyncio.wait_for(rpc.handler.cancelled.wait(), 5)


@pytest.mark.asyncio
async def test_server_loss_fails_pending_calls(rpc):
    """A call fails when its server goes away, instead of waiting out its
    timeout."""
    call = asyncio.create_task(rpc.call(b"hang", timeout_s=60))
    await rpc.handler.started.wait()
    await rpc.server.close()
    with pytest.raises(ConnectionError):
        await asyncio.wait_for(call, 5)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
