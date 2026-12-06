"""The KV-aware P/D router's prefill call to a P replica, over ZMQ.

The router picks a P replica, then sends it the client's request body as bytes.
The call doesn't go through the prefill deployment's handle, so Serve doesn't
probe the replica, pickle the arguments or count the call as one of the
replica's ongoing requests.

- PrefillRequest: what the router sends P, and its wire format.
- PrefillClient: the router side.
- PrefillService: the P side. The replica advertises its endpoint in its
  ``replica_metadata``.
"""

from dataclasses import dataclass
from types import SimpleNamespace
from typing import Awaitable, Callable, List

import msgpack
import msgspec

import ray
from ray import serve
from ray.llm._internal.serve.core.configs.openai_api_models import ErrorResponse
from ray.llm._internal.serve.routing_policies.kv_aware.token_channel import (
    decode_prompt_token_ids,
    encode_prompt_token_ids,
)
from ray.llm._internal.serve.routing_policies.kv_aware.zmq_rpc import (
    ZmqRpcClient,
    ZmqRpcServer,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode.pd_server import (
    PrefillResult,
)
from ray.serve._private.constants import (
    RAY_SERVE_HAPROXY_INGRESS_REQUEST_ROUTER_TIMEOUT_S,
)


@dataclass
class PrefillRequest:
    """One prefill the router runs on the P replica it picked."""

    # The client's API path and JSON request body.
    path: str
    body: bytes
    # Prompt token IDs, so P skips tokenizing.
    token_ids: List[int]
    # The id P's tracker booked the request under. P runs the request under it,
    # so the lifecycle events its engine publishes free that booking.
    request_id: str
    # The LoRA adapter, or "" for the base model.
    multiplexed_model_id: str = ""

    def encode(self) -> bytes:
        return msgpack.packb(
            [
                self.path,
                self.body,
                encode_prompt_token_ids(self.token_ids),
                self.request_id,
                self.multiplexed_model_id,
            ]
        )

    @classmethod
    def decode(cls, payload: bytes) -> "PrefillRequest":
        path, body, token_ids, request_id, model_id = msgpack.unpackb(payload)
        return cls(path, body, decode_prompt_token_ids(token_ids), request_id, model_id)


class PrefillClient:
    """Runs prefill on P replicas for the P/D router.

    Raises ``ConnectionError`` when P dies mid-call, ``ZmqRpcError`` when P
    fails the call, and ``asyncio.TimeoutError`` past HAProxy's routing
    timeout, after which nobody waits for the decision. Cancelling a call
    cancels the prefill on P.
    """

    def __init__(self):
        self._rpc = ZmqRpcClient()

    async def prefill(self, endpoint: str, request: PrefillRequest) -> PrefillResult:
        reply = msgpack.unpackb(
            await self._rpc.call(
                endpoint,
                request.encode(),
                timeout_s=RAY_SERVE_HAPROXY_INGRESS_REQUEST_ROUTER_TIMEOUT_S,
            )
        )
        if "error" in reply:
            return ErrorResponse.model_validate(reply["error"])
        return reply["kv_transfer_params"]

    async def close(self) -> None:
        await self._rpc.close()


class PrefillService:
    """Serves the P/D router's prefill calls on a P replica."""

    def __init__(
        self,
        run_prefill: Callable[
            [SimpleNamespace, str, List[int]], Awaitable[PrefillResult]
        ],
    ):
        self._run_prefill = run_prefill
        self._server = ZmqRpcServer(self._handle)

    def start(self) -> str:
        """Start serving and return the endpoint to advertise to routers."""
        return f"tcp://{ray.util.get_node_ip_address()}:{self._server.start()}"

    async def _handle(self, payload: bytes) -> bytes:
        result = await self._prefill(PrefillRequest.decode(payload))
        if isinstance(result, ErrorResponse):
            return msgpack.packb({"error": result.model_dump(mode="json")})
        return msgpack.packb({"kv_transfer_params": result})

    async def _prefill(self, prefill_request: PrefillRequest) -> PrefillResult:
        # The call bypasses Serve, so set the request context Serve would have:
        # the engine reports lifecycle events under this request id, and
        # LLMServer resolves the adapter from the multiplexed model id. Each
        # call runs in its own task, so the context ends with the call.
        serve.context._serve_request_context.set(
            serve.context._RequestContext(
                route=prefill_request.path,
                request_id=prefill_request.request_id,
                multiplexed_model_id=prefill_request.multiplexed_model_id,
                app_name=serve.get_replica_context().app_name,
            )
        )
        return await self._run_prefill(
            SimpleNamespace(**msgspec.json.decode(prefill_request.body)),
            prefill_request.path,
            prefill_request.token_ids,
        )

    async def close(self) -> None:
        await self._server.close()
