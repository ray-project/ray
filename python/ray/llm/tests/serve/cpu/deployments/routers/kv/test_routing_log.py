"""The KV routing log joins the router's prediction for a request with what the
engine observed."""

import contextlib
import json
import sys
from types import SimpleNamespace
from typing import Optional
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from starlette.datastructures import Headers
from vllm.outputs import CompletionOutput, RequestOutput
from vllm.sampling_params import SamplingParams
from vllm.v1.metrics.stats import RequestStateStats

from ray import serve
from ray.llm._internal.serve.core.configs.llm_config import LLMConfig
from ray.llm._internal.serve.core.ingress.router import LLMRouter
from ray.llm._internal.serve.core.server.llm_server import LLMServer
from ray.llm._internal.serve.routing_policies.kv_aware import routing_log
from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    KV_ROUTING_LOG_HEADER,
)
from ray.llm._internal.serve.routing_policies.kv_aware.kv_token_tracker import (
    KVTokenTracker,
    get_worker_id,
)
from ray.llm._internal.serve.routing_policies.kv_aware.vllm.token_tracking import (
    enable_token_tracking,
)
from ray.llm.tests.serve.mocks.mock_vllm_engine import MockAsyncLLM
from ray.serve._private.common import (
    DeploymentHandleSource,
    DeploymentID,
    ReplicaID,
    RequestMetadata,
)
from ray.serve._private.constants import (
    RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD,
)
from ray.serve._private.request_router import PendingRequest
from ray.serve.llm.request_router import KVAwareRouter

DEPLOYMENT_ID = DeploymentID(name="LLMServer", app_name="app")
REPLICA_IDS = ["r0", "r1"]
SESSION_ID = "alice@example.com"
PROMPT_LEN = 64
ENGINE_REQUESTS = 3
# What the engine reports for _engine_outputs.
OBSERVED = {
    "cached_tokens": 48,
    "output_tokens": 3,
    "queue_ms": 20.0,
    "prefill_ms": 30.0,
    "ttft_ms": 60.0,
}


class _Tracker(KVTokenTracker):
    """Real selection service without a controller membership subscription."""

    def _start_replica_tracking(self):
        pass


@contextlib.asynccontextmanager
async def _llm_router():
    """An LLMRouter that picks among ``REPLICA_IDS`` with a real KVAwareRouter
    and selection service."""
    pytest.importorskip("dynamo.llm")
    with patch.object(serve, "get_replica_context") as get_context:
        get_context.return_value.replica_id = ReplicaID(
            unique_id="router-0", deployment_id=DeploymentID(name="LLMRouter")
        )
        tracker = _Tracker(serve_deployment_id=DEPLOYMENT_ID)
        for port, replica_id in enumerate(REPLICA_IDS, start=59900):
            tracker._register_block_size(16, replica_id)
            await tracker._upsert_worker(
                get_worker_id(replica_id),
                replica_id,
                {
                    "endpoint": f"tcp://127.0.0.1:{port}",
                    "block_size": 16,
                    "max_num_batched_tokens": 8192,
                    "dp_rank": 0,
                },
            )
        kv_router = KVAwareRouter(
            deployment_id=DEPLOYMENT_ID,
            handle_source=DeploymentHandleSource.REPLICA,
            self_actor_id="fake-actor-id",
        )
        kv_router._kv_token_tracker = tracker
        replicas = [
            SimpleNamespace(
                replica_id=ReplicaID(unique_id=r, deployment_id=DEPLOYMENT_ID),
                backend_http_endpoint=("127.0.0.1", 8000),
                routing_stats={},
            )
            for r in REPLICA_IDS
        ]
        num_requests = 0

        @contextlib.asynccontextmanager
        async def choose_replica(*args, _reserve, **kwargs):
            nonlocal num_requests
            num_requests += 1
            request_id = f"req-{num_requests}"
            pending = PendingRequest(
                args=list(args),
                kwargs=kwargs,
                metadata=RequestMetadata(
                    request_id=request_id,
                    internal_request_id=request_id,
                    session_id=SESSION_ID,
                ),
            )
            [[replica]] = await kv_router.choose_replicas(replicas, pending)
            yield SimpleNamespace(_replica=replica)

        llm_router = LLMRouter.__new__(LLMRouter)
        llm_router._handle = SimpleNamespace(choose_replica=choose_replica)
        llm_router._tokenizer = MagicMock()
        llm_router._tokenizer.tokenize = AsyncMock(return_value=list(range(PROMPT_LEN)))
        llm_router._push_prompt_tokens = MagicMock(return_value="token-key")
        try:
            yield llm_router
        finally:
            await tracker.shutdown()


async def _route(llm_router: LLMRouter) -> dict:
    request = MagicMock(headers=Headers({}))
    request.body = AsyncMock(return_value=b'{"model": "m", "prompt": "hi"}')
    return await llm_router.route(request)


def _engine_outputs(num_tokens: int, cached_split: dict):
    """One output per token, with metrics that vLLM updates as it generates."""
    stats = RequestStateStats(
        queued_ts=10.0,
        scheduled_ts=10.02,
        first_token_ts=10.05,
        first_token_latency=0.06,
    )
    vars(stats).update(cached_split)
    for i in range(num_tokens):
        stats.num_generation_tokens += 1
        yield RequestOutput(
            request_id="r",
            prompt=None,
            prompt_token_ids=list(range(PROMPT_LEN)),
            prompt_logprobs=None,
            outputs=[
                CompletionOutput(
                    index=0,
                    text="",
                    token_ids=[i],
                    cumulative_logprob=None,
                    logprobs=None,
                )
            ],
            finished=i == num_tokens - 1,
            metrics=stats,
            num_cached_tokens=48,
        )


async def _serve(headers: dict, cached_split: Optional[dict] = None, **engine_kwargs):
    """Send a request with ``headers`` to an LLMServer's app and return the lines
    it logs. ``cached_split`` holds stats that only some vLLM versions have."""
    engine = enable_token_tracking(MockAsyncLLM, MagicMock())(
        _engine_outputs(3, cached_split or {}), **engine_kwargs
    )
    engine.output_processor = MagicMock()
    engine.output_processor.get_num_unfinished_requests.return_value = ENGINE_REQUESTS
    engine_app = FastAPI()

    @engine_app.post("/v1/completions")
    async def completions():
        async def stream():
            async for _ in engine.generate("hi", SamplingParams(), "r"):
                yield "data: token\n\n"

        return StreamingResponse(stream())

    server = LLMServer.__new__(LLMServer)
    server._llm_config = LLMConfig(
        model_loading_config={"model_id": "m"},
        deployment_config={
            "request_router_config": {"request_router_class": KVAwareRouter}
        },
    )
    server.engine = MagicMock(build_asgi_app=AsyncMock(return_value=engine_app))
    app = await server.__serve_build_asgi_app__()

    with patch.object(routing_log, "logger") as logger:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://replica",
        ) as client:
            await client.post("/v1/completions", headers=headers)
    return [call.args[0] % call.args[1:] for call in logger.info.call_args_list]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "engine_kwargs, observed",
    [
        pytest.param(
            {},
            OBSERVED,
            id="finished",
            marks=pytest.mark.skipif(
                hasattr(RequestStateStats, "num_local_cached_tokens"),
                reason="This vLLM always splits the cached tokens.",
            ),
        ),
        pytest.param(
            {
                "cached_split": {
                    "num_local_cached_tokens": 16,
                    "num_external_cached_tokens": 32,
                }
            },
            {**OBSERVED, "gpu_cached_tokens": 16, "external_cached_tokens": 32},
            id="finished-with-cached-split",
        ),
        pytest.param({"error_after": 0}, {}, id="failed-before-first-token"),
    ],
)
async def test_joins_prediction_with_observation(monkeypatch, engine_kwargs, observed):
    """The second turn of a session goes to the replica that serves the first,
    and its line shows the load there while the other replica is idle."""
    # @serve.ingress gives LLMRouter's methods their own copy of the module globals.
    monkeypatch.setitem(
        LLMRouter.route_request.__globals__, "RAY_SERVE_LLM_LOG_KV_ROUTING", True
    )
    async with _llm_router() as llm_router:
        first = await _route(llm_router)
        second = await _route(llm_router)
    assert second["replica_id"] == first["replica_id"]

    [line] = await _serve(
        second[RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD], **engine_kwargs
    )

    assert SESSION_ID not in line
    prefix, record = line.split(": ", 1)
    assert prefix == "KV routing"
    record = json.loads(record)
    assert len(record.pop("session_hash")) == 16
    assert record == {
        "request_id": "req-2",
        "router": "router-0",
        "replica": ReplicaID.from_full_id_str(first["replica_id"]).unique_id,
        "predicted": {
            "prompt_tokens": PROMPT_LEN,
            "cached_tokens": 0,
            "effective_prefill_tokens": PROMPT_LEN,
            "queued_prefill_tokens": PROMPT_LEN,
            "decode_blocks": 4,
            "active_requests": 1,
            "idle_replicas": 1,
        },
        "actual": {"active_requests": ENGINE_REQUESTS, **observed},
    }


@pytest.mark.asyncio
async def test_off_by_default():
    async with _llm_router() as llm_router:
        response = await _route(llm_router)
    headers = response[RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD]
    assert KV_ROUTING_LOG_HEADER not in headers
    assert await _serve(headers) == []


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
