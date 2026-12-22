"""The KV routing log: one line per request that puts what the KV-aware router
predicted next to what the engine observed.

1. KVAwareRouter describes its prediction when it picks a replica.
2. LLMRouter returns it as a request header, which HAProxy stamps on the request
   it forwards to that replica.
3. RoutingLogMiddleware on the replica reads the header, and TokenTrackingEngine
   records what the engine observed.
4. The middleware logs both when the request ends.
"""

import base64
import contextvars
import hashlib
import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Dict, Mapping, Optional

from starlette.datastructures import Headers
from starlette.types import ASGIApp, Receive, Scope, Send

from ray import serve
from ray.llm._internal.serve.observability.logging import get_logger
from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    KV_ROUTING_LOG_HEADER,
)
from ray.serve._private.common import RequestMetadata

if TYPE_CHECKING:
    from vllm.outputs import RequestOutput

    from ray.llm._internal.serve.routing_policies.kv_aware.kv_token_tracker import (
        WorkerSelection,
    )

logger = get_logger(__name__)


def describe_prediction(
    request: RequestMetadata,
    replica_id: str,
    prompt_tokens: int,
    selection: "WorkerSelection",
    candidate_loads: Mapping[int, Mapping[str, Any]],
) -> Dict[str, Any]:
    """What the router expected of ``request`` when it picked ``replica_id``.

    Args:
        request: The routed request.
        replica_id: Unique ID of the picked replica.
        prompt_tokens: Length of the prompt.
        selection: The selection service's pick.
        candidate_loads: Load booked on each candidate worker before the pick.

    Returns:
        The router's part of the request's log line.
    """
    # A replica that joined after the loads were read has no load yet.
    load = candidate_loads.get(selection["worker_id"], {})
    session_hash = None
    if request.session_id:
        # Session IDs come from clients and can identify a user.
        session_hash = hashlib.blake2b(
            request.session_id.encode(), digest_size=8
        ).hexdigest()
    return {
        "request_id": request.request_id,
        "session_hash": session_hash,
        "router": serve.get_replica_context().replica_id.unique_id,
        "replica": replica_id,
        "predicted": {
            "prompt_tokens": prompt_tokens,
            "cached_tokens": selection["overlap_tokens"],
            "effective_prefill_tokens": selection["effective_prefill_tokens"],
            "queued_prefill_tokens": load.get("potential_prefill_tokens", 0),
            "decode_blocks": load.get("potential_decode_blocks", 0),
            "active_requests": load.get("active_requests", 0),
            "idle_replicas": sum(
                candidate["active_requests"] == 0
                for candidate in candidate_loads.values()
            ),
        },
    }


def encode_routing_log(routing_log: Dict[str, Any]) -> str:
    """Encode a prediction as a header value."""
    return base64.b64encode(json.dumps(routing_log).encode()).decode()


@dataclass
class EngineObservation:
    """What the engine observed of a request, filled in by TokenTrackingEngine."""

    # Requests already in the engine when this one arrived.
    active_requests: Optional[int] = None
    # The output with the first token. vLLM updates its metrics until the request
    # ends.
    first_output: Optional["RequestOutput"] = None

    def to_dict(self) -> Dict[str, Any]:
        observed = {"active_requests": self.active_requests}
        if self.first_output is None:
            return observed
        observed["cached_tokens"] = self.first_output.num_cached_tokens
        stats = self.first_output.metrics
        # None when the engine runs without stats (log_engine_metrics: false).
        if stats is None:
            return observed
        # Only some vLLM versions split the total.
        if hasattr(stats, "num_local_cached_tokens"):
            observed.update(
                gpu_cached_tokens=stats.num_local_cached_tokens,
                external_cached_tokens=stats.num_external_cached_tokens,
            )
        observed.update(
            output_tokens=stats.num_generation_tokens,
            queue_ms=round((stats.scheduled_ts - stats.queued_ts) * 1000, 1),
            prefill_ms=round((stats.first_token_ts - stats.scheduled_ts) * 1000, 1),
            ttft_ms=round(stats.first_token_latency * 1000, 1),
        )
        return observed


# Set for the requests that carry a prediction.
engine_observation: contextvars.ContextVar[
    Optional[EngineObservation]
] = contextvars.ContextVar("engine_observation", default=None)


class RoutingLogMiddleware:
    """Logs each request that carries a prediction once, when it ends."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        header = None
        if scope["type"] == "http":
            header = Headers(scope=scope).get(KV_ROUTING_LOG_HEADER)
        if header is None:
            await self.app(scope, receive, send)
            return

        routing_log = json.loads(base64.b64decode(header))
        observation = EngineObservation()
        engine_observation.set(observation)
        try:
            await self.app(scope, receive, send)
        finally:
            routing_log["actual"] = observation.to_dict()
            logger.info("KV routing: %s", json.dumps(routing_log))
