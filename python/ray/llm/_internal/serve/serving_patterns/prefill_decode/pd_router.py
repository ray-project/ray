"""Router application for KV-aware prefill/decode disaggregation."""

import asyncio
import base64
import json
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Union

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse

from ray import serve
from ray.llm._internal.serve.core.configs.llm_config import LLMConfig
from ray.llm._internal.serve.core.configs.openai_api_models import ErrorResponse
from ray.llm._internal.serve.core.ingress.router import (
    _BODY_TRUNCATED_HEADER,
    LLMRouter,
    _get_routing_payload_from_body,
    _parse_request_body,
    _with_request_options,
)
from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    DECODE_SELECTION_SVC_ENV,
    KV_TRANSFER_PARAMS_HEADER,
    PD_BACKEND_APP_NAME,
    PD_PREFILL_ENDPOINT_KEY,
    PREFILL_SELECTION_SVC_ENV,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode.pd_prefill import (
    PrefillClient,
    PrefillRequest,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode.pd_server import (
    PD_REQUEST_TYPES,
    PrefillResult,
)
from ray.serve._private.constants import (
    RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD,
    SERVE_INGRESS_ROUTER_REQUEST_PATH_HEADER,
)
from ray.serve._private.http_util import session_id_from_headers


@serve._router_application
class LLMPDRouter(LLMRouter):
    """Picks a P replica and runs prefill on it, then picks a D replica.
    HAProxy sends the request to that D, which streams straight back to it.

    P and D each get their own KVTokenTracker, so the two stages never share
    load, session bindings, a replica mesh or lifecycle events:

    - P is picked on queued prefill tokens plus the request's uncached tokens.
    - D is picked on decode load alone.
    - A session sticks to its P replica and to its D replica.

    The router calls the P replica it picked over ZMQ, not through a Serve
    handle. Truncated bodies are rejected. Anything that isn't a single-prompt
    chat or completions request goes to a D replica, which serves it by itself.
    """

    async def __init__(
        self,
        prefill_deployment: str,
        decode_deployment: str,
        prefill_config: LLMConfig,
        decode_config: LLMConfig,
    ):
        self._prefill = serve.get_deployment_handle(
            prefill_deployment, app_name=PD_BACKEND_APP_NAME
        )
        self._prefill_client = PrefillClient()
        # LLMRouter's own tracker (self._kv_token_tracker) tracks decode.
        await super().__init__(
            serve.get_deployment_handle(
                decode_deployment, app_name=PD_BACKEND_APP_NAME
            ),
            decode_config,
            base_model_id=decode_config.model_id if decode_config.lora_config else None,
            selection_svc_env=DECODE_SELECTION_SVC_ENV,
        )
        self._prefill_tracker = self._build_kv_token_tracker(
            prefill_config, self._prefill, PREFILL_SELECTION_SVC_ENV
        )
        self._prefill._init()

    async def route_request(
        self, request: Request
    ) -> Union[Dict[str, Any], JSONResponse]:
        if _BODY_TRUNCATED_HEADER in request.headers:
            raise HTTPException(
                413,
                "Request body exceeds the routing buffer. Raise "
                "RAY_SERVE_HAPROXY_INGRESS_REQUEST_ROUTER_BUFSIZE.",
            )
        raw_body = await request.body()
        body = _parse_request_body(raw_body)
        # The client's path without the router's route prefix or the query.
        path = request.headers.get(SERVE_INGRESS_ROUTER_REQUEST_PATH_HEADER, "")
        path = path.split("?", 1)[0]
        multiplexed_model_id = self._get_multiplexed_model_id(body)
        # Each stage's tracker binds the session to its own replica.
        session_id = session_id_from_headers(request.headers)
        decode = _with_request_options(self._handle, multiplexed_model_id, session_id)

        routing_payload = _get_routing_payload_from_body(body)
        token_ids = None
        if routing_payload is not None and path in PD_REQUEST_TYPES:
            token_ids = await self._tokenize(vars(routing_payload), path)
        # Without token IDs it's not a request P/D splits: another route, a
        # batch of prompts, or a body the engine will reject. D serves it alone.
        transfer_params = None
        if token_ids:
            transfer_params = await self._run_prefill(
                path,
                raw_body,
                routing_payload,
                token_ids,
                multiplexed_model_id,
                session_id,
            )
            if isinstance(transfer_params, ErrorResponse):
                # P's error (e.g. an invalid request) goes back to the client.
                return JSONResponse(
                    transfer_params.model_dump(),
                    status_code=transfer_params.error.code or 400,
                )

        _, _, replica_id, token_endpoint = await self._pick_replica(
            decode, routing_payload, token_ids
        )
        headers = self._build_request_headers(
            multiplexed_model_id,
            replica_id=replica_id,
            token_endpoint=token_endpoint,
            request_token_ids=token_ids,
            messages=(body or {}).get("messages", []),
        )
        # D pulls the prompt's KV from P using these params. An empty value
        # tells D that no prefill ran.
        headers[KV_TRANSFER_PARAMS_HEADER] = (
            base64.b64encode(json.dumps(transfer_params).encode()).decode()
            if transfer_params
            else ""
        )
        return {
            "application": PD_BACKEND_APP_NAME,
            "replica_id": replica_id,
            RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD: headers,
        }

    async def _run_prefill(
        self,
        path: str,
        raw_body: bytes,
        routing_payload: SimpleNamespace,
        token_ids: List[int],
        multiplexed_model_id: str,
        session_id: Optional[str],
    ) -> PrefillResult:
        """Pick a P replica, which books the request's prefill load on it, then
        run prefill there."""
        prefill = _with_request_options(self._prefill, multiplexed_model_id, session_id)
        selection = await self._choose_replica(prefill, routing_payload, token_ids)
        # P's KVAwareRouter booked the pick under the request's id. P runs the
        # request under the same id, so its engine's lifecycle events free it.
        request_id = selection._request_metadata.request_id
        endpoint = selection.replica_metadata[PD_PREFILL_ENDPOINT_KEY]
        result = None
        try:
            result = await self._prefill_client.prefill(
                endpoint,
                PrefillRequest(
                    path=path,
                    body=raw_body,
                    token_ids=token_ids,
                    request_id=request_id,
                    multiplexed_model_id=multiplexed_model_id,
                ),
            )
            return result
        except (ConnectionError, asyncio.TimeoutError) as e:
            # P died or timed out. route() turns RuntimeError into a 503, which
            # tells the client to retry.
            raise RuntimeError(f"Prefill on {endpoint} failed: {e!r}") from e
        finally:
            if not isinstance(result, dict):
                # The prefill failed, was cancelled, or P rejected the request.
                # P's engine may never report it, so free its booking now.
                self._prefill_tracker.release_request(request_id)

    async def __del__(self) -> None:
        await self._prefill_client.close()
        await super().__del__()
