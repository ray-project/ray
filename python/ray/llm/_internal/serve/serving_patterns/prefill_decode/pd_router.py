"""Router application for KV-aware prefill/decode disaggregation."""

import base64
import json
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Union

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse

from ray import serve
from ray.exceptions import RayActorError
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
    PREFILL_SELECTION_SVC_ENV,
)
from ray.llm._internal.serve.routing_policies.kv_aware.token_channel import (
    PromptTokenIds,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode.pd_server import (
    PD_SPLIT_PATHS,
    PrefillResult,
)
from ray.serve._private.constants import (
    RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD,
    SERVE_INGRESS_ROUTER_REQUEST_PATH_HEADER,
)
from ray.serve._private.http_util import session_id_from_headers


# The fields that only build the prompt, which the prompt token IDs replace.
_PROMPT_FIELDS = ("system", "tools", "tool_choice")


def _get_prefill_payload(payload: SimpleNamespace) -> SimpleNamespace:
    """The body P builds its request from.

    P runs a text-only chat from the prompt token IDs, and D ignores the token P
    samples, so the prompt and the tools stay out of the body.
    """
    from ray.llm._internal.serve.routing_policies.kv_aware.vllm.prompt_token_forwarding import (  # noqa: E501
        is_text_only_chat,
    )

    body = vars(payload)
    if (
        not is_text_only_chat(body.get("messages"))
        or body.get("echo")
        or body.get("return_prompt_text")
    ):
        return payload
    body = {k: v for k, v in body.items() if k not in _PROMPT_FIELDS}
    body["messages"] = [{"role": "user", "content": ""}]
    return SimpleNamespace(**body)


@serve._router_application
class LLMPDRouter(LLMRouter):
    """Runs prefill on a P replica, then picks a D replica. HAProxy sends the
    request to that D, which streams straight back to it.

    P and D each get their own KVTokenTracker, so the two stages never share
    load, session bindings, a replica mesh or lifecycle events:

    - P is picked on queued prefill tokens plus the request's uncached tokens.
    - D is picked on decode load. The decode config's request_router_kwargs
      can also credit the prompt blocks D holds and charge for each request it
      serves.
    - A session sticks to its P replica and to its D replica.

    The router runs prefill through the prefill deployment's handle, whose
    request router picks the P replica. Truncated bodies are rejected. Anything
    that isn't a single-prompt chat, completions or messages request goes to a
    D replica, which serves it by itself.
    """

    async def __init__(
        self,
        backend_app_name: str,
        prefill_deployment: str,
        decode_deployment: str,
        prefill_config: LLMConfig,
        decode_config: LLMConfig,
    ):
        self._backend_app_name = backend_app_name
        self._prefill = serve.get_deployment_handle(
            prefill_deployment, app_name=backend_app_name
        )
        # LLMRouter builds the tracker of decode, the deployment it routes to.
        await super().__init__(
            serve.get_deployment_handle(decode_deployment, app_name=backend_app_name),
            decode_config,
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
        body = _parse_request_body(await request.body())
        # The client's path without the router's route prefix or the query.
        path = request.headers.get(SERVE_INGRESS_ROUTER_REQUEST_PATH_HEADER, "")
        path = path.split("?", 1)[0]
        # Each stage's tracker binds the session to its own replica.
        session_id = session_id_from_headers(request.headers)
        decode = _with_request_options(self._handle, session_id=session_id)

        routing_payload = _get_routing_payload_from_body(body)
        token_ids = None
        if routing_payload is not None and path in PD_SPLIT_PATHS:
            token_ids = await self._tokenize(vars(routing_payload), path)
        # Without token IDs it's not a request P/D splits: another route, a
        # batch of prompts, or a body the engine will reject. D serves it alone.
        transfer_params = None
        if token_ids:
            token_ids = PromptTokenIds(token_ids)
            transfer_params = await self._run_prefill(
                path, routing_payload, token_ids, session_id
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
            "application": self._backend_app_name,
            "replica_id": replica_id,
            RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD: headers,
        }

    async def _run_prefill(
        self,
        path: str,
        routing_payload: SimpleNamespace,
        token_ids: List[int],
        session_id: Optional[str],
    ) -> PrefillResult:
        """Run prefill on a P replica.

        The prefill handle's request router picks the replica and books the
        request's prefill load on it.
        """
        prefill = _with_request_options(self._prefill, session_id=session_id)
        # P's request router picks on the token IDs. P builds the request from
        # the payload, so the router doesn't build one just to send it.
        response = prefill.prefill.remote(
            _get_prefill_payload(routing_payload),
            path,
            request_token_ids=token_ids,
        )
        result = None
        try:
            result = await response
            return result
        except RayActorError as e:
            # The P replica died. route() turns RuntimeError into a 503, which
            # tells the client to retry.
            raise RuntimeError(f"Prefill failed: {e!r}") from e
        finally:
            if not isinstance(result, dict):
                # The prefill failed, was cancelled, or P rejected the request.
                # P's engine may never report it, so free its booking now. The
                # booking is under the request's id, which P also runs it under.
                self._prefill_tracker.release_request(response.request_id)
