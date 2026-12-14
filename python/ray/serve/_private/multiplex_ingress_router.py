from typing import Any, Dict

from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response

from ray import serve
from ray.serve._private.constants import (
    SERVE_INGRESS_ROUTER_INGRESS_UNAVAILABLE_HEADER,
    SERVE_MULTIPLEXED_MODEL_ID,
)
from ray.serve._private.http_util import session_id_from_headers
from ray.serve.exceptions import DeploymentUnavailableError
from ray.serve.handle import DeploymentHandle


@serve.deployment(max_ongoing_requests=1000)
class MultiplexedIngressRequestRouter:
    """Select a warm replica for an HAProxy model-multiplexed ingress."""

    def __init__(self, ingress: DeploymentHandle):
        self._ingress = ingress
        self._ingress._init()

    async def __call__(self, request: Request) -> Response:
        model_id = request.headers.get(SERVE_MULTIPLEXED_MODEL_ID)
        if model_id is None:
            model_id = request.headers.get(SERVE_MULTIPLEXED_MODEL_ID.replace("_", "-"))

        handle = self._ingress
        if model_id is not None:
            handle = handle.options(multiplexed_model_id=model_id)

        session_id = session_id_from_headers(dict(request.headers))
        if session_id is not None:
            handle = handle.options(session_id=session_id)

        try:
            async with handle.choose_replica(
                _reserve=False, _wait_while_unhealthy=False
            ) as selection:
                response: Dict[str, Any] = {
                    "replica_id": selection._replica.replica_id.to_full_id_str()
                }
                if model_id is not None:
                    response["request_headers"] = {SERVE_MULTIPLEXED_MODEL_ID: model_id}
                return JSONResponse(response)
        except DeploymentUnavailableError as e:
            return PlainTextResponse(
                e.message,
                status_code=503,
                headers={SERVE_INGRESS_ROUTER_INGRESS_UNAVAILABLE_HEADER: "1"},
            )
