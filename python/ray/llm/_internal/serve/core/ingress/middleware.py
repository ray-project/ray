import uuid
from asyncio import CancelledError
from typing import Any, Collection, Dict, Iterable, List, Optional, Tuple

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.responses import JSONResponse, Response
from starlette.websockets import WebSocketClose

from ray.llm._internal.serve.constants import CORS_ALLOWED_ORIGINS
from ray.llm._internal.serve.observability.logging import get_logger
from ray.llm._internal.serve.utils.server_utils import (
    get_response_for_error,
)

logger = get_logger(__file__)


def get_request_id(request: Request) -> str:
    """Fetches request-id from Starlette's request object.

    NOTE: This method relies on "request_id" value to be injected into the
    Starlette's ``request.state`` via ``inject_request_id`` middleware.

    Args:
        request: Starlette request object.

    Returns:
        Id allowing to identify the particular request, or ``None`` if not set.
    """
    return getattr(request.state, "request_id", None)


async def _handle_validation_error(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    """Handle pydantic validation errors in an OpenAI-like format."""
    error_details = exc.errors()[0] if exc.errors() else {"msg": "Invalid request"}

    error_msg = error_details.get("msg", "Unknown validation error")
    error_loc = error_details.get("loc", ("body"))
    error_input = error_details.get("input", None)
    msg = f"Invalid request format: {error_msg} at {error_loc}"

    error_response = {
        "error": {
            "message": msg,
            "type": error_details.get("type", "invalid_request_error"),
            "param": error_input,
            "code": "invalid_parameter",
        }
    }

    return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST, content=error_response)


def _uncaught_exception_handler(request: Request, e: Exception):
    """This method serves as an uncaught exception handler being
    the last resort to return properly formatted response.

    NOTE: Exceptions from application handlers should NOT be reaching this point,
          this handler is here to intercept "fly-away" exceptions and should not
          be handled for handling of converting application exceptions into
          appropriate responses
    """

    if isinstance(e, CancelledError):
        return JSONResponse(content={}, status_code=204)

    request_id = get_request_id(request)

    logger.error(f"Uncaught exception while handling request {request_id}", exc_info=e)

    error_response = get_response_for_error(e, request_id)

    return JSONResponse(
        content=error_response.model_dump(), status_code=error_response.error.code
    )


def add_exception_handling_middleware(router: FastAPI):
    # NOTE: PLEASE READ CAREFULLY BEFORE CHANGING
    #
    # Starlette has different behavior depending on the Exception class being handled
    # that we unfortunately have to take into account here:
    #
    #   - Handler for `Exception` will be added as uncaught exception handler (of last resort)
    #     that is going to be executed absolute last, making sure that in case of any fly-away
    #     (uncaught) exception
    #   - Handlers for any other classes of exceptions will be executed as last middleware layer,
    #     therefore being to intercept any exceptions originating from the handler before it
    #     propagates to the middleware above it
    #
    # As such we're aiming for 2 goals here:
    #   - Intercepting exceptions from the handlers, converting them into proper user-facing
    #   response (avoiding exception propagation up the middleware stack)
    #   - Adding uncaught exception handler (of last resort) to intercept any exceptions that
    #     might be originating from the middleware itself

    async def _handle_application_exceptions(
        request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        """This method intercepts application level exceptions not handled by the
        application code converting them into appropriately formatted (JSON) response
        """

        try:
            return await call_next(request)
        except CancelledError as ce:
            # NOTE: We re-raise CancelledError as is to let other middleware handle it.
            #       Since no response is expected in this case, it's deferred to uncaught
            #       exception handler to ultimately handle it
            raise ce
        except RequestValidationError as e:
            return await _handle_validation_error(request, e)
        except Exception as e:
            request_id = get_request_id(request)
            error_response = get_response_for_error(e, request_id)

            return JSONResponse(
                content=error_response.model_dump(),
                status_code=error_response.error.code,
            )

    # This adds last-resort uncaught exception handler into Starlette
    router.add_exception_handler(Exception, _uncaught_exception_handler)
    # Add validation error handler
    router.add_exception_handler(RequestValidationError, _handle_validation_error)
    # This adds application exception handler, allowing to convert application
    # exceptions into properly formatted responses
    router.add_middleware(
        BaseHTTPMiddleware,
        dispatch=_handle_application_exceptions,
    )


class SetRequestIdMiddleware:
    """Injects request ID into the request's state.

    The ID is either:
        1. the value of the request's "x-request-id" header, set by Ray
           Serve's Proxy, or
        2. if "x-request-id" header is unavailable, this middleware creates
           a UUIDv4 request ID.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            headers = list(scope.get("headers", []))
            request_id = None
            for name, value in headers:
                if name.lower() == b"x-request-id" and value:
                    request_id = value.decode()
                    break

            if request_id is None:
                request_id = str(uuid.uuid4())
                headers.append((b"x-request-id", request_id.encode()))

            scope["headers"] = headers
            request = Request(scope)
            request.state.request_id = request_id

        return await self.app(scope, receive, send)


CROSS_ORIGIN_ERROR_MESSAGE = (
    "Cross-origin browser requests are not allowed. Add the page's origin to "
    "RAY_SERVE_LLM_CORS_ALLOWED_ORIGINS to allow them."
)
CROSS_ORIGIN_ERROR_TYPE = "PermissionDeniedError"


def get_allowed_origins(llm_configs: Iterable[Any] = ()) -> List[str]:
    """Origins trusted to call the app from a browser.

    These are RAY_SERVE_LLM_CORS_ALLOWED_ORIGINS plus any ``allowed_origins``
    that the given configs set in ``engine_kwargs``. The engine's own default
    of every origin doesn't count because the user didn't choose it.
    """
    origins = set(CORS_ALLOWED_ORIGINS)
    for llm_config in llm_configs:
        engine_origins = llm_config.engine_kwargs.get("allowed_origins") or []
        if isinstance(engine_origins, str):
            engine_origins = [engine_origins]
        origins.update(
            origin.strip().rstrip("/") for origin in engine_origins if origin.strip()
        )
    return sorted(origins)


def get_cors_options(allowed_origins: Collection[str]) -> Dict[str, Any]:
    return {
        "allow_origins": list(allowed_origins),
        # Browsers refuse credentials for a wildcard, and Starlette would
        # work around that by echoing every origin back.
        "allow_credentials": "*" not in allowed_origins,
        "allow_methods": ["*"],
        "allow_headers": ["*"],
    }


def is_cross_origin_request(
    raw_headers: Iterable[Tuple[bytes, bytes]],
    allowed_origins: Collection[bytes],
    host_header: bytes = b"host",
) -> bool:
    """Whether a browser sent this request from a page of an untrusted origin.

    Browsers set ``Sec-Fetch-Site`` and ``Origin`` themselves and pages can't
    override them. Other clients send neither, so they always pass.
    """
    origin = fetch_site = host = None
    for name, value in raw_headers:
        if name == b"origin":
            origin = value
        elif name == b"sec-fetch-site":
            fetch_site = value
        elif name == host_header:
            host = value
    if origin is None and fetch_site is None:
        return False
    if b"*" in allowed_origins or origin in allowed_origins:
        return False
    if fetch_site is not None:
        return fetch_site not in (b"same-origin", b"none")
    # Browsers that predate Sec-Fetch-Site. The scheme can't be matched
    # exactly because a proxy may terminate TLS in front of the app.
    scheme, _, origin_host = origin.partition(b"://")
    return scheme not in (b"http", b"https") or origin_host != host


class CrossOriginGuardMiddleware:
    """Rejects browser requests from origins that aren't explicitly allowed.

    Without this, any page a user opens can call a deployment that only the
    user's machine or network can reach.
    """

    def __init__(self, app, allowed_origins: Collection[str] = ()):
        self.app = app
        self.allowed_origins = frozenset(o.encode() for o in allowed_origins)

    async def __call__(self, scope, receive, send):
        if scope["type"] not in ("http", "websocket") or not is_cross_origin_request(
            scope["headers"], self.allowed_origins
        ):
            return await self.app(scope, receive, send)

        # CORS doesn't cover WebSockets, so the handshake's Origin is the only
        # thing that keeps another site's page from opening one.
        if scope["type"] == "websocket":
            response = WebSocketClose(code=status.WS_1008_POLICY_VIOLATION)
        else:
            response = JSONResponse(
                {
                    "error": {
                        "message": CROSS_ORIGIN_ERROR_MESSAGE,
                        "type": CROSS_ORIGIN_ERROR_TYPE,
                        "param": None,
                        "code": status.HTTP_403_FORBIDDEN,
                    }
                },
                status_code=status.HTTP_403_FORBIDDEN,
            )
        await response(scope, receive, send)


def get_user_id(request: Request) -> Optional[str]:
    """Fetches user id inside Starlette's request object.

    NOTE: This method relies on "user_id" value to be injected into the
    Starlette's ``request.state`` via authentication middleware.

    Args:
        request: Starlette request object.

    Returns:
        Id identifying the particular user, or ``None`` if not set.
    """
    return getattr(request.state, "user_id", None)
