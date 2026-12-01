import asyncio
import hashlib
import json
import os
import sys

import grpc
import pytest

from ray._private.authentication.authentication_constants import (
    AUTHORIZATION_HEADER_NAME,
)
from ray._private.authentication.http_token_authentication import (
    get_token_auth_middleware,
    get_token_auth_wsgi_app,
)
from ray._private.authentication_test_utils import (
    authentication_env_guard,
    reset_auth_token_state,
    set_auth_mode,
    set_env_auth_token,
)
from ray.core.generated import reporter_pb2, reporter_pb2_grpc
from ray.exceptions import AuthenticationError

CLUSTER_TOKEN = "cluster-token"
FULL_ACCESS_TOKEN = "operator-token"
METRICS_TOKEN = "metrics-token"


def _sha256(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


@pytest.fixture
def additional_tokens(tmp_path):
    path = tmp_path / "additional_tokens.json"
    path.write_text(
        json.dumps(
            {
                "tokens": [
                    {
                        "name": "operator",
                        "scope": "full-access",
                        "token_sha256": _sha256(FULL_ACCESS_TOKEN),
                    },
                    {
                        "name": "podmonitor",
                        "scope": "metrics",
                        "token_sha256": _sha256(METRICS_TOKEN),
                    },
                ]
            }
        )
    )
    with authentication_env_guard():
        set_auth_mode("token")
        set_env_auth_token(CLUSTER_TOKEN)
        os.environ["RAY_AUTH_ADDITIONAL_TOKENS_PATH"] = str(path)
        reset_auth_token_state()
        yield
    reset_auth_token_state()


def _call_wsgi(token: str):
    def metrics_app(environ, start_response):
        start_response("200 OK", [("Content-Type", "text/plain")])
        return [b"metrics"]

    statuses = []
    body = get_token_auth_wsgi_app(metrics_app)(
        {"HTTP_AUTHORIZATION": f"Bearer {token}"},
        lambda status, headers: statuses.append(status),
    )
    return statuses[0], b"".join(body)


@pytest.mark.parametrize(
    "token,expected_status",
    [
        (CLUSTER_TOKEN, "200 OK"),
        (FULL_ACCESS_TOKEN, "200 OK"),
        (METRICS_TOKEN, "200 OK"),
        ("unknown-token", "403 Forbidden"),
    ],
)
def test_metrics_endpoint_accepts_every_scope(
    additional_tokens, token, expected_status
):
    status, _ = _call_wsgi(token)
    assert status == expected_status


def _call_aiohttp(token: str):
    import aiohttp
    from aiohttp.test_utils import TestClient, TestServer

    async def run():
        app = aiohttp.web.Application(middlewares=[get_token_auth_middleware(aiohttp)])
        app.router.add_get("/api/jobs/", lambda request: aiohttp.web.Response())
        async with TestClient(TestServer(app)) as client:
            response = await client.get(
                "/api/jobs/", headers={AUTHORIZATION_HEADER_NAME: f"Bearer {token}"}
            )
            return response.status, await response.text()

    return asyncio.run(run())


@pytest.mark.parametrize(
    "token,expected_status,expected_body",
    [
        (CLUSTER_TOKEN, 200, ""),
        (FULL_ACCESS_TOKEN, 200, ""),
        (METRICS_TOKEN, 403, "scope"),
        ("unknown-token", 403, "Invalid authentication token"),
    ],
)
def test_dashboard_endpoint_needs_full_access(
    additional_tokens, token, expected_status, expected_body
):
    status, body = _call_aiohttp(token)
    assert status == expected_status
    assert expected_body in body
    assert METRICS_TOKEN not in body


@pytest.mark.parametrize(
    "token,expected_code",
    [
        (FULL_ACCESS_TOKEN, None),
        (METRICS_TOKEN, grpc.StatusCode.PERMISSION_DENIED),
        ("unknown-token", grpc.StatusCode.UNAUTHENTICATED),
    ],
)
def test_python_grpc_server_needs_full_access(
    additional_tokens, create_sync_test_server, token, expected_code
):
    server, port = create_sync_test_server(with_auth=True)
    try:
        channel = grpc.insecure_channel(f"localhost:{port}")
        stub = reporter_pb2_grpc.ReporterServiceStub(channel)
        call = lambda: stub.HealthCheck(  # noqa: E731
            reporter_pb2.HealthCheckRequest(),
            metadata=((AUTHORIZATION_HEADER_NAME, f"Bearer {token}"),),
            timeout=5,
        )
        if expected_code is None:
            call()
        else:
            with pytest.raises(grpc.RpcError) as exc_info:
                call()
            assert exc_info.value.code() == expected_code
    finally:
        server.stop(grace=1)


def test_invalid_additional_tokens_file_fails_server_setup(tmp_path):
    path = tmp_path / "additional_tokens.json"
    path.write_text('{"tokens": []}')
    with authentication_env_guard():
        set_auth_mode("token")
        set_env_auth_token(CLUSTER_TOKEN)
        os.environ["RAY_AUTH_ADDITIONAL_TOKENS_PATH"] = str(path)
        reset_auth_token_state()
        import aiohttp

        with pytest.raises(AuthenticationError, match="no tokens"):
            get_token_auth_middleware(aiohttp)
        with pytest.raises(AuthenticationError, match="no tokens"):
            get_token_auth_wsgi_app(lambda environ, start_response: [])
    reset_auth_token_state()


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
