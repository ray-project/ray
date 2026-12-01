import asyncio
import os
import sys

import grpc
import pytest
from grpc import aio as aiogrpc

from ray._private.authentication.authentication_constants import (
    AUTHORIZATION_HEADER_NAME,
)
from ray._private.authentication.grpc_authentication_server_interceptor import (
    AsyncAuthenticationServerInterceptor,
    SyncAuthenticationServerInterceptor,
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
    write_additional_tokens_file,
)
from ray._private.utils import (
    internal_kv_get_with_retry,
    internal_kv_list_with_retry,
)
from ray.core.generated import reporter_pb2, reporter_pb2_grpc
from ray.exceptions import AuthenticationError

CLUSTER_TOKEN = "cluster-token"
KUBERAY_TOKEN = "operator-token"
METRICS_TOKEN = "metrics-token"


@pytest.fixture
def additional_tokens(tmp_path):
    path = tmp_path / "additional_tokens.json"
    write_additional_tokens_file(
        path,
        {
            "operator": ("kuberay", KUBERAY_TOKEN),
            "podmonitor": ("metrics", METRICS_TOKEN),
        },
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
        (KUBERAY_TOKEN, "200 OK"),
        (METRICS_TOKEN, "200 OK"),
        ("unknown-token", "403 Forbidden"),
    ],
)
def test_metrics_endpoint_accepts_every_role(additional_tokens, token, expected_status):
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
        (KUBERAY_TOKEN, 200, ""),
        (
            METRICS_TOKEN,
            403,
            "Forbidden: this endpoint needs the cluster's own token or a "
            "kuberay-role token, and the authentication token has the metrics role",
        ),
        ("unknown-token", 403, "Forbidden: Invalid authentication token"),
    ],
)
def test_dashboard_endpoint_accepts_the_kuberay_role(
    additional_tokens, token, expected_status, expected_body
):
    status, body = _call_aiohttp(token)
    assert status == expected_status
    assert body == expected_body


@pytest.mark.parametrize(
    "token,expected_code",
    [
        (CLUSTER_TOKEN, None),
        (KUBERAY_TOKEN, grpc.StatusCode.PERMISSION_DENIED),
        (METRICS_TOKEN, grpc.StatusCode.PERMISSION_DENIED),
        ("unknown-token", grpc.StatusCode.UNAUTHENTICATED),
    ],
)
def test_python_grpc_server_accepts_only_the_cluster_token(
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


@pytest.mark.parametrize(
    "token,expected_code",
    [
        (CLUSTER_TOKEN, None),
        (KUBERAY_TOKEN, grpc.StatusCode.PERMISSION_DENIED),
        (METRICS_TOKEN, grpc.StatusCode.PERMISSION_DENIED),
        ("unknown-token", grpc.StatusCode.UNAUTHENTICATED),
    ],
)
def test_async_python_grpc_server_accepts_only_the_cluster_token(
    additional_tokens, create_async_test_server, token, expected_code
):
    async def call_server():
        server, port = await create_async_test_server(with_auth=True)
        try:
            async with aiogrpc.insecure_channel(f"localhost:{port}") as channel:
                stub = reporter_pb2_grpc.ReporterServiceStub(channel)
                try:
                    await stub.HealthCheck(
                        reporter_pb2.HealthCheckRequest(),
                        metadata=((AUTHORIZATION_HEADER_NAME, f"Bearer {token}"),),
                        timeout=5,
                    )
                except grpc.RpcError as e:
                    return e.code()
                return None
        finally:
            await server.stop(grace=1)

    assert asyncio.run(call_server()) == expected_code


def test_invalid_additional_tokens_file_does_not_stop_server_setup(tmp_path):
    """Serve replicas and HAProxy build these mid-run, so a bad edit to the file must
    not stop them. Only the GCS and the raylet stop on it, at `ray start`."""
    path = tmp_path / "additional_tokens.json"
    path.write_text('{"tokens": []}')
    with authentication_env_guard():
        set_auth_mode("token")
        set_env_auth_token(CLUSTER_TOKEN)
        os.environ["RAY_AUTH_ADDITIONAL_TOKENS_PATH"] = str(path)
        reset_auth_token_state()
        import aiohttp

        get_token_auth_middleware(aiohttp)
        SyncAuthenticationServerInterceptor()
        AsyncAuthenticationServerInterceptor()
        status, _ = _call_wsgi(CLUSTER_TOKEN)
        assert status == "200 OK"
        status, _ = _call_wsgi(METRICS_TOKEN)
        assert status == "403 Forbidden"
    reset_auth_token_state()


class _RejectingGcsClient:
    address = "fake-gcs:6379"

    def __init__(self):
        self.calls = 0

    def internal_kv_get(self, *args):
        self.calls += 1
        raise AuthenticationError("token's scope does not allow this call")

    internal_kv_keys = internal_kv_get


@pytest.mark.parametrize(
    "call",
    [
        lambda client: internal_kv_get_with_retry(client, "k", b"ns", num_retries=3),
        lambda client: internal_kv_list_with_retry(client, "k", b"ns", num_retries=3),
    ],
    ids=["get", "list"],
)
def test_kv_retry_helpers_do_not_retry_an_auth_rejection(call):
    client = _RejectingGcsClient()
    with pytest.raises(AuthenticationError, match="scope"):
        call(client)
    assert client.calls == 1


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
