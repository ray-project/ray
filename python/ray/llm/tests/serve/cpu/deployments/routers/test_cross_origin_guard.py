"""Tests that browser requests from other origins can't reach the LLM ingress."""

import sys

import pytest
from fastapi import WebSocket
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from ray.llm._internal.serve.core.configs.llm_config import (
    LLMConfig,
    ModelLoadingConfig,
)
from ray.llm._internal.serve.core.ingress import (
    ingress as ingress_module,
    middleware as middleware_module,
)
from ray.llm._internal.serve.core.ingress.middleware import (
    get_allowed_origins,
    is_cross_origin_request,
)
from ray.llm._internal.serve.core.server.llm_server import LLMServer
from ray.llm.tests.serve.mocks.mock_vllm_engine import MockVLLMEngine

ALLOWED_ORIGIN = "https://chat.example.com"
ATTACKER_ORIGIN = "https://attacker.example"
# What browsers send for a cross-site `<form enctype="multipart/form-data">`.
FORM_POST_HEADERS = {"origin": ATTACKER_ORIGIN, "sec-fetch-site": "cross-site"}


def _is_cross_origin(headers, allowed_origins=(ALLOWED_ORIGIN,)) -> bool:
    return is_cross_origin_request(
        [(name.encode(), value.encode()) for name, value in headers.items()],
        frozenset(origin.encode() for origin in allowed_origins),
    )


@pytest.mark.parametrize(
    "headers,expected",
    [
        # Non-browser clients.
        ({}, False),
        ({"host": "localhost:8000", "authorization": "Bearer key"}, False),
        # Address bar, bookmarks, and pages served by the app itself.
        ({"sec-fetch-site": "none"}, False),
        ({"sec-fetch-site": "same-origin", "origin": "http://localhost:8000"}, False),
        ({"sec-fetch-site": "cross-site", "origin": ATTACKER_ORIGIN}, True),
        ({"sec-fetch-site": "cross-site", "origin": "null"}, True),
        # Cross-site navigations carry no Origin.
        ({"sec-fetch-site": "cross-site"}, True),
        ({"sec-fetch-site": "same-site", "origin": "http://localhost:3000"}, True),
        ({"sec-fetch-site": "cross-site", "origin": ALLOWED_ORIGIN}, False),
        # Browsers without Sec-Fetch-Site.
        ({"host": "localhost:8000", "origin": "http://localhost:8000"}, False),
        ({"host": "localhost:8000", "origin": ATTACKER_ORIGIN}, True),
        ({"host": "localhost:8000", "origin": "null"}, True),
        ({"host": "localhost:8000", "origin": ALLOWED_ORIGIN}, False),
        ({"host": "localhost:8000", "origin": "https://localhost:8000"}, False),
        ({"host": "localhost:8000", "origin": "ftp://localhost:8000"}, True),
        ({"host": "localhost:8000", "origin": "localhost:8000"}, True),
        # Malformed origins are rejected, not errors.
        ({"host": "localhost:8000", "origin": "http://[::1"}, True),
        ({"host": "localhost:8000", "origin": ""}, True),
        ({"origin": "http://localhost:8000"}, True),
    ],
)
def test_is_cross_origin_request(headers, expected):
    assert _is_cross_origin(headers) is expected


def test_wildcard_allows_every_origin():
    assert not _is_cross_origin(FORM_POST_HEADERS, ["*"])
    assert not _is_cross_origin({"sec-fetch-site": "cross-site"}, ["*"])


@pytest.mark.parametrize(
    "engine_origins",
    [" https://b.example.com/ ", [" https://b.example.com/ ", ALLOWED_ORIGIN, " "]],
)
def test_allowed_origins_include_explicit_engine_origins(monkeypatch, engine_origins):
    monkeypatch.setattr(middleware_module, "CORS_ALLOWED_ORIGINS", [ALLOWED_ORIGIN])
    configs = [
        LLMConfig(model_loading_config=ModelLoadingConfig(model_id="a")),
        LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="b"),
            engine_kwargs={"allowed_origins": engine_origins},
        ),
    ]

    assert get_allowed_origins() == [ALLOWED_ORIGIN]
    assert get_allowed_origins(configs) == ["https://b.example.com", ALLOWED_ORIGIN]


def _ingress_client(monkeypatch, allowed_origins) -> TestClient:
    monkeypatch.setattr(middleware_module, "CORS_ALLOWED_ORIGINS", allowed_origins)
    app = ingress_module.init()

    @app.post("/v1/audio/transcriptions")
    def transcriptions():
        return {"text": "ok"}

    @app.websocket("/v1/realtime")
    async def realtime(websocket: WebSocket):
        await websocket.accept()
        await websocket.send_text("ok")
        await websocket.close()

    return TestClient(app)


class TestOpenAiIngress:
    def test_non_browser_request_is_served(self, monkeypatch):
        client = _ingress_client(monkeypatch, [])

        response = client.post("/v1/audio/transcriptions", files={"file": b"audio"})

        assert response.status_code == 200
        assert "access-control-allow-origin" not in response.headers

    def test_cross_site_form_post_is_rejected(self, monkeypatch):
        client = _ingress_client(monkeypatch, [])

        response = client.post(
            "/v1/audio/transcriptions",
            files={"file": b"audio"},
            headers=FORM_POST_HEADERS,
        )

        assert response.status_code == 403
        assert response.json()["error"]["type"] == "PermissionDeniedError"
        assert "access-control-allow-origin" not in response.headers

    def test_preflight_from_other_origin_is_rejected(self, monkeypatch):
        client = _ingress_client(monkeypatch, [])

        response = client.options(
            "/v1/audio/transcriptions",
            headers={**FORM_POST_HEADERS, "access-control-request-method": "POST"},
        )

        assert response.status_code == 403
        assert "access-control-allow-origin" not in response.headers

    def test_malformed_origin_is_rejected(self, monkeypatch):
        client = _ingress_client(monkeypatch, [])

        response = client.post(
            "/v1/audio/transcriptions", headers={"origin": "http://[::1"}
        )

        assert response.status_code == 403

    def test_same_origin_browser_request_is_served(self, monkeypatch):
        client = _ingress_client(monkeypatch, [])

        for headers in (
            {"origin": "http://testserver", "sec-fetch-site": "same-origin"},
            {"origin": "http://testserver"},
        ):
            response = client.post("/v1/audio/transcriptions", headers=headers)
            assert response.status_code == 200

    def test_allowed_origin_is_served_with_credentials(self, monkeypatch):
        client = _ingress_client(monkeypatch, [ALLOWED_ORIGIN])
        headers = {"origin": ALLOWED_ORIGIN, "sec-fetch-site": "cross-site"}

        preflight = client.options(
            "/v1/audio/transcriptions",
            headers={**headers, "access-control-request-method": "POST"},
        )
        response = client.post("/v1/audio/transcriptions", headers=headers)

        for r in (preflight, response):
            assert r.status_code == 200
            assert r.headers["access-control-allow-origin"] == ALLOWED_ORIGIN
            assert r.headers["access-control-allow-credentials"] == "true"
        assert (
            client.post("/v1/audio/transcriptions", headers=FORM_POST_HEADERS)
        ).status_code == 403

    def test_wildcard_never_allows_credentials(self, monkeypatch):
        client = _ingress_client(monkeypatch, ["*"])
        headers = {**FORM_POST_HEADERS, "cookie": "session=1"}

        response = client.post("/v1/audio/transcriptions", headers=headers)

        assert response.status_code == 200
        assert response.headers["access-control-allow-origin"] == "*"
        assert "access-control-allow-credentials" not in response.headers

    def test_cross_site_websocket_is_rejected(self, monkeypatch):
        """Browsers send no preflight for a WebSocket and CORS doesn't cover it."""
        client = _ingress_client(monkeypatch, [])

        for headers in (
            {"origin": ATTACKER_ORIGIN},
            {"origin": ATTACKER_ORIGIN, "sec-fetch-site": "cross-site"},
        ):
            with pytest.raises(WebSocketDisconnect) as exc_info:
                with client.websocket_connect("/v1/realtime", headers=headers):
                    pass
            assert exc_info.value.code == 1008

    @pytest.mark.parametrize(
        "headers",
        [
            {},
            {"origin": "http://testserver"},
            {"origin": ALLOWED_ORIGIN, "sec-fetch-site": "cross-site"},
        ],
    )
    def test_trusted_websocket_is_served(self, monkeypatch, headers):
        client = _ingress_client(monkeypatch, [ALLOWED_ORIGIN])

        with client.websocket_connect("/v1/realtime", headers=headers) as websocket:
            assert websocket.receive_text() == "ok"


async def _direct_streaming_client(engine_kwargs=None) -> TestClient:
    server = LLMServer.__new__(LLMServer)
    server._llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-model"),
        engine_kwargs=engine_kwargs or {},
    )
    server.engine = MockVLLMEngine(server._llm_config)
    await server.engine.start()
    return TestClient(await server.__serve_build_asgi_app__())


class TestDirectStreaming:
    @pytest.mark.asyncio
    async def test_cross_site_request_is_rejected(self):
        client = await _direct_streaming_client()

        assert client.get("/v1/models/test-model").status_code == 200
        assert (
            client.get("/v1/models/test-model", headers=FORM_POST_HEADERS)
        ).status_code == 403

    @pytest.mark.asyncio
    async def test_engine_allowed_origins_are_served(self):
        """Origins already configured for vLLM's own CORS need no second setting."""
        client = await _direct_streaming_client({"allowed_origins": [ALLOWED_ORIGIN]})
        headers = {"origin": ALLOWED_ORIGIN, "sec-fetch-site": "cross-site"}

        assert client.get("/v1/models/test-model", headers=headers).status_code == 200
        assert (
            client.get("/v1/models/test-model", headers=FORM_POST_HEADERS)
        ).status_code == 403

    @pytest.mark.asyncio
    async def test_env_allowed_origins_are_served(self, monkeypatch):
        monkeypatch.setattr(middleware_module, "CORS_ALLOWED_ORIGINS", [ALLOWED_ORIGIN])
        client = await _direct_streaming_client()
        headers = {"origin": ALLOWED_ORIGIN, "sec-fetch-site": "cross-site"}

        assert client.get("/v1/models/test-model", headers=headers).status_code == 200


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
