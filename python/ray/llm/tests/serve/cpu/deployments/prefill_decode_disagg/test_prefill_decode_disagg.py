import asyncio
import base64
import json
import sys
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from fastapi import FastAPI

from ray import serve
from ray.llm._internal.serve.core.configs.llm_config import (
    LLMConfig,
    LoraConfig,
    ModelLoadingConfig,
)
from ray.llm._internal.serve.core.configs.openai_api_models import (
    ChatCompletionRequest,
    CompletionRequest,
)
from ray.llm._internal.serve.core.ingress.builder import (
    IngressClsConfig,
)
from ray.llm._internal.serve.core.ingress.ingress import OpenAiIngress
from ray.llm._internal.serve.core.server.llm_server import LLMServer
from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    KV_TRANSFER_PARAMS_HEADER,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode import (
    builder as pd_builder,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode.builder import (
    PDServingArgs,
    build_pd_openai_app,
    build_pd_router_app,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode.pd_router import (
    LLMPDRouter,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode.pd_server import (
    PDDecodeServer,
    PDPrefillServer,
)
from ray.serve._private.constants import (
    RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD,
    SERVE_INGRESS_ROUTER_REQUEST_PATH_HEADER,
)
from ray.serve._private.http_util import SERVE_SESSION_ID
from ray.serve.exceptions import BackPressureError


async def _aiter(items):
    for item in items:
        if isinstance(item, Exception):
            raise item
        yield item


class _FakePrefillHandle:
    """Fake prefill DeploymentHandle that records request-routing options."""

    def __init__(
        self,
        calls=None,
        session_id=None,
        multiplexed_model_id=None,
        prefill_chunk=None,
    ):
        self.calls = calls if calls is not None else []
        self.session_id = session_id
        self.multiplexed_model_id = multiplexed_model_id
        self.prefill_chunk = prefill_chunk or SimpleNamespace(
            kv_transfer_params={"remote_engine_id": "prefill-1"}
        )

    def options(self, **kwargs):
        return _FakePrefillHandle(
            calls=self.calls,
            session_id=kwargs.get("session_id", self.session_id),
            multiplexed_model_id=kwargs.get(
                "multiplexed_model_id", self.multiplexed_model_id
            ),
            prefill_chunk=self.prefill_chunk,
        )

    def _method(self, name):
        def remote(request, raw_request_info):
            self.calls.append(
                {
                    "method": name,
                    "request": request,
                    "session_id": self.session_id,
                    "multiplexed_model_id": self.multiplexed_model_id,
                }
            )
            return _aiter([self.prefill_chunk])

        return SimpleNamespace(remote=remote)

    @property
    def chat(self):
        return self._method("chat")

    @property
    def completions(self):
        return self._method("completions")


def _pd_server(cls):
    """A P/D server with the default connector backend, without an engine."""
    from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
        DefaultConnectorBackend,
    )

    server = cls.__new__(cls)
    server._llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-model")
    )
    server._llm_config._kv_connector_backend = DefaultConnectorBackend(
        server._llm_config
    )
    return server


def _decode_server() -> PDDecodeServer:
    """A decode server with a fake prefill handle, without an engine."""
    server = _pd_server(PDDecodeServer)
    server._prefill_handle = _FakePrefillHandle()
    return server


@pytest.mark.asyncio
async def test_forwards_lora_id():
    """Both P/D engines must resolve the adapter selected for the request."""
    server = _decode_server()

    async def _fake_super_completions(self, req, raw_info):
        return _aiter(["decode-chunk"])

    multiplexed_model_id = "test-model:adapter"
    context_token = serve.context._serve_request_context.set(
        serve.context._RequestContext(multiplexed_model_id=multiplexed_model_id)
    )
    try:
        with patch.object(LLMServer, "completions", _fake_super_completions):
            chunks = [
                chunk
                async for chunk in server._pd_handle_request(
                    CompletionRequest(model=multiplexed_model_id, prompt="hi"), None
                )
            ]
    finally:
        serve.context._serve_request_context.reset(context_token)

    assert chunks == ["decode-chunk"]
    assert (
        server._prefill_handle.calls[0]["multiplexed_model_id"] == multiplexed_model_id
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pd_router_target, header, client_params, decode_params, prefill_calls",
    [
        # The router ran prefill: decode with its params.
        (True, {"remote_engine_id": "router"}, None, {"remote_engine_id": "router"}, 0),
        # The router ran no prefill: serve the request here, ignoring the
        # client's params.
        (True, None, {"remote_host": "client"}, None, 0),
        # No P/D router routes to this deployment: ignore the header and run
        # prefill as usual.
        (
            False,
            {"remote_engine_id": "client"},
            None,
            {"remote_engine_id": "prefill-1"},
            1,
        ),
    ],
)
async def test_router_transfer_params_header(
    pd_router_target, header, client_params, decode_params, prefill_calls
):
    server = _decode_server()
    server._pd_router_target = pd_router_target
    decoded = []

    async def _fake_super_completions(self, req, raw_info):
        decoded.append(req.kv_transfer_params)
        return _aiter(["decode-chunk"])

    request = CompletionRequest(model="test-model", prompt="hi")
    request.kv_transfer_params = client_params
    value = base64.b64encode(json.dumps(header).encode()).decode() if header else ""
    raw_request_info = SimpleNamespace(headers={KV_TRANSFER_PARAMS_HEADER: value})
    with patch.object(LLMServer, "completions", _fake_super_completions):
        chunks = [c async for c in server._pd_handle_request(request, raw_request_info)]

    assert chunks == ["decode-chunk"]
    assert decoded == [decode_params]
    assert len(server._prefill_handle.calls) == prefill_calls


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pd_router_target, header, decode_params",
    [
        # The router ran prefill: decode with its params, keeping the prompt
        # token IDs.
        (
            True,
            {"remote_engine_id": "prefill-1"},
            {"prompt_token_ids": [1, 2], "remote_engine_id": "prefill-1"},
        ),
        # The router ran no prefill: serve the request here.
        (True, None, {"prompt_token_ids": [1, 2]}),
        # No P/D router routes to this deployment: ignore the header.
        (False, {"remote_engine_id": "client"}, {"prompt_token_ids": [1, 2]}),
    ],
)
async def test_messages_decode_with_router_transfer_params(
    pd_router_target, header, decode_params
):
    """vLLM's /v1/messages handler on a decode replica decodes with the KV
    transfer params the router sent in a header."""
    decoded = []

    async def create_chat_completion(request, raw_request):
        decoded.append(request.kv_transfer_params)
        return "decode-response"

    app = FastAPI()
    serving = SimpleNamespace(create_chat_completion=create_chat_completion)
    app.state.anthropic_serving_messages = serving

    async def build_engine_app(self):
        return app

    server = _decode_server()
    server._pd_router_target = pd_router_target
    with patch.object(LLMServer, "__serve_build_asgi_app__", build_engine_app):
        await server.__serve_build_asgi_app__()

    # The handler converts the messages request to chat, then calls this.
    request = ChatCompletionRequest(
        model="test-model", messages=[{"role": "user", "content": "hi"}]
    )
    request.kv_transfer_params = {"prompt_token_ids": [1, 2]}
    value = base64.b64encode(json.dumps(header).encode()).decode() if header else ""
    raw_request = SimpleNamespace(headers={KV_TRANSFER_PARAMS_HEADER: value})
    response = await serving.create_chat_completion(request, raw_request)

    assert response == "decode-response"
    assert decoded == [decode_params]


@pytest.mark.asyncio
async def test_prefill_runs_messages_as_chat():
    """P prefills a messages request as the chat request the decode replica's
    engine converts it to, on the router's prompt token IDs."""
    server = _pd_server(PDPrefillServer)
    converted = []

    async def messages_to_chat_request(payload):
        converted.append(payload)
        return ChatCompletionRequest(
            model="test-model", messages=[{"role": "user", "content": "hi"}]
        )

    server.engine = SimpleNamespace(messages_to_chat_request=messages_to_chat_request)
    prefilled = []

    async def chat(request):
        prefilled.append(request)
        return _aiter(
            [SimpleNamespace(kv_transfer_params={"remote_engine_id": "prefill-1"})]
        )

    server.chat = chat
    body = {
        "model": "test-model",
        "max_tokens": 8,
        "messages": [{"role": "user", "content": "hi"}],
    }
    result = await server.prefill(
        SimpleNamespace(**body), "/v1/messages", request_token_ids=[1, 2, 3]
    )

    assert result == {"remote_engine_id": "prefill-1"}
    assert converted == [body]
    (request,) = prefilled
    assert request.max_tokens == 1
    assert request.kv_transfer_params["do_remote_decode"] is True
    assert request.kv_transfer_params["prompt_token_ids"] == [1, 2, 3]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path, split",
    [
        ("/v1/chat/completions", True),
        ("/v1/completions", True),
        ("/v1/messages", True),
        ("/v1/responses", False),
    ],
)
async def test_pd_router_splits_generation_routes(path, split):
    """The P/D router runs prefill for chat, completions and messages requests.
    A decode replica serves any other route by itself."""
    router = LLMPDRouter.__new__(LLMPDRouter)
    router._handle = None
    router._backend_app_name = "pd-backend"
    prefills = []

    async def tokenize(payload, request_path):
        return [1, 2, 3]

    async def run_prefill(path, payload, token_ids, session_id):
        prefills.append(path)
        return {"remote_engine_id": "prefill-1"}

    async def pick_replica(handle, payload, token_ids):
        return None, None, "decode-1", None

    router._tokenize = tokenize
    router._run_prefill = run_prefill
    router._pick_replica = pick_replica
    router._build_request_headers = lambda **kwargs: {}

    async def body():
        return json.dumps(
            {
                "model": "test-model",
                "max_tokens": 8,
                "messages": [{"role": "user", "content": "hi"}],
            }
        ).encode()

    request = SimpleNamespace(
        headers={SERVE_INGRESS_ROUTER_REQUEST_PATH_HEADER: path}, body=body
    )
    decision = await router.route_request(request)

    assert prefills == ([path] if split else [])
    headers = decision[RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD]
    assert bool(headers[KV_TRANSFER_PARAMS_HEADER]) is split


class TestPDServingArgs:
    """Test suite for PDServingArgs data model."""

    @pytest.fixture
    def pd_configs(self):
        """Prefill and decode configs with required kv_transfer_config."""
        base_config = {
            "model_loading_config": {
                "model_id": "test-model",
                "model_source": "test-source",
            },
            "engine_kwargs": {
                "kv_transfer_config": {
                    "kv_connector": "NixlConnector",
                    "kv_role": "kv_both",
                },
            },
        }
        prefill = LLMConfig.model_validate(base_config)
        decode = LLMConfig.model_validate(base_config)
        return prefill, decode

    def test_basic_creation_and_defaults(self, pd_configs):
        """Test creation with minimal config and verify defaults."""
        prefill, decode = pd_configs
        args = PDServingArgs(prefill_config=prefill, decode_config=decode)

        # Verify configs
        assert isinstance(args.prefill_config, LLMConfig)
        assert isinstance(args.decode_config, LLMConfig)

        assert isinstance(args.ingress_cls_config, IngressClsConfig)
        assert args.ingress_cls_config.ingress_cls == OpenAiIngress
        assert args.ingress_deployment_config == {}

    def test_lora_configs_match(self, pd_configs):
        prefill, decode = pd_configs
        decode.lora_config = LoraConfig(dynamic_lora_loading_path="s3://adapters")

        with pytest.raises(ValueError, match="both prefill and decode"):
            PDServingArgs(prefill_config=prefill, decode_config=decode)

        prefill.lora_config = LoraConfig(dynamic_lora_loading_path="s3://other")
        with pytest.raises(ValueError, match="loading paths must be the same"):
            PDServingArgs(prefill_config=prefill, decode_config=decode)

    def test_flexible_input_types(self):
        """Test accepts dicts for prefill and decode configs."""
        config_dict = {
            "model_loading_config": {
                "model_id": "test-model",
                "model_source": "test-source",
            },
            "engine_kwargs": {
                "kv_transfer_config": {
                    "kv_connector": "NixlConnector",
                    "kv_role": "kv_both",
                },
            },
        }
        args = PDServingArgs(prefill_config=config_dict, decode_config=config_dict)
        assert isinstance(args.prefill_config, LLMConfig)
        assert isinstance(args.decode_config, LLMConfig)

    def test_ingress_config_flexibility(self, pd_configs):
        """Test ingress_cls_config: defaults, dict input, object input, and class loading."""
        prefill, decode = pd_configs

        # Test defaults
        args_default = PDServingArgs(prefill_config=prefill, decode_config=decode)
        assert isinstance(args_default.ingress_cls_config, IngressClsConfig)
        assert args_default.ingress_cls_config.ingress_cls == OpenAiIngress
        assert args_default.ingress_cls_config.ingress_extra_kwargs == {}

        # Test as dict with custom kwargs
        args_dict = PDServingArgs(
            prefill_config=prefill,
            decode_config=decode,
            ingress_cls_config={"ingress_extra_kwargs": {"key": "value"}},
        )
        assert isinstance(args_dict.ingress_cls_config, IngressClsConfig)
        assert args_dict.ingress_cls_config.ingress_extra_kwargs == {"key": "value"}

        # Test as object
        args_obj = PDServingArgs(
            prefill_config=prefill,
            decode_config=decode,
            ingress_cls_config=IngressClsConfig(ingress_extra_kwargs={"key": "value"}),
        )
        assert isinstance(args_obj.ingress_cls_config, IngressClsConfig)
        assert args_obj.ingress_cls_config.ingress_extra_kwargs == {"key": "value"}

        # Test class loading from string
        args_str = PDServingArgs(
            prefill_config=prefill,
            decode_config=decode,
            ingress_cls_config={
                "ingress_cls": "ray.llm._internal.serve.core.ingress.ingress:OpenAiIngress"
            },
        )
        assert args_str.ingress_cls_config.ingress_cls == OpenAiIngress

    def test_validation_rules(self):
        """Test validation: matching model IDs and required kv_transfer_config."""
        # Mismatched model IDs
        prefill = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="model-1", model_source="source"
            ),
            engine_kwargs={"kv_transfer_config": {"kv_connector": "NixlConnector"}},
        )
        decode = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="model-2", model_source="source"
            ),
            engine_kwargs={"kv_transfer_config": {"kv_connector": "NixlConnector"}},
        )
        with pytest.raises(ValueError, match="P/D model id mismatch"):
            PDServingArgs(prefill_config=prefill, decode_config=decode)

        # Missing kv_transfer_config
        prefill_no_kv = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="test-model", model_source="test-source"
            )
        )
        decode_no_kv = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="test-model", model_source="test-source"
            )
        )
        with pytest.raises(ValueError, match="kv_transfer_config is required"):
            PDServingArgs(prefill_config=prefill_no_kv, decode_config=decode_no_kv)


class TestServingArgsParsing:
    @pytest.mark.parametrize("kv_connector", ["NixlConnector", "LMCacheConnectorV1"])
    def test_parse_dict(self, kv_connector: str):
        prefill_config = LLMConfig(
            model_loading_config=dict(
                model_id="qwen-0.5b",
                model_source="Qwen/Qwen2.5-0.5B-Instruct",
            ),
            deployment_config=dict(
                autoscaling_config=dict(
                    min_replicas=2,
                    max_replicas=2,
                )
            ),
            engine_kwargs=dict(
                tensor_parallel_size=1,
                kv_transfer_config=dict(
                    kv_connector=kv_connector,
                    kv_role="kv_both",
                ),
            ),
        )

        decode_config = LLMConfig(
            model_loading_config=dict(
                model_id="qwen-0.5b",
                model_source="Qwen/Qwen2.5-0.5B-Instruct",
            ),
            deployment_config=dict(
                autoscaling_config=dict(
                    min_replicas=1,
                    max_replicas=1,
                )
            ),
            engine_kwargs=dict(
                tensor_parallel_size=1,
                kv_transfer_config=dict(
                    kv_connector=kv_connector,
                    kv_role="kv_both",
                ),
            ),
        )

        pd_config = {"prefill_config": prefill_config, "decode_config": decode_config}

        app = build_pd_openai_app(pd_config)
        assert app is not None


class TestPDOrchestratorMixin:
    def test_pd_skips_chat_tokenization(self):
        server = PDDecodeServer.__new__(PDDecodeServer)
        server._pd_tokenize_once = True
        request = ChatCompletionRequest(
            model="test-model",
            messages=[{"role": "user", "content": "not rendered"}],
        )
        request.kv_transfer_params = {"remote_engine_id": "prefill-1"}
        server._forward_prefill_token_ids(
            request, SimpleNamespace(prompt_token_ids=[1, 2, 3])
        )
        decode_request = SimpleNamespace(
            kv_transfer_params=request.kv_transfer_params,
        )

        online_renderer = pytest.importorskip("vllm.renderers.online_renderer")

        class Renderer:
            tokenizer = object()

            async def render_chat_async(self, *args, **kwargs):
                raise AssertionError("vLLM should skip chat rendering and tokenization")

            def validate_token_ids(self, token_ids, *, parameter=None):
                pass

        class ChatParams:
            def with_defaults(self, *args, **kwargs):
                return self

        decode_request.cache_salt = None
        decode_request.tool_choice = "none"
        decode_request.build_tok_params = lambda model_config: object()
        decode_request.build_chat_params = lambda *args: ChatParams()
        renderer = online_renderer.OnlineRenderer.__new__(
            online_renderer.OnlineRenderer
        )
        renderer.renderer = Renderer()
        renderer.trust_request_mm_kwargs = False
        renderer.model_config = SimpleNamespace(
            multimodal_config=None, enable_prompt_embeds=False
        )
        renderer.parser = None

        conversation, engine_inputs = asyncio.run(
            renderer.preprocess_chat(
                decode_request,
                messages=request.messages,
                default_template=None,
                default_template_content_format="auto",
                default_template_kwargs=None,
            )
        )

        assert conversation == []
        assert engine_inputs[0]["prompt_token_ids"] == [1, 2, 3]

    @pytest.mark.parametrize(
        "content, request_options, reuse_ids",
        [
            ([{"type": "text", "text": "hello", "metadata": {}}], {}, True),
            (
                [
                    {
                        "type": "text",
                        "text": "hello",
                        "uuid": "cached-image",
                        "image_url": None,
                    }
                ],
                {},
                False,
            ),
            ([{"type": "future_modality"}], {}, False),
            ("hello", {"echo": True}, False),
            ("hello", {"return_prompt_text": True}, False),
        ],
    )
    def test_chat_token_reuse(self, content, request_options, reuse_ids):
        """Cover reuse guards not exercised by the image/audio release tests."""
        server = PDDecodeServer.__new__(PDDecodeServer)
        server._pd_tokenize_once = True
        request = ChatCompletionRequest(
            model="test-model",
            messages=[
                {"role": "user", "content": "Previous question"},
                {"role": "assistant", "content": "Previous reply"},
                {"role": "user", "content": "Follow-up question"},
            ],
            **request_options,
        )
        # Use the ingress-normalized shape, including future content types.
        request.messages[0]["content"] = content
        request.return_token_ids = False
        server._request_prefill_token_ids(request)
        assert request.return_token_ids is reuse_ids

        request.kv_transfer_params = {"remote_engine_id": "prefill-1"}
        server._forward_prefill_token_ids(
            request, SimpleNamespace(prompt_token_ids=[1, 2, 3])
        )
        assert request.kv_transfer_params == {
            "remote_engine_id": "prefill-1",
            **({"prompt_token_ids": [1, 2, 3]} if reuse_ids else {}),
        }

    def test_pd_skips_completion_tokenization(self):
        server = PDDecodeServer.__new__(PDDecodeServer)
        server._pd_tokenize_once = True
        decode_request = CompletionRequest(model="test-model", prompt="not-tokenized")

        server._forward_prefill_token_ids(
            decode_request, SimpleNamespace(prompt_token_ids=[1, 2, 3])
        )

        assert decode_request.prompt == [1, 2, 3]

        online_renderer = pytest.importorskip("vllm.renderers.online_renderer")

        class Renderer:
            async def render_cmpl_async(self, prompts, params, **kwargs):
                return prompts

        decode_request.build_tok_params = lambda model_config: object()
        renderer = online_renderer.OnlineRenderer.__new__(
            online_renderer.OnlineRenderer
        )
        renderer.renderer = Renderer()
        renderer.trust_request_mm_kwargs = False
        renderer.model_config = SimpleNamespace(is_encoder_decoder=False)

        engine_inputs = asyncio.run(
            renderer.preprocess_completion(
                decode_request,
                prompt_input=decode_request.prompt,
                prompt_embeds=None,
            )
        )

        assert engine_inputs == [{"prompt_token_ids": [1, 2, 3]}]

    @pytest.mark.parametrize(
        "prompt, request_options, reuse_ids",
        [
            ("hello", {}, True),
            (["hello"], {}, True),
            ([4, 5], {}, True),
            ([[4, 5]], {}, True),
            (["hello", "world"], {}, False),
            ([[4, 5], [6, 7]], {}, False),
            ("hello", {"echo": True}, False),
        ],
    )
    def test_completion_token_reuse(self, prompt, request_options, reuse_ids):
        """Batched and echo completions must keep their original prompt."""
        server = PDDecodeServer.__new__(PDDecodeServer)
        server._pd_tokenize_once = True
        request = CompletionRequest(
            model="test-model", prompt=prompt, **request_options
        )
        request.return_token_ids = False
        server._request_prefill_token_ids(request)
        assert request.return_token_ids is reuse_ids

        server._forward_prefill_token_ids(
            request,
            SimpleNamespace(choices=[SimpleNamespace(prompt_token_ids=[1, 2, 3])]),
        )
        assert request.prompt == ([1, 2, 3] if reuse_ids else prompt)

    def test_prepare_prefill_request_limits_chat_to_one_token(self):
        from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
            DefaultConnectorBackend,
        )

        request = ChatCompletionRequest(
            model="test-model",
            messages=[{"role": "user", "content": "hello"}],
            max_completion_tokens=32,
            stream=True,
            stream_options={"include_usage": True},
        )

        be = DefaultConnectorBackend(llm_config=None)
        prefill_request = be.prepare_prefill_request(request=request, peer=None)

        assert prefill_request.max_tokens == 1
        assert prefill_request.max_completion_tokens == 1
        assert prefill_request.stream is False
        assert prefill_request.stream_options is None
        assert request.max_completion_tokens == 32
        assert request.stream is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "method,path,body",
        [
            (
                "chat",
                "/v1/chat/completions",
                {"messages": [{"role": "user", "content": "hi"}]},
            ),
            ("completions", "/v1/completions", {"prompt": "hi"}),
        ],
    )
    async def test_direct_streaming_http_runs_pd_orchestration(
        self, method, path, body
    ):
        """HTTP traffic to PDDecodeServer's direct-streaming ASGI app must
        flow through PD orchestration (remote prefill, then local decode),
        propagate the session-id header to the prefill handle, and pass
        the prefill's kv_transfer_params to the local decode call.
        Regression for https://github.com/ray-project/ray/pull/63679.
        """
        from fastapi.testclient import TestClient

        from ray.llm.tests.serve.mocks.mock_vllm_engine import MockVLLMEngine

        server = PDDecodeServer.__new__(PDDecodeServer)
        server._prefill_handle = _FakePrefillHandle()
        server._llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-model")
        )
        # Engine init stores the backend on the config; the orchestrator reads it.
        from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
            DefaultConnectorBackend,
        )

        server._llm_config._kv_connector_backend = DefaultConnectorBackend(
            server._llm_config
        )
        # The direct-streaming app starts from the engine-native ASGI app, so
        # the decode server needs a (mock) engine. PD only re-points the
        # chat/completions routes at the orchestrator, patched below.
        server.engine = MockVLLMEngine(server._llm_config)
        await server.engine.start()

        decode_calls = []

        async def _fake_decode(self, req, raw_info):
            decode_calls.append(req)
            return _aiter([['data: {"ok":true}\n\n']])

        app = await server.__serve_build_asgi_app__()
        with patch.object(LLMServer, method, _fake_decode):
            with TestClient(app) as client:
                resp = client.post(
                    path,
                    json={"model": "test-model", "stream": True, **body},
                    headers={SERVE_SESSION_ID: "session-a"},
                )

        assert resp.status_code == 200, resp.text
        assert server._prefill_handle.calls[0]["method"] == method
        assert server._prefill_handle.calls[0]["session_id"] == "session-a"
        assert decode_calls[0].kv_transfer_params == {"remote_engine_id": "prefill-1"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("prefill_outcome", ["ok", "error", "backpressure"])
    async def test_direct_streaming_anthropic_messages_runs_remote_prefill(
        self, prefill_outcome
    ):
        """vLLM's /v1/messages handler generates through create_chat_completion,
        which the decode server wraps to run remote prefill first and decode with
        the prefill's kv_transfer_params."""
        from fastapi import FastAPI

        from ray.llm._internal.serve.core.configs.openai_api_models import (
            ErrorInfo,
            ErrorResponse,
        )
        from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
            DefaultConnectorBackend,
        )
        from ray.llm.tests.serve.mocks.mock_vllm_engine import MockVLLMEngine

        error = ErrorResponse(error=ErrorInfo(message="prefill", type="x", code=500))
        backpressure = BackPressureError(
            num_queued_requests=32, max_queued_requests=32, status_code=429
        )
        server = PDDecodeServer.__new__(PDDecodeServer)
        server._prefill_handle = _FakePrefillHandle(
            prefill_chunk={"ok": None, "error": error, "backpressure": backpressure}[
                prefill_outcome
            ]
        )
        server._llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-model")
        )
        server._llm_config._kv_connector_backend = DefaultConnectorBackend(
            server._llm_config
        )
        server.engine = MockVLLMEngine(server._llm_config)

        decode_calls = []

        async def _engine_chat(request, raw_request=None):
            decode_calls.append(request)
            return "decoded"

        engine_app = FastAPI()
        engine_app.state.anthropic_serving_messages = SimpleNamespace(
            create_chat_completion=_engine_chat
        )

        async def _build_asgi_app():
            return engine_app

        server.engine.build_asgi_app = _build_asgi_app
        app = await server.__serve_build_asgi_app__()

        request = ChatCompletionRequest(
            model="test-model",
            messages=[{"role": "user", "content": "hi"}],
            max_completion_tokens=32,
            stream=True,
        )
        result = await app.state.anthropic_serving_messages.create_chat_completion(
            request
        )

        prefill_request = server._prefill_handle.calls[0]["request"]
        assert server._prefill_handle.calls[0]["method"] == "chat"
        assert prefill_request.max_tokens == 1
        assert prefill_request.stream is False
        if prefill_outcome == "error":
            assert result is error
            assert decode_calls == []
        elif prefill_outcome == "backpressure":
            assert (result.error.code, result.error.message) == (
                429,
                str(backpressure),
            )
            assert decode_calls == []
        else:
            assert result == "decoded"
            assert decode_calls[0].kv_transfer_params == {
                "remote_engine_id": "prefill-1"
            }
            assert decode_calls[0].stream is True


class _ChooseReplicaPrefillHandle:
    """Fake prefill DeploymentHandle exercising the choose_replica/dispatch path.

    Mirrors the connector-protocol opt-in flow: the orchestrator opens a
    ``choose_replica`` async context manager, reads ``selection.replica_metadata``,
    then calls ``dispatch(selection, request, raw_info)``.
    """

    def __init__(self, calls=None, replica_metadata=None):
        self.calls = calls if calls is not None else []
        self._replica_metadata = (
            replica_metadata if replica_metadata is not None else {"peer": "prefill-7"}
        )

    def options(self, **kwargs):
        return self

    def _method(self, name):
        handle = self

        class _Selection:
            replica_metadata = handle._replica_metadata

        class _Ctx:
            async def __aenter__(self_inner):
                return _Selection()

            async def __aexit__(self_inner, *exc):
                return False

        def choose_replica(request):
            handle.calls.append({"phase": "choose_replica", "method": name})
            return _Ctx()

        def dispatch(selection, request, raw_request_info):
            handle.calls.append(
                {"phase": "dispatch", "method": name, "request": request}
            )
            return _aiter(
                [SimpleNamespace(kv_transfer_params={"remote_engine_id": "prefill-7"})]
            )

        return SimpleNamespace(choose_replica=choose_replica, dispatch=dispatch)

    @property
    def chat(self):
        return self._method("chat")

    @property
    def completions(self):
        return self._method("completions")


class TestConnectorProtocolHook:
    """The orchestrator delegates request shaping + handoff to the backend."""

    def test_base_connector_backend_is_abstract(self):
        """``BaseConnectorBackend`` is abstract and cannot be instantiated:
        ``prepare_prefill_request`` / ``prepare_decode_request`` are abstract."""
        from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
            BaseConnectorBackend,
        )

        with pytest.raises(TypeError):
            BaseConnectorBackend(llm_config=None)

    def test_default_protocol_mixin_shaping(self):
        """The ``DefaultPDProtocolMixin`` policy: prefill stamps the standard
        kv_transfer_params + clamps to one non-streaming token; decode forwards
        the prefill response's kv_transfer_params, and tolerates a None prefill
        response (concurrent-handoff mode) without crashing."""
        from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
            DefaultConnectorBackend,
        )

        request = ChatCompletionRequest(
            model="test-model",
            messages=[{"role": "user", "content": "hello"}],
            max_completion_tokens=16,
            stream=True,
            stream_options={"include_usage": True},
        )

        be = DefaultConnectorBackend(llm_config=None)

        prefill = be.prepare_prefill_request(
            request=request.model_copy(deep=True), peer=None
        )
        assert prefill.kv_transfer_params["do_remote_decode"] is True
        assert prefill.kv_transfer_params["do_remote_prefill"] is False
        assert prefill.max_tokens == 1
        assert prefill.max_completion_tokens == 1
        assert prefill.stream is False
        assert prefill.stream_options is None
        # Original untouched.
        assert request.max_completion_tokens == 16
        assert request.stream is True

        chunk = SimpleNamespace(kv_transfer_params={"remote_engine_id": "p1"})
        decode = be.prepare_decode_request(
            request=request.model_copy(deep=True), peer=None, prefill_response=chunk
        )
        assert decode.kv_transfer_params == {"remote_engine_id": "p1"}

        # None prefill_response (concurrent mode) must not crash and leaves
        # kv_transfer_params unset.
        decode_none = be.prepare_decode_request(
            request=request.model_copy(deep=True), peer=None, prefill_response=None
        )
        assert getattr(decode_none, "kv_transfer_params", None) is None

    def test_get_connector_backend_returns_stored_backend(self):
        """``_get_connector_backend`` returns the backend that engine init stored
        on the LLMConfig (and caches it); asserts if none was stored."""
        from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
            BaseConnectorBackend,
        )
        from ray.llm._internal.serve.engines.vllm.kv_transfer.nixl import (
            NixlConnectorBackend,
        )

        server = PDDecodeServer.__new__(PDDecodeServer)
        server._llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-model"),
            engine_kwargs={
                "kv_transfer_config": {
                    "kv_connector": "NixlConnector",
                    "kv_role": "kv_both",
                }
            },
        )

        # No backend stored (engine init / setup_engine_backend didn't run) -> assert.
        with pytest.raises(AssertionError):
            server._get_connector_backend()

        # The backend setup_engine_backend would store is returned.
        stored = NixlConnectorBackend(llm_config=server._llm_config)
        assert isinstance(stored, BaseConnectorBackend)
        server._llm_config._kv_connector_backend = stored
        assert server._get_connector_backend() is stored

        # Cached on first access: a later config change isn't re-read.
        server._llm_config._kv_connector_backend = None
        assert server._get_connector_backend() is stored

    @pytest.mark.asyncio
    async def test_peer_binding_concurrent_handoff_takes_choose_replica_path(self):
        """A backend opting into requires_peer_binding + concurrent_handoff must
        drive the orchestrator down the choose_replica/dispatch + concurrent
        local-decode path, calling the backend's prepare_* with the peer."""
        from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
            BaseConnectorBackend,
        )

        seen = {}

        class _DummyBackend(BaseConnectorBackend):
            requires_peer_binding = True
            concurrent_handoff = True

            def prepare_prefill_request(self, *, request, peer):
                seen["prefill_peer"] = peer
                out = request.model_copy(deep=True)
                out.kv_transfer_params = {"role": "prefill", "peer": peer}
                return out

            def prepare_decode_request(self, *, request, peer, prefill_response):
                seen["decode_peer"] = peer
                seen["prefill_response"] = prefill_response
                out = request.model_copy(deep=True)
                out.kv_transfer_params = {"role": "decode", "peer": peer}
                return out

        server = PDDecodeServer.__new__(PDDecodeServer)
        server._llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-model")
        )
        dummy_backend = _DummyBackend(server._llm_config)
        server._llm_config._kv_connector_backend = dummy_backend
        prefill = _ChooseReplicaPrefillHandle(replica_metadata={"peer": "prefill-7"})
        server._prefill_handle = prefill

        decode_calls = []

        async def _fake_super_completions(self, req, raw_info):
            decode_calls.append(req)
            return _aiter(["decode-chunk"])

        request = CompletionRequest(model="test-model", prompt="hi")

        # Patch the super() local-decode target (LLMServer.completions in the MRO).
        with patch.object(LLMServer, "completions", _fake_super_completions):
            chunks = [c async for c in server._pd_handle_request(request, None)]

        # choose_replica + dispatch were used (not .remote()).
        phases = [c["phase"] for c in prefill.calls]
        assert phases == ["choose_replica", "dispatch"], phases
        # Backend saw the peer metadata from the selection on both prepares.
        assert seen["prefill_peer"] == {"peer": "prefill-7"}
        assert seen["decode_peer"] == {"peer": "prefill-7"}
        # Concurrent handoff -> no prefill chunk captured before decode.
        assert seen["prefill_response"] is None
        # Local decode ran with the backend-shaped decode request.
        assert decode_calls[0].kv_transfer_params == {
            "role": "decode",
            "peer": {"peer": "prefill-7"},
        }
        assert chunks == ["decode-chunk"]

    @pytest.mark.asyncio
    async def test_default_nixl_backend_shapes_prefill_and_forwards_decode(self):
        """End-to-end (mock handle) default path through a resolved NIXL backend:
        prefill is shaped (max_tokens=1, do_remote_decode), and decode forwards
        the prefill chunk's kv_transfer_params."""
        server = PDDecodeServer.__new__(PDDecodeServer)
        server._llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-model"),
            engine_kwargs={
                "kv_transfer_config": {
                    "kv_connector": "NixlConnector",
                    "kv_role": "kv_both",
                }
            },
        )
        # Engine init (setup_engine_backend) stores the backend on the config;
        # the orchestrator reads it from there.
        from ray.llm._internal.serve.engines.vllm.kv_transfer.nixl import (
            NixlConnectorBackend,
        )

        server._llm_config._kv_connector_backend = NixlConnectorBackend(
            server._llm_config
        )
        prefill = _FakePrefillHandle()
        server._prefill_handle = prefill

        decode_calls = []

        async def _fake_super_completions(self, req, raw_info):
            decode_calls.append(req)
            return _aiter(["decode-chunk"])

        request = CompletionRequest(model="test-model", prompt="hi")

        with patch.object(LLMServer, "completions", _fake_super_completions):
            chunks = [c async for c in server._pd_handle_request(request, None)]

        # Standard (non choose_replica) path: .remote() was used.
        sent_prefill = prefill.calls[0]["request"]
        assert sent_prefill.max_tokens == 1
        assert sent_prefill.kv_transfer_params["do_remote_decode"] is True
        # Decode forwarded prefill's kv_transfer_params.
        assert decode_calls[0].kv_transfer_params == {"remote_engine_id": "prefill-1"}
        assert chunks == ["decode-chunk"]

    @pytest.mark.asyncio
    async def test_concurrent_handoff_cancels_prefill_on_decode_failure(self):
        """In concurrent-handoff mode, if local decode raises, the background
        prefill task must be cancelled (no leak)."""
        from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
            BaseConnectorBackend,
        )

        prefill_started = asyncio.Event()
        prefill_cancelled = {"value": False}

        class _SlowPrefillHandle:
            def __init__(self):
                self.calls = []

            def options(self, **kwargs):
                return self

            def _method(self, name):
                async def _gen():
                    prefill_started.set()
                    try:
                        await asyncio.sleep(100)
                        yield SimpleNamespace(kv_transfer_params={})
                    except asyncio.CancelledError:
                        prefill_cancelled["value"] = True
                        raise

                def remote(request, raw_request_info):
                    self.calls.append({"method": name})
                    return _gen()

                return SimpleNamespace(remote=remote)

            @property
            def completions(self):
                return self._method("completions")

        class _ConcurrentBackend(BaseConnectorBackend):
            requires_peer_binding = False
            concurrent_handoff = True

            def prepare_prefill_request(self, *, request, peer):
                out = request.model_copy(deep=True)
                out.kv_transfer_params = {"do_remote_decode": True}
                return out

            def prepare_decode_request(self, *, request, peer, prefill_response):
                return request.model_copy(deep=True)

        server = PDDecodeServer.__new__(PDDecodeServer)
        server._llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-model")
        )
        server._llm_config._kv_connector_backend = _ConcurrentBackend(
            server._llm_config
        )
        server._prefill_handle = _SlowPrefillHandle()

        async def _failing_super_completions(self, req, raw_info):
            await prefill_started.wait()

            async def _gen():
                raise RuntimeError("decode boom")
                yield  # pragma: no cover

            return _gen()

        request = CompletionRequest(model="test-model", prompt="hi")

        with patch.object(LLMServer, "completions", _failing_super_completions):
            with pytest.raises(RuntimeError, match="decode boom"):
                async for _ in server._pd_handle_request(request, None):
                    pass

        assert prefill_cancelled["value"] is True

    @pytest.mark.asyncio
    async def test_concurrent_handoff_surfaces_prefill_error(self):
        """In concurrent-handoff mode, a prefill ErrorResponse must surface to
        the client (and abort the hung local decode) instead of being only
        logged — decode may be waiting on KV that will never arrive."""
        from ray.llm._internal.serve.core.configs.openai_api_models import (
            ErrorInfo,
            ErrorResponse,
        )
        from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
            BaseConnectorBackend,
        )

        prefill_error = ErrorResponse(
            error=ErrorInfo(message="prefill boom", code=500, type="InternalError")
        )
        decode_aborted = {"value": False}

        class _ErrorPrefillHandle:
            def options(self, **kwargs):
                return self

            @property
            def completions(self):
                async def _gen():
                    yield prefill_error

                def remote(request, raw_request_info):
                    return _gen()

                return SimpleNamespace(remote=remote)

        class _ConcurrentBackend(BaseConnectorBackend):
            requires_peer_binding = False
            concurrent_handoff = True

            def prepare_prefill_request(self, *, request, peer):
                return request.model_copy(deep=True)

            def prepare_decode_request(self, *, request, peer, prefill_response):
                return request.model_copy(deep=True)

        server = PDDecodeServer.__new__(PDDecodeServer)
        server._llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-model")
        )
        server._llm_config._kv_connector_backend = _ConcurrentBackend(
            server._llm_config
        )
        server._prefill_handle = _ErrorPrefillHandle()

        async def _hanging_super_completions(self, req, raw_info):
            async def _gen():
                try:
                    # Decode never produces output (waiting on KV that the
                    # failed prefill will never push).
                    await asyncio.sleep(100)
                    yield "never"
                except (asyncio.CancelledError, GeneratorExit):
                    decode_aborted["value"] = True
                    raise

            return _gen()

        request = CompletionRequest(model="test-model", prompt="hi")

        with patch.object(LLMServer, "completions", _hanging_super_completions):
            chunks = [c async for c in server._pd_handle_request(request, None)]

        assert chunks == [prefill_error]
        assert decode_aborted["value"] is True

    @pytest.mark.asyncio
    async def test_prewarm_skipped_for_peer_binding_backend(self):
        """Pre-warm broadcasts a peerless prefill request, which a peer-binding
        connector (e.g. MoRIIO) cannot shape -- so it must be skipped rather
        than crash decode-replica init."""
        from ray.llm._internal.serve.engines.vllm.kv_transfer.base import (
            BaseConnectorBackend,
        )

        class _PeerBindingBackend(BaseConnectorBackend):
            requires_peer_binding = True

            def prepare_prefill_request(self, *, request, peer):
                raise AssertionError("prepare_prefill_request must not be called")

            def prepare_decode_request(self, *, request, peer, prefill_response):
                raise AssertionError("prepare_decode_request must not be called")

        server = PDDecodeServer.__new__(PDDecodeServer)
        server._llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-model"),
            experimental_configs={"_prewarm_prefill_decode": True},
        )
        server._llm_config._kv_connector_backend = _PeerBindingBackend(
            server._llm_config
        )
        # Must return without raising (and without touching prepare_*).
        await server._maybe_prewarm()


class TestBuildPDOpenaiApp:
    """Test suite for build_pd_openai_app function."""

    @pytest.fixture
    def pd_configs(self):
        """Prefill and decode configs with required kv_transfer_config."""
        base_config = {
            "model_loading_config": {
                "model_id": "test-model",
                "model_source": "test-source",
            },
            "engine_kwargs": {
                "kv_transfer_config": {
                    "kv_connector": "NixlConnector",
                    "kv_role": "kv_both",
                },
            },
        }
        prefill = LLMConfig.model_validate(base_config)
        decode = LLMConfig.model_validate(base_config)
        return prefill, decode

    def test_3_tier_graph_structure(self, pd_configs):
        """Test that build_pd_openai_app creates a 3-tier graph:
        ingress -> PDDecodeServer -> PDPrefillServer.
        """
        prefill, decode = pd_configs
        app = build_pd_openai_app({"prefill_config": prefill, "decode_config": decode})

        # The app should have an ingress deployment bound to the decode deployment
        ingress_deployment = app._bound_deployment
        llm_deployments = ingress_deployment.init_kwargs["llm_deployments"]
        # Single model id -> single decode app (P/D shares the same model_id).
        assert len(llm_deployments) == 1
        decode_app = next(iter(llm_deployments.values()))
        decode_deployment = decode_app._bound_deployment

        assert decode_deployment.func_or_class is PDDecodeServer

        # Decode should have a prefill_server in its bind kwargs
        assert "prefill_server" in decode_deployment.init_kwargs

        # The prefill_server should be a PDPrefillServer Application
        prefill_app = decode_deployment.init_kwargs["prefill_server"]
        prefill_deployment = prefill_app._bound_deployment
        assert prefill_deployment.func_or_class is PDPrefillServer

    def test_ingress_deployment_config(self, pd_configs):
        """Test that ingress deployment configs are properly applied."""
        prefill, decode = pd_configs
        app = build_pd_openai_app(
            {
                "prefill_config": prefill,
                "decode_config": decode,
                "ingress_deployment_config": {
                    "num_replicas": 5,
                    "ray_actor_options": {
                        "num_cpus": 8,
                        "memory": 4096,
                    },
                    "max_ongoing_requests": 300,
                },
            }
        )

        ingress_deployment = app._bound_deployment
        assert ingress_deployment._deployment_config.num_replicas == 5
        assert ingress_deployment.ray_actor_options["num_cpus"] == 8
        assert ingress_deployment.ray_actor_options["memory"] == 4096
        assert ingress_deployment._deployment_config.max_ongoing_requests == 300


def _pd_router_llm_config(kv_connector="NixlConnector", kv_aware=True, **kv_transfer):
    return {
        "model_loading_config": {"model_id": "test-model"},
        "engine_kwargs": {
            "kv_transfer_config": {
                "kv_connector": kv_connector,
                "kv_role": "kv_both",
                **kv_transfer,
            }
        },
        "deployment_config": {
            "request_router_config": {
                "request_router_class": "ray.serve.llm.request_router.KVAwareRouter"
            }
        }
        if kv_aware
        else {},
    }


@pytest.fixture
def router_app_cluster(monkeypatch):
    """HAProxy and direct streaming on, which the P/D router app needs."""
    monkeypatch.setattr(pd_builder, "RAY_SERVE_ENABLE_HA_PROXY", True)
    monkeypatch.setattr(pd_builder, "RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING", True)


@pytest.mark.parametrize(
    "router_args,backend_app_name,route_timeout_s",
    [
        ({}, "pd-backend", 600),
        ({"backend_app_name": "pd-qwen", "route_timeout_s": 900}, "pd-qwen", 900),
    ],
)
def test_pd_router_app_backend_and_route_timeout(
    router_app_cluster, router_args, backend_app_name, route_timeout_s
):
    """The P/D router routes to the named backend application. HAProxy waits
    route_timeout_s for its decision, and its replicas drain for as long."""
    llm_config = _pd_router_llm_config()
    app = build_pd_router_app(
        {"prefill_config": llm_config, "decode_config": llm_config, **router_args}
    )

    router = app._bound_deployment
    assert router.init_kwargs["backend_app_name"] == backend_app_name
    assert app._router_route_timeout_s == route_timeout_s
    assert router._deployment_config.graceful_shutdown_timeout_s == route_timeout_s


_MORIIO_FIRST = {
    "kv_connector": "MultiConnector",
    "kv_connector_extra_config": {
        "connectors": [
            {"kv_connector": "MoRIIOConnector"},
            {"kv_connector": "NixlConnector"},
        ]
    },
}


@pytest.mark.parametrize(
    "flag_off,prefill,decode,match",
    [
        ("RAY_SERVE_ENABLE_HA_PROXY", {}, {}, "requires HAProxy"),
        ("RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING", {}, {}, "direct streaming"),
        (None, {"kv_aware": False}, {}, "the prefill config"),
        (None, {}, {"kv_aware": False}, "the decode config"),
        (
            None,
            {"kv_connector": "MoRIIOConnector"},
            {"kv_connector": "MoRIIOConnector"},
            "support MoRIIOConnector",
        ),
        (None, _MORIIO_FIRST, _MORIIO_FIRST, "support MoRIIOConnector"),
    ],
)
def test_pd_router_app_rejects_unsupported_setups(
    router_app_cluster, monkeypatch, flag_off, prefill, decode, match
):
    """The router app doesn't build where it would fail every request, or
    where the backend would run prefill again for every request."""
    if flag_off:
        monkeypatch.setattr(pd_builder, flag_off, False)
    with pytest.raises(ValueError, match=match):
        build_pd_router_app(
            {
                "prefill_config": _pd_router_llm_config(**prefill),
                "decode_config": _pd_router_llm_config(**decode),
            }
        )


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
