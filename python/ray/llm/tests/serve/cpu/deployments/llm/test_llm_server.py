import asyncio
import platform
import sys
import time
from types import SimpleNamespace
from typing import AsyncGenerator, Optional
from unittest.mock import patch

import numpy as np
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from starlette.datastructures import State
from vllm.entrypoints.common.cli_args import make_arg_parser
from vllm.entrypoints.serve.utils.api_utils import with_cancellation
from vllm.utils.argparse_utils import FlexibleArgumentParser
from vllm.v1.engine.exceptions import EngineDeadError

from ray import serve
from ray.llm._internal.serve.core.configs.llm_config import (
    LLMConfig,
    LoraConfig,
    ModelLoadingConfig,
)
from ray.llm._internal.serve.core.configs.openai_api_models import CompletionRequest
from ray.llm._internal.serve.core.protocol import RawRequestInfo
from ray.llm._internal.serve.core.server.llm_server import (
    LLMServer,
    _DisconnectOnCancelMiddleware,
)
from ray.llm._internal.serve.engines.vllm.vllm_engine import (
    VLLMEngine,
    _canonicalize_request_id_header,
)
from ray.llm.tests.serve.mocks.mock_vllm_engine import (
    FakeLoraModelLoader,
    MockVLLMEngine,
)
from ray.llm.tests.serve.utils.testing_utils import LLMResponseValidator


@pytest.fixture
def serve_handle(mock_llm_config, stream_batching_interval_ms=0):
    mock_llm_config.experimental_configs = {
        "stream_batching_interval_ms": stream_batching_interval_ms,
    }

    app = serve.deployment(LLMServer).bind(mock_llm_config, engine_cls=MockVLLMEngine)
    handle = serve.run(app)
    # We set stream=True because the interfaces are async generators regardless
    # of the stream flag on request.
    handle = handle.options(stream=True)
    yield handle
    serve.shutdown()


@pytest.fixture
def multiplexed_serve_handle(mock_llm_config, stream_batching_interval_ms=0):
    mock_llm_config.experimental_configs = {
        "stream_batching_interval_ms": stream_batching_interval_ms,
    }
    # Set minimal lora_config to enable multiplexing but avoid telemetry S3 calls
    mock_llm_config.lora_config = LoraConfig(
        dynamic_lora_loading_path=None,  # No S3 path = no telemetry S3 calls
        download_timeout_s=60,
        max_download_tries=3,
    )

    app = serve.deployment(LLMServer).bind(
        mock_llm_config,
        engine_cls=MockVLLMEngine,
        model_downloader=FakeLoraModelLoader,
    )
    handle = serve.run(app)
    handle = handle.options(stream=True, multiplexed_model_id="test_model_id")
    yield handle
    serve.shutdown()


async def count_tpot_ms_from_stream(stream: AsyncGenerator) -> list[float]:
    all_tpots_in_ms = []
    start = None
    async for _ in stream:
        now = time.perf_counter()
        if start is not None:
            all_tpots_in_ms.append((now - start) * 1e3)
        start = now
    return all_tpots_in_ms


class TestLLMServer:
    @pytest.mark.parametrize("api_type", ["chat", "completion"])
    @pytest.mark.parametrize("stream", [False, True])
    @pytest.mark.parametrize("max_tokens", [5])
    @pytest.mark.parametrize("stream_batching_interval_ms", [0, 10000])
    @pytest.mark.asyncio
    async def test_unified_llm_server(
        self,
        serve_handle,
        mock_llm_config,
        mock_chat_request,
        mock_completion_request,
        api_type: str,
        stream: bool,
        max_tokens: int,
        stream_batching_interval_ms: int,
    ):
        """Unified test for both chat and completion APIs, streaming and non-streaming."""

        # Create request based on API type
        if api_type == "chat":
            request = mock_chat_request
            batched_chunks = serve_handle.chat.remote(request)
        elif api_type == "completion":
            request = mock_completion_request
            batched_chunks = serve_handle.completions.remote(request)

        print(
            f"\n\n_____ {api_type.upper()} ({'STREAMING' if stream else 'NON-STREAMING'}) max_tokens={max_tokens} batching_interval_ms={stream_batching_interval_ms} _____\n\n"
        )

        if stream:
            # Collect responses from the stream
            chunks = []
            async for batch in batched_chunks:
                chunks.extend(batch)

            # Check that we got responses
            assert len(chunks) > 0

            # Validate streaming response
            LLMResponseValidator.validate_streaming_chunks(chunks, api_type, max_tokens)
        else:
            # Collect non-streaming response
            chunks = []
            async for batch in batched_chunks:
                chunks.append(batch)

            # Check that we got one response
            assert len(chunks) == 1

            # Validate non-streaming response
            LLMResponseValidator.validate_non_streaming_response(
                chunks[0], api_type, max_tokens
            )

    @pytest.mark.parametrize("dimensions", [None, 512])
    @pytest.mark.asyncio
    async def test_embedding_llm_server(
        self,
        serve_handle,
        mock_llm_config,
        mock_embedding_request,
        dimensions: Optional[int],
    ):
        """Test embedding API from LLMServer perspective."""

        # Create embedding request
        request = mock_embedding_request

        print(f"\n\n_____ EMBEDDING SERVER dimensions={dimensions} _____\n\n")

        # Get the response
        batched_chunks = serve_handle.embeddings.remote(request)

        # Collect responses (should be just one)
        chunks = []
        async for batch in batched_chunks:
            chunks.append(batch)

        # Check that we got one response
        assert len(chunks) == 1

        # Validate embedding response
        LLMResponseValidator.validate_embedding_response(chunks[0], dimensions)

    @pytest.mark.parametrize("stream", [False, True])
    @pytest.mark.parametrize("temperature", [0.0])
    @pytest.mark.parametrize("language", ["en", "hi"])
    @pytest.mark.asyncio
    async def test_transcription_llm_server(
        self,
        serve_handle,
        mock_llm_config,
        mock_transcription_request,
        stream: bool,
        temperature: float,
        language: Optional[str],
    ):
        """Test transcription API from LLMServer perspective."""

        # Create transcription request
        request = mock_transcription_request

        print(
            f"\n\n_____ TRANSCRIPTION SERVER ({'STREAMING' if stream else 'NON-STREAMING'}) language={language} temperature={temperature} _____\n\n"
        )

        # Get the response
        batched_chunks = serve_handle.transcriptions.remote(request)

        if stream:
            # Collect streaming responses
            chunks = []
            async for batch in batched_chunks:
                if isinstance(batch, list):
                    chunks.extend(batch)
                else:
                    chunks.append(batch)

            # Check that we got responses
            assert len(chunks) > 0

            # Validate streaming response
            LLMResponseValidator.validate_transcription_response(
                chunks, temperature, language
            )
        else:
            # Collect non-streaming response
            chunks = []
            async for batch in batched_chunks:
                chunks.append(batch)

            # Check that we got one response
            assert len(chunks) == 1

            # Validate non-streaming response
            LLMResponseValidator.validate_transcription_response(
                chunks[0], temperature, language
            )

    @pytest.mark.asyncio
    async def test_score_llm_server(
        self,
        serve_handle,
        mock_llm_config,
        mock_score_request,
    ):
        """Test score API from LLMServer perspective."""

        # Create score request
        request = mock_score_request

        print("\n\n_____ SCORE SERVER _____\n\n")

        # Get the response
        batched_chunks = serve_handle.score.remote(request)

        # Collect responses (should be just one)
        chunks = []
        async for batch in batched_chunks:
            chunks.append(batch)

        # Check that we got one response
        assert len(chunks) == 1

        # Validate score response
        LLMResponseValidator.validate_score_response(chunks[0])

    @pytest.mark.parametrize("return_token_strs", [False, True])
    @pytest.mark.asyncio
    async def test_tokenize_llm_server(
        self,
        serve_handle,
        mock_llm_config,
        mock_tokenize_request,
        return_token_strs: bool,
    ):
        """Test tokenize API from LLMServer perspective."""

        # Create tokenize request
        request = mock_tokenize_request

        print(
            f"\n\n_____ TOKENIZE SERVER return_token_strs={return_token_strs} _____\n\n"
        )

        # Get the response
        batched_chunks = serve_handle.tokenize.remote(request)

        # Collect responses (should be just one)
        chunks = []
        async for batch in batched_chunks:
            chunks.append(batch)

        # Check that we got one response
        assert len(chunks) == 1

        # Validate tokenize response
        LLMResponseValidator.validate_tokenize_response(
            chunks[0],
            expected_prompt="Hello, world!",
            return_token_strs=return_token_strs,
        )

    @pytest.mark.asyncio
    async def test_detokenize_llm_server(
        self,
        serve_handle,
        mock_llm_config,
        mock_detokenize_request,
    ):
        """Test detokenize API from LLMServer perspective."""

        # Create detokenize request
        request = mock_detokenize_request

        print("\n\n_____ DETOKENIZE SERVER _____\n\n")

        # Get the response
        batched_chunks = serve_handle.detokenize.remote(request)

        # Collect responses (should be just one)
        chunks = []
        async for batch in batched_chunks:
            chunks.append(batch)

        # Check that we got one response
        assert len(chunks) == 1

        # Validate detokenize response
        LLMResponseValidator.validate_detokenize_response(
            chunks[0],
            expected_text="Hello",  # [72, 101, 108, 108, 111] = "Hello"
        )

    @pytest.mark.asyncio
    async def test_check_health(self, mock_llm_config):
        """Test health check functionality."""

        # Mock the engine's check_health method
        class LocalMockEngine(MockVLLMEngine):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.check_health_called = False

            async def check_health(self):
                self.check_health_called = True

        # Create a server with a mocked engine
        server = LLMServer.sync_init(mock_llm_config, engine_cls=LocalMockEngine)
        await server.start()

        # Perform the health check, no exceptions should be raised
        await server.check_health()

        # Check that the health check method was called
        assert server.engine.check_health_called

    @pytest.mark.asyncio
    async def test_reset_prefix_cache(self, mock_llm_config):
        """Test reset prefix cache functionality."""

        # Mock the engine's reset_prefix_cache method
        class LocalMockEngine(MockVLLMEngine):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.reset_prefix_cache_called = False

            async def reset_prefix_cache(self):
                self.reset_prefix_cache_called = True

        # Create a server with a mocked engine
        server = LLMServer.sync_init(mock_llm_config, engine_cls=LocalMockEngine)
        await server.start()

        # Reset prefix cache, no exceptions should be raised
        await server.reset_prefix_cache()

        # Check that the reset prefix cache method was called
        assert server.engine.reset_prefix_cache_called

    @pytest.mark.asyncio
    async def test_start_profile(self, mock_llm_config):
        """Test start profile functionality."""

        # Mock the engine's start_profile method
        class LocalMockEngine(MockVLLMEngine):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.start_profile_called = False

            async def start_profile(self):
                self.start_profile_called = True

        # Create a server with a mocked engine
        server = LLMServer.sync_init(mock_llm_config, engine_cls=LocalMockEngine)
        await server.start()

        # Start profile, no exceptions should be raised
        await server.start_profile()

        # Check that the start profile method was called
        assert server.engine.start_profile_called

    @pytest.mark.asyncio
    async def test_stop_profile(self, mock_llm_config):
        """Test stop profile functionality."""

        # Mock the engine's stop_profile method
        class LocalMockEngine(MockVLLMEngine):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.stop_profile_called = False

            async def stop_profile(self):
                self.stop_profile_called = True

        # Create a server with a mocked engine
        server = LLMServer.sync_init(mock_llm_config, engine_cls=LocalMockEngine)
        await server.start()

        # Stop profile, no exceptions should be raised
        await server.stop_profile()

        # Check that the stop profile method was called
        assert server.engine.stop_profile_called

    @pytest.mark.asyncio
    async def test_llm_config_property(self, mock_llm_config):
        """Test the llm_config property."""
        server = LLMServer.sync_init(mock_llm_config, engine_cls=MockVLLMEngine)
        await server.start()
        llm_config = await server.llm_config()
        assert isinstance(llm_config, type(mock_llm_config))

    @pytest.mark.parametrize("stream", [False])
    @pytest.mark.parametrize("max_tokens", [5])
    @pytest.mark.asyncio
    async def test_request_id_handling(
        self,
        serve_handle,
        mock_llm_config,
        mock_chat_request,
        stream: bool,
        max_tokens: int,
    ):
        """Test that the request id is handled correctly."""

        # Create a chat completion request
        # We should patch get_server_request_id to return a test_request_id
        serve.context._serve_request_context.set(
            serve.context._RequestContext(**{"request_id": "test_request_id"})
        )
        # Get the response
        chunks = []
        async for chunk in serve_handle.chat.remote(mock_chat_request):
            chunks.append(chunk)

        assert len(chunks) == 1
        assert chunks[0].id == "test_request_id"

    @pytest.mark.parametrize("api_type", ["chat", "completion"])
    @pytest.mark.parametrize("stream", [False, True])
    @pytest.mark.parametrize("max_tokens", [5])
    @pytest.mark.parametrize("stream_batching_interval_ms", [0, 10000])
    @pytest.mark.asyncio
    async def test_multiplexed_request_handling(
        self,
        multiplexed_serve_handle,
        mock_chat_request,
        mock_completion_request,
        api_type: str,
        stream: bool,
        max_tokens: int,
        stream_batching_interval_ms: int,
    ):
        """Unified test for multiplexed (LoRA) requests - both chat and completion APIs, streaming and non-streaming."""

        # Create request based on API type and set model ID for multiplexing
        if api_type == "chat":
            request = mock_chat_request
            batched_chunks = multiplexed_serve_handle.chat.remote(request)
        elif api_type == "completion":
            request = mock_completion_request
            batched_chunks = multiplexed_serve_handle.completions.remote(request)

        request.model = "test_model_id"
        print(
            f"\n\n_____ MULTIPLEXED {api_type.upper()} ({'STREAMING' if stream else 'NON-STREAMING'}) max_tokens={max_tokens} batching_interval_ms={stream_batching_interval_ms} _____\n\n"
        )

        if stream:
            # Collect responses from the stream
            chunks = []
            async for batch in batched_chunks:
                if isinstance(batch, list):
                    chunks.extend(batch)
                else:
                    chunks.append(batch)

            # Check that we got responses
            assert len(chunks) > 0

            # Validate streaming response with LoRA model ID
            LLMResponseValidator.validate_streaming_chunks(
                chunks, api_type, max_tokens, lora_model_id=request.model
            )
        else:
            # Collect non-streaming response
            chunks = []
            async for batch in batched_chunks:
                if isinstance(batch, list):
                    chunks.extend(batch)
                else:
                    chunks.append(batch)

            # Check that we got one response
            assert len(chunks) == 1

            # Validate non-streaming response with LoRA model ID
            LLMResponseValidator.validate_non_streaming_response(
                chunks[0], api_type, max_tokens, lora_model_id=request.model
            )

    @pytest.mark.asyncio
    async def test_push_telemetry(self, mock_llm_config):
        """Test that the telemetry push is called properly."""
        with patch(
            "ray.llm._internal.serve.core.server.llm_server.push_telemetry_report_for_all_models"
        ) as mock_push_telemetry:
            server = LLMServer.sync_init(mock_llm_config, engine_cls=MockVLLMEngine)
            await server.start()
            mock_push_telemetry.assert_called_once()

    @pytest.mark.skipif(
        platform.machine().lower() in ("aarch64", "arm64"),
        reason="TPOT jitter comparison is unreliable on ARM CI workers.",
    )
    @pytest.mark.parametrize("api_type", ["chat", "completions"])
    @pytest.mark.parametrize("stream", [True])
    @pytest.mark.parametrize("max_tokens", [64])
    @pytest.mark.parametrize("concurrency", [1, 16])
    @pytest.mark.parametrize("stream_batching_interval_ms", [0])
    @pytest.mark.asyncio
    async def test_stable_streaming_tpot(
        self,
        serve_handle,
        mock_llm_config,
        mock_chat_request,
        mock_completion_request,
        api_type: str,
        stream: bool,
        max_tokens: int,
        concurrency: int,
        stream_batching_interval_ms: int,
    ):
        """Test that the streaming TPOT is stable when batching is disabled."""

        # Create request based on API type
        if api_type == "chat":
            request = mock_chat_request
        elif api_type == "completions":
            request = mock_completion_request
        batched_chunks: list[AsyncGenerator] = [
            getattr(serve_handle, api_type).remote(request) for _ in range(concurrency)
        ]

        print(
            f"\n\n_____ {api_type.upper()} ({'STREAMING' if stream else 'NON-STREAMING'}) max_tokens={max_tokens} batching_interval_ms={stream_batching_interval_ms} _____\n\n"
        )

        # Collect responses from llm_server
        tpots_ms = await asyncio.gather(
            *[
                count_tpot_ms_from_stream(server_stream)
                for server_stream in batched_chunks
            ]
        )
        mean_llm_server = np.mean(tpots_ms)
        std_var_llm_server = np.std(tpots_ms)

        # Run same request with vllm engine
        vllm_engine = MockVLLMEngine(llm_config=mock_llm_config)
        await vllm_engine.start()
        engine_streams: list[AsyncGenerator] = [
            getattr(vllm_engine, api_type)(request) for _ in range(concurrency)
        ]
        tpots_ms_engine = await asyncio.gather(
            *[
                count_tpot_ms_from_stream(engine_stream)
                for engine_stream in engine_streams
            ]
        )
        mean_engine = np.mean(tpots_ms_engine)
        std_var_engine = np.std(tpots_ms_engine)

        assert np.isclose(
            mean_llm_server, mean_engine, rtol=0.1
        ), f"{mean_llm_server=}, {mean_engine=}"
        assert np.isclose(
            std_var_llm_server, std_var_engine, atol=1.0
        ), f"{std_var_llm_server=}, {std_var_engine=}"


class TestGetDeploymentOptions:
    def test_placement_group_config(self):
        """Test that placement_group_config is correctly parsed."""

        # Test the default resource bundle
        llm_config = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            engine_kwargs=dict(tensor_parallel_size=3, pipeline_parallel_size=2),
        )
        serve_options = LLMServer.get_deployment_options(llm_config)

        assert serve_options["placement_group_bundles"] == [{"CPU": 1, "GPU": 1}] + [
            {"GPU": 1} for _ in range(5)
        ]

        # Test the custom placement group config
        # Note: The first bundle gets merged with replica actor resources (CPU: 1, GPU: 0)
        llm_config = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            engine_kwargs=dict(tensor_parallel_size=3, pipeline_parallel_size=2),
            placement_group_config={
                "bundles": [{"CPU": 1, "XPU": 1}] + [{"XPU": 1}] * 5,
                "strategy": "PACK",
            },
        )
        serve_options = LLMServer.get_deployment_options(llm_config)
        # First bundle has replica actor resources merged in (CPU: 1 from config + 1 from replica = 2)
        # Bundles are validated via PlacementGroupConfig: unset CPU/GPU are omitted from the output due to exclude_unset=True.
        assert serve_options["placement_group_bundles"] == [
            {"CPU": 2.0, "GPU": 0, "XPU": 1}
        ] + [{"XPU": 1} for _ in range(5)]
        assert serve_options["placement_group_strategy"] == "PACK"

    def test_get_serve_options_with_accelerator_type(self):
        """Test that get_serve_options returns the correct options when accelerator_type is set."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            accelerator_type="A100-40G",
            deployment_config={
                "autoscaling_config": {
                    "min_replicas": 0,
                    "initial_replicas": 1,
                    "max_replicas": 10,
                },
            },
            runtime_env={"env_vars": {"FOO": "bar"}},
        )

        serve_options = LLMServer.get_deployment_options(llm_config)

        # Test the core functionality without being strict about Ray's automatic runtime env additions
        assert serve_options["autoscaling_config"] == {
            "min_replicas": 0,
            "initial_replicas": 1,
            "max_replicas": 10,
        }
        assert serve_options["placement_group_bundles"] == [
            {"CPU": 1, "GPU": 1, "accelerator_type:A100-40G": 0.001},
        ]
        # Default strategy is PACK (cross-node allowed by default)
        assert serve_options["placement_group_strategy"] == "PACK"

        # Check that our custom env vars are present
        assert (
            serve_options["ray_actor_options"]["runtime_env"]["env_vars"]["FOO"]
            == "bar"
        )
        env_vars = serve_options["ray_actor_options"]["runtime_env"]["env_vars"]
        assert env_vars["RAY_SERVE_RUN_USER_CODE_IN_SEPARATE_THREAD"] == "0"
        assert env_vars["RAY_SERVE_RUN_ROUTER_IN_SEPARATE_LOOP"] == "0"
        assert (
            "worker_process_setup_hook"
            in serve_options["ray_actor_options"]["runtime_env"]
        )

    def test_get_serve_options_without_accelerator_type(self):
        """Test that get_serve_options returns the correct options when accelerator_type is not set."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            deployment_config={
                "autoscaling_config": {
                    "min_replicas": 0,
                    "initial_replicas": 1,
                    "max_replicas": 10,
                },
            },
            runtime_env={"env_vars": {"FOO": "bar"}},
        )
        serve_options = LLMServer.get_deployment_options(llm_config)

        # Test the core functionality without being strict about Ray's automatic runtime env additions
        assert serve_options["autoscaling_config"] == {
            "min_replicas": 0,
            "initial_replicas": 1,
            "max_replicas": 10,
        }
        assert serve_options["placement_group_bundles"] == [{"CPU": 1, "GPU": 1}]
        # Default strategy is PACK (cross-node allowed by default)
        assert serve_options["placement_group_strategy"] == "PACK"

        # Check that our custom env vars are present
        assert (
            serve_options["ray_actor_options"]["runtime_env"]["env_vars"]["FOO"]
            == "bar"
        )
        env_vars = serve_options["ray_actor_options"]["runtime_env"]["env_vars"]
        assert env_vars["RAY_SERVE_RUN_USER_CODE_IN_SEPARATE_THREAD"] == "0"
        assert env_vars["RAY_SERVE_RUN_ROUTER_IN_SEPARATE_LOOP"] == "0"
        assert (
            "worker_process_setup_hook"
            in serve_options["ray_actor_options"]["runtime_env"]
        )

    def test_serve_llm_replica_loop_env_overrides_are_respected(self):
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            runtime_env={
                "env_vars": {
                    "RAY_SERVE_RUN_USER_CODE_IN_SEPARATE_THREAD": "1",
                    "RAY_SERVE_RUN_ROUTER_IN_SEPARATE_LOOP": "1",
                }
            },
        )

        env_vars = LLMServer.get_deployment_options(llm_config)["ray_actor_options"][
            "runtime_env"
        ]["env_vars"]
        assert env_vars["RAY_SERVE_RUN_USER_CODE_IN_SEPARATE_THREAD"] == "1"
        assert env_vars["RAY_SERVE_RUN_ROUTER_IN_SEPARATE_LOOP"] == "1"

    def test_deferred_placement_group_for_tpu_topology(self):
        """Test that Serve skips PG creation when deferred placement group is required."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
            accelerator_type="TPU-V6E",
            accelerator_config={"kind": "tpu", "topology": "4x4"},
            llm_engine="vLLM",
        )

        serve_options = LLMServer.get_deployment_options(llm_config)

        assert "placement_group_bundles" not in serve_options
        assert "placement_group_strategy" not in serve_options


class TestCanonicalizeRequestIdHeader:
    """Unit tests for the X-Request-Id header canonicalization helper."""

    def test_uncanonical_variants_dropped(self):
        """Any case/separator variant of the header is dropped and replaced by a
        single canonical ``x-request-id`` equal to ``request.request_id``."""
        request = SimpleNamespace(request_id="canonical-id")
        raw = RawRequestInfo(
            headers={
                "X-Request-ID": "stale-upper",
                "x_request_id": "stale-underscore",
                "content-type": "application/json",
            }
        )
        out = _canonicalize_request_id_header(request, raw)

        rid_keys = [
            k for k in out.headers if k.replace("_", "-").lower() == "x-request-id"
        ]
        assert rid_keys == ["x-request-id"], rid_keys
        assert out.headers["x-request-id"] == "canonical-id"
        # Unrelated headers are preserved.
        assert out.headers["content-type"] == "application/json"

    def test_noop_when_request_id_unset(self):
        """With no request_id the helper is a no-op (returns the same object)."""
        raw = RawRequestInfo(headers={"x-request-id": "keep"})
        assert (
            _canonicalize_request_id_header(SimpleNamespace(request_id=None), raw)
            is raw
        )


class TestMaybeAddRequestId:
    """``_maybe_add_request_id_to_request`` fills the Serve request id for a
    defaulted request_id but never clobbers one the caller set explicitly."""

    def _set_ctx(self, request_id):
        serve.context._serve_request_context.set(
            serve.context._RequestContext(request_id=request_id)
        )

    @pytest.mark.asyncio
    async def test_defaulted_request_id_is_overwritten_with_serve_id(self):
        server = LLMServer.__new__(LLMServer)
        req = CompletionRequest(model="m", prompt="hi")  # request_id defaulted
        assert "request_id" not in req.model_fields_set
        self._set_ctx("serve-ctx-id")
        try:
            await server._maybe_add_request_id_to_request(req)
        finally:
            serve.context._serve_request_context.set(serve.context._RequestContext())
        assert req.request_id == "serve-ctx-id"

    @pytest.mark.asyncio
    async def test_explicit_request_id_is_preserved(self):
        server = LLMServer.__new__(LLMServer)
        req = CompletionRequest(model="m", prompt="hi", request_id="caller-set-id")
        assert "request_id" in req.model_fields_set
        self._set_ctx("serve-ctx-id")
        try:
            await server._maybe_add_request_id_to_request(req)
        finally:
            serve.context._serve_request_context.set(serve.context._RequestContext())
        # Caller's id wins; the Serve context id does not clobber it.
        assert req.request_id == "caller-set-id"

    @pytest.mark.asyncio
    async def test_request_without_request_id_field_is_skipped(self):
        """Request types without a request_id field (e.g. tokenize/detokenize)
        must be handled gracefully, not raise."""
        from pydantic import BaseModel

        class _NoRequestId(BaseModel):
            pass

        server = LLMServer.__new__(LLMServer)
        req = _NoRequestId()
        self._set_ctx("serve-ctx-id")
        try:
            await server._maybe_add_request_id_to_request(req)
        finally:
            serve.context._serve_request_context.set(serve.context._RequestContext())
        assert not hasattr(req, "request_id")


class TestBuildAsgiApp:
    """``VLLMEngine.build_asgi_app`` must produce an app vLLM's error handlers work on."""

    @pytest.mark.asyncio
    async def test_engine_error_reaches_the_client(self):
        """A dead engine reports vLLM's error, not the handler's own AttributeError.

        vLLM's engine error handler reads ``app.state.server``, which neither
        ``build_app`` nor ``init_app_state`` sets.
        """
        # Building the parser resolves VllmConfig's defaults, which infer the device
        # type. A GPU-less CI node has no vLLM platform, so pin one; this app is never
        # served and no engine is started.
        from vllm.platforms import current_platform

        if not current_platform.device_type:
            current_platform.device_type = "cpu"

        vllm_args = make_arg_parser(FlexibleArgumentParser()).parse_args([])
        engine = VLLMEngine.__new__(VLLMEngine)
        engine._vllm_args = vllm_args
        engine._engine_client = SimpleNamespace(model_config=None)
        engine._token_receiver = None
        engine._app_state = State()

        app = await engine.build_asgi_app()
        app.state.args = vllm_args
        app.state.engine_client = SimpleNamespace(
            errored=True, is_running=False, should_keep_api_server_alive=False
        )

        @app.get("/engine_dead")
        async def engine_dead():
            raise EngineDeadError()

        response = TestClient(app, raise_server_exceptions=False).get("/engine_dead")

        assert response.status_code == 500
        assert response.json()["error"]["message"] == EngineDeadError.CLIENT_MESSAGE

    @pytest.mark.asyncio
    async def test_orchestrator_only_fields(self):
        """The engine's own routes reject the fields from a client, and the
        prompt tokens a KV-aware router staged are still forwarded."""
        from vllm.platforms import current_platform

        from ray.llm._internal.serve.routing_policies.kv_aware import token_channel
        from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
            KV_TOKEN_KEY_HEADER,
        )

        if not current_platform.device_type:
            current_platform.device_type = "cpu"

        served = []

        class Serving:
            async def create_completion(self, request, raw_request):
                served.append(request)

                async def stream():
                    yield "data: [DONE]\n\n"

                return stream()

        engine = VLLMEngine.__new__(VLLMEngine)
        engine._vllm_args = make_arg_parser(FlexibleArgumentParser()).parse_args([])
        engine._engine_client = SimpleNamespace(model_config=None)
        engine._token_receiver = object()
        engine._prompt_token_store = token_channel.TokenStore()
        engine._app_state = State({"openai_serving_completion": Serving()})
        server = LLMServer.__new__(LLMServer)
        server._llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-model")
        )
        server.engine = engine

        app = await server.__serve_build_asgi_app__()
        app.state.args = engine._vllm_args
        client = TestClient(app)

        for path, body in (
            ("/v1/chat/completions", {"messages": [{"role": "user", "content": "hi"}]}),
            ("/v1/completions", {"prompt": "hi"}),
            ("/v1/responses", {"input": "hi"}),
            (
                "/v1/messages",
                {"max_tokens": 1, "messages": [{"role": "user", "content": "hi"}]},
            ),
        ):
            for field in ("kv_transfer_params", "ec_transfer_params"):
                response = client.post(
                    path,
                    json={"model": "test-model", **body, field: {"remote_port": 1}},
                )
                assert response.status_code == 400, (path, response.text)
                assert field in response.json()["error"]["message"]
        assert served == []

        engine._prompt_token_store.put(
            "token-key", payload=token_channel.encode_prompt_token_ids([1, 2, 3])
        )
        response = client.post(
            "/v1/completions",
            json={"model": "test-model", "prompt": "hi", "kv_transfer_params": None},
            headers={KV_TOKEN_KEY_HEADER: "token-key"},
        )
        assert response.status_code == 200, response.text
        assert served[0].kv_transfer_params == {"prompt_token_ids": [1, 2, 3]}


class TestDisconnectOnCancelMiddleware:
    @pytest.mark.asyncio
    async def test_cancel_aborts_with_cancellation_handler(self):
        """Cancelling the request task cancels the handler inside vLLM's `with_cancellation`."""
        handler_started = asyncio.Event()
        handler_cancelled = asyncio.Event()

        app = FastAPI()
        app.add_middleware(_DisconnectOnCancelMiddleware)

        @app.post("/generate")
        @with_cancellation
        async def generate(raw_request: Request):
            handler_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                handler_cancelled.set()
                raise

        body_sent = False

        async def receive():
            nonlocal body_sent
            if not body_sent:
                body_sent = True
                return {"type": "http.request", "body": b"", "more_body": False}
            # Serve consumes the client's disconnect message itself.
            await asyncio.Event().wait()

        sent = []

        async def send(message):
            sent.append(message)

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/generate",
            "raw_path": b"/generate",
            "root_path": "",
            "query_string": b"",
            "headers": [],
            "server": ("127.0.0.1", 8000),
            "client": ("127.0.0.1", 12345),
        }
        request_task = asyncio.create_task(app(scope, receive, send))
        await asyncio.wait_for(handler_started.wait(), timeout=5)

        request_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request_task

        assert handler_cancelled.is_set()
        assert sent == []


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
