import asyncio
import contextlib
import copy
import functools
import inspect
import os
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    Dict,
    List,
    Optional,
    Type,
    TypeVar,
    Union,
)

from fastapi import HTTPException
from fastapi.routing import APIRoute
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

import ray
from ray import serve
from ray._common.usage.usage_lib import TagKey, record_extra_usage_tag
from ray._common.utils import import_attr
from ray.llm._internal.serve.constants import (
    ENABLE_WORKER_PROCESS_SETUP_HOOK,
    ENGINE_START_TIMEOUT_S,
    MODEL_RESPONSE_BATCH_TIMEOUT_MS,
    RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING,
    RAYLLM_VLLM_ENGINE_CLS_ENV,
    get_llm_serve_runtime_env,
)
from ray.llm._internal.serve.core.configs.llm_config import (
    DiskMultiplexConfig,
    LLMConfig,
)
from ray.llm._internal.serve.core.configs.openai_api_models import (
    ModelCard,
    OpenAIHTTPException,
    to_model_metadata,
)
from ray.llm._internal.serve.core.engine.protocol import LLMEngine
from ray.llm._internal.serve.core.ingress.middleware import (
    check_no_orchestrator_only_fields,
)
from ray.llm._internal.serve.core.protocol import LLMServerProtocol, RawRequestInfo
from ray.llm._internal.serve.observability.logging import get_logger
from ray.llm._internal.serve.observability.usage_telemetry.usage import (
    push_telemetry_report_for_all_models,
)
from ray.llm._internal.serve.utils.batcher import Batcher
from ray.llm._internal.serve.utils.lora_serve_utils import (
    LoraModelLoader,
)
from ray.llm._internal.serve.utils.server_utils import (
    get_response_for_error,
    get_serve_request_id,
)

if TYPE_CHECKING:
    from ray.llm._internal.serve.core.configs.openai_api_models import (
        ChatCompletionRequest,
        ChatCompletionResponse,
        CompletionRequest,
        CompletionResponse,
        DetokenizeRequest,
        DetokenizeResponse,
        EmbeddingRequest,
        EmbeddingResponse,
        ErrorResponse,
        ScoreRequest,
        ScoreResponse,
        TokenizeRequest,
        TokenizeResponse,
        TranscriptionRequest,
        TranscriptionResponse,
    )

logger = get_logger(__name__)
T = TypeVar("T")

# Time a cancelled request has to unwind after the ASGI disconnect before it's cancelled.
_DISCONNECT_UNWIND_TIMEOUT_S = 5.0


class _DisconnectOnCancelMiddleware:
    """Deliver a cancelled request to the native engine app as an ASGI disconnect.

    Serve cancels the request task on client disconnect or request timeout. vLLM's
    `with_cancellation` leaks its handler task when cancelled from outside, so the engine
    keeps generating. vLLM aborts the engine request when it receives `http.disconnect`.
    Remove once https://github.com/vllm-project/vllm/pull/55790 ships in the pinned vLLM.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        disconnected = asyncio.Event()

        async def receive_or_disconnect() -> Message:
            receive_task = asyncio.ensure_future(receive())
            disconnect_task = asyncio.ensure_future(disconnected.wait())
            try:
                done, _ = await asyncio.wait(
                    [receive_task, disconnect_task],
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                receive_task.cancel()
                disconnect_task.cancel()
            if receive_task in done:
                return receive_task.result()
            return {"type": "http.disconnect"}

        async def send_until_disconnect(message: Message) -> None:
            # Serve already responded to the client when it cancelled the request.
            if not disconnected.is_set():
                await send(message)

        app_task = asyncio.create_task(
            self.app(scope, receive_or_disconnect, send_until_disconnect)
        )
        try:
            await asyncio.shield(app_task)
        except asyncio.CancelledError:
            disconnected.set()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(app_task, timeout=_DISCONNECT_UNWIND_TIMEOUT_S)
            raise


class _ResolveLoRAMiddleware:
    """Resolve a requested LoRA before the native engine handles HTTP."""

    def __init__(self, app: ASGIApp, *, server: "LLMServer") -> None:
        self.app = app
        self._server = server

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and serve.get_multiplexed_model_id():
            try:
                await self._server._maybe_resolve_lora_from_multiplex()
            except HTTPException as exc:
                # User middleware runs outside Starlette's ExceptionMiddleware.
                error = get_response_for_error(exc, get_serve_request_id())
                response = JSONResponse(
                    error.model_dump(), status_code=exc.status_code, headers=exc.headers
                )
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)


def _add_middleware_to_built_app(app, middleware_cls, **options) -> None:
    """Add a middleware to an app that already built its middleware stack.

    vLLM's `build_app` eagerly builds the app stack, so calling `add_middleware` afterward fails.
    Clearing the cached stack lets Starlette rebuild it lazily with the new middleware, while keeping
    `app` as a FastAPI app so subclasses can still add routes.
    """
    app.middleware_stack = None
    app.add_middleware(middleware_cls, **options)


async def _openai_http_exception_response(
    request: Request, exc: OpenAIHTTPException
) -> JSONResponse:
    error = get_response_for_error(exc, get_serve_request_id())
    return JSONResponse(error.model_dump(), status_code=exc.status_code)


def _reject_orchestrator_only_fields(app) -> None:
    """Make the engine's own routes reject orchestrator-only fields from clients.

    The engine parses these requests itself, so each endpoint is wrapped to
    check the request it's about to be called with.
    """
    # This relies on FastAPI internals: that vLLM registers its routes directly
    # on the app, and that FastAPI calls `route.dependant.call` on each request.
    # Neither holds on newer FastAPI (the guard has no effect on 0.168), which
    # vLLM's `fastapi<0.137` pin excludes for now. Recheck when that pin moves:
    # `TestBuildAsgiApp.test_orchestrator_only_fields` fails if this stops working.

    def guard(endpoint):
        @functools.wraps(endpoint)
        async def guarded(**kwargs):
            for value in kwargs.values():
                check_no_orchestrator_only_fields(value)
            return await endpoint(**kwargs)

        return guarded

    for route in app.routes:
        if (
            isinstance(route, APIRoute)
            and route.body_field is not None
            and inspect.iscoroutinefunction(route.dependant.call)
        ):
            route.dependant.call = guard(route.dependant.call)
    app.add_exception_handler(OpenAIHTTPException, _openai_http_exception_response)


def _merge_replica_actor_and_child_actor_bundles(
    child_actor_bundles: List[Dict[str, float]],
    replica_actor_bundle: Dict[str, float],
) -> List[Dict[str, float]]:
    """Sum up the bundles from replica actor bundles with the first bundle from child actor bundles.

    This is because the replica actor will use the first bundle in the list, and we want to collocate the replica actor with the child actor.
    So we need to group them together.

    So for example:
    child_actor_bundles = [{"GPU": 1, "CPU": 1}, {"GPU": 1, "CPU": 1}]
    replica_actor_bundle = {"GPU": 0, "CPU": 1, "memory": 100}
    return [{"GPU": 1, "CPU": 2, "memory": 100}, {"GPU": 1, "CPU": 1}]
    """

    if not child_actor_bundles:
        return [copy.copy(replica_actor_bundle)]

    if not replica_actor_bundle:
        return [copy.copy(bundle) for bundle in child_actor_bundles]

    original_first_bundle = child_actor_bundles[0]
    bundle_key_set = set(original_first_bundle.keys()) | set(
        replica_actor_bundle.keys()
    )

    merged_first_bundle = {
        key: original_first_bundle.get(key, 0) + replica_actor_bundle.get(key, 0)
        for key in bundle_key_set
    }

    return [merged_first_bundle] + [
        copy.copy(bundle) for bundle in child_actor_bundles[1:]
    ]


def _add_openai_models_retrieve_route(app, llm_config: LLMConfig) -> None:
    """Mount GET /v1/models/{id} on a native engine ASGI app.

    Native engine apps (vLLM, SGLang) expose only GET /v1/models (list). Direct
    streaming clients call openai_client.models.retrieve(...) like the
    OpenAiIngress path, so add the single-model retrieve route here.
    """
    model_id = llm_config.model_id
    model_card = to_model_metadata(model_id, llm_config)

    @app.get("/v1/models/{model:path}", response_model=ModelCard)
    async def _get_model(model: str):
        if model != model_id:
            raise HTTPException(status_code=404, detail=f"Unknown model: {model}")
        return model_card


class LLMServer(LLMServerProtocol):
    """This is a shim layer to decouple the LLM engine from the ingress
    deployment.

    It has a very similar API as the engine. Almost all of the abstractions are
    implemented by the engine. This class just a little bit more logic on top:

    1. Logic for serve multiplexing (e.g. LoRA loading).
    2. Request id handing from serve context.
    3. Batching in case of streaming (only for chat and completions).
    4. Telemetry reporting.

    Usage Patterns:

    1. Basic pattern (for testing):
        server = LLMServer.sync_init(llm_config)  # Sync constructor, unstarted
        await server.start()  # Must explicitly start

    2. Async context (default, used by Ray Serve):
        server = await LLMServer(llm_config)  # Async constructor, fully started

    3. Ray Serve deployment:
        # Ray Serve calls the async constructor directly
        deployment = serve.deployment(LLMServer).bind(llm_config)
    """

    _default_engine_cls = None

    async def __init__(
        self,
        llm_config: LLMConfig,
        *,
        engine_cls: Optional[Type[LLMEngine]] = None,
        model_downloader: Optional[Type[LoraModelLoader]] = None,
    ):
        """Asynchronous constructor that returns a fully started instance.

        This is the default constructor used by Ray Serve deployments.

        Args:
            llm_config: LLMConfig for the model.
            engine_cls: Dependency injection for the vllm engine class.
                Defaults to `VLLMEngine`.
            model_downloader: Dependency injection for the model downloader.
                Defaults to `LoraModelLoader`.
        """
        super().__init__()
        self._init_shared(llm_config, engine_cls, model_downloader)
        await self.start()

    def _init_shared(
        self,
        llm_config: LLMConfig,
        engine_cls: Optional[Type[LLMEngine]] = None,
        model_downloader: Optional[Type[LoraModelLoader]] = None,
    ):
        """Shared initialization logic between constructors."""
        self._llm_config = llm_config
        self._engine_cls = engine_cls or self._get_default_engine_class()
        self.engine: Optional[LLMEngine] = None
        self._init_multiplex_loader(model_downloader)

    @classmethod
    def sync_init(
        cls,
        llm_config: LLMConfig,
        *,
        engine_cls: Optional[Type[LLMEngine]] = None,
        model_downloader: Optional[Type[LoraModelLoader]] = None,
    ) -> "LLMServer":
        """Synchronous constructor that returns an unstarted instance.

        This is used for testing the new pattern where initialization
        and starting are explicitly separated.

        Args:
            llm_config: LLMConfig for the model.
            engine_cls: Dependency injection for the vllm engine class.
                Defaults to `VLLMEngine`.
            model_downloader: Dependency injection for the model downloader.
                Defaults to `LoraModelLoader`.

        Returns:
            An unstarted LLMServer instance. Caller must call await start().
        """
        instance = cls.__new__(cls)
        LLMServerProtocol.__init__(instance)
        instance._init_shared(llm_config, engine_cls, model_downloader)
        return instance

    async def start(self):
        """Start the underlying engine. This handles async initialization."""
        if self._engine_cls is not None:
            self.engine = self._engine_cls(self._llm_config)
            await asyncio.wait_for(self._start_engine(), timeout=ENGINE_START_TIMEOUT_S)

    async def __serve_build_asgi_app__(self):
        app = await self.engine.build_asgi_app()
        _reject_orchestrator_only_fields(app)
        # Native vLLM ASGI handlers bypass LLMServer's LoRA-resolving methods.
        _add_middleware_to_built_app(app, _ResolveLoRAMiddleware, server=self)
        _add_middleware_to_built_app(app, _DisconnectOnCancelMiddleware)
        _add_openai_models_retrieve_route(app, self._llm_config)
        return app

    def _init_multiplex_loader(
        self, model_downloader_cls: Optional[Type[LoraModelLoader]] = None
    ):
        """Initialize the multiplex loader."""

        model_downloader_cls = model_downloader_cls or LoraModelLoader
        mx_config = self._llm_config.multiplex_config()

        if mx_config is not None:
            model_downloader = model_downloader_cls(
                download_timeout_s=mx_config.download_timeout_s,
                max_tries=mx_config.max_download_tries,
            )

            async def _load_model(lora_model_id: str) -> DiskMultiplexConfig:
                return await model_downloader.load_model_from_config(
                    lora_model_id=lora_model_id,
                    llm_config=self._llm_config,
                )

            self._load_model = serve.multiplexed(
                max_num_models_per_replica=mx_config.max_num_models_per_replica
            )(_load_model)
        else:

            async def _load_model(lora_model_id: str) -> DiskMultiplexConfig:
                raise ValueError("LoRA config is not set in the LLMConfig")

            self._load_model = _load_model

    def _get_default_engine_class(self) -> Type[LLMEngine]:
        """Helper to load the engine class from the environment variable.
        This is used for testing or escape-hatch for patching purposes.
        If env variable is not set, it will fallback to the default engine class
        (VLLMEngine, imported lazily to avoid a hard module-level dependency).
        """
        engine_cls_path = os.environ.get(RAYLLM_VLLM_ENGINE_CLS_ENV)
        if engine_cls_path:
            return import_attr(engine_cls_path)
        if self._default_engine_cls is not None:
            return self._default_engine_cls
        from ray.llm._internal.serve.engines.vllm.vllm_engine import VLLMEngine

        return VLLMEngine

    async def _start_engine(self):
        if self.engine is None:
            raise ValueError("Engine is not set")

        await self.engine.start()

        # Push telemetry reports for the model in the current deployment.
        push_telemetry_report_for_all_models(all_models=[self._llm_config])
        if RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING:
            # Cluster-wide adoption signal: written from each replica on engine
            # start, but last-write-wins so it reports one value per cluster.
            record_extra_usage_tag(TagKey.LLM_SERVE_DIRECT_STREAMING_ENABLED, "1")

    def _get_batch_interval_ms(self, stream: bool = True) -> int:
        """Calculate the batching interval for responses."""
        stream_batching_interval_ms = self._llm_config.experimental_configs.get(
            "stream_batching_interval_ms"
        )
        if stream_batching_interval_ms is None:
            stream_batching_interval_ms = MODEL_RESPONSE_BATCH_TIMEOUT_MS
        return stream_batching_interval_ms if stream else None

    async def _maybe_add_request_id_to_request(
        self,
        request: Union[
            "ChatCompletionRequest",
            "CompletionRequest",
            "EmbeddingRequest",
            "TranscriptionRequest",
        ],
    ):
        """Stamp the Serve request id, unless the caller set request_id explicitly.

        request_id defaults to a random uuid (never None), so use model_fields_set
        to avoid clobbering an id a caller deliberately set (e.g. a P/D connector's
        coordination id). Some request types (tokenize/detokenize) have no
        request_id field at all -- skip those.
        """
        if not hasattr(request, "request_id"):
            return
        if "request_id" in request.model_fields_set:
            return
        request_id = get_serve_request_id()
        if request_id:
            request.request_id = request_id

    async def _maybe_resolve_lora_from_multiplex(self) -> None:
        """Handle the lora model for the request."""
        multiplexed_model_id = serve.get_multiplexed_model_id()
        if multiplexed_model_id:
            if self._llm_config.lora_config is None:
                raise ValueError("Must setup lora config for multiplexed requests.")
            disk_lora_model = await self._load_model(multiplexed_model_id)
            await self.engine.resolve_lora(disk_lora_model)

    def _batch_output_stream(
        self, generator: AsyncGenerator[T, None]
    ) -> AsyncGenerator[List[T], None]:
        return Batcher(
            generator,
            interval_ms=self._get_batch_interval_ms(),
        ).stream()

    async def _run_request(
        self,
        request: Union[
            "ChatCompletionRequest",
            "CompletionRequest",
            "EmbeddingRequest",
            "TranscriptionRequest",
            "ScoreRequest",
        ],
        *,
        engine_method: str,
        batch_output_stream: bool = False,
        raw_request_info: Optional[RawRequestInfo] = None,
    ) -> AsyncGenerator[Any, None]:
        """Run the engine method on the request + perform batching when stream=True.

        Args:
            request: The request to run.
            engine_method: The method to call on the engine.
            batch_output_stream: Whether to batch the output stream.
            raw_request_info: Optional RawRequestInfo containing data from the original
                HTTP request.

        Returns:
            An AsyncGenerator of the response. If stream is True and batching is enabled, then the generator will yield a list of streaming responses (strings of the format data: {response_json}\n\n). Otherwise, it will yield the non-streaming response from engine directly.
        """

        await self._maybe_add_request_id_to_request(request)
        await self._maybe_resolve_lora_from_multiplex()

        is_stream = hasattr(request, "stream") and request.stream
        engine_stream = getattr(self.engine, engine_method)(request, raw_request_info)

        if is_stream and batch_output_stream:
            stream = self._batch_output_stream(engine_stream)
        else:
            stream = engine_stream

        return stream

    async def chat(
        self,
        request: "ChatCompletionRequest",
        raw_request_info: Optional[RawRequestInfo] = None,
    ) -> AsyncGenerator[
        Union[List[Union[str, "ErrorResponse"]], "ChatCompletionResponse"], None
    ]:
        """Runs a chat request to the LLM engine and returns the response.

        Args:
            request: A ChatCompletionRequest object.
            raw_request_info: Optional RawRequestInfo containing data from the original
                HTTP request.

        Returns:
            An AsyncGenerator of the response. If stream is True and batching
            is enabled, then the generator will yield a list of chat streaming
            responses (strings of the format data: {response_json}\\n\\n).
            Otherwise, it will yield the ChatCompletionResponse object directly.
        """
        return await self._run_request(
            request,
            engine_method="chat",
            batch_output_stream=True,
            raw_request_info=raw_request_info,
        )

    async def completions(
        self,
        request: "CompletionRequest",
        raw_request_info: Optional[RawRequestInfo] = None,
    ) -> AsyncGenerator[
        Union[List[Union[str, "ErrorResponse"]], "CompletionResponse"], None
    ]:
        """Runs a completion request to the LLM engine and returns the response.

        Args:
            request: A CompletionRequest object.
            raw_request_info: Optional RawRequestInfo containing data from the original
                HTTP request.

        Returns:
            An AsyncGenerator of the response. If stream is True and batching
            is enabled, then the generator will yield a list of completion
            streaming responses (strings of the format data: {response_json}\\n\\n).
            Otherwise, it will yield the CompletionResponse object directly.
        """
        return await self._run_request(
            request,
            engine_method="completions",
            batch_output_stream=True,
            raw_request_info=raw_request_info,
        )

    async def embeddings(
        self,
        request: "EmbeddingRequest",
        raw_request_info: Optional[RawRequestInfo] = None,
    ) -> AsyncGenerator[Union[List["ErrorResponse"], "EmbeddingResponse"], None]:
        """Runs an embeddings request to the engine and returns the response.

        Returns an AsyncGenerator over the EmbeddingResponse object. This is so that the caller can have a consistent interface across all the methods of chat, completions, embeddings and transcriptions.

        Args:
            request: An EmbeddingRequest object.
            raw_request_info: Optional RawRequestInfo containing data from the original
                HTTP request.

        Returns:
            An AsyncGenerator over the EmbeddingResponse object.
        """
        # NOTE: Embeddings does not need batching.
        return await self._run_request(
            request,
            engine_method="embeddings",
            batch_output_stream=False,
            raw_request_info=raw_request_info,
        )

    async def transcriptions(
        self,
        request: "TranscriptionRequest",
        raw_request_info: Optional[RawRequestInfo] = None,
    ) -> AsyncGenerator[
        Union[List[Union[str, "ErrorResponse"]], "TranscriptionResponse"], None
    ]:
        """Runs an transcriptions request to the engine and returns the response.

        Returns an AsyncGenerator over the TranscriptionResponse object. This is so that the caller can have a consistent interface across all the methods of chat, completions, embeddings and transcriptions.

        Args:
            request: A TranscriptionRequest object.
            raw_request_info: Optional RawRequestInfo containing data from the original
                HTTP request.

        Returns:
            An AsyncGenerator over the TranscriptionResponse object.
        """
        return await self._run_request(
            request,
            engine_method="transcriptions",
            batch_output_stream=True,
            raw_request_info=raw_request_info,
        )

    async def score(
        self,
        request: "ScoreRequest",
        raw_request_info: Optional[RawRequestInfo] = None,
    ) -> AsyncGenerator[Union["ScoreResponse", "ErrorResponse"], None]:
        """Runs a score request to the engine and returns the response.

        Returns an AsyncGenerator over the ScoreResponse object. This is so that the caller can have a consistent interface across all the methods of chat, completions, embeddings, and score.

        Args:
            request: A ScoreRequest object.
            raw_request_info: Optional RawRequestInfo containing data from the original
                HTTP request.

        Returns:
            An AsyncGenerator over the ScoreResponse object.
        """
        # NOTE: Score does not need batching, similar to embeddings.
        return await self._run_request(
            request,
            engine_method="score",
            batch_output_stream=False,
            raw_request_info=raw_request_info,
        )

    async def tokenize(
        self,
        request: "TokenizeRequest",
        raw_request_info: Optional[RawRequestInfo] = None,
    ) -> AsyncGenerator[Union["TokenizeResponse", "ErrorResponse"], None]:
        """Tokenize the input text.

        Args:
            request: A TokenizeRequest object (TokenizeCompletionRequest or TokenizeChatRequest).
            raw_request_info: Optional RawRequestInfo containing data from the original
                HTTP request.

        Returns:
            An AsyncGenerator over the TokenizeResponse object.
        """
        # NOTE: Tokenize does not need batching.
        return await self._run_request(
            request,
            engine_method="tokenize",
            batch_output_stream=False,
            raw_request_info=raw_request_info,
        )

    async def detokenize(
        self,
        request: "DetokenizeRequest",
        raw_request_info: Optional[RawRequestInfo] = None,
    ) -> AsyncGenerator[Union["DetokenizeResponse", "ErrorResponse"], None]:
        """Detokenize the input token IDs.

        Args:
            request: A DetokenizeRequest object.
            raw_request_info: Optional RawRequestInfo containing data from the original
                HTTP request.

        Returns:
            An AsyncGenerator over the DetokenizeResponse object.
        """
        # NOTE: Detokenize does not need batching.
        return await self._run_request(
            request,
            engine_method="detokenize",
            batch_output_stream=False,
            raw_request_info=raw_request_info,
        )

    async def check_health(self) -> None:
        """Check the health of the replica. Does not return anything. Raise error when
        the engine is dead and needs to be restarted.
        """
        if self.engine is None:
            return
        try:
            return await self.engine.check_health()
        except Exception as e:
            logger.error("Engine health check failed in LLMServer.check_health: %s", e)
            raise e

    async def record_routing_stats(self) -> Dict[str, Any]:
        """Serve request-router hook, polled by the controller.

        Surfaces this replica's routing stats (the engine's KV-events endpoint
        for KV-aware routing); the LLMRouter's own ``KVTokenTracker``
        reads them off the ``LongPoll`` replica snapshot to register the worker.
        """
        if self.engine is None:
            return {}
        return self.engine.routing_stats()

    async def sleep(self, **kwargs: Any) -> None:
        """Put the engine to sleep.

        Args:
            **kwargs: Engine-specific sleep options. Passed through to the engine.
        """
        if self.engine is None:
            return
        try:
            await self.engine.sleep(**kwargs)
        except Exception as e:
            logger.error("Engine sleep failed in LLMServer.sleep: %s", e)
            raise e

    async def wakeup(self, **kwargs: Any) -> None:
        """Wake up the engine from sleep mode.

        Args:
            **kwargs: Engine-specific wakeup options. Passed through to the engine.
        """
        if self.engine is None:
            return
        try:
            await self.engine.wakeup(**kwargs)
        except Exception as e:
            logger.error("Engine wakeup failed in LLMServer.wakeup: %s", e)
            raise e

    async def is_sleeping(self) -> bool:
        """Check whether the engine is currently sleeping.

        Returns:
            True if the engine is sleeping, False otherwise.
        """
        if self.engine is None:
            return False
        try:
            return await self.engine.is_sleeping()
        except Exception as e:
            logger.error("Engine is_sleeping failed in LLMServer.is_sleeping: %s", e)
            raise e

    async def reset_prefix_cache(self) -> None:
        """Reset the KV prefix cache on the engine.

        Clears cached key-value pairs from previous requests.
        """
        if self.engine is None:
            return
        try:
            await self.engine.reset_prefix_cache()
        except Exception as e:
            logger.error(
                "Engine reset_prefix_cache failed in LLMServer.reset_prefix_cache: %s",
                e,
            )
            raise e

    async def pause(self, **kwargs: Any) -> None:
        """Pause generation on the engine.

        This halts generation requests while keeping model weights
        in GPU memory. New requests are blocked until resume is called.

        Args:
            **kwargs: Engine-specific pause options. Passed through to the engine.
        """
        if self.engine is None:
            return
        try:
            await self.engine.pause(**kwargs)
        except Exception as e:
            logger.error("Engine pause failed in LLMServer.pause: %s", e)
            raise e

    async def resume(self, **kwargs: Any) -> None:
        """Resume generation on the engine after pause.

        Args:
            **kwargs: Engine-specific resume options. Passed through to the engine.
        """
        if self.engine is None:
            return
        try:
            await self.engine.resume(**kwargs)
        except Exception as e:
            logger.error("Engine resume failed in LLMServer.resume: %s", e)
            raise e

    async def is_paused(self) -> bool:
        """Check whether the engine is currently paused.

        Returns:
            True if the engine is paused, False otherwise.
        """
        if self.engine is None:
            return False
        try:
            return await self.engine.is_paused()
        except Exception as e:
            logger.error("Engine is_paused failed in LLMServer.is_paused: %s", e)
            raise e

    async def start_profile(self) -> None:
        """Start profiling"""
        if self.engine is None:
            return
        try:
            await self.engine.start_profile()
        except Exception as e:
            logger.error(
                "Engine start profile failed in LLMServer.start_profile: %s", e
            )
            raise e

    async def stop_profile(self) -> None:
        """Stop profiling"""
        if self.engine is None:
            return
        try:
            await self.engine.stop_profile()
        except Exception as e:
            logger.error("Engine stop profile failed in LLMServer.stop_profile: %s", e)
            raise e

    async def collective_rpc(
        self,
        method: str,
        timeout: Optional[float] = None,
        args: tuple = (),
        kwargs: Optional[dict] = None,
    ) -> list:
        """Execute a collective RPC call on all workers.

        This is used for RLHF workflows where a trainer needs to execute
        methods on all TP/PP workers (e.g., for weight synchronization).

        Args:
            method: Name of the worker method to execute.
            timeout: Maximum time in seconds to wait for execution.
            args: Positional arguments to pass to the worker method.
            kwargs: Keyword arguments to pass to the worker method.

        Returns:
            A list containing the results from each worker.
        """
        if self.engine is None:
            return []
        try:
            return await self.engine.collective_rpc(
                method=method,
                timeout=timeout,
                args=args,
                kwargs=kwargs,
            )
        except Exception as e:
            logger.error(
                "Engine collective_rpc failed in LLMServer.collective_rpc: %s", e
            )
            raise e

    async def llm_config(self) -> Optional[LLMConfig]:
        return self._llm_config

    async def __del__(self) -> None:
        engine = getattr(self, "engine", None)
        if engine is not None:
            await engine.shutdown()

    @staticmethod
    def _maybe_update_with_engine_env_vars(engine_config, ray_actor_options: dict):
        """Seed replica env_vars with engine-derived vars (e.g. fractional-GPU
        VLLM_RAY_PER_WORKER_GPUS) so the engine subprocess inherits them.

        Explicit user-provided env vars win over derived ones.
        """
        engine_env_vars = engine_config.get_runtime_env_with_local_env_vars().get(
            "env_vars", {}
        )
        if not engine_env_vars:
            return
        runtime_env = ray_actor_options["runtime_env"]
        # ``or {}`` guards an explicit ``env_vars: None`` in the user config.
        runtime_env["env_vars"] = {
            **engine_env_vars,
            **(runtime_env.get("env_vars") or {}),
        }

    @classmethod
    def get_deployment_options(cls, llm_config: "LLMConfig"):
        engine_config = llm_config.get_engine_config()
        deployment_options = copy.deepcopy(llm_config.deployment_config)

        if (
            "placement_group_bundles" in llm_config.deployment_config
            or "placement_group_strategy" in llm_config.deployment_config
        ):
            raise ValueError(
                "placement_group_bundles and placement_group_strategy must not be specified in deployment_config. You can override the default values by setting the `placement_group_config` in the LLMConfig."
            )

        # Handle the ray_actor_options that could be passed in to
        # deployment_options
        ray_actor_options = deployment_options.get("ray_actor_options", {})

        if not engine_config.accelerator.requires_deferred_placement_group:
            replica_actor_resources = {
                "CPU": ray_actor_options.get("num_cpus", 1),
                "GPU": ray_actor_options.get("num_gpus", 0),
                **ray_actor_options.get("resources", {}),
            }
            if "memory" in ray_actor_options:
                replica_actor_resources["memory"] = ray_actor_options["memory"]

            # TODO: Move this _merge_replica_actor_and_child_actor_bundles to a
            # more generic place.
            pg_bundles = _merge_replica_actor_and_child_actor_bundles(
                engine_config.placement_bundles, replica_actor_resources
            )

            deployment_options.update(
                {
                    "placement_group_bundles": pg_bundles,
                    "placement_group_strategy": engine_config.placement_strategy,
                }
            )

        # Handle env vars from runtime_env
        default_runtime_env = ray.get_runtime_context().runtime_env
        if ENABLE_WORKER_PROCESS_SETUP_HOOK:
            default_runtime_env[
                "worker_process_setup_hook"
            ] = "ray.llm._internal.serve._worker_process_setup_hook"

        ray_actor_options = deployment_options.get("ray_actor_options", {})
        ray_actor_options["runtime_env"] = {
            **default_runtime_env,
            # Existing runtime_env should take precedence over the default.
            **ray_actor_options.get("runtime_env", {}),
            **(llm_config.runtime_env if llm_config.runtime_env else {}),
        }

        # Engine-derived vars before the replica defaults, so the precedence is
        # user config > engine-derived > replica defaults.
        cls._maybe_update_with_engine_env_vars(engine_config, ray_actor_options)
        ray_actor_options["runtime_env"] = get_llm_serve_runtime_env(
            ray_actor_options["runtime_env"]
        )
        deployment_options["ray_actor_options"] = ray_actor_options

        return deployment_options
