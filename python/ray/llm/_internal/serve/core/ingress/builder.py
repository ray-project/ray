import os
import pprint
from typing import Any, Dict, List, Mapping, Optional, Type, Union

from pydantic import Field, field_validator, model_validator

from ray import serve
from ray.llm._internal.common.base_pydantic import BaseModelExtended
from ray.llm._internal.common.dict_utils import (
    maybe_apply_llm_deployment_config_defaults,
)
from ray.llm._internal.common.utils.import_utils import load_class
from ray.llm._internal.serve.constants import (
    RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING,
    get_llm_serve_runtime_env,
)
from ray.llm._internal.serve.core.configs.llm_config import LLMConfig
from ray.llm._internal.serve.core.configs.openai_api_models import to_model_metadata
from ray.llm._internal.serve.core.ingress.ingress import (
    OpenAiIngress,
    make_fastapi_ingress,
)
from ray.llm._internal.serve.core.server.builder import (
    build_llm_deployment,
)
from ray.llm._internal.serve.core.server.llm_server import LLMServer
from ray.llm._internal.serve.observability.logging import get_logger
from ray.llm._internal.serve.routing_policies.kv_aware.kv_aware_router import (
    is_kv_aware,
)
from ray.serve._private.constants import (
    RAY_SERVE_ENABLE_HA_PROXY,
    RAY_SERVE_INGRESS_REQUEST_ROUTER_FORWARD_BODY,
)
from ray.serve.config import RequestRouterConfig
from ray.serve.deployment import Application
from ray.serve.experimental.round_robin_router import RoundRobinRouter

logger = get_logger(__name__)


def _get_direct_streaming_serve_options(
    llm_config: LLMConfig,
    override_serve_options: Optional[dict] = None,
) -> dict:
    override_serve_options = dict(override_serve_options or {})
    if (
        "request_router_config" not in llm_config.deployment_config
        and "request_router_config" not in override_serve_options
    ):
        override_serve_options["request_router_config"] = RequestRouterConfig(
            request_router_class=RoundRobinRouter,
        )
    return override_serve_options


def _apply_ingress_api_key(
    llm_config: LLMConfig, api_key: Optional[str], server_cls: Type
) -> LLMConfig:
    """Propagate an explicit ingress ``api_key`` to a direct-streaming replica.

    In direct-streaming mode the ingress app is the engine's own FastAPI app,
    built inside the replica. For the vLLM engine that app enforces auth from
    ``FrontendArgs.api_key``, so routing the configured key through
    ``engine_kwargs["api_key"]`` (which the vLLM engine maps onto
    ``FrontendArgs.api_key``) makes the explicit ``api_key`` config enforce auth
    on the direct-streaming paths too.

    ``engine_kwargs`` is used rather than ``runtime_env`` env vars on purpose:
    ``LLMServer.get_deployment_options`` shallow-merges ``runtime_env``, so
    injecting an ``env_vars`` dict would clobber env vars inherited from the job
    and deployment. vLLM's ``FrontendArgs.api_key`` is a ``list[str]``, hence
    the single-element list.

    The backend is selected by ``server_cls`` (not ``llm_config.llm_engine``,
    which is always ``"vLLM"``): ``LLMServer`` and its subclasses (``DPServer``,
    the P/D servers) run the vLLM engine, whereas e.g. ``SGLangServer`` is a
    standalone non-vLLM backend. We only know how to enforce the key for the
    vLLM backend here; for any other backend we **fail closed** -- raising
    rather than silently leaving the endpoint open or injecting an arg the
    engine would misinterpret. Such engines can still enforce ``api_key`` via
    the (engine-agnostic) OpenAiIngress by not enabling direct streaming.

    Args:
        llm_config: The model configuration to augment.
        api_key: The explicit bearer key, or ``None``/empty to leave unchanged.
        server_cls: The resolved server class backing the direct-streaming
            ingress.

    Returns:
        The original config when no key is given, else a copy whose
        ``engine_kwargs`` carries ``api_key``.

    Raises:
        ValueError: If ``api_key`` is set but ``server_cls`` is not a vLLM
            (``LLMServer``) backend, since enforcement cannot be guaranteed.
    """
    if not api_key:
        return llm_config
    if not (isinstance(server_cls, type) and issubclass(server_cls, LLMServer)):
        raise ValueError(
            "api_key authentication in direct-streaming mode "
            "(RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING) is only supported for the "
            f"vLLM backend, but server_cls={server_cls!r} is not an LLMServer "
            "subclass. Disable direct streaming to enforce api_key via the "
            "engine-agnostic OpenAiIngress, or remove api_key."
        )
    engine_kwargs = dict(llm_config.engine_kwargs)
    engine_kwargs["api_key"] = [api_key]
    return llm_config.model_copy(update={"engine_kwargs": engine_kwargs})


def _build_direct_streaming_llm_deployment(
    llm_config: LLMConfig,
    *,
    name_prefix: Optional[str] = None,
    bind_kwargs: Optional[dict] = None,
    override_serve_options: Optional[dict] = None,
    deployment_cls: Optional[Type[LLMServer]] = None,
    api_key: Optional[str] = None,
) -> Application:
    """Build an LLM deployment with late-bound ASGI ingress enabled.

    Used by the OpenAI, DP, and PD builders to wrap their respective server
    class (``LLMServer``, ``DPServer``, ``PDDecodeServer``/``DPPDDecodeServer``)
    as the ingress. The real ASGI app (vLLM FastAPI) is constructed inside
    ``LLMServer.__serve_build_asgi_app__`` after the engine starts; subclasses
    inherit this hook.

    Replica selection is driven by the deployment's ``request_router_config``.
    Default to ``RoundRobinRouter`` when the user hasn't set one, and otherwise
    leave their configured value untouched.

    Args:
        llm_config: The model configuration for the deployment.
        name_prefix: Optional deployment name prefix.
        bind_kwargs: Optional kwargs bound to the deployment.
        override_serve_options: Optional Serve deployment option overrides.
        deployment_cls: Optional server class to wrap as the ingress.
        api_key: Optional explicit bearer key; propagated to the replica so
            vLLM's native auth enforces it on this direct-streaming path.

    Returns:
        The bound ingress ``Application``.
    """
    server_cls = deployment_cls or llm_config.server_cls or LLMServer
    llm_config = _apply_ingress_api_key(llm_config, api_key, server_cls)
    return build_llm_deployment(
        llm_config,
        name_prefix=name_prefix,
        bind_kwargs=bind_kwargs,
        deployment_cls=serve.ingress()(server_cls),
        override_serve_options=_get_direct_streaming_serve_options(
            llm_config, override_serve_options
        ),
    )


def _get_tokenizing_router_runtime_env(*llm_configs: LLMConfig) -> dict:
    """Runtime env for a router that tokenizes for ``llm_configs``.

    Their env vars are merged in order, so a later config overrides an earlier
    one on a shared key. A default tokenizer cache budget is added.
    """
    env_vars = {}
    for llm_config in llm_configs:
        env_vars.update((llm_config.runtime_env or {}).get("env_vars", {}))
    # Budget in MiB, configurable through FASTOKENS_SEGMENT_CACHE.
    # Default headroom for 32 concurrent conversations of about 500k tokens each.
    env_vars.setdefault(
        "FASTOKENS_SEGMENT_CACHE", os.environ.get("FASTOKENS_SEGMENT_CACHE", "1024")
    )
    return {"env_vars": env_vars}


def _build_openai_ingress_request_router(
    *, server: Application, llm_config: LLMConfig
) -> Application:
    """Build the ingress request router peer for OpenAI compatible LLM apps.

    The returned Application is attached to the ingress application with
    ``Application._with_ingress_request_router``.

    ``num_cpus=0`` lets the router schedule alongside the proxy on any node,
    including a resource-less head node. ``max_ongoing_requests`` is raised
    above the Serve default because the router sits on the ingress hot path and
    must not throttle it.

    Pre-routing tokenization is wired on only when ``llm_config`` configures a
    KVAwareRouter, the sole policy that scores replicas on prompt token IDs.
    """
    from ray.llm._internal.serve.core.ingress.router import LLMRouter

    if (
        llm_config.lora_config is not None
        and not RAY_SERVE_INGRESS_REQUEST_ROUTER_FORWARD_BODY
    ):
        raise ValueError(
            "LoRA multiplexing with direct streaming requires "
            "RAY_SERVE_INGRESS_REQUEST_ROUTER_FORWARD_BODY=1."
        )

    ray_actor_options: Dict[str, Any] = {
        "num_cpus": 0,
        "runtime_env": get_llm_serve_runtime_env(
            _get_tokenizing_router_runtime_env(llm_config)
            if is_kv_aware(llm_config)
            else None
        ),
    }
    deployment = serve.deployment(
        LLMRouter,
        max_ongoing_requests=1000,
        ray_actor_options=ray_actor_options,
    )
    return deployment.bind(
        server=server,
        llm_config=llm_config if is_kv_aware(llm_config) else None,
        base_model_id=(
            llm_config.model_id if llm_config.lora_config is not None else None
        ),
    )


class IngressClsConfig(BaseModelExtended):
    ingress_cls: Union[str, Type[OpenAiIngress]] = Field(
        default=OpenAiIngress,
        description="The class name of the ingress to use. It can be in form of `module_name.class_name` or `module_name:class_name` or the class itself. The class constructor should take the following arguments: `(llm_deployments: Dict[str, DeploymentHandle], model_cards: Dict[str, ModelCard], lora_paths: Optional[Dict[str, str]] = None, **extra_kwargs)` where the dicts are keyed by base model ID.",
    )

    ingress_extra_kwargs: Optional[dict] = Field(
        default_factory=dict,
        description="""The kwargs to bind to the ingress deployment. This will be passed to the ingress class constructor.""",
    )

    @field_validator("ingress_cls")
    @classmethod
    def validate_class(
        cls, value: Union[str, Type[OpenAiIngress]]
    ) -> Type[OpenAiIngress]:
        if isinstance(value, str):
            return load_class(value)
        return value


def _parse_llm_configs(
    value: List[Union[str, dict, LLMConfig]],
) -> List[LLMConfig]:
    llm_configs = []
    for config in value:
        if isinstance(config, str):
            if not os.path.exists(config):
                raise ValueError(
                    f"Could not load model config from {config}, as the file does not exist."
                )
            llm_configs.append(LLMConfig.from_file(config))
        elif isinstance(config, dict):
            llm_configs.append(LLMConfig.model_validate(config))
        elif isinstance(config, LLMConfig):
            llm_configs.append(config)
        else:
            raise TypeError(f"Invalid LLMConfig type: {type(config)}")
    return llm_configs


class LLMServingArgs(BaseModelExtended):
    llm_configs: List[Union[str, dict, LLMConfig]] = Field(
        description="A list of LLMConfigs, or dicts representing LLMConfigs, or paths to yaml files defining LLMConfigs.",
    )
    ingress_cls_config: Union[dict, IngressClsConfig] = Field(
        default_factory=IngressClsConfig,
        description="The configuration for the ingress class. It can be a dict representing the ingress class configuration, or an IngressClsConfig object.",
    )
    ingress_deployment_config: Dict[str, Any] = Field(
        default_factory=dict,
        description="""
            The Ray @server.deployment options for the ingress server.
        """,
    )
    api_key: Optional[str] = Field(
        default=None,
        description="Bearer key required on the OpenAI-compatible HTTP "
        "endpoints. When set, requests must send `Authorization: Bearer "
        "<key>` or receive a 401. Takes precedence over the `VLLM_API_KEY` "
        "environment variable read by the ingress; if neither is set the "
        "endpoints remain open (no enforcement).",
    )

    @field_validator("ingress_cls_config")
    @classmethod
    def _validate_ingress_cls_config(
        cls, value: Union[dict, IngressClsConfig]
    ) -> IngressClsConfig:
        if isinstance(value, dict):
            return IngressClsConfig.model_validate(value)
        return value

    @field_validator("llm_configs")
    @classmethod
    def _validate_llm_configs(
        cls, value: List[Union[str, dict, LLMConfig]]
    ) -> List[LLMConfig]:
        return _parse_llm_configs(value)

    @model_validator(mode="after")
    def _validate_model_ids(self):
        """Validate that model IDs are unique and at least one model is configured."""
        if len({m.model_id for m in self.llm_configs}) != len(self.llm_configs):
            raise ValueError("Duplicate models found. Make sure model ids are unique.")

        if len(self.llm_configs) == 0:
            raise ValueError(
                "List of models is empty. Maybe some parameters cannot be parsed into the LLMConfig config."
            )
        return self


def _validate_direct_streaming_ingress_config(
    ingress_deployment_config: Optional[dict],
    ingress_cls_config: IngressClsConfig,
) -> None:
    if ingress_deployment_config:
        raise ValueError(
            "RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING does not support "
            "ingress_deployment_config because the LLM server class is used "
            "directly as the ingress deployment. Configure the server through "
            "each LLMConfig.deployment_config instead."
        )

    if (
        ingress_cls_config.ingress_cls != OpenAiIngress
        or ingress_cls_config.ingress_extra_kwargs
    ):
        raise ValueError(
            "RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING does not support "
            "ingress_cls_config because the LLM server class is used directly "
            "as the ingress deployment."
        )


def build_openai_app(builder_config: dict) -> Application:
    """Build an OpenAI compatible app with the llm deployment setup from
    the given builder configuration.

    Args:
        builder_config: The configuration for the builder. It has to conform
            to the LLMServingArgs pydantic model.

    Returns:
        The configured Ray Serve Application router.
    """

    builder_config = LLMServingArgs.model_validate(builder_config)
    llm_configs = builder_config.llm_configs

    # Direct streaming attaches LLMRouter as the ingress request router and
    # uses the LLMServer deployment itself as the ingress app, so it returns
    # before the regular OpenAiIngress wiring.
    if RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING:
        if len(llm_configs) > 1:
            raise ValueError(
                "RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING currently supports exactly "
                "one LLM config. Multi-model direct streaming requires composing "
                "multiple LLMServer deployments into the main application graph, "
                "which is not supported yet."
            )
        _validate_direct_streaming_ingress_config(
            builder_config.ingress_deployment_config,
            builder_config.ingress_cls_config,
        )
        direct_deployment = _build_direct_streaming_llm_deployment(
            llm_configs[0], api_key=builder_config.api_key
        )
        logger.info(
            "Direct streaming enabled: "
            "LLMServer=ingress, LLMRouter=ingress_request_router"
        )
        return direct_deployment._with_ingress_request_router(
            _build_openai_ingress_request_router(
                server=direct_deployment, llm_config=llm_configs[0]
            )
        )

    llm_deployments = {c.model_id: build_llm_deployment(c) for c in llm_configs}
    model_cards = {c.model_id: to_model_metadata(c.model_id, c) for c in llm_configs}
    lora_paths = {
        c.model_id: c.lora_config.dynamic_lora_loading_path
        for c in llm_configs
        if c.lora_config is not None
    }

    ingress_cls_config = builder_config.ingress_cls_config
    default_ingress_options = ingress_cls_config.ingress_cls.get_deployment_options(
        llm_configs
    )

    ingress_options = maybe_apply_llm_deployment_config_defaults(
        default_ingress_options, builder_config.ingress_deployment_config
    )

    ingress_cls = make_fastapi_ingress(
        ingress_cls_config.ingress_cls, api_key=builder_config.api_key
    )

    logger.info("============== Ingress Options ==============")
    logger.info(pprint.pformat(ingress_options))

    return serve.deployment(ingress_cls, **ingress_options).bind(
        llm_deployments=llm_deployments,
        model_cards=model_cards,
        lora_paths=lora_paths,
        **ingress_cls_config.ingress_extra_kwargs,
    )


def _validate_model_applications(
    model_applications: Mapping[str, str],
) -> Dict[str, str]:
    if not isinstance(model_applications, Mapping):
        raise TypeError(
            "model_applications must be a mapping of model IDs to app names."
        )

    result = dict(model_applications)
    if not result:
        raise ValueError("model_applications must contain at least one model.")
    for model_id, application_name in result.items():
        if not isinstance(model_id, str) or not model_id:
            raise ValueError("Model IDs must be nonempty strings.")
        if not isinstance(application_name, str) or not application_name:
            raise ValueError("Application names must be nonempty strings.")
    if len(set(result.values())) != len(result):
        raise ValueError("Each model must reference a different Serve application.")
    return result


class OpenAIRouterArgs(BaseModelExtended):
    """Configuration for the multi-application OpenAI router."""

    model_applications: Dict[str, str]
    llm_configs: List[Union[str, dict, LLMConfig]]

    @field_validator("model_applications", mode="before")
    @classmethod
    def _validate_mapping(cls, value: Any) -> Dict[str, str]:
        return _validate_model_applications(value)

    @field_validator("llm_configs")
    @classmethod
    def _validate_llm_configs(
        cls, value: List[Union[str, dict, LLMConfig]]
    ) -> List[LLMConfig]:
        return _parse_llm_configs(value)

    @model_validator(mode="after")
    def _validate_model_configs(self):
        if any(config.lora_config is not None for config in self.llm_configs):
            raise ValueError("build_openai_router_app does not support LoRA configs.")

        config_model_ids = [config.model_id for config in self.llm_configs]
        if len(set(config_model_ids)) != len(config_model_ids):
            raise ValueError("Duplicate models found. Make sure model ids are unique.")
        if set(config_model_ids) != set(self.model_applications):
            raise ValueError(
                "llm_configs must contain exactly one config for each model in "
                "model_applications."
            )
        return self


def build_openai_router_app(
    router_args: dict,
) -> Application:
    """Build a router for independently deployed OpenAI model applications."""
    # Import lazily: router_application imports router, whose module-level
    # @serve.ingress(FastAPI()) fails when fastapi is mocked, as in the docs
    # build, which breaks `import ray.serve.llm`.
    from ray.llm._internal.serve.core.ingress.router_application import (
        RouterApplication,
    )

    if not RAY_SERVE_ENABLE_HA_PROXY:
        raise ValueError(
            "build_openai_router_app requires HAProxy. Set "
            "RAY_SERVE_ENABLE_HA_PROXY=1 on the Ray cluster."
        )
    if not RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING:
        raise ValueError(
            "build_openai_router_app requires direct streaming. Set "
            "RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING=1 on the Ray cluster."
        )

    args = OpenAIRouterArgs.model_validate(router_args)
    return serve.deployment(
        RouterApplication,
        **RouterApplication.get_deployment_options(),
    ).bind(
        model_applications=args.model_applications,
        llm_configs=args.llm_configs,
    )
