"""Using Ray Serve to deploy LLM models with P/D disaggregation.

3-tier graph: ingress -> PDDecodeServer (decode config + engine) -> PDPrefillServer.
"""

from typing import Any, Optional, Union

from pydantic import Field, field_validator, model_validator

from ray import serve
from ray.llm._internal.common.base_pydantic import BaseModelExtended
from ray.llm._internal.common.dict_utils import (
    maybe_apply_llm_deployment_config_defaults,
)
from ray.llm._internal.serve.constants import (
    DEFAULT_MAX_ONGOING_REQUESTS,
    RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING,
    get_llm_serve_runtime_env,
)
from ray.llm._internal.serve.core.configs.llm_config import LLMConfig
from ray.llm._internal.serve.core.configs.openai_api_models import to_model_metadata
from ray.llm._internal.serve.core.ingress.builder import (
    IngressClsConfig,
    _build_direct_streaming_llm_deployment,
    _build_openai_ingress_request_router,
    _get_tokenizing_router_runtime_env,
    _validate_direct_streaming_ingress_config,
)
from ray.llm._internal.serve.core.ingress.ingress import (
    make_fastapi_ingress,
)
from ray.llm._internal.serve.core.server.builder import (
    _get_deployment_name,
    build_llm_deployment,
)
from ray.llm._internal.serve.engines.vllm.kv_transfer.factory import (
    KVConnectorBackendFactory,
)
from ray.llm._internal.serve.observability.logging import get_logger
from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    DEFAULT_KV_EVENTS_PORT_BASE,
    DEFAULT_KV_TOKEN_PORT_BASE,
    KV_EVENTS_PORT_BASE_KEY,
    KV_TOKEN_PORT_BASE_KEY,
)
from ray.llm._internal.serve.routing_policies.kv_aware.kv_aware_router import (
    is_kv_aware,
)
from ray.llm._internal.serve.serving_patterns.data_parallel.builder import (
    build_dp_deployment,
)
from ray.llm._internal.serve.serving_patterns.prefill_decode.pd_server import (
    DPPDDecodeServer,
    DPPDPrefillServer,
    PDDecodeServer,
    PDPrefillServer,
)
from ray.serve._private.constants import RAY_SERVE_ENABLE_HA_PROXY
from ray.serve.deployment import Application

logger = get_logger(__name__)


class PDServingArgs(BaseModelExtended):
    """Schema for P/D serving args.

    Defines the prefill and decode LLMConfigs plus ingress options.
    """

    prefill_config: Union[str, dict, LLMConfig]
    decode_config: Union[str, dict, LLMConfig]

    ingress_cls_config: Union[dict, IngressClsConfig] = Field(
        default_factory=IngressClsConfig,
        description="The configuration for the ingress class.",
    )
    ingress_deployment_config: Optional[dict] = Field(
        default_factory=dict,
        description="The Ray @serve.deployment options for the ingress.",
    )

    @field_validator("prefill_config", "decode_config")
    @classmethod
    def _validate_llm_config(cls, value: Any) -> LLMConfig:
        if isinstance(value, str):
            return LLMConfig.from_file(value)
        elif isinstance(value, dict):
            return LLMConfig.model_validate(value)
        elif isinstance(value, LLMConfig):
            return value
        else:
            raise TypeError(f"Invalid LLMConfig type: {type(value)}")

    @field_validator("ingress_cls_config")
    @classmethod
    def _validate_ingress_cls_config(
        cls, value: Union[dict, IngressClsConfig]
    ) -> IngressClsConfig:
        if isinstance(value, dict):
            return IngressClsConfig.model_validate(value)
        return value

    @model_validator(mode="after")
    def _validate_model_ids(self):
        """Validate that prefill and decode configs use the same model ID."""
        if self.prefill_config.model_id != self.decode_config.model_id:
            raise ValueError("P/D model id mismatch")
        return self

    @model_validator(mode="after")
    def _validate_lora_configs(self):
        """Ensure P/D can resolve the same requested adapter on both legs."""
        prefill_lora = self.prefill_config.lora_config
        decode_lora = self.decode_config.lora_config
        if (prefill_lora is None) != (decode_lora is None):
            raise ValueError("P/D LoRA must be configured on both prefill and decode")
        if (
            prefill_lora is not None
            and decode_lora is not None
            and prefill_lora.dynamic_lora_loading_path
            != decode_lora.dynamic_lora_loading_path
        ):
            raise ValueError(
                "P/D prefill and decode LoRA loading paths must be the same"
            )
        return self

    @model_validator(mode="after")
    def _validate_kv_transfer_config(self):
        """Validate that kv_transfer_config is set for both prefill and decode configs."""
        for config in [self.prefill_config, self.decode_config]:
            if config.engine_kwargs.get("kv_transfer_config") is None:
                raise ValueError(
                    "kv_transfer_config is required for P/D disaggregation"
                )
        return self

    @model_validator(mode="after")
    def _default_decode_nixl_port_base(self):
        """Shift decode's NIXL base off prefill's default (20000) so colocated replicas don't collide."""
        self.decode_config.experimental_configs.setdefault(
            "NIXL_SIDE_CHANNEL_PORT_BASE", 22000
        )
        return self

    @model_validator(mode="after")
    def _default_decode_kv_port_bases(self):
        """Shift decode's KV event and token ports off prefill's defaults so
        colocated KV-aware replicas don't collide."""
        if is_kv_aware(self.decode_config):
            configs = self.decode_config.experimental_configs
            configs.setdefault(
                KV_EVENTS_PORT_BASE_KEY, DEFAULT_KV_EVENTS_PORT_BASE + 100
            )
            configs.setdefault(KV_TOKEN_PORT_BASE_KEY, DEFAULT_KV_TOKEN_PORT_BASE + 100)
        return self

    @model_validator(mode="after")
    def _default_decode_moriio_port_base(self):
        """Shift decode's MoRIIO handshake/notify bases off prefill's defaults.

        Mirrors ``_default_decode_nixl_port_base``: a colocated P+D pair on one
        node would otherwise share MoRIIO's default handshake/notify ports. Only
        applies when the decode config uses the MoRIIO connector. The +1000
        stride is well above any realistic tp_size*pp_size offset added on top.
        """
        kv_transfer_config = (
            self.decode_config.engine_kwargs.get("kv_transfer_config") or {}
        )
        if kv_transfer_config.get("kv_connector") != "MoRIIOConnector":
            return self

        from ray.llm._internal.serve.engines.vllm.kv_transfer.moriio import (
            DEFAULT_HANDSHAKE_PORT_BASE,
            DEFAULT_NOTIFY_PORT_BASE,
            HANDSHAKE_PORT_BASE_KEY,
            NOTIFY_PORT_BASE_KEY,
        )

        self.decode_config.experimental_configs.setdefault(
            HANDSHAKE_PORT_BASE_KEY, DEFAULT_HANDSHAKE_PORT_BASE + 1000
        )
        self.decode_config.experimental_configs.setdefault(
            NOTIFY_PORT_BASE_KEY, DEFAULT_NOTIFY_PORT_BASE + 1000
        )
        return self


# ---------------------------------------------------------------------------
# Builder
# ---------------------------------------------------------------------------


def build_pd_openai_app(pd_serving_args: dict) -> Application:
    """Build a deployable application utilizing prefill/decode disaggregation.

    3-tier graph: ingress -> PDDecodeServer -> PDPrefillServer.
    """
    pd_config = PDServingArgs.model_validate(pd_serving_args)

    if RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING:
        _validate_direct_streaming_ingress_config(
            pd_config.ingress_deployment_config,
            pd_config.ingress_cls_config,
        )

    prefill_dp_size = pd_config.prefill_config.engine_kwargs.get(
        "data_parallel_size", 1
    )
    decode_dp_size = pd_config.decode_config.engine_kwargs.get("data_parallel_size", 1)
    prefill_builder = (
        build_dp_deployment if prefill_dp_size > 1 else build_llm_deployment
    )

    # When DP > 1, use combined DP+PD server classes that inherit from both
    # the PD server and DPServer (for gang scheduling, DP master info, etc.).
    prefill_cls = DPPDPrefillServer if prefill_dp_size > 1 else PDPrefillServer
    decode_cls = DPPDDecodeServer if decode_dp_size > 1 else PDDecodeServer

    prefill_deployment = prefill_builder(
        pd_config.prefill_config,
        name_prefix="Prefill:",
        deployment_cls=prefill_cls,
    )

    if RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING:
        pd_router_target = is_kv_aware(pd_config.prefill_config) and is_kv_aware(
            pd_config.decode_config
        )
        # Direct streaming makes decode the ASGI ingress, so it must be built
        # with the ASGI wrapper while still receiving the prefill backend.
        decode_deployment = _build_direct_streaming_llm_deployment(
            pd_config.decode_config,
            name_prefix="Decode:",
            bind_kwargs={
                "prefill_server": prefill_deployment,
                "pd_router_target": pd_router_target,
            },
            deployment_cls=decode_cls,
        )
        if pd_router_target:
            # The router application from build_pd_router_app picks the prefill
            # and decode replicas, so decode needs no ingress request router.
            return decode_deployment._with_router_application_target()
        logger.info(
            "Direct streaming enabled for PD: "
            f"{decode_cls.__name__}=ingress, LLMRouter=ingress_request_router"
        )
        return decode_deployment._with_ingress_request_router(
            _build_openai_ingress_request_router(
                server=decode_deployment, llm_config=pd_config.decode_config
            )
        )

    decode_builder = build_dp_deployment if decode_dp_size > 1 else build_llm_deployment
    decode_deployment = decode_builder(
        pd_config.decode_config,
        name_prefix="Decode:",
        bind_kwargs={"prefill_server": prefill_deployment},
        deployment_cls=decode_cls,
    )

    # -- Ingress: binds to decode only (the "model" the client sees) --
    ingress_cls_config = pd_config.ingress_cls_config
    default_ingress_options = ingress_cls_config.ingress_cls.get_deployment_options(
        [pd_config.decode_config]
    )

    ingress_options = maybe_apply_llm_deployment_config_defaults(
        default_ingress_options, pd_config.ingress_deployment_config
    )

    ingress_cls = make_fastapi_ingress(ingress_cls_config.ingress_cls)
    # Prefill and decode share the same model_id (validated in PDServingArgs).
    # Ingress binds to decode only (the "model" the client sees).
    model_id = pd_config.decode_config.model_id
    lora_config = pd_config.decode_config.lora_config
    return serve.deployment(ingress_cls, **ingress_options).bind(
        llm_deployments={model_id: decode_deployment},
        model_cards={model_id: to_model_metadata(model_id, pd_config.decode_config)},
        lora_paths=(
            {model_id: lora_config.dynamic_lora_loading_path}
            if lora_config is not None
            else {}
        ),
        **ingress_cls_config.ingress_extra_kwargs,
    )


class PDRouterServingArgs(PDServingArgs):
    """Schema for the KV-aware P/D router application's args: the P/D serving
    args of its backend, plus the router's own options."""

    backend_app_name: str = Field(
        "pd-backend",
        description="Name of the application that build_pd_openai_app deploys "
        "from the same args. The router routes to it.",
    )
    route_timeout_s: float = Field(
        600,
        description="How long HAProxy waits for the router's decision, which "
        "includes the request's prefill. It's also the router replicas' default "
        "graceful_shutdown_timeout_s, so a router drain doesn't cut prefills.",
    )


def _get_pd_deployment_name(prefix: str, llm_config: LLMConfig) -> str:
    name = llm_config.deployment_config.get("name", _get_deployment_name(llm_config))
    return prefix + name


def _get_pd_connector(llm_config: LLMConfig) -> Optional[str]:
    """The connector whose P/D protocol the stage follows."""
    kv_transfer_config = llm_config.engine_kwargs["kv_transfer_config"]
    connector = kv_transfer_config.get("kv_connector")
    if connector == "MultiConnector":
        # The first sub-connector sets the group's protocol.
        connectors = kv_transfer_config.get("kv_connector_extra_config", {}).get(
            "connectors"
        )
        connector = connectors[0].get("kv_connector") if connectors else None
    return connector


def _validate_pd_router_args(config: PDRouterServingArgs) -> None:
    for stage, llm_config in [
        ("prefill", config.prefill_config),
        ("decode", config.decode_config),
    ]:
        if not is_kv_aware(llm_config):
            # The backend would then run prefill again for every request.
            raise ValueError(
                "build_pd_router_app requires KVAwareRouter in both stages. "
                f"Set it in the {stage} config's request_router_config."
            )
        connector = _get_pd_connector(llm_config)
        if (
            connector
            and KVConnectorBackendFactory.get_backend_class(
                connector
            ).requires_peer_binding
        ):
            raise ValueError(
                f"build_pd_router_app doesn't support {connector} yet. Use a "
                "connector that hands off the KV cache after prefill, such as "
                "NixlConnector."
            )


def build_pd_router_app(pd_serving_args: dict) -> Application:
    """Build the router application for a KV-aware P/D backend.

    Deploy the backend built by ``build_pd_openai_app`` from the same args as
    the application named ``backend_app_name``, which this router routes to.
    """
    from ray.llm._internal.serve.serving_patterns.prefill_decode.pd_router import (
        LLMPDRouter,
    )

    if not RAY_SERVE_ENABLE_HA_PROXY:
        raise ValueError(
            "build_pd_router_app requires HAProxy. Set "
            "RAY_SERVE_ENABLE_HA_PROXY=1 on the Ray cluster."
        )
    if not RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING:
        raise ValueError(
            "build_pd_router_app requires direct streaming. Set "
            "RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING=1 on the Ray cluster."
        )
    config = PDRouterServingArgs.model_validate(pd_serving_args)
    _validate_pd_router_args(config)
    options = maybe_apply_llm_deployment_config_defaults(
        {
            # A route call stays open while prefill runs, so leave the number
            # of concurrent calls effectively uncapped.
            "max_ongoing_requests": DEFAULT_MAX_ONGOING_REQUESTS,
            # A draining router replica waits for its route calls to finish.
            "graceful_shutdown_timeout_s": config.route_timeout_s,
            "ray_actor_options": {
                "num_cpus": 0,
                # The router tokenizes like the engines do, so it gets their
                # env vars. Prefill's win where both configs set one.
                "runtime_env": get_llm_serve_runtime_env(
                    _get_tokenizing_router_runtime_env(
                        config.decode_config, config.prefill_config
                    )
                ),
            },
        },
        config.ingress_deployment_config,
    )
    options.setdefault("name", "LLMRouter")
    return (
        serve.deployment(LLMPDRouter, **options)
        .bind(
            backend_app_name=config.backend_app_name,
            prefill_deployment=_get_pd_deployment_name(
                "Prefill:", config.prefill_config
            ),
            decode_deployment=_get_pd_deployment_name("Decode:", config.decode_config),
            prefill_config=config.prefill_config,
            decode_config=config.decode_config,
        )
        ._with_router_route_timeout(config.route_timeout_s)
    )
