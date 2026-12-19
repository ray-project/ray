"""The base class for SGLang batch tasks."""

from typing import TYPE_CHECKING, Any, ClassVar, Dict, Optional, Tuple, Type

from pydantic import BaseModel

from ray.llm._internal.batch.processor.utils import build_cpu_stage_map_kwargs
from ray.llm._internal.batch.stages.base import StatefulStage
from ray.llm._internal.batch.stages.configs import (
    ChatTemplateStageConfig,
    DetokenizeStageConfig,
    TokenizerStageConfig,
    resolve_stage_config,
)

if TYPE_CHECKING:
    from ray.llm._internal.batch.processor.sglang_engine_proc import (
        SGLangEngineProcessorConfig,
    )

_STAGE_CONFIG_CLS = {
    "chat_template_stage": ChatTemplateStageConfig,
    "tokenize_stage": TokenizerStageConfig,
    "detokenize_stage": DetokenizeStageConfig,
}


class _SGLangTask:
    """A task the SGLang processor can run, such as generate.

    A task declares its input columns and config rules as class attributes,
    and implements `prepare_request` and `run`. The class methods run on the
    driver when the processor is built; instances run in the engine stage.
    """

    # Input columns the task requires, and their descriptions.
    required_input_keys: ClassVar[Dict[str, str]] = {}
    # Input columns the task can use, and their descriptions.
    optional_input_keys: ClassVar[Dict[str, str]] = {}
    # Column with per-row parameters, passed to `prepare_request` as `params`
    # and added to the output as the `params` column.
    params_column: ClassVar[Optional[str]] = None
    # Stages the task can't use. They're turned off, and enabling one raises.
    unsupported_stages: ClassVar[Tuple[str, ...]] = ()
    # Validates `task_kwargs`. If None, the task takes no `task_kwargs`.
    options_model: ClassVar[Optional[Type[BaseModel]]] = None

    @classmethod
    def prepare_config(
        cls, config: "SGLangEngineProcessorConfig"
    ) -> "SGLangEngineProcessorConfig":
        """Apply the task's rules to the config and return the updated copy."""
        if cls.options_model is not None:
            task_kwargs = cls.options_model(**config.task_kwargs).model_dump()
        elif config.task_kwargs:
            raise ValueError(
                f"task_type={config.task_type!r} takes no task_kwargs, got "
                f"{sorted(config.task_kwargs)}."
            )
        else:
            task_kwargs = {}

        update: Dict[str, Any] = {"task_kwargs": task_kwargs}
        for stage in cls.unsupported_stages:
            if (
                stage in config.model_fields_set
                and resolve_stage_config(
                    getattr(config, stage), _STAGE_CONFIG_CLS[stage]
                ).enabled
            ):
                raise ValueError(
                    f"task_type={config.task_type!r} doesn't support {stage}."
                )
            update[stage] = False

        update["engine_kwargs"] = cls.resolve_engine_kwargs(config.engine_kwargs)

        return config.model_copy(update=update)

    @classmethod
    def resolve_engine_kwargs(cls, engine_kwargs: Dict[str, Any]) -> Dict[str, Any]:
        """Return the kwargs to create the `sglang.Engine` with.

        The processor calls this when it's built, so conflicts fail early, and
        the engine stage calls it again before it creates the engine. By
        default, the engine gets token IDs from the tokenize stage, so it skips
        its tokenizer unless `skip_tokenizer_init` is set.

        Args:
            engine_kwargs: The user's engine kwargs. They aren't modified.

        Returns:
            A new dict with the task's engine kwargs applied.

        Raises:
            ValueError: If the user's engine kwargs conflict with the task.
        """
        return {"skip_tokenizer_init": True, **engine_kwargs}

    @classmethod
    def build_tokenize_stage(
        cls, config: "SGLangEngineProcessorConfig", stage_cfg: TokenizerStageConfig
    ) -> StatefulStage:
        """Build the tokenize stage. By default, it tokenizes the prompt."""
        from ray.llm._internal.batch.stages import TokenizeStage

        return TokenizeStage(
            fn_constructor_kwargs=dict(
                model=stage_cfg.model_source,
                trust_remote_code=config.engine_kwargs.get("trust_remote_code", False),
            ),
            map_batches_kwargs=build_cpu_stage_map_kwargs(stage_cfg),
        )

    @classmethod
    def validate_model(
        cls, config: "SGLangEngineProcessorConfig", hf_config: Any
    ) -> None:
        """Check the prepared config against the model. By default, a no-op.

        Args:
            config: The config returned by `prepare_config`.
            hf_config: The model's Hugging Face config, or None if unavailable.
        """

    def __init__(self, engine_kwargs: Dict[str, Any], **task_kwargs: Any):
        """Set up the task in the engine stage.

        Args:
            engine_kwargs: The kwargs the `sglang.Engine` is created with.
            **task_kwargs: The validated `task_kwargs` from the config.
        """
        self.engine_kwargs = engine_kwargs
        self.task_kwargs = task_kwargs

    def prepare_request(
        self, row: Dict[str, Any], params: Optional[Dict[str, Any]]
    ) -> Any:
        """Build the engine request for one row.

        Args:
            row: The input row.
            params: The row's `params_column` value, or None.

        Returns:
            The request that `run` takes.
        """
        raise NotImplementedError

    async def run(self, engine: Any, request: Any) -> Dict[str, Any]:
        """Run one request on the engine and return its output columns."""
        raise NotImplementedError


def require_engine_kwargs(
    task_type: str, engine_kwargs: Dict[str, Any], **required: Any
) -> Dict[str, Any]:
    """Return a copy of `engine_kwargs` with the `required` values set.

    Args:
        task_type: The task name, used in the error message.
        engine_kwargs: The user's engine kwargs. They aren't modified.
        **required: The engine kwargs the task requires, with their values.

    Returns:
        A new dict with the `required` values set.

    Raises:
        ValueError: If the user set a required key to a different value.
    """
    for key, value in required.items():
        if key in engine_kwargs and engine_kwargs[key] != value:
            raise ValueError(
                f"task_type={task_type!r} requires engine_kwargs[{key!r}]="
                f"{value!r}, got {engine_kwargs[key]!r}."
            )
    return {**engine_kwargs, **required}
