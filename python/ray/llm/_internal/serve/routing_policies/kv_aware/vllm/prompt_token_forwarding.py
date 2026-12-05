import copy
import functools
from typing import Any, Optional

from starlette.requests import Request

from ray.llm._internal.serve.observability.logging import get_logger
from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    DYNAMO_CACHE_SALT_PREFIX,
    KV_TOKEN_KEY_HEADER,
)
from ray.llm._internal.serve.routing_policies.kv_aware.metrics import (
    TokenizationBypassOutcome,
    record_tokenization_bypass,
)
from ray.llm._internal.serve.routing_policies.kv_aware.token_channel import (
    TokenStore,
    decode_prompt_token_ids,
)

logger = get_logger(__name__)


def _is_text_content(content: Any) -> bool:
    if content is None or isinstance(content, str):
        return True
    if not isinstance(content, list):
        return False
    for block in content:
        if not isinstance(block, dict):
            return False
        block_type = block.get("type")
        if block_type == "tool_result":
            if not _is_text_content(block.get("content")):
                return False
        elif block_type in (
            "text",
            "input_text",
            "output_text",
            "refusal",
            "thinking",
            "redacted_thinking",
        ):
            field = {
                "refusal": "refusal",
                "thinking": "thinking",
                "redacted_thinking": "data",
            }.get(block_type, "text")
            if not isinstance(block.get(field), str):
                return False
        elif block_type not in ("tool_use", "tool_reference"):
            return False
    return True


def is_text_only_chat(messages: Any) -> bool:
    """Whether OpenAI or Anthropic messages can be rendered from token IDs alone.

    Tool inputs are rendered as text, but Anthropic tool results can contain
    images, so check their nested content too. Unknown block types keep normal
    engine rendering.
    """
    return isinstance(messages, list) and all(
        isinstance(message, dict) and _is_text_content(message.get("content"))
        for message in messages
    )


# TODO (jeffreywang): Support multimodal chat. Since vllm-project/vllm#48145 the
# renderer builds the engine input from the forwarded ids alone, skipping the
# chat rendering that turns images/audio into ``multi_modal_data``. The engine
# then gets placeholder tokens with no ``multi_modal_data`` to resolve them.
def inject_prompt_token_ids(
    request: Any,
    raw_request: Optional[Request],
    store: TokenStore,
) -> None:
    if raw_request is None:
        return
    token_key = raw_request.headers.get(KV_TOKEN_KEY_HEADER)
    if not token_key:
        return

    entry = store.pop(token_key)
    if entry is None:
        record_tokenization_bypass(TokenizationBypassOutcome.MISS)
        return

    try:
        token_ids = decode_prompt_token_ids(entry.payload)
    except ValueError as e:
        logger.warning(
            "Failed to decode staged prompt tokens for key %s; falling back "
            "to engine tokenization: %s",
            token_key,
            e,
        )
        record_tokenization_bypass(TokenizationBypassOutcome.INVALID)
        return
    # vLLM rejects an empty forwarded list instead of tokenizing the prompt
    # (vllm-project/vllm#55771).
    if not token_ids:
        record_tokenization_bypass(TokenizationBypassOutcome.INVALID)
        return

    kv_transfer_params = getattr(request, "kv_transfer_params", None)
    if not isinstance(kv_transfer_params, dict):
        kv_transfer_params = {}
        request.kv_transfer_params = kv_transfer_params
    kv_transfer_params["prompt_token_ids"] = token_ids
    record_tokenization_bypass(TokenizationBypassOutcome.SUCCESS)


def _install_prompt_token_forwarding(
    serving: Any,
    method_name: str,
    store: TokenStore,
) -> None:
    if serving is None:
        return
    orig = getattr(serving, method_name, None)
    if orig is None or getattr(orig, "_kv_token_channel_wrapped", False):
        return

    @functools.wraps(orig)
    async def wrapped(request: Any, raw_request: Optional[Request] = None, *args, **kw):
        effective_raw_request = kw.get("raw_request", raw_request)
        inject_prompt_token_ids(request, effective_raw_request, store)
        if "raw_request" in kw and raw_request is None:
            return await orig(request, *args, **kw)
        return await orig(request, raw_request, *args, **kw)

    wrapped._kv_token_channel_wrapped = True
    setattr(serving, method_name, wrapped)


def install_prompt_token_forwarding(
    state: Any,
    store: TokenStore,
) -> None:
    for attr_name, method_name in (
        ("openai_serving_chat", "create_chat_completion"),
        ("openai_serving_completion", "create_completion"),
        # Inject tokens after create_messages converts the request to chat.
        ("anthropic_serving_messages", "create_chat_completion"),
    ):
        _install_prompt_token_forwarding(
            getattr(state, attr_name, None),
            method_name,
            store,
        )


def namespace_cache_salt(request: Any) -> Any:
    """Return ``request`` with its cache salt namespaced for Dynamo KV routing.

    Dynamo recovers the KV namespace from BlockStored.extra_keys only when
    the salt carries the ``dynamo-cache-salt:`` prefix, while the selection
    service scores with the unprefixed salt. The salt is always prefixed, so
    distinct raw salts stay distinct even when one already carries the
    prefix. A copy is returned, so the caller's request is never mutated and
    namespacing the same request twice yields the same result. Requests
    without a salt pass through unchanged.
    """
    cache_salt = getattr(request, "cache_salt", None)
    if not cache_salt:
        return request
    namespaced = copy.copy(request)
    namespaced.cache_salt = DYNAMO_CACHE_SALT_PREFIX + cache_salt
    return namespaced


def _install_cache_salt_namespacing(
    serving: Any,
    method_name: str,
) -> None:
    if serving is None:
        return
    orig = getattr(serving, method_name, None)
    if orig is None or getattr(orig, "_kv_cache_salt_namespaced", False):
        return

    @functools.wraps(orig)
    async def wrapped(request: Any, raw_request: Optional[Request] = None, *args, **kw):
        namespaced = namespace_cache_salt(request)
        if "raw_request" in kw and raw_request is None:
            return await orig(namespaced, *args, **kw)
        return await orig(namespaced, raw_request, *args, **kw)

    wrapped._kv_cache_salt_namespaced = True
    setattr(serving, method_name, wrapped)


def install_cache_salt_namespacing(
    state: Any,
) -> None:
    """Namespace cache salts on the vLLM serving methods for KV-aware routing.

    Wraps the same serving methods as ``install_prompt_token_forwarding`` so
    the prefix applies wherever a request reaches the engine: the native
    ASGI handlers (direct streaming) and the engine's own chat/completion
    calls (the normal Serve path) both go through these methods. Only call
    on KV-aware deployments.
    """
    for attr_name, method_name in (
        ("openai_serving_chat", "create_chat_completion"),
        ("openai_serving_completion", "create_completion"),
        # Namespace after create_messages converts the request to chat.
        ("anthropic_serving_messages", "create_chat_completion"),
    ):
        _install_cache_salt_namespacing(
            getattr(state, attr_name, None),
            method_name,
        )
