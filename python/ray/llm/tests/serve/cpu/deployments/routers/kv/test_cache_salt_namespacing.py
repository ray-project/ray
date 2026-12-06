"""Cache-salt namespacing for Dynamo KV routing: the serving-method wrapper
prefixes a salted request's cache salt before vLLM sees it."""

import sys
from types import SimpleNamespace

import pytest

from ray.llm._internal.serve.routing_policies.kv_aware.constants import (
    DYNAMO_CACHE_SALT_PREFIX,
)
from ray.llm._internal.serve.routing_policies.kv_aware.vllm.prompt_token_forwarding import (
    install_cache_salt_namespacing,
    namespace_cache_salt,
)


def _salted_request(cache_salt):
    return SimpleNamespace(cache_salt=cache_salt)


class TestNamespaceCacheSalt:
    def test_salted_request_is_copied_with_prefix(self):
        request = _salted_request("tenant-a")
        namespaced = namespace_cache_salt(request)
        assert namespaced is not request
        assert namespaced.cache_salt == DYNAMO_CACHE_SALT_PREFIX + "tenant-a"
        assert request.cache_salt == "tenant-a"

    def test_prefix_leading_salt_stays_distinct(self):
        """A raw salt that already carries the prefix is prefixed again, so it
        never collides with the salt the prefix was stripped from."""
        request = _salted_request(DYNAMO_CACHE_SALT_PREFIX + "tenant-a")
        namespaced = namespace_cache_salt(request)
        assert namespaced.cache_salt == (
            DYNAMO_CACHE_SALT_PREFIX + DYNAMO_CACHE_SALT_PREFIX + "tenant-a"
        )

    def test_namespacing_same_request_twice_is_stable(self):
        """The caller's request is never mutated, so a second pass over the
        same object yields the same namespaced salt."""
        request = _salted_request("tenant-a")
        first = namespace_cache_salt(request)
        second = namespace_cache_salt(request)
        assert first.cache_salt == second.cache_salt == (
            DYNAMO_CACHE_SALT_PREFIX + "tenant-a"
        )
        assert request.cache_salt == "tenant-a"

    @pytest.mark.parametrize("cache_salt", [None, ""])
    def test_unsalted_request_passes_through(self, cache_salt):
        request = _salted_request(cache_salt)
        assert namespace_cache_salt(request) is request

    def test_request_without_salt_field_passes_through(self):
        request = SimpleNamespace()
        assert namespace_cache_salt(request) is request


class _FakeServing:
    """A vLLM serving object stand-in recording the requests it receives."""

    def __init__(self):
        self.seen = []
        self.seen_raw = []

    async def create_chat_completion(self, request, raw_request=None, *args, **kw):
        self.seen.append(request)
        self.seen_raw.append(kw.get("raw_request", raw_request))
        return "chat-ok"

    async def create_completion(self, request, raw_request=None, *args, **kw):
        self.seen.append(request)
        self.seen_raw.append(kw.get("raw_request", raw_request))
        return "completion-ok"


def _fake_state():
    return SimpleNamespace(
        openai_serving_chat=_FakeServing(),
        openai_serving_completion=_FakeServing(),
        anthropic_serving_messages=_FakeServing(),
    )


class TestInstallCacheSaltNamespacing:
    @pytest.mark.asyncio
    async def test_chat_request_reaches_engine_namespaced(self):
        state = _fake_state()
        install_cache_salt_namespacing(state)
        request = _salted_request("tenant-a")

        result = await state.openai_serving_chat.create_chat_completion(request)

        assert result == "chat-ok"
        assert len(state.openai_serving_chat.seen) == 1
        assert state.openai_serving_chat.seen[0].cache_salt == (
            DYNAMO_CACHE_SALT_PREFIX + "tenant-a"
        )
        assert request.cache_salt == "tenant-a"

    @pytest.mark.asyncio
    async def test_raw_request_kwarg_still_reaches_engine(self):
        state = _fake_state()
        install_cache_salt_namespacing(state)
        sentinel = object()

        await state.openai_serving_chat.create_chat_completion(
            _salted_request("tenant-a"), raw_request=sentinel
        )

        assert state.openai_serving_chat.seen_raw[0] is sentinel

    @pytest.mark.asyncio
    async def test_completion_and_anthropic_methods_wrapped(self):
        state = _fake_state()
        install_cache_salt_namespacing(state)

        await state.openai_serving_completion.create_completion(
            _salted_request("tenant-a")
        )
        await state.anthropic_serving_messages.create_chat_completion(
            _salted_request("tenant-b")
        )

        assert state.openai_serving_completion.seen[0].cache_salt == (
            DYNAMO_CACHE_SALT_PREFIX + "tenant-a"
        )
        assert state.anthropic_serving_messages.seen[0].cache_salt == (
            DYNAMO_CACHE_SALT_PREFIX + "tenant-b"
        )

    @pytest.mark.asyncio
    async def test_install_is_idempotent(self):
        """Installing twice wraps once: the engine still sees one prefix."""
        state = _fake_state()
        install_cache_salt_namespacing(state)
        install_cache_salt_namespacing(state)

        await state.openai_serving_chat.create_chat_completion(
            _salted_request("tenant-a")
        )

        assert state.openai_serving_chat.seen[0].cache_salt == (
            DYNAMO_CACHE_SALT_PREFIX + "tenant-a"
        )

    @pytest.mark.asyncio
    async def test_unsalted_request_passes_through_wrapper(self):
        state = _fake_state()
        install_cache_salt_namespacing(state)
        request = _salted_request(None)

        await state.openai_serving_chat.create_chat_completion(request)

        assert state.openai_serving_chat.seen[0] is request

    def test_install_skips_missing_serving_objects(self):
        install_cache_salt_namespacing(SimpleNamespace())
        install_cache_salt_namespacing(None)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
