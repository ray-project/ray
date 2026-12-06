"""KV-aware P/D with LoRA adapters through HAProxy: two prefill and two decode
replicas behind a router."""

import sys
import uuid

import pytest

from ray import serve

from utils import (
    deploy_pd_apps,
    pd_completion,
    wait_for_pd_ready,
    wait_until_pd_cached,
)


def cached_tokens(response):
    """Prompt tokens the P replica served out of its prefix cache, which the D
    replica reports as the request's."""
    return response["usage"]["prompt_tokens_details"]["cached_tokens"]


@pytest.mark.requires_4GPU
class TestPDKvLora:
    @pytest.fixture(scope="class")
    def base_model(self):
        model = deploy_pd_apps("serve_pd_kv_lora.yaml")
        yield model
        serve.shutdown()

    @pytest.mark.parametrize("adapter", ["adapter-a", "adapter-b"])
    def test_adapter_kv_cache_affinity(self, base_model, adapter):
        """Both stages run with the adapter, and a repeated adapter prompt
        returns to the P replica that cached it."""
        model = f"{base_model}:{adapter}"
        # A replica downloads an adapter on its first request for it, which
        # can outlast the routing timeout.
        wait_for_pd_ready(model)
        prompt = (
            f"Case {uuid.uuid4().hex}: " + "Describe the water cycle in detail. " * 8
        )
        first, picks = pd_completion(model, prompt)
        assert first["model"] == model
        assert cached_tokens(first) == 0

        wait_until_pd_cached("prefill", prompt, picks["prefill"], lora_name=model)
        second, second_picks = pd_completion(model, prompt)
        assert second_picks["prefill"] == picks["prefill"]
        assert cached_tokens(second) > 0


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
