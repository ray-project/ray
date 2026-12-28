"""KV-aware P/D deployed from a Serve config file: two prefill and two decode
replicas behind two router replicas and HAProxy."""

import json
import sys

import pytest
import requests

import ray
from ray import serve
from ray._common.test_utils import wait_for_condition
from ray.serve._private.constants import (
    RAY_SERVE_HAPROXY_INGRESS_REQUEST_ROUTER_BUFSIZE,
)
from ray.serve.schema import ApplicationStatus

from utils import (
    PD_URL,
    load_pd_config,
    shutdown_serve_and_wait_for_controller,
    wait_for_pd_ready,
)


def _post(route, **body):
    response = requests.post(f"{PD_URL}{route}", json=body, timeout=120)
    assert response.status_code == 200, response.text
    return response.json()


@pytest.mark.requires_4GPU
class TestPDKVServeConfig:
    @pytest.fixture(scope="class")
    def model(self):
        config, model = load_pd_config("serve_pd_kv_router.yaml")
        if not ray.is_initialized():
            ray.init(address="auto")
        shutdown_serve_and_wait_for_controller()
        serve.start()
        serve.context._get_global_client().deploy_apps(config)
        wait_for_condition(
            lambda: all(
                app.status == ApplicationStatus.RUNNING
                for app in serve.status().applications.values()
            )
            and len(serve.status().applications) == len(config.applications),
            timeout=600,
            retry_interval_ms=1000,
        )
        wait_for_pd_ready(model)
        yield model
        shutdown_serve_and_wait_for_controller()

    def test_streamed_completion(self, model):
        with requests.post(
            f"{PD_URL}/v1/completions",
            json={
                "model": model,
                "prompt": "The capital of France is",
                "max_tokens": 8,
                "temperature": 0,
                "stream": True,
            },
            stream=True,
            timeout=120,
        ) as response:
            assert response.status_code == 200
            chunks = [
                json.loads(line[6:])["choices"][0]["text"]
                for line in response.iter_lines(decode_unicode=True)
                if line.startswith("data: {")
            ]
        assert len(chunks) > 1
        assert "Paris" in "".join(chunks)

    def test_chat_completion(self, model):
        response = _post(
            "/v1/chat/completions",
            model=model,
            messages=[
                {
                    "role": "user",
                    "content": "What is the capital of France? "
                    "Answer with the city name only.",
                }
            ],
            max_tokens=32,
            temperature=0,
            chat_template_kwargs={"enable_thinking": False},
        )
        assert "Paris" in response["choices"][0]["message"]["content"]

    def test_long_prompt(self, model):
        """The KV transfer params of a prompt that nearly fills the context
        window fit in the header that carries them to decode."""
        response = _post(
            "/v1/completions",
            model=model,
            prompt=" ".join(str(i) for i in range(1, 801)),
            max_tokens=4,
            temperature=0,
        )
        assert response["usage"]["prompt_tokens"] > 3000
        assert "801" in response["choices"][0]["text"]

    def test_decode_only_requests(self, model):
        """A decode replica serves the requests the router doesn't split by
        itself."""
        response = requests.get(f"{PD_URL}/v1/models", timeout=30)
        assert response.status_code == 200
        assert model in [m["id"] for m in response.json()["data"]]

        batch = _post(
            "/v1/completions",
            model=model,
            prompt=["The capital of France is", "The capital of Japan is"],
            max_tokens=8,
            temperature=0,
        )
        first, second = sorted(batch["choices"], key=lambda choice: choice["index"])
        assert "Paris" in first["text"]
        assert "Tokyo" in second["text"]

    def test_truncated_body_rejected(self, model):
        """A body larger than HAProxy's routing buffer gets a 413."""
        response = requests.post(
            f"{PD_URL}/v1/completions",
            json={
                "model": model,
                "prompt": "The capital of France is",
                "padding": "x"
                * (RAY_SERVE_HAPROXY_INGRESS_REQUEST_ROUTER_BUFSIZE + 1024),
            },
            timeout=120,
        )
        assert response.status_code == 413, response.text
        assert "RAY_SERVE_HAPROXY_INGRESS_REQUEST_ROUTER_BUFSIZE" in response.text


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
