import sys

import pytest

from ray.llm._internal.serve.core.configs.openai_api_models import ChatCompletionRequest
from ray.llm._internal.serve.engines.sglang import SGLangServer


@pytest.mark.parametrize(
    "limits, expected",
    [
        ({}, None),
        ({"max_tokens": 11}, 11),
        ({"max_completion_tokens": 7}, 7),
        ({"max_completion_tokens": 7, "max_tokens": 11}, 7),
        ({"max_completion_tokens": None, "max_tokens": 11}, 11),
        ({"max_completion_tokens": 0, "max_tokens": 11}, 0),
    ],
)
def test_chat_output_limit(limits, expected):
    request = ChatCompletionRequest(
        model="test", messages=[{"role": "user", "content": "hello"}], **limits
    )
    params = SGLangServer._build_sampling_params(request)
    if expected is None:
        assert "max_new_tokens" not in params
    else:
        assert params["max_new_tokens"] == expected


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
