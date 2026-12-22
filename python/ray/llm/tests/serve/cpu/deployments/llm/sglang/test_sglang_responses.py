import sys

import pytest

from ray.llm._internal.serve.engines.sglang import SGLangServer


@pytest.mark.parametrize("text", ["    return 42\n", " hello", "\n", "hello"])
def test_non_streaming_preserves_generated_text(text):
    metadata = SGLangServer._extract_generation_metadata({"text": text})
    assert metadata["text"] == text


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
