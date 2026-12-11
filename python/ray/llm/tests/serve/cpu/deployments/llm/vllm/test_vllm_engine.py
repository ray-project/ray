import sys

import pytest
from starlette.responses import JSONResponse
from vllm.entrypoints.serve.exception_handling.error_response import (
    create_error_response,
)
from vllm.exceptions import VLLMValidationError

from ray.llm._internal.serve.core.configs.openai_api_models import (
    ErrorResponse,
    RerankRequest,
    RerankResponse,
)
from ray.llm._internal.serve.engines.vllm.vllm_engine import VLLMEngine


class _FakeServingScores:
    """Stands in for vLLM's ServingScores, which answers both score and rerank."""

    create_error_response = staticmethod(create_error_response)

    def __init__(self, exc=None):
        self.requests = []
        self._exc = exc

    async def __call__(self, request, raw_request=None):
        self.requests.append(request)
        if self._exc is not None:
            raise self._exc
        return JSONResponse(
            content={
                "id": "rerank-1",
                "model": request.model,
                "usage": {"prompt_tokens": 7, "total_tokens": 7},
                "results": [
                    {"index": 1, "document": {"text": "b"}, "relevance_score": 0.9},
                    {"index": 0, "document": {"text": "a"}, "relevance_score": 0.1},
                ],
            }
        )


def _engine(serving_scores):
    engine = VLLMEngine.__new__(VLLMEngine)
    engine._oai_serving_scores = serving_scores
    return engine


@pytest.mark.asyncio
async def test_rerank_is_served_by_the_scoring_handler():
    serving_scores = _FakeServingScores()
    request = RerankRequest(model="m", query="q", documents=["a", "b"])

    responses = [r async for r in _engine(serving_scores).rerank(request)]

    assert serving_scores.requests == [request]
    assert len(responses) == 1
    assert isinstance(responses[0], RerankResponse)
    assert [r.index for r in responses[0].results] == [1, 0]


@pytest.mark.asyncio
async def test_rerank_on_a_model_without_scoring_is_an_error():
    request = RerankRequest(model="m", query="q", documents=["a"])

    responses = [r async for r in _engine(None).rerank(request)]

    assert len(responses) == 1
    assert isinstance(responses[0], ErrorResponse)
    assert responses[0].error.code == 400
    assert "rerank" in responses[0].error.message


@pytest.mark.parametrize(
    "exc", [ValueError("bad request"), VLLMValidationError("bad", parameter="p")]
)
@pytest.mark.asyncio
async def test_rerank_bad_request_is_400(exc):
    request = RerankRequest(model="m", query="q", documents=["a"])

    responses = [r async for r in _engine(_FakeServingScores(exc)).rerank(request)]

    assert [r.error.code for r in responses] == [400]


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
