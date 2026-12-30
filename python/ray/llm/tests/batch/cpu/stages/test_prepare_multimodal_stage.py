import asyncio
import sys

import aiohttp.web
import pytest
import torch
from aiohttp.test_utils import TestServer

import ray.data
from ray.data.llm import vLLMEngineProcessorConfig
from ray.llm._internal.batch.processor import ProcessorBuilder
from ray.llm._internal.batch.stages.prepare_multimodal_stage import (
    PrepareMultimodalUDF,
)


@pytest.mark.parametrize(
    ("model_config_kwargs", "expected_dtype"),
    [
        ({"model": "Qwen/Qwen2.5-VL-3B-Instruct"}, torch.float32),
        ({"model": "Qwen/Qwen2.5-VL-3B-Instruct", "dtype": None}, torch.float32),
        ({"model": "Qwen/Qwen2.5-VL-3B-Instruct", "dtype": "auto"}, torch.float32),
        (
            {"model": "Qwen/Qwen2.5-VL-3B-Instruct", "dtype": "bfloat16"},
            torch.bfloat16,
        ),
    ],
)
def test_prepare_multimodal_udf_uses_cpu_safe_model_config_dtype(
    model_config_kwargs, expected_dtype
):
    udf = PrepareMultimodalUDF(
        data_column="__data",
        expected_input_keys=["messages"],
        model_config_kwargs=model_config_kwargs,
        chat_template_content_format="string",
    )

    assert udf.model_config.dtype == expected_dtype


@pytest.mark.asyncio
async def test_prepare_multimodal_udf_image_url(image_asset):
    image_url, _ = image_asset
    udf = PrepareMultimodalUDF(
        data_column="__data",
        expected_input_keys=["messages"],
        model_config_kwargs={"model": "Qwen/Qwen2.5-VL-3B-Instruct"},
        chat_template_content_format="string",
    )

    batch = {
        "__data": [
            {
                "messages": [
                    {"role": "system", "content": "You are a helpful assistant."},
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "text",
                                "text": "Describe this image in 10 words.",
                            },
                            {
                                "type": "image_url",
                                "image_url": {"url": image_url},
                                "uuid": "image-1-id",
                            },
                            {
                                "type": "image_url",
                                "image_url": {"url": image_url},
                                "uuid": "image-2-id",
                            },
                        ],
                    },
                ]
            }
        ]
    }

    results = []
    async for result in udf(batch):
        results.append(result["__data"][0])

    assert len(results) == 1
    assert "multimodal_data" in results[0]
    assert len(results[0]["multimodal_data"]["image"]) == 2
    assert "multimodal_uuids" in results[0]
    assert results[0]["multimodal_uuids"] == {"image": ["image-1-id", "image-2-id"]}
    assert "messages" in results[0]


@pytest.mark.asyncio
async def test_prepare_multimodal_udf_pil_image(image_asset):
    _, image_pil = image_asset

    udf = PrepareMultimodalUDF(
        data_column="__data",
        expected_input_keys=["messages"],
        model_config_kwargs={"model": "Qwen/Qwen2.5-VL-3B-Instruct"},
        chat_template_content_format="string",
    )

    batch = {
        "__data": [
            {
                "messages": [
                    {"role": "system", "content": "You are a helpful assistant."},
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "text",
                                "text": "Describe this image in 10 words.",
                            },
                            {
                                "type": "image_pil",
                                "image_pil": image_pil,
                            },
                        ],
                    },
                ]
            }
        ]
    }

    results = []
    async for result in udf(batch):
        results.append(result["__data"][0])

    assert len(results) == 1
    assert "multimodal_data" in results[0]
    assert "messages" in results[0]


@pytest.mark.asyncio
async def test_prepare_multimodal_udf_no_multimodal_content():
    """
    Multimodal stage should proceed as normal if there is no multimodal content provided in messages.
    """
    udf = PrepareMultimodalUDF(
        data_column="__data",
        expected_input_keys=["messages"],
        model_config_kwargs={"model": "Qwen/Qwen2.5-VL-3B-Instruct"},
        chat_template_content_format="string",
    )

    batch = {
        "__data": [
            {
                "messages": [
                    {"role": "system", "content": "You are a helpful assistant."},
                    {"role": "user", "content": "Hello, how are you?"},
                ]
            }
        ]
    }

    results = []
    async for result in udf(batch):
        results.append(result["__data"][0])

    assert len(results) == 1
    assert "multimodal_data" in results[0]
    assert results[0]["multimodal_data"] is None
    assert "messages" in results[0]


@pytest.fixture
async def media_server():
    """Serves a corrupt image. Any other path is a 404."""

    async def corrupt(request):
        return aiohttp.web.Response(body=b"not an image", content_type="image/jpeg")

    app = aiohttp.web.Application()
    app.router.add_get("/corrupt.jpg", corrupt)
    server = TestServer(app)
    await server.start_server()
    yield server
    await server.close()


@pytest.mark.asyncio
async def test_prepare_multimodal_row_errors(
    model_smolvlm_256m, image_asset, media_server
):
    """With should_continue_on_error, a row with bad media doesn't fail the others."""

    def row(row_id, *urls):
        content = [{"type": "text", "text": "Hi"}]
        content += [{"type": "image_url", "image_url": {"url": url}} for url in urls]
        return {"id": row_id, "messages": [{"role": "user", "content": content}]}

    def signed_url(path):
        return str(media_server.make_url(f"{path}?X-Amz-Signature=secret"))

    rows = [
        row(0, image_asset[0]),
        row(1, signed_url("/missing.jpg")),
        row(2, signed_url("/corrupt.jpg")),
        row(3),
    ]

    def build(should_continue_on_error):
        processor = ProcessorBuilder.build(
            vLLMEngineProcessorConfig(
                model_source=model_smolvlm_256m,
                should_continue_on_error=should_continue_on_error,
                batch_size=1,
                prepare_multimodal_stage=True,
                tokenize_stage=False,
                detokenize_stage=False,
            ),
            postprocess=lambda row: {"id": row["id"], "prompt": row["prompt"]},
        )
        # The engine needs a GPU. The chat template stage skips failed rows the
        # same way.
        del processor.stages["vLLMEngineStage"]
        # Rows 2 and 3 share an output block, so a failed row has to have the same
        # Arrow type as a row without media.
        return processor(ray.data.from_items(rows, override_num_blocks=2))

    results = await asyncio.to_thread(build(should_continue_on_error=True).take_all)

    errors = {row["id"]: row["__inference_error__"] for row in results}
    assert errors == {
        0: "",
        1: "Failed to prepare multimodal input: ClientResponseError (HTTP 404)",
        2: "Failed to prepare multimodal input: UnidentifiedImageError",
        3: "",
    }
    assert all(row["prompt"] for row in results if not errors[row["id"]])
    assert "secret" not in str(results)

    with pytest.raises(ray.exceptions.RayTaskError):
        await asyncio.to_thread(build(should_continue_on_error=False).take_all)


def test_prepare_multimodal_udf_expected_keys():
    udf = PrepareMultimodalUDF(
        data_column="__data",
        expected_input_keys=["messages"],
        model_config_kwargs={"model": "Qwen/Qwen2.5-VL-3B-Instruct"},
        chat_template_content_format="string",
    )
    assert udf.expected_input_keys == {"messages"}


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
