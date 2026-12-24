import json
import sys

import numpy as np
import pytest

import ray
from ray.data.llm import SGLangEngineProcessorConfig, build_processor


def test_chat_template():
    chat_template = """
{% if messages[0]['role'] == 'system' %}
    {% set offset = 1 %}
{% else %}
    {% set offset = 0 %}
{% endif %}

{{ bos_token }}
{% for message in messages %}
    {% if (message['role'] == 'user') != (loop.index0 % 2 == offset) %}
        {{ raise_exception('Conversation roles must alternate user/assistant/user/assistant/...') }}
    {% endif %}

    {{ '<|im_start|>' + message['role'] + '\n' + message['content'] | trim + '<|im_end|>\n' }}
{% endfor %}

{% if add_generation_prompt %}
    {{ '<|im_start|>assistant\n' }}
{% endif %}
    """

    processor_config = SGLangEngineProcessorConfig(
        model_source="Qwen/Qwen3.5-0.8B",
        engine_kwargs=dict(
            context_length=2048,
            disable_cuda_graph=True,
        ),
        batch_size=16,
        concurrency=1,
        chat_template_stage={"enabled": True, "chat_template": chat_template},
        tokenize_stage=True,
        detokenize_stage=True,
    )

    processor = build_processor(
        processor_config,
        preprocess=lambda row: dict(
            messages=[
                {"role": "system", "content": "You are a calculator"},
                {"role": "user", "content": f"{row['id']} ** 3 = ?"},
            ],
            sampling_params=dict(
                temperature=0.3,
                max_new_tokens=50,  # SGLang uses max_new_tokens instead of max_tokens
            ),
        ),
        postprocess=lambda row: {
            "resp": row["generated_text"],
        },
    )

    ds = ray.data.range(60)
    ds = ds.map(lambda x: {"id": x["id"], "val": x["id"] + 5})
    ds = processor(ds)
    ds = ds.materialize()
    outs = ds.take_all()
    assert len(outs) == 60
    assert all("resp" in out for out in outs)


@pytest.mark.parametrize(
    "tp_size,dp_size,concurrency",
    [
        (2, 1, 2),
        (2, 2, 1),
    ],
)
@pytest.mark.requires_4GPU
def test_sglang_qwen_parallel(tp_size, dp_size, concurrency):
    """Test SGLang with Qwen model using different parallelism configurations."""
    runtime_env = {}

    processor_config = SGLangEngineProcessorConfig(
        model_source="Qwen/Qwen3.5-0.8B",
        engine_kwargs=dict(
            context_length=2048,
            tp_size=tp_size,
            dp_size=dp_size,
        ),
        runtime_env=runtime_env,
        tokenize_stage=True,
        detokenize_stage=True,
        batch_size=16,
        concurrency=concurrency,
    )

    processor = build_processor(
        processor_config,
        preprocess=lambda row: dict(
            messages=[
                {"role": "system", "content": "You are a calculator"},
                {"role": "user", "content": f"{row['id']} ** 3 = ?"},
            ],
            sampling_params=dict(
                temperature=0.3,
                max_new_tokens=50,
            ),
        ),
        postprocess=lambda row: {
            "resp": row["generated_text"],
        },
    )

    ds = ray.data.range(120)
    ds = ds.map(lambda x: {"id": x["id"], "val": x["id"] + 5})
    ds = processor(ds)
    ds = ds.materialize()

    # Verify results
    outs = ds.take_all()
    assert len(outs) == 120
    assert all("resp" in out for out in outs)


SCORE_MODEL = "Qwen/Qwen3-0.6B"
SCORE_QUERY = "Is this city the capital of France? Answer Yes or No. City: "
SCORE_ROWS = [
    {"id": 0, "query": SCORE_QUERY, "items": ["Paris", "London", "Berlin"]},
    {"id": 1, "query": "Is 7 a prime number? Answer: ", "items": ["Yes", "No"]},
]
# Compared runs use the same kernels, so their scores match closely.
SCORE_ATOL = 1e-2
MIS_ENGINE_KWARGS = dict(enable_mis=True, attention_backend="flashinfer")


@pytest.fixture(scope="module")
def score_tokenizer():
    from transformers import AutoTokenizer

    return AutoTokenizer.from_pretrained(SCORE_MODEL)


@pytest.fixture(scope="module")
def label_token_ids(score_tokenizer):
    return [
        score_tokenizer.encode(word, add_special_tokens=False)[0]
        for word in ("Yes", "No")
    ]


def _run_score(
    rows, task_kwargs, enable_mis=False, extra_engine_kwargs=None, **config_kwargs
):
    """Score `rows` with the Ray Data SGLang processor, ordered by `id`."""
    engine_kwargs = dict(context_length=2048, **(extra_engine_kwargs or {}))
    if enable_mis:
        engine_kwargs.update(MIS_ENGINE_KWARGS)
    config = SGLangEngineProcessorConfig(
        model_source=SCORE_MODEL,
        task_type="score",
        engine_kwargs=engine_kwargs,
        task_kwargs=task_kwargs,
        batch_size=4,
        concurrency=1,
        **config_kwargs,
    )
    outputs = build_processor(config)(ray.data.from_items(rows)).take_all()
    return [row["scores"] for row in sorted(outputs, key=lambda row: row["id"])]


@ray.remote(num_gpus=1)
def _score_with_engine(rows, label_token_ids, enable_mis):
    """Score `rows` text with `sglang.Engine` directly, as a reference."""
    import sglang

    engine = sglang.Engine(
        model_path=SCORE_MODEL,
        context_length=2048,
        **(MIS_ENGINE_KWARGS if enable_mis else {}),
    )
    try:
        return [
            engine.score(
                query=row["query"],
                items=row["items"],
                label_token_ids=label_token_ids,
                apply_softmax=True,
            ).scores
            for row in rows
        ]
    finally:
        engine.shutdown()


def _assert_scores_close(actual, expected):
    assert len(actual) == len(expected)
    for actual_row, expected_row in zip(actual, expected):
        np.testing.assert_allclose(
            np.asarray(actual_row), np.asarray(expected_row), atol=SCORE_ATOL
        )


@pytest.mark.parametrize("enable_mis", [False, True])
def test_sglang_score_matches_engine(label_token_ids, enable_mis):
    """Ray's tokenize stage builds the same inputs as SGLang's text path."""
    task_kwargs = dict(label_token_ids=label_token_ids, apply_softmax=True)
    scores = _run_score(SCORE_ROWS, task_kwargs, enable_mis=enable_mis)
    expected = ray.get(
        _score_with_engine.remote(SCORE_ROWS, label_token_ids, enable_mis)
    )

    _assert_scores_close(scores, expected)


@pytest.mark.parametrize("enable_mis", [False, True])
def test_sglang_score_embed_overrides(score_tokenizer, label_token_ids, enable_mis):
    """Overriding a marker with a token's own embedding scores like the token."""
    from transformers import AutoModelForCausalLM

    model = AutoModelForCausalLM.from_pretrained(SCORE_MODEL, torch_dtype="auto")
    embeddings = model.get_input_embeddings().weight.detach().float().numpy()
    del model

    marker_id = score_tokenizer.convert_tokens_to_ids("<|vision_pad|>")

    def encode(text):
        return score_tokenizer.encode(text, add_special_tokens=False)

    query_ids = encode("Is this city the capital of France? City:")
    city_ids = [encode(" Paris")[0], encode(" London")[0]]
    answer_ids = encode(" Answer:")

    rows = [
        # The reference row scores the city tokens themselves.
        {
            "id": 0,
            "query_token_ids": query_ids,
            "item_token_ids": [[city_id] + answer_ids for city_id in city_ids],
            "query_embed_overrides": None,
            "item_embed_overrides": [None, None],
        },
        # The override row replaces a query token and the first item's city
        # token with markers, overridden by the original tokens' embeddings.
        {
            "id": 1,
            "query_token_ids": query_ids[:-1] + [marker_id],
            "item_token_ids": [
                [marker_id] + answer_ids,
                [city_ids[1]] + answer_ids,
            ],
            "query_embed_overrides": embeddings[[query_ids[-1]]],
            "item_embed_overrides": [embeddings[[city_ids[0]]], None],
        },
    ]
    task_kwargs = dict(
        label_token_ids=label_token_ids,
        apply_softmax=True,
        embed_override_token_id=marker_id,
    )
    reference, overridden = _run_score(
        rows, task_kwargs, enable_mis=enable_mis, tokenize_stage=False
    )

    _assert_scores_close([overridden], [reference])


@pytest.mark.parametrize("enable_mis", [False, True])
def test_sglang_score_extraction(score_tokenizer, label_token_ids, enable_mis):
    """Each anchor scores like the item truncated right after that anchor."""
    anchor_id = score_tokenizer.convert_tokens_to_ids("<|vision_pad|>")

    def encode(text):
        return score_tokenizer.encode(text, add_special_tokens=False)

    query_ids = score_tokenizer.encode(SCORE_QUERY)
    paris, london, berlin = encode(" Paris"), encode(" London"), encode(" Berlin")
    items = [
        paris + [anchor_id] + london + [anchor_id],
        berlin + [anchor_id],
    ]
    rows = [{"id": 0, "query_token_ids": query_ids, "item_token_ids": items}]
    # SGLang requires both for score extraction.
    engine_kwargs = dict(disable_radix_cache=True, chunked_prefill_size=-1)
    extracted = _run_score(
        rows,
        dict(
            label_token_ids=label_token_ids,
            apply_softmax=True,
            score_extraction_token_id=anchor_id,
        ),
        enable_mis=enable_mis,
        extra_engine_kwargs=engine_kwargs,
        tokenize_stage=False,
    )[0]

    # Causal attention: the score at an anchor depends only on the tokens
    # before it, so it equals plain scoring of the item cut at that anchor.
    prefixes = [paris + [anchor_id], items[0], items[1]]
    reference_rows = [
        {"id": 0, "query_token_ids": query_ids, "item_token_ids": prefixes}
    ]
    # Same engine settings as above, so only extraction differs.
    reference = _run_score(
        reference_rows,
        dict(label_token_ids=label_token_ids, apply_softmax=True),
        enable_mis=enable_mis,
        extra_engine_kwargs=engine_kwargs,
        tokenize_stage=False,
    )[0]

    assert [len(anchors) for anchors in extracted] == [2, 1]
    _assert_scores_close(
        [*extracted[0], *extracted[1]], [reference[0], reference[1], reference[2]]
    )


EMBED_MODEL = "Qwen/Qwen3-Embedding-0.6B"
EMBED_PROMPTS = ["What is the capital of France?", "Ray scales Python.", "Hi"]
EMBED_DIMENSIONS = 256
EMBED_ENGINE_KWARGS = dict(
    context_length=2048,
    # Leave room for the reference engine, which starts right after the
    # processor's.
    mem_fraction_static=0.4,
    # Qwen3-Embedding supports Matryoshka dimensions, but its HF config doesn't
    # say so, and SGLang rejects `dimensions` without it.
    json_model_override_args=json.dumps(
        {"is_matryoshka": True, "matryoshka_dimensions": [EMBED_DIMENSIONS]}
    ),
)


@ray.remote(num_gpus=1)
def _embed_with_engine(prompts, dimensions):
    """Embed `prompts` with `sglang.Engine` directly, as a reference."""
    import sglang

    engine = sglang.Engine(
        model_path=EMBED_MODEL, is_embedding=True, **EMBED_ENGINE_KWARGS
    )
    try:
        outputs = [engine.encode(prompt=p, dimensions=dimensions) for p in prompts]
        return [
            (output["embedding"], output["meta_info"]["prompt_tokens"])
            for output in outputs
        ]
    finally:
        engine.shutdown()


def test_sglang_embed_matches_engine():
    """The embed task returns the embeddings `Engine.encode` returns."""
    rows = [
        {"id": i, "prompt": prompt, "embed_params": {"dimensions": EMBED_DIMENSIONS}}
        for i, prompt in enumerate(EMBED_PROMPTS)
    ]
    config = SGLangEngineProcessorConfig(
        model_source=EMBED_MODEL,
        task_type="embed",
        engine_kwargs=EMBED_ENGINE_KWARGS,
        batch_size=4,
        concurrency=1,
    )
    outputs = build_processor(config)(ray.data.from_items(rows)).take_all()
    outputs = sorted(outputs, key=lambda row: row["id"])
    expected = ray.get(_embed_with_engine.remote(EMBED_PROMPTS, EMBED_DIMENSIONS))

    assert len(outputs) == len(expected)
    for output, (expected_embedding, expected_tokens) in zip(outputs, expected):
        actual = output["embeddings"]
        expected_embedding = np.asarray(expected_embedding, dtype=np.float32)
        assert actual.dtype == np.float32
        assert actual.shape == expected_embedding.shape == (EMBED_DIMENSIONS,)
        # Batching changes bf16 kernels slightly, so compare directions.
        cosine = np.dot(actual, expected_embedding) / (
            np.linalg.norm(actual) * np.linalg.norm(expected_embedding)
        )
        assert cosine > 0.999
        assert output["num_input_tokens"] == expected_tokens


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
