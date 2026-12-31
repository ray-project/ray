import asyncio
import json
import sys
from unittest.mock import AsyncMock, call, patch

import aiohttp
import aiohttp.web
import aiohttp.web_exceptions
import numpy as np
import pytest
from aiohttp.test_utils import TestServer

import ray.data
from ray.llm._internal.batch.processor import ProcessorBuilder
from ray.llm._internal.batch.processor.http_request_proc import (
    HttpRequestProcessorConfig,
)
from ray.llm._internal.batch.stages.http_request_stage import (
    HttpRequestUDF,
    NumpyEncoder,
)


@pytest.fixture
def mock_response():
    mock = AsyncMock()
    mock.json = AsyncMock(return_value={"response": "test"})
    return mock


@pytest.fixture
def mock_session(mock_response):
    session = AsyncMock()
    session.post.return_value.__aenter__.return_value = mock_response
    session_cm = AsyncMock()
    session_cm.__aenter__.return_value = session
    return session_cm


@pytest.mark.asyncio
async def test_http_request_udf_basic(mock_session):
    udf = HttpRequestUDF(
        data_column="__data",
        expected_input_keys=["payload"],
        url="http://test.com/api",
        additional_header={"Authorization": "Bearer 1234567890"},
        qps=None,
        session_factory=lambda: mock_session,  # noqa: E731
    )

    batch = {"__data": [{"payload": {"text": "hello", "metadata": "test"}}]}

    async for result in udf(batch):
        assert result["__data"][0]["http_response"]["response"] == "test"

    mock_session.__aenter__.return_value.post.assert_called_once_with(
        "http://test.com/api",
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer 1234567890",
        },
        data=json.dumps({"text": "hello", "metadata": "test"}),
    )


@pytest.fixture
def events(mock_session):
    """Records each sleep's length and each time a request is sent."""
    events = []
    response = mock_session.__aenter__.return_value.post.return_value

    def send(*args, **kwargs):
        events.append("send")
        return response

    # AsyncMock runs the side effect when the call is awaited, not when it's made.
    mock_session.__aenter__.return_value.post.side_effect = send
    with patch("asyncio.sleep", side_effect=lambda s: events.append(round(s, 1))):
        yield events


@pytest.mark.asyncio
async def test_http_request_udf_with_qps(mock_session, events):
    udf = HttpRequestUDF(
        data_column="__data",
        expected_input_keys=["payload"],
        url="http://test.com/api",
        qps=2,
        session_factory=lambda: mock_session,  # noqa: E731
    )

    results = []
    for _ in range(2):
        batch = {
            "__data": [{"payload": {"text": "hello1"}}, {"payload": {"text": "hello2"}}]
        }
        async for result in udf(batch):
            results.extend(result["__data"])

    assert len(results) == 4
    # Each request is sent on its own turn, and batches share the schedule. The mocked
    # sleep takes no time, so the waits add up.
    assert events == [0.0, "send", 0.5, "send", 1.0, "send", 1.5, "send"]


@pytest.mark.asyncio
async def test_http_request_udf_retry_counts_toward_qps(
    mock_session, mock_response, events
):
    post = mock_session.__aenter__.return_value.post
    post.return_value.__aenter__.side_effect = [asyncio.TimeoutError(), mock_response]
    udf = HttpRequestUDF(
        data_column="__data",
        expected_input_keys=["payload"],
        url="http://test.com/api",
        qps=2,
        max_retries=1,
        base_retry_wait_time_in_s=0.1,
        session_factory=lambda: mock_session,  # noqa: E731
    )

    async for _ in udf({"__data": [{"payload": {"text": "hello"}}]}):
        pass

    # The 0.1 is the backoff.
    assert events == [0.0, "send", 0.1, 0.5, "send"]


@pytest.mark.asyncio
async def test_http_request_udf_qps_overlaps_slow_requests():
    """A slow response doesn't hold back the requests after it."""
    num_requests = 3
    all_arrived = asyncio.Barrier(num_requests)

    async def handler(request):
        await all_arrived.wait()
        return aiohttp.web.json_response(await request.json())

    app = aiohttp.web.Application()
    app.router.add_post("/", handler)
    async with TestServer(app) as server:
        udf = HttpRequestUDF(
            data_column="__data",
            expected_input_keys=["payload"],
            url=str(server.make_url("/")),
            qps=100,
        )
        batch = {"__data": [{"payload": {"i": i}} for i in range(num_requests)]}
        # Without overlap, the server never answers.
        async with asyncio.timeout(10):
            [output] = [output async for output in udf(batch)]

    assert [row["http_response"]["i"] for row in output["__data"]] == [0, 1, 2]


@pytest.mark.asyncio
async def test_http_request_udf_with_retry(mock_response):
    batch = {
        "__data": [{"payload": {"text": "hello1"}}, {"payload": {"text": "hello2"}}]
    }
    # Create a fake session
    # create another response
    retry_resp = AsyncMock(status=429)
    retry_resp.json = AsyncMock(return_value={"detail": "Too Many Requests"})

    session = AsyncMock()
    session.post.return_value.__aenter__.side_effect = [
        mock_response,  # First request: success
        asyncio.TimeoutError(),  # Second request, initial attempt: timeout
        aiohttp.ClientConnectionError(),  # Second request, first retry: connection error
        retry_resp,  # Second request, second retry: HTTP 429 error
        mock_response,  # Final retry: success
    ]
    session_cm = AsyncMock()
    session_cm.__aenter__.return_value = session
    fake_session_factory = lambda: session_cm  # noqa: E731

    udf = HttpRequestUDF(
        data_column="__data",
        expected_input_keys=["payload"],
        url="http://test.com/api",
        max_retries=3,
        base_retry_wait_time_in_s=1,
        session_factory=fake_session_factory,
    )

    with patch("asyncio.sleep") as mock_sleep:
        results = []
        async for result in udf(batch):
            results.extend(result["__data"])

        assert len(results) == 2
        mock_sleep.assert_called()
        mock_sleep.assert_has_calls(
            [
                call(udf.base_retry_wait_time_in_s),
                call(udf.base_retry_wait_time_in_s * 2),
                call(udf.base_retry_wait_time_in_s * 2 * 2),
            ]
        )


@pytest.mark.asyncio
async def test_http_request_udf_multipart(mock_session):
    """File payloads use FormData and omit Content-Type."""
    udf = HttpRequestUDF(
        data_column="__data",
        expected_input_keys=["payload"],
        url="http://test.com/api",
        additional_header={"Authorization": "Bearer 1234567890"},
        qps=None,
        session_factory=lambda: mock_session,  # noqa: E731
    )

    batch = {
        "__data": [
            {
                "payload": {
                    "model": "whisper-1",
                    "file": {
                        "content": b"audio-bytes",
                        "filename": "audio.mp3",
                        "content_type": "audio/mpeg",
                    },
                }
            }
        ]
    }

    async for result in udf(batch):
        assert result["__data"][0]["http_response"]["response"] == "test"

    post = mock_session.__aenter__.return_value.post
    post.assert_called_once()
    args, kwargs = post.call_args
    assert args[0] == "http://test.com/api"
    # Content-Type must NOT be set manually for multipart requests.
    assert kwargs["headers"] == {"Authorization": "Bearer 1234567890"}
    assert isinstance(kwargs["data"], aiohttp.FormData)


@pytest.mark.parametrize(
    "payload, expected",
    [
        # File-like values -> multipart.
        ({"file": {"content": b"x"}}, True),
        ({"file": b"raw-bytes"}, True),
        ({"file": bytearray(b"raw-bytes")}, True),
        ({"model": "whisper-1", "file": {"content": b"x"}}, True),
        # No file-like values -> JSON.
        ({"text": "hello", "metadata": "test"}, False),
        # A nested dict without a "content" key is not a file field.
        ({"file": {"filename": "audio.mp3"}}, False),
        ({}, False),
        # Non-dict payloads are always JSON.
        (["not", "a", "dict"], False),
        ("plain string", False),
        (None, False),
    ],
)
def test_is_multipart_payload(payload, expected):
    """Detect file fields without treating ordinary nested dicts as files."""
    assert HttpRequestUDF._is_multipart_payload(payload) is expected


def test_http_request_udf_multipart_drops_user_content_type():
    """Multipart drops a user Content-Type; JSON retains it."""
    udf = HttpRequestUDF(
        data_column="__data",
        expected_input_keys=["payload"],
        url="http://test.com/api",
        additional_header={
            "Content-Type": "application/json",
            "Authorization": "Bearer 1234567890",
        },
    )
    assert udf.multipart_headers == {"Authorization": "Bearer 1234567890"}
    assert udf.json_headers == {
        "Content-Type": "application/json",
        "Authorization": "Bearer 1234567890",
    }


def test_http_request_udf_build_request_selects_encoding():
    """Build JSON or multipart requests from the payload type."""
    udf = HttpRequestUDF(
        data_column="__data",
        expected_input_keys=["payload"],
        url="http://test.com/api",
        additional_header={"Authorization": "Bearer 1234567890"},
    )

    body, headers = udf._build_request({"text": "hello"})
    assert body == json.dumps({"text": "hello"})
    assert headers == {
        "Content-Type": "application/json",
        "Authorization": "Bearer 1234567890",
    }

    body, headers = udf._build_request({"file": {"content": b"audio-bytes"}})
    assert isinstance(body, aiohttp.FormData)
    assert headers == {"Authorization": "Bearer 1234567890"}


@pytest.mark.asyncio
async def test_http_request_udf_with_error_rows(mock_session):
    """Handle normal rows whose original indexes skip error rows."""
    udf = HttpRequestUDF(
        data_column="__data",
        expected_input_keys=["payload"],
        url="http://test.com/api",
        qps=None,
        session_factory=lambda: mock_session,  # noqa: E731
    )

    # The UDF receives rows 0 and 2; the error row is forwarded separately.
    batch = {
        "__data": [
            {"payload": {"text": "hello0"}},
            {"__inference_error__": "boom"},
            {"payload": {"text": "hello2"}},
        ]
    }

    results = []
    async for result in udf(batch):
        results.extend(result["__data"])

    assert len(results) == 3
    # Both normal rows got their responses; the error row is passed through.
    assert results[0]["http_response"]["response"] == "test"
    assert results[2]["http_response"]["response"] == "test"
    assert results[1]["__inference_error__"] == "boom"
    assert mock_session.__aenter__.return_value.post.call_count == 2


@pytest.mark.asyncio
async def test_http_request_udf_retry_exhausted_with_error_rows(mock_response):
    """Report retry failures with the payload at its original batch index."""
    session = AsyncMock()
    session.post.return_value.__aenter__.side_effect = [
        # Row 0 succeeds; row 2 fails without a retry.
        mock_response,
        asyncio.TimeoutError(),
    ]
    session_cm = AsyncMock()
    session_cm.__aenter__.return_value = session

    udf = HttpRequestUDF(
        data_column="__data",
        expected_input_keys=["payload"],
        url="http://test.com/api",
        max_retries=0,
        base_retry_wait_time_in_s=1,
        qps=None,
        session_factory=lambda: session_cm,  # noqa: E731
    )

    batch = {
        "__data": [
            {"payload": {"text": "ok"}},
            {"__inference_error__": "boom"},
            {"payload": {"text": "fails"}},
        ]
    }

    with patch("asyncio.sleep"):
        with pytest.raises(RuntimeError, match=r"Reached maximum retries.*fails"):
            async for _ in udf(batch):
                pass


def test_build_form_data():
    """Map file fields and scalar fields into FormData."""
    form = HttpRequestUDF._build_form_data(
        {
            "file": {
                "content": b"audio-bytes",
                "filename": "audio.mp3",
                "content_type": "audio/mpeg",
            },
            "raw_bytes": b"raw",
            "model": "whisper-1",
            "temperature": 0,
        }
    )
    assert isinstance(form, aiohttp.FormData)
    # aiohttp stores (options, headers, value).
    fields = {opts["name"]: (opts, value) for opts, _headers, value in form._fields}
    assert set(fields) == {"file", "raw_bytes", "model", "temperature"}
    assert fields["file"][0]["filename"] == "audio.mp3"
    assert fields["file"][1] == b"audio-bytes"
    assert fields["raw_bytes"][0]["filename"] == "raw_bytes"
    assert fields["model"][1] == "whisper-1"
    assert fields["temperature"][1] == "0"


def test_numpy_encoder():
    """Test NumpyEncoder correctly serializes numpy data types."""
    data = {
        "ndarray": np.array([1, 2, 3]),
        "integer": np.int64(10),
        "float": np.float64(3.14),
        "bool": np.bool_(True),
        "list": [np.int32(1), np.float32(2.0)],
    }

    json_str = json.dumps(data, cls=NumpyEncoder)
    decoded = json.loads(json_str)

    assert decoded["ndarray"] == [1, 2, 3]
    assert decoded["integer"] == 10
    assert decoded["float"] == 3.14
    assert decoded["bool"] is True
    assert decoded["list"] == [1, 2.0]


@pytest.fixture
async def numpy_payload_server():
    # Handler that verifies numpy array was correctly serialized
    async def handler(request):
        data = await request.json()
        assert data["model"] == "test-model"
        assert data["embedding"] == [1.0, 2.0, 3.0]
        assert data["flags"] == [True, False]
        assert len(data["messages"]) == 1
        assert data["messages"][0]["role"] == "user"
        assert len(data["messages"][0]["content"]) == 2
        return aiohttp.web.json_response({"response": "success"})

    # Create test app and server
    app = aiohttp.web.Application()
    app.router.add_post("/", handler)
    server = TestServer(app)
    await server.start_server()
    yield server
    await server.close()


@pytest.mark.asyncio
async def test_http_request_udf_with_numpy_payload_server(numpy_payload_server):
    """Test HttpRequestUDF with numpy arrays using a real aiohttp server."""
    data = [
        {
            "payload": {
                "model": "test-model",
                "embedding": np.array([1.0, 2.0, 3.0]),
                "flags": np.array([True, False]),
                "messages": [
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "image_url",
                                "image_url": {"url": "http://example.com/image.png"},
                            },
                            {
                                "type": "text",
                                "text": "hello",
                            },
                        ],
                    }
                ],
            }
        }
    ]
    config = HttpRequestProcessorConfig(
        url=str(numpy_payload_server.make_url("/")),
        headers={"Content-Type": "application/json"},
        qps=None,
    )

    processor = ProcessorBuilder.build(config)
    ds = processor(ray.data.from_items(data * 10))
    results = await asyncio.to_thread(ds.take_all)

    assert len(results) == 10
    for result in results:
        assert result["http_response"]["response"] == "success"


@pytest.fixture
async def multipart_server():
    # Parse the multipart body to verify the uploaded file reaches the server.
    async def handler(request):
        reader = await request.multipart()
        fields = {}
        files = {}
        async for part in reader:
            if part.filename:
                files[part.name] = (part.filename, await part.read())
            else:
                fields[part.name] = await part.text()
        assert fields["model"] == "whisper-1"
        assert files["file"][0] == "audio.mp3"
        assert files["file"][1] == b"hello-audio"
        return aiohttp.web.json_response({"response": "transcribed"})

    app = aiohttp.web.Application()
    app.router.add_post("/", handler)
    server = TestServer(app)
    await server.start_server()
    yield server
    await server.close()


@pytest.mark.asyncio
async def test_http_request_udf_multipart_server(multipart_server):
    """Run a file upload through the processor and multipart HTTP server."""
    data = [
        {
            "payload": {
                "model": "whisper-1",
                "file": {
                    "content": b"hello-audio",
                    "filename": "audio.mp3",
                    "content_type": "audio/mpeg",
                },
            }
        }
    ]
    config = HttpRequestProcessorConfig(
        url=str(multipart_server.make_url("/")),
        qps=None,
    )

    processor = ProcessorBuilder.build(config)
    ds = processor(ray.data.from_items(data * 3))
    results = await asyncio.to_thread(ds.take_all)

    assert len(results) == 3
    for result in results:
        assert result["http_response"]["response"] == "transcribed"


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
