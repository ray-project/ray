import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from ray.dashboard.modules.job import job_head
from ray.dashboard.modules.job.common import JobInfo, JobStatus
from ray.dashboard.modules.job.pydantic_models import DriverInfo, JobDetails, JobType


@pytest_asyncio.fixture
async def job_server(monkeypatch):
    submissions = AsyncMock(return_value={})
    drivers = AsyncMock(return_value=({}, {}))
    head = SimpleNamespace(
        gcs_client=object(),
        _job_info_client=SimpleNamespace(get_all_jobs=submissions),
    )
    monkeypatch.setattr(job_head, "get_driver_jobs", drivers)

    async def list_jobs(request):
        return await job_head.JobHead.list_jobs(head, request)

    app = web.Application()
    app.router.add_get("/api/jobs/", list_jobs)
    async with TestClient(TestServer(app)) as client:
        yield client, submissions, drivers


def submission(start_time, name=None, status=JobStatus.SUCCEEDED):
    return JobInfo(
        status=status,
        entrypoint="python workload.py",
        start_time=start_time,
        metadata={"job_name": name} if name is not None else None,
    )


@pytest.mark.asyncio
async def test_large_job_history_returns_only_requested_page(job_server, monkeypatch):
    client, submissions, _ = job_server
    submissions.return_value = {f"submit_{i:05d}": submission(i) for i in range(30_001)}
    serialize = job_head._job_details_to_dict
    serialized = []

    def record_serialization(job, redact):
        serialized.append(job.submission_id)
        return serialize(job, redact)

    monkeypatch.setattr(job_head, "_job_details_to_dict", record_serialization)
    response = await client.get("/api/jobs/", params={"limit": 10, "offset": 20})
    assert response.status == 200
    data = await response.json()
    assert data["total"] == 30_001
    assert [job["submission_id"] for job in data["jobs"]] == [
        f"submit_{i:05d}" for i in range(29_980, 29_970, -1)
    ]
    assert serialized == [job["submission_id"] for job in data["jobs"]]
    assert len(await response.read()) < 20_000


@pytest.mark.asyncio
async def test_legacy_response_and_mixed_job_types(job_server):
    client, submissions, drivers = job_server
    submissions.return_value = {"submit_a": submission(1), "submit_b": submission(3)}
    driver = JobDetails(
        type=JobType.DRIVER,
        job_id="driver_job",
        status=JobStatus.RUNNING,
        entrypoint="driver.py",
        start_time=2,
    )
    submission_driver = DriverInfo(
        id="submitted_job", node_ip_address="127.0.0.1", pid="1"
    )
    drivers.return_value = ({"driver_job": driver}, {"submit_a": submission_driver})

    legacy = await (await client.get("/api/jobs/")).json()
    assert isinstance(legacy, list)
    assert [job["submission_id"] for job in legacy] == ["submit_a", "submit_b", None]
    assert legacy[0]["job_id"] == "submitted_job"
    assert legacy[0]["driver_info"] == submission_driver.dict()
    assert legacy[2] == driver.dict()

    paginated = await (await client.get("/api/jobs/", params={"limit": 2})).json()
    assert paginated["total"] == 3
    assert paginated["jobs"] == [legacy[1], legacy[2]]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filters, expected",
    [
        ({"submission_id": "target"}, ["target"]),
        ({"name": "train"}, ["target", "older"]),
        ({"status": "RUN"}, ["target"]),
        ({"name": "train", "status": "RUNNING"}, ["target"]),
        ({"job_id": "does-not-exist"}, []),
        ({"name": "does-not-exist"}, []),
    ],
)
async def test_filters_apply_before_pagination(job_server, filters, expected):
    client, submissions, _ = job_server
    submissions.return_value = {
        "unrelated": submission(100),
        "target": submission(2, "training", JobStatus.RUNNING),
        "older": submission(1, "training"),
    }
    response = await client.get("/api/jobs/", params={"limit": 1, **filters})
    assert response.status == 200
    data = await response.json()
    assert data["total"] == len(expected)
    assert [job["submission_id"] for job in data["jobs"]] == expected[:1]


@pytest.mark.asyncio
async def test_job_id_filter_uses_submission_driver_id(job_server):
    client, submissions, drivers = job_server
    submissions.return_value = {"submit": submission(1)}
    drivers.return_value = (
        {},
        {"submit": DriverInfo(id="job_123", node_ip_address="127.0.0.1", pid="1")},
    )
    data = await (
        await client.get("/api/jobs/", params={"limit": 10, "job_id": "123"})
    ).json()
    assert data["total"] == 1
    assert data["jobs"][0]["job_id"] == "job_123"


@pytest.mark.asyncio
async def test_ties_and_missing_start_times_have_stable_order(job_server):
    client, submissions, _ = job_server
    submissions.return_value = {
        "b": submission(1),
        "pending": submission(None, status=JobStatus.PENDING),
        "a": submission(1),
    }
    first = await (await client.get("/api/jobs/", params={"limit": 1})).json()
    submissions.return_value = dict(reversed(list(submissions.return_value.items())))
    second = await (
        await client.get("/api/jobs/", params={"limit": 1, "offset": 1})
    ).json()
    last = await (
        await client.get("/api/jobs/", params={"limit": 1, "offset": 2})
    ).json()
    assert first["jobs"][0]["submission_id"] == "a"
    assert second["jobs"][0]["submission_id"] == "b"
    assert last["jobs"][0]["submission_id"] == "pending"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "count, offset, expected_count", [(0, 0, 0), (3, 2, 1), (3, 9, 0)]
)
async def test_empty_and_last_pages(job_server, count, offset, expected_count):
    client, submissions, _ = job_server
    submissions.return_value = {str(i): submission(i) for i in range(count)}
    data = await (
        await client.get("/api/jobs/", params={"limit": 2, "offset": offset})
    ).json()
    assert data["total"] == count
    assert len(data["jobs"]) == expected_count


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "params",
    [
        {"limit": "0"},
        {"limit": "-1"},
        {"limit": "501"},
        {"limit": "1.5"},
        {"limit": "invalid"},
        {"limit": ""},
        {"offset": "-1"},
        {"offset": "1.5"},
        {"offset": "invalid"},
    ],
)
async def test_invalid_pagination_fails_before_gcs_fetch(job_server, params):
    client, submissions, drivers = job_server
    response = await client.get("/api/jobs/", params=params)
    assert response.status == 400
    submissions.assert_not_awaited()
    drivers.assert_not_awaited()


@pytest.mark.asyncio
async def test_paginated_response_preserves_runtime_env_redaction(
    job_server, monkeypatch
):
    client, submissions, _ = job_server
    info = submission(1)
    info.runtime_env = {"env_vars": {"TOKEN": "test-value"}}
    submissions.return_value = {"submit": info}
    monkeypatch.setattr(job_head, "should_redact_runtime_env", lambda req: True)
    legacy = await (await client.get("/api/jobs/")).json()
    paginated = await (await client.get("/api/jobs/", params={"limit": 1})).json()
    assert paginated["jobs"] == legacy
    assert "test-value" not in json.dumps(paginated)
