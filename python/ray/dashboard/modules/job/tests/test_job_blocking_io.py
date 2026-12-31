import asyncio
import logging
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from unittest.mock import AsyncMock, MagicMock

import pytest

import ray.dashboard.modules.job.common as job_common
import ray.dashboard.modules.job.job_log_storage_client as job_log_storage_client
from ray.dashboard.modules.job.common import JobInfo, JobInfoStorageClient, JobStatus
from ray.dashboard.modules.job.job_log_storage_client import JobLogStorageClient
from ray.dashboard.modules.job.job_manager import JobManager


@pytest.fixture
def executor():
    executor = ThreadPoolExecutor(
        max_workers=1, thread_name_prefix="test_job_io_executor"
    )
    yield executor
    executor.shutdown(wait=True)


@pytest.mark.asyncio
async def test_job_log_storage_client_get_logs_runs_in_executor(
    tmp_path, executor, monkeypatch
):
    log_path = tmp_path / "job-driver-test.log"
    log_path.write_text("hello\n")

    client = JobLogStorageClient(executor=executor)
    monkeypatch.setattr(client, "get_log_file_path", lambda job_id: str(log_path))

    read_started = threading.Event()
    release_read = threading.Event()
    read_threads = []

    def slow_read_all_sync(path):
        read_threads.append(threading.current_thread().name)
        read_started.set()
        assert release_read.wait(timeout=5)
        return log_path.read_text()

    monkeypatch.setattr(client, "_read_all_sync", slow_read_all_sync)

    read_task = asyncio.create_task(client.get_logs("test-job"))
    for _ in range(100):
        if read_started.is_set():
            break
        await asyncio.sleep(0.01)
    assert read_started.is_set()

    # The event loop stays responsive while the blocking read is in flight.
    heartbeats = 0

    async def heartbeat():
        nonlocal heartbeats
        while not release_read.is_set():
            heartbeats += 1
            await asyncio.sleep(0.01)

    heartbeat_task = asyncio.create_task(heartbeat())
    await asyncio.sleep(0.05)
    assert not read_task.done()
    assert heartbeats > 0
    assert read_threads and read_threads[0].startswith("test_job_io_executor")

    release_read.set()
    assert await read_task == "hello\n"
    await heartbeat_task


@pytest.mark.asyncio
async def test_job_log_storage_client_get_last_n_log_lines_runs_in_executor(
    tmp_path, executor, monkeypatch
):
    log_path = tmp_path / "job-driver-test.log"
    log_path.write_text("line1\nline2\n")

    client = JobLogStorageClient(executor=executor)
    monkeypatch.setattr(client, "get_log_file_path", lambda job_id: str(log_path))

    call_threads = []

    def fake_tail_last_n_lines(path, num_lines, max_chars):
        call_threads.append(threading.current_thread().name)
        return "line2\n"

    monkeypatch.setattr(
        job_log_storage_client,
        "fast_tail_last_n_lines",
        fake_tail_last_n_lines,
    )
    assert await client.get_last_n_log_lines("test-job") == "line2\n"
    assert call_threads and call_threads[0].startswith("test_job_io_executor")


@pytest.mark.asyncio
async def test_job_log_storage_client_without_executor_runs_inline(
    tmp_path, monkeypatch
):
    log_path = tmp_path / "job-driver-test.log"
    log_path.write_text("hello\n")

    client = JobLogStorageClient()
    monkeypatch.setattr(client, "get_log_file_path", lambda job_id: str(log_path))
    assert await client.get_logs("test-job") == "hello\n"
    assert await client.get_last_n_log_lines("test-job") == "hello\n"

    missing_path = tmp_path / "missing.log"
    monkeypatch.setattr(client, "get_log_file_path", lambda job_id: str(missing_path))
    assert await client.get_logs("test-job") == ""


@pytest.mark.asyncio
async def test_job_info_storage_client_put_info_offloads_export_event(
    executor, monkeypatch
):
    mock_gcs = MagicMock()
    mock_gcs.async_internal_kv_put = AsyncMock(return_value=1)
    client = JobInfoStorageClient(mock_gcs, executor=executor)
    monkeypatch.setattr(
        job_common, "is_python_ray_event_enabled", lambda *args, **kwargs: False
    )

    loop = asyncio.get_running_loop()
    write_started = asyncio.Event()
    release_write = threading.Event()
    write_threads = []
    written = []

    def slow_write(job_id, job_info):
        write_threads.append(threading.current_thread().name)
        loop.call_soon_threadsafe(write_started.set)
        if release_write.wait(timeout=5):
            written.append((job_id, job_info.entrypoint))

    client._write_submission_job_export_event = slow_write
    job_info = JobInfo(status=JobStatus.PENDING, entrypoint="echo hi")

    put_task = asyncio.create_task(client.put_info("job-1", job_info))
    try:
        await asyncio.wait_for(write_started.wait(), timeout=5)
        assert not put_task.done()
        assert write_threads[0].startswith("test_job_io_executor")
    finally:
        release_write.set()
        result = await put_task

    # put_info catches export errors, so check completion in the test coroutine.
    assert result is True
    assert written == [("job-1", "echo hi")]


@pytest.mark.asyncio
async def test_job_manager_offloads_driver_logger_on_submission_id_reuse(
    tmp_path, executor, monkeypatch
):
    job_id = "test-driver-logger-job"
    log_path = tmp_path / "job-driver-test.log"

    log_client = JobLogStorageClient(executor=executor)
    monkeypatch.setattr(log_client, "get_log_file_path", lambda job_id: str(log_path))

    job_manager = JobManager.__new__(JobManager)
    job_manager._executor = executor
    job_manager._log_client = log_client

    operations = []

    class RecordingFileHandler(logging.FileHandler):
        def _open(self):
            operations.append(("open", threading.current_thread().name))
            return super()._open()

        def close(self):
            operations.append(("close", threading.current_thread().name))
            super().close()

    logger = logging.getLogger(f"{JobManager.__module__}.driver-{job_id}")
    with closing(logging.FileHandler(tmp_path / "other.log")) as other:
        monkeypatch.setattr(logger, "handlers", [other])
        monkeypatch.setattr(logging, "FileHandler", RecordingFileHandler)

        # A deleted job's submission ID can be used again. A stale handler
        # would reopen its file on the event loop on the next log message.
        for attempt in range(2):
            driver_logger, handler = await job_manager._open_job_driver_logger(job_id)
            try:
                driver_logger.warning("attempt %s", attempt)
            finally:
                await job_manager._close_job_driver_logger(driver_logger, handler)
            assert handler.stream is None
            assert driver_logger.handlers == [other]
            assert other.stream is not None

    assert [op for op, _ in operations] == ["open", "close"] * 2
    assert all(name.startswith("test_job_io_executor") for _, name in operations)
    logs = await job_manager.get_job_logs(job_id)
    assert logs.count("attempt 0") == logs.count("attempt 1") == 1


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
