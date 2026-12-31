import asyncio
import os
import sys
from unittest.mock import MagicMock, patch

import pytest

from ray._private.runtime_env.context import RuntimeEnvContext
from ray._private.runtime_env.pip import PipPlugin, PipProcessor
from ray._private.runtime_env.uv import UvPlugin, UvProcessor


class _FakeRuntimeEnv:
    def __init__(self, plugin_name: str):
        self._plugin_name = plugin_name

    def has_pip(self) -> bool:
        return self._plugin_name == "pip"

    def has_uv(self) -> bool:
        return self._plugin_name == "uv"

    def pip_config(self):
        return {"packages": ["demo-pkg==1.0"]}

    def uv_config(self):
        return {"packages": ["demo-pkg==1.0"]}

    def env_vars(self):
        return {}


_PLUGIN_CASES = [
    pytest.param(
        PipPlugin,
        PipProcessor,
        "pip",
        "ray._private.runtime_env.pip.PipProcessor",
        "ray._private.runtime_env.pip.virtualenv_utils.create_or_get_virtualenv",
        id="pip",
    ),
    pytest.param(
        UvPlugin,
        UvProcessor,
        "uv",
        "ray._private.runtime_env.uv.UvProcessor",
        "ray._private.runtime_env.uv.virtualenv_utils.create_or_get_virtualenv",
        id="uv",
    ),
]


def _make_blocking_processor(started: asyncio.Event, gate: asyncio.Event, payload=b""):
    class _BlockingProcessor:
        def __init__(self, target_dir, runtime_env, logger):
            self._target_dir = target_dir

        async def _run(self):
            if payload:
                os.makedirs(self._target_dir, exist_ok=True)
                with open(os.path.join(self._target_dir, "partial.bin"), "wb") as f:
                    f.write(payload)
            started.set()
            await gate.wait()

        def __await__(self):
            return self._run().__await__()

    return _BlockingProcessor


@pytest.mark.parametrize(
    "plugin_cls,processor_cls,scheme,processor_path,venv_path", _PLUGIN_CASES
)
@pytest.mark.asyncio
async def test_delete_uri_cancels_inflight_create(
    tmp_path, plugin_cls, processor_cls, scheme, processor_path, venv_path
):
    plugin = plugin_cls(str(tmp_path))
    hash_val = "deadbeef01"
    uri = f"{scheme}://{hash_val}"
    target_dir = plugin._get_path_from_hash(hash_val)
    payload = b"partial-install-bytes"

    started = asyncio.Event()
    gate = asyncio.Event()

    with patch(processor_path, _make_blocking_processor(started, gate, payload)):
        create_task = asyncio.create_task(
            plugin.create(uri, _FakeRuntimeEnv(scheme), RuntimeEnvContext())
        )
        await started.wait()

        deleted_bytes = plugin.delete_uri(uri)

        assert deleted_bytes == len(payload)
        assert not os.path.exists(target_dir)

        with pytest.raises(asyncio.CancelledError):
            await create_task

    assert uri not in plugin._create_locks
    assert hash_val not in plugin._creating_task
    assert hash_val not in plugin._created_hash_bytes
    assert not os.path.exists(target_dir)


@pytest.mark.parametrize(
    "plugin_cls,processor_cls,scheme,processor_path,venv_path", _PLUGIN_CASES
)
@pytest.mark.asyncio
async def test_delete_uri_cancels_inflight_before_dir_created(
    tmp_path, plugin_cls, processor_cls, scheme, processor_path, venv_path
):
    plugin = plugin_cls(str(tmp_path))
    hash_val = "deadbeef02"
    uri = f"{scheme}://{hash_val}"
    target_dir = plugin._get_path_from_hash(hash_val)

    started = asyncio.Event()
    gate = asyncio.Event()

    with patch(processor_path, _make_blocking_processor(started, gate, payload=b"")):
        create_task = asyncio.create_task(
            plugin.create(uri, _FakeRuntimeEnv(scheme), RuntimeEnvContext())
        )
        await started.wait()

        deleted_bytes = plugin.delete_uri(uri)

        assert deleted_bytes == 0
        with pytest.raises(asyncio.CancelledError):
            await create_task

    assert uri not in plugin._create_locks
    assert hash_val not in plugin._creating_task
    assert hash_val not in plugin._created_hash_bytes
    assert not os.path.exists(target_dir)


@pytest.mark.parametrize(
    "plugin_cls,processor_cls,scheme,processor_path,venv_path", _PLUGIN_CASES
)
@pytest.mark.asyncio
async def test_delete_uri_with_untracked_lock_entry_cleans_up(
    tmp_path, plugin_cls, processor_cls, scheme, processor_path, venv_path
):
    plugin = plugin_cls(str(tmp_path))
    hash_val = "deadbeef03"
    uri = f"{scheme}://{hash_val}"
    target_dir = plugin._get_path_from_hash(hash_val)
    os.makedirs(target_dir, exist_ok=True)
    with open(os.path.join(target_dir, "partial.bin"), "wb") as f:
        f.write(b"12345")

    started = asyncio.Event()
    gate = asyncio.Event()

    async def slow_create():
        plugin._create_locks[uri] = asyncio.Lock()
        async with plugin._create_locks[uri]:

            async def work():
                started.set()
                await gate.wait()
                return 0

            task = asyncio.create_task(work())
            plugin._creating_task[hash_val] = task
            plugin._created_hash_bytes[hash_val] = await task

    bg = asyncio.create_task(slow_create())
    await started.wait()

    deleted_bytes = plugin.delete_uri(uri)
    assert deleted_bytes == 5
    assert uri not in plugin._create_locks
    assert not os.path.exists(target_dir)

    with pytest.raises(asyncio.CancelledError):
        await bg


@pytest.mark.parametrize(
    "plugin_cls,processor_cls,scheme,processor_path,venv_path", _PLUGIN_CASES
)
@pytest.mark.asyncio
async def test_delete_uri_serializes_recreate_until_cancelled_cleanup_done(
    tmp_path, plugin_cls, processor_cls, scheme, processor_path, venv_path
):
    plugin = plugin_cls(str(tmp_path))
    hash_val = "deadbeef04"
    uri = f"{scheme}://{hash_val}"
    target_dir = plugin._get_path_from_hash(hash_val)

    first_started = asyncio.Event()
    first_cancel_cleanup_gate = asyncio.Event()
    second_started = asyncio.Event()
    call_count = 0

    class _SequencedProcessor:
        def __init__(self, target_dir, runtime_env, logger):
            self._target_dir = target_dir

        async def _run(self):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                os.makedirs(self._target_dir, exist_ok=True)
                with open(os.path.join(self._target_dir, "old.bin"), "wb") as f:
                    f.write(b"old")
                first_started.set()
                try:
                    await asyncio.Future()
                except asyncio.CancelledError:
                    # Simulate async subprocess teardown (e.g. proc.wait())
                    # before the old create() releases its lock.
                    await first_cancel_cleanup_gate.wait()
                    raise
            else:
                second_started.set()
                os.makedirs(self._target_dir, exist_ok=True)
                with open(os.path.join(self._target_dir, "new.bin"), "wb") as f:
                    f.write(b"fresh-data")

        def __await__(self):
            return self._run().__await__()

    with patch(processor_path, _SequencedProcessor):
        create_1 = asyncio.create_task(
            plugin.create(uri, _FakeRuntimeEnv(scheme), RuntimeEnvContext())
        )
        await first_started.wait()

        deleted_bytes = plugin.delete_uri(uri)
        assert deleted_bytes == len(b"old")

        create_2 = asyncio.create_task(
            plugin.create(uri, _FakeRuntimeEnv(scheme), RuntimeEnvContext())
        )
        # Yield multiple turns: create_2 must wait for create_1 to finish
        # cancelling and release the per-URI lock.
        for _ in range(5):
            await asyncio.sleep(0)
        assert not second_started.is_set()

        first_cancel_cleanup_gate.set()
        with pytest.raises(asyncio.CancelledError):
            await create_1

        size_2 = await create_2
        assert second_started.is_set()
        assert size_2 == len(b"fresh-data")
        assert os.path.exists(os.path.join(target_dir, "new.bin"))
        assert plugin._created_hash_bytes[hash_val] == len(b"fresh-data")
        assert uri not in plugin._create_locks


@pytest.mark.parametrize(
    "plugin_cls,processor_cls,scheme,processor_path,venv_path", _PLUGIN_CASES
)
@pytest.mark.asyncio
async def test_delete_uri_after_inner_task_done_does_not_cache_deleted_dir(
    tmp_path, plugin_cls, processor_cls, scheme, processor_path, venv_path
):
    plugin = plugin_cls(str(tmp_path))
    hash_val = "deadbeef05"
    uri = f"{scheme}://{hash_val}"
    target_dir = plugin._get_path_from_hash(hash_val)
    payload = b"completed-bytes"

    class _FastProcessor:
        def __init__(self, target_dir, runtime_env, logger):
            self._target_dir = target_dir

        async def _run(self):
            os.makedirs(self._target_dir, exist_ok=True)
            with open(os.path.join(self._target_dir, "pkg.bin"), "wb") as f:
                f.write(payload)

        def __await__(self):
            return self._run().__await__()

    loop = asyncio.get_running_loop()
    size_fut = loop.create_future()
    executor_called = asyncio.Event()

    def _fake_run_in_executor(executor, func, *args):
        executor_called.set()
        return size_fut

    with patch(processor_path, _FastProcessor), patch.object(
        loop, "run_in_executor", side_effect=_fake_run_in_executor
    ):
        create_task = asyncio.create_task(
            plugin.create(uri, _FakeRuntimeEnv(scheme), RuntimeEnvContext())
        )
        await executor_called.wait()
        inner_task = plugin._creating_task[hash_val]

        # Complete the inner task's last await, then yield one turn so
        # inner_task finishes and schedules create_task's wakeup without
        # letting create_task resume yet.
        size_fut.set_result(len(payload))
        await asyncio.sleep(0)

        assert inner_task.done() and not inner_task.cancelled()
        assert not create_task.done()

        deleted_bytes = plugin.delete_uri(uri)
        assert deleted_bytes == len(payload)

        with pytest.raises(asyncio.CancelledError):
            await create_task

    assert hash_val not in plugin._created_hash_bytes
    assert hash_val not in plugin._creating_task
    assert uri not in plugin._create_locks
    assert not os.path.exists(target_dir)


@pytest.mark.parametrize(
    "plugin_cls,processor_cls,scheme,processor_path,venv_path", _PLUGIN_CASES
)
@pytest.mark.asyncio
async def test_delete_uri_idempotent_and_nonexistent(
    tmp_path, plugin_cls, processor_cls, scheme, processor_path, venv_path
):
    plugin = plugin_cls(str(tmp_path))
    hash_val = "deadbeef06"
    uri = f"{scheme}://{hash_val}"
    payload = b"installed-env"

    # Deleting a URI that was never created should not raise KeyError or warn.
    mock_logger = MagicMock()
    assert plugin.delete_uri(uri, logger=mock_logger) == 0
    mock_logger.warning.assert_not_called()

    class _FastProcessor:
        def __init__(self, target_dir, runtime_env, logger):
            self._target_dir = target_dir

        async def _run(self):
            os.makedirs(self._target_dir, exist_ok=True)
            with open(os.path.join(self._target_dir, "pkg.bin"), "wb") as f:
                f.write(payload)

        def __await__(self):
            return self._run().__await__()

    with patch(processor_path, _FastProcessor):
        created_size = await plugin.create(
            uri, _FakeRuntimeEnv(scheme), RuntimeEnvContext()
        )
    assert created_size == len(payload)
    assert uri not in plugin._create_locks

    assert plugin.delete_uri(uri) == len(payload)
    assert hash_val not in plugin._created_hash_bytes
    assert uri not in plugin._create_locks

    # Deleting a second time should be a safe no-op returning 0 without warning.
    mock_logger.reset_mock()
    assert plugin.delete_uri(uri, logger=mock_logger) == 0
    mock_logger.warning.assert_not_called()


@pytest.mark.parametrize(
    "plugin_cls,processor_cls,scheme,processor_path,venv_path", _PLUGIN_CASES
)
@pytest.mark.asyncio
async def test_create_error_and_external_cancel_clean_up_state(
    tmp_path, plugin_cls, processor_cls, scheme, processor_path, venv_path
):
    plugin = plugin_cls(str(tmp_path))
    uri_err = f"{scheme}://deadbeef07"
    uri_cancel = f"{scheme}://deadbeef08"

    class _FailingProcessor:
        def __init__(self, target_dir, runtime_env, logger):
            pass

        async def _run(self):
            raise RuntimeError("boom")

        def __await__(self):
            return self._run().__await__()

    with patch(processor_path, _FailingProcessor):
        with pytest.raises(RuntimeError, match="boom"):
            await plugin.create(uri_err, _FakeRuntimeEnv(scheme), RuntimeEnvContext())

    assert uri_err not in plugin._create_locks
    assert "deadbeef07" not in plugin._creating_task
    assert "deadbeef07" not in plugin._created_hash_bytes

    started = asyncio.Event()
    gate = asyncio.Event()
    inner_cancelled = asyncio.Event()

    class _CancelAwareProcessor:
        def __init__(self, target_dir, runtime_env, logger):
            pass

        async def _run(self):
            started.set()
            try:
                await gate.wait()
            except asyncio.CancelledError:
                inner_cancelled.set()
                raise

        def __await__(self):
            return self._run().__await__()

    with patch(processor_path, _CancelAwareProcessor):
        create_task = asyncio.create_task(
            plugin.create(uri_cancel, _FakeRuntimeEnv(scheme), RuntimeEnvContext())
        )
        await started.wait()
        create_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await create_task

    assert inner_cancelled.is_set()
    assert uri_cancel not in plugin._create_locks
    assert "deadbeef08" not in plugin._creating_task
    assert "deadbeef08" not in plugin._created_hash_bytes


@pytest.mark.parametrize(
    "plugin_cls,processor_cls,scheme,processor_path,venv_path", _PLUGIN_CASES
)
@pytest.mark.asyncio
async def test_processor_run_removes_incomplete_dir_on_cancellation(
    tmp_path, plugin_cls, processor_cls, scheme, processor_path, venv_path
):
    target_dir = str(tmp_path / f"{scheme}_env")

    async def _cancel_after_write(path, cwd, logger):
        with open(os.path.join(path, "half_written.bin"), "wb") as f:
            f.write(b"partial")
        raise asyncio.CancelledError()

    processor = processor_cls(target_dir, _FakeRuntimeEnv(scheme))
    with patch(venv_path, side_effect=_cancel_after_write):
        with pytest.raises(asyncio.CancelledError):
            await processor._run()

    assert not os.path.exists(target_dir)


if __name__ == "__main__":
    sys.exit(pytest.main(["-vv", __file__]))
