import queue
import time
from unittest.mock import Mock, create_autospec, patch

import pytest

import ray.train.health as health
from ray.actor import ActorHandle
from ray.train import Checkpoint, CheckpointConfig, RunConfig
from ray.train.v2._internal.constants import ENABLE_WORKER_STRUCTURED_LOGGING_ENV_VAR
from ray.train.v2._internal.execution.context import (
    DistributedContext,
    TrainRunContext,
    get_train_context,
)
from ray.train.v2._internal.execution.preemption import PreemptionInfo
from ray.train.v2._internal.execution.storage import StorageContext
from ray.train.v2._internal.execution.worker_group.worker import RayTrainWorker
from ray.train.v2._internal.util import ObjectRefWrapper


def _init_worker(monkeypatch) -> RayTrainWorker:
    """Return a RayTrainWorker with a train context, in this process."""
    # Disable this to avoid TypeError from logging MagicMock
    monkeypatch.setenv(ENABLE_WORKER_STRUCTURED_LOGGING_ENV_VAR, False)
    worker = RayTrainWorker()
    worker.init_train_context(
        train_run_context=create_autospec(TrainRunContext, instance=True),
        distributed_context=DistributedContext(
            world_rank=0,
            world_size=1,
            local_rank=0,
            local_world_size=1,
            node_rank=0,
        ),
        synchronization_actor=create_autospec(ActorHandle, instance=True),
        storage_context=create_autospec(StorageContext, instance=True),
        worker_callbacks=[],
        controller_actor=create_autospec(ActorHandle, instance=True),
    )
    return worker


@pytest.mark.parametrize("custom_upload", [False, True])
def test_checkpoint_upload_retry_is_per_run(monkeypatch, tmp_path, custom_upload):
    _init_worker(monkeypatch)
    ctx = get_train_context()
    upload_fn = Mock() if custom_upload else None
    upload = upload_fn or ctx.storage_context.persist_current_checkpoint
    checkpoint = Checkpoint.from_directory(tmp_path)
    error = OSError("Backend unavailable (503)")
    upload.side_effect = [error, checkpoint]
    ctx.train_run_context.run_config = RunConfig(
        checkpoint_config=CheckpointConfig(
            additional_upload_retry_errors=["unavailable (503)"]
        )
    )

    with patch("ray._common.retry.time.sleep"):
        report = ctx._upload_checkpoint(
            "step", {"step": 1}, checkpoint, checkpoint_upload_fn=upload_fn
        )
    assert report.checkpoint is checkpoint
    assert report.metrics == {"step": 1}
    assert upload.call_count == 2
    upload.assert_called_with(checkpoint, "step")
    if custom_upload:
        ctx.storage_context.persist_current_checkpoint.assert_not_called()

    # A different run must not inherit the additional retryable error.
    ctx.train_run_context.run_config = RunConfig()
    upload.side_effect = error
    with pytest.raises(OSError) as exc:
        ctx._upload_checkpoint("step", {}, checkpoint, checkpoint_upload_fn=upload_fn)
    assert exc.value is error
    assert upload.call_count == 3


@pytest.mark.parametrize(
    "options,message,attempts",
    [
        ({}, "AWS Error SLOW_DOWN", 3),
        ({"upload_max_attempts": 1}, "AWS Error SLOW_DOWN", 1),
        ({"additional_upload_retry_errors": ["busy"]}, "AWS Error SLOW_DOWN", 3),
        (
            {"additional_upload_retry_errors": ["busy"], "upload_max_attempts": 2},
            "busy",
            2,
        ),
        ({"additional_upload_retry_errors": ["backend.busy"]}, "backend busy", 1),
        ({"additional_upload_retry_errors": ["backend.busy"]}, r"backend\.busy", 1),
    ],
)
def test_checkpoint_upload_retry_limit(
    monkeypatch, tmp_path, options, message, attempts
):
    _init_worker(monkeypatch)
    ctx = get_train_context()
    ctx.train_run_context.run_config = RunConfig(
        checkpoint_config=CheckpointConfig(**options)
    )
    checkpoint = Checkpoint.from_directory(tmp_path)
    error = OSError(message)
    upload = ctx.storage_context.persist_current_checkpoint
    upload.side_effect = error
    with patch("ray._common.retry.time.sleep"), pytest.raises(OSError) as exc:
        ctx._upload_checkpoint(
            "step", {}, checkpoint, delete_local_checkpoint_after_upload=True
        )
    assert exc.value is error
    assert upload.call_count == attempts
    assert tmp_path.exists()


@pytest.mark.parametrize("created_nested_threads", [True, False])
def test_worker_finished_after_all_threads_finish(monkeypatch, created_nested_threads):
    worker = _init_worker(monkeypatch)
    global_queue = queue.Queue()

    def train_fn():
        tc = get_train_context()

        def target():
            # Intentionally sleep longer than poll interval to test that we wait
            # for nested threads to finish
            time.sleep(0.1)
            global_queue.put("nested")

        if created_nested_threads:
            tc.checkpoint_upload_threadpool.submit(target)
        else:
            global_queue.put("main")

    # Run train fn and wait for it to finish
    train_fn_ref = create_autospec(ObjectRefWrapper, instance=True)
    train_fn_ref.get.return_value = train_fn
    worker.run_train_fn(train_fn_ref)
    while worker.poll_status().running:
        time.sleep(0.01)

    # Verify queue contents
    queue_contents = []
    while not global_queue.empty():
        queue_contents.append(global_queue.get())
    if created_nested_threads:
        assert queue_contents == ["nested"]
    else:
        assert queue_contents == ["main"]


def test_training_thread_name_matches_user_fn(monkeypatch):
    """The training thread should be named after the user's training function.

    `run_train_fn` wraps the user function in an internal
    `train_fn_with_final_checkpoint_flush` closure before handing it to the
    `ThreadRunner`, which names the thread after the callable it runs. Without
    `functools.wraps`, the thread (and therefore any stack trace produced from
    the user function) would be labeled with the internal wrapper name instead
    of the user function name, making errors harder to trace.
    """
    worker = _init_worker(monkeypatch)

    def my_custom_train_fn():
        pass

    train_fn_ref = create_autospec(ObjectRefWrapper, instance=True)
    train_fn_ref.get.return_value = my_custom_train_fn
    worker.run_train_fn(train_fn_ref)

    # The training thread is created synchronously inside `run_train_fn`, so its
    # name is already set by the time the call returns -- there is no need to
    # wait for the training function to run or finish.
    training_thread = (
        get_train_context().execution_context.training_thread_runner._thread
    )
    assert training_thread.name == "TrainingThread(my_custom_train_fn)"


def test_mark_preempt_stores_info(monkeypatch):
    """mark_preempt stores the signal in the worker's PreemptionContext."""
    worker = _init_worker(monkeypatch)

    info = PreemptionInfo(deadline_ms=30_000, preempted_node_to_ranks={"node-a": [0]})
    worker.mark_preempt(info)

    assert get_train_context().preemption_context.preemption_info is info


def test_health_report_reaches_poll_status(monkeypatch):
    worker = _init_worker(monkeypatch)
    assert worker.poll_status().health_report is None

    health.report({"loss": 1.0, "grad_norm": 2.0}, step=1)
    health.report({"loss": 0.5})
    report = worker.poll_status().health_report
    assert report.metrics == {"loss": 0.5}
    assert report.step is None


def test_health_report_rejects_torch_tensors(monkeypatch):
    torch = pytest.importorskip("torch")
    _init_worker(monkeypatch)
    with pytest.raises(ValueError, match="Torch tensors"):
        health.report({"grad_norm": torch.tensor(1.0)})


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-x", __file__]))
