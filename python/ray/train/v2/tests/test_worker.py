import queue
import time
from unittest.mock import create_autospec

import pytest

import ray.train.health as health
from ray.actor import ActorHandle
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


def _run_to_completion(worker, train_fn, timeout_s: float = 10.0):
    train_fn_ref = create_autospec(ObjectRefWrapper, instance=True)
    train_fn_ref.get.return_value = train_fn
    worker.run_train_fn(train_fn_ref)
    deadline = time.monotonic() + timeout_s
    while worker.poll_status().running:
        if time.monotonic() > deadline:
            raise TimeoutError(f"Training did not finish within {timeout_s}s.")
        time.sleep(0.01)
    return worker.poll_status()


def test_later_train_context_gets_its_own_checkpoint_upload_threadpool(monkeypatch):
    """A finished run shuts its context's upload pool down; a later context in the
    same process must still get a working pool and its own report condition."""
    first = _init_worker(monkeypatch)
    first_context = get_train_context()
    assert _run_to_completion(first, lambda: None).error is None

    uploaded = queue.Queue()

    def train_fn():
        get_train_context().checkpoint_upload_threadpool.submit(uploaded.put, "done")

    second = _init_worker(monkeypatch)
    second_context = get_train_context()
    assert second_context is not first_context
    assert (
        second_context.checkpoint_upload_threadpool
        is not first_context.checkpoint_upload_threadpool
    )
    assert (
        second_context.report_order_condition
        is not first_context.report_order_condition
    )
    assert _run_to_completion(second, train_fn).error is None
    assert uploaded.get(timeout=5) == "done"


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
