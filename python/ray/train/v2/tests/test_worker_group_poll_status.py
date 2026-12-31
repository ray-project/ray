import queue
import threading
from unittest.mock import MagicMock

import pytest

from ray.exceptions import ActorDiedError, ActorUnavailableError, RayActorError
from ray.train.v2._internal.constants import WORKER_HEALTH_CHECK_TIMEOUT_S_ENV_VAR
from ray.train.v2._internal.exceptions import (
    WorkerHealthCheckFailedError,
    WorkerHealthCheckTimeoutError,
)
from ray.train.v2._internal.execution.preemption import PreemptionInfo
from ray.train.v2._internal.execution.training_report import _TrainingReport
from ray.train.v2._internal.execution.worker_group import (
    WorkerGroup,
    WorkerGroupContext,
)
from ray.train.v2._internal.execution.worker_group import worker as worker_mod
from ray.train.v2._internal.execution.worker_group import worker_group as wg_mod
from ray.train.v2._internal.execution.worker_group.poll import (
    ERR_CHAR_LIMIT,
    WorkerGroupPollStatus,
    WorkerStatus,
    _normalize_error_string,
)
from ray.train.v2._internal.execution.worker_group.worker import RayTrainWorker
from ray.train.v2.tests.util import DummyObjectRefWrapper, create_dummy_run_context


def test_get_error_string_basic():
    """
    Simulate four workers, two with the same error, one with a different error,
    and one without an error.
    """

    statuses = {
        0: WorkerStatus(running=False, error=ValueError("An error")),
        1: WorkerStatus(running=False, error=None),
        2: WorkerStatus(running=False, error=RuntimeError("Different error")),
        3: WorkerStatus(running=False, error=ValueError("An error")),
    }
    poll_status = WorkerGroupPollStatus(worker_statuses=statuses)
    error_str = poll_status.get_error_string()

    expected_error_str = (
        "[Rank 0,3 Error Snippet]:\nAn error\n[Rank 2 Error Snippet]:\nDifferent error"
    )
    assert error_str == expected_error_str


def test_get_error_string_with_numbers():
    """
    Simulate workers with similar errors that differ only by numbers.
    These should be grouped together.
    """
    statuses = {
        0: WorkerStatus(
            running=False, error=ValueError("Error parsing object at 0x7f8b12345678")
        ),
        1: WorkerStatus(
            running=False, error=ValueError("Error parsing object at 0x7f8b12345679")
        ),
    }
    poll_status = WorkerGroupPollStatus(worker_statuses=statuses)
    error_str = poll_status.get_error_string()

    assert (
        error_str == "[Rank 0,1 Error Snippet]:\nError parsing object at 0x7f8b12345678"
    )


def test_get_error_string_long_error():
    """
    Simulate two workers with identical long error string.
    """
    long_error_str = "test string" * 200
    statuses = {
        0: WorkerStatus(running=False, error=long_error_str),
        1: WorkerStatus(running=False, error=long_error_str),
    }
    poll_status = WorkerGroupPollStatus(worker_statuses=statuses)
    error_str = poll_status.get_error_string()

    expected_error_str = (
        "[Rank 0,1 Error Snippet]:\n"
        + long_error_str[: ERR_CHAR_LIMIT // 2]
        + "...\n... (Output truncated. See individual worker logs for full details) ...\n"
        + long_error_str[len(long_error_str) - ERR_CHAR_LIMIT // 2 :]
    )
    assert error_str == expected_error_str


def test_normalize_error_string():
    """Test that _normalize_error_string properly handles all types of numbers."""
    error = """Traceback (most recent call last):
File "/home/ray/default/train_benchmark.py", line 35, in train_fn_per_worker
File "/tmp/ray/session_2025-08-07_23-49-55_617067_2585/runtime_resources/working_dir_files/_ray_pkg_5abd79ca51ba0ed4/runner.py", line 282, in run"""
    result = _normalize_error_string(error)

    assert (
        result
        == """Traceback (most recent call last):
File "/home/ray/default/train_benchmark.py", line <NUM>, in train_fn_per_worker
File "/tmp/ray/session_<NUM>-<NUM>-<NUM>_<NUM>-<NUM>-<NUM>_<NUM>_<NUM>/runtime_resources/working_dir_files/_ray_pkg_<NUM>abd<NUM>ca<NUM>ba<NUM>ed<NUM>/runner.py", line <NUM>, in run"""
    )


def test_failing_replica_group_indices():
    """Test that failing_replica_group_indices maps worker failures to replica groups."""
    statuses = {
        0: WorkerStatus(running=True),
        1: WorkerStatus(running=True),
        2: WorkerStatus(running=True),
        3: WorkerStatus(running=False, error=RuntimeError("Worker 3 failed")),
    }
    poll_status = WorkerGroupPollStatus(
        worker_statuses=statuses,
        worker_rank_to_replica_group_rank={0: 0, 1: 0, 2: 1, 3: 1},
    )
    assert poll_status.failing_replica_group_indices == {1}


def test_failing_replica_group_indices_no_mapping():
    """Test that failing_replica_group_indices returns empty set when no mapping."""
    statuses = {
        0: WorkerStatus(running=False, error=RuntimeError("fail")),
    }
    poll_status = WorkerGroupPollStatus(worker_statuses=statuses)
    assert poll_status.failing_replica_group_indices == set()


def test_get_preemption_info_none():
    """No worker echoes a preemption signal."""
    statuses = {
        0: WorkerStatus(running=True),
        1: WorkerStatus(running=True),
    }
    poll_status = WorkerGroupPollStatus(worker_statuses=statuses)
    assert poll_status.get_preemption_info() is None


def test_get_preemption_info_returns_echoed_signal():
    """The first non-None echoed PreemptionInfo is returned."""
    info = PreemptionInfo(deadline_ms=123, preempted_node_to_ranks={"node-a": [0]})
    statuses = {
        0: WorkerStatus(running=True, preemption_info=info),
        1: WorkerStatus(running=True),
    }
    poll_status = WorkerGroupPollStatus(worker_statuses=statuses)
    assert poll_status.get_preemption_info() is info


def _make_mock_worker_group(monkeypatch, num_workers: int, timeout_s: float):
    monkeypatch.setenv(WORKER_HEALTH_CHECK_TIMEOUT_S_ENV_VAR, str(timeout_s))
    wg = WorkerGroup(
        train_run_context=create_dummy_run_context(),
        worker_group_context=WorkerGroupContext(
            run_attempt_id="test_run_attempt_id",
            train_fn_ref=DummyObjectRefWrapper(lambda: None),
            num_workers=num_workers,
            resources_per_worker={"CPU": 1},
        ),
    )
    workers = [MagicMock(name=f"worker_{i}") for i in range(num_workers)]
    state = MagicMock()
    state.workers = workers
    wg._worker_group_state = state
    return wg, workers


def test_poll_status_retries_transient_actor_unavailable(monkeypatch):
    wg, workers = _make_mock_worker_group(monkeypatch, num_workers=2, timeout_s=10.0)
    poll_refs = [object(), object(), object(), object()]
    workers[0].actor.poll_status.remote.side_effect = [poll_refs[0], poll_refs[2]]
    workers[1].actor.poll_status.remote.side_effect = [poll_refs[1], poll_refs[3]]

    results = {
        poll_refs[0]: ActorUnavailableError("connection reset", actor_id=None),
        poll_refs[1]: WorkerStatus(running=True),
        poll_refs[2]: WorkerStatus(running=True),
        poll_refs[3]: WorkerStatus(running=True),
    }

    def fake_get(ref):
        val = results[ref]
        if isinstance(val, Exception):
            raise val
        return val

    monkeypatch.setattr(
        wg_mod.ray, "wait", lambda refs, num_returns=None, timeout=None: (refs, [])
    )
    monkeypatch.setattr(wg_mod.ray, "get", fake_get)
    now = [0.0]
    monkeypatch.setattr(wg_mod, "time_monotonic", lambda: now[0])

    first = wg.poll_status(timeout=1.0)
    assert not first.errors
    assert first.worker_statuses[0].running is True
    assert first.worker_statuses[0].error is None
    assert first.worker_statuses[1].running is True
    assert 0 not in wg._world_rank_to_ongoing_poll
    assert wg._world_rank_to_unavailable_start_time == {0: 0.0}

    now[0] = 2.0
    second = wg.poll_status(timeout=1.0)
    assert not second.errors
    assert second.worker_statuses[0].running is True
    assert not wg._world_rank_to_unavailable_start_time
    assert workers[0].actor.poll_status.remote.call_count == 2


def test_poll_status_persistent_actor_unavailable_fails_after_timeout(monkeypatch):
    wg, workers = _make_mock_worker_group(monkeypatch, num_workers=1, timeout_s=10.0)
    unavailable = ActorUnavailableError("connection reset", actor_id=None)
    workers[0].actor.poll_status.remote.side_effect = [object(), object(), object()]

    monkeypatch.setattr(
        wg_mod.ray, "wait", lambda refs, num_returns=None, timeout=None: (refs, [])
    )

    def raise_unavailable(ref):
        raise unavailable

    monkeypatch.setattr(wg_mod.ray, "get", raise_unavailable)
    now = [0.0]
    monkeypatch.setattr(wg_mod, "time_monotonic", lambda: now[0])

    assert not wg.poll_status(timeout=1.0).errors

    now[0] = 10.0
    assert not wg.poll_status(timeout=1.0).errors

    now[0] = 10.1
    status = wg.poll_status(timeout=1.0)
    assert list(status.errors) == [0]
    assert status.worker_statuses[0].running is False
    error = status.errors[0]
    assert isinstance(error, WorkerHealthCheckFailedError)
    assert error.health_check_failure is unavailable


@pytest.mark.parametrize(
    "exc",
    [
        RayActorError(error_msg="actor error"),
        ActorDiedError(),
        RuntimeError("unexpected failure"),
    ],
)
def test_poll_status_non_unavailable_error_fails_promptly(monkeypatch, exc):
    wg, workers = _make_mock_worker_group(monkeypatch, num_workers=1, timeout_s=600.0)
    workers[0].actor.poll_status.remote.side_effect = [object()]
    wg._world_rank_to_unavailable_start_time[0] = 1.0

    monkeypatch.setattr(
        wg_mod.ray, "wait", lambda refs, num_returns=None, timeout=None: (refs, [])
    )

    def raise_exc(ref):
        raise exc

    monkeypatch.setattr(wg_mod.ray, "get", raise_exc)
    monkeypatch.setattr(wg_mod, "time_monotonic", lambda: 2.0)

    status = wg.poll_status(timeout=1.0)
    assert list(status.errors) == [0]
    assert status.worker_statuses[0].running is False
    error = status.errors[0]
    assert isinstance(error, WorkerHealthCheckFailedError)
    assert error.health_check_failure is exc
    assert not wg._world_rank_to_unavailable_start_time


def test_poll_status_preserves_timer_across_hang_and_unavailable(monkeypatch):
    wg, workers = _make_mock_worker_group(monkeypatch, num_workers=1, timeout_s=10.0)
    poll_refs = [object(), object()]
    workers[0].actor.poll_status.remote.side_effect = poll_refs
    now = [0.0]
    monkeypatch.setattr(wg_mod, "time_monotonic", lambda: now[0])

    def raise_unavailable(ref):
        raise ActorUnavailableError("connection reset", actor_id=None)

    monkeypatch.setattr(wg_mod.ray, "get", raise_unavailable)

    # Poll 1 at t=0: hangs.
    monkeypatch.setattr(
        wg_mod.ray, "wait", lambda refs, num_returns=None, timeout=None: ([], refs)
    )
    assert not wg.poll_status(timeout=1.0).errors
    assert wg._world_rank_to_ongoing_poll[0].start_time == 0.0

    # Poll 2 at t=8: hanging poll fails with ActorUnavailableError.
    now[0] = 8.0
    monkeypatch.setattr(
        wg_mod.ray, "wait", lambda refs, num_returns=None, timeout=None: (refs, [])
    )
    assert not wg.poll_status(timeout=1.0).errors
    assert wg._world_rank_to_unavailable_start_time == {0: 0.0}

    # Poll 3 at t=11: fresh poll hangs -> timeout counts from t=0, not t=8.
    now[0] = 11.0
    monkeypatch.setattr(
        wg_mod.ray, "wait", lambda refs, num_returns=None, timeout=None: ([], refs)
    )
    status = wg.poll_status(timeout=1.0)
    assert isinstance(status.errors[0], WorkerHealthCheckTimeoutError)


def _make_fake_train_context(is_running: bool = True, return_value=None):
    ctx = MagicMock()
    ctx.execution_context.result_queue = queue.Queue(maxsize=1)
    ctx.execution_context.training_thread_runner.get_error.return_value = None
    ctx.execution_context.training_thread_runner.is_running.return_value = is_running
    ctx.execution_context.training_thread_runner.get_return_value.return_value = (
        return_value
    )
    ctx.preemption_context.preemption_info = None
    ctx.health_lock = threading.Lock()
    ctx.probe_results = {}
    ctx.health_report = None
    return ctx


def test_worker_poll_status_retains_unacked_report(monkeypatch):
    ctx = _make_fake_train_context(is_running=True, return_value="done")
    monkeypatch.setattr(worker_mod, "get_train_context", lambda: ctx)
    worker = RayTrainWorker()

    r1 = _TrainingReport(checkpoint=None, metrics={"step": 0}, validation=False)
    r2 = _TrainingReport(checkpoint=None, metrics={"step": 1}, validation=False)
    ctx.execution_context.result_queue.put(r1)

    first = worker.poll_status(ack_report_seq=0)
    assert first.training_report is r1
    assert first.training_report_seq == 1
    assert first.running is True

    # Training thread can enqueue the next report while r1 awaits ack.
    ctx.execution_context.result_queue.put(r2)

    # Retrying with the same ack_report_seq re-delivers r1 without popping r2.
    retry = worker.poll_status(ack_report_seq=0)
    assert retry.training_report is r1
    assert retry.training_report_seq == 1

    # Acking seq 1 advances to r2.
    ctx.execution_context.training_thread_runner.is_running.return_value = False
    second = worker.poll_status(ack_report_seq=1)
    assert second.training_report is r2
    assert second.training_report_seq == 2
    assert second.running is True
    assert second.return_value is None

    # Losing the reply for the final report keeps running=True until acked.
    retry_final = worker.poll_status(ack_report_seq=1)
    assert retry_final.training_report is r2
    assert retry_final.training_report_seq == 2
    assert retry_final.running is True
    assert retry_final.return_value is None

    # Acking seq 2 finishes draining and returns the training return value.
    finished = worker.poll_status(ack_report_seq=2)
    assert finished.training_report is None
    assert finished.training_report_seq is None
    assert finished.running is False
    assert finished.return_value == "done"


def test_worker_clear_result_queue_clears_pending_report(monkeypatch):
    ctx = _make_fake_train_context(is_running=True)
    monkeypatch.setattr(worker_mod, "get_train_context", lambda: ctx)
    worker = RayTrainWorker()

    r1 = _TrainingReport(checkpoint=None, metrics={"step": 0}, validation=False)
    ctx.execution_context.result_queue.put(r1)

    polled = worker.poll_status(ack_report_seq=0)
    assert polled.training_report is r1
    assert ctx.execution_context.result_queue.empty()

    assert worker.clear_result_queue() is True
    after_clear = worker.poll_status(ack_report_seq=0)
    assert after_clear.training_report is None
    assert after_clear.training_report_seq is None


def test_poll_status_preserves_report_when_reply_is_lost(monkeypatch):
    ctx = _make_fake_train_context(is_running=True)
    monkeypatch.setattr(worker_mod, "get_train_context", lambda: ctx)
    real_worker = RayTrainWorker()

    wg, workers = _make_mock_worker_group(monkeypatch, num_workers=1, timeout_s=10.0)
    reports = [
        _TrainingReport(checkpoint=None, metrics={"step": step}, validation=False)
        for step in range(3)
    ]
    remaining = list(reports)

    def enqueue_if_space():
        if remaining and not ctx.execution_context.result_queue.full():
            ctx.execution_context.result_queue.put(remaining.pop(0))

    enqueue_if_space()

    # Execute real_worker.poll_status on every remote call, but inject
    # ActorUnavailableError on the first reply to simulate a TCP reset eating it.
    ref_results = {}
    call_index = [0]

    def fake_remote(ack_report_seq=None):
        enqueue_if_space()
        status = real_worker.poll_status(ack_report_seq=ack_report_seq)
        ref = object()
        call_index[0] += 1
        if call_index[0] == 1:
            ref_results[ref] = ActorUnavailableError(
                "connection reset after reply", actor_id=None
            )
        else:
            ref_results[ref] = status
        return ref

    workers[0].actor.poll_status.remote.side_effect = fake_remote

    def fake_get(ref):
        val = ref_results[ref]
        if isinstance(val, Exception):
            raise val
        return val

    monkeypatch.setattr(
        wg_mod.ray, "wait", lambda refs, num_returns=None, timeout=None: (refs, [])
    )
    monkeypatch.setattr(wg_mod.ray, "get", fake_get)
    monkeypatch.setattr(wg_mod, "time_monotonic", lambda: 0.0)

    received_steps = []
    # Poll 1: worker popped step 0, but reply is lost to ActorUnavailableError.
    first = wg.poll_status(timeout=1.0)
    assert not first.errors
    assert first.worker_statuses[0].training_report is None

    # Polls 2..4: step 0 is re-delivered, followed by steps 1 and 2.
    for _ in range(3):
        poll = wg.poll_status(timeout=1.0)
        assert not poll.errors
        report = poll.worker_statuses[0].training_report
        assert report is not None
        received_steps.append(report.metrics["step"])

    assert received_steps == [0, 1, 2]
    assert wg._world_rank_to_acked_report_seq == {0: 3}


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-x", __file__]))
