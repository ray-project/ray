import asyncio
import sys

import pytest

from ray.dashboard.modules.state.state_head import RateLimitedModule


class FailedCallError(Exception):
    pass


class A(RateLimitedModule):
    def __init__(self, max_num_call: int):
        import logging

        super().__init__(max_num_call, logging.getLogger(__name__))

    @RateLimitedModule.enforce_max_concurrent_calls
    async def fn1(self, err: bool = False):
        if err:
            raise FailedCallError

        await asyncio.sleep(3)
        return True

    @RateLimitedModule.enforce_max_concurrent_calls
    async def fn2(self):
        await asyncio.sleep(3)
        return True

    async def limit_handler_(self):
        return False


@pytest.mark.asyncio
@pytest.mark.parametrize("extra_req_num", [-5, -3, -1, 0, 1, 3, 5])
async def test_max_concurrent_in_progress_functions(extra_req_num):
    """Test rate limiting for concurrent in-progress requests on StateHead"""
    max_req = 10
    a = A(max_num_call=max_req)

    # Run more than allowed concurrent async functions should trigger rate limiting
    res_arr = await asyncio.gather(
        *[a.fn1() if i % 2 == 0 else a.fn2() for i in range(max_req + extra_req_num)]
    )
    fail_cnt = 0
    for ok in res_arr:
        fail_cnt += 0 if ok else 1

    expected_fail_cnt = max(0, extra_req_num)
    assert fail_cnt == expected_fail_cnt, (
        f"{expected_fail_cnt} out of {max_req + extra_req_num} "
        f"concurrent runs should fail with max={max_req} but {fail_cnt}."
    )

    assert a.num_call_ == 0, "All requests should be done"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failures",
    [
        [True, True, True, True, True],
        [False, False, False, False, False],
        [False, True, False, True, False],
        [False, False, False, True, True],
        [True, True, False, False, False],
    ],
)
async def test_max_concurrent_with_exceptions(failures):

    max_req = 10
    a = A(max_num_call=max_req)

    # Run more than allowed concurrent async functions should trigger rate limiting
    res_arr = await asyncio.gather(
        *[a.fn1(err=should_throw_err) for should_throw_err in failures],
        return_exceptions=True,
    )

    expected_num_failure = sum(failures)

    actual_num_failure = 0
    for res in res_arr:
        if isinstance(res, FailedCallError):
            actual_num_failure += 1

    assert expected_num_failure == actual_num_failure, "All failures should be captured"
    assert a.num_call_ == 0, "Failure should decrement the counter correctly"


def test_task_field_extractors_cover_all_task_state_columns():
    """Guard against schema drift between TaskState and _TASK_FIELD_EXTRACTORS."""
    from ray.util.state.common import _TASK_FIELD_EXTRACTORS, TaskState

    expected = set(TaskState.list_columns(detail=True))
    actual = set(_TASK_FIELD_EXTRACTORS.keys())
    assert actual == expected, (
        f"Mismatch between _TASK_FIELD_EXTRACTORS and TaskState columns: "
        f"missing={expected - actual}, extra={actual - expected}"
    )


def test_protobuf_to_task_state_dict_full_and_projected():
    """Verify full and projected protobuf_to_task_state_dict extraction."""
    from ray.core.generated import common_pb2, gcs_pb2
    from ray.util.state.common import (
        TaskState,
        filter_fields,
        protobuf_to_task_state_dict,
    )

    # 1. Empty TaskEvents
    empty = filter_fields(
        protobuf_to_task_state_dict(gcs_pb2.TaskEvents()), TaskState, detail=True
    )
    assert empty["state"] == "NIL"
    assert empty["events"] == []
    assert empty["profiling_data"] == {}
    assert empty["actor_id"] is None
    assert empty["error_type"] is None
    assert empty["error_message"] is None

    # 2. Populated FAILED actor task with repr name, logs, profiling, resources
    msg = gcs_pb2.TaskEvents()
    msg.task_id = (42).to_bytes(24, "big")
    msg.job_id = bytes.fromhex("01000000")
    msg.attempt_number = 2
    msg.task_info.name = "MyActor.run"
    msg.task_info.func_or_class_name = "MyActor.run"
    msg.task_info.type = common_pb2.ACTOR_TASK
    msg.task_info.language = common_pb2.PYTHON
    msg.task_info.call_site = "foo.py:10"
    msg.task_info.required_resources["CPU"] = 2.0
    msg.task_info.label_selector["gpu"] = "a100"
    msg.state_updates.actor_repr_name = "CustomActor"
    msg.state_updates.worker_pid = 12345
    msg.state_updates.task_log_info.stdout_start = 10
    msg.state_updates.task_log_info.stdout_end = 99
    msg.state_updates.state_ts_ns[common_pb2.PENDING_ARGS_AVAIL] = 1_000_000_000
    msg.state_updates.state_ts_ns[common_pb2.RUNNING] = 2_000_000_000
    msg.state_updates.state_ts_ns[common_pb2.FAILED] = 3_000_000_000
    msg.state_updates.error_info.error_type = common_pb2.TASK_EXECUTION_EXCEPTION
    msg.state_updates.error_info.error_message = "\x1b[31mValueError\x1b[0m"
    ev = msg.profile_events.events.add()
    ev.event_name = "task:execute"
    ev.start_time = 2_000_000_000
    ev.end_time = 2_500_000_000
    ev.extra_data = '{"k": 1}'

    full = protobuf_to_task_state_dict(msg)
    assert full["name"] == "CustomActor.run"
    assert full["state"] == "FAILED"
    assert full["creation_time_ms"] == 1000.0
    assert full["start_time_ms"] == 2000.0
    assert full["end_time_ms"] == 3000.0
    assert len(full["events"]) == 3
    assert full["error_type"] == "TASK_EXECUTION_EXCEPTION"
    assert full["error_message"] == "ValueError"
    assert full["required_resources"] == {"CPU": 2.0}
    assert full["label_selector"] == {"gpu": "a100"}
    assert full["call_site"] == "foo.py:10"
    assert full["task_log_info"]["stdout_start"] == 10
    assert isinstance(full["task_log_info"]["stdout_start"], int)
    assert full["profiling_data"]["events"][0]["extra_data"] == {"k": 1}

    # 3. Projected subset matches full extraction
    subset = frozenset({"name", "func_or_class_name", "type", "state", "error_type"})
    projected = protobuf_to_task_state_dict(msg, fields=subset)
    assert set(projected.keys()) == set(subset)
    for k in subset:
        assert projected[k] == full[k]


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
