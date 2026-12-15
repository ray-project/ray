"""Unit tests for SandboxHost against a fake runtime (no Ray, no runsc)."""

import asyncio
import sys
import threading
import time

import pytest

from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxExecError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.http.host import SandboxHost
from ray.experimental.sandbox.http.schemas import DOCKER_DEFAULT_CAPABILITIES
from ray.experimental.sandbox.http.tests.conftest import (
    FakeExecResult,
    FakeSandboxRuntime,
)


def _make_host(
    runtime: FakeSandboxRuntime,
    *,
    spec_overrides=None,
    settings_overrides=None,
) -> SandboxHost:
    spec = {
        "image": "python:3.12-slim",
        "env": {"TASK_VAR": "1"},
        "workdir": "/",
        "ttl_seconds": 3600,
        "network": "none",
        "rootless": True,
        "capabilities": list(DOCKER_DEFAULT_CAPABILITIES),
        "cpu_limit": 2.0,
        "memory_limit_mb": 1024,
        "image_pull_timeout_seconds": 300.0,
        "start_timeout_seconds": 45.0,
        "labels": {"harbor-session-id": "abc"},
    }
    spec.update(spec_overrides or {})
    settings = {"max_output_bytes": 10 * 1024 * 1024, "max_exec_history": 256}
    settings.update(settings_overrides or {})
    return SandboxHost(
        sandbox_id="sb-test00000001",
        spec=spec,
        settings=settings,
        runtime_factory=lambda: runtime,
    )


# ----------------------------------------------------------------------
# Boot
# ----------------------------------------------------------------------


def test_boot_reaches_running_with_expected_create_kwargs() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime)

    async def scenario() -> dict:
        await host.boot()
        return await host.describe()

    info = asyncio.run(scenario())
    assert info["status"] == "running"
    assert info["error"] is None
    assert info["image"] == "python:3.12-slim"
    assert info["labels"] == {"harbor-session-id": "abc"}
    assert info["ttl_seconds"] == 3600
    assert info["expires_at"] is not None

    assert runtime.pull_calls == [
        {"image": "python:3.12-slim", "timeout_seconds": 300.0}
    ]
    (create_call,) = runtime.create_calls
    assert create_call["image"] == "python:3.12-slim"
    assert create_call["cpu"] == 2.0
    assert create_call["memory"] == "1024Mi"
    # No disk_limit_mb means no cap.
    assert create_call["disk"] == 0
    assert create_call["env"] == {"TASK_VAR": "1"}
    assert create_call["workdir"] == "/"
    # The API owns the TTL; the upstream runtime must not double-manage it.
    assert create_call["ttl_seconds"] is None
    # Every sandbox has a writable root filesystem; no knob is forwarded.
    assert "mount_workdir" not in create_call
    assert "readonly" not in create_call
    assert create_call["timeout_seconds"] == 45.0
    assert create_call["rootless"] is True
    assert create_call["network"] == "none"
    assert create_call["capabilities"] == list(DOCKER_DEFAULT_CAPABILITIES)
    assert "_oci_spec_transform_fn" not in create_call


def test_boot_passes_the_disk_limit_to_the_runtime() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime, spec_overrides={"disk_limit_mb": 2048})
    asyncio.run(host.boot())
    (create_call,) = runtime.create_calls
    assert create_call["disk"] == "2048Mi"


def test_boot_failure_is_pollable_not_raised() -> None:
    runtime = FakeSandboxRuntime()
    runtime.pull_error = SandboxCreationError("registry says no")
    host = _make_host(runtime)

    async def scenario() -> dict:
        await host.boot()
        return await host.describe()

    info = asyncio.run(scenario())
    assert info["status"] == "error"
    assert "registry says no" in info["error"]
    # Nothing was created, so nothing to delete.
    assert runtime.deleted == []


def test_boot_create_failure_cleans_up_nothing_and_reports() -> None:
    runtime = FakeSandboxRuntime()
    runtime.create_error = SandboxCreationError("runsc not found")
    host = _make_host(runtime)

    async def scenario() -> dict:
        await host.boot()
        return await host.describe()

    info = asyncio.run(scenario())
    assert info["status"] == "error"
    assert "runsc not found" in info["error"]


def test_unsupported_limits_fail_before_image_pull() -> None:
    runtime = FakeSandboxRuntime()
    runtime.resource_error = SandboxCreationError("Cannot enforce sandbox resources")
    host = _make_host(runtime)
    asyncio.run(host.boot())
    info = asyncio.run(host.describe())
    assert info["status"] == "error"
    assert "Cannot enforce" in info["error"]
    assert not runtime.pull_calls
    assert not runtime.create_calls


def test_memory_oom_is_reported_without_killing_host() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime)
    asyncio.run(host.boot())
    runtime.termination_reason = "Sandbox exceeded its enforced memory limit"
    info = asyncio.run(host.describe())
    assert info["status"] == "error"
    assert info["error"] == runtime.termination_reason
    assert runtime.deleted == []


def test_boot_is_idempotent() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime)

    async def scenario() -> None:
        await asyncio.gather(host.boot(), host.boot())
        await host.boot()

    asyncio.run(scenario())
    assert len(runtime.pull_calls) == 1
    assert len(runtime.create_calls) == 1


def test_describe_long_poll_wakes_on_status_change() -> None:
    runtime = FakeSandboxRuntime()
    runtime.pull_gate = threading.Event()
    host = _make_host(runtime)

    async def scenario() -> dict:
        boot_task = asyncio.create_task(host.boot())
        # Wait until the pull is actually in flight.
        while not runtime.pull_calls:
            await asyncio.sleep(0.01)
        assert (await host.describe())["status"] == "pulling"

        waiter = asyncio.create_task(host.describe(wait_seconds=10.0))
        await asyncio.sleep(0.05)
        runtime.pull_gate.set()
        info = await asyncio.wait_for(waiter, timeout=5.0)
        await boot_task
        return info

    info = asyncio.run(scenario())
    # The long-poll woke on the pulling->starting transition (or later).
    assert info["status"] in ("starting", "running")


def test_describe_until_booted_waits_through_the_boot_steps() -> None:
    """With until_booted, a long poll isn't over when the sandbox goes from
    pulling to starting: it returns once the sandbox runs."""
    runtime = FakeSandboxRuntime()
    runtime.pull_gate = threading.Event()
    runtime.create_gate = threading.Event()
    host = _make_host(runtime)

    async def scenario() -> tuple:
        boot_task = asyncio.create_task(host.boot())
        while not runtime.pull_calls:
            await asyncio.sleep(0.01)
        waiter = asyncio.create_task(
            host.describe(wait_seconds=10.0, until_booted=True)
        )
        runtime.pull_gate.set()
        while (await host.describe())["status"] != "starting":
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
        still_waiting = not waiter.done()
        runtime.create_gate.set()
        info = await asyncio.wait_for(waiter, timeout=5.0)
        await boot_task
        return still_waiting, info

    still_waiting, info = asyncio.run(scenario())
    assert still_waiting
    assert info["status"] == "running"


def test_describe_until_booted_gives_up_at_its_deadline() -> None:
    runtime = FakeSandboxRuntime()
    runtime.pull_gate = threading.Event()
    host = _make_host(runtime)

    async def scenario() -> dict:
        boot_task = asyncio.create_task(host.boot())
        while not runtime.pull_calls:
            await asyncio.sleep(0.01)
        info = await host.describe(wait_seconds=0.05, until_booted=True)
        runtime.pull_gate.set()
        await boot_task
        return info

    assert asyncio.run(scenario())["status"] == "pulling"


async def _held_describes(host: SandboxHost, runtime: FakeSandboxRuntime, count=1):
    """Start the boot and ``count`` held describes while the image is pulled."""
    boot_task = asyncio.create_task(host.boot())
    while not runtime.pull_calls:
        await asyncio.sleep(0.01)
    waiters = [
        asyncio.create_task(host.describe(wait_seconds=30.0, until_booted=True))
        for _ in range(count)
    ]
    # Let every describe reach its wait.
    await asyncio.sleep(0)
    return boot_task, waiters


def test_describe_until_booted_reports_a_failed_boot() -> None:
    runtime = FakeSandboxRuntime()
    runtime.pull_gate = threading.Event()
    runtime.pull_error = SandboxCreationError("registry says no")
    host = _make_host(runtime)

    async def scenario() -> dict:
        boot_task, (waiter,) = await _held_describes(host, runtime)
        runtime.pull_gate.set()
        info = await asyncio.wait_for(waiter, timeout=5.0)
        await boot_task
        return info

    info = asyncio.run(scenario())
    assert info["status"] == "error"
    assert "registry says no" in info["error"]


def test_describe_until_booted_reports_a_terminate_during_the_boot() -> None:
    runtime = FakeSandboxRuntime()
    runtime.pull_gate = threading.Event()
    host = _make_host(runtime)

    async def scenario() -> dict:
        boot_task, (waiter,) = await _held_describes(host, runtime)
        await host.terminate()
        info = await asyncio.wait_for(waiter, timeout=5.0)
        runtime.pull_gate.set()
        await boot_task
        return info

    assert asyncio.run(scenario())["status"] == "terminated"
    assert not runtime.create_calls


def test_describe_until_booted_answers_every_waiter() -> None:
    runtime = FakeSandboxRuntime()
    runtime.pull_gate = threading.Event()
    host = _make_host(runtime)

    async def scenario() -> list:
        boot_task, waiters = await _held_describes(host, runtime, count=3)
        runtime.pull_gate.set()
        infos = await asyncio.wait_for(asyncio.gather(*waiters), timeout=5.0)
        await boot_task
        return infos

    assert [info["status"] for info in asyncio.run(scenario())] == ["running"] * 3


# ----------------------------------------------------------------------
# Capabilities and network passthrough (behavior itself is covered by the
# core sandbox tests; the host only forwards SandboxConfig fields)
# ----------------------------------------------------------------------


def test_network_mode_passed_through_natively() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime, spec_overrides={"network": "sandbox"})
    asyncio.run(host.boot())

    (create_call,) = runtime.create_calls
    assert create_call["network"] == "sandbox"


def test_cidr_allowlist_passed_through_and_reported() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(
        runtime, spec_overrides={"network": "public", "cidr_allowlist": ["10.0.0.0/8"]}
    )
    asyncio.run(host.boot())

    (create_call,) = runtime.create_calls
    assert create_call["cidr_allowlist"] == ["10.0.0.0/8"]
    assert asyncio.run(host.describe())["cidr_allowlist"] == ["10.0.0.0/8"]


def test_default_public_allowlist_is_reported_and_changeable() -> None:
    """A public sandbox created without an allowlist runs under the default,
    the public internet, and reports it; one without network has none."""
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime, spec_overrides={"network": "public"})
    asyncio.run(host.boot())

    (create_call,) = runtime.create_calls
    assert create_call["cidr_allowlist"] is None
    assert asyncio.run(host.describe())["cidr_allowlist"] == ["internet"]
    info = asyncio.run(host.set_network_access(["internet:443"]))
    assert info["cidr_allowlist"] == ["internet:443"]

    no_network = _make_host(FakeSandboxRuntime(), spec_overrides={"network": "none"})
    asyncio.run(no_network.boot())
    assert asyncio.run(no_network.describe())["cidr_allowlist"] is None


def test_set_network_access_updates_runtime_and_info() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(
        runtime, spec_overrides={"network": "public", "cidr_allowlist": ["0.0.0.0/0"]}
    )
    asyncio.run(host.boot())

    info = asyncio.run(host.set_network_access(["52.0.0.1", "10.0.1.5/24"]))
    assert info["cidr_allowlist"] == ["52.0.0.1/32", "10.0.1.0/24"]
    assert runtime.allowlist_calls == [
        {"instance_id": runtime.instance_id, "cidrs": ["52.0.0.1/32", "10.0.1.0/24"]}
    ]

    assert asyncio.run(host.set_network_access(["nope"]))["error_code"] == "invalid"

    runtime.allowlist_error = SandboxError("nft: Protocol not supported")
    result = asyncio.run(host.set_network_access(["10.0.0.0/8"]))
    assert result["error_code"] == "internal"
    assert "Protocol not supported" in result["message"]
    # The reported allowlist is the one still in force.
    assert asyncio.run(host.describe())["cidr_allowlist"] == [
        "52.0.0.1/32",
        "10.0.1.0/24",
    ]


def test_set_network_access_conflicts() -> None:
    """Only a network="public" sandbox has an allowlist to change, and nothing
    is changed before the sandbox runs."""
    runtime = FakeSandboxRuntime()
    no_network = _make_host(runtime, spec_overrides={"network": "none"})
    asyncio.run(no_network.boot())
    result = asyncio.run(no_network.set_network_access(["10.0.0.0/8"]))
    assert result["error_code"] == "conflict"
    assert "only network='public'" in result["message"]

    not_running = _make_host(
        FakeSandboxRuntime(),
        spec_overrides={"network": "public", "cidr_allowlist": []},
    )
    result = asyncio.run(not_running.set_network_access(["10.0.0.0/8"]))
    assert result["error_code"] == "conflict"
    assert runtime.allowlist_calls == []


def test_explicit_capabilities_passed_through() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime, spec_overrides={"capabilities": ["CAP_CHOWN"]})
    asyncio.run(host.boot())

    (create_call,) = runtime.create_calls
    assert create_call["capabilities"] == ["CAP_CHOWN"]


def test_missing_capabilities_default_to_docker_set() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime, spec_overrides={"capabilities": None})
    asyncio.run(host.boot())

    (create_call,) = runtime.create_calls
    assert create_call["capabilities"] == list(DOCKER_DEFAULT_CAPABILITIES)


# ----------------------------------------------------------------------
# Exec jobs
# ----------------------------------------------------------------------


def test_exec_job_completes_with_passthrough_args() -> None:
    runtime = FakeSandboxRuntime()
    runtime.exec_results = [
        FakeExecResult(exit_code=7, stdout="out", stderr="err", duration_seconds=1.5)
    ]
    host = _make_host(runtime)

    async def scenario() -> dict:
        await host.boot()
        started = await host.start_exec(
            ["bash", "-c", "exit 7"],
            cwd="/app",
            env={"K": "V"},
            timeout_seconds=30.0,
        )
        assert started["status"] == "running"
        return await host.get_exec(started["exec_id"], wait_seconds=10.0)

    info = asyncio.run(scenario())
    assert info["status"] == "completed"
    assert info["exit_code"] == 7
    assert info["stdout"] == "out"
    assert info["stderr"] == "err"
    assert info["duration_seconds"] == 1.5
    assert info["stdout_truncated"] is False

    exec_call = runtime.exec_calls[-1]
    assert exec_call["command"] == ["bash", "-c", "exit 7"]
    assert exec_call["cwd"] == "/app"
    assert exec_call["env"] == {"K": "V"}
    assert exec_call["timeout"] == 30.0


def test_exec_timeout_maps_to_timeout_status() -> None:
    runtime = FakeSandboxRuntime()
    runtime.exec_error = SandboxTimeoutError("too slow")
    host = _make_host(runtime)

    async def scenario() -> dict:
        await host.boot()
        started = await host.start_exec("sleep 100", timeout_seconds=1.0)
        return await host.get_exec(started["exec_id"], wait_seconds=10.0)

    info = asyncio.run(scenario())
    assert info["status"] == "timeout"
    assert "timed out after 1.0 seconds" in info["error"]
    assert info["exit_code"] is None


@pytest.mark.parametrize(
    "error", [SandboxExecError("backend broke"), ValueError("surprise")]
)
def test_exec_errors_map_to_error_status(error: Exception) -> None:
    runtime = FakeSandboxRuntime()
    runtime.exec_error = error
    host = _make_host(runtime)

    async def scenario() -> dict:
        await host.boot()
        started = await host.start_exec("true")
        return await host.get_exec(started["exec_id"], wait_seconds=10.0)

    info = asyncio.run(scenario())
    assert info["status"] == "error"
    assert str(error) in info["error"]


def test_exec_output_truncated_with_marker() -> None:
    runtime = FakeSandboxRuntime()
    runtime.exec_results = [FakeExecResult(stdout="x" * 100, stderr="y")]
    host = _make_host(runtime, settings_overrides={"max_output_bytes": 10})

    async def scenario() -> dict:
        await host.boot()
        started = await host.start_exec("true")
        return await host.get_exec(started["exec_id"], wait_seconds=10.0)

    info = asyncio.run(scenario())
    # The runtime gets the cap too, so it never buffers more than that.
    assert runtime.exec_calls[-1]["max_output_bytes"] == 10
    assert info["stdout_truncated"] is True
    assert info["stdout"].startswith("x" * 10)
    assert "[truncated by ray-sandbox" in info["stdout"]
    assert info["stderr_truncated"] is False
    assert info["stderr"] == "y"


def test_exec_rejected_while_not_running() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime)

    async def scenario() -> dict:
        return await host.start_exec("true")

    result = asyncio.run(scenario())
    assert result["error_code"] == "conflict"
    assert "pending" in result["message"]


def test_get_exec_unknown_id() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime)

    async def scenario() -> dict:
        await host.boot()
        return await host.get_exec("ex-doesnotexist")

    result = asyncio.run(scenario())
    assert result["error_code"] == "exec_not_found"


def test_exec_history_evicts_oldest_finished() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime, settings_overrides={"max_exec_history": 2})

    async def scenario() -> tuple:
        await host.boot()
        ids = []
        for _ in range(3):
            started = await host.start_exec("true")
            await host.get_exec(started["exec_id"], wait_seconds=10.0)
            ids.append(started["exec_id"])
        first = await host.get_exec(ids[0])
        last = await host.get_exec(ids[-1])
        return first, last

    first, last = asyncio.run(scenario())
    assert first["error_code"] == "exec_not_found"
    assert last["status"] == "completed"


def _sized_results(runtime: FakeSandboxRuntime, hold=None) -> None:
    """Make ``"out N"`` print N bytes, and ``"hold"`` wait for ``hold``."""

    def exec_(instance_id, command, **kwargs):
        if command == "hold":
            assert hold.wait(timeout=10)
            return FakeExecResult(stdout="h")
        _, size = command.split()
        return FakeExecResult(stdout="o" * (int(size) - 2), stderr="ee")

    runtime.exec = exec_


async def _run(host: SandboxHost, command: str) -> str:
    started = await host.start_exec(command)
    await host.get_exec(started["exec_id"], wait_seconds=10.0)
    return started["exec_id"]


async def _kept(host: SandboxHost, *exec_ids: str) -> list:
    return ["error_code" not in await host.get_exec(exec_id) for exec_id in exec_ids]


def test_default_history_budget_tracks_file_and_output_caps():
    host = _make_host(
        FakeSandboxRuntime(),
        settings_overrides={
            "max_exec_history_bytes": None,
            "max_file_bytes": 12,
            "max_output_bytes": 10,
        },
    )
    assert host._max_exec_history_bytes == 4 * 20


def test_exec_history_bytes_evicts_oldest_results_first() -> None:
    """Output and a read file's content both count, and the oldest go first."""
    runtime = FakeSandboxRuntime()
    runtime.readable_files["/f"] = b"x" * 40
    _sized_results(runtime)
    host = _make_host(runtime, settings_overrides={"max_exec_history_bytes": 100})

    async def scenario() -> tuple:
        await host.boot()
        first = await _run(host, "out 40")
        read = (await host.fs_read("read", "/f"))["exec_id"]
        third = await _run(host, "out 40")
        after_third = await _kept(host, first, read, third)
        fourth = await _run(host, "out 90")
        after_fourth = await _kept(host, read, third, fourth)
        return after_third, after_fourth, await host.get_exec_by_key("read")

    after_third, after_fourth, read = asyncio.run(scenario())
    assert after_third == [False, True, True]
    assert after_fourth == [False, False, True]
    assert read["error_code"] == "exec_not_found"


def test_exec_history_bytes_never_evicts_a_running_exec() -> None:
    runtime = FakeSandboxRuntime()
    hold = threading.Event()
    _sized_results(runtime, hold)
    host = _make_host(runtime, settings_overrides={"max_exec_history_bytes": 100})

    async def scenario() -> tuple:
        await host.boot()
        running = (await host.start_exec("hold"))["exec_id"]
        first = await _run(host, "out 40")
        second = await _run(host, "out 80")
        kept = await _kept(host, running, first, second)
        hold.set()
        return kept, await host.get_exec(running, wait_seconds=10.0)

    kept, held = asyncio.run(scenario())
    assert kept == [True, False, True]
    assert held["status"] == "completed"
    assert held["stdout"] == "h"


def test_exec_history_bytes_keeps_the_result_that_just_finished() -> None:
    """A result over the whole budget is kept until the next one finishes."""
    runtime = FakeSandboxRuntime()
    _sized_results(runtime)
    host = _make_host(runtime, settings_overrides={"max_exec_history_bytes": 10})

    async def scenario() -> tuple:
        await host.boot()
        small = await _run(host, "out 5")
        big = await _run(host, "out 50")
        return await _kept(host, small), await host.get_exec(big)

    small_kept, big = asyncio.run(scenario())
    assert small_kept == [False]
    assert len(big["stdout"] + big["stderr"]) == 50


# ----------------------------------------------------------------------
# Files
# ----------------------------------------------------------------------


def test_file_roundtrip_and_not_found() -> None:
    runtime = FakeSandboxRuntime()
    runtime.readable_files["/data/in.txt"] = b"hello"
    host = _make_host(runtime)

    async def scenario() -> tuple:
        await host.boot()
        wrote = await host.write_file("/data/out.txt", b"payload")
        read = await host.read_file("/data/in.txt")
        missing = await host.read_file("/data/nope.txt")
        return wrote, read, missing

    wrote, read, missing = asyncio.run(scenario())
    assert wrote == {"ok": True}
    assert runtime.written_files["/data/out.txt"] == b"payload"
    assert read["ok"] is True
    assert read["content"] == b"hello"
    assert missing["error_code"] == "file_not_found"


def test_read_file_is_capped_by_max_file_bytes() -> None:
    """The runtime refuses a file over max_file_bytes before reading all of
    it, and the host reports that as too_large."""
    runtime = FakeSandboxRuntime()
    runtime.readable_files["/data/fits"] = b"1234"
    runtime.readable_files["/data/big"] = b"12345"
    host = _make_host(runtime, settings_overrides={"max_file_bytes": 4})

    async def scenario() -> tuple:
        await host.boot()
        return await host.read_file("/data/fits"), await host.read_file("/data/big")

    fits, big = asyncio.run(scenario())
    assert fits == {"ok": True, "content": b"1234"}
    assert big["error_code"] == "too_large"
    assert "4-byte max_file_bytes" in big["message"]


def test_file_ops_conflict_before_running() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime)

    async def scenario() -> tuple:
        return (
            await host.write_file("/x", b"1"),
            await host.read_file("/x"),
        )

    wrote, read = asyncio.run(scenario())
    assert wrote["error_code"] == "conflict"
    assert read["error_code"] == "conflict"


# ----------------------------------------------------------------------
# TTL and termination
# ----------------------------------------------------------------------


def test_ttl_deletes_sandbox_and_marks_terminated() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime, spec_overrides={"ttl_seconds": 0.05})

    async def scenario() -> dict:
        await host.boot()
        await asyncio.sleep(0.3)
        return await host.describe()

    info = asyncio.run(scenario())
    assert info["status"] == "terminated"
    assert runtime.deleted == [runtime.instance_id]


def test_terminate_cancels_running_exec_and_deletes() -> None:
    runtime = FakeSandboxRuntime()
    exec_gate = threading.Event()
    original_exec = runtime.exec

    def blocking_exec(*args, **kwargs):
        exec_gate.wait(timeout=30)
        return original_exec(*args, **kwargs)

    runtime.exec = blocking_exec
    host = _make_host(runtime)

    async def scenario() -> tuple:
        await host.boot()
        started = await host.start_exec("sleep forever")
        await asyncio.sleep(0.05)
        try:
            result = await host.terminate()
            info = await host.describe()
            exec_info = await host.get_exec(started["exec_id"])
        finally:
            exec_gate.set()
        return result, info, exec_info

    result, info, exec_info = asyncio.run(scenario())
    assert result == {"ok": True}
    assert info["status"] == "terminated"
    assert runtime.deleted == [runtime.instance_id]
    assert exec_info["status"] == "error"
    assert "terminated" in exec_info["error"]


def test_terminate_is_idempotent() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime)

    async def scenario() -> None:
        await host.boot()
        await host.terminate()
        await host.terminate()

    asyncio.run(scenario())
    assert runtime.deleted == [runtime.instance_id]


def test_shell_passthrough() -> None:
    """A sandbox-level shell reaches runtime.create only when set, and a
    per-exec shell reaches exec_async."""
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime, spec_overrides={"shell": "/bin/sh"})

    async def scenario() -> dict:
        await host.boot()
        started = await host.start_exec("echo hi", shell="/bin/dash")
        return await host.get_exec(started["exec_id"], wait_seconds=5)

    result = asyncio.run(scenario())
    assert result["status"] == "completed"
    assert runtime.create_calls[0]["shell"] == "/bin/sh"
    assert runtime.exec_calls[0]["shell"] == "/bin/dash"


def test_no_shell_in_spec_keeps_the_runtime_default() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime)

    asyncio.run(host.boot())
    # Omitted, not None: SandboxConfig.shell keeps its /bin/bash default.
    assert "shell" not in runtime.create_calls[0]


# ----------------------------------------------------------------------
# Terminate racing the boot
# ----------------------------------------------------------------------


async def _await_status(host: SandboxHost, status: str) -> None:
    for _ in range(500):
        if (await host.describe())["status"] == status:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"host never reached {status}")


def test_terminate_during_start_deletes_the_container() -> None:
    """A terminate() while runtime.create runs must not orphan the container:
    it waits for the create to settle and deletes the new instance."""
    runtime = FakeSandboxRuntime()
    runtime.create_gate = threading.Event()
    host = _make_host(runtime)

    async def scenario():
        boot = asyncio.create_task(host.boot())
        await _await_status(host, "starting")
        terminate = asyncio.create_task(host.terminate())
        await asyncio.sleep(0.1)
        waited = not terminate.done()
        runtime.create_gate.set()
        result = await asyncio.wait_for(terminate, 5)
        await boot
        return waited, result, await host.describe()

    waited, result, info = asyncio.run(scenario())
    assert waited, "terminate() returned before the starting container existed"
    assert result == {"ok": True}
    assert info["status"] == "terminated"
    assert runtime.deleted == [runtime.instance_id]


def test_terminate_during_pull_skips_the_create() -> None:
    """No container exists during the pull, so terminate() returns at once
    and the boot creates nothing once the pull finishes."""
    runtime = FakeSandboxRuntime()
    runtime.pull_gate = threading.Event()
    host = _make_host(runtime)

    async def scenario():
        boot = asyncio.create_task(host.boot())
        await _await_status(host, "pulling")
        result = await asyncio.wait_for(host.terminate(), 5)
        runtime.pull_gate.set()
        await boot
        return result, await host.describe()

    result, info = asyncio.run(scenario())
    assert result == {"ok": True}
    assert info["status"] == "terminated"
    assert runtime.create_calls == []
    assert runtime.deleted == []


def test_ttl_during_start_deletes_the_container() -> None:
    runtime = FakeSandboxRuntime()
    runtime.create_gate = threading.Event()
    host = _make_host(runtime, spec_overrides={"ttl_seconds": 0.05})

    async def scenario():
        boot = asyncio.create_task(host.boot())
        await _await_status(host, "starting")
        await asyncio.sleep(0.2)  # the TTL fired and is waiting on the create
        deleted_early = list(runtime.deleted)
        runtime.create_gate.set()
        await boot
        await _await_status(host, "terminated")
        return deleted_early

    deleted_early = asyncio.run(scenario())
    assert deleted_early == []
    assert runtime.deleted == [runtime.instance_id]


def test_boot_after_terminate_starts_nothing() -> None:
    runtime = FakeSandboxRuntime()
    host = _make_host(runtime)

    async def scenario():
        await host.terminate()
        await host.boot()
        return await host.describe()

    info = asyncio.run(scenario())
    assert info["status"] == "terminated"
    assert runtime.pull_calls == []
    assert runtime.create_calls == []


def test_write_failure_is_reported_not_raised() -> None:
    runtime = FakeSandboxRuntime()
    runtime.write_error = SandboxExecError("sh: can't create /etc/x: Read-only")
    host = _make_host(runtime)

    async def scenario():
        await host.boot()
        return await host.write_file("/etc/x", b"hi")

    result = asyncio.run(scenario())
    assert result["error_code"] == "write_failed"
    assert "Read-only" in result["message"]


def test_work_is_refused_while_terminating() -> None:
    """Execs, file ops, and network updates that arrive while terminate() is deleting the
    container are refused, although the status still reads running."""
    runtime = FakeSandboxRuntime()
    runtime.delete_gate = threading.Event()
    host = _make_host(runtime)

    async def scenario():
        await host.boot()
        terminate = asyncio.create_task(host.terminate())
        await asyncio.sleep(0.1)  # terminate() is blocked in the delete
        results = [
            await host.start_exec(["true"]),
            await host.write_file("/f", b"x"),
            await host.read_file("/f"),
            await host.set_network_access(["1.1.1.1/32"]),
        ]
        runtime.delete_gate.set()
        await terminate
        return results

    results = asyncio.run(scenario())
    assert [r["error_code"] for r in results] == ["conflict"] * 4
    assert all("terminating" in r["message"] for r in results)
    assert runtime.exec_calls == []


def test_network_updates_are_serialized() -> None:
    """Concurrent set_network_access calls swap the ruleset one at a time,
    and the recorded allowlist is the one applied last."""
    runtime = FakeSandboxRuntime()
    inside = [0, 0]  # [current, peak]
    counter_lock = threading.Lock()

    def slow_update(instance_id, cidrs):
        with counter_lock:
            inside[0] += 1
            inside[1] = max(inside[1], inside[0])
        time.sleep(0.05)
        runtime.allowlist_calls.append({"instance_id": instance_id, "cidrs": cidrs})
        with counter_lock:
            inside[0] -= 1

    runtime.set_egress_allowlist = slow_update
    host = _make_host(
        runtime,
        spec_overrides={"network": "public", "cidr_allowlist": ["0.0.0.0/0"]},
    )

    async def scenario():
        await host.boot()
        await asyncio.gather(
            *(host.set_network_access([c]) for c in ("1.1.1.1", "1.0.0.1", "9.9.9.9"))
        )
        return await host.describe()

    info = asyncio.run(scenario())
    assert inside[1] == 1
    assert info["cidr_allowlist"] == runtime.allowlist_calls[-1]["cidrs"]


# ----------------------------------------------------------------------
# File writes through stdin (fs_write jobs)
# ----------------------------------------------------------------------


def _write_host(runtime: FakeSandboxRuntime, max_file_bytes: int = 1024):
    return _make_host(runtime, settings_overrides={"max_file_bytes": max_file_bytes})


def test_stdin_write_acknowledges_a_repeated_chunk() -> None:
    runtime = FakeSandboxRuntime()
    host = _write_host(runtime)

    async def scenario():
        await host.boot()
        await host.fs_write_open("k", "/tmp/f")
        first = await host.stdin_write("k", b"abc", 0)
        # Its reply was lost and the caller sent it again.
        again = await host.stdin_write("k", b"abc", 0)
        # A different chunk at a stale offset is still a mismatch.
        stale = await host.stdin_write("k", b"xyz", 0)
        done = await host.stdin_write("k", b"de", 3, eof=True)
        return first, again, stale, done, await host.get_exec_by_key("k", 5)

    first, again, stale, done, job = asyncio.run(scenario())
    assert first == again == {"num_bytes_written": 3, "closed": False}
    assert stale["error_code"] == "offset_mismatch"
    assert done == {"num_bytes_written": 5, "closed": True}
    assert job["status"] == "completed"
    assert runtime.written_files["/tmp/f"] == b"abcde"


def test_stdin_write_after_too_large_stays_failed() -> None:
    runtime = FakeSandboxRuntime()
    host = _write_host(runtime, max_file_bytes=4)

    async def scenario():
        await host.boot()
        await host.fs_write_open("k", "/tmp/f")
        assert (await host.stdin_write("k", b"abc", 0))["num_bytes_written"] == 3
        big = await host.stdin_write("k", b"defg", 3)
        # A later chunk or EOF must neither revive the job nor write a file.
        more = await host.stdin_write("k", b"d", 3)
        eof = await host.stdin_write("k", b"", 3, eof=True)
        return big, more, eof, await host.get_exec_by_key("k")

    big, more, eof, job = asyncio.run(scenario())
    assert big["error_code"] == more["error_code"] == eof["error_code"] == "too_large"
    assert job["status"] == "error"
    assert job["failure_code"] == "too_large"
    assert "/tmp/f" not in runtime.written_files


def test_file_jobs_fail_instead_of_hanging() -> None:
    runtime = FakeSandboxRuntime()
    host = _write_host(runtime)

    def broken(*args, **kwargs):
        raise RuntimeError("disk on fire")

    async def scenario():
        await host.boot()
        runtime.write_file = broken
        runtime.read_file = broken
        await host.fs_write_open("w", "/tmp/f")
        closed = await host.stdin_write("w", b"abc", 0, eof=True)
        written = await host.get_exec_by_key("w", 5)
        first = await host.fs_read("r", "/tmp/f")
        # A repeat returns the finished job instead of waiting forever.
        again = await asyncio.wait_for(host.fs_read("r", "/tmp/f"), 5)
        return closed, written, first, again

    closed, written, first, again = asyncio.run(scenario())
    assert closed["closed"] is True
    assert (written["status"], written["failure_code"]) == ("error", "write_failed")
    assert first["status"] == again["status"] == "error"


def test_final_stdin_write_returns_before_the_file_is_written() -> None:
    """Writing a large file can outlast the facade's deadline for one call,
    so the final stdin write returns at once, and the job finishes when the
    file is written."""
    runtime = FakeSandboxRuntime()
    host = _write_host(runtime)
    release = threading.Event()
    write = runtime.write_file

    def slow_write(*args, **kwargs):
        release.wait(10)
        return write(*args, **kwargs)

    async def scenario():
        await host.boot()
        runtime.write_file = slow_write
        await host.fs_write_open("k", "/tmp/f")
        closed = await asyncio.wait_for(host.stdin_write("k", b"abc", 0, eof=True), 2)
        writing = await host.get_exec_by_key("k")
        release.set()
        return closed, writing, await host.get_exec_by_key("k", 5)

    closed, writing, done = asyncio.run(scenario())
    assert closed == {"num_bytes_written": 3, "closed": True}
    assert writing["status"] == "running"
    assert done["status"] == "completed"
    assert runtime.written_files["/tmp/f"] == b"abc"


def test_host_joins_starts_with_the_same_exec_key() -> None:
    """The host keeps each exec under the client's exec id, so a start that
    any facade replica retries joins the first one."""

    async def scenario():
        runtime = FakeSandboxRuntime()
        host = SandboxHost(
            "sb-keys", {"image": "img"}, {}, runtime_factory=lambda: runtime
        )
        await host.boot()
        first = await host.start_exec(["true"], exec_key="client-1")
        again = await host.start_exec(["true"], exec_key="client-1")
        done = await host.get_exec_by_key("client-1", wait_seconds=5)
        return (
            first["exec_id"],
            again["exec_id"],
            len(runtime.exec_calls),
            done["status"],
        )

    first, again, calls, status = asyncio.run(scenario())
    assert first == again
    assert calls == 1
    assert status == "completed"


async def _pre_booted_host(
    runtime: FakeSandboxRuntime, exits: list, **spec
) -> SandboxHost:
    """A running sandbox booted ahead of a create, as a node host pools them."""
    host = SandboxHost(
        "warm-1",
        {"image": "img", **spec},
        {},
        runtime_factory=lambda: runtime,
        on_exit=lambda: exits.append("pool"),
        pooled=True,
    )
    await host.boot()
    return host


def test_adopted_sandbox_enforces_the_creates_history_budget() -> None:
    async def scenario():
        runtime = FakeSandboxRuntime()
        _sized_results(runtime)
        host = await _pre_booted_host(runtime, [])
        host._adopt(
            "sb-adopted",
            {"image": "img"},
            {
                "max_output_bytes": 40,
                "max_file_bytes": 80,
                "max_exec_history_bytes": 80,
            },
        )
        ids = [await _run(host, "out 40") for _ in range(3)]
        return await _kept(host, *ids)

    assert asyncio.run(scenario()) == [False, True, True]


def test_adopted_sandbox_runs_execs_with_the_creates_env() -> None:
    """A pre-booted sandbox booted without the create's env, so a host that
    adopts one passes that env with every exec (an exec's own env wins)."""

    async def scenario():
        runtime = FakeSandboxRuntime()
        host = await _pre_booted_host(runtime, [])
        host._adopt(
            "sb-adopted",
            {"image": "img", "env": {"SECRET": "s", "MODE": "create"}},
            {"max_exec_history": 8},
        )
        await host.start_exec(["env"], env={"MODE": "exec"}, exec_key="k")
        await host.get_exec_by_key("k", wait_seconds=5)
        return host._sandbox_id, runtime.exec_calls[-1]["env"]

    sandbox_id, env = asyncio.run(scenario())
    assert sandbox_id == "sb-adopted"
    assert env == {"SECRET": "s", "MODE": "exec"}


def test_adopted_sandbox_lives_by_the_creates_ttl_and_exit() -> None:
    """Adoption replaces what the template gave the sandbox: its TTL is the
    create's, counted from the adoption, and when it runs out the sandbox
    leaves through the create's ``on_exit``, not the pool's."""

    async def scenario():
        runtime = FakeSandboxRuntime()
        exits = []
        host = await _pre_booted_host(runtime, exits, ttl_seconds=3600)
        templates_ttl = host._ttl_task
        host._adopt(
            "sb-adopted",
            {"image": "img", "ttl_seconds": 0.05, "labels": {"owner": "test"}},
            {},
            on_exit=lambda: exits.append("create"),
        )
        info = await host.describe()
        await asyncio.wait_for(host._ttl_task, timeout=5)
        return info, templates_ttl.cancelled(), exits, host._status, runtime.deleted

    info, template_cancelled, exits, status, deleted = asyncio.run(scenario())
    assert (info["sandbox_id"], info["status"]) == ("sb-adopted", "running")
    assert (info["ttl_seconds"], info["labels"]) == (0.05, {"owner": "test"})
    assert template_cancelled
    assert exits == ["create"]
    assert status == "terminated"
    assert deleted == ["ray-sandbox-fake0001"]


def test_terminating_an_adopted_sandbox_exits_through_the_create(monkeypatch) -> None:
    monkeypatch.setattr(
        "ray.experimental.sandbox.http.host._TERMINATE_EXIT_DELAY_SECONDS", 0.0
    )

    async def scenario():
        exits = []
        host = await _pre_booted_host(FakeSandboxRuntime(), exits)
        host._adopt(
            "sb-adopted", {"image": "img"}, {}, on_exit=lambda: exits.append("create")
        )
        await host.terminate()
        await asyncio.sleep(0.01)
        return exits

    assert asyncio.run(scenario()) == ["create"]


def test_only_a_pre_booted_sandbox_can_be_adopted_and_only_once() -> None:
    """``_adopt`` and ``_container_running`` are actor methods of every
    per-sandbox host as well; there, and on a sandbox a create already took,
    they change and tell nothing."""

    async def scenario():
        runtime = FakeSandboxRuntime()
        owned = _make_host(runtime)
        await owned.boot()
        with pytest.raises(RuntimeError, match="not a pre-booted sandbox"):
            owned._adopt("sb-other", {"image": "img"}, {})
        pooled = await _pre_booted_host(FakeSandboxRuntime(), [])
        checks = [owned._container_running(), pooled._container_running()]
        pooled._adopt("sb-first", {"image": "img"}, {})
        with pytest.raises(RuntimeError, match="not a pre-booted sandbox"):
            pooled._adopt("sb-second", {"image": "img"}, {})
        checks.append(pooled._container_running())
        await owned._shutdown()
        return owned._sandbox_id, pooled._sandbox_id, checks

    assert asyncio.run(scenario()) == (
        "sb-test00000001",
        "sb-first",
        [False, True, False],
    )


def test_host_forgets_keys_of_evicted_execs() -> None:
    """Exec keys go with the finished execs the history cap evicts."""

    async def scenario():
        runtime = FakeSandboxRuntime()
        host = SandboxHost(
            "sb-evict",
            {"image": "img"},
            {"max_exec_history": 2},
            runtime_factory=lambda: runtime,
        )
        await host.boot()
        for i in range(4):
            await host.start_exec(["true"], exec_key=f"k{i}")
            await host.get_exec_by_key(f"k{i}", wait_seconds=5)
        gone = await host.get_exec_by_key("k0")
        return sorted(host._exec_keys), gone.get("error_code")

    keys, gone = asyncio.run(scenario())
    assert keys == ["k2", "k3"]
    assert gone == "exec_not_found"


def test_file_jobs_stay_failed_after_terminate() -> None:
    """A read still running when the sandbox terminates must not report a
    success once it returns."""
    runtime = FakeSandboxRuntime()
    runtime.readable_files["/tmp/f"] = b"abc"
    gate = threading.Event()
    read_file = runtime.read_file

    def slow_read(*args):
        gate.wait(5)
        return read_file(*args)

    runtime.read_file = slow_read
    host = _make_host(runtime)

    async def scenario():
        await host.boot()
        read = asyncio.ensure_future(host.fs_read("k", "/tmp/f"))
        await asyncio.sleep(0.05)
        await host._shutdown()
        gate.set()
        await read
        return await host.get_exec_by_key("k")

    job = asyncio.run(scenario())
    assert job["status"] == "error"
    assert job.get("content") is None


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
