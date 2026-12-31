"""HTTP-layer tests: FastAPI app + fake resolver + real SandboxHost logic.

No Ray cluster and no runsc: the resolver seam replaces actor creation with
in-process ``SandboxHost`` instances driven by ``FakeSandboxRuntime``. The
``TestClient`` context manager keeps one event loop alive across requests so
background boot tasks progress between calls, exactly like a live server.
"""

import re
import sys

import pytest
from fastapi.testclient import TestClient

from ray.experimental.sandbox.backend.registry import BACKEND_MEMORY_OVERHEAD_BYTES
from ray.experimental.sandbox.exceptions import SandboxExecError
from ray.experimental.sandbox.http.app import (
    RayActorHandleResolver,
    build_app,
    create_app,
)
from ray.experimental.sandbox.http.schemas import SandboxAPISettings
from ray.experimental.sandbox.http.tests.conftest import (
    FakeExecResult,
    FakeResolver,
    FakeSandboxRuntime,
)

BASE = "/api/v1"


def _client(resolver: FakeResolver, settings: SandboxAPISettings = None) -> TestClient:
    app = create_app(settings or SandboxAPISettings(), handle_resolver=resolver)
    return TestClient(app)


def _create_sandbox(client: TestClient, **overrides) -> dict:
    body = {"image": "python:3.12-slim", **overrides}
    response = client.post(f"{BASE}/sandboxes", json=body)
    assert response.status_code == 202, response.text
    return response.json()


def _wait_running(client: TestClient, sandbox_id: str) -> dict:
    for _ in range(100):
        response = client.get(
            f"{BASE}/sandboxes/{sandbox_id}", params={"wait_seconds": 1}
        )
        assert response.status_code == 200, response.text
        info = response.json()
        if info["status"] not in ("pending", "pulling", "starting"):
            return info
    raise AssertionError("sandbox never left its boot states")


# ----------------------------------------------------------------------
# Auth
# ----------------------------------------------------------------------


def test_bearer_auth_enforced_when_token_configured(
    fake_resolver: FakeResolver, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", "sekret")
    with _client(fake_resolver) as client:
        # Health stays public.
        assert client.get(f"{BASE}/health").status_code == 200

        response = client.get(f"{BASE}/sandboxes")
        assert response.status_code == 401
        assert response.json()["error"]["code"] == "unauthorized"

        response = client.get(
            f"{BASE}/sandboxes", headers={"Authorization": "Bearer wrong"}
        )
        assert response.status_code == 401

        response = client.get(
            f"{BASE}/sandboxes", headers={"Authorization": "Bearer sekret"}
        )
        assert response.status_code == 200


def test_auth_disabled_without_token(
    fake_resolver: FakeResolver, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("RAY_SANDBOX_API_TOKEN", raising=False)
    with _client(fake_resolver) as client:
        assert client.get(f"{BASE}/sandboxes").status_code == 200


def test_non_ascii_authorization_header_is_unauthorized(
    fake_resolver: FakeResolver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A header the token comparison cannot treat as text is a 401, not a
    server error."""
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", "sekret")
    with _client(fake_resolver) as client:
        response = client.get(
            f"{BASE}/sandboxes",
            headers={"Authorization": "Bearer sékret".encode("latin-1")},
        )
        assert response.status_code == 401
        assert response.json()["error"]["code"] == "unauthorized"


# ----------------------------------------------------------------------
# Sandbox lifecycle
# ----------------------------------------------------------------------


def test_create_then_poll_until_running(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        info = _create_sandbox(client, labels={"team": "eval"})
        # The boot task starts immediately, so the 202 body reports whatever
        # early state it reached — any pre-terminal status is legitimate.
        assert info["status"] in ("pending", "pulling", "starting", "running")
        assert info["sandbox_id"].startswith("sb-")
        assert info["image"] == "python:3.12-slim"
        assert info["labels"] == {"team": "eval"}

        running = _wait_running(client, info["sandbox_id"])
        assert running["status"] == "running"
        assert running["error"] is None

        (runtime,) = fake_resolver.runtimes
        assert "readonly" not in runtime.create_calls[0]


@pytest.mark.parametrize("readonly", [False, "false", 0, None])
def test_create_ignores_readonly_false(fake_resolver: FakeResolver, readonly) -> None:
    """Clients written for the removed readonly field still send
    readonly=false. The request is accepted and the field isn't passed on:
    every sandbox is writable."""
    with _client(fake_resolver) as client:
        info = _create_sandbox(client, readonly=readonly)
        _wait_running(client, info["sandbox_id"])

    (runtime,) = fake_resolver.runtimes
    assert "readonly" not in runtime.create_calls[0]


@pytest.mark.parametrize("readonly", [True, "true", 1])
def test_create_readonly_true_is_422(fake_resolver: FakeResolver, readonly) -> None:
    """readonly=true asked for a root filesystem the sandbox can't write. No
    sandbox has one now, so the request is refused instead of answered with
    a writable sandbox."""
    with _client(fake_resolver) as client:
        response = client.post(
            f"{BASE}/sandboxes",
            json={"image": "python:3.12-slim", "readonly": readonly},
        )
        assert response.status_code == 422, response.text
        assert "readonly=true is no longer supported" in response.text

    assert fake_resolver.runtimes == []


def test_create_maps_resources_to_actor_options_and_limits(
    fake_resolver: FakeResolver,
) -> None:
    with _client(fake_resolver) as client:
        info = _create_sandbox(
            client,
            resources={
                "cpu_request": 0.5,
                "cpu_limit": 2.0,
                "memory_request_mb": 256,
                "memory_limit_mb": 2048,
                "custom": {"gvisor": 1.0},
            },
        )
        _wait_running(client, info["sandbox_id"])

    (options,) = fake_resolver.create_options
    assert options["num_cpus"] == 0.5
    assert options["memory"] == 256 * 1024 * 1024
    assert options["resources"] == {"gvisor": 1.0}

    (runtime,) = fake_resolver.runtimes
    create_call = runtime.create_calls[0]
    assert create_call["cpu"] == 2.0
    assert create_call["memory"] == "2048Mi"


def test_create_passes_the_disk_limit_to_the_runtime(
    fake_resolver: FakeResolver,
) -> None:
    with _client(fake_resolver) as client:
        # Every sandbox has an overlay to cap, with or without a workdir.
        info = _create_sandbox(client, resources={"disk_limit_mb": 10240})
        _wait_running(client, info["sandbox_id"])
        info = _create_sandbox(
            client,
            workdir="/workspace",
            resources={"disk_limit_mb": 512},
        )
        _wait_running(client, info["sandbox_id"])

    assert [r.create_calls[0]["disk"] for r in fake_resolver.runtimes] == [
        "10240Mi",
        "512Mi",
    ]


def test_create_defaults_request_to_limit(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        _create_sandbox(client, resources={"cpu_limit": 4.0, "memory_limit_mb": 512})

    (options,) = fake_resolver.create_options
    assert options["num_cpus"] == 4.0
    assert options["memory"] == 512 * 1024 * 1024


def test_create_default_actor_cpus_without_resources(
    fake_resolver: FakeResolver,
) -> None:
    with _client(fake_resolver) as client:
        _create_sandbox(client)

    (options,) = fake_resolver.create_options
    assert options["num_cpus"] == 1.0
    assert "memory" not in options


def test_create_ttl_over_cap_rejected(fake_resolver: FakeResolver) -> None:
    settings = SandboxAPISettings(max_ttl_seconds=100)
    with _client(fake_resolver, settings) as client:
        response = client.post(
            f"{BASE}/sandboxes",
            json={"image": "x", "ttl_seconds": 101},
        )
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "invalid_request"


def test_create_null_ttl_clamped_to_server_cap(
    fake_resolver: FakeResolver,
) -> None:
    settings = SandboxAPISettings(max_ttl_seconds=1234)
    with _client(fake_resolver, settings) as client:
        info = _create_sandbox(client, ttl_seconds=None)
        assert info["ttl_seconds"] == 1234


def test_create_omitted_ttl_defaults_to_server_cap(
    fake_resolver: FakeResolver,
) -> None:
    """Omitting ttl_seconds and sending null agree: both take the server cap,
    so a cap below one hour never rejects an ordinary create."""
    settings = SandboxAPISettings(max_ttl_seconds=600)
    with _client(fake_resolver, settings) as client:
        response = client.post(f"{BASE}/sandboxes", json={"image": "x"})
        assert response.status_code == 202, response.text
        assert response.json()["ttl_seconds"] == 600


def test_create_missing_image_is_422(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        assert client.post(f"{BASE}/sandboxes", json={}).status_code == 422


def test_client_token_makes_create_idempotent(
    fake_resolver: FakeResolver,
) -> None:
    with _client(fake_resolver) as client:
        first = client.post(
            f"{BASE}/sandboxes",
            json={"image": "x", "client_token": "trial-42"},
        )
        assert first.status_code == 202
        second = client.post(
            f"{BASE}/sandboxes",
            json={"image": "x", "client_token": "trial-42"},
        )
        assert second.status_code == 200
        assert second.json()["sandbox_id"] == first.json()["sandbox_id"]
        assert len(fake_resolver.runtimes) == 1
        assert fake_resolver.create_options[0]["get_if_exists"] is True


def test_random_ids_are_long_and_skip_get_if_exists(
    fake_resolver: FakeResolver,
) -> None:
    """A fresh id has 88 random bits, so its create needs no get-or-create
    (which would attach a colliding client to someone else's sandbox)."""
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
    assert re.fullmatch(r"sb-[0-9a-f]{22}", info["sandbox_id"])
    assert fake_resolver.create_options[0]["get_if_exists"] is False


def test_get_unknown_sandbox_404(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        response = client.get(f"{BASE}/sandboxes/sb-missing")
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "sandbox_not_found"


def test_delete_is_idempotent_and_kills_actor(
    fake_resolver: FakeResolver,
) -> None:
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]
        _wait_running(client, sandbox_id)

        response = client.delete(f"{BASE}/sandboxes/{sandbox_id}")
        assert response.status_code == 200
        assert response.json() == {
            "sandbox_id": sandbox_id,
            "status": "terminated",
        }
        assert fake_resolver.killed == [sandbox_id]
        (runtime,) = fake_resolver.runtimes
        assert runtime.deleted == [runtime.instance_id]

        # Gone now, and deleting again still succeeds.
        assert client.get(f"{BASE}/sandboxes/{sandbox_id}").status_code == 404
        assert client.delete(f"{BASE}/sandboxes/{sandbox_id}").status_code == 200


def test_boot_failure_surfaces_as_error_status(
    fake_resolver: FakeResolver,
) -> None:
    runtime = FakeSandboxRuntime()
    runtime.pull_error = RuntimeError("no such image")
    fake_resolver.next_runtime = runtime
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        final = _wait_running(client, info["sandbox_id"])
        assert final["status"] == "error"
        assert "no such image" in final["error"]


def test_list_sandboxes_with_label_filter(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        a = _create_sandbox(client, labels={"job": "j1", "role": "env"})
        b = _create_sandbox(client, labels={"job": "j2"})

        response = client.get(f"{BASE}/sandboxes")
        assert response.status_code == 200
        assert {s["sandbox_id"] for s in response.json()["sandboxes"]} == {
            a["sandbox_id"],
            b["sandbox_id"],
        }

        response = client.get(f"{BASE}/sandboxes", params=[("label", "job=j1")])
        assert [s["sandbox_id"] for s in response.json()["sandboxes"]] == [
            a["sandbox_id"]
        ]

        response = client.get(f"{BASE}/sandboxes", params=[("label", "nonsense")])
        assert response.status_code == 400


# ----------------------------------------------------------------------
# Execs
# ----------------------------------------------------------------------


def test_exec_submit_and_poll(fake_resolver: FakeResolver) -> None:
    runtime = FakeSandboxRuntime()
    runtime.exec_results = [FakeExecResult(exit_code=3, stdout="done")]
    fake_resolver.next_runtime = runtime
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]
        _wait_running(client, sandbox_id)

        response = client.post(
            f"{BASE}/sandboxes/{sandbox_id}/execs",
            json={
                "command": ["bash", "-c", "exit 3"],
                "cwd": "/app",
                "env": {"A": "1"},
                "timeout_seconds": 5,
            },
        )
        assert response.status_code == 202, response.text
        exec_id = response.json()["exec_id"]
        assert exec_id.startswith("ex-")

        response = client.get(
            f"{BASE}/sandboxes/{sandbox_id}/execs/{exec_id}",
            params={"wait_seconds": 10},
        )
        assert response.status_code == 200
        result = response.json()
        assert result["status"] == "completed"
        assert result["exit_code"] == 3
        assert result["stdout"] == "done"

        exec_call = runtime.exec_calls[-1]
        assert exec_call["command"] == ["bash", "-c", "exit 3"]
        assert exec_call["cwd"] == "/app"
        assert exec_call["env"] == {"A": "1"}
        assert exec_call["timeout"] == 5


def test_results_over_max_exec_history_bytes_are_evicted_404(
    fake_resolver: FakeResolver,
) -> None:
    runtime = FakeSandboxRuntime()
    runtime.exec_results = [
        FakeExecResult(stdout="12345678"),
        FakeExecResult(stdout="abcdefgh", stderr="ABCDEFGH"),
    ]
    fake_resolver.next_runtime = runtime
    settings = SandboxAPISettings(
        max_output_bytes=8, max_file_bytes=8, max_exec_history_bytes=16
    )
    with _client(fake_resolver, settings) as client:
        sandbox_id = _create_sandbox(client)["sandbox_id"]
        _wait_running(client, sandbox_id)
        urls = []
        for _ in range(2):
            exec_id = client.post(
                f"{BASE}/sandboxes/{sandbox_id}/execs", json={"command": "true"}
            ).json()["exec_id"]
            urls.append(f"{BASE}/sandboxes/{sandbox_id}/execs/{exec_id}")
            client.get(urls[-1], params={"wait_seconds": 10})
        first, second = [client.get(url) for url in urls]
        assert first.status_code == 404
        assert first.json()["error"]["code"] == "exec_not_found"
        assert second.status_code == 200
        assert second.json()["stderr"] == "ABCDEFGH"


def test_exec_on_unknown_sandbox_404(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        response = client.post(
            f"{BASE}/sandboxes/sb-missing/execs", json={"command": "true"}
        )
        assert response.status_code == 404


def test_unknown_exec_id_404(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]
        _wait_running(client, sandbox_id)
        response = client.get(f"{BASE}/sandboxes/{sandbox_id}/execs/ex-nope")
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "exec_not_found"


def test_exec_while_booting_is_409(fake_resolver: FakeResolver) -> None:
    import threading

    runtime = FakeSandboxRuntime()
    runtime.pull_gate = threading.Event()
    fake_resolver.next_runtime = runtime
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]

        response = client.post(
            f"{BASE}/sandboxes/{sandbox_id}/execs", json={"command": "true"}
        )
        assert response.status_code == 409
        assert response.json()["error"]["code"] == "conflict"

        runtime.pull_gate.set()
        _wait_running(client, sandbox_id)
        response = client.post(
            f"{BASE}/sandboxes/{sandbox_id}/execs", json={"command": "true"}
        )
        assert response.status_code == 202


def test_exec_timeout_over_cap_rejected(fake_resolver: FakeResolver) -> None:
    settings = SandboxAPISettings(max_exec_timeout_seconds=10.0)
    with _client(fake_resolver, settings) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]
        _wait_running(client, sandbox_id)
        response = client.post(
            f"{BASE}/sandboxes/{sandbox_id}/execs",
            json={"command": "true", "timeout_seconds": 11},
        )
        assert response.status_code == 400


def test_empty_command_is_422(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]
        _wait_running(client, sandbox_id)
        response = client.post(
            f"{BASE}/sandboxes/{sandbox_id}/execs", json={"command": "  "}
        )
        assert response.status_code == 422


# ----------------------------------------------------------------------
# Files
# ----------------------------------------------------------------------


def test_file_put_and_get_roundtrip(fake_resolver: FakeResolver) -> None:
    runtime = FakeSandboxRuntime()
    runtime.readable_files["/data/report.bin"] = b"\x00\x01binary"
    fake_resolver.next_runtime = runtime
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]
        _wait_running(client, sandbox_id)

        response = client.put(
            f"{BASE}/sandboxes/{sandbox_id}/files",
            params={"path": "/data/in.bin"},
            content=b"payload-bytes",
        )
        assert response.status_code == 204
        assert runtime.written_files["/data/in.bin"] == b"payload-bytes"

        response = client.get(
            f"{BASE}/sandboxes/{sandbox_id}/files",
            params={"path": "/data/report.bin"},
        )
        assert response.status_code == 200
        assert response.content == b"\x00\x01binary"
        assert response.headers["content-type"].startswith("application/octet-stream")


def test_file_get_missing_404(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]
        _wait_running(client, sandbox_id)
        response = client.get(
            f"{BASE}/sandboxes/{sandbox_id}/files", params={"path": "/nope"}
        )
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "file_not_found"


def test_file_put_too_large_413(fake_resolver: FakeResolver) -> None:
    settings = SandboxAPISettings(max_file_bytes=8)
    with _client(fake_resolver, settings) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]
        _wait_running(client, sandbox_id)
        response = client.put(
            f"{BASE}/sandboxes/{sandbox_id}/files",
            params={"path": "/big"},
            content=b"123456789",
        )
        assert response.status_code == 413
        assert response.json()["error"]["code"] == "payload_too_large"


def test_file_get_too_large_413(fake_resolver: FakeResolver) -> None:
    runtime = FakeSandboxRuntime()
    runtime.readable_files["/big"] = b"123456789"
    fake_resolver.next_runtime = runtime
    settings = SandboxAPISettings(max_file_bytes=8)
    with _client(fake_resolver, settings) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]
        _wait_running(client, sandbox_id)
        response = client.get(
            f"{BASE}/sandboxes/{sandbox_id}/files", params={"path": "/big"}
        )
        assert response.status_code == 413
        assert response.json()["error"]["code"] == "file_too_large"


def test_file_relative_path_400(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        sandbox_id = info["sandbox_id"]
        response = client.put(
            f"{BASE}/sandboxes/{sandbox_id}/files",
            params={"path": "relative/path"},
            content=b"x",
        )
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "invalid_request"


def test_file_ops_while_booting_409(fake_resolver: FakeResolver) -> None:
    import threading

    runtime = FakeSandboxRuntime()
    runtime.pull_gate = threading.Event()
    fake_resolver.next_runtime = runtime
    try:
        with _client(fake_resolver) as client:
            info = _create_sandbox(client)
            sandbox_id = info["sandbox_id"]
            response = client.put(
                f"{BASE}/sandboxes/{sandbox_id}/files",
                params={"path": "/x"},
                content=b"x",
            )
            assert response.status_code == 409
    finally:
        runtime.pull_gate.set()


class _UnschedulableHandle:
    """Mimics a handle whose actor Ray reports as permanently unschedulable."""

    def __getattr__(self, name: str):
        class _Method:
            def remote(self, *args, **kwargs):
                import asyncio

                async def _raise():
                    exc_type = type("ActorUnschedulableError", (Exception,), {})
                    raise exc_type("resource shapes cannot fit the cluster")

                return asyncio.get_running_loop().create_task(_raise())

        return _Method()


def test_unschedulable_actor_maps_to_409(fake_resolver: FakeResolver) -> None:
    client = _client(fake_resolver, _fast_settings())
    fake_resolver.handles["sb-unsched0001"] = _UnschedulableHandle()

    response = client.get(f"{BASE}/sandboxes/sb-unsched0001")

    assert response.status_code == 409, response.text
    assert response.json()["error"]["code"] == "unschedulable"


class _StalledHandle:
    """Mimics a handle to a created-but-unscheduled detached actor: every
    remote call returns an awaitable that never resolves."""

    def __getattr__(self, name: str):
        class _Method:
            def remote(self, *args, **kwargs):
                import asyncio

                return asyncio.get_running_loop().create_future()

        return _Method()


def _fast_settings() -> SandboxAPISettings:
    return SandboxAPISettings(scheduling_grace_seconds=0.2)


def test_get_sandbox_reports_pending_while_actor_is_scheduling(
    fake_resolver: FakeResolver,
) -> None:
    client = _client(fake_resolver, _fast_settings())
    fake_resolver.handles["sb-stalled0001"] = _StalledHandle()

    response = client.get(f"{BASE}/sandboxes/sb-stalled0001")

    assert response.status_code == 200, response.text
    info = response.json()
    assert info["status"] == "pending"
    assert info["sandbox_id"] == "sb-stalled0001"


def test_exec_on_scheduling_actor_is_409(fake_resolver: FakeResolver) -> None:
    client = _client(fake_resolver, _fast_settings())
    fake_resolver.handles["sb-stalled0001"] = _StalledHandle()

    response = client.post(
        f"{BASE}/sandboxes/sb-stalled0001/execs", json={"command": "echo hi"}
    )

    assert response.status_code == 409, response.text
    assert "scheduled" in response.json()["error"]["message"]


def test_delete_on_scheduling_actor_reports_terminating_without_killing(
    fake_resolver: FakeResolver,
) -> None:
    """An actor that does not answer within the grace is either unscheduled or
    busy with a slow runsc delete; killing it could orphan a running
    container, so the API reports "terminating" and leaves the queued
    terminate() to finish (the host exits on its own afterwards)."""
    client = _client(fake_resolver, _fast_settings())
    fake_resolver.handles["sb-stalled0001"] = _StalledHandle()

    response = client.delete(f"{BASE}/sandboxes/sb-stalled0001")

    assert response.status_code == 200, response.text
    assert response.json() == {
        "sandbox_id": "sb-stalled0001",
        "status": "terminating",
    }
    assert fake_resolver.killed == []


def test_list_includes_scheduling_sandboxes_as_pending(
    fake_resolver: FakeResolver,
) -> None:
    client = _client(fake_resolver, _fast_settings())
    _create_sandbox(client)
    fake_resolver.handles["sb-stalled0001"] = _StalledHandle()

    response = client.get(f"{BASE}/sandboxes")

    assert response.status_code == 200, response.text
    statuses = {s["sandbox_id"]: s["status"] for s in response.json()["sandboxes"]}
    assert statuses["sb-stalled0001"] == "pending"


def test_shell_passthrough_to_runtime(fake_resolver: FakeResolver) -> None:
    """The create-level and per-exec shell fields reach the sandbox runtime."""
    with _client(fake_resolver) as client:
        info = _create_sandbox(client, shell="/bin/sh")
        _wait_running(client, info["sandbox_id"])

        response = client.post(
            f"{BASE}/sandboxes/{info['sandbox_id']}/execs",
            json={"command": "echo hi", "shell": "/bin/dash"},
        )
        assert response.status_code == 202, response.text
        exec_id = response.json()["exec_id"]
        result = client.get(
            f"{BASE}/sandboxes/{info['sandbox_id']}/execs/{exec_id}",
            params={"wait_seconds": 5},
        ).json()
        assert result["status"] == "completed"

        runtime = fake_resolver.runtimes[0]
        assert runtime.create_calls[0]["shell"] == "/bin/sh"
        assert runtime.exec_calls[0]["shell"] == "/bin/dash"


def test_exec_user_passthrough(fake_resolver: FakeResolver) -> None:
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        _wait_running(client, info["sandbox_id"])

        response = client.post(
            f"{BASE}/sandboxes/{info['sandbox_id']}/execs",
            json={"command": "id", "user": "1000:1000"},
        )
        assert response.status_code == 202, response.text
        exec_id = response.json()["exec_id"]
        client.get(
            f"{BASE}/sandboxes/{info['sandbox_id']}/execs/{exec_id}",
            params={"wait_seconds": 5},
        )
        assert fake_resolver.runtimes[0].exec_calls[0]["user"] == "1000:1000"


def test_invalid_network_mode_is_422(fake_resolver: FakeResolver) -> None:
    client = _client(fake_resolver)
    response = client.post(
        f"{BASE}/sandboxes", json={"image": "python:3.12", "network": "bridge"}
    )
    assert response.status_code == 422


@pytest.mark.parametrize("workdir", ["sub", "./sub"])
def test_relative_workdir_is_422(fake_resolver: FakeResolver, workdir: str) -> None:
    """runsc refuses a relative cwd only when the container starts, which is
    after the create request was answered."""
    client = _client(fake_resolver)
    response = client.post(
        f"{BASE}/sandboxes", json={"image": "python:3.12", "workdir": workdir}
    )
    assert response.status_code == 422
    assert "workdir must be an absolute path" in response.text


def test_create_passes_cidr_allowlist_and_reports_it(
    fake_resolver: FakeResolver,
) -> None:
    with _client(fake_resolver) as client:
        info = _create_sandbox(client, network="public", cidr_allowlist=["10.0.1.5/24"])
        assert info["cidr_allowlist"] == ["10.0.1.0/24"]
        running = _wait_running(client, info["sandbox_id"])
        assert running["status"] == "running", running
        assert running["network"] == "public"
        assert running["cidr_allowlist"] == ["10.0.1.0/24"]
        (runtime,) = fake_resolver.runtimes
        assert runtime.create_calls[0]["cidr_allowlist"] == ["10.0.1.0/24"]


def test_create_reports_the_default_allowlist(fake_resolver: FakeResolver) -> None:
    """A public sandbox created without a list runs with ["internet"], and the
    create response says so, as describe() does once the sandbox runs."""
    with _client(fake_resolver) as client:
        public = _create_sandbox(client, network="public")
        assert public["cidr_allowlist"] == ["internet"]
        running = _wait_running(client, public["sandbox_id"])
        assert running["cidr_allowlist"] == ["internet"]
        assert _create_sandbox(client)["cidr_allowlist"] is None


def test_cidr_allowlist_without_public_network_is_422(
    fake_resolver: FakeResolver,
) -> None:
    client = _client(fake_resolver)
    response = client.post(
        f"{BASE}/sandboxes",
        json={"image": "python:3.12", "cidr_allowlist": ["10.0.0.0/8"]},
    )
    assert response.status_code == 422


def test_host_network_and_rootful_need_server_opt_in(
    fake_resolver: FakeResolver,
) -> None:
    """network="host" shares the node's network and Ray ports, so clients get
    it, "sandbox", or rootless=false only where the server allows them."""
    client = _client(fake_resolver)
    for overrides in (
        {"network": "host"},
        {"network": "sandbox", "rootless": False},
        {"network": "public", "rootless": False},
    ):
        response = client.post(
            f"{BASE}/sandboxes", json={"image": "python:3.12", **overrides}
        )
        assert response.status_code == 403, (overrides, response.text)
        assert response.json()["error"]["code"] == "forbidden"
    assert fake_resolver.runtimes == []

    settings = SandboxAPISettings(
        allowed_network_modes=["none", "public", "host"], allow_rootful=True
    )
    with _client(fake_resolver, settings) as client:
        info = _create_sandbox(client, network="host", rootless=False)
        assert _wait_running(client, info["sandbox_id"])["network"] == "host"


def test_backends_need_server_opt_in(fake_resolver: FakeResolver) -> None:
    """A client gets the server's default backend, or names one the server
    allows."""
    client = _client(fake_resolver)
    response = client.post(
        f"{BASE}/sandboxes",
        json={"image": "python:3.12", "backend": "cloud-hypervisor"},
    )
    assert response.status_code == 403, response.text
    assert response.json()["error"]["code"] == "forbidden"
    assert fake_resolver.runtimes == []
    response = client.post(
        f"{BASE}/sandboxes", json={"image": "python:3.12", "backend": "qemu"}
    )
    assert response.status_code == 422
    # With no default_backend, the hosting worker's RAY_SANDBOX_BACKEND
    # picks it, whatever allowed_backends lists.
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        _wait_running(client, info["sandbox_id"])
    assert fake_resolver.runtimes[-1].create_calls[-1]["backend"] is None
    assert "label_selector" not in fake_resolver.create_options[-1]

    settings = SandboxAPISettings(
        default_backend="cloud-hypervisor",
        allowed_backends=["gvisor", "cloud-hypervisor"],
    )
    with _client(fake_resolver, settings) as client:
        for request, expected in (
            ({}, "cloud-hypervisor"),
            ({"backend": "gvisor"}, "gvisor"),
        ):
            info = _create_sandbox(
                client, resources={"memory_limit_mb": 512}, **request
            )
            _wait_running(client, info["sandbox_id"])
            create_call = fake_resolver.runtimes[-1].create_calls[-1]
            assert create_call["backend"] == expected
            # The host reserves what a VM uses beyond the sandbox's memory.
            assert create_call["memory"] == "512Mi"
            overhead = BACKEND_MEMORY_OVERHEAD_BYTES.get(expected, 0)
            assert fake_resolver.create_options[-1]["memory"] == (512 << 20) + overhead
            # A VM sandbox's host runs only on a node that can run VMs, as
            # sandbox.create() places its actor.
            assert fake_resolver.create_options[-1].get("label_selector") == (
                {"sandbox.ray.io/cloud-hypervisor": "true"}
                if expected == "cloud-hypervisor"
                else None
            )


@pytest.mark.parametrize(
    "refused",
    [
        {"resources": {"disk_limit_mb": 1024}},
        {"resources": {"memory_limit_mb": 128}},
        {"network": "host"},
    ],
)
def test_what_a_vm_cant_have_is_refused_at_once(
    fake_resolver: FakeResolver, refused: dict
) -> None:
    """The client learns it from the request, not from a sandbox that never
    boots. gVisor takes the same request."""
    settings = SandboxAPISettings(
        allowed_backends=["gvisor", "cloud-hypervisor"],
        allowed_network_modes=["none", "host"],
    )
    with _client(fake_resolver, settings) as client:
        request = {"image": "python:3.12", **refused}
        response = client.post(
            f"{BASE}/sandboxes", json={**request, "backend": "cloud-hypervisor"}
        )
        assert response.status_code == 400, response.text
        assert response.json()["error"]["code"] == "invalid_request"
        assert "cloud-hypervisor" in response.json()["error"]["message"]
        assert fake_resolver.runtimes == []
        response = client.post(
            f"{BASE}/sandboxes", json={**request, "backend": "gvisor"}
        )
        assert response.status_code == 202, response.text


def test_default_backend_must_be_allowed() -> None:
    with pytest.raises(ValueError, match="qemu"):
        SandboxAPISettings(allowed_backends=["gvisor", "qemu"])
    with pytest.raises(ValueError, match="isn't in allowed_backends"):
        SandboxAPISettings(default_backend="cloud-hypervisor")
    SandboxAPISettings(
        default_backend="cloud-hypervisor", allowed_backends=["cloud-hypervisor"]
    )


def test_allowed_network_modes_must_be_known() -> None:
    with pytest.raises(ValueError, match="bridge"):
        SandboxAPISettings(allowed_network_modes=["public", "bridge"])


def test_max_exec_history_bytes_must_hold_one_full_result() -> None:
    with pytest.raises(ValueError, match="greater than 0"):
        SandboxAPISettings(max_exec_history_bytes=0)
    with pytest.raises(ValueError, match="max_exec_history_bytes"):
        SandboxAPISettings(
            max_output_bytes=8, max_file_bytes=8, max_exec_history_bytes=15
        )
    SandboxAPISettings(max_output_bytes=8, max_file_bytes=8, max_exec_history_bytes=16)


def test_max_exec_history_bytes_defaults_to_four_full_results() -> None:
    """Raising a cap alone still validates, and the budget follows it."""
    gib = 1024**3
    assert SandboxAPISettings().max_exec_history_bytes == gib
    assert SandboxAPISettings(max_file_bytes=2 * gib).max_exec_history_bytes == 8 * gib
    assert SandboxAPISettings(max_output_bytes=gib).max_exec_history_bytes == 8 * gib


def test_build_app_requires_a_token_unless_unauthenticated_is_allowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Serve's proxies listen on every node's address, so the builder refuses
    to run tokenless unless the operator says so explicitly."""
    monkeypatch.delenv("RAY_SANDBOX_API_TOKEN", raising=False)
    with pytest.raises(ValueError, match="RAY_SANDBOX_API_TOKEN"):
        build_app({})
    assert build_app({"allow_unauthenticated": True}) is not None
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", "sekret")
    assert build_app({}) is not None


def test_chunked_file_upload_via_append(fake_resolver: FakeResolver) -> None:
    """PUT ?append=true extends the file, so clients can chunk large uploads
    under proxy body-size limits."""
    with _client(fake_resolver) as client:
        info = _create_sandbox(client)
        _wait_running(client, info["sandbox_id"])
        base = f"{BASE}/sandboxes/{info['sandbox_id']}/files"

        assert (
            client.put(base, params={"path": "/big"}, content=b"aaa").status_code == 204
        )
        assert (
            client.put(
                base, params={"path": "/big", "append": "true"}, content=b"bbb"
            ).status_code
            == 204
        )

        runtime = fake_resolver.runtimes[0]
        assert runtime.written_files["/big"] == b"aaabbb"


class _UnavailableHandle:
    """Mimics a handle whose actor Ray reports as *transiently* unavailable (a
    restart or network blip). ``ActorUnavailableError`` subclasses
    ``RayActorError``, so the app must map it to 503 rather than the 404 it
    maps a genuine death to — otherwise a client_token retry during the blip
    is misread as "gone" and kills a live sandbox."""

    def __getattr__(self, name: str):
        class _Method:
            def remote(self, *args, **kwargs):
                import asyncio

                async def _raise():
                    ray_actor_error = type("RayActorError", (Exception,), {})
                    exc_type = type("ActorUnavailableError", (ray_actor_error,), {})
                    raise exc_type("actor is restarting")

                return asyncio.get_running_loop().create_task(_raise())

        return _Method()


def test_transient_actor_unavailable_maps_to_503(
    fake_resolver: FakeResolver,
) -> None:
    client = _client(fake_resolver, _fast_settings())
    fake_resolver.handles["sb-unavail0001"] = _UnavailableHandle()

    response = client.get(f"{BASE}/sandboxes/sb-unavail0001")

    assert response.status_code == 503, response.text
    assert response.json()["error"]["code"] == "sandbox_unavailable"


class _DeadHandle:
    """Mimics a handle whose actor has genuinely died (``ActorDiedError``, a
    ``RayActorError`` subclass): the app maps it to 404 so a client_token
    retry recreates it."""

    def __getattr__(self, name: str):
        class _Method:
            def remote(self, *args, **kwargs):
                import asyncio

                async def _raise():
                    ray_actor_error = type("RayActorError", (Exception,), {})
                    exc_type = type("ActorDiedError", (ray_actor_error,), {})
                    raise exc_type("actor has died")

                return asyncio.get_running_loop().create_task(_raise())

        return _Method()


def test_list_reports_unavailable_sandboxes_as_pending(
    fake_resolver: FakeResolver,
) -> None:
    """One restarting actor must not turn the whole listing into a 503."""
    client = _client(fake_resolver, _fast_settings())
    healthy = _create_sandbox(client)
    fake_resolver.handles["sb-unavail0001"] = _UnavailableHandle()

    response = client.get(f"{BASE}/sandboxes")

    assert response.status_code == 200, response.text
    statuses = {s["sandbox_id"]: s["status"] for s in response.json()["sandboxes"]}
    assert statuses["sb-unavail0001"] == "pending"
    assert healthy["sandbox_id"] in statuses


def test_dead_actor_maps_to_404(fake_resolver: FakeResolver) -> None:
    client = _client(fake_resolver, _fast_settings())
    fake_resolver.handles["sb-deadone0001"] = _DeadHandle()

    response = client.get(f"{BASE}/sandboxes/sb-deadone0001")

    assert response.status_code == 404, response.text
    assert response.json()["error"]["code"] == "sandbox_not_found"
    assert fake_resolver.forgotten == ["sb-deadone0001"]


class _BrokenHandle:
    """Mimics a handle whose calls fail with an unexpected error."""

    def __getattr__(self, name: str):
        class _Method:
            def remote(self, *args, **kwargs):
                import asyncio

                async def _raise():
                    raise RuntimeError("unexpected failure")

                return asyncio.get_running_loop().create_task(_raise())

        return _Method()


def test_list_skips_sandboxes_that_fail_unexpectedly(
    fake_resolver: FakeResolver,
) -> None:
    """One broken sandbox must not fail the whole listing."""
    client = _client(fake_resolver, _fast_settings())
    healthy = _create_sandbox(client)
    fake_resolver.handles["sb-broken00001"] = _BrokenHandle()

    response = client.get(f"{BASE}/sandboxes")

    assert response.status_code == 200, response.text
    ids = [s["sandbox_id"] for s in response.json()["sandboxes"]]
    assert ids == [healthy["sandbox_id"]]


def test_file_write_failure_maps_to_409(fake_resolver: FakeResolver) -> None:
    runtime = FakeSandboxRuntime()
    runtime.write_error = SandboxExecError("sh: can't create /etc/x: Read-only")
    fake_resolver.next_runtime = runtime
    with _client(fake_resolver) as client:
        sandbox_id = _create_sandbox(client)["sandbox_id"]
        _wait_running(client, sandbox_id)
        response = client.put(
            f"{BASE}/sandboxes/{sandbox_id}/files",
            params={"path": "/etc/x"},
            content=b"hi",
        )
    assert response.status_code == 409, response.text
    error = response.json()["error"]
    assert error["code"] == "write_failed"
    assert "Read-only" in error["message"]


def test_resolver_reuses_one_actor_class_and_caches_fresh_handles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import ray

    exported = []
    lookups = []

    class _ActorClass:
        def options(self, **options):
            return self

        def remote(self, **kwargs):
            return object()

    def fake_remote(cls):
        exported.append(cls)
        return _ActorClass()

    def fake_get_actor(name, namespace=None):
        lookups.append(name)
        return f"handle-{name}"

    monkeypatch.setattr(ray, "remote", fake_remote)
    monkeypatch.setattr(ray, "get_actor", fake_get_actor)
    resolver = RayActorHandleResolver(SandboxAPISettings())

    fresh = resolver.create("sb-fresh", {}, {}, get_if_exists=False)
    resolver.create("sb-token", {}, {}, get_if_exists=True)

    # One ActorClass (one class export) for every create.
    assert len(exported) == 1
    # A fresh random name is served from the cache ...
    assert resolver.get("sb-fresh") is fresh
    # ... a deterministic one always goes to ray.get_actor, which follows
    # deaths and re-creations under the same name.
    assert resolver.get("sb-token") == "handle-sb-token"
    resolver.forget("sb-fresh")
    assert resolver.get("sb-fresh") == "handle-sb-fresh"
    assert lookups == ["sb-token", "sb-fresh"]


def test_resolver_prefers_the_node_the_image_maps_to(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import ray
    from ray.experimental.sandbox.http import resolver as resolver_module

    options = []

    class _ActorClass:
        def options(self, **actor_options):
            options.append(actor_options)
            return self

        def remote(self, **kwargs):
            return object()

    monkeypatch.setattr(ray, "remote", lambda cls: _ActorClass())
    monkeypatch.setattr(
        resolver_module,
        "image_scheduling_strategy",
        lambda image, **demand: ("strategy", image, demand),
    )
    resolver = RayActorHandleResolver(SandboxAPISettings())
    resolver.create(
        "sb-1",
        {
            "num_cpus": 2,
            "num_gpus": 1,
            "memory": 1 << 30,
            "resources": {"gvisor": 1},
            "label_selector": {"zone": "a"},
        },
        {"spec": {"image": "python:3.12-slim", "backend": "gvisor"}},
        get_if_exists=False,
    )
    assert options[0]["scheduling_strategy"] == (
        "strategy",
        "python:3.12-slim",
        {
            "num_cpus": 2,
            "num_gpus": 1,
            "memory": 1 << 30,
            "resources": {"gvisor": 1},
            "label_selector": {"zone": "a"},
            "backend": "gvisor",
        },
    )
    assert options[0]["resources"] == {"gvisor": 1}
    # A placement in the actor options wins, and Ray takes only one of a
    # scheduling strategy and a placement group.
    for own in ("scheduling_strategy", "placement_group"):
        resolver.create(
            "sb-2",
            {"num_cpus": 2, own: "the caller's"},
            {"spec": {"image": "python:3.12-slim"}},
            get_if_exists=False,
        )
        assert options[-1][own] == "the caller's"
        assert set(options[-1]) & {"scheduling_strategy", "placement_group"} == {own}


class _LosesFirstBoot(FakeResolver):
    """The first create's boot() never reaches the actor, as when its replica
    dies right after registering the actor."""

    def create(self, *args, **kwargs):
        handle = super().create(*args, **kwargs)
        if len(self.create_options) > 1:
            return handle

        class _DropBoot:
            def __getattr__(self, name):
                if name != "boot":
                    return getattr(handle, name)

                class _Dropped:
                    def remote(self, *a, **k):
                        return None

                return _Dropped()

        return _DropBoot()


def test_client_token_retry_boots_a_stuck_sandbox() -> None:
    resolver = _LosesFirstBoot()
    with _client(resolver) as client:
        body = {"image": "x", "client_token": "trial-lost-boot"}
        sandbox_id = client.post(f"{BASE}/sandboxes", json=body).json()["sandbox_id"]
        assert resolver.runtimes == []  # never booted
        retry = client.post(f"{BASE}/sandboxes", json=body)
        assert retry.status_code == 200
        info = _wait_running(client, sandbox_id)
    assert info["status"] == "running"


def test_package_and_resolver_import_without_fastapi() -> None:
    """Only the REST app needs the Serve extra; importing the package or the
    resolver must not import FastAPI."""
    import subprocess

    code = (
        "import sys; import ray.experimental.sandbox.http; "
        "import ray.experimental.sandbox.http.resolver; "
        "assert 'fastapi' not in sys.modules, 'fastapi was imported'"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True)
    assert result.returncode == 0, result.stderr.decode()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
