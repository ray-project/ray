"""End-to-end tests of the gRPC facade driven by the real Modal client SDK.

``test_grpc_facade.py`` speaks the wire contract through the vendored stubs;
these tests run an unmodified ``modal`` client against the facade instead, on
the same fake resolver and runtime as the REST tests, so a mismatch between
the vendored contract and the SDK shows up here, in each host mode. They
also cover importing the facade and the SDK in one process. Skipped when
``modal`` is not installed (it is not in the default CI image).
"""

from __future__ import annotations

import asyncio
import sys
import threading
from typing import Any, Callable, Iterator, Tuple

import grpc
import pytest

from ray.experimental.sandbox.http import grpc_facade
from ray.experimental.sandbox.http.tests.conftest import (
    FakeExecResult,
    FakeSandboxRuntime,
)

try:
    import modal
    from modal.exception import (
        AuthError,
        ConflictError,
        InvalidError,
        SandboxFilesystemFileTooLargeError,
        SandboxFilesystemNotFoundError,
    )

    _HAVE_MODAL = True
except ImportError:
    _HAVE_MODAL = False

pytestmark = pytest.mark.skipif(
    not _HAVE_MODAL, reason="modal is not installed (optional; absent in CI)"
)

_next_port = iter(range(50961, 50991))
_IMAGE = "python:3.12-slim"


class _FacadeThread:
    """The facade on its own event loop thread, as in a real deployment.

    The Modal SDK runs its own event loop and reaches the facade over
    loopback, which also satisfies its rule that a plain-http command router
    must be on localhost.
    """

    def __init__(self, hosting: Callable[[], Any], port: int) -> None:
        self._hosting = hosting
        self._port = port
        self._loop = asyncio.new_event_loop()
        self._server: Any = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._started = threading.Event()
        # The fakes behind the facade, made on its loop.
        self.fakes: Any = None

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_until_complete(self._start())
        self._started.set()
        self._loop.run_forever()

    async def _start(self) -> None:
        self.fakes = self._hosting()
        facade = grpc_facade.RaySandboxFacade(
            self.fakes.settings,
            handle_resolver=self.fakes.resolver,
            advertise_url=f"http://127.0.0.1:{self._port}",
        )
        self._server = grpc.aio.server(options=grpc_facade._SERVER_OPTIONS)
        grpc_facade.add_servicers_to_server(facade, self._server)
        self._server.add_insecure_port(f"127.0.0.1:{self._port}")
        await self._server.start()

    def __enter__(self) -> "_FacadeThread":
        self._thread.start()
        assert self._started.wait(10), "facade did not start"
        return self

    def __exit__(self, *exc_info: Any) -> None:
        stopped = self._server.stop(None)
        asyncio.run_coroutine_threadsafe(stopped, self._loop).result(10)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(10)


@pytest.fixture(autouse=True)
def _original_sandbox_api(monkeypatch) -> None:
    """The facade serves the SDK's original sandbox API, which modal 1.6
    stopped using by default (``MODAL_SANDBOX_V2``)."""
    monkeypatch.setenv("MODAL_SANDBOX_V2", "0")


@pytest.fixture
def facade(hosting, monkeypatch) -> Iterator[Tuple[Any, Any]]:
    """The fakes behind a facade, and an SDK client of it."""
    port = next(_next_port)
    # The SDK reads its server URL from the environment when a client opens.
    monkeypatch.setenv("MODAL_SERVER_URL", f"http://127.0.0.1:{port}")
    with _FacadeThread(hosting, port) as server:
        client = modal.Client.from_credentials("ak-test", "as-test")
        yield server.fakes, client


def _create(client: Any, **kwargs: Any) -> Any:
    app = modal.App.lookup("facade-sdk-test", create_if_missing=True, client=client)
    return modal.Sandbox.create(
        app=app,
        image=modal.Image.from_registry(_IMAGE),
        timeout=600,
        client=client,
        **kwargs,
    )


def test_create_exec_and_terminate(facade, host_mode) -> None:
    fakes, client = facade
    runtime = FakeSandboxRuntime()
    runtime.exec_results = [
        FakeExecResult(stdout="hello\n"),
        FakeExecResult(exit_code=3, stderr="boom\n"),
    ]
    fakes.next_runtime = runtime

    sandbox = _create(client, cpu=0.5, memory=512)
    process = sandbox.exec("echo", "hello")
    assert process.wait() == 0
    assert process.stdout.read() == "hello\n"
    process = sandbox.exec("sh", "-c", "exit 3")
    assert process.wait() == 3
    assert process.stderr.read() == "boom\n"

    assert [call["command"] for call in runtime.exec_calls] == [
        ["echo", "hello"],
        ["sh", "-c", "exit 3"],
    ]
    assert runtime.create_calls[0]["image"] == _IMAGE
    if host_mode == "node":
        (group,) = fakes.groups
        assert group.shape == {"CPU": 0.5, "memory": 512 * 1024 * 1024}
    else:
        (options,) = fakes.create_options
        assert options["num_cpus"] == 0.5
        assert options["memory"] == 512 * 1024 * 1024

    sandbox.terminate()
    assert runtime.deleted == [runtime.instance_id]
    assert sandbox.poll() is not None


def test_filesystem_roundtrip(facade) -> None:
    fakes, client = facade
    runtime = FakeSandboxRuntime()
    runtime.readable_files["/work/in.txt"] = b"from the sandbox"
    fakes.next_runtime = runtime

    sandbox = _create(client)
    sandbox.filesystem.write_bytes(b"\x00payload\xff", "/work/data.bin")
    assert runtime.written_files["/work/data.bin"] == b"\x00payload\xff"
    assert sandbox.filesystem.read_bytes("/work/in.txt") == b"from the sandbox"
    with pytest.raises(SandboxFilesystemNotFoundError):
        sandbox.filesystem.read_bytes("/work/missing.txt")
    sandbox.terminate()


def test_reading_a_file_over_max_file_bytes_is_typed(facade) -> None:
    fakes, client = facade
    runtime = FakeSandboxRuntime()
    runtime.readable_files["/work/big.bin"] = b"12345"
    fakes.next_runtime = runtime

    sandbox = _create(client)
    fakes.sandbox(sandbox.object_id)._max_file_bytes = 4
    with pytest.raises(SandboxFilesystemFileTooLargeError):
        sandbox.filesystem.read_bytes("/work/big.bin")
    sandbox.terminate()


def test_network_policies_map_onto_the_runtime(facade) -> None:
    fakes, client = facade

    blocked = _create(client, block_network=True)
    open_egress = _create(client)
    allowlisted = _create(client, outbound_cidr_allowlist=["1.1.1.1/32"])
    assert fakes.sandbox(blocked.object_id)._spec["network"] == "none"
    open_spec = fakes.sandbox(open_egress.object_id)._spec
    assert (open_spec["network"], open_spec["cidr_allowlist"]) == ("public", None)
    allow_spec = fakes.sandbox(allowlisted.object_id)._spec
    assert (allow_spec["network"], allow_spec["cidr_allowlist"]) == (
        "public",
        ["1.1.1.1/32"],
    )
    # Refused rather than granted wider than the client asked for.
    with pytest.raises(InvalidError, match="domain allowlists"):
        _create(client, outbound_domain_allowlist=["pypi.org"])
    for sandbox in (blocked, open_egress, allowlisted):
        sandbox.terminate()


def test_runtime_network_policy_updates(facade) -> None:
    fakes, client = facade
    runtime = FakeSandboxRuntime()
    fakes.next_runtime = runtime

    allowlisted = _create(client, outbound_cidr_allowlist=["1.1.1.1/32"])
    allowlisted._experimental_set_outbound_network_policy(
        outbound_cidr_allowlist=["1.0.0.1/32"]
    )
    # Open access is what a sandbox gets by default: the public internet.
    allowlisted._experimental_set_outbound_network_policy()
    assert [call["cidrs"] for call in runtime.allowlist_calls] == [
        ["1.0.0.1/32"],
        ["internet"],
    ]
    # Every public sandbox has a ruleset, so one created with open egress can
    # be narrowed later.
    open_runtime = FakeSandboxRuntime()
    fakes.next_runtime = open_runtime
    open_egress = _create(client)
    open_egress._experimental_set_outbound_network_policy(
        outbound_cidr_allowlist=["1.1.1.1/32"]
    )
    assert [call["cidrs"] for call in open_runtime.allowlist_calls] == [["1.1.1.1/32"]]
    # A sandbox without network access has no ruleset to change.
    blocked = _create(client, block_network=True)
    with pytest.raises(ConflictError, match="only network='public' sandboxes"):
        blocked._experimental_set_outbound_network_policy(
            outbound_cidr_allowlist=["1.1.1.1/32"]
        )
    for sandbox in (allowlisted, open_egress, blocked):
        sandbox.terminate()


_TOKEN = "facade-sdk-token"


@pytest.fixture
def token_facade(hosting, monkeypatch) -> Iterator[Tuple[Any, str]]:
    """A facade that requires a token; yields its fakes and server URL."""
    port = next(_next_port)
    url = f"http://127.0.0.1:{port}"
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", _TOKEN)
    monkeypatch.setenv("MODAL_SERVER_URL", url)
    with _FacadeThread(hosting, port) as server:
        yield server.fakes, url


def test_token_secret_authenticates_both_planes(token_facade) -> None:
    """The SDK's token secret opens the control plane, and the command
    router accepts the credential the facade hands out for it."""
    fakes, _ = token_facade
    runtime = FakeSandboxRuntime()
    runtime.exec_results = [FakeExecResult(stdout="hello\n")]
    runtime.readable_files["/work/in.txt"] = b"from the sandbox"
    fakes.next_runtime = runtime

    sandbox = _create(modal.Client.from_credentials("ak-test", _TOKEN))
    process = sandbox.exec("echo", "hello")
    assert process.wait() == 0
    assert process.stdout.read() == "hello\n"
    sandbox.filesystem.write_bytes(b"payload", "/work/data.bin")
    assert runtime.written_files["/work/data.bin"] == b"payload"
    assert sandbox.filesystem.read_bytes("/work/in.txt") == b"from the sandbox"
    sandbox.terminate()
    assert runtime.deleted == [runtime.instance_id]


def test_wrong_or_missing_token_is_rejected(token_facade) -> None:
    fakes, url = token_facade
    with pytest.raises(AuthError):
        _create(modal.Client.from_credentials("ak-test", "wrong"))
    # The SDK's anonymous client sends no credentials at all.
    with modal.Client.anonymous(url) as client:
        with pytest.raises(AuthError):
            _create(client)
    assert fakes.sandbox_ids() == []


def test_bearer_header_authenticates(token_facade, monkeypatch) -> None:
    """An SDK that sends custom headers can present the token as a bearer
    token in place of its token secret."""
    if "override_headers" not in modal.config._SETTINGS:
        pytest.skip("this SDK version cannot send custom headers")
    monkeypatch.setenv("MODAL_OVERRIDE_HEADERS", f"authorization:Bearer {_TOKEN}")
    sandbox = _create(modal.Client.from_credentials("ak-test", "not-the-token"))
    assert sandbox.exec("true").wait() == 0
    sandbox.terminate()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
