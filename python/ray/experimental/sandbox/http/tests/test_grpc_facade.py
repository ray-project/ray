"""Wire-level tests for the gRPC facade.

The facade is driven over gRPC with the vendored client stubs against the
same fake resolver and runtime seams the REST app tests use. Tests that take
``hosting`` run once per host mode: over ``FakeResolver``, and over a real
node-mode resolver whose node hosts run on the test's event loop
(``FakeNodeCluster``).
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
import sys
import threading
import types
from typing import Any, Dict, List, Optional, Tuple

import grpc
import pytest
from google.protobuf import empty_pb2
from grpc import StatusCode

from ray.exceptions import ActorDiedError, ActorUnavailableError, GetTimeoutError
from ray.experimental.sandbox.http import grpc_facade, node_host
from ray.experimental.sandbox.http._proto import (
    sandbox_control_pb2 as api_pb2,
    sandbox_exec_pb2 as sr_pb2,
)
from ray.experimental.sandbox.http._proto.sandbox_control_pb2_grpc import (
    ModalClientStub,
)
from ray.experimental.sandbox.http._proto.sandbox_exec_pb2_grpc import (
    TaskCommandRouterStub,
)
from ray.experimental.sandbox.http.grpc_facade import (
    _FS_TOOLS_PATH,
    RaySandboxFacade,
)
from ray.experimental.sandbox.http.resolver import (
    _HOSTED_ID,
    _hosted_sandbox_id,
    _NoRoomError,
)
from ray.experimental.sandbox.http.schemas import SandboxAPISettings
from ray.experimental.sandbox.http.tests.conftest import (
    FakeExecResult,
    FakeNodeCluster,
    FakeResolver,
    FakeSandboxRuntime,
)

# Each test gets its own port so a leftover HTTP/2 connection from a prior test
# can never bleed into the next one.
_next_port = iter(range(50857, 50957))

_TOKEN = "facade-test-token"
# The token as the client SDK presents it on the control plane (its token
# secret) and on the command router (the handed-out jwt as a bearer token).
_SECRET = {"x-modal-token-secret": _TOKEN}
_BEARER = {"authorization": f"Bearer {_TOKEN}"}


class _Facade:
    """Run the facade on a local ``grpc.aio`` server for the test."""

    def __init__(self, resolver: Any, port: int, settings: Any = None) -> None:
        self._resolver = resolver
        self._port = port
        self._settings = settings
        self._server: Any = None
        self.servicer: Optional[RaySandboxFacade] = None

    async def __aenter__(self) -> "_Facade":
        self.servicer = RaySandboxFacade(
            self._settings,
            handle_resolver=self._resolver,
            advertise_url=f"http://127.0.0.1:{self._port}",
        )
        self._server = grpc.aio.server(options=grpc_facade._SERVER_OPTIONS)
        grpc_facade.add_servicers_to_server(self.servicer, self._server)
        self._server.add_insecure_port(f"127.0.0.1:{self._port}")
        await self._server.start()
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self._server.stop(None)


class _Present:
    """Present ``metadata`` on every call, as the client SDK does."""

    def __init__(self, metadata: Dict[str, str]) -> None:
        self._metadata = tuple(metadata.items())

    async def _intercept(self, continuation: Any, details: Any, request: Any) -> Any:
        metadata = tuple(details.metadata or ()) + self._metadata
        return await continuation(details._replace(metadata=metadata), request)


# One per call kind: a channel files an interceptor under one kind only.
class _PresentUnaryUnary(_Present, grpc.aio.UnaryUnaryClientInterceptor):
    intercept_unary_unary = _Present._intercept


class _PresentUnaryStream(_Present, grpc.aio.UnaryStreamClientInterceptor):
    intercept_unary_stream = _Present._intercept


class _PresentStreamUnary(_Present, grpc.aio.StreamUnaryClientInterceptor):
    intercept_stream_unary = _Present._intercept


def _channel(
    port: int, metadata: Optional[Dict[str, str]] = None
) -> Tuple[Any, ModalClientStub, TaskCommandRouterStub]:
    interceptors = None
    if metadata:
        interceptors = [
            kind(metadata)
            for kind in (_PresentUnaryUnary, _PresentUnaryStream, _PresentStreamUnary)
        ]
    channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}", interceptors=interceptors)
    return channel, ModalClientStub(channel), TaskCommandRouterStub(channel)


async def _replies(call: Any) -> List[Any]:
    """Every reply of a server-streaming call."""
    return [reply async for reply in call]


async def _make_sandbox(
    control: ModalClientStub,
    name: str = "",
    app_name: str = "facade-test",
    **definition: Any,
) -> str:
    """Drive the create handshake the client SDK performs, over the wire.

    ``definition`` overrides fields of the ``Sandbox`` definition message.
    With no ``name`` the sandbox is unnamed, which a facade with
    ``host_mode="node"`` hosts on a node host.
    """
    app = await control.AppGetOrCreate(api_pb2.AppGetOrCreateRequest(app_name=app_name))
    image = await control.ImageGetOrCreate(
        api_pb2.ImageGetOrCreateRequest(
            image=api_pb2.Image(dockerfile_commands=["FROM ubuntu:24.04"])
        )
    )
    secret = await control.SecretGetOrCreate(
        api_pb2.SecretGetOrCreateRequest(
            object_creation_type=api_pb2.OBJECT_CREATION_TYPE_ANONYMOUS_OWNED_BY_APP,
            env_dict={"STARTUP": "env"},
        )
    )
    fields: Dict[str, Any] = {
        "entrypoint_args": ["sh", "-c", "sleep infinity"],
        "image_id": image.image_id,
        "secret_ids": [secret.secret_id],
        "timeout_secs": 3600,
        "name": name,
        "resources": api_pb2.Resources(milli_cpu=2000, memory_mb=1024),
        **definition,
    }
    created = await control.SandboxCreate(
        api_pb2.SandboxCreateRequest(
            app_id=app.app_id, definition=api_pb2.Sandbox(**fields)
        )
    )
    return created.sandbox_id


def _allowlist(*cidrs: str, domains: Tuple[str, ...] = ()) -> Any:
    return api_pb2.NetworkAccess(
        network_access_type=api_pb2.NetworkAccess.ALLOWLIST,
        allowed_cidrs=list(cidrs),
        allowed_domains=list(domains),
    )


async def _wait_running(control: ModalClientStub, sandbox_id: str) -> None:
    for _ in range(50):
        resp = await control.SandboxGetTaskId(
            api_pb2.SandboxGetTaskIdRequest(sandbox_id=sandbox_id)
        )
        if resp.task_id:
            return
        await asyncio.sleep(0.05)
    raise AssertionError("sandbox never reached running")


async def _read_stdout(
    router: TaskCommandRouterStub, sandbox_id: str, exec_id: str
) -> bytes:
    replies = await _replies(
        router.TaskExecStdioRead(
            sr_pb2.TaskExecStdioReadRequest(
                task_id=sandbox_id,
                exec_id=exec_id,
                offset=0,
                file_descriptor=sr_pb2.TASK_EXEC_STDIO_FILE_DESCRIPTOR_STDOUT,
            )
        )
    )
    return b"".join(reply.data for reply in replies)


def test_wire_paths_match_contract() -> None:
    """The facade registers the external service's exact method paths."""
    handlers: List[Any] = []

    class _Server:
        def add_generic_rpc_handlers(self, generic_handlers: Any) -> None:
            handlers.extend(generic_handlers)

    facade = RaySandboxFacade(handle_resolver=FakeResolver(), advertise_url="http://x")
    grpc_facade.add_servicers_to_server(facade, _Server())

    def routed(path: str) -> bool:
        call = types.SimpleNamespace(method=path)
        return any(handler.service(call) is not None for handler in handlers)

    assert routed("/modal.client.ModalClient/SandboxCreate")
    assert routed("/modal.client.ModalClient/SandboxGetTaskId")
    assert routed("/modal.task_command_router.TaskCommandRouter/TaskExecStart")
    assert routed("/modal.task_command_router.TaskCommandRouter/TaskExecWait")
    assert not routed("/ray_sandbox_facade.modal.client.ModalClient/SandboxCreate")


def test_full_sandbox_lifecycle(hosting, host_mode) -> None:
    """Create → exec → filesystem round-trip → terminate over the wire."""
    port = next(_next_port)

    async def scenario() -> dict:
        fakes = hosting()
        runtime = FakeSandboxRuntime()
        runtime.readable_files["/tmp/data.bin"] = b"binary \x00\xff payload"
        fakes.next_runtime = runtime
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, router = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)

                assert runtime.create_calls[0]["image"] == "ubuntu:24.04"

                # A plain command exec.
                runtime.exec_results.append(
                    FakeExecResult(exit_code=3, stdout="out", stderr="err")
                )
                await router.TaskExecStart(
                    sr_pb2.TaskExecStartRequest(
                        task_id=sandbox_id,
                        exec_id="ex-cmd",
                        command_args=["bash", "-c", "cmd"],
                        workdir="/w",
                        env={"K": "V"},
                    )
                )
                out = await _read_stdout(router, sandbox_id, "ex-cmd")
                code = await router.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=sandbox_id, exec_id="ex-cmd")
                )
                exec_call = runtime.exec_calls[-1]

                # Filesystem write over exec stdin (multi-chunk stdin).
                payload = os.urandom(600 * 1024)
                await router.TaskExecStart(
                    sr_pb2.TaskExecStartRequest(
                        task_id=sandbox_id,
                        exec_id="ex-write",
                        command_args=[
                            _FS_TOOLS_PATH,
                            json.dumps({"WriteFile": {"path": "/tmp/upload.bin"}}),
                        ],
                    )
                )
                await router.TaskExecStdinWrite(
                    sr_pb2.TaskExecStdinWriteRequest(
                        task_id=sandbox_id,
                        exec_id="ex-write",
                        offset=0,
                        data=payload,
                        eof=True,
                    )
                )
                write_code = await router.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=sandbox_id, exec_id="ex-write")
                )

                # Filesystem read.
                await router.TaskExecStart(
                    sr_pb2.TaskExecStartRequest(
                        task_id=sandbox_id,
                        exec_id="ex-read",
                        command_args=[
                            _FS_TOOLS_PATH,
                            json.dumps({"ReadFile": {"path": "/tmp/data.bin"}}),
                        ],
                    )
                )
                downloaded = await _read_stdout(router, sandbox_id, "ex-read")

                await control.SandboxTerminate(
                    api_pb2.SandboxTerminateRequest(sandbox_id=sandbox_id)
                )
                return {
                    "sandbox_id": sandbox_id,
                    "stdout": out,
                    "code": code.code,
                    "exec_call": exec_call,
                    "uploaded": runtime.written_files.get("/tmp/upload.bin") == payload,
                    "write_code": write_code.code,
                    "downloaded": downloaded,
                    "deleted": bool(runtime.deleted),
                    "actor_killed": fakes.killed == [sandbox_id],
                }
            finally:
                await channel.close()

    result = asyncio.run(scenario())
    assert result["sandbox_id"].startswith("sb-")
    assert len(result["sandbox_id"]) == len("sb-") + 22  # V1 id shape
    hosted = _HOSTED_ID.fullmatch(result["sandbox_id"]) is not None
    assert hosted == (host_mode == "node")
    assert result["stdout"] == b"out"
    assert result["code"] == 3
    assert result["exec_call"]["command"] == ["bash", "-c", "cmd"]
    assert result["exec_call"]["cwd"] == "/w"
    assert result["exec_call"]["env"] == {"K": "V"}
    assert result["uploaded"]
    assert result["write_code"] == 0
    assert result["downloaded"] == b"binary \x00\xff payload"
    assert result["deleted"]
    assert result["actor_killed"]


def test_named_create_is_idempotent(hosting) -> None:
    """Two creates under one sandbox name converge on one sandbox."""
    port = next(_next_port)

    async def scenario() -> Tuple[str, str]:
        fakes = hosting()
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _ = _channel(port)
            try:
                first = await _make_sandbox(control, name="same-name")
                second = await _make_sandbox(control, name="same-name")
                return first, second
            finally:
                await channel.close()

    first_id, second_id = asyncio.run(scenario())
    assert first_id == second_id


def test_named_sandboxes_are_scoped_to_app(hosting) -> None:
    """The same sandbox name under two apps yields two sandboxes."""
    port = next(_next_port)

    async def scenario() -> Tuple[str, str]:
        fakes = hosting()
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _ = _channel(port)
            try:
                first = await _make_sandbox(control, name="shared", app_name="app-a")
                second = await _make_sandbox(control, name="shared", app_name="app-b")
                return first, second
            finally:
                await channel.close()

    first_id, second_id = asyncio.run(scenario())
    assert first_id != second_id


class _DeadHandle:
    """A handle whose actor has died: every call raises ``ActorDiedError``."""

    def __getattr__(self, name: str) -> Any:
        class _Method:
            def remote(self, *args: Any, **kwargs: Any) -> "asyncio.Task":
                async def _raise() -> None:
                    from ray.exceptions import ActorDiedError

                    raise ActorDiedError()

                return asyncio.get_running_loop().create_task(_raise())

        return _Method()


_WARM_SETTINGS = dict(
    host_mode="node",
    reservation_slab_cpus=4.0,
    warm_pool=[{"image": "ubuntu:24.04", "network": "public", "size": 2, "cpu": 0.5}],
)


def _watch_describe(monkeypatch, host: Any, on_call: Any = None) -> List[Tuple]:
    """Record each ``describe`` that ``host`` answers: the wait it was asked
    for and the status it answered with."""
    answers: List[Tuple] = []
    describe = host.describe

    async def watched(*args: Any, **kwargs: Any) -> Dict[str, Any]:
        if on_call is not None:
            on_call()
        info = await describe(*args, **kwargs)
        answers.append((kwargs.get("wait_seconds", 0.0), info["status"]))
        return info

    monkeypatch.setattr(host, "describe", watched)
    return answers


async def _wait_for_start(runtime: FakeSandboxRuntime) -> None:
    """Return once the sandbox on ``runtime`` is starting."""

    async def poll() -> None:
        while not runtime.create_calls:
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), timeout=5.0)


def test_get_task_id_holds_until_the_sandbox_runs(monkeypatch) -> None:
    """The SDK sleeps half a second after each empty answer, so the call is
    held while the sandbox boots and answers once it runs, rather than on
    each step of the boot."""
    port = next(_next_port)

    async def scenario() -> Tuple[List[Tuple], List[Tuple], str, str]:
        resolver = FakeResolver()
        runtime = FakeSandboxRuntime()
        runtime.pull_gate = threading.Event()
        runtime.create_gate = threading.Event()
        resolver.next_runtime = runtime
        async with _Facade(resolver, port):
            channel, control, _ = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                # The host observes the completed pull on this event loop, so
                # its long poll starts before it yields to that transition.
                answers = _watch_describe(
                    monkeypatch,
                    resolver.handles[sandbox_id].host,
                    on_call=runtime.pull_gate.set,
                )
                call = asyncio.ensure_future(
                    control.SandboxGetTaskId(
                        api_pb2.SandboxGetTaskIdRequest(sandbox_id=sandbox_id)
                    )
                )
                await _wait_for_start(runtime)
                # Pulled, and now starting: the earlier facade answered here
                # with an empty task id. The host runs on this loop, so a
                # describe woken by that step has answered a few turns later.
                for _ in range(10):
                    await asyncio.sleep(0)
                while_starting = list(answers)
                runtime.create_gate.set()
                reply = await asyncio.wait_for(call, timeout=5.0)
                return while_starting, answers, reply.task_id, sandbox_id
            finally:
                runtime.pull_gate.set()
                runtime.create_gate.set()
                await channel.close()

    while_starting, answers, task_id, sandbox_id = asyncio.run(scenario())
    assert while_starting == []
    assert answers == [(grpc_facade._TASK_ID_HOLD_SECONDS, "running")]
    assert task_id == sandbox_id


def test_get_task_id_answers_empty_when_the_boot_outlasts_the_hold(monkeypatch) -> None:
    monkeypatch.setattr(grpc_facade, "_TASK_ID_HOLD_SECONDS", 0.1)
    # Far past the bound on the call below, so the answer can only be the
    # host's own at the end of its hold, not the facade giving up on the host.
    monkeypatch.setattr(grpc_facade, "_TASK_ID_GRACE_SECONDS", 60.0)
    port = next(_next_port)

    async def scenario() -> Tuple[str, List[Tuple]]:
        resolver = FakeResolver()
        runtime = FakeSandboxRuntime()
        runtime.create_gate = threading.Event()
        resolver.next_runtime = runtime
        async with _Facade(resolver, port):
            channel, control, _ = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                answers = _watch_describe(
                    monkeypatch, resolver.handles[sandbox_id].host
                )
                await _wait_for_start(runtime)
                reply = await asyncio.wait_for(
                    control.SandboxGetTaskId(
                        api_pb2.SandboxGetTaskIdRequest(sandbox_id=sandbox_id)
                    ),
                    timeout=5.0,
                )
                return reply.task_id, answers
            finally:
                runtime.create_gate.set()
                await channel.close()

    task_id, answers = asyncio.run(scenario())
    assert task_id == ""
    assert answers == [(0.1, "starting")]


def test_get_task_id_answers_before_the_callers_deadline(monkeypatch) -> None:
    """A caller whose deadline is shorter than the hold gets the empty task
    id it polls on rather than DEADLINE_EXCEEDED, whether the sandbox is
    still booting or its host has not answered."""
    port = next(_next_port)
    deadline = 3.0

    async def scenario() -> Tuple[List[Tuple], List[str]]:
        resolver = FakeResolver()
        runtime = FakeSandboxRuntime()
        runtime.create_gate = threading.Event()
        resolver.next_runtime = runtime
        # An actor that never answers, as one still being scheduled.
        never = types.SimpleNamespace(
            remote=lambda **kwargs: asyncio.get_running_loop().create_future()
        )
        resolver.handles["sb-stalled0001"] = types.SimpleNamespace(describe=never)
        async with _Facade(resolver, port):
            channel, control, _ = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                answers = _watch_describe(
                    monkeypatch, resolver.handles[sandbox_id].host
                )
                await _wait_for_start(runtime)
                replies = await asyncio.gather(
                    *(
                        control.SandboxGetTaskId(
                            api_pb2.SandboxGetTaskIdRequest(sandbox_id=each),
                            timeout=deadline,
                        )
                        for each in (sandbox_id, "sb-stalled0001")
                    )
                )
                return answers, [reply.task_id for reply in replies]
            finally:
                runtime.create_gate.set()
                await channel.close()

    answers, task_ids = asyncio.run(scenario())
    assert task_ids == ["", ""]
    ((hold, status),) = answers
    assert status == "starting"
    assert hold == pytest.approx(deadline / 3, abs=0.2)


def test_a_default_create_matches_its_warm_pool_template() -> None:
    """A pool only helps if the spec the facade builds for a create equals
    its template's wherever a pre-booted sandbox has to match. A client SDK
    create with nothing but an image (its network is open by default) takes
    a sandbox of that image's ``network="public"`` pool, however the image
    is spelled and whatever its secrets, timeout and tags; one that blocks
    its network or sets a workdir doesn't."""
    settings = SandboxAPISettings(**_WARM_SETTINGS)
    (template,) = grpc_facade._warm_templates(settings)
    resolver = FakeResolver()
    facade = RaySandboxFacade(
        settings, handle_resolver=resolver, advertise_url="http://x"
    )

    async def spec_of(**definition: Any) -> Dict[str, Any]:
        image = await _call(
            facade,
            "ImageGetOrCreate",
            api_pb2.ImageGetOrCreateRequest(
                image=api_pb2.Image(
                    dockerfile_commands=["FROM docker.io/library/ubuntu:24.04"]
                )
            ),
            _Context(),
        )
        created = await _call(
            facade,
            "SandboxCreate",
            api_pb2.SandboxCreateRequest(
                app_id="ap-test",
                definition=api_pb2.Sandbox(image_id=image.image_id, **definition),
            ),
            _Context(),
        )
        return resolver.handles[created.sandbox_id].host._spec

    async def scenario() -> List[Dict[str, Any]]:
        secret = await _call(
            facade,
            "SecretGetOrCreate",
            api_pb2.SecretGetOrCreateRequest(
                object_creation_type=(
                    api_pb2.OBJECT_CREATION_TYPE_ANONYMOUS_OWNED_BY_APP
                ),
                env_dict={"STARTUP": "env"},
            ),
            _Context(),
        )
        return [
            await spec_of(),
            await spec_of(secret_ids=[secret.secret_id], timeout_secs=600),
            await spec_of(block_network=True),
            await spec_of(workdir="/work"),
        ]

    key = node_host.warm_key(template["spec"])
    default, with_env_and_ttl, blocked, with_workdir = asyncio.run(scenario())
    assert with_env_and_ttl["env"] == {"STARTUP": "env"}
    assert node_host.warm_key(default) == key
    assert node_host.warm_key(with_env_and_ttl) == key
    assert node_host.warm_key(blocked) != key
    assert node_host.warm_key(with_workdir) != key


def test_the_facades_warm_pool_reaches_the_node_hosts(monkeypatch) -> None:
    """The resolver the facade builds starts and configures each node host
    with the templates of ``settings.warm_pool``, in the argument order
    ``SandboxNodeHost`` takes them."""
    monkeypatch.setattr(grpc_facade.RayActorHandleResolver, "prestart", lambda self: 0)
    settings = SandboxAPISettings(**_WARM_SETTINGS)
    resolver = RaySandboxFacade(settings, advertise_url="http://x")._state.resolver
    sent: List[Tuple[Any, ...]] = []

    class _NodeHostActorClass:
        def options(self, **options: Any) -> "_NodeHostActorClass":
            return self

        def remote(self, *args: Any) -> Any:
            sent.append(args)
            configure = types.SimpleNamespace(
                remote=lambda *a, **settings: sent.append(a)
            )
            return types.SimpleNamespace(configure=configure)

    node_id = "a" * 56
    resolver._node_host_actor_class = _NodeHostActorClass()
    resolver._node_host(node_id)
    (host_class, *constructed), configured = sent
    assert tuple(constructed) == configured

    host = node_host.SandboxNodeHost(host_class, *constructed)
    (template,) = grpc_facade._warm_templates(settings)
    key = node_host.warm_key(template["spec"])
    assert host._warm_templates == {key: (template["spec"], 2)}
    assert host._slab_shape == {"CPU": 4.0}
    assert host._reserve_total == {"CPU": 1.0}
    assert host._warm_settings["max_file_bytes"] == settings.max_file_bytes


def test_a_warm_pool_without_node_hosts_warns(facade_log) -> None:
    """Only node hosts keep sandboxes booted, so a pool configured with
    ``host_mode="actor"`` does nothing: the facade says so when it starts."""
    settings = SandboxAPISettings(host_mode="actor")
    RaySandboxFacade(settings, handle_resolver=FakeResolver())
    assert "warm_pool" not in facade_log.text
    pool = [{"image": "ubuntu:24.04", "size": 2}]
    settings = SandboxAPISettings(host_mode="actor", warm_pool=pool)
    RaySandboxFacade(settings, handle_resolver=FakeResolver())
    assert "warm_pool has no effect with host_mode='actor'" in facade_log.text


@pytest.mark.parametrize(
    "error, code",
    [
        # A create that waited for a node with room and found none: the
        # client SDK retries, so a cluster that is adding nodes keeps seeing
        # the demand.
        (_NoRoomError("full"), StatusCode.UNAVAILABLE),
        # A node host's failures, as for any call on a sandbox's host.
        (ActorUnavailableError("restarting", None), StatusCode.UNAVAILABLE),
        (ActorDiedError(), StatusCode.NOT_FOUND),
        # Anything else is unexpected, as a sandbox actor's create failing is.
        (GetTimeoutError("the GCS is slow"), StatusCode.UNKNOWN),
    ],
)
def test_create_failures_map_to_statuses(error: Exception, code: Any) -> None:
    port = next(_next_port)

    class _FailingResolver(FakeResolver):
        async def acreate(self, *args: Any, **kwargs: Any) -> Any:
            raise error

    async def scenario() -> Any:
        async with _Facade(_FailingResolver(), port):
            channel, control, _ = _channel(port)
            try:
                with pytest.raises(grpc.aio.AioRpcError) as failed:
                    await _make_sandbox(control)
                return failed.value.code()
            finally:
                await channel.close()

    assert asyncio.run(scenario()) == code


def test_a_sandbox_its_node_host_lacks_is_not_found(monkeypatch) -> None:
    """A hosted id resolves while its node's host lives, even when that host
    never had the sandbox or has released it. GetTaskId, an exec start and a
    network-access update then answer NOT_FOUND, as for a sandbox actor that
    no longer exists, and a wait reports the sandbox terminated."""
    port = next(_next_port)

    async def answers(control: Any, router: Any, sandbox_id: str) -> Any:
        codes = []
        for call in (
            lambda: control.SandboxGetTaskId(
                api_pb2.SandboxGetTaskIdRequest(sandbox_id=sandbox_id)
            ),
            lambda: router.TaskExecStart(
                sr_pb2.TaskExecStartRequest(
                    task_id=sandbox_id, exec_id="ex", command_args=["true"]
                )
            ),
            lambda: router.TaskSetNetworkAccess(
                sr_pb2.TaskSetNetworkAccessRequest(
                    task_id=sandbox_id, network_access=_allowlist("10.0.0.0/8")
                )
            ),
        ):
            with pytest.raises(grpc.aio.AioRpcError) as failed:
                await call()
            codes.append(failed.value.code())
        wait = await control.SandboxWait(
            api_pb2.SandboxWaitRequest(sandbox_id=sandbox_id, timeout=0)
        )
        return codes, wait.result.status

    async def scenario() -> List[Any]:
        cluster = FakeNodeCluster(monkeypatch)
        async with _Facade(cluster.resolver, port, cluster.settings):
            channel, control, router = _channel(port)
            try:
                released = await _make_sandbox(control)
                await control.SandboxTerminate(
                    api_pb2.SandboxTerminateRequest(sandbox_id=released)
                )
                never_placed = _hosted_sandbox_id(cluster.nodes[0])
                return [
                    await answers(control, router, sandbox_id)
                    for sandbox_id in (released, never_placed)
                ]
            finally:
                await channel.close()

    terminated = api_pb2.GenericResult.GENERIC_STATUS_TERMINATED
    assert asyncio.run(scenario()) == [([StatusCode.NOT_FOUND] * 3, terminated)] * 2


def test_a_hosted_sandbox_that_ends_leaves_its_host_running(monkeypatch) -> None:
    """A hosted sandbox that is terminated, or reaches its TTL, frees its
    reservation and leaves its node's host, which runs on with the node's
    other sandboxes."""
    port = next(_next_port)

    async def scenario() -> Dict[str, Any]:
        cluster = FakeNodeCluster(monkeypatch)
        async with _Facade(cluster.resolver, port, cluster.settings):
            channel, control, router = _channel(port)
            try:
                kept = await _make_sandbox(control)
                expired = await _make_sandbox(control, timeout_secs=1)
                terminated = await _make_sandbox(control)
                for sandbox_id in (kept, expired, terminated):
                    await _wait_running(control, sandbox_id)
                (host,) = cluster.hosts.values()
                groups = dict(host.actor._reservations)
                await control.SandboxTerminate(
                    api_pb2.SandboxTerminateRequest(sandbox_id=terminated)
                )
                waited = await control.SandboxWait(
                    api_pb2.SandboxWaitRequest(sandbox_id=expired, timeout=10)
                )
                await router.TaskExecStart(
                    sr_pb2.TaskExecStartRequest(
                        task_id=kept, exec_id="ex", command_args=["true"]
                    )
                )
                code = await router.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=kept, exec_id="ex")
                )
                # The host removes placement groups in the background.
                await asyncio.gather(*list(host.actor._background))
                return {
                    "expired": waited.result.status,
                    "exec_code": code.code,
                    "hosts": list(cluster.hosts.values()) == [host],
                    "hosted": list(host.actor._sandboxes) == [kept],
                    "reserved": cluster.groups == [groups[kept]],
                    "freed": cluster.removed == [groups[terminated], groups[expired]],
                    # Only the terminate goes through the facade's kill.
                    "killed": cluster.killed == [terminated],
                }
            finally:
                await channel.close()

    assert asyncio.run(scenario()) == {
        "expired": api_pb2.GenericResult.GENERIC_STATUS_TERMINATED,
        "exec_code": 0,
        "hosts": True,
        "hosted": True,
        "reserved": True,
        "freed": True,
        "killed": True,
    }


def test_a_replica_follows_a_node_host_that_restarted(monkeypatch) -> None:
    """A replica whose cached host for a node has died reaches the node's
    next host, which another replica started: the sandboxes there are
    served, and one that was on the dead host reads as terminated."""
    port_a, port_b = next(_next_port), next(_next_port)

    async def scenario() -> Tuple[int, int, int]:
        cluster = FakeNodeCluster(monkeypatch)
        async with _Facade(cluster.resolver, port_a, cluster.settings), _Facade(
            cluster.add_resolver(), port_b, cluster.settings
        ):
            channel_a, control_a, _ = _channel(port_a)
            channel_b, control_b, router_b = _channel(port_b)
            try:
                lost = await _make_sandbox(control_a)
                # Replica B now has the node's host cached.
                await _wait_running(control_b, lost)
                (node_id,) = cluster.hosts
                cluster.kill_host(node_id)
                # Replica A finds its cached host dead and starts another.
                moved = await _make_sandbox(control_a)
                await _wait_running(control_b, moved)
                await router_b.TaskExecStart(
                    sr_pb2.TaskExecStartRequest(
                        task_id=moved, exec_id="ex", command_args=["true"]
                    )
                )
                code = await router_b.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=moved, exec_id="ex")
                )
                waited = await control_b.SandboxWait(
                    api_pb2.SandboxWaitRequest(sandbox_id=lost, timeout=0)
                )
                return len(cluster.hosts), code.code, waited.result.status
            finally:
                await channel_a.close()
                await channel_b.close()

    assert asyncio.run(scenario()) == (
        1,
        0,
        api_pb2.GenericResult.GENERIC_STATUS_TERMINATED,
    )


def test_a_hosted_create_no_node_has_room_for_is_unavailable(monkeypatch) -> None:
    """A create whose reservation no node places before the scheduling grace
    answers UNAVAILABLE and leaves no reservation and no sandbox behind."""
    port = next(_next_port)

    async def scenario() -> Tuple[Any, List[Any], List[str]]:
        cluster = FakeNodeCluster(monkeypatch, scheduling_grace_seconds=0.2)
        cluster.placement = lambda shape, node_id: None
        async with _Facade(cluster.resolver, port, cluster.settings):
            channel, control, _ = _channel(port)
            try:
                with pytest.raises(grpc.aio.AioRpcError) as failed:
                    await _make_sandbox(control)
                return failed.value.code(), cluster.groups, cluster.sandbox_ids()
            finally:
                await channel.close()

    assert asyncio.run(scenario()) == (StatusCode.UNAVAILABLE, [], [])


def test_named_create_replaces_dead_actor(hosting) -> None:
    """A named create whose actor died kills it and boots a fresh sandbox."""
    port = next(_next_port)

    async def scenario() -> Tuple[str, str, List[str]]:
        fakes = hosting()
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _ = _channel(port)
            try:
                first = await _make_sandbox(control, name="same-name")
                fakes.inject(first, _DeadHandle())
                second = await _make_sandbox(control, name="same-name")
                await _wait_running(control, second)
                return first, second, fakes.killed
            finally:
                await channel.close()

    first_id, second_id, killed = asyncio.run(scenario())
    assert first_id == second_id
    assert killed == [first_id]


def test_wait_with_zero_timeout_polls(hosting) -> None:
    """``timeout=0`` is the SDK's poll(): return at once with no result."""
    port = next(_next_port)

    async def scenario() -> Tuple[int, float]:
        fakes = hosting()
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _ = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)
                started = asyncio.get_running_loop().time()
                resp = await control.SandboxWait(
                    api_pb2.SandboxWaitRequest(sandbox_id=sandbox_id, timeout=0)
                )
                return resp.result.status, asyncio.get_running_loop().time() - started
            finally:
                await channel.close()

    status, elapsed = asyncio.run(scenario())
    assert status == api_pb2.GenericResult.GENERIC_STATUS_UNSPECIFIED
    assert elapsed < 1.0


def test_wait_with_zero_timeout_returns_while_actor_is_unscheduled(hosting) -> None:
    """A poll must not sit out the scheduling grace on an actor that has not
    been placed yet: it reports "still running" within the poll grace."""
    port = next(_next_port)

    class _StalledHandle:
        def __getattr__(self, name: str):
            class _Method:
                def remote(self, *args, **kwargs):
                    return asyncio.get_running_loop().create_future()

            return _Method()

    async def scenario() -> Tuple[int, float]:
        fakes = hosting()
        fakes.inject("sb-stalled0001", _StalledHandle())
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _ = _channel(port)
            try:
                started = asyncio.get_running_loop().time()
                resp = await control.SandboxWait(
                    api_pb2.SandboxWaitRequest(sandbox_id="sb-stalled0001", timeout=0)
                )
                return resp.result.status, asyncio.get_running_loop().time() - started
            finally:
                await channel.close()

    status, elapsed = asyncio.run(scenario())
    assert status == api_pb2.GenericResult.GENERIC_STATUS_UNSPECIFIED
    assert elapsed < grpc_facade._POLL_GRACE_SECONDS + 1.0


def test_exec_start_retry_does_not_rerun_the_command(hosting) -> None:
    """The SDK retries TaskExecStart on UNAVAILABLE; a retry that reaches the
    facade after the first start took effect must not run the command twice."""
    port = next(_next_port)

    async def scenario() -> int:
        fakes = hosting()
        runtime = FakeSandboxRuntime()
        fakes.next_runtime = runtime
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, router = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)
                runtime.exec_results.append(FakeExecResult(stdout="once"))
                request = sr_pb2.TaskExecStartRequest(
                    task_id=sandbox_id,
                    exec_id="ex-retry",
                    command_args=["bash", "-c", "cmd"],
                )
                await router.TaskExecStart(request)
                await router.TaskExecStart(request)
                await router.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=sandbox_id, exec_id="ex-retry")
                )
                return len(runtime.exec_calls)
            finally:
                await channel.close()

    assert asyncio.run(scenario()) == 1


def test_any_replica_serves_any_exec_call(hosting) -> None:
    """Two facade replicas share no state, yet a command and a file write
    started through one are retried, fed, read and waited on through the
    other."""
    port_a, port_b = next(_next_port), next(_next_port)

    async def scenario() -> Dict[str, Any]:
        fakes = hosting()
        runtime = FakeSandboxRuntime()
        fakes.next_runtime = runtime
        runtime.exec_results.append(FakeExecResult(exit_code=3, stdout="out"))
        async with _Facade(fakes.resolver, port_a, fakes.settings), _Facade(
            fakes.add_resolver(), port_b, fakes.settings
        ):
            channel_a, control, router_a = _channel(port_a)
            channel_b, _, router_b = _channel(port_b)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)
                start = sr_pb2.TaskExecStartRequest(
                    task_id=sandbox_id, exec_id="ex-cmd", command_args=["cmd"]
                )
                await router_a.TaskExecStart(start)
                await router_b.TaskExecStart(start)  # a retry: joins the first
                stdout = await _read_stdout(router_b, sandbox_id, "ex-cmd")
                code = await router_a.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=sandbox_id, exec_id="ex-cmd")
                )

                await router_a.TaskExecStart(
                    sr_pb2.TaskExecStartRequest(
                        task_id=sandbox_id,
                        exec_id="ex-write",
                        command_args=[
                            _FS_TOOLS_PATH,
                            json.dumps({"WriteFile": {"path": "/tmp/f"}}),
                        ],
                    )
                )
                for router, offset, data, eof in (
                    (router_b, 0, b"abc", False),
                    (router_a, 3, b"de", True),
                ):
                    await router.TaskExecStdinWrite(
                        sr_pb2.TaskExecStdinWriteRequest(
                            task_id=sandbox_id,
                            exec_id="ex-write",
                            offset=offset,
                            data=data,
                            eof=eof,
                        )
                    )
                write_code = await router_b.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=sandbox_id, exec_id="ex-write")
                )
                return {
                    "stdout": stdout,
                    "code": code.code,
                    "execs": len(runtime.exec_calls),
                    "write_code": write_code.code,
                    "written": runtime.written_files.get("/tmp/f"),
                }
            finally:
                await channel_a.close()
                await channel_b.close()

    assert asyncio.run(scenario()) == {
        "stdout": b"out",
        "code": 3,
        "execs": 1,
        "write_code": 0,
        "written": b"abcde",
    }


def test_exec_start_retry_joins_an_in_flight_start(hosting, monkeypatch) -> None:
    """A start whose actor call outlives the scheduling grace answers
    UNAVAILABLE; the SDK's retry reaches the host again, which joins it to
    the first start by exec id rather than run the command a second time,
    and is acknowledged once the first start lands."""
    port = next(_next_port)

    async def scenario() -> Tuple[int, int]:
        fakes = hosting()
        runtime = FakeSandboxRuntime()
        fakes.next_runtime = runtime
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, router = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)
                host = fakes.sandbox(sandbox_id)
                gate = asyncio.Event()
                starts = 0
                real_start = host.start_exec

                async def gated_start(*args: Any, **kwargs: Any) -> Any:
                    nonlocal starts
                    starts += 1
                    await gate.wait()
                    return await real_start(*args, **kwargs)

                host.start_exec = gated_start
                monkeypatch.setattr(grpc_facade, "_SCHEDULING_GRACE_SECONDS", 0.2)
                request = sr_pb2.TaskExecStartRequest(
                    task_id=sandbox_id,
                    exec_id="ex-inflight",
                    command_args=["bash", "-c", "cmd"],
                )
                with pytest.raises(grpc.aio.AioRpcError) as failed:
                    await router.TaskExecStart(request)
                assert failed.value.code() == StatusCode.UNAVAILABLE
                retry = asyncio.ensure_future(router.TaskExecStart(request))
                await asyncio.sleep(0.05)
                assert not retry.done()  # joined the start, not answered anew
                gate.set()
                await retry
                await router.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(
                        task_id=sandbox_id, exec_id="ex-inflight"
                    )
                )
                return starts, len(runtime.exec_calls)
            finally:
                await channel.close()

    assert asyncio.run(scenario()) == (2, 1)


def test_a_start_that_fails_after_the_client_left_is_retrieved(
    hosting, monkeypatch
) -> None:
    """A start that fails after TaskExecStart stopped waiting (UNAVAILABLE)
    has its exception retrieved, not logged as never retrieved."""
    port = next(_next_port)
    unretrieved = []

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _, ctx: unretrieved.append(ctx))
        fakes = hosting()
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, router = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)
                host = fakes.sandbox(sandbox_id)
                gate = asyncio.Event()

                async def failing_start(*args: Any, **kwargs: Any) -> Any:
                    await gate.wait()
                    raise RuntimeError("the host went away")

                host.start_exec = failing_start
                monkeypatch.setattr(grpc_facade, "_SCHEDULING_GRACE_SECONDS", 0.1)
                request = sr_pb2.TaskExecStartRequest(
                    task_id=sandbox_id, exec_id="ex-late", command_args=["true"]
                )
                with pytest.raises(grpc.aio.AioRpcError):
                    await router.TaskExecStart(request)
                gate.set()
                await asyncio.sleep(0.1)
            finally:
                await channel.close()
        import gc

        gc.collect()
        await asyncio.sleep(0)

    asyncio.run(scenario())
    assert not [c for c in unretrieved if "never retrieved" in c.get("message", "")]


def test_network_policy_maps_to_runtime_config(hosting) -> None:
    """BLOCKED (and the deprecated flag) is network="none"; OPEN is "public";
    an allowlist is "public" with the normalized CIDRs the runtime enforces."""
    port = next(_next_port)

    async def scenario() -> list:
        fakes = hosting()
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _router = _channel(port)
            try:
                blocked = api_pb2.NetworkAccess(
                    network_access_type=api_pb2.NetworkAccess.BLOCKED
                )
                cases = [
                    ("blocked", {"network_access": blocked}),
                    ("legacy-blocked", {"block_network": True}),
                    ("open", {}),
                    (
                        "allow",
                        {"network_access": _allowlist("52.0.0.0/8", "10.0.1.5/24")},
                    ),
                ]
                seen = []
                for _, overrides in cases:
                    sandbox_id = await _make_sandbox(control, **overrides)
                    await _wait_running(control, sandbox_id)
                    call = fakes.runtimes[-1].create_calls[0]
                    seen.append((call["network"], call["cidr_allowlist"]))
                return seen
            finally:
                await channel.close()

    assert asyncio.run(scenario()) == [
        ("none", None),
        ("none", None),
        ("public", None),
        ("public", ["52.0.0.0/8", "10.0.1.0/24"]),
    ]


def test_unenforceable_network_policy_is_refused(hosting) -> None:
    """Domain allowlists and malformed CIDRs fail the create with
    INVALID_ARGUMENT before any sandbox exists, so no sandbox runs with less
    restriction than its client asked for."""
    port = next(_next_port)

    async def scenario() -> Any:
        fakes = hosting()
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _router = _channel(port)
            try:
                results = []
                for access in (
                    _allowlist("10.0.0.0/8", domains=("api.openai.com",)),
                    _allowlist("example.com"),
                ):
                    with pytest.raises(grpc.aio.AioRpcError) as failed:
                        await _make_sandbox(control, network_access=access)
                    results.append((failed.value.code(), failed.value.details()))
                return results, len(fakes.sandbox_ids())
            finally:
                await channel.close()

    (domains, bad_cidr), handles = asyncio.run(scenario())
    assert domains[0] == StatusCode.INVALID_ARGUMENT and "domain" in domains[1]
    assert bad_cidr[0] == StatusCode.INVALID_ARGUMENT and "example.com" in bad_cidr[1]
    assert handles == 0


def test_set_network_access_replaces_the_allowlist(hosting) -> None:
    """A sandbox with network access can be narrowed or reopened at runtime,
    even one created without an allowlist; OPEN is the creation default, the
    public internet."""
    port = next(_next_port)

    async def scenario() -> Any:
        fakes = hosting()
        runtime = FakeSandboxRuntime()
        fakes.next_runtime = runtime
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, router = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)
                await router.TaskSetNetworkAccess(
                    sr_pb2.TaskSetNetworkAccessRequest(
                        task_id=sandbox_id, network_access=_allowlist("52.0.0.1")
                    )
                )
                await router.TaskSetNetworkAccess(
                    sr_pb2.TaskSetNetworkAccessRequest(
                        task_id=sandbox_id,
                        network_access=api_pb2.NetworkAccess(
                            network_access_type=api_pb2.NetworkAccess.OPEN
                        ),
                    )
                )
                return runtime.allowlist_calls
            finally:
                await channel.close()

    calls = asyncio.run(scenario())
    assert [c["cidrs"] for c in calls] == [["52.0.0.1/32"], ["internet"]]
    assert {c["instance_id"] for c in calls} == {"ray-sandbox-fake0001"}


def test_set_network_access_refusals(hosting) -> None:
    """A change the runtime cannot make is refused, never acknowledged: a
    client that believes it changed the policy must not run under the old one."""
    port = next(_next_port)

    async def scenario() -> Any:
        fakes = hosting()
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, router = _channel(port)
            try:
                blocked_id = await _make_sandbox(control, block_network=True)
                await _wait_running(control, blocked_id)
                allow_id = await _make_sandbox(
                    control, network_access=_allowlist("10.0.0.0/8")
                )
                await _wait_running(control, allow_id)
                blocked = api_pb2.NetworkAccess(
                    network_access_type=api_pb2.NetworkAccess.BLOCKED
                )
                attempts = [
                    ("no-network", blocked_id, _allowlist("10.0.0.0/8")),
                    ("domains", allow_id, _allowlist(domains=("*.github.com",))),
                    ("blocked", allow_id, blocked),
                    ("bad-cidr", allow_id, _allowlist("nope")),
                    ("unknown", "sb-missing", _allowlist("10.0.0.0/8")),
                ]
                results = {}
                for label, task_id, access in attempts:
                    with pytest.raises(grpc.aio.AioRpcError) as failed:
                        await router.TaskSetNetworkAccess(
                            sr_pb2.TaskSetNetworkAccessRequest(
                                task_id=task_id, network_access=access
                            )
                        )
                    results[label] = failed.value.code()
                return results, [len(r.allowlist_calls) for r in fakes.runtimes]
            finally:
                await channel.close()

    results, calls = asyncio.run(scenario())
    assert results == {
        "no-network": StatusCode.FAILED_PRECONDITION,
        "domains": StatusCode.INVALID_ARGUMENT,
        "blocked": StatusCode.INVALID_ARGUMENT,
        "bad-cidr": StatusCode.INVALID_ARGUMENT,
        "unknown": StatusCode.NOT_FOUND,
    }
    assert calls == [0, 0]


@pytest.mark.parametrize(
    "path, error_kind", [("/missing", "NotFound"), ("/big", "FileTooLarge")]
)
def test_read_failures_are_typed(hosting, path: str, error_kind: str) -> None:
    """A missing file, or one over max_file_bytes, surfaces as the client
    SDK's typed fs error on the exec's stderr."""
    port = next(_next_port)

    async def scenario() -> Tuple[int, bytes]:
        fakes = hosting(max_file_bytes=4)
        fakes.next_runtime = FakeSandboxRuntime()
        fakes.next_runtime.readable_files["/big"] = b"12345"
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, router = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)
                await router.TaskExecStart(
                    sr_pb2.TaskExecStartRequest(
                        task_id=sandbox_id,
                        exec_id="ex-miss",
                        command_args=[
                            _FS_TOOLS_PATH,
                            json.dumps({"ReadFile": {"path": path}}),
                        ],
                    )
                )
                stderr_replies = await _replies(
                    router.TaskExecStdioRead(
                        sr_pb2.TaskExecStdioReadRequest(
                            task_id=sandbox_id,
                            exec_id="ex-miss",
                            offset=0,
                            file_descriptor=(
                                sr_pb2.TASK_EXEC_STDIO_FILE_DESCRIPTOR_STDERR
                            ),
                        )
                    )
                )
                stderr_chunks = [reply.data for reply in stderr_replies]
                code = await router.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=sandbox_id, exec_id="ex-miss")
                )
                return code.code, b"".join(stderr_chunks)
            finally:
                await channel.close()

    code, stderr = asyncio.run(scenario())
    assert code == 1
    assert json.loads(stderr)["error_kind"] == error_kind


def test_file_reads_count_against_max_exec_history_bytes() -> None:
    """A read's content counts, and an evicted read answers like one the
    count cap evicted."""
    from ray.experimental.sandbox.http.schemas import SandboxAPISettings

    port = next(_next_port)

    async def scenario() -> Tuple[bytes, Any, bytes]:
        resolver = FakeResolver()
        resolver.next_runtime = FakeSandboxRuntime()
        resolver.next_runtime.readable_files.update({"/a": b"a" * 8, "/b": b"b" * 4})
        settings = SandboxAPISettings(
            max_output_bytes=4, max_file_bytes=8, max_exec_history_bytes=8
        )
        async with _Facade(resolver, port, settings):
            channel, control, router = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)

                async def read(exec_id: str, path: str) -> None:
                    await router.TaskExecStart(
                        sr_pb2.TaskExecStartRequest(
                            task_id=sandbox_id,
                            exec_id=exec_id,
                            command_args=[
                                _FS_TOOLS_PATH,
                                json.dumps({"ReadFile": {"path": path}}),
                            ],
                        )
                    )

                await read("ex-a", "/a")
                first = await _read_stdout(router, sandbox_id, "ex-a")
                await read("ex-b", "/b")
                with pytest.raises(grpc.aio.AioRpcError) as evicted:
                    await _read_stdout(router, sandbox_id, "ex-a")
                second = await _read_stdout(router, sandbox_id, "ex-b")
                return first, evicted.value.code(), second
            finally:
                await channel.close()

    first, evicted, second = asyncio.run(scenario())
    assert first == b"a" * 8
    assert evicted == StatusCode.NOT_FOUND
    assert second == b"b" * 4


def test_build_step_images_are_rejected(hosting) -> None:
    """Images needing a server-side build fail with INVALID_ARGUMENT."""
    port = next(_next_port)

    async def scenario() -> str:
        fakes = hosting()
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _ = _channel(port)
            try:
                await control.ImageGetOrCreate(
                    api_pb2.ImageGetOrCreateRequest(
                        image=api_pb2.Image(
                            dockerfile_commands=[
                                "FROM ubuntu:24.04",
                                "RUN apt-get update",
                            ]
                        )
                    )
                )
                return ""
            except grpc.aio.AioRpcError as exc:
                return exc.details() or ""
            finally:
                await channel.close()

    message = asyncio.run(scenario())
    assert "prebuilt registry images" in message


class _StalledTerminateHandle:
    """A host whose terminate() never reports back (a slow teardown)."""

    def __getattr__(self, name: str):
        class _Method:
            def remote(self, *args, **kwargs):
                return asyncio.get_running_loop().create_future()

        return _Method()


def test_terminate_timeout_leaves_the_host_to_finish(hosting, monkeypatch) -> None:
    """A terminate() that outlasts the wait is left to finish: killing the
    host then could orphan a container it is still deleting."""
    monkeypatch.setattr(grpc_facade, "_SCHEDULING_GRACE_SECONDS", 0.1)
    monkeypatch.setattr(grpc_facade, "_TERMINATE_WAIT_SECONDS", 0.1)
    port = next(_next_port)

    async def scenario() -> List[str]:
        fakes = hosting()
        fakes.inject("sb-slowteardown", _StalledTerminateHandle())
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _ = _channel(port)
            try:
                await control.SandboxTerminate(
                    api_pb2.SandboxTerminateRequest(sandbox_id="sb-slowteardown")
                )
            finally:
                await channel.close()
        return fakes.killed

    assert asyncio.run(scenario()) == []


def test_only_named_creates_are_get_or_create(hosting, host_mode) -> None:
    """A named create gets or creates its sandbox actor; an unnamed one
    creates an actor of its own, or with host_mode="node" is hosted."""
    port = next(_next_port)

    async def scenario() -> List[bool]:
        fakes = hosting()
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _ = _channel(port)
            try:
                await _make_sandbox(control, name="named")
                await _make_sandbox(control, name="")
            finally:
                await channel.close()
        return [options["get_if_exists"] for options in fakes.create_options]

    expected = {"actor": [True, False], "node": [True]}[host_mode]
    assert asyncio.run(scenario()) == expected


def test_file_too_large_without_error_detail():
    error = grpc_facade._job_stream(
        {"kind": "read", "status": "error", "failure_code": "too_large"},
        want_stdout=False,
    )
    assert json.loads(error) == {
        "error_kind": "FileTooLarge",
        "message": "file exceeds the size limit",
    }


def test_malformed_image_and_fs_commands_are_invalid(hosting) -> None:
    """Malformed client input fails with INVALID_ARGUMENT, never INTERNAL."""
    port = next(_next_port)

    async def scenario() -> List[Any]:
        fakes = hosting()
        statuses: List[Any] = []
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, router = _channel(port)
            try:
                try:
                    await control.ImageGetOrCreate(
                        api_pb2.ImageGetOrCreateRequest(
                            image=api_pb2.Image(dockerfile_commands=["FROM"])
                        )
                    )
                except grpc.aio.AioRpcError as exc:
                    statuses.append(exc.code())
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)
                for i, op in enumerate(['["ReadFile"]', '{"ReadFile": "/etc"}']):
                    try:
                        await router.TaskExecStart(
                            sr_pb2.TaskExecStartRequest(
                                task_id=sandbox_id,
                                exec_id=f"ex-bad-{i}",
                                command_args=[_FS_TOOLS_PATH, op],
                            )
                        )
                    except grpc.aio.AioRpcError as exc:
                        statuses.append(exc.code())
            finally:
                await channel.close()
        return statuses

    assert asyncio.run(scenario()) == [StatusCode.INVALID_ARGUMENT] * 3


def test_facade_imports_without_fastapi() -> None:
    """The facade needs only ray[default], not the Serve extra."""
    import subprocess

    code = (
        "import sys; import ray.experimental.sandbox.http.grpc_facade; "
        "assert 'fastapi' not in sys.modules, 'fastapi was imported'"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True)
    assert result.returncode == 0, result.stderr.decode()


def test_write_file_stdin_is_capped(hosting) -> None:
    """A WriteFile larger than max_file_bytes is refused, not buffered."""

    port = next(_next_port)

    async def scenario() -> Tuple[Any, int]:
        fakes = hosting(max_file_bytes=8)
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, router = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)
                await router.TaskExecStart(
                    sr_pb2.TaskExecStartRequest(
                        task_id=sandbox_id,
                        exec_id="ex-big",
                        command_args=[
                            _FS_TOOLS_PATH,
                            json.dumps({"WriteFile": {"path": "/tmp/big.bin"}}),
                        ],
                    )
                )
                status = None
                try:
                    await router.TaskExecStdinWrite(
                        sr_pb2.TaskExecStdinWriteRequest(
                            task_id=sandbox_id,
                            exec_id="ex-big",
                            offset=0,
                            data=b"0123456789",
                            eof=True,
                        )
                    )
                except grpc.aio.AioRpcError as exc:
                    status = exc.code()
                code = await router.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=sandbox_id, exec_id="ex-big")
                )
                return status, code.code
            finally:
                await channel.close()

    status, code = asyncio.run(scenario())
    assert status == StatusCode.RESOURCE_EXHAUSTED
    assert code == 1


class _DropBoot:
    """A sandbox actor's handle whose boot() never reaches the actor."""

    def __init__(self, handle: Any) -> None:
        self._handle = handle

    def __getattr__(self, name: str) -> Any:
        if name != "boot":
            return getattr(self._handle, name)
        return types.SimpleNamespace(remote=lambda *args, **kwargs: None)


def test_named_create_retry_boots_a_stuck_sandbox(hosting) -> None:
    port = next(_next_port)

    async def scenario() -> None:
        fakes = hosting()
        acreate = fakes.resolver.acreate
        creates = 0

        async def loses_first_boot(*args: Any, **kwargs: Any) -> Any:
            nonlocal creates
            creates += 1
            handle = await acreate(*args, **kwargs)
            return _DropBoot(handle) if creates == 1 else handle

        fakes.resolver.acreate = loses_first_boot
        async with _Facade(fakes.resolver, port, fakes.settings):
            channel, control, _ = _channel(port)
            try:
                sandbox_id = await _make_sandbox(control, name="stuck")
                assert fakes.runtimes == []
                assert await _make_sandbox(control, name="stuck") == sandbox_id
                await _wait_running(control, sandbox_id)
            finally:
                await channel.close()

    asyncio.run(scenario())


# ----------------------------------------------------------------------
# Token authentication
# ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "metadata, accepted",
    [
        ({"authorization": "Bearer tok"}, True),
        ({"x-modal-token-secret": "tok"}, True),
        ({"x-modal-token-secret": "wrong", "authorization": "Bearer tok"}, True),
        (None, False),
        ({}, False),
        ({"authorization": "Bearer wrong"}, False),
        ({"x-modal-token-secret": "wrong"}, False),
        # The bearer form must match exactly, as in the REST app.
        ({"authorization": "tok"}, False),
        ({"authorization": "bearer tok"}, False),
        ({"authorization": "Bearer tok "}, False),
        ({"authorization": "Bearer tök"}, False),
        ({"x-modal-token-id": "tok"}, False),
        ({"x-modal-token-secret": b"tok"}, False),
    ],
)
def test_carries_token(metadata: Any, accepted: bool) -> None:
    assert grpc_facade._carries_token(metadata, "tok") is accepted


class _Reached(Exception):
    """Raised by _Unread once a handler reads its request."""


class _Unread:
    """A request, or client stream of them, that no handler may read."""

    def __getattr__(self, name: str) -> Any:
        raise _Reached()

    def __aiter__(self) -> "_Unread":
        return self

    async def __anext__(self) -> Any:
        raise _Reached()


class _Aborted(Exception):
    def __init__(self, code: StatusCode, details: str) -> None:
        super().__init__(code, details)
        self.code = code
        self.details = details


class _Context:
    """The parts of a ``grpc.aio`` servicer context the facade uses."""

    def __init__(self, metadata: Optional[Dict[str, Any]] = None) -> None:
        self._metadata = tuple((metadata or {}).items())

    def invocation_metadata(self) -> Tuple[Tuple[str, Any], ...]:
        return self._metadata

    async def abort(self, code: StatusCode, details: str) -> None:
        raise _Aborted(code, details)


async def _call(facade: RaySandboxFacade, rpc: str, request: Any, context: Any) -> Any:
    """Call ``rpc`` on ``facade`` as a server does; return its reply or replies."""
    method = getattr(facade, rpc)
    if inspect.isasyncgenfunction(method):
        return [reply async for reply in method(request, context)]
    return await method(request, context)


def test_every_rpc_requires_the_token_before_reading_its_request(
    monkeypatch,
) -> None:
    """The gate covers every RPC of both services and rejects a call before
    its handler reads the request."""
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", _TOKEN)
    facade = RaySandboxFacade(handle_resolver=FakeResolver(), advertise_url="http://x")
    rpcs = [
        method.name
        for module, service in ((api_pb2, "ModalClient"), (sr_pb2, "TaskCommandRouter"))
        for method in module.DESCRIPTOR.services_by_name[service].methods
    ]

    async def outcome(rpc: str, metadata: Optional[Dict[str, str]]) -> Any:
        try:
            await _call(facade, rpc, _Unread(), _Context(metadata))
        except _Aborted as aborted:
            return aborted.code
        except _Reached:
            return "read the request"
        return "replied"

    async def scenario() -> None:
        assert "TaskExecStdinWriteStream" in rpcs and "TaskExecStdioRead" in rpcs
        for rpc in rpcs:
            for metadata in (None, {}, {"authorization": "Bearer wrong"}):
                assert await outcome(rpc, metadata) == StatusCode.UNAUTHENTICATED, rpc
            for metadata in (_BEARER, _SECRET):
                assert await outcome(rpc, metadata) != StatusCode.UNAUTHENTICATED, rpc

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "advertise_url, metadata, url",
    [
        # Without a configured URL, the host the client dialed, behind TLS
        # on the default port.
        (None, {"x-modal-host": "facade.example.com"}, "https://facade.example.com"),
        (None, {"x-modal-host": "10.0.0.7"}, "https://10.0.0.7"),
        # A configured URL wins.
        ("http://127.0.0.1:9000", {"x-modal-host": "facade.example.com"}, None),
        ("http://127.0.0.1:9000", None, None),
    ],
)
def test_router_url(advertise_url: Any, metadata: Any, url: Any) -> None:
    facade = RaySandboxFacade(
        handle_resolver=FakeResolver(), advertise_url=advertise_url
    )
    access = asyncio.run(
        facade.TaskGetCommandRouterAccess(
            api_pb2.TaskGetCommandRouterAccessRequest(), _Context(metadata)
        )
    )
    assert access.url == (url or advertise_url)


@pytest.mark.parametrize(
    "metadata",
    [
        None,
        {},
        {"x-modal-host": ""},
        {"x-modal-host": "facade.example.com/path"},
        {"x-modal-host": "facade.example.com:443"},
        {"x-modal-host": "a b"},
        {"x-modal-host": b"facade.example.com"},
    ],
)
def test_router_url_needs_the_dialed_host(metadata: Any) -> None:
    facade = RaySandboxFacade(handle_resolver=FakeResolver())
    with pytest.raises(_Aborted) as info:
        asyncio.run(
            facade.TaskGetCommandRouterAccess(
                api_pb2.TaskGetCommandRouterAccessRequest(), _Context(metadata)
            )
        )
    assert info.value.code == StatusCode.FAILED_PRECONDITION


def test_without_a_token_the_facade_stays_open() -> None:
    """Like the REST app, an unset token disables the check; main() then
    keeps the facade on loopback."""
    port = next(_next_port)

    async def scenario() -> str:
        async with _Facade(FakeResolver(), port):
            channel, control, _ = _channel(port)
            try:
                await control.AppGetOrCreate(
                    api_pb2.AppGetOrCreateRequest(app_name="open")
                )
                access = await control.TaskGetCommandRouterAccess(
                    api_pb2.TaskGetCommandRouterAccessRequest()
                )
                return access.jwt
            finally:
                await channel.close()

    assert asyncio.run(scenario()) == "ray-sandbox-facade"


def test_calls_without_the_token_are_rejected_on_the_wire(monkeypatch) -> None:
    """Unary, server-streaming, and client-streaming calls are refused
    without the token, and refused request bodies never stall the
    connection, which then serves an authenticated call."""
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", _TOKEN)
    port = next(_next_port)

    async def stdin_stream(router: TaskCommandRouterStub, metadata: Any) -> None:
        start = sr_pb2.TaskExecStdinWriteStreamStart(exec_id="ex")
        end = sr_pb2.TaskExecStdinWriteStreamEnd()
        await router.TaskExecStdinWriteStream(
            [
                sr_pb2.TaskExecStdinWriteStreamRequest(start=start),
                sr_pb2.TaskExecStdinWriteStreamRequest(data=b"x" * 1024),
                sr_pb2.TaskExecStdinWriteStreamRequest(end=end),
            ],
            metadata=metadata,
        )

    async def scenario() -> List[Tuple[str, Any]]:
        async with _Facade(FakeResolver(), port):
            channel, control, router = _channel(port)
            try:
                calls = {
                    "ClientHello": lambda md: control.ClientHello(
                        empty_pb2.Empty(), metadata=md
                    ),
                    "ImageJoinStreaming": lambda md: _replies(
                        control.ImageJoinStreaming(
                            api_pb2.ImageJoinStreamingRequest(), metadata=md
                        )
                    ),
                    "TaskExecStdioRead": lambda md: _replies(
                        router.TaskExecStdioRead(
                            sr_pb2.TaskExecStdioReadRequest(exec_id="ex"), metadata=md
                        )
                    ),
                    "TaskExecStdinWriteStream": lambda md: stdin_stream(router, md),
                    # Would fail as UNIMPLEMENTED if it reached its handler.
                    "TaskSetNetworkAccess": lambda md: router.TaskSetNetworkAccess(
                        sr_pb2.TaskSetNetworkAccessRequest(), metadata=md
                    ),
                    # Three refused 3 MiB bodies exceed the connection's
                    # flow-control window unless the facade releases them.
                    "TaskExecStdinWrite": lambda md: router.TaskExecStdinWrite(
                        sr_pb2.TaskExecStdinWriteRequest(
                            task_id="sb-x", exec_id="ex", data=b"x" * (3 * 1024 * 1024)
                        ),
                        metadata=md,
                    ),
                }
                rejected = []
                for name, call in calls.items():
                    for metadata in (
                        None,
                        (("authorization", "Bearer wrong"),),
                        (("x-modal-token-secret", "wrong"),),
                    ):
                        with pytest.raises(grpc.aio.AioRpcError) as failed:
                            await asyncio.wait_for(call(metadata), timeout=10)
                        assert failed.value.details() == (
                            "invalid or missing API token"
                        )
                        rejected.append((name, failed.value.code()))
                await asyncio.wait_for(
                    control.ClientHello(
                        empty_pb2.Empty(), metadata=tuple(_BEARER.items())
                    ),
                    timeout=10,
                )
                return rejected
            finally:
                await channel.close()

    rejected = asyncio.run(scenario())
    assert len(rejected) == 6 * 3
    assert all(status == StatusCode.UNAUTHENTICATED for _, status in rejected), rejected


def test_the_token_authenticates_both_planes(hosting, monkeypatch) -> None:
    """A session with the token as the client SDK sends it: the control
    plane takes the token secret and hands the token out as the command
    router's credential, which the router accepts as a bearer token."""
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", _TOKEN)
    port = next(_next_port)
    payload = os.urandom(64 * 1024)

    async def scenario() -> dict:
        fakes = hosting()
        runtime = FakeSandboxRuntime()
        runtime.exec_results.append(FakeExecResult(stdout="hello"))
        fakes.next_runtime = runtime
        async with _Facade(fakes.resolver, port, fakes.settings):
            sdk_channel, control, _ = _channel(port, _SECRET)
            try:
                sandbox_id = await _make_sandbox(control)
                await _wait_running(control, sandbox_id)
                access = await control.TaskGetCommandRouterAccess(
                    api_pb2.TaskGetCommandRouterAccessRequest()
                )
            finally:
                await sdk_channel.close()

            router_channel, bearer_control, router = _channel(
                port, {"authorization": f"Bearer {access.jwt}"}
            )
            try:
                await router.TaskExecStart(
                    sr_pb2.TaskExecStartRequest(
                        task_id=sandbox_id,
                        exec_id="ex-echo",
                        command_args=["echo", "hello"],
                    )
                )
                stdout = await _read_stdout(router, sandbox_id, "ex-echo")
                code = await router.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=sandbox_id, exec_id="ex-echo")
                )
                # A file write streams its content over the exec's stdin.
                await router.TaskExecStart(
                    sr_pb2.TaskExecStartRequest(
                        task_id=sandbox_id,
                        exec_id="ex-write",
                        command_args=[
                            _FS_TOOLS_PATH,
                            json.dumps({"WriteFile": {"path": "/tmp/up.bin"}}),
                        ],
                    )
                )
                start = sr_pb2.TaskExecStdinWriteStreamStart(
                    task_id=sandbox_id, exec_id="ex-write"
                )
                await router.TaskExecStdinWriteStream(
                    [
                        sr_pb2.TaskExecStdinWriteStreamRequest(start=start),
                        sr_pb2.TaskExecStdinWriteStreamRequest(data=payload),
                        sr_pb2.TaskExecStdinWriteStreamRequest(
                            end=sr_pb2.TaskExecStdinWriteStreamEnd()
                        ),
                    ]
                )
                write_code = await router.TaskExecWait(
                    sr_pb2.TaskExecWaitRequest(task_id=sandbox_id, exec_id="ex-write")
                )
                # Either form of the token works on either plane.
                await bearer_control.SandboxGetTaskId(
                    api_pb2.SandboxGetTaskIdRequest(sandbox_id=sandbox_id)
                )
            finally:
                await router_channel.close()

            secret_channel, _, secret_router = _channel(port, _SECRET)
            try:
                poll = await secret_router.TaskExecPoll(
                    sr_pb2.TaskExecPollRequest(task_id=sandbox_id, exec_id="ex-echo")
                )
            finally:
                await secret_channel.close()
        return {
            "jwt": access.jwt,
            "stdout": stdout,
            "code": code.code,
            "write_code": write_code.code,
            "uploaded": runtime.written_files.get("/tmp/up.bin") == payload,
            "poll_code": poll.code,
        }

    result = asyncio.run(scenario())
    assert result == {
        "jwt": _TOKEN,
        "stdout": b"hello",
        "code": 0,
        "write_code": 0,
        "uploaded": True,
        "poll_code": 0,
    }


def test_rejected_calls_have_no_side_effects(hosting, monkeypatch) -> None:
    """A refused create, exec, or terminate never reaches the resolver, the
    exec table, or the sandbox."""
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", _TOKEN)
    port = next(_next_port)

    async def scenario() -> dict:
        fakes = hosting()
        runtime = FakeSandboxRuntime()
        fakes.next_runtime = runtime
        async with _Facade(fakes.resolver, port, fakes.settings):
            authed, authed_control, _ = _channel(port, _BEARER)
            anonymous, control, router = _channel(port)
            try:
                sandbox_id = await _make_sandbox(authed_control)
                await _wait_running(authed_control, sandbox_id)
                execs = len(runtime.exec_calls)
                calls = [
                    lambda: control.SandboxCreate(
                        api_pb2.SandboxCreateRequest(
                            app_id=grpc_facade._encode_id("ap-", "facade-test"),
                            definition=api_pb2.Sandbox(
                                image_id=grpc_facade._encode_id("im-", "ubuntu:24.04"),
                                name="anonymous",
                            ),
                        )
                    ),
                    lambda: router.TaskExecStart(
                        sr_pb2.TaskExecStartRequest(
                            task_id=sandbox_id,
                            exec_id="ex-anonymous",
                            command_args=["true"],
                        )
                    ),
                    lambda: control.SandboxTerminate(
                        api_pb2.SandboxTerminateRequest(sandbox_id=sandbox_id)
                    ),
                ]
                statuses = []
                for call in calls:
                    with pytest.raises(grpc.aio.AioRpcError) as failed:
                        await call()
                    statuses.append(failed.value.code())
                return {
                    "statuses": statuses,
                    "new_sandboxes": [
                        other for other in fakes.sandbox_ids() if other != sandbox_id
                    ],
                    "new_execs": len(runtime.exec_calls) - execs,
                    "killed": fakes.killed,
                    "deleted": runtime.deleted,
                }
            finally:
                await authed.close()
                await anonymous.close()

    assert asyncio.run(scenario()) == {
        "statuses": [StatusCode.UNAUTHENTICATED] * 3,
        "new_sandboxes": [],
        "new_execs": 0,
        "killed": [],
        "deleted": [],
    }


def _record_serve(monkeypatch) -> List[Tuple[str, int, RaySandboxFacade]]:
    """Stub out the cluster connection, the node hosts' prestart and the
    server; record serve()."""
    import ray

    calls = []

    async def fake_serve(host: str, port: int, facade: RaySandboxFacade) -> None:
        calls.append((host, port, facade))

    monkeypatch.setattr(ray, "init", lambda *args, **kwargs: None)
    monkeypatch.setattr(grpc_facade, "_prestart", lambda resolver: None)
    monkeypatch.setattr(grpc_facade, "serve", fake_serve)
    return calls


@pytest.fixture
def facade_log(caplog) -> Any:
    """Capture the facade's log records; the ``ray`` logger does not
    propagate to the root logger caplog listens on."""
    logger = logging.getLogger(grpc_facade.__name__)
    logger.addHandler(caplog.handler)
    try:
        yield caplog
    finally:
        logger.removeHandler(caplog.handler)


@pytest.mark.parametrize("host", ["0.0.0.0", "::", "10.0.0.5", "facade.internal", ""])
def test_main_refuses_a_network_address_without_a_token(
    monkeypatch, capsys, host: str
) -> None:
    import ray

    def connect(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("connected to the cluster before refusing")

    monkeypatch.setattr(ray, "init", connect)
    with pytest.raises(SystemExit) as exited:
        grpc_facade.main(["--host", host])
    assert exited.value.code == 2
    error = capsys.readouterr().err
    assert "RAY_SANDBOX_API_TOKEN" in error
    assert "--allow-unauthenticated" in error


@pytest.mark.parametrize("host", [None, "127.0.0.1", "localhost", "::1", "127.0.0.2"])
def test_main_serves_loopback_without_a_token(monkeypatch, host: str) -> None:
    calls = _record_serve(monkeypatch)
    grpc_facade.main([] if host is None else ["--host", host])
    ((_, _, facade),) = calls
    assert facade._state.token is None


def test_main_serves_a_network_address_with_a_token(
    monkeypatch, capsys, facade_log
) -> None:
    monkeypatch.setenv("RAY_SANDBOX_API_TOKEN", _TOKEN)
    calls = _record_serve(monkeypatch)
    grpc_facade.main(["--host", "0.0.0.0"])
    ((host, _, facade),) = calls
    assert host == "0.0.0.0"
    assert facade._state.token == _TOKEN
    assert "RAY_SANDBOX_API_TOKEN" in facade_log.text
    captured = capsys.readouterr()
    assert _TOKEN not in facade_log.text + captured.out + captured.err


@pytest.mark.parametrize(
    "argv, host_mode", [([], "node"), (["--host-mode", "actor"], "actor")]
)
def test_main_hosts_sandboxes_as_asked(monkeypatch, argv, host_mode) -> None:
    calls = _record_serve(monkeypatch)
    prestarted = threading.Event()
    monkeypatch.setattr(grpc_facade, "_prestart", lambda resolver: prestarted.set())
    grpc_facade.main(argv)
    ((_, _, facade),) = calls
    assert facade._state.settings.host_mode == host_mode
    # Only node mode starts the node hosts, in a thread of its own.
    assert prestarted.wait(5 if host_mode == "node" else 0) == (host_mode == "node")


def test_main_allow_unauthenticated_serves_a_network_address(
    monkeypatch, facade_log
) -> None:
    calls = _record_serve(monkeypatch)
    grpc_facade.main(["--host", "0.0.0.0", "--allow-unauthenticated"])
    ((host, _, facade),) = calls
    assert host == "0.0.0.0"
    assert facade._state.token is None
    assert "without authentication" in facade_log.text


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
