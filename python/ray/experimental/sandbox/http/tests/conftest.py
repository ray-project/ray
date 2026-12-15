"""Fixtures for the Ray Sandbox HTTP API tests.

Unlike ``sandbox/tests/conftest.py`` there is no TEST_SANDBOX gate here: the
unit tests fake the sandbox runtime and the actor layer, so they run on any
platform with no cluster and no runsc. Only ``test_http_integration.py``
needs the real thing and gates itself.
"""

import asyncio
import concurrent.futures
import functools
import importlib
import os
import platform
import shutil
import tempfile
import threading
import time
import types
import urllib.request
from typing import Any, Callable, Dict, List, Optional, Set, Union

import pytest

from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.exceptions import (
    SandboxExecError,
    SandboxFileTooLargeError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.http.host import SandboxHost
from ray.experimental.sandbox.http.node_host import SandboxNodeHost
from ray.experimental.sandbox.http.resolver import (
    NODE_HOST_PREFIX,
    RayActorHandleResolver,
)
from ray.experimental.sandbox.http.schemas import SandboxAPISettings


def _sandbox_test_enabled() -> bool:
    try:
        from ray._private.test_utils import sandbox_test_enabled
    except ImportError:
        return os.environ.get("TEST_SANDBOX") == "1"
    return sandbox_test_enabled()


class FakeExecResult:
    def __init__(
        self,
        exit_code: int = 0,
        stdout: str = "",
        stderr: str = "",
        duration_seconds: float = 0.01,
    ) -> None:
        self.exit_code = exit_code
        self.stdout = stdout
        self.stderr = stderr
        self.duration_seconds = duration_seconds


class FakeSandboxRuntime:
    """Scriptable stand-in for ``ray.experimental.sandbox.SandboxRuntime``."""

    def __init__(self) -> None:
        self.instance_id = "ray-sandbox-fake0001"
        self.pull_calls: List[Dict[str, Any]] = []
        self.create_calls: List[Dict[str, Any]] = []
        self.exec_calls: List[Dict[str, Any]] = []
        self.written_files: Dict[str, bytes] = {}
        self.readable_files: Dict[str, bytes] = {}
        self.deleted: List[str] = []
        self.pull_error: Optional[Exception] = None
        self.create_error: Optional[Exception] = None
        self.resource_error: Optional[Exception] = None
        self.resource_checks: List[Dict[str, Any]] = []
        self.termination_reason: Optional[str] = None
        self.exec_error: Optional[Exception] = None
        self.exec_results: List[FakeExecResult] = []
        self.allowlist_calls: List[Dict[str, Any]] = []
        self.allowlist_error: Optional[Exception] = None
        # When set, pull_image blocks until the event fires, holding the
        # sandbox in the "pulling" state for conflict tests.
        self.pull_gate: Optional[threading.Event] = None
        # Same for create, holding the sandbox in the "starting" state.
        self.create_gate: Optional[threading.Event] = None
        # Same for delete, holding a terminate() mid-teardown.
        self.delete_gate: Optional[threading.Event] = None
        self.write_error: Optional[Exception] = None
        # Set to report the container gone, as if it died on its own.
        self.container_died = False

    def pull_image(self, image: str, timeout_seconds: float = 120.0) -> str:
        self.pull_calls.append({"image": image, "timeout_seconds": timeout_seconds})
        if self.pull_gate is not None:
            if not self.pull_gate.wait(timeout=30):
                raise RuntimeError("pull gate never released")
        if self.pull_error is not None:
            raise self.pull_error
        return f"/tmp/fake-images/{image}"

    def check_resources(self, **kwargs) -> None:
        self.resource_checks.append(kwargs)
        if self.resource_error is not None:
            raise self.resource_error

    def get_termination_reason(self, instance_id):
        return self.termination_reason

    def create(self, image: str, **kwargs: Any) -> str:
        self.create_calls.append({"image": image, **kwargs})
        if self.create_gate is not None:
            if not self.create_gate.wait(timeout=30):
                raise RuntimeError("create gate never released")
        if self.create_error is not None:
            raise self.create_error
        return self.instance_id

    def exec(
        self,
        instance_id: str,
        command: Union[str, List[str]],
        timeout: Optional[float] = None,
        cwd: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        shell: Optional[str] = None,
        user: Optional[str] = None,
        max_output_bytes: Optional[int] = None,
    ) -> FakeExecResult:
        self.exec_calls.append(
            {
                "instance_id": instance_id,
                "command": command,
                "timeout": timeout,
                "cwd": cwd,
                "env": env,
                "shell": shell,
                "user": user,
                "max_output_bytes": max_output_bytes,
            }
        )
        if self.exec_error is not None:
            raise self.exec_error
        if self.exec_results:
            return self.exec_results.pop(0)
        return FakeExecResult()

    async def exec_async(
        self,
        instance_id: str,
        command: Union[str, List[str]],
        timeout: Optional[float] = None,
        cwd: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        shell: Optional[str] = None,
        user: Optional[str] = None,
        max_output_bytes: Optional[int] = None,
    ) -> FakeExecResult:
        return await asyncio.to_thread(
            self.exec,
            instance_id,
            command,
            timeout=timeout,
            cwd=cwd,
            env=env,
            shell=shell,
            user=user,
            max_output_bytes=max_output_bytes,
        )

    def write_file(
        self,
        instance_id: str,
        path: str,
        content: Union[str, bytes],
        append: bool = False,
    ) -> None:
        if self.write_error is not None:
            raise self.write_error
        if isinstance(content, str):
            content = content.encode("utf-8")
        if append and path in self.written_files:
            self.written_files[path] += content
        else:
            self.written_files[path] = content

    def read_file(
        self, instance_id: str, path: str, max_bytes: Optional[int] = None
    ) -> bytes:
        if path not in self.readable_files:
            raise SandboxExecError(f"cat: {path}: No such file or directory")
        if max_bytes is not None and len(self.readable_files[path]) > max_bytes:
            raise SandboxFileTooLargeError(f"{path} is larger than {max_bytes} bytes")
        return self.readable_files[path]

    def set_egress_allowlist(self, instance_id: str, cidrs: List[str]) -> None:
        self.allowlist_calls.append({"instance_id": instance_id, "cidrs": list(cidrs)})
        if self.allowlist_error is not None:
            raise self.allowlist_error

    def get_status(self, instance_id: str) -> SandboxStatus:
        if self.container_died or instance_id in self.deleted:
            return SandboxStatus.TERMINATED
        return SandboxStatus.RUNNING

    def delete(self, instance_id: str) -> None:
        if self.delete_gate is not None:
            if not self.delete_gate.wait(timeout=30):
                raise RuntimeError("delete gate never released")
        self.deleted.append(instance_id)


class _FakeRemoteMethod:
    """Mimics ``handle.method.remote(...)``: schedules eagerly, returns an awaitable."""

    def __init__(self, fn: Any) -> None:
        self._fn = fn

    def remote(self, *args: Any, **kwargs: Any) -> "asyncio.Task":
        return asyncio.get_running_loop().create_task(self._fn(*args, **kwargs))


class FakeHandle:
    def __init__(self, host: SandboxHost) -> None:
        self.host = host

    def __getattr__(self, name: str) -> _FakeRemoteMethod:
        return _FakeRemoteMethod(getattr(self.host, name))


class FakeResolver:
    """In-process stand-in for ``RayActorHandleResolver``.

    Like ``FakeNodeCluster``, it is the resolver for a facade (``resolver``,
    with the facade's ``settings``) and shows tests the sandboxes behind it
    (``sandbox``, ``runtimes``, ``killed``).
    """

    # The facade's settings; None for its defaults.
    settings: Optional[SandboxAPISettings] = None

    def __init__(self) -> None:
        self.handles: Dict[str, FakeHandle] = {}
        self.runtimes: List[FakeSandboxRuntime] = []
        self.create_options: List[Dict[str, Any]] = []
        self.killed: List[str] = []
        self.forgotten: List[str] = []
        # Applied to the next runtime a created host builds.
        self.next_runtime: Optional[FakeSandboxRuntime] = None

    def _runtime_factory(self) -> FakeSandboxRuntime:
        runtime = self.next_runtime or FakeSandboxRuntime()
        self.next_runtime = None
        self.runtimes.append(runtime)
        return runtime

    @property
    def resolver(self) -> "FakeResolver":
        return self

    def add_resolver(self) -> "FakeResolver":
        """Another facade replica's resolver: this one, whose handles stand
        for the named actors that replicas share."""
        return self

    def sandbox(self, sandbox_id: str) -> SandboxHost:
        """The ``SandboxHost`` of a sandbox the facade created."""
        return self.handles[sandbox_id].host

    def sandbox_ids(self) -> List[str]:
        """The sandboxes that exist."""
        return list(self.handles)

    def inject(self, sandbox_id: str, handle: Any) -> None:
        """Make lookups of ``sandbox_id`` find ``handle``."""
        self.handles[sandbox_id] = handle

    def create(
        self,
        name: str,
        actor_options: Dict[str, Any],
        ctor_kwargs: Dict[str, Any],
        get_if_exists: bool = True,
    ) -> FakeHandle:
        self.create_options.append(
            {"name": name, "get_if_exists": get_if_exists, **actor_options}
        )
        if name in self.handles:
            # get_if_exists semantics: racing creates converge on one host;
            # without it Ray refuses a taken name.
            if not get_if_exists:
                raise ValueError(f"The name {name} is already taken.")
            return self.handles[name]
        host = SandboxHost(runtime_factory=self._runtime_factory, **ctor_kwargs)
        handle = FakeHandle(host)
        self.handles[name] = handle
        return handle

    async def acreate(
        self,
        name: str,
        actor_options: Dict[str, Any],
        ctor_kwargs: Dict[str, Any],
        get_if_exists: bool = True,
    ) -> FakeHandle:
        return self.create(name, actor_options, ctor_kwargs, get_if_exists)

    def get(self, name: str) -> Optional[FakeHandle]:
        return self.handles.get(name)

    def list_names(self) -> List[str]:
        return list(self.handles)

    def forget(self, name: str) -> None:
        self.forgotten.append(name)

    def kill(self, handle: FakeHandle) -> None:
        for name, existing in list(self.handles.items()):
            if existing is handle:
                del self.handles[name]
                self.killed.append(name)


class FakeActor:
    """A handle to an actor that is an object on the test's event loop.

    ``handle.method.remote(...)`` starts the call at once, and the call runs
    to its end whether or not its caller waits for it, as an actor's does.
    Called from another thread, it returns a ``concurrent.futures.Future``.
    Every call on a dead actor fails with ``ActorDiedError``, or with
    ``error`` if one is set.
    """

    def __init__(self, actor: Any, loop: asyncio.AbstractEventLoop) -> None:
        self.actor = actor
        self.dead = False
        self.error: Optional[Exception] = None
        self._loop = loop
        # The resolver tells two actors under one name apart by their ids,
        # and keys its host channels by their hex().
        self._actor_id = types.SimpleNamespace(hex=lambda: f"{id(self):x}")
        # Calls in flight: the loop keeps only weak references to tasks.
        self._calls: Set[asyncio.Task] = set()

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        return types.SimpleNamespace(remote=functools.partial(self._remote, name))

    def _remote(self, name: str, *args: Any, **kwargs: Any) -> Any:
        try:
            on_loop = asyncio.get_running_loop() is self._loop
        except RuntimeError:
            on_loop = False
        if not on_loop:
            return asyncio.run_coroutine_threadsafe(
                self._call(name, args, kwargs), self._loop
            )
        task = self._loop.create_task(self._call(name, args, kwargs))
        self._calls.add(task)
        task.add_done_callback(self._calls.discard)
        return asyncio.shield(task)

    async def _call(self, name: str, args: Any, kwargs: Any) -> Any:
        if self.error is not None:
            raise self.error
        if self.dead:
            from ray.exceptions import ActorDiedError

            raise ActorDiedError()
        return await getattr(self.actor, name)(*args, **kwargs)


class _FakeGroup:
    """A placement group with one bundle: the host that made it, its owner,
    and the node it is on, or None while no node has room."""

    def __init__(self, shape: Dict[str, float], owner: Any, node_id: Optional[str]):
        self.shape = shape
        self.owner = owner
        self.node_id = node_id

    async def ready(self) -> "_FakeGroup":
        if self.node_id is None:
            await asyncio.Event().wait()
        return self


class FakeNodeCluster:
    """Sandboxes hosted on fake nodes the way a facade with
    ``host_mode="node"`` hosts them, with no Ray behind it.

    ``resolver`` is a real ``RayActorHandleResolver`` with
    ``host_mode="node"``, and ``add_resolver`` makes another, as another
    facade replica has. Their node hosts are real ``SandboxNodeHost``
    objects on the test's event loop, which host real ``SandboxHost``
    objects over ``FakeSandboxRuntime``; a named sandbox gets a
    ``SandboxHost`` actor of its own, as with any host mode. What these ask
    of Ray is answered here: the node listing, the probe task, the named
    actors, ``ray.kill`` and the placement groups. Build it on the test's
    event loop.

    Args:
        monkeypatch: Pytest's fixture, which undoes the patches on ``ray``.
        nodes: The ids of the cluster's nodes.
        **settings: ``SandboxAPISettings`` fields for the facade and resolver.
    """

    def __init__(
        self, monkeypatch: Any, nodes: Optional[List[str]] = None, **settings: Any
    ) -> None:
        import ray

        # ray.util names the function of the same name over this module.
        placement = importlib.import_module("ray.util.placement_group")
        self.settings = SandboxAPISettings(host_mode="node", **settings)
        self.nodes = list(nodes or ["a" * 56])
        # Node id -> the host there, as long as it lives.
        self.hosts: Dict[str, FakeActor] = {}
        # Named sandbox actors, by name, as long as they live.
        self.actors: Dict[str, FakeActor] = {}
        # Handles tests put in place of sandboxes, by sandbox id.
        self.injected: Dict[str, Any] = {}
        # Placement groups that are reserved, and those removed since.
        self.groups: List[_FakeGroup] = []
        self.removed: List[_FakeGroup] = []
        self.runtimes: List[FakeSandboxRuntime] = []
        self.create_options: List[Dict[str, Any]] = []
        # Sandboxes removed from their host and sandbox actors killed.
        self.killed: List[str] = []
        # Applied to the next runtime a sandbox builds.
        self.next_runtime: Optional[FakeSandboxRuntime] = None
        # The node Ray names for a probe with these options, awaited: a
        # probe that finds no room does not return.
        self.probe: Callable[[Dict[str, Any]], Any] = self._first_node
        # The node Ray puts a group on, given its bundle and the node its
        # host asked for, or None while no node has room.
        self.placement: Callable[
            [Dict[str, float], str], Optional[str]
        ] = lambda shape, node_id: node_id
        self._loop = asyncio.get_running_loop()
        self._lock = threading.Lock()
        self.resolver = self.add_resolver()

        monkeypatch.setattr(
            ray,
            "nodes",
            lambda: [
                {"NodeID": node_id, "Alive": True, "Resources": {"CPU": 8.0}}
                for node_id in self.nodes
            ],
        )
        monkeypatch.setattr(ray, "get_actor", self._get_actor)
        monkeypatch.setattr(ray, "kill", self._kill)
        monkeypatch.setattr(ray, "get", lambda ref, timeout=None: ref.result(timeout))
        monkeypatch.setattr(ray, "wait", self._wait)
        monkeypatch.setattr(ray, "cancel", lambda ref: ref.cancel())
        monkeypatch.setattr(placement, "placement_group", self._placement_group)
        monkeypatch.setattr(
            placement,
            "placement_group_table",
            lambda group: {"bundles_to_node_id": {0: group.node_id}},
        )
        monkeypatch.setattr(placement, "remove_placement_group", self._remove_group)

    def add_resolver(self) -> RayActorHandleResolver:
        """A resolver on this cluster that shares nothing with the others."""
        resolver = RayActorHandleResolver(self.settings)
        resolver._sandbox_host_class = functools.partial(
            SandboxHost, runtime_factory=self._runtime_factory
        )
        resolver._host_class = types.SimpleNamespace(
            options=lambda **options: types.SimpleNamespace(
                remote=functools.partial(self._start_actor, options)
            )
        )
        resolver._node_host_actor_class = types.SimpleNamespace(
            options=lambda **options: types.SimpleNamespace(
                remote=functools.partial(self._start_host, options)
            )
        )
        resolver._probe_task = types.SimpleNamespace(
            options=lambda **options: types.SimpleNamespace(
                remote=lambda: asyncio.ensure_future(self.probe(options))
            )
        )
        return resolver

    def sandbox(self, sandbox_id: str) -> SandboxHost:
        """The ``SandboxHost`` of a sandbox the facade created."""
        if sandbox_id in self.actors:
            return self.actors[sandbox_id].actor
        for actor in self.hosts.values():
            if sandbox_id in actor.actor._sandboxes:
                return actor.actor._sandboxes[sandbox_id]
        raise KeyError(sandbox_id)

    def sandbox_ids(self) -> List[str]:
        """The sandboxes that exist: sandbox actors, and those on live hosts."""
        return list(self.actors) + [
            sandbox_id
            for actor in self.hosts.values()
            for sandbox_id in actor.actor._sandboxes
        ]

    def inject(self, sandbox_id: str, handle: Any) -> None:
        """Make lookups of ``sandbox_id`` find ``handle``."""
        self.injected[sandbox_id] = handle
        self.resolver._cache(sandbox_id, handle)

    def kill_host(self, node_id: str) -> None:
        """Kill the host on ``node_id``: Ray frees its name and removes the
        groups it made."""
        host = self.hosts.pop(node_id)
        host.dead = True
        for group in [g for g in self.groups if g.owner is host]:
            self._remove_group(group)

    def _runtime_factory(self) -> FakeSandboxRuntime:
        runtime = self.next_runtime or FakeSandboxRuntime()
        self.next_runtime = None
        self.runtimes.append(runtime)
        return runtime

    async def _first_node(self, options: Dict[str, Any]) -> str:
        return self.nodes[0]

    def _start_actor(self, options: Dict[str, Any], **ctor_kwargs: Any) -> FakeActor:
        """Start a named sandbox actor, or get the one alive under its name."""
        name = options["name"]
        self.create_options.append(
            {
                key: value
                for key, value in options.items()
                if key not in ("namespace", "lifetime")
            }
        )
        with self._lock:
            if name in self.actors:
                if not options["get_if_exists"]:
                    raise ValueError(f"The name {name} is already taken.")
                return self.actors[name]
            host = SandboxHost(runtime_factory=self._runtime_factory, **ctor_kwargs)
            self.actors[name] = FakeActor(host, self._loop)
            return self.actors[name]

    def _start_host(
        self, options: Dict[str, Any], host_class: Any, *config: Any
    ) -> FakeActor:
        """Start a node host, or get the one alive under its name."""
        node_id = options["scheduling_strategy"].node_id
        if node_id not in self.nodes:
            from ray.exceptions import ActorUnschedulableError

            unschedulable = FakeActor(None, self._loop)
            unschedulable.error = ActorUnschedulableError("its node is dead")
            return unschedulable
        with self._lock:
            if node_id not in self.hosts:
                host = SandboxNodeHost(host_class, *config)
                host._node_id = node_id
                # Keep the test loop's default executor.
                host._executor_set = True
                host._exit = functools.partial(self.kill_host, node_id)
                remove = host.remove

                async def removed(sandbox_id: str) -> None:
                    self.killed.append(sandbox_id)
                    await remove(sandbox_id)

                host.remove = removed
                self.hosts[node_id] = FakeActor(host, self._loop)
            return self.hosts[node_id]

    def _get_actor(self, name: str, namespace: Optional[str] = None) -> FakeActor:
        if name in self.actors:
            return self.actors[name]
        for node_id, actor in self.hosts.items():
            if name == f"{NODE_HOST_PREFIX}{node_id}":
                return actor
        raise ValueError(f"Failed to look up actor with name '{name}'")

    def _kill(self, handle: Any, no_restart: bool = True) -> None:
        for name, actor in list(self.actors.items()) + list(self.injected.items()):
            if actor is handle:
                self.actors.pop(name, None)
                self.killed.append(name)
        if isinstance(handle, FakeActor):
            handle.dead = True

    def _wait(self, refs: List[Any], num_returns: int = 1, timeout: Any = None) -> Any:
        done, pending = concurrent.futures.wait(refs, timeout=timeout)
        return list(done), list(pending)

    def _placement_group(
        self, bundles: List[Dict[str, float]], strategy: str, _soft_target_node_id: str
    ) -> _FakeGroup:
        (shape,) = bundles
        # A host targets its own node, where it is the one live host.
        group = _FakeGroup(
            shape,
            self.hosts.get(_soft_target_node_id),
            self.placement(shape, _soft_target_node_id),
        )
        self.groups.append(group)
        return group

    def _remove_group(self, group: _FakeGroup) -> None:
        if group in self.groups:
            self.groups.remove(group)
            self.removed.append(group)


class LoopbackRuntime(FakeSandboxRuntime):
    """A fake runtime that acts like a small shell, for tests that can only
    observe it through a client: ``echo`` prints its arguments,
    ``sh -c "exit N"`` exits with N, and files read back what was written."""

    def exec(self, instance_id: str, command: Any, **kwargs: Any) -> FakeExecResult:
        result = super().exec(instance_id, command, **kwargs)
        argv = command if isinstance(command, list) else [command]
        if argv[:1] == ["echo"]:
            return FakeExecResult(stdout=" ".join(argv[1:]) + "\n")
        if argv[:2] == ["sh", "-c"] and argv[2:3] and argv[2].startswith("exit "):
            return FakeExecResult(exit_code=int(argv[2].split()[1]))
        return result

    def read_file(
        self, instance_id: str, path: str, max_bytes: Optional[int] = None
    ) -> bytes:
        if path in self.written_files:
            return self.written_files[path]
        return super().read_file(instance_id, path, max_bytes)


class LoopbackResolver(FakeResolver):
    """A ``FakeResolver`` whose sandboxes run on ``LoopbackRuntime``."""

    def _runtime_factory(self) -> FakeSandboxRuntime:
        runtime = LoopbackRuntime()
        self.runtimes.append(runtime)
        return runtime


def loopback_node_resolver() -> RayActorHandleResolver:
    """A real resolver with ``host_mode="node"``, whose node hosts are real
    actors that run their sandboxes on ``LoopbackRuntime``."""
    resolver = RayActorHandleResolver(SandboxAPISettings(host_mode="node"))
    resolver._sandbox_host_class = functools.partial(
        SandboxHost, runtime_factory=LoopbackRuntime
    )
    return resolver


@pytest.fixture
def fake_resolver() -> FakeResolver:
    return FakeResolver()


@pytest.fixture(params=["actor", "node"])
def host_mode(request: Any) -> str:
    """Each of the facade's host modes, one per run of the test."""
    return request.param


@pytest.fixture
def hosting(
    host_mode: str, monkeypatch: pytest.MonkeyPatch
) -> Callable[..., Union[FakeResolver, "FakeNodeCluster"]]:
    """Makes the fakes behind a facade in ``host_mode``: a ``FakeResolver``
    or a ``FakeNodeCluster``. Call it on the test's event loop, with
    ``SandboxAPISettings`` fields for the facade."""

    def make(**settings: Any) -> Union[FakeResolver, FakeNodeCluster]:
        if host_mode == "node":
            return FakeNodeCluster(monkeypatch, **settings)
        fakes = FakeResolver()
        fakes.settings = SandboxAPISettings(host_mode="actor", **settings)
        return fakes

    return make


@pytest.fixture(autouse=True)
def _no_ambient_api_token(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep a token exported in the developer's shell out of the tests;
    the tests that need one set it themselves."""
    monkeypatch.delenv("RAY_SANDBOX_API_TOKEN", raising=False)


@pytest.fixture(scope="session", autouse=True)
def ensure_runsc():
    """Provision runsc for the integration test, mirroring sandbox/tests."""
    if not _sandbox_test_enabled():
        return

    os.environ["RAY_SANDBOX_IGNORE_CGROUPS"] = "1"

    if not shutil.which("runsc"):
        temp_bin = tempfile.mkdtemp()
        os.chmod(temp_bin, 0o755)
        runsc_path = os.path.join(temp_bin, "runsc")
        arch = (
            "aarch64"
            if platform.machine().lower() in ("aarch64", "arm64")
            else "x86_64"
        )
        url = f"https://storage.googleapis.com/gvisor/releases/release/latest/{arch}/runsc"
        try:
            urllib.request.urlretrieve(url, runsc_path)
            os.chmod(runsc_path, 0o755)
            os.environ["PATH"] = f"{temp_bin}:{os.environ.get('PATH', '')}"
        except Exception as e:
            pytest.skip(f"Failed to install runsc for sandbox tests: {e}")


def wait_until(predicate, timeout: float = 10.0, interval: float = 0.02) -> None:
    """Poll *predicate* until true or fail the test."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("condition not met within timeout")


__all__ = [
    "FakeActor",
    "FakeExecResult",
    "FakeSandboxRuntime",
    "FakeHandle",
    "FakeNodeCluster",
    "FakeResolver",
    "LoopbackResolver",
    "LoopbackRuntime",
    "SandboxExecError",
    "SandboxTimeoutError",
    "wait_until",
]
