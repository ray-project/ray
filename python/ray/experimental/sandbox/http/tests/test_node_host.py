import asyncio
import concurrent.futures
import functools
import importlib
import inspect
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from ray.experimental.sandbox.exceptions import SandboxError
from ray.experimental.sandbox.http import (
    host as host_module,
    node_host,
    resolver as resolver_module,
)
from ray.experimental.sandbox.http.host import SandboxHost, SandboxSpec
from ray.experimental.sandbox.http.host_channel import HostChannel, HostChannelError
from ray.experimental.sandbox.http.node_host import SandboxNodeHost, _Slab
from ray.experimental.sandbox.http.resolver import (
    _HOSTED_ID,
    NODE_HOST_PREFIX,
    HostedSandboxHandle,
    RayActorHandleResolver,
    _hosted_sandbox_id,
)
from ray.experimental.sandbox.http.schemas import SandboxAPISettings
from ray.experimental.sandbox.http.tests.conftest import (
    FakeActor,
    FakeSandboxRuntime,
    _sandbox_test_enabled,
)


def test_unnamed_sandboxes_go_to_node_hosts_by_default(monkeypatch):
    defaults = SandboxAPISettings()
    assert defaults.host_mode == "node"
    # Node hosting alone: its optimizations stay off by default.
    assert defaults.reservation_slab_cpus == 0.0
    assert defaults.host_channel is False
    assert not defaults.warm_pool

    resolver = RayActorHandleResolver(defaults)
    placed = []

    async def place(bundle, ctor_kwargs):
        placed.append(bundle)
        return "hosted"

    def create(*args, **kwargs):
        raise AssertionError("created an actor for the sandbox")

    monkeypatch.setattr(resolver, "_place", place)
    monkeypatch.setattr(resolver, "create", create)
    result = asyncio.run(
        resolver.acreate("sb-test", {"num_cpus": 1}, {}, get_if_exists=False)
    )
    assert result == "hosted"
    assert placed == [{"CPU": 1.0}]


@pytest.mark.parametrize(
    "settings, named",
    [
        # With host_mode="actor", the node-only settings change nothing.
        (
            {
                "host_mode": "actor",
                "reservation_slab_cpus": 4,
                "host_channel": True,
                "warm_pool": [{"image": "python:3.12-slim", "size": 2, "cpu": 1}],
            },
            False,
        ),
        # A named sandbox gets its own actor in node mode too.
        ({"host_mode": "node", "reservation_slab_cpus": 4}, True),
    ],
)
def test_actor_mode_and_named_sandboxes_get_an_actor_each(monkeypatch, settings, named):
    resolver = RayActorHandleResolver(SandboxAPISettings(**settings))
    calls = []

    def create(name, options, kwargs, get_if_exists):
        calls.append((name, options, kwargs, get_if_exists))
        return "actor"

    def node_host(node_id):
        raise AssertionError("started a node host")

    monkeypatch.setattr(resolver, "create", create)
    monkeypatch.setattr(resolver, "_node_host", node_host)
    result = asyncio.run(
        resolver.acreate("sb-test", {"num_cpus": 0.5}, {}, get_if_exists=named)
    )
    assert result == "actor"
    assert calls == [("sb-test", {"num_cpus": 0.5}, {}, named)]


@pytest.mark.parametrize(
    "slab_cpus, options, shares",
    [
        (4, {"num_cpus": 0.25}, True),
        # Slabs hold CPUs only: any other request reserves on its own ...
        (4, {"num_cpus": 0.25, "memory": 1 << 30}, False),
        (4, {"num_cpus": 0.25, "resources": {"gvisor": 1}}, False),
        # ... and without slabs, every request does.
        (0, {"num_cpus": 0.25}, False),
    ],
)
def test_only_cpu_only_creates_share_slabs(monkeypatch, slab_cpus, options, shares):
    settings = SandboxAPISettings(host_mode="node", reservation_slab_cpus=slab_cpus)
    resolver = RayActorHandleResolver(settings)
    admitted = []
    hosted = HostedSandboxHandle(None, NODE_HOST_PREFIX + "a" * 56, "sb")

    class _OwnGroup(Exception):
        """The create went on to reserve a placement group of its own."""

    async def admit(demand, ctor):
        admitted.append(demand)
        return hosted

    async def select_node(bundle):
        raise _OwnGroup(bundle)

    monkeypatch.setattr(resolver, "_admit", admit)
    monkeypatch.setattr(resolver, "_select_node", select_node)
    create = resolver.acreate("sb", options, {}, get_if_exists=False)
    if shares:
        assert asyncio.run(create) is hosted
        assert admitted == [{"CPU": 0.25}]
    else:
        with pytest.raises(_OwnGroup):
            asyncio.run(create)
        assert admitted == []


class _Sandbox:
    """A hosted sandbox; counts how many boots run at once."""

    active = 0
    peak = 0

    def __init__(self, *args, on_exit=None, **kwargs) -> None:
        self.on_exit = on_exit
        self._status = "running"
        self._error = None
        self._terminating = False
        self.booted = False
        self.shut_down = False
        # What the status check answers, or the error it raises.
        self.alive = True
        self.checked_on = None
        self.adopted_as = None

    def _container_running(self) -> bool:
        self.checked_on = threading.get_ident()
        if isinstance(self.alive, Exception):
            raise self.alive
        return self.alive

    def _adopt(self, sandbox_id, spec, settings, on_exit=None) -> None:
        self.adopted_as = sandbox_id
        self.on_exit = on_exit

    async def boot(self) -> None:
        self.booted = True
        _Sandbox.active += 1
        _Sandbox.peak = max(_Sandbox.peak, _Sandbox.active)
        await asyncio.sleep(0.02)
        _Sandbox.active -= 1

    async def _shutdown(self) -> None:
        self.shut_down = True


class _RuntimeHost(SandboxHost):
    """A real ``SandboxHost`` whose sandbox runs on a fake runtime."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, runtime_factory=FakeSandboxRuntime, **kwargs)


def _host() -> SandboxNodeHost:
    host = SandboxNodeHost(_Sandbox)
    host._executor_set = True
    host._node_id = "node"
    return host


_SPEC = {"image": "img"}
_KEY = node_host.warm_key(_SPEC)


def _pool_host(size, slab=None, reserve=None, host_class=_Sandbox) -> SandboxNodeHost:
    """A host that keeps ``size`` sandboxes of ``_SPEC`` booted, once filled."""
    host = SandboxNodeHost(
        host_class, slab, [{"spec": _SPEC, "size": size, "reserve": reserve}]
    )
    host._executor_set = True
    host._node_id = "node"
    return host


async def _settled(host: SandboxNodeHost) -> None:
    """Wait for the host's background tasks, and for the ones they start."""
    while host._background:
        await asyncio.gather(*host._background)
        await asyncio.sleep(0)


@pytest.mark.parametrize(
    "busy,expected_peak", [(False, node_host._WARM_FILL_CONCURRENCY), (True, 1)]
)
def test_refill_boots_a_few_at_a_time_and_one_while_execs_are_busy(busy, expected_peak):
    async def scenario():
        host = _pool_host(8)
        # Stubbed rather than fed exec starts, which count for a second
        # only: the boots must not have to finish within it.
        host._busy = lambda: busy
        _Sandbox.peak = 0
        host._refill()
        await _settled(host)
        return _Sandbox.peak, len(host._warm[_KEY]), host._warm_booting[_KEY]

    assert asyncio.run(scenario()) == (expected_peak, 8, 0)


def test_network_access_updates_reach_the_sandbox():
    class _Networked(_Sandbox):
        async def set_network_access(self, cidr_allowlist):
            self.cidr_allowlist = cidr_allowlist
            return {"cidr_allowlist": cidr_allowlist}

    async def scenario():
        host = _host()
        sandbox = host._sandboxes["sb-here"] = _Networked()
        updated = await host.set_network_access("sb-here", ["1.1.1.1/32"])
        missing = await host.set_network_access("sb-gone", ["1.1.1.1/32"])
        return sandbox.cidr_allowlist, updated, missing

    applied, updated, missing = asyncio.run(scenario())
    assert applied == updated["cidr_allowlist"] == ["1.1.1.1/32"]
    assert missing["error_code"] == "sandbox_not_found"


def test_the_node_host_has_every_method_the_api_calls_on_a_sandbox():
    """A hosted handle calls the node host's method of the same name, so each
    ``SandboxHost`` method the API layers call needs one there."""
    # The node host calls these on its sandboxes itself.
    own = {"finish", "to_dict"}
    called = {
        name
        for name, _ in inspect.getmembers(SandboxHost, inspect.isfunction)
        if not name.startswith("_")
    } - own
    assert sorted(n for n in called if not hasattr(SandboxNodeHost, n)) == []
    assert node_host.CHANNEL_METHODS <= called


def test_the_host_channel_listens_only_while_configured_on(monkeypatch):
    """The listener follows the last configure: off by default, closed with
    its connections when turned off, and on again under a new token."""
    import ray

    monkeypatch.setattr(ray.util, "get_node_ip_address", lambda: "127.0.0.1")

    class _Described(_Sandbox):
        async def describe(self, wait_seconds=0.0):
            return {"status": self._status, "waited": wait_seconds}

    async def scenario():
        host = SandboxNodeHost(_Described)
        host._executor_set = True
        host._sandboxes["sb-here"] = _Described()
        assert await host.channel_endpoint() is None

        await host.configure(None, [], {}, host_channel=True)
        first = await host.channel_endpoint()
        assert first["address"] == "127.0.0.1"
        channel = HostChannel(first)
        await channel.connect()
        # The sandbox id comes first, as in the host's own methods.
        here = channel.call("describe", ("sb-here",), {"wait_seconds": 0.5}, 60.0)
        assert await here == {"status": "running", "waited": 0.5}
        # A sandbox the host lacks reads as terminated, as it does over Ray.
        gone = await channel.call("describe", ("sb-gone",), {}, 60.0)
        assert gone["status"] == "terminated"
        # The token opens the reads the facade makes, not a sandbox's files.
        for method, args in (
            ("read_file", ("sb-here", "/etc/passwd")),
            ("get_exec", ("sb-here", "ex-1")),
        ):
            with pytest.raises(HostChannelError, match="not served"):
                await channel.call(method, args, {}, 60.0)

        await host.configure(None, [], {})
        assert await host.channel_endpoint() is None
        with pytest.raises(HostChannelError):
            await asyncio.wait_for(channel.call("describe", ("sb-here",), {}, 60.0), 5)
        with pytest.raises(OSError):
            await asyncio.open_connection(first["address"], first["port"])

        await host.configure(None, [], {}, host_channel=True)
        second = await host.channel_endpoint()
        assert second["token"] != first["token"]
        channel = HostChannel(second)
        await channel.connect()
        assert (await channel.call("describe", ("sb-here",), {}, 60.0))["status"]
        channel.close()
        await host.configure(None, [], {})

    asyncio.run(scenario())


@pytest.mark.parametrize("host_channel", [False, True])
def test_the_resolver_configures_each_host_with_its_channel_setting(host_channel):
    configured = []

    class _ActorClass:
        def options(self, **options):
            return self

        def remote(self, *args):
            configure = SimpleNamespace(
                remote=lambda *args, **kwargs: configured.append(kwargs)
            )
            return SimpleNamespace(configure=configure)

    resolver = RayActorHandleResolver(
        SandboxAPISettings(host_mode="node", host_channel=host_channel)
    )
    resolver._node_host_actor_class = _ActorClass()
    resolver._node_host("0" * 56)
    assert configured == [{"host_channel": host_channel}]


class _FailingSandbox(_Sandbox):
    """A warm sandbox whose boot fails, as with an image that can't be pulled."""

    boots = 0

    async def boot(self) -> None:
        _FailingSandbox.boots += 1
        await asyncio.sleep(0)  # Let the concurrent boots start before failure.
        self._status = "error"
        self._error = "image pull failed"


@pytest.mark.parametrize("target", [0, 1])
def test_queued_boot_rechecks_the_pool_after_waiting_for_a_slot(target):
    class CountingSandbox(_Sandbox):
        boots = 0

        async def boot(self):
            CountingSandbox.boots += 1
            await super().boot()

    async def scenario():
        host = _pool_host(16, host_class=CountingSandbox)
        host._busy = lambda: True
        async with host._busy_slot:
            host._refill()
            await asyncio.sleep(0)
            assert host._warm_booting[_KEY] == node_host._WARM_FILL_CONCURRENCY
            await host.configure(None, [{"spec": _SPEC, "size": target}], {})
        await _settled(host)
        assert CountingSandbox.boots == target
        assert len(host._warm.get(_KEY, ())) == target
        assert not any(host._warm_booting.values())
        assert _KEY not in host._warm_failed_at

    asyncio.run(scenario())


def test_queued_boot_respects_backoff_after_a_failed_boot():
    async def scenario():
        host = _pool_host(16, host_class=_FailingSandbox)
        host._busy = lambda: True
        _FailingSandbox.boots = 0
        host._refill()
        await _settled(host)
        assert _FailingSandbox.boots == 1
        assert _KEY in host._warm_failed_at
        assert not any(host._warm_booting.values())

    asyncio.run(scenario())


def test_a_failed_warm_boot_backs_off():
    """After a warm boot fails, its template boots nothing until the retry
    interval has passed, then one sandbox, and the rest of its pool only
    once that one runs: a pool of any size costs one failing boot per
    interval, not a batch."""

    async def scenario():
        host = _pool_host(8, host_class=_FailingSandbox)
        _FailingSandbox.boots = 0
        boots = []

        async def refilled():
            host._refill()
            await _settled(host)
            boots.append(_FailingSandbox.boots)

        await refilled()  # the boots that had started when the first failed
        await refilled()  # backing off
        host._warm_failed_at[_KEY] -= node_host._WARM_RETRY_SECONDS
        await refilled()  # one boot tries again, and fails
        await refilled()  # backing off again
        host._warm_failed_at[_KEY] -= node_host._WARM_RETRY_SECONDS
        host._host_class = _Sandbox
        await refilled()  # one boot runs, and the rest follow
        return boots, len(host._warm[_KEY]), _KEY in host._warm_failed_at

    concurrency = node_host._WARM_FILL_CONCURRENCY
    assert asyncio.run(scenario()) == (
        [concurrency, concurrency, concurrency + 1, concurrency + 1, concurrency + 1],
        8,
        False,
    )


def test_a_template_whose_boots_hang_holds_up_only_its_own_pool():
    """Each template refills with boots of its own, so one whose image pull
    hangs leaves the other pools filling."""

    class _ImageSandbox(_Sandbox):
        async def boot(self) -> None:
            if self.image == "hangs":
                await asyncio.Event().wait()

    def host_class(sandbox_id, spec, *args, **kwargs):
        sandbox = _ImageSandbox(**kwargs)
        sandbox.image = spec["image"]
        return sandbox

    async def scenario():
        host = SandboxNodeHost(
            host_class,
            None,
            [{"spec": {"image": "hangs"}, "size": 8}, {"spec": _SPEC, "size": 8}],
        )
        host._executor_set = True
        host._refill()
        for _ in range(100):
            if len(host._warm[_KEY]) == 8:
                break
            await asyncio.sleep(0.01)
        return len(host._warm[_KEY])

    assert asyncio.run(scenario()) == 8


def test_exec_starts_older_than_a_second_do_not_count(monkeypatch):
    host = _host()
    now = time.monotonic()
    monkeypatch.setattr(node_host, "time", SimpleNamespace(monotonic=lambda: now))
    host._exec_starts.extend([now - 5] * 500 + [now] * 3)
    assert host._recent_exec_starts(now) == 3
    assert len(host._exec_starts) == 3
    assert not host._busy()
    host._exec_starts.extend([now] * node_host._BUSY_EXECS_PER_SECOND)
    assert host._busy()


@pytest.mark.parametrize("slab,reserved", [(None, False), ({"CPU": 4.0}, True)])
def test_warm_pool_reserve_needs_slabs(monkeypatch, slab, reserved):
    """Only creates placed in slabs use a pool's reserve: a host without slabs
    must not hold one beside each create's own placement group."""
    import ray

    monkeypatch.setattr(
        ray, "get_runtime_context", lambda: SimpleNamespace(get_node_id=lambda: "n")
    )
    spec = {"image": "python:3.12-slim", "network": "none"}
    host = SandboxNodeHost(
        _Sandbox, slab, [{"spec": spec, "size": 4, "reserve": {"CPU": 1.0}}]
    )
    assert bool(host._warm_reserve) is reserved
    assert host._reserve_total == ({"CPU": 1.0} if reserved else {})


def test_a_cold_create_starts_filling_the_warm_pool():
    """A host whose pool is empty (its node joined after prestart, or its fill
    failed) starts filling it on the next create, though that create can't
    use the pool. A listing boots nothing."""

    async def scenario():
        host = _pool_host(2)
        await host.sandbox_ids()
        booting_after_listing = host._warm_booting[_KEY]
        await host.reserve("sb-cold", "ticket", {}, 1)
        await host.add("sb-cold", {"image": "img", "workdir": "/w"}, {}, "ticket")
        await _settled(host)
        return booting_after_listing, len(host._warm[_KEY])

    assert asyncio.run(scenario()) == (0, 2)


def test_slabs_reserved_for_a_pool_are_released_once_idle(monkeypatch):
    """A pool's reserve grows when the host takes the setting, into slabs
    like any others: one that no sandbox uses goes once idle, rather than
    stay reserved for a burst that may never come."""
    monkeypatch.setattr(node_host, "_SLAB_IDLE_SECONDS", 0.02)

    async def scenario():
        host = _pool_host(4, slab={"CPU": 4.0}, reserve={"CPU": 4.0})
        removed = _recording_releases(host)
        grown = []

        async def grow(demand):
            grown.append(host._add_slab("reserved", {"CPU": 4.0}).reservation)

        host._grow = grow
        host._refill()
        await _settled(host)
        await asyncio.sleep(0.1)  # several idle periods
        return grown, removed, host._slabs

    assert asyncio.run(scenario()) == (["reserved"], ["reserved"], [])


def test_pregrow_skips_what_admits_reserved_for_the_pool():
    """The pool's total waits beside the admits, so an admit that grows first
    reserves it too, and the pool then grows nothing more."""

    async def scenario():
        host = _pool_host(4)
        host._reserve_total = {"CPU": 4.0}
        grown = []

        async def grow(demand):
            need = sum(waiting.get("CPU", 0.0) for waiting in host._waiting.values())
            grown.append(need)
            host._slabs.append(_Slab(f"pg{len(grown)}", {"CPU": need}))
            return host._slabs[-1]

        host._grow = grow
        async with host._grow_lock:  # an admit holds the lock...
            pregrow = asyncio.ensure_future(host._pregrow({_KEY: {"CPU": 4.0}}))
            await asyncio.sleep(0)  # ...while the pool's total starts waiting,
            host._waiting["admit"] = {"CPU": 1.0}
            await host._grow({"CPU": 1.0})  # and grows for both
            del host._waiting["admit"]
        await pregrow
        return grown

    assert asyncio.run(scenario()) == [5.0]


def test_pregrow_reserves_what_running_sandboxes_leave_short():
    """A host that gets a pool while its slabs are in use reserves the pool's
    whole reserve: held capacity that sandboxes use isn't free for it."""

    async def scenario():
        host = _pool_host(4)
        host._reserve_total = {"CPU": 4.0}
        used = host._add_slab("used", {"CPU": 4.0})
        used.take("sb-1", {"CPU": 3.0})
        grown = []

        async def grow(demand):
            grown.append(sum(waiting["CPU"] for waiting in host._waiting.values()))

        host._grow = grow
        await host._pregrow({_KEY: {"CPU": 4.0}})
        return grown

    assert asyncio.run(scenario()) == [3.0]


def test_configure_applies_a_later_deployments_pools(monkeypatch):
    """A host an earlier deployment started takes the calling facade's
    settings: a pool no longer listed shuts down and a new one fills."""
    import ray

    monkeypatch.setattr(
        ray, "get_runtime_context", lambda: SimpleNamespace(get_node_id=lambda: "n")
    )
    old = {"image": "old:1", "network": "none"}
    new = {"image": "new:1", "network": "none"}

    async def scenario():
        host = SandboxNodeHost(_Sandbox, None, [{"spec": old, "size": 1}])
        stale = _Sandbox()
        host._warm[node_host.warm_key(old)].append(stale)
        await host.configure(None, [{"spec": new, "size": 2}], {})
        for _ in range(100):
            if len(host._warm[node_host.warm_key(new)]) == 2:
                break
            await asyncio.sleep(0.01)
        return (
            list(host._warm_templates),
            stale.shut_down,
            len(host._warm[node_host.warm_key(new)]),
        )

    templates, stale_shut_down, filled = asyncio.run(scenario())
    assert templates == [node_host.warm_key(new)]
    assert stale_shut_down
    assert filled == 2


def test_shrinking_a_pool_shuts_its_surplus_down():
    """A host that keeps its slabs takes a smaller pool: the surplus
    sandboxes shut down, and the pre-grow aims at the smaller reserve."""

    async def scenario():
        slab = {"CPU": 1.0}
        host = _pool_host(3, slab=slab, reserve={"CPU": 3.0})
        grown = []

        async def grow(demand):
            grown.append(sum(waiting["CPU"] for waiting in host._waiting.values()))

        host._grow = grow
        ready = [_Sandbox() for _ in range(3)]
        host._warm[_KEY].extend(ready)
        smaller = {"spec": _SPEC, "size": 1, "reserve": {"CPU": 1.0}}
        await host.configure(slab, [smaller], {})
        await _settled(host)
        return len(host._warm[_KEY]), sum(s.shut_down for s in ready), grown

    assert asyncio.run(scenario()) == (1, 2, [1.0])


@pytest.mark.parametrize("emptied", ["filled", "booting"])
def test_a_host_keeps_its_pool_and_exits_an_idle_period_after_losing_it(
    monkeypatch, emptied
):
    """A pool is opt-in capacity held for the next creates, so a host with
    pooled sandboxes, booted or booting, doesn't exit. Once a facade's
    configure takes the pool away, the host exits a whole idle period after
    its last pooled sandbox is gone, booted or not."""
    monkeypatch.setattr(node_host, "_IDLE_EXIT_SECONDS", 0.05)
    ended = []

    class _SlowBoot(_Sandbox):
        async def boot(self) -> None:
            await asyncio.sleep(0.125)
            ended.append(asyncio.get_running_loop().time())

    async def scenario():
        loop = asyncio.get_running_loop()
        host = _pool_host(2, host_class=_SlowBoot)
        fires, exited = _watched(host)
        exits = []
        host._exit = lambda: exits.append(loop.time()) or exited.set()
        await host.configure(None, [{"spec": _SPEC, "size": 2}], {})
        if emptied == "filled":
            await _settled(host)
            assert len(host._warm[_KEY]) == 2
            await asyncio.sleep(0.15)
        else:
            await asyncio.sleep(0.06)
            assert host._warm_booting[_KEY] == 2
        held = exited.is_set()
        await host.configure(None, [], {})
        emptied_at = loop.time()
        await asyncio.wait_for(exited.wait(), timeout=5)
        return fires, held, exits[0] - max([emptied_at, *ended])

    fires, held, idle_for = asyncio.run(scenario())
    assert len(fires) >= 2 and not any(fires[:-1]) and fires[-1] is True
    assert not held and idle_for >= 0.05


def test_shrinking_a_pool_during_refill_discards_surplus_boots():
    async def scenario():
        host = _pool_host(3)
        host._refill()
        assert host._warm_booting[_KEY] == 3
        await host.configure(None, [{"spec": _SPEC, "size": 1}], {})
        await _settled(host)
        assert len(host._warm[_KEY]) == 1
        assert host._warm_booting[_KEY] == 0

    asyncio.run(scenario())


def test_a_matching_create_adopts_a_pre_booted_sandbox(monkeypatch):
    """A create whose spec matches a template takes a pooled sandbox as it
    runs, without a boot, and applies its own id, env, TTL and labels; when
    the sandbox goes, its share of the slab is released like a booted one's.
    A create that matches no template boots."""
    monkeypatch.setattr(host_module, "_TERMINATE_EXIT_DELAY_SECONDS", 0.0)

    async def scenario():
        host = _pool_host(1, slab={"CPU": 1.0}, host_class=_RuntimeHost)
        host._refill()
        await _settled(host)
        (pooled,) = host._warm[_KEY]
        slab = host._add_slab("pg", {"CPU": 1.0})
        specs = {
            "sb-warm": {
                "image": "docker.io/library/img:latest",
                "env": {"K": "v"},
                "ttl_seconds": 60,
                "labels": {"owner": "test"},
            },
            "sb-cold": {**_SPEC, "workdir": "/w"},
        }
        for sandbox_id, spec in specs.items():
            assert await host.admit(sandbox_id, "ticket", {"CPU": 0.25}, 5) == {
                "ok": True
            }
            assert await host.add(sandbox_id, spec, {}, "ticket") == {"ok": True}
        warm, cold = host._sandboxes["sb-warm"], host._sandboxes["sb-cold"]
        # Running at once: the create never sees it boot.
        info = await host.describe("sb-warm")
        await _settled(host)
        assert warm is pooled and cold is not pooled
        assert (info["sandbox_id"], info["status"]) == ("sb-warm", "running")
        assert (info["ttl_seconds"], info["labels"]) == (60, {"owner": "test"})
        assert [call.get("workdir") for call in warm._runtime.create_calls] == [None]
        assert [call.get("workdir") for call in cold._runtime.create_calls] == ["/w"]
        await host.start_exec("sb-warm", ["env"], exec_key="k")
        await host.get_exec_by_key("sb-warm", "k", wait_seconds=5)
        assert warm._runtime.exec_calls[-1]["env"] == {"K": "v"}
        # The pool has its replacement, and each sandbox its share.
        assert len(host._warm[_KEY]) == 1 and warm not in host._warm[_KEY]
        assert slab.used == {"CPU": 0.5}
        await host.terminate("sb-warm")
        await asyncio.sleep(0.01)
        assert list(host._sandboxes) == ["sb-cold"]
        assert slab.used == {"CPU": 0.25}

    asyncio.run(scenario())


def test_a_pooled_sandbox_that_died_or_cannot_be_checked_is_not_adopted():
    """A pooled sandbox's status is checked when a create takes it, off the
    event loop that every sandbox on the node shares. One that died, or
    whose check fails, is shut down and the next one tried."""

    async def scenario():
        host = _pool_host(3)
        dead, unknown, live = _Sandbox(), _Sandbox(), _Sandbox()
        dead.alive = False
        unknown.alive = SandboxError("the status service is unreachable")
        host._warm[_KEY].extend([dead, unknown, live])
        host._hold("sb", "ticket")
        await host.add("sb", _SPEC, {}, "ticket")
        await asyncio.sleep(0)
        return (
            host._sandboxes["sb"] is live,
            live.adopted_as,
            dead.shut_down,
            unknown.shut_down,
            live.checked_on != threading.get_ident(),
        )

    assert asyncio.run(scenario()) == (True, "sb", True, True, True)


def test_a_create_boots_when_no_pooled_sandbox_can_be_taken():
    async def scenario():
        host = _pool_host(1)
        unknown = _Sandbox()
        unknown.alive = SandboxError("the status service is unreachable")
        host._warm[_KEY].append(unknown)
        host._hold("sb", "ticket")
        await host.add("sb", _SPEC, {}, "ticket")
        booted = host._sandboxes["sb"]
        await _settled(host)
        return (
            booted is not unknown,
            booted.booted,
            booted.adopted_as,
            unknown.shut_down,
        )

    assert asyncio.run(scenario()) == (True, True, None, True)


def _recording_releases(host: SandboxNodeHost) -> list:
    removed = []

    async def remove_group(reservation, what):
        removed.append(reservation)

    host._remove_group = remove_group
    return removed


def test_a_failed_add_shuts_down_the_sandbox_it_took():
    class _Unadoptable(_Sandbox):
        def _adopt(self, *args, **kwargs) -> None:
            raise RuntimeError("adoption failed")

    async def scenario():
        host = _pool_host(1)
        released = _recording_releases(host)
        pooled = _Unadoptable()
        host._warm[_KEY].append(pooled)
        host._hold("sb", "ticket")
        host._reservations["sb"] = "pg"
        with pytest.raises(RuntimeError, match="adoption failed"):
            await host.add("sb", _SPEC, {}, "ticket")
        await asyncio.sleep(0)
        return pooled.shut_down, released, host._sandboxes, host._tickets

    assert asyncio.run(scenario()) == (True, ["pg"], {}, {})


@pytest.mark.parametrize("fail", [False, True])
def test_repeated_add_waits_for_registration_even_if_another_retry_is_cancelled(fail):
    async def scenario():
        host = _pool_host(1)
        started = asyncio.Event()
        proceed = asyncio.Event()
        pooled = _Sandbox()

        async def take(spec):
            assert not started.is_set()
            started.set()
            await proceed.wait()
            if fail:
                raise RuntimeError("status check failed")
            return pooled

        host._take_warm = take
        host._hold("sb", "ticket")
        first = asyncio.create_task(host.add("sb", _SPEC, {}, "ticket"))
        await started.wait()
        repeat = asyncio.create_task(host.add("sb", _SPEC, {}, "ticket"))
        cancelled = asyncio.create_task(host.add("sb", _SPEC, {}, "ticket"))
        await asyncio.sleep(0)
        assert not repeat.done()
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        proceed.set()
        if fail:
            with pytest.raises(RuntimeError, match="status check failed"):
                await first
            assert (await repeat)["error_code"] == "reservation_expired"
            assert not host._sandboxes
        else:
            assert await repeat == {"ok": True}
            assert host._sandboxes["sb"] is pooled
            assert await first == {"ok": True}
        assert not host._adding

    asyncio.run(scenario())


def test_an_aborted_add_cannot_steal_a_retried_reservation():
    async def scenario():
        host = _pool_host(1)
        started = asyncio.Event()
        finish = asyncio.Event()
        old, new = _Sandbox(), _Sandbox()

        async def take(spec):
            if started.is_set():
                return new
            started.set()
            await finish.wait()
            return old

        host._take_warm = take
        host._hold("sb", "ticket")
        first = asyncio.create_task(host.add("sb", _SPEC, {}, "ticket"))
        await started.wait()
        await host.abort("sb", "ticket")
        # A delayed reserve can repeat even the same ticket after abort.
        host._hold("sb", "ticket")
        assert await host.add("sb", _SPEC, {}, "ticket") == {"ok": True}
        finish.set()
        assert (await first)["error_code"] == "reservation_expired"
        await asyncio.sleep(0)
        assert old.shut_down and host._sandboxes["sb"] is new
        assert not host._adding

    asyncio.run(scenario())


def test_an_add_aborted_during_the_status_check_adopts_nothing():
    """The status check leaves the event loop, so an abort (or a repeat of
    the add) can run before it answers. The aborted add must not register
    the sandbox it was about to take, nor release what it no longer holds."""

    async def scenario():
        host = _pool_host(1)
        answer = threading.Event()

        class _Slow(_Sandbox):
            def _container_running(self) -> bool:
                return answer.wait(timeout=30)

        pooled = _Slow()
        host._warm[_KEY].append(pooled)
        host._hold("sb", "ticket")
        adding = asyncio.ensure_future(host.add("sb", _SPEC, {}, "ticket"))
        await asyncio.sleep(0)
        repeat = asyncio.create_task(host.add("sb", _SPEC, {}, "ticket"))
        await asyncio.sleep(0)
        await host.abort("sb", "ticket")
        host._hold("sb", "later")  # the id is reserved again meanwhile
        answer.set()
        assert (await adding)["error_code"] == "reservation_expired"
        await asyncio.sleep(0)
        host._pending["sb"].cancel()
        return (
            (await repeat)["error_code"],
            pooled.adopted_as,
            pooled.shut_down,
            host._sandboxes,
            host._tickets,
        )

    assert asyncio.run(scenario()) == (
        "reservation_expired",
        None,
        True,
        {},
        {"sb": "later"},
    )


def test_a_pooled_sandbox_that_ends_on_its_own_only_leaves_its_pool():
    """A pooled sandbox shares the node host's actor, so its own exit (its
    template's TTL) must not be the actor's: it leaves its pool."""

    async def scenario():
        host = _pool_host(2)
        host._refill()
        await _settled(host)
        first, second = host._warm[_KEY]
        first.on_exit()
        left = list(host._warm[_KEY])
        await host.configure(None, [], {})
        second.on_exit()  # its pool is gone already
        return left == [second], host._warm

    assert asyncio.run(scenario()) == (True, {})


def test_every_spec_field_must_match_or_is_applied_at_adoption():
    """A pre-booted sandbox stands in for a create only if it booted from
    the same spec, but for the fields the create applies when it adopts the
    sandbox. A field added to ``SandboxSpec`` belongs in one of the two sets
    below; until it is in ``_ADOPTED_FIELDS`` it has to match."""
    fixed_at_boot = {
        "image": "other",
        "workdir": "/w",
        "network": "public",
        "dns": ["1.1.1.1"],
        "cidr_allowlist": ["10.0.0.0/8"],
        "shell": "/bin/sh",
        "rootless": False,
        "capabilities": ["CAP_CHOWN"],
        "cpu_limit": 1.0,
        "memory_limit_mb": 512,
        "disk_limit_mb": 1024,
    }
    applied_at_adoption = {
        "env": {"K": "v"},
        "ttl_seconds": 60,
        "labels": {"a": "b"},
        "image_pull_timeout_seconds": 1.0,
        "start_timeout_seconds": 1.0,
    }
    assert set(applied_at_adoption) == node_host._ADOPTED_FIELDS
    assert set(SandboxSpec.__annotations__) == {*fixed_at_boot, *applied_at_adoption}
    for field, value in fixed_at_boot.items():
        assert node_host.warm_key({**_SPEC, field: value}) != _KEY, field
    assert node_host.warm_key({**_SPEC, **applied_at_adoption}) == _KEY
    # A key the spec's type doesn't know yet has to match as well.
    assert node_host.warm_key({**_SPEC, "gpus": 1}) != _KEY
    # A field left out boots like one set to None.
    assert node_host.warm_key({**_SPEC, "workdir": None, "network": "none"}) == _KEY


def test_every_spelling_of_an_image_shares_its_pool():
    spellings = ["python:3.12", "library/python:3.12", "docker.io/library/python:3.12"]
    assert len({node_host.warm_key({"image": image}) for image in spellings}) == 1
    assert node_host.warm_key({"image": "ubuntu"}) == node_host.warm_key(
        {"image": "ubuntu:latest"}
    )
    assert node_host.warm_key({"image": "python:3.12"}) != node_host.warm_key(
        {"image": "python:3.13"}
    )


def test_add_boots_once_and_remove_releases_the_reservation():
    async def scenario():
        host = _host()
        released = []

        async def remove_group(reservation, what):
            released.append(reservation)

        host._remove_group = remove_group
        host._hold("sb-1", "pg-1")
        host._reservations["sb-1"] = "pg-1"
        for _ in range(2):  # a repeated add (a lost reply) is a no-op
            assert await host.add("sb-1", {"image": "img"}, {}, "pg-1") == {"ok": True}
        with pytest.raises(ValueError, match="different reservation"):
            await host.add("sb-1", {"image": "img"}, {}, "pg-2")
        assert host._reservations["sb-1"] == "pg-1"
        sandbox = host._sandboxes["sb-1"]
        await asyncio.sleep(0)
        await host.remove("sb-1")
        await asyncio.sleep(0)
        return sandbox, released, await host.sandbox_ids()

    sandbox, released, left = asyncio.run(scenario())
    assert sandbox.booted and sandbox.shut_down
    assert released == ["pg-1"]
    assert left == []


def test_a_sandbox_that_exits_on_its_own_frees_its_reservation():
    """A terminate or TTL ends in the sandbox's on_exit, which must forget it
    and release its placement group, as killing its own actor would."""

    async def scenario():
        host = _host()
        released = []

        async def remove_group(reservation, what):
            released.append(reservation)

        host._remove_group = remove_group
        host._hold("sb-1", "pg-1")
        host._reservations["sb-1"] = "pg-1"
        await host.add("sb-1", {"image": "img"}, {}, "pg-1")
        host._sandboxes["sb-1"].on_exit()
        await asyncio.sleep(0)
        return released, await host.describe("sb-1")

    released, described = asyncio.run(scenario())
    assert released == ["pg-1"]
    assert described["status"] == "terminated"
    assert described["error_code"] == "sandbox_not_found"


def test_a_slab_no_admit_takes_is_released_when_idle(monkeypatch):
    """A slab that no admit ends up taking is released after the idle time."""
    monkeypatch.setattr(node_host, "_SLAB_IDLE_SECONDS", 0.05)

    async def scenario():
        host = _host()
        removed = []

        async def remove_group(reservation, what):
            removed.append(reservation)

        host._remove_group = remove_group
        unused = host._add_slab("pg-unused", {"CPU": 1.0})
        used = host._add_slab("pg-used", {"CPU": 1.0})
        used.take("sb-1", {"CPU": 0.5})
        await asyncio.sleep(0.2)
        return removed, [slab.reservation for slab in host._slabs], unused

    removed, left, unused = asyncio.run(scenario())
    assert removed == ["pg-unused"]
    assert left == ["pg-used"]


def test_host_resolves_its_node_only_when_reserving(monkeypatch):
    import ray

    calls = []

    def node():
        calls.append(1)
        return "here"

    monkeypatch.setattr(
        ray, "get_runtime_context", lambda: SimpleNamespace(get_node_id=node)
    )
    host = SandboxNodeHost(_Sandbox)
    assert calls == []
    assert host._local_node() == host._local_node() == "here"
    assert calls == [1]


def _slab_host(monkeypatch, free, slab=4.0):
    """A host whose node has ``free`` CPUs left and whose slabs always place."""
    host = _host()
    host._slab_shape = {"CPU": slab}
    host.asked = []
    host.reserved = []

    def node_free():
        host.asked.append(1)
        return {"CPU": free - sum(host.reserved)} if free else {"memory": 1e9}

    async def reserve(shape, timeout):
        host.reserved.append(shape["CPU"])
        return f"pg-{len(host.reserved)}", None

    async def remove_group(reservation, what):
        pass

    monkeypatch.setattr(host, "_node_free", node_free)
    monkeypatch.setattr(host, "_reserve_here", reserve)
    monkeypatch.setattr(host, "_remove_group", remove_group)
    return host


def test_growth_reserves_only_what_ray_reports_free(monkeypatch):
    """Whatever else holds CPUs on the node (a sandbox's own group, another
    actor), a slab is sized by what Ray has left there, which the host's own
    slabs alone don't tell."""

    async def scenario():
        # A 32-CPU node: 28 in this host's slabs, 2 held by something else.
        host = _slab_host(monkeypatch, free=2.0)
        for i in range(7):
            host._add_slab(f"full-{i}", {"CPU": 4.0}).take(f"sb-{i}", {"CPU": 4.0})
        assert await host.admit("sb", "ticket", {"CPU": 0.25}, 5) == {"ok": True}
        return host.reserved

    assert asyncio.run(scenario()) == [2.0]


def test_a_full_node_grows_no_slab(monkeypatch):
    """Ray omits a resource with nothing left from a node's available ones;
    the host reads that as none free rather than as unknown, and reserves
    nothing (a slab there could never be placed)."""

    async def scenario():
        host = _slab_host(monkeypatch, free=0)
        return await host.admit("sb", "ticket", {"CPU": 0.25}, 5), host.reserved

    result, reserved = asyncio.run(scenario())
    assert result["error_code"] == "full" and reserved == []


@pytest.mark.parametrize(
    "free, slab, waiting, shapes",
    [
        # The last slab is what the node has left.
        (10.0, 4.0, [2.0] * 5, [4.0, 4.0, 2.0]),
        # What one slab doesn't cover gets a whole slab of its own.
        (32.0, 4.0, [0.5] * 9, [4.0, 4.0]),
        # A slab is never smaller than the sandbox it is reserved for.
        (32.0, 4.0, [6.0], [6.0]),
        # One round reserves a bounded number of groups.
        (1000.0, 1.0, [1.0] * 100, [1.0] * 64),
    ],
)
def test_growth_reserves_for_every_waiting_admit(
    monkeypatch, free, slab, waiting, shapes
):
    async def scenario():
        host = _slab_host(monkeypatch, free, slab)
        for demand in waiting:
            host._waiting[object()] = {"CPU": demand}
        grown = await host._grow({"CPU": waiting[0]})
        return host.reserved, grown, host.asked

    reserved, grown, asked = asyncio.run(scenario())
    assert reserved == shapes
    assert grown is not None and grown.fits({"CPU": waiting[0]})
    assert asked == [1]


def test_admit_fills_the_fullest_slab_that_fits(monkeypatch):
    """Lightly used slabs drain and are released when new sandboxes go to
    the fullest one with room."""

    async def scenario():
        host = _slab_host(monkeypatch, free=0)
        light = host._add_slab("light", {"CPU": 4.0})
        light.take("sb-light", {"CPU": 0.5})
        packed = host._add_slab("packed", {"CPU": 4.0})
        packed.take("sb-packed", {"CPU": 3.0})
        assert await host.admit("sb-small", "t", {"CPU": 1.0}, 5) == {"ok": True}
        assert await host.admit("sb-large", "t", {"CPU": 2.0}, 5) == {"ok": True}
        return list(light.sandboxes), list(packed.sandboxes)

    light, packed = asyncio.run(scenario())
    assert packed == ["sb-packed", "sb-small"]  # full now, so the next ...
    assert light == ["sb-light", "sb-large"]  # ... goes to the one with room


def test_admit_waits_for_a_placed_slab_and_abort_returns_its_share(monkeypatch):
    async def scenario():
        host = _slab_host(monkeypatch, free=1.0)
        pending = asyncio.Event()
        release = asyncio.Event()

        async def reserve(shape, timeout):
            pending.set()
            await release.wait()
            return "pg", None

        monkeypatch.setattr(host, "_reserve_here", reserve)
        task = asyncio.create_task(host.admit("sb", "token", {"CPU": 0.5}, 5))
        await asyncio.wait_for(pending.wait(), timeout=2)
        assert not task.done() and not host._sandboxes
        release.set()
        assert await task == {"ok": True}
        assert not host._sandboxes
        assert host._slabs[0].used == {"CPU": 0.5}
        await host.abort("sb", "wrong")
        assert host._slabs[0].used == {"CPU": 0.5}
        await host.abort("sb", "token")
        assert host._slabs[0].used == {"CPU": 0.0}
        late = await host.add("sb", {}, {}, "token")
        assert late["error_code"] == "reservation_expired"

    asyncio.run(scenario())


@pytest.mark.parametrize("gave_up", ["budget", "abort"])
def test_an_admit_whose_caller_gave_up_takes_no_share(monkeypatch, gave_up):
    """A caller stops waiting for a probe after its budget, or says so with
    an abort that arrives while the slab is placed. A share taken after
    either would be held, with its slab, for nobody."""

    async def scenario():
        host = _slab_host(monkeypatch, free=4.0)
        placing = asyncio.Event()
        placed = asyncio.Event()

        async def reserve(shape, timeout):
            placing.set()
            await placed.wait()
            return "pg", None

        monkeypatch.setattr(host, "_reserve_here", reserve)
        budget = 0.01 if gave_up == "budget" else 60
        task = asyncio.create_task(host.admit("sb", "ticket", {"CPU": 0.5}, budget))
        await asyncio.wait_for(placing.wait(), timeout=2)
        if gave_up == "abort":
            await host.abort("sb", "ticket")
        else:
            await asyncio.sleep(0.05)
        placed.set()
        result = await task
        assert result["error_code"] == "full"
        assert host._slabs[0].used == {"CPU": 0.0}
        assert not host._tickets and not host._pending and not host._aborted
        # The slab is there for the next caller, whom an abort of some
        # other ticket doesn't stop.
        await host.abort("sb-2", "other")
        assert await host.admit("sb-2", "ticket", {"CPU": 0.5}, 60) == {"ok": True}
        assert host._slabs[0].used == {"CPU": 0.5}

    asyncio.run(scenario())


def test_an_abort_with_nothing_to_cancel_is_forgotten(monkeypatch):
    monkeypatch.setattr(node_host, "_CLAIM_SECONDS", 0.01)

    async def scenario():
        host = _host()
        await host.abort("sb", "ticket")
        assert host._aborted == {"sb": "ticket"}
        await asyncio.sleep(0.05)
        return host._aborted

    assert asyncio.run(scenario()) == {}


def test_busy_cluster_never_admits_without_a_reservation(monkeypatch):
    # No "full" answer expires while the test runs.
    monkeypatch.setattr(node_host, "_FULL_SECONDS", 3600.0)
    monkeypatch.setattr(node_host, "_FULL_MAX_SECONDS", 3600.0)

    async def scenario():
        host = _slab_host(monkeypatch, free=8.0)
        attempts = []

        async def unavailable(shape, timeout):
            attempts.append(shape)
            return None, "timeout"

        monkeypatch.setattr(host, "_reserve_here", unavailable)
        for i in range(3):
            result = await host.admit(f"sb-{i}", "ticket", {"CPU": 0.5}, 5)
            assert result["error_code"] == "full"
        assert not host._sandboxes and not host._tickets and not host._slabs
        # One group was tried; the admits after it were refused at once.
        assert attempts == [{"CPU": 4.0}]
        assert host.asked == [1]

    asyncio.run(scenario())


def test_a_refused_demand_does_not_refuse_a_smaller_one(monkeypatch):
    """After a growth fails, only demands at least as large are told "full"
    without another try: one oversized request doesn't close the node."""
    monkeypatch.setattr(node_host, "_FULL_SECONDS", 3600.0)
    monkeypatch.setattr(node_host, "_FULL_MAX_SECONDS", 3600.0)

    async def scenario():
        host = _slab_host(monkeypatch, free=4.0)
        large = await host.admit("sb-large", "ticket", {"CPU": 8.0}, 5)
        assert large["error_code"] == "full" and host.asked == [1]
        assert await host.admit("sb-small", "ticket", {"CPU": 0.25}, 5) == {"ok": True}
        assert host.reserved == [4.0] and host.asked == [1, 1]
        for demand in (8.0, 16.0):
            again = await host.admit("sb-again", "ticket", {"CPU": demand}, 5)
            assert again["error_code"] == "full"
        return host.asked

    assert asyncio.run(scenario()) == [1, 1]


def test_failed_growths_in_a_row_are_retried_ever_less_often(monkeypatch):
    """A node that stays full, or a group Ray keeps placing elsewhere, costs
    a look at the node (and a group created and removed) per try, so each
    failure doubles the time until the next one, and a success resets it."""
    monkeypatch.setattr(node_host, "_FULL_MAX_SECONDS", 8.0)

    async def scenario():
        host = _slab_host(monkeypatch, free=4.0)
        loop = asyncio.get_running_loop()
        placed = []

        async def reserve(shape, timeout):
            return (placed.pop(), None) if placed else (None, "timeout")

        monkeypatch.setattr(host, "_reserve_here", reserve)
        waits = []
        for i in range(5):
            result = await host.admit(f"sb-{i}", "ticket", {"CPU": 0.5}, 5)
            assert result["error_code"] == "full"
            waits.append(round(host._full_until - loop.time()))
            host._full_until = 0.0  # as if that time had passed
        placed.append("pg")
        assert await host.admit("sb", "ticket", {"CPU": 4.0}, 5) == {"ok": True}
        again = await host.admit("sb-next", "ticket", {"CPU": 0.5}, 5)
        assert again["error_code"] == "full"
        waits.append(round(host._full_until - loop.time()))
        return waits

    assert asyncio.run(scenario()) == [1, 2, 4, 8, 8, 1]


@pytest.mark.parametrize(
    "placed_on, kept", [("node", True), ("another", False), (None, False)]
)
def test_a_slab_ray_places_elsewhere_or_not_in_time_is_removed(
    monkeypatch, placed_on, kept
):
    """The host's node is only a slab's preferred one. A group Ray put on
    another node, or didn't place in time, is removed, not shared out."""
    monkeypatch.setattr(node_host, "_SLAB_PLACEMENT_SECONDS", 0.05)
    group = _Group(placed_on)
    removed = _placements(monkeypatch, group)
    requests = []
    monkeypatch.setattr(
        importlib.import_module("ray.util.placement_group"),
        "placement_group",
        lambda *args, **kwargs: requests.append((args, kwargs)) or group,
    )

    async def scenario():
        host = _host()
        return await host._grow_one({"CPU": 4.0}), host._slabs

    slab, slabs = asyncio.run(scenario())
    assert requests == [
        (([{"CPU": 4.0}],), {"strategy": "STRICT_PACK", "_soft_target_node_id": "node"})
    ]
    assert (slab is not None) == kept
    assert slabs == ([slab] if kept else [])
    assert removed == ([] if kept else [group])


def test_slabs_on_real_placement_groups(monkeypatch):
    """Grow, share and release against Ray itself: a slab is cut to what the
    node has left beside a group the host knows nothing of, sandboxes share
    it, and the node has its CPUs back once the last one goes."""
    import ray
    from ray.util.placement_group import placement_group, remove_placement_group

    monkeypatch.setattr(node_host, "_SLAB_IDLE_SECONDS", 0.1)

    def free_cpus():
        node = ray.get_runtime_context().get_node_id()
        return ray._private.state.available_resources_per_node()[node].get("CPU", 0)

    async def scenario():
        host = SandboxNodeHost(_Sandbox, slab={"CPU": 4.0})
        host._executor_set = True
        assert await host.admit("sb-1", "t1", {"CPU": 0.5}, 30) == {"ok": True}
        assert await host.admit("sb-2", "t2", {"CPU": 0.5}, 30) == {"ok": True}
        assert [slab.capacity for slab in host._slabs] == [{"CPU": 3.0}]
        assert sorted(host._slabs[0].sandboxes) == ["sb-1", "sb-2"]
        assert free_cpus() == 0
        # Nothing is left on the node, so a slab for this one has no room.
        full = await host.admit("sb-3", "t3", {"CPU": 2.5}, 30)
        assert full["error_code"] == "full" and len(host._slabs) == 1
        await host.abort("sb-1", "t1")
        await host.abort("sb-2", "t2")
        for _ in range(100):
            if not host._slabs and free_cpus() == 3:
                break
            await asyncio.sleep(0.1)
        return host._slabs, free_cpus()

    ray.init(num_cpus=4, include_dashboard=False)
    try:
        other = placement_group([{"CPU": 1}])
        ray.get(other.ready(), timeout=30)
        assert asyncio.run(scenario()) == ([], 3)
        remove_placement_group(other)
    finally:
        ray.shutdown()


class _FakeHost:
    """A node host handle whose methods run a function in place of the actor."""

    def __init__(self, node_id, **methods):
        self._actor_id = SimpleNamespace(hex=lambda: node_id)
        self.calls = []
        for name, fn in methods.items():
            setattr(self, name, SimpleNamespace(remote=self._remote(name, fn)))

    def _remote(self, name, fn):
        def remote(*args, **kwargs):
            self.calls.append(name)

            async def run():
                return fn(*args, **kwargs)

            return run()

        return remote


def _node_resolver(monkeypatch, nodes, **settings):
    """A node-mode resolver over fake nodes, with no Ray behind it."""
    import ray

    resolver = RayActorHandleResolver(SandboxAPISettings(host_mode="node", **settings))
    monkeypatch.setattr(
        ray,
        "nodes",
        lambda: [
            {"NodeID": n, "Alive": True, "Resources": {"CPU": 8.0}} for n in nodes
        ],
    )
    return resolver


def test_another_replica_can_find_a_host_on_a_memory_only_node(monkeypatch):
    import ray

    cpu, memory, dead = ("a" * 56, "b" * 56, "c" * 56)
    resolver = _node_resolver(monkeypatch, [], default_actor_num_cpus=0)
    monkeypatch.setattr(
        ray,
        "nodes",
        lambda: [
            {"NodeID": cpu, "Alive": True, "Resources": {"CPU": 1}},
            {"NodeID": memory, "Alive": True, "Resources": {"memory": 1024}},
            {"NodeID": dead, "Alive": False, "Resources": {"CPU": 1}},
        ],
    )
    resolver._node_hosts[memory] = ("memory-host", object())
    assert resolver._cpu_nodes(refresh=True) == (cpu,)
    assert dead[:10] not in resolver._node_prefixes
    assert resolver.get(_hosted_sandbox_id(memory)).host_name == "memory-host"


def test_unknown_prefix_lookups_list_the_nodes_at_most_once_a_second(monkeypatch):
    """Each lookup of an id whose node the last listing lacks lists the
    nodes again, but listings start at most once a second."""
    nodes = ["a" * 56]
    resolver = _node_resolver(monkeypatch, nodes)
    slept = []
    monkeypatch.setattr(
        resolver_module,
        "time",
        SimpleNamespace(monotonic=time.monotonic, sleep=slept.append),
    )
    prefix = "b" * 10
    assert resolver._nodes_for_prefix(prefix) == ()
    nodes.append("b" * 56)
    assert resolver._nodes_for_prefix(prefix) == (nodes[1],)
    assert slept[0] == 0.0 and slept[1] > 0.5


def test_a_lookup_waits_for_a_listing_that_started_after_it(monkeypatch):
    """Two replicas while the cluster grows: replica A put a sandbox on a node
    that joined after replica B last listed the nodes. A lookup of it on B,
    while B lists the nodes for another lookup, waits for that listing and
    lists again, since the first started before the node joined: it finds
    the sandbox rather than answer that it doesn't exist."""
    import ray

    old, new = "a" * 56, "b" * 56
    nodes = [old]
    resolver = _node_resolver(monkeypatch, nodes)
    monkeypatch.setattr(resolver_module, "_MIN_LISTING_SECONDS", 0.0)
    resolver._cpu_nodes(refresh=True)
    listing, release = threading.Event(), threading.Event()
    listed = []

    def slow_nodes():
        snapshot = list(nodes)
        listed.append(snapshot)
        if len(listed) == 1:
            listing.set()
            release.wait(5)
        return [
            {"NodeID": n, "Alive": True, "Resources": {"CPU": 8.0}} for n in snapshot
        ]

    monkeypatch.setattr(ray, "nodes", slow_nodes)
    monkeypatch.setattr(
        ray, "get_actor", lambda name, namespace=None: SimpleNamespace(name=name)
    )
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        other = pool.submit(resolver.get, _hosted_sandbox_id("c" * 56))
        assert listing.wait(5)
        nodes.append(new)
        sandbox_id = _hosted_sandbox_id(new)
        lookup = pool.submit(resolver.get, sandbox_id)
        release.set()
        handle = lookup.result(5)
        assert other.result(5) is None
    assert handle.host_name == NODE_HOST_PREFIX + new
    assert listed[0] == [old] and listed[-1] == [old, new]


def test_a_host_this_replica_starts_resolves_its_ids_from_memory(monkeypatch):
    """The node a probe picked may have joined after the last listing; ids
    on it resolve without listing the nodes once its host is known."""
    import ray

    node = "a" * 56
    resolver = _node_resolver(monkeypatch, [])
    host = SimpleNamespace(
        configure=SimpleNamespace(remote=lambda *config, **settings: None)
    )
    resolver._node_host_actor_class = SimpleNamespace(
        options=lambda **options: SimpleNamespace(remote=lambda *ctor: host)
    )

    def unexpected():
        raise AssertionError("listed the nodes")

    monkeypatch.setattr(ray, "nodes", unexpected)
    resolver._node_host(node)
    handle = resolver.cached(_hosted_sandbox_id(node))
    assert handle.host is host


def test_hosted_ids_have_65_random_bits_in_the_sdks_id_shape():
    """Every id on a node shares the node's prefix, so the random rest is
    what keeps one client from guessing another's sandbox: 11 base62
    characters, which the client SDK accepts in a sandbox id."""
    ids = {_hosted_sandbox_id("a" * 56) for _ in range(200)}
    assert len(ids) == 200
    assert all(_HOSTED_ID.fullmatch(each) and len(each) == 25 for each in ids)
    assert any(set(each[14:]) - set("0123456789abcdef") for each in ids)


def test_hosted_ids_resolve_without_scanning_the_nodes(monkeypatch):
    """A hosted sandbox id names its node by a prefix, which an index maps
    to the node; a prefix two nodes share is left to a lookup that asks."""
    nodes = ["aaaaaaaaaa" + "1" * 46, "bbbbbbbbbb" + "2" * 46, "bbbbbbbbbb" + "3" * 46]
    resolver = _node_resolver(monkeypatch, nodes)
    resolver._cpu_nodes(refresh=True)
    resolver._node_hosts[nodes[0]] = ("host-a", object())
    sandbox_id = _hosted_sandbox_id(nodes[0])
    handle = resolver.cached(sandbox_id)
    assert handle.host_name == "host-a" and handle.sandbox_id == sandbox_id
    assert resolver.cached(_hosted_sandbox_id(nodes[1])) is None
    assert resolver._nodes_for_prefix("bbbbbbbbbb") == tuple(nodes[1:])
    assert resolver._nodes_for_prefix("aaaaaaaaaa") == (nodes[0],)


def test_lookups_of_ids_nobody_created_are_not_cached(monkeypatch):
    """Any well-formed id on a known node resolves, and junk ids must not
    push the handles of real sandboxes out of the cache."""
    node = "a" * 56
    resolver = _node_resolver(monkeypatch, [node])
    resolver._cpu_nodes(refresh=True)
    resolver._node_hosts[node] = ("host-a", object())
    assert resolver.cached(_hosted_sandbox_id(node)).host_name == "host-a"
    assert resolver.get(_hosted_sandbox_id(node)).host_name == "host-a"
    assert not resolver._handles


def test_kill_removes_a_hosted_sandbox_from_the_hosts_live_actor(monkeypatch):
    """A host that exited and started again under its name is a new actor.
    A kill through a handle made before that reaches the new one, as every
    other call on the sandbox does."""
    import ray

    node = "a" * 56
    resolver = _node_resolver(monkeypatch, [node])
    removed = []

    def host(actor_id):
        return SimpleNamespace(
            _actor_id=SimpleNamespace(hex=lambda: actor_id),
            remove=SimpleNamespace(
                remote=lambda sandbox_id: removed.append((actor_id, sandbox_id))
            ),
        )

    old, new = host("old"), host("new")
    resolver._node_hosts[node] = (NODE_HOST_PREFIX + node, old)
    monkeypatch.setattr(ray, "get_actor", lambda name, namespace=None: new)
    sandbox_id = _hosted_sandbox_id(node)
    resolver.kill(HostedSandboxHandle(old, NODE_HOST_PREFIX + node, sandbox_id))
    assert removed == [("new", sandbox_id)]
    assert resolver._node_hosts[node][1] is new


def test_a_sandbox_on_a_node_that_shares_its_id_prefix_is_still_found(monkeypatch):
    """A sandbox id holds only the start of its node's id. When two alive
    nodes share it, the sandbox is on the one whose host lists it, and a
    sandbox that neither holds reads as it does on any host."""
    import ray

    nodes = ["bbbbbbbbbb" + "2" * 46, "bbbbbbbbbb" + "3" * 46]
    resolver = _node_resolver(monkeypatch, nodes)
    resolver._cpu_nodes(refresh=True)
    on_second = _hosted_sandbox_id(nodes[1])
    held = {"host-2": ["sb-other"], "host-3": [on_second]}
    for node_id, host_name in zip(nodes, held):
        resolver._node_hosts[node_id] = (
            host_name,
            SimpleNamespace(sandbox_ids=SimpleNamespace(remote=lambda h=host_name: h)),
        )
    asked = []
    monkeypatch.setattr(
        ray, "get", lambda ref, timeout=None: asked.append(ref) or held[ref]
    )
    handle = resolver.get(on_second)
    assert handle.host_name == "host-3" and handle.sandbox_id == on_second
    assert asked == ["host-2", "host-3"]
    # Found once, the handle is cached: no host is asked again.
    assert resolver.get(on_second) is handle and len(asked) == 2
    # A sandbox that neither host holds gets the first host's answer.
    gone = _hosted_sandbox_id(nodes[0])
    assert resolver.get(gone).host_name == "host-2"
    # A host that doesn't answer is passed over.
    resolver.forget(on_second)

    def flaky(ref, timeout=None):
        if ref == "host-2":
            raise TimeoutError("the host is stuck")
        return held[ref]

    monkeypatch.setattr(ray, "get", flaky)
    assert resolver.get(on_second).host_name == "host-3"


def test_admit_skips_full_hosts_and_stops_after_its_probes(monkeypatch):
    """A host that answers "full" isn't asked again for a moment, and one
    create asks a bounded number of hosts, so a create on a nearly full
    cluster doesn't ask every host in turn."""
    monkeypatch.setattr(resolver_module, "_MAX_ADMIT_PROBES", 3)
    # No host is asked again while the test runs.
    monkeypatch.setattr(resolver_module, "_FULL_HOST_SECONDS", 3600.0)
    nodes = [f"{i:010d}" + "0" * 46 for i in range(8)]
    resolver = _node_resolver(monkeypatch, nodes)
    full = {"error_code": "full", "message": "full"}
    hosts = {}
    for i, node in enumerate(nodes):
        answer = {"ok": True} if i == 7 else full
        hosts[node] = _FakeHost(
            node, admit=lambda *a, _answer=answer: _answer, add=lambda *a: {"ok": True}
        )
        resolver._node_hosts[node] = (f"host-{i}", hosts[node])
    ctor = {"spec": {"image": "img"}, "settings": {}}

    async def scenario():
        resolver._cpu_nodes(refresh=True)
        results = []
        for _ in range(4):
            results.append(await resolver._admit({"CPU": 0.25}, ctor))
        return results

    results = asyncio.run(scenario())
    asked = sorted(i for i, node in enumerate(nodes) if hosts[node].calls)
    # Two creates stop at their probe limit and remember the full hosts, so
    # the third asks only hosts nobody asked yet and reaches the one with
    # room: nine calls, where asking every host in turn would take 22.
    assert [r is not None for r in results] == [False, False, True, True]
    assert sum(h.calls.count("admit") for h in hosts.values()) == 3 + 3 + 2 + 1
    assert asked == list(range(8))


def test_a_full_host_is_still_asked_for_a_smaller_demand(monkeypatch):
    """A host that refused a large sandbox is skipped for ones at least as
    large, not for a small one it may well have room for."""
    monkeypatch.setattr(resolver_module, "_FULL_HOST_SECONDS", 3600.0)
    node = "a" * 56
    resolver = _node_resolver(monkeypatch, [node])
    asked = []

    def admit(name, ticket, demand, budget):
        asked.append(demand["CPU"])
        assert 0 < budget <= resolver_module._ADMIT_TIMEOUT_SECONDS
        return {"ok": True} if demand["CPU"] < 4 else {"error_code": "full"}

    host = _FakeHost(node, admit=admit, add=lambda *a: {"ok": True})
    resolver._node_hosts[node] = ("host", host)
    ctor = {"spec": {}, "settings": {}}

    async def scenario():
        resolver._cpu_nodes(refresh=True)
        return [
            await resolver._admit({"CPU": cpus}, ctor) is not None
            for cpus in (8.0, 0.25, 8.0, 16.0, 4.0, 4.0)
        ]

    assert asyncio.run(scenario()) == [False, True, False, False, False, False]
    # The 8 and 16 CPUs after the refusal of 8, and the second 4, never ask.
    assert asked == [8.0, 0.25, 4.0]


def test_failed_node_refresh_is_reported_without_losing_cached_nodes(host_log):
    resolver = RayActorHandleResolver(SandboxAPISettings(host_mode="node"))
    resolver._nodes = ("cached",)
    resolver._nodes_at = float("-inf")

    def failed_refresh():
        raise RuntimeError("node list unavailable")

    async def scenario():
        resolver._cpu_nodes = failed_refresh
        assert await resolver._nodes_for_admit() == ("cached",)
        await asyncio.wait({resolver._refresh_task})
        resolver._cpu_nodes = lambda: ("new",)
        assert await resolver._nodes_for_admit() == ("cached",)
        assert await resolver._refresh_task == ("new",)

    asyncio.run(scenario())
    assert any(
        record.name == resolver_module.__name__
        and "node list unavailable" in record.getMessage()
        for record in host_log.records
    )
    assert "never retrieved" not in host_log.text


def test_cancelled_probe_does_not_override_a_successful_admission(monkeypatch):
    monkeypatch.setattr(resolver_module, "_FULL_HOST_SECONDS", 0)
    resolver = RayActorHandleResolver(SandboxAPISettings(host_mode="node"))

    async def scenario():
        probe = asyncio.get_running_loop().create_future()
        admitted = object()

        async def admit(bundle, ctor, every_host=False):
            if every_host:
                probe.cancel()
                return admitted
            return None

        resolver._admit = admit
        resolver._select_node = lambda bundle: probe
        assert await resolver._admit_or_select({"CPU": 1}, {}) is admitted

    asyncio.run(scenario())


def test_a_probe_the_resolver_gives_up_on_holds_no_share(monkeypatch):
    """Giving up on a probe doesn't stop the call behind it. The resolver
    aborts the ticket, so the host takes no share for a sandbox that is
    started elsewhere, however late the call gets to run."""

    async def scenario():
        nodes = ["a" * 56, "b" * 56]
        resolver = _node_resolver(monkeypatch, nodes)
        resolver._cpu_nodes(refresh=True)
        monkeypatch.setattr(resolver_module, "_ADMIT_TIMEOUT_SECONDS", 0.05)
        late = _host()
        late._add_slab("pg", {"CPU": 1})
        release = asyncio.Event()
        answers = []
        aborts = []

        async def slow(*args):
            # The host is still starting: the call waits to run.
            await release.wait()
            answers.append(await late.admit(*args))

        def submitted(*args):
            # A real actor call can finish after the local wait times out.
            return asyncio.shield(asyncio.create_task(slow(*args)))

        def abort(*args):
            aborts.append(asyncio.create_task(late.abort(*args)))

        first = SimpleNamespace(
            admit=SimpleNamespace(remote=submitted),
            abort=SimpleNamespace(remote=abort),
        )
        second = _FakeHost(
            nodes[1], admit=lambda *a: {"ok": True}, add=lambda *a: {"ok": True}
        )
        resolver._node_hosts = {
            nodes[0]: ("first", first),
            nodes[1]: ("second", second),
        }
        result = await resolver._admit({"CPU": 0.5}, {"spec": {}, "settings": {}})
        assert result.host is second
        assert second.calls == ["admit", "add"]
        await asyncio.gather(*aborts)
        release.set()
        while not answers:
            await asyncio.sleep(0.01)
        assert answers[0]["error_code"] == "full"
        assert late._slabs[0].used == {"CPU": 0.0}
        assert not late._sandboxes and not late._tickets and not late._pending

    asyncio.run(scenario())


def _slab_cluster(monkeypatch, room, **settings):
    """A resolver over five node hosts, of which those in ``room`` have room."""
    nodes = [f"{i:010d}" + "0" * 46 for i in range(5)]
    resolver = _node_resolver(monkeypatch, nodes, reservation_slab_cpus=4, **settings)
    hosts = []
    for i, node in enumerate(nodes):
        answer = {"ok": True} if i in room else {"error_code": "full"}
        hosts.append(
            _FakeHost(
                node,
                admit=lambda *a, _answer=answer: _answer,
                reserve=lambda *a: {"ok": True},
                add=lambda *a: {"ok": True},
            )
        )
        resolver._node_hosts[node] = (f"host-{i}", hosts[i])
    resolver._cpu_nodes(refresh=True)
    return resolver, nodes, hosts


def test_a_create_asks_the_remaining_hosts_while_ray_has_no_room(monkeypatch):
    """When every CPU is in some host's slab, Ray can't place a group for
    the sandbox alone. The create doesn't wait for that: it asks the hosts
    its first probes didn't reach, one of which has room."""
    monkeypatch.setattr(resolver_module, "_FULL_HOST_SECONDS", 0.05)
    cancelled = []

    async def no_room(bundle):
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.append(bundle)

    async def scenario():
        resolver, nodes, hosts = _slab_cluster(
            monkeypatch, room={4}, scheduling_grace_seconds=5
        )
        monkeypatch.setattr(resolver, "_select_node", no_room)
        handle = await resolver.acreate(
            "sb", {"num_cpus": 0.25}, {"spec": {}, "settings": {}}, False
        )
        await asyncio.sleep(0)
        return handle, hosts

    handle, hosts = asyncio.run(scenario())
    assert handle.host is hosts[4] and hosts[4].calls == ["admit", "add"]
    assert all("reserve" not in host.calls for host in hosts)
    assert cancelled == [{"CPU": 0.25}]


def test_a_create_no_slab_has_room_for_gets_its_own_group(monkeypatch):
    async def scenario():
        resolver, nodes, hosts = _slab_cluster(monkeypatch, room=())

        async def select(bundle):
            return nodes[2]

        monkeypatch.setattr(resolver, "_select_node", select)
        handle = await resolver.acreate(
            "sb", {"num_cpus": 0.25}, {"spec": {}, "settings": {}}, False
        )
        return handle, hosts

    handle, hosts = asyncio.run(scenario())
    assert handle.host is hosts[2]
    assert hosts[2].calls == ["admit", "reserve", "add"]
    assert sum(host.calls.count("admit") for host in hosts) == 4


def test_prestart_starts_every_host_before_waiting_for_any(monkeypatch):
    import ray

    nodes = [f"{i:010d}" + "0" * 46 for i in range(5)]
    resolver = _node_resolver(monkeypatch, nodes)
    order = []

    def node_host(node_id):
        order.append(("start", node_id))
        return (
            "host",
            SimpleNamespace(sandbox_ids=SimpleNamespace(remote=lambda: node_id)),
        )

    def wait(refs, num_returns, timeout):
        order.append(("wait", len(refs)))
        return refs, []

    monkeypatch.setattr(resolver, "_node_host", node_host)
    monkeypatch.setattr(ray, "wait", wait)
    monkeypatch.setattr(ray, "get", lambda ref, timeout=None: [])
    assert resolver.prestart() == 5
    assert order[:5] == [("start", n) for n in nodes]
    assert order[5] == ("wait", 5)


@pytest.fixture
def host_log(caplog, monkeypatch):
    """Ray can stop log propagation before records reach pytest's root handler."""
    loggers = (node_host.logger, resolver_module.logger)
    for logger in loggers:
        monkeypatch.setattr(logger, "propagate", False)
        logger.addHandler(caplog.handler)
        caplog.set_level("WARNING", logger=logger.name)
    try:
        yield caplog
    finally:
        for logger in loggers:
            logger.removeHandler(caplog.handler)


def test_background_task_errors_are_logged_and_cancellation_is_quiet(host_log):
    async def fail():
        raise RuntimeError("boot failed")

    async def scenario():
        host = _host()
        host._spawn(fail())
        host._spawn(asyncio.sleep(0))
        await asyncio.sleep(0)
        for task in host._background:
            task.cancel()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not host._background

    asyncio.run(scenario())
    errors = [r for r in host_log.records if r.name == node_host.__name__]
    assert len(errors) == 1
    assert str(errors[0].exc_info[1]) == "boot failed"


def test_background_tasks_are_held_until_done():
    async def scenario():
        host = _host()
        release = asyncio.Event()
        host._spawn(release.wait())
        assert len(host._background) == 1
        release.set()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        return len(host._background)

    assert asyncio.run(scenario()) == 0


def test_list_names_skips_a_failing_host(monkeypatch):
    import ray
    import ray.util

    resolver = RayActorHandleResolver(SandboxAPISettings(host_mode="node"))
    namespace = resolver._settings.namespace
    monkeypatch.setattr(
        ray.util,
        "list_named_actors",
        lambda all_namespaces: [
            {"namespace": namespace, "name": NODE_HOST_PREFIX + "a"},
            {"namespace": namespace, "name": NODE_HOST_PREFIX + "b"},
            {"namespace": namespace, "name": "sb-named"},
        ],
    )

    class Host:
        def __init__(self, name):
            self.sandbox_ids = SimpleNamespace(remote=lambda: name)

    monkeypatch.setattr(ray, "get_actor", lambda name, namespace: Host(name))
    monkeypatch.setattr(ray, "wait", lambda refs, num_returns, timeout: (refs, []))

    def get(ref):
        if ref.endswith("b"):
            raise RuntimeError("host b died")
        return ["sb-on-a"]

    monkeypatch.setattr(ray, "get", get)
    assert sorted(resolver.list_names()) == ["sb-named", "sb-on-a"]


def test_unclaimed_reservation_expires_and_rejects_late_add(monkeypatch):
    async def scenario():
        host = _host()
        released = asyncio.Event()

        async def reserve(shape, timeout):
            return "pg", None

        async def remove(group, what):
            assert group == "pg"
            released.set()

        monkeypatch.setattr(host, "_reserve_here", reserve)
        monkeypatch.setattr(host, "_remove_group", remove)
        monkeypatch.setattr(node_host, "_CLAIM_SECONDS", 0.01)
        assert await host.reserve("sb", "a", {"CPU": 1}, 1) == {"ok": True}
        with pytest.raises(ValueError, match="different reservation"):
            await host.reserve("sb", "b", {"CPU": 1}, 1)
        await asyncio.wait_for(released.wait(), timeout=2)
        late = await host.add("sb", {}, {}, "a")
        assert late["error_code"] == "reservation_expired"
        assert not host._sandboxes and not host._reservations and not host._tickets

    asyncio.run(scenario())


class _Group:
    """A placement group that Ray places on ``node`` after ``delay`` seconds,
    or never if ``node`` is None."""

    def __init__(self, node, delay=0.0):
        self.node = node
        self.delay = delay

    async def ready(self):
        if self.node is None:
            await asyncio.Event().wait()
        await asyncio.sleep(self.delay)
        return self


def _placements(monkeypatch, *groups):
    """Ray creates ``groups`` in turn; returns the list of removed groups."""
    # ray.util names the function of the same name over this module.
    placement = importlib.import_module("ray.util.placement_group")
    created = list(groups)
    removed = []
    monkeypatch.setattr(
        placement, "placement_group", lambda *args, **kwargs: created.pop(0)
    )
    monkeypatch.setattr(
        placement,
        "placement_group_table",
        lambda group: {"bundles_to_node_id": {0: group.node}},
    )
    monkeypatch.setattr(placement, "remove_placement_group", removed.append)
    return removed


def test_missing_placement_information_releases_the_group(monkeypatch):
    group = _Group("node")
    removed = _placements(monkeypatch, group)
    placement = importlib.import_module("ray.util.placement_group")
    monkeypatch.setattr(placement, "placement_group_table", lambda group: {})
    host = _host()
    host._node_id = "node"
    assert asyncio.run(host._reserve_here({"CPU": 1}, 1)) == (None, "misplaced")
    assert removed == [group]


def test_probe_takes_integer_memory_and_preserves_the_bundle():
    resolver = RayActorHandleResolver(SandboxAPISettings(host_mode="node"))
    options = {}

    def probe(**kwargs):
        options.update(kwargs)
        return SimpleNamespace(remote=lambda: asyncio.sleep(0, result="node"))

    resolver._probe_task = SimpleNamespace(options=probe)
    bundle = {"memory": 1024.0, "CPU": 0.5, "custom": 1.0}
    assert asyncio.run(resolver._select_node(bundle)) == "node"
    assert type(options["memory"]) is int and options["memory"] == 1024
    assert options["num_cpus"] == 0.5
    assert options["resources"] == {"custom": 1.0}
    assert bundle == {"memory": 1024.0, "CPU": 0.5, "custom": 1.0}


def test_reserve_tells_a_misplaced_reservation_from_a_timed_out_one(monkeypatch):
    """Ray puts a group that doesn't fit on the host's node on another node,
    which had room, or leaves it pending; either is removed. A placement
    that takes a fraction of a second is waited for."""
    here, elsewhere, pending = _Group("node", delay=0.2), _Group("other"), _Group(None)
    removed = _placements(monkeypatch, here, elsewhere, pending)

    async def scenario():
        host = _host()
        host._node_id = "node"
        replies = [
            await host.reserve(f"sb-{i}", "ticket", {"CPU": 1}, 0.5) for i in range(3)
        ]
        return replies, dict(host._reservations)

    replies, reservations = asyncio.run(scenario())
    assert [reply.get("error_code") for reply in replies] == [
        None,
        "misplaced",
        "timeout",
    ]
    assert reservations == {"sb-0": here}
    assert removed == [elsewhere, pending]


def test_a_reservation_placed_on_another_node_probes_again(monkeypatch):
    """The probe's node is no reservation: when Ray puts the group elsewhere,
    the create probes again rather than report that no node has room."""
    nodes = ["a" * 56, "b" * 56]
    resolver = _node_resolver(monkeypatch, nodes)
    probed = []

    async def select_node(bundle):
        probed.append(nodes[len(probed)])
        return probed[-1]

    def node_host(node_id):
        async def reserve(name, ticket, bundle, timeout):
            if node_id == nodes[0]:
                return {"error_code": "misplaced", "message": "elsewhere"}
            return {"ok": True}

        async def add(*args):
            return {"ok": True}

        actor = SimpleNamespace(
            reserve=SimpleNamespace(remote=reserve), add=SimpleNamespace(remote=add)
        )
        return f"host-{node_id}", actor

    monkeypatch.setattr(resolver, "_select_node", select_node)
    monkeypatch.setattr(resolver, "_node_host", node_host)
    handle = asyncio.run(
        resolver.acreate("sb", {"num_cpus": 1}, {"spec": {}, "settings": {}}, False)
    )
    assert probed == nodes
    assert handle.host_name == f"host-{nodes[1]}"
    assert handle.sandbox_id.startswith(f"sb-{nodes[1][:10]}")


def test_a_host_ray_cannot_schedule_is_dropped_and_another_node_probed(monkeypatch):
    """A host pinned to a node that has died can never be scheduled. The
    create forgets it and probes again, which finds a live node."""
    from ray.exceptions import ActorUnschedulableError

    nodes = ["a" * 56, "b" * 56]
    resolver = _node_resolver(monkeypatch, nodes)
    probed = iter(nodes)

    async def select_node(bundle):
        return next(probed)

    async def unschedulable(*args):
        raise ActorUnschedulableError("its node has died")

    async def ok(*args):
        return {"ok": True}

    configure = SimpleNamespace(remote=lambda *config, **settings: None)
    hosts = {
        nodes[0]: SimpleNamespace(
            reserve=SimpleNamespace(remote=unschedulable),
            configure=configure,
            _actor_id=SimpleNamespace(hex=lambda: "dead"),
        ),
        nodes[1]: SimpleNamespace(
            reserve=SimpleNamespace(remote=ok),
            add=SimpleNamespace(remote=ok),
            configure=configure,
            _actor_id=SimpleNamespace(hex=lambda: "live"),
        ),
    }
    resolver._node_host_actor_class = SimpleNamespace(
        options=lambda **options: SimpleNamespace(
            remote=lambda *ctor: hosts[options["scheduling_strategy"].node_id]
        )
    )
    monkeypatch.setattr(resolver, "_select_node", select_node)
    handle = asyncio.run(
        resolver.acreate("sb", {"num_cpus": 1}, {"spec": {}, "settings": {}}, False)
    )
    assert handle.host is hosts[nodes[1]]
    assert list(resolver._node_hosts) == [nodes[1]]


def _watched(host):
    """Record whether ``host`` was idle each time its idle timer fired, and
    set the returned event, rather than kill an actor, when it exits."""
    fires = []
    exited = asyncio.Event()
    exit_if_idle = host._exit_if_idle

    def fire():
        fires.append(host._idle())
        exit_if_idle()

    host._exit_if_idle = fire
    host._exit = exited.set
    return fires, exited


def test_a_host_exits_after_holding_nothing_for_the_idle_period(monkeypatch):
    """A host keeps its node busy for the autoscaler, so it exits once it has
    held nothing for a while: not while a reserve waits for its placement
    group, nor between that reserve and its add, and only a whole idle
    period after it let its last sandbox go. Then it takes no reservation."""
    monkeypatch.setattr(node_host, "_IDLE_EXIT_SECONDS", 0.05)
    _placements(monkeypatch, _Group("node", delay=0.2))

    async def scenario():
        loop = asyncio.get_running_loop()
        host = _host()
        host._node_id = "node"
        host._remove_group = lambda *args: asyncio.sleep(0)
        fires, exited = _watched(host)
        reserved = await host.reserve("sb-1", "ticket", {"CPU": 1}, 1.0)
        while len(fires) < 6:
            await asyncio.sleep(0.01)
        held = exited.is_set()
        await host.abort("sb-1", "ticket")
        released = loop.time()
        await asyncio.wait_for(exited.wait(), timeout=5)
        idle_for = loop.time() - released
        late = await host.reserve("sb-2", "ticket", {}, 1.0)
        return reserved, fires, held, idle_for, late

    reserved, fires, held, idle_for, late = asyncio.run(scenario())
    assert reserved == {"ok": True}
    # While the group was placed, and once the reservation was held.
    assert fires[:6] == [False] * 6
    assert fires[-1] is True and not held
    assert idle_for >= 0.05
    assert late["error_code"] == "exiting"


@pytest.mark.parametrize("how", ["exiting", "died"])
def test_a_create_that_races_a_host_exit_goes_to_the_next_host(monkeypatch, how):
    """A create that reaches a host as it exits is placed on the host started
    after it, not failed: the exiting host refuses the reservation, or the
    call fails because the host is already gone."""
    from ray.exceptions import ActorDiedError

    node = "a" * 56
    resolver = _node_resolver(monkeypatch, [node])

    async def select_node(bundle):
        return node

    async def gone(*args):
        if how == "died":
            raise ActorDiedError()
        return {"error_code": "exiting", "message": "the node host is exiting"}

    async def ok(*args):
        return {"ok": True}

    configure = SimpleNamespace(remote=lambda *config, **settings: None)
    hosts = [
        SimpleNamespace(
            reserve=SimpleNamespace(remote=gone),
            configure=configure,
            _actor_id=SimpleNamespace(hex=lambda: "exiting"),
        ),
        SimpleNamespace(
            reserve=SimpleNamespace(remote=ok),
            add=SimpleNamespace(remote=ok),
            configure=configure,
            _actor_id=SimpleNamespace(hex=lambda: "next"),
        ),
    ]
    started = iter(hosts)
    resolver._node_host_actor_class = SimpleNamespace(
        options=lambda **options: SimpleNamespace(remote=lambda *ctor: next(started))
    )
    monkeypatch.setattr(resolver, "_select_node", select_node)
    handle = asyncio.run(
        resolver.acreate("sb", {"num_cpus": 1}, {"spec": {}, "settings": {}}, False)
    )
    assert handle.host is hosts[1]
    assert resolver._node_hosts[node][1] is hosts[1]


def test_a_host_stays_while_it_holds_a_slab_and_exits_after_the_last(monkeypatch):
    """A slab is capacity held for the host's next sandboxes, so the host
    doesn't exit while it grows one or keeps one, even an empty one, and
    exits only a whole idle period after it released the last."""
    monkeypatch.setattr(node_host, "_IDLE_EXIT_SECONDS", 0.05)
    monkeypatch.setattr(node_host, "_SLAB_IDLE_SECONDS", 0.2)

    async def scenario():
        loop = asyncio.get_running_loop()
        host = _slab_host(monkeypatch, free=4.0)
        fires, exited = _watched(host)
        exits, drops = [], []
        host._exit = lambda: exits.append(loop.time()) or exited.set()
        drop_slab = host._drop_slab

        def recorded_drop(slab):
            drops.append((loop.time(), exited.is_set()))
            drop_slab(slab)

        async def slow_reserve(shape, timeout):
            await asyncio.sleep(0.2)
            return "pg", None

        host._drop_slab = recorded_drop
        monkeypatch.setattr(host, "_reserve_here", slow_reserve)
        assert await host.admit("sb", "ticket", {"CPU": 0.5}, 5) == {"ok": True}
        await host.abort("sb", "ticket")
        await asyncio.wait_for(exited.wait(), timeout=5)
        return fires, drops, exits, host._slabs

    fires, drops, exits, slabs = asyncio.run(scenario())
    # While the slab was placed, and while it was kept with nobody in it.
    assert len(fires) >= 4 and not any(fires[:-1]) and fires[-1] is True
    [(dropped, exited_before)] = drops
    assert slabs == [] and not exited_before
    assert exits[0] - dropped >= 0.05


def test_an_admit_that_races_a_host_exit_goes_to_the_next_host(monkeypatch):
    """An exiting host refuses an admit as it refuses a reserve, so it never
    exits holding a share. The create asks the next host and forgets the
    exiting one, so the node's next create starts the node's next host."""
    nodes = ["a" * 56, "b" * 56]

    async def scenario():
        loop = asyncio.get_running_loop()
        resolver = _node_resolver(monkeypatch, nodes)
        resolver._cpu_nodes(refresh=True)
        exiting = _slab_host(monkeypatch, free=4.0)
        exiting._exiting = True
        live = _host()
        live._add_slab("pg", {"CPU": 4.0})
        actors = [FakeActor(exiting, loop), FakeActor(live, loop)]
        resolver._node_hosts = {
            node: (f"host-{i}", actor)
            for i, (node, actor) in enumerate(zip(nodes, actors))
        }
        handle = await resolver._admit({"CPU": 0.5}, {"spec": {}, "settings": {}})
        return handle, actors, exiting, live, resolver._node_hosts

    handle, actors, exiting, live, node_hosts = asyncio.run(scenario())
    assert handle.host is actors[1] and list(live._sandboxes) == [handle.sandbox_id]
    assert exiting.reserved == [] and not exiting._slabs and not exiting._tickets
    assert list(node_hosts) == [nodes[1]]


@pytest.mark.parametrize("registered", [False, True])
def test_a_create_cancelled_while_registering_cancels_only_its_ticket(
    monkeypatch, registered
):
    """A create that its deadline or its caller cancels while the host
    registers the sandbox aborts its reservation. The host's calls run on,
    as an actor's do: a registration that had landed is shut down, one that
    lands after the abort is refused, and another sandbox's reservation is
    kept."""
    node = "a" * 56

    async def scenario():
        host = _host()
        actor = FakeActor(host, asyncio.get_running_loop())
        resolver = _node_resolver(monkeypatch, [node])
        monkeypatch.setattr(resolver, "_node_host", lambda _: ("host", actor))
        assert await host.reserve("sb-other", "other", {}, 1.0) == {"ok": True}
        reached, aborted, go, done = (asyncio.Event() for _ in range(4))
        add, abort = host.add, host.abort
        late = []

        async def held_add(*request):
            if registered:
                await add(*request)
            reached.set()
            await go.wait()
            if not registered:
                late.append(await add(*request))
            done.set()

        async def recorded_abort(*request):
            await abort(*request)
            aborted.set()

        host.add, host.abort = held_add, recorded_abort
        create = asyncio.ensure_future(
            resolver.acreate("sb", {}, {"spec": {}, "settings": {}}, False)
        )
        await reached.wait()
        sandboxes = dict(host._sandboxes)
        create.cancel()
        with pytest.raises(asyncio.CancelledError):
            await create
        await asyncio.wait_for(aborted.wait(), timeout=5)
        go.set()
        await asyncio.wait_for(done.wait(), timeout=5)
        return host, sandboxes, late, resolver

    host, sandboxes, late, resolver = asyncio.run(scenario())
    if registered:
        (sandbox,) = sandboxes.values()
        assert sandbox.shut_down
        assert late == []
    else:
        assert sandboxes == {}
        assert [reply["error_code"] for reply in late] == ["reservation_expired"]
    assert not host._sandboxes and not resolver._handles
    assert list(host._tickets) == ["sb-other"]


@pytest.mark.skipif(
    not _sandbox_test_enabled(),
    reason="Starts a Ray cluster; runs when TEST_SANDBOX=1",
)
def test_a_hosted_sandboxs_reservation_goes_with_it_and_with_its_host():
    """On a real cluster, the placement group that reserves a hosted
    sandbox's resources is removed when the sandbox is, while its host
    lives on, and when the host dies, which Ray does for the group's owner."""
    import ray
    from ray._private.test_utils import wait_for_condition
    from ray.util.placement_group import placement_group_table

    def state(group_id):
        return placement_group_table()[group_id]["state"]

    def created():
        return {
            group_id
            for group_id, group in placement_group_table().items()
            if group["state"] == "CREATED"
        }

    ray.init(num_cpus=4)
    try:
        resolver = RayActorHandleResolver(SandboxAPISettings(host_mode="node"))
        resolver._sandbox_host_class = functools.partial(
            SandboxHost, runtime_factory=FakeSandboxRuntime
        )

        def create():
            before = created()
            handle = asyncio.run(
                resolver.acreate(
                    "", {"num_cpus": 1}, {"spec": {"image": "x"}, "settings": {}}, False
                )
            )
            (group_id,) = created() - before
            return handle, group_id

        removed, removed_group = create()
        kept, kept_group = create()
        resolver.kill(removed)
        wait_for_condition(lambda: state(removed_group) == "REMOVED")
        assert ray.get(kept.host.sandbox_ids.remote()) == [kept.sandbox_id]
        assert state(kept_group) == "CREATED"
        ray.kill(kept.host)
        wait_for_condition(lambda: state(kept_group) == "REMOVED")
    finally:
        ray.shutdown()


# The script in the "Retire node hosts" section of
# doc/source/core/sandboxes.md; keep the two the same.
_RETIRE_SCRIPT = """
import time

import ray
from ray.util import list_named_actors

NAMESPACE = "ray_sandbox_api"  # The facade's `namespace` setting.

ray.init(address="auto")
hosts = [
    ray.get_actor(actor["name"], namespace=NAMESPACE)
    for actor in list_named_actors(all_namespaces=True)
    if actor["namespace"] == NAMESPACE
    and actor["name"].startswith("sandbox-node-host-")
]
ray.get(
    [
        host.configure.remote(slab=None, warm_pool=[], warm_settings=None)
        for host in hosts
    ]
)
while hosts:
    busy = []
    snapshots = ray.get([host.sandbox_ids.remote() for host in hosts])
    for host, sandbox_ids in zip(hosts, snapshots):
        if sandbox_ids:
            busy.append(host)
        else:
            ray.kill(host)
    hosts = busy
    if hosts:
        print(f"{len(hosts)} node hosts still run sandboxes")
        time.sleep(30)
"""


class _InProcessActor:
    """An actor handle whose ``.remote`` calls return the method's coroutine."""

    def __init__(self, target) -> None:
        self.target = target

    def __getattr__(self, name):
        return SimpleNamespace(remote=getattr(self.target, name))


def test_the_documented_retire_script_empties_then_kills_each_host(monkeypatch):
    import ray
    import ray.util

    namespace = SandboxAPISettings().namespace
    assert 'NAMESPACE = "%s"' % namespace in _RETIRE_SCRIPT
    loop = asyncio.new_event_loop()

    async def gather(aws):
        return await asyncio.gather(*aws)

    pool = [{"spec": {"image": "python:3.12-slim", "network": "none"}, "size": 2}]
    hosts = {}
    for node in ("idle", "busy"):
        host = SandboxNodeHost(_Sandbox)
        host._executor_set = True
        loop.run_until_complete(host.configure(None, pool, None, host_channel=True))
        loop.run_until_complete(host._channel.start("127.0.0.1"))
        hosts[NODE_HOST_PREFIX + node] = host
    idle, busy = hosts.values()
    busy._sandboxes["sb-busy"] = _Sandbox()
    loop.run_until_complete(gather([*idle._background, *busy._background]))
    ready = [s for h in hosts.values() for p in h._warm.values() for s in p]
    assert len(ready) == 4

    # Only node hosts in the facade's namespace are retired.
    actors = [{"namespace": namespace, "name": name} for name in hosts] + [
        {"namespace": namespace, "name": "sb-0123456789"},
        {"namespace": "other", "name": NODE_HOST_PREFIX + "other"},
    ]
    killed, sleeps = [], []

    def get_actor(name, namespace):
        assert namespace == SandboxAPISettings().namespace
        return _InProcessActor(hosts[name])

    batches = []

    def get(refs):
        batches.append(len(refs) if isinstance(refs, list) else 0)
        if isinstance(refs, list):
            return loop.run_until_complete(gather(refs))
        return loop.run_until_complete(refs)

    async def end_busy_sandbox():
        busy._release("sb-busy")

    def sleep(seconds):
        sleeps.append(seconds)
        # Its sandbox ends while the script waits.
        loop.run_until_complete(end_busy_sandbox())

    monkeypatch.setattr(ray, "init", lambda **kwargs: None)
    monkeypatch.setattr(ray.util, "list_named_actors", lambda all_namespaces: actors)
    monkeypatch.setattr(ray, "get_actor", get_actor)
    monkeypatch.setattr(ray, "get", get)
    monkeypatch.setattr(ray, "kill", lambda handle: killed.append(handle.target))
    monkeypatch.setattr(time, "sleep", sleep)
    exec(compile(_RETIRE_SCRIPT, "retire_node_hosts", "exec"), {})

    # The idle host goes at once, the busy one once its sandbox has ended.
    assert killed == [idle, busy] and sleeps == [30]
    assert batches == [2, 2, 1]  # configure, poll both, poll the busy host
    loop.run_until_complete(asyncio.sleep(0))
    # The pools were emptied before the hosts were polled, and nothing refilled.
    assert all(s.shut_down for s in ready)
    assert not any(h._warm or h._warm_booting or h._background for h in killed)
    assert not any(h._channel_on or h._channel._server for h in killed)
    loop.close()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
