import asyncio
import collections
import inspect
import sys
import time
from types import SimpleNamespace

import pytest

from ray.experimental.sandbox.http import node_host, resolver as resolver_module
from ray.experimental.sandbox.http.host import SandboxHost
from ray.experimental.sandbox.http.host_channel import HostChannel, HostChannelError
from ray.experimental.sandbox.http.node_host import SandboxNodeHost, _Slab
from ray.experimental.sandbox.http.resolver import (
    NODE_HOST_PREFIX,
    RayActorHandleResolver,
    _hosted_sandbox_id,
)
from ray.experimental.sandbox.http.schemas import SandboxAPISettings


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

    class _OwnGroup(Exception):
        """The create went on to reserve a placement group of its own."""

    async def admit(demand, ctor):
        admitted.append(demand)
        return "hosted"

    async def select_node(bundle):
        raise _OwnGroup(bundle)

    monkeypatch.setattr(resolver, "_admit", admit)
    monkeypatch.setattr(resolver, "_select_node", select_node)
    create = resolver.acreate("sb", options, {}, get_if_exists=False)
    if shares:
        assert asyncio.run(create) == "hosted"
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
        self.alive = True

    def container_running(self) -> bool:
        return self.alive

    async def boot(self) -> None:
        self.booted = True
        _Sandbox.active += 1
        _Sandbox.peak = max(_Sandbox.peak, _Sandbox.active)
        await asyncio.sleep(0.02)
        _Sandbox.active -= 1

    async def _shutdown(self) -> None:
        self.shut_down = True


def _host() -> SandboxNodeHost:
    host = SandboxNodeHost(_Sandbox)
    host._executor_set = True
    host._node_id = "node"
    host._warm = {"key": collections.deque()}
    host._warm_booting = {"key": 0}
    return host


@pytest.mark.parametrize("busy,expected_peak", [(False, 4), (True, 1)])
def test_refill_boots_one_at_a_time_while_execs_are_busy(busy, expected_peak):
    async def scenario():
        host = _host()
        if busy:
            now = time.monotonic()
            host._exec_starts.extend([now] * (node_host._BUSY_EXECS_PER_SECOND + 1))
        _Sandbox.peak = 0
        host._warm_templates = {"key": ({}, 8)}
        host._warm_booting["key"] = 8
        await asyncio.gather(*(host._boot_warm("key", {}) for _ in range(8)))
        return _Sandbox.peak, len(host._warm["key"]), host._warm_booting["key"]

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
    own = {"adopt", "container_running", "finish", "to_dict"}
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
        self._status = "error"
        self._error = "image pull failed"


def test_a_failed_warm_boot_backs_off():
    """After a warm boot fails, refills boot no replacements until the retry
    interval has passed, rather than a full batch on every create."""

    async def scenario():
        host = _host()
        host._host_class = _FailingSandbox
        host._warm_templates = {"key": ({}, 2)}
        _FailingSandbox.boots = 0
        host._refill()
        await asyncio.gather(*host._background)
        failed_boots = _FailingSandbox.boots
        for _ in range(5):
            host._refill()
        await asyncio.sleep(0)
        during_backoff = _FailingSandbox.boots
        host._warm_failed_at["key"] -= node_host._WARM_RETRY_SECONDS
        host._refill()
        await asyncio.gather(*host._background)
        return failed_boots, during_backoff, _FailingSandbox.boots

    assert asyncio.run(scenario()) == (2, 2, 4)


def test_exec_starts_older_than_a_second_do_not_count():
    host = _host()
    now = time.monotonic()
    host._exec_starts.extend([now - 5] * 500 + [now] * 3)
    assert host._recent_exec_starts(now) == 3
    assert len(host._exec_starts) == 3
    assert not host._busy()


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
    assert host._reserve_floor == ({"CPU": 1.0} if reserved else {})


def test_a_cold_create_starts_filling_the_warm_pool():
    """A host whose pool is empty (its node joined after prestart, or its fill
    failed) starts filling it on the next create, though that create can't
    use the pool."""

    async def scenario():
        host = _host()
        host._sandboxes = {}
        host._reservations = {}
        host._executor_set = True
        host._warm_templates = {"key": ({}, 2)}
        await host.reserve("sb-cold", "ticket", {}, 1)
        await host.add("sb-cold", {"image": "img", "workdir": "/w"}, {}, "ticket")
        for _ in range(100):
            if len(host._warm["key"]) == 2:
                break
            await asyncio.sleep(0.01)
        return len(host._warm["key"])

    assert asyncio.run(scenario()) == 2


def test_idle_slabs_never_drop_below_the_warm_pool_floor():
    """Two idle timers that started while extra slabs were held: only the
    first drop happens, so the slabs stay at the warm pools' floor."""

    async def scenario():
        host = _host()
        removed = []

        async def remove_group(reservation, what):
            removed.append(reservation)

        host._remove_group = remove_group
        slabs = [_Slab(f"pg{i}", {"CPU": 10.0}) for i in range(4)]
        host._slabs = list(slabs)
        host._reserve_floor = {"CPU": 30.0}
        host._drop_slab(slabs[0])
        host._drop_slab(slabs[1])
        await asyncio.sleep(0)
        return removed, len(host._slabs)

    assert asyncio.run(scenario()) == (["pg0"], 3)


def test_pregrow_skips_what_admits_reserved_for_the_pool():
    """The pool's total waits beside the admits, so an admit that grows first
    reserves it too, and the pool then grows nothing more."""

    async def scenario():
        host = _host()
        host._slabs = []
        host._waiting = []
        host._warm_templates = {"key": ({}, 4)}
        host._reserve_floor = {"CPU": 4.0}
        grown = []

        async def grow(demand):
            need = sum(waiting.get("CPU", 0.0) for waiting in host._waiting)
            grown.append(need)
            host._slabs.append(_Slab(f"pg{len(grown)}", {"CPU": need}))
            return host._slabs[-1]

        host._grow = grow
        async with host._grow_lock:  # an admit holds the lock...
            pregrow = asyncio.ensure_future(host._pregrow({"key": {"CPU": 4.0}}))
            await asyncio.sleep(0)  # ...while the pool's total starts waiting,
            host._waiting.append({"CPU": 1.0})
            await host._grow({"CPU": 1.0})  # and grows for both
            host._waiting.remove({"CPU": 1.0})
        await pregrow
        return grown

    assert asyncio.run(scenario()) == [5.0]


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


def test_shrinking_a_pool_releases_surplus_and_its_old_floor():
    async def scenario():
        spec = {"image": "img"}
        key = node_host.warm_key(spec)
        profile = {"spec": spec, "size": 3, "reserve": {"CPU": 1}}
        host = SandboxNodeHost(_Sandbox, {"CPU": 1}, [profile])
        host._executor_set = True
        removed = []

        async def release(group, what):
            removed.append(group)

        host._remove_group = release
        slab = host._add_slab("reserved", {"CPU": 1})
        slab.idle_timer.cancel()
        host._drop_slab(slab)
        assert slab in host._slabs
        ready = [_Sandbox() for _ in range(3)]
        host._warm[key].extend(ready)
        await host.configure(None, [{"spec": spec, "size": 1}], {})
        await asyncio.gather(*host._background)
        assert len(host._warm[key]) == 1
        assert sum(s.shut_down for s in ready) == 2
        assert removed == ["reserved"]

    asyncio.run(scenario())


def test_shrinking_a_pool_during_refill_discards_surplus_boots():
    async def scenario():
        spec = {"image": "img"}
        key = node_host.warm_key(spec)
        host = SandboxNodeHost(_Sandbox, None, [{"spec": spec, "size": 3}])
        host._executor_set = True
        host._refill()
        assert host._warm_booting[key] == 3
        await host.configure(None, [{"spec": spec, "size": 1}], {})
        await asyncio.gather(*host._background)
        assert len(host._warm[key]) == 1
        assert host._warm_booting[key] == 0

    asyncio.run(scenario())


def test_a_pooled_sandbox_whose_container_died_is_not_adopted():
    async def scenario():
        host = _host()
        dead, live = _Sandbox(), _Sandbox()
        dead.alive = False
        spec = {"image": "img"}
        key = node_host.warm_key(spec)
        host._warm = {key: collections.deque([dead, live])}
        taken = host._take_warm(spec)
        await asyncio.sleep(0)
        return taken is live, dead.shut_down

    assert asyncio.run(scenario()) == (True, True)


def test_a_pooled_sandbox_serves_only_its_own_egress_allowlist():
    default = node_host.warm_key({"image": "img", "network": "public"})
    custom = node_host.warm_key(
        {"image": "img", "network": "public", "cidr_allowlist": ["10.0.0.0/8"]}
    )
    assert default is not None and custom is not None
    assert default != custom
    # A disk limit, like the other limits, is set when the sandbox boots.
    assert node_host.warm_key({"image": "img", "disk_limit_mb": 1024}) is None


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
    """A slab grown for an admit that ended up not taking it (a repeat whose
    sandbox was already added) is released after the idle time."""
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


def test_growth_counts_all_existing_reservations():
    async def scenario():
        host = _host()
        host._node_total = {"CPU": 1.0}
        host._slab_shape = {"CPU": 4.0}
        host._add_slab("first", {"CPU": 0.75})
        grown = []

        async def grow_one(shape):
            grown.append(shape)

        host._grow_one = grow_one
        await host._grow({"CPU": 0.25})
        return grown

    assert asyncio.run(scenario()) == [{"CPU": 0.25}]


def test_a_full_node_grows_no_slab():
    """Ray omits a resource with nothing left from a node's available ones;
    the host reads that as none free rather than as unknown, and reserves
    nothing (a slab there could never be placed)."""

    async def scenario():
        host = _host()
        host._slab_shape = {"CPU": 4.0}
        host._node_free = lambda: {"memory": 1e9}  # CPU fully reserved
        grown = []

        async def grow_one(shape, wait_seconds=None):
            grown.append(shape)
            return None

        host._grow_one = grow_one
        demand = {"CPU": 0.25}
        host._waiting.append(demand)
        return await host._grow(demand), grown

    assert asyncio.run(scenario()) == (None, [])


def test_a_repeated_admit_takes_its_share_once():
    """A repeat of an admit (a lost reply replayed through Ray) that arrives
    while the first waits must not charge the slab twice."""

    async def scenario():
        host = _host()
        slab = _Slab(
            SimpleNamespace(id=SimpleNamespace(hex=lambda: "pg")), {"CPU": 1.0}
        )

        async def grow(demand):
            # Both admits wait here, for the one slab this grows.
            await asyncio.sleep(0.05)
            if slab not in host._slabs:
                host._slabs.append(slab)
            return slab

        host._grow = grow
        spec = {"image": "python:3.12-slim"}
        demand = {"CPU": 0.25}
        results = await asyncio.gather(
            *(host.admit("sb-1", "ticket", demand) for _ in range(2))
        )
        assert not host._sandboxes
        await host.add("sb-1", spec, {}, "ticket")
        return results, slab.used, list(host._sandboxes), list(slab.sandboxes)

    results, used, sandboxes, holders = asyncio.run(scenario())
    assert results == [{"ok": True}, {"ok": True}]
    assert used == {"CPU": 0.25}
    assert sandboxes == holders == ["sb-1"]


def test_admit_waits_for_a_placed_slab_and_releases_a_late_share(monkeypatch):
    async def scenario():
        host = _host()
        host._node_total = {"CPU": 1.0}
        pending = asyncio.Event()
        release = asyncio.Event()

        async def reserve(shape, timeout):
            pending.set()
            await release.wait()
            return "pg"

        monkeypatch.setattr(host, "_reserve_here", reserve)
        task = asyncio.create_task(host.admit("sb", "token", {"CPU": 0.5}))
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
        with pytest.raises(asyncio.TimeoutError):
            await host.add("sb", {}, {}, "token")

    asyncio.run(scenario())


def test_busy_cluster_never_admits_without_a_reservation():
    async def scenario():
        host = _host()
        host._node_total = {"CPU": 8}
        attempts = []

        async def unavailable(shape, timeout):
            attempts.append(timeout)
            return None

        host._reserve_here = unavailable
        for i in range(3):
            result = await host.admit(f"sb-{i}", "ticket", {"CPU": 0.5})
            assert result["error_code"] == "full"
        assert not host._sandboxes and not host._tickets and not host._slabs
        assert attempts == [node_host._SLAB_PLACEMENT_SECONDS]
        assert int(attempts[0]) > 0  # CoreWorker accepts whole seconds.

    asyncio.run(scenario())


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


def test_unknown_prefix_polls_reuse_a_miss(monkeypatch):
    import ray

    nodes = ["a" * 56]
    resolver = _node_resolver(monkeypatch, nodes)
    listings = []
    real_nodes = ray.nodes

    def counted():
        listings.append(True)
        return real_nodes()

    monkeypatch.setattr(ray, "nodes", counted)
    prefix = "b" * 10
    assert resolver._nodes_for_prefix(prefix) == ()
    assert resolver._nodes_for_prefix(prefix) == ()
    assert len(listings) == 1
    nodes.append("b" * 56)
    resolver._cpu_nodes(refresh=True)
    assert resolver._nodes_for_prefix(prefix) == (nodes[1],)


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


def test_slow_probe_cannot_start_a_second_sandbox(monkeypatch):
    async def scenario():
        nodes = ["a" * 56, "b" * 56]
        resolver = _node_resolver(monkeypatch, nodes)
        resolver._cpu_nodes(refresh=True)
        monkeypatch.setattr(resolver_module, "_ADMIT_TIMEOUT_SECONDS", 0.05)
        done = asyncio.Event()
        late = _host()
        late._add_slab("pg", {"CPU": 1})
        release = asyncio.Event()

        async def slow(*args):
            await release.wait()
            result = await late.admit(*args)
            done.set()
            return result

        def submitted(*args):
            # A real actor call can finish after the local wait times out.
            return asyncio.shield(asyncio.create_task(slow(*args)))

        first = SimpleNamespace(admit=SimpleNamespace(remote=submitted))
        second = _FakeHost(
            nodes[1], admit=lambda *a: {"ok": True}, add=lambda *a: {"ok": True}
        )
        resolver._node_hosts = {
            nodes[0]: ("first", first),
            nodes[1]: ("second", second),
        }
        result = await resolver._admit({"CPU": 0.5}, {"spec": {}, "settings": {}})
        assert result.host is second
        release.set()
        await asyncio.wait_for(done.wait(), timeout=2)
        assert not late._sandboxes
        assert second.calls == ["admit", "add"]

    asyncio.run(scenario())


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
    from ray.experimental.sandbox.http import node_host

    async def scenario():
        host = _host()
        released = asyncio.Event()

        async def reserve(shape, timeout):
            return "pg"

        async def remove(group, what):
            assert group == "pg"
            released.set()

        monkeypatch.setattr(host, "_reserve_here", reserve)
        monkeypatch.setattr(host, "_remove_group", remove)
        monkeypatch.setattr(node_host, "_CLAIM_SECONDS", 0.01)
        assert await host.reserve("sb", "a", {"CPU": 1}, 1)
        with pytest.raises(ValueError, match="different reservation"):
            await host.reserve("sb", "b", {"CPU": 1}, 1)
        await asyncio.wait_for(released.wait(), timeout=2)
        with pytest.raises(asyncio.TimeoutError):
            await host.add("sb", {}, {}, "a")
        assert not host._sandboxes and not host._reservations and not host._tickets

    asyncio.run(scenario())


@pytest.mark.parametrize("registered", [False, True])
def test_registration_timeout_cancels_only_its_ticket(monkeypatch, registered):
    async def scenario():
        host = _host()
        node = "a" * 56
        resolver = _node_resolver(monkeypatch, [node], scheduling_grace_seconds=0.2)
        started = asyncio.Event()
        aborted = asyncio.Event()
        args = []

        async def add(*request):
            args.extend(request)
            if registered:
                await host.add(*request)
            started.set()
            await asyncio.Event().wait()

        async def abort(name, ticket):
            await host.abort(name, ticket)
            aborted.set()

        actor = SimpleNamespace(
            reserve=SimpleNamespace(remote=host.reserve),
            add=SimpleNamespace(remote=add),
            abort=SimpleNamespace(remote=lambda *a: asyncio.create_task(abort(*a))),
        )
        monkeypatch.setattr(resolver, "_node_host", lambda _: ("host", actor))
        with pytest.raises(asyncio.TimeoutError):
            await resolver.acreate(
                "sb", {}, {"spec": {"image": "img"}, "settings": {}}, False
            )
        assert started.is_set()
        await asyncio.wait_for(aborted.wait(), timeout=2)
        with pytest.raises(asyncio.TimeoutError):
            await host.add(*args)
        assert not host._sandboxes and not host._tickets and not resolver._handles

    asyncio.run(scenario())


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
    for host in hosts:
        if ray.get(host.sandbox_ids.remote()):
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

    def get(refs):
        if isinstance(refs, list):
            return loop.run_until_complete(gather(refs))
        return loop.run_until_complete(refs)

    def sleep(seconds):
        sleeps.append(seconds)
        busy._release("sb-busy")  # Its sandbox ends while the script waits.

    monkeypatch.setattr(ray, "init", lambda **kwargs: None)
    monkeypatch.setattr(ray.util, "list_named_actors", lambda all_namespaces: actors)
    monkeypatch.setattr(ray, "get_actor", get_actor)
    monkeypatch.setattr(ray, "get", get)
    monkeypatch.setattr(ray, "kill", lambda handle: killed.append(handle.target))
    monkeypatch.setattr(time, "sleep", sleep)
    exec(compile(_RETIRE_SCRIPT, "retire_node_hosts", "exec"), {})

    # The idle host goes at once, the busy one once its sandbox has ended.
    assert killed == [idle, busy] and sleeps == [30]
    loop.run_until_complete(asyncio.sleep(0))
    # The pools were emptied before the hosts were polled, and nothing refilled.
    assert all(s.shut_down for s in ready)
    assert not any(h._warm or h._warm_booting or h._background for h in killed)
    assert not any(h._channel_on or h._channel._server for h in killed)
    loop.close()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
