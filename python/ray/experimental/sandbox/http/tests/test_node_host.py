import asyncio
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
from ray.experimental.sandbox.http.node_host import SandboxNodeHost, _Slab
from ray.experimental.sandbox.http.resolver import (
    NODE_HOST_PREFIX,
    RayActorHandleResolver,
    _hosted_sandbox_id,
)
from ray.experimental.sandbox.http.schemas import SandboxAPISettings
from ray.experimental.sandbox.http.tests.conftest import FakeSandboxRuntime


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


class _FailingSandbox(_Sandbox):
    """A warm sandbox whose boot fails, as with an image that can't be pulled."""

    boots = 0

    async def boot(self) -> None:
        _FailingSandbox.boots += 1
        self._status = "error"
        self._error = "image pull failed"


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
            need = sum(waiting.get("CPU", 0.0) for waiting in host._waiting)
            grown.append(need)
            host._slabs.append(_Slab(f"pg{len(grown)}", {"CPU": need}))
            return host._slabs[-1]

        host._grow = grow
        async with host._grow_lock:  # an admit holds the lock...
            pregrow = asyncio.ensure_future(host._pregrow({_KEY: {"CPU": 4.0}}))
            await asyncio.sleep(0)  # ...while the pool's total starts waiting,
            host._waiting.append({"CPU": 1.0})
            await host._grow({"CPU": 1.0})  # and grows for both
            host._waiting.remove({"CPU": 1.0})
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
            grown.append(sum(waiting["CPU"] for waiting in host._waiting))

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
            grown.append(sum(waiting["CPU"] for waiting in host._waiting))

        host._grow = grow
        ready = [_Sandbox() for _ in range(3)]
        host._warm[_KEY].extend(ready)
        smaller = {"spec": _SPEC, "size": 1, "reserve": {"CPU": 1.0}}
        await host.configure(slab, [smaller], {})
        await _settled(host)
        return len(host._warm[_KEY]), sum(s.shut_down for s in ready), grown

    assert asyncio.run(scenario()) == (1, 2, [1.0])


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
            assert await host.admit(sandbox_id, "ticket", {"CPU": 0.25}) == {"ok": True}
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
        repeat = await host.add("sb", _SPEC, {}, "ticket")
        await host.abort("sb", "ticket")
        host._hold("sb", "later")  # the id is reserved again meanwhile
        answer.set()
        with pytest.raises(asyncio.TimeoutError):
            await adding
        await asyncio.sleep(0)
        host._pending["sb"].cancel()
        return (
            repeat,
            pooled.adopted_as,
            pooled.shut_down,
            host._sandboxes,
            host._tickets,
        )

    assert asyncio.run(scenario()) == ({"ok": True}, None, True, {}, {"sb": "later"})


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


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
