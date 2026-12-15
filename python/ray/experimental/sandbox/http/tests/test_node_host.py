import asyncio
import importlib
import inspect
import sys
from types import SimpleNamespace

import pytest

from ray.experimental.sandbox.http import node_host, resolver as resolver_module
from ray.experimental.sandbox.http.host import SandboxHost
from ray.experimental.sandbox.http.node_host import SandboxNodeHost, _Slab
from ray.experimental.sandbox.http.resolver import (
    NODE_HOST_PREFIX,
    RayActorHandleResolver,
    _hosted_sandbox_id,
)
from ray.experimental.sandbox.http.schemas import SandboxAPISettings


class _Sandbox:
    """A hosted sandbox that boots at once."""

    def __init__(self, *args, on_exit=None, **kwargs) -> None:
        self.on_exit = on_exit
        self.booted = False
        self.shut_down = False

    async def boot(self) -> None:
        self.booted = True

    async def _shutdown(self) -> None:
        self.shut_down = True


def _host() -> SandboxNodeHost:
    host = SandboxNodeHost(_Sandbox)
    host._executor_set = True
    host._node_id = "node"
    return host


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

        async def reserve(shape):
            pending.set()
            await release.wait()
            return "pg"

        monkeypatch.setattr(host, "_reserve_slab", reserve)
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

        async def unavailable(shape):
            attempts.append(shape)
            return None

        host._reserve_slab = unavailable
        for i in range(3):
            result = await host.admit(f"sb-{i}", "ticket", {"CPU": 0.5})
            assert result["error_code"] == "full"
        assert not host._sandboxes and not host._tickets and not host._slabs
        assert attempts == [{"CPU": 0.5}]

    asyncio.run(scenario())


class _Group:
    """A placement group handle whose placement the test decides."""

    def __init__(self, node):
        self.node = node

    def ready(self):
        placed = asyncio.get_running_loop().create_future()
        if self.node is not None:
            placed.set_result(self)
        return placed


@pytest.mark.parametrize(
    "placed_on, kept", [("node", True), ("another", False), (None, False)]
)
def test_a_slab_ray_places_elsewhere_or_not_in_time_is_removed(
    monkeypatch, placed_on, kept
):
    """The host's node is only a slab's preferred one. A group Ray put on
    another node, or didn't place in time, is removed, not shared out."""
    # ``ray.util.placement_group`` itself names the function.
    pg_module = importlib.import_module("ray.util.placement_group")
    monkeypatch.setattr(node_host, "_SLAB_PLACEMENT_SECONDS", 0.05)
    requests = []

    def placement_group(bundles, strategy, _soft_target_node_id):
        requests.append((bundles, strategy, _soft_target_node_id))
        return _Group(placed_on)

    monkeypatch.setattr(pg_module, "placement_group", placement_group)
    monkeypatch.setattr(
        pg_module,
        "placement_group_table",
        lambda group: {"bundles_to_node_id": {0: group.node}},
    )

    async def scenario():
        host = _host()
        removed = []

        async def remove_group(reservation, what):
            removed.append(reservation)

        host._remove_group = remove_group
        group = await host._reserve_slab({"CPU": 4.0})
        return group, removed

    group, removed = asyncio.run(scenario())
    assert requests == [([{"CPU": 4.0}], "STRICT_PACK", "node")]
    assert (group is not None) == kept
    assert [g.node for g in removed] == ([] if kept else [placed_on])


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
            await resolver.acreate("sb", {}, {"spec": {}, "settings": {}}, False)
        assert started.is_set()
        await asyncio.wait_for(aborted.wait(), timeout=2)
        with pytest.raises(asyncio.TimeoutError):
            await host.add(*args)
        assert not host._sandboxes and not host._tickets and not resolver._handles

    asyncio.run(scenario())


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
