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

from ray.experimental.sandbox.http import node_host, resolver as resolver_module
from ray.experimental.sandbox.http.host import SandboxHost
from ray.experimental.sandbox.http.node_host import SandboxNodeHost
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
    host._executor_set = True  # keep the test loop's default executor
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
    resolver._node_host_actor_class = SimpleNamespace(
        options=lambda **options: SimpleNamespace(remote=lambda host_class: "host")
    )

    def unexpected():
        raise AssertionError("listed the nodes")

    monkeypatch.setattr(ray, "nodes", unexpected)
    resolver._node_host(node)
    handle = resolver.cached(_hosted_sandbox_id(node))
    assert handle.host == "host"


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
            _actor_id=actor_id,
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

    hosts = {
        nodes[0]: SimpleNamespace(reserve=SimpleNamespace(remote=unschedulable)),
        nodes[1]: SimpleNamespace(
            reserve=SimpleNamespace(remote=ok), add=SimpleNamespace(remote=ok)
        ),
    }
    resolver._node_host_actor_class = SimpleNamespace(
        options=lambda **options: SimpleNamespace(
            remote=lambda host_class: hosts[options["scheduling_strategy"].node_id]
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

    hosts = [
        SimpleNamespace(reserve=SimpleNamespace(remote=gone)),
        SimpleNamespace(
            reserve=SimpleNamespace(remote=ok), add=SimpleNamespace(remote=ok)
        ),
    ]
    started = iter(hosts)
    resolver._node_host_actor_class = SimpleNamespace(
        options=lambda **options: SimpleNamespace(
            remote=lambda host_class: next(started)
        )
    )
    monkeypatch.setattr(resolver, "_select_node", select_node)
    handle = asyncio.run(
        resolver.acreate("sb", {"num_cpus": 1}, {"spec": {}, "settings": {}}, False)
    )
    assert handle.host is hosts[1]
    assert resolver._node_hosts[node][1] is hosts[1]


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


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
