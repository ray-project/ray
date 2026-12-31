"""The boxd sandbox backend, against an in-memory fake of the boxd SDK client.

No boxd account or SDK is needed. ``FakeBoxd`` keeps machines and snapshots
in memory and answers the backend's machine-side helper operations (run,
exec, write, state, egress, update, kill) the way the machine would, so the
tests check what the backend sends and how it reads the answers. The live
tests are in ``test_boxd_backend_live.py``.
"""

import copy
import json
import os
import stat
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from ray.experimental.sandbox.backend import boxd as boxd_backend, registry
from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.backend.boxd import (
    CONTAINER,
    EXEC_ID_ENV,
    BoxdSandboxBackend,
    BoxdSettings,
    handle_info,
    parse_size,
    pick_size,
)
from ray.experimental.sandbox.config import SandboxConfig
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxExecError,
    SandboxNotFoundError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.runtime import SandboxRuntime

# ---------------------------------------------------------------------------
# The fake
# ---------------------------------------------------------------------------


class NotFoundError(Exception):
    pass


class ConflictError(Exception):
    pass


class AuthenticationError(Exception):
    pass


def _result(code=0, stdout=b"", stderr=b""):
    return SimpleNamespace(exit_code=code, stdout=stdout, stderr=stderr)


def _gone_result(call_id):
    """What the helper answers for a call whose container isn't running."""
    return _result(
        125,
        b"",
        f"Error: No such container: {CONTAINER}\n\nray-sandbox-gone:{call_id}\n".encode(),
    )


class FakeMachine:
    def __init__(self, mid, name, kwargs):
        self.id = mid
        self.name = name
        self.kwargs = kwargs
        self.status = "running"
        self.labels = dict(kwargs.get("labels") or {})
        self.files = {}  # machine files (staged uploads)
        self.container = None  # dict once "run" succeeded
        self.auto_hibernate = 14400
        self.egress_allow = []  # unrestricted


class FakeMachines:
    def __init__(self, fake):
        self.fake = fake
        self.files = SimpleNamespace(upload=self._upload)

    def _get(self, mid):
        m = self.fake.machines_by_id.get(mid)
        if m is None:
            raise NotFoundError(f"machine not found: {mid}")
        return m

    def create(self, name, **kwargs):
        self.fake.creates.append((name, kwargs))
        if self.fake.fail_create:
            raise self.fake.fail_create
        mid = f"m-{len(self.fake.creates)}"
        m = FakeMachine(mid, name, kwargs)
        snap = kwargs.get("from_snapshot")
        if snap is not None:
            if snap not in self.fake.snaps:
                raise NotFoundError(f"snapshot not found: {snap}")
            source = self.fake.snaps[snap]
            m.container = copy.deepcopy(source["container"])
            m.labels = {**source["labels"], **(kwargs.get("labels") or {})}
        self.fake.machines_by_id[mid] = m
        if self.fake.lose_create_answer:
            # The server made the machine, but the answer never came back.
            raise ConflictError(f"a machine named {name} already exists")
        return SimpleNamespace(id=mid, name=name, status="pending")

    def wait_until_ready(self, mid, timeout=90.0, **kwargs):
        self.fake.waits.append((mid, timeout))
        if self.fake.never_ready:
            raise TimeoutError("not ready")
        return self._get(mid)

    def get(self, mid, **kwargs):
        m = self.fake.machines_by_id.get(mid) or next(
            (x for x in self.fake.machines_by_id.values() if x.name == mid), None
        )
        if m is None:
            raise NotFoundError(f"machine not found: {mid}")
        return SimpleNamespace(id=m.id, name=m.name, status=m.status, labels=m.labels)

    def set_auto_hibernate_timeout(self, mid, seconds, **kwargs):
        self._get(mid).auto_hibernate = seconds

    def set_egress_allow(self, mid, entries, **kwargs):
        self._get(mid).egress_allow = list(entries)

    def delete(self, mid, **kwargs):
        self.fake.deleted.append(mid)
        self._get(mid)
        if self.fake.fail_delete is not None:
            raise self.fake.fail_delete
        del self.fake.machines_by_id[mid]

    def update_labels(self, mid, set=None, **kwargs):
        self._get(mid).labels.update(set or {})

    def pause(self, mid, **kwargs):
        m = self._get(mid)
        if m.status != "running":
            raise ConflictError("VM is not running")
        m.status = "suspended"

    def resume(self, mid, **kwargs):
        m = self._get(mid)
        if m.status != "suspended":
            raise ConflictError("VM is running (must be suspended to resume)")
        m.status = "running"

    def wake(self, mid, **kwargs):
        self._get(mid).status = "running"

    def _upload(self, mid, path, data, **kwargs):
        self._get(mid).files[path] = bytes(data)
        return len(data)

    def exec(self, mid, command, timeout=None, encoding="utf-8", **kwargs):
        m = self._get(mid)
        assert encoding == "buffer"
        assert command[:2] == ["bash", "-c"] and command[2] == boxd_backend._HELPER
        op, args = command[4], list(command[5:])
        self.fake.execs.append((mid, op, args, timeout))
        if m.status == "stopped":
            raise ConflictError("VM is stopped")
        if m.status in ("suspended", "hibernated"):
            m.status = "running"  # a call wakes a paused machine
        if self.fake.exec_error is not None:
            raise self.fake.exec_error
        return getattr(self.fake, f"op_{op}")(m, args)


class FakeSnapshots:
    def __init__(self, fake):
        self.fake = fake

    def create(self, mid, name, **kwargs):
        m = self.fake.machines._get(mid)
        self.fake.snaps[name] = {
            "container": copy.deepcopy(m.container),
            "labels": dict(m.labels),
            "status": "pending",
            "size": m.kwargs.get("size", (2, 8 * 2**30)),
        }
        if self.fake.lose_snapshot_answer:
            raise OSError("connection reset")
        return SimpleNamespace(id=f"snap_{name}", name=name, status="pending")

    def get(self, name, **kwargs):
        snap = self.fake.snaps.get(name)
        if snap is None:
            raise NotFoundError(f"snapshot not found: {name}")
        snap["status"] = "ready"  # saved by the first poll
        vcpu, memory_bytes = snap.get("size", (2, 8 * 2**30))
        return SimpleNamespace(
            name=name, status="ready", vcpu=vcpu, memory_bytes=memory_bytes
        )

    def delete(self, name, **kwargs):
        self.fake.snapshot_deletes.append(name)
        if self.fake.snaps.pop(name, None) is None:
            raise NotFoundError(f"snapshot not found: {name}")


def _split_docker_exec(args):
    """docker exec options, then the container, then argv."""
    opts = {"user": None, "cwd": None, "env": {}}
    i = 0
    while args[i] != CONTAINER:
        flag, value = args[i], args[i + 1]
        if flag == "-u":
            opts["user"] = value
        elif flag == "-w":
            opts["cwd"] = value
        elif flag == "-e":
            key, _, val = value.partition("=")
            opts["env"][key] = val
        i += 2
    return opts, args[i + 1 :]


class FakeBoxd:
    """A boxd client whose machines run a pretend container."""

    def __init__(self):
        self.machines_by_id = {}
        self.snaps = {}  # name -> saved machine
        self.creates = []
        self.waits = []
        self.deleted = []
        self.snapshot_deletes = []
        self.execs = []
        self.fail_create = None
        self.fail_delete = None
        self.lose_create_answer = False
        self.lose_snapshot_answer = False
        self.never_ready = False
        self.exec_error = None
        self.run_result = None
        self.command_handler = None
        self.machines = FakeMachines(self)
        self.snapshots = FakeSnapshots(self)

    # --- helper operations ---

    def op_run(self, m, args):
        if self.run_result is not None:
            return self.run_result
        image, docker_args = args[0], args[1:]
        m.container = {
            "image": image,
            "args": docker_args,
            "status": "running",
            "files": {},
            "workdir": "/app",
            "egress": None,
            "update": None,
        }
        return _result(0, b"/app\n")

    def op_exec(self, m, args):
        exec_id, t, combine = args[:3]
        if m.container is None or m.container["status"] != "running":
            return _gone_result(exec_id)
        opts, argv = _split_docker_exec(args[3:])
        if self.command_handler is not None:
            out = self.command_handler(m, opts, argv, float(t), combine == "1")
            if out is not None:
                code, stdout, stderr = out
                if code == "timeout":
                    marker = f"\nray-sandbox-timeout:{exec_id}\n".encode()
                    return _result(124, stdout, stderr + marker)
                if combine == "1":
                    return _result(code, stdout + stderr, b"")
                return _result(code, stdout, stderr)
        if argv[:2] == ["cat", "--"]:
            path = argv[2]
            data = m.container["files"].get(path)
            if data is None:
                return _result(1, b"", f"cat: {path}: No such file\n".encode())
            return _result(0, data)
        return _result(0, json.dumps({"argv": argv, **opts}).encode())

    def op_write(self, m, args):
        call_id, staged, append, path = args[:4]
        if m.container is None or m.container["status"] != "running":
            return _gone_result(call_id)
        data = m.files.pop(staged)
        files = m.container["files"]
        files[path] = (files.get(path, b"") if append == "1" else b"") + data
        return _result(0)

    def op_state(self, m, args):
        if m.container is None:
            return _result(1, b"", b"Error: No such object")
        c = m.container
        return _result(
            0, f"{c['status']} {c.get('code', 0)} {c.get('oom', 'false')}\n".encode()
        )

    def op_egress(self, m, args):
        m.container["egress"] = args[0]
        return _result(0)

    def op_update(self, m, args):
        m.container["update"] = args
        return _result(0)

    def op_kill(self, m, args):
        return _result(0)


def make_fake(settings=None):
    fake = FakeBoxd()
    backend = BoxdSandboxBackend(
        settings=settings or BoxdSettings(client_factory="unused:unused")
    )
    backend._client = fake
    backend._client_pid = os.getpid()
    return backend, fake


@pytest.fixture
def backend():
    return make_fake()


def _create(be, **kwargs):
    return be.create_sandbox(SandboxConfig(image="python:3.12-slim", **kwargs))


def _run_args(fake, mid):
    return fake.machines_by_id[mid].container["args"]


# ---------------------------------------------------------------------------
# Settings and selection
# ---------------------------------------------------------------------------


def test_settings_from_env(tmp_path):
    key = tmp_path / "key"
    key.write_text("secret\n")
    s = BoxdSettings.from_env(
        {
            "RAY_BOXD_API_KEY_FILE": str(key),
            "RAY_BOXD_ORG": "acme",
            "RAY_BOXD_REGION": "fra",
            "RAY_BOXD_SNAPSHOT": "base",
            "RAY_BOXD_SIZE": "4x16",
            "RAY_BOXD_LABELS": "team=rl, run=7",
            "RAY_BOXD_NAME_PREFIX": "rl-",
            "RAY_BOXD_RPC_TIMEOUT_S": "9",
        }
    )
    assert s.api_key == "secret"
    assert (s.org, s.region, s.snapshot) == ("acme", "fra", "base")
    assert s.size == (4, 16)
    assert s.labels == {"team": "rl", "run": "7"}
    assert (s.name_prefix, s.rpc_timeout) == ("rl-", 9.0)


@pytest.mark.parametrize(
    "env",
    [
        {"RAY_BOXD_SIZE": "3x12"},
        {"RAY_BOXD_RPC_TIMEOUT_S": "0"},
        {"RAY_BOXD_LABELS": "novalue"},
    ],
)
def test_bad_settings_raise(env):
    with pytest.raises(ValueError):
        BoxdSettings.from_env(env)


def test_selected_by_name(monkeypatch):
    assert "boxd" in registry.BUILTIN_BACKENDS
    factory = registry.resolve_backend_factory("boxd")
    assert factory is BoxdSandboxBackend
    monkeypatch.setenv(registry.RAY_SANDBOX_BACKEND_ENV, "boxd")
    assert registry.resolve_backend_factory() is BoxdSandboxBackend


def test_missing_sdk_error(monkeypatch):
    monkeypatch.setattr(boxd_backend.importlib.util, "find_spec", lambda name: None)
    with pytest.raises(ImportError, match="pip install boxd"):
        BoxdSandboxBackend(settings=BoxdSettings())


def test_default_backend_never_imports_the_sdk():
    code = (
        "import sys\n"
        "from ray.experimental.sandbox.runtime import SandboxRuntime\n"
        "import ray.experimental.sandbox.backend.registry\n"
        "import ray.experimental.sandbox.backend.boxd\n"
        "assert 'boxd' not in sys.modules, 'boxd SDK imported'\n"
    )
    import subprocess

    subprocess.run([sys.executable, "-c", code], check=True)


def test_client_comes_from_the_factory_setting(monkeypatch):
    made = []

    def factory(settings):
        made.append(settings)
        return FakeBoxd()

    monkeypatch.setattr(sys.modules[__name__], "_factory", factory, raising=False)
    be = BoxdSandboxBackend(
        settings=BoxdSettings(client_factory=f"{__name__}:_factory")
    )
    assert isinstance(be.client, FakeBoxd)
    assert be.client is be.client  # one per process
    assert len(made) == 1


# ---------------------------------------------------------------------------
# Sizes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "cpu,memory,minimum,expected",
    [
        (0, 0, None, None),
        (0, 0, (2, 8), (2, 8)),
        (1, "1Gi", None, (1, 4)),
        (1.5, 0, None, (2, 8)),
        (0, "4Gi", None, (2, 8)),  # 4 GiB leaves nothing for the machine
        (2, "6Gi", None, (2, 8)),
        (3, 0, None, (4, 16)),
        (1, "1Gi", (4, 16), (4, 16)),
        (8, "31Gi", None, (8, 32)),
    ],
)
def test_pick_size(cpu, memory, minimum, expected):
    assert pick_size(cpu, memory, minimum) == expected


@pytest.mark.parametrize("cpu,memory", [(9, 0), (1, "32Gi")])
def test_no_size_fits(cpu, memory):
    with pytest.raises(ValueError, match="no boxd machine size"):
        pick_size(cpu, memory, None)


def test_parse_size():
    assert parse_size("8X32") == (8, 32)


def test_check_resources(backend):
    be, _ = backend
    be.check_resources(cpu=2, memory="1Gi")
    with pytest.raises(ValueError):
        be.check_resources(cpu=16)
    rt = SandboxRuntime(backend=be)
    with pytest.raises(SandboxCreationError, match="Cannot enforce"):
        rt.check_resources(cpu=16)


# ---------------------------------------------------------------------------
# Create
# ---------------------------------------------------------------------------


def test_create_makes_an_isolated_machine(backend):
    be, fake = backend
    sid = _create(be, cpu=1, memory="1Gi")
    name, kwargs = fake.creates[0]
    assert name.startswith("ray-sandbox-")
    # Sandboxes run untrusted code: every machine is isolated.
    assert kwargs["isolated"] is True
    assert kwargs["auto_suspend_timeout"] == 0
    assert (kwargs["vcpu"], kwargs["memory"]) == (1, "4G")
    assert kwargs["labels"] == {"ray-sandbox": "true"}
    assert fake.waits and fake.waits[0][0] == sid
    assert fake.machines_by_id[sid].container["image"] == "python:3.12-slim"
    assert be.get_status(sid) == SandboxStatus.RUNNING


def test_create_container_options(backend):
    be, fake = backend
    sid = _create(
        be,
        cpu=1.5,
        memory="512Mi",
        env={"A": "1", "B": "x=y"},
        workdir="/work",
        capabilities=["CAP_CHOWN", "SETUID"],
        oom_score_adj=500,
    )
    args = _run_args(fake, sid)
    joined = " ".join(args)
    assert "--network none" in joined
    assert "-e A=1" in joined and "-e B=x=y" in joined
    assert "-w /work" in joined
    assert "--cpus 1.5" in joined
    assert f"--memory {512 * 2**20} --memory-swap {512 * 2**20}" in joined
    assert "--cap-drop ALL --cap-add CAP_CHOWN --cap-add CAP_SETUID" in joined
    assert "--oom-score-adj 500" in joined
    assert "--dns" not in joined


def test_docker_default_capabilities_are_left_to_docker(backend):
    from ray.experimental.sandbox.config import DOCKER_DEFAULT_CAPABILITIES

    be, fake = backend
    sid = _create(be, capabilities=list(DOCKER_DEFAULT_CAPABILITIES))
    assert "--cap-drop" not in _run_args(fake, sid)


def test_settings_reach_create():
    be, fake = make_fake(
        BoxdSettings(
            client_factory="unused:unused",
            org="acme",
            labels={"team": "rl"},
            name_prefix="rl-",
            size="4x16",
        )
    )
    _create(be)
    name, kwargs = fake.creates[0]
    assert name.startswith("rl-")
    assert kwargs["org"] == "acme"
    assert kwargs["labels"] == {"team": "rl", "ray-sandbox": "true"}
    assert (kwargs["vcpu"], kwargs["memory"]) == (4, "16G")


def test_create_from_a_base_snapshot():
    be, fake = make_fake(
        BoxdSettings(client_factory="unused:unused", snapshot="base", labels={"a": "b"})
    )
    fake.snaps["base"] = {"container": None, "labels": {"old": "1"}, "status": "ready"}
    sid = _create(be)
    _, kwargs = fake.creates[0]
    assert kwargs["from_snapshot"] == "base"
    # A machine from a snapshot keeps its size; it gets its labels at once.
    assert "vcpu" not in kwargs
    assert kwargs["labels"] == {"a": "b", "ray-sandbox": "true"}
    assert fake.machines_by_id[sid].labels == {
        "old": "1",
        "a": "b",
        "ray-sandbox": "true",
    }


@pytest.mark.parametrize(
    "options,match",
    [
        ({"mounts": {"/data": "/host"}}, "mounts"),
        ({"gpu_ids": ["0"]}, "gpu_ids"),
        ({"disk": "10Gi"}, "disk"),
        ({"network": "sandbox", "rootless": False}, "network='sandbox'"),
        ({"network": "host", "dns": ["8.8.8.8"]}, "dns"),
        (
            {"network": "public", "capabilities": ["CAP_NET_ADMIN"]},
            "CAP_NET_ADMIN",
        ),
    ],
)
def test_create_refuses_what_it_cant_honor(backend, options, match):
    be, fake = backend
    with pytest.raises(SandboxCreationError, match=match):
        _create(be, **options)
    assert fake.creates == []  # refused before any machine exists


def test_create_refuses_a_size_too_big(backend):
    be, fake = backend
    with pytest.raises(SandboxCreationError, match="no boxd machine size"):
        _create(be, cpu=16)
    assert fake.creates == []


@pytest.mark.parametrize("failure", ["pull", "not_ready", "egress"])
def test_failed_create_deletes_its_machine(backend, failure):
    be, fake = backend
    options = {}
    if failure == "pull":
        fake.run_result = _result(70, b"", b"manifest unknown")
    elif failure == "not_ready":
        fake.never_ready = True
    else:
        options = {"network": "public"}
        fake.op_egress = lambda m, args: _result(1, b"", b"nft: not found")
    with pytest.raises(SandboxError):
        _create(be, **options)
    # Its own machine, by the id create returned, and nothing else.
    assert fake.deleted == ["m-1"]
    assert fake.machines_by_id == {}


def test_pull_failure_says_so(backend):
    be, fake = backend
    fake.run_result = _result(70, b"", b"manifest unknown")
    with pytest.raises(SandboxCreationError, match="can't pull the image"):
        _create(be)


def test_auth_error_is_clear(backend):
    be, fake = backend
    fake.fail_create = AuthenticationError("invalid API key")
    with pytest.raises(SandboxCreationError, match="BOXD_API_KEY"):
        _create(be)


# ---------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------


def test_public_sandbox_gets_gvisors_egress_ruleset(backend):
    be, fake = backend
    sid = _create(be, network="public")
    container = fake.machines_by_id[sid].container
    joined = " ".join(container["args"])
    assert "--network bridge" in joined
    assert "--dns 8.8.8.8 --dns 1.1.1.1" in joined
    rules = container["egress"]
    assert rules.startswith("flush ruleset")
    assert "policy drop" in rules
    assert "169.254.0.0/16" in rules  # the denylist: instance metadata
    assert "ip daddr 8.8.8.8 udp dport 53 accept" in rules
    assert be.get_config(sid).cidr_allowlist == ["internet"]


def test_public_sandbox_with_an_allowlist(backend):
    be, fake = backend
    sid = _create(
        be, network="public", cidr_allowlist=["203.0.113.7/32"], dns=["9.9.9.9"]
    )
    rules = fake.machines_by_id[sid].container["egress"]
    assert "ip daddr 203.0.113.7" in rules
    assert "9.9.9.9 udp dport 53" in rules
    assert "ip daddr != 10.0.0.0/8" not in rules  # no "internet" entry


def test_set_egress_allowlist(backend):
    be, fake = backend
    sid = _create(be, network="public")
    be.set_egress_allowlist(sid, ["198.51.100.0/24:443"])
    rules = fake.machines_by_id[sid].container["egress"]
    assert "198.51.100.0/24 tcp dport 443 accept" in rules
    assert be.get_config(sid).cidr_allowlist == ["198.51.100.0/24:443"]


def test_set_egress_allowlist_needs_a_public_sandbox(backend):
    be, _ = backend
    sid = _create(be)
    with pytest.raises(SandboxError, match="only network='public'"):
        be.set_egress_allowlist(sid, ["internet"])


def test_host_network(backend):
    be, fake = backend
    sid = _create(be, network="host")
    assert "--network host" in " ".join(_run_args(fake, sid))
    assert fake.machines_by_id[sid].container["egress"] is None


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------


def _sent(result):
    return json.loads(result.stdout)


def test_exec_string_uses_the_shell(backend):
    be, _ = backend
    sid = _create(be, shell="/bin/sh")
    assert _sent(be.exec_command(sid, "echo hi"))["argv"] == [
        "/bin/sh",
        "-c",
        "echo hi",
    ]
    assert _sent(be.exec_command(sid, "echo hi", shell="/bin/zsh"))["argv"][0] == (
        "/bin/zsh"
    )


def test_exec_list_runs_as_given(backend):
    be, _ = backend
    sid = _create(be)
    assert _sent(be.exec_command(sid, ["ls", "-l", "/"]))["argv"] == ["ls", "-l", "/"]


def test_exec_options(backend):
    be, fake = backend
    sid = _create(be, workdir="/work")
    sent = _sent(
        be.exec_command(sid, "pwd", cwd="/tmp", env={"K": "V"}, user="1000:1000")
    )
    assert sent["cwd"] == "/tmp"
    assert sent["env"] == {"K": "V"}  # no exec id without a timeout
    assert sent["user"] == "1000:1000"
    assert _sent(be.exec_command(sid, "pwd"))["cwd"] == "/work"


def test_exec_result_fields(backend):
    be, fake = backend
    sid = _create(be)
    fake.command_handler = lambda m, o, argv, t, c: (3, b"out\n", b"err\xff\n")
    r = be.exec_command(sid, "x")
    assert (r.exit_code, r.stdout, r.stderr) == (3, "out\n", "err�\n")
    assert r.output is None
    r = be.exec_command(sid, "x", combine_output=True)
    assert (r.stdout, r.stderr, r.output) == ("", "", b"out\nerr\xff\n")
    _, op, args, _ = fake.execs[-1]
    assert op == "exec" and args[2] == "1"
    # The command merges its streams in the container, so their order holds.
    assert _split_docker_exec(args[3:])[1] == [
        "/bin/sh",
        "-c",
        'exec "$@" 2>&1',
        "sh",
        "/bin/bash",
        "-c",
        "x",
    ]


def test_exec_timeout(backend):
    be, fake = backend
    sid = _create(be)
    fake.command_handler = lambda m, o, argv, t, c: ("timeout", b"partial", b"")
    with pytest.raises(SandboxTimeoutError, match="timed out after 2.5s"):
        be.exec_command(sid, "sleep 60", timeout=2.5)
    _, _, args, call_timeout = fake.execs[-1]
    exec_id, t = args[0], args[1]
    assert float(t) == 2.5
    # The machine enforces the timeout; the call waits a little longer.
    assert call_timeout == pytest.approx(2.5 + boxd_backend._EXEC_GRACE_S)
    # The command's processes carry the id that the kill looks for.
    assert f"{EXEC_ID_ENV}={exec_id}" in args


def test_exit_124_is_not_a_timeout(backend):
    be, fake = backend
    sid = _create(be)
    fake.command_handler = lambda m, o, argv, t, c: (
        124,
        b"",
        b"\nray-sandbox-timeout:someone-elses-id\n",
    )
    assert be.exec_command(sid, "x", timeout=5).exit_code == 124


@pytest.mark.parametrize("timeout", [0, -1])
def test_exec_with_no_time_left_fails_at_once(backend, timeout):
    be, fake = backend
    sid = _create(be)
    before = len(fake.execs)
    with pytest.raises(SandboxTimeoutError):
        be.exec_command(sid, "true", timeout=timeout)
    assert len(fake.execs) == before


def test_exec_call_timeout_kills_the_command(backend):
    be, fake = backend
    sid = _create(be)
    fake.exec_error = Exception("exec timed out after 31s")
    with pytest.raises(SandboxTimeoutError):
        be.exec_command(sid, "sleep 60", timeout=1)
    fake.exec_error = None
    # The kill ran with the command's id (it raised before, so it's logged).
    assert fake.execs[-1][1] == "kill"


def test_exec_on_a_paused_sandbox_wakes_it(backend):
    be, fake = backend
    sid = _create(be)
    be.pause_sandbox(sid)
    assert be.get_status(sid) == SandboxStatus.PAUSED
    assert be.exec_command(sid, "true").exit_code == 0
    assert be.get_status(sid) == SandboxStatus.RUNNING


def test_exec_on_a_stopped_machine(backend):
    be, fake = backend
    sid = _create(be)
    fake.machines_by_id[sid].status = "stopped"
    with pytest.raises(SandboxExecError, match="not running"):
        be.exec_command(sid, "true")


def test_exec_on_a_deleted_sandbox(backend):
    be, fake = backend
    sid = _create(be)
    be.delete_sandbox(sid)
    with pytest.raises(SandboxNotFoundError):
        be.exec_command(sid, "true")


def test_exec_after_the_container_is_gone(backend):
    be, fake = backend
    sid = _create(be)
    fake.machines_by_id[sid].container["status"] = "exited"
    with pytest.raises(SandboxNotFoundError, match="no running container"):
        be.exec_command(sid, "true")


def test_exec_on_a_sandbox_another_process_created(backend):
    be, fake = backend
    sid = _create(be)
    other, _ = make_fake()
    other._client = fake
    assert _sent(other.exec_command(sid, "echo hi"))["argv"] == [
        "/bin/bash",
        "-c",
        "echo hi",
    ]


# ---------------------------------------------------------------------------
# Files
# ---------------------------------------------------------------------------


def test_write_and_read(backend):
    be, fake = backend
    sid = _create(be)
    be.write_file(sid, "/tmp/a.txt", "hello ")
    be.write_file(sid, "/tmp/a.txt", b"world\x00\xff", append=True)
    assert be.read_file(sid, "/tmp/a.txt") == b"hello world\x00\xff"
    # The staged upload was consumed by the write.
    assert fake.machines_by_id[sid].files == {}
    write = [args for _, op, args, _ in fake.execs if op == "write"][0]
    assert write[1] == f"/tmp/ray-sandbox-upload-{write[0]}"
    assert write[2:4] == ["0", "/tmp/a.txt"]


def test_file_calls_use_the_workdir(backend):
    be, fake = backend
    sid = _create(be, workdir="/work")
    be.write_file(sid, "rel.txt", "x")
    write = [args for _, op, args, _ in fake.execs if op == "write"][0]
    assert write[4:] == ["-w", "/work"]


def test_read_missing_file(backend):
    be, _ = backend
    sid = _create(be)
    with pytest.raises(SandboxError, match="read error") as info:
        be.read_file(sid, "/nope")
    assert not isinstance(info.value, SandboxNotFoundError)


def test_write_to_a_deleted_sandbox(backend):
    be, _ = backend
    sid = _create(be)
    be.delete_sandbox(sid)
    with pytest.raises(SandboxNotFoundError):
        be.write_file(sid, "/tmp/x", "x")


# ---------------------------------------------------------------------------
# Status, pause, delete
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "machine,expected",
    [
        ("pending", SandboxStatus.PENDING),
        ("starting", SandboxStatus.PENDING),
        ("running", SandboxStatus.RUNNING),
        ("suspended", SandboxStatus.PAUSED),
        ("hibernated", SandboxStatus.PAUSED),
        ("stopped", SandboxStatus.TERMINATED),
        ("failed", SandboxStatus.ERROR),
    ],
)
def test_status_mapping(backend, machine, expected):
    be, fake = backend
    sid = _create(be)
    fake.machines_by_id[sid].status = machine
    assert be.get_status(sid) == expected


def test_status_of_an_exited_container(backend):
    be, fake = backend
    sid = _create(be)
    fake.machines_by_id[sid].container.update(status="exited", code=137, oom="true")
    assert be.get_status(sid) == SandboxStatus.TERMINATED
    assert "memory limit" in be.get_termination_reason(sid)


def test_termination_reason(backend):
    be, fake = backend
    sid = _create(be)
    assert be.get_termination_reason(sid) is None
    # Deleted by someone else: reported. Deleted by delete(): not.
    del fake.machines_by_id[sid]
    assert "outside this runtime" in be.get_termination_reason(sid)
    sid2 = _create(be)
    be.delete_sandbox(sid2)
    assert be.get_termination_reason(sid2) is None
    assert be.get_status(sid2) == SandboxStatus.TERMINATED


def test_termination_reason_when_boxd_is_unreachable(backend):
    be, fake = backend
    sid = _create(be)
    fake.machines.get = lambda *a, **k: (_ for _ in ()).throw(OSError("down"))
    assert be.get_termination_reason(sid) is None


def test_pause_and_resume(backend):
    be, fake = backend
    sid = _create(be)
    be.pause_sandbox(sid)
    be.pause_sandbox(sid)  # already paused
    assert fake.machines_by_id[sid].status == "suspended"
    be.resume_sandbox(sid)
    be.resume_sandbox(sid)  # already running
    assert fake.machines_by_id[sid].status == "running"
    fake.machines_by_id[sid].status = "hibernated"
    be.resume_sandbox(sid)
    assert fake.machines_by_id[sid].status == "running"


def _pause_leaves_it_running(fake, times):
    """Make the first ``times`` pauses leave the machine running."""
    real_pause, calls = fake.machines.pause, []

    def pause(mid, **kwargs):
        calls.append(mid)
        real_pause(mid, **kwargs)
        if len(calls) <= times:
            fake.machines_by_id[mid].status = "running"

    fake.machines.pause = pause
    return calls


def test_pause_pauses_again_while_the_machine_runs(backend):
    be, fake = backend
    sid = _create(be)
    calls = _pause_leaves_it_running(fake, times=1)
    be.pause_sandbox(sid)
    assert len(calls) == 2
    assert fake.machines_by_id[sid].status == "suspended"


def test_pause_times_out_while_the_machine_keeps_running(backend):
    be, fake = backend
    sid = _create(be)
    _pause_leaves_it_running(fake, times=10**6)
    with pytest.raises(SandboxTimeoutError, match="did not pause within 0.3s"):
        be.pause_sandbox(sid, timeout_seconds=0.3)


def test_pause_of_a_stopped_machine_fails(backend):
    be, fake = backend
    sid = _create(be)
    fake.machines_by_id[sid].status = "stopped"
    with pytest.raises(SandboxError, match="boxd pause"):
        be.pause_sandbox(sid)


def test_delete_is_idempotent(backend):
    be, fake = backend
    sid = _create(be)
    be.delete_sandbox(sid)
    be.delete_sandbox(sid)
    assert fake.deleted == [sid, sid]
    with pytest.raises(SandboxNotFoundError):
        be.get_config(sid)


def test_get_config(backend):
    be, _ = backend
    sid = _create(be, cpu=1, memory="1Gi", env={"A": "1"}, workdir="/w")
    cfg = be.get_config(sid)
    assert (cfg.image, cfg.cpu, cfg.memory, cfg.env, cfg.workdir) == (
        "python:3.12-slim",
        1,
        "1Gi",
        {"A": "1"},
        "/w",
    )


# ---------------------------------------------------------------------------
# Checkpoint and restore
# ---------------------------------------------------------------------------


def test_checkpoint_handle_and_restore(backend):
    be, fake = backend
    sid = _create(be, cpu=1, memory="1Gi", env={"A": "1"})
    be.write_file(sid, "/state", "before")
    ck = be.checkpoint_sandbox(sid)["checkpoint_path"]
    assert str(ck).startswith("boxd://ray-sandbox-ckpt-")
    assert (ck.remote, ck.cpu, ck.memory) == (True, 1, "1Gi")
    assert handle_info(str(ck)) == {"remote": True, "cpu": 1, "memory": "1Gi"}
    assert registry.checkpoint_handle_info(str(ck)) == handle_info(str(ck))
    # The source keeps running, and its later changes don't reach the copy.
    be.write_file(sid, "/state", "after")
    copies = [be.restore_sandbox(str(ck)) for _ in range(2)]
    for clone in copies:
        assert clone != sid
        assert be.read_file(clone, "/state") == b"before"
        assert be.get_config(clone).env == {"A": "1"}
        _, kwargs = fake.creates[-1]
        assert kwargs["isolated"] is True and kwargs["from_snapshot"]
    assert be.read_file(sid, "/state") == b"after"


def test_checkpoint_leave_running_false_deletes_the_machine(backend):
    be, fake = backend
    sid = _create(be)
    ck = be.checkpoint_sandbox(sid, leave_running=False)["checkpoint_path"]
    assert fake.deleted == [sid]
    assert be.get_status(sid) == SandboxStatus.TERMINATED
    assert be.get_termination_reason(sid) is None
    assert be.get_status(be.restore_sandbox(ck)) == SandboxStatus.RUNNING


def test_path_checkpoint(backend, tmp_path):
    be, fake = backend
    sid = _create(be, env={"SECRET": "s"})
    path = tmp_path / "ck"
    ck = be.checkpoint_sandbox(sid, str(path), remote=True)["checkpoint_path"]
    assert str(ck) == str(path) and ck.remote
    manifest = json.loads((path / "manifest.json").read_text())
    assert manifest["backend"] == "boxd"
    assert manifest["boxd"]["snapshot"] in fake.snaps
    assert (path / "state").is_dir()
    # As on gVisor: the config holds env vars, so only the user reads it.
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o700
    assert stat.S_IMODE(os.stat(path / "manifest.json").st_mode) == 0o600
    clone = be.restore_sandbox(str(path))
    assert be.get_config(clone).env == {"SECRET": "s"}


def test_new_path_checkpoint_replaces_the_old_snapshot(backend, tmp_path):
    be, fake = backend
    sid = _create(be)
    path = str(tmp_path / "ck")
    be.checkpoint_sandbox(sid, path)
    first = json.loads(open(os.path.join(path, "manifest.json")).read())["boxd"]
    be.checkpoint_sandbox(sid, path)
    assert fake.snapshot_deletes == [first["snapshot"]]
    assert len(fake.snaps) == 1


def test_checkpoint_refuses_a_directory_with_other_files(backend, tmp_path):
    be, fake = backend
    sid = _create(be)
    (tmp_path / "other").write_text("x")
    with pytest.raises(SandboxError, match="not empty"):
        be.checkpoint_sandbox(sid, str(tmp_path))
    assert fake.snaps == {}


def test_failed_checkpoint_write_deletes_the_snapshot(backend, tmp_path, monkeypatch):
    be, fake = backend
    sid = _create(be)

    def fail(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(boxd_backend, "_write_json", fail)
    with pytest.raises(OSError):
        be.checkpoint_sandbox(sid, str(tmp_path / "ck"), leave_running=False)
    assert fake.snaps == {}
    # leave_running=False only deletes the sandbox once a checkpoint holds it.
    assert fake.deleted == []
    assert be.get_status(sid) == SandboxStatus.RUNNING


def test_restore_overrides(backend):
    be, fake = backend
    sid = _create(be, cpu=1, memory="1Gi", env={"A": "1"}, workdir="/w")
    ck = be.checkpoint_sandbox(sid)["checkpoint_path"]
    clone = be.restore_sandbox(
        ck, cpu=2, memory="2Gi", env={"B": "2"}, workdir="/x", shell="/bin/sh"
    )
    container = fake.machines_by_id[clone].container
    assert container["update"] == [
        "--cpus",
        "2",
        "--memory",
        str(2 * 2**30),
        "--memory-swap",
        str(2 * 2**30),
    ]
    cfg = be.get_config(clone)
    assert (cfg.cpu, cfg.memory, cfg.env, cfg.workdir, cfg.shell) == (
        2,
        "2Gi",
        {"A": "1", "B": "2"},
        "/x",
        "/bin/sh",
    )
    sent = _sent(be.exec_command(clone, "pwd"))
    assert sent["argv"][0] == "/bin/sh"
    assert sent["cwd"] == "/x"
    assert sent["env"] == {"B": "2"}  # A is in the restored container already


@pytest.mark.parametrize(
    "kwargs,match",
    [
        ({"image": "busybox"}, "is of image"),
        ({"network": "public"}, "can't change network"),
        ({"mounts": {"/a": "/b"}}, "mounts"),
        ({"disk": "1Gi"}, "disk"),
        ({"workdir": "relative"}, "absolute"),
        ({"cidr_allowlist": ["internet"]}, "cidr_allowlist"),
    ],
)
def test_restore_refuses_what_it_cant_honor(backend, kwargs, match):
    be, fake = backend
    sid = _create(be)
    ck = be.checkpoint_sandbox(sid)["checkpoint_path"]
    creates = len(fake.creates)
    with pytest.raises(SandboxError, match=match):
        be.restore_sandbox(ck, **kwargs)
    assert len(fake.creates) == creates


def test_restore_accepts_the_checkpoints_own_options(backend):
    be, fake = backend
    sid = _create(be, network="public")
    ck = be.checkpoint_sandbox(sid)["checkpoint_path"]
    clone = be.restore_sandbox(
        ck, network="public", cidr_allowlist=["internet"], image="python:3.12-slim"
    )
    assert be.get_config(clone).network == "public"


def test_failed_restore_deletes_its_machine(backend):
    be, fake = backend
    sid = _create(be)
    ck = be.checkpoint_sandbox(sid)["checkpoint_path"]
    fake.never_ready = True
    with pytest.raises(SandboxTimeoutError):
        be.restore_sandbox(ck, timeout_seconds=1)
    restored = f"m-{len(fake.creates)}"
    assert fake.deleted == [restored]


def test_delete_checkpoint(backend, tmp_path):
    be, fake = backend
    sid = _create(be)
    ck = be.checkpoint_sandbox(sid)["checkpoint_path"]
    path = str(tmp_path / "ck")
    be.checkpoint_sandbox(sid, path)
    be.delete_checkpoint(ck)
    be.delete_checkpoint(path)
    assert fake.snaps == {}
    assert not os.path.exists(path)
    with pytest.raises(SandboxError):
        be.restore_sandbox(path)
    with pytest.raises(SandboxError):
        be.restore_sandbox(ck)


def test_delete_checkpoint_refuses_unsafe_dirs(backend):
    be, _ = backend
    with pytest.raises(SandboxError, match="Refusing"):
        be.delete_checkpoint(os.getcwd())


@pytest.mark.parametrize(
    "handle",
    ["boxd://", "boxd://a/b", "boxd://snap?c=!!!", "boxd://snap?c=WzFd"],
)
def test_malformed_handles(handle):
    with pytest.raises(SandboxError, match="Malformed"):
        handle_info(handle)


def test_runtime_refuses_another_backends_checkpoint(backend):
    be, _ = backend
    rt = SandboxRuntime(backend=be)
    with pytest.raises(SandboxError, match="substrate"):
        rt.restore("substrate://ate-env/env?g=1")


def test_runtime_end_to_end(backend):
    """The flow a Sandbox actor runs, through SandboxRuntime."""
    be, fake = backend
    rt = SandboxRuntime(backend=be)
    assert rt.pull_image("python:3.12-slim") == "python:3.12-slim"
    sid = rt.create(image="python:3.12-slim", cpu=1, memory="1Gi")
    rt.write_file(sid, "/tmp/in.txt", b"data")
    assert rt.read_file(sid, "/tmp/in.txt") == b"data"
    ck = rt.checkpoint(sid)
    clone = rt.restore(ck)
    rt.pause(clone)
    rt.resume(clone)
    rt.delete(clone)
    rt.delete_checkpoint(ck)
    rt.delete(sid)
    assert fake.machines_by_id == {} and fake.snaps == {}


def test_concurrent_creates(backend):
    be, fake = backend
    ids, errors = [], []

    def go():
        try:
            ids.append(_create(be))
        except Exception as err:  # pragma: no cover
            errors.append(err)

    threads = [threading.Thread(target=go) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert len(set(ids)) == 8
    assert len({name for name, _ in fake.creates}) == 8


# ---------------------------------------------------------------------------
# Leaks, wrong deletes and limits
# ---------------------------------------------------------------------------


def test_create_whose_answer_was_lost_deletes_the_machine(backend):
    be, fake = backend
    fake.lose_create_answer = True
    with pytest.raises(SandboxCreationError):
        _create(be)
    # Found by the name this call chose, and deleted.
    assert fake.deleted == ["m-1"]
    assert fake.machines_by_id == {}


def test_restore_whose_answer_was_lost_deletes_the_machine(backend):
    be, fake = backend
    sid = _create(be)
    ck = be.checkpoint_sandbox(sid)["checkpoint_path"]
    fake.lose_create_answer = True
    with pytest.raises(SandboxError):
        be.restore_sandbox(ck)
    assert list(fake.machines_by_id) == [sid]


def test_auth_failure_looks_nothing_up(backend):
    be, fake = backend
    fake.fail_create = AuthenticationError("bad key")
    fake.machines.get = lambda *a, **k: pytest.fail("looked up a machine")
    with pytest.raises(SandboxCreationError):
        _create(be)


def test_snapshot_whose_answer_was_lost_is_deleted(backend):
    be, fake = backend
    sid = _create(be)
    fake.lose_snapshot_answer = True
    with pytest.raises(SandboxError):
        be.checkpoint_sandbox(sid)
    assert fake.snaps == {}
    assert be.get_status(sid) == SandboxStatus.RUNNING


@pytest.mark.parametrize("name", ["prod-base", "my-workspace", "ray-sandbox-ckpt-x"])
def test_delete_checkpoint_refuses_other_snapshots(backend, name):
    be, fake = backend
    fake.snaps[name] = {"container": None, "labels": {}, "status": "ready"}
    with pytest.raises(SandboxError, match="isn't one that checkpoint"):
        be.delete_checkpoint(f"boxd://{name}")
    assert name in fake.snaps


def test_copied_checkpoint_dir_keeps_the_original_snapshot(backend, tmp_path):
    import shutil

    be, fake = backend
    sid = _create(be)
    first = tmp_path / "a"
    be.checkpoint_sandbox(sid, str(first))
    shutil.copytree(first, tmp_path / "b")
    be.checkpoint_sandbox(sid, str(tmp_path / "b"))
    # The copy named the first checkpoint's snapshot: it stays.
    assert fake.snapshot_deletes == []
    assert len(fake.snaps) == 2
    assert be.get_status(be.restore_sandbox(str(first))) == SandboxStatus.RUNNING


def test_leave_running_false_keeps_the_checkpoint_when_the_delete_fails(backend):
    be, fake = backend
    sid = _create(be)
    fake.fail_delete = OSError("connection reset")
    ck = be.checkpoint_sandbox(sid, leave_running=False)["checkpoint_path"]
    fake.fail_delete = None
    assert str(ck).startswith("boxd://")
    assert len(fake.snaps) == 1
    assert be.get_status(be.restore_sandbox(ck)) == SandboxStatus.RUNNING


@pytest.mark.parametrize(
    "stdout,stderr",
    [
        (b"svc is not running; see /var/log/ray-sandbox.log\n", b""),
        (b"", b"Error: No such container: ray-sandbox\n"),
        (b"", b"\nray-sandbox-gone:not-this-call\n"),
    ],
)
def test_command_output_is_never_read_as_a_missing_container(backend, stdout, stderr):
    be, fake = backend
    sid = _create(be)
    fake.command_handler = lambda m, o, argv, t, c: (125, stdout, stderr)
    r = be.exec_command(sid, "x")
    assert (r.exit_code, r.stdout.encode(), r.stderr.encode()) == (125, stdout, stderr)


def test_restore_refuses_limits_its_machine_cant_hold(backend):
    be, fake = backend
    sid = _create(be, cpu=1, memory="1Gi")  # a 1x4 machine
    ck = be.checkpoint_sandbox(sid)["checkpoint_path"]
    snap = next(iter(fake.snaps.values()))
    snap["size"] = (1, 4 * 2**30)
    creates = len(fake.creates)
    for options in ({"memory": "16Gi"}, {"cpu": 2}):
        with pytest.raises(SandboxError, match="can't hold"):
            be.restore_sandbox(ck, **options)
    assert len(fake.creates) == creates
    be.restore_sandbox(ck, cpu=1, memory="3Gi")


def test_base_snapshot_must_hold_the_limits():
    be, fake = make_fake(BoxdSettings(client_factory="unused:unused", snapshot="base"))
    fake.snaps["base"] = {
        "container": None,
        "labels": {},
        "status": "ready",
        "size": (1, 4 * 2**30),
    }
    with pytest.raises(SandboxCreationError, match="can't hold"):
        _create(be, memory="8Gi")
    assert fake.creates == []


@pytest.mark.parametrize(
    "cap", ["CAP_NET_ADMIN", "SYS_ADMIN", "CAP_SYS_PTRACE", "SYS_MODULE", "BPF"]
)
def test_public_sandbox_refuses_capabilities_that_leave_its_ruleset(backend, cap):
    be, fake = backend
    with pytest.raises(SandboxCreationError, match='network="public"'):
        _create(be, network="public", capabilities=["CAP_CHOWN", cap])
    assert fake.creates == []


def test_none_sandbox_machine_reaches_nothing(backend):
    be, fake = backend
    sid = _create(be, capabilities=["CAP_SYS_ADMIN"])
    machine = fake.machines_by_id[sid]
    assert machine.egress_allow == ["none"]
    # A restored machine gets it again.
    clone = be.restore_sandbox(be.checkpoint_sandbox(sid)["checkpoint_path"])
    assert fake.machines_by_id[clone].egress_allow == ["none"]


@pytest.mark.parametrize("network", ["public", "host"])
def test_other_networks_keep_machine_egress(backend, network):
    be, fake = backend
    sid = _create(be, network=network)
    assert fake.machines_by_id[sid].egress_allow == []


def test_machines_never_hibernate_on_their_own(backend):
    be, fake = backend
    sid = _create(be)
    clone = be.restore_sandbox(be.checkpoint_sandbox(sid)["checkpoint_path"])
    for mid in (sid, clone):
        assert fake.machines_by_id[mid].auto_hibernate == 0


def test_ttl_is_the_machines_deadline_too(backend):
    be, fake = backend
    _create(be, ttl_seconds=90)
    _create(be)
    assert fake.creates[0][1]["delete_after"] == 90
    assert "delete_after" not in fake.creates[1][1]


def test_image_that_looks_like_an_option_is_refused(backend):
    be, fake = backend
    with pytest.raises(SandboxCreationError, match="image"):
        be.create_sandbox(SandboxConfig(image="--privileged"))


def test_resume_refuses_a_stopped_machine(backend):
    be, fake = backend
    sid = _create(be)
    fake.machines_by_id[sid].status = "stopped"
    with pytest.raises(SandboxError, match="stopped"):
        be.resume_sandbox(sid)


def test_infinite_timeout_means_none(backend):
    be, fake = backend
    sid = _create(be)
    be.exec_command(sid, "true", timeout=float("inf"))
    _, _, args, call_timeout = fake.execs[-1]
    assert args[1] == "0" and call_timeout is None


def test_restore_compares_capabilities_by_name(backend):
    be, _ = backend
    sid = _create(be, capabilities=["CAP_NET_RAW"])
    ck = be.checkpoint_sandbox(sid)["checkpoint_path"]
    be.restore_sandbox(ck, capabilities=["NET_RAW"])


# ---------------------------------------------------------------------------
# The machine-side helper itself, against a stub docker
# ---------------------------------------------------------------------------

_STUB_DOCKER = r"""#!/bin/bash
# A stand-in for docker: "exec" runs the command here, after its options.
# Like docker exec without a TTY, it returns stdout and stderr as separate
# streams, so their relative order is lost (stderr comes back first).
state=$(dirname "$0")/running
case $1 in
exec)
    shift
    while [ "$1" != ray-sandbox ]; do
        case $1 in
            -e) export "$2"; shift 2 ;;
            -i) shift ;;
            *) shift 2 ;;
        esac
    done
    shift
    [ "$(cat "$state")" = true ] || { echo "Error: container not running" >&2; exit 1; }
    out=$(mktemp) err=$(mktemp)
    "$@" >"$out" 2>"$err"
    rc=$?
    cat "$err" >&2
    cat "$out"
    rm -f "$out" "$err"
    exit $rc
    ;;
inspect)
    cat "$state"
    ;;
esac
"""


@pytest.fixture
def helper(tmp_path, monkeypatch):
    """Run ``_HELPER`` with bash, a stub docker and a sudo that just runs."""
    if shutil_which("bash") is None:
        pytest.skip("needs bash")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "docker").write_text(_STUB_DOCKER)
    (bin_dir / "sudo").write_text('#!/bin/sh\n[ "$1" = -n ] && shift\nexec "$@"\n')
    for name in ("docker", "sudo"):
        (bin_dir / name).chmod(0o755)
    (bin_dir / "running").write_text("true")
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")

    def run(*args, timeout=30):
        import subprocess

        proc = subprocess.run(
            ["bash", "-c", boxd_backend._HELPER, "ray-sandbox", *args],
            capture_output=True,
            timeout=timeout,
        )
        return proc.returncode, proc.stdout, proc.stderr

    run.bin_dir = bin_dir
    return run


def shutil_which(name):
    import shutil

    return shutil.which(name)


def test_helper_exec_status_and_streams(helper):
    code, out, err = helper(
        "exec", "id1", "0", "0", "ray-sandbox", "sh", "-c", "echo o; echo e >&2; exit 3"
    )
    assert (code, out, err) == (3, b"o\n", b"e\n")
    argv = boxd_backend._combined_argv(["sh", "-c", "echo a; echo b >&2; echo c"])
    code, out, err = helper("exec", "id2", "0", "1", "ray-sandbox", *argv)
    assert (code, out, err) == (0, b"a\nb\nc\n", b"")


def test_helper_timeout_kills_the_command_and_its_children(helper, tmp_path):
    exec_id = "e" * 32
    code, out, err = helper(
        "exec",
        exec_id,
        "1",
        "0",
        "-e",
        f"{EXEC_ID_ENV}={exec_id}",
        "ray-sandbox",
        "sh",
        "-c",
        f"sleep 120 & echo $! > {tmp_path}/child; sleep 121",
    )
    assert code == 124
    assert err.rstrip().endswith(f"ray-sandbox-timeout:{exec_id}".encode())
    child = int((tmp_path / "child").read_text())
    for _ in range(50):
        if not os.path.exists(f"/proc/{child}"):
            break
        time.sleep(0.1)
    assert not os.path.exists(f"/proc/{child}")


def test_helper_reports_a_stopped_container(helper):
    (helper.bin_dir / "running").write_text("false")
    code, _, err = helper("exec", "id3", "0", "0", "ray-sandbox", "true")
    assert code == 125
    assert err.rstrip().endswith(b"ray-sandbox-gone:id3")


def test_helper_write(helper, tmp_path):
    staged = tmp_path / "staged"
    staged.write_bytes(b"one")
    target = tmp_path / "deep" / "file"
    assert helper("write", "w1", str(staged), "0", str(target))[0] == 0
    assert target.read_bytes() == b"one" and not staged.exists()
    staged.write_bytes(b"two")
    assert helper("write", "w2", str(staged), "1", str(target))[0] == 0
    assert target.read_bytes() == b"onetwo"


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
