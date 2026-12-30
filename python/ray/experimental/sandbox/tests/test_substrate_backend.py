"""Tests of the Substrate sandbox backend against a fake client.

No cluster and no ate-env-rl SDK needed: ``substrate_fake.py`` (imported
here and in the processes the tests start) stands in for ate-env-api.
"""

import base64
import json
import os
import subprocess
import sys
import threading
import time
import urllib.parse
from pathlib import Path
from types import SimpleNamespace

import pytest

from ray.experimental.sandbox.backend import registry, substrate as sb
from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.backend.checkpoint_utils import (
    CheckpointPath,
    load_checkpoint_manifest,
)
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxFileTooLargeError,
    SandboxNotFoundError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.runtime import SandboxRuntime
from ray.experimental.sandbox.tests import substrate_fake as fake_mod

FACTORY = "ray.experimental.sandbox.tests.substrate_fake:fake_client_factory"
IMAGE = "example.com/repo/img@sha256:" + "ab" * 32
READ_ONE_CMD = 'n=$(wc -c < /etc/passwd) && test "$n" -gt 0 && echo "$n"'
# Options that create and restore can't honor.
UNSUPPORTED_OPTIONS = [
    {"mounts": {"/data": "/data"}},
    {"cidr_allowlist": ["10.0.0.0/8"], "network": "public"},
    {"dns": ["8.8.8.8"], "network": "public"},
    {"capabilities": []},
    {"disk": "10Gi"},
    {"oom_score_adj": 100},
    {"network": "public"},
    {"network": "host"},
]


@pytest.fixture
def fake(tmp_path, monkeypatch):
    for k in list(os.environ):
        if k.lstrip("_").startswith(("RAY_SUBSTRATE_", "SUBSTRATE_")):
            monkeypatch.delenv(k)
    # The backend shares one client per process; give each test a fresh one.
    sb.shutdown()
    sb._init_process_state()
    root = tmp_path / "fake"
    monkeypatch.setenv("SUBSTRATE_FAKE_ROOT", str(root))
    monkeypatch.setenv(sb._CLIENT_FACTORY_ENV, FACTORY)
    monkeypatch.setenv(registry.RAY_SANDBOX_BACKEND_ENV, "substrate")
    # What a deployment sets per worker group: its node's domain and template.
    monkeypatch.setenv("RAY_SUBSTRATE_WORKER_SELECTOR", "ate-env/domain=d70")
    monkeypatch.setenv("RAY_SUBSTRATE_TEMPLATE", "tmpl-n2")
    yield fake_mod.FakeClient(root)
    sb.shutdown()


def _wait_for(pred, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and not pred():
        time.sleep(0.02)
    assert pred()


def _checkpointed(rt, tmp_path, leave_running=False):
    sid = rt.create(image=IMAGE)
    ck = rt.checkpoint(
        sid, checkpoint_path=str(tmp_path / "ck"), leave_running=leave_running
    )
    return sid, ck


# --- configuration ---


def test_settings_defaults_and_placement():
    from_env = sb.SubstrateSettings.from_env
    s = from_env({})
    assert (s.endpoint, s.atespace) == (sb.DEFAULT_ENDPOINT, sb.DEFAULT_ATESPACE)
    assert s.auth_token is None and s.client_factory is None
    assert (s.worker_selector, s.template) == (None, None)
    s = from_env({"RAY_SUBSTRATE_WORKER_SELECTOR": "ate-env/domain=d3, p=x"})
    assert (s.worker_selector, s.template) == ({"ate-env/domain": "d3", "p": "x"}, None)
    s = from_env(
        {"RAY_SUBSTRATE_WORKER_SELECTOR": '{"a": "b"}', "RAY_SUBSTRATE_TEMPLATE": "t"}
    )
    assert (s.worker_selector, s.template) == ({"a": "b"}, "t")
    with pytest.raises(ValueError):
        from_env({"RAY_SUBSTRATE_WORKER_SELECTOR": "nonsense"})


def test_create_with_no_settings_sends_no_template_or_selector(
    fake, tmp_path, monkeypatch
):
    for k in (
        "RAY_SUBSTRATE_WORKER_SELECTOR",
        "RAY_SUBSTRATE_TEMPLATE",
    ):
        monkeypatch.delenv(k)
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    (create,) = fake.ops("create")
    assert create["template"] is None and create["selector"] == {}
    assert sid.startswith("rsb-")
    ck = rt.checkpoint(sid, checkpoint_path=str(tmp_path / "ck"), leave_running=False)
    assert rt.restore(ck) != sid
    assert fake.ops("fork")[0]["selector"] == {}


def test_settings_tokens_and_modes(tmp_path):
    from_env = sb.SubstrateSettings.from_env
    tokens = {"RAY_SUBSTRATE_AUTH_TOKEN": "t0"}
    # Stripped, as from a Secret; blank after stripping counts as unset.
    assert from_env({"RAY_SUBSTRATE_AUTH_TOKEN": "t0\n"}).auth_token == "t0"
    assert from_env({"RAY_SUBSTRATE_AUTH_TOKEN": " \n"}).auth_token is None
    f = tmp_path / "token"
    f.write_text("from-file\n")
    assert (
        from_env({**tokens, "RAY_SUBSTRATE_AUTH_TOKEN_FILE": str(f)}).auth_token
        == "from-file"
    )
    with pytest.raises(ValueError, match="SUSPEND_MODE"):
        from_env({"RAY_SUBSTRATE_SUSPEND_MODE": "async"})
    assert from_env({"RAY_SUBSTRATE_RPC_TIMEOUT_S": "7"}).rpc_timeout == 7.0


def test_status_mapping():
    status = fake_mod.EnvironmentStatus
    assert sb._sandbox_status(status.RUNNING) == SandboxStatus.RUNNING
    assert sb._sandbox_status(status.SUSPENDED) == SandboxStatus.PAUSED
    assert sb._sandbox_status(SimpleNamespace(name="PAUSED")) == SandboxStatus.PAUSED
    assert sb._sandbox_status(SimpleNamespace(name="CRASHED")) == SandboxStatus.ERROR


def test_new_sandbox_is_paused_until_its_first_call(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    assert rt.get_status(sid) == SandboxStatus.PAUSED  # Substrate: SUSPENDED
    assert rt.exec(sid, "true").exit_code == 0
    assert rt.get_status(sid) == SandboxStatus.RUNNING


def test_handle_round_trip():
    config = {"env": {"A": "1"}, "shell": "/bin/sh", "cpu": 2.0, "memory": "1Gi"}
    handle = sb._make_handle("space", "env-1", config, "gen1")
    assert handle.startswith("substrate://space/env-1?g=gen1&c=")
    parsed = sb._parse_handle(handle)
    assert parsed["env_id"] == "env-1" and parsed["atespace"] == "space"
    assert parsed["config"] == config and parsed["generation"] == "gen1"
    assert sb._make_handle("space", "env-1", config, "gen2") != handle
    assert sb.handle_info(handle) == {"remote": True, "cpu": 2.0, "memory": "1Gi"}
    assert registry.checkpoint_handle_info(handle) == sb.handle_info(handle)
    assert registry.checkpoint_handle_info("/some/dir") is None
    assert registry.checkpoint_handle_info("other://x") is None
    with pytest.raises(SandboxError, match="Malformed"):
        sb._parse_handle("substrate://nothing")


# --- selection, image manager, optional SDK ---


def test_env_var_selects_substrate_without_an_image_manager(fake):
    rt = SandboxRuntime()
    assert isinstance(rt.backend, sb.SubstrateSandboxBackend)
    assert isinstance(rt.image_manager, sb._NoopImageManager)
    assert rt.image_manager.pull_image(IMAGE) == IMAGE


def test_sdk_missing_is_a_clear_error(monkeypatch):
    monkeypatch.delenv(sb._CLIENT_FACTORY_ENV, raising=False)
    monkeypatch.setattr(sb.importlib.util, "find_spec", lambda name: None)
    with pytest.raises(ImportError, match="pip install ate-env-rl"):
        SandboxRuntime(backend="substrate")


def test_gvisor_default_does_not_import_the_sdk_or_backend():
    code = (
        "import sys, os\n"
        "os.environ.pop('RAY_SANDBOX_BACKEND', None)\n"
        "import ray.experimental.sandbox\n"
        "from ray.experimental.sandbox.runtime import SandboxRuntime\n"
        "from ray.experimental.sandbox.backend.gvisor import GVisorSandboxBackend\n"
        "assert isinstance(SandboxRuntime().backend, GVisorSandboxBackend)\n"
        "bad = [m for m in sys.modules if m.startswith('ate_env_rl')\n"
        "       or m == 'ray.experimental.sandbox.backend.substrate']\n"
        "assert not bad, bad\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True, timeout=120)


@pytest.mark.parametrize(
    "knob, match",
    [
        # A server without ForkEnvironment.
        (("SUBSTRATE_FAKE_FEATURES", "egress_policy"), "'fork_environment' feature"),
        # An SDK without it: names what to install.
        (("SUBSTRATE_FAKE_FORKLESS", "1"), r"no Client\.fork.*newer than 0\.2\.1"),
    ],
)
def test_without_fork(fake, tmp_path, monkeypatch, knob, match):
    monkeypatch.setenv(*knob)
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    with pytest.raises(SandboxError, match=match) as err:
        rt.restore(ck)
    assert "resume_in_place=True" in str(err.value)
    with pytest.raises(SandboxError, match=match):
        rt.checkpoint(rt.create(image=IMAGE), leave_running=True)
    assert rt.restore(ck, resume_in_place=True) == sid


def test_fork_check_runs_once_per_client(fake, tmp_path):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    for _ in range(3):
        rt.restore(ck)
    assert len(fake.ops("server_info")) == 1


# --- options ---


@pytest.mark.parametrize("option", UNSUPPORTED_OPTIONS)
def test_unsupported_options_fail_closed(fake, option):
    with pytest.raises(SandboxCreationError, match="can't honor"):
        SandboxRuntime().create(image=IMAGE, **option)
    assert not fake.ops("create")


def test_docker_default_capabilities_count_as_unset(fake):
    from ray.experimental.sandbox.config import DOCKER_DEFAULT_CAPABILITIES

    rt = SandboxRuntime()
    caps = list(reversed(DOCKER_DEFAULT_CAPABILITIES))
    assert rt.exec(rt.create(image=IMAGE, capabilities=caps), "true").exit_code == 0
    with pytest.raises(SandboxCreationError, match="capabilities"):
        rt.create(image=IMAGE, capabilities=caps + ["SYS_ADMIN"])


def test_sandbox_host_creates_on_substrate(fake):
    import asyncio

    host_mod = pytest.importorskip("ray.experimental.sandbox.http.host")
    host = host_mod.SandboxHost(
        sandbox_id="sb-substrate0001",
        spec={
            "image": IMAGE,
            "env": {"A": "1"},
            "network": "none",
            "rootless": True,
            "cpu_limit": 64.0,  # no local cgroup check on this backend
            "memory_limit_mb": 1024,
        },
        settings={},
    )

    async def boot():
        await host.boot()
        return await host.describe()

    info = asyncio.run(boot())
    assert info["status"] == "running", info["error"]
    (create,) = fake.ops("create")
    assert create["image"] == IMAGE


def test_ignored_options_are_accepted(fake):
    rt = SandboxRuntime()
    sid = rt.create(
        image=IMAGE,
        cpu=2.0,
        memory="4Gi",
        rootless=False,
        network="none",
        _oci_spec_transform_fn=lambda spec: spec,
    )
    assert rt.exec(sid, ["/bin/sh", "-c", "true"]).exit_code == 0


def test_string_commands_use_the_configured_shell(fake):
    rt = SandboxRuntime()
    default = rt.create(image=IMAGE)
    assert rt.exec(default, "echo $0").stdout.strip() == "/bin/bash"
    custom = rt.create(image=IMAGE, shell="/bin/sh")
    assert rt.exec(custom, "echo $0").stdout.strip() == "/bin/sh"
    assert rt.exec(custom, "echo $0", shell="/bin/bash").stdout.strip() == "/bin/bash"


# --- checkpoints and restores ---


def test_restore_copies_by_default(fake, tmp_path):
    rt = SandboxRuntime()
    sid = rt.create(
        image=IMAGE, cpu=2.0, memory="4Gi", env={"FOO": "bar"}, workdir="/tmp"
    )
    (create,) = fake.ops("create")
    assert create["selector"] == {"ate-env/domain": "d70"}
    assert create["template"] == "tmpl-n2" and create["image"] == IMAGE
    rt.write_file(sid, "/tmp/state", "step1")
    ck = rt.checkpoint(sid, checkpoint_path=str(tmp_path / "ck"), leave_running=False)
    assert isinstance(ck, CheckpointPath) and str(ck) == str(tmp_path / "ck")
    assert ck.remote is False and ck.cpu == 2.0 and ck.memory == "4Gi"
    assert fake.ops("suspend")[0]["mode"] == 2  # LOCAL

    # The checkpoint owns the sandbox now.
    with pytest.raises(SandboxNotFoundError, match="belongs to its checkpoint"):
        rt.exec(sid, "true")
    rt.delete(sid)
    assert sid in fake.live()

    copies = [rt.restore(ck) for _ in range(3)]
    assert len(set(copies)) == 3 and sid not in copies
    for c in copies:
        assert rt.read_file(c, "/tmp/state") == b"step1"
        assert rt.exec(c, "echo $FOO").stdout.strip() == "bar"
    assert fake.ops("fork")[0]["selector"] == {"ate-env/domain": "d70"}
    rt.write_file(copies[0], "/tmp/state", "changed")
    assert rt.read_file(rt.restore(ck), "/tmp/state") == b"step1"
    rt.delete(copies[0])  # only that copy
    assert {sid, *copies[1:]} <= fake.live() and copies[0] not in fake.live()

    rt.delete_checkpoint(ck)
    assert sid not in fake.live()
    assert not os.path.exists(ck)  # files too
    with pytest.raises(SandboxError, match="No Substrate checkpoint"):
        rt.restore(ck)


def test_leave_running_checkpoint_is_a_snapshot(fake, tmp_path):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    rt.write_file(sid, "/tmp/state", "before")
    ck = rt.checkpoint(sid, checkpoint_path=str(tmp_path / "ck"), leave_running=True)
    assert not fake.ops("suspend")  # the copy is born suspended
    rt.write_file(sid, "/tmp/state", "after")  # the sandbox keeps running
    assert rt.read_file(rt.restore(ck), "/tmp/state") == b"before"
    resumed = rt.restore(ck, resume_in_place=True)
    assert resumed != sid
    assert rt.read_file(resumed, "/tmp/state") == b"before"
    rt.delete(sid)
    assert rt.read_file(resumed, "/tmp/state") == b"before"


def test_resume_in_place_is_single_use_and_rpc_free(fake, tmp_path):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    n_ops = len(fake.ops())
    assert rt.restore(ck, resume_in_place=True) == sid
    assert len(fake.ops()) == n_ops  # woken by its next call
    with pytest.raises(SandboxError, match="already resumed"):
        rt.restore(ck, resume_in_place=True)
    with pytest.raises(SandboxError, match="already resumed"):
        rt.restore(ck)
    assert rt.exec(sid, "true").exit_code == 0  # usable again
    assert rt.get_status(sid) == SandboxStatus.RUNNING
    rt.checkpoint(sid, checkpoint_path=str(ck), leave_running=False)
    assert rt.restore(ck, resume_in_place=True) == sid
    rt.delete(sid)
    assert rt.get_status(sid) == SandboxStatus.TERMINATED


def test_new_checkpoint_at_a_path_replaces_the_old(fake, tmp_path):
    rt = SandboxRuntime()
    first, ck = _checkpointed(rt, tmp_path)
    op = Path(fake.root) / "ate-env" / f"{first}.op"
    op.touch()  # busy, as with a copy's fork: its delete retries
    threading.Timer(0.5, op.unlink).start()
    second = rt.create(image=IMAGE)
    rt.checkpoint(second, checkpoint_path=str(ck), leave_running=False)
    _wait_for(lambda: first not in fake.live())
    assert fake.ops("delete_aborted")
    assert rt.restore(ck, resume_in_place=True) == second


def test_manifest_for_top_level_restore(fake, tmp_path):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, cpu=1.0, memory="1Gi")
    ck = rt.checkpoint(
        sid, checkpoint_path=str(tmp_path / "ck"), leave_running=False, remote=True
    )
    manifest, state_dir = load_checkpoint_manifest(str(ck))
    assert os.path.isdir(state_dir)
    assert manifest["remote"] is True and ck.remote is True
    assert manifest["config"]["cpu"] == 1.0 and manifest["config"]["memory"] == "1Gi"
    assert manifest["backend"] == "substrate"
    assert manifest["substrate"]["env_id"] == sid
    assert ck.node_id == manifest["node_id"]
    # restore ignores remote; it works on any node that can read the path.
    assert rt.restore(str(ck), remote=False) != sid


def test_handle_checkpoint(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, env={"FOO": "bar"}, shell="/bin/sh")
    handle = rt.checkpoint(sid, leave_running=False)
    assert isinstance(handle, CheckpointPath) and handle.remote is True
    assert handle.startswith(f"substrate://ate-env/{sid}?g=")
    sb._meta.clear()  # as in another process: only the handle is left
    sb._retired.clear()
    copy = rt.restore(handle)
    assert rt.exec(copy, "echo $FOO $0").stdout.split() == ["bar", "/bin/sh"]
    assert rt.restore(handle, resume_in_place=True) == sid
    with pytest.raises(SandboxError, match="already resumed"):
        rt.restore(handle)
    other = rt.checkpoint(rt.create(image=IMAGE), leave_running=False)
    rt.delete_checkpoint(other)
    with pytest.raises(SandboxError, match="was deleted"):
        rt.restore(other)


def test_restore_errors(fake, tmp_path):
    rt = SandboxRuntime()
    with pytest.raises(SandboxError, match="No Substrate checkpoint"):
        rt.restore(str(tmp_path / "nope"))
    other = tmp_path / "other"
    other.mkdir()
    (other / "manifest.json").write_text('{"version": "1.0", "backend": "substrate"}')
    with pytest.raises(SandboxError, match="No Substrate checkpoint"):
        rt.restore(str(other))


def test_files_env_timeout_and_errors(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, env={"FOO": "bar"})
    rt.write_file(sid, "/tmp/a", "hello")
    rt.write_file(sid, "/tmp/a", b" world", append=True)
    assert rt.read_file(sid, "/tmp/a") == b"hello world"
    assert rt.exec(sid, "echo $FOO").stdout.strip() == "bar"
    assert rt.exec(sid, "exit 3").exit_code == 3
    with pytest.raises(SandboxTimeoutError):
        rt.exec(sid, "sleep 5", timeout=0.2)
    rt.pause(sid)
    assert rt.get_status(sid) == SandboxStatus.PAUSED
    rt.resume(sid)
    assert rt.exec(sid, "true").exit_code == 0
    rt.delete(sid)
    with pytest.raises(SandboxError):
        rt.exec(sid, "true")


def test_many_threads(fake, tmp_path, monkeypatch):
    n = 16
    barrier = threading.Barrier(n)
    errors, ids = [], []

    def worker(i):
        try:
            rt = SandboxRuntime()
            barrier.wait()
            sid = rt.create(image=IMAGE)
            ck = rt.checkpoint(
                sid, checkpoint_path=str(tmp_path / f"t{i}"), leave_running=False
            )
            assert rt.restore(ck, resume_in_place=True) == sid
            assert rt.exec(sid, f"echo {i}").stdout.strip() == str(i)
            rt.delete(sid)
            ids.append(sid)
        except BaseException as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    [t.start() for t in threads]
    [t.join(120) for t in threads]
    assert not errors, errors[:3]
    assert len(set(ids)) == n
    assert [t.name for t in threading.enumerate()].count("ray-substrate-backend") == 1


def test_concurrent_resumes_use_the_checkpoint_once(fake, tmp_path):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    barrier = threading.Barrier(16)
    results, errors = [], []

    def go():
        barrier.wait()
        try:
            results.append(rt.restore(ck, resume_in_place=True))
        except SandboxError as e:
            errors.append(e)

    threads = [threading.Thread(target=go) for _ in range(16)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert results == [sid] and len(errors) == 15


# --- concurrent copies serialize through ABORTED retries ---


def _copies_in_threads(rt, ck, n):
    barrier = threading.Barrier(n)
    out, errors = [], []

    def branch():
        try:
            barrier.wait()
            out.append(rt.restore(ck))
        except BaseException as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=branch) for _ in range(n)]
    [t.start() for t in threads]
    [t.join(60) for t in threads]
    assert not errors, errors
    return out


@pytest.mark.parametrize("handle", [False, True])
def test_concurrent_copies_from_threads_all_succeed(
    fake, tmp_path, monkeypatch, handle
):
    monkeypatch.setenv("SUBSTRATE_FAKE_LATENCY_S", "0.2")
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    path = None if handle else str(tmp_path / "ck")
    ck = rt.checkpoint(sid, checkpoint_path=path, leave_running=False)
    out = _copies_in_threads(rt, ck, 6)
    forks = fake.ops("fork")
    assert len(set(out)) == 6
    assert len(forks) == 6 and all(f["count"] == 1 for f in forks)
    assert fake.ops("fork_aborted")  # they collided, and retried
    assert fake.live() == {sid, *out}


def test_aborted_until_the_deadline_is_a_clear_error(fake, tmp_path, monkeypatch):
    monkeypatch.setattr(sb, "_GRACE_S", 5.0)
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    op = Path(fake.root) / "ate-env" / f"{sid}.op"
    op.touch()  # another operation holds the source
    threading.Timer(0.3, op.unlink).start()
    copy = rt.restore(ck, timeout_seconds=1.0)  # waits it out
    assert fake.ops("fork_aborted") and len(fake.ops("fork")) == 1
    op.touch()  # held for good
    t0 = time.monotonic()
    with pytest.raises(SandboxError, match="stayed busy") as err:
        rt.restore(ck, timeout_seconds=1.0)
    assert "serialized" in str(err.value)
    # Retried for the 1 s timeout, not the timeout plus grace.
    assert time.monotonic() - t0 < 2.5
    assert len(fake.ops("fork_aborted")) > 2
    op.unlink()
    assert fake.live() == {sid, copy}


_CHILD = """
import os, sys, time
from ray.experimental.sandbox.runtime import SandboxRuntime
rt = SandboxRuntime()
ready, go = sys.argv[2], sys.argv[3]
open(ready, "w").close()
deadline = time.monotonic() + 60
while not os.path.exists(go) and time.monotonic() < deadline:
    time.sleep(0.005)
print(rt.restore(sys.argv[1]), flush=True)
"""


def test_concurrent_copies_from_processes_all_succeed(fake, tmp_path, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_FAKE_LATENCY_S", "0.3")
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    go = tmp_path / "go"
    readies = [tmp_path / f"ready{i}" for i in range(4)]
    procs = [
        subprocess.Popen(
            [sys.executable, "-c", _CHILD, str(ck), str(r), str(go)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for r in readies
    ]
    _wait_for(lambda: all(r.exists() for r in readies), timeout=120)
    go.touch()
    outs = []
    for p in procs:
        o, e = p.communicate(timeout=120)
        assert p.returncode == 0, e[-2000:]
        outs.append(o.strip().splitlines()[-1])
    assert len(set(outs)) == 4 and sid not in outs
    assert len(fake.ops("fork")) == 4
    assert fake.live() == {sid, *outs}


def _run_in_fork(body, timeout=60):
    """Run ``body()`` in an os.fork() child; return its exit code."""
    pid = os.fork()
    if pid == 0:  # child
        code = 1
        try:
            code = body()
        finally:
            os._exit(code)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            return os.waitstatus_to_exitcode(status)
        time.sleep(0.05)
    os.kill(pid, 9)
    pytest.fail("the forked child hung")


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
@pytest.mark.filterwarnings("ignore:This process .* is multi-threaded")
def test_os_fork_after_use_fails_fast_in_the_child(fake):
    rt = SandboxRuntime()
    assert rt.exec(rt.create(image=IMAGE), "true").exit_code == 0  # a client

    def child():
        for child_rt in (rt, SandboxRuntime()):  # built before and after
            try:
                child_rt.create(image=IMAGE)
                return 1
            except SandboxError as e:
                if "os.fork()" not in str(e):
                    return 2
        return 0

    # A gRPC channel doesn't survive fork: a clear error, not a crash or hang.
    assert _run_in_fork(child) == 0
    assert rt.exec(rt.create(image=IMAGE), "true").exit_code == 0  # parent too


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
@pytest.mark.filterwarnings("ignore:This process .* is multi-threaded")
def test_os_fork_before_use_works_in_the_child(fake):
    rt = SandboxRuntime()  # no client yet

    def child():
        sid = rt.create(image=IMAGE)
        return 0 if rt.exec(sid, "echo child").stdout.strip() == "child" else 1

    assert _run_in_fork(child) == 0


def test_shutdown_closes_the_loop_and_fails_stale_clients(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    loop, client = sb._loop, rt.backend.client
    sb.shutdown()
    assert client.closed and loop.is_closed()
    assert [t.name for t in threading.enumerate()].count("ray-substrate-backend") == 0
    with pytest.raises(SandboxError, match="shut down"):
        rt.backend._run(client.server_info())  # not on a new loop
    assert SandboxRuntime().exec(sid, "true").exit_code == 0  # a new client works


def test_rpc_timeout_bounds_control_calls_not_exec(fake, monkeypatch):
    import asyncio

    monkeypatch.setenv("RAY_SUBSTRATE_RPC_TIMEOUT_S", "0.3")
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    assert rt.exec(sid, "sleep 1 && echo done").stdout.strip() == "done"
    # SandboxTimeoutError on every Python: concurrent.futures.TimeoutError is
    # not the builtin TimeoutError before 3.11.
    with pytest.raises(SandboxTimeoutError):
        rt.backend._run(asyncio.sleep(5))


def test_checkpoint_refuses_a_non_empty_dir(fake, tmp_path):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    target = tmp_path / "busy"
    target.mkdir()
    (target / "data.txt").write_text("keep me")
    with pytest.raises(SandboxError, match="not empty"):
        rt.checkpoint(sid, checkpoint_path=str(target), leave_running=True)
    assert (target / "data.txt").read_text() == "keep me"


def test_bounded_dict_is_lru():
    d = sb._BoundedDict(cap=2)
    d["a"], d["b"] = 1, 2
    assert d.get("a") == 1  # refreshes a
    d["c"] = 3
    assert "a" in d and "b" not in d and "c" in d


def test_fork_timeout_deletes_the_late_copy(fake, tmp_path, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_FAKE_LATENCY_S", "2.0")
    monkeypatch.setattr(sb, "_GRACE_S", 0.2)
    monkeypatch.setattr(sb, "_EVENTUAL_DELETE_FIRST_S", 0.25)
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    with pytest.raises(SandboxTimeoutError):
        rt.restore(ck, timeout_seconds=0.3)  # the client gives up mid-fork
    (fork,) = fake.ops("fork")
    # The server still makes the copy; the backend deletes it once it exists.
    # (The fake's fork runs on the client's loop, so it may stop with the
    # call: wait for the delete as well.)
    _wait_for(lambda: set(fork["ids"]) & {o["id"] for o in fake.ops("delete")}, 15)
    _wait_for(lambda: fake.live() == {sid}, timeout=15)
    assert rt.restore(ck) not in fork["ids"]


def test_create_timeout_deletes_the_late_environment(fake, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_FAKE_CREATE_LATENCY_S", "1.0")
    monkeypatch.setattr(sb, "_EVENTUAL_DELETE_FIRST_S", 0.25)
    rt = SandboxRuntime()
    with pytest.raises(SandboxCreationError, match="timed out"):
        rt.create(image=IMAGE, timeout_seconds=0.2)  # the client gives up
    (create,) = fake.ops("create")
    # The server still makes the environment after a first delete found
    # nothing; the backend keeps deleting until it is gone.
    _wait_for(lambda: create["id"] in fake.live(), 5)
    _wait_for(lambda: fake.live() == set(), 15)


def test_recheckpoint_during_copy(fake, tmp_path, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_FAKE_LATENCY_S", "0.8")
    rt = SandboxRuntime()
    first = rt.create(image=IMAGE)
    rt.write_file(first, "/tmp/state", "first")
    ck = rt.checkpoint(first, checkpoint_path=str(tmp_path / "ck"), leave_running=False)
    out = []
    t = threading.Thread(target=lambda: out.append(rt.restore(ck)))
    t.start()
    time.sleep(0.2)  # the copy is forking `first`
    second = rt.create(image=IMAGE)
    rt.write_file(second, "/tmp/state", "second")
    rt.checkpoint(second, checkpoint_path=str(ck), leave_running=False)
    t.join(30)
    (copy,) = out  # of the old checkpoint, or of the new one if it was gone
    assert rt.read_file(copy, "/tmp/state") in (b"first", b"second")
    _wait_for(lambda: first not in fake.live())  # replaced: deleted
    assert rt.read_file(rt.restore(ck), "/tmp/state") == b"second"
    assert rt.restore(ck, resume_in_place=True) == second


def test_recheckpoint_and_resume_are_serialized(fake, tmp_path):
    rt = SandboxRuntime()
    first, ck = _checkpointed(rt, tmp_path)
    second = rt.create(image=IMAGE)
    results = []

    def resume():
        try:
            results.append(rt.restore(ck, resume_in_place=True))
        except SandboxError as e:
            results.append(e)

    with rt.backend._checkpoint_lock(str(ck)):  # as a checkpoint write would hold it
        t = threading.Thread(target=resume)
        t.start()
        time.sleep(0.2)
        assert not results  # the resume waits for the lock
    t.join(10)
    assert results == [first]
    rt.checkpoint(second, checkpoint_path=str(ck), leave_running=False)
    assert rt.restore(ck, resume_in_place=True) == second


def test_copy_waiting_on_aborted_stops_when_resumed_in_place(fake, tmp_path):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    op = Path(fake.root) / "ate-env" / f"{sid}.op"
    op.touch()  # the source is busy: the copy retries ABORTED
    errors = []
    t = threading.Thread(target=lambda: _catch(errors, rt.restore, ck))
    t.start()
    time.sleep(0.3)
    assert rt.restore(ck, resume_in_place=True) == sid  # handed out
    op.unlink()
    t.join(30)
    assert len(errors) == 1 and "already resumed" in str(errors[0])
    assert not fake.ops("fork")  # never forked the live sandbox
    assert fake.live() == {sid}


def test_copy_resumed_in_place_during_its_fork_is_deleted(fake, tmp_path, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_FAKE_LATENCY_S", "1.0")
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    errors = []
    t = threading.Thread(target=lambda: _catch(errors, rt.restore, ck))
    t.start()
    time.sleep(0.3)  # the copy is forking
    assert rt.restore(ck, resume_in_place=True) == sid
    t.join(30)
    assert len(errors) == 1 and "used up while it was being copied" in str(errors[0])
    _wait_for(lambda: fake.live() == {sid})


@pytest.mark.parametrize("same_env", [False, True])
def test_copy_during_resume_and_recheckpoint_is_redone(
    fake, tmp_path, monkeypatch, same_env
):
    # While a copy forks the checkpointed sid, sid is resumed in place and
    # changed, and the same sandbox or another one is checkpointed at the
    # path: the copy may hold sid's later state, so it is deleted and the new
    # checkpoint copied instead.
    monkeypatch.setenv("SUBSTRATE_FAKE_LATENCY_S", "1.0")
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    out = []
    t = threading.Thread(target=lambda: out.append(rt.restore(ck, timeout_seconds=10)))
    t.start()
    time.sleep(0.3)  # the copy is forking sid
    assert rt.restore(ck, resume_in_place=True) == sid  # a step...
    rt.write_file(sid, "/tmp/step", "1")
    new = sid if same_env else rt.create(image=IMAGE)
    rt.checkpoint(new, checkpoint_path=str(ck), leave_running=False)  # ...done
    t.join(30)
    (copy,) = out
    assert len(fake.ops("fork")) == 2
    (fork,) = [f for f in fake.ops("fork") if copy in f["ids"]]
    assert fork["id"] == new  # copied from the new checkpoint
    if same_env:
        assert rt.read_file(copy, "/tmp/step") == b"1"
    else:
        with pytest.raises(SandboxError):
            rt.read_file(copy, "/tmp/step")
    _wait_for(lambda: fake.live() == {sid, new, copy})
    assert rt.restore(ck, resume_in_place=True) == new  # the new one is intact


def test_delete_checkpoint_retries_while_a_copy_forks(fake, tmp_path, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_FAKE_LATENCY_S", "1.0")
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    errors = []
    t = threading.Thread(target=lambda: _catch(errors, rt.restore, ck))
    t.start()
    time.sleep(0.3)  # the copy holds the source
    rt.delete_checkpoint(ck)  # ABORTED until the fork ends, then deleted
    t.join(30)
    assert fake.ops("delete_aborted")
    assert not os.path.exists(ck)
    assert len(errors) == 1  # the copy saw its checkpoint go
    _wait_for(lambda: fake.live() == set())


def test_delete_checkpoint_busy_past_its_budget(fake, tmp_path, monkeypatch):
    monkeypatch.setenv("RAY_SUBSTRATE_RPC_TIMEOUT_S", "0.8")
    monkeypatch.setattr(sb, "_EVENTUAL_DELETE_FIRST_S", 0.25)
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    op = Path(fake.root) / "ate-env" / f"{sid}.op"
    op.touch()
    threading.Timer(1.0, op.unlink).start()
    with pytest.raises(SandboxError, match="still retrying"):
        rt.delete_checkpoint(ck)
    assert not os.path.exists(ck)  # not left renamed but undeleted
    _wait_for(lambda: fake.live() == set(), timeout=15)


def _catch(errors, fn, *args):
    try:
        fn(*args)
    except SandboxError as e:
        errors.append(e)


def test_checkpoint_after_delete_tolerates_the_lock_file(fake, tmp_path):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    rt.delete_checkpoint(ck)
    os.makedirs(ck)
    Path(ck, sb.LOCK_FILE).touch()  # what a restore in flight leaves behind
    other = rt.create(image=IMAGE)
    rt.checkpoint(other, checkpoint_path=str(ck), leave_running=False)
    assert rt.restore(ck, resume_in_place=True) == other


def test_sandbox_actor_checkpoint_and_top_level_restore(fake, tmp_path):
    import ray
    import ray.experimental.sandbox as sandbox

    ray.init(num_cpus=4, include_dashboard=False)
    try:
        actor = sandbox.create(IMAGE, cpu=1, memory="256Mi")
        assert ray.get(actor.get_config.remote()).image == IMAGE
        ray.get(actor.write_file.remote("/tmp/state", "kept"))
        for path in (str(tmp_path / "ck"), None):
            ck = ray.get(
                actor.checkpoint.remote(checkpoint_path=path, leave_running=True)
            )
            assert isinstance(ck, CheckpointPath)
            # The CheckpointPath, or its string (a handle after serialization).
            for target in (ck, str(ck)):
                restored = sandbox.restore(target)
                assert ray.get(restored.read_file.remote("/tmp/state")) == b"kept"
    finally:
        ray.shutdown()


@pytest.mark.parametrize("handle", [False, True])
def test_delete_checkpoint_first_in_a_fresh_process(
    fake, tmp_path, monkeypatch, handle
):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    path = None if handle else str(tmp_path / "ck")
    ck = rt.checkpoint(sid, checkpoint_path=path, leave_running=False)
    sb.shutdown()  # as in a fresh process: no client yet
    sb._init_process_state()
    monkeypatch.setenv("RAY_SUBSTRATE_RPC_TIMEOUT_S", "20")
    t0 = time.monotonic()
    SandboxRuntime().delete_checkpoint(ck)  # resolves the client on this thread
    assert time.monotonic() - t0 < 5
    assert fake.live() == set()
    assert handle or not os.path.exists(ck)


def test_client_lookup_on_the_loop_thread_raises(fake):
    settings = sb.SubstrateSettings.from_env()

    async def lookup():
        return sb._shared_client(settings)

    with pytest.raises(SandboxError, match="event loop thread"):
        sb._submit(lookup()).result(10)


@pytest.mark.parametrize("handle", [False, True])
def test_multi_turn_checkpoint_and_resume_in_place(fake, tmp_path, handle):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    path = None if handle else str(tmp_path / "ck")
    seen = []
    for turn in range(3):
        rt.write_file(sid, "/tmp/turn", str(turn))
        ck = rt.checkpoint(sid, checkpoint_path=path, leave_running=False)
        if handle:
            assert ck not in seen  # each turn has its own handle
        seen.append(ck)
        assert rt.restore(ck, resume_in_place=True) == sid
        assert rt.read_file(sid, "/tmp/turn") == str(turn).encode()
    with pytest.raises(SandboxError, match="already resumed"):
        rt.restore(seen[0], resume_in_place=True)
    rt.delete(sid)  # the live sandbox is still deletable
    assert fake.live() == set()


def test_state_lives_in_the_locked_file(fake, tmp_path):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    stale = Path(ck, "manifest.json").read_text()
    assert rt.restore(ck, resume_in_place=True) == sid
    # A stale view of the directory (NFS caches lookups for a few seconds)
    # still shows the manifest; the state under the lock says it was used.
    Path(ck, "manifest.json").write_text(stale)
    with pytest.raises(SandboxError, match="already resumed"):
        rt.restore(ck)
    with pytest.raises(SandboxError, match="already resumed"):
        rt.restore(ck, resume_in_place=True)
    assert not fake.ops("fork")


def test_copy_reads_the_state_under_a_shared_lock(fake, tmp_path):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    out = []
    with rt.backend._checkpoint_lock(str(ck)):  # as a resume would hold it
        t = threading.Thread(target=lambda: out.append(rt.restore(ck)))
        t.start()
        time.sleep(0.3)
        assert not fake.ops("fork")  # the copy waits to read the state
    t.join(30)
    assert len(out) == 1 and out[0] != sid


def test_delete_checkpoint_keeps_a_checkpoint_written_meanwhile(fake, tmp_path):
    rt = SandboxRuntime()
    first, ck = _checkpointed(rt, tmp_path)
    op = Path(fake.root) / "ate-env" / f"{first}.op"
    op.touch()  # the delete retries ABORTED for a while
    threading.Timer(1.0, op.unlink).start()
    t = threading.Thread(target=rt.delete_checkpoint, args=(ck,))
    t.start()
    time.sleep(0.3)
    second = rt.create(image=IMAGE)
    rt.checkpoint(second, checkpoint_path=str(ck), leave_running=False)
    t.join(30)
    assert first not in fake.live()
    assert os.path.exists(Path(ck, "manifest.json"))  # the new one's files
    assert rt.restore(ck, resume_in_place=True) == second


def test_get_config(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, env={"A": "1"}, workdir="/tmp", shell="/bin/sh")
    cfg = rt.backend.get_config(sid)
    assert (cfg.image, cfg.env, cfg.workdir, cfg.shell) == (
        IMAGE,
        {"A": "1"},
        "/tmp",
        "/bin/sh",
    )
    assert rt.get_termination_reason(sid) is None
    rt.delete(sid)
    with pytest.raises(SandboxNotFoundError):
        rt.backend.get_config(sid)


def test_restore_refuses_a_gvisor_checkpoint(fake, tmp_path):
    ckpt = tmp_path / "gvisor-ckpt"
    (ckpt / "state").mkdir(parents=True)
    (ckpt / "manifest.json").write_text('{"version": "1.0"}')
    with pytest.raises(SandboxError, match="taken by the gvisor"):
        SandboxRuntime().restore(str(ckpt))


def test_guest_error_while_deleting_is_not_found(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    fake._set_status("ate-env", sid, fake_mod.EnvironmentStatus.DELETING)
    err = rt.backend._guest_error(
        fake_mod.NotFoundError("being deleted"), sid, SandboxError, "w"
    )
    assert isinstance(err, SandboxNotFoundError)


def test_termination_reason_when_deleted_elsewhere(fake):
    import asyncio

    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    asyncio.run(fake.delete(sid, atespace="ate-env"))  # not through Ray
    assert "deleted outside" in rt.get_termination_reason(sid)


@pytest.mark.parametrize("leave_running", [True, False])
def test_unwoken_checkpoint_without_a_golden_snapshot(
    fake, tmp_path, monkeypatch, leave_running
):
    monkeypatch.setenv("SUBSTRATE_FAKE_NO_GOLDEN", "1")
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)  # never woken
    ck = rt.checkpoint(
        sid, checkpoint_path=str(tmp_path / "ck"), leave_running=leave_running
    )
    copy = rt.restore(ck)
    assert rt.exec(copy, "true").exit_code == 0
    # Refused once (no snapshot), woken with one command, forked again.
    assert len(fake.ops("fork_no_snapshot")) == 1
    assert len(fake.ops("fork")) == (2 if leave_running else 1)


def test_top_level_restore_accepts_a_handle_string(fake, monkeypatch):
    import ray.experimental.sandbox as sandbox

    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, cpu=2.0, memory="1Gi")
    handle = rt.checkpoint(sid, leave_running=False)
    calls = []

    class FakeActor:
        @staticmethod
        def options(**opts):
            calls.append(opts)
            return SimpleNamespace(remote=lambda **kw: calls.append(kw) or "actor")

    monkeypatch.setattr(sandbox, "Sandbox", FakeActor)
    assert sandbox.restore(str(handle)) == "actor"
    opts, kwargs = calls
    assert opts["num_cpus"] == 2.0 and opts["memory"] == 1 << 30
    assert "scheduling_strategy" not in opts  # restores on any node
    assert kwargs["restore_from"] == str(handle)


def test_missing_file_is_not_a_missing_sandbox(fake):
    import asyncio

    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    with pytest.raises(SandboxError) as err:
        rt.read_file(sid, "/tmp/nope")
    assert not isinstance(err.value, SandboxNotFoundError)
    asyncio.run(fake.delete(sid, atespace="ate-env"))  # gone: UNIMPLEMENTED
    with pytest.raises(SandboxNotFoundError):
        rt.exec(sid, "true")
    with pytest.raises(SandboxNotFoundError):
        rt.read_file(sid, "/tmp/a")
    with pytest.raises(SandboxNotFoundError):
        rt.write_file(sid, "/tmp/a", "x")


def test_workdir_parity(fake):
    from ray.experimental.sandbox.exceptions import SandboxExecError

    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, workdir="/tmp/wd")  # missing: made on first use
    assert rt.exec(sid, "true").exit_code == 0
    rt.write_file(sid, "rel.txt", "x")  # relative to the workdir
    assert rt.read_file(sid, "/tmp/wd/rel.txt") == b"x"
    assert rt.exec(sid, "cat rel.txt").stdout == "x"
    rt.write_file(sid, "app.txt", "12345")
    rt.write_file(sid, "app.txt", "ABC", append=True)
    assert rt.read_file(sid, "app.txt") == b"12345ABC"
    mkdirs = [o for o in fake.ops("start_process") if "mkdir -p" in " ".join(o["argv"])]
    assert len(mkdirs) == 1  # one extra call, on the first command only
    # A missing program: the probe finds the workdir there, so no mkdir and
    # no retry of the command.
    with pytest.raises(SandboxExecError, match="no such file"):
        rt.exec(sid, ["/nonexistent-binary"])
    starts = [o["argv"] for o in fake.ops("start_process")]
    assert starts.count(["/nonexistent-binary"]) == 1
    bad = rt.create(image=IMAGE, workdir="/tmp/file/sub")
    rt.write_file(bad, "/tmp/file", "x")  # a file where a directory must go
    with pytest.raises(SandboxExecError, match="can't create the workdir"):
        rt.exec(bad, "true")


def test_restore_validates_like_create(fake, tmp_path):
    from ray.experimental.sandbox.config import DOCKER_DEFAULT_CAPABILITIES

    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path, leave_running=True)
    other_image = "other@sha256:" + "cd" * 32
    edge_cases = [{"workdir": "rel"}, {"network": ""}, {"capabilities": 123}]
    for bad in [*UNSUPPORTED_OPTIONS, *edge_cases, {"image": other_image}]:
        for resume_in_place in (False, True):
            with pytest.raises(SandboxError, match="can't honor|absolute|of image"):
                rt.restore(ck, resume_in_place=resume_in_place, **bad)
    with pytest.raises(SandboxTimeoutError):
        rt.restore(ck, timeout_seconds=0)
    copy = rt.restore(
        ck,
        network="none",
        capabilities=list(DOCKER_DEFAULT_CAPABILITIES),
        mounts={},
        workdir="/tmp/w2",
        env={"EXTRA": "1"},
        _oci_spec_transform_fn=lambda s: s,
    )
    rt.write_file(copy, "f", "y")  # the workdir override is honored
    assert rt.read_file(copy, "/tmp/w2/f") == b"y"
    assert rt.exec(copy, "echo $EXTRA").stdout.strip() == "1"
    assert rt.restore(ck, resume_in_place=True)  # not used up by those


@pytest.mark.parametrize("leave_running", [True, False])
def test_failed_checkpoint_write_rolls_back(fake, tmp_path, monkeypatch, leave_running):
    monkeypatch.setattr(sb, "_EVENTUAL_DELETE_FIRST_S", 0.1)
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)

    def fail(*args, **kwargs):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(rt.backend, "_write_checkpoint", fail)
    with pytest.raises(OSError):
        rt.checkpoint(
            sid, checkpoint_path=str(tmp_path / "ck"), leave_running=leave_running
        )
    assert rt.exec(sid, "true").exit_code == 0  # still this runtime's
    _wait_for(lambda: fake.live() == {sid})  # no copy left behind
    rt.delete(sid)
    assert fake.live() == set()


def test_exec_streams_raw_bytes_and_runs_lists_verbatim(fake):
    from ray.experimental.sandbox.exceptions import SandboxExecError

    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    res = rt.exec(sid, r"printf '\200\201\376\377'", combine_output=True)
    assert res.output == b"\x80\x81\xfe\xff"
    res = rt.exec(
        sid, "echo a; sleep 0.2; echo b >&2; sleep 0.2; echo c", combine_output=True
    )
    assert res.output == b"a\nb\nc\n"  # in the order written
    res = rt.exec(sid, "echo out; echo err >&2")
    assert (res.stdout, res.stderr) == ("out\n", "err\n")
    with pytest.raises(SandboxExecError):
        rt.exec(sid, ["FOO=1"])  # not shell syntax: no such program
    assert rt.exec(sid, ["printf", "%s", "a b"]).stdout == "a b"
    assert rt.exec(sid, ["printf", "%s", 3]).stdout == "3"  # items become strings


def test_resume_of_a_checkpointed_sandbox_raises(fake, tmp_path):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    with pytest.raises(SandboxNotFoundError, match="belongs to its checkpoint"):
        rt.resume(sid)


_REAL_GRPC_FORK = """
import os, subprocess, sys, textwrap, time
SERVER = textwrap.dedent('''
    import grpc
    from concurrent import futures
    from ate_env_rl._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc

    class Servicer(env_pb2_grpc.EnvironmentServiceServicer):
        def GetServerInfo(self, request, context):
            return env_pb2.GetServerInfoResponse(server="t", version="0")

    server = grpc.server(futures.ThreadPoolExecutor(2))
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(Servicer(), server)
    print(server.add_insecure_port("127.0.0.1:0"), flush=True)
    server.start()
    server.wait_for_termination()
''')
server = subprocess.Popen([sys.executable, "-c", SERVER], stdout=subprocess.PIPE)
try:
    port = int(server.stdout.readline())
    from ray.experimental.sandbox.backend import substrate as sb
    settings = sb.SubstrateSettings(endpoint=f"127.0.0.1:{port}")
    backend = sb.SubstrateSandboxBackend(settings=settings)
    info = lambda: backend._run(backend.client.server_info())  # noqa: E731
    info()  # a real grpc.aio call: the channel is in use
    pid = os.fork()
    if pid == 0:
        try:
            info()
            os._exit(3)
        except sb.SandboxError as e:
            os._exit(0 if "os.fork()" in str(e) else 4)
        except BaseException:
            os._exit(5)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            print("child", os.waitstatus_to_exitcode(status), flush=True)
            break
        time.sleep(0.05)
    else:
        os.kill(pid, 9)
        print("child hung", flush=True)
finally:
    server.kill()
"""


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_os_fork_after_a_real_grpc_call_fails_fast_in_the_child():
    # The real SDK and a real grpc.aio channel (the fake has none): the child
    # must not destroy the inherited channel, which crashes or hangs it.
    pytest.importorskip("ate_env_rl._gen.ateenv.v1alpha.env_pb2_grpc")
    for _ in range(3):  # the crash was intermittent
        out = subprocess.run(
            [sys.executable, "-c", _REAL_GRPC_FORK],
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert "child 0" in out.stdout, (out.stdout, out.stderr[-3000:])


def test_relative_paths_without_workdir_resolve_against_root(fake, monkeypatch):
    # The guest resolves relative paths against the image's WORKDIR, and
    # commands without a workdir run in /: an append must not truncate.
    # (The fake runs commands on the host, so the append's size probe can't
    # see /rel.txt here; the paths sent show the resolution.)
    monkeypatch.setenv("SUBSTRATE_FAKE_IMAGE_WORKDIR", "/tmp/app")
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    rt.write_file(sid, "rel.txt", "12345")
    assert rt.read_file(sid, "/rel.txt") == b"12345"
    assert rt.read_file(sid, "rel.txt") == b"12345"
    with pytest.raises(SandboxError):
        rt.read_file(sid, "/tmp/app/rel.txt")  # not the image's WORKDIR
    assert [o["path"] for o in fake.ops("write_file")] == ["/rel.txt"]


def test_append_follows_symlinks_and_ignores_the_sandbox_path(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, env={"PATH": "/nonexistent"})
    rt.write_file(sid, "/tmp/data", "0123456789ABCDEFGHIJ")
    rt.exec(sid, ["/bin/ln", "-s", "/tmp/data", "/tmp/link"])
    rt.write_file(sid, "/tmp/link", "XYZ", append=True)
    assert rt.read_file(sid, "/tmp/data") == b"0123456789ABCDEFGHIJXYZ"
    rt.write_file(sid, "/tmp/new", "a", append=True)  # missing: empty
    assert rt.read_file(sid, "/tmp/new") == b"a"


def test_append_fails_rather_than_truncate(fake, monkeypatch):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    rt.write_file(sid, "/tmp/data", "keep")
    monkeypatch.setattr(sb, "_SYSTEM_PATH", "/nonexistent")  # no stat
    with pytest.raises(SandboxError, match="can't read the file's size"):
        rt.write_file(sid, "/tmp/data", "x", append=True)
    assert rt.read_file(sid, "/tmp/data") == b"keep"


@pytest.mark.parametrize("limit", [-1, -2])
def test_substrate_rejects_negative_byte_limits_before_rpc(fake, monkeypatch, limit):
    rt = SandboxRuntime()
    monkeypatch.setattr(
        rt._backend, "_check_live", lambda *_: pytest.fail("unexpected lookup")
    )
    with pytest.raises(ValueError, match="max_output_bytes"):
        rt.exec("sandbox", ["true"], max_output_bytes=limit)
    with pytest.raises(ValueError, match="max_bytes"):
        rt.read_file("sandbox", "/tmp/output", max_bytes=limit)


@pytest.mark.parametrize("combine_output", [False, True])
def test_exec_keeps_at_most_max_output_bytes(fake, combine_output):
    """Output over the cap is dropped as it streams in, past one byte that
    tells the caller it was cut, per stream or for the combined output."""
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    code = "import os; os.write(1, b'A' * 100); os.write(2, b'B' * 100)"
    # Not sys.executable: the fake rewrites /tmp/ paths in commands.
    result = rt.exec(
        sid,
        ["python3", "-c", code],
        combine_output=combine_output,
        max_output_bytes=10,
    )
    if combine_output:
        assert len(result.output) == 11
        assert set(result.output) <= set(b"AB")
    else:
        assert (result.stdout, result.stderr) == ("A" * 11, "B" * 11)


def test_capped_read_never_buffers_the_whole_file(fake, monkeypatch):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    path = "/tmp/a file ' with quotes"
    rt.write_file(sid, path, b"1234\x00")

    async def unbounded(*args):
        pytest.fail("capped reads must not call read_file_bytes")

    monkeypatch.setattr(fake_mod.FakeEnv, "read_file_bytes", unbounded)
    assert rt.read_file(sid, path, max_bytes=5) == b"1234\x00"
    with pytest.raises(SandboxFileTooLargeError, match="larger than 4 bytes"):
        rt.read_file(sid, path, max_bytes=4)
    rt.write_file(sid, "/tmp/empty", b"")
    assert rt.read_file(sid, "/tmp/empty", max_bytes=0) == b""
    with pytest.raises(SandboxFileTooLargeError):
        rt.read_file(sid, path, max_bytes=0)
    with pytest.raises(ValueError, match="max_bytes"):
        rt.read_file(sid, path, max_bytes=-1)


def test_capped_read_distinguishes_missing_files_from_special_files(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    with pytest.raises(SandboxError, match="path does not exist") as err:
        rt.read_file(sid, "/tmp/no such file", max_bytes=0)
    assert not isinstance(err.value, SandboxNotFoundError)


def test_capped_read_rejects_partial_output_without_exit_status(fake, monkeypatch):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)

    async def output(*, follow):
        yield SimpleNamespace(stdout=b"partial", stderr=None)

    async def start(self, *args, **kwargs):
        return SimpleNamespace(output=output)

    monkeypatch.setattr(fake_mod.FakeEnv, "start_process", start)
    with pytest.raises(SandboxError, match="output stream ended before"):
        rt.read_file(sid, "/tmp/file", max_bytes=10)


def test_capped_read_rejects_a_pipe_before_opening_it(fake, monkeypatch):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    rt.write_file(sid, "/tmp/file", b"data")
    os.mkfifo(os.path.join(rt.backend._env(sid)._fs(), "tmp", "pipe"))

    async def unbounded(*args):
        pytest.fail("a FIFO must not reach the whole-file reader")

    monkeypatch.setattr(fake_mod.FakeEnv, "read_file_bytes", unbounded)
    with pytest.raises(SandboxError, match="regular file"):
        rt.read_file(sid, "/tmp/pipe", max_bytes=10)


@pytest.mark.parametrize("combined", [False, True])
def test_exec_discards_empty_chunks_after_limit(fake, monkeypatch, combined):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)

    async def output(self, *, follow):
        for _ in range(1000):
            yield SimpleNamespace(stdout=b"abcd", stderr=None)
            yield SimpleNamespace(stdout=None, stderr=b"efgh")
        yield SimpleNamespace(
            stdout=None, stderr=None, exit=SimpleNamespace(exit_code=0)
        )

    async def start(self, *args, **kwargs):
        return SimpleNamespace(output=lambda **kw: output(self, **kw))

    monkeypatch.setattr(fake_mod.FakeEnv, "start_process", start)
    chunks, _ = rt.backend._exec(sid, ["true"], "/", {}, 10, 2, combined)
    expected = [("stdout", b"abc")]
    if not combined:
        expected.append(("stderr", b"efg"))
    assert chunks == expected


def test_checkpoint_files_are_private(fake, tmp_path):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, env={"SECRET": "s"})
    ck = tmp_path / "ck"
    rt.checkpoint(sid, checkpoint_path=str(ck), leave_running=True)
    mode = lambda p: os.stat(p).st_mode & 0o777  # noqa: E731
    assert mode(ck) == 0o700 and mode(ck / "state") == 0o700
    assert mode(ck / "manifest.json") == 0o600
    assert mode(ck / sb.LOCK_FILE) == 0o600


def test_delete_removes_the_state_before_the_manifest(fake, tmp_path, monkeypatch):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    rmtree, seen = sb.shutil.rmtree, []

    def spy(path, *args, **kwargs):
        if os.path.basename(path) == "state":
            manifest = os.path.join(os.path.dirname(path), "manifest.json")
            seen.append(os.path.exists(manifest))
        return rmtree(path, *args, **kwargs)

    monkeypatch.setattr(sb.shutil, "rmtree", spy)
    rt.delete_checkpoint(ck)
    assert seen == [True]  # never a state directory without its manifest
    assert not os.path.exists(str(ck))


def test_creating_lock_recreates_a_removed_checkpoint_dir(fake, tmp_path):
    path = tmp_path / "gone" / sb.LOCK_FILE  # its directory was rmdir'ed
    with sb._FileLock(str(path), 5.0, create=True) as lock:
        assert lock.read_state() is None
    assert path.exists()


def test_checkpoint_creates_state_only_under_the_lock(fake, tmp_path, monkeypatch):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    ck = tmp_path / "ck"
    write_json, seen = sb._write_json, []

    def spy(path, data):
        seen.append(os.path.exists(ck / "state"))
        return write_json(path, data)

    monkeypatch.setattr(sb, "_write_json", spy)
    makedirs, calls = os.makedirs, []

    def flaky(path, *args, **kwargs):  # an NFS negative dentry, once
        calls.append(path)
        if path == str(ck) and len(calls) == 1:
            raise FileNotFoundError(2, "stale", path)
        return makedirs(path, *args, **kwargs)

    monkeypatch.setattr(sb.os, "makedirs", flaky)
    rt.checkpoint(sid, checkpoint_path=str(ck), leave_running=False)
    assert seen == [False] and (ck / "state").is_dir()


def test_delete_checkpoint_without_a_client_keeps_it(fake, tmp_path, monkeypatch):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)

    def no_client(settings):
        raise SandboxError("no client")

    monkeypatch.setattr(sb, "_shared_client", no_client)
    with pytest.raises(SandboxError, match="no client"):
        rt.delete_checkpoint(ck)
    monkeypatch.undo()
    assert rt.restore(ck, resume_in_place=True) == sid  # not marked deleted


def test_half_deleted_checkpoint_can_be_deleted_or_reused(fake, tmp_path):
    rt = SandboxRuntime()
    for reuse in (False, True):
        sid, ck = _checkpointed(rt, tmp_path)
        os.unlink(os.path.join(str(ck), "manifest.json"))  # a crash midway
        if reuse:
            other = rt.create(image=IMAGE)
            rt.checkpoint(other, checkpoint_path=str(ck), leave_running=False)
            assert rt.restore(ck, resume_in_place=True) == other
            rt.delete(other)
            _wait_for(lambda: fake.live() == set())  # the replaced one too
        else:
            rt.delete_checkpoint(ck)
            assert not os.path.exists(str(ck)) and fake.live() == set()


def test_delete_checkpoint_through_a_symlink(fake, tmp_path):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    link = tmp_path / "link"
    link.symlink_to(str(ck))
    rt.delete_checkpoint(str(link))
    assert not os.path.lexists(link) and not os.path.exists(str(ck))
    assert fake.live() == set()


def test_restore_applies_cpu_memory_shell_and_atespace(fake, tmp_path, monkeypatch):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, cpu=1.0, memory="256Mi", workdir="/tmp")
    ck = rt.checkpoint(sid, leave_running=False)  # a handle
    # A runtime of another atespace restores it in the checkpoint's.
    monkeypatch.setenv("RAY_SUBSTRATE_ATESPACE", "ate-env-alt")
    rt2 = SandboxRuntime()
    copy = rt2.restore(ck, cpu=2.0, memory="512Mi", shell="/bin/sh")
    cfg = rt2.backend.get_config(copy)
    assert (cfg.cpu, cfg.memory, cfg.shell) == (2.0, "512Mi", "/bin/sh")
    assert rt2.exec(copy, "echo hi").stdout == "hi\n"
    assert rt2.get_status(copy) == SandboxStatus.RUNNING
    ck2 = rt2.checkpoint(copy, leave_running=True)
    assert sb.handle_info(str(ck2)) == {"remote": True, "cpu": 2.0, "memory": "512Mi"}
    assert str(ck2).startswith("substrate://ate-env/")
    assert rt2.restore(ck, resume_in_place=True) == sid
    rt2.write_file(sid, "f", "x")
    assert rt2.read_file(sid, "/tmp/f") == b"x"
    for i in (copy, sid):
        rt2.delete(i)
    rt2.delete_checkpoint(ck2)
    assert fake.live() == set()  # deleted where they live


def test_create_denies_egress_when_the_server_can_be_told(fake, monkeypatch):
    rt = SandboxRuntime()
    rt.create(image=IMAGE)
    rt.create(image=IMAGE)
    assert [o["egress"] for o in fake.ops("create")] == [[], []]  # deny-all
    assert len(fake.ops("server_info")) == 1  # asked once per client
    # A server without the feature: no policy (the template decides).
    sb.shutdown()
    monkeypatch.setenv("SUBSTRATE_FAKE_FEATURES", "fork_environment")
    SandboxRuntime().create(image=IMAGE)
    assert fake.ops("create")[-1]["egress"] is None
    # A server with a default policy, and an SDK that can't send one: refused.
    sb.shutdown()
    monkeypatch.setenv("SUBSTRATE_FAKE_FEATURES", "egress_policy,default_egress_policy")
    monkeypatch.setattr(sb, "_egress_policy_type", lambda client: None)
    with pytest.raises(SandboxCreationError, match="deny-all"):
        SandboxRuntime().create(image=IMAGE)
    assert len(fake.ops("create")) == 3


def test_auth_token_none_sends_no_token(monkeypatch):
    import asyncio

    seen = {}

    class Client:
        def __init__(self, endpoint, **kwargs):
            seen.update(kwargs)

    monkeypatch.setitem(sys.modules, "ate_env_rl", SimpleNamespace(Client=Client))
    asyncio.run(sb._make_client(sb.SubstrateSettings()))
    # "" sends none; None would make the SDK read SUBSTRATE_ENV_AUTH_TOKEN.
    assert seen["auth_token"] == ""


def test_ttl_timer_is_cancelled_on_resume_in_place_without_ttl(fake, tmp_path):
    rt1, rt2 = SandboxRuntime(), SandboxRuntime()
    sid = rt1.create(image=IMAGE, ttl_seconds=3600)
    ck = rt2.checkpoint(sid, checkpoint_path=str(tmp_path / "ck"), leave_running=False)
    assert sid in rt1._ttl_timers
    assert rt1.restore(ck, resume_in_place=True) == sid
    assert sid not in rt1._ttl_timers  # the old one must not delete it


def test_exec_timeouts(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    starts = len(fake.ops("start_process"))
    with pytest.raises(SandboxTimeoutError):
        rt.exec(sid, "true", timeout=0)
    with pytest.raises(ValueError):
        rt.exec(sid, "true", timeout=float("nan"))
    assert len(fake.ops("start_process")) == starts  # none started
    t0 = time.monotonic()
    with pytest.raises(SandboxTimeoutError):
        rt.exec(sid, "sleep 5", timeout=1e-7)  # not rounded down to none
    assert time.monotonic() - t0 < 4


def test_exec_whose_stream_outlives_its_timeout(fake, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_FAKE_STUCK_STREAM", "1")
    monkeypatch.setattr(sb, "_EXEC_GRACE_S", 0.3)
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    t0 = time.monotonic()
    with pytest.raises(SandboxTimeoutError):
        rt.exec(sid, "sleep 30", timeout=0.2)
    assert time.monotonic() - t0 < 3  # not timeout + 30 s
    _wait_for(lambda: fake.ops("kill"))  # and the command is killed


def test_shutdown_waits_for_background_deletes(fake, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_FAKE_CREATE_LATENCY_S", "1.0")
    rt = SandboxRuntime()
    with pytest.raises(SandboxCreationError, match="timed out"):
        rt.create(image=IMAGE, timeout_seconds=0.2)
    t0 = time.monotonic()
    sb.shutdown(timeout=10)  # as at exit, right after the call
    assert time.monotonic() - t0 < 5  # it retries quickly meanwhile
    time.sleep(1.0)  # past the create, which the server finishes anyway
    assert fake.live() == set()


def test_status_of_a_checkpointed_sandbox_is_terminated(fake, tmp_path):
    rt = SandboxRuntime()
    sid, ck = _checkpointed(rt, tmp_path)
    assert rt.get_status(sid) == SandboxStatus.TERMINATED
    assert rt.backend.get_termination_reason(sid) is None


def test_failed_delete_keeps_the_sandbox_config(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, workdir="/tmp", env={"A": "1"})
    op = Path(fake.root) / "ate-env" / f"{sid}.op"
    op.touch()  # busy: delete is ABORTED
    with pytest.raises(SandboxError):
        rt.delete(sid)
    op.unlink()
    rt.write_file(sid, "f", "x")  # still in its workdir, with its env
    assert rt.exec(sid, "cat f; echo $A").stdout == "x1\n"
    assert rt.backend.get_config(sid).workdir == "/tmp"
    rt.delete(sid)
    assert rt.backend.get_termination_reason(sid) is None


def test_termination_reason_when_ate_env_api_is_unreachable(fake, monkeypatch):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)

    def unreachable(sandbox_id):
        raise SandboxError("Substrate get: RpcError: Socket closed")

    monkeypatch.setattr(rt.backend, "get_status", unreachable)
    assert rt.backend.get_termination_reason(sid) is None


def test_malformed_handles(fake):
    rt = SandboxRuntime()
    blob = sb.base64.urlsafe_b64encode
    for bad in (
        "substrate://ate-env/rsb-x?c=!!!&g=1",
        "substrate://ate-env/rsb-x?c=" + blob(b"[1]").decode() + "&g=1",
        "substrate://ate-env/rsb-x?c=" + blob(b'{"env": "x"}').decode() + "&g=1",
        "substrate://ate-env/rsb-x/extra?g=1",
        "substrate://ate-env/rsb-x",
    ):
        with pytest.raises(SandboxError, match="Malformed"):
            rt.restore(bad)


def test_handle_spellings_share_single_use(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE, env={"A": "1"})
    handle = str(rt.checkpoint(sid, leave_running=True))
    rest, query = handle.split("?", 1)
    upper = "SUBSTRATE://" + handle[len("substrate://") :]
    reordered = rest + "?" + "&".join(reversed(query.split("&"))) + "&dup=1"
    assert rt.restore(upper, resume_in_place=True)
    for spelling in (handle, reordered):
        with pytest.raises(SandboxError, match="already resumed"):
            rt.restore(spelling, resume_in_place=True)


def test_checkpoint_path_checks(fake, tmp_path, monkeypatch):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    for path in ("substrate://ate-env/rsb-fake", "SUBSTRATE://x/y"):
        with pytest.raises(SandboxError, match="URL"):
            rt.checkpoint(sid, checkpoint_path=path, leave_running=False)
    with pytest.raises(SandboxError, match="absolute"):
        rt.checkpoint(sid, checkpoint_path="rel", leave_running=True, remote=True)
    assert not fake.ops("suspend") and not fake.ops("fork")
    monkeypatch.chdir(tmp_path)
    ck = rt.checkpoint(sid, checkpoint_path="rel", leave_running=True)
    assert str(ck) == str(tmp_path / "rel")
    with pytest.raises(SandboxTimeoutError):
        rt.checkpoint(sid, checkpoint_path=str(tmp_path / "x"), timeout_seconds=0)


def test_settings_validation():
    for bad in ("0", "-1", "nan", "inf"):
        with pytest.raises(ValueError):
            sb.SubstrateSettings.from_env({"RAY_SUBSTRATE_RPC_TIMEOUT_S": bad})
    for bad in ('{"a": null}', "=v"):
        with pytest.raises(ValueError):
            sb.SubstrateSettings.from_env({"RAY_SUBSTRATE_WORKER_SELECTOR": bad})
    for bad in ("0", "-5", "abc", "1.5"):
        with pytest.raises(ValueError):
            sb.SubstrateSettings.from_env({"RAY_SUBSTRATE_MAP_CAP": bad})
    for bad in (True, False, 1.9, "10", 0, -5):
        with pytest.raises(ValueError, match="RAY_SUBSTRATE_MAP_CAP"):
            sb.SubstrateSettings(map_cap=bad)
    assert (
        sb.SubstrateSettings.from_env({"RAY_SUBSTRATE_MAP_CAP": " 128\n"}).map_cap
        == 128
    )


def test_map_cap_configures_process_caches_and_survives_fork(fake, monkeypatch):
    orig_meta_cap = sb._meta.cap
    orig_handles_cap = sb._used_handles.cap
    orig_retired_cap = sb._retired.cap
    orig_caps = sb._map_caps
    cf = sb.SubstrateSettings.from_env().client_factory
    try:
        # Expanding cap via RAY_SUBSTRATE_MAP_CAP.
        big_cap = orig_meta_cap + 1024
        settings = sb.SubstrateSettings.from_env(
            {
                "RAY_SUBSTRATE_MAP_CAP": str(big_cap),
                sb._CLIENT_FACTORY_ENV: cf,
            }
        )
        sb.SubstrateSandboxBackend(settings=settings)
        assert sb._meta.cap == big_cap
        assert sb._used_handles.cap == big_cap
        assert sb._retired.cap == max(sb._RETIRED_CAP, big_cap)

        # A second explicit backend with a smaller map_cap must NOT shrink the
        # process-wide cap below an earlier backend's explicit map_cap (neither
        # before nor after sandboxes are created).
        small_settings = sb.SubstrateSettings(map_cap=2, client_factory=cf)
        sb.SubstrateSandboxBackend(settings=small_settings)
        assert sb._meta.cap == big_cap
        assert sb._used_handles.cap == big_cap
        assert sb._retired.cap == max(sb._RETIRED_CAP, big_cap)

        # Reset process state to test first-explicit shrink, non-eviction of
        # already-tracked entries, and subsequent explicit expansion.
        monkeypatch.delenv("RAY_SUBSTRATE_MAP_CAP", raising=False)
        sb._init_process_state()
        sb._meta["a"] = {"x": 1}
        sb._meta["b"] = {"x": 2}
        sb._meta["c"] = {"x": 3}
        sb.SubstrateSandboxBackend(settings=small_settings)
        assert sb._meta.cap == 3  # clamped to len(_meta), no eviction
        assert len(sb._meta) == 3
        assert "a" in sb._meta
        assert sb._used_handles.cap == 2
        # _retired never shrinks below _RETIRED_CAP.
        assert sb._retired.cap == sb._RETIRED_CAP

        # Subsequent explicit backend with a larger cap expands the shared cap.
        sb.SubstrateSandboxBackend(
            settings=sb.SubstrateSettings(map_cap=100, client_factory=cf)
        )
        assert sb._meta.cap == 100
        assert sb._used_handles.cap == 100
        # And another smaller explicit backend afterward does not shrink it back.
        sb.SubstrateSandboxBackend(settings=small_settings)
        assert sb._meta.cap == 100
        assert sb._used_handles.cap == 100

        # End-to-end multi-backend check: Backend A (map_cap=100) creates 4
        # live sandboxes, Backend B (map_cap=2) is instantiated, and Backend A's
        # 5th sandbox must NOT evict Backend A's oldest sandbox.
        sb._init_process_state()
        be_a = sb.SubstrateSandboxBackend(
            settings=sb.SubstrateSettings(map_cap=100, client_factory=cf)
        )
        rt_a = SandboxRuntime(backend=be_a)
        created = [
            rt_a.create(image=IMAGE, env={"OWNER": f"a{i}"}, workdir=f"/tmp/w_a{i}")
            for i in range(4)
        ]
        sb.SubstrateSandboxBackend(settings=small_settings)
        assert sb._meta.cap == 100
        created.append(rt_a.create(image=IMAGE, env={"OWNER": "a4"}))
        assert be_a.get_config(created[0]).env == {"OWNER": "a0"}
        assert be_a.get_config(created[0]).workdir == "/tmp/w_a0"
        for sid in created:
            rt_a.delete(sid)

        # Default backend (map_cap=None, relying on 65536 default) locks the
        # cap against shrinking by a later explicit smaller map_cap backend.
        sb.shutdown()
        sb._init_process_state()
        be_default = sb.SubstrateSandboxBackend(
            settings=sb.SubstrateSettings(client_factory=cf)
        )
        rt_default = SandboxRuntime(backend=be_default)
        default_sids = [
            rt_default.create(image=IMAGE, env={"OWNER": f"d{i}"}) for i in range(3)
        ]
        sb.SubstrateSandboxBackend(settings=small_settings)
        assert sb._meta.cap == sb._MAP_CAP
        assert sb._used_handles.cap == sb._MAP_CAP
        default_sids.append(rt_default.create(image=IMAGE, env={"OWNER": "d3"}))
        assert be_default.get_config(default_sids[0]).env == {"OWNER": "d0"}
        for sid in default_sids:
            rt_default.delete(sid)

        # Creating a default backend (map_cap=None) must NOT undo an earlier
        # explicit small cap.
        sb.shutdown()
        sb._init_process_state()
        sb.SubstrateSandboxBackend(settings=small_settings)
        assert sb._meta.cap == 2
        sb.SubstrateSandboxBackend(settings=sb.SubstrateSettings(client_factory=cf))
        assert sb._meta.cap == 2
        assert sb._used_handles.cap == 2

        # RAY_SUBSTRATE_MAP_CAP locks caps from import/_init_process_state so
        # an explicit smaller map_cap created before from_env() cannot shrink
        # _meta, _used_handles, or _retired.
        monkeypatch.setenv("RAY_SUBSTRATE_MAP_CAP", "1000")
        sb._init_process_state()
        assert sb._meta.cap == 1000
        assert sb._used_handles.cap == 1000
        assert sb._retired.cap == sb._RETIRED_CAP
        sb.SubstrateSandboxBackend(settings=small_settings)
        assert sb._meta.cap == 1000
        assert sb._used_handles.cap == 1000
        assert sb._retired.cap == sb._RETIRED_CAP

        big_env_cap = sb._RETIRED_CAP + 500000
        monkeypatch.setenv("RAY_SUBSTRATE_MAP_CAP", str(big_env_cap))
        sb._init_process_state()
        assert sb._retired.cap == big_env_cap
        sb.SubstrateSandboxBackend(settings=small_settings)
        assert sb._meta.cap == big_env_cap
        assert sb._used_handles.cap == big_env_cap
        assert sb._retired.cap == big_env_cap

        # _after_fork_in_child reads RAY_SUBSTRATE_MAP_CAP when unlocked, and
        # preserves caps when locked.
        monkeypatch.delenv("RAY_SUBSTRATE_MAP_CAP", raising=False)
        sb._init_process_state()
        monkeypatch.setenv("RAY_SUBSTRATE_MAP_CAP", "256")
        sb._after_fork_in_child()
        assert sb._meta.cap == 256
        assert sb._used_handles.cap == 256

        # An explicit map_cap == _MAP_CAP (65536) must survive os.fork() even
        # when RAY_SUBSTRATE_MAP_CAP is set to a different value in the env.
        sb.SubstrateSandboxBackend(
            settings=sb.SubstrateSettings(map_cap=sb._MAP_CAP, client_factory=cf)
        )
        assert sb._meta.cap == sb._MAP_CAP
        sb._after_fork_in_child()
        assert sb._meta.cap == sb._MAP_CAP
        assert sb._used_handles.cap == sb._MAP_CAP

        # _after_fork_in_child must not acquire _meta._lock (avoiding fork
        # deadlock) and must preserve _meta._cap and _used_handles._cap
        # independently without spreading a clamped _meta._cap to _used_handles.
        monkeypatch.delenv("RAY_SUBSTRATE_MAP_CAP", raising=False)
        sb._init_process_state()
        for i in range(4):
            sb._meta[f"m{i}"] = {"x": i}
        sb._used_handles[("ate-env", "env-1", "g1")] = "resumed"
        sb.SubstrateSandboxBackend(settings=small_settings)
        assert sb._meta.cap == 4
        assert sb._used_handles.cap == 2
        old_meta_lock = sb._meta._lock
        assert old_meta_lock.acquire(blocking=False)
        try:
            sb._after_fork_in_child()
        finally:
            old_meta_lock.release()
        assert len(sb._meta) == 0
        assert len(sb._used_handles) == 0
        assert sb._meta.cap == 4
        assert sb._used_handles.cap == 2
        assert sb._retired.cap == sb._RETIRED_CAP

        # _after_fork_in_child reads the atomic _map_caps snapshot rather than
        # individual _BoundedDict._cap fields, so a fork mid-expand_cap()
        # never observes torn intermediate caps.
        monkeypatch.delenv("RAY_SUBSTRATE_MAP_CAP", raising=False)
        sb._init_process_state()
        sb.SubstrateSandboxBackend(
            settings=sb.SubstrateSettings(map_cap=10, client_factory=cf)
        )
        assert sb._map_caps == (10, 10, sb._RETIRED_CAP)
        # Simulate another thread having expanded _meta._cap but not yet
        # _used_handles._cap or _map_caps when os.fork() occurs.
        sb._meta.expand_cap(100)
        sb._after_fork_in_child()
        assert sb._meta.cap == 10
        assert sb._used_handles.cap == 10
        assert sb._retired.cap == sb._RETIRED_CAP
        assert sb._map_caps == (10, 10, sb._RETIRED_CAP)
    finally:
        sb._meta.clear()
        sb._meta.set_cap(orig_meta_cap)
        sb._used_handles.set_cap(orig_handles_cap)
        sb._retired.set_cap(orig_retired_cap)
        sb._map_caps = orig_caps


def test_per_sandbox_worker_selector_overrides_backend_default(fake, tmp_path):
    backend = sb.SubstrateSandboxBackend(
        settings=sb.SubstrateSettings(
            worker_selector={"pool": "default"},
            client_factory=sb.SubstrateSettings.from_env().client_factory,
        )
    )
    rt = SandboxRuntime(backend=backend)
    sid = rt.create(image=IMAGE)
    sid_override = rt.create(image=IMAGE, worker_selector={"domain": "dom-042"})
    sid_cleared = rt.create(image=IMAGE, worker_selector={})
    selectors = [o["selector"] for o in fake.ops("create")]
    assert selectors == [{"pool": "default"}, {"domain": "dom-042"}, {}]
    # get_config() reflects the effective worker_selector for every sandbox.
    assert backend.get_config(sid).worker_selector == {"pool": "default"}
    assert backend.get_config(sid_override).worker_selector == {"domain": "dom-042"}
    assert backend.get_config(sid_cleared).worker_selector == {}

    # Checkpoint restore also honors per-call worker_selector (including {})
    # and records the effective selector in get_config().
    ck = rt.checkpoint(sid, checkpoint_path=str(tmp_path / "ck"), leave_running=False)
    # Path checkpoint manifest records worker_selector in top-level config.
    manifest = json.loads((tmp_path / "ck" / sb.MANIFEST).read_text())
    assert manifest["config"]["worker_selector"] == {"pool": "default"}
    assert manifest["substrate"]["config"]["worker_selector"] == {"pool": "default"}

    r_default = rt.restore(ck)
    r_override = rt.restore(ck, worker_selector={"domain": "dom-099"})
    r_inherit = rt.restore(ck, worker_selector={})
    fork_selectors = [o["selector"] for o in fake.ops("fork")]
    assert fork_selectors == [{"pool": "default"}, {"domain": "dom-099"}, {}]
    assert backend.get_config(r_default).worker_selector == {"pool": "default"}
    assert backend.get_config(r_override).worker_selector == {"domain": "dom-099"}
    # Pinned source ({"pool": "default"}) restored with {} inherits source selector.
    assert backend.get_config(r_inherit).worker_selector == {"pool": "default"}

    # Unpinned source (worker_selector={}) preserves {} in manifest, handle,
    # copy restore, and resume_in_place restore.
    ck_unpinned = rt.checkpoint(
        sid_cleared, checkpoint_path=str(tmp_path / "ck-unpinned"), leave_running=False
    )
    manifest_unpinned = json.loads((tmp_path / "ck-unpinned" / sb.MANIFEST).read_text())
    assert manifest_unpinned["config"]["worker_selector"] == {}
    assert manifest_unpinned["substrate"]["config"]["worker_selector"] == {}
    r_unpinned = rt.restore(ck_unpinned, worker_selector={})
    assert backend.get_config(r_unpinned).worker_selector == {}

    backend_no_default = sb.SubstrateSandboxBackend(
        settings=sb.SubstrateSettings(
            client_factory=sb.SubstrateSettings.from_env().client_factory,
        )
    )
    rt_no_default = SandboxRuntime(backend=backend_no_default)
    sid_empty = rt_no_default.create(image=IMAGE, worker_selector={})
    handle_empty = rt_no_default.checkpoint(sid_empty, leave_running=False)
    r_empty_copy = rt_no_default.restore(handle_empty)
    assert backend_no_default.get_config(r_empty_copy).worker_selector == {}
    r_empty_rip = rt_no_default.restore(handle_empty, resume_in_place=True)
    assert backend_no_default.get_config(r_empty_rip).worker_selector == {}

    # Cross-process checkpoint without _meta: restore(..., worker_selector={})
    # leaves worker_selector None (unknown/inherited) rather than asserting {}.
    sid_cross = rt.create(image=IMAGE, worker_selector={"domain": "d0"})
    sb._meta.pop(sid_cross, None)
    ck_cross = rt.checkpoint(sid_cross, leave_running=False)
    r_cross = rt.restore(ck_cross, worker_selector={})
    assert backend.get_config(r_cross).worker_selector is None

    with pytest.raises(TypeError, match="worker_selector"):
        rt.restore(ck, worker_selector="bad")
    with pytest.raises(ValueError, match="worker_selector"):
        rt.restore(ck, worker_selector={"  ": "v"})
    with pytest.raises(SandboxError, match="resume_in_place"):
        rt.restore(ck, resume_in_place=True, worker_selector={"domain": "dom-099"})


def test_parse_handle_validates_worker_selector_before_use_or_fork(fake):
    rt = SandboxRuntime()
    sid = rt.create(image=IMAGE)
    valid_handle = str(rt.checkpoint(sid, leave_running=False))
    base, query = valid_handle.split("?", 1)
    gen = urllib.parse.parse_qs(query)["g"][0]
    forks_before = len(fake.ops("fork"))

    for bad_ws in ("abc", 123, False, 0, "", ["ab"], [], {"k": 123}, {"": "v"}):
        blob = (
            base64.urlsafe_b64encode(
                json.dumps({"image": IMAGE, "worker_selector": bad_ws}).encode()
            )
            .decode()
            .rstrip("=")
        )
        bad_handle = f"{base}?g={gen}&c={blob}"
        with pytest.raises(SandboxError, match="Malformed"):
            rt.restore(bad_handle, resume_in_place=True)
        with pytest.raises(SandboxError, match="Malformed"):
            rt.restore(bad_handle)

    # None of the malformed attempts forked or marked the checkpoint used.
    assert len(fake.ops("fork")) == forks_before
    assert rt.restore(valid_handle, resume_in_place=True) == sid


def test_positional_substrate_settings_rejected():
    with pytest.raises(TypeError):
        sb.SubstrateSandboxBackend(sb.SubstrateSettings())
    with pytest.raises(TypeError):
        sb.SubstrateSandboxBackend(object())


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
