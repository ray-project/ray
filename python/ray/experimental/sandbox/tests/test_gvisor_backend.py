import errno
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from unittest.mock import patch

import pytest

import ray
from ray.experimental.sandbox import create
from ray.experimental.sandbox._internal import (
    cdi_lib,
    image_utils,
    overlayfs,
)
from ray.experimental.sandbox._internal.image_utils import (
    DEFAULT_IMAGES_DIR,
    image_cache_name,
)
from ray.experimental.sandbox._internal.overlayfs import (
    ImageMountMode,
    UserNamespaceType,
)
from ray.experimental.sandbox.backend import base, gvisor, netns
from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.backend.gvisor import (
    _RESOLVER_PROBE,
    _RESOLVER_UNREACHABLE,
    GVisorSandboxBackend,
    _exec_processes,
    _holder_namespace_ids,
    _namespace_ids,
    _render_egress_ruleset,
    _write_egress_ruleset,
    runsc_env,
)
from ray.experimental.sandbox.config import (
    ALLOW_ALL_CIDRS,
    DEFAULT_PUBLIC_DNS,
    INTERNET_EXCLUDED_IPV4,
    GVisorSandboxConfig,
)
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxExecError,
    SandboxNotFoundError,
    SandboxTimeoutError,
)
from ray.util.annotations import RayDeprecationWarning

_BUSYBOX_CACHE = os.path.join(DEFAULT_IMAGES_DIR, image_cache_name("busybox:latest"))


def test_create_threads_num_gpus_into_actor_options():
    """create()'s num_gpus reaches Sandbox.options(), the same way cpu and
    memory do. Otherwise Ray's scheduler never sees the GPU request, and
    Sandbox.__init__ finds no GPUs in ray.get_gpu_ids(), with no error
    telling the caller why."""
    captured_options = {}

    class _FakeSandboxHandle:
        def remote(self, *args, **kwargs):
            return "sandbox-actor-handle"

    def fake_options(**kwargs):
        captured_options.update(kwargs)
        return _FakeSandboxHandle()

    with patch("ray.experimental.sandbox.Sandbox.options", side_effect=fake_options):
        create("busybox:latest", num_gpus=2)

    assert captured_options.get("num_gpus") == 2


def test_create_handles_the_removed_readonly_option_in_the_caller():
    """create() checks the removed readonly option before it starts the
    actor: readonly=True fails in the caller, and readonly=False warns there
    and isn't passed on."""
    remote_kwargs = []

    class _FakeSandboxHandle:
        def remote(self, *args, **kwargs):
            remote_kwargs.append(kwargs)
            return "sandbox-actor-handle"

    with patch(
        "ray.experimental.sandbox.Sandbox.options",
        side_effect=lambda **kwargs: _FakeSandboxHandle(),
    ):
        with pytest.raises(ValueError, match="readonly=True is no longer supported"):
            create("busybox:latest", readonly=True)
        assert remote_kwargs == []

        with pytest.warns(RayDeprecationWarning, match="'readonly' option was removed"):
            create("busybox:latest", readonly=False)
    assert "readonly" not in remote_kwargs[0]


def test_create_num_gpus_reaches_real_ray_scheduling():
    """Spawns a real actor on a cluster with one logical GPU, so num_gpus
    reaches Ray's scheduler without a real GPU. create() starts a separate
    worker process that mock.patch can't reach, so whether CDI resolution
    succeeds depends on the test machine. Either outcome shows gpu_ids
    reached Sandbox.__init__, whether the sandbox has gpu_ids set or fails
    with the CDI lookup error that
    test_gvisor_backend_gpu_ids_without_cdi_spec_raises checks. The bug this
    guards against is a sandbox with no error and no gpu_ids."""
    if ray.is_initialized():
        ray.shutdown()
    ray.init(num_gpus=1)

    try:
        try:
            # cpu=0 sets no CPU limit, which would need a cgroup on the node.
            actor = create("busybox:latest", cpu=0, num_gpus=1)
            config = ray.get(actor.get_config.remote())
            assert config.gpu_ids is not None
            ray.get(actor.delete.remote())
            ray.kill(actor)
        except ray.exceptions.ActorDiedError as e:
            assert "CDI" in str(e)
    finally:
        ray.shutdown()


def test_gvisor_backend_image_required():
    with pytest.raises((TypeError, ValueError)):
        GVisorSandboxConfig(
            image=None,
            workdir="/workspace",
        )
    with pytest.raises((TypeError, ValueError)):
        GVisorSandboxConfig(
            workdir="/workspace",
        )


def test_create_times_out_when_runsc_state_hangs(monkeypatch):
    """A `runsc state` call that never returns can't hold a create past its
    deadline: the create times out as it would for a slow boot."""
    real_run = subprocess.run

    def run(args, *rest, **kwargs):
        if "state" in args:
            raise subprocess.TimeoutExpired(args, kwargs.get("timeout"))
        return real_run(args, *rest, **kwargs)

    monkeypatch.setattr("ray.experimental.sandbox.backend.gvisor.subprocess.run", run)
    backend = GVisorSandboxBackend()
    config = GVisorSandboxConfig(
        image="busybox:latest", shell="/bin/sh", timeout_seconds=2
    )
    with pytest.raises(SandboxTimeoutError):
        backend.create_sandbox(config)


def test_gvisor_backend_ignore_cgroups_flag():
    backend = GVisorSandboxBackend()
    cfg_default = GVisorSandboxConfig(image="busybox:latest", shell="/bin/sh")
    orig_env = os.environ.pop("RAY_SANDBOX_IGNORE_CGROUPS", None)
    try:
        args_default = backend._runsc_base_args(cfg_default)
        assert "--ignore-cgroups" not in args_default

        cfg_ignored = GVisorSandboxConfig(
            image="busybox:latest", shell="/bin/sh", _ignore_cgroups=True
        )
        args_ignored = backend._runsc_base_args(cfg_ignored)
        assert "--ignore-cgroups" in args_ignored
    finally:
        if orig_env is not None:
            os.environ["RAY_SANDBOX_IGNORE_CGROUPS"] = orig_env


def _gpu_sandbox_config():
    return GVisorSandboxConfig(image="busybox:latest", shell="/bin/sh", gpu_ids=["0"])


def _fake_runsc_version(monkeypatch, version):
    """Have `runsc --version` report ``version``."""
    output = f"runsc version {version}\nspec: 1.2.1\n"
    monkeypatch.setattr(
        gvisor.subprocess,
        "run",
        lambda args, **kwargs: subprocess.CompletedProcess(args, 0, output, ""),
    )


def test_runsc_release_without_cdi_hooks_is_rejected(monkeypatch):
    """GPU sandboxes need runsc to run their CDI spec's createContainer
    hooks, which gVisor releases before 20260520 skip."""
    _fake_runsc_version(monkeypatch, "release-20260513.0")
    with pytest.raises(SandboxCreationError, match="release-20260520.0"):
        GVisorSandboxBackend()._check_runsc_runs_cdi_hooks()


@pytest.mark.parametrize("version", ["release-20260520.0", "release-20260921.0"])
def test_runsc_release_with_cdi_hooks_is_accepted(monkeypatch, version):
    _fake_runsc_version(monkeypatch, version)
    GVisorSandboxBackend()._check_runsc_runs_cdi_hooks()


def test_runsc_built_from_source_is_accepted_with_a_warning(monkeypatch, sandbox_log):
    """A runsc built from source reports a commit rather than a release, so
    its support for CDI createContainer hooks can't be checked."""
    _fake_runsc_version(monkeypatch, "80bb741691be")
    with sandbox_log.at_level("WARNING", logger=gvisor.__name__):
        GVisorSandboxBackend()._check_runsc_runs_cdi_hooks()
    assert "release-20260520.0 or newer" in sandbox_log.text


def test_gpu_checks_run_runsc_with_runsc_env(monkeypatch):
    """The runsc calls that check GPU support get runsc_env()'s GOMAXPROCS,
    like every other runsc call."""
    monkeypatch.delenv("GOMAXPROCS", raising=False)
    envs = []

    def run(args, **kwargs):
        envs.append(kwargs.get("env") or {})
        if "--version" in args:
            return subprocess.CompletedProcess(args, 0, "runsc version x\n", "")
        return subprocess.CompletedProcess(args, 0, "580.126.20\n", "")

    monkeypatch.setattr(gvisor.subprocess, "run", run)
    backend = GVisorSandboxBackend()
    backend._check_runsc_runs_cdi_hooks()
    assert backend._list_nvproxy_supported_drivers() == {"580.126.20"}
    assert [env.get("GOMAXPROCS") for env in envs] == ["2", "2"]


def test_validate_gpu_ids_accepts_subset_of_ray_assignment():
    with patch("ray.get_gpu_ids", return_value=["0", "1"]):
        GVisorSandboxBackend._validate_gpu_ids(["0"])


def test_validate_gpu_ids_rejects_ids_outside_ray_assignment():
    """A sandbox can only access GPUs Ray assigned the calling actor or task,
    so an id outside that assignment fails rather than granting CDI access
    to a GPU Ray scheduled elsewhere."""
    with patch("ray.get_gpu_ids", return_value=["0"]):
        with pytest.raises(ValueError, match="are not among the GPUs"):
            GVisorSandboxBackend._validate_gpu_ids(["1"])


def test_validate_gpu_ids_rejects_empty_ray_assignment():
    """An empty ray.get_gpu_ids() means Ray assigned the calling actor or task
    no GPUs, such as when it didn't request num_gpus, so gpu_ids fails."""
    with patch("ray.get_gpu_ids", return_value=[]):
        with pytest.raises(ValueError, match="returned no"):
            GVisorSandboxBackend._validate_gpu_ids(["0"])


@pytest.mark.parametrize(
    "mig_id",
    [
        "MIG-0c2a3b1e-5a1d-5b9f-8f1e-3f3d2c1b0a99",
        "MIG-GPU-59142f9d-294d-3af7-1629-8578cba42589/1/0",
    ],
)
def test_validate_gpu_ids_rejects_mig_devices(mig_id):
    """gVisor doesn't support MIG, so a MIG device fails up front with a clear
    error, even when Ray assigned it, rather than later inside gVisor."""
    with patch("ray.get_gpu_ids", return_value=[mig_id]):
        with pytest.raises(ValueError, match="are MIG devices"):
            GVisorSandboxBackend._validate_gpu_ids([mig_id])


def test_validate_gpu_ids_propagates_ray_get_gpu_ids_errors():
    """An error from ray.get_gpu_ids(), such as outside a Ray task or actor,
    propagates rather than being reported as "Ray assigned no GPUs"."""
    with patch("ray.get_gpu_ids", side_effect=RuntimeError("not in a task")):
        with pytest.raises(RuntimeError, match="not in a task"):
            GVisorSandboxBackend._validate_gpu_ids(["0"])


def test_gvisor_backend_rejects_unsupported_gpu_cdi_kind():
    """gpu_ids resolved to a CDI kind gVisor GPU passthrough has no known
    runsc flag for, such as a hypothetical AMD device, fails before any
    sandbox state is created, rather than attempting unverified
    passthrough."""
    backend = GVisorSandboxBackend()
    with patch("ray.get_gpu_ids", return_value=["0"]), patch(
        "ray.experimental.sandbox._internal.cdi.get_spec",
        return_value=cdi_lib.CDISpec("amd.com/gpu", {"devices": []}),
    ):
        with pytest.raises(SandboxCreationError, match="amd.com/gpu"):
            backend.create_sandbox(_gpu_sandbox_config())


def test_gvisor_backend_gpu_ids_without_cdi_spec_raises():
    """When no CDI spec for this node's GPUs can be generated, a sandbox
    requesting gpu_ids fails with a clear error. Mocks get_spec rather than
    relying on the test machine having no nvidia-ctk on PATH, which breaks
    if a CI image ships nvidia-ctk for unrelated reasons."""
    backend = GVisorSandboxBackend()
    with patch("ray.get_gpu_ids", return_value=["0"]), patch(
        "ray.experimental.sandbox._internal.cdi.get_spec", return_value=None
    ):
        with pytest.raises(SandboxCreationError, match="CDI"):
            backend.create_sandbox(_gpu_sandbox_config())


def test_gvisor_backend_nvml_failure_raises_sandbox_creation_error():
    """An NVML failure reading the driver version surfaces as a
    SandboxCreationError, like every other GPU setup failure, not a raw
    NVMLError."""
    import ray._private.thirdparty.pynvml as pynvml

    backend = GVisorSandboxBackend()
    with patch.object(
        backend, "_list_nvproxy_supported_drivers", return_value={"580.126.20"}
    ), patch(
        "ray._private.accelerators.nvidia_gpu.NvidiaGPUAcceleratorManager"
        ".get_current_node_driver_version",
        side_effect=pynvml.NVMLError(pynvml.NVML_ERROR_DRIVER_NOT_LOADED),
    ):
        with pytest.raises(SandboxCreationError, match="Driver Not Loaded"):
            backend._check_nvidia_driver_supported()


# A createContainer hook that writes a file into the sandbox's rootfs, read
# from the bundle path in the container state runsc passes it on stdin.
_WRITE_HOOKED_FILE = (
    'b=$(sed -n \'s/.*"bundle": *"\\([^"]*\\)".*/\\1/p\'); '
    'echo hooked > "$b/rootfs/hooked"'
)


def _add_createcontainer_hook(spec):
    hooks = spec.setdefault("hooks", {}).setdefault("createContainer", [])
    hooks.append({"path": "/bin/sh", "args": ["sh", "-c", _WRITE_HOOKED_FILE]})
    return spec


@pytest.mark.skipif(
    os.geteuid() != 0, reason="checkpoints need rootless=False, which needs root"
)
def test_checkpoint_restore_keeps_an_overlayfs_sandboxs_files(
    ensure_overlayfs_mount, tmp_path
):
    """An overlayfs sandbox's own writes come back from gVisor's checkpoint
    image, and files its hooks write come back because runsc reruns its hooks
    on restore, both when it's restored in place and into a new sandbox."""
    backend = GVisorSandboxBackend()
    config = GVisorSandboxConfig(
        image="busybox:latest",
        shell="/bin/sh",
        rootless=False,
        _oci_spec_transform_fn=_add_createcontainer_hook,
    )
    sandbox_ids = [backend.create_sandbox(config)]
    try:
        assert backend._sandbox_metadata[sandbox_ids[0]]["rootfs_overlay"] is not None
        assert (
            backend.exec_command(sandbox_ids[0], "echo inside > /inside").exit_code == 0
        )
        backend.checkpoint_sandbox(
            sandbox_ids[0], checkpoint_path=str(tmp_path / "checkpoint")
        )
        sandbox_ids.append(
            backend.restore_sandbox(
                str(tmp_path / "checkpoint"),
                _oci_spec_transform_fn=_add_createcontainer_hook,
            )
        )
        for sandbox_id in sandbox_ids:
            result = backend.exec_command(sandbox_id, "cat /hooked /inside")
            assert result.stdout.split() == ["hooked", "inside"], result.stderr
    finally:
        for sandbox_id in sandbox_ids:
            backend.delete_sandbox(sandbox_id)


def _procfs_dump(*procs):
    """What ``runsc trace procfs`` prints for (pid, ppid, pgid, sid) tuples."""
    lines = ["PROCFS DUMP"]
    for pid, ppid, pgid, sid in procs:
        status, stat = {"pid": pid, "ppid": ppid}, {"pgid": pgid, "sid": sid}
        lines += ["", json.dumps({"status": status, "stat": stat})]
    return "\n".join(lines) + "\n"


def test_exec_processes_follows_the_session_and_children():
    dump = _procfs_dump(
        (1, 0, 1, 1),  # The sandbox's init.
        (2, 0, 2, 2),  # The command, a session leader.
        (3, 2, 2, 2),  # Its child,
        (4, 3, 4, 2),  # a grandchild in a group of its own,
        (5, 1, 2, 2),  # and reparented children, in the command's group
        (6, 1, 6, 2),  # or in a group of their own.
        (7, 3, 7, 7),  # A child that called setsid(), and its child.
        (8, 7, 7, 7),
        (9, 1, 9, 9),  # A daemon: it called setsid() and its parent exited.
        (10, 0, 10, 10),  # Another command and its child.
        (11, 10, 10, 10),
        (13, 1, 13, 12),  # The reparented child of a command that exited.
    )
    assert _exec_processes(dump, 2) == [2, 3, 4, 5, 6, 7, 8]
    assert _exec_processes(dump, 10) == [10, 11]
    assert _exec_processes(dump, 12) == [13]
    assert _exec_processes("PROCFS DUMP\n", 2) == []
    assert _exec_processes("loading sandbox: not found", 2) == []


def _public_config() -> GVisorSandboxConfig:
    return GVisorSandboxConfig(
        image="busybox:latest", shell="/bin/sh", network="public"
    )


def _run_argv(
    network: str, rootless: bool = True, cidr_allowlist=None, **backend_kwargs
) -> list:
    """`_build_run_command` over fixed paths — pure argv, no side effects."""
    backend = GVisorSandboxBackend(**backend_kwargs)
    cfg = GVisorSandboxConfig(
        image="busybox:latest",
        network=network,
        rootless=rootless,
        cidr_allowlist=cidr_allowlist,
    )
    return backend._build_run_command(cfg, "/tmp/rd", "sb-1")


def test_build_run_command_has_no_overlay_flag():
    """The rootfs and its overlay come from the bundle's gVisor annotations,
    never from a runsc --overlay2 flag."""
    cmd = _run_argv("none")
    assert not any(a.startswith("--overlay2") for a in cmd)
    assert cmd[-6:] == [
        "run",
        "--pid-file",
        "/tmp/rd/sandbox.pid",
        "--bundle",
        "/tmp/rd",
        "sb-1",
    ]


def test_build_run_command_public_wraps_with_slirp4netns():
    """The slirp4netns flags are the isolation property and the chain's shape
    is the topology, so pin both: holder namespaces first, slirp4netns attached
    from the pod side in the foreground, runsc entered as mapped root (never
    --rootless)."""
    cmd = _run_argv("public")
    assert cmd[:2] == ["bash", "-c"]
    script = cmd[2]

    # The shell, and so everything it starts, ignores a Ctrl-C sent to its
    # owner's process group. It stays the parent of every helper and reaps
    # them as it exits.
    assert script.startswith(
        "trap '' INT QUIT; "
        "trap 'kill -KILL ${NSPID:-$HOLDER} $SLIRP 2>/dev/null; wait' EXIT; "
        "setpriv --pdeathsig KILL -- "
        "unshare --user --map-root-user --net --fork --kill-child "
    )
    assert script.endswith(
        "run --pid-file /tmp/rd/sandbox.pid --bundle /tmp/rd sb-1 & wait $!"
    )
    for fragment in (
        "/tmp/rd/netns.pid",
        # slirp4netns stays in the foreground under the launch shell, and
        # its ready file, written once the tap is configured, gates the
        # runsc start.
        "setpriv --pdeathsig KILL -- "
        "slirp4netns --configure --cidr=198.18.0.0/24 --mtu=65520 --disable-host-loopback "
        "--disable-dns --enable-seccomp --ready-fd=3 "
        "--netns-type=path /proc/$NSPID/ns/net tap0 "
        "--userns-path /proc/$NSPID/ns/user 3>/tmp/rd/slirp4netns.ready &",
        "kill -0 $SLIRP",
        "[ -s /tmp/rd/slirp4netns.ready ] ||",
        # The holder wait fast-fails if the holder dies and refuses an
        # empty NSPID (which would resolve to /proc//ns/net).
        "kill -0 $HOLDER",
        '[ -n "$NSPID" ]',
        "nsenter --preserve-credentials -U -n -t $NSPID -- "
        "setpriv --pdeathsig KILL -- runsc",
        "--network host",
    ):
        assert fragment in script, fragment
    assert "--rootless" not in script


def test_build_run_command_public_gives_the_gofer_its_own_netns():
    """runsc runs in the network="public" script's user namespace, whose gofer
    can't join the network namespace runsc shares between gofers under --root
    when a sandbox outside it created that one."""
    assert "--gofer-network-namespace=new" in _run_argv("public")[2]
    assert "--gofer-network-namespace=new" not in _run_argv("none")


def test_build_run_command_public_keeps_rootless_cgroup_tolerance(monkeypatch):
    """Dropping --rootless must not make runsc start configuring cgroups: the
    wrapper forces --ignore-cgroups for rootless configs, and only for them."""
    monkeypatch.delenv("RAY_SANDBOX_IGNORE_CGROUPS", raising=False)

    script = _run_argv("public")[2]
    assert "--ignore-cgroups" in script
    assert "--rootless" not in script

    privileged = _run_argv("public", rootless=False)[2]
    assert "--ignore-cgroups" not in privileged

    assert "--ignore-cgroups" not in _run_argv("none")


@pytest.mark.parametrize(
    "network,rootless", [("none", True), ("host", True), ("sandbox", False)]
)
def test_build_run_command_other_modes_exec_runsc(network, rootless):
    """Every mode but "public" runs runsc itself: a shell makes it ignore a
    Ctrl-C sent to its owner's process group, then execs it."""
    cmd = _run_argv(network, rootless=rootless)
    assert cmd[:5] == ["sh", "-c", "trap '' INT QUIT; exec \"$@\"", "sh", "runsc"]
    assert "slirp4netns" not in cmd
    assert cmd[cmd.index("--network") + 1] == network
    assert cmd[-6:] == [
        "run",
        "--pid-file",
        "/tmp/rd/sandbox.pid",
        "--bundle",
        "/tmp/rd",
        "sb-1",
    ]


_ID_MAPS = overlayfs.IdMaps(
    uid_map=((0, 1000, 1), (1, 100000, 65536)),
    gid_map=((0, 1000, 1), (1, 100000, 65536)),
)


def _rootfs_overlay_for(in_userns: bool):
    return overlayfs.RootfsOverlay(
        image="/cache/rootfs.erofs",
        mountpoint="/tmp/rd/rootfs",
        tmpfs_dir="/tmp/rd/overlayfs-tmpfs",
        userns=UserNamespaceType.PRIVATE if in_userns else UserNamespaceType.HOST,
        image_mount_mode=ImageMountMode.FUSE if in_userns else ImageMountMode.KERNEL,
        id_maps=_ID_MAPS if in_userns else None,
    )


# wrap's own argv is pinned in test_overlayfs, so these tests only check the
# command _build_run_command wraps, behind this marker.
_WRAPPED = "<wrapped by the rootfs overlay>"


def _launched(cmd: list) -> list:
    """The command the launch shell that ignores SIGINT and SIGQUIT execs."""
    assert cmd[:4] == ["sh", "-c", "trap '' INT QUIT; exec \"$@\"", "sh"]
    return cmd[4:]


def _mark_overlay_wrap(monkeypatch):
    monkeypatch.setattr(
        overlayfs.RootfsOverlay, "wrap", lambda self, command: [_WRAPPED, *command]
    )


def _boot_from_overlays(monkeypatch, overlay=True):
    """Have every sandbox created from here on need a kernel overlay, or
    none, whatever its spec."""
    monkeypatch.setattr(overlayfs, "needs_rootfs_overlay", lambda spec: overlay)


def _overlayfs_run_argv(
    network: str,
    in_userns: bool,
    rootless: bool = True,
    disk: str = "0",
) -> list:
    """`_build_run_command` for an overlayfs sandbox over fixed paths."""
    cfg = GVisorSandboxConfig(
        image="busybox:latest",
        network=network,
        rootless=rootless,
        disk=disk,
    )
    return GVisorSandboxBackend()._build_run_command(
        cfg, "/tmp/rd", "sb-1", rootfs_overlay=_rootfs_overlay_for(in_userns)
    )


@pytest.mark.parametrize("in_userns", [True, False])
@pytest.mark.parametrize(
    "network,rootless",
    [("none", True), ("none", False), ("host", True), ("sandbox", False)],
)
def test_build_run_command_overlayfs_sandbox_wraps_runsc_in_mount_namespace(
    monkeypatch, in_userns, network, rootless
):
    """An overlayfs sandbox's runsc starts in a private mount namespace that
    first mounts the sandbox's kernel overlay, under the launch shell that
    ignores interrupts. gVisor keeps writes made inside the sandbox in its
    --overlay2 layer."""
    _mark_overlay_wrap(monkeypatch)
    cmd = _launched(_overlayfs_run_argv(network, in_userns, rootless=rootless))

    assert cmd[0] == _WRAPPED
    runsc = cmd[1:]
    assert runsc[0] == "runsc"
    assert runsc[runsc.index("--overlay2") + 1] == "root:dir=/tmp/rd/runsc-overlay2"
    assert runsc[runsc.index("--network") + 1] == network
    assert runsc[-6:] == [
        "run",
        "--pid-file",
        "/tmp/rd/sandbox.pid",
        "--bundle",
        "/tmp/rd",
        "sb-1",
    ]


@pytest.mark.parametrize("in_userns", [True, False])
@pytest.mark.parametrize("rootless", [True, False])
@pytest.mark.parametrize("network", ["none", "public"])
def test_build_run_command_overlayfs_userns_drops_rootless(
    monkeypatch, in_userns, rootless, network
):
    """Inside a user namespace, runsc runs as mapped root without --rootless
    and keeps rootless mode's cgroup tolerance. Without one, its flags stay
    as they are, for network="public" too."""
    # --ignore-cgroups below must come from rootless mode alone.
    monkeypatch.delenv("RAY_SANDBOX_IGNORE_CGROUPS", raising=False)
    cmd = _overlayfs_run_argv(network, in_userns, rootless=rootless)

    # With network="public", runsc's argv is inside a bash script.
    words = " ".join(cmd).split()
    runsc = words[words.index("runsc") :]
    if in_userns:
        assert "--rootless" not in runsc
        assert ("--ignore-cgroups" in runsc) is rootless
    else:
        assert ("--rootless" in runsc) is rootless
        assert "--ignore-cgroups" not in runsc


@pytest.mark.parametrize("in_userns", [True, False])
@pytest.mark.parametrize("network", ["none", "public"])
def test_build_run_command_overlayfs_userns_gets_its_own_gofer_netns(
    in_userns, network
):
    """In a private user namespace, runsc's gofer gets a network namespace of
    its own, since it can't join the one runsc shares between gofers under
    --root when a sandbox outside that user namespace created it."""
    cmd = _overlayfs_run_argv(network, in_userns)

    words = " ".join(cmd).split()
    runsc = words[words.index("runsc") :]
    assert ("--gofer-network-namespace=new" in runsc) is in_userns


def test_build_run_command_disk_caps_an_overlayfs_sandboxs_overlay2():
    """disk caps an overlayfs sandbox's --overlay2 layer, as the rootfs
    annotations cap an EROFS sandbox's overlay."""
    cmd = _overlayfs_run_argv("none", in_userns=True, disk="64Mi")
    assert "--overlay2 root:dir=/tmp/rd/runsc-overlay2,size=67108864" in " ".join(cmd)


def test_build_run_command_erofs_sandbox_with_a_capped_workdir_has_no_overlay2():
    """An EROFS sandbox's workdir lives in the overlay its rootfs annotations
    give it, which they cap too, so runsc gets no --overlay2 flag."""
    cfg = GVisorSandboxConfig(image="busybox:latest", workdir="/work", disk="64Mi")
    cmd = GVisorSandboxBackend()._build_run_command(cfg, "/tmp/rd", "sb-1")
    assert not any(a.startswith("--overlay2") for a in cmd)


@pytest.mark.parametrize("in_userns", [True, False])
def test_build_run_command_public_overlayfs_sandbox_runs_in_its_overlay(
    monkeypatch, in_userns
):
    """With network="public", an overlayfs sandbox's whole namespace setup
    runs inside its overlay's namespaces. If those include a user namespace,
    the holder only adds a network namespace. Otherwise the holder adds a
    user namespace to own it, which slirp4netns and nft enter to get
    CAP_NET_ADMIN there, while runsc joins only the network namespace and
    keeps the overlay's owners."""
    _mark_overlay_wrap(monkeypatch)
    cmd = _launched(_overlayfs_run_argv("public", in_userns))

    assert cmd[0] == _WRAPPED
    inner = cmd[1:]
    assert inner[:2] == ["bash", "-c"]
    script = inner[2]
    holder_userns = "" if in_userns else "--user --map-root-user "
    assert (
        f"setpriv --pdeathsig KILL -- unshare {holder_userns}--net --fork "
        "--kill-child bash -c 'echo $$ > /tmp/rd/netns.pid; exec sleep infinity' & "
    ) in script
    nft_userns = "" if in_userns else "-U "
    assert (
        f"nsenter --preserve-credentials {nft_userns}-n -t $NSPID -- "
        "nft -f /tmp/rd/egress.nft"
    ) in script
    assert (
        "nsenter --preserve-credentials -n -t $NSPID -- "
        "setpriv --pdeathsig KILL -- runsc"
    ) in script
    assert ("--userns-path /proc/$NSPID/ns/user" in script) is not in_userns
    assert "--overlay2 root:dir=/tmp/rd/runsc-overlay2" in script


class _StopBeforeRun(Exception):
    pass


class _BundleRecordingImageManager:
    """Records what create_sandbox asks of it, and writes a bundle whose
    root.path is relative, as an _oci_spec_transform_fn may leave it."""

    def __init__(self, image):
        self.image = image
        self.bundle_kwargs = None
        self.rootfs_image_calls = []
        self.released = []

    def pull_image(self, image, **kwargs):
        return None

    def release_image(self, image, instance_id):
        self.released.append(image)

    def get_workdir(self, image):
        return None

    def get_rootfs_image(self, image):
        self.rootfs_image_calls.append(image)
        return self.image

    def prepare_oci_bundle(self, root_dir, **kwargs):
        self.bundle_kwargs = kwargs
        spec = {"root": {"path": "rootfs"}}
        transform = kwargs.get("_oci_spec_transform_fn")
        if transform is not None:
            spec = transform(spec) or spec
        path = os.path.join(root_dir, "config.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(spec, f)
        return path


def _stub_overlay_mount(monkeypatch, userns, image_mount_mode):
    """Have overlayfs sandboxes mount their rootfs this way, without probing."""
    monkeypatch.setattr(overlayfs.UserNamespaceType, "detect", lambda: userns)
    monkeypatch.setattr(
        overlayfs.ImageMountMode, "detect", lambda userns: image_mount_mode
    )
    monkeypatch.setattr(overlayfs.IdMaps, "detect", lambda: _ID_MAPS)


def _create_until_run(
    tmp_path,
    monkeypatch,
    overlay,
    userns=UserNamespaceType.PRIVATE,
    image_mount_mode=ImageMountMode.FUSE,
    gpu_ids=None,
):
    """Run create_sandbox with a recording image manager up to the point it
    would start runsc, and return what _build_run_command got and the
    manager."""
    monkeypatch.setattr(gvisor, "_RAY_SANDBOX_DIR", str(tmp_path / "sandboxes"))
    monkeypatch.setattr("shutil.which", lambda name: f"/usr/bin/{name}")
    _stub_overlay_mount(monkeypatch, userns, image_mount_mode)
    _boot_from_overlays(monkeypatch, overlay)
    captured = {}

    def _capture(
        config,
        root_dir,
        sandbox_id,
        restore=None,
        gpu_run_args=(),
        rootfs_overlay=None,
    ):
        # The failed create deletes its bundle, so check its directories now.
        captured.update(
            root_dir=root_dir,
            gpu_run_args=gpu_run_args,
            rootfs_overlay=rootfs_overlay,
            has_tmpfs_dir=rootfs_overlay is not None
            and os.path.isdir(rootfs_overlay.tmpfs_dir),
            has_overlay2_dir=os.path.isdir(os.path.join(root_dir, "runsc-overlay2")),
        )
        raise _StopBeforeRun()

    manager = _BundleRecordingImageManager(image=str(tmp_path / "rootfs.erofs"))
    backend = GVisorSandboxBackend(image_manager=manager)
    monkeypatch.setattr(backend, "_build_run_command", _capture)
    with pytest.raises(SandboxCreationError) as err:
        backend.create_sandbox(
            GVisorSandboxConfig(image="busybox:latest", gpu_ids=gpu_ids)
        )
    assert isinstance(err.value.__cause__, _StopBeforeRun)
    return captured, manager


@pytest.mark.parametrize(
    "userns, image_mount_mode",
    [
        (UserNamespaceType.HOST, ImageMountMode.KERNEL),
        (UserNamespaceType.HOST, ImageMountMode.FUSE),
        (UserNamespaceType.PRIVATE, ImageMountMode.FUSE),
    ],
)
def test_create_sandbox_prepares_overlayfs_sandbox(
    tmp_path, monkeypatch, userns, image_mount_mode
):
    """A sandbox that needs a kernel overlay boots from one over its cached
    EROFS image, which create_sandbox mounts at root.path resolved against
    the bundle."""
    captured, manager = _create_until_run(
        tmp_path, monkeypatch, True, userns, image_mount_mode
    )

    overlay = captured["rootfs_overlay"]
    assert manager.rootfs_image_calls == ["busybox:latest"]
    assert overlay.image == str(tmp_path / "rootfs.erofs")
    # The fake bundle's root.path is relative, so this checks it resolves
    # against the bundle.
    assert overlay.mountpoint == os.path.join(captured["root_dir"], "rootfs")
    assert overlay.userns is userns
    assert overlay.image_mount_mode is image_mount_mode
    assert captured["has_tmpfs_dir"]
    assert captured["has_overlay2_dir"]


def test_create_sandbox_erofs_sandbox_skips_overlay(tmp_path, monkeypatch):
    """A sandbox that doesn't need a kernel overlay boots straight from its
    EROFS image."""
    captured, manager = _create_until_run(tmp_path, monkeypatch, False)

    assert captured["rootfs_overlay"] is None
    assert not captured["has_overlay2_dir"]
    assert manager.rootfs_image_calls == []


def _create_overlayfs_sandbox(tmp_path, monkeypatch, manager):
    """Run create_sandbox for an overlayfs sandbox with ``manager``, which is
    expected to fail before runsc starts, release the image, and remove the
    sandbox's bundle directory."""
    sandboxes_dir = tmp_path / "sandboxes"
    monkeypatch.setattr(gvisor, "_RAY_SANDBOX_DIR", str(sandboxes_dir))
    _boot_from_overlays(monkeypatch)
    backend = GVisorSandboxBackend(image_manager=manager)
    try:
        backend.create_sandbox(GVisorSandboxConfig(image="busybox:latest"))
    finally:
        assert manager.released == ["busybox:latest"]
        assert not any(sandboxes_dir.glob("ray-sandbox-*"))


def test_create_sandbox_overlayfs_fails_where_overlays_cant_mount(
    tmp_path, monkeypatch
):
    """Where the overlay can't mount, an overlayfs sandbox fails with the
    reason the test mount gave."""
    fuse_error = "bash: line 1: erofsfuse: command not found"
    monkeypatch.setattr(overlayfs, "_has_mount_privileges", lambda: False)
    monkeypatch.setattr(overlayfs.IdMaps, "detect", lambda: _ID_MAPS)
    monkeypatch.setattr(
        overlayfs, "_probe_mount", lambda userns, image: (False, fuse_error)
    )
    manager = _BundleRecordingImageManager(image=str(tmp_path / "rootfs.erofs"))
    with pytest.raises(SandboxCreationError, match=fuse_error):
        _create_overlayfs_sandbox(tmp_path, monkeypatch, manager)


def test_overlayfs_mount_keeps_the_image_owners(tmp_path, overlay_mount):
    """Through the overlay, a file a user other than root owns in the image
    keeps its owner, whichever way the image is mounted, unless a worker
    running as a user other than root has no subordinate ids to map it to in a
    private user namespace."""
    tree = tmp_path / "tree"
    (tree / "home" / "app").mkdir(parents=True)
    (tree / "home" / "app" / "g").write_text("app")
    image = str(tmp_path / "rootfs.erofs")
    owners = {"home/app": (1000, 1000), "home/app/g": (1000, 1000)}
    image_utils.build_erofs_image(str(tree), owners, image)

    bundle = tmp_path / "bundle"
    overlay = overlayfs.prepare(
        image=image,
        mountpoint=str(bundle / "rootfs"),
        bundle_dir=str(bundle),
    )
    stat = ["stat", "-c", "%u:%g", os.path.join(overlay.mountpoint, "home/app/g")]
    res = subprocess.run(overlay.wrap(stat), capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr
    maps_only_root = (
        overlay.userns is UserNamespaceType.PRIVATE
        and overlay.id_maps is None
        and os.getuid() != 0
    )
    if maps_only_root:
        assert res.stdout.strip() == "65534:65534"
    else:
        assert res.stdout.strip() == "1000:1000"


def _pids_running(argv: list) -> list:
    """The pids of the processes whose command line is ``argv``."""
    target = "\0".join(argv) + "\0"
    pids = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/cmdline") as f:
                if f.read() == target:
                    pids.append(int(entry))
        except OSError:
            pass
    return pids


def test_killing_the_overlay_wrapper_stops_its_command(tmp_path, overlay_mount):
    """Killing the process that wraps a command in its kernel overlay, as a
    failed create or a wedged teardown does, stops the command too, rather
    than leaving it running with its mounts."""
    tree = tmp_path / "tree"
    tree.mkdir()
    image = str(tmp_path / "rootfs.erofs")
    image_utils.build_erofs_image(str(tree), {}, image)
    bundle = tmp_path / "bundle"
    overlay = overlayfs.prepare(
        image=image,
        mountpoint=str(bundle / "rootfs"),
        bundle_dir=str(bundle),
    )
    command = ["sleep", f"{1000 + os.getpid() % 1000}"]
    wrapper = subprocess.Popen(overlay.wrap(command))
    try:
        deadline = time.monotonic() + 30
        while not _pids_running(command):
            assert wrapper.poll() is None, "the wrapper exited early"
            assert time.monotonic() < deadline, "the command never started"
            time.sleep(0.1)
    finally:
        wrapper.kill()
        wrapper.wait()
    deadline = time.monotonic() + 10
    while _pids_running(command):
        assert time.monotonic() < deadline, "the command outlived its wrapper"
        time.sleep(0.1)


def _file_digest(path: str) -> str:
    """The SHA-256 of the file at ``path``."""
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def test_overlayfs_sandbox_leaves_cached_image_untouched(monkeypatch, overlay_mount):
    """Overlayfs sandboxes boot from an overlay over the cached EROFS image.
    Their writes never reach the image or another sandbox. The overlay's root
    matches the image's."""
    backend = GVisorSandboxBackend()
    manager = backend._image_manager
    manager.pull_image("busybox:latest", instance_id="image-snapshot")
    try:
        image = manager.get_rootfs_image("busybox:latest")
        before = _file_digest(image)
        erofs = backend.create_sandbox(
            GVisorSandboxConfig(image="busybox:latest", shell="/bin/sh")
        )
        _boot_from_overlays(monkeypatch)
        first = backend.create_sandbox(
            GVisorSandboxConfig(image="busybox:latest", shell="/bin/sh")
        )
        second = backend.create_sandbox(
            GVisorSandboxConfig(image="busybox:latest", shell="/bin/sh")
        )
        try:
            assert backend.exec_command(first, "touch /etc/probe").exit_code == 0
            for other in (second, erofs):
                res = backend.exec_command(other, "test -e /etc/probe")
                assert res.exit_code != 0
            stat_root_mode = "stat -c %a /"
            assert (
                backend.exec_command(first, stat_root_mode).stdout
                == backend.exec_command(erofs, stat_root_mode).stdout
            )
        finally:
            for sb in (erofs, first, second):
                backend.delete_sandbox(sb)
        assert _file_digest(image) == before
    finally:
        manager.release_image("busybox:latest", "image-snapshot")


def test_overlayfs_sandbox_with_host_network_can_write_rootfs(
    monkeypatch, overlay_mount
):
    """A network="host" overlayfs sandbox boots and can write its rootfs."""
    _boot_from_overlays(monkeypatch)
    backend = GVisorSandboxBackend()
    sb = backend.create_sandbox(
        GVisorSandboxConfig(
            image="busybox:latest",
            shell="/bin/sh",
            network="host",
        )
    )
    try:
        res = backend.exec_command(sb, "touch /probe && echo ok")
        assert res.exit_code == 0, res.stderr
    finally:
        backend.delete_sandbox(sb)


def test_overlayfs_sandbox_disk_caps_its_writes(monkeypatch, overlay_mount):
    """disk caps the writes made inside a writable overlayfs sandbox. Writes
    past it fail with ENOSPC, and the sandbox keeps working."""
    _boot_from_overlays(monkeypatch)
    backend = GVisorSandboxBackend()
    sb = backend.create_sandbox(
        GVisorSandboxConfig(image="busybox:latest", shell="/bin/sh", disk="64Mi")
    )
    try:
        res = backend.exec_command(sb, "dd if=/dev/zero of=/fill bs=1M count=128")
        assert res.exit_code != 0
        assert "No space left on device" in res.stderr
        # Deleting frees the space, and the sandbox keeps working.
        res = backend.exec_command(
            sb, "rm /fill && dd if=/dev/zero of=/again bs=1M count=32 && echo ok"
        )
        assert res.stdout.endswith("ok\n"), res.stderr
    finally:
        backend.delete_sandbox(sb)


def test_overlayfs_sandbox_with_public_network(
    monkeypatch, ensure_slirp4netns, overlay_mount
):
    """A network="public" overlayfs sandbox boots with a writable rootfs and
    its tap device."""
    _boot_from_overlays(monkeypatch)
    backend = GVisorSandboxBackend()
    sb = backend.create_sandbox(
        GVisorSandboxConfig(
            image="busybox:latest",
            shell="/bin/sh",
            network="public",
        )
    )
    try:
        res = backend.exec_command(sb, "touch /probe && ip addr show tap0")
        assert res.exit_code == 0, res.stderr
    finally:
        backend.delete_sandbox(sb)


def _with_prestart_hook(spec):
    """Add an OCI hook that runs on the host before the sandbox starts, and
    writes /hook-marker into its rootfs, as hooks that set up a sandbox do.
    runsc passes the hook the sandbox's state, whose bundle holds the rootfs."""
    script = (
        'bundle=$(sed -n \'s/.*"bundle":"\\([^"]*\\)".*/\\1/p\'); '
        'echo hook > "$bundle/rootfs/hook-marker"'
    )
    hook = {"path": "/bin/sh", "args": ["sh", "-c", script]}
    spec.setdefault("hooks", {})["createRuntime"] = [hook]
    return spec


def test_overlayfs_sandbox_runs_prestart_hooks_in_its_overlay(overlay_mount):
    """Sandboxes with hooks that run before they start boot from an overlay
    over the cached EROFS image, which the hooks write into. The hooks' writes
    never reach the image or a sandbox without them."""
    backend = GVisorSandboxBackend()
    manager = backend._image_manager
    manager.pull_image("busybox:latest", instance_id="image-snapshot")
    try:
        image = manager.get_rootfs_image("busybox:latest")
        before = _file_digest(image)
        hooked = backend.create_sandbox(
            GVisorSandboxConfig(
                image="busybox:latest",
                shell="/bin/sh",
                _oci_spec_transform_fn=_with_prestart_hook,
            )
        )
        erofs = backend.create_sandbox(
            GVisorSandboxConfig(image="busybox:latest", shell="/bin/sh")
        )
        try:
            res = backend.exec_command(hooked, "cat /hook-marker")
            assert res.stdout.strip() == "hook", res.stderr
            assert backend.exec_command(hooked, "touch /etc/probe").exit_code == 0
            assert backend.exec_command(erofs, "test -e /hook-marker").exit_code != 0
        finally:
            for sb in (erofs, hooked):
                backend.delete_sandbox(sb)
        assert _file_digest(image) == before
    finally:
        manager.release_image("busybox:latest", "image-snapshot")


def test_terminate_tree_kills_only_a_launch_process_that_hangs(monkeypatch):
    """The launch process shares its owner's process group, so teardown never
    signals a group. It reaps a launch process that exits on its own, and
    SIGKILLs only one that hangs."""
    monkeypatch.setattr(
        "ray.experimental.sandbox.backend.gvisor._TREE_EXIT_GRACE_SECONDS", 0.2
    )
    exits = subprocess.Popen(["true"])
    hangs = subprocess.Popen(["sleep", "60"])
    signaled_groups = []
    monkeypatch.setattr(os, "killpg", lambda pgid, sig: signaled_groups.append(pgid))
    backend = GVisorSandboxBackend()
    backend._terminate_tree(exits)
    backend._terminate_tree(hangs)
    assert signaled_groups == []
    assert (exits.returncode, hangs.returncode) == (0, -signal.SIGKILL)


def test_render_egress_ruleset_pins_the_policy():
    """The ruleset is the enforcement, so pin its exact text: default drop;
    loopback and DNS to the resolvers on port 53 first; then the denylist;
    then one accept per allowed network in its family."""
    text = _render_egress_ruleset(
        ["52.0.0.0/8", "10.0.1.5/24", "2001:db8::/32"],
        ["8.8.8.8"],
        denied=["169.254.0.0/16", "127.0.0.1/32", "127.0.0.0/8", "fe80::/10"],
    )
    assert text == (
        "flush ruleset\n"
        "table inet ray_sandbox_egress {\n"
        "    chain output {\n"
        "        type filter hook output priority 0; policy drop;\n"
        '        oif "lo" accept\n'
        "        ip daddr 8.8.8.8 udp dport 53 accept\n"
        "        ip daddr 8.8.8.8 tcp dport 53 accept\n"
        "        ip daddr { 127.0.0.0/8, 169.254.0.0/16 } drop\n"
        "        ip6 daddr { fe80::/10 } drop\n"
        "        ip daddr 52.0.0.0/8 accept\n"
        "        ip daddr 10.0.1.0/24 accept\n"
        "        ip6 daddr 2001:db8::/32 accept\n"
        "    }\n"
        "}\n"
    )


def test_render_egress_ruleset_ports_and_internet():
    """A port entry accepts only that port, for TCP and UDP, after the
    denylist. "internet" is every address outside the non-public IPv4
    networks, plus IPv6 global unicast."""
    text = _render_egress_ruleset(
        [
            "10.0.0.5:8000",
            "[2001:db8::1]:443-444",
            "169.254.169.254:80",
            "10.0.0.0/8:22",
            "internet",
        ],
        ["8.8.8.8"],
        denied=["169.254.0.0/16"],
    )
    rules = [line.strip() for line in text.splitlines()[5:-2]]
    not_public = " ".join(f"ip daddr != {net}" for net in INTERNET_EXCLUDED_IPV4)
    assert rules == [
        "ip daddr 8.8.8.8 udp dport 53 accept",
        "ip daddr 8.8.8.8 tcp dport 53 accept",
        "ip daddr { 169.254.0.0/16 } drop",
        "ip daddr 10.0.0.5/32 tcp dport 8000 accept",
        "ip daddr 10.0.0.5/32 udp dport 8000 accept",
        "ip6 daddr 2001:db8::1/128 tcp dport 443-444 accept",
        "ip6 daddr 2001:db8::1/128 udp dport 443-444 accept",
        # The denylist's drop above already took it.
        "ip daddr 169.254.169.254/32 tcp dport 80 accept",
        "ip daddr 169.254.169.254/32 udp dport 80 accept",
        "ip daddr 10.0.0.0/8 tcp dport 22 accept",
        "ip daddr 10.0.0.0/8 udp dport 22 accept",
        f"{not_public} accept",
        "ip6 daddr 2000::/3 accept",
    ]
    assert "ip daddr != 10.0.0.0/8" in not_public
    assert "ip daddr != 198.18.0.0/15" in not_public


def test_render_egress_ruleset_empty_allowlist_keeps_only_dns():
    text = _render_egress_ruleset([], ["8.8.8.8", "1.1.1.1"], denied=["169.254.0.0/16"])
    assert "ip daddr 8.8.8.8 udp dport 53 accept" in text
    assert "ip daddr 1.1.1.1 tcp dport 53 accept" in text
    # Loopback plus two resolvers times two protocols: nothing else.
    assert text.count(" accept") == 5
    with pytest.raises(ValueError, match="dns"):
        _render_egress_ruleset([], ["resolver.internal"], denied=[])


def test_write_egress_ruleset_defaults_to_public_dns_and_adds_the_guard(
    tmp_path, monkeypatch
):
    # The built-in resolvers, whatever this node sets.
    monkeypatch.delenv("RAY_SANDBOX_DEFAULT_DNS", raising=False)
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.96.0.1")
    path = _write_egress_ruleset(str(tmp_path), ["10.0.0.0/8"], None)
    assert path == str(tmp_path / "egress.nft")
    text = (tmp_path / "egress.nft").read_text()
    assert "ip daddr 10.0.0.0/8 accept" in text
    for server in DEFAULT_PUBLIC_DNS:
        assert f"ip daddr {server} udp dport 53 accept" in text
    (always_denied,) = [line for line in text.splitlines() if "169.254" in line]
    assert "10.96.0.1/32" in always_denied and always_denied.endswith(" drop")
    # Written atomically: no temp file remains.
    assert [p.name for p in tmp_path.iterdir()] == ["egress.nft"]


def test_write_egress_ruleset_allows_the_node_default_resolvers(tmp_path, monkeypatch):
    """The egress filter lets DNS reach the resolvers RAY_SANDBOX_DEFAULT_DNS
    names, and no longer the public ones."""
    monkeypatch.setenv("RAY_SANDBOX_DEFAULT_DNS", "103.247.36.36")
    _write_egress_ruleset(str(tmp_path), ["internet"], None)
    text = (tmp_path / "egress.nft").read_text()
    assert "ip daddr 103.247.36.36 udp dport 53 accept" in text
    for server in DEFAULT_PUBLIC_DNS:
        assert f"ip daddr {server} udp dport 53 accept" not in text


def test_write_egress_ruleset_writes_nothing_with_a_bad_denylist(tmp_path, monkeypatch):
    """No ruleset is written when RAY_SANDBOX_EGRESS_DENY can't be read, so a
    typo there never starts a sandbox without the operator's denylist."""
    monkeypatch.setenv("RAY_SANDBOX_EGRESS_DENY", "apiserver.internal")
    with pytest.raises(ValueError, match="apiserver.internal"):
        _write_egress_ruleset(str(tmp_path), ["internet"], None)
    assert list(tmp_path.iterdir()) == []


def test_build_run_command_public_installs_ruleset_before_runsc():
    """Every public sandbox gets its ruleset once the tap is up and before
    runsc starts, and a failed install aborts the start instead of leaving
    egress open."""
    install = (
        "nsenter --preserve-credentials -U -n -t $NSPID -- nft -f /tmp/rd/egress.nft || "
        '{ echo "egress ruleset install failed" >&2; exit 1; }; '
    )
    for cidr_allowlist in (None, ["10.0.0.0/8"]):
        script = _run_argv("public", cidr_allowlist=cidr_allowlist)[2]
        assert install in script
        tap_ready = script.index("[ -s /tmp/rd/slirp4netns.ready ] ||")
        runsc_start = script.index(
            "nsenter --preserve-credentials -U -n -t $NSPID -- "
            "setpriv --pdeathsig KILL -- runsc"
        )
        assert tap_ready < script.index(install) < runsc_start


class _StubImageManager:
    """Just enough of an image manager to reach the run command."""

    def __init__(self):
        self.released = []

    def pull_image(self, *args, **kwargs):
        return None

    def get_workdir(self, image):
        return None

    def prepare_oci_bundle(self, root_dir, **kwargs):
        path = os.path.join(root_dir, "config.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"root": {"path": "rootfs"}}, f)
        return path

    def release_image(self, image, instance_id):
        self.released.append(instance_id)


def test_create_public_sandbox_installs_the_default_allowlist(tmp_path, monkeypatch):
    """A public sandbox created without an allowlist runs under the default,
    the public internet behind the guard; if the guard can't be read, the
    sandbox doesn't start."""
    monkeypatch.setattr(
        "ray.experimental.sandbox.backend.gvisor._RAY_SANDBOX_DIR", str(tmp_path)
    )
    monkeypatch.setattr(
        "ray.experimental.sandbox.backend.gvisor.shutil.which",
        lambda name: f"/usr/bin/{name}",
    )

    class _Started(Exception):
        pass

    rulesets = []

    def fake_popen(args, **kwargs):
        # The failed create deletes its bundle, so read the ruleset now.
        (root_dir,) = tmp_path.iterdir()
        rulesets.append((root_dir / "egress.nft").read_text())
        raise _Started(args)

    monkeypatch.setattr(
        "ray.experimental.sandbox.backend.gvisor.subprocess.Popen", fake_popen
    )
    backend = GVisorSandboxBackend(image_manager=_StubImageManager())
    with pytest.raises(SandboxCreationError) as err:
        backend.create_sandbox(_public_config())
    assert isinstance(err.value.__cause__, _Started)
    (text,) = rulesets
    not_public = " ".join(f"ip daddr != {net}" for net in INTERNET_EXCLUDED_IPV4)
    assert f"{not_public} accept" in text
    assert "169.254.0.0/16" in text

    monkeypatch.setenv("RAY_SANDBOX_EGRESS_DENY", "apiserver.internal")
    images = _StubImageManager()
    backend = GVisorSandboxBackend(image_manager=images)
    bundles = set(tmp_path.iterdir())
    with pytest.raises(SandboxCreationError, match="apiserver.internal"):
        backend.create_sandbox(_public_config())
    assert len(images.released) == 1
    # The failed create deletes its bundle rather than leaving it locked.
    assert set(tmp_path.iterdir()) <= bundles


def test_set_egress_allowlist_needs_a_public_sandbox(tmp_path):
    """Only a network="public" sandbox has an allowlist, and the change never
    runs without the namespace holder (`flush ruleset` must not run anywhere
    but inside the sandbox's own namespace)."""
    backend = GVisorSandboxBackend(image_manager=object())
    with pytest.raises(SandboxNotFoundError):
        backend.set_egress_allowlist("nope", ["10.0.0.0/8"])

    backend._sandbox_metadata["sb-none"] = {
        "root_dir": str(tmp_path),
        "config": GVisorSandboxConfig(image="busybox:latest", shell="/bin/sh"),
        "egress_allowlist": None,
    }
    with pytest.raises(SandboxError, match="only network='public'"):
        backend.set_egress_allowlist("sb-none", ["10.0.0.0/8"])

    backend._sandbox_metadata["sb-public"] = {
        "root_dir": str(tmp_path),
        "config": _public_config(),
        "egress_allowlist": ["internet"],
    }
    with pytest.raises(ValueError, match="example.com"):
        backend.set_egress_allowlist("sb-public", ["example.com"])
    with pytest.raises(SandboxError, match="namespace holder"):
        backend.set_egress_allowlist("sb-public", ["10.0.0.0/8"])
    assert not (tmp_path / "egress.nft").exists()


# Tests that use this process as a sandbox's namespace holder.
_needs_proc_ns = pytest.mark.skipif(
    not os.path.isdir("/proc/self/ns"), reason="needs Linux /proc/<pid>/ns"
)


def _fd_namespace_ids(fds) -> list:
    return [(os.fstat(fd).st_dev, os.fstat(fd).st_ino) for fd in fds]


@_needs_proc_ns
def test_set_egress_allowlist_reinstalls_ruleset_in_the_namespace(
    tmp_path, monkeypatch
):
    """The update rewrites the ruleset and loads it through fds of the
    holder's namespaces, closed afterwards; a failed load keeps the file
    describing the rules in force."""
    (tmp_path / "netns.pid").write_text(f"{os.getpid()}\n")
    holder_ns = _namespace_ids(os.getpid())
    cfg = GVisorSandboxConfig(
        image="busybox:latest",
        shell="/bin/sh",
        network="public",
        cidr_allowlist=["0.0.0.0/0"],
        dns=["10.0.0.2"],
    )
    _write_egress_ruleset(str(tmp_path), cfg.cidr_allowlist, cfg.dns)
    backend = GVisorSandboxBackend(image_manager=object())
    backend._sandbox_metadata["sb-1"] = {
        "root_dir": str(tmp_path),
        "config": cfg,
        "egress_allowlist": ["0.0.0.0/0"],
        "netns_ids": holder_ns,
    }

    class _Completed:
        def __init__(self, returncode, stderr=b""):
            self.returncode = returncode
            self.stderr = stderr

    calls = []

    def fake_run(args, pass_fds=(), **kwargs):
        calls.append((args, list(pass_fds), _fd_namespace_ids(pass_fds)))
        return _Completed(0)

    monkeypatch.setattr(
        "ray.experimental.sandbox.backend.gvisor.subprocess.run", fake_run
    )
    backend.set_egress_allowlist("sb-1", ["52.0.0.1"])
    ((args, (user_fd, net_fd), passed_ns),) = calls
    assert args == [
        "nsenter",
        "--preserve-credentials",
        f"--user=/proc/self/fd/{user_fd}",
        f"--net=/proc/self/fd/{net_fd}",
        "--",
        "nft",
        "-f",
        str(tmp_path / "egress.nft"),
    ]
    assert passed_ns == holder_ns
    for fd in (user_fd, net_fd):
        # Closed (or reused for something else): no namespace fd leaks.
        try:
            assert _fd_namespace_ids([fd])[0] not in holder_ns
        except OSError:
            pass
    text = (tmp_path / "egress.nft").read_text()
    assert "ip daddr 52.0.0.1/32 accept" in text
    assert "0.0.0.0/0" not in text
    assert "ip daddr 10.0.0.2 udp dport 53 accept" in text
    assert backend._sandbox_metadata["sb-1"]["egress_allowlist"] == ["52.0.0.1/32"]

    monkeypatch.setattr(
        "ray.experimental.sandbox.backend.gvisor.subprocess.run",
        lambda args, **kwargs: _Completed(1, b"Error: Protocol not supported"),
    )
    with pytest.raises(SandboxError, match="Protocol not supported"):
        backend.set_egress_allowlist("sb-1", ["10.0.0.0/8"])
    assert "ip daddr 52.0.0.1/32 accept" in (tmp_path / "egress.nft").read_text()
    assert backend._sandbox_metadata["sb-1"]["egress_allowlist"] == ["52.0.0.1/32"]


@_needs_proc_ns
def test_set_egress_allowlist_refuses_a_reused_holder_pid(tmp_path, monkeypatch):
    """Once the holder exits, its pid can name any process. An update must
    then be refused before nft runs, whatever that process is."""
    # A live process outside the sandbox's namespaces: this one.
    (tmp_path / "netns.pid").write_text(f"{os.getpid()}\n")
    cfg = GVisorSandboxConfig(
        image="busybox:latest",
        shell="/bin/sh",
        network="public",
        cidr_allowlist=["1.1.1.1"],
    )
    rules = Path(_write_egress_ruleset(str(tmp_path), cfg.cidr_allowlist, cfg.dns))
    before = rules.read_text()
    monkeypatch.setattr(
        "ray.experimental.sandbox.backend.gvisor.subprocess.run",
        lambda *args, **kwargs: pytest.fail("nft ran outside the sandbox"),
    )
    backend = GVisorSandboxBackend(image_manager=object())
    # The namespaces recorded at creation, which this process isn't in; then
    # a sandbox whose namespaces are unknown.
    for recorded in ([(0, 1), (0, 2)], None):
        backend._sandbox_metadata["sb-1"] = {
            "root_dir": str(tmp_path),
            "config": cfg,
            "egress_allowlist": ["1.1.1.1/32"],
            "netns_ids": recorded,
        }
        with pytest.raises(SandboxError, match="namespace holder"):
            backend.set_egress_allowlist("sb-1", list(ALLOW_ALL_CIDRS))
        assert rules.read_text() == before
        assert backend._sandbox_metadata["sb-1"]["egress_allowlist"] == ["1.1.1.1/32"]


@_needs_proc_ns
def test_holder_namespace_ids_reject_a_pid_in_the_workers_namespaces(tmp_path):
    """Creation records the holder's namespaces only if netns.pid names a
    process outside this one's, so a later update can't be pointed here."""
    assert _holder_namespace_ids(str(tmp_path)) is None
    for pid in (str(os.getpid()), "not-a-pid"):
        (tmp_path / "netns.pid").write_text(f"{pid}\n")
        assert _holder_namespace_ids(str(tmp_path)) is None


def test_holder_namespace_ids_accept_a_holder_in_the_workers_user_namespace(
    tmp_path, monkeypatch
):
    """An overlayfs sandbox on a worker with mount privileges keeps the
    worker's user namespace, so only a holder in the worker's network
    namespace is taken for a pid that isn't the holder."""
    own = [(1, 10), (1, 20)]
    holder = [(1, 10), (1, 21)]
    monkeypatch.setattr(
        netns, "_namespace_ids", lambda pid: holder if pid == 12345 else own
    )
    (tmp_path / "netns.pid").write_text("12345\n")
    assert _holder_namespace_ids(str(tmp_path)) == holder


@_needs_proc_ns
def test_set_egress_allowlist_skips_the_workers_own_user_namespace(
    tmp_path, monkeypatch
):
    """A sandbox in this process's user namespace has its ruleset reloaded in
    its network namespace alone, since nsenter can't enter the user
    namespace it's already in."""
    (tmp_path / "netns.pid").write_text(f"{os.getpid()}\n")
    cfg = GVisorSandboxConfig(
        image="busybox:latest",
        shell="/bin/sh",
        network="public",
        cidr_allowlist=["0.0.0.0/0"],
    )
    _write_egress_ruleset(str(tmp_path), cfg.cidr_allowlist, cfg.dns)
    backend = GVisorSandboxBackend(image_manager=object())
    backend._sandbox_metadata["sb-1"] = {
        "root_dir": str(tmp_path),
        "config": cfg,
        "egress_allowlist": ["0.0.0.0/0"],
        "netns_ids": _namespace_ids(os.getpid()),
        "enter_userns": False,
    }
    calls = []

    class _Completed:
        returncode = 0
        stderr = b""

    def fake_run(args, **kwargs):
        calls.append(args)
        return _Completed()

    monkeypatch.setattr(
        "ray.experimental.sandbox.backend.gvisor.subprocess.run", fake_run
    )
    backend.set_egress_allowlist("sb-1", ["52.0.0.1"])
    ((args),) = calls
    assert not any(a.startswith("--user=") for a in args)
    assert any(a.startswith("--net=") for a in args)


@_needs_proc_ns
def test_set_egress_allowlist_serializes_concurrent_updates(tmp_path, monkeypatch):
    """Overlapping updates run one at a time, so the ruleset loaded last is
    the list the backend records."""
    (tmp_path / "netns.pid").write_text(f"{os.getpid()}\n")
    cfg = GVisorSandboxConfig(
        image="busybox:latest",
        shell="/bin/sh",
        network="public",
        cidr_allowlist=["0.0.0.0/0"],
        dns=["10.0.0.2"],
    )
    _write_egress_ruleset(str(tmp_path), cfg.cidr_allowlist, cfg.dns)
    backend = GVisorSandboxBackend(image_manager=object())
    backend._sandbox_metadata["sb-1"] = {
        "root_dir": str(tmp_path),
        "config": cfg,
        "egress_allowlist": ["0.0.0.0/0"],
        "netns_ids": _namespace_ids(os.getpid()),
    }
    loaded = []
    inside = [0, 0]  # [current, peak]
    counter_lock = threading.Lock()

    class _Completed:
        returncode = 0
        stderr = b""

    def slow_nft(args, **kwargs):
        with counter_lock:
            inside[0] += 1
            inside[1] = max(inside[1], inside[0])
        loaded.append((tmp_path / "egress.nft").read_text())
        time.sleep(0.05)
        with counter_lock:
            inside[0] -= 1
        return _Completed()

    monkeypatch.setattr(
        "ray.experimental.sandbox.backend.gvisor.subprocess.run", slow_nft
    )
    threads = [
        threading.Thread(target=backend.set_egress_allowlist, args=("sb-1", [cidr]))
        for cidr in ("52.0.0.1", "52.0.0.2", "52.0.0.3")
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert inside[1] == 1
    (recorded,) = backend._sandbox_metadata["sb-1"]["egress_allowlist"]
    assert f"ip daddr {recorded} accept" in loaded[-1]
    assert f"ip daddr {recorded} accept" in (tmp_path / "egress.nft").read_text()


def _fake_public_sandbox(root_dir: Path, cidrs: list) -> dict:
    """Metadata of a public sandbox whose namespace holder is this process."""
    root_dir.mkdir()
    (root_dir / "netns.pid").write_text(f"{os.getpid()}\n")
    cfg = GVisorSandboxConfig(
        image="busybox:latest", shell="/bin/sh", network="public", cidr_allowlist=cidrs
    )
    _write_egress_ruleset(str(root_dir), cfg.cidr_allowlist, cfg.dns)
    return {
        "root_dir": str(root_dir),
        "config": cfg,
        "egress_allowlist": cfg.cidr_allowlist,
        "netns_ids": _namespace_ids(os.getpid()),
    }


def test_resolver_probe_names_the_first_unreachable_resolver():
    """The probe sends each resolver one datagram and names the first whose
    send fails. A broadcast address fails on any host, because the probe's
    socket doesn't set SO_BROADCAST."""
    probe = [sys.executable, "-I", "-c", _RESOLVER_PROBE]
    reached = subprocess.run(
        probe + ["127.0.0.1"], capture_output=True, text=True, timeout=30
    )
    assert reached.returncode == 0, reached.stderr
    failed = subprocess.run(
        probe + ["127.0.0.1", "255.255.255.255"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert failed.returncode == _RESOLVER_UNREACHABLE, failed.stderr
    server, reason = failed.stdout.strip().split("\t")
    assert server == "255.255.255.255"
    assert reason


@_needs_proc_ns
def test_unreachable_resolver_probes_inside_the_sandbox(tmp_path, monkeypatch):
    """The probe runs in the sandbox's network namespace, entered through an
    fd, and enters its user namespace only if this process isn't root. Only
    its own verdict counts, so a probe that can't run blocks nothing."""
    backend = GVisorSandboxBackend(image_manager=object())
    backend._sandbox_metadata["sb-1"] = _fake_public_sandbox(
        tmp_path / "sb", ["internet"]
    )
    results = []
    calls = []

    def fake_run(args, pass_fds=(), **kwargs):
        calls.append((args, _fd_namespace_ids(pass_fds)))
        result = results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(
        "ray.experimental.sandbox.backend.gvisor.subprocess.run", fake_run
    )
    results.append(
        subprocess.CompletedProcess(
            [], _RESOLVER_UNREACHABLE, "10.16.0.10\tOperation not permitted\n", ""
        )
    )
    assert backend._unreachable_resolver("sb-1", ["10.16.0.10"]) == (
        "10.16.0.10",
        "Operation not permitted",
    )
    ((args, passed_ns),) = calls
    assert args[:2] == ["nsenter", "--preserve-credentials"]
    assert args[-5:] == [sys.executable, "-I", "-c", _RESOLVER_PROBE, "10.16.0.10"]
    assert passed_ns == _namespace_ids(os.getpid())
    entered = [arg.split("=")[0] for arg in args if arg.startswith("--") and "=" in arg]
    assert entered == (["--net"] if os.geteuid() == 0 else ["--user", "--net"])

    for result in (
        subprocess.CompletedProcess([], 0, "", ""),
        subprocess.CompletedProcess([], 1, "", "nsenter: reassociate failed"),
        subprocess.TimeoutExpired("nsenter", 10),
    ):
        results.append(result)
        assert backend._unreachable_resolver("sb-1", ["10.16.0.10"]) is None


def test_the_node_default_resolvers_are_checked_until_a_sandbox_reaches_them(
    monkeypatch,
):
    """RAY_SANDBOX_DEFAULT_DNS gets the check that a sandbox's own dns gets,
    so a resolver that no sandbox can reach fails creates instead of every
    lookup. It's the same for every sandbox, so one success is enough."""
    backend = GVisorSandboxBackend(image_manager=_RecordingImageManager())
    probed, deleted = [], []
    # Whether the probe ran, and what it couldn't reach.
    answer = [(True, ("10.0.0.2", "Operation not permitted"))]
    monkeypatch.setattr(
        backend,
        "_probe_resolvers",
        lambda sandbox_id, resolvers: probed.append(resolvers) or answer[0],
    )
    monkeypatch.setattr(backend, "delete_sandbox", deleted.append)
    public = GVisorSandboxConfig(image="busybox:latest", network="public")

    # The built-in resolvers aren't checked.
    monkeypatch.delenv("RAY_SANDBOX_DEFAULT_DNS", raising=False)
    backend._check_dns_reachable(public, "sb-1")
    assert probed == []

    monkeypatch.setenv("RAY_SANDBOX_DEFAULT_DNS", "10.0.0.2")
    with pytest.raises(
        SandboxCreationError, match="RAY_SANDBOX_DEFAULT_DNS resolver 10.0.0.2 isn't"
    ):
        backend._check_dns_reachable(public, "sb-1")
    assert deleted == ["sb-1"]
    # A probe that couldn't run proves nothing: the next sandbox checks again.
    answer[0] = (False, None)
    backend._check_dns_reachable(public, "sb-2")
    answer[0] = (True, None)
    backend._check_dns_reachable(public, "sb-3")
    backend._check_dns_reachable(public, "sb-4")  # Reached once: not again.
    assert probed == [["10.0.0.2"]] * 3

    # A sandbox's own dns is checked each time.
    own = GVisorSandboxConfig(
        image="busybox:latest", network="public", dns=["10.0.0.9"]
    )
    backend._check_dns_reachable(own, "sb-5")
    backend._check_dns_reachable(own, "sb-6")
    assert probed[3:] == [["10.0.0.9"]] * 2


class _RecordingImageManager:
    def __init__(self):
        self.released = []

    def pull_image(self, *args, **kwargs):
        raise RuntimeError("pull failed")

    def release_image(self, image, instance_id):
        self.released.append((image, instance_id))


@pytest.fixture
def private_bundles(tmp_path, monkeypatch):
    """Point the backend at an empty bundle directory, with a fake runsc that
    logs its arguments to ``runsc.log`` in the returned directory. Creates
    start no background reclaim, so only the test reclaims there."""
    monkeypatch.setattr(gvisor, "_RAY_SANDBOX_DIR", str(tmp_path / "sandbox"))
    monkeypatch.setattr(
        GVisorSandboxBackend, "_maybe_reclaim_unowned_bundles", lambda self: None
    )
    runsc = tmp_path / "runsc"
    runsc.write_text('#!/bin/sh\necho "$@" >> "$(dirname "$0")/runsc.log"\n')
    runsc.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    return tmp_path


@pytest.mark.parametrize(
    "mounts",
    [
        None,
        {},
        {"/data": "/srv/inbox", "/weights": "/srv/model.bin"},
        {"/existing": "/srv/replacement"},
    ],
)
@pytest.mark.parametrize(
    "existing_destinations",
    [None, [], ["/existing"], ["/existing", "/data", "/existing"]],
)
@pytest.mark.parametrize("replace_spec", [False, True])
def test_prepare_bundle_readonly_host_mounts(
    tmp_path, monkeypatch, mounts, existing_destinations, replace_spec
) -> None:
    existing_mounts = [
        {
            "destination": destination,
            "type": "bind",
            "source": f"/srv/original-{i}",
            "options": ["rbind", "rw"],
        }
        for i, destination in enumerate(existing_destinations or [])
    ]

    def transform(spec: dict) -> dict | None:
        if replace_spec:
            spec = spec.copy()
        if existing_destinations is not None:
            spec["mounts"] = list(existing_mounts)
        if replace_spec:
            return spec

    inspected_specs = []

    def needs_overlay(spec: dict) -> bool:
        inspected_specs.append(spec)
        return False

    monkeypatch.setattr(overlayfs, "needs_rootfs_overlay", needs_overlay)
    manager = _BundleRecordingImageManager(image=str(tmp_path / "rootfs.erofs"))
    prepared_specs = []
    prepare_oci_bundle = manager.prepare_oci_bundle

    def prepare_bundle(**kwargs) -> str:
        path = prepare_oci_bundle(**kwargs)
        prepared_specs.append(json.loads(Path(path).read_text()))
        return path

    monkeypatch.setattr(manager, "prepare_oci_bundle", prepare_bundle)
    backend = GVisorSandboxBackend(image_manager=manager)
    config = GVisorSandboxConfig(
        image="busybox:latest", mounts=mounts, _oci_spec_transform_fn=transform
    )
    assert backend._prepare_bundle(config, str(tmp_path), "/") is None

    spec = json.loads((tmp_path / "config.json").read_text())
    expected_mounts = [
        mount for mount in existing_mounts if mount["destination"] not in (mounts or {})
    ] + [
        {
            "destination": target,
            "type": "bind",
            "source": source,
            "options": ["rbind", "ro"],
        }
        for target, source in (mounts or {}).items()
    ]
    assert spec.get("mounts", []) == expected_mounts
    if existing_destinations is None and not mounts:
        assert "mounts" not in spec
    assert prepared_specs == [spec]
    assert inspected_specs == [spec]


def test_reclaim_takes_only_bundles_whose_owner_is_gone(private_bundles, monkeypatch):
    """A bundle whose owner file nobody holds loses its runsc state, its files
    and its image pin. A live owner's bundle, one still being created, one an
    earlier Ray made, and anything not named like a bundle stay."""
    monkeypatch.delenv("RAY_SANDBOX_IGNORE_CGROUPS")
    images = _RecordingImageManager()
    backend = GVisorSandboxBackend(image_manager=images)
    bundles = Path(gvisor._RAY_SANDBOX_DIR)

    def bundle(name, image=None, **config):
        root = bundles / name
        root.mkdir(parents=True)
        (root / "overlay").write_bytes(b"\0" * 1024)
        if image:
            config = GVisorSandboxConfig(image=image, **config)
            return backend._own_bundle(config, str(root))

    live = bundle("ray-sandbox-00000000000a", "busybox:latest")
    bundle("ray-sandbox-00000000000b", "python:3.12-slim", rootless=False).close()
    bundle("ray-sandbox-00000000000c")  # Being created, or from an earlier Ray.
    bundle("ray-sandbox-other", "busybox:latest").close()
    try:
        assert backend._reclaim_unowned_bundles() == ["ray-sandbox-00000000000b"]
        assert sorted(os.listdir(bundles)) == [
            "ray-sandbox-00000000000a",
            "ray-sandbox-00000000000c",
            "ray-sandbox-other",
        ]
    finally:
        live.close()
    assert images.released == [("python:3.12-slim", "ray-sandbox-00000000000b")]
    # With the owner's flags, and a kill first: an owner that wasn't a Ray
    # worker may have left its sandbox running.
    assert (private_bundles / "runsc.log").read_text().splitlines() == [
        "--root /tmp/runsc kill ray-sandbox-00000000000b SIGKILL",
        "--root /tmp/runsc delete -force ray-sandbox-00000000000b",
    ]

    # The owner of the first bundle closed its file, so it goes next.
    assert backend._reclaim_unowned_bundles() == ["ray-sandbox-00000000000a"]


def test_reclaim_never_runs_a_command_from_the_owner_file(private_bundles):
    """The bundle directory may be writable by others, and so the owner file:
    reclaiming runs runsc from PATH with known flags only."""
    root = Path(gvisor._RAY_SANDBOX_DIR, "ray-sandbox-00000000000d")
    root.mkdir(parents=True)
    marker = private_bundles / "ran"
    (root / ".owner").write_text(
        json.dumps(
            {
                "image": "busybox:latest",
                "runsc_args": ["/bin/sh", "-c", f"touch {marker}", "--"],
            }
        )
    )
    backend = GVisorSandboxBackend(image_manager=_RecordingImageManager())
    assert backend._reclaim_unowned_bundles() == ["ray-sandbox-00000000000d"]
    assert not marker.exists()
    assert (private_bundles / "runsc.log").read_text().splitlines()[0] == (
        "--root /tmp/runsc kill ray-sandbox-00000000000d SIGKILL"
    )


def test_reclaim_deletes_the_owner_file_last(private_bundles, monkeypatch):
    """A reclaim pass runs in a daemon thread, so it can be cut short, say with
    the process that runs it. Everything but the owner file goes first, so a
    later pass still finds the bundle and finishes."""
    root = Path(gvisor._RAY_SANDBOX_DIR, "ray-sandbox-00000000000e")
    (root / "workdir").mkdir(parents=True)
    (root / "workdir" / "file").write_text("data")
    (root / "overlay").write_bytes(b"\0" * 1024)
    images = _RecordingImageManager()
    backend = GVisorSandboxBackend(image_manager=images)
    config = GVisorSandboxConfig(image="busybox:latest")
    backend._own_bundle(config, str(root)).close()
    rmtree = shutil.rmtree

    def cut_short(path, *args, **kwargs):
        if Path(path) == root:
            raise RuntimeError("the pass was cut short")
        rmtree(path, *args, **kwargs)

    monkeypatch.setattr(shutil, "rmtree", cut_short)
    assert backend._reclaim_unowned_bundles() == []
    assert os.listdir(root) == [".owner"]

    monkeypatch.setattr(shutil, "rmtree", rmtree)
    assert backend._reclaim_unowned_bundles() == ["ray-sandbox-00000000000e"]
    assert not root.exists()
    assert ("busybox:latest", "ray-sandbox-00000000000e") in images.released


@pytest.mark.parametrize("failure", ["pull", "owner file", "oci bundle"])
def test_failed_create_leaves_no_bundle(private_bundles, monkeypatch, failure):
    """A create that fails before its sandbox starts deletes its bundle, even
    one without an owner file for a reclaim to find, and releases its image."""
    images = _RecordingImageManager()
    backend = GVisorSandboxBackend(image_manager=images)
    if failure == "owner file":

        def no_space(*args):
            raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))

        monkeypatch.setattr(backend, "_own_bundle", no_space)
    elif failure == "oci bundle":

        def bad_spec(**kwargs):
            raise ValueError("bad OCI spec")

        monkeypatch.setattr(images, "pull_image", lambda *args, **kwargs: "/image")
        monkeypatch.setattr(images, "get_workdir", lambda image: None, raising=False)
        monkeypatch.setattr(images, "prepare_oci_bundle", bad_spec, raising=False)
    with pytest.raises(SandboxCreationError):
        backend.create_sandbox(GVisorSandboxConfig(image="busybox:latest"))
    assert os.listdir(gvisor._RAY_SANDBOX_DIR) == []
    assert [image for image, _ in images.released] == ["busybox:latest"]


def test_reclaim_runs_in_the_background(monkeypatch):
    """A create starts a reclaim pass without waiting for it, at most once a
    minute per process."""
    started, release = threading.Event(), threading.Event()
    passes = []

    def slow_reclaim(self):
        passes.append(self)
        started.set()
        release.wait(10)
        return []

    monkeypatch.setattr(GVisorSandboxBackend, "_reclaim_unowned_bundles", slow_reclaim)
    monkeypatch.setattr(
        GVisorSandboxBackend, "_reclaim_other_bundles", lambda self: None
    )
    monkeypatch.setattr(base, "_last_reclaim", float("-inf"))
    backend = GVisorSandboxBackend(image_manager=_RecordingImageManager())
    start = time.monotonic()
    backend._maybe_reclaim_unowned_bundles()
    backend._maybe_reclaim_unowned_bundles()
    try:
        assert time.monotonic() - start < 1
        assert started.wait(5)
        assert len(passes) == 1
    finally:
        release.set()


def test_resolve_exec_user(monkeypatch):
    """Numeric users pass through untouched; names resolve via the passwd and
    group files read from inside the sandbox, so no host copy of the root
    filesystem is involved."""
    backend = GVisorSandboxBackend()
    files = {
        "/etc/passwd": (
            b"root:x:0:0:root:/root:/bin/bash\n"
            b"postfix:x:102:104::/var/spool/postfix:/usr/sbin/nologin\n"
            b"short:x:7\n"
        ),
        "/etc/group": b"mail:x:8:\n",
    }
    reads = []

    def fake_read_file(sandbox_id, path, max_bytes=None):
        assert sandbox_id == "sb-1"
        assert max_bytes == base._ACCOUNT_FILE_MAX_BYTES
        reads.append(path)
        return files[path]

    monkeypatch.setattr(backend, "read_file", fake_read_file)

    assert backend._resolve_exec_user("sb-1", "1000") == "1000"
    assert backend._resolve_exec_user("sb-1", "1000:1000") == "1000:1000"
    assert reads == []  # numeric ids never touch the sandbox
    assert backend._resolve_exec_user("sb-1", "postfix") == "102:104"
    assert reads == ["/etc/passwd"]  # the group file is read only for a group name
    assert backend._resolve_exec_user("sb-1", "postfix:8") == "102:8"
    assert backend._resolve_exec_user("sb-1", "postfix:mail") == "102:8"
    assert backend._resolve_exec_user("sb-1", "1000:mail") == "1000:8"
    # A truncated passwd line has no login group: uid only.
    assert backend._resolve_exec_user("sb-1", "short") == "7"
    with pytest.raises(SandboxExecError, match="'nosuch' not found"):
        backend._resolve_exec_user("sb-1", "nosuch")
    with pytest.raises(SandboxExecError, match="'nosuch' not found"):
        backend._resolve_exec_user("sb-1", "postfix:nosuch")

    # An account file the sandbox cannot serve is an exec error, not a crash.
    def unreadable(sandbox_id, path, max_bytes=None):
        raise SandboxError("cat: not found")

    monkeypatch.setattr(backend, "read_file", unreadable)
    with pytest.raises(SandboxExecError, match="cannot read /etc/passwd"):
        backend._resolve_exec_user("sb-1", "postfix")


def test_runsc_env_caps_gomaxprocs_unless_set(monkeypatch):
    """runsc CLI calls run with GOMAXPROCS=2, as gVisor's containerd shim
    runs them, unless the worker's environment sets it."""
    monkeypatch.delenv("GOMAXPROCS", raising=False)
    assert runsc_env()["GOMAXPROCS"] == "2"
    monkeypatch.setenv("GOMAXPROCS", "8")
    assert runsc_env()["GOMAXPROCS"] == "8"


def test_runsc_run_starts_with_gomaxprocs(monkeypatch):
    """A sandbox's attached `runsc run` gets runsc_env()'s GOMAXPROCS."""
    monkeypatch.delenv("GOMAXPROCS", raising=False)
    backend = GVisorSandboxBackend()
    sandbox_id = backend.create_sandbox(
        GVisorSandboxConfig(image="busybox:latest", shell="/bin/sh")
    )
    try:
        proc = backend._sandbox_metadata[sandbox_id]["proc"]
        with open(f"/proc/{proc.pid}/environ", "rb") as f:
            assert b"GOMAXPROCS=2" in f.read().split(b"\0")
    finally:
        backend.delete_sandbox(sandbox_id)


def test_exec_kill_and_reclaim_run_runsc_with_gomaxprocs(private_bundles, monkeypatch):
    """Killing a timed-out command's processes and reclaiming an unowned
    bundle run runsc with runsc_env()'s GOMAXPROCS too."""
    monkeypatch.delenv("GOMAXPROCS", raising=False)
    monkeypatch.delenv("RAY_SANDBOX_IGNORE_CGROUPS", raising=False)
    # Log GOMAXPROCS with the arguments, and list no processes, so the kill
    # falls back to the command's own PID.
    (private_bundles / "runsc").write_text(
        "#!/bin/sh\n"
        'echo "GOMAXPROCS=$GOMAXPROCS $*" >> "$(dirname "$0")/runsc.log"\n'
        'case " $* " in *" trace "*) exit 1 ;; esac\n'
    )
    sandbox_id = "ray-sandbox-00000000000f"
    config = GVisorSandboxConfig(image="busybox:latest", rootless=False)
    backend = GVisorSandboxBackend(image_manager=_RecordingImageManager())
    pid_file = private_bundles / "exec.pid"
    pid_file.write_text("7")
    backend._kill_exec(config, sandbox_id, str(pid_file))
    root = Path(gvisor._RAY_SANDBOX_DIR, sandbox_id)
    root.mkdir(parents=True)
    # An owner file that no live owner holds or names: the bundle is unowned.
    (root / ".owner").write_text(json.dumps({"image": "busybox:latest"}))
    assert backend._reclaim_unowned_bundles() == [sandbox_id]
    assert (private_bundles / "runsc.log").read_text().splitlines() == [
        f"GOMAXPROCS=2 --root /tmp/runsc trace procfs {sandbox_id}",
        f"GOMAXPROCS=2 --root /tmp/runsc kill --pid 7 {sandbox_id} SIGKILL",
        f"GOMAXPROCS=2 --root /tmp/runsc kill {sandbox_id} SIGKILL",
        f"GOMAXPROCS=2 --root /tmp/runsc delete -force {sandbox_id}",
    ]


@pytest.mark.parametrize("oom_score_adj", [None, 0])
@pytest.mark.parametrize("choom", [None, "/usr/bin/choom"])
def test_commands_in_a_limited_sandbox_skip_the_cgroup_join(
    tmp_path, monkeypatch, oom_score_adj, choom
):
    """exec, write_file and read_file never join the sandbox's cgroup: the
    command runs in the Sentry, which is in the sandbox's cgroup already, and
    joining the cgroup per call cost a cgroup migration (tens of ms on big
    hosts). A sandbox's OOM score still applies to them."""

    class _Cgroup:
        path = tmp_path / "ray-sandbox-000000000001"
        affinity = [0, 1]

    monkeypatch.setattr(gvisor, "_choom", lambda: choom)
    backend = GVisorSandboxBackend(image_manager=_RecordingImageManager())
    backend._sandbox_metadata["sb-1"] = {
        "config": GVisorSandboxConfig(
            image="busybox:latest", memory="64Mi", oom_score_adj=oom_score_adj
        ),
        "root_dir": str(tmp_path),
        "cwd": "/",
        "cgroup": _Cgroup(),
        "status": SandboxStatus.RUNNING,
    }
    launched = []
    popen = subprocess.Popen

    def launch(args, **kwargs):
        launched.append(args)
        return popen(["true"], **kwargs)

    monkeypatch.setattr(gvisor.subprocess, "Popen", launch)
    backend.exec_command("sb-1", ["true"])
    backend.write_file("sb-1", "/tmp/x", b"x")
    backend.read_file("sb-1", "/tmp/x")
    assert len(launched) == 3
    for args in launched:
        assert str(_Cgroup.path) not in args
        assert "--cpus" not in args
        if oom_score_adj is None:
            assert args[0] == "runsc"
        elif choom:
            assert args[:5] == [choom, "-n", "0", "--", "runsc"]
        else:
            # The launcher, with no cgroup to join, only sets the OOM score.
            assert args[3] == ""
            assert args[4:7] == ["--oom-score-adj", "0", "runsc"]


@pytest.mark.skipif(shutil.which("choom") is None, reason="Needs util-linux's choom")
def test_choom_gives_a_command_the_sandboxs_oom_score():
    """What exec and file I/O run through on a node that has choom."""
    gvisor._choom.cache_clear()
    meta = {"config": GVisorSandboxConfig(image="busybox:latest", oom_score_adj=1000)}
    show = "print(open('/proc/self/oom_score_adj').read().strip())"
    command = GVisorSandboxBackend._wrap_workload(meta, [sys.executable, "-c", show])
    assert command[0] == shutil.which("choom")
    result = subprocess.run(command, capture_output=True, text=True, check=True)
    assert result.stdout.strip() == "1000"


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
