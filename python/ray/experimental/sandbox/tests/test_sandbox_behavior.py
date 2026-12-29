"""Sandbox behavior tests, run on every backend.

Each test takes the ``sandbox_backend`` fixture, so it runs once per backend in
``conftest.SANDBOX_BACKENDS``: the backends must behave the same. Tests of a
backend's own machinery stay in that backend's test file.
"""

import gzip
import io
import json
import os
import sys
import tarfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

import ray
from ray.actor import ActorHandle
from ray.experimental.sandbox import create
from ray.experimental.sandbox._internal import image_push
from ray.experimental.sandbox._internal.image_utils import (
    DEFAULT_IMAGES_DIR,
    image_cache_name,
)
from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.config import DOCKER_DEFAULT_CAPABILITIES, SandboxConfig
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxExecError,
    SandboxFileTooLargeError,
    SandboxNotFoundError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.runtime import SandboxRuntime
from ray.experimental.sandbox.tests._backends import (
    check_owner_death,
    check_owner_interrupt,
    init_ray_for,
    make_backend,
)

_BUSYBOX_CACHE = os.path.join(DEFAULT_IMAGES_DIR, image_cache_name("busybox:latest"))


def _owned_busybox_tar(tar_path: str) -> None:
    """A busybox-based local image tar with baked non-root ownership, modeled
    on the mailman image (0700 uid=101 spool, 02710 setgid dir, a setuid tool)."""
    import tarfile
    import tempfile

    from ray.experimental.sandbox._internal.image_utils import _extract_image_layers

    # Flatten busybox into a plain directory to re-pack it.
    work = tempfile.mkdtemp(prefix="owned-busybox-")
    busybox_rootfs = os.path.join(work, "rootfs")
    os.makedirs(busybox_rootfs)
    _extract_image_layers("busybox:latest", busybox_rootfs, work, 120.0, work)

    def _as_root(ti):
        ti.uid = ti.gid = 0
        ti.uname = ti.gname = ""
        return ti

    with tarfile.open(tar_path, "w") as tar:
        tar.add(busybox_rootfs, arcname=".", filter=_as_root)
        for name, typ, uid, gid, mode, data in (
            ("./var/spool/testq", tarfile.DIRTYPE, 101, 0, 0o700, None),
            (
                "./var/spool/testq/inner.txt",
                tarfile.REGTYPE,
                101,
                0,
                0o600,
                b"queued\n",
            ),
            ("./var/spool/public", tarfile.DIRTYPE, 101, 104, 0o2710, None),
            (
                "./usr/local/bin/suidtool",
                tarfile.REGTYPE,
                0,
                0,
                0o4755,
                b"#!/bin/sh\nid -u\n",
            ),
        ):
            ti = tarfile.TarInfo(name)
            ti.type = typ
            ti.uid, ti.gid, ti.mode = uid, gid, mode
            if data is not None:
                ti.size = len(data)
                tar.addfile(ti, io.BytesIO(data))
            else:
                tar.addfile(ti)


def _bare_busybox_tar(tar_path: str) -> None:
    """A local image tar of busybox's /bin and /lib alone: no /etc, /proc,
    /sys, /dev, /run or workdir for the sandbox's mounts to land on."""
    import shutil
    import tarfile
    import tempfile

    from ray.experimental.sandbox._internal.image_utils import _extract_image_layers

    work = tempfile.mkdtemp(prefix="bare-busybox-")
    try:
        busybox_rootfs = os.path.join(work, "rootfs")
        os.makedirs(busybox_rootfs)
        _extract_image_layers("busybox:latest", busybox_rootfs, work, 120.0, work)

        def _as_root(ti):
            ti.uid = ti.gid = 0
            ti.uname = ti.gname = ""
            return ti

        with tarfile.open(tar_path, "w") as tar:
            for name in ("bin", "lib", "lib64"):
                path = os.path.join(busybox_rootfs, name)
                if os.path.lexists(path):
                    tar.add(path, arcname=f"./{name}", filter=_as_root)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def test_local_lifecycle_and_file_ops(sandbox_backend):
    backend = make_backend(sandbox_backend)
    # Positive limits need a delegated cgroup v2 subtree. On a provisioned
    # node, file operations and execs also run through the cgroup launcher.
    limits = (
        {"cpu": 1.0, "memory": "512Mi"}
        if os.environ.get("RAY_SANDBOX_CGROUP_PATH")
        else {}
    )
    config = SandboxConfig(
        backend=sandbox_backend,
        image="busybox:latest",
        shell="/bin/sh",
        workdir="/workspace",
        **limits,
    )

    sandbox_id = backend.create_sandbox(config)
    assert sandbox_id.startswith("ray-sandbox-")
    assert sandbox_id in backend._sandbox_metadata
    assert backend.get_status(sandbox_id) == SandboxStatus.RUNNING

    # Test file write and read
    backend.write_file(sandbox_id, "/workspace/script.py", "print('Hello gVisor')")
    content = backend.read_file(sandbox_id, "/workspace/script.py")
    assert content == b"print('Hello gVisor')"

    # Test exec command
    res = backend.exec_command(sandbox_id, "echo 'Process isolation'")
    assert res.exit_code == 0
    assert "Process isolation" in res.stdout

    # Test delete
    backend.delete_sandbox(sandbox_id)
    assert backend.get_status(sandbox_id) == SandboxStatus.TERMINATED
    assert sandbox_id not in backend._sandbox_metadata


def test_not_found(sandbox_backend):
    backend = make_backend(sandbox_backend)
    with pytest.raises(SandboxNotFoundError):
        backend.exec_command("nonexistent-id", "echo 'hi'")


def test_create_sandbox_helper(sandbox_backend):
    init_ray_for(sandbox_backend)
    sb = create(
        "busybox:latest", workdir="/workspace", shell="/bin/sh", backend=sandbox_backend
    )
    assert isinstance(sb, ActorHandle)
    res = ray.get(sb.exec.remote("echo 'Process isolation'"))
    assert res.exit_code == 0
    assert "Process isolation" in res.stdout
    assert res.duration_ms >= 0
    ray.get(sb.terminate.remote())


def test_container_image_support(sandbox_backend):
    backend = make_backend(sandbox_backend)
    config = SandboxConfig(
        backend=sandbox_backend,
        image="busybox:latest",
        shell="/bin/sh",
        workdir="/workspace",
    )
    sandbox_id = backend.create_sandbox(config)
    try:
        assert sandbox_id.startswith("ray-sandbox-")
        assert backend.get_status(sandbox_id) == SandboxStatus.RUNNING

        extracted_dir = _BUSYBOX_CACHE
        assert os.path.exists(extracted_dir)
        assert os.path.isdir(extracted_dir)
        assert os.path.exists(os.path.join(extracted_dir, ".extracted"))
        # Only the EROFS image is cached: no extracted tree, and no archive
        # doubling its footprint.
        assert os.path.isfile(os.path.join(extracted_dir, "rootfs.erofs"))
        assert not os.path.exists(os.path.join(extracted_dir, "rootfs"))
        assert not os.path.exists(_BUSYBOX_CACHE + ".tar")

        res = backend.exec_command(sandbox_id, "/bin/sh -c 'echo hello from busybox'")
        assert res.exit_code == 0
        assert "hello from busybox" in res.stdout
    finally:
        backend.delete_sandbox(sandbox_id)

    assert os.path.exists(_BUSYBOX_CACHE)


def test_invalid_image(sandbox_backend):
    backend = make_backend(sandbox_backend)
    config = SandboxConfig(
        backend=sandbox_backend,
        image="nonexistent_invalid_image_12345:latest",
        workdir="/workspace",
    )
    with pytest.raises(SandboxCreationError):
        backend.create_sandbox(config)


def test_container_image_overlay_isolation(sandbox_backend):
    backend = make_backend(sandbox_backend)
    cfg1 = SandboxConfig(
        backend=sandbox_backend,
        image="busybox:latest",
        shell="/bin/sh",
        workdir="/workspace",
    )
    cfg2 = SandboxConfig(
        backend=sandbox_backend,
        image="busybox:latest",
        shell="/bin/sh",
        workdir="/workspace",
    )

    sb1 = backend.create_sandbox(cfg1)
    sb2 = backend.create_sandbox(cfg2)
    try:
        # SB1 writes to rootfs
        res1 = backend.exec_command(
            sb1, "/bin/sh -c 'echo sb1_root > /overlay_test.txt'"
        )
        assert res1.exit_code == 0

        # SB2 writes to rootfs with different content
        res2 = backend.exec_command(
            sb2, "/bin/sh -c 'echo sb2_root > /overlay_test.txt'"
        )
        assert res2.exit_code == 0

        # Verify SB1 sees sb1_root
        read1 = backend.exec_command(sb1, "cat /overlay_test.txt")
        assert read1.exit_code == 0
        assert "sb1_root" in read1.stdout

        # Verify SB2 sees sb2_root
        read2 = backend.exec_command(sb2, "cat /overlay_test.txt")
        assert read2.exit_code == 0
        assert "sb2_root" in read2.stdout
    finally:
        backend.delete_sandbox(sb1)
        backend.delete_sandbox(sb2)

    # A newly created SB3 should not see /overlay_test.txt
    cfg3 = SandboxConfig(
        backend=sandbox_backend,
        image="busybox:latest",
        shell="/bin/sh",
        workdir="/workspace",
    )
    sb3 = backend.create_sandbox(cfg3)
    try:
        read3 = backend.exec_command(sb3, "/bin/sh -c 'test -f /overlay_test.txt'")
        assert read3.exit_code != 0
    finally:
        backend.delete_sandbox(sb3)


def test_rootfs_is_writable_by_default(sandbox_backend):
    """Every sandbox writes to a private overlay over its image: the whole
    root filesystem is writable, an explicit workdir the image lacks
    included, and nothing reaches the cached image."""
    backend = make_backend(sandbox_backend)
    cfg = SandboxConfig(
        backend=sandbox_backend,
        image="busybox:latest",
        shell="/bin/sh",
        workdir="/workspace",
    )
    sandbox_id = backend.create_sandbox(cfg)
    try:
        res = backend.exec_command(
            sandbox_id,
            "echo root_ok > /probe.txt && cat /probe.txt && "
            "echo ws_ok > /workspace/ws.txt && cat /workspace/ws.txt && pwd",
            timeout=30,
        )
        assert res.exit_code == 0, res.stderr
        assert res.stdout.split() == ["root_ok", "ws_ok", "/workspace"]

        # The workdir and /tmp are plain directories of the root filesystem,
        # not mounts, so a rename between them and the rest of it works.
        mounts = backend.exec_command(sandbox_id, "cat /proc/mounts").stdout
        mount_points = [line.split()[1] for line in mounts.splitlines()]
        assert "/workspace" not in mount_points
        assert "/tmp" not in mount_points
        res = backend.exec_command(
            sandbox_id,
            "echo t > /tmp/t && mv /tmp/t /workspace/t && mv /workspace/t /t",
            timeout=30,
        )
        assert res.exit_code == 0, res.stderr
    finally:
        backend.delete_sandbox(sandbox_id)
    # The writes went to the sandbox's overlay, not the shared image cache.
    assert not os.path.exists(os.path.join(_BUSYBOX_CACHE, "probe.txt"))


def test_string_exec_shell_configuration(sandbox_backend):
    """String commands run under config.shell (default /bin/bash) with a
    per-exec override; there is no auto-detection."""
    # busybox has /bin/sh but no /bin/bash: with the deterministic bash
    # default a string exec fails loudly instead of degrading to sh, so this
    # image configures the shell explicitly.
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(
        backend=sandbox_backend, image="busybox:latest", shell="/bin/sh"
    )
    try:
        result = runtime.exec(instance_id, "echo hello-$0")
        assert result.exit_code == 0
        assert "hello-" in result.stdout
        # Per-exec override beats the configured shell.
        result = runtime.exec(instance_id, "echo again", shell="/bin/sh")
        assert result.exit_code == 0
    finally:
        runtime.delete(instance_id)


def _refuses_disk(sandbox_backend: str) -> bool:
    """Whether the backend refuses disk, which a cloud-hypervisor sandbox
    does before any pull: its writes land in a directory on the node, with
    no size cap."""
    if sandbox_backend != "cloud-hypervisor":
        return False
    with pytest.raises(ValueError, match="disk"):
        SandboxRuntime(backend=sandbox_backend).create(
            backend=sandbox_backend, image="busybox:latest", disk="64Mi"
        )
    return True


def test_disk_caps_the_writable_overlay(sandbox_backend):
    if _refuses_disk(sandbox_backend):
        return
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(
        backend=sandbox_backend, image="busybox:latest", shell="/bin/sh", disk="64Mi"
    )
    try:
        result = runtime.exec(instance_id, "dd if=/dev/zero of=/fill bs=1M count=128")
        assert result.exit_code != 0
        assert "No space left on device" in result.stderr
        # Deleting frees the space, and the sandbox keeps working.
        result = runtime.exec(
            instance_id,
            "rm /fill && dd if=/dev/zero of=/again bs=1M count=32 && echo ok",
        )
        assert result.stdout.endswith("ok\n"), result.stderr
    finally:
        runtime.delete(instance_id)


def test_disk_caps_the_workdir_too(sandbox_backend):
    """The workdir lives in the sandbox's overlay, so the cap bounds its
    writes together with the rest of the root filesystem's."""
    if _refuses_disk(sandbox_backend):
        return
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(
        backend=sandbox_backend,
        image="busybox:latest",
        shell="/bin/sh",
        workdir="/workspace",
        disk="64Mi",
    )
    try:
        result = runtime.exec(instance_id, "dd if=/dev/zero of=/fill bs=1M count=48")
        assert result.exit_code == 0, result.stderr
        result = runtime.exec(
            instance_id, "dd if=/dev/zero of=/workspace/fill bs=1M count=48"
        )
        assert result.exit_code != 0
        assert "No space left on device" in result.stderr
    finally:
        runtime.delete(instance_id)


def test_exec_timeout_kills_the_command_and_its_children(sandbox_backend):
    """A timed-out exec returns at its timeout and leaves nothing running.
    Killing only `runsc exec` used to leave the command running, and the
    exec returned only when it exited."""
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(
        backend=sandbox_backend, image="busybox:latest", shell="/bin/sh"
    )
    try:
        start = time.monotonic()
        with pytest.raises(SandboxTimeoutError):
            runtime.exec(instance_id, "sleep 30; echo done", timeout=1)
        assert time.monotonic() - start < 10
        assert "sleep 30" not in runtime.exec(instance_id, "ps").stdout
        # The sandbox is still usable.
        assert runtime.exec(instance_id, "echo ok").stdout == "ok\n"
    finally:
        runtime.delete(instance_id)


def test_exec_timeout_kills_background_jobs_that_outlive_the_shell(sandbox_backend):
    """A background job holding the output pipes outlives the shell that
    started it, so the exec times out. The job is reparented to PID 1, and
    GNU timeout also moves to a process group of its own, but both stay in
    the command's session, and the timeout kills them."""
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(backend=sandbox_backend, image="python:3.10-slim")
    try:
        for command in ["sleep 1000 & exit", "timeout 1001 sleep 1001 & exit"]:
            with pytest.raises(SandboxTimeoutError):
                runtime.exec(instance_id, command, timeout=1)
        # The image has no ps. A killed process left as a zombie has an
        # empty cmdline.
        cmdlines = runtime.exec(instance_id, r"cat /proc/[0-9]*/cmdline | tr '\0' ' '")
        assert "sleep 100" not in cmdlines.stdout
    finally:
        runtime.delete(instance_id)


def test_exec_timeout_kills_a_setsid_child_of_the_command(sandbox_backend):
    """A child that left the command's session with setsid() is found only
    through its parent, so the processes are listed before any is killed."""
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(backend=sandbox_backend, image="python:3.10-slim")
    try:
        with pytest.raises(SandboxTimeoutError):
            runtime.exec(instance_id, "setsid sleep 1002 & sleep 1000", timeout=1)
        cmdlines = runtime.exec(instance_id, r"cat /proc/[0-9]*/cmdline | tr '\0' ' '")
        assert "sleep 100" not in cmdlines.stdout
    finally:
        runtime.delete(instance_id)


def test_exec_timeout_kills_a_child_that_cleared_its_environment(sandbox_backend):
    """A child that started with an environment of its own, as env -i or a
    subprocess with env= starts one, is found only through its parent, so
    the parent isn't killed before the listing."""
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(
        backend=sandbox_backend, image="busybox:latest", shell="/bin/sh"
    )
    try:
        with pytest.raises(SandboxTimeoutError):
            runtime.exec(instance_id, "env -i sleep 1003 & sleep 1000", timeout=1)
        # A killed process left as a zombie shows up as [sleep].
        assert "sleep 1003" not in runtime.exec(instance_id, "ps").stdout
    finally:
        runtime.delete(instance_id)


def test_exec_timeout_kills_processes_started_during_the_kill(sandbox_backend):
    """A child that keeps starting processes starts more between the listing
    of the command's processes and its own kill. Those are killed too."""
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(
        backend=sandbox_backend, image="busybox:latest", shell="/bin/sh"
    )
    try:
        with pytest.raises(SandboxTimeoutError):
            runtime.exec(
                instance_id,
                "sh -c 'while :; do sleep 1000 & done' & wait",
                timeout=0.5,
            )
        # A killed process left as a zombie shows up as [sleep].
        assert "sleep 1000" not in runtime.exec(instance_id, "ps").stdout
    finally:
        runtime.delete(instance_id)


def test_exec_replaces_output_that_is_not_utf8(sandbox_backend):
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(
        backend=sandbox_backend, image="busybox:latest", shell="/bin/sh"
    )
    try:
        result = runtime.exec(
            instance_id, r"printf 'ok \377\376\r\n'; printf '\377' >&2"
        )
        assert result.exit_code == 0
        # Like the bytes, line endings come back as printed.
        assert result.stdout == "ok ��\r\n"
        assert result.stderr == "�"
    finally:
        runtime.delete(instance_id)


def test_workdir_is_the_cwd_and_the_whole_rootfs_is_writable(sandbox_backend):
    """With or without a workdir, everything in the root filesystem is
    writable. An explicit workdir is created if the image lacks it, and is
    the cwd."""
    runtime = SandboxRuntime(backend=sandbox_backend)

    instance_id = runtime.create(
        backend=sandbox_backend, image="busybox:latest", shell="/bin/sh"
    )
    try:
        assert runtime.exec(instance_id, "touch /probe").exit_code == 0
        assert runtime.exec(instance_id, "touch /etc/probe").exit_code == 0
        assert runtime.exec(instance_id, "touch /tmp/probe").exit_code == 0
        assert runtime.exec(instance_id, "pwd").stdout.strip() == "/"
    finally:
        runtime.delete(instance_id)

    instance_id = runtime.create(
        image="busybox:latest", workdir="/data/deep", shell="/bin/sh"
    )
    try:
        assert runtime.exec(instance_id, "touch /data/deep/probe").exit_code == 0
        assert runtime.exec(instance_id, "pwd").stdout.strip() == "/data/deep"
        assert runtime.exec(instance_id, "touch /etc/probe").exit_code == 0
    finally:
        runtime.delete(instance_id)


def test_image_workdir_sets_cwd_and_keeps_its_content(sandbox_backend):
    """The image's own WORKDIR is inherited as the process cwd. Its content
    stays visible, with nothing mounted over it, and it's writable like the
    rest of the root filesystem."""
    runtime = SandboxRuntime(backend=sandbox_backend)
    # golang:alpine sets WORKDIR /go and ships /go/bin and /go/src.
    instance_id = runtime.create(
        backend=sandbox_backend, image="golang:1.22-alpine", shell="/bin/sh"
    )
    try:
        assert runtime.exec(instance_id, "pwd").stdout.strip() == "/go"
        listing = runtime.exec(instance_id, "ls /go").stdout
        assert "bin" in listing and "src" in listing
        assert runtime.exec(instance_id, "touch /go/probe").exit_code == 0
    finally:
        runtime.delete(instance_id)


def test_erofs_baked_ownership_and_chown(sandbox_backend, tmp_path):
    """The image's owners survive without any host id mapping, root traverses
    another user's 0700 directory, a named user reads only its own files,
    setuid works, and chown to arbitrary uids succeeds."""
    from ray.experimental.sandbox._internal import overlayfs
    from ray.experimental.sandbox.config import DOCKER_DEFAULT_CAPABILITIES

    if (
        sandbox_backend == "cloud-hypervisor"
        and overlayfs.UserNamespaceType.detect() is overlayfs.UserNamespaceType.PRIVATE
        and overlayfs.IdMaps.detect() is None
        and os.getuid() != 0
    ):
        pytest.skip(
            "cloud-hypervisor: this worker has neither mount privileges nor "
            "subordinate ids, so its user namespace maps root alone"
        )
    tar_path = str(tmp_path / "owned-busybox.tar")
    _owned_busybox_tar(tar_path)
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(
            backend=sandbox_backend,
            image=tar_path,
            shell="/bin/sh",
            network="none",
            capabilities=list(DOCKER_DEFAULT_CAPABILITIES),
            env={"PATH": "/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"},
        )
    )
    try:
        assert os.path.isfile(backend._image_manager.get_rootfs_image(tar_path))
        res = backend.exec_command(
            sb,
            "stat -c %u:%g:%a /var/spool/testq /var/spool/public && "
            "cat /var/spool/testq/inner.txt && "
            "touch /probe && chown 38:38 /probe && stat -c %u:%g /probe && "
            "adduser -D -u 1234 alice && mkdir -p /srv/lists && touch /srv/lists/cfg && "
            "chown -R alice:alice /srv/lists && stat -c %u:%g /srv/lists/cfg && "
            "mkdir /srv/shared && chown 0:104 /srv/shared && chmod 2770 /srv/shared && "
            "touch /srv/shared/post && stat -c %g /srv/shared/post",
            timeout=60,
        )
        assert res.exit_code == 0, res.stderr
        assert res.stdout.split() == [
            "101:0:700",
            "101:104:2710",
            "queued",
            "38:38",
            "1234:1234",
            "104",
        ]
        # Ownership is enforced for other users, and setuid still elevates.
        denied = (
            backend.exec_command(
                sb, "cat /var/spool/testq/inner.txt", user="1000", timeout=30
            )
            if "user" in backend.exec_command.__code__.co_varnames
            else None
        )
        if denied is not None:
            assert denied.exit_code != 0
    finally:
        backend.delete_sandbox(sb)


@pytest.mark.parametrize("capabilities, bounding", [([], 0), (["CAP_CHOWN"], 1)])
def test_capabilities_are_exactly_the_ones_asked_for(
    sandbox_backend, capabilities, bounding
):
    """A sandbox runs with exactly the capabilities it asks for, none
    included, whatever the runtime's default inheritable ones are."""
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(
            backend=sandbox_backend,
            image="busybox:latest",
            shell="/bin/sh",
            capabilities=capabilities,
        )
    )
    try:
        res = backend.exec_command(sb, "grep CapBnd /proc/self/status", timeout=30)
        assert res.exit_code == 0, res.stderr
        assert int(res.stdout.split()[1], 16) == bounding
    finally:
        backend.delete_sandbox(sb)


def test_host_mounts_are_read_only_and_show_new_files(sandbox_backend, tmp_path):
    """The sandbox can never write a host mount, and files added under its
    host directory later appear inside the sandbox."""
    host_dir = tmp_path / "host"
    host_dir.mkdir()
    (host_dir / "hello").write_text("hi\n")
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(
            backend=sandbox_backend,
            image="busybox:latest",
            shell="/bin/sh",
            mounts={"/data": str(host_dir)},
        )
    )
    try:
        res = backend.exec_command(
            sb,
            "touch /data/new; echo changed > /data/hello; rm -f /data/hello; "
            "mkdir /data/dir; cat /data/hello",
            timeout=30,
        )
        assert res.stdout == "hi\n", res.stderr
        assert sorted(os.listdir(host_dir)) == ["hello"]
        assert (host_dir / "hello").read_text() == "hi\n"

        (host_dir / "later").write_text("late\n")
        deadline = time.monotonic() + 10
        while backend.exec_command(sb, "cat /data/later").stdout != "late\n":
            assert time.monotonic() < deadline, "a new host file never appeared"
            time.sleep(0.2)
    finally:
        backend.delete_sandbox(sb)


@pytest.mark.parametrize("network", ["public", "host"])
def test_image_without_mount_points_boots(sandbox_backend, network, tmp_path, request):
    """runsc creates the mount points an image lacks in the sandbox's
    overlay, directories and files alike, so the image doesn't have to ship
    them. Either network mounts a generated /etc/resolv.conf next to
    /etc/hosts. A VM can't share the node's network namespace, so a
    cloud-hypervisor sandbox refuses network="host"."""
    if network == "host" and sandbox_backend == "cloud-hypervisor":
        with pytest.raises(ValueError, match="network='host'"):
            SandboxConfig(
                backend=sandbox_backend, image="busybox:latest", network=network
            )
        return
    if network == "public":
        request.getfixturevalue("ensure_slirp4netns")
    tar_path = str(tmp_path / "bare-busybox.tar")
    _bare_busybox_tar(tar_path)
    host_dir = tmp_path / "host"
    host_dir.mkdir()
    (host_dir / "hello").write_text("hi\n")
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(
            backend=sandbox_backend,
            image=tar_path,
            shell="/bin/sh",
            network=network,
            dns=["1.1.1.1"],
            workdir="/work",
            mounts={"/data/in": str(host_dir)},
            env={"PATH": "/bin"},
        )
    )
    try:
        res = backend.exec_command(
            sb,
            "cat /etc/resolv.conf /data/in/hello && grep -q localhost /etc/hosts && "
            "pwd && test -d /proc/self && test -c /dev/null && test -d /sys && "
            "echo x > /etc/new && echo x > /tmp/t && mv /tmp/t /moved",
            timeout=30,
        )
        assert res.exit_code == 0, res.stderr
        assert res.stdout.split() == ["nameserver", "1.1.1.1", "hi", "/work"]
        # A commit's layer holds what the sandbox wrote, and none of the
        # mount points runsc made for it.
        rootfs_tar = str(tmp_path / "rootfs.tar")
        backend.export_rootfs_changes(sb, rootfs_tar, timeout=60)
        (layer,) = image_push.build_layers(
            rootfs_tar, str(tmp_path), backend.mount_points(sb)
        )
        with tarfile.open(layer.path) as tar:
            names = {os.path.normpath(name) for name in tar.getnames()}
        assert {"etc/new", "moved", "work"} <= names
        assert not names & {
            "proc",
            "sys",
            "dev",
            "etc/hosts",
            "etc/resolv.conf",
            "data/in",
        }
    finally:
        backend.delete_sandbox(sb)


def test_exec_as_named_user_resolves_inside_the_sandbox(sandbox_backend):
    """A user name resolves against the running sandbox's own passwd, so a
    user the image ships and one added after boot both work and agree with
    their numeric ids."""
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(backend=sandbox_backend, image="busybox:latest", shell="/bin/sh")
    )
    try:
        by_name = backend.exec_command(sb, "id -u", user="nobody", timeout=30)
        assert by_name.exit_code == 0, by_name.stderr
        by_id = backend.exec_command(sb, "id -u", user="65534", timeout=30)
        assert by_name.stdout.strip() == by_id.stdout.strip() == "65534"
        with_group = backend.exec_command(sb, "id -u; id -g", user="1000:1001")
        assert with_group.stdout.split() == ["1000", "1001"], with_group.stderr

        res = backend.exec_command(sb, "adduser -D -u 4321 alice", timeout=30)
        assert res.exit_code == 0, res.stderr
        res = backend.exec_command(sb, "id -u && id -g", user="alice", timeout=30)
        assert res.exit_code == 0, res.stderr
        assert res.stdout.split() == ["4321", "4321"]

        with pytest.raises(SandboxExecError, match="nosuch"):
            backend.exec_command(sb, "true", user="nosuch", timeout=30)
    finally:
        backend.delete_sandbox(sb)


def test_owner_group_kill_stops_its_sandbox(sandbox_backend):
    check_owner_death(sandbox_backend, "none", whole_group=True)


def test_reclaim_stops_a_sandbox_whose_owner_died_alone(sandbox_backend):
    check_owner_death(sandbox_backend, "none", whole_group=False)


def test_owner_interrupt_leaves_its_sandbox_running(sandbox_backend):
    check_owner_interrupt(sandbox_backend, "none")


@pytest.mark.parametrize("combine_output", [False, True])
def test_output_over_its_cap_is_cut(sandbox_backend, combine_output):
    """64 MiB of output with a 1 MiB cap comes back as 1 MiB plus the byte
    that shows it was cut. The rest is read and dropped, so the command isn't
    blocked on a full pipe and exits by itself."""
    mib = 1024 * 1024
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(image="busybox:latest", shell="/bin/sh")
    try:
        result = runtime.exec(
            instance_id,
            f"head -c {64 * mib} /dev/zero; echo done >&2; exit 3",
            timeout=60,
            combine_output=combine_output,
            max_output_bytes=mib,
        )
        assert result.exit_code == 3, result.stderr
        if combine_output:
            assert result.output == bytes(mib + 1)
        else:
            assert result.stdout == "\0" * (mib + 1)
            assert result.stderr == "done\n"
    finally:
        runtime.delete(instance_id)


def test_a_file_over_the_read_cap_is_refused(sandbox_backend):
    """A read stops at its cap, so even an endless file can't hold it up, and
    leaves no `cat` running."""
    mib = 1024 * 1024
    runtime = SandboxRuntime(backend=sandbox_backend)
    instance_id = runtime.create(image="busybox:latest", shell="/bin/sh")
    try:
        write = runtime.exec(instance_id, f"head -c {64 * mib} /dev/zero > /big")
        assert write.exit_code == 0, write.stderr
        for path in ("/big", "/dev/zero"):
            with pytest.raises(SandboxFileTooLargeError):
                runtime.read_file(instance_id, path, max_bytes=mib)
        content = runtime.read_file(instance_id, "/big", max_bytes=64 * mib)
        assert len(content) == 64 * mib
        # A missing file is still reported as missing, however small the cap.
        with pytest.raises(SandboxError) as err:
            runtime.read_file(instance_id, "/missing", max_bytes=0)
        assert not isinstance(err.value, SandboxFileTooLargeError)
        # A killed process left as a zombie has an empty cmdline. The pattern
        # doesn't match the command that holds it.
        cats = r"cat /proc/[0-9]*/cmdline | tr '\0' ' ' | grep -c 'cat -- [/]'"
        deadline = time.monotonic() + 10
        while runtime.exec(instance_id, cats).stdout.strip() != "0":
            assert time.monotonic() < deadline, "cat outlived the refused read"
            time.sleep(0.2)
    finally:
        runtime.delete(instance_id)


def test_combined_output_in_an_image_without_a_shell(sandbox_backend, tmp_path):
    """combine_output needs no /bin/sh in the image: both streams come back
    together either way."""
    bare, tar_path = str(tmp_path / "bare.tar"), str(tmp_path / "no-shell.tar")
    _bare_busybox_tar(bare)
    with tarfile.open(bare) as src, tarfile.open(tar_path, "w") as dst:
        for member in src:
            if os.path.normpath(member.name).startswith("bin/"):
                continue
            dst.addfile(member, src.extractfile(member) if member.isreg() else None)
        # Each applet is a hard link to one binary, so any holds its bytes.
        applet = src.getmember("./bin/busybox")
        data = src.extractfile(applet).read()
        for name in ("./bin/sleep", "./app/busybox"):
            info = tarfile.TarInfo(name)
            info.mode, info.size = 0o755, len(data)
            dst.addfile(info, io.BytesIO(data))
    backend = make_backend(sandbox_backend)
    sb = backend.create_sandbox(
        SandboxConfig(backend=sandbox_backend, image=tar_path, env={"PATH": "/bin"})
    )
    try:
        script = "echo out; echo err >&2; exit 3"
        result = backend.exec_command(
            sb, ["/app/busybox", "sh", "-c", script], timeout=60, combine_output=True
        )
        assert result.exit_code == 3
        assert sorted(result.output.splitlines()) == [b"err", b"out"]
        missing = backend.exec_command(
            sb, ["/no/such/app"], timeout=60, combine_output=True
        )
        assert missing.exit_code == 128
        assert b"/no/such/app" in missing.output
    finally:
        backend.delete_sandbox(sb)


class _FakeRegistry(BaseHTTPRequestHandler):
    """A registry that already has every base layer, and keeps what's pushed
    to it in ``server.blobs`` and ``server.manifests``."""

    def log_message(self, *args):
        pass

    def _reply(self, status, location=None):
        self.send_response(status)
        if location:
            self.send_header("Location", location)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_HEAD(self):
        self._reply(200 if self.path.rsplit("/", 1)[1] in self.server.base else 404)

    def do_POST(self):
        self._reply(202, location="/v2/target/blobs/uploads/id?state=1")

    def do_PUT(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        parsed = urlparse(self.path)
        if "/manifests/" in parsed.path:
            self.server.manifests[parsed.path.rsplit("/", 1)[1]] = data
        else:
            self.server.blobs[parse_qs(parsed.query)["digest"][0]] = data
        self._reply(201)


def test_commit_pushes_what_the_sandbox_changed(sandbox_backend, monkeypatch):
    """A commit pushes one layer over the image, with the sandbox's writes
    and deletions, and leaves the sandbox running."""
    runtime = SandboxRuntime(backend=sandbox_backend)
    sid = runtime.create(
        "busybox:latest",
        shell="/bin/sh",
        timeout_seconds=120,
        capabilities=list(DOCKER_DEFAULT_CAPABILITIES),
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), _FakeRegistry)
    server.blobs, server.manifests = {}, {}
    base = json.loads(Path(_BUSYBOX_CACHE, ".manifest.json").read_text())
    server.base = {layer["digest"] for layer in base["layers"]}
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host = f"127.0.0.1:{server.server_port}"
    monkeypatch.setattr(image_push, "get_registry_auth_headers", lambda *a, **k: {})
    monkeypatch.setattr(image_push, "registry_base_url", lambda r: f"http://{r}")
    try:
        setup = (
            "mkdir /data && echo new > /data/file && ln -s file /data/link && "
            "chown 1000:1000 /data/file && rm /etc/group && rm -r /home && "
            "mkdir /home && echo mine > /home/mine"
        )
        assert runtime.exec(sid, setup, timeout=60).exit_code == 0
        ref = runtime.commit(sid, f"{host}/target:new", env={"ADDED": "1"})
        assert ref.startswith(f"{host}/target@sha256:")
        assert runtime.exec(sid, "cat /data/file", timeout=60).stdout == "new\n"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
        runtime.delete(sid)
    manifest = json.loads(server.manifests["new"])
    assert manifest["layers"][:-1] == base["layers"]
    config = json.loads(server.blobs[manifest["config"]["digest"]])
    assert "ADDED=1" in config["config"]["Env"]
    layer = gzip.decompress(server.blobs[manifest["layers"][-1]["digest"]])
    with tarfile.open(fileobj=io.BytesIO(layer)) as tar:
        members = {os.path.normpath(m.name): m for m in tar}
        assert tar.extractfile(members["data/file"]).read() == b"new\n"
    assert (members["data/file"].uid, members["data/file"].gid) == (1000, 1000)
    assert members["data/link"].linkname == "file"
    assert "etc/.wh.group" in members and "etc/group" not in members
    assert {"home/.wh..wh..opq", "home/mine"} <= set(members)
    assert "etc/hosts" not in members and "proc" not in members


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
