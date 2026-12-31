"""Tests of what only a Cloud Hypervisor microVM does, on real VMs. What
every backend does is tested on both, in the shared suites
(``test_sandbox_*.py``).

They need /dev/kvm (readable and writable) and a Kata Containers install
(RAY_SANDBOX_KATA_DIR, /opt/kata by default), and are skipped without them.
"""

import os
import sys
import tarfile
import time

import pytest

from ray.experimental.sandbox.backend.cloud_hypervisor import (
    CloudHypervisorSandboxBackend,
)
from ray.experimental.sandbox.backend.vm.assets import KVM_DEVICE
from ray.experimental.sandbox.runtime import SandboxRuntime


def _vm_unavailable():
    if sys.platform != "linux":
        return "needs Linux"
    if not os.access(KVM_DEVICE, os.R_OK | os.W_OK):
        return f"needs read and write access to {KVM_DEVICE}"
    try:
        CloudHypervisorSandboxBackend.node_assets()
    except Exception as err:
        return str(err)
    return None


pytestmark = pytest.mark.skipif(
    _vm_unavailable() is not None, reason=_vm_unavailable() or ""
)

IMAGE = os.environ.get("RAY_SANDBOX_TEST_IMAGE", "python:3.12-slim")
BACKEND = "cloud-hypervisor"


@pytest.fixture(scope="module")
def runtime():
    return SandboxRuntime(backend=BACKEND)


@pytest.fixture(scope="module")
def sandbox(runtime):
    sid = runtime.create(
        IMAGE,
        backend=BACKEND,
        env={"FOO": "bar"},
        workdir="/work",
        timeout_seconds=120,
    )
    yield sid
    runtime.delete(sid)


def test_runs_on_its_own_kernel(runtime, sandbox):
    guest = runtime.exec(sandbox, ["uname", "-r"]).stdout.strip()
    assert guest and guest != os.uname().release


def test_writes_land_in_the_bundle_on_the_host(runtime, sandbox):
    """The root filesystem's upper layer is a directory on the node, so the
    sandbox's writes are there, not in guest RAM."""
    runtime.exec(sandbox, "head -c 4096 /dev/zero > /written")
    upper = runtime.backend._sandbox_metadata[sandbox]["rootfs"].upper
    assert os.path.getsize(os.path.join(upper, "written")) == 4096


@pytest.mark.parametrize(
    "path", ["/proc/sys/vm/panic_on_oom", "/proc/sys/kernel/core_pattern"]
)
def test_the_guest_kernels_settings_are_read_only(runtime, sandbox, path):
    """The container's root is the guest kernel's, so, as a container engine
    does, its sysctls are read-only to it: kernel.core_pattern would run a
    program as root outside the container, and vm.panic_on_oom is how the
    sandbox stops when it runs out of memory."""
    before = runtime.exec(sandbox, ["cat", path]).stdout
    result = runtime.exec(sandbox, ["sh", "-c", f"echo 1 > {path}"])
    assert result.exit_code != 0
    assert "Read-only file system" in result.stderr
    assert runtime.exec(sandbox, ["cat", path]).stdout == before


# Limits need a delegated cgroup, on either backend.
_needs_cgroup = pytest.mark.skipif(
    not os.environ.get("RAY_SANDBOX_CGROUP_PATH"),
    reason="Limits need RAY_SANDBOX_CGROUP_PATH",
)


@_needs_cgroup
def test_cpu_sets_the_vcpu_count(runtime):
    sid = runtime.create(IMAGE, backend=BACKEND, cpu=2, timeout_seconds=120)
    try:
        assert runtime.exec(sid, "nproc").stdout == "2\n"
    finally:
        runtime.delete(sid)


def test_an_export_keeps_writes_through_a_shared_mapping(runtime, tmp_path):
    """Pages a process dirtied through a shared mapping sit in the guest's
    page cache, not yet in the upper layer on the host, until the export has
    the guest write them out."""
    sid = runtime.create(IMAGE, backend=BACKEND, timeout_seconds=120)
    try:
        runtime.write_file(sid, "/mapped.bin", b"\0" * 4096)
        script = (
            "import mmap, time; f = open('/mapped.bin', 'r+b'); "
            "m = mmap.mmap(f.fileno(), 4096); m[:6] = b'MAPPED'; "
            "print('ready', flush=True); time.sleep(600)"
        )
        runtime.exec(sid, f'nohup python3 -c "{script}" > /ready 2>&1 &')
        deadline = time.monotonic() + 30
        while runtime.exec(sid, "cat /ready").stdout.strip() != "ready":
            assert time.monotonic() < deadline
            time.sleep(0.2)
        out = str(tmp_path / "rootfs.tar")
        runtime.backend.export_rootfs_changes(sid, out)
        with tarfile.open(out) as tar:
            assert tar.extractfile("./mapped.bin").read(6) == b"MAPPED"
    finally:
        runtime.delete(sid)


def test_refusals_come_before_any_pull(runtime):
    with pytest.raises(ValueError, match="network='host'"):
        runtime.create(IMAGE, backend=BACKEND, network="host")
    with pytest.raises(ValueError, match="GPUs"):
        runtime.create(IMAGE, backend=BACKEND, gpu_ids=["0"])


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
