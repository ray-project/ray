"""Tests of what only a Cloud Hypervisor microVM does, on real VMs. What
every backend does is tested on both, in the shared suites
(``test_sandbox_*.py``).

They need /dev/kvm (readable and writable) and a Kata Containers install
(RAY_SANDBOX_KATA_DIR, /opt/kata by default), and are skipped without them.
"""

import os
import sys

import pytest

from ray.experimental.sandbox.backend.vm.assets import KVM_DEVICE, find_assets
from ray.experimental.sandbox.runtime import SandboxRuntime


def _vm_unavailable():
    if sys.platform != "linux":
        return "needs Linux"
    if not os.access(KVM_DEVICE, os.R_OK | os.W_OK):
        return f"needs read and write access to {KVM_DEVICE}"
    try:
        find_assets()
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


def test_refusals_come_before_any_pull(runtime):
    with pytest.raises(ValueError, match="network='host'"):
        runtime.create(IMAGE, backend=BACKEND, network="host")
    with pytest.raises(ValueError, match="GPUs"):
        runtime.create(IMAGE, backend=BACKEND, gpu_ids=["0"])


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
