"""A VM sandbox backend runs on any hypervisor that has a driver.

``VmSandboxBackend`` reaches its hypervisor only through a ``Vmm``, its guest
only through a ``GuestAgent``, and the sandbox's files only through a
``RootfsLayout``. These tests give it fakes of all three, with no KVM, and
drive sandboxes through their whole life: what another hypervisor, such as
Firecracker or QEMU, would need is a driver.
"""

import json
import os
import shutil
import sys
from typing import List

import pytest

from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.backend.features import SandboxFeature
from ray.experimental.sandbox.backend.vm import backend as vmb
from ray.experimental.sandbox.backend.vm.agent import STDOUT, GuestAgent, GuestStorage
from ray.experimental.sandbox.backend.vm.assets import VmAssets
from ray.experimental.sandbox.backend.vm.rootfs import RootfsLayout
from ray.experimental.sandbox.backend.vm.transport import AgentTransport
from ray.experimental.sandbox.backend.vm.vmm import Vmm, VmmControl, VmPaths, VmSpec
from ray.experimental.sandbox.config import SandboxConfig

_STORAGE = GuestStorage(
    driver="blk", source="/dev/vdb", fstype="ext4", options=(), mount_point="/run/fake"
)


def _vmm_argv(paths: VmPaths) -> List[str]:
    """A stand-in for a hypervisor's process: it runs until its control
    channel's shutdown leaves a file in the bundle."""
    stop = os.path.join(paths.root_dir, "fake-vmm.stop")
    return ["sh", "-c", 'while [ ! -e "$1" ]; do sleep 0.02; done', "fake-vmm", stop]


class _FakeControl(VmmControl):
    def __init__(self, vmm: "_FakeVmm", paths: VmPaths):
        self.vmm = vmm
        self.paths = paths

    def ping(self, timeout=2.0):
        self.vmm.calls.append("ping")

    def pause(self, timeout=10.0):
        self.vmm.calls.append("pause")

    def resume(self, timeout=10.0):
        self.vmm.calls.append("resume")

    def snapshot(self, directory, timeout=30.0):
        self.vmm.calls.append("snapshot")
        with open(os.path.join(directory, "memory"), "wb") as f:
            f.write(b"ram")
        root = self.paths.root_dir
        self.vmm.written[root] = self.vmm.written.get(root, 0) + 1

    def wait_idle(self, timeout=10.0):
        self.vmm.calls.append("wait_idle")

    def shutdown(self, timeout=5.0):
        open(os.path.join(self.paths.root_dir, "fake-vmm.stop"), "w").close()


class _FakeTransport(AgentTransport):
    def __init__(self, paths: VmPaths):
        self.paths = paths

    def connect(self, port, deadline, alive=None):
        raise AssertionError("the fake agent connects without a socket")


class _FakeVmm(Vmm):
    name = "fake-vmm"
    binary = "fake-vmm"
    binary_env = "RAY_SANDBOX_FAKE_VMM"

    def __init__(self):
        self.calls: List[str] = []
        self.specs: List[VmSpec] = []
        self.written = {}

    def boot_command(self, assets, paths, spec):
        self.calls.append("boot")
        self.specs.append(spec)
        return _vmm_argv(paths)

    def restore_command(self, assets, paths, staged):
        self.calls.append("restore")
        with open(os.path.join(staged, "memory"), "rb") as f:
            assert f.read() == b"ram"
        return _vmm_argv(paths)

    def control(self, paths):
        return _FakeControl(self, paths)

    def agent_transport(self, paths):
        return _FakeTransport(paths)

    def fingerprint(self, assets):
        return {"vmm": assets.vmm}

    def finish_snapshot(self, state_dir, compression):
        return "memory"

    def stage_restore(self, state_dir, memory_file, target, assets, paths, fs_socket):
        os.makedirs(target)
        shutil.copy(os.path.join(state_dir, memory_file), target)

    def guest_reset(self, paths):
        return False

    def snapshots_written(self, paths):
        return self.written.get(paths.root_dir, 0)


class _FakeAgent(GuestAgent):
    """A guest agent whose every command prints its argv."""

    connected_agents: List["_FakeAgent"] = []

    @classmethod
    def connect(cls, transport, deadline, alive=None):
        agent = cls(transport)
        cls.connected_agents.append(agent)
        return agent

    def __init__(self, transport):
        self.transport = transport
        self.calls = []
        self.output = {}
        self._connected = True

    def close(self):
        self._connected = False

    @property
    def connected(self):
        return self._connected

    def version(self):
        return "4.4.0"

    def create_sandbox(self, hostname, sandbox_id, storages):
        self.calls.append(("create_sandbox", tuple(storages)))

    def set_time(self, seconds):
        self.calls.append(("set_time",))

    def reseed_random(self, data):
        self.calls.append(("reseed_random", data))

    def configure_network(self, network):
        self.calls.append(("configure_network",))

    def create_container(self, container_id, spec, rootfs, join_pid_namespace=False):
        self.calls.append(("create_container", container_id, rootfs))

    def start_container(self, container_id):
        self.calls.append(("start_container", container_id))

    def exec_process(self, container_id, exec_id, process, timeout=None):
        self.output[exec_id] = [" ".join(process["args"]).encode()]

    def read(self, container_id, exec_id, stream):
        chunks = self.output.get(exec_id) or []
        return chunks.pop(0) if stream == STDOUT and chunks else b""

    def write_stdin(self, container_id, exec_id, data):
        pass

    def close_stdin(self, container_id, exec_id):
        pass

    def wait_process(self, container_id, exec_id):
        return 0

    def signal_process(self, container_id, exec_id, signal):
        pass

    def pause_container(self, container_id, timeout=None):
        self.calls.append(("pause", container_id))

    def resume_container(self, container_id, timeout=None):
        self.calls.append(("resume", container_id))


class _FakeRootfs(RootfsLayout):
    """A root filesystem on block devices, served by no helper."""

    restored: List[bytes] = []

    def __init__(self, root_dir, image, spec):
        self._files = os.path.join(root_dir, "files")
        os.makedirs(self._files, exist_ok=True)
        with open(os.path.join(self._files, "hosts"), "w") as f:
            f.write("127.0.0.1 localhost\n")

    @property
    def fs_socket(self):
        return None

    def helper_command(self, assets):
        return None

    def wait_helper_exit(self, timeout=10.0):
        pass

    def guest_storages(self):
        return [_STORAGE]

    @property
    def guest_root(self):
        return "/run/fake/rootfs"

    def guest_spec(self, spec):
        return spec

    @property
    def files_dir(self):
        return self._files

    def export_upper(self, out, timeout, sparse=False):
        out.write(b"the sandbox's writes")

    def restore_upper(self, archive):
        with open(archive, "rb") as f:
            self.restored.append(f.read())

    def remove(self):
        pass


class _FakeImages:
    """Images that are always there, with a minimal OCI spec."""

    def __init__(self, root):
        self.root = root
        self.released = []

    def pull_image(self, image, timeout_seconds=None, instance_id=None):
        return str(self.root)

    def get_workdir(self, image):
        return None

    def release_image(self, image, instance_id):
        self.released.append(instance_id)

    def prepare_oci_bundle(self, root_dir, **kwargs):
        spec = {
            "ociVersion": "1.0.0",
            "process": {
                "args": ["sleep", "infinity"],
                "env": ["PATH=/usr/bin:/bin"],
                "cwd": "/",
                "user": {"uid": 0, "gid": 0},
            },
            "root": {"path": "rootfs"},
            "hostname": "sandbox",
            "mounts": [],
            "linux": {"namespaces": [{"type": "pid"}, {"type": "mount"}]},
        }
        path = os.path.join(root_dir, "config.json")
        with open(path, "w") as f:
            json.dump(spec, f)
        return path


class FakeVmBackend(vmb.VmSandboxBackend):
    """A VM backend on the fake hypervisor, found by its import path."""

    name = f"{__name__}:FakeVmBackend"
    checkpoint_format = name
    vmm = _FakeVmm()
    rootfs_class = _FakeRootfs
    agent_class = _FakeAgent
    supported_features = frozenset(
        {
            SandboxFeature.NETWORK_SANDBOX,
            SandboxFeature.PAUSE,
            SandboxFeature.CHECKPOINT,
            SandboxFeature.COMMIT,
        }
    )


@pytest.fixture
def backend(tmp_path, monkeypatch):
    monkeypatch.setattr(vmb, "_RAY_SANDBOX_DIR", str(tmp_path / "sandbox"))
    monkeypatch.setattr(vmb, "_VM_DIR", str(tmp_path / "sandbox" / "vm"))
    monkeypatch.setattr(vmb, "_CPUS_LOCK_FILE", str(tmp_path / "cpus.lock"))
    monkeypatch.setattr(
        vmb,
        "find_assets",
        lambda backend, binary, binary_env: VmAssets(
            f"/fake/{binary}", "/fake/vmlinux", image="/fake/guest.img"
        ),
    )
    monkeypatch.setattr(vmb, "check_kvm", lambda backend: None)
    monkeypatch.setattr(FakeVmBackend, "vmm", _FakeVmm())
    monkeypatch.setattr(_FakeAgent, "connected_agents", [])
    monkeypatch.setattr(_FakeRootfs, "restored", [])
    images = tmp_path / "images"
    images.mkdir()
    return FakeVmBackend(image_manager=_FakeImages(images))


def test_a_sandbox_boots_through_the_hypervisors_driver(backend):
    sandbox_id = backend.create_sandbox(
        SandboxConfig(image="fake:latest", backend=FakeVmBackend.name)
    )
    try:
        vmm = FakeVmBackend.vmm
        assert vmm.calls == ["boot", "ping"]
        # Sized as every VM backend sizes it; the layout serves no share.
        vcpus = min(len(os.sched_getaffinity(0)), 2)
        assert vmm.specs == [VmSpec(vcpus=vcpus, memory_mib=2048)]
        # The agent connects through the driver's transport, mounts the
        # layout's storages, and runs the container on its root.
        agent = _FakeAgent.connected_agents[-1]
        assert agent.transport.paths == VmPaths(backend.sandbox_dir(sandbox_id))
        assert ("create_sandbox", (_STORAGE,)) in agent.calls
        assert ("create_container", "sandbox", "/run/fake/rootfs") in agent.calls
        result = backend.exec_command(sandbox_id, ["echo", "hi"])
        assert (result.exit_code, result.stdout) == (0, "echo hi")
        assert backend.get_status(sandbox_id) == SandboxStatus.RUNNING
    finally:
        backend.delete_sandbox(sandbox_id)
    assert backend.get_status(sandbox_id) == SandboxStatus.TERMINATED
    assert not os.path.exists(os.path.join(vmb._VM_DIR, sandbox_id))
    assert backend._image_manager.released == [sandbox_id]


def test_a_checkpoint_restores_through_the_hypervisors_driver(backend, tmp_path):
    sandbox_id = backend.create_sandbox(
        SandboxConfig(image="fake:latest", backend=FakeVmBackend.name)
    )
    restored = None
    try:
        backend.pause_sandbox(sandbox_id)
        assert backend.get_status(sandbox_id) == SandboxStatus.PAUSED
        path = backend.checkpoint_sandbox(
            sandbox_id, checkpoint_path=str(tmp_path / "checkpoint")
        )["checkpoint_path"]
        vmm = FakeVmBackend.vmm
        assert vmm.calls[-3:] == ["pause", "snapshot", "resume"]
        # A paused sandbox stays paused.
        assert backend.get_status(sandbox_id) == SandboxStatus.PAUSED
        with open(os.path.join(path, "manifest.json")) as f:
            manifest = json.load(f)
        assert manifest["backend"] == FakeVmBackend.name
        assert manifest["vm"]["assets"] == {"vmm": "/fake/fake-vmm"}

        restored = backend.restore_sandbox(str(path))
        assert vmm.calls[-2:] == ["restore", "ping"]
        assert _FakeRootfs.restored == [b"the sandbox's writes"]
        agent = _FakeAgent.connected_agents[-1]
        # Its clock is set, its random number generator reseeded from the
        # host before anything in it runs, and the copy of a paused sandbox
        # runs.
        assert ("set_time",) in agent.calls
        seeds = [call[1] for call in agent.calls if call[0] == "reseed_random"]
        assert len(seeds) == 1 and len(seeds[0]) >= 32
        reseeded = agent.calls.index(("reseed_random", seeds[0]))
        assert reseeded < agent.calls.index(("resume", "sandbox"))
        assert backend.get_status(restored) == SandboxStatus.RUNNING
        assert backend.exec_command(restored, ["true"]).exit_code == 0
    finally:
        backend.delete_sandbox(sandbox_id)
        if restored is not None:
            backend.delete_sandbox(restored)


def test_a_vm_backends_features_decide_its_refusals():
    with pytest.raises(ValueError, match="host mounts"):
        SandboxConfig(
            image="fake:latest", backend=FakeVmBackend.name, mounts={"/d": "/tmp"}
        )
    with pytest.raises(ValueError, match="network='host'"):
        SandboxConfig(image="fake:latest", backend=FakeVmBackend.name, network="host")


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
