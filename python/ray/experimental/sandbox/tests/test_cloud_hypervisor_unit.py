"""Unit tests for the Cloud Hypervisor backend that need no KVM or VM."""

import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

import pytest

from ray.experimental.sandbox.backend import registry
from ray.experimental.sandbox.backend.base import BaseSandboxBackend, SandboxStatus
from ray.experimental.sandbox.backend.cloud_hypervisor import (
    CloudHypervisorSandboxBackend,
)
from ray.experimental.sandbox.backend.features import ALL_FEATURES
from ray.experimental.sandbox.backend.gvisor import GVisorSandboxBackend
from ray.experimental.sandbox.backend.vm import kata_agent, launch, network, vsock
from ray.experimental.sandbox.backend.vm._proto import kata_agent_pb2, ttrpc_pb2
from ray.experimental.sandbox.backend.vm.agent import merged_env
from ray.experimental.sandbox.backend.vm.assets import VmAssets
from ray.experimental.sandbox.backend.vm.ttrpc import (
    MAX_MESSAGE_BYTES,
    TtrpcClient,
    TtrpcConnectionError,
    TtrpcError,
)
from ray.experimental.sandbox.config import SandboxConfig
from ray.experimental.sandbox.image_manager import (
    STATIC_DEFAULT_OCI_SPEC,
    get_default_oci_spec,
)

_HEADER = struct.Struct(">IIBB")


class _FakeServer:
    """The far end of a ttRPC connection, answering calls from a handler."""

    def __init__(self, sock, handler):
        self.sock = sock
        self.handler = handler
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _recv(self, size):
        data = b""
        while len(data) < size:
            chunk = self.sock.recv(size - len(data))
            if not chunk:
                raise EOFError
            data += chunk
        return data

    def send(self, stream_id, response, frame_type=2):
        body = response.SerializeToString()
        self.sock.sendall(_HEADER.pack(len(body), stream_id, frame_type, 0) + body)

    def _serve(self):
        try:
            while True:
                length, stream_id, _, _ = _HEADER.unpack(self._recv(_HEADER.size))
                request = ttrpc_pb2.Request.FromString(self._recv(length))
                threading.Thread(
                    target=self.handler, args=(self, stream_id, request), daemon=True
                ).start()
        except (EOFError, OSError):
            pass


def _client(handler):
    left, right = socket.socketpair()
    return TtrpcClient(left), _FakeServer(right, handler)


def test_ttrpc_call_round_trips_request_and_response():
    seen = []

    def handler(server, stream_id, request):
        seen.append((stream_id, request.service, request.method))
        body = kata_agent_pb2.ExecProcessRequest.FromString(request.payload)
        server.send(
            stream_id,
            ttrpc_pb2.Response(
                payload=kata_agent_pb2.WaitProcessResponse(
                    status=len(body.process.Args)
                ).SerializeToString()
            ),
        )

    client, _ = _client(handler)
    request = kata_agent_pb2.ExecProcessRequest(
        container_id="c", process=kata_agent_pb2.Process(Args=["a", "b", "c"])
    )
    for _ in range(2):
        response = client.call(
            "grpc.AgentService",
            "ExecProcess",
            request,
            kata_agent_pb2.WaitProcessResponse,
            timeout=5,
        )
        assert response.status == 3
    # Client stream IDs are odd and never reused.
    assert seen == [
        (1, "grpc.AgentService", "ExecProcess"),
        (3, "grpc.AgentService", "ExecProcess"),
    ]
    client.close()


def test_ttrpc_error_status_raises():
    def handler(server, stream_id, request):
        server.send(
            stream_id,
            ttrpc_pb2.Response(status=ttrpc_pb2.Status(code=5, message="no such")),
        )

    client, _ = _client(handler)
    with pytest.raises(TtrpcError) as info:
        client.call("s", "M", ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue, timeout=5)
    assert info.value.code == 5 and info.value.message == "no such"


def test_ttrpc_answers_reach_their_own_callers_out_of_order():
    gate = threading.Event()

    def handler(server, stream_id, request):
        if request.method == "Slow":
            gate.wait(5)
        server.send(
            stream_id,
            ttrpc_pb2.Response(
                payload=ttrpc_pb2.KeyValue(value=request.method).SerializeToString()
            ),
        )

    client, _ = _client(handler)
    results = {}

    def call(method):
        results[method] = client.call(
            "s", method, ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue, timeout=5
        ).value

    slow = threading.Thread(target=call, args=("Slow",))
    slow.start()
    call("Fast")
    assert results == {"Fast": "Fast"}
    gate.set()
    slow.join(5)
    assert results == {"Fast": "Fast", "Slow": "Slow"}


def test_ttrpc_oversized_frame_breaks_the_connection():
    def handler(server, stream_id, request):
        server.sock.sendall(_HEADER.pack(MAX_MESSAGE_BYTES + 1, stream_id, 2, 0))

    client, _ = _client(handler)
    with pytest.raises(TtrpcConnectionError):
        client.call("s", "M", ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue, timeout=5)
    assert client.closed
    with pytest.raises(TtrpcConnectionError):
        client.call("s", "M", ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue, timeout=5)


def test_ttrpc_server_hangup_fails_waiting_calls():
    def handler(server, stream_id, request):
        server.sock.close()

    client, _ = _client(handler)
    with pytest.raises(TtrpcConnectionError):
        client.call("s", "M", ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue, timeout=5)


@pytest.fixture
def unix_listener():
    directory = tempfile.mkdtemp(prefix="vsock-")
    path = os.path.join(directory, "vsock.sock")
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(path)
    listener.listen(4)
    yield path, listener
    listener.close()
    shutil.rmtree(directory)


@pytest.mark.parametrize("accept", [True, False])
def test_vsock_handshake(unix_listener, accept):
    path, listener = unix_listener

    def serve():
        conn, _ = listener.accept()
        line = b""
        while not line.endswith(b"\n"):
            line += conn.recv(1)
        assert line == b"CONNECT 1024\n"
        if accept:
            conn.sendall(b"OK 1073741824\npayload")
        conn.close()

    threading.Thread(target=serve, daemon=True).start()
    if accept:
        sock = vsock.connect(path, 1024)
        # The handshake leaves later bytes on the socket.
        assert sock.recv(64) == b"payload"
        sock.close()
    else:
        with pytest.raises(ConnectionRefusedError):
            vsock.connect(path, 1024)


@pytest.mark.parametrize("boot", ["image", "initrd"])
def test_launch_command_is_pinned(boot):
    if boot == "image":
        assets = VmAssets("/k/cloud-hypervisor", "/k/vmlinux", image="/k/guest.img")
        boot_args = [
            "--disk",
            "path=/k/guest.img,readonly=on,image_type=raw,id=guestos",
            "--cmdline",
            launch.kernel_cmdline(launch.GUEST_IMAGE_PARAMS),
        ]
    else:
        assets = VmAssets("/k/cloud-hypervisor", "/k/vmlinux", initrd="/k/initrd.img")
        boot_args = [
            "--initramfs",
            "/k/initrd.img",
            "--cmdline",
            launch.kernel_cmdline(),
        ]
    argv = launch.build_command(
        assets,
        api_socket="/b/api.sock",
        vsock_socket="/b/vsock.sock",
        serial_log="/b/serial.log",
        event_log="/b/events.json",
        vcpus=2,
        memory_mib=1024,
    )
    assert argv == [
        "/k/cloud-hypervisor",
        "--api-socket",
        "path=/b/api.sock",
        "--kernel",
        "/k/vmlinux",
        *boot_args,
        "--cpus",
        "boot=2",
        "--memory",
        "size=1024M",
        "--vsock",
        "cid=3,socket=/b/vsock.sock",
        "--serial",
        "file=/b/serial.log",
        "--console",
        "off",
        "--event-monitor",
        "path=/b/events.json",
    ]
    # The guest stops, rather than running on, when it runs out of memory.
    assert "sysctl.vm.panic_on_oom=1" in launch.kernel_cmdline()


def test_spec_to_proto_carries_the_container_fields():
    spec = json.loads(json.dumps(STATIC_DEFAULT_OCI_SPEC))
    spec["process"]["args"] = ["sleep", "infinity"]
    spec["process"]["oomScoreAdj"] = 5
    spec["annotations"] = {"a": "b"}
    spec["linux"]["resources"] = {"memory": {"limit": 1}}
    message = kata_agent.spec_to_proto(spec)
    assert list(message.Process.Args) == ["sleep", "infinity"]
    assert list(message.Process.Capabilities.Bounding) == [
        "CAP_AUDIT_WRITE",
        "CAP_KILL",
        "CAP_NET_BIND_SERVICE",
    ]
    assert message.Process.Rlimits[0].Type == "RLIMIT_NOFILE"
    assert message.Process.OOMScoreAdj == 5
    assert message.Hostname == "runsc"
    assert [m.destination for m in message.Mounts] == ["/proc", "/dev", "/sys"]
    assert [ns.Type for ns in message.Linux.Namespaces] == [
        "pid",
        "network",
        "ipc",
        "uts",
        "mount",
    ]
    assert dict(message.Annotations) == {"a": "b"}


@pytest.mark.parametrize(
    "extra",
    [
        {"linux": {"seccomp": {"defaultAction": "SCMP_ACT_ERRNO"}}},
        {"hooks": {"prestart": [{}]}},
    ],
)
def test_spec_to_proto_refuses_what_it_cant_carry(extra):
    spec = json.loads(json.dumps(STATIC_DEFAULT_OCI_SPEC))
    for key, value in extra.items():
        spec.setdefault(key, {}).update(value)
    with pytest.raises(ValueError, match="can't apply"):
        kata_agent.spec_to_proto(spec)


def test_merged_env():
    assert merged_env(["A=1", "B=2"], {"B": "3", "C": "4"}) == ["A=1", "B=3", "C=4"]
    assert merged_env(["A=1"], None) == ["A=1"]


def test_registry():
    assert registry.backend_class("gvisor") is GVisorSandboxBackend
    assert registry.backend_class("cloud-hypervisor") is CloudHypervisorSandboxBackend
    with pytest.raises(ValueError, match="Unknown sandbox backend"):
        registry.backend_class("firecracker")
    assert GVisorSandboxBackend.supported_features == ALL_FEATURES


@pytest.mark.parametrize(
    "kwargs,match",
    [
        ({"network": "host"}, "can't share the node's network"),
        ({"disk": "1Gi"}, "no size cap"),
        ({"gpu_ids": ["0"]}, "GPUs"),
    ],
)
def test_cloud_hypervisor_refuses_what_it_lacks_at_config_time(kwargs, match):
    with pytest.raises(ValueError, match=match):
        SandboxConfig(image="python:3.12-slim", backend="cloud-hypervisor", **kwargs)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"network": "sandbox", "cpu": 2, "memory": "1Gi"},
        {"network": "public", "cidr_allowlist": ["internet"], "dns": ["1.1.1.1"]},
        {"mounts": {"/data": "/tmp"}, "rootless": False},
    ],
)
def test_cloud_hypervisor_accepts_its_features(kwargs):
    config = SandboxConfig(
        image="python:3.12-slim", backend="cloud-hypervisor", **kwargs
    )
    assert config.backend == "cloud-hypervisor"


def test_gvisor_config_validation_is_unchanged():
    assert SandboxConfig(image="x").backend == "gvisor"
    with pytest.raises(ValueError, match="requires rootless=False"):
        SandboxConfig(image="x", network="sandbox")
    SandboxConfig(image="x", network="sandbox", rootless=False)
    SandboxConfig(image="x", network="public", mounts={"/data": "/tmp"})


def test_launch_command_with_a_share_and_a_nic_is_pinned():
    assets = VmAssets("/k/cloud-hypervisor", "/k/vmlinux", image="/k/guest.img")
    argv = launch.build_command(
        assets,
        api_socket="/b/api.sock",
        vsock_socket="/b/vsock.sock",
        serial_log="/b/serial.log",
        event_log="/b/events.json",
        vcpus=1,
        memory_mib=512,
        fs_socket="/b/virtiofs.sock",
        tap=network.TAP,
        mac=network.GUEST_MAC,
    )
    # virtio-fs needs the guest's memory shared with virtiofsd.
    assert argv[argv.index("--memory") + 1] == "size=512M,shared=on"
    assert argv[argv.index("--fs") + 1] == (
        "tag=kataShared,socket=/b/virtiofs.sock,num_queues=1,queue_size=1024"
    )
    assert argv[argv.index("--net") + 1] == (
        f"tap=vmtap0,id=net0,mac={network.GUEST_MAC}"
    )


def test_launch_script_starts_the_helpers_before_the_vm(tmp_path):
    vm = ["setsid", "--fork", "--wait", "/k/cloud-hypervisor", "--api-socket", "x"]
    # Without helpers the shell execs the VM's command.
    assert launch.launch_script(vm, "/b", ignore_interrupts="trap '' INT; ") == [
        "sh",
        "-c",
        "trap '' INT; exec \"$@\"",
        "sh",
        *vm,
    ]
    argv = launch.launch_script(
        vm,
        "/b",
        ignore_interrupts="trap '' INT; ",
        slirp4netns_flags=["--configure"],
        virtiofsd=["unshare", "--user", "virtiofsd"],
        virtiofsd_socket="/b/virtiofs.sock",
    )
    assert argv[:2] == ["bash", "-c"]
    script = argv[2]
    subprocess.run(["bash", "-n", "-c", script], check=True)
    order = [
        "trap 'kill -KILL ${NSPID:-$HOLDER} $SLIRP $VIRTIOFSD",
        "setpriv --pdeathsig KILL -- unshare --user virtiofsd & VIRTIOFSD=$!",
        "[ -S /b/virtiofs.sock ]",
        "unshare --user --map-root-user --net --fork --kill-child",
        "slirp4netns --configure",
        f"ip tuntap add {network.TAP} mode tap",
        f"ip link set {network.TAP} address {network.GATEWAY_MAC}",
        "nft -f /b/egress.nft",
        "nsenter --preserve-credentials -U -n -t $NSPID -- setpriv --pdeathsig "
        "KILL -- setsid --fork --wait /k/cloud-hypervisor",
    ]
    positions = [script.index(part) for part in order]
    assert positions == sorted(positions)
    assert script.endswith("wait $!")


def test_vm_egress_ruleset_filters_what_the_namespace_forwards_and_sends():
    from ray.experimental.sandbox.backend import netns

    rules = netns._render_egress_ruleset(
        ["10.0.0.0/8:443"], ["1.1.1.1"], denied=["169.254.0.0/16"], device="vmtap0"
    )
    nat, filters = rules.split("table inet ray_sandbox_egress {")
    assert 'oifname "tap0" masquerade' in nat
    forward, output = filters.split("    chain output {")
    assert "type filter hook forward priority 0; policy drop;" in forward
    assert 'iifname != "vmtap0" drop' in forward
    assert "ct state established,related accept" in forward
    # Both chains have the same verdicts, so a probe from the namespace sees
    # what the VM's traffic meets.
    body = [
        "ip daddr 1.1.1.1 udp dport 53 accept",
        "ip daddr { 169.254.0.0/16 } drop",
        "ip daddr 10.0.0.0/8 tcp dport 443 accept",
    ]
    for chain in (forward, output):
        assert [line for line in body if line in chain] == body
    assert 'oif "lo" accept' in output


def test_virtiofs_share_carries_the_rootfs_mounts_and_bundle_files(tmp_path):
    from ray.experimental.sandbox.backend.vm import virtiofs

    bundle = tmp_path / "bundle"
    bundle.mkdir()
    (bundle / "hosts").write_text("127.0.0.1 localhost\n")
    data = tmp_path / "data"
    data.mkdir()
    single = tmp_path / "single.txt"
    single.write_text("x")
    spec = {
        "mounts": [
            {"destination": "/proc", "type": "proc", "source": "proc"},
            {
                "destination": "/etc/hosts",
                "type": "bind",
                "source": str(bundle / "hosts"),
            },
            {
                "destination": "/data",
                "type": "bind",
                "source": str(data),
                "options": ["rbind", "ro"],
            },
            {"destination": "/one", "type": "bind", "source": str(single)},
        ]
    }
    mounts = virtiofs.host_mounts(spec, str(bundle))
    assert mounts == [
        virtiofs.HostMount(index=2, source=str(data), name="m0", readonly=True),
        virtiofs.HostMount(index=3, source=str(single), name="m1", readonly=False),
    ]
    share = virtiofs.prepare_share(str(bundle), mounts)
    assert os.path.isdir(os.path.join(share, "rootfs"))
    assert os.path.isdir(os.path.join(share, "m0"))
    assert os.path.isfile(os.path.join(share, "m1"))
    # Idempotent, for a restore in place.
    virtiofs.prepare_share(str(bundle), mounts)
    virtiofs.stage_bundle_files(spec, str(bundle))
    with open(os.path.join(share, "files", "hosts")) as f:
        assert f.read() == "127.0.0.1 localhost\n"

    guest = virtiofs.guest_spec(spec, str(bundle), "/run/share/", mounts)
    assert [m["source"] for m in guest["mounts"]] == [
        "proc",
        "/run/share/files/hosts",
        "/run/share/m0",
        "/run/share/m1",
    ]

    argv = virtiofs.serve_command("/k/virtiofsd", share, "/b/fs.sock", mounts)
    assert argv[:2] == ["sh", "-c"]
    script = argv[2]
    assert f"mount --rbind {data} {share}/m0 && mount -o remount,bind,ro" in script
    assert f"mount --rbind {single} {share}/m1 && exec" in script
    serve = argv[4:]
    assert serve[0] == "/k/virtiofsd"
    for flag in (
        f"--shared-dir={share}",
        "--sandbox=namespace",
        "--migration-mode=find-paths",
        "--thread-pool-size=0",
        "--xattr",
    ):
        assert flag in serve
    # The root filesystem is writable.
    assert "--readonly" not in serve
    with pytest.raises(FileNotFoundError):
        virtiofs.prepare_share(
            str(bundle),
            [virtiofs.HostMount(index=0, source="/nowhere", name="m9", readonly=True)],
        )


def test_upper_tar_keeps_owners_markers_and_capabilities():
    from ray.experimental.sandbox.backend.vm import virtiofs

    create = virtiofs.tar_upper_command("/b/upper")
    assert create[:2] == ["tar", "--format=posix"]
    assert create[-6:] == ["--numeric-owner", "-C", "/b/upper", "-cf", "-", "."]
    for pattern in ("trusted.overlay.*", "user.overlay.*", "security.capability"):
        assert f"--xattrs-include={pattern}" in create
    extract = virtiofs.untar_upper_command("/b/upper", "/c/upper.tar")
    assert extract[-4:] == ["-C", "/b/upper", "-xf", "/c/upper.tar"]
    assert "--same-permissions" in extract and "--numeric-owner" in extract


def _fake_snapshot(state_dir, memory=b""):
    os.makedirs(state_dir)
    config = {
        "disks": [
            {"id": "guestos", "path": "/old/guest.img"},
            {"id": "rootfs", "path": "/old/rootfs.erofs"},
            {"id": "upper", "path": "/old/upper.ext4"},
        ],
        "serial": {"file": "/old/serial.fifo", "mode": "File"},
        "vsock": {"cid": 3, "socket": "/old/vsock.sock"},
        "fs": [{"tag": "kataShared", "socket": "/old/virtiofs.sock"}],
        "payload": {"kernel": "/old/vmlinux"},
        "memory": {"size": 536870912},
    }
    clock = [4, 212, 30, 209, 0, 0, 0, 0, 6, 0, 0, 0] + [1] * 36
    state = {
        "snapshots": [],
        "snapshot_data": {"state": json.dumps({"clock": {"Kvm": clock}, "x": 1})},
    }
    with open(os.path.join(state_dir, "config.json"), "w") as f:
        json.dump(config, f)
    with open(os.path.join(state_dir, "state.json"), "w") as f:
        json.dump(state, f)
    with open(os.path.join(state_dir, "memory-ranges"), "wb") as f:
        f.write(memory)


def test_snapshot_staged_for_a_restore_points_at_the_new_bundle(tmp_path):
    from ray.experimental.sandbox.backend.vm import snapshot

    state_dir = str(tmp_path / "ckpt" / "state")
    _fake_snapshot(state_dir, b"ram")
    target = str(tmp_path / "new" / "snapshot")
    snapshot.stage_restore(
        state_dir,
        snapshot.MEMORY,
        target,
        disks={
            "guestos": "/k/guest.img",
            "rootfs": "/cache/rootfs.erofs",
            "upper": "/new/upper.ext4",
        },
        serial="/new/serial.fifo",
        vsock="/new/vsock.sock",
        fs_socket="/new/virtiofs.sock",
        kernel="/k/vmlinux",
    )
    with open(os.path.join(target, "config.json")) as f:
        config = json.load(f)
    assert [d["path"] for d in config["disks"]] == [
        "/k/guest.img",
        "/cache/rootfs.erofs",
        "/new/upper.ext4",
    ]
    assert config["serial"]["file"] == "/new/serial.fifo"
    assert config["vsock"]["socket"] == "/new/vsock.sock"
    assert config["fs"][0]["socket"] == "/new/virtiofs.sock"
    assert config["payload"]["kernel"] == "/k/vmlinux"
    with open(os.path.join(target, "state.json")) as f:
        vm_state = json.loads(json.load(f)["snapshot_data"]["state"])
    # Linux before 5.16 refuses a clock with flags; only they change.
    assert (
        vm_state["clock"]["Kvm"] == [4, 212, 30, 209, 0, 0, 0, 0] + [0] * 4 + [1] * 36
    )
    assert vm_state["x"] == 1
    # The checkpoint's memory file is used as it is.
    with open(os.path.join(target, "memory-ranges"), "rb") as f:
        assert f.read() == b"ram"
    assert os.path.islink(os.path.join(target, "memory-ranges"))

    # A snapshot of a VM with a share needs a virtiofsd to restore with.
    with pytest.raises(snapshot.SnapshotFormatError, match="share"):
        snapshot.stage_restore(
            state_dir,
            snapshot.MEMORY,
            str(tmp_path / "other"),
            disks={"guestos": "a", "rootfs": "b", "upper": "c"},
            serial="s",
            vsock="v",
            fs_socket=None,
            kernel="k",
        )


def test_compressed_memory_restores_sparse(tmp_path):
    from ray.experimental.sandbox.backend.vm import snapshot

    block = 1 << 20
    memory = b"\0" * (3 * block) + b"data" + b"\0" * (block - 4) + b"\0" * block
    state_dir = str(tmp_path / "state")
    _fake_snapshot(state_dir, memory)
    name = snapshot.finish_memory(state_dir, "flate-best-speed", sparse=False)
    assert name == snapshot.COMPRESSED_MEMORY
    assert not os.path.exists(os.path.join(state_dir, snapshot.MEMORY))
    target = str(tmp_path / "snapshot")
    snapshot.stage_restore(
        state_dir,
        name,
        target,
        disks={"guestos": "a", "rootfs": "b", "upper": "c"},
        serial="s",
        vsock="v",
        fs_socket="f",
        kernel="k",
    )
    restored = os.path.join(target, snapshot.MEMORY)
    with open(restored, "rb") as f:
        assert f.read() == memory
    # Only the block with data takes space.
    assert os.stat(restored).st_blocks * 512 <= 2 * block


def test_restore_command_is_pinned():
    from ray.experimental.sandbox.backend.vm import snapshot

    assets = VmAssets("/k/cloud-hypervisor", "/k/vmlinux", image="/k/guest.img")
    assert snapshot.restore_command(
        assets,
        api_socket="/b/api.sock",
        event_log="/b/events.json",
        snapshot="/b/snapshot",
    ) == [
        "/k/cloud-hypervisor",
        "--api-socket",
        "path=/b/api.sock",
        "--event-monitor",
        "path=/b/events.json",
        "--restore",
        "source_url=file:///b/snapshot,memory_restore_mode=copy,resume=true",
    ]


def test_guest_network_goes_through_the_agents_interface_and_routes():
    from ray.experimental.sandbox.backend.vm.agent import GuestNetwork

    calls = []
    client = kata_agent.KataAgentClient.__new__(kata_agent.KataAgentClient)
    client._call = lambda method, request, *args, **kwargs: calls.append(
        (method, request)
    )
    client.configure_network(
        GuestNetwork(
            mac=network.GUEST_MAC,
            name="eth0",
            address="198.18.1.2",
            prefix=30,
            gateway="198.18.1.1",
            mtu=1500,
        )
    )
    (iface_method, iface), (routes_method, routes) = calls
    assert iface_method == "UpdateInterface"
    assert iface.interface.hwAddr == network.GUEST_MAC
    assert iface.interface.mtu == 1500
    (address,) = iface.interface.IPAddresses
    assert (address.address, address.mask) == ("198.18.1.2", "30")
    assert routes_method == "UpdateRoutes"
    link, default = routes.routes.Routes
    assert (link.dest, link.scope, link.device) == ("198.18.1.0/30", 253, "eth0")
    assert (default.dest, default.gateway) == ("", "198.18.1.1")


def test_checkpoint_refusals(tmp_path, monkeypatch):
    from ray.experimental.sandbox.backend.checkpoint_utils import create_manifest
    from ray.experimental.sandbox.exceptions import SandboxError

    backend = CloudHypervisorSandboxBackend(image_manager=object())
    config = SandboxConfig(image="busybox:latest", backend="cloud-hypervisor")
    monkeypatch.setattr(
        backend, "_get_metadata_or_raise", lambda sid: {"config": config}
    )
    with pytest.raises(SandboxError, match="O_DIRECT"):
        backend.checkpoint_sandbox("ray-sandbox-000000000000", direct=True)
    with pytest.raises(ValueError, match="compression"):
        backend.checkpoint_sandbox("ray-sandbox-000000000000", compression="lz4")

    checkpoint = tmp_path / "ckpt"
    (checkpoint / "state").mkdir(parents=True)
    manifest = create_manifest("ray-sandbox-000000000000", config, "/", False)
    (checkpoint / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(SandboxError, match="isn't a cloud-hypervisor one"):
        backend.restore_sandbox(str(checkpoint))
    manifest["vm"] = {"memory_file": "memory-ranges", "paused": False}
    (checkpoint / "manifest.json").write_text(json.dumps(manifest))
    # A VM restores with the RAM it was saved with.
    with pytest.raises(SandboxError, match="memory"):
        backend.restore_sandbox(str(checkpoint), memory="1Gi")
    with pytest.raises(SandboxError, match="O_DIRECT"):
        backend.restore_sandbox(str(checkpoint), direct=True)
    manifest["compression"] = "flate-best-speed"
    (checkpoint / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(SandboxError, match="background"):
        backend.restore_sandbox(str(checkpoint), background=True)


def test_container_spec_is_adjusted_for_a_linux_guest(tmp_path):
    class _Images:
        def prepare_oci_bundle(self, root_dir, **kwargs):
            spec = json.loads(json.dumps(STATIC_DEFAULT_OCI_SPEC))
            spec["annotations"] = {
                "dev.gvisor.spec.rootfs.source": "/x",
                "keep": "1",
            }
            spec["linux"]["resources"] = {"memory": {"limit": 1}}
            spec["mounts"].append(
                {"destination": "/dev/shm", "type": "tmpfs", "source": "mine"}
            )
            path = os.path.join(root_dir, "config.json")
            with open(path, "w") as f:
                json.dump(spec, f)
            return path

    backend = CloudHypervisorSandboxBackend(image_manager=_Images())
    spec = backend._container_spec(
        SandboxConfig(image="x", backend="cloud-hypervisor"), str(tmp_path), "/"
    )
    assert spec["annotations"] == {"keep": "1"}
    assert "network" not in [ns["type"] for ns in spec["linux"]["namespaces"]]
    assert "resources" not in spec["linux"]
    destinations = [m["destination"] for m in spec["mounts"]]
    # The spec's own /dev/shm wins over the engine default.
    assert destinations.count("/dev/shm") == 1
    assert {"/dev/pts", "/dev/mqueue"} <= set(destinations)
    assert spec["root"]["readonly"] is False


@pytest.mark.skipif(shutil.which("runsc") is None, reason="needs runsc")
def test_static_default_spec_matches_runsc():
    assert get_default_oci_spec() == STATIC_DEFAULT_OCI_SPEC


class _FakeBackend(BaseSandboxBackend):
    name = "fake"
    created = []

    def __init__(self, image_manager=None):
        super().__init__(image_manager=image_manager)
        self.sandboxes = {}

    def create_sandbox(self, config):
        sandbox_id = f"fake-{len(self.sandboxes)}"
        self.sandboxes[sandbox_id] = config
        return sandbox_id

    def delete_sandbox(self, sandbox_id):
        self.sandboxes.pop(sandbox_id)

    def exec_command(self, sandbox_id, command, **kwargs):
        return ("fake", sandbox_id, command)

    def write_file(self, sandbox_id, path, content, append=False):
        pass

    def read_file(self, sandbox_id, path):
        return b""

    def get_status(self, sandbox_id):
        return SandboxStatus.RUNNING

    def checkpoint_sandbox(self, sandbox_id, **kwargs):
        return {}

    def restore_sandbox(self, checkpoint_path, **kwargs):
        return "fake-restored"

    def pause_sandbox(self, sandbox_id, timeout_seconds=None):
        pass

    def resume_sandbox(self, sandbox_id, timeout_seconds=None):
        pass


def test_runtime_routes_each_sandbox_to_its_backend(monkeypatch, tmp_path):
    from ray.experimental.sandbox import runtime as runtime_module

    real = registry.backend_class
    monkeypatch.setattr(
        runtime_module,
        "backend_class",
        lambda name: _FakeBackend if name == "cloud-hypervisor" else real(name),
    )
    runtime = runtime_module.SandboxRuntime()
    sandbox_id = runtime.create("img", backend="cloud-hypervisor")
    backend = runtime.get_backend(sandbox_id)
    assert isinstance(backend, _FakeBackend)
    # One backend instance per name, sharing the runtime's image cache.
    assert backend.image_manager is runtime.image_manager
    assert runtime.exec(sandbox_id, "true") == ("fake", sandbox_id, "true")
    # Sandboxes this runtime doesn't know go to the default backend.
    assert runtime.get_backend("ray-sandbox-unknown") is runtime.backend
    runtime.delete(sandbox_id)
    assert sandbox_id not in backend.sandboxes
    assert runtime.get_backend(sandbox_id) is runtime.backend

    # A checkpoint names the backend that restores it.
    (tmp_path / "state").mkdir()
    (tmp_path / "manifest.json").write_text(json.dumps({"backend": "cloud-hypervisor"}))
    restored = runtime.restore(str(tmp_path))
    assert restored == "fake-restored"
    assert runtime.get_backend(restored) is backend


def _alive(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_system_container_kill_script_kills_the_whole_command(tmp_path):
    """The kill script, run here instead of in the guest, kills a command's
    marked processes and their descendants, a setsid child and one that
    cleared its environment included, and nothing else."""
    import subprocess

    from ray.experimental.sandbox.backend.vm import system_container

    marker = f"{system_container.EXEC_ID_ENV}=test-{os.getpid()}"
    pids = tmp_path / "pids"
    command = (
        f"setsid sleep 1001 & echo $! >> {pids}; "
        f"env -i sleep 1002 & echo $! >> {pids}; "
        f"sh -c 'sleep 1003 & echo $! >> {pids}; wait' & "
        f"echo $$ >> {pids}; wait"
    )
    env = {**os.environ, system_container.EXEC_ID_ENV: marker.split("=", 1)[1]}
    proc = subprocess.Popen(["sh", "-c", command], env=env)
    bystander = subprocess.Popen(["sleep", "1004"])
    try:
        deadline = time.monotonic() + 10
        while len(pids.read_text().split() if pids.exists() else []) < 4:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        targets = [int(p) for p in pids.read_text().split()]
        assert all(_alive(p) for p in targets)
        subprocess.run(
            ["bash", "-c", system_container.KILL_SCRIPT, "ray-kill", marker, "5"],
            check=True,
            timeout=60,
        )
        proc.wait(timeout=10)
        deadline = time.monotonic() + 10
        while any(_alive(p) for p in targets) and time.monotonic() < deadline:
            time.sleep(0.05)
        assert not [p for p in targets if _alive(p)]
        assert bystander.poll() is None
    finally:
        bystander.kill()
        proc.kill()
        for pid in pids.read_text().split() if pids.exists() else []:
            try:
                os.kill(int(pid), 9)
            except OSError:
                pass


def test_system_container_spec_is_the_guest_root_read_only():
    from ray.experimental.sandbox.backend.vm import system_container

    spec = system_container.spec()
    assert spec["root"] == {"path": "/", "readonly": True}
    assert spec["process"]["args"] == ["/usr/bin/sleep", "infinity"]
    assert spec["process"]["capabilities"]["bounding"] == [
        "CAP_KILL",
        "CAP_SYS_PTRACE",
        "CAP_DAC_READ_SEARCH",
    ]
    # Nothing in it comes from the sandbox's image or reaches its files.
    assert all(m["type"] != "bind" for m in spec["mounts"])


# --- What the gVisor backend's mocked tests check, on this backend --------------


class _RecordingImageManager:
    def __init__(self, image_dir="/images/busybox"):
        self.image_dir = image_dir
        self.released = []

    def pull_image(self, *args, **kwargs):
        raise RuntimeError("pull failed")

    def release_image(self, image, instance_id):
        self.released.append((image, instance_id))


class _FakeAPI:
    """A VM's API whose snapshot call times out, and whose next call answers
    once ``done`` is set, as Cloud Hypervisor answers once a snapshot it
    timed out on is written."""

    def __init__(self, snapshot_error=None, resume_error=None, done=None):
        self.calls = []
        self.snapshot_error = snapshot_error
        self.resume_error = resume_error
        self.done = done

    def pause(self, timeout=10.0):
        self.calls.append("pause")

    def snapshot(self, directory, timeout=30.0):
        self.calls.append("snapshot")
        for name in ("config.json", "state.json", "memory-ranges"):
            with open(os.path.join(directory, name), "w") as f:
                f.write("{}")
        if self.snapshot_error is not None:
            raise self.snapshot_error

    def info(self, timeout=10.0):
        self.calls.append("info")
        if self.done is not None and not self.done.wait(timeout):
            raise TimeoutError("timed out")
        return {}

    def resume(self, timeout=10.0):
        self.calls.append("resume")
        if self.resume_error is not None:
            raise self.resume_error


def _checkpointable(tmp_path, monkeypatch, api):
    """A backend with one fake running sandbox, whose VM is ``api``."""
    from ray.experimental.sandbox.backend import cloud_hypervisor as chv

    backend = CloudHypervisorSandboxBackend(image_manager=_RecordingImageManager())
    share = tmp_path / "share"
    (share / "files").mkdir(parents=True)

    class _Rootfs:
        def __init__(self):
            self.share = str(share)

        def export_upper(self, out, timeout):
            out.write(b"")

    sid = "ray-sandbox-0000000000aa"
    meta = {
        "config": SandboxConfig(image="busybox:latest", backend="cloud-hypervisor"),
        "root_dir": str(tmp_path / "bundle"),
        "status": SandboxStatus.RUNNING,
        "rootfs": _Rootfs(),
        "image_dir": str(tmp_path / "image"),
        "assets": None,
        "cwd": "/",
    }
    backend._sandbox_metadata[sid] = meta
    monkeypatch.setattr(backend, "_get_metadata_or_raise", lambda s: meta)
    monkeypatch.setattr(chv, "CloudHypervisorAPI", lambda path: api)
    monkeypatch.setattr(chv, "erofs_superblock_fingerprint", lambda path: "fp")
    monkeypatch.setattr(chv.snapshot, "asset_fingerprint", lambda assets: {})
    monkeypatch.setattr(chv, "get_current_node_id", lambda: "node")
    gone = []
    monkeypatch.setattr(backend, "_mark_gone", gone.append)
    return backend, sid, gone


def test_checkpoint_timeout_waits_for_the_save_to_finish(tmp_path, monkeypatch):
    """A snapshot call that times out leaves the save going: it gets as long
    again, and a save done by then makes the checkpoint, as on gVisor."""
    done = threading.Event()
    done.set()
    api = _FakeAPI(snapshot_error=TimeoutError("timed out"), done=done)
    backend, sid, gone = _checkpointable(tmp_path, monkeypatch, api)
    path = str(tmp_path / "late")
    backend.checkpoint_sandbox(sid, checkpoint_path=path, timeout_seconds=1)
    assert os.path.isfile(os.path.join(path, "manifest.json"))
    assert api.calls == ["pause", "snapshot", "info", "resume"]
    assert not gone


def test_checkpoint_timeout_keeps_a_save_in_progress(tmp_path, monkeypatch):
    """A save still going after twice the timeout can't be cancelled: its
    staging directory is left in place, the VM isn't resumed under it, and
    the sandbox stops once the save is written, as on gVisor."""
    from ray.experimental.sandbox.exceptions import SandboxTimeoutError

    done = threading.Event()
    api = _FakeAPI(snapshot_error=TimeoutError("timed out"), done=done)
    backend, sid, gone = _checkpointable(tmp_path, monkeypatch, api)
    with pytest.raises(SandboxTimeoutError, match="left in place"):
        backend.checkpoint_sandbox(
            sid, checkpoint_path=str(tmp_path / "slow"), timeout_seconds=0.1
        )
    staging = [d for d in os.listdir(tmp_path) if d.startswith("slow.tmp.")]
    assert len(staging) == 1
    assert not os.path.exists(tmp_path / "slow")
    assert "resume" not in api.calls
    assert not gone
    done.set()
    deadline = time.monotonic() + 10
    while not gone:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    assert gone == [sid]


def test_failed_checkpoint_keeps_the_earlier_one(tmp_path, monkeypatch):
    from ray.experimental.sandbox.backend.vm.chv_api import CloudHypervisorAPIError
    from ray.experimental.sandbox.exceptions import SandboxError

    api = _FakeAPI(snapshot_error=CloudHypervisorAPIError("vm.snapshot", 500, "no"))
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, api)
    earlier = tmp_path / "ckpt"
    (earlier / "state").mkdir(parents=True)
    (earlier / "manifest.json").write_text('{"earlier": true}')
    (earlier / "state" / "memory-ranges").write_text("earlier")
    with pytest.raises(SandboxError, match="Failed to checkpoint"):
        backend.checkpoint_sandbox(sid, checkpoint_path=str(earlier))
    assert json.loads((earlier / "manifest.json").read_text()) == {"earlier": True}
    assert (earlier / "state" / "memory-ranges").read_text() == "earlier"
    # Nor does the failed one leave its staging directory.
    assert not [d for d in os.listdir(tmp_path) if d.startswith("ckpt.tmp.")]
    assert api.calls[-1] == "resume"


def test_failed_resume_reports_a_stopped_sandbox(tmp_path, monkeypatch):
    from ray.experimental.sandbox.backend.vm.chv_api import CloudHypervisorAPIError
    from ray.experimental.sandbox.exceptions import SandboxError

    api = _FakeAPI(
        snapshot_error=CloudHypervisorAPIError("vm.snapshot", 500, "no"),
        resume_error=CloudHypervisorAPIError("vm.resume", 500, "no"),
    )
    backend, sid, gone = _checkpointable(tmp_path, monkeypatch, api)
    with pytest.raises(SandboxError, match="has stopped"):
        backend.checkpoint_sandbox(sid, checkpoint_path=str(tmp_path / "ckpt"))
    assert gone == [sid]


@pytest.fixture
def vm_bundles(tmp_path, monkeypatch):
    """Point the backend at an empty bundle directory, with no background
    reclaim, so only the test reclaims there."""
    from ray.experimental.sandbox.backend import cloud_hypervisor as chv

    bundles = tmp_path / "vm"
    bundles.mkdir()
    monkeypatch.setattr(chv, "_VM_DIR", str(bundles))
    monkeypatch.setattr(
        CloudHypervisorSandboxBackend,
        "_maybe_reclaim_unowned_bundles",
        lambda self: None,
    )
    return bundles


def _bundle(bundles, name, image=None, vmm=None):
    """A bundle, with an owner file held open when ``image`` is given, which
    records ``vmm`` as its launch process."""
    from ray.experimental.sandbox.backend import cloud_hypervisor as chv

    root = bundles / name
    (root / "share" / "rootfs").mkdir(parents=True)
    (root / "vmm.log").write_text("log")
    if image is None:
        return None
    owner = chv._own_bundle(
        SandboxConfig(image=image, backend="cloud-hypervisor"), str(root), []
    )
    if vmm is not None:
        chv._record_vmm(owner, vmm)
    return owner


def test_reclaim_takes_only_bundles_whose_owner_is_gone(vm_bundles, monkeypatch):
    """A bundle whose owner file nobody holds loses its VM, its files and its
    image pin. A live owner's bundle, one still being created, and anything
    not named like a bundle stay. Only the launch process the owner started
    is killed, never a process that reuses its pid."""
    images = _RecordingImageManager()
    backend = CloudHypervisorSandboxBackend(image_manager=images)
    vm = subprocess.Popen(["sleep", "60"])
    killed = []
    real_kill = os.kill
    monkeypatch.setattr(
        os, "kill", lambda pid, sig: (killed.append(pid), real_kill(pid, sig))
    )
    try:
        live = _bundle(vm_bundles, "ray-sandbox-00000000000a", "busybox:latest")
        _bundle(
            vm_bundles, "ray-sandbox-00000000000b", "python:3.12-slim", vm.pid
        ).close()
        reused = _bundle(
            vm_bundles, "ray-sandbox-00000000000d", "busybox:latest", os.getpid()
        )
        reused.seek(0)
        record = json.load(reused)
        record["vmm_start"] = "1"  # Not this process's start time.
        reused.seek(0)
        reused.truncate()
        json.dump(record, reused)
        reused.close()
        _bundle(vm_bundles, "ray-sandbox-00000000000c")  # Being created.
        _bundle(vm_bundles, "ray-sandbox-other", "busybox:latest").close()
        try:
            assert sorted(backend._reclaim_unowned_bundles()) == [
                "ray-sandbox-00000000000b",
                "ray-sandbox-00000000000d",
            ]
            assert sorted(os.listdir(vm_bundles)) == [
                "ray-sandbox-00000000000a",
                "ray-sandbox-00000000000c",
                "ray-sandbox-other",
            ]
        finally:
            live.close()
        assert killed == [vm.pid]
        assert vm.wait(10) == -9
        assert sorted(images.released) == [
            ("busybox:latest", "ray-sandbox-00000000000d"),
            ("python:3.12-slim", "ray-sandbox-00000000000b"),
        ]
        # The owner of the first bundle closed its file, so it goes next.
        assert backend._reclaim_unowned_bundles() == ["ray-sandbox-00000000000a"]
    finally:
        vm.kill()
        vm.wait()


def test_reclaim_deletes_the_owner_file_last(vm_bundles, monkeypatch):
    """A reclaim pass can be cut short, say with the process that runs it.
    Everything but the owner file goes first, so a later pass still finds
    the bundle and finishes."""
    images = _RecordingImageManager()
    backend = CloudHypervisorSandboxBackend(image_manager=images)
    root = vm_bundles / "ray-sandbox-00000000000e"
    _bundle(vm_bundles, root.name, "busybox:latest").close()
    rmtree = shutil.rmtree

    def cut_short(path, *args, **kwargs):
        if os.path.abspath(path) == str(root):
            raise RuntimeError("the pass was cut short")
        rmtree(path, *args, **kwargs)

    monkeypatch.setattr(shutil, "rmtree", cut_short)
    assert backend._reclaim_unowned_bundles() == []
    assert os.listdir(root) == [".owner"]

    monkeypatch.setattr(shutil, "rmtree", rmtree)
    assert backend._reclaim_unowned_bundles() == [root.name]
    assert not root.exists()
    assert ("busybox:latest", root.name) in images.released


@pytest.mark.parametrize("failure", ["pull", "owner file", "vm"])
def test_failed_create_leaves_no_bundle(vm_bundles, monkeypatch, failure):
    """A create that fails before its sandbox starts deletes its bundle, even
    one without an owner file for a reclaim to find, and releases its image."""
    from ray.experimental.sandbox.backend import cloud_hypervisor as chv
    from ray.experimental.sandbox.exceptions import SandboxCreationError

    images = _RecordingImageManager()
    backend = CloudHypervisorSandboxBackend(image_manager=images)
    monkeypatch.setattr(chv, "find_assets", lambda: None)
    monkeypatch.setattr(chv, "check_kvm", lambda: None)
    if failure == "owner file":

        def no_space(*args):
            raise OSError(28, "No space left on device")

        monkeypatch.setattr(chv, "_own_bundle", no_space)
    elif failure == "vm":
        monkeypatch.setattr(images, "pull_image", lambda *a, **k: str(vm_bundles))
        monkeypatch.setattr(images, "get_workdir", lambda image: None, raising=False)
        monkeypatch.setattr(backend, "_container_spec", lambda *a: {"mounts": []})

        class _Rootfs:
            def __init__(self, *args):
                raise RuntimeError("the VM couldn't start")

        monkeypatch.setattr(chv, "_SharedRootfs", _Rootfs)
    with pytest.raises(SandboxCreationError):
        backend.create_sandbox(
            SandboxConfig(image="busybox:latest", backend="cloud-hypervisor")
        )
    assert os.listdir(vm_bundles) == []
    assert [image for image, _ in images.released] == ["busybox:latest"]


def test_reclaim_runs_in_the_background(monkeypatch):
    """A create starts a reclaim pass without waiting for it, at most once a
    minute per process."""
    from ray.experimental.sandbox.backend import cloud_hypervisor as chv

    started, release = threading.Event(), threading.Event()
    passes = []

    def slow_reclaim(self):
        passes.append(self)
        started.set()
        release.wait(10)
        return []

    monkeypatch.setattr(
        CloudHypervisorSandboxBackend, "_reclaim_unowned_bundles", slow_reclaim
    )
    monkeypatch.setattr(chv, "_last_reclaim", float("-inf"))
    backend = CloudHypervisorSandboxBackend(image_manager=_RecordingImageManager())
    start = time.monotonic()
    backend._maybe_reclaim_unowned_bundles()
    backend._maybe_reclaim_unowned_bundles()
    try:
        assert time.monotonic() - start < 1
        assert started.wait(5)
        assert len(passes) == 1
    finally:
        release.set()


def test_restore_handles_the_removed_readonly_option(tmp_path):
    """As on gVisor: readonly=True fails, readonly=False warns and the restore
    goes on, and a checkpoint of a readonly=True sandbox is refused."""
    from ray.experimental.sandbox.backend.checkpoint_utils import create_manifest
    from ray.experimental.sandbox.exceptions import SandboxError
    from ray.util.annotations import RayDeprecationWarning

    backend = CloudHypervisorSandboxBackend(image_manager=_RecordingImageManager())
    missing = str(tmp_path / "no_such_checkpoint")
    with pytest.raises(ValueError, match="readonly=True is no longer"):
        backend.restore_sandbox(missing, readonly=True)
    with pytest.warns(RayDeprecationWarning, match="'readonly' option"):
        with pytest.raises(SandboxError, match="does not exist"):
            backend.restore_sandbox(missing, readonly=False)

    checkpoint = tmp_path / "ckpt"
    (checkpoint / "state").mkdir(parents=True)
    config = SandboxConfig(image="busybox:latest", backend="cloud-hypervisor")
    manifest = create_manifest("ray-sandbox-000000000000", config, "/", False)
    manifest["config"]["readonly"] = True
    manifest["vm"] = {"memory_file": "memory-ranges", "paused": False}
    (checkpoint / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(SandboxError, match="created with readonly=True"):
        backend.restore_sandbox(str(checkpoint))


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
