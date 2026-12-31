"""Unit tests for the Cloud Hypervisor backend that need no KVM or VM."""

import fcntl
import functools
import json
import os
import pathlib
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import types

import pytest

from ray.experimental.sandbox.backend import registry
from ray.experimental.sandbox.backend.base import BaseSandboxBackend, SandboxStatus
from ray.experimental.sandbox.backend.cloud_hypervisor import (
    CloudHypervisorSandboxBackend,
)
from ray.experimental.sandbox.backend.features import ALL_FEATURES
from ray.experimental.sandbox.backend.gvisor import GVisorSandboxBackend
from ray.experimental.sandbox.backend.vm import (
    cloud_hypervisor_vmm,
    kata_agent,
    launch,
    network,
    vmm,
    vsock,
)
from ray.experimental.sandbox.backend.vm._proto import kata_agent_pb2, ttrpc_pb2
from ray.experimental.sandbox.backend.vm.agent import (
    STDERR,
    STDOUT,
    merged_env,
)
from ray.experimental.sandbox.backend.vm.assets import VmAssets
from ray.experimental.sandbox.backend.vm.rootfs import RootfsLayout
from ray.experimental.sandbox.backend.vm.ttrpc import (
    MAX_MESSAGE_BYTES,
    TtrpcClient,
    TtrpcConnectionError,
    TtrpcError,
)
from ray.experimental.sandbox.config import SandboxConfig
from ray.experimental.sandbox.exceptions import SandboxFileTooLargeError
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
    # Client stream IDs are odd, and not reused until they wrap past 32 bits.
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


@pytest.mark.parametrize(
    "method, message, refused",
    [
        # Kata 4.4's answers to a container already as asked.
        (
            "pause_container",
            "failed to pause container: current status is: Paused",
            False,
        ),
        ("resume_container", "container status is: Running, not paused", False),
        ("pause_container", "container not found", True),
        ("resume_container", "container not found", True),
    ],
)
def test_agent_pause_and_resume_leave_a_container_as_asked(method, message, refused):
    """Freezing a frozen container, or thawing a running one, is no error, so
    a call retried after one that timed out, which may have taken effect
    late, succeeds; any other refusal still raises."""
    seen = []

    def handler(server, stream_id, request):
        seen.append(request.timeout_nano)
        server.send(
            stream_id,
            ttrpc_pb2.Response(status=ttrpc_pb2.Status(code=13, message=message)),
        )

    client, _ = _client(handler)
    agent = kata_agent.KataAgentClient(client)
    if refused:
        with pytest.raises(TtrpcError, match="not found"):
            getattr(agent, method)("sandbox", timeout=7)
    else:
        getattr(agent, method)("sandbox", timeout=7)
    assert seen == [7_000_000_000]
    client.close()


@pytest.mark.parametrize("code, ends", [(5, True), (13, False)])
def test_agent_read_ends_only_when_the_process_is_gone(code, ends):
    """kata-agent answers a read of a reaped process NOT_FOUND
    ("InvalidExecId"), the stream's end; another error isn't one, so it
    doesn't cut a command's output short."""

    def handler(server, stream_id, request):
        server.send(
            stream_id,
            ttrpc_pb2.Response(status=ttrpc_pb2.Status(code=code, message="x")),
        )

    client, _ = _client(handler)
    agent = kata_agent.KataAgentClient(client)
    if ends:
        assert agent.read("c", "e", "stdout") == b""
    else:
        with pytest.raises(TtrpcError):
            agent.read("c", "e", "stdout")
    agent.close()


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


def _echo(server, stream_id, request):
    server.send(
        stream_id,
        ttrpc_pb2.Response(
            payload=ttrpc_pb2.KeyValue(value=request.method).SerializeToString()
        ),
    )


def test_ttrpc_stream_ids_start_over_past_32_bits():
    """A connection that lives for billions of calls runs out of 32-bit
    stream IDs. They start over at 1, past any call still waiting."""
    from ray.experimental.sandbox.backend.vm import ttrpc

    gate = threading.Event()
    seen = []

    def handler(server, stream_id, request):
        seen.append(stream_id)
        if request.method == "Slow":
            gate.wait(5)
        _echo(server, stream_id, request)

    client, _ = _client(handler)
    slow = threading.Thread(
        target=client.call,
        args=("s", "Slow", ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue),
        kwargs={"timeout": 5},
    )
    slow.start()
    deadline = time.monotonic() + 5
    while seen != [1]:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    client._next_stream_id = ttrpc._MAX_STREAM_ID - 2
    for method in ("A", "B", "C"):
        response = client.call(
            "s", method, ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue, timeout=5
        )
        assert response.value == method
    gate.set()
    slow.join(5)
    # Stream 1 was still Slow's when the IDs started over.
    assert seen == [1, ttrpc._MAX_STREAM_ID - 2, ttrpc._MAX_STREAM_ID, 3]
    client.close()


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_ttrpc_reader_failure_fails_waiting_calls():
    """Whatever ends the reader fails the calls waiting on it, even ones
    without a timeout, which would otherwise wait for good."""
    client, _ = _client(_echo)
    receive = client._recv_exactly

    def broken_payload(size):
        if size == _HEADER.size:
            return receive(size)
        raise RuntimeError("reader broke")

    client._recv_exactly = broken_payload
    errors = []

    def call():
        try:
            client.call("s", "M", ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue)
        except BaseException as err:
            errors.append(err)

    # A daemon, so a call left waiting fails the test rather than hanging it.
    caller = threading.Thread(target=call, daemon=True)
    caller.start()
    caller.join(5)
    assert not caller.is_alive()
    assert len(errors) == 1 and isinstance(errors[0], TtrpcConnectionError)
    assert client.closed


def test_ttrpc_call_timeout_leaves_the_connection_up():
    """A guest too busy to answer one call in time, such as a kill's signal
    in a fork bomb, times out that call alone: the sandbox's connection,
    and the calls after it, go on."""

    def handler(server, stream_id, request):
        if request.method != "Hang":
            _echo(server, stream_id, request)

    client, _ = _client(handler)
    with pytest.raises(TimeoutError):
        client.call("s", "Hang", ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue, timeout=0.2)
    assert not client.closed
    assert (
        client.call("s", "Next", ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue, timeout=5)
    ).value == "Next"
    client.close()


def _wait_until(predicate, seconds=5.0):
    deadline = time.monotonic() + seconds
    while not predicate():
        assert time.monotonic() < deadline, "timed out waiting"
        time.sleep(0.01)


def test_ttrpc_call_waiting_to_send_times_out_and_the_connection_lives():
    """A guest that stops reading, such as a paused VM, holds up a big
    request; another call's timeout still holds, and the connection goes
    on once the guest reads again."""
    left, right = socket.socketpair()
    client = TtrpcClient(left)
    big = ttrpc_pb2.KeyValue(value="x" * (3 << 20))
    sender = threading.Thread(
        target=client.call, args=("s", "Big", big, ttrpc_pb2.KeyValue), daemon=True
    )
    sender.start()
    _wait_until(client._send_lock.locked)
    started = time.monotonic()
    with pytest.raises(TimeoutError):
        client.call("s", "Small", ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue, timeout=0.3)
    assert time.monotonic() - started < 2
    assert not client.closed
    _FakeServer(right, _echo)
    sender.join(5)
    assert not sender.is_alive()
    assert (
        client.call("s", "After", ttrpc_pb2.KeyValue(), ttrpc_pb2.KeyValue, timeout=5)
    ).value == "After"
    client.close()


def test_ttrpc_request_cut_short_by_its_timeout_breaks_the_connection():
    """Part of a frame leaves the stream unreadable, so a request the guest
    stopped reading partway through ends the connection."""
    left, right = socket.socketpair()
    client = TtrpcClient(left)
    big = ttrpc_pb2.KeyValue(value="x" * (3 << 20))
    with pytest.raises(TtrpcConnectionError, match="part of the request"):
        client.call("s", "Big", big, ttrpc_pb2.KeyValue, timeout=0.3)
    assert client.closed
    right.close()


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
            "path=/k/guest.img,readonly=on,image_type=raw,"
            "_disable_io_uring=on,_disable_aio=on,id=guestos",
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
    argv = cloud_hypervisor_vmm.build_command(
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
        "--balloon",
        "size=0,free_page_reporting=on",
    ]
    # The guest stops, rather than running on, when it runs out of memory.
    assert "sysctl.vm.panic_on_oom=1" in launch.kernel_cmdline()
    # A command's output comes back in 1 MiB reads.
    assert "agent.container_pipe_size=1048576" in launch.kernel_cmdline()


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
    assert registry.resolve_backend_factory("gvisor") is GVisorSandboxBackend
    assert (
        registry.resolve_backend_factory("cloud-hypervisor")
        is CloudHypervisorSandboxBackend
    )
    assert "cloud-hypervisor" in registry.BACKEND_NAMES
    with pytest.raises(ValueError, match="Unknown sandbox backend"):
        registry.resolve_backend_factory("firecracker")
    assert GVisorSandboxBackend.supported_features == ALL_FEATURES
    # A backend that declares no features, such as one loaded by import path,
    # has none refused when its configs are built.
    assert BaseSandboxBackend.supported_features == ALL_FEATURES


@pytest.mark.parametrize(
    "kwargs,match",
    [
        ({"network": "host"}, "can't share the node's network"),
        ({"disk": "1Gi"}, "no size cap"),
        ({"gpu_ids": ["0"]}, "GPUs"),
        # Before the image pull, as every refusal here is.
        ({"memory": "128Mi"}, "at least 256 MiB"),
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
    argv = cloud_hypervisor_vmm.build_command(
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
        public_network=True,
        virtiofsd=["unshare", "--user", "virtiofsd"],
        virtiofsd_socket="/b/virtiofs.sock",
    )
    assert argv[:2] == ["bash", "-c"]
    script = argv[2]
    subprocess.run(["bash", "-n", "-c", script], check=True)
    order = [
        "trap 'kill -KILL ${NSPID:-$HOLDER} $SLIRP 2>/dev/null",
        "setpriv --pdeathsig KILL -- unshare --user virtiofsd & VIRTIOFSD=$!",
        # Set up while virtiofsd starts, which is waited for after it.
        "unshare --user --map-root-user --net --fork --kill-child",
        "slirp4netns --configure",
        f"ip tuntap add {network.TAP} mode tap",
        f"ip link set {network.TAP} address {network.GATEWAY_MAC}",
        f"ip link set {network.TAP} mtu {network.MTU} up",
        "nft -f /b/egress.nft",
        "[ -S /b/virtiofs.sock ]",
        "nsenter --preserve-credentials -U -n -t $NSPID -- setpriv --pdeathsig "
        "KILL -- setsid --fork --wait /k/cloud-hypervisor",
    ]
    positions = [script.index(part) for part in order]
    assert positions == sorted(positions)
    assert script.endswith("wait $!")
    # virtiofsd gets a moment to exit by itself before it's killed.
    trap = script[: script.index("' EXIT")]
    assert trap.index("kill -0 $VIRTIOFSD") < trap.index("kill -KILL $VIRTIOFSD")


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
    # Only replies skip the rules: every packet the VM sends meets them, so a
    # narrowed list stalls a connection opened under the one before.
    assert 'iifname "tap0" ct state established,related accept' in forward
    assert "        ct state established" not in forward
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
            # As runc writes a bind, which an OCI spec transform may add.
            {
                "destination": "/one",
                "type": "none",
                "source": str(single),
                "options": ["rbind"],
            },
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
    # virtiofsd holds a file open per inode the guest caches.
    assert script.startswith('ulimit -n "$(ulimit -Hn)" 2>/dev/null || : && ')
    # Every bind, then the read-only ones sealed, every mount under them too.
    assert (
        f"mount --rbind {data} {share}/m0 && mount --rbind {single} {share}/m1 && "
        f"{sys.executable} -I -S {virtiofs._READONLY_SEAL} {share}/m0 && exec"
    ) in script
    serve = argv[4:]
    assert serve[0] == "/k/virtiofsd"
    for flag in (
        f"--shared-dir={share}",
        "--sandbox=namespace",
        "--migration-mode=find-paths",
        "--thread-pool-size=0",
        "--xattr",
        # Files added under a host path must appear in the sandbox.
        "--cache=auto",
    ):
        assert flag in serve
    # With none, only the guest changes the share, so it can cache for good.
    alone = virtiofs.serve_command("/k/virtiofsd", share, "/b/fs.sock", [])
    assert "--cache=always" in alone and "--cache=auto" not in alone
    # The root filesystem is writable.
    assert "--readonly" not in serve
    with pytest.raises(FileNotFoundError):
        virtiofs.prepare_share(
            str(bundle),
            [virtiofs.HostMount(index=0, source="/nowhere", name="m9", readonly=True)],
        )


def _statvfs_result(f_flag):
    return os.statvfs_result((4096,) * 8 + (f_flag, 255))


def test_readonly_seal_remounts_every_mount_and_fails_closed():
    """Every mount at or under a read-only bind is remounted read-only with
    the flags it has, and one that stays writable is reported."""
    from ray.experimental.sandbox.backend.vm import readonly_seal

    mountinfo = "\n".join(
        [
            "20 1 8:1 / / rw,relatime - ext4 /dev/sda1 rw",
            "30 20 8:1 /data /b/share/m0 rw,nosuid,nodev,relatime - ext4 /dev/sda1 rw",
            "31 30 0:40 / /b/share/m0/sub\\040dir rw,noatime - tmpfs t rw",
            "32 30 0:41 / /b/share/m0/hidden rw - tmpfs t rw",
            "33 20 0:42 / /b/share/m00 rw - tmpfs t rw",
        ]
    )
    assert readonly_seal.mount_points("/b/share/m0", mountinfo) == [
        "/b/share/m0",
        "/b/share/m0/sub dir",
        "/b/share/m0/hidden",
    ]

    flags = {
        "/b/share/m0": os.ST_NOSUID | os.ST_NODEV | os.ST_RELATIME,
        "/b/share/m0/sub dir": os.ST_NOATIME,
    }
    remounts = []

    def statvfs(path):
        if path not in flags:
            raise FileNotFoundError(path)  # Hidden under another mount.
        return _statvfs_result(flags[path])

    def remount(path, mount_flags):
        remounts.append((path, mount_flags))
        flags[path] |= os.ST_RDONLY

    assert readonly_seal.seal(["/b/share/m0"], mountinfo, statvfs, remount) == []
    base = 32 | 4096 | 1  # MS_REMOUNT | MS_BIND | MS_RDONLY
    assert remounts == [
        ("/b/share/m0", base | 2 | 4 | (1 << 21)),  # nosuid, nodev, relatime
        ("/b/share/m0/sub dir", base | 1024),  # noatime
    ]
    # A mount with neither noatime nor relatime keeps strictatime.
    assert readonly_seal.remount_flags(0) == base | (1 << 24)

    # A remount that fails leaves the mount writable, which is an error.
    flags = {"/b/share/m0": 0, "/b/share/m0/sub dir": 0}
    assert readonly_seal.seal(
        ["/b/share/m0"], mountinfo, statvfs, lambda path, _: "EPERM"
    ) == [("/b/share/m0", "EPERM"), ("/b/share/m0/sub dir", "EPERM")]


def test_readonly_bind_is_read_only_below_its_top(tmp_path):
    """Run the share's binds in a user and mount namespace, as virtiofsd's
    are, over a host directory with mounts under it: none of them is
    writable through the read-only bind, a writable bind stays writable,
    and a mount hidden under another doesn't fail the start."""
    from ray.experimental.sandbox.backend.vm import virtiofs

    if (
        subprocess.run(
            ["unshare", "--user", "--map-root-user", "--mount", "true"],
            capture_output=True,
        ).returncode
        != 0
    ):
        pytest.skip("unprivileged user and mount namespaces aren't available")
    source = tmp_path / "data"
    (source / "sub").mkdir(parents=True)
    (source / "covered" / "hidden").mkdir(parents=True)
    writable = tmp_path / "writable"
    writable.mkdir()
    share = tmp_path / "share"
    mounts = [
        virtiofs.HostMount(index=0, source=str(source), name="m0", readonly=True),
        virtiofs.HostMount(index=1, source=str(writable), name="m1", readonly=False),
    ]
    for mount in mounts:
        (share / mount.name).mkdir(parents=True)
    argv = virtiofs.serve_command("virtiofsd", str(share), "/unused", mounts)
    # In place of virtiofsd: try to write under each bind.
    probe = (
        "for path in m0/top m0/sub/new m0/covered/new m1/new; do "
        'touch "$0/$path" 2>/dev/null && echo "$path writable" '
        '|| echo "$path read-only"; done'
    )
    script = (
        # Mounts under the host directory, made before the binds: a tmpfs,
        # and one hidden under another mounted over its parent.
        'mount -t tmpfs t "$0/sub" && mount -t tmpfs t "$0/covered/hidden" && '
        'mount -t tmpfs t "$0/covered" && exec "$@"'
    )
    result = subprocess.run(
        [
            "unshare",
            "--user",
            "--map-root-user",
            "--mount",
            "sh",
            "-c",
            script,
            str(source),
            *argv[:4],
            "sh",
            "-c",
            probe,
            str(share),
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.split("\n")[:-1] == [
        "m0/top read-only",
        "m0/sub/new read-only",
        "m0/covered/new read-only",
        "m1/new writable",
    ]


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
    # A commit's tar becomes image layers, which keep no sparse headers.
    assert "--sparse" not in create
    assert "--sparse" in virtiofs.tar_upper_command("/b/upper", sparse=True)


@pytest.mark.skipif(shutil.which("tar") is None, reason="needs tar")
def test_checkpoint_tar_keeps_a_sparse_files_holes(tmp_path):
    """A sandbox's sparse file, such as a disk image it made, goes into a
    checkpoint, which the VM is paused for, as its data alone, and comes
    back sparse."""
    from ray.experimental.sandbox.backend.vm import virtiofs

    upper, restored = tmp_path / "upper", tmp_path / "restored"
    upper.mkdir()
    restored.mkdir()
    with open(upper / "disk.img", "wb") as f:
        f.write(b"head")
        f.seek(256 << 20)
        f.write(b"tail")
    archive = tmp_path / "upper.tar"
    with open(archive, "wb") as out:
        subprocess.run(
            virtiofs.tar_upper_command(str(upper), sparse=True), stdout=out, check=True
        )
    assert archive.stat().st_size < 1 << 20
    subprocess.run(
        virtiofs.untar_upper_command(str(restored), str(archive)), check=True
    )
    disk = restored / "disk.img"
    assert disk.stat().st_size == (256 << 20) + 4
    assert disk.stat().st_blocks * 512 < 1 << 20
    with open(disk, "rb") as f:
        assert f.read(4) == b"head"
        f.seek(256 << 20)
        assert f.read() == b"tail"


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


@pytest.mark.parametrize("disks", ["missing", None])
def test_snapshot_of_a_vm_without_disks_stages_for_a_restore(tmp_path, disks):
    """A VM booted from an initrd has no disks, which Cloud Hypervisor's
    snapshot leaves out, or writes as null. Its initrd is the node's, as its
    kernel is, which a node without one can't restore."""
    from ray.experimental.sandbox.backend.vm import snapshot

    state_dir = str(tmp_path / "state")
    _fake_snapshot(state_dir, b"ram")
    config_path = os.path.join(state_dir, "config.json")
    with open(config_path) as f:
        config = json.load(f)
    if disks == "missing":
        del config["disks"]
    else:
        config["disks"] = disks
    config["payload"]["initramfs"] = "/old/initrd.img"
    with open(config_path, "w") as f:
        json.dump(config, f)
    staged_with = functools.partial(
        snapshot.stage_restore,
        state_dir,
        snapshot.MEMORY,
        disks={},
        serial="/new/serial.fifo",
        vsock="/new/vsock.sock",
        fs_socket="/new/virtiofs.sock",
        kernel="/k/vmlinux",
    )
    target = str(tmp_path / "snapshot")
    staged_with(target, initramfs="/k/initrd.img")
    with open(os.path.join(target, "config.json")) as f:
        staged = json.load(f)
    assert not staged.get("disks")
    assert staged["vsock"]["socket"] == "/new/vsock.sock"
    assert staged["payload"] == {"kernel": "/k/vmlinux", "initramfs": "/k/initrd.img"}
    with pytest.raises(snapshot.SnapshotFormatError, match="initrd"):
        staged_with(str(tmp_path / "other"), initramfs=None)


def test_compressed_memory_restores_sparse(tmp_path):
    from ray.experimental.sandbox.backend.vm import snapshot

    block = 1 << 20
    memory = b"\0" * (3 * block) + b"data" + b"\0" * (block - 4) + b"\0" * block
    state_dir = str(tmp_path / "state")
    _fake_snapshot(state_dir, memory)
    name = snapshot.finish_memory(state_dir, "flate-best-speed")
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


@pytest.mark.parametrize(
    "own_paths", [None, {"maskedPaths": [], "readonlyPaths": ["/x"]}]
)
def test_container_spec_is_adjusted_for_a_linux_guest(tmp_path, own_paths):
    from ray.experimental.sandbox.backend.vm import backend as vmb

    class _Images:
        def prepare_oci_bundle(self, root_dir, **kwargs):
            spec = json.loads(json.dumps(STATIC_DEFAULT_OCI_SPEC))
            spec["annotations"] = {
                "dev.gvisor.spec.rootfs.source": "/x",
                "keep": "1",
            }
            spec["linux"]["resources"] = {"memory": {"limit": 1}}
            spec["linux"].update(own_paths or {})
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
    # The guest's sysctls are out of the container's reach, as with a
    # container engine, unless the spec lists its own paths.
    if own_paths is None:
        assert spec["linux"]["maskedPaths"] == list(vmb._ENGINE_MASKED_PATHS)
        assert spec["linux"]["readonlyPaths"] == list(vmb._ENGINE_READONLY_PATHS)
        assert "/proc/sys" in spec["linux"]["readonlyPaths"]
    else:
        assert spec["linux"]["maskedPaths"] == []
        assert spec["linux"]["readonlyPaths"] == ["/x"]


@pytest.mark.parametrize(
    "caps, expected",
    [
        # `capabilities` writes these three and leaves runsc's inheritable
        # defaults, which a Linux kernel refuses outside the bounding set.
        (
            {
                "bounding": ["CAP_CHOWN", "CAP_KILL"],
                "effective": ["CAP_CHOWN", "CAP_KILL"],
                "permitted": ["CAP_CHOWN", "CAP_KILL"],
                "inheritable": ["CAP_AUDIT_WRITE", "CAP_KILL"],
                "ambient": ["CAP_AUDIT_WRITE", "CAP_KILL", "CAP_CHOWN"],
            },
            {"inheritable": ["CAP_KILL"], "ambient": ["CAP_KILL"]},
        ),
        # No capabilities at all.
        (
            {
                "bounding": [],
                "effective": [],
                "permitted": [],
                "inheritable": ["CAP_KILL"],
            },
            {"inheritable": []},
        ),
    ],
)
def test_container_capabilities_fit_a_linux_guest(caps, expected):
    from ray.experimental.sandbox.backend.vm import backend as vmb

    spec = {"process": {"capabilities": dict(caps)}}
    vmb._fit_capabilities_to_bounding_set(spec)
    fitted = spec["process"]["capabilities"]
    assert {key: fitted[key] for key in expected} == expected
    assert fitted["bounding"] == caps["bounding"]
    # The runtime default, whose sets agree, is left alone.
    default = json.loads(json.dumps(STATIC_DEFAULT_OCI_SPEC))
    vmb._fit_capabilities_to_bounding_set(default)
    assert default == STATIC_DEFAULT_OCI_SPEC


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


def test_a_runtime_runs_one_backend_and_its_configs_name_it(monkeypatch, tmp_path):
    """A runtime runs the backend it was built with. Its sandboxes' configs
    carry that backend's name, which their checkpoints record, and a sandbox
    of another backend needs a runtime of its own."""
    from ray.experimental.sandbox import runtime as runtime_module

    real = runtime_module.resolve_backend_factory

    def resolve(name=None):
        selected = name or os.environ.get("RAY_SANDBOX_BACKEND")
        return _FakeBackend if selected == "cloud-hypervisor" else real(name)

    monkeypatch.setattr(runtime_module, "resolve_backend_factory", resolve)
    runtime = runtime_module.SandboxRuntime(backend="cloud-hypervisor")
    assert isinstance(runtime.backend, _FakeBackend)
    sandbox_id = runtime.create("img")
    assert runtime.backend.sandboxes[sandbox_id].backend == "cloud-hypervisor"
    assert runtime.exec(sandbox_id, "true") == ("fake", sandbox_id, "true")
    with pytest.raises(ValueError, match=r"SandboxRuntime\(backend='gvisor'\)"):
        runtime.create("img", backend="gvisor")
    # RAY_SANDBOX_BACKEND picks the backend of a runtime built without one.
    monkeypatch.setenv("RAY_SANDBOX_BACKEND", "cloud-hypervisor")
    assert isinstance(runtime_module.SandboxRuntime().backend, _FakeBackend)
    # A checkpoint names the backend whose runtime restores it.
    (tmp_path / "manifest.json").write_text(json.dumps({"backend": "cloud-hypervisor"}))
    assert runtime_module._checkpoint_format(str(tmp_path)) == "cloud-hypervisor"


def test_commit_on_a_backend_without_an_export_is_refused_up_front():
    """A backend that doesn't export its root filesystem, such as Substrate,
    can't commit, and says so before reading anything of the sandbox."""
    from ray.experimental.sandbox.runtime import SandboxRuntime

    class _NoExport(_FakeBackend):
        def get_config(self, sandbox_id):
            raise AssertionError("commit read the config first")

    runtime = SandboxRuntime(backend=_NoExport())
    with pytest.raises(NotImplementedError, match="does not support commit"):
        runtime.commit("fake-0", "registry.example/repo:tag")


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
    # Its init bounds the inodes the guest caches.
    assert spec["process"]["args"] == [
        "/usr/bin/bash",
        "-c",
        system_container.INIT_SCRIPT,
        "ray-system",
        str(vmm.MAX_GUEST_INODES),
    ]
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
    timed out on is written. A save that works logs its event in
    ``events_path``, as Cloud Hypervisor does; one with ``save_fails``
    doesn't."""

    def __init__(
        self, snapshot_error=None, resume_error=None, done=None, save_fails=False
    ):
        self.calls = []
        self.snapshot_error = snapshot_error
        self.resume_error = resume_error
        self.done = done
        self.save_fails = save_fails
        self.events_path = None

    def pause(self, timeout=10.0):
        self.calls.append("pause")

    def snapshot(self, directory, timeout=30.0):
        self.calls.append("snapshot")
        for name in ("config.json", "state.json", "memory-ranges"):
            with open(os.path.join(directory, name), "w") as f:
                f.write("{}")
        if not self.save_fails and self.events_path is not None:
            with open(self.events_path, "a") as f:
                f.write('{"source": "vm", "event": "snapshotted"}\n')
        if self.snapshot_error is not None:
            raise self.snapshot_error

    def wait_idle(self, timeout=10.0):
        self.calls.append("wait_idle")
        if self.done is not None and not self.done.wait(timeout):
            raise TimeoutError("timed out")
        return {}

    def resume(self, timeout=10.0):
        self.calls.append("resume")
        if self.resume_error is not None:
            raise self.resume_error


def _checkpointable(tmp_path, monkeypatch, api):
    """A backend with one fake running sandbox, whose VM is ``api``."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    backend = CloudHypervisorSandboxBackend(image_manager=_RecordingImageManager())
    share = tmp_path / "share"
    (share / "files").mkdir(parents=True)

    class _Rootfs:
        def __init__(self):
            self.files_dir = str(share / "files")

        save_files = RootfsLayout.save_files
        held_inodes = RootfsLayout.held_inodes

        def export_upper(self, out, timeout, sparse=False):
            out.write(b"")

    sid = "ray-sandbox-0000000000aa"
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    api.events_path = str(bundle / "events.json")
    meta = {
        "config": SandboxConfig(image="busybox:latest", backend="cloud-hypervisor"),
        "root_dir": str(bundle),
        "status": SandboxStatus.RUNNING,
        "rootfs": _Rootfs(),
        "image_dir": str(tmp_path / "image"),
        "assets": None,
        "cwd": "/",
    }
    backend._sandbox_metadata[sid] = meta
    monkeypatch.setattr(backend, "_get_metadata_or_raise", lambda s: meta)
    monkeypatch.setattr(backend.vmm, "control", lambda paths: api)
    monkeypatch.setattr(vmb, "erofs_superblock_fingerprint", lambda path: "fp")
    monkeypatch.setattr(backend.vmm, "fingerprint", lambda assets: {})
    monkeypatch.setattr(vmb, "get_current_node_id", lambda: "node")
    gone = []
    monkeypatch.setattr(backend, "_mark_gone", gone.append)
    return backend, sid, gone


def test_checkpoint_tars_the_upper_layer_while_the_snapshot_is_written(
    tmp_path, monkeypatch
):
    """Both only read what the paused VM left, so its pause lasts the longer
    of the two rather than their sum. The VM runs on once both are done."""
    api = _FakeAPI()
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, api)
    tarring = threading.Event()
    events = []

    def export_upper(out, timeout, sparse=False):
        tarring.set()
        time.sleep(0.2)
        out.write(b"upper")
        events.append("tarred")

    backend._sandbox_metadata[sid]["rootfs"].export_upper = export_upper
    snapshot, resume = api.snapshot, api.resume

    def snapshot_during_the_tar(directory, timeout=30.0):
        events.append(("tar started first", tarring.wait(5)))
        snapshot(directory, timeout)

    def resume_after_both(timeout=10.0):
        events.append("resumed")
        resume(timeout)

    api.snapshot, api.resume = snapshot_during_the_tar, resume_after_both
    path = str(tmp_path / "ckpt")
    backend.checkpoint_sandbox(sid, checkpoint_path=path)
    assert events == [("tar started first", True), "tarred", "resumed"]
    with open(os.path.join(path, "fs", "upper.tar"), "rb") as f:
        assert f.read() == b"upper"


@pytest.mark.parametrize("fails", ["tar", "snapshot"])
def test_a_failed_tar_or_snapshot_makes_no_checkpoint(tmp_path, monkeypatch, fails):
    """Either one failing fails the checkpoint, leaves no checkpoint behind,
    and the VM runs on, only once the other is done too."""
    from ray.experimental.sandbox.backend.vm import backend as vmb
    from ray.experimental.sandbox.exceptions import SandboxError

    monkeypatch.setattr(vmb, "_SNAPSHOT_EVENT_SECONDS", 0.05)
    api = _FakeAPI(save_fails=fails == "snapshot")
    if fails == "snapshot":
        api.snapshot_error = TimeoutError("timed out")
        api.done = threading.Event()
        api.done.set()
    backend, sid, gone = _checkpointable(tmp_path, monkeypatch, api)
    events = []

    def export_upper(out, timeout, sparse=False):
        time.sleep(0.2)
        events.append("tar ended")
        if fails == "tar":
            raise SandboxError("tar failed")

    backend._sandbox_metadata[sid]["rootfs"].export_upper = export_upper
    resume = api.resume
    api.resume = lambda timeout=10.0: (events.append("resumed"), resume(timeout))
    path = tmp_path / "ckpt"
    with pytest.raises(SandboxError):
        backend.checkpoint_sandbox(sid, checkpoint_path=str(path), timeout_seconds=1)
    assert not path.exists()
    assert events == ["tar ended", "resumed"]
    assert not gone


def _install(root, kernel=b"kernel"):
    """A fake node install: its hypervisor, kernel, guest image and initrd,
    and virtiofsd."""
    root.mkdir()
    paths = {}
    for name, data in (
        ("vmm", b"vmm"),
        ("kernel", kernel),
        ("image", b"image"),
        ("initrd", b"initrd"),
        ("virtiofsd", b"virtiofsd"),
    ):
        (root / name).write_bytes(data)
        paths[name] = str(root / name)
    return VmAssets(
        paths["vmm"],
        paths["kernel"],
        image=paths["image"],
        initrd=paths["initrd"],
        virtiofsd=paths["virtiofsd"],
    )


def test_content_fingerprint_follows_content_not_place(tmp_path):
    """Two installs with the same files fingerprint alike wherever they are
    and whenever they were written; a changed file doesn't. A VM boots from
    its guest image when there is one, so the initrd counts only without."""
    from ray.experimental.sandbox.backend.vm import portability

    cache = str(tmp_path / "cache")
    first = _install(tmp_path / "a")
    time.sleep(0.01)
    digests = portability.content_fingerprint(first, cache)
    assert set(digests) == {"vmm", "kernel", "image", "virtiofsd"}
    assert digests == portability.content_fingerprint(_install(tmp_path / "b"), cache)
    other = portability.content_fingerprint(
        _install(tmp_path / "c", kernel=b"other kernel"), cache
    )
    assert other["kernel"] != digests["kernel"]
    no_image = VmAssets(
        first.vmm, first.kernel, initrd=first.initrd, virtiofsd=first.virtiofsd
    )
    assert "initrd" in portability.content_fingerprint(no_image, cache)


def test_content_fingerprint_hashes_a_file_once_until_it_changes(tmp_path, monkeypatch):
    """The node caches each file's digest, so later processes don't hash its
    install again, until a file's size or modification time changes."""
    from ray.experimental.sandbox.backend.vm import portability

    hashed = []
    sha256 = portability._sha256
    monkeypatch.setattr(
        portability, "_sha256", lambda path: (hashed.append(path), sha256(path))[1]
    )
    cache = str(tmp_path / "cache")
    assets = _install(tmp_path / "install")
    first = portability.content_fingerprint(assets, cache)
    assert len(hashed) == 4
    assert portability.content_fingerprint(assets, cache) == first
    assert len(hashed) == 4
    pathlib.Path(assets.kernel).write_bytes(b"a newer kernel")
    assert portability.content_fingerprint(assets, cache)["kernel"] != first["kernel"]
    assert hashed[4:] == [os.path.realpath(assets.kernel)]
    # A rewrite drops the files that are gone.
    old = _install(tmp_path / "old")
    portability.content_fingerprint(old, cache)
    shutil.rmtree(tmp_path / "old")
    pathlib.Path(assets.kernel).write_bytes(b"the newest kernel")
    portability.content_fingerprint(assets, cache)
    with open(os.path.join(cache, portability.DIGEST_CACHE)) as f:
        assert not [key for key in json.load(f) if "/old/" in key]


def test_cpu_incompatibility_compares_instruction_set_extensions():
    """A host lacking an instruction set extension the checkpoint's host had
    can't run its guest, nor can another vendor's CPU. The kernel's own
    flags and its mitigations' vary with the host's kernel, and don't count."""
    from ray.experimental.sandbox.backend.vm.portability import cpu_incompatibility

    saved = {
        "vendor": "GenuineIntel",
        "model": "x",
        "flags": ["fpu", "sse4_2", "avx2", "pti", "md_clear"],
    }
    assert cpu_incompatibility(saved, saved) is None
    assert (
        cpu_incompatibility(saved, {**saved, "flags": ["fpu", "sse4_2", "avx2"]})
        is None
    )
    assert "avx2" in cpu_incompatibility(saved, {**saved, "flags": ["fpu", "sse4_2"]})
    assert "vendor" in cpu_incompatibility(saved, {**saved, "vendor": "AuthenticAMD"})
    # The guest's kernel uses some itself, such as to flush its TLB.
    kernel_used = {**saved, "flags": saved["flags"] + ["invpcid", "fsgsbase"]}
    assert cpu_incompatibility(kernel_used, saved) == "its CPU lacks fsgsbase, invpcid"


def test_copy_sparse_keeps_content_and_holes(tmp_path):
    from ray.experimental.sandbox.backend.vm.portability import copy_sparse

    source = tmp_path / "memory"
    with open(source, "wb") as f:
        f.seek(8 << 20)
        f.write(b"x" * 4096)
        f.seek(32 << 20)
        f.write(b"y")
    target = tmp_path / "copy"
    copy_sparse(str(source), str(target))
    assert target.read_bytes() == source.read_bytes()
    if os.stat(source).st_blocks * 512 < 1 << 20:
        # The filesystem keeps holes; so does the copy.
        assert os.stat(target).st_blocks * 512 < 1 << 20


def test_a_remote_checkpoint_records_what_another_node_checks(tmp_path, monkeypatch):
    """A checkpoint that any node may restore needs a path every node finds,
    as on gVisor, and records the node's assets by content and its CPU. A
    node-local one records neither."""
    from ray.experimental.sandbox.backend.vm import backend as vmb
    from ray.experimental.sandbox.exceptions import SandboxError

    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, _FakeAPI())
    monkeypatch.setattr(
        vmb, "content_fingerprint", lambda assets, cache: {"kernel": "sha256:k"}
    )
    monkeypatch.setattr(vmb, "host_cpu", lambda: {"vendor": "V", "flags": ["fpu"]})
    for path, match in ((None, "default location"), ("ckpt", "absolute")):
        with pytest.raises(SandboxError, match=match):
            backend.checkpoint_sandbox(sid, checkpoint_path=path, remote=True)

    path = str(tmp_path / "remote")
    result = backend.checkpoint_sandbox(sid, checkpoint_path=path, remote=True)
    assert result["remote"] and result["checkpoint_path"].remote
    # What sandbox.restore() schedules by when it can't read the manifest.
    assert result["checkpoint_path"].backend == "cloud-hypervisor"
    with open(os.path.join(path, "manifest.json")) as f:
        manifest = json.load(f)
    assert manifest["remote"] is True
    assert manifest["vm"]["asset_digests"] == {"kernel": "sha256:k"}
    assert manifest["vm"]["host"]["vendor"] == "V"

    path = str(tmp_path / "local")
    assert not backend.checkpoint_sandbox(sid, checkpoint_path=path)["remote"]
    with open(os.path.join(path, "manifest.json")) as f:
        manifest = json.load(f)
    assert manifest["remote"] is False
    assert "asset_digests" not in manifest["vm"] and "host" not in manifest["vm"]


@pytest.mark.parametrize("fails", [False, True])
def test_a_checkpoint_on_another_filesystem_is_written_next_to_the_bundle(
    tmp_path, monkeypatch, fails
):
    """On another filesystem than the bundle's, such as network storage, the
    VM's snapshot is written next to the bundle while it's paused, then
    copied: the checkpoint is the same, and nothing is left behind, whether
    the copy works or not."""
    from ray.experimental.sandbox.backend.vm import backend as vmb
    from ray.experimental.sandbox.exceptions import SandboxError

    api = _FakeAPI()
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, api)
    monkeypatch.setattr(vmb, "_needs_local_staging", lambda *args: True)
    written = []
    snapshot = api.snapshot
    api.snapshot = lambda directory, timeout=30.0: (
        written.append(directory),
        snapshot(directory, timeout),
    )
    if fails:

        def disk_full(*args):
            raise OSError(28, "No space left on device")

        monkeypatch.setattr(vmb, "_copy_checkpoint", disk_full)
    bundle = tmp_path / "bundle"
    path = tmp_path / "ckpt"
    if fails:
        with pytest.raises(SandboxError, match="No space left"):
            backend.checkpoint_sandbox(sid, checkpoint_path=str(path))
        assert not path.exists()
    else:
        backend.checkpoint_sandbox(sid, checkpoint_path=str(path))
        assert sorted(os.listdir(path / "state")) == [
            "config.json",
            "memory-ranges",
            "state.json",
        ]
        assert sorted(os.listdir(path / "fs")) == ["files", "upper.tar"]
    assert written and written[0].startswith(str(bundle) + os.sep)
    assert not [name for name in os.listdir(bundle) if name.startswith("checkpoint-")]


_CPU = {"vendor": "GenuineIntel", "model": "x", "flags": ["fpu", "avx2"]}


def _vm_checkpoint(tmp_path, remote=False, **vm):
    """A checkpoint's manifest and state directory, taken on node-A."""
    from ray.experimental.sandbox.backend.checkpoint_utils import create_manifest

    path = tmp_path / "ckpt"
    (path / "state").mkdir(parents=True)
    manifest = create_manifest(
        sandbox_id="ray-sandbox-0000000000ab",
        config=SandboxConfig(image="busybox:latest", backend="cloud-hypervisor"),
        cwd="/",
        leave_running=True,
        remote=remote,
        node_id="node-A",
    )
    manifest["vm"] = {"memory_file": "memory-ranges", "assets": {"here": 1}, **vm}
    (path / "manifest.json").write_text(json.dumps(manifest))
    return str(path)


def _restoring_on_node_b(monkeypatch, cpu=_CPU, local_assets=None):
    """A backend on node-B whose restores stop short of booting a VM."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    backend = CloudHypervisorSandboxBackend(image_manager=_RecordingImageManager())
    monkeypatch.setattr(vmb, "get_current_node_id", lambda: "node-B")
    monkeypatch.setattr(backend, "_check_host_requirements", lambda config: None)
    monkeypatch.setattr(
        backend.vmm, "fingerprint", lambda assets: local_assets or {"here": 1}
    )
    monkeypatch.setattr(
        vmb, "content_fingerprint", lambda assets, cache: {"kernel": "sha256:k"}
    )
    monkeypatch.setattr(vmb, "host_cpu", lambda: cpu)
    monkeypatch.setattr(backend, "_provision", lambda *a, **k: "ray-sandbox-restored")
    monkeypatch.setattr(backend, "_check_dns_reachable", lambda *a: None)
    return backend


def test_a_remote_checkpoint_restores_on_another_node(tmp_path, monkeypatch):
    path = _vm_checkpoint(
        tmp_path, remote=True, asset_digests={"kernel": "sha256:k"}, host=_CPU
    )
    backend = _restoring_on_node_b(monkeypatch)
    assert backend.restore_sandbox(path) == "ray-sandbox-restored"


@pytest.mark.parametrize("saved", ["trusted", "user", None])
def test_a_checkpoint_restores_only_with_its_overlay_markers(
    tmp_path, monkeypatch, saved
):
    """A worker with the host's mount privileges marks the overlay's replaced
    directories with trusted xattrs, one without them with user xattrs, and
    each one's overlay ignores the other's. So another node restores a
    checkpoint only with the same kind of worker. One from before the markers
    were recorded restores as it did."""
    from ray.experimental.sandbox.backend.vm.rootfs import VirtioFsRootfs
    from ray.experimental.sandbox.exceptions import SandboxError

    path = _vm_checkpoint(
        tmp_path,
        remote=True,
        asset_digests={"kernel": "sha256:k"},
        host=_CPU,
        **({"upper_xattrs": saved} if saved else {}),
    )
    backend = _restoring_on_node_b(monkeypatch)
    monkeypatch.setattr(VirtioFsRootfs, "upper_xattrs", classmethod(lambda c: "user"))
    if saved == "trusted":
        with pytest.raises(SandboxError, match="with the host's mount privileges"):
            backend.restore_sandbox(path)
    else:
        assert backend.restore_sandbox(path) == "ray-sandbox-restored"


def test_a_checkpoint_records_its_overlay_markers(tmp_path, monkeypatch):
    from ray.experimental.sandbox.backend.vm.rootfs import VirtioFsRootfs

    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, _FakeAPI())
    monkeypatch.setattr(
        VirtioFsRootfs, "upper_xattrs", classmethod(lambda c: "trusted")
    )
    path = str(tmp_path / "ckpt")
    backend.checkpoint_sandbox(sid, checkpoint_path=path)
    with open(os.path.join(path, "manifest.json")) as f:
        assert json.load(f)["vm"]["upper_xattrs"] == "trusted"


@pytest.mark.parametrize("case", ["assets", "cpu", "node-local", "node-local override"])
def test_a_checkpoint_that_cant_restore_on_another_node_is_refused(
    tmp_path, monkeypatch, case
):
    """Another node restores a remote checkpoint only with the same assets,
    by content, and a CPU with the instruction set extensions it was taken
    on. A node-local checkpoint restores only on its node, even if the
    restore asks for remote=True, since it can't be checked anywhere else."""
    from ray.experimental.sandbox.exceptions import SandboxError

    remote = case in ("assets", "cpu")
    path = _vm_checkpoint(
        tmp_path,
        remote=remote,
        **(
            {
                "asset_digests": {
                    "kernel": "sha256:other" if case == "assets" else "sha256:k"
                },
                "host": _CPU,
            }
            if remote
            else {}
        ),
    )
    backend = _restoring_on_node_b(
        monkeypatch,
        cpu={**_CPU, "flags": ["fpu"]} if case == "cpu" else _CPU,
        local_assets={"elsewhere": 1} if case == "node-local override" else None,
    )
    match = {
        "assets": "content differs",
        "cpu": "lacks avx2",
        "node-local": "Checkpoints are node-local",
        "node-local override": "only if it was taken with remote=True",
    }[case]
    with pytest.raises(SandboxError, match=match):
        backend.restore_sandbox(path, remote=True if "override" in case else None)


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
    assert api.calls == ["pause", "snapshot", "wait_idle", "resume"]
    assert not gone


@pytest.mark.parametrize("leave_running", [True, False])
def test_checkpoint_timeout_then_a_failed_save_makes_no_checkpoint(
    tmp_path, monkeypatch, leave_running
):
    """A save that outlasts its call answers the next call whether it worked
    or not. One that ended without writing the snapshot fails the
    checkpoint, resumes the VM, and leaves the sandbox, rather than a
    checkpoint that can't be restored in place of it."""
    from ray.experimental.sandbox.exceptions import SandboxError

    done = threading.Event()
    done.set()
    api = _FakeAPI(snapshot_error=TimeoutError("timed out"), done=done, save_fails=True)
    backend, sid, gone = _checkpointable(tmp_path, monkeypatch, api)
    deleted = []
    monkeypatch.setattr(backend, "delete_sandbox", deleted.append)
    path = tmp_path / "late"
    with pytest.raises(SandboxError, match="without writing the snapshot"):
        backend.checkpoint_sandbox(
            sid,
            checkpoint_path=str(path),
            leave_running=leave_running,
            timeout_seconds=1,
        )
    assert not path.exists()
    assert not [d for d in os.listdir(tmp_path) if d.startswith("late.tmp.")]
    assert api.calls == ["pause", "snapshot", "wait_idle", "resume"]
    assert not deleted and not gone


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


def test_a_vmm_gone_after_its_snapshot_is_restored_from_the_checkpoint(
    tmp_path, monkeypatch
):
    """A VMM that dies after writing its snapshot, so resuming it can't even
    reach its API, is replaced by a VM restored from the new checkpoint, as
    on a kernel that can't resume it."""
    api = _FakeAPI(resume_error=ConnectionRefusedError(111, "Connection refused"))
    backend, sid, gone = _checkpointable(tmp_path, monkeypatch, api)
    restored = []
    monkeypatch.setattr(
        backend,
        "_restore_in_place",
        lambda sandbox_id, meta, checkpoint: restored.append(checkpoint.path),
    )
    path = str(tmp_path / "ckpt")
    backend.checkpoint_sandbox(sid, checkpoint_path=path)
    assert restored == [path]
    assert not gone


def test_a_vmm_gone_during_a_failed_checkpoint_reports_a_stopped_sandbox(
    tmp_path, monkeypatch
):
    from ray.experimental.sandbox.backend.vm.chv_api import CloudHypervisorAPIError
    from ray.experimental.sandbox.exceptions import SandboxError

    api = _FakeAPI(
        snapshot_error=CloudHypervisorAPIError("vm.snapshot", 500, "no"),
        resume_error=ConnectionRefusedError(111, "Connection refused"),
    )
    backend, sid, gone = _checkpointable(tmp_path, monkeypatch, api)
    with pytest.raises(SandboxError, match="has stopped"):
        backend.checkpoint_sandbox(sid, checkpoint_path=str(tmp_path / "ckpt"))
    assert gone == [sid]


@pytest.fixture
def vm_bundles(tmp_path, monkeypatch):
    """Point the backend at an empty bundle directory, with no background
    reclaim, so only the test reclaims there."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    bundles = tmp_path / "vm"
    bundles.mkdir()
    monkeypatch.setattr(vmb, "_VM_DIR", str(bundles))
    monkeypatch.setattr(
        CloudHypervisorSandboxBackend,
        "_maybe_reclaim_unowned_bundles",
        lambda self: None,
    )
    return bundles


def _bundle(bundles, name, image=None, vmm=None):
    """A bundle, with an owner file held open when ``image`` is given, which
    records ``vmm`` as its launch process."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    root = bundles / name
    (root / "share" / "rootfs").mkdir(parents=True)
    (root / "vmm.log").write_text("log")
    if image is None:
        return None
    owner = vmb._own_bundle(
        SandboxConfig(image=image, backend="cloud-hypervisor"), str(root), []
    )
    if vmm is not None:
        vmb._record_vmm(owner, vmm)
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


def test_gvisor_reclaims_vm_bundles_whose_owner_is_gone(vm_bundles, monkeypatch):
    """A node that ran VM sandboxes may run only gVisor ones afterwards, and
    a VM backend reclaims only when it creates a sandbox. gVisor's pass takes
    the VM bundles whose owner died too, with their image pins, and leaves a
    live owner's."""
    from ray.experimental.sandbox.backend import gvisor

    monkeypatch.setattr(gvisor, "_RAY_SANDBOX_DIR", str(vm_bundles.parent))
    images = _RecordingImageManager()
    backend = GVisorSandboxBackend(image_manager=images)
    live = _bundle(vm_bundles, "ray-sandbox-00000000000a", "busybox:latest")
    _bundle(vm_bundles, "ray-sandbox-00000000000b", "python:3.12-slim").close()
    try:
        backend._reclaim_in_background()
        assert os.listdir(vm_bundles) == ["ray-sandbox-00000000000a"]
        assert images.released == [("python:3.12-slim", "ray-sandbox-00000000000b")]
    finally:
        live.close()


@pytest.mark.parametrize("has_runsc", [True, False])
def test_vm_backend_reclaims_gvisor_bundles_whose_owner_is_gone(
    vm_bundles, tmp_path, monkeypatch, has_runsc
):
    """And the other way around: a node that now runs only VMs reclaims what
    dead owners' gVisor sandboxes left. Without runsc, which alone can stop
    one that still runs, it leaves them."""
    from ray.experimental.sandbox.backend import gvisor

    sandboxes = vm_bundles.parent
    monkeypatch.setattr(gvisor, "_RAY_SANDBOX_DIR", str(sandboxes))
    monkeypatch.delenv("RAY_SANDBOX_CGROUP_PATH", raising=False)
    tools = tmp_path / "tools"
    tools.mkdir()
    if has_runsc:
        (tools / "runsc").write_text(f'#!/bin/sh\necho "$@" >> {tools}/log\n')
        (tools / "runsc").chmod(0o755)
    monkeypatch.setenv("PATH", f"{tools}:/usr/bin:/bin")
    assert bool(shutil.which("runsc")) == has_runsc

    images = _RecordingImageManager()
    backend = CloudHypervisorSandboxBackend(image_manager=images)
    owner = GVisorSandboxBackend(image_manager=images)

    def bundle(name, image):
        (sandboxes / name).mkdir()
        return owner._own_bundle(SandboxConfig(image=image), str(sandboxes / name))

    live = bundle("ray-sandbox-00000000000a", "busybox:latest")
    bundle("ray-sandbox-00000000000b", "python:3.12-slim").close()
    try:
        backend._reclaim_in_background()
        left = {name for name in os.listdir(sandboxes) if name.startswith("ray-")}
        if has_runsc:
            assert left == {"ray-sandbox-00000000000a"}
            assert images.released == [("python:3.12-slim", "ray-sandbox-00000000000b")]
            assert (
                "kill ray-sandbox-00000000000b SIGKILL" in (tools / "log").read_text()
            )
        else:
            assert left == {"ray-sandbox-00000000000a", "ray-sandbox-00000000000b"}
            assert images.released == []
    finally:
        live.close()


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


def test_reclaim_keeps_the_owner_file_until_the_rest_is_gone(vm_bundles, monkeypatch):
    """Files a removal can't delete keep the owner file, so a later pass
    retries the bundle, rather than taking what's left for a bundle still
    being created and leaving it for good."""
    backend = CloudHypervisorSandboxBackend(image_manager=_RecordingImageManager())
    root = vm_bundles / "ray-sandbox-00000000000f"
    _bundle(vm_bundles, root.name, "busybox:latest").close()
    stuck = root / "stuck"
    stuck.mkdir()
    (stuck / "file").write_text("a file the overlay's ids own")
    rmtree = shutil.rmtree

    def keeps_stuck(path, *args, **kwargs):
        if os.path.abspath(path) != str(stuck):
            rmtree(path, *args, **kwargs)

    monkeypatch.setattr(shutil, "rmtree", keeps_stuck)
    assert backend._reclaim_unowned_bundles() == []
    assert sorted(os.listdir(root)) == [".owner", "stuck"]

    monkeypatch.setattr(shutil, "rmtree", rmtree)
    assert backend._reclaim_unowned_bundles() == [root.name]
    assert not root.exists()


def test_reclaim_waits_for_a_dead_owners_helper(vm_bundles, monkeypatch):
    """A dead owner's virtiofsd outlives its launch process for a moment, and
    writes in the bundle while it does. A pass waits for it, by the lock it
    holds on its pid file, and leaves the bundle whole to a later pass if it
    doesn't exit in time."""
    from ray.experimental.sandbox.backend.vm import backend as vmb, virtiofs

    monkeypatch.setattr(vmb, "_RECLAIM_HELPER_SECONDS", 0.2)
    backend = CloudHypervisorSandboxBackend(image_manager=_RecordingImageManager())
    root = vm_bundles / "ray-sandbox-000000000010"
    _bundle(vm_bundles, root.name, "busybox:latest").close()
    helper = open(root / f"{virtiofs.SOCKET}.pid", "w")
    fcntl.flock(helper, fcntl.LOCK_EX)
    try:
        assert backend._reclaim_unowned_bundles() == []
        assert sorted(os.listdir(root)) == [
            ".owner",
            "share",
            "virtiofs.sock.pid",
            "vmm.log",
        ]
        # It exits during the next pass's wait.
        monkeypatch.setattr(vmb, "_RECLAIM_HELPER_SECONDS", 10.0)
        threading.Timer(0.2, helper.close).start()
        assert backend._reclaim_unowned_bundles() == [root.name]
        assert not root.exists()
    finally:
        helper.close()


@pytest.mark.parametrize("failure", ["pull", "owner file", "vm"])
def test_failed_create_leaves_no_bundle(vm_bundles, monkeypatch, failure):
    """A create that fails before its sandbox starts deletes its bundle, even
    one without an owner file for a reclaim to find, and releases its image."""
    from ray.experimental.sandbox.backend.vm import backend as vmb
    from ray.experimental.sandbox.exceptions import SandboxCreationError

    images = _RecordingImageManager()
    backend = CloudHypervisorSandboxBackend(image_manager=images)
    monkeypatch.setattr(vmb, "find_assets", lambda *args: None)
    monkeypatch.setattr(vmb, "check_kvm", lambda *args: None)
    if failure == "owner file":

        def no_space(*args):
            raise OSError(28, "No space left on device")

        monkeypatch.setattr(vmb, "_own_bundle", no_space)
    elif failure == "vm":
        monkeypatch.setattr(images, "pull_image", lambda *a, **k: str(vm_bundles))
        monkeypatch.setattr(images, "get_workdir", lambda image: None, raising=False)
        monkeypatch.setattr(backend, "_container_spec", lambda *a: {"mounts": []})

        class _Rootfs:
            def __init__(self, *args):
                raise RuntimeError("the VM couldn't start")

        monkeypatch.setattr(backend, "rootfs_class", _Rootfs)
    with pytest.raises(SandboxCreationError):
        backend.create_sandbox(
            SandboxConfig(image="busybox:latest", backend="cloud-hypervisor")
        )
    assert os.listdir(vm_bundles) == []
    assert [image for image, _ in images.released] == ["busybox:latest"]


def test_reclaim_runs_in_the_background(monkeypatch):
    """A create starts a reclaim pass without waiting for it, at most once a
    minute per process."""
    from ray.experimental.sandbox.backend import base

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
    monkeypatch.setattr(
        CloudHypervisorSandboxBackend, "_reclaim_other_bundles", lambda self: None
    )
    monkeypatch.setattr(base, "_last_reclaim", float("-inf"))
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


# --- Review fixes (2026-12): serial log, freezes, kills, CPUs, writes ---------


def test_serial_log_closes_its_fds_once(tmp_path):
    """A sandbox stopped as gone and then deleted closes its serial log
    twice; the second close must not close an fd that took the same number
    since, such as another sandbox's agent socket."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    serial = vmb._SerialLog(str(tmp_path))
    with open(serial.fifo, "wb", buffering=0) as vm_side:
        vm_side.write(b"Kernel panic - not syncing: Out of memory\n")
        serial.close()
    # What the VM wrote last is in the log once it's closed.
    assert "Out of memory" in vmb._serial_tail(str(tmp_path))
    # Take the lowest free fds, which the closed ones were among.
    others = [os.open(os.devnull, os.O_RDONLY) for _ in range(8)]
    try:
        serial.close()
        for fd in others:
            os.fstat(fd)  # Still open.
    finally:
        for fd in others:
            os.close(fd)


def test_serial_log_works_past_fd_1023(tmp_path):
    """A process running many sandboxes holds fds past select()'s limit; the
    copier must keep the FIFO's read end, or the VM's open of it hangs."""
    import resource

    from ray.experimental.sandbox.backend.vm import backend as vmb

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard != resource.RLIM_INFINITY and hard < 1200:
        pytest.skip("needs a hard RLIMIT_NOFILE of at least 1200")
    resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, 1200), hard))
    held = [os.open(os.devnull, os.O_RDONLY) for _ in range(1100)]
    try:
        serial = vmb._SerialLog(str(tmp_path))
        assert serial._fd > 1023
        with open(serial.fifo, "wb", buffering=0) as vm_side:
            vm_side.write(b"booted\n")
            _wait_until(lambda: b"booted" in (tmp_path / "serial.log").read_bytes())
            serial.close()
    finally:
        for fd in held:
            os.close(fd)
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))


def test_serial_log_keeps_reading_when_its_log_cant_be_written(tmp_path):
    """On a full disk, say, the output is lost, but the FIFO keeps its
    reader, so the VM never blocks writing its console."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    (tmp_path / "serial.log").mkdir()  # Can't be opened as a file.
    serial = vmb._SerialLog(str(tmp_path))
    fd = os.open(serial.fifo, os.O_WRONLY | os.O_NONBLOCK)
    try:
        # Four times a pipe's buffer, which a dead reader would never drain.
        data = memoryview(b"x" * (256 << 10))
        deadline = time.monotonic() + 10
        while data:
            assert time.monotonic() < deadline, "the copier stopped reading"
            try:
                data = data[os.write(fd, data) :]
            except BlockingIOError:
                time.sleep(0.01)
        assert serial._thread.is_alive()
    finally:
        os.close(fd)
        serial.close()


def test_serial_log_is_capped_and_read_across_its_rotation(tmp_path, monkeypatch):
    from ray.experimental.sandbox.backend.vm import backend as vmb

    monkeypatch.setattr(vmb, "_SERIAL_LOG_MAX_BYTES", 1000)
    serial = vmb._SerialLog(str(tmp_path))
    with open(serial.fifo, "wb", buffering=0) as vm_side:
        for i in range(30):
            vm_side.write(f"line {i:04d} {'x' * 90}\n".encode())
            time.sleep(0.002)
        serial.close()
    assert os.path.getsize(tmp_path / "serial.log") <= 1000
    assert os.path.getsize(tmp_path / "serial.log.1") <= 1000
    tail = vmb._serial_tail(str(tmp_path), 1500)
    # The end, read on into the rotated file for the rest.
    assert tail.endswith(f"line 0029 {'x' * 90}\n")
    assert len(tail) > os.path.getsize(tmp_path / "serial.log")


def test_gvisor_counts_the_cpus_vm_sandboxes_run_on(tmp_path, monkeypatch):
    """Both backends pick CPUs from every live sandbox's, so a gVisor
    sandbox doesn't land on a VM's CPUs."""
    from ray.experimental.sandbox.backend import gvisor
    from ray.experimental.sandbox.backend.vm import backend as vmb

    monkeypatch.setattr(gvisor, "_RAY_SANDBOX_DIR", str(tmp_path))
    monkeypatch.setattr(vmb, "_RAY_SANDBOX_DIR", str(tmp_path))
    monkeypatch.setattr(vmb, "_VM_DIR", str(tmp_path / "vm"))
    root = tmp_path / "vm" / "ray-sandbox-0000000000c1"
    root.mkdir(parents=True)
    owner = vmb._own_bundle(
        SandboxConfig(image="busybox:latest", backend="cloud-hypervisor"),
        str(root),
        [3, 5],
    )
    try:
        assert GVisorSandboxBackend()._cpus_in_use() == [[3, 5]]
        assert vmb._cpus_in_use() == [[3, 5]]
    finally:
        owner.close()
    assert GVisorSandboxBackend()._cpus_in_use() == []


def test_vm_launch_is_recorded_under_the_cpus_lock(tmp_path, monkeypatch):
    """The owner file is rewritten in place, so another worker picking CPUs
    must not read it half written: the rewrite waits for the CPUs lock."""
    import fcntl

    from ray.experimental.sandbox.backend.vm import backend as vmb

    lock_path = tmp_path / "cpus.lock"
    monkeypatch.setattr(vmb, "_CPUS_LOCK_FILE", str(lock_path))
    root = tmp_path / "ray-sandbox-0000000000c2"
    root.mkdir()
    owner = vmb._own_bundle(
        SandboxConfig(image="busybox:latest", backend="cloud-hypervisor"),
        str(root),
        [1],
    )
    done = threading.Event()
    with open(lock_path, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        thread = threading.Thread(
            target=lambda: (vmb._record_vmm(owner, os.getpid()), done.set())
        )
        thread.start()
        assert not done.wait(0.3)
    assert done.wait(5)
    owner.seek(0)
    assert json.load(owner)["vmm_pid"] == os.getpid()
    owner.close()


class _FakeAgent:
    """A guest agent that records its calls; ``block`` makes wait_process
    hang, as an agent in a guest too busy to answer does."""

    def __init__(self, block=None):
        self.calls = []
        self.block = block
        self.connected = True

    def close(self):
        self.connected = False

    def signal_process(self, container_id, exec_id, signal):
        self.calls.append(("signal", container_id))

    def pause_container(self, container_id, timeout=None):
        self.calls.append(("pause", container_id))

    def resume_container(self, container_id, timeout=None):
        self.calls.append(("resume", container_id))

    def exec_process(self, container_id, exec_id, process, timeout=None):
        self.calls.append(("exec", container_id, process["args"][0]))

    def close_stdin(self, container_id, exec_id):
        pass

    def read(self, container_id, exec_id, stream):
        return b""

    def wait_process(self, container_id, exec_id):
        if self.block is not None:
            self.block.wait()
        return 0


def _running(agent):
    """A backend with one running sandbox whose VM's agent is ``agent``."""
    backend = CloudHypervisorSandboxBackend(image_manager=_RecordingImageManager())
    sid = "ray-sandbox-0000000000c3"
    meta = {"agent": agent, "status": SandboxStatus.RUNNING}
    backend._sandbox_metadata[sid] = meta
    backend._get_metadata_or_raise = lambda s: meta
    return backend, sid, meta


def test_a_killed_command_doesnt_thaw_a_paused_sandbox():
    agent = _FakeAgent()
    backend, sid, meta = _running(agent)
    backend.pause_sandbox(sid)
    backend._kill_command(meta, "e1")
    pauses = [c for c in agent.calls if c[0] in ("pause", "resume")]
    # The user's pause froze it; the kill only added and released a hold.
    assert pauses == [("pause", "sandbox")]
    assert ("exec", "ray-system", "/usr/bin/bash") in agent.calls
    backend.resume_sandbox(sid)
    assert agent.calls[-1] == ("resume", "sandbox")
    # Unpaused, the kill freezes it around the kill and thaws it after.
    agent.calls.clear()
    backend._kill_command(meta, "e2")
    pauses = [c for c in agent.calls if c[0] in ("pause", "resume")]
    assert pauses == [("pause", "sandbox"), ("resume", "sandbox")]


def test_a_kill_lists_the_commands_processes_before_killing_any():
    """A child that cleared its environment is found only through its
    parent, so the command itself isn't killed until the system container
    has listed and killed its processes, with the sandbox frozen."""
    agent = _FakeAgent()
    backend, _, meta = _running(agent)
    backend._kill_command_now(meta, "e1")
    assert agent.calls == [
        ("pause", "sandbox"),
        ("exec", "ray-system", "/usr/bin/bash"),
        ("signal", "sandbox"),
        ("resume", "sandbox"),
    ]


def test_an_exec_too_big_for_the_agent_is_an_exec_error():
    from ray.experimental.sandbox.exceptions import SandboxExecError

    class _Agent(_FakeAgent):
        def exec_process(self, container_id, exec_id, process, timeout=None):
            raise ValueError("ExecProcess request is over ttRPC's limit")

    backend, sid, meta = _running(_Agent())
    with pytest.raises(SandboxExecError, match="over ttRPC's limit"):
        backend._run(sid, meta, {"args": ["true"], "env": []})


def test_a_command_whose_start_timed_out_is_killed():
    """The agent may start a command after the call to start it timed out:
    it's killed then, by its marker and through the agent, so nothing of it
    runs on unread."""
    from ray.experimental.sandbox.exceptions import SandboxExecError

    class _Agent(_FakeAgent):
        def exec_process(self, container_id, exec_id, process, timeout=None):
            super().exec_process(container_id, exec_id, process, timeout)
            if container_id == "sandbox":
                raise TimeoutError("ttRPC call ExecProcess timed out")

    agent = _Agent()
    backend, sid, meta = _running(agent)
    with pytest.raises(SandboxExecError, match="didn't start the command"):
        backend._run(sid, meta, {"args": ["sleep"], "env": []})
    assert ("exec", "ray-system", "/usr/bin/bash") in agent.calls
    assert ("signal", "sandbox") in agent.calls


def test_a_pause_during_a_kill_outlasts_the_kill():
    """A user's pause while a timed-out command is being killed, as the HTTP
    server's threads allow, leaves the sandbox paused once the kill ends."""
    release = threading.Event()
    agent = _FakeAgent(block=release)
    backend, sid, meta = _running(agent)
    kill = threading.Thread(target=backend._kill_command_now, args=(meta, "e1"))
    kill.start()
    deadline = time.monotonic() + 5
    while ("pause", "sandbox") not in agent.calls:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    backend.pause_sandbox(sid)
    release.set()
    kill.join(5)
    assert not kill.is_alive()
    assert ("resume", "sandbox") not in agent.calls
    assert meta["status"] == SandboxStatus.PAUSED
    backend.resume_sandbox(sid)
    assert agent.calls[-1] == ("resume", "sandbox")


def test_a_kill_behind_a_restore_in_place_reaches_the_new_vm():
    """A command's kill waits for a checkpoint, which holds the sandbox's
    freezes, and kills the command in the VM the checkpoint leaves, which its
    restore in place may have replaced."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    old, new = _FakeAgent(), _FakeAgent()
    backend, _, meta = _running(old)
    with vmb._freeze_guard(meta):  # The checkpoint's.
        kill = threading.Thread(target=backend._kill_command_now, args=(meta, "e1"))
        kill.start()
        time.sleep(0.2)
        meta["agent"] = new
    kill.join(5)
    assert not old.calls
    assert new.calls == [
        ("pause", "sandbox"),
        ("exec", "ray-system", "/usr/bin/bash"),
        ("signal", "sandbox"),
        ("resume", "sandbox"),
    ]


def test_a_command_across_a_restore_in_place_is_killed_in_the_new_vm():
    """A restore in place drops the connection a command's output comes
    over, while the command runs on in the restored VM with nothing to read
    it. The command is reported killed, and is: in the new VM."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    dropped = threading.Event()

    class _Old(_FakeAgent):
        def read(self, container_id, exec_id, stream):
            dropped.wait(5)
            raise ConnectionError("ttRPC connection closed")

    old, new = _Old(), _FakeAgent()
    backend, sid, meta = _running(old)
    result = []
    run = threading.Thread(
        target=lambda: result.append(
            backend._run(sid, meta, {"args": ["sleep"], "env": []})
        )
    )
    run.start()
    deadline = time.monotonic() + 5
    while not old.calls:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    with vmb._vm_lock(meta):  # As _restore_in_place does.
        meta["restoring"] = True
        old.close()
        dropped.set()
        time.sleep(0.2)
        meta["agent"] = new
        meta["restoring"] = False
    run.join(5)
    assert result[0][0] == vmb._KILLED_STATUS
    assert ("exec", "ray-system", "/usr/bin/bash") in new.calls
    assert ("signal", "sandbox") in new.calls
    assert not meta.get("gone")


def test_a_kill_in_a_busy_guest_doesnt_hold_up_the_timeout(monkeypatch):
    from ray.experimental.sandbox.backend.vm import backend as vmb

    monkeypatch.setattr(vmb, "_EXEC_KILL_SECONDS", 0.2)
    release = threading.Event()
    agent = _FakeAgent(block=release)
    backend, _, meta = _running(agent)
    start = time.monotonic()
    backend._kill_command(meta, "e1")
    assert time.monotonic() - start < 2
    # The kill finishes in the background, thawing the sandbox then.
    release.set()
    deadline = time.monotonic() + 5
    while agent.calls[-1] != ("resume", "sandbox"):
        assert time.monotonic() < deadline
        time.sleep(0.01)


class _SlowThawAgent(_FakeAgent):
    """An agent whose first thaws time out; then it thaws, or, with
    ``late``, refuses, as kata-agent does once the timed-out thaw took
    effect after all."""

    def __init__(self, timeouts, late=False):
        super().__init__()
        self.timeouts = timeouts
        self.late = late

    def resume_container(self, container_id, timeout=None):
        self.calls.append(("resume", container_id))
        if self.timeouts:
            self.timeouts -= 1
            raise TimeoutError("ResumeContainer got no response within 30 s")
        if self.late:
            raise TtrpcError("ResumeContainer", 2, "container is not paused")


@pytest.mark.parametrize("late", [False, True])
def test_a_kills_timed_out_thaw_is_retried(monkeypatch, late):
    """A busy guest that doesn't answer a kill's thaw in time leaves no
    hold behind: the sandbox isn't left frozen, and a later pause still
    freezes it."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    monkeypatch.setattr(vmb, "_THAW_RETRY_SECONDS", 0.01)
    agent = _SlowThawAgent(timeouts=2, late=late)
    backend, sid, meta = _running(agent)
    backend._kill_command_now(meta, "e1")
    assert meta["freezes"] == 0
    assert agent.calls.count(("resume", "sandbox")) == 3
    agent.calls.clear()
    backend.pause_sandbox(sid)
    assert agent.calls == [("pause", "sandbox")]


class _GuestStateAgent(_FakeAgent):
    """An agent that keeps the container frozen or not, as kata-agent does,
    leaving one already as asked alone. ``pause_timeouts`` freezes time out,
    though each takes effect, as in a guest too busy to answer in time."""

    def __init__(self, pause_timeouts=0):
        super().__init__()
        self.frozen = False
        self.pause_timeouts = pause_timeouts
        self.timeouts = []

    def pause_container(self, container_id, timeout=None):
        super().pause_container(container_id, timeout)
        self.timeouts.append(timeout)
        self.frozen = True
        if self.pause_timeouts:
            self.pause_timeouts -= 1
            raise TimeoutError("PauseContainer got no response within 30 s")

    def resume_container(self, container_id, timeout=None):
        super().resume_container(container_id, timeout)
        self.timeouts.append(timeout)
        self.frozen = False


def test_a_kills_timed_out_freeze_is_thawed():
    """A kill's freeze that times out may still take effect, so the kill
    keeps its hold and thaws the sandbox after, rather than leaving it
    frozen while it's reported running."""
    agent = _GuestStateAgent(pause_timeouts=1)
    backend, _, meta = _running(agent)
    backend._kill_command_now(meta, "e1")
    assert ("exec", "ray-system", "/usr/bin/bash") in agent.calls
    assert not agent.frozen
    assert meta["freezes"] == 0


def test_a_timed_out_pause_is_undone(monkeypatch):
    """A pause that times out fails, but may still take effect, so it's
    undone once the guest answers, and the sandbox runs on as reported."""
    from ray.experimental.sandbox.backend.vm import backend as vmb
    from ray.experimental.sandbox.exceptions import SandboxError

    monkeypatch.setattr(vmb, "_THAW_RETRY_SECONDS", 0.01)
    agent = _GuestStateAgent(pause_timeouts=1)
    backend, sid, meta = _running(agent)
    with pytest.raises(SandboxError, match="Failed to pause"):
        backend.pause_sandbox(sid, timeout_seconds=7)
    assert agent.timeouts == [7]
    deadline = time.monotonic() + 5
    while agent.frozen or meta.get("freezes"):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    assert meta["status"] == SandboxStatus.RUNNING
    backend.pause_sandbox(sid)
    assert agent.frozen and meta["status"] == SandboxStatus.PAUSED


def test_a_pause_freezes_the_sandbox_whatever_a_kill_holds():
    """A kill's hold may be from a freeze that timed out and never took
    effect, so a pause asks the agent to freeze the sandbox anyway, and the
    resume after it thaws the sandbox once the kill has let go."""
    agent = _GuestStateAgent()
    backend, sid, meta = _running(agent)
    backend._freeze(meta)  # A kill's hold...
    agent.frozen = False  # ...whose freeze never took effect.
    backend.pause_sandbox(sid)
    assert agent.frozen and meta["status"] == SandboxStatus.PAUSED
    backend._thaw(meta)  # The kill ends.
    assert agent.frozen
    backend.resume_sandbox(sid, timeout_seconds=3)
    assert not agent.frozen and meta["freezes"] == 0
    assert agent.timeouts[-1] == 3


def test_a_kills_thaw_stops_retrying_once_the_vm_is_gone(monkeypatch):
    from ray.experimental.sandbox.backend.vm import backend as vmb

    monkeypatch.setattr(vmb, "_THAW_RETRY_SECONDS", 0.01)
    agent = _SlowThawAgent(timeouts=1000)
    backend, _, meta = _running(agent)
    agent.connected = False
    backend._kill_command_now(meta, "e1")
    assert agent.calls.count(("resume", "sandbox")) == 1


def _deletable(tmp_path, backend, meta):
    """Give a ``_running`` sandbox what a delete of it needs."""
    meta.update(
        proc="old",
        root_dir=str(tmp_path / "bundle"),
        serial=types.SimpleNamespace(close=lambda: None),
        rootfs=types.SimpleNamespace(wait_helper_exit=lambda: None),
        config=SandboxConfig(image="busybox:latest", backend="cloud-hypervisor"),
        owner_file=open(tmp_path / "owner", "w"),
    )


def test_a_delete_waits_for_a_restore_in_place_and_stops_its_new_vm(
    tmp_path, monkeypatch
):
    """A checkpoint that can't resume its VM replaces it in place. A delete
    meanwhile waits for that, then stops the new VM, rather than only the
    old one, which would leave the new one running."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    stopped = []
    monkeypatch.setattr(vmb, "_stop_vmm", lambda proc, api: stopped.append(proc))
    backend, sid, meta = _running(_FakeAgent())
    _deletable(tmp_path, backend, meta)
    replacing, finish = threading.Event(), threading.Event()

    def replace(meta, checkpoint):
        replacing.set()
        finish.wait(5)
        meta["proc"] = "new"

    monkeypatch.setattr(backend, "_replace_vm", replace)
    restore = threading.Thread(target=backend._restore_in_place, args=(sid, meta, None))
    restore.start()
    assert replacing.wait(5)
    delete = threading.Thread(target=backend.delete_sandbox, args=(sid,))
    delete.start()
    time.sleep(0.2)
    assert not stopped
    finish.set()
    restore.join(5)
    delete.join(5)
    assert stopped == ["new"]


def test_a_restore_in_place_after_a_delete_starts_no_vm(tmp_path, monkeypatch):
    from ray.experimental.sandbox.backend.vm import backend as vmb
    from ray.experimental.sandbox.exceptions import SandboxError

    monkeypatch.setattr(vmb, "_stop_vmm", lambda proc, api: None)
    backend, sid, meta = _running(_FakeAgent())
    _deletable(tmp_path, backend, meta)
    monkeypatch.setattr(backend, "_replace_vm", lambda *a: pytest.fail("restored"))
    backend.delete_sandbox(sid)
    with pytest.raises(SandboxError, match="deleted during its checkpoint"):
        backend._restore_in_place(sid, meta, None)


def test_a_restore_in_place_brings_back_a_sandbox_stopped_meanwhile(
    tmp_path, monkeypatch
):
    """A hypervisor that dies after writing its snapshot stops the sandbox
    as soon as anything looks (``_mark_gone``), before the checkpoint is done
    and restores it. The restore brings it back, with a serial log for the
    new VM, whose FIFO the old one's closing left without a reader."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    monkeypatch.setattr(vmb, "_stop_vmm", lambda proc, api: None)
    monkeypatch.setattr(
        CloudHypervisorSandboxBackend.vmm, "guest_reset", lambda paths: False
    )
    old, new = _FakeAgent(), _FakeAgent()
    backend, sid, meta = _running(old)
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    old_serial = vmb._SerialLog(str(bundle))
    alive = types.SimpleNamespace(poll=lambda: None)
    meta.update(proc=alive, root_dir=str(bundle), serial=old_serial)
    backend._mark_gone(sid, old)
    assert meta["gone"] and backend.get_status(sid) == SandboxStatus.TERMINATED
    assert not old_serial._thread.is_alive()
    seen = []

    def replace(meta, checkpoint):
        seen.append((meta.get("gone"), meta["serial"]))
        meta["agent"] = new

    monkeypatch.setattr(backend, "_replace_vm", replace)
    backend._restore_in_place(sid, meta, None)
    try:
        [(gone, serial)] = seen
        assert not gone and serial is meta["serial"] is not old_serial
        assert serial._thread.is_alive()
        assert backend.get_status(sid) == SandboxStatus.RUNNING
        # The new VM's serial output reaches the log.
        with open(vmb.VmPaths(str(bundle)).serial, "wb", buffering=0) as fifo:
            fifo.write(b"restored\n")
        deadline = time.monotonic() + 5
        while b"restored" not in (bundle / "serial.log").read_bytes():
            assert time.monotonic() < deadline
            time.sleep(0.01)
    finally:
        meta["serial"].close()


def test_a_commands_result_stands_whatever_feeding_its_stdin_did():
    """A close of a command's stdin that times out isn't the command failing:
    it's retried, as the command may wait for its input to end, and the
    command's exit status is reported, its process reaped in the agent."""

    class _Agent(_FakeAgent):
        def __init__(self):
            super().__init__()
            self.closes = 0
            self.waited = []

        def write_stdin(self, container_id, exec_id, data):
            pass

        def close_stdin(self, container_id, exec_id):
            self.closes += 1
            if self.closes == 1:
                raise TimeoutError("CloseStdin got no response within 10 s")

        def wait_process(self, container_id, exec_id):
            self.waited.append(exec_id)
            return 3

    agent = _Agent()
    backend, sid, meta = _running(agent)
    status, _, _ = backend._run(sid, meta, {"args": ["cat"], "env": []}, stdin=b"x")
    assert status == 3 and agent.waited
    deadline = time.monotonic() + 5
    while agent.closes < 2:
        assert time.monotonic() < deadline
        time.sleep(0.01)


@pytest.mark.parametrize("paused", [False, True])
def test_combined_output_keeps_why_a_command_couldnt_start(paused):
    """With combine_output, stdout and stderr are one stream, so why a
    command couldn't start is in the output, as on gVisor, rather than lost
    with the empty stderr."""

    class _Agent(_FakeAgent):
        def exec_process(self, container_id, exec_id, process, timeout=None):
            self.calls.append(process["args"][0])
            raise TtrpcError("ExecProcess", 2, "No such file or directory")

    agent = _Agent()
    backend, sid, meta = _running(agent)
    meta.update(
        config=SandboxConfig(image="x", backend="cloud-hypervisor"),
        spec={"process": {"env": []}},
        cwd="/",
    )
    if paused:
        meta["status"] = SandboxStatus.PAUSED
    result = backend.exec_command(sid, ["true"], combine_output=True)
    assert result.exit_code == 128
    if paused:
        assert b"in state paused" in result.output
        assert agent.calls == []
    else:
        assert result.output == b"No such file or directory\n"
        assert agent.calls == ["/bin/sh", "true"]


def test_combined_output_without_a_shell_merges_the_streams():
    """An image needn't have /bin/sh, as on gVisor: the command then runs on
    its own, with its environment and directory, and its streams merge."""

    class _Agent(_FakeAgent):
        def exec_process(self, container_id, exec_id, process, timeout=None):
            if process["args"][0] == "/bin/sh":
                raise TtrpcError("ExecProcess", 2, "No such file or directory")
            self.process = process
            self.streams = {STDOUT: [b"out"], STDERR: [b"err"]}

        def read(self, container_id, exec_id, stream):
            return self.streams[stream].pop() if self.streams[stream] else b""

        def wait_process(self, container_id, exec_id):
            return 7

    agent = _Agent()
    backend, sid, meta = _running(agent)
    meta.update(
        config=SandboxConfig(image="x", backend="cloud-hypervisor"),
        spec={"process": {"env": []}},
        cwd="/work",
    )
    result = backend.exec_command(
        sid, ["/app", "x"], env={"A": "1"}, timeout=10, combine_output=True
    )
    assert result.exit_code == 7
    assert result.output in (b"outerr", b"errout")
    assert (result.stdout, result.stderr) == ("", "")
    assert agent.process["args"] == ["/app", "x"]
    assert agent.process["cwd"] == "/work"
    assert "A=1" in agent.process["env"]


class _StreamingAgent(_FakeAgent):
    """Streams ``streams`` in chunks, and records what's killed."""

    def __init__(self, stdout=b"", stderr=b"", endless=False):
        super().__init__()
        self.left = {STDOUT: stdout, STDERR: stderr}
        self.endless = endless
        self.killed = threading.Event()

    def exec_process(self, container_id, exec_id, process, timeout=None):
        pass

    def read(self, container_id, exec_id, stream):
        if self.endless and stream == STDOUT and not self.killed.is_set():
            return b"x" * 4096
        if self.endless and stream == STDERR:
            # Ends only with the process, as a real one does.
            self.killed.wait(10)
        data, self.left[stream] = self.left[stream][:4096], self.left[stream][4096:]
        return data

    def wait_process(self, container_id, exec_id):
        return 7


def _running_with_config(agent):
    backend, sid, meta = _running(agent)
    meta.update(
        config=SandboxConfig(image="x", backend="cloud-hypervisor"),
        spec={"process": {"env": []}},
        cwd="/",
    )
    return backend, sid, meta


def test_exec_keeps_at_most_max_output_bytes():
    """Each stream is read to its end, and cut one byte past the cap, which
    tells the caller that it was."""
    agent = _StreamingAgent(stdout=b"o" * 100_000, stderr=b"e" * 100_000)
    backend, sid, _ = _running_with_config(agent)
    result = backend.exec_command(sid, ["x"], max_output_bytes=5000)
    assert result.exit_code == 7
    assert result.stdout == "o" * 5001
    assert result.stderr == "e" * 5001
    assert agent.left == {STDOUT: b"", STDERR: b""}


@pytest.mark.parametrize("limit, kept", [(0, 1), (5000, 5001), (None, 200_000)])
def test_merged_output_shares_one_cap(limit, kept):
    agent = _StreamingAgent(stdout=b"o" * 100_000, stderr=b"e" * 100_000)
    backend, sid, meta = _running_with_config(agent)
    _, stdout, stderr = backend._run(
        sid, meta, {"args": ["x"], "env": []}, merge=True, max_bytes=limit
    )
    assert (len(stdout), stderr) == (kept, b"")


def test_a_read_over_its_cap_kills_the_cat(monkeypatch):
    agent = _StreamingAgent(endless=True)
    backend, sid, _ = _running_with_config(agent)
    monkeypatch.setattr(backend, "_kill_command", lambda *a: agent.killed.set())
    with pytest.raises(SandboxFileTooLargeError, match="larger than 9000 bytes"):
        backend.read_file(sid, "/dev/zero", max_bytes=9000)
    assert agent.killed.is_set()


def test_a_file_of_exactly_the_cap_is_read():
    agent = _StreamingAgent(stdout=b"x" * 9000)
    agent.wait_process = lambda *a: 0
    backend, sid, _ = _running_with_config(agent)
    assert backend.read_file(sid, "/f", max_bytes=9000) == b"x" * 9000


def test_negative_byte_limits_are_refused():
    backend, sid, _ = _running_with_config(_FakeAgent())
    with pytest.raises(ValueError, match="max_output_bytes"):
        backend.exec_command(sid, ["true"], max_output_bytes=-1)
    with pytest.raises(ValueError, match="max_bytes"):
        backend.read_file(sid, "/f", max_bytes=-1)


def test_starting_the_container_is_bounded_by_the_creates_timeout(tmp_path):
    """Each of the agent's calls has a time limit of its own, longer than a
    create may take, so past the create's deadline the connection is closed
    under the call still going."""
    from ray.experimental.sandbox.exceptions import SandboxTimeoutError

    closed = threading.Event()

    class _Agent(_FakeAgent):
        def create_sandbox(self, hostname, sandbox_id, storages):
            pass

        def create_container(self, *args, **kwargs):
            closed.wait(10)
            raise TtrpcConnectionError("closed by the client")

        def close(self):
            closed.set()

    agent = _Agent()
    backend, sid, _ = _running(agent)
    backend._connect_agent = lambda *a: agent
    start = time.monotonic()
    with pytest.raises(SandboxTimeoutError, match="didn't start its container"):
        backend._boot_workload(
            SandboxConfig(image="x", backend="cloud-hypervisor", timeout_seconds=1),
            sid,
            str(tmp_path),
            None,
            None,
            {"mounts": []},
            types.SimpleNamespace(
                guest_storages=lambda: [],
                guest_spec=lambda spec: spec,
                guest_root="/run/kata-containers/shared/containers/rootfs",
            ),
            time.monotonic() + 0.3,
        )
    assert time.monotonic() - start < 5


def test_export_writes_out_the_guests_cached_writes_first(tmp_path):
    agent = _FakeAgent()
    backend, sid, meta = _running(agent)
    order = []

    class _Rootfs:
        def export_upper(self, out, timeout):
            order.append(list(agent.calls))

    meta["rootfs"] = _Rootfs()
    backend.export_rootfs_changes(sid, str(tmp_path / "out.tar"))
    assert order == [[("pause", "sandbox"), ("exec", "ray-system", "/usr/bin/sync")]]
    assert agent.calls[-1] == ("resume", "sandbox")


def test_an_old_vms_failure_doesnt_stop_its_restored_replacement(monkeypatch):
    """A restore in place replaces a sandbox's VM and its agent. Calls that
    fail on the old one, such as a command's in another thread, stop nothing,
    during the restore or after, even one that started on the old agent while
    the restore ran and failed once it was done."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    stopped = []
    monkeypatch.setattr(vmb, "_stop_vmm", lambda proc, api: stopped.append(proc))
    old, new = _FakeAgent(), _FakeAgent()
    backend, sid, meta = _running(old)

    class _Serial:
        def close(self):
            stopped.append("serial")

    meta.update(proc="new", root_dir="/nowhere", serial=_Serial())
    meta["restoring"] = True
    backend._mark_gone(sid, old)
    backend._mark_gone(sid)
    assert backend.get_status(sid) == SandboxStatus.RUNNING
    meta["agent"] = new
    meta["restoring"] = False
    backend._mark_gone(sid, old)  # A failure on the old VM, reported late.
    assert not stopped and not meta.get("gone")
    backend._mark_gone(sid, new)
    assert stopped == ["new", "serial"] and meta["gone"]


def test_a_checkpoint_resumes_the_vm_before_finishing_its_memory_file(
    tmp_path, monkeypatch
):

    api = _FakeAPI()
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, api)
    seen = []
    finish = backend.vmm.finish_snapshot
    monkeypatch.setattr(
        backend.vmm,
        "finish_snapshot",
        lambda *a: (seen.append(list(api.calls)), finish(*a))[1],
    )
    backend.checkpoint_sandbox(sid, checkpoint_path=str(tmp_path / "c1"))
    assert seen == [["pause", "snapshot", "resume"]]
    assert api.calls == ["pause", "snapshot", "resume"]


@pytest.mark.parametrize("leave_running", [True, False])
def test_a_checkpoint_holds_up_pauses_only_while_its_vm_is_paused(
    tmp_path, monkeypatch, leave_running
):
    """Once a checkpoint's VM runs again, a pause, or a timed-out command's
    kill, doesn't wait for the rest of the checkpoint, such as compressing
    its memory file. A VM left paused for the sandbox's delete still holds
    them up."""
    api = _FakeAPI()
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, api)
    meta = backend._sandbox_metadata[sid]
    meta["agent"] = _FakeAgent()
    monkeypatch.setattr(backend, "delete_sandbox", lambda sandbox_id: None)
    finishing, finish = threading.Event(), threading.Event()
    finish_snapshot = backend.vmm.finish_snapshot

    def finish_later(*args):
        finishing.set()
        finish.wait(5)
        return finish_snapshot(*args)

    monkeypatch.setattr(backend.vmm, "finish_snapshot", finish_later)
    checkpoint = threading.Thread(
        target=backend.checkpoint_sandbox,
        args=(sid, str(tmp_path / "ckpt")),
        kwargs={"leave_running": leave_running},
    )
    checkpoint.start()
    assert finishing.wait(5)
    pause = threading.Thread(target=backend.pause_sandbox, args=(sid,))
    pause.start()
    pause.join(0.5)
    assert pause.is_alive() is not leave_running
    finish.set()
    checkpoint.join(5)
    pause.join(5)
    assert not checkpoint.is_alive() and not pause.is_alive()
    assert meta["status"] == SandboxStatus.PAUSED


def test_a_checkpoint_during_a_kill_is_restored_thawed(tmp_path, monkeypatch):
    """A command's kill can outlast its exec's timeout, holding the container
    frozen while the next call checkpoints the sandbox. The kill's thaw waits
    for the VM to run again, and the checkpoint records the container frozen,
    so a restore thaws its copy, which no kill will."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    events = []

    class _API(_FakeAPI):
        def pause(self, timeout=10.0):
            super().pause(timeout)
            events.append("vm paused")
            # The kill finishes now, and thaws the container.
            thaw.start()
            time.sleep(0.2)

        def resume(self, timeout=10.0):
            events.append("vm resumed")
            super().resume(timeout)

    class _Agent(_FakeAgent):
        def resume_container(self, container_id, timeout=None):
            events.append("thawed")
            super().resume_container(container_id, timeout)

    api = _API()
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, api)
    meta = backend._sandbox_metadata[sid]
    meta["agent"] = _Agent()
    backend._freeze(meta)  # The kill's hold.
    thaw = threading.Thread(target=backend._thaw, args=(meta,))
    path = str(tmp_path / "ckpt")
    backend.checkpoint_sandbox(sid, checkpoint_path=path)
    thaw.join(5)
    assert events == ["vm paused", "vm resumed", "thawed"]
    with open(os.path.join(path, "manifest.json")) as f:
        manifest = json.load(f)
    assert manifest["vm"]["frozen"] and not manifest["vm"]["paused"]

    # A restore of it, into a fake VM.
    copy = _FakeAgent()

    class _Rootfs:
        def __init__(self, root_dir, image, spec):
            self.files_dir = os.path.join(root_dir, "share", "files")
            os.makedirs(self.files_dir)

        restore_files = RootfsLayout.restore_files

        def restore_upper(self, archive):
            pass

    class _Serial:
        def __init__(self, root_dir):
            pass

        def close(self):
            pass

    monkeypatch.setattr(vmb, "_VM_DIR", str(tmp_path / "vm"))
    monkeypatch.setattr(vmb, "find_assets", lambda *args: None)
    monkeypatch.setattr(vmb, "check_kvm", lambda *args: None)
    monkeypatch.setattr(backend, "rootfs_class", _Rootfs)
    monkeypatch.setattr(vmb, "_SerialLog", _Serial)
    monkeypatch.setattr(vmb, "_record_vmm", lambda *a: None)
    images = backend._image_manager
    monkeypatch.setattr(images, "pull_image", lambda *a, **k: "/images/busybox")
    monkeypatch.setattr(images, "get_workdir", lambda image: None, raising=False)
    monkeypatch.setattr(backend, "_maybe_reclaim_unowned_bundles", lambda: None)
    monkeypatch.setattr(backend, "_container_spec", lambda *a: {"mounts": []})
    staged = []

    def stage(checkpoint, root_dir, *args):
        # A compressed checkpoint's decompressed memory, in the new bundle.
        staged.append(os.path.join(root_dir, "snapshot"))
        os.makedirs(staged[-1])
        (pathlib.Path(staged[-1]) / "memory-ranges").write_bytes(b"memory")
        return staged[-1]

    monkeypatch.setattr(backend, "_stage_snapshot", stage)
    vmm = types.SimpleNamespace(pid=0, poll=lambda: None)
    monkeypatch.setattr(backend, "_launch", lambda *a, **k: (vmm, api))
    monkeypatch.setattr(backend, "_connect_restored", lambda *a: copy)
    restored = backend._provision(
        meta["config"],
        None,
        functools.partial(backend._restore_new_vm, vmb._RestoreFrom(path, manifest)),
        action="restore",
    )
    backend._sandbox_metadata[restored]["owner_file"].close()
    assert copy.calls == [("resume", "sandbox")]
    # Its guest runs, so its staged copy is gone, and the checkpoint stays
    # for other restores.
    assert staged and not os.path.exists(staged[0])
    assert os.path.isfile(os.path.join(path, "manifest.json"))


@pytest.mark.parametrize(
    "env, cpu, expected",
    [(None, 0, 2), ("6", 0, 6), ("100", 0, 8), (None, 3, 3), (None, 12, 8)],
)
def test_vm_vcpus_default_to_a_few(monkeypatch, env, cpu, expected):
    """A sandbox without a CPU limit gets RAY_SANDBOX_VM_DEFAULT_VCPUS
    vCPUs, two by default, and one with a limit that isn't pinned gets one
    per CPU of it; either way at most one per CPU the worker may use: every
    vCPU slows the guest's boot."""
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: set(range(8)))
    if env is None:
        monkeypatch.delenv("RAY_SANDBOX_VM_DEFAULT_VCPUS", raising=False)
    else:
        monkeypatch.setenv("RAY_SANDBOX_VM_DEFAULT_VCPUS", env)
    assets = VmAssets("/k/cloud-hypervisor", "/k/vmlinux", image="/k/guest.img")
    argv = CloudHypervisorSandboxBackend._boot_command(
        assets,
        SandboxConfig(image="busybox:latest", backend="cloud-hypervisor", cpu=cpu),
        "/b",
        [],
        "/b/virtiofs.sock",
    )
    assert argv[argv.index("--cpus") + 1] == f"boot={expected}"


def test_a_config_built_for_another_backend_is_checked_and_relabeled(monkeypatch):
    """A config built without naming a backend is gVisor's. Created on this
    backend, it must pass this backend's refusals, and its checkpoints must
    name this backend, which restores them."""
    backend = CloudHypervisorSandboxBackend(image_manager=_RecordingImageManager())
    provisioned = []
    monkeypatch.setattr(backend, "_check_host_requirements", lambda config: None)
    monkeypatch.setattr(backend, "_check_dns_reachable", lambda *a: None)
    monkeypatch.setattr(
        backend, "_provision", lambda config, *a, **k: provisioned.append(config)
    )
    config = SandboxConfig(image="busybox:latest")
    backend.create_sandbox(config)
    assert provisioned[0].backend == "cloud-hypervisor"
    assert config.backend == "gvisor"
    for refused, match in [
        (SandboxConfig(image="busybox:latest", network="host"), "network='host'"),
        (SandboxConfig(image="busybox:latest", disk="1Gi"), "disk"),
    ]:
        with pytest.raises(ValueError, match=match):
            backend.create_sandbox(refused)
    assert len(provisioned) == 1


def test_a_built_in_backends_name_has_one_spelling():
    """A checkpoint records the name, and a restore compares it with the
    restoring backend's."""
    config = SandboxConfig(image="busybox:latest", backend=" Cloud-Hypervisor ")
    assert config.backend == "cloud-hypervisor"


def test_a_bad_default_vcpu_count_is_refused(monkeypatch):
    from ray.experimental.sandbox.exceptions import SandboxCreationError

    monkeypatch.setenv("RAY_SANDBOX_VM_DEFAULT_VCPUS", "0")
    assets = VmAssets("/k/cloud-hypervisor", "/k/vmlinux", image="/k/guest.img")
    with pytest.raises(SandboxCreationError, match="RAY_SANDBOX_VM_DEFAULT_VCPUS"):
        CloudHypervisorSandboxBackend._boot_command(
            assets,
            SandboxConfig(image="busybox:latest", backend="cloud-hypervisor"),
            "/b",
            [],
            "/b/virtiofs.sock",
        )


def test_a_node_default_memory_below_the_floor_is_refused(monkeypatch):
    from ray.experimental.sandbox.exceptions import SandboxCreationError

    monkeypatch.setenv("RAY_SANDBOX_VM_DEFAULT_MEMORY", "128Mi")
    assets = VmAssets("/k/cloud-hypervisor", "/k/vmlinux", image="/k/guest.img")
    with pytest.raises(SandboxCreationError, match="RAY_SANDBOX_VM_DEFAULT_MEMORY"):
        CloudHypervisorSandboxBackend._boot_command(
            assets,
            SandboxConfig(image="busybox:latest", backend="cloud-hypervisor"),
            "/b",
            [],
            "/b/virtiofs.sock",
        )


@pytest.mark.parametrize("shell", [True, False])
def test_write_file_goes_through_a_shell_then_tee(monkeypatch, shell):
    """cat in a shell writes a file in big writes and echoes nothing back;
    an image without a shell gets tee."""
    backend, sid, meta = _running(_FakeAgent())
    meta.update(spec={"process": {"env": []}}, cwd="/")
    runs = []

    def run(sandbox_id, meta, process, stdin=None, timeout=None, keep_stdout=True):
        runs.append((process["args"], keep_stdout))
        return (0 if shell or process["args"][0] == "tee" else 128), b"", b""

    monkeypatch.setattr(backend, "_run", run)
    backend.write_file(sid, "/tmp/f", b"data")
    assert runs[0] == (["/bin/sh", "-c", 'cat > "$1"', "sh", "/tmp/f"], True)
    if shell:
        assert len(runs) == 1
    else:
        assert runs[1] == (["tee", "--", "/tmp/f"], False)


def test_vm_layers_on_an_overlay_are_refused_up_front(tmp_path, monkeypatch):
    """The error names the directory to mount a local filesystem on: the one
    that holds the VM bundles, not all of /tmp/ray."""
    from ray.experimental.sandbox._internal import overlayfs
    from ray.experimental.sandbox.exceptions import SandboxCreationError

    assert overlayfs._unescape_mount_point(r"/a\040b\134c") == "/a b\\c"
    bundles = tmp_path / "vm"
    bundle = bundles / "ray-sandbox-000000000001"
    layers = bundle / "rootfs-layers"
    monkeypatch.setattr(overlayfs, "_filesystem_type", lambda path: "overlay")
    with pytest.raises(SandboxCreationError) as refused:
        overlayfs._check_upper_filesystem(str(layers), str(bundle))
    assert f"at {bundles}," in str(refused.value)
    assert "emptyDir" in str(refused.value)
    monkeypatch.setattr(overlayfs, "_filesystem_type", lambda path: "ext4")
    overlayfs._check_upper_filesystem(str(layers), str(bundle))


def test_a_volume_on_the_vm_bundles_is_enough_on_an_overlay_root(tmp_path, monkeypatch):
    """In a container whose root, /tmp/ray included, is an overlay, a local
    filesystem mounted on /tmp/ray/sandbox/vm alone holds the VM layers: the
    check reads the mount that holds the layers themselves."""
    import functools

    from ray.experimental.sandbox._internal import overlayfs
    from ray.experimental.sandbox.exceptions import SandboxCreationError

    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text(
        "22 1 0:20 / / rw,relatime - overlay overlay rw,lowerdir=/l,upperdir=/u\n"
        "30 22 8:1 /var/lib/kubelet/pods/p/volumes/kubernetes.io~empty-dir/vm "
        "/tmp/ray/sandbox/vm rw,relatime - ext4 /dev/sda1 rw\n"
    )
    fstype = functools.partial(overlayfs._filesystem_type, mountinfo=str(mountinfo))
    bundle = "/tmp/ray/sandbox/vm/ray-sandbox-000000000001"
    assert fstype(bundle + "/rootfs-layers") == "ext4"
    assert fstype("/tmp/ray/sandbox/images/busybox") == "overlay"
    # A mount point holds only the paths below it, not its namesakes.
    assert fstype("/tmp/ray/sandbox/vmx/rootfs-layers") == "overlay"
    monkeypatch.setattr(overlayfs, "_filesystem_type", fstype)
    overlayfs._check_upper_filesystem(bundle + "/rootfs-layers", bundle)
    with pytest.raises(SandboxCreationError, match="/tmp/ray/sandbox/elsewhere,"):
        overlayfs._check_upper_filesystem(
            "/tmp/ray/sandbox/elsewhere/ray-sandbox-000000000001/rootfs-layers",
            "/tmp/ray/sandbox/elsewhere/ray-sandbox-000000000001",
        )


def test_a_default_vm_checkpoint_goes_next_to_the_bundles(tmp_path, monkeypatch):
    """Without a path, a VM checkpoint goes under the bundles' directory, on
    the filesystem a node mounts there, so it's written in place rather than
    copied; and reclaim passes, which take only bundles, leave it alone."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    vm_dir = tmp_path / "vm"
    vm_dir.mkdir()
    monkeypatch.setattr(vmb, "_VM_DIR", str(vm_dir))
    monkeypatch.setattr(vmb, "_VM_CHECKPOINTS_DIR", str(vm_dir / "checkpoints"))
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, _FakeAPI())

    def copied(*args):
        raise AssertionError("a default checkpoint shouldn't be staged and copied")

    monkeypatch.setattr(vmb, "_copy_checkpoint", copied)
    path = str(backend.checkpoint_sandbox(sid)["checkpoint_path"])
    assert os.path.dirname(path) == str(vm_dir / "checkpoints")
    assert os.path.basename(path).startswith(sid + "-")
    assert os.path.isfile(os.path.join(path, "manifest.json"))
    assert backend._reclaim_unowned_bundles() == []
    assert os.path.isfile(os.path.join(path, "manifest.json"))


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))


# --- Review fixes (2026-12-26): bundle files, exec starts, logs ---------------


def _layout_with(files_dir):
    """A rootfs layout, of which only the bundle files matter."""
    return types.SimpleNamespace(files_dir=str(files_dir))


@pytest.mark.parametrize("kind", ["symlink", "fifo", "directory", "missing"])
def test_a_checkpoint_never_follows_the_guests_files(tmp_path, kind):
    """A compromised guest can put anything in the share's files directory. A
    symlink there names a file of the host's, whose contents would reach the
    checkpoint and the sandboxes restored from it."""
    secret = tmp_path / "host-secret"
    secret.write_text("the host's")
    files = tmp_path / "files"
    files.mkdir()
    hosts = files / "hosts"
    if kind == "symlink":
        hosts.symlink_to(secret)
    elif kind == "fifo":
        os.mkfifo(hosts)  # Opened to read, it would wait for a writer.
    elif kind == "directory":
        hosts.mkdir()
    (files / "planted").symlink_to(tmp_path)
    saved = tmp_path / "saved"
    RootfsLayout.save_files(_layout_with(files), str(saved))
    assert os.listdir(saved) == []
    # Nor does a restore, of a checkpoint that holds one.
    fresh = tmp_path / "fresh"
    fresh.mkdir()
    (fresh / "hosts").write_text("new")
    RootfsLayout.restore_files(_layout_with(fresh), str(files))
    assert (fresh / "hosts").read_text() == "new"


def test_a_checkpoint_never_follows_the_files_directory_itself(tmp_path):
    host = tmp_path / "host"
    host.mkdir()
    (host / "hosts").write_text("the host's")
    (tmp_path / "files").symlink_to(host)
    saved = tmp_path / "saved"
    RootfsLayout.save_files(_layout_with(tmp_path / "files"), str(saved))
    assert os.listdir(saved) == []


def test_a_checkpoint_keeps_the_sandboxs_hosts_file(tmp_path):
    files, saved, fresh = (tmp_path / name for name in ("files", "saved", "fresh"))
    files.mkdir()
    fresh.mkdir()
    (files / "hosts").write_text("10.0.0.1 db\n")
    (files / "hosts").chmod(0o640)
    (files / "resolv.conf").write_text("nameserver 1.1.1.1\n")
    (fresh / "hosts").write_text("a longer file that it replaces\n")
    RootfsLayout.save_files(_layout_with(files), str(saved))
    RootfsLayout.restore_files(_layout_with(fresh), str(saved))
    assert (fresh / "hosts").read_text() == "10.0.0.1 db\n"
    assert (fresh / "hosts").stat().st_mode & 0o777 == 0o640
    # Which comes from the restored sandbox's own dns.
    assert os.listdir(saved) == ["hosts"]


class _StuckAgent(_FakeAgent):
    """A guest too busy to answer anything within its caller's timeout."""

    def __init__(self):
        super().__init__(block=threading.Event())
        self.start_timeouts = []

    def exec_process(self, container_id, exec_id, process, timeout=None):
        if container_id != "sandbox":
            threading.Event().wait()
        self.start_timeouts.append(timeout)
        time.sleep(timeout)
        raise TimeoutError("ExecProcess got no response")


def test_an_execs_timeout_covers_its_start(monkeypatch):
    """The caller's timeout counts from the call, not from when a busy guest
    gets to start the command, and cleaning up after it is bounded once, not
    once per step."""
    from ray.experimental.sandbox.backend.vm import backend as vmb
    from ray.experimental.sandbox.exceptions import SandboxTimeoutError

    monkeypatch.setattr(vmb, "_EXEC_KILL_SECONDS", 0.5)
    agent = _StuckAgent()
    backend, sid, meta = _running(agent)
    start = time.monotonic()
    with pytest.raises(SandboxTimeoutError, match="timed out after 0.3 seconds"):
        backend._run(sid, meta, {"args": ["sleep"], "env": []}, timeout=0.3)
    assert time.monotonic() - start < 2
    assert agent.start_timeouts[0] <= 0.3


def test_a_server_side_deadline_is_a_timeout():
    """The agent's ttRPC server gives a call up at the deadline sent with it,
    and its answer may come before the client's own clock runs out. It isn't
    a command that couldn't start."""

    def handler(server, stream_id, request):
        server.send(stream_id, ttrpc_pb2.Response(status=ttrpc_pb2.Status(code=4)))

    client, _ = _client(handler)
    try:
        with pytest.raises(TimeoutError):
            client.call(
                "s", "ExecProcess", ttrpc_pb2.Request(), ttrpc_pb2.Request, timeout=30
            )
    finally:
        client.close()


def _exec_during_checkpoint(tmp_path, monkeypatch, api, timeout=None):
    """Start a command while the checkpointed VM is paused, and return what
    ran, in order, and the command's outcome or error."""
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, api)
    meta = backend._sandbox_metadata[sid]
    events, outcome = [], []

    class _Agent(_FakeAgent):
        def exec_process(self, container_id, exec_id, process, timeout=None):
            events.append("exec")
            super().exec_process(container_id, exec_id, process, timeout)

    meta["agent"] = _Agent()

    def execute():
        try:
            outcome.append(
                backend._run(sid, meta, {"args": ["true"], "env": []}, timeout=timeout)
            )
        except Exception as err:
            outcome.append(err)

    command = threading.Thread(target=execute)
    snapshot, resume = api.snapshot, api.resume

    def slow_snapshot(directory, timeout=30.0):
        command.start()
        time.sleep(0.4)
        events.append("saved")
        snapshot(directory, timeout)

    def recorded_resume(timeout=10.0):
        events.append("resumed")
        resume(timeout)

    api.snapshot, api.resume = slow_snapshot, recorded_resume
    try:
        backend.checkpoint_sandbox(sid, checkpoint_path=str(tmp_path / "ckpt"))
    except Exception as err:
        events.append(type(err).__name__)
    command.join(5)
    assert not command.is_alive()
    return events, outcome[0]


def test_an_exec_during_a_checkpoint_waits_for_the_vm_to_run(tmp_path, monkeypatch):
    events, outcome = _exec_during_checkpoint(tmp_path, monkeypatch, _FakeAPI())
    assert events == ["saved", "resumed", "exec"]
    assert outcome[0] == 0


def test_an_exec_after_a_failed_checkpoint_still_starts(tmp_path, monkeypatch):
    api = _FakeAPI(snapshot_error=OSError("no space left"))
    events, outcome = _exec_during_checkpoint(tmp_path, monkeypatch, api)
    assert sorted(events) == ["SandboxError", "exec", "resumed", "saved"]
    assert events.index("exec") > events.index("resumed")
    assert outcome[0] == 0


def test_an_exec_times_out_while_it_waits_for_a_checkpoint(tmp_path, monkeypatch):
    from ray.experimental.sandbox.exceptions import SandboxTimeoutError

    events, outcome = _exec_during_checkpoint(
        tmp_path, monkeypatch, _FakeAPI(), timeout=0.1
    )
    assert events == ["saved", "resumed"]  # It never reached the guest.
    assert isinstance(outcome, SandboxTimeoutError)


def test_an_exec_waits_out_a_restore_in_place(tmp_path, monkeypatch):
    """Where a paused VM can't resume, the command starts in the VM that
    replaces it, not in the one that's gone."""
    api = _FakeAPI(resume_error=OSError("clock"))
    new = _FakeAgent()

    def restore(self, sandbox_id, meta, checkpoint):
        time.sleep(0.2)
        meta["agent"].close()
        meta["agent"] = new

    monkeypatch.setattr(CloudHypervisorSandboxBackend, "_restore_in_place", restore)
    events, outcome = _exec_during_checkpoint(tmp_path, monkeypatch, api)
    assert "exec" not in events
    assert ("exec", "sandbox", "true") in new.calls
    assert outcome[0] == 0


def test_a_checkpoint_waits_for_a_command_that_is_starting(tmp_path, monkeypatch):
    """Pausing the VM under a start would time it out."""
    api = _FakeAPI()
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, api)
    meta = backend._sandbox_metadata[sid]
    events, starting = [], threading.Event()

    class _Agent(_FakeAgent):
        def exec_process(self, container_id, exec_id, process, timeout=None):
            starting.set()
            time.sleep(0.3)
            events.append("started")

    pause = api.pause
    api.pause = lambda timeout=10.0: (events.append("paused"), pause(timeout))
    meta["agent"] = _Agent()
    command = threading.Thread(
        target=backend._run, args=(sid, meta, {"args": ["true"], "env": []})
    )
    command.start()
    assert starting.wait(5)
    backend.checkpoint_sandbox(sid, checkpoint_path=str(tmp_path / "ckpt"))
    command.join(5)
    assert events == ["started", "paused"]


def test_the_vmm_log_is_capped(tmp_path):
    """A guest can have virtiofsd warn as often as it likes. The writers keep
    their append-only file, which keeps its end."""
    from ray.experimental.sandbox.backend.vm import backend as vmb

    path = tmp_path / "vmm.log"
    with open(path, "ab", buffering=0) as writer:
        writer.write(b"x" * 300_000 + b"why it failed\n")
        vmb._cap_log(str(path), 1 << 20)
        assert path.stat().st_size > 300_000  # Under its cap, it's left alone.
        vmb._cap_log(str(path), 200_000)
        assert path.stat().st_size <= vmb._SERIAL_TAIL_BYTES
        writer.write(b"and after\n")
    assert path.read_bytes().endswith(b"why it failed\nand after\n")
    vmb._cap_log(str(tmp_path / "missing"), 1)


@pytest.mark.parametrize(
    "layout",
    [
        [],
        [(0, b"start")],
        [(5 << 20, b"a" * (3 << 19)), (40 << 20, b"end")],
    ],
    ids=["all holes", "start", "scattered"],
)
def test_compressed_memory_skips_holes(tmp_path, layout):
    """A VM's RAM is mostly never populated, so neither the compressing nor
    the restore goes through all of it."""
    from ray.experimental.sandbox.backend.vm import snapshot

    size = 64 << 20
    state = tmp_path / "state"
    state.mkdir()
    with open(state / snapshot.MEMORY, "wb") as f:
        for offset, data in layout:
            f.seek(offset)
            f.write(data)
        f.truncate(size)
    original = (state / snapshot.MEMORY).read_bytes()
    name = snapshot.finish_memory(str(state), "flate-best-speed")
    # Compressed zeros alone would take over 60 KB.
    assert (state / name).stat().st_size < 20_000
    restored = tmp_path / "restored"
    snapshot._decompress_sparse(str(state / name), str(restored))
    assert restored.read_bytes() == original
    assert restored.stat().st_blocks * 512 <= 4 << 20


def test_a_damaged_compressed_memory_file_is_refused(tmp_path):
    import gzip

    from ray.experimental.sandbox.backend.vm import snapshot

    for content in (b"not json\n", b"{}\n", b'{"size": 9, "extents": [[0, 9]]}\nabc'):
        path = tmp_path / "memory.gz"
        path.write_bytes(gzip.compress(content))
        with pytest.raises(snapshot.SnapshotFormatError):
            snapshot._decompress_sparse(str(path), str(tmp_path / "out"))


def test_the_hypervisors_memory_overhead_is_what_ray_reserves():
    assert (
        cloud_hypervisor_vmm.CloudHypervisorVmm.memory_overhead_bytes
        == registry.BACKEND_MEMORY_OVERHEAD_BYTES["cloud-hypervisor"]
    )


def test_the_guest_drops_its_cached_inodes_past_a_bound(tmp_path):
    """The system container's init, on files that stand in for the kernel's:
    each inode the guest caches pins memory on the node, outside its own."""
    from ray.experimental.sandbox.backend.vm import system_container

    inodes, drops = tmp_path / "inode-nr", tmp_path / "drop_caches"
    inodes.write_text("150\t10\n")
    script = system_container.INIT_SCRIPT
    for path, stand_in in (
        ("/tmp/tick", tmp_path / "tick"),
        ("/proc/sys/fs/inode-nr", inodes),
        ("> /proc/sys/vm/drop_caches", f">> {drops}"),
        ("-t 0.5", "-t 0.02"),
    ):
        assert path in script
        script = script.replace(path, str(stand_in))

    def dropped():
        return len(drops.read_text().split()) if drops.exists() else 0

    def wait_for_drops(count):
        deadline = time.monotonic() + 10
        while dropped() < count:
            assert time.monotonic() < deadline, dropped()
            time.sleep(0.01)
        time.sleep(0.2)
        assert dropped() == count

    init = subprocess.Popen(["bash", "-c", script, "ray-system", "200"])
    try:
        time.sleep(0.3)
        assert dropped() == 0
        # All in use, so a drop frees none of them: it isn't repeated until
        # there are half as many again.
        inodes.write_text("300\t0\n")
        wait_for_drops(1)
        inodes.write_text("440\t0\n")
        time.sleep(0.2)
        assert dropped() == 1
        inodes.write_text("460\t0\n")
        wait_for_drops(2)
        # Back under the bound, the bound holds again.
        inodes.write_text("100\t0\n")
        time.sleep(0.2)
        inodes.write_text("210\t0\n")
        wait_for_drops(3)
    finally:
        init.kill()
        init.wait()


@pytest.mark.parametrize("held, drops", [(100, False), (50_000, True)])
def test_a_checkpoint_drops_many_cached_inodes_first(
    tmp_path, monkeypatch, held, drops
):
    """A checkpoint and its restore go through them one by one. A few cost
    less than the next commands would lose with them."""
    api = _FakeAPI()
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, api)
    meta = backend._sandbox_metadata[sid]
    meta["agent"] = agent = _FakeAgent()
    monkeypatch.setattr(meta["rootfs"], "held_inodes", lambda: held, raising=False)
    pause = api.pause
    before_pause = []
    api.pause = lambda timeout=10.0: (before_pause.extend(agent.calls), pause(timeout))
    backend.checkpoint_sandbox(sid, checkpoint_path=str(tmp_path / "ckpt"))
    assert (("exec", "ray-system", "/usr/bin/bash") in before_pause) == drops


def test_a_guest_too_busy_to_drop_its_inodes_is_checkpointed(tmp_path, monkeypatch):
    from ray.experimental.sandbox.backend.vm import backend as vmb

    monkeypatch.setattr(vmb, "_DROP_SECONDS", 0.2)
    api = _FakeAPI()
    backend, sid, _ = _checkpointable(tmp_path, monkeypatch, api)
    meta = backend._sandbox_metadata[sid]
    release = threading.Event()
    meta["agent"] = _FakeAgent(block=release)
    monkeypatch.setattr(meta["rootfs"], "held_inodes", lambda: 10**6, raising=False)
    try:
        backend.checkpoint_sandbox(sid, checkpoint_path=str(tmp_path / "ckpt"))
    finally:
        release.set()
    assert api.calls == ["pause", "snapshot", "resume"]
