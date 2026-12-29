"""``GuestAgent`` for kata-agent, the init of Kata Containers' guest image.

kata-agent serves ttRPC on vsock port 1024. It builds containers inside the
guest from OCI specs (protobuf ``Spec`` messages, converted here from the
dicts ``ImageManager`` writes) and runs their processes, with each stream
read and written through its own call.

As Kata's runtime does, the agent mounts the filesystems the sandbox's root
filesystem layout names (``GuestStorage``), such as the VM's virtio-fs share,
and a container runs on a root filesystem already there.
"""

import ipaddress
import time
from typing import Any, Callable, Dict, Optional, Sequence

from ray.experimental.sandbox.backend.vm._proto import kata_agent_pb2 as pb
from ray.experimental.sandbox.backend.vm.agent import (
    STDERR,
    STDOUT,
    GuestAgent,
    GuestNetwork,
    GuestStorage,
)
from ray.experimental.sandbox.backend.vm.launch import AGENT_VSOCK_PORT
from ray.experimental.sandbox.backend.vm.transport import AgentTransport
from ray.experimental.sandbox.backend.vm.ttrpc import (
    CODE_NOT_FOUND,
    TtrpcClient,
    TtrpcConnectionError,
    TtrpcError,
)

AGENT_SERVICE = "grpc.AgentService"
HEALTH_SERVICE = "grpc.Health"

# The agent's ReadStdout returns at most this much per call; a ttRPC frame
# holds 4 MiB.
_READ_CHUNK = 1 << 20
_WRITE_CHUNK = 1 << 20

# Spec fields that would change what the container is allowed to do, which
# this conversion doesn't carry. A spec with one is refused rather than
# booted without it.
_UNSUPPORTED_LINUX_FIELDS = ("seccomp", "devices", "uidMappings", "gidMappings")

# RT_SCOPE_LINK: a route to hosts on the link itself.
_SCOPE_LINK = 253

# How kata-agent refuses to freeze a frozen container and to thaw a running
# one, which leaves each as asked (code INTERNAL, in Kata 4.4).
_ALREADY_PAUSED = "current status is: Paused"
_NOT_PAUSED = "not paused"
# How long a freeze or thaw waits for the agent by default.
_PAUSE_TIMEOUT_SECONDS = 30.0
# How long starting a process waits for the agent by default.
_EXEC_TIMEOUT_SECONDS = 30.0


def process_to_proto(process: Dict[str, Any]) -> pb.Process:
    """Convert an OCI ``process`` object to kata-agent's ``Process``.

    Args:
        process: The OCI process, as in config.json.

    Returns:
        The protobuf message.
    """
    user = process.get("user") or {}
    caps = process.get("capabilities") or {}
    return pb.Process(
        Terminal=bool(process.get("terminal", False)),
        User=pb.User(
            UID=int(user.get("uid", 0)),
            GID=int(user.get("gid", 0)),
            AdditionalGids=[int(g) for g in user.get("additionalGids") or []],
            Username=user.get("username") or "",
        ),
        Args=list(process.get("args") or []),
        Env=list(process.get("env") or []),
        Cwd=process.get("cwd") or "/",
        Capabilities=pb.LinuxCapabilities(
            Bounding=caps.get("bounding") or [],
            Effective=caps.get("effective") or [],
            Inheritable=caps.get("inheritable") or [],
            Permitted=caps.get("permitted") or [],
            Ambient=caps.get("ambient") or [],
        ),
        Rlimits=[
            pb.POSIXRlimit(
                Type=limit["type"], Hard=int(limit["hard"]), Soft=int(limit["soft"])
            )
            for limit in process.get("rlimits") or []
        ],
        NoNewPrivileges=bool(process.get("noNewPrivileges", False)),
        OOMScoreAdj=int(process.get("oomScoreAdj") or 0),
    )


def spec_to_proto(spec: Dict[str, Any]) -> pb.Spec:
    """Convert an OCI runtime spec to kata-agent's ``Spec``.

    ``linux.resources`` isn't carried over: the VM's size and the host cgroup
    around it enforce the sandbox's limits.

    Args:
        spec: The spec, as in config.json.

    Returns:
        The protobuf message.

    Raises:
        ValueError: If the spec uses hooks, or a ``linux`` field (seccomp,
            devices, ID mappings) that this conversion can't carry.
    """
    linux = spec.get("linux") or {}
    unsupported = [
        f"linux.{name}" for name in _UNSUPPORTED_LINUX_FIELDS if linux.get(name)
    ]
    if spec.get("hooks"):
        unsupported.append("hooks")
    if unsupported:
        raise ValueError(
            "backend='cloud-hypervisor' can't apply the OCI spec's "
            f"{', '.join(unsupported)} yet"
        )
    root = spec.get("root") or {}
    return pb.Spec(
        Version=spec.get("ociVersion") or "1.0.0",
        Process=process_to_proto(spec.get("process") or {}),
        Root=pb.Root(Path=root.get("path") or "", Readonly=bool(root.get("readonly"))),
        Hostname=spec.get("hostname") or "",
        Mounts=[
            pb.Mount(
                destination=mount["destination"],
                source=mount.get("source") or "",
                type=mount.get("type") or "",
                options=list(mount.get("options") or []),
            )
            for mount in spec.get("mounts") or []
        ],
        Annotations=dict(spec.get("annotations") or {}),
        Linux=pb.Linux(
            Sysctl=dict(linux.get("sysctl") or {}),
            CgroupsPath=linux.get("cgroupsPath") or "",
            Namespaces=[
                pb.LinuxNamespace(Type=ns["type"], Path=ns.get("path") or "")
                for ns in linux.get("namespaces") or []
            ],
            RootfsPropagation=linux.get("rootfsPropagation") or "",
            MaskedPaths=list(linux.get("maskedPaths") or []),
            ReadonlyPaths=list(linux.get("readonlyPaths") or []),
        ),
    )


class KataAgentClient(GuestAgent):
    """kata-agent over one ttRPC connection.

    Args:
        client: The ttRPC connection to the agent.
    """

    def __init__(self, client: TtrpcClient):
        self._client = client

    @classmethod
    def connect(
        cls,
        transport: AgentTransport,
        deadline: float,
        alive: Optional[Callable[[], bool]] = None,
    ) -> "KataAgentClient":
        """Connect to the agent of a booting VM, once it serves calls.

        Args:
            transport: How the host reaches the VM's guest, from its
                hypervisor's driver.
            deadline: ``time.monotonic()`` value to give up at.
            alive: Returns False once the VM is gone, which ends the wait.

        Returns:
            The client.

        Raises:
            TimeoutError: The agent didn't answer before ``deadline``.
            ConnectionError: The VM stopped first.
        """
        last: Optional[BaseException] = None
        while True:
            sock = transport.connect(AGENT_VSOCK_PORT, deadline, alive=alive)
            agent = cls(TtrpcClient(sock))
            try:
                remaining = max(0.1, deadline - time.monotonic())
                response = agent._client.call(
                    HEALTH_SERVICE,
                    "Check",
                    pb.CheckRequest(),
                    pb.HealthCheckResponse,
                    timeout=min(remaining, 5.0),
                )
                if response.status == pb.HealthCheckResponse.SERVING:
                    return agent
                last = RuntimeError(f"agent health status {response.status}")
            except (TtrpcError, TtrpcConnectionError, TimeoutError) as err:
                last = err
            agent.close()
            if time.monotonic() >= deadline:
                raise TimeoutError(f"kata-agent didn't become healthy: {last}")
            time.sleep(0.05)

    def _call(self, method: str, request, response_type=None, timeout=None):
        from google.protobuf import empty_pb2

        return self._client.call(
            AGENT_SERVICE,
            method,
            request,
            response_type or empty_pb2.Empty,
            timeout=timeout,
        )

    def close(self) -> None:
        self._client.close()

    @property
    def connected(self) -> bool:
        return not self._client.closed

    def version(self) -> str:
        response = self._call(
            "GetGuestDetails",
            pb.GuestDetailsRequest(),
            pb.GuestDetailsResponse,
            timeout=10,
        )
        return response.agent_details.version

    def create_sandbox(
        self, hostname: str, sandbox_id: str, storages: Sequence[GuestStorage]
    ) -> None:
        self._call(
            "CreateSandbox",
            pb.CreateSandboxRequest(
                hostname=hostname,
                sandbox_id=sandbox_id,
                storages=[
                    pb.Storage(
                        driver=storage.driver,
                        source=storage.source,
                        fstype=storage.fstype,
                        options=list(storage.options),
                        mount_point=storage.mount_point,
                    )
                    for storage in storages
                ],
            ),
            timeout=30,
        )

    def set_time(self, seconds: float) -> None:
        whole = int(seconds)
        self._call(
            "SetGuestDateTime",
            pb.SetGuestDateTimeRequest(
                Sec=whole, Usec=int((seconds - whole) * 1_000_000)
            ),
            timeout=10,
        )

    def reseed_random(self, data: bytes) -> None:
        # The agent writes the bytes to /dev/random, credits them, and
        # reseeds the kernel's generator (RNDRESEEDCRNG).
        self._call("ReseedRandomDev", pb.ReseedRandomDevRequest(data=data), timeout=10)

    def configure_network(self, network: GuestNetwork) -> None:
        # The agent finds the link by its MAC, sets its address, MTU and name,
        # and brings it up; then replaces the guest's routes with these: the
        # link's own, and the default one through the gateway.
        self._call(
            "UpdateInterface",
            pb.UpdateInterfaceRequest(
                interface=pb.Interface(
                    name=network.name,
                    hwAddr=network.mac,
                    mtu=network.mtu,
                    IPAddresses=[
                        pb.IPAddress(
                            family=pb.v4,
                            address=network.address,
                            mask=str(network.prefix),
                        )
                    ],
                )
            ),
            pb.Interface,
            timeout=30,
        )
        link = ipaddress.ip_network(f"{network.address}/{network.prefix}", strict=False)
        self._call(
            "UpdateRoutes",
            pb.UpdateRoutesRequest(
                routes=pb.Routes(
                    Routes=[
                        pb.Route(
                            dest=str(link),
                            device=network.name,
                            source=network.address,
                            scope=_SCOPE_LINK,
                            family=pb.v4,
                        ),
                        pb.Route(
                            gateway=network.gateway,
                            device=network.name,
                            family=pb.v4,
                        ),
                    ]
                )
            ),
            pb.Routes,
            timeout=30,
        )

    def create_container(
        self,
        container_id: str,
        spec: Dict[str, Any],
        rootfs: str,
        join_pid_namespace: bool = False,
    ) -> None:
        message = spec_to_proto(spec)
        # The agent binds it to the container's bundle rootfs.
        message.Root.Path = rootfs
        # As Kata's runtime does: the agent adds the container's PID
        # namespace itself, and a second entry would make execs join the
        # wrong one; the container shares the VM's network.
        kept = [
            ns for ns in message.Linux.Namespaces if ns.Type not in ("pid", "network")
        ]
        del message.Linux.Namespaces[:]
        message.Linux.Namespaces.extend(kept)
        self._call(
            "CreateContainer",
            pb.CreateContainerRequest(
                container_id=container_id,
                exec_id=container_id,
                OCI=message,
                # The agent records the first container's PID namespace as the
                # sandbox's, which this joins.
                sandbox_pidns=join_pid_namespace,
            ),
            timeout=60,
        )

    def start_container(self, container_id: str) -> None:
        self._call(
            "StartContainer",
            pb.StartContainerRequest(container_id=container_id),
            timeout=30,
        )

    def exec_process(
        self,
        container_id: str,
        exec_id: str,
        process: Dict[str, Any],
        timeout: Optional[float] = None,
    ) -> None:
        self._call(
            "ExecProcess",
            pb.ExecProcessRequest(
                container_id=container_id,
                exec_id=exec_id,
                process=process_to_proto(process),
            ),
            timeout=_EXEC_TIMEOUT_SECONDS if timeout is None else timeout,
        )

    def read(self, container_id: str, exec_id: str, stream: str) -> bytes:
        method = {STDOUT: "ReadStdout", STDERR: "ReadStderr"}[stream]
        try:
            response = self._call(
                method,
                pb.ReadStreamRequest(
                    container_id=container_id, exec_id=exec_id, len=_READ_CHUNK
                ),
                pb.ReadStreamResponse,
            )
        except TtrpcError as err:
            if err.code == CODE_NOT_FOUND:
                # The process and its streams are gone ("InvalidExecId").
                return b""
            # Anything else isn't the stream's end, which an empty answer
            # is; passing it on keeps it from cutting the output short.
            raise
        return response.data

    def write_stdin(self, container_id: str, exec_id: str, data: bytes) -> None:
        view = memoryview(data)
        while view:
            response = self._call(
                "WriteStdin",
                pb.WriteStreamRequest(
                    container_id=container_id,
                    exec_id=exec_id,
                    data=bytes(view[:_WRITE_CHUNK]),
                ),
                pb.WriteStreamResponse,
            )
            if response.len == 0:
                raise BrokenPipeError("The process's stdin is closed")
            view = view[response.len :]

    def close_stdin(self, container_id: str, exec_id: str) -> None:
        self._call(
            "CloseStdin",
            pb.CloseStdinRequest(container_id=container_id, exec_id=exec_id),
            timeout=10,
        )

    def wait_process(self, container_id: str, exec_id: str) -> int:
        response = self._call(
            "WaitProcess",
            pb.WaitProcessRequest(container_id=container_id, exec_id=exec_id),
            pb.WaitProcessResponse,
        )
        return response.status

    def signal_process(self, container_id: str, exec_id: str, signal: int) -> None:
        self._call(
            "SignalProcess",
            pb.SignalProcessRequest(
                container_id=container_id, exec_id=exec_id, signal=signal
            ),
            timeout=10,
        )

    def pause_container(
        self, container_id: str, timeout: Optional[float] = None
    ) -> None:
        try:
            self._call(
                "PauseContainer",
                pb.PauseContainerRequest(container_id=container_id),
                timeout=timeout or _PAUSE_TIMEOUT_SECONDS,
            )
        except TtrpcError as err:
            if _ALREADY_PAUSED not in err.message:
                raise

    def resume_container(
        self, container_id: str, timeout: Optional[float] = None
    ) -> None:
        try:
            self._call(
                "ResumeContainer",
                pb.ResumeContainerRequest(container_id=container_id),
                timeout=timeout or _PAUSE_TIMEOUT_SECONDS,
            )
        except TtrpcError as err:
            if _NOT_PAUSED not in err.message:
                raise
