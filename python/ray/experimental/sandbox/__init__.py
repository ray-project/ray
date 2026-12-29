from typing import Dict, List, Optional, Union

from ray.actor import ActorHandle
from ray.experimental.sandbox.backend.base import (
    BaseSandboxBackend,
    ExecResult,
    ExecutionResult,
    SandboxStatus,
)
from ray.experimental.sandbox.backend.checkpoint_utils import (
    CheckpointPath,
    get_current_node_id,
    load_checkpoint_manifest,
)
from ray.experimental.sandbox.backend.gvisor import GVisorSandboxBackend
from ray.experimental.sandbox.backend.registry import (
    DEFAULT_BACKEND,
    check_config_before_scheduling,
    checkpoint_handle_info,
    schedule_on_backend_nodes,
)
from ray.experimental.sandbox.config import (
    ALLOW_ALL_CIDRS,
    DEFAULT_PUBLIC_ALLOWLIST,
    DEFAULT_PUBLIC_DNS,
    DOCKER_DEFAULT_CAPABILITIES,
    parse_memory_bytes,
    pop_removed_readonly,
)
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxExecError,
    SandboxFileTooLargeError,
    SandboxNotFoundError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.image_manager import (
    BaseImageManager,
    ImageManager,
    get_default_oci_spec,
)
from ray.experimental.sandbox.placement import image_scheduling_strategy
from ray.experimental.sandbox.runtime import SandboxRuntime
from ray.experimental.sandbox.sandbox import Sandbox
from ray.util.annotations import PublicAPI
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy


@PublicAPI(stability="alpha")
def create(
    image: str,
    cpu: Optional[float] = None,
    memory: Optional[Union[str, int, float]] = None,
    env: Optional[Dict[str, str]] = None,
    workdir: Optional[str] = None,
    ttl_seconds: Optional[int] = None,
    timeout_seconds: float = 30.0,
    rootless: bool = True,
    network: str = "none",
    dns: Optional[List[str]] = None,
    cidr_allowlist: Optional[List[str]] = None,
    capabilities: Optional[List[str]] = None,
    resources: Optional[Dict[str, float]] = None,
    disk: Union[str, int, float] = 0,
    num_gpus: Optional[float] = None,
    backend: Optional[str] = None,
    **kwargs,
) -> ActorHandle:
    """Create a remote sandbox environment managed by a Ray actor.

    Spawns a :class:`~ray.experimental.sandbox.Sandbox` actor on the Ray cluster to manage
    the sandbox lifecycle and returns an :class:`~ray.actor.ActorHandle`. For low-level local
    sandbox management on the current node (e.g., inside custom worker actors), use
    :class:`~ray.experimental.sandbox.runtime.SandboxRuntime` instead. The actor
    prefers the node that ``image`` maps to, so sandboxes of one image share that
    node's image cache; see
    :func:`~ray.experimental.sandbox.image_scheduling_strategy`.

    The sandbox writes to a private copy-on-write overlay over its image.
    Sandboxes that share an image don't see each other's writes, the cached
    image is never modified, and the overlay is discarded with the sandbox.

    Args:
        image: Container image for the sandbox environment.
        cpu: Number of CPU cores allocated to the sandbox.
        memory: Amount of memory allocated to the sandbox (e.g. "1Gi", "512Mi").
            The actor reserves it, and 192 MiB more with
            ``backend="cloud-hypervisor"``, whose hypervisor runs outside the
            sandbox's own memory.
        env: Environment variables to inject into the sandbox.
        workdir: Working directory for commands; None uses the image's
            WORKDIR.
        ttl_seconds: Optional time-to-live in seconds, wall-clock from
            creation (not idle time). None (default) or <= 0 disables it.
        timeout_seconds: Timeout in seconds for sandbox creation.
        rootless: If True, run gVisor in rootless mode.
        network: Network mode ("none", "public", "host", "sandbox"); see
            :class:`~ray.experimental.sandbox.config.SandboxConfig`. "public"
            is the recommended internet-access mode.
        dns: Optional nameserver IPs for the generated /etc/resolv.conf
            (public resolvers by default for "public").
        cidr_allowlist: Optional egress allowlist for network="public": only
            the listed destinations are reachable (plus DNS to the ``dns``
            resolvers). None means the public internet, with internal
            addresses left out as a best effort, and a denylist keeps
            instance metadata and the Kubernetes API service closed whatever
            the list says; see
            :class:`~ray.experimental.sandbox.config.SandboxConfig`.
        capabilities: Linux capabilities, written exactly (None keeps the
            runtime default; ``[]`` means none). Use
            ``DOCKER_DEFAULT_CAPABILITIES`` for Docker parity.
        resources: Custom logical resource requirements.
        disk: Size cap of the root filesystem overlay (e.g. "10Gi"); writes
            past it fail with ENOSPC. Zero (default) means no cap; see
            :class:`~ray.experimental.sandbox.config.SandboxConfig`.
        num_gpus: Number of GPUs to schedule the sandbox actor with. The
            sandbox gets every GPU Ray assigns the actor, exposed through CDI.
            This is the only way to give a sandbox created here GPUs.
        backend: How the sandbox is isolated: "gvisor", "cloud-hypervisor"
            (a microVM with a Linux kernel of its own, which needs /dev/kvm
            and a Kata Containers 4.4 install on the node), "substrate", or a
            ``module:Class`` import path. None (default) uses the actor's
            ``RAY_SANDBOX_BACKEND``, or gVisor; see
            :class:`~ray.experimental.sandbox.runtime.SandboxRuntime`.
            A "cloud-hypervisor" sandbox's actor is scheduled only onto
            nodes labeled ``sandbox.ray.io/cloud-hypervisor=true``, which
            the cluster's operator sets on the nodes that can run VMs, and
            stays pending on a cluster without one. A ``label_selector``
            passed in ``kwargs`` is combined with that label.
        **kwargs: Additional options. The removed ``readonly`` option is
            still recognized: ``readonly=False`` is ignored with a
            deprecation warning, and ``readonly=True`` raises a
            ``ValueError``.

    Returns:
        A Sandbox actor handle.

    Raises:
        ValueError: If a ``label_selector`` in ``kwargs`` asks for another
            value of the label that ``backend`` requires, or if
            ``backend="cloud-hypervisor"`` can't run the sandbox: it doesn't
            support GPUs, ``disk`` or ``network="host"``, and needs at least
            256 MiB of ``memory``. Other backends refuse a configuration in
            the actor.
    """
    # Checked here so that readonly=True fails in the caller, not in the
    # actor's constructor.
    pop_removed_readonly(kwargs)
    actor_opts = {}
    # Separate Ray actor options from Sandbox container configuration
    from ray._common.ray_option_utils import actor_options as _RAY_ACTOR_OPTIONS_SCHEMA

    for key in list(kwargs.keys()):
        if key in _RAY_ACTOR_OPTIONS_SCHEMA:
            actor_opts[key] = kwargs.pop(key)

    # Ray actors default to num_cpu=1 if not set
    if cpu is not None and cpu >= 0:
        actor_opts["num_cpus"] = cpu
    if memory is not None:
        parsed_mem = parse_memory_bytes(memory)
        if parsed_mem is not None and parsed_mem > 0:
            actor_opts["memory"] = parsed_mem
    if num_gpus is not None and num_gpus >= 0:
        actor_opts["num_gpus"] = num_gpus
    if resources:
        actor_opts["resources"] = resources
    check_config_before_scheduling(
        backend,
        image=image,
        cpu=cpu,
        memory=memory,
        rootless=rootless,
        network=network,
        dns=dns,
        cidr_allowlist=cidr_allowlist,
        disk=disk,
        # Which GPUs the actor gets isn't known yet.
        gpu_ids=["0"] if num_gpus else None,
    )
    schedule_on_backend_nodes(actor_opts, backend)
    # A caller's own placement wins, and Ray takes only one of the two.
    if "scheduling_strategy" not in actor_opts and "placement_group" not in actor_opts:
        actor_opts["scheduling_strategy"] = image_scheduling_strategy(
            image,
            num_cpus=actor_opts.get("num_cpus"),
            num_gpus=actor_opts.get("num_gpus"),
            memory=actor_opts.get("memory"),
            resources=resources,
            label_selector=actor_opts.get("label_selector"),
            backend=backend,
        )

    return Sandbox.options(**actor_opts).remote(
        image=image,
        cpu=cpu,
        memory=memory,
        env=env,
        workdir=workdir,
        ttl_seconds=ttl_seconds,
        timeout_seconds=timeout_seconds,
        rootless=rootless,
        network=network,
        dns=dns,
        cidr_allowlist=cidr_allowlist,
        capabilities=capabilities,
        disk=disk,
        backend=backend,
        **kwargs,
    )


def _is_other_nodes_local_checkpoint(
    checkpoint_path: Union[str, CheckpointPath], manifest: Dict
) -> bool:
    """Whether ``manifest`` is this node's local checkpoint at a path that a
    ``CheckpointPath`` names on another node.

    Node-local checkpoints of two nodes can share a path. A manifest that
    either side marks remote is on shared storage, and stays authoritative.
    """
    if not isinstance(checkpoint_path, CheckpointPath):
        return False
    if checkpoint_path.remote or manifest.get("remote", False):
        return False
    manifest_node_id = manifest.get("node_id")
    return (
        checkpoint_path.node_id is not None
        and manifest_node_id == get_current_node_id()
        and checkpoint_path.node_id != manifest_node_id
    )


@PublicAPI(stability="alpha")
def restore(
    checkpoint_path: Union[str, CheckpointPath],
    cpu: Optional[float] = None,
    memory: Optional[Union[str, int, float]] = None,
    ttl_seconds: Optional[int] = None,
    timeout_seconds: float = 30.0,
    remote: Optional[bool] = None,
    resources: Optional[Dict[str, float]] = None,
    **kwargs,
) -> ActorHandle:
    """Restore a remote sandbox environment from a checkpoint managed by a Ray actor.

    The restored sandbox preserves the full execution state, network mode,
    mounts, Linux capabilities, and process environment of the checkpointed
    sandbox. Cgroup resource allocations (cpu, memory) and lifecycle limits
    (ttl_seconds, timeout_seconds) can optionally be overridden.

    The backend that took the checkpoint restores it. A checkpoint of a
    "cloud-hypervisor" sandbox is restored by an actor scheduled only onto
    nodes labeled ``sandbox.ray.io/cloud-hypervisor=true``, as ``create``
    schedules one, when this process can read its manifest, or
    ``checkpoint_path`` is the CheckpointPath that ``checkpoint()`` returned.

    Args:
        checkpoint_path: Path to the checkpoint bundle directory, or a
            :class:`~ray.experimental.sandbox.backend.checkpoint_utils.CheckpointPath`
            instance returned by ``Sandbox.checkpoint()`` or
            ``SandboxRuntime.checkpoint()``. When this process can't read
            the manifest, the actor reserves the CheckpointPath's cpu and
            memory, while the restored sandbox takes the limits of the
            manifest that the worker reads. If a later checkpoint with other
            limits replaced the one at that path, pass ``cpu`` and ``memory``,
            or the newer checkpoint's CheckpointPath.
        cpu: Optional CPU override, for both the actor's Ray reservation and
            the restored sandbox's limit. Defaults to the checkpoint's.
        memory: Optional memory override, for both the actor's Ray reservation
            and the restored sandbox's limit. Defaults to the checkpoint's.
            As for ``create()``, a VM sandbox's actor reserves 192 MiB more.
        ttl_seconds: Optional time-to-live in seconds.
        timeout_seconds: Timeout in seconds for restore.
        remote: If True, allow restore to be scheduled on any VM node in the cluster
            (for shared/remote mounts). If False, pin restore to the VM node where
            the checkpoint was created. If None (default), inherits from the
            checkpoint manifest or CheckpointPath metadata. A plain path that
            this process can't read needs ``remote=True`` with ``cpu`` and
            ``memory``, or the CheckpointPath that ``checkpoint()`` returned.
        resources: Custom logical resource requirements for the Ray actor.
        **kwargs: Additional options. The removed ``readonly`` option is
            handled as in ``create``.

    Returns:
        A Sandbox actor handle.

    Raises:
        ValueError: If a ``label_selector`` in ``kwargs`` asks for another
            value of the label that the checkpoint's backend requires.
    """
    pop_removed_readonly(kwargs)
    recorded_cpu = None
    recorded_memory = None
    manifest_remote = False
    target_node_id = None

    if isinstance(checkpoint_path, CheckpointPath):
        recorded_cpu = checkpoint_path.cpu
        recorded_memory = checkpoint_path.memory
        manifest_remote = checkpoint_path.remote
        target_node_id = checkpoint_path.node_id

    # A substrate:// handle has no manifest: it restores on any node and
    # carries the sandbox's cpu and memory.
    handle = checkpoint_handle_info(str(checkpoint_path))
    if handle is not None:
        if recorded_cpu is None:
            recorded_cpu = handle["cpu"]
        if recorded_memory is None:
            recorded_memory = handle["memory"]
        manifest_remote, target_node_id = True, None

    # When this process can read the manifest, it's authoritative: a later
    # checkpoint at the same path may have replaced the one that a
    # CheckpointPath describes. A manifest this process can't read (missing,
    # or owned by another user on shared storage) leaves the CheckpointPath's
    # metadata in force.
    try:
        manifest, _ = load_checkpoint_manifest(str(checkpoint_path))
        unreadable = None
    except (SandboxError, OSError) as err:
        manifest, unreadable = None, err
    if manifest is not None and _is_other_nodes_local_checkpoint(
        checkpoint_path, manifest
    ):
        # Two nodes can each keep a node-local checkpoint at the same path.
        # The one here is not the one the CheckpointPath names.
        manifest = None
    if manifest is not None:
        recorded_config = manifest.get("config", {})
        recorded_cpu = recorded_config.get("cpu", recorded_cpu)
        recorded_memory = recorded_config.get("memory", recorded_memory)
        # As GVisorSandboxBackend.restore_sandbox() reads it: a manifest
        # written before "remote" existed is node-local.
        manifest_remote = bool(manifest.get("remote", False))
        target_node_id = manifest.get("node_id", target_node_id)
    elif handle is None and not isinstance(checkpoint_path, CheckpointPath):
        if remote is not True:
            raise SandboxError(
                f"Can't read the checkpoint at '{checkpoint_path}' from this "
                f"process ({unreadable}). If it's on storage that this process "
                "doesn't mount, pass the CheckpointPath that checkpoint() "
                "returned, or remote=True with cpu and memory."
            ) from unreadable
        elif cpu is None or memory is None:
            # Without the manifest, the actor would get Ray's default
            # reservation while the restored sandbox keeps its recorded
            # cgroup limits, oversubscribing the node.
            raise SandboxError(
                f"Can't read the checkpoint at '{checkpoint_path}' from this "
                "process to find the CPU and memory to reserve for the restored "
                "sandbox. Pass the CheckpointPath that checkpoint() returned, or "
                "cpu and memory explicitly; they also become the restored "
                "sandbox's limits."
            )

    is_remote = remote if remote is not None else manifest_remote

    effective_cpu = cpu if cpu is not None else recorded_cpu
    effective_memory = memory if memory is not None else recorded_memory

    actor_opts = {}
    from ray._common.ray_option_utils import actor_options as _RAY_ACTOR_OPTIONS_SCHEMA

    for key in list(kwargs.keys()):
        if key in _RAY_ACTOR_OPTIONS_SCHEMA:
            actor_opts[key] = kwargs.pop(key)

    if effective_cpu is not None and effective_cpu >= 0:
        actor_opts["num_cpus"] = effective_cpu
    if effective_memory is not None:
        parsed_mem = parse_memory_bytes(effective_memory)
        if parsed_mem is not None and parsed_mem > 0:
            actor_opts["memory"] = parsed_mem
    if resources:
        actor_opts["resources"] = resources

    if not is_remote and target_node_id and "scheduling_strategy" not in actor_opts:
        try:
            actor_opts["scheduling_strategy"] = NodeAffinitySchedulingStrategy(
                node_id=target_node_id,
                soft=False,
            )
        except (ValueError, TypeError):
            pass
    # The backend that took the checkpoint restores it (see Sandbox), so its
    # nodes are the ones the restore needs. A manifest without a backend is
    # gVisor's.
    backend = kwargs.get("backend")
    if backend is None and manifest is not None:
        backend = manifest.get("backend", DEFAULT_BACKEND)
    elif backend is None and isinstance(checkpoint_path, CheckpointPath):
        # A manifest this process can't read, such as on storage it doesn't
        # mount: the CheckpointPath says which backend took it.
        backend = checkpoint_path.backend
    schedule_on_backend_nodes(actor_opts, backend)

    # Pass on only what the caller asked for: the worker reads the manifest,
    # whose "remote" wins over a CheckpointPath that a later checkpoint at
    # the same path may have made stale. The inferred value above only
    # decides scheduling, when this process can't read the manifest.
    return Sandbox.options(**actor_opts).remote(
        restore_from=checkpoint_path,
        cpu=cpu,
        memory=memory,
        ttl_seconds=ttl_seconds,
        remote=remote,
        timeout_seconds=timeout_seconds,
        **kwargs,
    )


__all__ = [
    "create",
    "ALLOW_ALL_CIDRS",
    "DEFAULT_PUBLIC_ALLOWLIST",
    "restore",
    "CheckpointPath",
    "DEFAULT_PUBLIC_DNS",
    "DOCKER_DEFAULT_CAPABILITIES",
    "Sandbox",
    "SandboxRuntime",
    "BaseImageManager",
    "ImageManager",
    "get_default_oci_spec",
    "image_scheduling_strategy",
    "BaseSandboxBackend",
    "CloudHypervisorSandboxBackend",
    "GVisorSandboxBackend",
    "ExecResult",
    "ExecutionResult",
    "SandboxStatus",
    "SandboxError",
    "SandboxCreationError",
    "SandboxTimeoutError",
    "SandboxExecError",
    "SandboxNotFoundError",
    "SandboxFileTooLargeError",
]


def __getattr__(name: str):
    # Imported on first use, as the backend registry imports it, so a
    # process that never runs a VM doesn't load its agent's protobufs.
    if name == "CloudHypervisorSandboxBackend":
        from ray.experimental.sandbox.backend.cloud_hypervisor import (
            CloudHypervisorSandboxBackend,
        )

        return CloudHypervisorSandboxBackend
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
