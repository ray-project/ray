from typing import Dict, List, Optional, Union

import ray
from ray.experimental.sandbox.backend.base import (
    ExecResult,
    SandboxStatus,
)
from ray.experimental.sandbox.backend.registry import sandbox_memory_from_actor
from ray.experimental.sandbox.config import SandboxConfig, pop_removed_readonly
from ray.experimental.sandbox.runtime import SandboxRuntime, restoring_backend


@ray.remote
class Sandbox:
    """Ray actor proxy for managing scheduling, lifecycle, command execution, and file I/O for an isolated sandbox instance.

    The sandbox writes to a private copy-on-write overlay over its image.
    Sandboxes that share an image don't see each other's writes, the cached
    image is never modified, and the overlay is discarded with the sandbox.

    Args:
        image: Container image for the sandbox environment.
        cpu: Number of CPU cores allocated to the sandbox.
        memory: Amount of memory allocated to the sandbox (e.g. "1Gi", "512Mi").
            None (default) takes the actor's own ``memory`` reservation on
            create, less the 192 MiB that a "cloud-hypervisor" sandbox uses
            beyond its own memory, and keeps the checkpoint's on restore.
        env: Environment variables to inject into the sandbox.
        workdir: Working directory for commands; None uses the image's
            WORKDIR.
        ttl_seconds: Optional time-to-live in seconds, wall-clock from
            creation (not idle time). None (default) or <= 0 disables it.
        timeout_seconds: Timeout in seconds for sandbox creation.
        rootless: If True, run gVisor in rootless mode. None (default) means
            True on create, and on restore keeps the checkpoint's.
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
            runtime default; ``[]`` means none); see
            ``DOCKER_DEFAULT_CAPABILITIES``.
        disk: Size cap of the root filesystem overlay (e.g. "10Gi"); writes
            past it fail with ENOSPC. None (default) or zero means no cap, and
            on restore None keeps the checkpoint's; see
            :class:`~ray.experimental.sandbox.config.SandboxConfig`.
        restore_from: Path to checkpoint directory if restoring an existing sandbox.
        remote: If True, allow restore from a remote/shared checkpoint path across VM nodes.
        backend: How the sandbox is isolated: "gvisor", "cloud-hypervisor"
            (a microVM with its own kernel), "substrate", or a
            ``module:Class`` import path; see
            :class:`~ray.experimental.sandbox.runtime.SandboxRuntime`. None
            (default) reads ``RAY_SANDBOX_BACKEND``, then defaults to
            gVisor. A restore uses that backend if it reads the checkpoint,
            and otherwise the built-in backend that took it.
            A "cloud-hypervisor" sandbox needs a node that can run VMs.
            ``sandbox.create()`` and ``sandbox.restore()`` schedule its
            actor onto one, by the node label
            ``sandbox.ray.io/cloud-hypervisor=true``; create the actor
            yourself with ``Sandbox.options(label_selector=
            {"sandbox.ray.io/cloud-hypervisor": "true"})``.
        **kwargs: Additional parameters passed to runtime. The removed
            ``readonly`` option is still recognized: ``readonly=False`` is
            ignored with a deprecation warning, and ``readonly=True`` raises
            a ``ValueError``.
    """

    def __init__(
        self,
        image: Optional[str] = None,
        cpu: Optional[float] = None,
        memory: Optional[Union[str, int, float]] = None,
        env: Optional[Dict[str, str]] = None,
        workdir: Optional[str] = None,
        ttl_seconds: Optional[int] = None,
        timeout_seconds: float = 30.0,
        rootless: Optional[bool] = None,
        network: Optional[str] = None,
        dns: Optional[List[str]] = None,
        cidr_allowlist: Optional[List[str]] = None,
        capabilities: Optional[List[str]] = None,
        disk: Optional[Union[str, int, float]] = None,
        restore_from: Optional[str] = None,
        remote: Optional[bool] = None,
        backend: Optional[str] = None,
        **kwargs,
    ):
        if "gpu_ids" in kwargs:
            raise TypeError(
                "Sandbox does not accept 'gpu_ids'. A sandbox gets every GPU "
                "Ray assigned this actor, from ray.get_gpu_ids()."
            )
        # Callers written for the removed option still pass it.
        pop_removed_readonly(kwargs)

        # Extract CPU and memory from Ray assigned resources if not explicitly provided
        # For restore_from, do not default to actor-assigned resources unless explicitly requested,
        # so that the checkpoint's recorded resource limits are preserved.
        if not restore_from:
            env = env or {}
            reserved = 0
            try:
                assigned = ray.get_runtime_context().get_assigned_resources()
                if cpu is None and "CPU" in assigned and assigned["CPU"] > 0:
                    cpu = float(assigned["CPU"])

                if (memory is None) and "memory" in assigned and assigned["memory"] > 0:
                    reserved = int(assigned["memory"])
            except Exception:
                pass
            if reserved:
                memory = sandbox_memory_from_actor(reserved, backend)

        if restore_from and backend is None:
            backend = restoring_backend(str(restore_from))
        self.runtime = (
            SandboxRuntime() if backend is None else SandboxRuntime(backend=backend)
        )
        if restore_from:
            restore_kwargs = dict(kwargs)
            if env is not None:
                restore_kwargs["env"] = env
            if workdir is not None:
                restore_kwargs["workdir"] = workdir
            if network is not None:
                restore_kwargs["network"] = network
            if dns is not None:
                restore_kwargs["dns"] = dns
            if cidr_allowlist is not None:
                restore_kwargs["cidr_allowlist"] = cidr_allowlist
            if capabilities is not None:
                restore_kwargs["capabilities"] = capabilities
            if disk is not None:
                restore_kwargs["disk"] = disk
            if rootless is not None:
                restore_kwargs["rootless"] = rootless
            # Named parameters aren't in kwargs: pass the image on too, so
            # that restore rejects a different one instead of ignoring it.
            if image is not None:
                restore_kwargs["image"] = image

            self.instance_id = self.runtime.restore(
                checkpoint_path=restore_from,
                cpu=cpu,
                memory=memory,
                ttl_seconds=ttl_seconds,
                remote=remote,
                timeout_seconds=timeout_seconds,
                **restore_kwargs,
            )
        else:
            if not image:
                raise ValueError("Must provide either 'image' or 'restore_from'")
            if network is None:
                network = "none"
            # A sandbox gets every GPU Ray assigned this actor. Unlike cpu and
            # memory, the actor has no other use for them, so there is nothing
            # to override. An error resolving them propagates, so the sandbox
            # never boots without them.
            gpu_ids = [str(i) for i in ray.get_gpu_ids()] or None
            self.instance_id = self.runtime.create(
                image=image,
                cpu=cpu,
                memory=memory,
                env=env,
                workdir=workdir,
                ttl_seconds=ttl_seconds,
                timeout_seconds=timeout_seconds,
                rootless=rootless if rootless is not None else True,
                network=network,
                dns=dns,
                cidr_allowlist=cidr_allowlist,
                capabilities=capabilities,
                disk=disk if disk is not None else 0,
                gpu_ids=gpu_ids,
                **kwargs,
            )

    def __del__(self):
        try:
            self.delete()
        except Exception:
            pass

    def get_instance_id(self) -> str:
        """Get the unique instance ID for the sandbox.

        Returns:
            The instance ID string.
        """
        return self.instance_id

    def get_config(self) -> SandboxConfig:
        """Get the sandbox configuration used by the runtime.

        Returns:
            SandboxConfig of the sandbox instance.
        """
        return self.runtime.backend.get_config(self.instance_id)

    def exec(
        self,
        command: Union[str, List[str]],
        timeout: Optional[float] = None,
        cwd: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        shell: Optional[str] = None,
    ) -> ExecResult:
        """Execute a command inside the sandbox.

        Args:
            command: Command to execute, either as a string or a list of arguments.
            timeout: Maximum execution time in seconds.
            cwd: Working directory inside the sandbox for command execution.
            env: Environment variables to set for the command.
            shell: Optional shell for string commands, overriding the
                sandbox's configured shell (default /bin/bash).

        Returns:
            ExecResult containing exit code, stdout, and stderr.
        """
        return self.runtime.exec(
            self.instance_id, command, timeout=timeout, cwd=cwd, env=env, shell=shell
        )

    def upload_file(self, local_path: str, remote_path: str) -> None:
        """Copy local file into the sandbox.

        Args:
            local_path: Path to the source file on the local filesystem.
            remote_path: Destination path inside the sandbox.
        """
        self.runtime.upload_file(self.instance_id, local_path, remote_path)

    def download_file(self, remote_path: str, local_path: str) -> None:
        """Copy file from the sandbox to local.

        Args:
            remote_path: Path to the source file inside the sandbox.
            local_path: Destination path on the local filesystem.
        """
        self.runtime.download_file(self.instance_id, remote_path, local_path)

    def write_file(self, path: str, content: Union[str, bytes]) -> None:
        """Write content directly to a file inside the sandbox.

        Args:
            path: Destination file path inside the sandbox.
            content: String or binary content to write into the file.
        """
        self.runtime.write_file(self.instance_id, path, content)

    def read_file(self, path: str) -> bytes:
        """Read binary content from a file inside the sandbox.

        Args:
            path: Path to the file inside the sandbox to read.

        Returns:
            File content as bytes.
        """
        return self.runtime.read_file(self.instance_id, path)

    def get_status(self) -> SandboxStatus:
        """Query operational status of the sandbox.

        Returns:
            SandboxStatus of the sandbox instance.
        """
        return self.runtime.get_status(self.instance_id)

    def set_egress_allowlist(self, cidrs: List[str]) -> None:
        """Replace the egress allowlist of this network="public" sandbox.

        The update is atomic. Connections the new list no longer allows stall
        from their next packet, and no list opens the denylist; see
        ``SandboxRuntime.set_egress_allowlist``.

        Args:
            cidrs: The new allowlist, in the forms ``cidr_allowlist`` takes.
                ``ALLOW_ALL_CIDRS`` opens every destination outside the
                denylist.
        """
        self.runtime.set_egress_allowlist(self.instance_id, cidrs)

    def commit(
        self,
        image: str,
        env: Optional[Dict[str, str]] = None,
        timeout_seconds: float = 1800.0,
    ) -> str:
        """Push the sandbox's base image and root filesystem changes to a registry.

        Registry credentials come from ``$DOCKER_CONFIG`` on the node that
        runs this actor. The actor runs one call at a time, so other calls
        wait until the push finishes; see ``SandboxRuntime.commit``.

        Args:
            image: Target reference with a tag, such as ``registry/repo:tag``.
            env: Variables to replace or extend the base image config's Env.
            timeout_seconds: Timeout for export and each registry request.

        Returns:
            The immutable ``registry/repo@sha256:...`` reference.
        """
        return self.runtime.commit(
            self.instance_id, image, env=env, timeout_seconds=timeout_seconds
        )

    def checkpoint(
        self,
        checkpoint_path: Optional[str] = None,
        leave_running: bool = True,
        timeout_seconds: float = 30.0,
        remote: bool = False,
        **kwargs,
    ) -> str:
        """Create a checkpoint of the running sandbox.

        Args:
            checkpoint_path: Path where the checkpoint directory will be saved.
            leave_running: If True, keep the sandbox running after checkpointing.
            timeout_seconds: Timeout for the checkpoint operation.
            remote: If True, mark checkpoint as remote/shared across VM nodes.
                Requires an absolute ``checkpoint_path`` on storage that every
                node mounts at the same path.
            **kwargs: Additional parameters passed to runtime checkpoint.

        Returns:
            Absolute path to the checkpoint directory.
        """
        return self.runtime.checkpoint(
            self.instance_id,
            checkpoint_path=checkpoint_path,
            leave_running=leave_running,
            remote=remote,
            timeout_seconds=timeout_seconds,
            **kwargs,
        )

    def pause(self, timeout_seconds: float = 10.0) -> None:
        """Pause the running sandbox instance.

        Args:
            timeout_seconds: Timeout for pause operation.
        """
        self.runtime.pause(self.instance_id, timeout_seconds=timeout_seconds)

    def resume(self, timeout_seconds: float = 10.0) -> None:
        """Resume a paused sandbox instance.

        Args:
            timeout_seconds: Timeout for resume operation.
        """
        self.runtime.resume(self.instance_id, timeout_seconds=timeout_seconds)

    def delete(self) -> None:
        """Clean up and terminate the sandbox instance."""
        self.runtime.delete(self.instance_id)

    def terminate(self) -> None:
        """Clean up and terminate the sandbox instance."""
        self.delete()
