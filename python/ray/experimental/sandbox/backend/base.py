import math
import os
import shutil
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, List, Optional, Union

from ray.experimental.sandbox.config import SandboxConfig
from ray.util.annotations import PublicAPI


@PublicAPI(stability="alpha")
class SandboxStatus(Enum):
    """Operational status of a Sandbox."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    TERMINATED = "TERMINATED"
    ERROR = "ERROR"


def refuse_unsafe_checkpoint_dir(path: str) -> str:
    """Return the real path of a directory to delete as a checkpoint, or raise.

    ``/``, the home directory and the working directory are refused, whatever
    they hold. Nothing else is checked.

    Args:
        path: The directory.

    Returns:
        The directory's real path.

    Raises:
        SandboxError: ``path`` is one of the refused directories.
    """
    from ray.experimental.sandbox.exceptions import SandboxError

    real = os.path.realpath(path)
    refused = {
        os.path.realpath(os.sep),
        os.path.realpath(os.path.expanduser("~")),
        os.path.realpath(os.getcwd()),
    }
    if real in refused:
        raise SandboxError(f"Refusing to delete '{path}' as a checkpoint")
    return real


@PublicAPI(stability="alpha")
@dataclass
class ExecResult:
    """Result of executing a command inside a Sandbox.

    Attributes:
        exit_code: Command process exit code (0 indicates success).
        stdout: Standard output text string.
        stderr: Standard error text string.
        duration_seconds: Command execution time in seconds.
        output: With ``combine_output``, raw stdout and stderr bytes in write
            order; ``stdout`` and ``stderr`` are then empty. Otherwise None.
    """

    exit_code: int
    stdout: str
    stderr: str
    duration_seconds: float
    output: Optional[bytes] = None

    @property
    def duration_ms(self) -> float:
        """Execution duration in milliseconds."""
        return self.duration_seconds * 1000.0


# Alias for ExecResult
ExecutionResult = ExecResult


class BaseSandboxBackend(ABC):
    """Abstract Base Class defining the contract for Sandbox Backends."""

    #: The ``backend`` that this backend's checkpoint manifests carry (a
    #: manifest without the field is gVisor's), or None to skip the check.
    #: ``SandboxRuntime.restore`` refuses a checkpoint of another backend.
    checkpoint_format: Optional[str] = None
    #: Whether the backend caches the images it runs on the Ray node, as the
    #: default ``ImageManager`` does. If so, ``image_scheduling_strategy``
    #: places one image's sandboxes on one node, so that they share its cache.
    caches_images_on_node: bool = True

    def __init__(self, image_manager: Optional[Any] = None):
        if image_manager is None:
            from ray.experimental.sandbox.image_manager import ImageManager

            image_manager = ImageManager()
        self._image_manager = image_manager

    @property
    def image_manager(self):
        return self._image_manager

    @abstractmethod
    def create_sandbox(self, config: SandboxConfig) -> str:
        """Provision a new sandbox instance.

        Args:
            config: Sandbox configuration parameters.

        Returns:
            A unique string identifier for the created sandbox.
        """
        pass

    @abstractmethod
    def delete_sandbox(self, sandbox_id: str) -> None:
        """Terminate the sandbox and release all underlying resources immediately.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
        """
        pass

    @abstractmethod
    def exec_command(
        self,
        sandbox_id: str,
        command: Union[str, List[str]],
        timeout: Optional[float] = None,
        cwd: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        shell: Optional[str] = None,
        user: Optional[str] = None,
        combine_output: bool = False,
        max_output_bytes: Optional[int] = None,
    ) -> ExecResult:
        """Execute a command synchronously inside the sandbox.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            command: Command string or list of argument strings.
            timeout: Optional maximum execution time in seconds.
            cwd: Optional working directory override.
            env: Optional additional environment variables.
            shell: Optional shell for string commands, overriding the
                sandbox's configured shell (default /bin/bash).
            user: Optional user to run as: a numeric uid, "uid:gid", or a
                user (optionally ":group") name, resolved against the
                /etc/passwd and /etc/group inside the running sandbox
                (default: the image user).
            combine_output: Return stdout and stderr together, as raw bytes in
                the order written, in ``ExecResult.output``.
            max_output_bytes: Keep at most this many bytes, plus one to show
                that there were more, of stdout and of stderr (of the
                combined output with ``combine_output``). The rest is read
                and dropped rather than held in memory. None keeps all of it.

        Returns:
            An ExecResult instance containing stdout, stderr, and exit code.
        """
        pass

    @abstractmethod
    def write_file(
        self,
        sandbox_id: str,
        path: str,
        content: Union[str, bytes],
        append: bool = False,
    ) -> None:
        """Write content to a file inside the sandbox.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            path: Target file path inside the sandbox environment.
            content: Text string or raw bytes to write.
            append: Append to the file instead of truncating it.
        """
        pass

    @abstractmethod
    def read_file(
        self, sandbox_id: str, path: str, max_bytes: Optional[int] = None
    ) -> bytes:
        """Read content from a file inside the sandbox.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            path: Target file path inside the sandbox environment.
            max_bytes: Refuse a file larger than this rather than read all
                of it. None reads any size.

        Returns:
            Raw bytes content of the requested file.

        Raises:
            SandboxFileTooLargeError: The file is larger than ``max_bytes``.
        """
        pass

    @abstractmethod
    def get_status(self, sandbox_id: str) -> SandboxStatus:
        """Query the operational status of the sandbox.

        Args:
            sandbox_id: Unique string identifier of the sandbox.

        Returns:
            Current SandboxStatus value.
        """
        pass

    def get_termination_reason(self, sandbox_id: str) -> Optional[str]:
        """Report why a sandbox stopped unexpectedly.

        The default reports nothing; a backend that can tell overrides it.

        Args:
            sandbox_id: Unique string identifier of the sandbox.

        Returns:
            Why the sandbox stopped unexpectedly, or None.
        """
        return None

    def set_egress_allowlist(self, sandbox_id: str, cidrs: List[str]) -> None:
        """Replace the egress allowlist of a running sandbox.

        Optional: a backend without a per-sandbox destination filter leaves
        this unimplemented.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            cidrs: The new allowlist; see ``SandboxConfig.cidr_allowlist``.
        """
        raise NotImplementedError(
            f"{type(self).__name__} does not support changing a sandbox's "
            "egress allowlist"
        )

    @abstractmethod
    def checkpoint_sandbox(
        self,
        sandbox_id: str,
        checkpoint_path: Optional[str] = None,
        leave_running: bool = True,
        compression: str = "none",
        exclude_committed_zero_pages: bool = True,
        direct: bool = False,
        timeout_seconds: float = 30.0,
        remote: bool = False,
        **kwargs,
    ) -> Dict[str, Any]:
        """Save the sandbox state to a checkpoint bundle directory.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            checkpoint_path: Directory path where the checkpoint bundle will be saved.
                If None, a default path inside the sandbox directory will be used.
            leave_running: If True, keep the sandbox running after checkpointing.
            compression: Compression level ('none' or 'flate-best-speed').
            exclude_committed_zero_pages: If True, exclude committed zero-filled pages.
            direct: If True, use O_DIRECT for writing checkpoint pages.
            timeout_seconds: Timeout in seconds for the checkpoint operation.
            remote: If True, checkpoint path is on a remote or shared mount accessible
                across different VM nodes, allowing restoration on any node in the cluster.
            **kwargs: Backend-specific arguments.

        Returns:
            Dictionary containing checkpoint metadata.
        """
        pass

    @abstractmethod
    def restore_sandbox(
        self,
        checkpoint_path: str,
        cpu: Optional[float] = None,
        memory: Optional[Union[str, int, float]] = None,
        background: Optional[bool] = None,
        direct: bool = False,
        timeout_seconds: float = 30.0,
        remote: Optional[bool] = None,
        **kwargs,
    ) -> str:
        """Restore a new sandbox instance from a checkpoint bundle.

        Args:
            checkpoint_path: Directory path of the saved checkpoint bundle.
            cpu: Optional CPU allocation override.
            memory: Optional memory allocation override.
            background: If True, restore guest memory asynchronously for sub-10ms
                start; supported only for uncompressed checkpoints. None (default)
                uses it whenever the checkpoint is uncompressed.
            direct: If True, use O_DIRECT for reading checkpoint pages.
            timeout_seconds: Timeout in seconds for restore to reach 'running' state.
            remote: If True, treat the checkpoint as remote/shared, allowing restoration
                on a different VM node than where the checkpoint was captured. If None,
                defaults to the value recorded in the checkpoint manifest.
            **kwargs: Backend-specific arguments.

        Returns:
            A unique string identifier for the restored sandbox instance.
        """
        pass

    def restore_many_sandboxes(
        self,
        checkpoint_path: str,
        count: int,
        cpu: Optional[float] = None,
        memory: Optional[Union[str, int, float]] = None,
        timeout_seconds: Optional[float] = 30.0,
        remote: Optional[bool] = None,
        **kwargs,
    ) -> List[str]:
        """Restore ``count`` independent sandbox instances from a checkpoint bundle.

        The default implementation invokes :meth:`restore_sandbox` ``count``
        times under a shared ``timeout_seconds`` wall-clock deadline and
        deletes any already-restored sandboxes if a later restore fails.
        Backends with native batched copy-restore override this method.
        """
        from ray.experimental.sandbox.exceptions import (
            SandboxError,
            SandboxTimeoutError,
        )

        if not isinstance(count, int) or isinstance(count, bool) or count < 1:
            raise ValueError(f"count must be a positive integer, got {count!r}")
        if kwargs.get("resume_in_place"):
            raise SandboxError(
                "restore_many_sandboxes does not support resume_in_place=True"
            )
        if timeout_seconds is None:
            timeout_seconds = 30.0
        elif (
            not isinstance(timeout_seconds, (int, float))
            or isinstance(timeout_seconds, bool)
            or not math.isfinite(timeout_seconds)
        ):
            raise ValueError(
                f"timeout_seconds must be a finite number, got {timeout_seconds!r}"
            )
        if timeout_seconds <= 0:
            raise SandboxTimeoutError(
                f"Timed out before restoring {count} sandboxes: "
                f"timeout_seconds={timeout_seconds}"
            )
        deadline = time.monotonic() + float(timeout_seconds)
        restored: List[str] = []
        try:
            for _ in range(count):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise SandboxTimeoutError(
                        f"Timed out after restoring {len(restored)} of {count} "
                        f"sandboxes within {timeout_seconds}s"
                    )
                restored.append(
                    self.restore_sandbox(
                        checkpoint_path=checkpoint_path,
                        cpu=cpu,
                        memory=memory,
                        remote=remote,
                        timeout_seconds=remaining,
                        **kwargs,
                    )
                )
        except BaseException:
            for sid in restored:
                try:
                    self.delete_sandbox(sid)
                except Exception:
                    pass
            raise
        return restored

    def check_resources(
        self, cpu: float = 0.0, memory: Union[str, int, float] = 0
    ) -> None:
        """Reject resource limits this node can't enforce, before any pull.

        The default checks that the node's cgroups can enforce them. A backend
        that doesn't run sandboxes on this node overrides it.

        Args:
            cpu: CPU limit to enforce. Zero means no limit.
            memory: Memory limit to enforce, such as "512Mi". Zero means none.
        """
        from ray.experimental.sandbox._internal.cgroup import SandboxCgroupManager
        from ray.experimental.sandbox.config import parse_memory_bytes

        config = SandboxConfig(image="resource-preflight", cpu=cpu, memory=memory)
        memory_bytes = parse_memory_bytes(config.memory) or 0
        if config.cpu > 0 or memory_bytes > 0:
            SandboxCgroupManager().check(config.cpu, memory_bytes)

    def delete_checkpoint(self, checkpoint_path: str) -> None:
        """Delete a checkpoint directory; later restores of it fail.

        Args:
            checkpoint_path: Path of the checkpoint, as ``checkpoint`` returned.
        """
        from ray.experimental.sandbox.backend.checkpoint_utils import (
            load_checkpoint_manifest,
        )
        from ray.experimental.sandbox.exceptions import SandboxError

        path = refuse_unsafe_checkpoint_dir(str(checkpoint_path))
        manifest, _ = load_checkpoint_manifest(path)
        if not isinstance(manifest, dict) or not {"version", "sandbox_id"} <= set(
            manifest
        ):
            raise SandboxError(f"'{checkpoint_path}' is not a checkpoint directory")
        shutil.rmtree(path)

    @abstractmethod
    def pause_sandbox(
        self, sandbox_id: str, timeout_seconds: Optional[float] = None
    ) -> None:
        """Pause all processes inside the sandbox without disk serialization.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            timeout_seconds: Optional timeout for the pause operation.
        """
        pass

    @abstractmethod
    def resume_sandbox(
        self, sandbox_id: str, timeout_seconds: Optional[float] = None
    ) -> None:
        """Resume execution of a paused sandbox.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            timeout_seconds: Optional timeout for the resume operation.
        """
        pass
