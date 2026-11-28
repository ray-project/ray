from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, ClassVar, Dict, FrozenSet, List, Optional, Union

from ray.experimental.sandbox.backend.features import (
    SandboxFeature,
    config_features,
    unsupported_message,
)
from ray.experimental.sandbox.config import SandboxConfig
from ray.experimental.sandbox.exceptions import SandboxError, SandboxExecError
from ray.util.annotations import PublicAPI


@PublicAPI(stability="alpha")
class SandboxStatus(Enum):
    """Operational status of a Sandbox."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    TERMINATED = "TERMINATED"
    ERROR = "ERROR"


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


def _with_host_mounts(
    config: SandboxConfig,
) -> Optional[Callable[[Dict[str, Any]], Dict[str, Any]]]:
    """The spec transform that adds ``config.mounts`` after the user's own.

    Each host path becomes a read-only bind mount, replacing any mount at
    the same sandbox path.

    Args:
        config: The sandbox's configuration.

    Returns:
        The transform for ``prepare_oci_bundle``, which is the user's own
        when ``config`` has no mounts.
    """
    host_mounts = config.mounts
    if not host_mounts:
        return config._oci_spec_transform_fn

    def transform_with_mounts(spec: Dict) -> Dict:
        if config._oci_spec_transform_fn is not None:
            result = config._oci_spec_transform_fn(spec)
            if result is not None:
                spec = result
        mounts = spec.setdefault("mounts", [])
        mounts[:] = [
            mount for mount in mounts if mount.get("destination") not in host_mounts
        ]
        for target, source in host_mounts.items():
            mounts.append(
                {
                    "destination": target,
                    "type": "bind",
                    "source": source,
                    "options": ["rbind", "ro"],
                }
            )
        return spec

    return transform_with_mounts


def _lookup_db_entry(text: str, name: str) -> Optional[List[str]]:
    """Return the fields of the ``name`` entry in passwd- or group-style text."""
    for line in text.splitlines():
        fields = line.split(":")
        if len(fields) >= 3 and fields[0] == name:
            return fields
    return None


class BaseSandboxBackend(ABC):
    """Abstract Base Class defining the contract for Sandbox Backends.

    A backend declares its registry ``name`` and the optional
    ``SandboxFeature`` members it implements. ``validate_config`` refuses a
    config that needs one it lacks, so the refusal comes before any image is
    pulled, and the methods for one it lacks raise ``NotImplementedError``.
    """

    # The name SandboxConfig.backend selects this backend by.
    name: ClassVar[str] = ""
    # The optional features this backend implements.
    supported_features: ClassVar[FrozenSet[SandboxFeature]] = frozenset()

    @classmethod
    def validate_config(cls, config: SandboxConfig) -> None:
        """Refuse a config that this backend can't create a sandbox from.

        Called while the config is built, so the error comes before any image
        is pulled.

        Args:
            config: The sandbox configuration.

        Raises:
            ValueError: If the config needs a feature this backend lacks.
        """
        missing = config_features(config) - cls.supported_features
        if missing:
            feature = min(missing, key=lambda f: f.value)
            raise ValueError(unsupported_message(cls.name, feature))

    def _require(self, feature: SandboxFeature, why: str = "") -> None:
        """Raise ``NotImplementedError`` unless this backend has ``feature``."""
        if feature not in self.supported_features:
            raise NotImplementedError(unsupported_message(self.name, feature, why))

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
    def read_file(self, sandbox_id: str, path: str) -> bytes:
        """Read content from a file inside the sandbox.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            path: Target file path inside the sandbox environment.

        Returns:
            Raw bytes content of the requested file.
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

    def get_termination_reason(self, sandbox_id: str) -> Optional[str]:
        """Report why a sandbox stopped unexpectedly, such as an OOM kill.

        Args:
            sandbox_id: Unique string identifier of the sandbox.

        Returns:
            The reason, or None if the sandbox runs or this backend doesn't
            track it.
        """
        return None

    def get_config(self, sandbox_id: str) -> SandboxConfig:
        """Return the configuration of a tracked, running sandbox.

        Args:
            sandbox_id: Unique string identifier of the sandbox.

        Returns:
            The configuration the sandbox was created with.
        """
        raise NotImplementedError(f"{type(self).__name__} does not expose configs")

    def sandbox_dir(self, sandbox_id: str) -> str:
        """Return the sandbox's host directory, which is removed with it.

        Args:
            sandbox_id: Unique string identifier of the sandbox.

        Returns:
            The directory's path.
        """
        raise NotImplementedError(
            f"{type(self).__name__} does not expose sandbox directories"
        )

    def mount_points(self, sandbox_id: str) -> List[str]:
        """Return the paths that something is mounted on inside the sandbox.

        Args:
            sandbox_id: Unique string identifier of the sandbox.

        Returns:
            The paths.
        """
        self._require(SandboxFeature.COMMIT)
        return []

    def export_rootfs_changes(
        self, sandbox_id: str, path: str, timeout: float = 1800.0
    ) -> None:
        """Write the sandbox's root filesystem changes to ``path`` as a tar.

        Deletions are 0/0 character devices and opaque directories carry
        ``trusted.overlay.opaque``, as in an overlayfs upper layer.

        Args:
            sandbox_id: Unique string identifier of the sandbox.
            path: The tar file to write.
            timeout: Seconds the export may take.
        """
        self._require(SandboxFeature.COMMIT)

    def _read_account_file(self, sandbox_id: str, path: str) -> str:
        """``/etc/passwd`` or ``/etc/group`` as the running sandbox sees it."""
        try:
            return self.read_file(sandbox_id, path).decode("utf-8", errors="replace")
        except SandboxError as err:
            raise SandboxExecError(
                f"cannot read {path} inside the sandbox to resolve a user name "
                f"(pass a numeric uid instead): {err}"
            ) from err

    def _resolve_exec_user(self, sandbox_id: str, user: str) -> str:
        """Turn ``user`` into the numeric ``uid[:gid]`` form.

        Names resolve against the ``/etc/passwd`` and ``/etc/group`` inside
        the running sandbox, read through ``read_file``: that covers users the
        image ships and users added since, and needs no host copy of the root
        filesystem. A named user with no explicit group gets its login group.

        Args:
            sandbox_id: The running sandbox.
            user: ``uid``, ``uid:gid``, or ``name[:group]``.

        Returns:
            A ``uid`` or ``uid:gid`` string.

        Raises:
            SandboxExecError: When a named user or group is unknown to the
                sandbox, or its account files cannot be read.
        """
        name, _, group = user.partition(":")
        if name.isdigit() and (not group or group.isdigit()):
            return user
        uid, login_gid = name, None
        if not name.isdigit():
            passwd = self._read_account_file(sandbox_id, "/etc/passwd")
            entry = _lookup_db_entry(passwd, name)
            if entry is None:
                raise SandboxExecError(
                    f"user {name!r} not found in the sandbox's /etc/passwd; "
                    "pass a numeric uid instead"
                )
            uid = entry[2]
            login_gid = entry[3] if len(entry) > 3 else None
        if group and not group.isdigit():
            groups = self._read_account_file(sandbox_id, "/etc/group")
            entry = _lookup_db_entry(groups, group)
            if entry is None:
                raise SandboxExecError(
                    f"group {group!r} not found in the sandbox's /etc/group; "
                    "pass a numeric gid instead"
                )
            group = entry[2]
        gid = group or login_gid
        return uid if gid is None else f"{uid}:{gid}"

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
            **kwargs: Backend-specific arguments.

        Returns:
            A unique string identifier for the restored sandbox instance.
        """
        pass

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
