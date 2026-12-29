import fcntl
import glob
import json
import logging
import os
import re
import shutil
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import (
    Any,
    Callable,
    ClassVar,
    Dict,
    FrozenSet,
    List,
    Optional,
    Sequence,
    Union,
)

from ray.experimental.sandbox._internal.cgroup import (
    SandboxCgroup,
    SandboxCgroupManager,
)
from ray.experimental.sandbox.backend.features import (
    ALL_FEATURES,
    SandboxFeature,
    config_features,
    unsupported_message,
)
from ray.experimental.sandbox.config import SandboxConfig, parse_memory_bytes
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxExecError,
)
from ray.util.annotations import PublicAPI

logger = logging.getLogger(__name__)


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


# A sandbox bundle's directory name, and the file in it that the sandbox's
# owner holds locked while the sandbox lives, recording what reclaiming the
# bundle takes and the CPUs the sandbox is pinned to. Every backend's bundles
# follow it, so each counts the others' CPUs.
_BUNDLE_NAME = re.compile(r"ray-sandbox-[0-9a-f]{12}")
_OWNER_FILE = ".owner"
# The directory, in the node's sandbox directory, that holds VM bundles.
_VM_BUNDLES_DIRNAME = "vm"


def _pinned_cpus(bundle_dirs: Sequence[str]) -> List[List[int]]:
    """The CPUs that each sandbox in ``bundle_dirs`` with a live owner runs on.

    A bundle counts while its owner holds the owner file's lock, so a
    sandbox stops counting as soon as its owner dies.

    Args:
        bundle_dirs: The directories that hold bundles, every backend's.

    Returns:
        One list of CPUs per such sandbox.
    """
    used = []
    for bundle_dir in bundle_dirs:
        for root_dir in glob.glob(os.path.join(bundle_dir, "ray-sandbox-*")):
            if not _BUNDLE_NAME.fullmatch(os.path.basename(root_dir)):
                continue
            try:
                with open(os.path.join(root_dir, _OWNER_FILE), encoding="utf-8") as f:
                    try:
                        fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    except BlockingIOError:
                        owner = json.load(f)  # Its owner holds the lock.
                    else:
                        continue  # Nobody owns it.
            except (OSError, ValueError):
                continue
            cpus = owner.get("cpus") if isinstance(owner, dict) else None
            if isinstance(cpus, list):
                used.append([c for c in cpus if type(c) is int])
    return used


# The most of /etc/passwd or /etc/group that resolving an exec's user reads.
_ACCOUNT_FILE_MAX_BYTES = 16 * 1024 * 1024


def _lookup_db_entry(text: str, name: str) -> Optional[List[str]]:
    """Return the fields of the ``name`` entry in passwd- or group-style text."""
    for line in text.splitlines():
        fields = line.split(":")
        if len(fields) >= 3 and fields[0] == name:
            return fields
    return None


# How often a process looks for bundles nobody owns, of either kind.
_RECLAIM_INTERVAL_SECONDS = 60.0
_reclaim_lock = threading.Lock()
_last_reclaim = float("-inf")


def _release_cgroup(sandbox_id: str, cgroup: Optional[SandboxCgroup]) -> bool:
    """Remove a sandbox's cgroup, if it has one, and return whether that worked.

    A cgroup that can't be removed may still hold processes. Then the caller
    leaves the bundle, owner file and image pin included, to the reclaim
    pass, which removes the cgroup before it deletes the rest.
    """
    if cgroup is None:
        return True
    try:
        cgroup.release()
    except Exception as err:
        logger.warning(
            "Couldn't remove the cgroup of sandbox %s, so a reclaim pass will: %s",
            sandbox_id,
            err,
        )
        return False
    return True


class NodeSandboxMixin:
    """What the backends that run sandboxes on this node share: the cgroups
    that enforce their limits, and cleaning up after owners that died.

    A backend keeps each sandbox in a bundle directory with an owner file
    (``_OWNER_FILE``), and defines ``_reclaim_unowned_bundles`` for its own
    bundles and ``_reclaim_other_bundles`` for the other backends'.
    """

    def _cgroup_manager_for(
        self, config: SandboxConfig
    ) -> Optional[SandboxCgroupManager]:
        """Return the cgroup manager for a sandbox with limits, or None."""
        memory = parse_memory_bytes(config.memory) or 0
        if config.cpu <= 0 and memory <= 0:
            return None
        cgroups = SandboxCgroupManager()
        try:
            cgroups.check(config.cpu, memory)
        except Exception as err:
            raise SandboxCreationError(
                f"Cannot enforce sandbox resources: {err}"
            ) from err
        return cgroups

    def _maybe_reclaim_unowned_bundles(self) -> None:
        """Start ``_reclaim_in_background``, at most once a minute per process.

        A create never waits for it: with many dead owners, or a wedged runsc,
        a pass can take a while.
        """
        global _last_reclaim
        with _reclaim_lock:
            now = time.monotonic()
            if now - _last_reclaim < _RECLAIM_INTERVAL_SECONDS:
                return
            _last_reclaim = now
        threading.Thread(
            target=self._reclaim_in_background, name="sandbox-reclaim", daemon=True
        ).start()

    def _reclaim_in_background(self) -> None:
        """Reclaim the bundles of every backend's sandboxes whose owner died.

        A backend reclaims only when it creates a sandbox, and a node that ran
        one kind of sandbox may run only the other afterwards. Without this,
        the first kind's bundles would stay, with their image pins, which keep
        the images from being evicted.
        """
        for reclaim in (self._reclaim_unowned_bundles, self._reclaim_other_bundles):
            try:
                reclaim()
            except Exception:
                logger.exception("Failed to reclaim sandboxes whose owner is gone")


class BaseSandboxBackend(ABC):
    """Abstract Base Class defining the contract for Sandbox Backends.

    A backend declares its registry ``name`` and the optional
    ``SandboxFeature`` members it implements. ``validate_config`` refuses a
    config that needs one it lacks, so the refusal comes before any image is
    pulled, and the methods for one it lacks raise ``NotImplementedError``.
    A backend that declares none, such as one loaded by import path,
    refuses nothing when the config is built.
    """

    # The name the registry and SandboxConfig.backend select this backend by.
    name: ClassVar[str] = ""
    # The optional features this backend implements.
    supported_features: ClassVar[FrozenSet[SandboxFeature]] = ALL_FEATURES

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

    def _read_account_file(self, sandbox_id: str, path: str) -> str:
        """``/etc/passwd`` or ``/etc/group`` as the running sandbox sees it."""
        try:
            content = self.read_file(sandbox_id, path, _ACCOUNT_FILE_MAX_BYTES)
            return content.decode("utf-8", errors="replace")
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
