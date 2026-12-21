"""Utility helpers for sandbox checkpoint and restore operations.

This module encapsulates:
- Filesystem tree copying with permission/sudo fallback for root-owned guest files.
- Atomic bundle staging and rollback via the StagedCheckpoint context manager.
- Manifest creation and schema validation for checkpoint bundles.
- Permission tightening for sensitive guest memory dumps and rootfs state.
"""

import dataclasses
import errno
import json
import logging
import os
import posixpath
import shutil
import stat
import subprocess
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from ray.experimental.sandbox._internal.image_utils import is_local_image
from ray.experimental.sandbox.config import SandboxConfig, parse_memory_bytes
from ray.experimental.sandbox.exceptions import (
    SandboxError,
)

logger = logging.getLogger(__name__)


def _copy_ownership(src: str, dst: str) -> None:
    """Give every entry under ``dst`` the owner of its counterpart in ``src``.

    ``shutil.copytree`` keeps modes and times but not owners, so without
    this a guest user's files would come back owned by whoever copied them.
    Only root can hand files to other users; anyone else keeps their own.
    """
    if os.geteuid() != 0:
        return
    # An EROFS sandbox's rootfs holds only the gVisor filestore, which the
    # copy leaves out, so dst is empty. Its owner doesn't matter, and setting
    # it would fail on root-squashed storage.
    if not os.listdir(dst):
        return
    for dirpath, dirnames, filenames in os.walk(dst):
        rel = os.path.relpath(dirpath, dst)
        for name in [None, *dirnames, *filenames]:
            dst_path = dirpath if name is None else os.path.join(dirpath, name)
            src_path = os.path.normpath(
                os.path.join(src, rel) if name is None else os.path.join(src, rel, name)
            )
            try:
                st = os.lstat(src_path)
            except FileNotFoundError:
                continue
            try:
                os.lchown(dst_path, st.st_uid, st.st_gid)
            except PermissionError as err:
                raise SandboxError(
                    f"Can't give '{dst_path}' its owner {st.st_uid}:{st.st_gid} "
                    f"({err}). Checkpoints keep the owners of the sandbox's files, "
                    "so they need storage where root can set owners: an NFS "
                    "export needs no_root_squash."
                ) from err


def copy_fs_tree(
    src: str,
    dst: str,
    ignore_patterns: Optional[List[str]] = None,
) -> None:
    """Copy a filesystem directory tree, keeping modes, times and owners.

    Falls back to ``sudo cp -a`` for root-owned guest files that the caller
    can't read.
    """
    ignore_fn = shutil.ignore_patterns(*ignore_patterns) if ignore_patterns else None
    try:
        shutil.copytree(src, dst, dirs_exist_ok=True, ignore=ignore_fn, symlinks=True)
        _copy_ownership(src, dst)
    except (PermissionError, shutil.Error) as err:
        if os.geteuid() != 0 and shutil.which("sudo"):
            # -n: fail rather than wait for a password nobody can type.
            os.makedirs(dst, exist_ok=True)
            cmd = ["sudo", "-n", "cp", "-a", os.path.join(src, "."), dst]
            res = subprocess.run(cmd, capture_output=True, text=True)
            if res.returncode != 0:
                raise OSError(
                    f"Failed to copy '{src}' to '{dst}' with sudo: {res.stderr}"
                ) from err
            if ignore_patterns:
                for pat in ignore_patterns:
                    subprocess.run(
                        ["sudo", "-n", "find", dst, "-name", pat, "-delete"],
                        capture_output=True,
                    )
        else:
            raise


def get_current_node_id() -> Optional[str]:
    """Get current Ray node ID, or hostname fallback if Ray is not initialized."""
    try:
        import ray

        if ray.is_initialized():
            node_id = ray.get_runtime_context().get_node_id()
            if node_id:
                return str(node_id)
    except Exception:
        pass
    import socket

    return socket.gethostname()


class CheckpointPath(str):
    """String path to a sandbox checkpoint bundle carrying scheduling metadata.

    Subclasses ``str`` for 100% backward compatibility with filesystem path
    operations (``os.path``, ``open``, equality with ``str``), while carrying
    ``node_id``, ``remote``, ``cpu``, and ``memory`` so ``sandbox.restore()``
    can schedule the restored actor onto the right node with the right resources
    even when the driver is on a different node than a node-local checkpoint.
    """

    node_id: Optional[str]
    remote: bool
    cpu: Optional[float]
    memory: Optional[Any]

    def __new__(
        cls,
        path: str,
        *,
        node_id: Optional[str] = None,
        remote: bool = False,
        cpu: Optional[float] = None,
        memory: Optional[Any] = None,
    ):
        obj = super().__new__(cls, path)
        obj.node_id = node_id
        obj.remote = bool(remote)
        obj.cpu = cpu
        obj.memory = memory
        return obj

    def __reduce__(self):
        return (
            self.__class__,
            (str(self),),
            {
                "node_id": self.node_id,
                "remote": self.remote,
                "cpu": self.cpu,
                "memory": self.memory,
            },
        )


def create_manifest(
    sandbox_id: str,
    config: SandboxConfig,
    cwd: str,
    leave_running: bool,
    remote: bool = False,
    node_id: Optional[str] = None,
    compression: str = "none",
    cidr_allowlist: Optional[List[str]] = None,
    image_fingerprint: Optional[str] = None,
) -> Dict[str, Any]:
    """Generate the manifest metadata dictionary for a checkpoint bundle.

    Args:
        sandbox_id: The checkpointed sandbox's ID.
        config: The checkpointed sandbox's configuration.
        cwd: The sandbox's working directory.
        leave_running: Whether the source kept running.
        remote: Whether the checkpoint is on storage that every node shares.
        node_id: The node the checkpoint was taken on; the current one if
            None.
        compression: The memory image's compression.
        cidr_allowlist: The egress allowlist in force at the checkpoint,
            which ``set_egress_allowlist`` may have changed since creation;
            ``config.cidr_allowlist`` if None.
        image_fingerprint: ``erofs_superblock_fingerprint`` of the root
            filesystem image the sandbox ran on, if known.

    Returns:
        The manifest.
    """
    if cidr_allowlist is None:
        cidr_allowlist = config.cidr_allowlist
    return {
        "version": "1.0",
        "created_at": time.time(),
        "sandbox_id": sandbox_id,
        "node_id": node_id or get_current_node_id(),
        "remote": bool(remote),
        # How the memory image is compressed: restore can load memory in
        # the background only from an uncompressed one.
        "compression": compression,
        "image": config.image,
        # The root filesystem image's superblock: a restore needs an
        # identical one (see erofs_superblock_fingerprint).
        "image_fingerprint": image_fingerprint,
        # The source's config came through an _oci_spec_transform_fn, which
        # can't be saved; a restore must pass the same one.
        "oci_spec_transform": config._oci_spec_transform_fn is not None,
        "cwd": cwd,
        "config": {
            "image": config.image,
            "cpu": config.cpu,
            "memory": config.memory,
            "network": config.network,
            "shell": config.shell,
            "rootless": config.rootless,
            "env": config.env,
            "workdir": config.workdir,
            "capabilities": config.capabilities,
            "dns": config.dns,
            "cidr_allowlist": cidr_allowlist,
            "disk": config.disk,
            "mounts": config.mounts,
            "oom_score_adj": config.oom_score_adj,
            "_ignore_cgroups": getattr(config, "_ignore_cgroups", False),
        },
        "state_dir": "state",
        "fs_dir": "fs",
        "leave_running": leave_running,
    }


# Caps on the checkpoint files restore reads into memory.
MAX_MANIFEST_BYTES = 16 * 1024 * 1024
MAX_HOSTS_BYTES = 1024 * 1024


def _check_owned(path: str, st: os.stat_result) -> None:
    """Refuse a checkpoint entry that someone other than this user or root
    can write.

    ``StagedCheckpoint.harden_permissions`` leaves every top-level entry of a
    checkpoint owned by the user that took it, with no group or other write
    permission. Anything else was written or can be changed by someone else.
    """
    if st.st_uid not in (os.geteuid(), 0) or st.st_mode & 0o022:
        raise SandboxError(
            f"Refusing to restore from '{path}': it is owned by uid {st.st_uid} "
            f"with mode {stat.filemode(st.st_mode)}. A checkpoint restores "
            "only from files that the restoring user or root owns and that no "
            "group or other user can write, as checkpoint() leaves them."
        )


def read_checkpoint_file(
    checkpoint_path: str,
    name: str,
    max_bytes: int,
    require_owned: bool = False,
) -> Optional[bytes]:
    """Read a regular file at the top of a checkpoint, never through a link.

    Args:
        checkpoint_path: The checkpoint directory.
        name: The file's name in it.
        max_bytes: The largest file to read.
        require_owned: Also refuse a file that the restoring user or root
            doesn't own, or that a group or other user can write.

    Returns:
        The file's contents, or None if the checkpoint has no such entry.

    Raises:
        SandboxError: If the entry is a symbolic link or not a regular file,
            is larger than ``max_bytes``, or, with ``require_owned``, isn't
            owned and protected as ``checkpoint()`` leaves it.
    """
    path = os.path.join(checkpoint_path, name)
    try:
        # O_NONBLOCK keeps a FIFO from stalling the open.
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        return None
    except OSError as err:
        if err.errno == errno.ELOOP:
            raise SandboxError(
                f"Refusing to restore from '{path}': it is a symbolic link."
            ) from err
        raise
    with os.fdopen(fd, "rb") as f:
        st = os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode):
            raise SandboxError(
                f"Refusing to restore from '{path}': it is not a regular file."
            )
        if require_owned:
            _check_owned(path, st)
        data = f.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise SandboxError(
            f"Refusing to restore from '{path}': it is larger than "
            f"{max_bytes} bytes."
        )
    return data


def checkpoint_subdir(
    checkpoint_path: str, *names: str, require_owned: bool = False
) -> Optional[str]:
    """A directory inside a checkpoint, reached without following links.

    Args:
        checkpoint_path: The checkpoint directory.
        *names: The path's components below it.
        require_owned: Also refuse a directory on the way that the restoring
            user or root doesn't own, or that a group or other user can
            write.

    Returns:
        The directory's path, or None if the checkpoint has no such entry.

    Raises:
        SandboxError: If a component is a symbolic link or not a directory,
            or, with ``require_owned``, isn't owned and protected as
            ``checkpoint()`` leaves it.
    """
    path = checkpoint_path
    for name in names:
        path = os.path.join(path, name)
        try:
            st = os.lstat(path)
        except FileNotFoundError:
            return None
        if not stat.S_ISDIR(st.st_mode):
            kind = "a symbolic link" if stat.S_ISLNK(st.st_mode) else "not a directory"
            raise SandboxError(f"Refusing to restore from '{path}': it is {kind}.")
        if require_owned:
            _check_owned(path, st)
    return path


def load_checkpoint_manifest(
    checkpoint_path: str, require_owned: bool = False
) -> Tuple[Dict[str, Any], str]:
    """Validate and load the manifest from a checkpoint bundle directory.

    The manifest and the state directory are reached without following
    symbolic links.

    Args:
        checkpoint_path: Path to the checkpoint bundle directory.
        require_owned: Also refuse a checkpoint directory, manifest or state
            directory that the restoring user or root doesn't own, or that a
            group or other user can write. Restore passes it: it runs as
            root and acts on what the checkpoint says.

    Returns:
        A tuple of (manifest_dict, state_dir_path).

    Raises:
        SandboxError: If the checkpoint is incomplete, malformed, or, with
            ``require_owned``, writable by someone else.
    """
    if require_owned:
        _check_owned(checkpoint_path, os.stat(checkpoint_path))
    manifest_data = read_checkpoint_file(
        checkpoint_path,
        "manifest.json",
        MAX_MANIFEST_BYTES,
        require_owned=require_owned,
    )
    if manifest_data is None:
        raise SandboxError(
            f"Missing manifest.json in checkpoint directory '{checkpoint_path}'."
        )
    state_dir = checkpoint_subdir(checkpoint_path, "state", require_owned=require_owned)
    if state_dir is None:
        raise SandboxError(
            f"Missing state directory in checkpoint directory '{checkpoint_path}'."
        )
    try:
        manifest = json.loads(manifest_data.decode("utf-8"))
    except ValueError as err:
        raise SandboxError(
            f"Malformed manifest.json in checkpoint directory '{checkpoint_path}': "
            f"{err}"
        ) from err
    if not isinstance(manifest, dict):
        raise SandboxError(
            f"Malformed manifest.json in checkpoint directory '{checkpoint_path}'."
        )
    return manifest, state_dir


# Configuration that the checkpointed memory state depends on: the image
# and the mounts and network stack that the guest kernel was saved with,
# plus what runsc's restore spec validation (on by default) compares:
# process.cwd, which is the ``workdir``, process.capabilities, and the
# dev.gvisor.* annotations, which carry ``disk`` as the rootfs overlay size.
# A restore can't change them.
_RESTORE_IMMUTABLE_FIELDS = (
    "image",
    "network",
    "workdir",
    "rootless",
    "capabilities",
    "disk",
    "mounts",
)


def _same_saved_value(field: str, override: Any, recorded: Any) -> bool:
    """Whether a restore override means the value the checkpoint recorded.

    A size and a path have more than one spelling: ``disk=67108864`` is
    ``disk="64Mi"``, ``workdir="/workspace/"`` is ``workdir="/workspace"``,
    and a local image archive is recorded by its absolute path.
    """
    if override == recorded:
        return True
    try:
        if field == "image" and is_local_image(override) and is_local_image(recorded):
            return os.path.abspath(override) == os.path.abspath(recorded)
        if field == "disk":
            return (parse_memory_bytes(override) or 0) == (
                parse_memory_bytes(recorded) or 0
            )
        if field == "workdir" and isinstance(recorded, str):
            return posixpath.normpath(override) == posixpath.normpath(recorded)
    except (TypeError, ValueError):
        pass
    return False


def build_restored_config(
    manifest: Dict[str, Any],
    cpu: Optional[float] = None,
    memory: Optional[Any] = None,
    **kwargs,
) -> SandboxConfig:
    """Build the SandboxConfig for a restored sandbox from manifest metadata.

    The restored sandbox keeps the checkpointed configuration. Overrides in
    ``cpu``, ``memory`` and ``kwargs`` (such as ``env``, ``dns``,
    ``cidr_allowlist``, ``timeout_seconds``, ``_oci_spec_transform_fn`` and
    ``_ignore_cgroups``) replace the recorded values; None means no
    override.

    Args:
        manifest: The checkpoint's manifest.
        cpu: CPU override, or None.
        memory: Memory override, or None.
        **kwargs: Other SandboxConfig overrides; unknown keys are ignored.

    Returns:
        The restored sandbox's configuration.

    Raises:
        SandboxError: If an override changes a field in
            ``_RESTORE_IMMUTABLE_FIELDS``, which the restored memory state
            depends on, if the source used an ``_oci_spec_transform_fn``
            and the restore doesn't pass one, or if the checkpoint is of a
            sandbox with a read-only root filesystem.
    """
    cfg_dict = dict(manifest.get("config", {}))
    # Checkpoints from before the ``readonly`` option was removed record it.
    # The memory state of a read-only sandbox was saved with a root
    # filesystem that has no overlay, a host-backed workdir and a tmpfs on
    # /tmp, none of which a sandbox gets now, and runsc restores only into
    # the spec the checkpoint was taken with.
    if cfg_dict.pop("readonly", False):
        raise SandboxError(
            "The checkpoint is of a sandbox created with readonly=True, an "
            "option this Ray version no longer has: every sandbox now has a "
            "writable root filesystem, and the checkpoint's saved state "
            "depends on a read-only one. Restore it with the Ray version "
            "that took it."
        )
    if cpu is not None:
        cfg_dict["cpu"] = cpu
    if memory is not None:
        cfg_dict["memory"] = memory

    valid_fields = {f.name for f in dataclasses.fields(SandboxConfig)}
    if (
        manifest.get("oci_spec_transform")
        and kwargs.get("_oci_spec_transform_fn") is None
    ):
        raise SandboxError(
            "The checkpointed sandbox was created with an _oci_spec_transform_fn, "
            "which a checkpoint can't save, and runsc restores only into the same "
            "spec. Pass the same _oci_spec_transform_fn to restore."
        )
    for k, v in kwargs.items():
        if k not in valid_fields or v is None:
            continue
        if k in _RESTORE_IMMUTABLE_FIELDS and k in cfg_dict:
            if not _same_saved_value(k, v, cfg_dict[k]):
                raise SandboxError(
                    f"Cannot restore with {k}={v!r}: the checkpoint was taken "
                    f"with {k}={cfg_dict[k]!r}, and its saved memory state "
                    f"depends on it. Restore without overriding {k!r}."
                )
            # Keep the recorded spelling: runsc compares the restored spec
            # with the saved one as written.
            continue
        cfg_dict[k] = v

    if cfg_dict.get("network") not in ("public", "host") and kwargs.get("dns") is None:
        cfg_dict["dns"] = None
    if cfg_dict.get("disk") is None:
        cfg_dict.pop("disk", None)

    return SandboxConfig(**cfg_dict)


class StagedCheckpoint:
    """Context manager managing atomic checkpoint bundle staging and swap.

    Writes all checkpoint state to a temporary sibling directory. Upon successful
    exit, it atomically swaps the staged directory into `target_path`. If an existing
    bundle is present at `target_path`, it is backed up and safely restored if
    the swap fails.
    """

    def __init__(self, target_path: str):
        self.target_path = os.path.abspath(target_path)
        self.staging_id = uuid.uuid4().hex[:8]
        self.staging_path = f"{self.target_path}.tmp.{self.staging_id}"
        self.backup_path = f"{self.target_path}.old.{self.staging_id}"
        self.state_dir = os.path.join(self.staging_path, "state")
        self.fs_dir = os.path.join(self.staging_path, "fs")
        self._has_backup = False
        self._swap_succeeded = False
        # Leave the staging directory in place if the checkpoint fails, for
        # a save that may still be writing into it.
        self.keep_staging = False

    def __enter__(self) -> "StagedCheckpoint":
        # The swap moves whatever is at target_path aside and deletes it, so
        # only ever replace an earlier checkpoint.
        if (
            os.path.isdir(self.target_path)
            and os.listdir(self.target_path)
            and not os.path.isfile(os.path.join(self.target_path, "manifest.json"))
        ):
            raise SandboxError(
                f"Checkpoint path '{self.target_path}' is a non-empty directory "
                "that doesn't hold a checkpoint. Choose a new or empty directory, "
                "or an earlier checkpoint to replace."
            )
        parent_dir = os.path.dirname(self.target_path)
        os.makedirs(parent_dir, mode=0o700, exist_ok=True)
        os.makedirs(self.staging_path, mode=0o700, exist_ok=True)
        os.makedirs(self.state_dir, mode=0o700, exist_ok=True)
        os.makedirs(self.fs_dir, mode=0o700, exist_ok=True)
        return self

    def copy_bundle_filesystems(
        self,
        root_dir: str,
        sandbox_id: str,
    ) -> None:
        """Snapshot the container overlay filesystem into staging."""
        saved_rootfs = os.path.join(root_dir, "rootfs")
        if os.path.isdir(saved_rootfs):
            dest_rootfs = os.path.join(self.fs_dir, "rootfs")
            try:
                copy_fs_tree(
                    saved_rootfs,
                    dest_rootfs,
                    ignore_patterns=[".gvisor.filestore*"],
                )
            except Exception as e:
                raise SandboxError(
                    f"Failed to copy rootfs overlay for sandbox '{sandbox_id}': {e}"
                ) from e

        bundle_config_path = os.path.join(root_dir, "config.json")
        if os.path.isfile(bundle_config_path):
            shutil.copy2(
                bundle_config_path, os.path.join(self.staging_path, "config.json")
            )

        for net_file in ("resolv.conf", "hosts"):
            net_file_path = os.path.join(root_dir, net_file)
            if os.path.isfile(net_file_path):
                shutil.copy2(net_file_path, os.path.join(self.staging_path, net_file))

    def write_manifest(self, manifest: Dict[str, Any]) -> None:
        """Write the bundle manifest to manifest.json inside staging."""
        manifest_path = os.path.join(self.staging_path, "manifest.json")
        with open(manifest_path, "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=2)

    def harden_permissions(self, rootless: bool = False) -> None:
        """Ensure bundle outer directory and memory dumps are properly restricted,
        while preserving guest file mode permissions inside fs/ intact.
        Permissions are restricted to owner only (0700/0600) to protect memory dumps
        and environment secrets even on shared cross-node filesystems.
        """
        paths_to_harden = [self.staging_path, self.state_dir]
        for top_file in ("manifest.json", "config.json", "resolv.conf", "hosts"):
            p = os.path.join(self.staging_path, top_file)
            if os.path.isfile(p):
                paths_to_harden.append(p)

        dir_mode = "0700"
        file_mode = "0600"
        state_mode = "u+rwX,go-rwx"
        dir_octal = 0o700
        file_octal = 0o600

        if not rootless and os.geteuid() != 0 and shutil.which("sudo"):
            uid = os.getuid()
            gid = os.getgid()
            # Not fs/: the guest's files keep their owners.
            subprocess.run(
                ["sudo", "-n", "chown", f"{uid}:{gid}", *paths_to_harden],
                capture_output=True,
            )
            subprocess.run(
                ["sudo", "-n", "chown", "-R", f"{uid}:{gid}", self.state_dir],
                capture_output=True,
            )
            for path in paths_to_harden:
                if os.path.isdir(path):
                    subprocess.run(
                        ["sudo", "-n", "chmod", dir_mode, path],
                        capture_output=True,
                    )
                elif os.path.isfile(path):
                    subprocess.run(
                        ["sudo", "-n", "chmod", file_mode, path],
                        capture_output=True,
                    )
            subprocess.run(
                ["sudo", "-n", "chmod", "-R", state_mode, self.state_dir],
                capture_output=True,
            )
        else:
            try:
                for path in paths_to_harden:
                    if os.path.isdir(path):
                        os.chmod(path, dir_octal)
                    elif os.path.isfile(path):
                        os.chmod(path, file_octal)
                subprocess.run(
                    ["chmod", "-R", state_mode, self.state_dir],
                    capture_output=True,
                )
            except OSError:
                pass

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            # Operation failed: clean up staging directory.
            # Any previously valid checkpoint at target_path is untouched.
            if not self.keep_staging and os.path.exists(self.staging_path):
                shutil.rmtree(self.staging_path, ignore_errors=True)
            return False

        # Attempt atomic swap
        if os.path.exists(self.target_path):
            os.replace(self.target_path, self.backup_path)
            self._has_backup = True

        try:
            os.replace(self.staging_path, self.target_path)
            self._swap_succeeded = True
        except Exception:
            if self._has_backup and os.path.exists(self.backup_path):
                try:
                    os.replace(self.backup_path, self.target_path)
                except Exception as rollback_err:
                    logger.warning(
                        f"Failed to restore checkpoint backup from '{self.backup_path}' "
                        f"to '{self.target_path}': {rollback_err}. "
                        f"Backup remains at '{self.backup_path}'."
                    )
            raise
        finally:
            if (
                self._swap_succeeded
                and self._has_backup
                and os.path.exists(self.backup_path)
            ):
                shutil.rmtree(self.backup_path, ignore_errors=True)
        return False
