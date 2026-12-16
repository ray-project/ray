"""How a sandbox's root filesystem, host mounts and bundle files reach its VM.

A ``RootfsLayout`` is built for each sandbox before its VM launches. It
prepares the sandbox's files on the host, names the helper process the launch
script starts first and the socket the hypervisor connects to, tells the
guest's agent what to mount (``GuestStorage``) and where the container's root
is, and reads and writes the root filesystem's changes for a commit or
checkpoint. ``VirtioFsRootfs``, the one layout so far, serves everything over
one virtio-fs share (``backend.vm.virtiofs``), which needs a hypervisor with
vhost-user-fs, such as Cloud Hypervisor or QEMU. A hypervisor without one,
such as Firecracker, needs a layout that attaches the image and a writable
disk as block devices instead.

Files in a layout's layers that only a user namespace can remove, such as an
overlay's mounted in one, go under ``virtiofs.LAYERS_DIR`` in the bundle,
which a bundle's removal clears through one (``overlayfs.remove_layers``),
even from a process that didn't make the layout. A layout's helper holds the
lock on the pid file next to its socket (``virtiofs.SOCKET``) while it runs,
which such a process waits on too (``wait_for_helper``).
"""

import fcntl
import functools
import logging
import os
import subprocess
import time
from abc import ABC, abstractmethod
from typing import IO, Any, Dict, List, Optional

from ray.experimental.sandbox._internal import overlayfs
from ray.experimental.sandbox.backend.vm import virtiofs
from ray.experimental.sandbox.backend.vm.agent import GuestStorage
from ray.experimental.sandbox.backend.vm.assets import VmAssets
from ray.experimental.sandbox.exceptions import SandboxError

logger = logging.getLogger(__name__)

# Where the guest mounts the share: where Kata's runtime mounts its own.
GUEST_SHARE_DIR = "/run/kata-containers/shared/containers"


class RootfsLayout(ABC):
    """A sandbox's root filesystem, host mounts and bundle files, as its VM
    gets them.

    Built with ``(root_dir, image, spec)``: the sandbox's bundle, the
    image's cached EROFS file, and the container's OCI spec with its
    host-side sources. A restored sandbox's layout is built the same way,
    then ``restore_upper`` fills it before the VM launches.
    """

    @property
    @abstractmethod
    def fs_socket(self) -> Optional[str]:
        """The vhost-user-fs socket the hypervisor connects to, which the
        launch script waits for the helper to make, or None."""

    @abstractmethod
    def helper_command(self, assets: VmAssets) -> Optional[List[str]]:
        """The command the launch script starts before the VM, which serves
        ``fs_socket``, or None for a layout without one."""

    @abstractmethod
    def wait_helper_exit(self, timeout: float = 10.0) -> None:
        """Wait until a stopped VM's helper is gone, so nothing writes in the
        bundle while it's removed, and a new helper can take its place.

        Args:
            timeout: Seconds to wait.

        Raises:
            SandboxError: If it's still there after ``timeout`` seconds.
        """

    @abstractmethod
    def guest_storages(self) -> List[GuestStorage]:
        """What the guest's agent mounts before any container runs."""

    @property
    @abstractmethod
    def guest_root(self) -> str:
        """The container's root filesystem, in the guest."""

    @abstractmethod
    def guest_spec(self, spec: Dict[str, Any]) -> Dict[str, Any]:
        """Point ``spec``'s mounts at their sources in the guest.

        Args:
            spec: The container's OCI spec, with its host-side sources;
                changed in place.

        Returns:
            ``spec``.
        """

    @property
    @abstractmethod
    def files_dir(self) -> str:
        """The host directory of the bundle files the sandbox can write, such
        as /etc/hosts, which a checkpoint saves."""

    @abstractmethod
    def export_upper(
        self, out: IO[bytes], timeout: Optional[float], sparse: bool = False
    ) -> None:
        """Write the root filesystem's changes to ``out`` as a tar, with
        their owners and overlay markers, as a commit's layers take them.

        Args:
            out: The file to write the tar to.
            timeout: Seconds it may take, or None for no limit.
            sparse: Keep sparse files' holes, for a checkpoint.

        Raises:
            SandboxError: If reading them fails.
        """

    @abstractmethod
    def restore_upper(self, archive: str) -> None:
        """Fill the root filesystem's changes from a tar from
        ``export_upper``, before the VM launches.

        Args:
            archive: A tar from ``export_upper``.

        Raises:
            SandboxError: If writing them fails.
        """

    @abstractmethod
    def remove(self) -> None:
        """Remove the layers, once nothing uses them."""


class VirtioFsRootfs(RootfsLayout):
    """The sandbox's root filesystem and host paths, on its virtio-fs share.

    The root filesystem is a kernel overlay of the image's EROFS image and an
    upper layer in the bundle, mounted in virtiofsd's namespaces, which
    serve it with the host mounts and the bundle files (see
    ``backend.vm.virtiofs``). The layers' files are owned by the ids the
    overlay is mounted with, so the host reads and writes them through
    ``RootfsOverlay.wrap_in_userns``.
    """

    def __init__(self, root_dir: str, image: str, spec: Dict[str, Any]):
        self.root_dir = root_dir
        self.mounts = virtiofs.host_mounts(spec, root_dir)
        self.share = virtiofs.prepare_share(root_dir, self.mounts)
        self.layers = os.path.join(root_dir, virtiofs.LAYERS_DIR)
        self.upper = os.path.join(self.layers, "upper")
        self.socket = os.path.join(root_dir, virtiofs.SOCKET)
        self.overlay = overlayfs.prepare(
            image=image,
            mountpoint=os.path.join(self.share, virtiofs.ROOTFS),
            bundle_dir=root_dir,
            layers_dir=self.layers,
        )
        if _maps_only_root(self.overlay):
            _warn_owners_lost()
        virtiofs.stage_bundle_files(spec, root_dir)

    @property
    def fs_socket(self) -> str:
        return self.socket

    def helper_command(self, assets: VmAssets) -> List[str]:
        """The command that mounts the overlay and serves the share."""
        return self.overlay.wrap(
            virtiofs.serve_command(
                assets.virtiofsd, self.share, self.socket, self.mounts
            )
        )

    def wait_helper_exit(self, timeout: float = 10.0) -> None:
        """Wait until a stopped VM's virtiofsd is gone.

        It dies after the launch process, by its parent-death signal. Until
        then it holds its pid file's lock, which a new virtiofsd for the
        bundle can't take, and its namespace keeps the overlay mounted, which
        a new mount of the same layers can't share.
        """
        wait_for_helper(self.root_dir, timeout)

    def guest_storages(self) -> List[GuestStorage]:
        # As Kata's runtime mounts its kataShared share.
        return [
            GuestStorage(
                driver="virtio-fs",
                source=virtiofs.SHARED_FS_TAG,
                fstype="virtiofs",
                options=("nodev",),
                mount_point=GUEST_SHARE_DIR + "/",
            )
        ]

    @property
    def guest_root(self) -> str:
        return f"{GUEST_SHARE_DIR}/{virtiofs.ROOTFS}"

    def guest_spec(self, spec: Dict[str, Any]) -> Dict[str, Any]:
        return virtiofs.guest_spec(spec, self.root_dir, GUEST_SHARE_DIR, self.mounts)

    @property
    def files_dir(self) -> str:
        return os.path.join(self.share, virtiofs.FILES)

    def export_upper(
        self, out: IO[bytes], timeout: Optional[float], sparse: bool = False
    ) -> None:
        """Write the upper layer to ``out`` as a tar, its owners and overlay
        markers kept. Deletions are 0/0 character devices, and opaque
        directories carry an overlay xattr, trusted or, for an overlay
        mounted in a user namespace, user. ``sparse`` keeps sparse files'
        holes (``virtiofs.tar_upper_command``)."""
        proc = subprocess.run(
            self.overlay.wrap_in_userns(
                virtiofs.tar_upper_command(self.upper, sparse=sparse)
            ),
            stdout=out,
            stderr=subprocess.PIPE,
            timeout=timeout,
        )
        if proc.returncode != 0:
            raise SandboxError(
                "Failed to read the sandbox's root filesystem changes: "
                f"{proc.stderr.decode('utf-8', errors='replace').strip()}"
            )

    def restore_upper(self, archive: str) -> None:
        """Fill the upper layer from a tar from ``export_upper``, before the
        overlay is mounted."""
        os.makedirs(self.upper, exist_ok=True)
        # With no timeout, as the checkpoint wrote it.
        proc = subprocess.run(
            self.overlay.wrap_in_userns(
                virtiofs.untar_upper_command(self.upper, archive)
            ),
            capture_output=True,
        )
        if proc.returncode != 0:
            raise SandboxError(
                "Failed to restore the sandbox's root filesystem changes: "
                f"{proc.stderr.decode('utf-8', errors='replace').strip()}"
            )

    def remove(self) -> None:
        """Remove the layers, once nothing has the overlay mounted."""
        overlayfs.remove_layers(self.layers)


def wait_for_helper(root_dir: str, timeout: float = 10.0) -> None:
    """Wait until the helper of a bundle's stopped VM is gone, by the lock it
    holds on its pid file while it runs. It needs no layout, so a process
    that didn't make the bundle's, such as one reclaiming a dead owner's
    bundle, can wait too.

    Args:
        root_dir: The sandbox's bundle directory.
        timeout: Seconds to wait.

    Raises:
        SandboxError: If it's still there after ``timeout`` seconds.
    """
    try:
        fd = os.open(os.path.join(root_dir, f"{virtiofs.SOCKET}.pid"), os.O_RDONLY)
    except FileNotFoundError:
        return
    deadline = time.monotonic() + timeout
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise SandboxError(
                        f"The VM's virtiofsd didn't exit within {timeout:g} " "seconds."
                    ) from None
                time.sleep(0.01)
    finally:
        os.close(fd)


def _maps_only_root(overlay: overlayfs.RootfsOverlay) -> bool:
    """Whether ``overlay``'s user namespace maps root alone, so files in the
    image owned by other ids lose their owners."""
    return (
        overlay.userns is overlayfs.UserNamespaceType.PRIVATE
        and overlay.id_maps is None
        and os.getuid() != 0
    )


@functools.lru_cache(maxsize=None)
def _warn_owners_lost() -> None:
    """Say once per process that the image's owners are lost."""
    logger.warning(
        "This worker has neither mount privileges nor subordinate ids, so "
        "files in a VM sandbox's image owned by anyone but root lose their "
        "owners. List subordinate ids for the worker's user in /etc/subuid "
        "and /etc/subgid to keep them."
    )
