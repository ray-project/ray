"""A sandbox VM's filesystems: one virtio-fs share, served by virtiofsd.

As Kata's runtime and Agent Substrate do, the sandbox's root filesystem is a
kernel overlay merged on the host: the image is its lower layer, and a
directory in the bundle its upper, so every write the sandbox makes lands on
the node's disk rather than in guest RAM, and a commit or checkpoint reads it
on the host. The gVisor backend's overlay machinery (``_internal.overlayfs``)
mounts it, in a user namespace of its own where the worker lacks mount
privileges, and virtiofsd runs in the same namespaces, serving a directory
in the bundle, ``share/``:

- ``rootfs/``: the merged overlay, the container's root filesystem.
- ``files/``: the bundle files the spec bind-mounts, such as /etc/hosts.
- ``m0/``, ``m1/``, ...: the host paths the sandbox mounts, each bound
  there, with every mount under it, read-only unless its mount is writable.

In the guest, kata-agent mounts the share once, the container runs on its
``rootfs/``, and the spec's bind mounts point into it. virtiofsd's ``auto``
cache lets files added under a host directory later appear within about a
second, and its ``find-paths`` migration lets a restored guest reopen its
files by path on a new virtiofsd.
"""

import os
import shlex
import shutil
import sys
from dataclasses import dataclass
from typing import Any, Dict, List

# The share's directory in the bundle, virtiofsd's socket, and the overlay's
# layers, which stay outside the share.
SHARE_DIR = "share"
# The share's virtio-fs tag, as Kata's runtime names its share.
SHARED_FS_TAG = "kataShared"
SOCKET = "virtiofs.sock"
LAYERS_DIR = "rootfs-layers"
# The share's parts.
ROOTFS = "rootfs"
FILES = "files"
# Makes a read-only bind's every mount read-only, in virtiofsd's namespace.
_READONLY_SEAL = os.path.join(os.path.dirname(__file__), "readonly_seal.py")


@dataclass(frozen=True)
class HostMount:
    """A host path bind-mounted into the share.

    Attributes:
        index: The mount's index in the spec's mounts.
        source: The host path.
        name: Its name in the share.
        readonly: Whether the sandbox may only read it.
    """

    index: int
    source: str
    name: str
    readonly: bool


def _is_bind(mount: Dict[str, Any]) -> bool:
    """Whether an OCI mount is a bind mount: ``type`` "bind", or, as runc
    writes them, a ``bind`` or ``rbind`` option with any type."""
    return mount.get("type") == "bind" or bool(
        {"bind", "rbind"} & set(mount.get("options") or [])
    )


def host_mounts(spec: Dict[str, Any], bundle: str) -> List[HostMount]:
    """The bind mounts of ``spec`` whose sources are host paths. The bundle's
    own files, such as /etc/hosts, are copied into the share instead.

    Args:
        spec: The container's OCI spec.
        bundle: The sandbox's bundle directory.

    Returns:
        One entry per such mount, in the spec's order.
    """
    bundle = os.path.realpath(bundle)
    found = []
    for index, mount in enumerate(spec.get("mounts") or []):
        if not _is_bind(mount):
            continue
        source = os.path.realpath(mount.get("source") or "")
        if os.path.dirname(source) == bundle:
            continue
        found.append(
            HostMount(
                index=index,
                source=source,
                name=f"m{len(found)}",
                readonly="ro" in (mount.get("options") or []),
            )
        )
    return found


def prepare_share(bundle: str, mounts: List[HostMount]) -> str:
    """Create the share's directory, with a mount point for the root
    filesystem and each host path, and a directory for the bundle files.

    Args:
        bundle: The sandbox's bundle directory.
        mounts: The host paths, from ``host_mounts``.

    Returns:
        The share's directory.

    Raises:
        FileNotFoundError: If a host path doesn't exist.
    """
    share = os.path.join(bundle, SHARE_DIR)
    # It's there already for a sandbox restored in place.
    for directory in (share, os.path.join(share, ROOTFS), os.path.join(share, FILES)):
        os.makedirs(directory, 0o755, exist_ok=True)
    for mount in mounts:
        target = os.path.join(share, mount.name)
        if os.path.isdir(mount.source):
            os.makedirs(target, 0o755, exist_ok=True)
        elif os.path.exists(mount.source):
            with open(target, "a"):
                pass
        else:
            raise FileNotFoundError(f"mount source {mount.source!r} doesn't exist")
    return share


def stage_bundle_files(spec: Dict[str, Any], bundle: str) -> None:
    """Copy the bundle files ``spec`` bind-mounts into the share, where the
    sandbox's writes to them land on the host too.

    Args:
        spec: The container's OCI spec, with its host-side sources.
        bundle: The sandbox's bundle directory.

    Raises:
        ValueError: If such a mount's source isn't a file.
    """
    bundle = os.path.realpath(bundle)
    files = os.path.join(bundle, SHARE_DIR, FILES)
    for mount in spec.get("mounts") or []:
        source = os.path.realpath(mount.get("source") or "")
        if not _is_bind(mount) or os.path.dirname(source) != bundle:
            continue
        if not os.path.isfile(source):
            raise ValueError(
                f"Bind mount source {mount.get('source')!r} in the sandbox's "
                "bundle isn't a file."
            )
        shutil.copy2(source, os.path.join(files, os.path.basename(source)))


def guest_spec(
    spec: Dict[str, Any], bundle: str, share_path: str, mounts: List[HostMount]
) -> Dict[str, Any]:
    """Point ``spec``'s bind mounts at their sources in the guest's share.

    Args:
        spec: The container's OCI spec, with its host-side sources; changed in
            place.
        bundle: The sandbox's bundle directory.
        share_path: Where the share is mounted in the guest.
        mounts: The host paths, from ``host_mounts``.

    Returns:
        ``spec``.
    """
    shared = {mount.index: mount for mount in mounts}
    bundle = os.path.realpath(bundle)
    share_path = share_path.rstrip("/")
    for index, mount in enumerate(spec.get("mounts") or []):
        if index in shared:
            mount["source"] = f"{share_path}/{shared[index].name}"
            continue
        source = os.path.realpath(mount.get("source") or "")
        if _is_bind(mount) and os.path.dirname(source) == bundle:
            mount["source"] = f"{share_path}/{FILES}/{os.path.basename(source)}"
    return spec


def serve_command(
    virtiofsd: str, share: str, socket: str, mounts: List[HostMount]
) -> List[str]:
    """The command that binds ``mounts`` into ``share`` and serves it.

    It runs with the root filesystem's overlay mounted (see
    ``RootfsOverlay.wrap``), in the overlay's namespaces, so virtiofsd sees
    the merged tree and the binds. A read-only bind is read-only with every
    mount under its source, as a gVisor sandbox's is, or virtiofsd doesn't
    start (``readonly_seal``). virtiofsd then pivots into the share in
    namespaces of its own (its ``namespace`` sandbox), so it can reach
    nothing else.

    With no ``mounts``, only the guest changes what the share holds, so it
    caches what it read, and the attributes and names it looked up, for good.
    Otherwise it drops a file's cached pages at each open, and every command
    reads its interpreter and libraries again. Changes to a host path must
    reach the sandbox, so a share with one is cached for a second at a time.

    Args:
        virtiofsd: The virtiofsd binary.
        share: The share's directory, from ``prepare_share``.
        socket: virtiofsd's vhost-user socket.
        mounts: The host paths, from ``host_mounts``.

    Returns:
        The argv.
    """
    q = shlex.quote
    binds = [
        f"mount --rbind {q(mount.source)} {q(os.path.join(share, mount.name))}"
        for mount in mounts
    ]
    readonly = [os.path.join(share, mount.name) for mount in mounts if mount.readonly]
    if readonly:
        seal = [sys.executable, "-I", "-S", _READONLY_SEAL, *readonly]
        binds.append(" ".join(q(arg) for arg in seal))
    serve = [
        virtiofsd,
        f"--shared-dir={share}",
        f"--socket-path={socket}",
        "--sandbox=namespace",
        "--cache=auto" if mounts else "--cache=always",
        # The root filesystem's overlay and each bind are mounts of their own
        # in the share; the guest sees each as a submount, so inode numbers
        # from different filesystems never collide.
        "--announce-submounts",
        # File capabilities and the like reach the sandbox.
        "--xattr",
        # Raising RLIMIT_NOFILE past the hard limit needs privileges a user
        # namespace lacks; the script raises the soft limit to it instead.
        "--rlimit-nofile=0",
        # O_PATH fds, since an overlay can't produce file handles to decode.
        "--inode-file-handles=never",
        # With no thread pool, a snapshot's GET_VRING_BASE waits for the
        # request in flight, as Agent Substrate found.
        "--thread-pool-size=0",
        # A restored guest reopens the files it holds by their paths in the
        # share, on a new virtiofsd; one with no path gets EIO, rather than
        # the restore failing.
        "--migration-mode=find-paths",
        "--migration-on-error=guest-error",
        "--log-level=warn",
    ]
    # With --inode-file-handles=never, virtiofsd holds a file open for each
    # inode the guest has cached, which a big tree in the sandbox makes many
    # of, so it gets all the files the hard limit allows.
    raise_nofile = 'ulimit -n "$(ulimit -Hn)" 2>/dev/null || :'
    script = " && ".join([raise_nofile, *binds, 'exec "$@"'])
    return ["sh", "-c", script, "virtiofsd-share", *serve]


# What a tar of the overlay's upper layer keeps: its markers (whiteouts are
# 0/0 character devices, and opaque directories carry overlay xattrs, trusted
# or, in a user namespace, user ones) and file capabilities.
_UPPER_TAR_XATTRS = (
    "--xattrs",
    "--xattrs-include=trusted.overlay.*",
    "--xattrs-include=user.overlay.*",
    "--xattrs-include=security.capability",
)


def tar_upper_command(upper: str, sparse: bool = False) -> List[str]:
    """The command that writes the upper layer ``upper`` as a tar on stdout.

    Run with the overlay's ids (``RootfsOverlay.wrap_in_userns``), so files
    keep their owners from the sandbox.

    Args:
        upper: The upper layer's directory.
        sparse: Store a sparse file's holes as holes, as a checkpoint's tar,
            which only tar reads back, does. A commit's isn't: its tar
            becomes image layers that keep no sparse headers.

    Returns:
        The argv.
    """
    return [
        "tar",
        "--format=posix",
        *(["--sparse"] if sparse else []),
        *_UPPER_TAR_XATTRS,
        "--numeric-owner",
        "-C",
        upper,
        "-cf",
        "-",
        ".",
    ]


def untar_upper_command(upper: str, archive: str) -> List[str]:
    """The command that restores a tar from ``tar_upper_command`` into
    ``upper``, run with the overlay's ids."""
    return [
        "tar",
        *_UPPER_TAR_XATTRS,
        "--numeric-owner",
        "--same-permissions",
        "-C",
        upper,
        "-xf",
        archive,
    ]
