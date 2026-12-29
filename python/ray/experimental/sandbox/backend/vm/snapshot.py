"""A sandbox VM's checkpoint: Cloud Hypervisor's snapshot, and how it restores.

``vm.snapshot`` writes three files for a paused VM: ``config.json``, the VM's
configuration, with the absolute host paths of its disks and sockets;
``state.json``, its devices' and vCPUs' state; and ``memory-ranges``, all of
its RAM. A checkpoint keeps them as they are written, with the memory file
optionally sparse or compressed. A restore stages a copy for its own bundle
(``stage_restore``): the paths rewritten to the new bundle's, and the memory
file linked, or decompressed, next to them.

The rest of what the guest was saved with must match: the root filesystem's
upper layer travels with the checkpoint as a tar, the image's EROFS file is
checked by its superblock, as for a gVisor checkpoint, and the guest image,
kernel and Cloud Hypervisor by ``asset_fingerprint``.
"""

import errno
import gzip
import json
import os
from typing import Any, Dict, List, Optional

from ray.experimental.sandbox.backend.vm.assets import VmAssets
from ray.experimental.sandbox.backend.vm.portability import data_extents
from ray.experimental.sandbox.backend.vm.vmm import SnapshotFormatError

CONFIG = "config.json"
STATE = "state.json"
MEMORY = "memory-ranges"
# A compressed memory file: a gzip stream of one line of JSON, its ``size`` and
# the ``extents`` of its data, each an offset and a length, then that data. The
# rest is holes: guest memory that was never populated, which is most of a big
# VM's, and which neither end then reads, compresses or writes.
COMPRESSED_MEMORY = "memory-extents.gz"

# The compressions a checkpoint's memory file can have, by the names
# ``runsc checkpoint --compression`` uses.
COMPRESSIONS = ("none", "flate-best-speed")

# kvm_clock_data's flags, a u32 after the u64 clock.
_CLOCK_FLAGS = slice(8, 12)
_BLOCK = 1 << 20


def asset_fingerprint(assets: VmAssets) -> Dict[str, Any]:
    """Identify the node's Cloud Hypervisor, guest kernel, guest image and
    virtiofsd, whose state of the share the snapshot holds too.

    A node-local checkpoint restores only on its node, so a file's size and
    modification time tell whether the node's install changed since it was
    taken. A remote one, which other nodes restore, identifies the files by
    their content instead (``portability.content_fingerprint``).

    Args:
        assets: The node's assets.

    Returns:
        A JSON-able fingerprint, which two equal installs share.
    """
    fingerprint = {}
    # The hypervisor is "cloud_hypervisor", as checkpoints have recorded it.
    for name, field in (
        ("cloud_hypervisor", "vmm"),
        ("kernel", "kernel"),
        ("image", "image"),
        ("initrd", "initrd"),
        ("virtiofsd", "virtiofsd"),
    ):
        path = getattr(assets, field)
        if path is None:
            continue
        st = os.stat(path)
        fingerprint[name] = [os.path.realpath(path), st.st_size, st.st_mtime_ns]
    return fingerprint


def finish_memory(state_dir: str, compression: str) -> str:
    """Compress a new snapshot's memory file, as its checkpoint asks.

    The file needs no other shrinking: Cloud Hypervisor writes only the
    guest memory that has been populated, leaving the rest holes, and a scan
    of the rest for zero pages (``fallocate --dig-holes``) took most of a
    checkpoint's time for a few percent of its size.

    Args:
        state_dir: Where ``vm.snapshot`` wrote the snapshot.
        compression: One of ``COMPRESSIONS``.

    Returns:
        The memory file's name in ``state_dir``.
    """
    if compression == "none":
        return MEMORY
    path = os.path.join(state_dir, MEMORY)
    _compress_sparse(path, os.path.join(state_dir, COMPRESSED_MEMORY))
    os.unlink(path)
    return COMPRESSED_MEMORY


def stage_restore(
    state_dir: str,
    memory_file: str,
    target: str,
    *,
    disks: Dict[str, str],
    serial: str,
    vsock: str,
    fs_socket: Optional[str],
    kernel: str,
    initramfs: Optional[str] = None,
) -> None:
    """Stage a snapshot in ``target`` for a VM restored into a new bundle.

    Args:
        state_dir: The checkpoint's snapshot.
        memory_file: The memory file's name there, from ``finish_memory``.
        target: The new directory to stage it in.
        disks: Each disk's new path, by its device id.
        serial: The new serial console's path.
        vsock: The new vsock socket's path.
        fs_socket: The new virtiofsd socket, for a VM with a share.
        kernel: The node's guest kernel.
        initramfs: The node's initrd, for a VM booted from one.

    Raises:
        SnapshotFormatError: If the snapshot doesn't look like one this
            module knows how to restore.
    """
    os.makedirs(target, mode=0o700)
    with open(os.path.join(state_dir, CONFIG), encoding="utf-8") as f:
        config = json.load(f)
    try:
        # A VM booted from an initrd has no disks, which Cloud Hypervisor
        # writes as no "disks" key, or null.
        for disk in config.get("disks") or []:
            disk["path"] = disks[disk["id"]]
        config["serial"]["file"] = serial
        config["vsock"]["socket"] = vsock
        for fs in config.get("fs") or []:
            if fs_socket is None:
                raise SnapshotFormatError("the snapshot has a share, the sandbox none")
            fs["socket"] = fs_socket
        config["payload"]["kernel"] = kernel
        if config["payload"].get("initramfs"):
            if initramfs is None:
                raise SnapshotFormatError(
                    "the snapshot's VM booted from an initrd, and this node has none"
                )
            config["payload"]["initramfs"] = initramfs
    except (KeyError, TypeError) as err:
        raise SnapshotFormatError(f"unexpected VM configuration: {err!r}") from None
    with open(os.path.join(target, CONFIG), "w", encoding="utf-8") as f:
        json.dump(config, f)

    with open(os.path.join(state_dir, STATE), encoding="utf-8") as f:
        state = json.load(f)
    _clear_clock_flags(state)
    with open(os.path.join(target, STATE), "w", encoding="utf-8") as f:
        json.dump(state, f)

    memory = os.path.join(target, MEMORY)
    if memory_file == MEMORY:
        os.symlink(os.path.join(os.path.abspath(state_dir), MEMORY), memory)
    else:
        _decompress_sparse(os.path.join(state_dir, memory_file), memory)


def _clear_clock_flags(state: Dict[str, Any]) -> None:
    """Restore the guest's kvmclock from its saved value alone.

    Cloud Hypervisor saves what KVM_GET_CLOCK returned, flags included, and
    hands it back to KVM_SET_CLOCK, which Linux before 5.16 refuses with
    EINVAL when any flag is set. Without KVM_CLOCK_REALTIME the guest's
    monotonic clock goes on from where it was saved, as a restored gVisor
    sandbox's does; the backend then sets its wall clock.
    """
    try:
        vm_state = json.loads(state["snapshot_data"]["state"])
        clock = vm_state["clock"]["Kvm"]
        clock[_CLOCK_FLAGS] = [0] * (_CLOCK_FLAGS.stop - _CLOCK_FLAGS.start)
    except (KeyError, TypeError, ValueError) as err:
        raise SnapshotFormatError(f"unexpected VM state: {err!r}") from None
    state["snapshot_data"]["state"] = json.dumps(vm_state, separators=(",", ":"))


def _compress_sparse(source: str, target: str) -> None:
    """Compress a memory file's data as ``COMPRESSED_MEMORY`` lays it out."""
    with open(source, "rb") as src, gzip.open(target, "wb", compresslevel=1) as dst:
        size = os.fstat(src.fileno()).st_size
        extents = [
            (start, end - start) for start, end in data_extents(src.fileno(), size)
        ]
        header = {"size": size, "extents": extents}
        dst.write(json.dumps(header, separators=(",", ":")).encode() + b"\n")
        for start, length in extents:
            src.seek(start)
            while length:
                block = src.read(min(_BLOCK, length))
                if not block:
                    raise OSError(errno.EIO, "the memory file shrank", source)
                dst.write(block)
                length -= len(block)


def _decompress_sparse(source: str, target: str) -> None:
    """Decompress ``_compress_sparse``'s file, leaving its holes, and its
    data's zero blocks, as holes.

    Args:
        source: The compressed file.
        target: The memory file to write.

    Raises:
        SnapshotFormatError: If it isn't such a file.
    """
    zero = bytes(_BLOCK)
    with gzip.open(source, "rb") as src, open(target, "wb") as dst:
        try:
            header = json.loads(src.readline())
            size, extents = header["size"], header["extents"]
        except (KeyError, TypeError, ValueError) as err:
            raise SnapshotFormatError(f"unexpected memory file: {err!r}") from None
        for start, length in extents:
            dst.seek(start)
            while length:
                block = src.read(min(_BLOCK, length))
                if not block:
                    raise SnapshotFormatError("the memory file is cut short")
                if block == zero[: len(block)]:
                    dst.seek(len(block), os.SEEK_CUR)
                else:
                    dst.write(block)
                length -= len(block)
        dst.truncate(size)


def restore_command(
    assets: VmAssets,
    *,
    api_socket: str,
    event_log: str,
    snapshot: str,
) -> List[str]:
    """Build the ``cloud-hypervisor`` argv that restores a staged snapshot.

    Args:
        assets: The node's assets.
        api_socket: Path for the VM's REST API socket.
        event_log: File Cloud Hypervisor writes its VM events to.
        snapshot: The directory ``stage_restore`` staged.

    The memory file is copied in before the guest runs: memory shared with
    virtiofsd, as every sandbox VM's is, can't be mapped from it
    copy-on-write.

    Returns:
        The argv. The VM runs once restored.
    """
    return [
        assets.vmm,
        "--api-socket",
        f"path={api_socket}",
        "--event-monitor",
        f"path={event_log}",
        "--restore",
        f"source_url=file://{snapshot},memory_restore_mode=copy,resume=true",
    ]
