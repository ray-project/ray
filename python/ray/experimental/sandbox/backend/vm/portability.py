"""What a VM checkpoint needs to restore on another node.

A node-local checkpoint identifies the node's VM assets by path, size and
modification time (``Vmm.fingerprint``), which differ between nodes even for
identical installs. A remote checkpoint identifies them by their content
(``content_fingerprint``), and records the host CPU (``host_cpu``), whose
features the guest's saved vCPUs and the code running in them depend on.
"""

import errno
import hashlib
import json
import os
import tempfile
from typing import Any, Dict, Iterator, List, Optional, Tuple

from ray.experimental.sandbox.backend.vm.assets import VmAssets

# The node-local cache of asset digests, in the directory the caller names.
DIGEST_CACHE = "asset-digests.json"
_CHUNK = 1 << 20

# The x86 CPU flags that name instruction set extensions, which code in a
# guest detects once and then uses: a host without one of them can't run a
# guest saved on a host with it. The other flags /proc/cpuinfo shows, such as
# the kernel's own and its speculation mitigations', vary with the host's
# kernel and boot options, and say nothing about the guest. The guest's own
# kernel uses some too, such as invpcid to flush its TLB and rdpid in its
# entry code, so one restored without them crashes rather than just a program.
_ISA_FLAG_PREFIXES = ("sse", "ssse", "avx", "amx")
_ISA_FLAGS = frozenset(
    {
        "abm",
        "adx",
        "aes",
        "bmi1",
        "bmi2",
        "clflushopt",
        "clwb",
        "cx16",
        "erms",
        "f16c",
        "fma",
        "fma4",
        "fsgsbase",
        "fsrm",
        "gfni",
        "invpcid",
        "la57",
        "lzcnt",
        "movbe",
        "movdir64b",
        "movdiri",
        "pclmulqdq",
        "pcid",
        "pku",
        "popcnt",
        "rdpid",
        "rdrand",
        "rdseed",
        "rdtscp",
        "serialize",
        "sha_ni",
        "smap",
        "smep",
        "umip",
        "vaes",
        "vpclmulqdq",
        "xsave",
        "xsavec",
        "xsaveopt",
        "xsaves",
    }
)


def content_fingerprint(assets: VmAssets, cache_dir: str) -> Dict[str, str]:
    """The sha256 of each file a VM boots from: its hypervisor, guest kernel,
    guest image (or initrd, without one) and virtiofsd.

    Each file's digest is cached in ``cache_dir`` by its path, device, inode,
    size and modification time, so a node hashes an install once, rather
    than once per process that checkpoints or restores.

    Args:
        assets: The node's assets.
        cache_dir: Where the node keeps its digest cache.

    Returns:
        ``"sha256:<hex>"`` by asset name, equal for two installs with the
        same content wherever they are.
    """
    files = {"vmm": assets.vmm, "kernel": assets.kernel}
    if assets.image is not None:
        files["image"] = assets.image
    elif assets.initrd is not None:
        files["initrd"] = assets.initrd
    if assets.virtiofsd is not None:
        files["virtiofsd"] = assets.virtiofsd
    cache_path = os.path.join(cache_dir, DIGEST_CACHE)
    cache = _read_cache(cache_path)
    changed = False
    digests = {}
    for name, path in files.items():
        real = os.path.realpath(path)
        st = os.stat(real)
        key = [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns]
        entry = cache.get(real)
        if not isinstance(entry, dict) or entry.get("stat") != key:
            entry = {"stat": key, "sha256": _sha256(real)}
            cache[real] = entry
            changed = True
        digests[name] = f"sha256:{entry['sha256']}"
    if changed:
        _write_cache(cache_dir, cache_path, cache)
    return digests


def _sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            block = f.read(_CHUNK)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()


def _read_cache(path: str) -> Dict[str, Any]:
    try:
        with open(path, encoding="utf-8") as f:
            cache = json.load(f)
    except (OSError, ValueError):
        return {}
    return cache if isinstance(cache, dict) else {}


def _write_cache(cache_dir: str, path: str, cache: Dict[str, Any]) -> None:
    """Replace the cache whole, so no reader finds it half written, without
    the files that are gone. Two processes writing at once may each drop the
    other's new entries, which a later call hashes again."""
    cache = {key: entry for key, entry in cache.items() if os.path.exists(key)}
    try:
        os.makedirs(cache_dir, mode=0o755, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=cache_dir, prefix=f".{DIGEST_CACHE}.")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(cache, f)
            os.replace(tmp, path)
        except BaseException:
            os.unlink(tmp)
            raise
    except OSError:
        pass  # The digests are right; the next call hashes again.


def host_cpu() -> Dict[str, Any]:
    """The host's CPU, from its first CPU's /proc/cpuinfo entry, and kernel.

    Returns:
        The CPU's vendor, model name and sorted flags, and the kernel's
        release, as a JSON-able dict.
    """
    vendor = model = ""
    flags: List[str] = []
    try:
        with open("/proc/cpuinfo", encoding="utf-8", errors="replace") as f:
            for line in f:
                key, _, value = line.partition(":")
                key = key.strip()
                if key in ("vendor_id", "CPU implementer") and not vendor:
                    vendor = value.strip()
                elif key == "model name" and not model:
                    model = value.strip()
                elif key in ("flags", "Features") and not flags:
                    flags = sorted(set(value.split()))
                if not line.strip() and vendor:
                    break  # The end of the first CPU's entry.
    except OSError:
        pass
    return {
        "vendor": vendor,
        "model": model,
        "flags": flags,
        "kernel": os.uname().release,
    }


def cpu_incompatibility(
    saved: Dict[str, Any], current: Dict[str, Any]
) -> Optional[str]:
    """Why a guest saved on the ``saved`` host can't run on the ``current``
    one, as far as ``host_cpu`` tells, or None if it can.

    Args:
        saved: ``host_cpu()`` of the host the checkpoint was taken on.
        current: ``host_cpu()`` of this host.

    Returns:
        The reason, or None.
    """
    if saved.get("vendor") and saved.get("vendor") != current.get("vendor"):
        return (
            f"its CPU vendor is {current.get('vendor')!r}, the checkpoint's "
            f"{saved.get('vendor')!r}"
        )
    missing = sorted(_isa_flags(saved) - _isa_flags(current))
    if missing:
        return f"its CPU lacks {', '.join(missing)}"
    return None


def _isa_flags(cpu: Dict[str, Any]) -> frozenset:
    flags = set(cpu.get("flags") or ())
    if "fpu" not in flags:
        # Not x86 (an Arm CPU's Features are all instruction set features).
        return frozenset(flags)
    return frozenset(
        flag
        for flag in flags
        if flag in _ISA_FLAGS or flag.startswith(_ISA_FLAG_PREFIXES)
    )


def copy_sparse(source: str, target: str) -> None:
    """Copy a file, writing only its data, so its holes stay holes on a target
    filesystem that keeps them, such as a snapshot's memory file's unpopulated
    guest memory.

    Args:
        source: The file to copy.
        target: The new file.
    """
    src = os.open(source, os.O_RDONLY)
    try:
        dst = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            copy_sparse_fd(src, dst)
        finally:
            os.close(dst)
    finally:
        os.close(src)


def copy_sparse_fd(src: int, dst: int) -> None:
    """``copy_sparse`` between open files, ``dst`` an empty one."""
    size = os.fstat(src).st_size
    for data, hole in data_extents(src, size):
        while data < hole:
            block = os.pread(src, min(_CHUNK, hole - data), data)
            if not block:
                break
            os.pwrite(dst, block, data)
            data += len(block)
    os.ftruncate(dst, size)


def data_extents(fd: int, size: int) -> Iterator[Tuple[int, int]]:
    """The parts of an open file that aren't holes.

    Args:
        fd: The file.
        size: The file's size.

    Yields:
        Tuple[int, int]: Each part's start and end offset, in order. A filesystem that doesn't
        track holes has one part, the whole file.
    """
    offset = 0
    while offset < size:
        try:
            data = os.lseek(fd, offset, os.SEEK_DATA)
        except OSError as err:
            if err.errno == errno.ENXIO:
                return  # Only a hole is left.
            raise
        offset = min(os.lseek(fd, data, os.SEEK_HOLE), size)
        if data >= offset:
            return
        yield data, offset
