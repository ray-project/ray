"""Make a read-only host mount read-only all the way down, or fail.

Execute this file directly with Python -I -S, in virtiofsd's mount namespace,
after the ``mount --rbind`` of each read-only host mount, with the binds'
targets as arguments. It must not import Ray.

A remount changes one mount, but ``--rbind`` brings along every mount under
its source, each with flags of its own. So every mount at or under a target is
remounted read-only here, keeping the flags that a mount made outside a user
namespace locks, which a remount has to repeat or fail with EPERM. Then every
path a mount sits on must resolve to a read-only mount, or this exits with an
error, so a sandbox never starts with a writable path under a read-only mount.
A mount hidden under another can't be reached through the share, so it's left
as it is.
"""

import ctypes
import os
import sys
from typing import Callable, List, Optional, Tuple

_MS_RDONLY = 1
_MS_NOSUID = 2
_MS_NODEV = 4
_MS_NOEXEC = 8
_MS_REMOUNT = 32
_MS_NOATIME = 1024
_MS_NODIRATIME = 2048
_MS_BIND = 4096
_MS_RELATIME = 1 << 21
_MS_STRICTATIME = 1 << 24

# The statvfs flags of the mount options a remount must repeat.
_LOCKED = (
    (os.ST_NOSUID, _MS_NOSUID),
    (os.ST_NODEV, _MS_NODEV),
    (os.ST_NOEXEC, _MS_NOEXEC),
    (os.ST_NOATIME, _MS_NOATIME),
    (os.ST_NODIRATIME, _MS_NODIRATIME),
    (os.ST_RELATIME, _MS_RELATIME),
)


def _unescape(field: str) -> str:
    """A mountinfo path, whose space, tab, newline and backslash the kernel
    writes as octal escapes."""
    for escaped, char in (("\\040", " "), ("\\011", "\t"), ("\\012", "\n")):
        field = field.replace(escaped, char)
    return field.replace("\\134", "\\")


def mount_points(target: str, mountinfo: str) -> List[str]:
    """The mount points at or under ``target``, in ``mountinfo``'s order.

    Args:
        target: An absolute path without symlinks.
        mountinfo: The text of /proc/self/mountinfo.

    Returns:
        The paths.
    """
    points = []
    for line in mountinfo.splitlines():
        fields = line.split()
        if len(fields) < 5:
            continue
        point = _unescape(fields[4])
        if point == target or point.startswith(target.rstrip("/") + "/"):
            points.append(point)
    return points


def remount_flags(f_flag: int) -> int:
    """The mount(2) flags that make a mount read-only and keep the rest.

    Args:
        f_flag: The mount's ``statvfs`` flags.

    Returns:
        The flags for a bind remount.
    """
    flags = _MS_REMOUNT | _MS_BIND | _MS_RDONLY
    for bit, ms in _LOCKED:
        if f_flag & bit:
            flags |= ms
    if not f_flag & (os.ST_NOATIME | os.ST_RELATIME):
        # Without either, the kernel defaults a remount to relatime.
        flags |= _MS_STRICTATIME
    return flags


def _remount(path: str, flags: int) -> Optional[str]:
    """Bind-remount the mount at ``path``; the error, if it fails."""
    libc = ctypes.CDLL(None, use_errno=True)
    libc.mount.argtypes = (
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_ulong,
        ctypes.c_void_p,
    )
    if libc.mount(None, os.fsencode(path), None, flags, None) != 0:
        return os.strerror(ctypes.get_errno())
    return None


def _flags_at(path: str, statvfs: Callable[[str], os.statvfs_result]) -> Optional[int]:
    try:
        return statvfs(path).f_flag
    except OSError:
        # Hidden under another mount, or out of reach: the share can't
        # reach it either.
        return None


def seal(
    targets: List[str],
    mountinfo: str,
    statvfs: Callable[[str], os.statvfs_result] = os.statvfs,
    remount: Callable[[str, int], Optional[str]] = _remount,
) -> List[Tuple[str, str]]:
    """Remount every mount at or under ``targets`` read-only, then check.

    Args:
        targets: The read-only binds' targets.
        mountinfo: The text of /proc/self/mountinfo, after the binds.
        statvfs: ``os.statvfs``.
        remount: Bind-remounts a path with mount(2) flags; returns the
            error, or None.

    Returns:
        Each path a mount sits on that still resolves to a writable mount,
        with why it couldn't be made read-only. Empty when every one is.
    """
    points = []
    for target in targets:
        points.extend(mount_points(os.path.realpath(target), mountinfo))
    errors = {}
    for path in points:
        flags = _flags_at(path, statvfs)
        if flags is None or flags & os.ST_RDONLY:
            continue
        error = remount(path, remount_flags(flags))
        if error is not None:
            errors[path] = error
    writable = []
    for path in points:
        flags = _flags_at(path, statvfs)
        if flags is not None and not flags & os.ST_RDONLY:
            writable.append((path, errors.get(path, "not remounted")))
    return writable


def main() -> int:
    with open("/proc/self/mountinfo", encoding="utf-8") as f:
        mountinfo = f.read()
    writable = seal(sys.argv[1:], mountinfo)
    for path, reason in writable:
        print(
            f"Can't make {path}, under a read-only host mount, read-only: " f"{reason}",
            file=sys.stderr,
        )
    return 1 if writable else 0


if __name__ == "__main__":
    sys.exit(main())
