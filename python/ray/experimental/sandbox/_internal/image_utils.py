import concurrent.futures
import contextlib
import errno
import fcntl
import hashlib
import io
import json
import logging
import mmap
import os
import platform
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile
import threading
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from functools import lru_cache
from typing import BinaryIO, Deque, Dict, Iterator, List, Optional, Set, Tuple, Union

from ray.experimental.sandbox._internal import docker_config, layer_cache
from ray.experimental.sandbox.exceptions import SandboxCreationError

logger = logging.getLogger(__name__)

DEFAULT_IMAGES_DIR = "/tmp/ray/sandbox/images"
_USER_AGENT = "ray-sandbox/1.0 (python-urllib)"

# A cached image is an EROFS image of its root filesystem. gVisor mounts it
# inside the Sentry, so the image's uids and gids never need a host
# representation: files keep their real owners and in-sandbox chown works for
# any uid, all from an unprivileged worker.
ROOTFS_IMAGE = "rootfs.erofs"
# Cache format recorded in each image's ``.extracted`` marker. A mismatch (an
# extracted-directory cache left by an earlier Ray, say) re-pulls the image
# once; sandboxes already running on the old cache keep it until they exit.
_EXTRACT_FORMAT = 4
# The erofs-utils release that added ``mkfs.erofs --tar``.
_MKFS_EROFS_MIN_VERSION = "1.7"
# How many of an image's layers download at once, as in Docker.
_LAYER_DOWNLOADS = 3


def _registry_request(
    url: str, headers: Dict[str, str], auth_header: Optional[str] = None
) -> urllib.request.Request:
    """Build a registry request, keeping its credentials off redirects.

    Registries answer blob GETs with a redirect to presigned object storage.
    urllib does not copy unredirected headers onto a redirected request, so
    marking the credentials this way drops them at the hop. Sending them
    onward would hand them to the storage host and trip S3's ``400
    InvalidArgument: Only one auth mechanism allowed``, since the presigned
    URL already carries its own signature.
    """
    req = urllib.request.Request(url, headers=headers)
    if auth_header:
        req.add_unredirected_header("Authorization", auth_header)
    return req


def sanitize_image_name(image: str) -> str:
    """Sanitize container image name into a safe directory and filename."""
    if not isinstance(image, str):
        raise TypeError(f"Expected image to be a string, got {type(image).__name__}")

    if image.endswith(".tar"):
        image = os.path.basename(image)[:-4]

    safe = re.sub(r"[^a-zA-Z0-9_.-]", "_", image)
    safe = safe.lstrip(".")
    if not safe:
        raise ValueError(f"Invalid image name '{image}': cannot be safely sanitized.")
    return safe


_DOCKER_HUB_REGISTRIES = (
    "docker.io",
    "index.docker.io",
    "registry-1.docker.io",
    "registry.hub.docker.com",
)


_REGISTRY_MIRROR_ENV = "RAY_SANDBOX_REGISTRY_MIRROR"


def registry_base_url(registry: str) -> str:
    """Return the registry as a base URL.

    Bare hosts default to https. An explicit ``http://`` scheme is honored,
    which in-cluster pull-through proxies (a plain ``registry:2``) need.

    Args:
        registry: Registry host, optionally carrying an explicit scheme.

    Returns:
        The registry with a scheme, without a trailing slash.
    """
    if registry.startswith(("http://", "https://")):
        return registry
    return f"https://{registry}"


def apply_registry_mirror(registry: str, repo: str) -> Tuple[str, str]:
    """Route Docker Hub pulls through a configured pull-through mirror.

    ``RAY_SANDBOX_REGISTRY_MIRROR`` names a registry that mirrors Docker Hub
    as ``host[:port][/repo-prefix]`` — e.g. an ECR pull-through cache
    (``<acct>.dkr.ecr.<region>.amazonaws.com/dockerhub``), an Artifact
    Registry remote repository, or an in-cluster ``registry:2`` proxy. It
    avoids Docker Hub's anonymous rate limits and pulls over the local
    network instead of the WAN. Only Docker Hub pulls are rewritten; other
    registries pass through untouched. When set, the mirror is
    authoritative (no fallback to the upstream), and it authenticates like
    any registry (see ``get_registry_auth_headers``).

    Args:
        registry: Registry host chosen by ``parse_image_ref``.
        repo: Repository path chosen by ``parse_image_ref``.

    Returns:
        The possibly rewritten ``(registry, repo)`` pair.
    """
    mirror = os.environ.get(_REGISTRY_MIRROR_ENV, "").strip().strip("/")
    if not mirror or registry != "registry-1.docker.io":
        return registry, repo
    scheme = ""
    for candidate in ("http://", "https://"):
        if mirror.startswith(candidate):
            scheme, mirror = candidate, mirror[len(candidate) :]
            break
    host, _, prefix = mirror.partition("/")
    if scheme:
        host = scheme + host
    return host, f"{prefix}/{repo}" if prefix else repo


def parse_image_ref(image_ref: str) -> Tuple[str, str, str]:
    """Parse image reference string into (registry, repository, tag_or_digest).

    The registry comes back in lowercase, since host names are
    case-insensitive: ``Docker.io/...`` is a Docker Hub reference too.

    Args:
        image_ref: Container image reference string (e.g. 'busybox:latest',
            'python:3.10-slim', 'docker.io/library/python:3.12-slim',
            'ghcr.io/org/repo:1.0').

    Returns:
        Tuple of (registry, repository, tag_or_digest).
    """
    tag = "latest"
    if "@" in image_ref:
        image_ref, tag = image_ref.split("@", 1)
    elif ":" in image_ref and not image_ref.endswith(":"):
        parts = image_ref.rsplit(":", 1)
        if "/" not in parts[1]:
            image_ref, tag = parts[0], parts[1]

    parts = image_ref.split("/", 1)
    host = parts[0].lower()
    if len(parts) == 1:
        registry = "registry-1.docker.io"
        repo = f"library/{parts[0]}"
    elif "." in host or ":" in host or host == "localhost":
        if host in _DOCKER_HUB_REGISTRIES:
            registry = "registry-1.docker.io"
            repo = f"library/{parts[1]}" if "/" not in parts[1] else parts[1]
        else:
            registry = host
            repo = parts[1]
    else:
        registry = "registry-1.docker.io"
        repo = image_ref

    return registry, repo, tag


# Keeps a cache entry's name, and the ``.lock`` and ``.tmp.<uuid>`` names
# derived from it, well under the 255-byte limit on a file name.
_CACHE_NAME_READABLE_CHARS = 128
# Suffixes of the tar archives, compressed or not, that a local image can be.
_ARCHIVE_SUFFIXES = (
    ".tar",
    ".tar.gz",
    ".tgz",
    ".tar.bz2",
    ".tbz2",
    ".tar.xz",
    ".txz",
    ".tar.zst",
    ".tzst",
)


def is_local_archive(image: str) -> bool:
    """Whether ``image`` names a local tar archive, not a registry image.

    By its spelling only: a path, or a name with a tar archive's suffix and
    no tag or digest, which ``app:1.0.tgz`` has. A file in the caller's
    directory named like an image, such as ``python``, says nothing about
    the node that reads it.
    """
    if image.startswith(("/", "./", "../")):
        return True
    return (
        image.endswith(_ARCHIVE_SUFFIXES)
        and "@" not in image
        and ":" not in image.rpartition("/")[2]
    )


def image_cache_name(image: str) -> str:
    """Name of an image's entry in the image cache.

    A registry reference is normalized first, so every spelling of one image
    (``python:3.12-slim``, ``library/python:3.12-slim``,
    ``docker.io/library/python:3.12-slim``) shares one entry instead of each
    pulling and building its own. The name is the normalized reference made
    safe for a file name, then a hash of the reference: the first part turns
    ``/``, ``:`` and ``@`` all into ``_``, so ``repo@sha256:<hex>`` and a tag
    named ``sha256_<hex>`` differ only in the hash. A local archive's name is
    its file name, then a hash of its normalized path, so archives of one
    name in different directories get their own entries.

    The name depends on the string alone, not on which files exist or the
    working directory, so the pin a pull takes and its later release always
    agree on it, whichever process releases it.

    Args:
        image: Container image reference or path to a local ``docker save``
            archive, OCI image layout archive, or flat root filesystem tar.

    Returns:
        A name that is safe as a directory and file name.
    """
    if not isinstance(image, str) or not image.strip():
        return sanitize_image_name(image)
    if is_local_archive(image):
        path = os.path.normpath(image)
        readable = sanitize_image_name(os.path.basename(path) or path)
        path_hash = hashlib.sha256(path.encode("utf-8")).hexdigest()[:16]
        return f"{readable[:_CACHE_NAME_READABLE_CHARS]}-{path_hash}"
    registry, repo, reference = parse_image_ref(image)
    if registry == "registry-1.docker.io":
        registry = "docker.io"
    separator = "@" if "@" in image else ":"
    ref = f"{registry}/{repo}{separator}{reference}"
    ref_hash = hashlib.sha256(ref.encode("utf-8")).hexdigest()[:16]
    return f"{sanitize_image_name(ref)[:_CACHE_NAME_READABLE_CHARS]}-{ref_hash}"


def get_platform_arch() -> str:
    """Return normalized CPU architecture matching OCI/Docker conventions."""
    mach = platform.machine().lower()
    if mach in ("x86_64", "amd64"):
        return "amd64"
    if mach in ("aarch64", "arm64"):
        return "arm64"
    if mach in ("i386", "i686", "x86"):
        return "386"
    if mach.startswith("arm"):
        return "arm"
    return mach


def get_registry_auth_headers(
    registry: str,
    repo: str,
    reference: str = "latest",
    timeout: float = 30.0,
    scopes: Optional[List[str]] = None,
    action: str = "pull",
) -> Dict[str, str]:
    """Answer a registry's authentication challenge for pulling ``repo``.

    An anonymous manifest request shows whether, and how, the registry wants
    callers to authenticate. Only a challenge sends Ray to the node's Docker
    config for the registry's credentials (see
    ``docker_config.registry_credentials``), so a pull that draws no
    challenge runs no credential helper. Docker Hub and GHCR challenge every
    pull, even of a public image. A ``Basic`` challenge, Amazon ECR's, takes
    the credentials on every request; a ``Bearer`` challenge trades them, or
    nothing for a public repository, for a token from the realm it names.

    Args:
        registry: Registry host, optionally with a scheme.
        repo: Repository path within the registry.
        reference: Tag or digest whose manifest is requested.
        timeout: Network and credential helper timeout in seconds.
        scopes: Override the challenge's scopes, such as pull,push on the
            target repository and pull on the source repository.
        action: What the headers are for, "pull" or "push", named in errors.

    Returns:
        The ``Authorization`` header for the pull's registry requests, or no
        headers when the registry asks for none.

    Raises:
        SandboxCreationError: If the registry demands credentials that the
            node's Docker config lacks, or turns down the ones it has.
    """
    url = f"{registry_base_url(registry)}/v2/{repo}/manifests/{reference}"
    req = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    try:
        urllib.request.urlopen(req, timeout=timeout)
        return {}
    except urllib.error.HTTPError as err:
        if err.code != 401:
            return {}
        auth_hdr = err.headers.get("Www-Authenticate", "")
        scheme = auth_hdr.split(None, 1)[0].lower() if auth_hdr.strip() else ""
        if scheme not in ("basic", "bearer"):
            return {}

        creds = docker_config.registry_credentials(registry, timeout)
        if creds is not None and creds.registry_token:
            return {"Authorization": f"Bearer {creds.registry_token}"}
        if scheme == "basic":
            if creds is None or not creds.username:
                raise SandboxCreationError(
                    f"Registry '{registry}' requires credentials to {action} "
                    f"'{repo}', and the Docker config "
                    f"{docker_config.config_path()} provides none for it."
                )
            return {"Authorization": creds.basic_authorization()}

        realm_m = re.search(r'realm=["\']?([^"\',\s]+)["\']?', auth_hdr, re.IGNORECASE)
        if not realm_m:
            return {}
        realm = realm_m.group(1)

        service_m = re.search(
            r'service=["\']?([^"\',\s]+)["\']?', auth_hdr, re.IGNORECASE
        )
        service = service_m.group(1) if service_m else None

        scope_m = re.search(r'scope=["\']?([^"\',\s]+)["\']?', auth_hdr, re.IGNORECASE)
        scope = scope_m.group(1) if scope_m else f"repository:{repo}:pull"

        params = {}
        if service:
            params["service"] = service
        params["scope"] = scopes or [scope]

        if creds is not None and creds.identity_token:
            # The token spec's OAuth2 refresh-token grant.
            auth_url = realm
            form = dict(
                params,
                grant_type="refresh_token",
                refresh_token=creds.identity_token,
                client_id="ray-sandbox",
            )
            auth_req = urllib.request.Request(
                auth_url,
                data=urllib.parse.urlencode(form, doseq=True).encode("utf-8"),
                headers={"User-Agent": _USER_AGENT},
            )
        else:
            sep = "&" if "?" in realm else "?"
            auth_url = (
                f"{realm}{sep}{urllib.parse.urlencode(params, doseq=True)}"
                if params
                else realm
            )
            basic = None
            if creds is not None and creds.username:
                basic = creds.basic_authorization()
            auth_req = _registry_request(auth_url, {"User-Agent": _USER_AGENT}, basic)
        try:
            with urllib.request.urlopen(auth_req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                token = data.get("token") or data.get("access_token")
                if token:
                    return {"Authorization": f"Bearer {token}"}
        except Exception as auth_err:
            if creds is not None:
                raise SandboxCreationError(
                    f"Failed to get a {action} token for '{registry}' from "
                    f"'{realm}' with the credentials in "
                    f"{docker_config.config_path()}: "
                    f"{_describe_pull_error(auth_err)}"
                ) from auth_err
            logger.warning(
                f"Failed to obtain registry auth token from '{auth_url}': {auth_err}"
            )
            return {}
    except Exception as err:
        logger.debug(f"Failed to query registry '{url}' for auth challenge: {err}")
        return {}
    return {}


def _drop_ownership_children(
    ownership: Dict[str, Tuple[int, int]], parent: str
) -> None:
    """Forget recorded owners for everything under ``parent`` ("." for all)."""
    if parent == ".":
        ownership.clear()
        return
    prefix = parent + "/"
    for key in [k for k in ownership if k.startswith(prefix)]:
        del ownership[key]


def _drop_ownership_subtree(ownership: Dict[str, Tuple[int, int]], name: str) -> None:
    """Forget recorded owners for a deleted path and everything under it."""
    ownership.pop(name, None)
    _drop_ownership_children(ownership, name)


# Linux's MAXSYMLINKS: the hop count past which path resolution gives ELOOP.
_MAX_SYMLINK_HOPS = 40


def _resolve_in_root(root: str, rel: str) -> Tuple[str, str]:
    """Resolve ``rel`` under ``root`` the way a sandbox rooted there would.

    Every symlink met along the way is followed with the extracted tree as
    ``/``: an absolute target restarts at ``root`` and ``..`` never climbs
    above it, so the result stays inside the tree whatever the image's links
    point at on the host. Components that do not exist yet are kept as-is.
    Callers that must not dereference a path's last component resolve its
    parent and append the last component themselves.

    Args:
        root: Host directory holding the extracted tree.
        rel: Path to resolve, relative to ``root``; may be empty.

    Returns:
        The host path, and the canonical path relative to ``root`` ("." for
        ``root`` itself): the path the re-pack walk finds the entry at.

    Raises:
        OSError: ``ELOOP`` on a symlink chain longer than the kernel allows.
    """
    pending: Deque[str] = deque(p for p in rel.split("/") if p not in ("", "."))
    resolved: List[str] = []
    hops = 0
    while pending:
        part = pending.popleft()
        if part == "..":
            if resolved:
                resolved.pop()
            continue
        host = os.path.join(root, *resolved, part)
        if os.path.islink(host):
            hops += 1
            if hops > _MAX_SYMLINK_HOPS:
                raise OSError(errno.ELOOP, os.strerror(errno.ELOOP), host)
            target = os.readlink(host)
            if target.startswith("/"):
                resolved = []
            pending.extendleft(
                reversed([p for p in target.split("/") if p not in ("", ".")])
            )
            continue
        resolved.append(part)
    return os.path.join(root, *resolved), "/".join(resolved) or "."


def _create_nofollow(path: str) -> bool:
    """Create ``path`` as an empty 0644 file if absent, never through a symlink
    at it. Returns whether it created the file."""
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644)
    except FileExistsError:
        return False
    try:
        # The open mode is masked by the umask; the image must not be.
        os.fchmod(fd, 0o644)
    finally:
        os.close(fd)
    return True


def _snapshot_mtime(mtimes: Dict[str, int], dir_path: str) -> None:
    """Record ``dir_path``'s mtime in ``mtimes``, unless already recorded."""
    if dir_path not in mtimes:
        try:
            mtimes[dir_path] = os.lstat(dir_path).st_mtime_ns
        except OSError:
            pass


def _drop_mtimes(mtimes: Dict[str, int], dir_path: str, keep_self: bool) -> None:
    """Forget recorded mtimes under ``dir_path`` (and its own unless
    ``keep_self``): the layer removed those directories, and an entry that
    replaces one keeps its own archived mtime."""
    prefix = dir_path.rstrip("/") + "/"
    for path in [p for p in mtimes if p.startswith(prefix)]:
        del mtimes[path]
    if not keep_self:
        mtimes.pop(dir_path, None)


def _restore_mtimes(mtimes: Dict[str, int]) -> None:
    """Put back the directory mtimes ``_snapshot_mtime`` recorded."""
    for dir_path, mtime_ns in mtimes.items():
        try:
            os.utime(dir_path, ns=(mtime_ns, mtime_ns), follow_symlinks=False)
        except OSError:
            pass


def _makedirs_recorded(
    root: str,
    path: str,
    created: Optional[Set[str]],
    mtimes: Optional[Dict[str, int]],
) -> None:
    """``os.makedirs(path, exist_ok=True)`` for a path resolved inside ``root``,
    recording what it creates.

    Each directory it creates gets mode 0755 whatever the umask, and its
    canonical path goes into ``created``: the image build zeroes the mtimes of
    the entries Ray made, which would otherwise carry the build's wall-clock
    time. The existing directory that gains the first new entry has its mtime
    recorded in ``mtimes`` first, so the caller can restore it.
    """
    rel = os.path.relpath(path, root)
    if rel == ".":
        return
    current = root
    for part in rel.split("/"):
        parent, current = current, os.path.join(current, part)
        if os.path.isdir(current):
            continue
        if mtimes is not None:
            _snapshot_mtime(mtimes, parent)
        os.mkdir(current)
        os.chmod(current, 0o755)
        if created is not None:
            created.add(os.path.relpath(current, root))


def _drop_created(created: Optional[Set[str]], rel: str, keep_self: bool) -> None:
    """Forget created paths under ``rel`` (and ``rel`` itself unless ``keep_self``)."""
    if not created:
        return
    prefix = "" if rel == "." else rel + "/"
    for path in [p for p in created if p.startswith(prefix)]:
        created.discard(path)
    if not keep_self:
        created.discard(rel)


def extract_tar_layer(
    tar_input: Union[bytes, io.IOBase, BinaryIO],
    dest_dir: str,
    ownership: Optional[Dict[str, Tuple[int, int]]] = None,
    dir_attrs: Optional[Dict[str, Tuple[int, int]]] = None,
    created: Optional[Set[str]] = None,
    modes: Optional[Dict[str, int]] = None,
) -> None:
    """Extract a tar archive layer onto dest_dir with OCI whiteout handling.

    Member paths are resolved as the sandbox will see them, with ``dest_dir``
    as ``/`` (see ``_resolve_in_root``), so a member under a symlinked
    directory (UsrMerge's ``bin -> usr/bin``, an absolute ``/var/run ->
    /run``) lands where the image means it to and never outside the tree.

    ``ownership``, shared by the caller across an image's layers, records the
    final {canonical path: (uid, gid)} of every member shipped with a
    non-root owner, keyed by the resolved path the re-pack walk finds the
    entry at; whiteouts and root-owned replacements drop entries. The
    extracted files themselves stay owned by the extracting user; the EROFS
    image build restores the recorded owners.

    ``dir_attrs``, likewise shared across an image's layers, collects each
    directory's archived {canonical path: (mode, mtime)} instead of applying
    it, and the caller runs ``apply_dir_attrs`` after the last layer: a
    read-only directory (0555) locked after its own layer would stop an
    unprivileged worker from extracting a later layer's files, or whiteouts,
    inside it. Without it the attributes are applied when this layer ends.

    ``created``, shared the same way, collects the canonical paths of the
    parent directories the layers imply but don't ship (tools such as ko or
    rules_oci emit ``app/main.py`` with no ``app/`` entry); a later entry for
    the path removes it. Directories the layer adds to, or removes from,
    without shipping an entry for them keep the mtimes they had.

    ``modes``, shared the same way, collects the archived permission bits of
    each file and directory, which the EROFS image build applies. On disk a
    file always stays readable by its owner, whatever its archived mode
    (``0000`` for ``/etc/shadow``, ``4111`` for ``sudo``) or the worker's
    umask, so the build can read it.
    """
    if isinstance(tar_input, bytes):
        tar_fileobj = io.BytesIO(tar_input)
    else:
        tar_fileobj = tar_input

    apply_now = dir_attrs is None
    if dir_attrs is None:
        dir_attrs = {}
    # The mtime of every existing directory this layer changes, from before
    # the change: adding or removing an entry sets a directory's mtime to now.
    parent_mtimes: Dict[str, int] = {}
    # Iterating reads the layer once; getmembers() first would decompress it
    # twice, since extractfile() then rewinds a compressed stream. Not stream
    # mode (r|*): it doesn't check where a gzip stream ends, so a layer cut
    # short on a member boundary would extract without an error.
    with tarfile.open(fileobj=tar_fileobj, mode="r:*") as tar:
        for member in tar:
            name = member.name.lstrip("/")

            # Prevent path traversal
            if ".." in name.split("/"):
                continue

            # The parent is resolved inside dest_dir, so every operation below
            # stays in the tree and ``rel`` is the canonical path. The last
            # component is never dereferenced: a symlink there is replaced or
            # kept as such, not written through.
            dirname, basename = os.path.split(os.path.normpath(name))
            try:
                parent_dir, parent_rel = _resolve_in_root(dest_dir, dirname)
            except OSError:
                continue
            target_path = os.path.join(parent_dir, basename)
            rel = os.path.normpath(os.path.join(parent_rel, basename))
            if os.path.isdir(parent_dir):
                _snapshot_mtime(parent_mtimes, parent_dir)

            # Handle OCI opaque whiteout (.wh..wh..opq)
            if basename == ".wh..wh..opq":
                if ownership is not None:
                    _drop_ownership_children(ownership, parent_rel)
                if modes is not None:
                    _drop_ownership_children(modes, parent_rel)
                opaque_attrs = dir_attrs.get(parent_rel)
                _drop_ownership_children(dir_attrs, parent_rel)
                if opaque_attrs is not None:
                    dir_attrs[parent_rel] = opaque_attrs
                _drop_created(created, parent_rel, keep_self=True)
                _drop_mtimes(parent_mtimes, parent_dir, keep_self=True)
                if os.path.isdir(parent_dir):
                    for item in os.listdir(parent_dir):
                        item_path = os.path.join(parent_dir, item)
                        if os.path.isdir(item_path) and not os.path.islink(item_path):
                            shutil.rmtree(item_path, ignore_errors=True)
                        else:
                            try:
                                os.remove(item_path)
                            except OSError:
                                pass
                continue

            # Handle OCI deletion whiteout (.wh.<filename>)
            if basename.startswith(".wh."):
                del_name = basename[4:]
                if not del_name:
                    continue
                del_path = os.path.join(parent_dir, del_name)
                del_rel = os.path.normpath(os.path.join(parent_rel, del_name))
                if ownership is not None:
                    _drop_ownership_subtree(ownership, del_rel)
                if modes is not None:
                    _drop_ownership_subtree(modes, del_rel)
                _drop_ownership_subtree(dir_attrs, del_rel)
                _drop_created(created, del_rel, keep_self=False)
                _drop_mtimes(parent_mtimes, del_path, keep_self=False)
                if os.path.isdir(del_path) and not os.path.islink(del_path):
                    shutil.rmtree(del_path, ignore_errors=True)
                elif os.path.exists(del_path) or os.path.islink(del_path):
                    try:
                        os.remove(del_path)
                    except OSError:
                        pass
                continue

            # Remove conflicting existing file/dir if member type differs
            if os.path.exists(target_path) or os.path.islink(target_path):
                if not (os.path.isdir(target_path) and member.isdir()):
                    _drop_ownership_subtree(dir_attrs, rel)
                    if modes is not None:
                        _drop_ownership_subtree(modes, rel)
                    try:
                        if os.path.isdir(target_path) and not os.path.islink(
                            target_path
                        ):
                            shutil.rmtree(target_path, ignore_errors=True)
                        else:
                            os.remove(target_path)
                    except OSError:
                        pass
                    _drop_created(created, rel, keep_self=False)
                    _drop_mtimes(parent_mtimes, target_path, keep_self=False)
                else:
                    # If target_path is a directory or a symlink to an existing directory
                    # inside dest_dir, preserve it (e.g. UsrMerge /bin -> usr/bin).
                    pass

            # Use safe extraction
            member.name = name
            if member.isreg():
                _makedirs_recorded(dest_dir, parent_dir, created, parent_mtimes)
                # The conflict pass above removed any symlink at target_path;
                # O_NOFOLLOW turns a leftover one into an error, not a write
                # through it.
                fd = os.open(
                    target_path,
                    os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW,
                    0o666,
                )
                with open(fd, "wb") as f_out:
                    f_in = tar.extractfile(member)
                    if f_in:
                        shutil.copyfileobj(f_in, f_out)
                # Always set: the open mode is masked by the worker's umask.
                # The owner keeps read access so the image build can read
                # the file; the image gets the archived mode (see modes).
                os.chmod(target_path, stat.S_IMODE(member.mode) | stat.S_IRUSR)
                # Preserve the archived mtime: tools inside the sandbox rely
                # on it (apt revalidates its package lists with
                # If-Modified-Since from the file mtime, and a reset-to-now
                # mtime makes mirrors answer 304 for stale baked lists).
                # Best-effort, like the directory pass below.
                try:
                    os.utime(target_path, (member.mtime, member.mtime))
                except OSError:
                    pass
            elif member.isdir():
                _makedirs_recorded(dest_dir, target_path, created, parent_mtimes)
                # Deferred to apply_dir_attrs: tar lists a directory before
                # its contents, so a restrictive archived mode (0500) applied
                # here would break extracting the children. Preserved
                # symlinks (UsrMerge) are skipped: chmod/utime follow them.
                if not os.path.islink(target_path):
                    dir_attrs[rel] = (member.mode, member.mtime)
            elif member.issym():
                _makedirs_recorded(dest_dir, parent_dir, created, parent_mtimes)
                try:
                    os.symlink(member.linkname, target_path)
                    try:
                        os.utime(
                            target_path,
                            (member.mtime, member.mtime),
                            follow_symlinks=False,
                        )
                    except OSError:
                        pass
                except OSError:
                    pass
            elif member.islnk():
                link_rel = None
                _makedirs_recorded(dest_dir, parent_dir, created, parent_mtimes)
                link_name = member.linkname.lstrip("/")
                if ".." not in link_name.split("/"):
                    link_dir, link_base = os.path.split(os.path.normpath(link_name))
                    try:
                        link_parent, link_parent_rel = _resolve_in_root(
                            dest_dir, link_dir
                        )
                        link_rel = os.path.normpath(
                            os.path.join(link_parent_rel, link_base)
                        )
                        # A hardlink names another member; if that is a
                        # symlink, link the symlink itself, not what it
                        # points at on the host.
                        os.link(
                            os.path.join(link_parent, link_base),
                            target_path,
                            follow_symlinks=False,
                        )
                    except OSError:
                        pass

            # Hardlinks are recorded under their own name too: the re-pack
            # looks owners and modes up by path, and whichever name of the
            # inode it emits first (sorted order, not archive order) decides
            # what mkfs.erofs stores. A hardlink shares its target's inode,
            # so it takes the target's recorded owner and mode, not the ones
            # in its own header (often 0: tar writers need not fill them).
            if member.islnk():
                for attrs in (ownership, modes):
                    if attrs is None or rel == ".":
                        continue
                    if link_rel is not None and link_rel in attrs:
                        attrs[rel] = attrs[link_rel]
                    else:
                        attrs.pop(rel, None)
            else:
                if ownership is not None and rel != ".":
                    if member.uid or member.gid:
                        ownership[rel] = (member.uid, member.gid)
                    else:
                        # A later layer re-shipping the path as root wins.
                        ownership.pop(rel, None)
                # A directory entry over a preserved symlink (UsrMerge's
                # bin -> usr/bin) leaves the symlink's mode alone, as it
                # does its dir_attrs.
                if (
                    modes is not None
                    and rel != "."
                    and (
                        member.isreg()
                        or (member.isdir() and not os.path.islink(target_path))
                    )
                ):
                    modes[rel] = stat.S_IMODE(member.mode)
            # The layer ships this path: it keeps the archived mtime.
            if created is not None:
                created.discard(rel)

    # Before apply_dir_attrs (now or after the last layer), so the times that
    # directory entries set win.
    _restore_mtimes(parent_mtimes)
    if apply_now:
        apply_dir_attrs(dest_dir, dir_attrs)


def apply_dir_attrs(dest_dir: str, dir_attrs: Dict[str, Tuple[int, int]]) -> None:
    """Apply the directory modes and mtimes ``extract_tar_layer`` collected.

    Args:
        dest_dir: Directory the layers were extracted onto.
        dir_attrs: {canonical path: (mode, mtime)} of the extracted directories.
    """
    # Children first, so a parent's restrictive mode cannot block them.
    for rel in sorted(
        dir_attrs, key=lambda rel: -1 if rel == "." else rel.count("/"), reverse=True
    ):
        mode, mtime = dir_attrs[rel]
        dir_path = os.path.join(dest_dir, rel)
        try:
            # A path since replaced by a file or a symlink keeps its own
            # attributes: chmod/utime would follow the symlink.
            if not stat.S_ISDIR(os.lstat(dir_path).st_mode):
                continue
            if mode:
                os.chmod(dir_path, mode)
            os.utime(dir_path, (mtime, mtime))
        except OSError:
            pass


@lru_cache(maxsize=1)
def mkfs_erofs_path() -> Optional[str]:
    """Path of a ``mkfs.erofs`` that can build images from tarballs, or None.

    Building from a tar (erofs-utils 1.7+) is what lets an unprivileged
    worker record the image's real uid/gid: a directory source would only
    carry the worker's own ownership.
    """
    path = shutil.which("mkfs.erofs")
    if path is None:
        return None
    if "--tar" not in _mkfs_erofs_help(path):
        return None
    return path


@lru_cache(maxsize=4)
def _mkfs_erofs_help(path: str) -> str:
    """What ``mkfs.erofs --help`` prints, or "" if it can't run."""
    try:
        res = subprocess.run(
            [path, "--help"], capture_output=True, text=True, timeout=30
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return res.stdout + res.stderr


@lru_cache(maxsize=4)
def _mkfs_erofs_version(path: str) -> Optional[str]:
    """What ``mkfs.erofs -V`` prints (``mkfs.erofs 1.8.5``), or None if it
    can't run."""
    try:
        res = subprocess.run(
            [path, "-V"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    lines = (res.stdout + res.stderr).strip().splitlines()
    # erofs-utils 1.7 prints its version and then rejects -V, exiting 1.
    if not lines or not lines[0].startswith("mkfs.erofs"):
        return None
    return lines[0].strip()


def mkfs_erofs_pins_build_time() -> bool:
    """Whether ``mkfs.erofs`` has ``--mkfs-time`` (erofs-utils 1.8+).

    With it, ``-T0 --mkfs-time`` fixes only the superblock's build time and
    leaves each file's mtime alone; without it, ``-T`` would also reset
    every file's mtime.
    """
    path = mkfs_erofs_path()
    return path is not None and "--mkfs-time" in _mkfs_erofs_help(path)


# EROFS keeps its superblock at this offset, in this many bytes.
_EROFS_SUPERBLOCK_OFFSET = 1024
_EROFS_SUPERBLOCK_SIZE = 128


def erofs_superblock_fingerprint(image_path: str) -> Optional[str]:
    """SHA-256 of an EROFS image's superblock, or None if it can't be read.

    gVisor refuses to restore a checkpoint over an EROFS root filesystem
    whose superblock differs in any field from the one it was saved with
    (it panics with "superblock mismatch detected on restore"), so two
    builds of an image are interchangeable for restore exactly when their
    fingerprints match.

    Args:
        image_path: Path of the EROFS image.

    Returns:
        The hex digest, or None if the image can't be read.
    """
    try:
        with open(image_path, "rb") as f:
            f.seek(_EROFS_SUPERBLOCK_OFFSET)
            superblock = f.read(_EROFS_SUPERBLOCK_SIZE)
    except OSError:
        return None
    return hashlib.sha256(superblock).hexdigest()


def require_mkfs_erofs() -> str:
    """``mkfs_erofs_path()``, or a ``SandboxCreationError`` naming what to install."""
    path = mkfs_erofs_path()
    if path is not None:
        return path
    found = shutil.which("mkfs.erofs")
    if found is None:
        problem = "mkfs.erofs is not in PATH"
    else:
        problem = f"{found} predates --tar (erofs-utils {_MKFS_EROFS_MIN_VERSION})"
    raise SandboxCreationError(
        "Ray Sandbox caches container images as EROFS root filesystems, which "
        f"needs mkfs.erofs {_MKFS_EROFS_MIN_VERSION} or later (erofs-utils) on "
        f"every worker node, but {problem}. Install erofs-utils "
        f"{_MKFS_EROFS_MIN_VERSION}+ on the node image: on nodes with 4 KiB "
        "pages, use the Ubuntu 24.04 or Debian 13 package directly; on older "
        "distributions or nodes with 64 KiB pages, build it from source (with "
        "`./configure MAX_BLOCK_SIZE=65536` for 64 KiB pages)."
    )


def expected_extract_marker() -> str:
    """The ``.extracted`` content a cache entry of the current format carries.

    It names the ``mkfs.erofs`` version too: erofs-utils releases lay out
    the same tree differently (1.8 numbers inodes from 0, 1.9 from 1), so an
    upgrade rebuilds cached images rather than mixing builds that a
    checkpoint can't restore across.
    """
    path = mkfs_erofs_path()
    version = _mkfs_erofs_version(path) if path is not None else None
    return json.dumps(
        {"format": _EXTRACT_FORMAT, "mkfs_erofs": version}, sort_keys=True
    )


def _owner_filter(
    ownership: Dict[str, Tuple[int, int]],
    created: Optional[Set[str]] = None,
    modes: Optional[Dict[str, int]] = None,
):
    """``tar.add`` filter giving members the image's recorded owners.

    The root and the entries Ray created (``created``: the seeded /tmp and
    its keep file, parents a layer implied) get mtime 0, so separate nodes and
    rebuilt image caches produce identical images. Entries the image ships
    keep their archived mtimes, and their archived modes (``modes``) rather
    than the ones on disk, which the worker's umask and the build's need to
    read them can change.
    """
    created = created or set()
    modes = modes or {}

    def _filter(ti: tarfile.TarInfo) -> tarfile.TarInfo:
        norm = os.path.normpath(ti.name)
        if norm == "." or norm in created:
            ti.mtime = 0
        if norm in modes:
            ti.mode = modes[norm]
        ids = ownership.get(norm)
        ti.uid, ti.gid = ids if ids else (0, 0)
        ti.uname = ti.gname = ""
        return ti

    return _filter


def _seed_tmp(
    rootfs_dir: str,
    created: Optional[Set[str]] = None,
    modes: Optional[Dict[str, int]] = None,
) -> None:
    """Docker parity for /tmp: world-writable, sticky, and non-empty.

    runsc mounts a private tmpfs over an *empty* /tmp, which breaks
    rename(2) from /tmp with EXDEV; one dotfile keeps /tmp on the rootfs.
    A ``tmp`` symlink is followed inside the tree (``_resolve_in_root``):
    the directory it names in the image is what gets the mode and the file.
    The canonical paths of the entries it creates go into ``created``, and
    the directories it adds them to keep their mtimes. The directory's
    archived mode leaves ``modes``, so the image gets 1777.
    """
    mtimes: Dict[str, int] = {}
    try:
        tmp_dir, tmp_rel = _resolve_in_root(rootfs_dir, "tmp")
        _makedirs_recorded(rootfs_dir, tmp_dir, created, mtimes)
        os.chmod(tmp_dir, 0o1777)
        # The keep file stops runsc from mounting a tmpfs over /tmp, so /tmp
        # must be world-writable and sticky in the image too, whatever mode
        # the image shipped it with: the build takes this one from disk.
        if modes is not None:
            modes.pop(os.path.normpath(tmp_rel), None)
        _snapshot_mtime(mtimes, tmp_dir)
        if _create_nofollow(os.path.join(tmp_dir, ".ray-sandbox-keep")):
            if created is not None:
                created.add(
                    os.path.normpath(os.path.join(tmp_rel, ".ray-sandbox-keep"))
                )
    except OSError:
        pass
    finally:
        _restore_mtimes(mtimes)


def _stream_tree(tar: tarfile.TarFile, path: str, arcname: str, owner_filter) -> None:
    """Add ``path`` and everything under it to ``tar`` and delete each file
    once its bytes are in the stream.

    Members go in the order ``tar.add`` uses (a directory before its
    entries, names sorted), so the image is the same as before. A file with
    other hard links stays: deleting it would drop the others' link count
    to one, and tar would then store them as copies instead of links.
    """
    st = os.lstat(path)
    tar.add(path, arcname, recursive=False, filter=owner_filter)
    if stat.S_ISDIR(st.st_mode):
        if not st.st_mode & stat.S_IWUSR:
            # Images ship read-only directories (0555, say). The stream
            # already has this one's mode, so making it writable only lets a
            # worker that isn't root delete its files.
            try:
                os.chmod(path, stat.S_IMODE(st.st_mode) | stat.S_IWUSR)
            except OSError:
                pass
        for name in sorted(os.listdir(path)):
            _stream_tree(
                tar, os.path.join(path, name), os.path.join(arcname, name), owner_filter
            )
    elif stat.S_ISREG(st.st_mode) and st.st_nlink == 1:
        try:
            os.unlink(path)
        except OSError:
            pass  # It stays for the caller to remove, as before.


def build_erofs_image(
    rootfs_dir: str,
    ownership: Dict[str, Tuple[int, int]],
    out_path: str,
    created: Optional[Set[str]] = None,
    modes: Optional[Dict[str, int]] = None,
) -> None:
    """Build an EROFS image of ``rootfs_dir`` carrying the image's real owners.

    The tree is re-packed as a tar whose headers hold the recorded uid/gid
    (the files on disk belong to the worker), and ``mkfs.erofs --tar``
    turns that into the image. gVisor's EROFS reader maps the image and
    only reads the flat-plain data layout, hence ``-E^inline_data``. It also
    only mounts an image whose block size is a multiple of the host's page
    size, so we use the page size itself (4 KiB on most hosts, 64 KiB on
    64K-page kernels).

    The tar streams into mkfs.erofs's stdin, which it reads when given no
    source (erofs-utils 1.7+), and each file leaves the tree once it's in
    the stream. A build no longer holds the whole tree and a flat tar of it
    next to the image, two full copies, so concurrent cold pulls are much
    less likely to fill the node's disk. mkfs.erofs still spools file data
    under ``$TMPDIR`` (its default ``--sort=path``).

    Args:
        rootfs_dir: Extracted root filesystem. Its files are deleted as
            they're read; the caller removes what's left.
        ownership: {path: (uid, gid)} recorded during extraction.
        out_path: Destination image file.
        created: Canonical paths of the entries Ray created rather than
            the image shipped; they get mtime 0, like the root.
        modes: {path: archived permission bits} recorded during
            extraction, which replace the modes on disk.
    """
    mkfs = require_mkfs_erofs()
    # mkfs.erofs's output goes to a file: with a pipe, it could block on a
    # full pipe while this side blocks on a full stdin.
    with tempfile.TemporaryFile() as output:
        proc = subprocess.Popen(
            [
                mkfs,
                "--tar=f",
                f"-b{mmap.PAGESIZE}",
                "-E^inline_data",
                # Build the same image byte for byte on every node and every
                # time: a checkpointed sandbox restores only onto an
                # identical image (gVisor rejects an EROFS root filesystem
                # whose superblock differs at all), whether on another node
                # or after the cached image was evicted and rebuilt.
                # Extended inodes, which carry each file's own mtime, keep
                # the layout independent of when mkfs runs, and a fixed UUID
                # and build time keep the superblock the same. Files keep
                # their mtimes.
                "-Eforce-inode-extended",
                "-U00000000-0000-0000-0000-000000000000",
                *(["-T0", "--mkfs-time"] if mkfs_erofs_pins_build_time() else []),
                out_path,
            ],
            stdin=subprocess.PIPE,
            stdout=output,
            stderr=subprocess.STDOUT,
            # mkfs.erofs reads SOURCE_DATE_EPOCH, which would override -T0
            # and clamp file mtimes (or fail the build when malformed), so
            # an ambient value from a worker image or runtime_env would make
            # this node's build differ from every other.
            env={k: v for k, v in os.environ.items() if k != "SOURCE_DATE_EPOCH"},
        )
        try:
            try:
                with tarfile.open(
                    fileobj=proc.stdin, mode="w|", bufsize=1 << 20
                ) as tar:
                    _stream_tree(
                        tar, rootfs_dir, ".", _owner_filter(ownership, created, modes)
                    )
                proc.stdin.close()
            except BrokenPipeError:
                # mkfs.erofs stopped reading; its exit status and output say why.
                pass
            returncode = proc.wait()
        except BaseException:
            proc.kill()
            proc.wait()
            raise
        finally:
            try:
                proc.stdin.close()
            except BrokenPipeError:
                pass
        if returncode != 0:
            output.seek(0)
            message = output.read().decode(errors="replace").strip()[-500:]
            raise SandboxCreationError(f"mkfs.erofs failed: {message}")


_IMAGE_CACHE_MAX_BYTES_ENV = "RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES"
_IMAGE_CACHE_MIN_FREE_BYTES_ENV = "RAY_SANDBOX_IMAGE_CACHE_MIN_FREE_BYTES"
# Subdirectory of each cached image holding one marker file per live sandbox.
_USERS_SUBDIR = ".users"


def image_cache_max_bytes(images_dir: str) -> int:
    """Return the combined image and layer cache size cap, or 0 for no cap.

    ``RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES`` sets the cap explicitly; ``0``
    disables eviction. Unset, the cap defaults to half of the filesystem
    that holds ``images_dir``.

    Args:
        images_dir: Root image cache directory.

    Returns:
        The cap in bytes; 0 disables eviction.
    """
    raw = os.environ.get(_IMAGE_CACHE_MAX_BYTES_ENV)
    if raw is not None and raw.strip():
        try:
            return max(int(raw), 0)
        except ValueError:
            logger.warning(
                "Ignoring %s=%r: expected an integer number of bytes.",
                _IMAGE_CACHE_MAX_BYTES_ENV,
                raw,
            )
    try:
        return shutil.disk_usage(images_dir).total // 2
    except OSError:
        return 0


def image_cache_min_free_bytes(images_dir: str) -> int:
    """Return the free space that eviction keeps on the cache's filesystem.

    The cache shares its filesystem with sandboxes' writable overlays, logs
    and spilled objects, so it gives way when they fill the disk.
    ``RAY_SANDBOX_IMAGE_CACHE_MIN_FREE_BYTES`` sets the floor in bytes; ``0``
    disables it. Unset, it is a tenth of the filesystem that holds
    ``images_dir``, the level at which the kubelet starts evicting Pods.

    Args:
        images_dir: Root image cache directory.

    Returns:
        The floor in bytes; 0 disables it.
    """
    raw = os.environ.get(_IMAGE_CACHE_MIN_FREE_BYTES_ENV)
    if raw is not None and raw.strip():
        try:
            return max(int(raw), 0)
        except ValueError:
            logger.warning(
                "Ignoring %s=%r: expected an integer number of bytes.",
                _IMAGE_CACHE_MIN_FREE_BYTES_ENV,
                raw,
            )
    try:
        return shutil.disk_usage(images_dir).total // 10
    except OSError:
        return 0


def _free_bytes(path: str) -> Optional[int]:
    try:
        return shutil.disk_usage(path).free
    except OSError:
        return None


def _short_of_free_space(images_dir: str) -> int:
    """The free-space floor if the cache's filesystem is below it, else 0.

    At most two statvfs calls, cheap enough for every cache hit.
    """
    min_free = image_cache_min_free_bytes(images_dir)
    free = _free_bytes(images_dir) if min_free > 0 else None
    return min_free if free is not None and free < min_free else 0


def _mark_image_in_use(image_dir: str, instance_id: str) -> None:
    """Record ``instance_id`` as a live user of the cached image.

    Called by ``pull_and_extract_container_image`` while it holds the
    image's lock, so eviction (which re-checks users under the same lock)
    can never remove an image between its pull and its first use.
    """
    users_dir = os.path.join(image_dir, _USERS_SUBDIR)
    os.makedirs(users_dir, exist_ok=True)
    with open(os.path.join(users_dir, instance_id), "w", encoding="utf-8"):
        pass


def _release_image_use(image_dir: str, instance_id: str) -> None:
    """Drop ``instance_id``'s in-use record; a no-op if it was never marked."""
    try:
        os.remove(os.path.join(image_dir, _USERS_SUBDIR, instance_id))
    except OSError:
        pass


def _has_users(image_dir: str) -> bool:
    try:
        return bool(os.listdir(os.path.join(image_dir, _USERS_SUBDIR)))
    except OSError:
        return False


def _drop_stale_rootfs_tree(image_dir: str) -> None:
    """Delete an extracted ``rootfs/`` tree once no sandbox uses the image.

    A re-pull keeps the tree of an earlier cache format next to the new
    ``rootfs.erofs`` while sandboxes are still running on it.
    """
    stale = os.path.join(image_dir, "rootfs")
    if os.path.isdir(stale) and not _has_users(image_dir):
        shutil.rmtree(stale, ignore_errors=True)


def _dir_size_bytes(path: str) -> int:
    total = 0
    counted = set()
    for dirpath, _, filenames in os.walk(path):
        for name in filenames:
            try:
                st = os.lstat(os.path.join(dirpath, name))
            except OSError:
                continue
            # Hard links share one file, so each file counts once. Most files
            # have a single link, so only the others need remembering.
            if st.st_nlink <= 1:
                total += st.st_size
            elif (st.st_dev, st.st_ino) not in counted:
                counted.add((st.st_dev, st.st_ino))
                total += st.st_size
    return total


def _file_size_bytes(path: str) -> int:
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def _rename_for_deletion(image_dir: str) -> Tuple[str, int]:
    """Atomically rename a cached image's directory to
    ``.deleting.<random>``, and return the new path with a descriptor that
    holds the deletion's lock on it, both for ``_delete_renamed``.

    A crash midway through deleting it then never leaves a partly deleted
    image under the image's own name, and the next pull sweeps up what such a
    crash leaves behind (see ``_remove_stale_deletions``). The new name
    leaves out the image's, so it stays short whatever the image's name.

    The lock is taken before the rename, so no sweep finds the directory
    under its new name without it.
    """
    images_dir = os.path.dirname(image_dir)
    renamed = os.path.join(images_dir, f".deleting.{uuid.uuid4().hex}")
    lock_fd = os.open(image_dir, os.O_RDONLY)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        os.replace(image_dir, renamed)
    except BaseException:
        os.close(lock_fd)
        raise
    return renamed, lock_fd


def _delete_renamed(renamed: str, lock_fd: int) -> None:
    """Delete a directory renamed for deletion, then release its lock."""
    try:
        shutil.rmtree(renamed, ignore_errors=True)
    finally:
        os.close(lock_fd)


def _remove_stale_deletions(images_dir: str) -> None:
    """Finish deleting image directories whose deletion was interrupted (see
    ``_rename_for_deletion``).

    Each deletion holds a lock on its directory from before the rename until
    the directory is gone, and a directory that another process or thread is
    deleting is left to it, so nobody waits for a deletion that isn't its
    own. The lock goes with its process, so what a killed worker left is
    taken at once.
    """
    for name in os.listdir(images_dir):
        if not name.startswith(".deleting."):
            continue
        path = os.path.join(images_dir, name)
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:
            continue  # Gone since the listing.
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            continue  # Being deleted.
        _delete_renamed(path, fd)


def evict_least_recently_used_images(
    images_dir: str,
    max_bytes: Optional[int],
    keep: Optional[str] = None,
    min_free_bytes: int = 0,
) -> None:
    """Evict cached layers, then images until the cache fits ``max_bytes``
    and its filesystem has ``min_free_bytes`` free.

    Entries are sorted by priority, then modification time: layers have priority
    0 and go first in last-used order; fully extracted images (``.extracted``
    marker present) and legacy tar archives have priority 1 and follow in
    extraction order. Locked entries, pinned images and ``keep`` are skipped.
    Image pins are rechecked under the same lock that pulls hold when registering
    users.
    Open layer files remain readable after eviction.

    Args:
        images_dir: Root image cache directory.
        max_bytes: The cache size cap in bytes, or None for no cap.
        keep: Sanitized name of an image that must survive this pass.
        min_free_bytes: Free space to keep on the cache's filesystem.
    """
    try:
        names = os.listdir(images_dir)
    except OSError:
        return
    # (priority, mtime, name, image_dir or None, file_path, size)
    entries = [
        (0, mtime, name, None, os.path.join(images_dir, name), size)
        for mtime, name, size in layer_cache.cached_blobs(images_dir)
    ]
    for name in names:
        path = os.path.join(images_dir, name)
        if name.endswith(".tar") and os.path.isfile(path):
            stem = name[: -len(".tar")]
            if not os.path.isdir(os.path.join(images_dir, stem)):
                # Archive without an image: left by an earlier Ray version.
                try:
                    entries.append(
                        (
                            1,
                            os.path.getmtime(path),
                            stem,
                            None,
                            path,
                            _file_size_bytes(path),
                        )
                    )
                except OSError:
                    pass
            continue
        # sanitize_image_name strips leading dots, so no cached image's name
        # starts with one. Skip image directories renamed for deletion,
        # whose names do (see _rename_for_deletion).
        if name.startswith("."):
            continue
        marker = os.path.join(path, ".extracted")
        try:
            if not (os.path.isdir(path) and os.path.exists(marker)):
                continue
            mtime = os.path.getmtime(marker)
        except OSError:
            continue  # Concurrently deleted; keep going.
        tar_path = os.path.join(images_dir, f"{name}.tar")
        size = _dir_size_bytes(path) + _file_size_bytes(tar_path)
        entries.append((1, mtime, name, path, tar_path, size))

    total = sum(entry[-1] for entry in entries)
    free = _free_bytes(images_dir)
    for priority, mtime, name, img_dir, tar_path, size in sorted(entries):
        if (max_bytes is None or total <= max_bytes) and (
            free is None or free >= min_free_bytes
        ):
            return
        if name == keep or (img_dir is not None and _has_users(img_dir)):
            continue
        lock_path = os.path.join(images_dir, f"{name}.lock")
        moved_aside = None
        try:
            with open(lock_path, "w", encoding="utf-8") as f_lock:
                fcntl.flock(f_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                # A pull may have registered a user since the scan.
                if img_dir is not None and _has_users(img_dir):
                    continue
                if img_dir is None:
                    try:
                        # Recheck under the lock: a pull may have reused the
                        # blob and updated its mtime since the initial scan.
                        if os.path.getmtime(tar_path) != mtime:
                            continue
                    except FileNotFoundError:
                        pass  # Count an entry another pull already evicted.
                # Another pull may have evicted it since the scan.
                if img_dir is not None and os.path.isdir(img_dir):
                    moved_aside = _rename_for_deletion(img_dir)
                try:
                    os.remove(tar_path)
                except OSError:
                    pass
        except OSError:
            continue  # Locked by an in-progress pull; try the next one.
        finally:
            # Delete the image once its lock is free, so a pull of it doesn't
            # wait for the delete.
            if moved_aside is not None:
                _delete_renamed(*moved_aside)
        total -= size
        free = _free_bytes(images_dir)
        logger.info(
            "Evicted cached sandbox %s %s (%d bytes)",
            "layer" if priority == 0 else "image",
            name,
            size,
        )


def reserve_image_cache_space(image_dir: str, needed_bytes: int) -> None:
    """Evict other cached images until ``needed_bytes`` more fit in the cache.

    Args:
        image_dir: The cached image that is about to grow.
        needed_bytes: How much it grows by.

    Raises:
        SandboxCreationError: If the cache's free-space floor can't be kept.
    """
    images_dir = os.path.dirname(image_dir)
    max_cache = image_cache_max_bytes(images_dir)
    min_free = image_cache_min_free_bytes(images_dir) + needed_bytes
    evict_least_recently_used_images(
        images_dir,
        max(max_cache - needed_bytes, 0) if max_cache > 0 else None,
        keep=os.path.basename(image_dir),
        min_free_bytes=min_free,
    )
    free = _free_bytes(images_dir)
    if free is not None and free < min_free:
        raise SandboxCreationError(
            f"Not enough disk space to extract the image rootfs: need {min_free} "
            f"bytes free, including the image cache's free-space floor, "
            f"but only {free} are."
        )


def pull_and_extract_container_image(
    image: str,
    images_dir: str = DEFAULT_IMAGES_DIR,
    timeout_seconds: float = 120.0,
    instance_id: Optional[str] = None,
) -> str:
    """Pull a container image and cache it as an EROFS root filesystem.

    Args:
        image: Container image reference (e.g. 'python:3.10-slim') or path to a
            local ``docker save`` archive, OCI image layout archive, or flat
            root filesystem tar.
        images_dir: Root directory for caching container images.
        timeout_seconds: Network request timeout.
        instance_id: When given, the sandbox instance is registered as a
            user of the image under the image lock, so cache eviction
            leaves the image alone until the instance releases it.

    Returns:
        Absolute path of the image's cache directory. It holds
        ``rootfs.erofs``, the image config, and the ``.extracted`` marker.
    """
    try:
        os.makedirs(images_dir, mode=0o777, exist_ok=True)
    except Exception as err:
        raise SandboxCreationError(
            f"Failed to create images directory '{images_dir}': {err}"
        ) from err

    safe_name = image_cache_name(image)
    target_dir = os.path.join(images_dir, safe_name)
    lock_path = os.path.join(images_dir, f"{safe_name}.lock")

    # Finish deleting what a killed worker moved aside. One listdir, so a
    # cache hit pays it too, and a node that only ever hits its cache still
    # gets that space back. What an eviction is deleting right now is left
    # to it, so that a hit doesn't wait for another process's deletion.
    _remove_stale_deletions(images_dir)

    expected_marker = expected_extract_marker()

    def _finish() -> str:
        if instance_id is not None:
            _mark_image_in_use(target_dir, instance_id)
        return target_dir

    marker_path = os.path.join(target_dir, ".extracted")

    def _cached() -> bool:
        if not (os.path.isdir(target_dir) and os.path.exists(marker_path)):
            return False
        try:
            with open(marker_path, "r", encoding="utf-8") as f_mark:
                if f_mark.read() != expected_marker:
                    return False  # A cache of another format re-pulls once.
        except OSError:
            return False
        return not os.path.isfile(image) or (
            os.path.getmtime(marker_path) >= os.path.getmtime(image)
        )

    # Fast path: a current cache entry is used under a shared lock, so the
    # sandboxes starting on a node at once don't queue on one another. Pulls
    # and eviction take the lock exclusively, so neither runs while a user
    # registers here.
    with open(lock_path, "a", encoding="utf-8") as f_lock:
        try:
            fcntl.flock(f_lock, fcntl.LOCK_SH)
            # A stale tree of an earlier cache format (see
            # _drop_stale_rootfs_tree) needs the exclusive lock to go, and so
            # does a disk below the free-space floor, which running sandboxes'
            # overlays and logs can fill without any pull.
            if (
                _cached()
                and not os.path.isdir(os.path.join(target_dir, "rootfs"))
                and not _short_of_free_space(images_dir)
            ):
                return _finish()
        finally:
            try:
                fcntl.flock(f_lock, fcntl.LOCK_UN)
            except Exception:
                pass

    moved_aside = None
    with open(lock_path, "a", encoding="utf-8") as f_lock:
        try:
            fcntl.flock(f_lock, fcntl.LOCK_EX)
            if _cached():
                _drop_stale_rootfs_tree(target_dir)
                min_free = _short_of_free_space(images_dir)
                if min_free:
                    # Only the floor: a hit doesn't grow the cache, so the size
                    # cap waits for the next pull.
                    evict_least_recently_used_images(
                        images_dir, None, keep=safe_name, min_free_bytes=min_free
                    )
                return _finish()

            # A pull makes room first. A cache hit (every sandbox start after
            # the first) skips this scan, which sizes every cached image,
            # unless the disk is below the floor. Under this image's lock,
            # which the scan never takes (keep).
            max_cache = image_cache_max_bytes(images_dir)
            min_free = image_cache_min_free_bytes(images_dir)
            if max_cache > 0 or min_free > 0:
                evict_least_recently_used_images(
                    images_dir,
                    max_cache if max_cache > 0 else None,
                    keep=safe_name,
                    min_free_bytes=min_free,
                )

            if _has_users(target_dir):
                raise SandboxCreationError(
                    f"Cannot refresh cached image {image!r} while sandboxes are "
                    "using it. Stop those sandboxes before retrying."
                )

            # Checked before any download: without it the pull cannot finish.
            require_mkfs_erofs()

            tmp_extract_dir = os.path.join(
                images_dir, f"{safe_name}.tmp.{uuid.uuid4().hex}"
            )
            os.makedirs(tmp_extract_dir, mode=0o755, exist_ok=True)
            tmp_rootfs_dir = os.path.join(tmp_extract_dir, "rootfs")
            os.makedirs(tmp_rootfs_dir, mode=0o755, exist_ok=True)
            # The image's root directory: its mode must not depend on the
            # worker's umask.
            os.chmod(tmp_rootfs_dir, 0o755)
            # Canonical paths of the entries Ray creates rather than the image
            # ships, which the build gives a fixed mtime.
            created: Set[str] = set()
            # Archived modes of the files and directories the image ships.
            modes: Dict[str, int] = {}
            try:
                ownership = _extract_image_layers(
                    image,
                    tmp_rootfs_dir,
                    tmp_extract_dir,
                    timeout_seconds,
                    images_dir,
                    created,
                    modes,
                )
                _seed_tmp(tmp_rootfs_dir, created, modes)
                build_erofs_image(
                    tmp_rootfs_dir,
                    ownership,
                    os.path.join(tmp_extract_dir, ROOTFS_IMAGE),
                    created,
                    modes,
                )
            except Exception:
                shutil.rmtree(tmp_extract_dir, ignore_errors=True)
                raise
            # The image replaces the tree; nothing reads the tree once the
            # Sentry mounts the image.
            shutil.rmtree(tmp_rootfs_dir, ignore_errors=True)

            with open(
                os.path.join(tmp_extract_dir, ".extracted"), "w", encoding="utf-8"
            ) as f_mark:
                f_mark.write(expected_marker)

            # Swap the new cache in. A re-pull replaces a cache of another
            # format; sandboxes already running on it keep their pins, and an
            # extracted ``rootfs/`` tree their gofer still serves moves over
            # intact (a rename leaves its open root fd alone) and goes once no
            # sandbox uses the image. The old image moves aside and the new one
            # takes its name before the old one is deleted, so a crash during
            # the delete leaves the new image in place.
            try:
                users = os.listdir(os.path.join(target_dir, _USERS_SUBDIR))
            except OSError:
                users = []
            old_tree = os.path.join(target_dir, "rootfs")
            if users and os.path.isdir(old_tree):
                os.replace(old_tree, tmp_rootfs_dir)
            if os.path.exists(target_dir):
                moved_aside = _rename_for_deletion(target_dir)
            os.replace(tmp_extract_dir, target_dir)
            for user in users:
                _mark_image_in_use(target_dir, user)

            # Register the caller before releasing the image lock.
            result = _finish()
        finally:
            try:
                fcntl.flock(f_lock, fcntl.LOCK_UN)
            except Exception:
                pass
            # Delete an image the pull moved aside once the lock is free, so
            # other pulls of this image don't wait for it.
            if moved_aside is not None:
                _delete_renamed(*moved_aside)

    # Count the new image only after deleting its predecessor. Until then
    # statvfs includes both copies, which can cause unnecessary eviction.
    if max_cache > 0 or _short_of_free_space(images_dir):
        evict_least_recently_used_images(
            images_dir,
            max_cache if max_cache > 0 else None,
            keep=safe_name,
            min_free_bytes=min_free,
        )
    return result


def _download_blobs(
    digests: List[str],
    base_url: str,
    headers: Dict[str, str],
    auth_header: Optional[str],
    timeout_seconds: float,
    blob_dir: str,
) -> Iterator[BinaryIO]:
    """Yield cached layers in manifest order while later layers download.

    The caller closes each blob. Closing the generator stops outstanding
    downloads and closes the blobs nobody took.

    Args:
        digests: Layer digests in manifest order.
        base_url: Registry blob URL prefix to which each digest is appended.
        headers: Headers to include in registry requests.
        auth_header: Optional Authorization header value for registry requests.
        timeout_seconds: Network request timeout.
        blob_dir: Image cache directory, whose layer cache keeps the blobs.

    Yields:
        BinaryIO: Cached layer blobs in manifest order; the caller closes each blob.
    """
    stop = threading.Event()
    pool = concurrent.futures.ThreadPoolExecutor(
        max_workers=_LAYER_DOWNLOADS, thread_name_prefix="sandbox-layer-download"
    )
    downloads = [
        pool.submit(
            layer_cache.fetch_blob,
            blob_dir,
            digest,
            _registry_request(base_url + digest, headers, auth_header),
            timeout_seconds,
            stop,
        )
        for digest in digests
    ]
    yielded = 0
    try:
        for download in downloads:
            blob = download.result()
            yielded += 1
            yield blob
    finally:
        stop.set()
        for download in downloads[yielded:]:
            download.cancel()
            download.add_done_callback(_close_blob)
        pool.shutdown(wait=False)


def _close_blob(download: "concurrent.futures.Future[BinaryIO]") -> None:
    if not download.cancelled() and download.exception() is None:
        download.result().close()


# How many indexes, index.json included, may lead to an OCI layout's image
# manifest. Docker writes two: index.json, then an index of per-platform
# manifests.
_MAX_OCI_INDEX_DEPTH = 8
# The largest JSON file read from a local image archive: the 4 MiB the OCI
# distribution spec has registries accept for a manifest. It keeps the format
# check from reading a large /manifest.json of a flat root filesystem into
# memory.
_MAX_ARCHIVE_JSON_BYTES = 4 << 20
# The annotations that name an image in an OCI layout's index.json, in order
# of preference: containerd's full name, and ref.name, which some exporters
# set to the full name and others to only the tag.
_OCI_IMAGE_NAME_KEYS = (
    "io.containerd.image.name",
    "org.opencontainers.image.ref.name",
)
# Top-level directories of a root filesystem, which no image archive has.
_ROOTFS_DIRS = frozenset(
    {
        "bin",
        "boot",
        "dev",
        "etc",
        "home",
        "lib",
        "opt",
        "proc",
        "root",
        "run",
        "sbin",
        "sys",
        "tmp",
        "usr",
        "var",
    }
)


def _archive_members(tar: tarfile.TarFile) -> Optional[Dict[str, tarfile.TarInfo]]:
    """{normalized path: member} of an archive that may hold an image.

    Returns None at the first member under a root filesystem directory such
    as ``bin`` or ``etc``, which ``docker export`` writes near the start: the
    archive is a flat root filesystem, and the scan stops there instead of
    reading it to the end before it is extracted.
    """
    members = {}
    for member in tar:
        name = os.path.normpath(member.name.lstrip("/"))
        if name.partition("/")[0] in _ROOTFS_DIRS:
            return None
        members[name] = member
    return members


def _open_member(
    tar: tarfile.TarFile, members: Dict[str, tarfile.TarInfo], path: str
) -> BinaryIO:
    """Open the archive member at ``path``, read in place from the archive."""
    member = members.get(os.path.normpath(path))
    f = tar.extractfile(member) if member is not None else None
    if f is None:
        raise ValueError(f"the archive has no file '{path}'")
    return f


def _read_json_member(
    tar: tarfile.TarFile, members: Dict[str, tarfile.TarInfo], path: str
) -> object:
    with _open_member(tar, members, path) as f:
        data = f.read(_MAX_ARCHIVE_JSON_BYTES + 1)
    if len(data) > _MAX_ARCHIVE_JSON_BYTES:
        raise ValueError(f"'{path}' is over {_MAX_ARCHIVE_JSON_BYTES} bytes")
    try:
        return json.loads(data)
    except ValueError as err:
        raise ValueError(f"'{path}' is not valid JSON: {err}") from err


def _read_image_config(
    tar: tarfile.TarFile, members: Dict[str, tarfile.TarInfo], path: str
) -> dict:
    """The image config at ``path``, checked to be for this node's platform.

    A sandbox runs only this node's architecture, so an image for another
    one fails here rather than at its first exec.
    """
    config = _read_json_member(tar, members, path)
    if not isinstance(config, dict):
        raise ValueError(f"its image config '{path}' is not a JSON object")
    image_config = config.get("config") or {}
    if not isinstance(image_config, dict):
        raise ValueError(f"the 'config' of its image config '{path}' is not an object")
    env = image_config.get("Env") or []
    if not (isinstance(env, list) and all(isinstance(item, str) for item in env)):
        raise ValueError(f"the Env of its image config '{path}' is not a string list")
    if not isinstance(image_config.get("WorkingDir") or "", str):
        raise ValueError(f"the WorkingDir of its image config '{path}' is not a string")
    node_arch = get_platform_arch()
    os_name = config.get("os") or "linux"
    arch = config.get("architecture") or node_arch
    if (os_name, arch) != ("linux", node_arch):
        raise ValueError(
            f"it holds a {os_name}/{arch} image, but this node is linux/{node_arch}"
        )
    return config


def _save_archive_image(
    tar: tarfile.TarFile, members: Dict[str, tarfile.TarInfo]
) -> Optional[Tuple[str, List[str]]]:
    """Config and layer paths of the image in a ``docker save`` archive.

    The archive's ``manifest.json`` lists each saved image's config and its
    layers, base layer first. A flat root filesystem can hold a
    ``/manifest.json`` too, so the archive counts as a save archive only if
    that file has this shape. Entries with the same config and layers are
    one image under several tags.

    Args:
        tar: The archive, opened for reading.
        members: {normalized path: member} of every member of ``tar``.

    Returns:
        (config path, layer paths), or None if this is not a save archive.

    Raises:
        ValueError: The archive holds more than one image.
    """
    if "manifest.json" not in members:
        return None
    try:
        manifest = _read_json_member(tar, members, "manifest.json")
    except (KeyError, ValueError):
        return None
    if not (
        isinstance(manifest, list)
        and manifest
        and all(
            isinstance(entry, dict)
            and isinstance(entry.get("Config"), str)
            and isinstance(entry.get("Layers"), list)
            and all(isinstance(layer, str) for layer in entry["Layers"])
            for entry in manifest
        )
    ):
        return None
    images: Dict[Tuple[str, ...], List[str]] = {}
    for entry in manifest:
        paths = tuple(os.path.normpath(p) for p in (entry["Config"], *entry["Layers"]))
        images.setdefault(paths, []).extend(entry.get("RepoTags") or [])
    if len(images) > 1:
        names = dict.fromkeys(
            tag for tags in images.values() for tag in tags or ["untagged"]
        )
        raise ValueError(
            f"it holds {len(images)} images ({', '.join(names)}); "
            "save one image per archive"
        )
    return manifest[0]["Config"], manifest[0]["Layers"]


class _NoListedManifest(ValueError):
    """An OCI layout's index.json lists none of the manifests it holds."""


def _oci_blob_path(descriptor: dict) -> str:
    algorithm, _, encoded = descriptor["digest"].partition(":")
    return f"blobs/{algorithm}/{encoded}"


def _oci_platform(descriptor: dict) -> str:
    platform = descriptor.get("platform") or {}
    return "/".join(
        platform[key] for key in ("os", "architecture", "variant") if platform.get(key)
    )


def _oci_image_name(descriptor: dict) -> Optional[str]:
    annotations = descriptor.get("annotations") or {}
    return next(
        (annotations[key] for key in _OCI_IMAGE_NAME_KEYS if annotations.get(key)),
        None,
    )


def _is_referrer(descriptor: dict) -> bool:
    """Whether an index entry describes another image, such as an
    attestation or signature, rather than being an image itself."""
    annotations = descriptor.get("annotations") or {}
    platform = descriptor.get("platform") or {}
    return (
        annotations.get("vnd.docker.reference.type") == "attestation-manifest"
        or bool(annotations.get("io.containerd.manifest.subject"))
        or bool(descriptor.get("artifactType"))
        or platform.get("os") == "unknown"
    )


def _pick_archive_manifest(
    entries: List[dict], members: Dict[str, tarfile.TarInfo]
) -> dict:
    """The entry of an archive's OCI index for this node's platform.

    Unlike a registry, an archive holds only some of the manifests its index
    lists (``docker save`` keeps the saved platform's), so only those count,
    referrers aside. Unlike a registry pull, no other platform stands in for
    this node's. Entries without a platform, as single-image archives write
    them, are taken only when no entry has one, and the image's config is
    checked instead.
    """
    images = [
        entry
        for entry in entries
        if os.path.normpath(_oci_blob_path(entry)) in members
        and not _is_referrer(entry)
    ]
    node_arch = get_platform_arch()
    for entry in images:
        platform = entry.get("platform") or {}
        if platform.get("os") == "linux" and platform.get("architecture") == node_arch:
            return entry
    if images and not any(map(_oci_platform, images)):
        return images[0]
    others = ", ".join(filter(None, map(_oci_platform, images)))
    raise ValueError(
        f"it has no linux/{node_arch} image" + (f", only {others}" if others else "")
    )


def _oci_layout_image(
    tar: tarfile.TarFile, members: Dict[str, tarfile.TarInfo]
) -> Optional[Tuple[str, List[str]]]:
    """Config and layer paths of the image in an OCI image layout archive.

    ``index.json`` leads to the image's manifest, through an index of
    per-platform manifests for a multi-platform image. A flat root filesystem
    can hold ``/oci-layout`` and ``/index.json`` too, so the archive counts
    as an OCI layout only if ``index.json`` lists descriptors. Referrers
    aside, such as the attestation manifests ``docker save --platform``
    lists beside an image, entries with one digest are one image, however
    many names it has. Entries with distinct digests are one image's
    platform variants only if each has its own platform and all have the
    same name, or none: some exporters list a multi-platform image's
    manifests directly in ``index.json``.

    Args:
        tar: The archive, opened for reading.
        members: {normalized path: member} of every member of ``tar``.

    Returns:
        (config path, layer paths), or None if this is not an OCI layout.

    Raises:
        ValueError: The layout holds more than one image, has none for this
            node's platform, or is malformed.
    """
    if "oci-layout" not in members or "index.json" not in members:
        return None
    try:
        index = _read_json_member(tar, members, "index.json")
    except (KeyError, ValueError):
        return None
    entries = index.get("manifests") if isinstance(index, dict) else None
    if not (
        isinstance(entries, list)
        and all(
            isinstance(entry, dict) and isinstance(entry.get("digest"), str)
            for entry in entries
        )
    ):
        return None
    if not any(os.path.normpath(_oci_blob_path(entry)) in members for entry in entries):
        raise _NoListedManifest("it holds none of the manifests its index.json lists")

    try:
        images = list(
            {
                entry["digest"]: entry for entry in entries if not _is_referrer(entry)
            }.values()
        )
        names = {_oci_image_name(entry) for entry in images}
        platforms = [_oci_platform(entry) for entry in images]
        if len(images) > 1 and (
            len(names) > 1 or not all(platforms) or len(set(platforms)) < len(platforms)
        ):
            listed = sorted(name or "untagged" for name in names)
            raise ValueError(
                f"its index.json lists several images ({', '.join(listed)}); "
                "save one image per archive"
            )
        manifest = {"manifests": images}
        for _ in range(_MAX_OCI_INDEX_DEPTH):
            chosen = _pick_archive_manifest(manifest["manifests"], members)
            manifest = _read_json_member(tar, members, _oci_blob_path(chosen))
            if "manifests" not in manifest:
                break
        else:
            raise ValueError(
                f"its image manifest is more than {_MAX_OCI_INDEX_DEPTH} "
                "indexes deep, index.json included"
            )
        return _oci_blob_path(manifest["config"]), [
            _oci_blob_path(layer) for layer in manifest["layers"]
        ]
    except (AttributeError, IndexError, KeyError, TypeError) as err:
        raise ValueError(f"malformed OCI image layout: {err!r}") from err


# The magic number that starts a zstd stream.
_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"


def _describe_unreadable_tar(fileobj: BinaryIO, err: tarfile.ReadError) -> str:
    """Why tarfile can't read ``fileobj``: ``err``, or that it's compressed
    with zstd, which tarfile reads from Python 3.14 only."""
    if "zst" not in tarfile.TarFile.OPEN_METH:
        try:
            fileobj.seek(0)
            if fileobj.read(len(_ZSTD_MAGIC)) == _ZSTD_MAGIC:
                return "it's compressed with zstd, which needs Python 3.14 or later"
        except OSError:
            pass
    return str(err)


def _image_archive_paths(
    tar: tarfile.TarFile, members: Dict[str, tarfile.TarInfo]
) -> Optional[Tuple[str, List[str]]]:
    """Config and layer paths of the image in a ``docker save`` or OCI image
    layout archive, or None for another archive.

    The OCI index is preferred to ``manifest.json``, which lists only one
    platform, but ``manifest.json`` is checked to hold one image too: Docker
    leaves an image saved by ID unnamed in the index, or out of it, so an
    index that lists none of the archive's manifests defers to it.
    """
    saved = _save_archive_image(tar, members)
    try:
        return _oci_layout_image(tar, members) or saved
    except _NoListedManifest:
        if saved is None:
            raise
        return saved


def _apply_image_archive(
    tar: tarfile.TarFile,
    members: Dict[str, tarfile.TarInfo],
    paths: Tuple[str, List[str]],
    rootfs_dir: str,
    image_dir: str,
    ownership: Dict[str, Tuple[int, int]],
    created: Optional[Set[str]],
    modes: Optional[Dict[str, int]],
) -> None:
    """Write the image config at ``paths`` and apply its layers in order."""
    config_path, layer_paths = paths
    config = _read_image_config(tar, members, config_path)
    with open(
        os.path.join(image_dir, ".image_config.json"), "w", encoding="utf-8"
    ) as f_cfg:
        json.dump(config, f_cfg)
    dir_attrs: Dict[str, Tuple[int, int]] = {}
    for path in layer_paths:
        with _open_member(tar, members, path) as layer:
            try:
                extract_tar_layer(
                    layer,
                    rootfs_dir,
                    ownership=ownership,
                    dir_attrs=dir_attrs,
                    created=created,
                    modes=modes,
                )
            except tarfile.ReadError as err:
                reason = _describe_unreadable_tar(layer, err)
                raise ValueError(f"layer '{path}': {reason}") from err
            except Exception as err:
                raise ValueError(f"layer '{path}': {err}") from err
    apply_dir_attrs(rootfs_dir, dir_attrs)


def _extract_local_image(
    image: str,
    rootfs_dir: str,
    image_dir: str,
    ownership: Dict[str, Tuple[int, int]],
    spool_dir: str,
    created: Optional[Set[str]],
    modes: Optional[Dict[str, int]],
) -> None:
    """Extract the local archive ``image`` into ``rootfs_dir``.

    For ``docker save`` and OCI image layout archives, apply the layers in
    order and write the image config to ``image_dir/.image_config.json``, as
    for a registry pull. Read the layers directly from the archive without
    first extracting them to disk. A compressed archive that may hold an
    image is first decompressed into a temporary file in ``spool_dir``, since
    reading its metadata and layers out of order would decompress it again
    from the start each time. Treat other tar archives as flat root
    filesystems and extract them as a single layer.
    """
    with open(image, "rb") as f, contextlib.ExitStack() as stack:
        try:
            tar = stack.enter_context(tarfile.open(fileobj=f, mode="r:*"))
        except tarfile.ReadError as err:
            raise ValueError(_describe_unreadable_tar(f, err)) from err
        members = _archive_members(tar)
        source: BinaryIO = f
        if members is not None and tar.fileobj is not f:
            source = stack.enter_context(tempfile.TemporaryFile(dir=spool_dir))
            tar.fileobj.seek(0)
            shutil.copyfileobj(tar.fileobj, source)
            source.seek(0)
            tar = stack.enter_context(tarfile.open(fileobj=source, mode="r:"))
            members = _archive_members(tar)
        paths = None if members is None else _image_archive_paths(tar, members)
        if paths is not None:
            _apply_image_archive(
                tar, members, paths, rootfs_dir, image_dir, ownership, created, modes
            )
            return
        source.seek(0)
        extract_tar_layer(
            source, rootfs_dir, ownership=ownership, created=created, modes=modes
        )


def _extract_image_layers(
    image: str,
    rootfs_dir: str,
    image_dir: str,
    timeout_seconds: float,
    blob_dir: str,
    created: Optional[Set[str]] = None,
    modes: Optional[Dict[str, int]] = None,
) -> Dict[str, Tuple[int, int]]:
    """Flatten ``image`` into ``rootfs_dir`` and return its recorded owners.

    ``image`` is a registry reference or a local archive: a flat root
    filesystem tar, or a ``docker save`` or OCI image layout archive. The
    config of a registry image or an image archive is written to
    ``image_dir/.image_config.json``. A registry image's manifest is written
    to ``image_dir/.manifest.json``, and its layer blobs come from the shared
    layer cache under ``blob_dir``. A compressed image archive is spooled
    through ``blob_dir``.

    Args:
        image: Container image reference or path to a local ``docker save``
            archive, OCI image layout archive, or flat root filesystem tar.
        rootfs_dir: Empty directory that receives the flattened tree.
        image_dir: Directory that receives the image config.
        timeout_seconds: Network request timeout.
        blob_dir: Image cache directory, whose layer cache keeps the blobs,
            and where a compressed image archive is spooled.
        created: Receives the canonical paths of the parent directories the
            layers imply but don't ship (see ``extract_tar_layer``).
        modes: Receives the archived permission bits of the files and
            directories the layers ship (see ``extract_tar_layer``).

    Returns:
        {path: (uid, gid)} for every path shipped with a non-root owner.

    Raises:
        SandboxCreationError: When the image cannot be fetched or extracted.
    """
    ownership: Dict[str, Tuple[int, int]] = {}
    if os.path.isfile(image):
        try:
            _extract_local_image(
                image, rootfs_dir, image_dir, ownership, blob_dir, created, modes
            )
        except Exception as err:
            raise SandboxCreationError(
                f"Failed to extract local image archive '{image}': {err}"
            ) from err
        return ownership
    if os.path.isdir(image):
        raise SandboxCreationError(
            f"Local image archive '{image}' is a directory, not a tar archive."
        )
    if is_local_archive(image):
        raise SandboxCreationError(f"Local image archive '{image}' not found.")
    try:
        registry, repo, reference = parse_image_ref(image)
        registry, repo = apply_registry_mirror(registry, repo)
        auth_headers = get_registry_auth_headers(
            registry,
            repo,
            reference=reference,
            timeout=timeout_seconds,
        )
        headers = {
            "User-Agent": _USER_AGENT,
            "Accept": (
                "application/vnd.docker.distribution.manifest.v2+json, "
                "application/vnd.docker.distribution.manifest.list.v2+json, "
                "application/vnd.oci.image.manifest.v1+json, "
                "application/vnd.oci.image.index.v1+json"
            ),
        }
        auth_header = auth_headers.get("Authorization")

        manifest_url = f"{registry_base_url(registry)}/v2/{repo}/manifests/{reference}"
        req = _registry_request(manifest_url, headers, auth_header)
        with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
            manifest_data = json.loads(resp.read().decode("utf-8"))

        # Resolve multi-architecture manifest list / OCI index
        if "manifests" in manifest_data:
            target_arch = get_platform_arch()
            chosen_digest = None
            for m in manifest_data["manifests"]:
                plat = m.get("platform", {})
                if (
                    plat.get("os") == "linux"
                    and plat.get("architecture") == target_arch
                ):
                    chosen_digest = m["digest"]
                    break
            if not chosen_digest:
                chosen_digest = manifest_data["manifests"][0]["digest"]

            sub_req = _registry_request(
                f"{registry_base_url(registry)}/v2/{repo}/manifests/{chosen_digest}",
                headers,
                auth_header,
            )
            with urllib.request.urlopen(sub_req, timeout=timeout_seconds) as resp:
                manifest_data = json.loads(resp.read().decode("utf-8"))
        with open(os.path.join(image_dir, ".manifest.json"), "w") as f:
            json.dump(manifest_data, f)

        # extract image config so we can reference metadata bout the image later.
        config_desc = manifest_data.get("config")
        if config_desc and "digest" in config_desc:
            config_digest = config_desc["digest"]
            config_url = (
                f"{registry_base_url(registry)}/v2/{repo}/blobs/{config_digest}"
            )
            config_req = _registry_request(config_url, headers, auth_header)
            try:
                with urllib.request.urlopen(
                    config_req, timeout=timeout_seconds
                ) as resp:
                    config_bytes = resp.read()
                    with open(
                        os.path.join(image_dir, ".image_config.json"),
                        "wb",
                    ) as f_cfg:
                        f_cfg.write(config_bytes)
            except Exception as e:
                logger.warning(f"Failed to fetch image config blob: {e}")

        layers = manifest_data.get("layers", [])
        if not layers:
            raise SandboxCreationError(
                f"No layers found in manifest for image '{image}'"
            )

        digests = [layer["digest"] for layer in layers]
        base_url = f"{registry_base_url(registry)}/v2/{repo}/blobs/"
        with contextlib.closing(
            _download_blobs(
                digests, base_url, headers, auth_header, timeout_seconds, blob_dir
            )
        ) as blobs:
            dir_attrs: Dict[str, Tuple[int, int]] = {}
            for blob in blobs:
                with blob:
                    extract_tar_layer(
                        blob,
                        rootfs_dir,
                        ownership=ownership,
                        dir_attrs=dir_attrs,
                        created=created,
                        modes=modes,
                    )
            apply_dir_attrs(rootfs_dir, dir_attrs)

    except Exception as err:
        if isinstance(err, SandboxCreationError):
            raise
        raise SandboxCreationError(
            f"Failed to pull and extract container image '{image}': "
            f"{_describe_pull_error(err)}"
        ) from err
    return ownership


def _describe_pull_error(err: Exception) -> str:
    """Describe a failed pull, with the registry's own reasons for an HTTP error.

    A registry's error body says why it refused a request: Amazon ECR's
    ``DENIED``, for one, names the IAM action that the node's role lacks.
    """
    if not isinstance(err, urllib.error.HTTPError):
        return str(err)
    try:
        errors = json.loads(err.read(65536)).get("errors") or []
        reasons = "; ".join(f"{e['code']}: {e['message']}" for e in errors)
    except Exception:
        reasons = ""
    return f"{err}: {reasons}" if reasons else str(err)
