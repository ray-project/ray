import bz2
import contextlib
import gzip
import hashlib
import http.server
import io
import json
import lzma
import mmap
import os
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import zlib
from unittest.mock import MagicMock, patch

import pytest

from ray.experimental.sandbox._internal import image_utils, layer_cache
from ray.experimental.sandbox._internal.image_utils import (
    ROOTFS_IMAGE,
    _owner_filter,
    expected_extract_marker,
    extract_tar_layer,
    get_platform_arch,
    get_registry_auth_headers,
    image_cache_name,
    parse_image_ref,
    pull_and_extract_container_image,
    sanitize_image_name,
)
from ray.experimental.sandbox.exceptions import SandboxCreationError


@pytest.fixture(scope="session", autouse=True)
def ensure_runsc() -> None:
    """Image utility tests use fake mkfs.erofs and never start gVisor."""


@pytest.fixture(autouse=True)
def _build_images_with_fake_mkfs(fake_mkfs_erofs):
    """Every pull here builds its image through the fake mkfs.erofs."""
    yield


def _image_tree(image_dir):
    """{path: TarInfo} of a cached image built by the fake mkfs.erofs."""
    with tarfile.open(os.path.join(image_dir, ROOTFS_IMAGE)) as tar:
        return {os.path.normpath(m.name): m for m in tar.getmembers()}


def _image_file(image_dir, path):
    """Contents of ``path`` inside a cached image built by the fake mkfs.erofs."""
    with tarfile.open(os.path.join(image_dir, ROOTFS_IMAGE)) as tar:
        return tar.extractfile(f"./{path}").read()


def test_sanitize_image_name():
    assert sanitize_image_name("busybox") == "busybox"
    assert sanitize_image_name("busybox:latest") == "busybox_latest"
    assert sanitize_image_name("python:3.10-slim") == "python_3.10-slim"
    assert sanitize_image_name("ghcr.io/org/repo:1.0") == "ghcr.io_org_repo_1.0"
    assert (
        sanitize_image_name("quay.io/coreos/etcd@sha256:abcd")
        == "quay.io_coreos_etcd_sha256_abcd"
    )
    assert (
        sanitize_image_name("/tmp/ray/sandbox/images/ubuntu_22.04.tar")
        == "ubuntu_22.04"
    )

    with pytest.raises(ValueError, match="cannot be safely sanitized"):
        sanitize_image_name("")
    with pytest.raises(ValueError, match="cannot be safely sanitized"):
        sanitize_image_name("...")


def test_image_cache_name_normalizes_registry_spellings():
    spellings = (
        "python:3.12-slim",
        "library/python:3.12-slim",
        "docker.io/library/python:3.12-slim",
        "index.docker.io/library/python:3.12-slim",
        "registry-1.docker.io/library/python:3.12-slim",
        "Docker.io/python:3.12-slim",
    )
    # The normalized reference made safe for a file name, then its hash.
    assert {image_cache_name(s) for s in spellings} == {
        "docker.io_library_python_3.12-slim-ea59dc550ffd7fa7"
    }
    assert image_cache_name("busybox") == image_cache_name("busybox:latest")
    assert image_cache_name("GHCR.io/org/repo:1.0") == image_cache_name(
        "ghcr.io/org/repo:1.0"
    )
    assert image_cache_name("ghcr.io/org/repo:1.0").startswith("ghcr.io_org_repo_1.0-")
    assert image_cache_name("quay.io/coreos/etcd@sha256:abcd").startswith(
        "quay.io_coreos_etcd_sha256_abcd-"
    )
    assert image_cache_name("localhost:5000/app").startswith(
        "localhost_5000_app_latest-"
    )
    # Local archives keep their file name, then a hash of their path.
    assert image_cache_name("/tmp/ray/sandbox/images/ubuntu_22.04.tar").startswith(
        "ubuntu_22.04-"
    )
    assert image_cache_name("/data/app.tar.gz").startswith("app.tar.gz-")


def test_image_cache_name_keeps_local_archives_apart(tmp_path, monkeypatch):
    """Archives of one name in different directories get their own cache
    entries, and one path gets one entry however it's spelled, from any
    working directory."""
    assert image_cache_name("/a/app.tar") != image_cache_name("/b/app.tar")
    names = set()
    for cwd in (tmp_path, tmp_path.parent):
        monkeypatch.chdir(cwd)
        names.update(
            image_cache_name(spelling)
            for spelling in ("app.tar", "./app.tar", "sub/../app.tar")
        )
    assert len(names) == 1
    assert image_cache_name("/").startswith("_-")
    # A long path gets a name that leaves room for the ``.tmp.<uuid>``
    # directory a pull stages it in.
    name = image_cache_name("/data/" + "a" * 240 + ".tar.gz")
    assert len(f"{name}.tmp.{'0' * 32}") <= 255


@pytest.mark.parametrize(
    "image, local",
    [
        ("/data/app", True),
        ("./app", True),
        ("../app", True),
        ("app.tar", True),
        ("sub/app.tar.gz", True),
        ("app.tgz", True),
        ("app.tar.bz2", True),
        ("app.tar.xz", True),
        ("app.tar.zst", True),
        ("myrepo/app:1.0.tgz", False),
        ("app@sha256:" + "0" * 64, False),
        ("busybox", False),
        ("python:3.12-slim", False),
    ],
)
def test_is_local_archive(image, local):
    assert image_utils.is_local_archive(image) == local


def test_image_cache_name_keeps_references_apart():
    sha = "0" * 64
    # Each pair looks the same once "/", ":" and "@" become "_".
    for a, b in (
        (f"repo@sha256:{sha}", f"repo:sha256_{sha}"),
        ("ghcr.io/a/b_c:1", "ghcr.io/a/b/c:1"),
        ("ghcr.io/a/b:c_1", "ghcr.io/a/b_c:1"),
        ("localhost:5000/app", "localhost/5000_app"),
    ):
        assert image_cache_name(a) != image_cache_name(b)
    # A long reference gets a name that leaves room for the ``.tmp.<uuid>``
    # directory a pull stages it in, and the cut keeps names apart.
    repo = "registry.example.com/" + "/".join(f"team{i}" for i in range(40))
    names = {image_cache_name(f"{repo}@sha256:{c * 64}") for c in "01"}
    assert len(names) == 2
    assert all(len(f"{name}.tmp.{'0' * 32}") <= 255 for name in names)


def _fake_registry(monkeypatch):
    """Pulls write the reference they were given into the image instead of
    fetching it. Returns the list of references pulled."""
    pulled = []

    def extract(image, rootfs_dir, *args):
        pulled.append(image)
        with open(os.path.join(rootfs_dir, "ref"), "w", encoding="utf-8") as f:
            f.write(image)
        return {}

    monkeypatch.setattr(image_utils, "_extract_image_layers", extract)
    return pulled


def test_pull_reuses_the_cache_entry_of_another_spelling(tmp_path, monkeypatch):
    pulled = _fake_registry(monkeypatch)
    images_dir = str(tmp_path / "images")
    first = pull_and_extract_container_image("busybox", images_dir=images_dir)
    for spelling in ("busybox:latest", "docker.io/library/busybox:latest"):
        assert (
            pull_and_extract_container_image(spelling, images_dir=images_dir) == first
        )
    assert pulled == ["busybox"]
    entries = [
        d for d in os.listdir(images_dir) if os.path.isdir(os.path.join(images_dir, d))
    ]
    assert entries == [os.path.basename(first)]


def test_pull_keeps_a_digest_and_a_lookalike_tag_apart(tmp_path, monkeypatch):
    """A tag spelled like a digest isn't served the digest's image."""
    _fake_registry(monkeypatch)
    images_dir = str(tmp_path / "images")
    for image in (f"repo@sha256:{'0' * 64}", f"repo:sha256_{'0' * 64}"):
        image_dir = pull_and_extract_container_image(image, images_dir=images_dir)
        assert _image_file(image_dir, "ref") == image.encode()


def test_parse_image_ref():
    assert parse_image_ref("busybox") == (
        "registry-1.docker.io",
        "library/busybox",
        "latest",
    )
    assert parse_image_ref("busybox:1.36") == (
        "registry-1.docker.io",
        "library/busybox",
        "1.36",
    )
    assert parse_image_ref("python:3.10-slim") == (
        "registry-1.docker.io",
        "library/python",
        "3.10-slim",
    )
    assert parse_image_ref("rayproject/ray:2.35.0") == (
        "registry-1.docker.io",
        "rayproject/ray",
        "2.35.0",
    )
    assert parse_image_ref("ghcr.io/astral-sh/uv:latest") == (
        "ghcr.io",
        "astral-sh/uv",
        "latest",
    )
    assert parse_image_ref("quay.io/prometheus/prometheus:v2.0") == (
        "quay.io",
        "prometheus/prometheus",
        "v2.0",
    )
    assert parse_image_ref("localhost:5000/myimage:v1") == (
        "localhost:5000",
        "myimage",
        "v1",
    )
    assert parse_image_ref("docker.io/library/python:3.12-slim") == (
        "registry-1.docker.io",
        "library/python",
        "3.12-slim",
    )
    assert parse_image_ref("docker.io/python:3.12-slim") == (
        "registry-1.docker.io",
        "library/python",
        "3.12-slim",
    )
    assert parse_image_ref("docker.io/rayproject/ray:2.35.0") == (
        "registry-1.docker.io",
        "rayproject/ray",
        "2.35.0",
    )
    assert parse_image_ref("index.docker.io/library/python:3.12-slim") == (
        "registry-1.docker.io",
        "library/python",
        "3.12-slim",
    )
    assert parse_image_ref("index.docker.io/python:3.12-slim") == (
        "registry-1.docker.io",
        "library/python",
        "3.12-slim",
    )
    assert parse_image_ref("registry-1.docker.io/library/python:3.12-slim") == (
        "registry-1.docker.io",
        "library/python",
        "3.12-slim",
    )
    assert parse_image_ref("registry-1.docker.io/python:3.12-slim") == (
        "registry-1.docker.io",
        "library/python",
        "3.12-slim",
    )
    assert parse_image_ref("docker.io/library/ubuntu@sha256:12345") == (
        "registry-1.docker.io",
        "library/ubuntu",
        "sha256:12345",
    )
    assert parse_image_ref("docker.io/ubuntu@sha256:12345") == (
        "registry-1.docker.io",
        "library/ubuntu",
        "sha256:12345",
    )
    assert parse_image_ref("ubuntu@sha256:12345") == (
        "registry-1.docker.io",
        "library/ubuntu",
        "sha256:12345",
    )
    # Host names are case-insensitive; tags are not.
    assert parse_image_ref("Docker.io/python:3.12-slim") == (
        "registry-1.docker.io",
        "library/python",
        "3.12-slim",
    )
    assert parse_image_ref("GHCR.io/org/repo:V1") == ("ghcr.io", "org/repo", "V1")
    assert parse_image_ref("LocalHost/app") == ("localhost", "app", "latest")


def test_get_platform_arch():
    arch = get_platform_arch()
    assert arch in ("amd64", "arm64", "386", "arm") or isinstance(arch, str)


def test_extract_tar_layer_whiteouts(tmp_path):
    dest = tmp_path / "rootfs"
    dest.mkdir()

    # Layer 1: create dir and files
    buf1 = io.BytesIO()
    with tarfile.open(fileobj=buf1, mode="w:gz") as tar:
        d1 = b"file1 content"
        t1 = tarfile.TarInfo("app/file1.txt")
        t1.size = len(d1)
        tar.addfile(t1, io.BytesIO(d1))

        d2 = b"file2 content"
        t2 = tarfile.TarInfo("app/file2.txt")
        t2.size = len(d2)
        tar.addfile(t2, io.BytesIO(d2))

    extract_tar_layer(buf1.getvalue(), str(dest))
    assert (dest / "app" / "file1.txt").read_bytes() == b"file1 content"
    assert (dest / "app" / "file2.txt").read_bytes() == b"file2 content"

    # Layer 2: delete file1 with .wh.file1.txt and add file3
    buf2 = io.BytesIO()
    with tarfile.open(fileobj=buf2, mode="w:gz") as tar:
        t_wh = tarfile.TarInfo("app/.wh.file1.txt")
        t_wh.size = 0
        tar.addfile(t_wh, io.BytesIO(b""))

        d3 = b"file3 content"
        t3 = tarfile.TarInfo("app/file3.txt")
        t3.size = len(d3)
        tar.addfile(t3, io.BytesIO(d3))

    extract_tar_layer(buf2.getvalue(), str(dest))
    assert not (dest / "app" / "file1.txt").exists()
    assert (dest / "app" / "file2.txt").read_bytes() == b"file2 content"
    assert (dest / "app" / "file3.txt").read_bytes() == b"file3 content"

    # Layer 3: opaque whiteout on app/ (.wh..wh..opq)
    buf3 = io.BytesIO()
    with tarfile.open(fileobj=buf3, mode="w:gz") as tar:
        t_opq = tarfile.TarInfo("app/.wh..wh..opq")
        t_opq.size = 0
        tar.addfile(t_opq, io.BytesIO(b""))

        d4 = b"file4 content"
        t4 = tarfile.TarInfo("app/file4.txt")
        t4.size = len(d4)
        tar.addfile(t4, io.BytesIO(d4))

    extract_tar_layer(buf3.getvalue(), str(dest))
    assert not (dest / "app" / "file2.txt").exists()
    assert not (dest / "app" / "file3.txt").exists()
    assert (dest / "app" / "file4.txt").read_bytes() == b"file4 content"


def test_pull_and_extract_local_tar(tmp_path):
    local_tar = tmp_path / "sample.tar"
    with tarfile.open(str(local_tar), "w") as tar:
        data = b"hello from local tar"
        ti = tarfile.TarInfo("hello.txt")
        ti.size = len(data)
        tar.addfile(ti, io.BytesIO(data))

    images_dir = tmp_path / "images"
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(images_dir)
    )
    assert os.path.exists(image_dir)
    assert _image_file(image_dir, "hello.txt") == b"hello from local tar"
    # The cache holds the image; the tree it was built from is gone.
    assert not os.path.exists(os.path.join(image_dir, "rootfs"))


def _write_sample_tar(path):
    with tarfile.open(str(path), "w") as tar:
        data = b"hello"
        ti = tarfile.TarInfo("hello.txt")
        ti.size = len(data)
        tar.addfile(ti, io.BytesIO(data))


def test_pull_pins_image_until_release(tmp_path, monkeypatch):
    """A pull with an instance id survives eviction until the id is released."""
    from ray.experimental.sandbox._internal.image_utils import (
        _release_image_use,
        evict_least_recently_used_images,
    )

    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES", "0")
    local_tar = tmp_path / "sample.tar"
    _write_sample_tar(local_tar)
    images_dir = tmp_path / "images"

    extracted_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(images_dir), instance_id="sb-1"
    )
    assert os.path.exists(os.path.join(extracted_dir, ".users", "sb-1"))
    # A cache hit re-pins for another instance.
    pull_and_extract_container_image(
        str(local_tar), images_dir=str(images_dir), instance_id="sb-2"
    )
    assert os.path.exists(os.path.join(extracted_dir, ".users", "sb-2"))

    evict_least_recently_used_images(str(images_dir), max_bytes=0)
    assert os.path.exists(extracted_dir)

    _release_image_use(extracted_dir, "sb-1")
    _release_image_use(extracted_dir, "sb-2")
    evict_least_recently_used_images(str(images_dir), max_bytes=0)
    assert not os.path.exists(extracted_dir)


def test_image_cache_min_free_bytes_default_and_env(tmp_path, monkeypatch):
    import shutil

    from ray.experimental.sandbox._internal.image_utils import (
        image_cache_min_free_bytes,
    )

    monkeypatch.delenv("RAY_SANDBOX_IMAGE_CACHE_MIN_FREE_BYTES", raising=False)
    tenth = shutil.disk_usage(str(tmp_path)).total // 10
    assert image_cache_min_free_bytes(str(tmp_path)) == tenth

    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MIN_FREE_BYTES", "12345")
    assert image_cache_min_free_bytes(str(tmp_path)) == 12345

    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MIN_FREE_BYTES", "0")
    assert image_cache_min_free_bytes(str(tmp_path)) == 0

    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MIN_FREE_BYTES", "5G")
    with patch(
        "ray.experimental.sandbox._internal.image_utils.logger.warning"
    ) as warning:
        assert image_cache_min_free_bytes(str(tmp_path)) == tenth
    warning.assert_called_once_with(
        "Ignoring %s=%r: expected an integer number of bytes.",
        "RAY_SANDBOX_IMAGE_CACHE_MIN_FREE_BYTES",
        "5G",
    )


def _renamed_for_deletion(image_dir):
    """Names of the image cache's directories renamed for deletion."""
    images_dir = os.path.dirname(image_dir)
    return [n for n in os.listdir(images_dir) if n.startswith(".deleting.")]


def test_eviction_crash_leaves_no_partial_image(tmp_path, monkeypatch):
    """Eviction moves an image aside before deleting it, so a crash midway
    leaves nothing under the image's name, and the next pull sweeps up
    what's left, with eviction disabled too."""
    local_tar = tmp_path / "sample.tar"
    _write_sample_tar(local_tar)
    images_dir = tmp_path / "images"
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(images_dir)
    )

    def crash(path, ignore_errors=False):
        raise RuntimeError("worker killed")

    with monkeypatch.context() as m:
        m.setattr(shutil, "rmtree", crash)
        with pytest.raises(RuntimeError):
            image_utils.evict_least_recently_used_images(str(images_dir), 0)
    assert not os.path.exists(image_dir)
    stale = _renamed_for_deletion(image_dir)
    assert len(stale) == 1

    # Eviction doesn't take what's left for a cached image.
    image_utils.evict_least_recently_used_images(str(images_dir), 0)
    assert _renamed_for_deletion(image_dir) == stale
    assert not os.path.exists(images_dir / f"{stale[0]}.lock")

    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES", "0")
    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MIN_FREE_BYTES", "0")
    pull_and_extract_container_image(str(local_tar), images_dir=str(images_dir))
    assert os.path.isdir(image_dir)
    assert _renamed_for_deletion(image_dir) == []


def test_eviction_takes_an_image_with_a_long_name(tmp_path):
    """An image whose cache name is as long as a pull allows can still be
    renamed for deletion, so eviction takes it."""
    local_tar = tmp_path / f"{'a' * 215}.tar"
    _write_sample_tar(local_tar)
    images_dir = tmp_path / "images"
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(images_dir)
    )

    image_utils.evict_least_recently_used_images(str(images_dir), 0)
    assert not os.path.exists(image_dir)


def test_eviction_takes_an_image_whose_name_ends_in_tar(tmp_path):
    """An archive named foo.tar.tar caches under a name starting foo.tar,
    which eviction still takes for a cached image."""
    local_tar = tmp_path / "sample.tar.tar"
    _write_sample_tar(local_tar)
    images_dir = tmp_path / "images"
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(images_dir)
    )
    assert os.path.basename(image_dir).startswith("sample.tar-")

    image_utils.evict_least_recently_used_images(str(images_dir), 0)
    assert not os.path.exists(image_dir)


def test_eviction_counts_an_image_evicted_concurrently(tmp_path, monkeypatch):
    """An image another pull evicted since the scan counts as evicted, so
    eviction doesn't evict another image in its place."""
    images_dir = tmp_path / "images"
    image_dirs = []
    for name in ("older", "newer"):
        local_tar = tmp_path / f"{name}.tar"
        _write_sample_tar(local_tar)
        image_dirs.append(
            pull_and_extract_container_image(str(local_tar), images_dir=str(images_dir))
        )
    older, newer = image_dirs
    marker = os.path.join(older, ".extracted")
    os.utime(marker, (1, 1))

    has_users = image_utils._has_users

    def evicted_by_another_pull(image_dir):
        if image_dir == older and os.path.isdir(older):
            shutil.rmtree(older, ignore_errors=True)
        return has_users(image_dir)

    monkeypatch.setattr(image_utils, "_has_users", evicted_by_another_pull)
    image_utils.evict_least_recently_used_images(
        str(images_dir), image_utils._dir_size_bytes(newer)
    )
    assert not os.path.exists(older)
    assert os.path.isdir(newer)


def test_repull_crash_keeps_the_new_image(tmp_path, monkeypatch):
    """A re-pull moves the old image aside and puts the new one in its place
    before deleting the old one, so a crash during the delete leaves the new
    image under its name. The next pull reuses it and sweeps up what's left,
    with eviction disabled too."""
    local_tar = tmp_path / "sample.tar"
    _write_sample_tar(local_tar)
    images_dir = tmp_path / "images"
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(images_dir)
    )
    marker = os.path.join(image_dir, ".extracted")
    # Force a re-pull.
    stale = os.path.getmtime(local_tar) - 10
    os.utime(marker, (stale, stale))

    rmtree = shutil.rmtree

    def crash_deleting_the_old_image(path, ignore_errors=False):
        if ".deleting." in path:
            raise RuntimeError("worker killed")
        rmtree(path, ignore_errors=ignore_errors)

    with monkeypatch.context() as m:
        m.setattr(shutil, "rmtree", crash_deleting_the_old_image)
        with pytest.raises(RuntimeError):
            pull_and_extract_container_image(str(local_tar), images_dir=str(images_dir))
    assert os.path.isdir(image_dir)
    new_marker_mtime = os.path.getmtime(marker)
    assert new_marker_mtime > stale
    assert len(_renamed_for_deletion(image_dir)) == 1

    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES", "0")
    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MIN_FREE_BYTES", "0")
    pull_and_extract_container_image(str(local_tar), images_dir=str(images_dir))
    assert os.path.isdir(image_dir)
    assert os.path.getmtime(marker) == new_marker_mtime
    assert _renamed_for_deletion(image_dir) == []


def test_image_cache_max_bytes_default_and_env(tmp_path, monkeypatch):
    import shutil

    from ray.experimental.sandbox._internal.image_utils import image_cache_max_bytes

    monkeypatch.delenv("RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES", raising=False)
    half_disk = shutil.disk_usage(str(tmp_path)).total // 2
    assert image_cache_max_bytes(str(tmp_path)) == half_disk

    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES", "12345")
    assert image_cache_max_bytes(str(tmp_path)) == 12345

    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES", "0")
    assert image_cache_max_bytes(str(tmp_path)) == 0

    monkeypatch.setenv("RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES", "10G")
    with patch(
        "ray.experimental.sandbox._internal.image_utils.logger.warning"
    ) as warning:
        assert image_cache_max_bytes(str(tmp_path)) == half_disk
    warning.assert_called_once_with(
        "Ignoring %s=%r: expected an integer number of bytes.",
        "RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES",
        "10G",
    )


@pytest.fixture
def fake_docker_hub(monkeypatch):
    """A local registry serving ``library/busybox`` in place of Docker Hub.

    ``RAY_SANDBOX_REGISTRY_MIRROR`` sends Docker Hub pulls to it, so the pull
    tests never touch the network. It serves every step of a real pull: the
    bearer-token challenge, a multi-arch index, the image manifest and config,
    and blobs behind a redirect that refuses the registry token, as presigned
    object storage does. Yields the contents of the image's ``bin/busybox``.
    """
    arch = get_platform_arch()
    token = "fake-hub-token"
    busybox = b"\x7fELF fake busybox"
    blobs = {}

    def add_blob(data):
        digest = f"sha256:{hashlib.sha256(data).hexdigest()}"
        blobs[digest] = data
        return digest

    layer = io.BytesIO()
    with tarfile.open(fileobj=layer, mode="w:gz") as tar:
        _add_member(tar, "bin/busybox", busybox, mode=0o755)
    config = add_blob(json.dumps({"architecture": arch, "os": "linux"}).encode())
    manifest = json.dumps(
        {
            "config": {"digest": config},
            "layers": [{"digest": add_blob(layer.getvalue())}],
        }
    ).encode()
    manifest_digest = f"sha256:{hashlib.sha256(manifest).hexdigest()}"
    # Another platform is listed first: the pull must pick the host's.
    other_arch = "arm64" if arch == "amd64" else "amd64"
    index = json.dumps(
        {
            "manifests": [
                {
                    "digest": f"sha256:{'0' * 64}",
                    "platform": {"os": "linux", "architecture": other_arch},
                },
                {
                    "digest": manifest_digest,
                    "platform": {"os": "linux", "architecture": arch},
                },
            ]
        }
    ).encode()
    manifests = {"latest": index, manifest_digest: manifest}

    class Registry(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _reply(self, code, body=b"", headers=()):
            self.send_response(code)
            for name, value in headers:
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = urllib.parse.urlsplit(self.path).path
            auth = self.headers.get("Authorization")
            match = re.fullmatch(r"/v2/library/busybox/(manifests|blobs)/([^/]+)", path)
            if path == "/token":
                self._reply(200, json.dumps({"token": token}).encode())
            elif path.startswith("/storage/"):
                blob = blobs.get(path[len("/storage/") :])
                if auth:
                    # S3: "Only one auth mechanism allowed".
                    self._reply(400)
                elif blob is None:
                    self._reply(404)
                else:
                    self._reply(200, blob)
            elif auth != f"Bearer {token}":
                realm = f"http://127.0.0.1:{self.server.server_port}/token"
                challenge = f'Bearer realm="{realm}",service="fake-hub"'
                self._reply(401, headers=[("Www-Authenticate", challenge)])
            elif match and match[1] == "manifests" and match[2] in manifests:
                self._reply(200, manifests[match[2]])
            elif match and match[1] == "blobs" and match[2] in blobs:
                self._reply(307, headers=[("Location", f"/storage/{match[2]}")])
            else:
                self._reply(404)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Registry)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv(
        "RAY_SANDBOX_REGISTRY_MIRROR", f"http://127.0.0.1:{server.server_port}"
    )
    yield busybox
    server.shutdown()
    server.server_close()


def test_pull_and_extract_remote_image(tmp_path, fake_docker_hub):
    images_dir = tmp_path / "images"
    image_dir = pull_and_extract_container_image(
        "busybox:latest", images_dir=str(images_dir)
    )
    assert os.path.exists(image_dir)
    assert os.path.exists(os.path.join(image_dir, ".extracted"))
    assert _image_file(image_dir, "bin/busybox") == fake_docker_hub
    # Only the image is cached: no extracted tree, and no archive doubling
    # its footprint.
    assert not os.path.exists(os.path.join(image_dir, "rootfs"))
    assert not os.path.exists(image_dir + ".tar")


def test_pull_and_extract_docker_io_prefixed_image(tmp_path, fake_docker_hub):
    images_dir = tmp_path / "images"
    image_dir = pull_and_extract_container_image(
        "docker.io/library/busybox:latest", images_dir=str(images_dir)
    )
    assert os.path.exists(image_dir)
    assert os.path.exists(os.path.join(image_dir, ".extracted"))
    assert _image_file(image_dir, "bin/busybox") == fake_docker_hub


def test_pull_nonexistent_image(tmp_path, fake_docker_hub):
    images_dir = tmp_path / "images"
    with pytest.raises(SandboxCreationError, match="HTTP Error 404"):
        pull_and_extract_container_image(
            "nonexistent_image_12345_xyz:latest",
            images_dir=str(images_dir),
            timeout_seconds=5.0,
        )


def test_pull_a_directory_as_a_local_archive(tmp_path):
    with pytest.raises(SandboxCreationError, match="is a directory"):
        pull_and_extract_container_image(
            str(tmp_path), images_dir=str(tmp_path / "images")
        )


@pytest.mark.parametrize(
    "image", ["/tmp/nonexistent_image.tar", "missing.tar.gz", "sub/missing.tgz"]
)
def test_pull_nonexistent_local_tar(tmp_path, monkeypatch, image):
    """A missing local archive, compressed or relative, fails as not found
    rather than as a registry pull."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        image_utils, "parse_image_ref", MagicMock(side_effect=AssertionError)
    )
    with pytest.raises(SandboxCreationError, match="not found"):
        pull_and_extract_container_image(
            image,
            images_dir=str(tmp_path / "images"),
            timeout_seconds=5.0,
        )


def _layer(members, gzip=False):
    """A layer tarball of ``members``: {name: contents, or None for a dir}."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz" if gzip else "w") as tar:
        for name, data in members.items():
            if data is None:
                _add_member(tar, name, mode=0o755, typ=tarfile.DIRTYPE)
            else:
                _add_member(tar, name, data)
    return buf.getvalue()


def _blob_name(data):
    return f"blobs/sha256/{hashlib.sha256(data).hexdigest()}"


def _descriptor(data, media_type, **fields):
    digest = f"sha256:{hashlib.sha256(data).hexdigest()}"
    return {"mediaType": media_type, "digest": digest, "size": len(data), **fields}


_OCI_INDEX = "application/vnd.oci.image.index.v1+json"
_OCI_MANIFEST = "application/vnd.oci.image.manifest.v1+json"
_OCI_LAYOUT = b'{"imageLayoutVersion":"1.0.0"}'


def _oci_manifest(config, layers):
    """An OCI image manifest of a config blob and layer blobs."""
    return json.dumps(
        {
            "schemaVersion": 2,
            "config": _descriptor(config, "application/vnd.oci.image.config.v1+json"),
            "layers": [
                _descriptor(layer, "application/vnd.oci.image.layer.v1.tar")
                for layer in layers
            ],
        }
    ).encode()


def _write_oci_archive(path, blobs, index_entries):
    """Write an OCI image layout of ``blobs`` whose index.json lists
    ``index_entries``."""
    with tarfile.open(str(path), "w") as tar:
        for data in blobs:
            _add_member(tar, _blob_name(data), data)
        _add_member(
            tar,
            "index.json",
            json.dumps({"schemaVersion": 2, "manifests": index_entries}).encode(),
        )
        _add_member(tar, "oci-layout", _OCI_LAYOUT)


_OTHER_ARCH = "s390x" if get_platform_arch() != "s390x" else "amd64"


def _platform(arch, variant=None):
    platform = {"os": "linux", "architecture": arch}
    if variant:
        platform["variant"] = variant
    return platform


def _ref_name(tag):
    return {"org.opencontainers.image.ref.name": tag}


def _image_name(name):
    return {"io.containerd.image.name": name, **_ref_name(name.rpartition(":")[2])}


def _write_image_archive(path, layers, config, layout="docker"):
    """Write one image the way an image exporter does.

    ``layout`` is "oci" (an OCI image layout), "docker" (Docker 25+: an OCI
    layout plus a ``manifest.json`` that, as when saved on a host of another
    architecture, names that platform's image), or "legacy" (older Docker:
    only ``manifest.json``, with ``<id>/layer.tar`` and ``<id>.json``). The
    OCI index nests a per-platform index that lists another platform's image
    first. ``config`` is JSON-encoded unless it is bytes.
    """
    config_bytes = config if isinstance(config, bytes) else json.dumps(config).encode()
    if layout == "legacy":
        config_path = f"{hashlib.sha256(config_bytes).hexdigest()}.json"
        layer_paths = [
            f"{hashlib.sha256(layer).hexdigest()}/layer.tar" for layer in layers
        ]
        files = {config_path: config_bytes, **dict(zip(layer_paths, layers))}
        files["manifest.json"] = json.dumps(
            [{"Config": config_path, "RepoTags": ["app:latest"], "Layers": layer_paths}]
        ).encode()
    else:
        other_config = json.dumps({"architecture": _OTHER_ARCH}).encode()
        other_layer = _layer({"wrong-arch.txt": b"wrong"})
        other_manifest = _oci_manifest(other_config, [other_layer])
        manifest = _oci_manifest(config_bytes, layers)
        platforms = json.dumps(
            {
                "schemaVersion": 2,
                "manifests": [
                    _descriptor(
                        other_manifest, _OCI_MANIFEST, platform=_platform(_OTHER_ARCH)
                    ),
                    _descriptor(
                        manifest, _OCI_MANIFEST, platform=_platform(get_platform_arch())
                    ),
                ],
            }
        ).encode()
        blobs = [
            config_bytes,
            *layers,
            manifest,
            other_config,
            other_layer,
            other_manifest,
            platforms,
        ]
        files = {_blob_name(blob): blob for blob in blobs}
        files["index.json"] = json.dumps(
            {"schemaVersion": 2, "manifests": [_descriptor(platforms, _OCI_INDEX)]}
        ).encode()
        files["oci-layout"] = _OCI_LAYOUT
        if layout == "docker":
            files["manifest.json"] = json.dumps(
                [
                    {
                        "Config": _blob_name(other_config),
                        "RepoTags": ["app:latest"],
                        "Layers": [_blob_name(other_layer)],
                    }
                ]
            ).encode()

    with tarfile.open(str(path), "w") as tar:
        for name, data in files.items():
            _add_member(tar, name, data)


@pytest.mark.parametrize("gzip_layers", [False, True])
@pytest.mark.parametrize("layout", ["docker", "legacy", "oci"])
def test_pull_image_archive_applies_its_layers_in_order(tmp_path, layout, gzip_layers):
    """A ``docker save`` or OCI archive boots as the image it holds for this
    node's platform: its layers apply in order, whiteouts and opaque dirs
    included, and its config is cached for the sandbox's env and workdir."""
    base = _layer(
        {
            "bin": None,
            "bin/sh": b"sh",
            "app": None,
            "app/old.txt": b"old",
            "app/keep.txt": b"keep",
            "cache": None,
            "cache/stale.txt": b"stale",
        },
        gzip=gzip_layers,
    )
    top = _layer(
        {
            "app/.wh.old.txt": b"",
            "app/new.txt": b"new",
            "cache/.wh..wh..opq": b"",
            "cache/fresh.txt": b"fresh",
        },
        gzip=gzip_layers,
    )
    config = {
        "architecture": get_platform_arch(),
        "os": "linux",
        "config": {"Env": ["PATH=/bin", "FOO=bar"], "WorkingDir": "/app"},
    }
    archive = tmp_path / "app.tar"
    _write_image_archive(archive, [base, top], config, layout)

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(tmp_path / "images")
    )

    files = {path for path, m in _image_tree(image_dir).items() if m.isfile()}
    assert {"bin/sh", "app/keep.txt", "app/new.txt", "cache/fresh.txt"} <= files
    assert not files & {"app/old.txt", "cache/stale.txt", "wrong-arch.txt"}
    # None of the archive's own bookkeeping lands in the rootfs.
    assert not files & {"manifest.json", "index.json", "oci-layout"}
    assert not any(path.startswith("blobs/") or "layer.tar" in path for path in files)
    assert _image_file(image_dir, "app/new.txt") == b"new"
    with open(os.path.join(image_dir, ".image_config.json"), encoding="utf-8") as f:
        assert json.load(f) == config


_SAVE_MANIFEST = json.dumps([{"Config": "cfg.json", "Layers": ["app/run.sh"]}])
_MISSING_DIGEST = "sha256:" + "0" * 64
_INDEX_OF_MISSING_BLOB = json.dumps({"manifests": [{"digest": _MISSING_DIGEST}]})


@pytest.mark.parametrize(
    "files",
    [
        {"manifest.json": b"not json"},
        {"manifest.json": json.dumps({"name": "app"}).encode()},
        {"oci-layout": _OCI_LAYOUT, "index.json": b"[]"},
        {
            "etc/hostname": b"app",
            "cfg.json": b"{}",
            "manifest.json": _SAVE_MANIFEST.encode(),
        },
        {"manifest.json": _SAVE_MANIFEST.encode(), "etc/hostname": b"app"},
        {
            "oci-layout": _OCI_LAYOUT,
            "index.json": _INDEX_OF_MISSING_BLOB.encode(),
            "etc/hostname": b"app",
        },
    ],
    ids=[
        "manifest-not-json",
        "manifest-not-a-list",
        "index-not-an-object",
        "rootfs-dir-first",
        "save-manifest-before-rootfs-dir",
        "oci-index-before-rootfs-dir",
    ],
)
def test_pull_flat_tar_with_image_archive_files_stays_flat(tmp_path, files):
    """A root filesystem that ships its own /manifest.json, or /oci-layout and
    /index.json, is not mistaken for an image archive: those files aren't
    shaped like an image archive's, or a root filesystem directory such as
    /etc sits beside them."""
    files = {**files, "app/run.sh": b"sh"}
    archive = tmp_path / "rootfs.tar"
    with tarfile.open(str(archive), "w") as tar:
        for name, data in files.items():
            _add_member(tar, name, data)

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(tmp_path / "images")
    )
    for name, data in files.items():
        assert _image_file(image_dir, name) == data
    assert not os.path.exists(os.path.join(image_dir, ".image_config.json"))


@pytest.mark.parametrize(
    "files, error",
    [
        ({"manifest.json": _SAVE_MANIFEST.encode()}, "has no file 'cfg.json'"),
        (
            {"oci-layout": _OCI_LAYOUT, "index.json": _INDEX_OF_MISSING_BLOB.encode()},
            "holds none of the manifests its index.json lists",
        ),
    ],
    ids=["save-config-missing", "oci-manifest-missing"],
)
def test_pull_rejects_an_image_archive_cut_short(tmp_path, files, error):
    """An image archive missing the config or manifest its metadata names
    fails the pull instead of extracting as a flat root filesystem."""
    archive = tmp_path / "app.tar"
    with tarfile.open(str(archive), "w") as tar:
        for name, data in {**files, "blobs/sha256/layer": b"layer"}.items():
            _add_member(tar, name, data)

    with pytest.raises(
        SandboxCreationError,
        match=rf"Failed to extract local image archive .*{re.escape(error)}",
    ):
        pull_and_extract_container_image(
            str(archive), images_dir=str(tmp_path / "images")
        )


def _write_two_tag_save_archive(path, same_image):
    """A ``docker save`` archive whose manifest.json lists a:latest and
    b:latest, as one image under both tags or as two images."""
    config = json.dumps({"config": {}}).encode()
    layers = [_layer({"a.txt": b"a"}), _layer({"b.txt": b"b"})]
    if same_image:
        layers[1] = layers[0]
    with tarfile.open(str(path), "w") as tar:
        for blob in {config, *layers}:
            _add_member(tar, _blob_name(blob), blob)
        _add_member(
            tar,
            "manifest.json",
            json.dumps(
                [
                    {
                        "Config": _blob_name(config),
                        "RepoTags": [tag],
                        "Layers": [_blob_name(layer)],
                    }
                    for tag, layer in zip(["a:latest", "b:latest"], layers)
                ]
            ).encode(),
        )


def test_pull_save_archive_of_one_image_under_two_tags(tmp_path):
    archive = tmp_path / "app.tar"
    _write_two_tag_save_archive(archive, same_image=True)

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(tmp_path / "images")
    )
    assert _image_file(image_dir, "a.txt") == b"a"


def test_pull_rejects_an_archive_of_several_images(tmp_path):
    """``docker save a b`` writes both images into one archive; the pull
    names them instead of picking one."""
    archive = tmp_path / "two.tar"
    _write_two_tag_save_archive(archive, same_image=False)

    with pytest.raises(
        SandboxCreationError,
        match=r"Failed to extract local image archive .*holds 2 images "
        r"\(a:latest, b:latest\); save one image per archive",
    ):
        pull_and_extract_container_image(
            str(archive), images_dir=str(tmp_path / "images")
        )


@pytest.mark.parametrize("untagged_in_index", [False, True])
def test_pull_rejects_a_save_archive_of_a_tagged_and_an_untagged_image(
    tmp_path, untagged_in_index
):
    """``docker save app <image ID>`` lists both images in manifest.json, but
    in index.json lists the untagged one unnamed or not at all; the pull
    fails instead of taking the tagged one."""
    configs = [json.dumps({"config": {}, "id": n}).encode() for n in (1, 2)]
    layers = [_layer({"a.txt": b"a"}), _layer({"b.txt": b"b"})]
    manifests = [_oci_manifest(c, [layer]) for c, layer in zip(configs, layers)]
    entries = [
        _descriptor(
            manifests[0],
            _OCI_MANIFEST,
            annotations=_image_name("docker.io/library/app:latest"),
        )
    ]
    if untagged_in_index:
        entries.append(_descriptor(manifests[1], _OCI_MANIFEST))
    files = {_blob_name(blob): blob for blob in [*configs, *layers, *manifests]}
    files["index.json"] = json.dumps({"manifests": entries}).encode()
    files["oci-layout"] = _OCI_LAYOUT
    files["manifest.json"] = json.dumps(
        [
            {
                "Config": _blob_name(config),
                "RepoTags": tags,
                "Layers": [_blob_name(layer)],
            }
            for config, layer, tags in zip(configs, layers, [["app:latest"], None])
        ]
    ).encode()
    archive = tmp_path / "two.tar"
    with tarfile.open(str(archive), "w") as tar:
        for name, data in files.items():
            _add_member(tar, name, data)

    with pytest.raises(
        SandboxCreationError,
        match=r"holds 2 images \(app:latest, untagged\); save one image per archive",
    ):
        pull_and_extract_container_image(
            str(archive), images_dir=str(tmp_path / "images")
        )


@pytest.mark.parametrize(
    "index_entries", [[], [{"digest": _MISSING_DIGEST}]], ids=["empty", "unheld"]
)
def test_pull_save_archive_whose_index_lists_none_of_its_manifests(
    tmp_path, index_entries
):
    """Docker can leave an image saved by ID out of index.json; its
    manifest.json then names the image."""
    config = json.dumps({"config": {"Env": ["A=1"]}}).encode()
    layer = _layer({"app.txt": b"app"})
    archive = tmp_path / "app.tar"
    with tarfile.open(str(archive), "w") as tar:
        for blob in (config, layer):
            _add_member(tar, _blob_name(blob), blob)
        _add_member(
            tar,
            "manifest.json",
            json.dumps(
                [{"Config": _blob_name(config), "Layers": [_blob_name(layer)]}]
            ).encode(),
        )
        _add_member(
            tar, "index.json", json.dumps({"manifests": index_entries}).encode()
        )
        _add_member(tar, "oci-layout", _OCI_LAYOUT)

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(tmp_path / "images")
    )
    assert _image_file(image_dir, "app.txt") == b"app"


_ZSTD_FRAME = b"\x28\xb5\x2f\xfd" + b"\0" * 64


@pytest.mark.skipif(
    "zst" in tarfile.TarFile.OPEN_METH, reason="this Python's tarfile reads zstd"
)
@pytest.mark.parametrize("compressed", ["archive", "layer"])
def test_pull_names_zstd_on_a_python_without_it(tmp_path, compressed):
    """tarfile reads zstd from Python 3.14 only; before that, a zstd archive
    or layer fails naming zstd, not with tarfile's list of what it tried."""
    archive = tmp_path / "app.tar"
    if compressed == "archive":
        archive.write_bytes(_ZSTD_FRAME)
    else:
        config = json.dumps({"config": {}}).encode()
        with tarfile.open(str(archive), "w") as tar:
            for blob in (config, _ZSTD_FRAME):
                _add_member(tar, _blob_name(blob), blob)
            _add_member(
                tar,
                "manifest.json",
                json.dumps(
                    [
                        {
                            "Config": _blob_name(config),
                            "Layers": [_blob_name(_ZSTD_FRAME)],
                        }
                    ]
                ).encode(),
            )

    with pytest.raises(
        SandboxCreationError,
        match="compressed with zstd, which needs Python 3.14 or later",
    ):
        pull_and_extract_container_image(
            str(archive), images_dir=str(tmp_path / "images")
        )


@pytest.mark.parametrize(
    "damage, error", [("missing", "has no file"), ("truncated", "layer")]
)
def test_pull_fails_on_a_broken_layer(tmp_path, damage, error):
    """A save archive whose layer is missing or cut short fails the pull,
    naming the layer, instead of booting a partial image."""
    base = _layer({"bin/sh": b"sh"})
    broken = _layer({"data.bin": os.urandom(64 * 1024)}, gzip=True)
    archive = tmp_path / "app.tar"
    _write_image_archive(archive, [base, broken], {"config": {}})

    damaged = tmp_path / "damaged.tar"
    with tarfile.open(str(archive)) as src, tarfile.open(str(damaged), "w") as dst:
        for member in src:
            data = src.extractfile(member).read()
            if member.name == _blob_name(broken):
                if damage == "missing":
                    continue
                data = data[: len(data) // 2]
            _add_member(dst, member.name, data)

    images_dir = tmp_path / "images"
    with pytest.raises(
        SandboxCreationError,
        match=rf"Failed to extract local image archive .*{error} "
        rf"'{re.escape(_blob_name(broken))}'",
    ):
        pull_and_extract_container_image(str(damaged), images_dir=str(images_dir))
    # Nothing half-built is left behind for a later pull to reuse.
    assert not [n for n in os.listdir(images_dir) if not n.endswith(".lock")]


@pytest.mark.parametrize(
    "config, error",
    [
        (b"not json", "is not valid JSON"),
        (b"[]", "is not a JSON object"),
        ({"config": ["PATH=/bin"]}, "is not an object"),
        ({"config": {"Env": "PATH=/bin"}}, "Env of its image config"),
        ({"config": {"Env": [1]}}, "Env of its image config"),
        ({"config": {"WorkingDir": ["/app"]}}, "WorkingDir of its image config"),
        ({"architecture": _OTHER_ARCH}, f"holds a linux/{_OTHER_ARCH} image"),
        ({"os": "windows"}, f"holds a windows/{get_platform_arch()} image"),
    ],
    ids=[
        "not-json",
        "not-an-object",
        "config-not-an-object",
        "env-not-a-list",
        "env-not-strings",
        "workdir-not-a-string",
        "other-arch",
        "other-os",
    ],
)
@pytest.mark.parametrize("layout", ["docker", "legacy"])
def test_pull_rejects_an_image_config_it_cannot_run(tmp_path, layout, config, error):
    archive = tmp_path / "app.tar"
    _write_image_archive(archive, [_layer({"app.txt": b"app"})], config, layout)

    with pytest.raises(
        SandboxCreationError,
        match=rf"Failed to extract local image archive .*{re.escape(error)}",
    ):
        pull_and_extract_container_image(
            str(archive), images_dir=str(tmp_path / "images")
        )


def _write_archive_saved_on_another_host(path):
    """An archive as ``docker save`` writes it on a host of another
    architecture: the index lists this platform too, but the archive holds
    only the other one's image and its attestation."""
    config = json.dumps({"architecture": _OTHER_ARCH}).encode()
    layer = _layer({"app.txt": b"app"})
    manifest = _oci_manifest(config, [layer])
    attestation = _oci_manifest(b"{}", [])
    missing = _oci_manifest(json.dumps({"architecture": "missing"}).encode(), [])
    platforms = json.dumps(
        {
            "manifests": [
                _descriptor(
                    missing, _OCI_MANIFEST, platform=_platform(get_platform_arch())
                ),
                _descriptor(manifest, _OCI_MANIFEST, platform=_platform(_OTHER_ARCH)),
                _descriptor(
                    attestation,
                    _OCI_MANIFEST,
                    platform={"os": "unknown", "architecture": "unknown"},
                    annotations={"vnd.docker.reference.type": "attestation-manifest"},
                ),
            ]
        }
    ).encode()
    _write_oci_archive(
        path,
        [config, layer, manifest, attestation, platforms],
        [_descriptor(platforms, _OCI_INDEX)],
    )


def _write_platform_save_archive(path, arch, referrer_fields=None):
    """An archive as ``docker save --platform`` writes it: index.json lists
    the image's manifest for ``arch``, named, and beside it the image's
    attestation manifest, unnamed, without a platform, and with the image as
    its subject, or with ``referrer_fields`` instead."""
    config = json.dumps({"architecture": arch}).encode()
    layer = _layer({"app.txt": b"app"})
    manifest = _oci_manifest(config, [layer])
    attestation = _oci_manifest(b"{}", [])
    if referrer_fields is None:
        subject = _descriptor(manifest, _OCI_MANIFEST)["digest"]
        referrer_fields = {"annotations": {"io.containerd.manifest.subject": subject}}
    _write_oci_archive(
        path,
        [config, layer, manifest, attestation],
        [
            _descriptor(
                manifest,
                _OCI_MANIFEST,
                platform=_platform(arch),
                annotations={"io.containerd.image.name": "docker.io/library/app:1"},
            ),
            _descriptor(attestation, _OCI_MANIFEST, **referrer_fields),
        ],
    )


@pytest.mark.parametrize(
    "referrer_fields",
    [
        None,
        {"artifactType": "application/vnd.dev.cosign.artifact.sig.v1+json"},
        {"platform": {"os": "unknown", "architecture": "unknown"}},
        {"annotations": {"vnd.docker.reference.type": "attestation-manifest"}},
    ],
    ids=["subject", "artifact-type", "unknown-platform", "docker-attestation"],
)
def test_pull_archive_saved_for_this_platform(tmp_path, referrer_fields):
    """A referrer listed beside the image in index.json, such as its
    attestation or signature, isn't taken for a second image."""
    archive = tmp_path / "app.tar"
    _write_platform_save_archive(archive, get_platform_arch(), referrer_fields)

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(tmp_path / "images")
    )
    assert _image_file(image_dir, "app.txt") == b"app"


def _write_unplatformed_archive(path, with_other_platform):
    """An OCI layout whose index nests an index that lists a manifest
    without a platform, for another architecture, and with
    ``with_other_platform`` lists it after a manifest for that architecture
    with its platform set."""
    config = json.dumps({"architecture": _OTHER_ARCH, "os": "linux"}).encode()
    layer = _layer({"app.txt": b"app"})
    unplatformed = _oci_manifest(config, [layer])
    other = _oci_manifest(config, [layer, layer])
    entries = [_descriptor(unplatformed, _OCI_MANIFEST)]
    if with_other_platform:
        entries.insert(
            0, _descriptor(other, _OCI_MANIFEST, platform=_platform(_OTHER_ARCH))
        )
    index = json.dumps({"manifests": entries}).encode()
    _write_oci_archive(
        path,
        [config, layer, unplatformed, other, index],
        [_descriptor(index, _OCI_INDEX)],
    )


_NO_IMAGE_FOR_THIS_PLATFORM = (
    f"it has no linux/{get_platform_arch()} image, only linux/{_OTHER_ARCH}"
)


@pytest.mark.parametrize(
    "write_archive, error",
    [
        (_write_archive_saved_on_another_host, _NO_IMAGE_FOR_THIS_PLATFORM),
        (
            lambda path: _write_platform_save_archive(path, _OTHER_ARCH),
            _NO_IMAGE_FOR_THIS_PLATFORM,
        ),
        (
            lambda path: _write_unplatformed_archive(path, with_other_platform=True),
            _NO_IMAGE_FOR_THIS_PLATFORM,
        ),
        (
            lambda path: _write_unplatformed_archive(path, with_other_platform=False),
            f"it holds a linux/{_OTHER_ARCH} image, "
            f"but this node is linux/{get_platform_arch()}",
        ),
    ],
    ids=[
        "saved-on-another-host",
        "saved-for-another-platform",
        "unplatformed-beside-another-platform",
        "unplatformed-for-another-arch",
    ],
)
def test_pull_rejects_an_archive_for_another_platform(tmp_path, write_archive, error):
    archive = tmp_path / "app.tar"
    write_archive(archive)

    with pytest.raises(SandboxCreationError) as excinfo:
        pull_and_extract_container_image(
            str(archive), images_dir=str(tmp_path / "images")
        )
    assert str(excinfo.value).endswith(error)


def test_pull_reads_no_more_of_a_manifest_json_than_the_cap(tmp_path, monkeypatch):
    """The format check stops reading a /manifest.json past the cap, so a flat
    root filesystem's large one stays a plain file, even one shaped like a
    save manifest."""
    monkeypatch.setattr(image_utils, "_MAX_ARCHIVE_JSON_BYTES", 64)
    manifest = json.dumps(
        [{"Config": "cfg.json", "RepoTags": ["x" * 64], "Layers": ["app/run.sh"]}]
    ).encode()
    archive = tmp_path / "rootfs.tar"
    with tarfile.open(str(archive), "w") as tar:
        _add_member(tar, "cfg.json", b"{}")
        _add_member(tar, "manifest.json", manifest)
        _add_member(tar, "app/run.sh", b"sh")

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(tmp_path / "images")
    )
    assert _image_file(image_dir, "manifest.json") == manifest
    assert _image_file(image_dir, "app/run.sh") == b"sh"
    assert not os.path.exists(os.path.join(image_dir, ".image_config.json"))


def _write_two_entry_oci_archive(path, annotations, platforms, same_digest=False):
    """An OCI layout whose index.json lists two entries, with ``annotations``
    and ``platforms`` (None writes null): the first holds first.txt, the
    second second.txt, or first.txt too with ``same_digest``."""
    config = json.dumps({"config": {}}).encode()
    layers = [_layer({"first.txt": b"1"}), _layer({"second.txt": b"2"})]
    manifests = [_oci_manifest(config, [layer]) for layer in layers]
    entries = [
        _descriptor(
            manifest,
            _OCI_MANIFEST,
            platform=platform,
            annotations=entry_annotations,
        )
        for manifest, entry_annotations, platform in zip(
            [manifests[0]] * 2 if same_digest else manifests, annotations, platforms
        )
    ]
    _write_oci_archive(path, [config, *layers, *manifests], entries)


_APP = "docker.io/library/app:latest"


@pytest.mark.parametrize(
    "annotations, platforms, same_digest",
    [
        (
            [_image_name(_APP), _image_name(_APP)],
            [
                _platform(get_platform_arch(), "v1"),
                _platform(get_platform_arch(), "v2"),
            ],
            False,
        ),
        (
            [_image_name(_APP), _image_name(_APP)],
            [_platform(get_platform_arch()), _platform(_OTHER_ARCH)],
            False,
        ),
        (
            [_ref_name("ghcr.io/org/app:v1")] * 2,
            [_platform(get_platform_arch()), _platform(_OTHER_ARCH)],
            False,
        ),
        (
            [_ref_name("latest")] * 2,
            [_platform(get_platform_arch()), _platform(_OTHER_ARCH)],
            False,
        ),
        (
            [None, None],
            [_platform(get_platform_arch()), _platform(_OTHER_ARCH)],
            False,
        ),
        (
            [_ref_name("a"), _ref_name("b")],
            [_platform(get_platform_arch())] * 2,
            True,
        ),
    ],
    ids=[
        "platform-variants",
        "platforms-under-one-name",
        "platforms-under-one-ref-name",
        "platforms-under-one-tag",
        "unnamed-platforms",
        "two-tags-one-digest",
    ],
)
def test_pull_oci_layout_of_one_image(tmp_path, annotations, platforms, same_digest):
    """Manifests listed directly in index.json, as skopeo or crane can write
    a multi-platform image, are one image's platform variants when each is
    for its own platform and all have the same name, or none."""
    archive = tmp_path / "app.tar"
    _write_two_entry_oci_archive(archive, annotations, platforms, same_digest)

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(tmp_path / "images")
    )
    assert _image_file(image_dir, "first.txt") == b"1"
    assert "second.txt" not in _image_tree(image_dir)


@pytest.mark.parametrize(
    "annotations, platforms, names",
    [
        (
            [_ref_name("a"), _ref_name("b")],
            [_platform(get_platform_arch()), _platform(_OTHER_ARCH)],
            "a, b",
        ),
        (
            [
                _image_name(f"docker.io/library/{repo}:latest")
                for repo in ("foo", "bar")
            ],
            [_platform(get_platform_arch()), _platform(_OTHER_ARCH)],
            "docker.io/library/bar:latest, docker.io/library/foo:latest",
        ),
        (
            [_image_name(_APP), None],
            [_platform(get_platform_arch()), _platform(_OTHER_ARCH)],
            f"{_APP}, untagged",
        ),
        (
            [_image_name(_APP), _image_name(_APP)],
            [_platform(get_platform_arch())] * 2,
            _APP,
        ),
        ([None, None], [None, None], "untagged"),
    ],
    ids=[
        "distinct-tags",
        "distinct-names-one-tag",
        "named-beside-unnamed",
        "one-name-one-platform",
        "unnamed-without-platforms",
    ],
)
def test_pull_rejects_an_oci_layout_of_several_images(
    tmp_path, annotations, platforms, names
):
    """Distinct manifests are distinct images unless each is for its own
    platform and all have the same name, or none."""
    archive = tmp_path / "app.tar"
    _write_two_entry_oci_archive(archive, annotations, platforms)

    with pytest.raises(
        SandboxCreationError,
        match=r"Failed to extract local image archive .*lists several images "
        rf"\({re.escape(names)}\); save one image per archive",
    ):
        pull_and_extract_container_image(
            str(archive), images_dir=str(tmp_path / "images")
        )


def _write_nested_oci_archive(path, indexes):
    """An OCI layout whose image manifest is ``indexes`` indexes deep,
    index.json included; the image holds app.txt."""
    config = json.dumps({"config": {}}).encode()
    layer = _layer({"app.txt": b"app"})
    manifest = _oci_manifest(config, [layer])
    blobs = [config, layer, manifest]
    entry = _descriptor(manifest, _OCI_MANIFEST)
    for _ in range(indexes - 1):
        index = json.dumps({"schemaVersion": 2, "manifests": [entry]}).encode()
        blobs.append(index)
        entry = _descriptor(index, _OCI_INDEX)
    _write_oci_archive(path, blobs, [entry])


def test_pull_oci_layout_at_the_index_depth_limit(tmp_path):
    archive = tmp_path / "app.tar"
    _write_nested_oci_archive(archive, image_utils._MAX_OCI_INDEX_DEPTH)

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(tmp_path / "images")
    )
    assert _image_file(image_dir, "app.txt") == b"app"


def test_pull_rejects_an_oci_layout_past_the_index_depth_limit(tmp_path):
    archive = tmp_path / "app.tar"
    _write_nested_oci_archive(archive, image_utils._MAX_OCI_INDEX_DEPTH + 1)

    with pytest.raises(
        SandboxCreationError,
        match=rf"more than {image_utils._MAX_OCI_INDEX_DEPTH} indexes deep",
    ):
        pull_and_extract_container_image(
            str(archive), images_dir=str(tmp_path / "images")
        )


@pytest.mark.parametrize(
    "manifest",
    [[], {"config": {"digest": "sha256:abc"}}, {"config": {}, "layers": []}],
    ids=["not-an-object", "no-layers", "config-without-digest"],
)
def test_pull_rejects_a_malformed_oci_layout(tmp_path, manifest):
    """A layout whose index.json is sound but whose manifest isn't fails the
    pull as a malformed layout, not with a bare KeyError or TypeError."""
    blob = json.dumps(manifest).encode()
    archive = tmp_path / "app.tar"
    _write_oci_archive(archive, [blob], [_descriptor(blob, _OCI_MANIFEST)])

    with pytest.raises(
        SandboxCreationError,
        match=r"Failed to extract local image archive .*malformed OCI image layout",
    ):
        pull_and_extract_container_image(
            str(archive), images_dir=str(tmp_path / "images")
        )


@pytest.mark.parametrize(
    "fields",
    [
        {"artifactType": None},
        {"annotations": {"io.containerd.manifest.subject": None}},
    ],
    ids=["artifact-type", "subject"],
)
def test_pull_oci_layout_whose_null_fields_mark_no_referrer(tmp_path, fields):
    """A null ``artifactType`` or subject, as Go writes an unset one, doesn't
    make an image manifest a referrer."""
    config = json.dumps({"architecture": get_platform_arch()}).encode()
    layer = _layer({"app.txt": b"app"})
    manifest = _oci_manifest(config, [layer])
    archive = tmp_path / "app.tar"
    _write_oci_archive(
        archive,
        [config, layer, manifest],
        [
            _descriptor(
                manifest,
                _OCI_MANIFEST,
                platform=_platform(get_platform_arch()),
                **fields,
            )
        ],
    )

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(tmp_path / "images")
    )
    assert _image_file(image_dir, "app.txt") == b"app"


def test_pull_oci_layout_with_null_fields(tmp_path):
    """Go exporters write unset descriptor and config fields as null or
    empty strings, which read as unset."""
    config = {"architecture": "", "os": "", "config": None}
    config_bytes = json.dumps(config).encode()
    layer = _layer({"app.txt": b"app"})
    manifest = _oci_manifest(config_bytes, [layer])
    archive = tmp_path / "app.tar"
    _write_oci_archive(
        archive,
        [config_bytes, layer, manifest],
        [_descriptor(manifest, _OCI_MANIFEST, annotations=None, platform=None)],
    )

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(tmp_path / "images")
    )
    assert _image_file(image_dir, "app.txt") == b"app"
    with open(os.path.join(image_dir, ".image_config.json"), encoding="utf-8") as f:
        assert json.load(f) == config


def _spy_on_temporary_files(monkeypatch) -> list:
    """The ``dir`` of every temporary file image_utils creates from here on."""
    dirs = []
    temporary_file = tempfile.TemporaryFile

    def spy(*args, **kwargs):
        dirs.append(kwargs.get("dir"))
        return temporary_file(*args, **kwargs)

    monkeypatch.setattr(image_utils.tempfile, "TemporaryFile", spy)
    return dirs


@pytest.mark.parametrize(
    "compress",
    [None, gzip.compress, bz2.compress, lzma.compress],
    ids=["uncompressed", "gzip", "bz2", "xz"],
)
def test_pull_compressed_image_archive(tmp_path, monkeypatch, compress):
    """A compressed image archive is decompressed once into a temporary file
    in the images dir, rather than again for each layer read out of order;
    an uncompressed one is read in place."""
    layers = [_layer({f"{n}.txt": str(n).encode()}) for n in range(3)]
    archive = tmp_path / "app.tar"
    _write_image_archive(archive, layers, {"config": {"Env": ["PATH=/bin"]}})
    if compress is not None:
        archive.write_bytes(compress(archive.read_bytes()))
    images_dir = tmp_path / "images"
    temporary_file_dirs = _spy_on_temporary_files(monkeypatch)

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(images_dir)
    )
    for n in range(3):
        assert _image_file(image_dir, f"{n}.txt") == str(n).encode()
    assert temporary_file_dirs.count(str(images_dir)) == (compress is not None)


@pytest.mark.parametrize("first", ["app/run.sh", "bin/sh"])
def test_pull_compressed_flat_tar_streams(tmp_path, monkeypatch, first):
    """A gzipped flat root filesystem extracts from the compressed stream
    without a temporary copy, whether or not it starts with a root
    filesystem directory."""
    files = {first: b"first", "bin/ls": b"ls", "etc/hostname": b"app"}
    archive = tmp_path / "rootfs.tar.gz"
    with tarfile.open(str(archive), "w:gz") as tar:
        for name, data in files.items():
            _add_member(tar, name, data)
    images_dir = tmp_path / "images"
    temporary_file_dirs = _spy_on_temporary_files(monkeypatch)

    image_dir = pull_and_extract_container_image(
        str(archive), images_dir=str(images_dir)
    )
    for name, data in files.items():
        assert _image_file(image_dir, name) == data
    assert not os.path.exists(os.path.join(image_dir, ".image_config.json"))
    assert str(images_dir) not in temporary_file_dirs


def test_extract_tar_layer_usr_merge(tmp_path):
    dest = tmp_path / "rootfs"
    dest.mkdir()

    # Layer 1: create usr/bin directory and bin -> usr/bin symlink
    buf1 = io.BytesIO()
    with tarfile.open(fileobj=buf1, mode="w:gz") as tar:
        t_usr_bin = tarfile.TarInfo("usr/bin")
        t_usr_bin.type = tarfile.DIRTYPE
        t_usr_bin.mode = 0o755  # archived dir modes are honored; 0644 blocks non-root
        tar.addfile(t_usr_bin)

        t_link = tarfile.TarInfo("bin")
        t_link.type = tarfile.SYMTYPE
        t_link.linkname = "usr/bin"
        tar.addfile(t_link)

        d1 = b"base_binary"
        t1 = tarfile.TarInfo("usr/bin/base")
        t1.size = len(d1)
        tar.addfile(t1, io.BytesIO(d1))

    extract_tar_layer(buf1.getvalue(), str(dest))
    assert (dest / "bin").is_symlink()
    assert (dest / "bin" / "base").read_bytes() == b"base_binary"

    # Layer 2: contains a directory entry for bin/ and a new binary bin/app
    buf2 = io.BytesIO()
    with tarfile.open(fileobj=buf2, mode="w:gz") as tar:
        t_bin = tarfile.TarInfo("bin")
        t_bin.type = tarfile.DIRTYPE
        t_bin.mode = 0o755
        tar.addfile(t_bin)

        d2 = b"app_binary"
        t2 = tarfile.TarInfo("bin/app")
        t2.size = len(d2)
        tar.addfile(t2, io.BytesIO(d2))

    extract_tar_layer(buf2.getvalue(), str(dest))
    # bin should remain a symlink to usr/bin and both binaries should be present
    assert (dest / "bin").is_symlink()
    assert (dest / "bin" / "base").read_bytes() == b"base_binary"
    assert (dest / "usr" / "bin" / "app").read_bytes() == b"app_binary"
    assert (dest / "bin" / "app").read_bytes() == b"app_binary"


def test_get_registry_auth_headers_success():
    def mock_urlopen(req, timeout=30.0):
        url = req.full_url if hasattr(req, "full_url") else str(req)
        if "manifests" in url:
            headers = MagicMock()
            headers.get.return_value = (
                'Bearer realm="https://auth.docker.io/token",'
                'service="registry.docker.io",'
                'scope="repository:library/busybox:pull"'
            )
            raise urllib.error.HTTPError(
                url, 401, "Unauthorized", headers, io.BytesIO(b"")
            )
        elif "auth.docker.io" in url:
            resp = MagicMock()
            resp.read.return_value = b'{"token": "test-bearer-token-xyz"}'
            resp.__enter__.return_value = resp
            return resp
        raise ValueError(f"Unexpected URL: {url}")

    with patch("urllib.request.urlopen", side_effect=mock_urlopen):
        headers = get_registry_auth_headers(
            "registry-1.docker.io", "library/busybox", reference="1.36.0"
        )
        assert headers == {"Authorization": "Bearer test-bearer-token-xyz"}


def test_get_registry_auth_headers_case_insensitive_and_query_param_handling():
    called_auth_url = []

    def mock_urlopen(req, timeout=30.0):
        url = req.full_url if hasattr(req, "full_url") else str(req)
        if "manifests" in url:
            headers = MagicMock()
            # Lowercase bearer and realm already containing ?account=ray
            headers.get.return_value = (
                'bearer realm="https://auth.example.com/token?account=ray",'
                'service="example.com"'
            )
            raise urllib.error.HTTPError(
                url, 401, "Unauthorized", headers, io.BytesIO(b"")
            )
        elif "auth.example.com" in url:
            called_auth_url.append(url)
            resp = MagicMock()
            resp.read.return_value = b'{"access_token": "oauth2-token-456"}'
            resp.__enter__.return_value = resp
            return resp
        raise ValueError(f"Unexpected URL: {url}")

    with patch("urllib.request.urlopen", side_effect=mock_urlopen):
        headers = get_registry_auth_headers(
            "registry.example.com", "my/repo", reference="v1.0"
        )
        assert headers == {"Authorization": "Bearer oauth2-token-456"}
        assert len(called_auth_url) == 1
        assert "https://auth.example.com/token?account=ray&" in called_auth_url[0]
        assert "service=example.com" in called_auth_url[0]
        assert "scope=repository%3Amy%2Frepo%3Apull" in called_auth_url[0]


def test_get_registry_auth_headers_no_auth_needed():
    with patch("urllib.request.urlopen", return_value=MagicMock()):
        headers = get_registry_auth_headers(
            "localhost:5000", "my/repo", reference="latest"
        )
        assert headers == {}


# An archived file time, clearly not "now".
_MEMBER_MTIME = 1_600_000_000


def _add_member(
    tar,
    name,
    data=b"",
    uid=0,
    gid=0,
    mode=0o644,
    typ=tarfile.REGTYPE,
    linkname="",
    mtime=0,
):
    ti = tarfile.TarInfo(name)
    ti.mtime = mtime
    ti.uid = uid
    ti.gid = gid
    ti.mode = mode
    ti.type = typ
    ti.linkname = linkname
    if typ == tarfile.REGTYPE:
        ti.size = len(data)
        tar.addfile(ti, io.BytesIO(data))
    else:
        tar.addfile(ti)


def test_extract_tar_layer_ownership_recording(tmp_path):
    """The ownership map accumulates across layers with normalized paths and
    honors whiteouts and root-owned replacements (mailman-shaped image)."""
    dest = tmp_path / "rootfs"
    dest.mkdir()
    ownership = {}

    buf1 = io.BytesIO()
    with tarfile.open(fileobj=buf1, mode="w:gz") as tar:
        _add_member(
            tar, "./var/spool/postfix/defer", uid=101, mode=0o700, typ=tarfile.DIRTYPE
        )
        _add_member(
            tar,
            "var/spool/postfix/maildrop",
            uid=101,
            gid=104,
            mode=0o1730,
            typ=tarfile.DIRTYPE,
        )
        _add_member(
            tar,
            "var/lib/mailman3/data",
            uid=38,
            gid=38,
            mode=0o755,
            typ=tarfile.DIRTYPE,
        )
        _add_member(tar, "var/lib/mailman3/data/gone.txt", b"x", uid=38, gid=38)
        # A hardlink is recorded under its own name: the re-pack looks owners
        # up by path and may emit this name before its target's.
        _add_member(
            tar,
            "var/lib/mailman3/data/gone.link",
            uid=38,
            gid=38,
            typ=tarfile.LNKTYPE,
            linkname="var/lib/mailman3/data/gone.txt",
        )
        _add_member(tar, "etc/passwd", b"root:x:0:0::/root:/bin/sh\n")
    extract_tar_layer(buf1.getvalue(), str(dest), ownership=ownership)
    assert ownership == {
        "var/spool/postfix/defer": (101, 0),
        "var/spool/postfix/maildrop": (101, 104),
        "var/lib/mailman3/data": (38, 38),
        "var/lib/mailman3/data/gone.txt": (38, 38),
        "var/lib/mailman3/data/gone.link": (38, 38),
    }
    assert os.path.samefile(
        dest / "var/lib/mailman3/data/gone.link",
        dest / "var/lib/mailman3/data/gone.txt",
    )

    # Layer 2: a deletion whiteout, an opaque whiteout, and a root-owned
    # re-ship of a recorded path all drop entries.
    buf2 = io.BytesIO()
    with tarfile.open(fileobj=buf2, mode="w:gz") as tar:
        _add_member(tar, "var/spool/postfix/.wh.maildrop")
        _add_member(tar, "var/lib/mailman3/.wh..wh..opq")
        _add_member(tar, "var/lib/mailman3/fresh.txt", b"y")
        _add_member(tar, "var/spool/postfix/defer", mode=0o755, typ=tarfile.DIRTYPE)
    extract_tar_layer(buf2.getvalue(), str(dest), ownership=ownership)
    assert ownership == {}


def test_owner_filter_restores_recorded_owners():
    fn = _owner_filter({"opt/data": (38, 38)})
    ti = tarfile.TarInfo("./opt/data")
    ti.uid, ti.gid, ti.uname, ti.gname = 1000, 1000, "ray", "ray"
    out = fn(ti)
    assert (out.uid, out.gid, out.uname, out.gname) == (38, 38, "", "")
    ti = tarfile.TarInfo("./bin/sh")
    ti.uid = ti.gid = 1000
    assert (fn(ti).uid, fn(ti).gid) == (0, 0)


def test_pull_builds_erofs_image_with_recorded_owners(tmp_path, fake_mkfs_erofs):
    """The cache holds an image built from a tar carrying the image's real
    owners, no extracted tree, and the current format marker."""
    bin_dir = fake_mkfs_erofs

    local_tar = tmp_path / "sample.tar"
    with tarfile.open(str(local_tar), "w") as tar:
        _add_member(tar, "opt/data", uid=38, gid=38, mode=0o750, typ=tarfile.DIRTYPE)
        _add_member(tar, "opt/data/f.txt", b"z", uid=38, gid=38, mtime=_MEMBER_MTIME)
        _add_member(
            tar,
            "etc/passwd",
            b"root:x:0:0::/root:/bin/sh\nmail:x:38:38::/var/mail:/bin/sh\n",
        )
    images_dir = tmp_path / "images"
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(images_dir)
    )

    assert not os.path.exists(os.path.join(image_dir, "rootfs"))
    args = (bin_dir / "mkfs.args").read_text().split()
    assert args[:3] == ["--tar=f", f"-b{mmap.PAGESIZE}", "-E^inline_data"]
    # The tar streams in on stdin: the image path is the last argument, and
    # no argument names a tar file.
    assert args[-1].endswith(image_utils.ROOTFS_IMAGE)
    assert not any(a.endswith(".tar") for a in args)
    marker = open(os.path.join(image_dir, ".extracted"), encoding="utf-8").read()
    assert marker == expected_extract_marker()
    # The fake image *is* the flattened tar: check the owners it carries.
    tree = _image_tree(image_dir)
    owners = {path: (m.uid, m.gid) for path, m in tree.items()}
    assert owners["opt/data"] == (38, 38)
    assert owners["opt/data/f.txt"] == (38, 38)
    assert owners["etc/passwd"] == (0, 0)
    assert owners["tmp"] == (0, 0)
    assert owners["tmp/.ray-sandbox-keep"] == (0, 0)  # Docker-parity /tmp seed
    # No mount points are added: runsc creates the ones an image lacks in
    # the sandbox's overlay.
    for mountpoint in ("proc", "sys", "dev", "run", "etc/hosts", "etc/resolv.conf"):
        assert mountpoint not in owners
    assert tree["tmp"].mtime == 0
    assert tree["tmp/.ray-sandbox-keep"].mtime == 0
    # The image's file times survive into the EROFS image: tools such as apt
    # rely on them.
    assert tree["opt/data/f.txt"].mtime == _MEMBER_MTIME
    assert "-Eforce-inode-extended" in args
    assert not any(a.startswith("-T") for a in args)


def test_mkfs_with_mkfs_time_pins_only_the_build_time(tmp_path, fake_mkfs_erofs):
    """erofs-utils 1.8+ fixes the superblock's build time, so every build of
    an image is identical (gVisor restores only onto an identical superblock),
    without resetting file mtimes."""
    bin_dir = fake_mkfs_erofs
    script = bin_dir / "mkfs.erofs"
    script.write_text(
        script.read_text().replace(
            "build from tarball", "build from tarball\\n  --mkfs-time"
        )
    )
    local_tar = tmp_path / "sample.tar"
    with tarfile.open(str(local_tar), "w") as tar:
        _add_member(tar, "etc/f", b"z", mtime=_MEMBER_MTIME)
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(tmp_path / "images")
    )
    args = (bin_dir / "mkfs.args").read_text().split()
    assert args[args.index("-T0") + 1] == "--mkfs-time"
    assert _image_tree(image_dir)["etc/f"].mtime == _MEMBER_MTIME


def _pull_members(tmp_path, *members):
    """Pull a single-layer local image of ``_add_member`` argument tuples
    and return the built image's tree."""
    local_tar = tmp_path / "sample.tar"
    with tarfile.open(str(local_tar), "w") as tar:
        for member in members:
            _add_member(tar, *member[:-1], **member[-1])
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(tmp_path / "images")
    )
    return _image_tree(image_dir)


def _build_layers(tmp_path, *layers):
    """Extract layers of ``_add_member`` argument tuples one after another
    the way a pull does, build the image, and return its tree."""
    rootfs = tmp_path / "rootfs"
    rootfs.mkdir()
    ownership, created = {}, set()
    for members in layers:
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tar:
            for member in members:
                _add_member(tar, *member[:-1], **member[-1])
        extract_tar_layer(
            buf.getvalue(), str(rootfs), ownership=ownership, created=created
        )
    image = tmp_path / ROOTFS_IMAGE
    image_utils.build_erofs_image(str(rootfs), ownership, str(image), created)
    with tarfile.open(str(image)) as tar:
        return {os.path.normpath(m.name): m for m in tar.getmembers()}


def test_pull_adds_nothing_with_a_build_time_to_an_image_without_etc(tmp_path):
    """An image with no /etc (hello-world, FROM scratch) gets none: runsc
    creates its mount points in the sandbox's overlay. What Ray does add,
    the root and /tmp, carries mtime 0, not the build's time."""
    tree = _pull_members(tmp_path, ("hello", b"hi", {"mtime": _MEMBER_MTIME}))
    assert not any(name == "etc" or name.startswith("etc/") for name in tree)
    for name in (".", "tmp", "tmp/.ray-sandbox-keep"):
        assert tree[name].mtime == 0, name
    assert tree["hello"].mtime == _MEMBER_MTIME


def test_pull_zeroes_seeds_placed_through_symlinks(tmp_path):
    """The /tmp seed created through tmp -> var/tmp gets mtime 0 at its
    canonical path; the directory it lands in keeps its own."""
    tree = _pull_members(
        tmp_path,
        ("var/tmp", {"typ": tarfile.DIRTYPE, "mode": 0o1777, "mtime": _MEMBER_MTIME}),
        ("tmp", {"typ": tarfile.SYMTYPE, "linkname": "var/tmp"}),
    )
    assert tree["var/tmp/.ray-sandbox-keep"].mtime == 0
    assert tree["var/tmp"].mtime == _MEMBER_MTIME


def test_pull_keeps_the_mtimes_of_shipped_mount_points(tmp_path):
    """Mount points the image ships itself keep their archived mtimes."""
    tree = _pull_members(
        tmp_path,
        ("etc", {"typ": tarfile.DIRTYPE, "mode": 0o755, "mtime": _MEMBER_MTIME}),
        ("etc/hosts", b"127.0.0.1 localhost\n", {"mtime": _MEMBER_MTIME}),
        ("tmp", {"typ": tarfile.DIRTYPE, "mode": 0o1777, "mtime": _MEMBER_MTIME}),
        ("dev", {"typ": tarfile.DIRTYPE, "mode": 0o755, "mtime": _MEMBER_MTIME}),
    )
    assert tree["etc/hosts"].mtime == _MEMBER_MTIME
    # Seeding /tmp's file leaves the directory's mtime.
    for name in ("etc", "tmp", "dev"):
        assert tree[name].mtime == _MEMBER_MTIME


def test_pull_fixes_parents_a_layer_implies(tmp_path):
    """A layer that ships app/sub/f.txt and no entries for its parents (ko,
    rules_oci, crane) gets parents with mtime 0 and mode 0755."""
    tree = _pull_members(tmp_path, ("app/sub/f.txt", b"f", {"mtime": _MEMBER_MTIME}))
    for name in ("app", "app/sub"):
        assert tree[name].mtime == 0
        assert tree[name].mode == 0o755
    assert tree["app/sub/f.txt"].mtime == _MEMBER_MTIME


def test_a_later_directory_entry_sets_an_implied_parent(tmp_path):
    """An implied parent a later layer ships an entry for takes its times."""
    tree = _build_layers(
        tmp_path,
        [("app/f.txt", b"f", {})],
        [("app", {"typ": tarfile.DIRTYPE, "mode": 0o750, "mtime": _MEMBER_MTIME})],
    )
    assert tree["app"].mtime == _MEMBER_MTIME
    assert tree["app"].mode == 0o750


def test_later_layers_keep_the_mtimes_of_directories_they_change(tmp_path):
    """A layer that adds to or whites out entries in a directory without an
    entry for the directory leaves its mtime as the earlier layer set it."""
    dir_entry = {"typ": tarfile.DIRTYPE, "mode": 0o755, "mtime": _MEMBER_MTIME}
    tree = _build_layers(
        tmp_path,
        [
            ("opt", dir_entry),
            ("opt/data", dir_entry),
            ("opt/data/old.txt", b"o", {}),
            ("opt/cache", dir_entry),
            ("opt/cache/stale.txt", b"s", {}),
        ],
        [
            ("opt/data/new.txt", b"n", {}),
            ("opt/data/.wh.old.txt", {}),
            ("opt/cache/.wh..wh..opq", {}),
            ("opt/fresh", b"f", {}),
        ],
    )
    assert "opt/data/old.txt" not in tree and "opt/data/new.txt" in tree
    assert "opt/cache/stale.txt" not in tree
    for name in ("opt", "opt/data", "opt/cache"):
        assert tree[name].mtime == _MEMBER_MTIME


_REPLACED_MTIME = _MEMBER_MTIME + 50_000_000


@pytest.mark.parametrize(
    "layers",
    [
        pytest.param(
            [
                [
                    (
                        "app",
                        {"typ": tarfile.DIRTYPE, "mode": 0o755, "mtime": _MEMBER_MTIME},
                    ),
                    ("app/old", b"o", {}),
                ],
                [
                    ("app/.wh.old", {}),
                    ("app", b"new", {"mtime": _REPLACED_MTIME}),
                ],
            ],
            id="whiteout-then-file",
        ),
        pytest.param(
            [
                [
                    (
                        "app",
                        {"typ": tarfile.DIRTYPE, "mode": 0o755, "mtime": _MEMBER_MTIME},
                    ),
                    ("app/old", b"o", {}),
                ],
                [
                    ("app/.wh..wh..opq", {}),
                    (
                        "app",
                        {
                            "typ": tarfile.SYMTYPE,
                            "linkname": "/opt/real_app",
                            "mtime": _REPLACED_MTIME,
                        },
                    ),
                ],
            ],
            id="opaque-then-symlink",
        ),
        pytest.param(
            [
                [
                    (
                        "app",
                        {"typ": tarfile.DIRTYPE, "mode": 0o755, "mtime": _MEMBER_MTIME},
                    ),
                    ("app/old", b"o", {}),
                ],
                [
                    ("app/.wh.old", {}),
                    (".wh.app", {}),
                    ("app", b"new", {"mtime": _REPLACED_MTIME}),
                ],
            ],
            id="parent-whiteout-then-file",
        ),
        pytest.param(
            [
                [
                    ("app/a", b"a", {}),
                    ("app/b", b"b", {}),
                    ("app", b"new", {"mtime": _REPLACED_MTIME}),
                ]
            ],
            id="implied-dir-then-file",
        ),
    ],
)
def test_an_entry_replacing_a_changed_directory_keeps_its_mtime(tmp_path, layers):
    """A directory a layer changed, then removed or replaced, doesn't pass
    the mtime recorded for it to the entry that takes its path: that entry
    keeps its archived mtime, not the extraction's wall-clock time."""
    tree = _build_layers(tmp_path, *layers)
    assert not tree["app"].isdir()
    assert tree["app"].mtime == _REPLACED_MTIME


def test_a_directory_entry_over_a_symlink_leaves_its_mode(tmp_path):
    """A directory entry matching a preserved symlink (UsrMerge's
    bin -> usr/bin) records no mode for it, as it records no dir_attrs."""
    dest = tmp_path / "rootfs"
    dest.mkdir()
    modes = {}
    for members in (
        [
            ("usr/bin", {"typ": tarfile.DIRTYPE, "mode": 0o755}),
            ("bin", {"typ": tarfile.SYMTYPE, "linkname": "usr/bin", "mode": 0o777}),
        ],
        [("bin", {"typ": tarfile.DIRTYPE, "mode": 0o700})],
    ):
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tar:
            for member in members:
                _add_member(tar, *member[:-1], **member[-1])
        extract_tar_layer(buf.getvalue(), str(dest), modes=modes)
    assert os.path.islink(dest / "bin")
    assert "bin" not in modes
    assert modes["usr/bin"] == 0o755


def test_mkfs_ignores_an_ambient_source_date_epoch(
    tmp_path, fake_mkfs_erofs, monkeypatch
):
    """mkfs.erofs honors SOURCE_DATE_EPOCH over -T0 and clamps file mtimes
    with it, so a worker's ambient value must not reach it."""
    script = fake_mkfs_erofs / "mkfs.erofs"
    script.write_text(
        script.read_text().replace(
            'echo "$@" > "$(dirname "$0")/mkfs.args"\n',
            'echo "$@" > "$(dirname "$0")/mkfs.args"\n'
            'echo "${SOURCE_DATE_EPOCH-unset}" > "$(dirname "$0")/mkfs.epoch"\n',
        )
    )
    monkeypatch.setenv("SOURCE_DATE_EPOCH", "1234567890")
    local_tar = tmp_path / "sample.tar"
    with tarfile.open(str(local_tar), "w") as tar:
        _add_member(tar, "etc/f", b"z", mtime=_MEMBER_MTIME)
    pull_and_extract_container_image(
        str(local_tar), images_dir=str(tmp_path / "images")
    )
    assert (fake_mkfs_erofs / "mkfs.epoch").read_text().strip() == "unset"


def test_pull_modes_do_not_depend_on_the_umask(tmp_path):
    """Under a restrictive umask, the entries Ray creates keep fixed modes:
    the image, and its superblock, stay the same."""
    old_umask = os.umask(0o077)
    try:
        tree = _pull_members(tmp_path, ("app/f.txt", b"f", {}))
    finally:
        os.umask(old_umask)
    for name in (".", "app"):
        assert tree[name].mode == 0o755, name
    assert tree["tmp"].mode == 0o1777
    assert tree["tmp/.ray-sandbox-keep"].mode == 0o644


@pytest.mark.parametrize("umask", [0o022, 0o077])
def test_pull_keeps_archived_modes_whatever_the_umask(tmp_path, umask):
    """Archived modes reach the image as shipped, including ones the worker
    couldn't read back (0000 /etc/shadow, 4111 sudo) and 0000 directories,
    and don't depend on the worker's umask."""
    old_umask = os.umask(umask)
    try:
        tree = _pull_members(
            tmp_path,
            ("etc/shadow", b"root:*:1::::::\n", {"mode": 0o000}),
            ("usr/bin/sudo", b"\x7fELF", {"mode": 0o4111}),
            ("locked", b"", {"mode": 0o000, "typ": tarfile.DIRTYPE}),
            ("app/run.sh", b"#!/bin/sh\n", {"mode": 0o755}),
        )
    finally:
        os.umask(old_umask)
    assert tree["etc/shadow"].mode == 0o000
    assert tree["usr/bin/sudo"].mode == 0o4111
    assert tree["locked"].mode == 0o000
    assert tree["app/run.sh"].mode == 0o755


def test_pull_gives_a_hardlink_its_targets_mode_and_owner(tmp_path):
    """A hardlink header's mode and owner may be 0. The re-pack walks names
    in sorted order, so it emits the link (a_link.sh) as the file before its
    target (z_target.sh): the inode must still get the target's attributes."""
    tree = _pull_members(
        tmp_path,
        ("opt/z_target.sh", b"#!/bin/sh\n", {"mode": 0o755, "uid": 38, "gid": 38}),
        (
            "opt/a_link.sh",
            {"typ": tarfile.LNKTYPE, "mode": 0o000, "linkname": "opt/z_target.sh"},
        ),
    )
    assert tree["opt/a_link.sh"].isreg()
    assert tree["opt/a_link.sh"].mode == 0o755
    assert (tree["opt/a_link.sh"].uid, tree["opt/a_link.sh"].gid) == (38, 38)


def test_extract_tar_layer_records_a_hardlink_as_its_target(tmp_path):
    """A hardlink copies its target's recorded mode and owner, across layers
    too, and drops a stale record when its target has none."""
    dest = tmp_path / "rootfs"
    dest.mkdir()
    ownership, modes = {}, {}

    def layer(*members):
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tar:
            for member in members:
                _add_member(tar, *member[:-1], **member[-1])
        extract_tar_layer(buf.getvalue(), str(dest), ownership=ownership, modes=modes)

    layer(
        ("bin/tool", b"t", {"mode": 0o4755, "uid": 7, "gid": 8}),
        ("bin/old", b"o", {"mode": 0o700, "uid": 9}),
    )
    layer(
        ("bin/a", {"typ": tarfile.LNKTYPE, "mode": 0, "linkname": "bin/tool"}),
        # Re-ships bin/old as a hardlink to a symlink, which has no record.
        ("bin/sym", {"typ": tarfile.SYMTYPE, "linkname": "tool"}),
        ("bin/old", {"typ": tarfile.LNKTYPE, "uid": 5, "linkname": "bin/sym"}),
    )
    assert modes["bin/a"] == 0o4755
    assert ownership["bin/a"] == (7, 8)
    assert "bin/old" not in modes and "bin/old" not in ownership


def test_pull_keeps_a_shipped_tmp_world_writable(tmp_path):
    """The keep file stops runsc from mounting a tmpfs over /tmp, so a /tmp
    the image ships without 1777 still gets it, as a symlinked one does."""
    tree = _pull_members(
        tmp_path,
        ("tmp", b"", {"mode": 0o755, "typ": tarfile.DIRTYPE}),
        ("var/tmp", b"", {"mode": 0o700, "typ": tarfile.DIRTYPE}),
    )
    assert tree["tmp"].mode == 0o1777
    assert tree["var/tmp"].mode == 0o700

    linked = tmp_path / "linked"
    linked.mkdir()
    tree = _pull_members(
        linked,
        ("var/tmp", b"", {"mode": 0o755, "typ": tarfile.DIRTYPE}),
        ("tmp", b"", {"typ": tarfile.SYMTYPE, "linkname": "var/tmp"}),
    )
    assert tree["var/tmp"].mode == 0o1777


def test_marker_reads_the_version_erofs_utils_1_7_prints(fake_mkfs_erofs):
    """erofs-utils 1.7 prints its version, then rejects -V and exits 1."""
    script = fake_mkfs_erofs / "mkfs.erofs"
    script.write_text(
        script.read_text().replace(
            'echo "mkfs.erofs 1.8.5-fake"; exit 0',
            "echo 'mkfs.erofs 1.7.1'; echo \"invalid option -- 'V'\"; exit 1",
        )
    )
    image_utils._mkfs_erofs_version.cache_clear()
    try:
        marker = json.loads(expected_extract_marker())
        assert marker["mkfs_erofs"] == "mkfs.erofs 1.7.1"
    finally:
        image_utils._mkfs_erofs_version.cache_clear()


def test_marker_names_the_mkfs_erofs_version(tmp_path, fake_mkfs_erofs):
    """Cached images record the mkfs.erofs version, so a different version
    rebuilds them: erofs-utils releases lay out the same tree differently."""
    marker = json.loads(expected_extract_marker())
    assert marker["mkfs_erofs"] == "mkfs.erofs 1.8.5-fake"

    local_tar = tmp_path / "sample.tar"
    _write_sample_tar(local_tar)
    images_dir = str(tmp_path / "images")
    image_dir = pull_and_extract_container_image(str(local_tar), images_dir=images_dir)
    marker_path = os.path.join(image_dir, ".extracted")
    assert open(marker_path, encoding="utf-8").read() == expected_extract_marker()

    script = fake_mkfs_erofs / "mkfs.erofs"
    script.write_text(script.read_text().replace("1.8.5-fake", "1.9.1-fake"))
    image_utils._mkfs_erofs_version.cache_clear()
    try:
        assert json.loads(expected_extract_marker())["mkfs_erofs"] == (
            "mkfs.erofs 1.9.1-fake"
        )
        (fake_mkfs_erofs / "mkfs.args").unlink()
        pull_and_extract_container_image(str(local_tar), images_dir=images_dir)
        # The cache entry of the old version was rebuilt.
        assert (fake_mkfs_erofs / "mkfs.args").exists()
        assert open(marker_path, encoding="utf-8").read() == expected_extract_marker()
    finally:
        image_utils._mkfs_erofs_version.cache_clear()


def _tar_members(path):
    """Each member of a tar as (name, type, mode, owner, mtime, link, sha256)."""
    with tarfile.open(path) as tar:
        return [
            (
                m.name,
                m.type,
                m.mode,
                (m.uid, m.gid),
                m.mtime,
                m.linkname,
                hashlib.sha256(tar.extractfile(m).read()).hexdigest()
                if m.isreg()
                else None,
            )
            for m in tar.getmembers()
        ]


def _put_mkfs_on_path(bin_dir, body, monkeypatch):
    """A mkfs.erofs first on PATH that advertises --tar, then runs ``body``."""
    bin_dir.mkdir()
    script = bin_dir / "mkfs.erofs"
    script.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = "--help" ]; then echo "  --tar=MODE  build from tarball"; exit 0; fi\n'
        + body
    )
    script.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ.get('PATH', '')}")
    image_utils.mkfs_erofs_path.cache_clear()


def test_build_erofs_image_streams_the_tree_and_frees_it(tmp_path):
    """mkfs.erofs reads the same tar the tree used to be packed into, and
    each file leaves the tree once it's in the stream, except hard links."""
    tree = tmp_path / "rootfs"
    (tree / "etc").mkdir(parents=True)
    (tree / "etc" / "passwd").write_bytes(b"root:x:0:0::/root:/bin/sh\n")
    (tree / "usr" / "bin").mkdir(parents=True)
    # Larger than a pipe holds, so the stream has to wait on mkfs.erofs.
    (tree / "usr" / "bin" / "tool").write_bytes(os.urandom(3 << 20))
    (tree / "usr" / "bin" / "tool").chmod(0o755)
    os.link(tree / "usr" / "bin" / "tool", tree / "usr" / "bin" / "tool-alias")
    (tree / "usr" / "bin" / "sh").symlink_to("tool")
    (tree / "empty").mkdir()
    # A read-only directory, as images ship them: its mode must reach the
    # image unchanged, and its file must still go.
    (tree / "ro").mkdir()
    (tree / "ro" / "data").write_bytes(b"read-only dir")
    (tree / "ro").chmod(0o555)
    ownership = {"etc/passwd": (0, 0), "usr/bin/tool": (38, 38)}
    # The tar the build used to write before running mkfs.erofs.
    expected = tmp_path / "expected.tar"
    with tarfile.open(expected, "w") as tar:
        tar.add(tree, arcname=".", filter=_owner_filter(ownership))

    image = tmp_path / "rootfs.erofs"
    image_utils.build_erofs_image(str(tree), ownership, str(image))

    # The fake mkfs.erofs writes what it read on stdin.
    assert _tar_members(image) == _tar_members(expected)
    assert not (tree / "etc" / "passwd").exists()
    assert (tree / "usr" / "bin" / "tool").exists()
    assert (tree / "usr" / "bin" / "tool-alias").exists()
    assert (tree / "usr" / "bin" / "sh").is_symlink()
    assert (tree / "empty").is_dir()
    assert not (tree / "ro" / "data").exists()


def test_build_erofs_image_reports_mkfs_failure(tmp_path, monkeypatch):
    """A mkfs.erofs that exits before reading the tar fails the build with
    its message instead of leaving the writer blocked."""
    _put_mkfs_on_path(
        tmp_path / "failing-bin",
        'echo "mkfs.erofs: No space left on device" >&2\nexit 1\n',
        monkeypatch,
    )
    tree = tmp_path / "rootfs"
    tree.mkdir()
    (tree / "big").write_bytes(os.urandom(4 << 20))

    with pytest.raises(SandboxCreationError, match="No space left on device"):
        image_utils.build_erofs_image(str(tree), {}, str(tmp_path / "rootfs.erofs"))
    image_utils.mkfs_erofs_path.cache_clear()


def test_build_erofs_image_stops_mkfs_when_reading_the_tree_fails(
    tmp_path, monkeypatch
):
    """If reading the tree fails, mkfs.erofs is killed and reaped before the
    error propagates, so it can't keep writing into a directory the caller
    is about to delete."""
    tree = tmp_path / "rootfs"
    tree.mkdir()
    (tree / "f").write_bytes(b"x")

    def failing_filter(ownership, created=None, modes=None):
        def _filter(ti):
            raise OSError("read error")

        return _filter

    builds = []
    real_popen = subprocess.Popen

    def recording_popen(args, *rest, **kwargs):
        proc = real_popen(args, *rest, **kwargs)
        if "--tar=f" in args:
            builds.append(proc)
        return proc

    monkeypatch.setattr(image_utils, "_owner_filter", failing_filter)
    monkeypatch.setattr(image_utils.subprocess, "Popen", recording_popen)
    with pytest.raises(OSError, match="read error"):
        image_utils.build_erofs_image(str(tree), {}, str(tmp_path / "rootfs.erofs"))

    # The fake mkfs.erofs waits on stdin forever unless killed.
    assert len(builds) == 1 and builds[0].returncode == -signal.SIGKILL


def test_erofs_superblock_fingerprint(tmp_path):
    image = tmp_path / "rootfs.erofs"
    image.write_bytes(b"\0" * 1024 + b"A" * 128 + b"B" * 100)
    first = image_utils.erofs_superblock_fingerprint(str(image))
    # Bytes outside the superblock don't count.
    image.write_bytes(b"\1" * 1024 + b"A" * 128 + b"C" * 100)
    assert image_utils.erofs_superblock_fingerprint(str(image)) == first
    image.write_bytes(b"\0" * 1024 + b"A" * 127 + b"X")
    assert image_utils.erofs_superblock_fingerprint(str(image)) != first
    assert image_utils.erofs_superblock_fingerprint(str(tmp_path / "none")) is None


def test_resolve_in_root(tmp_path):
    """Paths resolve with the tree as ``/``: an absolute link target restarts
    at the root, ``..`` never climbs above it, missing components pass
    through, and a symlink loop fails instead of spinning."""
    root = tmp_path / "rootfs"
    (root / "usr" / "bin").mkdir(parents=True)
    (root / "bin").symlink_to("usr/bin")
    (root / "sbin").symlink_to("/usr/bin")
    (root / "etc").symlink_to("../../../outside")
    (root / "loop-a").symlink_to("loop-b")
    (root / "loop-b").symlink_to("loop-a")

    resolve = image_utils._resolve_in_root
    assert resolve(str(root), "") == (str(root), ".")
    assert resolve(str(root), "bin") == (str(root / "usr" / "bin"), "usr/bin")
    assert resolve(str(root), "sbin/tool") == (
        str(root / "usr" / "bin" / "tool"),
        "usr/bin/tool",
    )
    assert resolve(str(root), "etc/hosts") == (
        str(root / "outside" / "hosts"),
        "outside/hosts",
    )
    assert resolve(str(root), "new/dir") == (str(root / "new" / "dir"), "new/dir")
    with pytest.raises(OSError):
        resolve(str(root), "loop-a/x")


def test_extract_tar_layer_owners_through_symlinked_parents(tmp_path):
    """A member under a symlinked directory lands at, and is recorded under,
    the path the re-pack walk finds it at, absolute links included, and the
    whiteouts that later delete it look it up the same way."""
    dest = tmp_path / "rootfs"
    dest.mkdir()
    ownership = {}

    buf1 = io.BytesIO()
    with tarfile.open(fileobj=buf1, mode="w:gz") as tar:
        _add_member(tar, "usr/bin", mode=0o755, typ=tarfile.DIRTYPE)
        _add_member(tar, "usr/sbin", mode=0o755, typ=tarfile.DIRTYPE)
        _add_member(tar, "run", mode=0o755, typ=tarfile.DIRTYPE)
        _add_member(tar, "var", mode=0o755, typ=tarfile.DIRTYPE)
        _add_member(tar, "bin", typ=tarfile.SYMTYPE, linkname="usr/bin")
        _add_member(tar, "sbin", typ=tarfile.SYMTYPE, linkname="/usr/sbin")
        _add_member(tar, "var/run", typ=tarfile.SYMTYPE, linkname="/run")
    extract_tar_layer(buf1.getvalue(), str(dest), ownership=ownership)
    assert ownership == {}

    # Layer 2 ships daemon-owned paths through the links, as an image layer
    # built on a UsrMerge base does.
    buf2 = io.BytesIO()
    with tarfile.open(fileobj=buf2, mode="w:gz") as tar:
        _add_member(tar, "bin/tool", b"t", uid=101, gid=101, mode=0o755)
        _add_member(tar, "sbin/daemon", b"d", uid=102, mode=0o755)
        _add_member(
            tar,
            "var/run/postgresql",
            uid=999,
            gid=999,
            mode=0o2775,
            typ=tarfile.DIRTYPE,
        )
        _add_member(tar, "var/run/postgresql/.s.PGSQL.5432.lock", uid=999, gid=999)
    extract_tar_layer(buf2.getvalue(), str(dest), ownership=ownership)
    assert (dest / "bin").is_symlink() and (dest / "sbin").is_symlink()
    assert (dest / "usr" / "bin" / "tool").read_bytes() == b"t"
    assert (dest / "usr" / "sbin" / "daemon").read_bytes() == b"d"
    assert (dest / "run" / "postgresql").is_dir()
    assert ownership == {
        "usr/bin/tool": (101, 101),
        "usr/sbin/daemon": (102, 0),
        "run/postgresql": (999, 999),
        "run/postgresql/.s.PGSQL.5432.lock": (999, 999),
    }

    # Layer 3 deletes through the same links: a whiteout, an opaque whiteout
    # and a root-owned re-ship.
    buf3 = io.BytesIO()
    with tarfile.open(fileobj=buf3, mode="w:gz") as tar:
        _add_member(tar, "bin/.wh.tool")
        _add_member(tar, "var/run/.wh..wh..opq")
        _add_member(tar, "sbin/daemon", b"d2", mode=0o755)
    extract_tar_layer(buf3.getvalue(), str(dest), ownership=ownership)
    assert not (dest / "usr" / "bin" / "tool").exists()
    assert not (dest / "run" / "postgresql").exists()
    assert (dest / "usr" / "sbin" / "daemon").read_bytes() == b"d2"
    assert ownership == {}


def test_pull_keeps_owners_shipped_through_symlinked_dirs(tmp_path):
    """The built image stores the daemon uid/gid of a file the image ships as
    bin/tool with bin -> usr/bin: the re-pack finds it at usr/bin/tool."""
    local_tar = tmp_path / "sample.tar"
    with tarfile.open(str(local_tar), "w") as tar:
        _add_member(tar, "usr/bin", mode=0o755, typ=tarfile.DIRTYPE)
        _add_member(tar, "bin", typ=tarfile.SYMTYPE, linkname="usr/bin")
        _add_member(tar, "bin/tool", b"t", uid=101, gid=101, mode=0o755)
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(tmp_path / "images")
    )
    tree = _image_tree(image_dir)
    assert tree["bin"].issym() and tree["bin"].linkname == "usr/bin"
    assert (tree["usr/bin/tool"].uid, tree["usr/bin/tool"].gid) == (101, 101)
    assert "bin/tool" not in tree


def test_seeding_stays_inside_the_tree(tmp_path):
    """An image whose tmp links to a host directory gets its /tmp seed
    inside the tree, at the path the sandbox will see it at; the host
    directory is untouched."""
    host_tmp = tmp_path / "host-tmp"
    host_tmp.mkdir()
    host_tmp_mode = host_tmp.stat().st_mode
    # tmp is linked relatively: tmp_path is often under /tmp, and in the
    # image a /tmp naming a path under /tmp is a symlink loop, which
    # seeding rightly gives up on.
    tmp_root = tmp_path / "tmp-rootfs"
    tmp_root.mkdir()
    (tmp_root / "tmp").symlink_to("../host-tmp")

    image_utils._seed_tmp(str(tmp_root))

    assert os.listdir(host_tmp) == []
    assert host_tmp.stat().st_mode == host_tmp_mode
    # /tmp -> ../host-tmp is /host-tmp: ".." stops at the root.
    inside_tmp = tmp_root / "host-tmp"
    assert (inside_tmp / ".ray-sandbox-keep").is_file()
    assert (inside_tmp.stat().st_mode & 0o7777) == 0o1777


def test_pull_requires_mkfs_erofs_with_tar_support(tmp_path, monkeypatch):
    """Without a usable mkfs.erofs the pull fails before fetching anything,
    and the error says what to install."""
    local_tar = tmp_path / "sample.tar"
    _write_sample_tar(local_tar)
    images_dir = tmp_path / "images"

    # No mkfs.erofs at all.
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    image_utils.mkfs_erofs_path.cache_clear()
    with pytest.raises(SandboxCreationError, match="mkfs.erofs is not in PATH"):
        pull_and_extract_container_image(str(local_tar), images_dir=str(images_dir))

    # One that predates --tar (erofs-utils before 1.7).
    old_bin = tmp_path / "old-bin"
    old_bin.mkdir()
    old = old_bin / "mkfs.erofs"
    old.write_text("#!/bin/sh\necho 'usage: mkfs.erofs [options] FILE DIRECTORY'\n")
    old.chmod(0o755)
    monkeypatch.setenv("PATH", f"{old_bin}:/usr/bin:/bin")
    image_utils.mkfs_erofs_path.cache_clear()
    with pytest.raises(SandboxCreationError, match="predates --tar"):
        pull_and_extract_container_image(str(local_tar), images_dir=str(images_dir))
    # Nothing half-built is left behind.
    assert not (images_dir / "sample").exists()
    image_utils.mkfs_erofs_path.cache_clear()


def _forge_old_directory_cache(image_dir):
    """Turn a cache entry into what an earlier Ray left: an extracted
    ``rootfs/`` tree under a format-2 marker, and no EROFS image."""
    with open(os.path.join(image_dir, ".extracted"), "w", encoding="utf-8") as f:
        f.write(json.dumps({"format": 2, "rootfs": "dir"}, sort_keys=True))
    os.remove(os.path.join(image_dir, ROOTFS_IMAGE))
    os.makedirs(os.path.join(image_dir, "rootfs", "bin"))
    with open(os.path.join(image_dir, "rootfs", "bin", "sh"), "w") as f:
        f.write("#!/bin/sh\n")


def test_old_format_cache_repulls_once(tmp_path):
    """A cache entry of another format is rebuilt on the next pull and then
    reused; with no sandbox on the old entry, its tree goes at once."""
    local_tar = tmp_path / "sample.tar"
    _write_sample_tar(local_tar)
    images_dir = tmp_path / "images"
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(images_dir)
    )
    _forge_old_directory_cache(image_dir)

    again = pull_and_extract_container_image(str(local_tar), images_dir=str(images_dir))
    assert again == image_dir
    marker = os.path.join(image_dir, ".extracted")
    assert open(marker, encoding="utf-8").read() == expected_extract_marker()
    assert _image_file(image_dir, "hello.txt") == b"hello"
    assert not os.path.exists(os.path.join(image_dir, "rootfs"))

    # A current entry is a hit: nothing is rebuilt.
    built_at = os.path.getmtime(os.path.join(image_dir, ROOTFS_IMAGE))
    pull_and_extract_container_image(str(local_tar), images_dir=str(images_dir))
    assert os.path.getmtime(os.path.join(image_dir, ROOTFS_IMAGE)) == built_at


@pytest.mark.parametrize("old_format", [False, True])
def test_repull_rejects_images_in_use(tmp_path, monkeypatch, old_format: bool) -> None:
    from ray.experimental.sandbox._internal.image_utils import _release_image_use

    local_tar = tmp_path / "sample.tar"
    _write_sample_tar(local_tar)
    images_dir = tmp_path / "images"
    image_dir = pull_and_extract_container_image(
        str(local_tar), images_dir=str(images_dir), instance_id="sb-old"
    )
    lower = os.path.join(image_dir, f"{ROOTFS_IMAGE}.rootfs")
    os.makedirs(lower)
    with open(os.path.join(lower, "hello.txt"), "w") as f:
        f.write("live sandbox data")
    if old_format:
        _forge_old_directory_cache(image_dir)
    else:
        stale = os.path.getmtime(local_tar) - 10
        os.utime(os.path.join(image_dir, ".extracted"), (stale, stale))

    with monkeypatch.context() as m:
        m.setattr(
            image_utils,
            "require_mkfs_erofs",
            lambda: pytest.fail("Refresh must be rejected before preparing a download"),
        )
        with pytest.raises(SandboxCreationError, match="Stop those sandboxes"):
            pull_and_extract_container_image(
                str(local_tar), images_dir=str(images_dir), instance_id="sb-new"
            )

    assert open(os.path.join(lower, "hello.txt")).read() == "live sandbox data"
    assert os.listdir(os.path.join(image_dir, ".users")) == ["sb-old"]

    _release_image_use(image_dir, "sb-old")
    assert (
        pull_and_extract_container_image(
            str(local_tar), images_dir=str(images_dir), instance_id="sb-new"
        )
        == image_dir
    )
    assert not os.path.exists(lower)
    assert not os.path.exists(os.path.join(image_dir, "rootfs"))
    assert os.path.isfile(os.path.join(image_dir, ROOTFS_IMAGE))


def test_dir_size_counts_hard_links_once(tmp_path):
    """Hard links share one file, so it counts once, the way busybox's
    hundreds of applet names share one binary."""
    tree = tmp_path / "tree"
    bin_dir = tree / "bin"
    bin_dir.mkdir(parents=True)
    (bin_dir / "busybox").write_bytes(b"x" * 1000)
    for name in ("sh", "ls", "cat"):
        os.link(bin_dir / "busybox", bin_dir / name)
    (tree / "other").write_bytes(b"y" * 10)
    assert image_utils._dir_size_bytes(str(tree)) == 1010


def _gz_layer(*files) -> bytes:
    """A gzipped layer holding ``(name, data)`` files."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, data in files:
            _add_member(tar, name, data)
    return buf.getvalue()


def _send(handler, body: bytes) -> None:
    handler.send_response(200)
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


@contextlib.contextmanager
def _serve_image(monkeypatch, layers, serve_blob=None):
    """Serve an image made of ``layers`` as Docker Hub's mirror.

    ``serve_blob(index, handler, blob)`` answers the request for layer
    ``index``; by default the blob goes out whole. Yields the image to pull.
    """
    digests = [f"sha256:{hashlib.sha256(blob).hexdigest()}" for blob in layers]
    manifest = json.dumps(
        {
            "schemaVersion": 2,
            "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
            "layers": [
                {
                    "mediaType": "application/vnd.docker.image.rootfs.diff.tar.gzip",
                    "digest": digest,
                    "size": len(blob),
                }
                for digest, blob in zip(digests, layers)
            ],
        }
    ).encode()

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            if "/manifests/" in self.path:
                _send(self, manifest)
            elif "/blobs/" in self.path:
                index = digests.index(self.path.rsplit("/", 1)[1])
                (serve_blob or (lambda i, h, b: _send(h, b)))(
                    index, self, layers[index]
                )
            else:
                self.send_error(404)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv(
        "RAY_SANDBOX_REGISTRY_MIRROR", f"http://127.0.0.1:{server.server_port}"
    )
    try:
        yield "busybox:latest"
    finally:
        server.shutdown()
        server.server_close()


def test_layer_extraction_overlaps_later_downloads(tmp_path, monkeypatch):
    applied = threading.Event()
    extract = image_utils.extract_tar_layer

    def extract_and_signal(*args, **kwargs):
        extract(*args, **kwargs)
        applied.set()

    def serve_blob(index, handler, blob):
        if index == 1 and not applied.wait(5):
            handler.send_error(500)
            return
        _send(handler, blob)

    monkeypatch.setattr(image_utils, "extract_tar_layer", extract_and_signal)
    layers = [_gz_layer(("a", b"a")), _gz_layer(("b", b"b"))]
    with _serve_image(monkeypatch, layers, serve_blob) as image:
        image_dir = pull_and_extract_container_image(image, str(tmp_path))
    assert _image_file(image_dir, "a") == b"a"
    assert _image_file(image_dir, "b") == b"b"


def test_failed_layer_fails_the_pull_and_stops_other_downloads(tmp_path, monkeypatch):
    """A layer that can't be fetched fails the pull at once, and a download
    still running stops instead of finishing in the background."""
    layers = [_gz_layer(("a", b"a")), _gz_layer(("b", b"b")), os.urandom(200_000)]
    hung_up = threading.Event()

    def serve_blob(index, handler, blob):
        if index == 1:
            handler.send_error(500)
            return
        if index == 2:
            # About 20 s at this pace.
            handler.send_response(200)
            handler.send_header("Content-Length", str(len(blob)))
            handler.end_headers()
            try:
                for i in range(0, len(blob), 1024):
                    handler.wfile.write(blob[i : i + 1024])
                    handler.wfile.flush()
                    time.sleep(0.1)
            except OSError:
                hung_up.set()
            return
        _send(handler, blob)

    rootfs = tmp_path / "rootfs"
    rootfs.mkdir()
    start = time.monotonic()
    with _serve_image(monkeypatch, layers, serve_blob) as image:
        with pytest.raises(SandboxCreationError, match="500"):
            image_utils._extract_image_layers(
                image, str(rootfs), str(tmp_path), 30, str(tmp_path)
            )
        assert time.monotonic() - start < 5
        assert hung_up.wait(5)


def test_a_layer_cut_short_fails_the_pull(tmp_path, monkeypatch):
    """A layer whose download ends early fails the pull, even when the part
    that arrived ends on a member boundary and so reads as a whole archive."""
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        _add_member(tar, "a", b"a")
        boundary = tar.offset
        _add_member(tar, "b", b"b")
    raw = archive.getvalue()
    # A full flush ends the compressed prefix exactly where member "b" starts.
    gz = zlib.compressobj(wbits=31)
    head = gz.compress(raw[:boundary]) + gz.flush(zlib.Z_FULL_FLUSH)
    layer = head + gz.compress(raw[boundary:]) + gz.flush()

    def serve_blob(index, handler, blob):
        # Promise the whole layer, send the prefix, and close the connection.
        handler.send_response(200)
        handler.send_header("Content-Length", str(len(blob)))
        handler.end_headers()
        handler.wfile.write(blob[: len(head)])

    rootfs = tmp_path / "rootfs"
    rootfs.mkdir()
    with _serve_image(monkeypatch, [layer], serve_blob) as image:
        with pytest.raises(SandboxCreationError):
            image_utils._extract_image_layers(
                image, str(rootfs), str(tmp_path), 30, str(tmp_path)
            )


def test_layer_cache_reuses_layers_across_images_and_rebuilds(tmp_path, monkeypatch):
    layers = [_gz_layer(("a", b"a")), _gz_layer(("b", b"b"))]
    layers.append(layers[0])
    requests = []

    def serve_blob(index, handler, blob):
        requests.append(index)
        _send(handler, blob)

    references = ("busybox:one", "busybox:two", "other:latest")
    with _serve_image(monkeypatch, layers, serve_blob):
        for image in references:
            image_dir = pull_and_extract_container_image(image, str(tmp_path))
            assert _image_file(image_dir, "a") == b"a"
            assert _image_file(image_dir, "b") == b"b"
        shutil.rmtree(image_dir)
        pull_and_extract_container_image(references[-1], str(tmp_path))
    assert sorted(requests) == [0, 1]


@pytest.mark.parametrize("error_type", [PermissionError, OSError])
def test_layer_cache_reuses_blob_when_timestamp_update_fails(tmp_path, error_type):
    payload = b"cached layer"
    digest = f"sha256:{hashlib.sha256(payload).hexdigest()}"
    path = layer_cache.blob_path(str(tmp_path), digest)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as blob:
        blob.write(payload)

    with patch.object(
        layer_cache.os, "utime", side_effect=error_type("timestamp denied")
    ):
        with layer_cache.fetch_blob(
            str(tmp_path),
            digest,
            urllib.request.Request("http://unused.invalid"),
            30,
            threading.Event(),
        ) as blob:
            assert blob.read() == payload


def test_layer_cache_cleanup_preserves_download_error(tmp_path):
    error = OSError("download failed")
    with patch.object(layer_cache.urllib.request, "urlopen", side_effect=error):
        with patch.object(
            layer_cache.os, "unlink", side_effect=PermissionError("cleanup denied")
        ):
            with pytest.raises(OSError, match="download failed") as raised:
                layer_cache.fetch_blob(
                    str(tmp_path),
                    f"sha256:{'0' * 64}",
                    urllib.request.Request("http://unused.invalid"),
                    30,
                    threading.Event(),
                )
    assert raised.value is error


@pytest.mark.parametrize("operation", ["listdir", "stat", "partial"])
def test_layer_cache_scan_handles_filesystem_errors(tmp_path, operation):
    paths = _write_cached_layers(str(tmp_path), 2)
    if operation == "partial":
        partial = os.path.join(os.path.dirname(paths[0]), f".partial-{'0' * 64}-stale")
        with open(partial, "wb") as blob:
            blob.write(b"partial")
        denied_path = partial
    else:
        denied_path = paths[0]
    stat = os.stat

    def stat_or_deny(path, *args, **kwargs):
        if path == denied_path:
            raise PermissionError("stat denied")
        return stat(path, *args, **kwargs)

    with patch.object(
        layer_cache.os,
        "listdir" if operation == "listdir" else "stat",
        side_effect=PermissionError("listing denied")
        if operation == "listdir"
        else stat_or_deny,
    ):
        entries = list(layer_cache.cached_blobs(str(tmp_path)))
    expected = paths
    if operation == "listdir":
        expected = []
    elif operation == "stat":
        expected = paths[1:]
    assert (
        sorted(os.path.join(str(tmp_path), name) for _, name, _ in entries) == expected
    )


def test_layer_cache_rejects_wrong_digest_and_cleans_partial(tmp_path, monkeypatch):
    layer = _gz_layer(("a", b"a"))

    def serve_blob(index, handler, blob):
        _send(handler, _gz_layer(("a", b"wrong")))

    rootfs = tmp_path / "rootfs"
    rootfs.mkdir()
    with _serve_image(monkeypatch, [layer], serve_blob) as image:
        with pytest.raises(SandboxCreationError, match="failed verification"):
            image_utils._extract_image_layers(
                image, str(rootfs), str(tmp_path), 30, str(tmp_path)
            )
    directory = tmp_path / layer_cache.BLOBS_SUBDIR / "sha256"
    assert not list(directory.glob(".partial-*"))
    assert all(path.name.endswith(".lock") for path in directory.iterdir())
    assert not list(rootfs.iterdir())


def _write_cached_layers(images_dir: str, count: int) -> list[str]:
    paths = []
    digests = [f"sha256:{i:064x}" for i in range(count)]
    for i, digest in enumerate(digests):
        path = layer_cache.blob_path(images_dir, digest)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as blob:
            blob.write(bytes([i]) * 10)
        os.utime(path, (i + 1, i + 1))
        paths.append(path)
    return paths


@pytest.mark.parametrize("change", ["reuse", "remove"])
def test_layer_cache_eviction_rechecks_scanned_blobs(tmp_path, monkeypatch, change):
    paths = _write_cached_layers(str(tmp_path), 2)
    scan = layer_cache.cached_blobs

    def changed_blobs(images_dir):
        entries = list(scan(images_dir))
        if change == "reuse":
            os.utime(paths[0], (3, 3))
        else:
            os.unlink(paths[0])
        yield from entries

    monkeypatch.setattr(layer_cache, "cached_blobs", changed_blobs)
    image_utils.evict_least_recently_used_images(str(tmp_path), 10)
    assert [os.path.exists(path) for path in paths] == [
        change == "reuse",
        change == "remove",
    ]


@pytest.mark.parametrize("pressure", ["size", "free"])
def test_layer_cache_reclaimed_before_images(tmp_path, monkeypatch, pressure):
    local_tar = tmp_path / "sample.tar"
    _write_sample_tar(local_tar)
    images_dir = str(tmp_path / "images")
    image_dir = pull_and_extract_container_image(str(local_tar), images_dir)
    image_size = image_utils._dir_size_bytes(image_dir)
    paths = _write_cached_layers(images_dir, 2)
    for i, path in enumerate(paths):
        newer = time.time() + i + 10
        os.utime(path, (newer, newer))
    # Under size pressure: room for this image, the one pulled below, and
    # one of the two layers.
    monkeypatch.setenv(
        "RAY_SANDBOX_IMAGE_CACHE_MAX_BYTES",
        str(2 * image_size + 10) if pressure == "size" else "0",
    )
    monkeypatch.setenv(
        "RAY_SANDBOX_IMAGE_CACHE_MIN_FREE_BYTES", "90" if pressure == "free" else "0"
    )
    monkeypatch.setattr(
        image_utils,
        "_free_bytes",
        lambda _: 100 - sum(10 for path in paths if os.path.exists(path)),
    )

    if pressure == "size":
        # A cache hit doesn't grow the cache, so it leaves the size cap to
        # a pull, which checks it again once its own image counts.
        other_tar = tmp_path / "other.tar"
        _write_sample_tar(other_tar)
        pull_and_extract_container_image(str(other_tar), images_dir)
    assert pull_and_extract_container_image(str(local_tar), images_dir) == image_dir
    assert [os.path.exists(path) for path in paths] == [False, True]
    assert _image_file(image_dir, "hello.txt") == b"hello"


def test_extract_tar_layer_reads_a_layer_once(tmp_path):
    """A compressed layer is decompressed in one pass, not read twice."""
    blob = _gz_layer(("a", os.urandom(1 << 20)), ("b", os.urandom(1 << 20)))

    class CountingReader(io.BytesIO):
        bytes_read = 0

        def read(self, size=-1):
            data = super().read(size)
            self.bytes_read += len(data)
            return data

    reader = CountingReader(blob)
    extract_tar_layer(reader, str(tmp_path))
    assert (tmp_path / "b").stat().st_size == 1 << 20
    assert reader.bytes_read <= len(blob)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
