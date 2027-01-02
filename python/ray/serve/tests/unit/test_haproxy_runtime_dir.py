"""Unit tests for the HAProxy runtime directory, file writes and process environment."""

import os
import stat
from unittest.mock import patch

import pytest

from ray.serve._private.haproxy import (
    _haproxy_env,
    _private_opener,
    _resolve_runtime_path,
    _write_if_changed,
    ensure_private_dir,
    ensure_private_file,
)

REFUSED = "Refusing to use"


def _mode(path) -> int:
    return stat.S_IMODE(os.stat(path).st_mode)


def _lstat_with_owner(owned_path, uid):
    """An `os.lstat` that reports `owned_path` as owned by `uid`."""
    real_lstat = os.lstat

    def fake_lstat(path, *args, **kwargs):
        st = real_lstat(path, *args, **kwargs)
        if os.fspath(path) != os.fspath(owned_path):
            return st
        fields = list(st)
        fields[stat.ST_UID] = uid
        return os.stat_result(fields)

    return fake_lstat


def test_creates_owner_only_directories(tmp_path):
    runtime_dir = tmp_path / "haproxy-serve" / "node"

    ensure_private_dir(str(runtime_dir))

    assert _mode(runtime_dir) == 0o700
    assert _mode(runtime_dir.parent) == 0o700


def test_accepts_existing_directory_under_sticky_parent(tmp_path):
    tmp_path.chmod(0o1777)
    runtime_dir = tmp_path / "node"
    runtime_dir.mkdir(0o755)

    ensure_private_dir(str(runtime_dir))
    # Idempotent: an actor restart reuses the same directory.
    ensure_private_dir(str(runtime_dir))


def test_creates_owner_only_directories_under_umask_002(tmp_path):
    """Every missing level is 0700, so a deep custom path passes its own check."""
    runtime_dir = tmp_path / "a" / "b" / "c" / "node"
    old_umask = os.umask(0o002)
    try:
        ensure_private_dir(str(runtime_dir))
    finally:
        os.umask(old_umask)

    for directory in (runtime_dir, *list(runtime_dir.parents)[:3]):
        assert _mode(directory) == 0o700


def test_resolves_relative_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    ensure_private_dir("node")

    assert _mode(tmp_path / "node") == 0o700


@pytest.mark.parametrize("mode", [0o775, 0o757, 0o1777])
def test_rejects_directory_writable_by_others(tmp_path, mode):
    runtime_dir = tmp_path / "node"
    runtime_dir.mkdir()
    runtime_dir.chmod(mode)

    with pytest.raises(PermissionError, match=REFUSED):
        ensure_private_dir(str(runtime_dir))


def test_rejects_ancestor_writable_by_others(tmp_path):
    """A pre-created, world-writable parent lets its creator swap our directory."""
    base = tmp_path / "haproxy-serve"
    base.mkdir()
    base.chmod(0o777)

    with pytest.raises(PermissionError, match=REFUSED):
        ensure_private_dir(str(base / "a" / "node"))


def test_rejects_directory_owned_by_another_user(tmp_path):
    runtime_dir = tmp_path / "node"
    runtime_dir.mkdir(0o700)

    with patch("os.lstat", _lstat_with_owner(runtime_dir, os.geteuid() + 1)):
        with pytest.raises(PermissionError, match=REFUSED):
            ensure_private_dir(str(runtime_dir))


def test_rejects_ancestor_owned_by_another_user(tmp_path):
    """A sticky or read-only ancestor is still unsafe if another user owns it."""
    base = tmp_path / "haproxy-serve"
    base.mkdir(0o700)

    with patch("os.lstat", _lstat_with_owner(base, os.geteuid() + 1)):
        with pytest.raises(PermissionError, match=REFUSED):
            ensure_private_dir(str(base / "node"))


def test_rejects_root_owned_runtime_dir(tmp_path):
    """Root's directories are trusted only above the runtime directory."""
    if os.geteuid() == 0:
        pytest.skip("root owns the runtime directory legitimately")
    runtime_dir = tmp_path / "node"
    runtime_dir.mkdir(0o700)

    with patch("os.lstat", _lstat_with_owner(runtime_dir, 0)):
        with pytest.raises(PermissionError, match=REFUSED):
            ensure_private_dir(str(runtime_dir))


@pytest.mark.parametrize("symlinked", ["runtime_dir", "parent"])
def test_rejects_symlink(tmp_path, symlinked):
    """Even a symlink to a safe directory: its owner can repoint it later."""
    target = tmp_path / "elsewhere"
    (target / "node").mkdir(0o700, parents=True)
    target.chmod(0o700)
    if symlinked == "runtime_dir":
        runtime_dir = tmp_path / "node"
        runtime_dir.symlink_to(target / "node")
    else:
        (tmp_path / "haproxy-serve").symlink_to(target)
        runtime_dir = tmp_path / "haproxy-serve" / "node"

    with pytest.raises(PermissionError, match=REFUSED):
        ensure_private_dir(str(runtime_dir))


def test_tolerates_concurrent_creation(tmp_path):
    """Two managers starting together both see the shared base as missing."""
    runtime_dir = tmp_path / "haproxy-serve" / "node"
    real_mkdir = os.mkdir

    def mkdir_after_other_manager(path, mode=0o777):
        real_mkdir(path, mode)
        raise FileExistsError(path)

    with patch("os.mkdir", mkdir_after_other_manager):
        ensure_private_dir(str(runtime_dir))

    assert _mode(runtime_dir) == 0o700


def test_ignores_unrelated_files_in_directory(tmp_path):
    runtime_dir = tmp_path / "node"
    runtime_dir.mkdir(0o700)
    notes = runtime_dir / "notes.txt"
    notes.write_text("not HAProxy's")
    notes.chmod(0o666)

    ensure_private_dir(str(runtime_dir))


@pytest.mark.parametrize(
    "mode, accepted", [(0o600, True), (0o644, True), (0o664, False)]
)
def test_private_file_mode(tmp_path, mode, accepted):
    existing = tmp_path / "haproxy.cfg"
    existing.write_text("global\n")
    existing.chmod(mode)

    if accepted:
        ensure_private_file(str(existing))
    else:
        with pytest.raises(PermissionError, match=REFUSED):
            ensure_private_file(str(existing))


def test_private_file_may_be_missing(tmp_path):
    ensure_private_file(str(tmp_path / "haproxy.cfg"))


def test_private_file_rejects_another_owner(tmp_path):
    planted = tmp_path / "router.lua"
    planted.write_text("-- planted")
    planted.chmod(0o644)

    with patch("os.lstat", _lstat_with_owner(planted, os.geteuid() + 1)):
        with pytest.raises(PermissionError, match=REFUSED):
            ensure_private_file(str(planted))


@pytest.mark.parametrize("kind", ["symlink", "directory"])
def test_private_file_rejects_other_file_types(tmp_path, kind):
    path = tmp_path / "haproxy.cfg"
    if kind == "symlink":
        target = tmp_path / "target"
        target.write_text("global\n")
        path.symlink_to(target)
    else:
        path.mkdir()

    with pytest.raises(PermissionError, match=REFUSED):
        ensure_private_file(str(path))


def test_resolve_runtime_path_resolves_only_above_the_directory(tmp_path):
    real = tmp_path / "real"
    (real / "node").mkdir(parents=True)
    (tmp_path / "link").symlink_to(real)
    (real / "node-link").symlink_to(real / "node")

    assert _resolve_runtime_path(str(tmp_path / "link" / "node" / "haproxy.cfg")) == (
        str(real / "node" / "haproxy.cfg")
    )
    # The runtime directory itself stays a symlink, for ensure_private_dir to refuse.
    assert _resolve_runtime_path(str(tmp_path / "link" / "node-link" / "a.sock")) == (
        str(real / "node-link" / "a.sock")
    )


def test_private_opener_creates_owner_only_file(tmp_path):
    path = tmp_path / "haproxy.cfg"

    with open(path, "w", opener=_private_opener) as f:
        f.write("global\n")

    assert _mode(path) == 0o600
    assert path.read_text() == "global\n"


def test_writes_do_not_follow_planted_symlink(tmp_path):
    victim = tmp_path / "victim"
    victim.write_text("keep me")
    planted = tmp_path / "router.lua"
    planted.symlink_to(victim)

    with pytest.raises(OSError):
        open(planted, "w", opener=_private_opener)
    with pytest.raises(OSError):
        _write_if_changed(str(planted), "new content")
    # Not even to read: matching content must not make HAProxy load the link.
    with pytest.raises(OSError):
        _write_if_changed(str(planted), "keep me")

    assert victim.read_text() == "keep me"


def test_haproxy_env_drops_secrets(monkeypatch):
    monkeypatch.setenv("PATH", "/usr/bin")
    monkeypatch.setenv("RAY_AUTH_TOKEN", "secret")
    monkeypatch.setenv("HF_TOKEN", "secret")

    assert _haproxy_env() == {
        k: v for k, v in os.environ.items() if k in ("PATH", "LD_LIBRARY_PATH", "TZ")
    }
    assert "RAY_AUTH_TOKEN" not in _haproxy_env()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-s", __file__]))
