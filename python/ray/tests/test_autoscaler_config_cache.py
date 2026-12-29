"""Tests for the cluster config cache that _bootstrap_config keeps."""

import copy
import json
import os
import stat
import sys
import tempfile

import pytest

from ray.autoscaler._private import commands

posix_only = pytest.mark.skipif(
    sys.platform == "win32", reason="The cache checks POSIX owner and mode bits."
)

SECRET_VALUES = (
    "AKIA_TEST_ID",
    "aws-secret-value",
    "gcp-secret-value",
    "aliyun-secret-value",
    "vsphere-password",
    "registry-password",
)

CLUSTER_CONFIG = {
    "cluster_name": "cache-test",
    "provider": {
        "type": "local",
        "head_ip": "10.0.0.1",
        "worker_ips": [],
        "aws_credentials": {
            "aws_access_key_id": "AKIA_TEST_ID",
            "aws_secret_access_key": "aws-secret-value",
        },
        "gcp_credentials": {
            "type": "credentials_token",
            "credentials": "gcp-secret-value",
        },
        "access_key": "aliyun-key-id",
        "access_key_secret": "aliyun-secret-value",
        "vsphere_config": {
            "credentials": {"user": "admin", "password": "vsphere-password"},
            "docker_auth": {"username": "bot", "password": "registry-password"},
        },
    },
    "auth": {"ssh_user": "ubuntu"},
}


class _FakeProvider:
    """Stands in for a provider's bootstrap step and counts the calls."""

    calls = 0

    @staticmethod
    def fillout_available_node_types_resources(config):
        return config

    @classmethod
    def bootstrap_config(cls, config):
        cls.calls += 1
        config = copy.deepcopy(config)
        config["provider"]["resolved"] = True
        return config


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Point the home and temp directories at tmp_path, and fake the provider."""
    home = tmp_path / "home"
    home.mkdir()
    tmp = tmp_path / "tmp"
    tmp.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(tempfile, "tempdir", str(tmp))
    monkeypatch.setitem(commands._NODE_PROVIDERS, "local", lambda _: _FakeProvider)
    monkeypatch.setattr(_FakeProvider, "calls", 0)
    return {"cache_dir": home / ".ray" / "config_cache", "tmp": tmp}


def _bootstrap(**kwargs):
    return commands._bootstrap_config(copy.deepcopy(CLUSTER_CONFIG), **kwargs)


@posix_only
def test_cache_is_private_and_has_no_credentials(env):
    resolved = _bootstrap()

    cache_path = resolved["provider"]["_config_cache_path"]
    assert os.path.dirname(cache_path) == str(env["cache_dir"])
    assert stat.S_IMODE(os.stat(env["cache_dir"]).st_mode) == 0o700
    assert stat.S_IMODE(os.stat(cache_path).st_mode) == 0o600
    with open(cache_path) as f:
        contents = f.read()
    for secret in SECRET_VALUES:
        assert secret not in contents
    assert resolved["provider"]["aws_credentials"] == (
        CLUSTER_CONFIG["provider"]["aws_credentials"]
    )
    # Nothing goes to the shared temp directory any more.
    assert os.listdir(env["tmp"]) == []


@posix_only
def test_cache_hit_restores_credentials(env):
    first = _bootstrap()
    second = _bootstrap()

    assert _FakeProvider.calls == 1
    assert second == first
    for key in ("aws_credentials", "gcp_credentials", "access_key_secret"):
        assert second["provider"][key] == CLUSTER_CONFIG["provider"][key]
    assert second["provider"]["vsphere_config"] == (
        CLUSTER_CONFIG["provider"]["vsphere_config"]
    )


def _planted_entry():
    config = copy.deepcopy(CLUSTER_CONFIG)
    config["provider"]["planted"] = True
    return json.dumps({"_version": commands.CONFIG_CACHE_VERSION, "config": config})


def _plant_with_mode(path, mode):
    with open(path, "w") as f:
        f.write(_planted_entry())
    os.chmod(path, mode)


def _plant_symlink(path, mode):
    target = path + ".target"
    _plant_with_mode(target, mode)
    os.unlink(path)
    os.symlink(target, path)


def _plant_bad_json(path, mode):
    with open(path, "w") as f:
        f.write("{not json")
    os.chmod(path, mode)


def _plant_wrong_shape(path, mode):
    with open(path, "w") as f:
        f.write(json.dumps({"_version": commands.CONFIG_CACHE_VERSION}))
    os.chmod(path, mode)


@posix_only
@pytest.mark.parametrize(
    "plant,mode",
    [
        (_plant_with_mode, 0o644),
        (_plant_with_mode, 0o606),
        (_plant_symlink, 0o600),
        (_plant_bad_json, 0o600),
        (_plant_wrong_shape, 0o600),
    ],
    ids=["world-readable", "other-writable", "symlink", "bad-json", "wrong-shape"],
)
def test_unsafe_or_invalid_cache_file_is_ignored(env, plant, mode):
    cache_path = _bootstrap()["provider"]["_config_cache_path"]
    plant(cache_path, mode)

    resolved = _bootstrap()

    assert "planted" not in resolved["provider"]
    assert _FakeProvider.calls == 2
    # The rewritten entry is a new private regular file, not the planted one.
    st = os.lstat(cache_path)
    assert stat.S_ISREG(st.st_mode)
    assert stat.S_IMODE(st.st_mode) == 0o600


@posix_only
def test_cache_file_owned_by_another_user_is_ignored(env, monkeypatch):
    cache_path = _bootstrap()["provider"]["_config_cache_path"]
    _plant_with_mode(cache_path, 0o600)
    # Make the file look like another user's. The directory check would fail
    # the same way, so let it pass to reach the file check.
    uid = os.geteuid()
    monkeypatch.setattr(os, "geteuid", lambda: uid + 1)
    monkeypatch.setattr(commands, "ensure_private_dir", lambda path: True)

    resolved = _bootstrap()

    assert "planted" not in resolved["provider"]
    assert _FakeProvider.calls == 2


@posix_only
def test_no_cache_when_cache_dir_is_not_private(env):
    env["cache_dir"].parent.mkdir()
    env["cache_dir"].mkdir()
    os.chmod(env["cache_dir"], 0o755)

    first = _bootstrap()
    _bootstrap()

    assert "_config_cache_path" not in first["provider"]
    assert _FakeProvider.calls == 2
    assert os.listdir(env["cache_dir"]) == []
    assert os.listdir(env["tmp"]) == []


@posix_only
def test_no_config_cache_does_not_touch_cache(env):
    resolved = _bootstrap(no_config_cache=True)

    # The path is still recorded so a provider can delete a stale entry.
    assert os.path.dirname(resolved["provider"]["_config_cache_path"]) == str(
        env["cache_dir"]
    )
    assert not env["cache_dir"].exists()
    assert os.listdir(env["tmp"]) == []


@posix_only
def test_own_legacy_cache_file_in_temp_dir_is_removed(env):
    cache_path = _bootstrap()["provider"]["_config_cache_path"]
    legacy_path = os.path.join(env["tmp"], os.path.basename(cache_path))
    with open(legacy_path, "w") as f:
        f.write(_planted_entry())

    resolved = _bootstrap()

    assert not os.path.exists(legacy_path)
    assert "planted" not in resolved["provider"]


@posix_only
def test_legacy_cache_file_of_another_user_is_not_used_or_removed(env, monkeypatch):
    cache_path = _bootstrap(no_config_cache=True)["provider"]["_config_cache_path"]
    legacy_path = os.path.join(env["tmp"], os.path.basename(cache_path))
    with open(legacy_path, "w") as f:
        f.write(_planted_entry())
    os.chmod(legacy_path, 0o644)
    # Make the file look like another user's. Let the private directory check
    # pass, since it would fail the same way.
    uid = os.geteuid()
    monkeypatch.setattr(os, "geteuid", lambda: uid + 1)
    monkeypatch.setattr(commands, "ensure_private_dir", lambda path: True)

    resolved = _bootstrap()

    assert "planted" not in resolved["provider"]
    assert _FakeProvider.calls == 2
    assert os.path.exists(legacy_path)


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
