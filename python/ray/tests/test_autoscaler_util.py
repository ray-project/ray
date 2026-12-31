import os
import stat
import sys

import pytest

from ray.autoscaler._private.util import (
    ensure_private_dir,
    prepare_config,
    with_envs,
    with_head_node_ip,
)

posix_only = pytest.mark.skipif(
    sys.platform == "win32", reason="ensure_private_dir is POSIX only."
)


@posix_only
def test_ensure_private_dir_creates_0700_dir(tmp_path):
    path = str(tmp_path / "private")

    assert ensure_private_dir(path)

    st = os.lstat(path)
    assert stat.S_ISDIR(st.st_mode)
    assert stat.S_IMODE(st.st_mode) == 0o700
    assert ensure_private_dir(path)


def _make_dir_with_mode(path, mode):
    os.mkdir(path)
    os.chmod(path, mode)


def _make_symlink_to_private_dir(path, mode):
    os.mkdir(path + "_target", mode)
    os.symlink(path + "_target", path)


def _make_file(path, mode):
    with open(path, "w"):
        pass
    os.chmod(path, mode)


@posix_only
@pytest.mark.parametrize(
    "make_path,mode",
    [
        (_make_dir_with_mode, 0o777),
        (_make_dir_with_mode, 0o750),
        (_make_dir_with_mode, 0o701),
        (_make_symlink_to_private_dir, 0o700),
        (_make_file, 0o600),
    ],
)
def test_ensure_private_dir_rejects_unsafe_path(tmp_path, make_path, mode):
    path = str(tmp_path / "private")
    make_path(path, mode)

    assert not ensure_private_dir(path)


@posix_only
def test_ensure_private_dir_rejects_other_owner(tmp_path, monkeypatch):
    path = str(tmp_path / "private")
    os.mkdir(path, 0o700)
    uid = os.geteuid()
    monkeypatch.setattr(os, "geteuid", lambda: uid + 1)

    assert not ensure_private_dir(path)


@posix_only
def test_ensure_private_dir_raises_when_parent_missing(tmp_path):
    with pytest.raises(FileNotFoundError):
        ensure_private_dir(str(tmp_path / "missing" / "private"))


@pytest.mark.parametrize(
    "mount_config",
    [{"auth_mode": "disabled", "file_mounts": {"/home/ray/path": "."}}, {}],
)
def test_prepare_config_rejects_colon_in_docker_cluster_name(mount_config):
    config = {
        "provider": {"type": "aws"},
        "cluster_name": "default:with_colon",
        "docker": {"container_name": "ray", "image": "rayproject/ray"},
        **mount_config,
    }

    with pytest.raises(ValueError, match="`cluster_name` cannot contain ':'"):
        prepare_config(config)


def test_prepare_config_accepts_colon_without_docker_bind_mounts():
    config = {
        "provider": {"type": "aws"},
        "cluster_name": "default:with_colon",
        "auth_mode": "disabled",
        "docker": {"container_name": "ray", "image": "rayproject/ray"},
    }

    assert prepare_config(config)["cluster_name"] == "default:with_colon"

    config["docker"] = {}
    config["file_mounts"] = {"/home/ray/path": "."}
    assert prepare_config(config)["cluster_name"] == "default:with_colon"


def test_with_envs():
    assert with_envs(
        ["echo $RAY_HEAD_IP", "ray start"], {"RAY_HEAD_IP": "127.0.0.0"}
    ) == [
        "export RAY_HEAD_IP=127.0.0.0; echo $RAY_HEAD_IP",
        "export RAY_HEAD_IP=127.0.0.0; ray start",
    ]

    assert with_head_node_ip(["echo $RAY_HEAD_IP"], "127.0.0.0") == [
        "export RAY_HEAD_IP=127.0.0.0; echo $RAY_HEAD_IP"
    ]

    assert (
        "export RAY_HEAD_IP=456"
        in with_envs(
            ["echo $RAY_CLOUD_ID"], {"RAY_CLOUD_ID": "123", "RAY_HEAD_IP": "456"}
        )[0]
    )
    assert (
        "export RAY_CLOUD_ID=123"
        in with_envs(
            ["echo $RAY_CLOUD_ID"], {"RAY_CLOUD_ID": "123", "RAY_HEAD_IP": "456"}
        )[0]
    )


def test_node_tracker_lru_eviction():
    from unittest import mock

    from ray.autoscaler._private import constants
    from ray.autoscaler._private.node_tracker import NodeTracker

    tracker = NodeTracker()
    with mock.patch.object(constants, "AUTOSCALER_MAX_NODES_TRACKED", 2):
        tracker.track("node-1", "10.0.0.1", "worker")
        tracker.track("node-2", "10.0.0.2", "worker")
        tracker.track("node-3", "10.0.0.3", "worker")

    assert "node-1" not in tracker.node_mapping
    assert tracker.node_mapping == {
        "node-2": ("10.0.0.2", "worker"),
        "node-3": ("10.0.0.3", "worker"),
    }
    assert tracker.lru_order == ["node-2", "node-3"]
    assert tracker.get_all_failed_node_info({"node-2", "node-3"}) == []
    assert tracker.get_all_failed_node_info({"node-2"}) == [("10.0.0.3", "worker")]

    tracker.untrack("node-3")
    assert tracker.node_mapping == {"node-2": ("10.0.0.2", "worker")}
    assert tracker.lru_order == ["node-2"]


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
