import contextlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import pytest

import ray.experimental.sandbox as sandbox_api
from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.backend.checkpoint_utils import copy_fs_tree
from ray.experimental.sandbox.backend.gvisor import (
    GVisorSandboxBackend,
    _RestoreImage,
)
from ray.experimental.sandbox.config import SandboxConfig
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxTimeoutError,
)
from ray.experimental.sandbox.runtime import SandboxRuntime
from ray.util.annotations import RayDeprecationWarning
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy


class TestCheckpointRestore(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.image_manager = MagicMock()
        self.image_manager.images_dir = os.path.join(self.temp_dir, "images")
        self.image_manager.pull_image.return_value = os.path.join(
            self.temp_dir, "images", "busybox_latest"
        )
        self.image_manager.prepare_oci_bundle.side_effect = self._write_bundle
        self.backend = GVisorSandboxBackend(
            image_manager=self.image_manager,
        )
        # No reclaim passes over the node's real bundles, and no host cgroups.
        self.backend._maybe_reclaim_unowned_bundles = lambda: None
        cgroups = patch.object(
            GVisorSandboxBackend, "_cgroup_manager_for", return_value=None
        )
        cgroups.start()
        self.addCleanup(cgroups.stop)

    def tearDown(self):
        for sandbox_id in list(self.backend._sandbox_metadata):
            owner_file = self.backend._sandbox_metadata[sandbox_id].get("owner_file")
            if owner_file is not None:
                owner_file.close()
                shutil.rmtree(
                    self.backend._sandbox_metadata[sandbox_id]["root_dir"],
                    ignore_errors=True,
                )
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    @staticmethod
    def _write_bundle(root_dir, **kwargs):
        """Write a bundle's config.json, as prepare_oci_bundle does, with a
        spec that boots straight from the image."""
        path = os.path.join(root_dir, "config.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"root": {"path": "rootfs", "readonly": False}}, f)
        return path

    @staticmethod
    def _running_proc():
        proc = MagicMock()
        proc.poll.return_value = None
        proc.pid = 12345
        return proc

    def _launches(self, proc=None):
        """Return a subprocess.Popen side effect that returns ``proc``, or a
        new running process for each launch.

        It first writes the pid file named by the launch command, as
        ``runsc run`` and ``runsc restore`` do once the container exists, so
        the start loop goes on to ask ``runsc state``.
        """

        def launch(argv, *_, **__):
            launched = proc if proc is not None else self._running_proc()
            cmd = argv if isinstance(argv, str) else " ".join(argv)
            match = re.search(r"--pid-file\s+'?([^\s']+)", cmd)
            if match:
                with open(match.group(1), "w") as f:
                    f.write(str(launched.pid))
            return launched

        return launch

    @staticmethod
    def _run_command(config, root_dir, sandbox_id, **_):
        """Stand in for _build_run_command with a command that names the
        sandbox's pid file."""
        return ["true", "--pid-file", os.path.join(root_dir, "sandbox.pid")]

    def _fake_runsc(self, state: str = "running", checkpoint_returncode: int = 0):
        """Patch runsc and its launch processes for one test.

        Every runsc command succeeds except ``checkpoint`` when
        ``checkpoint_returncode`` is set, ``runsc state`` reports ``state``,
        and launch processes keep running.

        Args:
            state: The status that ``runsc state`` reports.
            checkpoint_returncode: The exit code of ``runsc checkpoint``.

        Returns:
            The ExitStack holding the patches, and the subprocess.run and
            subprocess.Popen mocks.
        """

        def fake_run(args, *_, **__):
            if isinstance(args, list) and "state" in args:
                return MagicMock(
                    returncode=0, stdout=json.dumps({"status": state}), stderr=""
                )
            if isinstance(args, list) and "checkpoint" in args:
                return MagicMock(
                    returncode=checkpoint_returncode,
                    stdout="",
                    stderr="runsc crashed" if checkpoint_returncode else "",
                )
            return MagicMock(returncode=0, stdout="", stderr="")

        stack = contextlib.ExitStack()
        mock_run = stack.enter_context(patch("subprocess.run", side_effect=fake_run))
        mock_popen = stack.enter_context(
            patch("subprocess.Popen", side_effect=self._launches())
        )
        stack.enter_context(patch("time.sleep"))
        stack.enter_context(patch("shutil.which", return_value="/usr/bin/runsc"))
        return stack, mock_run, mock_popen

    @staticmethod
    def _runsc_calls(mock_run, subcommand):
        return [
            call[0][0]
            for call in mock_run.call_args_list
            if call[0] and isinstance(call[0][0], list) and subcommand in call[0][0]
        ]

    @staticmethod
    def _launch_commands(mock_popen):
        return [" ".join(call[0][0]) for call in mock_popen.call_args_list]

    def _create_mock_sandbox(self, rootless: bool = False, network: str = "none"):
        config = SandboxConfig(
            image="busybox:latest",
            rootless=rootless,
            network=network,
            workdir="/workspace",
        )
        sandbox_id = "ray-sandbox-test-123"
        root_dir = os.path.join(self.temp_dir, "instances", sandbox_id)
        os.makedirs(os.path.join(root_dir, "bundle"), exist_ok=True)
        os.makedirs(os.path.join(root_dir, "rootfs"), exist_ok=True)
        with open(os.path.join(root_dir, "config.json"), "w") as f:
            f.write("{}")

        self.backend._sandbox_metadata[sandbox_id] = {
            "config": config,
            "root_dir": root_dir,
            "cwd": "/workspace",
            "proc": self._running_proc(),
            "status": SandboxStatus.RUNNING,
            "paused": False,
        }
        return sandbox_id, root_dir

    def test_checkpoint_rootless_disallowed(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=True)
        with pytest.raises(
            SandboxError, match="does not support checkpoint/restore in rootless mode"
        ):
            self.backend.checkpoint_sandbox(sandbox_id)

    def test_checkpoint_bundle_creation(self):
        sandbox_id, root_dir = self._create_mock_sandbox(rootless=False)
        old_proc = self.backend._sandbox_metadata[sandbox_id]["proc"]

        # Write a dummy file to the upper rootfs
        with open(os.path.join(root_dir, "rootfs", "file_in_overlay.txt"), "w") as f:
            f.write("test overlay content")

        dest_checkpoint_dir = os.path.join(self.temp_dir, "my_checkpoint")

        stack, mock_run, mock_popen = self._fake_runsc()
        with stack:
            result = self.backend.checkpoint_sandbox(
                sandbox_id,
                checkpoint_path=dest_checkpoint_dir,
                leave_running=True,
            )

        checkpoint_path = result["checkpoint_path"]
        assert checkpoint_path == dest_checkpoint_dir
        assert os.path.isdir(checkpoint_path)
        assert os.path.isfile(os.path.join(checkpoint_path, "manifest.json"))
        assert os.path.isfile(os.path.join(checkpoint_path, "config.json"))
        assert os.path.isdir(os.path.join(checkpoint_path, "state"))
        assert os.path.isdir(os.path.join(checkpoint_path, "fs"))

        # Check manifest contents
        with open(os.path.join(checkpoint_path, "manifest.json")) as f:
            manifest = json.load(f)
        assert manifest["version"] == "1.0"
        assert manifest["image"] == "busybox:latest"
        assert manifest["sandbox_id"] == sandbox_id
        assert manifest["compression"] == "none"
        # Neither the removed option nor a host workdir is recorded.
        assert "readonly" not in manifest["config"]
        assert "workdir" not in manifest
        assert manifest["config"]["workdir"] == "/workspace"

        # Check that the upper layer was copied. The workdir is part of it.
        assert os.path.isfile(
            os.path.join(checkpoint_path, "fs", "rootfs", "file_in_overlay.txt")
        )
        assert os.listdir(os.path.join(checkpoint_path, "fs")) == ["rootfs"]

        # runsc checkpoint stops the sandbox: --leave-running would restore it
        # under a container that the exiting launch process deletes.
        checkpoint_calls = self._runsc_calls(mock_run, "checkpoint")
        assert len(checkpoint_calls) == 1
        cmd = checkpoint_calls[0]
        assert "--leave-running" not in cmd
        assert "--compression=none" in cmd
        assert "--exclude-committed-zero-pages" in cmd
        assert any(arg.startswith("--image-path=") for arg in cmd)
        assert not self._runsc_calls(mock_run, "pause")
        assert not self._runsc_calls(mock_run, "resume")

        # leave_running=True restores the sandbox in place from the new image,
        # under a new launch process, keeping its ID and bundle.
        old_proc.wait.assert_called()
        launches = self._launch_commands(mock_popen)
        assert len(launches) == 1
        assert (
            f" restore --pid-file {root_dir}/sandbox.pid --bundle {root_dir}"
            in launches[0]
        )
        assert os.path.join(checkpoint_path, "state") in launches[0]
        assert "--background" in launches[0]
        assert launches[0].endswith(sandbox_id)
        meta = self.backend._sandbox_metadata[sandbox_id]
        assert meta["proc"] is not old_proc
        assert meta["status"] == SandboxStatus.RUNNING
        assert self.backend.get_status(sandbox_id) == SandboxStatus.RUNNING

    def test_restore_validation_errors(self):
        # Non-existent checkpoint path
        with pytest.raises(SandboxError, match="Checkpoint path does not exist"):
            self.backend.restore_sandbox("/nonexistent/checkpoint/path")

        # Missing manifest.json
        invalid_ckpt = os.path.join(self.temp_dir, "invalid_ckpt")
        os.makedirs(invalid_ckpt, exist_ok=True)
        with pytest.raises(SandboxError, match="Missing manifest.json"):
            self.backend.restore_sandbox(invalid_ckpt)

        # Missing state dir
        with open(os.path.join(invalid_ckpt, "manifest.json"), "w") as f:
            json.dump({"version": "1.0", "image": "busybox:latest"}, f)
        with pytest.raises(SandboxError, match="Missing state directory"):
            self.backend.restore_sandbox(invalid_ckpt)

    def test_build_restore_command(self):
        config_none = SandboxConfig(
            image="busybox:latest", network="none", rootless=False
        )
        cmd = self.backend._build_run_command(
            config_none,
            "/path/to/bundle",
            "sb-test",
            _RestoreImage("/path/to/state", background=True, direct=False),
        )
        assert cmd[:2] == ["sh", "-c"]
        assert "restore" in cmd
        assert "run" not in cmd
        assert "--background" in cmd
        assert "--direct" not in cmd
        assert "--bundle" in cmd
        assert "/path/to/bundle" in cmd
        assert "--image-path" in cmd
        assert "/path/to/state" in cmd
        # The start loop waits for this file before asking `runsc state`.
        assert cmd[cmd.index("--pid-file") + 1] == "/path/to/bundle/sandbox.pid"
        assert cmd[-1] == "sb-test"

        # Public network: the same namespace, egress and interrupt wrapping as
        # a created sandbox.
        config_public = SandboxConfig(
            image="busybox:latest", network="public", rootless=False
        )
        restore = _RestoreImage("/path/to/state", background=False, direct=True)
        cmd_public = self.backend._build_run_command(
            config_public, "/path/to/bundle", "sb-test-net", restore
        )
        run_public = self.backend._build_run_command(
            config_public, "/path/to/bundle", "sb-test-net"
        )
        assert cmd_public[:2] == ["bash", "-c"]
        script = cmd_public[2]
        assert "unshare --user" in script
        assert "slirp4netns" in script
        assert "restore" in script
        assert "--direct" in script
        assert "--background" not in script
        assert "--gofer-network-namespace=new" in script
        assert "nft -f" in script
        assert script.startswith("trap '' INT QUIT; ")
        assert (
            script.replace(
                "restore --pid-file /path/to/bundle/sandbox.pid --bundle "
                "/path/to/bundle --image-path /path/to/state --direct",
                "run --pid-file /path/to/bundle/sandbox.pid --bundle /path/to/bundle",
            )
            == run_public[2]
        )

    def test_lifecycle_commands_run_runsc_with_gomaxprocs(self):
        """runsc pause, resume and checkpoint, and the restore that follows a
        checkpoint, run with runsc_env()'s GOMAXPROCS like every runsc call."""
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        stack, mock_run, mock_popen = self._fake_runsc()
        with stack, patch.dict(os.environ):
            os.environ.pop("GOMAXPROCS", None)
            self.backend.pause_sandbox(sandbox_id)
            self.backend.resume_sandbox(sandbox_id)
            self.backend.checkpoint_sandbox(
                sandbox_id, checkpoint_path=os.path.join(self.temp_dir, "ckpt")
            )

        calls = {
            subcommand: [
                call
                for call in mock_run.call_args_list
                if call[0] and subcommand in call[0][0]
            ]
            for subcommand in ("pause", "resume", "checkpoint")
        }
        (restore,) = mock_popen.call_args_list
        for call in [*calls["pause"], *calls["resume"], *calls["checkpoint"], restore]:
            assert call.kwargs["env"]["GOMAXPROCS"] == "2"
        assert all(calls.values())

    def test_checkpoint_already_paused_sandbox_remains_paused(self):
        sandbox_id, root_dir = self._create_mock_sandbox(rootless=False)
        self.backend._sandbox_metadata[sandbox_id]["status"] = SandboxStatus.PAUSED
        dest_checkpoint_dir = os.path.join(self.temp_dir, "paused_checkpoint")

        stack, mock_run, mock_popen = self._fake_runsc()
        with stack:
            result = self.backend.checkpoint_sandbox(
                sandbox_id,
                checkpoint_path=dest_checkpoint_dir,
                leave_running=True,
            )

        assert os.path.isdir(result["checkpoint_path"])
        # Restored in place, then paused again, as it was before.
        assert len(self._launch_commands(mock_popen)) == 1
        assert len(self._runsc_calls(mock_run, "pause")) == 1
        assert not self._runsc_calls(mock_run, "resume")
        assert (
            self.backend._sandbox_metadata[sandbox_id]["status"] == SandboxStatus.PAUSED
        )

    def test_restore_in_place_waits_for_a_new_pid_file(self):
        """A sandbox restored in place loses its old launch's pid file first,
        so the start loop waits for the restore to write a new one before it
        asks `runsc state`."""
        sandbox_id, root_dir = self._create_mock_sandbox()
        pid_file = os.path.join(root_dir, "sandbox.pid")
        with open(pid_file, "w") as f:
            f.write("12345")  # Written by the launch that the checkpoint stops.
        stale_at_launch = []
        launch = self._launches()

        def popen(argv, *args, **kwargs):
            stale_at_launch.append(os.path.exists(pid_file))
            return launch(argv, *args, **kwargs)

        stack, _, _ = self._fake_runsc()
        with stack, patch("subprocess.Popen", side_effect=popen):
            self.backend.checkpoint_sandbox(
                sandbox_id,
                checkpoint_path=os.path.join(self.temp_dir, "pid_checkpoint"),
                leave_running=True,
            )
        assert stale_at_launch == [False]
        assert os.path.exists(pid_file)

    def test_checkpoint_restores_an_overlayfs_sandbox_in_its_overlay(self):
        """leave_running=True restores an overlayfs sandbox inside its kernel
        overlay."""
        sandbox_id, _ = self._create_mock_sandbox()
        rootfs_overlay = MagicMock()
        self.backend._sandbox_metadata[sandbox_id]["rootfs_overlay"] = rootfs_overlay

        stack, _, _ = self._fake_runsc()
        with (
            stack,
            patch.object(
                self.backend, "_build_run_command", side_effect=self._run_command
            ) as build,
        ):
            self.backend.checkpoint_sandbox(
                sandbox_id,
                checkpoint_path=os.path.join(self.temp_dir, "overlay_checkpoint"),
                leave_running=True,
            )

        assert build.call_args.kwargs["restore"] is not None
        assert build.call_args.kwargs["rootfs_overlay"] is rootfs_overlay

    def test_restore_boots_an_overlayfs_sandbox_in_its_overlay(self):
        """A restored sandbox whose spec needs a kernel overlay is restored
        inside one."""
        ckpt_dir = os.path.join(self.temp_dir, "overlay_checkpoint")
        os.makedirs(os.path.join(ckpt_dir, "state"))
        manifest = {
            "config": {
                "image": "busybox:latest",
                "rootless": False,
                "network": "none",
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)
        rootfs_overlay = MagicMock()

        stack, _, _ = self._fake_runsc()
        with (
            stack,
            patch(
                "ray.experimental.sandbox._internal.overlayfs.needs_rootfs_overlay",
                return_value=True,
            ),
            patch.object(
                self.backend, "_prepare_rootfs_overlay", return_value=rootfs_overlay
            ),
            patch.object(
                self.backend, "_build_run_command", side_effect=self._run_command
            ) as build,
        ):
            restored_id = self.backend.restore_sandbox(ckpt_dir)

        assert build.call_args.kwargs["restore"] is not None
        assert build.call_args.kwargs["rootfs_overlay"] is rootfs_overlay
        meta = self.backend._sandbox_metadata[restored_id]
        assert meta["rootfs_overlay"] is rootfs_overlay

    def test_checkpoint_refuses_a_sandbox_with_gpus(self):
        sandbox_id, _ = self._create_mock_sandbox()
        self.backend._sandbox_metadata[sandbox_id]["config"].gpu_ids = ["0"]
        with pytest.raises(SandboxError, match="GPUs"):
            self.backend.checkpoint_sandbox(sandbox_id)

    def test_restore_success(self):
        # Setup mock checkpoint directory
        ckpt_dir = os.path.join(self.temp_dir, "valid_checkpoint")
        state_dir = os.path.join(ckpt_dir, "state")
        fs_upper = os.path.join(ckpt_dir, "fs", "rootfs")
        os.makedirs(state_dir, exist_ok=True)
        os.makedirs(fs_upper, exist_ok=True)

        with open(os.path.join(fs_upper, "saved.txt"), "w") as f:
            f.write("restored upper data")

        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "sandbox_id": "ray-sandbox-src",
            "config": {
                "image": "busybox:latest",
                "cpu": 2.0,
                "memory": "1Gi",
                "env": {"FOO": "BAR"},
                "workdir": "/workspace",
                "rootless": False,
                "network": "none",
                # Checkpoints from before the readonly option was removed
                # record it. A writable sandbox's still restores.
                "readonly": False,
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        # Mock image cache directory with rootfs.erofs
        images_dir = os.path.join(self.temp_dir, "images", "busybox_latest")
        os.makedirs(images_dir, exist_ok=True)
        with open(os.path.join(images_dir, "rootfs.erofs"), "w") as f:
            f.write("mock erofs")

        mock_proc = MagicMock()
        mock_proc.poll.return_value = None
        mock_proc.returncode = 0

        with (
            patch("subprocess.Popen", side_effect=self._launches(mock_proc)),
            patch("subprocess.run") as mock_run,
            patch("time.sleep"),
        ):
            # runsc state query returns running
            mock_run.return_value = MagicMock(
                returncode=0, stdout=json.dumps({"status": "running"})
            )
            restored_id = self.backend.restore_sandbox(ckpt_dir)

            assert restored_id.startswith("ray-sandbox-")
            assert restored_id in self.backend._sandbox_metadata
            meta = self.backend._sandbox_metadata[restored_id]
            assert meta["config"].image == "busybox:latest"
            assert meta["status"] == SandboxStatus.RUNNING

            # Check that restored rootfs received the copied file
            restored_root = meta["root_dir"]
            assert os.path.isfile(os.path.join(restored_root, "rootfs", "saved.txt"))
            with open(os.path.join(restored_root, "rootfs", "saved.txt")) as f:
                assert f.read() == "restored upper data"

    def test_restore_config_overrides(self):
        ckpt_dir = os.path.join(self.temp_dir, "override_checkpoint")
        state_dir = os.path.join(ckpt_dir, "state")
        fs_upper = os.path.join(ckpt_dir, "fs", "rootfs")
        os.makedirs(state_dir, exist_ok=True)
        os.makedirs(fs_upper, exist_ok=True)

        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "sandbox_id": "ray-sandbox-orig",
            "config": {
                "image": "busybox:latest",
                "cpu": 1.0,
                "memory": "512Mi",
                "env": {"ORIG": "VAL"},
                "workdir": "/orig",
                "rootless": False,
                "network": "none",
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        mock_proc = MagicMock()
        mock_proc.poll.return_value = None
        mock_proc.returncode = 0

        with (
            patch("shutil.which", return_value="/usr/bin/mock"),
            patch("subprocess.Popen", side_effect=self._launches(mock_proc)),
            patch("subprocess.run") as mock_run,
            patch("time.sleep"),
        ):
            mock_run.return_value = MagicMock(
                returncode=0, stdout=json.dumps({"status": "running"})
            )
            restored_id = self.backend.restore_sandbox(
                ckpt_dir,
                cpu=4.0,
                memory="2Gi",
            )
            meta = self.backend._sandbox_metadata[restored_id]
            assert meta["config"].cpu == 4.0
            assert meta["config"].memory == "2Gi"
            assert meta["config"].env == {"ORIG": "VAL"}
            assert meta["config"].workdir == "/orig"
            assert meta["config"].network == "none"

    def test_default_checkpoint_path_format(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        stack, _, _ = self._fake_runsc()
        with stack:
            result = self.backend.checkpoint_sandbox(sandbox_id)
        ckpt_path = result["checkpoint_path"]
        assert sandbox_id in ckpt_path
        assert "/checkpoints/" in ckpt_path
        shutil.rmtree(ckpt_path, ignore_errors=True)

    def test_runtime_delegation(self):
        runtime = SandboxRuntime()
        runtime._backend = MagicMock()
        runtime._backend.checkpoint_sandbox.return_value = {
            "checkpoint_path": "/ckpt/dir"
        }
        runtime._backend.restore_sandbox.return_value = "restored-id"

        ckpt = runtime.checkpoint("id-123", checkpoint_path="/custom")
        assert ckpt == "/ckpt/dir"
        runtime._backend.checkpoint_sandbox.assert_called_once_with(
            sandbox_id="id-123",
            checkpoint_path="/custom",
            leave_running=True,
            remote=False,
            timeout_seconds=30.0,
        )

        res = runtime.restore("/ckpt/dir", cpu=4.0)
        assert res == "restored-id"
        runtime._backend.restore_sandbox.assert_called_once()

    def test_checkpoint_copy_failure_preserves_sandbox(self):
        sandbox_id, root_dir = self._create_mock_sandbox(rootless=False)
        stack, _, mock_popen = self._fake_runsc()
        with (
            stack,
            patch(
                "ray.experimental.sandbox.backend.checkpoint_utils.copy_fs_tree",
                side_effect=PermissionError("Permission denied"),
            ),
            patch.object(self.backend, "delete_sandbox") as mock_delete,
        ):
            with pytest.raises(SandboxError, match="Failed to copy rootfs overlay"):
                self.backend.checkpoint_sandbox(sandbox_id, leave_running=False)

        # The checkpoint had stopped the sandbox; it is restored from the staged
        # image, synchronously since the staging directory is then deleted.
        launches = self._launch_commands(mock_popen)
        assert len(launches) == 1
        assert (
            f" restore --pid-file {root_dir}/sandbox.pid --bundle {root_dir}"
            in launches[0]
        )
        assert "--background" not in launches[0]
        meta = self.backend._sandbox_metadata[sandbox_id]
        assert meta["status"] == SandboxStatus.RUNNING
        assert self.backend.get_status(sandbox_id) == SandboxStatus.RUNNING
        mock_delete.assert_not_called()

    def test_checkpoint_leave_running_false_terminates_on_success(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        stack, _, mock_popen = self._fake_runsc()
        with (
            stack,
            patch.object(self.backend, "delete_sandbox") as mock_delete,
        ):
            self.backend.checkpoint_sandbox(sandbox_id, leave_running=False)

            mock_delete.assert_called_once_with(sandbox_id)
        assert not mock_popen.called

    def test_checkpoint_clears_existing_destination(self):
        sandbox_id, root_dir = self._create_mock_sandbox(rootless=False)
        rootfs_dir = os.path.join(root_dir, "rootfs")
        with open(os.path.join(rootfs_dir, "active.txt"), "w") as f:
            f.write("active rootfs")

        ckpt_dir = os.path.join(self.temp_dir, "fixed_path_checkpoint")
        state_dir = os.path.join(ckpt_dir, "state")
        old_rootfs = os.path.join(ckpt_dir, "fs", "rootfs")
        old_workdir = os.path.join(ckpt_dir, "fs", "workdir")
        os.makedirs(state_dir, exist_ok=True)
        os.makedirs(old_rootfs, exist_ok=True)
        os.makedirs(old_workdir, exist_ok=True)

        # An earlier checkpoint at the same path.
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            f.write("{}")
        stale_dump = os.path.join(state_dir, "stale_dump.img")
        stale_rootfs = os.path.join(old_rootfs, "deleted_guest_file.txt")
        stale_workdir = os.path.join(old_workdir, "deleted_script.py")
        with open(stale_dump, "w") as f:
            f.write("stale dump")
        with open(stale_rootfs, "w") as f:
            f.write("deleted in guest")
        with open(stale_workdir, "w") as f:
            f.write("deleted script in guest")

        stack, _, _ = self._fake_runsc()
        with stack:
            self.backend.checkpoint_sandbox(
                sandbox_id, checkpoint_path=ckpt_dir, leave_running=True
            )

        assert not os.path.exists(stale_dump)
        assert not os.path.exists(stale_rootfs)
        assert not os.path.exists(stale_workdir)
        assert os.path.isfile(os.path.join(ckpt_dir, "fs", "rootfs", "active.txt"))
        assert os.path.isfile(os.path.join(ckpt_dir, "manifest.json"))

    def test_checkpoint_to_existing_file_raises(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        file_path = os.path.join(self.temp_dir, "file_as_ckpt_path")
        with open(file_path, "w") as f:
            f.write("not a directory")

        with pytest.raises(SandboxError, match="exists and is a file"):
            self.backend.checkpoint_sandbox(sandbox_id, checkpoint_path=file_path)

    def test_checkpoint_restricts_bundle_permissions(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        ckpt_dir = os.path.join(self.temp_dir, "perm_checkpoint")

        stack, mock_run, _ = self._fake_runsc()
        with (
            stack,
            patch("os.geteuid", return_value=1000),
            patch("shutil.which", return_value="/usr/bin/sudo"),
        ):
            self.backend.checkpoint_sandbox(
                sandbox_id, checkpoint_path=ckpt_dir, leave_running=True
            )

            chmod_calls = [
                call[0][0]
                for call in mock_run.call_args_list
                if len(call[0]) > 0
                and isinstance(call[0][0], list)
                and "chmod" in call[0][0]
            ]
            assert len(chmod_calls) >= 1
            for cmd in chmod_calls:
                assert "sudo" in cmd
                # Non-interactive: a worker can't answer a password prompt.
                assert cmd[:2] == ["sudo", "-n"]
                assert "chmod" in cmd
                assert "go+rX" not in " ".join(cmd)
            # Ownership changes skip fs/, so guest files keep their owners.
            for cmd in self._runsc_calls(mock_run, "chown"):
                assert not any(arg.endswith("/fs") or "/fs/" in arg for arg in cmd)
                if "-R" in cmd:
                    assert cmd[-1].endswith("/state")

    def test_checkpoint_failure_preserves_previously_valid_bundle(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        ckpt_dir = os.path.join(self.temp_dir, "prev_valid_checkpoint")
        state_dir = os.path.join(ckpt_dir, "state")
        fs_dir = os.path.join(ckpt_dir, "fs", "rootfs")
        os.makedirs(state_dir, exist_ok=True)
        os.makedirs(fs_dir, exist_ok=True)

        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            f.write('{"version": "1.0", "valid": true}')
        with open(os.path.join(ckpt_dir, "config.json"), "w") as f:
            f.write('{"valid": true}')
        with open(os.path.join(state_dir, "valid.img"), "w") as f:
            f.write("valid dump")
        with open(os.path.join(fs_dir, "valid.txt"), "w") as f:
            f.write("valid overlay")

        stack, _, mock_popen = self._fake_runsc(checkpoint_returncode=1)
        with stack:
            with pytest.raises(SandboxError, match="Failed to checkpoint sandbox"):
                self.backend.checkpoint_sandbox(sandbox_id, checkpoint_path=ckpt_dir)
        # A failed runsc checkpoint leaves the sandbox running: nothing to restore.
        assert not mock_popen.called
        assert self.backend.get_status(sandbox_id) == SandboxStatus.RUNNING

        assert os.path.isfile(os.path.join(ckpt_dir, "manifest.json"))
        with open(os.path.join(ckpt_dir, "manifest.json")) as f:
            assert "valid" in f.read()
        assert os.path.isfile(os.path.join(ckpt_dir, "config.json"))
        assert os.path.isfile(os.path.join(state_dir, "valid.img"))
        assert os.path.isfile(os.path.join(fs_dir, "valid.txt"))

        parent = os.path.dirname(ckpt_dir)
        staging_dirs = [
            d for d in os.listdir(parent) if d.startswith("prev_valid_checkpoint.tmp.")
        ]
        assert len(staging_dirs) == 0

    def test_checkpoint_swap_failure_preserves_backup(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        ckpt_dir = os.path.join(self.temp_dir, "swap_fail_checkpoint")
        os.makedirs(ckpt_dir, exist_ok=True)
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            f.write('{"version": "1.0", "original": true}')

        real_replace = os.replace
        call_count = 0

        def failing_replace(src, dst):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return real_replace(src, dst)
            raise OSError("simulated disk/filesystem error")

        stack, _, mock_popen = self._fake_runsc()
        with (
            stack,
            patch("os.replace", side_effect=failing_replace),
        ):
            with pytest.raises(OSError, match="simulated disk/filesystem error"):
                self.backend.checkpoint_sandbox(sandbox_id, checkpoint_path=ckpt_dir)

        # The swap failed after runsc stopped the sandbox: it is restored from
        # the image left in staging.
        launches = self._launch_commands(mock_popen)
        assert len(launches) == 1
        assert "swap_fail_checkpoint.tmp." in launches[0]
        assert self.backend.get_status(sandbox_id) == SandboxStatus.RUNNING

        parent = os.path.dirname(ckpt_dir)
        backup_dirs = [
            d for d in os.listdir(parent) if d.startswith("swap_fail_checkpoint.old.")
        ]
        assert len(backup_dirs) == 1
        backup_manifest = os.path.join(parent, backup_dirs[0], "manifest.json")
        assert os.path.isfile(backup_manifest)
        with open(backup_manifest) as f:
            assert "original" in f.read()

    def test_restore_rejects_changes_the_saved_state_depends_on(self):
        ckpt_dir = os.path.join(self.temp_dir, "immutable_checkpoint")
        state_dir = os.path.join(ckpt_dir, "state")
        os.makedirs(state_dir, exist_ok=True)

        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "sandbox_id": "ray-sandbox-dns",
            "config": {
                "image": "busybox:latest",
                "workdir": "/workspace",
                "rootless": False,
                "network": "public",
                "dns": ["8.8.8.8", "8.8.4.4"],
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        for override in (
            {"network": "none"},
            {"image": "alpine:latest"},
        ):
            (field,) = override
            with pytest.raises(SandboxError, match=f"Cannot restore with {field}="):
                self.backend.restore_sandbox(ckpt_dir, **override)
        self.image_manager.pull_image.assert_not_called()

    def test_restore_refuses_a_readonly_sandboxs_checkpoint(self):
        """A checkpoint of a sandbox created with the removed readonly=True
        option was saved with a read-only root, a host-backed workdir and a
        tmpfs on /tmp. A sandbox gets none of them now, and runsc restores
        only into the spec the checkpoint was taken with."""
        ckpt_dir = os.path.join(self.temp_dir, "readonly_checkpoint")
        os.makedirs(os.path.join(ckpt_dir, "state"))
        os.makedirs(os.path.join(ckpt_dir, "fs", "workdir"))
        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "sandbox_id": "ray-sandbox-src",
            "workdir": "/tmp/ray/sandbox/ray-sandbox-src/workspace",
            "config": {
                "image": "busybox:latest",
                "workdir": "/workspace",
                "rootless": False,
                "network": "none",
                "readonly": True,
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        stack, _, mock_popen = self._fake_runsc()
        with stack:
            with pytest.raises(SandboxError, match="created with readonly=True"):
                self.backend.restore_sandbox(ckpt_dir)
        assert not mock_popen.called
        self.image_manager.pull_image.assert_not_called()

    def test_backend_restore_handles_the_removed_readonly_option(self):
        """The backend's restore skips overrides that aren't SandboxConfig
        fields, so it checks the removed option itself: readonly=True must
        not restore a writable sandbox."""
        missing = os.path.join(self.temp_dir, "no_such_checkpoint")
        with pytest.raises(ValueError, match="readonly=True is no longer"):
            self.backend.restore_sandbox(missing, readonly=True)
        # readonly=False warns, and the restore goes on to its own checks.
        with pytest.warns(RayDeprecationWarning, match="'readonly' option"):
            with pytest.raises(SandboxError, match="does not exist"):
                self.backend.restore_sandbox(missing, readonly=False)

    def test_restore_keeps_the_workdir_as_the_cwd(self):
        """The workdir is only the working directory. Its files come back
        with the rest of the root filesystem, and no host directory backs
        it, so a path that climbs out of the root never reaches the host."""
        ckpt_dir = os.path.join(self.temp_dir, "workdir_checkpoint")
        os.makedirs(os.path.join(ckpt_dir, "state"))
        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "sandbox_id": "ray-sandbox-src",
            "config": {
                "image": "busybox:latest",
                "workdir": "/../../../../etc/cron.d",
                "rootless": False,
                "network": "none",
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        stack, _, _ = self._fake_runsc()
        with stack:
            restored_id = self.backend.restore_sandbox(ckpt_dir)
        meta = self.backend._sandbox_metadata[restored_id]
        assert "workdir" not in meta
        assert meta["cwd"] == "/../../../../etc/cron.d"
        prep = self.image_manager.prepare_oci_bundle.call_args.kwargs
        assert "workdir_path" not in prep
        assert prep["container_cwd"] == "/../../../../etc/cron.d"
        # Only the bundle's own files exist on the host.
        assert not os.path.exists(os.path.join(meta["root_dir"], "etc"))

    def test_restore_preserves_and_applies_oci_spec_transform_fn(self):
        ckpt_dir = os.path.join(self.temp_dir, "transform_checkpoint")
        state_dir = os.path.join(ckpt_dir, "state")
        os.makedirs(state_dir, exist_ok=True)

        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "sandbox_id": "ray-sandbox-xfrm",
            "config": {
                "image": "busybox:latest",
                "workdir": "/workspace",
                "rootless": False,
                "network": "none",
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        mock_proc = MagicMock()
        mock_proc.poll.return_value = None
        mock_proc.returncode = 0

        def sample_transform(spec):
            spec["annotations"] = spec.get("annotations", {})
            spec["annotations"]["custom.annotation"] = "custom_value"
            return spec

        with (
            patch("subprocess.Popen", side_effect=self._launches(mock_proc)),
            patch("subprocess.run") as mock_run,
            patch("time.sleep"),
            patch.object(
                self.backend._image_manager,
                "prepare_oci_bundle",
                side_effect=self._write_bundle,
            ) as mock_prep,
        ):
            mock_run.return_value = MagicMock(
                returncode=0, stdout=json.dumps({"status": "running"})
            )
            restored_id = self.backend.restore_sandbox(
                ckpt_dir,
                _oci_spec_transform_fn=sample_transform,
            )
            meta = self.backend._sandbox_metadata[restored_id]
            assert meta["config"]._oci_spec_transform_fn is sample_transform
            mock_prep.assert_called_once()
            assert (
                mock_prep.call_args.kwargs["_oci_spec_transform_fn"] is sample_transform
            )

    def test_restore_regenerates_bundle_with_overrides(self):
        ckpt_dir = os.path.join(self.temp_dir, "existing_config_checkpoint")
        state_dir = os.path.join(ckpt_dir, "state")
        os.makedirs(state_dir, exist_ok=True)

        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "sandbox_id": "ray-sandbox-cfg",
            "config": {
                "image": "busybox:latest",
                "workdir": "/workspace",
                "rootless": False,
                "network": "public",
                "dns": ["8.8.8.8"],
                "env": {"FOO": "BAR"},
                "disk": "1Gi",
                "cidr_allowlist": ["203.0.113.0/24"],
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        # A real checkpoint holds the source's config.json, resolv.conf and
        # hosts. The bundle is generated again from the restored config, so
        # overrides apply; only the guest-writable hosts file is kept.
        with open(os.path.join(ckpt_dir, "config.json"), "w") as f:
            json.dump({"root": {"path": "/old/path/rootfs"}, "mounts": []}, f)
        with open(os.path.join(ckpt_dir, "resolv.conf"), "w") as f:
            f.write("nameserver 8.8.8.8\n")
        with open(os.path.join(ckpt_dir, "hosts"), "w") as f:
            f.write("127.0.0.1\tlocalhost\n10.0.0.5\tadded-by-guest\n")

        def sample_transform(spec):
            return spec

        stack, _, mock_popen = self._fake_runsc()
        with (
            stack,
            patch("ray.experimental.sandbox.backend.gvisor._write_egress_ruleset"),
            patch(
                "ray.experimental.sandbox.backend.gvisor._holder_namespace_ids",
                return_value=None,
            ),
            patch.object(self.backend, "_unreachable_resolver", return_value=None),
        ):
            restored_id = self.backend.restore_sandbox(
                ckpt_dir,
                env={"FOO": "NEW_BAR", "EXTRA": "VAL"},
                dns=["1.1.1.1"],
                cidr_allowlist=["198.51.100.0/24"],
                _oci_spec_transform_fn=sample_transform,
            )
        meta = self.backend._sandbox_metadata[restored_id]
        prep = self.image_manager.prepare_oci_bundle.call_args.kwargs
        assert prep["root_dir"] == meta["root_dir"]
        assert prep["env_dict"] == {"FOO": "NEW_BAR", "EXTRA": "VAL"}
        assert prep["dns"] == ["1.1.1.1"]
        assert prep["disk"] == "1Gi"
        assert prep["network"] == "public"
        assert "readonly" not in prep
        assert prep["_oci_spec_transform_fn"] is sample_transform
        assert meta["egress_allowlist"] == ["198.51.100.0/24"]
        assert meta["owner_file"] is not None
        with open(os.path.join(meta["root_dir"], "hosts")) as f:
            assert "added-by-guest" in f.read()
        # Launched with the same wrapping as a created network="public" sandbox.
        (launch,) = self._launch_commands(mock_popen)
        assert "nft -f" in launch
        assert (
            f" restore --pid-file {meta['root_dir']}/sandbox.pid --bundle {meta['root_dir']}"
            in launch
        )

    def test_copy_fs_tree_preserves_symlinks_without_following(self):
        src_dir = os.path.join(self.temp_dir, "symlink_src")
        dst_dir = os.path.join(self.temp_dir, "symlink_dst")
        os.makedirs(src_dir, exist_ok=True)

        # Create a symlink pointing to an absolute external/host file (e.g. /etc/passwd or /dev/null)
        planted_target = "/etc/hosts"
        symlink_path = os.path.join(src_dir, "leak_symlink")
        os.symlink(planted_target, symlink_path)

        copy_fs_tree(src_dir, dst_dir)

        copied_item = os.path.join(dst_dir, "leak_symlink")
        assert os.path.islink(copied_item), "Symlink was not preserved as a symlink!"
        assert os.readlink(copied_item) == planted_target

    def test_restore_missing_runsc_raises_without_leaking(self):
        ckpt_dir = os.path.join(self.temp_dir, "ckpt_missing_runsc")
        os.makedirs(ckpt_dir, exist_ok=True)
        os.makedirs(os.path.join(ckpt_dir, "state"), exist_ok=True)
        manifest = {
            "image": "ubuntu:latest",
            "config": {
                "image": "ubuntu:latest",
                "rootless": False,
                "network": "none",
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        with (
            patch("shutil.which", return_value=None),
            patch.object(self.backend._image_manager, "pull_image") as mock_pull,
        ):
            with pytest.raises(SandboxCreationError, match="runsc' not found in PATH"):
                self.backend.restore_sandbox(ckpt_dir)
            mock_pull.assert_not_called()

    def test_restore_missing_slirp_for_public_network_raises(self):
        ckpt_dir = os.path.join(self.temp_dir, "ckpt_missing_slirp")
        os.makedirs(ckpt_dir, exist_ok=True)
        os.makedirs(os.path.join(ckpt_dir, "state"), exist_ok=True)
        manifest = {
            "image": "ubuntu:latest",
            "config": {
                "image": "ubuntu:latest",
                "rootless": False,
                "network": "public",
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        def fake_which(bin_name):
            if bin_name == "runsc":
                return "/usr/bin/runsc"
            return None

        with (
            patch("shutil.which", side_effect=fake_which),
            patch.object(self.backend._image_manager, "pull_image") as mock_pull,
        ):
            with pytest.raises(
                SandboxCreationError, match="network='public' isolates each sandbox"
            ):
                self.backend.restore_sandbox(ckpt_dir)
            mock_pull.assert_not_called()

    def test_restore_popen_failure_cleans_up(self):
        ckpt_dir = os.path.join(self.temp_dir, "ckpt_popen_fail")
        os.makedirs(ckpt_dir, exist_ok=True)
        os.makedirs(os.path.join(ckpt_dir, "state"), exist_ok=True)
        manifest = {
            "image": "ubuntu:latest",
            "config": {
                "image": "ubuntu:latest",
                "rootless": False,
                "network": "none",
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        with (
            patch("shutil.which", return_value="/usr/bin/runsc"),
            patch.object(self.backend._image_manager, "pull_image"),
            patch.object(
                self.backend._image_manager,
                "prepare_oci_bundle",
                side_effect=self._write_bundle,
            ),
            patch.object(self.backend._image_manager, "release_image") as mock_release,
            patch(
                "subprocess.Popen", side_effect=FileNotFoundError("missing executable")
            ),
        ):
            with pytest.raises(SandboxCreationError, match="Failed to restore sandbox"):
                self.backend.restore_sandbox(ckpt_dir)
            mock_release.assert_called_once()
            # Verify root_dir was cleaned up
            called_args = mock_release.call_args[0]
            instance_id = called_args[1]
            from ray.experimental.sandbox.backend.gvisor import _RAY_SANDBOX_DIR

            root_dir = os.path.join(_RAY_SANDBOX_DIR, instance_id)
            assert not os.path.exists(root_dir)

    def test_api_exports(self):
        assert hasattr(sandbox_api, "restore")
        assert callable(sandbox_api.restore)
        assert "restore" in sandbox_api.__all__

    def test_top_level_restore_preserves_manifest_resources(self):
        ckpt_dir = os.path.join(self.temp_dir, "manifest_res_ckpt")
        state_dir = os.path.join(ckpt_dir, "state")
        os.makedirs(state_dir, exist_ok=True)
        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "config": {
                "image": "busybox:latest",
                "cpu": 4.0,
                "memory": "8Gi",
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        with patch.object(sandbox_api.Sandbox, "options") as mock_options:
            mock_remote = MagicMock()
            mock_options.return_value = mock_remote

            # Restore without explicit cpu/memory overrides
            sandbox_api.restore(ckpt_dir)

            # Verify that actor options inherited recorded cpu and memory from manifest
            mock_options.assert_called_once_with(
                num_cpus=4.0,
                memory=8589934592,  # 8Gi in bytes
            )
            mock_remote.remote.assert_called_once_with(
                restore_from=ckpt_dir,
                cpu=None,
                memory=None,
                ttl_seconds=None,
                remote=None,
                timeout_seconds=30.0,
            )

    def test_checkpoint_remote_flag(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        ckpt_dir = os.path.join(self.temp_dir, "remote_ckpt")
        stack, _, _ = self._fake_runsc()
        with stack:
            res = self.backend.checkpoint_sandbox(
                sandbox_id,
                checkpoint_path=ckpt_dir,
                leave_running=True,
                remote=True,
            )
            assert res["remote"] is True
            assert isinstance(res["checkpoint_path"], sandbox_api.CheckpointPath)
            assert res["checkpoint_path"].remote is True

            with open(os.path.join(ckpt_dir, "manifest.json")) as f:
                manifest = json.load(f)
            assert manifest["remote"] is True
            assert "node_id" in manifest

    def test_restore_remote_flag_allows_cross_node(self):
        ckpt_dir = os.path.join(self.temp_dir, "cross_node_ckpt")
        state_dir = os.path.join(ckpt_dir, "state")
        os.makedirs(state_dir, exist_ok=True)
        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "node_id": "node_A",
            "remote": False,
            "config": {
                "image": "busybox:latest",
                "rootless": False,
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)

        # Node mismatch with remote=False should raise SandboxError
        with patch(
            "ray.experimental.sandbox.backend.gvisor.get_current_node_id",
            return_value="node_B",
        ):
            with pytest.raises(
                SandboxError, match="node-local checkpoint on node 'node_A'"
            ):
                self.backend.restore_sandbox(ckpt_dir)

            # Node mismatch with remote=True should be allowed
            stack, _, mock_popen = self._fake_runsc()
            with stack:
                restored_id = self.backend.restore_sandbox(ckpt_dir, remote=True)
            assert restored_id.startswith("ray-sandbox-")
            assert mock_popen.call_count == 1

    def test_top_level_restore_scheduling_strategy_local_vs_remote(self):
        valid_node_id = "a" * 56
        ckpt_local = sandbox_api.CheckpointPath(
            os.path.join(self.temp_dir, "ckpt_local"),
            node_id=valid_node_id,
            remote=False,
            cpu=2.0,
            memory="1Gi",
        )
        ckpt_remote = sandbox_api.CheckpointPath(
            os.path.join(self.temp_dir, "ckpt_remote"),
            node_id=valid_node_id,
            remote=True,
            cpu=2.0,
            memory="1Gi",
        )

        with patch.object(sandbox_api.Sandbox, "options") as mock_options:
            mock_remote = MagicMock()
            mock_options.return_value = mock_remote

            # Restoring node-local CheckpointPath should attach NodeAffinitySchedulingStrategy
            sandbox_api.restore(ckpt_local)
            call_kwargs = mock_options.call_args[1]
            assert "scheduling_strategy" in call_kwargs
            strategy = call_kwargs["scheduling_strategy"]
            assert isinstance(strategy, NodeAffinitySchedulingStrategy)
            assert strategy.node_id == valid_node_id
            assert strategy.soft is False

            # Restoring remote CheckpointPath should NOT set scheduling_strategy
            mock_options.reset_mock()
            sandbox_api.restore(ckpt_remote)
            call_kwargs = mock_options.call_args[1]
            assert "scheduling_strategy" not in call_kwargs

    def test_sandbox_actor_forwards_config_on_restore(self):
        with patch("ray.experimental.sandbox.sandbox.SandboxRuntime") as mock_rt_cls:
            mock_rt = mock_rt_cls.return_value
            mock_rt.restore.return_value = "sb-restored-id"

            underlying_class = getattr(
                sandbox_api.Sandbox, "__ray_actor_class__", sandbox_api.Sandbox
            )
            # The removed option: readonly=True is refused before anything is
            # restored, and readonly=False warns and isn't passed on.
            with pytest.raises(ValueError, match="readonly=True is no longer"):
                underlying_class(restore_from="/test/ckpt", readonly=True)
            mock_rt.restore.assert_not_called()

            with pytest.warns(RayDeprecationWarning, match="'readonly' option"):
                _ = underlying_class(
                    restore_from="/test/ckpt",
                    env={"MY_VAR": "VAL"},
                    workdir="/custom/workdir",
                    network="none",
                    readonly=False,
                    capabilities=["CAP_NET_ADMIN"],
                    disk="500M",
                )
            mock_rt.restore.assert_called_once_with(
                checkpoint_path="/test/ckpt",
                cpu=None,
                memory=None,
                ttl_seconds=None,
                remote=None,
                timeout_seconds=30.0,
                env={"MY_VAR": "VAL"},
                workdir="/custom/workdir",
                network="none",
                capabilities=["CAP_NET_ADMIN"],
                disk="500M",
            )

    def test_runtime_checkpoint_leave_running_false_cancels_ttl_timer(self):
        rt = SandboxRuntime()
        instance_id = "test-timer-id"
        mock_timer = MagicMock()
        rt._ttl_timers[instance_id] = mock_timer

        with patch.object(rt._backend, "checkpoint_sandbox") as mock_ckpt:
            mock_ckpt.return_value = {"checkpoint_path": "/test/ckpt"}
            rt.checkpoint(instance_id, leave_running=False)

            mock_timer.cancel.assert_called_once()
            assert instance_id not in rt._ttl_timers

    def _write_checkpoint(self, name, compression=None):
        ckpt_dir = os.path.join(self.temp_dir, name)
        os.makedirs(os.path.join(ckpt_dir, "state"), exist_ok=True)
        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "config": {
                "image": "busybox:latest",
                "rootless": False,
                "network": "none",
            },
        }
        if compression is not None:
            manifest["compression"] = compression
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)
        return ckpt_dir

    def test_checkpoint_records_compression_and_restore_matches_it(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        ckpt_dir = os.path.join(self.temp_dir, "compressed_ckpt")
        stack, mock_run, mock_popen = self._fake_runsc()
        with stack:
            self.backend.checkpoint_sandbox(
                sandbox_id,
                checkpoint_path=ckpt_dir,
                compression="flate-best-speed",
            )
            (cmd,) = self._runsc_calls(mock_run, "checkpoint")
            assert "--compression=flate-best-speed" in cmd
            with open(os.path.join(ckpt_dir, "manifest.json")) as f:
                assert json.load(f)["compression"] == "flate-best-speed"
            # The source is restored in place without --background, which runsc
            # supports only for uncompressed images.
            (relaunch,) = self._launch_commands(mock_popen)
            assert "--background" not in relaunch

            mock_popen.reset_mock()
            self.backend.restore_sandbox(ckpt_dir)
            (launch,) = self._launch_commands(mock_popen)
            assert " restore " in launch
            assert "--background" not in launch

    def test_restore_background_defaults_from_compression(self):
        stack, _, mock_popen = self._fake_runsc()
        with stack:
            # Checkpoints from before compression was recorded are uncompressed.
            self.backend.restore_sandbox(self._write_checkpoint("legacy_ckpt"))
            self.backend.restore_sandbox(
                self._write_checkpoint("plain_ckpt", compression="none")
            )
            self.backend.restore_sandbox(
                self._write_checkpoint("plain_ckpt_2", compression="none"),
                background=False,
            )
        launches = self._launch_commands(mock_popen)
        assert ["--background" in launch for launch in launches] == [
            True,
            True,
            False,
        ]

    def test_restore_background_of_compressed_checkpoint_raises(self):
        ckpt_dir = self._write_checkpoint("flate_ckpt", compression="flate-best-speed")
        stack, _, mock_popen = self._fake_runsc()
        with stack:
            with pytest.raises(SandboxError, match="background=False"):
                self.backend.restore_sandbox(ckpt_dir, background=True)
        assert not mock_popen.called
        self.image_manager.pull_image.assert_not_called()

    def test_checkpoint_rejects_unknown_compression(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        stack, mock_run, _ = self._fake_runsc()
        with stack:
            with pytest.raises(ValueError, match="Unsupported checkpoint compression"):
                self.backend.checkpoint_sandbox(sandbox_id, compression="zstd")
        assert not self._runsc_calls(mock_run, "checkpoint")

    def test_checkpoint_resume_failure_reports_a_stopped_sandbox(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        ckpt_dir = os.path.join(self.temp_dir, "resume_fail_ckpt")
        stack, _, _ = self._fake_runsc(state="stopped")
        with stack:
            with pytest.raises(SandboxError, match="couldn't resume it afterwards"):
                self.backend.checkpoint_sandbox(
                    sandbox_id, checkpoint_path=ckpt_dir, leave_running=True
                )
        # The checkpoint itself is kept, and the sandbox reads as stopped rather
        # than stuck in PAUSED.
        assert os.path.isfile(os.path.join(ckpt_dir, "manifest.json"))
        assert self.backend.get_status(sandbox_id) == SandboxStatus.TERMINATED

    def test_checkpoint_saves_the_allowlist_in_force(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False, network="public")
        # Narrowed with set_egress_allowlist after creation (cidr_allowlist=None).
        self.backend._sandbox_metadata[sandbox_id]["egress_allowlist"] = ["10.0.0.5/32"]
        ckpt_dir = os.path.join(self.temp_dir, "allowlist_ckpt")
        stack, _, _ = self._fake_runsc()
        with stack, patch.object(self.backend, "delete_sandbox"):
            self.backend.checkpoint_sandbox(
                sandbox_id, checkpoint_path=ckpt_dir, leave_running=False
            )
        with open(os.path.join(ckpt_dir, "manifest.json")) as f:
            manifest = json.load(f)
        assert manifest["config"]["cidr_allowlist"] == ["10.0.0.5/32"]

    def test_checkpoint_refuses_a_directory_that_is_not_a_checkpoint(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        project = os.path.join(self.temp_dir, "project")
        os.makedirs(project)
        with open(os.path.join(project, "data.csv"), "w") as f:
            f.write("keep me")

        stack, mock_run, _ = self._fake_runsc()
        with stack:
            with pytest.raises(SandboxError, match="doesn't hold a checkpoint"):
                self.backend.checkpoint_sandbox(sandbox_id, checkpoint_path=project)
        assert os.listdir(project) == ["data.csv"]
        assert not self._runsc_calls(mock_run, "checkpoint")
        assert self.backend.get_status(sandbox_id) == SandboxStatus.RUNNING

    def _timing_out_checkpoint(self, mock_run):
        def run(args, *a, **k):
            if isinstance(args, list) and "checkpoint" in args:
                raise subprocess.TimeoutExpired(args, k.get("timeout"))
            return fake_run(args, *a, **k)

        fake_run = mock_run.side_effect
        mock_run.side_effect = run

    def test_checkpoint_timeout_keeps_a_save_in_progress(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        ckpt_dir = os.path.join(self.temp_dir, "slow_ckpt")
        proc = self.backend._sandbox_metadata[sandbox_id]["proc"]
        # The save is still going: the launch process doesn't exit.
        proc.wait.side_effect = subprocess.TimeoutExpired("runsc", 1)
        stack, mock_run, mock_popen = self._fake_runsc()
        with stack:
            self._timing_out_checkpoint(mock_run)
            with pytest.raises(SandboxTimeoutError, match="left in place"):
                self.backend.checkpoint_sandbox(
                    sandbox_id, checkpoint_path=ckpt_dir, timeout_seconds=1
                )
        # The staging directory the save writes to survives, and nothing
        # restores over the still-saving sandbox.
        staging = [
            d for d in os.listdir(self.temp_dir) if d.startswith("slow_ckpt.tmp.")
        ]
        assert len(staging) == 1
        assert not mock_popen.called

    def test_checkpoint_timeout_waits_for_the_save_to_finish(self):
        sandbox_id, root_dir = self._create_mock_sandbox(rootless=False)
        ckpt_dir = os.path.join(self.temp_dir, "late_ckpt")
        stack, mock_run, mock_popen = self._fake_runsc()
        with stack:
            self._timing_out_checkpoint(mock_run)
            # The launch process exits once the save stops the sandbox.
            self.backend.checkpoint_sandbox(
                sandbox_id, checkpoint_path=ckpt_dir, timeout_seconds=1
            )
        assert os.path.isfile(os.path.join(ckpt_dir, "manifest.json"))
        (launch,) = self._launch_commands(mock_popen)
        assert (
            f" restore --pid-file {root_dir}/sandbox.pid --bundle {root_dir}" in launch
        )

    def _write_image(self, name, superblock_byte):
        image_dir = os.path.join(self.temp_dir, "images", name)
        os.makedirs(image_dir, exist_ok=True)
        with open(os.path.join(image_dir, "rootfs.erofs"), "wb") as f:
            f.write(b"\0" * 1024 + bytes([superblock_byte]) * 128 + b"\0" * 2944)
        return image_dir

    def test_restore_refuses_a_different_build_of_the_image(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        self.backend._sandbox_metadata[sandbox_id]["image_dir"] = self._write_image(
            "source", 1
        )
        ckpt_dir = os.path.join(self.temp_dir, "fingerprint_ckpt")
        stack, _, mock_popen = self._fake_runsc()
        with stack:
            self.backend.checkpoint_sandbox(
                sandbox_id, checkpoint_path=ckpt_dir, leave_running=False
            )
            with open(os.path.join(ckpt_dir, "manifest.json")) as f:
                assert json.load(f)["image_fingerprint"]
            mock_popen.reset_mock()

            # An identical build restores.
            self.image_manager.pull_image.return_value = self._write_image("same", 1)
            self.backend.restore_sandbox(ckpt_dir)
            assert mock_popen.call_count == 1

            # Another build would make gVisor panic: refuse it up front.
            self.image_manager.pull_image.return_value = self._write_image("other", 2)
            with pytest.raises(SandboxCreationError, match="differs from the one"):
                self.backend.restore_sandbox(ckpt_dir)
            assert mock_popen.call_count == 1

    def test_top_level_remote_restore_of_an_unreadable_path_needs_resources(self):
        # A plain path this process can't read: neither the manifest's nor a
        # CheckpointPath's resources are available.
        unreadable = os.path.join(self.temp_dir, "elsewhere", "ckpt")
        with patch.object(sandbox_api.Sandbox, "options") as mock_options:
            with pytest.raises(SandboxError, match="cpu and memory explicitly"):
                sandbox_api.restore(unreadable, remote=True)
            assert not mock_options.called

            mock_options.return_value = MagicMock()
            sandbox_api.restore(unreadable, remote=True, cpu=2.0, memory="1Gi")
            call_kwargs = mock_options.call_args[1]
            assert call_kwargs["num_cpus"] == 2.0
            assert call_kwargs["memory"] == 1024**3
            assert "scheduling_strategy" not in call_kwargs

    def test_remote_checkpoint_needs_an_explicit_path(self):
        sandbox_id, _ = self._create_mock_sandbox(rootless=False)
        stack, mock_run, _ = self._fake_runsc()
        with stack:
            # The default location is node-local: another node couldn't
            # restore from it.
            with pytest.raises(
                SandboxError, match="remote=True needs a checkpoint_path"
            ):
                self.backend.checkpoint_sandbox(sandbox_id, remote=True)
            # A blank or relative path resolves against this worker's cwd.
            for path in ("   ", "rel_remote_ckpt"):
                with pytest.raises(SandboxError, match="absolute checkpoint_path"):
                    self.backend.checkpoint_sandbox(
                        sandbox_id, checkpoint_path=path, remote=True
                    )
        assert not self._runsc_calls(mock_run, "checkpoint")

    def test_remote_comes_after_timeout_seconds(self):
        # A positional (path, leave_running, timeout_seconds) call must not
        # bind the timeout to remote.
        import inspect

        actor_class = getattr(
            sandbox_api.Sandbox, "__ray_actor_class__", sandbox_api.Sandbox
        )
        for fn in (
            actor_class.checkpoint,
            SandboxRuntime.checkpoint,
            SandboxRuntime.restore,
            GVisorSandboxBackend.checkpoint_sandbox,
            GVisorSandboxBackend.restore_sandbox,
        ):
            names = list(inspect.signature(fn).parameters)
            assert names.index("timeout_seconds") < names.index("remote"), fn

    def test_top_level_restore_prefers_a_readable_manifest(self):
        # A CheckpointPath from node A, whose path a later checkpoint on node
        # B replaced: the manifest on disk wins.
        ckpt_dir = os.path.join(self.temp_dir, "replaced_slot")
        os.makedirs(os.path.join(ckpt_dir, "state"))
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(
                {
                    "node_id": "b" * 56,
                    "remote": False,
                    "config": {"image": "busybox:latest", "cpu": 2.0, "memory": "2Gi"},
                },
                f,
            )
        stale = sandbox_api.CheckpointPath(
            ckpt_dir, node_id="a" * 56, remote=True, cpu=1.0, memory="1Gi"
        )
        with patch.object(sandbox_api.Sandbox, "options") as mock_options:
            mock_options.return_value = MagicMock()
            sandbox_api.restore(stale)
        call_kwargs = mock_options.call_args[1]
        assert call_kwargs["scheduling_strategy"].node_id == "b" * 56
        assert call_kwargs["num_cpus"] == 2.0
        assert call_kwargs["memory"] == 2 * 1024**3

    def _write_manifest(self, name, manifest):
        ckpt_dir = os.path.join(self.temp_dir, name)
        os.makedirs(os.path.join(ckpt_dir, "state"))
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)
        return ckpt_dir

    def test_top_level_restore_ignores_this_nodes_unrelated_local_checkpoint(self):
        # Nodes A and B each keep a node-local checkpoint at the same path.
        # Restoring B's from a task on A must not read A's manifest.
        ckpt_dir = self._write_manifest(
            "local_collision_slot",
            {
                "node_id": "a" * 56,
                "remote": False,
                "config": {"image": "alpine:3.20", "cpu": 0.5, "memory": "256Mi"},
            },
        )
        cp_b = sandbox_api.CheckpointPath(
            ckpt_dir, node_id="b" * 56, remote=False, cpu=1.5, memory="512Mi"
        )
        with patch.object(sandbox_api.Sandbox, "options") as mock_options:
            mock_options.return_value = MagicMock()
            with patch.object(
                sandbox_api, "get_current_node_id", return_value="a" * 56
            ):
                sandbox_api.restore(cp_b)
            call_kwargs = mock_options.call_args[1]
            assert call_kwargs["scheduling_strategy"].node_id == "b" * 56
            assert call_kwargs["num_cpus"] == 1.5
            assert call_kwargs["memory"] == 512 * 1024**2

            # From a third node, the manifest can only be on shared storage,
            # where a later checkpoint replaced the one cp_b names.
            with patch.object(
                sandbox_api, "get_current_node_id", return_value="c" * 56
            ):
                sandbox_api.restore(cp_b)
            call_kwargs = mock_options.call_args[1]
            assert call_kwargs["scheduling_strategy"].node_id == "a" * 56
            assert call_kwargs["num_cpus"] == 0.5

    def test_top_level_restore_reads_a_manifest_without_remote_as_node_local(self):
        # A manifest from before "remote" existed replaced a remote slot, as
        # GVisorSandboxBackend.restore_sandbox() reads it.
        ckpt_dir = self._write_manifest(
            "pre_remote_slot",
            {"node_id": "b" * 56, "config": {"cpu": 1.0, "memory": "1Gi"}},
        )
        stale = sandbox_api.CheckpointPath(
            ckpt_dir, node_id="a" * 56, remote=True, cpu=1.0, memory="1Gi"
        )
        with patch.object(sandbox_api.Sandbox, "options") as mock_options:
            mock_options.return_value = MagicMock()
            sandbox_api.restore(stale)
        call_kwargs = mock_options.call_args[1]
        assert call_kwargs["scheduling_strategy"].node_id == "b" * 56

    def test_top_level_restore_falls_back_when_the_manifest_is_unreadable(self):
        # On shared storage, the manifest may belong to another user (0600).
        handle = sandbox_api.CheckpointPath(
            os.path.join(self.temp_dir, "foreign_ckpt"),
            node_id="a" * 56,
            remote=True,
            cpu=3.0,
            memory="1Gi",
        )
        with (
            patch.object(sandbox_api.Sandbox, "options") as mock_options,
            patch.object(
                sandbox_api,
                "load_checkpoint_manifest",
                side_effect=PermissionError("Permission denied"),
            ),
        ):
            mock_options.return_value = MagicMock()
            sandbox_api.restore(handle)
            call_kwargs = mock_options.call_args[1]
            assert call_kwargs["num_cpus"] == 3.0
            assert "scheduling_strategy" not in call_kwargs
            # The handle's remote=True only decides scheduling here: the
            # worker reads the manifest, which a later node-local checkpoint
            # at the same path may have changed.
            remote_kwargs = mock_options.return_value.remote.call_args.kwargs
            assert remote_kwargs["remote"] is None

            # A plain path gets an error that says what to pass instead.
            with pytest.raises(SandboxError, match="pass the CheckpointPath"):
                sandbox_api.restore(str(handle))

    def test_sandbox_actor_forwards_image_and_disk_on_restore(self):
        actor_class = getattr(
            sandbox_api.Sandbox, "__ray_actor_class__", sandbox_api.Sandbox
        )
        with patch("ray.experimental.sandbox.sandbox.SandboxRuntime") as mock_rt_cls:
            mock_rt = mock_rt_cls.return_value
            mock_rt.restore.return_value = "sb-restored-id"
            actor_class(restore_from="/test/ckpt", image="other:tag", disk=0)
            restore_kwargs = mock_rt.restore.call_args.kwargs
            # Passed on, so that restore rejects them instead of ignoring them.
            assert restore_kwargs["image"] == "other:tag"
            assert restore_kwargs["disk"] == 0

            mock_rt.restore.reset_mock()
            actor_class(restore_from="/test/ckpt")
            restore_kwargs = mock_rt.restore.call_args.kwargs
            assert "image" not in restore_kwargs
            assert "disk" not in restore_kwargs
            assert "rootless" not in restore_kwargs

    def test_sandbox_actor_forwards_rootless_on_restore(self):
        actor_class = getattr(
            sandbox_api.Sandbox, "__ray_actor_class__", sandbox_api.Sandbox
        )
        with (
            patch("ray.experimental.sandbox.sandbox.SandboxRuntime") as mock_rt_cls,
            patch("ray.get_gpu_ids", return_value=[]),
        ):
            mock_rt = mock_rt_cls.return_value
            mock_rt.restore.return_value = "sb-restored-id"
            # Passed on, so that restore rejects it instead of ignoring it.
            actor_class(restore_from="/test/ckpt", rootless=True)
            assert mock_rt.restore.call_args.kwargs["rootless"] is True

            # Create still defaults to rootless.
            mock_rt.create.return_value = "sb-created-id"
            actor_class(image="busybox:latest")
            assert mock_rt.create.call_args.kwargs["rootless"] is True

    def _write_full_checkpoint(self, name="ckpt", **config):
        """Write a checkpoint the way checkpoint() leaves it; returns its path."""
        ckpt_dir = os.path.join(self.temp_dir, name)
        os.makedirs(os.path.join(ckpt_dir, "state"))
        os.makedirs(os.path.join(ckpt_dir, "fs", "rootfs"))
        manifest = {
            "version": "1.0",
            "image": "busybox:latest",
            "sandbox_id": "ray-sandbox-src",
            "config": {
                "image": "busybox:latest",
                "workdir": "/workspace",
                "rootless": False,
                "network": "none",
                **config,
            },
        }
        with open(os.path.join(ckpt_dir, "manifest.json"), "w") as f:
            json.dump(manifest, f)
        with open(os.path.join(ckpt_dir, "hosts"), "w") as f:
            f.write("127.0.0.1\tlocalhost\n10.0.0.5\tdb\n")
        for path in (ckpt_dir, os.path.join(ckpt_dir, "state")):
            os.chmod(path, 0o700)
        return ckpt_dir

    def _restore(self, ckpt_dir, **kwargs):
        stack, _, _ = self._fake_runsc()
        with stack:
            return self.backend.restore_sandbox(ckpt_dir, **kwargs)

    def test_restore_keeps_only_the_contents_of_the_checkpointed_hosts(self):
        ckpt_dir = self._write_full_checkpoint()
        os.chmod(os.path.join(ckpt_dir, "hosts"), 0o4755)
        restored = self._restore(ckpt_dir)
        hosts = os.path.join(
            self.backend._sandbox_metadata[restored]["root_dir"], "hosts"
        )
        with open(hosts) as f:
            assert f.read() == "127.0.0.1\tlocalhost\n10.0.0.5\tdb\n"
        assert not os.stat(hosts).st_mode & 0o7000

    def test_restore_never_follows_links_out_of_the_checkpoint(self):
        secret = os.path.join(self.temp_dir, "node-secret")
        os.makedirs(secret)
        with open(os.path.join(secret, "token"), "w") as f:
            f.write("node-only")
        for entry, target in [
            ("hosts", os.path.join(secret, "token")),
            ("manifest.json", os.path.join(secret, "token")),
            ("state", secret),
            (os.path.join("fs", "rootfs"), secret),
            ("fs", secret),
        ]:
            ckpt_dir = self._write_full_checkpoint(
                name=f"link-{entry.replace('/', '-')}"
            )
            path = os.path.join(ckpt_dir, entry)
            shutil.rmtree(path) if os.path.isdir(path) else os.remove(path)
            os.symlink(target, path)
            with pytest.raises(SandboxError, match="symbolic link"):
                self._restore(ckpt_dir)
        for root_dir in (
            m["root_dir"] for m in self.backend._sandbox_metadata.values()
        ):
            for dirpath, _, files in os.walk(root_dir):
                for name in files:
                    with open(os.path.join(dirpath, name), "rb") as f:
                        assert b"node-only" not in f.read()

    def test_restore_refuses_a_hosts_entry_that_is_not_a_regular_file(self):
        ckpt_dir = self._write_full_checkpoint()
        os.remove(os.path.join(ckpt_dir, "hosts"))
        os.mkfifo(os.path.join(ckpt_dir, "hosts"))
        with pytest.raises(SandboxError, match="not a regular file"):
            self._restore(ckpt_dir)

    def test_restore_refuses_an_oversized_hosts(self):
        ckpt_dir = self._write_full_checkpoint()
        with open(os.path.join(ckpt_dir, "hosts"), "wb") as f:
            f.truncate(2 * 1024 * 1024)
        with pytest.raises(SandboxError, match="larger than"):
            self._restore(ckpt_dir)

    def test_restore_refuses_a_checkpoint_that_others_can_write(self):
        for entry, mode in [
            ("", 0o777),
            ("manifest.json", 0o666),
            ("state", 0o770),
            ("hosts", 0o646),
            (os.path.join("fs", "rootfs"), 0o777),
        ]:
            ckpt_dir = self._write_full_checkpoint(
                name=f"mode-{entry.replace('/', '-')}"
            )
            os.chmod(os.path.join(ckpt_dir, entry), mode)
            with pytest.raises(SandboxError, match="no group or other user can write"):
                self._restore(ckpt_dir)

    def test_restore_needs_node_access_confirmed_by_the_caller(self):
        archive = os.path.join(self.temp_dir, "app.tar")
        with open(archive, "wb"):
            pass
        for config, confirm in [
            ({"image": archive}, {"image": archive}),
            ({"mounts": {"/data": "/srv/data"}}, {"mounts": {"/data": "/srv/data"}}),
            ({"network": "host"}, {"network": "host"}),
        ]:
            (field,) = confirm
            ckpt_dir = self._write_full_checkpoint(name=f"confirm-{field}", **config)
            self.image_manager.pull_image.reset_mock()
            with pytest.raises(SandboxError, match=f"through {field}="):
                self._restore(ckpt_dir)
            self.image_manager.pull_image.assert_not_called()
            try:
                self._restore(ckpt_dir, **confirm)
            except SandboxError as err:
                # Confirmed, restore goes on, as far as this host allows.
                assert "to confirm" not in str(err)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
