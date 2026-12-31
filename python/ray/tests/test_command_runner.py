import hashlib
import os
import stat
import sys
from getpass import getuser
from unittest.mock import patch

import pytest

from ray.autoscaler._private.command_runner import (
    _OUTPUT_END_MARKER,
    _OUTPUT_START_MARKER,
    DockerCommandRunner,
    SSHCommandRunner,
    SSHOptions,
    _strip_output_markers,
    _with_environment_variables,
)
from ray.autoscaler.command_runner import CommandRunnerInterface
from ray.autoscaler.sdk import get_docker_host_mount_location
from ray.tests.test_autoscaler import MockProcessRunner, MockProvider

auth_config = {
    "ssh_user": "ray",
    "ssh_private_key": "8265.pem",
}


def test_environment_variable_encoder_strings():
    env_vars = {"var1": 'quote between this " and this', "var2": "123"}
    res = _with_environment_variables("echo hello", env_vars)
    expected = """export var1='"quote between this \\" and this"';export var2='"123"';echo hello"""  # noqa: E501
    assert res == expected


def test_environment_variable_encoder_dict():
    env_vars = {"value1": "string1", "value2": {"a": "b", "c": 2}}
    res = _with_environment_variables("echo hello", env_vars)

    expected = """export value1='"string1"';export value2='{"a":"b","c":2}';echo hello"""  # noqa: E501
    assert res == expected


def test_command_runner_interface_abstraction_violation():
    """Enforces the CommandRunnerInterface functions on the subclasses.

    This is important to make sure the subclasses do not violate the
    function abstractions. If you need to add a new function to one of
    the CommandRunnerInterface subclasses, you have to add it to
    CommandRunnerInterface and all of its subclasses.
    """

    cmd_runner_interface_public_functions = dir(CommandRunnerInterface)
    allowed_public_interface_functions = {
        func
        for func in cmd_runner_interface_public_functions
        if not func.startswith("_")
    }
    for subcls in [SSHCommandRunner, DockerCommandRunner]:
        subclass_available_functions = dir(subcls)
        subclass_public_functions = {
            func for func in subclass_available_functions if not func.startswith("_")
        }
        assert allowed_public_interface_functions == subclass_public_functions


def test_ssh_command_runner():
    process_runner = MockProcessRunner()
    provider = MockProvider()
    provider.create_node({}, {}, 1)
    cluster_name = "cluster"
    ssh_control_hash = hashlib.sha256(cluster_name.encode()).hexdigest()
    ssh_user_hash = hashlib.sha256(getuser().encode()).hexdigest()
    ssh_control_path = "/tmp/ray_ssh_{}/{}".format(
        ssh_user_hash[:10], ssh_control_hash[:10]
    )
    args = {
        "log_prefix": "prefix",
        "node_id": "0",
        "provider": provider,
        "auth_config": auth_config,
        "cluster_name": cluster_name,
        "process_runner": process_runner,
        "use_internal_ip": False,
    }
    cmd_runner = SSHCommandRunner(**args)

    env_vars = {"var1": 'quote between this " and this', "var2": "123"}
    cmd_runner.run(
        "echo helloo", port_forward=[(8265, 8265)], environment_variables=env_vars
    )

    expected = [
        "ssh",
        "-tt",
        "-L",
        "8265:localhost:8265",
        "-i",
        "8265.pem",
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "ExitOnForwardFailure=yes",
        "-o",
        "ServerAliveInterval=5",
        "-o",
        "ServerAliveCountMax=3",
        "-o",
        "ControlMaster=auto",
        "-o",
        "ControlPath={}/%C".format(ssh_control_path),
        "-o",
        "ControlPersist=10s",
        "-o",
        "ConnectTimeout=120s",
        "ray@1.2.3.4",
        "bash",
        "--login",
        "-c",
        "-i",
        """'source ~/.bashrc; export OMP_NUM_THREADS=1 PYTHONWARNINGS=ignore && (export var1='"'"'"quote between this \\" and this"'"'"';export var2='"'"'"123"'"'"';echo helloo)'""",  # noqa: E501
    ]

    # Much easier to debug this loop than the function call.
    for x, y in zip(process_runner.calls[0], expected):
        assert x == y
    process_runner.assert_has_call("1.2.3.4", exact=expected)


def _ssh_runner_with_control_path(control_path):
    process_runner = MockProcessRunner()
    provider = MockProvider()
    provider.create_node({}, {}, 1)
    cmd_runner = SSHCommandRunner(
        log_prefix="prefix",
        node_id="0",
        provider=provider,
        auth_config=auth_config,
        cluster_name="cluster",
        process_runner=process_runner,
        use_internal_ip=False,
    )
    cmd_runner.ssh_control_path = control_path
    cmd_runner.ssh_options = SSHOptions(cmd_runner.ssh_private_key, control_path)
    return cmd_runner, process_runner


def _layout_fresh(user_dir, control_dir):
    pass


def _layout_user_dir_umask_default(user_dir, control_dir):
    os.mkdir(user_dir)
    os.chmod(user_dir, 0o775)


def _layout_user_dir_world_writable(user_dir, control_dir):
    os.mkdir(user_dir)
    os.chmod(user_dir, 0o777)


def _layout_control_dir_world_writable(user_dir, control_dir):
    os.mkdir(user_dir, 0o700)
    os.mkdir(control_dir)
    os.chmod(control_dir, 0o777)


def _layout_user_dir_symlink(user_dir, control_dir):
    target = user_dir + "_target"
    os.mkdir(target, 0o700)
    os.symlink(target, user_dir)


def _layout_control_dir_symlink(user_dir, control_dir):
    os.mkdir(user_dir, 0o700)
    target = user_dir + "_target"
    os.mkdir(target, 0o700)
    os.symlink(target, control_dir)


@pytest.mark.parametrize(
    "layout",
    [
        _layout_fresh,
        _layout_user_dir_umask_default,
        _layout_user_dir_world_writable,
    ],
)
def test_ssh_control_path_shared_when_private(tmp_path, layout):
    user_dir = str(tmp_path / "ray_ssh_user")
    control_dir = os.path.join(user_dir, "cluster")
    layout(user_dir, control_dir)
    cmd_runner, process_runner = _ssh_runner_with_control_path(control_dir)

    cmd_runner.run("true")

    command = process_runner.calls[0]
    assert "ControlMaster=auto" in command
    assert f"ControlPath={control_dir}/%C" in command
    assert "ControlPersist=10s" in command
    for path in (user_dir, control_dir):
        st = os.lstat(path)
        assert stat.S_ISDIR(st.st_mode)
        assert stat.S_IMODE(st.st_mode) == 0o700


@pytest.mark.parametrize(
    "layout,foreign_owner",
    [
        (_layout_control_dir_world_writable, False),
        (_layout_user_dir_symlink, False),
        (_layout_control_dir_symlink, False),
        (_layout_fresh, True),
    ],
)
def test_ssh_control_path_not_shared_when_unsafe(
    tmp_path, monkeypatch, layout, foreign_owner
):
    user_dir = str(tmp_path / "ray_ssh_user")
    control_dir = os.path.join(user_dir, "cluster")
    layout(user_dir, control_dir)
    cmd_runner, process_runner = _ssh_runner_with_control_path(control_dir)
    if foreign_owner:
        uid = os.geteuid()
        monkeypatch.setattr(os, "geteuid", lambda: uid + 1)

    cmd_runner.run("true")
    cmd_runner.run_rsync_up("/local", "/remote")

    ssh_command = " ".join(process_runner.calls[0])
    rsync_rsh = process_runner.calls[1][process_runner.calls[1].index("--rsh") + 1]
    for command in (ssh_command, rsync_rsh):
        assert "ControlMaster=no" in command
        assert "ControlPath=none" in command
        assert "ControlPersist" not in command
        assert control_dir not in command
    assert cmd_runner.ssh_control_path is None


def test_ssh_command_runner_uses_node_id_as_proxy_target():
    process_runner = MockProcessRunner()
    provider = MockProvider()

    node_id = "i-0123456789abcdef0"
    proxy_command = (
        "aws ssm start-session --target %h "
        "--document-name AWS-StartSSHSession "
        "--parameters portNumber=%p"
    )

    def fail_if_ip_is_requested(_):
        pytest.fail("SSH through a node-ID proxy should not request an external IP.")

    provider.external_ip = fail_if_ip_is_requested

    cmd_runner = SSHCommandRunner(
        log_prefix="prefix",
        node_id=node_id,
        provider=provider,
        auth_config={
            **auth_config,
            "ssh_proxy_command": proxy_command,
            "ssh_proxy_use_node_id": True,
        },
        cluster_name="cluster",
        process_runner=process_runner,
        use_internal_ip=False,
    )

    with patch.object(
        SSHCommandRunner, "_ensure_ssh_control_path"
    ) as ensure_control_path:
        cmd_runner.run("true")

    ensure_control_path.assert_called_once_with()

    command = process_runner.calls[0]

    assert f"ProxyCommand={proxy_command}" in command
    assert f"ray@{node_id}" in command
    assert cmd_runner.remote_shell_command_str() == (
        f"ssh -o IdentitiesOnly=yes -i 8265.pem ray@{node_id}\n"
    )


def test_rsync_uses_node_id_as_proxy_target():
    process_runner = MockProcessRunner()
    provider = MockProvider()

    node_id = "i-0123456789abcdef0"
    proxy_command = (
        "aws ssm start-session --target %h "
        "--document-name AWS-StartSSHSession "
        "--parameters portNumber=%p"
    )

    def fail_if_ip_is_requested(_):
        pytest.fail("Rsync through a node-ID proxy should not request an external IP.")

    provider.external_ip = fail_if_ip_is_requested

    cmd_runner = SSHCommandRunner(
        log_prefix="prefix",
        node_id=node_id,
        provider=provider,
        auth_config={
            **auth_config,
            "ssh_proxy_command": proxy_command,
            "ssh_proxy_use_node_id": True,
        },
        cluster_name="cluster",
        process_runner=process_runner,
        use_internal_ip=False,
    )

    cmd_runner.run_rsync_up("/local/source", "/remote/target", options={})

    upload_command = process_runner.calls[0]
    assert f"ray@{node_id}:/remote/target" in upload_command

    process_runner.clear_history()

    cmd_runner.run_rsync_down("/remote/source", "/local/target")

    download_command = process_runner.calls[0]
    assert f"ray@{node_id}:/remote/source" in download_command


def test_ssh_command_runner_strips_profile_output():
    """Regression test for https://github.com/ray-project/ray/issues/62045.

    Login shells may print a MOTD or other banners around the command's own
    output. Captured output must contain only what the command printed.
    """
    process_runner = MockProcessRunner()
    provider = MockProvider()
    provider.create_node({}, {}, 1)
    cmd_runner = SSHCommandRunner(
        log_prefix="prefix",
        node_id="0",
        provider=provider,
        auth_config=auth_config,
        cluster_name="cluster",
        process_runner=process_runner,
        use_internal_ip=False,
    )
    process_runner.respond_to_call(
        "echo hello",
        [
            "Welcome to the node, disk quota is 95% full\r\n"
            f"{_OUTPUT_START_MARKER}\r\nhello\r\n\r\n{_OUTPUT_END_MARKER}\r\n"
            "logout banner\r\n"
        ],
    )

    assert cmd_runner.run("echo hello", with_output=True) == b"hello"
    process_runner.assert_has_call("1.2.3.4", pattern=_OUTPUT_START_MARKER)
    process_runner.assert_has_call("1.2.3.4", pattern="exit \\$__ray_status")


@pytest.mark.parametrize(
    "output",
    [b"plain output with no markers", b"only " + _OUTPUT_START_MARKER.encode()],
)
def test_strip_output_markers_passthrough(output):
    assert _strip_output_markers(output) == output


def test_docker_command_runner():
    process_runner = MockProcessRunner()
    provider = MockProvider()
    provider.create_node({}, {}, 1)
    cluster_name = "cluster"
    ssh_control_hash = hashlib.sha256(cluster_name.encode()).hexdigest()
    ssh_user_hash = hashlib.sha256(getuser().encode()).hexdigest()
    ssh_control_path = "/tmp/ray_ssh_{}/{}".format(
        ssh_user_hash[:10], ssh_control_hash[:10]
    )
    docker_config = {"container_name": "container"}
    args = {
        "log_prefix": "prefix",
        "node_id": "0",
        "provider": provider,
        "auth_config": auth_config,
        "cluster_name": cluster_name,
        "process_runner": process_runner,
        "use_internal_ip": False,
        "docker_config": docker_config,
    }
    cmd_runner = DockerCommandRunner(**args)
    assert len(process_runner.calls) == 0, "No calls should be made in ctor"

    env_vars = {"var1": 'quote between this " and this', "var2": "123"}
    cmd_runner.run("echo hello", environment_variables=env_vars)

    # This string is insane because there are an absurd number of embedded
    # quotes. While this is a ridiculous string, the escape behavior is
    # important and somewhat difficult to get right for environment variables.
    cmd = """'source ~/.bashrc; export OMP_NUM_THREADS=1 PYTHONWARNINGS=ignore && (docker exec -it  container /bin/bash -c '"'"'bash --login -c -i '"'"'"'"'"'"'"'"'source ~/.bashrc; export OMP_NUM_THREADS=1 PYTHONWARNINGS=ignore && (export var1='"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"quote between this \\" and this"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"';export var2='"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"123"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"'"';echo hello)'"'"'"'"'"'"'"'"''"'"' )'"""  # noqa: E501

    expected = [
        "ssh",
        "-tt",
        "-i",
        "8265.pem",
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "ExitOnForwardFailure=yes",
        "-o",
        "ServerAliveInterval=5",
        "-o",
        "ServerAliveCountMax=3",
        "-o",
        "ControlMaster=auto",
        "-o",
        "ControlPath={}/%C".format(ssh_control_path),
        "-o",
        "ControlPersist=10s",
        "-o",
        "ConnectTimeout=120s",
        "ray@1.2.3.4",
        "bash",
        "--login",
        "-c",
        "-i",
        cmd,
    ]
    # Much easier to debug this loop than the function call.
    for x, y in zip(process_runner.calls[0], expected):
        print(f"expeted:\t{y}")
        print(f"actual: \t{x}")
        assert x == y
    process_runner.assert_has_call("1.2.3.4", exact=expected)


def test_docker_rsync():
    process_runner = MockProcessRunner()
    provider = MockProvider()
    provider.create_node({}, {}, 1)
    cluster_name = "cluster"
    docker_config = {"container_name": "container"}
    args = {
        "log_prefix": "prefix",
        "node_id": "0",
        "provider": provider,
        "auth_config": auth_config,
        "cluster_name": cluster_name,
        "process_runner": process_runner,
        "use_internal_ip": False,
        "docker_config": docker_config,
    }
    cmd_runner = DockerCommandRunner(**args)

    local_mount = "/home/ubuntu/base/mount/"
    remote_mount = "/root/protected_mount/"
    docker_mount_prefix = get_docker_host_mount_location(cluster_name)
    remote_host_mount = f"{docker_mount_prefix}{remote_mount}"

    local_file = "/home/ubuntu/base-file"
    remote_file = "/root/protected-file"
    remote_host_file = f"{docker_mount_prefix}{remote_file}"

    process_runner.respond_to_call("docker inspect -f", ["true"])
    cmd_runner.run_rsync_up(
        local_mount, remote_mount, options={"docker_mount_if_possible": True}
    )

    # Make sure we do not copy directly to raw destination
    process_runner.assert_not_has_call(
        "1.2.3.4", pattern=f"-avz {local_mount} ray@1.2.3.4:{remote_mount}"
    )
    process_runner.assert_not_has_call("1.2.3.4", pattern=f"mkdir -p {remote_mount}")
    # No rsync -e.*docker exec -i for file_mounts
    process_runner.assert_not_has_call("1.2.3.4", pattern="rsync -e.*docker exec -i")
    process_runner.assert_has_call(
        "1.2.3.4", pattern=f"-avz {local_mount} ray@1.2.3.4:{remote_host_mount}"
    )
    process_runner.clear_history()
    ##############################

    process_runner.respond_to_call("docker inspect -f", ["true"])
    cmd_runner.run_rsync_up(
        local_file, remote_file, options={"docker_mount_if_possible": False}
    )

    # Make sure we do not copy directly to raw destination
    process_runner.assert_not_has_call(
        "1.2.3.4", pattern=f"-avz {local_file} ray@1.2.3.4:{remote_file}"
    )
    process_runner.assert_not_has_call("1.2.3.4", pattern=f"mkdir -p {remote_file}")

    process_runner.assert_has_call("1.2.3.4", pattern="rsync -e.*docker exec -i")
    process_runner.assert_has_call(
        "1.2.3.4", pattern=f"-avz {local_file} ray@1.2.3.4:{remote_host_file}"
    )
    process_runner.clear_history()
    ##############################

    cmd_runner.run_rsync_down(
        remote_mount, local_mount, options={"docker_mount_if_possible": True}
    )

    process_runner.assert_not_has_call("1.2.3.4", pattern="rsync -e.*docker exec -i")
    process_runner.assert_not_has_call(
        "1.2.3.4", pattern=f"-avz ray@1.2.3.4:{remote_mount} {local_mount}"
    )
    process_runner.assert_has_call(
        "1.2.3.4", pattern=f"-avz ray@1.2.3.4:{remote_host_mount} {local_mount}"
    )

    process_runner.clear_history()
    ##############################

    cmd_runner.run_rsync_down(
        remote_file, local_file, options={"docker_mount_if_possible": False}
    )

    process_runner.assert_has_call("1.2.3.4", pattern="rsync -e.*docker exec -i")
    process_runner.assert_not_has_call(
        "1.2.3.4", pattern=f"-avz ray@1.2.3.4:{remote_file} {local_file}"
    )
    process_runner.assert_has_call(
        "1.2.3.4", pattern=f"-avz ray@1.2.3.4:{remote_host_file} {local_file}"
    )


def test_rsync_exclude_and_filter():
    process_runner = MockProcessRunner()
    provider = MockProvider()
    provider.create_node({}, {}, 1)
    cluster_name = "cluster"
    args = {
        "log_prefix": "prefix",
        "node_id": "0",
        "provider": provider,
        "auth_config": auth_config,
        "cluster_name": cluster_name,
        "process_runner": process_runner,
        "use_internal_ip": False,
    }
    cmd_runner = SSHCommandRunner(**args)

    local_mount = "/home/ubuntu/base/mount/"
    remote_mount = "/root/protected_mount/"

    process_runner.respond_to_call("docker inspect -f", ["true"])
    cmd_runner.run_rsync_up(
        local_mount,
        remote_mount,
        options={
            "docker_mount_if_possible": True,
            "rsync_exclude": ["test"],
            "rsync_filter": [".ignore"],
        },
    )

    process_runner.assert_has_call(
        "1.2.3.4", pattern="--exclude test --filter dir-merge,- .ignore"
    )


def test_rsync_without_exclude_and_filter():
    process_runner = MockProcessRunner()
    provider = MockProvider()
    provider.create_node({}, {}, 1)
    cluster_name = "cluster"
    args = {
        "log_prefix": "prefix",
        "node_id": "0",
        "provider": provider,
        "auth_config": auth_config,
        "cluster_name": cluster_name,
        "process_runner": process_runner,
        "use_internal_ip": False,
    }
    cmd_runner = SSHCommandRunner(**args)

    local_mount = "/home/ubuntu/base/mount/"
    remote_mount = "/root/protected_mount/"

    process_runner.respond_to_call("docker inspect -f", ["true"])
    cmd_runner.run_rsync_up(
        local_mount,
        remote_mount,
        options={
            "docker_mount_if_possible": True,
        },
    )

    process_runner.assert_not_has_call("1.2.3.4", pattern="--exclude test")
    process_runner.assert_not_has_call(
        "1.2.3.4", pattern="--filter dir-merge,- .ignore"
    )


@pytest.mark.parametrize("run_option_type", ["run_options", "head_run_options"])
def test_docker_shm_override(run_option_type):
    process_runner = MockProcessRunner()
    provider = MockProvider()
    provider.create_node({}, {}, 1)
    cluster_name = "cluster"

    docker_config = {
        "container_name": "container",
        "image": "rayproject/ray:latest",
        run_option_type: ["--shm-size=80g"],
    }
    args = {
        "log_prefix": "prefix",
        "node_id": "0",
        "provider": provider,
        "auth_config": auth_config,
        "cluster_name": cluster_name,
        "process_runner": process_runner,
        "use_internal_ip": False,
        "docker_config": docker_config,
    }
    cmd_runner = DockerCommandRunner(**args)

    process_runner.respond_to_call("json .Config.Env", 2 * ["[]"])
    cmd_runner.run_init(as_head=True, file_mounts={}, sync_run_yet=True)

    # Ensure the user-provided SHM size is used.
    process_runner.assert_has_call("1.2.3.4", pattern="--shm-size=80g")

    # Ensure that SHM auto detection is bypassed
    process_runner.assert_not_has_call("1.2.3.4", pattern="/proc/meminfo")


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
