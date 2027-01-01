"""Unit tests for `ray.autoscaler.launch_and_verify_cluster`."""
import os
import subprocess
import sys

import pytest
import yaml

# Needs boto3, botocore and google-cloud-storage, which test-requirements.txt
# installs for the core tests.
from ray.autoscaler import launch_and_verify_cluster as launcher


@pytest.mark.parametrize(
    "file_mounts",
    [
        {},
        # An empty `file_mounts:` key in the YAML.
        {"file_mounts": None},
        {"file_mounts": {"~/a": "/local/a"}},
    ],
)
def test_override_wheel_with_local_mounts_wheel_directory(file_mounts, tmp_path):
    wheel = tmp_path / "ray-2.61.0-cp310-cp310-manylinux2014_x86_64.whl"
    wheel.write_bytes(b"wheel")
    files_dir = tmp_path / "files"
    files_dir.mkdir()
    config = {
        "cluster_name": "test-cluster",
        "provider": {"type": "aws", "region": "us-west-2"},
        **file_mounts,
    }

    launcher.override_wheel_with_local(config, str(wheel), str(files_dir))

    # A directory, as `ray up` warns that Docker may not update a mounted file.
    local_dir = files_dir / launcher.REMOTE_WHEEL_DIR
    assert config["file_mounts"] == {
        **(file_mounts.get("file_mounts") or {}),
        f"~/{launcher.REMOTE_WHEEL_DIR}": str(local_dir),
    }
    assert (local_dir / wheel.name).read_bytes() == b"wheel"
    assert f"$HOME/{launcher.REMOTE_WHEEL_DIR}/{wheel.name}[default]" in (
        config["setup_commands"][-1]
    )
    # The wheel installs on the Python that the command before it sets up.
    assert config["setup_commands"][-2] == launcher.node_python_setup_command()


def _job_python() -> str:
    return f"{sys.version_info.major}.{sys.version_info.minor}"


@pytest.mark.parametrize(
    "docker_override,expected",
    [
        ("latest", "rayproject/ray:latest-py{py}"),
        ("latest-gpu", "rayproject/ray:latest-py{py}-gpu"),
        ("nightly", "rayproject/ray:nightly-py{py}"),
        ("commit", "rayproject/ray:2.61.0.abcdef-py{py}"),
        ("disable", None),
    ],
)
def test_get_docker_image_uses_job_python(docker_override, expected, monkeypatch):
    # Not a fixed Python, so that the image keeps matching the wheel when the
    # release tests move to another Python.
    monkeypatch.setattr(launcher.ray, "__version__", "2.61.0")
    monkeypatch.setattr(launcher.ray, "__commit__", "abcdef0123")
    py = _job_python().replace(".", "")

    assert launcher.get_docker_image(docker_override) == (
        expected and expected.format(py=py)
    )


@pytest.mark.parametrize(
    "provider, expected",
    [
        # The instance role of the AWS tests only manages clusters whose name
        # starts this way.
        ("aws", "ray-launcher-test-my-cluster-1700000000"),
        ("gcp", "my-cluster-1700000000"),
    ],
)
def test_unique_cluster_name(provider, expected, monkeypatch):
    monkeypatch.setattr(launcher.time, "time", lambda: 1700000000.5)
    config = {"cluster_name": "my-cluster", "provider": {"type": provider}}

    assert launcher.unique_cluster_name(config) == expected


@pytest.mark.parametrize(
    "config_file",
    ["tests/aws_cluster.yaml", "example-minimal.yaml", "example-full.yaml"],
)
def test_set_aws_head_instance_profile(config_file):
    """The configurations that the AWS release tests launch."""
    aws_dir = os.path.join(os.path.dirname(launcher.__file__), "aws")
    with open(os.path.join(aws_dir, config_file)) as f:
        config = yaml.safe_load(f)

    launcher.set_aws_head_instance_profile(config)

    profiles = {
        name: node_type["node_config"].get("IamInstanceProfile")
        for name, node_type in config["available_node_types"].items()
    }
    # Only the head node, which launches and terminates the worker nodes.
    assert profiles == {
        "ray.head.default": {"Name": "ray-cluster-launcher-test"},
        "ray.worker.default": None,
    }
    # `ray up` takes the head node's profile from here, and only looks for
    # its default one when there is none.
    filled = launcher.fillout_defaults(config)
    head_node_config = filled["available_node_types"][filled["head_node_type"]][
        "node_config"
    ]
    assert head_node_config["IamInstanceProfile"] == {
        "Name": "ray-cluster-launcher-test"
    }


def test_set_aws_head_instance_profile_needs_head_node_type(capsys):
    config = {"cluster_name": "c", "provider": {"type": "aws", "region": "us-west-2"}}

    with pytest.raises(SystemExit):
        launcher.set_aws_head_instance_profile(config)

    assert "ray.head.default" in capsys.readouterr().out
    assert "available_node_types" not in config


def test_aws_compute_config_uses_the_tests_instance_profile():
    """The node that runs the script has the profile it gives the head node."""
    path = os.path.join(
        os.path.dirname(launcher.__file__), "aws", "tests", "aws_compute.yaml"
    )
    with open(path) as f:
        # The cloud ID is a template expression, which isn't YAML.
        compute = yaml.safe_load(f.read().replace("{{", "'{{").replace("}}", "}}'"))

    assert compute["advanced_configurations_json"]["IamInstanceProfile"] == {
        "Name": launcher.AWS_INSTANCE_PROFILE
    }


@pytest.mark.parametrize("node_python_matches", [True, False])
def test_node_python_setup_command(node_python_matches, monkeypatch, tmp_path):
    """Runs the command on a fake node, with a fake `python`, `curl` and uv."""
    home = tmp_path / "home"
    home.mkdir()
    node_bin = tmp_path / "bin"
    node_bin.mkdir()
    node_python = node_bin / "python"
    if node_python_matches:
        node_python.symlink_to(sys.executable)
    else:
        # A Python of another version exits non-zero on the version check.
        node_python.write_text("#!/bin/sh\nexit 1\n")
        node_python.chmod(0o755)
    # Prints an installer that puts a fake uv where the real one puts uv.
    fake_uv = '#!/bin/sh\necho "$@" > "$HOME/uv_args"\n'
    curl = node_bin / "curl"
    curl.write_text(
        "#!/bin/sh\n"
        'echo "$@" > "$HOME/curl_args"\n'
        "cat <<'INSTALLER'\n"
        'mkdir -p "$UV_UNMANAGED_INSTALL"\n'
        f"printf '{fake_uv}' > \"$UV_UNMANAGED_INSTALL/uv\"\n"
        'chmod +x "$UV_UNMANAGED_INSTALL/uv"\n'
        "INSTALLER\n"
    )
    curl.chmod(0o755)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("PATH", f"{node_bin}:/usr/bin:/bin")

    subprocess.run(
        ["bash", "-c", launcher.node_python_setup_command()], check=True, cwd=tmp_path
    )

    env_name = f"ray_release_test_py{_job_python().replace('.', '')}"
    if node_python_matches:
        assert not (home / "curl_args").exists()
        assert not (home / ".bashrc").exists()
    else:
        assert (home / "curl_args").read_text().split()[-1] == (
            f"https://astral.sh/uv/{launcher.NODE_UV_VERSION}/install.sh"
        )
        assert (home / "uv_args").read_text().split() == [
            "venv",
            "--seed",
            "--python",
            _job_python(),
            f"{home}/{env_name}",
        ]
        # Unexpanded, as the default setup commands write it: sourcing expands it.
        path_line = f'export PATH="$HOME/{env_name}/bin:$PATH"\n'
        assert (home / ".bashrc").read_text() == path_line

        # A second run, with the node's Python first on the PATH again, keeps
        # the environment that is there and only puts it first again.
        (home / env_name / "bin").mkdir(parents=True)
        (home / env_name / "bin" / "python").symlink_to(sys.executable)
        (home / "curl_args").unlink()
        (home / "uv_args").unlink()
        subprocess.run(
            ["bash", "-c", launcher.node_python_setup_command()],
            check=True,
            cwd=tmp_path,
        )
        assert not (home / "curl_args").exists()
        assert not (home / "uv_args").exists()
        assert (home / ".bashrc").read_text() == path_line * 2


def test_find_local_ray_wheel_picks_job_python(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(launcher.ray, "__version__", "2.61.0")
    cp = "cp" + _job_python().replace(".", "")
    wheel = tmp_path / f"ray-2.61.0-{cp}-{cp}-manylinux2014_x86_64.whl"
    wheel.touch()
    # A wheel of another Python, which wouldn't install on the image.
    (tmp_path / "ray-2.61.0-cp39-cp39-manylinux2014_x86_64.whl").touch()

    assert launcher.find_local_ray_wheel() == str(wheel)


@pytest.mark.parametrize(
    "failing_command, cleanup_fails, expected_error",
    [
        # A passing run.
        (None, False, None),
        # `ray up` can fail after it has launched the head node.
        ("up", False, subprocess.CalledProcessError),
        ("exec", False, SystemExit),
        # A cleanup failure doesn't hide why the run failed...
        ("up", True, subprocess.CalledProcessError),
        ("exec", True, SystemExit),
        # ...and fails a run that was passing.
        (None, True, RuntimeError),
    ],
)
def test_run_ray_commands_always_cleans_up(
    failing_command, cleanup_fails, expected_error, monkeypatch
):
    def run(cmd, **kwargs):
        if cmd[1] == failing_command:
            raise subprocess.CalledProcessError(1, cmd, output=b"out", stderr=b"err")
        return subprocess.CompletedProcess(cmd, 0)

    cleanups = []

    def cleanup_cluster(config_yaml, cluster_config):
        cleanups.append(cluster_config)
        if cleanup_fails:
            raise RuntimeError("ray down failed")

    monkeypatch.setattr(launcher.subprocess, "run", run)
    monkeypatch.setattr(launcher.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(launcher, "print_head_node_diagnostics", lambda *args: None)
    monkeypatch.setattr(launcher, "cleanup_cluster", cleanup_cluster)

    def run_ray_commands():
        launcher.run_ray_commands(
            {"provider": {"type": "aws"}},
            "cluster.yaml",
            retries=2,
            no_config_cache=False,
        )

    if expected_error is None:
        run_ray_commands()
    else:
        with pytest.raises(expected_error):
            run_ray_commands()
    assert cleanups == ["cluster.yaml"]


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
