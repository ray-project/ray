"""Unit tests for `ray.autoscaler.launch_and_verify_cluster`."""
import sys

import pytest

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


def test_find_local_ray_wheel_picks_job_python(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(launcher.ray, "__version__", "2.61.0")
    cp = "cp" + _job_python().replace(".", "")
    wheel = tmp_path / f"ray-2.61.0-{cp}-{cp}-manylinux2014_x86_64.whl"
    wheel.touch()
    # A wheel of another Python, which wouldn't install on the image.
    (tmp_path / "ray-2.61.0-cp39-cp39-manylinux2014_x86_64.whl").touch()

    assert launcher.find_local_ray_wheel() == str(wheel)


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
