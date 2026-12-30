import os
import sys
from typing import List
from unittest import mock

import pytest

from ci.ray_ci.container import _DOCKER_ENV
from ci.ray_ci.windows_container import (
    _PREFER_IPV4_COMMAND,
    PREFER_IPV4_LOCALHOST_ENV,
    WindowsContainer,
)


def test_install_ray() -> None:
    install_ray_cmds = []

    def _mock_subprocess(inputs: List[str], stdout, stderr) -> None:
        install_ray_cmds.append(inputs)

    with mock.patch(
        "subprocess.check_call", side_effect=_mock_subprocess
    ), mock.patch.dict(
        "os.environ",
        {
            "BUILDKITE_BAZEL_CACHE_URL": "http://hi.com",
            "BUILDKITE_CACHE_READONLY": "true",
            "BUILDKITE_PIPELINE_ID": "woot",
        },
    ):
        WindowsContainer("hi").install_ray()
        image = "029272617770.dkr.ecr.us-west-2.amazonaws.com/rayproject/citemp:hi"
        assert install_ray_cmds[-1] == [
            "docker",
            "build",
            "--build-arg",
            f"BASE_IMAGE={image}",
            "--build-arg",
            "BUILDKITE_BAZEL_CACHE_URL=http://hi.com",
            "--build-arg",
            "BUILDKITE_PIPELINE_ID=woot",
            "--build-arg",
            "BUILDKITE_CACHE_READONLY=true",
            "-t",
            image,
            "-f",
            "C:\\workdir\\ci\\ray_ci\\windows\\tests.env.Dockerfile",
            "C:\\workdir",
        ]


def _expected_run_command(container: WindowsContainer, script: str) -> list:
    envs = []
    for env in _DOCKER_ENV:
        envs.extend(["--env", env])

    artifact_mount_host, artifact_mount_container = container.get_artifact_mount()
    return (
        [
            "docker",
            "run",
            "-i",
            "--rm",
            "--volume",
            f"{artifact_mount_host}:{artifact_mount_container}",
        ]
        + envs
        + [
            "--volume",
            "/hi:/hello",
            "--workdir",
            "C:\\rayci",
            "029272617770.dkr.ecr.us-west-2.amazonaws.com/rayproject/citemp:test",
            "bash",
            "-c",
            script,
        ]
    )


def test_get_run_command() -> None:
    container = WindowsContainer("test", volumes=["/hi:/hello"])
    with mock.patch.dict(os.environ, clear=False):
        os.environ.pop(PREFER_IPV4_LOCALHOST_ENV, None)
        assert container.get_run_command(["hi", "hello"]) == _expected_run_command(
            container, "hi\nhello"
        )


def test_get_run_command_prefer_ipv4_localhost() -> None:
    container = WindowsContainer("test", volumes=["/hi:/hello"])
    with mock.patch.dict(os.environ, {PREFER_IPV4_LOCALHOST_ENV: "1"}):
        assert container.get_run_command(["hi", "hello"]) == _expected_run_command(
            container, f"{_PREFER_IPV4_COMMAND}\nhi\nhello"
        )
    # The IPv4 preference must not write to stdout: callers such as the bazel
    # query in the test sharding code parse the stdout of the script.
    assert ">&2" in _PREFER_IPV4_COMMAND


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
