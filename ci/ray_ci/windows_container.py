import os
import subprocess
import sys
from typing import List, Optional, Tuple

from ci.ray_ci.container import Container

WORKDIR = "C:\\rayci"

# Windows resolves "localhost" to ::1 before 127.0.0.1. When the listener is
# IPv4-only, each connect waits for the IPv6 attempt to time out first: about
# 1s on Windows Server 2019 and 2s on Windows Server 2022. Raising the
# precedence of the IPv4-mapped prefix makes "localhost" connect over IPv4
# first. The setting is per container and does not persist from the image
# build, so it has to be applied at the start of a container run.
#
# It is opt-in per CI step, by setting this environment variable to "1" before
# running the step's command. The Serve steps set it: their tests time out on
# the slower connect. It is left off elsewhere because it changes which
# ephemeral ports long-lived processes get.
PREFER_IPV4_LOCALHOST_ENV = "RAYCI_WINDOWS_PREFER_IPV4_LOCALHOST"

# MSYS2_ARG_CONV_EXCL stops bash from rewriting the prefix argument as a path.
# Output goes to stderr because some callers parse the stdout of the script.
_PREFER_IPV4_COMMAND = (
    "MSYS2_ARG_CONV_EXCL='*' netsh interface ipv6 set prefixpolicy "
    "::ffff:0:0/96 60 4 >&2 || true"
)


class WindowsContainer(Container):
    def install_ray(
        self, build_type: Optional[str] = None, mask: Optional[str] = None
    ) -> List[str]:
        assert not build_type, f"Windows does not support build type: {build_type}"
        assert not mask, f"Windows does not support install mask: {mask}"

        bazel_cache = os.environ.get("BUILDKITE_BAZEL_CACHE_URL", "")
        pipeline_id = os.environ.get("BUILDKITE_PIPELINE_ID", "")
        cache_readonly = os.environ.get("BUILDKITE_CACHE_READONLY", "")
        subprocess.check_call(
            [
                "docker",
                "build",
                "--build-arg",
                f"BASE_IMAGE={self._get_docker_image()}",
                "--build-arg",
                f"BUILDKITE_BAZEL_CACHE_URL={bazel_cache}",
                "--build-arg",
                f"BUILDKITE_PIPELINE_ID={pipeline_id}",
                "--build-arg",
                f"BUILDKITE_CACHE_READONLY={cache_readonly}",
                "-t",
                self._get_docker_image(),
                "-f",
                "C:\\workdir\\ci\\ray_ci\\windows\\tests.env.Dockerfile",
                "C:\\workdir",
            ],
            stdout=sys.stdout,
            stderr=sys.stderr,
        )

    def get_run_command(
        self,
        script: List[str],
        network: Optional[str] = None,
        gpu_ids: Optional[List[int]] = None,
        volumes: Optional[List[str]] = None,
    ) -> List[str]:
        if os.environ.get(PREFER_IPV4_LOCALHOST_ENV) == "1":
            script = [_PREFER_IPV4_COMMAND] + script
        return super().get_run_command(
            script,
            network=network,
            gpu_ids=gpu_ids,
            volumes=volumes,
        )

    def get_run_command_shell(self) -> List[str]:
        return ["bash", "-c"]

    def get_run_command_extra_args(
        self,
        gpu_ids: Optional[List[int]] = None,
    ) -> List[str]:
        assert not gpu_ids, "Windows does not support gpu ids"
        return ["--workdir", WORKDIR]

    def get_artifact_mount(self) -> Tuple[str, str]:
        return ("C:\\tmp\\artifacts", "C:\\artifact-mount")
