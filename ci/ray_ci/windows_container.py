import os
import subprocess
import sys
from typing import List, Optional, Tuple

from ci.ray_ci.container import Container

WORKDIR = "C:\\rayci"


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

    def get_run_command(self, script: List[str], *args, **kwargs) -> List[str]:
        # TEMPORARY (experimental-queue test): prefer IPv4 over IPv6 inside the
        # test container. On Server 2022 a connect to "localhost" tries ::1
        # first and takes 2s to fall back to 127.0.0.1 when the listener is
        # IPv4-only (1s on Server 2019). The setting does not carry over from
        # the image build, so set it when the container starts, then time one
        # localhost connect to show whether it took effect. Both write to stderr:
        # some callers parse the script's stdout.
        # RAYCI_WIN_LOCALHOST_FIX picks the variant, to compare their side
        # effects (the default one breaks the bundled Redis on Server 2022).
        netsh = "MSYS2_ARG_CONV_EXCL='*' netsh interface ipv6 "
        variant = os.environ.get("RAYCI_WIN_LOCALHOST_FIX", "prefixpolicy")
        fixes = {
            "none": [],
            "prefixpolicy": [netsh + "set prefixpolicy ::ffff:0:0/96 60 4 >&2 || true"],
            "hosts": [
                "echo '127.0.0.1 localhost' >> /c/Windows/System32/drivers/etc/hosts"
                " || true"
            ],
            "demote_v6": [netsh + "set prefixpolicy ::1/128 30 0 >&2 || true"],
            "full_table": [
                netsh + f"set prefixpolicy {prefix} {precedence} {label} >&2 || true"
                for prefix, precedence, label in [
                    ("::1/128", 50, 0),
                    ("::/0", 40, 1),
                    ("::ffff:0:0/96", 60, 4),
                    ("2002::/16", 30, 2),
                    ("2001::/32", 5, 5),
                    ("fc00::/7", 3, 13),
                    ("fec0::/10", 1, 11),
                    ("3ffe::/16", 1, 12),
                    ("::/96", 1, 3),
                ]
            ],
        }[variant]
        prefer_ipv4 = fixes + [
            f"echo 'localhost fix variant: {variant}' >&2",
            netsh + "show prefixpolicies >&2 || true",
            'python -c "import socket,time;s=socket.socket();'
            "s.bind(('127.0.0.1',0));s.listen();t=time.time();"
            "socket.create_connection(('localhost',s.getsockname()[1]));"
            "print('localhost connect seconds: %.2f' % (time.time()-t))\" >&2 || true",
        ]
        return super().get_run_command(prefer_ipv4 + script, *args, **kwargs)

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
