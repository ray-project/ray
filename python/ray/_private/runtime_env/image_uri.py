import asyncio
import json
import logging
import os
import shlex
import subprocess
import sys
import tempfile
from typing import FrozenSet, List, Optional

from ray._private.authentication.authentication_token_setup import (
    _get_default_token_path,
)
from ray._private.authentication.authentication_utils import is_token_auth_enabled
from ray._private.runtime_env.context import (
    RuntimeEnvContext,
    expand_run_option,
)
from ray._private.runtime_env.plugin import RuntimeEnvPlugin

default_logger = logging.getLogger(__name__)

_CGROUP_MANAGER = "--cgroup-manager=cgroupfs"
_USER_NAMESPACE = "--userns=keep-id"


async def validate_worker_resource_limits_support(*, cpu: bool, memory: bool) -> None:
    """Check the requested controllers using the same Podman wrapper as the worker."""
    if not cpu and not memory:
        return
    if sys.platform != "linux":
        raise RuntimeError(
            "Per-worker container CPU and memory limits are supported only on Linux."
        )

    # The agent may be unprivileged even when the podman wrapper runs as root.
    # Keep stderr (including Podman warnings) separate from the JSON output.
    try:
        result = await asyncio.to_thread(
            subprocess.run,
            ["podman", _CGROUP_MANAGER, "info", "--format", "json"],
            capture_output=True,
            check=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError) as e:
        raise RuntimeError(
            f"Failed to check cgroup support with podman info: {e}"
        ) from e

    try:
        host = json.loads(result.stdout)["host"]
        rootless = host["security"]["rootless"]
        version = host["cgroupVersion"]
        controllers = host["cgroupControllers"]
        if (
            not isinstance(rootless, bool)
            or version not in ("v1", "v2")
            or not isinstance(controllers, list)
        ):
            raise ValueError("unexpected cgroup information")
    except (KeyError, TypeError, ValueError) as e:
        raise RuntimeError(f"Invalid cgroup information from podman info: {e}") from e

    if rootless and version == "v1":
        raise RuntimeError(
            "Per-worker container CPU and memory limits require cgroup v2 when "
            "Podman runs rootless. Use cgroup v2 or run Podman as root."
        )
    for name, required in (("cpu", cpu), ("memory", memory)):
        if required and name not in controllers:
            raise RuntimeError(
                f"Podman reports no {name} controller for cgroup {version}. "
                f"Enable or delegate the {name} controller to Podman."
            )


def validate_worker_resource_limits(
    cpu_period_us: int, cpu_quota_us: int, memory_bytes: int
) -> None:
    """Reject invalid CFS or memory limits before setting up a runtime environment."""
    if (cpu_period_us == 0) != (cpu_quota_us == 0):
        raise ValueError("CPU period and quota must either both be set or both be zero")
    if cpu_period_us < 0 or cpu_quota_us < 0 or memory_bytes < 0:
        raise ValueError("Worker resource limits cannot be negative")
    if cpu_period_us > 0 and not 1000 <= cpu_period_us <= 1_000_000:
        raise ValueError("CPU period must be between 1000 and 1000000 microseconds")
    if 0 < cpu_quota_us < 1000:
        raise ValueError("CPU quota must be at least 1000 microseconds")


def apply_worker_resource_limits(
    context: RuntimeEnvContext,
    cpu_period_us: int,
    cpu_quota_us: int,
    memory_bytes: int,
) -> None:
    """Add one worker's normalized cgroup limits to its Podman command."""
    validate_worker_resource_limits(cpu_period_us, cpu_quota_us, memory_bytes)
    if cpu_period_us == 0 and memory_bytes == 0:
        return

    if context.container.get("command", [])[:2] != ["podman", "run"]:
        raise RuntimeError(
            "Cannot apply per-worker resource limits: the image_uri runtime "
            "environment did not produce the expected Podman worker context."
        )

    options = []
    if cpu_period_us > 0:
        options.extend(
            [
                f"--cpu-period={cpu_period_us}",
                f"--cpu-quota={cpu_quota_us}",
            ]
        )
    if memory_bytes > 0:
        options.append(f"--memory={memory_bytes}b")

    context.container["run_options"].extend(options)


async def _create_impl(
    image_uri: str, logger: logging.Logger, controllers: FrozenSet[str] = frozenset()
):
    # Pull image if it doesn't exist
    # Also get path to `default_worker.py` inside the image.
    with tempfile.TemporaryDirectory() as tmpdir:
        os.chmod(tmpdir, 0o777)
        result_file = os.path.join(tmpdir, "worker_path.txt")
        # Exercise cgroupfs while discovering the worker path. The fixed limits
        # let Python import Ray even when a worker requests a tiny CPU fraction.
        options = []
        if controllers:
            options.extend([_CGROUP_MANAGER, _USER_NAMESPACE])
        if "cpu" in controllers:
            options.extend(["--cpu-period=100000", "--cpu-quota=100000"])
        if "memory" in controllers:
            options.append("--memory=1073741824b")
        get_worker_path_script = """
from pathlib import Path
import sys
import ray._private.workers.default_worker as dw

if len(sys.argv) > 1:
    root = Path("/sys/fs/cgroup")
    groups = {}
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        _, names, path = line.split(":", 2)
        for name in names.split(","):
            mount = root / name if (root / name).exists() else root / names
            groups[name] = mount / path.lstrip("/")
    v2 = (root / "cgroup.controllers").exists()
    if "cpu" in sys.argv:
        if v2:
            cpu = (groups[""] / "cpu.max").read_text().split()
        else:
            cpu = [(groups["cpu"] / ("cpu.cfs_" + f + "_us")).read_text().strip()
                   for f in ("quota", "period")]
        if cpu != ["100000", "100000"]:
            raise RuntimeError("Podman did not enforce the CPU quota with cgroupfs")
    if "memory" in sys.argv:
        mem = groups[""] / "memory.max" if v2 else groups["memory"] / "memory.limit_in_bytes"
        if mem.read_text().strip() != "1073741824":
            raise RuntimeError("Podman did not enforce the memory limit with cgroupfs")
with open('/shared/worker_path.txt', 'w') as f:
    f.write(dw.__file__)
"""
        cmd = [
            "podman",
            "run",
            "--rm",
            *options,
            "-v",
            f"{tmpdir}:/shared:Z",
            image_uri,
            "python",
            "-c",
            get_worker_path_script,
            *sorted(controllers),
        ]

        logger.info("Pulling image %s", image_uri)

        process = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )

        stdout, stderr = await process.communicate()

        if process.returncode != 0:
            raise RuntimeError(
                f"Podman command failed: cmd={cmd}, returncode={process.returncode}, stdout={stdout.decode()}, stderr={stderr.decode()}"
            )

        if not os.path.exists(result_file):
            raise FileNotFoundError(
                f"Worker path file not created when getting worker path for image {image_uri}"
            )

        with open(result_file, "r") as f:
            worker_path = f.read().strip()

        if not worker_path.endswith(".py"):
            raise ValueError(
                f"Invalid worker path inferred in image {image_uri}: {worker_path}"
            )

        logger.info(f"Inferred worker path in image {image_uri}: {worker_path}")
        return worker_path


def _modify_context_impl(
    image_uri: str,
    worker_path: str,
    run_options: Optional[List[str]],
    context: RuntimeEnvContext,
    logger: logging.Logger,
    ray_tmp_dir: str,
):
    context.override_worker_entrypoint = worker_path

    container_driver = "podman"
    container_command = [
        container_driver,
        "run",
        "-v",
        ray_tmp_dir + ":" + ray_tmp_dir,
        _CGROUP_MANAGER,
        "--network=host",
        "--pid=host",
        "--ipc=host",
        # NOTE(zcin): Mounted volumes in rootless containers are
        # owned by the user `root`. The user on host (which will
        # usually be `ray` if this is being run in a ray docker
        # image) who started the container is mapped using user
        # namespaces to the user `root` in a rootless container. In
        # order for the Ray Python worker to access the mounted ray
        # tmp dir, we need to use keep-id mode which maps the user
        # as itself (instead of as `root`) into the container.
        # https://www.redhat.com/sysadmin/rootless-podman-user-namespace-modes
        _USER_NAMESPACE,
    ]

    # Ray-owned values for the container. The job's env_vars and the host's
    # RAY_* vars are added when the worker is exec'd; see
    # RuntimeEnvContext._exec_container_worker.
    ray_container_env = dict()

    # A token kept only in a file has no value in podman's environment to pass
    # by name, so mount the file read-only. A token in RAY_AUTH_TOKEN reaches
    # the container by name with the other RAY_* vars.
    if (
        is_token_auth_enabled()
        and "RAY_AUTH_TOKEN" not in context.env_vars
        and "RAY_AUTH_TOKEN" not in os.environ
    ):
        # Ignore the job's env_vars: a job-chosen path would mount any
        # host file the Ray user can read into the container.
        token_path = os.path.abspath(
            os.environ.get("RAY_AUTH_TOKEN_PATH") or _get_default_token_path()
        )
        if os.path.isfile(token_path):
            container_command.extend(["-v", f"{token_path}:{token_path}:ro"])
            ray_container_env["RAY_AUTH_TOKEN_PATH"] = token_path

    run_options = list(run_options or [])
    # Expanded at exec time, but checked here so a malformed item fails
    # runtime_env setup instead of every worker start.
    for run_option in run_options:
        expand_run_option(run_option, {})

    # Example:
    # podman run -v /tmp/ray:/tmp/ray
    # --cgroup-manager=cgroupfs --network=host --pid=host --ipc=host
    # --userns=keep-id rayproject/ray:nightly-py39
    logger.info(
        "Starting worker in container with prefix %s %s",
        shlex.join(container_command + run_options),
        image_uri,
    )

    context.container = {
        "command": container_command,
        "run_options": run_options,
        "image": image_uri,
        "entrypoint": "python",
        "env_vars": ray_container_env,
    }


class ImageURIPlugin(RuntimeEnvPlugin):
    """Starts worker in a container of a custom image."""

    name = "image_uri"

    @staticmethod
    def get_compatible_keys():
        return {"image_uri", "config", "env_vars"}

    def __init__(self, ray_tmp_dir: str, controllers: FrozenSet[str] = frozenset()):
        self._ray_tmp_dir = ray_tmp_dir
        self._controllers = controllers

    def with_limit_checks(self, controllers: FrozenSet[str]):
        # Keep request-specific checks off the shared plugin instance.
        return type(self)(self._ray_tmp_dir, controllers)

    async def create(
        self,
        uri: Optional[str],
        runtime_env: "RuntimeEnv",  # noqa: F821
        context: RuntimeEnvContext,
        logger: logging.Logger,
    ) -> float:
        if not runtime_env.image_uri():
            return

        self.worker_path = await _create_impl(
            runtime_env.image_uri(), logger, self._controllers
        )

    def modify_context(
        self,
        uris: List[str],
        runtime_env: "RuntimeEnv",  # noqa: F821
        context: RuntimeEnvContext,
        logger: Optional[logging.Logger] = default_logger,
    ):
        if not runtime_env.image_uri():
            return

        _modify_context_impl(
            runtime_env.image_uri(),
            self.worker_path,
            [],
            context,
            logger,
            self._ray_tmp_dir,
        )


class ContainerPlugin(RuntimeEnvPlugin):
    """Starts worker in container."""

    name = "container"

    def __init__(self, ray_tmp_dir: str):
        self._ray_tmp_dir = ray_tmp_dir

    async def create(
        self,
        uri: Optional[str],
        runtime_env: "RuntimeEnv",  # noqa: F821
        context: RuntimeEnvContext,
        logger: logging.Logger,
    ) -> float:
        if not runtime_env.has_py_container() or not runtime_env.py_container_image():
            return

        self.worker_path = await _create_impl(runtime_env.py_container_image(), logger)

    def modify_context(
        self,
        uris: List[str],
        runtime_env: "RuntimeEnv",  # noqa: F821
        context: RuntimeEnvContext,
        logger: Optional[logging.Logger] = default_logger,
    ):
        if not runtime_env.has_py_container() or not runtime_env.py_container_image():
            return

        if runtime_env.py_container_worker_path():
            logger.warning(
                "You are using `container.worker_path`, but the path to "
                "`default_worker.py` is now automatically detected from the image. "
                "`container.worker_path` is deprecated and will be removed in future "
                "versions."
            )

        _modify_context_impl(
            runtime_env.py_container_image(),
            runtime_env.py_container_worker_path() or self.worker_path,
            runtime_env.py_container_run_options(),
            context,
            logger,
            self._ray_tmp_dir,
        )
