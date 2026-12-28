import asyncio
import copy
import logging
import os
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Union

from ray._common.utils import try_to_create_directory
from ray._private.runtime_env.context import RuntimeEnvContext
from ray._private.runtime_env.plugin import RuntimeEnvPlugin
from ray.exceptions import RuntimeEnvSetupError

default_logger = logging.getLogger(__name__)

# CNPerf options used when runtime_env={"cnperf": "default"}.
CNPERF_DEFAULT_CONFIG: Dict[str, str] = {
    "o": "worker_process_%p",
}

# Run the Ray worker in its own process group so Ray's worker process-group
# cleanup (SIGKILL) targets only the worker and lets cnperf-cli finish flushing
# its .cnperf-rep report.
_WORKER_SETPGRP_LAUNCHER = (
    "import os, sys; os.setpgrp(); os.execvp(sys.argv[1], sys.argv[1:])"
)


def parse_cnperf_config(cnperf_config: Dict[str, str]) -> List[str]:
    """Convert a dictionary of CNPerf record options into a CLI command list.

    Args:
        cnperf_config: Mapping from ``cnperf-cli record`` option names (without
            leading dashes) to their string values.

    Returns:
        The ``cnperf-cli record`` command line split into a list of strings.
    """
    cnperf_cmd = ["cnperf-cli", "record"]
    for option, option_val in cnperf_config.items():
        # Follow GNU argument syntax conventions:
        # https://www.gnu.org/software/libc/manual/html_node/Argument-Syntax.html
        if len(option) > 1:
            cnperf_cmd.append(f"--{option}={option_val}")
        else:
            cnperf_cmd += [f"-{option}", option_val]
    return cnperf_cmd


def _format_shell_cmd(cnperf_cmd: List[str]) -> str:
    """Shell-quote ``cnperf-cli`` argv for bash, expanding ``%p`` to ``$$``.

    Args:
        cnperf_cmd: The ``cnperf-cli record`` argv list.

    Returns:
        The shell-escaped command string.
    """
    quoted: List[str] = []
    for arg in cnperf_cmd:
        if "%p" in arg:
            quoted.append(
                '"$$"'.join(shlex.quote(p) if p else "" for p in arg.split("%p"))
            )
        else:
            quoted.append(shlex.quote(arg))
    return " ".join(quoted)


class CNPerfPlugin(RuntimeEnvPlugin):
    """Runtime environment plugin for Cambricon CNPerf profiling."""

    name = "_cnperf"

    def __init__(self, resources_dir: str):
        session_dir, _ = os.path.split(resources_dir)
        self._cnperf_dir = Path(session_dir) / "logs" / "cnperf"
        try_to_create_directory(self._cnperf_dir)

    def _resolve_config(
        self, cnperf_config: Union[str, Dict[str, str]]
    ) -> Dict[str, str]:
        """Validate and return a fresh copy of the CNPerf option dictionary.

        Args:
            cnperf_config: Either ``"default"`` or a dictionary of
                ``cnperf-cli record`` options.

        Returns:
            A fresh copy of the resolved option dictionary.
        """
        if isinstance(cnperf_config, str):
            if cnperf_config == "default":
                return copy.deepcopy(CNPERF_DEFAULT_CONFIG)
            raise RuntimeEnvSetupError(
                f"Unsupported cnperf config: {cnperf_config}. "
                "The supported config is 'default' or "
                "Dictionary of cnperf options"
            )
        if not isinstance(cnperf_config, dict):
            raise RuntimeEnvSetupError(
                f"Unsupported cnperf config: {cnperf_config}. "
                "The supported config is 'default' or "
                "Dictionary of cnperf options"
            )
        if not all(
            isinstance(k, str) and isinstance(v, str) for k, v in cnperf_config.items()
        ):
            raise RuntimeEnvSetupError(
                "CNPerf option keys and values must be strings."
            )
        return copy.deepcopy(cnperf_config)

    async def _check_cnperf_script(
        self, cnperf_config: Dict[str, str]
    ) -> Tuple[bool, Optional[str]]:
        """Validate that ``cnperf-cli record`` accepts the given options.

        Args:
            cnperf_config: Dictionary mapping CNPerf option names to values.

        Returns:
            A tuple ``(is_valid, error_msg)`` indicating whether the options
            succeeded and any error message on failure.
        """
        try_to_create_directory(self._cnperf_dir)
        with tempfile.TemporaryDirectory(
            dir=self._cnperf_dir, prefix="validate_"
        ) as tmp_dir:
            config_copy = copy.deepcopy(cnperf_config)
            config_copy["o"] = str(Path(tmp_dir) / "test")
            cnperf_cmd = parse_cnperf_config(config_copy)

            try:
                process = await asyncio.create_subprocess_exec(
                    *cnperf_cmd,
                    sys.executable,
                    "-c",
                    "",
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                stdout, stderr = await process.communicate()
            except FileNotFoundError:
                return False, "cnperf-cli is not installed"

            stderr_text = stderr.decode("utf-8", errors="replace").strip()
            stdout_text = stdout.decode("utf-8", errors="replace").strip()
            error_msg = stderr_text if stderr_text else stdout_text
            if process.returncode == 0:
                return True, None
            return False, error_msg

    async def create(
        self,
        uri: Optional[str],
        runtime_env: "RuntimeEnv",  # noqa: F821
        context: RuntimeEnvContext,
        logger: logging.Logger = default_logger,
    ) -> int:
        cnperf_config = runtime_env.cnperf()
        if not cnperf_config:
            return 0

        if sys.platform != "linux":
            raise RuntimeEnvSetupError("CNPerf CLI is only available in Linux.")

        resolved = self._resolve_config(cnperf_config)
        is_valid, error_msg = await self._check_cnperf_script(resolved)
        if not is_valid:
            logger.warning(error_msg)
            raise RuntimeEnvSetupError(
                "cnperf-cli record failed to run with the following "
                f"error message:\n {error_msg}"
            )
        return 0

    def modify_context(
        self,
        uris: List[str],
        runtime_env: "RuntimeEnv",  # noqa: F821
        context: RuntimeEnvContext,
        logger: Optional[logging.Logger] = default_logger,
    ):
        cnperf_config = runtime_env.cnperf()
        if not cnperf_config:
            return

        resolved = self._resolve_config(cnperf_config)
        output_path = self._cnperf_dir / (
            resolved.get("o") or CNPERF_DEFAULT_CONFIG["o"]
        )
        try_to_create_directory(output_path.parent)
        resolved["o"] = str(output_path)

        cnperf_cmd = parse_cnperf_config(resolved)
        if logger is not None:
            logger.info("Running CNPerf profiler")
        launcher = shlex.join([sys.executable, "-c", _WORKER_SETPGRP_LAUNCHER])
        context.py_executable = (
            f"{_format_shell_cmd(cnperf_cmd)} {launcher} {context.py_executable}"
        )
