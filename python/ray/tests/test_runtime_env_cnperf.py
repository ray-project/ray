import shlex
import sys

import pytest

from ray._private.runtime_env.cnperf import (
    _WORKER_SETPGRP_LAUNCHER,
    CNPerfPlugin,
    parse_cnperf_config,
)
from ray._private.runtime_env.context import RuntimeEnvContext
from ray.exceptions import RuntimeEnvSetupError
from ray.runtime_env import RuntimeEnv


def test_parse_cnperf_config():
    """Verify parse_cnperf_config formats short and long CLI options."""
    cnperf_cmd = parse_cnperf_config(
        {
            "o": "single_dash",
            "two-dash": "double_dash",
        }
    )
    assert cnperf_cmd == [
        "cnperf-cli",
        "record",
        "-o",
        "single_dash",
        "--two-dash=double_dash",
    ]


def test_cnperf_modify_context(tmp_path):
    """Verify CNPerfPlugin.modify_context updates context.py_executable."""
    plugin = CNPerfPlugin(str(tmp_path / "runtime_resources"))
    expected_launcher = shlex.join([sys.executable, "-c", _WORKER_SETPGRP_LAUNCHER])

    # Unset cnperf must leave context.py_executable unchanged.
    noop_context = RuntimeEnvContext(py_executable="python")
    plugin.modify_context([], RuntimeEnv(), noop_context)
    assert noop_context.py_executable == "python"

    # Default config wraps py_executable with cnperf-cli record and setpgrp launcher.
    default_context = RuntimeEnvContext(py_executable="python")
    plugin.modify_context([], RuntimeEnv(cnperf="default"), default_context)
    default_output = str(tmp_path / "logs" / "cnperf" / "worker_process_")
    assert default_context.py_executable == (
        f'cnperf-cli record -o {shlex.quote(default_output)}"$$" '
        f"{expected_launcher} python"
    )

    # Custom options dict expands %p, creates subdirectories, and appends long flags.
    custom_context = RuntimeEnvContext(py_executable="python")
    plugin.modify_context(
        [],
        RuntimeEnv(cnperf={"o": "sub/custom_%p", "trace": "cnrt"}),
        custom_context,
    )
    assert (tmp_path / "logs" / "cnperf" / "sub").is_dir()
    custom_output = str(tmp_path / "logs" / "cnperf" / "sub" / "custom_")
    assert custom_context.py_executable == (
        f'cnperf-cli record -o {shlex.quote(custom_output)}"$$" '
        f"--trace=cnrt {expected_launcher} python"
    )


@pytest.mark.parametrize("bad_config", ["not_default", 123, {"o": 123}, {1: "a"}])
def test_cnperf_invalid_config(tmp_path, bad_config):
    """Verify unsupported CNPerf configs fail with RuntimeEnvSetupError."""
    plugin = CNPerfPlugin(str(tmp_path / "runtime_resources"))
    context = RuntimeEnvContext(py_executable="python")
    with pytest.raises(RuntimeEnvSetupError):
        plugin.modify_context([], RuntimeEnv(cnperf=bad_config), context)


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
