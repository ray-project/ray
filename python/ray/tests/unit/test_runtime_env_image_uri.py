import asyncio
import json
import logging
import os
import stat
import sys
from pathlib import Path
from typing import Any, Dict, List, NoReturn, Optional, Tuple
from unittest import mock

import pytest

from ray._private.authentication_test_utils import reset_auth_token_state
from ray._private.runtime_env import image_uri
from ray._private.runtime_env.agent import runtime_env_agent
from ray._private.runtime_env.context import RuntimeEnvContext, expand_run_option
from ray._private.runtime_env.image_uri import (
    _modify_context_impl,
    remove_worker_container,
    remove_worker_containers_from_earlier_sessions,
)
from ray.core.generated import runtime_env_agent_pb2
from ray.core.generated.common_pb2 import Language

TOKEN = "secret-token-value"
WORKER_ID = "ab" * 28
SESSION_NAME = "session_2026-12-18_00-00-00_000000_1"
WORKER_ARGS = [
    "/host/default_worker.py",
    f"--worker-id={WORKER_ID}",
    f"--session-name={SESSION_NAME}",
]


@pytest.fixture
def auth_env(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    # Path.home() reads USERPROFILE on Windows and ignores HOME.
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    for var in ("RAY_AUTH_MODE", "RAY_AUTH_TOKEN", "RAY_AUTH_TOKEN_PATH"):
        monkeypatch.delenv(var, raising=False)
    yield monkeypatch
    monkeypatch.undo()
    reset_auth_token_state()


def _write_default_token(tmp_path: Path, token: str = TOKEN) -> Path:
    token_path = tmp_path / ".ray" / "auth_token"
    token_path.parent.mkdir()
    token_path.write_text(token)
    return token_path


class _Exec(Exception):
    pass


def _launch(
    context: Optional[RuntimeEnvContext] = None,
    run_options: Optional[List[str]] = None,
    ray_tmp_dir: str = "/tmp/ray",
) -> Tuple[List[str], Dict[str, str]]:
    """Returns the argv and env the worker launcher would be exec'd with."""
    context = context or RuntimeEnvContext()
    _modify_context_impl(
        "fake-image",
        "/fake/default_worker.py",
        run_options or [],
        context,
        logging.getLogger(__name__),
        ray_tmp_dir,
    )

    # The worker launcher gets the context through serialize()/deserialize().
    context = RuntimeEnvContext.deserialize(context.serialize())

    def fake_execvpe(file: str, args: List[str], env: Dict[str, str]) -> NoReturn:
        raise _Exec(args, env)

    def shell_launch(*args: Any, **kwargs: Any) -> NoReturn:
        raise AssertionError("container worker launched through a shell")

    with mock.patch.dict(os.environ), mock.patch.object(
        os, "execvpe", fake_execvpe
    ), mock.patch.object(os, "execvp", shell_launch), mock.patch(
        "subprocess.Popen", shell_launch
    ):
        with pytest.raises(_Exec) as exec_call:
            context.exec_worker(list(WORKER_ARGS), Language.PYTHON)
    return exec_call.value.args


def _container_command(
    context: Optional[RuntimeEnvContext] = None, ray_tmp_dir: str = "/tmp/ray"
) -> str:
    return " ".join(_launch(context, ray_tmp_dir=ray_tmp_dir)[0])


def test_mounts_default_token_file(auth_env, tmp_path):
    token_path = _write_default_token(tmp_path)
    auth_env.setenv("RAY_AUTH_MODE", "token")
    reset_auth_token_state()

    command = _container_command()

    assert f"-v {token_path}:{token_path}:ro" in command
    assert f"--env RAY_AUTH_TOKEN_PATH={token_path}" in command
    assert TOKEN not in command


@pytest.mark.parametrize("relative", [False, True])
def test_mounts_token_path_from_env(auth_env, tmp_path, relative):
    token_path = tmp_path / "custom_token"
    token_path.write_text(TOKEN)
    auth_env.chdir(tmp_path)
    auth_env.setenv("RAY_AUTH_MODE", "token")
    auth_env.setenv(
        "RAY_AUTH_TOKEN_PATH", token_path.name if relative else str(token_path)
    )
    reset_auth_token_state()

    command = _container_command()

    assert f"-v {token_path}:{token_path}:ro" in command
    assert f"--env RAY_AUTH_TOKEN_PATH={token_path}" in command
    assert TOKEN not in command


def test_ignores_token_path_from_job_env_vars(auth_env, tmp_path):
    token_path = _write_default_token(tmp_path)
    host_file = tmp_path / "host_file"
    host_file.write_text("not a token")
    auth_env.setenv("RAY_AUTH_MODE", "token")
    reset_auth_token_state()
    context = RuntimeEnvContext(env_vars={"RAY_AUTH_TOKEN_PATH": str(host_file)})

    command = _container_command(context)

    assert f"-v {token_path}:{token_path}:ro" in command
    assert f"-v {host_file}" not in command
    # The container sees the mounted node path, not the job's.
    assert f"--env RAY_AUTH_TOKEN_PATH={token_path}" in command
    assert f"RAY_AUTH_TOKEN_PATH={host_file}" not in command


def test_run_options_see_the_container_token_path(auth_env, tmp_path):
    token_path = _write_default_token(tmp_path)
    auth_env.setenv("RAY_AUTH_MODE", "token")
    reset_auth_token_state()
    context = RuntimeEnvContext(env_vars={"RAY_AUTH_TOKEN_PATH": "/job/path"})

    argv, _ = _launch(context, run_options=["--label=p=$RAY_AUTH_TOKEN_PATH"])

    assert f"--label=p={token_path}" in argv


def test_job_token_is_passed_as_given(auth_env, tmp_path):
    _write_default_token(tmp_path)
    auth_env.setenv("RAY_AUTH_MODE", "token")
    reset_auth_token_state()
    context = RuntimeEnvContext(env_vars={"RAY_AUTH_TOKEN": "job-token"})

    command = _container_command(context)

    assert ":ro" not in command
    assert "--env RAY_AUTH_TOKEN=job-token" in command


def test_token_from_env_is_passed_by_name(auth_env, tmp_path):
    token_path = _write_default_token(tmp_path, "file-token")
    auth_env.setenv("RAY_AUTH_MODE", "token")
    auth_env.setenv("RAY_AUTH_TOKEN", TOKEN)
    reset_auth_token_state()

    argv, launcher_env = _launch()

    # RAY_AUTH_TOKEN takes precedence over the file, so nothing is mounted.
    assert ":ro" not in " ".join(argv)
    assert "RAY_AUTH_TOKEN_PATH" not in " ".join(argv)
    assert argv[argv.index("RAY_AUTH_TOKEN") - 1] == "--env"
    assert launcher_env["RAY_AUTH_TOKEN"] == TOKEN
    assert TOKEN not in " ".join(argv)
    assert list(token_path.parent.iterdir()) == [token_path]


def test_no_mount_when_auth_disabled(auth_env, tmp_path):
    _write_default_token(tmp_path)
    auth_env.setenv("RAY_AUTH_MODE", "disabled")
    reset_auth_token_state()

    command = _container_command()

    assert ":ro" not in command
    assert "RAY_AUTH_TOKEN_PATH" not in command


def test_log_omits_env_var_values(auth_env, caplog):
    auth_env.setenv("RAY_SECRET_FROM_HOST", "host-secret")
    context = RuntimeEnvContext(env_vars={"API_KEY": "user-secret"})

    with caplog.at_level(logging.INFO):
        _launch(context, run_options=["--label=x=$HOME"])

    assert "podman run" in caplog.text
    assert "--label=x=$HOME" in caplog.text
    assert "fake-image" in caplog.text
    assert "user-secret" not in caplog.text
    assert "host-secret" not in caplog.text


def test_run_options_env_overrides_ray_and_job_env(auth_env):
    auth_env.setenv("RAY_AUTH_MODE", "disabled")
    reset_auth_token_state()
    auth_env.setenv("RAY_RAYLET_PID", "1234")
    context = RuntimeEnvContext(env_vars={"JOB_VAR": "from_env_vars"})

    argv, _ = _launch(
        context,
        run_options=["--env=RAY_RAYLET_PID=5678", "--env=JOB_VAR=from_run_options"],
    )

    # podman applies the last --env for a name, so run_options must come last.
    assert argv.index("--env=RAY_RAYLET_PID=5678") > argv.index("RAY_RAYLET_PID")
    assert argv.index("--env=JOB_VAR=from_run_options") > argv.index(
        "JOB_VAR=from_env_vars"
    )


_RUN_OPTION_ENV = {"DIR": "/data dir", "EMPTY": ""}


@pytest.mark.parametrize(
    "run_option,expected",
    [
        ("--cap-drop=SYS_ADMIN", "--cap-drop=SYS_ADMIN"),
        ("--volume=$DIR:/data", "--volume=/data dir:/data"),
        ("${DIR}x $DIRx", "/data dirx "),
        ("--env=X=$UNSET$EMPTY", "--env=X="),
        ("price=$$5 $$DIR", "price=$5 $DIR"),
        (
            "$(id) `id` $5 $- $ 'a b' \\$DIR ~/d",
            "$(id) `id` $5 $- $ 'a b' \\/data dir ~/d",
        ),
        ("$DIRé", "/data diré"),
        ("", ""),
    ],
)
def test_expand_run_option(run_option, expected):
    assert expand_run_option(run_option, _RUN_OPTION_ENV) == expected


@pytest.mark.parametrize("run_option", ["${A:-b}", "${}", "${A", "${1}", "${é}"])
def test_expand_run_option_rejects_malformed(run_option):
    with pytest.raises(ValueError, match=r"use \$\$ for a literal \$"):
        expand_run_option(run_option, _RUN_OPTION_ENV)


def test_malformed_run_option_fails_setup(auth_env):
    # Fails in runtime env setup, before any worker launch is attempted.
    with pytest.raises(ValueError, match="Unsupported expansion"):
        _modify_context_impl(
            "fake-image",
            "/fake/default_worker.py",
            ["--volume=${HOME:-/tmp}:/data"],
            RuntimeEnvContext(),
            logging.getLogger(__name__),
            "/tmp/ray",
        )


def test_run_options_expand_from_launcher_and_job_env(auth_env):
    auth_env.setenv("RAY_AUTH_MODE", "disabled")
    reset_auth_token_state()
    auth_env.setenv("HOST_DIR", "/host data")
    context = RuntimeEnvContext(env_vars={"JOB_VAR": "job value", "D": "${HOST_DIR}/x"})

    auth_env.setenv("RAY_AUTH_TOKEN", TOKEN)
    argv, _ = _launch(
        context,
        run_options=[
            "-v",
            "$HOST_DIR:/data",
            "--label=job=$JOB_VAR",
            "--label=t=$RAY_AUTH_TOKEN",
            "--label=d=$D",
        ],
    )

    # An expanded value stays inside its one argument.
    assert argv[argv.index("/host data:/data") - 1] == "-v"
    assert "--label=job=job value" in argv
    # RAY_* vars expand like any other, so this puts the token on argv; the
    # RuntimeEnv docstring says expanded values appear on the command line.
    assert f"--label=t={TOKEN}" in argv
    # A job value is used as written, not expanded a second time.
    assert "--label=d=${HOST_DIR}/x" in argv


def test_launch_runs_without_shell_and_keeps_job_env_in_container(auth_env):
    auth_env.setenv("RAY_AUTH_MODE", "disabled")
    reset_auth_token_state()
    auth_env.setenv("RAY_RAYLET_PID", "1234")
    auth_env.setenv("RAY_JOB_ID", "01000000")
    auth_env.setenv("RAY_AUTH_TOKEN", TOKEN)
    auth_env.setenv("RAY_RUNTIME_ENV_BEARER_TOKEN", "bearer-secret")
    injected = "x'$(touch /tmp/pwned)'`id`"
    context = RuntimeEnvContext(
        env_vars={
            "JOB_SECRET": injected,
            "LD_PRELOAD": "/evil.so",
            "STOLEN": "${RAY_RUNTIME_ENV_BEARER_TOKEN}",
        }
    )

    argv, launcher_env = _launch(
        context,
        run_options=["--cap-drop SYS_ADMIN", "--label=a b", "$(id)"],
    )

    assert argv[0] == "podman"
    assert "bash" not in argv
    # Job values reach podman only as literal --env arguments.
    assert f"JOB_SECRET={injected}" in argv
    assert "LD_PRELOAD=/evil.so" in argv
    assert "JOB_SECRET" not in launcher_env
    assert "LD_PRELOAD" not in launcher_env
    # RAY_* vars are passed by name, so their values stay off podman's argv.
    for name, value in [
        ("RAY_RAYLET_PID", "1234"),
        ("RAY_JOB_ID", "01000000"),
        ("RAY_AUTH_TOKEN", TOKEN),
        ("RAY_RUNTIME_ENV_BEARER_TOKEN", "bearer-secret"),
    ]:
        assert argv[argv.index(name) - 1] == "--env"
        assert launcher_env[name] == value
        assert value not in " ".join(argv)
    assert "STOLEN=${RAY_RUNTIME_ENV_BEARER_TOKEN}" in argv
    # Each run_options item is exactly one argument, and nothing runs.
    assert "--cap-drop SYS_ADMIN" in argv
    assert "--label=a b" in argv
    assert "$(id)" in argv
    assert argv[-6:] == [
        "--entrypoint",
        "python",
        "fake-image",
        "/fake/default_worker.py",
        *WORKER_ARGS[1:],
    ]


def test_container_is_named_after_worker_and_labelled_with_session(auth_env):
    argv, _ = _launch()

    assert argv[argv.index("--name") + 1] == f"ray-worker-{WORKER_ID}"
    assert (
        argv[argv.index("--label") + 1]
        == f"ray.worker_container_session={SESSION_NAME}"
    )
    assert "--rm" in argv
    assert argv[argv.index("--stop-timeout") + 1] == "0"


@pytest.mark.parametrize(
    "run_options", [["--name", "my-container"], ["--name=my-container"]]
)
def test_user_container_name_fails_setup(auth_env, run_options):
    with pytest.raises(ValueError, match="can.t contain --name"):
        _modify_context_impl(
            "fake-image",
            "/fake/default_worker.py",
            run_options,
            RuntimeEnvContext(),
            logging.getLogger(__name__),
            "/tmp/ray",
        )


def test_expanded_container_name_fails_launch(auth_env):
    context = RuntimeEnvContext(env_vars={"OPT": "--name=mine"})

    with pytest.raises(ValueError, match="can.t contain --name"):
        _launch(context, run_options=["$OPT"])


@pytest.mark.parametrize(
    "run_options",
    [["--restart=always"], ["--restart", "on-failure"], ["--restart=on-failure:3"]],
)
def test_restart_policy_fails_setup(auth_env, run_options):
    with pytest.raises(ValueError, match="can't contain --restart"):
        _modify_context_impl(
            "fake-image",
            "/fake/default_worker.py",
            run_options,
            RuntimeEnvContext(),
            logging.getLogger(__name__),
            "/tmp/ray",
        )


@pytest.mark.parametrize(
    "run_options,expected",
    [
        (["--restart=no"], ["--restart=no"]),
        (["--restart", "no"], ["--restart", "no"]),
        (["--restart=$POLICY"], ["--restart=no"]),
        (["--restart", "${POLICY}"], ["--restart", "no"]),
    ],
)
def test_restart_no_is_allowed(auth_env, run_options, expected):
    context = RuntimeEnvContext(env_vars={"POLICY": "no"})

    argv, _ = _launch(context, run_options=run_options)

    start = argv.index(expected[0])
    assert argv[start : start + len(expected)] == expected


def test_expanded_restart_policy_fails_launch(auth_env):
    context = RuntimeEnvContext(env_vars={"POLICY": "always"})

    with pytest.raises(ValueError, match="can't contain --restart"):
        _launch(context, run_options=["--restart=$POLICY"])


@pytest.mark.skipif(sys.platform == "win32", reason="Podman workers are Linux-only.")
def test_containers_from_earlier_sessions_are_logged(fake_podman, monkeypatch, caplog):
    monkeypatch.setenv("FAKE_PODMAN_PS", _ps_json(("c0ffee", "old"), ("beef", "old")))

    with caplog.at_level(logging.INFO):
        asyncio.run(
            remove_worker_containers_from_earlier_sessions(
                SESSION_NAME, logging.getLogger(__name__)
            )
        )

    assert "ray-worker-c0ffee" in caplog.text
    assert "ray-worker-beef" in caplog.text


@pytest.fixture
def fake_podman(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Puts a `podman` on PATH that appends its arguments to the returned file."""
    calls = tmp_path / "podman_calls"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    podman = bin_dir / "podman"
    podman.write_text(
        f'#!/bin/sh\necho "$@" >> {calls}\n'
        '[ "$1" = ps ] && printf "%s" "${FAKE_PODMAN_PS:-[]}"\n'
        'exit "${FAKE_PODMAN_EXIT:-0}"\n'
    )
    podman.chmod(podman.stat().st_mode | stat.S_IEXEC)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    return calls


def _ps_json(*containers: Tuple[str, Optional[str]]) -> str:
    """Returns `podman ps --format json` output for (ID, session label) pairs."""
    return json.dumps(
        [
            {
                "Id": container_id,
                "Names": [f"ray-worker-{container_id}"],
                "Labels": (
                    {"ray.worker_container_session": session} if session else None
                ),
            }
            for container_id, session in containers
        ]
    )


@pytest.mark.skipif(sys.platform == "win32", reason="Podman workers are Linux-only.")
def test_remove_worker_container_retries_by_name(fake_podman, monkeypatch):
    waits = []
    real_sleep = asyncio.sleep

    async def record_sleep(delay_s: float) -> None:
        waits.append(delay_s)
        await real_sleep(0)

    monkeypatch.setattr(image_uri.asyncio, "sleep", record_sleep)

    asyncio.run(remove_worker_container(WORKER_ID, logging.getLogger(__name__)))

    # Attempts at 0 s, 1 s, 10 s and 60 s after the timeout.
    assert waits == [0, 1, 9, 50]
    assert (
        fake_podman.read_text().splitlines()
        == [f"rm -f --ignore ray-worker-{WORKER_ID}"] * 4
    )


@pytest.mark.skipif(sys.platform == "win32", reason="Podman workers are Linux-only.")
def test_remove_containers_from_earlier_sessions(fake_podman, monkeypatch):
    monkeypatch.setenv(
        "FAKE_PODMAN_PS",
        _ps_json(("old1", "session_old"), ("cur1", SESSION_NAME), ("old2", "x")),
    )

    asyncio.run(
        remove_worker_containers_from_earlier_sessions(
            SESSION_NAME, logging.getLogger(__name__)
        )
    )

    assert fake_podman.read_text().splitlines() == [
        "ps --all --filter label=ray.worker_container_session --format json",
        "rm -f --ignore old1 old2",
    ]


@pytest.mark.skipif(sys.platform == "win32", reason="Podman workers are Linux-only.")
@pytest.mark.parametrize("ps_output", ["[]", "null", _ps_json(("cur1", SESSION_NAME))])
def test_no_removal_when_only_current_session(fake_podman, monkeypatch, ps_output):
    monkeypatch.setenv("FAKE_PODMAN_PS", ps_output)

    asyncio.run(
        remove_worker_containers_from_earlier_sessions(
            SESSION_NAME, logging.getLogger(__name__)
        )
    )

    # `podman rm` with no containers exits 125, so it must not run.
    assert [
        line for line in fake_podman.read_text().splitlines() if line.startswith("rm")
    ] == []


@pytest.mark.skipif(sys.platform == "win32", reason="Podman workers are Linux-only.")
def test_failed_container_removal_is_logged(fake_podman, monkeypatch, caplog):
    monkeypatch.setenv("FAKE_PODMAN_EXIT", "125")

    with caplog.at_level(logging.WARNING):
        asyncio.run(
            remove_worker_containers_from_earlier_sessions(
                SESSION_NAME, logging.getLogger(__name__)
            )
        )

    assert "exit code 125" in caplog.text


def test_no_removal_without_podman(monkeypatch, tmp_path, caplog):
    monkeypatch.setenv("PATH", str(tmp_path))

    # A node without Podman starts normally, without trying to run it.
    with caplog.at_level(logging.DEBUG):
        asyncio.run(
            remove_worker_containers_from_earlier_sessions(
                SESSION_NAME, logging.getLogger(__name__)
            )
        )

    assert [r for r in caplog.records if r.name == __name__] == []


@pytest.mark.parametrize("missing_flag", ["--worker-id", "--session-name"])
def test_launch_without_worker_arg_fails(auth_env, missing_flag):
    context = RuntimeEnvContext()
    _modify_context_impl(
        "fake-image",
        "/fake/default_worker.py",
        [],
        context,
        logging.getLogger(__name__),
        "/tmp/ray",
    )
    args = [arg for arg in WORKER_ARGS if not arg.startswith(f"{missing_flag}=")]

    with mock.patch.object(os, "execvpe") as execvpe:
        with pytest.raises(ValueError, match=missing_flag):
            context.exec_worker(args, Language.PYTHON)
    execvpe.assert_not_called()


def _remove_worker_container_request(
    worker_id: str, runtime_env: str
) -> Tuple[int, List[str]]:
    """Returns the reply status and the worker IDs whose removal started."""
    removed = []

    async def fake_remove(worker_id: str, logger: logging.Logger) -> None:
        removed.append(worker_id)

    agent = mock.Mock(
        _logger=logging.getLogger(__name__),
        _node_prefix="",
        _container_removal_tasks=set(),
    )
    request = runtime_env_agent_pb2.RemoveWorkerContainerRequest(
        worker_id=worker_id, serialized_runtime_env=runtime_env
    )

    async def call() -> runtime_env_agent_pb2.RemoveWorkerContainerReply:
        reply = await runtime_env_agent.RuntimeEnvAgent.RemoveWorkerContainer(
            agent, request
        )
        await asyncio.gather(*agent._container_removal_tasks)
        return reply

    with mock.patch.object(runtime_env_agent, "remove_worker_container", fake_remove):
        reply = asyncio.run(call())
    return reply.status, removed


@pytest.mark.parametrize(
    "runtime_env,removes",
    [
        ('{"image_uri": "fake-image"}', True),
        ('{"container": {"image": "fake-image"}}', True),
        ('{"pip": ["requests"]}', False),
    ],
)
def test_agent_removes_only_container_workers(runtime_env, removes):
    status, removed = _remove_worker_container_request(WORKER_ID, runtime_env)

    assert status == runtime_env_agent_pb2.AGENT_RPC_STATUS_OK
    assert removed == ([WORKER_ID] if removes else [])


@pytest.mark.parametrize(
    "worker_id,runtime_env",
    [("not-hex", '{"image_uri": "fake-image"}'), (WORKER_ID, "not json")],
)
def test_agent_rejects_invalid_remove_request(worker_id, runtime_env):
    status, removed = _remove_worker_container_request(worker_id, runtime_env)

    assert status == runtime_env_agent_pb2.AGENT_RPC_STATUS_FAILED
    assert removed == []


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
