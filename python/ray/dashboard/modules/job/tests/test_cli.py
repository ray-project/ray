import json
import logging
import os
import shlex
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path
from subprocess import list2cmdline
from typing import Optional
from unittest import mock

import pytest
import yaml
from click.testing import CliRunner

from ray.dashboard.modules.job.cli import job_cli_group
from ray.job_submission import JobStatus

logger = logging.getLogger(__name__)


@pytest.fixture
def mock_sdk_client():
    class AsyncIterator:
        def __init__(self, seq):
            self._seq = seq
            self.iter = iter(self._seq)

        def __aiter__(self):
            return self

        async def __anext__(self):
            try:
                return next(self.iter)
            except StopIteration:
                self.iter = iter(self._seq)
                raise StopAsyncIteration

    if "RAY_ADDRESS" in os.environ:
        del os.environ["RAY_ADDRESS"]
    with mock.patch("ray.dashboard.modules.job.cli.JobSubmissionClient") as mock_client:
        # In python 3.6 it will fail with error
        # 'async for' requires an object with __aiter__ method, got MagicMock"
        mock_client().tail_job_logs.return_value = AsyncIterator(range(10))

        # We need to return a string for the address and not a MagicMock
        mock_client().get_address.return_value = ""

        yield mock_client


@pytest.fixture
def runtime_env_formats():
    with tempfile.TemporaryDirectory() as tmp_dir:
        path = Path(tmp_dir)

        test_env = {
            "working_dir": "s3://bogus.zip",
            "conda": "conda_env",
            "pip": ["pip-install-test"],
            "env_vars": {"hi": "hi2"},
        }

        yaml_file = path / "env.yaml"
        with yaml_file.open(mode="w") as f:
            yaml.dump(test_env, f)

        yield test_env, json.dumps(test_env), yaml_file


@contextmanager
def set_env_var(key: str, val: Optional[str] = None):
    old_val = os.environ.get(key, None)
    if val is not None:
        os.environ[key] = val
    elif key in os.environ:
        del os.environ[key]

    yield

    if key in os.environ:
        del os.environ[key]
    if old_val is not None:
        os.environ[key] = old_val


def check_exit_code(result, exit_code):
    assert result.exit_code == exit_code, result.output


def _expected_entrypoint(*args):
    """Return the expected entrypoint string for the current platform.

    On Windows, the CLI uses subprocess.list2cmdline (double quotes).
    On POSIX, it uses shlex.join (single quotes).
    """
    if sys.platform == "win32":
        return list2cmdline(args)
    return shlex.join(args)


def _job_cli_group_test_address(mock_sdk_client, cmd, *args):
    runner = CliRunner()

    create_cluster_if_needed = True if cmd == "submit" else False
    # Test passing address via command line.
    result = runner.invoke(job_cli_group, [cmd, "--address=arg_addr", *args])
    mock_sdk_client.assert_called_with(
        "arg_addr", create_cluster_if_needed, headers=None, verify=True
    )
    with pytest.raises(AssertionError):
        mock_sdk_client.assert_called_with(
            "some_other_addr", True, headers=None, verify=True
        )
    check_exit_code(result, 0)
    # Test passing address via env var.
    with set_env_var("RAY_ADDRESS", "env_addr"):
        result = runner.invoke(job_cli_group, [cmd, *args])
        check_exit_code(result, 0)
        # RAY_ADDRESS is read inside the SDK client.
        mock_sdk_client.assert_called_with(
            None, create_cluster_if_needed, headers=None, verify=True
        )
    # Test passing no address.
    result = runner.invoke(job_cli_group, [cmd, *args])
    check_exit_code(result, 0)
    mock_sdk_client.assert_called_with(
        None, create_cluster_if_needed, headers=None, verify=True
    )


class TestList:
    def test_address(self, mock_sdk_client):
        _job_cli_group_test_address(mock_sdk_client, "list")

    def test_list(self, mock_sdk_client):
        runner = CliRunner()
        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                ["list"],
            )
            check_exit_code(result, 0)

            result = runner.invoke(job_cli_group, ["submit", "--", "echo hello"])
            check_exit_code(result, 0)

            result = runner.invoke(
                job_cli_group,
                ["list"],
            )
            check_exit_code(result, 0)


class TestSubmit:
    def test_address(self, mock_sdk_client):
        _job_cli_group_test_address(mock_sdk_client, "submit", "--", "echo", "hello")

    def test_working_dir(self, mock_sdk_client):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(job_cli_group, ["submit", "--", "echo hello"])
            check_exit_code(result, 0)
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env={},
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

            result = runner.invoke(
                job_cli_group,
                ["submit", "--working-dir", "blah", "--", "echo hello"],
            )
            check_exit_code(result, 0)
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env={"working_dir": "blah"},
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

            result = runner.invoke(
                job_cli_group, ["submit", "--working-dir='.'", "--", "echo hello"]
            )
            check_exit_code(result, 0)
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env={"working_dir": "'.'"},
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

    def test_runtime_env(self, mock_sdk_client, runtime_env_formats):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value
        env_dict, env_json, env_yaml = runtime_env_formats

        with set_env_var("RAY_ADDRESS", "env_addr"):
            # Test passing via file.
            result = runner.invoke(
                job_cli_group, ["submit", "--runtime-env", env_yaml, "--", "echo hello"]
            )
            check_exit_code(result, 0)
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env=env_dict,
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

            # Test passing via json.
            result = runner.invoke(
                job_cli_group,
                ["submit", "--runtime-env-json", env_json, "--", "echo hello"],
            )
            check_exit_code(result, 0)
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env=env_dict,
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

            # Test passing both throws an error.
            result = runner.invoke(
                job_cli_group,
                [
                    "submit",
                    "--runtime-env",
                    env_yaml,
                    "--runtime-env-json",
                    env_json,
                    "--",
                    "echo hello",
                ],
            )
            check_exit_code(result, 1)
            assert "Only one of" in str(result.exception)

            # Test overriding working_dir.
            env_dict.update(working_dir=".")
            result = runner.invoke(
                job_cli_group,
                [
                    "submit",
                    "--runtime-env",
                    env_yaml,
                    "--working-dir",
                    ".",
                    "--",
                    "echo hello",
                ],
            )
            check_exit_code(result, 0)
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env=env_dict,
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

            result = runner.invoke(
                job_cli_group,
                [
                    "submit",
                    "--runtime-env-json",
                    env_json,
                    "--working-dir",
                    ".",
                    "--",
                    "echo hello",
                ],
            )
            check_exit_code(result, 0)
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env=env_dict,
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

    def test_job_id(self, mock_sdk_client):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(job_cli_group, ["submit", "--", "echo hello"])
            check_exit_code(result, 0)
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env={},
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

            result = runner.invoke(
                job_cli_group,
                ["submit", "--submission-id=my_job_id", "--", "echo hello"],
            )
            check_exit_code(result, 0)
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id="my_job_id",
                runtime_env={},
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

    def test_entrypoint_num_cpus(self, mock_sdk_client):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                ["submit", "--entrypoint-num-cpus=2", "--", "echo hello"],
            )
            assert result.exit_code == 0
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env={},
                metadata=None,
                entrypoint_num_cpus=2,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

    def test_entrypoint_num_gpus(self, mock_sdk_client):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                ["submit", "--entrypoint-num-gpus=2", "--", "echo hello"],
            )
            assert result.exit_code == 0
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env={},
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=2,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

    def test_entrypoint_memory(self, mock_sdk_client):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                ["submit", "--entrypoint-memory=4", "--", "echo hello"],
            )
            assert result.exit_code == 0
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env={},
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=4,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
            )

    @pytest.mark.parametrize(
        "resources",
        [
            ("--entrypoint-num-cpus=2", {"entrypoint_num_cpus": 2}),
            ("--entrypoint-num-gpus=2", {"entrypoint_num_gpus": 2}),
            (
                """--entrypoint-resources={"Custom":3}""",
                {"entrypoint_resources": {"Custom": 3}},
            ),
        ],
    )
    def test_entrypoint_resources(self, mock_sdk_client, resources):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                ["submit", resources[0], "--", "echo hello"],
            )
            print(result.output)
            assert result.exit_code == 0
            expected_kwargs = {
                "entrypoint": _expected_entrypoint("echo hello"),
                "submission_id": None,
                "runtime_env": {},
                "metadata": None,
                "entrypoint_num_cpus": None,
                "entrypoint_num_gpus": None,
                "entrypoint_memory": None,
                "entrypoint_resources": None,
                "entrypoint_label_selector": None,
            }
            expected_kwargs.update(resources[1])
            mock_client_instance.submit_job.assert_called_with(**expected_kwargs)

    def test_entrypoint_resources_invalid_json(self, mock_sdk_client):
        runner = CliRunner()

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                [
                    "submit",
                    """--entrypoint-resources={"Custom":3""",
                    "--",
                    "echo hello world",
                ],
            )
            print(result.output)
            assert result.exit_code == 1
            assert "not a valid JSON string" in result.output

    def test_entrypoint_label_selector(self, mock_sdk_client):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                [
                    "submit",
                    """--entrypoint-label-selector={"fragile_node":"!1"}""",
                    "--",
                    "echo hello",
                ],
            )
            assert result.exit_code == 0
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env={},
                metadata=None,
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector={"fragile_node": "!1"},
            )

    def test_metadata(self, mock_sdk_client):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                [
                    "submit",
                    "--metadata-json",
                    '{"key": "value"}',
                    "--",
                    "echo hello",
                ],
            )
            check_exit_code(result, 0)
            mock_client_instance.submit_job.assert_called_with(
                entrypoint=_expected_entrypoint("echo hello"),
                submission_id=None,
                runtime_env={},
                entrypoint_num_cpus=None,
                entrypoint_num_gpus=None,
                entrypoint_memory=None,
                entrypoint_resources=None,
                entrypoint_label_selector=None,
                metadata={"key": "value"},
            )

    def test_metadata_invalid_json(self, mock_sdk_client):
        runner = CliRunner()

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                [
                    "submit",
                    "--metadata-json",
                    '{"key": "value"',
                    "--",
                    "echo hello",
                ],
            )
            print(result.output)
            check_exit_code(result, 1)
            assert "not a valid JSON string" in result.output

    @pytest.mark.parametrize(
        "cli_val, verify_param",
        [
            ("True", True),
            ("true", True),
            ("1", True),
            ("False", False),
            ("false", False),
            ("0", False),
            ("a/rel/path", "a/rel/path"),
            ("/an/abs/path", "/an/abs/path"),
        ],
    )
    def test_entrypoint_verify(self, mock_sdk_client, cli_val, verify_param):
        runner = CliRunner()
        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                ["submit", f"--verify={cli_val}", "--", "echo hello"],
            )
            assert result.exit_code == 0
            mock_sdk_client.assert_called_with(
                None, True, headers=None, verify=verify_param
            )

    @pytest.mark.parametrize(
        "statuses, exit_code",
        [
            ([JobStatus.SUCCEEDED], 0),
            ([JobStatus.FAILED], 1),
            ([JobStatus.RUNNING, JobStatus.RUNNING, JobStatus.SUCCEEDED], 0),
            ([JobStatus.RUNNING, JobStatus.RUNNING, JobStatus.FAILED], 1),
            ([JobStatus.RUNNING, JobStatus.STOPPED], 0),
        ],
        ids=[
            "succeeded",
            "failed",
            "running-then-succeeded",
            "running-then-failed",
            "running-then-stopped",
        ],
    )
    def test_exit_code_after_log_stream_closes(
        self, mock_sdk_client, statuses, exit_code
    ):
        """`statuses` is what the job reports once its log stream has closed.

        If the stream closes while the job is still running, the CLI warns, polls
        the status once a second until it is terminal, and then chooses its exit
        code.
        """
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value
        mock_client_instance.get_job_info.side_effect = [
            mock.Mock(status=status, message=None) for status in statuses
        ]

        with set_env_var("RAY_ADDRESS", "env_addr"):
            with mock.patch("ray.dashboard.modules.job.cli.time") as mock_time:
                result = runner.invoke(job_cli_group, ["submit", "--", "echo hello"])
        check_exit_code(result, exit_code)
        assert mock_client_instance.get_job_info.call_count == len(statuses)
        # One second between two status requests.
        sleeps = len(statuses) - 1
        assert mock_time.sleep.call_args_list == [mock.call(1)] * sleeps
        warned = "closed while the job is RUNNING" in result.output
        assert warned == (statuses[0] == JobStatus.RUNNING)

    def test_job_deleted_after_terminal_read(self, mock_sdk_client):
        """A finished job can be deleted, and reading its status then fails with
        404. The CLI takes the final status from the read that found the job
        finished, so it prints the success message and exits 0 without reading
        the status again."""
        not_found = RuntimeError(
            "Request failed with status code 404: Job raysubmit_1 does not exist."
        )
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value
        mock_client_instance.submit_job.return_value = "raysubmit_1"
        # The job is deleted right after the read that finds it SUCCEEDED.
        mock_client_instance.get_job_info.side_effect = [
            mock.Mock(status=JobStatus.RUNNING, message=None),
            mock.Mock(status=JobStatus.SUCCEEDED, message=None),
        ] + [not_found] * 5
        # As in the SDK, get_job_status calls get_job_info, so the count below
        # covers every status request.
        mock_client_instance.get_job_status.side_effect = (
            lambda job_id: mock_client_instance.get_job_info(job_id).status
        )

        with set_env_var("RAY_ADDRESS", "env_addr"):
            with mock.patch("ray.dashboard.modules.job.cli.time"):
                result = runner.invoke(job_cli_group, ["submit", "--", "echo hello"])
        check_exit_code(result, 0)
        assert "Job 'raysubmit_1' succeeded" in result.output
        assert mock_client_instance.get_job_info.call_count == 2

    @pytest.mark.parametrize(
        "reads, exit_code",
        [
            ([None, None, JobStatus.SUCCEEDED], 0),
            ([None, JobStatus.RUNNING, JobStatus.RUNNING, JobStatus.FAILED], 1),
            ([JobStatus.RUNNING, None, None, JobStatus.SUCCEEDED], 0),
            (
                [None, JobStatus.RUNNING, None, None, None, None, JobStatus.SUCCEEDED],
                0,
            ),
        ],
        ids=[
            "first-read-errors",
            "first-read-error-then-wait",
            "poll-errors",
            "success-resets-count",
        ],
    )
    def test_retries_failed_status_requests(self, mock_sdk_client, reads, exit_code):
        """`reads` are the answers to the status requests after the log stream
        closes: the read when it closes and, if the job was running, the polls in
        the wait. None is a request that fails.

        The CLI warns about each failed request and sends it again a second later.
        Each request gets five tries, so failures of different requests do not add
        up.
        """
        error = RuntimeError(
            'Request failed with status code 503: {"error": "unavailable"}.'
        )
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value
        mock_client_instance.get_job_info.side_effect = [
            error if status is None else mock.Mock(status=status, message=None)
            for status in reads
        ]

        with set_env_var("RAY_ADDRESS", "env_addr"):
            with mock.patch("ray.dashboard.modules.job.cli.time") as mock_time:
                result = runner.invoke(job_cli_group, ["submit", "--", "echo hello"])
        check_exit_code(result, exit_code)
        assert mock_client_instance.get_job_info.call_count == len(reads)
        # One second after each failed request and after each read that finds the
        # job running.
        failures = reads.count(None)
        sleeps = failures + reads.count(JobStatus.RUNNING)
        assert mock_time.sleep.call_args_list == [mock.call(1)] * sleeps
        assert result.output.count("Failed to get the status of job") == failures
        assert '{"error": "unavailable"}' in result.output

    @pytest.mark.parametrize("failing", ["first-read", "poll"])
    def test_gives_up_after_repeated_status_errors(self, mock_sdk_client, failing):
        """If a status request fails five times in a row, the CLI stops retrying
        and raises the last error. The request is the status read after the log
        stream closes, or a poll while the CLI waits for the job."""
        errors = [ConnectionError(f"Connection refused ({i})") for i in range(5)]
        running = mock.Mock(status=JobStatus.RUNNING, message=None)
        succeeded = mock.Mock(status=JobStatus.SUCCEEDED, message=None)
        # The reads that succeed before the failing request.
        before = [] if failing == "first-read" else [running]
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value
        mock_client_instance.get_job_info.side_effect = before + errors + [succeeded]

        with set_env_var("RAY_ADDRESS", "env_addr"):
            with mock.patch("ray.dashboard.modules.job.cli.time") as mock_time:
                result = runner.invoke(job_cli_group, ["submit", "--", "echo hello"])
        check_exit_code(result, 1)
        assert result.exception is errors[-1]
        assert mock_client_instance.get_job_info.call_count == len(before) + 5
        # One second before the poll, and after each failed try but the last.
        sleeps = len(before) + 4
        assert mock_time.sleep.call_args_list == [mock.call(1)] * sleeps
        assert result.output.count("Failed to get the status of job") == 4


class TestDelete:
    def test_address(self, mock_sdk_client):
        _job_cli_group_test_address(mock_sdk_client, "delete", "fake_job_id")

    def test_delete(self, mock_sdk_client):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(job_cli_group, ["delete", "job_id"])
            check_exit_code(result, 0)
            mock_client_instance.delete_job.assert_called_with("job_id")


class TestStatus:
    def test_address(self, mock_sdk_client):
        _job_cli_group_test_address(mock_sdk_client, "status", "fake_job_id")

    def test_status(self, mock_sdk_client):
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(job_cli_group, ["status", "job_id"])
            check_exit_code(result, 0)
            mock_client_instance.get_job_info.assert_called_with("job_id")


class TestLogs:
    def test_follow_waits_after_log_stream_closes(self, mock_sdk_client):
        """If the log stream closes while the job is still running, `--follow`
        warns and returns once the job has exited. Its exit code stays 0."""
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value
        mock_client_instance.get_job_info.side_effect = [
            mock.Mock(status=JobStatus.RUNNING, message=None),
            mock.Mock(status=JobStatus.FAILED, message=None),
        ]

        with set_env_var("RAY_ADDRESS", "env_addr"):
            with mock.patch("ray.dashboard.modules.job.cli.time") as mock_time:
                result = runner.invoke(job_cli_group, ["logs", "--follow", "job_id"])
        check_exit_code(result, 0)
        assert mock_client_instance.get_job_info.call_count == 2
        assert mock_time.sleep.call_args_list == [mock.call(1)]
        assert "closed while the job is RUNNING" in result.output
        assert "Job 'job_id' failed" in result.output


class TestEntrypointShellQuoting:
    """Regression test for https://github.com/ray-project/ray/issues/56232.

    `ray job submit` previously used `subprocess.list2cmdline` unconditionally
    to join entrypoint arguments. That function wraps arguments in double
    quotes, which causes POSIX shells on the server to expand $VAR references.

    The fix uses `shlex.join` on POSIX platforms (which single-quotes
    arguments to prevent expansion) and `list2cmdline` on Windows (which
    double-quotes arguments as expected by cmd.exe).
    """

    def test_entrypoint_preserves_shell_variables(self, mock_sdk_client):
        """Ensure $VAR in entrypoint is single-quoted on POSIX, not double-quoted."""
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            with mock.patch("ray.dashboard.modules.job.cli.sys") as mock_sys:
                mock_sys.platform = "linux"
                result = runner.invoke(
                    job_cli_group,
                    [
                        "submit",
                        "--",
                        "python",
                        "-m",
                        "launcher",
                        "--config",
                        "$CONFIG_PATH",
                    ],
                )
                check_exit_code(result, 0)
                call_kwargs = mock_client_instance.submit_job.call_args
                entrypoint = call_kwargs.kwargs["entrypoint"]

                # shlex.join must single-quote the $VAR argument so that
                # the server-side POSIX shell does NOT expand it.
                assert "'$CONFIG_PATH'" in entrypoint, (
                    f"Expected single-quoted $CONFIG_PATH in entrypoint, "
                    f"got: {entrypoint!r}"
                )
                # Double quotes around $CONFIG_PATH would cause expansion.
                assert '"$CONFIG_PATH"' not in entrypoint, (
                    f"Double-quoted $CONFIG_PATH would be expanded by the "
                    f"server shell, got: {entrypoint!r}"
                )

    def test_entrypoint_uses_list2cmdline_on_windows(self, mock_sdk_client):
        """On Windows, entrypoint should use list2cmdline (double quotes)."""
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            with mock.patch("ray.dashboard.modules.job.cli.sys") as mock_sys:
                mock_sys.platform = "win32"
                result = runner.invoke(
                    job_cli_group,
                    [
                        "submit",
                        "--",
                        "echo",
                        "hello world",
                    ],
                )
                check_exit_code(result, 0)
                call_kwargs = mock_client_instance.submit_job.call_args
                entrypoint = call_kwargs.kwargs["entrypoint"]

                # list2cmdline wraps args with spaces in double quotes
                assert (
                    entrypoint == 'echo "hello world"'
                ), f"Expected list2cmdline output on Windows, got: {entrypoint!r}"

    def test_entrypoint_simple_args_not_over_quoted(self, mock_sdk_client):
        """Simple arguments without special chars should not be quoted."""
        runner = CliRunner()
        mock_client_instance = mock_sdk_client.return_value

        with set_env_var("RAY_ADDRESS", "env_addr"):
            result = runner.invoke(
                job_cli_group,
                ["submit", "--", "echo", "hello"],
            )
            check_exit_code(result, 0)
            call_kwargs = mock_client_instance.submit_job.call_args
            entrypoint = call_kwargs.kwargs["entrypoint"]
            assert entrypoint == "echo hello"


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
