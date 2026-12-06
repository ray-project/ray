import logging
import sys
from unittest.mock import patch

import pytest

from ray.dashboard import utils as dashboard_utils
from ray.dashboard.utils import close_logger_file_descriptor


def _resolve(address):
    """Resolve the submission address with stubbed GCS/Client lookups."""
    with (
        patch.object(
            dashboard_utils,
            "ray_address_to_api_server_url",
            lambda addr: f"http://gcs/{addr}",
        ),
        patch.object(
            dashboard_utils,
            "ray_client_address_to_api_server_url",
            lambda addr: f"http://client/{addr}",
        ),
    ):
        return dashboard_utils.get_address_for_submission_client(address)


def test_submission_address_argument_wins_over_env(monkeypatch):
    """An explicit address is not overridden by the environment variables."""
    monkeypatch.setenv("RAY_API_SERVER_ADDRESS", "http://api-server:8265")
    monkeypatch.setenv("RAY_ADDRESS", "ray://ray-address:10001")
    assert _resolve("http://explicit:8265") == "http://explicit:8265"
    assert _resolve("ray://explicit:10001") == "http://client/ray://explicit:10001"
    assert _resolve("explicit-host:6379") == "http://gcs/explicit-host:6379"


def test_submission_address_api_server_env_wins_over_ray_address(monkeypatch):
    """RAY_API_SERVER_ADDRESS takes precedence over RAY_ADDRESS."""
    monkeypatch.setenv("RAY_API_SERVER_ADDRESS", "http://api-server:8265")
    monkeypatch.setenv("RAY_ADDRESS", "ray://ray-address:10001")
    assert _resolve(None) == "http://api-server:8265"
    assert _resolve("auto") == "http://api-server:8265"
    # An empty address is "not provided" (`--address "$UNSET"`), not an explicit one.
    assert _resolve("") == "http://api-server:8265"


def test_submission_address_falls_back_to_ray_address(monkeypatch):
    """Without an explicit address, RAY_ADDRESS is the last default."""
    monkeypatch.delenv("RAY_API_SERVER_ADDRESS", raising=False)
    monkeypatch.setenv("RAY_ADDRESS", "http://ray-address:8265")
    assert _resolve(None) == "http://ray-address:8265"
    assert _resolve("auto") == "http://ray-address:8265"
    assert _resolve("") == "http://ray-address:8265"


def test_submission_address_without_env_uses_argument(monkeypatch):
    """With no environment variables set, the argument is resolved as before."""
    monkeypatch.delenv("RAY_API_SERVER_ADDRESS", raising=False)
    monkeypatch.delenv("RAY_ADDRESS", raising=False)
    assert _resolve(None) == "http://gcs/None"
    assert _resolve("auto") == "http://gcs/auto"
    assert _resolve("") == "http://gcs/"
    assert _resolve("http://explicit:8265") == "http://explicit:8265"


def test_close_logger_file_descriptor():
    logger_format = "%(message)s"
    logger = logging.getLogger("test_job_id")

    job_driver_log_path = "/tmp/ray.log"
    job_driver_handler = logging.FileHandler(job_driver_log_path)
    job_driver_formatter = logging.Formatter(logger_format)
    job_driver_handler.setFormatter(job_driver_formatter)
    logger.addHandler(job_driver_handler)

    assert job_driver_handler.stream.closed is False
    close_logger_file_descriptor(logger)
    assert job_driver_handler.stream is None


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
