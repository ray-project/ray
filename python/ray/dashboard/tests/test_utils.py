import logging
import sys

import pytest

import ray.dashboard.utils as dashboard_utils
from ray.dashboard.utils import close_logger_file_descriptor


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


@pytest.mark.parametrize("address", ["localhost:8265", "127.0.0.1:8265"])
def test_submission_address_dashboard_port_hint(monkeypatch, address):
    """A bare host:8265 is read as a GCS address. The error must suggest http://."""
    monkeypatch.delenv("RAY_ADDRESS", raising=False)
    monkeypatch.delenv("RAY_API_SERVER_ADDRESS", raising=False)

    def fail(_):
        raise ConnectionError("Could not read 'dashboard' from GCS.")

    monkeypatch.setattr(dashboard_utils, "ray_address_to_api_server_url", fail)
    with pytest.raises(ConnectionError, match=f"http://{address}"):
        dashboard_utils.get_address_for_submission_client(address)


def test_submission_address_other_port_has_no_hint(monkeypatch):
    """host:6379 is a valid GCS address, so the original error is unchanged."""
    monkeypatch.delenv("RAY_ADDRESS", raising=False)
    monkeypatch.delenv("RAY_API_SERVER_ADDRESS", raising=False)

    def fail(_):
        raise ConnectionError("Could not read 'dashboard' from GCS.")

    monkeypatch.setattr(dashboard_utils, "ray_address_to_api_server_url", fail)
    with pytest.raises(ConnectionError) as exc_info:
        dashboard_utils.get_address_for_submission_client("localhost:6379")
    assert "http://" not in str(exc_info.value)


def test_submission_address_with_scheme_is_unchanged(monkeypatch):
    monkeypatch.delenv("RAY_ADDRESS", raising=False)
    monkeypatch.delenv("RAY_API_SERVER_ADDRESS", raising=False)
    assert (
        dashboard_utils.get_address_for_submission_client("http://localhost:8265")
        == "http://localhost:8265"
    )


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
