import logging
import sys
from datetime import timedelta
from unittest.mock import MagicMock, patch

import pytest

from ray.dashboard import timezone_utils
from ray.dashboard.utils import close_logger_file_descriptor


def test_get_current_timezone_info_negative_sub_hour_offset():
    fake_tz = MagicMock()
    fake_tz.utcoffset.return_value = timedelta(hours=-3, minutes=-30)
    fake_datetime = MagicMock()
    fake_datetime.now.return_value.astimezone.return_value.tzinfo = fake_tz
    with patch.object(timezone_utils, "datetime", fake_datetime):
        assert timezone_utils.get_current_timezone_info() == {
            "offset": "-03:30",
            "value": "America/St_Johns",
        }


def test_get_current_timezone_info_missing_offset():
    fake_tz = MagicMock()
    fake_tz.utcoffset.return_value = None
    fake_datetime = MagicMock()
    fake_datetime.now.return_value.astimezone.return_value.tzinfo = fake_tz
    with patch.object(timezone_utils, "datetime", fake_datetime):
        assert timezone_utils.get_current_timezone_info() == {
            "offset": None,
            "value": None,
        }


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
