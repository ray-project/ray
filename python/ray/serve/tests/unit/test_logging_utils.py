import logging
import logging.handlers
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import ray
from ray.serve._private import logging_utils
from ray.serve._private.constants import SERVE_LOGGER_NAME
from ray.serve._private.logging_utils import (
    configure_component_logger,
    get_component_file_name,
    get_component_logger_absolute_file_path,
    get_component_logger_file_path,
    restore_component_logger,
)
from ray.serve.schema import LoggingConfig


@pytest.fixture
def serve_logger_in(tmp_path, monkeypatch):
    """Configure the Serve component logger to write under tmp_path, which also
    stands in for the Ray logs directory."""
    monkeypatch.setattr(
        ray._private.worker,
        "_global_node",
        SimpleNamespace(get_logs_dir_path=lambda: str(tmp_path)),
        raising=False,
    )
    monkeypatch.setattr(logging_utils, "_component_log_file_handler", None)
    logger = logging.getLogger(SERVE_LOGGER_NAME)
    saved_handlers, saved_propagate = list(logger.handlers), logger.propagate
    saved_level = logger.level
    yield tmp_path
    for handler in logger.handlers:
        if handler in saved_handlers:
            continue
        target = (
            handler.target
            if isinstance(handler, logging.handlers.MemoryHandler)
            else None
        )
        handler.close()
        if target is not None:
            target.close()
    logger.handlers[:] = saved_handlers
    logger.propagate = saved_propagate
    logger.setLevel(saved_level)


def _configure(logs_dir, **kwargs):
    configure_component_logger(
        component_name="test_component",
        component_id="abc123",
        logging_config=LoggingConfig(logs_dir=str(logs_dir)),
        max_bytes=1024,
        backup_count=1,
        **kwargs,
    )


def test_logger_file_path_tracks_active_handler(serve_logger_in):
    _configure(serve_logger_in)
    filename = get_component_file_name(
        component_name="test_component",
        component_id="abc123",
        component_type=None,
        suffix=".log",
    )
    logfile = serve_logger_in / filename
    assert get_component_logger_absolute_file_path() == str(logfile)
    assert get_component_logger_file_path() == os.sep + filename

    logger = logging.getLogger(SERVE_LOGGER_NAME)
    (handler,) = (
        h for h in logger.handlers if isinstance(h, logging.handlers.MemoryHandler)
    )
    # Reproduce dictConfig's shutdown for the Serve handlers only.
    target = handler.target
    assert target is not None
    handler.close()
    target.close()
    logger.info("log after the file handler closed")
    assert handler.buffer == []
    assert get_component_logger_absolute_file_path() is None
    assert get_component_logger_file_path() is None

    restore_component_logger()
    assert handler not in logger.handlers
    assert get_component_logger_file_path() == os.sep + filename
    logger.error("log after restoration")
    assert "log after restoration" in logfile.read_text()


def test_logger_file_path_for_relative_logs_dir(serve_logger_in, monkeypatch):
    monkeypatch.chdir(serve_logger_in)
    _configure("serve")

    absolute_path = get_component_logger_absolute_file_path()
    assert absolute_path is not None
    assert Path(absolute_path).parent == serve_logger_in / "serve"
    assert get_component_logger_file_path() == os.sep + os.path.join(
        "serve", Path(absolute_path).name
    )


def test_logger_file_path_outside_ray_logs_directory(serve_logger_in, monkeypatch):
    ray_logs_dir = serve_logger_in / "logs"
    monkeypatch.setattr(
        ray._private.worker._global_node, "get_logs_dir_path", lambda: str(ray_logs_dir)
    )
    _configure(serve_logger_in / "logs_custom")

    assert get_component_logger_absolute_file_path() is not None
    assert get_component_logger_file_path() is None


def test_logger_file_path_is_none_for_stream_only(serve_logger_in):
    _configure(serve_logger_in, stream_handler_only=True)

    assert get_component_logger_file_path() is None


def test_logger_file_path_is_none_without_ray_node(serve_logger_in, monkeypatch):
    """Outside a Ray cluster there is no global node; the lookup must not raise."""
    _configure(serve_logger_in)
    monkeypatch.setattr(ray._private.worker, "_global_node", None, raising=False)

    assert get_component_logger_file_path() is None


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
