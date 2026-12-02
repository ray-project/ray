import logging
import sys

import pytest

from ray._common.test_utils import wait_for_condition
from ray.serve._private.logging_utils import TimedFlushMemoryHandler


class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


def make_record(msg: str, level: int = logging.INFO) -> logging.LogRecord:
    return logging.LogRecord("ray.serve", level, __file__, 0, msg, None, None)


def test_timed_flush_writes_records_below_flush_level():
    target = ListHandler()
    handler = TimedFlushMemoryHandler(
        capacity=1000, target=target, flushLevel=logging.ERROR, flush_interval_s=0.1
    )
    handler.handle(make_record("buffered"))
    wait_for_condition(lambda: target.messages == ["buffered"], timeout=5)
    handler.close()


def test_close_flushes_and_stops_the_flush_thread():
    target = ListHandler()
    handler = TimedFlushMemoryHandler(
        capacity=1000, target=target, flushLevel=logging.ERROR, flush_interval_s=3600
    )
    handler.handle(make_record("buffered"))
    handler.close()
    assert target.messages == ["buffered"]
    handler._flush_thread.join(timeout=5)
    assert not handler._flush_thread.is_alive()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
