import queue
import sys
import threading
import types
from unittest.mock import patch

import pytest

from ray.util.client import dataclient


def _make_bare_client():
    dc = dataclient.DataClient.__new__(dataclient.DataClient)
    dc.lock = threading.Lock()
    dc.cv = threading.Condition(dc.lock)
    dc._in_shutdown = False
    dc._last_exception = None
    dc._req_id = 0
    dc.request_queue = queue.SimpleQueue()
    dc.outstanding_requests = {}
    dc.asyncio_waiting_data = {}
    dc.ready_data = {}
    dc.data_thread = threading.current_thread()
    dc.client_worker = types.SimpleNamespace(
        _in_shutdown=False,
        ping_server=lambda timeout=5: True,
        _connect_channel=lambda reconnecting=True: None,
    )
    return dc


def test_reconnect_channel_does_not_replace_queue_after_shutdown():
    dc = _make_bare_client()
    old_queue = dc.request_queue
    old_queue.put(None)
    dc._in_shutdown = True

    dc._reconnect_channel()

    assert dc.request_queue is old_queue
    assert dc.request_queue.get_nowait() is None


def test_check_shutdown_on_data_thread_keeps_lock_and_aborts_send():
    dc = _make_bare_client()
    dc._in_shutdown = True

    dc._async_send(types.SimpleNamespace(req_id=0))
    assert not dc.lock.locked()
    assert dc.asyncio_waiting_data == {}
    assert dc.outstanding_requests == {}


def test_check_shutdown_reacquires_lock_when_disconnect_raises():
    dc = _make_bare_client()
    dc._in_shutdown = True
    dc.data_thread = types.SimpleNamespace(ident=-1)

    def _boom():
        raise RuntimeError("disconnect failed")

    fake_util = types.ModuleType("ray.util")
    fake_util.disconnect = _boom
    with patch.dict(sys.modules, {"ray.util": fake_util}):
        with dc.lock:
            with pytest.raises(RuntimeError, match="disconnect failed"):
                dc._check_shutdown()
            assert dc.lock.locked()


if __name__ == "__main__":
    raise SystemExit(pytest.main(["-v", __file__]))
