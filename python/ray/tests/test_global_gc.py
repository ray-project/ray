# coding: utf-8
import gc
import logging
import sys
import textwrap
import threading
import time
import weakref
from unittest.mock import Mock

import numpy as np
import pytest

import ray
import ray.cluster_utils
from ray._common.test_utils import run_string_as_driver, wait_for_condition
from ray._private.gc_collect_manager import PythonGCThread
from ray._private.internal_api import global_gc

logger = logging.getLogger(__name__)


@pytest.mark.parametrize(
    "gc_mode, error_type",
    [
        ("uninitialized", "RuntimeError"),
        ("thread_error", "RuntimeError"),
        ("thread_error", "SystemExit"),
        ("sync_error", "RuntimeError"),
        ("sync_error", "SystemExit"),
    ],
)
def test_local_gc_callback_recovery(gc_mode, error_type):
    # An uncaught exception in the native callback can segfault the process.
    # Exercise the RPC in a child process to isolate that failure from pytest.
    script = textwrap.dedent(
        f"""
        import gc
        import weakref
        from contextlib import ExitStack
        from unittest.mock import Mock, patch

        import grpc
        import ray
        from ray._common.network_utils import build_address
        from ray._common.test_utils import wait_for_condition
        from ray._private.test_utils import auth_token_grpc_metadata
        from ray.core.generated.common_pb2 import Address
        from ray.core.generated.core_worker_pb2 import LocalGCRequest
        from ray.core.generated.core_worker_pb2_grpc import CoreWorkerServiceStub

        ray.init(
            num_cpus=0,
            include_dashboard=False,
            _system_config={{
                "start_python_gc_manager_thread": {gc_mode != "sync_error"},
                "local_gc_interval_s": 3600,
            }},
        )
        try:
            worker = ray._private.worker.global_worker
            core_worker = worker.core_worker
            ref = ray.put(1)
            address = Address.FromString(core_worker.get_owner_address(ref))
            metadata = auth_token_grpc_metadata()
            with grpc.insecure_channel(
                build_address(address.ip_address, address.port)
            ) as channel:
                stub = CoreWorkerServiceStub(channel)
                with ExitStack() as stack:
                    if {gc_mode!r} == "uninitialized":
                        # Recreate the startup state before the Python worker
                        # receives its CoreWorker, without relying on timing.
                        del worker.core_worker
                        stack.callback(setattr, worker, "core_worker", core_worker)
                    else:
                        failing_gc = Mock(side_effect={error_type}("injected GC error"))
                        if {gc_mode!r} == "thread_error":
                            stack.enter_context(patch.object(
                                worker, "core_worker", Mock(trigger_gc=failing_gc)
                            ))
                        else:
                            stack.enter_context(patch.object(gc, "collect", failing_gc))
                    stub.LocalGC(LocalGCRequest(), timeout=10, metadata=metadata)
                    if {gc_mode!r} != "uninitialized":
                        failing_gc.assert_called_once()

                # A later GC must still collect objects after the worker is
                # initialized or the failing callback is restored.
                gc.disable()

                class CyclicObject:
                    def __init__(self):
                        self.cycle = self

                garbage = weakref.ref(CyclicObject())
                assert garbage() is not None
                stub.LocalGC(LocalGCRequest(), timeout=10, metadata=metadata)
                wait_for_condition(lambda: garbage() is None, timeout=10)
                assert ray.get(ref) == 1
        finally:
            gc.enable()
            ray.shutdown()
        """
    )
    run_string_as_driver(script)


def test_local_gc_does_not_block_task_completion(shutdown_only, tmp_path, monkeypatch):
    """A slow Python GC notification must not stall ordinary task replies."""
    import grpc

    from ray._common.network_utils import build_address
    from ray._private.test_utils import auth_token_grpc_metadata
    from ray.core.generated.common_pb2 import Address
    from ray.core.generated.core_worker_pb2 import LocalGCRequest
    from ray.core.generated.core_worker_pb2_grpc import CoreWorkerServiceStub

    ray.init(
        address="local",
        num_cpus=1,
        include_dashboard=False,
        _system_config={"local_gc_interval_s": 3600},
    )
    ref = ray.put(1)
    owner = ray._private.worker.global_worker.core_worker.get_owner_address(ref)
    address = Address.FromString(owner)
    started = tmp_path / "started"
    finish = tmp_path / "finish"

    @ray.remote
    def work():
        started.touch()
        wait_for_condition(finish.exists, timeout=30)
        return 42

    task = work.remote()
    wait_for_condition(started.exists, timeout=30)

    # Pause the notification at a known point instead of racing task completion
    # against a timed GIL hold. Only the task reply should be able to proceed.
    entered = threading.Event()
    release = threading.Event()
    trigger = PythonGCThread.trigger_gc

    def delayed_trigger(thread):
        entered.set()
        release.wait(timeout=20)
        trigger(thread)

    monkeypatch.setattr(PythonGCThread, "trigger_gc", delayed_trigger)
    with grpc.insecure_channel(
        build_address(address.ip_address, address.port)
    ) as channel:
        stub = CoreWorkerServiceStub(channel)
        rpc = stub.LocalGC.future(
            LocalGCRequest(), timeout=30, metadata=auth_token_grpc_metadata()
        )
        try:
            assert entered.wait(timeout=10)
            finish.touch()
            assert ray.get(task, timeout=10) == 42
            assert not rpc.done()
        finally:
            release.set()
        rpc.result(timeout=10)


def test_local_gc_notification_does_not_wait_for_logging(
    ray_start_regular, monkeypatch
):
    """A handler lock held by a task callback must not block GC notification."""
    import grpc

    from ray._common.network_utils import build_address
    from ray._private.test_utils import auth_token_grpc_metadata
    from ray.core.generated.common_pb2 import Address
    from ray.core.generated.core_worker_pb2 import LocalGCRequest
    from ray.core.generated.core_worker_pb2_grpc import CoreWorkerServiceStub

    ref = ray.put(1)
    owner = ray._private.worker.global_worker.core_worker.get_owner_address(ref)
    address = Address.FromString(owner)
    metadata = auth_token_grpc_metadata()
    formatted = threading.Event()

    class NotificationError(Exception):
        def __str__(self):
            formatted.set()
            return "injected GC error"

    fail = Mock(side_effect=NotificationError("injected GC error"))
    log = logging.getLogger("ray._raylet")
    previous_level = log.level
    handler = logging.StreamHandler()
    log.setLevel(logging.DEBUG)
    log.addHandler(handler)
    handler.acquire()
    try:
        with grpc.insecure_channel(
            build_address(address.ip_address, address.port)
        ) as channel:
            stub = CoreWorkerServiceStub(channel)
            stub.LocalGC(LocalGCRequest(), timeout=10, metadata=metadata)
            monkeypatch.setattr(PythonGCThread, "trigger_gc", fail)
            stub.LocalGC(LocalGCRequest(), timeout=10, metadata=metadata)
            fail.assert_called_once()
            assert not formatted.is_set()
    finally:
        handler.release()
        log.removeHandler(handler)
        log.setLevel(previous_level)


def test_local_gc_shutdown_from_notification(ray_start_regular):
    # A Python callback may call shutdown on the thread serving LocalGC.
    # Isolate the driver so a self-join or a use-after-free fails this test.
    cluster_address = ray_start_regular.address_info["address"]
    script = textwrap.dedent(
        f"""
        import threading
        from unittest.mock import patch

        import grpc
        import ray
        from ray._common.network_utils import build_address
        from ray._private.gc_collect_manager import PythonGCThread
        from ray._private.test_utils import auth_token_grpc_metadata
        from ray.core.generated.common_pb2 import Address
        from ray.core.generated.core_worker_pb2 import LocalGCRequest
        from ray.core.generated.core_worker_pb2_grpc import CoreWorkerServiceStub

        ray.init(address={cluster_address!r}, log_to_driver=False)
        ref = ray.put(1)
        owner = ray._private.worker.global_worker.core_worker.get_owner_address(ref)
        address = Address.FromString(owner)
        stopped = threading.Event()
        trigger = PythonGCThread.trigger_gc

        def shutdown_from_notification(thread):
            trigger(thread)
            ray.shutdown()
            stopped.set()

        with grpc.insecure_channel(build_address(address.ip_address, address.port)) as ch:
            stub = CoreWorkerServiceStub(ch)
            with patch.object(PythonGCThread, "trigger_gc", shutdown_from_notification):
                rpc = stub.LocalGC.future(
                    LocalGCRequest(), timeout=20, metadata=auth_token_grpc_metadata()
                )
                assert stopped.wait(timeout=15)
                assert not ray.is_initialized()
                # Shutdown closes the server while this RPC is still in flight.
                assert rpc.exception(timeout=5) is not None

        ray.init(address={cluster_address!r}, log_to_driver=False)
        assert ray.get(ray.put(42)) == 42
        ray.shutdown()
        """
    )
    run_string_as_driver(script)


def test_auto_local_gc(shutdown_only):
    ray.init(
        num_cpus=2,
        _system_config={
            "local_gc_interval_s": 10,
            "local_gc_min_interval_s": 5,
            "global_gc_min_interval_s": 10,
        },
    )

    class ObjectWithCyclicRef:
        def __init__(self):
            self.loop = self

    @ray.remote(num_cpus=1)
    class GarbageHolder:
        def __init__(self):
            gc.disable()
            x = ObjectWithCyclicRef()
            self.garbage = weakref.ref(x)

        def has_garbage(self):
            return self.garbage() is not None

    try:
        gc.disable()

        # Local driver.
        local_ref = weakref.ref(ObjectWithCyclicRef())

        # Remote workers.
        actors = [GarbageHolder.remote() for _ in range(2)]
        assert local_ref() is not None
        assert all(ray.get([a.has_garbage.remote() for a in actors]))

        def check_refs_gced():
            return local_ref() is None and not any(
                ray.get([a.has_garbage.remote() for a in actors])
            )

        wait_for_condition(check_refs_gced)
    finally:
        gc.enable()


@pytest.mark.xfail(
    ray.cluster_utils.cluster_not_supported, reason="cluster not supported"
)
def test_global_gc(shutdown_only):
    cluster = ray.cluster_utils.Cluster()
    cluster.add_node(
        num_cpus=1,
        num_gpus=0,
        _system_config={
            # Periodic GC could collect the cycles during actor startup or
            # mask a missing global_gc() notification.
            "local_gc_interval_s": 3600,
            "local_gc_min_interval_s": 5,
            "global_gc_min_interval_s": 10,
        },
    )
    cluster.add_node(num_cpus=1, num_gpus=0)
    ray.init(address=cluster.address)

    class ObjectWithCyclicRef:
        def __init__(self):
            self.loop = self

    @ray.remote(num_cpus=1)
    class GarbageHolder:
        def __init__(self):
            gc.disable()
            x = ObjectWithCyclicRef()
            self.garbage = weakref.ref(x)

        def has_garbage(self):
            return self.garbage() is not None

    try:
        gc.disable()

        # Local driver.
        local_ref = weakref.ref(ObjectWithCyclicRef())

        # Remote workers.
        actors = [GarbageHolder.remote() for _ in range(2)]
        assert local_ref() is not None
        assert all(ray.get([a.has_garbage.remote() for a in actors]))

        # GC should be triggered for all workers, including the local driver.
        global_gc()

        def check_refs_gced():
            return local_ref() is None and not any(
                ray.get([a.has_garbage.remote() for a in actors])
            )

        wait_for_condition(check_refs_gced, timeout=30)
    finally:
        gc.enable()


@pytest.mark.xfail(
    ray.cluster_utils.cluster_not_supported, reason="cluster not supported"
)
def test_global_gc_when_full(shutdown_only):
    cluster = ray.cluster_utils.Cluster()
    for _ in range(2):
        cluster.add_node(num_cpus=1, num_gpus=0, object_store_memory=100 * 1024 * 1024)
    ray.init(address=cluster.address)

    class LargeObjectWithCyclicRef:
        def __init__(self):
            self.loop = self
            self.large_object = ray.put(np.zeros(20 * 1024 * 1024, dtype=np.uint8))

    @ray.remote(num_cpus=1)
    class GarbageHolder:
        def __init__(self):
            gc.disable()
            x = LargeObjectWithCyclicRef()
            self.garbage = weakref.ref(x)

        def has_garbage(self):
            return self.garbage() is not None

        def return_large_array(self):
            return np.zeros(60 * 1024 * 1024, dtype=np.uint8)

    try:
        gc.disable()

        # Local driver.
        # 20MB
        local_ref = weakref.ref(LargeObjectWithCyclicRef())

        # Remote workers.
        # 20MB * 2
        actors = [GarbageHolder.remote() for _ in range(2)]
        assert local_ref() is not None
        assert all(ray.get([a.has_garbage.remote() for a in actors]))

        # GC should be triggered for all workers, including the local driver,
        # when the driver tries to ray.put a value that doesn't fit in the
        # object store. This should cause the captured ObjectRefs' numpy arrays
        # to be evicted.
        ray.put(np.zeros(80 * 1024 * 1024, dtype=np.uint8))

        def check_refs_gced():
            return local_ref() is None and not any(
                ray.get([a.has_garbage.remote() for a in actors])
            )

        wait_for_condition(check_refs_gced)

        # Local driver.
        local_ref = weakref.ref(LargeObjectWithCyclicRef())

        # Remote workers.
        actors = [GarbageHolder.remote() for _ in range(2)]
        assert all(ray.get([a.has_garbage.remote() for a in actors]))

        # GC should be triggered for all workers, including the local driver,
        # when a remote task tries to put a return value that doesn't fit in
        # the object store. This should cause the captured ObjectRefs' numpy
        # arrays to be evicted.
        ray.get(actors[0].return_large_array.remote())

        def check_refs_gced():
            return local_ref() is None and not any(
                ray.get([a.has_garbage.remote() for a in actors])
            )

        wait_for_condition(check_refs_gced)
    finally:
        gc.enable()


def test_global_gc_actors(shutdown_only):
    ray.init(num_cpus=1, _system_config={"debug_dump_period_milliseconds": 500})

    try:
        gc.disable()

        @ray.remote(num_cpus=1)
        class A:
            def f(self):
                return "Ok"

        # Try creating 3 actors. Unless python GC is triggered to break
        # reference cycles, this won't be possible.
        for i in range(3):
            a = A.remote()
            cycle = [a]
            cycle.append(cycle)
            ray.get(a.f.remote())
            print("iteration", i)
            del a
            del cycle
    finally:
        gc.enable()


def test_local_gc_called_once_per_interval(shutdown_only):
    ray.init(
        num_cpus=2,
        _system_config={
            "local_gc_interval_s": 1,
            "local_gc_min_interval_s": 0,
            "global_gc_min_interval_s": 0,
        },
    )

    class ObjectWithCyclicRef:
        def __init__(self):
            self.loop = self

    @ray.remote(num_cpus=1)
    class GarbageHolder:
        def __init__(self):
            gc.disable()
            self.garbage = None

        def make_garbage(self):
            x = ObjectWithCyclicRef()
            self.garbage = weakref.ref(x)
            return True

        def has_garbage(self):
            return self.garbage() is not None

    gc.disable()

    # 1) Test GC behavior for the local driver.

    # 1a) Wait for the first GC to happen to avoid timing issues.
    local_ref = weakref.ref(ObjectWithCyclicRef())
    wait_for_condition(lambda: local_ref() is None, retry_interval_ms=10)

    # 1b) Check that GC is called.
    wait_for_condition(
        lambda: local_ref() is None,
        timeout=5,
    )

    # 2) Test GC behavior for a remote actor.
    a = GarbageHolder.remote()

    # 2a) Wait for the first GC to happen to avoid timing issues.
    ray.get(a.make_garbage.remote())
    wait_for_condition(
        lambda: not ray.get(a.has_garbage.remote()), retry_interval_ms=10
    )

    # 2b) Check that GC is called.
    wait_for_condition(
        lambda: not ray.get(a.has_garbage.remote()),
        timeout=5,
    )

    gc.enable()


def test_gc_manager_thread_basic_functionality():
    mock_gc_collect = Mock(return_value=10)

    gc_thread = PythonGCThread(gc_collect_func=mock_gc_collect)
    gc_thread.start()
    assert gc_thread.is_alive()

    gc_thread.trigger_gc()
    wait_for_condition(lambda: mock_gc_collect.call_count == 1, timeout=2)

    gc_thread.trigger_gc()
    wait_for_condition(lambda: mock_gc_collect.call_count == 2, timeout=2)

    gc_thread.stop()
    assert not gc_thread.is_alive()


def test_gc_manager_thread_exception_handling():
    mock_gc_collect = Mock(side_effect=RuntimeError("GC failed"))

    gc_thread = PythonGCThread(gc_collect_func=mock_gc_collect)
    gc_thread.start()

    for _ in range(3):
        gc_thread.trigger_gc()
        time.sleep(0.1)

    assert gc_thread.is_alive()
    assert mock_gc_collect.call_count == 3

    gc_thread.stop()


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
