"""Tests for ray.util.multiprocessing that can run on a shared Ray cluster fixture.

Tests that require a standalone Ray cluster (for example, testing ray.init or shutdown
behavior) should go in test_multiprocessing_standalone.py.
"""
import multiprocessing as mp
import os
import platform
import queue
import random
import sys
import tempfile
import threading
import time

import pytest

import ray
from ray._common.test_utils import SignalActor, wait_for_condition
from ray.util.multiprocessing import JoinableQueue, Pool, TimeoutError


@pytest.fixture(scope="module")
def ray_init_4_cpu_shared():
    yield ray.init(num_cpus=4)
    ray.shutdown()


@pytest.fixture
def pool_4_processes(ray_init_4_cpu_shared):
    pool = Pool(processes=4)
    yield pool
    pool.terminate()
    pool.join()


@pytest.fixture
def pool_4_processes_python_multiprocessing_lib():
    pool = mp.Pool(processes=4)
    yield pool
    pool.terminate()
    pool.join()


def test_initializer(ray_init_4_cpu_shared):
    def init(dirname):
        with open(os.path.join(dirname, str(os.getpid())), "w") as f:
            print("hello", file=f)

    with tempfile.TemporaryDirectory() as dirname:
        num_processes = 4
        pool = Pool(processes=num_processes, initializer=init, initargs=(dirname,))

        assert len(os.listdir(dirname)) == 4
        pool.terminate()
        pool.join()


def test_close(pool_4_processes):
    def f(signal):
        ray.get(signal.wait.remote())
        return "hello"

    signal = SignalActor.remote()
    result = pool_4_processes.map_async(f, [signal for _ in range(4)])
    assert not result.ready()
    pool_4_processes.close()
    assert not result.ready()

    # Signal the head of line tasks to finish.
    ray.get(signal.send.remote())
    pool_4_processes.join()

    # close() shouldn't interrupt pending tasks, so check that they succeeded.
    result.wait(timeout=10)
    assert result.ready()
    assert result.successful()
    assert result.get() == ["hello"] * 4


def test_terminate(pool_4_processes):
    def f(signal):
        return ray.get(signal.wait.remote())

    signal = SignalActor.remote()
    result = pool_4_processes.map_async(f, [signal for _ in range(4)])
    assert not result.ready()
    pool_4_processes.terminate()

    # terminate() should interrupt pending tasks, so check that join() returns
    # even though the tasks should be blocked forever.
    pool_4_processes.join()
    result.wait(timeout=10)
    assert result.ready()
    assert not result.successful()
    with pytest.raises(ray.exceptions.RayError):
        result.get()


def test_apply(pool_4_processes):
    def f(arg1, arg2, kwarg1=None, kwarg2=None):
        assert arg1 == 1
        assert arg2 == 2
        assert kwarg1 is None
        assert kwarg2 == 3
        return 1

    assert pool_4_processes.apply(f, (1, 2), {"kwarg2": 3}) == 1
    with pytest.raises(AssertionError):
        pool_4_processes.apply(
            f,
            (
                2,
                2,
            ),
            {"kwarg2": 3},
        )
    with pytest.raises(Exception):
        pool_4_processes.apply(f, (1,))
    with pytest.raises(Exception):
        pool_4_processes.apply(f, (1, 2), {"kwarg1": 3})


def test_apply_async(pool_4_processes):
    def f(arg1, arg2, kwarg1=None, kwarg2=None):
        assert arg1 == 1
        assert arg2 == 2
        assert kwarg1 is None
        assert kwarg2 == 3
        return 1

    assert pool_4_processes.apply_async(f, (1, 2), {"kwarg2": 3}).get() == 1
    with pytest.raises(AssertionError):
        pool_4_processes.apply_async(
            f,
            (
                2,
                2,
            ),
            {"kwarg2": 3},
        ).get()
    with pytest.raises(Exception):
        pool_4_processes.apply_async(f, (1,)).get()
    with pytest.raises(Exception):
        pool_4_processes.apply_async(f, (1, 2), {"kwarg1": 3}).get()

    # Won't return until the input ObjectRef is fulfilled.
    def ten_over(args):
        signal, val = args
        ray.get(signal.wait.remote())
        return 10 / val

    signal = SignalActor.remote()
    result = pool_4_processes.apply_async(ten_over, ([signal, 10],))
    result.wait(timeout=0.01)
    assert not result.ready()
    with pytest.raises(TimeoutError):
        result.get(timeout=0.01)

    # Fulfill the ObjectRef.
    ray.get(signal.send.remote())
    result.wait(timeout=10)
    assert result.ready()
    assert result.successful()
    assert result.get() == 1

    signal = SignalActor.remote()
    result = pool_4_processes.apply_async(ten_over, ([signal, 0],))
    with pytest.raises(ValueError, match="not ready"):
        result.successful()

    # Fulfill the ObjectRef with 0, causing the task to fail (divide by zero).
    ray.get(signal.send.remote())
    result.wait(timeout=10)
    assert result.ready()
    assert not result.successful()
    with pytest.raises(ZeroDivisionError):
        result.get()


def test_map(pool_4_processes):
    def f(index):
        return index, os.getpid()

    results = pool_4_processes.map(f, range(100))
    assert len(results) == 100

    assert [index for index, _ in results] == list(range(100))
    # Each ready actor gets a first batch. Faster actors can then take more.
    assert len({pid for _, pid in results}) == 4

    def bad_func(args):
        raise Exception("test_map failure")

    with pytest.raises(Exception, match="test_map failure"):
        pool_4_processes.map(bad_func, range(10))


def test_map_does_not_queue_behind_busy_actor(ray_init_4_cpu_shared):
    gate = SignalActor.remote()

    def run(index):
        if index == 0:
            ray.get(gate.wait.remote())
        elif index == 3:
            ray.get(gate.send.remote())
        return os.getpid()

    with Pool(processes=2) as pool:
        pids = pool.map_async(run, range(4), chunksize=1).get(timeout=10)
        assert pids[0] != pids[1] == pids[2] == pids[3]


def test_map_async(pool_4_processes):
    def f(args):
        index, signal = args
        ray.get(signal.wait.remote())
        return index, os.getpid()

    signal = SignalActor.remote()
    async_result = pool_4_processes.map_async(f, [(i, signal) for i in range(1000)])
    assert not async_result.ready()
    with pytest.raises(TimeoutError):
        async_result.get(timeout=0.01)
    async_result.wait(timeout=0.01)

    wait_for_condition(lambda: ray.get(signal.cur_num_waiters.remote()) == 4)
    # Send the signal to finish the tasks.
    ray.get(signal.send.remote())
    async_result.wait(timeout=10)
    assert async_result.ready()
    assert async_result.successful()

    results = async_result.get()
    assert len(results) == 1000

    assert [index for index, _ in results] == list(range(1000))
    # Each ready actor gets a first batch. Faster actors can then take more.
    assert len({pid for _, pid in results}) == 4

    def bad_func(index):
        if index == 50:
            raise Exception("test_map_async failure")

    async_result = pool_4_processes.map_async(bad_func, range(100))
    async_result.wait(10)
    assert async_result.ready()
    assert not async_result.successful()

    with pytest.raises(Exception, match="test_map_async failure"):
        async_result.get()


def test_starmap(pool_4_processes):
    def f(*args):
        return args

    args = [tuple(range(i)) for i in range(100)]
    assert pool_4_processes.starmap(f, args) == args
    assert pool_4_processes.starmap(lambda x, y: x + y, zip([1, 2], [3, 4])) == [4, 6]


def test_callbacks(pool_4_processes, pool_4_processes_python_multiprocessing_lib):
    Queue = JoinableQueue if platform.system() == "Windows" else queue.Queue
    callback_queue = Queue()

    def callback(result):
        callback_queue.put(result)

    def error_callback(error):
        callback_queue.put(error)

    # Will not error, check that callback is called.
    result = pool_4_processes.apply_async(
        callback_test_helper, ((0, [1]),), callback=callback
    )
    assert callback_queue.get() == 0
    result.get()

    # Will error, check that error_callback is called.
    result = pool_4_processes.apply_async(
        callback_test_helper, ((0, [0]),), error_callback=error_callback
    )
    assert isinstance(callback_queue.get(), Exception)
    with pytest.raises(Exception, match="intentional failure"):
        result.get()

    # Ensure Ray's map_async behavior matches Multiprocessing's map_async
    process_pools = [pool_4_processes, pool_4_processes_python_multiprocessing_lib]

    for process_pool in process_pools:
        # Test error callbacks for map_async.
        test_callback_types = ["regular callback", "error callback"]

        for callback_type in test_callback_types:
            # Reinitialize queue to track number of callback calls made by
            # the current process_pool and callback_type in map_async
            callback_queue = Queue()

            indices, error_indices = list(range(20)), []
            if callback_type == "error callback":
                error_indices = [2, 10, 15]
            result = process_pool.map_async(
                callback_test_helper,
                [(index, error_indices) for index in indices],
                callback=callback,
                error_callback=error_callback,
            )
            callback_results = None
            result.wait()

            callback_results = callback_queue.get()
            callback_queue.task_done()

            # Ensure that callback or error_callback was called only once
            assert callback_queue.qsize() == 0

            if callback_type == "regular callback":
                assert result.successful()
            else:
                assert not result.successful()

            if callback_type == "regular callback":
                # Check that regular callback returned a list of all indices
                for index in callback_results:
                    assert index in indices
                    indices.remove(index)
                assert len(indices) == 0
            else:
                # Check that error callback returned a single exception
                assert isinstance(callback_results, Exception)


def callback_test_helper(args):
    """
    This is a helper function for the test_callbacks test. It must be placed
    outside the test because Python's Multiprocessing library uses Pickle to
    serialize functions, but Pickle cannot serialize local functions.
    """
    time.sleep(0.1 * random.random())
    index = args[0]
    err_indices = args[1]
    if index in err_indices:
        raise Exception("intentional failure")
    return index


@pytest.mark.parametrize("use_iter", [True, False])
def test_imap(pool_4_processes, use_iter):
    def f(args):
        time.sleep(0.1 * random.random())
        index = args[0]
        err_indices = args[1]
        if index in err_indices:
            raise Exception("intentional failure")
        return index

    error_indices = [2, 10, 15]
    if use_iter:
        imap_iterable = iter([(index, error_indices) for index in range(20)])
    else:
        imap_iterable = [(index, error_indices) for index in range(20)]
    result_iter = pool_4_processes.imap(f, imap_iterable, chunksize=3)
    for i in range(20):
        result = result_iter.next()
        if i in error_indices:
            assert isinstance(result, Exception)
        else:
            assert result == i

    with pytest.raises(StopIteration):
        result_iter.next()


def test_imap_fail_on_non_iterable(pool_4_processes):
    def fn(_):
        pass

    non_iterable = 3

    with pytest.raises(TypeError, match="object is not iterable"):
        pool_4_processes.imap(fn, non_iterable)

    with pytest.raises(TypeError, match="object is not iterable"):
        pool_4_processes.imap_unordered(fn, non_iterable)


@pytest.mark.parametrize("use_iter", [True, False])
def test_imap_unordered(pool_4_processes, use_iter):
    signal = SignalActor.remote()

    error_indices = {2, 7}

    def f(index):
        if index == 0:
            ray.get(signal.wait.remote())

        if index in error_indices:
            raise Exception("intentional failure")

        return index

    if use_iter:
        imap_iterable = range(10)
    else:
        imap_iterable = list(range(10))

    in_order = []
    num_errors = 0
    result_iter = pool_4_processes.imap_unordered(f, imap_iterable, chunksize=1)
    for i in range(10):
        result = result_iter.next()
        if len(in_order) == 0:
            # After the first result is back, send the signal to unblock index == 0.
            # This guarantees that the results come in out of order.
            ray.get(signal.send.remote())

        if isinstance(result, Exception):
            in_order.append(True)
            num_errors += 1
        else:
            in_order.append(result == i)

    # Check that the results didn't come back all in order.
    # This is guaranteed not to happen because we blocked index == 0 until at least one
    # other result was available.
    assert not all(in_order)
    assert num_errors == len(error_indices)

    with pytest.raises(StopIteration):
        result_iter.next()


def test_imap_timeout(pool_4_processes):
    """Test the timeout parameter to imap."""
    signal = SignalActor.remote()

    def f(index):
        if index == 0:
            ray.get(signal.wait.remote())
        return index

    # index == 0 will block, so the first call to get a result should time out.
    result_iter = pool_4_processes.imap(f, range(10))
    with pytest.raises(TimeoutError):
        result_iter.next(timeout=0.5)

    # Unblock index == 0, then all results should come back in order.
    ray.get(signal.send.remote())
    for i in range(10):
        assert result_iter.next() == i

    with pytest.raises(StopIteration):
        result_iter.next()


def test_imap_unordered_timeout(pool_4_processes):
    """Test the timeout parameter to imap_unordered."""
    signal = SignalActor.remote()

    def f(index):
        if index == 0:
            ray.get(signal.wait.remote())
        return index

    # index == 0 will block, but imap_unordered will return results as they're ready,
    # so we will get some results before the timeout occurs. After unblocking
    # index == 0, the results should all come back correctly (in an arbitrary order).
    results = []
    got_timeout = False
    result_iter = pool_4_processes.imap_unordered(f, range(10), chunksize=1)
    while len(results) < 10:
        try:
            index = result_iter.next(timeout=0.5)
            if not got_timeout:
                # Prior to getting the timeout, none of the results should be
                # index == 0, which is blocked.
                assert index != 0

            results.append(index)
        except TimeoutError:
            # We should only get exactly one timeout and it should happen after getting
            # other un-blocked results first.
            assert not got_timeout
            assert len(results) > 0
            got_timeout = True
            ray.get(signal.send.remote())

    with pytest.raises(StopIteration):
        result_iter.next()

    # The results should not have come back in order because index == 0 was blocking.
    assert results != list(range(10)), results


def _block(gate):
    ray.get(gate.wait.remote())
    return os.getpid()


@pytest.mark.parametrize(
    "capacity", [dict(processes=1), dict(min_size=1, max_size=1), dict(max_size=1)]
)
def test_snapshot_while_busy(ray_init_4_cpu_shared, capacity):
    gate = SignalActor.remote()
    with Pool(**capacity) as pool:
        first = pool.apply_async(_block, (gate,))
        wait_for_condition(lambda: ray.get(gate.cur_num_waiters.remote()) == 1)
        captured = [1]
        data = {"x": [2]}

        def total(nested):
            return captured[0] + nested["x"][0]

        single = pool.apply_async(total, kwargs={"nested": data})
        mapped = pool.map_async(total, [data, data], chunksize=1)
        starred = pool.starmap_async(total, [(data,)])
        streamed = pool.imap(total, [data])
        captured[0] = 10
        data["x"][0] = 20
        ray.get(gate.send.remote())
        first.get(timeout=10)
        assert single.get(timeout=10) == 3
        assert mapped.get(timeout=10) == [3, 3]
        assert starred.get(timeout=10) == [3]
        assert streamed.next(timeout=10) == 3
        assert list(streamed) == []


def test_concurrent_actor_recycles_only_after_both_calls(ray_init_4_cpu_shared):
    gate = SignalActor.remote()
    with Pool(
        processes=1, maxtasksperchild=2, ray_remote_args={"max_concurrency": 2}
    ) as pool:
        pair = [pool.apply_async(_block, (gate,)) for _ in range(2)]
        wait_for_condition(lambda: ray.get(gate.cur_num_waiters.remote()) == 2)
        following = pool.apply_async(os.getpid)
        assert not following.ready()
        ray.get(gate.send.remote())
        pids = [r.get(timeout=10) for r in pair]
        assert pids[0] == pids[1] != following.get(timeout=15)


def test_initializer_failure(ray_init_4_cpu_shared):
    def fail():
        raise RuntimeError("initializer failed")

    with pytest.raises(ray.exceptions.ActorDiedError):
        Pool(processes=1, initializer=fail)
    with Pool(max_size=1, initializer=fail) as pool:
        with pytest.raises(ray.exceptions.ActorDiedError):
            pool.apply_async(abs, (-1,)).get(timeout=15)
        pool.close()
        with pytest.raises(RuntimeError, match="Pool failed"):
            pool.join()


def test_ray_managed_retry(ray_init_4_cpu_shared, tmp_path):
    path = str(tmp_path / "first-attempt")

    def attempt():
        try:
            with open(path, "x"):
                pass
        except FileExistsError:
            return 42
        os._exit(1)

    with Pool(
        processes=1, ray_remote_args={"max_restarts": 1, "max_task_retries": 1}
    ) as pool:
        assert pool.apply_async(attempt).get(timeout=20) == 42
        assert pool.apply_async(abs, (-1,)).get(timeout=10) == 1


def test_imap_bounds_prefetch_behind_slow_first_item(ray_init_4_cpu_shared):
    gate = SignalActor.remote()
    consumed = []

    def inputs():
        for i in range(100):
            consumed.append(i)
            yield i

    def task(i):
        if i == 0:
            ray.get(gate.wait.remote())
        return i

    with Pool(processes=2) as pool:
        results = pool.imap(task, inputs())
        with pytest.raises(TimeoutError):
            results.next(timeout=0.5)
        assert consumed == [0, 1]
        ray.get(gate.send.remote())
        assert list(results) == list(range(100))
        for mapper in (pool.imap, pool.imap_unordered):
            for n in (0, 10, 11):
                assert sorted(mapper(abs, iter(range(n)), chunksize=2)) == list(
                    range(n)
                )


@pytest.mark.parametrize("method", ["imap", "imap_unordered"])
def test_imap_input_failure(ray_init_4_cpu_shared, method):
    def inputs():
        yield from range(3)
        raise ValueError("producer failed")

    with Pool(processes=1) as pool:
        iterator = getattr(pool, method)(abs, inputs(), chunksize=2)
        assert [iterator.next(timeout=10) for _ in range(3)] == [0, 1, 2]
        with pytest.raises(ValueError, match="producer failed"):
            next(iterator)
        with pytest.raises(StopIteration):
            next(iterator)

        def fail_immediately():
            raise ValueError("no input")
            yield

        with pytest.raises(ValueError, match="no input"):
            getattr(pool, method)(abs, fail_immediately())
        iterator = getattr(pool, method)(abs, range(10))
        pool.close()
        pool.join()
        assert list(iterator) == [0]


def test_imap_termination_precedes_pending_input_error(ray_init_4_cpu_shared):
    gate = SignalActor.remote()

    def inputs():
        yield gate
        raise ValueError("producer failed")

    with Pool(processes=1) as pool:
        iterator = pool.imap(_block, inputs(), chunksize=2)
        with pytest.raises(TimeoutError):
            iterator.next(timeout=0)
        pool.terminate()
        with pytest.raises(ray.exceptions.RayError):
            iterator.next(timeout=10)
        with pytest.raises(StopIteration):
            next(iterator)


def test_deserialize_inputs_only_on_workers(ray_init_4_cpu_shared):
    def restore(driver):
        assert os.getpid() != driver
        return -123

    class Payload:
        def __reduce__(self):
            return restore, (os.getpid(),)

    with Pool(max_size=1) as pool:
        assert pool.apply(abs, (Payload(),)) == 123
        assert pool.map(abs, [Payload()]) == [123]


def test_map_consumers_do_not_share_result_list(pool_4_processes):
    result = pool_4_processes.map_async(abs, [-2, -1], chunksize=1, callback=list.clear)
    first = result.get(timeout=10)
    assert first == [2, 1]
    first.clear()
    assert result.get() == [2, 1]


def test_callback_thread_failure_does_not_strand_results(pool_4_processes, monkeypatch):
    start = threading.Thread.start

    def fail_callback(thread):
        if getattr(thread._target, "__name__", "") == "invoke":
            raise RuntimeError("can't start new thread")
        start(thread)

    monkeypatch.setattr(threading.Thread, "start", fail_callback)
    values = []
    result = pool_4_processes.apply_async(abs, (-3,), callback=values.append)
    assert result.get(timeout=10) == 3
    assert values == [3]


def test_result_deserialization_can_call_ray(pool_4_processes):
    gate = SignalActor.remote()
    assert ray.get(gate.cur_num_waiters.remote()) == 0

    def restore():
        return ray.get(gate.cur_num_waiters.remote(), timeout=5)

    class Result:
        def __reduce__(self):
            return restore, ()

    assert pool_4_processes.apply_async(Result).get(timeout=10) == 0


def test_pool_inherits_parent_placement_group(ray_init_4_cpu_shared):
    from ray.util import (
        get_current_placement_group,
        placement_group,
        remove_placement_group,
    )
    from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy

    @ray.remote(num_cpus=0)
    def parent():
        with Pool(1, ray_remote_args={"num_cpus": 0.5}, maxtasksperchild=1) as pool:
            inherited = [pool.apply(get_current_placement_group) for _ in range(2)]
        with Pool(
            max_size=1, ray_remote_args={"scheduling_strategy": "DEFAULT"}
        ) as pool:
            return inherited, pool.apply(get_current_placement_group)

    group = placement_group([{"CPU": 1}])
    try:
        ray.get(group.ready(), timeout=10)
        strategy = PlacementGroupSchedulingStrategy(
            group, placement_group_capture_child_tasks=True
        )
        assert ray.get(
            parent.options(scheduling_strategy=strategy).remote(), timeout=20
        ) == ([group, group], None)
    finally:
        remove_placement_group(group)


def test_large_chunksize_does_not_stop_scheduler(pool_4_processes):
    for method in ("map", "imap", "imap_unordered"):
        mapper = getattr(pool_4_processes, method)
        assert sorted(mapper(abs, range(2), chunksize=sys.maxsize + 1)) == [0, 1]
    assert pool_4_processes.apply(abs, (-3,)) == 3


def test_default_batching_for_generators(pool_4_processes, monkeypatch):
    counts = []
    submit = pool_4_processes._enqueue

    def capture(work):
        counts.append(work.remaining)
        submit(work)

    monkeypatch.setattr(pool_4_processes, "_enqueue", capture)
    data = list(range(128))
    assert pool_4_processes.map(abs, (x for x in data)) == data
    assert pool_4_processes.starmap(abs, ((x,) for x in data)) == data
    assert counts == [16, 16]


def test_map_failure_order_and_callback(ray_init_4_cpu_shared):
    gate = SignalActor.remote()
    errors = []

    def fail(i):
        if i == 0:
            ray.get(gate.wait.remote())
        raise ValueError(i)

    def on_error(exc):
        errors.append(exc.args[0])
        ray.get(gate.send.remote())

    with Pool(processes=2) as pool:
        result = pool.map_async(fail, [0, 1], chunksize=1, error_callback=on_error)
        with pytest.raises(ValueError, match="0"):
            result.get(timeout=10)
        assert errors == [1]
        assert not result.successful()


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
