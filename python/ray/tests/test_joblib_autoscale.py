import concurrent.futures
import gc
import inspect
import os
import queue
import sys
import threading
import weakref
from types import SimpleNamespace
from unittest.mock import patch

import joblib
import pytest

import ray
from ray._common.test_utils import SignalActor, wait_for_condition
from ray.util.joblib import register_ray
from ray.util.joblib.ray_backend import RayBackend, _configure_pool_args
from ray.util.multiprocessing import Pool
from ray.util.multiprocessing.pool import (
    PoolTaskError,
    _ActorSlotSet,
    _ActorSlotState,
    _Scheduler,
    _TaskResult,
    _Work,
)


def _state_count(pool, state):
    scheduler = pool._actor_set.scheduler
    states = scheduler.snapshot
    if state is _ActorSlotState.EMPTY:
        return scheduler.ceiling - len(states)
    return states.count(state)


def _current_actor_id():
    return ray.get_runtime_context().get_actor_id()


def _set_environment_variable(key, value):
    os.environ[key] = value


class Ref(concurrent.futures.Future):
    def future(self):
        return self


class Actor:
    def __init__(self):
        self.ready = Ref()
        self.exit = Ref()
        self.calls = []
        self.ping = SimpleNamespace(remote=lambda: self.ready)
        self.__ray_terminate__ = SimpleNamespace(remote=lambda: self.exit)
        self.run_batch = SimpleNamespace(remote=self.submit)

    def submit(self, func, batch):
        ref = Ref()
        self.calls.append(ref)
        return ref


def complete(scheduler, ref, value=None, *, error=None):
    """Deliver one actor reply and run the resulting scheduling pass."""
    if error is None:
        ref.set_result(value)
    else:
        ref.set_exception(error)
    scheduler.handle(scheduler.events.get(timeout=1))
    scheduler.schedule()


def setup_work(n, limit=None, size=1):
    actors = []

    def create():
        actor = Actor()
        actors.append(actor)
        return actor

    scheduler = _Scheduler(create, 0, size, 60, limit)
    results = queue.SimpleQueue()
    scheduler.handle(("work", _Work(abs, iter(range(n)), n, results)))
    scheduler.schedule()
    return scheduler, actors, results


def test_wait_for_ready_and_confirmed_exit():
    scheduler, actors, results = setup_work(2, limit=1)
    old = next(iter(scheduler.slots))
    assert not actors[0].calls
    complete(scheduler, actors[0].ready)
    assert len(actors[0].calls) == 1
    complete(scheduler, actors[0].calls[0], [1])
    assert results.get_nowait() == (0, [_TaskResult(value=1)])
    assert old.state is _ActorSlotState.DRAINING
    assert len(actors) == 1 and scheduler.backlog == 1
    complete(scheduler, actors[0].exit, error=ray.exceptions.ActorDiedError())
    assert len(actors) == 2
    replacement = next(iter(scheduler.slots))
    scheduler.handle(("ready", old, actors[0].ready))
    assert replacement.state is _ActorSlotState.STARTING
    assert not actors[1].calls


@pytest.mark.parametrize("n, per_actor", [(2, 1), (6, 2)])
def test_dispatch_balances_concurrent_actors_and_honors_limit(n, per_actor):
    scheduler, actors, _ = setup_work(n, limit=2, size=2)
    scheduler.concurrency = 3
    for actor in actors:
        actor.ready.set_result(None)
        scheduler.handle(scheduler.events.get_nowait())
    scheduler.schedule()
    assert [len(actor.calls) for actor in actors] == [per_actor] * 2
    assert scheduler.backlog == n - 2 * per_actor


def test_transient_failure_preserves_actor():
    scheduler, actors, results = setup_work(2)
    complete(scheduler, actors[0].ready)
    exc = ray.exceptions.ActorUnavailableError("network", None)
    complete(scheduler, actors[0].calls[0], error=exc)
    assert results.get_nowait()[1][0].error is exc
    assert len(actors) == 1 and len(actors[0].calls) == 2


@pytest.fixture
def clock(monkeypatch):
    from ray.util.multiprocessing import pool

    ticks = SimpleNamespace(now=0)
    monkeypatch.setattr(pool, "time", SimpleNamespace(monotonic=lambda: ticks.now))
    return ticks


def test_fixed_startup_requires_all_actors(clock):
    actors = [Actor(), Actor()]
    pending = iter(actors)
    scheduler = _Scheduler(lambda: next(pending), 2, 2, 60, None, wait_for_startup=True)
    scheduler.schedule()
    complete(scheduler, actors[0].ready)
    error = ray.exceptions.ActorUnavailableError("network", None)
    for _ in range(2):
        complete(scheduler, actors[1].ready, error=error)
        actors[1].ready = Ref()
        clock.now += 1
        scheduler.schedule()
    with pytest.raises(ray.exceptions.ActorUnavailableError):
        complete(scheduler, actors[1].ready, error=error)


def test_startup_retries_are_bounded_during_close(clock):
    scheduler, actors, _ = setup_work(1)
    scheduler.handle(("close",))
    error = ray.exceptions.ActorDiedError()
    for attempt in (1, 2):
        complete(scheduler, actors[-1].ready, error=error)
        assert scheduler.schedule() > 0
        assert len(actors) == attempt
        clock.now += 1
        scheduler.schedule()
    with pytest.raises(ray.exceptions.ActorDiedError):
        complete(scheduler, actors[-1].ready, error=error)
    assert len(actors) == 3 and scheduler.backlog == 1


def test_startup_failure_with_healthy_peer(clock):
    scheduler, actors, results = setup_work(2, size=2)
    scheduler.floor = 2
    complete(scheduler, actors[0].ready)
    for _ in range(3):
        complete(scheduler, actors[-1].ready, error=ray.exceptions.ActorDiedError())
        clock.now += 1
        scheduler.schedule()

    for index in range(2):
        complete(scheduler, actors[0].calls[index], [index])
        assert results.get_nowait() == (index, [_TaskResult(value=index)])
    assert len(actors) == 4
    scheduler.handle(("work", _Work(abs, iter([1]), 1, results)))
    scheduler.schedule()
    assert len(actors) == 5


@pytest.mark.parametrize("late_failure", [False, True])
def test_recycle_after_sibling_exhausts_startup_budget(clock, late_failure):
    scheduler, actors, results = setup_work(2, limit=1, size=2)
    complete(scheduler, actors[0].ready)
    for _ in range(2 if late_failure else 3):
        complete(scheduler, actors[-1].ready, error=ray.exceptions.ActorDiedError())
        clock.now += 1
        scheduler.schedule()
    complete(scheduler, actors[0].calls[0], [0])
    complete(scheduler, actors[0].exit)
    if late_failure:
        complete(scheduler, actors[-1].ready, error=ray.exceptions.ActorDiedError())
    assert len(actors) == 5
    complete(scheduler, actors[-1].ready)
    complete(scheduler, actors[-1].calls[0], [1])
    assert [results.get_nowait()[0] for _ in range(2)] == [0, 1]


def test_refill_keeps_pending_actor_until_demand_stays_low(clock, monkeypatch):
    killed = []
    monkeypatch.setattr(ray, "kill", killed.append)
    scheduler, actors, results = setup_work(2, size=2)
    complete(scheduler, actors[0].ready)
    for i in range(4):
        clock.now += 0.05
        complete(scheduler, actors[0].calls[i], [i])
        assert not killed
        if i < 3:
            scheduler.handle(("work", _Work(abs, iter([i]), 1, results)))
            scheduler.schedule()
    assert len(actors) == 2 and scheduler.schedule() > 0
    clock.now += 1
    scheduler.schedule()
    assert killed == [actors[1]]


def test_staggered_withdrawals_get_separate_deadlines(clock, monkeypatch):
    killed = []
    monkeypatch.setattr(ray, "kill", killed.append)
    scheduler, actors, results = setup_work(3, size=3)
    complete(scheduler, actors[0].ready)
    complete(scheduler, actors[0].calls[0], [0])
    clock.now = 0.09
    complete(scheduler, actors[0].calls[1], [1])
    clock.now = 0.11
    scheduler.schedule()
    assert killed == [actors[2]]
    scheduler.handle(("work", _Work(abs, iter([3]), 1, results)))
    scheduler.schedule()
    complete(scheduler, actors[1].ready)
    assert len(actors[1].calls) == 1


def test_refill_preserves_startup_backoff(clock):
    scheduler, actors, results = setup_work(2, size=2)
    complete(scheduler, actors[0].ready)
    complete(scheduler, actors[1].ready, error=ray.exceptions.ActorDiedError())
    complete(scheduler, actors[0].calls[0], [0])
    clock.now += 0.01
    scheduler.handle(("work", _Work(abs, iter([2]), 1, results)))
    assert scheduler.schedule() > 0
    assert len(actors) == 2
    clock.now += 1
    scheduler.schedule()
    assert len(actors) == 3


def test_retry_ping_without_replacing_actor(clock):
    scheduler, actors, _ = setup_work(1)
    actor = actors[0]
    complete(
        scheduler,
        actor.ready,
        error=ray.exceptions.ActorUnavailableError("network", None),
    )
    assert not actor.calls
    actor.ready = Ref()
    clock.now += 1
    scheduler.schedule()
    complete(scheduler, actor.ready)
    assert len(actors) == len(actor.calls) == 1


def test_mixed_startup_errors_share_budget(clock, monkeypatch):
    scheduler, actors, _ = setup_work(2, size=2)
    killed = []
    monkeypatch.setattr(ray, "kill", killed.append)
    complete(scheduler, actors[0].ready)
    complete(scheduler, actors[1].ready, error=ray.exceptions.ActorDiedError())
    clock.now += 1
    scheduler.schedule()
    replacement = actors[-1]
    for _ in range(2):
        complete(
            scheduler,
            replacement.ready,
            error=ray.exceptions.ActorUnavailableError("network", None),
        )
        replacement.ready = Ref()
        clock.now += 1
        scheduler.schedule()
    assert killed == [replacement]
    assert len(scheduler.slots) == 2
    complete(scheduler, replacement.exit, error=ray.exceptions.ActorDiedError())
    assert len(scheduler.slots) == 1 and len(actors) == 3
    complete(scheduler, actors[0].calls[0], [1])
    assert len(actors[0].calls) == 2


@pytest.mark.parametrize("dead", [False, True])
def test_delayed_exit_confirmation(monkeypatch, dead):
    from ray.core.generated.gcs_pb2 import ActorTableData
    from ray.util.multiprocessing.pool import _read_result

    def unavailable(ref):
        raise ray.exceptions.ActorUnavailableError("exit", None)

    monkeypatch.setattr(ray, "get", unavailable)
    states = iter([None, ActorTableData.DEAD if dead else ActorTableData.ALIVE])
    actor = SimpleNamespace(_get_local_state=lambda: next(states))
    event = ("exit", SimpleNamespace(actor=actor))
    stop = SimpleNamespace(wait=lambda _: False)
    if dead:
        assert _read_result(None, event, stop) is None
    else:
        with pytest.raises(ray.exceptions.ActorUnavailableError):
            _read_result(None, event, stop)


def test_ambiguous_exit_fails_pool():
    scheduler, actors, _ = setup_work(2, limit=1)
    complete(scheduler, actors[0].ready)
    complete(scheduler, actors[0].calls[0], [1])
    with pytest.raises(ray.exceptions.ActorUnavailableError):
        complete(
            scheduler,
            actors[0].exit,
            error=ray.exceptions.ActorUnavailableError("network", None),
        )
    assert len(scheduler.slots) == len(actors) == 1


def test_withdraw_surplus_and_no_early_reuse(monkeypatch):
    killed = []
    monkeypatch.setattr(ray, "kill", killed.append)
    scheduler, actors, _ = setup_work(2, size=2)
    complete(scheduler, actors[0].ready)
    for i in range(2):
        complete(scheduler, actors[0].calls[i], [i])
    assert killed == [actors[1]]
    assert len(scheduler.slots) == 2
    complete(scheduler, actors[1].ready)
    assert not actors[1].calls
    complete(scheduler, actors[1].exit)
    assert len(scheduler.slots) == 1


def test_callback_registration_error_does_not_replay(monkeypatch):
    scheduler, actors, _ = setup_work(2)

    def fail(*args):
        raise RuntimeError("cannot register callback")

    monkeypatch.setattr(Ref, "add_done_callback", fail)
    with pytest.raises(RuntimeError, match="cannot register"):
        complete(scheduler, actors[0].ready)
    assert len(actors[0].calls) == 1
    assert scheduler.backlog == 1 and scheduler.inflight == 1


@pytest.mark.parametrize("init_failed", [False, True])
def test_starting_actor_death_uses_reported_failure_cause(init_failed, clock):
    scheduler, actors, _ = setup_work(1)
    error = ray.exceptions.ActorDiedError()
    error._actor_init_failed = init_failed
    if init_failed:
        with pytest.raises(ray.exceptions.ActorDiedError):
            complete(scheduler, actors[0].ready, error=error)
        assert len(actors) == 1
    else:
        complete(scheduler, actors[0].ready, error=error)
        clock.now += 1
        scheduler.schedule()
        assert len(actors) == 2


def test_withdrawal_failure_keeps_slot_reserved(monkeypatch):
    scheduler, actors, _ = setup_work(1)
    scheduler.closing = True
    scheduler.backlog = 0
    scheduler.pending.clear()

    def fail(actor):
        assert actor is actors[0]
        assert not scheduler.admission.locked()
        raise RuntimeError("cancel failed")

    monkeypatch.setattr(ray, "kill", fail)
    with pytest.raises(RuntimeError, match="cancel failed"):
        scheduler.schedule()
    assert next(iter(scheduler.slots)).state is _ActorSlotState.DRAINING


@pytest.mark.parametrize("cpus", [0, 1], ids=["pending", "idle"])
def test_pool_can_be_collected_without_explicit_shutdown(shutdown_only, cpus):
    ray.init(num_cpus=cpus)
    pool = Pool(max_size=1, ray_remote_args={"num_cpus": 1})
    result = pool.apply_async(abs, (-1,))
    if cpus:
        assert result.get(timeout=10) == 1
    else:
        wait_for_condition(
            lambda pool=pool: _state_count(pool, _ActorSlotState.STARTING) == 1
        )

    actor_set_ref = weakref.ref(pool._actor_set)
    pool_ref = weakref.ref(pool)
    scheduler = pool._actor_set.scheduler
    del result, pool
    gc.collect()
    scheduler.join(timeout=10)

    assert pool_ref() is None
    assert actor_set_ref() is None
    assert not scheduler.is_alive()


@pytest.mark.parametrize(
    "options",
    [
        {"processes": 1.5, "min_size": 0},
        {"processes": True},
        {"max_size": 0},
        {"min_size": -1, "max_size": 1},
        {"min_size": 2, "max_size": 1},
        {"max_size": 1, "idle_timeout_s": True},
        {"max_size": 1, "idle_timeout_s": False},
        {"max_size": 1, "idle_timeout_s": -1},
        {"max_size": 1, "idle_timeout_s": float("nan")},
        {"max_size": 1, "idle_timeout_s": float("inf")},
        {"max_size": 1, "idle_timeout_s": "60"},
        {"max_size": True},
        {"max_size": 1.5},
        {"max_size": 1, "min_size": False},
        {"max_size": 1, "min_size": 0.5},
    ],
)
def test_pool_validates_capacity(monkeypatch, options):
    monkeypatch.setattr(Pool, "_init_ray", lambda *args: 1)
    with pytest.raises(ValueError):
        Pool(**options)


@pytest.mark.parametrize("maxtasksperchild", [0, -1, 1.5, True])
@patch.object(Pool, "_init_ray")
def test_pool_validates_maxtasksperchild(init_ray, maxtasksperchild):
    with pytest.raises(ValueError, match="maxtasksperchild"):
        Pool(max_size=1, maxtasksperchild=maxtasksperchild)
    init_ray.assert_not_called()


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("get_if_exists", True),
        ("max_concurrency", 2),
        ("max_restarts", 1),
        ("max_task_retries", 1),
    ],
)
@patch.object(Pool, "_init_ray")
def test_adjustable_pool_rejects_incompatible_actor_options(init_ray, option, value):
    with pytest.raises(ValueError, match=rf"{option}=.*got {value}"):
        Pool(max_size=1, ray_remote_args={option: value})
    init_ray.assert_not_called()


def wait_for_signal(gate):
    ray.get(gate.wait.remote())


def test_pool_scales_with_work_and_releases_idle_actors(shutdown_only):
    ray.init(num_cpus=2)
    signal = SignalActor.remote()
    pool = Pool(
        min_size=1,
        max_size=2,
        idle_timeout_s=0.05,
        ray_remote_args={"num_cpus": 1},
    )

    results = [pool.apply_async(wait_for_signal, (signal,)) for _ in range(6)]
    wait_for_condition(lambda: _state_count(pool, _ActorSlotState.ACTIVE) == 2)
    ray.get(signal.send.remote())
    assert [result.get(timeout=20) for result in results] == [None] * 6
    wait_for_condition(
        lambda: _state_count(pool, _ActorSlotState.ACTIVE) == 1
        and _state_count(pool, _ActorSlotState.EMPTY) == 1
    )

    pool.close()
    pool.join()


def test_pool_scales_from_and_back_to_zero(shutdown_only):
    ray.init(num_cpus=1)
    pool = Pool(min_size=0, max_size=1, idle_timeout_s=0.05)

    first_actor_id = pool.apply(_current_actor_id)
    wait_for_condition(lambda: _state_count(pool, _ActorSlotState.EMPTY) == 1)
    second_actor_id = pool.apply(_current_actor_id)

    assert first_actor_id != second_actor_id
    pool.close()
    pool.join()


def test_unused_pending_actor_withdraws_resource_demand(shutdown_only):
    from ray._private.worker import global_worker

    ray.init(num_cpus=1)
    signal = SignalActor.remote()

    def pending_cpu_requests():
        usage = global_worker.gcs_client.get_all_resource_usage(timeout=5)
        return sum(
            demand.num_ready_requests_queued
            for demand in usage.resource_usage_data.resource_load_by_shape.resource_demands
            if demand.shape.get("CPU", 0) > 0
        )

    with Pool(
        min_size=1, max_size=4, idle_timeout_s=60, ray_remote_args={"num_cpus": 1}
    ) as pool:
        wait_for_condition(lambda: _state_count(pool, _ActorSlotState.ACTIVE) == 1)
        tail = SignalActor.remote()
        for _ in range(2):
            results = [pool.apply_async(wait_for_signal, (signal,)) for _ in range(3)]
            last = pool.apply_async(wait_for_signal, (tail,))
            wait_for_condition(lambda: pending_cpu_requests() == 3)
            ray.get(signal.send.remote())
            assert [result.get(timeout=20) for result in results] == [None] * 3
            wait_for_condition(lambda: ray.get(tail.cur_num_waiters.remote()) == 1)
            wait_for_condition(lambda: _state_count(pool, _ActorSlotState.EMPTY) == 3)
            wait_for_condition(lambda: pending_cpu_requests() == 0)
            assert not last.ready()
            ray.get(tail.send.remote())
            assert last.get(timeout=20) is None
            ray.get(signal.send.remote(clear=True))
            ray.get(tail.send.remote(clear=True))
    pool.join()


@pytest.mark.parametrize("min_size", [1, 2])
def test_ready_actor_finishes_while_capacity_is_pending(shutdown_only, min_size):
    ray.init(num_cpus=1)
    signal = SignalActor.remote()
    pool = Pool(min_size=min_size, max_size=2, ray_remote_args={"num_cpus": 1})

    def wait_and_return_actor_id(signal):
        ray.get(signal.wait.remote())
        return _current_actor_id()

    results = [pool.apply_async(wait_and_return_actor_id, (signal,)) for _ in range(3)]
    wait_for_condition(
        lambda: _state_count(pool, _ActorSlotState.ACTIVE) == 1
        and _state_count(pool, _ActorSlotState.STARTING) == 1
    )
    ray.get(signal.send.remote())
    actor_ids = [result.get(timeout=20) for result in results]

    assert len(set(actor_ids)) == 1
    wait_for_condition(
        lambda: _state_count(pool, _ActorSlotState.ACTIVE) == 1
        and _state_count(pool, _ActorSlotState.STARTING) == min_size - 1
    )
    pool.close()
    pool.join()


def test_close_drains_queued_batches(shutdown_only):
    ray.init(num_cpus=1)
    pool = Pool(maxtasksperchild=1, max_size=2, ray_remote_args={"num_cpus": 1})
    results = [pool.apply_async(abs, (value,)) for value in range(-4, 0)]

    pool.close()

    assert [result.get(timeout=20) for result in results] == [4, 3, 2, 1]
    pool.join()


def test_unschedulable_actor_remains_pending_until_terminated(shutdown_only):
    ray.init(num_cpus=1)
    pool = Pool(
        min_size=0,
        max_size=1,
        idle_timeout_s=0,
        ray_remote_args={"resources": {"unavailable_resource": 1}},
    )

    result = pool.apply_async(abs, (-1,))

    mapped = pool.map_async(abs, range(10_000_000), chunksize=1)
    iterator = pool.imap(abs, range(32))
    assert not result.ready()
    wait_for_condition(lambda: _state_count(pool, _ActorSlotState.STARTING) == 1)
    pool.close()
    pool.terminate()
    pool.join()
    for get in (result.get, mapped.get, iterator.next):
        with pytest.raises(ray.exceptions.RayError):
            get(timeout=5)


def test_concurrent_close_terminate_and_submit(shutdown_only):
    ray.init(num_cpus=1)

    pool = Pool(max_size=1, maxtasksperchild=1)
    signal = SignalActor.remote()
    blocked = pool.apply_async(wait_for_signal, (signal,))
    wait_for_condition(lambda: pool._actor_set.scheduler.inflight == 1)
    second = pool.apply_async(abs, (-2,))
    barrier = threading.Barrier(8)

    def race(i):
        barrier.wait(timeout=5)
        if i == 0:
            pool.close()
        elif i == 1:
            pool.terminate()
        else:
            try:
                return pool.apply_async(abs, (-i,))
            except ValueError:
                return None

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(race, range(8)))
    pool.join()
    for result in [blocked, second, *results]:
        if result is not None:
            with pytest.raises(ray.exceptions.RayError):
                result.get(timeout=5)


def test_pool_recycles_actor_after_maxtasksperchild(shutdown_only):
    ray.init(num_cpus=1)
    pool = Pool(max_size=1, maxtasksperchild=2)

    actor_ids = [pool.apply(_current_actor_id) for _ in range(4)]

    assert actor_ids[0] == actor_ids[1]
    assert actor_ids[2] == actor_ids[3]
    assert actor_ids[0] != actor_ids[2]
    pool.close()
    pool.join()


def test_pool_recovers_capacity_after_actor_death(shutdown_only):
    ray.init(num_cpus=1)
    pool = Pool(max_size=1)

    with pytest.raises(ray.exceptions.RayError):
        pool.apply(os._exit, (1,))
    wait_for_condition(lambda: _state_count(pool, _ActorSlotState.EMPTY) == 1)
    assert pool.apply(abs, (-1,)) == 1

    pool.close()
    pool.join()


def test_no_replay_after_death(tmp_path, shutdown_only):
    ray.init(num_cpus=1)
    path = str(tmp_path / "side-effects")

    def crash(x):
        with open(path, "a") as f:
            f.write(str(x))
        if x == 0:
            os._exit(1)
        return x

    with Pool(max_size=1) as pool:
        result = pool.map_async(crash, range(4), chunksize=1)
        with pytest.raises(ray.exceptions.ActorDiedError):
            result.get(timeout=20)
        assert (tmp_path / "side-effects").read_text() == "0123"
        assert pool.apply(abs, (-1,)) == 1
    pool.join()


def test_pool_preserves_exceptions_returned_as_values(shutdown_only):
    ray.init(num_cpus=1)
    pool = Pool(max_size=1)

    for returned_exception in (
        ValueError("returned as data"),
        PoolTaskError(ValueError("wrapper returned as data")),
    ):

        def return_exception(value=returned_exception):
            return value

        result = pool.apply_async(return_exception)
        value = result.get(timeout=10)
        assert type(value) is type(returned_exception)
        assert result.successful()

    pool.close()
    pool.join()


@pytest.mark.parametrize("options", [{}, {"max_concurrency": 2}])
def test_default_pool_uses_shared_scheduler(shutdown_only, options):
    ray.init(num_cpus=1)
    pool = Pool(processes=1, ray_remote_args=options)
    assert isinstance(pool._actor_set, _ActorSlotSet)
    assert pool.apply(abs, (-1,)) == 1

    pool.close()
    pool.join()


def test_joblib_forwards_backend_pool_arguments(shutdown_only):
    ray.init(num_cpus=2)
    key = "RAY_JOBLIB_INITIALIZER_TEST"
    backend = RayBackend(
        initializer=_set_environment_variable,
        initargs=(key, "from-backend"),
    )

    assert backend.configure(n_jobs=2) == 2
    assert backend._pool.apply(os.getenv, (key,)) == "from-backend"
    backend.terminate()


@pytest.mark.parametrize("n_jobs, expected_max", [(-1, 4), (2, 2)])
@pytest.mark.parametrize("entry", ["backend", "configure", "parallel"])
def test_joblib_capacity_argument_entry_points(
    monkeypatch, n_jobs, expected_max, entry
):
    from ray.util.joblib import ray_backend

    if (
        entry == "parallel"
        and "backend_kwargs" not in inspect.signature(joblib.Parallel).parameters
    ):
        pytest.skip("Parallel backend kwargs require Joblib 1.5+")

    class PoolRequested(Exception):
        pass

    calls = []

    def capture_pool(*args, **kwargs):
        calls.append(kwargs)
        raise PoolRequested

    monkeypatch.setattr(ray, "is_initialized", lambda: True)
    monkeypatch.setattr(ray, "cluster_resources", lambda: {})
    monkeypatch.setattr(ray_backend, "Pool", capture_pool)
    options = dict(min_size=0, max_size=4, idle_timeout_s=10)
    with pytest.raises(PoolRequested):
        if entry == "backend":
            RayBackend(**options).configure(n_jobs=n_jobs)
        elif entry == "configure":
            RayBackend().configure(n_jobs=n_jobs, **options)
        else:
            register_ray()
            joblib.Parallel(n_jobs=n_jobs, backend="ray", **options)(
                joblib.delayed(abs)(-1) for _ in range(2)
            )
    assert len(calls) == 1
    assert calls[0]["max_size"] == expected_max
    assert calls[0]["min_size"] == 0
    assert calls[0]["idle_timeout_s"] == 10


def test_joblib_configure_overrides_do_not_replace_backend_defaults(shutdown_only):
    ray.init(num_cpus=2)
    backend = RayBackend(min_size=1, max_size=4, idle_timeout_s=60, maxtasksperchild=2)
    overrides = dict(min_size=0, max_size=2, idle_timeout_s=10, maxtasksperchild=1)
    for options, expected in [(overrides, (0, 2, 10, 1)), ({}, (1, 4, 60, 2))]:
        try:
            assert backend.configure(n_jobs=-1, **options) == expected[1]
            assert backend.effective_n_jobs(-1) == expected[1]
            s = backend._pool._actor_set.scheduler
            assert (s.floor, s.ceiling, s.timeout, s.limit) == expected
        finally:
            backend.terminate()


@pytest.mark.parametrize("limit", [1, 2])
def test_joblib_dispatch_width(limit, shutdown_only):
    register_ray()
    with joblib.parallel_backend(
        "ray", n_jobs=8, max_size=limit, ray_remote_args={"num_cpus": 2}
    ):
        with joblib.Parallel(n_jobs=8, batch_size=1) as parallel:
            assert ray.cluster_resources()["CPU"] == 8
            assert parallel._effective_n_jobs() == 2
            assert parallel._backend._pool._pool_size == limit
            gate = SignalActor.remote()
            consumed = []

            def work():
                ray.get(gate.wait.remote())
                return _current_actor_id()

            def inputs():
                for i in range(16):
                    consumed.append(i)
                    yield joblib.delayed(work)()

            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(parallel, inputs())
                try:
                    wait_for_condition(
                        lambda: len(consumed) >= 4
                        and ray.get(gate.cur_num_waiters.remote()) == limit
                    )
                    assert consumed == list(range(4))
                finally:
                    ray.get(gate.send.remote())
                ids = future.result(timeout=20)
                assert all(ids) and len(set(ids)) == limit


def test_joblib_respects_capacity_and_maxtasksperchild(shutdown_only):
    ray.init(num_cpus=2)
    register_ray()

    backend = RayBackend(
        min_size=0,
        max_size=1,
        idle_timeout_s=60,
        maxtasksperchild=2,
        ray_remote_args={"num_cpus": 1},
    )
    assert backend.configure(n_jobs=2) == 2
    assert backend._pool._actor_set.scheduler.ceiling == 1
    backend.terminate()

    with joblib.parallel_backend(
        "ray",
        n_jobs=8,
        min_size=0,
        max_size=1,
        idle_timeout_s=60,
        maxtasksperchild=2,
        ray_remote_args={"num_cpus": 1},
    ):
        actor_ids = joblib.Parallel(batch_size=1, pre_dispatch=1)(
            joblib.delayed(_current_actor_id)() for _ in range(4)
        )

    assert actor_ids[0] == actor_ids[1]
    assert actor_ids[2] == actor_ids[3]
    assert actor_ids[0] != actor_ids[2]


def test_joblib_cache_uses_identity(shutdown_only):
    ray.init(num_cpus=1)
    ints, floats = (1,) * 16, (1.0,) * 16
    assert ints == floats
    with Pool(1) as pool:
        batch = joblib.parallel.BatchedCalls(
            [(repr, (x,), {}) for x in (ints, floats, ints)], ("threading", 1)
        )
        assert pool.apply(batch) == [repr(ints), repr(floats), repr(ints)]
        assert len(pool._registry) == 2


def test_managed_joblib_reads_updated_arguments(shutdown_only):
    ray.init(num_cpus=2)
    register_ray()
    values = list(range(100))
    with joblib.parallel_backend("ray", n_jobs=2, max_size=2):
        with joblib.Parallel(batch_size=1) as parallel:
            for increment in (0, 1000):
                values[0] += increment
                assert (
                    parallel(joblib.delayed(sum)(values) for _ in range(2))
                    == [sum(values)] * 2
                )


def test_joblib_backend_can_be_reused_after_task_failure(shutdown_only):
    ray.init(num_cpus=2)
    register_ray()

    def maybe_fail(value):
        if value == 2:
            raise ValueError("expected failure")
        return value

    with joblib.parallel_backend("ray", n_jobs=2, min_size=0, max_size=2):
        parallel = joblib.Parallel(pre_dispatch=2)
        with pytest.raises(ValueError, match="expected failure"):
            parallel(joblib.delayed(maybe_fail)(value) for value in range(4))

        values = parallel(joblib.delayed(abs)(value) for value in range(-4, 0))

    assert values == [4, 3, 2, 1]


def test_joblib_pool_argument_filter():
    with pytest.raises(ValueError, match="min_size"):
        RayBackend(min_size=2.5, max_size=1).configure(n_jobs=2)
    with pytest.raises(TypeError, match="n_jobs"):
        _configure_pool_args({"processes": 100})

    assert _configure_pool_args(
        {
            "min_size": 0,
            "idle_timeout_s": 1,
            "maxtasksperchild": 2,
            "temp_folder": "/joblib-only",
            "context": "spawn",
        }
    ) == {"min_size": 0, "idle_timeout_s": 1, "maxtasksperchild": 2}

    with pytest.raises(TypeError, match="unexpected Pool argument: max_sze"):
        _configure_pool_args({"max_sze": 2})


@pytest.mark.parametrize(
    "ray_start_cluster", [dict(num_nodes=1, num_cpus=0)], indirect=True
)
def test_zero_cpu_head_creates_pending_pool_demand(ray_start_cluster):
    pool = Pool(max_size=1, ray_remote_args={"num_cpus": 1})
    result = pool.apply_async(str, ("scaled",))
    assert not result.ready()

    ray_start_cluster.add_node(num_cpus=1)
    assert result.get(timeout=20) == "scaled"
    pool.close()
    pool.join()


@pytest.mark.skipif(
    "backend_kwargs" not in inspect.signature(joblib.Parallel).parameters,
    reason="Parallel backend kwargs require Joblib 1.5+",
)
@pytest.mark.parametrize(
    "ray_start_cluster", [dict(num_nodes=1, num_cpus=0)], indirect=True
)
def test_managed_joblib_scales_from_zero_and_reuses_capacity(ray_start_cluster):
    register_ray()
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
        with joblib.Parallel(
            n_jobs=-1,
            backend="ray",
            min_size=0,
            max_size=2,
            batch_size=1,
            ray_remote_args={"num_cpus": 1},
        ) as parallel:
            backend = parallel._backend
            assert backend.effective_n_jobs(-1) == 2
            result = executor.submit(
                parallel, [joblib.delayed(_current_actor_id)() for _ in range(4)]
            )
            wait_for_condition(
                lambda: _state_count(backend._pool, _ActorSlotState.STARTING) == 2
            )
            assert not result.done()
            ray_start_cluster.add_node(num_cpus=2)
            actor_ids = result.result(timeout=30)
            assert len(actor_ids) == 4 and all(actor_ids)
            assert parallel([joblib.delayed(abs)(-1)]) == [1]
            assert backend.effective_n_jobs(-1) == 2


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
