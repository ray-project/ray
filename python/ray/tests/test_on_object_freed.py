import asyncio
import ctypes
import functools
import sys
import threading
import time
import weakref

import pytest

import ray
from ray._private.test_utils import wait_for_condition


@ray.remote
class NoHook:
    def callback_state(self):
        return (
            ray._private.worker.global_worker.core_worker.get_producer_freed_callback()
        )


@ray.remote
class SyncHook:
    def __on_object_freed__(self, object_id):
        pass

    def callback_state(self):
        return (
            ray._private.worker.global_worker.core_worker.get_producer_freed_callback()
        )


@ray.remote
class AsyncHook:
    async def __on_object_freed__(self, object_id):
        pass

    def callback_state(self):
        return (
            ray._private.worker.global_worker.core_worker.get_producer_freed_callback()
        )


@ray.remote(concurrency_groups={"freed": 1})
class GroupHook:
    @ray.method(concurrency_group="freed")
    def __on_object_freed__(self, object_id):
        pass

    def callback_state(self):
        return (
            ray._private.worker.global_worker.core_worker.get_producer_freed_callback()
        )


@ray.remote(concurrency_groups={"freed": 1})
class GroupClassHook:
    @classmethod
    @ray.method(concurrency_group="freed")
    def __on_object_freed__(cls, object_id):
        pass

    def callback_state(self):
        return (
            ray._private.worker.global_worker.core_worker.get_producer_freed_callback()
        )


@ray.remote(concurrency_groups={"freed": 1})
class GroupStaticHook:
    @staticmethod
    @ray.method(concurrency_group="freed")
    def __on_object_freed__(object_id):
        pass

    def callback_state(self):
        return (
            ray._private.worker.global_worker.core_worker.get_producer_freed_callback()
        )


def _passthrough(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        return fn(*args, **kwargs)

    return wrapper


# Ray doesn't see a `@ray.method` group set above a `functools.wraps` wrapper, for any
# actor method, so the driver never checks that "undeclared" is declared.
@ray.remote
class UndeclaredGroupHook:
    @ray.method(concurrency_group="undeclared")
    @_passthrough
    def __on_object_freed__(self, object_id):
        pass

    def callback_state(self):
        return (
            ray._private.worker.global_worker.core_worker.get_producer_freed_callback()
        )


class HookBase:
    def __on_object_freed__(self, object_id):
        pass


@ray.remote
class InheritedHook(HookBase):
    def callback_state(self):
        return (
            ray._private.worker.global_worker.core_worker.get_producer_freed_callback()
        )


@pytest.mark.parametrize(
    "actor_cls, expected",
    [
        (NoHook, (False, "")),
        (SyncHook, (True, "")),
        (AsyncHook, (True, "")),
        (GroupHook, (True, "freed")),
        (GroupClassHook, (True, "freed")),
        (GroupStaticHook, (True, "freed")),
        (UndeclaredGroupHook, (True, "")),
        (InheritedHook, (True, "")),
    ],
)
def test_hook_detected_at_actor_creation(ray_start_regular_shared, actor_cls, expected):
    actor = actor_cls.remote()
    assert ray.get(actor.callback_state.remote()) == expected


def test_driver_has_no_hook(ray_start_regular_shared):
    core_worker = ray._private.worker.global_worker.core_worker
    assert core_worker.get_producer_freed_callback() == (False, "")


def test_hook_not_callable_through_handle(ray_start_regular_shared):
    actor = SyncHook.remote()
    with pytest.raises(AttributeError, match="is called by Ray"):
        actor.__on_object_freed__.remote("00")
    assert ray.get(actor.callback_state.remote()) == (True, "")


@ray.remote
class SyncRecorder:
    def __init__(self):
        self.freed = []

    def __on_object_freed__(self, object_id):
        self.freed.append(object_id)

    def schedule_and_wait(self, object_id_hex, timeout_s):
        """Schedule the hook, then wait for it from this method."""
        ray._private.worker.global_worker.core_worker._schedule_on_object_freed_hook_for_testing(
            object_id_hex
        )
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if object_id_hex in self.freed:
                return True
            time.sleep(0.01)
        return False

    def get_freed(self):
        return self.freed


@ray.remote(concurrency_groups={"freed": 1})
class GroupRecorder:
    def __init__(self):
        self.freed = []

    @ray.method(concurrency_group="freed")
    def __on_object_freed__(self, object_id):
        self.freed.append(object_id)

    def schedule_and_wait(self, object_id_hex, timeout_s):
        ray._private.worker.global_worker.core_worker._schedule_on_object_freed_hook_for_testing(
            object_id_hex
        )
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if object_id_hex in self.freed:
                return True
            time.sleep(0.01)
        return False


@ray.remote(max_concurrency=2)
class PoolRecorder:
    def __init__(self):
        self.freed = []

    def __on_object_freed__(self, object_id):
        self.freed.append(object_id)

    def schedule_and_wait(self, object_id_hex, timeout_s):
        core_worker = ray._private.worker.global_worker.core_worker
        core_worker._schedule_on_object_freed_hook_for_testing(object_id_hex)
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if object_id_hex in self.freed:
                return True
            time.sleep(0.01)
        return False


@ray.remote(concurrency_groups={"other": 1})
class DefaultGroupRecorder:
    def __init__(self):
        self.freed = []

    def __on_object_freed__(self, object_id):
        self.freed.append(object_id)

    def _schedule_and_wait(self, object_id_hex, timeout_s):
        core_worker = ray._private.worker.global_worker.core_worker
        core_worker._schedule_on_object_freed_hook_for_testing(object_id_hex)
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if object_id_hex in self.freed:
                return True
            time.sleep(0.01)
        return False

    def schedule_and_wait(self, object_id_hex, timeout_s):
        return self._schedule_and_wait(object_id_hex, timeout_s)

    @ray.method(concurrency_group="other")
    def schedule_and_wait_in_other_group(self, object_id_hex, timeout_s):
        return self._schedule_and_wait(object_id_hex, timeout_s)

    def get_freed(self):
        return self.freed


@ray.remote(concurrency_groups={"other": 1})
class AsyncDefaultGroupRecorder:
    def __init__(self):
        self.freed = []

    async def __on_object_freed__(self, object_id):
        self.freed.append((object_id, threading.get_ident()))

    async def schedule(self, object_id_hex):
        core_worker = ray._private.worker.global_worker.core_worker
        core_worker._schedule_on_object_freed_hook_for_testing(object_id_hex)

    async def default_group_thread(self):
        return threading.get_ident()

    @ray.method(concurrency_group="other")
    async def other_group_thread(self):
        return threading.get_ident()

    async def get_freed(self):
        return self.freed


@ray.remote
class AsyncRecorder:
    def __init__(self):
        self.freed = []

    async def __on_object_freed__(self, object_id):
        await asyncio.sleep(0)
        self.freed.append((object_id, threading.get_ident()))

    async def schedule_and_wait(self, object_id_hex, timeout_s):
        ray._private.worker.global_worker.core_worker._schedule_on_object_freed_hook_for_testing(
            object_id_hex
        )
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if any(object_id == object_id_hex for object_id, _ in self.freed):
                return True
            await asyncio.sleep(0.01)
        return False

    async def loop_thread(self):
        return threading.get_ident()

    async def get_freed(self):
        return self.freed


@ray.remote(concurrency_groups={"freed": 1})
class AsyncGroupRecorder:
    def __init__(self):
        self.freed = []

    @ray.method(concurrency_group="freed")
    async def __on_object_freed__(self, object_id):
        self.freed.append((object_id, threading.get_ident()))

    async def schedule_and_wait(self, object_id_hex, timeout_s):
        core_worker = ray._private.worker.global_worker.core_worker
        core_worker._schedule_on_object_freed_hook_for_testing(object_id_hex)
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if any(object_id == object_id_hex for object_id, _ in self.freed):
                return True
            await asyncio.sleep(0.01)
        return False

    async def loop_thread(self):
        return threading.get_ident()

    async def get_freed(self):
        return self.freed


@ray.remote
class AsyncActorWithSyncHook:
    def __init__(self):
        self.freed = []

    def __on_object_freed__(self, object_id):
        # A sync hook on an asyncio actor runs on the event loop, like a sync method.
        asyncio.get_running_loop()
        self.freed.append((object_id, threading.get_ident()))

    async def schedule(self, object_id_hex):
        ray._private.worker.global_worker.core_worker._schedule_on_object_freed_hook_for_testing(
            object_id_hex
        )

    async def loop_thread(self):
        return threading.get_ident()

    async def get_freed(self):
        return self.freed


@ray.remote
class RaisingHook:
    def __init__(self):
        self.freed = []

    def __on_object_freed__(self, object_id):
        self.freed.append(object_id)
        raise ValueError("hook failed")

    def schedule(self, object_id_hex):
        ray._private.worker.global_worker.core_worker._schedule_on_object_freed_hook_for_testing(
            object_id_hex
        )

    def get_freed(self):
        return self.freed


def random_object_id():
    return ray.ObjectRef.from_random().hex()


def test_hook_runs_after_the_sync_actors_current_method(ray_start_regular_shared):
    # Without a group, the hook runs on the thread that runs the actor's methods, so it
    # waits for the method that scheduled it.
    actor = SyncRecorder.remote()
    object_id = random_object_id()
    assert not ray.get(actor.schedule_and_wait.remote(object_id, 1))
    wait_for_condition(lambda: ray.get(actor.get_freed.remote()) == [object_id])


def test_hook_runs_in_its_concurrency_group(ray_start_regular_shared):
    # In its own group, the hook runs while a default group method is still running.
    actor = GroupRecorder.remote()
    assert ray.get(actor.schedule_and_wait.remote(random_object_id(), 30))


def test_hook_runs_in_the_default_thread_pool(ray_start_regular_shared):
    # With max_concurrency=2, a second thread of the default pool runs the hook while
    # the method that scheduled it is still running.
    actor = PoolRecorder.remote()
    assert ray.get(actor.schedule_and_wait.remote(random_object_id(), 30))


def test_ungrouped_hook_runs_in_the_default_group(ray_start_regular_shared):
    actor = DefaultGroupRecorder.remote()
    # A method in another group doesn't hold up the hook.
    assert ray.get(
        actor.schedule_and_wait_in_other_group.remote(random_object_id(), 30)
    )
    # The default group has one thread, so the hook waits for the default group method
    # that scheduled it.
    object_id = random_object_id()
    assert not ray.get(actor.schedule_and_wait.remote(object_id, 1))
    wait_for_condition(lambda: object_id in ray.get(actor.get_freed.remote()))


def test_ungrouped_async_hook_runs_on_the_default_event_loop(ray_start_regular_shared):
    actor = AsyncDefaultGroupRecorder.remote()
    object_id = random_object_id()
    ray.get(actor.schedule.remote(object_id))
    wait_for_condition(lambda: len(ray.get(actor.get_freed.remote())) == 1)
    [(freed, thread)] = ray.get(actor.get_freed.remote())
    assert freed == object_id
    assert thread == ray.get(actor.default_group_thread.remote())
    assert thread != ray.get(actor.other_group_thread.remote())


def test_async_hook_runs_on_the_event_loop(ray_start_regular_shared):
    actor = AsyncRecorder.remote()
    object_id = random_object_id()
    assert ray.get(actor.schedule_and_wait.remote(object_id, 30))
    [(freed, thread)] = ray.get(actor.get_freed.remote())
    assert freed == object_id
    assert thread == ray.get(actor.loop_thread.remote())


def test_async_hook_runs_on_its_concurrency_groups_event_loop(ray_start_regular_shared):
    actor = AsyncGroupRecorder.remote()
    object_id = random_object_id()
    assert ray.get(actor.schedule_and_wait.remote(object_id, 30))
    [(freed, thread)] = ray.get(actor.get_freed.remote())
    assert freed == object_id
    # The "freed" group has its own event loop thread.
    assert thread != ray.get(actor.loop_thread.remote())


def test_sync_hook_on_async_actor_runs_on_the_event_loop(ray_start_regular_shared):
    actor = AsyncActorWithSyncHook.remote()
    object_id = random_object_id()
    ray.get(actor.schedule.remote(object_id))
    wait_for_condition(lambda: len(ray.get(actor.get_freed.remote())) == 1)
    [(freed, thread)] = ray.get(actor.get_freed.remote())
    assert freed == object_id
    assert thread == ray.get(actor.loop_thread.remote())


def test_hook_exception_keeps_the_actor_running(ray_start_regular_shared):
    actor = RaisingHook.remote()
    first, second = random_object_id(), random_object_id()
    ray.get(actor.schedule.remote(first))
    ray.get(actor.schedule.remote(second))
    wait_for_condition(lambda: ray.get(actor.get_freed.remote()) == [first, second])


def test_no_hook_runs_nothing(ray_start_regular_shared):
    @ray.remote
    class Plain:
        def schedule(self, object_id_hex):
            ray._private.worker.global_worker.core_worker._schedule_on_object_freed_hook_for_testing(
                object_id_hex
            )
            return "ok"

    actor = Plain.remote()
    assert ray.get(actor.schedule.remote(random_object_id())) == "ok"
    assert ray.get(actor.schedule.remote(random_object_id())) == "ok"


@pytest.mark.skipif(
    sys.version_info < (3, 14)
    or sys.platform == "win32"
    or not hasattr(ctypes.pythonapi, "PyUnstable_ThreadState_SetStackProtection")
    or ctypes.sizeof(ctypes.c_void_p) != 8,
    reason="Fiber stack re-anchoring only applies to 64-bit CPython >= 3.14.2.",
)
def test_async_hook_reanchors_fiber_stack_before_first_python_call(
    ray_start_regular_shared,
):
    """On an asyncio actor, the hook's fiber re-anchors stack protection before
    any Python runs on it.

    Works like test_async_actor_reanchors_fiber_stack_before_first_python_call in
    test_asyncio.py: every hook poisons the stack bounds as it exits, and the next
    hook checks them in its first Python call. The poisoned bounds sit above every
    real stack, so CPython defers every deallocation until they are re-anchored,
    and a canary dropped in that call is freed right away only if they were.

    The hook has its own concurrency group, so only hooks run on its fiber thread.
    A parked hook keeps that thread's thread state alive between hooks, as other
    in-flight work does under load; otherwise each hook gets a fresh thread state.
    """
    # The poisoned stack base must sit above every real stack pointer.
    poisoned_stack_base = 1 << 62
    # FiberState::kStackSize, the size of a real fiber stack.
    fiber_stack_size = 256 * 1024
    park_id = random_object_id()

    @ray.remote(concurrency_groups={"freed": 2})
    class Probe:
        def __init__(self):
            api = ctypes.pythonapi
            api.PyThreadState_Get.restype = ctypes.c_void_p
            set_stack_protection = api.PyUnstable_ThreadState_SetStackProtection
            set_stack_protection.argtypes = [
                ctypes.c_void_p,
                ctypes.c_void_p,
                ctypes.c_size_t,
            ]
            set_stack_protection.restype = ctypes.c_int

            class Canary:
                pass

            def canary_freed_immediately():
                freed = []
                canary = Canary()
                ref = weakref.ref(canary, lambda _: freed.append(True))  # noqa: F841
                del canary
                return bool(freed)

            self.freed = []
            self.parked = False
            self._release = None
            self._poisoned = False
            self._freed_on_entry = []
            real_run_hook = ray._raylet.run_on_object_freed_hook

            # Stands in for run_on_object_freed_hook, the first Python call that
            # on_object_freed_callback makes on the hook's fiber.
            def probing_run_hook(object_id_hex):
                if self._poisoned:
                    self._freed_on_entry.append(canary_freed_immediately())
                try:
                    real_run_hook(object_id_hex)
                finally:
                    assert (
                        set_stack_protection(
                            api.PyThreadState_Get(),
                            poisoned_stack_base,
                            fiber_stack_size,
                        )
                        == 0
                    )
                    self._poisoned = True

            ray._raylet.run_on_object_freed_hook = probing_run_hook

        @ray.method(concurrency_group="freed")
        async def __on_object_freed__(self, object_id):
            if object_id == park_id:
                self._release = asyncio.Event()
                self.parked = True
                await self._release.wait()
            self.freed.append(object_id)

        @ray.method(concurrency_group="freed")
        async def release(self):
            self._release.set()

        async def schedule(self, object_id_hex):
            core_worker = ray._private.worker.global_worker.core_worker
            core_worker._schedule_on_object_freed_hook_for_testing(object_id_hex)

        async def is_parked(self):
            return self.parked

        async def get_freed(self):
            return self.freed

        async def freed_on_entry(self):
            return self._freed_on_entry

    probe = Probe.remote()
    ray.get(probe.schedule.remote(park_id))
    wait_for_condition(lambda: ray.get(probe.is_parked.remote()))
    # Run one hook at a time so that each starts on the bounds the previous one
    # left behind, with no other fiber re-anchoring in between.
    for _ in range(5):
        object_id = random_object_id()
        ray.get(probe.schedule.remote(object_id))
        wait_for_condition(lambda: object_id in ray.get(probe.get_freed.remote()))

    freed_on_entry = ray.get(probe.freed_on_entry.remote())
    ray.get(probe.release.remote())
    wait_for_condition(lambda: park_id in ray.get(probe.get_freed.remote()))
    ray.kill(probe)
    assert freed_on_entry and all(freed_on_entry), (
        f"Deallocation was deferred on entry to the hook {freed_on_entry}: the "
        "first Python call ran before the fiber stack was re-anchored"
    )


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
