import functools
import sys

import pytest

import ray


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


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
