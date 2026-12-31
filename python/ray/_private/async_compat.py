"""This file should only be imported from Python 3.
It will raise SyntaxError when importing from Python 2.
"""
import asyncio
import contextlib
import inspect
import threading
from functools import lru_cache

from ray._private.ray_constants import env_bool

try:
    import uvloop
except ImportError:
    uvloop = None


def get_new_event_loop():
    """Construct a new event loop. Ray will use uvloop if it exists and is enabled"""
    if uvloop and env_bool("RAY_USE_UVLOOP", True):
        return uvloop.new_event_loop()
    else:
        return asyncio.new_event_loop()


class EventLoopThread(threading.Thread):
    """Runs an async actor's event loop until `stop` is called.

    anyio keeps its threads for reuse until the loop's main task ends. Without a main
    task, they stop when the task that started them ends. Don't use a main task for all
    actors: a method that waits for every other task on the loop would never return.
    """

    def __init__(self, name: str, has_main_task: bool):
        super().__init__(name=name)
        self.event_loop = get_new_event_loop()
        self._has_main_task = has_main_task
        self._stop_event = asyncio.Event()

    def run(self) -> None:
        if not self._has_main_task:
            self.event_loop.run_forever()
            return

        while not self.event_loop.is_closed():
            # An actor method can cancel every task on the loop, stop the loop, or call
            # `sys.exit()`. Keep running until `stop` is called.
            with contextlib.suppress(
                asyncio.CancelledError, KeyboardInterrupt, RuntimeError, SystemExit
            ):
                self.event_loop.run_until_complete(self._stop_event.wait())
                return

    def stop(self) -> None:
        """Stop the event loop. Can be called from any thread."""
        # End the main task, so that anyio stops its threads. Otherwise, the process
        # can't exit.
        stop = self._stop_event.set if self._has_main_task else self.event_loop.stop
        self.event_loop.call_soon_threadsafe(stop)


def try_install_uvloop():
    """Installs uvloop as event-loop implementation for asyncio (if available and enabled)"""
    if uvloop and env_bool("RAY_USE_UVLOOP", True):
        uvloop.install()
    else:
        pass


def is_async_func(func) -> bool:
    """Return True if the function is an async or async generator method."""
    return inspect.iscoroutinefunction(func) or inspect.isasyncgenfunction(func)


@lru_cache(maxsize=2**10)
def has_async_methods(cls: object) -> bool:
    """Return True if the class has any async methods."""
    return len(inspect.getmembers(cls, predicate=is_async_func)) > 0


@lru_cache(maxsize=2**10)
def sync_to_async(func):
    """Wrap a blocking function in an async function"""

    if is_async_func(func):
        return func

    async def wrapper(*args, **kwargs):
        return func(*args, **kwargs)

    return wrapper
