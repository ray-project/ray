import enum
import logging
import pickle
import queue
import threading
from concurrent.futures import ThreadPoolExecutor
from threading import Lock
from types import GeneratorType
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Generator,
    List,
    Optional,
    Tuple,
    Union,
)

import ray
from ray.data.block import Block, BlockAccessor, CallableClass
from ray.data.context import DataContext

if TYPE_CHECKING:
    from ray._raylet import StreamingGeneratorStats
    from ray.data._internal.execution.interfaces import RefBundle
    from ray.data.block import BlockMetadataWithSchema

logger = logging.getLogger(__name__)


def merge_label_selector(
    ray_remote_args: Dict[str, Any],
    ctx_label_selector: Optional[Dict[str, str]],
) -> Dict[str, Any]:
    """Merge a DataContext-level label_selector into ``ray_remote_args``.

    Operator-level keys (already in ``ray_remote_args["label_selector"]``) win on
    conflict so existing node-pin selectors are preserved. Returns a new dict;
    the input is not mutated. If ``ctx_label_selector`` is falsy, returns the
    input unchanged.
    """
    if not ctx_label_selector:
        return ray_remote_args
    op_selector = ray_remote_args.get("label_selector") or {}
    merged = {**ctx_label_selector, **op_selector}
    out = dict(ray_remote_args)
    out["label_selector"] = merged
    return out


class TaskLabelConstraint:
    """Keep a label constraint only while it covers every task submission."""

    def __init__(self, args: Dict[str, Any], ctx: DataContext):
        merged = merge_label_selector(args, ctx.execution_options.label_selector)
        selector = merged.get("label_selector")
        self.selector: Optional[Dict[str, str]] = (
            dict(selector) if selector and not args.get("fallback_strategy") else None
        )

    def observe(self, options: Dict[str, Any]) -> None:
        # Never narrow coverage again, even if a later task restores the selector.
        if self.selector is not None and (
            options.get("fallback_strategy")
            or options.get("label_selector") != self.selector
            or options.get("scheduling_strategy") not in (None, "DEFAULT", "SPREAD")
        ):
            self.selector = None


def make_ref_bundles(simple_data: List[List[Any]]) -> List["RefBundle"]:
    """Create ref bundles from a list of block data.

    One bundle is created for each input block.
    """
    import pandas as pd
    import pyarrow as pa

    from ray.data._internal.execution.interfaces import BlockEntry, RefBundle

    output = []
    for block in simple_data:
        block = pd.DataFrame({"id": block})
        output.append(
            RefBundle(
                [
                    BlockEntry(
                        ray.put(block),
                        BlockAccessor.for_block(block).get_metadata(),
                    )
                ],
                owns_blocks=True,
                schema=pa.lib.Schema.from_pandas(block, preserve_index=False),
            )
        )
    return output


memory_units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"]


def memory_string(num_bytes: float) -> str:
    """Return a human-readable memory string for the given amount of bytes."""
    k = 0
    while num_bytes >= 1024 and k < len(memory_units) - 1:
        num_bytes /= 1024
        k += 1
    return f"{num_bytes:.1f}{memory_units[k]}"


def locality_string(locality_hits: int, locality_misses) -> str:
    """Return a human-readable string for object locality stats."""
    if not locality_misses:
        return "[all objects local]"
    return f"[{locality_hits}/{locality_hits + locality_misses} objects local]"


# One item of a map task's streaming-generator output: a block, its pickled
# metadata, or both grouped into one yield (core actor backpressure).
_BlockStreamItem = Union[Block, bytes, Tuple[Block, bytes]]


def yield_block_with_stats(
    block: Block,
    build_metadata: "Callable[[Optional[float]], BlockMetadataWithSchema]",
) -> Generator[_BlockStreamItem, "StreamingGeneratorStats", None]:
    """Yield a block then its pickled metadata, per the streaming-gen protocol.

    Args:
        block: The block to emit.
        build_metadata: Given the block serialization time in seconds (or ``None``
            if Ray didn't report it), returns the block's metadata to pickle.

    Yields:
        _BlockStreamItem: The block, followed by its pickled
        ``BlockMetadataWithSchema``; or a single grouped tuple of both when
        core actor backpressure is enabled.
    """
    if DataContext.get_current()._use_grouped_streaming_generator_yields:
        # MapWorker.submit sets ``@ray.method(_num_objects_per_yield=2)`` so the
        # actor-wide backpressure budget reserves block + metadata atomically.
        # Block serialization time isn't available before the grouped yield, so
        # metrics use 0.0 for ``block_ser_time_s`` in this mode.
        yield (
            block,
            pickle.dumps(build_metadata(0.0)),
        )
        return

    gen_stats: "StreamingGeneratorStats" = yield block
    block_ser_time_s = gen_stats.object_creation_dur_s if gen_stats else None
    yield pickle.dumps(build_metadata(block_ser_time_s))


def make_callable_class_single_threaded(callable_cls: CallableClass) -> CallableClass:
    """Returns a thread-safe CallableClass with the same logic as the provided
    `callable_cls`.

    This function allows the usage of concurrent actors by safeguarding user logic
    behind a separate thread.

    This allows batch slicing and formatting to occur concurrently, to overlap with the
    user provided UDF.
    """

    class _SingleThreadedWrapper(callable_cls):
        def __init__(self, *args, **kwargs):
            self.thread_pool_executor = ThreadPoolExecutor(max_workers=1)
            self._udf_lock = Lock()
            super().__init__(*args, **kwargs)

        def __repr__(self):
            return super().__repr__()

        def __call__(self, *args, **kwargs):
            # ThreadPoolExecutor will reuse the same thread for every submit call.
            future = self.thread_pool_executor.submit(super().__call__, *args, **kwargs)
            result = future.result()
            if not isinstance(result, GeneratorType):
                return result

            def iterate():
                # Keep the lock across yields, but wait for it outside the executor.
                with self._udf_lock:
                    try:
                        while True:
                            try:
                                item = self.thread_pool_executor.submit(
                                    next, result
                                ).result()
                            except StopIteration:
                                return
                            yield item
                            del item
                    finally:
                        self.thread_pool_executor.submit(result.close).result()

            return iterate()

    return _SingleThreadedWrapper


class _Stop(enum.Enum):
    """Queued in place of a call to make a ``FireAndForgetRunner`` thread return."""

    STOP = enum.auto()


class FireAndForgetRunner:
    """Runs calls on a background daemon thread, one at a time in order,
    so the caller doesn't wait for them.

    The thread starts on the first ``submit`` and stops on ``shutdown``, which
    the owner must call. ``shutdown`` is final: the thread runs the calls already
    queued and stops, and a later ``submit`` drops its call.

    NOTE:
        - Head-of-line blocking can be an issue, however, it is made simple for now.
        - Any functions that don't release the GIL don't benefit from the background thread.
        - Never capture an ``ObjectRef`` or ``RefBundle``: that would delay freeing the
        block.
        - A call that raises is logged and dropped.
    """

    def __init__(self, name: str) -> None:
        """Create a runner; its thread starts on the first ``submit``.

        Args:
            name: Name of the background thread.
        """
        self._name = name
        self._queue: "queue.SimpleQueue[Callable[[], None] | _Stop]" = (
            queue.SimpleQueue()
        )
        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None
        self._shut_down = False

    def submit(self, fn: Callable[[], None]) -> None:
        """Queue ``fn`` to run on the background thread.

        After ``shutdown``, drop ``fn`` instead.

        Args:
            fn: The call to run. Its return value is ignored.
        """
        with self._lock:
            if self._shut_down:
                logger.debug("%s: dropped a call submitted after shutdown.", self._name)
                return
            if self._thread is None:
                self._thread = threading.Thread(
                    target=self._run, name=self._name, daemon=True
                )
                self._thread.start()
            # Queue under the lock so a concurrent shutdown can't put the stop
            # marker ahead of this call.
            self._queue.put(fn)

    def shutdown(self, timeout: Optional[float] = None) -> None:
        """Stop the thread after it runs the calls already queued.

        Only the first call has an effect.

        Args:
            timeout: Seconds to wait for the thread to stop. ``None`` waits
                until it stops. When the wait times out, the thread keeps
                running the queued calls and stops after them.
        """
        with self._lock:
            if self._shut_down:
                return
            self._shut_down = True
            thread = self._thread
            if thread is None:
                return
            self._queue.put(_Stop.STOP)
        thread.join(timeout)
        if thread.is_alive():
            logger.warning(
                "%s: background calls didn't finish within %ss.",
                self._name,
                timeout,
            )

    def _run(self) -> None:
        while True:
            fn = self._queue.get()
            if fn is _Stop.STOP:
                return
            try:
                fn()
            except Exception:
                logger.warning(
                    "%s: a background call failed.", self._name, exc_info=True
                )
            # Drop the call and what it captures now, not when the next arrives.
            del fn
