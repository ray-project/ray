import pickle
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
    Sequence,
    Tuple,
    Union,
)

import ray
from ray.data.block import Block, BlockAccessor, CallableClass
from ray.data.context import DataContext
from ray.exceptions import ObjectLostError, RayActorError, RayTaskError
from ray.experimental.locations import get_local_object_locations

if TYPE_CHECKING:
    from ray._raylet import StreamingGeneratorStats
    from ray.data._internal.execution.interfaces import BlockEntry, RefBundle
    from ray.data.block import BlockMetadataWithSchema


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


def alive_input_indices(
    input_blocks: Sequence["BlockEntry"], error: Exception
) -> List[int]:
    """Indices of the input blocks of a task that failed with ``error`` that
    are still alive. Empty unless the error says which inputs are bad: the
    task's own actor died (none), or an input was lost (that one).

    A location lookup is a snapshot: a block can still be lost after it.

    Args:
        input_blocks: The failed task's input blocks.
        error: The task's error: an ``ObjectLostError`` or ``RayActorError``,
            as lineage reconstruction gets them.

    Returns:
        The indices into ``input_blocks``, in order.
    """
    # Reading an input that holds a producer's death raises the error wrapped
    # in ``RayTaskError``, which doesn't say which input it was. Only the
    # task's own actor's death is raised bare.
    own_actor_died = isinstance(error, RayActorError) and not isinstance(
        error, RayTaskError
    )
    lost = next(
        (
            candidate
            for candidate in (error, getattr(error, "cause", None))
            if isinstance(candidate, ObjectLostError)
        ),
        None,
    )
    if not own_actor_died and lost is None:
        return []
    lost_object_id = lost.object_ref_hex if lost is not None else None
    # A block is alive only if its primary copy is: once that is gone the
    # owner marks the object failed, even if a secondary copy survives. The
    # driver owns every block, so the lookup is local.
    # ``Any``: block refs are typed ``ray.types.ObjectRef``, which the lookup
    # doesn't accept and which declares no ``hex``.
    refs: List[Any] = [entry.ref for entry in input_blocks]
    locations: Dict[Any, Dict[str, Any]] = get_local_object_locations(refs)
    alive = [
        index
        for index, (entry, ref) in enumerate(zip(input_blocks, refs))
        if (node_ids := (locations.get(ref) or {}).get("node_ids") or [])
        and (entry.metadata.node_id is None or entry.metadata.node_id in node_ids)
        and ref.hex() != lost_object_id
    ]
    if not own_actor_died and len(alive) == len(refs):
        # The lookup doesn't show which input is lost.
        return []
    return alive
