"""Reports the frees of moved blocks back to the driver's ResourceBank.

Under strict move consistency a producer's block stays charged to the producer
until Ray Core frees the producer's copy. Ray Core reports that free to the
producer actor (its ``__on_object_freed__`` hook), not to the driver, so:

1. The producer's hook sends each freed object ID to an ``ObjectFreedRecorder``
   actor on the driver's node.
2. The ResourceBank drains the recorder once per scheduling step, without
   blocking (``FreedRecordPoller``), and releases each object from its
   producer's budget.

Reports are best effort: Ray Core drops a hook call when the producer is gone,
and a free can't be reported until the hook runs. The ResourceBank's own
accounting still releases every input when its consumer's task completes, so a
missed report only keeps the block charged longer.
"""

from typing import List, Optional

import ray
from ray.actor import ActorHandle
from ray.exceptions import RayActorError
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

# The hook runs in a concurrency group of its own, so it isn't queued behind
# the actor's running ``submit`` (a sync actor runs one task at a time by
# default).
OBJECT_FREED_CONCURRENCY_GROUP = "_ray_data_object_freed"


@ray.remote(num_cpus=0, max_restarts=0)
class ObjectFreedRecorder:
    """Collects freed object IDs from producer actors until the driver drains
    them."""

    def __init__(self):
        self._freed: List[str] = []

    def record(self, object_id_hex: str) -> None:
        self._freed.append(object_id_hex)

    def drain(self) -> List[str]:
        freed, self._freed = self._freed, []
        return freed


def start_object_freed_recorder() -> ActorHandle:
    """Start a recorder on the driver's node, which lives as long as the
    driver."""
    return ObjectFreedRecorder.options(  # pyrefly: ignore[missing-attribute]
        scheduling_strategy=NodeAffinitySchedulingStrategy(
            node_id=ray.get_runtime_context().get_node_id(), soft=False
        ),
    ).remote()


class FreedRecordPoller:
    """Drains a recorder without blocking: keeps one ``drain`` call in flight
    and returns its result only once it is ready."""

    def __init__(self, recorder: ActorHandle):
        self._recorder = recorder
        self._in_flight: Optional[ray.ObjectRef] = recorder.drain.remote()

    def poll(self) -> List[str]:
        """The object IDs recorded since the last drain that came back, or
        nothing while a drain is still in flight."""
        if self._in_flight is None or not ray.is_initialized():
            # ``ray.wait`` would start a new local cluster after a shutdown.
            return []
        ready, _ = ray.wait([self._in_flight], timeout=0)
        if not ready:
            return []
        try:
            freed = ray.get(ready[0])
        except RayActorError:
            # The recorder died; the bank falls back to its own accounting.
            self._in_flight = None
            return []
        self._in_flight = self._recorder.drain.remote()
        return freed


def with_object_freed_hook(map_worker_cls: type, recorder: ActorHandle) -> type:
    """A subclass of ``map_worker_cls`` whose actors report each object they
    created to ``recorder`` when Ray Core frees it.

    Its actors must be created with ``OBJECT_FREED_CONCURRENCY_GROUP`` in their
    ``concurrency_groups``.
    """

    @ray.method(concurrency_group=OBJECT_FREED_CONCURRENCY_GROUP)
    def __on_object_freed__(self, object_id_hex: str) -> None:
        # Fire and forget: the hook must not block or raise.
        recorder.record.remote(object_id_hex)

    return type(
        map_worker_cls.__name__,
        (map_worker_cls,),
        {"__on_object_freed__": __on_object_freed__},
    )
