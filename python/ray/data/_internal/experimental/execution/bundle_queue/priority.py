from __future__ import annotations

import heapq
import itertools
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Deque,
    Dict,
    Generic,
    List,
    Optional,
    TypeVar,
)

from typing_extensions import override

from ray.data._internal.execution.bundle_queue.base import QueueWithRemoval
from ray.data._internal.execution.ranker import Comparable

if TYPE_CHECKING:
    from ray.data._internal.execution.interfaces import RefBundle


PriorityT = TypeVar("PriorityT", bound=Comparable)


@dataclass(order=True, slots=True)
class _Entry(Generic[PriorityT]):
    """One queued bundle. Ordered by ``(priority, seq)``; ``seq`` keeps equal
    priorities FIFO and makes the order total, so bundles are never compared."""

    priority: PriorityT
    seq: int
    bundle: RefBundle = field(compare=False)
    removed: bool = field(default=False, compare=False)


class PriorityBundleQueue(QueueWithRemoval, Generic[PriorityT]):
    """A queue that serves bundles in ``priority_fn`` order, smallest first,
    and FIFO among equal priorities.

    The queue knows nothing about what a priority means: ``priority_fn`` maps a
    bundle to a ``PriorityT`` when the bundle is added. When the inputs to
    ``priority_fn`` change, call ``reprioritize`` to recompute every queued
    bundle's priority.

    ``remove`` marks the entry removed and leaves it in the heap until it
    reaches the head, so removing the head (the common case: dispatch removes
    the bundle it peeked) costs O(log n).

    NOT order-preserving across priorities. NOT thread-safe.
    """

    def __init__(self, priority_fn: Callable[[RefBundle], PriorityT]):
        super().__init__()
        self._priority_fn = priority_fn
        self._heap: List[_Entry[PriorityT]] = []
        self._seq = itertools.count()
        # Live entries per bundle, in add order (a bundle may be queued twice).
        self._entries: Dict[RefBundle, Deque[_Entry[PriorityT]]] = defaultdict(deque)

    @override
    def __contains__(self, bundle: RefBundle) -> bool:
        return bundle in self._entries

    @override
    def _add_inner(self, bundle: RefBundle, **kwargs: Any) -> None:
        entry = _Entry(self._priority_fn(bundle), next(self._seq), bundle)
        heapq.heappush(self._heap, entry)
        self._entries[bundle].append(entry)

    def _head(self) -> Optional[_Entry[PriorityT]]:
        """The head entry, discarding removed entries above it."""
        while self._heap and self._heap[0].removed:
            heapq.heappop(self._heap)
        return self._heap[0] if self._heap else None

    @override
    def _get_next_inner(self) -> RefBundle:
        entry = self._head()
        if entry is None:
            raise IndexError(f"Popping from empty {self.__class__.__name__}")
        heapq.heappop(self._heap)
        self._forget(entry)
        return entry.bundle

    @override
    def _remove_inner(self, bundle: RefBundle) -> RefBundle:
        entries = self._entries.get(bundle)
        if not entries:
            raise ValueError(f"{bundle} is not in the queue")
        # Remove the first-added instance, as ``QueueWithRemoval`` specifies.
        entry = entries[0]
        entry.removed = True
        self._forget(entry)
        return entry.bundle

    def _forget(self, entry: _Entry[PriorityT]) -> None:
        entries = self._entries[entry.bundle]
        entries.remove(entry)
        if not entries:
            del self._entries[entry.bundle]

    def reprioritize(self) -> None:
        """Recompute every queued bundle's priority and restore heap order.
        O(n); ``seq`` is kept, so bundles of equal priority stay FIFO."""
        live = [entry for entry in self._heap if not entry.removed]
        for entry in live:
            entry.priority = self._priority_fn(entry.bundle)
        heapq.heapify(live)
        self._heap = live

    @override
    def peek_next(self) -> Optional[RefBundle]:
        entry = self._head()
        return entry.bundle if entry is not None else None

    @override
    def has_next(self) -> bool:
        return self._num_bundles > 0

    @override
    def clear(self):
        self._reset_metrics()
        self._heap.clear()
        self._entries.clear()

    @override
    def finalize(self, **kwargs: Any):
        # Bundles are served by priority, not add order: nothing to finalize.
        return None
