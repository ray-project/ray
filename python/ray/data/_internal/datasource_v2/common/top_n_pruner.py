"""Drop the read units a top-N can't use, from each unit's bounds on the sort key.

A top-N keeps the ``limit`` first rows of a sort. Once units seen so far hold
``limit`` non-null keys at or past some key value, the *threshold*, a unit
whose every key sorts strictly after the threshold holds none of the result::

    descending, limit=3            min  max  rows
    unit A                          90  100     2
    unit B                          70   80     2     threshold = 70 (A + B hold 4 rows >= 70)
    unit C                          10   60     5     max 60 < 70 -> dropped
    unit D                          65   75     1     max 75 >= 70 -> kept

``TopNPruner`` takes units as a listing finds them:

- A heap of the units with the best worst-keys, just enough to hold ``limit``
  rows, gives the threshold. It only tightens, so a unit past it stays past it.
- A unit that may still be needed waits in a buffer of ``_BUFFER_UNITS`` units,
  because a later unit can tighten the threshold past it. Files listed in
  ascending key order under a descending sort do this to every unit but the
  last few.
- A full buffer first drops the units now past the threshold, then emits the
  half with the best best-keys: those are the last a tighter threshold reaches.

Design decisions:

- The comparison is strict. A unit whose best key equals the threshold may
  hold a row that ties the last row of the result.
- Nulls sort last in either direction, so only non-null rows count toward
  ``limit`` and a null never keeps a unit.
- A unit without bounds is emitted at once: it can't be dropped, and it adds no
  rows to the heap.
- The threshold of any subset of the units is valid for all of them, so each
  listing task prunes on its own.
- Emitting is final, so the result depends on arrival order only in how much it
  drops, never in which rows the top-N returns.
"""

import heapq
from functools import total_ordering
from typing import Any, Generic, List, NamedTuple, Optional, Tuple, TypeVar

from ray.data._internal.datasource_v2.interfaces.pushdown import TopNPushdown

# Units buffered per listing task. A unit is dropped only while it waits here,
# so this must exceed the units that hold ``limit`` rows plus those whose key
# ranges overlap them. 1,024 was enough for every simulated layout of 1M units
# (``limit`` up to 10,000, ranges overlapping 200 units); 4,096 leaves room for
# wider overlap at ~600 bytes a unit.
_BUFFER_UNITS = 4096

T = TypeVar("T")


class KeyBounds(NamedTuple):
    """What a read unit's metadata says about the sort key."""

    min: Any
    max: Any
    # Non-null keys known to lie in [min, max] and to be read. Zero when the
    # unit's row count isn't exact, e.g. under a filter that keeps some rows.
    num_rows: int


@total_ordering
class _Reversed:
    """Orders values backwards, so one code path serves both sort directions."""

    __slots__ = ("value",)

    def __init__(self, value: Any):
        self.value = value

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _Reversed) and self.value == other.value

    def __lt__(self, other: "_Reversed") -> bool:
        return other.value < self.value


class TopNPruner(Generic[T]):
    """Decides which read units a top-N needs, as a listing finds them.

    See the module docstring.
    """

    def __init__(self, top_n: TopNPushdown, buffer_units: int = _BUFFER_UNITS):
        self._descending = top_n.descending
        self._limit = top_n.limit
        self._buffer_units = buffer_units
        # Min-heap of (worst key, rows) of the units holding the best keys.
        self._heap: List[Tuple[Any, int]] = []
        self._heap_rows = 0
        # The worst key the result can hold; ``None`` until ``limit`` rows are seen.
        self._threshold: Optional[Any] = None
        # (best key, unit) of the units neither emitted nor dropped.
        self._buffer: List[Tuple[Any, T]] = []

    def add(self, unit: T, bounds: Optional[KeyBounds]) -> List[T]:
        """Take a unit the listing found.

        Args:
            unit: The read unit.
            bounds: Its bounds on the sort key, or ``None`` if unknown.

        Returns:
            The units to emit now, which may or may not include ``unit``.
        """
        if bounds is None:
            return [unit]
        # A larger key sorts earlier: ``worst`` is the unit's last key in sort
        # order and ``best`` its first.
        if self._descending:
            worst, best = bounds.min, bounds.max
        else:
            worst, best = _Reversed(bounds.max), _Reversed(bounds.min)
        if self._threshold is not None and best < self._threshold:
            return []
        if bounds.num_rows > 0 and (self._threshold is None or self._threshold < worst):
            heapq.heappush(self._heap, (worst, bounds.num_rows))
            self._heap_rows += bounds.num_rows
            while self._heap_rows - self._heap[0][1] >= self._limit:
                self._heap_rows -= heapq.heappop(self._heap)[1]
            if self._heap_rows >= self._limit:
                self._threshold = self._heap[0][0]
        self._buffer.append((best, unit))
        if len(self._buffer) <= self._buffer_units:
            return []
        self._drop_past_threshold()
        keep = self._buffer_units // 2
        if len(self._buffer) <= keep:
            return []
        self._buffer.sort(key=lambda entry: entry[0])
        emitted = [unit for _, unit in self._buffer[keep:]]
        del self._buffer[keep:]
        return emitted

    def finish(self) -> List[T]:
        """The buffered units the top-N still needs, once the listing ends."""
        self._drop_past_threshold()
        emitted = [unit for _, unit in self._buffer]
        self._buffer = []
        return emitted

    def _drop_past_threshold(self) -> None:
        if self._threshold is not None:
            self._buffer = [
                entry for entry in self._buffer if not entry[0] < self._threshold
            ]
