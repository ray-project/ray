"""Utility for debugging object store memory usage in Datasets.

NOTE: the performance overhead of tracing object allocation is fairly substantial.
This is meant to use in unit test for debugging. Please do not enable in production,
without performance optimization.

Enable with RAY_DATA_TRACE_ALLOCATIONS=1.

Basic usage is to call `trace_allocation` each time a new object is created, and call
`trace_deallocation` when an object is no longer needed. When the workload is
complete, call `leak_report` to view possibly leaked objects.

Note that so called "leaked" objects will be reclaimed eventually by reference counting
in Ray. This is just to surface objects that Ray Data is holding longer than expected.
"""

from io import StringIO
from threading import RLock
from typing import Dict, Iterable, List, Optional, Set, Tuple
from weakref import finalize

import ray
from ray.data.context import DataContext
from ray.types import ObjectRef

_retained_lock = RLock()
_retained_refs = {}


def retain_allocation(ref: ObjectRef) -> None:
    """Keep tracing an allocation until all shared owners release it."""
    with _retained_lock:
        count, pending = _retained_refs.get(ref, (0, None))
        _retained_refs[ref] = (count + 1, pending)


def release_allocation(ref: ObjectRef, loc: str) -> None:
    """Release a shared owner and record its final deallocation if necessary."""
    release_allocations((ref,), loc)


def release_allocations(refs: Iterable[ObjectRef], loc: str) -> None:
    """Release local retention before invoking potentially failing tracing RPCs."""
    deallocations = []
    with _retained_lock:
        for ref in refs:
            count, pending = _retained_refs[ref]
            if count > 1:
                _retained_refs[ref] = (count - 1, pending or loc)
            else:
                del _retained_refs[ref]
                deallocations.append((ref, pending or loc))
    for ref, release_loc in deallocations:
        trace_deallocation(ref, release_loc)


def _discard_shared_allocation_lease():
    return None


def _release_shared_allocations(refs):
    release_allocations(refs, "SharedMaterialization.reader")


class SharedAllocationLease:
    """Keep delivered blocks traced while any derived bundle still refers to them."""

    def __init__(self, refs):
        refs = tuple(dict.fromkeys(refs))
        self._refs = refs
        for ref in refs:
            retain_allocation(ref)
        self._finalizer = finalize(self, _release_shared_allocations, refs)
        self._finalizer.atexit = False

    def __reduce__(self):
        # Tracing is driver-local; workers must not release driver-side leases.
        return _discard_shared_allocation_lease, ()

    def for_refs(self, refs: Set[ObjectRef]) -> Optional["SharedAllocationLease"]:
        selected = tuple(ref for ref in self._refs if ref in refs)
        if not selected:
            return None
        if len(selected) == len(self._refs):
            return self
        return SharedAllocationLease(selected)


def select_allocation_leases(
    leases: Iterable[SharedAllocationLease], refs: Iterable[ObjectRef]
) -> Tuple[SharedAllocationLease, ...]:
    selected = []
    refs = set(refs)
    for lease in dict.fromkeys(leases):
        if isinstance(lease, SharedAllocationLease):
            subset = lease.for_refs(refs)
            if subset is not None:
                selected.append(subset)
    return tuple(selected)


def trace_allocation(ref: ray.ObjectRef, loc: str) -> None:
    """Record that an object has been created.

    Args:
        ref: The object created.
        loc: A human-readable string identifying the call site.
    """
    ctx = DataContext.get_current()
    if ctx.trace_allocations:
        tracer = _get_mem_actor()
        # TODO: it would be nice to determine loc automatically based on the stack.
        ray.get(tracer.trace_alloc.remote([ref], loc))


def trace_deallocation(ref: ObjectRef, loc: str) -> None:
    """Record that an object is no longer needed by Ray Data.

    Used only for memory tracing / leak reporting; objects are never eagerly
    deleted (reclamation is handled by Ray reference counting).

    Args:
        ref: The object we no longer need.
        loc: A human-readable string identifying the call site.
    """
    with _retained_lock:
        if ref in _retained_refs:
            count, pending = _retained_refs[ref]
            _retained_refs[ref] = (count, pending or loc)
            return
        _trace_deallocation(ref, loc)


def _trace_deallocation(ref: ObjectRef, loc: str) -> None:
    ctx = DataContext.get_current()
    if ctx.trace_allocations:
        tracer = _get_mem_actor()
        ray.get(tracer.trace_dealloc.remote([ref], loc))


def leak_report() -> str:
    tracer = _get_mem_actor()
    return ray.get(tracer.leak_report.remote())


@ray.remote(num_cpus=0)
class _MemActor:
    def __init__(self):
        self.allocated: Dict[ray.ObjectRef, dict] = {}
        self.deallocated: Dict[ray.ObjectRef, dict] = {}
        self.peak_mem = 0
        self.cur_mem = 0

    def trace_alloc(self, ref: List[ray.ObjectRef], loc: str):
        ref = ref[0]  # Avoid Ray materializing the ref.
        if ref not in self.allocated:
            meta = ray.experimental.get_object_locations([ref])
            size_bytes = meta.get("object_size", 0)
            if not size_bytes:
                size_bytes = -1
                from ray import cloudpickle as pickle

                try:
                    obj = ray.get(ref, timeout=5.0)
                    size_bytes = len(pickle.dumps(obj))
                except Exception:
                    print("[mem_tracing] ERROR getting size")
                    size_bytes = -1
            print(f"[mem_tracing] Allocated {size_bytes} bytes at {loc}: {ref}")
            entry = {
                "size_bytes": size_bytes,
                "loc": loc,
            }
            self.allocated[ref] = entry
            self.cur_mem += size_bytes
            self.peak_mem = max(self.cur_mem, self.peak_mem)

    def trace_dealloc(self, ref: List[ray.ObjectRef], loc: str):
        ref = ref[0]  # Avoid Ray materializing the ref.
        size_bytes = self.allocated.get(ref, {}).get("size_bytes", 0)
        print(f"[mem_tracing] Freed {size_bytes} bytes at {loc}: {ref}")
        if ref in self.allocated:
            self.cur_mem -= size_bytes
            self.deallocated[ref] = self.allocated.pop(ref)
            self.deallocated[ref]["dealloc_loc"] = loc
        if ref not in self.deallocated:
            print(f"[mem_tracing] WARNING: allocation of {ref} was not traced!")

    def leak_report(self) -> str:
        output = StringIO()
        output.write("[mem_tracing] ===== Leaked objects =====\n")
        for ref in self.allocated:
            size_bytes = self.allocated[ref].get("size_bytes")
            loc = self.allocated[ref].get("loc")
            output.write(
                f"[mem_tracing] Leaked object, created at {loc}, "
                f"size {size_bytes}: {ref}\n"
            )
        output.write("[mem_tracing] ===== End leaked objects =====\n")
        output.write("[mem_tracing] ===== Freed objects =====\n")
        for ref in self.deallocated:
            size_bytes = self.deallocated[ref].get("size_bytes")
            loc = self.deallocated[ref].get("loc")
            dealloc_loc = self.deallocated[ref].get("dealloc_loc")
            output.write(
                f"[mem_tracing] Freed object from {loc} at {dealloc_loc}, "
                f"size {size_bytes}: {ref}\n"
            )
        output.write("[mem_tracing] ===== End freed objects =====\n")
        output.write(f"[mem_tracing] Peak size bytes {self.peak_mem}\n")
        output.write(f"[mem_tracing] Current size bytes {self.cur_mem}\n")
        return output.getvalue()


def _get_mem_actor():
    return _MemActor.options(
        name="mem_tracing_actor", get_if_exists=True, lifetime="detached"
    ).remote()
