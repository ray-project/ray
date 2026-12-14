import weakref
from typing import Any

import pyarrow as pa
import pytest

import ray
from ray.data._internal.execution.bundle_queue import (
    HashLinkedQueue,
    create_bundle_queue,
)
from ray.data._internal.execution.interfaces import BlockEntry, RefBundle
from ray.data.block import BlockAccessor


def _create_bundle(data: Any) -> RefBundle:
    """Create a RefBundle with a single row with the given data."""
    block = pa.Table.from_pydict({"data": [data]})
    block_ref = ray.put(block)
    metadata = BlockAccessor.for_block(block).get_metadata()
    schema = BlockAccessor.for_block(block).schema()
    return RefBundle(
        [BlockEntry(block_ref, metadata)], owns_blocks=False, schema=schema
    )


# CVGA-start
def test_add_and_length():
    queue = create_bundle_queue()
    queue.add(_create_bundle("test1"))
    queue.add(_create_bundle("test2"))
    assert len(queue) == 2


def test_get_next():
    queue = create_bundle_queue()
    bundle1 = _create_bundle("test1")
    queue.add(bundle1)
    bundle2 = _create_bundle("test11")
    queue.add(bundle2)

    popped_bundle = queue.get_next()
    assert popped_bundle is bundle1
    assert len(queue) == 1
    assert queue.num_blocks() == 1
    assert queue.num_rows() == 1
    assert queue.estimate_size_bytes() == bundle2.size_bytes()


def test_peek_next():
    queue = create_bundle_queue()
    bundle1 = _create_bundle("test1")
    queue.add(bundle1)
    bundle2 = _create_bundle("test11")
    queue.add(bundle2)

    peeked_bundle = queue.peek_next()
    assert peeked_bundle is bundle1
    assert len(queue) == 2  # Length should remain unchanged
    assert queue.num_blocks() == 2
    assert queue.num_rows() == 2
    assert queue.estimate_size_bytes() == bundle1.size_bytes() + bundle2.size_bytes()


def test_get_next_empty_queue():
    queue = create_bundle_queue()
    with pytest.raises(IndexError):
        queue.get_next()


def test_get_next_does_not_leak_objects():
    queue = create_bundle_queue()
    bundle1 = _create_bundle("test11")
    queue.add(bundle1)
    queue.get_next()
    assert len(queue) == 0
    assert queue.estimate_size_bytes() == 0
    assert queue.num_rows() == 0
    assert queue.num_blocks() == 0


def test_peek_next_empty_queue():
    queue = create_bundle_queue()
    assert queue.peek_next() is None
    assert len(queue) == 0
    assert queue.num_blocks() == 0
    assert queue.estimate_size_bytes() == 0
    assert queue.num_rows() == 0


def test_remove():
    queue = create_bundle_queue()
    bundle1 = _create_bundle("test1")
    bundle2 = _create_bundle("test11")
    queue.add(bundle1)
    queue.add(bundle2)

    queue.remove(bundle1)
    assert len(queue) == 1
    assert queue.num_blocks() == 1
    assert queue.peek_next() is bundle2
    assert queue.estimate_size_bytes() == bundle2.size_bytes()
    assert queue.num_rows() == bundle2.num_rows()


def test_remove_does_not_leak_objects():
    queue = create_bundle_queue()
    bundle1 = _create_bundle("test1")
    queue.add(bundle1)
    queue.remove(bundle1)
    assert len(queue) == 0
    assert queue.num_blocks() == 0
    assert queue.estimate_size_bytes() == 0
    assert queue.num_rows() == 0


def test_add_and_remove_duplicates():
    queue = create_bundle_queue()
    bundle1 = _create_bundle("test1")
    bundle2 = _create_bundle("test11")
    queue.add(bundle1)
    queue.add(bundle2)
    queue.add(bundle1)

    assert len(queue) == 3
    assert queue.num_rows() == 3
    assert queue.num_blocks() == 3
    queue.remove(bundle1)
    assert len(queue) == 2

    assert queue.estimate_size_bytes() == bundle1.size_bytes() + bundle2.size_bytes()
    assert queue.num_rows() == 2
    assert queue.num_blocks() == 2
    assert queue.peek_next() is bundle2


def test_clear():
    queue = create_bundle_queue()
    queue.add(_create_bundle("test0"))
    bundle = _create_bundle("test1")
    ref = weakref.ref(bundle)
    queue.add(bundle)
    del bundle
    iterator = iter(queue)
    next(iterator)
    queue.clear()
    assert ref() is None
    assert list(iterator) == []
    assert len(queue) == 0
    assert queue.estimate_size_bytes() == 0
    assert queue.num_blocks() == 0
    assert queue.num_rows() == 0


def test_priority_bundles_go_first_in_arrival_order():
    queue = create_bundle_queue()
    normal1, normal2 = _create_bundle("n1"), _create_bundle("n2")
    priority1, priority2 = _create_bundle("p1"), _create_bundle("p2")
    queue.add(normal1)
    queue.add(priority1, priority=True)
    queue.add(normal2)
    queue.add(priority2, priority=True)

    assert [queue.get_next() for _ in range(4)] == [
        priority1,
        priority2,
        normal1,
        normal2,
    ]


def test_priority_lane_after_removal_and_clear():
    queue = HashLinkedQueue()
    normal = _create_bundle("n")
    priority1, priority2, priority3 = (_create_bundle(f"p{i}") for i in range(3))
    queue.add(normal)
    queue.add(priority1, priority=True)
    queue.add(priority2, priority=True)

    # Removing the last priority bundle moves the lane's end back.
    queue.remove(priority2)
    queue.add(priority3, priority=True)
    assert list(queue) == [priority1, priority3, normal]

    # Emptying the lane starts it again at the head.
    queue.remove(priority1)
    queue.remove(priority3)
    queue.add(priority2, priority=True)
    assert list(queue) == [priority2, normal]

    queue.clear()
    queue.add(normal)
    queue.add(priority1, priority=True)
    assert list(queue) == [priority1, normal]


def test_duplicate_bundle_in_both_lanes_keeps_queue_order():
    queue = HashLinkedQueue()
    bundle, other = _create_bundle("b"), _create_bundle("o")
    queue.add(bundle)
    queue.add(bundle, priority=True)
    queue.add(other, priority=True)
    assert list(queue) == [bundle, other, bundle]

    # Pops and removes take the copy nearest the head.
    assert queue.get_next() is bundle
    assert list(queue) == [other, bundle]
    queue.add(bundle, priority=True)
    queue.remove(bundle)
    assert list(queue) == [other, bundle]
    assert [queue.get_next() for _ in range(2)] == [other, bundle]


# CVGA-end

if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
