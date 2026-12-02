from typing import Any, Dict, List, cast
from uuid import uuid4

import pandas as pd
import pytest

import ray
from ray.data._internal.execution.interfaces import BlockEntry, RefBundle
from ray.data._internal.experimental.execution.bundle_queue import (
    PriorityBundleQueue,
)
from ray.data.block import Block, BlockAccessor
from ray.types import ObjectRef


def _create_bundle(data: Any) -> RefBundle:
    """A RefBundle with a single row, using an artificial (not ray.put) block ref."""
    block = pd.DataFrame({"data": [data]})
    block_ref = cast("ObjectRef[Block]", ray.ObjectRef(uuid4().hex[:28].encode()))
    metadata = BlockAccessor.for_block(block).get_metadata()
    schema = BlockAccessor.for_block(block).schema()
    return RefBundle(
        (BlockEntry(block_ref, metadata),), owns_blocks=False, schema=schema
    )


@pytest.fixture
def priorities() -> Dict[RefBundle, int]:
    """Each bundle's priority, read by the queue's ``priority_fn``. Tests
    change it in place before ``reprioritize``."""
    return {}


@pytest.fixture
def queue(priorities: Dict[RefBundle, int]) -> PriorityBundleQueue[int]:
    return PriorityBundleQueue(priority_fn=priorities.__getitem__)


def _add(
    queue: PriorityBundleQueue[int], priorities: Dict[RefBundle, int], priority: int
) -> RefBundle:
    bundle = _create_bundle(priority)
    priorities[bundle] = priority
    queue.add(bundle)
    return bundle


def _drain(queue: PriorityBundleQueue[int]) -> List[RefBundle]:
    return [queue.get_next() for _ in range(len(queue))]


@pytest.mark.parametrize(
    "added, expected_order",
    [
        pytest.param([2, 0, 1], [1, 2, 0], id="smallest_first"),
        pytest.param([1, 1, 1], [0, 1, 2], id="fifo_among_equal"),
        pytest.param([1, 0, 1, 0], [1, 3, 0, 2], id="fifo_within_priority"),
    ],
)
def test_serves_smallest_priority_first_then_fifo(
    queue, priorities, added, expected_order
):
    bundles = [_add(queue, priorities, p) for p in added]
    assert _drain(queue) == [bundles[i] for i in expected_order]


def test_reprioritize_reranks_queued_bundles_and_keeps_fifo(queue, priorities):
    a, b, c = (_add(queue, priorities, 1) for _ in range(3))
    priorities[c] = 0
    priorities[a] = 0

    queue.reprioritize()

    assert _drain(queue) == [a, c, b]


def test_remove_skips_the_entry_and_updates_metrics(queue, priorities):
    head, middle, tail = (_add(queue, priorities, p) for p in (0, 1, 2))

    queue.remove(middle)
    queue.remove(head)

    assert (middle in queue, head in queue, len(queue), queue.num_blocks()) == (
        False,
        False,
        1,
        1,
    )
    assert queue.peek_next() is tail
    assert _drain(queue) == [tail]


def test_remove_takes_the_first_added_instance(queue, priorities):
    bundle = _create_bundle("dup")
    priorities[bundle] = 0
    other = _add(queue, priorities, 0)
    queue.add(bundle)
    queue.add(bundle)

    queue.remove(bundle)

    assert _drain(queue) == [other, bundle]


def test_peek_does_not_consume(queue, priorities):
    bundle = _add(queue, priorities, 0)
    assert (queue.peek_next(), len(queue)) == (bundle, 1)


def test_clear_empties_the_queue(queue, priorities):
    bundle = _add(queue, priorities, 0)
    queue.clear()
    assert (queue.has_next(), len(queue), queue.num_blocks(), bundle in queue) == (
        False,
        0,
        0,
        False,
    )


def test_pop_from_empty_raises(queue):
    with pytest.raises(IndexError, match="empty"):
        queue.get_next()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
