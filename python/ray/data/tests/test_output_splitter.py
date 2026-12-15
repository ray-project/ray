import collections
import itertools
import random
from dataclasses import replace
from unittest.mock import patch

import pytest

import ray
from ray.data._internal.execution.interfaces import ExecutionOptions, RefBundle
from ray.data._internal.execution.interfaces.ref_bundle import ReconstructionStamp
from ray.data._internal.execution.operators import output_splitter
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.output_splitter import (
    OutputSplitter,
    _split,
)
from ray.data._internal.execution.util import make_ref_bundles
from ray.data.context import DataContext
from ray.data.tests.conftest import noop_counter
from ray.tests.conftest import *  # noqa
from ray.util.debug import reset_log_once


@pytest.mark.parametrize("equal", [False, True])
@pytest.mark.parametrize("chunk_size", [1, 10])
def test_split_operator(ray_start_regular_shared, equal, chunk_size):
    num_input_blocks = 100
    num_splits = 3
    # Add this many input blocks each time.
    # Make sure it is greater than num_splits * 2,
    # so we can test the output order of `OutputSplitter.get_next`.
    num_add_input_blocks = 10
    input_op = InputDataBuffer(
        DataContext.get_current(),
        make_ref_bundles([[i] * chunk_size for i in range(num_input_blocks)]),
    )
    op = OutputSplitter(
        input_op,
        num_splits,
        equal=equal,
        data_context=DataContext.get_current(),
    )

    # Feed data and implement streaming exec.
    output_splits = [[] for _ in range(num_splits)]
    op.start(ExecutionOptions(), noop_counter())
    while input_op.has_next():
        for _ in range(num_add_input_blocks):
            if not input_op.has_next():
                break
            op.add_input(input_op.get_next(), 0)
        while op.has_next():
            ref = op.get_next()
            assert ref.owns_blocks, ref
            for block_ref in ref.block_refs:
                assert ref.output_split_idx is not None
                output_splits[ref.output_split_idx].extend(
                    list(ray.get(block_ref)["id"])
                )
    op.all_inputs_done()

    expected_splits = [[] for _ in range(num_splits)]
    for i in range(num_splits):
        for j in range(i, num_input_blocks, num_splits):
            expected_splits[i].extend([j] * chunk_size)
    if equal:
        min_len = min(len(expected_splits[i]) for i in range(num_splits))
        for i in range(num_splits):
            expected_splits[i] = expected_splits[i][:min_len]
    for i in range(num_splits):
        assert output_splits[i] == expected_splits[i], (
            output_splits[i],
            expected_splits[i],
        )


@pytest.mark.parametrize("batch_readers", [set(), {1}, {0, 1}])
def test_replicated_split_reuses_block_refs(ray_start_regular_shared, batch_readers):
    ctx = DataContext.get_current()
    positive, empty = make_ref_bundles([[0, 1], []])
    bundle = RefBundle.merge_ref_bundles([positive, empty])
    op = OutputSplitter(
        InputDataBuffer(ctx, [bundle]),
        1,
        equal=False,
        data_context=ctx,
        consumers_per_split=2,
    )
    op.batch_readers = batch_readers
    op.start(ExecutionOptions(), noop_counter())
    op.add_input(bundle, 0)
    op.add_input(empty, 0)
    op.all_inputs_done()
    deliveries = collections.defaultdict(list)
    while op.has_next():
        out = op.get_next()
        assert not out.owns_blocks
        deliveries[out.output_split_idx].extend(out.block_refs)
    for slot in (0, 1):
        expected = (
            positive.block_refs
            if slot in batch_readers
            else (bundle.block_refs + empty.block_refs)
        )
        assert deliveries[slot] == expected


@pytest.mark.parametrize("exact_slot,locality", [(0, False), (2, False), (0, True)])
@pytest.mark.parametrize("add_last_row", [True, False])
def test_equal_split_empty_block_lookahead(
    ray_start_regular_shared, monkeypatch, exact_slot, locality, add_last_row
):
    ctx = DataContext.get_current()
    first, empty, last = make_ref_bundles([[0], [], [1]])
    op = OutputSplitter(
        InputDataBuffer(ctx, [first, empty, last]),
        2,
        equal=True,
        data_context=ctx,
        consumers_per_split=2,
        locality_hints=["local", "remote"] if locality else None,
    )
    if locality:
        # The first rank can prefer the empty block over the earlier nonempty one.
        monkeypatch.setattr(
            op, "_get_locations", lambda b: ["local"] if b is empty else []
        )
    op.batch_readers = set(range(4)) - {exact_slot}
    op.start(ExecutionOptions(), noop_counter())
    op.add_input(first, 0)
    op.add_input(empty, 0)
    assert list(op._buffer) == ([first, empty] if exact_slot == 2 else [first])
    if add_last_row:
        op.add_input(last, 0)
    op.all_inputs_done()
    refs = []
    while op.has_next():
        out = op.get_next()
        if out.output_split_idx == exact_slot:
            refs.extend(out.block_refs)
    assert (empty.block_refs[0] in refs) == (
        locality or (exact_slot == 2 and add_last_row)
    )


def test_split_operator_routes_reproduced_input_to_its_split(
    ray_start_regular_shared,
):
    """A re-produced input goes back to the split that took the lost one. Its
    rows were already counted for that split, so an equal split still gives
    every split the same fresh rows."""
    num_splits = 2
    input_op = InputDataBuffer(
        DataContext.get_current(), make_ref_bundles([[i] for i in range(10)])
    )
    op = OutputSplitter(
        input_op, num_splits, equal=True, data_context=DataContext.get_current()
    )
    op.route_reconstructed_block_to_split("consumer:7", 1)
    op.start(ExecutionOptions(), noop_counter())
    (reproduced,) = make_ref_bundles([[100]])
    reproduced = replace(
        reproduced,
        reconstruction_stamp=ReconstructionStamp("consumer:7", frozenset({"plan"})),
    )

    fresh_rows = [[] for _ in range(num_splits)]
    reproduced_splits = []

    def drain():
        while op.has_next():
            bundle = op.get_next()
            rows = [row for ref in bundle.block_refs for row in ray.get(ref)["id"]]
            if bundle.reconstruction_stamp is not None:
                reproduced_splits.append((bundle.output_split_idx, rows))
            else:
                fresh_rows[bundle.output_split_idx].extend(rows)

    for i in range(5):
        op.add_input(input_op.get_next(), 0)
    op.add_input(reproduced, 0)
    drain()
    while input_op.has_next():
        op.add_input(input_op.get_next(), 0)
    op.all_inputs_done()
    drain()

    assert reproduced_splits == [(1, [100])]
    assert [len(rows) for rows in fresh_rows] == [5, 5]
    assert sorted(fresh_rows[0] + fresh_rows[1]) == list(range(10))


@pytest.mark.parametrize("equal", [False, True])
@pytest.mark.parametrize("random_seed", list(range(10)))
def test_split_operator_random(ray_start_regular_shared, equal, random_seed):
    random.seed(random_seed)
    inputs = make_ref_bundles([[i] * random.randint(0, 10) for i in range(100)])
    num_inputs = sum(x.num_rows() for x in inputs)
    input_op = InputDataBuffer(DataContext.get_current(), inputs)
    op = OutputSplitter(
        input_op, 3, equal=equal, data_context=DataContext.get_current()
    )

    # Feed data and implement streaming exec.
    output_splits = collections.defaultdict(list)
    op.start(ExecutionOptions(), noop_counter())
    while input_op.has_next():
        op.add_input(input_op.get_next(), 0)
    op.all_inputs_done()
    while op.has_next():
        ref = op.get_next()
        assert ref.owns_blocks, ref
        for block_ref in ref.block_refs:
            output_splits[ref.output_split_idx].extend(list(ray.get(block_ref)["id"]))
    if equal:
        actual = [len(output_splits[i]) for i in range(3)]
        expected = [num_inputs // 3] * 3
        assert actual == expected
    else:
        assert sum(len(output_splits[i]) for i in range(3)) == num_inputs, output_splits


def test_split_operator_locality_hints(ray_start_regular_shared):
    input_op = InputDataBuffer(
        DataContext.get_current(), make_ref_bundles([[i] for i in range(10)])
    )
    op = OutputSplitter(
        input_op,
        2,
        equal=False,
        data_context=DataContext.get_current(),
        locality_hints=["node1", "node2"],
    )

    def get_fake_loc(item):
        assert isinstance(item, int), item
        if item in [0, 1, 4, 5, 8]:
            return "node1"
        else:
            return "node2"

    def get_bundle_loc(bundle):
        block = ray.get(bundle.blocks[0].ref)
        fval = list(block["id"])[0]
        return [get_fake_loc(fval)]

    op._get_locations = get_bundle_loc

    # Feed data and implement streaming exec.
    output_splits = collections.defaultdict(list)
    op.start(ExecutionOptions(actor_locality_enabled=True), noop_counter())
    while input_op.has_next():
        op.add_input(input_op.get_next(), 0)
    op.all_inputs_done()
    while op.has_next():
        ref = op.get_next()
        assert ref.owns_blocks, ref
        for block_ref in ref.block_refs:
            output_splits[ref.output_split_idx].extend(list(ray.get(block_ref)["id"]))

    total = 0
    for i in range(2):
        if i == 0:
            node = "node1"
        else:
            node = "node2"
        split = output_splits[i]
        for item in split:
            assert get_fake_loc(item) == node
            total += 1

    assert total == 10, total
    assert "all objects local" in op.progress_str()


@pytest.mark.parametrize("equal", [False, True])
@pytest.mark.parametrize("random_seed", list(range(10)))
def test_split_operator_with_locality(ray_start_regular_shared, equal, random_seed):
    """Test locality-based dispatching with equal=True and equal=False modes.

    This test verifies that the OutputSplitter:
    1. Correctly buffers data to ensure equal distribution when equal=True
    2. Respects locality hints in both modes
    3. Yields blocks incrementally when locality is matched (streaming behavior)
    4. The fix ensures that _can_safely_dispatch correctly calculates remaining
       buffer requirements.
    """

    random.seed(random_seed)

    # Create bundles with varying sizes to test buffer management
    input_bundles = make_ref_bundles([[i] * random.randint(1, 10) for i in range(100)])
    num_inputs = sum(x.num_rows() for x in input_bundles)

    input_op = InputDataBuffer(DataContext.get_current(), input_bundles)
    op = OutputSplitter(
        input_op,
        3,
        equal=equal,
        data_context=DataContext.get_current(),
        locality_hints=["node0", "node1", "node2"],
    )

    # Mock locality function: distribute items across 3 nodes
    def _map_row_to_node(first_row_id_val) -> str:
        return f"node{first_row_id_val % 3}"

    def _get_fake_bundle_loc(bundle):
        block = ray.get(bundle.block_refs[0])
        first_row_id_val = block["id"][0]
        return [_map_row_to_node(first_row_id_val)]

    op._get_locations = _get_fake_bundle_loc

    # Feed data and implement streaming exec
    output_splits = [[] for _ in range(3)]
    yielded_incrementally = 0

    op.start(ExecutionOptions(actor_locality_enabled=True), noop_counter())
    while input_op.has_next():
        op.add_input(input_op.get_next(), 0)

        # Drain some outputs to simulate streaming consumption
        while op.has_next():
            yielded_incrementally += 1

            ref = op.get_next()

            assert ref.owns_blocks, ref

            for block_ref in ref.block_refs:
                output_splits[ref.output_split_idx].extend(
                    list(ray.get(block_ref)["id"])
                )

    op.all_inputs_done()

    # Collect remaining outputs
    while op.has_next():
        ref = op.get_next()

        assert ref.owns_blocks, ref

        for block_ref in ref.block_refs:
            output_splits[ref.output_split_idx].extend(list(ray.get(block_ref)["id"]))

    # Verify streaming behavior: outputs should be yielded before all inputs are done
    # With locality hints, we should see outputs during input phase
    assert yielded_incrementally > 0, (
        f"Expected incremental output with locality hints, but got 0 outputs during "
        f"{len(input_bundles)} input blocks. This suggests buffering all data instead of streaming."
    )

    # Verify equal distribution when equal=True
    if equal:
        actual = [len(output_splits[i]) for i in range(3)]
        expected = [num_inputs // 3] * 3
        assert (
            actual == expected
        ), f"Expected equal distribution {expected}, got {actual}"
    else:
        # In non-equal mode, verify all data is output with correct row IDs
        all_output_row_ids = set(itertools.chain.from_iterable(output_splits))

        # Reconstruct expected row IDs from the input bundles
        expected_row_ids = set()
        for b in input_bundles:
            id_col = ray.get(b.block_refs[0])["id"]
            expected_row_ids.update(list(id_col))

        assert all_output_row_ids == expected_row_ids

    # Verify locality was respected (most items should be on their preferred node)
    locality_hits = 0
    total = 0

    for split_idx in range(3):
        actual_node = f"node{split_idx}"

        for row_id in output_splits[split_idx]:
            total += 1
            expected_node = _map_row_to_node(row_id)

            assert expected_node in ["node0", "node1", "node2"], expected_node

            if expected_node == actual_node:
                locality_hits += 1

    # Should have excellent locality since bundles are dispatched based on locality hints.
    # With perfect locality we'd get 100%, but buffering for equal distribution and
    # occasional forced dispatches when buffer is full may cause some misses.
    # We expect at least 85% locality hit rate, which validates the feature is working.
    locality_ratio = locality_hits / total if total > 0 else 0

    # NOTE: 90% is an observed locality ratio that should be fixed for this test
    assert locality_ratio >= 0.85, (
        f"Locality ratio {locality_ratio:.2f} too low. "
        f"Expected >=85% with locality-aware dispatching. "
        f"Hits: {locality_hits}/{total}"
    )


def test_split_restamps_node_id_on_new_pieces(ray_start_regular_shared):
    """Pieces created by a remote split live on the worker, not the source node.

    Blocks handed through unchanged keep the source node_id: they are still
    the original objects.
    """
    stale = "not-the-worker"
    whole, sliced = make_ref_bundles([[0, 1], [2, 3, 4]])

    def stamp(bundle):
        return replace(
            bundle,
            blocks=tuple(
                replace(entry, metadata=replace(entry.metadata, node_id=stale))
                for entry in bundle.blocks
            ),
        )

    whole, sliced = stamp(whole), stamp(sliced)
    bundle = RefBundle(
        blocks=whole.blocks + sliced.blocks,
        owns_blocks=True,
        schema=whole.schema,
    )
    # 2 rows of the first block, then 1 row sliced off the second.
    left, right = _split(bundle, left_size=3)

    assert left.blocks[0].ref == whole.blocks[0].ref
    assert left.blocks[0].metadata.node_id == stale

    worker = ray.get_runtime_context().get_node_id()
    assert worker != stale
    assert left.blocks[1].metadata.node_id == worker
    assert right.blocks[0].metadata.node_id == worker
    assert left.blocks[1].metadata.exec_stats is None
    assert right.blocks[0].metadata.exec_stats is None
    sliced_bytes = sliced.blocks[0].metadata.size_bytes
    assert (
        left.blocks[1].metadata.size_bytes + right.blocks[0].metadata.size_bytes
        == sliced_bytes
    )

    assert left.num_rows() == 3
    assert right.num_rows() == 2
    assert list(ray.get(left.blocks[1].ref)["id"]) == [2]
    assert list(ray.get(right.blocks[0].ref)["id"]) == [3, 4]


@pytest.mark.parametrize("consumers_per_split", [1, 3])
def test_split_operator_warns_when_memory_constrained(
    ray_start_regular_shared, consumers_per_split
):
    """Warns once when the blocks training workers need prefetched (the locality
    buffer plus one bundle per logical split) reach half of an operator's share of the
    object store."""
    num_splits = 4  # Locality buffer holds up to 2 * 4 = 8 bundles.
    bundles = make_ref_bundles([[i] for i in range(2)])
    bundle_bytes = bundles[0].size_bytes()
    input_op = InputDataBuffer(DataContext.get_current(), bundles)
    op = OutputSplitter(
        input_op,
        num_splits,
        equal=False,
        data_context=DataContext.get_current(),
        locality_hints=[f"node{i}" for i in range(num_splits)],
        consumers_per_split=consumers_per_split,
    )
    op._get_locations = lambda bundle: ["elsewhere"]
    op.start(ExecutionOptions(actor_locality_enabled=True), noop_counter())

    def maybe_warn(share_per_op_bundles: int) -> None:
        # Required: 8 bundles (locality buffer) + 4 bundles (one per split).
        op.maybe_warn_memory_constrained(
            object_store_memory_share_per_op=share_per_op_bundles * bundle_bytes,
        )

    reset_log_once("output_splitter_memory_constrained")
    with patch.object(output_splitter.logger, "warning") as mock_warning:
        # The bundle size isn't known before the first input.
        maybe_warn(share_per_op_bundles=1)
        assert not mock_warning.called

        op.add_input(input_op.get_next(), 0)
        # 12 bundles required < half of 30.
        maybe_warn(share_per_op_bundles=30)
        assert not mock_warning.called

        # 12 bundles required >= half of 20, warned only once.
        maybe_warn(share_per_op_bundles=20)
        maybe_warn(share_per_op_bundles=20)
        assert mock_warning.call_count == 1
    reset_log_once("output_splitter_memory_constrained")


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
