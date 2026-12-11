"""Which surviving inputs of a failed task the actor-only operator keeps for the
task's re-run, and how the bank keeps them charged meanwhile."""
import sys
from typing import Any, Optional, cast
from unittest.mock import MagicMock

import pytest

import ray
from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.execution.interfaces.ref_bundle import (
    BlockEntry,
    ReconstructionStamp,
)
from ray.data._internal.execution.lineage_tracker import ParentBlockOutput
from ray.data._internal.experimental.execution.operators.actor_pool import (
    _ExperimentalActorPool,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
)
from ray.data._internal.experimental.execution.task_input_reuse import KeptInput
from ray.data.block import BlockMetadata

NODE = "node-A"
PRODUCER = "producer-actor"
CONSUMER = "consumer-actor"
FAILED_ACTOR = "failed-task-actor"


def _op(bank: Any) -> Any:
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    op._actor_pool = MagicMock(spec=_ExperimentalActorPool)
    op._resource_bank = bank
    op._name = "op"
    op._additional_split_factor = None
    # Task 7, the failed task in these tests, ran on FAILED_ACTOR.
    op._task_ray_id = {7: "task-7"}
    op._actor_id_for_task = lambda task_index: FAILED_ACTOR
    op._kept_input_refs = {}
    op._withheld_producer = {}
    op._queued_input_block_ids = {}
    op._reconstruction_outputs = {}
    op._input_dependencies = []
    return op


def _alive_input(index: int, *, node: Optional[str] = NODE) -> KeptInput:
    meta = BlockMetadata(
        num_rows=1,
        size_bytes=8,
        exec_stats=None,
        input_files=None,
        node_id=cast(str, node),
    )
    return KeptInput(
        dependency=ParentBlockOutput(f"seed:{index}", 0),
        bundle=RefBundle(
            blocks=(BlockEntry(cast(Any, ray.ObjectRef.from_random()), meta),),
            schema=None,
            owns_blocks=True,
        ),
    )


@pytest.mark.parametrize(
    "case, kept, adopted",
    [
        # Cross-node: still charged to its producer, which is alive.
        ("cross_node", True, False),
        ("cross_node_producer_gone", False, False),
        # Charged to a consumer actor that adopted it for an earlier re-run.
        ("cross_node_adopted_by_consumer", True, False),
        # Same-node: charged to a producer actor on the node until the re-run.
        ("same_node_producer_on_node", True, True),
        # Same-node with nobody to charge: rebuilt.
        ("same_node_nobody", False, False),
        # Same-node with no node recorded: nowhere to charge it, so rebuilt.
        ("same_node_no_node_id", False, False),
    ],
)
def test_claim_rules(case, kept, adopted):
    bank = MagicMock()
    consumer = _op(bank)
    producer = _op(bank)
    cross = case.startswith("cross_node")
    bank.producer_actor_id.return_value = PRODUCER if cross else None
    bank.can_charge_actor.return_value = True
    producer.actor_pool.has_actor.return_value = case == "cross_node"
    producer.actor_pool.running_actor_ids_on_node.return_value = (
        [] if case == "same_node_nobody" else [PRODUCER]
    )
    consumer.actor_pool.running_actor_ids_on_node.return_value = []
    consumer.actor_pool.has_actor.return_value = (
        case == "cross_node_adopted_by_consumer"
    )
    survivor = (
        _alive_input(0, node=None)
        if case == "same_node_no_node_id"
        else _alive_input(0)
    )

    claims = consumer.claim_inputs_to_keep(
        task_index=7, alive=[survivor], producer_op=producer
    )

    expected_adopter = (PRODUCER, producer) if adopted else (None, None)
    assert [(c.dependency, c.bundle, c.adopter, c.adopter_op) for c in claims] == (
        [(survivor.dependency, survivor.bundle, *expected_adopter)] if kept else []
    )
    consumer.commit_kept_inputs(7, claims)
    (entry,) = survivor.bundle.blocks
    ref: Any = entry.ref
    if adopted:
        bank.adopt_block.assert_called_once_with(
            op=producer, ref=ref, bm=entry.metadata, actor_id=PRODUCER
        )
    else:
        bank.adopt_block.assert_not_called()
    assert consumer._kept_input_refs[7] == ({ref.hex()} if kept else set())


def _consumer_with_budget(bank: Any, *, bytes_to_read: float, blocks_to_read: float):
    """A consumer with one actor, CONSUMER, on the node, and that much output
    budget left. No producer actor is on the node."""
    from ray.data._internal.execution.interfaces.physical_operator import (
        TaskPullRequest,
    )

    bank.producer_actor_id.return_value = None
    bank.can_charge_actor.return_value = True
    consumer, producer = _op(bank), _op(bank)
    producer.actor_pool.running_actor_ids_on_node.return_value = []
    consumer.actor_pool.running_actor_ids_on_node.return_value = [CONSUMER]
    consumer._actor_pull_budget = MagicMock(
        return_value=TaskPullRequest(
            bytes_to_read=bytes_to_read, blocks_to_read=blocks_to_read
        )
    )
    return consumer, producer


def test_consumer_actor_adopts_when_no_producer_actor_is_on_the_node():
    """With no producer actor on the block's node, an actor of the failed
    task's own operator is charged for it, against its output budget."""
    bank = MagicMock()
    consumer, producer = _consumer_with_budget(
        bank, bytes_to_read=100, blocks_to_read=4
    )
    survivor = _alive_input(0)

    claims = consumer.claim_inputs_to_keep(
        task_index=7, alive=[survivor], producer_op=producer
    )

    assert [(c.adopter, c.adopter_op) for c in claims] == [(CONSUMER, consumer)]
    consumer.commit_kept_inputs(7, claims)
    (entry,) = survivor.bundle.blocks
    bank.adopt_block.assert_called_once_with(
        op=consumer, ref=entry.ref, bm=entry.metadata, actor_id=CONSUMER
    )


def test_failed_tasks_own_actor_never_adopts():
    """The failed task's actor may be the one that died, and the pool drops it
    only when the task is aborted: it must not be charged for a kept block."""
    bank = MagicMock()
    consumer, producer = _consumer_with_budget(
        bank, bytes_to_read=100, blocks_to_read=4
    )
    consumer.actor_pool.running_actor_ids_on_node.return_value = [FAILED_ACTOR]

    assert not consumer.claim_inputs_to_keep(
        task_index=7, alive=[_alive_input(0)], producer_op=producer
    )


def test_producer_actor_is_preferred_over_a_consumer_actor():
    bank = MagicMock()
    consumer, producer = _consumer_with_budget(
        bank, bytes_to_read=100, blocks_to_read=4
    )
    producer.actor_pool.running_actor_ids_on_node.return_value = [PRODUCER]

    (claim,) = consumer.claim_inputs_to_keep(
        task_index=7, alive=[_alive_input(0)], producer_op=producer
    )

    assert (claim.adopter, claim.adopter_op) == (PRODUCER, producer)


@pytest.mark.parametrize(
    "bytes_to_read, blocks_to_read, num_kept",
    [
        # Each block is 8 bytes. The actor must still be able to pull after
        # adopting: strictly more budget than what it adopts.
        (100, 10, 3),
        (17, 10, 2),
        (16, 10, 1),
        (8, 10, 0),
        (100, 3, 2),
        (100, 1, 0),
    ],
)
def test_consumer_actor_adopts_only_within_its_output_budget(
    bytes_to_read, blocks_to_read, num_kept
):
    """Blocks claimed earlier in the same call count against the budget too:
    the bank doesn't see them until the claims are committed."""
    bank = MagicMock()
    consumer, producer = _consumer_with_budget(
        bank, bytes_to_read=bytes_to_read, blocks_to_read=blocks_to_read
    )

    claims = consumer.claim_inputs_to_keep(
        task_index=7,
        alive=[_alive_input(index) for index in range(3)],
        producer_op=producer,
    )

    assert len(claims) == num_kept


def test_claim_alone_keeps_nothing():
    """A claim changes nothing until it is committed."""
    bank = MagicMock()
    bank.producer_actor_id.return_value = None
    bank.can_charge_actor.return_value = True
    consumer, producer = _op(bank), _op(bank)
    producer.actor_pool.running_actor_ids_on_node.return_value = [PRODUCER]

    consumer.claim_inputs_to_keep(
        task_index=7, alive=[_alive_input(0)], producer_op=producer
    )

    assert 7 not in consumer._kept_input_refs
    bank.adopt_block.assert_not_called()


def test_stamped_rerun_input_is_recorded_as_queued():
    """A task re-run on its own input is stamped for its plans, and its blocks
    are recorded like an input a producer releases, so plans can join it."""
    consumer = _op(MagicMock())
    consumer._batched_plans = {}
    task_input = _alive_input(0).bundle

    stamped = consumer.stamp_rerun_input("child:0", {"plan_a"}, task_input)

    assert stamped.block_refs == task_input.block_refs
    assert stamped.reconstruction_stamp == ReconstructionStamp(
        "child:0", frozenset({"plan_a"})
    )
    assert consumer.queued_rerun_block_ids("child:0") == frozenset(
        {cast(Any, task_input.block_refs[0]).hex()}
    )
    assert consumer.join_queued_reconstruction_task("child:0", {"plan_b"})


def test_aborted_task_leaves_kept_inputs_charged():
    """The abort of a task whose claim was committed releases only the inputs
    it doesn't keep."""
    bank = MagicMock()
    consumer = _op(bank)
    kept, released = _alive_input(0), _alive_input(1)
    inputs = RefBundle(
        blocks=kept.bundle.blocks + released.bundle.blocks,
        schema=None,
        owns_blocks=True,
    )
    consumer._task_ray_id[7] = "task-7"
    consumer._kept_input_refs[7] = {cast(Any, kept.bundle.blocks[0].ref).hex()}

    consumer._on_task_done(inputs, 7, None, actor_to_return=MagicMock())

    assert [c.kwargs["input_ref"] for c in bank.on_block_consumed.call_args_list] == [
        released.bundle.blocks[0].ref
    ]
    assert consumer._kept_input_refs == {}


def test_finished_task_leaves_inputs_another_reader_needs_charged():
    """Plans that became ready at different times can release the same blocks
    to two re-runs of one task. When the first finishes, the blocks a queued
    re-run's input holds, or a plan still withholds, stay charged."""
    bank = MagicMock()
    producer, consumer = _op(bank), _op(bank)
    consumer._input_dependencies = [producer]
    queued, withheld, released = _alive_input(0), _alive_input(1), _alive_input(2)
    consumer._queued_input_block_ids["child:0"] = frozenset(
        {cast(Any, queued.bundle.blocks[0].ref).hex()}
    )
    producer._reconstruction_outputs["plan_b"] = {withheld.dependency: withheld.bundle}
    inputs = RefBundle(
        blocks=queued.bundle.blocks + withheld.bundle.blocks + released.bundle.blocks,
        schema=None,
        owns_blocks=True,
    )
    consumer._task_ray_id[7] = "task-7"

    consumer._on_task_done(inputs, 7, None, actor_to_return=MagicMock())

    assert [c.kwargs["input_ref"] for c in bank.on_block_consumed.call_args_list] == [
        released.bundle.blocks[0].ref
    ]


def test_kept_input_charged_to_a_consumer_actor_is_not_marked_withheld():
    """The producer's deadlock check reasons about its own actors only, so a
    block charged to an actor of the consumer stays an ordinary output of it."""
    bank = MagicMock()
    bank.producer_actor_id.return_value = CONSUMER
    producer = _op(bank)
    producer.actor_pool.has_actor.return_value = False
    producer.owns_data_task = lambda lineage_task_id: True
    kept = _alive_input(0)

    producer.withhold_kept_inputs("plan_a", [kept])

    assert producer._reconstruction_outputs == {
        "plan_a": {kept.dependency: kept.bundle}
    }
    bank.on_output_withheld.assert_not_called()
    assert producer._withheld_producer == {}


def test_withheld_kept_inputs_are_marked_in_the_bank():
    bank = MagicMock()
    bank.producer_actor_id.return_value = PRODUCER
    producer = _op(bank)
    producer.actor_pool.has_actor.return_value = True
    producer.owns_data_task = lambda lineage_task_id: True
    kept = [_alive_input(0), _alive_input(1)]

    producer.withhold_kept_inputs("plan_a", kept)

    assert producer.withholds_any("plan_a", [kept[1].dependency])
    assert not producer.withholds_any("plan_b", [kept[1].dependency])
    refs = [k.bundle.blocks[0].ref for k in kept]
    assert [c.kwargs["ref"] for c in bank.on_output_withheld.call_args_list] == refs
    # The withheld-deadlock check finds the actor each one is charged to.
    assert producer._withheld_producer == {
        cast(Any, ref).hex(): PRODUCER for ref in refs
    }


def test_deadlock_check_sees_the_rebuild_a_kept_input_waits_on():
    """A plan that holds only a kept input still waits on the lost input's
    producer task, so the withheld-deadlock check counts it as unstarted."""
    from ray.data._internal.execution.lineage_tracker import LineageTracker

    tracker = LineageTracker()
    deps = []
    for seed in ("S0", "S1"):
        tracker.register_task_submission(seed, [])
        tracker.register_block_queued(seed, 0)
        tracker.register_task_complete(seed, num_outputs=1)
        deps.append(ParentBlockOutput(seed, 0))
    tracker.register_task_submission("C", deps)
    seeds, plan = tracker.register_task_failed("C", reused_inputs={deps[0]})
    assert seeds == ["S1"]
    producer = _op(MagicMock())
    producer._lineage_tracker = tracker
    held = {deps[0]: _alive_input(0).bundle}

    assert producer._missing_parent_tasks(plan, held) == {"S1"}


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
