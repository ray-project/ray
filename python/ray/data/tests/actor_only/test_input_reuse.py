"""Which live inputs of a failed task are kept for its re-run, and how the
actor-only operator keeps them charged meanwhile."""
import sys
from typing import Any, Optional, cast
from unittest.mock import MagicMock

import pytest

import ray
from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.execution.interfaces.physical_operator import TaskPullRequest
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
from ray.data._internal.experimental.execution.task_input_reuse import (
    KeptInput,
    _chargeable_inputs,
)
from ray.data.block import BlockMetadata

NODE = "node-A"
PRODUCER = "producer-actor"
CONSUMER = "consumer-actor"
FAILED_ACTOR = "failed-task-actor"


def _budget(bytes_to_read: float, blocks_to_read: float) -> TaskPullRequest:
    return TaskPullRequest(bytes_to_read=bytes_to_read, blocks_to_read=blocks_to_read)


def _op(bank: Any) -> Any:
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    op._actor_pool = MagicMock(spec=_ExperimentalActorPool)
    op._resource_bank = bank
    op._name = "op"
    op._additional_split_factor = None
    # Task 7, the failed task in these tests, ran on FAILED_ACTOR.
    op._task_ray_id = {7: "task-7"}
    op._actor_id_for_task = lambda task_index: FAILED_ACTOR
    op._kept_input_block_ids = {}
    op._actor_pull_budget = MagicMock(return_value=_budget(1000, 100))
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


def _ops(*, charged_to=None, producer_actors=(), consumer_actors=()):
    """A producer and a consumer sharing a bank. Each input is charged to
    ``charged_to``; each operator has the given running actors on NODE."""
    bank = MagicMock()
    bank.producer_actor_id.return_value = charged_to
    bank.can_charge_actor.return_value = True
    producer, consumer = _op(bank), _op(bank)
    for op, actors in ((producer, producer_actors), (consumer, consumer_actors)):
        op.actor_pool.running_actor_ids_on_node.return_value = list(actors)
        op.actor_pool.has_actor.side_effect = lambda actor_id, a=actors: (actor_id in a)
    return bank, producer, consumer


@pytest.mark.parametrize(
    "case, expected_adopter",
    [
        # Cross-node: still charged to its producer, which is alive.
        ("cross_node", None),
        # Charged to a consumer actor that adopted it for an earlier re-run.
        ("cross_node_adopted_by_consumer", None),
        # Orphan: a producer actor on its node adopts it.
        ("orphan_producer_on_node", PRODUCER),
        # Orphan with no producer actor on its node: a consumer actor adopts.
        ("orphan_consumer_on_node", CONSUMER),
    ],
)
def test_kept_inputs(case, expected_adopter):
    bank, producer, consumer = _ops(
        charged_to={
            "cross_node": PRODUCER,
            "cross_node_adopted_by_consumer": CONSUMER,
        }.get(case),
        producer_actors=[PRODUCER] if case != "orphan_consumer_on_node" else [],
        consumer_actors=[CONSUMER],
    )
    alive = _alive_input(0)

    (kept,) = _chargeable_inputs([alive], consumer, producer, 7)

    assert (kept.dependency, kept.bundle, kept.adopter) == (
        alive.dependency,
        alive.bundle,
        expected_adopter,
    )
    assert kept.adopter_op is {PRODUCER: producer, CONSUMER: consumer}.get(
        expected_adopter
    )


@pytest.mark.parametrize(
    "case",
    [
        # Charged to an actor that is gone from both pools.
        "charged_actor_gone",
        # Orphan with no actor on its node.
        "orphan_nobody",
        # Orphan with no node recorded.
        "orphan_no_node_id",
        # Only the actor that ran the failed task could adopt: it may be dead.
        "orphan_only_failed_tasks_actor",
    ],
)
def test_inputs_not_kept(case):
    _, producer, consumer = _ops(
        charged_to="gone-actor" if case == "charged_actor_gone" else None,
        producer_actors=[],
        consumer_actors=(
            [FAILED_ACTOR] if case == "orphan_only_failed_tasks_actor" else []
        ),
    )
    alive = _alive_input(0, node=None if case == "orphan_no_node_id" else NODE)

    assert _chargeable_inputs([alive], consumer, producer, 7) == []


@pytest.mark.parametrize("adopter_side", ["producer", "consumer"])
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
def test_adopters_keep_output_budget_to_spare(
    adopter_side, bytes_to_read, blocks_to_read, num_kept
):
    """The same budget rule applies to producer and consumer actors. Blocks
    assigned earlier in the same call count against the budget too."""
    _, producer, consumer = _ops(
        producer_actors=[PRODUCER] if adopter_side == "producer" else [],
        consumer_actors=[CONSUMER],
    )
    adopter_op = producer if adopter_side == "producer" else consumer
    adopter_op._actor_pull_budget.return_value = _budget(bytes_to_read, blocks_to_read)
    if adopter_side == "producer":
        # Leave the consumer no room, so only producer adoption is measured.
        consumer._actor_pull_budget.return_value = _budget(0, 0)

    kept = _chargeable_inputs(
        [_alive_input(index) for index in range(3)], consumer, producer, 7
    )

    assert len(kept) == num_kept


def test_kept_inputs_stay_in_input_order():
    """Inputs charged to a live actor and adopted orphans come back in the
    order of the task's input."""
    bank, producer, consumer = _ops(
        producer_actors=[PRODUCER], consumer_actors=[CONSUMER]
    )
    alive = [_alive_input(index) for index in range(3)]
    bank.producer_actor_id.side_effect = lambda ref: (
        PRODUCER if ref is alive[1].bundle.blocks[0].ref else None
    )

    kept = _chargeable_inputs(alive, consumer, producer, 7)

    assert [k.dependency for k in kept] == [a.dependency for a in alive]


def test_choosing_kept_inputs_changes_nothing():
    """Nothing is charged until the kept inputs are committed."""
    bank, producer, consumer = _ops(producer_actors=[PRODUCER])

    _chargeable_inputs([_alive_input(0)], consumer, producer, 7)

    assert consumer._kept_input_block_ids == {}
    bank.adopt_orphan_block.assert_not_called()


def test_commit_adopts_orphans_and_records_kept_inputs():
    bank, producer, consumer = _ops(producer_actors=[PRODUCER])
    orphan, charged = _alive_input(0), _alive_input(1)
    kept = [
        KeptInput(orphan.dependency, orphan.bundle, PRODUCER, producer),
        charged,
    ]

    consumer.commit_kept_inputs(7, kept)

    (entry,) = orphan.bundle.blocks
    bank.adopt_orphan_block.assert_called_once_with(
        op=producer, ref=entry.ref, bm=entry.metadata, actor_id=PRODUCER
    )
    assert consumer._kept_input_block_ids[7] == {k.block_id for k in kept}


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
    consumer._kept_input_block_ids[7] = {kept.block_id}

    consumer._on_task_done(inputs, 7, None, actor_to_return=MagicMock())

    assert [c.kwargs["input_ref"] for c in bank.on_block_consumed.call_args_list] == [
        released.bundle.blocks[0].ref
    ]
    assert consumer._kept_input_block_ids == {}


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
