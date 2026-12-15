"""Which live inputs of a failed task its re-run reuses, and how the
actor-only operators keep them charged meanwhile."""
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
    ReusedInput,
    _chargeable_inputs,
)
from ray.data.block import BlockMetadata

NODE = "node-A"
PRODUCER = "producer-actor"


def _budget(bytes_to_read: float, blocks_to_read: float) -> TaskPullRequest:
    return TaskPullRequest(bytes_to_read=bytes_to_read, blocks_to_read=blocks_to_read)


def _op(bank: Any) -> Any:
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    op._actor_pool = MagicMock(spec=_ExperimentalActorPool)
    op._resource_bank = bank
    op._name = "op"
    op._additional_split_factor = None
    # Task 7 is the failed task in these tests.
    op._task_ray_id = {7: "task-7"}
    op._reused_input_block_ids = {}
    op._actor_pull_budget = MagicMock(return_value=_budget(1000, 100))
    op._withheld_producer = {}
    op._queued_input_block_ids = {}
    op._reconstruction_outputs = {}
    op._input_dependencies = []
    return op


def _alive_input(index: int, *, node: Optional[str] = NODE) -> ReusedInput:
    meta = BlockMetadata(
        num_rows=1,
        size_bytes=8,
        exec_stats=None,
        input_files=None,
        node_id=cast(str, node),
    )
    return ReusedInput(
        dependency=ParentBlockOutput(f"seed:{index}", 0),
        bundle=RefBundle(
            blocks=(BlockEntry(cast(Any, ray.ObjectRef.from_random()), meta),),
            schema=None,
            owns_blocks=True,
        ),
    )


def _producer(*, charged_to=None, actors=()):
    """A producer operator whose bank charges each input to ``charged_to``,
    with the given running actors on NODE."""
    bank = MagicMock()
    bank.producer_actor_id.return_value = charged_to
    bank.can_charge_actor.return_value = True
    producer = _op(bank)
    producer.actor_pool.running_actor_ids_on_node.return_value = list(actors)
    producer.actor_pool.has_actor.side_effect = lambda actor_id: actor_id in actors
    return bank, producer


@pytest.mark.parametrize(
    "charged_to, expected_adopter",
    [
        # Cross-node: still charged to its producer actor, which is alive.
        (PRODUCER, None),
        # Orphan: a producer actor on its node adopts it.
        (None, PRODUCER),
    ],
)
def test_reused_inputs(charged_to, expected_adopter):
    _, producer = _producer(charged_to=charged_to, actors=[PRODUCER])
    alive = _alive_input(0)

    (reused,) = _chargeable_inputs([alive], producer)

    assert (reused.dependency, reused.bundle, reused.adopter) == (
        alive.dependency,
        alive.bundle,
        expected_adopter,
    )


@pytest.mark.parametrize(
    "case",
    [
        # Charged to an actor that is not in the producer's pool.
        "charged_actor_gone",
        # Orphan with no producer actor on its node.
        "orphan_nobody",
        # Orphan with no node recorded.
        "orphan_no_node_id",
    ],
)
def test_inputs_not_reused(case):
    _, producer = _producer(
        charged_to="gone-actor" if case == "charged_actor_gone" else None,
        actors=[] if case == "orphan_nobody" else [PRODUCER],
    )
    alive = _alive_input(0, node=None if case == "orphan_no_node_id" else NODE)

    assert _chargeable_inputs([alive], producer) == []


@pytest.mark.parametrize(
    "bytes_to_read, blocks_to_read, num_reused",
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
    bytes_to_read, blocks_to_read, num_reused
):
    """Blocks assigned earlier in the same call count against the budget."""
    _, producer = _producer(actors=[PRODUCER])
    producer._actor_pull_budget.return_value = _budget(bytes_to_read, blocks_to_read)

    reused = _chargeable_inputs([_alive_input(index) for index in range(3)], producer)

    assert len(reused) == num_reused


def test_reused_inputs_stay_in_input_order():
    """Inputs still charged to a producer actor and adopted orphans come back
    in the order of the task's input."""
    bank, producer = _producer(actors=[PRODUCER])
    alive = [_alive_input(index) for index in range(3)]
    bank.producer_actor_id.side_effect = lambda ref: (
        PRODUCER if ref is alive[1].bundle.blocks[0].ref else None
    )

    reused = _chargeable_inputs(alive, producer)

    assert [r.dependency for r in reused] == [a.dependency for a in alive]


def test_choosing_reused_inputs_changes_nothing():
    """Nothing is charged until the reused inputs are committed."""
    bank, producer = _producer(actors=[PRODUCER])

    _chargeable_inputs([_alive_input(0)], producer)

    bank.adopt_orphan_block.assert_not_called()


def test_commit_adopts_orphans_and_records_reused_inputs():
    bank = MagicMock()
    consumer = _op(bank)
    orphan, charged = _alive_input(0), _alive_input(1)
    reused = [ReusedInput(orphan.dependency, orphan.bundle, PRODUCER), charged]

    consumer.commit_reused_inputs(7, reused)

    (entry,) = orphan.bundle.blocks
    bank.adopt_orphan_block.assert_called_once_with(
        ref=entry.ref, bm=entry.metadata, actor_id=PRODUCER
    )
    assert consumer._reused_input_block_ids[7] == {r.block_id for r in reused}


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


def test_aborted_task_leaves_reused_inputs_charged():
    """The abort of a task whose reused inputs were committed releases only
    the other inputs."""
    bank = MagicMock()
    consumer = _op(bank)
    reused, released = _alive_input(0), _alive_input(1)
    inputs = RefBundle(
        blocks=reused.bundle.blocks + released.bundle.blocks,
        schema=None,
        owns_blocks=True,
    )
    consumer._task_ray_id[7] = "task-7"
    consumer._reused_input_block_ids[7] = {reused.block_id}

    consumer._on_task_done(inputs, 7, None, actor_to_return=MagicMock())

    assert [c.kwargs["input_ref"] for c in bank.on_block_consumed.call_args_list] == [
        released.bundle.blocks[0].ref
    ]
    assert consumer._reused_input_block_ids == {}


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


def test_withheld_reused_inputs_are_marked_in_the_bank():
    bank = MagicMock()
    bank.producer_actor_id.return_value = PRODUCER
    producer = _op(bank)
    producer.actor_pool.has_actor.return_value = True
    producer.owns_data_task = lambda lineage_task_id: True
    reused = [_alive_input(0), _alive_input(1)]

    producer.withhold_reused_inputs("plan_a", reused)

    assert producer.withholds_any("plan_a", [reused[1].dependency])
    assert not producer.withholds_any("plan_b", [reused[1].dependency])
    refs = [r.bundle.blocks[0].ref for r in reused]
    assert [c.kwargs["ref"] for c in bank.on_output_withheld.call_args_list] == refs
    # The withheld-deadlock check finds the actor each one is charged to.
    assert producer._withheld_producer == {
        cast(Any, ref).hex(): PRODUCER for ref in refs
    }


def test_deadlock_check_sees_the_rebuild_a_reused_input_waits_on():
    """A plan that holds only a reused input still waits on the lost input's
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
