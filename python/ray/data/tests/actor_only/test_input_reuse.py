"""Which surviving inputs of a failed task the actor-only operator keeps for the
task's re-run, and how the bank keeps them charged meanwhile."""
import sys
from typing import Any, Optional, cast
from unittest.mock import MagicMock

import pytest

import ray
from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.execution.interfaces.ref_bundle import BlockEntry
from ray.data._internal.execution.lineage_tracker import ParentBlockOutput
from ray.data._internal.execution.operators.lineage_reconstruction_mixin import (
    SurvivingInput,
)
from ray.data._internal.experimental.execution.operators.actor_pool import (
    _ExperimentalActorPool,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
)
from ray.data.block import BlockMetadata

NODE = "node-A"
PRODUCER = "producer-actor"


def _op(bank: Any) -> Any:
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    op._actor_pool = MagicMock(spec=_ExperimentalActorPool)
    op._resource_bank = bank
    op._name = "op"
    op._additional_split_factor = None
    op._task_ray_id = {}
    op._kept_input_refs = {}
    op._withheld_producer = {}
    op._queued_input_block_ids = {}
    op._reconstruction_outputs = {}
    op._input_dependencies = []
    return op


def _survivor(index: int, *, node: Optional[str] = NODE) -> SurvivingInput:
    meta = BlockMetadata(
        num_rows=1,
        size_bytes=8,
        exec_stats=None,
        input_files=None,
        node_id=cast(str, node),
    )
    return SurvivingInput(
        dependency=ParentBlockOutput(f"seed:{index}", 0),
        bundle=RefBundle(
            blocks=(BlockEntry(cast(Any, ray.ObjectRef.from_random()), meta),),
            schema=None,
            owns_blocks=True,
        ),
        node_ids=frozenset({NODE}),
    )


@pytest.mark.parametrize(
    "case, kept, adopted",
    [
        # Cross-node: still charged to its producer, which is alive.
        ("cross_node", True, False),
        ("cross_node_producer_gone", False, False),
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
    survivor = (
        _survivor(0, node=None) if case == "same_node_no_node_id" else _survivor(0)
    )

    claims = consumer.claim_surviving_inputs(
        task_index=7, survivors=[survivor], producer_op=producer
    )

    expected_adopter = PRODUCER if adopted else None
    assert [(c.survivor, c.adopter) for c in claims] == (
        [(survivor, expected_adopter)] if kept else []
    )
    consumer.commit_claimed_inputs(7, claims, producer)
    (entry,) = survivor.bundle.blocks
    ref: Any = entry.ref
    if adopted:
        bank.adopt_block.assert_called_once_with(
            op=producer, ref=ref, bm=entry.metadata, actor_id=PRODUCER
        )
    else:
        bank.adopt_block.assert_not_called()
    assert consumer._kept_input_refs[7] == ({ref.hex()} if kept else set())


def test_claim_alone_keeps_nothing():
    """A claim changes nothing until it is committed."""
    bank = MagicMock()
    bank.producer_actor_id.return_value = None
    bank.can_charge_actor.return_value = True
    consumer, producer = _op(bank), _op(bank)
    producer.actor_pool.running_actor_ids_on_node.return_value = [PRODUCER]

    consumer.claim_surviving_inputs(
        task_index=7, survivors=[_survivor(0)], producer_op=producer
    )

    assert 7 not in consumer._kept_input_refs
    bank.adopt_block.assert_not_called()


def test_aborted_task_leaves_kept_inputs_charged():
    """The abort of a task whose claim was committed releases only the inputs
    it doesn't keep."""
    bank = MagicMock()
    consumer = _op(bank)
    kept, released = _survivor(0), _survivor(1)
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
    queued, withheld, released = _survivor(0), _survivor(1), _survivor(2)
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
    survivors = [_survivor(0), _survivor(1)]

    producer._on_reused_inputs_withheld([s.bundle for s in survivors])

    refs = [s.bundle.blocks[0].ref for s in survivors]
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
    producer._reused_reconstruction_inputs = {plan: {deps[0]: "C"}}

    assert producer._missing_parent_tasks(plan, {deps[0]: _survivor(0).bundle}) == {
        "S1"
    }


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
