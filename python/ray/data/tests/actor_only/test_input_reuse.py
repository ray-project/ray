"""Which live inputs of a failed task its re-run reuses, and how the actor-only
operators withhold, release and keep them charged."""
import sys
from typing import Any, Dict, List, Optional, cast
from unittest.mock import MagicMock

import pytest

import ray
from ray.data._internal.execution.interfaces import RefBundle
from ray.data._internal.execution.interfaces.physical_operator import TaskPullRequest
from ray.data._internal.execution.interfaces.ref_bundle import (
    BlockEntry,
    ReconstructionStamp,
)
from ray.data._internal.execution.lineage_tracker import (
    LineageTracker,
    ParentBlockOutput,
)
from ray.data._internal.experimental.execution import task_input_reuse
from ray.data._internal.experimental.execution.bundle_queue import (
    DrainingActorPriorityBundleQueue,
)
from ray.data._internal.experimental.execution.operators.actor_pool import (
    _ExperimentalActorPool,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
)
from ray.data._internal.experimental.execution.task_input_reuse import (
    ReusedInput,
    _alive_inputs,
    _chargeable_inputs,
    select_reused_inputs,
)
from ray.data.block import BlockMetadata
from ray.exceptions import ActorDiedError, ObjectLostError, RayTaskError

NODE = "node-A"
PRODUCER = "producer-actor"
OTHER_PRODUCER = "other-producer-actor"
# The consumer's failed task, and its three inputs: one output of each of
# three producer tasks.
CHILD = "Q:0"
SLOTS = [ParentBlockOutput(f"P:{index}", 0) for index in range(3)]


def _op(op_id: str, bank: Any, tracker: Optional[LineageTracker]) -> Any:
    """An operator with only the state the reuse and release paths touch."""
    op = cast(Any, object.__new__(ExperimentalActorPoolMapOperator))
    op._id = op_id
    op._name = op_id
    op._actor_pool = MagicMock(spec=_ExperimentalActorPool)
    op._actor_pool.output_pull_budget.return_value = TaskPullRequest(
        bytes_to_read=1000, blocks_to_read=100
    )
    op._resource_bank = bank
    op._lineage_tracker = tracker
    op._metrics = MagicMock()
    op._output_queue = DrainingActorPriorityBundleQueue()
    op._task_ray_id = {}
    op._withheld_producer = {}
    op._reconstruction_outputs = {}
    op._batched_plans = {}
    op._queued_input_block_ids = {}
    op._has_external_consumer = False
    op._input_dependencies = []
    op._output_dependencies = []
    return op


def _ops(tracker: Optional[LineageTracker] = None, *, charged_to=PRODUCER):
    """A producer ``P`` feeding a consumer ``Q``. The bank charges every
    input to ``charged_to``, an actor of the producer's pool on NODE."""
    bank = MagicMock()
    bank.producer_actor_id.return_value = charged_to
    bank.can_charge_actor.return_value = True
    producer, consumer = _op("P", bank, tracker), _op("Q", bank, tracker)
    producer._output_dependencies = [consumer]
    consumer._input_dependencies = [producer]
    producer.actor_pool.running_actor_ids_on_node.return_value = [PRODUCER]
    producer.actor_pool.has_actor.side_effect = lambda actor_id: actor_id in (
        PRODUCER,
        OTHER_PRODUCER,
    )
    return bank, producer, consumer


def _input(index: int, *, node: Optional[str] = NODE) -> ReusedInput:
    meta = BlockMetadata(
        num_rows=1,
        size_bytes=8,
        exec_stats=None,
        input_files=None,
        node_id=cast(str, node),
    )
    return ReusedInput(
        slot=SLOTS[index],
        bundle=RefBundle(
            blocks=(BlockEntry(cast(Any, ray.ObjectRef.from_random()), meta),),
            schema=None,
            owns_blocks=True,
        ),
    )


def _whole_input(inputs: List[ReusedInput]) -> RefBundle:
    return RefBundle(
        blocks=tuple(entry for i in inputs for entry in i.bundle.blocks),
        schema=None,
        owns_blocks=True,
    )


def _record_first_run(tracker: LineageTracker) -> None:
    """Record three producer tasks that each fed one output to ``CHILD``,
    which is still running."""
    for slot in SLOTS:
        tracker.register_task_submission(slot.parent_lineage_task_id, [])
        tracker.register_block_queued(slot.parent_lineage_task_id, 0)
        tracker.register_task_complete(slot.parent_lineage_task_id, num_outputs=1)
    tracker.register_task_submission(CHILD, SLOTS)


def _lost_error(ref_hex: str = ray.ObjectRef.nil().hex()) -> ObjectLostError:
    return ObjectLostError(ref_hex, None, "injected by test")


# --- Which live inputs an actor can stay charged for ---


@pytest.mark.parametrize(
    "charged_to, expected_adopter",
    [
        # Cross-node: still charged to its producer actor, which is alive.
        pytest.param(PRODUCER, None, id="charged_to_live_producer"),
        # Orphan: a producer actor on its node adopts it.
        pytest.param(None, PRODUCER, id="orphan_adopted"),
    ],
)
def test_live_input_is_reused(charged_to, expected_adopter):
    _, producer, _ = _ops(charged_to=charged_to)
    alive = _input(0)

    assert _chargeable_inputs([alive], producer) == [
        ReusedInput(alive.slot, alive.bundle, expected_adopter)
    ]


@pytest.mark.parametrize(
    "charged_to, actors_on_node, node",
    [
        pytest.param("gone-actor", [PRODUCER], NODE, id="charged_actor_gone"),
        pytest.param(None, [], NODE, id="orphan_no_running_producer_actor"),
        pytest.param(None, [PRODUCER], None, id="orphan_no_node_id"),
    ],
)
def test_live_input_no_actor_can_be_charged_for_is_rebuilt(
    charged_to, actors_on_node, node
):
    _, producer, _ = _ops(charged_to=charged_to)
    producer.actor_pool.running_actor_ids_on_node.return_value = actors_on_node

    assert _chargeable_inputs([_input(0, node=node)], producer) == []


@pytest.mark.parametrize(
    "bytes_to_read, blocks_to_read, num_reused",
    [
        # Each block is 8 bytes. The actor must still be able to pull after
        # adopting: strictly more budget than what it adopts, in bytes and
        # blocks, with earlier blocks of the batch counted.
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
    _, producer, _ = _ops(charged_to=None)
    producer.actor_pool.output_pull_budget.return_value = TaskPullRequest(
        bytes_to_read=bytes_to_read, blocks_to_read=blocks_to_read
    )

    reused = _chargeable_inputs([_input(index) for index in range(3)], producer)

    assert len(reused) == num_reused


def test_reused_inputs_stay_in_input_order_and_nothing_is_charged_yet():
    """Inputs still charged to a producer actor and adopted orphans come back
    in the order of the task's input. Choosing them adopts nothing."""
    bank, producer, _ = _ops()
    alive = [_input(index) for index in range(3)]
    bank.producer_actor_id.side_effect = lambda ref: (
        PRODUCER if ref is alive[1].bundle.blocks[0].ref else None
    )

    reused = _chargeable_inputs(alive, producer)

    assert [r.slot for r in reused] == SLOTS
    bank.adopt_orphan_block.assert_not_called()


def test_input_named_by_the_error_is_not_alive_even_if_located(monkeypatch):
    """A location lookup can be stale: the input the error names is rebuilt
    even though the lookup reports a copy on its primary node."""
    inputs = [_input(index) for index in range(3)]
    monkeypatch.setattr(
        task_input_reuse,
        "get_local_object_locations",
        lambda refs: {ref: {"node_ids": [NODE]} for ref in refs},
    )
    lost_id = cast(Any, inputs[2].bundle.blocks[0].ref).hex()

    alive = _alive_inputs(_whole_input(inputs), SLOTS, _lost_error(lost_id))

    assert [a.slot for a in alive] == SLOTS[:2]


# --- Whether to reuse at all ---


def _select(
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    *,
    lost: frozenset = frozenset(),
    served_plan_ids: frozenset = frozenset(),
    held_plan: Optional[str] = None,
):
    """Select the reused inputs of ``CHILD``, whose three inputs are on NODE
    except the ones at the indices in ``lost``.

    Args:
        monkeypatch: Patches the location lookup.
        error: The child's error.
        lost: Indices of the inputs no node has.
        served_plan_ids: The plans the failed attempt served.
        held_plan: A plan under which the producer already withholds a
            rebuild of the second input, if any.

    Returns:
        The selection, the location lookup mock and the inputs.
    """
    tracker = LineageTracker()
    _record_first_run(tracker)
    _, producer, consumer = _ops(tracker)
    inputs = [_input(index) for index in range(3)]
    if held_plan is not None:
        producer._reconstruction_outputs[held_plan] = {SLOTS[1]: inputs[1].bundle}
    consumer._metrics.running_task_inputs.return_value = _whole_input(inputs)

    def locations(refs: List[Any]) -> Dict[Any, Dict[str, List[str]]]:
        return {
            ref: {"node_ids": [] if index in lost else [NODE]}
            for index, ref in enumerate(refs)
        }

    lookup = MagicMock(side_effect=locations)
    monkeypatch.setattr(task_input_reuse, "get_local_object_locations", lookup)
    task = MagicMock(lineage_task_id=CHILD, reconstruction_plan_ids=served_plan_ids)
    task.task_index.return_value = 0
    selection = select_reused_inputs(
        op=consumer, task=task, lineage_tracker=tracker, error=error
    )
    return selection, lookup, inputs


@pytest.mark.parametrize(
    "error, lost, expected_reused",
    [
        pytest.param(_lost_error(), {0}, [1, 2], id="lost_input_rebuilt"),
        pytest.param(ActorDiedError(), set(), [0, 1, 2], id="own_actor_died"),
    ],
)
def test_selects_live_inputs(monkeypatch, error, lost, expected_reused):
    selection, _, inputs = _select(monkeypatch, error, lost=frozenset(lost))

    assert selection is not None
    assert selection.slots == tuple(SLOTS)
    assert [r.bundle for r in selection.reused_inputs] == [
        inputs[index].bundle for index in expected_reused
    ]


@pytest.mark.parametrize(
    "error",
    [
        # Every input is alive but the error is a read failure: one of them
        # holds it, and nothing says which.
        pytest.param(_lost_error(), id="read_failure_all_located"),
        # A producer's death, wrapped in the input that holds it.
        pytest.param(
            RayTaskError("fn", "tb", ActorDiedError()), id="wrapped_producer_death"
        ),
    ],
)
def test_ambiguous_error_reuses_nothing(monkeypatch, error):
    selection, _, _ = _select(monkeypatch, error)

    assert selection is None


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param(
            {"served_plan_ids": frozenset({"plan_a", "plan_b"})}, id="several_plans"
        ),
        pytest.param({"held_plan": CHILD}, id="rebuild_already_withheld"),
    ],
)
def test_declined_reuse_looks_up_no_location(monkeypatch, kwargs):
    selection, lookup, _ = _select(monkeypatch, ActorDiedError(), **kwargs)

    assert selection is None
    lookup.assert_not_called()


# --- Handing the reused inputs to the producer ---


def _hand_off(reused: List[ReusedInput]):
    """Register ``CHILD``'s failure with ``reused`` inputs and hand them to
    the producer, as the executor does right before the abort.

    Args:
        reused: The inputs the child's re-run reuses.

    Returns:
        The bank, the producer, the consumer, the tracker, the plan and
        whether the child was released.
    """
    tracker = LineageTracker()
    _record_first_run(tracker)
    bank, producer, consumer = _ops(tracker)
    _, plan = tracker.register_task_failed(
        CHILD, reused_inputs={r.slot for r in reused}
    )
    released = producer.withhold_reused_inputs(plan, CHILD, SLOTS, reused)
    return bank, producer, consumer, tracker, plan, released


def test_partly_reused_input_waits_withheld_in_the_producer():
    """Two of three inputs are reused: the producer withholds them, charged
    and attributed to their actors, and releases nothing until the lost one is
    rebuilt."""
    orphan, charged = _input(0), _input(2)
    reused = [ReusedInput(orphan.slot, orphan.bundle, OTHER_PRODUCER), charged]

    bank, producer, _, _, plan, released = _hand_off(reused)

    assert not released
    assert not producer._output_queue.has_next()
    assert producer._reconstruction_outputs == {
        plan: {orphan.slot: orphan.bundle, charged.slot: charged.bundle}
    }
    (orphan_entry,) = orphan.bundle.blocks
    bank.adopt_orphan_block.assert_called_once_with(
        ref=orphan_entry.ref, bm=orphan_entry.metadata, actor_id=OTHER_PRODUCER
    )
    assert [c.kwargs["ref"] for c in bank.on_output_withheld.call_args_list] == [
        r.bundle.blocks[0].ref for r in reused
    ]
    assert producer._withheld_producer == {
        orphan.block_id: OTHER_PRODUCER,
        charged.block_id: PRODUCER,
    }


def test_wholly_reused_input_is_released_at_once():
    """Every input is reused: the producer releases them at once as the
    child's stamped re-run, with no producing task to key it by, and records
    it as the consumer's queued re-run so a later plan can join it."""
    reused = [_input(index) for index in range(3)]

    bank, producer, consumer, tracker, plan, released = _hand_off(reused)

    assert released
    bundle = producer._output_queue.get_next()
    assert not producer._output_queue.has_next()
    assert bundle.block_refs == [r.bundle.blocks[0].ref for r in reused]
    assert bundle.reconstruction_stamp == ReconstructionStamp(CHILD, frozenset({plan}))
    assert producer._reconstruction_outputs == {}
    assert producer._withheld_producer == {}
    assert [c.kwargs["ref"] for c in bank.on_output_released.call_args_list] == [
        r.bundle.blocks[0].ref for r in reused
    ]
    assert consumer._queued_input_block_ids == {
        CHILD: frozenset(r.block_id for r in reused)
    }
    assert consumer.join_queued_reconstruction_task(CHILD, {"later_plan"})
    # The plan owes the child nothing more: its re-run is queued.
    for slot in SLOTS:
        assert tracker.get_pending_children(slot.parent_lineage_task_id, plan) == {}


def test_aborted_task_leaves_inputs_a_queued_or_withheld_rerun_needs_charged():
    """The failed attempt's abort stops charging only the inputs that neither
    a queued re-run of the task holds nor its producer still withholds."""
    bank, producer, consumer = _ops()
    queued, withheld, released = _input(0), _input(1), _input(2)
    consumer._queued_input_block_ids[CHILD] = frozenset({queued.block_id})
    producer._reconstruction_outputs["plan_b"] = {withheld.slot: withheld.bundle}
    consumer._task_ray_id[7] = "task-7"

    consumer._on_task_done(
        _whole_input([queued, withheld, released]),
        7,
        None,
        actor_to_return=MagicMock(),
    )

    assert [c.kwargs["input_ref"] for c in bank.on_block_consumed.call_args_list] == [
        released.bundle.blocks[0].ref
    ]


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
