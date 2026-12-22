"""Which inputs of a failed task its retry reuses, and how the actor-only
operators withhold, release and keep them charged."""
import sys
from types import SimpleNamespace
from typing import AbstractSet, Any, Dict, List, Optional, cast
from unittest.mock import MagicMock

import pytest

import ray
from ray.data._internal.execution import util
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
from ray.data._internal.experimental.execution.bundle_queue import (
    DrainingActorPriorityBundleQueue,
)
from ray.data._internal.experimental.execution.operators.actor_pool import (
    _ExperimentalActorPool,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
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
# Each test input block's size.
BLOCK_BYTES = 8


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
    op._inputs_reused_on_abort = {}
    op._data_tasks = {}
    op._reconstruction_outputs = {}
    op._batched_plans = {}
    op._queued_input_block_ids = {}
    op._has_external_consumer = False
    op._input_dependencies = []
    op._output_dependencies = []
    return op


def _first_run() -> LineageTracker:
    """A tracker that recorded three producer tasks each feeding one output to
    ``CHILD``, which is running."""
    tracker = LineageTracker()
    for slot in SLOTS:
        tracker.register_task_submission(slot.parent_lineage_task_id, [])
        tracker.register_block_queued(slot.parent_lineage_task_id, 0)
        tracker.register_task_complete(slot.parent_lineage_task_id, num_outputs=1)
    tracker.register_task_submission(CHILD, SLOTS)
    return tracker


def _block(*, node: Optional[str] = NODE) -> BlockEntry:
    meta = BlockMetadata(
        num_rows=1,
        size_bytes=BLOCK_BYTES,
        exec_stats=None,
        input_files=None,
        node_id=cast(str, node),
    )
    return BlockEntry(cast(Any, ray.ObjectRef.from_random()), meta)


# ``CHILD``'s input: one block per slot.
_BLOCKS = [_block() for _ in SLOTS]


def _ops(
    tracker: Optional[LineageTracker] = None,
    *,
    charged_to: Optional[str] = PRODUCER,
    num_input_blocks: int = len(SLOTS),
):
    """A producer ``P`` feeding a consumer ``Q``, whose task 0 is ``CHILD``
    on the first ``num_input_blocks`` blocks. The bank charges every block to
    ``charged_to``, an actor of the producer's pool on NODE.

    Args:
        tracker: The lineage tracker both operators use.
        charged_to: The actor the bank charges every block to, or None.
        num_input_blocks: How many blocks ``CHILD``'s input has.

    Returns:
        The bank, the producer and the consumer.
    """
    bank = MagicMock()
    bank.producer_actor_id.return_value = charged_to
    bank.can_charge_actor.return_value = True
    producer, consumer = _op("P", bank, tracker), _op("Q", bank, tracker)
    producer._output_dependencies = [consumer]
    consumer._input_dependencies = [producer]
    consumer._data_tasks[0] = SimpleNamespace(
        lineage_task_id=CHILD, reconstruction_plan_ids=frozenset()
    )
    consumer._metrics.running_task_inputs.return_value = RefBundle(
        blocks=tuple(_BLOCKS[:num_input_blocks]), schema=None, owns_blocks=True
    )
    producer.actor_pool.serving_actor_ids_on_node.return_value = [PRODUCER]
    producer.actor_pool.has_actor.side_effect = lambda actor_id: actor_id in (
        PRODUCER,
        OTHER_PRODUCER,
    )
    return bank, producer, consumer


def _locate(
    monkeypatch: pytest.MonkeyPatch, *, lost: AbstractSet[int] = frozenset()
) -> None:
    """Report every looked-up block on NODE, except the ones at ``lost``.

    Args:
        monkeypatch: Patches the location lookup.
        lost: Indices of the blocks no node has.
    """

    def locations(refs: List[Any]) -> Dict[Any, Dict[str, List[str]]]:
        return {
            ref: {"node_ids": [] if index in lost else [NODE]}
            for index, ref in enumerate(refs)
        }

    monkeypatch.setattr(util, "get_local_object_locations", locations)


def _lost_error(ref_hex: str = ray.ObjectRef.nil().hex()) -> ObjectLostError:
    return ObjectLostError(ref_hex, None, "injected by test")


# --- Which inputs are alive ---


@pytest.mark.parametrize(
    "error, lost, num_input_blocks, expected_reused",
    [
        pytest.param(_lost_error(), {0}, 3, [1, 2], id="lost_input_rebuilt"),
        pytest.param(ActorDiedError(), set(), 3, [0, 1, 2], id="own_actor_died"),
        # A stale lookup still locates the input the error names.
        pytest.param(
            _lost_error(cast(Any, _BLOCKS[2].ref).hex()),
            set(),
            3,
            [0, 1],
            id="named_input_rebuilt_even_if_located",
        ),
        # Every input is located: nothing says which one is lost.
        pytest.param(_lost_error(), set(), 3, [], id="lost_input_not_found"),
        # A producer's death, stored in the input that holds it. An input
        # with no location is not necessarily that input.
        pytest.param(
            RayTaskError("fn", "tb", ActorDiedError()).as_instanceof_cause(),
            {0},
            3,
            [],
            id="wrapped_producer_death",
        ),
    ],
)
def test_reusable_inputs_of_failed_task(
    monkeypatch, error, lost, num_input_blocks, expected_reused
):
    _, producer, consumer = _ops(_first_run(), num_input_blocks=num_input_blocks)
    _locate(monkeypatch, lost=lost)

    reused = producer.claim_reusable_inputs(consumer.input_reuse_candidates(0), error)

    assert {slot: bundle.blocks for slot, bundle in reused.items()} == {
        SLOTS[index]: (_BLOCKS[index],) for index in expected_reused
    }


def test_seed_task_has_no_reuse_candidates():
    """A seed task's inputs come from the source, not from a task, so there
    is nothing to reuse."""
    tracker = LineageTracker()
    tracker.register_task_submission(CHILD, [])
    _, _, consumer = _ops(tracker)

    assert consumer.input_reuse_candidates(0) == {}


# --- Which actor stays charged for a live input ---


@pytest.mark.parametrize(
    "charged_to, serving_actors, node, expected_actor",
    [
        # Cross-node: still charged to its producer actor, which is alive.
        pytest.param(PRODUCER, [], NODE, PRODUCER, id="charged_to_live_producer"),
        pytest.param("gone-actor", [PRODUCER], NODE, None, id="charged_actor_gone"),
        # Orphan: a serving producer actor on its node adopts it.
        pytest.param(None, [PRODUCER], NODE, PRODUCER, id="orphan_adopted"),
        pytest.param(None, [], NODE, None, id="orphan_no_serving_actor"),
        pytest.param(None, [PRODUCER], None, None, id="orphan_no_node_id"),
    ],
)
def test_live_input_stays_charged_to_a_live_or_adopting_actor(
    charged_to, serving_actors, node, expected_actor
):
    _, producer, _ = _ops(charged_to=charged_to)
    producer.actor_pool.serving_actor_ids_on_node.return_value = serving_actors

    assert producer._actors_to_charge([_block(node=node)]) == [expected_actor]


@pytest.mark.parametrize(
    "budgets, expected_adopters",
    [
        # An actor adopts only while it can still pull one more block after
        # it, with the blocks it adopted earlier counted.
        pytest.param({PRODUCER: (100, 10)}, [PRODUCER] * 3, id="room_for_all"),
        pytest.param(
            {PRODUCER: (2 * BLOCK_BYTES, 10)},
            [PRODUCER, None, None],
            id="bytes_bound",
        ),
        pytest.param({PRODUCER: (100, 1)}, [None] * 3, id="blocks_bound"),
        # Each orphan goes to the actor with the most bytes left.
        pytest.param(
            {PRODUCER: (20, 10), OTHER_PRODUCER: (18, 10)},
            [PRODUCER, OTHER_PRODUCER, PRODUCER],
            id="most_headroom_first",
        ),
    ],
)
def test_orphans_go_to_the_actor_with_the_most_output_budget(
    budgets, expected_adopters
):
    _, producer, _ = _ops(charged_to=None)
    producer.actor_pool.serving_actor_ids_on_node.return_value = sorted(budgets)
    producer.actor_pool.output_pull_budget.side_effect = lambda actor_id: (
        TaskPullRequest(
            bytes_to_read=budgets[actor_id][0], blocks_to_read=budgets[actor_id][1]
        )
    )

    assert producer._actors_to_charge(_BLOCKS) == expected_adopters


# --- Handing the reused inputs to the producer ---


def _claim(
    monkeypatch: pytest.MonkeyPatch,
    reused: List[int],
    *,
    orphans: AbstractSet[int] = frozenset(),
):
    """Have the producer claim the inputs at ``reused`` for ``CHILD``'s
    retry, as the executor does before registering the failure.

    Args:
        monkeypatch: Patches the location lookup.
        reused: Indices of the inputs the child's retry reuses.
        orphans: Indices of the inputs no actor is charged for, which
            ``OTHER_PRODUCER``, the only serving actor, adopts.

    Returns:
        The tracker, the bank, the producer, the consumer and the claimed
        inputs.
    """
    tracker = _first_run()
    bank, producer, consumer = _ops(tracker)
    charges = {
        entry.ref: None if index in orphans else PRODUCER
        for index, entry in enumerate(_BLOCKS)
    }
    bank.producer_actor_id.side_effect = lambda ref: charges[ref]
    bank.adopt_orphan_block.side_effect = lambda ref, bm, actor_id: (
        charges.__setitem__(ref, actor_id)
    )
    producer.actor_pool.serving_actor_ids_on_node.return_value = [OTHER_PRODUCER]
    _locate(monkeypatch)
    candidates = consumer.input_reuse_candidates(0)
    claimed = producer.claim_reusable_inputs(
        {SLOTS[index]: candidates[SLOTS[index]] for index in reused},
        ActorDiedError(),
    )
    assert list(claimed) == [SLOTS[index] for index in reused]
    return tracker, bank, producer, consumer, claimed


def _hand_off(
    monkeypatch: pytest.MonkeyPatch,
    reused: List[int],
    *,
    orphans: AbstractSet[int] = frozenset(),
):
    """Claim the inputs at ``reused`` (see ``_claim``), register ``CHILD``'s
    failure, and hand them to the producer, as the executor does right before
    the abort.

    Args:
        monkeypatch: Patches the location lookup.
        reused: Indices of the inputs the child's retry reuses.
        orphans: Indices of the inputs no actor is charged for.

    Returns:
        The bank, the producer, the consumer, the plan and whether the child
        was released.
    """
    tracker, bank, producer, consumer, claimed = _claim(
        monkeypatch, reused, orphans=orphans
    )
    _, plan = tracker.register_task_failed(CHILD, reused_inputs=set(claimed))
    released = consumer.withhold_inputs_for_retry(0, plan, claimed)
    return bank, producer, consumer, plan, released


def test_partly_reused_input_waits_withheld_in_the_producer(monkeypatch):
    """Two of three inputs are reused: the producer withholds them, charged
    and attributed to their actors, and releases nothing until the lost one is
    rebuilt."""
    bank, producer, _, plan, released = _hand_off(monkeypatch, [0, 2], orphans={0})

    assert not released
    assert not producer._output_queue.has_next()
    held = producer._reconstruction_outputs[plan]
    assert {slot: bundle.blocks for slot, bundle in held.items()} == {
        SLOTS[0]: (_BLOCKS[0],),
        SLOTS[2]: (_BLOCKS[2],),
    }
    bank.adopt_orphan_block.assert_called_once_with(
        ref=_BLOCKS[0].ref, bm=_BLOCKS[0].metadata, actor_id=OTHER_PRODUCER
    )
    assert producer._withheld_producer == {
        cast(Any, _BLOCKS[0].ref).hex(): OTHER_PRODUCER,
        cast(Any, _BLOCKS[2].ref).hex(): PRODUCER,
    }


def test_wholly_reused_input_is_released_at_once(monkeypatch):
    """Every input is reused: the producer releases them at once as the
    child's stamped retry, and records it as the consumer's queued retry so a
    later plan can join it."""
    _, producer, consumer, plan, released = _hand_off(monkeypatch, [0, 1, 2])

    assert released
    retry = producer._output_queue.get_next()
    assert not producer._output_queue.has_next()
    assert retry.block_refs == [entry.ref for entry in _BLOCKS]
    assert retry.reconstruction_stamp == ReconstructionStamp(CHILD, frozenset({plan}))
    assert producer._reconstruction_outputs == {}
    assert consumer._queued_input_block_ids == {
        CHILD: frozenset(cast(Any, entry.ref).hex() for entry in _BLOCKS)
    }
    assert consumer.join_queued_reconstruction_task(CHILD, {"later_plan"})


def test_aborted_task_leaves_its_reused_inputs_charged(monkeypatch):
    """The failed attempt's abort stops charging only the inputs its retry
    doesn't reuse."""
    bank, _, consumer, _, _ = _hand_off(monkeypatch, [0, 2])
    consumer._task_ray_id[0] = "task-0"

    consumer._on_task_done(
        consumer._metrics.running_task_inputs.return_value,
        0,
        None,
        actor_to_return=MagicMock(),
    )

    assert [c.kwargs["input_ref"] for c in bank.on_block_consumed.call_args_list] == [
        _BLOCKS[1].ref
    ]
    assert consumer._inputs_reused_on_abort == {}


def test_abort_without_hand_off_releases_adopted_inputs(monkeypatch):
    """Reconstruction can fail to start after the producer claimed the inputs
    and adopted an orphan. The abort then stops charging every input,
    the adopted one included, so the adoption doesn't leak."""
    bank, _, consumer = _claim(monkeypatch, [0, 2], orphans={0})[1:4]
    consumer._task_ray_id[0] = "task-0"
    bank.adopt_orphan_block.assert_called_once()

    consumer._on_task_done(
        consumer._metrics.running_task_inputs.return_value,
        0,
        None,
        actor_to_return=MagicMock(),
    )

    assert [c.kwargs["input_ref"] for c in bank.on_block_consumed.call_args_list] == [
        entry.ref for entry in _BLOCKS
    ]


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
