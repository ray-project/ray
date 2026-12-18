from collections import Counter
from dataclasses import dataclass
from typing import Any, Dict, List, Tuple, cast
from unittest.mock import MagicMock

import pytest

from ray.data._internal.compute import ActorPoolStrategy
from ray.data._internal.execution.interfaces import ExecutionResources, PhysicalOperator
from ray.data._internal.execution.interfaces.common import ActorStatus
from ray.data._internal.execution.operators.input_data_buffer import InputDataBuffer
from ray.data._internal.execution.operators.map_operator import MapOperator
from ray.data._internal.execution.resource_bank import (
    DEFAULT_BYTES_PER_OUTPUT,
    ActorPoolAccounting,
    ActorPoolOperator,
    LiveObjStore,
    ResourceBank,
    num_prebuffered_objects,
)
from ray.data.block import Block, BlockExecStats, BlockMetadata
from ray.data.context import DataContext
from ray.types import ObjectRef

NODE = "node-A"
NODE_B = "node-B"
ACTOR = "actor-1"
# Tests use plain ints as task ids; ResourceBank only needs them as map keys.
TASK: Any = 0


def _tid(n: int) -> Any:
    """Wrap a test task id so pyrefly accepts it as ``ray.TaskID``."""
    return n


@dataclass(frozen=True)
class _FakeRef:
    key: str

    def hex(self) -> str:
        return self.key


@dataclass(frozen=True)
class _FakeActorState:
    status: ActorStatus


class _FakeActorPool:
    """Stand-in for an operator's actor pool."""

    def __init__(
        self,
        *,
        max_concurrency: int = 1,
        active_actors_by_node: Dict[str, int] | None = None,
        bytes_per_output_by_node: Dict[str, float] | None = None,
    ):
        self._max_concurrency = max_concurrency
        self._bytes_per_output_by_node = bytes_per_output_by_node or {}
        # Shaped like the real pool's index, since the fake op's
        # ``actor_counts_by_node`` derives its per-node status breakdown from
        # it -- the (op, node) scope's prebuffer estimate reads that.
        self._node_to_actor_states: Dict[str, Dict[str, _FakeActorState]] = {
            node_id: {
                f"{node_id}-active-{i}": _FakeActorState(ActorStatus.ACTIVE)
                for i in range(count)
            }
            for node_id, count in (active_actors_by_node or {}).items()
        }

    def max_actor_concurrency(self) -> int:
        return self._max_concurrency

    def num_active_actors(self) -> int:
        return sum(len(states) for states in self._node_to_actor_states.values())

    def estimate_bytes_per_output(self, node_id: str) -> float | None:
        """The pool's per-node block-size estimate. None unless the test sets
        one, so most tests see the 128 MiB default."""
        return self._bytes_per_output_by_node.get(node_id)


class _FakeActorOp:
    """Structural stand-in for an ``ActorPoolOperator``.

    Subclasses nothing on purpose, so these tests stay independent of any
    particular actor-pool operator. Not a ``PhysicalOperator``, so it has no
    ``.metrics`` -- fine, because ``_ray_remote_args`` always carries a
    non-negative cap, short-circuiting ``estimate_npo_per_actor``.
    """

    def __init__(
        self,
        *,
        prebuffered_outputs: int = 0,
        max_concurrency: int = 1,
        active_actors_by_node: Dict[str, int] | None = None,
        bytes_per_output_by_node: Dict[str, float] | None = None,
    ):
        self._ray_remote_args = {
            "_actor_generator_backpressure_num_objects": prebuffered_outputs * 2,
        }
        self._ray_actor_task_remote_args = {}
        # No target block size, so the cold estimate falls through to the
        # 128 MiB default unless a test sets one.
        self.target_max_block_size_override: int | None = None
        self.data_context = DataContext(target_max_block_size=None)
        self._actor_pool = _FakeActorPool(
            max_concurrency=max_concurrency,
            active_actors_by_node=active_actors_by_node,
            bytes_per_output_by_node=bytes_per_output_by_node,
        )

    @property
    def actor_pool(self) -> _FakeActorPool:
        return self._actor_pool

    def actor_counts_by_node(self) -> Dict[str, "Counter[ActorStatus]"]:
        """Per-node actor status breakdown, mirroring a real actor pool's.

        The fake never has pending actors, so unlike a real pool this only
        folds in the running-actor index.
        """
        return {
            node_id: Counter(state.status for state in states.values())
            for node_id, states in self._actor_pool._node_to_actor_states.items()
        }


def _make_op(
    prebuffered_outputs: int = 0,
    *,
    num_active_actors: int = 0,
    active_actors_by_node: Dict[str, int] | None = None,
    bytes_per_output_by_node: Dict[str, float] | None = None,
) -> PhysicalOperator:
    """Build a fake actor operator, typed as ``PhysicalOperator``.

    Args:
        prebuffered_outputs: Generator backpressure cap, in outputs per actor.
        num_active_actors: Actors the pool reports as active, all on ``NODE``.
        active_actors_by_node: Per-node counts; overrides ``num_active_actors``.
        bytes_per_output_by_node: The pool's per-node block-size estimates.

    Returns:
        The fake operator.
    """
    if active_actors_by_node is None:
        active_actors_by_node = {NODE: num_active_actors} if num_active_actors else {}
    return cast(
        PhysicalOperator,
        _FakeActorOp(
            prebuffered_outputs=prebuffered_outputs,
            active_actors_by_node=active_actors_by_node,
            bytes_per_output_by_node=bytes_per_output_by_node,
        ),
    )


def _bm(
    task_idx: int = 0,
    size_bytes: int = 100,
    num_rows: int = 10,
    node: str = NODE,
) -> BlockMetadata:
    return BlockMetadata(
        num_rows=num_rows,
        size_bytes=size_bytes,
        exec_stats=BlockExecStats(task_idx=task_idx),
        input_files=None,
        node_id=node,
    )


def _new_output(
    bank: ResourceBank,
    op: PhysicalOperator,
    ref_key: str,
    *,
    task_id: Any = None,
    node: str = NODE,
    size_bytes: int = 100,
) -> _FakeRef:
    ref = _FakeRef(ref_key)
    bank.on_new_output(
        op=op,
        ref=cast(ObjectRef[Block], ref),
        bm=_bm(task_idx=task_id or 0, node=node, size_bytes=size_bytes),
        task_id=task_id,
    )
    return ref


def _consume(bank: ResourceBank, *refs: _FakeRef) -> None:
    for ref in refs:
        bank.on_block_consumed(input_ref=cast(ObjectRef[Block], ref))
    bank.drain_consumed_blocks()


class _FakeFreedCallbacks:
    """Stands in for Ray Core's out-of-scope callbacks: records each one so a
    test can report the free."""

    def __init__(self):
        self.callbacks: Dict[str, Any] = {}

    def __call__(self, ref: Any, callback: Any) -> bool:
        self.callbacks[ref.hex()] = callback
        return True

    def free(self, ref: _FakeRef) -> None:
        self.callbacks.pop(ref.hex())(bytes.fromhex(ref.hex()))


def _total_blocks_bytes(usage: LiveObjStore) -> Tuple[int, int]:
    blocks = (
        usage.num_pulled_output_blocks
        + usage.num_prebuffered_output_blocks
        + usage.num_input_blocks
    )
    bytes_ = (
        usage.num_pulled_output_bytes
        + usage.num_prebuffered_output_bytes
        + usage.num_input_bytes
    )
    return blocks, bytes_


def _assert_no_outputs(usage: LiveObjStore) -> None:
    assert usage.num_pulled_output_blocks == 0
    assert usage.num_pulled_output_bytes == 0
    assert usage.num_pulled_output_rows == 0
    assert usage.num_prebuffered_output_blocks == 0
    assert usage.num_prebuffered_output_bytes == 0
    assert usage.num_prebuffered_output_rows == 0


def _assert_empty(usage: LiveObjStore) -> None:
    _assert_no_outputs(usage)
    assert usage.num_input_blocks == 0
    assert usage.num_input_bytes == 0


def test_fake_actor_op_satisfies_the_actor_pool_protocol():
    """ResourceBank narrows operators structurally, so pin the fake's
    conformance directly.

    If the fake stopped matching ``ActorPoolOperator``, the actor-path tests
    below would silently take the no-actor-pool branches and assert nothing
    meaningful, rather than failing.
    """
    assert isinstance(_make_op(), ActorPoolOperator)
    assert isinstance(
        _make_op(prebuffered_outputs=2, num_active_actors=1), ActorPoolOperator
    )


def test_prebuffer_estimate_treats_absent_backpressure_keys_as_disabled():
    """Operators opted out of generator backpressure emit NO backpressure keys
    (``generator_backpressure_disabled=True``); the prebuffer estimate must
    read an absent key exactly like an explicit -1: disabled (-1)."""
    op_absent = cast(Any, _make_op())
    op_absent._ray_remote_args = {}
    op_absent._ray_actor_task_remote_args = {}
    assert num_prebuffered_objects(op=op_absent) == -1

    op_disabled = cast(Any, _make_op())
    op_disabled._ray_remote_args = {"_actor_generator_backpressure_num_objects": -1}
    op_disabled._ray_actor_task_remote_args = {
        "_generator_backpressure_num_objects": -1
    }
    assert num_prebuffered_objects(op=op_disabled) == -1

    # And a real cap still converts (object count -> blocks, grouped yields).
    op_capped = _make_op(prebuffered_outputs=3)
    assert num_prebuffered_objects(op=op_capped) == 3


def _make_uncapped_op(*, outputs_per_finished_task: float | None) -> PhysicalOperator:
    """A fake actor operator with generator backpressure disabled, whose
    finished tasks averaged ``outputs_per_finished_task`` outputs."""
    op = cast(Any, _make_op())
    op._ray_remote_args = {}
    op._ray_actor_task_remote_args = {}
    op.metrics = MagicMock(average_num_outputs_per_task=outputs_per_finished_task)
    return cast(PhysicalOperator, op)


def test_output_consumed_listener_hears_the_producer_at_drain():
    """A listener learns which actor's output was consumed, when
    ``drain_consumed_blocks`` applies it: that is when the actor's output
    budget frees, not when the consumption is queued."""
    bank = ResourceBank(data_context=DataContext.get_current())
    op = _make_uncapped_op(outputs_per_finished_task=None)
    bank.maybe_register_actor(op=op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    heard: List[str] = []
    bank.add_output_consumed_listener(heard.append)
    ref = _new_output(bank, op, "out-0", task_id=TASK)

    bank.on_block_consumed(input_ref=cast(ObjectRef[Block], ref))
    assert heard == []
    bank.drain_consumed_blocks()
    assert heard == [ACTOR]


def test_uncapped_prebuffer_estimate_excludes_outputs_already_produced():
    """Without a generator cap, an actor's prebuffer is what its tasks in
    flight have left to produce. A single long task (e.g. file listing) that
    has produced far more blocks than the per-actor output limit, all of them
    consumed, must not be charged for them as prebuffered."""
    bank = ResourceBank(data_context=DataContext.get_current())
    op = _make_uncapped_op(outputs_per_finished_task=None)
    bank.maybe_register_actor(op=op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    refs = [_new_output(bank, op, f"out-{i}", task_id=TASK) for i in range(500)]
    _consume(bank, *refs)

    # No finished task to learn from: assume one block is buffered.
    usage = bank.live_object_store(actor_id=ACTOR)
    assert usage.num_pulled_output_blocks == 0
    assert usage.num_prebuffered_output_blocks == 1


@pytest.mark.parametrize(
    "outputs_per_finished_task, produced, expected",
    [
        pytest.param(10, 3, 7, id="remaining-outputs"),
        pytest.param(10, 25, 1, id="overran-the-average"),
    ],
)
def test_uncapped_prebuffer_estimate_uses_finished_task_average(
    outputs_per_finished_task, produced, expected
):
    bank = ResourceBank(data_context=DataContext.get_current())
    op = _make_uncapped_op(outputs_per_finished_task=outputs_per_finished_task)
    bank.maybe_register_actor(op=op, actor_id=ACTOR, node_id=NODE)

    # A finished task's outputs no longer count toward the in-flight ones.
    bank.on_task_submitted(actor_id=ACTOR, task_id=_tid(1), input_bms=[])
    done = [_new_output(bank, op, f"done-{i}", task_id=_tid(1)) for i in range(10)]
    bank.on_task_completed(op=op, task_id=_tid(1))
    _consume(bank, *done)

    bank.on_task_submitted(actor_id=ACTOR, task_id=_tid(2), input_bms=[])
    for i in range(produced):
        _new_output(bank, op, f"live-{i}", task_id=_tid(2))

    usage = bank.live_object_store(actor_id=ACTOR)
    assert usage.num_prebuffered_output_blocks == expected


@pytest.mark.parametrize(
    "pool_estimate, target_override, context_target, expected_bytes_per_block",
    [
        pytest.param(4 << 20, 2 << 20, 8 << 20, 4 << 20, id="pool-estimate"),
        pytest.param(None, 2 << 20, 8 << 20, 2 << 20, id="op-target"),
        pytest.param(None, None, 8 << 20, 8 << 20, id="context-target"),
        pytest.param(None, None, None, DEFAULT_BYTES_PER_OUTPUT, id="default"),
    ],
)
def test_prebuffer_bytes_before_any_output_use_the_cold_estimate(
    pool_estimate: float | None,
    target_override: int | None,
    context_target: int | None,
    expected_bytes_per_block: int,
):
    """Before any output is measured, an actor's prebuffer is charged at the
    pool's estimate for its node. Without one (every actor on the node has an
    unlimited budget), the operator's target block size, then 128 MiB."""
    bank = ResourceBank(data_context=DataContext.get_current())
    op = _make_op(
        prebuffered_outputs=2,
        bytes_per_output_by_node={NODE: pool_estimate} if pool_estimate else None,
    )
    fake_op = cast(_FakeActorOp, op)
    fake_op.target_max_block_size_override = target_override
    fake_op.data_context.target_max_block_size = context_target
    bank.maybe_register_actor(op=op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])

    usage = bank.live_object_store(actor_id=ACTOR)
    assert usage.num_prebuffered_output_bytes == 2 * expected_bytes_per_block
    assert bank.bytes_per_output_estimate(op=op, node_id=NODE) == (
        expected_bytes_per_block
    )


def test_prebuffer_bytes_use_the_mean_measured_on_the_actors_node():
    """A block size measured on one node must not stand in for another node's,
    whose actors have a different output budget."""
    bank = ResourceBank(data_context=DataContext.get_current())
    op = _make_op(
        prebuffered_outputs=2,
        bytes_per_output_by_node={NODE: 4 << 20, NODE_B: 8 << 20},
    )
    bank.maybe_register_actor(op=op, actor_id="actor-a", node_id=NODE)
    bank.maybe_register_actor(op=op, actor_id="actor-b", node_id=NODE_B)
    bank.on_task_submitted(actor_id="actor-a", task_id=_tid(1), input_bms=[])
    bank.on_task_submitted(actor_id="actor-b", task_id=_tid(2), input_bms=[])

    _new_output(bank, op, "out-a", task_id=_tid(1), node=NODE, size_bytes=300)

    usage_a = bank.live_object_store(actor_id="actor-a")
    usage_b = bank.live_object_store(actor_id="actor-b")
    assert usage_a.num_prebuffered_output_bytes == 2 * 300
    assert usage_b.num_prebuffered_output_bytes == 2 * (8 << 20)
    assert bank.bytes_per_output_estimate(op=op, node_id=NODE) == 300
    assert bank.bytes_per_output_estimate(op=op, node_id=NODE_B) == 8 << 20


def test_source_output_created_consumed_and_duplicate_consumption_is_idempotent():
    bank = ResourceBank(data_context=DataContext.get_current())
    source_op = _make_op()

    ref = _new_output(bank, source_op, "source-0")

    assert _total_blocks_bytes(bank.live_object_store(op=source_op)) == (1, 100)
    assert _total_blocks_bytes(bank.live_object_store(node_id=NODE)) == (1, 100)
    assert _total_blocks_bytes(bank.live_object_store()) == (1, 100)

    _consume(bank, ref)

    _assert_empty(bank.live_object_store(op=source_op))
    _assert_empty(bank.live_object_store(node_id=NODE))
    _assert_empty(bank.live_object_store())

    # A second consumer report for the same ref should be ignored, not underflow.
    _consume(bank, ref)
    _assert_empty(bank.live_object_store())


@pytest.mark.parametrize("num_outputs", [2, 4, 8])
def test_actor_multi_output_task_drains_after_completion(num_outputs: int):
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(
        actor_id=ACTOR,
        task_id=TASK,
        input_bms=[_bm(task_idx=99, size_bytes=50)],
    )
    refs = [
        _new_output(bank, actor_op, f"actor-output-{i}", task_id=TASK)
        for i in range(num_outputs)
    ]

    actor_usage = bank.live_object_store(actor_id=ACTOR)
    assert actor_usage.num_input_blocks == 1
    assert actor_usage.num_input_bytes == 50
    assert actor_usage.num_pulled_output_blocks == num_outputs
    assert actor_usage.num_pulled_output_bytes == num_outputs * 100

    bank.on_task_completed(op=actor_op, task_id=TASK)
    assert bank.live_object_store(actor_id=ACTOR).num_input_blocks == 0

    for remaining, ref in reversed(list(enumerate(refs))):
        _consume(bank, ref)
        assert (
            bank.live_object_store(actor_id=ACTOR).num_pulled_output_blocks == remaining
        )

    _assert_empty(bank.live_object_store(actor_id=ACTOR))
    _assert_empty(bank.live_object_store(op=actor_op))
    _assert_empty(bank.live_object_store(node_id=NODE))
    _assert_empty(bank.live_object_store())


def test_cross_node_input_counts_secondary_copy_until_task_completion():
    bank = ResourceBank(data_context=DataContext.get_current())
    source_op = _make_op()
    actor_op = _make_op()

    source_ref = _new_output(
        bank, source_op, "source-remote", node=NODE, size_bytes=100
    )
    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE_B)
    bank.on_task_submitted(
        actor_id=ACTOR,
        task_id=TASK,
        input_bms=[_bm(task_idx=0, node=NODE, size_bytes=100)],
    )

    assert _total_blocks_bytes(bank.live_object_store(op=source_op)) == (1, 100)
    assert bank.live_object_store(op=actor_op).num_input_blocks == 1
    assert _total_blocks_bytes(bank.live_object_store(node_id=NODE)) == (1, 100)
    assert _total_blocks_bytes(bank.live_object_store(node_id=NODE_B)) == (1, 100)
    assert _total_blocks_bytes(bank.live_object_store()) == (2, 200)

    cumulative = bank.cumulative_object_store(op=actor_op)
    assert cumulative.input_bytes_remote.num_samples == 1
    assert cumulative.input_bytes_remote.mean == 100
    assert cumulative.input_bytes_local.num_samples == 0

    bank.on_task_completed(op=actor_op, task_id=TASK)
    assert _total_blocks_bytes(bank.live_object_store()) == (1, 100)
    _consume(bank, source_ref)
    _assert_empty(bank.live_object_store())


def test_local_input_transfers_primary_copy_without_double_count_after_drain():
    bank = ResourceBank(data_context=DataContext.get_current())
    source_op = _make_op()
    actor_op = _make_op()

    source_ref = _new_output(bank, source_op, "source-local", node=NODE)
    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)

    # This mirrors _ExperimentalActorPool.on_task_submitted: local input refs
    # are withdrawn from the producer when ownership moves to the actor.
    bank.on_block_consumed(input_ref=cast(ObjectRef[Block], source_ref))
    bank.on_task_submitted(
        actor_id=ACTOR,
        task_id=TASK,
        input_bms=[_bm(task_idx=0, node=NODE)],
    )
    bank.drain_consumed_blocks()

    assert _total_blocks_bytes(bank.live_object_store(op=source_op)) == (0, 0)
    assert bank.live_object_store(op=actor_op).num_input_blocks == 1
    assert _total_blocks_bytes(bank.live_object_store(node_id=NODE)) == (1, 100)
    assert _total_blocks_bytes(bank.live_object_store()) == (1, 100)

    cumulative = bank.cumulative_object_store(op=actor_op)
    assert cumulative.input_bytes_local.num_samples == 1
    assert cumulative.input_bytes_local.mean == 100
    assert cumulative.input_bytes_remote.num_samples == 0

    bank.on_task_completed(op=actor_op, task_id=TASK)
    _assert_empty(bank.live_object_store())


def test_adopted_block_is_charged_to_the_adopting_actor_until_consumed():
    """A failed task's surviving local input, which the bank stopped charging
    when the task took it, is charged to a live producer actor on its node
    while it waits for the task's re-run."""
    bank = ResourceBank(data_context=DataContext.get_current())
    producer_op = _make_op()
    bank.maybe_register_actor(op=producer_op, actor_id=ACTOR, node_id=NODE)
    ref = cast(ObjectRef[Block], _FakeRef("survivor"))

    assert bank.can_charge_actor(actor_id=ACTOR)
    assert not bank.can_charge_actor(actor_id="unknown")
    with pytest.raises(AssertionError):
        bank.adopt_orphan_block(ref=ref, bm=_bm(node=NODE), actor_id="unknown")

    bank.adopt_orphan_block(ref=ref, bm=_bm(node=NODE), actor_id=ACTOR)
    bank.on_output_withheld(ref=ref)

    assert bank.producer_actor_id(ref=ref) == ACTOR
    usage = bank.live_object_store(actor_id=ACTOR)
    assert (usage.num_pulled_output_blocks, usage.num_pulled_output_bytes) == (1, 100)
    assert (usage.num_withheld_output_blocks, usage.num_withheld_output_bytes) == (
        1,
        100,
    )
    assert _total_blocks_bytes(bank.live_object_store(node_id=NODE)) == (1, 100)
    # It was counted when it was made: no new production sample.
    for cumulative in (
        bank.cumulative_object_store(op=producer_op),
        bank.cumulative_object_store(node_id=NODE),
        bank.cumulative_object_store(),
    ):
        assert cumulative.output_bytes.num_samples == 0
        assert cumulative.output_rows.num_samples == 0

    # The re-run takes it: released, then consumed like any output.
    bank.on_output_released(ref=ref)
    _consume(bank, cast(_FakeRef, ref))
    _assert_empty(bank.live_object_store(actor_id=ACTOR))
    _assert_empty(bank.live_object_store(op=producer_op))
    _assert_empty(bank.live_object_store(node_id=NODE))

    bank.deregister_actor(actor_id=ACTOR)
    assert not bank.can_charge_actor(actor_id=ACTOR)


def test_prebuffered_pulled_and_actorless_usage_are_correct_by_scope():
    bank = ResourceBank(data_context=DataContext.get_current())
    # One actor stays busy (a single in-flight task), so its pool reports one
    # active actor for the op-scope prebuffer estimate.
    actor_op = _make_op(prebuffered_outputs=2, num_active_actors=1)
    source_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    _new_output(bank, actor_op, "actor-0", task_id=TASK, node=NODE)
    _new_output(bank, actor_op, "actor-1", task_id=TASK, node=NODE)
    _new_output(bank, source_op, "source-a", node=NODE, size_bytes=50)
    _new_output(bank, source_op, "source-b", node=NODE_B, size_bytes=70)

    actor_usage = bank.live_object_store(actor_id=ACTOR)
    assert actor_usage.num_pulled_output_blocks == 2
    assert actor_usage.num_pulled_output_bytes == 200
    assert actor_usage.num_prebuffered_output_blocks == 2
    assert actor_usage.num_prebuffered_output_bytes == 200

    assert _total_blocks_bytes(bank.live_object_store(op=actor_op)) == (4, 400)
    assert _total_blocks_bytes(bank.live_object_store(op=source_op)) == (2, 120)
    assert _total_blocks_bytes(bank.live_object_store(node_id=NODE)) == (5, 450)
    assert _total_blocks_bytes(bank.live_object_store(node_id=NODE_B)) == (1, 70)
    assert _total_blocks_bytes(bank.live_object_store(op=actor_op, node_id=NODE)) == (
        4,
        400,
    )
    assert _total_blocks_bytes(bank.live_object_store(op=source_op, node_id=NODE)) == (
        1,
        50,
    )
    assert _total_blocks_bytes(
        bank.live_object_store(op=source_op, node_id=NODE_B)
    ) == (1, 70)
    assert _total_blocks_bytes(bank.live_object_store()) == (6, 520)


def test_downscaling_an_actor_stops_counting_its_outputs():
    """Scaling an actor down drops its output accounting on purpose.

    Its blocks are still in the object store until they are consumed, but a
    downscaled actor with unconsumed outputs is rare enough not to be worth
    tracking. The operator and node scopes still count them, so the totals
    those drive stay correct.
    """
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    refs = [
        _new_output(bank, actor_op, f"downscaled-{i}", task_id=TASK) for i in range(2)
    ]
    bank.on_task_completed(op=actor_op, task_id=TASK)

    bank.deregister_actor(actor_id=ACTOR)

    # The actor stops being tracked at all, since nothing is left charged to it.
    _assert_empty(bank.live_object_store(actor_id=ACTOR))
    assert ACTOR not in bank.stats.actor_to_operator
    # The blocks are still live, and the scopes that budget on them know it.
    assert _total_blocks_bytes(bank.live_object_store(op=actor_op)) == (2, 200)
    assert _total_blocks_bytes(bank.live_object_store(node_id=NODE)) == (2, 200)

    _consume(bank, *refs)

    _assert_empty(bank.live_object_store(actor_id=ACTOR))
    _assert_empty(bank.live_object_store(op=actor_op))
    _assert_empty(bank.live_object_store(node_id=NODE))


def test_actor_can_downscale_after_outputs_are_consumed():
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    ref = _new_output(bank, actor_op, "completed-before-downscale", task_id=TASK)
    bank.on_task_completed(op=actor_op, task_id=TASK)
    _consume(bank, ref)

    bank.deregister_actor(actor_id=ACTOR)

    _assert_empty(bank.live_object_store(actor_id=ACTOR))
    _assert_empty(bank.live_object_store(op=actor_op))
    _assert_empty(bank.live_object_store(node_id=NODE))


def test_finalize_dataset_clears_all_outputs_inputs_and_refs():
    bank = ResourceBank(data_context=DataContext.get_current())
    op1 = _make_op()
    op2 = _make_op()

    bank.maybe_register_actor(op=op1, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(
        actor_id=ACTOR,
        task_id=TASK,
        input_bms=[_bm(task_idx=0, node=NODE, size_bytes=50)],
    )
    _new_output(bank, op1, "op1-output", task_id=TASK, node=NODE, size_bytes=100)
    op2_ref = _new_output(bank, op2, "op2-output", node=NODE, size_bytes=70)

    assert _total_blocks_bytes(bank.live_object_store(node_id=NODE)) == (3, 220)

    bank.finalize_dataset(ops={op1})

    _assert_empty(bank.live_object_store(op=op1))
    _assert_empty(bank.live_object_store(op=op2))
    _assert_empty(bank.live_object_store(actor_id=ACTOR))
    _assert_empty(bank.live_object_store(node_id=NODE))
    _assert_empty(bank.live_object_store())

    # Late duplicate consumption reports after finalization should be ignored.
    _consume(bank, op2_ref)
    _assert_empty(bank.live_object_store())


def test_resource_bank_instances_are_isolated():
    bank1 = ResourceBank(data_context=DataContext.get_current())
    bank2 = ResourceBank(data_context=DataContext.get_current())
    op1 = _make_op()
    op2 = _make_op()

    _new_output(bank1, op1, "bank1-output", node=NODE, size_bytes=100)
    _new_output(bank2, op2, "bank2-output", node=NODE_B, size_bytes=70)

    assert _total_blocks_bytes(bank1.live_object_store()) == (1, 100)
    assert _total_blocks_bytes(bank2.live_object_store()) == (1, 70)

    bank1.finalize_dataset(ops={op1})

    _assert_empty(bank1.live_object_store())
    assert _total_blocks_bytes(bank2.live_object_store()) == (1, 70)


def test_global_cumulative_object_store_merges_operator_trackers():
    bank = ResourceBank(data_context=DataContext.get_current())
    op1 = _make_op()
    op2 = _make_op()

    _new_output(bank, op1, "op1-output", size_bytes=100)
    _new_output(bank, op2, "op2-output", size_bytes=300)

    cumulative = bank.cumulative_object_store()
    assert cumulative.output_bytes.num_samples == 2
    assert cumulative.output_bytes.mean == 200
    assert cumulative.output_bytes.min == 100
    assert cumulative.output_bytes.max == 300


def test_late_task_completion_and_actor_lookup_after_finalize_are_noops():
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    bank.finalize_dataset(ops={actor_op})

    assert bank.get_actor_id_from_task_id(op=actor_op, task_id=TASK) is None
    bank.on_task_completed(op=actor_op, task_id=TASK)

    _assert_empty(bank.live_object_store(op=actor_op))
    _assert_empty(bank.live_object_store(node_id=NODE))
    _assert_empty(bank.live_object_store())


def test_actor_is_registered_on_one_node_for_life():
    """Actors are never restarted, so they never change nodes: re-sighting on
    the same node is a no-op, and a different node is a bookkeeping bug."""
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    with pytest.raises(AssertionError, match="was seen on"):
        bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE_B)


def test_op_node_scope_is_joined_on_both_operator_and_node():
    bank = ResourceBank(data_context=DataContext.get_current())
    op_a, op_b = _make_op(), _make_op()

    # op_a runs on both nodes; op_b only on NODE. Inputs are all produced on
    # NODE, so only the actors that live on NODE score a locality hit.
    bank.maybe_register_actor(op=op_a, actor_id="a-on-A", node_id=NODE)
    bank.maybe_register_actor(op=op_a, actor_id="a-on-B", node_id=NODE_B)
    bank.maybe_register_actor(op=op_b, actor_id="b-on-A", node_id=NODE)
    bank.on_task_submitted(
        actor_id="a-on-A",
        task_id=_tid(1),
        input_bms=[_bm(node=NODE, size_bytes=100)],
    )
    bank.on_task_submitted(
        actor_id="a-on-B",
        task_id=_tid(2),
        input_bms=[_bm(node=NODE, size_bytes=200)],
    )
    bank.on_task_submitted(
        actor_id="b-on-A",
        task_id=_tid(3),
        input_bms=[_bm(node=NODE, size_bytes=300)],
    )

    assert bank.op_node_ids() == {(op_a, NODE), (op_a, NODE_B), (op_b, NODE)}

    # Same operator, different node: one hit, one miss.
    a_on_node = bank.cumulative_object_store(op=op_a, node_id=NODE)
    assert (
        a_on_node.input_bytes_local.sum,
        a_on_node.input_bytes_local.num_samples,
    ) == (
        100,
        1,
    )
    assert a_on_node.input_bytes_remote.num_samples == 0

    a_on_node_b = bank.cumulative_object_store(op=op_a, node_id=NODE_B)
    assert (
        a_on_node_b.input_bytes_remote.sum,
        a_on_node_b.input_bytes_remote.num_samples,
    ) == (200, 1)
    assert a_on_node_b.input_bytes_local.num_samples == 0

    # Same node, different operator: not folded into op_a's scope.
    assert bank.cumulative_object_store(
        op=op_b, node_id=NODE
    ).input_bytes_local.sum == (300)

    # A pair that never existed reads as empty rather than raising.
    assert bank.cumulative_object_store(op=op_b, node_id=NODE_B).input_bytes.sum == 0


@pytest.mark.parametrize(
    "input_node", [NODE, NODE_B], ids=["inputs_on_node_a", "inputs_on_node_b"]
)
def test_op_node_scope_sums_to_the_operator_and_node_scopes(input_node):
    """Grafana derives the per-operator and per-node views by summing the
    (op, node) series over the other dimension, so the joined scope has to agree
    with both scopes it is derived from."""
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id="a-on-A", node_id=NODE)
    bank.maybe_register_actor(op=actor_op, actor_id="a-on-B", node_id=NODE_B)
    bank.on_task_submitted(
        actor_id="a-on-A",
        task_id=_tid(1),
        input_bms=[_bm(node=input_node, size_bytes=100)],
    )
    bank.on_task_submitted(
        actor_id="a-on-B",
        task_id=_tid(2),
        input_bms=[_bm(node=input_node, size_bytes=100)],
    )
    _new_output(bank, actor_op, "out-A", task_id=_tid(1), node=NODE, size_bytes=70)
    _new_output(bank, actor_op, "out-B", task_id=_tid(2), node=NODE_B, size_bytes=30)

    joined = [
        bank.cumulative_object_store(op=op, node_id=node)
        for op, node in bank.op_node_ids()
        if op is actor_op
    ]

    # Sum over nodes == the operator scope, for the locality split and outputs.
    op_scope = bank.cumulative_object_store(op=actor_op)
    for attr in ("input_bytes_local", "input_bytes_remote", "output_bytes"):
        assert sum(getattr(c, attr).sum for c in joined) == getattr(op_scope, attr).sum
        assert (
            sum(getattr(c, attr).num_samples for c in joined)
            == getattr(op_scope, attr).num_samples
        )

    # Sum over operators == the node scope (this dataset has one actor op).
    for node in (NODE, NODE_B):
        node_scope = bank.cumulative_object_store(node_id=node)
        op_on_node = bank.cumulative_object_store(op=actor_op, node_id=node)
        assert op_on_node.output_bytes.sum == node_scope.output_bytes.sum
        assert op_on_node.input_bytes_local.sum == node_scope.input_bytes_local.sum

    # Exactly one of the two actors is co-located with the input, whichever node
    # the input came from -- so the interesting part is WHICH scope took the hit.
    # A per-operator or per-node rollup alone cannot distinguish these.
    other_node = NODE_B if input_node is NODE else NODE
    colocated = bank.cumulative_object_store(op=actor_op, node_id=input_node)
    assert (
        colocated.input_bytes_local.num_samples,
        colocated.input_bytes_local.sum,
    ) == (
        1,
        100,
    )
    assert colocated.input_bytes_remote.num_samples == 0

    fetched_remotely = bank.cumulative_object_store(op=actor_op, node_id=other_node)
    assert (
        fetched_remotely.input_bytes_remote.num_samples,
        fetched_remotely.input_bytes_remote.sum,
    ) == (1, 100)
    assert fetched_remotely.input_bytes_local.num_samples == 0


def test_op_node_scope_outlives_the_actors_that_created_it():
    """The exported series has to stay monotonic for windowed Grafana queries:
    an operator's last actor leaving a node must not zero out its history."""
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(
        actor_id=ACTOR, task_id=TASK, input_bms=[_bm(node=NODE, size_bytes=100)]
    )
    bank.on_task_completed(op=actor_op, task_id=TASK)
    bank.deregister_actor(actor_id=ACTOR)

    assert (actor_op, NODE) in bank.op_node_ids()
    cumulative = bank.cumulative_object_store(op=actor_op, node_id=NODE)
    assert cumulative.input_bytes_local.sum == 100
    # The actor row is gone, so no live usage lingers on the joined scope.
    _assert_empty(bank.live_object_store(op=actor_op, node_id=NODE))


def test_live_object_store_total_bytes_sums_all_live_components():
    object_store = LiveObjStore(
        num_input_bytes=100,
        num_pulled_output_bytes=200,
        num_prebuffered_output_bytes=300,
    )
    assert object_store.total_bytes() == 600


def test_real_actor_pool_operator_satisfies_the_actor_pool_protocol(
    monkeypatch: pytest.MonkeyPatch,
):
    """A protocol member no real operator implements makes ``isinstance``
    silently return False, turning the prebuffer term off everywhere instead of
    failing. Pin the real operator so it cannot drift from the fake."""
    data_context = DataContext.get_current()
    op = MapOperator.create(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
        compute_strategy=ActorPoolStrategy(size=1),
    )
    assert isinstance(op, ActorPoolOperator)
    assert isinstance(op.actor_pool, ActorPoolAccounting)
    # And a task-based operator must NOT match, or it would be charged a
    # prebuffer it has no actors to fill. The actor-only backend promotes every
    # task pool to an actor pool (``maybe_promote_compute_strategy``), so this
    # half only has a task operator to check with the backend switched off.
    monkeypatch.delenv("RAY_DATA_ACTOR_ONLY_BACKEND", raising=False)
    task_op = MapOperator.create(
        map_transformer=MagicMock(),
        input_op=InputDataBuffer(data_context, input_data=MagicMock()),
        data_context=data_context,
    )
    assert not isinstance(task_op, ActorPoolOperator)


def test_retried_task_reyielding_the_same_object_ref_is_a_rematerialization():
    """Streaming-generator return ids are derived from (task_id, put_index),
    so a retried task yields the very same ObjectRefs. That is one logical
    object re-materialized, not a second one."""
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    _new_output(bank, actor_op, "gen-ref-0", task_id=TASK, node=NODE)

    # Same actor, same node, task retried: must not raise, must not count twice.
    ref = _new_output(bank, actor_op, "gen-ref-0", task_id=TASK, node=NODE)
    assert bank.live_object_store(actor_id=ACTOR).num_pulled_output_blocks == 1
    assert _total_blocks_bytes(bank.live_object_store(node_id=NODE)) == (1, 100)

    bank.on_task_completed(op=actor_op, task_id=TASK)
    _consume(bank, ref)
    _assert_empty(bank.live_object_store())


def _assert_registries_drained(bank: ResourceBank) -> None:
    """No leftover task or actor entries anywhere in the bank."""
    for scope in _all_scopes(bank):
        assert scope.actors.task_info_map == {}, scope


def _all_scopes(bank: ResourceBank):
    return [
        *bank.stats.per_operator.values(),
        *bank.stats.per_node.values(),
        *bank.stats.per_op_node.values(),
    ]


def test_task_submitted_to_a_draining_actor_is_tracked():
    """A downscaled actor is DRAINING, not gone: it drains its in-flight
    work and can still be handed a task. Its row lives in the downscaled index,
    so every lookup has to go through ``get_actor_info``."""
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(
        actor_id=ACTOR, task_id=TASK, input_bms=[_bm(node=NODE, size_bytes=50)]
    )
    bank.deregister_actor(actor_id=ACTOR)

    bank.on_task_submitted(
        actor_id=ACTOR, task_id=TASK + 1, input_bms=[_bm(node=NODE, size_bytes=70)]
    )
    assert bank.live_object_store(actor_id=ACTOR).num_input_bytes == 120
    assert bank.live_object_store(node_id=NODE).num_input_bytes == 120

    bank.on_task_completed(op=actor_op, task_id=TASK)
    bank.on_task_completed(op=actor_op, task_id=TASK + 1)
    _assert_empty(bank.live_object_store())


def test_consuming_a_downscaled_actors_outputs_does_not_go_negative():
    """`to_downscaled` drops an actor's outputs, so a block consumed afterwards
    was never counted against it.

    This is the ordinary graceful-downscale path: the actor still has a task
    draining, so its entry survives, and its blocks are consumed as they
    stream. Subtracting a block the entry never held would take it below zero,
    and a negative reads as extra output budget rather than none, since the
    budget is the limit minus what the entry holds.
    """
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    before = _new_output(bank, actor_op, "before", task_id=TASK)
    assert bank.live_object_store(actor_id=ACTOR).num_pulled_output_blocks == 1

    # Downscale while the task is in flight, so the entry survives.
    bank.deregister_actor(actor_id=ACTOR)
    assert ACTOR in bank.stats.actor_to_operator
    _assert_empty(bank.live_object_store(actor_id=ACTOR))

    # The draining task keeps producing, and those blocks are counted normally.
    after = _new_output(bank, actor_op, "after", task_id=TASK)
    assert bank.live_object_store(actor_id=ACTOR).num_pulled_output_blocks == 1

    # Consume both while the task is still running. One of them was dropped by
    # the downscale, so only one subtraction has anything to subtract.
    for ref in (before, after):
        _consume(bank, ref)
        usage = bank.live_object_store(actor_id=ACTOR)
        assert usage.num_pulled_output_blocks >= 0, usage
        assert usage.num_pulled_output_bytes >= 0, usage
    _assert_empty(bank.live_object_store(actor_id=ACTOR))

    # The scopes that budget on these blocks tracked both start to finish.
    _assert_empty(bank.live_object_store(op=actor_op))
    _assert_empty(bank.live_object_store(node_id=NODE))


def test_a_draining_task_can_still_produce_outputs_after_downscale():
    """Scaling an actor down does not stop its in-flight task.

    A task that is still draining keeps producing blocks, and those are counted
    against the actor as usual. Only what it produced before the downscale is
    dropped.
    """
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    before = _new_output(bank, actor_op, "before-downscale", task_id=TASK)

    bank.deregister_actor(actor_id=ACTOR)
    after = _new_output(bank, actor_op, "after-downscale", task_id=TASK)

    # Only the post-downscale block is charged to the actor; both are charged
    # to the operator and node.
    assert bank.live_object_store(actor_id=ACTOR).num_pulled_output_blocks == 1
    assert _total_blocks_bytes(bank.live_object_store(op=actor_op)) == (2, 200)

    bank.on_task_completed(op=actor_op, task_id=TASK)
    _consume(bank, before, after)
    _assert_empty(bank.live_object_store(op=actor_op))
    _assert_empty(bank.live_object_store(node_id=NODE))
    _assert_registries_drained(bank)


def test_operator_estimate_equals_the_sum_of_its_per_node_estimates():
    """Every scope has to derive the prebuffer from the same actor rows, or an
    operator's total stops agreeing with the nodes it is spread over."""
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op(
        prebuffered_outputs=2, active_actors_by_node={NODE: 1, NODE_B: 1}
    )
    placements = {"actor-a": NODE, "actor-b": NODE_B}

    for actor_id, node in placements.items():
        bank.maybe_register_actor(op=actor_op, actor_id=actor_id, node_id=node)
    for idx, (actor_id, node) in enumerate(placements.items()):
        bank.on_task_submitted(
            actor_id=actor_id,
            task_id=_tid(idx),
            input_bms=[_bm(node=node, size_bytes=40)],
        )
        _new_output(bank, actor_op, f"out-{idx}", task_id=_tid(idx), node=node)

    op_usage = bank.live_object_store(op=actor_op)
    per_node_total = LiveObjStore()
    for node in placements.values():
        per_node_total += bank.live_object_store(op=actor_op, node_id=node)

    assert op_usage.total_blocks() == per_node_total.total_blocks()
    assert op_usage.total_bytes() == per_node_total.total_bytes()
    assert (
        op_usage.num_prebuffered_output_blocks
        == per_node_total.num_prebuffered_output_blocks
        == 4
    )


def test_finalize_dataset_releases_everything_it_tracked():
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()

    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(
        actor_id=ACTOR, task_id=TASK, input_bms=[_bm(node=NODE, size_bytes=50)]
    )
    ref = _new_output(bank, actor_op, "leftover", task_id=TASK, node=NODE)
    # A straggling consumer report that lands after the drain must not be kept.
    bank.on_block_consumed(input_ref=cast(ObjectRef[Block], ref))

    bank.finalize_dataset(ops={actor_op})

    assert bank.live_block_refs == {}
    assert bank._consumed_refs == []
    assert bank.stats.per_node == {}
    assert bank.stats.per_operator == {}
    assert bank.stats.per_op_node == {}
    assert bank.stats.actor_to_operator == {}
    _assert_empty(bank.live_object_store())
    assert bank.node_ids() == set()
    assert bank.op_node_ids() == set()


def test_query_apis_hand_back_detached_snapshots():
    """The scheduling loop reads these every tick; handing out live state lets
    a caller corrupt the bank by mutating what it was given."""
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()
    _new_output(bank, actor_op, "snapshot", node=NODE)

    for usage in (
        bank.live_object_store(op=actor_op),
        bank.live_object_store(node_id=NODE),
        bank.live_object_store(op=actor_op, node_id=NODE),
    ):
        usage.num_pulled_output_bytes += 12345
    assert bank.live_object_store(op=actor_op).num_pulled_output_bytes == 100

    # ``cumulative_object_store`` is deliberately NOT copied for a single
    # scope -- see its docstring. The unscoped roll-up still is, since it has
    # to merge anyway.
    assert bank.cumulative_object_store() is not (
        bank.stats.per_operator[actor_op].cumulative
    )


@pytest.mark.parametrize(
    "cap,expected_blocks",
    [
        (0, 0),
        (2, 1),
        (4, 2),
        # A cap that is not a whole number of yields is a user misconfiguration.
        # Round up rather than crashing the executor over an accounting hint.
        (3, 2),
        (1, 1),
    ],
)
def test_backpressure_cap_converts_objects_to_blocks(cap: int, expected_blocks: int):
    op = _make_op()
    cast(Any, op)._ray_remote_args = {"_actor_generator_backpressure_num_objects": cap}
    assert num_prebuffered_objects(op=op) == expected_blocks


@pytest.mark.parametrize(
    "has_external_consumer, event, expected_pulled",
    [
        # materialize() may keep every output: consumed when taken.
        (False, None, [100, 0, 0]),
        # An iterator drops it: consumed when Core frees it.
        (True, "free", [100, 100, 0]),
        # An iterator whose caller keeps it: consumed once a consumer waits.
        (True, "wait", [100, 100, 0]),
    ],
)
def test_taken_output_stays_pulled_until_freed_only_for_iterators(
    has_external_consumer: bool, event: Any, expected_pulled: Any
):
    freed = _FakeFreedCallbacks()
    bank = ResourceBank(
        data_context=DataContext.get_current(),
        has_external_consumer=has_external_consumer,
        add_object_out_of_scope_callback=freed,
    )
    op = _make_op()
    ref = _new_output(bank, op, "aa01")

    def pulled() -> int:
        return bank.live_object_store(op=op).num_pulled_output_bytes

    observed = [pulled()]
    bank.on_output_taken_from_sink_operator(ref=cast(ObjectRef[Block], ref))
    bank.drain_consumed_blocks()
    observed.append(pulled())
    if event == "free":
        freed.free(ref)
        bank.drain_consumed_blocks()
    elif event == "wait":
        bank.release_taken_sink_outputs()
        # The free that comes later releases nothing twice.
        freed.free(ref)
        bank.drain_consumed_blocks()
    observed.append(pulled())
    assert (observed, bank.live_block_refs, bank._taken_sink_refs) == (
        expected_pulled,
        {},
        set(),
    )


def test_free_reported_before_the_take_is_applied_still_consumes():
    """Core can report the free before the executor applies the take."""
    freed = _FakeFreedCallbacks()
    bank = ResourceBank(
        data_context=DataContext.get_current(),
        has_external_consumer=True,
        add_object_out_of_scope_callback=freed,
    )
    op = _make_op()
    ref = _new_output(bank, op, "aa01")

    bank.on_output_taken_from_sink_operator(ref=cast(ObjectRef[Block], ref))
    freed.free(ref)
    bank.drain_consumed_blocks()

    assert (
        bank.live_object_store(op=op).num_pulled_output_bytes,
        bank.live_block_refs,
        bank._taken_sink_refs,
    ) == (0, {}, set())


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-x", __file__]))


def test_withheld_outputs_stay_pulled_and_are_marked_until_released():
    """A block withheld by lineage reconstruction is still in the object store,
    so it stays counted as pulled against its producer; it is also counted as
    withheld until the child's input set is released, or the block is
    consumed."""
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()
    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    held = _new_output(bank, actor_op, "held", task_id=TASK, size_bytes=100)
    _new_output(bank, actor_op, "plain", task_id=TASK, size_bytes=50)

    bank.on_output_withheld(ref=cast(ObjectRef[Block], held))
    actor = bank.live_object_store(actor_id=ACTOR)
    assert actor.num_pulled_output_bytes == 150
    assert (actor.num_withheld_output_blocks, actor.num_withheld_output_bytes) == (
        1,
        100,
    )
    assert bank.live_object_store(node_id=NODE).num_withheld_output_bytes == 100

    bank.on_output_released(ref=cast(ObjectRef[Block], held))
    assert bank.live_object_store(actor_id=ACTOR).num_withheld_output_bytes == 0
    assert bank.live_object_store(actor_id=ACTOR).num_pulled_output_bytes == 150

    # Consuming a still-withheld block clears both counts.
    bank.on_output_withheld(ref=cast(ObjectRef[Block], held))
    bank.on_block_consumed(input_ref=cast(ObjectRef[Block], held))
    bank.drain_consumed_blocks()
    actor = bank.live_object_store(actor_id=ACTOR)
    assert actor.num_withheld_output_bytes == 0
    assert actor.num_pulled_output_bytes == 50
    assert bank.live_object_store(op=actor_op).num_withheld_output_blocks == 0


def test_reserved_headroom_is_not_free_twice():
    """Free object store is what the node holds minus Data blocks minus what
    escape hatches already reserved there, so two grants can't count the same
    bytes."""
    bank = ResourceBank(data_context=DataContext.get_current())
    actor_op = _make_op()
    bank.set_node_view(node_view={NODE: ExecutionResources(object_store_memory=1000)})
    bank.maybe_register_actor(op=actor_op, actor_id=ACTOR, node_id=NODE)
    bank.on_task_submitted(actor_id=ACTOR, task_id=TASK, input_bms=[])
    bank.on_task_completed(op=actor_op, task_id=TASK)
    _new_output(bank, actor_op, "out", task_id=TASK, size_bytes=100)
    assert bank.free_object_store_bytes(node_id=NODE) == 900

    assert bank.reserve_headroom(node_id=NODE, num_bytes=300) == 300
    assert bank.free_object_store_bytes(node_id=NODE) == 600
    bank.release_headroom(node_id=NODE, num_bytes=300)
    assert bank.free_object_store_bytes(node_id=NODE) == 900

    # Capped at the node's free bytes.
    assert bank.reserve_headroom(node_id=NODE, num_bytes=5000) == 900
    assert bank.free_object_store_bytes(node_id=NODE) == 0
    assert bank.reserve_headroom(node_id=NODE, num_bytes=1) == 0
