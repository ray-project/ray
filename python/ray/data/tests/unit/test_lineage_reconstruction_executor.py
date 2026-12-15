"""Unit tests of the streaming executor side of Ray Data lineage reconstruction.
"""

import pickle
from typing import Any, List, Optional, cast
from unittest.mock import MagicMock

import pytest

import ray
from ray.data._internal.execution.interfaces.physical_operator import DataOpTask
from ray.data._internal.execution.interfaces.ref_bundle import ReconstructionStamp
from ray.data._internal.execution.lineage_tracker import (
    LineageTracker,
    make_lineage_task_id,
    parse_lineage_task_id,
)
from ray.data._internal.execution.streaming_executor_state import (
    _reconstruct_lost_object,
    recover_or_count_lost_output,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
)
from ray.data.exceptions import LineageReconstructionError
from ray.exceptions import ActorDiedError, ObjectLostError, RayTaskError


def _lost_error() -> ObjectLostError:
    return ObjectLostError(ray.ObjectRef.nil().hex(), None, "injected by test")


# ---------------------------------------------------------------------------
# Aborting the lost task
# ---------------------------------------------------------------------------


def _done_call(error, aborted_for_reconstruction=False):
    """What ``_recording_done_callback`` records for one done-callback call."""
    return {"error": error, "aborted_for_reconstruction": aborted_for_reconstruction}


def _recording_done_callback(done_calls):
    """A done-callback that records the error and abort flag of each call."""

    def task_done_callback(exc, worker_stats, driver_stats, aborted):
        done_calls.append(_done_call(exc, aborted))

    return task_done_callback


def _abortable_task(task_done_callback):
    """A ``DataOpTask`` in its freshly-submitted (ACTIVE) state.

    ``mark_aborted`` reads neither the generator nor the ref counter, so both are
    stubs; this keeps the test on the state machine and off a live cluster.
    """
    return DataOpTask(
        0,
        MagicMock(),  # streaming_gen
        MagicMock(),  # block_ref_counter
        "test_op",
        task_done_callback=task_done_callback,
        lineage_task_id="seed:0",
    )


def test_mark_aborted_fires_the_done_callback_exactly_once():
    """Abort from ACTIVE runs the done-callback with the error and finishes the task.

    A repeat abort, or an abort after normal completion, must not run it again: that
    would double-release the task's resource reservations.
    """
    done_calls = []
    task = _abortable_task(_recording_done_callback(done_calls))
    error = _lost_error()

    task.mark_aborted(error)
    assert done_calls == [_done_call(error)]
    assert task.has_finished

    # A repeat abort doesn't run the done-callback again.
    task.mark_aborted(error)
    assert done_calls == [_done_call(error)]

    done_calls.clear()
    task = _abortable_task(_recording_done_callback(done_calls))
    task.mark_done()
    task.mark_aborted(error)
    # Only the normal completion fired, with no error.
    assert done_calls == [_done_call(None)]


def test_aborted_drained_task_runs_done_callback_once():
    """``fire_done_callbacks`` must skip a drained task that was since aborted."""
    from ray.data._internal.execution.metadata_fetcher import ThreadedMetadataFetcher

    done_calls = []
    task = _abortable_task(_recording_done_callback(done_calls))
    fetcher = ThreadedMetadataFetcher()
    fetcher._drained_tasks.add(task)
    error = _lost_error()
    task.mark_aborted(error)

    fetcher.fire_done_callbacks()

    assert done_calls == [_done_call(error)]
    assert task not in fetcher._drained_tasks


def _route_lost_fetches(monkeypatch, *, drained: bool, num_lost: int):
    """Defer ``num_lost`` pairs of one tracked task whose metadata fetches all
    fail with ``ObjectLostError``, route them through
    ``route_metadata_fetch_failures`` with ``max_errored_blocks=0``, and return
    the done-callback calls and the tasks reconstruction was started for.

    The reconstruction itself is stubbed to abort the task, as the real one
    does, so the test stays off a live cluster."""
    from ray.data._internal.execution.interfaces.physical_operator import (
        DeferredEmit,
        TaskGeneratorState,
    )
    from ray.data._internal.execution.metadata_fetcher import ThreadedMetadataFetcher
    from ray.data._internal.execution.streaming_executor_state import (
        route_metadata_fetch_failures,
    )

    calls = []
    task = _abortable_task(
        lambda exc, worker_stats, driver_stats, aborted: calls.append(exc)
    )
    if drained:
        task._state = TaskGeneratorState.DRAINED
    error = _lost_error()

    fetcher = ThreadedMetadataFetcher()
    meta_refs = [MagicMock() for _ in range(num_lost)]
    fetcher._pending_deferred = [
        DeferredEmit(task=task, block_ref=MagicMock(), meta_ref=ref)
        for ref in meta_refs
    ]
    fetcher.submit("op", [task])
    with fetcher._results_lock:
        for ref in meta_refs:
            fetcher._results[ref] = error

    reconstructed = []

    def reconstruct(
        topology,
        lineage_tracker,
        lineage_task_id,
        failed_plan_ids,
        lost_error,
        abort_failed_task,
        failed_task_inputs=None,
    ):
        reconstructed.append(lineage_task_id)
        abort_failed_task()

    monkeypatch.setattr(
        "ray.data._internal.execution.streaming_executor_state."
        "_reconstruct_lost_object",
        reconstruct,
    )
    op = MagicMock()
    op.id = task.producer_id
    op_state = MagicMock()
    op_state.op = op

    num_errored_blocks = route_metadata_fetch_failures(
        topology={op: op_state},
        lineage_tracker=MagicMock(),
        metadata_fetcher=fetcher,
        max_errored_blocks=0,
        num_errored_blocks=0,
    )
    assert num_errored_blocks == 0
    return calls, reconstructed, error, task


def test_failed_fetch_of_a_drained_task_is_reconstructed(monkeypatch):
    """A drained task whose last metadata fetch was lost is reconstructed, not
    marked done first and its loss counted as an errored block."""
    calls, reconstructed, error, task = _route_lost_fetches(
        monkeypatch, drained=True, num_lost=1
    )
    assert reconstructed == [task.lineage_task_id]
    # Fired once, by the abort; never by a `mark_done` with no error.
    assert calls == [error]


def test_several_failed_fetches_of_one_task_reconstruct_it_once(monkeypatch):
    """Two lost fetches of one task in a single pass start one reconstruction,
    which re-produces all of its outputs; the second loss is not counted."""
    calls, reconstructed, error, task = _route_lost_fetches(
        monkeypatch, drained=False, num_lost=2
    )
    assert reconstructed == [task.lineage_task_id]
    assert calls == [error]


def test_started_reconstruction_aborts_for_reconstruction():
    """A task whose lost output is being reconstructed is aborted with
    ``aborted_for_reconstruction=True``, keeping the lost-object error."""
    done_calls = []
    task = _abortable_task(_recording_done_callback(done_calls))
    tracker = MagicMock()
    tracker.num_object_reconstruction_attempts = 0
    # A plan with no seeds to resubmit. The test only checks how the lost task is
    # aborted.
    tracker.register_task_failed.return_value = (set(), "plan_a")
    lost_error = _lost_error()

    _, started = recover_or_count_lost_output(
        topology={},
        lineage_tracker=tracker,
        state=MagicMock(),
        task=task,
        error=lost_error,
        max_errored_blocks=0,
        num_errored_blocks=0,
    )

    assert started
    assert task.has_finished
    assert done_calls == [_done_call(lost_error, aborted_for_reconstruction=True)]


# ---------------------------------------------------------------------------
# When lineage reconstruction can't start
# ---------------------------------------------------------------------------


def test_reconstruction_error_wraps_object_lost_error():
    """An ``ObjectLostError`` triggers a lineage reconstruction attempt that fails.

    Test that the LineageReconstructionError carries both the original ObjectLostError
    and the reason for the reconstruction failure.
    """
    object_lost_error = ObjectLostError(
        ray.ObjectRef.nil().hex(), b"owner", "injected by test"
    )
    # A fresh tracker has never seen the task, so reconstruction cannot start.
    with pytest.raises(LineageReconstructionError) as raised:
        _reconstruct_lost_object(
            {},
            LineageTracker(),
            "seed:0",
            frozenset(),
            object_lost_error,
        )
    reconstruction_error = raised.value

    assert isinstance(reconstruction_error, ObjectLostError)
    assert isinstance(reconstruction_error, LineageReconstructionError)
    assert reconstruction_error.lost_error is object_lost_error
    assert reconstruction_error.__cause__ is object_lost_error
    for field in ("object_ref_hex", "owner_address", "call_site"):
        assert getattr(reconstruction_error, field) == getattr(object_lost_error, field)
    assert str(object_lost_error) in str(reconstruction_error)
    assert "not registered with the lineage graph" in str(reconstruction_error)

    unpickled_error = pickle.loads(pickle.dumps(reconstruction_error))
    assert type(unpickled_error.lost_error) is type(object_lost_error)
    assert str(unpickled_error) == str(reconstruction_error)


# ---------------------------------------------------------------------------
# Reconstruction stamps
# ---------------------------------------------------------------------------


def test_reconstruction_stamp_survives_schema_divergence():
    """``OpState.add_output`` rebuilds a bundle whose schema diverges from the
    operator's, field by field. The stamp must survive the rebuild, or the
    re-execution is bundled and submitted as a fresh task.
    """
    import pyarrow as pa

    from ray.data._internal.execution.interfaces import RefBundle
    from ray.data._internal.execution.interfaces.ref_bundle import BlockEntry
    from ray.data._internal.execution.streaming_executor_state import (
        dedupe_schemas_with_validation,
    )
    from ray.data.block import BlockMetadata

    stamp = ReconstructionStamp(
        lineage_task_id="child:0",
        reconstruction_plan_ids=frozenset({"plan_a"}),
    )
    meta = BlockMetadata(num_rows=2, size_bytes=16, exec_stats=None, input_files=None)
    # The same column comes back all nulls on the re-run, so it is inferred as null.
    bundle = RefBundle(
        blocks=(
            BlockEntry(
                ray.ObjectRef.nil(),  # pyrefly: ignore[bad-argument-type]
                meta,
            ),
        ),
        schema=pa.schema([("x", pa.null())]),
        owns_blocks=True,
        reconstruction_stamp=stamp,
    )

    rebuilt, diverged = dedupe_schemas_with_validation(
        pa.schema([("x", pa.int64())]), bundle, enforce_schemas=False
    )

    assert diverged and rebuilt is not bundle
    assert rebuilt.reconstruction_stamp == stamp


def _map_operator():
    """A real ``MapOperator`` that never runs, for checking its bookkeeping."""
    from ray.data._internal.execution.operators.input_data_buffer import (
        InputDataBuffer,
    )
    from ray.data._internal.execution.operators.map_operator import MapOperator
    from ray.data._internal.execution.operators.map_transformer import (
        BlockMapTransformFn,
        MapTransformer,
    )
    from ray.data.context import DataContext

    data_context = DataContext.get_current()
    return MapOperator.create(
        MapTransformer([BlockMapTransformFn(lambda blocks, ctx: blocks)]),
        InputDataBuffer(data_context, []),
        data_context,
        name="Op",
    )


def test_lineage_task_id_round_trips():
    task_id = make_lineage_task_id("op", 51)
    assert task_id == "op:51"
    assert parse_lineage_task_id(task_id) == ("op", 51)


@pytest.mark.parametrize("task_id", ["op", "", ":3", "op:", "op:x", "op:-1", "op:1.5"])
def test_malformed_lineage_task_id_is_rejected(task_id):
    with pytest.raises(ValueError, match="Malformed lineage task ID"):
        parse_lineage_task_id(task_id)


def test_operator_only_reads_task_indices_from_its_own_lineage_task_ids():
    """A malformed ID, including the bare operator ID, belongs to no operator."""
    op = _map_operator()

    assert op.owns_data_task(op._lineage_task_id_for(3))
    assert op._task_index_of(op._lineage_task_id_for(3)) == 3
    for not_ours in [op.id, make_lineage_task_id("other-op", 3)]:
        assert not op.owns_data_task(not_ours)
        with pytest.raises(ValueError):
            op._task_index_of(not_ours)


def test_reconstruction_task_context_reuses_the_original_task_index():
    """Output file names, seeds and ``monotonically_increasing_id`` derive from
    ``TaskContext.task_idx``. A reconstruction task must see the index of the task
    it re-runs, or it writes a second file or draws different values. The operator
    keeps its own counter for bookkeeping."""
    from dataclasses import replace

    from ray.data._internal.execution.interfaces import RefBundle
    from ray.data._internal.execution.interfaces.ref_bundle import BlockEntry
    from ray.data.block import BlockMetadata

    op = _map_operator()
    op._next_data_task_idx = 7
    meta = BlockMetadata(num_rows=1, size_bytes=8, exec_stats=None, input_files=None)
    fresh = RefBundle(
        blocks=(
            BlockEntry(
                ray.ObjectRef.nil(),  # pyrefly: ignore[bad-argument-type]
                meta,
            ),
        ),
        schema=None,
        owns_blocks=True,
    )
    rerun_of_task_2 = replace(
        fresh,
        reconstruction_stamp=ReconstructionStamp(
            lineage_task_id=op._lineage_task_id_for(2),
            reconstruction_plan_ids=frozenset({"plan_a"}),
        ),
    )

    assert op._context_task_idx(fresh) == 7
    assert op._context_task_idx(None) == 7
    assert op._context_task_idx(rerun_of_task_2) == 2
    assert op._next_data_task_idx == 7


# ---------------------------------------------------------------------------
# Reusing a failed task's surviving inputs
# ---------------------------------------------------------------------------


def _reuse_setup(
    monkeypatch, *, lost: set, claim: set, secondary: Optional[set] = None
):
    """A consumer task ``child:0`` on three blocks of ``seed:0..2``, each made
    on ``node_a``.

    Blocks at the indices in ``lost`` have no live copy, and those in
    ``secondary`` only a copy on ``node_b``. The consumer claims the surviving
    inputs at the indices in ``claim``.
    """
    from ray.data._internal.execution import execution_flags
    from ray.data._internal.execution.interfaces import RefBundle
    from ray.data._internal.execution.interfaces.ref_bundle import BlockEntry
    from ray.data._internal.execution.lineage_tracker import ParentBlockOutput
    from ray.data._internal.experimental.execution import task_input_reuse
    from ray.data.block import BlockMetadata

    monkeypatch.setattr(execution_flags, "FT_TRACK_SURVIVING_INPUTS", True)
    monkeypatch.setenv("RAY_DATA_ACTOR_ONLY_BACKEND", "1")
    deps = [ParentBlockOutput(f"seed:{i}", 0) for i in range(3)]
    meta = BlockMetadata(
        num_rows=1, size_bytes=8, exec_stats=None, input_files=None, node_id="node_a"
    )
    refs: List[Any] = [ray.ObjectRef.from_random() for _ in deps]
    inputs = RefBundle(
        blocks=tuple(BlockEntry(ref, meta) for ref in refs),
        schema=None,
        owns_blocks=True,
    )

    def locations(refs_):
        def node_ids(i):
            if i in lost:
                return []
            if i in (secondary or ()):
                return ["node_b"]
            return ["node_a", "node_b"]

        return {ref: {"node_ids": node_ids(i)} for i, ref in enumerate(refs_)}

    monkeypatch.setattr(task_input_reuse, "get_local_object_locations", locations)

    calls = []
    consumer = MagicMock(spec=ExperimentalActorPoolMapOperator)
    consumer.owns_data_task.side_effect = lambda tid: tid.startswith("child:")
    consumer.running_task_input.return_value = inputs
    monkeypatch.setattr(
        task_input_reuse,
        "_chargeable_inputs",
        MagicMock(
            side_effect=lambda alive, producer_op: [
                candidate
                for candidate in alive
                if deps.index(candidate.dependency) in claim
            ]
        ),
    )
    consumer.commit_reused_inputs.side_effect = lambda *args: calls.append("commit")
    consumer.join_queued_reconstruction_task.return_value = False
    producer = MagicMock(spec=ExperimentalActorPoolMapOperator)
    producer.owns_data_task.side_effect = lambda tid: tid.startswith("seed:")
    producer.withholds_any.return_value = False
    consumer.input_dependencies = [producer]

    def task_done_callback(exc, worker_stats, driver_stats, aborted):
        calls.append("abort")

    task = DataOpTask(
        5,
        MagicMock(),  # streaming_gen
        MagicMock(),  # block_ref_counter
        "child_op",
        task_done_callback=task_done_callback,
        lineage_task_id="child:0",
    )
    tracker = MagicMock()
    tracker.task_input_dependencies.return_value = deps
    tracker.plans_involving.return_value = frozenset()
    tracker.register_task_failed.return_value = ([], "plan_a")
    state = MagicMock()
    state.op = consumer
    topology = {consumer: state, producer: MagicMock()}
    return deps, inputs, consumer, producer, task, tracker, state, topology, calls


def _chargeable_inputs_mock() -> MagicMock:
    """The stand-in for ``task_input_reuse._chargeable_inputs`` that
    ``_reuse_setup`` installs."""
    from ray.data._internal.experimental.execution import task_input_reuse

    return cast(MagicMock, task_input_reuse._chargeable_inputs)


def _chargeable_call_args():
    return _chargeable_inputs_mock().call_args.args


def _recover(topology, tracker, state, task, error) -> bool:
    """Run the executor's recovery of a failed task. Returns whether a
    reconstruction started."""
    _, started = recover_or_count_lost_output(
        topology=topology,
        lineage_tracker=tracker,
        state=state,
        task=task,
        error=error,
        max_errored_blocks=-1,
        num_errored_blocks=0,
    )
    return started


def test_lost_input_reuses_the_chargeable_ones(monkeypatch):
    """Input 1 is lost; only input 0 can stay charged. The plan owes inputs 1
    and 2, and the reused input is withheld for the re-run after the abort."""
    (
        deps,
        inputs,
        consumer,
        producer,
        task,
        tracker,
        state,
        topology,
        calls,
    ) = _reuse_setup(monkeypatch, lost={1}, claim={0})

    assert _recover(topology, tracker, state, task, _lost_error())

    kwargs = tracker.register_task_failed.call_args.kwargs
    assert kwargs["reused_inputs"] == frozenset({deps[0]})
    consumer.running_task_input.assert_called_once_with(5)
    alive, producer_op = _chargeable_call_args()
    assert producer_op is producer
    assert [s.dependency for s in alive] == [deps[0], deps[2]]
    # Committed under the failed attempt's index, before the abort releases
    # the task's inputs.
    assert consumer.commit_reused_inputs.call_args.args[0] == 5
    assert calls == ["commit", "abort"]
    plan, (reused,) = producer.withhold_reused_inputs.call_args.args
    assert (plan, reused.dependency) == ("plan_a", deps[0])
    assert reused.bundle.block_refs == [inputs.blocks[0].ref]


@pytest.mark.parametrize("how", ["only_secondary_copy", "named_by_error"])
def test_input_lost_despite_a_live_copy(monkeypatch, how):
    """A block whose primary copy is gone, or that the task failed to read, is
    lost even if a copy survives: its owner has marked it failed."""
    deps, inputs, consumer, _, task, tracker, state, topology, _ = _reuse_setup(
        monkeypatch,
        lost=set(),
        claim={0},
        secondary={1} if how == "only_secondary_copy" else set(),
    )
    error = (
        ObjectLostError(cast(Any, inputs.blocks[1].ref).hex(), None, "injected by test")
        if how == "named_by_error"
        else _lost_error()
    )

    assert _recover(topology, tracker, state, task, error)

    alive, *_ = _chargeable_call_args()
    assert [s.dependency for s in alive] == [deps[0], deps[2]]
    assert tracker.register_task_failed.call_args.kwargs["reused_inputs"] == (
        frozenset({deps[0]})
    )


@pytest.mark.parametrize(
    "case",
    [
        "no_claim",
        "nothing_lost",
        "flag_off",
        "task_backend",
        "in_another_plan",
        "serves_two_plans",
        "rebuild_already_withheld",
    ],
)
def test_reconstructs_every_input_without_reuse(monkeypatch, case):
    """Nothing is reused when the consumer keeps none, when no input is
    lost but the task's own actor didn't die, when the flag is off, on the task
    backend, or when another plan already re-runs the task (reuse would run it
    a second time), when the task's attempt serves two plans, or when the
    producer already withholds a rebuilt copy of one of its inputs."""
    from ray.data._internal.execution import execution_flags

    _, _, consumer, producer, task, tracker, state, topology, calls = _reuse_setup(
        monkeypatch,
        lost=set() if case == "nothing_lost" else {1},
        claim=set() if case == "no_claim" else {0},
    )
    if case == "flag_off":
        monkeypatch.setattr(execution_flags, "FT_TRACK_SURVIVING_INPUTS", False)
    if case == "task_backend":
        monkeypatch.setenv("RAY_DATA_ACTOR_ONLY_BACKEND", "0")
    if case == "in_another_plan":
        tracker.plans_involving.return_value = frozenset({"plan_of_a_child"})
    if case == "serves_two_plans":
        task._reconstruction_plan_ids = frozenset({"plan_a", "plan_b"})
    if case == "rebuild_already_withheld":
        task._reconstruction_plan_ids = frozenset({"plan_a"})
        tracker.plans_involving.return_value = frozenset({"plan_a"})
        producer.withholds_any.return_value = True

    assert _recover(topology, tracker, state, task, _lost_error())

    assert tracker.register_task_failed.call_args.kwargs["reused_inputs"] == (
        frozenset()
    )
    if case != "no_claim":
        _chargeable_inputs_mock().assert_not_called()
    consumer.commit_reused_inputs.assert_not_called()
    producer.withhold_reused_inputs.assert_not_called()
    assert calls == ["abort"]


def test_own_actor_death_reruns_the_task_on_its_own_input(monkeypatch):
    """The task's own actor died and every input is alive and claimed: the task
    re-runs on its whole input, which stays charged, and nothing else re-runs."""
    (
        deps,
        inputs,
        consumer,
        producer,
        task,
        tracker,
        state,
        topology,
        calls,
    ) = _reuse_setup(monkeypatch, lost=set(), claim={0, 1, 2})

    assert _recover(topology, tracker, state, task, ActorDiedError())

    kwargs = tracker.register_task_failed.call_args.kwargs
    assert kwargs["reused_inputs"] == frozenset(deps)
    assert calls == ["commit", "abort"]
    consumer.stamp_rerun_input.assert_called_once_with("child:0", {"plan_a"}, inputs)
    tracker.plans_involving.assert_called_once_with("child:0")
    topology[producer].add_output.assert_called_once_with(
        consumer.stamp_rerun_input.return_value
    )
    producer.withhold_reused_inputs.assert_not_called()


def test_own_actor_death_rebuilds_inputs_it_cannot_keep(monkeypatch):
    """The task's own actor died, but input 2 can't be charged to a live
    producer: the task keeps inputs 0 and 1 and waits for input 2's rebuild."""
    deps, _, consumer, producer, task, tracker, state, topology, calls = _reuse_setup(
        monkeypatch, lost=set(), claim={0, 1}
    )

    assert _recover(topology, tracker, state, task, ActorDiedError())

    kwargs = tracker.register_task_failed.call_args.kwargs
    assert kwargs["reused_inputs"] == frozenset(deps[:2])
    assert calls == ["commit", "abort"]
    _, reused = producer.withhold_reused_inputs.call_args.args
    assert [r.dependency for r in reused] == deps[:2]
    consumer.stamp_rerun_input.assert_not_called()


def test_input_producer_death_reuses_nothing(monkeypatch):
    """A death wrapped in ``RayTaskError`` came from an input's producer, and
    the input holds that error, so the task doesn't re-run on it."""
    _, _, consumer, _, task, tracker, state, topology, calls = _reuse_setup(
        monkeypatch, lost=set(), claim={0, 1, 2}
    )
    error = RayTaskError("consume", "traceback", ActorDiedError()).as_instanceof_cause()

    assert _recover(topology, tracker, state, task, error)

    assert tracker.register_task_failed.call_args.kwargs["reused_inputs"] == (
        frozenset()
    )
    _chargeable_inputs_mock().assert_not_called()
    consumer.stamp_rerun_input.assert_not_called()
    assert calls == ["abort"]


def test_own_actor_death_joins_a_queued_rerun(monkeypatch):
    """A re-run of the task is already queued: the plan joins it. The failed
    attempt keeps only the blocks it shares with the queued input, so the
    abort doesn't release blocks the queued re-run still needs."""
    _, inputs, consumer, producer, task, tracker, state, topology, calls = _reuse_setup(
        monkeypatch, lost=set(), claim={0, 1, 2}
    )
    consumer.join_queued_reconstruction_task.return_value = True
    shared = cast(Any, inputs.blocks[1].ref).hex()
    consumer.queued_rerun_block_ids.return_value = frozenset({shared})

    assert _recover(topology, tracker, state, task, ActorDiedError())

    consumer.join_queued_reconstruction_task.assert_called_once_with(
        "child:0", {"plan_a"}
    )
    consumer.queued_rerun_block_ids.assert_called_once_with("child:0")
    task_index, reused = consumer.commit_reused_inputs.call_args.args
    assert task_index == 5
    assert [r.block_id for r in reused] == [shared]
    consumer.stamp_rerun_input.assert_not_called()
    producer.withhold_reused_inputs.assert_not_called()
    assert calls == ["commit", "abort"]


def test_reuse_claim_not_committed_when_reconstruction_cannot_start(monkeypatch):
    _, _, consumer, _, task, tracker, state, topology, _ = _reuse_setup(
        monkeypatch, lost={1}, claim={0}
    )
    tracker.register_task_failed.side_effect = ValueError("broken lineage")

    assert not _recover(topology, tracker, state, task, _lost_error())

    consumer.commit_reused_inputs.assert_not_called()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
