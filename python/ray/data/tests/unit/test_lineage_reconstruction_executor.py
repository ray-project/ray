"""Unit tests of the streaming executor side of Ray Data lineage reconstruction.
"""

import inspect
import pickle
from typing import Type
from unittest.mock import MagicMock

import pytest

import ray
import ray.exceptions
from ray.data._internal.execution.interfaces.physical_operator import (
    DataOpTask,
    TaskFailure,
    classify_task_failure,
)
from ray.data._internal.execution.interfaces.ref_bundle import ReconstructionStamp
from ray.data._internal.execution.lineage_tracker import (
    LineageTracker,
    make_lineage_task_id,
    parse_lineage_task_id,
)
from ray.data._internal.execution.operators.task_pool_map_operator import (
    TaskPoolMapOperator,
)
from ray.data._internal.execution.streaming_executor_state import (
    _reconstruct_lost_object,
    recover_or_count_lost_output,
)
from ray.data._internal.experimental.execution.operators.actor_pool_map_operator import (
    ExperimentalActorPoolMapOperator,
)
from ray.data.context import DataContext
from ray.data.exceptions import LineageReconstructionError
from ray.exceptions import ObjectLostError, RayError, RayTaskError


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


def _route_lost_fetches(monkeypatch, *, drained: bool, num_lost: int, error=None):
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
    if error is None:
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
            ref.task_id.return_value = task.get_task_id()
            fetcher._results[ref] = error

    reconstructed = []

    def reconstruct(
        topology,
        lineage_tracker,
        lineage_task_id,
        failed_plan_ids,
        lost_error,
        abort_failed_task,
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


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(_lost_error(), id="lost-ref"),
        pytest.param(
            RayTaskError("producer", "traceback", _lost_error()).as_instanceof_cause(),
            id="producer-raised-object-loss",
        ),
    ],
)
def test_failed_fetch_of_a_drained_task_is_reconstructed(monkeypatch, error):
    """A drained task whose last metadata fetch was lost is reconstructed, not
    marked done first and its loss counted as an errored block."""
    calls, reconstructed, error, task = _route_lost_fetches(
        monkeypatch, drained=True, num_lost=1, error=error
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
# Classifying failures
# ---------------------------------------------------------------------------

LOST, OUT_OF_MEMORY, OTHER = TaskFailure

# How Ray Data classifies each Ray Core error, as (raised by Ray Core, raised inside
# the task). An error that isn't listed must be OTHER both ways, so if Ray Core adds
# an error that isn't, its test case fails until someone adds it here.
CORE_ERROR_TO_FAILURES = {
    "ActorDiedError": (LOST, LOST),
    "ObjectFetchTimedOutError": (LOST, LOST),
    "ObjectFreedError": (LOST, LOST),
    "ObjectLostError": (LOST, LOST),
    "ObjectReconstructionFailedError": (LOST, LOST),
    "OwnerDiedError": (LOST, LOST),
    "ReferenceCountingAssertionError": (LOST, LOST),
    "OutOfMemoryError": (OUT_OF_MEMORY, OTHER),
}

ALL_CORE_ERRORS = [
    error_cls
    for _, error_cls in inspect.getmembers(ray.exceptions, inspect.isclass)
    if issubclass(error_cls, RayError) and error_cls is not RayTaskError
]


def _classify(error_cls: Type[BaseException]) -> TaskFailure:
    # Skip ``__init__``: each error takes different arguments, and only the type
    # matters.
    return classify_task_failure(error_cls.__new__(error_cls))


@pytest.mark.parametrize("error_cls", [*ALL_CORE_ERRORS, ValueError])
def test_classify_task_failure(error_cls: Type[Exception]):
    # Ray Core raises an error from inside a task as a subclass of both types.
    in_task_cls = type("InTask", (RayTaskError, error_cls), {})

    failures = (_classify(error_cls), _classify(in_task_cls))

    assert failures == CORE_ERROR_TO_FAILURES.get(error_cls.__name__, (OTHER, OTHER))


@pytest.mark.parametrize(
    "op_cls, max_oom_retries, expected",
    [
        pytest.param(TaskPoolMapOperator, 2, {LOST}, id="task_backend"),
        pytest.param(
            ExperimentalActorPoolMapOperator, 2, {LOST, OUT_OF_MEMORY}, id="actor_only"
        ),
        pytest.param(
            ExperimentalActorPoolMapOperator, 0, {LOST}, id="actor_only_no_oom_retries"
        ),
    ],
)
def test_recoverable_failures(op_cls, max_oom_retries, expected):
    op = op_cls.__new__(op_cls)
    op._data_context = DataContext(
        lineage_reconstruction_max_consecutive_oom_retries=max_oom_retries
    )
    assert op._recoverable_failures() == expected


# ---------------------------------------------------------------------------
# Counting out-of-memory kills
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "end_attempt",
    [
        pytest.param(
            lambda tracker: tracker.register_task_complete("seed:0", num_outputs=1),
            id="completed",
        ),
        pytest.param(
            lambda tracker: tracker.reset_task_out_of_memory("seed:0"),
            id="failed_for_another_reason",
        ),
    ],
)
def test_out_of_memory_count_resets_on_any_other_outcome(end_attempt):
    tracker = LineageTracker()
    tracker.register_task_submission("seed:0", [])
    counts = [tracker.register_task_out_of_memory("seed:0") for _ in range(2)]
    end_attempt(tracker)
    counts.append(tracker.register_task_out_of_memory("seed:0"))

    assert counts == [1, 2, 1]


def test_lost_output_resets_the_out_of_memory_count():
    tracker = MagicMock(num_object_reconstruction_attempts=0)
    tracker.register_task_failed.return_value = (set(), "plan_a")

    recover_or_count_lost_output(
        topology={},
        lineage_tracker=tracker,
        state=MagicMock(),
        task=_abortable_task(MagicMock()),
        error=_lost_error(),
        max_errored_blocks=0,
        num_errored_blocks=0,
    )

    tracker.reset_task_out_of_memory.assert_called_once_with("seed:0")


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


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
