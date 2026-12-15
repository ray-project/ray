"""How ``ExternalConsumerTasks`` applies the external tasks that consumers
report to the lineage tracker on the executor thread."""

import sys
from dataclasses import dataclass
from typing import List, Optional, cast

import pytest

from ray.data._internal.execution.external_consumer_tasks import (
    ExternalConsumerTasks,
    ExternalTaskLostInput,
)
from ray.data._internal.execution.interfaces.ref_bundle import (
    ReconstructionStamp,
    RefBundle,
)
from ray.data._internal.execution.lineage_tracker import LineageTracker
from ray.data._internal.execution.streaming_executor_state import (
    _reconstruct_lost_object,
)
from ray.data.exceptions import LineageReconstructionError
from ray.exceptions import ObjectLostError
from ray.types import ObjectRef


@dataclass(frozen=True)
class _FakeRef:
    id: str

    def hex(self) -> str:
        return self.id


@dataclass
class _FakeEntry:
    ref: ObjectRef


@dataclass
class _FakeBundle:
    blocks: List[_FakeEntry]
    reconstruction_stamp: Optional[ReconstructionStamp] = None


def _ref(ref_id: str) -> ObjectRef:
    return cast(ObjectRef, _FakeRef(ref_id))


def _bundle(
    refs: List[ObjectRef], stamp: Optional[ReconstructionStamp] = None
) -> RefBundle:
    """An output bundle holding ``refs``."""
    return cast(RefBundle, _FakeBundle([_FakeEntry(ref) for ref in refs], stamp))


def _produce(tracker: LineageTracker, producer: str, num_outputs: int):
    """Register ``producer`` and queue its outputs, the way the executor does.
    Returns the refs of the outputs."""
    tracker.register_task_submission(producer, [])
    refs = []
    for output_index in range(num_outputs):
        block_id = f"{producer}/block{output_index}"
        tracker.register_block_output(producer, block_id, output_index)
        tracker.register_block_queued(producer, output_index)
        refs.append(_ref(block_id))
    tracker.register_task_complete(producer, num_outputs=num_outputs)
    return refs


def _task_ids(tracker: LineageTracker) -> List[str]:
    """The tasks whose lineage the tracker still keeps."""
    return sorted(tracker._lineage_task_id_to_task_node)


def _lost_error() -> ObjectLostError:
    return ObjectLostError("00" * 28, None, "callsite")


def _take_and_submit(external_tasks: ExternalConsumerTasks, ref, stamp=None) -> int:
    external_tasks.track_output_awaiting_submission(_bundle([ref], stamp))
    return external_tasks.report_submission(ref, stamp)


def test_submit_and_lost_input_in_one_drain_registers_first():
    tracker = LineageTracker()
    [ref] = _produce(tracker, "seed", 1)
    external_tasks = ExternalConsumerTasks()
    error = _lost_error()

    handle = _take_and_submit(external_tasks, ref)
    external_tasks.report_lost_input(handle, error)
    failures = external_tasks.update_lineage(tracker)

    assert failures == [ExternalTaskLostInput(f"consumer:{handle}", frozenset(), error)]
    # The external task was registered as the seed's child, so it can be planned.
    seeds, plan_id = tracker.register_task_failed(f"consumer:{handle}")
    assert seeds == ["seed"]
    assert plan_id == f"consumer:{handle}"


def test_lost_input_without_lineage_tracker_is_returned():
    external_tasks = ExternalConsumerTasks()
    error = _lost_error()

    handle = _take_and_submit(external_tasks, _ref("block"))
    external_tasks.report_lost_input(handle, error)

    assert external_tasks.update_lineage(None) == [
        ExternalTaskLostInput(f"consumer:{handle}", frozenset(), error)
    ]


def test_lost_input_goes_back_to_its_split_even_if_the_split_finished():
    """The re-produced input goes back to the split that took the lost one, even
    if that split finished before the task was submitted. Sending it to another
    split would break an equal split's row counts."""
    external_tasks = ExternalConsumerTasks()
    ref = _ref("block")
    external_tasks.track_output_awaiting_submission(_bundle([ref]), 1)
    external_tasks.finish_split(1)
    handle = external_tasks.report_submission(ref, None, output_split_idx=1)
    external_tasks.report_lost_input(handle, _lost_error())

    [lost] = external_tasks.update_lineage(None)

    assert lost.output_split_idx == 1


def test_lost_input_without_recorded_lineage_cannot_be_reconstructed():
    """A block no tracked task produced, such as one an equal split sliced at
    the end of the epoch, has no lineage to re-produce it from, so its loss
    can't be reconstructed and fails the dataset."""
    tracker = LineageTracker()
    external_tasks = ExternalConsumerTasks()
    handle = _take_and_submit(external_tasks, _ref("sliced"))
    external_tasks.report_lost_input(handle, _lost_error())
    [lost] = external_tasks.update_lineage(tracker)

    with pytest.raises(LineageReconstructionError):
        _reconstruct_lost_object(
            {},
            tracker,
            lost.lineage_task_id,
            lost.reconstruction_plan_ids,
            lost.error,
        )


def test_reproduced_block_resubmits_under_its_stamp():
    tracker = LineageTracker()
    [ref] = _produce(tracker, "seed", 1)
    external_tasks = ExternalConsumerTasks()
    handle = _take_and_submit(external_tasks, ref)
    external_tasks.report_lost_input(handle, _lost_error())
    [lost] = external_tasks.update_lineage(tracker)
    _, plan_id = tracker.register_task_failed(lost.lineage_task_id)
    # The seed re-runs for the plan, the way the executor reports it.
    tracker.register_task_submission("seed", [], plan_id)
    tracker.register_block_queued("seed", 0, plan_id)
    tracker.register_task_complete(
        "seed", num_outputs=1, reconstruction_plan_id=plan_id
    )

    reproduced = _ref("seed/block0-retry")
    stamp = ReconstructionStamp(lost.lineage_task_id, frozenset({plan_id}))
    retry = _take_and_submit(external_tasks, reproduced, stamp)
    external_tasks.report_completion(retry)

    assert external_tasks.update_lineage(tracker) == []
    assert not external_tasks.has_unresolved()
    # The retry completing collects the lineage the lost input kept.
    assert _task_ids(tracker) == []


def test_unresolved_until_the_drain_applies_the_outcome():
    external_tasks = ExternalConsumerTasks()
    ref = _ref("block")

    external_tasks.track_output_awaiting_submission(_bundle([ref]))
    assert external_tasks.has_unresolved()
    handle = external_tasks.report_submission(ref, None)
    external_tasks.report_completion(handle)
    assert external_tasks.has_unresolved()

    external_tasks.update_lineage(None)
    assert not external_tasks.has_unresolved()


def test_failed_task_releases_its_lineage_without_reconstruction():
    tracker = LineageTracker()
    [ref] = _produce(tracker, "seed", 1)
    external_tasks = ExternalConsumerTasks()

    handle = _take_and_submit(external_tasks, ref)
    external_tasks.report_other_failure(handle)

    assert external_tasks.update_lineage(tracker) == []
    assert not external_tasks.has_unresolved()
    # A failed task is completed, so its lineage is collected.
    assert _task_ids(tracker) == []


def test_lost_input_reported_after_update_waits_for_the_next_update():
    tracker = LineageTracker()
    [ref] = _produce(tracker, "seed", 1)
    external_tasks = ExternalConsumerTasks()
    external_tasks.update_lineage(tracker)
    error = _lost_error()

    # Submitted and lost after this step's update.
    handle = _take_and_submit(external_tasks, ref)
    external_tasks.report_lost_input(handle, error)

    # The next step registers the task before returning its lost input.
    assert external_tasks.update_lineage(tracker) == [
        ExternalTaskLostInput(f"consumer:{handle}", frozenset(), error)
    ]
    seeds, _ = tracker.register_task_failed(f"consumer:{handle}")
    assert seeds == ["seed"]


def test_completed_external_tasks_garbage_collect_their_lineage():
    """Once every output of a task is consumed by a completed external task,
    its lineage is collected, through to the seed and its retained input."""
    tracker = LineageTracker()
    _produce(tracker, "seed", 1)
    tracker.register_seed_input("seed", cast(RefBundle, object()))
    tracker.register_task_submission(
        "map", tracker.resolve_dependencies(["seed/block0"])
    )
    map_refs = []
    for output_index in range(2):
        block_id = f"map/block{output_index}"
        tracker.register_block_output("map", block_id, output_index)
        tracker.register_block_queued("map", output_index)
        map_refs.append(_ref(block_id))
    tracker.register_task_complete("map", num_outputs=2)
    external_tasks = ExternalConsumerTasks()
    handles = [_take_and_submit(external_tasks, ref) for ref in map_refs]

    external_tasks.report_completion(handles[0])
    external_tasks.update_lineage(tracker)
    # The map's other output can still be lost, so its lineage is kept.
    assert _task_ids(tracker) == [f"consumer:{handles[1]}", "map", "seed"]

    external_tasks.report_completion(handles[1])
    external_tasks.update_lineage(tracker)
    assert _task_ids(tracker) == []


def test_output_awaiting_submission_keeps_its_lineage():
    tracker = LineageTracker()
    refs = _produce(tracker, "seed", 2)
    external_tasks = ExternalConsumerTasks()
    external_tasks.track_output_awaiting_submission(_bundle(refs))

    external_tasks.report_completion(external_tasks.report_submission(refs[0], None))
    external_tasks.update_lineage(tracker)
    assert _task_ids(tracker) == ["seed"]

    # The task for the other output resolves its producer, which is still
    # registered, so its input can be reconstructed.
    handle = external_tasks.report_submission(refs[1], None)
    external_tasks.report_lost_input(handle, _lost_error())
    [lost] = external_tasks.update_lineage(tracker)
    seeds, _ = tracker.register_task_failed(lost.lineage_task_id)
    assert seeds == ["seed"]


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))


def test_replicas_submit_the_same_block_independently():
    tasks = ExternalConsumerTasks()
    ref = _ref("shared")
    tasks.track_output_awaiting_submission(_bundle([ref]), 0)
    tasks.track_output_awaiting_submission(_bundle([ref]), 1)
    tasks.report_completion(tasks.report_submission(ref, None, output_split_idx=0))
    tasks.update_lineage(None)
    assert tasks.has_unresolved()
    tasks.finish_split(1)
    assert not tasks.has_unresolved()


def test_finished_split_releases_outputs_it_never_submitted():
    """A split that stops early can take an output and never submit a task for
    it. Finishing the split stops that output from holding the executor, without
    releasing the other split's."""
    external_tasks = ExternalConsumerTasks()
    stopped_ref, running_ref = _ref("stopped"), _ref("running")
    external_tasks.track_output_awaiting_submission(_bundle([stopped_ref]), 0)
    external_tasks.track_output_awaiting_submission(_bundle([running_ref]), 1)

    external_tasks.finish_split(0)
    assert external_tasks.has_unresolved()

    external_tasks.update_lineage(None)
    external_tasks.report_completion(
        external_tasks.report_submission(running_ref, None, output_split_idx=1)
    )
    external_tasks.update_lineage(None)
    assert not external_tasks.has_unresolved()

    # An output a finished split takes afterwards never holds the executor.
    external_tasks.track_output_awaiting_submission(_bundle([_ref("late")]), 0)
    assert not external_tasks.has_unresolved()
