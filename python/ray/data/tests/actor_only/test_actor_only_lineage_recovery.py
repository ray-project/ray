"""Ray Data lineage reconstruction on the actor-only backend: a lost block or a
dead actor is recovered by re-running its lineage. Without reconstruction the
backend still runs, with a warning (its actors are never restarted by Ray
core)."""
import logging
import os
import threading

import numpy as np
import pytest

import ray
from ray.data._internal.execution.interfaces.physical_operator import DataOpTask
from ray.data.exceptions import LineageReconstructionError
from ray.exceptions import (
    ActorDiedError,
    ObjectLostError,
    OutOfMemoryError,
    RayTaskError,
)
from ray.job_config import JobConfig

NUM_ROWS = 200


@pytest.fixture
def ray_with_data_reconstruction():
    ray.shutdown()
    # Ray Core lineage reconstruction off turns Ray Data's on.
    ray.init(
        num_cpus=4,
        job_config=JobConfig(_disable_job_level_lineage_reconstruction=True),
    )
    yield
    ray.shutdown()


def _two_stage_pipeline(udf=None, **map_kwargs):
    def add_one(batch):
        batch["id"] = batch["id"] + 1
        return batch

    return ray.data.range(NUM_ROWS, override_num_blocks=10).map_batches(
        udf or add_one,
        batch_size=10,
        compute=ray.data.ActorPoolStrategy(size=2),
        **map_kwargs,
    )


def _assert_every_row_once(ds, offset=1):
    assert sorted(row["id"] for row in ds.take_all()) == [
        i + offset for i in range(NUM_ROWS)
    ]


def test_runs_without_data_reconstruction_with_warning(caplog, propagate_logs):
    ray.shutdown()
    ray.init(num_cpus=4)
    try:
        with caplog.at_level(logging.WARNING, logger="ray.data"):
            _assert_every_row_once(_two_stage_pipeline())
        assert "without Ray Data lineage reconstruction" in caplog.text
    finally:
        ray.shutdown()


def test_plan_reconstruction_does_not_support_runs_without_it(
    ray_with_data_reconstruction,
):
    """A limit (like a split, union or mix) isn't supported by lineage
    reconstruction: the dataset runs without it rather than being refused."""
    assert len(_two_stage_pipeline().limit(5).take_all()) == 5


def _lost_block_error() -> ObjectLostError:
    return ObjectLostError(ray.ObjectRef.nil().hex(), None, "injected by test")


def _inject_failure(
    monkeypatch: pytest.MonkeyPatch, error: Exception, *, every_attempt: bool
) -> list:
    """Fail the ``add_one`` task with index 1.

    Args:
        monkeypatch: The pytest fixture.
        error: The error to fail the task with.
        every_attempt: Whether to also fail each attempt to reconstruct the task.

    Returns:
        A list that gains the task's lineage task ID each time the task fails.
    """
    failed = []
    original = DataOpTask.on_data_ready

    def on_data_ready(self, **kwargs):
        if "add_one" in self.operator_name:
            first = not failed and self.task_index() == 1
            if first or (every_attempt and self.lineage_task_id in failed):
                failed.append(self.lineage_task_id)
                raise error
        return original(self, **kwargs)

    monkeypatch.setattr(DataOpTask, "on_data_ready", on_data_ready)
    return failed


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(_lost_block_error(), id="lost_block"),
        pytest.param(
            RayTaskError("task", "", _lost_block_error()).as_instanceof_cause(),
            id="lost_input_block",
        ),
        pytest.param(ActorDiedError(), id="actor_died"),
        pytest.param(OutOfMemoryError("injected by test"), id="out_of_memory"),
    ],
)
def test_failed_task_is_reconstructed(ray_with_data_reconstruction, monkeypatch, error):
    failed = _inject_failure(monkeypatch, error, every_attempt=False)

    _assert_every_row_once(_two_stage_pipeline())
    assert len(failed) == 1


@pytest.mark.parametrize(
    "max_retries, expected_error, match",
    [
        # Without retries, the task fails with the original error.
        pytest.param(0, OutOfMemoryError, "injected by test", id="no_retries"),
        pytest.param(1, LineageReconstructionError, "2 times in a row", id="1_retry"),
        pytest.param(2, LineageReconstructionError, "3 times in a row", id="2_retries"),
    ],
)
def test_repeated_out_of_memory_fails_the_dataset(
    ray_with_data_reconstruction,
    monkeypatch,
    restore_data_context,
    max_retries,
    expected_error,
    match,
):
    restore_data_context.lineage_reconstruction_max_consecutive_oom_retries = (
        max_retries
    )
    failed = _inject_failure(
        monkeypatch, OutOfMemoryError("injected by test"), every_attempt=True
    )

    with pytest.raises(expected_error, match=match):
        _two_stage_pipeline().take_all()

    # The first attempt and each retry of the same task.
    assert failed == [failed[0]] * (max_retries + 1)


class _DieOnce:
    """Kills its actor process the first time it sees row 57."""

    def __init__(self, marker: str):
        self._marker = marker

    def __call__(self, batch):
        if 57 in batch["id"] and not os.path.exists(self._marker):
            open(self._marker, "w").close()
            os._exit(1)
        batch["id"] = batch["id"] + 1
        return batch


def test_dead_actor_work_is_reconstructed(ray_with_data_reconstruction, tmp_path):
    """Ray core doesn't restart the actor; the sizer replaces it and lineage
    reconstruction re-runs the work it held."""
    marker = str(tmp_path / "died")
    ds = _two_stage_pipeline(_DieOnce, fn_constructor_kwargs={"marker": marker})

    _assert_every_row_once(ds)
    assert os.path.exists(marker)


@pytest.mark.parametrize("abort_task", [False, True])
def test_aborted_task_returns_output_room(
    ray_with_data_reconstruction, monkeypatch, restore_data_context, abort_task
):
    """Lineage reconstruction can abort a task on an actor that stays alive. The
    aborted task keeps yielding blocks that the executor never reads. Those blocks
    must not use up the actor's output room, or the actor can never yield again."""
    num_rows, num_outputs_per_actor = 40, 2
    row_bytes = 100 * 1024
    # One row per block, so each task of 10 rows yields far more blocks than the
    # actor may hold.
    restore_data_context.target_max_block_size = row_bytes

    def add_one(batch):
        for row_id in batch["id"]:
            yield {
                "id": [row_id + 1],
                "payload": np.zeros((1, row_bytes), dtype=np.uint8),
            }

    failed = (
        _inject_failure(monkeypatch, _lost_block_error(), every_attempt=False)
        if abort_task
        else []
    )
    ds = ray.data.range(num_rows, override_num_blocks=4).map_batches(
        add_one,
        batch_size=10,
        # A single actor, so no other actor can finish the work.
        compute=ray.data.ActorPoolStrategy(
            size=1, max_num_outputs_per_actor=num_outputs_per_actor
        ),
    )
    bundles, _, executor = ds._execute_to_iterator()
    assert executor is not None
    row_ids = []

    def read_rows():
        for bundle in bundles:
            for block in ray.get(list(bundle.block_refs)):
                row_ids.extend(block["id"].to_pylist())

    # Read on a separate thread, so a stuck dataset fails the test and doesn't hang.
    reader = threading.Thread(target=read_rows, daemon=True)
    reader.start()
    reader.join(timeout=30)
    is_stuck = reader.is_alive()
    # Stop a stuck reader before the fixture shuts Ray down.
    executor.shutdown(force=True)
    reader.join(timeout=30)

    assert not is_stuck, f"Stuck after {len(row_ids)} of {num_rows} rows"
    assert sorted(row_ids) == [i + 1 for i in range(num_rows)]
    assert len(failed) == int(abort_task)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
