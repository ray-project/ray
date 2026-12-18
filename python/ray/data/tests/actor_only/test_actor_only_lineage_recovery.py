"""Ray Data lineage reconstruction on the actor-only backend: a lost block or a
dead actor is recovered by re-running its lineage. Without reconstruction the
backend still runs, with a warning (its actors are never restarted by Ray
core)."""
import logging
import os
import time

import numpy as np
import pytest

import ray
from ray.data._internal.execution.interfaces.physical_operator import DataOpTask
from ray.exceptions import ObjectLostError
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


def test_lost_output_is_reconstructed(ray_with_data_reconstruction, monkeypatch):
    """A block lost while being read is rebuilt from its seed input."""
    lost = []
    original = DataOpTask.on_data_ready

    def lose_once(self, *, max_to_read, metadata_fetcher):
        if "add_one" in self.operator_name and not lost and self.task_index() == 1:
            lost.append(self.task_index())
            raise ObjectLostError(ray.ObjectRef.nil().hex(), None, "injected by test")
        return original(
            self, max_to_read=max_to_read, metadata_fetcher=metadata_fetcher
        )

    monkeypatch.setattr(DataOpTask, "on_data_ready", lose_once)

    _assert_every_row_once(_two_stage_pipeline())
    assert lost == [1]


class _HoldLaterBlocks:
    """Adds one, but holds each batch from the second half of the rows until
    ``release`` exists. The test creates it once the consumer's failure is
    handled. Until then the producer still has tasks to launch, so its actors
    are not released (drained) and can stay charged for the failed task's
    inputs. Each row carries a payload so the blocks live in the object store,
    like real pipeline blocks."""

    def __init__(self, release: str):
        self._release = release

    def __call__(self, batch):
        if batch["id"].min() >= NUM_ROWS // 2:
            # Bounded, so a test that never releases fails instead of hanging.
            deadline = time.monotonic() + 60
            while not os.path.exists(self._release) and time.monotonic() < deadline:
                time.sleep(0.05)
        batch["id"] = batch["id"] + 1
        batch["payload"] = np.zeros((len(batch["id"]), 32 * 1024), dtype=np.uint8)
        return batch


class _ConsumeDieOnce:
    """Kills its actor process on its first batch."""

    def __init__(self, marker: str):
        self._marker = marker

    def __call__(self, batch):
        if not os.path.exists(self._marker):
            open(self._marker, "w").close()
            os._exit(1)
        return {"id": batch["id"]}


def _keep_only_id(batch):
    return {"id": batch["id"]}


@pytest.fixture
def held_producer_pipeline(monkeypatch, tmp_path):
    """Build a producer stage of 20 one-batch tasks whose second half waits
    until the executor has handled a lost consumer task, then a consumer stage
    of one actor that reads three producer blocks per task.

    Every looked-up block is reported on this (the only) node, except the
    inputs at the indices the test passes, which no node has: one node can't
    lose a block for real.
    """
    from ray.data._internal.execution import streaming_executor_state
    from ray.data._internal.experimental.execution import task_input_reuse

    release = str(tmp_path / "release")
    original = streaming_executor_state._reconstruct_lost_object

    def reconstruct_then_release(*args, **kwargs):
        try:
            return original(*args, **kwargs)
        finally:
            open(release, "w").close()

    monkeypatch.setattr(
        streaming_executor_state, "_reconstruct_lost_object", reconstruct_then_release
    )

    def build(consumer, *, lost_indices=(), **consumer_kwargs):
        node_id = ray.get_runtime_context().get_node_id()

        def locations(refs):
            return {
                ref: {"node_ids": [] if i in lost_indices else [node_id]}
                for i, ref in enumerate(refs)
            }

        monkeypatch.setattr(task_input_reuse, "get_local_object_locations", locations)
        return (
            ray.data.range(NUM_ROWS, override_num_blocks=20)
            .map_batches(
                _HoldLaterBlocks,
                fn_constructor_kwargs={"release": release},
                batch_size=10,
                compute=ray.data.ActorPoolStrategy(size=2),
            )
            .map_batches(
                consumer,
                batch_size=30,
                compute=ray.data.ActorPoolStrategy(size=1),
                # Different remote args keep the two stages unfused.
                num_cpus=0.5,
                **consumer_kwargs,
            )
        )

    return build


@pytest.mark.parametrize(
    "track, expected_seed_reruns",
    [pytest.param(False, 3, id="flag_off"), pytest.param(True, 1, id="flag_on")],
)
def test_lost_input_reuses_the_surviving_ones(
    ray_with_data_reconstruction,
    monkeypatch,
    caplog,
    propagate_logs,
    held_producer_pipeline,
    track,
    expected_seed_reruns,
):
    """A consumer task on three producer blocks loses the first one. With
    reuse, only that block's seed re-runs and the other two are reused; without
    it, all three seeds re-run. Every row arrives once either way."""
    from ray.data._internal.execution import execution_flags

    monkeypatch.setattr(execution_flags, "FT_TRACK_SURVIVING_INPUTS", track)
    lost = []
    original_on_data_ready = DataOpTask.on_data_ready

    def lose_once(self, *, max_to_read, metadata_fetcher):
        if "_keep_only_id" in self.operator_name and not lost:
            lost.append(self.task_index())
            raise ObjectLostError(ray.ObjectRef.nil().hex(), None, "injected by test")
        return original_on_data_ready(
            self, max_to_read=max_to_read, metadata_fetcher=metadata_fetcher
        )

    monkeypatch.setattr(DataOpTask, "on_data_ready", lose_once)
    ds = held_producer_pipeline(_keep_only_id, lost_indices={0})
    with caplog.at_level(logging.INFO, logger="ray.data"):
        _assert_every_row_once(ds)

    assert len(lost) == 1
    assert caplog.text.count("Re-injected seed task") == expected_seed_reruns
    assert ("reuses 2 of its 3 input block(s)" in caplog.text) == track


def test_dead_consumer_reruns_on_its_own_input(
    ray_with_data_reconstruction,
    caplog,
    propagate_logs,
    held_producer_pipeline,
    tmp_path,
):
    """A consumer task's own actor dies while all of its inputs are alive. The
    producer releases the task's whole input at once, so the task re-runs on it
    and no seed re-runs."""
    marker = str(tmp_path / "died")
    ds = held_producer_pipeline(
        _ConsumeDieOnce, fn_constructor_kwargs={"marker": marker}
    )
    with caplog.at_level(logging.INFO, logger="ray.data"):
        _assert_every_row_once(ds)

    assert os.path.exists(marker)
    assert "reuses 3 of its 3 input block(s)" in caplog.text
    assert "Its input set is complete" in caplog.text
    assert "Re-injected seed task" not in caplog.text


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


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
