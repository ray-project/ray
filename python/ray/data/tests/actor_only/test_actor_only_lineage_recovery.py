"""Ray Data lineage reconstruction on the actor-only backend: a lost block or a
dead actor is recovered by re-running its lineage. Without reconstruction the
backend still runs, with a warning (its actors are never restarted by Ray
core)."""
import logging
import os

import pytest

import ray
from ray.data._internal.execution.interfaces.op_runtime_metrics import OpRuntimeMetrics
from ray.data._internal.execution.interfaces.physical_operator import DataOpTask
from ray.exceptions import ObjectLostError, OutOfMemoryError, RayTaskError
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


def _fail_once(monkeypatch, error, *, after_outputs=0):
    """Fail task 1 of the map with ``error`` once ``after_outputs`` of its
    outputs reached the operator. Returns the list the number of outputs the
    task had queued when it failed is appended to."""
    failed = []
    outputs = []
    original_on_data_ready = DataOpTask.on_data_ready
    original_on_output = OpRuntimeMetrics.on_task_output_generated

    def count_outputs(self, task_index, output):
        if "add_one" in self._op.name and task_index == 1:
            outputs.append(output)
        return original_on_output(self, task_index, output)

    def fail_once(self, *, max_to_read, metadata_fetcher):
        if (
            "add_one" in self.operator_name
            and not failed
            and self.task_index() == 1
            and len(outputs) >= after_outputs
        ):
            failed.append(len(outputs))
            raise error
        return original_on_data_ready(
            self, max_to_read=max_to_read, metadata_fetcher=metadata_fetcher
        )

    monkeypatch.setattr(OpRuntimeMetrics, "on_task_output_generated", count_outputs)
    monkeypatch.setattr(DataOpTask, "on_data_ready", fail_once)
    return failed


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


@pytest.fixture
def ray_with_or_without_data_reconstruction(request):
    ray.shutdown()
    # Ray Core lineage reconstruction off turns Ray Data's on.
    ray.init(
        num_cpus=4,
        job_config=JobConfig(_disable_job_level_lineage_reconstruction=request.param),
    )
    yield
    ray.shutdown()


@pytest.mark.parametrize(
    "ray_with_or_without_data_reconstruction, outputs_before_oom",
    [
        pytest.param(True, 0, id="before_any_output"),
        pytest.param(True, 1, id="after_an_output"),
        pytest.param(False, 1, id="after_an_output_without_reconstruction"),
    ],
    indirect=["ray_with_or_without_data_reconstruction"],
)
def test_oom_killed_task_is_resubmitted_on_its_own_input(
    ray_with_or_without_data_reconstruction,
    outputs_before_oom,
    restore_data_context,
    monkeypatch,
    caplog,
    propagate_logs,
):
    """An OOM-killed task re-runs alone on its own input, without lineage
    reconstruction, and skips the outputs it already queued."""
    # One block per batch, so a task has queued outputs when it's OOM-killed.
    ray.data.DataContext.get_current().target_max_block_size = 1
    failed = _fail_once(
        monkeypatch, OutOfMemoryError("injected"), after_outputs=outputs_before_oom
    )

    with caplog.at_level(logging.INFO, logger="ray.data"):
        _assert_every_row_once(_two_stage_pipeline())
    resubmits = [
        record.args[2]
        for record in caplog.records
        if record.getMessage().startswith("Resubmitting task")
    ]
    # Outputs reach the operator a read at a time, so the task may have queued
    # more than ``outputs_before_oom``; the rerun skips exactly those.
    assert resubmits == failed and failed[0] >= outputs_before_oom
    assert "[lineage-reconstruction] Re-injected" not in caplog.text


def test_oom_killed_input_producer_counts_as_errored_block(
    ray_with_data_reconstruction, monkeypatch, caplog, propagate_logs
):
    """A task whose input's producer was OOM-killed gets the OOM wrapped in
    ``RayTaskError``. Its input is lost, so it isn't resubmitted: the error
    counts against ``max_errored_blocks`` like any other task error."""
    error = RayTaskError(
        "submit", "traceback", OutOfMemoryError("injected")
    ).as_instanceof_cause()
    failed = _fail_once(monkeypatch, error)

    with caplog.at_level(logging.INFO, logger="ray.data"):
        with pytest.raises(OutOfMemoryError):
            _two_stage_pipeline().take_all()
    assert failed == [0]
    assert "Resubmitting task" not in caplog.text
    assert "[lineage-reconstruction] Detected" not in caplog.text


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
