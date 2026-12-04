import os
import shutil
import sys
import tempfile
import unittest
from collections import namedtuple
from pathlib import Path
from types import SimpleNamespace
from typing import List, Optional, Tuple
from unittest.mock import MagicMock, patch

import mlflow.artifacts
import pyarrow.fs
import pytest
from mlflow.tracking import MlflowClient

import ray
from ray import tune
from ray._private.dict import flatten_dict
from ray.air._internal.mlflow import _MLflowLoggerUtil
from ray.air.integrations.mlflow import MLflowLoggerCallback, _NoopModule, setup_mlflow
from ray.train._internal.checkpoint_manager import _CheckpointManager
from ray.train._internal.session import _TrainingResult
from ray.train.torch import TorchTrainer
from ray.tune import Tuner


class MockTrial(
    namedtuple(
        "MockTrial",
        ["config", "trial_name", "trial_id", "local_path", "path", "run_metadata"],
        defaults=(None, None),
    )
):
    def __hash__(self):
        return hash(self.trial_id)

    def __str__(self):
        return self.trial_name


class Mock_MLflowLoggerUtil(_MLflowLoggerUtil):
    def __init__(self):
        super().__init__()
        self.saved_artifacts = []

    def save_artifacts(self, dir, run_id, artifact_path=None):
        self.saved_artifacts.append(
            {"dir": dir, "run_id": run_id, "artifact_path": artifact_path}
        )


def clear_env_vars():
    os.environ.pop("MLFLOW_EXPERIMENT_NAME", None)
    os.environ.pop("MLFLOW_EXPERIMENT_ID", None)


@pytest.fixture
def ray_start_4_cpus():
    """Automatically start and stop Ray for each test."""
    ray.init(num_cpus=4)
    yield
    ray.shutdown()


def test_setup_mlflow_in_train_worker(ray_start_4_cpus):
    """Test that setup_mlflow works in a Train worker."""

    def train_func(config):
        setup_mlflow(
            experiment_name="test_exp",
            create_experiment_if_not_exists=True,
        )

    trainer = TorchTrainer(train_func)
    trainer.fit()


def test_setup_mlflow_in_tune_trial(ray_start_4_cpus):
    """Test that setup_mlflow works in a Tune trial."""

    def train_func(config):
        setup_mlflow(
            experiment_name="test_exp",
            create_experiment_if_not_exists=True,
        )

    tuner = Tuner(train_func)
    result_grid = tuner.fit()

    assert all(res.error is None for res in result_grid)


def _make_trial(
    trial_dir: str, checkpoint_config: Optional[tune.CheckpointConfig] = None
) -> MockTrial:
    """Make a trial that keeps its checkpoints in `trial_dir`."""
    os.makedirs(trial_dir, exist_ok=True)
    return MockTrial(
        {},
        "trial1",
        0,
        "artifact",
        path=trial_dir,
        run_metadata=SimpleNamespace(
            checkpoint_manager=_CheckpointManager(checkpoint_config)
        ),
    )


def _register_checkpoint(trial: MockTrial, index: int, score: float = 0) -> str:
    """Write checkpoint_<index> to the trial's directory and register it."""
    checkpoint_dir = os.path.join(trial.path, f"checkpoint_{index:06d}")
    os.makedirs(checkpoint_dir)
    with open(os.path.join(checkpoint_dir, "model.txt"), "w") as f:
        f.write(str(index))
    trial.run_metadata.checkpoint_manager.register_checkpoint(
        _TrainingResult(
            checkpoint=tune.Checkpoint(checkpoint_dir), metrics={"score": score}
        )
    )
    return checkpoint_dir


def _end_trial_with_save_artifact(
    tmp_path: Path, trial: MockTrial, failed: bool = False
) -> MLflowLoggerCallback:
    """Start and end `trial` with an MLflowLoggerCallback(save_artifact=True)."""
    clear_env_vars()
    callback = MLflowLoggerCallback(
        tracking_uri=f"sqlite:///{tmp_path}/mlflow.db",
        experiment_name="save_artifact",
        save_artifact=True,
    )
    callback.setup()
    callback.on_trial_start(iteration=0, trials=[trial], trial=trial)
    if failed:
        callback.on_trial_error(iteration=0, trials=[trial], trial=trial)
    else:
        callback.on_trial_complete(iteration=0, trials=[trial], trial=trial)
    return callback


def _get_saved_artifacts(
    callback: MLflowLoggerCallback,
) -> List[Tuple[str, Optional[str]]]:
    """Return the (dir, artifact_path) pairs that `callback` saved, in order."""
    return [
        (artifact["dir"], artifact["artifact_path"])
        for artifact in callback.mlflow_util.saved_artifacts
    ]


@pytest.mark.parametrize(
    "checkpoint_config,scores,saved_indices",
    [
        pytest.param(None, [], [], id="no_checkpoints"),
        pytest.param(None, [1, 2, 3], [0, 1, 2], id="keep_all"),
        pytest.param(
            tune.CheckpointConfig(num_to_keep=1), [1, 2, 3], [2], id="num_to_keep"
        ),
        # Tune keeps the latest checkpoint even when it isn't among the best.
        pytest.param(
            tune.CheckpointConfig(
                num_to_keep=2,
                checkpoint_score_attribute="score",
                checkpoint_score_order="max",
            ),
            [5, 1, 4, 0],
            [0, 2, 3],
            id="best_and_latest",
        ),
    ],
)
@patch("ray.air.integrations.mlflow._MLflowLoggerUtil", Mock_MLflowLoggerUtil)
def test_save_artifact_checkpoints(tmp_path, checkpoint_config, scores, saved_indices):
    """Test that each best and latest checkpoint is saved to its own directory."""
    trial = _make_trial(str(tmp_path / "trial1"), checkpoint_config)
    for index, score in enumerate(scores):
        _register_checkpoint(trial, index, score)
    checkpoint_manager = trial.run_metadata.checkpoint_manager
    best_checkpoint_results = list(checkpoint_manager.best_checkpoint_results)

    callback = _end_trial_with_save_artifact(tmp_path, trial)

    names = [f"checkpoint_{index:06d}" for index in saved_indices]
    assert _get_saved_artifacts(callback) == [
        (os.path.join(trial.path, name), name) for name in names
    ] + [("artifact", None)]
    # Saving the checkpoints doesn't change the ones in the trial's `Result`.
    assert checkpoint_manager.best_checkpoint_results == best_checkpoint_results


@pytest.mark.parametrize("latest_checkpoint", ["other_trial", "none"])
@patch("ray.air.integrations.mlflow._MLflowLoggerUtil", Mock_MLflowLoggerUtil)
def test_save_artifact_skips_latest_checkpoint_set_by_pbt(tmp_path, latest_checkpoint):
    """Test that a latest checkpoint that PBT set is saved only if it's the trial's."""
    trial = _make_trial(
        str(tmp_path / "trial1"),
        tune.CheckpointConfig(
            num_to_keep=1,
            checkpoint_score_attribute="score",
            checkpoint_score_order="max",
        ),
    )
    _register_checkpoint(trial, 0, score=5)
    # Kept only because it's the latest, until PBT replaces the latest below.
    _register_checkpoint(trial, 1, score=1)
    if latest_checkpoint == "other_trial":
        # PBT makes the trial continue from another trial's checkpoint. The
        # directory names share a prefix.
        other_trial = _make_trial(str(tmp_path / "trial10"))
        checkpoint = tune.Checkpoint(_register_checkpoint(other_trial, 3))
    else:
        # PBT replay can set a result without a checkpoint.
        checkpoint = None
    trial.run_metadata.checkpoint_manager._latest_checkpoint_result = _TrainingResult(
        checkpoint=checkpoint, metrics={}
    )

    callback = _end_trial_with_save_artifact(tmp_path, trial)

    assert _get_saved_artifacts(callback) == [
        (os.path.join(trial.path, "checkpoint_000000"), "checkpoint_000000"),
        ("artifact", None),
    ]


@patch("ray.air.integrations.mlflow._MLflowLoggerUtil", Mock_MLflowLoggerUtil)
def test_save_artifact_skips_deleted_checkpoint(tmp_path):
    """Test that a checkpoint that Tune lists but that's gone isn't saved."""
    trial = _make_trial(str(tmp_path / "trial1"))
    _register_checkpoint(trial, 0)
    # As after restoring an experiment whose driver crashed.
    shutil.rmtree(_register_checkpoint(trial, 1))

    callback = _end_trial_with_save_artifact(tmp_path, trial)

    assert _get_saved_artifacts(callback) == [
        (os.path.join(trial.path, "checkpoint_000000"), "checkpoint_000000"),
        ("artifact", None),
    ]


@patch("ray.air.integrations.mlflow._MLflowLoggerUtil", Mock_MLflowLoggerUtil)
def test_save_artifact_failed_trial(tmp_path):
    """Test that a failed trial's checkpoints are saved and its run marked FAILED."""
    trial = _make_trial(str(tmp_path / "trial1"))
    checkpoint_dir = _register_checkpoint(trial, 0)

    callback = _end_trial_with_save_artifact(tmp_path, trial, failed=True)

    assert _get_saved_artifacts(callback) == [
        (checkpoint_dir, "checkpoint_000000"),
        ("artifact", None),
    ]
    run = callback.mlflow_util._mlflow.get_run(callback._trial_runs[trial])
    assert run.info.status == "FAILED"


class _FailingCheckpointsMLflowLoggerUtil(Mock_MLflowLoggerUtil):
    def save_artifacts(self, dir, run_id, artifact_path=None):
        if artifact_path:
            raise RuntimeError("Failed to upload checkpoint.")
        super().save_artifacts(dir, run_id, artifact_path)


@pytest.mark.parametrize("fail_on", ["storage", "upload"])
def test_save_artifact_checkpoint_failure(tmp_path, fail_on):
    """Test that a checkpoint that fails to save only logs a warning."""
    trial = _make_trial(str(tmp_path / "trial1"))
    _register_checkpoint(trial, 0)
    mlflow_util_cls = Mock_MLflowLoggerUtil
    if fail_on == "storage":
        # For example, expired credentials for remote storage.
        checkpoint_manager = trial.run_metadata.checkpoint_manager
        checkpoint = checkpoint_manager.latest_checkpoint_result.checkpoint
        checkpoint.filesystem = MagicMock(
            get_file_info=MagicMock(side_effect=OSError("Storage unavailable."))
        )
    else:
        mlflow_util_cls = _FailingCheckpointsMLflowLoggerUtil

    with patch("ray.air.integrations.mlflow._MLflowLoggerUtil", mlflow_util_cls):
        with patch("ray.air.integrations.mlflow.logger") as mock_logger:
            callback = _end_trial_with_save_artifact(tmp_path, trial)

    mock_logger.warning.assert_called_once()
    assert _get_saved_artifacts(callback) == [("artifact", None)]
    run = callback.mlflow_util._mlflow.get_run(callback._trial_runs[trial])
    assert run.info.status == "FINISHED"


@pytest.mark.parametrize("storage", ["local", "custom_fs"])
def test_save_artifact_in_tune_run(ray_start_4_cpus, tmp_path, storage):
    """Test that a Tune run saves the checkpoints it keeps, from any storage."""
    clear_env_vars()
    tracking_uri = f"sqlite:///{tmp_path}/mlflow.db"
    client = MlflowClient(tracking_uri=tracking_uri)
    # Keep the artifacts out of the default ./mlruns directory.
    experiment_id = client.create_experiment(
        "save_artifact", artifact_location=(tmp_path / "artifacts").as_uri()
    )

    if storage == "local":
        storage_kwargs = {"storage_path": str(tmp_path / "storage")}
    else:
        # Not a pyarrow LocalFileSystem, so checkpoints are downloaded first.
        (tmp_path / "custom_fs").mkdir()
        storage_kwargs = {
            "storage_path": "bucket",
            "storage_filesystem": pyarrow.fs.SubTreeFileSystem(
                str(tmp_path / "custom_fs"), pyarrow.fs.LocalFileSystem()
            ),
        }

    def train_fn(config):
        for i in range(3):
            with tempfile.TemporaryDirectory() as checkpoint_dir:
                with open(os.path.join(checkpoint_dir, "model.txt"), "w") as f:
                    f.write(str(i))
                tune.report(
                    {"score": i},
                    checkpoint=tune.Checkpoint.from_directory(checkpoint_dir),
                )

    tuner = tune.Tuner(
        train_fn,
        run_config=tune.RunConfig(
            checkpoint_config=tune.CheckpointConfig(num_to_keep=2),
            callbacks=[
                MLflowLoggerCallback(
                    tracking_uri=tracking_uri,
                    experiment_name="save_artifact",
                    save_artifact=True,
                )
            ],
            **storage_kwargs,
        ),
    )
    with patch("ray.air.integrations.mlflow.logger") as mock_logger:
        assert not tuner.fit().errors
    mock_logger.warning.assert_not_called()

    [run] = client.search_runs([experiment_id])
    artifacts = {a.path for a in client.list_artifacts(run.info.run_id)}
    assert {"checkpoint_000001", "checkpoint_000002"} <= artifacts
    assert "checkpoint_000000" not in artifacts
    assert {"params.json", "progress.csv", "result.json"} <= artifacts
    model_file = mlflow.artifacts.download_artifacts(
        run_id=run.info.run_id,
        artifact_path="checkpoint_000002/model.txt",
        dst_path=str(tmp_path / "download"),
        tracking_uri=tracking_uri,
    )
    with open(model_file) as f:
        assert f.read() == "2"


class MLflowTest(unittest.TestCase):
    def setUp(self):
        self.tracking_uri = "sqlite:///" + tempfile.mkdtemp() + "/mlflow.sqlite"
        self.registry_uri = "sqlite:///" + tempfile.mkdtemp() + "/mlflow.sqlite"

        client = MlflowClient(
            tracking_uri=self.tracking_uri, registry_uri=self.registry_uri
        )
        client.create_experiment(name="existing_experiment")
        # Mlflow > 2 creates a "Default" experiment which has ID 0, so we start our
        # test with ID 1.
        assert client.get_experiment_by_name("existing_experiment").experiment_id == "1"

    def tearDown(self) -> None:
        pass

    def testMlFlowLoggerCallbackConfig(self):
        # Explicitly pass in all args.
        logger = MLflowLoggerCallback(
            tracking_uri=self.tracking_uri,
            registry_uri=self.registry_uri,
            experiment_name="test_exp",
        )
        logger.setup()
        self.assertEqual(
            logger.mlflow_util._mlflow.get_tracking_uri(), self.tracking_uri
        )
        self.assertEqual(
            logger.mlflow_util._mlflow.get_registry_uri(), self.registry_uri
        )
        self.assertListEqual(
            [e.name for e in logger.mlflow_util._mlflow.search_experiments()],
            ["test_exp", "existing_experiment", "Default"],
        )
        self.assertEqual(logger.mlflow_util.experiment_id, "2")

        # Check if client recognizes already existing experiment.
        logger = MLflowLoggerCallback(
            experiment_name="existing_experiment",
            tracking_uri=self.tracking_uri,
            registry_uri=self.registry_uri,
        )
        logger.setup()
        self.assertEqual(logger.mlflow_util.experiment_id, "1")

        # Pass in experiment name as env var.
        clear_env_vars()
        os.environ["MLFLOW_EXPERIMENT_NAME"] = "test_exp"
        logger = MLflowLoggerCallback(
            tracking_uri=self.tracking_uri, registry_uri=self.registry_uri
        )
        logger.setup()
        self.assertEqual(logger.mlflow_util.experiment_id, "2")

        # Pass in existing experiment name as env var.
        clear_env_vars()
        os.environ["MLFLOW_EXPERIMENT_NAME"] = "existing_experiment"
        logger = MLflowLoggerCallback(
            tracking_uri=self.tracking_uri, registry_uri=self.registry_uri
        )
        logger.setup()
        self.assertEqual(logger.mlflow_util.experiment_id, "1")

        # Pass in existing experiment id as env var.
        clear_env_vars()
        os.environ["MLFLOW_EXPERIMENT_ID"] = "1"
        logger = MLflowLoggerCallback(
            tracking_uri=self.tracking_uri, registry_uri=self.registry_uri
        )
        logger.setup()
        self.assertEqual(logger.mlflow_util.experiment_id, "1")

        # Pass in non existing experiment id as env var.
        # This should create a new experiment.
        clear_env_vars()
        os.environ["MLFLOW_EXPERIMENT_ID"] = "500"
        with self.assertRaises(ValueError):
            logger = MLflowLoggerCallback(
                tracking_uri=self.tracking_uri, registry_uri=self.registry_uri
            )
            logger.setup()

        # Experiment id env var should take precedence over name env var.
        clear_env_vars()
        os.environ["MLFLOW_EXPERIMENT_NAME"] = "test_exp"
        os.environ["MLFLOW_EXPERIMENT_ID"] = "1"
        logger = MLflowLoggerCallback(
            tracking_uri=self.tracking_uri, registry_uri=self.registry_uri
        )
        logger.setup()
        self.assertEqual(logger.mlflow_util.experiment_id, "1")

        # Using tags
        tags = {"user_name": "John", "git_commit_hash": "abc123"}
        clear_env_vars()
        os.environ["MLFLOW_EXPERIMENT_NAME"] = "test_tags"
        os.environ["MLFLOW_EXPERIMENT_ID"] = "1"
        logger = MLflowLoggerCallback(
            tracking_uri=self.tracking_uri, registry_uri=self.registry_uri, tags=tags
        )
        logger.setup()
        self.assertEqual(logger.tags, tags)

    @patch("ray.air.integrations.mlflow._MLflowLoggerUtil", Mock_MLflowLoggerUtil)
    def testMlFlowLoggerLogging(self):
        clear_env_vars()
        trial_config = {"par1": "a", "par2": "b"}
        trial_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, trial_dir)
        trial = _make_trial(trial_dir)._replace(config=trial_config)
        checkpoint_dir = _register_checkpoint(trial, 0)

        logger = MLflowLoggerCallback(
            tracking_uri=self.tracking_uri,
            registry_uri=self.registry_uri,
            experiment_name="test1",
            save_artifact=True,
            tags={"hello": "world"},
        )
        logger.setup()

        # Check if run is created with proper tags.
        logger.on_trial_start(iteration=0, trials=[], trial=trial)
        all_runs = logger.mlflow_util._mlflow.search_runs(experiment_ids=["2"])
        self.assertEqual(len(all_runs), 1)
        # all_runs is a pandas dataframe.
        all_runs = all_runs.to_dict(orient="records")
        run = logger.mlflow_util._mlflow.get_run(all_runs[0]["run_id"])
        self.assertDictEqual(
            run.data.tags,
            {"hello": "world", "trial_name": "trial1", "mlflow.runName": "trial1"},
        )
        self.assertEqual(logger._trial_runs[trial], run.info.run_id)
        # Params should be logged.
        self.assertDictEqual(run.data.params, trial_config)

        # When same trial is started again, new run should not be created.
        logger.on_trial_start(iteration=0, trials=[], trial=trial)
        all_runs = logger.mlflow_util._mlflow.search_runs(experiment_ids=["2"])
        self.assertEqual(len(all_runs), 1)

        # Check metrics are logged properly.
        result = {
            "metric1": 0.8,
            "metric2": 1,
            "metric3": None,
            "training_iteration": 0,
        }
        logger.on_trial_result(0, [], trial, result)
        run = logger.mlflow_util._mlflow.get_run(run_id=run.info.run_id)
        # metric3 is not logged since it cannot be converted to float.
        self.assertDictEqual(
            run.data.metrics, {"metric1": 0.8, "metric2": 1.0, "training_iteration": 0}
        )

        # Check that the trial's checkpoint and then the files Tune writes for
        # the trial are logged as artifacts on termination.
        logger.on_trial_complete(0, [], trial)
        self.assertListEqual(
            logger.mlflow_util.saved_artifacts,
            [
                {
                    "dir": checkpoint_dir,
                    "run_id": run.info.run_id,
                    "artifact_path": "checkpoint_000000",
                },
                {"dir": "artifact", "run_id": run.info.run_id, "artifact_path": None},
            ],
        )

        # Check if params are logged at the end.
        run = logger.mlflow_util._mlflow.get_run(run_id=run.info.run_id)
        self.assertDictEqual(run.data.params, trial_config)

    @patch("ray.air.integrations.mlflow._MLflowLoggerUtil", Mock_MLflowLoggerUtil)
    def testMlFlowLoggerLogging_logAtEnd(self):
        clear_env_vars()
        trial_config = {"par1": "a", "par2": "b"}
        trial_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, trial_dir)
        trial = _make_trial(trial_dir)._replace(config=trial_config)
        _register_checkpoint(trial, 0)

        logger = MLflowLoggerCallback(
            tracking_uri=self.tracking_uri,
            registry_uri=self.registry_uri,
            experiment_name="test_log_at_end",
            tags={"hello": "world"},
            log_params_on_trial_end=True,
        )
        logger.setup()
        exp_id = logger.mlflow_util.experiment_id

        logger.on_trial_start(iteration=0, trials=[], trial=trial)
        all_runs = logger.mlflow_util._mlflow.search_runs(experiment_ids=[exp_id])
        self.assertEqual(len(all_runs), 1)
        # all_runs is a pandas dataframe.
        all_runs = all_runs.to_dict(orient="records")
        run = logger.mlflow_util._mlflow.get_run(all_runs[0]["run_id"])

        # Params should NOT be logged at start.
        self.assertDictEqual(run.data.params, {})

        # Check that params are logged at the end, and no artifacts are.
        logger.on_trial_complete(0, [], trial)
        run = logger.mlflow_util._mlflow.get_run(run_id=run.info.run_id)
        self.assertDictEqual(run.data.params, trial_config)
        self.assertListEqual(logger.mlflow_util.saved_artifacts, [])

    def testMlFlowSetupExplicit(self):
        clear_env_vars()
        trial_config = {"par1": 4, "par2": 9.0}

        # No MLflow config passed in.
        with self.assertRaises(ValueError):
            setup_mlflow(trial_config)

        # Invalid experiment-id
        with self.assertRaises(ValueError):
            setup_mlflow(trial_config, experiment_id="500")

        # Set to experiment that does not already exist.
        with self.assertRaises(ValueError):
            setup_mlflow(
                trial_config,
                experiment_id="500",
                experiment_name="new_experiment",
                tracking_uri=self.tracking_uri,
            )

        mlflow = setup_mlflow(
            trial_config,
            experiment_id="500",
            experiment_name="existing_experiment",
            tracking_uri=self.tracking_uri,
        )
        mlflow.end_run()

    @patch("ray.train.get_context")
    def testMlFlowSetupRankNonRankZero(self, mock_get_context):
        """Assert that non-rank-0 workers get a noop module"""
        mock_context = MagicMock()
        mock_context.get_world_rank.return_value = 1

        mock_get_context.return_value = mock_context

        mlflow = setup_mlflow({})
        assert isinstance(mlflow, _NoopModule)

        mlflow.log_metrics()
        mlflow.sklearn.save_model(None, "model_directory")


class MLflowUtilTest(unittest.TestCase):
    def setUp(self):
        clear_env_vars()
        self.dirpath = tempfile.mkdtemp()
        import mlflow

        mlflow.set_tracking_uri("sqlite:///" + self.dirpath + "/mlflow.sqlite")
        mlflow.create_experiment(name="existing_experiment")

        self.mlflow_util = _MLflowLoggerUtil()
        self.tracking_uri = mlflow.get_tracking_uri()

    def tearDown(self):
        shutil.rmtree(self.dirpath)

    def test_experiment_id(self):
        self.mlflow_util.setup_mlflow(tracking_uri=self.tracking_uri, experiment_id="0")
        assert self.mlflow_util.experiment_id == "0"

    def test_experiment_id_env_var(self):
        os.environ["MLFLOW_EXPERIMENT_ID"] = "0"
        self.mlflow_util.setup_mlflow(tracking_uri=self.tracking_uri)
        assert self.mlflow_util.experiment_id == "0"
        del os.environ["MLFLOW_EXPERIMENT_ID"]

    def test_experiment_name(self):
        self.mlflow_util.setup_mlflow(
            tracking_uri=self.tracking_uri, experiment_name="existing_experiment"
        )
        assert self.mlflow_util.experiment_id == "1"

    def test_run_started_with_correct_experiment(self):
        experiment_name = "my_experiment_name"
        # Make sure run is started under the correct experiment.
        self.mlflow_util.setup_mlflow(
            tracking_uri=self.tracking_uri, experiment_name=experiment_name
        )
        run = self.mlflow_util.start_run(set_active=True)
        assert (
            run.info.experiment_id
            == self.mlflow_util._mlflow.get_experiment_by_name(
                experiment_name
            ).experiment_id
        )

        self.mlflow_util.end_run()

    def test_experiment_name_env_var(self):
        os.environ["MLFLOW_EXPERIMENT_NAME"] = "existing_experiment"
        self.mlflow_util.setup_mlflow(tracking_uri=self.tracking_uri)
        assert self.mlflow_util.experiment_id == "1"
        del os.environ["MLFLOW_EXPERIMENT_NAME"]

    def test_id_precedence(self):
        os.environ["MLFLOW_EXPERIMENT_ID"] = "0"
        self.mlflow_util.setup_mlflow(
            tracking_uri=self.tracking_uri, experiment_name="new_experiment"
        )
        assert self.mlflow_util.experiment_id == "0"
        del os.environ["MLFLOW_EXPERIMENT_ID"]

    def test_new_experiment(self):
        self.mlflow_util.setup_mlflow(
            tracking_uri=self.tracking_uri, experiment_name="new_experiment"
        )
        assert self.mlflow_util.experiment_id == "2"

    def test_setup_fail(self):
        with self.assertRaises(ValueError):
            self.mlflow_util.setup_mlflow(
                tracking_uri=self.tracking_uri,
                experiment_name="new_experiment2",
                create_experiment_if_not_exists=False,
            )

    def test_log_params(self):
        params = {"a": "a", "x": {"y": "z"}}
        self.mlflow_util.setup_mlflow(
            tracking_uri=self.tracking_uri, experiment_name="new_experiment"
        )
        run = self.mlflow_util.start_run()
        run_id = run.info.run_id
        self.mlflow_util.log_params(params_to_log=params, run_id=run_id)

        run = self.mlflow_util._mlflow.get_run(run_id=run_id)
        assert run.data.params == flatten_dict(params)

        params2 = {"b": "b"}
        self.mlflow_util.start_run(set_active=True)
        self.mlflow_util.log_params(params_to_log=params2, run_id=run_id)
        run = self.mlflow_util._mlflow.get_run(run_id=run_id)
        assert run.data.params == flatten_dict(
            {
                **params,
                **params2,
            }
        )

        self.mlflow_util.end_run()

    def test_log_metrics(self):
        metrics = {"a": 1.0, "x": {"y": 2.0}}
        self.mlflow_util.setup_mlflow(
            tracking_uri=self.tracking_uri, experiment_name="new_experiment"
        )
        run = self.mlflow_util.start_run()
        run_id = run.info.run_id
        self.mlflow_util.log_metrics(metrics_to_log=metrics, run_id=run_id, step=0)

        run = self.mlflow_util._mlflow.get_run(run_id=run_id)
        assert run.data.metrics == flatten_dict(metrics)

        metrics2 = {"b": 1.0}
        self.mlflow_util.start_run(set_active=True)
        self.mlflow_util.log_metrics(metrics_to_log=metrics2, run_id=run_id, step=0)
        assert self.mlflow_util._mlflow.get_run(
            run_id=run_id
        ).data.metrics == flatten_dict(
            {
                **metrics,
                **metrics2,
            }
        )
        self.mlflow_util.end_run()

    def test_save_artifacts_artifact_path(self):
        self.mlflow_util._mlflow.create_experiment(
            name="artifacts",
            artifact_location=Path(self.dirpath, "artifacts").as_uri(),
        )
        self.mlflow_util.setup_mlflow(
            tracking_uri=self.tracking_uri, experiment_name="artifacts"
        )
        run_id = self.mlflow_util.start_run().info.run_id
        artifact_dir = os.path.join(self.dirpath, "checkpoint")
        os.makedirs(artifact_dir)
        with open(os.path.join(artifact_dir, "model.txt"), "w") as f:
            f.write("model")

        self.mlflow_util.save_artifacts(
            dir=artifact_dir, run_id=run_id, artifact_path="checkpoint_000001"
        )

        client = self.mlflow_util._get_client()
        assert [a.path for a in client.list_artifacts(run_id)] == ["checkpoint_000001"]
        assert [a.path for a in client.list_artifacts(run_id, "checkpoint_000001")] == [
            "checkpoint_000001/model.txt"
        ]
        self.mlflow_util.end_run()

        # Without a run_id, the files go to the active run.
        run_id = self.mlflow_util.start_run(set_active=True).info.run_id
        self.mlflow_util.save_artifacts(dir=artifact_dir, artifact_path="checkpoint")
        assert [a.path for a in client.list_artifacts(run_id)] == ["checkpoint"]
        self.mlflow_util.end_run()


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
