import logging
import random
from pathlib import Path
from typing import List

import pyarrow.fs
import pytest

import ray.cloudpickle as ray_pickle
from ray.train import Checkpoint, CheckpointConfig
from ray.train._internal.checkpoint_manager import _CheckpointManager, _TrainingResult
from ray.train.constants import TUNE_ONLY_STORE_CHECKPOINT_SCORE_ATTRIBUTE


@pytest.fixture
def checkpoint_paths(tmp_path):
    checkpoint_paths = []
    for i in range(10):
        checkpoint_path = tmp_path / f"ckpt_{i}"
        checkpoint_path.mkdir()
        (checkpoint_path / "dummy.txt").write_text(f"{i}")
        checkpoint_paths.append(checkpoint_path)

    yield [str(path) for path in checkpoint_paths]


def test_unlimited_checkpoints(checkpoint_paths: List[str]):
    manager = _CheckpointManager(checkpoint_config=CheckpointConfig(num_to_keep=None))

    for i in range(10):
        manager.register_checkpoint(
            _TrainingResult(
                checkpoint=Checkpoint.from_directory(checkpoint_paths[i]),
                metrics={"iter": i},
            )
        )

    assert len(manager.best_checkpoint_results) == 10


def test_limited_checkpoints(checkpoint_paths: List[str]):
    manager = _CheckpointManager(checkpoint_config=CheckpointConfig(num_to_keep=2))

    for i in range(10):
        manager.register_checkpoint(
            _TrainingResult(
                checkpoint=Checkpoint.from_directory(checkpoint_paths[i]),
                metrics={"iter": i},
            )
        )

    assert len(manager.best_checkpoint_results) == 2

    # Keep the latest checkpoints if no metric is given.
    assert {
        tracked_checkpoint.metrics["iter"]
        for tracked_checkpoint in manager.best_checkpoint_results
    } == {8, 9}

    # The first 8 checkpoints should be deleted.
    for i in range(8):
        assert not Path(checkpoint_paths[i]).exists()

    assert Path(checkpoint_paths[8]).exists()
    assert Path(checkpoint_paths[9]).exists()


@pytest.mark.parametrize("num_to_keep", [None, 1, 3, 4])
@pytest.mark.parametrize("order", [None, "min", "max"])
def test_repeated_checkpoint_registration(num_to_keep, order, checkpoint_paths):
    config = CheckpointConfig(
        num_to_keep=num_to_keep,
        checkpoint_score_attribute="score" if order else None,
        checkpoint_score_order=order or "max",
    )
    manager = _CheckpointManager(config)

    for i, path in enumerate(checkpoint_paths):
        metrics = {"score": i, "iter": i}
        result = _TrainingResult(Checkpoint.from_directory(path), metrics)
        manager.register_checkpoint(result)
        before = list(manager.best_checkpoint_results)

        # A second SAVE RPC for the same function-trainable report may return
        # a separately deserialized Checkpoint pointing to the same directory.
        duplicate = ray_pickle.loads(ray_pickle.dumps(result))
        assert duplicate.checkpoint is not result.checkpoint
        manager.register_checkpoint(duplicate)

        assert manager.best_checkpoint_results == before
        assert manager.latest_checkpoint_result is result
        assert Path(path).exists()
        for retained in manager.best_checkpoint_results:
            assert Path(retained.checkpoint.path).exists()
            assert (
                int((Path(retained.checkpoint.path) / "dummy.txt").read_text())
                == retained.metrics["iter"]
            )

    assert len(manager.best_checkpoint_results) == (
        len(checkpoint_paths) if num_to_keep is None else num_to_keep
    )


@pytest.mark.parametrize("previous_uuid_state", ["valid", "missing", "none"])
@pytest.mark.parametrize("checkpoint_uuid_state", ["valid", "missing", "none"])
def test_register_distinct_checkpoints_with_optional_uuids(
    previous_uuid_state, checkpoint_uuid_state, checkpoint_paths
):
    manager = _CheckpointManager(CheckpointConfig(num_to_keep=2))
    results = []
    for i, uuid_state in enumerate((previous_uuid_state, checkpoint_uuid_state)):
        checkpoint = Checkpoint.from_directory(checkpoint_paths[i])
        if uuid_state == "missing":
            del checkpoint._uuid
        elif uuid_state == "none":
            checkpoint._uuid = None
        result = _TrainingResult(checkpoint, {"iter": i})

        assert manager.register_checkpoint(result)
        results.append(result)

    assert manager.best_checkpoint_results == results
    assert manager.latest_checkpoint_result is results[-1]
    assert all(Path(result.checkpoint.path).exists() for result in results)


def test_repeated_checkpoint_registration_after_pbt_restore(checkpoint_paths):
    manager = _CheckpointManager(CheckpointConfig(num_to_keep=3))
    result = _TrainingResult(
        Checkpoint.from_directory(checkpoint_paths[0]), {"iter": 0}
    )
    manager.register_checkpoint(result)

    # PBT changes the latest restore result without registering another save.
    donor = _TrainingResult(Checkpoint.from_directory(checkpoint_paths[1]), {"iter": 1})
    manager._latest_checkpoint_result = donor
    manager.register_checkpoint(ray_pickle.loads(ray_pickle.dumps(result)))
    assert manager.latest_checkpoint_result is donor
    assert manager.best_checkpoint_results == [result]

    new_result = _TrainingResult(
        Checkpoint.from_directory(checkpoint_paths[2]), {"iter": 2}
    )
    manager.register_checkpoint(new_result)
    assert manager.latest_checkpoint_result is new_result
    assert manager.best_checkpoint_results == [result, new_result]


def test_same_checkpoint_path_different_filesystems(tmp_path):
    # A path string is relative to its filesystem. Matching path strings are
    # not duplicates when the underlying filesystems differ.
    manager = _CheckpointManager(CheckpointConfig(num_to_keep=2))
    results = []
    for name in ("first", "second"):
        root = tmp_path / name
        (root / "checkpoint").mkdir(parents=True)
        filesystem = pyarrow.fs.SubTreeFileSystem(
            str(root), pyarrow.fs.LocalFileSystem()
        )
        result = _TrainingResult(
            Checkpoint(path="checkpoint", filesystem=filesystem), {"name": name}
        )
        manager.register_checkpoint(result)
        results.append(result)
    assert manager.best_checkpoint_results == results


def test_repeated_checkpoint_registration_after_legacy_restore(checkpoint_paths):
    manager = _CheckpointManager(CheckpointConfig(num_to_keep=2))
    result = _TrainingResult(
        Checkpoint.from_directory(checkpoint_paths[0]), {"iter": 0}
    )
    manager.register_checkpoint(result)
    # Simulate state persisted before the last-registration field was added.
    manager.__dict__.pop("_last_registered_checkpoint_result", None)
    manager.register_checkpoint(ray_pickle.loads(ray_pickle.dumps(result)))
    assert manager.best_checkpoint_results == [result]
    assert manager.latest_checkpoint_result is result


@pytest.mark.parametrize("order", ["min", "max"])
def test_keep_checkpoints_by_score(order, checkpoint_paths):
    num_to_keep = 2
    score_attribute = "score"

    manager = _CheckpointManager(
        checkpoint_config=CheckpointConfig(
            num_to_keep=num_to_keep,
            checkpoint_score_attribute=score_attribute,
            checkpoint_score_order=order,
        )
    )

    scores = []
    for i in range(10):
        score = random.random()
        manager.register_checkpoint(
            _TrainingResult(
                checkpoint=Checkpoint.from_directory(checkpoint_paths[i]),
                metrics={"iter": i, score_attribute: score},
            )
        )
        scores.append(score)

    sorted_scores = sorted(scores, reverse=order == "max")
    assert set(sorted_scores[:num_to_keep]) == {
        tracked_checkpoint.metrics[score_attribute]
        for tracked_checkpoint in manager.best_checkpoint_results
    }

    # Make sure the bottom checkpoints are deleted.
    best_checkpoint_iters = {
        tracked_checkpoint.metrics["iter"]
        for tracked_checkpoint in manager.best_checkpoint_results
    }
    for i, checkpoint_path in enumerate(checkpoint_paths):
        if i in best_checkpoint_iters or i == 9:
            # The checkpoint should only exist if it's one of the top K or the latest.
            assert Path(checkpoint_path).exists()
        else:
            assert not Path(checkpoint_path).exists()


@pytest.mark.parametrize("only_store_score_attr", [False, True])
@pytest.mark.parametrize(
    "metrics_fn",
    [
        lambda v: {"nested/score": v},
        lambda v: {"nested": {"score": v}},
    ],
)
def test_keep_latest_checkpoint(
    only_store_score_attr, metrics_fn, checkpoint_paths, monkeypatch
):
    if only_store_score_attr:
        monkeypatch.setenv(TUNE_ONLY_STORE_CHECKPOINT_SCORE_ATTRIBUTE, "1")
    manager = _CheckpointManager(
        checkpoint_config=CheckpointConfig(
            num_to_keep=2,
            checkpoint_score_attribute="nested/score",
            checkpoint_score_order="max",
        )
    )

    for i, score in enumerate([3.0, 2.0, 1.0]):
        manager.register_checkpoint(
            _TrainingResult(
                checkpoint=Checkpoint.from_directory(checkpoint_paths[i]),
                metrics=metrics_fn(score),
            )
        )

    assert len(manager.best_checkpoint_results) == 2
    assert manager.best_checkpoint_result.checkpoint.path == checkpoint_paths[0]

    # The latest checkpoint with the lowest score should not be deleted yet.
    assert manager.latest_checkpoint_result.checkpoint.path == checkpoint_paths[2]
    assert Path(checkpoint_paths[2]).exists()

    manager.register_checkpoint(
        _TrainingResult(
            checkpoint=Checkpoint.from_directory(checkpoint_paths[3]),
            metrics=metrics_fn(0.0),
        )
    )
    # A newer checkpoint came in. Even though the new one has a lower score, there are
    # already num_to_keep better checkpoints, so the previous one should be deleted.
    assert not Path(checkpoint_paths[2]).exists()

    # Quick sanity check to make sure that the new checkpoint is kept.
    assert manager.latest_checkpoint_result.checkpoint.path == checkpoint_paths[3]
    assert Path(checkpoint_paths[3]).exists()

    # The original 2 checkpoints should still exist
    assert Path(checkpoint_paths[0]).exists()
    assert Path(checkpoint_paths[1]).exists()


@pytest.mark.parametrize("order", ["min", "max"])
def test_checkpoint_without_score_ranks_worst(order, checkpoint_paths):
    """A checkpoint without the score attribute ranks below every scored
    checkpoint in either order."""
    manager = _CheckpointManager(
        checkpoint_config=CheckpointConfig(
            num_to_keep=2,
            checkpoint_score_attribute="score",
            checkpoint_score_order=order,
        )
    )

    # The best scores are 1 and 3 in "min" order, -1 and -3 in "max" order.
    sign = 1 if order == "min" else -1
    scores = [5, None, 3, 4, 1]
    for i, score in enumerate(scores):
        metrics = {"iter": i} if score is None else {"iter": i, "score": sign * score}
        manager.register_checkpoint(
            _TrainingResult(
                checkpoint=Checkpoint.from_directory(checkpoint_paths[i]),
                metrics=metrics,
            )
        )

    assert [
        tracked_checkpoint.metrics["iter"]
        for tracked_checkpoint in manager.best_checkpoint_results
    ] == [2, 4]
    assert not Path(checkpoint_paths[1]).exists()
    assert Path(checkpoint_paths[2]).exists()
    assert Path(checkpoint_paths[4]).exists()


@pytest.mark.parametrize("order", ["min", "max"])
def test_latest_checkpoint_without_score_is_not_best(order, checkpoint_paths):
    """A checkpoint without the score attribute is not the best checkpoint,
    even when it is the latest one."""
    manager = _CheckpointManager(
        checkpoint_config=CheckpointConfig(
            checkpoint_score_attribute="score",
            checkpoint_score_order=order,
        )
    )

    sign = 1 if order == "min" else -1
    scores = [3, 5, None]
    for i, score in enumerate(scores):
        metrics = {"iter": i} if score is None else {"iter": i, "score": sign * score}
        manager.register_checkpoint(
            _TrainingResult(
                checkpoint=Checkpoint.from_directory(checkpoint_paths[i]),
                metrics=metrics,
            )
        )

    assert manager.best_checkpoint_result.metrics["iter"] == 0
    assert [
        tracked_checkpoint.metrics["iter"]
        for tracked_checkpoint in manager.best_checkpoint_results
    ] == [2, 1, 0]


def test_missing_score_attribute_logged_once_per_checkpoint(
    checkpoint_paths, caplog, propagate_logs
):
    """The score is computed on every comparison during a sorted insert, so a
    checkpoint without the score attribute must not be logged on each one."""
    manager = _CheckpointManager(
        checkpoint_config=CheckpointConfig(checkpoint_score_attribute="score")
    )
    scores = [None, 1, None, 2, 3, 4]
    with caplog.at_level(
        logging.ERROR, logger="ray.train._internal.checkpoint_manager"
    ):
        for i, score in enumerate(scores):
            metrics = {} if score is None else {"score": score}
            manager.register_checkpoint(
                _TrainingResult(
                    checkpoint=Checkpoint.from_directory(checkpoint_paths[i]),
                    metrics=metrics,
                )
            )
    missing_score_errors = [
        r
        for r in caplog.records
        if "missing the checkpoint_score_attribute key (score)" in r.message
    ]
    assert len(missing_score_errors) == scores.count(None)


@pytest.mark.parametrize(
    "metrics",
    [
        {"nested": {"sub": {"attr": 5}}},
        {"nested": {"sub/attr": 5}},
        {"nested/sub": {"attr": 5}},
        {"nested/sub/attr": 5},
    ],
)
def test_nested_get_checkpoint_score(metrics):
    manager = _CheckpointManager(
        checkpoint_config=CheckpointConfig(
            num_to_keep=2,
            checkpoint_score_attribute="nested/sub/attr",
            checkpoint_score_order="max",
        )
    )

    tracked_checkpoint = _TrainingResult(checkpoint=None, metrics=metrics)
    assert manager._get_checkpoint_score(tracked_checkpoint) == (True, 5.0)


@pytest.mark.parametrize("has_score_attr", [True, False])
@pytest.mark.parametrize(
    "score_attr,metrics_fn",
    [
        ("score", lambda v: {"score": v}),
        ("nested/score", lambda v: {"nested/score": v}),
        ("nested/score", lambda v: {"nested": {"score": v}}),
    ],
)
def test_only_store_score_attr(
    has_score_attr, score_attr, metrics_fn, checkpoint_paths, monkeypatch
):
    monkeypatch.setenv(TUNE_ONLY_STORE_CHECKPOINT_SCORE_ATTRIBUTE, "1")

    # Set up CheckpointManager.
    if has_score_attr:
        checkpoint_config = CheckpointConfig(
            num_to_keep=None,
            checkpoint_score_attribute=score_attr,
            checkpoint_score_order="max",
        )
    else:
        checkpoint_config = CheckpointConfig(num_to_keep=None)
    manager = _CheckpointManager(checkpoint_config=checkpoint_config)

    # Ensure we insert TrainingResults with score in the right order.
    manager.register_checkpoint(
        _TrainingResult(
            checkpoint=Checkpoint.from_directory(checkpoint_paths[0]),
            metrics=metrics_fn(3.0),
        )
    )
    manager.register_checkpoint(
        _TrainingResult(
            checkpoint=Checkpoint.from_directory(checkpoint_paths[1]),
            metrics={**metrics_fn(1.0), "another_unsaved_metric": 6.0},
        )
    )
    manager.register_checkpoint(
        _TrainingResult(
            checkpoint=Checkpoint.from_directory(checkpoint_paths[2]),
            metrics={"another_unsaved_metric": 1.0},
        )
    )
    assert len(manager.best_checkpoint_results) == 3
    if has_score_attr:
        # The checkpoint without the score ranks worst.
        assert manager.best_checkpoint_results[0].metrics == {}
        assert manager.best_checkpoint_results[0].checkpoint.path == checkpoint_paths[2]
        assert manager.best_checkpoint_results[1].metrics == {score_attr: 1.0}
        assert manager.best_checkpoint_results[1].checkpoint.path == checkpoint_paths[1]
        assert manager.best_checkpoint_results[2].metrics == {score_attr: 3.0}
        assert manager.best_checkpoint_results[2].checkpoint.path == checkpoint_paths[0]
    else:
        assert manager.best_checkpoint_results[0].metrics == {}
        assert manager.best_checkpoint_results[0].checkpoint.path == checkpoint_paths[0]
        assert manager.best_checkpoint_results[1].metrics == {}
        assert manager.best_checkpoint_results[1].checkpoint.path == checkpoint_paths[1]
        assert manager.best_checkpoint_results[2].metrics == {}
        assert manager.best_checkpoint_results[2].checkpoint.path == checkpoint_paths[2]


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
