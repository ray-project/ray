import os
import random
import time
from unittest import mock

import numpy as np
import pandas as pd
import pytest
import xgboost
from sklearn.datasets import load_breast_cancer
from sklearn.model_selection import train_test_split

import ray
from ray.data import ExecutionOptions
from ray.train import DataConfig, ScalingConfig
from ray.train.constants import TRAIN_DATASET_KEY
from ray.train.v2._internal.constants import is_v2_enabled
from ray.train.xgboost import (
    RayTrainReportCallback,
    XGBoostTrainer,
    ext_mem_quantile_dmatrix,
)

assert is_v2_enabled()


@pytest.fixture
def ray_start_4_cpus():
    address_info = ray.init(num_cpus=4)
    yield address_info
    # The code after the yield will run as teardown code.
    ray.shutdown()


scale_config = ScalingConfig(num_workers=2)

data_raw = load_breast_cancer()
dataset_df = pd.DataFrame(data_raw["data"], columns=data_raw["feature_names"])
dataset_df["target"] = data_raw["target"]
train_df, test_df = train_test_split(dataset_df, test_size=0.3)

params = {
    "tree_method": "approx",
    "objective": "binary:logistic",
    "eval_metric": ["logloss", "error"],
}


def test_fit(ray_start_4_cpus):
    @ray.remote
    class ValidationCollector:
        def __init__(self):
            self.validation_scores = {}

        def report(self, rank, logloss, error):
            self.validation_scores[rank] = {
                "logloss": logloss,
                "error": error,
            }

        def get_validation_scores(self):
            return self.validation_scores

    # Ensure all workers have the same model in data parallel training
    # by comparing their validation scores.
    # Comparing xgboost models directly seems less reliable.
    collector = ValidationCollector.remote()

    def xgboost_train_fn_per_worker(
        label_column: str,
        dataset_keys: set,
    ):
        checkpoint = ray.train.get_checkpoint()
        starting_model = None
        remaining_iters = 10
        if checkpoint:
            starting_model = RayTrainReportCallback.get_model(checkpoint)
            starting_iter = starting_model.num_boosted_rounds()
            remaining_iters = remaining_iters - starting_iter

        train_ds_iter = ray.train.get_dataset_shard(TRAIN_DATASET_KEY)
        train_df = train_ds_iter.materialize().to_pandas()

        eval_ds_iters = {
            k: ray.train.get_dataset_shard(k)
            for k in dataset_keys
            if k != TRAIN_DATASET_KEY
        }
        eval_dfs = {k: d.materialize().to_pandas() for k, d in eval_ds_iters.items()}

        train_X, train_y = train_df.drop(label_column, axis=1), train_df[label_column]
        dtrain = xgboost.DMatrix(train_X, label=train_y)

        # NOTE: Include the training dataset in the evaluation datasets.
        # This allows `train-*` metrics to be calculated and reported.
        evals = [(dtrain, TRAIN_DATASET_KEY)]

        for eval_name, eval_df in eval_dfs.items():
            eval_X, eval_y = eval_df.drop(label_column, axis=1), eval_df[label_column]
            evals.append((xgboost.DMatrix(eval_X, label=eval_y), eval_name))

        evals_result = {}
        xgboost.train(
            params,
            dtrain=dtrain,
            evals=evals,
            evals_result=evals_result,
            num_boost_round=remaining_iters,
            xgb_model=starting_model,
        )
        collector.report.remote(
            ray.train.get_context().get_world_rank(),
            evals_result["valid"]["logloss"],
            evals_result["valid"]["error"],
        )

    train_dataset = ray.data.from_pandas(train_df)
    valid_dataset = ray.data.from_pandas(test_df)
    trainer = XGBoostTrainer(
        train_loop_per_worker=lambda: xgboost_train_fn_per_worker(
            label_column="target",
            dataset_keys={TRAIN_DATASET_KEY, "valid"},
        ),
        scaling_config=scale_config,
        # Sharding the validation dataset across workers is ok because xgboost allreduces metrics.
        # See https://github.com/dmlc/xgboost/blob/d0135d0f43ff91e738edcbcea54e44b50d336adf/python-package/xgboost/callback.py#L131.
        datasets={TRAIN_DATASET_KEY: train_dataset, "valid": valid_dataset},
    )
    result = trainer.fit()
    validation_scores = ray.get(collector.get_validation_scores.remote())
    assert validation_scores[0]["logloss"] == pytest.approx(
        validation_scores[1]["logloss"], abs=1e-6
    )
    assert validation_scores[0]["error"] == pytest.approx(
        validation_scores[1]["error"], abs=1e-6
    )
    with pytest.raises(DeprecationWarning):
        XGBoostTrainer.get_model(result.checkpoint)


def test_ext_mem_quantile_dmatrix(ray_start_4_cpus, tmp_path):
    ds = ray.data.from_pandas(train_df)
    ds.context.execution_options.preserve_order = True
    dtrain = ext_mem_quantile_dmatrix(
        ds.iterator(), label="target", cache_prefix=str(tmp_path / "cache")
    )

    assert isinstance(dtrain, xgboost.ExtMemQuantileDMatrix)
    # XGBoost keeps the training data in cache files under the prefix.
    assert any(name.startswith("cache") for name in os.listdir(tmp_path))
    np.testing.assert_array_equal(dtrain.get_label(), train_df["target"])

    # A one-batch shard sketches like the in-memory matrix, so the models match.
    train_X, train_y = train_df.drop("target", axis=1), train_df["target"]
    in_memory = xgboost.QuantileDMatrix(train_X, label=train_y)
    test_X = xgboost.DMatrix(test_df.drop("target", axis=1))
    hist_params = {**params, "tree_method": "hist"}
    np.testing.assert_allclose(
        xgboost.train(hist_params, dtrain, num_boost_round=10).predict(test_X),
        xgboost.train(hist_params, in_memory, num_boost_round=10).predict(test_X),
    )


def test_ext_mem_quantile_dmatrix_requires_preserve_order(ray_start_4_cpus):
    ds = ray.data.from_pandas(train_df)
    ds.context.execution_options.preserve_order = False
    with pytest.raises(ValueError, match="preserve_order=True"):
        ext_mem_quantile_dmatrix(ds.iterator(), label="target")


def test_ext_mem_quantile_dmatrix_reads_same_batches_every_pass(ray_start_4_cpus):
    def jitter(batch):
        # Random task durations reorder the blocks unless the order is preserved.
        time.sleep(random.random() * 0.05)
        return batch

    # Blocks of different sizes, so a different block order changes the batches.
    sizes = range(10, 50)
    starts = np.cumsum([0, *sizes])
    ds = ray.data.from_pandas(
        [
            pd.DataFrame(
                {"x": np.arange(start, start + n), "y": np.arange(start, start + n)}
            )
            for start, n in zip(starts, sizes)
        ]
    ).map_batches(jitter, batch_size=None)

    def read_like_xgboost(it, **kwargs):
        # XGBoost reads the iterator three times to build the matrix on CPU.
        passes = []
        for _ in range(3):
            it.reset()
            labels = []
            while it.next(lambda data, label: labels.append(label.tolist())):
                pass
            passes.append(labels)
        return passes

    def train_fn():
        with mock.patch.object(xgboost, "ExtMemQuantileDMatrix", read_like_xgboost):
            passes = ext_mem_quantile_dmatrix(
                ray.train.get_dataset_shard("train"), label="y"
            )
        assert passes[0] and passes[0] == passes[1] == passes[2]

    XGBoostTrainer(
        train_fn,
        datasets={"train": ds},
        dataset_config=DataConfig(
            execution_options=ExecutionOptions(preserve_order=True)
        ),
        scaling_config=scale_config,
    ).fit()


# TODO: Unit test RayTrainReportCallback


if __name__ == "__main__":
    import sys

    import pytest

    sys.exit(pytest.main(["-v", "-x", __file__]))
