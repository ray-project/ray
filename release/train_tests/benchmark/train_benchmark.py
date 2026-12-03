import json
import logging
import os
import pprint
import time
from typing import Optional

import ray.data
import ray.train
from ray._private.test_utils import safe_write_to_results_json
from ray.job_config import JobConfig
from ray.train.torch import TorchTrainer
from ray.train.v2._internal.util import date_str

from config import BenchmarkConfig, DataloaderType, cli_to_config
from benchmark_factory import BenchmarkFactory
from ray_dataloader_factory import RayDataLoaderFactory


logger = logging.getLogger(__name__)


METRICS_OUTPUT_PATH = "/mnt/cluster_storage/train_benchmark_metrics.json"


def train_fn_per_worker(config):
    factory: BenchmarkFactory = config["factory"]

    if factory.benchmark_config.task == "recsys":
        from recsys.torchrec_runner import TorchRecRunner

        runner = TorchRecRunner(factory)
    else:
        from runner import VanillaTorchRunner

        runner = VanillaTorchRunner(factory)

    runner.run()

    metrics = runner.get_metrics(
        dataset_creation_time=config.get("dataset_creation_time", 0)
    )
    if ray.train.get_context().get_world_rank() == 0:
        with open(METRICS_OUTPUT_PATH, "w") as f:
            json.dump(metrics, f)


def get_datasets_and_data_config(factory: BenchmarkFactory):
    dataloader_factory = factory.get_dataloader_factory()
    if isinstance(dataloader_factory, RayDataLoaderFactory):
        datasets = dataloader_factory.get_ray_datasets()
        data_config = dataloader_factory.get_ray_data_config()
    else:
        datasets = {}
        data_config = None

    return datasets, data_config


def validate_lineage_reconstruction_config(benchmark_config: BenchmarkConfig):
    """Reject configs that would silently turn Ray Data lineage reconstruction
    off, or hang on the unequal split it needs."""
    if not benchmark_config.ray_data_lineage_reconstruction:
        return
    dataloader_config = benchmark_config.dataloader_config
    # Ray Data lineage reconstruction only covers an unequal push-based split,
    # and a Limit operator or preserve_order turns it off for the whole plan.
    assert benchmark_config.dataloader_type == DataloaderType.RAY_DATA
    assert (
        dataloader_config.ray_data_push_based_split
    ), "--ray_data_lineage_reconstruction needs --ray_data_push_based_split=True."
    assert (
        not dataloader_config.ray_data_push_split_equal
    ), "--ray_data_lineage_reconstruction needs --ray_data_push_split_equal=False."
    assert (
        dataloader_config.limit_training_rows < 0
    ), "--ray_data_lineage_reconstruction needs --limit_training_rows=-1."
    assert not dataloader_config.preserve_order
    # An unequal split gives workers different batch counts, so a training step
    # that runs collectives would hang the workers that have batches left. Cap
    # every worker at the same batch count instead.
    assert benchmark_config.skip_train_step or benchmark_config.max_train_batches > 0, (
        "--ray_data_lineage_reconstruction with training needs "
        "--max_train_batches, since the split is unequal."
    )
    # The validation dataset is split unequally too, and a DDP forward pass
    # syncs buffers across workers, so validation steps are collectives.
    assert (
        benchmark_config.skip_validation_at_epoch_end
        or benchmark_config.skip_validation_step
    ), (
        "--ray_data_lineage_reconstruction needs "
        "--skip_validation_at_epoch_end=True or --skip_validation_step=True, "
        "since the split is unequal."
    )
    assert benchmark_config.validate_every_n_steps < 0


def main(benchmark_config: Optional[BenchmarkConfig] = None):
    start_time = time.perf_counter()
    logging.basicConfig(level=logging.INFO)

    if benchmark_config is None:
        benchmark_config = cli_to_config()
    logger.info(
        "\nBenchmark config:\n" + pprint.pformat(benchmark_config.__dict__, indent=2)
    )
    validate_lineage_reconstruction_config(benchmark_config)
    if benchmark_config.ray_data_lineage_reconstruction:
        assert ray.data.DataContext.get_current().enable_ray_data_reconstruction, (
            "Ray Data lineage reconstruction is off. Was the job started with "
            "JobConfig(_disable_job_level_lineage_reconstruction=True)?"
        )

    if benchmark_config.task == "image_classification":
        from image_classification.factory import ImageClassificationFactory

        factory = ImageClassificationFactory(benchmark_config)
    elif benchmark_config.task == "recsys":
        from recsys.recsys_factory import RecsysFactory

        factory = RecsysFactory(benchmark_config)
    else:
        raise ValueError(f"Unknown task: {benchmark_config.task}")

    datasets, data_config = get_datasets_and_data_config(factory)

    dataset_creation_time = time.perf_counter() - start_time

    trainer = TorchTrainer(
        train_loop_per_worker=train_fn_per_worker,
        train_loop_config={
            "factory": factory,
            "dataset_creation_time": dataset_creation_time,
        },
        scaling_config=ray.train.ScalingConfig(
            num_workers=benchmark_config.num_workers,
            use_gpu=not benchmark_config.mock_gpu,
            resources_per_worker={"MOCK_GPU": 1} if benchmark_config.mock_gpu else None,
        ),
        run_config=ray.train.RunConfig(
            storage_path=f"{os.environ['ANYSCALE_ARTIFACT_STORAGE']}/train_benchmark/",
            name=f"{benchmark_config.task}-{date_str(include_ms=True)}",
            failure_config=ray.train.FailureConfig(
                max_failures=benchmark_config.max_failures
            ),
        ),
        datasets=datasets,
        dataset_config=data_config,
    )

    trainer.fit()

    end_time = time.perf_counter()

    with open(METRICS_OUTPUT_PATH, "r") as f:
        metrics = json.load(f)

    final_metrics_str = (
        f"\nTotal training time: {end_time - start_time} seconds\n"
        "Final metrics:\n" + "-" * 80 + "\n" + pprint.pformat(metrics) + "\n" + "-" * 80
    )
    logger.info(final_metrics_str)

    # Write metrics as a release test result.
    safe_write_to_results_json(metrics)


if __name__ == "__main__":
    benchmark_config = cli_to_config()
    init_kwargs = {}
    if benchmark_config.ray_data_lineage_reconstruction:
        # Ray Data lineage reconstruction is gated on this job config. It also
        # turns Ray Core lineage reconstruction off for the job.
        init_kwargs["job_config"] = JobConfig(
            _disable_job_level_lineage_reconstruction=True
        )
    # Workers need to access the working directory module.
    ray.init(runtime_env={"working_dir": os.path.dirname(__file__)}, **init_kwargs)
    main(benchmark_config)
