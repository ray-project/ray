import json
import logging
import os
import pprint
import time
from typing import Dict, List, Optional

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


def validate_verify_training_rows_config(benchmark_config: BenchmarkConfig):
    if not benchmark_config.verify_training_rows:
        return
    # The label check maps the parquet data's WNID labels to IDs.
    assert benchmark_config.task == "image_classification"
    assert (
        benchmark_config.task_config.image_classification_data_format.value == "parquet"
    )
    assert benchmark_config.dataloader_type == DataloaderType.RAY_DATA
    assert benchmark_config.dataloader_config.limit_training_rows < 0
    assert benchmark_config.max_train_batches < 0
    # A restarted worker skips the batches it already processed.
    assert benchmark_config.max_failures == 0
    # The expected count depends on a fixed number of workers.
    assert benchmark_config.min_workers == benchmark_config.max_workers == 0


def check_training_rows(benchmark_config: BenchmarkConfig, metrics: Dict) -> List[str]:
    """Return why the epochs didn't deliver every training row once, if they
    didn't."""
    from constants import DatasetKey
    from image_classification.factory import get_imagenet_data_dirs
    from image_classification.imagenet import IMAGENET_WNID_TO_ID

    def to_label_ids(batch):
        return {"label_id": [IMAGENET_WNID_TO_ID[wnid] for wnid in batch["label"]]}

    labels = ray.data.read_parquet(
        get_imagenet_data_dirs(benchmark_config.task_config)[DatasetKey.TRAIN],
        columns=["label"],
    ).map_batches(to_label_ids)
    num_rows = labels.count()
    dataloader_config = benchmark_config.dataloader_config
    equal_split = (
        not dataloader_config.ray_data_push_based_split
        or dataloader_config.ray_data_push_split_equal
    )
    if equal_split:
        # An equal split drops the rows that don't divide evenly across workers,
        # so which rows arrive isn't known and only the count is checked.
        expected_rows = num_rows - num_rows % benchmark_config.num_workers
        expected_label_sum = None
    else:
        expected_rows = num_rows
        expected_label_sum = int(labels.sum("label_id"))

    failures = []
    for epoch in range(benchmark_config.num_epochs):
        rows = metrics[f"verify/epoch_{epoch}/received_rows"]
        label_sum = metrics[f"verify/epoch_{epoch}/received_label_sum"]
        if rows != expected_rows or (
            expected_label_sum is not None and label_sum != expected_label_sum
        ):
            expected = f"{expected_rows} rows"
            if expected_label_sum is not None:
                expected += f" with label sum {expected_label_sum}"
            failures.append(
                f"epoch {epoch} received {rows} rows with label sum {label_sum}, "
                f"expected {expected}."
            )
    return failures


def main(benchmark_config: Optional[BenchmarkConfig] = None):
    start_time = time.perf_counter()
    logging.basicConfig(level=logging.INFO)

    if benchmark_config is None:
        benchmark_config = cli_to_config()
    logger.info(
        "\nBenchmark config:\n" + pprint.pformat(benchmark_config.__dict__, indent=2)
    )
    validate_lineage_reconstruction_config(benchmark_config)
    validate_verify_training_rows_config(benchmark_config)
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

    node_killer = None
    if benchmark_config.chaos:
        # Deployed by `setup_chaos.py --no-start` in the prepare step.
        node_killer = ray.get_actor(
            "ResourceKiller", namespace="release_test_namespace"
        )
        node_killer.run.remote()
    try:
        trainer.fit()
    finally:
        if node_killer is not None:
            node_killer.stop_run.remote()

    end_time = time.perf_counter()

    with open(METRICS_OUTPUT_PATH, "r") as f:
        metrics = json.load(f)
    failures = []
    if node_killer is not None:
        killed_nodes = ray.get(node_killer.get_killed_nodes.remote())
        logger.info(f"{len(killed_nodes)} nodes were killed: {killed_nodes}")
        metrics["chaos/killed_nodes"] = len(killed_nodes)
        if not killed_nodes:
            failures.append("chaos killed no node, so the run tested no failure.")
    if benchmark_config.verify_training_rows:
        failures += check_training_rows(benchmark_config, metrics)

    final_metrics_str = (
        f"\nTotal training time: {end_time - start_time} seconds\n"
        "Final metrics:\n" + "-" * 80 + "\n" + pprint.pformat(metrics) + "\n" + "-" * 80
    )
    logger.info(final_metrics_str)

    # Write metrics as a release test result.
    safe_write_to_results_json(metrics)

    if failures:
        raise RuntimeError("Release test checks failed: " + " ".join(failures))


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
