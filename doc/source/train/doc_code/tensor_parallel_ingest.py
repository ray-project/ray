"""Share one input pipeline across two pairs of tensor-parallel workers."""

import torch
import torch.distributed as dist

import ray
from ray import train
from ray.train._internal.push_based_data_config import PushBasedDataConfig
from ray.train.torch import TorchTrainer


def train_worker():
    rank = train.get_context().get_world_rank()
    groups = [dist.new_group(ranks=ranks) for ranks in ([0, 1], [2, 3])]
    shard = train.get_dataset_shard("train")

    # Compute [x, x + 1] @ [2, 3] with one input column per TP rank.
    column = rank % 2
    for batch in shard.iter_torch_batches(batch_size=3):
        x = batch["id"].float()
        output = (x + column) * (2 + column)
        dist.all_reduce(output, group=groups[rank // 2])
        torch.testing.assert_close(output, 5 * x + 3)


if __name__ == "__main__":
    TorchTrainer(
        train_worker,
        scaling_config=train.ScalingConfig(num_workers=4, use_gpu=False),
        datasets={"train": ray.data.range(64, override_num_blocks=16)},
        dataset_config=PushBasedDataConfig(consumers_per_split=2),
    ).fit()
