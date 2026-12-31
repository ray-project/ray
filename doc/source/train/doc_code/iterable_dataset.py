# flake8: noqa
# isort: skip_file

# __iterable_dataset_start__
import itertools

import ray.train
import ray.train.torch
from torch.utils.data import DataLoader, IterableDataset, get_worker_info


class ShardedStream(IterableDataset):
    def __init__(self, stream, rank, world_size):
        self.stream = stream
        self.rank = rank
        self.world_size = world_size

    def __iter__(self):
        # Each process that the DataLoader starts iterates over its own copy.
        info = get_worker_info()
        loader_id, num_loaders = (info.id, info.num_workers) if info else (0, 1)
        shard = self.rank * num_loaders + loader_id
        return itertools.islice(
            self.stream, shard, None, self.world_size * num_loaders
        )


def train_func():
    context = ray.train.get_context()
    dataset = ShardedStream(
        range(80), context.get_world_rank(), context.get_world_size()
    )
    data_loader = DataLoader(dataset, batch_size=5, num_workers=2)
    data_loader = ray.train.torch.prepare_data_loader(data_loader)
    # __iterable_dataset_end__

    samples = [sample for batch in data_loader for sample in batch.tolist()]
    samples_per_worker = [None] * context.get_world_size()
    torch.distributed.all_gather_object(samples_per_worker, samples)
    assert [len(samples) for samples in samples_per_worker] == [40, 40]
    assert sorted(itertools.chain(*samples_per_worker)) == list(range(80))


import torch
from ray.train import ScalingConfig
from ray.train.torch import TorchTrainer

TorchTrainer(train_func, scaling_config=ScalingConfig(num_workers=2)).fit()
