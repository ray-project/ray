# This example mirrors python/ray/train/v2/examples/pytorch/torchft_linear_example.py,
# which CI tests with torchft installed (test_torchft_linear in
# python/ray/train/v2/tests/test_torch_trainer.py). This file is excluded from the
# doc code test target because the doc CI image doesn't have torchft.

# __torchft_quickstart_start__
from datetime import timedelta

import numpy as np
import torch
import torch.nn as nn
from torchft import (
    DistributedDataParallel,
    DistributedSampler,
    Manager,
    Optimizer,
    ProcessGroupGloo,
)
from torchft.checkpointing.pg_transport import PGTransport

import ray.train
from ray.train import FailureConfig, RunConfig, ScalingConfig
from ray.train.torch import TorchftConfig, TorchTrainer


class LinearDataset(torch.utils.data.Dataset):
    """y = a * x + b"""

    def __init__(self, a, b, size=1000):
        x = np.arange(0, 10, 10 / size, dtype=np.float32)
        self.x = torch.from_numpy(x)
        self.y = torch.from_numpy(a * x + b)

    def __getitem__(self, index):
        return self.x[index, None], self.y[index, None]

    def __len__(self):
        return len(self.x)


def train_func(config):
    num_steps = config.get("num_steps", 100)
    min_replicas = config.get("min_replicas", 1)

    context = ray.train.get_context()
    world_rank = context.get_world_rank()
    world_size = context.get_world_size()

    model = nn.Linear(1, 1)
    optimizer = torch.optim.SGD(model.parameters(), lr=1e-2)
    loss_fn = nn.MSELoss()

    # Step 1: Create the Manager.
    pg = ProcessGroupGloo(timeout=timedelta(seconds=30))
    transport = PGTransport(
        pg,
        timeout=timedelta(seconds=30),
        device=torch.device("cpu"),
    )

    def load_state_dict(state_dict):
        model.load_state_dict(state_dict["model"])
        optimizer.load_state_dict(state_dict["optim"])

    def state_dict():
        return {
            "model": model.state_dict(),
            "optim": optimizer.state_dict(),
        }

    manager = Manager(
        pg=pg,
        min_replica_size=min_replicas,
        load_state_dict=load_state_dict,
        state_dict=state_dict,
        world_size=1,
        rank=0,
        replica_id=f"train_ddp_{world_rank}",
        timeout=timedelta(seconds=60),
        checkpoint_transport=transport,
    )

    # Step 2: Wrap the model and optimizer.
    model = DistributedDataParallel(manager, model)
    optimizer = Optimizer(manager, optimizer)

    # Step 3: Shard the data.
    train_dataset = LinearDataset(2, 5)
    sampler = DistributedSampler(
        train_dataset,
        replica_rank=world_rank,
        num_replica_groups=world_size,
        group_rank=0,
        num_replicas=1,
        shuffle=False,
    )
    train_loader = torch.utils.data.DataLoader(
        train_dataset, batch_size=4, sampler=sampler
    )

    # Step 4: Train by step count, not epochs.
    train_iter = iter(train_loader)
    while manager.current_step() < num_steps:
        try:
            X, y = next(train_iter)
        except StopIteration:
            train_iter = iter(train_loader)
            X, y = next(train_iter)

        optimizer.zero_grad()
        pred = model(X)
        loss = loss_fn(pred, y)
        loss.backward()
        optimizer.step()

    ray.train.report({"loss": loss.item()})

    # Step 5: Shut down the Manager.
    manager.shutdown()


# Step 6: Configure the trainer.
trainer = TorchTrainer(
    train_func,
    train_loop_config={"num_steps": 100, "min_replicas": 1},
    scaling_config=ScalingConfig(num_workers=2),
    torch_config=TorchftConfig(lighthouse_kwargs={"min_replicas": 1}, backend="gloo"),
    run_config=RunConfig(failure_config=FailureConfig(max_failures=3)),
)
result = trainer.fit()
# __torchft_quickstart_end__
