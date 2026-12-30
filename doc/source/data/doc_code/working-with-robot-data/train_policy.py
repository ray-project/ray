"""Train a policy that predicts the next actions from two cameras and the robot's state."""

# __read_start__
import ray

ROOT = "s3://anonymous@ray-example-data/lerobot/libero-mini"
CAMERAS = ["observation.images.image", "observation.images.wrist_image"]
FPS = 10
HORIZON = 16


def read_episodes(episodes):
    return ray.data.read_lerobot(
        ROOT,
        episodes=episodes,
        read_granularity="episode",
        # For each frame, return its action and the 15 actions after it.
        delta_timestamps={"action": [step / FPS for step in range(HORIZON)]},
    )


# __read_end__


# __prepare_start__
import json

import numpy as np
import torch
from torchvision.transforms.functional import resize


def prepare(batch):
    # Every row has the same statistics, because the rows come from one dataset.
    stats = json.loads(batch["stats"][0])

    # Vectors and images arrive as one array per row, so stack them.
    prepared = {"action_is_pad": np.stack(batch["action_is_pad"])}
    for key in ["observation.state", "action"]:
        mean, std = np.float32(stats[key]["mean"]), np.float32(stats[key]["std"])
        prepared[key] = (np.stack(batch[key]) - mean) / (std + 1e-6)
    for camera in CAMERAS:
        images = torch.from_numpy(np.stack(batch[camera])).permute(0, 3, 1, 2)
        prepared[camera] = resize(images, [96, 96]).numpy()
    return prepared


# __prepare_end__


# __loss_start__
def masked_l1(predicted, batch):
    """Return the sum of the errors of the real actions, and how many there are."""
    is_real = ~batch["action_is_pad"]
    error = (predicted - batch["action"]).abs().mean(dim=-1)
    return (error * is_real).sum(), is_real.sum()


# __loss_end__


# __train_start__
import os
import tempfile

import ray.train
from ray.train import Checkpoint, ScalingConfig
from ray.train.torch import TorchTrainer, get_device, prepare_model


class Policy(torch.nn.Module):
    def __init__(self, state_dim, action_dim):
        super().__init__()
        self.encoder = torch.nn.Sequential(
            torch.nn.Conv2d(3, 32, 5, stride=3),
            torch.nn.ReLU(),
            torch.nn.Conv2d(32, 64, 5, stride=3),
            torch.nn.ReLU(),
            torch.nn.AdaptiveAvgPool2d(4),
            torch.nn.Flatten(),
            torch.nn.Linear(64 * 4 * 4, 128),
        )
        self.head = torch.nn.Sequential(
            torch.nn.Linear(128 * len(CAMERAS) + state_dim, 256),
            torch.nn.ReLU(),
            torch.nn.Linear(256, HORIZON * action_dim),
            torch.nn.Unflatten(-1, (HORIZON, action_dim)),
        )

    def forward(self, batch):
        images = [self.encoder(batch[camera] / 255) for camera in CAMERAS]
        return self.head(torch.cat([*images, batch["observation.state"]], dim=-1))


def train_loop_per_worker(config):
    policy = Policy(state_dim=8, action_dim=7)
    # Train with `model`, and save `policy`, which has the same weights.
    model = prepare_model(policy)
    optimizer = torch.optim.AdamW(model.parameters(), lr=config["lr"])

    for epoch in range(config["epochs"]):
        model.train()
        for batch in ray.train.get_dataset_shard("train").iter_torch_batches(
            batch_size=32, local_shuffle_buffer_size=256, drop_last=True
        ):
            error, count = masked_l1(model(batch), batch)
            optimizer.zero_grad()
            (error / count).backward()
            optimizer.step()

        model.eval()
        totals = torch.zeros(2, device=get_device())
        with torch.no_grad():
            for batch in ray.train.get_dataset_shard("val").iter_torch_batches(
                batch_size=32
            ):
                totals += torch.stack(masked_l1(model(batch), batch))
        # Each worker saw only its part of the validation episodes.
        torch.distributed.all_reduce(totals)
        metrics = {"epoch": epoch, "val_l1": (totals[0] / totals[1]).item()}

        with tempfile.TemporaryDirectory() as tmpdir:
            checkpoint = None
            if ray.train.get_context().get_world_rank() == 0:
                torch.save(policy.state_dict(), os.path.join(tmpdir, "policy.pt"))
                checkpoint = Checkpoint.from_directory(tmpdir)
            ray.train.report(metrics, checkpoint=checkpoint)


trainer = TorchTrainer(
    train_loop_per_worker,
    train_loop_config={"lr": 3e-4, "epochs": 10},
    datasets={
        # Hold out whole episodes: frames of one episode look alike.
        "train": read_episodes([0, 1]).map_batches(prepare),
        "val": read_episodes([2]).map_batches(prepare),
    },
    # Set use_gpu=True to train on GPUs.
    scaling_config=ScalingConfig(num_workers=2, use_gpu=False),
)
result = trainer.fit()
print(result.metrics)
# __train_end__
