---
myst:
  html_meta:
    description: "Convert a PyTorch Lightning script to distributed training with Ray Train: the Lightning integration, checkpointing, and ScalingConfig."
---

(train-pytorch-lightning)=

# Get started with distributed training using PyTorch Lightning

```{include} /_includes/train/v1_deprecation.md
```

This tutorial shows how to convert an existing PyTorch Lightning script to use Ray Train.

You learn how to do the following:

1. Configure the Lightning `Trainer` to run distributed with Ray on the correct CPU or GPU device.
1. Configure the {ref}`training function <train-overview-training-function>` to save checkpoints so that training can recover from failures.
1. Configure {ref}`scaling <train-overview-scaling-config>` and CPU or GPU resource requirements for a training job.
1. Launch a distributed training job with a {class}`~ray.train.torch.TorchTrainer`.

## Quickstart

Here's the final code for reference:

```python
from ray.train.torch import TorchTrainer
from ray.train import ScalingConfig

def train_func():
    # Your PyTorch Lightning training code here.

scaling_config = ScalingConfig(num_workers=2, use_gpu=True)
trainer = TorchTrainer(train_func, scaling_config=scaling_config)
result = trainer.fit()
```

The code has three parts:

- `train_func` is the Python code that runs on each distributed training worker.
- {class}`~ray.train.ScalingConfig` defines the number of distributed training workers and whether to use GPUs.
- {class}`~ray.train.torch.TorchTrainer` launches the distributed training job.

Compare a PyTorch Lightning training script with and without Ray Train.

::::{tab-set}
:::{tab-item} PyTorch Lightning with Ray Train
```{code-block} python
:emphasize-lines: 11-12, 38, 52-57, 59, 63, 66-73

import os
import tempfile

import torch
from torch.utils.data import DataLoader
from torchvision.models import resnet18
from torchvision.datasets import FashionMNIST
from torchvision.transforms import ToTensor, Normalize, Compose
import lightning.pytorch as pl

import ray.train.lightning
from ray.train.torch import TorchTrainer

# Model, Loss, Optimizer
class ImageClassifier(pl.LightningModule):
    def __init__(self):
        super(ImageClassifier, self).__init__()
        self.model = resnet18(num_classes=10)
        self.model.conv1 = torch.nn.Conv2d(
            1, 64, kernel_size=(7, 7), stride=(2, 2), padding=(3, 3), bias=False
        )
        self.criterion = torch.nn.CrossEntropyLoss()

    def forward(self, x):
        return self.model(x)

    def training_step(self, batch, batch_idx):
        x, y = batch
        outputs = self.forward(x)
        loss = self.criterion(outputs, y)
        self.log("loss", loss, on_step=True, prog_bar=True)
        return loss

    def configure_optimizers(self):
        return torch.optim.Adam(self.model.parameters(), lr=0.001)


def train_func():
    # Data
    transform = Compose([ToTensor(), Normalize((0.28604,), (0.32025,))])
    data_dir = os.path.join(tempfile.gettempdir(), "data")
    train_data = FashionMNIST(root=data_dir, train=True, download=True, transform=transform)
    train_dataloader = DataLoader(train_data, batch_size=128, shuffle=True)

    # Training
    model = ImageClassifier()
    # [1] Configure PyTorch Lightning Trainer.
    trainer = pl.Trainer(
        max_epochs=10,
        devices="auto",
        accelerator="auto",
        strategy=ray.train.lightning.RayDDPStrategy(),
        plugins=[ray.train.lightning.RayLightningEnvironment()],
        callbacks=[ray.train.lightning.RayTrainReportCallback()],
        # [1a] Optionally, disable the default checkpointing behavior
        # in favor of the `RayTrainReportCallback` above.
        enable_checkpointing=False,
    )
    trainer = ray.train.lightning.prepare_trainer(trainer)
    trainer.fit(model, train_dataloaders=train_dataloader)

# [2] Configure scaling and resource requirements.
scaling_config = ray.train.ScalingConfig(num_workers=2, use_gpu=True)

# [3] Launch distributed training job.
trainer = TorchTrainer(
    train_func,
    scaling_config=scaling_config,
    # [3a] If running in a multi-node cluster, this is where you
    # should configure the run's persistent storage that is accessible
    # across all worker nodes.
    # run_config=ray.train.RunConfig(storage_path="s3://..."),
)
result: ray.train.Result = trainer.fit()

# [4] Load the trained model.
with result.latest_checkpoint.as_directory() as checkpoint_dir:
    model = ImageClassifier.load_from_checkpoint(
        os.path.join(
            checkpoint_dir,
            ray.train.lightning.RayTrainReportCallback.CHECKPOINT_NAME,
        ),
    )
```
:::

:::{tab-item} PyTorch Lightning
<!-- This snippet isn't tested because it doesn't use any Ray code. -->

```python
import torch
from torchvision.models import resnet18
from torchvision.datasets import FashionMNIST
from torchvision.transforms import ToTensor, Normalize, Compose
from torch.utils.data import DataLoader
import lightning.pytorch as pl

# Model, Loss, Optimizer
class ImageClassifier(pl.LightningModule):
    def __init__(self):
        super(ImageClassifier, self).__init__()
        self.model = resnet18(num_classes=10)
        self.model.conv1 = torch.nn.Conv2d(
            1, 64, kernel_size=(7, 7), stride=(2, 2), padding=(3, 3), bias=False
        )
        self.criterion = torch.nn.CrossEntropyLoss()

    def forward(self, x):
        return self.model(x)

    def training_step(self, batch, batch_idx):
        x, y = batch
        outputs = self.forward(x)
        loss = self.criterion(outputs, y)
        self.log("loss", loss, on_step=True, prog_bar=True)
        return loss

    def configure_optimizers(self):
        return torch.optim.Adam(self.model.parameters(), lr=0.001)

# Data
transform = Compose([ToTensor(), Normalize((0.28604,), (0.32025,))])
train_data = FashionMNIST(root='./data', train=True, download=True, transform=transform)
train_dataloader = DataLoader(train_data, batch_size=128, shuffle=True)

# Training
model = ImageClassifier()
trainer = pl.Trainer(max_epochs=10)
trainer.fit(model, train_dataloaders=train_dataloader)
```
:::
::::


## Set up a training function

```{include} common/torch-configure-train_func.md
```

Ray Train sets up your distributed process group on each worker. You only need to make a few changes to your Lightning `Trainer` definition.

```diff
 import lightning.pytorch as pl
-from pl.strategies import DDPStrategy
-from pl.plugins.environments import LightningEnvironment
+import ray.train.lightning

 def train_func():
     ...
     model = MyLightningModule(...)
     datamodule = MyLightningDataModule(...)

     trainer = pl.Trainer(
-        devices=[0, 1, 2, 3],
-        strategy=DDPStrategy(),
-        plugins=[LightningEnvironment()],
+        devices="auto",
+        accelerator="auto",
+        strategy=ray.train.lightning.RayDDPStrategy(),
+        plugins=[ray.train.lightning.RayLightningEnvironment()]
     )
+    trainer = ray.train.lightning.prepare_trainer(trainer)

     trainer.fit(model, datamodule=datamodule)
```

The following sections discuss each change.

The `datamodule` in this example is a standard Lightning `LightningDataModule`, which works with Ray Train unchanged. To compare it with Ray Data for loading and preprocessing, see {ref}`train-datasets-pytorch`.

### Configure the distributed strategy

Ray Train offers several distributed strategies for Lightning, each a subclass of a Lightning base strategy. They accept the same arguments as their base strategy classes, and internally they configure the root device and the distributed sampler arguments. {class}`~ray.train.lightning.RayDDPStrategy` disables `process_group_backend`, `timeout`, and `start_method`. Set them in {class}`~ray.train.torch.TorchConfig` instead. Choose from the following strategies:

- {class}`~ray.train.lightning.RayDDPStrategy`
- {class}`~ray.train.lightning.RayFSDPStrategy`
- {class}`~ray.train.lightning.RayDeepSpeedStrategy`


```diff
 import lightning.pytorch as pl
-from pl.strategies import DDPStrategy
+import ray.train.lightning

 def train_func():
     ...
     trainer = pl.Trainer(
         ...
-        strategy=DDPStrategy(),
+        strategy=ray.train.lightning.RayDDPStrategy(),
         ...
     )
     ...
```

### Configure the Ray cluster environment plugin

Ray Train also provides a {class}`~ray.train.lightning.RayLightningEnvironment` class as a specification for the Ray cluster. This utility class configures the worker's local, global, and node rank and world size.


```diff
 import lightning.pytorch as pl
-from pl.plugins.environments import LightningEnvironment
+import ray.train.lightning

 def train_func():
     ...
     trainer = pl.Trainer(
         ...
-        plugins=[LightningEnvironment()],
+        plugins=[ray.train.lightning.RayLightningEnvironment()],
         ...
     )
     ...
```


### Configure parallel devices

`TorchTrainer` already configures the correct `CUDA_VISIBLE_DEVICES` for you. Always use all available GPUs by setting `devices="auto"` and `accelerator="auto"`.


```diff
 import lightning.pytorch as pl

 def train_func():
     ...
     trainer = pl.Trainer(
         ...
-        devices=[0,1,2,3],
+        devices="auto",
+        accelerator="auto",
         ...
     )
     ...
```



### Save checkpoints for fault tolerance

To persist checkpoints so that training can recover from failures, add a {class}`ray.train.lightning.RayTrainReportCallback` utility callback to your Lightning `Trainer`.


```diff
 import lightning.pytorch as pl
 from ray.train.lightning import RayTrainReportCallback

 def train_func():
     ...
     trainer = pl.Trainer(
         ...
-        callbacks=[...],
+        callbacks=[..., RayTrainReportCallback()],
     )
     ...
```


Report metrics and checkpoints to Ray Train to support {ref}`fault-tolerant training <train-fault-tolerance>` and {ref}`hyperparameter optimization <train-tune>`.

You can also configure {ref}`asynchronous checkpointing <train-checkpoint-upload-mode-async>` and {ref}`asynchronous validation <train-validating-checkpoints>` through the callback. The `checkpoint_upload_mode` flag offloads checkpoint uploading to a Ray Train-managed background thread instead of blocking the Lightning training loop. The `validation` flag launches an asynchronous Ray task to validate the checkpoint instead of running `validation_step` synchronously in the training workers. This is incompatible with Lightning's [AsyncCheckpointIO](https://lightning.ai/docs/pytorch/stable/api/lightning.pytorch.plugins.io.AsyncCheckpointIO.html) plugin, because Ray Train needs to control the upload thread so it can wait for the upload to finish before committing the checkpoint.

```diff
 import lightning.pytorch as pl
 from ray.train.lightning import RayTrainReportCallback
+from ray.train import CheckpointUploadMode
+from ray.train import ValidationConfig, ValidationTaskConfig

 def train_func():
     ...
     trainer = pl.Trainer(
         ...
-        callbacks=[..., RayTrainReportCallback()],
+        callbacks=[..., RayTrainReportCallback(
+            checkpoint_upload_mode=CheckpointUploadMode.ASYNC,
+            validation=ValidationTaskConfig(fn_kwargs={}),
+        )],
     )
     ...

+def validation_fn(checkpoint):
+    # Load and validate the checkpoint, return metrics.
+    return {"val_score": ...}
+
+trainer = TorchTrainer(
+    train_func,
+    validation_config=ValidationConfig(fn=validation_fn),
+    ...
+)
```

The {class}`ray.train.lightning.RayTrainReportCallback` class provides only a simple implementation. You can {ref}`customize it further <train-dl-saving-checkpoints>`.

### Prepare your Lightning `Trainer`

Finally, pass your Lightning `Trainer` to {meth}`~ray.train.lightning.prepare_trainer` to validate your configurations.


```diff
 import lightning.pytorch as pl
 import ray.train.lightning

 def train_func():
     ...
     trainer = pl.Trainer(...)
+    trainer = ray.train.lightning.prepare_trainer(trainer)
     ...
```


```{include} common/torch-configure-run.md
:heading-offset: 1
```


## Next steps

After you convert your PyTorch Lightning training script to use Ray Train, explore the following resources:

* See the {ref}`user guides <train-user-guides>` to learn how to perform specific tasks.
* Browse the {doc}`examples <examples>` for end-to-end examples of how to use Ray Train.
* See the {ref}`API reference <train-api>` for details on the classes and methods in this tutorial.

## Version compatibility

The Ray project tests Ray Train with `pytorch_lightning` versions `1.8.6` and `2.6.1`. For full compatibility, use `pytorch_lightning>=1.6.5`. Earlier versions aren't prohibited but might cause unexpected issues. If you run into compatibility issues, consider upgrading your PyTorch Lightning version or [file an issue](https://github.com/ray-project/ray/issues).

:::{note}
If you're using Lightning 2.x, use the import path `lightning.pytorch.xxx` instead of `pytorch_lightning.xxx`.
:::

(lightning-trainer-migration-guide)=

## `LightningTrainer` migration guide

Ray 2.4 introduced `LightningTrainer`, which exposed a `LightningConfigBuilder` for defining configurations for `pl.LightningModule` and `pl.Trainer`. `LightningTrainer` then instantiated the model and trainer objects and ran a predefined training function in a black box. This design limited your control over the training code.

Ray 2.7 introduced the unified {class}`~ray.train.torch.TorchTrainer` API, which aligns more closely with standard PyTorch Lightning scripts and gives you more control over your native Lightning code.


::::{tab-set}
:::{tab-item} Deprecated `LightningTrainer`
<!-- This snippet isn't tested because it raises a hard deprecation warning. -->

```python
from ray.train.lightning import LightningConfigBuilder, LightningTrainer

config_builder = LightningConfigBuilder()
# [1] Collect model configs
config_builder.module(cls=MyLightningModule, lr=1e-3, feature_dim=128)

# [2] Collect checkpointing configs
config_builder.checkpointing(monitor="val_accuracy", mode="max", save_top_k=3)

# [3] Collect pl.Trainer configs
config_builder.trainer(
    max_epochs=10,
    accelerator="gpu",
    log_every_n_steps=100,
)

# [4] Build datasets on the head node
datamodule = MyLightningDataModule(batch_size=32)
config_builder.fit_params(datamodule=datamodule)

# [5] Execute the internal training function in a black box
ray_trainer = LightningTrainer(
    lightning_config=config_builder.build(),
    scaling_config=ScalingConfig(num_workers=4, use_gpu=True),
    run_config=RunConfig(
        checkpoint_config=CheckpointConfig(
            num_to_keep=3,
            checkpoint_score_attribute="val_accuracy",
            checkpoint_score_order="max",
        ),
    )
)
result = ray_trainer.fit()

# [6] Load the trained model from an opaque Lightning-specific checkpoint.
lightning_checkpoint = result.latest_checkpoint
model = lightning_checkpoint.get_model(MyLightningModule)
```
:::



:::{tab-item} `TorchTrainer`
<!-- This snippet isn't tested because it runs with 4 GPUs, and CI is only run with 1. -->

```python
import os

import lightning.pytorch as pl

import ray.train
from ray.train.torch import TorchTrainer
from ray.train.lightning import (
    RayDDPStrategy,
    RayLightningEnvironment,
    RayTrainReportCallback,
    prepare_trainer
)

def train_func():
    # [1] Create a Lightning model
    model = MyLightningModule(lr=1e-3, feature_dim=128)

    # [2] Report Checkpoint with callback
    ckpt_report_callback = RayTrainReportCallback()

    # [3] Create a Lightning Trainer
    trainer = pl.Trainer(
        max_epochs=10,
        log_every_n_steps=100,
        # New configurations below
        devices="auto",
        accelerator="auto",
        strategy=RayDDPStrategy(),
        plugins=[RayLightningEnvironment()],
        callbacks=[ckpt_report_callback],
    )

    # Validate your Lightning trainer configuration
    trainer = prepare_trainer(trainer)

    # [4] Build your datasets on each worker
    datamodule = MyLightningDataModule(batch_size=32)
    trainer.fit(model, datamodule=datamodule)

# [5] Explicitly define and run the training function
ray_trainer = TorchTrainer(
    train_func,
    scaling_config=ray.train.ScalingConfig(num_workers=4, use_gpu=True),
    run_config=ray.train.RunConfig(
        checkpoint_config=ray.train.CheckpointConfig(
            num_to_keep=3,
            checkpoint_score_attribute="val_accuracy",
            checkpoint_score_order="max",
        ),
    )
)
result = ray_trainer.fit()

# [6] Load the trained model from a simplified checkpoint interface.
checkpoint: ray.train.Checkpoint = result.latest_checkpoint
with checkpoint.as_directory() as checkpoint_dir:
    print("Checkpoint contents:", os.listdir(checkpoint_dir))
    checkpoint_path = os.path.join(checkpoint_dir, "checkpoint.ckpt")
    model = MyLightningModule.load_from_checkpoint(checkpoint_path)
```
:::
::::
