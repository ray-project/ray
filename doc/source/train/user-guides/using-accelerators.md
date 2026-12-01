---
myst:
  html_meta:
    description: "Configure Ray Train scale and accelerators: worker count, GPUs per worker, accelerator type, communication backend, and per-worker resources."
---

(train_scaling_config)=

# Configure scale and accelerators
Scale a Ray Train training run with a few lines of code. The main interface is the {class}`~ray.train.ScalingConfig`, which configures the number of workers and the resources each worker uses.

In this guide, a *worker* means a Ray Train distributed training worker, which is a {ref}`Ray actor <actor-key-concept>` that runs your training function.

(increasing-the-number-of-workers)=

## Increase the number of workers
To control parallelism in your training code, set the number of workers. Pass the `num_workers` attribute to the {class}`~ray.train.ScalingConfig`:

```{testcode}
from ray.train import ScalingConfig

scaling_config = ScalingConfig(
    num_workers=8
)
```

## Use accelerators

::::{tab-set}
:::{tab-item} GPU
:sync: GPU
To use GPUs, pass `use_gpu=True` to the {class}`~ray.train.ScalingConfig`. This requests one GPU per training worker. In the following example, training runs on 8 GPUs, with 8 workers that each use one GPU.

```{testcode}
from ray.train import ScalingConfig

scaling_config = ScalingConfig(
    num_workers=8,
    use_gpu=True
)
```
:::

:::{tab-item} TPU
:sync: TPU
To use TPUs, pass `use_tpu=True` to the {class}`~ray.train.ScalingConfig`. Also specify `topology` and `accelerator_type`.

By default, each worker maps to one TPU VM host, which matches host-level trainers such as {class}`~ray.train.v2.jax.JaxTrainer`. Set `num_workers` to a multiple of the hosts in a single slice. For example, a TPU v6e slice with a `4x4` topology has 4 hosts, so valid values include `num_workers=4` for one slice or `num_workers=8` for two slices.

For PyTorch workloads that use TorchTPU with {class}`~ray.train.torch.TorchTrainer`, set `resources_per_worker={"TPU": 1}` to launch one worker per logical TPU device, and set `num_workers` to a multiple of the logical TPU devices per slice. On TPU v6e `4x4` slices with 16 devices per slice, set `num_workers` to 16 for one slice or 32 for two slices.

For multi-slice TorchTPU runs, `TorchTrainer` reserves intact slices through {class}`~ray.util.tpu.SlicePlacementGroup` and configures inter-slice data center network (DCN) coordination automatically. For TPU7x, see {ref}`TPU7x logical devices <kuberay-tpu7x-dual-chiplet>`.

For details on how TPU topologies map to the number of hosts, see [Plan TPUs in GKE](https://cloud.google.com/kubernetes-engine/docs/concepts/plan-tpus).

```python
from ray.train import ScalingConfig

# Single slice: 4 v6e VMs in a 4x4 topology
scaling_config = ScalingConfig(
    num_workers=4,
    use_tpu=True,
    topology="4x4",
    accelerator_type="TPU-V6E",
)

# Multi-slice: 2 v6e slices, 8 VMs total
scaling_config = ScalingConfig(
    num_workers=8,
    use_tpu=True,
    topology="4x4",
    accelerator_type="TPU-V6E",
)

# Single slice with TorchTPU: 16 per-device workers on a v6e 4x4 slice
scaling_config = ScalingConfig(
    num_workers=16,
    use_tpu=True,
    topology="4x4",
    accelerator_type="TPU-V6E",
    resources_per_worker={"TPU": 1},
)

# Multi-slice with TorchTPU: 32 per-device workers across two v6e 4x4 slices
scaling_config = ScalingConfig(
    num_workers=32,
    use_tpu=True,
    topology="4x4",
    accelerator_type="TPU-V6E",
    resources_per_worker={"TPU": 1},
)
```
:::
::::


(using-accelerators-in-the-training-function)=

### Use accelerators in the training function

:::::{tab-set}
:::{tab-item} GPU
:sync: GPU
When you set `use_gpu=True`, Ray Train automatically sets up environment variables, such as `CUDA_VISIBLE_DEVICES`, in your training function so that your code can detect and use the GPUs.

Get the associated device with {func}`ray.train.torch.get_device`.

```{testcode}
import torch
from ray.train import ScalingConfig
from ray.train.torch import TorchTrainer, get_device


def train_func():
    assert torch.cuda.is_available()

    device = get_device()
    assert device == torch.device("cuda:0")

trainer = TorchTrainer(
    train_func,
    scaling_config=ScalingConfig(
        num_workers=1,
        use_gpu=True
    )
)
trainer.fit()
```
:::

::::{tab-item} TPU
:sync: TPU
When you set `use_tpu=True`, Ray Train configures the distributed environment for TPU execution on each worker. It assigns ranks by TPU slice, then by host in `TPU_WORKER_ID` order, then by lowest assigned TPU device ID, so each host's workers receive contiguous ranks. The specific initialization depends on the trainer you use, such as {class}`~ray.train.v2.jax.JaxTrainer`.

The following example shows a basic TPU training setup with {class}`~ray.train.v2.jax.JaxTrainer`:

```python
import ray.train
from ray.train import ScalingConfig
from ray.train.v2.jax import JaxTrainer


def train_func():
    import jax
    devices = jax.devices()
    print(f"Worker {ray.train.get_context().get_world_rank()} sees {len(devices)} devices.")

trainer = JaxTrainer(
    train_func,
    scaling_config=ScalingConfig(
        num_workers=4,
        use_tpu=True,
        topology="4x4",
        accelerator_type="TPU-V6E",
    )
)
trainer.fit()
```

When you use {class}`~ray.train.torch.TorchTrainer` with `resources_per_worker={"TPU": 1}`, Ray Train initializes the `tpu_dist` backend for [TorchTPU](https://torchtpu.readthedocs.io/en/latest/), sets the `torch.distributed` and multi-slice `MEGASCALE_*` environment variables, and binds each worker to `torch.device("tpu")` through {func}`ray.train.torch.get_device`.

The following example trains a model with TorchTPU on 16 per-device workers:

```python
import torch
from torch.utils.data import DataLoader, TensorDataset

import ray.train
from ray.train import ScalingConfig
from ray.train.torch import TorchTrainer, prepare_data_loader, prepare_model


def train_func():
    model = torch.nn.Linear(128, 10)
    model = prepare_model(model)
    optimizer = torch.optim.AdamW(model.parameters(), lr=1e-3)

    dataset = TensorDataset(torch.randn(1024, 128), torch.randint(0, 10, (1024,)))
    dataloader = DataLoader(dataset, batch_size=32, shuffle=True)
    dataloader = prepare_data_loader(dataloader)

    for inputs, targets in dataloader:
        optimizer.zero_grad()
        loss = torch.nn.functional.cross_entropy(model(inputs), targets)
        loss.backward()
        optimizer.step()

    ray.train.report({"loss": loss.item()})


trainer = TorchTrainer(
    train_func,
    scaling_config=ScalingConfig(
        num_workers=16,
        use_tpu=True,
        topology="4x4",
        accelerator_type="TPU-V6E",
        resources_per_worker={"TPU": 1},
    ),
)
trainer.fit()
```

:::{note}
On TPU7x with `RAY_TPU_RESOURCE_PER_CHIP=2`, each physical chip exposes two logical TPU cores with 96 GiB of HBM per core. See {ref}`TPU7x logical devices <kuberay-tpu7x-dual-chiplet>`. An eight-chip `2x2x2` slice therefore runs 16 Ray Train workers with 96 GiB of HBM each instead of eight workers with 192 GiB.

`prepare_model` defaults to PyTorch Distributed Data Parallel (DDP), which replicates parameters, gradients, and optimizer states on every logical core. Models larger than roughly 6B parameters can run out of HBM under DDP, so shard model state across workers with `parallel_strategy="simple_fsdp"`.

On large TPU7x hosts, include `--hugepage_text=false --hugepage_data=false` and any training recipe XLA flags in `LIBTPU_INIT_ARGS` if libtpu stalls during PJRT initialization. On Kubernetes, set this variable on both the `ray-head` and `ray-worker` containers, or pass it through `runtime_env`, so head-to-worker environment forwarding doesn't drop flags and PJRT initializes with them before your training function runs.

Leave `TORCH_TPU_DEVICES_PER_HOST` unset when running TorchTPU under Ray with `RAY_TPU_RESOURCE_PER_CHIP=2`. TorchTPU keys `/dev/shm/torch_tpu_pg_store_<ppid>` on `getppid()`, which collides across raylet-spawned workers on the same host.

For multi-slice TorchTPU runs on TPU7x with `RAY_TPU_RESOURCE_PER_CHIP=2`, configure distinct `MEGASCALE_PORT` and `MEGASCALE_DEBUG_PORT` values per local worker if MegaScale reports port conflicts.
:::

(tpu-pytorch-simple-fsdp)=

The `parallel_strategy="fsdp"` option supports only CUDA GPUs. To shard a model across TPU workers, install [TorchTitan](https://github.com/pytorch/torchtitan) and pass `parallel_strategy="simple_fsdp"` to {func}`ray.train.torch.prepare_model`. Ray Train shards the model over a 1D `DeviceMesh` with TorchTitan's `simple_fsdp`, using `DTensor` placements that compile as a single graph with `torch.compile(..., backend="tpu")`. Create the optimizer after calling `prepare_model`, and divide the loss by the world size before `backward()` because `simple_fsdp` sums gradients across workers.

The following example defines a `train_func` that shards a model with `simple_fsdp` and compiles the training step across the 16 TPU workers configured above:

```python
import torch
from torch.utils.data import DataLoader, TensorDataset
from torchtitan.experiments.graph_trainer import simple_fsdp

import ray.train
from ray.train.torch import prepare_data_loader, prepare_model


def train_func():
    model = torch.nn.Sequential(
        torch.nn.Linear(128, 256),
        torch.nn.SiLU(),
        torch.nn.Linear(256, 32),
    )
    mp_policy = simple_fsdp.MixedPrecisionPolicy(
        param_dtype=torch.bfloat16,
        reduce_dtype=torch.float32,
    )
    model = prepare_model(
        model,
        parallel_strategy="simple_fsdp",
        parallel_strategy_kwargs={"mp_policy": mp_policy},
    )
    optimizer = torch.optim.AdamW(model.parameters(), lr=1e-3)

    dataset = TensorDataset(
        torch.randn(1024, 128, dtype=torch.bfloat16),
        torch.randint(0, 32, (1024,)),
    )
    dataloader = DataLoader(dataset, batch_size=32, shuffle=True, drop_last=True)
    dataloader = prepare_data_loader(dataloader)

    world_size = ray.train.get_context().get_world_size()

    def train_step(mod, inputs, targets):
        outputs = mod(inputs)
        loss = torch.nn.functional.cross_entropy(outputs.float(), targets)
        (loss / world_size).backward()
        return loss.detach()

    compiled_step = torch.compile(train_step, backend="tpu")

    for inputs, targets in dataloader:
        optimizer.zero_grad()
        loss = compiled_step(model, inputs, targets)
        optimizer.step()

    ray.train.report({"loss": loss.item()})
```

:::{tip}
When restoring large sharded checkpoints from remote storage on dual-core TPU7x hosts with eight workers per host, stream each rank's shard directly with `checkpoint.filesystem.open_input_file(...)` instead of calling `checkpoint.as_directory()`. Downloading the full checkpoint directory onto `/tmp` can fill root-disk ephemeral storage and, on Kubernetes, trigger kubelet `DiskPressure` eviction.
:::
::::
:::::


(assigning-multiple-accelerators-to-a-worker)=

### Assign multiple accelerators to a worker

::::{tab-set}
:::{tab-item} GPU
:sync: GPU
To allocate multiple GPUs to each worker, set `resources_per_worker` in the `ScalingConfig`. For example, `resources_per_worker={"GPU": 2}` assigns 2 GPUs to each worker.

Get a list of the associated devices with {meth}`ray.train.torch.get_devices`.

```{testcode}
import torch
from ray.train import ScalingConfig
from ray.train.torch import TorchTrainer, get_device, get_devices


def train_func():
    assert torch.cuda.is_available()

    device = get_device()
    devices = get_devices()
    assert device == torch.device("cuda:0")
    assert devices == [torch.device("cuda:0"), torch.device("cuda:1")]

trainer = TorchTrainer(
    train_func,
    scaling_config=ScalingConfig(
        num_workers=1,
        use_gpu=True,
        resources_per_worker={"GPU": 2}
    )
)
trainer.fit()
```
:::

:::{tab-item} TPU
:sync: TPU
Each TPU VM host has multiple TPU chips. By default, when you specify `topology` and `accelerator_type`, Ray Train auto-detects the correct `resources_per_worker` for the given TPU slice configuration.

To override the default, specify the number of chips in `resources_per_worker`. Supported chip counts are 1, 2, 4, and 8. The following example uses only two of the four chips on a `ct6e-standard-4t` host:

```python
from ray.train import ScalingConfig

scaling_config = ScalingConfig(
    num_workers=4,
    use_tpu=True,
    topology="4x4",
    accelerator_type="TPU-V6E",
    resources_per_worker={"TPU": 2},
)
```
:::
::::


(setting-the-accelerator-type)=

### Set the accelerator type
Specify the accelerator type for each worker when you want to train on a specific accelerator. In a heterogeneous Ray cluster, your training workers then must run on the specified accelerator type rather than on any arbitrary accelerator node. For the supported `accelerator_type` values, see {ref}`the available accelerator types <accelerator_types>`.

:::::{tab-set}
::::{tab-item} GPU
:sync: GPU
The following example specifies `accelerator_type="A100"` to assign each worker an NVIDIA A100 GPU.

:::{tip}
Make sure that your cluster has instances with the specified accelerator type or can autoscale to fulfill the request.
:::

```{testcode}
ScalingConfig(
    num_workers=1,
    use_gpu=True,
    accelerator_type="A100"
)
```
::::

:::{tab-item} TPU
:sync: TPU
For TPUs, `accelerator_type` specifies the TPU generation. For the full list of supported values, see {ref}`the available accelerator types <accelerator_types>`.

```python
ScalingConfig(
    num_workers=4,
    use_tpu=True,
    topology="2x2x4",
    accelerator_type="TPU-V4",
)
```
:::
:::::


(pytorch-setting-the-communication-backend)=

### PyTorch: Set the communication backend

PyTorch Distributed supports multiple [backends](https://docs.pytorch.org/docs/stable/distributed.html#backends) to communicate tensors across workers. By default, Ray Train uses NCCL when `use_gpu=True`, `tpu_dist` when `use_tpu=True`, and Gloo otherwise.

To override the default, configure a {class}`~ray.train.torch.TorchConfig` and pass it to the {class}`~ray.train.torch.TorchTrainer`.

```{testcode}
:hide:

num_training_workers = 1
```

```{testcode}
from ray.train.torch import TorchConfig, TorchTrainer

trainer = TorchTrainer(
    train_func,
    scaling_config=ScalingConfig(
        num_workers=num_training_workers,
        use_gpu=True, # Defaults to NCCL
    ),
    torch_config=TorchConfig(backend="gloo"),
)
```

(pytorch-prefetch-batches-with-streams)=

### PyTorch: Prefetch batches with device streams

With `auto_transfer=True`, {func}`ray.train.torch.prepare_data_loader` prefetches the next batch onto a separate device stream, such as a `torch.cuda.Stream` or `torch.tpu.Stream`, while the current stream runs the training step. `prepare_data_loader` enables stream prefetching by default when `move_to_device=True` and skips it on devices without stream support, such as CPUs:

```python
from torch.utils.data import DataLoader
from ray.train.torch import prepare_data_loader


def train_func():
    ...
    dataloader = DataLoader(dataset, batch_size=32, shuffle=True)
    # auto_transfer=True is enabled by default; set auto_transfer=False to disable
    # asynchronous host-to-device stream prefetching.
    dataloader = prepare_data_loader(dataloader, auto_transfer=True)

    for inputs, targets in dataloader:
        # Batches are prefetched onto the device stream automatically.
        ...
```

(nccl-setting-the-communication-network-interface)=

### NCCL: Set the communication network interface

When you use NCCL for distributed training, you can configure which network interface cards the GPUs use to communicate by setting the [`NCCL_SOCKET_IFNAME`](https://docs.nvidia.com/deeplearning/nccl/user-guide/docs/env.html#nccl-socket-ifname) environment variable.

To set the environment variable on all training workers, pass it in a {ref}`Ray runtime environment <runtime-environments>`:

```python
import ray

runtime_env = {"env_vars": {"NCCL_SOCKET_IFNAME": "ens5"}}
ray.init(runtime_env=runtime_env)

trainer = TorchTrainer(...)
```

(setting-the-resources-per-worker)=

## Set the resources per worker
To allocate more than one CPU or accelerator per training worker, or to use {ref}`custom cluster resources <cluster-resources>` that you defined, set the `resources_per_worker` attribute:

```{testcode}
from ray.train import ScalingConfig

scaling_config = ScalingConfig(
    num_workers=8,
    resources_per_worker={
        "CPU": 4,
        "GPU": 2,
    },
    use_gpu=True,
)
```


:::{note}
If you specify GPUs in `resources_per_worker`, you also need to set `use_gpu=True`.
:::

You can also assign fractional GPUs to each worker. In that case, multiple workers share the same CUDA device.

```{testcode}
from ray.train import ScalingConfig

scaling_config = ScalingConfig(
    num_workers=8,
    resources_per_worker={
        "CPU": 4,
        "GPU": 0.5,
    },
    use_gpu=True,
)
```


(deprecated-trainer-resources)=

## Deprecated: Set trainer resources

:::{important}
This API is deprecated. For details, see the [migration guide](https://github.com/ray-project/ray/issues/49454).
:::


The preceding sections configure resources for each training worker. Each training worker is a {ref}`Ray actor <actor-guide>`. Ray Train also schedules an actor for the trainer object when you call `trainer.fit()`.

This object often manages only lightweight communication between the training workers. By default, a trainer uses 1 CPU. On a cluster with 8 CPUs, you can't start 4 training workers at 2 CPUs each, because the run requires 4 * 2 + 1 = 9 CPUs. In that case, set the trainer resources to 0 CPUs:

```{testcode}
from ray.train import ScalingConfig

scaling_config = ScalingConfig(
    num_workers=4,
    resources_per_worker={
        "CPU": 2,
    },
    trainer_resources={
        "CPU": 0,
    }
)
```
