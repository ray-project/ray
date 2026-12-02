---
myst:
  html_meta:
    description: "Run Ray on Google Cloud TPUs with KubeRay: TPU slices, SPMD and MPMD process layouts, getting-started examples for Ray Core, TorchTrainer, and JaxTrainer, TPU-aware scheduling, autoscaling, and Pod configuration."
---

(kuberay-tpu)=

# Use TPUs with KubeRay

This page explains how to schedule, run, and autoscale Ray workloads on Google Cloud TPUs with KubeRay. Before you start, follow {ref}`kuberay-gke-tpu-cluster-setup` to create a Google Kubernetes Engine (GKE) cluster with TPU node pools and the Ray TPU webhook.

## About TPUs

Tensor Processing Units (TPUs) are Google's custom-developed, application-specific integrated circuits (ASICs) that accelerate machine learning workloads in frameworks such as PyTorch and JAX. Google uses TPUs to train and serve models such as Gemini, and provides [Cloud TPUs](https://cloud.google.com/tpu/docs/intro-to-tpu) to Google Cloud customers through GKE, Compute Engine, and Vertex AI. Each TPU chip pairs matrix multiplication units with on-chip high-bandwidth memory (HBM), and a high-speed inter-chip interconnect (ICI) links chips into slices that scale up your workloads. For hardware details, see [TPU system architecture](https://cloud.google.com/tpu/docs/system-architecture-tpu-vm). For regional availability, see [TPU regions and zones](https://cloud.google.com/tpu/docs/regions-zones).

## Running Ray on TPUs

A TPU host is a virtual machine (VM) attached to a set of TPU chips. A TPU Pod slice is a group of physically colocated chips connected over ICI. A single-host slice has one host, and single-host slices communicate with each other over the data center network (DCN) rather than ICI. A multi-host slice spans two or more interconnected hosts. On GKE, each multi-host slice runs in its own node pool, and GKE scales that node pool as a unit rather than node by node.

KubeRay runs each TPU host as a Pod, so one Ray node maps to one TPU host. Ray schedules tasks and actors onto those nodes with the `TPU` resource and the TPU node labels described in {ref}`kuberay-tpu-labels`. Ray scales single-host and multi-host slices out to many slices for larger workloads, and it scales the hosts of a multi-host slice down together.

Ray supports both *single program, multiple data* (SPMD) and *multiple program, multiple data* (MPMD) workloads on TPUs. In an SPMD workload, every worker runs the same program over data or model shards. In an MPMD workload, distinct actor groups, such as reinforcement learning rollout actors and learner actors, run different programs at the same time across devices or slices. Depending on your framework, schedule workers at one of two granularities:

- **One process per TPU host**: One Ray task or actor requests all TPUs on a host, such as `{"TPU": 4}` on a four-chip host, and drives all of the host's TPU devices. JAX, MaxText, and [vLLM-TPU](https://github.com/vllm-project/tpu-inference) use this model.
- **One process per TPU device**: One Ray task or actor requests `{"TPU": 1}` and runs on a single logical TPU device. [TorchTPU](https://torchtpu.readthedocs.io/en/latest/), [vLLM-TorchTPU](https://vllm-torchtpu.readthedocs.io/en/latest/), and per-device MPMD actor groups use this model.

(kuberay-tpu7x-dual-chiplet)=

### TPU7x logical devices

On [TPU7x](https://cloud.google.com/tpu/docs/tpu7x#dual-chiplet_architecture), each physical chip contains two compute chiplets that expose two logical TPU devices, so a four-chip `tpu7x-standard-4t` host has eight logical devices. By default, Ray registers one `TPU` resource per physical chip, which is `{"TPU": 4}` on this host and matches host-level SPMD workloads such as JAX.

To run one process per logical device on TPU7x, set `RAY_TPU_RESOURCE_PER_CHIP=2` on both the head and worker containers and set `resources: '"{\"TPU\": 8}"'` in `rayStartParams` on the worker group. Each logical TPU device exposes half of the physical chip's HBM, or 96 GiB on TPU7x, so an eight-chip `2x2x2` slice launches 16 `{"TPU": 1}` workers with 96 GiB of HBM each.

:::{note}
Leave `TORCH_TPU_DEVICES_PER_HOST` unset when you set `RAY_TPU_RESOURCE_PER_CHIP=2` for TorchTPU workloads. TorchTPU keys `/dev/shm/torch_tpu_pg_store_<ppid>` on `getppid()`, which collides across raylet-spawned workers on the same host.

On large TPU7x hosts, set `LIBTPU_INIT_ARGS` to `--hugepage_text=false --hugepage_data=false` on both the `ray-head` and `ray-worker` containers to avoid a libtpu and tcmalloc hugepage initialization deadlock.
:::

(kuberay-tpu-get-started)=

## Get started

The following examples show the three most common ways to run Ray on TPUs. Each example runs on one TPU v6e `4x4` slice, which has four hosts and 16 chips, on a RayCluster configured as described in {ref}`kuberay-tpu-pod-config`.

::::{tab-set}

:::{tab-item} Ray Core with TorchTPU

Reserve a slice with one bundle per logical TPU device, then run one task per device. Each task imports `torch_tpu` and then binds to its device as `torch.device("tpu")`:

```python
import os

import ray
from ray.util.tpu import run_on_slice, slice_placement_group

# Reserve one v6e 4x4 slice with 16 per-device bundles.
slice_handle = slice_placement_group(
    topology="4x4",
    accelerator_version="v6e",
    resources_per_bundle={"TPU": 1},
)


@ray.remote
def device_worker():
    import torch
    import torch_tpu  # Register the "tpu" device with PyTorch.

    x = torch.ones(1024, 1024, device="tpu")
    return {
        "host_id": os.environ.get("TPU_WORKER_ID"),
        "tpu_ids": ray.get_runtime_context().get_accelerator_ids()["TPU"],
        "checksum": (x @ x).sum().item(),
    }


# Launch one task per logical TPU device across the slice.
results = ray.get(run_on_slice(device_worker, tpu_slice=slice_handle))
print(results)
slice_handle.shutdown()
```

:::

:::{tab-item} Ray Train with TorchTrainer

When you set `use_tpu=True` and `resources_per_worker={"TPU": 1}`, {class}`~ray.train.torch.TorchTrainer` launches one worker per logical TPU device. It initializes the `tpu_dist` backend for `torch.distributed` and binds each worker to its device through {func}`ray.train.torch.get_device`:

```python
import torch

import ray.train
from ray.train import ScalingConfig
from ray.train.torch import TorchTrainer, get_device, prepare_model


def train_func():
    device = get_device()
    model = torch.nn.Linear(128, 10).to(device)
    model = prepare_model(model)
    optimizer = torch.optim.AdamW(model.parameters(), lr=1e-3)

    inputs = torch.randn(32, 128, device=device)
    targets = torch.randint(0, 10, (32,), device=device)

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

To shard model parameters, gradients, and optimizer states across TPU devices with TorchTitan's `simple_fsdp`, pass `parallel_strategy="simple_fsdp"` to {func}`ray.train.torch.prepare_model`. For a full example, see the **TPU** tab in {ref}`Use accelerators in the training function <tpu-pytorch-simple-fsdp>`.

:::

:::{tab-item} Ray Train with JaxTrainer

When you set `use_tpu=True`, {class}`~ray.train.v2.jax.JaxTrainer` launches one worker per TPU host and initializes JAX's distributed runtime across the slice. As a result, `jax.devices()` returns every chip in the slice from each worker:

```python
import ray.train
from ray.train import ScalingConfig
from ray.train.v2.jax import JaxTrainer


def train_func():
    import jax

    devices = jax.devices()
    ray.train.report({"num_devices": len(devices)})


trainer = JaxTrainer(
    train_func,
    scaling_config=ScalingConfig(
        num_workers=4,
        use_tpu=True,
        topology="4x4",
        accelerator_type="TPU-V6E",
    ),
)
trainer.fit()
```

:::

::::

(kuberay-tpu-scheduling)=

## Schedule TPU workloads

After KubeRay starts a Pod with TPU resources, the Pod can run tasks and actors that request TPUs. Ray exposes TPUs as a {ref}`custom resource <custom-resources>`, so a task or actor requests them with a decorator such as `@ray.remote(resources={"TPU": 1})`.

When a worker requests a subset of a host's TPUs, Ray sets `TPU_VISIBLE_CHIPS` to the assigned physical chip indices and `TPU_VISIBLE_DEVICES` to the assigned logical device IDs. For one- or two-chip allocations, Ray also sets sub-host bounds, and on full-host allocations it clears both visibility variables so the framework uses the entire host. For details, see {ref}`Accelerator support <accelerator-support>`.

(kuberay-tpu-labels)=

### Default TPU node labels

Distributed workloads that must span an entire slice of interconnected hosts depend on TPU node labels. When Ray starts on a Google Cloud TPU host with KubeRay, it detects the TPU and adds the following labels:

- `ray.io/accelerator-type`: The TPU generation, such as `TPU-V6E`.
- `ray.io/tpu-slice-name`: The name of the TPU Pod slice. Ray uses this label to keep all workers of a job on the same slice.
- `ray.io/tpu-worker-id`: The integer worker ID of the host within the slice.
- `ray.io/tpu-topology`: The physical topology of the slice, such as `4x4`.
- `ray.io/tpu-pod-type`: The TPU Pod type, which encodes the generation and TensorCore count, such as `v6e-16` or `v5p-16`.

The following example uses these labels to schedule a placement group that requests all TPU devices on a `v6e-16` slice:

```python
import ray
from ray.util.placement_group import placement_group

# Request four bundles, one for each TPU host in the v6e-16 slice.
pg = placement_group(
    [{"TPU": 4}] * 4,
    strategy="SPREAD",
    bundle_label_selector=[{"ray.io/tpu-pod-type": "v6e-16"}] * 4,
)
ray.get(pg.ready())
```

### TPU scheduling utilities

The `ray.util.tpu` package uses the default TPU node labels and {ref}`label selectors <kuberay-label-scheduling>` to schedule workloads on intact single-slice or multi-slice TPU topologies.

#### `SlicePlacementGroup`

{class}`~ray.util.tpu.SlicePlacementGroup` reserves one or more available TPU slices matching your requested topology and accelerator version, creating one Ray {ref}`placement group <ray-placement-group-doc-ref>` per slice. For multi-host slices, it applies a `STRICT_PACK` topology strategy on `ray.io/tpu-slice-name` with topology, accelerator type, and worker ID bundle label selectors. For single-host slices, it packs bundles onto one host matching the requested topology and accelerator type.

By default, `SlicePlacementGroup` creates one bundle per TPU host, such as `{"TPU": 4}` on a four-chip host. To create one bundle per logical TPU device instead, pass `resources_per_bundle={"TPU": 1}`. For topologies such as TPU v6e 2x4 that can run on either one eight-chip VM or two four-chip VMs, set `chips_per_vm` to match your node pool.

Both {class}`~ray.train.ScalingConfig` and {class}`~ray.serve.llm.LLMConfig` create a `SlicePlacementGroup` when you configure TPU topology.

Call {func}`ray.util.tpu.slice_placement_group` to reserve slices and {func}`ray.util.tpu.run_on_slice` to launch tasks or actors across the bundles. The following example reserves two multi-host slices and runs one host-level task on every host:

```python
import ray
from ray.util.tpu import run_on_slice, slice_placement_group

# Reserve two v6e 4x4 TPU slices, each with four hosts and 16 chips.
slice_handle = slice_placement_group(
    topology="4x4",
    accelerator_version="v6e",
    num_slices=2,
)


@ray.remote
def spmd_task():
    pod_name = ray.util.tpu.get_current_pod_name()
    chips_on_node = ray.util.tpu.get_num_tpu_chips_on_node()
    return f"Running on slice '{pod_name}' with {chips_on_node} chips."


# Launch one task per TPU host across the reserved slices.
results = ray.get(run_on_slice(spmd_task, tpu_slice=slice_handle))
print(f"Task results: {results}")
slice_handle.shutdown()
```

To run one task per logical TPU device instead, pass `resources_per_bundle={"TPU": 1}`, as the {ref}`Ray Core example <kuberay-tpu-get-started>` does.

To confirm on a running cluster that every bundle of a slice placement group targets the same physical slice, inspect active placement groups with the State CLI:

```bash
ray list placement-groups --detail
```

For a multi-host slice placement group, check that `topology_strategy` sets `ray.io/tpu-slice-name: STRICT_PACK` and `topology_assignments` records the assigned slice name. Each bundle's `label_selector` includes the topology, accelerator type, and worker ID labels.

For a single-host slice placement group, the placement group uses `STRICT_PACK` with `ray.io/tpu-topology` and `ray.io/accelerator-type` under `label_selector`.

#### `SubslicePlacementGroup`

{class}`~ray.util.tpu.SubslicePlacementGroup` reserves a contiguous whole-host sub-torus within a larger multi-host TPU slice so multiple workloads can share the slice while keeping ICI topology alignment. On the first call for an undiscovered parent slice, {func}`ray.util.tpu.subslice_placement_group` temporarily reserves the parent slice to query physical chip coordinates through JAX, caches each host's mesh position, and releases unused hosts. Install `jax[tpu]` on the TPU worker nodes for this initial discovery step.

After the placement group is ready, call {meth}`~ray.util.tpu.SubslicePlacementGroup.get_torchtpu_env_vars` to derive `TORCH_TPU_TOPOLOGY`, `TORCH_TPU_SLICEBUILDER_ADDRESSES`, and `MASTER_ADDR` from the placed subslice hosts. The following example reserves a two-host `2x4` subslice inside a larger TPU v6e slice and runs a distributed TorchTPU collective across its eight devices:

```python
import ray
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy
from ray.util.tpu import subslice_placement_group

# Reserve an eight-chip 2x4 subslice (two four-chip hosts) inside a larger
# v6e slice such as 4x4, with one bundle per logical TPU device.
subslice = subslice_placement_group(
    subslice_topology="2x4",
    accelerator_version="v6e",
    resources_per_bundle={"TPU": 1},
)
ray.get(subslice.placement_group.ready())


@ray.remote(resources={"TPU": 1})
def subslice_worker():
    import torch
    import torch.distributed as dist
    import torch_tpu  # Register the "tpu" device and "tpu_dist" backend.

    dist.init_process_group(backend="tpu_dist")
    x = torch.ones(4, device="tpu")
    dist.all_reduce(x)
    total = x.sum().item()
    dist.destroy_process_group()
    return total


world_size = subslice.placement_group.bundle_count
bundles_per_host = world_size // subslice.num_hosts

tasks = [
    subslice_worker.options(
        scheduling_strategy=PlacementGroupSchedulingStrategy(
            placement_group=subslice.placement_group,
            placement_group_bundle_index=rank,
        ),
        runtime_env={
            "env_vars": {
                **subslice.get_torchtpu_env_vars(
                    worker_id=rank // bundles_per_host
                ),
                "MASTER_PORT": "29500",
                "WORLD_SIZE": str(world_size),
                "RANK": str(rank),
                "LOCAL_RANK": str(rank % bundles_per_host),
            }
        },
    ).remote()
    for rank in range(world_size)
]
print(ray.get(tasks))
subslice.shutdown()
```

#### TPU Pod information utilities

The following helper functions in `ray.util.tpu` query TPU slice metadata and configure distributed TPU environment variables:

- {func}`ray.util.tpu.get_current_pod_name`: Returns the name of the TPU Pod slice that the worker belongs to, or `None` when the worker isn't on a TPU.
- {func}`ray.util.tpu.get_current_pod_worker_count`: Returns the number of hosts in the TPU Pod slice that the worker belongs to, or `None` when the worker isn't on a TPU.
- {func}`ray.util.tpu.get_num_tpu_chips_on_node`: Returns the number of TPU chips on the current node, or `0` when it finds none.
- {func}`ray.util.tpu.get_num_ready_tpu_slices`: Returns the number of ready, idle TPU slices that match `topology` and `accelerator_type`.
- {func}`ray.util.tpu.get_torchtpu_env_vars`: Returns `TORCH_TPU_TOPOLOGY`, `TORCH_TPU_SLICEBUILDER_ADDRESSES`, `MASTER_ADDR`, and host environment variables for TorchTPU workers.
- {func}`ray.util.tpu.get_jax_env_vars`: Returns `TPU_WORKER_HOSTNAMES`, `TPU_PROCESS_ADDRESSES`, `TPU_PROCESS_PORT`, and optional bounds variables for JAX workers.
- {func}`ray.util.tpu.get_tpu_coordinator_env_vars`: Returns the `MEGASCALE_*` environment variables that multi-slice coordination requires.

## Reinforcement learning on TPUs

Reinforcement learning (RL) algorithms such as GRPO and PPO alternate between rollout generation and policy updates. Because only one process can hold a logical TPU device at a time, separate inference and training processes can't share a TPU device. RL workloads on TPUs use one of two placement patterns:

- **Disaggregated RL**: Rollout actors and training actors run in separate worker groups on distinct TPU slices. Inference and training can use independent sharding strategies and topologies while transferring rollouts and updated weights over DCN. With Ray primitives, reserve separate slices with `slice_placement_group` and launch rollout and trainer actor groups with `run_on_slice`, or pair a Ray Serve deployment on one slice with a Ray Train job on another.
- **Colocated RL**: A single worker group runs on one TPU slice, and each worker process alternates between rollout generation and policy updates on the same TPU devices to avoid cross-slice weight transfers. With Ray Core, reserve one slice with `slice_placement_group`, then use `run_on_slice` to launch persistent actors that run both generation and training methods in the same process.

Open-source RL frameworks such as [verl](https://github.com/verl-project/verl) use a Ray driver to orchestrate distributed actor groups across TPU slices. With [verl-hardware-plugin](https://github.com/verl-project/verl-hardware-plugin) and `VERL_PLATFORM=tpu`, verl runs disaggregated RL on TorchTPU by placing a vLLM-TorchTPU rollout group on one slice and a [TorchTitan](https://github.com/pytorch/torchtitan) trainer group on a second slice. After each training step, it syncs updated weights between slices through [tpu-sync](https://github.com/google/tpu-sync) or the Ray object store. For a complete KubeRay RayCluster manifest and GRPO recipe, see the [verl TPU GRPO example](https://github.com/verl-project/verl/tree/main/examples/tpu/grpo) and the [verl-hardware-plugin TPU user guide](https://github.com/verl-project/verl-hardware-plugin/blob/main/docs/accelerators/tpu/README.md).

(kuberay-tpu-autoscaling)=

## TPU autoscaling

The Ray autoscaler scales TPU worker groups the same way it scales any KubeRay worker group. When pending tasks, actors, or placement groups request `TPU` resources or TPU node labels that no running node can satisfy, the autoscaler adds replicas up to `maxReplicas`. When the nodes of a replica stay idle for longer than `idleTimeoutSeconds`, it removes the replica, down to `minReplicas`. Single-host TPU worker groups scale one Pod at a time.

### Multi-host autoscaling

A multi-host TPU worker group sets `google.com/tpu` container limits or requests and `numOfHosts` greater than 1. Ray treats each replica of the worker group as one TPU Pod slice and scales it atomically. Scaling up creates `numOfHosts` Ray nodes per replica, and scaling down removes `numOfHosts` Ray nodes per replica once every host in the slice stays idle for longer than `idleTimeoutSeconds`.

:::{note}
Enable Autoscaler V2 by setting `spec.autoscalerOptions.version: v2` in the RayCluster spec. Do not also set `RAY_enable_autoscaler_v2` in container environment variables, because the KubeRay admission webhook rejects setting both. For RayJob workloads, set `idleTimeoutSeconds` to at least 60 so slices are not scaled down between job startup phases.
:::

:::{caution}
If you set `autoscalerOptions.version: v1`, run tasks or actors on every host of a multi-host replica. Autoscaler V1 evaluates idle timeouts per host, and removing an idle host causes KubeRay to terminate the remaining hosts in its slice.
:::

(kuberay-tpu-pod-config)=

## Configure Kubernetes Pods for TPUs

To use TPUs, set `google.com/tpu` in the `limits` and `requests` of the container in each TPU `workerGroupSpecs` entry of your RayCluster. This resource tells GKE how many TPU chips to attach to each Pod. Set `numOfHosts` on the worker group to specify the number of TPU hosts per replica. For multi-host worker groups, KubeRay treats each replica as a TPU Pod slice rather than a single worker and creates `numOfHosts` worker Pods per replica. GKE schedules the Pods onto the right machines with the `cloud.google.com/gke-tpu-accelerator` and `cloud.google.com/gke-tpu-topology` node selectors.

In `headGroupSpec`, set `num-cpus: "0"` under `rayStartParams` so Ray advertises zero logical CPUs on the head Pod and doesn't schedule CPU tasks, actors, or dataset preprocessing onto it. When a TPU7x worker group runs one process per logical device, also set `RAY_TPU_RESOURCE_PER_CHIP: "2"` on the head container so driver-side slice placement calculations match the worker nodes. For more head Pod settings, see {ref}`RayCluster configuration <kuberay-num-cpus>`.

```yaml
headGroupSpec:
  rayStartParams:
    num-cpus: "0"
  template:
    spec:
      containers:
        - name: ray-head
          # Use Ray 2.61.0 or later (or nightly).
          image: rayproject/ray:nightly
          # Set on both ray-head and ray-worker for TPU7x workloads:
          # env:
          #   - name: RAY_TPU_RESOURCE_PER_CHIP
          #     value: "2"
          #   - name: LIBTPU_INIT_ARGS
          #     value: "--hugepage_text=false --hugepage_data=false"
          resources:
            requests:
              cpu: "8"
              memory: "32G"
            limits:
              cpu: "8"
              memory: "32G"
```

For complete RayCluster manifests, see [`ray-cluster.tpu-v6e-singlehost.yaml`](https://github.com/ray-project/kuberay/blob/master/ray-operator/config/samples/ray-cluster.tpu-v6e-singlehost.yaml) and [`ray-cluster.tpu-v6e-16-multihost.yaml`](https://github.com/ray-project/kuberay/blob/master/ray-operator/config/samples/ray-cluster.tpu-v6e-16-multihost.yaml) in the KubeRay repository. The following snippets show the `workerGroupSpecs` configuration for TPU v6e and TPU7x slices:

::::{tab-set}

:::{tab-item} TPU v6e (4x4, 4 hosts)

```yaml
workerGroupSpecs:
  - groupName: tpu-v6e-group
    replicas: 1
    minReplicas: 0
    maxReplicas: 1
    numOfHosts: 4
    rayStartParams: {}
    template:
      spec:
        containers:
          - name: ray-worker
            # Use Ray 2.61.0 or later (or nightly).
            image: rayproject/ray:nightly
            resources:
              requests:
                cpu: "24"
                memory: "100G"
                google.com/tpu: "4"
              limits:
                cpu: "24"
                memory: "100G"
                google.com/tpu: "4"
        nodeSelector:
          cloud.google.com/gke-tpu-accelerator: tpu-v6e-slice
          cloud.google.com/gke-tpu-topology: 4x4
```

:::

:::{tab-item} TPU7x (2x2x2, 2 hosts)

```yaml
workerGroupSpecs:
  - groupName: tpu-7x-group
    replicas: 1
    minReplicas: 0
    maxReplicas: 1
    numOfHosts: 2
    rayStartParams:
      # Set only for one-process-per-device workloads on TPU7x.
      resources: '"{\"TPU\": 8}"'
    template:
      spec:
        containers:
          - name: ray-worker
            # Use Ray 2.61.0 or later (or nightly).
            image: rayproject/ray:nightly
            env:
              # Set on both ray-head and ray-worker for one-process-per-device workloads on TPU7x.
              - name: RAY_TPU_RESOURCE_PER_CHIP
                value: "2"
              # Avoid libtpu and tcmalloc hugepage initialization deadlocks on large TPU7x hosts.
              # Set on both ray-head and ray-worker containers.
              - name: LIBTPU_INIT_ARGS
                value: "--hugepage_text=false --hugepage_data=false"
            resources:
              requests:
                cpu: "24"
                memory: "200G"
                google.com/tpu: "4"
              limits:
                cpu: "24"
                memory: "200G"
                google.com/tpu: "4"
        nodeSelector:
          cloud.google.com/gke-tpu-accelerator: tpu7x
          cloud.google.com/gke-tpu-topology: 2x2x2
```

:::

::::

(kuberay-tpu-webhook-config)=

### What the KubeRay TPU webhook configures

When you deploy a RayCluster on GKE with [`kuberay-tpu-webhook`](https://github.com/ai-on-gke/kuberay-tpu-webhook), the webhook validates that `numOfHosts` matches `cloud.google.com/gke-tpu-topology` and injects the following configuration into the TPU worker Pods:

- **Slice identity and affinity**: Sets `TPU_WORKER_ID`, `TPU_NAME`, the headless Service DNS `hostname` and `subdomain` fields, and `podAffinity` rules so that all workers of a replica schedule onto the same TPU slice.
- **Multi-host coordination**: Sets `TPU_WORKER_HOSTNAMES` on TPU v4 through TPU v6e slices, and `TPU_PROCESS_ADDRESSES` and `TPU_PROCESS_PORT` on TPU7x slices.
- **TorchTPU**: Sets `TORCH_TPU_TOPOLOGY` and `TORCH_TPU_SLICEBUILDER_ADDRESSES` so that TorchTPU can initialize across hosts.
- **MegaScale multi-slice**: Sets `MEGASCALE_SLICE_ID`, `MEGASCALE_COORDINATOR_ADDRESS`, and `MEGASCALE_PORT` when `MEGASCALE_NUM_SLICES` is present.
- **Ray dashboard metrics**: Sets `TPU_DEVICE_PLUGIN_HOST_IP` and `TPU_DEVICE_PLUGIN_ADDR` so that the Ray dashboard agent collects TPU utilization and HBM metrics. For the exported metric names, see {ref}`System metrics <system-metrics>`.

(kuberay-tpu-logs)=

## View TPU logs

`libtpu` writes TPU device logs to `/tmp/tpu_logs` in the container. When a Ray node starts, Ray links that directory into the node's Ray log directory as `tpu_logs`, such as `/tmp/ray/session_latest/logs/tpu_logs`. If the `TPU_LOG_DIR` environment variable names an existing directory, Ray links that directory instead. Ray creates the link only if the directory exists when the node starts.

Because the TPU logs sit in the Ray log directory, they appear under the node in the {ref}`Logs view <dash-logs-view>` of the Ray dashboard, next to the node's other log files.

## Examples and guides

For end-to-end tutorials and related documentation, see the following resources:

- {ref}`Serve a Stable Diffusion model on GKE with TPUs <kuberay-tpu-stable-diffusion-example>`: An end-to-end KubeRay example on single-host TPUs.
- [Train a model on multi-host TPUs with Ray Train and TorchTPU](https://cloud.google.com/kubernetes-engine/docs/tutorials/train-models-tpu-ray-torchtpu): A GKE tutorial for `TorchTrainer` on a multi-host slice.
- [Ensure fault-tolerant multi-slice training on TPUs using KubeRay](https://cloud.google.com/kubernetes-engine/docs/tutorials/multi-slice-training-ray): A GKE tutorial for multi-slice JAX training on TPUs.
- [Serve an LLM on multi-host TPUs with Ray Serve and TorchTPU](https://cloud.google.com/kubernetes-engine/docs/tutorials/serve-llm-tpu-ray-torchtpu): A GKE tutorial for Ray Serve LLM with vLLM-TorchTPU.
- [Serve an LLM using TPUs on GKE with KubeRay](https://cloud.google.com/kubernetes-engine/docs/tutorials/serve-multi-host-tpu-llm): A GKE tutorial for Ray Serve with vLLM-TPU on multi-host TPUs.
- {doc}`TPU serving </serve/llm/user-guides/tpu>`: How Ray Serve LLM places vLLM workers on TPU slices.
- {doc}`Configure scale and accelerators </train/user-guides/using-accelerators>`: Ray Train scaling configuration for TPUs.
- [PyTorch on Cloud TPU](https://cloud.google.com/tpu/docs/pytorch-on-tpu): Overview of the native PyTorch stack on Cloud TPU.
- [TPUs in GKE](https://cloud.google.com/kubernetes-engine/docs/how-to/tpus): GKE documentation for TPU node pools and workloads.
