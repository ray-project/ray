---
myst:
  html_meta:
    description: "Serve LLMs on single-host and multi-host TPU slices with Ray Serve LLM, including topology-aware placement groups and a multi-host vLLM TPU example."
---

(serve-llm-tpu)=
# TPU serving

Ray Serve LLM can run a vLLM TPU engine on single-host and multi-host TPU slices. A TPU slice is a group of interconnected TPU chips. Use TPU serving when your Ray cluster already exposes TPU resources and TPU node labels, and your container image includes either [vLLM-TPU](https://github.com/vllm-project/tpu-inference) or [vLLM-TorchTPU](https://github.com/vllm-project/vllm-torchtpu). For Kubernetes setup, see {doc}`Use TPUs with KubeRay </kuberay/user-guides/tpu>`.

## Topology and placement

A TPU topology describes the chip grid in one physical TPU slice. For example, a v6e `4x4` slice has 16 chips. Multi-host slices spread those chips across multiple TPU hosts connected by the TPU interconnect. For v6e `4x4`, that usually means four hosts with four chips each. For visualization, check out [TPU Topology Visualizer](https://tpu-visualizer.uc.r.appspot.com/).

Ray Serve LLM uses `tensor_parallel_size * pipeline_parallel_size` as the number of logical TPU resources that one model replica requests. Each logical resource maps to one physical chip by default, or to one logical TPU device when `tpu_resource_per_chip` or `RAY_TPU_RESOURCE_PER_CHIP` is greater than 1. When you set a TPU topology, Ray Serve LLM computes the number of logical TPU resources per host and creates one placement group bundle per TPU host:

```python
LLMConfig(
    accelerator_type="TPU-V6E",
    accelerator_config={"kind": "tpu", "topology": "4x4"},
    engine_kwargs={"tensor_parallel_size": 16},
)
```

For a v6e `4x4` slice, this produces four host-level bundles:

```python
[
    {"TPU": 4, "accelerator_type:TPU-V6E": 0.001},
    {"TPU": 4, "accelerator_type:TPU-V6E": 0.001},
    {"TPU": 4, "accelerator_type:TPU-V6E": 0.001},
    {"TPU": 4, "accelerator_type:TPU-V6E": 0.001},
]
```

The model still spans all 16 chips because `tensor_parallel_size=16`. The bundle shape only tells Ray how to reserve the hosts that own those chips. If you need per-chip bundles, set `placement_group_config={"bundle_per_worker": {"TPU": 1}}`.

You can also customize host shape and logical device scaling on `accelerator_config`:

- Set `chips_per_vm` when a topology supports more than one host shape, such as a v6e `2x4` slice provisioned as two four-chip VMs instead of one eight-chip VM.
- Set `tpu_resource_per_chip` to override the number of logical Ray TPU resources per physical chip, such as `2` on dual-chiplet TPU7x hosts. When you omit this field, Ray Serve LLM reads `RAY_TPU_RESOURCE_PER_CHIP` from the process environment and defaults to `1`. Set `tpu_resource_per_chip` in `accelerator_config` for remote deploys, data-parallel deployments, or heterogeneous clusters so deployment options and replicas use the same host resource count. Whole-chip runtimes such as vLLM-TPU require whole-chip allocations, so use an even logical resource count per host when `tpu_resource_per_chip` is `2`.

```python
# Two four-chip VMs forming a v6e 2x4 slice
LLMConfig(
    model_loading_config=dict(model_id="google/gemma-4-31B-it"),
    accelerator_type="TPU-V6E",
    accelerator_config={"kind": "tpu", "topology": "2x4", "chips_per_vm": 4},
    engine_kwargs={"tensor_parallel_size": 8},
)

# Dual-chiplet TPU7x 2x2x2 slice with two logical resources per physical chip
LLMConfig(
    model_loading_config=dict(model_id="google/gemma-4-31B-it"),
    accelerator_type="TPU-V7X",
    accelerator_config={
        "kind": "tpu",
        "topology": "2x2x2",
        "tpu_resource_per_chip": 2,
    },
    engine_kwargs={"tensor_parallel_size": 16},
)
```

```{figure} ../images/ray_serve_llm_tpu.png
---
width: 100%
name: ray-serve-llm-tpu-placement
alt: One Ray Serve LLM replica spanning a v6e 4x4 TPU slice, with one placement group bundle per TPU host and four TPU chips reserved in each bundle.
---
Topology-aware TPU placement for one Ray Serve LLM replica.
```

:::{note}
TPU support in Ray Serve LLM is topology-aware when you set `accelerator_config={"kind": "tpu", "topology": ...}`. Without a topology, Ray Serve LLM falls back to a regular placement group with per-chip `{"TPU": 1}` bundles.
:::

## `SlicePlacementGroup`

For non-data-parallel topology-aware TPU configs, Ray Serve LLM defers placement group creation to the replica and creates a {class}`~ray.util.tpu.SlicePlacementGroup` instead of a plain placement group. `SlicePlacementGroup` reserves a matching TPU slice, reads its `ray.io/tpu-slice-name` label, and creates the worker placement group with a per-bundle label selector that pins all bundles to that same physical slice.

This makes the TPU slice an atomic scheduling unit. A replica reserves the complete slice it needs, and the placement group doesn't span unrelated slices.

### Bundle label selectors

You can pass `placement_group_bundle_label_selector` in `deployment_config` on deferred topology-aware TPU deployments. Ray Serve LLM strips the selector from Serve's deployment options and forwards it to `SlicePlacementGroup` at runtime, broadcasting a single-element selector across every bundle in the slice. Gang-scheduled data-parallel deployments (`DPServer` with `data_parallel_size > 1`) aren't deferred and keep `placement_group_bundle_label_selector` in Ray Serve instead of forwarding it to `SlicePlacementGroup`.

:::{caution}
On multi-host TPU slices, head reservation picks an available slice before applying custom bundle labels. If `placement_group_bundle_label_selector` omits `ray.io/tpu-slice-name` and targets labels that only some slices carry, `SlicePlacementGroup` can reserve a slice whose nodes don't match the selector, and the replica waits until the engine start timeout expires. When pinning a specific slice on a deferred deployment, set `ray.io/tpu-slice-name` to the same non-empty literal slice name on every bundle selector, without selector operators such as `!`, `in(...)`, or `!in(...)`.
:::

### Data-parallel serving on TPU topologies

When `data_parallel_size` is greater than 1 on a topology-aware TPU deployment, `DPServer` populates `placement_group_bundles` in Serve's deployment options so Serve creates a gang placement group with TPU resources for all ranks instead of deferring to `SlicePlacementGroup`. Because Serve's gang placement group doesn't reserve a multi-host TPU slice atomically, data-parallel serving on a TPU topology supports only single-host per-rank configurations with one bundle per rank. Reduce `tensor_parallel_size * pipeline_parallel_size` to fit on one host, or omit data parallelism and deploy with a non-data-parallel builder such as `build_llm_deployment` or `build_openai_app` for multi-host topology-aware replicas.

With `TPU_MULTIHOST_BACKEND=ray`, the engine's Ray executor supports fewer configurations:

- vLLM-TorchTPU needs one bundle per logical TPU device, so set `tensor_parallel_size` and `pipeline_parallel_size` to 1. Set `data_parallel_size` to the number of logical TPU devices in the slice. On multi-host slices, also use a mixture-of-experts model with `enable_expert_parallel=True`.
- vLLM-TPU's V2 Ray executor doesn't support ranks that share a gang placement group.

For any other configuration, omit data parallelism.

## How the TPU vLLM executor uses the bundles

The [vLLM-TPU Ray executor](https://github.com/vllm-project/tpu-inference/blob/main/tpu_inference/executors/ray_distributed_executor_v2.py) checks `parallel_config.placement_group`. If Ray Serve LLM already provides one, the executor reuses it instead of creating its own.

The executor then does the following:

1. Selects the TPU bundles from the placement group.
1. Reads the TPU count from each bundle.
1. Starts one Ray worker actor per bundle with `PlacementGroupSchedulingStrategy`, pinning each actor to its bundle.

With the default topology-aware bundles, one vLLM worker actor maps to one TPU host and consumes all local TPU chips on that host. The worker process uses the chips across the multi-host slice. Otherwise, manually setting `{"TPU": 1}` results in the creation of one worker per chip.

When you serve with vLLM-TorchTPU, vLLM runs one worker actor per logical TPU device. On `LLMConfig`, set `placement_group_config={"bundle_per_worker": {"TPU": 1}}`, and set `"TPU_MULTIHOST_BACKEND": "ray"` in `runtime_env`. For TPU7x, see {ref}`TPU7x logical devices <kuberay-tpu7x-dual-chiplet>`.

## Example

Build the image from the vLLM TPU base image and install a Ray wheel that includes TPU topology support.

::::{tab-set}

:::{tab-item} Dockerfile (vLLM-TPU)

```dockerfile
FROM vllm/vllm-tpu:v0.21.0

ENV VLLM_TARGET_DEVICE=tpu
ENV VLLM_XLA_CACHE_PATH=/tmp/vllm_xla_cache
ENV JAX_PLATFORMS=tpu,cpu
ENV TPU_MULTIHOST_BACKEND=ray
ENV TPU_BACKEND_TYPE=jax
ENV ENABLE_PJRT_COMPATIBILITY=true

USER root

# Use a released Ray version or wheel URL that contains TPU topology support.
ARG RAY_PACKAGE="ray"
RUN pip install --no-cache-dir -U "${RAY_PACKAGE}" && \
    pip install --no-cache-dir --no-deps "ray[llm]"

COPY serve_tpu_multihost.py /home/ray/serve_tpu_multihost.py
```
:::

:::{tab-item} Python (vLLM-TPU)

```{literalinclude} ../../../llm/doc_code/serve/tpu/serve_tpu_multihost.py
:language: python
:start-after: __serve_tpu_multihost_start__
:end-before: __serve_tpu_multihost_end__
```
:::

:::{tab-item} Dockerfile (vLLM-TorchTPU)

```dockerfile
FROM vllm/vllm-torchtpu:latest

ARG RAY_PACKAGE="ray[default,llm]"
RUN pip install --no-cache-dir -U "${RAY_PACKAGE}"

COPY serve_tpu_multihost.py /home/ray/serve_tpu_multihost.py
```
:::

:::{tab-item} Python (vLLM-TorchTPU)

```{literalinclude} ../../../llm/doc_code/serve/tpu/serve_tpu_multihost.py
:language: python
:start-after: __serve_torchtpu_multihost_start__
:end-before: __serve_torchtpu_multihost_end__
```
:::

::::

The vLLM-TPU example serves `google/gemma-4-31B-it` on one v6e `4x4` slice with `tensor_parallel_size=16`. Set `model_source` to a local or mounted model path, or another path that all TPU hosts can read. The vLLM-TorchTPU example serves `Qwen/Qwen3-8B` across one v6e `4x4` slice with one worker per logical TPU device.

## See also

- {doc}`Use TPUs with KubeRay </kuberay/user-guides/tpu>`
- [Serve Gemma open models using multi-host TPUs on GKE with Ray](https://cloud.google.com/kubernetes-engine/docs/tutorials/serve-multi-host-tpu-llm)
- [Serve an LLM on multi-host TPUs with Ray Serve and TorchTPU](https://cloud.google.com/kubernetes-engine/docs/tutorials/serve-llm-tpu-ray-torchtpu)
