"""
Heterogeneous Memory Batch Inference Benchmark

Tests Ray Data memory management on a cluster with heterogeneous memory:
- CPU nodes: small memory, run data generation and preprocessing
- GPU nodes: large memory, run inference

The global object store memory threshold is the sum of all nodes' object store
memory. Because GPU nodes contribute a large share of that budget, CPU-only
stages can keep producing data without triggering backpressure, even when CPU
nodes' local object store is full. This benchmark exercises that scenario.

Pipeline: range -> gen_data -> cpu_process -> gpu_inference -> write
All UDFs are fake (sleep-based). Inference is the bottleneck.

Data size:
  - 400k rows x ~1 MB/row = ~400 GB total
  - Per CPU task: 1024 rows x 1 MB = ~1 GB
  - Per GPU task: 256 rows x 1 MB = ~256 MB

Cluster (heterogeneous_memory_compute.yaml):
  - 1 head node: m5.2xlarge (8 vCPUs, 32 GiB, no tasks scheduled)
  - 10 CPU workers: m5.2xlarge (8 vCPUs, 32 GiB, ~12 GiB object store each)
  - 2 GPU workers: r5.4xlarge (128 GiB, ~48 GiB object store each, 4 logical
    GPUs, 0 CPUs — only GPU tasks scheduled here)
  - Total object store: ~216 GiB (120 GiB CPU + 96 GiB GPU)
"""

import argparse
import threading
import time
from typing import Optional

import numpy as np
from benchmark import Benchmark, benchmark_job_config

import ray
from ray.data import DataContext
from ray.data._internal.execution.interfaces import TaskContext
from ray.data.datasource import Datasink

# Use lock when creating dataset because dataset creation uses process-global DataContext.
_DATASET_CREATION_LOCK = threading.Lock()

# ---------------------------------------------------------------------------
# UDFs
# ---------------------------------------------------------------------------


ROW_SIZE = 125_000  # ~1 MB per row (125K float64 elements x 8 bytes)


def gen_data(batch):
    """Generate ~1 MB of data per row."""
    n = len(batch["id"])
    batch["data"] = [np.random.rand(ROW_SIZE) for _ in range(n)]
    return batch


def cpu_process(batch):
    """Simulate CPU preprocessing. Moderately fast."""
    time.sleep(0.05)
    batch["processed"] = [1] * len(batch["data"])
    return batch


class FakeGPUInference:
    """Simulate slow GPU inference (bottleneck)."""

    def __init__(self):
        # Simulate model loading.
        time.sleep(2)

    def __call__(self, batch):
        time.sleep(0.5)
        batch["prediction"] = list(range(len(batch["data"])))
        return batch


class NullDatasink(Datasink):
    """Datasink that discards all data."""

    def write(self, blocks, ctx: TaskContext):
        # Use this empty loop to drain the generator.
        for _ in blocks:
            pass


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------


def build_and_run_pipeline(
    num_rows: int,
    gen_batch_size: int,
    cpu_batch_size: int,
    gpu_batch_size: int,
    gpu_concurrency: int,
    set_memory: bool,
    subcluster: Optional[str] = None,
    all_to_all_shuffle: bool = False,
    cpu_concurrency: Optional[int] = None,
):
    with _DATASET_CREATION_LOCK:
        if set_memory:
            # Setting `default_map_logical_memory_enabled` is a best practice, and we
            # recommend it in our docs, but it isn't enabled by default.
            DataContext.get_current().default_map_logical_memory_enabled = True
            # These are the values from logs of the nightly test run.
            gen_memory = 3175944192  # ~3 GB
            cpu_memory = 2151890944  # ~2 GB
        else:
            gen_memory = None
            cpu_memory = None
        if subcluster is not None:
            # Set label_selector here so that dataset creation time tasks use it.
            ray.data.DataContext.get_current().execution_options.label_selector = {
                "ray-subcluster": subcluster
            }
        else:
            ray.data.DataContext.get_current().execution_options.label_selector = None
        ds = ray.data.range(num_rows)

    if subcluster is not None:
        # Also pin on the Dataset's own context so chained ops inherit it.
        ds.context.execution_options.label_selector = {"ray-subcluster": subcluster}

    if all_to_all_shuffle:
        ds = ds.random_shuffle()

    # The GPU nodes have CPUs for the GPU stage's actors; keep the CPU stages
    # on the small-memory CPU nodes this test is about. Merged with the
    # tenant's subcluster selector, if any.
    cpu_nodes = {"node-pool": "cpu"}
    ds = ds.map_batches(
        gen_data,
        batch_size=gen_batch_size,
        memory=gen_memory,
        label_selector=cpu_nodes,
    )

    ds = ds.map_batches(
        cpu_process,
        batch_size=cpu_batch_size,
        memory=cpu_memory,
        label_selector=cpu_nodes,
        concurrency=cpu_concurrency,
    )

    ds = ds.map_batches(
        FakeGPUInference,
        batch_size=gpu_batch_size,
        num_cpus=1,
        num_gpus=1,
        concurrency=gpu_concurrency,
    )

    ds.write_datasink(NullDatasink())

    # Tag each tenant's per-stage breakdown so multi-run logs (multiple
    # threads writing to stdout) stay attributable.
    tag = subcluster if subcluster is not None else "no-subcluster"
    print(
        f"\n===== ds.stats() [tenant={tag}] =====\n{ds.stats()}\n===== end stats =====\n"
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def parse_args():
    p = argparse.ArgumentParser(
        description="Heterogeneous memory batch inference benchmark"
    )
    p.add_argument("--num-rows", type=int, default=400_000)
    p.add_argument("--gen-batch-size", type=int, default=1024)
    p.add_argument("--cpu-batch-size", type=int, default=1024)
    p.add_argument("--gpu-batch-size", type=int, default=256)
    p.add_argument("--gpu-concurrency", type=int, default=8)
    p.add_argument(
        "--cpu-concurrency",
        type=int,
        default=None,
        help="Fix the size of the cpu_process stage. Otherwise, Ray Data sizes it.",
    )
    p.add_argument(
        "--set-memory",
        action="store_true",
        help=(
            "Set per-operator memory requirements and enable logical memory "
            "accounting. Otherwise, leave memory unset (None)."
        ),
    )
    return p.parse_args()


if __name__ == "__main__":
    # Start Ray explicitly so the job config applies (see benchmark_job_config).
    ray.init(job_config=benchmark_job_config())
    args = parse_args()
    benchmark = Benchmark()
    benchmark.run_fn(
        "heterogeneous-memory-batch-inference",
        build_and_run_pipeline,
        num_rows=args.num_rows,
        gen_batch_size=args.gen_batch_size,
        cpu_batch_size=args.cpu_batch_size,
        gpu_batch_size=args.gpu_batch_size,
        gpu_concurrency=args.gpu_concurrency,
        set_memory=args.set_memory,
        cpu_concurrency=args.cpu_concurrency,
    )
    benchmark.result["heterogeneous-memory-batch-inference"].update(
        {
            "num_rows_input": int(args.num_rows),
            "gpu_concurrency": int(args.gpu_concurrency),
        }
    )
    benchmark.write_result()
